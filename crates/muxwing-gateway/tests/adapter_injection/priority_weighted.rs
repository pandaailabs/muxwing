use super::*;
use muxwing_config::{ConfigCompiler, Strategy, credentials::LocalCredentials};
use muxwing_core::{domain::ProviderId, usage::AttemptStatus};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

fn tier_gateway(
    primary: &TcpListener,
    backup: &TcpListener,
    primary_count: usize,
    max_attempts: u32,
    primary_budget: u32,
) -> GatewayComponents {
    let primary_url = format!("http://{}/v1", primary.local_addr().unwrap());
    let backup_url = format!("http://{}/v1", backup.local_addr().unwrap());
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut registry).unwrap();
    let registry = Arc::new(registry);
    gateway_components(&primary_url, registry.clone(), |snapshot| {
        let config = &mut snapshot.config;
        config.callers[0].token = SecretRef::Inline("test-key".into());
        let account_template = config.accounts.values().next().unwrap().clone();
        let deployment_template = config.deployments.values().next().unwrap().clone();
        let mut provider = config.providers.values().next().unwrap().clone();
        provider.kind = ProviderKind::OpenAi;
        config.providers.clear();
        config
            .providers
            .insert(ProviderId("primary".into()), provider.clone());
        provider.kind = ProviderKind::OpenRouter;
        provider.base_url = backup_url.parse().unwrap();
        config
            .providers
            .insert(ProviderId("backup".into()), provider);
        config.accounts.clear();
        config.deployments.clear();
        let mut ids = Vec::new();
        for index in 0..=primary_count {
            let is_backup = index == primary_count;
            let name = if is_backup {
                "backup".into()
            } else {
                format!("primary-{index}")
            };
            let account_id = AccountId(name.clone());
            let deployment_id = DeploymentId(name.clone());
            let mut account = account_template.clone();
            account.provider = ProviderId(if is_backup { "backup" } else { "primary" }.into());
            account.credential = SecretRef::Inline(format!("fixture-key-{name}"));
            account.weight = if index == 0 {
                7
            } else if index == 1 {
                3
            } else {
                1
            };
            config.accounts.insert(account_id.clone(), account);
            let mut deployment = deployment_template.clone();
            deployment.account = account_id;
            deployment.model = name;
            deployment.priority = if is_backup { 10 } else { 0 };
            deployment.defaults = serde_json::from_value(json!({
                "chat":{"reasoning_effort": if is_backup { "none" } else { "minimal" }}
            }))
            .unwrap();
            config.deployments.insert(deployment_id.clone(), deployment);
            ids.push(deployment_id);
        }
        let group = config.models.get_mut("agent-default").unwrap();
        group.deployments = ids;
        group.strategy = Strategy::PriorityWeighted;
        group.retry.max_attempts = max_attempts;
        group.retry.priority_max_attempts = [(0, primary_budget), (10, 1)].into();
        group.retry.backoff_ms = 0;
        group.retry.total_timeout_ms = 2000;
        *snapshot = Snapshot::compile(
            config.clone(),
            &ConfigCompiler::new(registry.clone()).with_adapters(registry.clone()),
        )
        .unwrap();
    })
}

async fn submitted(origin: &TcpListener) -> (Session, Value) {
    let (socket, _) = origin.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    let mut body = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        body.extend_from_slice(&chunk);
    }
    (session, serde_json::from_slice(&body).unwrap())
}

async fn reply(session: &mut Session, status: u16, body: Bytes, stream: bool) {
    let mut header = pingora::http::ResponseHeader::build(status, None).unwrap();
    header
        .insert_header(
            "content-type",
            if stream {
                "text/event-stream"
            } else {
                "application/json"
            },
        )
        .unwrap();
    header
        .insert_header("content-length", body.len().to_string())
        .unwrap();
    header.insert_header("retry-after", "0").unwrap();
    session
        .write_response_header(Box::new(header), false)
        .await
        .unwrap();
    session.write_response_body(Some(body), true).await.unwrap();
}

fn success() -> Bytes {
    Bytes::from(json!({"id":"chatcmpl-tiers","object":"chat.completion","created":1,"model":"fixture","choices":[{"index":0,"message":{"role":"assistant","content":"READY"},"finish_reason":"stop"}]}).to_string())
}

async fn reject(origin: &TcpListener, status: u16) -> String {
    let (mut session, body) = submitted(origin).await;
    let model = body["model"].as_str().unwrap().to_owned();
    assert_eq!(
        body["reasoning_effort"],
        if model == "backup" { "none" } else { "minimal" }
    );
    assert_eq!(
        session.req_header().headers["authorization"],
        format!("Bearer fixture-key-{model}")
    );
    reply(
        &mut session,
        status,
        Bytes::from_static(br#"{"error":{"message":"fixture rejection"}}"#),
        false,
    )
    .await;
    model
}

#[tokio::test]
async fn tier_budget_reaches_another_provider_without_exhausting_primary_pool() {
    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, _, _, _) = tier_gateway(&primary, &backup, 4, 3, 2);
    let origins = async {
        let first = reject(&primary, 429).await;
        let second = reject(&primary, 429).await;
        assert_ne!(first, second);
        let (mut session, body) = submitted(&backup).await;
        assert_eq!(body["model"], "backup");
        assert_eq!(body["provider"]["allow_fallbacks"], false);
        // A primary attempt's default must not leak into the fallback request.
        assert_eq!(body["reasoning_effort"], "none");
        reply(&mut session, 200, success(), false).await;
    };
    let (_, (status, _, body)) = timeout(Duration::from_secs(4), async {
        tokio::join!(origins, request(gateway, false))
    })
    .await
    .unwrap();
    assert_eq!(status, 200);
    assert!(body.contains("READY"));
    let events = usage.events.lock().unwrap();
    let attempts: Vec<_> = events
        .iter()
        .filter(|event| event.status.is_terminal())
        .collect();
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[0].provider, "primary");
    assert_eq!(attempts[1].provider, "primary");
    assert_eq!(attempts[2].provider, "backup");
    assert_eq!(attempts[2].attempt_number, 3);
    assert_eq!(attempts[2].status, AttemptStatus::Succeeded);
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn total_attempt_budget_can_stop_before_a_remaining_tier() {
    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, _, _, _) = tier_gateway(&primary, &backup, 4, 2, 2);
    let origins = async {
        reject(&primary, 429).await;
        reject(&primary, 429).await;
    };
    let (_, (status, _, _)) = timeout(Duration::from_secs(4), async {
        tokio::join!(origins, request(gateway, false))
    })
    .await
    .unwrap();
    assert_eq!(status, 429);
    assert!(
        timeout(Duration::from_millis(20), backup.accept())
            .await
            .is_err()
    );
    assert_eq!(
        usage
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.status.is_terminal())
            .count(),
        2
    );
}

#[tokio::test]
async fn ambiguous_submission_does_not_use_remaining_tier_budget() {
    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, _, _, _) = tier_gateway(&primary, &backup, 2, 3, 1);
    let upstream = async {
        let (mut session, _) = submitted(&primary).await;
        session.shutdown().await;
    };
    let (_, (status, _, _)) = timeout(Duration::from_secs(4), async {
        tokio::join!(upstream, request(gateway, false))
    })
    .await
    .unwrap();
    assert_eq!(status, 502);
    assert!(
        timeout(Duration::from_millis(20), primary.accept())
            .await
            .is_err()
    );
    assert!(
        timeout(Duration::from_millis(20), backup.accept())
            .await
            .is_err()
    );
    assert_eq!(
        usage
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.status.is_terminal())
            .count(),
        1
    );
}

#[tokio::test]
async fn committed_stream_does_not_restart_on_a_backup_even_with_replay_enabled() {
    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, _, store, _) = tier_gateway(&primary, &backup, 2, 3, 1);
    let mut config = store.snapshot().config.clone();
    config.revision = "stream-replay-enabled".into();
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .retry
        .replay_ambiguous_text = true;
    store
        .replace_yaml(
            &serde_yaml_ng::to_string(&config).unwrap(),
            &ConfigCompiler::default(),
        )
        .unwrap();
    let origin = async {
        let (mut session, _) = submitted(&primary).await;
        let event = json!({"id":"chatcmpl-tiers","object":"chat.completion.chunk","created":1,"model":"fixture","choices":[{"index":0,"delta":{"role":"assistant","content":"READY"},"finish_reason":null}]});
        // EOF without DONE is a failure after the client has already seen output.
        reply(
            &mut session,
            200,
            Bytes::from(format!("data: {event}\n\n")),
            true,
        )
        .await;
    };
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let serving = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(socket)));
        assert!(session.as_downstream_mut().read_request().await.unwrap());
        let _ = gateway
            .request_filter(&mut session, &mut gateway.new_ctx())
            .await;
    };
    let client = async {
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        let payload = json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],"stream":true}).to_string();
        socket.write_all(format!("POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-key\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}", payload.len()).as_bytes()).await.unwrap();
        let mut body = Vec::new();
        socket.read_to_end(&mut body).await.unwrap();
        String::from_utf8(body).unwrap()
    };
    let (_, _, body) = timeout(Duration::from_secs(4), async {
        tokio::join!(origin, serving, client)
    })
    .await
    .unwrap();
    assert!(body.starts_with("HTTP/1.1 200"));
    assert!(body.contains("READY"));
    assert!(
        timeout(Duration::from_millis(20), backup.accept())
            .await
            .is_err()
    );
    assert_eq!(
        usage
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.status.is_terminal())
            .count(),
        1
    );
}

#[tokio::test]
async fn tier_exclusions_and_budgets_reset_for_the_next_request() {
    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, store, _) = tier_gateway(&primary, &backup, 2, 3, 1);
    let origins = async {
        reject(&primary, 429).await;
        let (mut session, _) = submitted(&backup).await;
        reply(&mut session, 200, success(), false).await;
        let (mut session, body) = submitted(&primary).await;
        assert!(body["model"].as_str().unwrap().starts_with("primary-"));
        reply(&mut session, 200, success(), false).await;
    };
    let calls = async {
        assert_eq!(request(gateway, false).await.0, 200);
        let mut routes = RouteBuilder::default();
        handlers::inference::register(&mut routes, engine);
        let next = Gateway::new(store, Arc::default(), routes.build().unwrap());
        assert_eq!(request(next, false).await.0, 200);
    };
    timeout(Duration::from_secs(4), async {
        tokio::join!(origins, calls)
    })
    .await
    .unwrap();
    let events = usage.events.lock().unwrap();
    let attempts: Vec<_> = events
        .iter()
        .filter(|event| event.status.is_terminal())
        .collect();
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[2].provider, "primary");
    assert_eq!(attempts[2].attempt_number, 1);
}
