use super::*;
use muxwing_config::{ConfigCompiler, Strategy};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

fn fixture(origin: &TcpListener, replay: bool) -> GatewayComponents {
    fixture_with_credential(origin, replay, None)
}

fn fixture_with_credential(
    origin: &TcpListener,
    replay: bool,
    credential: Option<Arc<ManagedCredential>>,
) -> GatewayComponents {
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    gateway_components(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            let config = &mut snapshot.config;
            for provider in config.providers.values_mut() {
                provider.kind = ProviderKind::OpenAi;
            }
            for account in config.accounts.values_mut() {
                account.max_concurrency = 1;
                account.circuit_breaker.enabled = true;
                account.circuit_breaker.failure_threshold = 1;
            }
            let mut backup = config.deployments.values().next().unwrap().clone();
            let backup_account = config.accounts[&backup.account].clone();
            backup.account = AccountId("backup-account".into());
            config
                .accounts
                .insert(backup.account.clone(), backup_account);
            backup.model = "backup-model".into();
            backup.priority = 10;
            let id = DeploymentId("backup".into());
            config.deployments.insert(id.clone(), backup);
            let group = config.models.get_mut("agent-default").unwrap();
            group.deployments.push(id);
            group.strategy = Strategy::Priority;
            group.retry.max_attempts = 2;
            group.retry.total_timeout_ms = 1500;
            group.retry.read_idle_timeout_ms = 1000;
            group.retry.first_response_timeout_ms = Some(150);
            group.retry.replay_ambiguous_text = replay;
            *snapshot = Snapshot::compile(config.clone(), &ConfigCompiler::default()).unwrap();
            if let Some(credential) = credential {
                snapshot
                    .credentials
                    .insert(AccountId("mock-account".into()), credential);
            }
        },
    )
}

async fn receive(origin: &TcpListener) -> (Session, Value) {
    let (socket, _) = origin.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.read_request().await.unwrap());
    let mut body = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        body.extend_from_slice(&chunk);
    }
    (session, serde_json::from_slice(&body).unwrap())
}

async fn head(session: &mut Session, stream: bool) {
    let mut header = pingora::http::ResponseHeader::build(200, None).unwrap();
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
        .insert_header("transfer-encoding", "chunked")
        .unwrap();
    session
        .write_response_header(Box::new(header), false)
        .await
        .unwrap();
}

fn chunk(content: Option<&str>, finish: bool) -> Bytes {
    let delta = content.map_or(
        json!({"role":"assistant"}),
        |content| json!({"content":content}),
    );
    format!("data: {}\n\n{}", json!({"id":"fixture","object":"chat.completion.chunk","choices":[{"index":0,"delta":delta,"finish_reason":if finish {Some("stop")} else {None}}]}), if finish {"data: [DONE]\n\n"} else {""}).into()
}

async fn answer(session: &mut Session, stream: bool) {
    head(session, stream).await;
    let body = if stream {
        chunk(Some("BACKUP"), true)
    } else {
        json!({"id":"backup","object":"chat.completion","choices":[{"message":{"role":"assistant","content":"BACKUP"},"finish_reason":"stop"}]}).to_string().into()
    };
    session.write_response_body(Some(body), true).await.unwrap();
}

#[tokio::test]
async fn first_response_budget_bounds_heartbeats_and_trickling_buffered_body() {
    for stream in [false, true] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage, engine, _, capacity) = fixture(&origin, true);
        let upstream = async {
            let (mut primary, request) = receive(&origin).await;
            assert_ne!(request["model"], "backup-model");
            head(&mut primary, stream).await;
            primary
                .write_response_body(
                    Some(if stream {
                        chunk(None, false)
                    } else {
                        Bytes::from_static(b"{")
                    }),
                    false,
                )
                .await
                .unwrap();
            let drip = tokio::spawn(async move {
                for _ in 0..200 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    if primary
                        .write_response_body(
                            Some(Bytes::from_static(if stream {
                                b": heartbeat\n\n"
                            } else {
                                b" "
                            })),
                            false,
                        )
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
            let (mut backup, request) = timeout(Duration::from_millis(900), receive(&origin))
                .await
                .expect("backup needs budget before the total deadline");
            assert_eq!(request["model"], "backup-model");
            answer(&mut backup, stream).await;
            timeout(Duration::from_millis(500), drip)
                .await
                .expect("failed attempt socket must be released")
                .unwrap();
        };
        let input = json!({"model":"agent-default","messages":[{"role":"user","content":"Hello"}],"stream":stream});
        let (_, (status, _, body)) = timeout(Duration::from_secs(3), async {
            tokio::join!(
                upstream,
                request_body_ref(&gateway, "/v1/chat/completions", input.clone())
            )
        })
        .await
        .unwrap();
        assert_eq!(status, 200, "{body}");
        assert!(body.contains("BACKUP"));
        assert!(!body.contains("heartbeat"));
        {
            let events = usage.events.lock().unwrap();
            let terminal: Vec<_> = events
                .iter()
                .filter(|event| event.status.is_terminal())
                .collect();
            assert_eq!(terminal.len(), 2);
            assert_eq!(
                terminal[0].error_code.as_deref(),
                Some("upstream_first_response_timeout")
            );
            assert_eq!(terminal[1].attempt_number, 2);
        }
        assert_eq!(capacity.active(), 0);
        assert_eq!(engine.admission.active(), 0);
        assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
        // The timed-out primary trips health; a subsequent request starts at
        // the healthy backup instead of paying the same first-response wait.
        let (_, (status, _, body)) = tokio::join!(
            async {
                let (mut selected, actual) = receive(&origin).await;
                assert_eq!(actual["model"], "backup-model");
                answer(&mut selected, stream).await;
            },
            request_body_ref(&gateway, "/v1/chat/completions", input)
        );
        assert_eq!(status, 200, "{body}");
        let events = usage.events.lock().unwrap();
        assert_eq!(events.last().unwrap().attempt_number, 1);
    }
}

#[tokio::test]
async fn pending_credentials_share_first_response_budget_and_release_the_account() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let credential = Arc::new(ManagedCredential {
        value: Some("test-key"),
        pending: true,
        calls: AtomicUsize::new(0),
    });
    let (gateway, usage, engine, _, capacity) =
        fixture_with_credential(&origin, false, Some(credential.clone()));
    let (_, (status, _, body)) = timeout(Duration::from_secs(1), async {
        tokio::join!(
            async {
                let (mut selected, actual) = receive(&origin).await;
                assert_eq!(actual["model"], "backup-model");
                answer(&mut selected, false).await;
            },
            request(gateway, false)
        )
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(credential.calls.load(Ordering::Relaxed), 1);
    let events = usage.events.lock().unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.status.is_terminal())
            .count(),
        1
    );
    assert_eq!(
        events.last().unwrap().retry_reason.as_deref(),
        Some("upstream_first_response_timeout")
    );
    assert_eq!(capacity.active(), 0);
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn first_useful_chunk_releases_first_response_budget_without_cross_model_splicing() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, _, capacity) = fixture(&origin, true);
    let upstream = async {
        let (mut primary, _) = receive(&origin).await;
        head(&mut primary, true).await;
        primary
            .write_response_body(Some(chunk(Some("FIRST"), false)), false)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(300)).await;
        primary
            .write_response_body(Some(chunk(Some("LAST"), true)), true)
            .await
            .unwrap();
    };
    let (_, (status, _, body)) = tokio::join!(upstream, request(gateway, true));
    assert_eq!(status, 200, "{body}");
    assert!(body.contains("FIRST") && body.contains("LAST") && body.contains("[DONE]"));
    assert!(
        timeout(Duration::from_millis(30), origin.accept())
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
    assert_eq!(capacity.active(), 0);
    assert_eq!(engine.admission.active(), 0);
}

#[tokio::test]
async fn first_response_timeout_does_not_override_ambiguous_replay_opt_out() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, _, capacity) = fixture(&origin, false);
    // Keep a successful header/role chunk alive; it is neither usable output nor
    // a certificate that inference was rejected.
    let response = request(gateway, true);
    let upstream = async {
        let (mut primary, _) = receive(&origin).await;
        head(&mut primary, true).await;
        primary
            .write_response_body(Some(chunk(None, false)), false)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1000)).await;
    };
    let (_, result) = tokio::join!(upstream, timeout(Duration::from_millis(800), response));
    let (status, _, body) = result.unwrap();
    assert_eq!(status, 504, "{body}");
    assert!(body.contains("upstream_first_response_timeout"));
    assert!(
        timeout(Duration::from_millis(20), origin.accept())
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
    assert_eq!(capacity.active(), 0);
    assert_eq!(engine.admission.active(), 0);
}
