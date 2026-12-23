use super::*;
use muxwing_config::{ConfigCompiler, Retry, Strategy};
use muxwing_core::domain::{Capability, ProviderId};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

#[tokio::test]
async fn google_429_fallback_disables_byteplus_watermark_without_polluting_google_request() {
    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}/v1", primary.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            let config = &mut snapshot.config;
            for deployment in config.deployments.values_mut() {
                deployment.capabilities = [Capability::Images].into();
            }
            let mut provider = config.providers.values().next().unwrap().clone();
            provider.kind = ProviderKind::Byteplus;
            provider.base_url = format!("http://{}/api/v3", backup.local_addr().unwrap())
                .parse()
                .unwrap();
            let provider_id = ProviderId("byteplus".into());
            config.providers.insert(provider_id.clone(), provider);
            let mut account = config.accounts.values().next().unwrap().clone();
            account.provider = provider_id;
            account.options.clear();
            let account_id = AccountId("byteplus".into());
            config.accounts.insert(account_id.clone(), account);
            let mut deployment = config.deployments.values().next().unwrap().clone();
            deployment.account = account_id;
            deployment.model = "seedream-backup".into();
            deployment.priority = 10;
            let id = DeploymentId("seedream-backup".into());
            config.deployments.insert(id.clone(), deployment);
            let group = config.models.get_mut("agent-default").unwrap();
            group.deployments.push(id);
            group.strategy = Strategy::Priority;
            group.retry = Retry {
                max_attempts: 2,
                backoff_ms: 0,
                total_timeout_ms: 2000,
                ..Default::default()
            };
            *snapshot = Snapshot::compile(config.clone(), &ConfigCompiler::default()).unwrap();
            // Fixture credentials are static tokens; project/location are only
            // needed by the native Google request encoder.
            snapshot
                .config
                .accounts
                .get_mut(&AccountId("mock-account".into()))
                .unwrap()
                .options =
                serde_json::from_value(json!({"project":"fixture-project","location":"global"}))
                    .unwrap();
        },
    );
    let upstream = async {
        let (mut google, request) = timeout(Duration::from_secs(2), receive(&primary))
            .await
            .expect("Google upstream request was not received");
        assert!(google.req_header().uri.path().ends_with(":generateContent"));
        assert!(request.get("watermark").is_none());
        respond(
            &mut google,
            429,
            json!({"error":{"code":429,"message":"quota exceeded","status":"RESOURCE_EXHAUSTED"}}),
        )
        .await;
        let (mut byteplus, request) = timeout(Duration::from_secs(2), receive(&backup))
            .await
            .expect("Byteplus fallback request was not received");
        assert_eq!(
            byteplus.req_header().uri.path(),
            "/api/v3/images/generations"
        );
        assert_eq!(request["model"], "seedream-backup");
        assert_eq!(request["prompt"], "Draw a blue cup");
        assert_eq!(request["watermark"], false);
        respond(
            &mut byteplus,
            200,
            json!({"created":1,"data":[{"b64_json":"AQID"}]}),
        )
        .await;
    };
    let client = request_body(
        gateway,
        "/v1/images/generations",
        json!({
            "model":"agent-default","prompt":"Draw a blue cup","n":1,"size":"1024x1024","response_format":"b64_json"
        }),
    );
    let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
        tokio::join!(upstream, client)
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 4);
    assert_eq!(events[1].upstream_status, Some(429));
    assert_eq!(events[3].requested_model, "seedream-backup");
    assert_eq!(
        events[3].status,
        muxwing_core::usage::AttemptStatus::Succeeded
    );
}

async fn receive(listener: &TcpListener) -> (Session, Value) {
    let (socket, _) = listener.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    let mut body = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        body.extend_from_slice(&chunk);
    }
    (session, serde_json::from_slice(&body).unwrap())
}

async fn respond(session: &mut Session, status: u16, value: Value) {
    let body = value.to_string();
    let mut header = pingora::http::ResponseHeader::build(status, None).unwrap();
    header
        .insert_header("content-type", "application/json")
        .unwrap();
    header
        .insert_header("content-length", body.len().to_string())
        .unwrap();
    session
        .write_response_header(Box::new(header), false)
        .await
        .unwrap();
    session
        .write_response_body(Some(body.into()), true)
        .await
        .unwrap();
}
