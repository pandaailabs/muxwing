//! Exercise the real execution engine across reference staging and cross-provider fallback.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use muxwing_config::{ConfigCompiler, RetryError, credentials::LocalCredentials};
use muxwing_core::{domain::Capability, usage::AttemptStatus};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

fn png() -> Bytes {
    let mut output = std::io::Cursor::new(Vec::new());
    image::DynamicImage::new_rgb8(2, 2)
        .write_to(&mut output, image::ImageFormat::Png)
        .unwrap();
    output.into_inner().into()
}
fn gateway(origin: &TcpListener, deadline_ms: u64, fallback: bool) -> (Gateway, Arc<Usage>) {
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut registry).unwrap();
    let providers = Arc::new(registry);
    let compiler = ConfigCompiler::new(providers.clone()).with_adapters(providers.clone());
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::Inline("test-key".into());
    let provider = config.providers.values_mut().next().unwrap();
    provider.kind = ProviderKind::OpenAi;
    provider.base_url = format!("http://{}/native/v1", origin.local_addr().unwrap())
        .parse()
        .unwrap();
    let account = config.accounts.values_mut().next().unwrap();
    account.credential = SecretRef::Inline("pai-key".into());
    account.max_concurrency = 1;
    account.options=json!({"images":{"reference_mode":"multipart_png","reference_origins":[format!("http://{}",origin.local_addr().unwrap())],"download_timeout_ms":50,"max_references":1,"max_images":1,"allow_mask":false,"default_size":"1024x1024","sizes":["1024x1024"]}}).as_object().unwrap().clone();
    let deployment = config.deployments.values_mut().next().unwrap();
    deployment.model = "qwen-native".into();
    deployment.capabilities = [Capability::Images].into();
    if fallback {
        let mut provider = config.providers.values().next().unwrap().clone();
        provider.kind = ProviderKind::Byteplus;
        provider.base_url = format!("http://{}/seedream", origin.local_addr().unwrap())
            .parse()
            .unwrap();
        config.providers.insert(
            muxwing_core::domain::ProviderId("fallback".into()),
            provider,
        );
        let mut account = config.accounts.values().next().unwrap().clone();
        account.provider = muxwing_core::domain::ProviderId("fallback".into());
        account.options.clear();
        config
            .accounts
            .insert(AccountId("fallback".into()), account);
        let mut deployment = config.deployments.values().next().unwrap().clone();
        deployment.account = AccountId("fallback".into());
        deployment.model = "seedream-native".into();
        deployment.priority = 1;
        config
            .deployments
            .insert(DeploymentId("fallback".into()), deployment);
        config
            .models
            .get_mut("agent-default")
            .unwrap()
            .deployments
            .push(DeploymentId("fallback".into()));
    }
    let group = config.models.get_mut("agent-default").unwrap();
    group.retry.max_attempts = if fallback { 2 } else { 1 };
    group.retry.total_timeout_ms = deadline_ms;
    group.retry.backoff_ms = 0;
    group.retry.errors.insert(RetryError::NetworkError);
    group.retry.status_codes.insert(429);
    let config = Arc::new(ConfigStore::new(
        Snapshot::compile(config, &compiler).unwrap(),
    ));
    let usage = Arc::new(Usage::default());
    let mut policies = PolicyRegistry::default();
    register_builtin_policies(&mut policies).unwrap();
    let engine = Arc::new(ExecutionEngine::new(
        config.clone(),
        usage.clone(),
        providers,
        AccountPool::new(Arc::new(policies)),
    ));
    let mut routes = RouteBuilder::default();
    handlers::inference::register(&mut routes, engine);
    (
        Gateway::new(config, Arc::default(), routes.build().unwrap()),
        usage,
    )
}
async fn accept(origin: &TcpListener) -> (Session, Bytes) {
    let (socket, _) = timeout(Duration::from_secs(3), origin.accept())
        .await
        .unwrap()
        .unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    session.set_keepalive(None);
    let mut body = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        body.extend_from_slice(&chunk)
    }
    (session, body.into())
}
async fn reply(session: &mut Session, status: u16, mime: &str, body: Bytes) {
    let mut headers = pingora::http::ResponseHeader::build(status, None).unwrap();
    headers.insert_header("content-type", mime).unwrap();
    headers
        .insert_header("content-length", body.len().to_string())
        .unwrap();
    headers.insert_header("connection", "close").unwrap();
    session
        .write_response_header(Box::new(headers), false)
        .await
        .unwrap();
    session.write_response_body(Some(body), true).await.unwrap();
}
fn output() -> Bytes {
    json!({"created":123,"model":"qwen-native","data":[{"b64_json":STANDARD.encode(png())}]})
        .to_string()
        .into()
}

#[tokio::test]
async fn url_reference_edit_preserves_one_inference_and_output_bytes() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway(&origin, 2000, false);
    let upstream = async {
        let (mut s, b) = accept(&origin).await;
        assert_eq!(s.req_header().method, Method::GET);
        assert!(!s.req_header().headers.contains_key("authorization"));
        assert!(b.is_empty());
        reply(&mut s, 200, "image/png", png()).await;
        let (mut s, b) = accept(&origin).await;
        assert_eq!(s.req_header().uri.path(), "/native/v1/images/edits");
        assert_eq!(s.req_header().headers["authorization"], "Bearer pai-key");
        assert!(String::from_utf8_lossy(&b).contains("image-0.png"));
        reply(&mut s, 200, "application/json", output()).await;
    };
    let (_, (status, _, wire)) = tokio::join!(
        upstream,
        request_body(
            gateway,
            "/v1/images/generations",
            json!({"model":"agent-default","prompt":"blue bird","size":"1024x1024","response_format":"b64_json","image":[format!("http://{}/ref.png",origin.local_addr().unwrap())]})
        )
    );
    assert_eq!(status, 200, "{wire}");
    let result: Value = serde_json::from_str(&wire).unwrap();
    assert_eq!(
        STANDARD
            .decode(result["data"][0]["b64_json"].as_str().unwrap())
            .unwrap(),
        png()
    );
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].status, AttemptStatus::Succeeded);
    assert_eq!(events[1].attempt_number, 1);
}

#[tokio::test]
async fn busy_ferrum_falls_back_to_seedream_without_mutating_original_reference() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway(&origin, 2000, true);
    let reference = format!("http://{}/ref.png", origin.local_addr().unwrap());
    let upstream = async {
        let (mut s, _) = accept(&origin).await;
        reply(&mut s, 200, "image/png", png()).await;
        let (mut s, _) = accept(&origin).await;
        assert_eq!(s.req_header().uri.path(), "/native/v1/images/edits");
        reply(&mut s,429,"application/json",json!({"error":{"message":"capacity full","type":"rate_limit_error","code":"capacity_exceeded"}}).to_string().into()).await;
        let (mut s, b) = accept(&origin).await;
        assert_eq!(s.req_header().uri.path(), "/seedream/images/generations");
        let b: Value = serde_json::from_slice(&b).unwrap();
        assert_eq!(b["model"], "seedream-native");
        assert_eq!(b["image"], json!([reference]));
        reply(&mut s, 200, "application/json", output()).await;
    };
    let (_, (status, _, wire)) = tokio::join!(
        upstream,
        request_body(
            gateway,
            "/v1/images/generations",
            json!({"model":"agent-default","prompt":"blue bird","response_format":"b64_json","image":[reference.clone()]})
        )
    );
    assert_eq!(status, 200, "{wire}");
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 4);
    assert_eq!(events[3].account, "fallback");
    assert_eq!(events[3].status, AttemptStatus::Succeeded);
}

#[tokio::test]
async fn slow_reference_download_falls_back_without_submitting_ferrum_inference() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway(&origin, 2000, true);
    let upstream = async {
        let (s, _) = accept(&origin).await;
        assert_eq!(s.req_header().method, Method::GET);
        // Keep staging open; the independent 50ms preparation budget must expire.
        let (mut fallback, b) = accept(&origin).await;
        assert_eq!(
            fallback.req_header().uri.path(),
            "/seedream/images/generations"
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&b).unwrap()["model"],
            "seedream-native"
        );
        reply(&mut fallback, 200, "application/json", output()).await;
        drop(s);
    };
    let (_, (status, _, wire)) = tokio::join!(
        upstream,
        request_body(
            gateway,
            "/v1/images/generations",
            json!({"model":"agent-default","prompt":"blue bird","response_format":"b64_json","image":format!("http://{}/ref.png",origin.local_addr().unwrap())})
        )
    );
    assert_eq!(status, 200, "{wire}");
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].account, "fallback");
}

#[tokio::test]
async fn slow_inference_hits_total_deadline() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway(&origin, 150, false);
    let upstream = async {
        let (s, _) = accept(&origin).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        drop(s);
    };
    let (_, (status, _, wire)) = tokio::join!(
        upstream,
        request_body(
            gateway,
            "/v1/images/generations",
            json!({"model":"agent-default","prompt":"blue bird","response_format":"b64_json"})
        )
    );
    assert_eq!(status, 504, "{wire}");
    assert_ne!(
        usage.events.lock().unwrap().last().unwrap().status,
        AttemptStatus::Succeeded
    );
}
