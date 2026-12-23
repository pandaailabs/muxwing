//! Native task submission runs through Pingora; polling remains one accounting attempt.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use muxwing_config::{ConfigCompiler, Strategy, credentials::LocalCredentials};
use muxwing_core::{domain::Capability, media::*, usage::AttemptStatus};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

const PNG: &[u8] = b"\x89PNG\r\n\x1a\nfixture";

struct Storage;
#[async_trait::async_trait]
impl MediaStore for Storage {
    async fn upload(
        &self,
        context: UploadContext<'_>,
        object: MediaObject,
        deadline: std::time::Instant,
    ) -> Result<StoredMedia, MediaError> {
        assert!(deadline > std::time::Instant::now());
        assert!(!context.attempt_id.is_empty());
        assert_eq!(object.bytes.as_ref(), PNG);
        assert_eq!(object.content_type, MediaType::Png);
        Ok(StoredMedia {
            target: "fixture".into(),
            backend: StorageKind::R2,
            bucket: "fixture".into(),
            key: "image.png".into(),
            content_type: MediaType::Png,
            size_bytes: PNG.len() as u64,
            sha256: "fixture".into(),
            url: "https://cdn.example.test/image.png".parse().unwrap(),
            expires_at: None,
        })
    }
}

fn gateway(origin: &TcpListener, deadline_ms: u64) -> (Gateway, Arc<Usage>) {
    let mut providers = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let providers = Arc::new(providers);
    let compiler = ConfigCompiler::new(providers.clone()).with_adapters(providers.clone());
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::Inline("test-key".into());
    let provider = config.providers.values_mut().next().unwrap();
    provider.kind = ProviderKind::DashscopeImages;
    provider.base_url = format!("http://{}/api/v1", origin.local_addr().unwrap())
        .parse()
        .unwrap();
    let account = config.accounts.values_mut().next().unwrap();
    account.credential = SecretRef::Inline("image-key".into());
    account.options = json!({"poll_interval_ms":100,"image_origins":[format!("http://{}", origin.local_addr().unwrap())]}).as_object().unwrap().clone();
    let mut fallback = account.clone();
    fallback.credential = SecretRef::Inline("fallback-key".into());
    config
        .accounts
        .insert(AccountId("fallback".into()), fallback);
    let deployment = config.deployments.values_mut().next().unwrap();
    deployment.capabilities = [Capability::Images].into();
    deployment.model = "wan2.2-t2i-flash".into();
    let mut fallback = deployment.clone();
    fallback.account = AccountId("fallback".into());
    fallback.priority = 1;
    config
        .deployments
        .insert(DeploymentId("fallback".into()), fallback);
    let group = config.models.get_mut("agent-default").unwrap();
    group.deployments.push(DeploymentId("fallback".into()));
    group.strategy = Strategy::Priority;
    group.retry.max_attempts = 2;
    group.retry.backoff_ms = 0;
    group.retry.total_timeout_ms = deadline_ms;
    // An accepted task must keep its original total budget while queries take
    // longer than the initial response budget; never resubmit it on fallback.
    group.retry.first_response_timeout_ms = Some(200.min(deadline_ms));
    let mut snapshot = Snapshot::compile(config, &compiler).unwrap();
    snapshot.media = Some(Arc::new(Storage));
    let config = Arc::new(ConfigStore::new(snapshot));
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
    let mut bytes = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        bytes.extend_from_slice(&chunk);
    }
    (session, bytes.into())
}

async fn reply(session: &mut Session, status: u16, mime: &str, body: Bytes) {
    let mut header = pingora::http::ResponseHeader::build(status, None).unwrap();
    header.insert_header("content-type", mime).unwrap();
    header
        .insert_header("content-length", body.len().to_string())
        .unwrap();
    header.insert_header("connection", "close").unwrap();
    session
        .write_response_header(Box::new(header), false)
        .await
        .unwrap();
    assert_eq!(
        session.response_written().unwrap().headers["connection"],
        "close"
    );
    session.write_response_body(Some(body), true).await.unwrap();
}

fn task(id: &str, status: &str, url: Option<String>) -> Bytes {
    let results = url
        .map(|url| vec![json!({"url":url,"actual_prompt":"blue bird"})])
        .unwrap_or_default();
    Bytes::from(
        json!({"output":{"task_id":id,"task_status":status,"results":results},
        "usage":{"image_count":if status == "SUCCEEDED" {1} else {0}}})
        .to_string(),
    )
}

async fn submit(origin: &TcpListener, id: &str) {
    let (mut session, body) = accept(origin).await;
    assert_eq!(session.req_header().method, Method::POST);
    assert_eq!(
        session.req_header().uri.path(),
        "/api/v1/services/aigc/text2image/image-synthesis"
    );
    assert_eq!(
        session.req_header().headers["authorization"],
        "Bearer image-key"
    );
    assert_eq!(session.req_header().headers["x-dashscope-async"], "enable");
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["model"], "wan2.2-t2i-flash");
    assert_eq!(body["parameters"]["n"], 1);
    reply(
        &mut session,
        200,
        "application/json",
        task(id, "PENDING", None),
    )
    .await;
}

async fn poll(origin: &TcpListener, id: &str, status: u16, body: Bytes) {
    let (mut session, bytes) = accept(origin).await;
    assert_eq!(session.req_header().method, Method::GET);
    assert_eq!(
        session.req_header().uri.path(),
        format!("/api/v1/tasks/{id}")
    );
    assert_eq!(
        session.req_header().headers["authorization"],
        "Bearer image-key"
    );
    assert!(bytes.is_empty());
    reply(&mut session, status, "application/json", body).await;
}

#[tokio::test]
async fn one_submission_and_query_retries_produce_standard_images_and_one_ledger_attempt() {
    for format in ["url", "b64_json"] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) = gateway(&origin, 2000);
        let upstream = async {
            submit(&origin, "task-1").await;
            poll(&origin, "task-1", 503, Bytes::from_static(b"{}")).await;
            poll(
                &origin,
                "task-1",
                529,
                Bytes::from_static(b"<html>temporarily unavailable</html>"),
            )
            .await;
            poll(&origin, "task-1", 200, task("task-1", "RUNNING", None)).await;
            poll(
                &origin,
                "task-1",
                200,
                task(
                    "task-1",
                    "SUCCEEDED",
                    Some(format!("http://{}/image.png", origin.local_addr().unwrap())),
                ),
            )
            .await;
            let (mut session, body) = accept(&origin).await;
            assert_eq!(session.req_header().uri.path(), "/image.png");
            assert_eq!(session.req_header().method, Method::GET);
            assert!(!session.req_header().headers.contains_key("authorization"));
            assert!(body.is_empty());
            reply(&mut session, 200, "image/png", Bytes::from_static(PNG)).await;
        };
        let (_, (status, mime, wire)) = tokio::join!(
            upstream,
            request_body(
                gateway,
                "/v1/images/generations",
                json!({"model":"agent-default","prompt":"blue bird","response_format":format})
            )
        );
        assert_eq!(status, 200, "{wire}");
        assert_eq!(mime, "application/json");
        let value: Value = serde_json::from_str(&wire).unwrap();
        assert!(value["created"].as_u64().is_some());
        assert_eq!(value["data"].as_array().unwrap().len(), 1);
        if format == "url" {
            assert_eq!(
                value["data"][0]["url"],
                "https://cdn.example.test/image.png"
            );
            assert!(value["data"][0].get("b64_json").is_none());
        } else {
            assert_eq!(
                STANDARD
                    .decode(value["data"][0]["b64_json"].as_str().unwrap())
                    .unwrap(),
                PNG
            );
        }
        assert!(value.get("usage").is_none());
        assert_eq!(value["muxwing"]["provider_usage"]["raw"]["image_count"], 1);
        let events = usage.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].attempt_id, events[1].attempt_id);
        assert_eq!(events[1].attempt_number, 1);
        assert_eq!(events[1].status, AttemptStatus::Succeeded);
        assert_eq!(events[1].upstream_response_id.as_deref(), Some("task-1"));
        assert_eq!(events[1].account, "mock-account");
        assert_eq!(events[1].usage.raw, Some(json!({"image_count":1})));
        assert!(events[1].usage.total.is_none());
    }
}

#[tokio::test]
async fn terminal_task_failure_does_not_resubmit_on_the_fallback_account() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway(&origin, 2000);
    let upstream = async {
        submit(&origin, "failed-task").await;
        poll(
            &origin,
            "failed-task",
            200,
            task("failed-task", "FAILED", None),
        )
        .await;
    };
    let (_, (status, _, wire)) = tokio::join!(
        upstream,
        request_body(
            gateway,
            "/v1/images/generations",
            json!({"model":"agent-default","prompt":"blue bird"})
        )
    );
    assert_eq!(status, 502, "{wire}");
    assert!(
        timeout(Duration::from_millis(100), origin.accept())
            .await
            .is_err()
    );
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].attempt_number, 1);
    assert_eq!(
        events[1].upstream_response_id.as_deref(),
        Some("failed-task")
    );
    assert_eq!(events[1].status, AttemptStatus::Failed);
}

#[tokio::test]
async fn polling_deadline_keeps_task_identity_and_does_not_resubmit() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway(&origin, 250);
    let upstream = async {
        submit(&origin, "slow-task").await;
        let (session, body) = accept(&origin).await;
        assert_eq!(session.req_header().method, Method::GET);
        assert_eq!(session.req_header().uri.path(), "/api/v1/tasks/slow-task");
        assert!(body.is_empty());
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(session);
    };
    let (_, (status, _, wire)) = tokio::join!(
        upstream,
        request_body(
            gateway,
            "/v1/images/generations",
            json!({"model":"agent-default","prompt":"blue bird"})
        )
    );
    assert_eq!(status, 504, "{wire}");
    assert!(
        timeout(Duration::from_millis(100), origin.accept())
            .await
            .is_err()
    );
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].attempt_id, events[1].attempt_id);
    assert_eq!(events[1].upstream_response_id.as_deref(), Some("slow-task"));
    assert_ne!(events[1].status, AttemptStatus::Succeeded);
}

#[tokio::test]
async fn batch_returns_completed_images_when_another_native_task_fails_or_times_out() {
    for slow in [false, true] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) = gateway(&origin, if slow { 700 } else { 2000 });
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let upstream = async {
            tokio::pin!(stopped);
            let mut submissions = 0;
            let mut downloads = 0;
            loop {
                let (mut session, body) = tokio::select! {
                    request = accept(&origin) => request,
                    _ = &mut stopped => break,
                };
                let path = session.req_header().uri.path().to_owned();
                if session.req_header().method == Method::POST {
                    submissions += 1;
                    assert!(submissions <= 3, "a failed task must not replay inference");
                    assert_eq!(
                        session.req_header().headers["authorization"],
                        "Bearer image-key"
                    );
                    assert_eq!(path, "/api/v1/services/aigc/text2image/image-synthesis");
                    let request: Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(request["parameters"]["n"], 1);
                    reply(
                        &mut session,
                        200,
                        "application/json",
                        task(&format!("task-{submissions}"), "PENDING", None),
                    )
                    .await;
                } else if let Some(id) = path.strip_prefix("/api/v1/tasks/") {
                    assert_eq!(session.req_header().method, Method::GET);
                    assert_eq!(
                        session.req_header().headers["authorization"],
                        "Bearer image-key"
                    );
                    let state = if id == "task-2" {
                        if slow { "RUNNING" } else { "FAILED" }
                    } else {
                        "SUCCEEDED"
                    };
                    let url = (state == "SUCCEEDED")
                        .then(|| format!("http://{}/image-{id}.png", origin.local_addr().unwrap()));
                    reply(&mut session, 200, "application/json", task(id, state, url)).await;
                } else {
                    assert!(path.starts_with("/image-task-"));
                    assert!(!session.req_header().headers.contains_key("authorization"));
                    downloads += 1;
                    reply(&mut session, 200, "image/png", Bytes::from_static(PNG)).await;
                }
            }
            assert_eq!(submissions, 3);
            assert_eq!(downloads, 2);
        };
        let client = async {
            let result = request_body(
                gateway,
                "/v1/images/generations",
                json!({"model":"agent-default","prompt":"blue bird","n":3}),
            )
            .await;
            stop.send(()).unwrap();
            result
        };
        let (_, (status, _, wire)) = timeout(Duration::from_secs(4), async {
            tokio::join!(upstream, client)
        })
        .await
        .unwrap();
        assert_eq!(status, 200, "{wire}");
        let value: Value = serde_json::from_str(&wire).unwrap();
        assert_eq!(value["data"].as_array().unwrap().len(), 2);
        assert_eq!(value["muxwing"]["status"], "partial_success");
        assert_eq!(value["muxwing"]["requested_count"], 3);
        assert_eq!(value["muxwing"]["succeeded_count"], 2);
        assert_eq!(value["muxwing"]["failures"].as_array().unwrap().len(), 1);
        let events = usage.events.lock().unwrap();
        let terminal: Vec<_> = events.iter().filter(|e| e.status.is_terminal()).collect();
        assert_eq!(terminal.len(), 3);
        assert_eq!(
            terminal
                .iter()
                .filter(|e| e.status == AttemptStatus::Succeeded)
                .count(),
            2
        );
        assert!(terminal.iter().all(|e| {
            e.upstream_response_id
                .as_ref()
                .is_some_and(|id| id.starts_with("task-"))
        }));
        assert!(terminal.iter().all(|e| e.usage.total.is_none()));
    }
}
