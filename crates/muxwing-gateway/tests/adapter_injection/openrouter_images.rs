//! Exercise native image conversion, independent fallback and storage failures over HTTP.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use muxwing_core::{
    domain::{Capability, ProviderId},
    media::*,
};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

const PNG: &[u8] = b"\x89PNG\r\n\x1a\nfixture";

struct Storage {
    calls: AtomicUsize,
    fail: bool,
}
#[async_trait::async_trait]
impl MediaStore for Storage {
    async fn upload(
        &self,
        _: UploadContext<'_>,
        object: MediaObject,
        deadline: std::time::Instant,
    ) -> Result<StoredMedia, MediaError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        assert!(deadline > std::time::Instant::now());
        assert_eq!(object.bytes.as_ref(), PNG);
        if self.fail {
            return Err(MediaError::Unavailable);
        }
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

fn gateway(origin: &TcpListener, fail_storage: bool) -> (GatewayComponents, Arc<Storage>) {
    gateway_profile(origin, fail_storage, false)
}

fn gateway_profile(
    origin: &TcpListener,
    fail_storage: bool,
    grok: bool,
) -> (GatewayComponents, Arc<Storage>) {
    gateway_model(
        origin,
        fail_storage,
        grok.then_some("x-ai/grok-imagine-image-2.0"),
        false,
    )
}

fn gateway_model(
    origin: &TcpListener,
    fail_storage: bool,
    native_model: Option<&str>,
    strict: bool,
) -> (GatewayComponents, Arc<Storage>) {
    let grok = native_model == Some("x-ai/grok-imagine-image-2.0");
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let storage = Arc::new(Storage {
        calls: AtomicUsize::new(0),
        fail: fail_storage,
    });
    let components = gateway_components(
        &format!("http://{}/router", origin.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            snapshot.media = Some(storage.clone());
            let primary_provider = snapshot.config.providers.values_mut().next().unwrap();
            primary_provider.kind = ProviderKind::OpenRouter;
            let mut independent_provider = primary_provider.clone();
            independent_provider.kind = ProviderKind::Byteplus;
            independent_provider.base_url.set_path("/independent");
            snapshot
                .config
                .providers
                .insert(ProviderId("independent".into()), independent_provider);
            let primary = snapshot.config.deployments.values_mut().next().unwrap();
            primary.capabilities = [Capability::Images].into();
            primary.model = native_model.unwrap_or("native-primary").into();
            if grok {
                primary.model = "x-ai/grok-imagine-image-2.0".into();
                primary.defaults =
                    serde_json::from_value(json!({"images":{"quality":"low"}})).unwrap();
            }
            let mut same_entry = primary.clone();
            same_entry.priority = 1;
            same_entry.model = "native-same-entry".into();
            let mut independent = primary.clone();
            independent.priority = 2;
            independent.account = AccountId("independent".into());
            independent.model = "native-independent".into();
            independent.defaults = Default::default();
            let mut account = snapshot.config.accounts[&primary.account].clone();
            account.provider = ProviderId("independent".into());
            snapshot
                .config
                .accounts
                .insert(independent.account.clone(), account);
            snapshot.credentials.insert(
                independent.account.clone(),
                snapshot.credentials[&primary.account].clone(),
            );
            snapshot
                .config
                .deployments
                .insert(DeploymentId("same-entry".into()), same_entry);
            snapshot
                .config
                .deployments
                .insert(DeploymentId("independent".into()), independent);
            let model = snapshot.config.models.get_mut("agent-default").unwrap();
            model.deployments.extend([
                DeploymentId("same-entry".into()),
                DeploymentId("independent".into()),
            ]);
            if grok {
                model.deployments.retain(|id| id.0 != "same-entry");
            }
            model.strategy = muxwing_config::Strategy::Priority;
            model.retry.max_attempts = 3;
            if native_model == Some("meta/muse-image") {
                model.retry.max_attempts = 1;
            }
            if strict {
                model.parameters.unknown = muxwing_config::UnknownParameters::Reject;
            }
            model.retry.status_codes = [402, 429, 500, 502, 503, 504].into();
            model.retry.backoff_ms = 1000;
            model.retry.total_timeout_ms = 2000;
            model.retry.replay_ambiguous_images = false;
        },
    );
    (components, storage)
}

async fn accept(origin: &TcpListener) -> (Session, Value) {
    let (socket, _) = timeout(Duration::from_secs(3), origin.accept())
        .await
        .unwrap()
        .unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    session.set_keepalive(None);
    let mut body = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        body.extend_from_slice(&chunk);
    }
    (session, serde_json::from_slice(&body).unwrap())
}
async fn reply(session: &mut Session, status: u16, body: Value) {
    let body = Bytes::from(body.to_string());
    let mut h = pingora::http::ResponseHeader::build(status, None).unwrap();
    h.insert_header("content-type", "application/json").unwrap();
    h.insert_header("content-length", body.len().to_string())
        .unwrap();
    h.insert_header("connection", "close").unwrap();
    if status == 429 {
        h.insert_header("retry-after", "60").unwrap();
    }
    session
        .write_response_header(Box::new(h), false)
        .await
        .unwrap();
    session.write_response_body(Some(body), true).await.unwrap();
}
fn native_output() -> Value {
    json!({"created":123,"data":[{"b64_json":STANDARD.encode(PNG),"media_type":"image/png"}],"usage":{"prompt_tokens":20,"completion_tokens":200,"total_tokens":220,"cost":0.018}})
}

#[tokio::test]
async fn unknown_parameters_are_ignored_without_skipping_muse() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ((gateway, usage, _, _, concurrency), _) =
        gateway_model(&origin, false, Some("meta/muse-image"), false);
    let upstream = async {
        let (mut s, b) = accept(&origin).await;
        assert_eq!(s.req_header().uri.path(), "/router/images");
        assert_eq!(b["model"], "meta/muse-image");
        assert!(b.get("foo").is_none());
        reply(&mut s, 200, native_output()).await;
    };
    let (_, (status, _, body)) = tokio::join!(
        upstream,
        request_body(
            gateway,
            "/v1/images/generations",
            json!({"model":"agent-default","prompt":"blue cup","response_format":"b64_json","foo":{"ignored":true}})
        )
    );
    assert_eq!(status, 200, "{body}");
    assert_eq!(usage.events.lock().unwrap().len(), 2);
    assert_eq!(concurrency.active(), 0);
}

#[tokio::test]
async fn known_byteplus_parameter_skips_muse_without_spending_attempt_budget() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ((gateway, usage, _, _, concurrency), _) =
        gateway_model(&origin, false, Some("meta/muse-image"), false);
    let upstream = async {
        let (mut s, b) = accept(&origin).await;
        assert_eq!(s.req_header().uri.path(), "/independent/images/generations");
        assert_eq!(b["watermark"], false);
        assert!(b.get("foo").is_none());
        reply(&mut s, 200, native_output()).await;
    };
    let (_, (status, _, body)) = tokio::join!(
        upstream,
        request_body(
            gateway,
            "/v1/images/generations",
            json!({"model":"agent-default","prompt":"blue cup","response_format":"b64_json","watermark":false,"foo":123})
        )
    );
    assert_eq!(status, 200, "{body}");
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].account, "independent");
    assert_eq!(events[1].attempt_number, 1);
    assert_eq!(concurrency.active(), 0);
}

#[tokio::test]
async fn strict_unknown_policy_returns_400_before_any_upstream() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ((gateway, usage, _, _, _), _) =
        gateway_model(&origin, false, Some("meta/muse-image"), true);
    let (status, _, body) = request_body(
        gateway,
        "/v1/images/generations",
        json!({"model":"agent-default","prompt":"blue cup","response_format":"b64_json","foo":123}),
    )
    .await;
    assert_eq!(status, 400, "{body}");
    assert!(usage.events.lock().unwrap().is_empty());
    assert!(
        timeout(Duration::from_millis(30), origin.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn grok_image_defaults_and_size_conversion_are_isolated_from_the_fallback_request() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ((gateway, usage, _, _, concurrency), storage) = gateway_profile(&origin, false, true);
    let upstream = async {
        let (mut s, b) = accept(&origin).await;
        assert_eq!(b["model"], "x-ai/grok-imagine-image-2.0");
        assert_eq!(b["resolution"], "1K");
        assert_eq!(b["aspect_ratio"], "1:1");
        assert_eq!(b["quality"], "low");
        assert!(b.get("size").is_none());
        assert_eq!(b["provider"]["allow_fallbacks"], false);
        reply(&mut s, 429, json!({"error":{"message":"owned throttle"}})).await;
        let (mut s, b) = accept(&origin).await;
        assert_eq!(s.req_header().uri.path(), "/independent/images/generations");
        assert_eq!(b["size"], "1024x1024");
        for field in ["quality", "resolution", "aspect_ratio", "provider"] {
            assert!(b.get(field).is_none(), "{b}");
        }
        reply(&mut s, 200, native_output()).await;
    };
    let (_, (status, _, wire)) = timeout(Duration::from_secs(4), async {
        tokio::join!(
            upstream,
            request_body(
                gateway,
                "/v1/images/generations",
                json!({"model":"agent-default","prompt":"draw blue cup","size":"1024x1024","response_format":"b64_json"})
            )
        )
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{wire}");
    assert_eq!(
        serde_json::from_str::<Value>(&wire).unwrap()["data"][0]["b64_json"],
        STANDARD.encode(PNG)
    );
    assert_eq!(storage.calls.load(Ordering::Relaxed), 0);
    assert_eq!(usage.events.lock().unwrap().len(), 4);
    assert_eq!(concurrency.active(), 0);
}

#[tokio::test]
async fn native_image_uses_shared_delivery_and_storage_failure_never_resubmits() {
    for fail in [false, true] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ((gateway, usage, _, _, concurrency), storage) = gateway(&origin, fail);
        let upstream = async {
            let (mut s, b) = accept(&origin).await;
            assert_eq!(s.req_header().uri.path(), "/router/images");
            assert_eq!(b["model"], "native-primary");
            assert_eq!(b["provider"]["allow_fallbacks"], false);
            assert!(b.get("response_format").is_none());
            reply(&mut s, 200, native_output()).await;
        };
        let (_, (status, _, wire)) = timeout(Duration::from_secs(4), async { tokio::join!(upstream, request_body(gateway,"/v1/images/generations",json!({"model":"agent-default","prompt":"draw blue cup","response_format":"url"}))) }).await.unwrap();
        assert_eq!(status, if fail { 502 } else { 200 }, "{wire}");
        if fail {
            assert!(wire.contains("media_storage_failed"), "{wire}");
        } else {
            let v: Value = serde_json::from_str(&wire).unwrap();
            assert_eq!(v["data"][0]["url"], "https://cdn.example.test/image.png");
        }
        assert_eq!(storage.calls.load(Ordering::Relaxed), 1);
        assert!(
            timeout(Duration::from_millis(30), origin.accept())
                .await
                .is_err()
        );
        let records = usage.events.lock().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].usage.total, Some(220));
        assert_eq!(records[1].usage.raw.as_ref().unwrap()["cost"], 0.018);
        assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
        assert_eq!(concurrency.active(), 0);
    }
}

#[tokio::test]
async fn two_deployments_of_failed_entry_reach_independent_provider_and_then_open_circuits() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ((_, usage, engine, config, _), storage) = gateway(&origin, false);
    let reference = "https://cdn.example.test/reference.png";
    // Default three failures open each unhealthy target. The fourth request
    // reaches the independent provider without spending time on the failed entry.
    for request_number in 0..4 {
        let mut routes = RouteBuilder::default();
        handlers::inference::register(&mut routes, engine.clone());
        let gateway = Gateway::new(config.clone(), Arc::default(), routes.build().unwrap());
        let upstream = async {
            if request_number < 3 {
                for model in ["native-primary", "native-same-entry"] {
                    let (mut s, b) = accept(&origin).await;
                    assert_eq!(s.req_header().uri.path(), "/router/images");
                    assert_eq!(b["model"], model);
                    assert_eq!(b["input_references"][0]["image_url"]["url"], reference);
                    reply(
                        &mut s,
                        429,
                        json!({"error":{"message":"whole entry unavailable"}}),
                    )
                    .await;
                }
            }
            let (mut s, b) = accept(&origin).await;
            assert_eq!(s.req_header().uri.path(), "/independent/images/generations");
            assert_eq!(b["model"], "native-independent");
            assert_eq!(b["image"], reference);
            assert!(b.get("input_references").is_none());
            reply(&mut s, 200, native_output()).await;
        };
        let start = std::time::Instant::now();
        let (_, (status, _, wire)) = timeout(Duration::from_secs(4),async {tokio::join!(upstream,request_body(gateway,"/v1/images/generations",json!({"model":"agent-default","prompt":"change blue cup to red","image":reference,"response_format":"b64_json"})))}).await.unwrap();
        assert_eq!(status, 200, "{wire}");
        assert!(
            start.elapsed() < Duration::from_millis(1500),
            "independent provider must not wait for 1s backoffs or 60s Retry-After"
        );
    }
    assert_eq!(storage.calls.load(Ordering::Relaxed), 0);
    let records = usage.events.lock().unwrap();
    assert_eq!(records.len(), 20); // 3 * (2 failed + 1 success) + final direct success; start/end each.
    assert_eq!(records.last().unwrap().account, "independent");
    assert_eq!(records.last().unwrap().attempt_number, 1);
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn ambiguous_image_transport_error_does_not_start_another_generation() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ((gateway, usage, _, _, concurrency), _) = gateway(&origin, false);
    let upstream = async {
        let (mut session, _) = accept(&origin).await;
        session.shutdown().await;
    };
    let client = request_body(
        gateway,
        "/v1/images/generations",
        json!({
            "model":"agent-default", "prompt":"draw cup", "response_format":"b64_json"
        }),
    );
    let (_, (status, _, _)) = timeout(Duration::from_secs(3), async {
        tokio::join!(upstream, client)
    })
    .await
    .unwrap();
    assert_eq!(status, 502);
    assert!(
        timeout(Duration::from_millis(30), origin.accept())
            .await
            .is_err()
    );
    assert_eq!(usage.events.lock().unwrap().len(), 2);
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
    assert_eq!(concurrency.active(), 0);
}

#[tokio::test]
async fn byteplus_failure_falls_back_to_muse_without_leaking_deployment_options() {
    for upstream_status in [429, 503] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut providers =
            ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
        register_builtin(&mut providers).unwrap();
        let (gateway, usage, _, _, concurrency) = gateway_components(
            &format!("http://{}/byteplus", origin.local_addr().unwrap()),
            Arc::new(providers),
            |snapshot| {
                let provider = snapshot.config.providers.values_mut().next().unwrap();
                provider.kind = ProviderKind::Byteplus;
                let mut backup_provider = provider.clone();
                backup_provider.kind = ProviderKind::OpenRouter;
                backup_provider.base_url.set_path("/router");
                snapshot
                    .config
                    .providers
                    .insert(ProviderId("muse".into()), backup_provider);
                let primary = snapshot.config.deployments.values_mut().next().unwrap();
                primary.capabilities = [Capability::Images].into();
                primary.model = "ep-byteplus-primary".into();
                primary.image_options.optimize_prompt_mode = Some("standard".into());
                let mut backup = primary.clone();
                backup.priority = 30;
                backup.account = AccountId("muse".into());
                backup.model = "meta/muse-image".into();
                backup.image_options = Default::default();
                let mut account = snapshot.config.accounts[&primary.account].clone();
                account.provider = ProviderId("muse".into());
                snapshot
                    .config
                    .accounts
                    .insert(backup.account.clone(), account);
                snapshot.credentials.insert(
                    backup.account.clone(),
                    snapshot.credentials[&primary.account].clone(),
                );
                snapshot
                    .config
                    .deployments
                    .insert(DeploymentId("muse".into()), backup);
                let model = snapshot.config.models.get_mut("agent-default").unwrap();
                model.deployments.push(DeploymentId("muse".into()));
                model.strategy = muxwing_config::Strategy::Priority;
                model.retry.max_attempts = 2;
                model.retry.status_codes = [429, 503].into();
                model.retry.backoff_ms = 0;
                model.retry.total_timeout_ms = 3000;
                model.retry.replay_ambiguous_images = false;
            },
        );
        let upstream = async {
            let (mut first, sent) = accept(&origin).await;
            assert_eq!(
                first.req_header().uri.path(),
                "/byteplus/images/generations"
            );
            assert_eq!(sent["watermark"], false);
            assert_eq!(sent["optimize_prompt_options"]["mode"], "standard");
            reply(
                &mut first,
                upstream_status,
                json!({"error":{"code":"fixture_failure","message":"upstream unavailable"}}),
            )
            .await;
            let (mut second, sent) = accept(&origin).await;
            assert_eq!(second.req_header().uri.path(), "/router/images");
            assert_eq!(sent["model"], "meta/muse-image");
            assert!(sent.get("watermark").is_none());
            assert!(sent.get("optimize_prompt_options").is_none());
            reply(&mut second, 200, native_output()).await;
        };
        let (_, (status, _, body)) = tokio::join!(
            upstream,
            request_body(
                gateway,
                "/v1/images/generations",
                json!({"model":"agent-default","prompt":"blue cup","size":"1536x864","response_format":"b64_json"})
            )
        );
        assert_eq!(status, 200, "{body}");
        let events = usage.events.lock().unwrap();
        assert_eq!(events.len(), 4);
        assert_eq!(events[3].account, "muse");
        assert_eq!(events[3].attempt_number, 2);
        assert_eq!(concurrency.active(), 0);
    }
}
