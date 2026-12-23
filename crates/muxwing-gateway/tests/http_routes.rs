use async_trait::async_trait;
use http::Method;
use muxwing_config::{Config, ConfigStore, Snapshot};
use muxwing_core::{
    control::ControlStatus,
    credentials::SecretRef,
    usage::{UsageEnqueueError, UsageMetrics, UsagePermit, UsageRecord, UsageSink},
};
use muxwing_gateway::{
    context::RequestContext,
    gateway::Gateway,
    handlers,
    response::{send_json, send_json_bytes},
    routes::{
        Access, Availability, HandlerContext, RegistrationError, RouteBuilder, RouteHandler,
        RoutePolicy,
    },
};
use pingora::{
    prelude::{ProxyHttp, Session},
    protocols::l4::stream::Stream,
};
use serde_json::{Value, json};
use std::{
    io::Write,
    sync::{Arc, atomic::Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

#[derive(Default)]
struct Usage(UsageMetrics);
impl UsageSink for Usage {
    fn ready(&self) -> bool {
        !self.0.worker_unavailable.load(Ordering::Acquire)
    }
    fn metrics(&self) -> &UsageMetrics {
        &self.0
    }
    fn try_reserve(&self) -> Result<UsagePermit, UsageEnqueueError> {
        panic!("routes must not start inference")
    }
    fn try_record(&self, _: UsageRecord, _: UsagePermit) -> Result<(), UsageEnqueueError> {
        panic!("routes must not emit usage")
    }
}

struct Echo;
#[async_trait]
impl RouteHandler for Echo {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        request: HandlerContext<'_>,
    ) -> pingora::Result<()> {
        send_json(
            session,
            ctx,
            200,
            &json!({"id":request.params.get("id"),"caller":request.caller()?.id}),
        )
        .await
    }
}

struct Backpressure;
#[async_trait]
impl RouteHandler for Backpressure {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        _: HandlerContext<'_>,
    ) -> pingora::Result<()> {
        send_json_bytes(
            session,
            ctx,
            200,
            bytes::Bytes::from(vec![b' '; 16 * 1024 * 1024]),
            &[],
        )
        .await
    }
}

fn fixture() -> (Gateway, Arc<ControlStatus>, Arc<Usage>) {
    fixture_with_config(|_| {})
}

fn fixture_with_config(
    configure: impl FnOnce(&mut Config),
) -> (Gateway, Arc<ControlStatus>, Arc<Usage>) {
    let mut token = tempfile::NamedTempFile::new().unwrap();
    writeln!(token, "route-test-key").unwrap();
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::File(token.path().into());
    for account in config.accounts.values_mut() {
        account.credential = SecretRef::File(token.path().into());
    }
    let group = config.models["agent-default"].clone();
    config
        .models
        .insert("vendor/model+v1".into(), group.clone());
    config.models.insert("literal%2Fname".into(), group.clone());
    config.models.insert("hidden".into(), group);
    config.callers[0].models = ["agent-default", "vendor/model+v1", "literal%2Fname"]
        .map(str::to_owned)
        .into();
    configure(&mut config);
    let config = Arc::new(ConfigStore::new(
        Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).unwrap(),
    ));
    let control = Arc::new(ControlStatus::default());
    let usage = Arc::new(Usage::default());
    let mut routes = RouteBuilder::default();
    handlers::health::register(&mut routes, control.clone());
    handlers::internal::register(&mut routes, usage.clone(), control.clone());
    handlers::models::register(&mut routes);
    let policy = RoutePolicy {
        access: Access::ApiKey,
        availability: Availability::Ready,
    };
    routes.register(Method::GET, "/extension/{id}", policy, Echo);
    routes.register(Method::POST, "/extension/{id}", policy, Echo);
    routes.register(Method::GET, "/backpressure", policy, Backpressure);
    (
        Gateway::new(config, control.clone(), routes.build().unwrap())
            .with_operator(Some("development".into())),
        control,
        usage,
    )
}

#[tokio::test]
async fn route_write_timeout_releases_request_guard_under_downstream_backpressure() {
    let (gateway, control, _) = fixture_with_config(|config| {
        config.limits.response_write_timeout_ms = 20;
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut client = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(server)));
    client
        .write_all(b"GET /backpressure HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer route-test-key\r\nContent-Length: 0\r\n\r\n")
        .await
        .unwrap();
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    // Keep the client connected without reading, forcing the response writer
    // to exhaust the socket's send buffer rather than fail on disconnection.
    let result = timeout(
        Duration::from_secs(2),
        gateway.request_filter(&mut session, &mut gateway.new_ctx()),
    )
    .await
    .expect("route write must respect its configured timeout");
    assert!(result.is_err());
    assert_eq!(
        session.as_downstream_mut().get_write_timeout(),
        Some(Duration::from_millis(20))
    );
    assert_eq!(control.active_requests(), 0);
    drop(client);
}

async fn request(gateway: &Gateway, method: &str, path: &str, auth: bool) -> (u16, String, Value) {
    timeout(Duration::from_secs(3), async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(server)));
        let raw = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 0\r\n{}\r\n", if auth {"Authorization: Bearer route-test-key\r\n"} else {""});
        let serve = async {
            assert!(session.as_downstream_mut().read_request().await.unwrap());
            assert!(gateway.request_filter(&mut session, &mut gateway.new_ctx()).await.unwrap());
            drop(session);
        };
        let receive = async {
            client.write_all(raw.as_bytes()).await.unwrap();
            let mut bytes = Vec::new();
            client.read_to_end(&mut bytes).await.unwrap();
            String::from_utf8(bytes).unwrap()
        };
        let (_, raw) = tokio::join!(serve, receive);
        let (headers, body) = raw.split_once("\r\n\r\n").unwrap();
        let status = headers.split_whitespace().nth(1).unwrap().parse().unwrap();
        assert!(headers.to_lowercase().contains("x-request-id: req_"));
        (status, headers.to_lowercase(), serde_json::from_str(body).unwrap())
    }).await.unwrap()
}

#[tokio::test]
async fn registered_handler_and_methods_dispatch_without_gateway_changes() {
    let (gateway, _, _) = fixture();
    for method in ["GET", "POST"] {
        let (status, _, body) =
            request(&gateway, method, "/extension/hello?ignored=yes", true).await;
        assert_eq!(status, 200);
        assert_eq!(body, json!({"id":"hello","caller":"development"}));
    }
    let (status, headers, body) = request(&gateway, "DELETE", "/extension/hello", true).await;
    assert_eq!(status, 405);
    assert!(headers.contains("allow: get, post"));
    assert_eq!(body["error"]["code"], "method_not_allowed");
    assert_eq!(
        request(&gateway, "GET", "/extension/hello/extra", true)
            .await
            .0,
        404
    );
    for (method, path) in [
        ("GET", "/missing"),
        ("DELETE", "/extension/hello"),
        ("GET", "/internal/control"),
    ] {
        let (status, _, body) = request(&gateway, method, path, false).await;
        assert_eq!(status, 401);
        assert_eq!(body["error"]["code"], "invalid_api_key");
    }
}

#[tokio::test]
async fn withdrawal_removes_readiness_but_serves_clients_with_cached_addresses() {
    let (gateway, control, _) = fixture();
    control.withdrawing.store(true, Ordering::Release);
    assert_eq!(
        request(&gateway, "GET", "/health/ready", false).await.0,
        503
    );
    assert_eq!(request(&gateway, "GET", "/health/live", false).await.0, 200);
    assert_eq!(request(&gateway, "GET", "/v1/models", true).await.0, 200);
    assert_eq!(request(&gateway, "GET", "/v1/models", false).await.0, 401);
    control.draining.store(true, Ordering::Release);
    assert_eq!(request(&gateway, "GET", "/v1/models", true).await.0, 503);
}

#[tokio::test]
async fn public_health_and_protected_diagnostics_survive_draining() {
    let (gateway, control, usage) = fixture();
    let health = request(&gateway, "GET", "/health", false).await;
    let live = request(&gateway, "GET", "/health/live", false).await;
    assert_eq!((health.0, health.2), (live.0, live.2));
    assert_eq!(
        request(&gateway, "GET", "/health/ready", false).await.0,
        200
    );
    usage.0.worker_unavailable.store(true, Ordering::Release);
    assert_eq!(
        request(&gateway, "GET", "/health/ready", false).await.0,
        200
    );
    usage.0.worker_unavailable.store(false, Ordering::Release);
    control.draining.store(true, Ordering::Release);
    assert_eq!(request(&gateway, "GET", "/health", false).await.0, 200);
    assert_eq!(request(&gateway, "GET", "/health/live", false).await.0, 200);
    assert_eq!(
        request(&gateway, "GET", "/health/ready", false).await.0,
        503
    );
    for path in ["/internal/control", "/internal/usage"] {
        assert_eq!(request(&gateway, "GET", path, true).await.0, 200);
        assert_eq!(request(&gateway, "GET", path, false).await.0, 401);
    }
    let (status, _, body) = request(&gateway, "GET", "/v1/models", true).await;
    assert_eq!(status, 503);
    assert_eq!(body["error"]["code"], "gateway_draining");
}

#[tokio::test]
async fn model_parameters_decode_once_and_enforce_visibility() {
    let (gateway, _, _) = fixture();
    for path in [
        "/v1/models/vendor/model+v1",
        "/v1/models/vendor%2Fmodel%2Bv1",
    ] {
        let (status, _, body) = request(&gateway, "GET", path, true).await;
        assert_eq!(status, 200);
        assert_eq!(body["id"], "vendor/model+v1");
    }
    assert_eq!(
        request(&gateway, "GET", "/v1/models/literal%252Fname", true)
            .await
            .2["id"],
        "literal%2Fname"
    );
    let (_, _, list) = request(&gateway, "GET", "/v1/models", true).await;
    assert_eq!(list["data"].as_array().unwrap().len(), 3);
    for path in ["/v1/models/hidden", "/v1/models/missing"] {
        let (status, _, body) = request(&gateway, "GET", path, true).await;
        assert_eq!(status, 404);
        assert_eq!(body["error"]["code"], "model_not_found");
    }
    assert_eq!(
        request(&gateway, "GET", "/v1/models/%FF", true).await.0,
        400
    );
}

#[test]
fn registration_rejects_duplicate_and_ambiguous_paths() {
    let policy = RoutePolicy {
        access: Access::ApiKey,
        availability: Availability::Ready,
    };
    let mut duplicate = RouteBuilder::default();
    duplicate.register(Method::GET, "/a/{id}", policy, Echo);
    duplicate.register(Method::GET, "/a/{id}", policy, Echo);
    assert!(matches!(
        duplicate.build(),
        Err(RegistrationError::Duplicate { .. })
    ));
    let mut ambiguous = RouteBuilder::default();
    ambiguous.register(Method::GET, "/a/{id}", policy, Echo);
    ambiguous.register(Method::GET, "/a/{name}", policy, Echo);
    assert!(matches!(
        ambiguous.build(),
        Err(RegistrationError::Path { .. })
    ));
}
