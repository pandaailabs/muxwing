use futures_util::{SinkExt, StreamExt};
use muxwing_config::{
    Config, ConfigCompiler, ConfigStore, Snapshot, credentials::LocalCredentials,
};
use muxwing_core::{
    credentials::SecretRef,
    domain::Capability,
    usage::{AttemptStatus, UsageEnqueueError, UsageMetrics, UsagePermit, UsageRecord, UsageSink},
};
use muxwing_gateway::{
    execution::ExecutionEngine,
    gateway::Gateway,
    handlers,
    routes::RouteBuilder,
    routing::{AccountPool, PolicyRegistry, register_builtin_policies},
};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};
use pingora::{
    prelude::{ProxyHttp, Session},
    protocols::l4::stream::Stream,
};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, accept_async, client_async,
    tungstenite::{Message, client::IntoClientRequest},
};

#[path = "realtime/compatible.rs"]
mod compatible;
#[path = "realtime/failover.rs"]
mod failover;
#[path = "realtime/hard_disable.rs"]
mod hard_disable;
#[path = "realtime/priority_weighted.rs"]
mod priority_weighted;
#[path = "realtime/rotation.rs"]
mod rotation;

#[derive(Default)]
struct Usage {
    metrics: Arc<UsageMetrics>,
    events: Mutex<Vec<UsageRecord>>,
}
impl UsageSink for Usage {
    fn ready(&self) -> bool {
        true
    }
    fn metrics(&self) -> &UsageMetrics {
        &self.metrics
    }
    fn try_reserve(&self) -> Result<UsagePermit, UsageEnqueueError> {
        self.metrics.reserved.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .reserved_bytes
            .fetch_add(4096, Ordering::Relaxed);
        Ok(UsagePermit::from_reserved(self.metrics.clone(), 4096))
    }
    fn try_record(&self, event: UsageRecord, _: UsagePermit) -> Result<(), UsageEnqueueError> {
        self.events.lock().unwrap().push(event);
        Ok(())
    }
}

fn gateway(
    address: std::net::SocketAddr,
    configure: impl FnOnce(&mut Config),
) -> (Gateway, Arc<Usage>, Arc<ExecutionEngine>) {
    let mut providers = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut providers).unwrap();
    gateway_with_registry(address, configure, providers)
}

fn gateway_with_registry(
    address: std::net::SocketAddr,
    configure: impl FnOnce(&mut Config),
    providers: ProviderRegistry,
) -> (Gateway, Arc<Usage>, Arc<ExecutionEngine>) {
    let (gateway, usage, engine, _, _) = gateway_components(address, configure, providers, |_| {});
    (gateway, usage, engine)
}

type GatewayComponents = (
    Gateway,
    Arc<Usage>,
    Arc<ExecutionEngine>,
    Arc<ConfigStore>,
    Arc<muxwing_gateway::routing::Concurrency>,
);

fn gateway_components(
    address: std::net::SocketAddr,
    configure: impl FnOnce(&mut Config),
    providers: ProviderRegistry,
    configure_snapshot: impl FnOnce(&mut Snapshot),
) -> GatewayComponents {
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::Inline("gateway-fixture".into());
    for account in config.accounts.values_mut() {
        account.credential = SecretRef::Inline("upstream-fixture".into());
    }
    for provider in config.providers.values_mut() {
        provider.base_url = format!("http://{address}/v1").parse().unwrap();
    }
    for deployment in config.deployments.values_mut() {
        deployment.capabilities.insert(Capability::Realtime);
    }
    for group in config.models.values_mut() {
        group.retry.connect_timeout_ms = 1000;
        group.retry.backoff_ms = 0;
    }
    configure(&mut config);
    let providers = Arc::new(providers);
    let mut snapshot = Snapshot::compile(
        config,
        &ConfigCompiler::new(providers.clone()).with_adapters(providers.clone()),
    )
    .unwrap();
    configure_snapshot(&mut snapshot);
    let store = Arc::new(ConfigStore::new(snapshot));
    let usage = Arc::new(Usage::default());
    let mut policies = PolicyRegistry::default();
    register_builtin_policies(&mut policies).unwrap();
    let accounts = AccountPool::new(Arc::new(policies));
    let primary = accounts.state(&muxwing_core::domain::AccountId("mock-account".into()));
    let engine = Arc::new(ExecutionEngine::new(
        store.clone(),
        usage.clone(),
        providers,
        accounts,
    ));
    let mut routes = RouteBuilder::default();
    handlers::realtime::register(&mut routes, engine.clone());
    (
        Gateway::new(store.clone(), Arc::default(), routes.build().unwrap()),
        usage,
        engine,
        store,
        primary,
    )
}

async fn serve(gateway: Gateway, listener: TcpListener) {
    let (tcp, _) = listener.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(tcp)));
    assert!(session.read_request().await.unwrap());
    gateway
        .request_filter(&mut session, &mut gateway.new_ctx())
        .await
        .unwrap();
}

async fn client(listener: &TcpListener) -> WebSocketStream<TcpStream> {
    client_address(listener.local_addr().unwrap()).await
}

async fn client_address(address: std::net::SocketAddr) -> WebSocketStream<TcpStream> {
    let tcp = TcpStream::connect(address).await.unwrap();
    let mut request = format!("ws://{address}/v1/realtime?intent=transcription")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("authorization", "Bearer gateway-fixture".parse().unwrap());
    client_async(request, tcp).await.unwrap().0
}

async fn send(ws: &mut WebSocketStream<TcpStream>, value: Value) {
    ws.send(Message::Text(value.to_string().into()))
        .await
        .unwrap();
}
async fn next(ws: &mut WebSocketStream<TcpStream>) -> Value {
    let message = timeout(Duration::from_secs(3), ws.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    serde_json::from_str(message.to_text().unwrap()).unwrap()
}

fn update() -> Value {
    json!({"type":"session.update","event_id":"initial","session":{"type":"transcription","audio":{"input":{"transcription":{"model":"agent-default","language":"en"},"turn_detection":null}}}})
}

async fn accept_native(listener: TcpListener) -> WebSocketStream<TcpStream> {
    let (tcp, _) = listener.accept().await.unwrap();
    let mut ws = accept_async(tcp).await.unwrap();
    send(&mut ws,json!({"type":"session.created","event_id":"native_created","session":{"id":"native_session","object":"realtime.transcription_session","type":"transcription"}})).await;
    let event = next(&mut ws).await;
    assert_eq!(
        event["session"]["audio"]["input"]["transcription"]["model"],
        "fixture-model"
    );
    let mut state = event["session"].clone();
    state["id"] = json!("native_session");
    state["object"] = json!("realtime.transcription_session");
    send(&mut ws,json!({"type":"session.updated","event_id":"native_updated","session":state,"native_extension":{"keep":true}})).await;
    ws
}

async fn native_result(ws: &mut WebSocketStream<TcpStream>, index: u64, input: u64, output: u64) {
    let item = format!("item_{index}");
    send(ws,json!({"type":"input_audio_buffer.committed","event_id":format!("commit_{index}"),"item_id":item,"previous_item_id":null})).await;
    send(ws,json!({"type":"conversation.item.input_audio_transcription.delta","event_id":format!("delta_{index}"),"item_id":item,"content_index":0,"delta":"hello"})).await;
    let completed = json!({"type":"conversation.item.input_audio_transcription.completed","event_id":format!("done_{index}"),"item_id":item,"content_index":0,"transcript":"hello","usage":{"type":"tokens","input_tokens":input,"output_tokens":output,"total_tokens":input+output,"input_token_details":{"text_tokens":0,"audio_tokens":input}}});
    send(ws, completed).await;
}

#[tokio::test]
async fn routed_session_streams_two_turns_and_aggregates_attempt_usage() {
    let native = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine) = gateway(native.local_addr().unwrap(), |_| {});
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let native = tokio::spawn(async move {
        let mut ws = accept_native(native).await;
        for (index, input, output) in [(1, 3, 2), (2, 7, 4)] {
            assert_eq!(next(&mut ws).await["audio"], "AAAAAA==");
            assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.commit");
            native_result(&mut ws, index, input, output).await;
        }
        assert!(matches!(
            ws.next().await.unwrap().unwrap(),
            Message::Close(_)
        ));
        ws.flush().await.unwrap();
    });
    let server = tokio::spawn(serve(gateway, listener));
    let tcp = TcpStream::connect(address).await.unwrap();
    let mut request = format!("ws://{address}/v1/realtime?intent=transcription")
        .into_client_request()
        .unwrap();
    request
        .headers_mut()
        .insert("authorization", "Bearer gateway-fixture".parse().unwrap());
    let mut ws = client_async(request, tcp).await.unwrap().0;
    let created = next(&mut ws).await;
    assert_eq!(created["type"], "session.created");
    send(&mut ws, update()).await;
    // Pipeline audio before session.updated; initialization must retain it.
    send(
        &mut ws,
        json!({"type":"input_audio_buffer.append","audio":"AAAAAA=="}),
    )
    .await;
    send(&mut ws, json!({"type":"input_audio_buffer.commit"})).await;
    let updated = next(&mut ws).await;
    assert_eq!(updated["session"]["id"], created["session"]["id"]);
    assert_eq!(
        updated["session"]["audio"]["input"]["transcription"]["model"],
        "agent-default"
    );
    assert_eq!(updated["native_extension"]["keep"], true);
    assert_eq!(engine.realtime_admission.active(), 1);
    for index in 1..=2 {
        for kind in [
            "input_audio_buffer.committed",
            "conversation.item.input_audio_transcription.delta",
            "conversation.item.input_audio_transcription.completed",
        ] {
            let event = next(&mut ws).await;
            assert_eq!(event["type"], kind);
            assert_eq!(event["item_id"], format!("item_{index}"));
        }
        if index == 1 {
            send(
                &mut ws,
                json!({"type":"input_audio_buffer.append","audio":"AAAAAA=="}),
            )
            .await;
            send(&mut ws, json!({"type":"input_audio_buffer.commit"})).await;
        }
    }
    ws.close(None).await.unwrap();
    timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    timeout(Duration::from_secs(3), native)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(engine.realtime_admission.active(), 0);
    assert_eq!(engine.admission.active(), 0);
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].attempt_id, events[1].attempt_id);
    let terminal = &events[1];
    assert_eq!(terminal.status, AttemptStatus::Succeeded);
    assert_eq!(
        (
            terminal.usage.input,
            terminal.usage.output,
            terminal.usage.total
        ),
        (Some(10), Some(6), Some(16))
    );
    assert_eq!(terminal.audio.as_ref().unwrap().input_bytes, Some(8));
    assert_eq!(
        terminal.upstream_response_id.as_deref(),
        Some("native_session")
    );
    assert_eq!(terminal.account, "mock-account");
    assert_eq!(terminal.endpoint, "realtime");
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn configuration_timeout_closes_without_creating_a_billable_attempt() {
    let native = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine) = gateway(native.local_addr().unwrap(), |config| {
        config.limits.realtime.initialization_timeout_ms = 50;
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let connect = client(&listener);
    let serving = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(tcp)));
        session.read_request().await.unwrap();
        gateway
            .request_filter(&mut session, &mut gateway.new_ctx())
            .await
            .unwrap();
    };
    let run = async {
        let mut ws = connect.await;
        assert_eq!(next(&mut ws).await["type"], "session.created");
        assert_eq!(
            next(&mut ws).await["error"]["code"],
            "realtime_initialization_timeout"
        );
    };
    timeout(Duration::from_secs(3), async { tokio::join!(serving, run) })
        .await
        .unwrap();
    assert!(usage.events.lock().unwrap().is_empty());
    assert_eq!(engine.realtime_admission.active(), 0);
    assert!(
        timeout(Duration::from_millis(20), native.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
#[allow(clippy::result_large_err)] // Tungstenite fixes the handshake callback error type.
async fn rejected_handshake_falls_back_before_audio_and_records_both_accounts() {
    for status in [401, 402, 403, 429, 500, 501, 503, 504, 529, 599] {
        rejected_handshake_fallback(status).await;
    }
}

#[allow(clippy::result_large_err)]
async fn rejected_handshake_fallback(status: u16) {
    let primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup_url = format!("http://{}/v1", backup.local_addr().unwrap());
    let (gateway, usage, _) = gateway(primary.local_addr().unwrap(), |config| {
        let provider_id = muxwing_core::domain::ProviderId("backup".into());
        let account_id = muxwing_core::domain::AccountId("backup-account".into());
        let deployment_id = muxwing_core::domain::DeploymentId("backup-model".into());
        let mut provider = config.providers.values().next().unwrap().clone();
        provider.base_url = backup_url.parse().unwrap();
        let mut account = config.accounts.values().next().unwrap().clone();
        account.provider = provider_id.clone();
        let mut deployment = config.deployments.values().next().unwrap().clone();
        deployment.account = account_id.clone();
        deployment.priority = 1;
        config.providers.insert(provider_id, provider);
        config.accounts.insert(account_id, account);
        config.deployments.insert(deployment_id.clone(), deployment);
        let group = config.models.get_mut("agent-default").unwrap();
        group.strategy = muxwing_config::Strategy::Priority;
        group.deployments.push(deployment_id);
        group.retry.backoff_ms = 30_000;
    });
    let rejected = tokio::spawn(async move {
        let (tcp, _) = primary.accept().await.unwrap();
        let result = tokio_tungstenite::accept_hdr_async(
            tcp,
            |request: &tungstenite::handshake::server::Request,
             _response: tungstenite::handshake::server::Response| {
                assert_eq!(request.uri(), "/v1/realtime?intent=transcription");
                assert_eq!(
                    request.headers()["authorization"],
                    "Bearer upstream-fixture"
                );
                Err(http::Response::builder()
                    .status(status)
                    .header("retry-after", "30")
                    .body(Some("private account diagnosis".into()))
                    .unwrap())
            },
        )
        .await;
        assert!(result.is_err());
    });
    let accepted = tokio::spawn(async move {
        let mut ws = accept_native(backup).await;
        assert!(matches!(
            ws.next().await.unwrap().unwrap(),
            Message::Close(_)
        ));
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let run = async {
        let mut ws = client(&listener).await;
        assert_eq!(next(&mut ws).await["type"], "session.created");
        send(&mut ws, update()).await;
        let event = next(&mut ws).await;
        assert_eq!(event["type"], "session.updated");
        assert!(!event.to_string().contains("private account diagnosis"));
        ws.close(None).await.unwrap();
    };
    let serving = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(tcp)));
        session.read_request().await.unwrap();
        gateway
            .request_filter(&mut session, &mut gateway.new_ctx())
            .await
            .unwrap();
    };
    timeout(Duration::from_secs(4), async { tokio::join!(run, serving) })
        .await
        .unwrap();
    rejected.await.unwrap();
    accepted.await.unwrap();
    let events = usage.events.lock().unwrap();
    let terminal: Vec<_> = events
        .iter()
        .filter(|event| event.status.is_terminal())
        .collect();
    assert_eq!(terminal.len(), 2);
    assert_eq!(terminal[0].account, "mock-account");
    assert_eq!(terminal[0].status, AttemptStatus::Failed);
    assert_eq!(terminal[0].upstream_status, Some(status));
    assert_eq!(terminal[1].account, "backup-account");
    assert_eq!(terminal[1].status, AttemptStatus::Succeeded);
    assert_eq!(terminal[1].attempt_number, 2);
}

#[tokio::test]
async fn disconnect_during_native_setup_cancels_attempt_and_releases_permits() {
    let native = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine) = gateway(native.local_addr().unwrap(), |_| {});
    let (ready, wait) = tokio::sync::oneshot::channel();
    let native = tokio::spawn(async move {
        let (tcp, _) = native.accept().await.unwrap();
        let mut ws = accept_async(tcp).await.unwrap();
        ready.send(()).unwrap();
        // No session.created: the provider is still waiting for setup to finish.
        let result = timeout(Duration::from_secs(2), ws.next()).await.unwrap();
        assert!(
            result.is_none_or(|result| result.is_err() || matches!(result, Ok(Message::Close(_))))
        );
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let run = async {
        let mut ws = client(&listener).await;
        next(&mut ws).await;
        send(&mut ws, update()).await;
        wait.await.unwrap();
        ws.close(None).await.unwrap();
    };
    let serving = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(tcp)));
        session.read_request().await.unwrap();
        gateway
            .request_filter(&mut session, &mut gateway.new_ctx())
            .await
            .unwrap();
    };
    timeout(Duration::from_secs(3), async { tokio::join!(run, serving) })
        .await
        .unwrap();
    native.await.unwrap();
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(engine.realtime_admission.active(), 0);
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].status, AttemptStatus::Interrupted);
    assert_eq!(events[1].usage.total, None);
}

#[tokio::test]
async fn clear_ack_does_not_erase_audio_appended_after_the_clear() {
    let native = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, _) = gateway(native.local_addr().unwrap(), |_| {});
    let native = tokio::spawn(async move {
        let mut ws = accept_native(native).await;
        assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.append");
        assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.clear");
        assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.append");
        send(
            &mut ws,
            json!({"type":"input_audio_buffer.cleared","event_id":"cleared"}),
        )
        .await;
        assert!(matches!(
            ws.next().await.unwrap().unwrap(),
            Message::Close(_)
        ));
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let run = async {
        let mut ws = client(&listener).await;
        next(&mut ws).await;
        send(&mut ws, update()).await;
        next(&mut ws).await;
        send(
            &mut ws,
            json!({"type":"input_audio_buffer.append","audio":"AAAAAA=="}),
        )
        .await;
        send(&mut ws, json!({"type":"input_audio_buffer.clear"})).await;
        send(
            &mut ws,
            json!({"type":"input_audio_buffer.append","audio":"AAAAAA=="}),
        )
        .await;
        assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.cleared");
        ws.close(None).await.unwrap();
    };
    let serving = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(tcp)));
        session.read_request().await.unwrap();
        gateway
            .request_filter(&mut session, &mut gateway.new_ctx())
            .await
            .unwrap();
    };
    timeout(Duration::from_secs(3), async { tokio::join!(run, serving) })
        .await
        .unwrap();
    native.await.unwrap();
    let events = usage.events.lock().unwrap();
    assert_eq!(events[1].status, AttemptStatus::Interrupted);
    assert_eq!(events[1].audio.as_ref().unwrap().input_bytes, Some(8));
    assert_eq!(events[1].usage.total, None);
}

#[tokio::test]
async fn abnormal_upstream_close_is_not_recorded_as_a_successful_session() {
    let native = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, _) = gateway(native.local_addr().unwrap(), |_| {});
    let native = tokio::spawn(async move {
        let mut ws = accept_native(native).await;
        ws.close(Some(tungstenite::protocol::CloseFrame {
            code: tungstenite::protocol::frame::coding::CloseCode::Policy,
            reason: "private native policy reason".into(),
        }))
        .await
        .unwrap();
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let run = async {
        let mut ws = client(&listener).await;
        next(&mut ws).await;
        send(&mut ws, update()).await;
        assert_eq!(next(&mut ws).await["type"], "session.updated");
        let event = next(&mut ws).await;
        assert_eq!(event["error"]["code"], "upstream_error");
        assert!(!event.to_string().contains("private native policy reason"));
    };
    let serving = async {
        let (tcp, _) = listener.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(tcp)));
        session.read_request().await.unwrap();
        gateway
            .request_filter(&mut session, &mut gateway.new_ctx())
            .await
            .unwrap();
    };
    timeout(Duration::from_secs(3), async { tokio::join!(run, serving) })
        .await
        .unwrap();
    native.await.unwrap();
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].status, AttemptStatus::Interrupted);
    assert_eq!(events[1].error_code.as_deref(), Some("upstream_error"));
}
