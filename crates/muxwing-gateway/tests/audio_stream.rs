//! Exercise real provider adapters over Pingora sockets, including partial delivery.
use muxwing_config::{
    Config, ConfigCompiler, ConfigStore, Snapshot, credentials::LocalCredentials,
};
use muxwing_core::{
    credentials::SecretRef,
    domain::{Capability, ProviderKind},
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
use serde_json::json;
use std::{
    io::Write,
    sync::{Arc, Mutex, atomic::Ordering},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};

#[path = "audio/speech/media.rs"]
mod speech_media;
#[path = "audio/transcription.rs"]
mod transcription;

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

fn gateway(address: std::net::SocketAddr, max_response_bytes: usize) -> (Gateway, Arc<Usage>) {
    gateway_with_timeout(address, max_response_bytes, 5_000)
}

fn gateway_with_timeout(
    address: std::net::SocketAddr,
    max_response_bytes: usize,
    total_timeout_ms: u64,
) -> (Gateway, Arc<Usage>) {
    gateway_for_provider(
        address,
        max_response_bytes,
        total_timeout_ms,
        ProviderKind::OpenAi,
    )
}

fn gateway_for_provider(
    address: std::net::SocketAddr,
    max_response_bytes: usize,
    total_timeout_ms: u64,
    provider_kind: ProviderKind,
) -> (Gateway, Arc<Usage>) {
    gateway_configured(
        address,
        max_response_bytes,
        total_timeout_ms,
        provider_kind,
        |_| {},
    )
}

fn gateway_configured(
    address: std::net::SocketAddr,
    max_response_bytes: usize,
    total_timeout_ms: u64,
    provider_kind: ProviderKind,
    configure: impl FnOnce(&mut Config),
) -> (Gateway, Arc<Usage>) {
    gateway_configured_with_media(
        address,
        max_response_bytes,
        total_timeout_ms,
        provider_kind,
        configure,
        None,
    )
}

fn gateway_configured_with_media(
    address: std::net::SocketAddr,
    max_response_bytes: usize,
    total_timeout_ms: u64,
    provider_kind: ProviderKind,
    configure: impl FnOnce(&mut Config),
    media: Option<Arc<dyn muxwing_core::media::MediaStoreFactory>>,
) -> (Gateway, Arc<Usage>) {
    let mut token = tempfile::NamedTempFile::new().unwrap();
    writeln!(token, "test-key").unwrap();
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::File(token.path().into());
    for account in config.accounts.values_mut() {
        account.credential = SecretRef::File(token.path().into());
    }
    for provider in config.providers.values_mut() {
        provider.kind = provider_kind;
        provider.base_url = format!("http://{address}/v1").parse().unwrap();
    }
    for deployment in config.deployments.values_mut() {
        deployment.capabilities.insert(Capability::Speech);
        deployment.model = "tts-1".into();
    }
    for group in config.models.values_mut() {
        group.retry.total_timeout_ms = total_timeout_ms;
        group.retry.max_attempts = 2;
        group.retry.replay_ambiguous_text = true;
        group.retry.backoff_ms = 0;
    }
    config.limits.max_response_bytes = max_response_bytes;
    // Audio chunks may exceed the SSE event limit without being invalid audio.
    config.limits.max_event_bytes = 1;
    configure(&mut config);
    let mut providers = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let providers = Arc::new(providers);
    // Native Google adapter tests replace credential issuance with a static
    // loopback token, as the adapter_injection suite does.
    let mut compiler = if provider_kind == ProviderKind::Google {
        ConfigCompiler::default().with_adapters(providers.clone())
    } else {
        ConfigCompiler::new(providers.clone())
    };
    if let Some(media) = media {
        compiler = compiler.with_media(media);
    }
    let snapshot = Snapshot::compile(config, &compiler).unwrap();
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

async fn serve(gateway: Gateway, listener: TcpListener) {
    let (socket, _) = listener.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    gateway
        .request_filter(&mut session, &mut gateway.new_ctx())
        .await
        .unwrap();
}

async fn request(address: std::net::SocketAddr) -> reqwest::Response {
    reqwest::Client::builder().no_proxy().build().unwrap()
        .post(format!("http://{address}/v1/audio/speech"))
        .bearer_auth("test-key")
        .json(&json!({"model":"agent-default","input":"test","voice":"alloy","response_format":"pcm"}))
        .send().await.unwrap()
}

async fn upstream(listener: &TcpListener) -> TcpStream {
    let (socket, headers, body) = read_upstream_request(listener).await;
    assert!(headers.starts_with("post /v1/audio/speech http/1.1"));
    assert_eq!(body["model"], "tts-1");
    socket
}

async fn read_upstream_request(listener: &TcpListener) -> (TcpStream, String, serde_json::Value) {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut raw = Vec::new();
    let mut byte = [0];
    while !raw.ends_with(b"\r\n\r\n") {
        socket.read_exact(&mut byte).await.unwrap();
        raw.push(byte[0]);
    }
    let headers = String::from_utf8(raw).unwrap().to_lowercase();
    let length: usize = headers
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .unwrap()
        .parse()
        .unwrap();
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await.unwrap();
    (socket, headers, serde_json::from_slice(&body).unwrap())
}

fn verify_usage(usage: &Usage, status: AttemptStatus, first_output: bool) {
    let events = usage.events.lock().unwrap();
    assert_eq!(
        events.len(),
        2,
        "must not replay audio after it was accepted"
    );
    assert_eq!(events[0].attempt_id, events[1].attempt_id);
    let event = events.last().unwrap();
    assert_eq!(event.status, status);
    assert_eq!(event.endpoint, "audio/speech");
    assert_eq!(event.attempt_number, 1);
    assert_eq!(event.first_output_ms.is_some(), first_output);
    assert!(event.usage.total.is_none());
    assert_eq!(event.audio.as_ref().unwrap().input_characters, 4);
}

#[tokio::test]
async fn audio_arrives_before_upstream_finishes_with_fixed_or_chunked_framing() {
    for chunked in [false, true] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) = gateway(origin.local_addr().unwrap(), 16);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (ack, delivered) = oneshot::channel();
        let upstream = async {
            let mut socket = upstream(&origin).await;
            let framing = if chunked {
                "Transfer-Encoding: chunked"
            } else {
                "Content-Length: 6"
            };
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: audio/pcm\r\n{framing}\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
            socket
                .write_all(if chunked { b"1\r\n\x00\r\n" } else { b"\x00" })
                .await
                .unwrap();
            // No timer: the upstream cannot complete until a downstream byte arrives.
            delivered.await.unwrap();
            socket
                .write_all(if chunked {
                    b"5\r\n\x01\x02\x03\x04\x05\r\n0\r\n\r\n"
                } else {
                    b"\x01\x02\x03\x04\x05"
                })
                .await
                .unwrap();
        };
        let client = async {
            let mut response = request(address).await;
            assert_eq!(response.status(), 200);
            assert_eq!(
                response.headers()["content-type"],
                "application/octet-stream"
            );
            assert_eq!(response.headers()["transfer-encoding"], "chunked");
            let mut body = response.chunk().await.unwrap().unwrap().to_vec();
            assert_eq!(body, [0]);
            ack.send(()).unwrap();
            while let Some(chunk) = response.chunk().await.unwrap() {
                body.extend_from_slice(&chunk);
            }
            assert_eq!(body, [0, 1, 2, 3, 4, 5]);
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(serve(gateway, listener), upstream, client);
        })
        .await
        .unwrap();
        verify_usage(&usage, AttemptStatus::Succeeded, true);
    }
}

#[tokio::test]
async fn invalid_audio_headers_or_empty_bodies_fail_before_committing_success() {
    for headers in [
        "Content-Type: application/json\r\nContent-Length: 2",
        "Content-Type: audio/pcm\r\nContent-Length: 0",
        "Content-Type: audio/pcm\r\nContent-Length: 18",
        "Content-Type: audio/pcm",
        "Content-Type: audio/pcm\r\nTransfer-Encoding: chunked",
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) = gateway(origin.local_addr().unwrap(), 16);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let upstream = async {
            let mut socket = upstream(&origin).await;
            socket
                .write_all(
                    format!("HTTP/1.1 200 OK\r\n{headers}\r\nConnection: close\r\n\r\n").as_bytes(),
                )
                .await
                .unwrap();
            if headers.contains("chunked") {
                let _ = socket.write_all(b"0\r\n\r\n").await;
            }
        };
        let client = async {
            let response = request(address).await;
            assert_eq!(response.status(), 502, "{headers}");
            assert_eq!(
                response.json::<serde_json::Value>().await.unwrap()["error"]["code"],
                "upstream_protocol_error"
            );
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(serve(gateway, listener), upstream, client);
        })
        .await
        .unwrap();
        verify_usage(&usage, AttemptStatus::Failed, false);
    }
}

#[tokio::test]
async fn partial_audio_failures_abort_downstream_and_never_replay() {
    // Truncated fixed length, missing chunk terminator, incomplete PCM sample,
    // and cumulative overflow after a valid first chunk.
    for (framing, tail) in [
        ("Content-Length: 4", &b""[..]),
        ("Transfer-Encoding: chunked", &b""[..]),
        ("Transfer-Encoding: chunked", &b"1\r\n\x02\r\n0\r\n\r\n"[..]),
        (
            "Transfer-Encoding: chunked",
            &b"4\r\n\x02\x03\x04\x05\r\n0\r\n\r\n"[..],
        ),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) = gateway(origin.local_addr().unwrap(), 4);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (ack, delivered) = oneshot::channel();
        let upstream = async {
            let mut socket = upstream(&origin).await;
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: audio/pcm\r\n{framing}\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
            socket
                .write_all(if framing.contains("chunked") {
                    b"2\r\n\x00\x01\r\n"
                } else {
                    b"\x00\x01"
                })
                .await
                .unwrap();
            delivered.await.unwrap();
            let _ = socket.write_all(tail).await;
        };
        let client = async {
            let mut response = request(address).await;
            assert_eq!(response.status(), 200);
            assert_eq!(response.chunk().await.unwrap().unwrap().as_ref(), &[0, 1]);
            ack.send(()).unwrap();
            loop {
                match response.chunk().await {
                    Ok(Some(_)) => {}
                    Ok(None) => panic!("partial audio must not look complete"),
                    Err(_) => break,
                }
            }
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(serve(gateway, listener), upstream, client);
        })
        .await
        .unwrap();
        verify_usage(&usage, AttemptStatus::Failed, true);
    }
}

#[tokio::test]
async fn dropping_the_audio_client_cancels_the_upstream_without_replay() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway(origin.local_addr().unwrap(), 16);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let upstream = async {
        let mut socket = upstream(&origin).await;
        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: audio/pcm\r\nContent-Length: 6\r\n\r\n\x00\x01",
            )
            .await
            .unwrap();
        let mut byte = [0];
        assert_eq!(socket.read(&mut byte).await.unwrap(), 0);
    };
    let client = async {
        let mut response = request(address).await;
        assert_eq!(response.chunk().await.unwrap().unwrap().as_ref(), &[0, 1]);
        drop(response);
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(serve(gateway, listener), upstream, client);
    })
    .await
    .unwrap();
    verify_usage(&usage, AttemptStatus::Interrupted, true);
    assert_eq!(
        usage
            .events
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .error_code
            .as_deref(),
        Some("client_disconnected")
    );
}

#[tokio::test]
async fn the_total_deadline_interrupts_audio_and_flushes_final_accounting() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway_with_timeout(origin.local_addr().unwrap(), 16, 1_000);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let upstream = async {
        let mut socket = upstream(&origin).await;
        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: audio/pcm\r\nContent-Length: 6\r\n\r\n\x00\x01",
            )
            .await
            .unwrap();
        let mut byte = [0];
        assert_eq!(socket.read(&mut byte).await.unwrap(), 0);
    };
    let client = async {
        let mut response = request(address).await;
        assert_eq!(response.chunk().await.unwrap().unwrap().as_ref(), &[0, 1]);
        assert!(response.chunk().await.is_err());
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(serve(gateway, listener), upstream, client);
    })
    .await
    .unwrap();
    verify_usage(&usage, AttemptStatus::Interrupted, true);
    assert_eq!(
        usage
            .events
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .error_code
            .as_deref(),
        Some("cancelled_or_deadline")
    );
}
