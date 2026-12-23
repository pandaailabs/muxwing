//! A deliberately different wire protocol proves execution has no vendor branches.
use bytes::Bytes;
use http::{HeaderMap, Method};
use muxwing_config::{Config, ConfigStore, Snapshot};
use muxwing_core::providers::DecodedResponse;
use muxwing_core::{
    credentials::{CredentialError, Secret, SecretRef, UpstreamCredential},
    domain::{AccountId, DeploymentId, ProviderKind},
    providers::{
        AdapterContext, AdapterError, AdapterResolver, OpenAiRequest, Operation, ProviderAdapter,
        ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk, UpstreamRequest,
    },
    usage::{UsageEnqueueError, UsageMetrics, UsagePermit, UsageRecord, UsageSink},
};
use muxwing_gateway::{
    execution::ExecutionEngine,
    gateway::Gateway,
    handlers,
    routes::RouteBuilder,
    routing::{AccountPool, PolicyRegistry, register_builtin_policies},
};
use pingora::{
    prelude::{ProxyHttp, Session},
    protocols::l4::stream::Stream,
};
use serde_json::{Value, json};
use std::{
    io::Write,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

#[path = "adapter_injection/ambiguous_replay.rs"]
mod ambiguous_replay;
#[path = "adapter_injection/dashscope_application.rs"]
mod dashscope_application;
#[path = "adapter_injection/dashscope_images.rs"]
mod dashscope_images;
#[path = "adapter_injection/decisions.rs"]
mod decisions;
#[path = "adapter_injection/deferred.rs"]
mod deferred;
#[path = "adapter_injection/errors.rs"]
mod errors;
#[path = "adapter_injection/fallback.rs"]
mod fallback;
#[cfg(feature = "google")]
#[path = "adapter_injection/google_cache.rs"]
mod google_cache;
#[cfg(feature = "google")]
#[path = "adapter_injection/google_images.rs"]
mod google_images;
#[cfg(feature = "google")]
#[path = "adapter_injection/google_transcription.rs"]
mod google_transcription;
#[path = "adapter_injection/hard_disable.rs"]
mod hard_disable;
#[path = "adapter_injection/image_compatibility.rs"]
mod image_compatibility;
#[cfg(feature = "google")]
#[path = "adapter_injection/image_reference_formats.rs"]
mod image_reference_formats;
#[path = "adapter_injection/json_reasoning.rs"]
mod json_reasoning;
#[path = "adapter_injection/model_defaults.rs"]
mod model_defaults;
#[path = "adapter_injection/openrouter_images.rs"]
mod openrouter_images;

#[path = "adapter_injection/error_routes.rs"]
mod error_routes;
#[path = "adapter_injection/first_response_budget.rs"]
mod first_response_budget;
#[cfg(feature = "google")]
#[path = "adapter_injection/parameter_compatibility.rs"]
mod parameter_compatibility;
#[path = "adapter_injection/parameter_mapping.rs"]
mod parameter_mapping;
#[path = "adapter_injection/priority_weighted.rs"]
mod priority_weighted;
#[path = "adapter_injection/protocol_fallback.rs"]
mod protocol_fallback;
#[path = "adapter_injection/responses.rs"]
mod responses;
#[path = "adapter_injection/responses_incomplete.rs"]
mod responses_incomplete;
#[path = "adapter_injection/responses_request.rs"]
mod responses_request;
#[path = "adapter_injection/routing_labels.rs"]
mod routing_labels;
#[cfg(feature = "google")]
#[path = "adapter_injection/seedream_watermark.rs"]
mod seedream_watermark;
#[path = "adapter_injection/uploads.rs"]
mod uploads;

struct NativeAdapter;
impl ProviderAdapter for NativeAdapter {
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        let mut headers = HeaderMap::new();
        headers.insert("x-native-key", context.credential.expose().parse().unwrap());
        headers.insert("content-type", "application/json".parse().unwrap());
        Ok(UpstreamRequest {
            method: Method::PUT,
            path: format!("{}/infer?version=2", context.base_url.path()),
            headers,
            body: Bytes::from(json!({"deployment":context.upstream_model,"streaming":request.stream.unwrap_or(false)}).to_string()).into(),
        })
    }
    fn response_decoder(
        &self,
        request: &OpenAiRequest,
        max_event_bytes: usize,
    ) -> Box<dyn ResponseDecoder> {
        Box::new(NativeDecoder {
            metadata: ResponseMetadata::default(),
            pending: Vec::new(),
            max_event_bytes,
            done: false,
            finish_at_eof: request.fields.contains_key("stream_options"),
            audio: request.fields.contains_key("voice"),
        })
    }
}
struct NativeDecoder {
    metadata: ResponseMetadata,
    pending: Vec<u8>,
    max_event_bytes: usize,
    done: bool,
    finish_at_eof: bool,
    audio: bool,
}
impl NativeDecoder {
    fn normalize(&mut self, raw: &[u8]) -> Result<Value, AdapterError> {
        let value: Value =
            serde_json::from_slice(raw).map_err(|_| AdapterError::InvalidResponse)?;
        self.metadata.response_id = value["native_id"].as_str().map(str::to_owned);
        self.metadata.actual_model = Some("native-model".into());
        self.metadata.usage.total = value["billed"].as_u64();
        Ok(
            json!({"id":value["native_id"],"choices":[{"message":{"role":"assistant","content":value["answer"]}}]}),
        )
    }
}
impl ResponseDecoder for NativeDecoder {
    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        Ok(if headers["content-type"] == "application/x-ndjson" {
            ResponseMode::Sse
        } else {
            ResponseMode::Buffered
        })
    }
    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        if self.audio {
            let normalized = self.normalize(&body)?;
            return Ok(DecodedResponse::Audio {
                bytes: Bytes::copy_from_slice(
                    normalized["choices"][0]["message"]["content"]
                        .as_str()
                        .unwrap()
                        .as_bytes(),
                ),
                format: muxwing_core::protocol::speech::AudioFormat::Pcm,
            });
        }
        Ok(DecodedResponse::Json(Bytes::from(
            self.normalize(&body)?.to_string(),
        )))
    }
    fn stream(&mut self, chunk: Bytes) -> Result<StreamChunk, AdapterError> {
        self.pending.extend_from_slice(&chunk);
        if self.pending.len() > self.max_event_bytes {
            return Err(AdapterError::InvalidEvent);
        }
        let mut output = String::new();
        while let Some(end) = self.pending.iter().position(|b| *b == b'\n') {
            let line: Vec<_> = self.pending.drain(..=end).collect();
            if line == b"END\n" {
                self.done = true;
                if !self.finish_at_eof {
                    output.push_str("data: [DONE]\n\n");
                }
            } else {
                output.push_str(&format!("data: {}\n\n", self.normalize(&line)?));
            }
        }
        Ok(StreamChunk {
            has_output: !output.is_empty(),
            terminal: self.done && !self.finish_at_eof,
            bytes: Bytes::from(output),
        })
    }
    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        if self.done && self.pending.is_empty() {
            if self.finish_at_eof {
                self.metadata.usage.total = Some(9);
                Ok(Bytes::from_static(
                    b"data: {\"choices\":[],\"usage\":{\"total_tokens\":9}}\n\ndata: [DONE]\n\n",
                ))
            } else {
                Ok(Bytes::new())
            }
        } else {
            Err(AdapterError::MissingTerminal)
        }
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}
struct Adapters {
    registered: bool,
}
impl AdapterResolver for Adapters {
    fn resolve(&self, provider: ProviderKind, endpoint: Operation) -> Option<&dyn ProviderAdapter> {
        (self.registered
            && provider == ProviderKind::Google
            && matches!(endpoint, Operation::Chat | Operation::Speech))
        .then_some(&NativeAdapter)
    }
}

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
        if self.metrics.worker_unavailable.load(Ordering::Acquire) {
            return Err(UsageEnqueueError::Unavailable);
        }
        self.metrics.reserved.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .reserved_bytes
            .fetch_add(4096, Ordering::Relaxed);
        Ok(UsagePermit::from_reserved(self.metrics.clone(), 4096))
    }
    fn try_record(
        &self,
        event: UsageRecord,
        _permit: UsagePermit,
    ) -> Result<(), UsageEnqueueError> {
        self.events.lock().unwrap().push(event);
        Ok(())
    }
}

fn gateway(url: &str, registered: bool) -> (Gateway, Arc<Usage>) {
    gateway_with_snapshot(url, registered, |_| {})
}

fn gateway_with_snapshot(
    url: &str,
    registered: bool,
    configure: impl FnOnce(&mut Snapshot),
) -> (Gateway, Arc<Usage>) {
    gateway_with_adapters(url, Arc::new(Adapters { registered }), configure)
}

fn gateway_with_adapters(
    url: &str,
    adapters: Arc<dyn AdapterResolver>,
    configure: impl FnOnce(&mut Snapshot),
) -> (Gateway, Arc<Usage>) {
    let (gateway, usage, _, _, _) = gateway_components(url, adapters, configure);
    (gateway, usage)
}

type GatewayComponents = (
    Gateway,
    Arc<Usage>,
    Arc<ExecutionEngine>,
    Arc<ConfigStore>,
    Arc<muxwing_gateway::routing::Concurrency>,
);

fn gateway_components(
    url: &str,
    adapters: Arc<dyn AdapterResolver>,
    configure: impl FnOnce(&mut Snapshot),
) -> GatewayComponents {
    let mut token = tempfile::NamedTempFile::new().unwrap();
    writeln!(token, "test-key").unwrap();
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::File(token.path().into());
    for account in config.accounts.values_mut() {
        account.credential = SecretRef::File(token.path().into());
    }
    for provider in config.providers.values_mut() {
        provider.kind = ProviderKind::Google;
        provider.base_url = url.parse().unwrap();
    }
    let mut snapshot =
        Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).unwrap();
    configure(&mut snapshot);
    // Fixtures can add deployments and operations after compilation. Refresh
    // their target identities just as production config compilation does, while
    // retaining injected credentials/media test doubles.
    snapshot.circuit_bindings.clear();
    for id in snapshot.config.deployments.keys() {
        for operation in Operation::ALL {
            snapshot.circuit_bindings.insert(
                (id.clone(), operation),
                snapshot.config.circuit_binding(id, operation).unwrap(),
            );
        }
    }
    let config = Arc::new(ConfigStore::new(snapshot));
    let usage = Arc::new(Usage::default());
    let mut policies = PolicyRegistry::default();
    register_builtin_policies(&mut policies).unwrap();
    let accounts = AccountPool::new(Arc::new(policies));
    let primary = accounts.state(&AccountId("mock-account".into()));
    let engine = Arc::new(ExecutionEngine::new(
        config.clone(),
        usage.clone(),
        adapters,
        accounts,
    ));
    let mut routes = RouteBuilder::default();
    handlers::inference::register(&mut routes, engine.clone());
    (
        Gateway::new(config.clone(), Arc::default(), routes.build().unwrap()),
        usage,
        engine,
        config,
        primary,
    )
}

async fn request(gateway: Gateway, stream: bool) -> (u16, String, String) {
    request_with_usage(gateway, stream, false).await
}

async fn request_with_usage(gateway: Gateway, stream: bool, usage: bool) -> (u16, String, String) {
    let mut body = json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],"stream":stream});
    if usage {
        body["stream_options"] = json!({"include_usage":true});
    }
    request_body(gateway, "/v1/chat/completions", body).await
}

async fn request_body(gateway: Gateway, path: &str, body: Value) -> (u16, String, String) {
    request_body_ref(&gateway, path, body).await
}

async fn request_body_ref(gateway: &Gateway, path: &str, body: Value) -> (u16, String, String) {
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    request_body_with_client(gateway, path, body, &client, Duration::from_secs(5)).await
}

async fn request_body_with_client(
    gateway: &Gateway,
    path: &str,
    body: Value,
    client: &reqwest::Client,
    deadline: Duration,
) -> (u16, String, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(socket)));
        assert!(session.as_downstream_mut().read_request().await.unwrap());
        let mut ctx = gateway.new_ctx();
        gateway
            .request_filter(&mut session, &mut ctx)
            .await
            .unwrap();
        gateway.logging(&mut session, None, &mut ctx).await;
    };
    let client = async {
        let response = client
            .post(format!("http://{address}{path}"))
            .bearer_auth("test-key")
            .json(&body)
            .send()
            .await
            .unwrap();
        (
            response.status().as_u16(),
            response.headers()["content-type"]
                .to_str()
                .unwrap()
                .to_owned(),
            response.text().await.unwrap(),
        )
    };
    timeout(deadline, async { tokio::join!(server, client).1 })
        .await
        .unwrap()
}

#[tokio::test]
async fn json_upstream_audio_reaches_the_registered_speech_route_as_binary() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway_with_snapshot(
        &format!("http://{}/native", listener.local_addr().unwrap()),
        true,
        |snapshot| {
            for deployment in snapshot.config.deployments.values_mut() {
                deployment
                    .capabilities
                    .insert(muxwing_core::domain::Capability::Speech);
            }
        },
    );
    let upstream = async {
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
        socket.read_exact(&mut vec![0; length]).await.unwrap();
        let body =
            json!({"native_id":"speech-1","answer":"\u{0000}\u{0001}\u{0000}\u{0002}","billed":7})
                .to_string();
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
    };
    let (_, (status, content_type, body)) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            upstream,
            request_body(
                gateway,
                "/v1/audio/speech",
                json!({"model":"agent-default","input":"test","voice":"test"})
            )
        )
    })
    .await
    .unwrap();
    assert_eq!(status, 200);
    assert_eq!(content_type, "application/octet-stream");
    assert_eq!(body.as_bytes(), &[0, 1, 0, 2]);
    let events = usage.events.lock().unwrap();
    let last = events.last().unwrap();
    assert_eq!(last.endpoint, "audio/speech");
    assert_eq!(last.status, muxwing_core::usage::AttemptStatus::Succeeded);
}

#[tokio::test]
async fn native_stream_flushes_final_usage_at_eof_with_or_without_prior_output() {
    for prefix in [
        "",
        "{\"native_id\":\"native-1\",\"answer\":\"hello\",\"billed\":7}\n",
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) = gateway(
            &format!("http://{}/native", listener.local_addr().unwrap()),
            true,
        );
        let upstream = async {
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
            socket.read_exact(&mut vec![0; length]).await.unwrap();
            let body = format!("{prefix}END\n");
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
            for chunk in body.as_bytes().chunks(3) {
                socket.write_all(chunk).await.unwrap();
                tokio::task::yield_now().await;
            }
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
            tokio::join!(upstream, request_with_usage(gateway, true, true))
        })
        .await
        .unwrap();
        assert_eq!(status, 200);
        assert_eq!(body.matches("[DONE]").count(), 1);
        assert!(body.ends_with(
            "data: {\"choices\":[],\"usage\":{\"total_tokens\":9}}\n\ndata: [DONE]\n\n"
        ));
        assert_eq!(
            usage.events.lock().unwrap().last().unwrap().usage.total,
            Some(9)
        );
    }
}

#[tokio::test]
async fn injected_adapter_controls_request_json_stream_and_accounting() {
    for (stream, accounting_available) in
        [(false, true), (true, true), (false, false), (true, false)]
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) =
            gateway_with_snapshot("http://default-origin.invalid/unused", true, |snapshot| {
                for provider in snapshot.config.providers.values_mut() {
                    provider.endpoints.insert(
                        Operation::Chat,
                        muxwing_config::ProviderEndpoint {
                            base_url: format!("http://{}/native", listener.local_addr().unwrap())
                                .parse()
                                .unwrap(),
                            discovery: None,
                        },
                    );
                }
            });
        usage
            .metrics
            .worker_unavailable
            .store(!accounting_available, Ordering::Release);
        let upstream = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut raw = Vec::new();
            let mut byte = [0];
            while !raw.ends_with(b"\r\n\r\n") {
                socket.read_exact(&mut byte).await.unwrap();
                raw.push(byte[0]);
            }
            let headers = String::from_utf8(raw).unwrap().to_lowercase();
            assert!(headers.starts_with("put /native/infer?version=2 http/1.1\r\n"));
            assert!(headers.contains(&format!("host: {}", listener.local_addr().unwrap())));
            assert!(headers.contains("x-native-key: test-key"));
            assert!(!headers.contains("authorization:"));
            let size = headers
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .unwrap()
                .parse()
                .unwrap();
            let mut body = vec![0; size];
            socket.read_exact(&mut body).await.unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"deployment":"fixture-model","streaming":stream})
            );
            let value = json!({"native_id":"native-1","answer":"hello","billed":7}).to_string();
            let (kind, body) = if stream {
                ("application/x-ndjson", format!("{value}\nEND\n"))
            } else {
                ("application/json", value)
            };
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: {kind}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
            for chunk in body.as_bytes().chunks(3) {
                socket.write_all(chunk).await.unwrap();
            }
        };
        let (_, (status, kind, body)) = timeout(Duration::from_secs(5), async {
            tokio::join!(upstream, request(gateway, stream))
        })
        .await
        .unwrap();
        assert_eq!(status, 200);
        assert!(body.contains("hello"));
        assert!(!body.contains("native_id"));
        if stream {
            assert_eq!(kind, "text/event-stream");
            assert!(body.ends_with("data: [DONE]\n\n"));
        } else {
            assert_eq!(
                serde_json::from_str::<Value>(&body).unwrap()["id"],
                "native-1"
            );
        }
        let events = usage.events.lock().unwrap();
        assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
        if !accounting_available {
            assert!(events.is_empty());
            assert_eq!(usage.metrics.lost_events.load(Ordering::Relaxed), 2);
            continue;
        }
        assert_eq!(events.len(), 2);
        let end = &events[1];
        assert_eq!(end.status, muxwing_core::usage::AttemptStatus::Succeeded);
        assert!(!end.provider.is_empty());
        assert!(!end.account.is_empty());
        assert_eq!(end.usage.total, Some(7));
        assert_eq!(end.actual_model.as_deref(), Some("native-model"));
        assert_eq!(end.upstream_response_id.as_deref(), Some("native-1"));
        assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn missing_adapter_fails_before_connecting_or_accounting() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway(
        &format!("http://{}/native", listener.local_addr().unwrap()),
        false,
    );
    let (status, _, body) = request(gateway, false).await;
    assert_eq!(status, 501);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
        "adapter_not_available"
    );
    assert!(usage.events.lock().unwrap().is_empty());
    assert!(
        timeout(Duration::from_millis(20), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn missing_adapter_skips_to_supported_candidate_without_spending_attempt_budget() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway_with_snapshot(
        &format!("http://{}/native", listener.local_addr().unwrap()),
        true,
        |snapshot| {
            let provider = snapshot.config.providers.values().next().unwrap().clone();
            for primary in snapshot.config.providers.values_mut() {
                primary.kind = ProviderKind::OpenAi;
            }
            let provider_id = muxwing_core::domain::ProviderId("supported".into());
            snapshot
                .config
                .providers
                .insert(provider_id.clone(), provider);
            let original = snapshot.config.deployments.values().next().unwrap().clone();
            let mut backup = original.clone();
            let mut account = snapshot.config.accounts[&original.account].clone();
            account.provider = provider_id;
            backup.account = AccountId("supported".into());
            backup.model = "supported-model".into();
            backup.priority = 10;
            snapshot
                .config
                .accounts
                .insert(backup.account.clone(), account);
            let backup_id = DeploymentId("supported".into());
            snapshot
                .config
                .deployments
                .insert(backup_id.clone(), backup);
            let group = snapshot.config.models.get_mut("agent-default").unwrap();
            group.deployments.push(backup_id);
            group.retry.max_attempts = 1;
            *snapshot = Snapshot::compile(
                snapshot.config.clone(),
                &muxwing_config::ConfigCompiler::default(),
            )
            .unwrap();
        },
    );
    let upstream = async {
        let (mut session, body) = fallback::receive(&listener).await;
        assert_eq!(body["deployment"], "supported-model");
        fallback::reply(
            &mut session,
            200,
            json!({"native_id":"supported","answer":"hello","billed":7}),
        )
        .await;
    };
    let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
        tokio::join!(upstream, request(gateway, false))
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(usage.events.lock().unwrap().len(), 2);
    assert_eq!(usage.events.lock().unwrap()[1].attempt_number, 1);
    assert_eq!(usage.metrics.reserved.load(Ordering::Acquire), 0);
}

struct ManagedCredential {
    value: Option<&'static str>,
    pending: bool,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl UpstreamCredential for ManagedCredential {
    async fn token(&self) -> Result<Secret, CredentialError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        if self.pending {
            std::future::pending::<()>().await;
        }
        Secret::parse(
            self.value.unwrap_or(""),
            &SecretRef::Env("test-managed-key".into()),
        )
    }
}

#[tokio::test]
async fn credential_failures_obey_the_deadline_and_do_not_create_upstream_usage() {
    for pending in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let credential = Arc::new(ManagedCredential {
            value: None,
            pending,
            calls: AtomicUsize::new(0),
        });
        let (gateway, usage) = gateway_with_snapshot(
            &format!("http://{}/native", listener.local_addr().unwrap()),
            true,
            |snapshot| {
                let group = snapshot.config.models.get_mut("agent-default").unwrap();
                group.retry.total_timeout_ms = 50;
                for account in snapshot.credentials.values_mut() {
                    *account = credential.clone();
                }
            },
        );
        let (status, _, body) = request(gateway, false).await;
        assert_eq!(status, if pending { 504 } else { 503 });
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
            if pending {
                "deadline_exceeded"
            } else {
                "credential_unavailable"
            }
        );
        assert_eq!(credential.calls.load(Ordering::Relaxed), 1);
        assert!(usage.events.lock().unwrap().is_empty());
        assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
        assert!(
            timeout(Duration::from_millis(20), listener.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn credential_failure_skips_the_account_and_falls_back_with_a_fresh_token() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let failed = Arc::new(ManagedCredential {
        value: None,
        pending: false,
        calls: AtomicUsize::new(0),
    });
    let healthy = Arc::new(ManagedCredential {
        value: Some("fresh-token"),
        pending: false,
        calls: AtomicUsize::new(0),
    });
    let (gateway, usage) = gateway_with_snapshot(
        &format!("http://{}/native", listener.local_addr().unwrap()),
        true,
        |snapshot| {
            for account in snapshot.config.accounts.values_mut() {
                account.circuit_breaker.failure_threshold = 1;
            }
            let original = snapshot.config.deployments.values().next().unwrap().clone();
            let account = snapshot.config.accounts[&original.account].clone();
            snapshot
                .credentials
                .insert(original.account.clone(), failed.clone());
            let mut duplicate = original.clone();
            duplicate.priority = 1;
            snapshot
                .config
                .deployments
                .insert(DeploymentId("same-account".into()), duplicate);
            let mut fallback = original;
            fallback.account = AccountId("fallback-account".into());
            fallback.priority = 2;
            snapshot
                .config
                .accounts
                .insert(fallback.account.clone(), account);
            snapshot
                .credentials
                .insert(fallback.account.clone(), healthy.clone());
            snapshot
                .config
                .deployments
                .insert(DeploymentId("fallback".into()), fallback);
            let group = snapshot.config.models.get_mut("agent-default").unwrap();
            group.strategy = muxwing_config::Strategy::Priority;
            group.deployments.extend([
                DeploymentId("same-account".into()),
                DeploymentId("fallback".into()),
            ]);
            group.retry.max_attempts = 2;
        },
    );
    let upstream = async {
        for _ in 0..3 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut raw = Vec::new();
            let mut byte = [0];
            while !raw.ends_with(b"\r\n\r\n") {
                socket.read_exact(&mut byte).await.unwrap();
                raw.push(byte[0]);
            }
            let headers = String::from_utf8(raw).unwrap().to_lowercase();
            assert!(headers.contains("x-native-key: fresh-token\r\n"));
            let length: usize = headers
                .lines()
                .find_map(|line| line.strip_prefix("content-length: "))
                .unwrap()
                .parse()
                .unwrap();
            socket.read_exact(&mut vec![0; length]).await.unwrap();
            let body =
                json!({"native_id":"native-fallback","answer":"hello","billed":7}).to_string();
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        }
    };
    let client = async {
        for _ in 0..3 {
            let (status, _, body) = request_body_ref(
                &gateway,
                "/v1/chat/completions",
                json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}]}),
            )
            .await;
            assert_eq!(status, 200, "{body}");
        }
    };
    use tracing::instrument::WithSubscriber;
    errors::init_log_capture();
    let logs = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .without_time()
        .with_writer(Mutex::new(logs.reopen().unwrap()))
        .finish();
    timeout(Duration::from_secs(5), async {
        tokio::join!(upstream, client);
    })
    .with_subscriber(subscriber)
    .await
    .unwrap();
    let messages = std::fs::read_to_string(logs.path()).unwrap();
    let failures: Vec<Value> = messages
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .filter(|e| e["error_code"] == "credential_unavailable")
        .collect();
    assert_eq!(failures.len(), 2);
    assert!(failures.iter().all(|e| {
        e["level"] == "ERROR"
            && e["account"] == "mock-account"
            && e.get("attempt_id").is_none()
            && e.get("upstream_error_message").is_none()
    }));
    assert!(!messages.contains("fresh-token"));
    assert_eq!(failed.calls.load(Ordering::Relaxed), 2);
    assert_eq!(healthy.calls.load(Ordering::Relaxed), 3);
    let records = usage.events.lock().unwrap();
    assert_eq!(records.len(), 6);
    let completed = &records[1];
    assert_eq!(completed.account, "fallback-account");
    assert_eq!(completed.attempt_number, 1);
    assert_eq!(
        completed.retry_reason.as_deref(),
        Some("credential_unavailable")
    );
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}
