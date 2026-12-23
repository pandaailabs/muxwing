//! Exercises the routed native branch through a real Pingora HTTP upgrade/socket.
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use muxwing_config::{
    Config, ConfigCompiler, ConfigStore, Snapshot, credentials::LocalCredentials,
};
use muxwing_core::{
    credentials::SecretRef,
    domain::{Capability, ProviderKind},
    providers::{
        AdapterError, AudioUsage, ResponseMetadata,
        realtime::{
            ConnectError, RealtimeAdapter, RealtimeConnector, RealtimeContext, RealtimeLimits,
            RealtimeSession,
            native::{
                NativeContext, NativeLimits, NativeOutput, NativeTranscriptionAdapter,
                NativeTranscriptionSession, SegmentId,
            },
            vad::{VadEngineKind, VadFactory, VadFormat, VadSession},
        },
    },
    usage::{AttemptStatus, UsageEnqueueError, UsageMetrics, UsagePermit, UsageRecord, UsageSink},
};
use muxwing_gateway::{
    execution::ExecutionEngine,
    gateway::Gateway,
    handlers,
    routes::RouteBuilder,
    routing::{AccountPool, PolicyRegistry, register_builtin_policies},
};
use muxwing_providers::{compatible::CompatibleProvider, registry::ProviderRegistry};
use pingora::{
    prelude::{ProxyHttp, Session},
    protocols::l4::stream::Stream,
};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Notify, Semaphore},
    task::JoinHandle,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message, client::IntoClientRequest},
};

const WAIT: Duration = Duration::from_secs(3);
const SOURCE_RATE: u32 = 24_000;
const SOURCE_FRAME_SAMPLES: usize = 768;
const NATIVE_SEGMENT_BYTES: usize = 4096;

#[cfg(feature = "google")]
#[path = "native_realtime/handshake.rs"]
mod handshake;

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

#[derive(Default)]
struct Trace {
    connections: AtomicUsize,
    legacy_connections: AtomicUsize,
    languages: Mutex<Vec<Option<String>>>,
    appends: Mutex<Vec<(usize, SegmentId, Bytes)>>,
    ends: Mutex<Vec<(usize, SegmentId)>>,
    closed: AtomicUsize,
    fail_append: AtomicBool,
    block_append: AtomicBool,
    early_eof: AtomicBool,
    append_entered: Notify,
    end_entered: Notify,
    close_entered: Notify,
    max_segment_bytes: Option<usize>,
    max_connection_duration: Option<Duration>,
    reconnect_after_segment: Option<bool>,
    append_gate: Option<Arc<Semaphore>>,
    final_gate: Option<Arc<Semaphore>>,
}
impl Trace {
    fn original_audio(&self) -> Vec<u8> {
        self.appends
            .lock()
            .unwrap()
            .iter()
            .flat_map(|(_, _, bytes)| bytes.iter().copied())
            .collect()
    }
}

struct Adapter(Arc<Trace>);
#[async_trait::async_trait]
impl RealtimeAdapter for Adapter {
    fn native_transcription(&self) -> Option<&dyn NativeTranscriptionAdapter> {
        Some(self)
    }
    async fn connect(
        &self,
        _: RealtimeContext<'_>,
        _: Arc<dyn RealtimeConnector>,
    ) -> Result<Box<dyn RealtimeSession>, ConnectError> {
        self.0.legacy_connections.fetch_add(1, Ordering::Relaxed);
        Err(
            AdapterError::UnsupportedParameter("test native recognition must use its typed bridge")
                .into(),
        )
    }
}
#[async_trait::async_trait]
impl NativeTranscriptionAdapter for Adapter {
    fn validate_native(
        &self,
        session: &muxwing_core::protocol::realtime::TranscriptionSession,
        _limits: &RealtimeLimits,
        _options: &serde_json::Map<String, Value>,
        _model: &str,
    ) -> Result<(), AdapterError> {
        if session
            .config
            .audio
            .input
            .transcription
            .as_ref()
            .and_then(|transcription| transcription.language.as_deref())
            == Some("bad")
        {
            return Err(AdapterError::UnsupportedParameter(
                "test vendor does not accept this language",
            ));
        }
        session.config.audio.input.format.validate()
    }

    async fn connect_native(
        &self,
        context: NativeContext<'_>,
        _: Arc<dyn RealtimeConnector>,
    ) -> Result<Box<dyn NativeTranscriptionSession>, ConnectError> {
        assert!(
            context.session.config.audio.input.turn_detection.is_none(),
            "local VAD must not enter vendor configuration"
        );
        assert_eq!(
            context.session.config.audio.input.format.rate,
            Some(SOURCE_RATE)
        );
        self.0.languages.lock().unwrap().push(
            context
                .session
                .config
                .audio
                .input
                .transcription
                .as_ref()
                .and_then(|transcription| transcription.language.clone()),
        );
        let connection = self.0.connections.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(Native {
            trace: self.0.clone(),
            connection,
            metadata: ResponseMetadata {
                actual_model: Some(context.adapter.upstream_model.into()),
                response_id: Some(format!("native-rpc-{connection}")),
                audio: Some(AudioUsage::default()),
                ..Default::default()
            },
            segment: None,
            output: VecDeque::new(),
            ended: false,
        }))
    }
}

struct Native {
    trace: Arc<Trace>,
    connection: usize,
    metadata: ResponseMetadata,
    segment: Option<(SegmentId, usize)>,
    output: VecDeque<NativeOutput>,
    ended: bool,
}
#[async_trait::async_trait]
impl NativeTranscriptionSession for Native {
    fn limits(&self) -> NativeLimits {
        NativeLimits {
            max_segment_bytes: self.trace.max_segment_bytes.unwrap_or(NATIVE_SEGMENT_BYTES),
            max_connection_duration: self.trace.max_connection_duration,
            reconnect_after_segment: self.trace.reconnect_after_segment.unwrap_or(true),
        }
    }
    async fn append(&mut self, segment: SegmentId, audio: Bytes) -> Result<(), AdapterError> {
        if self.ended {
            return Err(AdapterError::AfterTerminal);
        }
        if audio.is_empty() || !audio.len().is_multiple_of(2) {
            return Err(AdapterError::InvalidEvent);
        }
        let buffered = match self.segment {
            Some((id, bytes)) if id == segment => bytes,
            Some(_) => return Err(AdapterError::InvalidEvent),
            None => 0,
        };
        if audio.len() > self.limits().max_segment_bytes.saturating_sub(buffered) {
            return Err(AdapterError::InvalidEvent);
        }
        self.trace
            .appends
            .lock()
            .unwrap()
            .push((self.connection, segment, audio.clone()));
        self.trace.append_entered.notify_one();
        // Cancellation leaves an ambiguous write unusable, just like the real provider.
        self.ended = true;
        self.metadata.failed = true;
        if let Some(gate) = &self.trace.append_gate {
            gate.acquire()
                .await
                .map_err(|_| AdapterError::UpstreamUnavailable)?
                .forget();
        }
        if self.trace.block_append.load(Ordering::Relaxed) {
            std::future::pending::<()>().await;
        }
        if self.trace.fail_append.load(Ordering::Relaxed) {
            self.metadata.failed = true;
            return Err(AdapterError::UpstreamUnavailable);
        }
        self.ended = false;
        self.metadata.failed = false;
        self.segment = Some((segment, buffered + audio.len()));
        let usage = self.metadata.audio.as_mut().unwrap();
        usage.input_bytes = Some(usage.input_bytes.unwrap_or_default() + audio.len() as u64);
        usage.input_duration_seconds =
            Some(usage.input_bytes.unwrap() as f64 / f64::from(SOURCE_RATE * 2));
        Ok(())
    }
    async fn end_segment(&mut self, segment: SegmentId) -> Result<(), AdapterError> {
        if self.ended {
            return Err(AdapterError::AfterTerminal);
        }
        let Some((id, input_bytes)) = self.segment else {
            return Err(AdapterError::InvalidEvent);
        };
        if id != segment {
            return Err(AdapterError::InvalidEvent);
        }
        self.trace
            .ends
            .lock()
            .unwrap()
            .push((self.connection, segment));
        self.segment = None;
        self.output.push_back(NativeOutput::Completed {
            segment,
            transcript: "part ".into(),
            input_bytes: input_bytes as u64,
        });
        self.trace.end_entered.notify_one();
        Ok(())
    }
    async fn receive(&mut self) -> Result<Option<NativeOutput>, AdapterError> {
        if self.ended {
            return Ok(None);
        }
        if self.trace.early_eof.swap(false, Ordering::Relaxed) {
            self.metadata.failed = true;
            self.ended = true;
            return Err(AdapterError::MissingTerminal);
        }
        if self.output.is_empty() {
            std::future::pending::<()>().await;
        }
        if let Some(gate) = &self.trace.final_gate {
            gate.acquire()
                .await
                .map_err(|_| AdapterError::UpstreamUnavailable)?
                .forget();
        }
        Ok(self.output.pop_front())
    }
    async fn close(&mut self) -> Result<(), AdapterError> {
        if !self.ended {
            self.trace.closed.fetch_add(1, Ordering::Relaxed);
            self.trace.close_entered.notify_one();
        }
        self.ended = true;
        Ok(())
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
    fn upstream_request_id(&self) -> Option<&str> {
        self.metadata.response_id.as_deref()
    }
    fn upstream_status(&self) -> Option<u16> {
        Some(200)
    }
    fn has_pending_audio(&self) -> bool {
        !self.ended && (self.segment.is_some() || !self.output.is_empty())
    }
}

struct DetectorFactory;
struct Detector;
impl VadFactory for DetectorFactory {
    fn create(&self) -> Result<Box<dyn VadSession>, AdapterError> {
        Ok(Box::new(Detector))
    }
}
impl VadSession for Detector {
    fn format(&self) -> VadFormat {
        VadFormat {
            sample_rate: 16_000,
            frame_samples: 512,
        }
    }
    fn score(&mut self, samples: &[f32]) -> Result<f32, AdapterError> {
        Ok(if samples.iter().any(|sample| *sample > 0.2) {
            0.9
        } else {
            0.1
        })
    }
    fn reset(&mut self) -> Result<(), AdapterError> {
        Ok(())
    }
}

fn gateway(
    trace: Arc<Trace>,
    configure: impl FnOnce(&mut Config),
) -> (Gateway, Arc<Usage>, Arc<ExecutionEngine>) {
    let mut provider = CompatibleProvider::default();
    provider.register_realtime(Adapter(trace)).unwrap();
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    registry.register(ProviderKind::OpenAi, provider).unwrap();
    let (gateway, usage, engine, _) = gateway_with_registry(registry, configure);
    (gateway, usage, engine)
}

fn gateway_with_registry(
    mut registry: ProviderRegistry,
    configure: impl FnOnce(&mut Config),
) -> (
    Gateway,
    Arc<Usage>,
    Arc<ExecutionEngine>,
    Vec<Arc<muxwing_gateway::routing::Concurrency>>,
) {
    registry
        .register_vad(VadEngineKind::Silero, Arc::new(DetectorFactory))
        .unwrap();
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::Inline("gateway-fixture".into());
    for account in config.accounts.values_mut() {
        account.credential = SecretRef::Inline("native-fixture".into());
        account.max_concurrency = 1;
    }
    for deployment in config.deployments.values_mut() {
        deployment.capabilities.insert(Capability::Realtime);
    }
    for group in config.models.values_mut() {
        group.retry.connect_timeout_ms = 1000;
        group.retry.backoff_ms = 0;
    }
    config.limits.realtime.max_audio_buffer_bytes = 64 * 1024;
    config.limits.realtime.max_pending_items = 16;
    config.limits.realtime.initialization_timeout_ms = 1000;
    config.limits.realtime.max_session_ms = 2000;
    configure(&mut config);
    let registry = Arc::new(registry);
    let snapshot = Snapshot::compile(
        config,
        &ConfigCompiler::new(registry.clone()).with_adapters(registry.clone()),
    )
    .unwrap();
    let account_ids = snapshot.config.accounts.keys().cloned().collect::<Vec<_>>();
    let store = Arc::new(ConfigStore::new(snapshot));
    let usage = Arc::new(Usage::default());
    let mut policies = PolicyRegistry::default();
    register_builtin_policies(&mut policies).unwrap();
    let accounts = AccountPool::new(Arc::new(policies));
    let account_states = account_ids.iter().map(|id| accounts.state(id)).collect();
    let engine = Arc::new(ExecutionEngine::new(
        store.clone(),
        usage.clone(),
        registry,
        accounts,
    ));
    let mut routes = RouteBuilder::default();
    handlers::realtime::register(&mut routes, engine.clone());
    (
        Gateway::new(store, Arc::default(), routes.build().unwrap()),
        usage,
        engine,
        account_states,
    )
}

struct Fixture {
    ws: WebSocketStream<TcpStream>,
    server: JoinHandle<()>,
    trace: Arc<Trace>,
    usage: Arc<Usage>,
    engine: Arc<ExecutionEngine>,
    account_states: Vec<Arc<muxwing_gateway::routing::Concurrency>>,
}
impl Fixture {
    async fn new(trace: Arc<Trace>) -> Self {
        let (gateway, usage, engine) = gateway(trace.clone(), |_| {});
        Self::from_gateway(gateway, usage, engine, trace, Vec::new()).await
    }

    async fn from_gateway(
        gateway: impl Into<Arc<Gateway>>,
        usage: Arc<Usage>,
        engine: Arc<ExecutionEngine>,
        trace: Arc<Trace>,
        account_states: Vec<Arc<muxwing_gateway::routing::Concurrency>>,
    ) -> Self {
        let gateway = gateway.into();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut session = Session::new_h1(Box::new(Stream::from(tcp)));
            assert!(session.read_request().await.unwrap());
            gateway
                .request_filter(&mut session, &mut gateway.new_ctx())
                .await
                .unwrap();
        });
        let tcp = TcpStream::connect(address).await.unwrap();
        let mut request = format!("ws://{address}/v1/realtime?intent=transcription")
            .into_client_request()
            .unwrap();
        request
            .headers_mut()
            .insert("authorization", "Bearer gateway-fixture".parse().unwrap());
        let ws = client_async(request, tcp).await.unwrap().0;
        let mut fixture = Self {
            ws,
            server,
            trace,
            usage,
            engine,
            account_states,
        };
        assert_eq!(fixture.next().await["type"], "session.created");
        fixture.send(json!({"type":"session.update","session":{"type":"transcription","audio":{"input":{"transcription":{"model":"agent-default","language":"en"},"turn_detection":{"type":"server_vad","threshold":0.5,"prefix_padding_ms":0,"silence_duration_ms":32}}}}})).await;
        assert_eq!(fixture.next().await["type"], "session.updated");
        fixture
    }
    async fn send(&mut self, value: Value) {
        self.ws
            .send(Message::Text(value.to_string().into()))
            .await
            .unwrap();
    }
    async fn append(&mut self, audio: &[u8]) {
        self.send(json!({"type":"input_audio_buffer.append","audio":STANDARD.encode(audio)}))
            .await;
    }
    async fn next(&mut self) -> Value {
        let message = timeout(WAIT, self.ws.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(message.to_text().unwrap()).unwrap()
    }
    async fn until(&mut self, kind: &str) -> Vec<Value> {
        let mut events = Vec::new();
        loop {
            let event = self.next().await;
            assert_ne!(event["type"], "error", "unexpected error: {event}");
            let done = event["type"] == kind;
            events.push(event);
            if done {
                return events;
            }
        }
    }
    async fn input_barrier(&mut self) -> Vec<Value> {
        let marker = Bytes::from_static(b"client-input-barrier");
        self.ws.send(Message::Ping(marker.clone())).await.unwrap();
        let mut events = Vec::new();
        loop {
            let message = timeout(WAIT, self.ws.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            match message {
                Message::Pong(payload) => {
                    assert_eq!(payload, marker);
                    return events;
                }
                Message::Text(text) => events.push(serde_json::from_str(&text).unwrap()),
                other => panic!("unexpected barrier response: {other:?}"),
            }
        }
    }
    async fn close(mut self) -> (Arc<Trace>, Arc<Usage>) {
        let _ = self.ws.close(None).await;
        timeout(WAIT, self.server).await.unwrap().unwrap();
        assert!(self.account_states.iter().all(|state| state.active() == 0));
        assert_eq!(self.engine.realtime_admission.active(), 0);
        assert_eq!(self.engine.admission.active(), 0);
        assert_eq!(self.usage.metrics.reserved.load(Ordering::Relaxed), 0);
        (self.trace, self.usage)
    }
}
fn pcm(value: i16, frames: usize) -> Vec<u8> {
    std::iter::repeat_n(value.to_le_bytes(), SOURCE_FRAME_SAMPLES * frames)
        .flatten()
        .collect()
}
fn utterance() -> Vec<u8> {
    let mut audio = pcm(10_000, 8);
    audio.extend(pcm(0, 8));
    audio
}

#[tokio::test]
async fn native_connection_lifetime_rotates_without_new_input_and_preserves_the_public_speech_item()
{
    for reconnect in [true, false] {
        let trace = Arc::new(Trace {
            max_segment_bytes: Some(64 * 1024),
            max_connection_duration: Some(Duration::from_millis(200)),
            reconnect_after_segment: Some(reconnect),
            ..Default::default()
        });
        let mut fixture = Fixture::new(trace.clone()).await;
        // Distinct original samples make a repeated or omitted voiced frame
        // observable, even if the overall transcription duration stayed equal.
        let first_voice: Vec<u8> = (0..SOURCE_FRAME_SAMPLES * 6)
            .flat_map(|sample| (10_000 + sample as i16).to_le_bytes())
            .collect();
        fixture.append(&first_voice).await;
        let mut events = fixture.until("input_audio_buffer.speech_started").await;
        let item_id = events.last().unwrap()["item_id"].clone();
        // No append, commit or ping drives the boundary. The native lifetime
        // timer must end and close this RPC while the public item is uncommitted.
        timeout(WAIT, trace.end_entered.notified()).await.unwrap();
        timeout(WAIT, trace.close_entered.notified()).await.unwrap();
        assert_eq!(trace.connections.load(Ordering::Relaxed), 1);
        assert_eq!(trace.closed.load(Ordering::Relaxed), 1);
        assert_eq!(trace.ends.lock().unwrap().len(), 1);
        let first_sent = trace.original_audio();
        assert!(!first_sent.is_empty());
        assert!(first_voice.starts_with(&first_sent));
        assert!(first_sent.len() < trace.max_segment_bytes.unwrap());
        assert!(
            events
                .iter()
                .all(|event| event["type"] != "input_audio_buffer.committed")
        );

        let mut continuation: Vec<u8> = (0..SOURCE_FRAME_SAMPLES * 4)
            .flat_map(|sample| (20_000 + sample as i16).to_le_bytes())
            .collect();
        continuation.extend(pcm(0, 8));
        let mut original = first_voice;
        original.extend_from_slice(&continuation);
        assert!(original.len() < trace.max_segment_bytes.unwrap());
        fixture.append(&continuation).await;
        events.extend(
            fixture
                .until("conversation.item.input_audio_transcription.completed")
                .await,
        );
        for kind in [
            "input_audio_buffer.speech_started",
            "input_audio_buffer.speech_stopped",
            "input_audio_buffer.committed",
            "conversation.item.input_audio_transcription.completed",
        ] {
            assert_eq!(
                events.iter().filter(|event| event["type"] == kind).count(),
                1,
                "duplicate public boundary for reconnect={reconnect}: {kind}"
            );
        }
        assert!(events.iter().all(|event| event["item_id"] == item_id));
        let completed = events.last().unwrap();
        assert_eq!(
            completed["transcript"],
            "part ".repeat(trace.ends.lock().unwrap().len())
        );
        let sent = trace.original_audio();
        assert!(original.starts_with(&sent));
        let stopped = events
            .iter()
            .find(|event| event["type"] == "input_audio_buffer.speech_stopped")
            .unwrap();
        assert_eq!(
            sent.len() as u64,
            stopped["audio_end_ms"].as_u64().unwrap() * u64::from(SOURCE_RATE * 2) / 1000,
            "all original samples through the public speech boundary must be delivered"
        );
        assert_eq!(
            completed["usage"]["seconds"].as_f64().unwrap(),
            sent.len() as f64 / f64::from(SOURCE_RATE * 2)
        );
        let (trace, usage) = fixture.close().await;
        let connections = trace.connections.load(Ordering::Relaxed);
        assert!(connections >= 2);
        assert_eq!(trace.closed.load(Ordering::Relaxed), connections);
        assert_eq!(trace.legacy_connections.load(Ordering::Relaxed), 0);
        let mut submitted = BTreeMap::<usize, u64>::new();
        for (connection, _, bytes) in trace.appends.lock().unwrap().iter() {
            *submitted.entry(*connection).or_default() += bytes.len() as u64;
        }
        assert_eq!(submitted.len(), connections);
        let records = usage.events.lock().unwrap();
        let attempts: Vec<_> = records
            .iter()
            .filter(|record| record.status.is_terminal())
            .collect();
        assert_eq!(attempts.len(), connections);
        let mut billed = 0;
        for record in attempts {
            assert_eq!(record.status, AttemptStatus::Succeeded);
            assert!(record.error_code.is_none());
            let connection: usize = record
                .upstream_response_id
                .as_ref()
                .unwrap()
                .strip_prefix("native-rpc-")
                .unwrap()
                .parse()
                .unwrap();
            let expected = submitted.remove(&connection).unwrap();
            let audio = record.audio.as_ref().unwrap();
            assert_eq!(audio.input_bytes, Some(expected));
            assert_eq!(
                audio.input_duration_seconds,
                Some(expected as f64 / f64::from(SOURCE_RATE * 2))
            );
            billed += expected;
        }
        assert!(submitted.is_empty());
        assert_eq!(billed, sent.len() as u64);
    }
}

#[tokio::test]
async fn reusable_native_normal_close_succeeds_after_auto_completion_with_an_idle_audio_tail() {
    let trace = Arc::new(Trace {
        max_segment_bytes: Some(64 * 1024),
        reconnect_after_segment: Some(false),
        ..Default::default()
    });
    let mut fixture = Fixture::new(trace.clone()).await;
    let original = utterance();
    fixture.append(&original).await;
    let events = fixture
        .until("conversation.item.input_audio_transcription.completed")
        .await;
    let completed = events.last().unwrap();
    let sent = trace.original_audio();
    assert!(
        original.starts_with(&sent) && sent.len() < original.len(),
        "the accepted append must retain an idle silence tail after automatic completion"
    );
    assert_eq!(trace.connections.load(Ordering::Relaxed), 1);
    assert_eq!(trace.closed.load(Ordering::Relaxed), 0);
    assert_eq!(trace.ends.lock().unwrap().len(), 1);
    assert_eq!(completed["transcript"], "part ");
    assert_eq!(
        completed["usage"]["seconds"].as_f64().unwrap(),
        sent.len() as f64 / f64::from(SOURCE_RATE * 2)
    );
    let stopped = events
        .iter()
        .find(|event| event["type"] == "input_audio_buffer.speech_stopped")
        .unwrap();
    assert_eq!(
        sent.len() as u64,
        stopped["audio_end_ms"].as_u64().unwrap() * u64::from(SOURCE_RATE * 2) / 1000
    );
    let (trace, usage) = fixture.close().await;
    assert_eq!(trace.closed.load(Ordering::Relaxed), 1);
    let records = usage.events.lock().unwrap();
    let attempts: Vec<_> = records
        .iter()
        .filter(|record| record.status.is_terminal())
        .collect();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].status, AttemptStatus::Succeeded);
    assert!(attempts[0].error_code.is_none());
    assert_eq!(
        attempts[0].upstream_response_id.as_deref(),
        Some("native-rpc-0")
    );
    let audio = attempts[0].audio.as_ref().unwrap();
    assert_eq!(audio.input_bytes, Some(sent.len() as u64));
    assert_eq!(
        audio.input_duration_seconds,
        Some(sent.len() as f64 / f64::from(SOURCE_RATE * 2))
    );
}

#[tokio::test]
async fn queued_configuration_is_acknowledged_before_its_pipelined_audio_events() {
    let gate = Arc::new(Semaphore::new(0));
    let trace = Arc::new(Trace {
        append_gate: Some(gate.clone()),
        ..Default::default()
    });
    let mut fixture = Fixture::new(trace.clone()).await;
    fixture.append(&pcm(10_000, 4)).await;
    timeout(WAIT, trace.append_entered.notified())
        .await
        .unwrap();
    fixture
        .send(json!({"type":"input_audio_buffer.clear"}))
        .await;
    fixture
        .send(
            json!({"type":"session.update", "session":{"type":"transcription",
        "audio":{"input":{"transcription":{"language":"en"}}}}}),
        )
        .await;
    let original = utterance();
    fixture.append(&original).await;
    let mut events = fixture.input_barrier().await;
    // Every queued audio frame and every cap split gets a permit, without
    // relying on a timing delay to arrange the queued clear/update/append.
    gate.add_permits(original.len().div_ceil(SOURCE_FRAME_SAMPLES * 2) * 2 + 1);
    events.extend(
        fixture
            .until("conversation.item.input_audio_transcription.completed")
            .await,
    );
    let cleared = events
        .iter()
        .position(|event| event["type"] == "input_audio_buffer.cleared")
        .unwrap();
    assert_eq!(events[cleared + 1]["type"], "session.updated");
    let started = events
        .iter()
        .enumerate()
        .skip(cleared + 1)
        .find(|(_, event)| event["type"] == "input_audio_buffer.speech_started")
        .unwrap()
        .0;
    assert!(started > cleared + 1);
    fixture.close().await;
}

#[tokio::test]
async fn one_large_append_finishes_multiple_native_rpcs_without_another_client_message() {
    let mut fixture = Fixture::new(Arc::new(Trace::default())).await;
    let original = utterance();
    fixture.append(&original).await;
    // No subsequent append/commit drives rollover: the driver must drain its queue.
    let events = fixture
        .until("conversation.item.input_audio_transcription.completed")
        .await;
    let completed = events.last().unwrap();
    let committed = events
        .iter()
        .filter(|event| event["type"] == "input_audio_buffer.committed")
        .collect::<Vec<_>>();
    assert_eq!(committed.len(), 1);
    assert_eq!(committed[0]["item_id"], completed["item_id"]);
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "input_audio_buffer.speech_started")
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "input_audio_buffer.speech_stopped")
            .count(),
        1
    );
    let connections = fixture.trace.connections.load(Ordering::Relaxed);
    assert!(connections > 1);
    assert_eq!(completed["transcript"], "part ".repeat(connections));
    let sent = fixture.trace.original_audio();
    assert!(original.starts_with(&sent));
    let seconds = completed["usage"]["seconds"].as_f64().unwrap();
    assert_eq!(seconds, sent.len() as f64 / f64::from(SOURCE_RATE * 2));
    assert_eq!(fixture.trace.ends.lock().unwrap().len(), connections);
    assert_eq!(fixture.trace.legacy_connections.load(Ordering::Relaxed), 0);
    let (_, usage) = fixture.close().await;
    let events = usage.events.lock().unwrap();
    let attempts = events
        .iter()
        .filter(|record| record.status.is_terminal())
        .collect::<Vec<_>>();
    assert_eq!(attempts.len(), connections);
    assert!(
        attempts
            .iter()
            .all(|record| record.status == AttemptStatus::Succeeded)
    );
    assert!(attempts.iter().all(|record| record.error_code.is_none()));
    let billed = attempts
        .iter()
        .map(|record| {
            record
                .audio
                .as_ref()
                .unwrap()
                .input_bytes
                .unwrap_or_default()
        })
        .sum::<u64>();
    assert_eq!(billed, sent.len() as u64);
}

#[tokio::test]
async fn clear_preserves_committed_audio_and_final_results_while_discarding_the_next_active_turn() {
    let gate = Arc::new(Semaphore::new(0));
    let trace = Arc::new(Trace {
        final_gate: Some(gate.clone()),
        ..Default::default()
    });
    let mut fixture = Fixture::new(trace).await;
    let original = utterance();
    fixture.append(&original).await;
    let committed = fixture
        .until("input_audio_buffer.committed")
        .await
        .pop()
        .unwrap();
    fixture.append(&pcm(20_000, 4)).await;
    fixture
        .send(json!({"type":"input_audio_buffer.clear","event_id":"clear"}))
        .await;
    fixture.until("input_audio_buffer.cleared").await;
    gate.add_permits(original.len().div_ceil(NATIVE_SEGMENT_BYTES));
    let completed = fixture
        .until("conversation.item.input_audio_transcription.completed")
        .await
        .pop()
        .unwrap();
    assert_eq!(completed["item_id"], committed["item_id"]);
    let sent = fixture.trace.original_audio();
    assert!(
        original.starts_with(&sent),
        "clear must preserve only the previously committed source bytes"
    );
    assert_eq!(
        completed["usage"]["seconds"].as_f64().unwrap(),
        sent.len() as f64 / f64::from(SOURCE_RATE * 2)
    );
    assert_eq!(fixture.trace.legacy_connections.load(Ordering::Relaxed), 0);
    fixture.close().await;
}

#[tokio::test]
async fn cancelled_native_append_does_not_replay_audio_on_another_account_or_connection() {
    let trace = Arc::new(Trace {
        block_append: AtomicBool::new(true),
        ..Default::default()
    });
    let mut fixture = Fixture::new(trace.clone()).await;
    fixture.append(&pcm(10_000, 4)).await;
    timeout(WAIT, trace.append_entered.notified())
        .await
        .unwrap();
    let (trace, usage) = fixture.close().await;
    assert_eq!(trace.connections.load(Ordering::Relaxed), 1);
    assert_eq!(trace.appends.lock().unwrap().len(), 1);
    assert!(trace.ends.lock().unwrap().is_empty());
    let events = usage.events.lock().unwrap();
    let attempts = events
        .iter()
        .filter(|record| record.status.is_terminal())
        .collect::<Vec<_>>();
    assert_eq!(attempts.len(), 1);
    assert_ne!(attempts[0].status, AttemptStatus::Succeeded);
}

#[tokio::test]
async fn failed_native_append_does_not_retry_or_replay_accepted_source_audio() {
    let trace = Arc::new(Trace {
        fail_append: AtomicBool::new(true),
        ..Default::default()
    });
    let mut fixture = Fixture::new(trace.clone()).await;
    fixture.append(&pcm(10_000, 4)).await;
    let mut events = Vec::new();
    loop {
        let event = fixture.next().await;
        let done = event["type"] == "error";
        events.push(event);
        if done {
            break;
        }
    }
    assert!(
        events
            .iter()
            .all(|event| event["type"] != "conversation.item.input_audio_transcription.completed")
    );
    let (trace, usage) = fixture.close().await;
    assert_eq!(trace.connections.load(Ordering::Relaxed), 1);
    assert_eq!(trace.appends.lock().unwrap().len(), 1);
    assert!(trace.ends.lock().unwrap().is_empty());
    assert!(
        usage
            .events
            .lock()
            .unwrap()
            .iter()
            .any(|record| record.status == AttemptStatus::Failed)
    );
}

#[tokio::test]
async fn clear_queued_during_native_append_discards_uncommitted_audio_before_the_next_command() {
    let gate = Arc::new(Semaphore::new(0));
    let trace = Arc::new(Trace {
        append_gate: Some(gate.clone()),
        ..Default::default()
    });
    let mut fixture = Fixture::new(trace.clone()).await;
    let original = pcm(10_000, 8);
    fixture.append(&original).await;
    timeout(WAIT, trace.append_entered.notified())
        .await
        .unwrap();
    fixture
        .send(json!({"type":"input_audio_buffer.clear","event_id":"clear-during-write"}))
        .await;
    // Pong proves Pingora read the preceding clear while the append was still
    // pending. This makes the FIFO ordering assertion independent of timing.
    let mut events = fixture.input_barrier().await;
    assert!(
        events
            .iter()
            .all(|event| event["type"] != "input_audio_buffer.committed")
    );
    gate.add_permits(1);
    events.extend(fixture.until("input_audio_buffer.cleared").await);
    assert!(
        events
            .iter()
            .all(|event| event["type"] != "conversation.item.input_audio_transcription.completed")
    );
    assert!(
        timeout(Duration::from_millis(20), fixture.ws.next())
            .await
            .is_err()
    );
    let sent = trace.original_audio();
    assert!(!sent.is_empty() && sent.len() < original.len());
    assert!(original.starts_with(&sent));
    assert_eq!(trace.appends.lock().unwrap().len(), 1);
    assert!(trace.ends.lock().unwrap().is_empty());
    let (trace, usage) = fixture.close().await;
    assert_eq!(trace.connections.load(Ordering::Relaxed), 1);
    let events = usage.events.lock().unwrap();
    let attempts = events
        .iter()
        .filter(|record| record.status.is_terminal())
        .collect::<Vec<_>>();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].status, AttemptStatus::Interrupted);
    assert_eq!(
        attempts[0].error_code.as_deref(),
        Some("realtime_audio_cleared")
    );
    assert_eq!(
        attempts[0].audio.as_ref().unwrap().input_bytes,
        Some(sent.len() as u64)
    );
}

#[tokio::test]
async fn invalid_vendor_session_update_preserves_the_existing_native_connection_and_configuration()
{
    let mut fixture = Fixture::new(Arc::new(Trace::default())).await;
    fixture.send(json!({"type":"session.update","event_id":"invalid-language","session":{"type":"transcription","audio":{"input":{"transcription":{"language":"bad"}}}}})).await;
    let error = fixture.next().await;
    assert_eq!(error["type"], "error");
    assert_eq!(error["error"]["type"], "invalid_request_error");
    assert_eq!(error["error"]["event_id"], "invalid-language");
    assert_eq!(fixture.trace.connections.load(Ordering::Relaxed), 1);
    assert_eq!(fixture.trace.closed.load(Ordering::Relaxed), 0);
    fixture.append(&utterance()).await;
    let completed = fixture
        .until("conversation.item.input_audio_transcription.completed")
        .await
        .pop()
        .unwrap();
    assert!(!completed["transcript"].as_str().unwrap().is_empty());
    assert!(
        fixture
            .trace
            .languages
            .lock()
            .unwrap()
            .iter()
            .all(|language| language.as_deref() == Some("en"))
    );
    let (_, usage) = fixture.close().await;
    assert!(
        usage
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|record| record.status.is_terminal())
            .all(|record| record.status == AttemptStatus::Succeeded && record.error_code.is_none())
    );
}

#[tokio::test]
async fn native_missing_terminal_is_a_server_protocol_error_and_failed_attempt() {
    let trace = Arc::new(Trace {
        early_eof: AtomicBool::new(true),
        ..Default::default()
    });
    let mut fixture = Fixture::new(trace).await;
    let error = fixture.next().await;
    assert_eq!(error["type"], "error");
    assert_eq!(error["error"]["type"], "server_error");
    assert_eq!(error["error"]["code"], "upstream_protocol_error");
    let (trace, usage) = fixture.close().await;
    assert_eq!(trace.connections.load(Ordering::Relaxed), 1);
    assert!(trace.appends.lock().unwrap().is_empty());
    let events = usage.events.lock().unwrap();
    let attempts = events
        .iter()
        .filter(|record| record.status.is_terminal())
        .collect::<Vec<_>>();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].status, AttemptStatus::Failed);
    assert_eq!(
        attempts[0].error_code.as_deref(),
        Some("upstream_protocol_error")
    );
}
