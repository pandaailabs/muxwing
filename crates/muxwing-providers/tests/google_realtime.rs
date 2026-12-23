#![cfg(feature = "google")]
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use google_cloud_speech_v2::model::{
    RecognitionResponseMetadata, SpeechRecognitionAlternative, StreamingRecognitionResult,
    StreamingRecognizeRequest, StreamingRecognizeResponse,
};
use muxwing_core::{
    credentials::{Secret, SecretRef},
    protocol::realtime::{ClientAction, ClientEvent, TranscriptionSession},
    providers::{
        AdapterContext, AdapterError,
        realtime::{
            ConnectError, ConnectedSocket, RealtimeAcknowledgement, RealtimeAdapter,
            RealtimeConnector, RealtimeContext, RealtimeContinuation, RealtimeLimits,
            RealtimeOutput, RealtimeSession,
        },
    },
};
use muxwing_providers::google::realtime::{
    GoogleRealtimeAdapter, NativeStream, SpeechStreamFactory,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tokio::{
    sync::mpsc,
    time::{Duration, timeout},
};
use url::Url;

#[path = "google_realtime/native.rs"]
mod native_tests;

type Reply = mpsc::Sender<google_cloud_gax::Result<StreamingRecognizeResponse>>;
#[derive(Default)]
struct Call {
    requests: Vec<StreamingRecognizeRequest>,
    half_closed: bool,
}
struct Factory {
    calls: Arc<Mutex<Vec<Call>>>,
    replies: mpsc::UnboundedSender<Reply>,
}
#[async_trait::async_trait]
impl SpeechStreamFactory for Factory {
    async fn open(
        &self,
        _: &Url,
        _: &Secret,
        request: StreamingRecognizeRequest,
    ) -> Result<NativeStream, ConnectError> {
        let (sender, mut receiver) = mpsc::channel(2);
        let (reply, responses) = mpsc::channel(4);
        let calls = self.calls.clone();
        let index = {
            let mut calls = calls.lock().unwrap();
            let index = calls.len();
            calls.push(Call::default());
            index
        };
        tokio::spawn(async move {
            while let Some(request) = receiver.recv().await {
                calls.lock().unwrap()[index].requests.push(request);
            }
            calls.lock().unwrap()[index].half_closed = true;
        });
        sender.send(request).await.unwrap();
        self.replies.send(reply).unwrap();
        Ok(NativeStream {
            sender: Some(sender.into()),
            responses: responses.into(),
        })
    }
}
struct NoWebSocket;
#[async_trait::async_trait]
impl RealtimeConnector for NoWebSocket {
    async fn connect(&self, _: &Url, _: &http::HeaderMap) -> Result<ConnectedSocket, ConnectError> {
        panic!("Google must use the native Speech SDK transport")
    }
}
struct Fixture {
    factory: Arc<Factory>,
    replies: mpsc::UnboundedReceiver<Reply>,
}
impl Fixture {
    fn new() -> Self {
        let (replies, input) = mpsc::unbounded_channel();
        Self {
            factory: Arc::new(Factory {
                calls: Arc::default(),
                replies,
            }),
            replies: input,
        }
    }
    async fn connect(
        &mut self,
        state: &TranscriptionSession,
        event: &ClientEvent,
        continuation: Option<&RealtimeContinuation>,
        limits: &RealtimeLimits,
    ) -> (Box<dyn RealtimeSession>, Reply) {
        let session = GoogleRealtimeAdapter::new(self.factory.clone()).connect(RealtimeContext {
            adapter: AdapterContext {
                base_url: &"https://us-speech.googleapis.com/v2".parse().unwrap(),
                credential: &Secret::parse("fixture", &SecretRef::Env("TEST".into())).unwrap(), upstream_model: "chirp_3",
                account_options: json!({"project":"fixture-project","realtime":{"location":"us","language_codes":["auto"],"language_aliases":{"en":"en-US","zh":"cmn-Hans-CN"}}}).as_object().unwrap(),
            }, session: state, initial_event: event, limits, continuation,
        }, Arc::new(NoWebSocket)).await.unwrap();
        (session, self.replies.recv().await.unwrap())
    }
    async fn start(&mut self, limits: &RealtimeLimits) -> (Box<dyn RealtimeSession>, Reply) {
        let (event, state) = initial();
        let (mut session, reply) = self.connect(&state, &event, None, limits).await;
        assert_eq!(receive(session.as_mut()).await["type"], "session.updated");
        (session, reply)
    }
    async fn half_closed(&self, index: usize) {
        timeout(Duration::from_secs(1), async {
            while !self.factory.calls.lock().unwrap()[index].half_closed {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }
}
fn bytes(value: Value) -> Bytes {
    Bytes::from(value.to_string())
}
fn initial() -> (ClientEvent, TranscriptionSession) {
    let event = ClientEvent::parse(&bytes(json!({"type":"session.update","session":{"type":"transcription","audio":{"input":{"transcription":{"model":"google-asr","language":"en"},"turn_detection":null}}}}))).unwrap();
    let ClientAction::SessionUpdate { session, .. } = &event.action else {
        unreachable!()
    };
    let state = TranscriptionSession::new("session-fixture".into(), 2_000_000_000)
        .updated(session)
        .unwrap();
    (event, state)
}
fn append(size: usize) -> Bytes {
    bytes(json!({"type":"input_audio_buffer.append","audio":STANDARD.encode(vec![0;size])}))
}
fn commit() -> Bytes {
    bytes(json!({"type":"input_audio_buffer.commit"}))
}
fn native(text: &str, final_part: bool) -> StreamingRecognizeResponse {
    StreamingRecognizeResponse::new().set_results([StreamingRecognitionResult::new()
        .set_is_final(final_part)
        .set_channel_tag(1)
        .set_alternatives([SpeechRecognitionAlternative::new().set_transcript(text)])])
}
async fn receive(session: &mut dyn RealtimeSession) -> Value {
    match timeout(Duration::from_secs(1), session.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        RealtimeOutput::Event(bytes) => serde_json::from_slice(&bytes).unwrap(),
        _ => panic!("expected a protocol event"),
    }
}

#[tokio::test]
async fn commit_half_closes_native_rpc_and_waits_for_all_final_portions() {
    let mut fixture = Fixture::new();
    let (mut session, reply) = fixture.start(&RealtimeLimits::default()).await;
    assert_eq!(session.upstream_status(), None);
    session.send(append(48_000)).await.unwrap();
    reply
        .send(Ok(native("wrong interim", false)))
        .await
        .unwrap();
    reply
        .send(Ok(native("Hello ", true).set_metadata(
            RecognitionResponseMetadata::new().set_request_id("google-request"),
        )))
        .await
        .unwrap();
    // Pre-commit final portions remain buffered; cancellation preserves them.
    assert!(
        timeout(Duration::from_millis(15), session.receive())
            .await
            .is_err()
    );
    session.send(commit()).await.unwrap();
    fixture.half_closed(0).await;
    let committed = receive(session.as_mut()).await;
    assert_eq!(committed["type"], "input_audio_buffer.committed");
    assert_eq!(receive(session.as_mut()).await["delta"], "Hello ");
    reply.send(Ok(native("world", true))).await.unwrap();
    let delta = receive(session.as_mut()).await;
    assert_eq!(delta["delta"], "world");
    assert_eq!(delta["item_id"], committed["item_id"]);
    assert!(
        timeout(Duration::from_millis(15), session.receive())
            .await
            .is_err()
    );
    drop(reply);
    let completed = receive(session.as_mut()).await;
    assert_eq!(completed["transcript"], "Hello world");
    assert_eq!(completed["usage"], json!({"type":"duration","seconds":1.0}));
    assert_eq!(session.upstream_status(), Some(200));
    assert_eq!(session.upstream_request_id(), Some("google-request"));
    assert!(!session.has_pending_audio());
    assert_eq!(
        session.metadata().audio.as_ref().unwrap().input_bytes,
        Some(48_000)
    );
    let calls = fixture.factory.calls.lock().unwrap();
    let wire = calls[0]
        .requests
        .iter()
        .map(|r| serde_json::to_value(r).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        wire[0]["recognizer"],
        "projects/fixture-project/locations/us/recognizers/_"
    );
    assert_eq!(
        wire[0]["streamingConfig"]["config"]["languageCodes"],
        json!(["en-US"])
    );
    assert_eq!(
        wire[0]["streamingConfig"]["config"]["explicitDecodingConfig"]["sampleRateHertz"],
        24_000
    );
    let chunks = wire[1..]
        .iter()
        .map(|v| STANDARD.decode(v["audio"].as_str().unwrap()).unwrap())
        .collect::<Vec<_>>();
    assert!(chunks.iter().all(|c| c.len() <= 15_360));
    assert_eq!(chunks.iter().map(Vec::len).sum::<usize>(), 48_000);
}

#[tokio::test]
async fn two_turns_preserve_item_chain_and_cumulative_budget_without_replaying_audio() {
    let mut fixture = Fixture::new();
    let limits = RealtimeLimits {
        max_session_items: 2,
        max_pending_items: 2,
        ..Default::default()
    };
    let (mut session, reply) = fixture.start(&limits).await;
    session.send(append(480)).await.unwrap();
    session.send(commit()).await.unwrap();
    let first = receive(session.as_mut()).await;
    drop(reply);
    assert_eq!(receive(session.as_mut()).await["transcript"], "");
    let Some(RealtimeOutput::Restart(restart)) = session.receive().await.unwrap() else {
        panic!("expected a new RPC")
    };
    assert!(matches!(
        restart.continuation.acknowledgement,
        RealtimeAcknowledgement::InputCommitted
    ));
    assert_eq!(restart.continuation.submitted_items, 1);
    let (mut second, reply) = fixture
        .connect(
            &restart.session,
            &restart.trigger,
            Some(&restart.continuation),
            &limits,
        )
        .await;
    assert_eq!(second.metadata().audio.as_ref().unwrap().input_bytes, None);
    second.send(append(960)).await.unwrap();
    second.send(commit()).await.unwrap();
    let committed = receive(second.as_mut()).await;
    assert_eq!(committed["previous_item_id"], first["item_id"]);
    assert_ne!(committed["item_id"], first["item_id"]);
    drop(reply);
    receive(second.as_mut()).await;
    let Some(RealtimeOutput::Restart(restart)) = second.receive().await.unwrap() else {
        panic!("expected restart")
    };
    let (mut third, _reply) = fixture
        .connect(
            &restart.session,
            &restart.trigger,
            Some(&restart.continuation),
            &limits,
        )
        .await;
    assert!(matches!(
        third.send(append(480)).await,
        Err(AdapterError::UnsupportedParameter(_))
    ));
    fixture.half_closed(1).await;
    let calls = fixture.factory.calls.lock().unwrap();
    assert_eq!(calls[1].requests.len(), 2); // configuration plus only second-turn audio
}

#[tokio::test]
async fn clear_cancels_rpc_and_discards_old_transcript_before_language_change() {
    let mut fixture = Fixture::new();
    let limits = RealtimeLimits::default();
    let (mut session, reply) = fixture.start(&limits).await;
    session.send(append(480)).await.unwrap();
    reply.send(Ok(native("discard me", true))).await.unwrap();
    assert!(
        timeout(Duration::from_millis(15), session.receive())
            .await
            .is_err()
    );
    session
        .send(bytes(json!({"type":"input_audio_buffer.clear"})))
        .await
        .unwrap();
    let Some(RealtimeOutput::Restart(restart)) = session.receive().await.unwrap() else {
        panic!("expected cancellation")
    };
    assert!(reply.is_closed());
    assert!(!session.has_pending_audio());
    assert_eq!(
        session.metadata().audio.as_ref().unwrap().input_bytes,
        Some(480)
    );
    let (mut next, _reply) = fixture
        .connect(
            &restart.session,
            &restart.trigger,
            Some(&restart.continuation),
            &limits,
        )
        .await;
    assert_eq!(
        receive(next.as_mut()).await["type"],
        "input_audio_buffer.cleared"
    );
    next.send(bytes(json!({"type":"session.update","session":{"type":"transcription","audio":{"input":{"transcription":{"language":"zh"}}}}}))).await.unwrap();
    let Some(RealtimeOutput::Restart(restart)) = next.receive().await.unwrap() else {
        panic!("expected settings restart")
    };
    assert!(matches!(
        restart.continuation.acknowledgement,
        RealtimeAcknowledgement::SessionUpdated
    ));
    assert_eq!(restart.continuation.submitted_items, 0);
    assert_eq!(
        restart
            .session
            .config
            .audio
            .input
            .transcription
            .as_ref()
            .unwrap()
            .language
            .as_deref(),
        Some("zh")
    );
}

#[tokio::test]
async fn native_error_after_final_portion_never_emits_completed_and_retains_usage() {
    let mut fixture = Fixture::new();
    let (mut session, reply) = fixture.start(&RealtimeLimits::default()).await;
    session.send(append(48_000)).await.unwrap();
    session.send(commit()).await.unwrap();
    receive(session.as_mut()).await;
    reply
        .send(Ok(native("partial", true).set_metadata(
            RecognitionResponseMetadata::new().set_total_billed_duration(
                google_cloud_wkt::Duration::try_from(std::time::Duration::from_secs(2)).unwrap(),
            ),
        )))
        .await
        .unwrap();
    assert_eq!(receive(session.as_mut()).await["delta"], "partial");
    reply
        .send(Err(google_cloud_gax::error::Error::service(
            google_cloud_gax::error::rpc::Status::default()
                .set_code(google_cloud_gax::error::rpc::Code::Unavailable),
        )))
        .await
        .unwrap();
    assert!(matches!(
        session.receive().await,
        Err(AdapterError::UpstreamUnavailable)
    ));
    assert!(session.has_pending_audio());
    assert!(session.metadata().failed);
    assert_eq!(
        session
            .metadata()
            .audio
            .as_ref()
            .unwrap()
            .input_duration_seconds,
        Some(1.0)
    );
    assert_eq!(
        session.metadata().usage.raw.as_ref().unwrap()["totalBilledDuration"],
        "2s"
    );
}

#[tokio::test]
async fn audio_and_transcript_limits_reject_without_false_completion() {
    let mut fixture = Fixture::new();
    let limits = RealtimeLimits {
        max_audio_buffer_bytes: 480,
        max_transcript_bytes: 3,
        ..Default::default()
    };
    let (mut session, reply) = fixture.start(&limits).await;
    assert!(matches!(
        session.send(append(1)).await,
        Err(AdapterError::InvalidRequest)
    ));
    assert!(matches!(
        session.send(append(482)).await,
        Err(AdapterError::UnsupportedParameter(_))
    ));
    session.send(append(480)).await.unwrap();
    reply.send(Ok(native("long", true))).await.unwrap();
    assert!(matches!(
        session.receive().await,
        Err(AdapterError::InvalidResponse)
    ));
    assert_eq!(
        session.metadata().audio.as_ref().unwrap().input_bytes,
        Some(480)
    );
}

#[tokio::test]
async fn unexpected_native_eof_does_not_complete_an_uncommitted_buffer() {
    let mut fixture = Fixture::new();
    let (mut session, reply) = fixture.start(&RealtimeLimits::default()).await;
    session.send(append(480)).await.unwrap();
    drop(reply);
    assert!(matches!(
        session.receive().await,
        Err(AdapterError::MissingTerminal)
    ));
    assert!(session.has_pending_audio());
}
