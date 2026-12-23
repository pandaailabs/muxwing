use super::*;
use futures_util::poll;
use muxwing_core::{
    protocol::realtime::{AudioEncoding, AudioFormat, ServerVadConfiguration, TurnDetection},
    providers::realtime::native::{
        NativeContext, NativeOutput, NativeTranscriptionSession, SegmentId,
    },
};

async fn connect(
    adapter: &GoogleRealtimeAdapter,
    state: &TranscriptionSession,
    limits: &RealtimeLimits,
    max_stream_seconds: u32,
) -> Result<Box<dyn NativeTranscriptionSession>, ConnectError> {
    adapter.native_transcription().unwrap().connect_native(NativeContext {
        adapter: AdapterContext {
            base_url: &"https://us-speech.googleapis.com/v2".parse().unwrap(),
            credential: &Secret::parse("fixture", &SecretRef::Env("TEST".into())).unwrap(),
            upstream_model: "chirp_3",
            account_options: json!({"project":"fixture-project","realtime":{
                "location":"us","language_codes":["auto"],"language_aliases":{"en":"en-US"},"max_stream_seconds":max_stream_seconds
            }}).as_object().unwrap(),
        }, session: state, limits,
    }, Arc::new(NoWebSocket)).await
}

impl Fixture {
    async fn native(
        &mut self,
        state: &TranscriptionSession,
        limits: &RealtimeLimits,
        max_seconds: u32,
    ) -> (Box<dyn NativeTranscriptionSession>, Reply) {
        let adapter = GoogleRealtimeAdapter::new(self.factory.clone());
        let native = connect(&adapter, state, limits, max_seconds).await.unwrap();
        (native, self.replies.recv().await.unwrap())
    }
}

async fn output(session: &mut dyn NativeTranscriptionSession) -> NativeOutput {
    timeout(Duration::from_secs(1), session.receive())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn native_preflight_rejects_candidate_settings_without_disturbing_the_current_rpc() {
    let mut fixture = Fixture::new();
    let (_, state) = initial();
    let limits = RealtimeLimits::default();
    let (mut session, reply) = fixture.native(&state, &limits, 1).await;
    let adapter = GoogleRealtimeAdapter::new(fixture.factory.clone());
    let recognizer = adapter.native_transcription().unwrap();
    let account = json!({"project":"fixture-project","realtime":{
        "location":"us","language_codes":["auto"],"language_aliases":{"en":"en-US"},"max_stream_seconds":1
    }});
    recognizer
        .validate_native(&state, &limits, account.as_object().unwrap(), "chirp_3")
        .unwrap();
    let mut candidate = state.clone();
    candidate
        .config
        .audio
        .input
        .transcription
        .as_mut()
        .unwrap()
        .language = Some("xx".into());
    assert!(matches!(
        recognizer.validate_native(&candidate, &limits, account.as_object().unwrap(), "chirp_3"),
        Err(AdapterError::UnsupportedParameter(_))
    ));
    assert!(matches!(
        connect(&adapter, &candidate, &limits, 1).await,
        Err(ConnectError::Adapter(AdapterError::UnsupportedParameter(_)))
    ));
    let unusable_budget = RealtimeLimits {
        max_audio_buffer_bytes: 1,
        ..Default::default()
    };
    assert!(matches!(
        recognizer.validate_native(
            &state,
            &unusable_budget,
            account.as_object().unwrap(),
            "chirp_3",
        ),
        Err(AdapterError::InvalidRequest)
    ));
    assert!(matches!(
        connect(&adapter, &state, &unusable_budget, 1).await,
        Err(ConnectError::Adapter(AdapterError::InvalidRequest))
    ));
    assert!(matches!(
        recognizer.validate_native(&state, &limits, &Default::default(), "chirp_3"),
        Err(AdapterError::InvalidRequest)
    ));
    assert_eq!(fixture.factory.calls.lock().unwrap().len(), 1);

    let segment = SegmentId(1);
    session
        .append(segment, Bytes::from_static(&[0, 0, 1, 0]))
        .await
        .unwrap();
    session.end_segment(segment).await.unwrap();
    reply.send(Ok(native("still usable", true))).await.unwrap();
    drop(reply);
    assert!(matches!(
        output(session.as_mut()).await,
        NativeOutput::Delta { text, .. } if text == "still usable"
    ));
    assert!(matches!(
        output(session.as_mut()).await,
        NativeOutput::Completed {
            segment: SegmentId(1),
            input_bytes: 4,
            ..
        }
    ));
    assert!(!session.metadata().failed);
}

#[tokio::test]
async fn raw_pcm_and_settled_text_keep_typed_segment_identity_until_successful_half_close_eof() {
    let mut fixture = Fixture::new();
    let (_, state) = initial();
    let (mut session, reply) = fixture
        .native(&state, &RealtimeLimits::default(), 240)
        .await;
    let segment = SegmentId(999);
    let original = Bytes::from(
        (0..48_000)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>(),
    );
    session.append(segment, original.clone()).await.unwrap();
    reply
        .send(Ok(native("interim must not settle", false)))
        .await
        .unwrap();
    reply
        .send(Ok(native("Hello ", true).set_metadata(
            RecognitionResponseMetadata::new().set_request_id("typed-native-request"),
        )))
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_millis(15), session.receive())
            .await
            .is_err()
    );
    assert_eq!(session.upstream_request_id(), Some("typed-native-request"));
    session.end_segment(segment).await.unwrap();
    fixture.half_closed(0).await;
    match output(session.as_mut()).await {
        NativeOutput::Delta {
            segment: observed,
            text,
        } => {
            assert_eq!(observed, segment);
            assert_eq!(text, "Hello ");
        }
        _ => panic!("expected settled pre-end text"),
    }
    reply.send(Ok(native("world", true))).await.unwrap();
    match output(session.as_mut()).await {
        NativeOutput::Delta {
            segment: observed,
            text,
        } => {
            assert_eq!(observed, segment);
            assert_eq!(text, "world");
        }
        _ => panic!("expected settled final portion"),
    }
    assert!(
        timeout(Duration::from_millis(15), session.receive())
            .await
            .is_err()
    );
    drop(reply);
    match output(session.as_mut()).await {
        NativeOutput::Completed {
            segment: observed,
            transcript,
            input_bytes,
        } => {
            assert_eq!(observed, segment);
            assert_eq!(transcript, "Hello world");
            assert_eq!(input_bytes, 48_000);
        }
        _ => panic!("expected typed completion after EOF"),
    }
    assert!(session.receive().await.unwrap().is_none());
    assert!(!session.has_pending_audio());
    assert_eq!(
        session.metadata().audio.as_ref().unwrap().input_bytes,
        Some(48_000)
    );
    let calls = fixture.factory.calls.lock().unwrap();
    let chunks = calls[0]
        .requests
        .iter()
        .filter_map(StreamingRecognizeRequest::audio)
        .collect::<Vec<_>>();
    assert!(chunks.iter().all(|chunk| chunk.len() <= 15_360));
    assert_eq!(
        chunks
            .into_iter()
            .flat_map(|chunk| chunk.iter().copied())
            .collect::<Vec<_>>(),
        original
    );
}

#[tokio::test]
async fn malformed_audio_caps_and_segment_mismatches_do_not_submit_or_replay_audio() {
    let mut fixture = Fixture::new();
    let (_, state) = initial();
    let (mut session, reply) = fixture.native(&state, &RealtimeLimits::default(), 1).await;
    let segment = SegmentId(4);
    assert_eq!(session.limits().max_segment_bytes, 48_000);
    assert_eq!(
        session.limits().max_connection_duration,
        Some(Duration::from_secs(1))
    );
    assert!(session.limits().reconnect_after_segment);
    for audio in [
        Bytes::new(),
        Bytes::from_static(&[0]),
        Bytes::from(vec![0; 48_002]),
    ] {
        assert!(session.append(segment, audio).await.is_err());
        assert_eq!(session.metadata().audio.as_ref().unwrap().input_bytes, None);
    }
    session
        .append(segment, Bytes::from(vec![0; 48_000]))
        .await
        .unwrap();
    assert!(matches!(
        session
            .append(SegmentId(5), Bytes::from_static(&[0, 0]))
            .await,
        Err(AdapterError::InvalidEvent)
    ));
    assert!(matches!(
        session.end_segment(SegmentId(5)).await,
        Err(AdapterError::InvalidEvent)
    ));
    session.end_segment(segment).await.unwrap();
    assert!(matches!(
        session.append(segment, Bytes::from_static(&[0, 0])).await,
        Err(AdapterError::AfterTerminal)
    ));
    assert!(matches!(
        session.end_segment(segment).await,
        Err(AdapterError::AfterTerminal)
    ));
    drop(reply);
    assert!(matches!(
        output(session.as_mut()).await,
        NativeOutput::Completed {
            segment: SegmentId(4),
            input_bytes: 48_000,
            ..
        }
    ));
    fixture.half_closed(0).await;
    assert_eq!(
        fixture.factory.calls.lock().unwrap()[0]
            .requests
            .iter()
            .filter_map(StreamingRecognizeRequest::audio)
            .map(Bytes::len)
            .sum::<usize>(),
        48_000
    );
}

#[tokio::test]
async fn encoding_caps_are_integer_original_sample_limits_and_native_settings_are_validated() {
    for (encoding, budget, expected) in [
        (AudioEncoding::Pcm, 1_000_000, 48_000),
        (AudioEncoding::Pcm, 7999, 7998),
        (AudioEncoding::Pcmu, 1_000_000, 8000),
        (AudioEncoding::Pcma, 7999, 7999),
    ] {
        let mut fixture = Fixture::new();
        let (_, mut state) = initial();
        state.config.audio.input.format = AudioFormat {
            encoding,
            rate: (encoding == AudioEncoding::Pcm).then_some(24_000),
            extensions: Default::default(),
        };
        let limits = RealtimeLimits {
            max_audio_buffer_bytes: budget,
            ..Default::default()
        };
        let (mut session, _reply) = fixture.native(&state, &limits, 1).await;
        assert_eq!(session.limits().max_segment_bytes, expected);
        session.close().await.unwrap();
    }
    let fixture = Fixture::new();
    let (_, mut state) = initial();
    state.config.audio.input.turn_detection =
        Some(TurnDetection::ServerVad(ServerVadConfiguration::default()));
    let adapter = GoogleRealtimeAdapter::new(fixture.factory.clone());
    assert!(matches!(
        connect(&adapter, &state, &RealtimeLimits::default(), 240).await,
        Err(ConnectError::Adapter(AdapterError::UnsupportedParameter(_)))
    ));
    assert!(fixture.factory.calls.lock().unwrap().is_empty());
    state.config.audio.input.turn_detection = None;
    let limits = RealtimeLimits {
        max_audio_buffer_bytes: 1,
        ..Default::default()
    };
    assert!(connect(&adapter, &state, &limits, 240).await.is_err());
    assert!(fixture.factory.calls.lock().unwrap().is_empty());
}

#[tokio::test]
async fn async_native_errors_and_unended_eof_cannot_be_reclassified_as_success() {
    for end_first in [false, true] {
        let mut fixture = Fixture::new();
        let (_, state) = initial();
        let (mut session, reply) = fixture
            .native(&state, &RealtimeLimits::default(), 240)
            .await;
        let segment = SegmentId(8);
        session
            .append(segment, Bytes::from(vec![0; 48_000]))
            .await
            .unwrap();
        if end_first {
            session.end_segment(segment).await.unwrap();
            reply
                .send(Ok(native("partial", true).set_metadata(
                    RecognitionResponseMetadata::new().set_total_billed_duration(
                        google_cloud_wkt::Duration::try_from(std::time::Duration::from_secs(2))
                            .unwrap(),
                    ),
                )))
                .await
                .unwrap();
            assert!(matches!(
                output(session.as_mut()).await,
                NativeOutput::Delta { .. }
            ));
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
            assert_eq!(
                session.metadata().usage.raw.as_ref().unwrap()["totalBilledDuration"],
                "2s"
            );
            assert_eq!(
                session.metadata().usage.raw.as_ref().unwrap()["grpcCode"],
                "UNAVAILABLE"
            );
        } else {
            drop(reply);
            assert!(matches!(
                session.receive().await,
                Err(AdapterError::MissingTerminal)
            ));
        }
        assert!(session.metadata().failed);
        assert!(session.take_initial_connect_error().is_none());
        assert!(session.has_pending_audio());
        assert_eq!(
            session.metadata().audio.as_ref().unwrap().input_bytes,
            Some(48_000)
        );
        assert_eq!(
            session
                .metadata()
                .audio
                .as_ref()
                .unwrap()
                .input_duration_seconds,
            Some(1.0)
        );
        assert!(matches!(
            session.end_segment(segment).await,
            Err(AdapterError::AfterTerminal)
        ));
        assert!(matches!(
            session.append(segment, Bytes::from_static(&[0, 0])).await,
            Err(AdapterError::AfterTerminal)
        ));
        assert!(matches!(
            session.receive().await,
            Err(AdapterError::AfterTerminal)
        ));
    }
}

struct PausedFactory {
    request: mpsc::UnboundedSender<mpsc::Receiver<StreamingRecognizeRequest>>,
    reply: mpsc::UnboundedSender<Reply>,
}
#[async_trait::async_trait]
impl SpeechStreamFactory for PausedFactory {
    async fn open(
        &self,
        _: &Url,
        _: &Secret,
        config: StreamingRecognizeRequest,
    ) -> Result<NativeStream, ConnectError> {
        let (sender, receiver) = mpsc::channel(1);
        let (reply, responses) = mpsc::channel(1);
        sender.send(config).await.unwrap();
        self.request.send(receiver).unwrap();
        self.reply.send(reply).unwrap();
        Ok(NativeStream {
            sender: Some(sender.into()),
            responses: responses.into(),
        })
    }
}
async fn paused() -> (
    Box<dyn NativeTranscriptionSession>,
    mpsc::Receiver<StreamingRecognizeRequest>,
    Reply,
) {
    let (request, mut requests) = mpsc::unbounded_channel();
    let (reply, mut replies) = mpsc::unbounded_channel();
    let adapter = GoogleRealtimeAdapter::new(Arc::new(PausedFactory { request, reply }));
    let (_, state) = initial();
    let session = connect(&adapter, &state, &RealtimeLimits::default(), 240)
        .await
        .unwrap();
    (
        session,
        requests.recv().await.unwrap(),
        replies.recv().await.unwrap(),
    )
}

#[tokio::test]
async fn append_drains_responses_even_while_request_audio_is_backpressured() {
    let (mut session, mut requests, reply) = paused().await;
    let segment = SegmentId(21);
    let original = Bytes::from(vec![11; 15_362]);
    let mut append = Box::pin(session.append(segment, original.clone()));
    assert!(poll!(&mut append).is_pending());
    assert!(requests.recv().await.unwrap().streaming_config().is_some());
    assert!(poll!(&mut append).is_pending());
    reply.try_send(Ok(native("A", true))).unwrap();
    assert!(poll!(&mut append).is_pending());
    reply.try_send(Ok(native("B", true))).unwrap();
    assert!(poll!(&mut append).is_pending());
    let first = requests.recv().await.unwrap().audio().unwrap().clone();
    timeout(Duration::from_secs(1), append)
        .await
        .unwrap()
        .unwrap();
    let second = requests.recv().await.unwrap().audio().unwrap().clone();
    assert_eq!([first.as_ref(), second.as_ref()].concat(), original);
    session.end_segment(segment).await.unwrap();
    match output(session.as_mut()).await {
        NativeOutput::Delta { text, .. } => assert_eq!(text, "AB"),
        _ => panic!("expected buffered final portions"),
    }
    drop(reply);
    assert!(matches!(
        output(session.as_mut()).await,
        NativeOutput::Completed {
            input_bytes: 15_362,
            ..
        }
    ));
}

#[tokio::test]
async fn cancelled_partial_append_closes_rpc_and_cannot_replay_accepted_audio() {
    let (mut session, mut requests, _reply) = paused().await;
    let segment = SegmentId(31);
    let mut append = Box::pin(session.append(segment, Bytes::from(vec![0; 15_362])));
    assert!(poll!(&mut append).is_pending());
    requests.recv().await.unwrap();
    assert!(poll!(&mut append).is_pending());
    drop(append);
    assert_eq!(
        requests.recv().await.unwrap().audio().unwrap().len(),
        15_360
    );
    assert!(requests.recv().await.is_none());
    assert_eq!(
        session.metadata().audio.as_ref().unwrap().input_bytes,
        Some(15_360)
    );
    assert!(session.has_pending_audio());
    assert!(session.take_initial_connect_error().is_none());
    assert!(matches!(
        session.append(segment, Bytes::from_static(&[0, 0])).await,
        Err(AdapterError::AfterTerminal)
    ));
    assert!(matches!(
        session.end_segment(segment).await,
        Err(AdapterError::AfterTerminal)
    ));
}

#[tokio::test]
async fn initial_gax_rejection_certifies_zero_pcm_and_exposes_protocol_status() {
    use google_cloud_gax::error::{
        Error,
        rpc::{Code, Status},
    };
    for (code, status) in [
        (Code::Unavailable, 503),
        (Code::ResourceExhausted, 429),
        (Code::Unauthenticated, 401),
        (Code::PermissionDenied, 403),
        (Code::InvalidArgument, 400),
    ] {
        let mut fixture = Fixture::new();
        let (_, state) = initial();
        let (mut session, reply) = fixture
            .native(&state, &RealtimeLimits::default(), 240)
            .await;
        assert!(session.take_initial_connect_error().is_none());
        reply
            .send(Err(Error::service(Status::default().set_code(code))))
            .await
            .unwrap();
        assert!(matches!(
            session.receive().await,
            Err(AdapterError::UpstreamUnavailable)
        ));
        assert_eq!(session.upstream_status(), Some(status));
        assert!(session.metadata().failed);
        assert_eq!(session.metadata().audio.as_ref().unwrap().input_bytes, None);
        assert_eq!(
            session.metadata().usage.raw.as_ref().unwrap()["grpcCode"],
            code.name()
        );
        let certified = session.take_initial_connect_error().unwrap();
        assert!(
            matches!(&certified, ConnectError::Rejected { status: actual, .. } if *actual == status)
        );
        assert!(session.take_initial_connect_error().is_none());
        fixture.half_closed(0).await;
        assert!(
            fixture.factory.calls.lock().unwrap()[0]
                .requests
                .iter()
                .all(|request| request.audio().is_none())
        );
    }
}

#[tokio::test]
async fn ready_initial_gax_error_wins_before_a_writable_pcm_channel() {
    let (mut session, mut requests, reply) = paused().await;
    assert!(requests.recv().await.unwrap().streaming_config().is_some());
    // Both response and send are now ready. A known rejected handshake must be
    // inspected before any original PCM can be accepted into the SDK channel.
    reply
        .try_send(Err(google_cloud_gax::error::Error::service(
            google_cloud_gax::error::rpc::Status::default()
                .set_code(google_cloud_gax::error::rpc::Code::Unavailable),
        )))
        .unwrap();
    assert!(matches!(
        session
            .append(SegmentId(2), Bytes::from_static(&[1, 0]))
            .await,
        Err(AdapterError::UpstreamUnavailable)
    ));
    assert!(requests.recv().await.is_none());
    assert_eq!(session.metadata().audio.as_ref().unwrap().input_bytes, None);
    assert!(matches!(
        session.take_initial_connect_error(),
        Some(ConnectError::Rejected { status: 503, .. })
    ));
    assert!(matches!(
        session
            .append(SegmentId(2), Bytes::from_static(&[1, 0]))
            .await,
        Err(AdapterError::AfterTerminal)
    ));
}

#[tokio::test]
async fn native_response_before_zero_audio_error_is_not_an_initial_failure() {
    let mut fixture = Fixture::new();
    let (_, state) = initial();
    let (mut session, reply) = fixture
        .native(&state, &RealtimeLimits::default(), 240)
        .await;
    reply
        .send(Ok(StreamingRecognizeResponse::new().set_metadata(
            RecognitionResponseMetadata::new().set_request_id("already-established"),
        )))
        .await
        .unwrap();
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
    assert_eq!(session.metadata().audio.as_ref().unwrap().input_bytes, None);
    assert_eq!(session.upstream_request_id(), Some("already-established"));
    assert!(session.take_initial_connect_error().is_none());
}

#[tokio::test]
async fn zero_audio_eof_has_no_proven_rejection_and_cannot_enable_fallback() {
    let mut fixture = Fixture::new();
    let (_, state) = initial();
    let (mut session, reply) = fixture
        .native(&state, &RealtimeLimits::default(), 240)
        .await;
    drop(reply);
    assert!(matches!(
        session.receive().await,
        Err(AdapterError::MissingTerminal)
    ));
    assert!(session.metadata().failed);
    assert_eq!(session.metadata().audio.as_ref().unwrap().input_bytes, None);
    assert!(session.take_initial_connect_error().is_none());
}
