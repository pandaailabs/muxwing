//! Real public sockets, Google's production adapter and pinned Gax stream handles.
use super::*;
use google_cloud_gax::error::{
    Error as GaxError,
    rpc::{Code, Status},
};
use google_cloud_speech_v2::model::{
    RecognitionResponseMetadata, SpeechRecognitionAlternative, StreamingRecognitionResult,
    StreamingRecognizeRequest, StreamingRecognizeResponse,
};
use muxwing_core::{
    credentials::{CredentialError, CredentialResolver, Secret, UpstreamCredential},
    domain::{AccountId, DeploymentId},
    providers::{Operation, Provider, ProviderAdapter, ProviderOptions},
};
use muxwing_providers::google::{
    GoogleAccountOptions,
    realtime::{GoogleRealtimeAdapter, NativeStream, SpeechStreamFactory},
};
use tokio::sync::mpsc;
use url::Url;

#[derive(Clone)]
enum Mode {
    SyncFailure,
    Reject(Code),
    HeldReject(Arc<Semaphore>),
    AfterAudio,
    Eof,
    ControlThenReject,
    Established,
    BlockedAfterAudio(Arc<Semaphore>),
    Accepted,
}
#[derive(Default)]
struct Call {
    key: String,
    pcm: Vec<u8>,
    closed: bool,
}
struct Factory {
    modes: Vec<Mode>,
    calls: Arc<Mutex<Vec<Call>>>,
    changed: Arc<Notify>,
}
impl Factory {
    fn new(modes: Vec<Mode>) -> Arc<Self> {
        Arc::new(Self {
            modes,
            calls: Arc::default(),
            changed: Arc::default(),
        })
    }
    async fn calls(&self, count: usize) {
        timeout(WAIT, async {
            loop {
                let notified = self.changed.notified();
                if self.calls.lock().unwrap().len() >= count {
                    return;
                }
                notified.await;
            }
        })
        .await
        .unwrap();
    }
    async fn closed(&self) {
        timeout(WAIT, async {
            loop {
                let notified = self.changed.notified();
                let closed = {
                    let calls = self.calls.lock().unwrap();
                    !calls.is_empty() && calls.iter().all(|call| call.closed)
                };
                if closed {
                    return;
                }
                notified.await;
            }
        })
        .await
        .unwrap();
    }
    async fn audio(&self, index: usize) {
        timeout(WAIT, async {
            loop {
                let notified = self.changed.notified();
                if self
                    .calls
                    .lock()
                    .unwrap()
                    .get(index)
                    .is_some_and(|call| !call.pcm.is_empty())
                {
                    return;
                }
                notified.await;
            }
        })
        .await
        .unwrap();
    }
    fn pcm(&self, index: usize) -> Vec<u8> {
        self.calls.lock().unwrap()[index].pcm.clone()
    }
}
fn rejected(code: Code) -> google_cloud_gax::Result<StreamingRecognizeResponse> {
    Err(GaxError::service(Status::default().set_code(code)))
}
#[async_trait::async_trait]
impl SpeechStreamFactory for Factory {
    async fn open(
        &self,
        _: &Url,
        key: &Secret,
        config: StreamingRecognizeRequest,
    ) -> Result<NativeStream, ConnectError> {
        let index = {
            let mut calls = self.calls.lock().unwrap();
            let index = calls.len();
            calls.push(Call {
                key: key.expose().into(),
                ..Default::default()
            });
            index
        };
        self.changed.notify_one();
        let mode = self
            .modes
            .get(index)
            .expect("unexpected native connection")
            .clone();
        if matches!(mode, Mode::SyncFailure) {
            self.calls.lock().unwrap()[index].closed = true;
            self.changed.notify_one();
            return Err(ConnectError::Transport);
        }
        let capacity = if matches!(mode, Mode::HeldReject(_)) {
            1
        } else {
            2
        };
        let (sender, mut requests) = mpsc::channel(capacity);
        let (reply, responses) = mpsc::channel(4);
        assert!(config.streaming_config().is_some() && config.audio().is_none());
        sender.send(config).await.unwrap();
        let calls = self.calls.clone();
        let changed = self.changed.clone();
        tokio::spawn(async move {
            match &mode {
                Mode::Reject(code) => {
                    let _ = reply.send(rejected(*code)).await;
                }
                Mode::HeldReject(gate) => {
                    // Keeping config in the bounded SDK channel prevents all PCM
                    // acceptance until the caller receives the known rejection.
                    tokio::select! {
                        permit = gate.acquire() => {permit.unwrap().forget();}
                        _ = reply.closed() => {calls.lock().unwrap()[index].closed = true; changed.notify_one(); return;}
                    }
                    let _ = reply.send(rejected(Code::Unavailable)).await;
                }
                Mode::Eof => {
                    drop(reply);
                    calls.lock().unwrap()[index].closed = true;
                    changed.notify_one();
                    return;
                }
                Mode::ControlThenReject => {
                    let _ = reply
                        .send(Ok(StreamingRecognizeResponse::new().set_metadata(
                            RecognitionResponseMetadata::new()
                                .set_request_id("established-before-audio"),
                        )))
                        .await;
                    let _ = reply.send(rejected(Code::Unavailable)).await;
                }
                Mode::Established => {
                    let _ = reply
                        .send(Ok(StreamingRecognizeResponse::new().set_metadata(
                            RecognitionResponseMetadata::new()
                                .set_request_id(format!("gax-{index}")),
                        )))
                        .await;
                }
                _ => (),
            }
            let mut failed_after_audio = false;
            let mut blocked_after_audio = false;
            while let Some(request) = requests.recv().await {
                if let Some(audio) = request.audio() {
                    calls.lock().unwrap()[index].pcm.extend_from_slice(audio);
                    changed.notify_one();
                    if let Mode::BlockedAfterAudio(gate) = &mode
                        && !blocked_after_audio
                    {
                        blocked_after_audio = true;
                        tokio::select! {
                            permit = gate.acquire() => {permit.unwrap().forget();}
                            _ = reply.closed() => {calls.lock().unwrap()[index].closed = true; changed.notify_one(); return;}
                        }
                    }
                    if matches!(mode, Mode::AfterAudio) && !failed_after_audio {
                        failed_after_audio = true;
                        let _ = reply.send(rejected(Code::Unavailable)).await;
                    }
                } else {
                    assert!(request.streaming_config().is_some());
                }
            }
            calls.lock().unwrap()[index].closed = true;
            changed.notify_one();
            if matches!(
                mode,
                Mode::Accepted | Mode::Established | Mode::BlockedAfterAudio(_)
            ) {
                let _ = reply
                    .send(Ok(StreamingRecognizeResponse::new()
                        .set_results([StreamingRecognitionResult::new()
                            .set_is_final(true)
                            .set_channel_tag(1)
                            .set_alternatives([
                                SpeechRecognitionAlternative::new().set_transcript("recognized")
                            ])])
                        .set_metadata(
                            RecognitionResponseMetadata::new()
                                .set_request_id(format!("gax-{index}")),
                        )))
                    .await;
            }
        });
        Ok(NativeStream {
            sender: Some(sender.into()),
            responses: responses.into(),
        })
    }
}

// Only credential issuance is replaced: account options, the Google adapter and
// its official SDK stream handles remain the production implementations.
struct FixtureProvider(CompatibleProvider);
impl Provider for FixtureProvider {
    fn prepare_credential(
        &self,
        reference: &SecretRef,
        options: &ProviderOptions,
        secrets: &dyn CredentialResolver,
    ) -> Result<Arc<dyn UpstreamCredential>, CredentialError> {
        GoogleAccountOptions::parse(options)?;
        Ok(Arc::new(secrets.resolve(reference)?))
    }
    fn adapter(&self, operation: Operation) -> Option<&dyn ProviderAdapter> {
        self.0.adapter(operation)
    }
    fn realtime(&self) -> Option<&dyn RealtimeAdapter> {
        self.0.realtime()
    }
}

fn prepared_gateway(
    factory: Arc<Factory>,
    configure: impl FnOnce(&mut Config),
) -> (
    Gateway,
    Arc<Usage>,
    Arc<ExecutionEngine>,
    Vec<Arc<muxwing_gateway::routing::Concurrency>>,
) {
    let mut provider = CompatibleProvider::default();
    provider
        .register_realtime(GoogleRealtimeAdapter::new(factory))
        .unwrap();
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    registry
        .register(ProviderKind::Google, FixtureProvider(provider))
        .unwrap();
    gateway_with_registry(registry, |config| {
        for provider in config.providers.values_mut() {
            provider.kind = ProviderKind::Google;
            provider.base_url = "https://us-speech.googleapis.com/v2".parse().unwrap();
        }
        let options = json!({"project":"fixture-project","realtime":{"location":"us",
            "language_codes":["en-US"],"language_aliases":{"en":"en-US"}}});
        let primary_account = config.accounts.values_mut().next().unwrap();
        primary_account.credential = SecretRef::Inline("primary-fixture".into());
        primary_account.options = options.as_object().unwrap().clone();
        let template_account = primary_account.clone();
        let primary_deployment = config.deployments.values_mut().next().unwrap();
        primary_deployment.model = "chirp_3".into();
        primary_deployment.priority = 0;
        let template_deployment = primary_deployment.clone();
        let same_id = DeploymentId("same-account-chat".into());
        let mut same_account = template_deployment.clone();
        same_account.priority = 1;
        config.deployments.insert(same_id.clone(), same_account);
        config
            .models
            .get_mut("agent-default")
            .unwrap()
            .deployments
            .push(same_id);
        for (name, priority) in [("backup", 2), ("spare", 3)] {
            let account_id = AccountId(format!("{name}-account"));
            let deployment_id = DeploymentId(format!("{name}-chat"));
            let mut account = template_account.clone();
            account.credential = SecretRef::Inline(format!("{name}-fixture"));
            config.accounts.insert(account_id.clone(), account);
            let mut deployment = template_deployment.clone();
            deployment.account = account_id;
            deployment.priority = priority;
            config.deployments.insert(deployment_id.clone(), deployment);
            config
                .models
                .get_mut("agent-default")
                .unwrap()
                .deployments
                .push(deployment_id);
        }
        config.models.get_mut("agent-default").unwrap().strategy =
            muxwing_config::Strategy::Priority;
        configure(config);
    })
}

async fn fixture(factory: Arc<Factory>, configure: impl FnOnce(&mut Config)) -> Fixture {
    let (gateway, usage, engine, account_states) = prepared_gateway(factory, configure);
    Fixture::from_gateway(
        gateway,
        usage,
        engine,
        Arc::new(Trace::default()),
        account_states,
    )
    .await
}
fn original() -> Vec<u8> {
    let mut source = (0..SOURCE_FRAME_SAMPLES * 8)
        .flat_map(|sample| (10_000 + (sample % 4093) as i16).to_le_bytes())
        .collect::<Vec<_>>();
    source.extend(pcm(0, 8));
    source
}
fn terminal(usage: &Usage) -> Vec<UsageRecord> {
    usage
        .events
        .lock()
        .unwrap()
        .iter()
        .filter(|row| row.status.is_terminal())
        .cloned()
        .collect()
}

fn breaker_config(config: &mut Config) {
    for account in config.accounts.values_mut() {
        account.circuit_breaker = muxwing_config::CircuitBreakerPolicy {
            enabled: true,
            failure_threshold: 1,
            open_timeout_ms: 60_000,
            half_open_max_probes: 1,
        };
    }
    // These cases compare two distinct targets. The ordinary fallback fixtures
    // above continue to exercise multiple deployments of the same account.
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .deployments
        .retain(|id| !matches!(id.0.as_str(), "same-account-chat" | "spare-chat"));
}

async fn recognized(fixture: &mut Fixture, factory: &Factory, call: usize, source: &[u8]) {
    fixture.append(source).await;
    let events = fixture
        .until("conversation.item.input_audio_transcription.completed")
        .await;
    let mut item = None;
    for kind in [
        "input_audio_buffer.speech_started",
        "input_audio_buffer.speech_stopped",
        "input_audio_buffer.committed",
        "conversation.item.input_audio_transcription.completed",
    ] {
        let matching = events
            .iter()
            .filter(|event| event["type"] == kind)
            .collect::<Vec<_>>();
        assert_eq!(matching.len(), 1, "missing/duplicated {kind}");
        if let Some(item) = &item {
            assert_eq!(&matching[0]["item_id"], item);
        } else {
            item = Some(matching[0]["item_id"].clone());
        }
    }
    let sent = factory.pcm(call);
    assert!(!sent.is_empty() && source.starts_with(&sent));
    assert_eq!(events.last().unwrap()["transcript"], "recognized");
    assert_eq!(
        events.last().unwrap()["usage"]["seconds"].as_f64(),
        Some(sent.len() as f64 / 48_000.0)
    );
    assert!(
        events
            .iter()
            .all(|event| event["type"] != "session.updated")
    );
}

#[tokio::test]
async fn lazy_gax_failure_trips_shared_health_and_the_next_public_session_skips_it() {
    let factory = Factory::new(vec![
        Mode::Reject(Code::Unavailable),
        Mode::Accepted,
        Mode::Accepted,
    ]);
    let (gateway, usage, engine, accounts) = prepared_gateway(factory.clone(), breaker_config);
    let gateway = Arc::new(gateway);
    let mut first = Fixture::from_gateway(
        gateway.clone(),
        usage.clone(),
        engine.clone(),
        Arc::default(),
        accounts.clone(),
    )
    .await;
    factory.calls(2).await;
    let source = original();
    recognized(&mut first, &factory, 1, &source).await;
    first.close().await;
    let mut second =
        Fixture::from_gateway(gateway, usage.clone(), engine, Arc::default(), accounts).await;
    factory.calls(3).await;
    recognized(&mut second, &factory, 2, &source).await;
    second.close().await;
    factory.closed().await;
    let calls = factory.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|call| call.key.as_str())
            .collect::<Vec<_>>(),
        ["primary-fixture", "backup-fixture", "backup-fixture"]
    );
    assert!(calls[0].pcm.is_empty());
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].request_id, rows[1].request_id);
    assert_ne!(rows[1].request_id, rows[2].request_id);
    assert_eq!(rows[0].status, AttemptStatus::Failed);
    assert_eq!(rows[0].upstream_status, Some(503));
    for (row, call) in rows[1..].iter().zip(&calls[1..]) {
        assert_eq!(row.status, AttemptStatus::Succeeded);
        assert_eq!(row.error_code, None);
        assert_eq!(
            row.audio.as_ref().unwrap().input_bytes,
            Some(call.pcm.len() as u64)
        );
    }
    assert_eq!(rows[2].attempt_number, 1);
}

#[tokio::test]
async fn cancelling_a_lazy_gax_session_does_not_poison_shared_health() {
    let factory = Factory::new(vec![
        Mode::HeldReject(Arc::new(Semaphore::new(0))),
        Mode::Accepted,
    ]);
    let (gateway, usage, engine, accounts) = prepared_gateway(factory.clone(), breaker_config);
    let gateway = Arc::new(gateway);
    let first = Fixture::from_gateway(
        gateway.clone(),
        usage.clone(),
        engine.clone(),
        Arc::default(),
        accounts.clone(),
    )
    .await;
    factory.calls(1).await;
    // The SDK has only enqueued the configuration; no PCM or native response.
    first.close().await;
    let mut second =
        Fixture::from_gateway(gateway, usage.clone(), engine, Arc::default(), accounts).await;
    recognized(&mut second, &factory, 1, &original()).await;
    second.close().await;
    factory.closed().await;
    let calls = factory.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|call| call.key.as_str())
            .collect::<Vec<_>>(),
        ["primary-fixture", "primary-fixture"]
    );
    assert!(calls[0].pcm.is_empty());
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 2);
    assert_ne!(rows[0].request_id, rows[1].request_id);
    assert_eq!(rows[1].status, AttemptStatus::Succeeded);
    assert_eq!(rows[1].attempt_number, 1);
    assert_eq!(
        rows[1].audio.as_ref().unwrap().input_bytes,
        Some(calls[1].pcm.len() as u64)
    );
}

#[tokio::test]
async fn native_failure_after_pcm_is_not_replayed_but_the_next_session_uses_a_healthy_target() {
    let factory = Factory::new(vec![Mode::AfterAudio, Mode::Accepted]);
    let (gateway, usage, engine, accounts) = prepared_gateway(factory.clone(), breaker_config);
    let gateway = Arc::new(gateway);
    let mut first = Fixture::from_gateway(
        gateway.clone(),
        usage.clone(),
        engine.clone(),
        Arc::default(),
        accounts.clone(),
    )
    .await;
    let source = original();
    first.append(&source).await;
    error(&mut first).await;
    first.close().await;
    // The original request ended with exactly one vendor attempt despite known failure.
    assert_eq!(factory.calls.lock().unwrap().len(), 1);
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, AttemptStatus::Failed);
    assert_eq!(rows[0].upstream_status, Some(503));
    let accepted = rows[0].audio.as_ref().unwrap().input_bytes.unwrap();
    let sent = factory.pcm(0);
    assert!(accepted > 0 && accepted as usize == sent.len() && source.starts_with(&sent));
    let mut second =
        Fixture::from_gateway(gateway, usage.clone(), engine, Arc::default(), accounts).await;
    recognized(&mut second, &factory, 1, &source).await;
    second.close().await;
    factory.closed().await;
    let calls = factory.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|call| call.key.as_str())
            .collect::<Vec<_>>(),
        ["primary-fixture", "backup-fixture"]
    );
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 2);
    assert_ne!(rows[0].request_id, rows[1].request_id);
    assert_eq!(rows[1].status, AttemptStatus::Succeeded);
    assert_eq!(rows[1].attempt_number, 1);
    assert_eq!(
        rows[1].audio.as_ref().unwrap().input_bytes,
        Some(calls[1].pcm.len() as u64)
    );
}

#[tokio::test]
async fn known_pending_initial_timeout_trips_health_without_retrying_ambiguous_audio() {
    let factory = Factory::new(vec![
        Mode::HeldReject(Arc::new(Semaphore::new(0))),
        Mode::Accepted,
    ]);
    let (gateway, usage, engine, accounts) = prepared_gateway(factory.clone(), |config| {
        breaker_config(config);
        short_initialization(config);
    });
    let gateway = Arc::new(gateway);
    let mut first = Fixture::from_gateway(
        gateway.clone(),
        usage.clone(),
        engine.clone(),
        Arc::default(),
        accounts.clone(),
    )
    .await;
    first.append(&original()).await;
    let events = error(&mut first).await;
    assert_eq!(events.last().unwrap()["error"]["code"], "deadline_exceeded");
    first.close().await;
    assert_eq!(factory.calls.lock().unwrap().len(), 1);
    assert!(factory.pcm(0).is_empty());
    assert_eq!(terminal(&usage)[0].status, AttemptStatus::Interrupted);
    let mut second =
        Fixture::from_gateway(gateway, usage.clone(), engine, Arc::default(), accounts).await;
    recognized(&mut second, &factory, 1, &original()).await;
    second.close().await;
    factory.closed().await;
    assert_eq!(
        factory
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|call| call.key.clone())
            .collect::<Vec<_>>(),
        ["primary-fixture", "backup-fixture"]
    );
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].status, AttemptStatus::Succeeded);
    assert_eq!(rows[1].attempt_number, 1);
}
async fn error(fixture: &mut Fixture) -> Vec<Value> {
    let mut events = Vec::new();
    loop {
        let event = fixture.next().await;
        let done = event["type"] == "error";
        assert_ne!(
            event["type"],
            "conversation.item.input_audio_transcription.completed"
        );
        events.push(event);
        if done {
            return events;
        }
    }
}
async fn success(
    mut fixture: Fixture,
    factory: Arc<Factory>,
    mut events: Vec<Value>,
    source: &[u8],
    rejection: (u16, Code),
) {
    events.extend(
        fixture
            .until("conversation.item.input_audio_transcription.completed")
            .await,
    );
    let (_, usage) = fixture.close().await;
    factory.closed().await;
    let sent = factory.pcm(1);
    assert!(!sent.is_empty() && source.starts_with(&sent));
    assert!(factory.pcm(0).is_empty());
    let mut item = None;
    for kind in [
        "input_audio_buffer.speech_started",
        "input_audio_buffer.speech_stopped",
        "input_audio_buffer.committed",
        "conversation.item.input_audio_transcription.completed",
    ] {
        let found = events
            .iter()
            .filter(|event| event["type"] == kind)
            .collect::<Vec<_>>();
        assert_eq!(found.len(), 1, "duplicate or missing {kind}");
        if let Some(item) = &item {
            assert_eq!(&found[0]["item_id"], item);
        } else {
            item = Some(found[0]["item_id"].clone());
        }
    }
    assert!(
        events
            .iter()
            .all(|event| event["type"] != "session.updated")
    );
    let completed = events.last().unwrap();
    assert_eq!(completed["transcript"], "recognized");
    assert_eq!(
        completed["usage"]["seconds"].as_f64(),
        Some(sent.len() as f64 / 48_000.0)
    );
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].request_id, rows[1].request_id);
    assert_ne!(rows[0].attempt_id, rows[1].attempt_id);
    assert_eq!(rows[0].attempt_number, 1);
    assert_eq!(rows[1].attempt_number, 2);
    assert_eq!(rows[0].status, AttemptStatus::Failed);
    assert_eq!(rows[0].upstream_status, Some(rejection.0));
    assert_eq!(rows[0].acceptance, "rejected");
    assert_eq!(
        rows[0].usage.raw.as_ref().unwrap()["grpcCode"],
        rejection.1.name()
    );
    assert_eq!(rows[0].audio.as_ref().unwrap().input_bytes, None);
    assert_eq!(rows[1].status, AttemptStatus::Succeeded);
    assert_eq!(
        rows[1].retry_reason.as_deref(),
        Some("realtime_initial_handshake_failed")
    );
    assert_eq!(
        rows[1].audio.as_ref().unwrap().input_bytes,
        Some(sent.len() as u64)
    );
    assert_eq!(rows[1].error_code, None);
    let calls = factory.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].key, "primary-fixture");
    assert_eq!(calls[1].key, "backup-fixture");
    assert!(calls.iter().all(|call| call.closed));
}

#[tokio::test]
async fn initial_gax_unavailable_reselects_an_account_without_new_client_input() {
    let factory = Factory::new(vec![Mode::Reject(Code::Unavailable), Mode::Accepted]);
    let mut fixture = fixture(factory.clone(), |_| {}).await;
    // Fallback must happen before microphone input, without another client event.
    factory.calls(2).await;
    let source = original();
    fixture.append(&source).await;
    success(
        fixture,
        factory,
        Vec::new(),
        &source,
        (503, Code::Unavailable),
    )
    .await;
}

#[tokio::test]
async fn lazy_handshake_keeps_the_tier_budget_across_native_reconnections() {
    let factory = Factory::new(vec![Mode::Reject(Code::Unavailable), Mode::Accepted]);
    let mut fixture = fixture(factory.clone(), |config| {
        config
            .deployments
            .get_mut(&DeploymentId("same-account-chat".into()))
            .unwrap()
            .priority = 0;
        for id in ["backup-chat", "spare-chat"] {
            config
                .deployments
                .get_mut(&DeploymentId(id.into()))
                .unwrap()
                .priority = 10;
        }
        let group = config.models.get_mut("agent-default").unwrap();
        group.deployments.retain(|id| id.0 != "spare-chat");
        group.strategy = muxwing_config::Strategy::PriorityWeighted;
        group.retry.max_attempts = 2;
        group.retry.priority_max_attempts = [(0, 1), (10, 1)].into();
    })
    .await;
    // A rejected lazy native RPC must not reset the primary tier and select its
    // other deployment when connect_session is entered again.
    factory.calls(2).await;
    let source = original();
    fixture.append(&source).await;
    success(
        fixture,
        factory,
        Vec::new(),
        &source,
        (503, Code::Unavailable),
    )
    .await;
}

#[tokio::test]
async fn rejected_first_append_restores_original_audio_and_one_public_turn() {
    let gate = Arc::new(Semaphore::new(0));
    let factory = Factory::new(vec![Mode::HeldReject(gate.clone()), Mode::Accepted]);
    let mut fixture = fixture(factory.clone(), |_| {}).await;
    let source = original();
    fixture.append(&source).await;
    let events = fixture.until("input_audio_buffer.speech_started").await;
    gate.add_permits(1);
    success(fixture, factory, events, &source, (503, Code::Unavailable)).await;
}

#[tokio::test]
async fn initial_gax_authentication_reselects_account_without_waiting() {
    let factory = Factory::new(vec![Mode::Reject(Code::Unauthenticated), Mode::Accepted]);
    let mut fixture = fixture(factory.clone(), |config| {
        config
            .models
            .get_mut("agent-default")
            .unwrap()
            .retry
            .backoff_ms = 30_000;
    })
    .await;
    factory.calls(2).await;
    let source = original();
    fixture.append(&source).await;
    success(
        fixture,
        factory,
        Vec::new(),
        &source,
        (401, Code::Unauthenticated),
    )
    .await;
}

#[tokio::test]
async fn initial_gax_request_errors_and_disabled_unknown_failover_do_not_retry() {
    for (code, status) in [(Code::PermissionDenied, 403), (Code::InvalidArgument, 400)] {
        let factory = Factory::new(vec![Mode::Reject(code), Mode::Accepted]);
        let mut fixture = fixture(factory.clone(), |config| {
            config
                .models
                .get_mut("agent-default")
                .unwrap()
                .retry
                .http_failure
                .unknown_max_fallbacks = 0;
        })
        .await;
        error(&mut fixture).await;
        let (_, usage) = fixture.close().await;
        factory.closed().await;
        assert_eq!(factory.calls.lock().unwrap().len(), 1);
        let rows = terminal(&usage);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].status, AttemptStatus::Failed);
        assert_eq!(rows[0].acceptance, "rejected");
        assert_eq!(rows[0].usage.raw.as_ref().unwrap()["grpcCode"], code.name());
        assert_eq!(rows[0].upstream_status, Some(status));
    }
}

#[tokio::test]
async fn lazy_unknown_failures_share_a_bounded_budget_across_connection_plans() {
    let factory = Factory::new(vec![Mode::Reject(Code::PermissionDenied), Mode::Accepted]);
    let mut fixture = fixture(factory.clone(), |config| {
        config
            .models
            .get_mut("agent-default")
            .unwrap()
            .deployments
            .retain(|id| id.0 != "same-account-chat");
    })
    .await;
    factory.calls(2).await;
    let source = original();
    fixture.append(&source).await;
    success(
        fixture,
        factory,
        Vec::new(),
        &source,
        (403, Code::PermissionDenied),
    )
    .await;

    let factory = Factory::new(vec![
        Mode::Reject(Code::PermissionDenied),
        Mode::Reject(Code::NotFound),
        Mode::Accepted,
    ]);
    let mut fixture = self::fixture(factory.clone(), |config| {
        config
            .models
            .get_mut("agent-default")
            .unwrap()
            .retry
            .max_attempts = 3;
    })
    .await;
    error(&mut fixture).await;
    let (_, usage) = fixture.close().await;
    factory.closed().await;
    let calls = factory.calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        2,
        "unknown budget was reset on a lazy reconnect"
    );
    assert!(calls.iter().all(|call| call.pcm.is_empty() && call.closed));
    assert_eq!(
        calls[1].key, "primary-fixture",
        "unknown failures must not exclude the whole account"
    );
    assert_eq!(terminal(&usage).len(), 2);
}

#[tokio::test]
async fn successful_pcm_enqueue_then_gax_error_is_never_replayed_to_another_account() {
    let factory = Factory::new(vec![Mode::AfterAudio, Mode::Accepted]);
    let mut fixture = fixture(factory.clone(), |_| {}).await;
    let source = original();
    fixture.append(&source).await;
    error(&mut fixture).await;
    let (_, usage) = fixture.close().await;
    factory.closed().await;
    assert_eq!(factory.calls.lock().unwrap().len(), 1);
    let sent = factory.pcm(0);
    assert!(!sent.is_empty() && source.starts_with(&sent));
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, AttemptStatus::Failed);
    assert_eq!(
        rows[0].audio.as_ref().unwrap().input_bytes,
        Some(sent.len() as u64)
    );
}

#[tokio::test]
async fn zero_pcm_without_initial_certificate_cannot_enable_fallback() {
    for mode in [Mode::Eof, Mode::ControlThenReject] {
        let factory = Factory::new(vec![mode, Mode::Accepted]);
        let mut fixture = fixture(factory.clone(), |_| {}).await;
        error(&mut fixture).await;
        let (_, usage) = fixture.close().await;
        factory.closed().await;
        assert_eq!(factory.calls.lock().unwrap().len(), 1);
        assert!(factory.pcm(0).is_empty());
        assert_eq!(terminal(&usage)[0].status, AttemptStatus::Failed);
    }
}

#[tokio::test]
async fn sync_and_async_handshakes_share_the_original_attempt_budget() {
    let factory = Factory::new(vec![
        Mode::SyncFailure,
        Mode::Reject(Code::Unavailable),
        Mode::Accepted,
    ]);
    let mut fixture = fixture(factory.clone(), |config| {
        config
            .models
            .get_mut("agent-default")
            .unwrap()
            .retry
            .max_attempts = 2
    })
    .await;
    error(&mut fixture).await;
    let (_, usage) = fixture.close().await;
    factory.closed().await;
    assert_eq!(factory.calls.lock().unwrap().len(), 2);
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.status == AttemptStatus::Failed));
    assert_eq!(rows[0].attempt_number, 1);
    assert_eq!(rows[1].attempt_number, 2);
}

#[tokio::test]
async fn pending_initial_receive_and_append_expire_without_releasing_the_sdk_gate() {
    for append in [false, true] {
        let gate = Arc::new(Semaphore::new(0));
        let factory = Factory::new(vec![Mode::HeldReject(gate), Mode::Accepted]);
        let mut fixture = fixture(factory.clone(), short_initialization).await;
        if append {
            fixture.append(&original()).await;
            fixture.until("input_audio_buffer.speech_started").await;
        }
        let events = timeout(Duration::from_millis(900), error(&mut fixture))
            .await
            .unwrap();
        assert_eq!(events.last().unwrap()["error"]["code"], "deadline_exceeded");
        let (_, usage) = fixture.close().await;
        factory.closed().await;
        assert_eq!(factory.calls.lock().unwrap().len(), 1);
        assert!(factory.pcm(0).is_empty());
        let rows = terminal(&usage);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].status, AttemptStatus::Interrupted);
        assert_eq!(rows[0].error_code.as_deref(), Some("deadline_exceeded"));
        assert_eq!(rows[0].audio.as_ref().unwrap().input_bytes, None);
    }
}

#[tokio::test]
async fn a_lazy_fallback_keeps_the_absolute_initial_deadline_from_the_first_account() {
    let first_gate = Arc::new(Semaphore::new(0));
    let second_gate = Arc::new(Semaphore::new(0));
    let factory = Factory::new(vec![
        Mode::HeldReject(first_gate.clone()),
        Mode::HeldReject(second_gate),
        Mode::Accepted,
    ]);
    let mut fixture = fixture(factory.clone(), |config| {
        short_initialization(config);
        config
            .models
            .get_mut("agent-default")
            .unwrap()
            .retry
            .total_timeout_ms = 900;
    })
    .await;
    factory.calls(1).await;
    // Spend most of the shared budget before the first certified rejection.
    // A newly granted 900 ms budget on the backup account would fail the bound.
    tokio::time::sleep(Duration::from_millis(600)).await;
    first_gate.add_permits(1);
    factory.calls(2).await;
    let events = timeout(Duration::from_millis(600), error(&mut fixture))
        .await
        .expect("fallback reset the original initialization deadline");
    assert_eq!(events.last().unwrap()["error"]["code"], "deadline_exceeded");
    let (_, usage) = fixture.close().await;
    factory.closed().await;
    let calls = factory.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|call| call.pcm.is_empty() && call.closed));
    assert_eq!(calls[0].key, "primary-fixture");
    assert_eq!(calls[1].key, "backup-fixture");
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].request_id, rows[1].request_id);
    assert_ne!(rows[0].attempt_id, rows[1].attempt_id);
    assert_eq!(rows[0].attempt_number, 1);
    assert_eq!(rows[0].status, AttemptStatus::Failed);
    assert_eq!(rows[0].upstream_status, Some(503));
    assert_eq!(rows[0].acceptance, "rejected");
    assert_eq!(rows[1].attempt_number, 2);
    assert_eq!(rows[1].status, AttemptStatus::Interrupted);
    assert_eq!(rows[1].error_code.as_deref(), Some("deadline_exceeded"));
    assert_eq!(rows[1].acceptance, "unknown");
    assert_eq!(rows[1].upstream_status, None);
    assert!(
        rows.iter()
            .all(|row| row.audio.as_ref().unwrap().input_bytes.is_none())
    );
}

#[tokio::test]
async fn client_close_during_a_lazy_fallback_releases_both_accounts_without_another_attempt() {
    let first_gate = Arc::new(Semaphore::new(0));
    let second_gate = Arc::new(Semaphore::new(0));
    let factory = Factory::new(vec![
        Mode::HeldReject(first_gate.clone()),
        Mode::HeldReject(second_gate),
        Mode::Accepted,
    ]);
    let mut fixture = fixture(factory.clone(), |_| {}).await;
    factory.calls(1).await;
    first_gate.add_permits(1);
    factory.calls(2).await;
    fixture.append(&original()).await;
    fixture.until("input_audio_buffer.speech_started").await;
    // Fixture::close also checks every account, global/session admission and
    // usage reservation are released before returning.
    let (_, usage) = fixture.close().await;
    factory.closed().await;
    let calls = factory.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|call| call.pcm.is_empty() && call.closed));
    assert_eq!(calls[0].key, "primary-fixture");
    assert_eq!(calls[1].key, "backup-fixture");
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].request_id, rows[1].request_id);
    assert_ne!(rows[0].attempt_id, rows[1].attempt_id);
    assert_eq!(rows[0].attempt_number, 1);
    assert_eq!(rows[0].status, AttemptStatus::Failed);
    assert_eq!(rows[0].upstream_status, Some(503));
    assert_eq!(rows[0].acceptance, "rejected");
    assert_eq!(rows[1].attempt_number, 2);
    assert_eq!(rows[1].status, AttemptStatus::Interrupted);
    assert_eq!(rows[1].acceptance, "unknown");
    assert_eq!(rows[1].upstream_status, None);
    assert_eq!(
        rows[1].retry_reason.as_deref(),
        Some("realtime_initial_handshake_failed")
    );
    assert!(
        rows.iter()
            .all(|row| row.audio.as_ref().unwrap().input_bytes.is_none())
    );
}

fn short_initialization(config: &mut Config) {
    let retry = &mut config.models.get_mut("agent-default").unwrap().retry;
    retry.total_timeout_ms = 300;
    retry.read_idle_timeout_ms = 2000;
    config.limits.response_write_timeout_ms = 2000;
    config.limits.realtime.max_session_ms = 3000;
}

#[tokio::test]
async fn a_native_control_response_releases_the_initial_cap_without_waiting_for_a_transcript() {
    let factory = Factory::new(vec![Mode::Established]);
    let mut fixture = fixture(factory.clone(), short_initialization).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    let source = original();
    fixture.append(&source).await;
    fixture
        .until("conversation.item.input_audio_transcription.completed")
        .await;
    let (_, usage) = fixture.close().await;
    factory.closed().await;
    assert_eq!(factory.calls.lock().unwrap().len(), 1);
    let sent = factory.pcm(0);
    assert!(!sent.is_empty() && source.starts_with(&sent));
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, AttemptStatus::Succeeded);
    assert_eq!(
        rows[0].audio.as_ref().unwrap().input_bytes,
        Some(sent.len() as u64)
    );
}

#[tokio::test]
async fn accepted_pcm_releases_the_initial_cap_without_recreating_a_blocked_append_future() {
    let gate = Arc::new(Semaphore::new(0));
    let factory = Factory::new(vec![Mode::BlockedAfterAudio(gate.clone())]);
    let mut fixture = fixture(factory.clone(), short_initialization).await;
    // A quiet manual commit submits one original buffer larger than three
    // Google frames; the first accepted frame establishes the lazy connection
    // while the same append future remains blocked on later frames.
    let source = pcm(0, 32);
    fixture.append(&source).await;
    fixture
        .send(json!({"type":"input_audio_buffer.commit"}))
        .await;
    factory.audio(0).await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    gate.add_permits(1);
    let events = fixture
        .until("conversation.item.input_audio_transcription.completed")
        .await;
    let (_, usage) = fixture.close().await;
    factory.closed().await;
    assert_eq!(factory.calls.lock().unwrap().len(), 1);
    assert_eq!(factory.pcm(0), source);
    assert_eq!(
        events
            .iter()
            .filter(|event| event["type"] == "input_audio_buffer.committed")
            .count(),
        1
    );
    assert!(
        events
            .iter()
            .all(|event| event["type"] != "input_audio_buffer.speech_started")
    );
    assert_eq!(
        events.last().unwrap()["usage"]["seconds"].as_f64(),
        Some(source.len() as f64 / 48_000.0)
    );
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, AttemptStatus::Succeeded);
    assert_eq!(rows[0].error_code, None);
    assert_eq!(
        rows[0].audio.as_ref().unwrap().input_bytes,
        Some(source.len() as u64)
    );
}

#[tokio::test]
async fn cancelled_unknown_first_append_cannot_use_zero_usage_to_retry() {
    let gate = Arc::new(Semaphore::new(0));
    let factory = Factory::new(vec![Mode::HeldReject(gate), Mode::Accepted]);
    let mut fixture = fixture(factory.clone(), |_| {}).await;
    fixture.append(&original()).await;
    fixture.until("input_audio_buffer.speech_started").await;
    let (_, usage) = fixture.close().await;
    factory.closed().await;
    assert_eq!(factory.calls.lock().unwrap().len(), 1);
    assert!(factory.pcm(0).is_empty());
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, AttemptStatus::Interrupted);
}

#[tokio::test]
async fn a_bound_public_session_does_not_fallback_after_a_later_zero_pcm_rejection() {
    let gate = Arc::new(Semaphore::new(0));
    let factory = Factory::new(vec![
        Mode::Accepted,
        Mode::HeldReject(gate.clone()),
        Mode::Accepted,
    ]);
    let mut fixture = fixture(factory.clone(), |_| {}).await;
    fixture.append(&original()).await;
    fixture
        .until("conversation.item.input_audio_transcription.completed")
        .await;
    fixture.append(&original()).await;
    factory.calls(2).await;
    gate.add_permits(1);
    error(&mut fixture).await;
    let (_, usage) = fixture.close().await;
    factory.closed().await;
    let calls = factory.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].key, "primary-fixture");
    assert_eq!(calls[1].key, "primary-fixture");
    assert!(!calls[0].pcm.is_empty() && calls[1].pcm.is_empty());
    let rows = terminal(&usage);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].status, AttemptStatus::Succeeded);
    assert_eq!(rows[1].status, AttemptStatus::Failed);
    assert_eq!(rows[1].upstream_status, Some(503));
}
