use super::*;
use bytes::Bytes;
use muxwing_core::{
    domain::ProviderKind,
    protocol::realtime::{ClientAction, ClientEvent, TranscriptionSession},
    providers::{
        AdapterError, AudioUsage, ResponseMetadata,
        realtime::{
            ConnectError, RealtimeAcknowledgement, RealtimeAdapter, RealtimeConnector,
            RealtimeContext, RealtimeContinuation, RealtimeOutput, RealtimeRestart,
            RealtimeSession,
        },
    },
};
use muxwing_providers::compatible::CompatibleProvider;
use std::{collections::VecDeque, sync::atomic::AtomicUsize};

struct Adapter {
    connections: Arc<AtomicUsize>,
    first_commit_delay: Duration,
}
struct Native {
    state: TranscriptionSession,
    metadata: ResponseMetadata,
    output: VecDeque<RealtimeOutput>,
    submitted: usize,
    committed: bool,
    cleared: bool,
    commit_delay: Duration,
    drain_until: Option<tokio::time::Instant>,
}
#[async_trait::async_trait]
impl RealtimeAdapter for Adapter {
    async fn connect(
        &self,
        context: RealtimeContext<'_>,
        _: Arc<dyn RealtimeConnector>,
    ) -> Result<Box<dyn RealtimeSession>, ConnectError> {
        self.connections.fetch_add(1, Ordering::Relaxed);
        let mut output = VecDeque::new();
        if context.continuation.is_none_or(|value| {
            matches!(
                value.acknowledgement,
                RealtimeAcknowledgement::SessionUpdated
            )
        }) {
            output.push_back(RealtimeOutput::Event(Bytes::from(
                json!({"type":"session.updated","session":context.session}).to_string(),
            )));
        } else if context.continuation.is_some_and(|value| {
            matches!(value.acknowledgement, RealtimeAcknowledgement::AudioCleared)
        }) {
            output.push_back(RealtimeOutput::Event(Bytes::from_static(
                br#"{"type":"input_audio_buffer.cleared"}"#,
            )));
        }
        Ok(Box::new(Native {
            state: context.session.clone(),
            metadata: ResponseMetadata {
                audio: Some(AudioUsage::default()),
                ..Default::default()
            },
            output,
            submitted: context.continuation.map_or(0, |v| v.submitted_items),
            committed: false,
            cleared: false,
            commit_delay: if context.continuation.is_none() {
                self.first_commit_delay
            } else {
                Duration::ZERO
            },
            drain_until: None,
        }))
    }
}
#[async_trait::async_trait]
impl RealtimeSession for Native {
    async fn send(&mut self, bytes: Bytes) -> Result<(), AdapterError> {
        let event = ClientEvent::parse(&bytes)?;
        match &event.action {
            ClientAction::Append { .. } => {
                let usage = self.metadata.audio.as_mut().unwrap();
                usage.input_bytes = Some(usage.input_bytes.unwrap_or(0) + 480);
            }
            ClientAction::Commit { .. } => {
                self.committed = true;
                self.drain_until = (!self.commit_delay.is_zero())
                    .then(|| tokio::time::Instant::now() + self.commit_delay);
                self.submitted += 1;
                self.metadata.response_id = Some(format!("native-{}", self.submitted));
                self.output.push_back(RealtimeOutput::Event(Bytes::from(json!({"type":"conversation.item.input_audio_transcription.completed","transcript":"ok","item_id":format!("item-{}",self.submitted)}).to_string())));
                self.output
                    .push_back(RealtimeOutput::Restart(Box::new(RealtimeRestart {
                        session: Box::new(self.state.clone()),
                        trigger: event,
                        continuation: RealtimeContinuation {
                            acknowledgement: RealtimeAcknowledgement::InputCommitted,
                            previous_item_id: Some(format!("item-{}", self.submitted)),
                            submitted_items: self.submitted,
                        },
                    })));
            }
            ClientAction::SessionUpdate { session, .. } => {
                let candidate = self.state.updated(session)?;
                self.committed = true;
                self.output
                    .push_back(RealtimeOutput::Restart(Box::new(RealtimeRestart {
                        session: Box::new(candidate),
                        trigger: event,
                        continuation: RealtimeContinuation {
                            acknowledgement: RealtimeAcknowledgement::SessionUpdated,
                            previous_item_id: None,
                            submitted_items: self.submitted,
                        },
                    })));
            }
            ClientAction::Clear { .. } => {
                self.cleared = true;
                self.output
                    .push_back(RealtimeOutput::Restart(Box::new(RealtimeRestart {
                        session: Box::new(self.state.clone()),
                        trigger: event,
                        continuation: RealtimeContinuation {
                            acknowledgement: RealtimeAcknowledgement::AudioCleared,
                            previous_item_id: None,
                            submitted_items: self.submitted,
                        },
                    })));
            }
        }
        Ok(())
    }
    async fn receive(&mut self) -> Result<Option<RealtimeOutput>, AdapterError> {
        if let Some(deadline) = self.drain_until {
            // Client receives cancel this future; the native drain still ends
            // at its original deadline, rather than starting a new delay.
            tokio::time::sleep_until(deadline).await;
            self.drain_until = None;
        }
        if let Some(output) = self.output.pop_front() {
            return Ok(Some(output));
        }
        std::future::pending().await
    }
    async fn close(&mut self) -> Result<(), AdapterError> {
        Ok(())
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
    fn upstream_request_id(&self) -> Option<&str> {
        self.metadata.response_id.as_deref()
    }
    fn upstream_status(&self) -> Option<u16> {
        self.committed.then_some(200)
    }
    fn has_pending_audio(&self) -> bool {
        self.metadata.audio.as_ref().unwrap().input_bytes.is_some()
            && !self.committed
            && !self.cleared
    }
    fn is_restarting(&self) -> bool {
        self.committed || self.cleared
    }
}

async fn exercise(turns: usize, queue_next_turn: bool, change_language: bool, clear_initial: bool) {
    let connections = Arc::new(AtomicUsize::new(0));
    let mut provider = CompatibleProvider::default();
    provider
        .register_realtime(Adapter {
            connections: connections.clone(),
            first_commit_delay: Duration::ZERO,
        })
        .unwrap();
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    registry.register(ProviderKind::OpenAi, provider).unwrap();
    let (gateway, usage, engine) = gateway_with_registry(
        "127.0.0.1:1".parse().unwrap(),
        |config| {
            for account in config.accounts.values_mut() {
                account.max_concurrency = 1;
            }
        },
        registry,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(gateway, listener));
    let mut ws = client_address(address).await;
    assert_eq!(next(&mut ws).await["type"], "session.created");
    send(&mut ws, update()).await;
    assert_eq!(next(&mut ws).await["type"], "session.updated");
    if clear_initial {
        send(
            &mut ws,
            json!({"type":"input_audio_buffer.append","audio":"AAAA"}),
        )
        .await;
        send(&mut ws, json!({"type":"input_audio_buffer.clear"})).await;
        assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.cleared");
    }
    if queue_next_turn {
        for _ in 0..turns {
            send_turn(&mut ws).await;
        }
        for _ in 0..turns {
            assert_eq!(next(&mut ws).await["transcript"], "ok");
        }
    } else {
        for turn in 0..turns {
            if turn > 0 && change_language {
                send(&mut ws, json!({"type":"session.update","session":{"type":"transcription","audio":{"input":{"transcription":{"language":"zh"}}}}})).await;
                let changed = next(&mut ws).await;
                assert_eq!(changed["type"], "session.updated");
                assert_eq!(
                    changed["session"]["audio"]["input"]["transcription"]["language"],
                    "zh"
                );
            }
            send_turn(&mut ws).await;
            assert_eq!(next(&mut ws).await["transcript"], "ok");
        }
    }
    ws.close(None).await.unwrap();
    timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        connections.load(Ordering::Relaxed),
        turns + usize::from(clear_initial)
    );
    assert_eq!(engine.realtime_admission.active(), 0);
    assert_eq!(engine.admission.active(), 0);
    let events = usage.events.lock().unwrap();
    let attempts = events
        .iter()
        .filter(|record| record.status.is_terminal())
        .collect::<Vec<_>>();
    assert_eq!(attempts.len(), turns + usize::from(clear_initial));
    if clear_initial {
        let cancelled = attempts[0];
        assert_eq!(cancelled.status, AttemptStatus::Interrupted);
        assert_eq!(
            cancelled.error_code.as_deref(),
            Some("realtime_audio_cleared")
        );
        assert_eq!(cancelled.acceptance, "unknown");
        assert_eq!(cancelled.upstream_status, None);
        assert_eq!(cancelled.upstream_response_id, None);
        assert_eq!(cancelled.audio.as_ref().unwrap().input_bytes, Some(480));
    }
    for (index, attempt) in attempts.iter().skip(usize::from(clear_initial)).enumerate() {
        assert_eq!(attempt.status, AttemptStatus::Succeeded);
        assert_eq!(attempt.upstream_status, Some(200));
        assert_eq!(attempt.acceptance, "accepted");
        assert_eq!(
            attempt.upstream_request_id.as_deref(),
            Some(format!("native-{}", index + 1).as_str())
        );
    }
}

async fn send_turn(ws: &mut WebSocketStream<TcpStream>) {
    send(
        ws,
        json!({"type":"input_audio_buffer.append","audio":"AAAA"}),
    )
    .await;
    send(ws, json!({"type":"input_audio_buffer.commit"})).await;
}
#[tokio::test]
async fn completed_turn_close_does_not_open_an_empty_attempt() {
    exercise(1, false, false, false).await;
}
#[tokio::test]
async fn queued_turn_releases_old_permit_and_gets_its_own_attempt() {
    exercise(2, true, false, false).await;
}

#[tokio::test]
async fn language_change_after_completion_configures_next_rpc_without_an_empty_attempt() {
    exercise(2, false, true, false).await;
}

#[tokio::test]
async fn cleared_native_rpc_is_interrupted_without_inventing_upstream_acceptance() {
    exercise(2, false, true, true).await;
}

#[tokio::test]
async fn incoming_audio_keeps_session_active_while_committed_rpc_drains() {
    let connections = Arc::new(AtomicUsize::new(0));
    let mut provider = CompatibleProvider::default();
    provider
        .register_realtime(Adapter {
            connections: connections.clone(),
            first_commit_delay: Duration::from_millis(1500),
        })
        .unwrap();
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    registry.register(ProviderKind::OpenAi, provider).unwrap();
    let (gateway, usage, engine) = gateway_with_registry(
        "127.0.0.1:1".parse().unwrap(),
        |config| {
            for account in config.accounts.values_mut() {
                account.max_concurrency = 1;
            }
            for model in config.models.values_mut() {
                model.retry.read_idle_timeout_ms = 500;
            }
        },
        registry,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(gateway, listener));
    let mut ws = client_address(address).await;
    assert_eq!(next(&mut ws).await["type"], "session.created");
    send(&mut ws, update()).await;
    assert_eq!(next(&mut ws).await["type"], "session.updated");
    send_turn(&mut ws).await;

    // The prior RPC takes three idle windows to finish. Each microphone frame
    // is activity even though it must wait for the replacement RPC.
    let frames = 8;
    for _ in 0..frames {
        tokio::time::sleep(Duration::from_millis(150)).await;
        send(
            &mut ws,
            json!({"type":"input_audio_buffer.append","audio":"AAAA"}),
        )
        .await;
    }
    send(&mut ws, json!({"type":"input_audio_buffer.commit"})).await;
    for item in ["item-1", "item-2"] {
        let completed = next(&mut ws).await;
        assert_eq!(
            completed["type"],
            "conversation.item.input_audio_transcription.completed"
        );
        assert_eq!(completed["item_id"], item);
        assert_eq!(completed["transcript"], "ok");
    }
    ws.close(None).await.unwrap();
    timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(connections.load(Ordering::Relaxed), 2);
    assert_eq!(engine.realtime_admission.active(), 0);
    let events = usage.events.lock().unwrap();
    let attempts: Vec<_> = events
        .iter()
        .filter(|event| event.status.is_terminal())
        .collect();
    assert_eq!(attempts.len(), 2);
    assert!(attempts.iter().all(|attempt| {
        attempt.status == AttemptStatus::Succeeded && attempt.error_code.is_none()
    }));
    assert_eq!(attempts[0].audio.as_ref().unwrap().input_bytes, Some(480));
    assert_eq!(
        attempts[1].audio.as_ref().unwrap().input_bytes,
        Some(480 * frames)
    );
}
