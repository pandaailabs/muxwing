//! OpenAI transcription events wrap the shared typed Google recognition session.
use super::RealtimeOptions;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use muxwing_core::{
    protocol::{
        realtime::{ClientAction, ClientEvent, ServerEvent, ServerEventKind, TranscriptionSession},
        transcription::output::TranscriptionUsage,
    },
    providers::{
        AdapterError, ResponseMetadata,
        realtime::{
            RealtimeAcknowledgement, RealtimeContext, RealtimeContinuation, RealtimeLimits,
            RealtimeOutput, RealtimeRestart, RealtimeSession,
            native::{NativeOutput, NativeTranscriptionSession, SegmentId},
        },
    },
};
use std::collections::VecDeque;

const SEGMENT: SegmentId = SegmentId(0);

pub(super) struct GoogleSession {
    native: Box<dyn NativeTranscriptionSession>,
    options: RealtimeOptions,
    project: String,
    state: TranscriptionSession,
    limits: RealtimeLimits,
    output: VecDeque<Bytes>,
    item: Option<String>,
    previous: Option<String>,
    submitted: usize,
    commit: Option<ClientEvent>,
    resolved: bool,
    ended: bool,
    restart: Option<Box<RealtimeRestart>>,
}

impl GoogleSession {
    pub(super) fn new(
        context: RealtimeContext<'_>,
        options: RealtimeOptions,
        project: String,
        native: Box<dyn NativeTranscriptionSession>,
    ) -> Result<Self, AdapterError> {
        let mut value = Self {
            native,
            options,
            project,
            state: context.session.clone(),
            limits: context.limits.clone(),
            output: VecDeque::new(),
            item: None,
            previous: context
                .continuation
                .and_then(|value| value.previous_item_id.clone()),
            submitted: context
                .continuation
                .map_or(0, |value| value.submitted_items),
            commit: None,
            resolved: false,
            ended: false,
            restart: None,
        };
        match context.continuation.map(|value| value.acknowledgement) {
            Some(RealtimeAcknowledgement::InputCommitted) => (),
            Some(RealtimeAcknowledgement::AudioCleared) => value.emit(ServerEventKind::Cleared)?,
            _ => value.updated()?,
        }
        Ok(value)
    }

    fn emit(&mut self, event: ServerEventKind) -> Result<(), AdapterError> {
        self.output.push_back(Bytes::from(
            serde_json::to_vec(&ServerEvent {
                event_id: id("event"),
                event,
            })
            .map_err(|_| AdapterError::InvalidResponse)?,
        ));
        Ok(())
    }

    fn updated(&mut self) -> Result<(), AdapterError> {
        self.emit(ServerEventKind::SessionUpdated {
            session: Box::new(self.state.clone()),
        })
    }

    async fn restart(
        &mut self,
        state: TranscriptionSession,
        trigger: ClientEvent,
        acknowledgement: RealtimeAcknowledgement,
    ) -> Result<(), AdapterError> {
        self.native.close().await?;
        self.resolved = true;
        self.restart = Some(Box::new(RealtimeRestart {
            session: Box::new(state),
            trigger,
            continuation: RealtimeContinuation {
                acknowledgement,
                previous_item_id: self.previous.clone(),
                submitted_items: self.submitted,
            },
        }));
        Ok(())
    }

    async fn append(&mut self, audio: &str) -> Result<(), AdapterError> {
        let bytes = Bytes::from(
            STANDARD
                .decode(audio)
                .map_err(|_| AdapterError::InvalidEvent)?,
        );
        if self.item.is_none() && self.submitted >= self.limits.max_session_items {
            return Err(AdapterError::UnsupportedParameter(
                "realtime transcription item limit reached",
            ));
        }
        self.native.append(SEGMENT, bytes).await?;
        self.item.get_or_insert_with(|| id("item"));
        Ok(())
    }

    async fn commit(&mut self, trigger: ClientEvent) -> Result<(), AdapterError> {
        let item = self.item.clone().ok_or(AdapterError::InvalidEvent)?;
        self.native.end_segment(SEGMENT).await?;
        self.commit = Some(trigger);
        self.emit(ServerEventKind::Committed {
            item_id: item.clone(),
            previous_item_id: self.previous.clone(),
        })?;
        self.previous = Some(item);
        self.submitted += 1;
        Ok(())
    }

    fn observe(&mut self, output: NativeOutput) -> Result<(), AdapterError> {
        match output {
            NativeOutput::Delta { segment, text } => {
                if segment != SEGMENT || self.commit.is_none() {
                    return Err(AdapterError::InvalidResponse);
                }
                self.emit(ServerEventKind::Delta {
                    item_id: self.item.clone().ok_or(AdapterError::InvalidResponse)?,
                    content_index: 0,
                    delta: text,
                })
            }
            NativeOutput::Completed {
                segment,
                transcript,
                input_bytes,
            } => {
                if segment != SEGMENT || self.commit.is_none() {
                    return Err(AdapterError::InvalidResponse);
                }
                let bytes =
                    usize::try_from(input_bytes).map_err(|_| AdapterError::InvalidResponse)?;
                self.emit(ServerEventKind::Completed {
                    item_id: self.item.clone().ok_or(AdapterError::InvalidResponse)?,
                    content_index: 0,
                    transcript,
                    usage: TranscriptionUsage::Duration {
                        seconds: self
                            .state
                            .config
                            .audio
                            .input
                            .format
                            .duration_seconds(bytes)?,
                    },
                })
            }
            NativeOutput::Hypothesis { .. } | NativeOutput::Failed { .. } => {
                Err(AdapterError::InvalidResponse)
            }
        }
    }
}

#[async_trait::async_trait]
impl RealtimeSession for GoogleSession {
    async fn send(&mut self, bytes: Bytes) -> Result<(), AdapterError> {
        if self.ended || self.is_restarting() {
            return Err(AdapterError::AfterTerminal);
        }
        if self.output.len() >= self.limits.max_pending_items {
            return Err(AdapterError::UnsupportedParameter(
                "realtime event queue is full",
            ));
        }
        let event = ClientEvent::parse(&bytes)?;
        let extensions = match &event.action {
            ClientAction::Append { extensions, .. }
            | ClientAction::Commit { extensions }
            | ClientAction::Clear { extensions }
            | ClientAction::SessionUpdate { extensions, .. } => extensions,
        };
        if !extensions.is_empty() {
            return Err(AdapterError::UnsupportedParameter(
                "unsupported Google realtime event field",
            ));
        }
        match &event.action {
            ClientAction::Append { audio, .. } => self.append(audio).await,
            ClientAction::Commit { .. } => self.commit(event).await,
            ClientAction::Clear { .. } => {
                if self.item.is_some() {
                    self.restart(
                        self.state.clone(),
                        event,
                        RealtimeAcknowledgement::AudioCleared,
                    )
                    .await
                } else {
                    self.emit(ServerEventKind::Cleared)
                }
            }
            ClientAction::SessionUpdate { session, .. } => {
                let candidate = self.state.updated(session)?;
                self.options.request(
                    &candidate,
                    &self.project,
                    self.native
                        .metadata()
                        .actual_model
                        .as_deref()
                        .ok_or(AdapterError::InvalidResponse)?,
                )?;
                if candidate.model() != self.state.model() {
                    return Err(AdapterError::UnsupportedParameter(
                        "changing the routed model requires a new realtime connection",
                    ));
                }
                if serde_json::to_value(&candidate.config)
                    .map_err(|_| AdapterError::InvalidEvent)?
                    == serde_json::to_value(&self.state.config)
                        .map_err(|_| AdapterError::InvalidEvent)?
                {
                    return self.updated();
                }
                if self.item.is_some() {
                    return Err(AdapterError::UnsupportedParameter(
                        "commit or clear buffered audio before changing Google realtime settings",
                    ));
                }
                self.restart(candidate, event, RealtimeAcknowledgement::SessionUpdated)
                    .await
            }
        }
    }

    async fn receive(&mut self) -> Result<Option<RealtimeOutput>, AdapterError> {
        loop {
            if let Some(event) = self.output.pop_front() {
                return Ok(Some(RealtimeOutput::Event(event)));
            }
            if self.ended {
                return Ok(None);
            }
            if let Some(restart) = self.restart.take() {
                self.ended = true;
                return Ok(Some(RealtimeOutput::Restart(restart)));
            }
            let output = self
                .native
                .receive()
                .await?
                .ok_or(AdapterError::MissingTerminal)?;
            let completed = matches!(output, NativeOutput::Completed { .. });
            self.observe(output)?;
            if completed {
                let trigger = self.commit.take().ok_or(AdapterError::MissingTerminal)?;
                self.restart(
                    self.state.clone(),
                    trigger,
                    RealtimeAcknowledgement::InputCommitted,
                )
                .await?;
            }
        }
    }

    async fn close(&mut self) -> Result<(), AdapterError> {
        self.native.close().await?;
        self.ended = true;
        Ok(())
    }
    fn metadata(&self) -> &ResponseMetadata {
        self.native.metadata()
    }
    fn upstream_request_id(&self) -> Option<&str> {
        self.native.upstream_request_id()
    }
    fn upstream_status(&self) -> Option<u16> {
        self.native.upstream_status()
    }
    fn has_pending_audio(&self) -> bool {
        self.native.has_pending_audio() && !self.resolved
    }
    fn is_restarting(&self) -> bool {
        self.commit.is_some() || self.restart.is_some()
    }
}

fn id(prefix: &str) -> String {
    format!("{prefix}_{}", uuid::Uuid::new_v4().simple())
}
