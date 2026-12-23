//! OpenAI-compatible transcription sessions preserve upstream events and extensions.
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, header::AUTHORIZATION};
use muxwing_core::{
    protocol::realtime::{ClientAction, ClientEvent, Patch},
    providers::{
        AdapterError, AudioUsage, ResponseMetadata,
        realtime::{
            ConnectError, RealtimeAdapter, RealtimeConnector, RealtimeContext, RealtimeLimits,
            RealtimeOutput, RealtimeSession, RealtimeSocket,
        },
    },
};
use serde_json::{Value, json};
use std::{collections::VecDeque, sync::Arc};

mod usage;
pub mod vad;
use usage::SessionUsage;

pub struct CompatibleRealtimeAdapter;

#[async_trait::async_trait]
impl RealtimeAdapter for CompatibleRealtimeAdapter {
    async fn connect(
        &self,
        context: RealtimeContext<'_>,
        transport: Arc<dyn RealtimeConnector>,
    ) -> Result<Box<dyn RealtimeSession>, ConnectError> {
        if context.continuation.is_some() {
            return Err(AdapterError::UnsupportedParameter(
                "compatible realtime sessions cannot resume native provider state",
            )
            .into());
        }
        let alias = context
            .session
            .model()
            .ok_or(AdapterError::InvalidRequest)?;
        let mut url = context.adapter.base_url.clone();
        url.path_segments_mut()
            .map_err(|_| AdapterError::InvalidRequest)?
            .pop_if_empty()
            .push("realtime");
        url.query_pairs_mut().append_pair("intent", "transcription");
        let mut headers = HeaderMap::new();
        let mut auth =
            HeaderValue::from_str(&format!("Bearer {}", context.adapter.credential.expose()))
                .map_err(|_| AdapterError::InvalidCredential)?;
        auth.set_sensitive(true);
        headers.insert(AUTHORIZATION, auth);
        let mut connection = transport.connect(&url, &headers).await?;
        let bytes = connection
            .socket
            .receive()
            .await?
            .ok_or(AdapterError::MissingTerminal)?;
        let created: Value =
            serde_json::from_slice(&bytes).map_err(|_| AdapterError::InvalidResponse)?;
        if created["type"] != "session.created" || created["session"]["type"] != "transcription" {
            return Err(AdapterError::InvalidResponse.into());
        }
        let upstream_id = created["session"]["id"]
            .as_str()
            .filter(|id| !id.is_empty() && id.len() <= 512)
            .ok_or(AdapterError::InvalidResponse)?
            .to_owned();
        let mut session = CompatibleSession {
            socket: connection.socket,
            alias: alias.into(),
            model: context.adapter.upstream_model.into(),
            session_id: context.session.id.clone(),
            expires_at: context.session.expires_at,
            request_id: connection
                .headers
                .get("x-request-id")
                .or_else(|| connection.headers.get("request-id"))
                .and_then(|v| v.to_str().ok())
                .filter(|s| s.len() <= 512)
                .map(str::to_owned),
            metadata: ResponseMetadata {
                actual_model: Some(context.adapter.upstream_model.into()),
                response_id: Some(upstream_id),
                audio: Some(AudioUsage::default()),
                ..Default::default()
            },
            limits: context.limits.clone(),
            input_bytes: 0,
            buffered_bytes: 0,
            committed_bytes: 0,
            commits: VecDeque::new(),
            clears: VecDeque::new(),
            usage: SessionUsage::new(context.limits),
        };
        let mut initial = context.initial_event.clone();
        let ClientAction::SessionUpdate {
            session: configuration,
            ..
        } = &mut initial.action
        else {
            return Err(AdapterError::InvalidEvent.into());
        };
        // The gateway already announced these defaults in session.created.
        // Sending only the client's patch would silently restore vendor defaults.
        **configuration = serde_json::from_value(
            serde_json::to_value(&context.session.config)
                .map_err(|_| AdapterError::InvalidEvent)?,
        )
        .map_err(|_| AdapterError::InvalidEvent)?;
        session
            .send(Bytes::from(
                serde_json::to_vec(&initial).map_err(|_| AdapterError::InvalidEvent)?,
            ))
            .await?;
        Ok(Box::new(session))
    }
}

struct CompatibleSession {
    socket: Box<dyn RealtimeSocket>,
    alias: String,
    model: String,
    session_id: String,
    expires_at: u64,
    request_id: Option<String>,
    metadata: ResponseMetadata,
    limits: RealtimeLimits,
    input_bytes: u64,
    buffered_bytes: usize,
    committed_bytes: u64,
    commits: VecDeque<u64>,
    clears: VecDeque<u64>,
    usage: SessionUsage,
}

#[async_trait::async_trait]
impl RealtimeSession for CompatibleSession {
    async fn send(&mut self, event: Bytes) -> Result<(), AdapterError> {
        let mut parsed = ClientEvent::parse(&event)?;
        let mut appended = 0;
        match &mut parsed.action {
            ClientAction::SessionUpdate { session, .. } => {
                if let Patch::Set(Some(audio)) = &mut session.audio
                    && let Patch::Set(Some(input)) = &mut audio.input
                    && let Patch::Set(Some(transcription)) = &mut input.transcription
                    && let Patch::Set(Some(model)) = &mut transcription.model
                {
                    if *model != self.alias {
                        return Err(AdapterError::UnsupportedParameter(
                            "changing the routed model requires a new realtime connection",
                        ));
                    }
                    *model = self.model.clone();
                }
            }
            ClientAction::Append { audio, .. } => {
                self.usage.check_audio_capacity(self.commits.len())?;
                appended = STANDARD
                    .decode(audio)
                    .map_err(|_| AdapterError::InvalidEvent)?
                    .len();
                if appended
                    > self
                        .limits
                        .max_audio_buffer_bytes
                        .saturating_sub(self.buffered_bytes)
                {
                    return Err(AdapterError::UnsupportedParameter(
                        "realtime input audio buffer exceeds configured limit",
                    ));
                }
            }
            ClientAction::Commit { .. } if self.buffered_bytes == 0 => {
                return Err(AdapterError::InvalidEvent);
            }
            ClientAction::Clear { .. } if self.clears.len() >= self.limits.max_pending_items => {
                return Err(AdapterError::InvalidEvent);
            }
            ClientAction::Commit { .. } => {
                self.usage.check_commit_capacity(self.commits.len())?;
            }
            _ => (),
        }
        let bytes = serde_json::to_vec(&parsed).map_err(|_| AdapterError::InvalidEvent)?;
        self.socket.send(Bytes::from(bytes)).await?;
        match parsed.action {
            ClientAction::Append { .. } => {
                self.input_bytes = self
                    .input_bytes
                    .checked_add(appended as u64)
                    .ok_or(AdapterError::InvalidEvent)?;
                self.buffered_bytes += appended;
                self.metadata.audio.as_mut().unwrap().input_bytes = Some(self.input_bytes);
            }
            ClientAction::Commit { .. } => {
                self.commits.push_back(self.input_bytes);
                self.buffered_bytes = 0;
            }
            ClientAction::Clear { .. } => {
                self.clears.push_back(self.input_bytes);
                self.buffered_bytes = 0;
            }
            // Clear is acknowledged by the server; a rejected clear must not
            // make uncommitted audio disappear from the attempt's status.
            _ => (),
        }
        Ok(())
    }

    async fn receive(&mut self) -> Result<Option<RealtimeOutput>, AdapterError> {
        let Some(bytes) = self.socket.receive().await? else {
            return Ok(None);
        };
        let mut event: Value =
            serde_json::from_slice(&bytes).map_err(|_| AdapterError::InvalidResponse)?;
        let kind = event["type"]
            .as_str()
            .ok_or(AdapterError::InvalidResponse)?;
        match kind {
            "session.updated" => {
                let session = event
                    .get_mut("session")
                    .filter(|v| v.is_object())
                    .ok_or(AdapterError::InvalidResponse)?;
                if session["type"] != "transcription" {
                    return Err(AdapterError::InvalidResponse);
                }
                session["id"] = json!(self.session_id);
                session["expires_at"] = json!(
                    session["expires_at"]
                        .as_u64()
                        .unwrap_or(self.expires_at)
                        .min(self.expires_at)
                );
                if let Some(model) = session.pointer_mut("/audio/input/transcription/model") {
                    let actual = model
                        .as_str()
                        .filter(|value| !value.is_empty() && value.len() <= 512)
                        .ok_or(AdapterError::InvalidResponse)?;
                    self.metadata.actual_model = Some(actual.into());
                    *model = json!(self.alias);
                }
            }
            "session.created" => return Err(AdapterError::InvalidResponse),
            "input_audio_buffer.committed" => {
                let id = item_id(&event)?;
                if self.usage.committed(id)?
                    && let Some(bytes) = self.commits.pop_front()
                {
                    // A newer clear may already have acknowledged later input.
                    self.committed_bytes = self.committed_bytes.max(bytes);
                }
                // With native VAD, no client commit marks exactly which input
                // bytes were consumed. Keep uncertain trailing audio pending.
            }
            "input_audio_buffer.cleared" => {
                let through = self
                    .clears
                    .pop_front()
                    .ok_or(AdapterError::InvalidResponse)?;
                self.committed_bytes = self.committed_bytes.max(through);
            }
            "conversation.item.input_audio_transcription.completed" => {
                let id = item_id(&event)?;
                self.usage
                    .observe(id, event.get("usage").ok_or(AdapterError::InvalidResponse)?)?;
                self.metadata.usage = self.usage.tokens();
                self.metadata.partial = self.metadata.failed;
                self.metadata.audio.as_mut().unwrap().input_duration_seconds =
                    self.usage.duration();
            }
            "conversation.item.input_audio_transcription.failed" => {
                self.usage.failed(item_id(&event)?)?;
                self.metadata.failed = true;
                self.metadata.partial = self.usage.completed() > 0;
            }
            "error" => {
                self.metadata.failed = true;
                self.metadata.partial = self.usage.completed() > 0;
            }
            _ => (),
        }
        Ok(Some(RealtimeOutput::Event(Bytes::from(
            serde_json::to_vec(&event).map_err(|_| AdapterError::InvalidResponse)?,
        ))))
    }

    async fn close(&mut self) -> Result<(), AdapterError> {
        self.socket.close().await
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
    fn upstream_request_id(&self) -> Option<&str> {
        self.request_id.as_deref()
    }
    fn has_pending_audio(&self) -> bool {
        self.input_bytes > self.committed_bytes
            || !self.commits.is_empty()
            || self.usage.pending() > 0
            || !self.clears.is_empty()
    }
}

fn item_id(event: &Value) -> Result<&str, AdapterError> {
    event["item_id"]
        .as_str()
        .filter(|id| !id.is_empty() && id.len() <= 512)
        .ok_or(AdapterError::InvalidResponse)
}
