//! Selected GA transcription events from the pinned OpenAI OpenAPI contract.
//! Transport, account selection and native provider state remain outside these DTOs.
use crate::providers::AdapterError;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

mod session;
pub use session::*;

pub type Extensions = BTreeMap<String, Value>;

#[derive(Clone, Deserialize, Serialize)]
pub struct ClientEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
    #[serde(flatten)]
    pub action: ClientAction,
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(tag = "type")]
pub enum ClientAction {
    #[serde(rename = "session.update")]
    SessionUpdate {
        session: Box<SessionUpdate>,
        #[serde(flatten)]
        extensions: Extensions,
    },
    #[serde(rename = "input_audio_buffer.append")]
    Append {
        audio: String,
        #[serde(flatten)]
        extensions: Extensions,
    },
    #[serde(rename = "input_audio_buffer.commit")]
    Commit {
        #[serde(flatten)]
        extensions: Extensions,
    },
    #[serde(rename = "input_audio_buffer.clear")]
    Clear {
        #[serde(flatten)]
        extensions: Extensions,
    },
}

impl ClientEvent {
    pub fn parse(bytes: &[u8]) -> Result<Self, AdapterError> {
        let value: Self = serde_json::from_slice(bytes).map_err(|_| AdapterError::InvalidEvent)?;
        if value
            .event_id
            .as_ref()
            .is_some_and(|id| id.chars().count() > 512)
        {
            return Err(AdapterError::InvalidEvent);
        }
        let extensions = match &value.action {
            ClientAction::SessionUpdate {
                session,
                extensions,
            } => {
                reject_routing(&session.extensions)?;
                extensions
            }
            ClientAction::Append { extensions, .. }
            | ClientAction::Commit { extensions }
            | ClientAction::Clear { extensions } => extensions,
        };
        reject_routing(extensions)?;
        Ok(value)
    }
}

fn reject_routing(extensions: &Extensions) -> Result<(), AdapterError> {
    if extensions
        .get("muxwing")
        .is_some_and(|value| value.get("routing").is_some())
    {
        return Err(AdapterError::UnsupportedParameter(
            "muxwing.routing is not supported on Realtime sessions",
        ));
    }
    Ok(())
}

#[derive(Serialize)]
pub struct ServerEvent {
    pub event_id: String,
    #[serde(flatten)]
    pub event: ServerEventKind,
}

#[derive(Serialize)]
#[serde(tag = "type")]
pub enum ServerEventKind {
    #[serde(rename = "session.created")]
    SessionCreated { session: Box<TranscriptionSession> },
    #[serde(rename = "session.updated")]
    SessionUpdated { session: Box<TranscriptionSession> },
    #[serde(rename = "input_audio_buffer.committed")]
    Committed {
        item_id: String,
        previous_item_id: Option<String>,
    },
    #[serde(rename = "input_audio_buffer.cleared")]
    Cleared,
    #[serde(rename = "input_audio_buffer.speech_started")]
    SpeechStarted {
        /// Session audio offset including the configured prefix padding.
        audio_start_ms: u64,
        item_id: String,
    },
    #[serde(rename = "input_audio_buffer.speech_stopped")]
    SpeechStopped {
        /// Session audio offset including the configured silence duration.
        audio_end_ms: u64,
        item_id: String,
    },
    #[serde(rename = "conversation.item.input_audio_transcription.delta")]
    Delta {
        item_id: String,
        content_index: u32,
        delta: String,
    },
    #[serde(rename = "conversation.item.input_audio_transcription.completed")]
    Completed {
        item_id: String,
        content_index: u32,
        transcript: String,
        usage: super::transcription::output::TranscriptionUsage,
    },
    #[serde(rename = "conversation.item.input_audio_transcription.failed")]
    Failed {
        item_id: String,
        content_index: u32,
        error: RealtimeError,
    },
    #[serde(rename = "error")]
    Error { error: RealtimeError },
}

#[derive(Serialize)]
pub struct RealtimeError {
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub code: &'static str,
    pub message: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub param: Option<&'static str>,
    /// Refers to the client's event, independently of the enclosing server event ID.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_id: Option<String>,
}
