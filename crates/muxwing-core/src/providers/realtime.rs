//! Bidirectional inference is separate from one-request HTTP response decoding.
use super::{AdapterContext, AdapterError, ResponseMetadata, UpstreamErrorFacts};
use crate::protocol::realtime::{ClientEvent, TranscriptionSession};
use bytes::Bytes;
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use url::Url;

pub mod native;
pub mod vad;
pub use vad::{VadEngineKind, VadFactory, VadFormat, VadSession};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RealtimeLimits {
    pub max_inflight: usize,
    /// Total session lifetime, including initial configuration and connection retries.
    pub max_session_ms: u64,
    /// Time to receive the initial model selection after the HTTP upgrade.
    pub initialization_timeout_ms: u64,
    pub max_pending_items: usize,
    /// Session transcript budget, including pending and failed items.
    pub max_session_items: usize,
    /// Includes setup, failed handshakes, native segment rotation and reconfiguration.
    pub max_session_connections: u32,
    pub max_audio_buffer_bytes: usize,
    pub max_transcript_bytes: usize,
}

impl Default for RealtimeLimits {
    fn default() -> Self {
        Self {
            max_inflight: 32,
            max_session_ms: 30 * 60 * 1000,
            initialization_timeout_ms: 15_000,
            max_pending_items: 128,
            max_session_items: 4096,
            max_session_connections: 32,
            max_audio_buffer_bytes: 16 * 1024 * 1024,
            max_transcript_bytes: 1024 * 1024,
        }
    }
}

impl RealtimeLimits {
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.max_inflight > 0
                && (1..=86_400_000).contains(&self.max_session_ms)
                && self.initialization_timeout_ms > 0
                && self.initialization_timeout_ms <= self.max_session_ms
                && self.max_pending_items > 0
                && self.max_pending_items <= self.max_session_items
                && self.max_session_items <= 65_536
                && (1..=65_536).contains(&self.max_session_connections)
                && self.max_audio_buffer_bytes > 0
                && self.max_transcript_bytes > 0,
            "invalid realtime session limits"
        );
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("realtime upstream transport failed")]
    Transport,
    #[error("realtime upstream rejected the handshake")]
    Rejected {
        status: u16,
        retry_after: Option<Duration>,
        facts: UpstreamErrorFacts,
        /// Diagnostic only. Never participates in classification or replay.
        message: Option<String>,
    },
    #[error(transparent)]
    Adapter(#[from] AdapterError),
}

/// Pingora supplies WebSocket transport; providers own their native session protocol.
#[async_trait::async_trait]
pub trait RealtimeConnector: Send + Sync {
    async fn connect(
        &self,
        url: &Url,
        headers: &HeaderMap,
    ) -> Result<ConnectedSocket, ConnectError>;
}

pub struct ConnectedSocket {
    pub socket: Box<dyn RealtimeSocket>,
    pub headers: HeaderMap,
}

#[async_trait::async_trait]
pub trait RealtimeSocket: Send {
    /// Cancellation must leave an unread message available for the next receive.
    async fn receive(&mut self) -> Result<Option<Bytes>, AdapterError>;
    /// A cancelled write invalidates the connection; callers must drop it.
    async fn send(&mut self, message: Bytes) -> Result<(), AdapterError>;
    async fn close(&mut self) -> Result<(), AdapterError>;
}

pub struct RealtimeContext<'a> {
    pub adapter: AdapterContext<'a>,
    pub session: &'a TranscriptionSession,
    pub initial_event: &'a ClientEvent,
    pub limits: &'a RealtimeLimits,
    pub continuation: Option<&'a RealtimeContinuation>,
}

/// Only client-requested transitions can start a new native connection after audio.
/// A broken connection never synthesizes a restart or replays accepted audio.
pub struct RealtimeRestart {
    pub session: Box<TranscriptionSession>,
    pub trigger: ClientEvent,
    pub continuation: RealtimeContinuation,
}

pub struct RealtimeContinuation {
    pub acknowledgement: RealtimeAcknowledgement,
    pub previous_item_id: Option<String>,
    /// Transcript budget persists across connection changes.
    pub submitted_items: usize,
}

#[derive(Clone, Copy)]
pub enum RealtimeAcknowledgement {
    SessionUpdated,
    AudioCleared,
    /// The prior RPC delivered the commit acknowledgement and final transcript.
    /// Open a replacement only when the caller supplies another event.
    InputCommitted,
}

impl RealtimeAcknowledgement {
    pub fn reason(self) -> &'static str {
        match self {
            Self::SessionUpdated => "realtime_session_updated",
            Self::AudioCleared => "realtime_audio_cleared",
            Self::InputCommitted => "realtime_audio_committed",
        }
    }
}

pub enum RealtimeOutput {
    Event(Bytes),
    /// All events for committed items have been delivered; the old socket can close.
    Restart(Box<RealtimeRestart>),
}

#[async_trait::async_trait]
pub trait RealtimeAdapter: Send + Sync {
    fn native_transcription(&self) -> Option<&dyn native::NativeTranscriptionAdapter> {
        None
    }
    /// No audio has been submitted during connection setup. The caller owns all
    /// deadlines, account selection, retries, permits and the attempt ledger.
    async fn connect(
        &self,
        context: RealtimeContext<'_>,
        transport: Arc<dyn RealtimeConnector>,
    ) -> Result<Box<dyn RealtimeSession>, ConnectError>;
}

#[async_trait::async_trait]
pub trait RealtimeSession: Send {
    async fn send(&mut self, event: Bytes) -> Result<(), AdapterError>;
    /// Cancel-safe. Unknown compatible server fields/events retain their JSON values.
    async fn receive(&mut self) -> Result<Option<RealtimeOutput>, AdapterError>;
    async fn close(&mut self) -> Result<(), AdapterError>;
    /// Session totals, not the most recent turn's incremental counters.
    fn metadata(&self) -> &ResponseMetadata;
    fn upstream_request_id(&self) -> Option<&str>;
    /// HTTP status of an observed upstream handshake. Native streaming SDKs may
    /// not expose one until the first response; absence is not a WebSocket 101.
    fn upstream_status(&self) -> Option<u16> {
        Some(101)
    }
    fn has_pending_audio(&self) -> bool;
    /// New client input must wait while the adapter drains previously committed items.
    fn is_restarting(&self) -> bool {
        false
    }
}
