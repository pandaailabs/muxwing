//! Native recognition segments are independent of public OpenAI transcription items.
use super::{ConnectError, RealtimeConnector, RealtimeLimits};
use crate::{
    protocol::realtime::TranscriptionSession,
    providers::{AdapterContext, AdapterError, ResponseMetadata},
};
use bytes::Bytes;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SegmentId(pub u64);

pub struct NativeContext<'a> {
    pub adapter: AdapterContext<'a>,
    /// Contains vendor settings; locally implemented VAD is removed by the caller.
    pub session: &'a TranscriptionSession,
    pub limits: &'a RealtimeLimits,
}

#[derive(Clone, Copy)]
pub struct NativeLimits {
    /// Bound each segment before submitting any audio beyond the vendor limit.
    pub max_segment_bytes: usize,
    /// Lifetime of the native connection, including time without speech.
    pub max_connection_duration: Option<Duration>,
    pub reconnect_after_segment: bool,
}

pub enum NativeOutput {
    /// Replaces a hypothesis; it must never enter the append-only transcript.
    Hypothesis { segment: SegmentId, text: String },
    /// Only settled append-only text; revisable vendor hypotheses stay native.
    Delta { segment: SegmentId, text: String },
    /// A final vendor result after the explicit segment end was accepted.
    Completed {
        segment: SegmentId,
        transcript: String,
        input_bytes: u64,
    },
    Failed {
        status: u16,
        code: &'static str,
        message: &'static str,
    },
}

/// A lazy SDK connection is pending until it observes a native response or
/// accepts its first original audio bytes. Readers can check progress while
/// an append or receive future exclusively owns the native session.
#[derive(Default)]
pub struct NativeInitialization {
    established: AtomicBool,
}

impl NativeInitialization {
    pub fn is_pending(&self) -> bool {
        !self.established.load(Ordering::Acquire)
    }

    pub fn establish(&self) {
        self.established.store(true, Ordering::Release);
    }
}

#[async_trait::async_trait]
pub trait NativeTranscriptionAdapter: Send + Sync {
    /// Validate recognition settings without opening or changing a connection.
    /// Locally implemented VAD is removed just as it is for `connect_native`.
    fn validate_native(
        &self,
        session: &TranscriptionSession,
        _limits: &RealtimeLimits,
        _account_options: &serde_json::Map<String, serde_json::Value>,
        _upstream_model: &str,
    ) -> Result<(), AdapterError> {
        session.config.audio.input.format.validate()
    }

    async fn connect_native(
        &self,
        context: NativeContext<'_>,
        transport: Arc<dyn RealtimeConnector>,
    ) -> Result<Box<dyn NativeTranscriptionSession>, ConnectError>;
}

#[async_trait::async_trait]
pub trait NativeTranscriptionSession: Send {
    fn limits(&self) -> NativeLimits;
    /// Only publish a pending marker with explicit proof that no PCM was
    /// accepted and no native response was observed. None preserves sessions
    /// whose connection is already established or whose progress is unknown.
    fn initialization(&self) -> Option<Arc<NativeInitialization>> {
        None
    }
    /// A terminal initial connection error certified by the provider: no original
    /// audio was accepted by its sender, and no native response was observed.
    /// Unknown or cancelled writes cannot produce this certificate. The gateway
    /// still applies its existing retry policy and account affinity.
    fn take_initial_connect_error(&mut self) -> Option<ConnectError> {
        None
    }
    /// Encode an optional provider extension for a revisable hypothesis.
    /// The caller binds the public item and applies its text budget first.
    fn hypothesis_event(&self, _item_id: &str, _text: &str) -> Result<Option<Bytes>, AdapterError> {
        Ok(None)
    }
    /// The source bytes retain the encoding and sample rate selected for this session.
    async fn append(&mut self, segment: SegmentId, audio: Bytes) -> Result<(), AdapterError>;
    /// End one native segment without ending its public speech item.
    async fn end_segment(&mut self, segment: SegmentId) -> Result<(), AdapterError>;
    /// Cancel-safe; successful native EOF alone cannot finalize an unended segment.
    async fn receive(&mut self) -> Result<Option<NativeOutput>, AdapterError>;
    async fn close(&mut self) -> Result<(), AdapterError>;
    fn metadata(&self) -> &ResponseMetadata;
    fn upstream_request_id(&self) -> Option<&str>;
    fn upstream_status(&self) -> Option<u16>;
    fn has_pending_audio(&self) -> bool;
}
