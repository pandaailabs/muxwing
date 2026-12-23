//! Incremental SSE framing. Network chunks are not event boundaries.
use thiserror::Error;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SseEvent {
    pub event: Option<String>,
    pub id: Option<String>,
    pub data: String,
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum DecodeError {
    #[error("upstream SSE event exceeds configured limit")]
    TooLarge,
    #[error("upstream SSE contains invalid UTF-8")]
    InvalidUtf8,
    #[error("upstream ended in the middle of an SSE event")]
    Truncated,
}

pub trait StreamDecoder: Send + Sync {
    fn feed(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, DecodeError>;
    fn finish(&mut self) -> Result<(), DecodeError>;
}
