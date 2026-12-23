use serde::Serialize;

pub mod chat;
pub mod decisions;
pub mod images;
pub mod realtime;
pub mod responses;
pub mod retry_after;
pub mod speech;
pub mod sse;
pub mod transcription;
pub mod uploads;
pub mod videos;

pub const RESPONSE_FORMAT: &str = "response_format";

#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub error: ApiError,
}

#[derive(Debug, Serialize)]
pub struct ApiError {
    pub message: String,
    #[serde(rename = "type")]
    pub kind: &'static str,
    pub param: Option<String>,
    pub code: &'static str,
}

impl ErrorResponse {
    pub fn new(message: impl Into<String>, kind: &'static str, code: &'static str) -> Self {
        Self {
            error: ApiError {
                message: message.into(),
                kind,
                param: None,
                code,
            },
        }
    }
}
