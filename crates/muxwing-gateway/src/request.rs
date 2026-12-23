use crate::execution::ExecutionError;
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use muxwing_config::Snapshot;
use muxwing_core::providers::OpenAiRequest;
use pingora::prelude::Session;
use std::time::Duration;
use tokio::time::timeout;

pub(crate) mod image_processing;
pub(crate) mod image_references;
pub mod multipart;
pub(crate) mod routing;
pub(crate) mod usage;
pub mod videos;

/// Per-route decoding keeps HTTP input formats separate from inference execution.
#[async_trait]
pub trait RequestReader: Send + Sync {
    async fn read(
        &self,
        session: &mut Session,
        snapshot: &Snapshot,
        memory: &crate::buffering::Reservation,
    ) -> Result<OpenAiRequest, ExecutionError>;
}

pub struct JsonRequestReader;

#[async_trait]
impl RequestReader for JsonRequestReader {
    async fn read(
        &self,
        session: &mut Session,
        snapshot: &Snapshot,
        memory: &crate::buffering::Reservation,
    ) -> Result<OpenAiRequest, ExecutionError> {
        read_json_request(session, snapshot, memory).await
    }
}

pub async fn read_json_request(
    session: &mut Session,
    snapshot: &Snapshot,
    memory: &crate::buffering::Reservation,
) -> Result<OpenAiRequest, ExecutionError> {
    let content_type = session
        .req_header()
        .headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !content_type
        .split(';')
        .next()
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("application/json"))
    {
        return Err(ExecutionError::new(
            415,
            "unsupported_media_type",
            "Expected application/json",
        ));
    }
    let body = read_body(session, snapshot, memory).await?;
    serde_json::from_slice(&body).map_err(|_| {
        ExecutionError::new(400, "invalid_json", "Invalid JSON request or missing model")
    })
}

pub async fn read_body(
    session: &mut Session,
    snapshot: &Snapshot,
    memory: &crate::buffering::Reservation,
) -> Result<Bytes, ExecutionError> {
    let limit = snapshot.config.limits.max_body_bytes;
    let collect = async {
        let mut body = BytesMut::new();
        while let Some(chunk) = session
            .read_request_body()
            .await
            .map_err(|_| ExecutionError::new(400, "invalid_body", "Cannot read request body"))?
        {
            if chunk.len() > limit.saturating_sub(body.len()) {
                return Err(ExecutionError::new(
                    413,
                    "body_too_large",
                    "Request body exceeds configured limit",
                ));
            }
            memory.payload(body.len() + chunk.len())?;
            body.extend_from_slice(&chunk);
        }
        Ok(body.freeze())
    };
    timeout(
        Duration::from_millis(snapshot.config.limits.request_body_timeout_ms),
        collect,
    )
    .await
    .map_err(|_| ExecutionError::new(408, "body_timeout", "Request body timed out"))?
}
