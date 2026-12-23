use super::{AttemptFailure, transport::wait_connected};
use crate::context::RequestContext;
use bytes::BytesMut;
use http::HeaderMap;
use muxwing_core::domain::DeploymentId;
use muxwing_core::providers::{ErrorDecoder, UpstreamRejection};
use muxwing_core::usage::UsageRecord;
use pingora::{prelude::Session, protocols::http::client::HttpSession};
use serde_json::Value;
use std::time::Duration;

/// Bounded logging fields only. Never used for retries, health or client responses.
#[derive(Debug, Default)]
pub(crate) struct UpstreamDiagnostic {
    pub(super) pending: Option<super::attempt_log::AttemptLog>,
    pub attempt_id: String,
    pub provider: String,
    pub account: String,
    pub deployment: String,
    pub upstream_model: String,
    pub upstream_status: Option<u16>,
    pub code: Option<String>,
    pub message: Option<String>,
    pub state: Option<&'static str>,
}

impl UpstreamDiagnostic {
    pub(crate) fn attempt_id(&self) -> Option<&str> {
        (!self.attempt_id.is_empty()).then_some(&self.attempt_id)
    }
    pub(super) fn attempt(record: &UsageRecord, id: &DeploymentId) -> Self {
        Self {
            attempt_id: record.attempt_id.clone(),
            provider: record.provider.clone(),
            account: record.account.clone(),
            deployment: id.to_string(),
            upstream_model: record.requested_model.clone(),
            upstream_status: record.upstream_status,
            ..Self::default()
        }
    }
}

pub(super) struct ErrorBody {
    bytes: BytesMut,
    state: &'static str,
}

impl ErrorBody {
    pub(super) fn complete_bytes(&self) -> Option<&[u8]> {
        (self.state == "complete").then_some(self.bytes.as_ref())
    }
    fn unavailable(state: &'static str) -> Self {
        Self {
            bytes: BytesMut::new(),
            state,
        }
    }

    pub(super) fn rejection(
        &self,
        decoder: Option<&dyn ErrorDecoder>,
    ) -> Option<UpstreamRejection> {
        (self.state == "complete")
            .then(|| decoder.and_then(|decoder| decoder.decode(&self.bytes)))
            .flatten()
    }

    pub(super) fn diagnostic(
        &self,
        ctx: &RequestContext,
        record: &UsageRecord,
        id: &DeploymentId,
        headers: &HeaderMap,
    ) -> Box<UpstreamDiagnostic> {
        let value = serde_json::from_slice::<Value>(&self.bytes).ok();
        let error = value.as_ref().map(|value| {
            value
                .get("error")
                .filter(|error| !error.is_null())
                .or_else(|| value.get("detail"))
                .or_else(|| value.get("err"))
                .unwrap_or(value)
        });
        let field = |name, limit| {
            error.and_then(|error| error.get(name)).and_then(|value| {
                let text = match value {
                    Value::String(text) => text.clone(),
                    Value::Number(n) => n.to_string(),
                    _ => return None,
                };
                Some(redact(&text, headers, limit))
            })
        };
        // ElevenLabs uses detail.status/message; FastAPI may use a string detail.
        let status = field("status", 256);
        let code = field("code", 256).or_else(|| status.clone()).or_else(|| {
            value.as_ref()?.get("error_description")?;
            Some(redact(error?.as_str()?, headers, 256))
        });
        let message = diagnostic_message(value.as_ref(), error, &self.bytes, self.state, headers);
        let state = if self.state == "complete" && value.is_none() {
            "non_json"
        } else {
            self.state
        };
        tracing::debug!(
            request_id = %ctx.request_id,
            attempt_id = %record.attempt_id, provider = %record.provider, account = %record.account,
            model = %record.model_alias, upstream_model = %record.requested_model,
            upstream_status = record.upstream_status,
            error_body_state = state, "upstream HTTP request rejected");
        Box::new(UpstreamDiagnostic {
            code,
            message,
            state: Some(state),
            ..UpstreamDiagnostic::attempt(record, id)
        })
    }
}

pub(super) fn diagnostic_message(
    value: Option<&Value>,
    error: Option<&Value>,
    bytes: &[u8],
    state: &str,
    headers: &HeaderMap,
) -> Option<String> {
    // OAuth returns a string error + error_description. Some gateways
    // return a bare text response instead of a JSON error envelope.
    [error, value]
        .into_iter()
        .flatten()
        .find_map(|obj| {
            [
                "message",
                "error_description",
                "msg",
                "reason",
                "description",
                "error_msg",
            ]
            .iter()
            .find_map(|key| obj.get(key)?.as_str().filter(|s| !s.trim().is_empty()))
        })
        .or_else(|| error.and_then(Value::as_str))
        .or_else(|| {
            if value.is_some() || state != "complete" {
                return None;
            }
            let text = std::str::from_utf8(bytes).ok()?.trim();
            (!text.is_empty() && !text.starts_with(['{', '['])).then_some(text)
        })
        .map(|text| redact(text, headers, 2048))
}

// Validation errors can echo the complete input. Keep diagnostic fields only.
pub(super) fn redact(text: &str, headers: &HeaderMap, limit: usize) -> String {
    let mut text = text.to_owned();
    for (name, value) in headers {
        if (value.is_sensitive()
            || matches!(
                name.as_str(),
                "authorization" | "api-key" | "x-api-key" | "xi-api-key"
            ))
            && let Ok(secret) = value.to_str()
        {
            let secret = secret.strip_prefix("Bearer ").unwrap_or(secret);
            if !secret.is_empty() {
                text = text.replace(secret, "[redacted]");
            }
        }
    }
    text.split_whitespace()
        .map(|word| {
            if word.contains("://") {
                word.split('?').next().unwrap_or(word)
            } else {
                word
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(limit)
        .collect()
}

/// Inspection shares the attempt's idle/total deadlines and downstream lifetime.
/// A truncated or oversized error cannot replace the known HTTP failure or cause
/// an otherwise non-retryable rejection to be replayed.
pub(super) async fn read_rejection(
    session: Option<&mut Session>,
    upstream: &mut HttpSession,
    limit: usize,
    first_response_deadline: Option<tokio::time::Instant>,
) -> Result<ErrorBody, AttemptFailure> {
    let limit = limit.min(16 * 1024);
    if upstream
        .response_header()
        .and_then(|head| head.headers.get("content-length"))
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|length| length > limit as u64)
    {
        return Ok(ErrorBody::unavailable("too_large"));
    }
    let read = wait_connected(session, async {
        let mut body = BytesMut::new();
        loop {
            match upstream.read_response_body().await {
                Ok(Some(chunk)) => {
                    if chunk.len() > limit.saturating_sub(body.len()) {
                        return Ok(ErrorBody::unavailable("too_large"));
                    }
                    body.extend_from_slice(&chunk);
                }
                Ok(None) => {
                    return Ok(ErrorBody {
                        bytes: body,
                        state: "complete",
                    });
                }
                Err(_) => return Ok(ErrorBody::unavailable("read_failed")),
            }
        }
    });
    // Diagnostics must not turn a known rejection into a long-running request.
    let budget = first_response_deadline.map_or(Duration::from_millis(500), |deadline| {
        deadline
            .saturating_duration_since(tokio::time::Instant::now())
            .min(Duration::from_millis(500))
    });
    tokio::time::timeout(budget, read)
        .await
        .unwrap_or_else(|_| Ok(ErrorBody::unavailable("read_timeout")))
}
