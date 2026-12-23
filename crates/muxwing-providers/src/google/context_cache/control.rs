use super::{MAX_RESPONSE_BYTES, Manager};
use muxwing_core::credentials::Secret;
use serde_json::Value;

#[derive(Default)]
pub(super) struct Progress {
    pub operation: &'static str,
    pub stage: &'static str,
    pub status: Option<u16>,
}

#[derive(Debug)]
pub(super) struct Failure {
    pub kind: &'static str,
    pub message: String,
    pub provider_status: Option<String>,
    pub provider_code: Option<String>,
}

impl Failure {
    pub fn new(kind: &'static str, message: &str) -> Self {
        Self {
            kind,
            message: diagnostic(message, &[]),
            provider_status: None,
            provider_code: None,
        }
    }

    fn transport(error: &reqwest::Error, secrets: &[&str]) -> Self {
        let kind = if error.is_timeout() {
            "timeout"
        } else if error.is_connect() {
            "connect_error"
        } else {
            "transport_error"
        };
        Self::new(kind, &diagnostic(&error.to_string(), secrets))
    }

    fn rejection(body: &Value, secrets: &[&str]) -> Self {
        let error = body.get("error").unwrap_or(body);
        let detail = error.get("detail").unwrap_or(error);
        Self {
            kind: "upstream_rejected",
            message: diagnostic(
                error
                    .get("message")
                    .or_else(|| detail.get("message"))
                    .and_then(Value::as_str)
                    .unwrap_or("upstream rejected cache control request without a message"),
                secrets,
            ),
            provider_status: error
                .get("status")
                .or_else(|| detail.get("status"))
                .and_then(Value::as_str)
                .map(|v| diagnostic(v, secrets)),
            provider_code: error
                .get("code")
                .filter(|v| v.is_string() || v.is_number())
                .map(|v| {
                    diagnostic(
                        v.as_str()
                            .map_or_else(|| v.to_string(), str::to_owned)
                            .as_str(),
                        secrets,
                    )
                }),
        }
    }
}

// Keep diagnostics, not the request body, credentials, or signed URL queries.
fn diagnostic(message: &str, secrets: &[&str]) -> String {
    let mut message = message.to_owned();
    for &secret in secrets {
        if !secret.is_empty() {
            message = message.replace(secret, "[redacted]");
        }
    }
    message
        .split_whitespace()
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
        .take(2048)
        .collect()
}

pub(super) async fn request(
    manager: &Manager,
    method: reqwest::Method,
    url: url::Url,
    token: &Secret,
    headers: Option<&http::HeaderMap>,
    payload: &Value,
    progress: &mut Progress,
) -> Result<Value, Failure> {
    let mut secrets = vec![token.expose()];
    progress.stage = "response_headers";
    progress.status = None;
    let mut request = manager
        .client
        .request(method, url)
        .bearer_auth(token.expose())
        .json(payload);
    if let Some(headers) = headers {
        secrets.extend(headers.values().filter_map(|v| v.to_str().ok()));
        request = request.headers(headers.clone());
    }
    let mut response = request
        .send()
        .await
        .map_err(|e| Failure::transport(&e, &secrets))?;
    let status = response.status();
    progress.status = Some(status.as_u16());
    progress.stage = "response_body";
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| Failure::transport(&e, &secrets))?
    {
        if chunk.len() > MAX_RESPONSE_BYTES.saturating_sub(bytes.len()) {
            return Err(Failure::new(
                "response_too_large",
                "cache control response exceeds 64 KiB",
            ));
        }
        bytes.extend_from_slice(&chunk);
    }
    progress.stage = "response_parse";
    let body: Value = serde_json::from_slice(&bytes).map_err(|_| {
        Failure::new(
            "invalid_response",
            "cache control response is not valid JSON",
        )
    })?;
    if !status.is_success() {
        return Err(Failure::rejection(&body, &secrets));
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn error_diagnostics_keep_google_details_and_redact_secrets() {
        let failure = Failure::rejection(
            &json!({"error":{
                "code":400,"status":"INVALID_ARGUMENT",
                "message":"The cached content is of 1331 tokens. The minimum token count to start explicit caching is 4096."
            }}),
            &["secret"],
        );
        assert_eq!(failure.provider_code.as_deref(), Some("400"));
        assert_eq!(failure.provider_status.as_deref(), Some("INVALID_ARGUMENT"));
        assert!(failure.message.contains("1331 tokens"));
        assert!(failure.message.contains("4096"));
        assert_eq!(
            diagnostic(
                "secret access-id access-key https://example.test/path?token=secret\nfailed",
                &["secret", "access-id", "access-key"]
            ),
            "[redacted] [redacted] [redacted] https://example.test/path failed"
        );
        assert_eq!(diagnostic(&"字".repeat(4096), &[]).chars().count(), 2048);
    }
}
