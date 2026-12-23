/// A semantic rejection the caller can act on without provider-specific parsing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UpstreamRejection {
    ContextLengthExceeded,
    /// HTTP 401 or an explicit authentication rejection; no error-body dialect is required.
    AuthenticationFailed,
    /// Generic request-error label. HTTP semantics and runtime rules decide its
    /// outcome; this label alone cannot turn a server failure into a caller error.
    InvalidRequest,
    /// A positive request/guardrail rejection hint. It may restrict HTTP fallback,
    /// but absence of a hint must not suppress ordinary availability failover.
    RequestRejected,
}

impl UpstreamRejection {
    pub const fn code(self) -> &'static str {
        match self {
            Self::ContextLengthExceeded => "context_length_exceeded",
            Self::AuthenticationFailed => "upstream_authentication_failed",
            Self::RequestRejected | Self::InvalidRequest => "upstream_request_rejected",
        }
    }
}

/// Transport-neutral HTTP classification. Optional machine-readable hints take
/// precedence; provider prose is never inspected to decide availability.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum HttpFailureKind {
    Request,
    Authentication,
    Availability,
    Unknown,
}

#[derive(Clone, Debug, Default)]
pub struct UpstreamErrorFacts {
    pub code: Option<String>,
    pub kind: Option<String>,
    pub status: Option<String>,
}

impl UpstreamErrorFacts {
    /// A bounded complete error document; messages and details never drive rules.
    pub fn from_json(body: &[u8]) -> Self {
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(body) else {
            return Self::default();
        };
        let error = value
            .get("error")
            .filter(|v| v.is_object())
            .unwrap_or(&value);
        let field = |value: Option<&serde_json::Value>| {
            value.and_then(|v| match v {
                serde_json::Value::String(s) if s.len() <= 256 => Some(s.clone()),
                serde_json::Value::Number(n) => Some(n.to_string()),
                _ => None,
            })
        };
        Self {
            code: field(error.get("code")),
            kind: field(
                error
                    .get("type")
                    .or_else(|| error.pointer("/metadata/error_type"))
                    .or_else(|| value.get("error_type")),
            ),
            status: field(error.get("status")),
        }
    }
}

impl HttpFailureKind {
    pub fn classify(status: u16, rejection: Option<UpstreamRejection>) -> Self {
        match rejection {
            Some(UpstreamRejection::ContextLengthExceeded | UpstreamRejection::RequestRejected) => {
                Self::Request
            }
            Some(UpstreamRejection::AuthenticationFailed) => Self::Authentication,
            None | Some(UpstreamRejection::InvalidRequest) => match status {
                400 | 406 | 413 | 414 | 415 | 422 | 451 => Self::Request,
                401 => Self::Authentication,
                402 | 408 | 429 | 500..=599 => Self::Availability,
                _ => Self::Unknown,
            },
        }
    }
}

/// Decode a complete, size-bounded provider error body into public semantics.
/// Unknown or malformed responses remain ordinary HTTP failures.
pub trait ErrorDecoder: Send + Sync {
    fn decode(&self, body: &[u8]) -> Option<UpstreamRejection>;
}
