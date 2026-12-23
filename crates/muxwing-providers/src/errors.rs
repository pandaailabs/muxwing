use http::{
    HeaderMap,
    header::{CONTENT_ENCODING, CONTENT_TYPE},
};
use muxwing_core::providers::{ErrorDecoder, UpstreamRejection};
use serde::Deserialize;

struct OpenAiErrorDecoder;
struct RouterRejectionDecoder;
struct DashscopeErrorDecoder;

enum AuthenticationDecoder {
    Compatible,
    OpenRouter,
    #[cfg(any(test, feature = "google"))]
    Google,
    Dashscope,
}

pub(crate) fn openai_error_decoder(
    status: u16,
    headers: &HeaderMap,
) -> Option<&'static dyn ErrorDecoder> {
    if !inspectable(headers) {
        return None;
    }
    match status {
        401 => Some(&AuthenticationDecoder::Compatible),
        400..=599 => Some(&OpenAiErrorDecoder),
        _ => None,
    }
}

pub(crate) fn openrouter_error_decoder(
    status: u16,
    headers: &HeaderMap,
) -> Option<&'static dyn ErrorDecoder> {
    if status == 401 && inspectable(headers) {
        Some(&AuthenticationDecoder::OpenRouter)
    } else if (400..600).contains(&status) && inspectable(headers) {
        Some(&RouterRejectionDecoder)
    } else {
        openai_error_decoder(status, headers)
    }
}

#[cfg(any(test, feature = "google"))]
pub(crate) fn google_error_decoder(
    status: u16,
    headers: &HeaderMap,
) -> Option<&'static dyn ErrorDecoder> {
    if status == 401 && inspectable(headers) {
        Some(&AuthenticationDecoder::Google)
    } else {
        openai_error_decoder(status, headers)
    }
}

pub(crate) fn dashscope_error_decoder(
    status: u16,
    headers: &HeaderMap,
) -> Option<&'static dyn ErrorDecoder> {
    if status == 401 && inspectable(headers) {
        Some(&AuthenticationDecoder::Dashscope)
    } else if (400..600).contains(&status) && inspectable(headers) {
        Some(&DashscopeErrorDecoder)
    } else {
        openai_error_decoder(status, headers)
    }
}

fn inspectable(headers: &HeaderMap) -> bool {
    let json = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/json"));
    let identity = headers
        .get(CONTENT_ENCODING)
        .is_none_or(|value| value.as_bytes().eq_ignore_ascii_case(b"identity"));
    json && identity
}

#[derive(Deserialize)]
struct Envelope {
    error: ErrorCode,
}

#[derive(Deserialize)]
struct ErrorCode {
    code: Option<String>,
}

impl ErrorDecoder for OpenAiErrorDecoder {
    fn decode(&self, body: &[u8]) -> Option<UpstreamRejection> {
        let envelope: serde_json::Value = serde_json::from_slice(body).ok()?;
        let error = envelope.get("error")?;
        let code = error.get("code").and_then(serde_json::Value::as_str);
        let kind = error.get("type").and_then(serde_json::Value::as_str);
        if [code, kind].into_iter().flatten().any(is_content_rejection) {
            return Some(UpstreamRejection::RequestRejected);
        }
        if dashscope_content_rejected(error) {
            return Some(UpstreamRejection::RequestRejected);
        }
        match code {
            Some("context_length_exceeded") => Some(UpstreamRejection::ContextLengthExceeded),
            Some("invalid_api_key") => Some(UpstreamRejection::AuthenticationFailed),
            _ if kind == Some("invalid_request_error") => Some(UpstreamRejection::InvalidRequest),
            _ => None,
        }
    }
}

// DashScope reuses its inspection error code for internal/malformed-request
// errors too. Require both the exact code and its explicit policy message;
// neither a generic message nor the code alone is sufficient evidence.
fn dashscope_content_rejected(error: &serde_json::Value) -> bool {
    matches!(
        error.get("code").and_then(serde_json::Value::as_str),
        Some("DataInspectionFailed" | "data_inspection_failed")
    ) && error
        .get("message")
        .and_then(serde_json::Value::as_str)
        .is_some_and(|message| {
            [
                "Input data may contain inappropriate content.",
                "Output data may contain inappropriate content.",
            ]
            .iter()
            .any(|prefix| message.starts_with(prefix))
        })
}

impl ErrorDecoder for DashscopeErrorDecoder {
    fn decode(&self, body: &[u8]) -> Option<UpstreamRejection> {
        OpenAiErrorDecoder.decode(body).or_else(|| {
            let native: serde_json::Value = serde_json::from_slice(body).ok()?;
            dashscope_content_rejected(&native).then_some(UpstreamRejection::RequestRejected)
        })
    }
}

fn is_content_rejection(code: &str) -> bool {
    matches!(
        code,
        "refusal"
            | "content_policy_violation"
            | "content_filter"
            | "InputImageSensitiveContentDetected"
            | "InputImageSensitiveContentDetected.PrivacyInformation"
            | "OutputImageSensitiveContentDetected"
            | "OutputImageSensitiveContentDetected.PolicyViolation"
    )
}

impl ErrorDecoder for RouterRejectionDecoder {
    fn decode(&self, body: &[u8]) -> Option<UpstreamRejection> {
        let envelope: serde_json::Value = serde_json::from_slice(body).ok()?;
        if ["/error_type", "/error/metadata/error_type"]
            .into_iter()
            .filter_map(|path| envelope.pointer(path).and_then(serde_json::Value::as_str))
            .any(is_content_rejection)
        {
            return Some(UpstreamRejection::RequestRejected);
        }
        OpenAiErrorDecoder.decode(body)
    }
}

#[derive(Deserialize)]
struct RouterEnvelope {
    error: RouterError,
    error_type: Option<String>,
}

#[derive(Deserialize)]
struct RouterError {
    code: u16,
    metadata: Option<RouterMetadata>,
}

#[derive(Deserialize)]
struct RouterMetadata {
    error_type: Option<String>,
}

#[cfg(any(test, feature = "google"))]
#[derive(Deserialize)]
struct GoogleEnvelope {
    error: GoogleError,
}

#[cfg(any(test, feature = "google"))]
#[derive(Deserialize)]
struct GoogleError {
    code: u16,
    status: String,
}

impl ErrorDecoder for AuthenticationDecoder {
    fn decode(&self, body: &[u8]) -> Option<UpstreamRejection> {
        if let Some(
            hint @ (UpstreamRejection::RequestRejected | UpstreamRejection::InvalidRequest),
        ) = OpenAiErrorDecoder.decode(body)
        {
            return Some(hint);
        }
        let recognized = match self {
            Self::Compatible => {
                let envelope: Envelope = serde_json::from_slice(body).ok()?;
                envelope.error.code.as_deref() == Some("invalid_api_key")
            }
            Self::OpenRouter => {
                // Only an explicit content refusal restricts HTTP authentication
                // failover. A generic permission label is not a guardrail proof.
                let envelope: RouterEnvelope = serde_json::from_slice(body).ok()?;
                if [
                    envelope.error_type.as_deref(),
                    envelope
                        .error
                        .metadata
                        .as_ref()
                        .and_then(|metadata| metadata.error_type.as_deref()),
                ]
                .into_iter()
                .flatten()
                .any(|kind| matches!(kind, "refusal" | "content_policy_violation"))
                {
                    return Some(UpstreamRejection::RequestRejected);
                }
                envelope.error.code == 401
                    && envelope
                        .error_type
                        .is_none_or(|kind| kind == "authentication")
                    && envelope
                        .error
                        .metadata
                        .and_then(|metadata| metadata.error_type)
                        .is_none_or(|kind| kind == "authentication")
            }
            #[cfg(any(test, feature = "google"))]
            Self::Google => {
                let envelope: GoogleEnvelope = serde_json::from_slice(body).ok()?;
                envelope.error.code == 401 && envelope.error.status == "UNAUTHENTICATED"
            }
            Self::Dashscope => {
                let error: ErrorCode = serde_json::from_slice(body).ok()?;
                matches!(
                    error.code.as_deref(),
                    Some("InvalidApiKey" | "invalid_api_key")
                )
            }
        };
        recognized.then_some(UpstreamRejection::AuthenticationFailed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    type DecoderFactory = fn(u16, &HeaderMap) -> Option<&'static dyn ErrorDecoder>;

    #[test]
    fn dashscope_inspection_requires_explicit_policy_evidence_in_both_wire_formats() {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, "application/json".parse().unwrap());
        for (factory, native) in [
            (openai_error_decoder as DecoderFactory, false),
            (dashscope_error_decoder as DecoderFactory, true),
        ] {
            for (code, message, expected) in [
                (
                    "data_inspection_failed",
                    "Output data may contain inappropriate content.",
                    true,
                ),
                (
                    "DataInspectionFailed",
                    "Input data may contain inappropriate content. Request id: fixture",
                    true,
                ),
                (
                    "data_inspection_failed",
                    "An internal error occurs during computation, please try this model later.",
                    false,
                ),
                ("DataInspectionFailed", "list index out of range", false),
                ("data_inspection_failed", "", false),
                (
                    "unknown",
                    "Output data may contain inappropriate content.",
                    false,
                ),
            ] {
                let error = serde_json::json!({"code":code,"message":message});
                let value = if native {
                    error
                } else {
                    serde_json::json!({"error":error})
                };
                assert_eq!(
                    factory(400, &headers)
                        .unwrap()
                        .decode(&serde_json::to_vec(&value).unwrap()),
                    expected.then_some(UpstreamRejection::RequestRejected),
                    "{value}"
                );
            }
        }
    }

    #[test]
    fn authentication_requires_the_provider_exact_code_and_http_status() {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, "application/json".parse().unwrap());
        let cases: [(DecoderFactory, &[u8]); 4] = [
            (
                openai_error_decoder,
                br#"{"error":{"code":"invalid_api_key","type":"invalid_request_error"}}"#,
            ),
            (
                openrouter_error_decoder,
                br#"{"error":{"code":401,"metadata":{"error_type":"authentication"}}}"#,
            ),
            (
                google_error_decoder,
                br#"{"error":{"code":401,"status":"UNAUTHENTICATED"}}"#,
            ),
            (dashscope_error_decoder, br#"{"code":"InvalidApiKey"}"#),
        ];
        for (factory, body) in cases {
            assert_eq!(
                factory(401, &headers).unwrap().decode(body),
                Some(UpstreamRejection::AuthenticationFailed)
            );
            assert_eq!(
                factory(403, &headers)
                    .unwrap()
                    .decode(b"<html>new error</html>"),
                None
            );
            assert!(factory(200, &headers).is_none());
            assert_eq!(
                factory(401, &headers)
                    .unwrap()
                    .decode(br#"{"error":{"message":"invalid_api_key UNAUTHENTICATED"}}"#),
                None
            );
            headers.insert(CONTENT_ENCODING, "gzip".parse().unwrap());
            assert!(factory(401, &headers).is_none());
            headers.remove(CONTENT_ENCODING);
        }
        assert_eq!(
            openai_error_decoder(401, &headers)
                .unwrap()
                .decode(br#"{"error":{"code":"context_length_exceeded"}}"#),
            None
        );
        assert_eq!(
            openrouter_error_decoder(401, &headers).unwrap().decode(
                br#"{"error":{"code":401,"metadata":{"error_type":"content_policy_violation"}}}"#
            ),
            Some(UpstreamRejection::RequestRejected)
        );
        assert_eq!(
            openrouter_error_decoder(401, &headers)
                .unwrap()
                .decode(br#"{"error":{"code":401},"error_type":"permission_denied"}"#),
            None
        );
        assert_eq!(
            google_error_decoder(401, &headers)
                .unwrap()
                .decode(br#"{"error":{"code":403,"status":"UNAUTHENTICATED"}}"#),
            None
        );
        assert_eq!(
            dashscope_error_decoder(401, &headers)
                .unwrap()
                .decode(br#"{"code":"AccessDenied"}"#),
            None
        );
        assert_eq!(
            dashscope_error_decoder(401, &headers)
                .unwrap()
                .decode(br#"{"code":"invalid_api_key"}"#),
            Some(UpstreamRejection::AuthenticationFailed)
        );
    }

    #[test]
    fn forbidden_classification_uses_structured_fields_not_error_messages() {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, "application/json".parse().unwrap());
        let decoder = openrouter_error_decoder(403, &headers).unwrap();
        for body in [
            br#"{"error":{"code":"content_policy_violation"}}"#.as_slice(),
            br#"{"error":{"code":403,"metadata":{"error_type":"refusal"}}}"#,
        ] {
            assert_eq!(
                decoder.decode(body),
                Some(UpstreamRejection::RequestRejected)
            );
        }
        assert_eq!(
            decoder.decode(br#"{"error":{"type":"invalid_request_error"}}"#),
            Some(UpstreamRejection::InvalidRequest)
        );
        assert_eq!(
            decoder
                .decode(br#"{"error":{"code":"invalid_api_key","type":"invalid_request_error"}}"#),
            Some(UpstreamRejection::AuthenticationFailed)
        );
        for body in [
            br#"{"error":{"code":403,"metadata":{"error_type":"permission_denied"}}}"#.as_slice(),
            br#"{"error":{"message":"content_policy_violation invalid_api_key"}}"#,
            br#"{"error":{"code":"unseen_code"}}"#,
        ] {
            assert_eq!(decoder.decode(body), None);
        }
    }

    #[test]
    fn context_recovery_requires_an_exact_structured_error_and_supported_http_encoding() {
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            "Application/Json; charset=utf-8".parse().unwrap(),
        );
        let decoder = openai_error_decoder(400, &headers).unwrap();
        assert_eq!(decoder.decode(br#"{"error":{"code":"context_length_exceeded","message":"private provider details"}}"#), Some(UpstreamRejection::ContextLengthExceeded));
        assert_eq!(
            decoder.decode(br#"{"error":{"code":"context_length_exceede\u0064"}}"#),
            Some(UpstreamRejection::ContextLengthExceeded)
        );
        for body in [
            br#"{"error":{"message":"context_length_exceeded"}}"#.as_slice(),
            br#"{"code":"context_length_exceeded"}"#,
            br#"{"error":{"code":400}}"#,
            br#"{"error":{"code":"invalid_prompt"}}"#,
            br#"{"error":{"code":null}}"#,
            br#"{"error":{"code":"context_length_exceeded"}} trailing"#,
            br#"{"error":{"code":"context_length_exceeded"}"#,
        ] {
            assert_eq!(decoder.decode(body), None);
        }
        for status in [429, 500] {
            let decoder = openai_error_decoder(status, &headers).unwrap();
            assert_eq!(
                decoder.decode(br#"{"error":{"code":"unseen_error"}}"#),
                None
            );
            assert_eq!(
                decoder.decode(br#"{"error":{"code":"context_length_exceeded"}}"#),
                Some(UpstreamRejection::ContextLengthExceeded)
            );
        }
        headers.insert(CONTENT_ENCODING, "gzip".parse().unwrap());
        assert!(openai_error_decoder(400, &headers).is_none());
        headers.remove(CONTENT_ENCODING);
        headers.insert(CONTENT_TYPE, "text/html".parse().unwrap());
        assert!(openai_error_decoder(400, &headers).is_none());
    }
}
