use muxwing_core::providers::AdapterError;
use serde::Deserialize;
use std::collections::BTreeMap;
use url::Url;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TranscriptionOptions {
    pub location: String,
    #[serde(default = "recognizer")]
    pub recognizer: String,
    pub staging_bucket: String,
    #[serde(default = "prefix")]
    pub staging_prefix: String,
    #[serde(default = "storage_endpoint")]
    pub storage_endpoint: Url,
    #[serde(default = "poll_interval")]
    pub poll_interval_ms: u64,
    #[serde(default = "cleanup_timeout")]
    pub cleanup_timeout_ms: u64,
    #[serde(default = "languages")]
    pub language_codes: Vec<String>,
    #[serde(default)]
    pub language_aliases: BTreeMap<String, String>,
    #[serde(default)]
    pub diarize: bool,
    #[serde(default)]
    pub automatic_punctuation: bool,
}

fn recognizer() -> String {
    "_".into()
}
fn prefix() -> String {
    "muxwing/asr".into()
}
fn storage_endpoint() -> Url {
    Url::parse("https://storage.googleapis.com").expect("static Google endpoint")
}
fn poll_interval() -> u64 {
    1000
}
fn cleanup_timeout() -> u64 {
    30_000
}
fn languages() -> Vec<String> {
    vec!["auto".into()]
}

impl TranscriptionOptions {
    pub fn validate(&self) -> Result<(), AdapterError> {
        let valid_bucket = (3..=222).contains(&self.staging_bucket.len())
            && self.staging_bucket.bytes().all(|c| {
                c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, b'-' | b'.' | b'_')
            })
            && self
                .staging_bucket
                .as_bytes()
                .first()
                .is_some_and(u8::is_ascii_alphanumeric)
            && self
                .staging_bucket
                .as_bytes()
                .last()
                .is_some_and(u8::is_ascii_alphanumeric);
        if !segment(&self.location)
            || !segment(&self.recognizer)
            || !valid_bucket
            || self.staging_prefix.is_empty()
            || self.staging_prefix.len() > 512
            || self.staging_prefix.split('/').any(|p| !segment(p))
            || !(100..=30_000).contains(&self.poll_interval_ms)
            || !(100..=120_000).contains(&self.cleanup_timeout_ms)
            || !language_codes(&self.language_codes)
            || self.language_aliases.iter().any(|(k, v)| {
                k.len() != 2 || !k.bytes().all(|c| c.is_ascii_lowercase()) || !language_code(v)
            })
            || !endpoint(&self.storage_endpoint)
        {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(())
    }
}

pub(in crate::google) fn segment(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 256
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}

fn endpoint(value: &Url) -> bool {
    matches!(value.scheme(), "https" | "http")
        && value.host_str().is_some()
        && value.username().is_empty()
        && value.password().is_none()
        && value.query().is_none()
        && value.fragment().is_none()
}

fn language_code(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .split('-')
            .all(|s| !s.is_empty() && s.bytes().all(|c| c.is_ascii_alphanumeric()))
}
pub(in crate::google) fn language_codes(values: &[String]) -> bool {
    !values.is_empty() && values.iter().all(|v| language_code(v))
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RequestOptions {
    pub language_codes: Option<Vec<String>>,
    #[serde(default, deserialize_with = "crate::parameters::optional_scalar")]
    pub diarize: Option<bool>,
    #[serde(default, deserialize_with = "crate::parameters::optional_scalar")]
    pub automatic_punctuation: Option<bool>,
}
