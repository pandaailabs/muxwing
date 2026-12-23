//! Hot-reloadable severity rules for terminal request failures. These are
//! independent of the startup subscriber and must never affect HTTP routing.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
pub enum RequestLogLevel {
    Info,
    Warn,
    Error,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RequestLogRule {
    pub level: RequestLogLevel,
    pub codes: Vec<String>,
    pub statuses: Vec<u16>,
    /// Omit to match either transport outcome.
    pub transport_error: Option<bool>,
    #[serde(default)]
    pub providers: Vec<String>,
    pub upstream_status: Option<u16>,
    #[serde(default)]
    pub upstream_codes: Vec<String>,
    #[serde(default)]
    pub upstream_message_prefixes: Vec<String>,
}

impl RequestLogRule {
    pub(crate) fn validate(rules: &[Self]) -> Result<()> {
        ensure!(rules.len() <= 64, "at most 64 request_log_rules allowed");
        for (i, rule) in rules.iter().enumerate() {
            ensure!(
                !rule.codes.is_empty(),
                "request_log_rules[{i}] requires codes"
            );
            for values in [
                &rule.codes,
                &rule.providers,
                &rule.upstream_codes,
                &rule.upstream_message_prefixes,
            ] {
                ensure!(
                    values.len() <= 64
                        && values
                            .iter()
                            .all(|v| !v.trim().is_empty() && v.len() <= 512),
                    "request_log_rules[{i}] needs at most 64 nonblank values of up to 512 bytes per list"
                );
            }
            ensure!(
                !rule.statuses.is_empty()
                    && rule.statuses.len() <= 64
                    && rule
                        .statuses
                        .iter()
                        .chain(&rule.upstream_status)
                        .all(|s| (100..=599).contains(s)),
                "request_log_rules[{i}] needs explicit HTTP statuses in 100..599"
            );
            ensure!(
                rule.upstream_codes.iter().all(|code| {
                    let base = code.strip_suffix(".*").unwrap_or(code);
                    !base.is_empty() && !base.contains('*')
                }),
                "request_log_rules[{i}] only supports a trailing .* on upstream codes"
            );
        }
        Ok(())
    }

    /// All specified fields must match. Lists are alternatives. A trailing
    /// ".*" on an upstream code matches its dotted subcodes only.
    fn matches(&self, event: &RequestLogFacts<'_>) -> bool {
        self.codes.iter().any(|c| c == event.code)
            && self.statuses.contains(&event.status)
            && self
                .transport_error
                .is_none_or(|v| v == event.transport_error)
            && self
                .upstream_status
                .is_none_or(|s| Some(s) == event.upstream_status)
            && (self.providers.is_empty()
                || self
                    .providers
                    .iter()
                    .any(|p| Some(p.as_str()) == event.provider))
            && (self.upstream_codes.is_empty()
                || event.upstream_code.is_some_and(|actual| {
                    self.upstream_codes.iter().any(|pattern| {
                        pattern == actual
                            || pattern.strip_suffix(".*").is_some_and(|prefix| {
                                actual
                                    .strip_prefix(prefix)
                                    .is_some_and(|rest| rest.starts_with('.'))
                            })
                    })
                }))
            && (self.upstream_message_prefixes.is_empty()
                || event.upstream_message.is_some_and(|text| {
                    self.upstream_message_prefixes
                        .iter()
                        .any(|prefix| text.starts_with(prefix))
                }))
    }
}

/// The execution status may differ from the already committed HTTP status.
pub struct RequestLogFacts<'a> {
    pub status: u16,
    pub code: &'a str,
    pub transport_error: bool,
    pub provider: Option<&'a str>,
    pub upstream_status: Option<u16>,
    pub upstream_code: Option<&'a str>,
    pub upstream_message: Option<&'a str>,
}

impl crate::Config {
    pub fn request_log_level(&self, facts: &RequestLogFacts<'_>) -> RequestLogLevel {
        self.request_log_rules
            .iter()
            .find(|rule| rule.matches(facts))
            .map_or(RequestLogLevel::Error, |rule| rule.level)
    }
}
