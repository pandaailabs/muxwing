//! Hot-reloadable HTTP failure policy. Rules match bounded machine fields only.
use crate::HttpFallbackPolicy;
use anyhow::{Result, ensure};
use muxwing_core::providers::{HttpFailureKind, UpstreamErrorFacts, UpstreamRejection};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct HttpFailurePolicy {
    pub mode: HttpFallbackPolicy,
    /// Extra attempts caused by unclassified HTTP failures or invalid upstream
    /// responses, inside total/per-tier attempt and time budgets. Zero disables
    /// unknown failover, including protocol failures before usable output.
    pub unknown_max_fallbacks: u32,
    /// First matching rule wins. Explicit guardrail/context rejections remain
    /// terminal; a generic request-error label can be corrected by a precise rule.
    pub rules: Vec<HttpFailureRule>,
}

impl Default for HttpFailurePolicy {
    fn default() -> Self {
        Self {
            mode: HttpFallbackPolicy::Automatic,
            unknown_max_fallbacks: 1,
            rules: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HttpFailureRule {
    pub status: Option<u16>,
    pub code: Option<String>,
    pub kind: Option<String>,
    pub provider_status: Option<String>,
    pub classify_as: HttpFailureKind,
}

impl HttpFailurePolicy {
    pub fn classify(
        &self,
        status: u16,
        hint: Option<UpstreamRejection>,
        facts: &UpstreamErrorFacts,
    ) -> HttpFailureKind {
        let base = HttpFailureKind::classify(status, hint);
        if hint.is_some_and(|hint| hint != UpstreamRejection::InvalidRequest) {
            return base;
        }
        self.rules
            .iter()
            .find(|rule| {
                rule.status.is_none_or(|expected| status == expected)
                    && rule
                        .code
                        .as_ref()
                        .is_none_or(|expected| facts.code.as_ref() == Some(expected))
                    && rule
                        .kind
                        .as_ref()
                        .is_none_or(|expected| facts.kind.as_ref() == Some(expected))
                    && rule
                        .provider_status
                        .as_ref()
                        .is_none_or(|expected| facts.status.as_ref() == Some(expected))
            })
            .map_or(base, |rule| rule.classify_as)
    }

    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            self.unknown_max_fallbacks <= 9 && self.rules.len() <= 32,
            "HTTP failure policy exceeds its bounded rule/attempt budget"
        );
        for rule in &self.rules {
            let machine_fields = [&rule.code, &rule.kind, &rule.provider_status];
            let has_machine_field = machine_fields.iter().any(|value| value.is_some());
            ensure!(
                rule.status.is_some() || has_machine_field,
                "HTTP failure rule must have a condition"
            );
            ensure!(
                rule.status
                    .is_none_or(|status| (400..=599).contains(&status)),
                "HTTP failure rule status must be 400..599"
            );
            ensure!(
                machine_fields
                    .into_iter()
                    .flatten()
                    .all(|value| !value.is_empty() && value.len() <= 256),
                "HTTP failure rule machine fields must contain 1..256 bytes"
            );
            ensure!(
                rule.classify_as != HttpFailureKind::Authentication || has_machine_field,
                "authentication classification requires a machine-readable condition"
            );
            ensure!(
                rule.status
                    .is_none_or(|status| HttpFailureKind::classify(status, None)
                        != HttpFailureKind::Request)
                    || rule.classify_as == HttpFailureKind::Request
                    || has_machine_field,
                "request-error overrides require a machine-readable condition"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn precise_rules_can_correct_generic_request_labels_without_overriding_guardrails() {
        let policy: HttpFailurePolicy = serde_json::from_value(serde_json::json!({
            "rules":[{"status":403,"kind":"invalid_request_error","code":"fixture_quota","classify_as":"availability"}]
        })).unwrap();
        let facts = UpstreamErrorFacts {
            code: Some("fixture_quota".into()),
            kind: Some("invalid_request_error".into()),
            ..Default::default()
        };
        assert_eq!(
            policy.classify(403, Some(UpstreamRejection::InvalidRequest), &facts),
            HttpFailureKind::Availability
        );
        assert_eq!(
            policy.classify(400, Some(UpstreamRejection::InvalidRequest), &facts),
            HttpFailureKind::Request
        );
        for hint in [
            UpstreamRejection::ContextLengthExceeded,
            UpstreamRejection::RequestRejected,
        ] {
            assert_eq!(
                policy.classify(403, Some(hint), &facts),
                HttpFailureKind::Request
            );
        }
        assert_eq!(
            HttpFailurePolicy::default().classify(
                403,
                Some(UpstreamRejection::InvalidRequest),
                &facts
            ),
            HttpFailureKind::Unknown
        );
        assert_eq!(
            HttpFailurePolicy::default().classify(
                503,
                Some(UpstreamRejection::InvalidRequest),
                &facts
            ),
            HttpFailureKind::Availability
        );
    }
}
