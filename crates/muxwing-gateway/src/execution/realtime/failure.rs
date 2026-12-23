use crate::routing::CircuitOutcome;
use muxwing_config::{HttpFailurePolicy, HttpFallbackPolicy, Retry, RetryError};
use muxwing_core::providers::{
    AdapterError, HttpFailureKind, UpstreamErrorFacts, UpstreamRejection, realtime::ConnectError,
};

pub(super) fn http_rejection_health(status: u16, policy: &HttpFailurePolicy) -> CircuitOutcome {
    match policy.classify(status, None, &UpstreamErrorFacts::default()) {
        HttpFailureKind::Request => CircuitOutcome::Ignored,
        _ => CircuitOutcome::UpstreamRejected { retry_after: None },
    }
}

pub(super) fn upstream_health(
    error: &AdapterError,
    status: Option<u16>,
    policy: &HttpFailurePolicy,
) -> CircuitOutcome {
    if let Some(status) = status.filter(|status| *status >= 400) {
        return http_rejection_health(status, policy);
    }
    match error {
        AdapterError::UpstreamUnavailable
        | AdapterError::InvalidResponse
        | AdapterError::Framing(_)
        | AdapterError::MissingTerminal => CircuitOutcome::Failure { retry_after: None },
        _ => CircuitOutcome::Ignored,
    }
}

/// Only initial handshakes, before any audio acceptance, can change targets.
pub(super) struct ConnectionFailure {
    pub authentication: bool,
    pub unknown: bool,
    pub retryable: bool,
    pub health: CircuitOutcome,
}

impl ConnectionFailure {
    pub fn classify(error: &ConnectError, retry: &Retry) -> Self {
        match error {
            ConnectError::Rejected {
                status,
                retry_after,
                facts,
                ..
            } => {
                let hint = (*status == 401).then_some(UpstreamRejection::AuthenticationFailed);
                let kind = retry.http_failure.classify(*status, hint, facts);
                let authentication = kind == HttpFailureKind::Authentication;
                let terminal = kind == HttpFailureKind::Request;
                Self {
                    authentication,
                    unknown: kind == HttpFailureKind::Unknown,
                    retryable: !terminal && retry.allows_http_failure(*status, authentication),
                    health: if terminal {
                        CircuitOutcome::Ignored
                    } else {
                        CircuitOutcome::UpstreamRejected {
                            retry_after: *retry_after,
                        }
                    },
                }
            }
            _ => {
                let (retryable, unknown, failed) = match error {
                    ConnectError::Transport => (
                        retry.errors.contains(&RetryError::ConnectError),
                        false,
                        true,
                    ),
                    ConnectError::Adapter(AdapterError::UpstreamUnavailable) => (
                        retry.errors.contains(&RetryError::NetworkError),
                        false,
                        true,
                    ),
                    ConnectError::Adapter(
                        AdapterError::InvalidResponse
                        | AdapterError::InvalidEvent
                        | AdapterError::Framing(_)
                        | AdapterError::MissingTerminal,
                    ) => (
                        retry.http_failure.mode == HttpFallbackPolicy::Automatic,
                        true,
                        true,
                    ),
                    _ => (false, false, false),
                };
                Self {
                    authentication: false,
                    unknown,
                    retryable,
                    health: if failed {
                        CircuitOutcome::Failure { retry_after: None }
                    } else {
                        CircuitOutcome::Ignored
                    },
                }
            }
        }
    }

    pub fn allows(&self, retry: &Retry, unknown_fallbacks: u32, bound: bool) -> bool {
        self.retryable
            && !(bound && (self.authentication || self.unknown))
            && (!self.unknown || unknown_fallbacks < retry.http_failure.unknown_max_fallbacks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn upstream_rejections_use_generic_health_instead_of_a_status_whitelist() {
        for status in [
            401, 402, 403, 418, 429, 500, 501, 502, 503, 504, 507, 529, 599,
        ] {
            assert!(
                matches!(
                    upstream_health(
                        &AdapterError::UpstreamUnavailable,
                        Some(status),
                        &HttpFailurePolicy::default()
                    ),
                    CircuitOutcome::UpstreamRejected { .. }
                ),
                "status {status}"
            );
        }
        for status in [400, 406, 413, 415, 422, 451] {
            assert!(matches!(
                http_rejection_health(status, &HttpFailurePolicy::default()),
                CircuitOutcome::Ignored
            ));
        }
    }

    #[test]
    fn realtime_health_obeys_the_same_configurable_classification_rules() {
        let policy: HttpFailurePolicy = serde_json::from_value(json!({"rules":[
            {"status":503,"classify_as":"request"},
            {"status":422,"classify_as":"availability"}
        ]}))
        .unwrap();
        assert!(matches!(
            http_rejection_health(503, &policy),
            CircuitOutcome::Ignored
        ));
        assert!(matches!(
            http_rejection_health(422, &policy),
            CircuitOutcome::UpstreamRejected { .. }
        ));
        assert!(matches!(
            upstream_health(&AdapterError::UpstreamUnavailable, Some(101), &policy),
            CircuitOutcome::Failure { .. }
        ));
        assert!(matches!(
            upstream_health(&AdapterError::InvalidRequest, Some(101), &policy),
            CircuitOutcome::Ignored
        ));
    }
}
