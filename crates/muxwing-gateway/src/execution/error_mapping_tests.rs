use super::*;
use pingora::ErrorType;

#[test]
fn native_image_policy_rejection_is_terminal_and_does_not_count_toward_the_circuit() {
    for failed in [false, true] {
        let failure = AttemptFailure::decode(AdapterError::ImageGenerationRejected, failed);
        assert_eq!(failure.error.status, 400);
        assert_eq!(failure.error.code, "image_generation_rejected");
        assert!(!failure.safe_to_replay);
        assert!(failure.retry_cause.is_none());
        assert!(matches!(failure.health, CircuitOutcome::Ignored));
    }
    let failure = AttemptFailure::decode(AdapterError::InvalidResponse, true);
    assert_eq!(failure.error.status, 502);
    assert!(matches!(failure.health, CircuitOutcome::Failure { .. }));
}

#[test]
fn transport_timeouts_are_distinct_from_network_failures() {
    for (kind, status, code) in [
        (ErrorType::ConnectTimedout, 504, "upstream_connect_timeout"),
        (
            ErrorType::TLSHandshakeTimedout,
            504,
            "upstream_connect_timeout",
        ),
        (ErrorType::ReadTimedout, 504, "upstream_read_timeout"),
        (ErrorType::WriteTimedout, 504, "upstream_write_timeout"),
        (ErrorType::ConnectionClosed, 502, "upstream_error"),
    ] {
        let failure = AttemptFailure::transport(pingora::Error::new(kind));
        assert_eq!(failure.error.status, status);
        assert_eq!(failure.error.code, code);
        assert!(!failure.safe_to_replay);
        assert!(matches!(
            failure.retry_cause,
            Some(RetryCause::Error(RetryError::NetworkError))
        ));
    }
    let failure = AttemptFailure::connect_timeout();
    assert_eq!(failure.error.status, 504);
    assert!(failure.safe_to_replay);
    let failure =
        AttemptFailure::connect_transport(pingora::Error::new(ErrorType::TLSHandshakeTimedout));
    assert_eq!(failure.error.status, 504);
    assert!(failure.safe_to_replay);
    assert!(matches!(
        failure.retry_cause,
        Some(RetryCause::Error(RetryError::ConnectError))
    ));
}
