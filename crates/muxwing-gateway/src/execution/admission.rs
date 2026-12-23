use super::{ExecutionEngine, ExecutionError};
use crate::routing::{Concurrency, Permit};
use muxwing_config::Limits;
use muxwing_core::providers::Operation;
use std::sync::Arc;

/// Both credits live through upload, inference, media processing and delivery.
/// Existing requests retain their credits when a configuration lowers capacity.
#[derive(Debug)]
pub(crate) struct RequestAdmission {
    _total: Permit,
    _media: Option<Permit>,
}

impl ExecutionEngine {
    pub(crate) fn admit(
        &self,
        operation: Operation,
        limits: &Limits,
    ) -> Result<RequestAdmission, ExecutionError> {
        acquire(&self.admission, &self.media_admission, operation, limits)
    }
}

fn acquire(
    total: &Arc<Concurrency>,
    media: &Arc<Concurrency>,
    operation: Operation,
    limits: &Limits,
) -> Result<RequestAdmission, ExecutionError> {
    let total = total
        .try_acquire(limits.max_inflight)
        .ok_or_else(|| ExecutionError::new(429, "gateway_capacity", "Gateway is at capacity"))?;
    let media = match operation {
        Operation::Chat
        | Operation::Responses
        | Operation::Decisions
        | Operation::Embeddings
        | Operation::VideoRetrieve
        | Operation::VideoDelete => None,
        Operation::ImageGenerations
        | Operation::VideoGenerations
        | Operation::ImageEdits
        | Operation::Speech
        | Operation::Transcription
        | Operation::Realtime => Some(
            media
                .try_acquire(limits.media_inflight_limit())
                .ok_or_else(|| {
                    ExecutionError::new(429, "media_capacity", "Media requests are at capacity")
                })?,
        ),
    };
    Ok(RequestAdmission {
        _total: total,
        _media: media,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limits() -> Limits {
        Limits {
            max_inflight: 4,
            max_media_inflight: Some(2),
            ..Limits::default()
        }
    }

    #[test]
    fn saturated_media_leaves_room_for_text_and_releases_failed_admission() {
        let (total, media) = (Arc::default(), Arc::default());
        let limits = limits();
        let image = acquire(&total, &media, Operation::ImageGenerations, &limits).unwrap();
        let speech = acquire(&total, &media, Operation::Speech, &limits).unwrap();
        for operation in [
            Operation::ImageEdits,
            Operation::Transcription,
            Operation::Realtime,
        ] {
            assert_eq!(
                acquire(&total, &media, operation, &limits)
                    .unwrap_err()
                    .code,
                "media_capacity"
            );
            assert_eq!(total.active(), 2);
            assert_eq!(media.active(), 2);
        }
        for operation in [Operation::Chat, Operation::Responses, Operation::Embeddings] {
            let text = acquire(&total, &media, operation, &limits).unwrap();
            assert_eq!(total.active(), 3);
            drop(text);
        }
        drop(image);
        drop(speech);
        assert_eq!((total.active(), media.active()), (0, 0));
    }

    #[test]
    fn global_capacity_is_still_enforced_and_recoverable() {
        let (total, media) = (Arc::default(), Arc::default());
        let limits = limits();
        let active: Vec<_> = (0..limits.max_inflight)
            .map(|_| acquire(&total, &media, Operation::Chat, &limits).unwrap())
            .collect();
        assert_eq!(
            acquire(&total, &media, Operation::Speech, &limits)
                .unwrap_err()
                .code,
            "gateway_capacity"
        );
        assert_eq!(media.active(), 0);
        drop(active);
        assert!(acquire(&total, &media, Operation::Speech, &limits).is_ok());
        assert_eq!((total.active(), media.active()), (0, 0));
    }

    #[test]
    fn hot_reduction_retains_existing_credits_until_requests_finish() {
        let (total, media) = (Arc::default(), Arc::default());
        let mut limits = limits();
        let first = acquire(&total, &media, Operation::ImageGenerations, &limits).unwrap();
        let second = acquire(&total, &media, Operation::Speech, &limits).unwrap();
        limits.max_media_inflight = Some(1);
        assert_eq!(
            acquire(&total, &media, Operation::Speech, &limits)
                .unwrap_err()
                .code,
            "media_capacity"
        );
        assert!(acquire(&total, &media, Operation::Chat, &limits).is_ok());
        drop(first);
        assert!(acquire(&total, &media, Operation::Speech, &limits).is_err());
        drop(second);
        assert!(acquire(&total, &media, Operation::Speech, &limits).is_ok());
        assert_eq!((total.active(), media.active()), (0, 0));
    }
}
