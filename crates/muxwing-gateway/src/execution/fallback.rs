//! Decide whether a failed HTTP attempt may fall back to another deployment.
use super::{AttemptFailure, RetryCause};
use muxwing_config::Retry;
use muxwing_core::providers::{OpenAiRequest, Operation, ProviderAdapter, UpstreamRejection};

pub(super) struct FallbackPolicy<'a> {
    retry: &'a Retry,
    operation: Operation,
}

impl<'a> FallbackPolicy<'a> {
    pub(super) fn new(retry: &'a Retry, operation: Operation) -> Self {
        Self { retry, operation }
    }

    pub(super) fn allows(
        &self,
        failure: &AttemptFailure,
        output_committed: bool,
        adapter: &dyn ProviderAdapter,
        request: &OpenAiRequest,
    ) -> bool {
        if output_committed {
            return false;
        }
        if !self.matches_failure(failure) {
            return false;
        }
        // A received HTTP failure is governed by the hot-reloadable HTTP
        // classification/status policy above, not the transport replay switch.
        // Request/guardrail rejections have no retry cause and cannot reach here;
        // unknown HTTP failures still consume their bounded fallback budget.
        if matches!(
            failure.retry_cause,
            Some(
                RetryCause::HttpStatus(_)
                    | RetryCause::UnknownHttpStatus(_)
                    | RetryCause::Directed(_)
            )
        ) {
            return true;
        }
        // Before-submission failures can also be replayed without an opt-in.
        if failure.safe_to_replay {
            return true;
        }
        self.allows_ambiguous_replay(adapter, request)
    }

    fn matches_failure(&self, failure: &AttemptFailure) -> bool {
        match &failure.retry_cause {
            Some(RetryCause::Directed(rule)) => matches!(
                rule.action,
                muxwing_config::routing::CompiledErrorAction::Fallback { .. }
            ),
            Some(RetryCause::HttpStatus(status) | RetryCause::UnknownHttpStatus(status)) => {
                let authentication_failed =
                    failure.error.code == UpstreamRejection::AuthenticationFailed.code();
                self.retry
                    .allows_http_failure(*status, authentication_failed)
            }
            Some(RetryCause::Error(error)) => self.retry.errors.contains(error),
            Some(RetryCause::UpstreamProtocol) => {
                self.retry.http_failure.mode == muxwing_config::HttpFallbackPolicy::Automatic
            }
            None => false,
        }
    }

    fn allows_ambiguous_replay(
        &self,
        adapter: &dyn ProviderAdapter,
        request: &OpenAiRequest,
    ) -> bool {
        match self.operation {
            Operation::ImageGenerations | Operation::ImageEdits => {
                self.retry.replay_ambiguous_images
            }
            Operation::Chat
            | Operation::Responses
            | Operation::Decisions
            | Operation::Embeddings => {
                // Text requests with hosted tools/workflows still need adapter approval.
                self.retry.replay_ambiguous_text
                    && adapter.attempt_policy(request).allow_ambiguous_replay
            }
            Operation::Speech
            | Operation::Transcription
            | Operation::Realtime
            | Operation::VideoGenerations => false,
            Operation::VideoRetrieve | Operation::VideoDelete => true,
        }
    }
}
