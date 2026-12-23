//! Synchronous aggregate observation. No records or request bodies are retained.
use muxwing_core::usage::{UsageEnqueueError, UsageMetrics, UsagePermit, UsageRecord, UsageSink};
use std::sync::{Arc, atomic::Ordering};

#[derive(Default)]
pub struct LocalUsage(Arc<UsageMetrics>);

impl UsageSink for LocalUsage {
    fn ready(&self) -> bool {
        true
    }
    fn metrics(&self) -> &UsageMetrics {
        &self.0
    }
    fn try_reserve(&self) -> Result<UsagePermit, UsageEnqueueError> {
        self.0.reserved.fetch_add(1, Ordering::Relaxed);
        Ok(UsagePermit::from_reserved(self.0.clone(), 0))
    }
    fn try_record(
        &self,
        event: UsageRecord,
        _permit: UsagePermit,
    ) -> Result<(), UsageEnqueueError> {
        if event.status.is_terminal() {
            tracing::info!(request_id=%event.request_id, revision=%event.revision,
                model=%event.model_alias, account=%event.account, provider=%event.provider,
                endpoint=%event.endpoint, attempt=event.attempt_number, status=%event.status,
                upstream_status=event.upstream_status, acceptance=%event.acceptance,
                error_code=event.error_code.as_deref(), reason=event.retry_reason.as_deref(),
                first_output_ms=event.first_output_ms, elapsed_ms=event.elapsed_ms,
                input_tokens=event.usage.input,output_tokens=event.usage.output,
                total_tokens=event.usage.total,"attempt");
        }
        Ok(())
    }
}
