//! A retry decision alone does not mean another deployment exists. Keep only
//! the current failure until a replacement starts or it becomes terminal.
use super::{ExecutionError, errors::UpstreamDiagnostic};
use crate::context::RequestContext;
use muxwing_config::{ConfigStore, Snapshot};
use muxwing_core::{
    domain::{CallerId, DeploymentId},
    usage::UsageRecord,
};
use tracing::Level;

#[derive(Debug)]
pub(super) struct AttemptLog {
    level: Level,
    request_id: String,
    caller: String,
    business: Option<String>,
    model: String,
    revision: String,
    input: Option<u64>,
    output: Option<u64>,
    total: Option<u64>,
}

impl ExecutionError {
    pub(crate) fn for_target(
        mut self,
        snapshot: &Snapshot,
        id: &DeploymentId,
        reason: String,
    ) -> Self {
        let deployment = &snapshot.config.deployments[id];
        self.upstream = Some(Box::new(UpstreamDiagnostic {
            provider: snapshot.config.accounts[&deployment.account]
                .provider
                .to_string(),
            account: deployment.account.to_string(),
            deployment: id.to_string(),
            upstream_model: deployment.model.clone(),
            message: Some(reason),
            ..Default::default()
        }));
        self
    }

    pub(super) fn defer_attempt(
        &mut self,
        ctx: &RequestContext,
        store: &ConfigStore,
        snapshot: &Snapshot,
        caller: &CallerId,
        record: Option<&UsageRecord>,
    ) {
        let level = crate::gateway::failure_level(store, self, false, ctx.output_committed);
        let Some(d) = self.upstream.as_mut() else {
            return;
        };
        d.pending = Some(AttemptLog {
            level,
            request_id: ctx.request_id.clone(),
            business: ctx.business.clone(),
            model: ctx.model.clone(),
            caller: caller.to_string(),
            revision: snapshot.config.revision.clone(),
            input: record.and_then(|r| r.usage.input),
            output: record.and_then(|r| r.usage.output),
            total: record.and_then(|r| r.usage.total),
        });
    }

    /// The terminal access log owns severity. Otherwise the failed attempt
    /// itself must be visible even when the next deployment succeeds.
    pub(crate) fn log_attempt(&mut self, terminal: bool) {
        let Some(d) = self.upstream.as_mut() else {
            return;
        };
        let Some(a) = d.pending.take() else { return };
        let level = if terminal { Level::INFO } else { a.level };
        macro_rules! emit {
            ($level:expr) => {
                tracing::event!($level,
                    request_id = %a.request_id,
                    attempt_id = d.attempt_id(), caller = %a.caller,
                    business = a.business.as_deref(), model = %a.model,
                    deployment = %d.deployment, account = %d.account, provider = %d.provider,
                    revision = %a.revision, success = false, error_code = self.code,
                    error_status = self.status, upstream_status = d.upstream_status,
                    upstream_model = %d.upstream_model,
                    input_tokens = a.input, output_tokens = a.output, total_tokens = a.total,
                    "upstream attempt finished")
            };
        }
        match level {
            Level::ERROR => emit!(Level::ERROR),
            Level::WARN => emit!(Level::WARN),
            _ => emit!(Level::INFO),
        }
    }
}

impl Drop for ExecutionError {
    fn drop(&mut self) {
        // A deadline, cancellation, or a partially successful batch can
        // supersede the failure without starting another transport attempt.
        self.log_attempt(false);
    }
}
