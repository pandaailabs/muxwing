use super::{
    AttemptSequence, ExecutionEngine, ExecutionError, OutputDelivery, buffer::ResponseBudget,
};
use crate::context::RequestContext;
use muxwing_config::Snapshot;
use muxwing_core::{
    domain::CallerId,
    protocol::videos::{VideoTaskBinding, VideoTaskResponse},
    providers::{OpenAiRequest, Operation},
};
use std::time::Duration;
use tokio::time::{Instant, timeout_at};

impl ExecutionEngine {
    pub(crate) fn validate_video_candidate(
        &self,
        snapshot: &Snapshot,
        request: &OpenAiRequest,
        id: &muxwing_core::domain::DeploymentId,
    ) -> Result<(), ExecutionError> {
        let deployment = &snapshot.config.deployments[id];
        let account = &snapshot.config.accounts[&deployment.account];
        let kind = snapshot.config.providers[&account.provider].kind;
        let adapter = self
            .adapters
            .resolve(kind, Operation::VideoGenerations)
            .ok_or_else(|| {
                ExecutionError::new(
                    501,
                    "adapter_not_available",
                    "Native video adapter is not available",
                )
            })?;
        let mut effective = request.clone();
        deployment
            .defaults
            .apply(Operation::VideoGenerations, &mut effective);
        adapter.validate_request(&deployment.model, &effective)?;
        Ok(())
    }

    pub(super) fn exclude_unsupported_videos(
        &self,
        snapshot: &Snapshot,
        request: &OpenAiRequest,
        excluded: &mut std::collections::BTreeSet<muxwing_core::domain::DeploymentId>,
    ) -> Result<(), ExecutionError> {
        let mut supported = false;
        let mut unsupported = None;
        for id in &snapshot.config.models[&request.model].deployments {
            let deployment = &snapshot.config.deployments[id];
            let account = &snapshot.config.accounts[&deployment.account];
            if excluded.contains(id)
                || request
                    .route_plan
                    .as_ref()
                    .is_some_and(|plan| !plan.deployments.contains(id))
                || !account.enabled
                || !deployment
                    .capabilities
                    .contains(&muxwing_core::domain::Capability::Videos)
            {
                continue;
            }
            let kind = snapshot.config.providers[&account.provider].kind;
            let Some(adapter) = self.adapters.resolve(kind, Operation::VideoGenerations) else {
                excluded.insert(id.clone());
                unsupported.get_or_insert_with(|| {
                    ExecutionError::new(
                        501,
                        "adapter_not_available",
                        "Native video adapter is not available",
                    )
                });
                continue;
            };
            let mut candidate = std::borrow::Cow::Borrowed(request);
            if !deployment.defaults.is_empty() {
                deployment
                    .defaults
                    .apply(Operation::VideoGenerations, candidate.to_mut());
            }
            match adapter.validate_request(&deployment.model, &candidate) {
                Ok(()) => supported = true,
                Err(error @ muxwing_core::providers::AdapterError::UnsupportedParameter(_)) => {
                    excluded.insert(id.clone());
                    unsupported.get_or_insert_with(|| ExecutionError::from(error));
                }
                Err(error) => return Err(ExecutionError::from(error)),
            }
        }
        if !supported && let Some(error) = unsupported {
            return Err(error);
        }
        Ok(())
    }
    pub(crate) fn video_deletion_policy(
        &self,
        provider: muxwing_core::domain::ProviderKind,
    ) -> muxwing_core::protocol::videos::VideoDeletionPolicy {
        self.adapters
            .resolve(provider, Operation::VideoDelete)
            .map(|adapter| adapter.video_deletion_policy())
            .unwrap_or_default()
    }
    pub(crate) async fn collect_video(
        &self,
        ctx: &mut RequestContext,
        snapshot: &Snapshot,
        caller: &CallerId,
        operation: Operation,
        request: &OpenAiRequest,
    ) -> Result<(VideoTaskResponse, VideoTaskBinding), ExecutionError> {
        self.accounts.retire_removed(&self.config.snapshot());
        let group = snapshot
            .config
            .models
            .get(&request.model)
            .ok_or_else(|| ExecutionError::new(404, "model_not_found", "Model not found"))?;
        let deadline = Instant::now() + Duration::from_millis(group.retry.total_timeout_ms);
        let mut response = None;
        ctx.video_http_error = None;
        ctx.video_task = None;
        ctx.video_target = None;
        timeout_at(
            deadline,
            self.attempts(
                None,
                ctx,
                snapshot,
                caller,
                operation,
                request,
                deadline,
                &mut OutputDelivery::Buffered {
                    response: &mut response,
                    budget: ResponseBudget::new(snapshot.config.limits.max_response_bytes),
                },
                &AttemptSequence::default(),
            ),
        )
        .await
        .map_err(|_| ExecutionError::deadline())??;
        Ok((
            ctx.video_task.take().ok_or_else(ExecutionError::protocol)?,
            ctx.video_target
                .take()
                .ok_or_else(ExecutionError::protocol)?,
        ))
    }
}
