//! Explicit attempts over Pingora pooled upstream sessions; no hidden SDK retries.
use crate::{
    context::RequestContext,
    routing::{AccountPool, AttemptBudget, CircuitOutcome, Concurrency},
};
use muxwing_config::{ConfigStore, RetryError, Snapshot};
use muxwing_core::{
    domain::{AccountId, CallerId, DeploymentId},
    planning::ExecutionPlan,
    providers::{
        AdapterContext, AdapterError, AdapterResolver, AttemptPreparation, OpenAiRequest,
        Operation, PreparationContext,
    },
    usage::{AttemptUsage, UsageRecord, UsageSink, now_ms},
};
use pingora::{connectors::http::Connector, prelude::Session};
use std::{
    collections::BTreeSet,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};
use tokio::time::{Instant, timeout_at};
use tracing::Instrument;

mod admission;
mod affinity;
mod attempt_log;
mod batch;
mod buffer;
mod connection;
#[cfg(test)]
mod error_mapping_tests;
mod error_routes;
mod errors;
mod fallback;
mod images;
mod realtime;
mod speech;
mod transport;
mod videos;
mod websocket_connector;

enum OutputDelivery<'a> {
    Direct,
    Buffered {
        response: &'a mut Option<buffer::BufferedResponse>,
        budget: Arc<buffer::ResponseBudget>,
    },
}

#[derive(Default)]
struct AttemptSequence {
    number: Arc<AtomicU32>,
    subrequest_index: Option<u32>,
}

enum AttemptCompletion {
    Complete,
    Partial,
}

#[derive(Debug)]
pub struct ExecutionError {
    pub status: u16,
    pub code: &'static str,
    pub message: &'static str,
    // Follow this specific failure through fallback and batch selection.
    pub(crate) upstream: Option<Box<errors::UpstreamDiagnostic>>,
}
impl ExecutionError {
    const CLIENT_DISCONNECTED: Self = Self::new(499, "client_disconnected", "Client disconnected");

    pub(crate) fn is_client_disconnect(&self) -> bool {
        self.status == Self::CLIENT_DISCONNECTED.status
            && self.code == Self::CLIENT_DISCONNECTED.code
    }

    pub const fn new(status: u16, code: &'static str, message: &'static str) -> Self {
        Self {
            status,
            code,
            message,
            upstream: None,
        }
    }
    fn with_upstream(mut self, diagnostic: Box<errors::UpstreamDiagnostic>) -> Self {
        self.upstream = Some(diagnostic);
        self
    }

    fn upstream() -> Self {
        Self::new(502, "upstream_error", "Upstream request failed")
    }
    fn deadline() -> Self {
        Self::new(504, "deadline_exceeded", "Request deadline exceeded")
    }
    fn protocol() -> Self {
        Self::new(
            502,
            "upstream_protocol_error",
            "Invalid or incomplete upstream response",
        )
    }
    fn image_rejected() -> Self {
        Self::new(
            400,
            "image_generation_rejected",
            "Image generation was rejected by the content policy",
        )
    }
}

impl From<AdapterError> for ExecutionError {
    fn from(error: AdapterError) -> Self {
        match error {
            AdapterError::UpstreamUnavailable => Self::upstream(),
            AdapterError::BufferCapacity => Self::new(
                503,
                "buffer_capacity",
                "Gateway buffer capacity is exhausted",
            ),
            AdapterError::InvalidResponse => Self::protocol(),
            AdapterError::ImageGenerationRejected => Self::image_rejected(),
            AdapterError::UnsupportedParameter(message) => {
                Self::new(400, "unsupported_parameter", message)
            }
            _ => Self::new(400, "invalid_request", "Cannot encode request"),
        }
    }
}

impl From<muxwing_core::providers::UpstreamRejection> for ExecutionError {
    fn from(rejection: muxwing_core::providers::UpstreamRejection) -> Self {
        match rejection {
            muxwing_core::providers::UpstreamRejection::ContextLengthExceeded => Self::new(
                400,
                rejection.code(),
                "Request exceeds the model context window",
            ),
            muxwing_core::providers::UpstreamRejection::AuthenticationFailed => {
                Self::new(502, rejection.code(), "Upstream authentication failed")
            }
            muxwing_core::providers::UpstreamRejection::RequestRejected => Self::new(
                400,
                "content_policy_violation",
                "The request was rejected by the content policy",
            ),
            muxwing_core::providers::UpstreamRejection::InvalidRequest => {
                Self::new(502, rejection.code(), "Upstream rejected the request")
            }
        }
    }
}

pub struct ExecutionEngine {
    connector: Connector,
    realtime_transport: Arc<pingora::connectors::TransportConnector>,
    vad_cpu: Arc<tokio::sync::Semaphore>,
    accounts: AccountPool,
    adapters: Arc<dyn AdapterResolver>,
    pub admission: Arc<Concurrency>,
    pub buffers: Arc<crate::buffering::BufferBudget>,
    pub(crate) image_references: crate::request::image_references::Normalizer,
    media_admission: Arc<Concurrency>,
    pub realtime_admission: Arc<Concurrency>,
    config: Arc<ConfigStore>,
    usage: Arc<dyn UsageSink>,
}

impl ExecutionEngine {
    /// New attempts honor emergency disables/removals even with a pinned revision.
    /// Call again after asynchronous preparation, before reserving attempt usage.
    fn account_enabled_now(&self, account: &AccountId) -> bool {
        self.config
            .snapshot()
            .config
            .accounts
            .get(account)
            .is_some_and(|account| account.enabled)
    }

    pub fn new(
        config: Arc<ConfigStore>,
        usage: Arc<dyn UsageSink>,
        adapters: Arc<dyn AdapterResolver>,
        accounts: AccountPool,
    ) -> Self {
        Self {
            connector: Connector::new(None),
            realtime_transport: Arc::new(pingora::connectors::TransportConnector::new(None)),
            vad_cpu: Arc::new(tokio::sync::Semaphore::new(
                std::thread::available_parallelism().map_or(1, |count| count.get()),
            )),
            accounts: accounts.with_config(config.clone()),
            adapters,
            admission: Arc::default(),
            buffers: crate::buffering::BufferBudget::new(config.clone()),
            image_references: Default::default(),
            media_admission: Arc::default(),
            realtime_admission: Arc::default(),
            config,
            usage,
        }
    }

    pub async fn execute(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        snapshot: Arc<Snapshot>,
        caller: &CallerId,
        endpoint: Operation,
        plan: ExecutionPlan,
    ) -> Result<(), ExecutionError> {
        self.accounts.retire_removed(&self.config.snapshot());
        let group = snapshot
            .config
            .models
            .get(&plan.request().model)
            .ok_or_else(|| ExecutionError::new(404, "model_not_found", "Model not found"))?;
        let deadline = Instant::now() + Duration::from_millis(group.retry.total_timeout_ms);
        match plan {
            ExecutionPlan::Direct(request) => timeout_at(
                deadline,
                self.attempts(
                    Some(session),
                    ctx,
                    &snapshot,
                    caller,
                    endpoint,
                    &request,
                    deadline,
                    &mut OutputDelivery::Direct,
                    &AttemptSequence::default(),
                ),
            )
            .await
            .map_err(|_| ExecutionError::deadline())?,
            ExecutionPlan::CollectJson {
                request,
                count,
                concurrency,
                collector,
            } => {
                self.batch(
                    session,
                    ctx,
                    &snapshot,
                    caller,
                    endpoint,
                    &request,
                    count.get(),
                    concurrency.get(),
                    collector,
                    deadline,
                )
                .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn attempts(
        &self,
        mut session: Option<&mut Session>,
        ctx: &mut RequestContext,
        snapshot: &Snapshot,
        caller: &CallerId,
        endpoint: Operation,
        request: &OpenAiRequest,
        deadline: Instant,
        delivery: &mut OutputDelivery<'_>,
        sequence: &AttemptSequence,
    ) -> Result<(), ExecutionError> {
        if endpoint == Operation::Chat {
            muxwing_core::protocol::chat::validate_common_parameters(request)?;
        } else if endpoint == Operation::Responses {
            muxwing_core::protocol::responses::validate_common_parameters(request)?;
        }
        let required = request.requirements(endpoint);
        let affinity = self.adapters.request_affinity(endpoint, request)?;
        // A continuation must remain on the target that owns its state, even
        // when that target was reached through an error-only fallback pool.
        // The hard allowed set and affinity exclusions still apply below.
        let bound = required.affinity.is_some()
            || affinity
                .as_ref()
                .is_some_and(|a| a.binding.is_some() || a.require_unique_target);
        let mut error_routes =
            error_routes::ErrorRoutes::new(request.route_plan.as_deref().filter(|_| !bound));
        let group = &snapshot.config.models[&request.model];
        let retry = &group.retry;
        let mut excluded = BTreeSet::new();
        let mut attempt_budget = AttemptBudget::default();
        if let Some(affinity) = affinity {
            affinity::exclude_unbound(
                snapshot,
                &request.model,
                endpoint,
                &affinity,
                &mut excluded,
            )?;
        }
        if endpoint == Operation::VideoGenerations {
            self.exclude_unsupported_videos(snapshot, request, &mut excluded)?;
        }
        let mut last_error = ExecutionError::upstream();
        let mut attempts = 0;
        let mut unknown_fallbacks = 0;
        // Every unsuccessful candidate is excluded, including incompatibility
        // and emergency disable. Candidate scanning is bounded independently of
        // upstream attempts, so a local skip cannot exhaust a priority tier.
        for candidate_index in 0..group.deployments.len() {
            if attempts >= retry.max_attempts {
                return Err(last_error);
            }
            if Instant::now() >= deadline {
                return Err(ExecutionError::deadline());
            }
            attempt_budget.exclude_exhausted(snapshot, &request.model, &mut excluded);
            let selection = loop {
                let selection_excluded = error_routes.excluded(&excluded, &group.deployments);
                let result = transport::wait_connected(session.as_deref_mut(), async {
                Ok(self
                    .accounts
                    .select_wait_until(snapshot, endpoint, &required, &selection_excluded, deadline)
                    .instrument(tracing::debug_span!("route_selection", request_id = %ctx.request_id,
                        model = %request.model, revision = %snapshot.config.revision,
                        route_rule = request.route_plan.as_ref().and_then(|plan| plan.rule_id.as_deref())))
                    .await)
            })
            .await
            .map_err(|failure| failure.error)?;
                if result.is_err()
                    && let Some(rule) = error_routes.resume_default()
                {
                    tracing::info!(request_id = %ctx.request_id, model = %request.model,
                        error_rule = %rule.id, revision = %snapshot.config.revision,
                        "designated fallback exhausted; resuming normal candidates");
                    continue;
                }
                break result;
            };
            let mut selection = match selection {
                Ok(selection) => selection,
                Err(error) => {
                    if candidate_index > 0 {
                        return Err(last_error);
                    }
                    return Err(match error {
                        crate::routing::RouteError::CoordinationUnavailable => ExecutionError::new(
                            503,
                            "shared_state_unavailable",
                            "Account coordination is temporarily unavailable",
                        ),
                        crate::routing::RouteError::CircuitOpen => ExecutionError::new(
                            503,
                            "upstream_circuit_open",
                            "Eligible upstreams are waiting for circuit recovery",
                        ),
                        crate::routing::RouteError::Overloaded => ExecutionError::new(
                            429,
                            "account_capacity",
                            "Upstream accounts are at capacity",
                        ),
                        _ => ExecutionError::new(
                            503,
                            "no_eligible_deployment",
                            "No eligible upstream deployment",
                        ),
                    });
                }
            };
            let deployment = &snapshot.config.deployments[&selection.deployment];
            if Instant::now() >= deadline {
                return Err(ExecutionError::deadline());
            }
            let account = &snapshot.config.accounts[&deployment.account];
            // Emergency disable applies to new attempts even for an older pinned snapshot.
            if !self.account_enabled_now(&deployment.account) {
                excluded.insert(selection.deployment.clone());
                continue;
            }
            let provider = &snapshot.config.providers[&account.provider];
            let Some(adapter) = self.adapters.resolve(provider.kind, endpoint) else {
                if attempts == 0 {
                    last_error = ExecutionError::new(
                        501,
                        "adapter_not_available",
                        "Native provider adapter is not available",
                    );
                }
                excluded.insert(selection.deployment.clone());
                continue;
            };
            let mut attempt_request = deployment.image_options.apply(endpoint, request);
            if !deployment.defaults.is_empty() {
                deployment
                    .defaults
                    .apply(endpoint, attempt_request.to_mut());
            }
            let validation = deployment
                .structured_output
                .apply(endpoint, &mut attempt_request)
                .and_then(|()| {
                    deployment
                        .parameter_support
                        .validate_request(endpoint, &attempt_request)
                })
                .and_then(|()| {
                    if endpoint == Operation::Chat {
                        adapter.validate_chat_parameter_mapping(
                            &deployment.chat_parameters,
                            &attempt_request,
                        )
                    } else {
                        Ok(())
                    }
                })
                .and_then(|()| adapter.validate_request(&deployment.model, &attempt_request));
            if let Err(error) = validation {
                let AdapterError::UnsupportedParameter(reason) = error else {
                    return Err(error.into());
                };
                tracing::info!(request_id = %ctx.request_id,
                    deployment = %selection.deployment, account = %deployment.account,
                    provider = %account.provider, operation = endpoint.suffix(),
                    reason, "upstream candidate incompatible; skipped before preparation");
                if attempts == 0 {
                    last_error = AdapterError::UnsupportedParameter(reason).into();
                }
                excluded.insert(selection.deployment.clone());
                continue;
            }
            let target_binding = affinity::binding(snapshot, &selection.deployment, endpoint)?;
            let first_response_deadline = retry
                .first_response_timeout_ms
                .map(|timeout| deadline.min(Instant::now() + Duration::from_millis(timeout)));
            tracing::debug!(request_id = %ctx.request_id, deployment = %selection.deployment,
                first_response_timeout_ms = retry.first_response_timeout_ms,
                "candidate response budget");
            let managed_credential =
                snapshot
                    .credentials
                    .get(&deployment.account)
                    .ok_or_else(|| {
                        ExecutionError::new(
                            503,
                            "credential_unavailable",
                            "Upstream credential is unavailable",
                        )
                        .for_target(
                            snapshot,
                            &selection.deployment,
                            "credential not configured".into(),
                        )
                    })?;
            let credential = transport::wait_first_response(
                first_response_deadline,
                transport::wait_connected(session.as_deref_mut(), async {
                    Ok(managed_credential.token().await)
                }),
            )
            .await;
            let credential = match credential {
                Ok(result) => result.map_err(|cause| {
                    ExecutionError::new(
                        503,
                        "credential_unavailable",
                        "Upstream credential is unavailable",
                    )
                    .for_target(
                        snapshot,
                        &selection.deployment,
                        cause.to_string(),
                    )
                }),
                Err(failure) if failure.error.code == "upstream_first_response_timeout" => {
                    Err(failure.error.for_target(
                        snapshot,
                        &selection.deployment,
                        "credential deadline exceeded".into(),
                    ))
                }
                Err(failure) => return Err(failure.error),
            };
            let credential = match credential {
                Ok(credential) => credential,
                Err(mut error) => {
                    // This target cannot be called without its credential. Count
                    // repeated failures even though inference was not submitted.
                    selection
                        .health
                        .finish(CircuitOutcome::Failure { retry_after: None });
                    attempts += 1;
                    attempt_budget.record(group.strategy, deployment.priority);
                    error.defer_attempt(ctx, &self.config, snapshot, caller, None);
                    last_error = error;
                    if !retry.errors.contains(&RetryError::NetworkError) {
                        return Err(last_error);
                    }
                    exclude_account(snapshot, &deployment.account, &mut excluded);
                    continue;
                }
            };
            if adapter.requires_media_storage(request) && snapshot.media.is_none() {
                return Err(ExecutionError::new(
                    503,
                    "media_storage_not_configured",
                    "Media storage is required for URL image responses",
                ));
            }
            let upstream_endpoint = provider.endpoint(endpoint);
            let preparation_context = PreparationContext {
                caller: &caller.0,
                continuation_keys: snapshot.continuation_keys.clone(),
                target_binding: &target_binding,
                adapter: AdapterContext {
                    base_url: upstream_endpoint.base_url,
                    credential: &credential,
                    upstream_model: &deployment.model,
                    account_options: &account.options,
                },
                credential: managed_credential.clone(),
                // Decoders may retain this for an accepted asynchronous job.
                // Bound preparation externally without shortening that job.
                deadline: deadline.into_std(),
                max_event_bytes: snapshot.config.limits.max_event_bytes,
                max_response_bytes: snapshot.config.limits.max_response_bytes,
            };
            let preparation = if endpoint == Operation::Chat {
                adapter.prepare_mapped_attempt(
                    preparation_context,
                    &attempt_request,
                    &deployment.chat_parameters,
                )
            } else {
                adapter.prepare_attempt(preparation_context, &attempt_request)
            };
            let prepared = match preparation {
                AttemptPreparation::Ready(result) => Ok(result),
                AttemptPreparation::Deferred(operation) => {
                    transport::wait_first_response(
                        first_response_deadline,
                        transport::wait_connected(session.as_deref_mut(), async {
                            Ok(operation.await)
                        }),
                    )
                    .await
                    .map_err(|mut failure| {
                        // Preparation has not submitted inference. A timed-out
                        // media/token dependency must not taint model health.
                        if failure.error.code == "upstream_first_response_timeout" {
                            failure.safe_to_replay = true;
                            failure.health = CircuitOutcome::Ignored;
                        }
                        failure
                    })
                }
            };
            let prepared = match prepared {
                Ok(Err(AdapterError::UnsupportedParameter(reason))) => {
                    tracing::info!(request_id = %ctx.request_id,
                        deployment = %selection.deployment, account = %deployment.account,
                        provider = %account.provider, operation = endpoint.suffix(),
                        reason, "upstream candidate incompatible; skipped before submission");
                    if attempts == 0 {
                        last_error = AdapterError::UnsupportedParameter(reason).into();
                    }
                    excluded.insert(selection.deployment.clone());
                    continue;
                }
                Ok(result) => result.map_err(AttemptFailure::preparation),
                Err(failure) => Err(failure),
            };
            // A preparation that did network work and failed is still bounded
            // by the retry budget; pure incompatibility above is not a retry.
            if prepared.is_ok() && !self.account_enabled_now(&deployment.account) {
                excluded.insert(selection.deployment.clone());
                continue;
            }
            last_error.log_attempt(false);
            attempts += 1;
            attempt_budget.record(group.strategy, deployment.priority);
            let result = match prepared {
                Err(mut failure) => {
                    let reason = failure.error.message.to_owned();
                    failure.error =
                        failure
                            .error
                            .for_target(snapshot, &selection.deployment, reason);
                    failure
                        .error
                        .defer_attempt(ctx, &self.config, snapshot, caller, None);
                    Err(failure)
                }
                Ok(prepared) => {
                    let attempt_id = format!("att_{}", uuid::Uuid::new_v4().simple());
                    let attempt_number = sequence.number.fetch_add(1, Ordering::Relaxed) + 1;
                    let mut accounting = AttemptUsage::begin(
                        self.usage.clone(),
                        UsageRecord {
                            request_id: ctx.request_id.clone(),
                            attempt_id: attempt_id.clone(),
                            caller: caller.to_string(),
                            business: ctx.business.clone(),
                            provider: account.provider.to_string(),
                            account: deployment.account.to_string(),
                            model_alias: request.model.clone(),
                            requested_model: deployment.model.clone(),
                            revision: snapshot.config.revision.clone(),
                            endpoint: endpoint.suffix().into(),
                            attempt_number,
                            subrequest_index: sequence.subrequest_index,
                            retry_reason: (attempts > 1).then(|| last_error.code.to_owned()),
                            started_at_ms: now_ms(),
                            recorded_at_ms: now_ms(),
                            acceptance: "not_submitted".into(),
                            ..Default::default()
                        },
                    );
                    let mut result = self
                        .attempt(
                            session.as_deref_mut(),
                            ctx,
                            snapshot,
                            request.route_plan.as_deref(),
                            &selection.deployment,
                            upstream_endpoint,
                            prepared.decoder,
                            prepared.request,
                            &mut accounting,
                            &mut selection.permit,
                            delivery,
                            deadline,
                            first_response_deadline,
                        )
                        .await;
                    selection.health.finish(match &result {
                        Ok(_) => CircuitOutcome::Success,
                        Err(failure) => failure.health,
                    });
                    accounting.event.status = match &result {
                        Ok(AttemptCompletion::Complete) => {
                            muxwing_core::usage::AttemptStatus::Succeeded
                        }
                        Ok(AttemptCompletion::Partial) => {
                            muxwing_core::usage::AttemptStatus::PartialSuccess
                        }
                        Err(failure) if failure.error.code == "client_disconnected" => {
                            match accounting.event.status {
                                muxwing_core::usage::AttemptStatus::Succeeded
                                | muxwing_core::usage::AttemptStatus::PartialSuccess
                                | muxwing_core::usage::AttemptStatus::Failed => {
                                    accounting.event.status
                                }
                                _ => muxwing_core::usage::AttemptStatus::Interrupted,
                            }
                        }
                        Err(_) => muxwing_core::usage::AttemptStatus::Failed,
                    };
                    accounting.event.error_code = result
                        .as_ref()
                        .err()
                        .map(|failure| failure.error.code.into());
                    if let Err(failure) = &mut result {
                        failure.error.defer_attempt(
                            ctx,
                            &self.config,
                            snapshot,
                            caller,
                            Some(&accounting.event),
                        );
                    } else {
                        tracing::info!(
                            request_id = %ctx.request_id, %attempt_id, %caller,
                            business = ctx.business.as_deref(),
                            deployment = %selection.deployment,

                            account = %deployment.account, provider = %account.provider,
                            revision = %snapshot.config.revision,
                            success = true,
                            upstream_status = accounting.event.upstream_status,

                            input_tokens = accounting.event.usage.input,
                            output_tokens = accounting.event.usage.output,
                            total_tokens = accounting.event.usage.total,
                            "upstream attempt finished"
                        );
                    }
                    drop(accounting);
                    result
                }
            };
            drop(selection.permit);
            match result {
                Ok(_) => {
                    if let Some(task) = &ctx.video_task {
                        ctx.video_target = Some(muxwing_core::protocol::videos::VideoTaskBinding {
                            native_id: task.native_id.clone(),
                            deployment: selection.deployment.clone(),
                            provider: provider.kind,
                            target_binding: target_binding.clone(),
                            seconds: task.video.seconds.clone(),
                            size: task.video.size.clone(),
                            created_at: task.video.created_at,
                        });
                    }
                    return Ok(());
                }
                Err(failure) => {
                    let policy = fallback::FallbackPolicy::new(retry, endpoint);
                    let unknown_failure = matches!(
                        failure.retry_cause,
                        Some(RetryCause::UnknownHttpStatus(_) | RetryCause::UpstreamProtocol)
                    );
                    if attempts == retry.max_attempts
                        || (unknown_failure
                            && unknown_fallbacks >= retry.http_failure.unknown_max_fallbacks)
                        || !policy.allows(&failure, ctx.output_committed, adapter, request)
                    {
                        return Err(failure.error);
                    }
                    unknown_fallbacks += u32::from(unknown_failure);
                    if let Some(RetryCause::Directed(rule)) = &failure.retry_cause {
                        error_routes.enter(rule);
                    }
                    last_error = failure.error;
                    if last_error.code
                        == muxwing_core::providers::UpstreamRejection::AuthenticationFailed.code()
                    {
                        exclude_account(snapshot, &deployment.account, &mut excluded);
                    } else {
                        excluded.insert(selection.deployment);
                    }
                    // This request never selects an excluded target again. Its
                    // Retry-After belongs to that target's circuit, not to the
                    // next eligible target. Attempts and the total deadline
                    // bound amplification without delaying healthy fallbacks.
                }
            }
        }
        Err(last_error)
    }
}

struct AttemptFailure {
    error: ExecutionError,
    safe_to_replay: bool,
    retry_cause: Option<RetryCause>,
    health: CircuitOutcome,
}

enum RetryCause {
    Directed(Arc<muxwing_config::routing::CompiledErrorRoute>),
    HttpStatus(u16),
    UnknownHttpStatus(u16),
    UpstreamProtocol,
    Error(RetryError),
}

/// A known credential failure must not retry another deployment with the same key.
/// This exclusion belongs to this request; it never permanently disables an account.
fn exclude_account(
    snapshot: &Snapshot,
    account: &AccountId,
    excluded: &mut BTreeSet<DeploymentId>,
) {
    excluded.extend(
        snapshot
            .config
            .deployments
            .iter()
            .filter(|(_, deployment)| &deployment.account == account)
            .map(|(id, _)| id.clone()),
    );
}
impl AttemptFailure {
    /// A received response violates the protocol before usable output. It does
    /// not prove inference was rejected, so ordinary replay protections apply.
    fn upstream_protocol() -> Self {
        Self {
            error: ExecutionError::protocol(),
            safe_to_replay: false,
            retry_cause: Some(RetryCause::UpstreamProtocol),
            health: CircuitOutcome::UpstreamRejected { retry_after: None },
        }
    }
    fn decode(error: AdapterError, upstream_failed: bool) -> Self {
        if matches!(error, AdapterError::BufferCapacity) {
            return Self::capacity(error.into());
        }
        if matches!(error, AdapterError::ImageGenerationRejected) {
            return Self {
                error: error.into(),
                safe_to_replay: false,
                retry_cause: None,
                health: CircuitOutcome::Ignored,
            };
        }
        if !upstream_failed
            && matches!(
                error,
                AdapterError::InvalidResponse
                    | AdapterError::InvalidEvent
                    | AdapterError::MissingTerminal
                    | AdapterError::AfterTerminal
            )
        {
            Self::upstream_protocol()
        } else {
            // Semantic error/refusal envelopes and local framing/size limits
            // must not become automatic retries merely because decoding failed.
            Self::protocol()
        }
    }
    fn capacity(error: ExecutionError) -> Self {
        Self {
            error,
            safe_to_replay: false,
            retry_cause: None,
            health: CircuitOutcome::Ignored,
        }
    }
    fn preparation(error: AdapterError) -> Self {
        // No inference has been submitted. Transient staging/token failures may
        // use the same configured fallback policy as a failed connection.
        let retry_cause = matches!(error, AdapterError::UpstreamUnavailable)
            .then_some(RetryCause::Error(RetryError::NetworkError));
        Self {
            error: ExecutionError::from(error),
            safe_to_replay: true,
            retry_cause,
            health: CircuitOutcome::Ignored,
        }
    }
    fn deadline() -> Self {
        Self {
            error: ExecutionError::deadline(),
            safe_to_replay: false,
            retry_cause: None,
            health: CircuitOutcome::Ignored,
        }
    }
    fn first_response_timeout() -> Self {
        Self {
            error: ExecutionError::new(
                504,
                "upstream_first_response_timeout",
                "Timed out waiting for a usable upstream response",
            ),
            safe_to_replay: false,
            retry_cause: Some(RetryCause::Error(RetryError::NetworkError)),
            health: CircuitOutcome::Failure { retry_after: None },
        }
    }
    fn connect() -> Self {
        Self {
            error: ExecutionError::upstream(),
            safe_to_replay: true,
            retry_cause: Some(RetryCause::Error(RetryError::ConnectError)),
            health: CircuitOutcome::Failure { retry_after: None },
        }
    }
    fn connect_timeout() -> Self {
        Self {
            error: ExecutionError::new(
                504,
                "upstream_connect_timeout",
                "Upstream connection timed out",
            ),
            ..Self::connect()
        }
    }
    fn connect_transport(error: Box<pingora::Error>) -> Self {
        let mut failure = Self::transport(error);
        failure.safe_to_replay = true;
        failure.retry_cause = Some(RetryCause::Error(RetryError::ConnectError));
        failure
    }
    #[allow(clippy::boxed_local)] // Accept Pingora's boxed error directly in map_err.
    fn transport(error: Box<pingora::Error>) -> Self {
        use pingora::ErrorType;
        let mapped = match error.etype {
            ErrorType::ConnectTimedout | ErrorType::TLSHandshakeTimedout => ExecutionError::new(
                504,
                "upstream_connect_timeout",
                "Upstream connection timed out",
            ),
            ErrorType::ReadTimedout => ExecutionError::new(
                504,
                "upstream_read_timeout",
                "Timed out waiting for upstream response",
            ),
            ErrorType::WriteTimedout => ExecutionError::new(
                504,
                "upstream_write_timeout",
                "Timed out sending request to upstream",
            ),
            _ => ExecutionError::upstream(),
        };
        Self {
            error: mapped,
            safe_to_replay: false,
            retry_cause: Some(RetryCause::Error(RetryError::NetworkError)),
            health: CircuitOutcome::Failure { retry_after: None },
        }
    }
    fn downstream(_: Box<pingora::Error>) -> Self {
        Self {
            error: ExecutionError::CLIENT_DISCONNECTED,
            safe_to_replay: false,
            retry_cause: None,
            health: CircuitOutcome::Ignored,
        }
    }
    fn protocol() -> Self {
        Self {
            error: ExecutionError::protocol(),
            safe_to_replay: false,
            retry_cause: None,
            health: CircuitOutcome::Failure { retry_after: None },
        }
    }
}
