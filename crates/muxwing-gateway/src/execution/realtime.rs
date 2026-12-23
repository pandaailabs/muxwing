use super::{ExecutionEngine, ExecutionError};
use crate::{
    context::RequestContext,
    routing::{AttemptBudget, CircuitOutcome, CircuitPermit},
    websocket::DownstreamSocket,
};
use bytes::Bytes;
use muxwing_config::{Caller, RetryError, Snapshot};
use muxwing_core::{
    domain::{Capability, DeploymentId, RouteRequirements},
    protocol::realtime::{
        ClientAction, ClientEvent, RealtimeError, ServerEvent, ServerEventKind,
        TranscriptionSession,
    },
    providers::{
        AdapterContext, AdapterError, Operation, ResponseMetadata,
        realtime::{
            ConnectError, RealtimeAcknowledgement, RealtimeContext, RealtimeContinuation,
            RealtimeSession,
            native::{NativeContext, NativeTranscriptionSession},
        },
    },
    usage::{AttemptStatus, AttemptUsage, UsageRecord, now_ms},
};
use pingora::prelude::Session;
use std::{
    collections::{BTreeSet, VecDeque},
    sync::Arc,
    time::Duration,
};
use tokio::time::{Instant, timeout_at};
use tungstenite::Message;

use super::websocket_connector as connector;
mod failure;
mod native_relay;
mod relay;
use failure::{ConnectionFailure, http_rejection_health, upstream_health};

enum Upstream {
    Compatible(Box<dyn RealtimeSession>),
    Native(Box<dyn NativeTranscriptionSession>),
}

impl Upstream {
    fn metadata(&self) -> &ResponseMetadata {
        match self {
            Self::Compatible(session) => session.metadata(),
            Self::Native(session) => session.metadata(),
        }
    }
    fn upstream_status(&self) -> Option<u16> {
        match self {
            Self::Compatible(session) => session.upstream_status(),
            Self::Native(session) => session.upstream_status(),
        }
    }
    fn upstream_request_id(&self) -> Option<&str> {
        match self {
            Self::Compatible(session) => session.upstream_request_id(),
            Self::Native(session) => session.upstream_request_id(),
        }
    }
    fn has_pending_audio(&self) -> bool {
        match self {
            Self::Compatible(session) => session.has_pending_audio(),
            Self::Native(session) => session.has_pending_audio(),
        }
    }
    async fn close(&mut self) -> Result<(), AdapterError> {
        match self {
            Self::Compatible(session) => session.close().await,
            Self::Native(session) => session.close().await,
        }
    }
    fn compatible(&mut self) -> &mut dyn RealtimeSession {
        match self {
            Self::Compatible(session) => session.as_mut(),
            Self::Native(_) => unreachable!("native transcription uses its own relay"),
        }
    }
    fn native(&mut self) -> Result<&mut dyn NativeTranscriptionSession, ExecutionError> {
        match self {
            Self::Native(session) => Ok(session.as_mut()),
            Self::Compatible(_) => Err(ExecutionError::protocol()),
        }
    }
}

struct ActiveSession {
    upstream: Upstream,
    accounting: AttemptUsage,
    _permit: crate::routing::AccountPermit,
    deployment: DeploymentId,
    health: CircuitPermit,
    health_established: bool,
    health_result: CircuitOutcome,
}

impl ActiveSession {
    fn observe(&mut self) {
        self.accounting.observe(self.upstream.metadata());
        self.accounting.event.upstream_status = self.upstream.upstream_status();
        self.accounting.event.upstream_request_id =
            self.upstream.upstream_request_id().map(str::to_owned);
        if self
            .upstream
            .upstream_status()
            .is_some_and(|status| status < 400)
            && !self.upstream.metadata().failed
        {
            self.accounting.event.acceptance = "accepted".into();
            if !self.health_established {
                self.health.established();
                self.health_established = true;
            }
        }
    }
}

impl Drop for ActiveSession {
    fn drop(&mut self) {
        let event = &self.accounting.event;
        let outcome = match event.status {
            AttemptStatus::Succeeded if self.health_established => CircuitOutcome::Success,
            _ => self.health_result,
        };
        self.health.finish(outcome);
    }
}

struct ConnectionPlan {
    state: TranscriptionSession,
    initial_event: ClientEvent,
    continuation: Option<RealtimeContinuation>,
    affinity: Option<DeploymentId>,
    attempts: u32,
    native: bool,
    initial_retry: Option<InitialRetry>,
}

struct InitialRetry {
    deadline: Instant,
    excluded: BTreeSet<DeploymentId>,
    attempt_budget: AttemptBudget,
    reason: Option<&'static str>,
    unknown_fallbacks: u32,
}

#[derive(Default)]
struct EarlyInput {
    events: VecDeque<Bytes>,
    bytes: usize,
}

impl EarlyInput {
    async fn resume(
        &mut self,
        plan: &mut ConnectionPlan,
        session: &mut Session,
        socket: &mut DownstreamSocket,
        snapshot: &Snapshot,
        deadline: Instant,
    ) -> Result<bool, ExecutionError> {
        while self.wait(session, socket, snapshot, deadline).await? {
            let Some(event) = self
                .events
                .front()
                .and_then(|bytes| ClientEvent::parse(bytes).ok())
            else {
                return Ok(true);
            };
            let ClientAction::SessionUpdate {
                session: update, ..
            } = &event.action
            else {
                return Ok(true);
            };
            // The previous RPC has ended. Apply this update before opening its
            // replacement, preserving provider validation in connect().
            self.bytes -= self.events.pop_front().unwrap().len();
            let candidate = plan.state.updated(update).and_then(|state| {
                if state.model() != plan.state.model() {
                    Err(AdapterError::UnsupportedParameter(
                        "changing the routed model requires a new realtime connection",
                    ))
                } else {
                    Ok(state)
                }
            });
            match candidate {
                Ok(state) => {
                    plan.state = state;
                    plan.initial_event = event;
                    plan.continuation
                        .as_mut()
                        .expect("resuming a completed native RPC")
                        .acknowledgement = RealtimeAcknowledgement::SessionUpdated;
                    return Ok(true);
                }
                Err(error) => {
                    send_event(
                        session,
                        socket,
                        ServerEventKind::Error {
                            error: wire_error(&error.into(), event.event_id),
                        },
                        deadline,
                    )
                    .await?;
                }
            }
        }
        Ok(false)
    }

    async fn wait(
        &mut self,
        session: &mut Session,
        socket: &mut DownstreamSocket,
        snapshot: &Snapshot,
        deadline: Instant,
    ) -> Result<bool, ExecutionError> {
        while self.events.is_empty() {
            let message = timeout_at(deadline, socket.receive(session))
                .await
                .map_err(|_| {
                    ExecutionError::new(
                        408,
                        "realtime_idle_timeout",
                        "Realtime session was idle too long",
                    )
                })?
                .map_err(|_| disconnected())?;
            match message {
                Some(Message::Text(text)) => self.push(text.into(), snapshot)?,
                Some(Message::Close(frame)) => {
                    return if frame.is_none_or(|frame| {
                        frame.code == tungstenite::protocol::frame::coding::CloseCode::Normal
                    }) {
                        Ok(false)
                    } else {
                        Err(disconnected())
                    };
                }
                Some(Message::Ping(_) | Message::Pong(_)) => (),
                _ => return Err(disconnected()),
            }
            tokio::task::consume_budget().await;
        }
        Ok(true)
    }

    fn push(&mut self, bytes: Bytes, snapshot: &Snapshot) -> Result<(), ExecutionError> {
        let limits = &snapshot.config.limits.realtime;
        if bytes.len() > limits.max_audio_buffer_bytes.saturating_sub(self.bytes)
            || self.events.len() >= limits.max_pending_items
        {
            return Err(ExecutionError::new(
                413,
                "realtime_buffer_full",
                "Realtime pending input buffer is full",
            ));
        }
        self.bytes += bytes.len();
        self.events.push_back(bytes);
        Ok(())
    }
}

impl ExecutionEngine {
    pub async fn execute_realtime(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        snapshot: Arc<Snapshot>,
        caller: &Caller,
    ) -> Result<(), ExecutionError> {
        self.accounts.retire_removed(&self.config.snapshot());
        let limits = &snapshot.config.limits;
        let deadline = Instant::now() + Duration::from_millis(limits.realtime.max_session_ms);
        let mut socket = timeout_at(
            deadline.min(Instant::now() + Duration::from_millis(limits.response_write_timeout_ms)),
            DownstreamSocket::accept(session, ctx, limits.max_event_bytes),
        )
        .await
        .map_err(|_| ExecutionError::deadline())?
        .map_err(|_| {
            ExecutionError::new(
                400,
                "invalid_websocket_upgrade",
                "Invalid WebSocket upgrade",
            )
        })?;
        let state = TranscriptionSession::new(
            format!("sess_{}", uuid::Uuid::new_v4().simple()),
            now_ms().saturating_add(limits.realtime.max_session_ms) / 1000,
        );
        let result = self
            .realtime_session(
                session,
                ctx,
                &snapshot,
                caller,
                &mut socket,
                state,
                deadline,
            )
            .await;
        if let Err(error) = &result {
            let write_deadline =
                Instant::now() + Duration::from_millis(limits.response_write_timeout_ms);
            let _ = send_event(
                session,
                &mut socket,
                ServerEventKind::Error {
                    error: wire_error(error, None),
                },
                write_deadline,
            )
            .await;
            let _ = timeout_at(write_deadline, socket.send(session, Message::Close(None))).await;
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn realtime_session(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        snapshot: &Arc<Snapshot>,
        caller: &Caller,
        socket: &mut DownstreamSocket,
        state: TranscriptionSession,
        deadline: Instant,
    ) -> Result<(), ExecutionError> {
        let init_deadline = deadline.min(
            Instant::now()
                + Duration::from_millis(snapshot.config.limits.realtime.initialization_timeout_ms),
        );
        send_event(
            session,
            socket,
            ServerEventKind::SessionCreated {
                session: Box::new(state.clone()),
            },
            init_deadline,
        )
        .await?;
        let (state, initial_event) = loop {
            let message = timeout_at(init_deadline, socket.receive(session))
                .await
                .map_err(|_| {
                    ExecutionError::new(
                        408,
                        "realtime_initialization_timeout",
                        "Realtime session configuration timed out",
                    )
                })?
                .map_err(|_| disconnected())?;
            let bytes = match message {
                None | Some(Message::Close(_)) => return Ok(()),
                Some(Message::Ping(_) | Message::Pong(_)) => continue,
                Some(Message::Text(text)) => Bytes::from(text),
                _ => {
                    send_event(
                        session,
                        socket,
                        ServerEventKind::Error {
                            error: wire_error(
                                &ExecutionError::new(
                                    400,
                                    "invalid_event",
                                    "Realtime events must be JSON text",
                                ),
                                None,
                            ),
                        },
                        init_deadline,
                    )
                    .await?;
                    continue;
                }
            };
            let candidate = (|| {
                let event = ClientEvent::parse(&bytes)?;
                let ClientAction::SessionUpdate {
                    session: update, ..
                } = &event.action
                else {
                    return Err(AdapterError::InvalidEvent);
                };
                let state = state.updated(update)?;
                if state.model().is_none() {
                    return Err(AdapterError::UnsupportedParameter(
                        "session.update must select a transcription model",
                    ));
                }
                Ok((state, event))
            })();
            match candidate {
                Ok((state, event)) => {
                    let model = state.model().unwrap();
                    if !snapshot.model_allowed(caller, model) {
                        send_event(
                            session,
                            socket,
                            ServerEventKind::Error {
                                error: wire_error(
                                    &ExecutionError::new(404, "model_not_found", "Model not found"),
                                    event.event_id.clone(),
                                ),
                            },
                            init_deadline,
                        )
                        .await?;
                    } else {
                        break (state, event);
                    }
                }
                Err(error) => {
                    send_event(
                        session,
                        socket,
                        ServerEventKind::Error {
                            error: wire_error(&error.into(), event_id(&bytes)),
                        },
                        init_deadline,
                    )
                    .await?
                }
            }
        };
        ctx.model = state.model().unwrap().into();
        let mut early = EarlyInput::default();
        let mut plan = ConnectionPlan {
            native: state.config.audio.input.turn_detection.is_some(),
            state,
            initial_event,
            continuation: None,
            affinity: None,
            attempts: 0,
            initial_retry: None,
        };
        loop {
            let mut active = self
                .connect_realtime(
                    session, ctx, snapshot, caller, socket, &mut plan, &mut early, deadline,
                )
                .await?;
            if matches!(active.upstream, Upstream::Native(_)) {
                return native_relay::run(
                    self, session, ctx, snapshot, caller, socket, active, &mut plan, &mut early,
                    deadline,
                )
                .await;
            }
            let result = relay::run(
                session,
                socket,
                &mut active,
                &mut early,
                snapshot,
                &ctx.model,
                deadline,
            )
            .await;
            active.observe();
            if let Err(error) = &result {
                active.accounting.event.error_code = Some(error.code.into());
            }
            let _ = timeout_at(
                deadline.min(
                    Instant::now()
                        + Duration::from_millis(snapshot.config.limits.response_write_timeout_ms),
                ),
                active.upstream.close(),
            )
            .await;
            match result? {
                None => return Ok(()),
                Some(restart) => {
                    let wait_for_input = matches!(
                        restart.continuation.acknowledgement,
                        RealtimeAcknowledgement::InputCommitted
                    );
                    plan.affinity = Some(active.deployment.clone());
                    plan.state = *restart.session;
                    plan.initial_event = restart.trigger;
                    plan.continuation = Some(restart.continuation);
                    // Release the old account permit and finalize its ledger row
                    // before selecting/connecting the next native attempt.
                    drop(active);
                    if wait_for_input {
                        let idle = Duration::from_millis(
                            snapshot.config.models[&ctx.model]
                                .retry
                                .read_idle_timeout_ms,
                        );
                        let idle_deadline = deadline.min(Instant::now() + idle);
                        if !early
                            .resume(&mut plan, session, socket, snapshot, idle_deadline)
                            .await?
                        {
                            return Ok(());
                        }
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn connect_realtime(
        &self,
        session: &mut Session,
        ctx: &RequestContext,
        snapshot: &Arc<Snapshot>,
        caller: &Caller,
        socket: &mut DownstreamSocket,
        plan: &mut ConnectionPlan,
        early: &mut EarlyInput,
        session_deadline: Instant,
    ) -> Result<ActiveSession, ExecutionError> {
        let required = RouteRequirements {
            model: ctx.model.clone(),
            capabilities: BTreeSet::from([Capability::Realtime]),
            affinity: plan.affinity.clone(),
            route_plan: None,
        };
        let group = &snapshot.config.models[&ctx.model];
        let retry = &group.retry;
        let fresh_deadline = session_deadline.min(
            Instant::now()
                + Duration::from_millis(
                    retry
                        .total_timeout_ms
                        .min(snapshot.config.limits.realtime.max_session_ms),
                ),
        );
        let initial_native = plan.native && plan.affinity.is_none();
        let deadline = if initial_native {
            plan.initial_retry
                .get_or_insert_with(|| InitialRetry {
                    deadline: fresh_deadline,
                    excluded: BTreeSet::new(),
                    attempt_budget: AttemptBudget::default(),
                    reason: None,
                    unknown_fallbacks: 0,
                })
                .deadline
        } else {
            fresh_deadline
        };
        let available_attempts = if initial_native {
            retry.max_attempts.saturating_sub(plan.attempts)
        } else {
            retry.max_attempts
        };
        let mut excluded = if initial_native {
            plan.initial_retry.as_ref().unwrap().excluded.clone()
        } else {
            BTreeSet::new()
        };
        let mut attempt_budget = if initial_native {
            plan.initial_retry.as_ref().unwrap().attempt_budget.clone()
        } else {
            AttemptBudget::default()
        };
        let mut unknown_fallbacks = if initial_native {
            plan.initial_retry.as_ref().unwrap().unknown_fallbacks
        } else {
            0
        };
        if initial_native && plan.initial_retry.as_ref().unwrap().reason.is_some() {
            // Once public VAD/native turns exist, the replacement must keep the
            // typed transcription boundary rather than switch to a WS relay.
            excluded.extend(
                snapshot
                    .config
                    .deployments
                    .iter()
                    .filter_map(|(id, deployment)| {
                        let account = &snapshot.config.accounts[&deployment.account];
                        let provider = &snapshot.config.providers[&account.provider];
                        self.adapters
                            .realtime(provider.kind)
                            .and_then(|adapter| adapter.native_transcription())
                            .is_none()
                            .then(|| id.clone())
                    }),
            );
        }
        let mut last = ExecutionError::upstream();
        for index in 0..available_attempts {
            if plan.attempts >= snapshot.config.limits.realtime.max_session_connections {
                return Err(ExecutionError::new(
                    429,
                    "realtime_connection_limit",
                    "Realtime session connection limit reached",
                ));
            }
            if Instant::now() >= deadline {
                return Err(ExecutionError::deadline());
            }
            attempt_budget.exclude_exhausted(snapshot, &ctx.model, &mut excluded);
            let mut selection = self
                .accounts
                .select_shared(
                    snapshot,
                    Operation::Realtime,
                    &required,
                    &excluded,
                    Instant::now()
                        + Duration::from_millis(snapshot.config.limits.realtime.max_session_ms),
                )
                .await
                .map_err(|error| {
                    if index > 0 {
                        return std::mem::replace(&mut last, ExecutionError::upstream());
                    }
                    match error {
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
                    }
                })?;
            let deployment = &snapshot.config.deployments[&selection.deployment];
            attempt_budget.record(group.strategy, deployment.priority);
            if initial_native {
                plan.initial_retry.as_mut().unwrap().attempt_budget = attempt_budget.clone();
            }
            let account = &snapshot.config.accounts[&deployment.account];
            excluded.insert(selection.deployment.clone());
            if !self.account_enabled_now(&deployment.account) {
                continue;
            }
            let provider = &snapshot.config.providers[&account.provider];
            let adapter = self.adapters.realtime(provider.kind).ok_or_else(|| {
                ExecutionError::new(
                    501,
                    "adapter_not_available",
                    "Realtime provider adapter is not available",
                )
            })?;
            let endpoint = provider.endpoint(Operation::Realtime);
            let managed = snapshot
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
            let connect_deadline = deadline.min(
                Instant::now()
                    + Duration::from_millis(
                        retry
                            .connect_timeout_ms
                            .min(snapshot.config.limits.realtime.max_session_ms),
                    ),
            );
            let token = match receive_while_connecting(
                session,
                socket,
                early,
                snapshot,
                timeout_at(connect_deadline, managed.token()),
            )
            .await?
            {
                Ok(Ok(token)) => token,
                failure => {
                    let reason = match failure {
                        Ok(Err(e)) => e.to_string(),
                        Err(_) => "credential deadline exceeded".into(),
                        Ok(Ok(_)) => unreachable!(),
                    };
                    selection
                        .health
                        .finish(CircuitOutcome::Failure { retry_after: None });
                    last = ExecutionError::new(
                        503,
                        "credential_unavailable",
                        "Upstream credential is unavailable",
                    )
                    .for_target(snapshot, &selection.deployment, reason);
                    last.defer_attempt(ctx, &self.config, snapshot, &caller.id, None);
                    if !retry.errors.contains(&RetryError::NetworkError) {
                        return Err(last);
                    }
                    excluded.extend(
                        snapshot
                            .config
                            .deployments
                            .iter()
                            .filter(|(_, candidate)| candidate.account == deployment.account)
                            .map(|(id, _)| id.clone()),
                    );
                    continue;
                }
            };
            if !self.account_enabled_now(&deployment.account) {
                continue;
            }
            last.log_attempt(false);
            plan.attempts += 1;
            let mut accounting = AttemptUsage::begin(
                self.usage.clone(),
                UsageRecord {
                    request_id: ctx.request_id.clone(),
                    attempt_id: format!("att_{}", uuid::Uuid::new_v4().simple()),
                    caller: caller.id.to_string(),
                    provider: account.provider.to_string(),
                    account: deployment.account.to_string(),
                    model_alias: ctx.model.clone(),
                    requested_model: deployment.model.clone(),
                    revision: snapshot.config.revision.clone(),
                    endpoint: Operation::Realtime.suffix().into(),
                    attempt_number: plan.attempts,
                    retry_reason: if index > 0 {
                        Some(last.code.to_owned())
                    } else {
                        plan.initial_retry
                            .as_ref()
                            .and_then(|retry| retry.reason)
                            .map(str::to_owned)
                            .or_else(|| {
                                plan.continuation.as_ref().map(|continuation| {
                                    continuation.acknowledgement.reason().into()
                                })
                            })
                    },
                    started_at_ms: now_ms(),
                    recorded_at_ms: now_ms(),
                    acceptance: "not_submitted".into(),
                    ..Default::default()
                },
            );
            let transport = Arc::new(connector::Connector {
                transport: self.realtime_transport.clone(),
                endpoint: endpoint.base_url.clone(),
                access_headers: managed.headers_for(endpoint.base_url).cloned(),
                discovery: endpoint
                    .discovery
                    .map(|key| snapshot.discovery.get(key).cloned().unwrap_or_default()),
                retry: retry.clone(),
                max_event_bytes: snapshot.config.limits.max_event_bytes,
            });
            let connect = async {
                let context = AdapterContext {
                    base_url: endpoint.base_url,
                    credential: &token,
                    upstream_model: &deployment.model,
                    account_options: &account.options,
                };
                if plan.native
                    && let Some(native) = adapter.native_transcription()
                {
                    if let ClientAction::SessionUpdate { extensions, .. } =
                        &plan.initial_event.action
                        && !extensions.is_empty()
                    {
                        return Err(AdapterError::InvalidEvent.into());
                    }
                    // VAD owns public turns; the vendor sees only its recognition settings.
                    if let Some(vad) = &plan.state.config.audio.input.turn_detection {
                        vad.resolve_transcription()?;
                    }
                    let mut state = plan.state.clone();
                    state.config.audio.input.turn_detection = None;
                    native
                        .connect_native(
                            NativeContext {
                                adapter: context,
                                session: &state,
                                limits: &snapshot.config.limits.realtime,
                            },
                            transport,
                        )
                        .await
                        .map(Upstream::Native)
                } else {
                    adapter
                        .connect(
                            RealtimeContext {
                                adapter: context,
                                session: &plan.state,
                                initial_event: &plan.initial_event,
                                limits: &snapshot.config.limits.realtime,
                                continuation: plan.continuation.as_ref(),
                            },
                            transport,
                        )
                        .await
                        .map(Upstream::Compatible)
                }
            };
            let connected = receive_while_connecting(
                session,
                socket,
                early,
                snapshot,
                timeout_at(connect_deadline, connect),
            )
            .await?;
            let result = connected.unwrap_or(Err(ConnectError::Transport));
            match result {
                Ok(upstream) => {
                    if initial_native && matches!(upstream, Upstream::Native(_)) {
                        plan.initial_retry.as_mut().unwrap().excluded = excluded;
                    }
                    accounting.event.acceptance = if upstream.upstream_status().is_some() {
                        "accepted"
                    } else {
                        "unknown"
                    }
                    .into();
                    accounting.event.upstream_status = upstream.upstream_status();
                    accounting.event.upstream_request_id =
                        upstream.upstream_request_id().map(str::to_owned);
                    accounting.observe(upstream.metadata());
                    let mut active = ActiveSession {
                        upstream,
                        accounting,
                        _permit: selection.permit,
                        deployment: selection.deployment,
                        health: selection.health,
                        health_established: false,
                        health_result: CircuitOutcome::Ignored,
                    };
                    // A WebSocket handshake is already confirmed here. Google's
                    // lazy gRPC session has no upstream status until actual I/O.
                    active.observe();
                    return Ok(active);
                }
                Err(error) => {
                    let failure = ConnectionFailure::classify(&error, retry);
                    let retryable =
                        failure.allows(retry, unknown_fallbacks, plan.affinity.is_some());
                    selection.health.finish(failure.health);
                    let authentication_failed = failure.authentication;
                    if authentication_failed {
                        excluded.extend(
                            snapshot
                                .config
                                .deployments
                                .iter()
                                .filter(|(_, candidate)| candidate.account == deployment.account)
                                .map(|(id, _)| id.clone()),
                        );
                    }
                    // A bound rotation may reconnect to the same target and must
                    // respect its delay. Independent fallback has no such wait.
                    let delay = if plan.affinity.is_some() {
                        match &error {
                            ConnectError::Rejected { retry_after, .. } => *retry_after,
                            _ => None,
                        }
                        .unwrap_or(Duration::from_millis(retry.backoff_ms))
                    } else {
                        Duration::ZERO
                    };
                    accounting.event.status = AttemptStatus::Failed;
                    accounting.event.acceptance = "unknown".into();
                    let mut diagnostic = super::errors::UpstreamDiagnostic::attempt(
                        &accounting.event,
                        &selection.deployment,
                    );
                    if let ConnectError::Rejected {
                        status,
                        facts,
                        message,
                        ..
                    } = &error
                    {
                        let empty = http::HeaderMap::new();
                        let headers = managed.headers_for(endpoint.base_url).unwrap_or(&empty);
                        let clean = |text: &str| {
                            super::errors::redact(
                                &text.replace(token.expose(), "[redacted]"),
                                headers,
                                2048,
                            )
                        };
                        diagnostic.message = message.as_deref().map(clean);
                        accounting.event.upstream_status = Some(*status);
                        accounting.event.acceptance = "rejected".into();
                        diagnostic.upstream_status = Some(*status);
                        diagnostic.code = facts.code.as_deref().map(clean);
                    }
                    last = match error {
                        _ if authentication_failed => {
                            muxwing_core::providers::UpstreamRejection::AuthenticationFailed.into()
                        }
                        ConnectError::Adapter(error) => error.into(),
                        ConnectError::Rejected { status: 429, .. } => ExecutionError::new(
                            429,
                            "upstream_rejected",
                            "Upstream rejected the realtime session",
                        ),
                        _ => ExecutionError::upstream(),
                    };
                    last.upstream = Some(Box::new(diagnostic));
                    last.defer_attempt(
                        ctx,
                        &self.config,
                        snapshot,
                        &caller.id,
                        Some(&accounting.event),
                    );
                    accounting.event.error_code = Some(last.code.into());
                    drop(accounting);
                    drop(selection.permit);
                    if !retryable
                        || index + 1 == available_attempts
                        || deadline.saturating_duration_since(Instant::now()) <= delay
                    {
                        return Err(last);
                    }
                    unknown_fallbacks += u32::from(failure.unknown);
                    if initial_native {
                        plan.initial_retry.as_mut().unwrap().unknown_fallbacks = unknown_fallbacks;
                    }
                    // A client-requested rotation keeps its deployment affinity.
                    // The replacement handshake has received no audio, so a
                    // transient rejection may retry that same deployment.
                    if let Some(bound) = &plan.affinity {
                        excluded.remove(bound);
                    }
                    if !delay.is_zero() {
                        receive_while_connecting(
                            session,
                            socket,
                            early,
                            snapshot,
                            tokio::time::sleep(delay),
                        )
                        .await?;
                    }
                }
            }
        }
        Err(last)
    }
}

async fn receive_while_connecting<T>(
    session: &mut Session,
    socket: &mut DownstreamSocket,
    early: &mut EarlyInput,
    snapshot: &Snapshot,
    future: impl std::future::Future<Output = T>,
) -> Result<T, ExecutionError> {
    tokio::pin!(future);
    loop {
        tokio::select! {
            biased;
            result = &mut future => return Ok(result),
            message = socket.receive(session) => match message.map_err(|_|disconnected())? {
                Some(Message::Text(text)) => {
                    early.push(text.into(), snapshot)?;
                },
                Some(Message::Ping(_) | Message::Pong(_)) => (),
                _ => return Err(disconnected()),
            },
        }
    }
}

fn disconnected() -> ExecutionError {
    ExecutionError::CLIENT_DISCONNECTED
}

fn event_id(bytes: &[u8]) -> Option<String> {
    serde_json::from_slice::<serde_json::Value>(bytes)
        .ok()?
        .get("event_id")?
        .as_str()
        .filter(|id| id.chars().count() <= 512)
        .map(str::to_owned)
}

fn wire_error(error: &ExecutionError, event_id: Option<String>) -> RealtimeError {
    RealtimeError {
        kind: if error.status < 500 {
            "invalid_request_error"
        } else {
            "server_error"
        },
        code: error.code,
        message: error.message,
        param: None,
        event_id,
    }
}

async fn send_event(
    session: &mut Session,
    socket: &mut DownstreamSocket,
    event: ServerEventKind,
    deadline: Instant,
) -> Result<(), ExecutionError> {
    let text = serde_json::to_string(&ServerEvent {
        event_id: format!("event_{}", uuid::Uuid::new_v4().simple()),
        event,
    })
    .map_err(|_| ExecutionError::protocol())?;
    timeout_at(deadline, socket.send(session, Message::Text(text.into())))
        .await
        .map_err(|_| ExecutionError::deadline())?
        .map_err(|_| disconnected())
}
