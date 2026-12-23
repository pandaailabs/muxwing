//! Public VAD and transcription items survive native RPC boundaries.
use super::{
    ActiveSession, ConnectionPlan, EarlyInput, ExecutionEngine, ExecutionError, disconnected,
    event_id, receive_while_connecting, send_event, wire_error,
};
use crate::{
    context::RequestContext,
    native_transcription::{NativeCommand, NativeInput, NativeObservation, NativeScheduler},
    websocket::{DownstreamSocket, SocketError},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use muxwing_config::{Caller, Snapshot};
use muxwing_core::{
    protocol::realtime::{ClientAction, ClientEvent, ServerEventKind, TranscriptionSession},
    providers::{
        AdapterError,
        realtime::{
            VadEngineKind,
            native::{NativeInitialization, NativeOutput},
        },
    },
    usage::AttemptStatus,
};
use pingora::prelude::Session;
use std::{sync::Arc, time::Duration};
use tokio::time::{Instant, timeout_at};
use tungstenite::Message;

const INITIAL_HANDSHAKE_FAILURE: &str = "realtime_initial_handshake_failed";

enum Incoming {
    Client(Result<Option<Message>, SocketError>),
    Native(Result<Option<NativeOutput>, AdapterError>),
    Rotate,
}

struct Frontend {
    input: NativeInput,
    scheduler: NativeScheduler,
    acknowledge: bool,
    rotate_deadline: Option<Instant>,
}

struct InitialDeadline {
    expires: Instant,
    progress: Arc<NativeInitialization>,
}

fn initial_deadline(
    active: &Option<ActiveSession>,
    plan: &ConnectionPlan,
) -> Option<InitialDeadline> {
    if plan.affinity.is_some() {
        return None;
    }
    let retry = plan.initial_retry.as_ref()?;
    let super::Upstream::Native(native) = &active.as_ref()?.upstream else {
        return None;
    };
    let progress = native.initialization()?;
    progress.is_pending().then_some(InitialDeadline {
        expires: retry.deadline,
        progress,
    })
}

async fn initial_expiry(initial: Option<InitialDeadline>) {
    if let Some(initial) = initial {
        tokio::time::sleep_until(initial.expires).await;
        if initial.progress.is_pending() {
            return;
        }
    }
    // An established connection keeps the same in-flight append/receive future.
    // Its normal write, idle and session deadlines remain in effect.
    std::future::pending::<()>().await;
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run(
    engine: &ExecutionEngine,
    session: &mut Session,
    ctx: &RequestContext,
    snapshot: &Arc<Snapshot>,
    caller: &Caller,
    socket: &mut DownstreamSocket,
    first: ActiveSession,
    plan: &mut ConnectionPlan,
    early: &mut EarlyInput,
    deadline: Instant,
) -> Result<(), ExecutionError> {
    let mut active = Some(first);
    let result = async {
        let input = new_input(engine, &plan.state, snapshot, 0, 0)?;
        let mut scheduler = NativeScheduler::new(
            plan.state.config.audio.input.format.clone(),
            &snapshot.config.limits.realtime,
        )?;
        let limits = active.as_mut().unwrap().upstream.native()?.limits();
        scheduler.connected(limits)?;
        let mut frontend = Frontend {
            input,
            scheduler,
            acknowledge: false,
            rotate_deadline: limits
                .max_connection_duration
                .map(|duration| Instant::now() + duration),
        };
        send_event(
            session,
            socket,
            ServerEventKind::SessionUpdated {
                session: Box::new(plan.state.clone()),
            },
            write_deadline(snapshot, deadline),
        )
        .await?;
        run_loop(
            engine,
            session,
            ctx,
            snapshot,
            caller,
            socket,
            &mut active,
            plan,
            early,
            &mut frontend,
            deadline,
        )
        .await
    }
    .await;
    if let Some(mut active) = active {
        active.observe();
        if let Err(error) = &result {
            active.accounting.event.status = if matches!(error.status, 408 | 499 | 504) {
                AttemptStatus::Interrupted
            } else if active.upstream.metadata().partial {
                AttemptStatus::PartialSuccess
            } else {
                AttemptStatus::Failed
            };
            active.accounting.event.error_code = Some(error.code.into());
        }
        close(&mut active, snapshot, deadline).await;
    }
    result
}

fn new_input(
    engine: &ExecutionEngine,
    state: &TranscriptionSession,
    snapshot: &Snapshot,
    cursor: u64,
    next_turn: u64,
) -> Result<NativeInput, AdapterError> {
    let factory = engine.adapters.vad(VadEngineKind::Silero);
    NativeInput::new(
        state,
        &snapshot.config.limits.realtime,
        factory,
        engine.vad_cpu.clone(),
        cursor,
        next_turn,
    )
}

#[allow(clippy::too_many_arguments)]
async fn run_loop(
    engine: &ExecutionEngine,
    session: &mut Session,
    ctx: &RequestContext,
    snapshot: &Arc<Snapshot>,
    caller: &Caller,
    socket: &mut DownstreamSocket,
    active: &mut Option<ActiveSession>,
    plan: &mut ConnectionPlan,
    early: &mut EarlyInput,
    frontend: &mut Frontend,
    deadline: Instant,
) -> Result<(), ExecutionError> {
    let idle = Duration::from_millis(
        snapshot.config.models[&ctx.model]
            .retry
            .read_idle_timeout_ms,
    );
    let mut idle_deadline = Instant::now() + idle;
    loop {
        if initial_deadline(active, plan)
            .as_ref()
            .is_some_and(|initial| Instant::now() >= initial.expires)
        {
            return Err(ExecutionError::deadline());
        }
        // Events accepted during a blocked write retain their FIFO position.
        // A queued clear must run before submitting more uncommitted audio.
        if !frontend.acknowledge
            && let Some(bytes) = early.events.pop_front()
        {
            early.bytes -= bytes.len();
            idle_deadline = Instant::now() + idle;
            handle_text(
                engine, session, snapshot, socket, active, plan, early, frontend, &bytes, deadline,
            )
            .await?;
            continue;
        }
        while let Some(event) = frontend.scheduler.pop_event() {
            send_event(session, socket, event, write_deadline(snapshot, deadline)).await?;
        }
        if active.is_none() && (frontend.acknowledge || frontend.scheduler.needs_connection()) {
            // Queued original audio triggers a replacement immediately. No extra
            // downstream event is needed to drain a large append across RPCs.
            let mut connected = engine
                .connect_realtime(
                    session, ctx, snapshot, caller, socket, plan, early, deadline,
                )
                .await?;
            let limits = connected.upstream.native()?.limits();
            frontend.scheduler.connected(limits)?;
            frontend.rotate_deadline = limits
                .max_connection_duration
                .map(|duration| Instant::now() + duration);
            *active = Some(connected);
            if frontend.acknowledge {
                frontend.acknowledge = false;
                send_event(
                    session,
                    socket,
                    ServerEventKind::SessionUpdated {
                        session: Box::new(plan.state.clone()),
                    },
                    write_deadline(snapshot, deadline),
                )
                .await?;
            }
        }
        if frontend
            .rotate_deadline
            .is_some_and(|expiry| Instant::now() >= expiry)
        {
            frontend.rotate_deadline = None;
            if frontend.scheduler.rotate_connection()? {
                retire(active, plan, snapshot, deadline, false).await;
                continue;
            }
        }
        let initial = initial_deadline(active, plan);
        if let Some(command) = frontend.scheduler.next_command()? {
            let attempt = active.as_mut().ok_or_else(ExecutionError::protocol)?;
            let upstream = attempt.upstream.native()?;
            let write = async {
                match &command {
                    NativeCommand::Append { segment, pcm } => {
                        upstream.append(*segment, pcm.clone()).await
                    }
                    NativeCommand::End { segment } => upstream.end_segment(*segment).await,
                }
            };
            // A command was consumed exactly once. Cancellation or an ambiguous
            // write exits the session, and cannot synthesize a replay attempt.
            let mut initial_timed_out = false;
            let written = receive_while_connecting(
                session,
                socket,
                early,
                snapshot,
                timeout_at(write_deadline(snapshot, deadline), async {
                    tokio::select! {
                        biased;
                        _ = initial_expiry(initial) => {
                            initial_timed_out = true;
                            Err(ExecutionError::deadline())
                        },
                        result = write => Ok(result),
                    }
                }),
            )
            .await?
            .map_err(|_| ExecutionError::deadline())?
            .inspect_err(|_| {
                if initial_timed_out {
                    active.as_mut().unwrap().health_result =
                        crate::routing::CircuitOutcome::Failure { retry_after: None };
                }
            })?;
            if let Err(error) = written {
                let attempt = active.as_mut().unwrap();
                attempt.health_result = super::upstream_health(
                    &error,
                    attempt.upstream.upstream_status(),
                    &snapshot.config.models[&ctx.model].retry.http_failure,
                );
                if retry_initial(
                    engine,
                    session,
                    ctx,
                    snapshot,
                    caller,
                    socket,
                    active,
                    plan,
                    early,
                    frontend,
                    Some(&command),
                    deadline,
                )
                .await?
                {
                    idle_deadline = Instant::now() + idle;
                    continue;
                }
                return Err(error.into());
            }
            active.as_mut().unwrap().observe();
            tokio::task::consume_budget().await;
            continue;
        }
        let incoming = tokio::select! {
            _ = initial_expiry(initial) => {
                active.as_mut().unwrap().health_result =
                    crate::routing::CircuitOutcome::Failure { retry_after: None };
                return Err(ExecutionError::deadline());
            },
            result = async {
                if let Some(attempt) = active.as_mut() {
                    attempt.upstream.native().expect("typed native connection").receive().await
                } else { std::future::pending().await }
            } => Incoming::Native(result),
            result = async {
                if let Some(bytes) = early.events.pop_front() {
                    early.bytes -= bytes.len();
                    Ok(Some(Message::Text(tungstenite::Utf8Bytes::try_from(bytes)
                        .expect("queued text was validated by Tungstenite"))))
                } else { socket.receive(session).await }
            } => Incoming::Client(result),
            _ = async {
                if let Some(expiry) = frontend.rotate_deadline {
                    tokio::time::sleep_until(expiry).await;
                } else { std::future::pending().await }
            } => Incoming::Rotate,
            _ = tokio::time::sleep_until(deadline) => return Err(ExecutionError::deadline()),
            _ = tokio::time::sleep_until(idle_deadline) => return Err(ExecutionError::new(
                408, "realtime_idle_timeout", "Realtime session was idle too long")),
        };
        if let Some(attempt) = active.as_mut() {
            attempt.observe();
        }
        match incoming {
            Incoming::Rotate => {
                frontend.rotate_deadline = None;
                if frontend.scheduler.rotate_connection()? {
                    retire(active, plan, snapshot, deadline, false).await;
                }
            }
            Incoming::Native(result) => {
                let output = match result {
                    Ok(output) => output.ok_or_else(|| {
                        active.as_mut().unwrap().health_result =
                            crate::routing::CircuitOutcome::Failure { retry_after: None };
                        ExecutionError::protocol()
                    })?,
                    Err(error) => {
                        let attempt = active.as_mut().unwrap();
                        attempt.health_result = super::upstream_health(
                            &error,
                            attempt.upstream.upstream_status(),
                            &snapshot.config.models[&ctx.model].retry.http_failure,
                        );
                        if retry_initial(
                            engine, session, ctx, snapshot, caller, socket, active, plan, early,
                            frontend, None, deadline,
                        )
                        .await?
                        {
                            idle_deadline = Instant::now() + idle;
                            continue;
                        }
                        return Err(upstream_error(error));
                    }
                };
                idle_deadline = Instant::now() + idle;
                active.as_mut().unwrap().accounting.first_output();
                match frontend.scheduler.observe(output).map_err(|error| {
                    let attempt = active.as_mut().unwrap();
                    attempt.health_result = super::upstream_health(
                        &error,
                        attempt.upstream.upstream_status(),
                        &snapshot.config.models[&ctx.model].retry.http_failure,
                    );
                    upstream_error(error)
                })? {
                    NativeObservation::Continue => (),
                    NativeObservation::Hypothesis {
                        item_id,
                        transcript,
                    } => {
                        let event = active
                            .as_mut()
                            .unwrap()
                            .upstream
                            .native()?
                            .hypothesis_event(&item_id, &transcript)
                            .map_err(upstream_error)?;
                        if let Some(event) = event {
                            if event.len() > snapshot.config.limits.max_event_bytes {
                                return Err(ExecutionError::protocol());
                            }
                            let text = tungstenite::Utf8Bytes::try_from(event)
                                .map_err(|_| ExecutionError::protocol())?;
                            timeout_at(
                                write_deadline(snapshot, deadline),
                                socket.send(session, Message::Text(text)),
                            )
                            .await
                            .map_err(|_| ExecutionError::deadline())?
                            .map_err(|_| disconnected())?;
                        }
                    }
                    NativeObservation::Reconnect => {
                        frontend.rotate_deadline = None;
                        retire(active, plan, snapshot, deadline, false).await;
                    }
                    NativeObservation::Failed {
                        status,
                        code,
                        message,
                    } => {
                        active.as_mut().unwrap().health_result = super::http_rejection_health(
                            status,
                            &snapshot.config.models[&ctx.model].retry.http_failure,
                        );
                        return Err(ExecutionError::new(status, code, message));
                    }
                }
            }
            Incoming::Client(result) => match result.map_err(|_| disconnected())? {
                Some(Message::Text(text)) => {
                    idle_deadline = Instant::now() + idle;
                    let bytes: Bytes = text.into();
                    handle_text(
                        engine, session, snapshot, socket, active, plan, early, frontend, &bytes,
                        deadline,
                    )
                    .await?;
                }
                Some(Message::Close(frame))
                    if frame.as_ref().is_none_or(|frame| {
                        frame.code == tungstenite::protocol::frame::coding::CloseCode::Normal
                    }) =>
                {
                    if let Some(attempt) = active.as_mut() {
                        // Idle VAD padding has not entered a native recognition attempt.
                        attempt.accounting.event.status = if !frontend.scheduler.can_reconfigure()
                            || attempt.upstream.has_pending_audio()
                        {
                            AttemptStatus::Interrupted
                        } else {
                            AttemptStatus::Succeeded
                        };
                        attempt.accounting.event.error_code = if matches!(
                            attempt.accounting.event.status,
                            AttemptStatus::Interrupted
                        ) {
                            Some("realtime_audio_incomplete".into())
                        } else {
                            None
                        };
                    }
                    return Ok(());
                }
                Some(Message::Ping(_) | Message::Pong(_)) => (),
                Some(Message::Binary(_)) => {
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
                        write_deadline(snapshot, deadline),
                    )
                    .await?;
                }
                _ => return Err(disconnected()),
            },
        }
        tokio::task::consume_budget().await;
    }
}

fn upstream_error(error: AdapterError) -> ExecutionError {
    match error {
        AdapterError::UpstreamUnavailable => ExecutionError::upstream(),
        _ => ExecutionError::protocol(),
    }
}

#[allow(clippy::too_many_arguments)]
async fn retry_initial(
    engine: &ExecutionEngine,
    session: &mut Session,
    ctx: &RequestContext,
    snapshot: &Arc<Snapshot>,
    caller: &Caller,
    socket: &mut DownstreamSocket,
    active: &mut Option<ActiveSession>,
    plan: &mut ConnectionPlan,
    early: &mut EarlyInput,
    frontend: &mut Frontend,
    command: Option<&NativeCommand>,
    deadline: Instant,
) -> Result<bool, ExecutionError> {
    let attempt = active.as_mut().ok_or_else(ExecutionError::protocol)?;
    // A provider certificate is required. Missing usage is never treated as
    // zero acceptance, and native output or an existing binding forbids fallback.
    if plan.affinity.is_some()
        || attempt.accounting.event.first_output_ms.is_some()
        || !attempt.upstream.metadata().failed
        || attempt.upstream.metadata().partial
        || attempt
            .upstream
            .metadata()
            .audio
            .as_ref()
            .and_then(|audio| audio.input_bytes)
            .is_some_and(|bytes| bytes > 0)
    {
        return Ok(false);
    }
    let Some(error) = attempt.upstream.native()?.take_initial_connect_error() else {
        return Ok(false);
    };
    let retry = &snapshot.config.models[&ctx.model].retry;
    let failure = super::ConnectionFailure::classify(&error, retry);
    attempt.health.finish(failure.health);
    if matches!(
        error,
        muxwing_core::providers::realtime::ConnectError::Rejected { .. }
    ) {
        attempt.accounting.event.acceptance = "rejected".into();
    }
    let initial = plan
        .initial_retry
        .as_mut()
        .ok_or_else(ExecutionError::protocol)?;
    if !failure.allows(retry, initial.unknown_fallbacks, false)
        || plan.attempts >= retry.max_attempts
        || Instant::now() >= initial.deadline
    {
        return Ok(false);
    }
    frontend
        .scheduler
        .retry_initial_connection(command)
        .map_err(upstream_error)?;
    let account = &snapshot.config.deployments[&attempt.deployment].account;
    // Preserve native SDK account exclusion for known establishment failures.
    // An unclassified rejection is not evidence against its other deployments.
    if !failure.unknown {
        initial.excluded.extend(
            snapshot
                .config
                .deployments
                .iter()
                .filter(|(_, deployment)| deployment.account == *account)
                .map(|(id, _)| id.clone()),
        );
    } else {
        initial.excluded.insert(attempt.deployment.clone());
    }
    initial.unknown_fallbacks += u32::from(failure.unknown);
    initial.reason = Some(INITIAL_HANDSHAKE_FAILURE);
    let mut failed = active.take().unwrap();
    failed.observe();
    failed.accounting.event.status = AttemptStatus::Failed;
    failed.accounting.event.error_code = Some(INITIAL_HANDSHAKE_FAILURE.into());
    close(&mut failed, snapshot, deadline).await;
    // Finalize the old attempt and release its account before selecting another.
    drop(failed);
    frontend.rotate_deadline = None;
    *active = Some(
        engine
            .connect_realtime(
                session, ctx, snapshot, caller, socket, plan, early, deadline,
            )
            .await?,
    );
    let limits = active.as_mut().unwrap().upstream.native()?.limits();
    frontend
        .scheduler
        .connected(limits)
        .map_err(upstream_error)?;
    frontend.rotate_deadline = limits
        .max_connection_duration
        .map(|duration| Instant::now() + duration);
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
async fn handle_text(
    engine: &ExecutionEngine,
    session: &mut Session,
    snapshot: &Snapshot,
    socket: &mut DownstreamSocket,
    active: &mut Option<ActiveSession>,
    plan: &mut ConnectionPlan,
    early: &mut EarlyInput,
    frontend: &mut Frontend,
    bytes: &[u8],
    deadline: Instant,
) -> Result<(), ExecutionError> {
    let result = client_event(
        engine, session, snapshot, socket, active, plan, early, frontend, bytes, deadline,
    )
    .await;
    match result {
        Ok(()) => Ok(()),
        Err(error @ ExecutionError { status: 400, .. }) if frontend.input.is_live() => {
            send_event(
                session,
                socket,
                ServerEventKind::Error {
                    error: wire_error(&error, event_id(bytes)),
                },
                write_deadline(snapshot, deadline),
            )
            .await
        }
        Err(error) if !frontend.input.is_live() && error.status == 400 => {
            Err(ExecutionError::protocol())
        }
        Err(error) => Err(error),
    }
}

#[allow(clippy::too_many_arguments)]
async fn client_event(
    engine: &ExecutionEngine,
    session: &mut Session,
    snapshot: &Snapshot,
    socket: &mut DownstreamSocket,
    active: &mut Option<ActiveSession>,
    plan: &mut ConnectionPlan,
    early: &mut EarlyInput,
    frontend: &mut Frontend,
    bytes: &[u8],
    deadline: Instant,
) -> Result<(), ExecutionError> {
    let event = ClientEvent::parse(bytes)?;
    let extensions = match &event.action {
        ClientAction::Append { extensions, .. }
        | ClientAction::Commit { extensions }
        | ClientAction::Clear { extensions }
        | ClientAction::SessionUpdate { extensions, .. } => extensions,
    };
    if !extensions.is_empty() {
        return Err(AdapterError::InvalidEvent.into());
    }
    match event.action {
        ClientAction::Append { audio, .. } => {
            let audio = STANDARD
                .decode(audio)
                .map_err(|_| AdapterError::InvalidEvent)?;
            let actions = receive_while_connecting(
                session,
                socket,
                early,
                snapshot,
                timeout_at(
                    deadline,
                    frontend
                        .input
                        .append(audio.into(), frontend.scheduler.queued_bytes()),
                ),
            )
            .await?
            .map_err(|_| ExecutionError::deadline())??;
            // Once VAD consumes original samples, a downstream queue failure is
            // terminal; continuing could lose audio already assigned to a turn.
            frontend
                .scheduler
                .enqueue(actions)
                .map_err(|_| ExecutionError::protocol())?;
        }
        ClientAction::Commit { .. } => {
            let actions = receive_while_connecting(
                session,
                socket,
                early,
                snapshot,
                timeout_at(deadline, frontend.input.commit()),
            )
            .await?
            .map_err(|_| ExecutionError::deadline())??;
            frontend
                .scheduler
                .enqueue(actions)
                .map_err(|_| ExecutionError::protocol())?;
        }
        ClientAction::Clear { .. } => {
            receive_while_connecting(
                session,
                socket,
                early,
                snapshot,
                timeout_at(deadline, frontend.input.clear()),
            )
            .await?
            .map_err(|_| ExecutionError::deadline())??;
            if frontend.scheduler.clear()? {
                frontend.rotate_deadline = None;
                retire(active, plan, snapshot, deadline, true).await;
            }
            send_event(
                session,
                socket,
                ServerEventKind::Cleared,
                write_deadline(snapshot, deadline),
            )
            .await?;
        }
        ClientAction::SessionUpdate {
            session: update, ..
        } => {
            if !frontend.scheduler.can_reconfigure() || frontend.input.has_buffered_audio() {
                return Err(AdapterError::UnsupportedParameter(
                    "complete or clear pending audio before updating a native session",
                )
                .into());
            }
            let candidate = plan.state.updated(&update)?;
            if candidate.model() != plan.state.model() {
                return Err(AdapterError::UnsupportedParameter(
                    "changing the routed model requires a new realtime connection",
                )
                .into());
            }
            let old = &plan.state.config.audio.input.format;
            let new = &candidate.config.audio.input.format;
            if old.encoding != new.encoding {
                return Err(AdapterError::UnsupportedParameter(
                    "changing the audio encoding requires a new realtime connection",
                )
                .into());
            }
            let binding = active
                .as_ref()
                .map(|attempt| &attempt.deployment)
                .or(plan.affinity.as_ref())
                .ok_or_else(ExecutionError::protocol)?;
            let deployment = &snapshot.config.deployments[binding];
            let account = &snapshot.config.accounts[&deployment.account];
            let provider = &snapshot.config.providers[&account.provider];
            let adapter = engine
                .adapters
                .realtime(provider.kind)
                .and_then(|adapter| adapter.native_transcription())
                .ok_or_else(ExecutionError::protocol)?;
            let mut native_config = candidate.clone();
            native_config.config.audio.input.turn_detection = None;
            // Invalid vendor settings leave the existing recognition session usable.
            adapter.validate_native(
                &native_config,
                &snapshot.config.limits.realtime,
                &account.options,
                &deployment.model,
            )?;
            let input = new_input(
                engine,
                &candidate,
                snapshot,
                frontend.input.cursor(),
                frontend
                    .input
                    .next_turn()
                    .max(frontend.scheduler.next_turn()),
            )?;
            if !frontend.scheduler.rotate_connection()? {
                return Err(ExecutionError::protocol());
            }
            retire(active, plan, snapshot, deadline, false).await;
            frontend.rotate_deadline = None;
            frontend.input = input;
            frontend.acknowledge = true;
            plan.state = candidate;
            plan.initial_event = ClientEvent {
                event_id: event.event_id,
                action: ClientAction::SessionUpdate {
                    session: update,
                    extensions: Default::default(),
                },
            };
        }
    }
    Ok(())
}

fn write_deadline(snapshot: &Snapshot, deadline: Instant) -> Instant {
    deadline.min(
        Instant::now() + Duration::from_millis(snapshot.config.limits.response_write_timeout_ms),
    )
}

async fn close(active: &mut ActiveSession, snapshot: &Snapshot, deadline: Instant) {
    let _ = timeout_at(write_deadline(snapshot, deadline), active.upstream.close()).await;
    active.observe();
}

async fn retire(
    active: &mut Option<ActiveSession>,
    plan: &mut ConnectionPlan,
    snapshot: &Snapshot,
    deadline: Instant,
    cleared: bool,
) {
    if let Some(mut attempt) = active.take() {
        plan.affinity = Some(attempt.deployment.clone());
        plan.initial_retry = None;
        attempt.observe();
        attempt.accounting.event.status = if cleared {
            AttemptStatus::Interrupted
        } else if attempt.upstream.metadata().failed {
            if attempt.upstream.metadata().partial {
                AttemptStatus::PartialSuccess
            } else {
                AttemptStatus::Failed
            }
        } else {
            AttemptStatus::Succeeded
        };
        attempt.accounting.event.error_code = match attempt.accounting.event.status {
            AttemptStatus::Interrupted => Some("realtime_audio_cleared".into()),
            AttemptStatus::PartialSuccess => Some("realtime_partial_transcription".into()),
            AttemptStatus::Failed => Some("realtime_upstream_error".into()),
            _ => None,
        };
        close(&mut attempt, snapshot, deadline).await;
    }
}
