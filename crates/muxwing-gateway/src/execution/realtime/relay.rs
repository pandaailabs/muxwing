use super::{
    ActiveSession, EarlyInput, ExecutionError, disconnected, event_id, send_event, wire_error,
};
use crate::websocket::DownstreamSocket;
use bytes::Bytes;
use muxwing_config::Snapshot;
use muxwing_core::{
    protocol::realtime::ServerEventKind,
    providers::{
        AdapterError,
        realtime::{RealtimeAcknowledgement, RealtimeOutput, RealtimeRestart},
    },
    usage::AttemptStatus,
};
use pingora::prelude::Session;
use std::time::Duration;
use tokio::time::{Instant, timeout_at};
use tungstenite::Message;

enum Incoming {
    Client(Result<Option<Message>, crate::websocket::SocketError>),
    Upstream(Result<Option<RealtimeOutput>, AdapterError>),
}

pub(super) async fn run(
    session: &mut Session,
    socket: &mut DownstreamSocket,
    active: &mut ActiveSession,
    early: &mut EarlyInput,
    snapshot: &Snapshot,
    model: &str,
    deadline: Instant,
) -> Result<Option<Box<RealtimeRestart>>, ExecutionError> {
    let write_timeout = Duration::from_millis(snapshot.config.limits.response_write_timeout_ms);
    let idle = Duration::from_millis(snapshot.config.models[model].retry.read_idle_timeout_ms);
    let mut idle_deadline = Instant::now() + idle;
    loop {
        let restarting = active.upstream.compatible().is_restarting();
        let incoming = tokio::select! {
            result = active.upstream.compatible().receive() => Incoming::Upstream(result),
            result = async {
                if !restarting && let Some(bytes) = early.events.pop_front() {
                    early.bytes-=bytes.len();
                    Ok(Some(Message::Text(tungstenite::Utf8Bytes::try_from(bytes).expect("queued text was validated by Tungstenite"))))
                } else { socket.receive(session).await }
            } => Incoming::Client(result),
            _ = tokio::time::sleep_until(deadline) => return Err(ExecutionError::deadline()),
            _ = tokio::time::sleep_until(idle_deadline) => return Err(ExecutionError::new(408,"realtime_idle_timeout","Realtime session was idle too long")),
        };
        // Both successful receives and error paths may have observed final usage.
        active.observe();
        let write_deadline = deadline.min(Instant::now() + write_timeout);
        match incoming {
            Incoming::Client(result) => match result.map_err(|_| disconnected())? {
                Some(Message::Text(text)) => {
                    idle_deadline = Instant::now() + idle;
                    if restarting {
                        early.push(text.into(), snapshot)?;
                        continue;
                    }
                    let bytes: Bytes = text.into();
                    let id = event_id(&bytes);
                    match timeout_at(write_deadline, active.upstream.compatible().send(bytes))
                        .await
                        .map_err(|_| ExecutionError::deadline())?
                    {
                        Ok(()) => active.observe(),
                        Err(
                            error @ (AdapterError::InvalidEvent
                            | AdapterError::InvalidRequest
                            | AdapterError::UnsupportedParameter(_)),
                        ) => {
                            send_event(
                                session,
                                socket,
                                ServerEventKind::Error {
                                    error: wire_error(&error.into(), id),
                                },
                                write_deadline,
                            )
                            .await?;
                        }
                        Err(error) => {
                            active.health_result = super::upstream_health(
                                &error,
                                active.upstream.upstream_status(),
                                &snapshot.config.models[model].retry.http_failure,
                            );
                            return Err(ExecutionError::upstream());
                        }
                    }
                }
                Some(Message::Close(frame)) => {
                    if frame.is_some_and(|frame| {
                        frame.code != tungstenite::protocol::frame::coding::CloseCode::Normal
                    }) {
                        return Err(disconnected());
                    }
                    finish(active);
                    return Ok(None);
                }
                None => return Err(disconnected()),
                Some(Message::Ping(_) | Message::Pong(_)) => (),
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
                        write_deadline,
                    )
                    .await?
                }
            },
            Incoming::Upstream(result) => {
                let bytes = result.map_err(|error| {
                    active.health_result = super::upstream_health(
                        &error,
                        active.upstream.upstream_status(),
                        &snapshot.config.models[model].retry.http_failure,
                    );
                    match error {
                        AdapterError::UpstreamUnavailable => ExecutionError::upstream(),
                        _ => ExecutionError::protocol(),
                    }
                })?;
                let Some(output) = bytes else {
                    finish(active);
                    timeout_at(write_deadline, socket.send(session, Message::Close(None)))
                        .await
                        .map_err(|_| ExecutionError::deadline())?
                        .map_err(|_| disconnected())?;
                    return Ok(None);
                };
                let bytes = match output {
                    RealtimeOutput::Event(bytes) => bytes,
                    RealtimeOutput::Restart(restart) => {
                        finish(active);
                        if matches!(
                            restart.continuation.acknowledgement,
                            RealtimeAcknowledgement::AudioCleared
                        ) {
                            // A clear discards buffered audio by cancelling this native
                            // attempt. Clearing the buffer is not successful recognition.
                            active.accounting.event.status = AttemptStatus::Interrupted;
                            active.accounting.event.error_code =
                                Some(restart.continuation.acknowledgement.reason().into());
                        }
                        return Ok(Some(restart));
                    }
                };
                idle_deadline = Instant::now() + idle;
                active.accounting.first_output();
                let text = tungstenite::Utf8Bytes::try_from(bytes)
                    .map_err(|_| ExecutionError::protocol())?;
                timeout_at(write_deadline, socket.send(session, Message::Text(text)))
                    .await
                    .map_err(|_| ExecutionError::deadline())?
                    .map_err(|_| disconnected())?;
            }
        }
        tokio::task::consume_budget().await;
    }
}

fn finish(active: &mut ActiveSession) {
    active.accounting.event.status = if active.upstream.has_pending_audio() {
        AttemptStatus::Interrupted
    } else if active.upstream.metadata().failed {
        if active.upstream.metadata().partial {
            AttemptStatus::PartialSuccess
        } else {
            AttemptStatus::Failed
        }
    } else {
        AttemptStatus::Succeeded
    };
    active.accounting.event.error_code = match active.accounting.event.status {
        AttemptStatus::Interrupted => Some("realtime_audio_incomplete".into()),
        AttemptStatus::Failed => Some("realtime_upstream_error".into()),
        AttemptStatus::PartialSuccess => Some("realtime_partial_transcription".into()),
        _ => None,
    };
}
