//! HTTP attempts over Pingora; provider wire formats stay behind ProviderAdapter.
use super::{
    AttemptCompletion, AttemptFailure, ExecutionEngine, ExecutionError, OutputDelivery, RetryCause,
    buffer::BufferedResponse,
};
use crate::context::RequestContext;
use crate::routing::CircuitOutcome;
use bytes::BytesMut;
use futures_util::{FutureExt, StreamExt};
use muxwing_config::{EndpointRef, RetryError, Snapshot};
use muxwing_core::{
    domain::DeploymentId,
    providers::{
        AdapterError, DecodedResponse, ResponseDecoder, ResponseMode, UpstreamBody, UpstreamRequest,
    },
    usage::{AttemptStatus, AttemptUsage},
};
use pingora::{
    http::{RequestHeader, ResponseHeader},
    prelude::{HttpPeer, Session},
    protocols::http::client::HttpSession,
};
use std::{
    hash::{Hash, Hasher},
    time::Duration,
};
use tokio::time::{Instant, timeout_at};

fn log_upstream_request(
    ctx: &RequestContext,
    record: &muxwing_core::usage::UsageRecord,
    origin: &url::Url,
    request: &UpstreamRequest,
    policy: &muxwing_config::RequestLogging,
) {
    if !policy.includes(&ctx.request_id) {
        return;
    }
    if !tracing::enabled!(target: "muxwing_gateway::upstream_request", tracing::Level::DEBUG) {
        return;
    }
    let is_json = request
        .headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(|value| value.split(';').next().unwrap_or("").trim())
        .is_some_and(|mime| {
            mime.eq_ignore_ascii_case("application/json") || mime.ends_with("+json")
        });
    if !is_json {
        return;
    }
    let Some(body) = request
        .body
        .as_bytes()
        .and_then(|body| std::str::from_utf8(body).ok())
    else {
        return;
    };
    // Borrow provider-adapted wire JSON and cap the diagnostic field without copying.
    // Authentication headers and URL query credentials are never logged.
    let logged_body = policy.body(body);
    let path = request.path.split('?').next().unwrap_or("");
    tracing::debug!(target: "muxwing_gateway::upstream_request",
        request_id = %ctx.request_id, client_request_id = ctx.client_request_id.as_deref(),
        attempt_id = %record.attempt_id, provider = %record.provider, account = %record.account,
        model = %record.model_alias, upstream_model = %record.requested_model,
        upstream_method = %request.method, upstream_url = %format_args!("{}{path}", origin.origin().ascii_serialization()),
        upstream_request_json = logged_body,
        upstream_request_bytes = body.len(),
        upstream_request_logged_bytes = logged_body.len(),
        upstream_request_truncated = logged_body.len() < body.len(), "upstream JSON request");
}

async fn wait_upstream<T>(
    session: Option<&mut Session>,
    operation: impl std::future::Future<Output = pingora::Result<T>>,
) -> Result<T, AttemptFailure> {
    wait_connected(session, async {
        operation.await.map_err(AttemptFailure::transport)
    })
    .await
}

pub(super) async fn wait_first_response<T>(
    deadline: Option<Instant>,
    operation: impl std::future::Future<Output = Result<T, AttemptFailure>>,
) -> Result<T, AttemptFailure> {
    match deadline {
        Some(deadline) => timeout_at(deadline, operation)
            .await
            .unwrap_or_else(|_| Err(AttemptFailure::first_response_timeout())),
        None => operation.await,
    }
}

fn upstream_completed(accounting: &mut AttemptUsage, decoder: &dyn ResponseDecoder, partial: bool) {
    accounting.event.status = if decoder.metadata().failed {
        AttemptStatus::Failed
    } else if partial || decoder.metadata().partial {
        AttemptStatus::PartialSuccess
    } else {
        AttemptStatus::Succeeded
    };
}

pub(super) async fn wait_connected<T>(
    session: Option<&mut Session>,
    operation: impl std::future::Future<Output = Result<T, AttemptFailure>>,
) -> Result<T, AttemptFailure> {
    let Some(session) = session else {
        return operation.await;
    };
    tokio::select! {
        result = operation => result,
        _ = session.as_downstream_mut().read_body_or_idle(true) => Err(AttemptFailure {
            error: ExecutionError::CLIENT_DISCONNECTED,
            safe_to_replay: false, retry_cause: None,
            health: CircuitOutcome::Ignored,
        }),
    }
}

/// The enclosing attempt owns the total deadline. Upload polling and socket writes
/// also stop when the downstream disconnects, before waiting for any response.
async fn write_request_body(
    mut session: Option<&mut Session>,
    upstream: &mut HttpSession,
    body: UpstreamBody,
    limit: usize,
) -> Result<(), AttemptFailure> {
    match body {
        UpstreamBody::Bytes(bytes) => {
            wait_upstream(
                session.as_deref_mut(),
                upstream.write_request_body(bytes, true),
            )
            .await?;
        }
        UpstreamBody::Stream(mut stream) => {
            let mut written = 0_usize;
            while let Some(chunk) = wait_connected(session.as_deref_mut(), async {
                stream
                    .next()
                    .await
                    .transpose()
                    .map_err(|error| AttemptFailure {
                        error: error.into(),
                        safe_to_replay: false,
                        retry_cause: None,
                        health: CircuitOutcome::Ignored,
                    })
            })
            .await?
            {
                ensure_encoded_body_size(chunk.len(), limit.saturating_sub(written))?;
                written += chunk.len();
                if !chunk.is_empty() {
                    wait_upstream(
                        session.as_deref_mut(),
                        upstream.write_request_body(chunk, false),
                    )
                    .await?;
                }
                tokio::task::consume_budget().await;
            }
        }
    }
    wait_upstream(session, upstream.finish_request_body()).await
}

fn ensure_encoded_body_size(bytes: usize, limit: usize) -> Result<(), AttemptFailure> {
    if bytes > limit {
        return Err(AttemptFailure {
            error: ExecutionError::new(
                413,
                "encoded_body_too_large",
                "Encoded upstream request body exceeds configured limit",
            ),
            safe_to_replay: false,
            retry_cause: None,
            health: CircuitOutcome::Ignored,
        });
    }
    Ok(())
}

impl ExecutionEngine {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn attempt(
        &self,
        session: Option<&mut Session>,
        ctx: &mut RequestContext,
        snapshot: &Snapshot,
        route: Option<&muxwing_core::domain::RoutePlan>,
        id: &DeploymentId,
        endpoint: EndpointRef<'_>,
        decoder: Box<dyn ResponseDecoder>,
        prepared: UpstreamRequest,
        accounting: &mut AttemptUsage,
        permit: &mut crate::routing::AccountPermit,
        delivery: &mut OutputDelivery<'_>,
        deadline: Instant,
        first_response_deadline: Option<Instant>,
    ) -> Result<AttemptCompletion, AttemptFailure> {
        ctx.video_http_error = None;
        let mut result = self
            .attempt_inner(
                session,
                ctx,
                snapshot,
                route,
                id,
                endpoint,
                decoder,
                prepared,
                accounting,
                permit,
                delivery,
                deadline,
                first_response_deadline,
                false,
            )
            .await;
        if let Err(failure) = &mut result {
            failure.error.upstream.get_or_insert_with(|| {
                Box::new(super::errors::UpstreamDiagnostic::attempt(
                    &accounting.event,
                    id,
                ))
            });
        }
        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn attempt_inner(
        &self,
        mut session: Option<&mut Session>,
        ctx: &mut RequestContext,
        snapshot: &Snapshot,
        route: Option<&muxwing_core::domain::RoutePlan>,
        id: &DeploymentId,
        endpoint: EndpointRef<'_>,
        mut decoder: Box<dyn ResponseDecoder>,
        mut prepared: UpstreamRequest,
        accounting: &mut AttemptUsage,
        permit: &mut crate::routing::AccountPermit,
        delivery: &mut OutputDelivery<'_>,
        deadline: Instant,
        first_response_deadline: Option<Instant>,
        recovery_used: bool,
    ) -> Result<AttemptCompletion, AttemptFailure> {
        // Buffered encoders (for example base64 image uploads) can expand a
        // valid client body. Reject their known size before connecting or
        // transmitting a request header, just as streamed encoders are bounded.
        if let Some(length) = prepared.body.content_length() {
            ensure_encoded_body_size(length, snapshot.config.limits.max_body_bytes)?;
        }
        let memory = self.buffers.reserve(!matches!(
            accounting.event.endpoint.as_str(),
            "chat/completions" | "responses" | "embeddings"
        ));
        if let Some(length) = prepared.body.content_length() {
            memory.payload(length).map_err(AttemptFailure::capacity)?;
        }
        accounting.observe(decoder.metadata());
        let deployment = &snapshot.config.deployments[id];
        let account = &snapshot.config.accounts[&deployment.account];
        let group = &snapshot.config.models[&ctx.model];
        let url = endpoint.base_url;
        if let Some(headers) = snapshot.credentials[&deployment.account].headers_for(url) {
            prepared.headers.extend(headers.clone());
        }
        let host = url.host_str().ok_or_else(AttemptFailure::connect)?;
        let port = url
            .port_or_known_default()
            .ok_or_else(AttemptFailure::connect)?;
        let connect_timeout = Duration::from_millis(group.retry.connect_timeout_ms);
        let connect_deadline = deadline
            .min(Instant::now() + connect_timeout)
            .min(first_response_deadline.unwrap_or(deadline));
        let addresses = if let Some(service) = endpoint.discovery {
            vec![
                snapshot
                    .discovery
                    .get(service)
                    .and_then(|slot| slot.select())
                    .ok_or_else(|| AttemptFailure {
                        error: ExecutionError::new(
                            503,
                            "no_healthy_instance",
                            "No healthy discovered upstream instance",
                        ),
                        safe_to_replay: true,
                        retry_cause: Some(RetryCause::Error(RetryError::ConnectError)),
                        health: CircuitOutcome::Failure { retry_after: None },
                    })?,
            ]
        } else {
            super::connection::interleave(
                timeout_at(connect_deadline, tokio::net::lookup_host((host, port)))
                    .await
                    .map_err(|_| AttemptFailure::connect_timeout())?
                    .map_err(|_| AttemptFailure::connect())?,
            )
        };
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        deployment.account.hash(&mut hasher);
        account.credential_generation.hash(&mut hasher);
        let group_key = hasher.finish();
        let (mut upstream, peer) = timeout_at(
            connect_deadline,
            super::connection::connect_first(
                addresses,
                Duration::from_millis(group.retry.connect_race_delay_ms),
                |address| async move {
                    let mut peer = HttpPeer::new(address, url.scheme() == "https", host.to_owned());
                    peer.group_key = group_key;
                    peer.options.connection_timeout = Some(connect_timeout);
                    peer.options.total_connection_timeout = Some(connect_timeout);
                    let (session, _) = self.connector.get_http_session(&peer).await?;
                    Ok::<_, Box<pingora::Error>>((session, peer))
                },
            ),
        )
        .await
        .map_err(|_| AttemptFailure::connect_timeout())?
        .ok_or_else(AttemptFailure::connect)?
        .map_err(AttemptFailure::connect_transport)?;
        upstream.set_read_timeout(Some(Duration::from_millis(
            group.retry.read_idle_timeout_ms,
        )));
        upstream.set_write_timeout(Some(Duration::from_millis(
            group.retry.read_idle_timeout_ms,
        )));
        let mut header =
            RequestHeader::build(prepared.method.as_str(), prepared.path.as_bytes(), None)
                .map_err(AttemptFailure::transport)?;
        for (name, value) in &prepared.headers {
            // Connection and framing are transport concerns, not adapter choices.
            if matches!(
                name.as_str(),
                "host" | "content-length" | "transfer-encoding" | "connection" | "accept-encoding"
            ) {
                return Err(AttemptFailure::protocol());
            }
            header
                .insert_header(name.clone(), value.clone())
                .map_err(AttemptFailure::transport)?;
        }
        header
            .insert_header(
                "host",
                &url[url::Position::BeforeHost..url::Position::AfterPort],
            )
            .map_err(AttemptFailure::transport)?;
        header
            .insert_header("accept-encoding", "identity")
            .map_err(AttemptFailure::transport)?;
        if let Some(length) = prepared.body.content_length() {
            header
                .insert_header("content-length", length.to_string())
                .map_err(AttemptFailure::transport)?;
        } else if upstream.as_http1().is_some() {
            header
                .insert_header("transfer-encoding", "chunked")
                .map_err(AttemptFailure::transport)?;
        }
        if Instant::now() >= deadline {
            return Err(AttemptFailure::deadline());
        }
        accounting.event.acceptance = "unknown".into();
        log_upstream_request(
            ctx,
            &accounting.event,
            url,
            &prepared,
            &self.config.startup().logging.upstream_requests,
        );
        wait_first_response(
            first_response_deadline,
            wait_upstream(
                session.as_deref_mut(),
                upstream.write_request_header(Box::new(header)),
            ),
        )
        .await?;
        wait_first_response(
            first_response_deadline,
            write_request_body(
                session.as_deref_mut(),
                &mut upstream,
                prepared.body,
                snapshot.config.limits.max_body_bytes,
            ),
        )
        .await?;
        memory.resize(0).map_err(AttemptFailure::capacity)?;
        // 1xx responses are interim protocol messages, not failed attempts. The
        // request deadline bounds this wait; only the final response ends it.
        let head = loop {
            if Instant::now() >= deadline {
                return Err(AttemptFailure::deadline());
            }
            wait_first_response(
                first_response_deadline,
                wait_upstream(session.as_deref_mut(), upstream.read_response_header()),
            )
            .await?;
            let response = upstream
                .response_header()
                .ok_or_else(AttemptFailure::protocol)?;
            if response.status == http::StatusCode::SWITCHING_PROTOCOLS {
                return Err(AttemptFailure::upstream_protocol());
            }
            if !response.status.is_informational() {
                break response.clone();
            }
        };
        let status = head.status.as_u16();
        accounting.event.upstream_status = Some(status);
        accounting.event.upstream_request_id = head
            .headers
            .get("x-request-id")
            .or_else(|| head.headers.get("request-id"))
            .or_else(|| head.headers.get("x-tt-logid"))
            .and_then(|v| v.to_str().ok())
            .map(|s| s.chars().take(256).collect());
        if matches!(status, 401 | 402 | 429) {
            accounting.event.acceptance = "rejected".into();
        } else if head.status.is_success() {
            accounting.event.acceptance = "accepted".into();
        }
        let response_mode = decoder.start(&head.headers);
        accounting.observe(decoder.metadata());
        if !head.status.is_success() {
            let retry_after = head
                .headers
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| {
                    muxwing_core::protocol::retry_after::parse(v, std::time::SystemTime::now())
                });
            let body = super::errors::read_rejection(
                session.as_deref_mut(),
                &mut upstream,
                snapshot.config.limits.max_response_bytes,
                first_response_deadline,
            )
            .await?;
            let diagnostic = body.diagnostic(ctx, &accounting.event, id, &prepared.headers);
            if !recovery_used
                && !ctx.output_committed
                && let Some(full_input) = body
                    .complete_bytes()
                    .and_then(|bytes| decoder.recover_rejection(status, &head.headers, bytes))
            {
                accounting.event.acceptance = "rejected".into();
                upstream.shutdown().await;
                drop(memory);
                tracing::info!(request_id = %ctx.request_id, deployment = %id,
                    "provider cache rejected; resubmitting full input once");
                return Box::pin(self.attempt_inner(
                    session,
                    ctx,
                    snapshot,
                    route,
                    id,
                    endpoint,
                    decoder,
                    full_input,
                    accounting,
                    permit,
                    delivery,
                    deadline,
                    first_response_deadline,
                    true,
                ))
                .await;
            }
            use muxwing_core::providers::{HttpFailureKind, UpstreamErrorFacts, UpstreamRejection};
            let mut rejection = body
                .rejection(decoder.error_decoder(status, &head.headers))
                .or_else(|| (status == 401).then_some(UpstreamRejection::AuthenticationFailed));
            // Optional structured hints can make an HTTP failure terminal.
            // Operational rejection never depends on parsing a vendor's body.
            let facts = body
                .complete_bytes()
                .map(UpstreamErrorFacts::from_json)
                .unwrap_or_default();
            let policy = &snapshot.config.models[&accounting.event.model_alias]
                .retry
                .http_failure;
            let kind = policy.classify(status, rejection, &facts);
            if matches!(
                accounting.event.endpoint.as_str(),
                "videos" | "videos/{video_id}"
            ) {
                ctx.video_http_error =
                    Some((id.clone(), status, facts.code.clone().unwrap_or_default()));
            }
            if kind == HttpFailureKind::Authentication {
                rejection = Some(UpstreamRejection::AuthenticationFailed);
            } else if kind != HttpFailureKind::Request
                && rejection == Some(UpstreamRejection::InvalidRequest)
            {
                // A runtime rule corrected a generic request-error label. Do
                // not retain that label as the public error or acceptance proof.
                rejection = None;
            }
            if rejection.is_some() {
                accounting.event.acceptance = "rejected".into();
            }
            tracing::debug!(request_id = %ctx.request_id, deployment = %id, upstream_status = status, failure_kind = ?kind, revision = %snapshot.config.revision, "HTTP failure classified");
            let terminal = kind == HttpFailureKind::Request;
            // Directed routing does not reclassify health. Terminal request
            // rejections require the matched rule's explicit, source-scoped opt-in.
            let directed = if !ctx.output_committed {
                snapshot
                    .error_route(route, id, status, &facts)
                    .filter(|rule| {
                        rule.allows_request_errors()
                            || !matches!(
                                rejection,
                                Some(
                                    UpstreamRejection::RequestRejected
                                        | UpstreamRejection::ContextLengthExceeded
                                )
                            )
                    })
            } else {
                None
            };
            if let Some(rule) = &directed {
                tracing::info!(request_id = %ctx.request_id, deployment = %id,
                    route_rule = route.and_then(|plan| plan.rule_id.as_deref()),
                    error_rule = %rule.id, upstream_status = status,
                    revision = %snapshot.config.revision, "HTTP error route matched");
            }
            upstream.shutdown().await;
            return Err(AttemptFailure {
                error: rejection
                    .map(|rejection| {
                        if rejection == UpstreamRejection::RequestRejected
                            && matches!(
                                accounting.event.endpoint.as_str(),
                                "images/generations" | "images/edits"
                            )
                        {
                            ExecutionError::image_rejected()
                        } else {
                            ExecutionError::from(rejection)
                        }
                    })
                    .unwrap_or_else(|| {
                        ExecutionError::new(
                            match status {
                                400 | 422 | 429 | 503 | 504 => status,
                                _ => 502,
                            },
                            "upstream_rejected",
                            "Upstream rejected the request",
                        )
                    })
                    .with_upstream(diagnostic),
                safe_to_replay: kind == HttpFailureKind::Authentication
                    || (!terminal && matches!(status, 402 | 429)),
                retry_cause: directed.map(RetryCause::Directed).or_else(|| {
                    (!terminal).then_some(if kind == HttpFailureKind::Unknown {
                        RetryCause::UnknownHttpStatus(status)
                    } else {
                        RetryCause::HttpStatus(status)
                    })
                }),
                health: if !terminal {
                    CircuitOutcome::UpstreamRejected { retry_after }
                } else {
                    CircuitOutcome::Ignored
                },
            });
        }
        if head
            .headers
            .get("content-encoding")
            .is_some_and(|v| v != "identity")
        {
            return Err(AttemptFailure::upstream_protocol());
        }
        let mode = response_mode
            .map_err(|error| AttemptFailure::decode(error, decoder.metadata().failed))?;
        let audio_stream = matches!(mode, ResponseMode::AudioStream(_));
        let managed_audio = audio_stream && ctx.media_options.upload_to_storage;
        if audio_stream {
            // Audio has no semantic terminal event. An unframed HTTP/1 body
            // cannot distinguish complete audio from an interrupted connection.
            if matches!(
                head.version,
                http::Version::HTTP_10 | http::Version::HTTP_11
            ) && !head.headers.contains_key("content-length")
                && !head
                    .headers
                    .get("transfer-encoding")
                    .is_some_and(|value| value.as_bytes().eq_ignore_ascii_case(b"chunked"))
            {
                return Err(AttemptFailure::protocol());
            }
            if let Some(length) = head.headers.get("content-length") {
                let length = length
                    .to_str()
                    .ok()
                    .and_then(|v| v.parse::<u64>().ok())
                    .ok_or_else(AttemptFailure::protocol)?;
                if length == 0 || length > snapshot.config.limits.max_response_bytes as u64 {
                    return Err(AttemptFailure::protocol());
                }
            }
        }
        let mut downstream =
            ResponseHeader::build(status, None).map_err(AttemptFailure::transport)?;
        downstream
            .insert_header("content-type", mode.content_type())
            .map_err(AttemptFailure::transport)?;
        downstream
            .insert_header("x-request-id", ctx.request_id.as_str())
            .map_err(AttemptFailure::transport)?;
        downstream
            .insert_header("x-muxwing-revision", snapshot.config.revision.as_str())
            .map_err(AttemptFailure::transport)?;
        downstream
            .insert_header("cache-control", "no-store")
            .map_err(AttemptFailure::transport)?;
        if mode != ResponseMode::Buffered && !managed_audio {
            if matches!(delivery, OutputDelivery::Buffered { .. }) {
                return Err(AttemptFailure::protocol());
            }
            let session = session
                .as_deref_mut()
                .ok_or_else(AttemptFailure::protocol)?;
            // Close-delimited HTTP/1.1 bodies make an upstream truncation look like
            // successful EOF to SDKs. Chunk framing preserves failure semantics.
            if session.req_header().version == http::Version::HTTP_11 {
                downstream
                    .insert_header("transfer-encoding", "chunked")
                    .map_err(AttemptFailure::transport)?;
            }
            let mut pending = BytesMut::new();
            let mut header = Some(downstream);
            let mut terminated = false;
            let max_pending_bytes = if audio_stream {
                snapshot.config.limits.max_response_bytes
            } else {
                snapshot.config.limits.max_event_bytes
            };
            let mut undecoded_bytes = 0usize;
            let mut remaining_audio_bytes = snapshot.config.limits.max_response_bytes;
            while let Some(chunk) = wait_first_response(
                if ctx.output_committed {
                    None
                } else {
                    first_response_deadline
                },
                wait_upstream(Some(session), upstream.read_response_body()),
            )
            .await?
            {
                undecoded_bytes = undecoded_bytes.saturating_add(chunk.len());
                let wire_chunk_bytes = chunk.len();
                memory
                    .payload(undecoded_bytes + pending.len())
                    .map_err(AttemptFailure::capacity)?;
                let decoded = decoder.stream(chunk);
                // A failed decode can still carry billable usage from the upstream.
                accounting.observe(decoder.metadata());
                let decoded = decoded
                    .map_err(|error| AttemptFailure::decode(error, decoder.metadata().failed))?;
                let mut chunk = decoded.bytes;
                if !chunk.is_empty() {
                    undecoded_bytes = wire_chunk_bytes;
                }
                memory
                    .payload(undecoded_bytes + pending.len() + chunk.len())
                    .map_err(AttemptFailure::capacity)?;
                if audio_stream {
                    // Audio is bounded across the entire response, not per network chunk.
                    remaining_audio_bytes = remaining_audio_bytes
                        .checked_sub(chunk.len())
                        .ok_or_else(AttemptFailure::protocol)?;
                    if decoded.terminal {
                        return Err(AttemptFailure::protocol());
                    }
                }
                if decoded.terminal {
                    // Validate the complete terminal frame before forwarding it. SDKs may
                    // close immediately afterwards; that is completion, not cancellation.
                    let final_bytes = decoder.finish_stream().map_err(|error| {
                        AttemptFailure::decode(error, decoder.metadata().failed)
                    })?;
                    if final_bytes.len() > snapshot.config.limits.max_event_bytes {
                        return Err(AttemptFailure::protocol());
                    }
                    accounting.observe(decoder.metadata());
                    if !final_bytes.is_empty() {
                        let mut complete = BytesMut::from(chunk.as_ref());
                        complete.extend_from_slice(&final_bytes);
                        chunk = complete.freeze();
                    }
                    upstream_completed(accounting, decoder.as_ref(), false);
                    permit.release();
                }
                if !ctx.output_committed {
                    if chunk.len() > max_pending_bytes.saturating_sub(pending.len()) {
                        return Err(AttemptFailure::protocol());
                    }
                    pending.extend_from_slice(&chunk);
                    if !decoded.has_output {
                        continue;
                    }
                    ctx.output_committed = true;
                    accounting.first_output();
                    session
                        .write_response_header(
                            Box::new(header.take().ok_or_else(AttemptFailure::protocol)?),
                            false,
                        )
                        .await
                        .map_err(AttemptFailure::downstream)?;
                    session
                        .write_response_body(Some(pending.split().freeze()), decoded.terminal)
                        .await
                        .map_err(AttemptFailure::downstream)?;
                } else {
                    session
                        .write_response_body(Some(chunk), decoded.terminal)
                        .await
                        .map_err(AttemptFailure::downstream)?;
                }
                if decoded.terminal {
                    terminated = true;
                    break;
                }
            }
            if !terminated {
                let mut final_bytes = decoder
                    .finish_stream()
                    .map_err(|error| AttemptFailure::decode(error, decoder.metadata().failed))?;
                if final_bytes.len() > max_pending_bytes.saturating_sub(pending.len())
                    || (audio_stream && final_bytes.len() > remaining_audio_bytes)
                {
                    return Err(AttemptFailure::protocol());
                }
                accounting.observe(decoder.metadata());
                upstream_completed(accounting, decoder.as_ref(), false);
                permit.release();
                if !ctx.output_committed {
                    if final_bytes.is_empty() {
                        return Err(AttemptFailure::protocol());
                    }
                    ctx.output_committed = true;
                    accounting.first_output();
                    pending.extend_from_slice(&final_bytes);
                    final_bytes = pending.split().freeze();
                    session
                        .write_response_header(
                            Box::new(header.take().ok_or_else(AttemptFailure::protocol)?),
                            false,
                        )
                        .await
                        .map_err(AttemptFailure::downstream)?;
                }
                session
                    .write_response_body((!final_bytes.is_empty()).then_some(final_bytes), true)
                    .await
                    .map_err(AttemptFailure::downstream)?;
            }
            if decoder.metadata().failed {
                return Err(AttemptFailure::protocol());
            }
        } else {
            let mut media_partial = false;
            let mut body = BytesMut::new();
            let mut reservation = match delivery {
                OutputDelivery::Buffered { budget, .. } => Some(budget.reserve()),
                OutputDelivery::Direct => None,
            };
            while let Some(chunk) = wait_first_response(
                first_response_deadline,
                wait_upstream(session.as_deref_mut(), upstream.read_response_body()),
            )
            .await?
            {
                let chunk = if managed_audio {
                    let decoded = decoder.stream(chunk);
                    accounting.observe(decoder.metadata());
                    let decoded = decoded.map_err(|error| {
                        AttemptFailure::decode(error, decoder.metadata().failed)
                    })?;
                    if decoded.terminal {
                        return Err(AttemptFailure::protocol());
                    }
                    decoded.bytes
                } else {
                    chunk
                };
                if chunk.len()
                    > snapshot
                        .config
                        .limits
                        .max_response_bytes
                        .saturating_sub(body.len())
                {
                    return Err(AttemptFailure::protocol());
                }
                if managed_audio
                    && chunk.len()
                        > snapshot
                            .config
                            .media
                            .as_ref()
                            .ok_or_else(|| {
                                super::images::failure(muxwing_core::media::MediaError::Unavailable)
                            })?
                            .limits
                            .max_object_bytes
                            .saturating_sub(body.len())
                {
                    return Err(super::images::failure(
                        muxwing_core::media::MediaError::TooLarge,
                    ));
                }
                if let Some(reservation) = &mut reservation {
                    reservation
                        .resize(body.len() + chunk.len())
                        .map_err(|_| AttemptFailure::protocol())?;
                }
                memory
                    .payload(body.len() + chunk.len())
                    .map_err(AttemptFailure::capacity)?;
                body.extend_from_slice(&chunk);
            }
            let body = if let ResponseMode::AudioStream(format) = mode {
                let final_bytes = decoder
                    .finish_stream()
                    .map_err(|error| AttemptFailure::decode(error, decoder.metadata().failed))?;
                let limit = snapshot.config.limits.max_response_bytes.min(
                    snapshot
                        .config
                        .media
                        .as_ref()
                        .ok_or_else(|| {
                            super::images::failure(muxwing_core::media::MediaError::Unavailable)
                        })?
                        .limits
                        .max_object_bytes,
                );
                if final_bytes.len() > limit.saturating_sub(body.len()) {
                    return Err(super::images::failure(
                        muxwing_core::media::MediaError::TooLarge,
                    ));
                }
                memory
                    .payload(body.len() + final_bytes.len())
                    .map_err(AttemptFailure::capacity)?;
                body.extend_from_slice(&final_bytes);
                Ok(DecodedResponse::Audio {
                    bytes: body.freeze(),
                    format,
                })
            } else {
                decoder.decode_buffered(body.freeze())
            };
            accounting.observe(decoder.metadata());
            let mut body =
                body.map_err(|error| AttemptFailure::decode(error, decoder.metadata().failed))?;
            // The submission response is fully consumed. Return this connection
            // before object storage work or long-operation polling begins.
            if upstream.response_done() {
                self.connector
                    .release_http_session(upstream, &peer, Some(Duration::from_secs(60)))
                    .await;
            }
            if matches!(body, DecodedResponse::Pending) {
                // Submission metadata (especially the operation ID) was observed
                // above, before awaiting queries that can time out or be cancelled.
                let completed = wait_connected(session.as_deref_mut(), async {
                    decoder.resolve_pending(&memory).await.map_err(|error| {
                        if matches!(error, AdapterError::BufferCapacity) {
                            AttemptFailure::capacity(error.into())
                        } else if Instant::now() >= deadline {
                            AttemptFailure::deadline()
                        } else {
                            AttemptFailure::protocol()
                        }
                    })
                })
                .await;
                accounting.observe(decoder.metadata());
                body = completed?;
            }
            // Pending provider jobs retain their permit until inference actually completes.
            if !matches!(body, DecodedResponse::Pending) {
                permit.release();
            }
            let body = match body {
                DecodedResponse::Video(task) => {
                    if !matches!(delivery, OutputDelivery::Buffered { .. }) {
                        return Err(AttemptFailure::protocol());
                    }
                    let body =
                        serde_json::to_vec(&task.video).map_err(|_| AttemptFailure::protocol())?;
                    ctx.video_task = Some(*task);
                    bytes::Bytes::from(body)
                }
                DecodedResponse::Pending => return Err(AttemptFailure::protocol()),
                DecodedResponse::Json(body) => {
                    if ctx.media_options.upload_to_storage
                        && matches!(
                            accounting.event.endpoint.as_str(),
                            "images/generations" | "images/edits"
                        )
                    {
                        let (body, partial) = wait_connected(
                            session.as_deref_mut(),
                            super::images::deliver_json(
                                body,
                                decoder.metadata(),
                                snapshot,
                                &accounting.event,
                                &ctx.media_options,
                                deadline,
                                memory.clone(),
                            ),
                        )
                        .await?;
                        media_partial = partial;
                        body
                    } else {
                        body
                    }
                }
                DecodedResponse::Content {
                    bytes,
                    content_type,
                } => {
                    if !matches!(delivery, OutputDelivery::Direct) {
                        return Err(AttemptFailure::protocol());
                    }
                    downstream
                        .insert_header("content-type", content_type)
                        .map_err(AttemptFailure::transport)?;
                    bytes
                }
                DecodedResponse::Audio { bytes, format } => {
                    if !matches!(delivery, OutputDelivery::Direct) {
                        return Err(AttemptFailure::protocol());
                    }
                    if ctx.media_options.upload_to_storage {
                        let body = wait_connected(
                            session.as_deref_mut(),
                            super::speech::deliver(
                                bytes,
                                format,
                                snapshot,
                                &accounting.event,
                                &ctx.media_options,
                                deadline,
                            ),
                        )
                        .await?;
                        downstream
                            .insert_header("content-type", "application/json")
                            .map_err(AttemptFailure::transport)?;
                        body
                    } else {
                        downstream
                            .insert_header("content-type", format.content_type())
                            .map_err(AttemptFailure::transport)?;
                        bytes
                    }
                }
                DecodedResponse::Images(images) => {
                    let (body, partial) = wait_connected(
                        session.as_deref_mut(),
                        super::images::deliver(
                            images,
                            decoder.metadata(),
                            snapshot,
                            &accounting.event,
                            &ctx.media_options,
                            deadline,
                        ),
                    )
                    .await?;
                    media_partial = partial;
                    body
                }
            };
            if decoder.metadata().failed || body.len() > snapshot.config.limits.max_response_bytes {
                return Err(AttemptFailure::protocol());
            }
            memory
                .payload(body.len())
                .map_err(AttemptFailure::capacity)?;
            accounting.first_output();
            upstream_completed(accounting, decoder.as_ref(), media_partial);
            match delivery {
                OutputDelivery::Buffered { response, .. } => {
                    let mut reservation = reservation.ok_or_else(AttemptFailure::protocol)?;
                    reservation
                        .resize(body.len())
                        .map_err(|_| AttemptFailure::protocol())?;
                    **response = Some(BufferedResponse {
                        body,
                        reservation,
                        memory,
                    });
                }
                OutputDelivery::Direct => {
                    let session = session.ok_or_else(AttemptFailure::protocol)?;
                    downstream
                        .insert_header("content-length", body.len().to_string())
                        .map_err(AttemptFailure::transport)?;
                    ctx.output_committed = true;
                    session
                        .write_response_header(Box::new(downstream), false)
                        .await
                        .map_err(AttemptFailure::downstream)?;
                    session
                        .write_response_body(Some(body), true)
                        .await
                        .map_err(AttemptFailure::downstream)?;
                }
            }
            return Ok(if decoder.metadata().partial || media_partial {
                AttemptCompletion::Partial
            } else {
                AttemptCompletion::Complete
            });
        }
        // A terminal SSE event can precede the HTTP/1 zero chunk. Poll once for
        // already available framing, without waiting for a slow or stalled peer.
        // Never pool a session containing extra body data or a framing error.
        let reusable = upstream.response_done()
            || (upstream.as_http1().is_some()
                && matches!(upstream.read_response_body().now_or_never(), Some(Ok(None)))
                && upstream.response_done());
        if reusable {
            self.connector
                .release_http_session(upstream, &peer, Some(Duration::from_secs(60)))
                .await;
        }
        Ok(if decoder.metadata().partial {
            AttemptCompletion::Partial
        } else {
            AttemptCompletion::Complete
        })
    }
}
