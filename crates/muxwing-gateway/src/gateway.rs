use crate::{
    context::RequestContext,
    execution::ExecutionError,
    metrics::Metrics,
    response::{send_execution_error, send_json, send_json_with_headers},
    routes::{Access, Availability, HandlerContext, RouteMatch, RouteRegistry},
};
use async_trait::async_trait;
use muxwing_config::{ConfigStore, RequestLogFacts, RequestLogLevel};
use muxwing_core::{control::ControlStatus, protocol::ErrorResponse};
use pingora::prelude::*;
use std::{sync::Arc, time::Duration};

/// Pingora lifecycle and shared request policies. Endpoint behavior lives in handlers.
pub struct Gateway {
    config: Arc<ConfigStore>,
    control: Arc<ControlStatus>,
    routes: RouteRegistry,
    metrics: Option<Arc<Metrics>>,
    operator: Option<String>,
}

impl Gateway {
    pub fn new(
        config: Arc<ConfigStore>,
        control: Arc<ControlStatus>,
        routes: RouteRegistry,
    ) -> Self {
        Self {
            config,
            control,
            routes,
            metrics: None,
            operator: None,
        }
    }

    pub fn with_operator(mut self, operator: Option<String>) -> Self {
        self.operator = operator;
        self
    }
    pub fn with_metrics(mut self, metrics: Arc<Metrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }
}

#[async_trait]
impl ProxyHttp for Gateway {
    type CTX = RequestContext;

    fn new_ctx(&self) -> Self::CTX {
        RequestContext::default()
    }

    async fn request_filter(&self, session: &mut Session, ctx: &mut Self::CTX) -> Result<bool> {
        ctx.client_request_id = session
            .req_header()
            .headers
            .get("x-client-request-id")
            .and_then(|value| value.to_str().ok())
            .filter(|value| {
                !value.is_empty()
                    && value.len() <= 128
                    && value
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"-_.:".contains(&b))
            })
            .map(str::to_owned);
        let snapshot = self.config.snapshot();
        // Every route, including errors and diagnostics, shares the pinned
        // response-write budget. Inference also retains its total deadline.
        session
            .as_downstream_mut()
            .set_write_timeout(Some(Duration::from_millis(
                snapshot.config.limits.response_write_timeout_ms,
            )));
        let path = session.req_header().uri.path().to_owned();
        let matched = self.routes.resolve(&session.req_header().method, &path);
        if let Some(metrics) = &self.metrics {
            let template = match &matched {
                RouteMatch::Found { template, .. }
                | RouteMatch::MethodNotAllowed { template, .. } => template,
                RouteMatch::NotFound => "unknown",
            };
            ctx.http_observation =
                Some(metrics.begin_http(session.req_header().method.as_str(), template));
        }
        // Unknown paths/methods remain protected; they do not disclose API structure.
        let access = match &matched {
            RouteMatch::Found { route, .. } => route.policy.access,
            _ => Access::ApiKey,
        };
        let caller = session
            .req_header()
            .headers
            .get("authorization")
            .and_then(|h| h.to_str().ok())
            .and_then(|s| s.strip_prefix("Bearer "))
            .and_then(|token| snapshot.authenticate(token));
        if access == Access::ApiKey && caller.is_none() {
            send_json(
                session,
                ctx,
                401,
                &ErrorResponse::new("Invalid API key", "authentication_error", "invalid_api_key"),
            )
            .await?;
            return Ok(true);
        }
        if path.starts_with("/internal/")
            && caller.is_none_or(|c| self.operator.as_deref() != Some(c.id.0.as_str()))
        {
            send_json(
                session,
                ctx,
                403,
                &ErrorResponse::new("Forbidden", "permission_error", "forbidden"),
            )
            .await?;
            return Ok(true);
        }
        match matched {
            RouteMatch::Found { route, params, .. } => {
                let _active = if route.policy.availability == Availability::Ready {
                    let Some(permit) = self.control.admit() else {
                        send_execution_error(
                            session,
                            ctx,
                            ExecutionError::new(503, "gateway_draining", "Gateway is draining"),
                        )
                        .await?;
                        return Ok(true);
                    };
                    Some(permit)
                } else {
                    None
                };
                route
                    .handler
                    .handle(
                        session,
                        ctx,
                        HandlerContext {
                            snapshot: &snapshot,
                            params: &params,
                            caller,
                        },
                    )
                    .await?;
            }
            RouteMatch::MethodNotAllowed { allow, .. } => {
                send_json_with_headers(
                    session,
                    ctx,
                    405,
                    &ErrorResponse::new(
                        "Method not allowed",
                        "invalid_request_error",
                        "method_not_allowed",
                    ),
                    &[("allow", allow)],
                )
                .await?;
            }
            RouteMatch::NotFound => {
                send_json(
                    session,
                    ctx,
                    404,
                    &ErrorResponse::new(
                        "Endpoint not available",
                        "invalid_request_error",
                        "not_found",
                    ),
                )
                .await?;
            }
        }
        Ok(true)
    }

    async fn logging(&self, session: &mut Session, error: Option<&Error>, ctx: &mut Self::CTX) {
        let status = session
            .response_written()
            .map(|response| response.status.as_u16());
        let failed = ctx.business_failed || error.is_some() || status.is_none_or(|s| s >= 400);
        if let Some(failure) = ctx.failure.as_mut() {
            failure.log_attempt(true);
        }
        let failure = ctx.failure.as_ref();
        let upstream = failure.and_then(|e| e.upstream.as_deref());
        macro_rules! log_request {
            ($level:expr) => {
                tracing::event!(
                    $level,
                    request_id = %ctx.request_id,
                    method = %session.req_header().method,

                    status_code = status,
                    elapsed_ms = ctx.started_at.elapsed().as_secs_f64() * 1000.0,
                    business_failed = ctx.business_failed,
                    transport_error = error.is_some(),
                    model = failure.map(|_| ctx.model.as_str()),
                    code = failure.map(|e| e.code),
                    error_status = failure.map(|e| e.status),
                    committed = failure.map(|_| ctx.output_committed),
                    attempt_id = upstream.and_then(|u| u.attempt_id()),
                    provider = upstream.map(|u| u.provider.as_str()),
                    account = upstream.map(|u| u.account.as_str()),
                    deployment = upstream.map(|u| u.deployment.as_str()),
                    upstream_model = upstream.map(|u| u.upstream_model.as_str()),
                    upstream_status = upstream.and_then(|u| u.upstream_status),
                    error_body_state = upstream.and_then(|u| u.state),
                    "http_request"
                )
            };
        }
        // Classify only the log. Keep the original failure signal for metrics and tracing.
        match request_level(&self.config, failed, error.is_some(), ctx) {
            tracing::Level::ERROR => log_request!(tracing::Level::ERROR),
            tracing::Level::WARN => log_request!(tracing::Level::WARN),
            _ => log_request!(tracing::Level::INFO),
        }
        if let Some(observation) = ctx.http_observation.take() {
            observation.finish(status, failed);
        }
    }

    async fn upstream_peer(
        &self,
        _session: &mut Session,
        _ctx: &mut Self::CTX,
    ) -> Result<Box<HttpPeer>> {
        Error::e_explain(
            ErrorType::InternalError,
            "request was not handled by a registered route",
        )
    }
}

fn request_level(
    config: &ConfigStore,
    failed: bool,
    transport_error: bool,
    ctx: &RequestContext,
) -> tracing::Level {
    use tracing::Level;
    if !failed {
        return Level::INFO;
    }
    let Some(error) = &ctx.failure else {
        return Level::ERROR;
    };
    failure_level(config, error, transport_error, ctx.output_committed)
}

pub(crate) fn failure_level(
    config: &ConfigStore,
    error: &ExecutionError,
    transport_error: bool,
    committed: bool,
) -> tracing::Level {
    use tracing::Level;
    // HTTP 200/101 can already be on the wire. A terminal failure then
    // interrupts the stream, even when its execution status is a 4xx.
    // Only a confirmed client disconnect may still use the configured level.
    if committed && !error.is_client_disconnect() {
        return Level::ERROR;
    }
    let upstream = error.upstream.as_deref();
    // Read the latest policy at completion. No extra snapshot for healthy requests.
    let facts = RequestLogFacts {
        code: error.code,
        status: error.status,
        transport_error,
        provider: upstream.map(|u| u.provider.as_str()),
        upstream_status: upstream.and_then(|u| u.upstream_status),
        upstream_code: upstream.and_then(|u| u.code.as_deref()),
        upstream_message: upstream.and_then(|u| u.message.as_deref()),
    };
    match config.snapshot().config.request_log_level(&facts) {
        RequestLogLevel::Warn => Level::WARN,
        RequestLogLevel::Info => Level::INFO,
        RequestLogLevel::Error => Level::ERROR,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use muxwing_config::{Config, ConfigCompiler, Snapshot};
    use muxwing_core::credentials::SecretRef;
    use tracing::Level;

    #[test]
    fn committed_failures_override_rules_except_for_client_disconnects() {
        let mut config: Config =
            serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
        config.callers[0].token = SecretRef::Inline("test-token".into());
        for account in config.accounts.values_mut() {
            account.credential = SecretRef::Inline("test-upstream".into());
        }
        config.request_log_rules = serde_json::from_value(serde_json::json!([
            {"level":"WARN","codes":["unsupported_parameter","invalid_request"],"statuses":[400]},
            {"level":"INFO","codes":["client_disconnected"],"statuses":[499]}
        ]))
        .unwrap();
        let store =
            ConfigStore::new(Snapshot::compile(config, &ConfigCompiler::default()).unwrap());
        for code in ["unsupported_parameter", "invalid_request"] {
            let mut ctx = RequestContext {
                failure: Some(ExecutionError::new(400, code, "test")),
                ..Default::default()
            };
            assert_eq!(request_level(&store, true, false, &ctx), Level::WARN);
            ctx.output_committed = true;
            assert_eq!(request_level(&store, true, false, &ctx), Level::ERROR);
        }
        let ctx = RequestContext {
            output_committed: true,
            failure: Some(ExecutionError::new(499, "client_disconnected", "test")),
            ..Default::default()
        };
        assert_eq!(request_level(&store, true, true, &ctx), Level::INFO);
    }
}
