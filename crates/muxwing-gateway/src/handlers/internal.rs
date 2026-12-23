use crate::{
    context::RequestContext,
    metrics::Metrics,
    response::send_json,
    routes::{Access, Availability, HandlerContext, RouteBuilder, RouteHandler, RoutePolicy},
};
use async_trait::async_trait;
use http::Method;
use muxwing_core::{control::ControlStatus, usage::UsageSink};
use pingora::{Error, ErrorType, Result, http::ResponseHeader, prelude::Session};
use serde_json::json;
use std::sync::Arc;

pub fn register(routes: &mut RouteBuilder, usage: Arc<dyn UsageSink>, control: Arc<ControlStatus>) {
    let policy = RoutePolicy {
        access: Access::ApiKey,
        availability: Availability::Always,
    };
    routes.register(Method::GET, "/internal/usage", policy, Usage { usage });
    routes.register(
        Method::GET,
        "/internal/control",
        policy,
        Control { control },
    );
}

pub fn register_metrics(routes: &mut RouteBuilder, metrics: Arc<Metrics>) {
    routes.register(
        Method::GET,
        "/internal/metrics",
        RoutePolicy {
            access: Access::ApiKey,
            availability: Availability::Always,
        },
        Prometheus { metrics },
    );
}

struct Prometheus {
    metrics: Arc<Metrics>,
}
#[async_trait]
impl RouteHandler for Prometheus {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        _request: HandlerContext<'_>,
    ) -> Result<()> {
        let body = self
            .metrics
            .render()
            .map_err(|_| Error::new(ErrorType::InternalError))?;
        let mut header = ResponseHeader::build(200, None)?;
        header.insert_header(
            "content-type",
            "application/openmetrics-text; version=1.0.0; charset=utf-8",
        )?;
        header.insert_header("content-length", body.len().to_string())?;
        header.insert_header("cache-control", "no-store")?;
        header.insert_header("x-request-id", ctx.request_id.as_str())?;
        session
            .write_response_header(Box::new(header), false)
            .await?;
        session.write_response_body(Some(body.into()), true).await
    }
}

struct Usage {
    usage: Arc<dyn UsageSink>,
}
#[async_trait]
impl RouteHandler for Usage {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        _request: HandlerContext<'_>,
    ) -> Result<()> {
        send_json(session, ctx, 200, &self.usage.metrics().snapshot()).await
    }
}

struct Control {
    control: Arc<ControlStatus>,
}
#[async_trait]
impl RouteHandler for Control {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        request: HandlerContext<'_>,
    ) -> Result<()> {
        let mut status = self.control.snapshot();
        status["revision"] = json!(request.snapshot.config.revision);
        status["require_encrypted"] = json!(
            request
                .snapshot
                .config
                .credential_encryption
                .require_encrypted
        );
        status["discovery"] = json!(
            request
                .snapshot
                .discovery
                .iter()
                .map(|(key, slot)| json!({
                    "service":key.service, "group":key.group, "healthy_instances":slot.len(),
                }))
                .collect::<Vec<_>>()
        );
        send_json(session, ctx, 200, &status).await
    }
}
