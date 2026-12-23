use crate::{
    context::RequestContext,
    response::send_json,
    routes::{Access, Availability, HandlerContext, RouteBuilder, RouteHandler, RoutePolicy},
};
use async_trait::async_trait;
use http::Method;
use muxwing_core::control::ControlStatus;
use pingora::{Result, prelude::Session};
use serde_json::json;
use std::sync::Arc;

pub fn register(routes: &mut RouteBuilder, control: Arc<ControlStatus>) {
    let policy = RoutePolicy {
        access: Access::Public,
        availability: Availability::Always,
    };
    routes.register(Method::GET, "/health", policy, Liveness);
    routes.register(Method::GET, "/health/live", policy, Liveness);
    routes.register(Method::GET, "/health/ready", policy, Readiness { control });
}

struct Liveness;
#[async_trait]
impl RouteHandler for Liveness {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        request: HandlerContext<'_>,
    ) -> Result<()> {
        send_json(
            session,
            ctx,
            200,
            &json!({"status":"ok", "revision":request.snapshot.config.revision}),
        )
        .await
    }
}

struct Readiness {
    control: Arc<ControlStatus>,
}
#[async_trait]
impl RouteHandler for Readiness {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        request: HandlerContext<'_>,
    ) -> Result<()> {
        let ready = self.control.ready();
        send_json(
            session,
            ctx,
            if ready { 200 } else { 503 },
            &json!({
                "status":if ready { "ok" } else { "unavailable" },
                "revision":request.snapshot.config.revision,
            }),
        )
        .await
    }
}
