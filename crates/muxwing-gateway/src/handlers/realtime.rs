use crate::{
    context::RequestContext,
    execution::{ExecutionEngine, ExecutionError},
    response::send_execution_error,
    routes::{Access, Availability, HandlerContext, RouteBuilder, RouteHandler, RoutePolicy},
};
use muxwing_core::providers::Operation;
use pingora::{Result, prelude::Session};
use std::sync::Arc;

pub fn register(routes: &mut RouteBuilder, engine: Arc<ExecutionEngine>) {
    routes.register(
        http::Method::GET,
        "/v1/realtime",
        RoutePolicy {
            access: Access::ApiKey,
            availability: Availability::Ready,
        },
        Realtime { engine },
    );
}

struct Realtime {
    engine: Arc<ExecutionEngine>,
}

#[async_trait::async_trait]
impl RouteHandler for Realtime {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        request: HandlerContext<'_>,
    ) -> Result<()> {
        let caller = request.caller()?;
        let query: Vec<_> = url::form_urlencoded::parse(
            session
                .req_header()
                .uri
                .query()
                .unwrap_or_default()
                .as_bytes(),
        )
        .collect();
        if query.len() != 1 || query[0].0 != "intent" || query[0].1 != "transcription" {
            return send_execution_error(
                session,
                ctx,
                ExecutionError::new(
                    400,
                    "unsupported_realtime_intent",
                    "Use intent=transcription for realtime ASR",
                ),
            )
            .await;
        }
        let _global = match self
            .engine
            .admit(Operation::Realtime, &request.snapshot.config.limits)
        {
            Ok(permit) => permit,
            Err(error) => return send_execution_error(session, ctx, error).await,
        };
        let Some(_realtime) = self
            .engine
            .realtime_admission
            .try_acquire(request.snapshot.config.limits.realtime.max_inflight)
        else {
            return send_execution_error(
                session,
                ctx,
                ExecutionError::new(
                    429,
                    "realtime_capacity",
                    "Realtime sessions are at capacity",
                ),
            )
            .await;
        };
        if let Err(error) = self
            .engine
            .execute_realtime(session, ctx, request.snapshot.clone(), caller)
            .await
        {
            ctx.business_failed = true;
            if !ctx.output_committed {
                send_execution_error(session, ctx, error).await?;
            } else {
                ctx.failure = Some(error);
                session.shutdown().await;
            }
        }
        Ok(())
    }
}
