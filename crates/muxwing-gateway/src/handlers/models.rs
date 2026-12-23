use crate::{
    context::RequestContext,
    execution::ExecutionError,
    response::{send_execution_error, send_json},
    routes::{Access, Availability, HandlerContext, RouteBuilder, RouteHandler, RoutePolicy},
};
use async_trait::async_trait;
use http::Method;
use percent_encoding::percent_decode_str;
use pingora::{Result, prelude::Session};
use serde_json::{Value, json};

pub fn register(routes: &mut RouteBuilder) {
    let policy = RoutePolicy {
        access: Access::ApiKey,
        availability: Availability::Ready,
    };
    routes.register(Method::GET, "/v1/models", policy, ListModels);
    // OpenRouter and other model IDs may contain '/'. Decode only after route matching.
    routes.register(Method::GET, "/v1/models/{*model}", policy, RetrieveModel);
}

fn model(id: &str) -> Value {
    json!({"id":id, "object":"model", "created":0, "owned_by":"muxwing"})
}

struct ListModels;
#[async_trait]
impl RouteHandler for ListModels {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        request: HandlerContext<'_>,
    ) -> Result<()> {
        let caller = request.caller()?;
        let data: Vec<_> = request
            .snapshot
            .config
            .models
            .keys()
            .filter(|alias| request.snapshot.model_allowed(caller, alias))
            .map(|alias| model(alias))
            .collect();
        send_json(session, ctx, 200, &json!({"object":"list", "data":data})).await
    }
}

struct RetrieveModel;
#[async_trait]
impl RouteHandler for RetrieveModel {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        request: HandlerContext<'_>,
    ) -> Result<()> {
        let caller = request.caller()?;
        let alias =
            percent_decode_str(request.params.get("model").unwrap_or_default()).decode_utf8();
        match alias {
            Ok(alias) if request.snapshot.model_allowed(caller, &alias) => {
                send_json(session, ctx, 200, &model(&alias)).await
            }
            Ok(_) => {
                send_execution_error(
                    session,
                    ctx,
                    ExecutionError::new(404, "model_not_found", "Model not found"),
                )
                .await
            }
            Err(_) => {
                send_execution_error(
                    session,
                    ctx,
                    ExecutionError::new(400, "invalid_path", "Model path is not valid UTF-8"),
                )
                .await
            }
        }
    }
}
