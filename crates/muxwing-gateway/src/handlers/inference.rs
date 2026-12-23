use crate::{
    context::RequestContext,
    execution::{ExecutionEngine, ExecutionError},
    planning::{DecisionsPlanner, DirectPlanner, ImagePlanner, ResponsesPlanner},
    request::{
        JsonRequestReader, RequestReader,
        multipart::{ImageEditRequestReader, transcription::TranscriptionRequestReader},
    },
    response::send_execution_error,
    routes::{Access, Availability, HandlerContext, RouteBuilder, RouteHandler, RoutePolicy},
};
use async_trait::async_trait;
use http::Method;
use muxwing_core::{
    planning::{PlanningLimits, RequestPlanner},
    providers::Operation,
};
use pingora::{Result, prelude::Session};
use std::sync::Arc;

pub(crate) mod media;

pub fn register(routes: &mut RouteBuilder, engine: Arc<ExecutionEngine>) {
    let policy = RoutePolicy {
        access: Access::ApiKey,
        availability: Availability::Ready,
    };
    let direct: Arc<dyn RequestPlanner> = Arc::new(DirectPlanner);
    let images: Arc<dyn RequestPlanner> = Arc::new(ImagePlanner);
    let responses: Arc<dyn RequestPlanner> = Arc::new(ResponsesPlanner);
    let decisions: Arc<dyn RequestPlanner> = Arc::new(DecisionsPlanner);
    for (path, endpoint, planner) in [
        ("/v1/chat/completions", Operation::Chat, direct.clone()),
        ("/v1/responses", Operation::Responses, responses),
        ("/v1/decisions", Operation::Decisions, decisions),
        ("/v1/embeddings", Operation::Embeddings, direct.clone()),
        ("/v1/audio/speech", Operation::Speech, direct.clone()),
        (
            "/v1/images/generations",
            Operation::ImageGenerations,
            images.clone(),
        ),
    ] {
        routes.register(
            Method::POST,
            path,
            policy,
            Inference {
                engine: engine.clone(),
                endpoint,
                reader: Arc::new(JsonRequestReader),
                planner,
            },
        );
    }
    routes.register(
        Method::POST,
        "/v1/images/edits",
        policy,
        Inference {
            engine: engine.clone(),
            endpoint: Operation::ImageEdits,
            reader: Arc::new(ImageEditRequestReader),
            planner: images,
        },
    );
    routes.register(
        Method::POST,
        "/v1/audio/transcriptions",
        policy,
        Inference {
            engine,
            endpoint: Operation::Transcription,
            reader: Arc::new(TranscriptionRequestReader),
            planner: direct,
        },
    );
}

struct Inference {
    engine: Arc<ExecutionEngine>,
    endpoint: Operation,
    reader: Arc<dyn RequestReader>,
    planner: Arc<dyn RequestPlanner>,
}
#[async_trait]
impl RouteHandler for Inference {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        request: HandlerContext<'_>,
    ) -> Result<()> {
        let caller = request.caller()?;
        let snapshot = request.snapshot;
        let _permit = match self.engine.admit(self.endpoint, &snapshot.config.limits) {
            Ok(permit) => permit,
            Err(error) => return send_execution_error(session, ctx, error).await,
        };
        let memory = self.engine.buffers.reserve(self.endpoint.is_media());
        let mut body = match self.reader.read(session, snapshot, &memory).await {
            Ok(body) => body,
            Err(error) => return send_execution_error(session, ctx, error).await,
        };
        if !snapshot.model_allowed(caller, &body.model) {
            return send_execution_error(
                session,
                ctx,
                ExecutionError::new(404, "model_not_found", "Model not found"),
            )
            .await;
        }
        if let Err(error) = crate::request::usage::configure(&mut body, ctx) {
            return send_execution_error(session, ctx, error).await;
        }
        if let Err(error) = crate::request::routing::configure(&mut body, snapshot, ctx) {
            return send_execution_error(session, ctx, error).await;
        }
        snapshot.config.models[&body.model]
            .defaults
            .apply(self.endpoint, &mut body);
        if let Err(error) = snapshot.config.models[&body.model]
            .parameters
            .apply(self.endpoint, &mut body)
        {
            return send_execution_error(session, ctx, error.into()).await;
        }
        if let Err(error) =
            crate::request::image_processing::configure(&mut body, self.endpoint, snapshot, &memory)
        {
            return send_execution_error(session, ctx, error).await;
        }
        ctx.media_options = match media::configure(&mut body, self.endpoint, snapshot) {
            Ok(options) => options,
            Err(error) => return send_execution_error(session, ctx, error).await,
        };
        ctx.model = body.model.clone();
        // Normalize uploaded reference images once, before planning and provider
        // selection. Every fallback sees the same supported bytes.
        let _image_memory = if self.endpoint == Operation::ImageEdits {
            match self
                .engine
                .image_references
                .normalize(&mut body, &snapshot.config.limits, &self.engine.buffers)
                .await
            {
                Ok(memory) => memory,
                Err(error) => return send_execution_error(session, ctx, error).await,
            }
        } else {
            None
        };
        let plan = match self.planner.plan(
            body,
            PlanningLimits {
                max_images: snapshot.config.limits.max_images_per_request,
                max_response_bytes: snapshot.config.limits.max_response_bytes,
                image_concurrency: snapshot.config.limits.image_batch_concurrency,
            },
        ) {
            Ok(plan) => plan,
            Err(error) => {
                return send_execution_error(session, ctx, ExecutionError::from(error)).await;
            }
        };
        if let Err(error) = self
            .engine
            .execute(
                session,
                ctx,
                snapshot.clone(),
                &caller.id,
                self.endpoint,
                plan,
            )
            .await
        {
            ctx.business_failed = true;
            if ctx.output_committed {
                ctx.failure = Some(error);
                session.shutdown().await;
            } else {
                send_execution_error(session, ctx, error).await?;
            }
        }
        Ok(())
    }
}
