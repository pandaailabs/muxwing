//! Shared image/video reference upload, independent of any model provider.
use super::videos::media_error;
use crate::{
    context::RequestContext,
    execution::{ExecutionEngine, ExecutionError},
    request::multipart,
    response::{send_execution_error, send_json},
    routes::*,
};
use muxwing_core::{
    media::{MediaObject, MediaType, MediaUploadOptions, UploadContext},
    providers::Operation,
};
use pingora::{Result, prelude::Session};
use serde_json::json;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

pub(super) fn register(routes: &mut RouteBuilder, engine: Arc<ExecutionEngine>) {
    routes.register(
        http::Method::POST,
        "/v1/media/uploads",
        RoutePolicy {
            access: Access::ApiKey,
            availability: Availability::Ready,
        },
        Upload(engine),
    );
}
struct Upload(Arc<ExecutionEngine>);
#[async_trait::async_trait]
impl RouteHandler for Upload {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        request: HandlerContext<'_>,
    ) -> Result<()> {
        let caller = request.caller()?;
        let result = async {
            let _admission = self
                .0
                .admit(Operation::VideoGenerations, &request.snapshot.config.limits)?;
            let config = request
                .snapshot
                .config
                .media
                .as_ref()
                .ok_or_else(unavailable)?;
            let media = request.snapshot.media.as_ref().ok_or_else(unavailable)?;
            let memory = self.0.buffers.reserve(true);
            let mut form = multipart::read_form(session, request.snapshot, &memory).await?;
            let mut file = None;
            let mut options = None;
            while let Some(field) = form.next_field().await.map_err(|_| invalid())? {
                let name = field.name().ok_or_else(invalid)?.to_owned();
                let data = field.bytes().await.map_err(|_| invalid())?;
                match name.as_str() {
                    "file" if file.is_none() && !data.is_empty() => {
                        if data.len() > config.limits.max_object_bytes {
                            return Err(ExecutionError::new(
                                413,
                                "media_too_large",
                                "Media exceeds the configured upload limit",
                            ));
                        }
                        file = Some(data);
                    }
                    "muxwing" if options.is_none() => {
                        #[derive(serde::Deserialize)]
                        #[serde(deny_unknown_fields)]
                        struct Options {
                            media: MediaUploadOptions,
                        }
                        options = Some(
                            serde_json::from_slice::<Options>(&data)
                                .map_err(|_| invalid())?
                                .media,
                        );
                    }
                    _ => return Err(invalid()),
                }
            }
            let bytes = file.ok_or_else(invalid)?;
            let mut options = options.unwrap_or_default();
            options.upload_to_storage = true;
            options.validate(config).map_err(|_| invalid())?;
            let content_type = if bytes.len() >= 12 && &bytes[4..8] == b"ftyp" {
                MediaType::Mp4
            } else {
                match image::guess_format(&bytes).map_err(|_| invalid())? {
                    image::ImageFormat::Png => MediaType::Png,
                    image::ImageFormat::Jpeg => MediaType::Jpeg,
                    image::ImageFormat::WebP => MediaType::Webp,
                    image::ImageFormat::Gif => MediaType::Gif,
                    _ => return Err(invalid()),
                }
            };
            let stored = media
                .upload(
                    UploadContext {
                        caller: &caller.id,
                        request_id: &ctx.request_id,
                        attempt_id: "media-upload",
                        asset_index: 0,
                        options: &options,
                    },
                    MediaObject {
                        bytes,
                        content_type,
                    },
                    Instant::now() + Duration::from_millis(config.limits.total_timeout_ms),
                )
                .await
                .map_err(media_error)?;
            Ok(json!({"object":"media","url":stored.url,"muxwing":{"media":stored}}))
        }
        .await;
        match result {
            Ok(value) => send_json(session, ctx, 200, &value).await,
            Err(error) => {
                ctx.business_failed = true;
                send_execution_error(session, ctx, error).await
            }
        }
    }
}
fn unavailable() -> ExecutionError {
    ExecutionError::new(
        503,
        "media_storage_unavailable",
        "Media storage is not configured",
    )
}
fn invalid() -> ExecutionError {
    ExecutionError::new(
        400,
        "invalid_media_upload",
        "Expected one image or MP4 file and optional muxwing.media options",
    )
}
