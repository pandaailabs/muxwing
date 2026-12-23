//! OpenAI video jobs with caller ownership and a pinned upstream resource.
use crate::{
    context::RequestContext,
    execution::{ExecutionEngine, ExecutionError},
    request::{RequestReader, videos::VideoRequestReader},
    response::{send_execution_error, send_json},
    routes::{Access, Availability, HandlerContext, RouteBuilder, RouteHandler, RoutePolicy},
};
use async_trait::async_trait;
use http::Method;
use muxwing_config::{Caller, Snapshot};
use muxwing_core::{
    media::{MediaObject, MediaType, UploadContext},
    protocol::videos::{VideoMedia, VideoParameters, VideoStatus, VideoTaskBinding},
    providers::{OpenAiRequest, Operation},
};
use muxwing_state::videos::{Job, Repository};
use pingora::{Result, prelude::Session};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

mod artifact;
mod fallback;
use muxwing_state::videos::FallbackPhase;

#[derive(Clone, Copy)]
enum Action {
    Create,
    List,
    Retrieve,
    Delete,
    Content,
}
struct Videos {
    engine: Arc<ExecutionEngine>,
    action: Action,
}
pub fn register(routes: &mut RouteBuilder, engine: Arc<ExecutionEngine>) {
    let policy = RoutePolicy {
        access: Access::ApiKey,
        availability: Availability::Ready,
    };
    for (method, path, action) in [
        (Method::POST, "/v1/videos", Action::Create),
        (Method::GET, "/v1/videos", Action::List),
        (Method::GET, "/v1/videos/{video_id}", Action::Retrieve),
        (Method::DELETE, "/v1/videos/{video_id}", Action::Delete),
        (
            Method::GET,
            "/v1/videos/{video_id}/content",
            Action::Content,
        ),
    ] {
        routes.register(
            method,
            path,
            policy,
            Videos {
                engine: engine.clone(),
                action,
            },
        );
    }
    super::media::register(routes, engine);
}
#[async_trait]
impl RouteHandler for Videos {
    async fn handle(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        request: HandlerContext<'_>,
    ) -> Result<()> {
        let caller = request.caller()?;
        let result = self
            .run(
                session,
                ctx,
                request.snapshot,
                caller,
                request.params.get("video_id"),
            )
            .await;
        match result {
            Ok(Some(value)) => send_json(session, ctx, 200, &value).await,
            Ok(None) => Ok(()),
            Err(error) => {
                ctx.business_failed = true;
                if ctx.output_committed {
                    ctx.failure = Some(error);
                    session.shutdown().await;
                    Ok(())
                } else {
                    send_execution_error(session, ctx, error).await
                }
            }
        }
    }
}
impl Videos {
    async fn run(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        snapshot: &Snapshot,
        caller: &Caller,
        id: Option<&str>,
    ) -> std::result::Result<Option<Value>, ExecutionError> {
        let operation = match self.action {
            Action::Create | Action::Content => Operation::VideoGenerations,
            Action::Delete => Operation::VideoDelete,
            _ => Operation::VideoRetrieve,
        };
        let _admission = self.engine.admit(operation, &snapshot.config.limits)?;
        let store = muxwing_state::shared().ok_or_else(unavailable)?;
        let repo = Repository::new(store, &caller.id.0);
        if matches!(self.action, Action::Create) {
            return self
                .create(session, ctx, snapshot, caller, &repo)
                .await
                .map(Some);
        }
        let query = query(session)?;
        if matches!(self.action, Action::List) {
            if query
                .keys()
                .any(|k| !matches!(k.as_str(), "after" | "limit" | "order"))
            {
                return Err(invalid());
            }
            let limit = query
                .get("limit")
                .map(|v| v.parse::<usize>().map_err(|_| invalid()))
                .transpose()?
                .unwrap_or(20);
            if !(1..=100).contains(&limit) {
                return Err(invalid());
            }
            let asc = match query.get("order").map(String::as_str).unwrap_or("desc") {
                "asc" => true,
                "desc" => false,
                _ => return Err(invalid()),
            };
            if let Some(after) = query.get("after") {
                validate_id(after)?;
                if repo.get(after).await.map_err(|_| unavailable())?.is_none() {
                    return Err(invalid());
                }
            }
            let (jobs, more) = repo
                .list(query.get("after").map(String::as_str), limit, asc)
                .await
                .map_err(|_| unavailable())?;
            let data: Vec<_> = jobs
                .into_iter()
                .filter(|j| snapshot.model_allowed(caller, &j.task.video.model))
                .map(|j| j.task.video)
                .collect();
            return Ok(Some(
                json!({"object":"list","first_id":data.first().map(|v|&v.id),"last_id":data.last().map(|v|&v.id),"has_more":more,"data":data}),
            ));
        }
        let id = id.ok_or_else(not_found)?;
        validate_id(id)?;
        let mut job = repo
            .get(id)
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(not_found)?;
        if !snapshot.model_allowed(caller, &job.task.video.model) {
            return Err(not_found());
        }
        ctx.model = job.task.video.model.clone();
        ctx.business = job.business.clone();
        if matches!(self.action, Action::Delete) {
            let local = self.engine.video_deletion_policy(job.provider)
                == muxwing_core::protocol::videos::VideoDeletionPolicy::LocalAfterCompletion;
            if local && !job.task.video.status.terminal() {
                return Err(ExecutionError::new(
                    409,
                    "video_cancellation_unsupported",
                    "Provider cannot cancel a running video; query until completion before deleting",
                ));
            }
            if !query.is_empty() {
                return Err(invalid());
            }
            let lease = repo
                .lock(
                    id,
                    Duration::from_millis(
                        snapshot.config.models[&ctx.model].retry.total_timeout_ms + 5000,
                    ),
                )
                .await
                .map_err(|_| unavailable())?
                .ok_or_else(busy)?;
            let result = if local {
                Ok(())
            } else {
                let request = match bound_request(&job, snapshot) {
                    Ok(request) => request,
                    Err(error) => {
                        let _ = lease.release().await;
                        return Err(error);
                    }
                };
                self.engine
                    .collect_video(ctx, snapshot, &caller.id, Operation::VideoDelete, &request)
                    .await
                    .map(|_| ())
            };
            if let Err(error) = result {
                let _ = lease.release().await;
                return Err(error);
            }
            if !lease.remove(&repo, id).await.map_err(|_| unavailable())? {
                return Err(busy());
            }
            return Ok(Some(
                json!({"id":id,"object":"video.deleted","deleted":true}),
            ));
        }
        if matches!(self.action, Action::Content) {
            if query.keys().any(|k| k != "variant")
                || query.get("variant").is_some_and(|v| v != "video")
            {
                return Err(ExecutionError::new(
                    400,
                    "unsupported_variant",
                    "Only variant=video is supported",
                ));
            }
        } else if !query.is_empty() {
            return Err(invalid());
        }
        job = self.refresh(ctx, snapshot, caller, &repo, job).await?;
        if matches!(self.action, Action::Content) {
            if job.task.video.status != VideoStatus::Completed {
                return Err(ExecutionError::new(
                    409,
                    "video_not_completed",
                    "Video is not completed",
                ));
            }
            if job
                .task
                .video
                .expires_at
                .is_some_and(|v| v <= muxwing_state::now_ms() / 1000)
            {
                return Err(ExecutionError::new(
                    410,
                    "video_expired",
                    "Video download has expired",
                ));
            }
            if let Some(url) = &job.task.video.url {
                redirect_result(session, url).await.map_err(|_| {
                    ExecutionError::new(
                        502,
                        "video_redirect_failed",
                        "Could not deliver the native result URL",
                    )
                })?;
                ctx.output_committed = true;
            } else {
                artifact::stream(session, ctx, &self.engine, snapshot, &job).await?;
            }
            Ok(None)
        } else {
            Ok(Some(
                serde_json::to_value(job.task.video).map_err(|_| unavailable())?,
            ))
        }
    }
    async fn create(
        &self,
        session: &mut Session,
        ctx: &mut RequestContext,
        snapshot: &Snapshot,
        caller: &Caller,
        repo: &Repository,
    ) -> std::result::Result<Value, ExecutionError> {
        let memory = self.engine.buffers.reserve(true);
        let mut request = VideoRequestReader.read(session, snapshot, &memory).await?;
        if !snapshot.model_allowed(caller, &request.model) {
            return Err(ExecutionError::new(
                404,
                "model_not_found",
                "Model not found",
            ));
        }
        // Detect mutually exclusive caller inputs before model defaults add seconds.
        if request.fields.contains_key("seconds")
            && let Some(video) = &request.muxwing.video
            && serde_json::from_str::<Value>(video.get())
                .map_err(|_| invalid())?
                .get("num_frames")
                .is_some()
        {
            return Err(ExecutionError::new(
                400,
                "invalid_video_request",
                "Choose either seconds or num_frames",
            ));
        }
        ctx.model = request.model.clone();
        crate::request::usage::configure(&mut request, ctx)?;
        let routing = request.muxwing.routing.clone();
        crate::request::routing::configure(&mut request, snapshot, ctx)?;
        snapshot.config.models[&request.model]
            .defaults
            .apply(Operation::VideoGenerations, &mut request);
        snapshot.config.models[&request.model]
            .parameters
            .apply(Operation::VideoGenerations, &mut request)?;
        let media_options = super::inference::media::configure(
            &mut request,
            Operation::VideoGenerations,
            snapshot,
        )?;
        let backup =
            fallback::Backup::prepare(&self.engine, snapshot, &mut request, routing.as_deref())?;
        crate::request::image_processing::configure(
            &mut request,
            Operation::VideoGenerations,
            snapshot,
            &memory,
        )?;
        VideoParameters::parse(&request)?;
        repo.ready().await.map_err(|_| unavailable())?;
        let primary = self
            .engine
            .collect_video(
                ctx,
                snapshot,
                &caller.id,
                Operation::VideoGenerations,
                &request,
            )
            .await;
        let (mut task, target) = match primary {
            Ok(result) => result,
            Err(_) if backup.as_ref().is_some_and(|b| b.on_create(snapshot, ctx)) => {
                self.engine
                    .collect_video(
                        ctx,
                        snapshot,
                        &caller.id,
                        Operation::VideoGenerations,
                        &backup.as_ref().expect("matched policy").request,
                    )
                    .await?
            }
            Err(e) => return Err(e),
        };
        let backup = backup.filter(|b| {
            b.primary == target.deployment && task.video.status != VideoStatus::Completed
        });
        let fallback = backup
            .as_ref()
            .map(|b| b.record(snapshot, &target, &task.native_id))
            .transpose()?;
        task.video.id = format!("video_{}", uuid::Uuid::new_v4().simple());
        let account = snapshot.config.deployments[&target.deployment]
            .account
            .clone();
        let job = Job {
            fallback,
            task,
            deployment: target.deployment,
            account,
            provider: target.provider,
            target_binding: target.target_binding,
            expires_ms: muxwing_state::now_ms() + snapshot.config.videos.job_ttl_seconds * 1000,
            polled_ms: 0,
            media_options,
            business: ctx.business.clone(),
        };
        if repo
            .insert_with_input(&job, backup.as_ref().map(|b| b.input.as_str()))
            .await
            .is_err()
        {
            // Acceptance is final: a storage failure must never replay the billable POST.
            tracing::warn!(request_id=%ctx.request_id,video_id=job.id(),native_task_id=%job.task.native_id,deployment=%job.deployment,"accepted video could not be persisted");
            return Err(unavailable());
        }
        let job = if fallback::trigger(&job, snapshot, None).is_some() {
            self.refresh(ctx, snapshot, caller, repo, job).await?
        } else {
            job
        };
        serde_json::to_value(job.task.video).map_err(|_| unavailable())
    }
    async fn refresh(
        &self,
        ctx: &mut RequestContext,
        snapshot: &Snapshot,
        caller: &Caller,
        repo: &Repository,
        mut job: Job,
    ) -> std::result::Result<Job, ExecutionError> {
        if job.task.video.status.terminal()
            && fallback::trigger(&job, snapshot, None).is_none()
            && (!job.media_options.upload_to_storage
                || job.task.video.status == VideoStatus::Failed
                || job.task.video.muxwing.is_some()
                || job.task.video.url.is_some())
        {
            return Ok(job);
        }
        if muxwing_state::now_ms().saturating_sub(job.polled_ms)
            < snapshot.config.videos.poll_interval_ms
        {
            return Ok(job);
        }
        let ttl = snapshot.config.models[&job.task.video.model]
            .retry
            .total_timeout_ms
            + snapshot.config.videos.download_timeout_ms
            + snapshot
                .config
                .media
                .as_ref()
                .map_or(0, |c| c.limits.total_timeout_ms)
            + 5000;
        let Some(lease) = repo
            .lock(job.id(), Duration::from_millis(ttl))
            .await
            .map_err(|_| unavailable())?
        else {
            return Ok(job);
        };
        // Re-read after acquiring to observe another replica's refresh or deletion.
        job = repo
            .get(job.id())
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(not_found)?;
        if muxwing_state::now_ms().saturating_sub(job.polled_ms)
            < snapshot.config.videos.poll_interval_ms
        {
            lease.release().await.map_err(|_| unavailable())?;
            return Ok(job);
        }
        let result: std::result::Result<(), ExecutionError> = async {
            let mut trigger = fallback::trigger(&job, snapshot, None);
            if job
                .fallback
                .as_ref()
                .is_some_and(|f| f.phase == FallbackPhase::Submitting)
            {
                fallback::uncertain(&mut job);
            } else if !job.task.video.status.terminal() {
                let request = bound_request(&job, snapshot)?;
                let polled = self
                    .engine
                    .collect_video(
                        ctx,
                        snapshot,
                        &caller.id,
                        Operation::VideoRetrieve,
                        &request,
                    )
                    .await;
                match polled {
                    Ok((mut task, _)) => {
                        task.video.id = job.id().into();
                        task.video.created_at = job.task.video.created_at;
                        job.task = task;
                        trigger = fallback::trigger(&job, snapshot, None);
                    }
                    Err(error) => {
                        trigger = fallback::trigger(&job, snapshot, ctx.video_http_error.as_ref());
                        if trigger.is_none() {
                            return Err(error);
                        }
                    }
                }
            }
            if let Some(cause) = trigger {
                fallback::submit(&self.engine, ctx, snapshot, caller, &lease, &mut job, cause)
                    .await?;
                return Ok(());
            }
            if job.task.video.status.terminal()
                && let Some(f) = &mut job.fallback
            {
                f.phase = FallbackPhase::Finished;
            }
            if job.task.video.status == VideoStatus::Completed
                && job.media_options.upload_to_storage
                && job.task.video.muxwing.is_none()
                && job.task.video.url.is_none()
            {
                let media = snapshot.media.as_ref().ok_or_else(|| {
                    ExecutionError::new(
                        503,
                        "media_storage_unavailable",
                        "Media storage is not configured",
                    )
                })?;
                let memory = self.engine.buffers.reserve(true);
                let bytes = artifact::collect(snapshot, &job, &memory).await?;
                let deadline = std::time::Instant::now()
                    + Duration::from_millis(
                        snapshot
                            .config
                            .media
                            .as_ref()
                            .ok_or_else(unavailable)?
                            .limits
                            .total_timeout_ms,
                    );
                let stored = media
                    .upload(
                        UploadContext {
                            caller: &caller.id,
                            request_id: job.id(),
                            attempt_id: "video-output",
                            asset_index: 0,
                            options: &job.media_options,
                        },
                        MediaObject {
                            bytes,
                            content_type: MediaType::Mp4,
                        },
                        deadline,
                    )
                    .await
                    .map_err(media_error)?;
                job.task.video.expires_at = stored.expires_at;
                job.task.download_url = Some(stored.url.to_string());
                job.task.download_path = None;
                job.task.video.muxwing = Some(VideoMedia { media: stored });
            }
            job.polled_ms = muxwing_state::now_ms();
            Ok(())
        }
        .await;
        if let Err(error) = result {
            let _ = lease.release().await;
            return Err(error);
        }
        if !lease.publish(&job).await.map_err(|_| unavailable())? {
            return Err(busy());
        }
        Ok(job)
    }
}
fn bound_request(
    job: &Job,
    snapshot: &Snapshot,
) -> std::result::Result<OpenAiRequest, ExecutionError> {
    let deployment = snapshot
        .config
        .deployments
        .get(&job.deployment)
        .ok_or_else(target_changed)?;
    if deployment.account != job.account
        || snapshot
            .config
            .target_binding(&job.deployment, Operation::VideoRetrieve)
            .ok()
            .as_deref()
            != Some(&job.target_binding)
    {
        return Err(target_changed());
    }
    let mut request: OpenAiRequest =
        serde_json::from_value(json!({"model":job.task.video.model})).map_err(|_| invalid())?;
    request.video_task = Some(VideoTaskBinding {
        native_id: job.task.native_id.clone(),
        deployment: job.deployment.clone(),
        provider: job.provider,
        target_binding: job.target_binding.clone(),
        seconds: job.task.video.seconds.clone(),
        size: job.task.video.size.clone(),
        created_at: job.task.video.created_at,
    });
    Ok(request)
}
fn validate_id(id: &str) -> std::result::Result<(), ExecutionError> {
    if id
        .strip_prefix("video_")
        .is_some_and(|v| v.len() == 32 && v.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        Ok(())
    } else {
        Err(not_found())
    }
}
fn query(
    session: &Session,
) -> std::result::Result<std::collections::BTreeMap<String, String>, ExecutionError> {
    let mut values = std::collections::BTreeMap::new();
    for (key, value) in
        url::form_urlencoded::parse(session.req_header().uri.query().unwrap_or("").as_bytes())
    {
        if values
            .insert(key.into_owned(), value.into_owned())
            .is_some()
        {
            return Err(invalid());
        }
    }
    Ok(values)
}
fn unavailable() -> ExecutionError {
    ExecutionError::new(
        503,
        "video_state_unavailable",
        "Video task storage is unavailable",
    )
}
fn not_found() -> ExecutionError {
    ExecutionError::new(404, "video_not_found", "Video not found")
}
fn invalid() -> ExecutionError {
    ExecutionError::new(
        400,
        "invalid_video_request",
        "Invalid video request parameter",
    )
}
fn busy() -> ExecutionError {
    ExecutionError::new(
        409,
        "video_busy",
        "Video task is being updated; retry shortly",
    )
}
fn target_changed() -> ExecutionError {
    ExecutionError::new(
        409,
        "video_target_changed",
        "The original video provider target is no longer configured",
    )
}
pub(super) fn media_error(_: muxwing_core::media::MediaError) -> ExecutionError {
    ExecutionError::new(502, "media_storage_failed", "Media upload failed")
}

async fn redirect_result(session: &mut Session, url: &str) -> pingora::Result<()> {
    let mut header = pingora::http::ResponseHeader::build(303, None)?;
    header.insert_header("location", url)?;
    header.insert_header("cache-control", "private, no-store")?;
    header.insert_header("referrer-policy", "no-referrer")?;
    header.insert_header("content-length", "0")?;
    session
        .write_response_header(Box::new(header), true)
        .await?;
    Ok(())
}
