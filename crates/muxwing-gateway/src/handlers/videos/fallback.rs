use super::*;
use base64::Engine;
use muxwing_config::VideoFallbackPolicy;
use muxwing_core::{
    domain::{DeploymentId, RoutePlan},
    protocol::videos::{MotionControl, VideoError, VideoReference},
};
use muxwing_state::videos::{FallbackAttempt, FallbackPhase, JobLease};
use serde::Deserialize;
use serde_json::value::RawValue;

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Directive {
    policy: Option<String>,
    #[serde(default)]
    overrides: Overrides,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Overrides {
    prompt: Option<String>,
    seconds: Option<Value>,
    size: Option<String>,
    references: Option<Vec<VideoReference>>,
    seed: Option<i64>,
    num_frames: Option<u32>,
    motion_control: Option<MotionControl>,
}

pub(super) struct Backup {
    policy: String,
    pub primary: DeploymentId,
    pub deployment: DeploymentId,
    pub request: OpenAiRequest,
    pub input: String,
}

fn pin(
    request: &mut OpenAiRequest,
    id: &DeploymentId,
    snapshot: &Snapshot,
) -> Result<(), ExecutionError> {
    if request
        .route_plan
        .as_ref()
        .is_some_and(|p| !p.deployments.contains(id))
    {
        return Err(ExecutionError::new(
            400,
            "video_fallback_route_conflict",
            "Fallback policy conflicts with routing labels",
        ));
    }
    request.route_plan = Some(Arc::new(RoutePlan {
        revision: snapshot.config.revision.clone(),
        model: request.model.clone(),
        rule_id: None,
        deployments: [id.clone()].into(),
        normal_deployments: None,
    }));
    Ok(())
}

fn backup_enabled(snapshot: &Snapshot, policy: &VideoFallbackPolicy) -> bool {
    let account = &snapshot.config.deployments[&policy.backup].account;
    snapshot.config.accounts[account].enabled
}

impl Backup {
    pub(super) fn prepare(
        engine: &ExecutionEngine,
        snapshot: &Snapshot,
        request: &mut OpenAiRequest,
        routing: Option<&RawValue>,
    ) -> Result<Option<Self>, ExecutionError> {
        let mut video = match request.muxwing.video.as_ref() {
            Some(raw) => serde_json::from_str::<serde_json::Map<String, Value>>(raw.get())
                .map_err(|_| invalid())?,
            None => Default::default(),
        };
        let fallback = video.remove("fallback");
        let requested = fallback.is_some();
        let d: Directive = fallback
            .map(serde_json::from_value)
            .transpose()
            .map_err(|_| invalid())?
            .unwrap_or_default();
        let config = &snapshot.config.videos;
        let default = config.default_fallback_policies.get(&request.model);
        let explicit_policy = d.policy.is_some();
        let Some(name) = d.policy.as_ref().or(default) else {
            return if requested { Err(invalid()) } else { Ok(None) };
        };
        let policy = config
            .fallback_policies
            .get(name)
            .filter(|p| p.model == request.model)
            .ok_or_else(|| {
                ExecutionError::new(
                    400,
                    "invalid_video_fallback_policy",
                    "Unknown fallback policy for this model",
                )
            })?;
        request.muxwing.video =
            Some(serde_json::value::to_raw_value(&video).map_err(|_| invalid())?);
        let mut backup = request.clone();
        // Preserve the business route for the primary. A configured automatic backup
        // must never be selected by the ordinary retry/capacity path.
        if let Some(default) = default {
            let reserved = &config.fallback_policies[default].backup;
            let plan = request.route_plan.get_or_insert_with(|| {
                Arc::new(RoutePlan {
                    revision: snapshot.config.revision.clone(),
                    model: request.model.clone(),
                    rule_id: None,
                    deployments: snapshot.config.models[&request.model]
                        .deployments
                        .iter()
                        .cloned()
                        .collect(),
                    normal_deployments: None,
                })
            });
            Arc::make_mut(plan).deployments.remove(reserved);
        }
        if !backup_enabled(snapshot, policy) {
            return Ok(None);
        }
        let in_route = backup.route_plan.as_ref().is_none_or(|p| {
            p.deployments.contains(&policy.backup)
                && p.normal_deployments
                    .as_ref()
                    .unwrap_or(&p.deployments)
                    .contains(&policy.primary)
        });
        if !in_route {
            return if requested { Err(invalid()) } else { Ok(None) };
        }
        if explicit_policy {
            pin(request, &policy.primary, snapshot)?;
        }
        snapshot.config.deployments[&policy.primary]
            .defaults
            .apply(Operation::VideoGenerations, &mut backup);
        pin(&mut backup, &policy.backup, snapshot)?;
        if d.overrides.num_frames.is_some() && d.overrides.seconds.is_some() {
            return Err(invalid());
        }
        if let Some(frames) = d.overrides.num_frames {
            video.insert("num_frames".into(), json!(frames));
            backup.fields.remove("seconds");
        } else if d.overrides.seconds.is_some() {
            video.remove("num_frames");
        }
        if let Some(control) = d.overrides.motion_control {
            video.insert("motion_control".into(), json!(control));
        }
        if let Some(seed) = d.overrides.seed {
            video.insert("seed".into(), json!(seed));
        }
        if let Some(refs) = d.overrides.references {
            video.insert("references".into(), json!(refs));
            backup.fields.remove("input_reference");
            backup.uploads = Default::default();
        } else if let Some(files) = backup.uploads.images() {
            let [image] = files.images.as_slice() else {
                return Err(invalid());
            };
            let mime = image::guess_format(image)
                .map_err(|_| invalid())?
                .to_mime_type();
            let url = format!(
                "data:{mime};base64,{}",
                base64::engine::general_purpose::STANDARD.encode(image)
            );
            backup.fields.insert(
                "input_reference".into(),
                serde_json::value::to_raw_value(&json!({"image_url":url}))
                    .map_err(|_| invalid())?,
            );
            backup.uploads = Default::default();
        }
        for (name, value) in [
            ("prompt", d.overrides.prompt.map(Value::String)),
            ("seconds", d.overrides.seconds),
            ("size", d.overrides.size.map(Value::String)),
        ] {
            if let Some(v) = value {
                backup.fields.insert(
                    name.into(),
                    serde_json::value::to_raw_value(&v).map_err(|_| invalid())?,
                );
            }
        }
        backup.muxwing.video =
            Some(serde_json::value::to_raw_value(&video).map_err(|_| invalid())?);
        VideoParameters::parse(&backup)?;
        if let Err(error) = engine.validate_video_candidate(snapshot, &backup, &policy.backup) {
            if !requested && error.status == 400 {
                return Ok(None);
            }
            return Err(error);
        }
        let mut input = serde_json::to_value(&backup).map_err(|_| invalid())?;
        input["muxwing"] = json!({"video":video});
        if let Some(routing) = routing {
            input["muxwing"]["routing"] =
                serde_json::from_str(routing.get()).map_err(|_| invalid())?;
        }
        Ok(Some(Self {
            policy: name.to_owned(),
            primary: policy.primary.clone(),
            deployment: policy.backup.clone(),
            request: backup,
            input: input.to_string(),
        }))
    }

    pub(super) fn record(
        &self,
        snapshot: &Snapshot,
        target: &VideoTaskBinding,
        native: &str,
    ) -> Result<FallbackAttempt, ExecutionError> {
        Ok(FallbackAttempt {
            policy: self.policy.clone(),
            primary: target.deployment.clone(),
            primary_native_id: native.into(),
            backup: self.deployment.clone(),
            backup_binding: snapshot
                .config
                .target_binding(&self.deployment, Operation::VideoGenerations)
                .map_err(|_| target_changed())?,
            phase: FallbackPhase::Armed,
            trigger: None,
        })
    }
    pub(super) fn on_create(&self, snapshot: &Snapshot, ctx: &RequestContext) -> bool {
        ctx.video_http_error
            .as_ref()
            .is_some_and(|(source, status, code)| {
                source == &self.primary
                    && *status == 400
                    && matches_code(
                        &snapshot.config.videos.fallback_policies[&self.policy].create_400_codes,
                        code,
                    )
            })
    }
}

fn matches_code(codes: &std::collections::BTreeSet<String>, code: &str) -> bool {
    codes.contains("*") || codes.contains(code)
}

fn matches_failed(
    task: &muxwing_core::protocol::videos::VideoTaskResponse,
    policy: &VideoFallbackPolicy,
) -> Option<String> {
    task.video
        .error
        .as_ref()
        .filter(|e| {
            task.native_failed
                && task.video.status == VideoStatus::Failed
                && policy.failed_task_codes.contains(&e.code)
        })
        .map(|e| e.code.clone())
}

pub(super) fn trigger(
    job: &Job,
    snapshot: &Snapshot,
    http_error: Option<&(DeploymentId, u16, String)>,
) -> Option<String> {
    let f = job
        .fallback
        .as_ref()
        .filter(|f| f.phase == FallbackPhase::Armed)?;
    let policy = snapshot.config.videos.fallback_policies.get(&f.policy)?;
    if policy.model != job.task.video.model
        || policy.primary != job.deployment
        || policy.backup != f.backup
        || !backup_enabled(snapshot, policy)
    {
        return None;
    }
    if let Some((source, status, code)) = http_error {
        return (source == &policy.primary
            && *status == 400
            && matches_code(&policy.poll_400_codes, code))
        .then(|| {
            if code.is_empty() {
                "HTTP_400".into()
            } else {
                code.clone()
            }
        });
    }
    matches_failed(&job.task, policy)
}

pub(super) fn uncertain(job: &mut Job) {
    job.task.video.status = VideoStatus::Failed;
    job.task.video.error = Some(VideoError {
        code: "video_fallback_submission_unknown".into(),
        message: "The backup submission could not be confirmed".into(),
    });
    if let Some(f) = &mut job.fallback {
        f.phase = FallbackPhase::Finished;
    }
}

pub(super) async fn submit(
    engine: &ExecutionEngine,
    ctx: &mut RequestContext,
    snapshot: &Snapshot,
    caller: &Caller,
    lease: &JobLease,
    job: &mut Job,
    cause: String,
) -> Result<(), ExecutionError> {
    let now = muxwing_state::now_ms();
    let f = job.fallback.as_mut().ok_or_else(invalid)?;
    let backup = f.backup.clone();
    if !snapshot.config.deployments.contains_key(&backup)
        || snapshot
            .config
            .target_binding(&backup, Operation::VideoGenerations)
            .ok()
            .as_ref()
            != Some(&f.backup_binding)
    {
        return Err(target_changed());
    }
    let _admission = engine.admit(Operation::VideoGenerations, &snapshot.config.limits)?;
    f.phase = FallbackPhase::Submitting;
    f.trigger = Some(cause);
    job.task.video.status = VideoStatus::InProgress;
    job.task.video.error = None;
    let input = lease
        .claim_input(job)
        .await
        .map_err(|_| unavailable())?
        .ok_or_else(busy)?;
    let result = async {
        let mut request: OpenAiRequest = serde_json::from_str(&input).map_err(|_| unavailable())?;
        crate::request::routing::configure(&mut request, snapshot, ctx)?;
        pin(&mut request, &backup, snapshot)?;
        engine
            .collect_video(
                ctx,
                snapshot,
                &caller.id,
                Operation::VideoGenerations,
                &request,
            )
            .await
    }
    .await;
    match result {
        Ok((mut task, target)) => {
            task.video.id = job.id().into();
            task.video.created_at = job.task.video.created_at;
            job.account = snapshot.config.deployments[&target.deployment]
                .account
                .clone();
            job.deployment = target.deployment;
            job.provider = target.provider;
            job.target_binding = target.target_binding;
            job.task = task;
        }
        Err(e) => {
            job.task.video.status = VideoStatus::Failed;
            job.task.video.error = Some(VideoError {
                code: e.code.into(),
                message: e.message.into(),
            });
        }
    }
    job.polled_ms = now;
    job.fallback.as_mut().expect("claimed fallback").phase = FallbackPhase::Finished;
    Ok(())
}
