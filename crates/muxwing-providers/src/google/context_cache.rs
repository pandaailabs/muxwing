//! Explicit Google prefix caches are an optional optimisation. Inference always
//! retains its complete input; cache I/O never runs on the request's critical path.
use super::GoogleAccountOptions;
use bytes::Bytes;
use moka::sync::Cache;
use muxwing_core::{
    credentials::CredentialError,
    providers::{AdapterError, PreparationContext, UpstreamRequest},
};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant, SystemTime},
};
use tracing::Instrument;

mod control;
mod shared;
#[cfg(test)]
mod tests;

const PREFIX_FIELDS: [&str; 3] = ["systemInstruction", "tools", "toolConfig"];
const MAX_PREFIX_BYTES: usize = 256 * 1024;
const MAX_RESPONSE_BYTES: usize = 64 * 1024;

#[derive(Clone, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct Options {
    /// Explicit logical-model allowlist; no implicit caching of arbitrary traffic.
    pub model_aliases: Vec<String>,
    #[serde(default = "ttl")]
    pub ttl_seconds: u64,
    #[serde(default = "refresh")]
    pub refresh_before_seconds: u64,
    #[serde(default = "min_chars")]
    pub min_prefix_chars: usize,
    /// Provider token count, checked in the background before buying cache storage.
    #[serde(default = "min_tokens")]
    pub min_prefix_tokens: u64,
}
const fn ttl() -> u64 {
    3600
}
const fn refresh() -> u64 {
    600
}
const fn min_chars() -> usize {
    4500
}
const fn min_tokens() -> u64 {
    4096
}

impl Options {
    pub(super) fn validate(&self) -> Result<(), CredentialError> {
        if self.model_aliases.is_empty()
            || self.model_aliases.len() > 32
            || self
                .model_aliases
                .iter()
                .any(|v| v.is_empty() || v.len() > 128)
            || !(60..=3600).contains(&self.ttl_seconds)
            || self.refresh_before_seconds >= self.ttl_seconds
            || !(1..=MAX_PREFIX_BYTES).contains(&self.min_prefix_chars)
            || !(1..=1_048_576).contains(&self.min_prefix_tokens)
        {
            return Err(CredentialError::InvalidOptions(
                "invalid Google context_cache configuration",
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
struct Resource {
    name: String,
    expires: Instant,
    shared_value: Option<String>,
}
#[derive(Default)]
struct State {
    resource: Option<Resource>,
    busy: bool,
    retry_at: Option<Instant>,
    seen: u32,
    too_small: bool,
}

struct Manager {
    entries: Cache<[u8; 32], Arc<Mutex<State>>>,
    slots: Arc<tokio::sync::Semaphore>,
    client: reqwest::Client,
    shared: Option<Arc<muxwing_state::Store>>,
}

fn manager() -> Option<&'static Manager> {
    static INSTANCE: OnceLock<Option<Manager>> = OnceLock::new();
    INSTANCE
        .get_or_init(|| {
            Some(Manager {
                shared: muxwing_state::shared().filter(|s| s.is_remote()),
                entries: Cache::builder()
                    .max_capacity(256)
                    .time_to_idle(Duration::from_secs(7200))
                    .build(),
                slots: Arc::new(tokio::sync::Semaphore::new(4)),
                client: reqwest::Client::builder()
                    .timeout(Duration::from_secs(10))
                    .connect_timeout(Duration::from_secs(3))
                    .redirect(reqwest::redirect::Policy::none())
                    .build()
                    .ok()?,
            })
        })
        .as_ref()
}

pub(super) struct Recovery {
    full: Option<UpstreamRequest>,
    state: Arc<Mutex<State>>,
    resource: String,
    shared: Option<(Arc<muxwing_state::Store>, String, String)>,
}

impl Recovery {
    pub(super) fn reject(&mut self, status: u16, body: &[u8]) -> Option<UpstreamRequest> {
        if !matches!(status, 400 | 404) || self.full.is_none() {
            return None;
        }
        let value: Value = serde_json::from_slice(body).ok()?;
        let error = value.get("error")?;
        let message = error.get("message")?.as_str()?.to_ascii_lowercase();
        // Do not reinterpret parameter errors, authentication or content rejection.
        let cache = message.contains("cachedcontent")
            || message.contains("cached content")
            || message.contains("cached_content");
        let unavailable = message.contains("not found")
            || message.contains("expired")
            || message.contains("does not exist");
        // Vertex can report an externally deleted cache as INVALID_ARGUMENT.
        // Match this resource exactly; other invalid resource states are not cache misses.
        let invalid_cache_state = status == 400
            && error.get("status").and_then(Value::as_str) == Some("INVALID_ARGUMENT")
            && self.resource.rsplit('/').next().is_some_and(|id| {
                !id.is_empty()
                    && message
                        == format!(
                            "invalid resource state for cache content {}.",
                            id.to_ascii_lowercase()
                        )
            });
        if !(cache && unavailable || invalid_cache_state) {
            return None;
        }
        if let Ok(mut state) = self.state.try_lock()
            && state
                .resource
                .as_ref()
                .is_some_and(|r| r.name == self.resource)
        {
            state.resource = None;
            state.retry_at = Some(Instant::now() + Duration::from_secs(30));
        }
        if let Some((store, key, value)) = self.shared.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(async move {
                let _ = store.delete_if(&key, &value).await;
            });
        }
        self.full.take()
    }
}

/// Returns a cached request plus an exact full-input recovery, or simply the
/// full request. Only fixed system instructions and tool definitions are cached.
pub(super) fn prepare(
    context: &PreparationContext<'_>,
    alias: &str,
    full_body: Bytes,
    stream: bool,
    enabled: bool,
) -> Result<(UpstreamRequest, Option<Recovery>), AdapterError> {
    let adapter = || muxwing_core::providers::AdapterContext {
        base_url: context.adapter.base_url,
        credential: context.adapter.credential,
        upstream_model: context.adapter.upstream_model,
        account_options: context.adapter.account_options,
    };
    let full = super::wire::prepare(adapter(), full_body.clone(), stream)?;
    if !enabled {
        return Ok((full, None));
    }
    let account = GoogleAccountOptions::parse(context.adapter.account_options)
        .map_err(|_| AdapterError::InvalidRequest)?;
    let Some(options) = account
        .context_cache
        .filter(|c| c.model_aliases.iter().any(|v| v == alias))
    else {
        return Ok((full, None));
    };
    let Some(manager) = manager() else {
        return Ok((full, None));
    };
    let mut body: Value =
        serde_json::from_slice(&full_body).map_err(|_| AdapterError::InvalidRequest)?;
    let prefix = prefix(&body, &options);
    let Some(prefix) = prefix else {
        return Ok((full, None));
    };
    let key = key(context, &options, &prefix);
    let state = manager
        .entries
        .get_with(key, || Arc::new(Mutex::new(State::default())));
    let Ok(mut guard) = state.try_lock() else {
        return Ok((full, None));
    };
    let now = Instant::now();
    guard.seen = guard.seen.saturating_add(1);
    let resource = guard
        .resource
        .clone()
        .filter(|r| r.expires > now + Duration::from_secs(5));
    let refresh = resource
        .as_ref()
        .is_none_or(|r| r.expires <= now + Duration::from_secs(options.refresh_before_seconds));
    // Wait for a second use before buying storage; never spawn an unbounded queue.
    if refresh
        && !guard.too_small
        && (guard.seen >= 2 || manager.shared.is_some())
        && !guard.busy
        && guard.retry_at.is_none_or(|v| v <= now)
        && let Ok(permit) = manager.slots.clone().try_acquire_owned()
        && let Ok(runtime) = tokio::runtime::Handle::try_current()
    {
        guard.busy = true;
        let work = Work {
            key,
            allow_create: guard.seen >= 2,
            base: context.adapter.base_url.clone(),
            project: account.project,
            location: account.location,
            model: context.adapter.upstream_model.to_owned(),
            caller: context.caller.to_owned(),
            credential: context.credential.clone(),
            prefix,
            options: options.clone(),
            resource: resource.clone(),
            state: state.clone(),
        };
        runtime.spawn(
            async move {
                let _permit = permit;
                work.run(manager).await;
            }
            .instrument(tracing::Span::current()),
        );
    }
    drop(guard);
    let Some(resource) = resource else {
        tracing::debug!(
            caller = context.caller,
            model = alias,
            cache_hit = false,
            "google prefix cache"
        );
        return Ok((full, None));
    };
    let object = body.as_object_mut().ok_or(AdapterError::InvalidRequest)?;
    for field in PREFIX_FIELDS {
        object.remove(field);
    }
    object.insert("cachedContent".into(), Value::String(resource.name.clone()));
    let cached = super::wire::prepare(
        adapter(),
        Bytes::from(serde_json::to_vec(&body).map_err(|_| AdapterError::InvalidRequest)?),
        stream,
    )?;
    tracing::debug!(
        caller = context.caller,
        model = alias,
        cache_hit = true,
        "google prefix cache"
    );
    Ok((
        cached,
        Some(Recovery {
            full: Some(full),
            state,
            shared: manager
                .shared
                .as_ref()
                .zip(resource.shared_value)
                .map(|(store, value)| {
                    (
                        store.clone(),
                        format!("{}:record", store.key("prefix", &key)),
                        value,
                    )
                }),
            resource: resource.name,
        }),
    ))
}

fn prefix(body: &Value, options: &Options) -> Option<Value> {
    let instruction = body.get("systemInstruction")?;
    let chars: usize = instruction
        .get("parts")?
        .as_array()?
        .iter()
        .map(|v| {
            v.get("text")
                .and_then(Value::as_str)
                .map_or(0, |t| t.chars().count())
        })
        .sum();
    if chars < options.min_prefix_chars {
        return None;
    }
    let prefix = Value::Object(
        PREFIX_FIELDS
            .iter()
            .filter_map(|k| body.get(*k).map(|v| ((*k).into(), v.clone())))
            .collect::<Map<_, _>>(),
    );
    (serde_json::to_vec(&prefix).ok()?.len() <= MAX_PREFIX_BYTES).then_some(prefix)
}

fn key(context: &PreparationContext<'_>, options: &Options, prefix: &Value) -> [u8; 32] {
    Sha256::digest(
        serde_json::to_vec(&json!([
            context.caller,
            context.target_binding,
            context.adapter.base_url.as_str(),
            context.adapter.upstream_model,
            options,
            prefix,
        ]))
        .expect("JSON cache key is serializable"),
    )
    .into()
}

struct Work {
    key: [u8; 32],
    allow_create: bool,
    base: url::Url,
    project: String,
    location: String,
    model: String,
    caller: String,
    credential: Arc<dyn muxwing_core::credentials::UpstreamCredential>,
    prefix: Value,
    options: Options,
    resource: Option<Resource>,
    state: Arc<Mutex<State>>,
}

impl Work {
    async fn run(mut self, manager: &Manager) {
        let started = Instant::now();
        let mut progress = control::Progress {
            operation: if self.resource.is_some() {
                "refresh"
            } else {
                "create"
            },
            stage: "credential",
            status: None,
        };
        let result = tokio::time::timeout(Duration::from_secs(12), async {
            match &manager.shared {
                Some(store) => shared::update(&mut self, manager, &mut progress, store).await,
                None => self
                    .update(manager, &mut progress)
                    .await
                    .map(shared::Update::from),
            }
        })
        .await
        .unwrap_or_else(|_| {
            Err(control::Failure::new(
                "timeout",
                "cache control work exceeded its deadline",
            ))
        });
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.busy = false;
        match result {
            Ok(update) => {
                state.resource = update.resource;
                state.too_small = update.too_small;
                state.retry_at = update.retry.map(|delay| Instant::now() + delay);
            }
            Err(error) => {
                if progress.operation == "refresh" && progress.status == Some(404) {
                    state.resource = None;
                }
                state.retry_at = Some(Instant::now() + Duration::from_secs(300));
                tracing::warn!(caller = %self.caller, project = %self.project,
                    location = %self.location, model = %self.model,
                    operation = progress.operation, stage = progress.stage,
                    status = progress.status, error_kind = error.kind,
                    provider_status = error.provider_status.as_deref(),
                    provider_code = error.provider_code.as_deref(),
                    error_message = %error.message, elapsed_ms = started.elapsed().as_millis(),
                    cooldown_seconds = 300,
                    "google prefix cache control failed; full input remains available");
            }
        }
    }

    async fn update(
        &self,
        manager: &Manager,
        progress: &mut control::Progress,
    ) -> Result<Option<Resource>, control::Failure> {
        let invalid = |message| control::Failure::new("invalid_response", message);
        let token = self
            .credential
            .token()
            .await
            .map_err(|error| control::Failure::new("credential_error", &error.to_string()))?;
        let access_headers = self.credential.headers_for(&self.base);
        let root = format!("projects/{}/locations/{}", self.project, self.location);
        let mut url = self.base.clone();
        if self.resource.is_none() {
            progress.operation = "count_tokens";
            url.set_path(&format!(
                "{}/{root}/publishers/google/models/{}:countTokens",
                self.base.path().trim_end_matches('/'),
                self.model
            ));
            let mut payload = self.prefix.clone();
            // Vertex otherwise returns {} for system-only input. This empty
            // placeholder contains no user data and is never cached or inferred.
            payload["contents"] = json!([{"role":"user","parts":[{"text":""}]}]);
            let counts = control::request(
                manager,
                reqwest::Method::POST,
                url.clone(),
                &token,
                access_headers,
                &payload,
                progress,
            )
            .await?;
            let tokens = counts["totalTokens"]
                .as_u64()
                .ok_or_else(|| invalid("countTokens response is missing totalTokens"))?;
            if tokens < self.options.min_prefix_tokens {
                tracing::info!(caller = %self.caller, project = %self.project, model = %self.model,
                    prefix_tokens = tokens, min_prefix_tokens = self.options.min_prefix_tokens,
                    "google prefix cache skipped: prefix below token threshold");
                return Ok(None);
            }
        }
        let mut payload = self.prefix.clone();
        let method = if let Some(resource) = &self.resource {
            progress.operation = "refresh";
            url.set_path(&format!(
                "{}/{}",
                self.base.path().trim_end_matches('/'),
                resource.name
            ));
            url.set_query(Some("updateMask=ttl"));
            payload = json!({"ttl": format!("{}s", self.options.ttl_seconds)});
            reqwest::Method::PATCH
        } else {
            progress.operation = "create";
            url.set_path(&format!(
                "{}/{root}/cachedContents",
                self.base.path().trim_end_matches('/')
            ));
            payload["model"] = format!("{root}/publishers/google/models/{}", self.model).into();
            payload["ttl"] = format!("{}s", self.options.ttl_seconds).into();
            reqwest::Method::POST
        };
        let body = control::request(
            manager,
            method,
            url,
            &token,
            access_headers,
            &payload,
            progress,
        )
        .await?;
        let name = body["name"]
            .as_str()
            .ok_or_else(|| invalid("cache response is missing name"))?;
        // Google may canonicalize a project ID to its project number.
        let segments: Vec<_> = name.split('/').collect();
        if segments.len() != 6
            || segments[0] != "projects"
            || segments[2] != "locations"
            || segments[3] != self.location
            || segments[4] != "cachedContents"
            || segments.iter().any(|s| {
                s.is_empty()
                    || !s
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            })
        {
            return Err(invalid(
                "cache response contains an invalid resource name or location",
            ));
        }
        let expiry = body["expireTime"]
            .as_str()
            .ok_or_else(|| invalid("cache response is missing expireTime"))?;
        let expiry =
            time::OffsetDateTime::parse(expiry, &time::format_description::well_known::Rfc3339)
                .map_err(|_| invalid("cache response expireTime is invalid"))?;
        let millis = u64::try_from(expiry.unix_timestamp_nanos().div_euclid(1_000_000))
            .map_err(|_| invalid("cache response expireTime is before the Unix epoch"))?;
        let epoch = SystemTime::UNIX_EPOCH + Duration::from_millis(millis);
        let remaining = epoch
            .duration_since(SystemTime::now())
            .map_err(|_| invalid("cache response is already expired"))?
            .min(Duration::from_secs(self.options.ttl_seconds));
        tracing::info!(caller = %self.caller, project = %self.project, model = %self.model,
            refresh = self.resource.is_some(),
            cache_tokens = body["usageMetadata"]["totalTokenCount"].as_u64(),
            ttl_seconds = remaining.as_secs(), "google prefix cache ready");
        Ok(Some(Resource {
            name: name.into(),
            expires: Instant::now() + remaining,
            shared_value: None,
        }))
    }
}
