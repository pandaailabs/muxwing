use crate::{
    ConfigCompiler,
    discovery::{DiscoverySlot, ServiceRef},
};
use anyhow::{Context, Result, ensure};
use arc_swap::ArcSwap;
pub use muxwing_core::routing::{Strategy, circuit::CircuitBreakerPolicy};
use muxwing_core::{
    credentials::{SecretRef, UpstreamCredential},
    domain::{AccountId, CallerId, Capability, DeploymentId, ProviderId, ProviderKind},
    providers::Operation,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, OnceLock, Weak},
};
use subtle::ConstantTimeEq;
use url::Url;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub revision: String,
    #[serde(default)]
    pub credential_encryption: crate::encryption::CredentialEncryption,
    /// Redis connection settings are resolved at startup, independently of routing hot updates.
    #[serde(default)]
    pub shared_state: muxwing_state::Config,
    #[serde(default)]
    pub logging: crate::LoggingConfig,
    /// Hot-reloaded separately from the startup-only logging subscriber.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub request_log_rules: Vec<crate::RequestLogRule>,
    #[serde(default)]
    pub runtime: crate::RuntimeConfig,
    pub callers: Vec<Caller>,
    pub providers: BTreeMap<ProviderId, Provider>,
    pub accounts: BTreeMap<AccountId, Account>,
    pub deployments: BTreeMap<DeploymentId, Deployment>,
    pub models: BTreeMap<String, ModelGroup>,
    #[serde(
        default,
        skip_serializing_if = "crate::routing::RoutingConfig::is_empty"
    )]
    pub routing: crate::routing::RoutingConfig,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub capacity_pools: BTreeMap<String, crate::CapacityPool>,
    #[serde(default)]
    pub limits: Limits,
    #[serde(default)]
    pub usage: muxwing_core::usage::UsagePolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media: Option<muxwing_core::media::MediaConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub continuation: Option<crate::ContinuationConfig>,
    #[serde(default)]
    pub videos: crate::VideoConfig,
    #[serde(
        default,
        skip_serializing_if = "muxwing_core::image_processing::ImageProcessingConfig::is_empty"
    )]
    pub image_processing: muxwing_core::image_processing::ImageProcessingConfig,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Caller {
    pub id: CallerId,
    pub token: SecretRef,
    /// Explicit model allowlist; '*' permits every configured alias.
    pub models: BTreeSet<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Provider {
    pub kind: ProviderKind,
    pub base_url: Url,
    /// Base URL retains HTTP Host/SNI/path; naming supplies only the socket address.
    #[serde(default)]
    pub discovery: Option<ServiceRef>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub endpoints: BTreeMap<Operation, ProviderEndpoint>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderEndpoint {
    pub base_url: Url,
    #[serde(default)]
    pub discovery: Option<ServiceRef>,
}

#[derive(Clone, Copy)]
pub struct EndpointRef<'a> {
    pub base_url: &'a Url,
    pub discovery: Option<&'a ServiceRef>,
}

impl Provider {
    /// An operation override selects its URL and discovery together. Credentials,
    /// routing weight and concurrency remain shared by the physical account.
    pub fn endpoint(&self, operation: Operation) -> EndpointRef<'_> {
        match self.endpoints.get(&operation) {
            Some(endpoint) => EndpointRef {
                base_url: &endpoint.base_url,
                discovery: endpoint.discovery.as_ref(),
            },
            None => self.default_endpoint(),
        }
    }

    fn default_endpoint(&self) -> EndpointRef<'_> {
        EndpointRef {
            base_url: &self.base_url,
            discovery: self.discovery.as_ref(),
        }
    }

    fn all_endpoints(&self) -> impl Iterator<Item = EndpointRef<'_>> {
        std::iter::once(self.default_endpoint()).chain(self.endpoints.values().map(|endpoint| {
            EndpointRef {
                base_url: &endpoint.base_url,
                discovery: endpoint.discovery.as_ref(),
            }
        }))
    }
}

impl EndpointRef<'_> {
    fn validate(self) -> Result<()> {
        ensure!(
            matches!(self.base_url.scheme(), "http" | "https")
                && self.base_url.host_str().is_some()
                && self.base_url.username().is_empty()
                && self.base_url.password().is_none()
                && self.base_url.query().is_none()
                && self.base_url.fragment().is_none(),
            "base_url must be HTTP(S) without credentials/query/fragment"
        );
        if let Some(service) = self.discovery {
            ensure!(
                !service.service.trim().is_empty()
                    && service.service.len() <= 256
                    && !service.group.trim().is_empty()
                    && service.group.len() <= 128
                    && service.clusters.len() <= 32
                    && service
                        .clusters
                        .iter()
                        .all(|c| !c.trim().is_empty() && c.len() <= 128),
                "invalid discovery service identity"
            );
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Account {
    pub provider: ProviderId,
    pub credential: SecretRef,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cloudflare_access: Option<crate::credentials::CloudflareAccess>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub options: muxwing_core::providers::ProviderOptions,
    #[serde(default = "enabled")]
    pub enabled: bool,
    #[serde(default = "weight")]
    pub weight: u32,
    #[serde(default = "concurrency")]
    pub max_concurrency: usize,
    /// An account budget shared across deployments. Redis extends it across instances.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub global_max_concurrency: Option<usize>,
    /// Capacity media requests cannot consume; zero keeps the account fully shared.
    #[serde(default)]
    pub reserved_text_concurrency: usize,
    #[serde(default)]
    pub credential_generation: u64,
    /// Inherited by deployments; runtime health is isolated by deployment and operation.
    #[serde(default)]
    pub circuit_breaker: CircuitBreakerPolicy,
}
fn enabled() -> bool {
    true
}
fn weight() -> u32 {
    1
}
fn concurrency() -> usize {
    100
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Deployment {
    pub account: AccountId,
    pub model: String,
    pub capabilities: BTreeSet<Capability>,
    #[serde(default)]
    pub priority: u32,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    /// Physical resources may be shared across accounts and logical models.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity_pool: Option<String>,
    /// Used only if neither the caller nor the logical model supplied a value.
    #[serde(default, skip_serializing_if = "crate::RequestDefaults::is_empty")]
    pub defaults: crate::RequestDefaults,
    #[serde(default, skip_serializing_if = "crate::ParameterSupport::is_empty")]
    pub parameter_support: crate::ParameterSupport,
    #[serde(default, skip_serializing_if = "crate::ChatParameterMapping::is_empty")]
    pub chat_parameters: crate::ChatParameterMapping,
    #[serde(
        default,
        skip_serializing_if = "crate::StructuredOutputOptions::is_empty"
    )]
    pub structured_output: crate::StructuredOutputOptions,
    #[serde(default, skip_serializing_if = "crate::ImageOptions::is_empty")]
    pub image_options: crate::ImageOptions,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ModelGroup {
    pub deployments: Vec<DeploymentId>,
    /// Overrides account weights for this logical model without changing shared accounts.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub account_weights: BTreeMap<AccountId, u32>,
    /// Error routes for ordinary requests without explicit routing labels.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on_error: Vec<crate::routing::ErrorRoute>,
    #[serde(default, skip_serializing_if = "crate::ParameterPolicy::is_default")]
    pub parameters: crate::ParameterPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub routing: Option<crate::routing::ModelRouting>,
    #[serde(default, skip_serializing_if = "crate::CapacityPolicy::is_default")]
    pub capacity: crate::CapacityPolicy,
    #[serde(default, skip_serializing_if = "crate::RequestDefaults::is_empty")]
    pub defaults: crate::RequestDefaults,
    #[serde(default)]
    pub strategy: Strategy,
    #[serde(default)]
    pub retry: Retry,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Retry {
    pub max_attempts: u32,
    /// Automatic classifies HTTP failures without a status allowlist. StatusCodes
    /// retains the explicit legacy allowlist for operators who need that policy.
    pub http_failure: crate::HttpFailurePolicy,
    /// Original upstream HTTP statuses that permit fallback, before error mapping.
    pub status_codes: BTreeSet<u16>,
    pub errors: BTreeSet<RetryError>,
    /// Includes the first selection. Required for every tier of priority_weighted.
    #[serde(
        skip_serializing_if = "BTreeMap::is_empty",
        deserialize_with = "crate::priority_budgets::deserialize"
    )]
    pub priority_max_attempts: BTreeMap<u32, u32>,
    pub total_timeout_ms: u64,
    pub connect_timeout_ms: u64,
    /// Delay between address connection attempts (RFC 8305).
    pub connect_race_delay_ms: u64,
    pub read_idle_timeout_ms: u64,
    /// Per-candidate budget through preparation and the first usable response.
    /// For buffered output this includes the complete body. SSE comments and
    /// role-only chunks do not reset it. The total request deadline still wins.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_response_timeout_ms: Option<u64>,
    pub backoff_ms: u64,
    /// Allows duplicate inference cost after a transport/protocol failure with
    /// unknown execution outcome. Received HTTP failures use http_failure instead.
    pub replay_ambiguous_text: bool,
    /// Allows duplicate generation cost after a transport/protocol failure with
    /// unknown execution outcome. Received HTTP failures use http_failure instead.
    /// Completed generation followed by storage failure is never replayed.
    pub replay_ambiguous_images: bool,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HttpFallbackPolicy {
    #[default]
    Automatic,
    StatusCodes,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum RetryError {
    ConnectError,
    NetworkError,
    AuthenticationFailed,
}

impl Retry {
    pub fn allows_http_failure(&self, status: u16, authentication_failed: bool) -> bool {
        self.http_failure.mode == HttpFallbackPolicy::Automatic
            || self.allows_status(status, authentication_failed)
    }

    pub fn allows_status(&self, status: u16, authentication_failed: bool) -> bool {
        self.status_codes.contains(&status)
            || (authentication_failed && self.errors.contains(&RetryError::AuthenticationFailed))
    }
}

impl Default for Retry {
    fn default() -> Self {
        Self {
            max_attempts: 2,
            http_failure: crate::HttpFailurePolicy::default(),
            status_codes: [402, 429, 500, 502, 503, 504].into(),
            errors: [
                RetryError::ConnectError,
                RetryError::NetworkError,
                RetryError::AuthenticationFailed,
            ]
            .into(),
            priority_max_attempts: BTreeMap::new(),
            total_timeout_ms: 120_000,
            connect_timeout_ms: 5_000,
            connect_race_delay_ms: 250,
            read_idle_timeout_ms: 60_000,
            first_response_timeout_ms: None,
            backoff_ms: 200,
            replay_ambiguous_text: false,
            replay_ambiguous_images: false,
        }
    }
}

/// CPU conversion capacity is independent of model, transfer and request admission.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ImageReferenceLimits {
    pub concurrency: usize,
    pub max_pixels: u32,
    pub timeout_ms: u64,
}
impl Default for ImageReferenceLimits {
    fn default() -> Self {
        Self {
            concurrency: 2,
            max_pixels: 16_777_216,
            timeout_ms: 30_000,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Limits {
    pub image_references: ImageReferenceLimits,
    pub realtime: muxwing_core::providers::realtime::RealtimeLimits,
    pub max_body_bytes: usize,
    pub max_event_bytes: usize,
    pub max_response_bytes: usize,
    /// Aggregate retained HTTP buffers; media leaves space for text.
    pub max_buffered_bytes: usize,
    pub max_media_buffered_bytes: usize,
    pub max_images_per_request: u32,
    pub image_batch_concurrency: usize,
    pub response_write_timeout_ms: u64,
    pub max_inflight: usize,
    /// Combined image, HTTP audio and realtime capacity. Defaults to a quarter
    /// of total capacity (at least one), leaving room for text requests.
    pub max_media_inflight: Option<usize>,
    pub request_body_timeout_ms: u64,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            image_references: ImageReferenceLimits::default(),
            realtime: Default::default(),
            max_body_bytes: 16 * 1024 * 1024,
            max_event_bytes: 2 * 1024 * 1024,
            max_response_bytes: 32 * 1024 * 1024,
            max_buffered_bytes: 256 * 1024 * 1024,
            max_media_buffered_bytes: 192 * 1024 * 1024,
            max_images_per_request: 10,
            image_batch_concurrency: 2,
            response_write_timeout_ms: 30_000,
            max_inflight: 512,
            max_media_inflight: None,
            request_body_timeout_ms: 30_000,
        }
    }
}

impl Limits {
    pub fn media_inflight_limit(&self) -> usize {
        self.max_media_inflight
            .unwrap_or_else(|| (self.max_inflight / 4).max(1))
    }
}

pub struct Snapshot {
    pub config: Config,
    pub(crate) routes: BTreeMap<String, crate::routing::CompiledRoutes>,
    pub credentials: BTreeMap<AccountId, Arc<dyn UpstreamCredential>>,
    /// Precomputed target identities avoid serializing credentials or options on routing paths.
    pub circuit_bindings: BTreeMap<(DeploymentId, Operation), String>,
    pub discovery: BTreeMap<ServiceRef, Arc<DiscoverySlot>>,
    pub media: Option<Arc<dyn muxwing_core::media::MediaStore>>,
    pub continuation_keys: Option<Arc<muxwing_core::providers::ContinuationKeys>>,
    caller_hashes: Vec<([u8; 32], usize)>,
}

impl Snapshot {
    pub fn compile(config: Config, compiler: &ConfigCompiler) -> Result<Self> {
        let resolver = compiler.credentials.as_ref();
        ensure!(
            !config.revision.trim().is_empty(),
            "revision must not be empty"
        );
        crate::RequestLogRule::validate(&config.request_log_rules)?;
        config.usage.validate()?;
        config.shared_state.validate()?;
        config.videos.validate(&config)?;
        config
            .image_processing
            .validate()
            .map_err(anyhow::Error::msg)?;
        config.limits.realtime.validate()?;
        ensure!(
            (1..=32).contains(&config.limits.image_references.concurrency)
                && (1..=16_777_216).contains(&config.limits.image_references.max_pixels)
                && (1..=120_000).contains(&config.limits.image_references.timeout_ms),
            "image_references requires concurrency 1..=32, max_pixels 1..=16777216 and timeout_ms 1..=120000"
        );
        ensure!(config.revision.len() <= 128, "revision exceeds 128 bytes");
        ensure!(
            !config.callers.is_empty(),
            "at least one caller is required"
        );
        ensure!(
            config.limits.max_body_bytes > 0
                && config.limits.max_event_bytes > 0
                && config.limits.max_inflight > 0
                && config.limits.max_response_bytes > 0
                && config.limits.request_body_timeout_ms > 0,
            "limits must be positive"
        );
        ensure!(
            config.limits.max_media_buffered_bytes > 0
                && config.limits.max_media_buffered_bytes < config.limits.max_buffered_bytes,
            "buffer budgets must be positive and leave capacity for text"
        );
        ensure!(
            config.limits.max_media_inflight.is_none_or(|limit| {
                limit > 0
                    && (limit < config.limits.max_inflight
                        || limit == 1 && config.limits.max_inflight == 1)
            }),
            "max_media_inflight must be positive and leave capacity for text"
        );
        ensure!(
            (1..=10).contains(&config.limits.max_images_per_request),
            "max_images_per_request must be 1..=10"
        );
        ensure!(
            (1..=10).contains(&config.limits.image_batch_concurrency),
            "image_batch_concurrency must be 1..=10"
        );
        ensure!(
            config.limits.response_write_timeout_ms > 0,
            "response_write_timeout_ms must be positive"
        );
        for (id, provider) in &config.providers {
            ensure!(
                !id.0.is_empty() && id.0.len() <= 128,
                "provider ID must be 1..=128 bytes"
            );
            for endpoint in provider.all_endpoints() {
                endpoint
                    .validate()
                    .map_err(|error| anyhow::anyhow!("provider {id}: {error}"))?;
            }
        }
        compiler.keyring.validate_sources(&config)?;
        let mut credentials = BTreeMap::new();
        for (id, account) in &config.accounts {
            ensure!(
                !id.0.is_empty() && id.0.len() <= 128,
                "account ID must be 1..=128 bytes"
            );
            ensure!(
                config.providers.contains_key(&account.provider),
                "account {id}: missing provider"
            );
            ensure!(
                account.weight > 0
                    && account.max_concurrency > 0
                    && account.reserved_text_concurrency < account.max_concurrency,
                "account {id}: weight and max_concurrency must be positive; text reservation must leave media capacity"
            );
            account
                .circuit_breaker
                .validate()
                .map_err(|error| anyhow::anyhow!("account {id}: {error}"))?;
            ensure!(
                account.global_max_concurrency.is_none_or(|limit| limit > 0),
                "account {id}: global_max_concurrency must be positive"
            );
            if let Some(credential) = compiler
                .keyring
                .prepare_account(&config, id, account, resolver)
                .with_context(|| format!("account {id}: credential preparation failed"))?
            {
                credentials.insert(id.clone(), credential);
            }
        }
        for (id, deployment) in &config.deployments {
            deployment
                .chat_parameters
                .validate()
                .map_err(|error| anyhow::anyhow!("deployment {id}: {error}"))?;
            ensure!(
                deployment.chat_parameters.is_empty()
                    || deployment.capabilities.contains(&Capability::Chat),
                "deployment {id}: chat_parameters requires chat capability"
            );
            deployment
                .parameter_support
                .validate(&deployment.defaults)
                .map_err(|error| anyhow::anyhow!("deployment {id}: {error}"))?;
            deployment
                .defaults
                .validate()
                .map_err(|error| anyhow::anyhow!("deployment {id}: {error}"))?;
            if !deployment.chat_parameters.is_empty() {
                let mut request: muxwing_core::providers::OpenAiRequest =
                    serde_json::from_str(r#"{"model":"defaults"}"#)?;
                deployment.defaults.apply(Operation::Chat, &mut request);
                deployment
                    .chat_parameters
                    .fields(&request)
                    .map_err(|error| {
                        anyhow::anyhow!(
                            "deployment {id}: chat default has no valid parameter mapping: {error}"
                        )
                    })?;
            }
            deployment
                .image_options
                .validate()
                .map_err(|error| anyhow::anyhow!("deployment {id}: {error}"))?;
            ensure!(
                !id.0.is_empty() && id.0.len() <= 128 && deployment.model.len() <= 512,
                "deployment ID/model exceeds accounting bounds"
            );
            ensure!(
                config.accounts.contains_key(&deployment.account),
                "deployment {id}: missing account"
            );
            if let Some(profile) = deployment.image_options.profile {
                use muxwing_core::protocol::images::ImageModelProfile;
                let account = &config.accounts[&deployment.account];
                let kind = config.providers[&account.provider].kind;
                ensure!(
                    deployment
                        .capabilities
                        .iter()
                        .any(|c| matches!(c, Capability::Images | Capability::ImageEdits)),
                    "deployment {id}: image profile requires an image capability"
                );
                ensure!(
                    match profile {
                        ImageModelProfile::Seedream55 => kind == ProviderKind::Byteplus,
                    },
                    "deployment {id}: image profile does not match the provider/model"
                );
            }
            ensure!(
                !deployment.model.is_empty() && !deployment.capabilities.is_empty(),
                "deployment {id}: model and capabilities are required"
            );
        }
        for (alias, group) in &config.models {
            group
                .retry
                .http_failure
                .validate()
                .with_context(|| format!("model {alias}: invalid HTTP failure policy"))?;
            ensure!(alias.len() <= 512, "model alias exceeds 512 bytes");
            ensure!(
                !alias.is_empty() && !group.deployments.is_empty(),
                "model alias and deployments must be nonempty"
            );
            group
                .defaults
                .validate()
                .map_err(|error| anyhow::anyhow!("model {alias}: {error}"))?;
            let mut seen = BTreeSet::new();
            for id in &group.deployments {
                ensure!(
                    config.deployments.contains_key(id),
                    "model {alias}: missing deployment {id}"
                );
                ensure!(seen.insert(id), "model {alias}: duplicate deployment {id}");
            }
            for (account, weight) in &group.account_weights {
                ensure!(
                    *weight > 0
                        && group
                            .deployments
                            .iter()
                            .any(|id| { config.deployments[id].account == *account }),
                    "model {alias}: account_weights requires positive weights for accounts used by this model"
                );
            }
            ensure!(
                (1..=10).contains(&group.retry.max_attempts)
                    && group.retry.total_timeout_ms > 0
                    && group.retry.connect_timeout_ms > 0
                    && (10..=2_000).contains(&group.retry.connect_race_delay_ms)
                    && group.retry.read_idle_timeout_ms > 0
                    && group.retry.first_response_timeout_ms.is_none_or(
                        |timeout| timeout > 0 && timeout <= group.retry.total_timeout_ms
                    ),
                "model {alias}: invalid retry budget"
            );
            ensure!(
                group
                    .retry
                    .status_codes
                    .iter()
                    .all(|status| (400..=599).contains(status)),
                "model {alias}: retry status_codes must contain HTTP error statuses (400..599)"
            );
            if group.strategy == Strategy::PriorityWeighted {
                let priorities: BTreeSet<_> = group
                    .deployments
                    .iter()
                    .map(|id| config.deployments[id].priority)
                    .collect();
                ensure!(
                    group
                        .retry
                        .priority_max_attempts
                        .keys()
                        .copied()
                        .collect::<BTreeSet<_>>()
                        == priorities,
                    "model {alias}: priority_max_attempts must cover exactly the configured priorities"
                );
                ensure!(
                    group
                        .retry
                        .priority_max_attempts
                        .values()
                        .all(|limit| { (1..=group.retry.max_attempts).contains(limit) }),
                    "model {alias}: priority attempt budgets must be positive and within max_attempts"
                );
            } else {
                ensure!(
                    group.retry.priority_max_attempts.is_empty(),
                    "model {alias}: priority_max_attempts requires priority_weighted"
                );
            }
        }
        let routes = crate::routing::compile(&config)?;
        crate::capacity::validate(&config)?;
        if let Some(adapters) = &compiler.adapters {
            for (id, deployment) in &config.deployments {
                let kind = config.providers[&config.accounts[&deployment.account].provider].kind;
                if !deployment.chat_parameters.is_empty() {
                    ensure!(
                        adapters
                            .resolve(kind, Operation::Chat)
                            .is_some_and(|adapter| adapter.supports_chat_parameter_mapping()),
                        "deployment {id}: adapter does not support chat_parameters"
                    );
                }
                if deployment.capabilities.contains(&Capability::Realtime) {
                    let kind =
                        config.providers[&config.accounts[&deployment.account].provider].kind;
                    ensure!(
                        adapters.realtime(kind).is_some(),
                        "deployment {id}: realtime adapter is not registered"
                    );
                }
            }
            config.validate_fallback_scopes(adapters.as_ref())?;
        }
        let mut caller_ids = BTreeSet::new();
        let mut caller_hashes = Vec::new();
        for (index, caller) in config.callers.iter().enumerate() {
            ensure!(caller.id.0.len() <= 128, "caller ID exceeds 128 bytes");
            ensure!(
                !caller.id.0.is_empty() && caller_ids.insert(&caller.id),
                "caller IDs must be unique"
            );
            ensure!(
                !caller.models.is_empty(),
                "caller {} has no allowed models",
                caller.id
            );
            for model in &caller.models {
                ensure!(
                    model == "*" || config.models.contains_key(model),
                    "caller {}: unknown model",
                    caller.id
                );
            }
            let secret = resolver.resolve(&caller.token)?;
            let hash: [u8; 32] = Sha256::digest(secret.expose().as_bytes()).into();
            ensure!(
                !caller_hashes.iter().any(|(other, _)| other == &hash),
                "duplicate caller token"
            );
            caller_hashes.push((hash, index));
        }
        let mut circuit_bindings = BTreeMap::new();
        for id in config.deployments.keys() {
            for operation in Operation::ALL {
                circuit_bindings.insert(
                    (id.clone(), operation),
                    config.circuit_binding(id, operation)?,
                );
            }
        }
        let discovery = config
            .providers
            .values()
            .flat_map(Provider::all_endpoints)
            .filter_map(|endpoint| endpoint.discovery.cloned())
            .map(|key| (key, Arc::new(DiscoverySlot::default())))
            .collect();
        let media = config
            .media
            .as_ref()
            .map(|config| {
                compiler
                    .media
                    .as_ref()
                    .context("media storage factory is not configured")?
                    .prepare(config, resolver)
                    .map_err(anyhow::Error::from)
            })
            .transpose()?;
        let continuation_keys = config
            .continuation
            .as_ref()
            .map(|continuation| continuation.prepare(resolver))
            .transpose()?;
        Ok(Self {
            config,
            routes,
            credentials,
            circuit_bindings,
            caller_hashes,
            discovery,
            media,
            continuation_keys,
        })
    }

    pub fn authenticate(&self, token: &str) -> Option<&Caller> {
        let hash: [u8; 32] = Sha256::digest(token.as_bytes()).into();
        let mut found = None;
        for (expected, index) in &self.caller_hashes {
            if bool::from(expected.ct_eq(&hash)) {
                found = self.config.callers.get(*index);
            }
        }
        found
    }

    pub fn model_allowed(&self, caller: &Caller, alias: &str) -> bool {
        self.config.models.contains_key(alias)
            && (caller.models.contains("*") || caller.models.contains(alias))
    }
}

pub struct ConfigStore {
    current: ArcSwap<Snapshot>,
    initial_startup: crate::StartupConfig,
    startup: OnceLock<crate::StartupConfig>,
    // Weak resources let in-flight snapshots keep retired subscriptions alive.
    discovery: Mutex<BTreeMap<ServiceRef, Weak<DiscoverySlot>>>,
}
impl ConfigStore {
    pub fn new(snapshot: Snapshot) -> Self {
        let discovery = snapshot
            .discovery
            .iter()
            .map(|(key, slot)| (key.clone(), Arc::downgrade(slot)))
            .collect();
        Self {
            initial_startup: crate::StartupConfig {
                runtime: snapshot.config.runtime.clone(),
                logging: snapshot.config.logging.clone(),
            },
            startup: OnceLock::new(),
            current: ArcSwap::from_pointee(snapshot),
            discovery: Mutex::new(discovery),
        }
    }
    /// Called once by the executable after applying explicit startup overrides.
    pub fn configure_startup(&self, startup: crate::StartupConfig) -> Result<()> {
        startup.validate()?;
        self.startup
            .set(startup)
            .map_err(|_| anyhow::anyhow!("startup configuration already initialized"))
    }
    /// Never follows policy updates. Embedders without overrides use the initial document.
    pub fn startup(&self) -> &crate::StartupConfig {
        self.startup.get_or_init(|| self.initial_startup.clone())
    }
    pub fn snapshot(&self) -> Arc<Snapshot> {
        self.current.load_full()
    }
    pub fn replace_yaml(&self, yaml: &str, compiler: &ConfigCompiler) -> Result<()> {
        let next = self.prepare_yaml(yaml, compiler)?;
        self.publish(next);
        Ok(())
    }
    /// Prepare credentials/resources before atomically publishing a complete revision.
    pub fn prepare_yaml(&self, yaml: &str, compiler: &ConfigCompiler) -> Result<Snapshot> {
        let config: Config = serde_yaml_ng::from_str(yaml).context("invalid configuration YAML")?;
        anyhow::ensure!(
            config.usage.weekly_tables == self.current.load().config.usage.weekly_tables,
            "usage.weekly_tables is startup-only; configure every instance with the same future cutover and restart"
        );
        // The watcher detects changes by content digest; revision is an operator label,
        // not a prerequisite for applying updated keys, models or limits.
        let mut next = Snapshot::compile(config, compiler)?;
        let mut registry = self.discovery.lock().unwrap_or_else(|e| e.into_inner());
        registry.retain(|_, slot| slot.strong_count() > 0);
        for (key, slot) in &mut next.discovery {
            if let Some(existing) = registry.get(key).and_then(Weak::upgrade) {
                *slot = existing;
            } else {
                registry.insert(key.clone(), Arc::downgrade(slot));
            }
        }
        Ok(next)
    }
    pub fn publish(&self, next: Snapshot) {
        self.current.store(Arc::new(next));
    }
}
