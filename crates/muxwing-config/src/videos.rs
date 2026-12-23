use anyhow::{Result, ensure};
use muxwing_core::domain::{Capability, DeploymentId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VideoFallbackPolicy {
    pub model: String,
    pub primary: DeploymentId,
    pub backup: DeploymentId,
    #[serde(default)]
    pub create_400_codes: BTreeSet<String>,
    #[serde(default)]
    pub poll_400_codes: BTreeSet<String>,
    #[serde(default)]
    pub failed_task_codes: BTreeSet<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct VideoConfig {
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub fallback_policies: BTreeMap<String, VideoFallbackPolicy>,
    /// Policy applied when the caller omits a policy name.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub default_fallback_policies: BTreeMap<String, String>,
    /// Provider task retention is seven days; metadata cannot outlive its native task.
    pub job_ttl_seconds: u64,
    pub poll_interval_ms: u64,
    pub max_download_bytes: usize,
    pub download_timeout_ms: u64,
}
impl Default for VideoConfig {
    fn default() -> Self {
        Self {
            fallback_policies: BTreeMap::new(),
            default_fallback_policies: BTreeMap::new(),
            job_ttl_seconds: 604800,
            poll_interval_ms: 1000,
            max_download_bytes: 256 * 1024 * 1024,
            download_timeout_ms: 120000,
        }
    }
}
impl VideoConfig {
    pub(crate) fn validate(&self, config: &crate::Config) -> Result<()> {
        ensure!(
            (3600..=604800).contains(&self.job_ttl_seconds),
            "video task TTL must be 3600..=604800 seconds"
        );
        ensure!(
            (100..=60000).contains(&self.poll_interval_ms),
            "video poll interval must be 100..=60000 ms"
        );
        ensure!(
            (1024..=1024 * 1024 * 1024).contains(&self.max_download_bytes),
            "video download limit must be 1 KiB..=1 GiB"
        );
        ensure!(
            (1000..=600000).contains(&self.download_timeout_ms),
            "video download deadline must be 1000..=600000 ms"
        );
        for (model, name) in &self.default_fallback_policies {
            ensure!(
                self.fallback_policies
                    .get(name)
                    .is_some_and(|p| &p.model == model),
                "default video fallback for {model}: unknown or mismatched policy {name}"
            );
        }
        for (name, policy) in &self.fallback_policies {
            ensure!(
                !name.is_empty() && name.len() <= 128,
                "invalid video fallback policy name"
            );
            let model = config
                .models
                .get(&policy.model)
                .ok_or_else(|| anyhow::anyhow!("video fallback {name}: missing model"))?;
            ensure!(
                policy.primary != policy.backup,
                "video fallback {name}: identical targets"
            );
            for id in [&policy.primary, &policy.backup] {
                ensure!(
                    model.deployments.contains(id)
                        && config
                            .deployments
                            .get(id)
                            .is_some_and(|d| d.capabilities.contains(&Capability::Videos)),
                    "video fallback {name}: invalid deployment {id}"
                );
            }
            let codes = [
                &policy.create_400_codes,
                &policy.poll_400_codes,
                &policy.failed_task_codes,
            ];
            ensure!(
                codes.iter().any(|c| !c.is_empty())
                    && codes.iter().all(|c| c.len() <= 64
                        && c.iter().all(|s| !s.is_empty()
                            && s.len() <= 256
                            && !s.chars().any(char::is_control))),
                "video fallback {name}: expected explicit upstream error codes"
            );
        }
        Ok(())
    }
}
