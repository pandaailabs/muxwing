use crate::Config;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

/// Counts active upstream HTTP calls across deployments, accounts and gateway replicas.
/// Async video jobs need a different lifecycle and are deliberately not counted here.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CapacityPool {
    pub max_concurrency: usize,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct CapacityPolicy {
    pub on_full: OnFull,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_wait_ms: Option<u64>,
}
impl CapacityPolicy {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
}
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OnFull {
    #[default]
    Wait,
    Reject,
}

pub(crate) fn validate(config: &Config) -> Result<()> {
    ensure!(
        config.capacity_pools.len() <= 1024,
        "at most 1024 capacity pools are allowed"
    );
    for (id, pool) in &config.capacity_pools {
        ensure!(
            !id.is_empty()
                && id.len() <= 128
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b)),
            "invalid capacity pool ID"
        );
        ensure!(
            pool.max_concurrency > 0,
            "capacity pool {id}: max_concurrency must be positive"
        );
    }
    for (id, deployment) in &config.deployments {
        ensure!(
            deployment
                .capacity_pool
                .as_ref()
                .is_none_or(|pool| config.capacity_pools.contains_key(pool)),
            "deployment {id}: capacity pool does not exist"
        );
    }
    for (id, model) in &config.models {
        ensure!(
            model
                .capacity
                .max_wait_ms
                .is_none_or(|ms| model.capacity.on_full == OnFull::Wait
                    && ms > 0
                    && ms <= model.retry.total_timeout_ms),
            "model {id}: max_wait_ms requires on_full=wait and a positive value within total_timeout_ms"
        );
    }
    Ok(())
}
