use muxwing_config::{Config, ConfigCompiler, ConfigStore, Snapshot, Strategy};
use muxwing_core::{
    credentials::{CredentialError, Secret, SecretRef, UpstreamCredential},
    domain::{AccountId, DeploymentId},
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::Semaphore;

pub const PRIMARY: &str = "mock-account";
pub const FALLBACK: &str = "fallback-account";

pub struct Gate {
    entered: Semaphore,
    release: Semaphore,
}

impl Gate {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        })
    }
    pub async fn block(&self) {
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
    }
    pub async fn entered(&self) {
        self.entered.acquire().await.unwrap().forget();
    }
    pub fn release(&self) {
        self.release.add_permits(1);
    }
}

pub struct PendingCredential {
    pub gate: Arc<Gate>,
    pub calls: AtomicUsize,
}

#[async_trait::async_trait]
impl UpstreamCredential for PendingCredential {
    async fn token(&self) -> Result<Secret, CredentialError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.gate.block().await;
        }
        Secret::parse("test-key", &SecretRef::Inline("test-key".into()))
    }
}

pub fn configure(config: &mut Config, fallback: bool) {
    let primary = AccountId(PRIMARY.into());
    let account = config.accounts.get_mut(&primary).unwrap();
    account.credential = SecretRef::Inline("test-key".into());
    account.max_concurrency = 1;
    account.circuit_breaker.enabled = true;
    let account = account.clone();
    let mut deployment = config.deployments[&DeploymentId("mock-chat".into())].clone();
    let group = config.models.get_mut("agent-default").unwrap();
    group.strategy = Strategy::Priority;
    group.retry.max_attempts = 2;
    group.retry.backoff_ms = 0;
    if fallback {
        let fallback = AccountId(FALLBACK.into());
        let id = DeploymentId("fallback".into());
        deployment.account = fallback.clone();
        deployment.priority = 2;
        config.accounts.insert(fallback, account);
        config.deployments.insert(id.clone(), deployment);
        group.deployments.push(id);
    }
}

pub fn publish_unavailable(store: &ConfigStore, remove: bool) {
    let mut config = store.snapshot().config.clone();
    config.revision = if remove { "removed" } else { "disabled" }.into();
    let primary = AccountId(PRIMARY.into());
    if remove {
        config.accounts.remove(&primary);
        config.deployments.retain(|_, d| d.account != primary);
        for group in config.models.values_mut() {
            group
                .deployments
                .retain(|id| config.deployments.contains_key(id));
        }
        config
            .models
            .retain(|_, group| !group.deployments.is_empty());
    } else {
        config.accounts.get_mut(&primary).unwrap().enabled = false;
    }
    store.publish(Snapshot::compile(config, &ConfigCompiler::default()).unwrap());
}
