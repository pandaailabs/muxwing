//! Process-local capacity and durable video metadata, with optional Redis coordination.
use anyhow::{Result, ensure};
use muxwing_core::credentials::SecretRef;
#[cfg(feature = "redis")]
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::{Arc, OnceLock};
#[cfg(feature = "redis")]
use tokio::sync::OnceCell;
mod local;

#[cfg(feature = "redis")]
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};
pub mod capacity;
pub mod circuit;
pub mod lease;
pub mod videos;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub redis_url: Option<SecretRef>,
    pub namespace: String,
    pub timeout_ms: u64,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            redis_url: None,
            namespace: "muxwing".into(),
            timeout_ms: 100,
        }
    }
}
impl Config {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (10..=1000).contains(&self.timeout_ms),
            "shared_state.timeout_ms must be 10..=1000"
        );
        ensure!(
            !self.namespace.is_empty()
                && self.namespace.len() <= 80
                && self
                    .namespace
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b':')),
            "shared_state.namespace must contain 1..=80 letters, numbers, '-', '_' or ':'"
        );
        Ok(())
    }
}

pub struct Store {
    namespace: String,
    local: Option<local::Local>,
    #[cfg(feature = "redis")]
    remote: Option<Remote>,
}

#[cfg(feature = "redis")]
struct Remote {
    client: redis::Client,
    connection: OnceCell<ConnectionManager>,
    timeout: Duration,
    unavailable_until: AtomicU64,
}
static SHARED: OnceLock<Arc<Store>> = OnceLock::new();
pub fn install(store: Arc<Store>) -> Result<()> {
    SHARED
        .set(store)
        .map_err(|_| anyhow::anyhow!("shared state already initialized"))
}
pub fn shared() -> Option<Arc<Store>> {
    SHARED.get().cloned()
}

impl Store {
    pub fn local(path: std::path::PathBuf, config: &Config) -> Result<Arc<Self>> {
        config.validate()?;
        ensure!(
            config.redis_url.is_none(),
            "local state does not accept redis_url"
        );
        Ok(Arc::new(Self {
            namespace: config.namespace.clone(),
            local: Some(local::Local::new(path)),
            #[cfg(feature = "redis")]
            remote: None,
        }))
    }

    pub fn is_remote(&self) -> bool {
        self.local.is_none()
    }

    #[cfg(feature = "redis")]
    pub fn new(url: &str, config: &Config) -> Result<Arc<Self>> {
        config.validate()?;
        let client =
            redis::Client::open(url).map_err(|_| anyhow::anyhow!("invalid shared Redis URL"))?;
        Ok(Arc::new(Self {
            local: None,
            namespace: config.namespace.clone(),
            remote: Some(Remote {
                client,
                connection: OnceCell::new(),
                timeout: Duration::from_millis(config.timeout_ms),
                unavailable_until: AtomicU64::new(0),
            }),
        }))
    }
    /// All keys for one identity share a Redis Cluster hash slot; identities are opaque hashes.
    pub fn key(&self, kind: &str, identity: &[u8]) -> String {
        format!(
            "{}:{}:{{{:x}}}",
            self.namespace,
            kind,
            Sha256::digest(identity)
        )
    }
    pub async fn get(&self, key: &str) -> Result<Option<String>, Unavailable> {
        if let Some(local) = &self.local {
            return local.get(key).await;
        }
        #[cfg(feature = "redis")]
        {
            return self.remote.as_ref().ok_or(Unavailable)?.get(key).await;
        }
        #[cfg(not(feature = "redis"))]
        Err(Unavailable)
    }
    pub async fn ping(&self) -> Result<(), Unavailable> {
        if let Some(local) = &self.local {
            return local.run(|_| Ok(())).await;
        }
        #[cfg(feature = "redis")]
        {
            return self.remote.as_ref().ok_or(Unavailable)?.ping().await;
        }
        #[cfg(not(feature = "redis"))]
        Err(Unavailable)
    }
    #[cfg(feature = "redis")]
    pub async fn command<T: redis::FromRedisValue>(
        &self,
        operation: &'static str,
        command: redis::Cmd,
    ) -> Result<T, Unavailable> {
        self.remote
            .as_ref()
            .ok_or(Unavailable)?
            .command(operation, command)
            .await
    }
}
#[cfg(feature = "redis")]
impl Remote {
    async fn connection(&self) -> redis::RedisResult<ConnectionManager> {
        self.connection
            .get_or_try_init(|| {
                ConnectionManager::new_with_config(
                    self.client.clone(),
                    ConnectionManagerConfig::new()
                        .set_number_of_retries(0)
                        .set_connection_timeout(Some(self.timeout))
                        .set_response_timeout(Some(self.timeout)),
                )
            })
            .await
            .cloned()
    }
    pub async fn command<T: redis::FromRedisValue>(
        &self,
        operation: &'static str,
        command: redis::Cmd,
    ) -> Result<T, Unavailable> {
        if now_ms() < self.unavailable_until.load(Ordering::Relaxed) {
            return Err(Unavailable);
        }
        let started = Instant::now();
        let result = tokio::time::timeout(self.timeout, async {
            let mut connection = self.connection().await?;
            command.query_async::<T>(&mut connection).await
        })
        .await;
        match result {
            Ok(Ok(value)) => Ok(value),
            error => {
                let until = now_ms().saturating_add(1000);
                if self.unavailable_until.swap(until, Ordering::Relaxed) < now_ms() {
                    let kind = match &error {
                        Err(_) => "timeout",
                        Ok(Err(_)) => "redis_error",
                        _ => unreachable!(),
                    };
                    // Redis errors can echo URLs/arguments. Keep the static Redis error code only.
                    let code = match &error {
                        Ok(Err(e)) => e.code(),
                        _ => None,
                    };
                    let redis_kind = match &error {
                        Ok(Err(e)) => Some(format!("{:?}", e.kind())),
                        _ => None,
                    };
                    tracing::warn!(
                        operation,
                        error_kind = kind,
                        redis_code = code,
                        redis_kind,
                        elapsed_ms = started.elapsed().as_millis(),
                        "shared Redis operation failed"
                    );
                }
                Err(Unavailable)
            }
        }
    }
    pub async fn get(&self, key: &str) -> Result<Option<String>, Unavailable> {
        let mut cmd = redis::cmd("GET");
        cmd.arg(key);
        self.command("get", cmd).await
    }
    pub async fn ping(&self) -> Result<(), Unavailable> {
        let _: String = self.command("ping", redis::cmd("PING")).await?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct Unavailable;
impl std::fmt::Display for Unavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("shared state unavailable")
    }
}
impl std::error::Error for Unavailable {}
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
