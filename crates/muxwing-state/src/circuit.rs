//! Cross-instance health for confirmed upstream rejections, with fenced recovery probes.
#[cfg(feature = "redis")]
use crate::{Store, Unavailable};
#[cfg(feature = "redis")]
use muxwing_core::routing::circuit::{CircuitBreakerPolicy, MAX_OPEN_TIMEOUT_MS};
#[cfg(feature = "redis")]
use std::{sync::Arc, time::Duration};
#[cfg(feature = "redis")]
use tracing::Instrument;

/// Stable labels for one deployment and operation. Never include credentials.
#[derive(Debug, Default)]
pub struct CircuitTarget {
    pub provider: String,
    pub account: String,
    pub deployment: String,
    pub operation: &'static str,
}

impl CircuitTarget {
    pub fn log_transition(&self, transition: &'static str, state_key: Option<&str>) {
        let message = if state_key.is_some() {
            "shared upstream circuit changed"
        } else {
            "local upstream circuit changed"
        };
        macro_rules! emit {
            ($level:expr) => {
                tracing::event!($level, provider = %self.provider, account = %self.account,
                    deployment = %self.deployment, operation = self.operation,
                    state_key, transition, message)
            };
        }
        if transition == "open" {
            emit!(tracing::Level::ERROR);
        } else {
            emit!(tracing::Level::INFO);
        }
    }
}

#[cfg(feature = "redis")]
pub use remote::{Outcome, Permit};
#[cfg(feature = "redis")]
mod remote {
    use super::*;
    pub enum Outcome {
        Success,
        Rejected { retry_after: Option<Duration> },
        Ignored,
    }
    pub struct Permit {
        store: Arc<Store>,
        base: String,
        epoch: String,
        owner: String,
        probe: bool,
        policy: CircuitBreakerPolicy,
        retention_ms: u64,
        active: bool,
        target: Option<Arc<CircuitTarget>>,
    }
    impl Store {
        pub async fn circuit(
            self: &Arc<Self>,
            binding: &[u8],
            policy: CircuitBreakerPolicy,
            ttl: Duration,
        ) -> Result<Option<Permit>, Unavailable> {
            let base = self.key("circuit", binding);
            let owner = uuid::Uuid::new_v4().to_string();
            let retention_ms = (ttl.as_millis() as u64)
                .saturating_add(MAX_OPEN_TIMEOUT_MS)
                .saturating_add(60_000);
            let mut cmd = redis::cmd("EVAL");
            cmd.arg(include_str!("circuit_acquire.lua"))
                .arg(2)
                .arg(format!("{base}:state"))
                .arg(format!("{base}:probes"))
                .arg(&owner)
                .arg(policy.half_open_max_probes)
                .arg(ttl.as_millis().max(1) as u64)
                .arg(retention_ms);
            let (admitted, epoch, probe): (bool, String, bool) =
                self.command("circuit_acquire", cmd).await?;
            Ok(admitted.then(|| Permit {
                store: self.clone(),
                base,
                epoch,
                owner,
                probe,
                policy,
                retention_ms,
                active: true,
                target: None,
            }))
        }
    }
    impl Permit {
        pub fn with_target(mut self, target: Arc<CircuitTarget>) -> Self {
            // circuit_acquire.lua assigns the new epoch to the first probe owner.
            if self.probe && self.epoch == self.owner {
                target.log_transition("half_open", Some(&self.base));
            }
            self.target = Some(target);
            self
        }

        pub fn finish(mut self, outcome: Outcome) {
            self.active = false;
            self.submit(outcome);
        }
        fn submit(&self, outcome: Outcome) {
            let (result, retry_ms) = match outcome {
                Outcome::Success => ("success", 0),
                Outcome::Ignored => ("ignored", 0),
                Outcome::Rejected { retry_after } => (
                    "failure",
                    retry_after.map_or(0, |d| {
                        d.as_millis().min(u128::from(MAX_OPEN_TIMEOUT_MS)) as u64
                    }),
                ),
            };
            let mut cmd = redis::cmd("EVAL");
            cmd.arg(include_str!("circuit_finish.lua"))
                .arg(2)
                .arg(format!("{}:state", self.base))
                .arg(format!("{}:probes", self.base))
                .arg(&self.epoch)
                .arg(&self.owner)
                .arg(self.probe)
                .arg(result)
                .arg(self.policy.failure_threshold)
                .arg(
                    self.policy
                        .open_timeout_ms
                        .max(retry_ms)
                        .min(MAX_OPEN_TIMEOUT_MS),
                )
                .arg(uuid::Uuid::new_v4().to_string())
                .arg(self.retention_ms);
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                let store = self.store.clone();
                let key = self.base.clone();
                let target = self.target.clone();
                runtime.spawn(
                async move {
                    let result: Result<i64, _> = store.command("circuit_finish", cmd).await;
                    if let Ok(transition @ (1 | 2)) = result {
                        let transition = if transition == 1 { "open" } else { "closed" };
                        if let Some(target) = target {
                            target.log_transition(transition, Some(&key));
                        } else if transition == "open" {
                            tracing::error!(state_key = %key, transition, "shared upstream circuit changed");
                        } else {
                            tracing::info!(state_key = %key, transition, "shared upstream circuit changed");
                        }
                    }
                }
                .instrument(tracing::Span::current()),
            );
            }
        }
    }
    impl Drop for Permit {
        fn drop(&mut self) {
            if self.active {
                self.submit(Outcome::Ignored);
            }
        }
    }
}
