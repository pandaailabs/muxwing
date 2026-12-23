//! Service-side circuit breaker policy; health belongs to each deployment operation.

use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

pub const MAX_OPEN_TIMEOUT_MS: u64 = 3_600_000;

/// Every deployment inherits its account's policy, while runtime health is isolated
/// by deployment and operation. These bounds protect service state and recovery
/// budgets; they are not upstream protocol limits.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct CircuitBreakerPolicy {
    /// Enabled by default; explicit false opts an account out of health isolation.
    pub enabled: bool,
    /// Consecutive upstream failures required to open a closed circuit.
    pub failure_threshold: u32,
    /// Minimum delay before an open circuit permits recovery probes.
    pub open_timeout_ms: u64,
    /// Maximum simultaneous probes while testing recovery. Recovery requires
    /// this many successful probes; cancellation releases a probe slot.
    pub half_open_max_probes: u32,
}

impl Default for CircuitBreakerPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            failure_threshold: 3,
            open_timeout_ms: 10_000,
            half_open_max_probes: 1,
        }
    }
}

impl CircuitBreakerPolicy {
    /// Validate budgets even when disabled, so enabling a policy cannot expose
    /// previously accepted invalid settings.
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=1_000).contains(&self.failure_threshold),
            "circuit_breaker failure_threshold must be 1..=1000"
        );
        ensure!(
            (1..=MAX_OPEN_TIMEOUT_MS).contains(&self.open_timeout_ms),
            "circuit_breaker open_timeout_ms must be 1..=3600000"
        );
        ensure!(
            (1..=100).contains(&self.half_open_max_probes),
            "circuit_breaker half_open_max_probes must be 1..=100"
        );
        Ok(())
    }
}
