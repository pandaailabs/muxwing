//! Process resources are resolved once, before accepting requests.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimeConfig {
    pub listen: String,
    pub threads: usize,
    pub control_threads: usize,
    pub mysql_max_connections: u32,
    pub shutdown_propagation_ms: u64,
    pub shutdown_drain_timeout_ms: u64,
}
impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:8080".into(),
            threads: 2,
            control_threads: 2,
            mysql_max_connections: 2,
            shutdown_propagation_ms: 10_000,
            shutdown_drain_timeout_ms: 120_000,
        }
    }
}
impl RuntimeConfig {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.listen.trim().is_empty(),
            "runtime.listen must not be empty"
        );
        ensure!(self.threads > 0, "runtime.threads must be positive");
        ensure!(
            self.control_threads > 0,
            "runtime.control_threads must be positive"
        );
        ensure!(
            self.mysql_max_connections > 0,
            "runtime.mysql_max_connections must be positive"
        );
        ensure!(
            self.shutdown_propagation_ms <= 60_000,
            "runtime.shutdown_propagation_ms must be 0..=60000"
        );
        ensure!(
            (1_000..=3_600_000).contains(&self.shutdown_drain_timeout_ms),
            "runtime.shutdown_drain_timeout_ms must be 1000..=3600000"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct StartupConfig {
    pub runtime: RuntimeConfig,
    pub logging: crate::LoggingConfig,
}
impl StartupConfig {
    pub fn validate(&self) -> Result<()> {
        self.runtime.validate()?;
        self.logging.validate()
    }
}
