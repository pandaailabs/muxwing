//! Startup logging settings; the application resolves environment overrides before validation.
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::hash::{Hash, Hasher};

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct LoggingConfig {
    pub level: String,
    /// Bounded, lossy queue, created once at startup.
    pub queue_capacity: usize,
    /// Oversized formatted JSON records are dropped, never cut into invalid JSON.
    pub max_line_bytes: usize,
    pub upstream_requests: RequestLogging,
}
impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: "info".into(),
            queue_capacity: 4096,
            max_line_bytes: 65536,
            upstream_requests: RequestLogging::default(),
        }
    }
}
impl LoggingConfig {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=65536).contains(&self.queue_capacity),
            "logging.queue_capacity must be 1..=65536"
        );
        ensure!(
            (1024..=1048576).contains(&self.max_line_bytes),
            "logging.max_line_bytes must be 1024..=1048576"
        );
        let requests = &self.upstream_requests;
        ensure!(
            requests.sample_rate.is_finite() && (0.0..=1.0).contains(&requests.sample_rate),
            "logging.upstream_requests.sample_rate must be finite and 0..=1"
        );
        ensure!(
            (1..=65536).contains(&requests.max_body_bytes),
            "logging.upstream_requests.max_body_bytes must be 1..=65536"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RequestLogging {
    pub enabled: bool,
    pub sample_rate: f64,
    pub max_body_bytes: usize,
}
impl Default for RequestLogging {
    fn default() -> Self {
        Self {
            enabled: false,
            sample_rate: 0.1,
            max_body_bytes: 8192,
        }
    }
}
impl RequestLogging {
    /// Use the server request ID so retries share a decision and callers cannot select it.
    pub fn includes(&self, request_id: &str) -> bool {
        if !self.enabled || self.sample_rate <= 0.0 {
            return false;
        }
        if self.sample_rate >= 1.0 {
            return true;
        }
        let mut hash = std::collections::hash_map::DefaultHasher::new();
        request_id.hash(&mut hash);
        (hash.finish() as f64 / (u64::MAX as f64 + 1.0)) < self.sample_rate
    }
    /// Borrow the original body; do not allocate a second copy of prompts/base64 images.
    pub fn body<'a>(&self, body: &'a str) -> &'a str {
        let end = body.floor_char_boundary(self.max_body_bytes.min(body.len()));
        &body[..end]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sampling_is_consistent_and_body_limit_preserves_utf8() {
        let mut policy = RequestLogging {
            enabled: true,
            sample_rate: 0.25,
            max_body_bytes: 5,
        };
        for n in 0..1000 {
            let id = format!("req_{n}");
            assert_eq!(policy.includes(&id), policy.includes(&id));
        }
        let selected = (0..10000)
            .filter(|n| policy.includes(&format!("req_{n}")))
            .count();
        assert!((2000..3000).contains(&selected));
        assert_eq!(policy.body("你好hello"), "你");
        policy.sample_rate = 0.0;
        assert!(!policy.includes("request"));
        policy.sample_rate = 1.0;
        assert!(policy.includes("request"));
        policy.enabled = false;
        assert!(!policy.includes("request"));
    }
    #[test]
    fn invalid_policies_are_rejected() {
        let mut config = LoggingConfig::default();
        assert!(config.validate().is_ok());
        for rate in [f64::NAN, f64::INFINITY, -0.1, 1.1] {
            config.upstream_requests.sample_rate = rate;
            assert!(config.validate().is_err());
        }
        config.upstream_requests.sample_rate = 1.0;
        config.queue_capacity = 0;
        assert!(config.validate().is_err());
        config.queue_capacity = 4096;
        config.max_line_bytes = 0;
        assert!(config.validate().is_err());
    }
}
