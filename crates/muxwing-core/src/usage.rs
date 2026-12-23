use crate::providers::TokenUsage;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use thiserror::Error;

pub const MAX_QUEUE: usize = 65_536;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct UsageAttribution {
    pub business: String,
}

impl UsageAttribution {
    pub fn validate(&self) -> bool {
        !self.business.is_empty()
            && self.business.len() <= 64
            && self
                .business
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_.-".contains(&b))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct UsagePolicy {
    /// MySQL connection loaded at service startup; available to external sinks.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mysql_url: Option<crate::credentials::SecretRef>,
    pub queue_capacity: usize,
    pub batch_size: usize,
    pub flush_interval_ms: u64,
    /// Reserved serialized payload budget; runtime object overhead is additional.
    pub max_pending_bytes: u64,
    pub max_event_bytes: usize,
    pub mysql_batch_bytes: usize,
    pub mysql_timeout_ms: u64,
    pub mysql_retry_max_ms: u64,
    /// Startup-only: all instances must use the same cutover and timezone.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub weekly_tables: Option<WeeklyUsagePolicy>,
}
impl Default for UsagePolicy {
    fn default() -> Self {
        Self {
            mysql_url: None,
            queue_capacity: 8192,
            batch_size: 128,
            flush_interval_ms: 200,
            max_pending_bytes: 64 * 1024 * 1024,
            max_event_bytes: 64 * 1024,
            mysql_batch_bytes: 4 * 1024 * 1024,
            mysql_timeout_ms: 10_000,
            mysql_retry_max_ms: 30_000,
            weekly_tables: None,
        }
    }
}
/// Weekly tables keep weeks overlapping the current calendar month. Cleanup starts
/// after a grace period; older delayed events expire under the same retention rule.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct WeeklyUsagePolicy {
    pub cutover_at_ms: u64,
    pub utc_offset_minutes: i32,
    pub maintenance_interval_secs: u64,
    pub maintenance_timeout_secs: u64,
    pub cleanup_grace_hours: u64,
}
impl Default for WeeklyUsagePolicy {
    fn default() -> Self {
        Self {
            cutover_at_ms: 0,
            utc_offset_minutes: 480,
            maintenance_interval_secs: 60,
            maintenance_timeout_secs: 20,
            cleanup_grace_hours: 48,
        }
    }
}
impl WeeklyUsagePolicy {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1_577_836_800_000..=4_102_444_800_000).contains(&self.cutover_at_ms),
            "usage weekly_tables.cutover_at_ms must be an explicit timestamp in 2020..=2100"
        );
        ensure!(
            (-720..=840).contains(&self.utc_offset_minutes),
            "invalid weekly table UTC offset"
        );
        ensure!(
            (5..=3600).contains(&self.maintenance_interval_secs),
            "weekly maintenance interval must be 5..=3600 seconds"
        );
        ensure!(
            (2..=60).contains(&self.maintenance_timeout_secs),
            "weekly maintenance timeout must be 2..=60 seconds"
        );
        ensure!(
            (24..=168).contains(&self.cleanup_grace_hours),
            "weekly cleanup grace must be 24..=168 hours"
        );
        Ok(())
    }
}

impl UsagePolicy {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (2..=MAX_QUEUE).contains(&self.queue_capacity),
            "usage queue_capacity must be 2..=65536"
        );
        ensure!(
            (1..=512).contains(&self.batch_size),
            "usage batch_size must be 1..=512"
        );
        ensure!(
            (10..=5000).contains(&self.flush_interval_ms),
            "usage flush_interval_ms must be 10..=5000"
        );
        ensure!(
            (4096..=1_048_576).contains(&self.max_event_bytes),
            "usage max_event_bytes must be 4096..=1048576"
        );
        ensure!(
            self.max_pending_bytes >= 2 * self.max_event_bytes as u64,
            "usage memory budget must fit two maximum-sized events"
        );
        ensure!(
            (1_048_576..=16_777_216).contains(&self.mysql_batch_bytes),
            "usage mysql_batch_bytes must be 1..=16 MiB"
        );
        ensure!(
            (100..=120_000).contains(&self.mysql_timeout_ms),
            "usage mysql_timeout_ms must be 100..=120000"
        );
        ensure!(
            (250..=300_000).contains(&self.mysql_retry_max_ms),
            "usage mysql_retry_max_ms must be 250..=300000"
        );
        if let Some(weekly) = &self.weekly_tables {
            weekly.validate()?;
        }
        Ok(())
    }
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptStatus {
    #[default]
    Running,
    Succeeded,
    PartialSuccess,
    Failed,
    Interrupted,
}

impl AttemptStatus {
    pub fn is_terminal(self) -> bool {
        self != Self::Running
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::PartialSuccess => "partial_success",
            Self::Failed => "failed",
            Self::Interrupted => "interrupted",
        }
    }
}

impl std::fmt::Display for AttemptStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Latest state of one upstream attempt. Start and finish update the same ledger row.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct UsageRecord {
    pub request_id: String,
    pub attempt_id: String,
    pub caller: String,
    /// Caller-declared business code. Authentication always owns caller identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub business: Option<String>,
    pub provider: String,
    pub account: String,
    pub model_alias: String,
    pub requested_model: String,
    pub actual_model: Option<String>,
    pub revision: String,
    pub endpoint: String,
    pub attempt_number: u32,
    /// Zero-based child index for a planned batch, absent for a direct request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subrequest_index: Option<u32>,
    pub retry_reason: Option<String>,
    pub started_at_ms: u64,
    pub recorded_at_ms: u64,
    pub elapsed_ms: u64,
    pub first_output_ms: Option<u64>,
    pub upstream_request_id: Option<String>,
    pub upstream_response_id: Option<String>,
    pub upstream_status: Option<u16>,
    pub acceptance: String,
    pub status: AttemptStatus,
    pub error_code: Option<String>,
    pub usage: TokenUsage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub audio: Option<crate::providers::AudioUsage>,
    pub raw_usage_truncated: bool,
}

impl UsageRecord {
    pub fn bounded_json(&self, max_bytes: usize) -> Result<Vec<u8>> {
        let mut encoded = serde_json::to_vec(self)?;
        if encoded.len() > max_bytes {
            let mut compact = self.clone();
            compact.usage.raw = None;
            compact.raw_usage_truncated = true;
            encoded = serde_json::to_vec(&compact)?;
        }
        ensure!(
            encoded.len() <= max_bytes,
            "accounting metadata exceeds event bound"
        );
        Ok(encoded)
    }
}

#[derive(Default)]
pub struct UsageMetrics {
    pub reserved: AtomicUsize,
    pub reserved_bytes: AtomicU64,
    pub queued: AtomicUsize,
    pub lost_events: AtomicU64,
    pub mysql_errors: AtomicU64,
    pub mysql_written_events: AtomicU64,
    pub retention_expired_events: AtomicU64,
    pub weekly_maintenance_errors: AtomicU64,
    pub weekly_lock_skips: AtomicU64,
    pub weekly_tables_dropped: AtomicU64,
    pub weekly_last_maintenance_ms: AtomicU64,
    pub last_mysql_write_ms: AtomicU64,
    pub oldest_pending_ms: AtomicU64,
    pub worker_unavailable: AtomicBool,
    pub draining: AtomicBool,
    pub writer_done: AtomicBool,
}
impl UsageMetrics {
    pub fn snapshot(&self) -> serde_json::Value {
        serde_json::json!({
            "reserved_events":self.reserved.load(Ordering::Acquire),
            "reserved_bytes":self.reserved_bytes.load(Ordering::Acquire),
            "pending_events":self.queued.load(Ordering::Acquire),
            "lost_events":self.lost_events.load(Ordering::Relaxed),
            "mysql_errors":self.mysql_errors.load(Ordering::Relaxed),
            "mysql_written_events":self.mysql_written_events.load(Ordering::Relaxed),
            "retention_expired_events":self.retention_expired_events.load(Ordering::Relaxed),
            "weekly_maintenance_errors":self.weekly_maintenance_errors.load(Ordering::Relaxed),
            "weekly_lock_skips":self.weekly_lock_skips.load(Ordering::Relaxed),
            "weekly_tables_dropped":self.weekly_tables_dropped.load(Ordering::Relaxed),
            "weekly_last_maintenance_ms":self.weekly_last_maintenance_ms.load(Ordering::Relaxed),
            "last_mysql_write_ms":self.last_mysql_write_ms.load(Ordering::Relaxed),
            "oldest_pending_age_ms":match self.oldest_pending_ms.load(Ordering::Acquire) {0 => None, value => Some(now_ms().saturating_sub(value))},
            "worker_unavailable":self.worker_unavailable.load(Ordering::Acquire),
            "draining":self.draining.load(Ordering::Acquire),
        })
    }
}

/// A credit remains occupied from before an upstream attempt until MySQL commit.
pub struct UsagePermit {
    metrics: Arc<UsageMetrics>,
    max_bytes: usize,
    reserved_bytes: usize,
}
impl UsagePermit {
    /// The caller must already have reserved one event and `max_bytes` on these metrics.
    pub fn from_reserved(metrics: Arc<UsageMetrics>, max_bytes: usize) -> Self {
        Self {
            metrics,
            max_bytes,
            reserved_bytes: max_bytes,
        }
    }
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }

    /// Once an event is serialized, retain its exact payload charge until commit.
    /// Credits for an upstream attempt's unfinished event still reserve max_bytes.
    pub fn retain_serialized_bytes(&mut self, bytes: usize) -> Result<(), UsageEnqueueError> {
        if bytes == 0 || bytes > self.reserved_bytes {
            return Err(UsageEnqueueError::InvalidEvent);
        }
        let released = self.reserved_bytes - bytes;
        self.metrics
            .reserved_bytes
            .fetch_sub(released as u64, Ordering::AcqRel);
        self.reserved_bytes = bytes;
        Ok(())
    }
}
impl Drop for UsagePermit {
    fn drop(&mut self) {
        self.metrics
            .reserved_bytes
            .fetch_sub(self.reserved_bytes as u64, Ordering::AcqRel);
        self.metrics.reserved.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug, Error)]
pub enum UsageEnqueueError {
    #[error("accounting backlog has reached its configured limit")]
    Full,
    #[error("accounting worker is unavailable or shutting down")]
    Unavailable,
    #[error("accounting event exceeds its reserved size")]
    InvalidEvent,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UsageCommit {
    pub written: usize,
    pub expired: usize,
}

#[async_trait::async_trait]
pub trait UsageLedger: Send + Sync {
    /// Atomic idempotent upsert by attempt ID. Terminal states must never regress.
    /// Errors retain the bounded in-memory batch.
    async fn commit(&self, events: &[UsageRecord]) -> Result<()>;
    async fn commit_report(&self, events: &[UsageRecord]) -> Result<UsageCommit> {
        self.commit(events).await?;
        Ok(UsageCommit {
            written: events.len(),
            expired: 0,
        })
    }
}

pub trait UsageSink: Send + Sync {
    fn ready(&self) -> bool;
    fn metrics(&self) -> &UsageMetrics;
    /// Observe attempts even when persistence has no capacity. Must not wait for I/O.
    fn observe(&self, _event: &UsageRecord) {}
    fn try_reserve(&self) -> Result<UsagePermit, UsageEnqueueError>;
    fn try_record(&self, event: UsageRecord, permit: UsagePermit) -> Result<(), UsageEnqueueError>;
}

/// Records both attempt start and final/cancelled state without awaiting the writer.
pub struct AttemptUsage {
    pub event: UsageRecord,
    sink: Arc<dyn UsageSink>,
    permit: Option<UsagePermit>,
    started: Instant,
}
impl AttemptUsage {
    /// Accounting is best effort and cannot reject an upstream attempt.
    pub fn begin(sink: Arc<dyn UsageSink>, mut event: UsageRecord) -> Self {
        let finish_permit = sink.try_reserve().ok();
        event.status = AttemptStatus::Running;
        record_best_effort(&*sink, event.clone(), None);
        event.status = AttemptStatus::Interrupted;
        event.error_code = Some("cancelled_or_deadline".into());
        Self {
            event,
            sink,
            permit: finish_permit,
            started: Instant::now(),
        }
    }
    pub fn first_output(&mut self) {
        self.event
            .first_output_ms
            .get_or_insert(self.started.elapsed().as_millis() as u64);
    }
    pub fn observe(&mut self, metadata: &crate::providers::ResponseMetadata) {
        self.event.usage = metadata.usage.clone();
        self.event.audio = metadata.audio.clone();
        self.event.actual_model = metadata.actual_model.clone();
        self.event.upstream_response_id = metadata.response_id.clone();
    }
}
impl Drop for AttemptUsage {
    fn drop(&mut self) {
        self.event.recorded_at_ms = now_ms();
        self.event.elapsed_ms = self.started.elapsed().as_millis() as u64;
        record_best_effort(
            &*self.sink,
            std::mem::take(&mut self.event),
            self.permit.take(),
        );
    }
}

fn record_best_effort(sink: &dyn UsageSink, event: UsageRecord, permit: Option<UsagePermit>) {
    match permit.map(Ok).unwrap_or_else(|| sink.try_reserve()) {
        Ok(permit) => {
            let _ = sink.try_record(event, permit);
        }
        Err(_) => {
            sink.metrics().lost_events.fetch_add(1, Ordering::Relaxed);
            sink.observe(&event);
        }
    }
}
