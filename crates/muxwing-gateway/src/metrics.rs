//! In-memory observations; scraping never queries the accounting database.
use muxwing_config::ConfigStore;
use muxwing_core::{
    control::ControlStatus,
    domain::AccountId,
    providers::Operation,
    usage::{
        AttemptStatus, UsageEnqueueError, UsageMetrics, UsagePermit, UsageRecord, UsageSink, now_ms,
    },
};
use prometheus_client::{
    encoding::{EncodeLabelSet, text::encode},
    metrics::{counter::Counter, family::Family, gauge::Gauge, histogram::Histogram, info::Info},
    registry::Registry,
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

// Labels are constructed only here: no client identity, model, URL or request ID.
type Labels = Vec<(&'static str, String)>;
type Histograms<L> = Family<L, Histogram>;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct HttpLabels {
    method: String,
    route: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct AttemptLabels {
    provider: String,
    account: String,
    operation: &'static str,
}
impl AttemptLabels {
    fn terminal(&self, status: &str) -> Labels {
        vec![
            ("provider", self.provider.clone()),
            ("account", self.account.clone()),
            ("operation", self.operation.into()),
            ("status", status.into()),
        ]
    }
}
fn histogram() -> Histogram {
    Histogram::new([
        0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1., 2.5, 5., 10., 30., 60., 120., 300.,
    ])
}

#[derive(Default)]
struct Attempts {
    // IDs deduplicate start/terminal events while active, never become labels,
    // and are removed on completion. Request/attempt admission bounds the active set.
    active: HashMap<String, AttemptLabels>,
    groups: HashMap<AttemptLabels, usize>,
}

pub struct Metrics {
    config: Arc<ConfigStore>,
    logging: Arc<muxwing_core::logging::LoggingMetrics>,
    control: Arc<ControlStatus>,
    usage: Arc<dyn UsageSink>,
    http_requests: Family<Labels, Counter>,
    http_duration: Histograms<HttpLabels>,
    http_inflight: Family<HttpLabels, Gauge>,
    attempt_results: Family<Labels, Counter>,
    attempt_duration: Histograms<AttemptLabels>,
    attempt_first_output: Histograms<AttemptLabels>,
    attempt_inflight: Family<AttemptLabels, Gauge>,
    retries: Family<AttemptLabels, Counter>,
    attempts: Mutex<Attempts>,
}

impl Metrics {
    pub fn new(
        config: Arc<ConfigStore>,
        control: Arc<ControlStatus>,
        usage: Arc<dyn UsageSink>,
    ) -> Arc<Self> {
        Self::with_logging(config, control, usage, Arc::default())
    }

    pub fn with_logging(
        config: Arc<ConfigStore>,
        control: Arc<ControlStatus>,
        usage: Arc<dyn UsageSink>,
        logging: Arc<muxwing_core::logging::LoggingMetrics>,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            logging,
            control,
            usage,
            http_requests: Family::default(),
            http_duration: Family::new_with_constructor(histogram),
            http_inflight: Family::default(),
            attempt_results: Family::default(),
            attempt_duration: Family::new_with_constructor(histogram),
            attempt_first_output: Family::new_with_constructor(histogram),
            attempt_inflight: Family::default(),
            retries: Family::default(),
            attempts: Mutex::default(),
        })
    }

    pub(crate) fn begin_http(self: &Arc<Self>, method: &str, route: &str) -> HttpObservation {
        let method = match method {
            "GET" | "HEAD" | "POST" | "PUT" | "DELETE" | "CONNECT" | "OPTIONS" | "TRACE"
            | "PATCH" => method,
            _ => "other",
        };
        let labels = HttpLabels {
            method: method.into(),
            route: route.into(),
        };
        self.http_inflight.get_or_create(&labels).inc();
        HttpObservation {
            metrics: self.clone(),
            labels: Some(labels),
            started: Instant::now(),
        }
    }

    fn finish_http(&self, labels: HttpLabels, started: Instant, status: Option<u16>, failed: bool) {
        self.http_inflight.get_or_create(&labels).dec();
        self.http_duration
            .get_or_create(&labels)
            .observe(started.elapsed().as_secs_f64());
        let mut result = vec![("method", labels.method), ("route", labels.route)];
        result.push((
            "status",
            status.map_or_else(|| "unknown".into(), |s| s.to_string()),
        ));
        result.push((
            "outcome",
            if failed { "failed" } else { "succeeded" }.into(),
        ));
        self.http_requests.get_or_create(&result).inc();
    }

    fn start_attempt(&self, id: String, labels: AttemptLabels, retry: bool) {
        let mut attempts = self.attempts.lock().unwrap_or_else(|e| e.into_inner());
        if attempts.active.contains_key(&id) {
            return;
        }
        attempts.active.insert(id, labels.clone());
        *attempts.groups.entry(labels.clone()).or_default() += 1;
        self.attempt_inflight.get_or_create(&labels).inc();
        if retry {
            self.retries.get_or_create(&labels).inc();
        }
    }

    fn finish_attempt(&self, event: &UsageRecord) {
        let mut attempts = self.attempts.lock().unwrap_or_else(|e| e.into_inner());
        let Some(labels) = attempts.active.remove(&event.attempt_id) else {
            return;
        };
        *attempts
            .groups
            .get_mut(&labels)
            .expect("active attempt group") -= 1;
        self.attempt_inflight.get_or_create(&labels).dec();
        // Terminal AttemptUsage records contain measured elapsed time. A missing
        // first output is deliberately absent from its histogram, never zero.
        self.attempt_duration
            .get_or_create(&labels)
            .observe(event.elapsed_ms as f64 / 1000.);
        if let Some(ms) = event.first_output_ms {
            self.attempt_first_output
                .get_or_create(&labels)
                .observe(ms as f64 / 1000.);
        }
        let result = labels.terminal(event.status.as_str());
        self.attempt_results.get_or_create(&result).inc();
    }

    fn prune(&self, attempts: &mut Attempts) {
        let snapshot = self.config.snapshot();
        attempts.groups.retain(|labels, active| {
            let present = snapshot
                .config
                .accounts
                .get(&AccountId(labels.account.clone()))
                .is_some_and(|account| account.provider.0 == labels.provider);
            if present || *active != 0 {
                return true;
            }
            self.attempt_duration.remove(labels);
            self.attempt_first_output.remove(labels);
            self.attempt_inflight.remove(labels);
            self.retries.remove(labels);
            for status in ["succeeded", "partial_success", "failed", "interrupted"] {
                self.attempt_results.remove(&labels.terminal(status));
            }
            false
        });
    }

    pub fn render(&self) -> Result<String, std::fmt::Error> {
        // Only scrapes scan accounts. Removed accounts retain their series until
        // their last pinned, in-flight attempt has finished; no GC worker needed.
        self.prune(&mut self.attempts.lock().unwrap_or_else(|e| e.into_inner()));
        let mut registry = Registry::with_prefix("muxwing");
        registry.register(
            "http_requests",
            "Completed HTTP requests",
            self.http_requests.clone(),
        );
        registry.register(
            "http_duration_seconds",
            "HTTP request duration through completion",
            self.http_duration.clone(),
        );
        registry.register(
            "http_inflight",
            "HTTP requests in progress",
            self.http_inflight.clone(),
        );
        registry.register(
            "attempts",
            "Completed upstream attempts",
            self.attempt_results.clone(),
        );
        registry.register(
            "attempt_duration_seconds",
            "Upstream attempt duration",
            self.attempt_duration.clone(),
        );
        registry.register(
            "attempt_first_output_seconds",
            "Time to first upstream output when observed",
            self.attempt_first_output.clone(),
        );
        registry.register(
            "attempt_inflight",
            "Upstream attempts in progress",
            self.attempt_inflight.clone(),
        );
        registry.register(
            "retries",
            "Additional upstream attempts after a failed attempt",
            self.retries.clone(),
        );
        for (name, help, value) in [
            (
                "log_dropped",
                "Log records dropped because the asynchronous queue is full or closed",
                self.logging.dropped(),
            ),
            (
                "log_oversized",
                "Log records dropped because they exceed logging.max_line_bytes",
                self.logging.oversized.load(Ordering::Relaxed),
            ),
        ] {
            let counter = Counter::<u64>::default();
            counter.inc_by(value);
            registry.register(name, help, counter);
        }
        gauge(
            &mut registry,
            "log_queue_capacity",
            "Active asynchronous log queue capacity",
            self.logging.queue_capacity.load(Ordering::Relaxed) as f64,
        );
        let usage = self.usage.metrics();
        gauge(
            &mut registry,
            "usage_reserved_events",
            "Reserved accounting events",
            usage.reserved.load(Ordering::Acquire) as f64,
        );
        gauge(
            &mut registry,
            "usage_reserved_bytes",
            "Reserved accounting bytes",
            usage.reserved_bytes.load(Ordering::Acquire) as f64,
        );
        gauge(
            &mut registry,
            "usage_pending_events",
            "Pending accounting events",
            usage.queued.load(Ordering::Acquire) as f64,
        );
        counter(
            &mut registry,
            "usage_lost_events",
            "Lost accounting events",
            usage.lost_events.load(Ordering::Relaxed),
        );
        counter(
            &mut registry,
            "usage_mysql_errors",
            "Accounting MySQL errors",
            usage.mysql_errors.load(Ordering::Relaxed),
        );
        counter(
            &mut registry,
            "usage_mysql_written_events",
            "Accounting events committed to MySQL",
            usage.mysql_written_events.load(Ordering::Relaxed),
        );
        age(
            &mut registry,
            "usage_oldest_pending_age_seconds",
            "Age of oldest pending event when known",
            usage.oldest_pending_ms.load(Ordering::Acquire),
        );
        age(
            &mut registry,
            "usage_last_mysql_write_age_seconds",
            "Age of last MySQL write when known",
            usage.last_mysql_write_ms.load(Ordering::Acquire),
        );
        gauge(
            &mut registry,
            "usage_worker_unavailable",
            "Accounting worker unavailable",
            u8::from(usage.worker_unavailable.load(Ordering::Acquire)) as f64,
        );
        gauge(
            &mut registry,
            "usage_draining",
            "Accounting is draining",
            u8::from(usage.draining.load(Ordering::Acquire)) as f64,
        );
        gauge(
            &mut registry,
            "usage_writer_done",
            "Accounting writer has stopped",
            u8::from(usage.writer_done.load(Ordering::Acquire)) as f64,
        );
        let control = &self.control;
        for (name, help, value) in [
            (
                "control_configured",
                "File watcher configured",
                control.configured.load(Ordering::Acquire),
            ),
            (
                "control_registered",
                "Service registration acknowledged",
                control.registered.load(Ordering::Acquire),
            ),
            (
                "control_withdrawing",
                "Discovery withdrawal in progress",
                control.withdrawing.load(Ordering::Acquire),
            ),
            (
                "control_draining",
                "Gateway is draining",
                control.draining.load(Ordering::Acquire),
            ),
            (
                "control_started_from_cache",
                "Started from cached configuration",
                control.started_from_cache.load(Ordering::Acquire),
            ),
        ] {
            gauge(&mut registry, name, help, u8::from(value) as f64);
        }
        for (name, help, value) in [
            (
                "control_applied_updates",
                "Applied configuration updates",
                control.applied_updates.load(Ordering::Relaxed),
            ),
            (
                "control_rejected_updates",
                "Rejected configuration updates",
                control.rejected_updates.load(Ordering::Relaxed),
            ),
            (
                "control_errors",
                "Configuration read errors",
                control.errors.load(Ordering::Relaxed),
            ),
            (
                "control_cache_errors",
                "Configuration cache errors",
                control.cache_errors.load(Ordering::Relaxed),
            ),
        ] {
            counter(&mut registry, name, help, value);
        }
        gauge(
            &mut registry,
            "control_naming_subscriptions",
            "Active naming subscriptions",
            control.naming_subscriptions.load(Ordering::Acquire) as f64,
        );
        gauge(
            &mut registry,
            "control_active_requests",
            "Admitted requests in progress",
            control.active_requests() as f64,
        );
        age(
            &mut registry,
            "control_last_success_age_seconds",
            "Age of last control success when known",
            control.last_success_ms.load(Ordering::Acquire),
        );
        registry.register(
            "config",
            "Current configuration revision",
            Info::new(vec![(
                "revision",
                self.config.snapshot().config.revision.clone(),
            )]),
        );
        let mut output = String::new();
        encode(&mut output, &registry)?;
        Ok(output)
    }
}

fn gauge(registry: &mut Registry, name: &str, help: &str, value: f64) {
    let metric = Gauge::<f64, AtomicU64>::default();
    metric.set(value);
    registry.register(name, help, metric);
}
fn counter(registry: &mut Registry, name: &str, help: &str, value: u64) {
    let metric = Counter::<u64>::default();
    metric.inc_by(value);
    registry.register(name, help, metric);
}
fn age(registry: &mut Registry, name: &str, help: &str, timestamp: u64) {
    if timestamp != 0 {
        gauge(
            registry,
            name,
            help,
            now_ms().saturating_sub(timestamp) as f64 / 1000.,
        );
    }
}

pub struct HttpObservation {
    metrics: Arc<Metrics>,
    labels: Option<HttpLabels>,
    started: Instant,
}
impl HttpObservation {
    pub(crate) fn finish(mut self, status: Option<u16>, failed: bool) {
        if let Some(labels) = self.labels.take() {
            self.metrics
                .finish_http(labels, self.started, status, failed);
        }
    }
}
impl Drop for HttpObservation {
    fn drop(&mut self) {
        // Cancellation before Pingora logging still releases the in-flight gauge.
        if let Some(labels) = self.labels.take() {
            self.metrics.finish_http(labels, self.started, None, true);
        }
    }
}

/// Transparent accounting decorator. Failed terminal enqueue still records the
/// real attempt outcome, without changing the original enqueue result.
pub struct ObservedUsageSink {
    inner: Arc<dyn UsageSink>,
    metrics: Arc<Metrics>,
}
impl ObservedUsageSink {
    pub fn new(inner: Arc<dyn UsageSink>, metrics: Arc<Metrics>) -> Self {
        Self { inner, metrics }
    }
}
impl UsageSink for ObservedUsageSink {
    fn ready(&self) -> bool {
        self.inner.ready()
    }
    fn metrics(&self) -> &UsageMetrics {
        self.inner.metrics()
    }
    fn try_reserve(&self) -> Result<UsagePermit, UsageEnqueueError> {
        self.inner.try_reserve()
    }
    fn try_record(&self, event: UsageRecord, permit: UsagePermit) -> Result<(), UsageEnqueueError> {
        self.observe(&event);
        self.inner.try_record(event, permit)
    }
    fn observe(&self, event: &UsageRecord) {
        if event.status == AttemptStatus::Running {
            let operation = Operation::ALL
                .into_iter()
                .map(Operation::suffix)
                .find(|&suffix| suffix == event.endpoint)
                .unwrap_or("unknown");
            let labels = AttemptLabels {
                provider: event.provider.clone(),
                account: event.account.clone(),
                operation,
            };
            let id = event.attempt_id.clone();
            let retry = event.retry_reason.is_some();
            self.metrics.start_attempt(id, labels, retry);
        } else {
            self.metrics.finish_attempt(event);
        }
    }
}
