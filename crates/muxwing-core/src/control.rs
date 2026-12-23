use crate::{runtime::RuntimeRegistry, usage::now_ms};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

// Admission and closure share one atomic word so shutdown cannot miss a request
// between its readiness check and its increment (including slow request uploads).
const ADMISSION_CLOSED: usize = 1 << (usize::BITS - 1);

#[derive(Default)]
pub struct ControlStatus {
    pub configured: AtomicBool,
    /// Discovery is being withdrawn while cached clients can still use the listener.
    pub withdrawing: AtomicBool,
    pub draining: AtomicBool,
    pub registered: AtomicBool,
    pub last_success_ms: AtomicU64,
    pub applied_updates: AtomicU64,
    pub rejected_updates: AtomicU64,
    pub errors: AtomicU64,
    pub cache_errors: AtomicU64,
    pub naming_subscriptions: AtomicU64,
    pub started_from_cache: AtomicBool,
    active: AtomicUsize,
    pub runtimes: RuntimeRegistry,
}

pub struct RequestGuard(Arc<ControlStatus>);
impl Drop for RequestGuard {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::AcqRel);
    }
}

impl ControlStatus {
    pub fn admit(self: &Arc<Self>) -> Option<RequestGuard> {
        if !self.accepting_requests() {
            return None;
        }
        self.active
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |value| {
                if value < ADMISSION_CLOSED - 1 {
                    Some(value + 1)
                } else {
                    None
                }
            })
            .ok()?;
        Some(RequestGuard(self.clone()))
    }
    pub fn begin_draining(&self) {
        self.active.fetch_or(ADMISSION_CLOSED, Ordering::AcqRel);
        self.draining.store(true, Ordering::Release);
    }
    pub fn active_requests(&self) -> usize {
        self.active.load(Ordering::Acquire) & !ADMISSION_CLOSED
    }
    pub fn ready(&self) -> bool {
        !self.withdrawing.load(Ordering::Acquire) && self.accepting_requests()
    }
    pub fn accepting_requests(&self) -> bool {
        !self.draining.load(Ordering::Acquire)
    }
    pub fn snapshot(&self) -> serde_json::Value {
        serde_json::json!({
            "watcher_configured": self.configured.load(Ordering::Acquire),
            "withdrawing": self.withdrawing.load(Ordering::Acquire),
            "draining": self.draining.load(Ordering::Acquire),
            "active_requests": self.active_requests(),
            "registration_acknowledged": self.registered.load(Ordering::Acquire),
            "last_success_age_ms": match self.last_success_ms.load(Ordering::Acquire) {0=>None,t=>Some(now_ms().saturating_sub(t))},
            "applied_updates": self.applied_updates.load(Ordering::Relaxed),
            "rejected_updates": self.rejected_updates.load(Ordering::Relaxed),
            "configuration_errors": self.errors.load(Ordering::Relaxed),
            "cache_errors": self.cache_errors.load(Ordering::Relaxed),
            "naming_subscriptions": self.naming_subscriptions.load(Ordering::Relaxed),
            "started_from_cache": self.started_from_cache.load(Ordering::Relaxed),
            "runtime": self.runtimes.snapshot(),
        })
    }
}
