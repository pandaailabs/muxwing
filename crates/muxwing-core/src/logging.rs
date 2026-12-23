//! Runtime logging observations; independent of the subscriber implementation.
use std::sync::atomic::AtomicU64;

pub struct LoggingMetrics {
    dropped: Box<dyn Fn() -> u64 + Send + Sync>,
    pub oversized: AtomicU64,
    pub queue_capacity: AtomicU64,
}
impl Default for LoggingMetrics {
    fn default() -> Self {
        Self::new(0, || 0)
    }
}
impl LoggingMetrics {
    pub fn new(capacity: usize, dropped: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
        Self {
            dropped: Box::new(dropped),
            oversized: AtomicU64::new(0),
            queue_capacity: AtomicU64::new(capacity as u64),
        }
    }
    pub fn dropped(&self) -> u64 {
        (self.dropped)()
    }
}
