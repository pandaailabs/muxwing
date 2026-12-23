//! Shared accounting for retained HTTP buffers, independent of request counts.
use crate::execution::ExecutionError;
use muxwing_config::ConfigStore;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

#[derive(Default)]
struct Usage {
    total: usize,
    media: usize,
}

pub struct BufferBudget {
    config: Arc<ConfigStore>,
    usage: Mutex<Usage>,
}

impl BufferBudget {
    pub fn new(config: Arc<ConfigStore>) -> Arc<Self> {
        Arc::new(Self {
            config,
            usage: Mutex::default(),
        })
    }

    pub fn reserve(self: &Arc<Self>, media: bool) -> Reservation {
        Reservation(Arc::new(Allocation {
            budget: self.clone(),
            media,
            bytes: AtomicUsize::new(0),
        }))
    }
}

struct Allocation {
    budget: Arc<BufferBudget>,
    media: bool,
    bytes: AtomicUsize,
}

/// Clones retain the same allocation when a blocking decode outlives its caller.
#[derive(Clone)]
pub struct Reservation(Arc<Allocation>);

impl Reservation {
    pub fn resize(&self, bytes: usize) -> Result<(), ExecutionError> {
        let snapshot = self.0.budget.config.snapshot();
        let limits = &snapshot.config.limits;
        let mut usage = self
            .0
            .budget
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let previous = self.0.bytes.load(Ordering::Relaxed);
        if bytes > previous {
            let extra = bytes - previous;
            if extra > limits.max_buffered_bytes.saturating_sub(usage.total)
                || self.0.media
                    && extra > limits.max_media_buffered_bytes.saturating_sub(usage.media)
            {
                return Err(ExecutionError::new(
                    503,
                    "buffer_capacity",
                    "Gateway buffer capacity is exhausted",
                ));
            }
        }
        usage.total = usage.total - previous + bytes;
        if self.0.media {
            usage.media = usage.media - previous + bytes;
        }
        self.0.bytes.store(bytes, Ordering::Relaxed);
        Ok(())
    }

    /// Allow overlapping wire, parsed/decoded and serialized representations.
    /// This bounds retained payloads, not the process's entire allocator footprint.
    pub fn payload(&self, bytes: usize) -> Result<(), ExecutionError> {
        self.resize(bytes.saturating_mul(3))
    }
}

impl muxwing_core::providers::ResponseBuffer for Reservation {
    fn retain(&self, bytes: usize) -> Result<(), muxwing_core::providers::AdapterError> {
        self.payload(bytes)
            .map_err(|_| muxwing_core::providers::AdapterError::BufferCapacity)
    }
}

impl Drop for Allocation {
    fn drop(&mut self) {
        let mut usage = self.budget.usage.lock().unwrap_or_else(|e| e.into_inner());
        let bytes = self.bytes.load(Ordering::Relaxed);
        usage.total -= bytes;
        if self.media {
            usage.media -= bytes;
        }
    }
}
