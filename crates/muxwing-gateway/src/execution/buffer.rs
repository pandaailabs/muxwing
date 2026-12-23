use bytes::Bytes;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

/// One shared budget covers completed and in-flight batch response bodies.
pub(super) struct ResponseBudget {
    limit: usize,
    used: AtomicUsize,
}
impl ResponseBudget {
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: AtomicUsize::new(0),
        })
    }
    pub fn reserve(self: &Arc<Self>) -> Reservation {
        Reservation {
            budget: self.clone(),
            bytes: 0,
        }
    }
}

pub(super) struct Reservation {
    budget: Arc<ResponseBudget>,
    bytes: usize,
}
impl Reservation {
    pub fn resize(&mut self, bytes: usize) -> Result<(), ()> {
        if bytes > self.bytes {
            let extra = bytes - self.bytes;
            self.budget
                .used
                .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |used| {
                    (extra <= self.budget.limit.saturating_sub(used)).then(|| used + extra)
                })
                .map_err(|_| ())?;
        } else {
            self.budget
                .used
                .fetch_sub(self.bytes - bytes, Ordering::AcqRel);
        }
        self.bytes = bytes;
        Ok(())
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.budget.used.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

pub(super) struct BufferedResponse {
    pub body: Bytes,
    pub reservation: Reservation,
    pub memory: crate::buffering::Reservation,
}

#[cfg(test)]
mod tests {
    use super::ResponseBudget;

    #[test]
    fn siblings_share_capacity_and_cancellation_releases_reserved_bytes() {
        let budget = ResponseBudget::new(10);
        let mut first = budget.reserve();
        let mut second = budget.reserve();
        first.resize(7).unwrap();
        assert!(second.resize(4).is_err());
        first.resize(6).unwrap();
        second.resize(4).unwrap();
        assert!(first.resize(7).is_err());
        drop(first);
        second.resize(10).unwrap();
        drop(second);
        budget.reserve().resize(10).unwrap();
    }
}
