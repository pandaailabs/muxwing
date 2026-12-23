//! Request-time discovery reads only subscribed memory snapshots.
use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServiceRef {
    pub service: String,
    #[serde(default = "default_group")]
    pub group: String,
    #[serde(default)]
    pub clusters: Vec<String>,
}
pub fn default_group() -> String {
    "DEFAULT_GROUP".into()
}

#[derive(Clone, Debug)]
pub struct Endpoint {
    pub address: SocketAddr,
    pub weight: f64,
}

#[derive(Default)]
pub struct DiscoverySlot {
    endpoints: ArcSwap<Vec<Endpoint>>,
    sequence: AtomicU64,
}
impl DiscoverySlot {
    pub fn replace(&self, endpoints: Vec<Endpoint>) {
        let endpoints = endpoints
            .into_iter()
            .filter(|e| {
                e.weight.is_finite()
                    && e.weight > 0.0
                    && e.weight <= 10_000.0
                    && e.address.port() != 0
                    && !e.address.ip().is_unspecified()
                    && !e.address.ip().is_multicast()
            })
            .collect();
        self.endpoints.store(Arc::new(endpoints));
    }
    pub fn len(&self) -> usize {
        self.endpoints.load().len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn select(&self) -> Option<SocketAddr> {
        let endpoints = self.endpoints.load();
        if endpoints.is_empty() {
            return None;
        }
        // Mix the sequence to spread fractional weights without long routing bursts.
        let mut sequence = self
            .sequence
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(0x9e3779b97f4a7c15);
        sequence = (sequence ^ (sequence >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        sequence = (sequence ^ (sequence >> 27)).wrapping_mul(0x94d049bb133111eb);
        sequence ^= sequence >> 31;
        let total: f64 = endpoints.iter().map(|e| e.weight).sum();
        let mut ticket = ((sequence >> 11) as f64 / ((1_u64 << 53) as f64)) * total;
        for endpoint in endpoints.iter() {
            if ticket < endpoint.weight {
                return Some(endpoint.address);
            }
            ticket -= endpoint.weight;
        }
        endpoints.last().map(|e| e.address)
    }
}
