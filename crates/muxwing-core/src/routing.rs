use crate::domain::{AccountId, DeploymentId};
use serde::{Deserialize, Serialize};

pub mod circuit;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    #[default]
    Priority,
    Weighted,
    /// Lowest available priority first, then account weights within that tier.
    PriorityWeighted,
    LeastInflight,
}

#[derive(Debug)]
pub struct Candidate {
    pub deployment: DeploymentId,
    pub account: AccountId,
    pub weight: u32,
    pub priority: u32,
    pub active: usize,
    pub limit: usize,
}

pub trait RoutingPolicy: Send + Sync {
    /// Order candidates; admission still happens atomically after this decision.
    fn order(&self, candidates: &mut [Candidate], ticket: u64);
}

pub trait RoutingPolicyResolver: Send + Sync {
    fn resolve(&self, strategy: Strategy) -> Option<&dyn RoutingPolicy>;
}
