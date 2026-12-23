use muxwing_config::Snapshot;
use muxwing_core::{
    domain::{AccountId, DeploymentId, RouteRequirements},
    providers::Operation,
    routing::{Candidate, RoutingPolicy, RoutingPolicyResolver, Strategy},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
};
use thiserror::Error;
use tokio::sync::Notify;

pub mod circuit;
mod shared;
use circuit::Circuit;
pub use circuit::{CircuitOutcome, CircuitPermit};

/// One request/connection chain owns its tier budget, including failed preparation.
#[derive(Clone, Default)]
pub(crate) struct AttemptBudget {
    by_priority: BTreeMap<u32, u32>,
}

impl AttemptBudget {
    pub(crate) fn exclude_exhausted(
        &self,
        snapshot: &Snapshot,
        model: &str,
        excluded: &mut BTreeSet<DeploymentId>,
    ) {
        let group = &snapshot.config.models[model];
        if group.strategy != Strategy::PriorityWeighted {
            return;
        }
        excluded.extend(group.deployments.iter().filter_map(|id| {
            let priority = snapshot.config.deployments[id].priority;
            (self.by_priority.get(&priority).copied().unwrap_or_default()
                >= group.retry.priority_max_attempts[&priority])
                .then(|| id.clone())
        }));
    }

    pub(crate) fn record(&mut self, strategy: Strategy, priority: u32) {
        if strategy == Strategy::PriorityWeighted {
            *self.by_priority.entry(priority).or_default() += 1;
        }
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum RouteError {
    #[error("model not found")]
    ModelNotFound,
    #[error("no eligible deployment for the requested capabilities or state")]
    NoEligibleDeployment,
    #[error("all eligible accounts are at their concurrency limit")]
    Overloaded,
    #[error("routing strategy is not registered")]
    PolicyUnavailable,
    #[error("all eligible upstream circuits are open or already probing")]
    CircuitOpen,
    #[error("shared account coordination is unavailable")]
    CoordinationUnavailable,
}

#[derive(Debug, Default)]
pub struct Concurrency {
    active: AtomicUsize,
    available: Arc<Notify>,
}

impl Concurrency {
    pub fn active(&self) -> usize {
        self.active.load(Ordering::Relaxed)
    }

    pub fn try_acquire(self: &Arc<Self>, limit: usize) -> Option<Permit> {
        self.active
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |current| {
                (current < limit).then(|| current + 1)
            })
            .ok()?;
        Some(Permit(Arc::clone(self)))
    }
}

/// Dropping a future releases capacity even on cancellation or early return.
#[derive(Debug)]
pub struct Permit(Arc<Concurrency>);
impl Drop for Permit {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::AcqRel);
        self.0.available.notify_waiters();
    }
}

pub struct ConfiguredRouting(pub Strategy);

impl RoutingPolicy for ConfiguredRouting {
    fn order(&self, candidates: &mut [Candidate], ticket: u64) {
        match self.0 {
            Strategy::Priority => candidates.sort_by_key(|c| c.priority),
            Strategy::LeastInflight => candidates.sort_by(|a, b| {
                ((a.active as u128) * (b.limit as u128))
                    .cmp(&((b.active as u128) * (a.limit as u128)))
                    .then(a.priority.cmp(&b.priority))
            }),
            Strategy::Weighted => order_weighted(candidates, ticket),
            Strategy::PriorityWeighted => {
                candidates.sort_by_key(|c| c.priority);
                for tier in candidates.chunk_by_mut(|a, b| a.priority == b.priority) {
                    order_weighted(tier, ticket);
                }
            }
        }
    }
}

fn order_weighted(candidates: &mut [Candidate], ticket: u64) {
    // Account weight is independent of its number of eligible deployments.
    let mut seen = BTreeSet::new();
    let accounts: Vec<_> = candidates
        .iter()
        .filter(|c| seen.insert(&c.account))
        .collect();
    let total: u64 = accounts.iter().map(|c| u64::from(c.weight)).sum();
    if total == 0 {
        return;
    }
    let mut offset = ticket % total;
    let selected = accounts
        .iter()
        .find(|c| {
            if offset < u64::from(c.weight) {
                true
            } else {
                offset -= u64::from(c.weight);
                false
            }
        })
        .map(|c| c.account.clone());
    if let Some(account) = selected {
        candidates.sort_by_key(|c| c.account != account);
    }
}

pub struct AccountPool {
    shared: Option<Arc<muxwing_state::Store>>,
    live: Option<Arc<muxwing_config::ConfigStore>>,
    states: Mutex<BTreeMap<AccountId, Arc<Concurrency>>>,
    media_states: Mutex<BTreeMap<AccountId, Arc<Concurrency>>>,
    health: Mutex<BTreeMap<(DeploymentId, Operation, String), Arc<Circuit>>>,
    sequences: Mutex<BTreeMap<String, Arc<AtomicU64>>>,
    policies: Arc<dyn RoutingPolicyResolver>,
    available: Arc<Notify>,
}

/// Inference capacity ends before storage and downstream delivery.
#[derive(Debug)]
pub struct AccountPermit {
    shared: Option<muxwing_state::capacity::Permit>,
    pool: Option<muxwing_state::capacity::Permit>,
    total: Option<Permit>,
    media: Option<Permit>,
}
impl AccountPermit {
    async fn release_shared(&mut self) {
        let (account, pool) = (self.shared.take(), self.pool.take());
        tokio::join!(
            async {
                if let Some(permit) = account {
                    permit.release().await;
                }
            },
            async {
                if let Some(permit) = pool {
                    permit.release().await;
                }
            }
        );
    }
    pub fn release(&mut self) {
        self.shared.take();
        self.pool.take();
        self.total.take();
        self.media.take();
    }
}

pub struct Selection {
    pub deployment: DeploymentId,
    pub permit: AccountPermit,
    pub health: CircuitPermit,
}

impl AccountPool {
    pub fn new(policies: Arc<dyn RoutingPolicyResolver>) -> Self {
        Self {
            shared: muxwing_state::shared(),
            live: None,
            states: Mutex::default(),
            media_states: Mutex::default(),
            health: Mutex::default(),
            sequences: Mutex::default(),
            policies,
            available: Arc::default(),
        }
    }
    pub(crate) fn with_config(mut self, config: Arc<muxwing_config::ConfigStore>) -> Self {
        self.live = Some(config);
        self
    }
    pub fn state(&self, id: &AccountId) -> Arc<Concurrency> {
        self.states
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(id.clone())
            .or_insert_with(|| {
                Arc::new(Concurrency {
                    active: AtomicUsize::default(),
                    available: self.available.clone(),
                })
            })
            .clone()
    }

    fn media_state(&self, id: &AccountId) -> Arc<Concurrency> {
        self.media_states
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(id.clone())
            .or_insert_with(|| {
                Arc::new(Concurrency {
                    active: AtomicUsize::default(),
                    available: self.available.clone(),
                })
            })
            .clone()
    }

    pub fn retire_removed(&self, snapshot: &Snapshot) {
        self.health
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .retain(|(id, operation, binding), state| {
                snapshot.circuit_bindings.get(&(id.clone(), *operation)) == Some(binding)
                    || Arc::strong_count(state) > 1
            });
        self.states
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|id, state| {
                snapshot.config.accounts.contains_key(id) || Arc::strong_count(state) > 1
            });
        self.media_states
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|id, state| {
                snapshot.config.accounts.contains_key(id) || Arc::strong_count(state) > 1
            });
        self.sequences
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|model, state| {
                snapshot.config.models.contains_key(model) || Arc::strong_count(state) > 1
            });
    }

    pub fn select(
        &self,
        snapshot: &Snapshot,
        operation: Operation,
        required: &RouteRequirements,
        excluded: &BTreeSet<DeploymentId>,
    ) -> Result<Selection, RouteError> {
        let group = snapshot
            .config
            .models
            .get(&required.model)
            .ok_or(RouteError::ModelNotFound)?;
        let mut candidates = Vec::new();
        let current = self.live.as_ref().map(|store| store.snapshot());
        for id in &group.deployments {
            if excluded.contains(id)
                || required.affinity.as_ref().is_some_and(|bound| bound != id)
                || required.route_plan.as_ref().is_some_and(|plan| {
                    plan.model != required.model || !plan.deployments.contains(id)
                })
            {
                continue;
            }
            let deployment = &snapshot.config.deployments[id];
            let account = &snapshot.config.accounts[&deployment.account];
            if current.as_ref().is_some_and(|latest| {
                !latest
                    .config
                    .accounts
                    .get(&deployment.account)
                    .is_some_and(|live| live.enabled)
            }) {
                continue;
            }
            let limit = current.as_ref().map_or(account.max_concurrency, |latest| {
                latest
                    .config
                    .accounts
                    .get(&deployment.account)
                    .map_or(0, |live| account.max_concurrency.min(live.max_concurrency))
            });
            if !account.enabled || !required.capabilities.is_subset(&deployment.capabilities) {
                continue;
            }
            candidates.push(Candidate {
                deployment: id.clone(),
                account: deployment.account.clone(),
                weight: group
                    .account_weights
                    .get(&deployment.account)
                    .copied()
                    .unwrap_or(account.weight),
                priority: deployment.priority,
                active: self.state(&deployment.account).active(),
                limit,
            });
        }
        if candidates.is_empty() {
            return Err(RouteError::NoEligibleDeployment);
        }
        candidates.retain(|candidate| {
            let available = candidate.active < candidate.limit;
            if !available {
                tracing::debug!(deployment = %candidate.deployment, account = %candidate.account,
                    active = candidate.active, limit = candidate.limit, "account capacity skipped");
            }
            available
        });
        if candidates.is_empty() {
            return Err(RouteError::Overloaded);
        }
        let circuits: BTreeMap<_, _> = {
            let mut health = self
                .health
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            candidates
                .iter()
                .filter_map(|candidate| {
                    let policy = snapshot.config.accounts[&candidate.account].circuit_breaker;
                    if !policy.enabled {
                        return None;
                    }
                    let binding = snapshot.circuit_bindings
                        [&(candidate.deployment.clone(), operation)]
                        .clone();
                    let state = health
                        .entry((candidate.deployment.clone(), operation, binding))
                        .or_insert_with(|| {
                            Arc::new(Circuit::new(
                                self.available.clone(),
                                muxwing_state::circuit::CircuitTarget {
                                    provider: snapshot.config.accounts[&candidate.account]
                                        .provider
                                        .to_string(),
                                    account: candidate.account.to_string(),
                                    deployment: candidate.deployment.to_string(),
                                    operation: operation.suffix(),
                                },
                            ))
                        })
                        .clone();
                    Some((candidate.deployment.clone(), state))
                })
                .collect()
        };
        candidates.retain(|candidate| {
            circuits.get(&candidate.deployment).is_none_or(|circuit| {
                let available =
                    circuit.available(snapshot.config.accounts[&candidate.account].circuit_breaker);
                if !available {
                    tracing::debug!(deployment = %candidate.deployment, "local circuit skipped");
                }
                available
            })
        });
        if candidates.is_empty() {
            return Err(RouteError::CircuitOpen);
        }
        let sequence = self
            .sequences
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(required.model.clone())
            .or_default()
            .clone();
        self.policies
            .resolve(group.strategy)
            .ok_or(RouteError::PolicyUnavailable)?
            .order(&mut candidates, sequence.fetch_add(1, Ordering::Relaxed));
        let mut circuit_blocked = false;
        for candidate in candidates {
            let deployment = &snapshot.config.deployments[&candidate.deployment];
            let account = &snapshot.config.accounts[&deployment.account];
            let reserved_text = current
                .as_ref()
                .and_then(|latest| latest.config.accounts.get(&deployment.account))
                .map_or(account.reserved_text_concurrency, |live| {
                    account
                        .reserved_text_concurrency
                        .max(live.reserved_text_concurrency)
                });
            let media = if operation.is_media() {
                let Some(permit) = self
                    .media_state(&deployment.account)
                    .try_acquire(candidate.limit.saturating_sub(reserved_text))
                else {
                    continue;
                };
                Some(permit)
            } else {
                None
            };
            if let Some(permit) = self.state(&deployment.account).try_acquire(candidate.limit) {
                let health = match circuits.get(&candidate.deployment) {
                    Some(circuit) => match circuit
                        .acquire(snapshot.config.accounts[&candidate.account].circuit_breaker)
                    {
                        Some(health) => health,
                        None => {
                            circuit_blocked = true;
                            continue;
                        }
                    },
                    None => CircuitPermit::default(),
                };
                return Ok(Selection {
                    deployment: candidate.deployment,
                    permit: AccountPermit {
                        shared: None,
                        pool: None,
                        total: Some(permit),
                        media,
                    },
                    health,
                });
            }
        }
        Err(if circuit_blocked {
            RouteError::CircuitOpen
        } else {
            RouteError::Overloaded
        })
    }

    /// Requests wait asynchronously for account capacity within their deadline.
    /// Register before checking capacity to avoid losing a concurrent release.
    pub async fn select_wait(
        &self,
        snapshot: &Snapshot,
        operation: Operation,
        required: &RouteRequirements,
        excluded: &BTreeSet<DeploymentId>,
    ) -> Result<Selection, RouteError> {
        loop {
            let notified = self.available.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            match self.select(snapshot, operation, required, excluded) {
                Err(RouteError::Overloaded) => notified.await,
                result => return result,
            }
        }
    }
}

#[derive(Debug, Error)]
#[error("duplicate routing policy: {0:?}")]
pub struct DuplicatePolicy(pub Strategy);

#[derive(Default)]
pub struct PolicyRegistry {
    policies: BTreeMap<Strategy, Box<dyn RoutingPolicy>>,
}
impl PolicyRegistry {
    pub fn register(
        &mut self,
        strategy: Strategy,
        policy: impl RoutingPolicy + 'static,
    ) -> Result<(), DuplicatePolicy> {
        match self.policies.entry(strategy) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(Box::new(policy));
                Ok(())
            }
            std::collections::btree_map::Entry::Occupied(_) => Err(DuplicatePolicy(strategy)),
        }
    }
}
impl RoutingPolicyResolver for PolicyRegistry {
    fn resolve(&self, strategy: Strategy) -> Option<&dyn RoutingPolicy> {
        self.policies.get(&strategy).map(Box::as_ref)
    }
}

pub fn register_builtin_policies(registry: &mut PolicyRegistry) -> Result<(), DuplicatePolicy> {
    for strategy in [
        Strategy::Priority,
        Strategy::Weighted,
        Strategy::PriorityWeighted,
        Strategy::LeastInflight,
    ] {
        registry.register(strategy, ConfiguredRouting(strategy))?;
    }
    Ok(())
}
