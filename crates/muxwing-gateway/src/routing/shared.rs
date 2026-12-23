use super::*;
use std::time::Duration;
use tokio::time::Instant;

impl AccountPool {
    /// Embedders/tests inject a store without changing process-wide startup state.
    pub fn with_shared(mut self, store: Arc<muxwing_state::Store>) -> Self {
        self.shared = Some(store);
        self
    }
    pub async fn select_shared(
        &self,
        snapshot: &Snapshot,
        operation: Operation,
        required: &RouteRequirements,
        excluded: &BTreeSet<DeploymentId>,
        lease_until: Instant,
    ) -> Result<Selection, RouteError> {
        let mut skipped = excluded.clone();
        let mut capacity_blocked = false;
        #[cfg(feature = "redis")]
        let mut circuit_blocked = false;
        let mut coordination_failed = false;
        loop {
            let mut selection = match self.select(snapshot, operation, required, &skipped) {
                Err(
                    RouteError::NoEligibleDeployment
                    | RouteError::Overloaded
                    | RouteError::CircuitOpen,
                ) if coordination_failed => return Err(RouteError::CoordinationUnavailable),
                #[cfg(feature = "redis")]
                Err(RouteError::NoEligibleDeployment) if circuit_blocked && !capacity_blocked => {
                    return Err(RouteError::CircuitOpen);
                }
                Err(RouteError::NoEligibleDeployment) if capacity_blocked => {
                    return Err(RouteError::Overloaded);
                }
                result => result?,
            };
            let deployment = &snapshot.config.deployments[&selection.deployment];
            let account = &snapshot.config.accounts[&deployment.account];
            let current = self.live.as_ref().map(|store| store.snapshot());
            #[cfg(feature = "redis")]
            if account.circuit_breaker.enabled
                && let Some(store) = &self.shared
                && store.is_remote()
            {
                let binding =
                    &snapshot.circuit_bindings[&(selection.deployment.clone(), operation)];
                let ttl =
                    lease_until.saturating_duration_since(Instant::now()) + Duration::from_secs(1);
                match store
                    .circuit(binding.as_bytes(), account.circuit_breaker, ttl)
                    .await
                {
                    Ok(Some(permit)) => selection.health.share(permit),
                    Ok(None) => {
                        tracing::debug!(deployment = %selection.deployment, "shared circuit skipped");
                        circuit_blocked = true;
                        skipped.insert(selection.deployment.clone());
                        continue;
                    }
                    // Local health remains active; shared health is an optimization.
                    Err(_) => {}
                }
            }
            let current_limit = current
                .as_ref()
                .and_then(|latest| latest.config.accounts.get(&deployment.account))
                .and_then(|account| account.global_max_concurrency);
            let global_limit = match (account.global_max_concurrency, current_limit) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            if let Some(limit) = global_limit {
                let ttl =
                    lease_until.saturating_duration_since(Instant::now()) + Duration::from_secs(1);
                let result = match &self.shared {
                    Some(store) => {
                        store
                            .capacity(deployment.account.0.as_bytes(), limit, ttl)
                            .await
                    }
                    None => Err(muxwing_state::Unavailable),
                };
                match result {
                    Ok(Some(permit)) => selection.permit.shared = Some(permit),
                    blocked => {
                        capacity_blocked |= blocked.is_ok();
                        coordination_failed |= blocked.is_err();
                        skipped.extend(
                            snapshot
                                .config
                                .deployments
                                .iter()
                                .filter(|(_, d)| d.account == deployment.account)
                                .map(|(id, _)| id.clone()),
                        );
                        skipped.insert(selection.deployment.clone());
                        continue;
                    }
                }
            }
            let pool = deployment.capacity_pool.as_ref().or_else(|| {
                current
                    .as_ref()
                    .and_then(|latest| latest.config.deployments.get(&selection.deployment))
                    .and_then(|latest| latest.capacity_pool.as_ref())
            });
            if let Some(pool) = pool {
                let configured = snapshot
                    .config
                    .capacity_pools
                    .get(pool)
                    .or_else(|| {
                        current
                            .as_ref()
                            .and_then(|latest| latest.config.capacity_pools.get(pool))
                    })
                    .expect("compiled deployment references a capacity pool")
                    .max_concurrency;
                let limit = current
                    .as_ref()
                    .and_then(|latest| latest.config.capacity_pools.get(pool))
                    .map_or(configured, |latest| configured.min(latest.max_concurrency));
                let ttl =
                    lease_until.saturating_duration_since(Instant::now()) + Duration::from_secs(1);
                let result = match &self.shared {
                    Some(store) => store.capacity_pool(pool.as_bytes(), limit, ttl).await,
                    None => Err(muxwing_state::Unavailable),
                };
                match result {
                    Ok(Some(permit)) => selection.permit.pool = Some(permit),
                    blocked => {
                        capacity_blocked |= blocked.is_ok();
                        coordination_failed |= blocked.is_err();
                        tracing::debug!(model = %required.model, revision = %snapshot.config.revision,
                            pool, coordination_failed = blocked.is_err(), "shared capacity pool skipped");
                        skipped.extend(
                            snapshot.config.models[&required.model]
                                .deployments
                                .iter()
                                .filter(|id| {
                                    snapshot.config.deployments[*id]
                                        .capacity_pool
                                        .as_ref()
                                        .or_else(|| {
                                            current
                                                .as_ref()
                                                .and_then(|latest| {
                                                    latest.config.deployments.get(*id)
                                                })
                                                .and_then(|deployment| {
                                                    deployment.capacity_pool.as_ref()
                                                })
                                        })
                                        == Some(pool)
                                })
                                .cloned(),
                        );
                        skipped.insert(selection.deployment.clone());
                        // Release an earlier account lease before trying another
                        // deployment on that account, otherwise capacity spillover
                        // can reject a healthy target using our own stale lease.
                        selection.permit.release_shared().await;
                        continue;
                    }
                }
            }
            return Ok(selection);
        }
    }
    pub async fn select_wait_until(
        &self,
        snapshot: &Snapshot,
        operation: Operation,
        required: &RouteRequirements,
        excluded: &BTreeSet<DeploymentId>,
        deadline: Instant,
    ) -> Result<Selection, RouteError> {
        let policy = snapshot
            .config
            .models
            .get(&required.model)
            .ok_or(RouteError::ModelNotFound)?
            .capacity;
        let wait_deadline = policy.max_wait_ms.map_or(deadline, |ms| {
            deadline.min(Instant::now() + Duration::from_millis(ms))
        });
        loop {
            if Instant::now() >= wait_deadline {
                return Err(RouteError::Overloaded);
            }
            let notified = self.available.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let result = tokio::time::timeout_at(
                wait_deadline,
                self.select_shared(snapshot, operation, required, excluded, deadline),
            )
            .await
            .map_err(|_| RouteError::Overloaded)?;
            match result {
                Err(RouteError::Overloaded) if policy.on_full == muxwing_config::OnFull::Wait => {
                    tokio::select! {
                        _ = notified => {},
                        _ = tokio::time::sleep(Duration::from_millis(25).min(wait_deadline.saturating_duration_since(Instant::now()))) => {},
                    }
                }
                result => return result,
            }
        }
    }
}
