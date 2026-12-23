//! Process-local health for one deployment, operation and immutable target identity.
use muxwing_core::routing::circuit::{CircuitBreakerPolicy, MAX_OPEN_TIMEOUT_MS};
use muxwing_state::circuit::CircuitTarget;
use std::sync::{Arc, Mutex};
use tokio::{
    sync::Notify,
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug)]
pub enum CircuitOutcome {
    Success,
    Failure {
        retry_after: Option<Duration>,
    },
    /// Confirmed vendor response: eligible for cross-instance coordination.
    UpstreamRejected {
        retry_after: Option<Duration>,
    },
    /// Caller cancellation, invalid input and local resource failures are neutral.
    Ignored,
}

#[derive(Debug)]
enum Phase {
    Closed {
        failures: u32,
    },
    Open {
        until: Instant,
    },
    HalfOpen {
        active: u32,
        succeeded: u32,
        required: u32,
    },
}

#[derive(Debug)]
struct State {
    epoch: u64,
    phase: Phase,
}

#[derive(Debug)]
pub(super) struct Circuit {
    state: Mutex<State>,
    target: Arc<CircuitTarget>,
    available: Arc<Notify>,
}

impl Circuit {
    pub(super) fn new(available: Arc<Notify>, target: CircuitTarget) -> Self {
        Self {
            target: Arc::new(target),
            state: Mutex::new(State {
                epoch: 0,
                phase: Phase::Closed { failures: 0 },
            }),
            available,
        }
    }

    pub(super) fn available(&self, policy: CircuitBreakerPolicy) -> bool {
        if !policy.enabled {
            return true;
        }
        let state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        match state.phase {
            Phase::Closed { .. } => true,
            Phase::Open { until } => Instant::now() >= until,
            Phase::HalfOpen {
                active,
                succeeded,
                required,
            } => active + succeeded < required,
        }
    }

    pub(super) fn acquire(self: &Arc<Self>, policy: CircuitBreakerPolicy) -> Option<CircuitPermit> {
        if !policy.enabled {
            return Some(CircuitPermit::default());
        }
        let mut state = self.state.lock().unwrap_or_else(|error| error.into_inner());
        let was_open = matches!(state.phase, Phase::Open { .. });
        if let Phase::Open { until } = state.phase {
            if Instant::now() < until {
                return None;
            }
            state.epoch = state.epoch.wrapping_add(1);
            state.phase = Phase::HalfOpen {
                active: 0,
                succeeded: 0,
                required: policy.half_open_max_probes,
            };
        }
        match &mut state.phase {
            Phase::Closed { .. } => (),
            Phase::HalfOpen {
                active,
                succeeded,
                required,
            } if *active + *succeeded < *required => *active += 1,
            _ => return None,
        }
        let permit = CircuitPermit {
            #[cfg(feature = "redis")]
            shared: None,
            lease: Some(Lease {
                circuit: self.clone(),
                epoch: state.epoch,
                policy,
                probe: matches!(state.phase, Phase::HalfOpen { .. }),
            }),
        };
        drop(state);
        if was_open {
            self.target.log_transition("half_open", None);
        }
        Some(permit)
    }
}

struct Lease {
    circuit: Arc<Circuit>,
    epoch: u64,
    policy: CircuitBreakerPolicy,
    probe: bool,
}

/// A half-open probe is released on every exit, including dropped futures.
#[derive(Default)]
pub struct CircuitPermit {
    lease: Option<Lease>,
    #[cfg(feature = "redis")]
    shared: Option<muxwing_state::circuit::Permit>,
}

impl CircuitPermit {
    #[cfg(feature = "redis")]
    pub(super) fn share(&mut self, permit: muxwing_state::circuit::Permit) {
        self.shared = Some(match &self.lease {
            Some(lease) => permit.with_target(lease.circuit.target.clone()),
            None => permit,
        });
    }
    pub fn finish(&mut self, outcome: CircuitOutcome) {
        self.complete(outcome, false);
    }

    /// A confirmed native handshake releases the probe slot. Keep an observation
    /// lease so a later transport failure in that same connection is still counted.
    pub(crate) fn established(&mut self) {
        self.complete(CircuitOutcome::Success, true);
    }

    fn complete(&mut self, outcome: CircuitOutcome, observe: bool) {
        #[cfg(feature = "redis")]
        if let Some(shared) = self.shared.take() {
            use muxwing_state::circuit::Outcome;
            shared.finish(match outcome {
                CircuitOutcome::Success => Outcome::Success,
                CircuitOutcome::UpstreamRejected { retry_after } => {
                    Outcome::Rejected { retry_after }
                }
                _ => Outcome::Ignored,
            });
        }
        let Some(lease) = self.lease.take() else {
            return;
        };
        let mut state = lease
            .circuit
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        // Late completions from before an open/half-open transition cannot heal
        // or reopen the newer generation. Different targets own different Arcs.
        if state.epoch != lease.epoch {
            return;
        }
        let mut open = None;
        let mut close = false;
        match (&mut state.phase, outcome) {
            (Phase::Closed { failures }, CircuitOutcome::Success) => *failures = 0,
            (
                Phase::Closed { failures },
                CircuitOutcome::Failure { retry_after }
                | CircuitOutcome::UpstreamRejected { retry_after },
            ) => {
                *failures = failures.saturating_add(1);
                if *failures >= lease.policy.failure_threshold {
                    open = Some(retry_after);
                }
            }
            (
                Phase::HalfOpen {
                    active,
                    succeeded,
                    required,
                },
                result,
            ) => {
                if lease.probe {
                    *active -= 1;
                }
                match result {
                    CircuitOutcome::Failure { retry_after }
                    | CircuitOutcome::UpstreamRejected { retry_after } => open = Some(retry_after),
                    CircuitOutcome::Success if lease.probe => {
                        *succeeded += 1;
                        close = *succeeded >= *required;
                    }
                    _ => (),
                }
            }
            _ => (),
        }
        if let Some(retry_after) = open {
            // Retry-After can lengthen the configured cooldown, never overflow it.
            let duration = Duration::from_millis(lease.policy.open_timeout_ms)
                .max(retry_after.unwrap_or_default())
                .min(Duration::from_millis(MAX_OPEN_TIMEOUT_MS));
            let until = Instant::now().checked_add(duration).unwrap_or_else(|| {
                Instant::now() + Duration::from_millis(lease.policy.open_timeout_ms)
            });
            state.epoch = state.epoch.wrapping_add(1);
            state.phase = Phase::Open { until };
        } else if close {
            state.epoch = state.epoch.wrapping_add(1);
            state.phase = Phase::Closed { failures: 0 };
        }
        if observe {
            self.lease = Some(Lease {
                circuit: lease.circuit.clone(),
                epoch: state.epoch,
                policy: lease.policy,
                probe: false,
            });
        }
        drop(state);
        lease.circuit.available.notify_waiters();
        if open.is_some() {
            lease.circuit.target.log_transition("open", None);
        } else if close {
            lease.circuit.target.log_transition("closed", None);
        }
    }
}

impl Drop for CircuitPermit {
    fn drop(&mut self) {
        self.finish(CircuitOutcome::Ignored);
    }
}

#[cfg(test)]
mod tests;
