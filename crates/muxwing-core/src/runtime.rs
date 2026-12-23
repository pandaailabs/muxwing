//! Gauges for explicitly registered application runtimes, independent of Tokio.
use serde::Serialize;
use std::sync::{Arc, Mutex};

/// Runtime ownership in this application: one runtime at most for each role.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
#[repr(usize)]
pub enum RuntimeRole {
    Control,
    Proxy,
    Usage,
    Discovery,
}
impl RuntimeRole {
    pub const ALL: [Self; 4] = [Self::Control, Self::Proxy, Self::Usage, Self::Discovery];
}

/// The producer owns the runtime handle; core only samples this stable gauge.
pub trait RuntimeProbe: Send + Sync {
    fn runtime_id(&self) -> &str;
    fn num_alive_tasks(&self) -> usize;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Registration {
    Registered,
    AlreadyRegistered,
    RoleConflict,
    InvalidRuntimeId,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExpectedRolesDeclaration {
    Declared,
    AlreadyDeclared,
}

struct Registered {
    id: String,
    probe: Arc<dyn RuntimeProbe>,
}
#[derive(Default)]
struct RoleSlot {
    runtime: Option<Registered>,
    expected: bool,
    conflicting: bool,
    invalid_id: bool,
}
struct RegistryState {
    roles: [RoleSlot; RuntimeRole::ALL.len()],
    expected_declared: bool,
}
impl Default for RegistryState {
    fn default() -> Self {
        Self {
            roles: std::array::from_fn(|_| RoleSlot::default()),
            expected_declared: false,
        }
    }
}

/// Both storage and snapshot cardinality are bounded by the supported roles.
#[derive(Default)]
pub struct RuntimeRegistry(Mutex<RegistryState>);

#[derive(Debug, Serialize)]
pub struct RuntimeReading {
    pub runtime_id: String,
    pub roles: Vec<RuntimeRole>,
    pub alive_tasks: usize,
}
#[derive(Debug, Serialize)]
pub struct RuntimeCoverage {
    pub scope: &'static str,
    pub expected_roles_declared: bool,
    pub expected_roles: Vec<RuntimeRole>,
    pub registered_roles: Vec<RuntimeRole>,
    pub missing_roles: Vec<RuntimeRole>,
    pub conflicting_roles: Vec<RuntimeRole>,
    pub invalid_id_roles: Vec<RuntimeRole>,
    pub registry_poisoned: bool,
    pub application_roles_complete: bool,
    pub counts_all_process_tasks: bool,
    pub discovery_sdk_private_runtime_observed: bool,
}
#[derive(Debug, Serialize)]
pub struct RuntimeSnapshot {
    pub sampled_at_ms: u64,
    pub sampling: &'static str,
    pub maximum_registered_runtimes: usize,
    pub registered_runtimes: usize,
    /// None represents numeric overflow, never an invented count of zero.
    pub total_alive_tasks: Option<usize>,
    pub runtimes: Vec<RuntimeReading>,
    pub coverage: RuntimeCoverage,
}

impl RuntimeRegistry {
    /// App declares the service configuration once before listeners start.
    /// Registration alone never defines the expected set or proves coverage.
    pub fn declare_expected_roles(&self, roles: &[RuntimeRole]) -> ExpectedRolesDeclaration {
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        if state.expected_declared {
            return ExpectedRolesDeclaration::AlreadyDeclared;
        }
        for role in roles {
            state.roles[*role as usize].expected = true;
        }
        state.expected_declared = true;
        ExpectedRolesDeclaration::Declared
    }

    pub fn register(&self, role: RuntimeRole, probe: Arc<dyn RuntimeProbe>) -> Registration {
        // Runtime IDs are diagnostic identities, not names or request data.
        // Tokio IDs fit in this bounded representation; reject invalid producers.
        let id = probe.runtime_id();
        let valid = !id.is_empty() && id.len() <= 64 && id.is_ascii();
        let id = valid.then(|| id.to_owned());
        let mut state = self.0.lock().unwrap_or_else(|error| error.into_inner());
        let slot = &mut state.roles[role as usize];
        let Some(id) = id else {
            slot.invalid_id = true;
            return Registration::InvalidRuntimeId;
        };
        if let Some(previous) = &slot.runtime {
            if previous.id == id {
                return Registration::AlreadyRegistered;
            }
            // Retain the original gauge and make partial coverage explicit.
            slot.conflicting = true;
            return Registration::RoleConflict;
        }
        slot.runtime = Some(Registered { id, probe });
        Registration::Registered
    }

    pub fn snapshot(&self) -> RuntimeSnapshot {
        let sampled_at_ms = crate::usage::now_ms();
        let poisoned = self.0.is_poisoned();
        let mut coverage = RuntimeCoverage {
            scope: "registered_application_only",
            expected_roles_declared: false,
            expected_roles: Vec::new(),
            registered_roles: Vec::new(),
            missing_roles: Vec::new(),
            conflicting_roles: Vec::new(),
            invalid_id_roles: Vec::new(),
            registry_poisoned: poisoned,
            application_roles_complete: false,
            counts_all_process_tasks: false,
            discovery_sdk_private_runtime_observed: false,
        };
        // Clone at most one probe per role. A probe is sampled after unlocking,
        // so metrics reading never holds the registration mutex.
        let probes = {
            let state = self.0.lock().unwrap_or_else(|error| error.into_inner());
            coverage.expected_roles_declared = state.expected_declared;
            let mut probes = Vec::new();
            for role in RuntimeRole::ALL {
                let slot = &state.roles[role as usize];
                if slot.expected {
                    coverage.expected_roles.push(role);
                    if slot.runtime.is_none() {
                        coverage.missing_roles.push(role);
                    }
                }
                if slot.conflicting {
                    coverage.conflicting_roles.push(role);
                }
                if slot.invalid_id {
                    coverage.invalid_id_roles.push(role);
                }
                if let Some(runtime) = &slot.runtime {
                    coverage.registered_roles.push(role);
                    probes.push((role, runtime.id.clone(), runtime.probe.clone()));
                }
            }
            probes
        };
        let mut readings: Vec<RuntimeReading> = Vec::new();
        for (role, id, probe) in probes {
            if let Some(reading) = readings.iter_mut().find(|reading| reading.runtime_id == id) {
                reading.roles.push(role);
            } else {
                readings.push(RuntimeReading {
                    runtime_id: id,
                    roles: vec![role],
                    alive_tasks: probe.num_alive_tasks(),
                });
            }
        }
        let total = readings.iter().try_fold(0usize, |total, reading| {
            total.checked_add(reading.alive_tasks)
        });
        coverage.application_roles_complete = coverage.expected_roles_declared
            && !coverage.expected_roles.is_empty()
            && coverage.missing_roles.is_empty()
            && coverage.conflicting_roles.is_empty()
            && coverage.invalid_id_roles.is_empty()
            && !coverage.registry_poisoned;
        RuntimeSnapshot {
            sampled_at_ms,
            sampling: "sequential_runtime_gauges",
            maximum_registered_runtimes: RuntimeRole::ALL.len(),
            registered_runtimes: readings.len(),
            total_alive_tasks: total,
            runtimes: readings,
            coverage,
        }
    }
}

#[cfg(test)]
mod tests;
