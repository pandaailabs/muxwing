use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Probe {
    id: &'static str,
    tasks: AtomicUsize,
    reads: AtomicUsize,
}
impl Probe {
    fn new(id: &'static str, tasks: usize) -> Arc<Self> {
        Arc::new(Self {
            id,
            tasks: AtomicUsize::new(tasks),
            reads: AtomicUsize::new(0),
        })
    }
}
impl RuntimeProbe for Probe {
    fn runtime_id(&self) -> &str {
        self.id
    }
    fn num_alive_tasks(&self) -> usize {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.tasks.load(Ordering::Relaxed)
    }
}
const LOCAL: &[RuntimeRole] = &[RuntimeRole::Control, RuntimeRole::Proxy, RuntimeRole::Usage];

#[test]
fn registration_never_infers_expected_coverage() {
    let registry = RuntimeRegistry::default();
    registry.register(RuntimeRole::Control, Probe::new("1", 4));
    let snapshot = registry.snapshot();
    assert!(!snapshot.coverage.expected_roles_declared);
    assert!(!snapshot.coverage.application_roles_complete);
    assert_eq!(
        registry.declare_expected_roles(LOCAL),
        ExpectedRolesDeclaration::Declared
    );
    assert_eq!(
        registry.declare_expected_roles(&RuntimeRole::ALL),
        ExpectedRolesDeclaration::AlreadyDeclared
    );
    let snapshot = registry.snapshot();
    assert_eq!(snapshot.coverage.expected_roles, LOCAL);
    assert_eq!(
        snapshot.coverage.missing_roles,
        [RuntimeRole::Proxy, RuntimeRole::Usage]
    );
    assert!(!snapshot.coverage.application_roles_complete);
}

#[test]
fn duplicate_registration_and_shared_runtime_are_counted_once() {
    let registry = RuntimeRegistry::default();
    registry.declare_expected_roles(LOCAL);
    let shared = Probe::new("1", 7);
    assert_eq!(
        registry.register(RuntimeRole::Control, shared.clone()),
        Registration::Registered
    );
    assert_eq!(
        registry.register(RuntimeRole::Control, shared.clone()),
        Registration::AlreadyRegistered
    );
    assert_eq!(
        registry.register(RuntimeRole::Proxy, shared.clone()),
        Registration::Registered
    );
    registry.register(RuntimeRole::Usage, Probe::new("2", 3));
    let snapshot = registry.snapshot();
    assert_eq!(snapshot.registered_runtimes, 2);
    assert_eq!(snapshot.total_alive_tasks, Some(10));
    assert_eq!(
        snapshot.runtimes[0].roles,
        [RuntimeRole::Control, RuntimeRole::Proxy]
    );
    assert_eq!(shared.reads.load(Ordering::Relaxed), 1);
    assert!(snapshot.coverage.application_roles_complete);
    shared.tasks.store(9, Ordering::Relaxed);
    assert_eq!(
        registry.snapshot().total_alive_tasks,
        Some(12),
        "read live gauges, not a cache"
    );
}

#[test]
fn same_role_new_runtime_is_rejected_without_replacing_or_growing() {
    let registry = RuntimeRegistry::default();
    registry.declare_expected_roles(LOCAL);
    for (role, id) in [
        (RuntimeRole::Control, "1"),
        (RuntimeRole::Proxy, "2"),
        (RuntimeRole::Usage, "3"),
    ] {
        registry.register(role, Probe::new(id, 1));
    }
    assert!(registry.snapshot().coverage.application_roles_complete);
    assert_eq!(
        registry.register(RuntimeRole::Proxy, Probe::new("4", 999)),
        Registration::RoleConflict
    );
    let snapshot = registry.snapshot();
    assert_eq!(snapshot.registered_runtimes, 3);
    assert_eq!(snapshot.maximum_registered_runtimes, RuntimeRole::ALL.len());
    assert_eq!(snapshot.total_alive_tasks, Some(3));
    assert_eq!(snapshot.coverage.conflicting_roles, [RuntimeRole::Proxy]);
    assert!(!snapshot.coverage.application_roles_complete);
}

#[test]
fn optional_discovery_is_required_only_when_declared() {
    let registry = RuntimeRegistry::default();
    registry.declare_expected_roles(&RuntimeRole::ALL);
    for (role, id) in [
        (RuntimeRole::Control, "1"),
        (RuntimeRole::Proxy, "2"),
        (RuntimeRole::Usage, "3"),
    ] {
        registry.register(role, Probe::new(id, 1));
    }
    assert_eq!(
        registry.snapshot().coverage.missing_roles,
        [RuntimeRole::Discovery]
    );
    registry.register(RuntimeRole::Discovery, Probe::new("4", 2));
    let snapshot = registry.snapshot();
    assert_eq!(snapshot.registered_runtimes, RuntimeRole::ALL.len());
    assert!(snapshot.coverage.application_roles_complete);
    assert!(!snapshot.coverage.counts_all_process_tasks);
    assert!(!snapshot.coverage.discovery_sdk_private_runtime_observed);
    assert_eq!(snapshot.coverage.scope, "registered_application_only");
}

#[test]
fn invalid_runtime_identity_marks_coverage_incomplete() {
    let registry = RuntimeRegistry::default();
    registry.declare_expected_roles(&[RuntimeRole::Control]);
    assert_eq!(
        registry.register(RuntimeRole::Control, Probe::new("", 1)),
        Registration::InvalidRuntimeId
    );
    registry.register(RuntimeRole::Control, Probe::new("1", 1));
    let snapshot = registry.snapshot();
    assert_eq!(snapshot.registered_runtimes, 1);
    assert_eq!(snapshot.coverage.invalid_id_roles, [RuntimeRole::Control]);
    assert!(!snapshot.coverage.application_roles_complete);
}

#[test]
fn count_overflow_is_unknown_not_zero() {
    let registry = RuntimeRegistry::default();
    registry.declare_expected_roles(&[RuntimeRole::Control, RuntimeRole::Proxy]);
    registry.register(RuntimeRole::Control, Probe::new("1", usize::MAX));
    registry.register(RuntimeRole::Proxy, Probe::new("2", 1));
    assert_eq!(registry.snapshot().total_alive_tasks, None);
}
