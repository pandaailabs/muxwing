use muxwing_config::{Config, Snapshot};
use muxwing_core::{credentials::SecretRef, domain::AccountId, providers::Operation};
use std::io::Write;
fn fixture() -> (Config, tempfile::NamedTempFile) {
    let mut token = tempfile::NamedTempFile::new().unwrap();
    writeln!(token, "unit-fixture-token").unwrap();
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::File(token.path().to_owned());
    config
        .accounts
        .get_mut(&AccountId("mock-account".into()))
        .unwrap()
        .credential = SecretRef::File(token.path().to_owned());
    (config, token)
}

#[test]
fn priority_weighted_skips_unavailable_tiers_and_respects_state_affinity() {
    use muxwing_config::{CircuitBreakerPolicy, Strategy};
    use muxwing_core::domain::{Capability, DeploymentId, RouteRequirements};
    use muxwing_gateway::routing::{
        AccountPool, CircuitOutcome, PolicyRegistry, RouteError, register_builtin_policies,
    };
    use std::{collections::BTreeSet, sync::Arc, time::Duration};
    let (mut config, _token) = fixture();
    let main_id = DeploymentId("mock-chat".into());
    let backup_id = DeploymentId("backup".into());
    let backup_account = AccountId("backup-account".into());
    let mut account = config.accounts.values().next().unwrap().clone();
    account.max_concurrency = 1;
    account.circuit_breaker = CircuitBreakerPolicy {
        enabled: true,
        failure_threshold: 1,
        open_timeout_ms: 60_000,
        half_open_max_probes: 1,
    };
    config
        .accounts
        .insert(AccountId("mock-account".into()), account.clone());
    config.accounts.insert(backup_account.clone(), account);
    let mut backup = config.deployments[&main_id].clone();
    backup.account = backup_account;
    backup.priority = 10;
    config.deployments.insert(backup_id.clone(), backup);
    let group = config.models.get_mut("agent-default").unwrap();
    group.deployments.push(backup_id.clone());
    group.strategy = Strategy::PriorityWeighted;
    group.retry.max_attempts = 3;
    group.retry.priority_max_attempts = [(0, 2), (10, 1)].into();
    let mut snapshot =
        Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).unwrap();
    let mut policies = PolicyRegistry::default();
    register_builtin_policies(&mut policies).unwrap();
    let pool = AccountPool::new(Arc::new(policies));
    let mut required = RouteRequirements {
        model: "agent-default".into(),
        capabilities: [Capability::Chat].into(),
        affinity: None,
        route_plan: None,
    };
    let mut main = pool
        .select(&snapshot, Operation::Chat, &required, &BTreeSet::new())
        .unwrap();
    assert_eq!(main.deployment, main_id);
    let selected = pool
        .select(&snapshot, Operation::Chat, &required, &BTreeSet::new())
        .unwrap();
    assert_eq!(selected.deployment, backup_id);
    drop(selected);
    main.health.finish(CircuitOutcome::Failure {
        retry_after: Some(Duration::from_secs(60)),
    });
    drop(main);
    assert_eq!(
        pool.select(&snapshot, Operation::Chat, &required, &BTreeSet::new())
            .unwrap()
            .deployment,
        backup_id
    );
    required.affinity = Some(main_id);
    assert!(matches!(
        pool.select(&snapshot, Operation::Chat, &required, &BTreeSet::new()),
        Err(RouteError::CircuitOpen)
    ));
    required.affinity = None;
    snapshot
        .config
        .accounts
        .get_mut(&AccountId("mock-account".into()))
        .unwrap()
        .enabled = false;
    assert_eq!(
        pool.select(&snapshot, Operation::Chat, &required, &BTreeSet::new())
            .unwrap()
            .deployment,
        backup_id
    );
    required.capabilities.insert(Capability::Images);
    assert!(matches!(
        pool.select(&snapshot, Operation::Chat, &required, &BTreeSet::new()),
        Err(RouteError::NoEligibleDeployment)
    ));
}

#[test]
fn empty_tools_and_plain_format_extensions_route_to_text_only_deployments() {
    use muxwing_core::{domain::Capability, providers::OpenAiRequest};
    use muxwing_gateway::routing::{
        AccountPool, PolicyRegistry, RouteError, register_builtin_policies,
    };
    use serde_json::json;
    use std::{collections::BTreeSet, sync::Arc};
    let (mut config, _token) = fixture();
    for deployment in config.deployments.values_mut() {
        deployment.capabilities = [Capability::Chat].into();
    }
    let snapshot = Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).unwrap();
    let mut policies = PolicyRegistry::default();
    register_builtin_policies(&mut policies).unwrap();
    let pool = AccountPool::new(Arc::new(policies));
    for (fields, eligible) in [
        (json!({"tools":[]}), true),
        (json!({"tools":null,"functions":null}), true),
        (
            json!({"response_format":{"type":"text","vendor_note":"json_schema"}}),
            true,
        ),
        (
            json!({"tools":[{"type":"function","function":{"name":"lookup"}}]}),
            false,
        ),
        (
            json!({"response_format":{"type":"json_schema","json_schema":{"name":"answer","schema":{"type":"object"}}}}),
            false,
        ),
    ] {
        let mut body =
            json!({"model":"agent-default","messages":[{"role":"user","content":"Hello"}]});
        body.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let request: OpenAiRequest = serde_json::from_value(body).unwrap();
        let selection = pool.select(
            &snapshot,
            Operation::Chat,
            &request.requirements(Operation::Chat),
            &BTreeSet::new(),
        );
        if eligible {
            assert!(selection.is_ok());
        } else {
            assert!(matches!(selection, Err(RouteError::NoEligibleDeployment)));
        }
    }
}

#[test]
fn routing_filters_capabilities_state_and_shares_account_capacity() {
    use muxwing_core::domain::{Capability, DeploymentId, RouteRequirements};
    use muxwing_gateway::routing::{
        AccountPool, PolicyRegistry, RouteError, register_builtin_policies,
    };
    use std::collections::BTreeSet;
    let (mut config, _token) = fixture();
    config
        .accounts
        .get_mut(&AccountId("mock-account".into()))
        .unwrap()
        .max_concurrency = 1;
    let snapshot = Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).unwrap();
    let mut policies = PolicyRegistry::default();
    register_builtin_policies(&mut policies).unwrap();
    let pool = AccountPool::new(std::sync::Arc::new(policies));
    let mut required = RouteRequirements {
        model: "agent-default".into(),
        capabilities: [Capability::Chat].into(),
        affinity: None,
        route_plan: None,
    };
    let permit = pool
        .select(&snapshot, Operation::Chat, &required, &BTreeSet::new())
        .unwrap();
    assert!(matches!(
        pool.select(&snapshot, Operation::Chat, &required, &BTreeSet::new()),
        Err(RouteError::Overloaded)
    ));
    drop(permit);
    required.capabilities.insert(Capability::Images);
    assert!(matches!(
        pool.select(&snapshot, Operation::Chat, &required, &BTreeSet::new()),
        Err(RouteError::NoEligibleDeployment)
    ));
    required.capabilities.remove(&Capability::Images);
    required.affinity = Some(DeploymentId("another-provider-state".into()));
    assert!(matches!(
        pool.select(&snapshot, Operation::Chat, &required, &BTreeSet::new()),
        Err(RouteError::NoEligibleDeployment)
    ));
    required.affinity = None;
    assert!(matches!(
        pool.select(
            &snapshot,
            Operation::Chat,
            &required,
            &[DeploymentId("mock-chat".into())].into()
        ),
        Err(RouteError::NoEligibleDeployment)
    ));
    assert!(
        pool.select(&snapshot, Operation::Chat, &required, &BTreeSet::new())
            .is_ok()
    );
}

#[test]
fn pool_uses_injected_policy_and_rejects_unregistered_strategy() {
    use muxwing_core::{
        domain::{Capability, DeploymentId, RouteRequirements},
        routing::{Candidate, RoutingPolicy, Strategy},
    };
    use muxwing_gateway::routing::{AccountPool, PolicyRegistry, RouteError};
    use std::{collections::BTreeSet, sync::Arc};
    struct Reverse;
    impl RoutingPolicy for Reverse {
        fn order(&self, candidates: &mut [Candidate], _: u64) {
            candidates.reverse();
        }
    }
    let (mut config, _token) = fixture();
    let second = DeploymentId("second".into());
    config.deployments.insert(
        second.clone(),
        config.deployments.values().next().unwrap().clone(),
    );
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .deployments
        .push(second.clone());
    let mut snapshot =
        Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).unwrap();
    let mut policies = PolicyRegistry::default();
    policies.register(Strategy::Priority, Reverse).unwrap();
    assert!(policies.register(Strategy::Priority, Reverse).is_err());
    let pool = AccountPool::new(Arc::new(policies));
    let required = RouteRequirements {
        model: "agent-default".into(),
        capabilities: [Capability::Chat].into(),
        affinity: None,
        route_plan: None,
    };
    assert_eq!(
        pool.select(&snapshot, Operation::Chat, &required, &BTreeSet::new())
            .unwrap()
            .deployment,
        second
    );
    snapshot
        .config
        .models
        .get_mut("agent-default")
        .unwrap()
        .strategy = Strategy::Weighted;
    assert!(matches!(
        pool.select(&snapshot, Operation::Chat, &required, &BTreeSet::new()),
        Err(RouteError::PolicyUnavailable)
    ));
}

#[tokio::test]
async fn queued_child_wakes_on_capacity_release_and_can_be_cancelled() {
    use muxwing_core::domain::{Capability, RouteRequirements};
    use muxwing_gateway::routing::{AccountPool, PolicyRegistry, register_builtin_policies};
    use std::{collections::BTreeSet, sync::Arc, time::Duration};
    let (mut config, _token) = fixture();
    config
        .accounts
        .get_mut(&AccountId("mock-account".into()))
        .unwrap()
        .max_concurrency = 1;
    let snapshot = Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).unwrap();
    let mut policies = PolicyRegistry::default();
    register_builtin_policies(&mut policies).unwrap();
    let pool = AccountPool::new(Arc::new(policies));
    let required = RouteRequirements {
        model: "agent-default".into(),
        capabilities: [Capability::Chat].into(),
        affinity: None,
        route_plan: None,
    };
    let excluded = BTreeSet::new();
    let held = pool
        .select(&snapshot, Operation::Chat, &required, &excluded)
        .unwrap();
    let waiting = pool.select_wait(&snapshot, Operation::Chat, &required, &excluded);
    tokio::pin!(waiting);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), waiting.as_mut())
            .await
            .is_err()
    );
    drop(held);
    let selected = tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .unwrap()
        .unwrap();
    assert!(
        tokio::time::timeout(
            Duration::from_millis(10),
            pool.select_wait(&snapshot, Operation::Chat, &required, &excluded)
        )
        .await
        .is_err()
    );
    drop(selected);
    assert!(
        pool.select(&snapshot, Operation::Chat, &required, &excluded)
            .is_ok()
    );
}

#[test]
fn weighted_accounts_are_independent_across_models_deployments_and_hot_updates() {
    use muxwing_core::{
        domain::{Capability, DeploymentId, RouteRequirements},
        routing::Strategy,
    };
    use muxwing_gateway::routing::{AccountPool, PolicyRegistry, register_builtin_policies};
    use std::{collections::BTreeSet, sync::Arc};
    let (mut config, _token) = fixture();
    let a = AccountId("mock-account".into());
    let b = AccountId("second-account".into());
    let mut second = config.accounts[&a].clone();
    second.weight = 3;
    config.accounts.get_mut(&a).unwrap().weight = 7;
    config.accounts.insert(b.clone(), second);
    let original = config.deployments[&DeploymentId("mock-chat".into())].clone();
    config.deployments.insert(
        DeploymentId("same-account-second-deployment".into()),
        original.clone(),
    );
    let mut second = original;
    second.account = b.clone();
    config
        .deployments
        .insert(DeploymentId("second-account-deployment".into()), second);
    let group = config.models.get_mut("agent-default").unwrap();
    group.strategy = Strategy::Weighted;
    group.deployments.extend([
        DeploymentId("same-account-second-deployment".into()),
        DeploymentId("second-account-deployment".into()),
    ]);
    let other = group.clone();
    config.models.insert("other-model".into(), other);
    let snapshot =
        Snapshot::compile(config.clone(), &muxwing_config::ConfigCompiler::default()).unwrap();
    let mut registry = PolicyRegistry::default();
    register_builtin_policies(&mut registry).unwrap();
    let pool = AccountPool::new(Arc::new(registry));
    let required = |model: &str| RouteRequirements {
        model: model.into(),
        capabilities: [Capability::Chat].into(),
        affinity: None,
        route_plan: None,
    };
    let account = |snapshot: &Snapshot, model: &str, excluded: &BTreeSet<DeploymentId>| {
        let selected = pool
            .select(snapshot, Operation::Chat, &required(model), excluded)
            .unwrap();
        snapshot.config.deployments[&selected.deployment]
            .account
            .clone()
    };
    let mut counts = [[0, 0]; 2];
    // Interleaving aliases used to pin one alias to specific global ticket residues.
    for _ in 0..1000 {
        for (index, model) in ["agent-default", "other-model"].into_iter().enumerate() {
            counts[index][usize::from(account(&snapshot, model, &BTreeSet::new()) == b)] += 1;
        }
    }
    assert_eq!(counts, [[700, 300], [700, 300]]);
    // A model-local override does not change shared accounts, other aliases,
    // or multiply weight when an account has several deployments.
    config
        .models
        .get_mut("other-model")
        .unwrap()
        .account_weights = [(a.clone(), 9), (b.clone(), 1)].into();
    config.models.get_mut("other-model").unwrap().strategy = Strategy::PriorityWeighted;
    config
        .models
        .get_mut("other-model")
        .unwrap()
        .retry
        .priority_max_attempts = [(0, 1)].into();
    let scoped =
        Snapshot::compile(config.clone(), &muxwing_config::ConfigCompiler::default()).unwrap();
    let mut counts = [[0, 0]; 2];
    for _ in 0..1000 {
        for (index, model) in ["agent-default", "other-model"].into_iter().enumerate() {
            counts[index][usize::from(account(&scoped, model, &BTreeSet::new()) == b)] += 1;
        }
    }
    assert_eq!(counts, [[700, 300], [900, 100]]);
    config.accounts.get_mut(&a).unwrap().weight = 2;
    config.accounts.get_mut(&b).unwrap().weight = 8;
    let updated = Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).unwrap();
    let mut counts = [0, 0];
    for _ in 0..1000 {
        counts[usize::from(account(&updated, "agent-default", &BTreeSet::new()) == b)] += 1;
    }
    assert_eq!(counts, [200, 800]);
    // Excluding one deployment must not exclude its account's remaining deployment.
    let excluded = [DeploymentId("mock-chat".into())].into();
    let mut counts = [0, 0];
    for _ in 0..1000 {
        counts[usize::from(account(&updated, "agent-default", &excluded) == b)] += 1;
    }
    assert_eq!(counts, [200, 800]);
}

#[test]
fn weighted_capacity_redistributes_using_only_available_account_weights() {
    use muxwing_core::{
        domain::{Capability, DeploymentId, RouteRequirements},
        routing::Strategy,
    };
    use muxwing_gateway::routing::{AccountPool, PolicyRegistry, register_builtin_policies};
    use std::{collections::BTreeSet, sync::Arc};
    let (mut config, _token) = fixture();
    let first = AccountId("mock-account".into());
    let template = config.accounts[&first].clone();
    let deployment = config.deployments[&DeploymentId("mock-chat".into())].clone();
    config.accounts.get_mut(&first).unwrap().weight = 90;
    config.accounts.get_mut(&first).unwrap().max_concurrency = 1;
    for (name, weight) in [("b", 1), ("c", 3)] {
        let mut account = template.clone();
        account.weight = weight;
        config.accounts.insert(AccountId(name.into()), account);
        let mut deployed = deployment.clone();
        deployed.account = AccountId(name.into());
        config
            .deployments
            .insert(DeploymentId(name.into()), deployed);
    }
    let group = config.models.get_mut("agent-default").unwrap();
    group.strategy = Strategy::Weighted;
    group
        .deployments
        .extend([DeploymentId("b".into()), DeploymentId("c".into())]);
    let snapshot = Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).unwrap();
    let mut registry = PolicyRegistry::default();
    register_builtin_policies(&mut registry).unwrap();
    let pool = AccountPool::new(Arc::new(registry));
    let _held = pool.state(&first).try_acquire(1).unwrap();
    let required = RouteRequirements {
        model: "agent-default".into(),
        capabilities: [Capability::Chat].into(),
        affinity: None,
        route_plan: None,
    };
    let mut counts = [0, 0];
    for _ in 0..400 {
        let selected = pool
            .select(&snapshot, Operation::Chat, &required, &BTreeSet::new())
            .unwrap();
        assert_ne!(
            snapshot.config.deployments[&selected.deployment].account,
            first
        );
        counts[usize::from(selected.deployment.0 == "c")] += 1;
    }
    assert_eq!(counts, [100, 300]);
}

#[tokio::test]
async fn media_reservation_leaves_text_capacity_and_releasing_inference_wakes_waiters() {
    use muxwing_core::domain::{Capability, RouteRequirements};
    use muxwing_gateway::routing::{
        AccountPool, PolicyRegistry, RouteError, register_builtin_policies,
    };
    use std::{collections::BTreeSet, sync::Arc, time::Duration};
    let (mut config, _token) = fixture();
    let account = config.accounts.values_mut().next().unwrap();
    account.max_concurrency = 2;
    account.reserved_text_concurrency = 1;
    let snapshot = Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).unwrap();
    let mut registry = PolicyRegistry::default();
    register_builtin_policies(&mut registry).unwrap();
    let pool = AccountPool::new(Arc::new(registry));
    // Operation chooses the capacity class; use the fixture's eligible deployment.
    let required = RouteRequirements {
        model: "agent-default".into(),
        capabilities: [Capability::Chat].into(),
        affinity: None,
        route_plan: None,
    };
    let excluded = BTreeSet::new();
    let mut image = pool
        .select(&snapshot, Operation::ImageGenerations, &required, &excluded)
        .unwrap();
    assert!(matches!(
        pool.select(&snapshot, Operation::ImageGenerations, &required, &excluded),
        Err(RouteError::Overloaded)
    ));
    let text = pool
        .select(&snapshot, Operation::Chat, &required, &excluded)
        .unwrap();
    let waiting = pool.select_wait(&snapshot, Operation::ImageGenerations, &required, &excluded);
    tokio::pin!(waiting);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut waiting)
            .await
            .is_err()
    );
    image.permit.release();
    let next = tokio::time::timeout(Duration::from_secs(1), waiting)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pool.state(&AccountId("mock-account".into())).active(), 2);
    drop((next, text));
    assert_eq!(pool.state(&AccountId("mock-account".into())).active(), 0);
}
