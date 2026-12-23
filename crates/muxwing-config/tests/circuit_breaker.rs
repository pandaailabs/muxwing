use muxwing_config::{
    CircuitBreakerPolicy, Config, ConfigCompiler, ConfigStore, ProviderEndpoint, Snapshot,
    discovery::ServiceRef,
};
use muxwing_core::{
    credentials::SecretRef,
    domain::{AccountId, DeploymentId, ProviderId},
    providers::Operation,
};

fn fixture() -> Config {
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::Inline("circuit-caller-token".into());
    for account in config.accounts.values_mut() {
        account.credential = SecretRef::Inline("circuit-upstream-token".into());
    }
    config
}

#[test]
fn omitted_circuit_breaker_enables_bounded_recovery_and_explicit_false_opts_out() {
    let config = fixture();
    let id = AccountId("mock-account".into());
    let policy = config.accounts[&id].circuit_breaker;
    assert!(policy.enabled);
    assert_eq!(policy, CircuitBreakerPolicy::default());
    Snapshot::compile(config, &ConfigCompiler::default()).unwrap();

    let policy: CircuitBreakerPolicy = serde_yaml_ng::from_str("enabled: false").unwrap();
    assert!(!policy.enabled);
    assert_eq!(policy.failure_threshold, 3);
    assert_eq!(policy.open_timeout_ms, 10_000);
    assert_eq!(policy.half_open_max_probes, 1);
    policy.validate().unwrap();
}

#[test]
fn circuit_breaker_rejects_unknown_fields_and_invalid_types() {
    for yaml in [
        "enabled: true\nunknown_budget: 2",
        "failure_threshold: -1",
        "failure_threshold: 1.5",
        "failure_threshold: 4294967296",
        "open_timeout_ms: -1",
        "open_timeout_ms: 18446744073709551616",
        "half_open_max_probes: false",
        "enabled: 1",
    ] {
        assert!(
            serde_yaml_ng::from_str::<CircuitBreakerPolicy>(yaml).is_err(),
            "accepted malformed policy: {yaml}"
        );
    }
    let yaml = include_str!("../../../config/local.yaml").replace(
        "    provider: mock",
        "    provider: mock\n    circuit_breaker: {enabled: true, unknown_budget: 2}",
    );
    assert!(serde_yaml_ng::from_str::<Config>(&yaml).is_err());
}

#[test]
fn circuit_breaker_rejects_unbounded_budgets_even_when_disabled() {
    let id = AccountId("mock-account".into());
    let valid = CircuitBreakerPolicy::default();
    let invalid = [
        CircuitBreakerPolicy {
            failure_threshold: 0,
            ..valid
        },
        CircuitBreakerPolicy {
            failure_threshold: 1_001,
            ..valid
        },
        CircuitBreakerPolicy {
            failure_threshold: u32::MAX,
            ..valid
        },
        CircuitBreakerPolicy {
            open_timeout_ms: 0,
            ..valid
        },
        CircuitBreakerPolicy {
            open_timeout_ms: 3_600_001,
            ..valid
        },
        CircuitBreakerPolicy {
            open_timeout_ms: u64::MAX,
            ..valid
        },
        CircuitBreakerPolicy {
            half_open_max_probes: 0,
            ..valid
        },
        CircuitBreakerPolicy {
            half_open_max_probes: 101,
            ..valid
        },
        CircuitBreakerPolicy {
            half_open_max_probes: u32::MAX,
            ..valid
        },
    ];
    for enabled in [false, true] {
        for account_enabled in [false, true] {
            for mut policy in invalid {
                policy.enabled = enabled;
                let mut config = fixture();
                let account = config.accounts.get_mut(&id).unwrap();
                account.enabled = account_enabled;
                account.circuit_breaker = policy;
                let error = Snapshot::compile(config, &ConfigCompiler::default())
                    .err()
                    .unwrap()
                    .to_string();
                assert!(error.contains("account mock-account: circuit_breaker"));
            }
        }
    }

    for policy in [
        CircuitBreakerPolicy {
            enabled: true,
            failure_threshold: 1,
            open_timeout_ms: 1,
            half_open_max_probes: 1,
        },
        CircuitBreakerPolicy {
            enabled: true,
            failure_threshold: 1_000,
            open_timeout_ms: 3_600_000,
            half_open_max_probes: 100,
        },
    ] {
        let mut config = fixture();
        config.accounts.get_mut(&id).unwrap().circuit_breaker = policy;
        Snapshot::compile(config, &ConfigCompiler::default()).unwrap();
    }
}

#[test]
fn circuit_breaker_hot_update_is_pinned_and_rejects_invalid_reload() {
    let id = AccountId("mock-account".into());
    let compiler = ConfigCompiler::default();
    let mut config = fixture();
    config
        .accounts
        .get_mut(&id)
        .unwrap()
        .circuit_breaker
        .enabled = false;
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let previous = store.snapshot();
    config.revision = "circuit-enabled-2".into();
    let account = config.accounts.get_mut(&id).unwrap();
    account.circuit_breaker = CircuitBreakerPolicy {
        enabled: true,
        failure_threshold: 2,
        open_timeout_ms: 10_000,
        half_open_max_probes: 3,
    };
    let expected = account.circuit_breaker;
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    assert_eq!(
        store.snapshot().config.accounts[&id].circuit_breaker,
        expected
    );
    assert!(!previous.config.accounts[&id].circuit_breaker.enabled);
    assert_eq!(store.snapshot().circuit_bindings, previous.circuit_bindings);

    config.revision = "circuit-invalid-3".into();
    config
        .accounts
        .get_mut(&id)
        .unwrap()
        .circuit_breaker
        .enabled = false;
    config
        .accounts
        .get_mut(&id)
        .unwrap()
        .circuit_breaker
        .open_timeout_ms = 0;
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
            .is_err()
    );
    assert_eq!(store.snapshot().config.revision, "circuit-enabled-2");
    assert_eq!(
        store.snapshot().config.accounts[&id].circuit_breaker,
        expected
    );
}

#[test]
fn circuit_binding_retains_health_across_routing_and_policy_updates() {
    let mut config = fixture();
    let deployment_id = DeploymentId("mock-chat".into());
    let account_id = AccountId("mock-account".into());
    let binding = config
        .circuit_binding(&deployment_id, Operation::Chat)
        .unwrap();
    let target = config
        .target_binding(&deployment_id, Operation::Chat)
        .unwrap();
    config.revision = "routing-and-circuit-policy-2".into();
    let account = config.accounts.get_mut(&account_id).unwrap();
    account.weight = 9;
    account.max_concurrency = 7;
    account.circuit_breaker = CircuitBreakerPolicy {
        enabled: true,
        failure_threshold: 2,
        open_timeout_ms: 10_000,
        half_open_max_probes: 3,
    };
    config.deployments.get_mut(&deployment_id).unwrap().priority = 2;
    assert_eq!(
        config
            .circuit_binding(&deployment_id, Operation::Chat)
            .unwrap(),
        binding
    );
    assert_eq!(
        config
            .target_binding(&deployment_id, Operation::Chat)
            .unwrap(),
        target
    );
}

#[test]
fn circuit_binding_changes_with_credentials_and_target_identity() {
    let config = fixture();
    let deployment_id = DeploymentId("mock-chat".into());
    let account_id = AccountId("mock-account".into());
    let provider_id = ProviderId("mock".into());
    let binding = config
        .circuit_binding(&deployment_id, Operation::Chat)
        .unwrap();
    let target = config
        .target_binding(&deployment_id, Operation::Chat)
        .unwrap();
    for credential in [
        SecretRef::Inline("rotated-upstream-token".into()),
        SecretRef::Env("ROTATED_UPSTREAM_TOKEN".into()),
        SecretRef::File("/mounted/upstream-token".into()),
    ] {
        let mut changed = config.clone();
        changed.accounts.get_mut(&account_id).unwrap().credential = credential;
        assert_ne!(
            changed
                .circuit_binding(&deployment_id, Operation::Chat)
                .unwrap(),
            binding
        );
        assert_eq!(
            changed
                .target_binding(&deployment_id, Operation::Chat)
                .unwrap(),
            target,
            "request affinity must keep its existing credential-reference semantics"
        );
    }

    let mut changed = config.clone();
    changed
        .accounts
        .get_mut(&account_id)
        .unwrap()
        .credential_generation = 1;
    assert_ne!(
        changed
            .circuit_binding(&deployment_id, Operation::Chat)
            .unwrap(),
        binding
    );
    let mut changed = config.clone();
    changed.deployments.get_mut(&deployment_id).unwrap().model = "replacement-model".into();
    assert_ne!(
        changed
            .circuit_binding(&deployment_id, Operation::Chat)
            .unwrap(),
        binding
    );
    let mut changed = config.clone();
    changed
        .accounts
        .get_mut(&account_id)
        .unwrap()
        .options
        .insert("region".into(), serde_json::json!("replacement-region"));
    assert_ne!(
        changed
            .circuit_binding(&deployment_id, Operation::Chat)
            .unwrap(),
        binding
    );
    let mut changed = config.clone();
    changed.providers.get_mut(&provider_id).unwrap().base_url =
        "https://replacement.example/v1".parse().unwrap();
    assert_ne!(
        changed
            .circuit_binding(&deployment_id, Operation::Chat)
            .unwrap(),
        binding
    );
}

#[test]
fn circuit_binding_tracks_the_operation_discovery_endpoint() {
    let mut config = fixture();
    let deployment_id = DeploymentId("mock-chat".into());
    let provider_id = ProviderId("mock".into());
    let original_chat = config
        .circuit_binding(&deployment_id, Operation::Chat)
        .unwrap();
    let original_responses = config
        .circuit_binding(&deployment_id, Operation::Responses)
        .unwrap();
    let target = config
        .target_binding(&deployment_id, Operation::Chat)
        .unwrap();
    let default_url = config.providers[&provider_id].base_url.clone();
    let service = ServiceRef {
        service: "chat-backend".into(),
        group: "TEST".into(),
        clusters: vec!["cluster-a".into()],
    };
    config
        .providers
        .get_mut(&provider_id)
        .unwrap()
        .endpoints
        .insert(
            Operation::Chat,
            ProviderEndpoint {
                base_url: default_url,
                discovery: Some(service.clone()),
            },
        );
    let discovered_chat = config
        .circuit_binding(&deployment_id, Operation::Chat)
        .unwrap();
    assert_ne!(discovered_chat, original_chat);
    assert_eq!(
        config
            .circuit_binding(&deployment_id, Operation::Responses)
            .unwrap(),
        original_responses
    );
    assert_eq!(
        config
            .target_binding(&deployment_id, Operation::Chat)
            .unwrap(),
        target,
        "request affinity must keep its existing discovery semantics"
    );

    for changed_service in [
        ServiceRef {
            service: "replacement-chat-backend".into(),
            ..service.clone()
        },
        ServiceRef {
            group: "REPLACEMENT".into(),
            ..service.clone()
        },
        ServiceRef {
            clusters: vec!["cluster-b".into()],
            ..service.clone()
        },
    ] {
        let mut changed = config.clone();
        changed
            .providers
            .get_mut(&provider_id)
            .unwrap()
            .endpoints
            .get_mut(&Operation::Chat)
            .unwrap()
            .discovery = Some(changed_service);
        assert_ne!(
            changed
                .circuit_binding(&deployment_id, Operation::Chat)
                .unwrap(),
            discovered_chat
        );
    }

    config
        .providers
        .get_mut(&provider_id)
        .unwrap()
        .endpoints
        .get_mut(&Operation::Chat)
        .unwrap()
        .base_url = "https://operation-chat.example/v2".parse().unwrap();
    assert_ne!(
        config
            .circuit_binding(&deployment_id, Operation::Chat)
            .unwrap(),
        discovered_chat
    );
}

#[test]
fn snapshots_precompute_circuit_bindings_and_pin_retired_targets() {
    let compiler = ConfigCompiler::default();
    let mut config = fixture();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let previous = store.snapshot();
    assert_eq!(
        previous.circuit_bindings.len(),
        config.deployments.len() * Operation::ALL.len()
    );
    for deployment_id in config.deployments.keys() {
        for operation in Operation::ALL {
            assert_eq!(
                previous.circuit_bindings[&(deployment_id.clone(), operation)],
                config.circuit_binding(deployment_id, operation).unwrap()
            );
        }
    }
    config.revision = "replacement-circuit-target-2".into();
    config
        .accounts
        .get_mut(&AccountId("mock-account".into()))
        .unwrap()
        .credential = SecretRef::Inline("replacement-upstream-token".into());
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    let current = store.snapshot();
    for deployment_id in config.deployments.keys() {
        for operation in Operation::ALL {
            let key = (deployment_id.clone(), operation);
            assert_ne!(
                current.circuit_bindings[&key],
                previous.circuit_bindings[&key]
            );
            assert_eq!(
                current.circuit_bindings[&key],
                config.circuit_binding(deployment_id, operation).unwrap()
            );
            assert_eq!(
                previous.circuit_bindings[&key],
                previous
                    .config
                    .circuit_binding(deployment_id, operation)
                    .unwrap()
            );
        }
    }
}
