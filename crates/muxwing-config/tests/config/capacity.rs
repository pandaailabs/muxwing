use super::*;
use muxwing_core::domain::DeploymentId;

#[test]
fn standalone_routing_example_compiles_without_changing_legacy_account_defaults() {
    let mut cfg: Config =
        serde_yaml_ng::from_str(include_str!("../../../../config/routing.example.yaml")).unwrap();
    cfg.callers[0].token = SecretRef::Inline("test".into());
    for account in cfg.accounts.values_mut() {
        account.credential = SecretRef::Inline("test".into());
    }
    let snapshot = Snapshot::compile(cfg, &muxwing_config::ConfigCompiler::default()).unwrap();
    assert_eq!(
        snapshot.config.capacity_pools["local-gpu"].max_concurrency,
        16
    );
    assert_eq!(
        snapshot.config.models["chat-model"].capacity.max_wait_ms,
        Some(100)
    );
}

#[test]
fn pool_references_limits_and_wait_policy_validate_atomically_on_reload() {
    let (mut cfg, _token) = fixture();
    cfg.capacity_pools.insert(
        "gpu".into(),
        muxwing_config::CapacityPool {
            max_concurrency: 16,
        },
    );
    cfg.deployments
        .get_mut(&DeploymentId("mock-chat".into()))
        .unwrap()
        .capacity_pool = Some("gpu".into());
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(cfg.clone(), &compiler).unwrap());
    for (limit, reference, on_full, wait) in [
        (0, "gpu", "wait", None),
        (16, "missing", "wait", None),
        (16, "gpu", "reject", Some(1)),
        (16, "gpu", "wait", Some(0)),
        (16, "gpu", "wait", Some(u64::MAX)),
    ] {
        let mut invalid = cfg.clone();
        invalid
            .capacity_pools
            .get_mut("gpu")
            .unwrap()
            .max_concurrency = limit;
        invalid
            .deployments
            .get_mut(&DeploymentId("mock-chat".into()))
            .unwrap()
            .capacity_pool = Some(reference.into());
        invalid.models.get_mut("agent-default").unwrap().capacity =
            serde_json::from_value(serde_json::json!({"on_full":on_full,"max_wait_ms":wait}))
                .unwrap();
        assert!(
            store
                .replace_yaml(&serde_yaml_ng::to_string(&invalid).unwrap(), &compiler)
                .is_err()
        );
        assert_eq!(
            store.snapshot().config.capacity_pools["gpu"].max_concurrency,
            16
        );
    }
    cfg.capacity_pools.get_mut("gpu").unwrap().max_concurrency = 8;
    cfg.models.get_mut("agent-default").unwrap().capacity =
        serde_json::from_value(serde_json::json!({"on_full":"wait","max_wait_ms":50})).unwrap();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&cfg).unwrap(), &compiler)
        .unwrap();
    assert_eq!(
        store.snapshot().config.capacity_pools["gpu"].max_concurrency,
        8
    );
}
