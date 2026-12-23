use muxwing_config::{Config, ConfigCompiler, ConfigStore, Snapshot};
use muxwing_core::credentials::SecretRef;
use muxwing_gateway::buffering::BufferBudget;
use std::sync::Arc;

fn fixture() -> (Arc<ConfigStore>, Config) {
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::Inline("test".into());
    for account in config.accounts.values_mut() {
        account.credential = SecretRef::Inline("test".into());
    }
    config.limits.max_buffered_bytes = 200;
    config.limits.max_media_buffered_bytes = 120;
    let store = Arc::new(ConfigStore::new(
        Snapshot::compile(config.clone(), &ConfigCompiler::default()).unwrap(),
    ));
    (store, config)
}

#[test]
fn shared_budget_leaves_text_room_and_retains_cancelled_worker_allocations() {
    let (store, _) = fixture();
    let budget = BufferBudget::new(store);
    let media = budget.reserve(true);
    media.resize(120).unwrap();
    let worker = media.clone();
    assert!(budget.reserve(true).resize(1).is_err());
    let text = budget.reserve(false);
    text.resize(80).unwrap();
    assert!(text.resize(81).is_err());
    drop(media);
    assert!(budget.reserve(true).resize(1).is_err());
    drop(worker);
    budget.reserve(true).resize(120).unwrap();
    drop(text);
    budget.reserve(false).resize(200).unwrap();
}

#[test]
fn lowering_hot_limits_preserves_usage_and_never_blocks_release() {
    let (store, mut config) = fixture();
    let budget = BufferBudget::new(store.clone());
    let active = budget.reserve(true);
    active.resize(100).unwrap();
    config.limits.max_buffered_bytes = 90;
    config.limits.max_media_buffered_bytes = 60;
    store
        .replace_yaml(
            &serde_yaml_ng::to_string(&config).unwrap(),
            &ConfigCompiler::default(),
        )
        .unwrap();
    assert!(budget.reserve(false).resize(1).is_err());
    active.resize(50).unwrap();
    budget.reserve(true).resize(10).unwrap();
    assert!(active.resize(61).is_err());
    drop(active);
    budget.reserve(false).resize(90).unwrap();
}
