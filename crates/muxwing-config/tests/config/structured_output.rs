use super::*;
use muxwing_core::domain::DeploymentId;
use serde_json::json;

#[test]
fn structured_output_hot_updates_are_opt_in_pinned_and_reject_invalid_settings() {
    let (mut config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let id = DeploymentId("mock-chat".into());
    let pinned = store.snapshot();
    assert!(
        serde_json::to_value(&config).unwrap()["deployments"]["mock-chat"]
            .get("structured_output")
            .is_none()
    );
    config.deployments.get_mut(&id).unwrap().structured_output =
        serde_json::from_value(json!({"reasoning_effort":"none"})).unwrap();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    assert!(pinned.config.deployments[&id].structured_output.is_empty());
    assert!(
        !store.snapshot().config.deployments[&id]
            .structured_output
            .is_empty()
    );
    let valid = store.snapshot();
    let mut invalid = serde_json::to_value(&config).unwrap();
    invalid["deployments"]["mock-chat"]["structured_output"]["reasoning_effort"] = json!("invalid");
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&invalid).unwrap(), &compiler)
            .is_err()
    );
    assert!(std::sync::Arc::ptr_eq(&valid, &store.snapshot()));
    config.deployments.get_mut(&id).unwrap().structured_output = Default::default();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    assert!(
        store.snapshot().config.deployments[&id]
            .structured_output
            .is_empty()
    );
    assert!(!valid.config.deployments[&id].structured_output.is_empty());
}
