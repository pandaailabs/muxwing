use super::*;
use muxwing_core::{domain::DeploymentId, providers::OpenAiRequest};
use serde_json::json;

#[test]
fn mapping_hot_update_is_atomic_pinned_and_retains_last_valid_configuration() {
    let (mut config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    let id = DeploymentId("mock-chat".into());
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let original = store.snapshot();
    config.revision = "mapping-v1".into();
    config.deployments.get_mut(&id).unwrap().chat_parameters = serde_json::from_value(
        json!({"token_limit":"max_tokens","reasoning":{"enabled_field":"reasoning.enabled"}}),
    )
    .unwrap();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    let pinned = store.snapshot();
    config.revision = "mapping-v2".into();
    config.deployments.get_mut(&id).unwrap().chat_parameters=serde_json::from_value(json!({"token_limit":"max_completion_tokens","reasoning":{"enabled_field":"enable_thinking"}})).unwrap();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    let current = store.snapshot();
    let request: OpenAiRequest = serde_json::from_value(
        json!({"model":"agent-default","reasoning_effort":"none","max_completion_tokens":64}),
    )
    .unwrap();
    for (snapshot, expected) in [
        (
            original,
            json!({"reasoning_effort":"none","max_completion_tokens":64}),
        ),
        (
            pinned,
            json!({"reasoning":{"enabled":false},"max_tokens":64}),
        ),
        (
            current.clone(),
            json!({"enable_thinking":false,"max_completion_tokens":64}),
        ),
    ] {
        assert_eq!(
            serde_json::to_value(
                snapshot.config.deployments[&id]
                    .chat_parameters
                    .fields(&request)
                    .unwrap()
            )
            .unwrap(),
            expected
        );
    }
    for invalid in [
        json!({"token_limit":"output"}),
        json!({"reasoning":{"effort_field":"reasoning_effort","values":{}}}),
        json!({"reasoning":{"effort_field":"reasoning_effort","values":{"low":0}}}),
        json!({"reasoning":{"enabled_field":"enable_thinking","values":{"none":"none"}}}),
    ] {
        let mut value = serde_json::to_value(&config).unwrap();
        value["deployments"]["mock-chat"]["chat_parameters"] = invalid;
        assert!(
            store
                .replace_yaml(&serde_yaml_ng::to_string(&value).unwrap(), &compiler)
                .is_err()
        );
        assert!(std::sync::Arc::ptr_eq(&current, &store.snapshot()));
    }
}

#[test]
fn mapping_requires_chat_capability_and_a_compatible_registered_adapter() {
    struct NoAdapters;
    impl muxwing_core::providers::AdapterResolver for NoAdapters {
        fn resolve(
            &self,
            _: muxwing_core::domain::ProviderKind,
            _: Operation,
        ) -> Option<&dyn muxwing_core::providers::ProviderAdapter> {
            None
        }
    }
    let (mut config, _token) = fixture();
    let id = DeploymentId("mock-chat".into());
    config.deployments.get_mut(&id).unwrap().chat_parameters =
        serde_json::from_value(json!({"token_limit":"max_tokens"})).unwrap();
    let compiler =
        muxwing_config::ConfigCompiler::default().with_adapters(std::sync::Arc::new(NoAdapters));
    let error = Snapshot::compile(config.clone(), &compiler).err().unwrap();
    assert!(
        error
            .to_string()
            .contains("adapter does not support chat_parameters"),
        "{error}"
    );
    config
        .deployments
        .get_mut(&id)
        .unwrap()
        .capabilities
        .remove(&muxwing_core::domain::Capability::Chat);
    let error = Snapshot::compile(config, &muxwing_config::ConfigCompiler::default())
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("requires chat capability"),
        "{error}"
    );
}
