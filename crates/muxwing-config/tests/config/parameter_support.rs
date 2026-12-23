use super::*;
use muxwing_core::{
    domain::DeploymentId,
    providers::{AdapterError, OpenAiRequest, Operation},
};
use serde_json::json;

#[test]
fn verified_parameter_support_hot_updates_are_pinned_and_reject_invalid_profiles() {
    let (mut config, _token) = fixture();
    let id = DeploymentId("mock-chat".into());
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let old = store.snapshot();
    config.deployments.get_mut(&id).unwrap().parameter_support =
        serde_json::from_value(json!({"reasoning_efforts":["low","medium","high"]})).unwrap();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    assert!(old.config.deployments[&id].parameter_support.is_empty());
    let current = store.snapshot();
    assert!(!current.config.deployments[&id].parameter_support.is_empty());
    for profile in [
        json!({"reasoning_efforts":[]}),
        json!({"reasoning_efforts":["low","low"]}),
        json!({"reasoning_efforts":["invalid"]}),
        json!({"reasoning_efforrts":["low"]}),
    ] {
        let mut value = serde_json::to_value(&config).unwrap();
        value["deployments"]["mock-chat"]["parameter_support"] = profile;
        assert!(
            store
                .replace_yaml(&serde_yaml_ng::to_string(&value).unwrap(), &compiler)
                .is_err()
        );
        assert!(std::sync::Arc::ptr_eq(&current, &store.snapshot()));
    }
    config.deployments.get_mut(&id).unwrap().defaults =
        serde_json::from_value(json!({"chat":{"reasoning_effort":"none"}})).unwrap();
    assert!(Snapshot::compile(config, &compiler).is_err());
}

#[test]
fn unsupported_effort_is_not_rewritten_and_absent_null_and_extensions_are_preserved() {
    let support: muxwing_config::ParameterSupport =
        serde_json::from_value(json!({"reasoning_efforts":["low"]})).unwrap();
    for (op, field, value) in [
        (Operation::Chat, "reasoning_effort", json!("none")),
        (
            Operation::Responses,
            "reasoning",
            json!({"effort":"none","summary":"auto","future":{"a":1}}),
        ),
    ] {
        let request: OpenAiRequest =
            serde_json::from_value(json!({"model":"m",field:value})).unwrap();
        let before = serde_json::to_value(&request).unwrap();
        assert!(matches!(
            support.validate_request(op, &request),
            Err(AdapterError::UnsupportedParameter(_))
        ));
        assert_eq!(serde_json::to_value(&request).unwrap(), before);
        assert!(
            muxwing_config::ParameterSupport::default()
                .validate_request(op, &request)
                .is_ok()
        );
    }
    for value in [
        json!({}),
        json!({"reasoning_effort":null,"reasoning":null}),
        json!({"reasoning_effort":"low","reasoning":{"effort":"low","summary":"auto"}}),
        json!({"reasoning":{"summary":"auto","future":true}}),
    ] {
        let mut body = value;
        body["model"] = json!("m");
        let request: OpenAiRequest = serde_json::from_value(body).unwrap();
        support.validate_request(Operation::Chat, &request).unwrap();
        support
            .validate_request(Operation::Responses, &request)
            .unwrap();
    }
}

#[test]
fn token_and_sampling_limits_skip_targets_without_clamping_explicit_input() {
    let support:muxwing_config::ParameterSupport=serde_json::from_value(json!({"max_output_tokens":1024,"sampling":{"temperature":{"min":1,"max":1},"top_p":{"min":0.1,"max":0.9}}})).unwrap();
    for (operation, token) in [
        (Operation::Chat, "max_tokens"),
        (Operation::Chat, "max_completion_tokens"),
        (Operation::Responses, "max_output_tokens"),
    ] {
        for (fields, ok) in [
            (json!({token:1024,"temperature":1,"top_p":0.9}), true),
            (json!({token:1025}), false),
            (json!({"temperature":0}), false),
            (json!({"top_p":1}), false),
            (json!({token:null,"temperature":null,"top_p":null}), true),
            (json!({}), true),
        ] {
            let mut original = fields;
            original["model"] = json!("logical");
            let request: OpenAiRequest = serde_json::from_value(original.clone()).unwrap();
            let result = support.validate_request(operation, &request);
            if ok {
                result.unwrap();
            } else {
                assert!(matches!(result, Err(AdapterError::UnsupportedParameter(_))));
            }
            assert_eq!(serde_json::to_value(request).unwrap(), original);
        }
    }
    let request: OpenAiRequest =
        serde_json::from_value(json!({"model":"images","max_tokens":4096,"temperature":0}))
            .unwrap();
    support
        .validate_request(Operation::ImageGenerations, &request)
        .unwrap();
}

#[test]
fn invalid_sampling_ranges_and_token_defaults_cannot_replace_current_config() {
    let (mut config, _token) = fixture();
    let compiler = muxwing_config::ConfigCompiler::default();
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let old = store.snapshot();
    for profile in [
        json!({"max_output_tokens":0}),
        json!({"sampling":{"temperature":{"min":2,"max":1}}}),
        json!({"sampling":{"top_p":{"min":0,"max":2}}}),
        json!({"sampling":{"presence_penalty":{"min":-3,"max":1}}}),
        json!({"sampling":{"temperature":{"min":0}}}),
        json!({"sampling":{"randomness":{"min":0,"max":1}}}),
    ] {
        let mut value = serde_json::to_value(&config).unwrap();
        value["deployments"]["mock-chat"]["parameter_support"] = profile;
        assert!(
            store
                .replace_yaml(&serde_yaml_ng::to_string(&value).unwrap(), &compiler)
                .is_err()
        );
        assert!(std::sync::Arc::ptr_eq(&old, &store.snapshot()));
    }
    let deployment = config
        .deployments
        .get_mut(&DeploymentId("mock-chat".into()))
        .unwrap();
    deployment.parameter_support =
        serde_json::from_value(json!({"max_output_tokens":1024})).unwrap();
    deployment.defaults = serde_json::from_value(json!({"chat":{"max_tokens":2048}})).unwrap();
    assert!(Snapshot::compile(config, &compiler).is_err());
}
