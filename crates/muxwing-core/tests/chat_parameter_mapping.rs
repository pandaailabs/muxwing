use muxwing_core::providers::{AdapterError, ChatParameterMapping, OpenAiRequest};
use serde_json::{Value, json};
use std::borrow::Cow;

fn mapping(value: Value) -> ChatParameterMapping {
    let profile: ChatParameterMapping = serde_json::from_value(value).unwrap();
    profile.validate().unwrap();
    profile
}

fn request(value: Value) -> OpenAiRequest {
    serde_json::from_value(value).unwrap()
}

#[test]
fn controls_are_projected_without_copying_or_changing_business_payload() {
    let input = json!({"model":"logical", "reasoning_effort":"high", "max_completion_tokens":4096,
        "messages":[{"role":"user","content":"x".repeat(200_000)}],
        "response_format":{"type":"json_schema","json_schema":{"name":"answer","strict":true,"schema":{"type":"object"}}},
        "tools":[{"type":"function","function":{"name":"lookup"}}],"parallel_tool_calls":false,
        "temperature":0.25,"top_p":0.9,"vendor_extension":{"opaque":true}});
    let original = request(input.clone());
    let profile = mapping(json!({"token_limit":"max_tokens", "reasoning":{
        "effort_field":"reasoning_effort", "enabled_field":"reasoning.enabled", "values":{"low":20,"high":80}}}));
    let fields = profile.fields(&original).unwrap();
    for key in ["messages", "response_format", "tools", "vendor_extension"] {
        assert!(matches!(fields[key], Cow::Borrowed(_)));
        assert!(std::ptr::eq(
            fields[key].as_ref(),
            original.fields[key].as_ref()
        ));
    }
    let actual = serde_json::to_value(fields).unwrap();
    assert_eq!(actual["reasoning_effort"], 80);
    assert_eq!(actual["reasoning"]["enabled"], true);
    assert_eq!(actual["max_tokens"], 4096);
    assert!(actual.get("max_completion_tokens").is_none());
    for key in [
        "messages",
        "response_format",
        "tools",
        "parallel_tool_calls",
        "temperature",
        "top_p",
        "vendor_extension",
    ] {
        assert_eq!(actual[key], input[key]);
    }
    assert_eq!(serde_json::to_value(&original).unwrap(), input);
    // The next target uses its own dialect, never the previous numeric projection.
    let next =
        mapping(json!({"reasoning":{"effort_field":"reasoning.effort","values":{"high":"high"}}}));
    let next = serde_json::to_value(next.fields(&original).unwrap()).unwrap();
    assert_eq!(next["reasoning"]["effort"], "high");
    assert!(next.get("reasoning_effort").is_none());
    assert_eq!(next["max_completion_tokens"], 4096);
}

#[test]
fn none_is_explicitly_disabled_but_absent_or_null_does_not_change_defaults() {
    for (field, expected) in [
        ("reasoning.enabled", json!({"reasoning":{"enabled":false}})),
        ("enable_thinking", json!({"enable_thinking":false})),
        (
            "chat_template_kwargs.enable_thinking",
            json!({"chat_template_kwargs":{"enable_thinking":false}}),
        ),
        ("thinking.type", json!({"thinking":{"type":"disabled"}})),
    ] {
        let profile = mapping(json!({"reasoning":{"enabled_field":field}}));
        assert_eq!(
            serde_json::to_value(
                profile
                    .fields(&request(json!({"model":"a","reasoning_effort":"none"})))
                    .unwrap()
            )
            .unwrap(),
            expected
        );
        for absent in [
            json!({"model":"a"}),
            json!({"model":"a","reasoning_effort":null}),
        ] {
            assert_eq!(
                serde_json::to_value(profile.fields(&request(absent)).unwrap()).unwrap(),
                json!({})
            );
        }
        assert!(matches!(
            profile.fields(&request(json!({"model":"a","reasoning_effort":"low"}))),
            Err(AdapterError::UnsupportedParameter(_))
        ));
    }
}

#[test]
fn nested_controls_preserve_siblings_and_reject_conflicting_explicit_values() {
    let profile = mapping(
        json!({"reasoning":{"effort_field":"chat_template_kwargs.reasoning_effort","enabled_field":"chat_template_kwargs.enable_thinking","values":{"high":"high"}}}),
    );
    let input = request(
        json!({"model":"a","reasoning_effort":"high","chat_template_kwargs":{"enable_thinking":true,"opaque":"kept"}}),
    );
    assert_eq!(
        serde_json::to_value(profile.fields(&input).unwrap()).unwrap()["chat_template_kwargs"],
        json!({"enable_thinking":true,"reasoning_effort":"high","opaque":"kept"})
    );
    for native in [
        json!({"enable_thinking":false}),
        json!({"reasoning_effort":"low"}),
        json!(true),
        json!({"opaque":"x".repeat(5000)}),
    ] {
        assert!(matches!(
            profile.fields(&request(
                json!({"model":"a","reasoning_effort":"high","chat_template_kwargs":native})
            )),
            Err(AdapterError::UnsupportedParameter(_))
        ));
    }
    assert!(matches!(profile.fields(&request(json!({"model":"a","reasoning_effort":"none","chat_template_kwargs":{"reasoning_effort":"high"}}))), Err(AdapterError::UnsupportedParameter(_))));
    assert_eq!(serde_json::to_value(profile.fields(&request(json!({"model":"a","reasoning_effort":"none","chat_template_kwargs":{"reasoning_effort":"none","opaque":true}}))).unwrap()).unwrap()["chat_template_kwargs"],json!({"enable_thinking":false,"reasoning_effort":"none","opaque":true}));
}

#[test]
fn token_alias_conversion_preserves_budget_and_rejects_invalid_input() {
    for (field, other) in [
        ("max_tokens", "max_completion_tokens"),
        ("max_completion_tokens", "max_tokens"),
    ] {
        let profile = mapping(json!({"token_limit":field}));
        for budget in [1, 4096, i64::MAX] {
            let input = request(json!({"model":"a",other:budget,field:null}));
            let actual = serde_json::to_value(profile.fields(&input).unwrap()).unwrap();
            assert_eq!(actual[field], budget);
            assert!(actual.get(other).is_none());
        }
        for invalid in [
            json!({"max_tokens":1,"max_completion_tokens":1}),
            json!({"max_tokens":0}),
            json!({"max_completion_tokens":1.5}),
        ] {
            let mut input = invalid;
            input["model"] = json!("a");
            assert!(matches!(
                profile.fields(&request(input)),
                Err(AdapterError::InvalidRequest)
            ));
        }
    }
}

#[test]
fn malformed_profiles_cannot_publish_silent_or_unbounded_conversions() {
    for invalid in [
        json!({"reasoning":{"effort_field":"reasoning_effort","values":{"none":1}}}),
        json!({"reasoning":{"effort_field":"reasoning_effort","values":{"none":"minimal"}}}),
        json!({"reasoning":{"effort_field":"reasoning_effort","values":{"low":"none"}}}),
        json!({"reasoning":{}}),
        json!({"reasoning":{"effort_field":"reasoning_effort"}}),
        json!({"reasoning":{"enabled_field":"reasoning.enabled","values":{"high":90}}}),
        json!({"reasoning":{"enabled_field":"reasoning.enabled","effort_field":"reasoning_effort","values":{"none":1}}}),
        json!({"reasoning":{"effort_field":"reasoning_effort","values":{"low":0}}}),
        json!({"reasoning":{"effort_field":"reasoning_effort","values":{"low":65537}}}),
        json!({"reasoning":{"effort_field":"reasoning_effort","values":{"low":""}}}),
    ] {
        assert!(
            serde_json::from_value::<ChatParameterMapping>(invalid)
                .unwrap()
                .validate()
                .is_err()
        );
    }
    for invalid in [
        json!({"token_limit":"messages"}),
        json!({"reasoning":{"effort_field":"tools"}}),
        json!({"reasoning":{"effort_field":"reasoning_effort","values":{"ultra":"high"}}}),
    ] {
        assert!(serde_json::from_value::<ChatParameterMapping>(invalid).is_err());
    }
}
