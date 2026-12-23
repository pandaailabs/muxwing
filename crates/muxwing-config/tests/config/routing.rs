use super::*;
use muxwing_config::routing::RoutePlanError;
use muxwing_core::{domain::DeploymentId, providers::OpenAiRequest};
use serde_json::{Value, json};

#[path = "routing_failures.rs"]
mod failures;

fn config() -> Config {
    let (mut config, _) = fixture();
    config.callers[0].token = SecretRef::Inline("test-key".into());
    for account in config.accounts.values_mut() {
        account.credential = SecretRef::Inline("test-key".into());
    }
    let first = config
        .deployments
        .get_mut(&DeploymentId("mock-chat".into()))
        .unwrap();
    first.labels = [
        ("family".into(), "one".into()),
        ("region".into(), "eu".into()),
    ]
    .into();
    let mut second = first.clone();
    second.labels.insert("family".into(), "two".into());
    config
        .deployments
        .insert(DeploymentId("second".into()), second);
    let group = config.models.get_mut("agent-default").unwrap();
    group.deployments.push(DeploymentId("second".into()));
    group.routing = Some(serde_json::from_value(json!({"unmatched":"reject","rules":[
        {"id":"regional","when":{"kind":{"eq":"a"},"region":{"in":["eu"]}},"select":{"family":{"eq":"one"}}},
        {"id":"any-region","when":{"kind":{"in":["a","b"]},"region":{"exists":true}},"select":{"family":{"eq":"two"}}},
        {"id":"without-region","when":{"kind":{"eq":"b"},"region":{"exists":false}},"select":{"family":{"exists":true}}}
    ]})).unwrap());
    config.routing = serde_json::from_value(json!({"labels":{
        "kind":{"values":["a","b","c"]},"region":{"values":["eu","us"]}
    }}))
    .unwrap();
    config
}
fn request(labels: Value) -> OpenAiRequest {
    serde_json::from_value(json!({"model":"agent-default","muxwing":{"routing":{"labels":labels},"video":{"watermark":false},"media":{"upload_to_storage":true}}})).unwrap()
}

#[test]
fn rules_are_ordered_and_conjunctive_without_hardcoded_business_values() {
    let snapshot = Snapshot::compile(config(), &muxwing_config::ConfigCompiler::default()).unwrap();
    for (labels, rule, allowed) in [
        (
            json!({"kind":"a","region":"eu"}),
            "regional",
            vec!["mock-chat"],
        ),
        (
            json!({"kind":"a","region":"us"}),
            "any-region",
            vec!["second"],
        ),
        (
            json!({"kind":"b"}),
            "without-region",
            vec!["mock-chat", "second"],
        ),
    ] {
        let mut request = request(labels);
        snapshot.apply_route(&mut request).unwrap();
        assert!(request.muxwing.routing.is_none());
        assert!(request.muxwing.video.is_some() && request.muxwing.media.is_some());
        let plan = request.route_plan.as_ref().unwrap();
        assert_eq!(plan.rule_id.as_deref(), Some(rule));
        assert_eq!(
            plan.deployments
                .iter()
                .map(|id| id.0.as_str())
                .collect::<Vec<_>>(),
            allowed
        );
        assert_eq!(
            serde_json::to_value(&request).unwrap(),
            json!({"model":"agent-default"})
        );
        assert!(std::sync::Arc::ptr_eq(
            plan,
            request
                .requirements(Operation::Chat)
                .route_plan
                .as_ref()
                .unwrap()
        ));
    }
}

#[test]
fn invalid_explicit_labels_are_never_treated_as_absent() {
    let snapshot = Snapshot::compile(config(), &muxwing_config::ConfigCompiler::default()).unwrap();
    for raw in [
        "null",
        "[]",
        "{}",
        r#"{"labels":{}}"#,
        r#"{"labels":null}"#,
        r#"{"labels":{"kind":1}}"#,
        r#"{"labels":{"kind":"a","kind":"b"}}"#,
        r#"{"labels":{"kind":"a"},"unknown":true}"#,
        r#"{"labels":{"kind":"a"},"labels":{"kind":"b"}}"#,
    ] {
        let mut request: OpenAiRequest = serde_json::from_str(&format!(
            r#"{{"model":"agent-default","muxwing":{{"routing":{raw}}}}}"#
        ))
        .unwrap();
        assert_eq!(
            snapshot.apply_route(&mut request),
            Err(RoutePlanError::InvalidLabels),
            "{raw}"
        );
    }
    for labels in [
        json!({"unknown":"a"}),
        json!({"kind":"A"}),
        json!({"kind":"none"}),
    ] {
        assert_eq!(
            snapshot.apply_route(&mut request(labels)),
            Err(RoutePlanError::UnknownLabel)
        );
    }
    assert_eq!(
        snapshot.apply_route(&mut request(json!({"kind":"c"}))),
        Err(RoutePlanError::NoMatchingRule)
    );
    for labels in [
        json!({"kind":"x".repeat(129)}),
        json!({"kind":" a"}),
        json!({"kind":"a\n"}),
    ] {
        assert_eq!(
            snapshot.apply_route(&mut request(labels)),
            Err(RoutePlanError::InvalidLabels)
        );
    }
}

#[test]
fn absent_labels_preserve_legacy_and_unmatched_default_is_explicit() {
    let mut config = config();
    let compiler = muxwing_config::ConfigCompiler::default();
    let snapshot = Snapshot::compile(config.clone(), &compiler).unwrap();
    let mut plain: OpenAiRequest =
        serde_json::from_value(json!({"model":"agent-default"})).unwrap();
    snapshot.apply_route(&mut plain).unwrap();
    assert!(plain.route_plan.is_none());
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .routing
        .as_mut()
        .unwrap()
        .unmatched = muxwing_config::routing::Unmatched::Default;
    let snapshot = Snapshot::compile(config.clone(), &compiler).unwrap();
    let mut explicit = request(json!({"kind":"c"}));
    snapshot.apply_route(&mut explicit).unwrap();
    assert_eq!(explicit.route_plan.as_ref().unwrap().deployments.len(), 2);
    assert!(explicit.route_plan.as_ref().unwrap().rule_id.is_none());
    config.models.get_mut("agent-default").unwrap().routing = None;
    let snapshot = Snapshot::compile(config, &compiler).unwrap();
    assert_eq!(
        snapshot.apply_route(&mut request(json!({"kind":"a"}))),
        Err(RoutePlanError::UnsupportedModel)
    );
}

#[test]
fn yaml_roundtrip_and_atomic_hot_updates_keep_inflight_plan_pinned() {
    let mut config = config();
    let compiler = muxwing_config::ConfigCompiler::default();
    let yaml = serde_yaml_ng::to_string(&config).unwrap();
    assert!(!yaml.contains("!Eq"));
    let config_copy = serde_yaml_ng::from_str(&yaml).unwrap();
    let store = ConfigStore::new(Snapshot::compile(config_copy, &compiler).unwrap());
    let old = store.snapshot();
    let mut inflight = request(json!({"kind":"a","region":"eu"}));
    old.apply_route(&mut inflight).unwrap();
    config.revision = "routing-next".into();
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .routing
        .as_mut()
        .unwrap()
        .rules[0]
        .select = serde_json::from_value(json!({"family":{"eq":"two"}})).unwrap();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    let mut next = request(json!({"kind":"a","region":"eu"}));
    store.snapshot().apply_route(&mut next).unwrap();
    assert!(
        next.route_plan
            .unwrap()
            .deployments
            .contains(&DeploymentId("second".into()))
    );
    assert!(
        inflight
            .route_plan
            .as_ref()
            .unwrap()
            .deployments
            .contains(&DeploymentId("mock-chat".into()))
    );
    assert_eq!(
        inflight.route_plan.as_ref().unwrap().revision,
        old.config.revision
    );
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .routing
        .as_mut()
        .unwrap()
        .rules[0]
        .select = serde_json::from_value(json!({"family":{"eq":"missing"}})).unwrap();
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
            .is_err()
    );
    assert_eq!(store.snapshot().config.revision, "routing-next");
}

#[test]
fn selectors_cannot_escape_model_and_invalid_config_fails_before_publication() {
    let baseline = serde_json::to_value(config()).unwrap();
    for (pointer, invalid) in [
        (
            "/models/agent-default/routing/rules/0/select/family",
            json!({"eq":"absent"}),
        ),
        (
            "/models/agent-default/routing/rules/0/when/kind",
            json!({"eq":"invalid"}),
        ),
        (
            "/models/agent-default/routing/rules/0/when/unknown",
            json!({"exists":true}),
        ),
        (
            "/models/agent-default/routing/rules/0/select/family",
            json!({"in":[]}),
        ),
        (
            "/models/agent-default/routing/rules/0/select/family",
            json!({"eq":"one","exists":true}),
        ),
        (
            "/models/agent-default/routing/rules/1/id",
            json!("regional"),
        ),
        ("/routing/labels/kind/values", json!([])),
    ] {
        let mut value = baseline.clone();
        if let Some(slot) = value.pointer_mut(pointer) {
            *slot = invalid;
        } else {
            value["models"]["agent-default"]["routing"]["rules"][0]["when"]["unknown"] = invalid;
        }
        let outcome = serde_json::from_value::<Config>(value)
            .map_err(anyhow::Error::from)
            .and_then(|config| {
                Snapshot::compile(config, &muxwing_config::ConfigCompiler::default())
            });
        assert!(outcome.is_err(), "{pointer}");
    }
    let mut restricted = config();
    restricted
        .models
        .get_mut("agent-default")
        .unwrap()
        .deployments
        .truncate(1);
    assert!(Snapshot::compile(restricted, &muxwing_config::ConfigCompiler::default()).is_err());
}
