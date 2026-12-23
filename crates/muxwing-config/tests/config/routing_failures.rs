use super::*;
use muxwing_config::routing::CompiledErrorAction;
use muxwing_core::providers::UpstreamErrorFacts;

fn rule() -> Value {
    json!({"id":"scene", "when":{"kind":{"eq":"a"}},
        "select":{"family":{"in":["one","two"]}},
        "normal_select":{"family":{"eq":"one"}},
        "on_error":[{"id":"compat","when":{"source":{"family":{"eq":"one"}},"status":400,"code":"reference_limit"},
            "action":{"type":"fallback","select":{"family":{"eq":"two"}},"on_exhausted":"return_error"}}]})
}
fn configured(rule: Value) -> Config {
    let mut config = config();
    let mut other = config.deployments[&DeploymentId("mock-chat".into())].clone();
    other.labels.insert("family".into(), "forbidden".into());
    config
        .deployments
        .insert(DeploymentId("outside".into()), other);
    let model = config.models.get_mut("agent-default").unwrap();
    model.deployments.push(DeploymentId("outside".into()));
    model.routing =
        Some(serde_json::from_value(json!({"unmatched":"default","rules":[rule]})).unwrap());
    config
}
fn compile(rule: Value) -> anyhow::Result<Snapshot> {
    Snapshot::compile(configured(rule), &muxwing_config::ConfigCompiler::default())
}

fn ordinary_rule() -> Value {
    json!({"id":"model-400","when":{"source":{"family":{"eq":"one"}},"status":400},
        "action":{"type":"fallback","select":{"family":{"eq":"two"}},
            "on_exhausted":"use_default","allow_request_errors":true}})
}

#[test]
fn model_error_routes_require_no_labels_and_preserve_explicit_boundaries() {
    let mut config = config();
    config.models.get_mut("agent-default").unwrap().on_error =
        serde_json::from_value(json!([ordinary_rule()])).unwrap();
    let compiler = muxwing_config::ConfigCompiler::default();
    let snapshot = Snapshot::compile(config.clone(), &compiler).unwrap();
    let mut req: OpenAiRequest = serde_json::from_value(json!({"model":"agent-default"})).unwrap();
    snapshot.apply_route(&mut req).unwrap();
    let facts = UpstreamErrorFacts::default();
    let matched = snapshot
        .error_route(
            req.route_plan.as_deref(),
            &DeploymentId("mock-chat".into()),
            400,
            &facts,
        )
        .unwrap();
    assert!(matched.allows_request_errors());
    assert!(
        snapshot
            .error_route(
                req.route_plan.as_deref(),
                &DeploymentId("second".into()),
                400,
                &facts
            )
            .is_none()
    );
    assert!(
        snapshot
            .error_route(
                req.route_plan.as_deref(),
                &DeploymentId("mock-chat".into()),
                503,
                &facts
            )
            .is_none()
    );

    let mut labeled = request(json!({"kind":"a","region":"eu"}));
    snapshot.apply_route(&mut labeled).unwrap();
    let pinned = labeled.route_plan.clone().unwrap();
    snapshot.apply_route(&mut labeled).unwrap();
    assert!(std::sync::Arc::ptr_eq(
        &pinned,
        labeled.route_plan.as_ref().unwrap()
    ));
    assert!(
        snapshot
            .error_route(
                Some(&pinned),
                &DeploymentId("mock-chat".into()),
                400,
                &facts
            )
            .is_none()
    );

    config.models.get_mut("agent-default").unwrap().routing = None;
    let snapshot = Snapshot::compile(config, &compiler).unwrap();
    let mut req: OpenAiRequest = serde_json::from_value(json!({"model":"agent-default"})).unwrap();
    snapshot.apply_route(&mut req).unwrap();
    assert!(
        snapshot
            .error_route(
                req.route_plan.as_deref(),
                &DeploymentId("mock-chat".into()),
                400,
                &facts
            )
            .is_some()
    );
    assert_eq!(
        snapshot.apply_route(&mut request(json!({"kind":"a"}))),
        Err(RoutePlanError::UnsupportedModel)
    );
}

#[test]
fn broad_request_error_override_requires_explicit_source_status_and_opt_in() {
    for missing in ["source", "status", "opt_in"] {
        let mut config = config();
        let mut rule = ordinary_rule();
        if missing == "opt_in" {
            rule["action"]["allow_request_errors"] = json!(false);
        } else {
            rule["when"].as_object_mut().unwrap().remove(missing);
            rule["when"]["code"] = json!("reference_limit");
        }
        config.models.get_mut("agent-default").unwrap().on_error =
            serde_json::from_value(json!([rule])).unwrap();
        assert!(
            Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).is_err(),
            "{missing}"
        );
    }
}

#[test]
fn model_account_weight_overrides_reject_zero_and_unused_accounts() {
    for (account, weight) in [("mock-account", 0), ("unused", 9)] {
        let mut config = config();
        config
            .models
            .get_mut("agent-default")
            .unwrap()
            .account_weights
            .insert(muxwing_core::domain::AccountId(account.into()), weight);
        assert!(Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).is_err());
    }
}

#[test]
fn priority_budgets_accept_yaml_keys_emitted_by_json_config_patches() {
    let retry: muxwing_config::Retry =
        serde_yaml_ng::from_str("max_attempts: 3\npriority_max_attempts:\n  '0': 2\n  '10': 1\n")
            .unwrap();
    assert_eq!(retry.priority_max_attempts, [(0, 2), (10, 1)].into());
    for keys in [
        "{0: 1, '0': 2}",
        "{'-1': 1}",
        "{'x': 1}",
        "{'4294967296': 1}",
    ] {
        assert!(
            serde_yaml_ng::from_str::<muxwing_config::Retry>(&format!(
                "priority_max_attempts: {keys}"
            ))
            .is_err()
        );
    }
}

#[test]
fn normal_and_conditional_targets_remain_inside_the_original_hard_boundary() {
    let snapshot = compile(rule()).unwrap();
    let mut request = request(json!({"kind":"a"}));
    snapshot.apply_route(&mut request).unwrap();
    let plan = request.route_plan.as_deref().unwrap();
    assert_eq!(plan.deployments.len(), 2);
    assert_eq!(
        plan.normal_deployments
            .as_ref()
            .unwrap()
            .iter()
            .map(|id| id.0.as_str())
            .collect::<Vec<_>>(),
        ["mock-chat"]
    );
    let facts = UpstreamErrorFacts {
        code: Some("reference_limit".into()),
        ..Default::default()
    };
    let matched = snapshot
        .error_route(Some(plan), &DeploymentId("mock-chat".into()), 400, &facts)
        .unwrap();
    assert!(
        matches!(&matched.action, CompiledErrorAction::Fallback { deployments, .. } if deployments == &[DeploymentId("second".into())].into())
    );
    assert!(
        snapshot
            .error_route(Some(plan), &DeploymentId("second".into()), 400, &facts)
            .is_none()
    );
    assert!(
        snapshot
            .error_route(Some(plan), &DeploymentId("mock-chat".into()), 503, &facts)
            .is_none()
    );
    assert!(
        snapshot
            .error_route(
                Some(plan),
                &DeploymentId("mock-chat".into()),
                400,
                &UpstreamErrorFacts::default()
            )
            .is_none()
    );
}

#[test]
fn invalid_error_routes_are_rejected_instead_of_silently_broadening_the_pool() {
    for (pointer, value) in [
        ("/normal_select", json!({})),
        ("/normal_select/family/eq", json!("forbidden")),
        ("/on_error/0/action/select/family/eq", json!("forbidden")),
        ("/on_error/0/action/select/family/eq", json!("absent")),
        ("/on_error/0/when/code", Value::Null),
        ("/on_error/0/when/status", json!(200)),
        ("/on_error/0/when/code", json!("x".repeat(257))),
    ] {
        let mut input = rule();
        *input.pointer_mut(pointer).unwrap() = value;
        assert!(compile(input).is_err(), "{pointer}");
    }
    let mut input = rule();
    let repeated = input["on_error"][0].clone();
    input["on_error"].as_array_mut().unwrap().push(repeated);
    assert!(compile(input).is_err());
}

#[test]
fn first_error_rule_wins_and_explicit_stop_is_not_merged_with_later_fallbacks() {
    let mut input = rule();
    input["on_error"].as_array_mut().unwrap().insert(
        0,
        json!({"id":"stop","when":{"status":400},"action":{"type":"return_error"}}),
    );
    let snapshot = compile(input).unwrap();
    let mut req = request(json!({"kind":"a"}));
    snapshot.apply_route(&mut req).unwrap();
    let facts = UpstreamErrorFacts {
        code: Some("reference_limit".into()),
        ..Default::default()
    };
    let matched = snapshot
        .error_route(
            req.route_plan.as_deref(),
            &DeploymentId("mock-chat".into()),
            400,
            &facts,
        )
        .unwrap();
    assert_eq!(matched.id, "stop");
    assert!(matches!(matched.action, CompiledErrorAction::ReturnError));
}

#[test]
fn error_route_hot_updates_pin_inflight_rules_and_reject_invalid_replacements() {
    let compiler = muxwing_config::ConfigCompiler::default();
    let mut config = configured(rule());
    let store = ConfigStore::new(Snapshot::compile(config.clone(), &compiler).unwrap());
    let pinned = store.snapshot();
    let mut req = request(json!({"kind":"a"}));
    pinned.apply_route(&mut req).unwrap();
    let mut changed = rule();
    changed["on_error"][0]["when"]["code"] = json!("new_limit");
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .routing
        .as_mut()
        .unwrap()
        .rules[0] = serde_json::from_value(changed).unwrap();
    store
        .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
        .unwrap();
    let facts = UpstreamErrorFacts {
        code: Some("reference_limit".into()),
        ..Default::default()
    };
    let source = DeploymentId("mock-chat".into());
    assert!(
        pinned
            .error_route(req.route_plan.as_deref(), &source, 400, &facts)
            .is_some()
    );
    assert!(
        store
            .snapshot()
            .error_route(req.route_plan.as_deref(), &source, 400, &facts)
            .is_none()
    );
    let accepted = store.snapshot();
    config
        .models
        .get_mut("agent-default")
        .unwrap()
        .routing
        .as_mut()
        .unwrap()
        .rules[0]
        .normal_select =
        Some(serde_json::from_value(json!({"family":{"eq":"forbidden"}})).unwrap());
    assert!(
        store
            .replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &compiler)
            .is_err()
    );
    assert!(std::sync::Arc::ptr_eq(&accepted, &store.snapshot()));
}
