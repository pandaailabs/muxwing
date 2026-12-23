use super::*;
use muxwing_config::{ConfigCompiler, Strategy, credentials::LocalCredentials};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

fn fixture(origin: &TcpListener, strategy: Strategy, backup: bool) -> GatewayComponents {
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut registry).unwrap();
    gateway_components(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(registry),
        |snapshot| {
            let config = &mut snapshot.config;
            for provider in config.providers.values_mut() {
                provider.kind = ProviderKind::OpenAi;
            }
            config.callers[0].token = SecretRef::Inline("test-key".into());
            for account in config.accounts.values_mut() {
                account.credential = SecretRef::Inline("test-key".into());
            }
            let template = config.deployments.values().next().unwrap().clone();
            config.deployments.clear();
            let mut ids = Vec::new();
            for (name, priority, family) in [
                ("allowed-main", 0, "a"),
                ("forbidden", 1, "b"),
                ("allowed-backup", 10, "a"),
            ] {
                if name == "allowed-backup" && !backup {
                    continue;
                }
                let mut deployment = template.clone();
                // Credentials/quota failures cool down the whole account. A
                // usable fallback therefore needs an independent account.
                let account = AccountId(format!("account-{name}"));
                config
                    .accounts
                    .insert(account.clone(), config.accounts[&template.account].clone());
                deployment.account = account;
                deployment.model = name.into();
                deployment.priority = priority;
                deployment.labels = [("family".into(), family.into())].into();
                let id = DeploymentId(name.into());
                config.deployments.insert(id.clone(), deployment);
                ids.push(id);
            }
            config.routing =
                serde_json::from_value(json!({"labels":{"kind":{"values":["selected","other"]}}}))
                    .unwrap();
            let group = config.models.get_mut("agent-default").unwrap();
            group.deployments = ids;
            group.strategy = strategy;
            group.retry.max_attempts = 3;
            group.retry.backoff_ms = 0;
            group.retry.total_timeout_ms = 1500;
            group.retry.replay_ambiguous_text = true;
            if strategy == Strategy::PriorityWeighted {
                group.retry.priority_max_attempts = [(0, 1), (1, 1)].into();
                if backup {
                    group.retry.priority_max_attempts.insert(10, 1);
                }
            }
            group.routing = Some(serde_json::from_value(json!({"unmatched":"reject","rules":[
            {"id":"restricted","when":{"kind":{"eq":"selected"}},"select":{"family":{"eq":"a"}}},
            {"id":"other","when":{"kind":{"eq":"other"}},"select":{"family":{"eq":"b"}}}
        ]})).unwrap());
            *snapshot = Snapshot::compile(config.clone(), &ConfigCompiler::default()).unwrap();
        },
    )
}

fn input() -> Value {
    json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],
        "muxwing":{"routing":{"labels":{"kind":"selected"}},"prefix_cache":false}})
}
async fn success(session: &mut Session) {
    fallback::reply(session,200,json!({"id":"ok","choices":[{"index":0,"message":{"role":"assistant","content":"MATCH"},"finish_reason":"stop"}]})).await;
}

#[tokio::test]
async fn explicit_image_processing_coexists_with_labels_and_is_reused_after_503() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, _, capacity) = fixture(&origin, Strategy::PriorityWeighted, true);
    let original = "https://bucket.oss-us-east-1.aliyuncs.com/reference.png";
    let unknown = "https://unrecognized.example/reference.png?sig=x%2fy";
    let mut input = input();
    input["muxwing"]["image_processing"] =
        json!({"max_long_edge":1024,"quality":85,"format":"auto"});
    input["messages"][0]["content"] = json!([
        {"type":"text","text":"Describe"},
        {"type":"image_url","image_url":{"url":original,"detail":"high"}},
        {"type":"image_url","image_url":{"url":unknown}}
    ]);
    let upstream = async {
        let (mut first, body) = fallback::receive(&origin).await;
        assert_eq!(body["model"], "allowed-main");
        assert!(body.get("muxwing").is_none());
        let references = body["messages"][0]["content"].clone();
        let processed = references[1]["image_url"]["url"].as_str().unwrap();
        assert!(processed.starts_with(original));
        let parsed = url::Url::parse(processed).unwrap();
        let process: Vec<_> = parsed
            .query_pairs()
            .filter(|(key, _)| key == "x-oss-process")
            .collect();
        assert_eq!(process.len(), 1);
        assert_eq!(
            process[0].1,
            "image/resize,m_lfit,w_1024,h_1024,limit_1/format,webp/quality,Q_85"
        );
        assert_eq!(references[1]["image_url"]["detail"], "high");
        assert_eq!(references[2]["image_url"]["url"], unknown);
        fallback::reply(
            &mut first,
            503,
            json!({"error":{"message":"temporarily unavailable"}}),
        )
        .await;
        first.shutdown().await;
        let (mut second, body) = fallback::receive(&origin).await;
        assert_eq!(body["model"], "allowed-backup");
        assert!(body.get("muxwing").is_none());
        assert_eq!(body["messages"][0]["content"], references);
        success(&mut second).await;
    };
    let (_, (status, _, body)) = timeout(Duration::from_secs(4), async {
        tokio::join!(
            upstream,
            request_body_ref(&gateway, "/v1/chat/completions", input)
        )
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(usage.events.lock().unwrap().len(), 4);
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(capacity.active(), 0);
}

#[tokio::test]
async fn http_failures_respect_label_pool_in_every_strategy_without_leaking_gateway_options() {
    for strategy in [
        Strategy::Priority,
        Strategy::PriorityWeighted,
        Strategy::Weighted,
        Strategy::LeastInflight,
    ] {
        for status in [401, 402, 403, 429, 500, 503, 504] {
            let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (gateway, usage, engine, _, capacity) = fixture(&origin, strategy, true);
            let upstream = async {
                let (mut first, body) = fallback::receive(&origin).await;
                assert_eq!(body["model"], "allowed-main");
                assert!(body.get("muxwing").is_none() && body.get("route_plan").is_none());
                fallback::reply(
                    &mut first,
                    status,
                    json!({"error":{"message":"unrecognized upstream failure"}}),
                )
                .await;
                first.shutdown().await;
                let (mut second, body) = fallback::receive(&origin).await;
                assert_eq!(body["model"], "allowed-backup");
                assert!(body.get("muxwing").is_none());
                success(&mut second).await;
            };
            let (_, (response_status, _, response)) = timeout(Duration::from_secs(4), async {
                tokio::join!(
                    upstream,
                    request_body_ref(&gateway, "/v1/chat/completions", input())
                )
            })
            .await
            .unwrap_or_else(|_| {
                panic!("routing timed out: strategy={strategy:?}, upstream={status}")
            });
            assert_eq!(response_status, 200, "{strategy:?}/{status}: {response}");
            assert_eq!(usage.events.lock().unwrap().len(), 4);
            assert_eq!(engine.admission.active(), 0);
            assert_eq!(capacity.active(), 0);
        }
    }
}

#[tokio::test]
async fn all_allowed_targets_failed_never_escape_to_healthy_forbidden_deployment() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, _, _, _) = fixture(&origin, Strategy::Priority, false);
    let upstream = async {
        let (mut first, body) = fallback::receive(&origin).await;
        assert_eq!(body["model"], "allowed-main");
        fallback::reply(&mut first, 503, json!({"error":"offline"})).await;
        first.shutdown().await;
    };
    let (_, (status, _, _)) = tokio::join!(
        upstream,
        request_body_ref(&gateway, "/v1/chat/completions", input())
    );
    assert!(status >= 500);
    assert_eq!(usage.events.lock().unwrap().len(), 2);
    assert!(
        timeout(Duration::from_millis(30), origin.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn hot_rule_change_affects_next_request_but_not_inflight_fallback() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, _, _, config, _) = fixture(&origin, Strategy::Priority, true);
    let upstream = async {
        let (mut first, body) = fallback::receive(&origin).await;
        assert_eq!(body["model"], "allowed-main");
        let mut next = config.snapshot().config.clone();
        next.revision = "new-route".into();
        next.models
            .get_mut("agent-default")
            .unwrap()
            .routing
            .as_mut()
            .unwrap()
            .rules[0]
            .select = serde_json::from_value(json!({"family":{"eq":"b"}})).unwrap();
        config
            .replace_yaml(
                &serde_yaml_ng::to_string(&next).unwrap(),
                &ConfigCompiler::default(),
            )
            .unwrap();
        fallback::reply(&mut first, 503, json!({"error":"offline"})).await;
        first.shutdown().await;
        let (mut second, body) = fallback::receive(&origin).await;
        assert_eq!(body["model"], "allowed-backup");
        success(&mut second).await;
        second.shutdown().await;
        let (mut third, body) = fallback::receive(&origin).await;
        assert_eq!(body["model"], "forbidden");
        success(&mut third).await;
    };
    let client = async {
        assert_eq!(
            request_body_ref(&gateway, "/v1/chat/completions", input())
                .await
                .0,
            200
        );
        assert_eq!(
            request_body_ref(&gateway, "/v1/chat/completions", input())
                .await
                .0,
            200
        );
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(upstream, client)
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn invalid_labels_fail_before_upstream_and_do_not_consume_usage() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, _, capacity) = fixture(&origin, Strategy::Priority, true);
    for labels in [
        json!({"kind":"typo"}),
        json!({"unknown":"selected"}),
        json!({}),
        json!(null),
    ] {
        let mut body = input();
        body["muxwing"]["routing"]["labels"] = labels;
        let (status, _, response) = request_body_ref(&gateway, "/v1/chat/completions", body).await;
        assert_eq!(status, 400, "{response}");
    }
    assert!(usage.events.lock().unwrap().is_empty());
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(capacity.active(), 0);
    assert!(
        timeout(Duration::from_millis(30), origin.accept())
            .await
            .is_err()
    );
}
