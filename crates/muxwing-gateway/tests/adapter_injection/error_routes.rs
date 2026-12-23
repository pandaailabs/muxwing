use super::*;
use futures_util::{StreamExt, stream};
use muxwing_config::{ConfigCompiler, Strategy, credentials::LocalCredentials};
use muxwing_core::domain::Capability;
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

fn rules(exhausted: &str) -> Value {
    json!({"unmatched":"reject","rules":[{
        "id":"poster","when":{"scene":{"eq":"poster"}},
        "select":{"lane":{"in":["main","normal","conditional"]}},
        "normal_select":{"lane":{"in":["main","normal"]}},
        "on_error":[{"id":"compat","when":{"source":{"lane":{"eq":"main"}},"status":400,"code":"reference_limit"},
            "action":{"type":"fallback","select":{"lane":{"eq":"conditional"}},"on_exhausted":exhausted}}]
    }]})
}

fn fixture(
    origin: &TcpListener,
    exhausted: &str,
    edit: impl FnOnce(&mut Config),
) -> GatewayComponents {
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut registry).unwrap();
    gateway_components(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(registry),
        |snapshot| {
            let config = &mut snapshot.config;
            config.callers[0].token = SecretRef::Inline("test-key".into());
            for provider in config.providers.values_mut() {
                provider.kind = ProviderKind::OpenAi;
            }
            for account in config.accounts.values_mut() {
                account.credential = SecretRef::Inline("test-key".into());
            }
            let template = config.deployments.values().next().unwrap().clone();
            config.deployments.clear();
            let mut ids = Vec::new();
            for (lane, priority) in [
                ("main", 0),
                ("normal", 10),
                ("conditional", 20),
                ("forbidden", 1),
            ] {
                let mut deployment = template.clone();
                let account = AccountId(format!("account-{lane}"));
                let mut settings = config.accounts[&template.account].clone();
                settings.max_concurrency = 512;
                settings.circuit_breaker.failure_threshold = 1;
                config.accounts.insert(account.clone(), settings);
                deployment.account = account;
                deployment.model = lane.into();
                deployment.priority = priority;
                deployment.capabilities.extend([
                    Capability::Images,
                    Capability::ImageEdits,
                    Capability::Responses,
                ]);
                deployment.labels = [("lane".into(), lane.into())].into();
                let id = DeploymentId(lane.into());
                ids.push(id.clone());
                config.deployments.insert(id, deployment);
            }
            config.routing =
                serde_json::from_value(json!({"labels":{"scene":{"values":["poster"]}}})).unwrap();
            let group = config.models.get_mut("agent-default").unwrap();
            group.deployments = ids;
            group.strategy = Strategy::Priority;
            group.retry.max_attempts = 4;
            group.retry.total_timeout_ms = 1500;
            group.retry.backoff_ms = 0;
            group.routing = Some(serde_json::from_value(rules(exhausted)).unwrap());
            edit(config);
            *snapshot = Snapshot::compile(config.clone(), &ConfigCompiler::default()).unwrap();
        },
    )
}

fn input(image: bool) -> Value {
    let mut value = if image {
        json!({"model":"agent-default","prompt":"A red umbrella","image":"https://example.invalid/ref.png"})
    } else {
        json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}]})
    };
    value["muxwing"] = json!({"routing":{"labels":{"scene":"poster"}}, "usage":{"business":if image {"image_center"} else {"chatbot"}}});
    value
}
fn path(image: bool) -> &'static str {
    if image {
        "/v1/images/generations"
    } else {
        "/v1/chat/completions"
    }
}
async fn success(session: &mut Session, image: bool) {
    let body = if image {
        json!({"created":123,"data":[{"url":"https://example.invalid/result.png"}]})
    } else {
        json!({"id":"reply","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}})
    };
    fallback::reply(session, 200, body).await;
}
async fn error(session: &mut Session, status: u16, code: &str) {
    fallback::reply(
        session,
        status,
        json!({"error":{"type":"invalid_request_error","code":code,"message":"fixture rejection"}}),
    )
    .await;
    session.shutdown().await;
}

#[tokio::test]
async fn ordinary_model_scopes_request_errors_and_resumes_flash_without_revisiting_l20() {
    for (code, l20_fails, attempts) in [
        ("unknown_parameter", false, 3),
        ("content_policy_violation", false, 3),
        ("context_length_exceeded", false, 3),
        ("unknown_parameter", true, 3),
        ("unknown_parameter", false, 1),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage, engine, _, _) = fixture(&origin, "use_default", |config| {
            let group = config.models.get_mut("agent-default").unwrap();
            group.routing = None;
            group.deployments.retain(|id| id.0 != "forbidden");
            group.strategy = Strategy::PriorityWeighted;
            group.account_weights = [
                (AccountId("account-main".into()), 9),
                (AccountId("account-conditional".into()), 1),
            ]
            .into();
            group.retry.max_attempts = attempts;
            group.retry.priority_max_attempts = [(0, attempts.min(2)), (10, 1)].into();
            group.on_error = serde_json::from_value(json!([{
                "id":"seedream-400", "when":{"source":{"lane":{"eq":"main"}},"status":400},
                "action":{"type":"fallback","select":{"lane":{"eq":"conditional"}},"on_exhausted":"use_default","allow_request_errors":true}
            }])).unwrap();
            config
                .deployments
                .get_mut(&DeploymentId("conditional".into()))
                .unwrap()
                .priority = 0;
        });
        let mut input = input(true);
        input["muxwing"].as_object_mut().unwrap().remove("routing");
        let upstream = async {
            let (mut session, body) = fallback::receive(&origin).await;
            assert_eq!(body["model"], "main");
            error(&mut session, 400, code).await;
            if attempts == 1 {
                return;
            }
            let (mut session, body) = fallback::receive(&origin).await;
            assert_eq!(body["model"], "conditional");
            if l20_fails {
                error(&mut session, 503, "busy").await;
                let (mut session, body) = fallback::receive(&origin).await;
                assert_eq!(body["model"], "normal");
                success(&mut session, true).await;
            } else {
                success(&mut session, true).await;
            }
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(4), async {
            tokio::join!(upstream, request_body_ref(&gateway, path(true), input))
        })
        .await
        .unwrap();
        assert_eq!(status == 200, attempts > 1, "{body}");
        assert_eq!(
            usage.events.lock().unwrap().len(),
            if attempts == 1 {
                2
            } else if l20_fails {
                6
            } else {
                4
            }
        );
        assert_eq!(engine.admission.active(), 0);
        assert!(
            timeout(Duration::from_millis(20), origin.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn image_and_chat_errors_choose_designated_or_normal_pool_and_unknown_400_stops() {
    for image in [true, false] {
        for (status, code, expected) in [
            (400, "reference_limit", Some("conditional")),
            (503, "busy", Some("normal")),
            (400, "unknown_parameter", None),
        ] {
            let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (gateway, usage, engine, _, _) = fixture(&origin, "return_error", |_| {});
            let upstream = async {
                let (mut first, body) = fallback::receive(&origin).await;
                assert_eq!(body["model"], "main");
                assert!(body.get("muxwing").is_none());
                error(&mut first, status, code).await;
                if let Some(target) = expected {
                    let (mut next, body) = fallback::receive(&origin).await;
                    assert_eq!(body["model"], target);
                    assert!(body.get("muxwing").is_none());
                    if image {
                        assert_eq!(body["image"], input(true)["image"]);
                    }
                    success(&mut next, image).await;
                }
            };
            let (_, (result, _, body)) = timeout(Duration::from_secs(4), async {
                tokio::join!(
                    upstream,
                    request_body_ref(&gateway, path(image), input(image))
                )
            })
            .await
            .unwrap();
            assert_eq!(result == 200, expected.is_some(), "{body}");
            assert_eq!(
                usage.events.lock().unwrap().len(),
                if expected.is_some() { 4 } else { 2 }
            );
            assert_eq!(engine.admission.active(), 0);
            assert!(
                usage
                    .events
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|event| event.business.as_deref()
                        == Some(if image { "image_center" } else { "chatbot" }))
            );
            assert!(
                timeout(Duration::from_millis(20), origin.accept())
                    .await
                    .is_err()
            );
        }
    }
}

#[tokio::test]
async fn exhaustion_explicitly_controls_return_to_normal_and_never_revisits_a_target() {
    for (policy, resume) in [("return_error", false), ("use_default", true)] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage, _, _, _) = fixture(&origin, policy, |_| {});
        let upstream = async {
            for (target, status, code) in [
                ("main", 400, "reference_limit"),
                ("conditional", 503, "busy"),
            ] {
                let (mut session, body) = fallback::receive(&origin).await;
                assert_eq!(body["model"], target);
                error(&mut session, status, code).await;
            }
            if resume {
                let (mut session, body) = fallback::receive(&origin).await;
                assert_eq!(body["model"], "normal");
                success(&mut session, true).await;
            }
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(4), async {
            tokio::join!(
                upstream,
                request_body_ref(&gateway, path(true), input(true))
            )
        })
        .await
        .unwrap();
        assert_eq!(status == 200, resume, "{body}");
        assert_eq!(
            usage.events.lock().unwrap().len(),
            if resume { 6 } else { 4 }
        );
        assert!(
            timeout(Duration::from_millis(20), origin.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn unavailable_designated_pool_obeys_exhaustion_without_sending_to_disabled_accounts() {
    for (policy, resume) in [("return_error", false), ("use_default", true)] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage, _, _, _) = fixture(&origin, policy, |config| {
            config
                .accounts
                .get_mut(&AccountId("account-conditional".into()))
                .unwrap()
                .enabled = false;
        });
        let upstream = async {
            let (mut session, body) = fallback::receive(&origin).await;
            assert_eq!(body["model"], "main");
            error(&mut session, 400, "reference_limit").await;
            if resume {
                let (mut session, body) = fallback::receive(&origin).await;
                assert_eq!(body["model"], "normal");
                success(&mut session, false).await;
            }
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(4), async {
            tokio::join!(
                upstream,
                request_body_ref(&gateway, path(false), input(false))
            )
        })
        .await
        .unwrap();
        assert_eq!(status == 200, resume, "{body}");
        assert_eq!(
            usage.events.lock().unwrap().len(),
            if resume { 4 } else { 2 }
        );
    }
}

#[tokio::test]
async fn compatibility_400_does_not_open_a_threshold_one_circuit() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, _, _, _) = fixture(&origin, "return_error", |_| {});
    for _ in 0..3 {
        let upstream = async {
            let (mut session, body) = fallback::receive(&origin).await;
            assert_eq!(
                body["model"], "main",
                "previous compatibility rejection must not open circuit"
            );
            error(&mut session, 400, "reference_limit").await;
            let (mut session, body) = fallback::receive(&origin).await;
            assert_eq!(body["model"], "conditional");
            success(&mut session, false).await;
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(4), async {
            tokio::join!(
                upstream,
                request_body_ref(&gateway, path(false), input(false))
            )
        })
        .await
        .unwrap();
        assert_eq!(status, 200, "{body}");
    }
    assert_eq!(usage.events.lock().unwrap().len(), 12);
}

#[tokio::test]
async fn total_and_priority_budgets_cannot_be_reset_by_a_directed_fallback() {
    for priority_limit in [false, true] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage, _, _, _) = fixture(&origin, "use_default", |config| {
            let group = config.models.get_mut("agent-default").unwrap();
            group.retry.max_attempts = 1;
            if priority_limit {
                group.retry.max_attempts = 4;
                group.strategy = Strategy::PriorityWeighted;
                group.retry.priority_max_attempts = [(0, 1)].into();
                for deployment in config.deployments.values_mut() {
                    deployment.priority = 0;
                }
                group.routing.as_mut().unwrap().rules[0].normal_select =
                    Some(serde_json::from_value(json!({"lane":{"eq":"main"}})).unwrap());
            }
        });
        let upstream = async {
            let (mut session, body) = fallback::receive(&origin).await;
            assert_eq!(body["model"], "main");
            error(&mut session, 400, "reference_limit").await;
        };
        let (_, (status, _, _)) = timeout(Duration::from_secs(4), async {
            tokio::join!(
                upstream,
                request_body_ref(&gateway, path(false), input(false))
            )
        })
        .await
        .unwrap();
        assert_ne!(status, 200);
        assert_eq!(usage.events.lock().unwrap().len(), 2);
        assert!(
            timeout(Duration::from_millis(20), origin.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn hot_reload_changes_new_error_routes_but_inflight_request_keeps_its_plan() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, _, _, store, _) = fixture(&origin, "return_error", |_| {});
    for round in 0..2 {
        let upstream = async {
            let (mut session, body) = fallback::receive(&origin).await;
            assert_eq!(body["model"], "main");
            if round == 0 {
                let mut config = store.snapshot().config.clone();
                let mut next = rules("return_error");
                next["rules"][0]["on_error"][0]["action"]["select"] =
                    json!({"lane":{"eq":"normal"}});
                config.models.get_mut("agent-default").unwrap().routing =
                    Some(serde_json::from_value(next).unwrap());
                store
                    .replace_yaml(
                        &serde_yaml_ng::to_string(&config).unwrap(),
                        &ConfigCompiler::default(),
                    )
                    .unwrap();
            }
            error(&mut session, 400, "reference_limit").await;
            let (mut session, body) = fallback::receive(&origin).await;
            assert_eq!(
                body["model"],
                if round == 0 { "conditional" } else { "normal" }
            );
            success(&mut session, false).await;
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(4), async {
            tokio::join!(
                upstream,
                request_body_ref(&gateway, path(false), input(false))
            )
        })
        .await
        .unwrap();
        assert_eq!(status, 200, "{body}");
    }
}

#[tokio::test]
async fn explicit_stop_and_positive_guardrails_prevent_default_and_directed_replay() {
    for (code, stop) in [
        ("busy", true),
        ("content_policy_violation", false),
        ("context_length_exceeded", false),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage, _, _, _) = fixture(&origin, "use_default", |config| {
            let mut routing = rules("use_default");
            routing["rules"][0]["on_error"][0]["when"]["code"] = json!(code);
            if stop {
                routing["rules"][0]["on_error"][0]["when"]["status"] = json!(503);
                routing["rules"][0]["on_error"][0]["action"] = json!({"type":"return_error"});
            }
            config.models.get_mut("agent-default").unwrap().routing =
                Some(serde_json::from_value(routing).unwrap());
        });
        let upstream = async {
            let (mut session, body) = fallback::receive(&origin).await;
            assert_eq!(body["model"], "main");
            error(&mut session, if stop { 503 } else { 400 }, code).await;
        };
        let (_, (status, _, _)) = timeout(Duration::from_secs(4), async {
            tokio::join!(
                upstream,
                request_body_ref(&gateway, path(false), input(false))
            )
        })
        .await
        .unwrap();
        assert_ne!(status, 200);
        assert_eq!(usage.events.lock().unwrap().len(), 2);
        assert!(
            timeout(Duration::from_millis(20), origin.accept())
                .await
                .is_err()
        );
    }
}

// Production 2026-11-14: a BytePlus copyright rejection was exposed as a
// generic 400, so Tools recorded INVALID_PARAMETER instead of NSFW_VIOLATION.
#[tokio::test]
async fn production_image_policy_rejections_keep_business_semantics_and_do_not_replay() {
    for code in [
        "InputImageSensitiveContentDetected",
        "OutputImageSensitiveContentDetected",
        "OutputImageSensitiveContentDetected.PolicyViolation",
        "content_policy_violation",
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage, _, _, _) = fixture(&origin, "use_default", |config| {
            let mut routing = rules("use_default");
            routing["rules"][0]["on_error"][0]["when"]["code"] = json!(code);
            config.models.get_mut("agent-default").unwrap().routing =
                Some(serde_json::from_value(routing).unwrap());
        });
        let upstream = async {
            let (mut session, _) = fallback::receive(&origin).await;
            fallback::reply(&mut session, 400, json!({"error":{
                "code":code,"type":"BadRequest",
                "message":"The request failed because the output image may be related to copyright restrictions."
            }})).await;
            session.shutdown().await;
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(4), async {
            tokio::join!(
                upstream,
                request_body_ref(&gateway, path(true), input(true))
            )
        })
        .await
        .unwrap();
        assert_eq!(status, 400, "{body}");
        let value: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(
            value["error"]["code"], "image_generation_rejected",
            "{body}"
        );
        assert_eq!(usage.events.lock().unwrap().len(), 2);
        assert!(
            timeout(Duration::from_millis(20), origin.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn batch_children_keep_business_and_request_identity_without_requiring_labels() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, _, _) = fixture(&origin, "return_error", |_| {});
    let mut request = input(true);
    request["muxwing"]
        .as_object_mut()
        .unwrap()
        .remove("routing");
    request["n"] = json!(3);
    let upstream = async {
        for _ in 0..3 {
            let (mut session, body) = fallback::receive(&origin).await;
            assert!(body.get("muxwing").is_none());
            assert_eq!(body["n"], 1);
            success(&mut session, true).await;
        }
    };
    let (_, (status, _, body)) = timeout(Duration::from_secs(4), async {
        tokio::join!(upstream, request_body_ref(&gateway, path(true), request))
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 6);
    assert!(
        events
            .iter()
            .all(|e| e.business.as_deref() == Some("image_center")
                && e.request_id == events[0].request_id)
    );
    assert_eq!(
        events
            .iter()
            .filter_map(|e| e.subrequest_index)
            .collect::<std::collections::BTreeSet<_>>(),
        [0, 1, 2].into()
    );
    assert_eq!(engine.admission.active(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_error_routes_keep_attribution_and_release_all_requests() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, _, _) = fixture(&origin, "return_error", |config| {
        config
            .models
            .get_mut("agent-default")
            .unwrap()
            .retry
            .total_timeout_ms = 10000;
    });
    let upstream = async {
        for _ in 0..512 {
            let (mut session, body) = fallback::receive(&origin).await;
            match body["model"].as_str().unwrap() {
                "main" => error(&mut session, 400, "reference_limit").await,
                "conditional" => success(&mut session, false).await,
                other => panic!("unexpected route: {other}"),
            }
        }
    };
    let started = std::time::Instant::now();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let requests = stream::iter(0..256)
        .map(|_| async {
            // The harness must outlive the gateway's configured 10-second budget.
            let (status, _, body) = request_body_with_client(
                &gateway,
                path(false),
                input(false),
                &client,
                Duration::from_secs(15),
            )
            .await;
            assert_eq!(status, 200, "{body}");
        })
        .buffer_unordered(128)
        .collect::<Vec<_>>();
    timeout(Duration::from_secs(30), async {
        tokio::join!(upstream, requests)
    })
    .await
    .unwrap();
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 1024);
    assert!(
        events
            .iter()
            .all(|e| e.business.as_deref() == Some("chatbot"))
    );
    let mut requests = std::collections::BTreeMap::<&str, usize>::new();
    for event in events.iter().filter(|e| e.status.is_terminal()) {
        *requests.entry(&event.request_id).or_default() += 1;
    }
    assert_eq!(requests.len(), 256);
    assert!(requests.values().all(|count| *count == 2));
    assert_eq!(engine.admission.active(), 0);
    eprintln!(
        "directed fallback concurrency=128 requests=256 attempts=512 elapsed_ms={} active=0",
        started.elapsed().as_millis()
    );
}
