use super::*;
use muxwing_config::{ConfigCompiler, Strategy};
use muxwing_core::domain::ProviderId;
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

struct FixtureCredentials;

#[tokio::test]
async fn deployment_profile_skips_before_credentials_without_spending_attempts_or_changing_input() {
    for profile in [
        json!({"reasoning_efforts":["low","medium","high"]}),
        json!({"max_output_tokens":127}),
        json!({"sampling":{"temperature":{"min":1,"max":1}}}),
    ] {
        for responses in [false, true] {
            let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let credential = Arc::new(ManagedCredential {
                value: Some("test-key"),
                pending: true,
                calls: AtomicUsize::new(0),
            });
            let mut providers =
                ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
            register_builtin(&mut providers).unwrap();
            let (gateway, usage, engine, _, capacity) = gateway_components(
                &format!("http://{}/v1", origin.local_addr().unwrap()),
                Arc::new(providers),
                |snapshot| {
                    for provider in snapshot.config.providers.values_mut() {
                        provider.kind = ProviderKind::OpenAi;
                    }
                    let config = &mut snapshot.config;
                    let mut backup = config.deployments.values().next().unwrap().clone();
                    backup
                        .capabilities
                        .insert(muxwing_core::domain::Capability::Responses);
                    for deployment in config.deployments.values_mut() {
                        deployment.capabilities = backup.capabilities.clone();
                        deployment.parameter_support =
                            serde_json::from_value(profile.clone()).unwrap();
                    }
                    let primary = backup.account.clone();
                    backup.account = AccountId("backup-account".into());
                    backup.model = "backup-model".into();
                    backup.priority = 10;
                    config
                        .accounts
                        .insert(backup.account.clone(), config.accounts[&primary].clone());
                    let id = DeploymentId("backup".into());
                    config.deployments.insert(id.clone(), backup);
                    let group = config.models.get_mut("agent-default").unwrap();
                    group.deployments.push(id);
                    group.strategy = Strategy::Priority;
                    group.retry.max_attempts = 1;
                    *snapshot =
                        Snapshot::compile(config.clone(), &ConfigCompiler::default()).unwrap();
                    snapshot.credentials.insert(primary, credential.clone());
                },
            );
            let (path, mut input) = if responses {
                (
                    "/v1/responses",
                    json!({"model":"agent-default","input":"hello","reasoning":{"effort":"none","summary":"auto"},"max_output_tokens":128}),
                )
            } else {
                (
                    "/v1/chat/completions",
                    json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],"reasoning_effort":"none","max_completion_tokens":128}),
                )
            };
            input["temperature"] = json!(0.2);
            let (actual, (status, _, body)) = timeout(Duration::from_secs(3), async {
                tokio::join!(
                    reply(&origin, false),
                    request_body_ref(&gateway, path, input.clone())
                )
            })
            .await
            .unwrap();
            assert_eq!(status, 200, "{body}");
            let mut expected = input;
            expected["model"] = json!("backup-model");
            assert_eq!(actual, expected);
            assert_eq!(credential.calls.load(Ordering::Relaxed), 0);
            assert_eq!(
                usage.events.lock().unwrap().last().unwrap().attempt_number,
                1
            );
            assert_eq!(engine.admission.active(), 0);
            assert_eq!(capacity.active(), 0);
        }
    }
}

impl muxwing_core::credentials::CredentialResolver for FixtureCredentials {
    fn resolve(&self, reference: &SecretRef) -> Result<Secret, CredentialError> {
        muxwing_config::credentials::LocalCredentials.resolve(reference)
    }
    fn prepare(
        &self,
        provider: ProviderKind,
        reference: &SecretRef,
        options: &muxwing_core::providers::ProviderOptions,
    ) -> Result<Arc<dyn UpstreamCredential>, CredentialError> {
        if provider == ProviderKind::Google {
            muxwing_providers::google::GoogleAccountOptions::parse(options)?;
        } else {
            assert!(options.is_empty());
        }
        Ok(Arc::new(self.resolve(reference)?))
    }
}

fn compatible_gateway(origin: &TcpListener, backup: bool) -> GatewayComponents {
    gateway_with_credential(origin, backup, None)
}

fn gateway_with_credential(
    origin: &TcpListener,
    backup: bool,
    credential: Option<Arc<ManagedCredential>>,
) -> GatewayComponents {
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    gateway_components(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            let config = &mut snapshot.config;
            for account in config.accounts.values_mut() {
                account.options = serde_json::from_value(
                    json!({"project":"fixture-project","location":"global"}),
                )
                .unwrap();
            }
            let mut original = config.deployments.values().next().unwrap().clone();
            original
                .capabilities
                .insert(muxwing_core::domain::Capability::Responses);
            let mut ids = Vec::new();
            config.deployments.clear();
            for index in 0..3 {
                let id = DeploymentId(format!("google-{index}"));
                let mut deployment = original.clone();
                deployment.model = "gemini-3.8-flash".into();
                config.deployments.insert(id.clone(), deployment);
                ids.push(id);
            }
            if backup {
                let mut provider = config.providers.values().next().unwrap().clone();
                provider.kind = ProviderKind::OpenAi;
                config
                    .providers
                    .insert(ProviderId("compatible".into()), provider);
                let mut account = config.accounts.values().next().unwrap().clone();
                account.provider = ProviderId("compatible".into());
                account.options.clear();
                let account_id = AccountId("compatible".into());
                config.accounts.insert(account_id.clone(), account);
                let mut deployment = original;
                deployment.model = "compatible-model".into();
                deployment.account = account_id;
                deployment.priority = 10;
                let id = DeploymentId("compatible".into());
                config.deployments.insert(id.clone(), deployment);
                ids.push(id);
            }
            for account in config.accounts.values_mut() {
                account.max_concurrency = 1;
                account.circuit_breaker.enabled = true;
                account.circuit_breaker.failure_threshold = 1;
            }
            let group = config.models.get_mut("agent-default").unwrap();
            group.deployments = ids;
            group.strategy = Strategy::PriorityWeighted;
            group.retry.max_attempts = 1;
            group.retry.priority_max_attempts = [(0, 1)].into();
            if backup {
                group.retry.priority_max_attempts.insert(10, 1);
            }
            group.retry.total_timeout_ms = 1500;
            *snapshot = Snapshot::compile(
                config.clone(),
                &ConfigCompiler::new(Arc::new(FixtureCredentials)),
            )
            .unwrap();
            if let Some(credential) = credential {
                snapshot
                    .credentials
                    .insert(AccountId("mock-account".into()), credential);
            }
        },
    )
}

#[tokio::test]
async fn incompatible_target_does_not_wait_for_a_slow_credential() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let credential = Arc::new(ManagedCredential {
        value: Some("test-key"),
        pending: true,
        calls: AtomicUsize::new(0),
    });
    let (gateway, _, _, _, _) = gateway_with_credential(&origin, true, Some(credential.clone()));
    let (_, (status, _, body)) = timeout(Duration::from_secs(4), async {
        tokio::join!(reply(&origin, false), request_body(gateway, "/v1/chat/completions", json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],"reasoning_effort":"none"})))
    }).await.unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(credential.calls.load(Ordering::Relaxed), 0);
}

async fn reply(origin: &TcpListener, google: bool) -> Value {
    let (socket, _) = origin.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    let mut bytes = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        bytes.extend_from_slice(&chunk);
    }
    let request: Value = serde_json::from_slice(&bytes).unwrap();
    let response = if google {
        json!({"candidates":[{"content":{"role":"model","parts":[{"text":"READY"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":2,"candidatesTokenCount":1,"totalTokenCount":3}})
    } else if request.get("input").is_some() {
        json!({"id":"response-ready","object":"response","status":"completed","output":[]})
    } else {
        json!({"id":"ready","object":"chat.completion","choices":[{"message":{"role":"assistant","content":"READY"},"finish_reason":"stop"}]})
    }.to_string();
    let mut header = pingora::http::ResponseHeader::build(200, None).unwrap();
    header
        .insert_header("content-type", "application/json")
        .unwrap();
    header
        .insert_header("content-length", response.len().to_string())
        .unwrap();
    session
        .write_response_header(Box::new(header), false)
        .await
        .unwrap();
    session
        .write_response_body(Some(response.into()), true)
        .await
        .unwrap();
    request
}

#[tokio::test]
async fn responses_effort_skips_incompatible_candidates_and_preserves_full_fallback_request() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, _, capacity) = compatible_gateway(&origin, true);
    let input = json!({"model":"agent-default","input":"Return one JSON object", "reasoning":{"effort":"none","summary":"auto"}, "max_output_tokens":128,
        "text":{"format":{"type":"json_schema","name":"answer","schema":{"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false},"strict":true}}});
    let (actual, (status, _, body)) = timeout(Duration::from_secs(4), async {
        tokio::join!(
            reply(&origin, false),
            request_body_ref(&gateway, "/v1/responses", input.clone())
        )
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    let mut expected = input;
    expected["model"] = json!("compatible-model");
    assert_eq!(actual, expected);
    {
        let events = usage.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].attempt_number, 1);
        assert!(events[1].retry_reason.is_none());
    }
    let (actual, (status, _, body)) = timeout(Duration::from_secs(4), async {
        tokio::join!(reply(&origin, true), request_body_ref(&gateway, "/v1/responses", json!({"model":"agent-default","input":"Hello","reasoning":{"effort":"low","summary":"auto"},"max_output_tokens":128})))
    }).await.unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        actual["generationConfig"]["thinkingConfig"],
        json!({"thinkingLevel":1,"includeThoughts":true})
    );
    assert_eq!(actual["generationConfig"]["maxOutputTokens"], 128);
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(capacity.active(), 0);
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn invalid_responses_controls_are_terminal_without_upstream_attempts() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, _, capacity) = compatible_gateway(&origin, true);
    for fields in [
        json!({"reasoning":{"effort":"ultra"}}),
        json!({"reasoning":true}),
        json!({"max_output_tokens":-1}),
        json!({"max_output_tokens":1.5}),
        json!({"temperature":3}),
        json!({"top_p":-1}),
    ] {
        let mut input = json!({"model":"agent-default","input":"Hello"});
        input
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let (status, _, body) = request_body_ref(&gateway, "/v1/responses", input).await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
            "invalid_request"
        );
    }
    assert!(usage.events.lock().unwrap().is_empty());
    assert!(
        timeout(Duration::from_millis(20), origin.accept())
            .await
            .is_err()
    );
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(capacity.active(), 0);
}

#[tokio::test]
async fn unsupported_effort_skips_candidates_without_attempt_budget_or_health_penalty() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, _, capacity) = compatible_gateway(&origin, true);
    let input = json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],"reasoning_effort":"none","max_completion_tokens":128});
    let (actual, (status, _, body)) = timeout(Duration::from_secs(4), async {
        tokio::join!(
            reply(&origin, false),
            request_body_ref(&gateway, "/v1/chat/completions", input.clone())
        )
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    let mut expected = input;
    expected["model"] = json!("compatible-model");
    assert_eq!(actual, expected);
    {
        let events = usage.events.lock().unwrap();
        assert_eq!(
            events.len(),
            2,
            "three local skips must not record model attempts"
        );
        assert_eq!(events[1].attempt_number, 1);
        assert!(events[1].retry_reason.is_none());
    }
    assert_eq!(capacity.active(), 0);
    assert_eq!(engine.admission.active(), 0);
    // The same primary is still healthy for a supported request after all
    // three deployments rejected a different request locally.
    let (actual, (status, _, body)) = timeout(Duration::from_secs(4), async {
        tokio::join!(reply(&origin, true), request_body_ref(&gateway, "/v1/chat/completions", json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],"reasoning_effort":"low","max_completion_tokens":128})))
    }).await.unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(
        actual["generationConfig"]["thinkingConfig"]["thinkingLevel"],
        1 // Google's SDK serializes the protobuf LOW enum as 1.
    );
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
    assert_eq!(capacity.active(), 0);
}

#[tokio::test]
async fn incompatible_effort_is_checked_before_remote_image_inspection() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let media = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, _, _, _, _) = compatible_gateway(&origin, true);
    let url = format!("http://{}/image", media.local_addr().unwrap());
    let input = json!({"model":"agent-default","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":url}}]}],"reasoning_effort":"none"});
    let (_, (status, _, body)) = timeout(Duration::from_secs(4), async {
        tokio::join!(
            reply(&origin, false),
            request_body(gateway, "/v1/chat/completions", input)
        )
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    assert!(
        timeout(Duration::from_millis(20), media.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn all_incompatible_targets_return_a_bounded_error_without_upstream_calls() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, _, capacity) = compatible_gateway(&origin, false);
    let (status, _, body) = request_body(gateway, "/v1/chat/completions", json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],"reasoning_effort":"none"})).await;
    assert_eq!(status, 400);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
        "unsupported_parameter"
    );
    assert!(usage.events.lock().unwrap().is_empty());
    assert!(
        timeout(Duration::from_millis(20), origin.accept())
            .await
            .is_err()
    );
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(capacity.active(), 0);
}

#[tokio::test]
async fn invalid_common_controls_never_reach_any_candidate() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, _, capacity) = compatible_gateway(&origin, true);
    for fields in [
        json!({"max_tokens":32,"max_completion_tokens":32}),
        json!({"max_tokens":0}),
        json!({"max_completion_tokens":-1}),
        json!({"max_tokens":1.5}),
        json!({"reasoning_effort":"maybe"}),
        json!({"temperature":3}),
        json!({"top_p":-1}),
        json!({"frequency_penalty":3}),
        json!({"parallel_tool_calls":"false"}),
    ] {
        let mut input =
            json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}]});
        input
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let (status, _, body) = request_body_ref(&gateway, "/v1/chat/completions", input).await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
            "invalid_request"
        );
    }
    assert!(usage.events.lock().unwrap().is_empty());
    assert!(
        timeout(Duration::from_millis(20), origin.accept())
            .await
            .is_err()
    );
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(capacity.active(), 0);
}
