use super::*;
use muxwing_config::{ConfigCompiler, Strategy, credentials::LocalCredentials};
use muxwing_core::{domain::Capability, protocol::sse::StreamDecoder};
use muxwing_providers::{
    registry::{ProviderRegistry, register_builtin},
    sse::SseDecoder,
};

struct Harness {
    config: Arc<ConfigStore>,
    compiler: ConfigCompiler,
    engine: Arc<ExecutionEngine>,
    usage: Arc<Usage>,
}

impl Harness {
    fn new(origin: &TcpListener) -> Self {
        let mut providers = ProviderRegistry::new(Arc::new(LocalCredentials));
        register_builtin(&mut providers).unwrap();
        let providers = Arc::new(providers);
        let compiler = ConfigCompiler::new(providers.clone()).with_adapters(providers.clone());
        let mut config: Config =
            serde_yaml_ng::from_str(include_str!("../../../../config/local.yaml")).unwrap();
        config.callers[0].token = SecretRef::Inline("test-key".into());
        let provider = config.providers.values_mut().next().unwrap();
        provider.kind = ProviderKind::DashscopeApplication;
        provider.base_url = format!("http://{}/api/v1", origin.local_addr().unwrap())
            .parse()
            .unwrap();
        let first = config.accounts.values_mut().next().unwrap();
        first.credential = SecretRef::Inline("account-a".into());
        let mut second = first.clone();
        second.credential = SecretRef::Inline("account-b".into());
        config.accounts.insert(AccountId("second".into()), second);
        let first = config.deployments.values_mut().next().unwrap();
        first.model = "application-id".into();
        first.capabilities = [Capability::Chat].into();
        let mut second = first.clone();
        second.account = AccountId("second".into());
        second.priority = 1;
        config
            .deployments
            .insert(DeploymentId("second".into()), second);
        let group = config.models.get_mut("agent-default").unwrap();
        group.deployments.push(DeploymentId("second".into()));
        group.strategy = Strategy::Priority;
        group.retry.max_attempts = 2;
        group.retry.backoff_ms = 0;
        group.retry.replay_ambiguous_text = true;
        group.retry.total_timeout_ms = 1000;
        let config = Arc::new(ConfigStore::new(
            Snapshot::compile(config, &compiler).unwrap(),
        ));
        let usage = Arc::new(Usage::default());
        let mut policies = PolicyRegistry::default();
        register_builtin_policies(&mut policies).unwrap();
        let engine = Arc::new(ExecutionEngine::new(
            config.clone(),
            usage.clone(),
            providers,
            AccountPool::new(Arc::new(policies)),
        ));
        Self {
            config,
            compiler,
            engine,
            usage,
        }
    }

    fn gateway(&self) -> Gateway {
        let mut routes = RouteBuilder::default();
        handlers::inference::register(&mut routes, self.engine.clone());
        Gateway::new(self.config.clone(), Arc::default(), routes.build().unwrap())
    }

    fn update(&self, change: impl FnOnce(&mut Config)) {
        self.try_update(change).unwrap();
    }

    fn try_update(
        &self,
        change: impl FnOnce(&mut Config),
    ) -> Result<(), Box<dyn std::error::Error>> {
        let mut next = self.config.snapshot().config.clone();
        change(&mut next);
        next.revision.push_str("-next");
        self.config
            .replace_yaml(&serde_yaml_ng::to_string(&next).unwrap(), &self.compiler)?;
        Ok(())
    }
}

fn body(stream: bool, binding: Option<&str>) -> Value {
    let mut request = json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],"stream":stream});
    if stream {
        request["stream_options"] = json!({"include_usage":true});
    }
    if let Some(binding) = binding {
        request["dashscope_application"] = json!({"session_id":"session-1","binding":binding});
    }
    request
}

async fn accept(origin: &TcpListener, key: &str) -> (Session, Value) {
    let (socket, _) = timeout(Duration::from_secs(3), origin.accept())
        .await
        .unwrap()
        .unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    session.set_keepalive(None);
    assert_eq!(
        session.req_header().headers["authorization"],
        format!("Bearer {key}")
    );
    assert_eq!(
        session.req_header().uri.path(),
        "/api/v1/apps/application-id/completion"
    );
    let mut body = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        body.extend_from_slice(&chunk);
    }
    (session, serde_json::from_slice(&body).unwrap())
}

async fn respond(session: &mut Session, status: u16, stream: bool) {
    let native = json!({"request_id":"native-request","output":{"session_id":"session-1","finish_reason":"stop","text":"answer"},
        "usage":{"models":[{"model_id":"qwen","input_tokens":5,"output_tokens":2}]}});
    let bytes = if stream {
        format!("event: result\ndata: {native}\n\n")
    } else {
        native.to_string()
    };
    let mut header = pingora::http::ResponseHeader::build(status, None).unwrap();
    header
        .insert_header(
            "content-type",
            if stream {
                "text/event-stream"
            } else {
                "application/json"
            },
        )
        .unwrap();
    header
        .insert_header("content-length", bytes.len().to_string())
        .unwrap();
    header.insert_header("connection", "close").unwrap();
    session
        .write_response_header(Box::new(header), false)
        .await
        .unwrap();
    session
        .write_response_body(Some(bytes.into()), true)
        .await
        .unwrap();
}

async fn first_call(harness: &Harness, origin: &TcpListener, stream: bool) -> String {
    let upstream = async {
        let (mut session, request) = accept(origin, "account-a").await;
        assert!(request["input"].get("session_id").is_none());
        assert_eq!(request["input"]["messages"][0]["content"], "hello");
        respond(&mut session, 200, stream).await;
    };
    let (_, (status, _, wire)) = tokio::join!(
        upstream,
        request_body(
            harness.gateway(),
            "/v1/chat/completions",
            body(stream, None)
        )
    );
    assert_eq!(status, 200, "{wire}");
    let response: Value = if stream {
        let mut framing = SseDecoder::new(8192);
        let events = framing.feed(wire.as_bytes()).unwrap();
        framing.finish().unwrap();
        assert_eq!(events.last().unwrap().data, "[DONE]");
        serde_json::from_str(&events[0].data).unwrap()
    } else {
        serde_json::from_str(&wire).unwrap()
    };
    let field = if stream { "delta" } else { "message" };
    let extra = &response["choices"][0][field]["extra_content"]["dashscope_application"];
    assert_eq!(extra["session_id"], "session-1");
    let binding = extra["binding"].as_str().unwrap();
    assert_eq!(binding.len(), 64);
    binding.into()
}

#[tokio::test]
async fn ordinary_and_stream_sessions_keep_the_account_after_priority_hot_update() {
    for stream in [false, true] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let harness = Harness::new(&origin);
        let binding = first_call(&harness, &origin, stream).await;
        harness.update(|config| {
            config
                .deployments
                .get_mut(&DeploymentId("mock-chat".into()))
                .unwrap()
                .priority = 10
        });
        let upstream = async {
            let (mut session, request) = accept(&origin, "account-a").await;
            assert_eq!(request["input"]["session_id"], "session-1");
            assert_eq!(request["input"]["prompt"], "hello");
            assert!(request["input"].get("messages").is_none());
            respond(&mut session, 200, stream).await;
        };
        let (_, (status, _, wire)) = tokio::join!(
            upstream,
            request_body(
                harness.gateway(),
                "/v1/chat/completions",
                body(stream, Some(&binding))
            )
        );
        assert_eq!(status, 200, "{wire}");
        let events = harness.usage.events.lock().unwrap();
        let last = events.last().unwrap();
        assert_eq!(last.account, "mock-account");
        assert_eq!(last.revision, "local-1-next");
        assert_eq!(last.usage.total, Some(7));
    }
}

#[tokio::test]
async fn bound_session_outside_normal_pool_keeps_identity_but_cannot_escape_hard_route() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let harness = Harness::new(&origin);
    let binding = first_call(&harness, &origin, false).await;
    harness.update(|config| {
        for (id, deployment) in &mut config.deployments {
            deployment.labels = [("target".into(), id.0.clone())].into();
        }
        config.routing = serde_json::from_value(json!({
            "labels":{"scene":{"values":["session"]}}
        }))
        .unwrap();
        config.models.get_mut("agent-default").unwrap().routing = Some(
            serde_json::from_value(json!({"unmatched":"reject","rules":[{
                "id":"session","when":{"scene":{"eq":"session"}},
                "select":{"target":{"in":["mock-chat","second"]}},
                "normal_select":{"target":{"eq":"second"}}
            }]}))
            .unwrap(),
        );
    });
    let mut request = body(false, Some(&binding));
    request["muxwing"] = json!({"routing":{"labels":{"scene":"session"}}});
    let upstream = async {
        let (mut session, input) = accept(&origin, "account-a").await;
        assert_eq!(input["input"]["session_id"], "session-1");
        respond(&mut session, 200, false).await;
    };
    let (_, (status, _, wire)) = tokio::join!(
        upstream,
        request_body(harness.gateway(), "/v1/chat/completions", request.clone())
    );
    assert_eq!(status, 200, "{wire}");
    harness.update(|config| {
        config
            .models
            .get_mut("agent-default")
            .unwrap()
            .routing
            .as_mut()
            .unwrap()
            .rules[0]
            .select = serde_json::from_value(json!({"target":{"eq":"second"}})).unwrap();
    });
    let (status, _, _) = request_body(harness.gateway(), "/v1/chat/completions", request).await;
    assert_ne!(status, 200);
    assert!(
        timeout(Duration::from_millis(30), origin.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn disabled_rotated_or_reconfigured_targets_never_continue_on_a_different_identity() {
    for change in [
        "disable",
        "generation",
        "application",
        "endpoint",
        "workspace",
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let harness = Harness::new(&origin);
        let binding = first_call(&harness, &origin, false).await;
        harness.update(|config| match change {
            "disable" => {
                config
                    .accounts
                    .get_mut(&AccountId("mock-account".into()))
                    .unwrap()
                    .enabled = false
            }
            "generation" => {
                config
                    .accounts
                    .get_mut(&AccountId("mock-account".into()))
                    .unwrap()
                    .credential_generation += 1
            }
            "application" => config
                .deployments
                .values_mut()
                .for_each(|d| d.model = "other-application".into()),
            "endpoint" => config
                .providers
                .values_mut()
                .for_each(|p| p.base_url.set_path("/different/v1")),
            "workspace" => config.accounts.values_mut().for_each(|a| {
                a.options = json!({"workspace":"other"}).as_object().unwrap().clone()
            }),
            _ => unreachable!(),
        });
        let before = harness.usage.events.lock().unwrap().len();
        let (status, _, response) = request_body(
            harness.gateway(),
            "/v1/chat/completions",
            body(false, Some(&binding)),
        )
        .await;
        let expected = if change == "disable" { 503 } else { 400 };
        assert_eq!(status, expected, "{change}: {response}");
        if expected == 400 {
            let response: Value = serde_json::from_str(&response).unwrap();
            assert_eq!(response["error"]["code"], "invalid_continuation");
        }
        assert_eq!(harness.usage.events.lock().unwrap().len(), before);
        assert!(
            timeout(Duration::from_millis(30), origin.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn incompatible_fallback_resources_and_unbound_sessions_are_rejected_before_submission() {
    for change in ["model", "provider", "missing-binding"] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let harness = Harness::new(&origin);
        let mut request = body(false, None);
        if change == "missing-binding" {
            request["dashscope_application"] = json!({"session_id":"unbound"});
        } else {
            let update = harness.try_update(|config| {
                if change == "model" {
                    config
                        .deployments
                        .get_mut(&DeploymentId("second".into()))
                        .unwrap()
                        .model = "different-app".into();
                } else {
                    let mut provider = config.providers.values().next().unwrap().clone();
                    provider.kind = ProviderKind::Dashscope;
                    let id = muxwing_core::domain::ProviderId("ordinary-models".into());
                    config.providers.insert(id.clone(), provider);
                    config
                        .accounts
                        .get_mut(&AccountId("second".into()))
                        .unwrap()
                        .provider = id;
                }
            });
            assert!(update.is_err());
            assert_eq!(harness.config.snapshot().config.revision, "local-1");
            first_call(&harness, &origin, false).await;
            continue;
        }
        let (status, _, response) =
            request_body(harness.gateway(), "/v1/chat/completions", request).await;
        assert_eq!(status, 400, "{response}");
        assert!(harness.usage.events.lock().unwrap().is_empty());
        assert!(
            timeout(Duration::from_millis(30), origin.accept())
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn application_submission_with_unknown_acceptance_is_not_replayed_as_text() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let harness = Harness::new(&origin);
    let upstream = async {
        let (mut session, _) = accept(&origin, "account-a").await;
        session.shutdown().await;
    };
    let (_, (status, _, response)) = tokio::join!(
        upstream,
        request_body(harness.gateway(), "/v1/chat/completions", body(false, None))
    );
    assert_eq!(status, 502, "{response}");
    assert!(
        timeout(Duration::from_millis(30), origin.accept())
            .await
            .is_err()
    );
    let records = harness.usage.events.lock().unwrap();
    assert!(
        records
            .iter()
            .all(|event| event.account == "mock-account" && event.attempt_number == 1)
    );
    assert_eq!(records.last().unwrap().status.as_str(), "failed");
}

#[tokio::test]
async fn safe_rejection_can_use_another_account_for_the_same_application() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let harness = Harness::new(&origin);
    let upstream = async {
        let (mut first, _) = accept(&origin, "account-a").await;
        respond(&mut first, 429, false).await;
        let (mut second, _) = accept(&origin, "account-b").await;
        respond(&mut second, 200, false).await;
    };
    let (_, (status, _, response)) = tokio::join!(
        upstream,
        request_body(harness.gateway(), "/v1/chat/completions", body(false, None))
    );
    assert_eq!(status, 200, "{response}");
    let records = harness.usage.events.lock().unwrap();
    let last = records.last().unwrap();
    assert_eq!(last.account, "second");
    assert_eq!(last.attempt_number, 2);
    assert_eq!(last.usage.total, Some(7));
}

#[tokio::test]
async fn legacy_session_import_requires_one_configured_target_and_returns_binding() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let harness = Harness::new(&origin);
    let mut request = body(false, None);
    request["dashscope_application"] =
        json!({"session_id":"session-1","resume_legacy_session":true});
    let (status, _, wire) =
        request_body(harness.gateway(), "/v1/chat/completions", request.clone()).await;
    assert_eq!(status, 400, "{wire}");
    assert!(wire.contains("ambiguous_legacy_session"));
    assert!(harness.usage.events.lock().unwrap().is_empty());
    harness.update(|config| {
        config
            .models
            .get_mut("agent-default")
            .unwrap()
            .deployments
            .retain(|id| id.0 != "second");
    });
    let upstream = async {
        let (mut session, native) = accept(&origin, "account-a").await;
        assert_eq!(native["input"]["session_id"], "session-1");
        assert!(native["input"].get("messages").is_none());
        assert!(native.get("resume_legacy_session").is_none());
        respond(&mut session, 200, false).await;
    };
    let (_, (status, _, wire)) = tokio::join!(
        upstream,
        request_body(harness.gateway(), "/v1/chat/completions", request)
    );
    assert_eq!(status, 200, "{wire}");
    let response: Value = serde_json::from_str(&wire).unwrap();
    let state = &response["choices"][0]["message"]["extra_content"]["dashscope_application"];
    assert_eq!(state["session_id"], "session-1");
    assert_eq!(state["binding"].as_str().unwrap().len(), 64);
}
