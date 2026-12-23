use super::*;
use muxwing_config::{ConfigCompiler, Strategy};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

fn profile() -> muxwing_config::ChatParameterMapping {
    serde_json::from_value(json!({"token_limit":"max_tokens","reasoning":{
        "effort_field":"reasoning_effort","enabled_field":"reasoning.enabled","values":{"high":80}}})).unwrap()
}

fn response() -> Value {
    json!({"id":"mapping-ready","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"READY"},"finish_reason":"stop"}]})
}

fn input() -> Value {
    json!({"model":"agent-default","messages":[{"role":"user","content":"hola"}],
        "reasoning_effort":"high","max_completion_tokens":4096,"temperature":0.2,
        "response_format":{"type":"json_schema","json_schema":{"name":"answer","schema":{"type":"object","properties":{"answer":{"type":"string"}},"required":["answer"],"additionalProperties":false},"strict":true}},
        "tools":[{"type":"function","function":{"name":"search","parameters":{"type":"object","properties":{},"additionalProperties":false}}}],"tool_choice":"auto","parallel_tool_calls":false})
}

fn fixture(
    origin: &TcpListener,
    kind: ProviderKind,
) -> (GatewayComponents, tempfile::NamedTempFile, ConfigCompiler) {
    let mut secret = tempfile::NamedTempFile::new().unwrap();
    writeln!(secret, "test-key").unwrap();
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let providers = Arc::new(providers);
    let compiler = ConfigCompiler::default().with_adapters(providers.clone());
    let components = gateway_components(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        providers,
        |snapshot| {
            let config = &mut snapshot.config;
            for provider in config.providers.values_mut() {
                provider.kind = kind;
            }
            for account in config.accounts.values_mut() {
                account.credential = SecretRef::File(secret.path().into());
                account.circuit_breaker.failure_threshold = 1;
            }
            for caller in &mut config.callers {
                caller.token = SecretRef::File(secret.path().into());
            }
            let primary = config.deployments.values_mut().next().unwrap();
            primary.chat_parameters = profile();
            let mut backup = primary.clone();
            backup.model = "backup".into();
            backup.priority = 10;
            backup.chat_parameters = serde_json::from_value(
                json!({"reasoning":{"effort_field":"reasoning.effort","values":{"high":"high"}}}),
            )
            .unwrap();
            config
                .deployments
                .insert(DeploymentId("backup".into()), backup);
            let model = config.models.get_mut("agent-default").unwrap();
            model.deployments.push(DeploymentId("backup".into()));
            model.strategy = Strategy::Priority;
            model.retry.max_attempts = 2;
            model.retry.backoff_ms = 0;
            *snapshot = Snapshot::compile(config.clone(), &compiler).unwrap();
        },
    );
    (components, secret, compiler)
}

#[tokio::test]
async fn mapped_http_fallback_preserves_budget_schema_tools_and_pinned_hot_update() {
    for kind in [ProviderKind::OpenAi, ProviderKind::OpenRouter] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ((gateway, usage, engine, store, capacity), _secret, compiler) = fixture(&origin, kind);
        let original = input();
        let upstream = async {
            let (mut first, actual) = fallback::receive(&origin).await;
            assert_eq!(actual["reasoning_effort"], 80);
            assert_eq!(actual["reasoning"]["enabled"], true);
            assert_eq!(actual["max_tokens"], 4096);
            assert!(actual.get("max_completion_tokens").is_none());
            if kind == ProviderKind::OpenRouter {
                assert_eq!(actual["provider"]["allow_fallbacks"], false);
            }
            for key in [
                "messages",
                "response_format",
                "tools",
                "tool_choice",
                "parallel_tool_calls",
                "temperature",
            ] {
                assert_eq!(actual[key], original[key]);
            }
            let mut updated = store.snapshot().config.clone();
            updated.revision = "mapping-v2".into();
            updated
                .deployments
                .get_mut(&DeploymentId("backup".into()))
                .unwrap()
                .chat_parameters = profile();
            store
                .replace_yaml(&serde_yaml_ng::to_string(&updated).unwrap(), &compiler)
                .unwrap();
            fallback::reply(
                &mut first,
                402,
                json!({"error":{"code":"insufficient_quota"}}),
            )
            .await;
            first.shutdown().await;
            let (mut second, actual) = fallback::receive(&origin).await;
            assert_eq!(actual["model"], "backup");
            assert_eq!(
                actual["reasoning"]["effort"], "high",
                "inflight request keeps old mapping"
            );
            assert!(actual.get("reasoning_effort").is_none());
            assert!(actual["reasoning"].get("enabled").is_none());
            assert_eq!(actual["max_completion_tokens"], 4096);
            for key in [
                "messages",
                "response_format",
                "tools",
                "tool_choice",
                "parallel_tool_calls",
                "temperature",
            ] {
                assert_eq!(actual[key], original[key]);
            }
            fallback::reply(&mut second, 200, response()).await;
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
            tokio::join!(
                upstream,
                request_body_ref(&gateway, "/v1/chat/completions", original.clone())
            )
        })
        .await
        .unwrap();
        assert_eq!(status, 200, "{body}");
        let upstream = async {
            let (mut session, actual) = fallback::receive(&origin).await;
            assert_eq!(actual["model"], "backup", "primary remains cooled down");
            assert_eq!(
                actual["reasoning_effort"], 80,
                "new request uses new mapping"
            );
            assert_eq!(actual["max_tokens"], 4096);
            fallback::reply(&mut session, 200, response()).await;
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
            tokio::join!(
                upstream,
                request_body_ref(&gateway, "/v1/chat/completions", original)
            )
        })
        .await
        .unwrap();
        assert_eq!(status, 200, "{body}");
        assert_eq!(engine.admission.active(), 0);
        assert_eq!(capacity.active(), 0);
        assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn missing_mapping_or_native_conflict_skips_before_credentials_and_attempt_budget() {
    for fields in [
        json!({"reasoning_effort":"none"}),
        json!({"reasoning_effort":"high","reasoning":{"enabled":false}}),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ((_, _, _, store, _), _secret, compiler) = fixture(&origin, ProviderKind::OpenAi);
        let mut config = store.snapshot().config.clone();
        config.deployments.get_mut(&DeploymentId("mock-chat".into())).unwrap().chat_parameters=serde_json::from_value(json!({"reasoning":{"effort_field":"reasoning.effort","enabled_field":"reasoning.enabled","values":{"high":"high"}}})).unwrap();
        // none must be unsupported at the first candidate, not silently minimal.
        if fields["reasoning_effort"] == "none" {
            config
                .deployments
                .get_mut(&DeploymentId("mock-chat".into()))
                .unwrap()
                .chat_parameters = serde_json::from_value(
                json!({"reasoning":{"effort_field":"reasoning_effort","values":{"high":"high"}}}),
            )
            .unwrap();
        }
        config
            .deployments
            .get_mut(&DeploymentId("backup".into()))
            .unwrap()
            .chat_parameters = Default::default();
        config
            .models
            .get_mut("agent-default")
            .unwrap()
            .retry
            .max_attempts = 1;
        let mut snapshot = Snapshot::compile(config, &compiler).unwrap();
        // Distinct accounts allow proving the unsupported primary never resolves credentials.
        let pending = Arc::new(ManagedCredential {
            value: Some("test-key"),
            pending: true,
            calls: AtomicUsize::new(0),
        });
        let backup_account = AccountId("backup-account".into());
        let primary = AccountId("mock-account".into());
        snapshot.config.accounts.insert(
            backup_account.clone(),
            snapshot.config.accounts[&primary].clone(),
        );
        snapshot
            .config
            .deployments
            .get_mut(&DeploymentId("backup".into()))
            .unwrap()
            .account = backup_account.clone();
        snapshot = Snapshot::compile(snapshot.config, &compiler).unwrap();
        snapshot.credentials.insert(primary, pending.clone());
        // Publish via the same test store constructor used by normal execution.
        let adapters = {
            let mut r =
                ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
            register_builtin(&mut r).unwrap();
            Arc::new(r)
        };
        let (gateway, usage, engine, _, capacity) = gateway_components(
            &format!("http://{}/v1", origin.local_addr().unwrap()),
            adapters,
            |target| *target = snapshot,
        );
        let mut original = input();
        original
            .as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        let upstream = async {
            let (mut session, actual) = fallback::receive(&origin).await;
            let mut expected = original.clone();
            expected["model"] = json!("backup");
            assert_eq!(actual, expected);
            fallback::reply(&mut session, 200, response()).await;
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
            tokio::join!(
                upstream,
                request_body_ref(&gateway, "/v1/chat/completions", original.clone())
            )
        })
        .await
        .unwrap();
        assert_eq!(status, 200, "{body}");
        assert_eq!(pending.calls.load(Ordering::Relaxed), 0);
        assert_eq!(
            usage.events.lock().unwrap().last().unwrap().attempt_number,
            1
        );
        assert_eq!(engine.admission.active(), 0);
        assert_eq!(capacity.active(), 0);
    }
}
