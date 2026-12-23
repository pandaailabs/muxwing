//! Cross-request health is exercised through actual Pingora HTTP sockets.
use bytes::Bytes;
use muxwing_config::{CircuitBreakerPolicy, Config, ConfigCompiler, ConfigStore, Snapshot};
use muxwing_core::{
    credentials::SecretRef,
    domain::{AccountId, Capability, DeploymentId, ProviderId, RouteRequirements},
    providers::Operation,
    usage::{AttemptStatus, UsageEnqueueError, UsageMetrics, UsagePermit, UsageRecord, UsageSink},
};
use muxwing_gateway::{
    execution::ExecutionEngine,
    gateway::Gateway,
    handlers,
    metrics::{Metrics, ObservedUsageSink},
    routes::RouteBuilder,
    routing::{AccountPool, CircuitOutcome, PolicyRegistry, RouteError, register_builtin_policies},
};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};
use pingora::{
    http::ResponseHeader,
    prelude::{ProxyHttp, Session},
    protocols::l4::stream::Stream,
};
use serde_json::json;
use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{Notify, Semaphore},
    task::{JoinHandle, JoinSet},
    time::timeout,
};

#[cfg(feature = "redis")]
#[path = "circuit_breaker/capacity_pools.rs"]
mod capacity_pools;
#[cfg(feature = "redis")]
#[path = "circuit_breaker/shared_coordination.rs"]
mod shared_coordination;

#[derive(Default)]
struct Usage {
    metrics: Arc<UsageMetrics>,
    events: Mutex<Vec<UsageRecord>>,
    reject_terminal: AtomicBool,
}
impl UsageSink for Usage {
    fn ready(&self) -> bool {
        true
    }
    fn metrics(&self) -> &UsageMetrics {
        &self.metrics
    }
    fn try_reserve(&self) -> Result<UsagePermit, UsageEnqueueError> {
        self.metrics.reserved.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .reserved_bytes
            .fetch_add(8192, Ordering::Relaxed);
        Ok(UsagePermit::from_reserved(self.metrics.clone(), 8192))
    }
    fn try_record(&self, event: UsageRecord, _: UsagePermit) -> Result<(), UsageEnqueueError> {
        if event.status.is_terminal() && self.reject_terminal.load(Ordering::Acquire) {
            return Err(UsageEnqueueError::Unavailable);
        }
        self.events.lock().unwrap().push(event);
        Ok(())
    }
}

struct Server {
    base: String,
    task: JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Upstream {
    calls: AtomicUsize,
    status: AtomicU16,
    entered: Notify,
    gate: Semaphore,
}

async fn upstream() -> (Server, Arc<Upstream>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let state = Arc::new(Upstream {
        status: AtomicU16::new(200),
        gate: Semaphore::new(0),
        calls: AtomicUsize::new(0),
        entered: Notify::new(),
    });
    let running = state.clone();
    let task = tokio::spawn(async move {
        let mut clients = JoinSet::new();
        loop {
            tokio::select! {
                accepted=listener.accept()=>{
                    let Ok((socket,_))=accepted else { break; };
                    let state=running.clone();
                    clients.spawn(async move {
                        let mut session=Session::new_h1(Box::new(Stream::from(socket)));
                        if !session.as_downstream_mut().read_request().await.unwrap_or(false) { return; }
                        let image=session.req_header().uri.path()=="/v1/images/generations";
                        while session.read_request_body().await.ok().flatten().is_some() {}
                        state.calls.fetch_add(1,Ordering::AcqRel);
                        let mut status=state.status.load(Ordering::Acquire);
                        state.entered.notify_one();
                        if status==0 || status==602 { state.gate.acquire().await.unwrap().forget();status=if status==0 {200} else {403}; }
                    let body=if status==200 && image {
                            json!({"created":1,"data":[{"url":"https://example.test/fallback.png"}]})
                        } else if status==200 {
                            json!({"id":"chatcmpl-fixture","object":"chat.completion","created":1,"model":"fixture","choices":[{"index":0,"message":{"role":"assistant","content":"READY"},"finish_reason":"stop"}],"usage":{"prompt_tokens":2,"completion_tokens":1,"total_tokens":3}})
                        } else { json!({"error":{"message":"fixture rejection","type":"server_error","code":"fixture"}}) };
                    let bytes=if status==601 {
                        Bytes::from(format!("data: {}\n\n",json!({"id":"chatcmpl-fixture","object":"chat.completion.chunk","created":1,"model":"fixture","choices":[{"index":0,"delta":{"role":"assistant","content":"READY"},"finish_reason":null}]})))
                    } else { Bytes::from(body.to_string()) };
                    let mut header=ResponseHeader::build(if status==601 {200} else {status},None).unwrap();
                    header.insert_header("content-type",if status==601 {"text/event-stream"} else {"application/json"}).unwrap();
                        header.insert_header("content-length",bytes.len().to_string()).unwrap();
                        if session.write_response_header(Box::new(header),false).await.is_ok() {
                            let _=session.write_response_body(Some(bytes),true).await;
                        }
                    });
                }
                _=clients.join_next(),if !clients.is_empty()=>{}
            }
        }
    });
    (Server { base, task }, state)
}

fn config(a: &str, b: &str) -> Config {
    let mut config: Config =
        serde_yaml_ng::from_str(include_str!("../../../config/local.yaml")).unwrap();
    config.callers[0].token = SecretRef::Inline("fixture-client".into());
    let provider = ProviderId("mock-openai".into());
    config.providers.clear();
    config.providers.insert(
        provider.clone(),
        serde_json::from_value(json!({"kind":"open_ai","base_url":format!("{a}/v1")})).unwrap(),
    );
    let account = AccountId("mock-account".into());
    let mut first = config.accounts[&account].clone();
    first.provider = provider;
    first.credential = SecretRef::Inline("fixture-upstream".into());
    first.circuit_breaker = CircuitBreakerPolicy {
        enabled: true,
        failure_threshold: 1,
        open_timeout_ms: 60_000,
        half_open_max_probes: 1,
    };
    config.accounts.clear();
    config.accounts.insert(account.clone(), first.clone());
    let second_account = AccountId("second-account".into());
    let second_provider = ProviderId("second-provider".into());
    first.provider = second_provider.clone();
    config.accounts.insert(second_account.clone(), first);
    config.providers.insert(
        second_provider,
        serde_json::from_value(json!({"kind":"open_ai","base_url":format!("{b}/v1")})).unwrap(),
    );
    config.deployments.clear();
    for (id, account, priority) in [("first", account, 0), ("second", second_account, 1)] {
        config.deployments.insert(DeploymentId(id.into()),serde_json::from_value(json!({"account":account,"model":"fixture","capabilities":["chat","responses"],"priority":priority})).unwrap());
    }
    config.models.clear();
    config.models.insert(
        "agent-default".into(),
        serde_json::from_value(
            json!({"deployments":["first","second"],"retry":{"max_attempts":2,"backoff_ms":0}}),
        )
        .unwrap(),
    );
    config
}

async fn gateway(config: Config) -> (Server, Arc<ConfigStore>, Arc<Usage>, Arc<ExecutionEngine>) {
    gateway_shared(config, None).await
}

async fn gateway_shared(
    config: Config,
    shared: Option<Arc<muxwing_state::Store>>,
) -> (Server, Arc<ConfigStore>, Arc<Usage>, Arc<ExecutionEngine>) {
    let store = Arc::new(ConfigStore::new(
        Snapshot::compile(config, &ConfigCompiler::default()).unwrap(),
    ));
    let usage = Arc::new(Usage::default());
    let control = Arc::new(muxwing_core::control::ControlStatus::default());
    let metrics = Metrics::new(store.clone(), control.clone(), usage.clone());
    let mut registry =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut registry).unwrap();
    let mut policies = PolicyRegistry::default();
    register_builtin_policies(&mut policies).unwrap();
    let pool = AccountPool::new(Arc::new(policies));
    let pool = if let Some(shared) = shared {
        pool.with_shared(shared)
    } else {
        pool
    };
    let engine = Arc::new(ExecutionEngine::new(
        store.clone(),
        Arc::new(ObservedUsageSink::new(usage.clone(), metrics.clone())),
        Arc::new(registry),
        pool,
    ));
    let mut routes = RouteBuilder::default();
    handlers::inference::register(&mut routes, engine.clone());
    handlers::internal::register_metrics(&mut routes, metrics.clone());
    let gateway = Arc::new(
        Gateway::new(store.clone(), control, routes.build().unwrap())
            .with_metrics(metrics)
            .with_operator(Some("development".into())),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let mut clients = JoinSet::new();
        loop {
            tokio::select! {
                accepted=listener.accept()=>{
                    let Ok((socket,_))=accepted else { break; };let gateway=gateway.clone();
                    clients.spawn(async move {
                        let mut session=Session::new_h1(Box::new(Stream::from(socket)));
                        if session.as_downstream_mut().read_request().await.unwrap_or(false) {
                            let mut ctx=gateway.new_ctx();
                            let result=gateway.request_filter(&mut session,&mut ctx).await;
                            gateway.logging(&mut session,result.as_ref().err().map(|e|e.as_ref()),&mut ctx).await;
                            // Defensive repeated logging must not double-count.
                            gateway.logging(&mut session,None,&mut ctx).await;
                        }
                    });
                }
                _=clients.join_next(),if !clients.is_empty()=>{}
            }
        }
    });
    (Server { base, task }, store, usage, engine)
}

async fn call(base: &str) -> u16 {
    call_json(
        base,
        "/v1/chat/completions",
        json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}]}),
    )
    .await
}

async fn call_image(base: &str) -> u16 {
    call_json(
        base,
        "/v1/images/generations",
        json!({"model":"agent-default","prompt":"A red umbrella"}),
    )
    .await
}

async fn call_json(base: &str, path: &str, body: serde_json::Value) -> u16 {
    timeout(Duration::from_secs(3), async {
        let response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("{base}{path}"))
            .bearer_auth("fixture-client")
            .header("connection", "close")
            .json(&body)
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        response.bytes().await.unwrap();
        status
    })
    .await
    .unwrap()
}

async fn scrape(base: &str) -> String {
    let response = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .get(format!("{base}/internal/metrics"))
        .bearer_auth("fixture-client")
        .header("connection", "close")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers()["content-type"],
        "application/openmetrics-text; version=1.0.0; charset=utf-8"
    );
    let text = response.text().await.unwrap();
    assert!(text.ends_with("# EOF\n"));
    text
}

#[tokio::test]
async fn metrics_count_success_fallback_unknown_routes_and_protected_scrapes_once() {
    let (a, first) = upstream().await;
    let (b, _) = upstream().await;
    let (gateway, _, usage, _) = gateway(config(&a.base, &b.base)).await;
    assert_eq!(call(&gateway.base).await, 200);
    first.status.store(429, Ordering::Release);
    assert_eq!(call(&gateway.base).await, 200);
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    for path in ["/client-specific-secret-1", "/client-specific-secret-2"] {
        let response = client
            .get(format!("{}{path}", gateway.base))
            .bearer_auth("fixture-client")
            .header("connection", "close")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 404);
        response.bytes().await.unwrap();
    }
    let denied = client
        .get(format!("{}/internal/metrics", gateway.base))
        .header("connection", "close")
        .send()
        .await
        .unwrap();
    assert_eq!(denied.status(), 401);
    denied.bytes().await.unwrap();
    for _ in 0..2 {
        let text = scrape(&gateway.base).await;
        assert!(text.contains("muxwing_http_requests_total{method=\"POST\",route=\"/v1/chat/completions\",status=\"200\",outcome=\"succeeded\"} 2\n"));
        assert!(text.contains("muxwing_http_requests_total{method=\"GET\",route=\"unknown\",status=\"404\",outcome=\"failed\"} 2\n"));
        assert!(text.contains("muxwing_http_requests_total{method=\"GET\",route=\"/internal/metrics\",status=\"401\",outcome=\"failed\"} 1\n"));
        for (provider, account, status) in [
            ("mock-openai", "mock-account", "succeeded"),
            ("mock-openai", "mock-account", "failed"),
            ("second-provider", "second-account", "succeeded"),
        ] {
            assert!(text.contains(&format!("muxwing_attempts_total{{provider=\"{provider}\",account=\"{account}\",operation=\"chat/completions\",status=\"{status}\"}} 1\n")), "{text}");
        }
        assert!(text.contains("muxwing_retries_total{provider=\"second-provider\",account=\"second-account\",operation=\"chat/completions\"} 1\n"));
        assert!(text.contains("muxwing_http_duration_seconds_count{method=\"POST\",route=\"/v1/chat/completions\"} 2\n"));
        assert!(
            text.contains(
                "muxwing_http_inflight{method=\"POST\",route=\"/v1/chat/completions\"} 0\n"
            )
        );
        assert!(text.contains("muxwing_attempt_duration_seconds_count{provider=\"mock-openai\",account=\"mock-account\",operation=\"chat/completions\"} 2\n"));
        assert!(text.contains("muxwing_config_info{revision="));
        assert!(!text.contains("client-specific-secret"));
        assert!(!text.contains("request_id="));
        assert!(!text.contains("model="));
        assert!(!text.contains("muxwing_usage_oldest_pending_age_seconds "));
    }
    assert_eq!(
        usage
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.status.is_terminal())
            .count(),
        3
    );
}

#[test]
fn metrics_preserve_enqueue_errors_and_retire_removed_accounts_after_inflight_finishes() {
    let store = Arc::new(ConfigStore::new(
        Snapshot::compile(
            config("http://127.0.0.1:1", "http://127.0.0.1:2"),
            &ConfigCompiler::default(),
        )
        .unwrap(),
    ));
    let usage = Arc::new(Usage::default());
    let metrics = Metrics::new(store.clone(), Arc::default(), usage.clone());
    let observed = ObservedUsageSink::new(usage.clone(), metrics.clone());
    let mut event = UsageRecord {
        attempt_id: "private-attempt".into(),
        provider: "second-provider".into(),
        account: "second-account".into(),
        endpoint: "images/generations".into(),
        status: AttemptStatus::Running,
        ..Default::default()
    };
    observed
        .try_record(event.clone(), observed.try_reserve().unwrap())
        .unwrap();
    // Duplicate start and terminal notifications cannot inflate metrics.
    observed
        .try_record(event.clone(), observed.try_reserve().unwrap())
        .unwrap();
    usage.reject_terminal.store(true, Ordering::Release);
    event.status = AttemptStatus::Failed;
    event.elapsed_ms = 25;
    for _ in 0..2 {
        assert!(matches!(
            observed.try_record(event.clone(), observed.try_reserve().unwrap()),
            Err(UsageEnqueueError::Unavailable)
        ));
    }
    let text = metrics.render().unwrap();
    assert!(text.contains("muxwing_attempts_total{provider=\"second-provider\",account=\"second-account\",operation=\"images/generations\",status=\"failed\"} 1\n"));
    assert!(text.contains("muxwing_attempt_duration_seconds_count{provider=\"second-provider\",account=\"second-account\",operation=\"images/generations\"} 1\n"));
    assert!(!text.contains("muxwing_attempt_first_output_seconds_count{"));
    event.attempt_id = "another-private-attempt".into();
    event.status = AttemptStatus::Running;
    observed
        .try_record(event.clone(), observed.try_reserve().unwrap())
        .unwrap();
    let mut changed = store.snapshot().config.clone();
    changed.revision = "account-removed".into();
    changed.accounts.remove(&AccountId("second-account".into()));
    changed.deployments.remove(&DeploymentId("second".into()));
    changed
        .models
        .get_mut("agent-default")
        .unwrap()
        .deployments
        .retain(|d| d.0 != "second");
    store.publish(Snapshot::compile(changed, &ConfigCompiler::default()).unwrap());
    assert!(metrics.render().unwrap().contains("muxwing_attempt_inflight{provider=\"second-provider\",account=\"second-account\",operation=\"images/generations\"} 1\n"));
    event.status = AttemptStatus::Interrupted;
    assert!(
        observed
            .try_record(event, observed.try_reserve().unwrap())
            .is_err()
    );
    let text = metrics.render().unwrap();
    assert!(!text.contains("second-account"));
    assert!(text.contains("muxwing_config_info{revision=\"account-removed\"} 1\n"));
    assert_eq!(usage.metrics.reserved.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn http_failure_skips_primary_across_requests_and_policy_update_but_target_rotation_resets() {
    let (a, first) = upstream().await;
    let (b, second) = upstream().await;
    first.status.store(429, Ordering::Release);
    let (gateway, store, usage, _) = gateway(config(&a.base, &b.base)).await;
    assert_eq!(call(&gateway.base).await, 200);
    assert_eq!(
        (
            first.calls.load(Ordering::Acquire),
            second.calls.load(Ordering::Acquire)
        ),
        (1, 1)
    );
    assert_eq!(call(&gateway.base).await, 200);
    let mut changed = store.snapshot().config.clone();
    changed.revision = "policy-update".into();
    changed
        .accounts
        .get_mut(&AccountId("mock-account".into()))
        .unwrap()
        .circuit_breaker
        .failure_threshold = 10;
    changed
        .accounts
        .get_mut(&AccountId("mock-account".into()))
        .unwrap()
        .weight = 99;
    store.publish(Snapshot::compile(changed.clone(), &ConfigCompiler::default()).unwrap());
    assert_eq!(call(&gateway.base).await, 200);
    assert_eq!(
        (
            first.calls.load(Ordering::Acquire),
            second.calls.load(Ordering::Acquire)
        ),
        (1, 3)
    );
    first.status.store(200, Ordering::Release);
    changed.revision = "credential-rotation".into();
    changed
        .accounts
        .get_mut(&AccountId("mock-account".into()))
        .unwrap()
        .credential_generation += 1;
    store.publish(Snapshot::compile(changed, &ConfigCompiler::default()).unwrap());
    assert_eq!(call(&gateway.base).await, 200);
    assert_eq!(
        (
            first.calls.load(Ordering::Acquire),
            second.calls.load(Ordering::Acquire)
        ),
        (2, 3)
    );
    let events = usage.events.lock().unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.status != muxwing_core::usage::AttemptStatus::Running)
            .count(),
        5
    );
}

#[tokio::test]
async fn http_half_open_proves_recovery_with_an_actual_upstream_request() {
    let (a, first) = upstream().await;
    let (b, second) = upstream().await;
    first.status.store(429, Ordering::Release);
    let mut configured = config(&a.base, &b.base);
    configured
        .accounts
        .get_mut(&AccountId("mock-account".into()))
        .unwrap()
        .circuit_breaker
        .open_timeout_ms = 100;
    let (gateway, _, _, _) = gateway(configured).await;
    assert_eq!(call(&gateway.base).await, 200);
    first.status.store(200, Ordering::Release);
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(call(&gateway.base).await, 200);
    assert_eq!(call(&gateway.base).await, 200);
    assert_eq!(
        (
            first.calls.load(Ordering::Acquire),
            second.calls.load(Ordering::Acquire)
        ),
        (3, 1)
    );
}

#[tokio::test]
async fn all_open_targets_return_a_standard_error_without_allocating_an_upstream_attempt() {
    let (a, first) = upstream().await;
    let (b, second) = upstream().await;
    first.status.store(429, Ordering::Release);
    second.status.store(429, Ordering::Release);
    let (gateway, _, usage, engine) = gateway(config(&a.base, &b.base)).await;
    assert_eq!(call(&gateway.base).await, 429);
    let response = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap()
        .post(format!("{}/v1/chat/completions", gateway.base))
        .bearer_auth("fixture-client")
        .header("connection", "close")
        .json(&json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 503);
    let error: serde_json::Value = response.json().await.unwrap();
    assert_eq!(error["error"]["code"], "upstream_circuit_open");
    assert_eq!(
        (
            first.calls.load(Ordering::Acquire),
            second.calls.load(Ordering::Acquire)
        ),
        (1, 1)
    );
    assert_eq!(
        usage
            .events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| event.status.is_terminal())
            .count(),
        2
    );
    assert_eq!(usage.metrics.reserved.load(Ordering::Acquire), 0);
    assert_eq!(engine.admission.active(), 0);
}

#[tokio::test]
async fn automatic_failover_trips_only_the_failed_target_without_enumerating_statuses() {
    for status in [401, 402, 403, 404, 418, 500, 502, 503, 504, 529, 599] {
        let (a, first) = upstream().await;
        let (b, second) = upstream().await;
        first.status.store(status, Ordering::Release);
        let (gateway, _, usage, engine) = gateway(config(&a.base, &b.base)).await;
        for _ in 0..3 {
            assert_eq!(call(&gateway.base).await, 200);
        }
        assert_eq!(first.calls.load(Ordering::Acquire), 1);
        assert_eq!(second.calls.load(Ordering::Acquire), 3);
        let events = usage.events.lock().unwrap();
        let failed = events
            .iter()
            .find(|event| event.upstream_status == Some(status))
            .unwrap();
        if matches!(status, 401 | 402) {
            assert_eq!(failed.acceptance, "rejected");
        }
        assert_eq!(usage.metrics.reserved.load(Ordering::Acquire), 0);
        assert_eq!(engine.admission.active(), 0);
    }
}

#[tokio::test]
async fn image_server_failures_fallback_then_open_only_the_failed_target_at_threshold() {
    for status in [500, 503, 504] {
        let (a, first) = upstream().await;
        let (b, second) = upstream().await;
        first.status.store(status, Ordering::Release);
        let mut initial = config(&a.base, &b.base);
        for deployment in initial.deployments.values_mut() {
            deployment.capabilities.insert(Capability::Images);
        }
        initial
            .accounts
            .get_mut(&AccountId("mock-account".into()))
            .unwrap()
            .circuit_breaker
            .failure_threshold = 3;
        let (gateway, _, usage, engine) = gateway(initial).await;
        for index in 0..6 {
            assert_eq!(call_image(&gateway.base).await, 200);
            assert_eq!(first.calls.load(Ordering::Acquire), (index + 1).min(3));
            assert_eq!(second.calls.load(Ordering::Acquire), index + 1);
            assert_eq!(engine.admission.active(), 0);
            assert_eq!(usage.metrics.reserved.load(Ordering::Acquire), 0);
        }
    }
}

#[tokio::test]
async fn image_http_failure_policy_hot_reloads_without_changing_ambiguous_replay() {
    let (a, first) = upstream().await;
    let (b, second) = upstream().await;
    first.status.store(503, Ordering::Release);
    let mut initial = config(&a.base, &b.base);
    for account in initial.accounts.values_mut() {
        account.circuit_breaker.enabled = false;
    }
    for deployment in initial.deployments.values_mut() {
        deployment.capabilities.insert(Capability::Images);
    }
    let (gateway, store, usage, engine) = gateway(initial).await;
    for (index, (policy, statuses, expected)) in [
        (json!({"unknown_max_fallbacks":0}), vec![], 200),
        (json!({"mode":"status_codes"}), vec![], 503),
        (
            json!({"rules":[{"status":503,"classify_as":"request"}]}),
            vec![],
            503,
        ),
        (json!({}), vec![], 200),
        (json!({"mode":"status_codes"}), vec![503], 200),
        (json!({"mode":"status_codes"}), vec![504], 503),
    ]
    .into_iter()
    .enumerate()
    {
        let mut updated = store.snapshot().config.clone();
        updated.revision = format!("image-http-policy-{index}");
        let retry = &mut updated.models.get_mut("agent-default").unwrap().retry;
        assert!(!retry.replay_ambiguous_images);
        assert!(!retry.replay_ambiguous_text);
        retry.http_failure = serde_json::from_value(policy).unwrap();
        retry.status_codes = statuses.into_iter().collect();
        store
            .replace_yaml(
                &serde_yaml_ng::to_string(&updated).unwrap(),
                &ConfigCompiler::default(),
            )
            .unwrap();
        assert_eq!(call_image(&gateway.base).await, expected, "policy {index}");
        assert_eq!(engine.admission.active(), 0);
        assert_eq!(usage.metrics.reserved.load(Ordering::Acquire), 0);
    }
    assert_eq!(first.calls.load(Ordering::Acquire), 6);
    assert_eq!(second.calls.load(Ordering::Acquire), 3);
}

#[tokio::test]
async fn http_invalid_requests_do_not_trip_or_silently_fallback() {
    let (a, first) = upstream().await;
    let (b, second) = upstream().await;
    let (gateway, _, _, _) = gateway(config(&a.base, &b.base)).await;
    for (status, expected) in [(400, 400), (422, 422), (451, 502)] {
        first.status.store(status, Ordering::Release);
        assert_eq!(call(&gateway.base).await, expected);
        assert_eq!(call(&gateway.base).await, expected);
    }
    assert_eq!(
        (
            first.calls.load(Ordering::Acquire),
            second.calls.load(Ordering::Acquire)
        ),
        (6, 0)
    );
}

#[tokio::test]
async fn http_client_cancellation_releases_admission_without_poisoning_primary() {
    let (a, first) = upstream().await;
    let (b, second) = upstream().await;
    first.status.store(0, Ordering::Release);
    let (gateway, _, _, engine) = gateway(config(&a.base, &b.base)).await;
    let base = gateway.base.clone();
    let request = tokio::spawn(async move { call(&base).await });
    timeout(Duration::from_secs(2), first.entered.notified())
        .await
        .unwrap();
    request.abort();
    let _ = request.await;
    timeout(Duration::from_secs(2), async {
        while engine.admission.active() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    first.status.store(200, Ordering::Release);
    assert_eq!(call(&gateway.base).await, 200);
    assert_eq!(
        (
            first.calls.load(Ordering::Acquire),
            second.calls.load(Ordering::Acquire)
        ),
        (2, 0)
    );
    first.gate.add_permits(1);
}

#[tokio::test]
async fn http_failure_rules_and_unknown_budget_hot_reload_on_the_running_gateway() {
    let (a, first) = upstream().await;
    let (b, second) = upstream().await;
    first.status.store(403, Ordering::Release);
    let mut initial = config(&a.base, &b.base);
    for account in initial.accounts.values_mut() {
        account.circuit_breaker.enabled = false;
    }
    let (gateway, store, usage, engine) = gateway(initial).await;
    let pinned = store.snapshot();
    for (index, (policy, expected)) in [
        (json!({"unknown_max_fallbacks":0}), 502),
        (json!({"unknown_max_fallbacks":1}), 200),
        (json!({"rules":[{"status":403,"code":"fixture","classify_as":"request"}]}), 502),
        (json!({"unknown_max_fallbacks":0,"rules":[{"status":403,"code":"fixture","classify_as":"availability"}]}), 200),
        (json!({"unknown_max_fallbacks":0,"rules":[{"status":403,"code":"fixture","classify_as":"authentication"}]}), 200),
        (json!({"mode":"status_codes"}), 502),
    ].into_iter().enumerate() {
        let mut config = store.snapshot().config.clone();
        config.revision = format!("failure-policy-{index}");
        let retry = &mut config.models.get_mut("agent-default").unwrap().retry;
        retry.http_failure = serde_json::from_value(policy).unwrap();
        retry.status_codes.clear();
        store.replace_yaml(&serde_yaml_ng::to_string(&config).unwrap(), &ConfigCompiler::default()).unwrap();
        assert_eq!(call(&gateway.base).await, expected, "policy {index}");
        assert_eq!(engine.admission.active(), 0);
        assert_eq!(usage.metrics.reserved.load(Ordering::Acquire), 0);
    }
    assert_eq!(first.calls.load(Ordering::Acquire), 6);
    assert_eq!(second.calls.load(Ordering::Acquire), 3);
    assert!(
        pinned.config.models["agent-default"]
            .retry
            .http_failure
            .rules
            .is_empty()
    );
    let mut invalid = store.snapshot().config.clone();
    invalid
        .models
        .get_mut("agent-default")
        .unwrap()
        .retry
        .http_failure =
        serde_json::from_value(json!({"rules":[{"classify_as":"authentication"}]})).unwrap();
    assert!(
        store
            .replace_yaml(
                &serde_yaml_ng::to_string(&invalid).unwrap(),
                &ConfigCompiler::default()
            )
            .is_err()
    );
    assert_eq!(store.snapshot().config.revision, "failure-policy-5");
}

#[tokio::test]
async fn failure_policy_hot_reload_preserves_the_inflight_request_snapshot() {
    let (a, first) = upstream().await;
    let (b, second) = upstream().await;
    let mut initial = config(&a.base, &b.base);
    for account in initial.accounts.values_mut() {
        account.circuit_breaker.enabled = false;
    }
    initial
        .models
        .get_mut("agent-default")
        .unwrap()
        .retry
        .replay_ambiguous_text = true;
    let (gateway, store, usage, _) = gateway(initial).await;
    first.status.store(602, Ordering::Release);
    let base = gateway.base.clone();
    let pending = tokio::spawn(async move { call(&base).await });
    timeout(Duration::from_secs(2), first.entered.notified())
        .await
        .unwrap();
    let mut updated = store.snapshot().config.clone();
    updated
        .models
        .get_mut("agent-default")
        .unwrap()
        .retry
        .http_failure
        .unknown_max_fallbacks = 0;
    store
        .replace_yaml(
            &serde_yaml_ng::to_string(&updated).unwrap(),
            &ConfigCompiler::default(),
        )
        .unwrap();
    first.gate.add_permits(1);
    assert_eq!(pending.await.unwrap(), 200);
    first.status.store(403, Ordering::Release);
    assert_eq!(call(&gateway.base).await, 502);
    assert_eq!(first.calls.load(Ordering::Acquire), 2);
    assert_eq!(second.calls.load(Ordering::Acquire), 1);
    assert_eq!(usage.metrics.reserved.load(Ordering::Acquire), 0);
}

#[test]
fn pool_isolates_operations_and_target_generations_and_preserves_affinity() {
    let config = config("http://localhost:9001", "http://localhost:9002");
    let mut policies = PolicyRegistry::default();
    register_builtin_policies(&mut policies).unwrap();
    let pool = AccountPool::new(Arc::new(policies));
    let required = RouteRequirements {
        model: "agent-default".into(),
        capabilities: BTreeSet::from([Capability::Chat]),
        affinity: Some(DeploymentId("first".into())),
        route_plan: None,
    };
    let old = Snapshot::compile(config.clone(), &ConfigCompiler::default()).unwrap();
    let mut late = pool
        .select(&old, Operation::Chat, &required, &BTreeSet::new())
        .unwrap();
    let mut failure = pool
        .select(&old, Operation::Chat, &required, &BTreeSet::new())
        .unwrap();
    failure
        .health
        .finish(CircuitOutcome::Failure { retry_after: None });
    assert!(matches!(
        pool.select(&old, Operation::Chat, &required, &BTreeSet::new()),
        Err(RouteError::CircuitOpen)
    ));
    assert!(
        pool.select(&old, Operation::Responses, &required, &BTreeSet::new())
            .is_ok()
    );
    let mut changed = config;
    changed
        .accounts
        .get_mut(&AccountId("mock-account".into()))
        .unwrap()
        .credential_generation += 1;
    let new = Snapshot::compile(changed, &ConfigCompiler::default()).unwrap();
    pool.retire_removed(&new);
    let mut new_failure = pool
        .select(&new, Operation::Chat, &required, &BTreeSet::new())
        .unwrap();
    new_failure
        .health
        .finish(CircuitOutcome::Failure { retry_after: None });
    late.health.finish(CircuitOutcome::Success);
    assert!(matches!(
        pool.select(&new, Operation::Chat, &required, &BTreeSet::new()),
        Err(RouteError::CircuitOpen)
    ));
}

#[tokio::test]
async fn http_first_content_timeout_trips_health_without_ambiguous_replay() {
    let (a, first) = upstream().await;
    let (b, second) = upstream().await;
    first.status.store(0, Ordering::Release);
    let mut configured = config(&a.base, &b.base);
    configured
        .models
        .get_mut("agent-default")
        .unwrap()
        .retry
        .read_idle_timeout_ms = 50;
    let (gateway, _, _, _) = gateway(configured).await;
    assert_eq!(call(&gateway.base).await, 504);
    assert_eq!(
        (
            first.calls.load(Ordering::Acquire),
            second.calls.load(Ordering::Acquire)
        ),
        (1, 0)
    );
    assert_eq!(call(&gateway.base).await, 200);
    assert_eq!(
        (
            first.calls.load(Ordering::Acquire),
            second.calls.load(Ordering::Acquire)
        ),
        (1, 1)
    );
    first.gate.add_permits(1);
}

#[tokio::test]
async fn http_output_then_truncated_sse_trips_health_and_never_replays_that_request() {
    let (a, first) = upstream().await;
    let (b, second) = upstream().await;
    first.status.store(601, Ordering::Release);
    let (gateway, _, _, _) = gateway(config(&a.base, &b.base)).await;
    let (output,failed)=timeout(Duration::from_secs(3),async {
        let mut response=reqwest::Client::builder().no_proxy().build().unwrap()
            .post(format!("{}/v1/chat/completions",gateway.base)).bearer_auth("fixture-client")
            .json(&json!({"model":"agent-default","stream":true,"messages":[{"role":"user","content":"hello"}]}))
            .send().await.unwrap();
        assert_eq!(response.status(),200);
        let mut bytes=Vec::new();let mut failed=false;
        loop { match response.chunk().await {
            Ok(Some(chunk))=>{assert!(bytes.len()+chunk.len()<=16384);bytes.extend_from_slice(&chunk);}
            Ok(None)=>break,
            Err(_)=>{failed=true;break;}
        }}
        (String::from_utf8(bytes).unwrap(),failed)
    }).await.unwrap();
    assert!(output.contains("READY"));
    assert!(failed);
    assert!(!output.contains("[DONE]"));
    let metrics = scrape(&gateway.base).await;
    assert!(metrics.contains("muxwing_http_requests_total{method=\"POST\",route=\"/v1/chat/completions\",status=\"200\",outcome=\"failed\"} 1\n"));
    assert_eq!(
        (
            first.calls.load(Ordering::Acquire),
            second.calls.load(Ordering::Acquire)
        ),
        (1, 0)
    );
    assert_eq!(call(&gateway.base).await, 200);
    assert_eq!(
        (
            first.calls.load(Ordering::Acquire),
            second.calls.load(Ordering::Acquire)
        ),
        (1, 1)
    );
}
