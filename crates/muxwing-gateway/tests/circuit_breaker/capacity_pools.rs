use super::*;

struct CapacityBackend {
    calls: AtomicUsize,
    active: AtomicUsize,
    peak: AtomicUsize,
    gate: Semaphore,
    models: Mutex<BTreeSet<String>>,
}
struct Active(Arc<CapacityBackend>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::AcqRel);
    }
}

async fn backend() -> (Server, Arc<CapacityBackend>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let state = Arc::new(CapacityBackend {
        calls: AtomicUsize::new(0),
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        gate: Semaphore::new(0),
        models: Mutex::default(),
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
                        let mut body=Vec::new();
                        while let Some(chunk)=session.read_request_body().await.unwrap() { body.extend_from_slice(&chunk); }
                        let input: serde_json::Value=serde_json::from_slice(&body).unwrap();
                        assert!(input.get("muxwing").is_none());
                        state.models.lock().unwrap().insert(input["model"].as_str().unwrap().into());
                        let active=state.active.fetch_add(1,Ordering::AcqRel)+1;
                        let guard=Active(state.clone());
                        state.peak.fetch_max(active,Ordering::AcqRel);
                        state.calls.fetch_add(1,Ordering::AcqRel);
                        state.gate.acquire().await.unwrap().forget();
                        let body=json!({"id":"capacity","choices":[{"index":0,"message":{"role":"assistant","content":"READY"},"finish_reason":"stop"}]}).to_string();
                        // Work ends before writing its result; a new request can now run.
                        drop(guard);
                        let mut header=ResponseHeader::build(200,None).unwrap();
                        header.insert_header("content-type","application/json").unwrap();
                        header.insert_header("content-length",body.len().to_string()).unwrap();
                        if session.write_response_header(Box::new(header),false).await.is_ok() {
                            let _=session.write_response_body(Some(body.into()),true).await;
                        }
                    });
                }
                _=clients.join_next(),if !clients.is_empty()=>{}
            }
        }
    });
    (Server { base, task }, state)
}

fn config_pool(primary: &str, backup: &str, limit: usize) -> Config {
    let mut cfg = config(primary, backup);
    cfg.capacity_pools.insert(
        "gpu".into(),
        muxwing_config::CapacityPool {
            max_concurrency: limit,
        },
    );
    let first_id = DeploymentId("first".into());
    let mut first = cfg.deployments[&first_id].clone();
    first.capacity_pool = Some("gpu".into());
    first.model = "local-one".into();
    first.labels = [("allowed".into(), "yes".into())].into();
    cfg.deployments.insert(first_id.clone(), first.clone());
    let other_account = AccountId("alias-account".into());
    cfg.accounts
        .insert(other_account.clone(), cfg.accounts[&first.account].clone());
    first.account = other_account;
    first.model = "local-two".into();
    cfg.deployments.insert(DeploymentId("alias".into()), first);
    cfg.deployments
        .get_mut(&DeploymentId("second".into()))
        .unwrap()
        .labels = [("allowed".into(), "yes".into())].into();
    cfg.routing =
        serde_json::from_value(json!({"labels":{"kind":{"values":["generic"]}}})).unwrap();
    let group = cfg.models.get_mut("agent-default").unwrap();
    group.retry.total_timeout_ms = 10_000;
    group.retry.max_attempts = 1; // Capacity spillover must not consume an upstream attempt.
    group.capacity.on_full = muxwing_config::OnFull::Reject;
    group.routing = Some(serde_json::from_value(json!({"unmatched":"reject","rules":[{"id":"allowed","when":{"kind":{"eq":"generic"}},"select":{"allowed":{"eq":"yes"}}}]})).unwrap());
    let mut alias = group.clone();
    alias.deployments[0] = DeploymentId("alias".into());
    cfg.models.insert("alias-model".into(), alias);
    cfg
}

async fn wait_count(count: &AtomicUsize, expected: usize) {
    timeout(Duration::from_secs(2), async {
        while count.load(Ordering::Acquire) != expected {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected {expected}, got {}", count.load(Ordering::Acquire)));
}

async fn routed_call(base: &str, alias: bool) -> u16 {
    call_json(
        base,
        "/v1/chat/completions",
        json!({
            "model":if alias {"alias-model"} else {"agent-default"},
            "messages":[{"role":"user","content":"hello"}],
            "muxwing":{"routing":{"labels":{"kind":"generic"}}}
        }),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an explicit real Redis via MUXWING_TEST_REDIS_URL"]
async fn shared_capacity_pool_limits_two_gateways_accounts_and_models_to_sixteen() {
    let (main, state) = backend().await;
    let (backup, backup_state) = upstream().await;
    let cfg = config_pool(&main.base, &backup.base, 16);
    let (ra, rb) = shared_coordination::stores();
    let (a, _, ua, ea) = gateway_shared(cfg.clone(), Some(ra)).await;
    let (b, _, ub, eb) = gateway_shared(cfg, Some(rb)).await;
    let mut pending = JoinSet::new();
    for i in 0..16 {
        let base = if i % 2 == 0 {
            a.base.clone()
        } else {
            b.base.clone()
        };
        pending.spawn(async move { routed_call(&base, i % 2 != 0).await });
    }
    wait_count(&state.calls, 16).await;
    assert_eq!(state.active.load(Ordering::Acquire), 16);
    assert_eq!(state.models.lock().unwrap().len(), 2);
    let mut overflow = JoinSet::new();
    for i in 0..48 {
        let base = if i % 2 == 0 {
            a.base.clone()
        } else {
            b.base.clone()
        };
        overflow.spawn(async move { routed_call(&base, i % 3 == 0).await });
    }
    while let Some(result) = overflow.join_next().await {
        assert_eq!(result.unwrap(), 200);
    }
    assert_eq!(backup_state.calls.load(Ordering::Acquire), 48);
    assert_eq!(state.calls.load(Ordering::Acquire), 16);
    state.gate.add_permits(1);
    assert_eq!(pending.join_next().await.unwrap().unwrap(), 200);
    // Wait for the asynchronous permit release to be acknowledged by Redis.
    wait_count(&state.active, 15).await;
    tokio::time::sleep(Duration::from_millis(30)).await;
    let base = b.base.clone();
    pending.spawn(async move { routed_call(&base, false).await });
    wait_count(&state.calls, 17).await;
    assert_eq!(state.active.load(Ordering::Acquire), 16);
    assert_eq!(backup_state.calls.load(Ordering::Acquire), 48);
    state.gate.add_permits(16);
    while let Some(result) = pending.join_next().await {
        assert_eq!(result.unwrap(), 200);
    }
    assert_eq!(state.peak.load(Ordering::Acquire), 16);
    assert_eq!(ea.admission.active(), 0);
    assert_eq!(eb.admission.active(), 0);
    for usage in [&ua, &ub] {
        let events = usage.events.lock().unwrap();
        assert!(
            events
                .iter()
                .filter(|e| e.status.is_terminal())
                .all(|e| e.status == AttemptStatus::Succeeded)
        );
    }
    assert_eq!(
        ua.events.lock().unwrap().len() + ub.events.lock().unwrap().len(),
        65 * 2
    );
}

#[tokio::test]
#[ignore = "requires an explicit real Redis via MUXWING_TEST_REDIS_URL"]
async fn pool_limit_hot_decrease_and_increase_preserve_inflight_owners() {
    let (main, state) = backend().await;
    let (backup, backup_state) = upstream().await;
    let cfg = config_pool(&main.base, &backup.base, 4);
    let (ra, rb) = shared_coordination::stores();
    let (a, ca, _, _) = gateway_shared(cfg.clone(), Some(ra)).await;
    let (b, cb, _, _) = gateway_shared(cfg, Some(rb)).await;
    let mut pending = JoinSet::new();
    for i in 0..4 {
        let base = if i % 2 == 0 {
            a.base.clone()
        } else {
            b.base.clone()
        };
        pending.spawn(async move { routed_call(&base, i % 2 != 0).await });
    }
    wait_count(&state.calls, 4).await;
    let update = |limit| {
        for store in [&ca, &cb] {
            let mut cfg = store.snapshot().config.clone();
            cfg.revision = format!("pool-{limit}");
            cfg.capacity_pools.get_mut("gpu").unwrap().max_concurrency = limit;
            store
                .replace_yaml(
                    &serde_yaml_ng::to_string(&cfg).unwrap(),
                    &ConfigCompiler::default(),
                )
                .unwrap();
        }
    };
    update(2);
    assert_eq!(routed_call(&a.base, false).await, 200);
    assert_eq!(routed_call(&b.base, true).await, 200);
    assert_eq!(state.active.load(Ordering::Acquire), 4); // No cancellation on shrink.
    assert_eq!(backup_state.calls.load(Ordering::Acquire), 2);
    state.gate.add_permits(3);
    for _ in 0..3 {
        assert_eq!(pending.join_next().await.unwrap().unwrap(), 200);
    }
    tokio::time::sleep(Duration::from_millis(30)).await;
    let base = a.base.clone();
    pending.spawn(async move { routed_call(&base, false).await });
    wait_count(&state.calls, 5).await;
    update(4);
    for i in 0..2 {
        let base = b.base.clone();
        pending.spawn(async move { routed_call(&base, i != 0).await });
    }
    wait_count(&state.calls, 7).await;
    assert_eq!(state.active.load(Ordering::Acquire), 4);
    assert_eq!(backup_state.calls.load(Ordering::Acquire), 2);
    state.gate.add_permits(4);
    while let Some(result) = pending.join_next().await {
        assert_eq!(result.unwrap(), 200);
    }
    assert_eq!(state.peak.load(Ordering::Acquire), 4);
}

#[tokio::test]
async fn redis_outage_spills_to_unconstrained_target_but_never_bypasses_labels() {
    let (main, state) = upstream().await;
    let (backup, backup_state) = upstream().await;
    let cfg = config_pool(&main.base, &backup.base, 1);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let store = muxwing_state::Store::new(
        &format!("redis://{}/", listener.local_addr().unwrap()),
        &muxwing_state::Config {
            timeout_ms: 20,
            ..Default::default()
        },
    )
    .unwrap();
    let (g, config, _, _) = gateway_shared(cfg, Some(store)).await;
    assert_eq!(routed_call(&g.base, false).await, 200);
    assert_eq!(state.calls.load(Ordering::Acquire), 0);
    assert_eq!(backup_state.calls.load(Ordering::Acquire), 1);
    let mut cfg = config.snapshot().config.clone();
    cfg.deployments
        .get_mut(&DeploymentId("second".into()))
        .unwrap()
        .labels
        .insert("allowed".into(), "no".into());
    config
        .replace_yaml(
            &serde_yaml_ng::to_string(&cfg).unwrap(),
            &ConfigCompiler::default(),
        )
        .unwrap();
    assert_eq!(routed_call(&g.base, false).await, 503);
    assert_eq!(state.calls.load(Ordering::Acquire), 0);
    assert_eq!(backup_state.calls.load(Ordering::Acquire), 1);
}

#[tokio::test]
#[ignore = "requires an explicit real Redis via MUXWING_TEST_REDIS_URL"]
async fn full_pool_reject_and_bounded_wait_do_not_call_upstream_or_open_circuit() {
    let (main, state) = upstream().await;
    let (backup, _) = upstream().await;
    let mut cfg = config_pool(&main.base, &backup.base, 1);
    cfg.models
        .get_mut("agent-default")
        .unwrap()
        .deployments
        .truncate(1);
    let (ra, rb) = shared_coordination::stores();
    let owner = ra
        .capacity_pool(b"gpu", 1, Duration::from_secs(10))
        .await
        .unwrap()
        .unwrap();
    let (g, config, usage, _) = gateway_shared(cfg, Some(rb)).await;
    let start = tokio::time::Instant::now();
    assert_eq!(routed_call(&g.base, false).await, 429);
    assert!(start.elapsed() < Duration::from_millis(200));
    let mut cfg = config.snapshot().config.clone();
    cfg.models.get_mut("agent-default").unwrap().capacity = muxwing_config::CapacityPolicy {
        on_full: muxwing_config::OnFull::Wait,
        max_wait_ms: Some(80),
    };
    config
        .replace_yaml(
            &serde_yaml_ng::to_string(&cfg).unwrap(),
            &ConfigCompiler::default(),
        )
        .unwrap();
    let start = tokio::time::Instant::now();
    assert_eq!(routed_call(&g.base, false).await, 429);
    assert!(
        start.elapsed() >= Duration::from_millis(70)
            && start.elapsed() < Duration::from_millis(500)
    );
    assert_eq!(state.calls.load(Ordering::Acquire), 0);
    assert!(usage.events.lock().unwrap().is_empty());
    owner.release().await;
    assert_eq!(routed_call(&g.base, false).await, 200);
    assert_eq!(state.calls.load(Ordering::Acquire), 1);
}

#[tokio::test]
#[ignore = "requires an explicit real Redis via MUXWING_TEST_REDIS_URL"]
async fn full_pool_releases_account_lease_before_spilling_to_same_account_model() {
    let (main, state) = upstream().await;
    let mut cfg = config_pool(&main.base, &main.base, 1);
    let account = AccountId("mock-account".into());
    cfg.accounts
        .get_mut(&account)
        .unwrap()
        .global_max_concurrency = Some(1);
    cfg.deployments
        .get_mut(&DeploymentId("second".into()))
        .unwrap()
        .account = account;
    let (ra, rb) = shared_coordination::stores();
    let held = ra
        .capacity_pool(b"gpu", 1, Duration::from_secs(5))
        .await
        .unwrap()
        .unwrap();
    let (g, _, usage, _) = gateway_shared(cfg, Some(rb)).await;
    assert_eq!(routed_call(&g.base, false).await, 200);
    assert_eq!(state.calls.load(Ordering::Acquire), 1);
    {
        let events = usage.events.lock().unwrap();
        assert_eq!(events.len(), 2);
        assert_eq!(events[1].requested_model, "fixture");
    }
    held.release().await;
}
