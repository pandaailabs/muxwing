use super::*;

pub(super) fn stores() -> (Arc<muxwing_state::Store>, Arc<muxwing_state::Store>) {
    let url = std::env::var("MUXWING_TEST_REDIS_URL").unwrap();
    let config = muxwing_state::Config {
        namespace: format!("muxwing-http-test-{}", uuid::Uuid::new_v4()),
        timeout_ms: 200,
        ..Default::default()
    };
    (
        muxwing_state::Store::new(&url, &config).unwrap(),
        muxwing_state::Store::new(&url, &config).unwrap(),
    )
}

#[tokio::test]
#[ignore = "requires an explicit real Redis via MUXWING_TEST_REDIS_URL"]
async fn separate_gateways_share_upstream_rejection_and_recovery() {
    for status in [401, 402, 429] {
        let (a, first) = upstream().await;
        let (b, second) = upstream().await;
        let mut cfg = config(&a.base, &b.base);
        for account in cfg.accounts.values_mut() {
            account.circuit_breaker.open_timeout_ms = 150;
        }
        let (ra, rb) = stores();
        let (ga, _, _, _) = gateway_shared(cfg.clone(), Some(ra)).await;
        let (gb, _, _, _) = gateway_shared(cfg, Some(rb)).await;
        first.status.store(status, Ordering::Release);
        assert_eq!(call(&ga.base).await, 200);
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(call(&gb.base).await, 200);
        assert_eq!(
            first.calls.load(Ordering::Acquire),
            1,
            "other Pod must bypass the rejected deployment"
        );
        assert_eq!(second.calls.load(Ordering::Acquire), 2);
        first.status.store(200, Ordering::Release);
        tokio::time::sleep(Duration::from_millis(180)).await;
        assert_eq!(call(&gb.base).await, 200);
        assert_eq!(first.calls.load(Ordering::Acquire), 2);
    }
}

#[tokio::test]
#[ignore = "requires an explicit real Redis via MUXWING_TEST_REDIS_URL"]
async fn separate_gateways_obey_one_account_budget_and_release_on_cancellation() {
    let (up, state) = upstream().await;
    let mut cfg = config(&up.base, &up.base);
    cfg.models
        .get_mut("agent-default")
        .unwrap()
        .deployments
        .truncate(1);
    let account = cfg
        .accounts
        .get_mut(&AccountId("mock-account".into()))
        .unwrap();
    account.global_max_concurrency = Some(1);
    account.circuit_breaker.enabled = false;
    let (ra, rb) = stores();
    let (ga, _, _, _) = gateway_shared(cfg.clone(), Some(ra)).await;
    let (gb, _, _, _) = gateway_shared(cfg, Some(rb)).await;
    state.status.store(0, Ordering::Release);
    let base = ga.base.clone();
    let first = tokio::spawn(async move { call(&base).await });
    timeout(Duration::from_secs(2), state.entered.notified())
        .await
        .unwrap();
    let base = gb.base.clone();
    let second = tokio::spawn(async move { call(&base).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(state.calls.load(Ordering::Acquire), 1);
    first.abort();
    let _ = first.await;
    timeout(Duration::from_secs(2), state.entered.notified())
        .await
        .unwrap();
    assert_eq!(state.calls.load(Ordering::Acquire), 2);
    state.gate.add_permits(2);
    assert_eq!(second.await.unwrap(), 200);
}
