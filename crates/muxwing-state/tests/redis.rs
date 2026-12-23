#![cfg(feature = "redis")]
use muxwing_core::routing::circuit::CircuitBreakerPolicy;
use muxwing_state::{Config, Store, circuit::Outcome};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

fn stores() -> (Arc<Store>, Arc<Store>) {
    let url =
        std::env::var("MUXWING_TEST_REDIS_URL").expect("explicit isolated Redis URL required");
    let config = Config {
        namespace: format!("muxwing-test-{}", uuid::Uuid::new_v4()),
        timeout_ms: 200,
        ..Config::default()
    };
    (
        Store::new(&url, &config).unwrap(),
        Store::new(&url, &config).unwrap(),
    )
}

#[tokio::test]
#[ignore = "requires an explicit real Redis via MUXWING_TEST_REDIS_URL"]
async fn lease_owner_expiry_and_atomic_publication_are_shared() {
    let (a, b) = stores();
    let base = a.key("cache", b"same-prefix");
    let lock = format!("{base}:lock");
    let data = format!("{base}:record");
    let old = a
        .lease(&lock, Duration::from_millis(100))
        .await
        .unwrap()
        .unwrap();
    assert!(
        b.lease(&lock, Duration::from_secs(2))
            .await
            .unwrap()
            .is_none()
    );
    tokio::time::sleep(Duration::from_millis(150)).await;
    let new = b
        .lease(&lock, Duration::from_secs(2))
        .await
        .unwrap()
        .unwrap();
    assert!(
        !old.publish(&data, "old", Duration::from_secs(2))
            .await
            .unwrap()
    );
    assert!(
        a.lease(&lock, Duration::from_secs(2))
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        new.publish(&data, "new", Duration::from_secs(2))
            .await
            .unwrap()
    );
    assert_eq!(a.get(&data).await.unwrap().as_deref(), Some("new"));
    a.delete_if(&data, "old").await.unwrap();
    assert_eq!(b.get(&data).await.unwrap().as_deref(), Some("new"));
    a.delete_if(&data, "new").await.unwrap();
    assert!(b.get(&data).await.unwrap().is_none());
}

#[tokio::test]
#[ignore = "requires an explicit real Redis via MUXWING_TEST_REDIS_URL"]
async fn capacity_is_global_released_and_recovers_an_abandoned_lease() {
    let (a, b) = stores();
    let mut tasks = Vec::new();
    for i in 0..30 {
        let store = if i % 2 == 0 { a.clone() } else { b.clone() };
        tasks.push(tokio::spawn(async move {
            store
                .capacity(b"account", 3, Duration::from_millis(500))
                .await
                .unwrap()
        }));
    }
    let mut permits = Vec::new();
    for task in tasks {
        if let Some(permit) = task.await.unwrap() {
            permits.push(permit);
        }
    }
    assert_eq!(permits.len(), 3);
    assert!(
        b.capacity(b"account", 3, Duration::from_secs(1))
            .await
            .unwrap()
            .is_none()
    );
    permits.pop().unwrap().release().await;
    let replacement = b
        .capacity(b"account", 3, Duration::from_millis(500))
        .await
        .unwrap()
        .unwrap();
    // Leave permits alive to emulate a process that cannot run Drop after a crash.
    tokio::time::sleep(Duration::from_millis(550)).await;
    assert!(
        a.capacity(b"account", 3, Duration::from_secs(1))
            .await
            .unwrap()
            .is_some()
    );
    drop(replacement);
    drop(permits);
}

#[tokio::test]
#[ignore = "requires an explicit real Redis via MUXWING_TEST_REDIS_URL"]
async fn named_pool_cancellation_expiry_and_account_namespace_are_independent() {
    let (a, b) = stores();
    let account = a
        .capacity(b"gpu", 1, Duration::from_secs(2))
        .await
        .unwrap()
        .unwrap();
    let (send, recv) = tokio::sync::oneshot::channel();
    let running = a.clone();
    let task = tokio::spawn(async move {
        let _permit = running
            .capacity_pool(b"gpu", 1, Duration::from_secs(2))
            .await
            .unwrap()
            .unwrap();
        send.send(()).unwrap();
        std::future::pending::<()>().await;
    });
    recv.await.unwrap();
    assert!(
        b.capacity_pool(b"gpu", 1, Duration::from_secs(1))
            .await
            .unwrap()
            .is_none()
    );
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let replacement = tokio::time::timeout(Duration::from_millis(500), async {
        loop {
            if let Some(permit) = b
                .capacity_pool(b"gpu", 1, Duration::from_millis(100))
                .await
                .unwrap()
            {
                break permit;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        b.capacity(b"gpu", 1, Duration::from_secs(1))
            .await
            .unwrap()
            .is_none()
    );
    // A process that dies cannot run Drop; keep the old owner alive past TTL.
    tokio::time::sleep(Duration::from_millis(120)).await;
    let recovered = a
        .capacity_pool(b"gpu", 1, Duration::from_secs(1))
        .await
        .unwrap()
        .unwrap();
    replacement.release().await; // Old release must not remove a new owner.
    assert!(
        b.capacity_pool(b"gpu", 1, Duration::from_secs(1))
            .await
            .unwrap()
            .is_none()
    );
    recovered.release().await;
    account.release().await;
}

#[tokio::test]
#[ignore = "requires an explicit real Redis via MUXWING_TEST_REDIS_URL"]
async fn circuit_shares_rejections_fences_late_success_and_limits_recovery() {
    let (a, b) = stores();
    let policy = CircuitBreakerPolicy {
        enabled: true,
        failure_threshold: 1,
        open_timeout_ms: 100,
        half_open_max_probes: 1,
    };
    let ttl = Duration::from_secs(2);
    let stale = b.circuit(b"target", policy, ttl).await.unwrap().unwrap();
    a.circuit(b"target", policy, ttl)
        .await
        .unwrap()
        .unwrap()
        .finish(Outcome::Rejected { retry_after: None });
    tokio::time::sleep(Duration::from_millis(30)).await;
    stale.finish(Outcome::Success);
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert!(b.circuit(b"target", policy, ttl).await.unwrap().is_none());
    tokio::time::sleep(Duration::from_millis(120)).await;
    let probe = b.circuit(b"target", policy, ttl).await.unwrap().unwrap();
    assert!(a.circuit(b"target", policy, ttl).await.unwrap().is_none());
    drop(probe);
    tokio::time::sleep(Duration::from_millis(25)).await;
    a.circuit(b"target", policy, ttl)
        .await
        .unwrap()
        .unwrap()
        .finish(Outcome::Success);
    tokio::time::sleep(Duration::from_millis(25)).await;
    let first = a.circuit(b"target", policy, ttl).await.unwrap().unwrap();
    let second = b.circuit(b"target", policy, ttl).await.unwrap().unwrap();
    first.finish(Outcome::Ignored);
    second.finish(Outcome::Ignored);
    assert!(
        a.circuit(b"other-target", policy, ttl)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn unavailable_redis_is_bounded_and_does_not_grant_capacity() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("redis://{}/", listener.local_addr().unwrap());
    let store = Store::new(
        &url,
        &Config {
            timeout_ms: 30,
            ..Config::default()
        },
    )
    .unwrap();
    let started = Instant::now();
    assert!(
        store
            .capacity(b"test", 1, Duration::from_secs(1))
            .await
            .is_err()
    );
    assert!(started.elapsed() < Duration::from_millis(200));
    let started = Instant::now();
    assert!(store.ping().await.is_err());
    assert!(started.elapsed() < Duration::from_millis(20));
}
