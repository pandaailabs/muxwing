use super::*;
use muxwing_core::domain::AccountId;
use std::sync::atomic::AtomicUsize;

#[path = "../common/account_disable.rs"]
mod fixture;
use fixture::{FALLBACK, Gate, PRIMARY, PendingCredential};

fn components(
    address: std::net::SocketAddr,
    fallback: bool,
    pending: Option<Arc<PendingCredential>>,
) -> GatewayComponents {
    let mut providers = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut providers).unwrap();
    gateway_components(
        address,
        |config| fixture::configure(config, fallback),
        providers,
        |snapshot| {
            if let Some(credential) = pending {
                snapshot
                    .credentials
                    .insert(AccountId(PRIMARY.into()), credential);
            }
        },
    )
}

#[tokio::test]
async fn hard_disable_after_pending_credential_starts_no_realtime_attempt() {
    for remove in [false, true] {
        exercise_waiting(remove, false).await;
    }
}

#[tokio::test]
async fn hard_disable_after_pending_credential_preserves_realtime_fallback() {
    for remove in [false, true] {
        exercise_waiting(remove, true).await;
    }
}

async fn exercise_waiting(remove: bool, fallback: bool) {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gate = Gate::new();
    let credential = Arc::new(PendingCredential {
        gate: gate.clone(),
        calls: AtomicUsize::new(0),
    });
    let (gateway, usage, engine, store, primary) = components(
        origin.local_addr().unwrap(),
        fallback,
        Some(credential.clone()),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(serve(gateway, listener));
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_origin = accepted.clone();
    let native = tokio::spawn(async move {
        let mut ws = accept_native(origin).await;
        accepted_origin.fetch_add(1, Ordering::SeqCst);
        if fallback {
            assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.append");
            assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.commit");
            native_result(&mut ws, 1, 3, 2).await;
        }
        let _ = ws.next().await;
    });
    let mut ws = client_address(address).await;
    assert_eq!(next(&mut ws).await["type"], "session.created");
    send(&mut ws, update()).await;
    timeout(Duration::from_secs(2), gate.entered())
        .await
        .unwrap();
    assert_eq!(primary.active(), 1);
    assert!(usage.events.lock().unwrap().is_empty());
    fixture::publish_unavailable(&store, remove);
    gate.release();
    let response = next(&mut ws).await;
    if fallback {
        assert_eq!(response["type"], "session.updated");
        send(
            &mut ws,
            json!({"type":"input_audio_buffer.append","audio":"AAAAAA=="}),
        )
        .await;
        send(&mut ws, json!({"type":"input_audio_buffer.commit"})).await;
        for _ in 0..3 {
            next(&mut ws).await;
        }
        ws.close(None).await.unwrap();
    } else {
        assert_eq!(response["type"], "error");
        assert!(usage.events.lock().unwrap().is_empty());
    }
    timeout(Duration::from_secs(3), server)
        .await
        .unwrap()
        .unwrap();
    if fallback {
        timeout(Duration::from_secs(3), native)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        let records = usage.events.lock().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].account, FALLBACK);
        assert_eq!(records[1].attempt_number, 1);
        assert_eq!(records[1].revision, "local-1");
        assert_eq!(records[1].status, AttemptStatus::Succeeded);
        assert_eq!(records[1].usage.total, Some(5));
    } else {
        assert_eq!(accepted.load(Ordering::SeqCst), 0);
        native.abort();
        assert!(native.await.unwrap_err().is_cancelled());
    }
    assert_eq!(credential.calls.load(Ordering::SeqCst), 1);
    assert_eq!(primary.active(), 0);
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(engine.realtime_admission.active(), 0);
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn hard_disable_keeps_started_realtime_stream_and_snapshot() {
    for remove in [false, true] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage, engine, store, primary) =
            components(origin.local_addr().unwrap(), false, None);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let native = tokio::spawn(async move {
            let mut ws = accept_native(origin).await;
            assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.append");
            assert_eq!(next(&mut ws).await["type"], "input_audio_buffer.commit");
            native_result(&mut ws, 1, 3, 2).await;
            let _ = ws.next().await;
        });
        let server = tokio::spawn(serve(gateway, listener));
        let mut ws = client_address(address).await;
        next(&mut ws).await;
        send(&mut ws, update()).await;
        assert_eq!(next(&mut ws).await["type"], "session.updated");
        assert_eq!(primary.active(), 1);
        fixture::publish_unavailable(&store, remove);
        send(
            &mut ws,
            json!({"type":"input_audio_buffer.append","audio":"AAAAAA=="}),
        )
        .await;
        send(&mut ws, json!({"type":"input_audio_buffer.commit"})).await;
        for _ in 0..3 {
            next(&mut ws).await;
        }
        ws.close(None).await.unwrap();
        timeout(Duration::from_secs(3), server)
            .await
            .unwrap()
            .unwrap();
        timeout(Duration::from_secs(3), native)
            .await
            .unwrap()
            .unwrap();
        let records = usage.events.lock().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].account, PRIMARY);
        assert_eq!(records[1].revision, "local-1");
        assert_eq!(records[1].status, AttemptStatus::Succeeded);
        assert_eq!(records[1].usage.total, Some(5));
        assert_eq!(primary.active(), 0);
        assert_eq!(engine.realtime_admission.active(), 0);
        assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
    }
}
