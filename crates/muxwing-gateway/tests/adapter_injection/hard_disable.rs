use super::*;
use muxwing_core::{
    providers::{AttemptPreparation, PreparationContext, PreparedAttempt},
    usage::AttemptStatus,
};

#[path = "../common/account_disable.rs"]
mod fixture;
use fixture::{FALLBACK, Gate, PRIMARY, PendingCredential};

struct DeferredAdapter(Arc<Gate>);
impl AdapterResolver for DeferredAdapter {
    fn resolve(&self, _: ProviderKind, _: Operation) -> Option<&dyn ProviderAdapter> {
        Some(self)
    }
}
impl ProviderAdapter for DeferredAdapter {
    fn prepare_attempt<'a>(
        &'a self,
        context: PreparationContext<'a>,
        request: &'a OpenAiRequest,
    ) -> AttemptPreparation<'a> {
        AttemptPreparation::Deferred(Box::pin(async move {
            // Only primary preparations pause; the fallback must proceed independently.
            if context.adapter.upstream_model == "fixture-model" {
                self.0.block().await;
            }
            Ok(PreparedAttempt {
                request: NativeAdapter.prepare(context.adapter, request)?,
                decoder: NativeAdapter.response_decoder(request, context.max_event_bytes),
            })
        }))
    }
    fn prepare(
        &self,
        _: AdapterContext<'_>,
        _: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        unreachable!("prepare_attempt owns preparation")
    }
    fn response_decoder(&self, _: &OpenAiRequest, _: usize) -> Box<dyn ResponseDecoder> {
        unreachable!("prepare_attempt owns decoder")
    }
}

async fn reply(listener: &TcpListener, stream: bool, gate: Option<&Gate>) {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut raw = Vec::new();
    let mut byte = [0];
    while !raw.ends_with(b"\r\n\r\n") {
        socket.read_exact(&mut byte).await.unwrap();
        raw.push(byte[0]);
    }
    let headers = String::from_utf8(raw).unwrap().to_lowercase();
    let length: usize = headers
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .unwrap()
        .parse()
        .unwrap();
    socket.read_exact(&mut vec![0; length]).await.unwrap();
    let body = json!({"native_id":"hard-disable-fixture","answer":"hello","billed":7});
    if stream {
        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nConnection: close\r\n\r\n").await.unwrap();
        socket
            .write_all(format!("{body}\n").as_bytes())
            .await
            .unwrap();
        gate.unwrap().block().await;
        socket.write_all(b"END\n").await.unwrap();
    } else {
        let body = body.to_string();
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
    }
}

async fn waiting_attempt(remove: bool, deferred: bool, fallback: bool) {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gate = Gate::new();
    let credential = Arc::new(PendingCredential {
        gate: gate.clone(),
        calls: AtomicUsize::new(0),
    });
    let adapters: Arc<dyn AdapterResolver> = if deferred {
        Arc::new(DeferredAdapter(gate.clone()))
    } else {
        Arc::new(Adapters { registered: true })
    };
    let (gateway, usage, engine, store, primary) = gateway_components(
        &format!("http://{}/native", origin.local_addr().unwrap()),
        adapters,
        |snapshot| {
            snapshot.config.callers[0].token = SecretRef::Inline("test-key".into());
            fixture::configure(&mut snapshot.config, fallback);
            if fallback {
                snapshot
                    .config
                    .deployments
                    .get_mut(&DeploymentId("fallback".into()))
                    .unwrap()
                    .model = "fallback-model".into();
            }
            *snapshot = Snapshot::compile(
                snapshot.config.clone(),
                &muxwing_config::ConfigCompiler::default(),
            )
            .unwrap();
            if !deferred {
                snapshot
                    .credentials
                    .insert(AccountId(PRIMARY.into()), credential.clone());
            }
        },
    );
    // The primary limit is one. Keep its counter alive across removal/retirement.
    let pinned = store.snapshot();
    let control = async {
        gate.entered().await;
        assert_eq!(primary.active(), 1);
        assert!(usage.events.lock().unwrap().is_empty());
        fixture::publish_unavailable(&store, remove);
        gate.release();
    };
    let finished = tokio::sync::Notify::new();
    let origin_response = async {
        tokio::select! {
            _ = reply(&origin, false, None) => {},
            _ = finished.notified() => {},
        }
    };
    let requesting = async {
        let response = request(gateway, false).await;
        finished.notify_one();
        response
    };
    let (_, _, (status, _, body)) = timeout(Duration::from_secs(5), async {
        tokio::join!(control, origin_response, requesting)
    })
    .await
    .unwrap();
    if fallback {
        assert_eq!(status, 200);
        let records = usage.events.lock().unwrap();
        assert_eq!(records.len(), 2);
        let completed = &records[1];
        assert_eq!(completed.account, FALLBACK);
        assert_eq!(completed.attempt_number, 1);
        assert_eq!(completed.revision, pinned.config.revision);
        assert_eq!(completed.status, AttemptStatus::Succeeded);
        assert_eq!(completed.usage.total, Some(7));
    } else {
        assert!(status >= 400, "unexpected success: {body}");
        assert!(usage.events.lock().unwrap().is_empty());
    }
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(primary.active(), 0);
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
    assert!(
        timeout(Duration::from_millis(20), origin.accept())
            .await
            .is_err()
    );
    // Exercise the same engine/account again after re-enabling it. This catches
    // leaked account permits and unexpected circuit failures.
    let mut restored = pinned.config.clone();
    restored.revision = "restored".into();
    store.publish(Snapshot::compile(restored, &muxwing_config::ConfigCompiler::default()).unwrap());
    let mut routes = RouteBuilder::default();
    handlers::inference::register(&mut routes, engine.clone());
    let again = Gateway::new(store, Arc::default(), routes.build().unwrap());
    // Deferred preparations use the same gate, now released for the next request.
    if deferred {
        gate.release();
    }
    let (_, (status, _, _)) = timeout(Duration::from_secs(5), async {
        tokio::join!(reply(&origin, false, None), request(again, false))
    })
    .await
    .unwrap();
    assert_eq!(status, 200);
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn disconnect_while_waiting_for_credential_releases_capacity_without_submission() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gate = Gate::new();
    let credential = Arc::new(PendingCredential {
        gate: gate.clone(),
        calls: AtomicUsize::new(0),
    });
    let (gateway, usage, engine, _, primary) = gateway_components(
        &format!("http://{}/native", origin.local_addr().unwrap()),
        Arc::new(Adapters { registered: true }),
        |snapshot| {
            fixture::configure(&mut snapshot.config, true);
            *snapshot = Snapshot::compile(
                snapshot.config.clone(),
                &muxwing_config::ConfigCompiler::default(),
            )
            .unwrap();
            snapshot
                .credentials
                .insert(AccountId(PRIMARY.into()), credential.clone());
        },
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(socket)));
        assert!(session.as_downstream_mut().read_request().await.unwrap());
        let _ = gateway
            .request_filter(&mut session, &mut gateway.new_ctx())
            .await;
    };
    let client = async {
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        let body = json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}]})
            .to_string();
        socket.write_all(format!("POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-key\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        gate.entered().await;
        assert_eq!(primary.active(), 1);
        drop(socket);
    };
    // The logical model has a 120s budget. A disconnected client must not
    // retain the account lease until that budget or a slow credential completes.
    timeout(Duration::from_secs(2), async {
        tokio::join!(server, client);
    })
    .await
    .unwrap();
    assert_eq!(primary.active(), 0);
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(credential.calls.load(Ordering::Relaxed), 1);
    assert!(usage.events.lock().unwrap().is_empty());
    assert!(
        timeout(Duration::from_millis(20), origin.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn hard_disable_after_pending_credential_starts_no_attempt() {
    for remove in [false, true] {
        waiting_attempt(remove, false, false).await;
    }
}

#[tokio::test]
async fn hard_disable_after_deferred_preparation_starts_no_attempt() {
    for remove in [false, true] {
        waiting_attempt(remove, true, false).await;
    }
}

#[tokio::test]
async fn hard_disable_after_preparation_preserves_fallback_and_permits() {
    for remove in [false, true] {
        for deferred in [false, true] {
            waiting_attempt(remove, deferred, true).await;
        }
    }
}

#[tokio::test]
async fn hard_disable_keeps_started_http_stream_and_snapshot() {
    for remove in [false, true] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gate = Gate::new();
        let (gateway, usage, engine, store, primary) = gateway_components(
            &format!("http://{}/native", origin.local_addr().unwrap()),
            Arc::new(Adapters { registered: true }),
            |snapshot| {
                snapshot.config.callers[0].token = SecretRef::Inline("test-key".into());
                fixture::configure(&mut snapshot.config, false);
                *snapshot = Snapshot::compile(
                    snapshot.config.clone(),
                    &muxwing_config::ConfigCompiler::default(),
                )
                .unwrap();
            },
        );
        let control = async {
            gate.entered().await;
            assert_eq!(usage.events.lock().unwrap().len(), 1);
            fixture::publish_unavailable(&store, remove);
            gate.release();
        };
        let (_, _, (status, _, body)) = timeout(Duration::from_secs(5), async {
            tokio::join!(
                control,
                reply(&origin, true, Some(&gate)),
                request(gateway, true)
            )
        })
        .await
        .unwrap();
        assert_eq!(status, 200);
        assert!(body.contains("hello"));
        assert!(body.ends_with("data: [DONE]\n\n"));
        let records = usage.events.lock().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].revision, "local-1");
        assert_eq!(records[1].status, AttemptStatus::Succeeded);
        assert_eq!(records[1].usage.total, Some(7));
        assert_eq!(engine.admission.active(), 0);
        assert_eq!(primary.active(), 0);
        assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
    }
}
