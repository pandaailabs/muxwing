//! Native staging and task polling belong to one selected account attempt.
use super::*;
use muxwing_core::{
    providers::{AttemptPreparation, PreparationContext, PreparedAttempt},
    usage::AttemptStatus,
};
use std::sync::atomic::AtomicBool;
use tokio::sync::Notify;

#[derive(Clone, Copy)]
enum Completion {
    Success,
    Error,
    StillPending,
    Oversize,
    Stalled,
}

#[derive(Default)]
struct Lifecycle {
    preparing: Notify,
    polling: Notify,
    released: AtomicBool,
}

struct Release(Arc<Lifecycle>);
impl Drop for Release {
    fn drop(&mut self) {
        self.0.released.store(true, Ordering::SeqCst);
    }
}

struct DeferredAdapter {
    completion: Completion,
    stall_preparation: bool,
    lifecycle: Arc<Lifecycle>,
}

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
            let _release = Release(self.lifecycle.clone());
            self.lifecycle.preparing.notify_one();
            if self.stall_preparation {
                std::future::pending::<()>().await;
            }
            // Token refresh uses the same account selected for the submission.
            assert_eq!(
                context.credential.token().await.unwrap().expose(),
                "test-key"
            );
            assert_eq!(context.adapter.credential.expose(), "test-key");
            assert_eq!(context.adapter.upstream_model, "fixture-model");
            assert!(context.deadline > std::time::Instant::now());
            tokio::task::yield_now().await;
            Ok(PreparedAttempt {
                request: NativeAdapter.prepare(context.adapter, request)?,
                decoder: Box::new(DeferredDecoder {
                    completion: self.completion,
                    lifecycle: self.lifecycle.clone(),
                    metadata: ResponseMetadata::default(),
                    response_limit: context.max_response_bytes,
                }),
            })
        }))
    }

    fn prepare(
        &self,
        _: AdapterContext<'_>,
        _: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        panic!("the prepared attempt supplies its own request")
    }

    fn response_decoder(&self, _: &OpenAiRequest, _: usize) -> Box<dyn ResponseDecoder> {
        panic!("the prepared attempt supplies its own decoder")
    }
}

struct DeferredDecoder {
    completion: Completion,
    lifecycle: Arc<Lifecycle>,
    metadata: ResponseMetadata,
    response_limit: usize,
}

#[async_trait::async_trait]
impl ResponseDecoder for DeferredDecoder {
    fn mode(&self, _: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        Ok(ResponseMode::Buffered)
    }

    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        let operation: Value = serde_json::from_slice(&body).unwrap();
        self.metadata.response_id = Some(operation["operation"].as_str().unwrap().to_owned());
        Ok(DecodedResponse::Pending)
    }

    async fn resolve_pending(
        &mut self,
        _buffer: &dyn muxwing_core::providers::ResponseBuffer,
    ) -> Result<DecodedResponse, AdapterError> {
        self.lifecycle.released.store(false, Ordering::SeqCst);
        let _release = Release(self.lifecycle.clone());
        self.lifecycle.polling.notify_one();
        tokio::task::yield_now().await;
        match self.completion {
            Completion::Success => {
                self.metadata.usage.total = Some(7);
                self.metadata.actual_model = Some("native-model".into());
                Ok(DecodedResponse::Json(Bytes::from_static(
                    br#"{"text":"completed"}"#,
                )))
            }
            Completion::Error => Err(AdapterError::InvalidResponse),
            Completion::StillPending => Ok(DecodedResponse::Pending),
            Completion::Oversize => Ok(DecodedResponse::Json(Bytes::from(vec![
                b' ';
                self.response_limit
                    + 1
            ]))),
            Completion::Stalled => std::future::pending().await,
        }
    }

    fn stream(&mut self, _: Bytes) -> Result<StreamChunk, AdapterError> {
        Err(AdapterError::InvalidEvent)
    }
    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        Err(AdapterError::MissingTerminal)
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}

async fn submit(origin: &TcpListener) {
    let (socket, _) = origin.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    assert_eq!(session.req_header().headers["x-native-key"], "test-key");
    while session.read_request_body().await.unwrap().is_some() {}
    let body = Bytes::from_static(br#"{"operation":"native-operation-1"}"#);
    let mut header = pingora::http::ResponseHeader::build(200, None).unwrap();
    header
        .insert_header("content-type", "application/json")
        .unwrap();
    header
        .insert_header("content-length", body.len().to_string())
        .unwrap();
    header.insert_header("connection", "close").unwrap();
    session
        .write_response_header(Box::new(header), false)
        .await
        .unwrap();
    session.write_response_body(Some(body), true).await.unwrap();
}

fn configure(snapshot: &mut Snapshot) {
    snapshot.config.limits.max_response_bytes = 512;
    for group in snapshot.config.models.values_mut() {
        group.retry.total_timeout_ms = 300;
        group.retry.max_attempts = 2;
        group.retry.replay_ambiguous_text = true;
        group.retry.backoff_ms = 0;
    }
}

#[tokio::test]
async fn completion_keeps_one_attempt_and_submission_id_on_failure_or_deadline() {
    for (completion, expected_status) in [
        (Completion::Success, 200),
        (Completion::Error, 502),
        (Completion::StillPending, 502),
        (Completion::Oversize, 502),
        (Completion::Stalled, 504),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let lifecycle = Arc::new(Lifecycle::default());
        let (gateway, usage) = gateway_with_adapters(
            &format!("http://{}/native", origin.local_addr().unwrap()),
            Arc::new(DeferredAdapter {
                completion,
                stall_preparation: false,
                lifecycle: lifecycle.clone(),
            }),
            configure,
        );
        let (_, (status, _, body)) = tokio::join!(submit(&origin), request(gateway, false));
        assert_eq!(status, expected_status, "{body}");
        assert!(lifecycle.released.load(Ordering::SeqCst));
        let events = usage.events.lock().unwrap();
        assert_eq!(events.len(), 2, "poll failure must not resubmit inference");
        assert_eq!(events[0].attempt_id, events[1].attempt_id);
        assert_eq!(
            events[1].upstream_response_id.as_deref(),
            Some("native-operation-1")
        );
        assert_eq!(events[1].acceptance, "accepted");
        assert_eq!(
            events[1].status,
            match expected_status {
                200 => AttemptStatus::Succeeded,
                504 => AttemptStatus::Interrupted,
                _ => AttemptStatus::Failed,
            }
        );
        assert_eq!(events[1].usage.total, (expected_status == 200).then_some(7));
        assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn staging_deadline_does_not_create_an_inference_attempt() {
    let lifecycle = Arc::new(Lifecycle::default());
    let (gateway, usage) = gateway_with_adapters(
        "http://127.0.0.1:9/native",
        Arc::new(DeferredAdapter {
            completion: Completion::Success,
            stall_preparation: true,
            lifecycle: lifecycle.clone(),
        }),
        configure,
    );
    let (status, _, body) = request(gateway, false).await;
    assert_eq!(status, 504, "{body}");
    assert!(usage.events.lock().unwrap().is_empty());
    assert!(lifecycle.released.load(Ordering::SeqCst));
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

// A target-specific image transport limit is discovered after selecting a deployment.
// It must leave the original logical request available to another provider.
struct ImageTransportLimit;
impl AdapterResolver for ImageTransportLimit {
    fn resolve(&self, _: ProviderKind, _: Operation) -> Option<&dyn ProviderAdapter> {
        Some(self)
    }
}
impl ProviderAdapter for ImageTransportLimit {
    fn prepare_attempt<'a>(
        &'a self,
        context: PreparationContext<'a>,
        request: &'a OpenAiRequest,
    ) -> AttemptPreparation<'a> {
        AttemptPreparation::Deferred(Box::pin(async move {
            tokio::task::yield_now().await;
            if context.adapter.upstream_model == "fixture-model" {
                return Err(AdapterError::UnsupportedParameter(
                    "Google inline images exceed transport budget",
                ));
            }
            let messages: Value = serde_json::from_str(request.fields["messages"].get()).unwrap();
            assert_eq!(
                messages[0]["content"][0]["image_url"]["url"],
                "https://example.test/original.jpg?X-Amz-Signature=unchanged"
            );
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
        unreachable!("deferred transport")
    }
    fn response_decoder(&self, _: &OpenAiRequest, _: usize) -> Box<dyn ResponseDecoder> {
        unreachable!("deferred transport")
    }
}

#[tokio::test]
async fn incompatible_image_transport_falls_back_with_original_url_without_inference_charge() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}/native", origin.local_addr().unwrap()),
        Arc::new(ImageTransportLimit),
        |snapshot| {
            let mut backup = snapshot.config.deployments.values().next().unwrap().clone();
            let account = AccountId("backup-account".into());
            snapshot.config.accounts.insert(
                account.clone(),
                snapshot.config.accounts[&backup.account].clone(),
            );
            backup.account = account;
            backup.model = "backup-model".into();
            backup.priority = 1;
            let id = DeploymentId("backup".into());
            snapshot.config.deployments.insert(id.clone(), backup);
            let group = snapshot.config.models.get_mut("agent-default").unwrap();
            group.deployments.push(id);
            group.retry.max_attempts = 1;
            *snapshot = Snapshot::compile(
                snapshot.config.clone(),
                &muxwing_config::ConfigCompiler::default(),
            )
            .unwrap();
        },
    );
    let upstream = async {
        let (mut session, body) = fallback::receive(&origin).await;
        assert_eq!(body["deployment"], "backup-model");
        fallback::reply(
            &mut session,
            200,
            json!({"native_id":"backup-image", "answer":"ok", "billed":7}),
        )
        .await;
    };
    let request = json!({"model":"agent-default", "messages":[{"role":"user", "content":[
        {"type":"image_url", "image_url":{"url":"https://example.test/original.jpg?X-Amz-Signature=unchanged"}}
    ]}]});
    let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            upstream,
            request_body(gateway, "/v1/chat/completions", request)
        )
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert!(events.iter().all(|event| event.account == "backup-account"));
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn disconnect_drops_staging_or_polling_and_preserves_accepted_operation() {
    for stall_preparation in [true, false] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let lifecycle = Arc::new(Lifecycle::default());
        let (gateway, usage) = gateway_with_adapters(
            &format!("http://{}/native", origin.local_addr().unwrap()),
            Arc::new(DeferredAdapter {
                completion: Completion::Stalled,
                stall_preparation,
                lifecycle: lifecycle.clone(),
            }),
            |_| {},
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
            let body =
                json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}]})
                    .to_string();
            socket.write_all(format!("POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-key\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
            if stall_preparation {
                lifecycle.preparing.notified().await;
            } else {
                lifecycle.polling.notified().await;
            }
            drop(socket);
        };
        timeout(Duration::from_secs(5), async {
            tokio::join!(server, client, async {
                if !stall_preparation {
                    submit(&origin).await;
                }
            });
        })
        .await
        .unwrap();
        assert!(lifecycle.released.load(Ordering::SeqCst));
        let events = usage.events.lock().unwrap();
        if stall_preparation {
            assert!(events.is_empty());
        } else {
            assert_eq!(events.len(), 2);
            assert_eq!(events[1].error_code.as_deref(), Some("client_disconnected"));
            assert_eq!(
                events[1].upstream_response_id.as_deref(),
                Some("native-operation-1")
            );
            assert_eq!(events[1].acceptance, "accepted");
        }
        assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
    }
}
