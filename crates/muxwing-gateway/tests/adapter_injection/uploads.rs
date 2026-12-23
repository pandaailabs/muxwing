//! Upload transport tests use an injected adapter and real Pingora HTTP sessions.
use super::*;
use futures_util::{StreamExt, TryStreamExt, stream};
use http::HeaderValue;
use muxwing_core::{providers::UpstreamBody, usage::AttemptStatus};
use reqwest::multipart::{Form, Part};
use tokio::sync::oneshot;

struct UploadAdapter {
    encode: Box<dyn Fn() -> (HeaderValue, UpstreamBody) + Send + Sync>,
}

impl ProviderAdapter for UploadAdapter {
    fn prepare(
        &self,
        _: AdapterContext<'_>,
        _: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        let (content_type, body) = (self.encode)();
        let mut headers = HeaderMap::new();
        headers.insert("content-type", content_type);
        Ok(UpstreamRequest {
            method: Method::POST,
            path: "/upload".into(),
            headers,
            body,
        })
    }

    fn response_decoder(&self, request: &OpenAiRequest, limit: usize) -> Box<dyn ResponseDecoder> {
        NativeAdapter.response_decoder(request, limit)
    }
}

impl AdapterResolver for UploadAdapter {
    fn resolve(&self, _: ProviderKind, _: Operation) -> Option<&dyn ProviderAdapter> {
        Some(self)
    }
}

async fn accept(listener: &TcpListener) -> Session {
    let (socket, _) = listener.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    assert_eq!(session.req_header().uri.path(), "/upload");
    assert_eq!(session.req_header().headers["transfer-encoding"], "chunked");
    assert!(!session.req_header().headers.contains_key("content-length"));
    session
}

fn content_type() -> HeaderValue {
    HeaderValue::from_static("application/octet-stream")
}

#[tokio::test]
async fn multipart_is_sent_before_encoder_completion_and_keeps_the_file() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (acknowledged, delivered) = oneshot::channel();
    let delivered = Mutex::new(Some(delivered));
    let file = Bytes::from(vec![0xA5; 65536]);
    let expected = file.clone();
    let adapter = UploadAdapter {
        encode: Box::new(move || {
            let form = Form::new().text("model", "native-model").part(
                "file",
                Part::stream_with_length(reqwest::Body::from(file.clone()), file.len() as u64)
                    .file_name("recording.wav")
                    .mime_str("audio/wav")
                    .unwrap(),
            );
            let content_type = format!("multipart/form-data; boundary={}", form.boundary())
                .parse()
                .unwrap();
            let delivered = delivered.lock().unwrap().take().unwrap();
            // The encoder cannot reach EOF until the origin observes its final
            // multipart boundary. Buffering the complete encoded body deadlocks.
            let body = form
                .into_stream()
                .map_err(|_| AdapterError::InvalidRequest)
                .chain(stream::once(async move {
                    delivered.await.unwrap();
                    Ok(Bytes::new())
                }));
            (content_type, UpstreamBody::Stream(Box::pin(body)))
        }),
    };
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}", origin.local_addr().unwrap()),
        Arc::new(adapter),
        |_| {},
    );
    let upstream = async {
        let mut session = accept(&origin).await;
        let boundary = multer::parse_boundary(
            session.req_header().headers["content-type"]
                .to_str()
                .unwrap(),
        )
        .unwrap();
        let terminator = format!("--{boundary}--\r\n");
        let mut body = Vec::new();
        let mut acknowledged = Some(acknowledged);
        while let Some(chunk) = session.read_request_body().await.unwrap() {
            body.extend_from_slice(&chunk);
            if body.ends_with(terminator.as_bytes()) {
                acknowledged.take().unwrap().send(()).unwrap();
            }
        }
        let input =
            stream::once(async move { Ok::<_, std::convert::Infallible>(Bytes::from(body)) });
        let mut form = multer::Multipart::new(input, boundary);
        let model = form.next_field().await.unwrap().unwrap();
        assert_eq!(model.name(), Some("model"));
        assert_eq!(model.text().await.unwrap(), "native-model");
        let file = form.next_field().await.unwrap().unwrap();
        assert_eq!(file.name(), Some("file"));
        assert_eq!(file.file_name(), Some("recording.wav"));
        assert_eq!(file.content_type().unwrap().as_ref(), "audio/wav");
        assert_eq!(file.bytes().await.unwrap(), expected);
        assert!(form.next_field().await.unwrap().is_none());
        let body =
            Bytes::from_static(br#"{"native_id":"upload-1","answer":"uploaded","billed":7}"#);
        let mut header = pingora::http::ResponseHeader::build(200, None).unwrap();
        header
            .insert_header("content-type", "application/json")
            .unwrap();
        header
            .insert_header("content-length", body.len().to_string())
            .unwrap();
        session
            .write_response_header(Box::new(header), false)
            .await
            .unwrap();
        session.write_response_body(Some(body), true).await.unwrap();
    };
    let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
        tokio::join!(upstream, request(gateway, false))
    })
    .await
    .unwrap();
    assert_eq!(status, 200);
    assert!(body.contains("uploaded"));
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].status, AttemptStatus::Succeeded);
}

#[tokio::test]
async fn encoder_errors_size_limits_and_deadlines_abort_without_replay() {
    for (case, expected_status, expected_code) in [
        ("encoder_error", 400, "invalid_request"),
        ("oversize", 413, "encoded_body_too_large"),
        ("stalled", 504, "deadline_exceeded"),
        ("empty_chunks", 504, "deadline_exceeded"),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let adapter = UploadAdapter {
            encode: Box::new(move || {
                let initial = stream::once(async { Ok(Bytes::from_static(b"first")) });
                let rest: muxwing_core::providers::BodyStream = match case {
                    "encoder_error" => {
                        Box::pin(stream::once(async { Err(AdapterError::InvalidRequest) }))
                    }
                    "oversize" => Box::pin(stream::iter([
                        Ok(Bytes::from(vec![0; 300])),
                        Ok(Bytes::from(vec![0; 300])),
                    ])),
                    "stalled" => Box::pin(stream::pending()),
                    "empty_chunks" => Box::pin(stream::repeat_with(|| Ok(Bytes::new()))),
                    _ => unreachable!(),
                };
                (
                    content_type(),
                    UpstreamBody::Stream(Box::pin(initial.chain(rest))),
                )
            }),
        };
        let (gateway, usage) = gateway_with_adapters(
            &format!("http://{}", origin.local_addr().unwrap()),
            Arc::new(adapter),
            |snapshot| {
                snapshot.config.limits.max_body_bytes = 512;
                for group in snapshot.config.models.values_mut() {
                    group.retry.total_timeout_ms = 200;
                    group.retry.max_attempts = 2;
                    group.retry.replay_ambiguous_text = true;
                    group.retry.backoff_ms = 0;
                }
            },
        );
        let upstream = async {
            let mut session = accept(&origin).await;
            loop {
                match session.read_request_body().await {
                    Ok(Some(_)) => {}
                    Ok(None) => panic!("failed upload must not send a successful chunk terminator"),
                    Err(_) => break,
                }
            }
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
            tokio::join!(upstream, request(gateway, false))
        })
        .await
        .unwrap();
        assert_eq!(status, expected_status, "{case}: {body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
            expected_code
        );
        let events = usage.events.lock().unwrap();
        assert_eq!(events.len(), 2, "{case} must not retry");
        assert_eq!(events[0].attempt_id, events[1].attempt_id);
        assert_eq!(events[1].acceptance, "unknown");
        assert_eq!(
            events[1].status,
            if expected_status == 504 {
                AttemptStatus::Interrupted
            } else {
                AttemptStatus::Failed
            }
        );
    }
}

#[tokio::test]
async fn oversized_buffered_encoding_is_rejected_before_upstream_connection_without_replay() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let adapter = UploadAdapter {
        encode: Box::new(|| (content_type(), Bytes::from(vec![0; 513]).into())),
    };
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}", origin.local_addr().unwrap()),
        Arc::new(adapter),
        |snapshot| {
            snapshot.config.limits.max_body_bytes = 512;
            for group in snapshot.config.models.values_mut() {
                group.retry.max_attempts = 2;
                group.retry.replay_ambiguous_text = true;
            }
        },
    );
    let (status, _, body) = request(gateway, false).await;
    assert_eq!(status, 413);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
        "encoded_body_too_large"
    );
    assert!(
        timeout(Duration::from_millis(50), origin.accept())
            .await
            .is_err()
    );
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2, "local oversize must not retry");
    assert_eq!(events[0].attempt_id, events[1].attempt_id);
    assert_eq!(events[1].attempt_number, 1);
    assert_eq!(events[1].acceptance, "not_submitted");
    assert_eq!(events[1].status, AttemptStatus::Failed);
    assert_eq!(events[1].usage.total, None);
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn buffered_encoding_at_the_limit_is_sent_and_accounted_normally() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let adapter = UploadAdapter {
        encode: Box::new(|| (content_type(), Bytes::from(vec![0xA5; 512]).into())),
    };
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}", origin.local_addr().unwrap()),
        Arc::new(adapter),
        |snapshot| snapshot.config.limits.max_body_bytes = 512,
    );
    let upstream = async {
        let (socket, _) = origin.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(socket)));
        assert!(session.as_downstream_mut().read_request().await.unwrap());
        assert_eq!(session.req_header().headers["content-length"], "512");
        let mut body = Vec::new();
        while let Some(chunk) = session.read_request_body().await.unwrap() {
            body.extend_from_slice(&chunk);
        }
        assert_eq!(body, vec![0xA5; 512]);
        let body =
            Bytes::from_static(br#"{"native_id":"buffered-1","answer":"uploaded","billed":7}"#);
        let mut header = pingora::http::ResponseHeader::build(200, None).unwrap();
        header
            .insert_header("content-type", "application/json")
            .unwrap();
        header
            .insert_header("content-length", body.len().to_string())
            .unwrap();
        session
            .write_response_header(Box::new(header), false)
            .await
            .unwrap();
        session.write_response_body(Some(body), true).await.unwrap();
    };
    let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
        tokio::join!(upstream, request(gateway, false))
    })
    .await
    .unwrap();
    assert_eq!(status, 200);
    assert!(body.contains("uploaded"));
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].status, AttemptStatus::Succeeded);
    assert_eq!(events[1].acceptance, "accepted");
    assert_eq!(events[1].usage.total, Some(7));
}

#[tokio::test]
async fn disconnect_cancels_a_stalled_encoder_and_releases_accounting() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let adapter = UploadAdapter {
        encode: Box::new(|| {
            (
                content_type(),
                UpstreamBody::Stream(Box::pin(
                    stream::once(async { Ok(Bytes::from_static(b"first")) })
                        .chain(stream::pending()),
                )),
            )
        }),
    };
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}", origin.local_addr().unwrap()),
        Arc::new(adapter),
        |_| {},
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (started, wait_started) = oneshot::channel();
    let upstream = async {
        let mut session = accept(&origin).await;
        assert!(
            !session
                .read_request_body()
                .await
                .unwrap()
                .unwrap()
                .is_empty()
        );
        started.send(()).unwrap();
        assert!(session.read_request_body().await.is_err());
    };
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
        let body = json!({"model":"agent-default","messages":[{"role":"user","content":"upload"}]})
            .to_string();
        socket.write_all(format!("POST /v1/chat/completions HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer test-key\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len()).as_bytes()).await.unwrap();
        wait_started.await.unwrap();
        drop(socket);
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(server, upstream, client);
    })
    .await
    .unwrap();
    let events = usage.events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].error_code.as_deref(), Some("client_disconnected"));
    assert_eq!(events[1].acceptance, "unknown");
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}
