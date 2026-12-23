//! Native image SSE through real Pingora sessions and the normal accounting guard.
use super::*;
use muxwing_core::{domain::Capability, protocol::sse::StreamDecoder};
use muxwing_providers::{
    registry::{ProviderRegistry, register_builtin},
    sse::SseDecoder,
};
use tokio::sync::oneshot;

const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+ip1sAAAAASUVORK5CYII=";

#[tokio::test]
async fn native_200_image_refusals_return_400_without_replay_or_opening_the_circuit() {
    for stream in [false, true] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut providers =
            ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
        register_builtin(&mut providers).unwrap();
        let (gateway, usage) = gateway_with_adapters(
            &format!("http://{}/v1", origin.local_addr().unwrap()),
            Arc::new(providers),
            |snapshot| {
                for account in snapshot.config.accounts.values_mut() {
                    account.options = serde_json::from_value(
                        json!({"project":"fixture-project","location":"global"}),
                    )
                    .unwrap();
                    account.circuit_breaker.failure_threshold = 1;
                }
                for deployment in snapshot.config.deployments.values_mut() {
                    deployment.capabilities.insert(Capability::Images);
                }
                snapshot
                    .config
                    .models
                    .get_mut("agent-default")
                    .unwrap()
                    .retry
                    .max_attempts = 3;
            },
        );
        // The next request must still reach this same upstream even with a
        // one-failure circuit threshold. No successful image is fabricated.
        for mut native in [
            json!({"promptFeedback":{"blockReason":"SAFETY"}}),
            json!({"candidates":[{"finishReason":"IMAGE_PROHIBITED_CONTENT"}]}),
        ] {
            native["usageMetadata"] =
                json!({"promptTokenCount":3,"candidatesTokenCount":7,"totalTokenCount":10});
            let upstream = async {
                let (mut session, _) = fallback::receive(&origin).await;
                if stream {
                    let body = format!("data: {native}\n\n");
                    let mut header = pingora::http::ResponseHeader::build(200, None).unwrap();
                    header
                        .insert_header("content-type", "text/event-stream")
                        .unwrap();
                    header
                        .insert_header("content-length", body.len().to_string())
                        .unwrap();
                    session
                        .write_response_header(Box::new(header), false)
                        .await
                        .unwrap();
                    session
                        .write_response_body(Some(body.into()), true)
                        .await
                        .unwrap();
                } else {
                    fallback::reply(&mut session, 200, native.clone()).await;
                }
                session.shutdown().await;
            };
            let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
                tokio::join!(upstream, request_body_ref(&gateway, "/v1/images/generations",
                    json!({"model":"agent-default","prompt":"Draw","stream":stream,"response_format":"b64_json"})))
            }).await.unwrap();
            assert_eq!(status, 400, "{body}");
            assert_eq!(
                serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
                "image_generation_rejected"
            );
            assert!(
                timeout(Duration::from_millis(20), origin.accept())
                    .await
                    .is_err()
            );
            let records = usage.events.lock().unwrap();
            let last = records.last().unwrap();
            assert_eq!(
                last.error_code.as_deref(),
                Some("image_generation_rejected")
            );
            assert_eq!(last.usage.total, Some(10));
            assert_eq!(last.attempt_number, 1);
        }
        assert_eq!(usage.events.lock().unwrap().len(), 4);
        assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn google_image_sse_completes_before_upstream_eof_and_records_native_usage_once() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            for account in snapshot.config.accounts.values_mut() {
                account.options = serde_json::from_value(
                    json!({"project":"fixture-project","location":"global"}),
                )
                .unwrap();
            }
            for deployment in snapshot.config.deployments.values_mut() {
                deployment.capabilities.insert(Capability::Images);
            }
        },
    );
    let (complete, delivered) = oneshot::channel();
    let upstream = async {
        let (socket, _) = origin.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(socket)));
        assert!(session.as_downstream_mut().read_request().await.unwrap());
        assert!(
            session
                .req_header()
                .uri
                .to_string()
                .ends_with("/fixture-model:streamGenerateContent?alt=sse")
        );
        assert_eq!(
            session.req_header().headers["authorization"],
            "Bearer test-key"
        );
        while session.read_request_body().await.unwrap().is_some() {}
        let mut header = pingora::http::ResponseHeader::build(200, None).unwrap();
        header
            .insert_header("content-type", "text/event-stream")
            .unwrap();
        header
            .insert_header("transfer-encoding", "chunked")
            .unwrap();
        session
            .write_response_header(Box::new(header), false)
            .await
            .unwrap();
        let native = json!({"responseId":"native-image-id","modelVersion":"native-image-model",
            "usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":7,"totalTokenCount":10,"promptTokensDetails":[{"modality":"TEXT","tokenCount":3}]},
            "candidates":[{"finishReason":"STOP","content":{"parts":[{"inlineData":{"mimeType":"image/png","data":PNG}}]}}]});
        session
            .write_response_body(Some(Bytes::from(format!("data: {native}\n\n"))), false)
            .await
            .unwrap();
        // The upstream deliberately keeps HTTP open until the client receives
        // completion. Waiting for EOF would deadlock and fail the outer deadline.
        delivered.await.unwrap();
    };
    let client = async {
        let response = request_body(
            gateway,
            "/v1/images/generations",
            json!({"model":"agent-default","prompt":"Draw","stream":true,"n":1}),
        )
        .await;
        complete.send(()).unwrap();
        response
    };
    let (_, (status, mime, body)) = timeout(Duration::from_secs(5), async {
        tokio::join!(upstream, client)
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(mime, "text/event-stream");
    let mut framing = SseDecoder::new(65536);
    let events = framing.feed(body.as_bytes()).unwrap();
    framing.finish().unwrap();
    assert_eq!(events.len(), 1);
    let event: Value = serde_json::from_str(&events[0].data).unwrap();
    assert_eq!(event["type"], "image_generation.completed");
    assert_eq!(event["b64_json"], PNG);
    assert_eq!(event["usage"]["total_tokens"], 10);
    let records = usage.events.lock().unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0].status.as_str(), "running");
    assert_eq!(records[0].attempt_id, records[1].attempt_id);
    assert_eq!(records[0].usage.total, None);
    let end = &records[1];
    assert_eq!(end.status.as_str(), "succeeded");
    assert_eq!(end.usage.total, Some(10));
    assert_eq!(end.upstream_response_id.as_deref(), Some("native-image-id"));
    assert_eq!(end.actual_model.as_deref(), Some("native-image-model"));
}
