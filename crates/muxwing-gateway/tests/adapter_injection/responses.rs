use super::*;
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

#[tokio::test]
async fn openrouter_responses_complete_and_account_once_with_or_without_sentinel() {
    let mut event = json!({"type":"response.completed",
        "response":{"id":"gen-router","model":"actual-model","status":"completed","output":[],
        "usage":{"input_tokens":8,"output_tokens":2,"total_tokens":10}}});
    let terminal = format!("data: {event}\n\n");
    event["response"]["access_programs"] = Value::Null;
    let native_usage = event["response"]["usage"].take();
    event["response"]["muxwing"] = json!({"provider_usage": native_usage});
    let normalized = format!("data: {event}\n\n");
    let sentinel = "data: [DONE]\r\n\r\n";
    for split in 0..=sentinel.len() {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut providers =
            ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
        register_builtin(&mut providers).unwrap();
        let (gateway, usage) = gateway_with_adapters(
            &format!("http://{}/v1", origin.local_addr().unwrap()),
            Arc::new(providers),
            |snapshot| {
                for provider in snapshot.config.providers.values_mut() {
                    provider.kind = ProviderKind::OpenRouter;
                }
            },
        );
        let upstream = async {
            let (socket, _) = origin.accept().await.unwrap();
            let mut session = Session::new_h1(Box::new(Stream::from(socket)));
            assert!(session.as_downstream_mut().read_request().await.unwrap());
            while session.read_request_body().await.unwrap().is_some() {}
            let mut head = pingora::http::ResponseHeader::build(200, None).unwrap();
            head.insert_header("content-type", "text/event-stream")
                .unwrap();
            head.insert_header("transfer-encoding", "chunked").unwrap();
            session
                .write_response_header(Box::new(head), false)
                .await
                .unwrap();
            let first = format!("{terminal}{}", &sentinel[..split]);
            session
                .write_response_body(Some(Bytes::from(first)), false)
                .await
                .unwrap();
            // split=0 also covers a valid completed HTTP body with no sentinel.
            if split > 0 && split < sentinel.len() {
                session
                    .write_response_body(
                        Some(Bytes::copy_from_slice(&sentinel.as_bytes()[split..])),
                        false,
                    )
                    .await
                    .unwrap();
            }
            session.write_response_body(None, true).await.unwrap();
        };
        let (_, (status, media_type, body)) = tokio::join!(
            upstream,
            request_body(
                gateway,
                "/v1/responses",
                json!({"model":"agent-default","input":"hello","stream":true})
            )
        );
        assert_eq!(
            (status, media_type.as_str(), body.as_str()),
            (200, "text/event-stream", normalized.as_str())
        );
        let records = usage.events.lock().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].attempt_id, records[1].attempt_id);
        assert_eq!(
            records[1].status,
            muxwing_core::usage::AttemptStatus::Succeeded
        );
        assert_eq!(
            records[1].upstream_response_id.as_deref(),
            Some("gen-router")
        );
        assert_eq!(records[1].usage.total, Some(10));
        assert_eq!(records[1].usage.input, Some(8));
        assert_eq!(records[1].usage.output, Some(2));
        assert_eq!(records[1].usage.raw.as_ref(), Some(&native_usage));
    }
}

#[tokio::test]
async fn cancelling_responses_after_text_delta_records_interrupted_without_replay() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            for provider in snapshot.config.providers.values_mut() {
                provider.kind = ProviderKind::OpenRouter;
            }
        },
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(socket)));
        assert!(session.as_downstream_mut().read_request().await.unwrap());
        gateway
            .request_filter(&mut session, &mut gateway.new_ctx())
            .await
            .unwrap();
    };
    let upstream = async {
        let (socket, _) = origin.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(socket)));
        assert!(session.as_downstream_mut().read_request().await.unwrap());
        while session.read_request_body().await.unwrap().is_some() {}
        let mut head = pingora::http::ResponseHeader::build(200, None).unwrap();
        head.insert_header("content-type", "text/event-stream")
            .unwrap();
        head.insert_header("transfer-encoding", "chunked").unwrap();
        session
            .write_response_header(Box::new(head), false)
            .await
            .unwrap();
        let created = json!({"type":"response.created","response":{"id":"gen-interrupted",
            "model":"actual-model","status":"in_progress","output":[],"usage":null}});
        let delta = json!({"type":"response.output_text.delta","item_id":"msg-1",
            "output_index":0,"content_index":0,"delta":"public text before cancellation"});
        session
            .write_response_body(
                Some(Bytes::from(format!("data: {created}\n\ndata: {delta}\n\n"))),
                false,
            )
            .await
            .unwrap();
        // The gateway must close this still-in-progress request after its caller
        // disconnects, instead of waiting for a terminal frame or replaying it.
        let closed = session
            .as_downstream_mut()
            .read_body_or_idle(true)
            .await
            .unwrap_err();
        assert_eq!(closed.etype, pingora::ErrorType::ConnectionClosed);
    };
    let client = async {
        let mut response = reqwest::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("http://{address}/v1/responses"))
            .bearer_auth("test-key")
            .json(&json!({"model":"agent-default","input":"hello","stream":true}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let first = response.chunk().await.unwrap().unwrap();
        assert!(String::from_utf8_lossy(&first).contains("public text before cancellation"));
        drop(response);
    };
    timeout(Duration::from_secs(5), async {
        tokio::join!(server, upstream, client);
    })
    .await
    .unwrap();
    let records = usage.events.lock().unwrap();
    assert_eq!(records.len(), 2, "cancelled inference must not be replayed");
    assert_eq!(records[0].attempt_id, records[1].attempt_id);
    let event = &records[1];
    assert_eq!(
        event.status,
        muxwing_core::usage::AttemptStatus::Interrupted
    );
    assert_eq!(event.error_code.as_deref(), Some("client_disconnected"));
    assert_eq!(
        event.upstream_response_id.as_deref(),
        Some("gen-interrupted")
    );
    assert_eq!(event.upstream_status, Some(200));
    assert_eq!(event.attempt_number, 1);
    assert!(event.first_output_ms.is_some());
    assert!(
        event.usage.input.is_none() && event.usage.output.is_none() && event.usage.total.is_none()
    );
    assert!(event.usage.raw.is_none());
}
