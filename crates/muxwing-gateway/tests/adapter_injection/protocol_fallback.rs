use super::*;
use muxwing_config::{HttpFallbackPolicy, Strategy};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

fn fixture(origin: &TcpListener, replay: bool, budget: u32, automatic: bool) -> GatewayComponents {
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    gateway_components(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            for provider in snapshot.config.providers.values_mut() {
                provider.kind = ProviderKind::OpenAi;
            }
            for account in snapshot.config.accounts.values_mut() {
                account.circuit_breaker.failure_threshold = 1;
            }
            let mut backup = snapshot.config.deployments.values().next().unwrap().clone();
            backup.model = "backup".into();
            backup.priority = 10;
            snapshot
                .config
                .deployments
                .insert(DeploymentId("backup".into()), backup);
            let group = snapshot.config.models.get_mut("agent-default").unwrap();
            group.deployments.push(DeploymentId("backup".into()));
            group.strategy = Strategy::Priority;
            group.retry.max_attempts = 2;
            group.retry.replay_ambiguous_text = replay;
            group.retry.backoff_ms = 0;
            group.retry.total_timeout_ms = 2000;
            group.retry.http_failure.unknown_max_fallbacks = budget;
            if !automatic {
                group.retry.http_failure.mode = HttpFallbackPolicy::StatusCodes;
            }
        },
    )
}

async fn raw_reply(session: &mut Session, mime: &str, body: &[u8]) {
    let mut header = pingora::http::ResponseHeader::build(200, None).unwrap();
    header
        .insert_header("content-type", mime.to_owned())
        .unwrap();
    header
        .insert_header("content-length", body.len().to_string())
        .unwrap();
    session
        .write_response_header(Box::new(header), false)
        .await
        .unwrap();
    // A header-level rejection may close the socket without reading the body.
    let _ = session
        .write_response_body(Some(Bytes::copy_from_slice(body)), true)
        .await;
}

#[derive(Clone, Copy)]
enum Expected {
    Fallback,
    Failed,
    Partial,
}

async fn exercise(
    mime: &str,
    body: &[u8],
    replay: bool,
    budget: u32,
    automatic: bool,
    extra: Value,
    expected: Expected,
) {
    let expected_fallback = matches!(expected, Expected::Fallback);
    let committed = matches!(expected, Expected::Partial);
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage, engine, _, capacity) = fixture(&origin, replay, budget, automatic);
    let mut input = json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],"stream":mime=="text/event-stream"});
    input
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let upstream = async {
        let (mut first, _) = fallback::receive(&origin).await;
        raw_reply(&mut first, mime, body).await;
        if expected_fallback {
            let (mut second, request) = fallback::receive(&origin).await;
            assert_eq!(request["model"], "backup");
            if request["stream"] == true {
                raw_reply(&mut second,"text/event-stream",b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"READY\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n").await;
            } else {
                fallback::reply(&mut second,200,json!({"id":"ok","choices":[{"index":0,"message":{"role":"assistant","content":"READY"},"finish_reason":"stop"}]})).await;
            }
        } else {
            assert!(
                timeout(Duration::from_millis(100), origin.accept())
                    .await
                    .is_err()
            );
        }
    };
    let (_, (status, _, response)) = timeout(Duration::from_secs(4), async {
        tokio::join!(upstream, async {
            if committed {
                request_ending_with_disconnect(&gateway, input).await
            } else {
                request_body_ref(&gateway, "/v1/chat/completions", input).await
            }
        })
    })
    .await
    .unwrap();
    assert_eq!(
        status,
        if expected_fallback || committed {
            200
        } else {
            502
        },
        "{response}"
    );
    assert_eq!(response.contains("READY"), expected_fallback, "{response}");
    assert!(!response.contains("<html>"));
    if committed {
        assert!(response.contains("partial"));
        assert!(!response.contains("[DONE]"));
        assert_eq!(
            usage
                .events
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .error_code
                .as_deref(),
            Some("upstream_protocol_error")
        );
    }
    assert_eq!(
        usage.events.lock().unwrap().len(),
        if expected_fallback { 4 } else { 2 }
    );
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(capacity.active(), 0);
    assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
}

// A failure after SSE output deliberately ends the HTTP stream incompletely.
// Read the raw bytes to assert the partial result and absence of a second model;
// the ordinary helper correctly rejects this as an invalid chunked response.
async fn request_ending_with_disconnect(gateway: &Gateway, body: Value) -> (u16, String, String) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = async {
        let (socket, _) = listener.accept().await.unwrap();
        let mut session = Session::new_h1(Box::new(Stream::from(socket)));
        assert!(session.as_downstream_mut().read_request().await.unwrap());
        let mut ctx = gateway.new_ctx();
        gateway
            .request_filter(&mut session, &mut ctx)
            .await
            .unwrap();
        gateway.logging(&mut session, None, &mut ctx).await;
    };
    let client = async {
        let mut socket = tokio::net::TcpStream::connect(address).await.unwrap();
        let body = body.to_string();
        let request = format!(
            "POST /v1/chat/completions HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer test-key\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut bytes = Vec::new();
        socket.read_to_end(&mut bytes).await.unwrap();
        let raw = String::from_utf8(bytes).unwrap();
        let status = raw.split_whitespace().nth(1).unwrap().parse().unwrap();
        (status, String::new(), raw)
    };
    tokio::join!(server, client).1
}

#[tokio::test]
async fn unexpected_upgrade_and_encoding_follow_configured_protocol_failover() {
    for status in [101, 200] {
        for (replay, budget, automatic, fallback_allowed) in [
            (true, 1, true, true),
            (false, 1, true, false),
            (true, 0, true, false),
            (true, 1, false, false),
        ] {
            let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (gateway, usage, engine, _, capacity) = fixture(&origin, replay, budget, automatic);
            let upstream = async {
                let (mut first, _) = fallback::receive(&origin).await;
                let mut header = pingora::http::ResponseHeader::build(status, None).unwrap();
                header
                    .insert_header("content-type", "application/json")
                    .unwrap();
                header.insert_header("content-encoding", "gzip").unwrap();
                header.insert_header("content-length", "0").unwrap();
                first
                    .write_response_header(Box::new(header), false)
                    .await
                    .unwrap();
                first.shutdown().await;
                if fallback_allowed {
                    let (mut second, body) = fallback::receive(&origin).await;
                    assert_eq!(body["model"], "backup");
                    fallback::reply(&mut second, 200, json!({"id":"backup","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]})).await;
                }
            };
            let (_, (response_status, _, body)) = timeout(Duration::from_secs(5), async {
                tokio::join!(upstream, request(gateway, false))
            })
            .await
            .unwrap();
            assert_eq!(
                response_status == 200,
                fallback_allowed,
                "upstream={status}: {body}"
            );
            assert_eq!(
                usage.events.lock().unwrap().len(),
                if fallback_allowed { 4 } else { 2 }
            );
            assert_eq!(engine.admission.active(), 0);
            assert_eq!(capacity.active(), 0);
            assert_eq!(usage.metrics.reserved.load(Ordering::Acquire), 0);
        }
    }
}

#[tokio::test]
async fn invalid_success_responses_use_generic_bounded_failover_before_output() {
    for (mime, body) in [
        ("text/html", b"<html>upstream unavailable</html>".as_slice()),
        (
            "application/json",
            b"<html>wrong declared type</html>".as_slice(),
        ),
        ("application/json", b"{\"choices\":".as_slice()),
        ("application/json", b"\xff\xfeinvalid".as_slice()),
        ("application/json", b"".as_slice()),
        ("text/event-stream", b"data: not-json\n\n".as_slice()),
        (
            "text/event-stream",
            b"data: {\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\"}}]}\n\n"
                .as_slice(),
        ),
    ] {
        exercise(mime, body, true, 1, true, json!({}), Expected::Fallback).await;
    }
}

#[tokio::test]
async fn protocol_failover_respects_operator_budget_replay_safety_and_legacy_mode() {
    for (replay, budget, automatic, extra) in [
        (false, 1, true, json!({})),
        (true, 0, true, json!({})),
        (true, 1, false, json!({})),
    ] {
        exercise(
            "application/json",
            b"not json",
            replay,
            budget,
            automatic,
            extra,
            Expected::Failed,
        )
        .await;
    }
    // Ignored top-level fields cannot introduce server-side work in the submission.
    exercise(
        "application/json",
        b"not json",
        true,
        1,
        true,
        json!({"unknown_extension":{"may_execute":true}}),
        Expected::Fallback,
    )
    .await;
    for error in [
        br#"{"error":{"type":"invalid_request_error"}}"#.as_slice(),
        br#"{"error":{"code":"content_policy_violation"}}"#.as_slice(),
    ] {
        exercise(
            "application/json",
            error,
            true,
            1,
            true,
            json!({}),
            Expected::Failed,
        )
        .await;
    }
    exercise(
        "text/event-stream",
        b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}]}\n\n",
        true,
        1,
        true,
        json!({}),
        Expected::Partial,
    )
    .await;
}

#[tokio::test]
async fn incompatible_content_type_falls_back_without_waiting_for_the_error_page_body() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, _, engine, _, capacity) = fixture(&origin, true, 1, true);
    let upstream = async {
        let (mut first, _) = fallback::receive(&origin).await;
        let mut header = pingora::http::ResponseHeader::build(200, None).unwrap();
        header
            .insert_header("content-type", "text/html; charset=utf-8")
            .unwrap();
        header.insert_header("content-length", "1000000").unwrap();
        first
            .write_response_header(Box::new(header), false)
            .await
            .unwrap();
        // No first-response body or EOF. The next origin must be reached now.
        let (mut second, _) = timeout(Duration::from_millis(750), fallback::receive(&origin))
            .await
            .unwrap();
        fallback::reply(&mut second,200,json!({"choices":[{"message":{"role":"assistant","content":"READY"},"finish_reason":"stop"}]})).await;
        first.shutdown().await;
    };
    let (_, (status, _, body)) = timeout(Duration::from_secs(4), async {
        tokio::join!(upstream, request(gateway, false))
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    assert_eq!(engine.admission.active(), 0);
    assert_eq!(capacity.active(), 0);
}
