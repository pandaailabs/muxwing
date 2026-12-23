use super::*;
use muxwing_providers::registry::{ProviderRegistry, register_builtin};
use tracing::instrument::WithSubscriber;

pub(super) fn init_log_capture() {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        // Other tests may register these same callsites without a scoped
        // subscriber. A persistent registry keeps their interest enabled while
        // each capture still writes only events from its own request future.
        tracing::subscriber::set_global_default(tracing_subscriber::registry()).unwrap();
    });
}

#[tokio::test]
async fn speech_error_logs_keep_detail_fields_redacted_and_use_error_severity() {
    init_log_capture();
    // Keep one dispatch alive for every case. Replacing it between cases races
    // callsite registration from the other concurrently running gateway tests.
    let logs = tempfile::NamedTempFile::new().unwrap();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::fmt()
            .json()
            .flatten_event(true)
            .with_max_level(tracing::Level::DEBUG)
            .without_time()
            .with_writer(Mutex::new(logs.reopen().unwrap()))
            .finish(),
    );
    let mut offset = 0;
    for (status, body, _code, _message) in [
        (200, json!(null), None, None),
        (
            401,
            json!({"detail":{"status":"quota_exceeded","message":"Insufficient quota using test-key https://voice.invalid/audio?signature=private-token"}}),
            Some("quota_exceeded"),
            Some("Insufficient quota using [redacted] https://voice.invalid/audio"),
        ),
        (
            400,
            json!({"error":{"code":"invalid_request","message":"Invalid voice"}}),
            Some("invalid_request"),
            Some("Invalid voice"),
        ),
        (
            401,
            json!({"error":null,"detail":"Permission denied using test-key"}),
            None,
            Some("Permission denied using [redacted]"),
        ),
        (
            422,
            json!({"detail":[{"loc":["body","voice"],"msg":"Field required","type":"missing","input":"private-prompt-must-not-log"}]}),
            None,
            None,
        ),
        (
            403,
            json!({"error":{"code":403,"status":"PERMISSION_DENIED","message":"Permission denied","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":"API_DISABLED","domain":"googleapis.com","metadata":{"input":"private-prompt-must-not-log"}}]}}),
            Some("403"),
            Some("Permission denied"),
        ),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut providers =
            ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
        register_builtin(&mut providers).unwrap();
        let (gateway, _) = gateway_with_adapters(
            &format!("http://{}/v1", origin.local_addr().unwrap()),
            Arc::new(providers),
            |snapshot| {
                for config in snapshot.config.providers.values_mut() {
                    config.kind = ProviderKind::OpenAi;
                }
                for deployment in snapshot.config.deployments.values_mut() {
                    deployment
                        .capabilities
                        .insert(muxwing_core::domain::Capability::Speech);
                    deployment.model = "tts-1".into();
                }
            },
        );
        let upstream = async {
            let mut session = response_socket(&origin).await;
            assert_eq!(
                session.req_header().headers["authorization"],
                "Bearer test-key"
            );
            let body = if status == 200 {
                b"audio".to_vec()
            } else {
                body.to_string().into_bytes()
            };
            let mut head = pingora::http::ResponseHeader::build(status, None).unwrap();
            head.insert_header(
                "content-type",
                if status == 200 {
                    "audio/mpeg"
                } else {
                    "application/json"
                },
            )
            .unwrap();
            head.insert_header("content-length", body.len().to_string())
                .unwrap();
            session
                .write_response_header(Box::new(head), false)
                .await
                .unwrap();
            session
                .write_response_body(Some(Bytes::from(body)), true)
                .await
                .unwrap();
        };
        let (_, (downstream_status, _, response)) = async {
            tokio::join!(
                upstream,
                request_body(gateway, "/v1/audio/speech", json!({"model":"agent-default","input":"hello","voice":"test-voice","response_format":"mp3"}))
            )
        }.with_subscriber(dispatch.clone()).await;
        let raw = std::fs::read_to_string(logs.path()).unwrap();
        let captured = &raw[offset..];
        offset = raw.len();
        assert!(!raw.contains("test-key"));
        assert!(!raw.contains("private-token"));
        assert!(!raw.contains("private-prompt-must-not-log"));
        let records: Vec<Value> = captured
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            records.iter().filter(|r| r["level"] == "ERROR").count(),
            usize::from(status != 200)
        );
        for event in ["upstream attempt finished", "http_request"] {
            let record = records
                .iter()
                .find(|record| record["message"] == event)
                .unwrap_or_else(|| panic!("missing {event} log for upstream status {status}, downstream status {downstream_status}, captured events {:?}", records.iter().map(|record| &record["message"]).collect::<Vec<_>>()));
            assert_eq!(
                record["level"],
                if status == 200 || event == "upstream attempt finished" {
                    "INFO"
                } else {
                    "ERROR"
                }
            );
        }
        if status == 200 {
            assert_eq!(downstream_status, 200);
            assert_eq!(response, "audio");
        } else {
            assert_eq!(
                downstream_status,
                if matches!(status, 400 | 422) {
                    status
                } else {
                    502
                }
            );
            assert_eq!(
                serde_json::from_str::<Value>(&response).unwrap()["error"]["code"],
                if status == 401 {
                    "upstream_authentication_failed"
                } else {
                    "upstream_rejected"
                }
            );
            assert!(!response.contains("Permission denied"));
            assert!(!response.contains("Insufficient quota"));
            let diagnostic = records
                .iter()
                .find(|record| record["message"] == "upstream HTTP request rejected")
                .unwrap();
            assert_eq!(diagnostic["level"], "DEBUG");
            let access = records
                .iter()
                .find(|r| r["message"] == "http_request")
                .unwrap();
            for key in [
                "request_id",
                "attempt_id",
                "account",
                "provider",
                "upstream_model",
                "upstream_status",
                "upstream_error_code",
                "upstream_error_message",
                "upstream_error_details",
                "upstream_error_status",
                "upstream_error_metadata",
                "error_body_state",
            ] {
                assert_eq!(access[key], diagnostic[key], "{key}");
            }
            assert_eq!(access["error_status"], downstream_status);
            assert_eq!(access["committed"], false);
            for field in [
                "upstream_error_code",
                "upstream_error_message",
                "upstream_error_metadata",
                "upstream_error_details",
            ] {
                assert!(records.iter().all(|record| record.get(field).is_none()));
            }
        }
    }
}

#[tokio::test]
async fn committed_stream_failure_keeps_http_200_but_logs_error_severity() {
    init_log_capture();
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, _) = compatible_gateway(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        ProviderKind::OpenAi,
        4096,
        2000,
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (headers_sent, headers_received) = tokio::sync::oneshot::channel();
    let logs = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .without_time()
        .with_writer(Mutex::new(logs.reopen().unwrap()))
        .finish();
    let upstream = async {
        let mut session = response_socket(&origin).await;
        let mut head = pingora::http::ResponseHeader::build(200, None).unwrap();
        head.insert_header("content-type", "text/event-stream")
            .unwrap();
        head.insert_header("transfer-encoding", "chunked").unwrap();
        session
            .write_response_header(Box::new(head), false)
            .await
            .unwrap();
        session.write_response_body(
            Some(Bytes::from_static(b"data: {\"id\":\"stream-test\",\"choices\":[{\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}]}\n\n")),
            false,
        ).await.unwrap();
        // Wait for real downstream headers so the failure happens after commitment.
        headers_received.await.unwrap();
        session
            .write_response_body(Some(Bytes::from_static(b"data: invalid-json\n\n")), true)
            .await
            .unwrap();
    };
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
        ctx
    };
    let client = async {
        let response = reqwest::Client::builder().no_proxy().build().unwrap()
            .post(format!("http://{address}/v1/chat/completions"))
            .bearer_auth("test-key")
            .json(&json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],"stream":true}))
            .send().await.unwrap();
        let status = response.status();
        headers_sent.send(()).unwrap();
        // A failed, already committed stream may close without a complete body.
        let _ = response.bytes().await;
        status
    };
    let (_, ctx, status) = timeout(Duration::from_secs(5), async {
        tokio::join!(upstream, server, client)
    })
    .with_subscriber(subscriber)
    .await
    .unwrap();
    assert_eq!(status, 200);
    assert!(ctx.business_failed);
    let records: Vec<Value> = std::fs::read_to_string(logs.path())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let access = records
        .iter()
        .find(|record| record["message"] == "http_request")
        .unwrap();
    assert_eq!(access["status_code"], 200);
    assert_eq!(access["business_failed"], true);
    assert_eq!(access["level"], "ERROR");
    let attempt = records
        .iter()
        .find(|record| record["message"] == "upstream attempt finished")
        .unwrap();
    assert_eq!(attempt["level"], "INFO");
    assert_eq!(records.iter().filter(|r| r["level"] == "ERROR").count(), 1);
    assert_eq!(access["committed"], true);
    assert_eq!(access["code"], attempt["error_code"]);
    assert_eq!(access["error_status"], attempt["error_status"]);
    assert_eq!(access["attempt_id"], attempt["attempt_id"]);
    assert_eq!(attempt["success"], false);
}

fn compatible_gateway(
    url: &str,
    provider: ProviderKind,
    limit: usize,
    deadline_ms: u64,
) -> (Gateway, Arc<Usage>) {
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    gateway_with_adapters(url, Arc::new(providers), |snapshot| {
        for config in snapshot.config.providers.values_mut() {
            config.kind = provider;
        }
        snapshot.config.limits.max_response_bytes = limit;
        let alternative = DeploymentId("alternative".into());
        let deployment = snapshot.config.deployments.values().next().unwrap().clone();
        snapshot
            .config
            .deployments
            .insert(alternative.clone(), deployment);
        for model in snapshot.config.models.values_mut() {
            model.deployments.push(alternative.clone());
            model.retry.max_attempts = 3;
            model.retry.replay_ambiguous_text = true;
            model.retry.total_timeout_ms = deadline_ms;
        }
    })
}

async fn response_socket(origin: &TcpListener) -> Session {
    let (socket, _) = origin.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    while session.read_request_body().await.unwrap().is_some() {}
    session
}

fn authentication_gateway(url: &str, provider: ProviderKind) -> (Gateway, Arc<Usage>) {
    authentication_routes(url, provider, true)
}
fn authentication_routes(
    url: &str,
    provider: ProviderKind,
    with_fallback: bool,
) -> (Gateway, Arc<Usage>) {
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    gateway_with_adapters(url, Arc::new(providers), |snapshot| {
        for config in snapshot.config.providers.values_mut() {
            config.kind = provider;
        }
        let original = snapshot.config.deployments.values().next().unwrap().clone();
        snapshot.credentials.insert(
            original.account.clone(),
            Arc::new(ManagedCredential {
                value: Some("rejected-key"),
                pending: false,
                calls: AtomicUsize::new(0),
            }),
        );
        let mut duplicate = original.clone();
        duplicate.priority = 1;
        snapshot
            .config
            .deployments
            .insert(DeploymentId("same-rejected-account".into()), duplicate);
        let mut fallback = original.clone();
        fallback.priority = 2;
        fallback.account = AccountId("healthy-account".into());
        snapshot.config.accounts.insert(
            fallback.account.clone(),
            snapshot.config.accounts[&original.account].clone(),
        );
        snapshot.credentials.insert(
            fallback.account.clone(),
            Arc::new(ManagedCredential {
                value: Some("healthy-key"),
                pending: false,
                calls: AtomicUsize::new(0),
            }),
        );
        snapshot
            .config
            .deployments
            .insert(DeploymentId("healthy-deployment".into()), fallback);
        for model in snapshot.config.models.values_mut() {
            model.strategy = muxwing_config::Strategy::Priority;
            model
                .deployments
                .push(DeploymentId("same-rejected-account".into()));
            if with_fallback {
                model
                    .deployments
                    .push(DeploymentId("healthy-deployment".into()));
            }
            model.retry.max_attempts = 2;
            model.retry.backoff_ms = 0;
            model.retry.total_timeout_ms = 2000;
            model.retry.replay_ambiguous_text = false;
        }
    })
}

pub(super) async fn reply(session: &mut Session, status: u16, body: &[u8]) {
    let mut head = pingora::http::ResponseHeader::build(status, None).unwrap();
    head.insert_header("content-type", "application/json")
        .unwrap();
    head.insert_header("content-length", body.len().to_string())
        .unwrap();
    session
        .write_response_header(Box::new(head), false)
        .await
        .unwrap();
    session
        .write_response_body(Some(Bytes::copy_from_slice(body)), true)
        .await
        .unwrap();
}

#[tokio::test]
async fn http_authentication_rejection_skips_every_deployment_of_that_account() {
    init_log_capture();
    let logs = tempfile::NamedTempFile::new().unwrap();
    let dispatch = tracing::Dispatch::new(
        tracing_subscriber::fmt()
            .json()
            .flatten_event(true)
            .without_time()
            .with_writer(Mutex::new(logs.reopen().unwrap()))
            .finish(),
    );
    for (provider, upstream_status, rejection) in [
        (
            ProviderKind::OpenAi,
            401,
            br#"{"error":{"code":"invalid_api_key","message":"private rejected-key"}}"#.as_slice(),
        ),
        (
            ProviderKind::OpenAi,
            403,
            br#"{"error":{"code":"invalid_api_key","message":"private rejected-key"}}"#.as_slice(),
        ),
        (
            ProviderKind::OpenRouter,
            401,
            br#"{"error":{"code":401,"message":"private rejected-key"}}"#.as_slice(),
        ),
        (
            ProviderKind::OpenAi,
            401,
            br#"{"error":{"message":"changed authentication format"}}"#.as_slice(),
        ),
        (ProviderKind::OpenAi, 401, b"".as_slice()),
        (ProviderKind::OpenRouter, 401, br#"{"error":{"code":401,"message":"Provider returned error","metadata":{"raw":{"error":"Insufficient credits using rejected-key"}}}}"#.as_slice()),
        (
            ProviderKind::OpenAi,
            401,
            b"<html>authentication proxy unavailable</html>".as_slice(),
        ),
        (
            ProviderKind::OpenRouter,
            401,
            br#"{"error":{"code":"new_provider_code"}}"#.as_slice(),
        ),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) = authentication_gateway(
            &format!("http://{}/v1", origin.local_addr().unwrap()),
            provider,
        );
        let upstream = async {
            let mut first = response_socket(&origin).await;
            assert_eq!(
                first.req_header().headers["authorization"],
                "Bearer rejected-key"
            );
            reply(&mut first, upstream_status, rejection).await;
            let mut second = response_socket(&origin).await;
            assert_eq!(
                second.req_header().headers["authorization"],
                "Bearer healthy-key"
            );
            reply(&mut second, 200, br#"{"id":"healthy","object":"chat.completion","choices":[{"message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}]}"#).await;
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
            tokio::join!(upstream, request(gateway, false))
        })
        .with_subscriber(dispatch.clone())
        .await
        .unwrap();
        let events: Vec<Value> = std::fs::read_to_string(logs.path())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let current_id = &events.last().unwrap()["request_id"];
        let failures: Vec<_> = events.iter().filter(|e| &e["request_id"] == current_id && e["level"] == "ERROR").collect();
        assert_eq!(failures.len(), 1, "failed upstream must be visible even when fallback succeeds");
        let failure = failures[0];
        assert_eq!(failure["upstream_status"], upstream_status);
        assert_eq!(failure["account"], "mock-account");
        assert_eq!(failure["error_code"], "upstream_authentication_failed");
        assert!(!failure.to_string().contains("rejected-key"));
        assert!(failure.get("upstream_error_message").is_none());
        assert!(failure.get("upstream_error_metadata").is_none());
        let access = events
            .iter()
            .rev()
            .find(|r| r["message"] == "http_request")
            .unwrap();
        assert_eq!(access["level"], "INFO");
        assert!(access.get("upstream_error_code").is_none());
        assert!(access.get("code").is_none());
        assert_eq!(status, 200);
        assert!(body.contains("hello"));
        assert!(!body.contains("rejected-key"));
        let records = usage.events.lock().unwrap();
        assert_eq!(records.len(), 4);
        assert_eq!(records[1].account, "mock-account");
        assert_eq!(records[1].acceptance, "rejected");
        assert_eq!(
            records[1].error_code.as_deref(),
            Some("upstream_authentication_failed")
        );
        assert_eq!(records[3].account, "healthy-account");
        assert_eq!(records[3].attempt_number, 2);
        assert_eq!(
            records[3].retry_reason.as_deref(),
            Some("upstream_authentication_failed")
        );
        assert_eq!(usage.metrics.reserved.load(Ordering::Relaxed), 0);
    }
}

#[tokio::test]
async fn explicit_http_request_rejections_do_not_fallback() {
    for (provider, status, rejection) in [
        (
            ProviderKind::OpenAi,
            400,
            br#"{"error":{"code":"data_inspection_failed","type":"data_inspection_failed","message":"Output data may contain inappropriate content."}}"#.as_slice(),
        ),
        (
            ProviderKind::OpenRouter,
            403,
            br#"{"error":{"code":403,"metadata":{"error_type":"content_policy_violation"}}}"#
                .as_slice(),
        ),
        (
            ProviderKind::OpenRouter,
            401,
            br#"{"error":{"code":401,"metadata":{"error_type":"refusal"}}}"#.as_slice(),
        ),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) = authentication_gateway(
            &format!("http://{}/v1", origin.local_addr().unwrap()),
            provider,
        );
        let upstream = async {
            let mut session = response_socket(&origin).await;
            reply(&mut session, status, rejection).await;
        };
        let (_, (downstream_status, _, body)) = tokio::join!(upstream, request(gateway, false));
        assert_eq!(downstream_status, 400);
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
            "content_policy_violation"
        );
        assert!(
            timeout(Duration::from_millis(20), origin.accept())
                .await
                .is_err()
        );
        assert_eq!(usage.events.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn structured_context_rejection_reaches_chat_and_responses_clients_without_fallback() {
    for provider in [ProviderKind::OpenAi, ProviderKind::OpenRouter] {
        for (path, input) in [
            (
                "/v1/chat/completions",
                json!({"messages":[{"role":"user","content":"long history"}]}),
            ),
            ("/v1/responses", json!({"input":"long history"})),
        ] {
            let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let (gateway, usage) = compatible_gateway(
                &format!("http://{}/v1", origin.local_addr().unwrap()),
                provider,
                4096,
                2000,
            );
            let upstream = async {
                let mut session = response_socket(&origin).await;
                let mut head = pingora::http::ResponseHeader::build(400, None).unwrap();
                head.insert_header("content-type", "application/json")
                    .unwrap();
                head.insert_header("transfer-encoding", "chunked").unwrap();
                session
                    .write_response_header(Box::new(head), false)
                    .await
                    .unwrap();
                for chunk in [
                    br#"{"error":{"code":"context_length_"#.as_slice(),
                    br#"exceeded","message":"private-provider-account"}}"#,
                ] {
                    session
                        .write_response_body(Some(Bytes::copy_from_slice(chunk)), false)
                        .await
                        .unwrap();
                }
                session.write_response_body(None, true).await.unwrap();
            };
            let mut body = input;
            body["model"] = json!("agent-default");
            body["stream"] = json!(true);
            let (_, (status, _, body)) = tokio::join!(upstream, request_body(gateway, path, body));
            assert_eq!(status, 400);
            let error: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(error["error"]["code"], "context_length_exceeded");
            assert_eq!(error["error"]["type"], "invalid_request_error");
            assert!(!body.contains("private-provider-account"));
            assert!(
                timeout(Duration::from_millis(20), origin.accept())
                    .await
                    .is_err()
            );
            let records = usage.events.lock().unwrap();
            assert_eq!(records.len(), 2);
            let event = &records[1];
            assert_eq!(event.attempt_id, records[0].attempt_id);
            assert_eq!(event.error_code.as_deref(), Some("context_length_exceeded"));
            assert_eq!(event.acceptance, "rejected");
            assert_eq!(event.upstream_status, Some(400));
            assert_eq!(event.usage.total, None);
        }
    }
}

#[tokio::test]
async fn truncated_or_oversized_error_bodies_keep_the_http_rejection_without_retrying() {
    let error = br#"{"error":{"code":"context_length_exceeded"}}"#;
    for (declared_length, limit) in [
        (Some(error.len() + 1), 4096),
        (Some(error.len()), 16),
        (None, 16),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, usage) = compatible_gateway(
            &format!("http://{}/v1", origin.local_addr().unwrap()),
            ProviderKind::OpenAi,
            limit,
            2000,
        );
        let upstream = async {
            let mut session = response_socket(&origin).await;
            let mut head = pingora::http::ResponseHeader::build(400, None).unwrap();
            head.insert_header("content-type", "application/json")
                .unwrap();
            if let Some(length) = declared_length {
                head.insert_header("content-length", length.to_string())
                    .unwrap();
            } else {
                head.insert_header("transfer-encoding", "chunked").unwrap();
            }
            session
                .write_response_header(Box::new(head), false)
                .await
                .unwrap();
            let _ = session
                .write_response_body(Some(Bytes::copy_from_slice(error)), false)
                .await;
            session.shutdown().await;
        };
        let (_, (status, _, body)) = tokio::join!(upstream, request(gateway, false));
        assert_eq!(status, 400);
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
            "upstream_rejected"
        );
        assert!(
            timeout(Duration::from_millis(20), origin.accept())
                .await
                .is_err()
        );
        let records = usage.events.lock().unwrap();
        assert_eq!(records.len(), 2);
        assert_eq!(records[1].upstream_status, Some(400));
        assert_eq!(records[1].error_code.as_deref(), Some("upstream_rejected"));
    }
}

#[tokio::test]
async fn stalled_error_body_obeys_the_original_deadline_and_finishes_accounting() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (gateway, usage) = compatible_gateway(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        ProviderKind::OpenAi,
        4096,
        200,
    );
    let (completed, delivered) = tokio::sync::oneshot::channel();
    let upstream = async {
        let mut session = response_socket(&origin).await;
        let mut head = pingora::http::ResponseHeader::build(400, None).unwrap();
        head.insert_header("content-type", "application/json")
            .unwrap();
        head.insert_header("content-length", "1000").unwrap();
        session
            .write_response_header(Box::new(head), false)
            .await
            .unwrap();
        delivered.await.unwrap();
    };
    let client = async {
        let result = request(gateway, false).await;
        completed.send(()).unwrap();
        result
    };
    let (_, (status, _, body)) = tokio::join!(upstream, client);
    assert_eq!(status, 504);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
        "deadline_exceeded"
    );
    let records = usage.events.lock().unwrap();
    assert_eq!(records.len(), 2);
    assert_eq!(records[1].attempt_id, records[0].attempt_id);
    assert_eq!(records[1].status.as_str(), "interrupted");
    assert_eq!(records[1].upstream_status, Some(400));
}

#[tokio::test]
async fn dashscope_text_policy_only_changes_log_severity() {
    init_log_capture();
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            for provider in snapshot.config.providers.values_mut() {
                provider.kind = ProviderKind::Dashscope;
            }
            snapshot.config.request_log_rules = serde_json::from_value(json!([{
                "level":"WARN", "statuses":[400], "codes":["upstream_rejected"],
                "upstream_status":400, "upstream_codes":["data_inspection_failed"],
                "upstream_message_prefixes":["Input text data may contain inappropriate content."]
            }]))
            .unwrap();
        },
    );
    let logs = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .without_time()
        .with_writer(Mutex::new(logs.reopen().unwrap()))
        .finish();
    let upstream = async {
        let mut session = response_socket(&origin).await;
        reply(&mut session, 400, br#"{"error":{"code":"data_inspection_failed","message":"Input text data may contain inappropriate content."}}"#).await;
    };
    let (_, (status, _, body)) = async { tokio::join!(upstream, request(gateway, false)) }
        .with_subscriber(subscriber)
        .await;
    assert_eq!(status, 400);
    assert_eq!(
        serde_json::from_str::<Value>(&body).unwrap()["error"]["code"],
        "upstream_rejected"
    );
    assert_eq!(usage.events.lock().unwrap().len(), 2);
    let records: Vec<Value> = std::fs::read_to_string(logs.path())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let errors: Vec<_> = records
        .iter()
        .filter(|r| r["level"] == "ERROR")
        .map(|r| &r["message"])
        .collect();
    assert!(errors.is_empty(), "{errors:?}");
    let access = records
        .iter()
        .find(|r| r["message"] == "http_request")
        .unwrap();
    assert_eq!(access["level"], "WARN");
    assert_eq!(access["code"], "upstream_rejected");
    assert!(access.get("upstream_error_message").is_none());
    assert_eq!(access["status_code"], 400);
    assert_eq!(access["upstream_status"], 400);
    assert_eq!(access["model"], "agent-default");
    assert!(access["provider"].is_string());
    assert!(access["deployment"].is_string());
    assert_eq!(access["committed"], false);
}

#[tokio::test]
async fn only_distinct_auth_failures_raise_errors_even_when_routes_run_out() {
    init_log_capture();
    for count in 1..=2 {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (gateway, _) = authentication_routes(
            &format!("http://{}/v1", origin.local_addr().unwrap()),
            ProviderKind::OpenAi,
            count == 2,
        );
        let logs = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .flatten_event(true)
            .without_time()
            .with_writer(Mutex::new(logs.reopen().unwrap()))
            .finish();
        let upstream = async {
            for _ in 0..count {
                let mut session = response_socket(&origin).await;
                reply(
                    &mut session,
                    401,
                    br#"{"error":"invalid_grant","error_description":"Invalid JWT Signature."}"#,
                )
                .await;
            }
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
            tokio::join!(upstream, request(gateway, false))
        })
        .with_subscriber(subscriber)
        .await
        .unwrap();
        assert_eq!(status, 502);
        assert!(!body.contains("Signature"));
        let errors: Vec<Value> = std::fs::read_to_string(logs.path())
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|e| e["level"] == "ERROR")
            .collect();
        assert_eq!(errors.len(), count);
        assert!(
            errors
                .iter()
                .all(|e| e.get("upstream_error_message").is_none())
        );
        assert_eq!(errors.last().unwrap()["message"], "http_request");
        if count == 2 {
            assert_eq!(errors[0]["message"], "upstream attempt finished");
            assert_ne!(errors[0]["attempt_id"], errors[1]["attempt_id"]);
        }
    }
}
