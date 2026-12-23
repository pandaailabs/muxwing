use super::*;
use muxwing_core::usage::AttemptStatus;
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

fn incomplete_response(reason: &str) -> Value {
    json!({
        "id":"resp-incomplete", "object":"response", "access_programs":null,
        "created_at":1, "model":"actual-model", "status":"incomplete",
        "error":null, "incomplete_details":{"reason":reason}, "instructions":null,
        "tools":[], "parallel_tool_calls":true, "metadata":{}, "tool_choice":"auto",
        "temperature":1, "top_p":1,
        "output":[{"id":"msg-partial","type":"message","role":"assistant",
            "status":"incomplete","content":[{"type":"output_text","text":"partial answer","annotations":[]}]}],
        "usage":{"input_tokens":7,"output_tokens":3,"total_tokens":10,
            "input_tokens_details":{"cached_tokens":2,"cache_write_tokens":0},
            "output_tokens_details":{"reasoning_tokens":1}}
    })
}

#[tokio::test]
async fn incomplete_responses_json_and_sse_account_partial_without_retry_or_fallback() {
    for stream in [false, true] {
        for reason in ["max_output_tokens", "content_filter"] {
            let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut providers =
                ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
            register_builtin(&mut providers).unwrap();
            let (gateway, usage) = gateway_with_adapters(
                &format!("http://{}/v1", origin.local_addr().unwrap()),
                Arc::new(providers),
                |snapshot| {
                    for provider in snapshot.config.providers.values_mut() {
                        provider.kind = ProviderKind::OpenAi;
                    }
                    let mut alternative =
                        snapshot.config.deployments.values().next().unwrap().clone();
                    let original = alternative.account.clone();
                    alternative.account = AccountId("alternative-account".into());
                    alternative.priority = 1;
                    snapshot.config.accounts.insert(
                        alternative.account.clone(),
                        snapshot.config.accounts[&original].clone(),
                    );
                    snapshot.credentials.insert(
                        alternative.account.clone(),
                        snapshot.credentials[&original].clone(),
                    );
                    let alternative_id = DeploymentId("alternative".into());
                    snapshot
                        .config
                        .deployments
                        .insert(alternative_id.clone(), alternative);
                    let model = snapshot.config.models.get_mut("agent-default").unwrap();
                    model.strategy = muxwing_config::Strategy::Priority;
                    model.deployments.push(alternative_id);
                    model.retry.max_attempts = 3;
                    model.retry.replay_ambiguous_text = true;
                },
            );
            let response = incomplete_response(reason);
            let expected = if stream {
                format!(
                    "event: response.output_text.delta\ndata: {}\n\nevent: response.incomplete\ndata: {}\n\n",
                    json!({"type":"response.output_text.delta","item_id":"msg-partial","output_index":0,
                        "content_index":0,"delta":"partial answer","sequence_number":0}),
                    json!({"type":"response.incomplete","sequence_number":1,"response":response})
                )
            } else {
                response.to_string()
            };
            let media_type = if stream {
                "text/event-stream"
            } else {
                "application/json"
            };
            let upstream = async {
                let (socket, _) = origin.accept().await.unwrap();
                let mut session = Session::new_h1(Box::new(Stream::from(socket)));
                assert!(session.as_downstream_mut().read_request().await.unwrap());
                while session.read_request_body().await.unwrap().is_some() {}
                let mut head = pingora::http::ResponseHeader::build(200, None).unwrap();
                head.insert_header("content-type", media_type).unwrap();
                head.insert_header("transfer-encoding", "chunked").unwrap();
                session
                    .write_response_header(Box::new(head), false)
                    .await
                    .unwrap();
                for chunk in expected.as_bytes().chunks(17) {
                    session
                        .write_response_body(Some(Bytes::copy_from_slice(chunk)), false)
                        .await
                        .unwrap();
                }
                session.write_response_body(None, true).await.unwrap();
            };
            let (_, (status, actual_type, body)) = tokio::join!(
                upstream,
                request_body(
                    gateway,
                    "/v1/responses",
                    json!({"model":"agent-default","input":"hello","stream":stream})
                )
            );
            assert_eq!(
                (status, actual_type.as_str(), body.as_str()),
                (200, media_type, expected.as_str())
            );
            assert!(
                timeout(Duration::from_millis(20), origin.accept())
                    .await
                    .is_err()
            );
            let records = usage.events.lock().unwrap();
            assert_eq!(records.len(), 2);
            let event = &records[1];
            assert_eq!(event.attempt_id, records[0].attempt_id);
            assert_eq!(event.status, AttemptStatus::PartialSuccess);
            assert_eq!(event.upstream_status, Some(200));
            assert_eq!(event.attempt_number, 1);
            assert_eq!(
                event.upstream_response_id.as_deref(),
                Some("resp-incomplete")
            );
            assert!(event.first_output_ms.is_some());
            assert!(event.error_code.is_none());
            assert_eq!(
                (
                    event.usage.input,
                    event.usage.output,
                    event.usage.total,
                    event.usage.cached,
                    event.usage.reasoning
                ),
                (Some(7), Some(3), Some(10), Some(2), Some(1))
            );
            assert_eq!(event.usage.raw.as_ref(), response.get("usage"));
        }
    }
}
