use super::*;
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

#[tokio::test]
async fn upstream_header_timeout_returns_504_before_any_client_output() {
    for stream in [false, true] {
        let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut providers =
            ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
        register_builtin(&mut providers).unwrap();
        let (gateway, _) = gateway_with_adapters(
            &format!("http://{}/v1", origin.local_addr().unwrap()),
            Arc::new(providers),
            |snapshot| {
                for provider in snapshot.config.providers.values_mut() {
                    provider.kind = ProviderKind::OpenAi;
                }
                let retry = &mut snapshot
                    .config
                    .models
                    .get_mut("agent-default")
                    .unwrap()
                    .retry;
                retry.max_attempts = 1;
                retry.read_idle_timeout_ms = 30;
                retry.total_timeout_ms = 1000;
            },
        );
        let upstream = async {
            let (socket, _) = origin.accept().await.unwrap();
            let mut session = Session::new_h1(Box::new(Stream::from(socket)));
            assert!(session.as_downstream_mut().read_request().await.unwrap());
            while session.read_request_body().await.unwrap().is_some() {}
            tokio::time::sleep(Duration::from_millis(150)).await;
        };
        let (_, (status, _, body)) = timeout(Duration::from_secs(3), async {
            tokio::join!(upstream, request(gateway, stream))
        })
        .await
        .unwrap();
        assert_eq!(status, 504);
        assert!(body.contains("upstream_read_timeout"));
    }
}

#[tokio::test]
async fn model_defaults_reach_the_actual_http_upstream_after_authorized_planning() {
    for path in ["/v1/responses", "/v1/chat/completions"] {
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
                for deployment in snapshot.config.deployments.values_mut() {
                    deployment.defaults = serde_json::from_value(json!({
                        "chat":{"reasoning_effort":"none","max_tokens":1024}
                    }))
                    .unwrap();
                }
                snapshot
                    .config
                    .models
                    .get_mut("agent-default")
                    .unwrap()
                    .defaults = serde_json::from_value(json!({
                    "responses":{"max_output_tokens":1024},
                    "chat":{"max_completion_tokens":80}
                }))
                .unwrap();
            },
        );
        let upstream = async {
            let (socket, _) = origin.accept().await.unwrap();
            let mut session = Session::new_h1(Box::new(Stream::from(socket)));
            assert!(session.as_downstream_mut().read_request().await.unwrap());
            assert_eq!(session.req_header().uri.path(), path);
            let mut bytes = Vec::new();
            while let Some(chunk) = session.read_request_body().await.unwrap() {
                bytes.extend_from_slice(&chunk);
            }
            let request: Value = serde_json::from_slice(&bytes).unwrap();
            if path == "/v1/responses" {
                assert_eq!(request["max_output_tokens"], 1024);
                assert_eq!(request["input"], "hello");
                assert!(request.get("reasoning_effort").is_none());
            } else {
                assert_eq!(request["reasoning_effort"], "none");
                assert_eq!(request["max_tokens"], 96);
                assert!(
                    !request
                        .as_object()
                        .unwrap()
                        .contains_key("max_completion_tokens")
                );
                assert_eq!(request["messages"][0]["content"], "hello");
            }
            assert_eq!(request["model"], "fixture-model");
            let response = if path == "/v1/responses" {
                json!({"object":"response","id":"resp_defaults",
                "status":"completed","model":"fixture-model","output":[],
                "usage":{"input_tokens":7,"output_tokens":3,"total_tokens":10}})
            } else {
                json!({"object":"chat.completion","id":"chat_defaults",
                "model":"fixture-model","choices":[{"index":0,
                    "message":{"role":"assistant","content":"hello"},"finish_reason":"stop"}],
                "usage":{"prompt_tokens":7,"completion_tokens":3,"total_tokens":10}})
            };
            let body = Bytes::from(response.to_string());
            let mut head = pingora::http::ResponseHeader::build(200, None).unwrap();
            head.insert_header("content-type", "application/json")
                .unwrap();
            head.insert_header("content-length", body.len().to_string())
                .unwrap();
            session
                .write_response_header(Box::new(head), false)
                .await
                .unwrap();
            session.write_response_body(Some(body), true).await.unwrap();
        };
        let input = if path == "/v1/responses" {
            json!({"model":"agent-default","input":"hello"})
        } else {
            json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],"max_tokens":96})
        };
        let (_, (status, _, _)) = tokio::join!(upstream, request_body(gateway, path, input));
        assert_eq!(status, 200);
        let events = usage.events.lock().unwrap();
        assert_eq!(
            events.last().unwrap().status,
            muxwing_core::usage::AttemptStatus::Succeeded
        );
        assert_eq!(events.last().unwrap().usage.total, Some(10));
    }
}
