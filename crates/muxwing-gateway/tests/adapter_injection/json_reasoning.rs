use super::*;
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

async fn receive(origin: &TcpListener) -> (Session, Value) {
    let (socket, _) = origin.accept().await.unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    let mut body = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        body.extend_from_slice(&chunk);
    }
    (session, serde_json::from_slice(&body).unwrap())
}

async fn reply(session: &mut Session, status: u16, body: String, stream: bool) {
    let mut header = pingora::http::ResponseHeader::build(status, None).unwrap();
    header
        .insert_header(
            "content-type",
            if stream {
                "text/event-stream"
            } else {
                "application/json"
            },
        )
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
}

#[tokio::test]
async fn json_fallback_skips_incompatible_effort_without_changing_request_or_complete_response() {
    for stream in [false, true] {
        for format in [
            None,
            Some(json!({"type":"json_object"})),
            Some(
                json!({"type":"json_schema","json_schema":{"name":"film","schema":{"type":"object"}}}),
            ),
        ] {
            exercise(stream, format).await;
        }
    }
}

async fn exercise(stream: bool, format: Option<Value>) {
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
            let original = snapshot.config.deployments.values().next().unwrap().clone();
            for (id, priority, configured) in [("qwen", 1, true), ("last", 2, false)] {
                let mut deployment = original.clone();
                deployment.model = id.into();
                deployment.priority = priority;
                if configured {
                    deployment.structured_output =
                        serde_json::from_value(json!({"reasoning_effort":"none"})).unwrap();
                }
                let id = DeploymentId(id.into());
                snapshot.config.deployments.insert(id.clone(), deployment);
                snapshot
                    .config
                    .models
                    .get_mut("agent-default")
                    .unwrap()
                    .deployments
                    .push(id);
            }
            let retry = &mut snapshot
                .config
                .models
                .get_mut("agent-default")
                .unwrap()
                .retry;
            retry.max_attempts = if format.is_some() { 2 } else { 3 };
            retry.backoff_ms = 0;
            retry.total_timeout_ms = 2000;
        },
    );
    let mut input = json!({"model":"agent-default","messages":[{"role":"user","content":"keep input"}],
        "reasoning_effort":"low","max_completion_tokens":4096,"stream":stream});
    if let Some(format) = &format {
        input["response_format"] = format.clone();
    }
    let content = json!({"answer":"这部电影被称为\"情感表亲\"，后半句也必须保留。"}).to_string();
    let response = if stream {
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            json!({"id":"complete","object":"chat.completion.chunk","model":"last","choices":[{"index":0,"delta":{"content":content}}]}),
            json!({"id":"complete","object":"chat.completion.chunk","model":"last","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]})
        )
    } else {
        json!({"id":"complete","object":"chat.completion","model":"last","choices":[{"index":0,
            "message":{"role":"assistant","content":content},"finish_reason":"stop"}]})
        .to_string()
    };
    let upstream = async {
        for model in ["fixture-model", "qwen", "last"] {
            if model == "qwen" && format.is_some() {
                continue;
            }
            let (mut session, actual) = receive(&origin).await;
            let mut expected = input.clone();
            expected["model"] = json!(model);
            assert_eq!(actual, expected);
            if model != "last" {
                reply(
                    &mut session,
                    429,
                    json!({"error":{"message":"limited"}}).to_string(),
                    false,
                )
                .await;
            } else {
                reply(&mut session, 200, response.clone(), stream).await;
            }
        }
    };
    let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            upstream,
            request_body(gateway, "/v1/chat/completions", input.clone())
        )
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
    if stream {
        assert_eq!(body, response);
    } else {
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["choices"][0]["message"]["content"],
            content
        );
    }
}

/// The Grok wire schema must not replace the caller's schema on a later attempt.
#[tokio::test]
async fn grok_object_hints_are_local_to_one_openrouter_chat_attempt() {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let (gateway, _) = gateway_with_adapters(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            for provider in snapshot.config.providers.values_mut() {
                provider.kind = ProviderKind::OpenRouter;
            }
            let primary = snapshot.config.deployments.values_mut().next().unwrap();
            primary.model = "x-ai/grok-4.3".into();
            let mut backup = primary.clone();
            backup.model = "another/model".into();
            backup.priority = 1;
            let id = DeploymentId("backup".into());
            snapshot.config.deployments.insert(id.clone(), backup);
            let group = snapshot.config.models.get_mut("agent-default").unwrap();
            group.deployments.push(id);
            group.retry.max_attempts = 2;
            group.retry.backoff_ms = 0;
        },
    );
    let format = json!({"type":"json_schema","json_schema":{
        "name":"plan","strict":false,"schema":{"anyOf":[
            {"type":"object","additionalProperties":false,"properties":{
                "purpose":{"type":"string","enum":["search"]},
                "queries":{"type":"array","items":{"type":"string"},"minItems":1}
            },"required":["purpose","queries"]},
            {"type":"object","additionalProperties":false,"properties":{
                "purpose":{"type":"string","enum":["direct"]},
                "answer":{"type":"string"}
            },"required":["purpose","answer"]}
        ]}
    }});
    let input = json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}],
        "response_format":format,"reasoning_effort":"none"});
    let upstream = async {
        let (mut first, sent) = receive(&origin).await;
        assert_eq!(sent["model"], "x-ai/grok-4.3");
        let mut expected = format.clone();
        expected["json_schema"]["schema"]["type"] = json!("object");
        expected["json_schema"]["schema"]["properties"] = json!({
            "purpose":{"type":"string"},"queries":{"type":"array"},"answer":{"type":"string"}
        });
        assert_eq!(sent["response_format"], expected);
        assert_eq!(sent["provider"]["allow_fallbacks"], false);
        reply(
            &mut first,
            429,
            json!({"error":{"message":"limited"}}).to_string(),
            false,
        )
        .await;
        let (mut second, sent) = receive(&origin).await;
        assert_eq!(sent["model"], "another/model");
        assert_eq!(sent["response_format"], format);
        assert_eq!(sent["reasoning_effort"], "none");
        let content = json!({"purpose":"direct","answer":"hello"}).to_string();
        reply(
            &mut second,
            200,
            json!({"id":"done","choices":[{"index":0,
            "message":{"role":"assistant","content":content},"finish_reason":"stop"}]})
            .to_string(),
            false,
        )
        .await;
    };
    let (_, (status, _, body)) = timeout(Duration::from_secs(5), async {
        tokio::join!(
            upstream,
            request_body(gateway, "/v1/chat/completions", input)
        )
    })
    .await
    .unwrap();
    assert_eq!(status, 200, "{body}");
}
