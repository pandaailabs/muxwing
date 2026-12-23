use super::*;
use muxwing_core::{domain::Capability, usage::AttemptStatus};
use muxwing_providers::registry::{ProviderRegistry, register_builtin};

/// Consume the complete submitted request before losing its response. A second
/// socket therefore proves replay of an ambiguous submission, not a connect retry.
async fn submitted(origin: &TcpListener) -> (Session, Value) {
    let (socket, _) = timeout(Duration::from_secs(2), origin.accept())
        .await
        .unwrap()
        .unwrap();
    let mut session = Session::new_h1(Box::new(Stream::from(socket)));
    assert!(session.as_downstream_mut().read_request().await.unwrap());
    assert_eq!(session.req_header().method, http::Method::POST);
    let mut body = Vec::new();
    while let Some(chunk) = session.read_request_body().await.unwrap() {
        body.extend_from_slice(&chunk);
    }
    assert!(!body.is_empty());
    (session, serde_json::from_slice(&body).unwrap())
}

async fn answer(session: &mut Session, provider: ProviderKind, endpoint: Operation) {
    let body = if provider == ProviderKind::Google {
        json!({"responseId":"google-response-2","modelVersion":"mock-model","candidates":[{"index":0,"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1,"candidatesTokenCount":1,"totalTokenCount":2}})
    } else if endpoint == Operation::Responses {
        json!({"id":"response-2","status":"completed","output":[]})
    } else {
        json!({"id":"chat-2","choices":[{"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]})
    }
    .to_string();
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
    session
        .write_response_body(Some(body.into()), true)
        .await
        .unwrap();
}

async fn exercise(
    provider: ProviderKind,
    endpoint: Operation,
    extra: Value,
    replay: bool,
    rejected: bool,
    expected_posts: usize,
) {
    let origin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut providers =
        ProviderRegistry::new(Arc::new(muxwing_config::credentials::LocalCredentials));
    register_builtin(&mut providers).unwrap();
    let (gateway, usage) = gateway_with_adapters(
        &format!("http://{}/v1", origin.local_addr().unwrap()),
        Arc::new(providers),
        |snapshot| {
            for config in snapshot.config.providers.values_mut() {
                config.kind = provider;
            }
            if provider == ProviderKind::Google {
                for account in snapshot.config.accounts.values_mut() {
                    account.options = json!({"project":"test-project"})
                        .as_object()
                        .unwrap()
                        .clone();
                }
            }
            let mut alternative = snapshot.config.deployments.values().next().unwrap().clone();
            alternative
                .capabilities
                .extend([Capability::Tools, Capability::Responses]);
            for deployment in snapshot.config.deployments.values_mut() {
                deployment
                    .capabilities
                    .extend([Capability::Tools, Capability::Responses]);
            }
            let alternative_id = DeploymentId("alternative".into());
            snapshot
                .config
                .deployments
                .insert(alternative_id.clone(), alternative);
            let group = snapshot.config.models.get_mut("agent-default").unwrap();
            group.deployments.push(alternative_id);
            group.retry.max_attempts = 2;
            group.retry.backoff_ms = 0;
            group.retry.replay_ambiguous_text = replay;
            group.retry.total_timeout_ms = 1500;
        },
    );
    let mut body = if endpoint == Operation::Responses {
        json!({"model":"agent-default","input":"hello"})
    } else {
        json!({"model":"agent-default","messages":[{"role":"user","content":"hello"}]})
    };
    body.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    let expected_input = body["input"].clone();
    let upstream = async {
        let (mut first, submitted_body) = submitted(&origin).await;
        assert!(submitted_body.get("future_server_workflow").is_none());
        if endpoint == Operation::Responses
            && matches!(provider, ProviderKind::OpenAi | ProviderKind::OpenRouter)
        {
            assert_eq!(submitted_body["input"], expected_input);
        }
        if rejected {
            let mut header = pingora::http::ResponseHeader::build(429, None).unwrap();
            header.insert_header("content-length", "0").unwrap();
            first
                .write_response_header(Box::new(header), true)
                .await
                .unwrap();
        }
        first.shutdown().await;
        drop(first);
        let second = timeout(Duration::from_millis(250), origin.accept()).await;
        if let Ok(Ok((socket, _))) = second {
            let mut session = Session::new_h1(Box::new(Stream::from(socket)));
            assert!(session.as_downstream_mut().read_request().await.unwrap());
            while session.read_request_body().await.unwrap().is_some() {}
            answer(&mut session, provider, endpoint).await;
            2
        } else {
            1
        }
    };
    let path = format!("/v1/{}", endpoint.suffix());
    let (posts, (status, _, _)) = tokio::join!(upstream, request_body(gateway, &path, body));
    assert_eq!(
        posts, expected_posts,
        "provider={provider:?} endpoint={endpoint:?}"
    );
    assert_eq!(status, if expected_posts == 2 { 200 } else { 502 });
    let records = usage.events.lock().unwrap();
    let final_records: Vec<_> = records
        .iter()
        .filter(|row| row.status.is_terminal())
        .collect();
    assert_eq!(final_records.len(), posts);
    assert!(
        final_records
            .iter()
            .all(|row| row.first_output_ms.is_none() || row.status == AttemptStatus::Succeeded)
    );
    assert_eq!(final_records[0].status, AttemptStatus::Failed);
    if posts == 2 {
        assert_eq!(final_records[1].attempt_number, 2);
        assert_eq!(final_records[1].status, AttemptStatus::Succeeded);
    }
}

#[tokio::test]
async fn hosted_and_unknown_responses_tools_never_replay_an_ambiguous_submission() {
    for provider in [ProviderKind::OpenAi, ProviderKind::OpenRouter] {
        for kind in [
            "mcp",
            "web_search",
            "code_interpreter",
            "computer_use_preview",
            "image_generation",
            "future_hosted_tool",
        ] {
            exercise(
                provider,
                Operation::Responses,
                json!({"tools":[{"type":kind}]}),
                true,
                false,
                1,
            )
            .await;
        }
    }
}

#[tokio::test]
async fn additional_tools_in_input_never_replay_an_ambiguous_submission() {
    for provider in [ProviderKind::OpenAi, ProviderKind::OpenRouter] {
        exercise(
            provider,
            Operation::Responses,
            json!({"input":[
                {"type":"additional_tools","role":"developer","tools":[{
                    "type":"mcp","server_label":"mock-server",
                    "server_url":"https://unused.invalid/mcp","require_approval":"never"
                }]},
                {"role":"user","content":"hello"}
            ]}),
            true,
            false,
            1,
        )
        .await;
    }
}

#[tokio::test]
async fn unknown_or_extended_responses_inputs_never_replay_ambiguous_submissions() {
    for item in [
        json!({"type":"mcp_approval_response","approval_request_id":"approval-1","approve":true}),
        json!({"type":"future_hosted_item","id":"item-1"}),
        json!({"type":"item_reference","id":"stored-item-1"}),
        json!({"role":"user","content":"hello","future_server_workflow":true}),
        json!({"type":"function_call","call_id":"call-1","name":"client","arguments":"{}","server_url":"https://unused.invalid"}),
        json!({"type":"function_call_output","call_id":"call-1","output":"ok","future_server_workflow":true}),
        json!({"type":"reasoning","id":"reason-1","summary":[],"future_server_workflow":true}),
        json!({"role":"user","content":[{"type":"input_text","text":"hello","future_server_workflow":true}]}),
        json!({"role":"user","content":[{"type":"input_image","image_url":"https://unused.invalid/image","future_server_workflow":true}]}),
        json!({"role":"user","content":[{"type":"future_hosted_content"}]}),
        json!({"type":"function_call_output","call_id":"call-1","output":[{"type":"input_text","text":"ok","future_server_workflow":true}]}),
    ] {
        exercise(
            ProviderKind::OpenAi,
            Operation::Responses,
            json!({"input":[item]}),
            true,
            false,
            1,
        )
        .await;
    }
}

#[tokio::test]
async fn known_message_and_client_function_inputs_keep_explicit_replay() {
    for provider in [ProviderKind::OpenAi, ProviderKind::OpenRouter] {
        exercise(
            provider,
            Operation::Responses,
            json!({"input":[
                {"role":"developer","content":"mcp and server_url are ordinary text"},
                {"role":"user","content":[
                    {"type":"input_text","text":"hello"},
                    {"type":"input_image","image_url":"https://unused.invalid/image"}
                ]},
                {"type":"reasoning","id":"reason-1","summary":[{"type":"summary_text","text":"client tool"}]},
                {"type":"function_call","call_id":"call-1","name":"client","arguments":"{\"mcp\":\"server_url\"}"},
                {"type":"function_call_output","call_id":"call-1","output":[{"type":"input_text","text":"additional_tools"}]},
                {"type":"function_call","call_id":"call-2","name":"client","arguments":"{}"},
                {"type":"function_call_output","call_id":"call-2","output":"{\"type\":\"mcp\"}"}
            ]}),
            true,
            false,
            2,
        )
        .await;
    }
}

#[tokio::test]
async fn safely_rejected_additional_tools_input_can_still_fall_back() {
    exercise(
        ProviderKind::OpenAi,
        Operation::Responses,
        json!({"input":[{"type":"additional_tools","role":"developer","tools":[{"type":"mcp","server_label":"mock-server","server_url":"https://unused.invalid/mcp"}]}]}),
        true,
        true,
        2,
    )
    .await;
}

#[tokio::test]
async fn plain_text_ambiguous_replay_remains_an_explicit_opt_in() {
    for provider in [ProviderKind::OpenAi, ProviderKind::OpenRouter] {
        for endpoint in [Operation::Chat, Operation::Responses] {
            for replay in [false, true] {
                exercise(
                    provider,
                    endpoint,
                    json!({}),
                    replay,
                    false,
                    if replay { 2 } else { 1 },
                )
                .await;
            }
        }
    }
}

#[tokio::test]
async fn client_function_definitions_do_not_execute_on_the_upstream_server() {
    for provider in [ProviderKind::OpenAi, ProviderKind::OpenRouter] {
        exercise(provider, Operation::Responses, json!({"tools":[{"type":"function","name":"client_call","parameters":{"type":"object"}}]}), true, false, 2).await;
        exercise(provider, Operation::Chat, json!({"tools":[{"type":"function","function":{"name":"client_call","parameters":{"type":"object"}}}]}), true, false, 2).await;
        exercise(
            provider,
            Operation::Chat,
            json!({"functions":[{"name":"legacy_client_call"}]}),
            true,
            false,
            2,
        )
        .await;
    }
}

#[tokio::test]
async fn client_custom_tools_and_schema_payloads_are_not_hosted_workflows() {
    for format in [
        json!({"type":"text"}),
        json!({"type":"grammar","syntax":"lark","definition":"start: WORD"}),
    ] {
        exercise(ProviderKind::OpenAi, Operation::Responses, json!({"tools":[{"type":"custom","name":"client_tool","format":format}],"tool_choice":{"type":"custom","name":"client_tool"}}), true, false, 2).await;
    }
    exercise(ProviderKind::OpenAi, Operation::Responses, json!({"tools":[{"type":"function","name":"client","parameters":{"type":"object","properties":{"mcp":{"type":"string"},"server_url":{"type":"string"}}}}]}), true, false, 2).await;
}

#[tokio::test]
async fn malformed_or_extended_function_definitions_cannot_claim_client_only_execution() {
    for tools in [
        json!({"type":"function"}),
        json!([{"type":"function","name":"client","server_url":"https://unused.invalid"}]),
        json!([{"type":"function","name":false}]),
        json!([{"type":"custom","name":"client","format":{"type":"grammar","syntax":"unknown","definition":"text"}}]),
    ] {
        exercise(
            ProviderKind::OpenAi,
            Operation::Responses,
            json!({"tools":tools}),
            true,
            false,
            1,
        )
        .await;
    }
}

#[tokio::test]
async fn provider_plugins_keep_safety_and_ignored_unknown_fields_do_not_reach_upstream() {
    for endpoint in [Operation::Chat, Operation::Responses] {
        exercise(
            ProviderKind::OpenRouter,
            endpoint,
            json!({"plugins":[{"id":"web"}]}),
            true,
            false,
            1,
        )
        .await;
        exercise(
            ProviderKind::OpenAi,
            endpoint,
            json!({"future_server_workflow":true}),
            true,
            false,
            2,
        )
        .await;
    }
}

#[tokio::test]
async fn safely_rejected_hosted_tool_requests_can_still_fall_back() {
    exercise(
        ProviderKind::OpenAi,
        Operation::Responses,
        json!({"tools":[{"type":"mcp"}]}),
        true,
        true,
        2,
    )
    .await;
}

#[tokio::test]
async fn native_application_keeps_its_conservative_submission_policy() {
    exercise(
        ProviderKind::DashscopeApplication,
        Operation::Chat,
        json!({}),
        true,
        false,
        1,
    )
    .await;
}

#[tokio::test]
async fn sdk_null_tool_options_preserve_the_explicit_plain_text_replay_switch() {
    for provider in [ProviderKind::OpenAi, ProviderKind::OpenRouter] {
        for endpoint in [Operation::Chat, Operation::Responses] {
            exercise(
                provider,
                endpoint,
                json!({"tools":null,"tool_choice":null}),
                true,
                false,
                2,
            )
            .await;
        }
        exercise(
            provider,
            Operation::Chat,
            json!({"functions":null,"function_call":null}),
            true,
            false,
            2,
        )
        .await;
    }
}

#[cfg(feature = "google")]
#[tokio::test]
async fn native_google_text_and_client_functions_keep_the_explicit_replay_policy() {
    for endpoint in [Operation::Chat, Operation::Responses] {
        exercise(ProviderKind::Google, endpoint, json!({}), true, false, 2).await;
    }
    exercise(
        ProviderKind::Google,
        Operation::Chat,
        json!({"tools":[{"type":"function","function":{"name":"client_call"}}]}),
        true,
        false,
        2,
    )
    .await;
    exercise(
        ProviderKind::Google,
        Operation::Responses,
        json!({"tools":[{"type":"function","name":"client_call"}]}),
        true,
        false,
        2,
    )
    .await;
}
