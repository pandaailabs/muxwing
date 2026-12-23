#![cfg(feature = "google")]
use bytes::Bytes;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    protocol::sse::StreamDecoder,
    providers::{AdapterContext, AdapterError, OpenAiRequest, ProviderAdapter},
};
use muxwing_providers::{google::GoogleChatAdapter, sse::SseDecoder};
use serde_json::{Value, json};

fn request(mut value: Value) -> OpenAiRequest {
    value["model"] = json!("google-alias");
    serde_json::from_value(value).unwrap()
}
fn prepare(value: Value) -> Result<Value, AdapterError> {
    prepare_model(value, "gemini-2.5-flash")
}
fn prepare_model(value: Value, model: &str) -> Result<Value, AdapterError> {
    let request = request(value);
    let credential = Secret::parse("test-token", &SecretRef::Env("test".into())).unwrap();
    let prepared = GoogleChatAdapter.prepare(
        AdapterContext {
            base_url: &url::Url::parse("https://aiplatform.googleapis.com/v1").unwrap(),
            credential: &credential,
            upstream_model: model,
            account_options: json!({"project":"test-project"}).as_object().unwrap(),
        },
        &request,
    )?;
    assert!(prepared.headers["authorization"].is_sensitive());
    assert_eq!(
        prepared.path,
        format!(
            "/v1/projects/test-project/locations/global/publishers/google/models/{model}:{}",
            if request.stream == Some(true) {
                "streamGenerateContent?alt=sse"
            } else {
                "generateContent"
            }
        )
    );
    Ok(serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap())
}

#[test]
fn reasoning_effort_uses_selected_model_and_preserves_model_default_when_absent() {
    for (model, effort, expected) in [
        (
            "gemini-3.5-flash-lite",
            "minimal",
            json!({"thinkingLevel":4}),
        ),
        ("gemini-3.8-flash", "low", json!({"thinkingLevel":1})),
        ("gemini-3.8-flash", "minimal", json!({"thinkingLevel":1})),
        (
            "gemini-3.1-pro-preview",
            "minimal",
            json!({"thinkingLevel":1}),
        ),
        (
            "gemini-3.1-pro-preview",
            "medium",
            json!({"thinkingLevel":2}),
        ),
        ("gemini-2.5-flash", "none", json!({"thinkingBudget":0})),
        (
            "gemini-2.5-flash",
            "minimal",
            json!({"thinkingBudget":1024}),
        ),
        ("gemini-2.5-pro", "high", json!({"thinkingBudget":24576})),
    ] {
        let output = prepare_model(
            json!({"messages":[{"role":"user","content":"Hello"}],"reasoning_effort":effort}),
            model,
        )
        .unwrap();
        assert_eq!(
            output["generationConfig"]["thinkingConfig"], expected,
            "{model} {effort}"
        );
    }
    let output = prepare_model(
        json!({"messages":[{"role":"user","content":"Hello"}]}),
        "gemini-3.8-flash",
    )
    .unwrap();
    assert!(output["generationConfig"].get("thinkingConfig").is_none());
    for (model, effort) in [
        ("gemini-2.5-pro", "none"),
        ("gemini-3.8-flash", "none"),
        ("gemini-3.5-flash-lite", "xhigh"),
        ("gemini-2.0-flash", "low"),
    ] {
        assert!(matches!(
            prepare_model(
                json!({"messages":[{"role":"user","content":"Hello"}],"reasoning_effort":effort}),
                model
            ),
            Err(AdapterError::UnsupportedParameter(_))
        ));
    }
}
fn native(parts: Value, finish: Option<&str>) -> Value {
    let mut candidate = json!({"index":0,"content":{"role":"model","parts":parts}});
    if let Some(finish) = finish {
        candidate["finishReason"] = json!(finish);
    }
    json!({"responseId":"google-response-1","modelVersion":"gemini-2.5-flash","createTime":"2026-09-28T00:00:00Z","candidates":[candidate]})
}
fn event(value: &Value) -> Vec<u8> {
    format!("data: {value}\n\n").into_bytes()
}

#[test]
fn google_role_only_frame_does_not_commit_before_text_or_finish() {
    let input = request(json!({"stream":true,"messages":[{"role":"user","content":"Hello"}]}));
    let mut decoder = GoogleChatAdapter.response_decoder(&input, 8192);
    let initial = decoder
        .stream(Bytes::from(event(&native(json!([]), None))))
        .unwrap();
    assert!(!initial.has_output);
    let text = decoder
        .stream(Bytes::from(event(&native(json!([{"text":"Hello"}]), None))))
        .unwrap();
    assert!(text.has_output);
    let finish = decoder
        .stream(Bytes::from(event(&native(json!([]), Some("STOP")))))
        .unwrap();
    assert!(finish.has_output);
    assert!(!decoder.finish_stream().unwrap().is_empty());
}
fn decoded_events(bytes: &[u8]) -> Vec<Value> {
    SseDecoder::new(65536)
        .feed(bytes)
        .unwrap()
        .into_iter()
        .filter(|event| event.data != "[DONE]")
        .map(|event| serde_json::from_str(&event.data).unwrap())
        .collect()
}

#[test]
fn typed_messages_tools_and_schema_map_to_official_google_types() {
    let output = prepare(json!({"stream":true,"messages":[
        {"role":"developer","content":"Be concise"},
        {"role":"user","content":[{"type":"text","text":"Add"},{"type":"image_url","image_url":{"url":"data:image/png;base64,AQID","detail":"auto"}}]},
        {"role":"assistant","tool_calls":[{"id":"a","type":"function","function":{"name":"add","arguments":"{\"a\":19,\"b\":23}"}}]},
        {"role":"tool","tool_call_id":"a","content":"42"}],
        "tools":[{"type":"function","function":{"name":"add","parameters":{"type":"object","properties":{"a":{"type":"number"}}}}}],
        "tool_choice":"none","max_completion_tokens":256,"temperature":0.2,"n":1,
        "stream_options":{"include_usage":true},"stop":["END"],
        "response_format":{"type":"json_schema","json_schema":{"name":"result","strict":true,"schema":{"type":"object","properties":{"answer":{"type":"integer"}},"required":["answer"]}}}
    })).unwrap();
    assert_eq!(
        output["systemInstruction"]["parts"][0]["text"],
        "Be concise"
    );
    assert_eq!(
        output["contents"][0]["parts"][1]["inlineData"]["data"],
        "AQID"
    );
    assert_eq!(
        output["contents"][1]["parts"][0]["functionCall"]["args"]["a"],
        19
    );
    assert_eq!(
        output["contents"][2]["parts"][0]["functionResponse"]["response"]["output"],
        42
    );
    let config: google_cloud_aiplatform_v1::model::FunctionCallingConfig =
        serde_json::from_value(output["toolConfig"]["functionCallingConfig"].clone()).unwrap();
    assert_eq!(
        config.mode,
        google_cloud_aiplatform_v1::model::function_calling_config::Mode::None
    );
    assert_eq!(output["generationConfig"]["maxOutputTokens"], 256);
    assert_eq!(
        output["generationConfig"]["responseJsonSchema"]["required"],
        json!(["answer"])
    );
}

#[test]
fn signed_tool_and_thought_parts_round_trip_without_changing_boundaries() {
    let request = request(json!({"messages":[{"role":"user","content":"Add"}]}));
    let parts = json!([
        {"text":"thinking","thought":true,"thoughtSignature":"c2lnMQ=="},
        {"text":"Calling a tool","thoughtSignature":"c2lnMg=="},
        {"functionCall":{"name":"add","args":{"a":19,"b":23}},"thoughtSignature":"c2lnMw=="}
    ]);
    let mut decoder = GoogleChatAdapter.response_decoder(&request, 65536);
    let response: Value = serde_json::from_slice(
        &decoder
            .decode_buffered(Bytes::from(
                serde_json::to_vec(&native(parts.clone(), Some("STOP"))).unwrap(),
            ))
            .unwrap()
            .into_json()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(response["choices"][0]["finish_reason"], "tool_calls");
    let message = response["choices"][0]["message"].clone();
    let id = message["tool_calls"][0]["id"].clone();
    let continuation = json!({"messages":[{"role":"user","content":"Add"},message,{"role":"tool","tool_call_id":id,"content":"42"}]});
    let converted = prepare(continuation.clone()).unwrap();
    assert_eq!(converted["contents"][1]["parts"], parts);
    // The official Java accumulator copies tool-call extension properties into
    // the nested function object as well. These remain opaque extension data.
    let mut java_continuation = continuation.clone();
    java_continuation["messages"][1]["tool_calls"][0]["function"]["extra_content"] =
        java_continuation["messages"][1]["tool_calls"][0]["extra_content"].clone();
    assert_eq!(
        prepare(java_continuation).unwrap()["contents"][1]["parts"],
        parts
    );
    let mut altered = continuation;
    altered["messages"][1]["content"] = json!("modified text");
    assert!(
        prepare(altered).is_err(),
        "stale signed content must not override caller edits"
    );
}

#[test]
fn native_sse_handles_every_split_and_emits_late_usage_once_at_eof() {
    let request = request(
        json!({"messages":[{"role":"user","content":"Hello"}],"stream":true,"stream_options":{"include_usage":true}}),
    );
    let source = [event(&native(json!([{"text":"你好"}]), None)), event(&native(json!([{"text":"世界"}]), Some("STOP"))), event(&json!({"usageMetadata":{"promptTokenCount":3,"candidatesTokenCount":2,"thoughtsTokenCount":4,"totalTokenCount":9,"cachedContentTokenCount":1}}))].concat();
    for split in 0..=source.len() {
        let mut decoder = GoogleChatAdapter.response_decoder(&request, 65536);
        let first = decoder
            .stream(Bytes::copy_from_slice(&source[..split]))
            .unwrap();
        let last = decoder
            .stream(Bytes::copy_from_slice(&source[split..]))
            .unwrap();
        assert!(!first.terminal && !last.terminal);
        let footer = decoder.finish_stream().unwrap();
        let wire = [first.bytes.as_ref(), last.bytes.as_ref(), footer.as_ref()].concat();
        assert_eq!(
            String::from_utf8_lossy(&wire)
                .matches("data: [DONE]")
                .count(),
            1
        );
        let events = decoded_events(&wire);
        assert_eq!(events.len(), 3);
        assert_eq!(events[0]["choices"][0]["delta"]["content"], "你好");
        assert_eq!(events[1]["choices"][0]["finish_reason"], "stop");
        assert!(events[0].get("usage").unwrap().is_null());
        assert_eq!(events[2]["usage"]["completion_tokens"], 6);
        assert_eq!(
            events[2]["usage"]["completion_tokens_details"]["reasoning_tokens"],
            4
        );
        assert_eq!(decoder.metadata().usage.total, Some(9));
        assert_eq!(
            decoder.metadata().usage.raw.as_ref().unwrap()["candidatesTokenCount"],
            2
        );
        assert!(decoder.finish_stream().is_err());
    }
}

#[test]
fn truncation_bad_types_and_unsupported_semantics_fail_explicitly() {
    for unsupported in [
        json!({"role":"invalid","content":"x"}),
        json!({"role":"user","content":[{"type":"unknown"}]}),
    ] {
        assert!(prepare(json!({"messages":[unsupported]})).is_err());
    }
    assert!(prepare(json!({"messages":[{"role":"user","content":"x"}],"tool_choice":{"type":"function","function":{"name":"missing"}}})).is_err());
    assert!(prepare(json!({"messages":[{"role":"user","content":"x"}],"logprobs":true})).is_err());
    assert!(prepare(json!({"messages":[{"role":"user","content":"x"}],"max_tokens":10,"max_completion_tokens":20})).is_err());
    let request = request(json!({"messages":[{"role":"user","content":"Hello"}],"stream":true}));
    let mut decoder = GoogleChatAdapter.response_decoder(&request, 65536);
    decoder
        .stream(Bytes::from(event(&native(
            json!([{"text":"incomplete"}]),
            None,
        ))))
        .unwrap();
    assert!(decoder.finish_stream().is_err());
    let mut decoder = GoogleChatAdapter.response_decoder(&request, 65536);
    decoder
        .stream(Bytes::from(event(&native(
            json!([{"text":"done"}]),
            Some("STOP"),
        ))))
        .unwrap();
    assert!(
        decoder
            .stream(Bytes::from(event(&native(json!([{"text":"late"}]), None))))
            .is_err()
    );
}

#[test]
fn missing_primary_usage_is_not_invented_and_legacy_functions_remain_compatible() {
    let request = request(
        json!({"messages":[{"role":"user","content":"Hello"}],"functions":[{"name":"run"}]}),
    );
    let mut decoder = GoogleChatAdapter.response_decoder(&request, 65536);
    let mut response = native(
        json!([{"functionCall":{"name":"run","args":{}}}]),
        Some("STOP"),
    );
    response["usageMetadata"] = json!({"totalTokenCount":8});
    let response: Value = serde_json::from_slice(
        &decoder
            .decode_buffered(Bytes::from(serde_json::to_vec(&response).unwrap()))
            .unwrap()
            .into_json()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(response["choices"][0]["finish_reason"], "function_call");
    assert_eq!(
        response["choices"][0]["message"]["function_call"]["arguments"],
        "{}"
    );
    assert!(response.get("usage").is_none());
    assert_eq!(decoder.metadata().usage.input, None);
    assert_eq!(decoder.metadata().usage.output, None);
    assert_eq!(decoder.metadata().usage.total, Some(8));
}

#[test]
fn inline_document_preserves_bytes_and_rejects_provider_file_ids() {
    let output = prepare(json!({"messages":[{"role":"user","content":[
        {"type":"text","text":"Summarize this PDF"},
        {"type":"file","file":{"filename":"sample.pdf","file_data":"data:application/pdf;base64,JVBERi0xLjQ="}}
    ]}]})).unwrap();
    assert_eq!(
        output["contents"][0]["parts"][1]["inlineData"],
        json!({"mimeType":"application/pdf","data":"JVBERi0xLjQ="})
    );
    for file in [
        json!({"file_id":"file-account-bound"}),
        json!({"file_data":"data:application/pdf;base64,"}),
        json!({"file_data":"data:application/pdf;base64,?"}),
        json!({"file_data":"data:application/x-executable;base64,AQID"}),
    ] {
        assert!(
            prepare(json!({"messages":[{"role":"user","content":[{"type":"file","file":file}]}]}))
                .is_err()
        );
    }
}
