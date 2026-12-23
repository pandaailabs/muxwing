use bytes::Bytes;
use muxwing_core::{
    protocol::sse::StreamDecoder,
    providers::{AdapterError, OpenAiRequest, ProviderAdapter},
};
use muxwing_providers::{openrouter::OpenRouterChatAdapter, sse::SseDecoder};
use serde_json::{Value, json};

#[test]
fn routing_has_one_upstream_attempt_and_preserves_request_and_provider_constraints() {
    use muxwing_core::{
        credentials::{Secret, SecretRef},
        domain::ProviderKind,
        providers::{AdapterContext, AdapterResolver, Operation},
    };
    use muxwing_providers::registry::{ProviderRegistry, register_builtin};
    let mut registry = ProviderRegistry::new(std::sync::Arc::new(
        muxwing_config::credentials::LocalCredentials,
    ));
    register_builtin(&mut registry).unwrap();
    let key = Secret::parse("fixture-key", &SecretRef::Inline("fixture-key".into())).unwrap();
    for operation in [Operation::Chat, Operation::Responses] {
        let adapter = registry
            .resolve(ProviderKind::OpenRouter, operation)
            .unwrap();
        for provider in [
            None,
            Some(Value::Null),
            Some(
                json!({"only":["openai"],"max_price":{"prompt":0.2},"require_parameters":true,"allow_fallbacks":false}),
            ),
        ] {
            let mut value = json!({"model":"alias","stream":false,"messages":[{"role":"user","content":"hello"}],"input":"hello","muxwing":{"prefix_cache":true},"extension":{"preserve":true}});
            if let Some(provider) = &provider {
                value["provider"] = provider.clone();
            }
            let request: OpenAiRequest = serde_json::from_value(value).unwrap();
            let before = serde_json::to_value(&request).unwrap();
            adapter
                .validate_request("openai/fixture", &request)
                .unwrap();
            let prepared = adapter
                .prepare(
                    AdapterContext {
                        base_url: &"https://openrouter.ai/api/v1".parse().unwrap(),
                        credential: &key,
                        upstream_model: "openai/fixture",
                        account_options: &Default::default(),
                    },
                    &request,
                )
                .unwrap();
            let actual: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
            assert_eq!(serde_json::to_value(&request).unwrap(), before);
            assert_eq!(actual["model"], "openai/fixture");
            assert_eq!(actual["provider"]["allow_fallbacks"], false);
            assert!(actual.get("muxwing").is_none());
            for field in ["messages", "input", "stream", "extension"] {
                assert_eq!(actual[field], before[field]);
            }
            if provider.as_ref().is_some_and(Value::is_object) {
                assert_eq!(actual["provider"], provider.unwrap());
            }
        }
        for extra in [
            json!({"provider":{"allow_fallbacks":true}}),
            json!({"models":["openai/a","openai/b"]}),
            json!({"route":"fallback"}),
        ] {
            let mut value = json!({"model":"alias"});
            value
                .as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            let request = serde_json::from_value(value).unwrap();
            assert!(matches!(
                adapter.validate_request("model", &request),
                Err(AdapterError::UnsupportedParameter(_))
            ));
        }
        for provider in [
            json!("openai"),
            json!({"allow_fallbacks":"false"}),
            json!({"allow_fallbacks":null}),
        ] {
            let request =
                serde_json::from_value(json!({"model":"alias","provider":provider})).unwrap();
            assert!(matches!(
                adapter.validate_request("model", &request),
                Err(AdapterError::InvalidRequest)
            ));
        }
    }
}

#[test]
fn grok_schema_applies_to_the_openrouter_chat_family_only() {
    use muxwing_core::{
        credentials::{Secret, SecretRef},
        domain::ProviderKind,
        providers::{AdapterContext, AdapterResolver, Operation},
    };
    use muxwing_providers::registry::{ProviderRegistry, register_builtin};
    let mut registry = ProviderRegistry::new(std::sync::Arc::new(
        muxwing_config::credentials::LocalCredentials,
    ));
    register_builtin(&mut registry).unwrap();
    let key = Secret::parse("fixture-key", &SecretRef::Inline("fixture-key".into())).unwrap();
    let format = json!({"type":"json_schema","json_schema":{"name":"plan","schema":{
        "anyOf":[{"type":"object","additionalProperties":false,
            "properties":{"answer":{"type":"string","minLength":1}},"required":["answer"]}]
    }}});
    let request: OpenAiRequest = serde_json::from_value(json!({
        "model":"alias", "response_format":format
    }))
    .unwrap();
    let mut adapted = format.clone();
    adapted["json_schema"]["schema"]["type"] = json!("object");
    adapted["json_schema"]["schema"]["properties"] = json!({"answer":{"type":"string"}});

    for (operation, model, expected) in [
        (Operation::Chat, "x-ai/grok-4.3", &adapted),
        (Operation::Chat, "x-ai/grok-4.4", &adapted),
        (Operation::Chat, "x-ai/grok-next:fast", &adapted),
        (Operation::Chat, "other/grok-4.4", &format),
        (Operation::Chat, "x-ai/grokish-4.4", &format),
        (Operation::Chat, "x-ai/grok-", &format),
        (Operation::Responses, "x-ai/grok-4.4", &format),
    ] {
        let adapter = registry
            .resolve(ProviderKind::OpenRouter, operation)
            .unwrap();
        let prepared = adapter
            .prepare(
                AdapterContext {
                    base_url: &"https://openrouter.ai/api/v1".parse().unwrap(),
                    credential: &key,
                    upstream_model: model,
                    account_options: &Default::default(),
                },
                &request,
            )
            .unwrap();
        let body: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
        assert_eq!(&body["response_format"], expected, "{operation:?} {model}");
    }
}

fn request() -> OpenAiRequest {
    serde_json::from_value(json!({"model":"alias","stream":true})).unwrap()
}

#[test]
fn reasoning_control_allows_replay_but_hosted_extensions_still_prevent_it() {
    let mut value = json!({"model":"alias", "messages":[{"role":"user","content":"Describe a bookshop."}],
        "reasoning":{"enabled":false}});
    let request: OpenAiRequest = serde_json::from_value(value.clone()).unwrap();
    assert!(
        OpenRouterChatAdapter
            .attempt_policy(&request)
            .allow_ambiguous_replay
    );
    assert!(request.fields.contains_key("reasoning"));
    value["plugins"] = json!([{"id":"web"}]);
    let request: OpenAiRequest = serde_json::from_value(value).unwrap();
    assert!(
        !OpenRouterChatAdapter
            .attempt_policy(&request)
            .allow_ambiguous_replay
    );
}

fn frame(choices: Value, usage: Value) -> String {
    format!(
        "data: {}\n\n",
        json!({"id":"gen-test","object":"chat.completion.chunk","created":1,
            "model":"x-ai/grok-test","provider":"xAI","choices":choices,"usage":usage})
    )
}

fn completed(index: u64, delta: Value) -> Value {
    json!({"index":index,"delta":delta,"finish_reason":"tool_calls","native_finish_reason":"completed"})
}

fn source(trailer_delta: Value) -> String {
    let tool = json!({"index":0,"delta":{"tool_calls":[{"index":0,"id":"call-1","type":"function",
        "function":{"name":"echo","arguments":"{\"text\":\"hello\"}"}}],
        "reasoning_details":[{"type":"reasoning.encrypted","data":"opaque-signature"}]},"finish_reason":null});
    [
        frame(json!([tool]), Value::Null),
        frame(json!([completed(0, json!({"role":"assistant","content":"","reasoning":null}))]), Value::Null),
        frame(json!([completed(0, trailer_delta)]), json!({"prompt_tokens":290,"completion_tokens":174,"total_tokens":464,"cost":0.0005959})),
        "data: [DONE]\n\n".into(),
    ].concat()
}

#[test]
fn usage_trailer_is_normalized_at_every_network_split_without_losing_tools_or_usage() {
    let source = source(json!({"role":"assistant","content":""}));
    for split in 0..=source.len() {
        let mut decoder = OpenRouterChatAdapter.response_decoder(&request(), 8192);
        let first = decoder
            .stream(Bytes::copy_from_slice(&source.as_bytes()[..split]))
            .unwrap();
        let last = decoder
            .stream(Bytes::copy_from_slice(&source.as_bytes()[split..]))
            .unwrap();
        assert!(last.terminal);
        decoder.finish_stream().unwrap();
        let events = SseDecoder::new(8192)
            .feed(&[first.bytes.as_ref(), last.bytes.as_ref()].concat())
            .unwrap();
        assert_eq!(events.len(), 4);
        let tool: Value = serde_json::from_str(&events[0].data).unwrap();
        assert_eq!(
            tool["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
            "{\"text\":\"hello\"}"
        );
        assert_eq!(
            tool["choices"][0]["delta"]["reasoning_details"][0]["data"],
            "opaque-signature"
        );
        let finish: Value = serde_json::from_str(&events[1].data).unwrap();
        assert_eq!(finish["choices"][0]["finish_reason"], "tool_calls");
        let usage: Value = serde_json::from_str(&events[2].data).unwrap();
        assert_eq!(usage["choices"], json!([]));
        assert_eq!(usage["usage"]["cost"], json!(0.0005959));
        assert_eq!(usage["provider"], "xAI");
        assert_eq!(decoder.metadata().usage.total, Some(464));
        assert_eq!(events[3].data, "[DONE]");
    }
}

#[test]
fn completed_choices_cannot_hide_late_content_or_continuation_in_usage() {
    for delta in [
        json!({"content":"late text"}),
        json!({"reasoning":"late reasoning"}),
        json!({"refusal":"refused"}),
        json!({"tool_calls":[{"index":0,"function":{"arguments":"}"}}]}),
        json!({"reasoning_details":[{"data":"late-signature"}]}),
        json!({"unknown_extension":"keep-me"}),
    ] {
        let mut decoder = OpenRouterChatAdapter.response_decoder(&request(), 8192);
        assert!(matches!(
            decoder.stream(Bytes::from(source(delta))),
            Err(AdapterError::AfterTerminal)
        ));
        // Rejected output can still have billable upstream usage.
        assert_eq!(decoder.metadata().usage.total, Some(464));
    }
}

#[test]
fn each_choice_finishes_independently_and_first_finish_with_usage_is_retained() {
    let mut decoder = OpenRouterChatAdapter.response_decoder(&request(), 8192);
    let first = frame(json!([completed(0, json!({}))]), Value::Null);
    decoder.stream(Bytes::from(first)).unwrap();
    let mixed = frame(
        json!([
            completed(0, json!({})),
            completed(1, json!({"content":"last text"}))
        ]),
        json!({"total_tokens":4}),
    );
    let out = decoder.stream(Bytes::from(mixed)).unwrap();
    let events = SseDecoder::new(8192).feed(&out.bytes).unwrap();
    let value: Value = serde_json::from_str(&events[0].data).unwrap();
    assert_eq!(value["choices"].as_array().unwrap().len(), 1);
    assert_eq!(value["choices"][0]["index"], 1);
    assert_eq!(value["choices"][0]["delta"]["content"], "last text");
    assert!(decoder.finish_stream().is_err());
    let trailer = frame(
        json!([completed(0, json!({})), completed(1, json!({}))]),
        json!({"total_tokens":5}),
    );
    let out = decoder
        .stream(Bytes::from(trailer + "data: [DONE]\n\n"))
        .unwrap();
    assert!(out.terminal);
    decoder.finish_stream().unwrap();
    assert_eq!(decoder.metadata().usage.total, Some(5));
}

#[test]
fn ordinary_usage_chunks_and_non_streaming_responses_are_preserved() {
    let mut decoder = OpenRouterChatAdapter.response_decoder(&request(), 8192);
    let original = frame(json!([]), json!({"total_tokens":5}));
    let out = decoder.stream(Bytes::from(original.clone())).unwrap();
    assert_eq!(out.bytes.as_ref(), original.as_bytes());
    let json = Bytes::from_static(br#"{"id":"json-1","choices":[],"usage":{"total_tokens":9},"custom":{"large":123456789012345678901234567890}}"#);
    assert_eq!(
        decoder
            .decode_buffered(json.clone())
            .unwrap()
            .into_json()
            .unwrap(),
        json
    );
}

#[test]
fn metadata_and_unknown_top_level_fields_survive_normalization() {
    let mut decoder = OpenRouterChatAdapter.response_decoder(&request(), 8192);
    decoder
        .stream(Bytes::from(frame(
            json!([completed(0, json!({}))]),
            Value::Null,
        )))
        .unwrap();
    let trailer = "event: chunk\nid: event-2\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}],\"usage\":{\"total_tokens\":2},\"custom\":{\"large\":123456789012345678901234567890}}\n\n";
    let out = decoder
        .stream(Bytes::from_static(trailer.as_bytes()))
        .unwrap();
    let events = SseDecoder::new(8192).feed(&out.bytes).unwrap();
    assert_eq!(events[0].event.as_deref(), Some("chunk"));
    assert_eq!(events[0].id.as_deref(), Some("event-2"));
    assert!(events[0].data.contains("123456789012345678901234567890"));
}

#[test]
fn invalid_trailers_are_not_silently_removed() {
    for (choice, usage) in [
        (completed(0, json!({})), Value::Null),
        (
            json!({"index":0,"delta":{},"finish_reason":"stop"}),
            json!({"total_tokens":2}),
        ),
        (
            json!({"index":0,"delta":{},"finish_reason":"tool_calls","extension":"late-data"}),
            json!({"total_tokens":2}),
        ),
        (
            json!({"index":0,"delta":{},"finish_reason":"tool_calls","logprobs":{"content":[]}}),
            json!({"total_tokens":2}),
        ),
    ] {
        let mut decoder = OpenRouterChatAdapter.response_decoder(&request(), 8192);
        decoder
            .stream(Bytes::from(frame(
                json!([completed(0, json!({}))]),
                Value::Null,
            )))
            .unwrap();
        assert!(matches!(
            decoder.stream(Bytes::from(frame(json!([choice]), usage))),
            Err(AdapterError::AfterTerminal)
        ));
    }
}
