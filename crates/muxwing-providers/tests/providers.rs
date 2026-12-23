use muxwing_config::credentials::LocalCredentials;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    domain::{Capability, ProviderKind},
    protocol::sse::SseEvent,
    providers::{
        AdapterContext, AdapterResolver, OpenAiRequest, Operation, ProviderAdapter, TokenUsage,
    },
};
use muxwing_providers::{
    compatible::{CompatibleAdapter, CompatibleProvider, StreamMonitor},
    registry::{ProviderRegistry, register_builtin},
};
use serde_json::{Value, json};
use std::sync::Arc;

#[test]
fn mapping_preserves_tool_reasoning_and_unknown_fields() {
    let source = r#"{"model":"alias","stream":true,"messages":[{"role":"assistant","tool_calls":[{"id":"call1","type":"function","function":{"name":"run","arguments":"{\"cmd\":\"ls\"}"}}]}],"tools":[{"type":"function","function":{"name":"run","parameters":{"type":"object"}}}],"reasoning":{"effort":"high"},"opaque":{"signature":"keep-exactly","large":123456789012345678901234567890}}"#;
    let request: OpenAiRequest = serde_json::from_str(source).unwrap();
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut registry).unwrap();
    let adapter = registry
        .resolve(ProviderKind::OpenRouter, Operation::Chat)
        .unwrap();
    let url = url::Url::parse("https://example.com/api/v1").unwrap();
    let credential = Secret::parse("upstream-key", &SecretRef::Env("test".into())).unwrap();
    let prepared = adapter
        .prepare(
            AdapterContext {
                base_url: &url,
                credential: &credential,
                upstream_model: "upstream-model",
                account_options: &Default::default(),
            },
            &request,
        )
        .unwrap();
    assert_eq!(prepared.path, "/api/v1/chat/completions");
    assert_eq!(prepared.method, http::Method::POST);
    assert_eq!(prepared.headers["authorization"], "Bearer upstream-key");
    assert!(prepared.headers["authorization"].is_sensitive());
    let encoded = std::str::from_utf8(prepared.body.as_bytes().unwrap()).unwrap();
    assert!(encoded.contains("123456789012345678901234567890"));
    let output: Value = serde_json::from_str(encoded).unwrap();
    assert_eq!(output["model"], "upstream-model");
    assert_eq!(
        output["messages"][0]["tool_calls"][0]["function"]["arguments"],
        "{\"cmd\":\"ls\"}"
    );
    assert_eq!(output["reasoning"]["effort"], "high");
    assert!(
        request
            .requirements(Operation::Chat)
            .capabilities
            .contains(&Capability::Tools)
    );
}

#[test]
fn native_providers_cannot_accidentally_use_compatible_transport() {
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut registry).unwrap();
    assert_eq!(
        registry
            .resolve(ProviderKind::Google, Operation::Responses)
            .is_some(),
        cfg!(feature = "google")
    );
    assert!(
        registry
            .resolve(ProviderKind::VolcanoVision, Operation::Chat)
            .is_none()
    );
    assert!(
        registry
            .resolve(ProviderKind::Xai, Operation::Chat)
            .is_some()
    );
    assert!(
        registry
            .register(ProviderKind::Xai, CompatibleProvider::default())
            .is_err()
    );
}

#[test]
fn response_factory_isolates_state_and_preserves_wire_bytes_across_splits() {
    let adapter = CompatibleAdapter::new(Operation::Chat);
    let request: OpenAiRequest =
        serde_json::from_value(json!({"model":"alias","stream":true})).unwrap();
    let source = b"data: {\"id\":\"chat-1\",\"model\":\"actual\",\"usage\":{\"total_tokens\":5}}\n\ndata: [DONE]\n\n";
    for split in 0..=source.len() {
        let mut decoder = adapter.response_decoder(&request, 4096);
        let first = decoder
            .stream(bytes::Bytes::copy_from_slice(&source[..split]))
            .unwrap();
        let last = decoder
            .stream(bytes::Bytes::copy_from_slice(&source[split..]))
            .unwrap();
        assert_eq!([first.bytes.as_ref(), last.bytes.as_ref()].concat(), source);
        assert!(last.terminal);
        decoder.finish_stream().unwrap();
        assert_eq!(decoder.metadata().usage.total, Some(5));
        assert_eq!(decoder.metadata().response_id.as_deref(), Some("chat-1"));
    }
    let mut next = adapter.response_decoder(&request, 4096);
    assert!(next.finish_stream().is_err());
    assert!(next.metadata().usage.total.is_none());
    let json = bytes::Bytes::from_static(
        br#"{"id":"json-1","model":"actual","usage":{"prompt_tokens":8},"unknown":{"keep":true}}"#,
    );
    assert_eq!(
        next.decode_buffered(json.clone())
            .unwrap()
            .into_json()
            .unwrap(),
        json
    );
    assert_eq!(next.metadata().usage.input, Some(8));
    assert_eq!(next.metadata().response_id.as_deref(), Some("json-1"));
}

#[test]
fn cumulative_usage_is_replaced_without_adding_subtotals() {
    let mut usage = TokenUsage::default();
    assert_eq!(usage.input, None);
    usage.observe(&json!({"usage":{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12}}));
    usage.observe(&json!({"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15,
        "prompt_tokens_details":{"cached_tokens":4},"completion_tokens_details":{"reasoning_tokens":2}}}));
    assert_eq!(
        (
            usage.input,
            usage.output,
            usage.total,
            usage.cached,
            usage.reasoning
        ),
        (Some(10), Some(5), Some(15), Some(4), Some(2))
    );
}

#[test]
fn stream_requires_protocol_terminal_and_keeps_response_usage() {
    let mut chat = StreamMonitor::new(Operation::Chat);
    chat.observe(&SseEvent {
        data: json!({"id":"chatcmpl-test","model":"actual-chat","choices":[{"delta":{"content":"hello"}}]}).to_string(),
        ..Default::default()
    })
    .unwrap();
    assert!(chat.finish().is_err());
    chat.observe(&SseEvent {
        data: "[DONE]".into(),
        ..Default::default()
    })
    .unwrap();
    chat.finish().unwrap();
    assert_eq!(chat.metadata.actual_model.as_deref(), Some("actual-chat"));
    assert_eq!(chat.metadata.response_id.as_deref(), Some("chatcmpl-test"));
    assert!(
        chat.observe(&SseEvent {
            data: "[DONE]".into(),
            ..Default::default()
        })
        .is_err()
    );
    let mut responses = StreamMonitor::new(Operation::Responses);
    responses.observe(&SseEvent { data: json!({"type":"response.completed","response":{"id":"resp-test","model":"actual-response","usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5}}}).to_string(), ..Default::default() }).unwrap();
    responses.finish().unwrap();
    assert_eq!(responses.metadata.usage.total, Some(5));
    assert_eq!(
        responses.metadata.actual_model.as_deref(),
        Some("actual-response")
    );
    assert_eq!(responses.metadata.response_id.as_deref(), Some("resp-test"));
}
