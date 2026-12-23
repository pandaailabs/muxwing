use bytes::Bytes;
use muxwing_core::{
    protocol::sse::StreamDecoder,
    providers::{OpenAiRequest, Operation, ProviderAdapter},
};
use muxwing_providers::{compatible::CompatibleAdapter, sse::SseDecoder};
use serde_json::{Value, json};

fn request() -> OpenAiRequest {
    serde_json::from_value(json!({"model":"chat-model","stream":true,
        "stream_options":{"include_usage":true}}))
    .unwrap()
}

#[test]
fn role_metadata_and_empty_deltas_wait_for_actual_output_without_losing_wire_fields() {
    let adapters: Vec<Box<dyn ProviderAdapter>> = vec![
        Box::new(CompatibleAdapter::new(Operation::Chat)),
        Box::new(muxwing_providers::openrouter::OpenRouterChatAdapter),
    ];
    for adapter in adapters {
        for delta in [
            json!({"content":"Hello"}),
            json!({"refusal":"Cannot do that"}),
            json!({"reasoning_content":"Reasoning"}),
            json!({"tool_calls":[{"index":0,"id":"call","type":"function","function":{"name":"search","arguments":"{}"}}]}),
            json!({"extra_content":{"signature":"opaque"}}),
        ] {
            let mut decoder = adapter.response_decoder(&request(), 8192);
            let mut output = Vec::new();
            for empty in [
                json!({"role":"assistant"}),
                json!({"content":"","reasoning_content":null}),
                json!({}),
            ] {
                let value = json!({"id":"fixture","provider":"fixture","system_fingerprint":"metadata","choices":[{"index":0,"delta":empty,"finish_reason":null}]});
                let chunk = decoder
                    .stream(Bytes::from(format!("data: {value}\n\n")))
                    .unwrap();
                assert!(!chunk.has_output);
                output.extend_from_slice(&chunk.bytes);
            }
            let value =
                json!({"id":"fixture","choices":[{"index":0,"delta":delta,"finish_reason":null}]});
            let chunk = decoder
                .stream(Bytes::from(format!("data: {value}\n\n")))
                .unwrap();
            assert!(chunk.has_output);
            output.extend_from_slice(&chunk.bytes);
            let mut framing = SseDecoder::new(8192);
            let events = framing.feed(&output).unwrap();
            assert_eq!(events.len(), 4);
            assert_eq!(
                serde_json::from_str::<Value>(&events[0].data).unwrap()["choices"][0]["delta"]["role"],
                "assistant"
            );
            assert_eq!(
                serde_json::from_str::<Value>(&events[3].data).unwrap()["choices"][0]["delta"],
                delta
            );
        }
    }
}

#[test]
fn responses_creation_is_not_output_but_terminal_empty_output_is_a_complete_response() {
    let mut decoder =
        CompatibleAdapter::new(Operation::Responses).response_decoder(&request(), 8192);
    for kind in ["response.created", "response.in_progress"] {
        let value = json!({"type":kind,"response":{"id":"response-test","output":[]}});
        assert!(
            !decoder
                .stream(Bytes::from(format!("data: {value}\n\n")))
                .unwrap()
                .has_output
        );
    }
    let chunk = decoder.stream(Bytes::from_static(b"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"response-test\",\"output\":[]}}\n\n")).unwrap();
    assert!(chunk.has_output && chunk.terminal);
    decoder.finish_stream().unwrap();
}

#[test]
fn combined_final_usage_is_separated_at_every_network_boundary_without_losing_data() {
    let initial = r#"{"id":"live","created":1,"model":"deepseek","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"role":"assistant","content":"Hel"},"finish_reason":null}],"usage":null}"#;
    let final_chunk = r#"{"id":"live","created":1,"model":"deepseek","object":"chat.completion.chunk","choices":[{"index":0,"delta":{"content":"lo","tool_calls":[{"index":0,"id":"call1","type":"function","function":{"name":"search","arguments":"{\"query\":\"Matrix\"}"}}]},"finish_reason":"tool_calls"}],"usage":{"prompt_tokens":8,"completion_tokens":5,"total_tokens":13,"prompt_tokens_details":{"cached_tokens":2},"completion_tokens_details":{"reasoning_tokens":3}},"opaque":{"signature":"unchanged","large":123456789012345678901234567890}}"#;
    let source = format!(
        "data: {initial}\r\n\r\nid: tail\r\ndata: {final_chunk}\r\n\r\ndata: [DONE]\r\n\r\n"
    );
    for split in 0..=source.len() {
        let mut decoder =
            CompatibleAdapter::new(Operation::Chat).response_decoder(&request(), 8192);
        let mut output = decoder
            .stream(Bytes::copy_from_slice(&source.as_bytes()[..split]))
            .unwrap()
            .bytes
            .to_vec();
        output.extend_from_slice(
            &decoder
                .stream(Bytes::copy_from_slice(&source.as_bytes()[split..]))
                .unwrap()
                .bytes,
        );
        output.extend_from_slice(&decoder.finish_stream().unwrap());
        let mut framing = SseDecoder::new(8192);
        let events = framing.feed(&output).unwrap();
        framing.finish().unwrap();
        assert_eq!(events.len(), 4);
        assert_eq!(events[3].data, "[DONE]");
        let choice: Value = serde_json::from_str(&events[1].data).unwrap();
        let usage: Value = serde_json::from_str(&events[2].data).unwrap();
        assert_eq!(choice["choices"][0]["delta"]["content"], "lo");
        assert_eq!(
            choice["choices"][0]["delta"]["tool_calls"][0]["function"]["arguments"],
            r#"{"query":"Matrix"}"#
        );
        assert_eq!(choice["choices"][0]["finish_reason"], "tool_calls");
        assert!(choice["usage"].is_null());
        assert_eq!(usage["choices"], json!([]));
        assert_eq!(usage["usage"]["total_tokens"], 13);
        for event in &events[1..3] {
            assert_eq!(event.id.as_deref(), Some("tail"));
            assert!(event.data.contains("123456789012345678901234567890"));
            assert!(event.data.contains("unchanged"));
        }
        let metadata = decoder.metadata();
        assert_eq!(metadata.usage.input, Some(8));
        assert_eq!(metadata.usage.output, Some(5));
        assert_eq!(metadata.usage.total, Some(13));
        assert_eq!(metadata.actual_model.as_deref(), Some("deepseek"));
    }
}

#[test]
fn standard_frames_keep_comments_headers_unknown_fields_and_newlines_byte_for_byte() {
    for newline in ["\n", "\r", "\r\n"] {
        let source = format!(
            "\u{feff}: heartbeat{newline}{newline}id: original{newline}retry: 500{newline}data: {{\"id\":\"x\",\"choices\":[{{\"delta\":{{\"content\":\"你好\"}}}}],\"usage\":null}}{newline}{newline}data: {{\"choices\":[],\"usage\":{{\"total_tokens\":13}}}}{newline}{newline}data: [DONE]{newline}{newline}: tail"
        );
        for split in 0..=source.len() {
            let mut decoder =
                CompatibleAdapter::new(Operation::Chat).response_decoder(&request(), 4096);
            let mut output = decoder
                .stream(Bytes::copy_from_slice(&source.as_bytes()[..split]))
                .unwrap()
                .bytes
                .to_vec();
            output.extend_from_slice(
                &decoder
                    .stream(Bytes::copy_from_slice(&source.as_bytes()[split..]))
                    .unwrap()
                    .bytes,
            );
            output.extend_from_slice(&decoder.finish_stream().unwrap());
            assert_eq!(
                output,
                source.as_bytes(),
                "newline={newline:?}, split={split}"
            );
        }
    }
}

#[test]
fn normalization_never_invents_a_terminal_and_keeps_event_memory_bounded() {
    for source in [b"data: {\"choices\":[]}".as_slice(), b"data: {}\n\n"] {
        let mut decoder = CompatibleAdapter::new(Operation::Chat).response_decoder(&request(), 64);
        decoder.stream(Bytes::copy_from_slice(source)).unwrap();
        assert!(decoder.finish_stream().is_err());
    }
    let mut decoder = CompatibleAdapter::new(Operation::Chat).response_decoder(&request(), 64);
    for _ in 0..100 {
        decoder
            .stream(Bytes::from_static(b": heartbeat\n\n"))
            .unwrap();
    }
    assert!(decoder.stream(Bytes::from(vec![b'x'; 65])).is_err());
}
