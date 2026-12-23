use bytes::Bytes;
use muxwing_core::{
    protocol::sse::StreamDecoder,
    providers::{OpenAiRequest, Operation, Provider, ResponseDecoder},
};
use muxwing_providers::{openrouter::OpenRouterProvider, sse::SseDecoder};
use serde_json::json;

fn decoder() -> Box<dyn ResponseDecoder> {
    let request: OpenAiRequest =
        serde_json::from_value(json!({"model":"alias","stream":true})).unwrap();
    OpenRouterProvider::default()
        .adapter(Operation::Responses)
        .unwrap()
        .response_decoder(&request, 8192)
}

fn terminal(kind: &str) -> String {
    format!(
        "event: {kind}\nid: completion\ndata: {}\n\n",
        json!({"type":kind,
        "response":{"access_programs":null,"id":"gen-response","model":"actual-model","usage":{"input_tokens":7,
        "input_tokens_details":{"cached_tokens":2,"cache_write_tokens":4},"output_tokens":3,
        "output_tokens_details":{"reasoning_tokens":1},"total_tokens":10},
        "output":[{"type":"function_call","call_id":"call-1","name":"read_file","arguments":"{\"path\":\"文档.rs\"}"}],
        "extra":{"opaque":"preserve-me"}}})
    )
}

#[test]
fn snapshots_normalize_only_known_default_and_absent_optional_fields() {
    let native = json!({"id":"response-1","model":"actual-model","prompt_cache_options":null,
        "output":[{"type":"reasoning","encrypted_content":"opaque"}],
        "usage":{"input_tokens":7,"input_tokens_details":{"cached_tokens":2,"cache_write_tokens":4},
        "output_tokens":3,"output_tokens_details":{"reasoning_tokens":1},"total_tokens":10},
        "extension":{"provider":"opaque"}});
    let mut expected = native.clone();
    expected["access_programs"] = serde_json::Value::Null;
    expected
        .as_object_mut()
        .unwrap()
        .remove("prompt_cache_options");
    let mut decoder = decoder();
    let buffered = decoder
        .decode_buffered(Bytes::from(serde_json::to_vec(&native).unwrap()))
        .unwrap();
    let muxwing_core::providers::DecodedResponse::Json(body) = buffered else {
        panic!("expected JSON");
    };
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        expected
    );
    assert_eq!(decoder.metadata().usage.cached, Some(2));
    assert_eq!(expected["usage"], native["usage"]);
    for kind in [
        "response.created",
        "response.in_progress",
        "response.completed",
    ] {
        let source = format!("data: {}\n\n", json!({"type":kind,"response":native}));
        let chunk = decoder.stream(Bytes::from(source)).unwrap();
        let output = if chunk.terminal || !chunk.bytes.is_empty() {
            chunk.bytes
        } else {
            decoder.finish_stream().unwrap()
        };
        let events = SseDecoder::new(8192).feed(&output).unwrap();
        let normalized: serde_json::Value = serde_json::from_str(&events[0].data).unwrap();
        assert_eq!(normalized["response"], expected);
    }
}

#[test]
fn missing_usage_details_preserve_native_accounting_in_every_response_snapshot() {
    let usage = json!({"input_tokens":7,"input_tokens_details":{"cached_tokens":2},
        "output_tokens":3,"output_tokens_details":{"reasoning_tokens":1},"total_tokens":10,
        "cost":0.0002,"cost_details":{"upstream_inference_cost":0.0001},"is_byok":false});
    let native = json!({"id":"response-1","model":"actual-model","usage":usage,
        "muxwing":{"trace":"preserve-me"},"extension":{"opaque":true}});
    let mut expected = native.clone();
    expected["access_programs"] = serde_json::Value::Null;
    expected["usage"] = serde_json::Value::Null;
    expected["muxwing"]["provider_usage"] = usage.clone();
    let mut buffered = decoder();
    let body = buffered
        .decode_buffered(Bytes::from(serde_json::to_vec(&native).unwrap()))
        .unwrap()
        .into_json()
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        expected
    );
    assert_eq!(buffered.metadata().usage.input, Some(7));
    assert_eq!(buffered.metadata().usage.output, Some(3));
    assert_eq!(buffered.metadata().usage.total, Some(10));
    assert_eq!(buffered.metadata().usage.cached, Some(2));
    assert_eq!(buffered.metadata().usage.reasoning, Some(1));
    assert_eq!(buffered.metadata().usage.raw.as_ref(), Some(&usage));
    assert!(
        expected["muxwing"]["provider_usage"]["input_tokens_details"]
            .get("cache_write_tokens")
            .is_none()
    );

    let source = [
        "response.created",
        "response.in_progress",
        "response.completed",
    ]
    .into_iter()
    .map(|kind| format!("data: {}\n\n", json!({"type":kind,"response":native})))
    .collect::<String>();
    let mut streaming = decoder();
    let mut output = Vec::new();
    for byte in source.bytes() {
        output.extend_from_slice(&streaming.stream(Bytes::from(vec![byte])).unwrap().bytes);
    }
    output.extend_from_slice(&streaming.finish_stream().unwrap());
    let events = SseDecoder::new(8192).feed(&output).unwrap();
    assert_eq!(events.len(), 3);
    for event in events {
        let normalized: serde_json::Value = serde_json::from_str(&event.data).unwrap();
        assert_eq!(normalized["response"], expected);
    }
    assert_eq!(
        serde_json::to_value(&streaming.metadata().usage).unwrap(),
        serde_json::to_value(&buffered.metadata().usage).unwrap()
    );
}

#[test]
fn all_required_usage_details_must_be_known_and_integral() {
    let complete = json!({"input_tokens":7,"input_tokens_details":{"cached_tokens":2,"cache_write_tokens":4},
        "output_tokens":3,"output_tokens_details":{"reasoning_tokens":1},"total_tokens":10});
    for path in [
        "/input_tokens",
        "/output_tokens",
        "/total_tokens",
        "/input_tokens_details/cached_tokens",
        "/input_tokens_details/cache_write_tokens",
        "/output_tokens_details/reasoning_tokens",
    ] {
        for unknown in [serde_json::Value::Null, json!(1.5), json!("unknown")] {
            let mut usage = complete.clone();
            *usage.pointer_mut(path).unwrap() = unknown;
            let mut decoder = decoder();
            let body = decoder
                .decode_buffered(Bytes::from(
                    serde_json::to_vec(&json!({"usage":usage})).unwrap(),
                ))
                .unwrap()
                .into_json()
                .unwrap();
            let result: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert!(result["usage"].is_null());
            assert_eq!(result["muxwing"]["provider_usage"], usage);
        }
    }
    let mut integral = complete;
    integral["input_tokens"] = json!(7.0);
    let mut decoder = decoder();
    let body = decoder
        .decode_buffered(Bytes::from(
            serde_json::to_vec(&json!({"usage":integral})).unwrap(),
        ))
        .unwrap()
        .into_json()
        .unwrap();
    let result: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(result["usage"], integral);
    assert!(result.get("muxwing").is_none());
}

#[test]
fn provider_usage_extension_conflicts_are_rejected_without_overwriting_data() {
    let usage = json!({"input_tokens":7,"total_tokens":10});
    for extension in [
        json!("opaque"),
        json!({"provider_usage":{"different":true}}),
    ] {
        let native = json!({"usage":usage,"muxwing":extension});
        assert!(
            decoder()
                .decode_buffered(Bytes::from(serde_json::to_vec(&native).unwrap()))
                .is_err()
        );
        let source = format!(
            "data: {}\n\n",
            json!({"type":"response.created","response":native})
        );
        assert!(decoder().stream(Bytes::from(source)).is_err());
    }
    let native = json!({"usage":usage,"muxwing":{"provider_usage":usage,"trace":"preserve-me"}});
    let body = decoder()
        .decode_buffered(Bytes::from(serde_json::to_vec(&native).unwrap()))
        .unwrap()
        .into_json()
        .unwrap();
    let normalized: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(normalized["muxwing"], native["muxwing"]);
    assert!(normalized["usage"].is_null());
}

#[test]
fn explicit_access_programs_and_cache_options_are_preserved() {
    let native = json!({"id":"response-1","access_programs":{"standard":{}},
        "prompt_cache_options":{"mode":"enable","ttl":"24h"},"provider_extra":false});
    let mut decoder = decoder();
    let muxwing_core::providers::DecodedResponse::Json(body) = decoder
        .decode_buffered(Bytes::from(serde_json::to_vec(&native).unwrap()))
        .unwrap()
    else {
        panic!("expected JSON");
    };
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap(),
        native
    );
}

#[test]
fn openrouter_sentinel_is_removed_at_every_network_split() {
    let complete = terminal("response.completed");
    let source = format!("{complete}data: [DONE]\r\n\r\n");
    for split in 0..=source.len() {
        let mut decoder = decoder();
        let mut output = Vec::new();
        for part in [&source.as_bytes()[..split], &source.as_bytes()[split..]] {
            let decoded = decoder.stream(Bytes::copy_from_slice(part)).unwrap();
            output.extend_from_slice(&decoded.bytes);
        }
        output.extend_from_slice(&decoder.finish_stream().unwrap());
        let events = SseDecoder::new(8192).feed(&output).unwrap();
        assert_eq!(
            events,
            SseDecoder::new(8192).feed(complete.as_bytes()).unwrap()
        );
        assert_eq!(decoder.metadata().usage.total, Some(10));
        assert_eq!(
            decoder.metadata().actual_model.as_deref(),
            Some("actual-model")
        );
        assert_eq!(
            decoder.metadata().response_id.as_deref(),
            Some("gen-response")
        );
        assert!(!decoder.metadata().failed);
    }
}

#[test]
fn one_byte_chunks_and_completed_http_bodies_without_sentinel_are_supported() {
    for sentinel in ["", "data: [DONE]\n\n"] {
        let complete = terminal("response.completed");
        let source = format!("{complete}{sentinel}");
        let mut decoder = decoder();
        let mut output = Vec::new();
        let mut terminated = false;
        for byte in source.bytes() {
            let decoded = decoder.stream(Bytes::from(vec![byte])).unwrap();
            output.extend_from_slice(&decoded.bytes);
            terminated |= decoded.terminal;
        }
        assert_eq!(terminated, !sentinel.is_empty());
        output.extend_from_slice(&decoder.finish_stream().unwrap());
        assert_eq!(output, complete.as_bytes());
    }
}

#[test]
fn sentinel_cannot_replace_completion_or_hide_late_data_or_truncation() {
    let complete = terminal("response.completed");
    for source in [
        "data: [DONE]\n\n".to_owned(),
        format!("{complete}data: [DONE]\n\ndata: [DONE]\n\n"),
        format!(
            "{complete}data: {{\"type\":\"response.output_text.delta\",\"delta\":\"late\"}}\n\n"
        ),
        format!("{complete}data: [DON"),
        format!("{complete}data: [DONE]\n"),
    ] {
        let mut decoder = decoder();
        assert!(
            decoder
                .stream(Bytes::from(source))
                .and_then(|_| decoder.finish_stream())
                .is_err()
        );
    }
}

#[test]
fn failed_and_incomplete_terminal_events_keep_their_native_status() {
    for (kind, failed) in [("response.failed", true), ("response.incomplete", false)] {
        let complete = terminal(kind);
        let mut decoder = decoder();
        let decoded = decoder
            .stream(Bytes::from(format!("{complete}data: [DONE]\n\n")))
            .unwrap();
        assert!(decoded.terminal);
        assert_eq!(decoded.bytes.as_ref(), complete.as_bytes());
        decoder.finish_stream().unwrap();
        assert_eq!(decoder.metadata().failed, failed);
        assert_eq!(decoder.metadata().usage.total, Some(10));
    }
}
