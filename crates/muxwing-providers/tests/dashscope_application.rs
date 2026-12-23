use bytes::Bytes;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    protocol::sse::StreamDecoder,
    providers::{AdapterContext, OpenAiRequest, ProviderAdapter},
};
use muxwing_providers::{dashscope_application::DashscopeApplicationAdapter, sse::SseDecoder};
use serde_json::{Value, json};

fn request(stream: bool, extra: Value) -> OpenAiRequest {
    let mut value = json!({"model":"application-alias","stream":stream,"messages":[{"role":"user","content":"你好"}]});
    value
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    serde_json::from_value(value).unwrap()
}

fn prepare(
    request: &OpenAiRequest,
    app: &str,
) -> Result<muxwing_core::providers::UpstreamRequest, muxwing_core::providers::AdapterError> {
    DashscopeApplicationAdapter.prepare(
        AdapterContext {
            base_url: &"https://example.test/api/v1".parse().unwrap(),
            credential: &Secret::parse("test-key", &SecretRef::Env("test".into())).unwrap(),
            upstream_model: app,
            account_options: json!({"workspace":"test-workspace"}).as_object().unwrap(),
        },
        request,
    )
}

#[test]
fn application_request_keeps_native_options_and_uses_the_configured_app() {
    let request = request(
        true,
        json!({"dashscope_application":{"has_thoughts":true,"rag_options":{"pipeline_ids":["knowledge"]},"biz_params":{"city":"Hangzhou"}}}),
    );
    let prepared = prepare(&request, "configured-app").unwrap();
    assert_eq!(prepared.path, "/api/v1/apps/configured-app/completion");
    assert_eq!(prepared.headers["x-dashscope-sse"], "enable");
    assert_eq!(prepared.headers["x-dashscope-workspace"], "test-workspace");
    assert!(prepared.headers["authorization"].is_sensitive());
    let native: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
    assert_eq!(native["input"]["messages"][0]["content"], "你好");
    assert_eq!(native["input"]["biz_params"]["city"], "Hangzhou");
    assert_eq!(native["parameters"]["incremental_output"], true);
    assert_eq!(native["parameters"]["has_thoughts"], true);
    assert_eq!(
        native["parameters"]["rag_options"]["pipeline_ids"][0],
        "knowledge"
    );
    assert!(native.get("model").is_none());
    assert!(prepare(&request, "app/../../other").is_err());
}

#[test]
fn session_continuation_does_not_send_history_that_overrides_native_state() {
    let mut value = request(
        false,
        json!({"dashscope_application":{"session_id":"session-1","binding":"0".repeat(64)}}),
    );
    let prepared = prepare(&value, "app").unwrap();
    let native: Value = serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
    assert_eq!(native["input"]["prompt"], "你好");
    assert_eq!(native["input"]["session_id"], "session-1");
    assert!(native["input"].get("messages").is_none());
    value.fields.insert(
        "messages".into(),
        serde_json::value::to_raw_value(&json!([
            {"role":"assistant","content":"previous"},{"role":"user","content":"next"}
        ]))
        .unwrap(),
    );
    assert!(prepare(&value, "app").is_err());
}

#[test]
fn unsupported_model_parameters_and_message_semantics_are_not_silently_dropped() {
    for extra in [
        json!({"temperature":0.2}),
        json!({"max_tokens":50}),
        json!({"n":2}),
        json!({"tools":[]}),
        json!({"parallel_tool_calls":false}),
        json!({"unexpected":true}),
        json!({"dashscope_application":{"unknown":1}}),
        json!({"messages":[{"role":"user","name":"named-user","content":"text"}]}),
        json!({"messages":[{"role":"developer","content":"instruction"}]}),
        json!({"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://example.test/image.png"}}]}]}),
    ] {
        assert!(
            prepare(&request(false, extra.clone()), "app").is_err(),
            "accepted {extra}"
        );
    }
}

fn upstream(text: &str, finish: &str, output: u64) -> Value {
    json!({"request_id":"upstream-request","output":{"text":text,"finish_reason":finish,"session_id":"session-1",
        "thoughts":[{"action_type":"agentRag","observation":"document found"}],
        "doc_references":[{"doc_id":"document-1","title":"reference"}]},
        "usage":{"models":[{"model_id":"qwen","input_tokens":10,"output_tokens":output}]}})
}

fn event(value: &Value) -> Vec<u8> {
    format!("event: result\ndata: {value}\n\n").into_bytes()
}

#[test]
fn buffered_reply_preserves_retrieval_session_and_multi_model_usage() {
    let mut native = upstream("answer", "stop", 3);
    native["usage"]["models"]
        .as_array_mut()
        .unwrap()
        .push(json!({"model_id":"other-model","input_tokens":7,"output_tokens":2}));
    let mut decoder =
        DashscopeApplicationAdapter.response_decoder(&request(false, json!({})), 8192);
    let bytes = decoder
        .decode_buffered(Bytes::from(native.to_string()))
        .unwrap()
        .into_json()
        .unwrap();
    let reply: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(reply["object"], "chat.completion");
    assert_eq!(reply["model"], "application-alias");
    assert_eq!(reply["choices"][0]["message"]["content"], "answer");
    let extra = &reply["choices"][0]["message"]["extra_content"]["dashscope_application"];
    assert_eq!(extra["session_id"], "session-1");
    assert_eq!(extra["doc_references"][0]["doc_id"], "document-1");
    assert_eq!(extra["thoughts"][0]["action_type"], "agentRag");
    assert_eq!(reply["usage"]["prompt_tokens"], 17);
    assert_eq!(reply["usage"]["completion_tokens"], 5);
    assert_eq!(decoder.metadata().usage.total, Some(22));
    assert_eq!(
        decoder.metadata().usage.raw.as_ref(),
        Some(&native["usage"])
    );
    assert!(decoder.metadata().actual_model.is_none());
    assert_eq!(
        decoder.metadata().response_id.as_deref(),
        Some("upstream-request")
    );
}

#[test]
fn both_native_stream_modes_normalize_every_network_split_and_count_snapshots_once() {
    for incremental in [true, false] {
        let wire = [
            event(&upstream("你", "null", 1)),
            event(&upstream(
                if incremental { "好" } else { "你好" },
                "stop",
                3,
            )),
        ]
        .concat();
        for split in 0..=wire.len() {
            let request = request(
                true,
                json!({"stream_options":{"include_usage":true},"dashscope_application":{"incremental_output":incremental}}),
            );
            let mut decoder = DashscopeApplicationAdapter.response_decoder(&request, 8192);
            let first = decoder
                .stream(Bytes::copy_from_slice(&wire[..split]))
                .unwrap();
            let last = decoder
                .stream(Bytes::copy_from_slice(&wire[split..]))
                .unwrap();
            assert!(last.terminal);
            let tail = decoder.finish_stream().unwrap();
            let bytes = [first.bytes.as_ref(), last.bytes.as_ref(), tail.as_ref()].concat();
            let mut framing = SseDecoder::new(8192);
            let events = framing.feed(&bytes).unwrap();
            framing.finish().unwrap();
            assert_eq!(events.last().unwrap().data, "[DONE]");
            assert_eq!(events.len(), 4);
            let values: Vec<Value> = events[..3]
                .iter()
                .map(|e| serde_json::from_str(&e.data).unwrap())
                .collect();
            assert_eq!(values[0]["choices"][0]["delta"]["content"], "你");
            assert_eq!(values[1]["choices"][0]["delta"]["content"], "好");
            assert_eq!(values[0]["id"], values[1]["id"]);
            assert_eq!(values[1]["choices"][0]["finish_reason"], "stop");
            assert_eq!(values[2]["choices"], json!([]));
            assert_eq!(values[2]["usage"]["total_tokens"], 13);
            assert_eq!(decoder.metadata().usage.total, Some(13));
        }
    }
}

#[test]
fn missing_usage_stays_unknown_instead_of_becoming_zero() {
    let mut value = upstream("text", "stop", 2);
    value["usage"]["models"][0]
        .as_object_mut()
        .unwrap()
        .remove("input_tokens");
    let mut decoder =
        DashscopeApplicationAdapter.response_decoder(&request(false, json!({})), 8192);
    let output = decoder
        .decode_buffered(Bytes::from(value.to_string()))
        .unwrap()
        .into_json()
        .unwrap();
    let output: Value = serde_json::from_slice(&output).unwrap();
    assert!(output.get("usage").is_none());
    assert_eq!(decoder.metadata().usage.input, None);
    assert_eq!(decoder.metadata().usage.output, Some(2));
    assert_eq!(decoder.metadata().usage.total, None);
}

#[test]
fn truncation_provider_errors_identity_changes_and_rewrites_fail_explicitly() {
    let request = request(
        true,
        json!({"dashscope_application":{"incremental_output":false}}),
    );
    let mut decoder = DashscopeApplicationAdapter.response_decoder(&request, 8192);
    decoder
        .stream(event(&upstream("hello", "null", 1)).into())
        .unwrap();
    assert!(decoder.finish_stream().is_err());
    assert!(
        decoder
            .stream(event(&upstream("different", "stop", 2)).into())
            .is_err()
    );
    for field in ["request_id", "session_id"] {
        let mut decoder = DashscopeApplicationAdapter.response_decoder(&request, 8192);
        decoder
            .stream(event(&upstream("hello", "null", 1)).into())
            .unwrap();
        let mut next = upstream("hello world", "stop", 2);
        if field == "request_id" {
            next[field] = json!("other");
        } else {
            next["output"][field] = json!("other");
        }
        assert!(decoder.stream(event(&next).into()).is_err());
    }
    let mut decoder = DashscopeApplicationAdapter.response_decoder(&request, 8192);
    assert!(decoder.stream(event(&json!({"code":"InvalidParameter","request_id":"error-request","usage":{"models":[{"input_tokens":2,"output_tokens":1}]}})).into()).is_err());
    assert!(decoder.metadata().failed);
    assert_eq!(decoder.metadata().usage.total, Some(3));
    assert_eq!(
        decoder.metadata().response_id.as_deref(),
        Some("error-request")
    );
    let mut decoder = DashscopeApplicationAdapter.response_decoder(&request, 8192);
    decoder
        .stream(event(&upstream("finished", "stop", 1)).into())
        .unwrap();
    assert!(
        decoder
            .stream(event(&upstream("late", "stop", 1)).into())
            .is_err()
    );
}

#[test]
fn usage_overflow_and_invalid_stream_content_type_are_rejected() {
    let mut native = upstream("text", "stop", 1);
    native["usage"]["models"][0]["input_tokens"] = json!(u64::MAX);
    let mut decoder =
        DashscopeApplicationAdapter.response_decoder(&request(false, json!({})), 8192);
    assert!(
        decoder
            .decode_buffered(Bytes::from(native.to_string()))
            .is_err()
    );
    let decoder = DashscopeApplicationAdapter.response_decoder(&request(true, json!({})), 8192);
    let mut headers = http::HeaderMap::new();
    headers.insert(
        "content-type",
        http::HeaderValue::from_static("application/json"),
    );
    assert!(decoder.mode(&headers).is_err());
}
