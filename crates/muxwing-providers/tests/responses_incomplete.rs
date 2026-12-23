use bytes::Bytes;
use muxwing_core::providers::{OpenAiRequest, Operation, ProviderAdapter, ResponseDecoder};
use muxwing_providers::compatible::CompatibleAdapter;
use serde_json::{Value, json};

fn decoder(operation: Operation) -> Box<dyn ResponseDecoder> {
    let request: OpenAiRequest = serde_json::from_value(json!({"model":"alias"})).unwrap();
    CompatibleAdapter::new(operation).response_decoder(&request, 8192)
}

fn response(status: &str) -> Value {
    let incomplete_details =
        (status == "incomplete").then(|| json!({"reason":"max_output_tokens"}));
    json!({
        "id":"resp-partial", "object":"response", "model":"actual-model",
        "status":status, "error":null,
        "incomplete_details":incomplete_details,
        "output":[{"id":"msg-partial","type":"message","role":"assistant",
            "status":status,"content":[{"type":"output_text","text":"partial answer","annotations":[]}]}],
        "usage":{"input_tokens":7,"output_tokens":3,"total_tokens":10,
            "input_tokens_details":{"cached_tokens":2},
            "output_tokens_details":{"reasoning_tokens":1}}
    })
}

#[test]
fn incomplete_responses_json_keeps_native_reason_and_usage_without_claiming_completion() {
    for (operation, status, partial) in [
        (Operation::Responses, "incomplete", true),
        (Operation::Responses, "completed", false),
        (Operation::Chat, "incomplete", false),
    ] {
        let mut decoder = decoder(operation);
        let body = Bytes::from(response(status).to_string());
        assert_eq!(
            decoder
                .decode_buffered(body.clone())
                .unwrap()
                .into_json()
                .unwrap(),
            body
        );
        let metadata = decoder.metadata();
        assert_eq!(metadata.partial, partial);
        assert!(!metadata.failed);
        assert_eq!(metadata.response_id.as_deref(), Some("resp-partial"));
        assert_eq!(metadata.actual_model.as_deref(), Some("actual-model"));
        assert_eq!(
            (
                metadata.usage.input,
                metadata.usage.output,
                metadata.usage.total,
                metadata.usage.cached,
                metadata.usage.reasoning
            ),
            (Some(7), Some(3), Some(10), Some(2), Some(1))
        );
        assert_eq!(metadata.usage.raw.as_ref(), response(status).get("usage"));
    }
}

#[test]
fn incomplete_responses_sse_is_terminal_and_partial_at_every_network_split() {
    let prefix = format!(
        "event: response.created\ndata: {}\n\n",
        json!({"type":"response.created","sequence_number":0,
            "response":{"id":"resp-partial","status":"in_progress","usage":{"input_tokens":7,"output_tokens":0,"total_tokens":7}}})
    );
    let terminal = format!(
        "event: response.incomplete\ndata: {}\n\n",
        json!({"type":"response.incomplete","sequence_number":1,"response":response("incomplete")})
    );
    let source = format!("{prefix}{terminal}");
    for split in 0..=source.len() {
        let mut decoder = decoder(Operation::Responses);
        let first = decoder
            .stream(Bytes::copy_from_slice(&source.as_bytes()[..split]))
            .unwrap();
        let last = decoder
            .stream(Bytes::copy_from_slice(&source.as_bytes()[split..]))
            .unwrap();
        assert_eq!(
            [first.bytes.as_ref(), last.bytes.as_ref()].concat(),
            source.as_bytes()
        );
        assert!(last.terminal);
        assert!(decoder.finish_stream().unwrap().is_empty());
        let metadata = decoder.metadata();
        assert!(metadata.partial);
        assert!(!metadata.failed);
        assert_eq!(metadata.usage.total, Some(10));
        assert_eq!(
            metadata.usage.raw.as_ref(),
            response("incomplete").get("usage")
        );
        assert!(decoder.stream(Bytes::from(terminal.clone())).is_err());
    }
}
