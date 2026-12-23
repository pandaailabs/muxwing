use bytes::Bytes;
use muxwing_core::{
    protocol::uploads::{RequestUploads, UploadedFile},
    providers::{AdapterError, OpenAiRequest, ProviderAdapter, ResponseDecoder},
};
use muxwing_providers::transcription::CompatibleTranscriptionAdapter;
use serde_json::{Value, json};

fn decoder(format: &str) -> Box<dyn ResponseDecoder> {
    let mut request: OpenAiRequest =
        serde_json::from_value(json!({"model":"asr","response_format":format,"stream":true}))
            .unwrap();
    request.uploads = RequestUploads::Audio(UploadedFile {
        filename: "input.wav".into(),
        content_type: "audio/wav".into(),
        bytes: Bytes::from_static(b"file"),
    });
    CompatibleTranscriptionAdapter.response_decoder(&request, 8192)
}

#[test]
fn invalid_or_incomplete_transcripts_never_become_successful_json() {
    for (format, value) in [
        ("json", json!({})),
        ("json", json!({"text":3})),
        ("json", json!({"text":"", "error":{"message":"failed"}})),
        (
            "json",
            json!({"text":"", "usage":{"type":"tokens","total_tokens":0}}),
        ),
        (
            "json",
            json!({"text":"", "usage":{"type":"duration","seconds":-1}}),
        ),
        ("verbose_json", json!({"text":"", "language":"en"})),
        (
            "verbose_json",
            json!({"text":"", "duration":1,"language":"en","segments":[{"start":0,"end":1,"text":"a"}]}),
        ),
        (
            "verbose_json",
            json!({"text":"", "duration":1,"language":"en","words":[{"word":"a","start":2,"end":1}]}),
        ),
        (
            "diarized_json",
            json!({"text":"", "duration":1,"segments":[]}),
        ),
        (
            "diarized_json",
            json!({"task":"transcribe","text":"", "duration":1,"segments":[{"id":"a","start":0,"end":1,"text":"a","speaker":"A"}]}),
        ),
    ] {
        assert!(
            decoder(format)
                .decode_buffered(Bytes::from(value.to_string()))
                .is_err(),
            "{format}: {value}"
        );
    }
    // Silence can validly produce an empty transcription; no fake duration/tokens.
    let mut response = decoder("json");
    response
        .decode_buffered(Bytes::from_static(br#"{"text":""}"#))
        .unwrap();
    assert!(response.metadata().usage.total.is_none());
    assert!(
        response
            .metadata()
            .audio
            .as_ref()
            .unwrap()
            .input_duration_seconds
            .is_none()
    );
}

#[test]
fn stream_requires_typed_terminal_preserves_usage_and_rejects_late_or_mismatched_events() {
    let segment = json!({"type":"transcript.text.segment", "id":"seg_1", "start":0,"end":1,"text":"hello","speaker":"A"});
    let done = json!({"type":"transcript.text.done","text":"hello","usage":{"type":"tokens","input_tokens":2,"output_tokens":1,"total_tokens":3}});
    let mut response = decoder("diarized_json");
    let wire = format!(
        "event: transcript.text.segment\ndata: {segment}\n\nevent: transcript.text.done\ndata: {done}\n\n"
    );
    let mut output = Vec::new();
    for byte in wire.bytes() {
        output.extend_from_slice(&response.stream(Bytes::from(vec![byte])).unwrap().bytes);
    }
    assert_eq!(output, wire.as_bytes());
    response.finish_stream().unwrap();
    assert_eq!(response.metadata().usage.total, Some(3));
    assert_eq!(
        response.metadata().audio.as_ref().unwrap().input_bytes,
        Some(4)
    );
    assert!(matches!(
        response.stream(Bytes::from(format!("data: {done}\n\n"))),
        Err(AdapterError::AfterTerminal)
    ));
    for wire in [
        "data: [DONE]\n\n".to_owned(),
        "data: {\"type\":\"transcript.text.done\"}\n\n".to_owned(),
        format!("event: transcript.text.delta\ndata: {done}\n\n"),
        format!("data: {segment}\n\n"),
        "data: {\"type\":\"transcript.text.done\",\"text\":\"hi\",\"usage\":{\"type\":\"duration\",\"seconds\":1}}\n\n".to_owned(),
    ] { assert!(decoder("json").stream(Bytes::from(wire)).is_err()); }
    let mut response = decoder("json");
    response
        .stream(Bytes::from_static(
            b"data: {\"type\":\"transcript.text.delta\",\"delta\":\"hi\"}\n\n",
        ))
        .unwrap();
    assert!(matches!(
        response.finish_stream(),
        Err(AdapterError::MissingTerminal)
    ));
}

#[test]
fn duration_usage_is_preserved_without_inventing_token_counters() {
    let mut response = decoder("json");
    let value: Value =
        json!({"text":"hello","usage":{"type":"duration","seconds":1.25},"vendor":{"keep":true}});
    let bytes = Bytes::from(value.to_string());
    assert_eq!(
        response
            .decode_buffered(bytes.clone())
            .unwrap()
            .into_json()
            .unwrap(),
        bytes
    );
    assert_eq!(
        response
            .metadata()
            .audio
            .as_ref()
            .unwrap()
            .input_duration_seconds,
        Some(1.25)
    );
    assert_eq!(
        response.metadata().usage.raw.as_ref().unwrap(),
        &value["usage"]
    );
    assert!(response.metadata().usage.total.is_none());
}
