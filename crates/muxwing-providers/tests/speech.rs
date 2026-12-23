use bytes::Bytes;
use http::HeaderMap;
use muxwing_config::credentials::LocalCredentials;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    domain::ProviderKind,
    protocol::speech::AudioFormat,
    providers::{
        AdapterContext, AdapterResolver, OpenAiRequest, Operation, ProviderAdapter, ResponseMode,
    },
};
use muxwing_providers::{
    registry::{ProviderRegistry, register_builtin},
    speech::CompatibleSpeechAdapter,
};
use serde_json::json;
use std::sync::Arc;

fn request(format: AudioFormat) -> OpenAiRequest {
    serde_json::from_value(json!({
        "model":"speech-alias", "input":"hello", "voice":{"id":"voice-custom"},
        "response_format":format, "instructions":"Speak calmly", "speed":1.2
    }))
    .unwrap()
}

#[test]
fn speech_is_registered_only_for_providers_with_an_implemented_audio_adapter() {
    let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
    register_builtin(&mut registry).unwrap();
    assert!(
        registry
            .resolve(ProviderKind::OpenAi, Operation::Speech)
            .is_some()
    );
    for provider in [
        ProviderKind::OpenRouter,
        ProviderKind::Dashscope,
        ProviderKind::Xai,
        ProviderKind::Byteplus,
    ] {
        assert!(registry.resolve(provider, Operation::Speech).is_none());
    }
}

#[test]
fn compatible_speech_preserves_request_fields_and_changes_only_the_model() {
    let url = "https://example.com/v1".parse().unwrap();
    let credential = Secret::parse("test-key", &SecretRef::Env("TEST".into())).unwrap();
    let source = r#"{"model":"speech-alias","input":"hello","voice":{"id":"voice-custom"},"instructions":"Speak calmly","speed":1.2,"future":{"number":123456789012345678901234567890}}"#;
    let request: OpenAiRequest = serde_json::from_str(source).unwrap();
    let prepared = CompatibleSpeechAdapter
        .prepare(
            AdapterContext {
                base_url: &url,
                credential: &credential,
                upstream_model: "tts-1",
                account_options: &Default::default(),
            },
            &request,
        )
        .unwrap();
    assert_eq!(prepared.path, "/v1/audio/speech");
    assert_eq!(prepared.headers["authorization"], "Bearer test-key");
    assert!(prepared.headers["authorization"].is_sensitive());
    assert_eq!(prepared.headers["accept"], "application/octet-stream");
    let mut outgoing: OpenAiRequest =
        serde_json::from_slice(prepared.body.as_bytes().unwrap()).unwrap();
    assert_eq!(outgoing.model, "tts-1");
    outgoing.model = request.model.clone();
    assert_eq!(
        serde_json::to_string(&outgoing).unwrap(),
        serde_json::to_string(&request).unwrap()
    );
}

#[test]
fn every_audio_format_validates_media_type_and_forwards_arbitrary_network_splits() {
    for format in [
        AudioFormat::Mp3,
        AudioFormat::Opus,
        AudioFormat::Aac,
        AudioFormat::Flac,
        AudioFormat::Wav,
        AudioFormat::Pcm,
    ] {
        let request = request(format);
        for split in 0..=6 {
            let mut decoder = CompatibleSpeechAdapter.response_decoder(&request, 1);
            let mut headers = HeaderMap::new();
            headers.insert("content-type", format.content_type().parse().unwrap());
            assert!(
                matches!(decoder.mode(&headers).unwrap(), ResponseMode::AudioStream(actual) if actual == format)
            );
            for mime in ["application/json", "text/event-stream", "text/html"] {
                headers.insert("content-type", mime.parse().unwrap());
                assert!(decoder.mode(&headers).is_err());
            }
            headers.insert(
                "content-type",
                "Application/Octet-Stream; charset=binary".parse().unwrap(),
            );
            assert!(decoder.mode(&headers).is_ok());
            let bytes = Bytes::from_static(&[0, 1, 2, 3, 4, 5]);
            let first = decoder.stream(bytes.slice(..split)).unwrap();
            let second = decoder.stream(bytes.slice(split..)).unwrap();
            assert_eq!(first.has_output, split != 0);
            assert_eq!(second.has_output, split != 6);
            assert!(!first.terminal && !second.terminal);
            assert_eq!(
                [first.bytes.as_ref(), second.bytes.as_ref()].concat(),
                bytes
            );
            assert!(decoder.finish_stream().unwrap().is_empty());
            assert!(decoder.stream(Bytes::from_static(b"more")).is_err());
            assert!(decoder.finish_stream().is_err());
            assert!(decoder.metadata().usage.total.is_none());
        }
    }
}

#[test]
fn empty_audio_and_incomplete_pcm_samples_are_errors() {
    let mut empty = CompatibleSpeechAdapter.response_decoder(&request(AudioFormat::Mp3), 4096);
    assert!(empty.finish_stream().is_err());
    let mut odd_pcm = CompatibleSpeechAdapter.response_decoder(&request(AudioFormat::Pcm), 4096);
    odd_pcm.stream(Bytes::from_static(&[0, 1, 2])).unwrap();
    assert!(odd_pcm.finish_stream().is_err());
}

#[test]
fn unsupported_sse_and_invalid_parameters_fail_before_sending_audio_requests() {
    let url = "https://example.com/v1".parse().unwrap();
    let credential = Secret::parse("test-key", &SecretRef::Env("TEST".into())).unwrap();
    for (field, value) in [
        ("stream_format", json!("sse")),
        ("stream", json!(true)),
        ("speed", json!(4.1)),
        ("voice", json!("")),
        ("voice", json!({"id":""})),
    ] {
        let mut value_request = serde_json::to_value(request(AudioFormat::Pcm)).unwrap();
        value_request[field] = value;
        let request = serde_json::from_value(value_request).unwrap();
        assert!(
            CompatibleSpeechAdapter
                .prepare(
                    AdapterContext {
                        base_url: &url,
                        credential: &credential,
                        upstream_model: "tts-1",
                        account_options: &Default::default(),
                    },
                    &request
                )
                .is_err()
        );
    }
}
