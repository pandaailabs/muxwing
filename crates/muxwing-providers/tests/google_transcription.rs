#![cfg(feature = "google")]
use bytes::Bytes;
use muxwing_core::{
    credentials::{Secret, SecretRef},
    protocol::uploads::{RequestUploads, UploadedFile},
    providers::{
        AdapterContext, AdapterError, AttemptPreparation, OpenAiRequest, PreparationContext,
        ProviderAdapter,
    },
};
use muxwing_providers::google::{GoogleAccountOptions, GoogleTranscriptionAdapter};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

fn account() -> Value {
    json!({"project":"test-project","transcription":{"location":"us","staging_bucket":"test-bucket","storage_endpoint":"http://127.0.0.1:9"}})
}

#[test]
fn staging_configuration_is_validated_with_the_account_snapshot() {
    let mut valid = account();
    assert!(GoogleAccountOptions::parse(valid.as_object().unwrap()).is_ok());
    valid["transcription"]["language_aliases"] = json!({"en":"en-US"});
    assert!(GoogleAccountOptions::parse(valid.as_object().unwrap()).is_ok());
    for (key, value) in [
        ("location", json!("../us")),
        ("recognizer", json!("a/b")),
        ("staging_bucket", json!("")),
        ("staging_bucket", json!("UPPERCASE")),
        ("staging_prefix", json!("muxwing/../other")),
        ("staging_prefix", json!("muxwing/")),
        ("poll_interval_ms", json!(0)),
        ("cleanup_timeout_ms", json!(0)),
        ("storage_endpoint", json!("http://user:pass@example.test")),
        (
            "storage_endpoint",
            json!("https://example.test?token=secret"),
        ),
        ("language_codes", json!([])),
        ("language_codes", json!(["en/US"])),
        ("language_aliases", json!({"english":"en-US"})),
        ("unknown", json!(true)),
    ] {
        let mut options = account();
        options["transcription"][key] = value;
        assert!(
            GoogleAccountOptions::parse(options.as_object().unwrap()).is_err(),
            "{key}"
        );
    }
}

#[tokio::test]
async fn unsupported_semantics_fail_before_upload_or_inference() {
    let adapter = GoogleTranscriptionAdapter::default();
    let options = account();
    let credential = Arc::new(Secret::parse("test", &SecretRef::Inline("test".into())).unwrap());
    let base = "http://127.0.0.1:9/v2".parse().unwrap();
    for mut fields in [
        json!({"stream":true}),
        json!({"prompt":"hint"}),
        json!({"temperature":0.2}),
        json!({"keywords":["muxwing"]}),
        json!({"include":["logprobs"]}),
        json!({"language":"en","languages":["zh"]}),
        json!({"language":"en","google":{"language_codes":["en-US"]}}),
        json!({"response_format":"diarized_json","google":{"diarize":false}}),
        json!({"response_format":"verbose_json","timestamp_granularities":["segment"]}),
        json!({"response_format":"verbose_json","timestamp_granularities":["word"]}),
        json!({"chunking_strategy":"auto"}),
        json!({"google":{"diarize":"yes"}}),
        json!({"google":{"staging_bucket":"caller-controlled-bucket"}}),
        json!({"google":{"location":"eu"}}),
        json!({"google":{"language_codes":["en/US"]}}),
        json!({"extra_field":true}),
    ] {
        fields["model"] = json!("asr");
        let mut request: OpenAiRequest = serde_json::from_value(fields.clone()).unwrap();
        request.uploads = RequestUploads::Audio(UploadedFile {
            filename: "unknown.audio".into(),
            content_type: "application/octet-stream".into(),
            bytes: Bytes::from_static(b"unknown-duration"),
        });
        let preparation = adapter.prepare_attempt(
            PreparationContext {
                caller: "fixture-caller",
                continuation_keys: None,
                target_binding: "fixture",
                adapter: AdapterContext {
                    base_url: &base,
                    credential: &credential,
                    upstream_model: "chirp_3",
                    account_options: options.as_object().unwrap(),
                },
                credential: credential.clone(),
                deadline: Instant::now() + Duration::from_secs(1),
                max_event_bytes: 8192,
                max_response_bytes: 8192,
            },
            &request,
        );
        let result = match preparation {
            AttemptPreparation::Ready(result) => result,
            AttemptPreparation::Deferred(future) => future.await,
        };
        assert!(
            matches!(
                result,
                Err(AdapterError::InvalidRequest | AdapterError::UnsupportedParameter(_))
            ),
            "{fields}"
        );
    }
}
