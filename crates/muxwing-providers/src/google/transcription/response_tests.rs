use super::super::{cleanup::Lease, http::Auxiliary, storage::StagedObject};
use super::*;
use muxwing_core::credentials::{Secret, SecretRef};
use serde_json::{Value, json};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

const OP: &str = "projects/test/locations/us/operations/one";
const URI: &str = "gs://test-bucket/input";

fn plan(format: TranscriptionFormat) -> Plan {
    Plan {
        format,
        input_duration: Some(2.0),
        diarize: format == TranscriptionFormat::DiarizedJson,
        native: Default::default(),
    }
}

fn decoder() -> TranscriptionResponse {
    let (sender, _) = tokio::sync::mpsc::channel(1);
    TranscriptionResponse {
        prepared: Some(PreparedResponse {
            lease: Lease {
                object: StagedObject {
                    uri: URI.into(),
                    delete_url: "http://127.0.0.1/never-delete".parse().unwrap(),
                },
                operation: None,
                terminal: false,
                http: Auxiliary {
                    client: reqwest::Client::new(),
                    credential: Arc::new(
                        Secret::parse("test", &SecretRef::Inline("test".into())).unwrap(),
                    ),
                    deadline: Instant::now() + Duration::from_secs(1),
                    max_response_bytes: 8192,
                },
                timeout: Duration::from_secs(1),
                poll_interval: Duration::from_millis(100),
                cleanup: sender,
            },
            plan: plan(TranscriptionFormat::Json),
            base_url: "http://127.0.0.1/v2".parse().unwrap(),
            project: "test".into(),
            location: "us".into(),
        }),
        metadata: Default::default(),
    }
}

fn completed() -> Value {
    json!({"name":OP,"done":true,"response":{
        "@type":"type.googleapis.com/google.cloud.speech.v2.BatchRecognizeResponse",
        "totalBilledDuration":"3s","results":{URI:{"inlineResult":{"transcript":{"results":[]}}}}
    }})
}

#[test]
fn native_operation_identity_and_envelope_are_checked_before_delivering_success() {
    for invalid in [
        json!({}),
        json!({"name":"projects/other/locations/us/operations/one"}),
        json!({"name":"projects/test/locations/eu/operations/one"}),
        json!({"name":"projects/test/locations/us/operations/../one"}),
        json!({"name":OP,"response":{"@type":"type.googleapis.com/google.cloud.speech.v2.BatchRecognizeResponse"}}),
        json!({"name":OP,"done":true}),
    ] {
        assert!(
            decoder()
                .decode_buffered(invalid.to_string().into())
                .is_err(),
            "{invalid}"
        );
    }
    let mut decoder = decoder();
    assert!(matches!(
        decoder
            .decode_buffered(json!({"name":OP}).to_string().into())
            .unwrap(),
        DecodedResponse::Pending
    ));
    assert_eq!(decoder.metadata().response_id.as_deref(), Some(OP));
    let mut changed = completed();
    changed["name"] = json!("projects/test/locations/us/operations/two");
    assert!(decoder.decode_buffered(changed.to_string().into()).is_err());
    assert_eq!(decoder.metadata().response_id.as_deref(), Some(OP));
    let result: Value = serde_json::from_slice(
        &decoder
            .decode_buffered(completed().to_string().into())
            .unwrap()
            .into_json()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(result["text"], "");
    assert_eq!(
        decoder.metadata().usage.raw,
        Some(json!({"totalBilledDuration":"3s"}))
    );
    assert!(decoder.metadata().usage.total.is_none());
}

#[test]
fn wrong_type_wrong_object_and_per_file_failure_do_not_become_empty_transcripts() {
    let mut variants = Vec::new();
    let mut value = completed();
    value["response"]["@type"] = json!("type.googleapis.com/other.Response");
    variants.push(value);
    let mut value = completed();
    value["response"]["results"] = json!({"gs://other/object":{"inlineResult":{"transcript":{}}}});
    variants.push(value);
    let mut value = completed();
    value["response"]["results"][URI] = json!({"error":{"code":13,"message":"recognition failed"}});
    variants.push(value);
    let mut value = completed();
    value["response"]["results"][URI] = json!({"inlineResult":{}});
    variants.push(value);
    let mut value = completed();
    value["response"]["totalBilledDuration"] = json!("-1s");
    variants.push(value);
    for value in variants {
        assert!(
            decoder().decode_buffered(value.to_string().into()).is_err(),
            "{value}"
        );
    }
}

#[test]
fn final_diarization_words_replace_earlier_speaker_assignments_and_keep_punctuation() {
    let value: InlineResult = serde_json::from_value(json!({"transcript":{"results":[
        {"languageCode":"en-US","alternatives":[{"transcript":"Hello,","words":[{"word":"Hello","startOffset":"0s","endOffset":"0.5s","speakerLabel":"old"}]}]},
        {"languageCode":"en-US","alternatives":[{"transcript":"world!","words":[
            {"word":"Hello","startOffset":"0s","endOffset":"0.5s","speakerLabel":"1"},
            {"word":"world","startOffset":"0.6s","endOffset":"1s","speakerLabel":"2"}
        ]}]}
    ]}})).unwrap();
    let result: Value = serde_json::from_slice(
        &normalize(&value, &plan(TranscriptionFormat::DiarizedJson))
            .unwrap()
            .into_json()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(result["text"], "Hello,\nworld!");
    assert_eq!(result["segments"].as_array().unwrap().len(), 2);
    assert_eq!(result["segments"][0]["speaker"], "1");
    assert_eq!(result["segments"][0]["text"], "Hello,\n");
    assert_eq!(result["segments"][1]["text"], "world!");
    assert_eq!(result["duration"], 2.0);
}

#[test]
fn invalid_word_timing_and_missing_requested_captions_are_rejected() {
    for word in [
        json!({"word":"Hello","startOffset":"0s"}),
        json!({"word":"Hello","startOffset":"-1s","endOffset":"1s"}),
        json!({"word":"Hello","startOffset":"1s","endOffset":"0.5s"}),
        json!({"word":"different","startOffset":"0s","endOffset":"1s"}),
    ] {
        let value: InlineResult = serde_json::from_value(json!({"transcript":{"results":[{"alternatives":[{"transcript":"Hello","words":[word]}]}]}})).unwrap();
        assert!(normalize(&value, &plan(TranscriptionFormat::DiarizedJson)).is_err());
    }
    let value: InlineResult = serde_json::from_value(
        json!({"transcript":{"results":[{"alternatives":[{"transcript":"Hello"}]}]}}),
    )
    .unwrap();
    for format in [TranscriptionFormat::Srt, TranscriptionFormat::Vtt] {
        assert!(normalize(&value, &plan(format)).is_err());
    }
}

#[test]
fn omitted_google_zero_start_offset_is_valid_in_timestamped_formats() {
    // Captured Speech v2 output omits startOffset on the first word at time zero.
    let value: InlineResult = serde_json::from_value(json!({"transcript":{"results":[{
        "languageCode":"en-US", "alternatives":[{"transcript":"The gateway", "words":[
            {"endOffset":"0.080s","word":"The","speakerLabel":"1"},
            {"startOffset":"0.080s","endOffset":"0.440s","word":"gateway","speakerLabel":"1"}
        ]}]
    }]}}))
    .unwrap();
    for format in [
        TranscriptionFormat::VerboseJson,
        TranscriptionFormat::DiarizedJson,
    ] {
        let result: Value = serde_json::from_slice(
            &normalize(&value, &plan(format))
                .unwrap()
                .into_json()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(result["text"], "The gateway");
        if format == TranscriptionFormat::VerboseJson {
            assert_eq!(result["words"][0]["start"], 0.0);
            assert_eq!(result["words"][0]["end"], 0.08);
        } else {
            assert_eq!(result["segments"][0]["start"], 0.0);
            assert_eq!(result["segments"][0]["end"], 0.44);
        }
    }
}

#[test]
fn silence_keeps_known_input_duration_without_inventing_words_or_language() {
    let silent: InlineResult =
        serde_json::from_value(json!({"transcript":{"results":[]}})).unwrap();
    for format in [
        TranscriptionFormat::Json,
        TranscriptionFormat::VerboseJson,
        TranscriptionFormat::DiarizedJson,
    ] {
        let result: Value = serde_json::from_slice(
            &normalize(&silent, &plan(format))
                .unwrap()
                .into_json()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(result["text"], "");
        assert_eq!(result["usage"]["seconds"], 2.0);
        if format == TranscriptionFormat::VerboseJson {
            assert_eq!(result["language"], "unknown");
            assert_eq!(result["words"], json!([]));
        }
        if format == TranscriptionFormat::DiarizedJson {
            assert_eq!(result["segments"], json!([]));
        }
    }
}
