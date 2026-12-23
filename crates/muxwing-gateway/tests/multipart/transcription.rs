use super::form;
use muxwing_gateway::request::multipart::transcription::decode;
use serde_json::{Value, json};

#[tokio::test]
async fn audio_metadata_arrays_nested_fields_and_numeric_prompt_survive_decoding() {
    let body = form(&[
        ("model", None, b"asr"),
        ("file", Some("recording.wav"), b"\0\xffaudio"),
        ("prompt", None, b"123"),
        ("temperature", None, b"0.2"),
        ("stream", None, b"false"),
        ("response_format", None, b"verbose_json"),
        ("timestamp_granularities[]", None, b"word"),
        ("timestamp_granularities[]", None, b"segment"),
        ("chunking_strategy[type]", None, b"server_vad"),
        ("chunking_strategy[threshold]", None, b"0.3"),
        ("chunking_strategy[prefix_padding_ms]", None, b"250"),
        ("native[diarize]", None, b"true"),
        ("native[labels][]", None, b"a"),
        ("native[labels][]", None, b"b"),
    ]);
    let request = decode(body, "fixture", 8192).await.unwrap();
    let fields: Value = serde_json::to_value(&request.fields).unwrap();
    assert_eq!(fields["prompt"], "123");
    assert_eq!(fields["temperature"], 0.2);
    assert_eq!(
        fields["timestamp_granularities"],
        json!(["word", "segment"])
    );
    assert_eq!(
        fields["chunking_strategy"],
        json!({"type":"server_vad","threshold":0.3,"prefix_padding_ms":250})
    );
    assert_eq!(
        fields["native"],
        json!({"diarize":"true","labels":["a","b"]})
    );
    let file = request.uploads.audio().unwrap();
    assert_eq!(file.bytes.as_ref(), b"\0\xffaudio");
    assert_eq!(file.filename, "recording.wav");
    assert_eq!(file.content_type, "application/octet-stream");
    assert!(
        serde_json::to_value(&request)
            .unwrap()
            .get("uploads")
            .is_none()
    );
}

#[tokio::test]
async fn duplicate_conflicting_missing_invalid_and_excessively_nested_parts_fail() {
    for extra in [
        vec![("file", Some("duplicate.wav"), b"data".as_slice())],
        vec![("temperature", None, b"NaN".as_slice())],
        vec![("temperature", None, b"2".as_slice())],
        vec![("language", None, b"english".as_slice())],
        vec![("model", None, b"duplicate".as_slice())],
        vec![("bad", Some("other.wav"), b"data".as_slice())],
        vec![
            ("native", None, b"value".as_slice()),
            ("native[a]", None, b"b".as_slice()),
        ],
        vec![
            ("keywords[]", None, b"a".as_slice()),
            ("keywords", None, b"b".as_slice()),
        ],
        vec![("chunking_strategy[type]", None, b"invalid".as_slice())],
        vec![("timestamp_granularities[]", None, b"word".as_slice())],
        vec![("known_speaker_names[]", None, b"speaker".as_slice())],
        vec![("a[][]", None, b"value".as_slice())],
        vec![("a[b]bad", None, b"value".as_slice())],
    ] {
        let mut parts = vec![
            ("model", None, b"asr".as_slice()),
            ("file", Some("audio.wav"), b"data".as_slice()),
        ];
        parts.extend(extra);
        assert!(decode(form(&parts), "fixture", 8192).await.is_err());
    }
    let deep = format!("a{}", "[x]".repeat(128));
    let body = form(&[
        ("model", None, b"asr"),
        ("file", Some("a.wav"), b"data"),
        (&deep, None, b"x"),
    ]);
    assert!(decode(body, "fixture", 8192).await.is_err());
    for parts in [
        vec![("model", None, b"asr".as_slice())],
        vec![
            ("model", None, b"asr".as_slice()),
            ("file", None, b"audio".as_slice()),
        ],
        vec![
            ("model", None, b"asr".as_slice()),
            ("file", Some("a.wav"), b"".as_slice()),
        ],
    ] {
        assert!(decode(form(&parts), "fixture", 8192).await.is_err());
    }
    let body = form(&[
        ("model", None, b"asr"),
        ("file", Some("a.wav"), b"data"),
        ("stream", None, b"null"),
    ]);
    assert_eq!(
        decode(body.clone(), "fixture", 10)
            .await
            .unwrap_err()
            .status,
        413
    );
    assert!(
        decode(body.slice(..body.len() - 16), "fixture", 8192)
            .await
            .is_err()
    );
    assert_eq!(decode(body, "fixture", 8192).await.unwrap().stream, None);
}
