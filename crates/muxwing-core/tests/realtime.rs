use muxwing_core::protocol::realtime::{
    AudioEncoding, AudioFormat, ClientAction, ClientEvent, TranscriptionSession,
};
use serde_json::{Value, json};

fn apply(session: &TranscriptionSession, patch: Value) -> TranscriptionSession {
    let event = ClientEvent::parse(
        &serde_json::to_vec(&json!({"type":"session.update","session":patch})).unwrap(),
    )
    .unwrap();
    let ClientAction::SessionUpdate { session: patch, .. } = event.action else {
        panic!("wrong event");
    };
    session.updated(&patch).unwrap()
}

#[test]
fn omitted_fields_preserve_configuration_and_null_clears_only_selected_fields() {
    let initial = TranscriptionSession::new("sess_test".into(), 1);
    assert!(initial.model().is_none());
    let active = apply(
        &initial,
        json!({"type":"transcription","audio":{"input":{
            "transcription":{"model":"asr-alias","language":"zh","prompt":"test"},
            "turn_detection":{"type":"server_vad","threshold":0.6},
            "noise_reduction":{"type":"near_field"}
        }},"include":["item.input_audio_transcription.logprobs"]}),
    );
    let updated = apply(
        &active,
        json!({"type":"transcription","audio":{"input":{
            "transcription":{"language":"en","prompt":""},"turn_detection":null
        }},"include":[]}),
    );
    assert_eq!(updated.model(), Some("asr-alias"));
    let value = serde_json::to_value(&updated).unwrap();
    assert_eq!(value["audio"]["input"]["transcription"]["language"], "en");
    assert_eq!(value["audio"]["input"]["transcription"]["prompt"], "");
    assert!(value["audio"]["input"]["turn_detection"].is_null());
    assert_eq!(
        value["audio"]["input"]["noise_reduction"]["type"],
        "near_field"
    );
    assert_eq!(value["include"], json!([]));
    assert!(active.config.audio.input.turn_detection.is_some());
    let disabled = apply(
        &updated,
        json!({"type":"transcription","audio":{"input":{"transcription":null}}}),
    );
    assert!(disabled.model().is_none());
}

#[test]
fn invalid_update_never_changes_active_session_and_extensions_are_preserved() {
    let active = apply(
        &TranscriptionSession::new("sess_test".into(), 1),
        json!({"type":"transcription","vendor":{"a":1},"audio":{"native_audio":true,"input":{
            "native_input":3,"transcription":{"model":"asr","native_transcription":"value"}
        }}}),
    );
    let before = serde_json::to_value(&active).unwrap();
    assert_eq!(before["vendor"], json!({"a":1}));
    assert_eq!(before["audio"]["native_audio"], true);
    assert_eq!(before["audio"]["input"]["native_input"], 3);
    assert_eq!(
        before["audio"]["input"]["transcription"]["native_transcription"],
        "value"
    );
    for patch in [
        json!({"type":"transcription","audio":null}),
        json!({"type":"transcription","audio":{"input":null}}),
        json!({"type":"transcription","audio":{"input":{"format":null}}}),
        json!({"type":"transcription","audio":{"input":{"format":{"type":"audio/pcm","rate":16000}}}}),
        json!({"type":"transcription","audio":{"input":{"transcription":{"model":null}}}}),
        json!({"type":"transcription","audio":{"input":{"transcription":{"model":" "}}}}),
        json!({"type":"transcription","include":null}),
        json!({"type":"transcription","id":"spoofed"}),
        json!({"type":"transcription","object":"spoofed"}),
        json!({"type":"transcription","expires_at":1}),
    ] {
        assert!(
            active
                .updated(&serde_json::from_value(patch).unwrap())
                .is_err()
        );
        assert_eq!(serde_json::to_value(&active).unwrap(), before);
    }
}

#[test]
fn unsupported_realtime_routing_is_rejected_instead_of_ignored() {
    for event in [
        json!({"type":"session.update","session":{"type":"transcription"},"muxwing":{"routing":{"labels":{"kind":"x"}}}}),
        json!({"type":"session.update","session":{"type":"transcription","muxwing":{"routing":null}}}),
        json!({"type":"input_audio_buffer.commit","muxwing":{"routing":{}}}),
    ] {
        assert!(matches!(
            ClientEvent::parse(&serde_json::to_vec(&event).unwrap()),
            Err(muxwing_core::providers::AdapterError::UnsupportedParameter(
                _
            ))
        ));
    }
}

#[test]
fn client_events_round_trip_unknown_fields_and_enforce_event_id_contract() {
    for event in [
        json!({"type":"session.update","event_id":"client_1","session":{"type":"transcription"},"vendor":true}),
        json!({"type":"input_audio_buffer.append","audio":"YQ==","event_id":"client_2","vendor":2}),
        json!({"type":"input_audio_buffer.commit","event_id":"client_3"}),
        json!({"type":"input_audio_buffer.clear"}),
    ] {
        let parsed = ClientEvent::parse(&serde_json::to_vec(&event).unwrap()).unwrap();
        assert_eq!(serde_json::to_value(parsed).unwrap(), event);
    }
    for (length, valid) in [(512, true), (513, false)] {
        let event = json!({"type":"input_audio_buffer.commit","event_id":"中".repeat(length)});
        assert_eq!(
            ClientEvent::parse(&serde_json::to_vec(&event).unwrap()).is_ok(),
            valid
        );
    }
    for event in [
        json!({"type":"input_audio_buffer.append"}),
        json!({"type":"input_audio_buffer.append","audio":5}),
        json!({"type":"session.update","session":{}}),
        json!({"type":"response.create"}),
    ] {
        assert!(ClientEvent::parse(&serde_json::to_vec(&event).unwrap()).is_err());
    }
}

#[test]
fn raw_audio_duration_is_exact_and_pcm_requires_complete_samples() {
    let pcm = AudioFormat::default();
    assert_eq!(pcm.duration_seconds(48_000).unwrap(), 1.0);
    assert_eq!(pcm.duration_seconds(12_000).unwrap(), 0.25);
    assert!(pcm.duration_seconds(3).is_err());
    for encoding in [AudioEncoding::Pcmu, AudioEncoding::Pcma] {
        let mut format = AudioFormat {
            encoding,
            rate: None,
            extensions: Default::default(),
        };
        assert_eq!(format.duration_seconds(2000).unwrap(), 0.25);
        format.rate = Some(24_000);
        assert!(format.validate().is_err());
    }
}
