use muxwing_core::{
    protocol::realtime::{
        ClientAction, ClientEvent, ServerEvent, ServerEventKind, ServerVadConfiguration,
        TranscriptionSession, TurnDetection,
    },
    providers::{AdapterError, realtime::VadEngineKind},
};
use serde_json::{Value, json};

fn detection(value: Value) -> TurnDetection {
    serde_json::from_value(value).unwrap()
}

fn update(detection: Value) -> ClientEvent {
    ClientEvent::parse(
        &serde_json::to_vec(&json!({"type":"session.update","session":{
            "type":"transcription","audio":{"input":{"turn_detection":detection}}
        }}))
        .unwrap(),
    )
    .unwrap()
}

#[test]
fn native_transcription_resolves_protocol_defaults_without_rewriting_wire_configuration() {
    let omitted = json!({"type":"server_vad"});
    let configured = detection(omitted.clone());
    let resolved = configured.resolve_transcription().unwrap();
    assert_eq!(resolved.threshold, 0.5);
    assert_eq!(resolved.prefix_padding_ms, 300);
    assert_eq!(resolved.silence_duration_ms, 500);
    assert_eq!(serde_json::to_value(&configured).unwrap(), omitted);

    for threshold in [0.0, 0.6, 1.0] {
        let wire = json!({"type":"server_vad","threshold":threshold,
            "prefix_padding_ms":0,"silence_duration_ms":0,
            "create_response":false,"interrupt_response":false});
        let configured = detection(wire.clone());
        let resolved = configured.resolve_transcription().unwrap();
        assert_eq!(f64::from(resolved.threshold), f64::from(threshold as f32));
        assert_eq!(resolved.prefix_padding_ms, 0);
        assert_eq!(resolved.silence_duration_ms, 0);
        assert_eq!(serde_json::to_value(&configured).unwrap(), wire);
    }
    // Duration caps belong to runtime buffer/session budgets, not the wire protocol.
    let configured = detection(json!({"type":"server_vad",
        "prefix_padding_ms":u64::MAX,"silence_duration_ms":u64::MAX}));
    let resolved = configured.resolve_transcription().unwrap();
    assert_eq!(resolved.prefix_padding_ms, u64::MAX);
    assert_eq!(resolved.silence_duration_ms, u64::MAX);
}

#[test]
fn vad_ranges_are_checked_before_installing_a_session_update() {
    for threshold in [-0.000_001, 1.000_000_001, 2.0] {
        let configured = detection(json!({"type":"server_vad","threshold":threshold}));
        assert!(configured.validate().is_err());
        assert!(configured.resolve_transcription().is_err());
        let active = TranscriptionSession::new("sess_vad".into(), 1);
        let ClientAction::SessionUpdate { session, .. } =
            update(serde_json::to_value(configured).unwrap()).action
        else {
            panic!("wrong event");
        };
        assert!(active.updated(&session).is_err());
        assert!(active.config.audio.input.turn_detection.is_none());
    }
    for threshold in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert!(
            ServerVadConfiguration {
                threshold: Some(threshold),
                ..Default::default()
            }
            .validate()
            .is_err()
        );
    }
    for (timeout, valid) in [
        (0, false),
        (4999, false),
        (5000, true),
        (30_000, true),
        (30_001, false),
    ] {
        let configured = detection(json!({"type":"server_vad","idle_timeout_ms":timeout}));
        assert_eq!(configured.validate().is_ok(), valid);
        // Idle timeouts trigger generation; native transcription cannot implement them.
        assert!(configured.resolve_transcription().is_err());
    }
}

#[test]
fn null_disables_turn_detection_but_cannot_replace_nonnullable_options() {
    for (kind, names) in [
        (
            "server_vad",
            vec![
                "threshold",
                "prefix_padding_ms",
                "silence_duration_ms",
                "create_response",
                "interrupt_response",
            ],
        ),
        (
            "semantic_vad",
            vec!["eagerness", "create_response", "interrupt_response"],
        ),
    ] {
        for name in names {
            let mut wire = json!({"type":kind});
            wire[name] = Value::Null;
            assert!(serde_json::from_value::<TurnDetection>(wire).is_err());
        }
    }
    assert!(
        detection(json!({"type":"server_vad","idle_timeout_ms":null}))
            .resolve_transcription()
            .is_ok()
    );

    let active = TranscriptionSession::new("sess_vad".into(), 1);
    let ClientAction::SessionUpdate { session, .. } = update(json!({"type":"server_vad"})).action
    else {
        panic!("wrong event");
    };
    let active = active.updated(&session).unwrap();
    let omitted =
        ClientEvent::parse(br#"{"type":"session.update","session":{"type":"transcription"}}"#)
            .unwrap();
    let ClientAction::SessionUpdate { session, .. } = omitted.action else {
        panic!("wrong event");
    };
    assert!(
        active
            .updated(&session)
            .unwrap()
            .config
            .audio
            .input
            .turn_detection
            .is_some()
    );
    let ClientAction::SessionUpdate { session, .. } = update(Value::Null).action else {
        panic!("wrong event");
    };
    assert!(
        active
            .updated(&session)
            .unwrap()
            .config
            .audio
            .input
            .turn_detection
            .is_none()
    );
    assert!(active.config.audio.input.turn_detection.is_some());
}

#[test]
fn compatible_parameters_round_trip_but_native_unsupported_semantics_are_explicit() {
    for wire in [
        json!({"type":"server_vad","threshold":0.6,"vendor":{"enabled":true}}),
        json!({"type":"server_vad","create_response":true}),
        json!({"type":"server_vad","interrupt_response":true}),
        json!({"type":"semantic_vad","eagerness":"low","vendor":[1,2]}),
        json!({"type":"semantic_vad","eagerness":"medium"}),
        json!({"type":"semantic_vad","eagerness":"high"}),
        json!({"type":"semantic_vad","eagerness":"auto"}),
    ] {
        let configured = detection(wire.clone());
        configured.validate().unwrap();
        assert_eq!(serde_json::to_value(&configured).unwrap(), wire);
        assert!(matches!(
            configured.resolve_transcription(),
            Err(AdapterError::UnsupportedParameter(_))
        ));
    }
    for wire in [
        json!({"type":"unknown"}),
        json!({"type":"semantic_vad","eagerness":"instant"}),
        json!({"type":"server_vad","threshold":"0.5"}),
        json!({"type":"server_vad","prefix_padding_ms":-1}),
        json!({"type":"server_vad","silence_duration_ms":1.5}),
        json!({"type":"server_vad","idle_timeout_ms":true}),
        json!({"type":"server_vad","create_response":"false"}),
    ] {
        assert!(serde_json::from_value::<TurnDetection>(wire).is_err());
    }
}

#[test]
fn speech_events_use_session_audio_offsets_and_the_same_item_identity() {
    let started = serde_json::to_value(ServerEvent {
        event_id: "event_started".into(),
        event: ServerEventKind::SpeechStarted {
            audio_start_ms: 700,
            item_id: "item_vad".into(),
        },
    })
    .unwrap();
    let stopped = serde_json::to_value(ServerEvent {
        event_id: "event_stopped".into(),
        event: ServerEventKind::SpeechStopped {
            audio_end_ms: 2200,
            item_id: "item_vad".into(),
        },
    })
    .unwrap();
    assert_eq!(
        started,
        json!({"event_id":"event_started","type":"input_audio_buffer.speech_started","audio_start_ms":700,"item_id":"item_vad"})
    );
    assert_eq!(
        stopped,
        json!({"event_id":"event_stopped","type":"input_audio_buffer.speech_stopped","audio_end_ms":2200,"item_id":"item_vad"})
    );
    assert_eq!(
        serde_json::to_value(VadEngineKind::Silero).unwrap(),
        "silero"
    );
    assert!(serde_json::from_value::<VadEngineKind>(json!("unknown")).is_err());
}
