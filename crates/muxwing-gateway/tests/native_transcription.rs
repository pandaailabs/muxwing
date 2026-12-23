use bytes::Bytes;
use muxwing_core::{
    protocol::realtime::{AudioFormat, ServerEvent},
    providers::{
        AdapterError,
        realtime::{
            RealtimeLimits,
            native::{NativeLimits, NativeOutput, SegmentId},
            vad::turn::{Boundary, TurnAction},
        },
    },
};
use muxwing_gateway::native_transcription::{NativeCommand, NativeObservation, NativeScheduler};
use serde_json::Value;
use std::collections::BTreeMap;

fn limits(reconnect: bool, cap: usize) -> NativeLimits {
    NativeLimits {
        max_segment_bytes: cap,
        max_connection_duration: None,
        reconnect_after_segment: reconnect,
    }
}
fn pcm(samples: usize) -> Bytes {
    Bytes::from(
        (0..samples)
            .flat_map(|value| (value as i16).to_le_bytes())
            .collect::<Vec<_>>(),
    )
}
fn start(turn: u64, sample: u64) -> TurnAction {
    TurnAction::Started {
        turn,
        start_sample: sample,
        speech_started: true,
    }
}
fn finish(turn: u64, sample: u64) -> TurnAction {
    TurnAction::Finished {
        turn,
        end_sample: sample,
        boundary: Boundary::Silence,
        commit_audio: true,
    }
}
fn drain(scheduler: &mut NativeScheduler) -> Vec<Value> {
    std::iter::from_fn(|| scheduler.pop_event())
        .map(|event| {
            serde_json::to_value(ServerEvent {
                event_id: "test-event".into(),
                event,
            })
            .unwrap()
        })
        .collect()
}

#[test]
fn single_large_append_uses_existing_audio_to_reconnect_without_waiting_for_another_client_message()
{
    for reconnect in [true, false] {
        let original = pcm(35);
        let mut scheduler =
            NativeScheduler::new(AudioFormat::default(), &RealtimeLimits::default()).unwrap();
        scheduler.connected(limits(reconnect, 21)).unwrap();
        scheduler
            .enqueue(vec![
                start(0, 0),
                TurnAction::Audio {
                    turn: 0,
                    pcm: original.clone(),
                },
                finish(0, 35),
            ])
            .unwrap();
        let mut events = drain(&mut scheduler);
        let mut delivered = Vec::new();
        let mut sizes = BTreeMap::<SegmentId, u64>::new();
        let mut connections = 1;
        while let Some(command) = scheduler.next_command().unwrap() {
            match command {
                NativeCommand::Append { segment, pcm } => {
                    assert!(pcm.len().is_multiple_of(2));
                    delivered.extend_from_slice(&pcm);
                    *sizes.entry(segment).or_default() += pcm.len() as u64;
                }
                NativeCommand::End { segment } => {
                    assert!(scheduler.next_command().unwrap().is_none());
                    scheduler
                        .observe(NativeOutput::Delta {
                            segment,
                            text: "same".into(),
                        })
                        .unwrap();
                    let observation = scheduler
                        .observe(NativeOutput::Completed {
                            segment,
                            transcript: "same ".into(),
                            input_bytes: sizes[&segment],
                        })
                        .unwrap();
                    assert_eq!(
                        matches!(observation, NativeObservation::Reconnect),
                        reconnect
                    );
                    if scheduler.needs_connection() {
                        scheduler.connected(limits(reconnect, 21)).unwrap();
                        connections += 1;
                    }
                    events.extend(drain(&mut scheduler));
                }
            }
        }
        assert_eq!(delivered, original);
        assert_eq!(
            sizes.values().copied().collect::<Vec<_>>(),
            [20, 20, 20, 10]
        );
        assert_eq!(connections, if reconnect { 4 } else { 1 });
        assert_eq!(
            events
                .iter()
                .filter(|event| event["type"] == "input_audio_buffer.committed")
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| event["type"] == "input_audio_buffer.speech_started")
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| event["type"] == "input_audio_buffer.speech_stopped")
                .count(),
            1
        );
        let completed = events
            .iter()
            .filter(|event| {
                event["type"] == "conversation.item.input_audio_transcription.completed"
            })
            .collect::<Vec<_>>();
        assert_eq!(completed.len(), 1);
        assert_eq!(completed[0]["transcript"], "same same same same ");
        assert_eq!(
            completed[0]["usage"]["seconds"].as_f64().unwrap(),
            70.0 / 48000.0
        );
        for event in &events {
            assert_eq!(event["item_id"], completed[0]["item_id"]);
        }
        assert!(scheduler.can_reconfigure());
    }
}

#[test]
fn connection_lifetime_rotation_preserves_the_public_item_and_pending_original_audio() {
    let mut scheduler =
        NativeScheduler::new(AudioFormat::default(), &RealtimeLimits::default()).unwrap();
    scheduler.connected(limits(false, 40)).unwrap();
    scheduler
        .enqueue(vec![
            start(0, 0),
            TurnAction::Audio {
                turn: 0,
                pcm: pcm(5),
            },
        ])
        .unwrap();
    let NativeCommand::Append { segment: first, .. } = scheduler.next_command().unwrap().unwrap()
    else {
        panic!("expected audio")
    };
    assert!(!scheduler.rotate_connection().unwrap());
    scheduler
        .enqueue(vec![
            TurnAction::Audio {
                turn: 0,
                pcm: pcm(5),
            },
            finish(0, 10),
        ])
        .unwrap();
    assert!(
        matches!(scheduler.next_command().unwrap(),Some(NativeCommand::End {segment}) if segment==first)
    );
    assert!(matches!(
        scheduler
            .observe(NativeOutput::Completed {
                segment: first,
                transcript: "one ".into(),
                input_bytes: 10
            })
            .unwrap(),
        NativeObservation::Reconnect
    ));
    assert!(scheduler.needs_connection());
    assert!(!scheduler.can_reconfigure());
    scheduler.connected(limits(false, 40)).unwrap();
    let NativeCommand::Append {
        segment: second,
        pcm: remaining,
    } = scheduler.next_command().unwrap().unwrap()
    else {
        panic!("expected audio")
    };
    assert_ne!(first, second);
    assert_eq!(remaining, pcm(5));
    assert!(matches!(
        scheduler.next_command().unwrap(),
        Some(NativeCommand::End { .. })
    ));
    scheduler
        .observe(NativeOutput::Completed {
            segment: second,
            transcript: "two".into(),
            input_bytes: 10,
        })
        .unwrap();
    let completed = drain(&mut scheduler)
        .into_iter()
        .find(|event| event["type"] == "conversation.item.input_audio_transcription.completed")
        .unwrap();
    assert_eq!(completed["transcript"], "one two");
}

#[test]
fn revisable_hypotheses_do_not_enter_settled_transcripts_or_standard_delta_events() {
    let mut scheduler =
        NativeScheduler::new(AudioFormat::default(), &RealtimeLimits::default()).unwrap();
    scheduler.connected(limits(false, 100)).unwrap();
    scheduler
        .enqueue(vec![
            start(0, 0),
            TurnAction::Audio {
                turn: 0,
                pcm: pcm(5),
            },
        ])
        .unwrap();
    let NativeCommand::Append { segment, .. } = scheduler.next_command().unwrap().unwrap() else {
        panic!("expected audio")
    };
    for text in ["Turn right now", "Turn left"] {
        assert!(
            matches!(scheduler.observe(NativeOutput::Hypothesis {segment,text:text.into()}).unwrap(),NativeObservation::Hypothesis {transcript,..} if transcript==text)
        );
    }
    scheduler.enqueue(vec![finish(0, 5)]).unwrap();
    scheduler.next_command().unwrap();
    scheduler
        .observe(NativeOutput::Completed {
            segment,
            transcript: "Turn left".into(),
            input_bytes: 10,
        })
        .unwrap();
    let events = drain(&mut scheduler);
    let deltas = events
        .iter()
        .filter(|event| event["type"] == "conversation.item.input_audio_transcription.delta")
        .collect::<Vec<_>>();
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0]["delta"], "Turn left");
}

#[test]
fn hypotheses_use_utf8_bytes_and_revisions_do_not_consume_the_settled_text_budget() {
    let policy = RealtimeLimits {
        max_transcript_bytes: 5,
        ..Default::default()
    };
    let mut scheduler = NativeScheduler::new(AudioFormat::default(), &policy).unwrap();
    scheduler.connected(limits(false, 100)).unwrap();
    scheduler
        .enqueue(vec![
            start(0, 0),
            TurnAction::Audio {
                turn: 0,
                pcm: pcm(5),
            },
            finish(0, 5),
        ])
        .unwrap();
    let NativeCommand::Append { segment, .. } = scheduler.next_command().unwrap().unwrap() else {
        panic!("expected audio")
    };
    scheduler.next_command().unwrap();
    for text in ["hello", "好ab", "", "hello"] {
        assert!(matches!(
            scheduler
                .observe(NativeOutput::Hypothesis {
                    segment,
                    text: text.into(),
                })
                .unwrap(),
            NativeObservation::Hypothesis { transcript, .. } if transcript == text
        ));
    }
    scheduler
        .observe(NativeOutput::Completed {
            segment,
            transcript: "final".into(),
            input_bytes: 10,
        })
        .unwrap();
    let events = drain(&mut scheduler);
    let deltas: Vec<_> = events
        .iter()
        .filter(|event| event["type"] == "conversation.item.input_audio_transcription.delta")
        .collect();
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0]["delta"], "final");
    assert_eq!(events.last().unwrap()["transcript"], "final");

    let mut scheduler = NativeScheduler::new(AudioFormat::default(), &policy).unwrap();
    scheduler.connected(limits(false, 100)).unwrap();
    scheduler
        .enqueue(vec![
            start(0, 0),
            TurnAction::Audio {
                turn: 0,
                pcm: pcm(5),
            },
        ])
        .unwrap();
    let NativeCommand::Append { segment, .. } = scheduler.next_command().unwrap().unwrap() else {
        panic!("expected audio")
    };
    assert!(matches!(
        scheduler.observe(NativeOutput::Hypothesis {
            segment,
            text: "你好".into(),
        }),
        Err(AdapterError::UnsupportedParameter(_))
    ));
    assert!(matches!(
        scheduler.next_command(),
        Err(AdapterError::UpstreamUnavailable)
    ));
}

#[test]
fn over_budget_hypothesis_preserves_queued_audio_and_cannot_complete_after_segment_rotation() {
    let policy = RealtimeLimits {
        max_transcript_bytes: 6,
        ..Default::default()
    };
    let mut scheduler = NativeScheduler::new(AudioFormat::default(), &policy).unwrap();
    scheduler.connected(limits(false, 4)).unwrap();
    scheduler
        .enqueue(vec![
            start(0, 0),
            TurnAction::Audio {
                turn: 0,
                pcm: pcm(6),
            },
            finish(0, 6),
        ])
        .unwrap();
    let NativeCommand::Append { segment: first, .. } = scheduler.next_command().unwrap().unwrap()
    else {
        panic!("expected audio")
    };
    scheduler.next_command().unwrap();
    scheduler
        .observe(NativeOutput::Completed {
            segment: first,
            transcript: "old".into(),
            input_bytes: 4,
        })
        .unwrap();
    let NativeCommand::Append {
        segment: second, ..
    } = scheduler.next_command().unwrap().unwrap()
    else {
        panic!("expected audio")
    };
    assert_ne!(first, second);
    assert_eq!(scheduler.queued_bytes(), 4);
    assert!(matches!(
        scheduler
            .observe(NativeOutput::Hypothesis {
                segment: second,
                text: "yes".into(),
            })
            .unwrap(),
        NativeObservation::Hypothesis { transcript, .. } if transcript == "yes"
    ));
    assert!(matches!(
        scheduler.observe(NativeOutput::Hypothesis {
            segment: second,
            text: "long".into(),
        }),
        Err(AdapterError::UnsupportedParameter(_))
    ));
    assert_eq!(scheduler.queued_bytes(), 4);
    assert!(matches!(
        scheduler.next_command(),
        Err(AdapterError::UpstreamUnavailable)
    ));
    assert!(matches!(
        scheduler.observe(NativeOutput::Completed {
            segment: second,
            transcript: "yes".into(),
            input_bytes: 4,
        }),
        Err(AdapterError::UpstreamUnavailable)
    ));
    let events = drain(&mut scheduler);
    assert!(
        events
            .iter()
            .all(|event| event["type"] != "conversation.item.input_audio_transcription.completed")
    );
    let deltas: String = events
        .iter()
        .filter_map(|event| event["delta"].as_str())
        .collect();
    assert_eq!(deltas, "old");
}

#[test]
fn invalid_native_final_bytes_text_or_missing_end_cannot_produce_public_success() {
    for violation in ["bytes", "prefix", "early"] {
        let mut scheduler =
            NativeScheduler::new(AudioFormat::default(), &RealtimeLimits::default()).unwrap();
        scheduler.connected(limits(false, 100)).unwrap();
        scheduler
            .enqueue(vec![
                start(0, 0),
                TurnAction::Audio {
                    turn: 0,
                    pcm: pcm(5),
                },
            ])
            .unwrap();
        let NativeCommand::Append { segment, .. } = scheduler.next_command().unwrap().unwrap()
        else {
            panic!("expected audio")
        };
        scheduler
            .observe(NativeOutput::Delta {
                segment,
                text: "settled".into(),
            })
            .unwrap();
        if violation != "early" {
            scheduler.enqueue(vec![finish(0, 5)]).unwrap();
            scheduler.next_command().unwrap();
        }
        let result = scheduler.observe(NativeOutput::Completed {
            segment,
            transcript: if violation == "prefix" {
                "different"
            } else {
                "settled"
            }
            .into(),
            input_bytes: if violation == "bytes" { 12 } else { 10 },
        });
        assert!(matches!(result, Err(AdapterError::InvalidResponse)));
        assert!(matches!(
            scheduler.next_command(),
            Err(AdapterError::UpstreamUnavailable)
        ));
        assert!(
            !drain(&mut scheduler)
                .iter()
                .any(|event| event["type"]
                    == "conversation.item.input_audio_transcription.completed")
        );
    }
}

#[test]
fn clear_preserves_a_committed_item_and_discards_only_new_uncommitted_audio() {
    let mut scheduler =
        NativeScheduler::new(AudioFormat::default(), &RealtimeLimits::default()).unwrap();
    scheduler.connected(limits(false, 100)).unwrap();
    scheduler
        .enqueue(vec![
            start(0, 0),
            TurnAction::Audio {
                turn: 0,
                pcm: pcm(5),
            },
            finish(0, 5),
            start(1, 5),
            TurnAction::Audio {
                turn: 1,
                pcm: pcm(7),
            },
        ])
        .unwrap();
    let NativeCommand::Append {
        segment,
        pcm: accepted,
    } = scheduler.next_command().unwrap().unwrap()
    else {
        panic!("expected audio")
    };
    assert_eq!(accepted, pcm(5));
    assert!(!scheduler.clear().unwrap());
    assert_eq!(scheduler.queued_bytes(), 0);
    assert!(matches!(
        scheduler.next_command().unwrap(),
        Some(NativeCommand::End { .. })
    ));
    scheduler
        .observe(NativeOutput::Completed {
            segment,
            transcript: "preserved".into(),
            input_bytes: 10,
        })
        .unwrap();
    let events = drain(&mut scheduler);
    assert_eq!(events.iter().filter(|event|event["type"]=="conversation.item.input_audio_transcription.completed").count(),1);
    assert_eq!(scheduler.next_turn(), 2);
    assert!(scheduler.can_reconfigure());
}

#[test]
fn buffer_admission_rejects_before_consuming_existing_audio_or_turn_identifiers() {
    let policy = RealtimeLimits {
        max_audio_buffer_bytes: 20,
        ..Default::default()
    };
    let mut scheduler = NativeScheduler::new(AudioFormat::default(), &policy).unwrap();
    scheduler.connected(limits(false, 20)).unwrap();
    scheduler
        .enqueue(vec![
            start(0, 0),
            TurnAction::Audio {
                turn: 0,
                pcm: pcm(5),
            },
        ])
        .unwrap();
    assert!(matches!(
        scheduler.enqueue(vec![TurnAction::Audio {
            turn: 0,
            pcm: pcm(6)
        }]),
        Err(AdapterError::UnsupportedParameter(_))
    ));
    assert_eq!(scheduler.queued_bytes(), 10);
    let NativeCommand::Append {
        segment,
        pcm: accepted,
    } = scheduler.next_command().unwrap().unwrap()
    else {
        panic!("expected audio")
    };
    assert_eq!(accepted, pcm(5));
    scheduler.enqueue(vec![finish(0, 5)]).unwrap();
    scheduler.next_command().unwrap();
    scheduler
        .observe(NativeOutput::Completed {
            segment,
            transcript: "ok".into(),
            input_bytes: 10,
        })
        .unwrap();
    assert!(
        drain(&mut scheduler)
            .iter()
            .any(|event| event["type"] == "conversation.item.input_audio_transcription.completed")
    );
}

#[test]
fn native_failure_preserves_provider_error_and_never_allows_more_audio_commands() {
    let mut scheduler =
        NativeScheduler::new(AudioFormat::default(), &RealtimeLimits::default()).unwrap();
    scheduler.connected(limits(false, 100)).unwrap();
    scheduler
        .enqueue(vec![
            start(0, 0),
            TurnAction::Audio {
                turn: 0,
                pcm: pcm(5),
            },
        ])
        .unwrap();
    scheduler.next_command().unwrap();
    let observed = scheduler
        .observe(NativeOutput::Failed {
            status: 429,
            code: "native_limit",
            message: "Native limit reached",
        })
        .unwrap();
    assert!(matches!(
        observed,
        NativeObservation::Failed {
            status: 429,
            code: "native_limit",
            ..
        }
    ));
    assert!(matches!(
        scheduler.next_command(),
        Err(AdapterError::UpstreamUnavailable)
    ));
    assert!(
        !drain(&mut scheduler)
            .iter()
            .any(|event| event["type"] == "conversation.item.input_audio_transcription.completed")
    );
}
