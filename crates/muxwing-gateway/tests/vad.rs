use bytes::Bytes;
use muxwing_core::{
    protocol::realtime::ResolvedServerVad,
    providers::{
        AdapterError,
        realtime::vad::{
            VadEngineKind, VadFactory, VadFormat, VadSession,
            turn::{Boundary, TurnAction},
        },
    },
};
use muxwing_gateway::vad::{VadPipeline, VadPipelineOptions};
use muxwing_providers::realtime::vad::VadRegistry;
use std::sync::Arc;
use tokio::sync::Semaphore;

#[path = "vad/cancellation.rs"]
mod cancellation;

struct Factory {
    invalid: bool,
}
struct Detector {
    invalid: bool,
}
impl VadFactory for Factory {
    fn create(&self) -> Result<Box<dyn VadSession>, AdapterError> {
        Ok(Box::new(Detector {
            invalid: self.invalid,
        }))
    }
}
impl VadSession for Detector {
    fn format(&self) -> VadFormat {
        VadFormat {
            sample_rate: 16000,
            frame_samples: 512,
        }
    }
    fn score(&mut self, samples: &[f32]) -> Result<f32, AdapterError> {
        Ok(if self.invalid {
            f32::NAN
        } else if samples.iter().any(|value| *value > 0.2) {
            0.9
        } else {
            0.1
        })
    }
    fn reset(&mut self) -> Result<(), AdapterError> {
        Ok(())
    }
}

fn pipeline(invalid: bool, max_turns: usize) -> VadPipeline {
    let mut registry = VadRegistry::default();
    registry
        .register(VadEngineKind::Silero, Arc::new(Factory { invalid }))
        .unwrap();
    VadPipeline::new(
        registry.audio(VadEngineKind::Silero).unwrap(),
        ResolvedServerVad {
            threshold: 0.5,
            prefix_padding_ms: 32,
            silence_duration_ms: 32,
        },
        VadPipelineOptions {
            source_sample_rate: 16000,
            start_sample: 0,
            max_buffer_bytes: 8192,
            max_turns,
        },
        Arc::new(Semaphore::new(2)),
    )
    .unwrap()
}
fn pcm(value: i16, samples: usize) -> Bytes {
    Bytes::from(
        (0..samples)
            .flat_map(|_| value.to_le_bytes())
            .collect::<Vec<_>>(),
    )
}
fn audio(actions: &[TurnAction]) -> Vec<u8> {
    actions
        .iter()
        .filter_map(|action| match action {
            TurnAction::Audio { pcm, .. } => Some(pcm.as_ref()),
            _ => None,
        })
        .flatten()
        .copied()
        .collect()
}
fn boundaries(actions: &[TurnAction]) -> Vec<&TurnAction> {
    actions
        .iter()
        .filter(|action| !matches!(action, TurnAction::Audio { .. }))
        .collect()
}

#[tokio::test]
async fn actual_frontend_worker_and_controller_preserve_audio_across_arbitrary_append_chunks() {
    let mut original = pcm(0, 512).to_vec();
    original.extend(pcm(10000, 1024));
    original.extend(pcm(0, 1024));
    let mut whole = pipeline(false, 8);
    let mut expected = whole.push(Bytes::copy_from_slice(&original)).await.unwrap();
    expected.extend(whole.flush_audio().await.unwrap());
    assert_eq!(audio(&expected), original[..4096]);
    assert_eq!(
        boundaries(&expected),
        [
            &TurnAction::Started {
                turn: 0,
                start_sample: 0,
                speech_started: true
            },
            &TurnAction::Finished {
                turn: 0,
                end_sample: 2048,
                boundary: Boundary::Silence,
                commit_audio: true
            },
        ]
    );
    for samples_per_append in [1, 37, 255, 513, 1800] {
        let mut stream = pipeline(false, 8);
        let mut actual = Vec::new();
        for chunk in original.chunks(samples_per_append * 2) {
            actual.extend(stream.push(Bytes::copy_from_slice(chunk)).await.unwrap());
        }
        actual.extend(stream.flush_audio().await.unwrap());
        assert_eq!(audio(&actual), audio(&expected));
        assert_eq!(boundaries(&actual), boundaries(&expected));
        assert_eq!(stream.source_cursor(), 2560);
        assert_eq!(stream.milliseconds(2048).unwrap(), 128);
    }
}

#[tokio::test]
async fn manual_commit_requires_real_tail_audio_and_preserves_ongoing_speech() {
    let mut stream = pipeline(false, 8);
    assert!(stream.push(pcm(10000, 37)).await.unwrap().is_empty());
    assert!(matches!(
        stream.commit_turn(),
        Err(AdapterError::InvalidEvent)
    ));
    let first = stream.flush_audio().await.unwrap();
    assert_eq!(audio(&first), pcm(10000, 37));
    assert_eq!(
        boundaries(&first),
        [&TurnAction::Started {
            turn: 0,
            start_sample: 0,
            speech_started: true
        }]
    );
    assert_eq!(
        stream.commit_turn().unwrap(),
        vec![TurnAction::Finished {
            turn: 0,
            end_sample: 37,
            boundary: Boundary::Manual,
            commit_audio: true,
        }]
    );
    assert!(stream.commit_turn().is_err());
    stream.push(pcm(10000, 37)).await.unwrap();
    let next = stream.flush_audio().await.unwrap();
    assert_eq!(audio(&next), pcm(10000, 37));
    assert_eq!(
        boundaries(&next),
        [&TurnAction::Started {
            turn: 1,
            start_sample: 37,
            speech_started: false
        }]
    );
    assert_eq!(stream.source_cursor(), 74);
}

#[tokio::test]
async fn clear_discards_unclassified_audio_without_rewinding_the_session_clock() {
    let mut stream = pipeline(false, 8);
    stream.push(pcm(10000, 37)).await.unwrap();
    stream.clear().await.unwrap();
    assert!(stream.flush_audio().await.unwrap().is_empty());
    let next = stream.push(pcm(10000, 512)).await.unwrap();
    assert_eq!(audio(&next), pcm(10000, 512));
    assert_eq!(
        boundaries(&next),
        [&TurnAction::Started {
            turn: 0,
            start_sample: 37,
            speech_started: true
        }]
    );
    assert_eq!(stream.source_cursor(), 549);
}

#[tokio::test]
async fn malformed_appends_are_recoverable_and_do_not_change_the_audio_clock() {
    let mut stream = pipeline(false, 8);
    for invalid in [
        Bytes::new(),
        Bytes::from_static(&[1]),
        Bytes::from(vec![0; 8194]),
    ] {
        assert!(stream.push(invalid).await.is_err());
        assert_eq!(stream.source_cursor(), 0);
    }
    let next = stream.push(pcm(10000, 512)).await.unwrap();
    assert_eq!(audio(&next), pcm(10000, 512));
    assert_eq!(stream.source_cursor(), 512);
}

#[tokio::test]
async fn aggregate_buffer_rejection_keeps_the_previous_partial_frame_recoverable() {
    let mut stream = pipeline(false, 8);
    stream.push(pcm(10000, 37)).await.unwrap();
    assert!(matches!(
        stream.push(pcm(0, 4096)).await,
        Err(AdapterError::UnsupportedParameter(_))
    ));
    assert_eq!(stream.source_cursor(), 37);
    let continued = stream.push(pcm(10000, 475)).await.unwrap();
    assert_eq!(audio(&continued), pcm(10000, 512));
    assert_eq!(stream.source_cursor(), 512);
}

#[tokio::test]
async fn quiet_audio_can_be_manually_committed_without_a_speech_started_event() {
    let mut stream = pipeline(false, 8);
    assert!(stream.push(pcm(0, 1536)).await.unwrap().is_empty());
    assert!(stream.flush_audio().await.unwrap().is_empty());
    let committed = stream.commit_turn().unwrap();
    assert_eq!(audio(&committed), pcm(0, 1536));
    assert_eq!(
        boundaries(&committed),
        [
            &TurnAction::Started {
                turn: 0,
                start_sample: 0,
                speech_started: false
            },
            &TurnAction::Finished {
                turn: 0,
                end_sample: 1536,
                boundary: Boundary::Manual,
                commit_audio: true
            },
        ]
    );
    assert!(stream.commit_turn().is_err());
    let next = stream.push(pcm(10000, 512)).await.unwrap();
    assert_eq!(
        boundaries(&next),
        [&TurnAction::Started {
            turn: 1,
            start_sample: 1536,
            speech_started: true
        }]
    );
}

#[tokio::test]
async fn quiet_audio_budget_is_recoverable_by_committing_the_original_buffer() {
    let mut stream = pipeline(false, 8);
    assert!(stream.push(pcm(0, 4096)).await.unwrap().is_empty());
    assert!(matches!(
        stream.push(pcm(10000, 512)).await,
        Err(AdapterError::UnsupportedParameter(_))
    ));
    assert_eq!(stream.source_cursor(), 4096);
    assert_eq!(audio(&stream.commit_turn().unwrap()), pcm(0, 4096));
    let next = stream.push(pcm(10000, 512)).await.unwrap();
    assert_eq!(audio(&next), pcm(10000, 512));
    assert_eq!(stream.source_cursor(), 4608);
}

#[tokio::test]
async fn invalid_detector_results_and_exhausted_turn_limits_terminate_the_pipeline() {
    let mut invalid = pipeline(true, 8);
    assert!(invalid.push(pcm(10000, 512)).await.is_err());
    assert!(matches!(
        invalid.clear().await,
        Err(AdapterError::UpstreamUnavailable)
    ));
    let mut limited = pipeline(false, 1);
    limited.push(pcm(10000, 512)).await.unwrap();
    limited.push(pcm(0, 512)).await.unwrap();
    assert!(matches!(
        limited.push(pcm(10000, 512)).await,
        Err(AdapterError::UnsupportedParameter(_))
    ));
    assert!(matches!(
        limited.flush_audio().await,
        Err(AdapterError::UpstreamUnavailable)
    ));
}
