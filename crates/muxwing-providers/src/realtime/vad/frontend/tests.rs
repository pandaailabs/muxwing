use super::*;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};

const FRAME_SAMPLES: usize = 512;
const TEST_BUFFER_BYTES: usize = 256 * 1024;

#[derive(Default)]
struct Trace {
    frames: Vec<Vec<f32>>,
    calls: usize,
    resets: usize,
}

struct Detector {
    trace: Arc<Mutex<Trace>>,
    fail_next: Arc<AtomicBool>,
    history: f32,
    format: VadFormat,
}

impl VadSession for Detector {
    fn format(&self) -> VadFormat {
        self.format
    }

    fn score(&mut self, samples: &[f32]) -> Result<f32, AdapterError> {
        assert_eq!(samples.len(), self.format.frame_samples);
        assert!(samples.iter().all(|sample| (-1.0..=1.0).contains(sample)));
        let mut trace = self.trace.lock().unwrap();
        trace.calls += 1;
        trace.frames.push(samples.to_vec());
        if self.fail_next.swap(false, Ordering::Relaxed) {
            return Err(AdapterError::UpstreamUnavailable);
        }
        let energy = samples.iter().map(|sample| sample.abs()).sum::<f32>() / samples.len() as f32;
        self.history = (self.history + energy) / 2.0;
        Ok(self.history)
    }

    fn reset(&mut self) -> Result<(), AdapterError> {
        self.history = 0.0;
        self.trace.lock().unwrap().resets += 1;
        Ok(())
    }
}

fn detector(trace: Arc<Mutex<Trace>>) -> Box<dyn VadSession> {
    Box::new(Detector {
        trace,
        fail_next: Arc::new(AtomicBool::new(false)),
        history: 0.0,
        format: VadFormat {
            sample_rate: DETECTOR_SAMPLE_RATE,
            frame_samples: FRAME_SAMPLES,
        },
    })
}

fn stream(rate: u32) -> (PcmVadStream, Arc<Mutex<Trace>>) {
    let trace = Arc::new(Mutex::new(Trace::default()));
    (
        PcmVadStream::new(detector(trace.clone()), rate, TEST_BUFFER_BYTES).unwrap(),
        trace,
    )
}

fn pcm(samples: usize) -> Bytes {
    let mut output = Vec::with_capacity(samples * PCM_SAMPLE_BYTES);
    for index in 0..samples {
        let value = ((index * 43) % 65536) as i32 - 32768;
        output.extend_from_slice(&(value as i16).to_le_bytes());
    }
    output.into()
}

fn collect(stream: &mut PcmVadStream, input: Bytes, sizes: &[usize]) -> Vec<ScoredPcm> {
    let mut result = Vec::new();
    let mut offset = 0;
    for size in sizes.iter().cycle() {
        if offset == input.len() {
            break;
        }
        let end = (offset + size).min(input.len());
        result.extend(stream.push(input.slice(offset..end)).unwrap());
        offset = end;
    }
    result.extend(stream.finish().unwrap());
    result
}

fn original(scored: &[ScoredPcm]) -> Bytes {
    scored
        .iter()
        .flat_map(|frame| frame.pcm.iter().copied())
        .collect::<Vec<u8>>()
        .into()
}

fn assert_equivalent(left: &[ScoredPcm], right: &[ScoredPcm]) {
    assert_eq!(left.len(), right.len());
    for (left, right) in left.iter().zip(right) {
        assert_eq!(left.pcm, right.pcm);
        assert_eq!(left.probability, right.probability);
    }
}

#[test]
fn chunk_boundaries_do_not_change_detection_or_original_pcm() {
    for rate in [DETECTOR_SAMPLE_RATE, REALTIME_SAMPLE_RATE] {
        let input = pcm(20_111);
        let (mut whole, whole_trace) = stream(rate);
        let expected = collect(&mut whole, input.clone(), &[input.len()]);
        assert_eq!(original(&expected), input);
        for sizes in [&[2usize][..], &[6, 502, 54, 768, 30][..], &[4096, 2048][..]] {
            let (mut chunked, chunked_trace) = stream(rate);
            let actual = collect(&mut chunked, input.clone(), sizes);
            assert_equivalent(&actual, &expected);
            assert_eq!(original(&actual), input);
            assert_eq!(
                chunked_trace.lock().unwrap().frames,
                whole_trace.lock().unwrap().frames
            );
        }
    }
}

#[test]
fn flush_covers_sample_rounding_boundaries_and_never_emits_padding() {
    for rate in [DETECTOR_SAMPLE_RATE, REALTIME_SAMPLE_RATE] {
        let source_frame = FRAME_SAMPLES * rate as usize / DETECTOR_SAMPLE_RATE as usize;
        for samples in [
            1,
            2,
            3,
            source_frame - 1,
            source_frame,
            source_frame + 1,
            source_frame * 2 - 1,
            source_frame * 2,
            source_frame * 2 + 1,
        ] {
            let input = pcm(samples);
            let (mut vad, trace) = stream(rate);
            let frames = collect(&mut vad, input.clone(), &[2, 6, 24]);
            assert_eq!(original(&frames), input);
            assert_eq!(frames.len(), samples.div_ceil(source_frame));
            assert!(frames.iter().all(|frame| !frame.pcm.is_empty()));
            assert!(vad.finish().unwrap().is_empty());
            assert_eq!(trace.lock().unwrap().frames.len(), frames.len());
        }
    }
    let (mut vad, trace) = stream(DETECTOR_SAMPLE_RATE);
    let input: Bytes = [1000i16, -1000, i16::MAX, i16::MIN]
        .into_iter()
        .flat_map(i16::to_le_bytes)
        .collect::<Vec<_>>()
        .into();
    assert!(vad.push(input.clone()).unwrap().is_empty());
    let result = vad.finish().unwrap();
    assert_eq!(original(&result), input);
    let recorded = trace.lock().unwrap();
    let frame = &recorded.frames[0];
    assert_eq!(
        &frame[..4],
        &[
            1000.0 / PCM_SCALE,
            -1000.0 / PCM_SCALE,
            32767.0 / PCM_SCALE,
            -1.0
        ]
    );
    assert!(frame[4..].iter().all(|sample| *sample == 0.0));
}

#[test]
fn sinc_delay_is_removed_from_the_detection_sample_clock() {
    let source_frame =
        FRAME_SAMPLES * REALTIME_SAMPLE_RATE as usize / DETECTOR_SAMPLE_RATE as usize;
    let impulse_sample = 192usize;
    let mut input = vec![0u8; source_frame * 2 * PCM_SAMPLE_BYTES];
    input[impulse_sample * PCM_SAMPLE_BYTES..(impulse_sample + 1) * PCM_SAMPLE_BYTES]
        .copy_from_slice(&i16::MAX.to_le_bytes());
    let input = Bytes::from(input);
    let (mut vad, trace) = stream(REALTIME_SAMPLE_RATE);
    let scored = collect(&mut vad, input.clone(), &[input.len()]);
    assert_eq!(original(&scored), input);
    assert_eq!(scored.len(), 2);
    assert!(
        scored
            .iter()
            .all(|frame| frame.pcm.len() == source_frame * PCM_SAMPLE_BYTES)
    );
    let trace = trace.lock().unwrap();
    let peak = trace.frames[0]
        .iter()
        .enumerate()
        .max_by(|(_, left), (_, right)| left.abs().total_cmp(&right.abs()))
        .unwrap()
        .0;
    let expected = impulse_sample * DETECTOR_SAMPLE_RATE as usize / REALTIME_SAMPLE_RATE as usize;
    // output_delay is reported as an integer; the sinc phase can retain a fraction.
    assert!(
        peak.abs_diff(expected) <= 1,
        "peak={peak}, expected={expected}"
    );
}

#[test]
fn finish_allows_more_audio_and_reset_discards_partial_audio_and_model_history() {
    for rate in [DETECTOR_SAMPLE_RATE, REALTIME_SAMPLE_RATE] {
        let first = pcm(199);
        let second = pcm(4097);
        let (mut vad, trace) = stream(rate);
        let first_result = collect(&mut vad, first.clone(), &[12]);
        assert_eq!(original(&first_result), first);
        let first_frame_count = trace.lock().unwrap().frames.len();
        let continued = collect(&mut vad, second.clone(), &[8, 1000]);
        assert_eq!(original(&continued), second);
        assert_eq!(trace.lock().unwrap().resets, 0);
        let (mut fresh, fresh_trace) = stream(rate);
        let expected = collect(&mut fresh, second.clone(), &[second.len()]);
        assert_eq!(
            &trace.lock().unwrap().frames[first_frame_count..],
            fresh_trace.lock().unwrap().frames
        );
        assert!(continued[0].probability > expected[0].probability);
        // Leave both PCM and filter lookahead pending, then clear them.
        let _ = vad.push(pcm(1000)).unwrap();
        vad.reset().unwrap();
        let cleared = collect(&mut vad, second.clone(), &[14, 600]);
        assert_equivalent(&cleared, &expected);
        assert_eq!(original(&cleared), second);
        assert_eq!(trace.lock().unwrap().resets, 1);
    }
}

#[test]
fn invalid_appends_and_budget_rejections_do_not_consume_audio() {
    let trace = Arc::new(Mutex::new(Trace::default()));
    let mut vad = PcmVadStream::new(detector(trace.clone()), DETECTOR_SAMPLE_RATE, 2048).unwrap();
    let prefix = pcm(100);
    assert!(vad.push(prefix.clone()).unwrap().is_empty());
    assert!(matches!(
        vad.push(Bytes::from_static(&[1])),
        Err(AdapterError::InvalidRequest)
    ));
    assert!(matches!(
        vad.push(pcm(1100)),
        Err(AdapterError::InvalidRequest)
    ));
    assert_eq!(trace.lock().unwrap().calls, 0);
    let suffix = pcm(412);
    let scored = vad.push(suffix.clone()).unwrap();
    assert_eq!(
        original(&scored),
        [prefix.as_ref(), suffix.as_ref()].concat()
    );
    assert!(vad.finish().unwrap().is_empty());
    assert_eq!(trace.lock().unwrap().calls, 1);
    assert!(vad.push(Bytes::new()).unwrap().is_empty());
}

#[test]
fn constructor_rejects_unsupported_formats_and_budgets_that_cannot_make_progress() {
    for rate in [8000, 44100, 48000] {
        assert!(matches!(
            PcmVadStream::new(
                detector(Arc::new(Mutex::new(Trace::default()))),
                rate,
                TEST_BUFFER_BYTES
            ),
            Err(AdapterError::UnsupportedParameter(_))
        ));
    }
    for (rate, budget) in [
        (DETECTOR_SAMPLE_RATE, FRAME_SAMPLES * PCM_SAMPLE_BYTES - 1),
        (REALTIME_SAMPLE_RATE, FRAME_SAMPLES * PCM_SAMPLE_BYTES * 2),
    ] {
        assert!(matches!(
            PcmVadStream::new(
                detector(Arc::new(Mutex::new(Trace::default()))),
                rate,
                budget
            ),
            Err(AdapterError::InvalidRequest)
        ));
    }
    let wrong_detector = Detector {
        trace: Arc::new(Mutex::new(Trace::default())),
        fail_next: Arc::new(AtomicBool::new(false)),
        history: 0.0,
        format: VadFormat {
            sample_rate: 8000,
            frame_samples: FRAME_SAMPLES,
        },
    };
    assert!(matches!(
        PcmVadStream::new(
            Box::new(wrong_detector),
            DETECTOR_SAMPLE_RATE,
            TEST_BUFFER_BYTES
        ),
        Err(AdapterError::UnsupportedParameter(_))
    ));
}

#[test]
fn processing_failure_requires_explicit_reset() {
    let trace = Arc::new(Mutex::new(Trace::default()));
    let fail_next = Arc::new(AtomicBool::new(true));
    let mut vad = PcmVadStream::new(
        Box::new(Detector {
            trace: trace.clone(),
            fail_next,
            history: 0.0,
            format: VadFormat {
                sample_rate: DETECTOR_SAMPLE_RATE,
                frame_samples: FRAME_SAMPLES,
            },
        }),
        REALTIME_SAMPLE_RATE,
        TEST_BUFFER_BYTES,
    )
    .unwrap();
    let input = pcm(4097);
    assert!(vad.push(input.clone()).is_err());
    assert!(vad.push(input.clone()).is_err());
    assert!(vad.finish().is_err());
    assert_eq!(trace.lock().unwrap().calls, 1);
    vad.reset().unwrap();
    let result = collect(&mut vad, input.clone(), &[input.len()]);
    assert_eq!(original(&result), input);
}
