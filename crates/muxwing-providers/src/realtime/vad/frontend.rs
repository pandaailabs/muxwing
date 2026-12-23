//! Stream PCM to a detector without changing the original audio sent to ASR.
//! Loading and inference belong on the application's bounded CPU workers.
use audioadapter_buffers::direct::InterleavedSlice;
use bytes::{Bytes, BytesMut};
use muxwing_core::providers::{
    AdapterError,
    realtime::vad::{ScoredPcm, VadAudioSession, VadFormat, VadSession},
};
use rubato::{
    Async, FixedAsync, Indexing, Resampler, SincInterpolationParameters, SincInterpolationType,
    WindowFunction,
};
use std::collections::VecDeque;

const PCM_SAMPLE_BYTES: usize = size_of::<i16>();
const DETECTOR_SAMPLE_RATE: u32 = 16_000;
const REALTIME_SAMPLE_RATE: u32 = 24_000;
const MONO_CHANNELS: usize = 1;
const PCM_SCALE: f32 = 32768.0;
const SINC_FILTER_SAMPLES: usize = 128;
const SINC_OVERSAMPLING: usize = 256;

/// `max_buffer_bytes` bounds accepted, not yet emitted original PCM. Fixed-size
/// resampling and detector scratch buffers are additional, independent resources.
pub struct PcmVadStream {
    detector: Box<dyn VadSession>,
    format: VadFormat,
    source_sample_rate: u32,
    max_buffer_bytes: usize,
    pcm: BytesMut,
    source_offset: usize,
    accepted_samples: u64,
    scored_samples: u64,
    emitted_samples: u64,
    resampled_samples: u64,
    delay_remaining: usize,
    resampler: Option<Async<f32>>,
    resampling_input: Vec<f32>,
    resampling_output: Vec<f32>,
    detection: VecDeque<f32>,
    frame: Vec<f32>,
    failed: bool,
}

impl PcmVadStream {
    pub fn new(
        detector: Box<dyn VadSession>,
        source_sample_rate: u32,
        max_buffer_bytes: usize,
    ) -> Result<Self, AdapterError> {
        let format = detector.format();
        if !matches!(
            source_sample_rate,
            DETECTOR_SAMPLE_RATE | REALTIME_SAMPLE_RATE
        ) {
            return Err(AdapterError::UnsupportedParameter(
                "VAD supports mono PCM16 at 16000 or 24000 Hz",
            ));
        }
        if format.sample_rate != DETECTOR_SAMPLE_RATE || format.frame_samples == 0 {
            return Err(AdapterError::UnsupportedParameter(
                "VAD requires a detector with a 16000 Hz frame format",
            ));
        }
        let source_frame_samples = format
            .frame_samples
            .checked_mul(source_sample_rate as usize)
            .ok_or(AdapterError::InvalidRequest)?
            .div_ceil(format.sample_rate as usize);
        let source_frame_bytes = source_frame_samples
            .checked_mul(PCM_SAMPLE_BYTES)
            .ok_or(AdapterError::InvalidRequest)?;
        if max_buffer_bytes < source_frame_bytes {
            return Err(AdapterError::InvalidRequest);
        }
        let resampler = if source_sample_rate == DETECTOR_SAMPLE_RATE {
            None
        } else {
            let parameters =
                SincInterpolationParameters::new(SINC_FILTER_SAMPLES, WindowFunction::Blackman2)
                    .oversampling_factor(SINC_OVERSAMPLING)
                    .interpolation(SincInterpolationType::Quadratic);
            Some(
                Async::new_sinc(
                    f64::from(format.sample_rate) / f64::from(source_sample_rate),
                    1.0,
                    &parameters,
                    format.frame_samples,
                    MONO_CHANNELS,
                    FixedAsync::Output,
                )
                .map_err(processing_error)?,
            )
        };
        let (input_frames, output_frames, delay) = resampler.as_ref().map_or((0, 0, 0), |r| {
            (
                r.input_frames_max(),
                r.output_frames_max(),
                r.output_delay(),
            )
        });
        if resampler.is_some() {
            // Retain a scored frame plus filter lookahead until its PCM is emitted.
            let warmup_bytes = source_frame_bytes
                .checked_mul(delay.div_ceil(format.frame_samples))
                .ok_or(AdapterError::InvalidRequest)?;
            let minimum = input_frames
                .checked_mul(PCM_SAMPLE_BYTES)
                .and_then(|bytes| bytes.checked_add(warmup_bytes))
                .ok_or(AdapterError::InvalidRequest)?;
            if max_buffer_bytes < minimum {
                return Err(AdapterError::InvalidRequest);
            }
        }
        Ok(Self {
            detector,
            format,
            source_sample_rate,
            max_buffer_bytes,
            pcm: BytesMut::new(),
            source_offset: 0,
            accepted_samples: 0,
            scored_samples: 0,
            emitted_samples: 0,
            resampled_samples: 0,
            delay_remaining: delay,
            resampler,
            resampling_input: vec![0.0; input_frames],
            resampling_output: vec![0.0; output_frames],
            detection: VecDeque::with_capacity(format.frame_samples),
            frame: vec![0.0; format.frame_samples],
            failed: false,
        })
    }

    /// An invalid or oversized append is rejected before consuming any audio.
    /// Processing errors require `reset()` before further input can be accepted.
    pub fn push(&mut self, pcm: Bytes) -> Result<Vec<ScoredPcm>, AdapterError> {
        self.ensure_healthy()?;
        if !pcm.len().is_multiple_of(PCM_SAMPLE_BYTES)
            || self
                .pcm
                .len()
                .checked_add(pcm.len())
                .is_none_or(|bytes| bytes > self.max_buffer_bytes)
        {
            return Err(AdapterError::InvalidRequest);
        }
        let accepted = self
            .accepted_samples
            .checked_add((pcm.len() / PCM_SAMPLE_BYTES) as u64)
            .ok_or(AdapterError::InvalidRequest)?;
        if pcm.is_empty() {
            return Ok(Vec::new());
        }
        self.pcm.extend_from_slice(&pcm);
        self.accepted_samples = accepted;
        let result = self.process_buffered(false);
        self.failed = result.is_err();
        result
    }

    /// Flush a segment. Zero padding is only passed to the detector; emitted PCM
    /// contains exactly the received samples. Model history survives this boundary.
    /// Subsequent appends start a new resampling segment without losing original PCM.
    pub fn finish(&mut self) -> Result<Vec<ScoredPcm>, AdapterError> {
        self.ensure_healthy()?;
        if self.pcm.is_empty() {
            self.clear_segment();
            return Ok(Vec::new());
        }
        let result = self.process_buffered(true);
        if result.is_ok() {
            self.clear_segment();
        } else {
            self.failed = true;
        }
        result
    }

    pub fn reset(&mut self) -> Result<(), AdapterError> {
        self.clear_segment();
        let result = self.detector.reset();
        self.failed = result.is_err();
        result
    }

    fn ensure_healthy(&self) -> Result<(), AdapterError> {
        if self.failed {
            Err(AdapterError::UpstreamUnavailable)
        } else {
            Ok(())
        }
    }

    fn process_buffered(&mut self, finishing: bool) -> Result<Vec<ScoredPcm>, AdapterError> {
        let mut scored = Vec::new();
        if self.resampler.is_none() {
            let frame_bytes = self.format.frame_samples * PCM_SAMPLE_BYTES;
            while self.pcm.len() >= frame_bytes {
                decode_pcm(&self.pcm[..frame_bytes], &mut self.frame);
                let probability = self.score_frame()?;
                scored.push(ScoredPcm {
                    pcm: self.pcm.split_to(frame_bytes).freeze(),
                    probability,
                });
            }
            if finishing && !self.pcm.is_empty() {
                self.frame.fill(0.0);
                decode_pcm(&self.pcm, &mut self.frame);
                let probability = self.score_frame()?;
                scored.push(ScoredPcm {
                    pcm: self.pcm.split().freeze(),
                    probability,
                });
            }
            return Ok(scored);
        }

        let expected_samples = (u128::from(self.accepted_samples)
            * u128::from(self.format.sample_rate))
        .div_ceil(u128::from(self.source_sample_rate)) as u64;
        loop {
            if finishing && self.resampled_samples >= expected_samples {
                break;
            }
            let needed = self
                .resampler
                .as_ref()
                .ok_or(AdapterError::InvalidResponse)?
                .input_frames_next();
            let available = (self.pcm.len() - self.source_offset) / PCM_SAMPLE_BYTES;
            if !finishing && available < needed {
                break;
            }
            let actual_input = available.min(needed);
            self.resample(actual_input, finishing.then_some(expected_samples))?;
            self.emit_detection_frames(&mut scored)?;
        }
        if finishing && !self.pcm.is_empty() {
            self.frame.fill(0.0);
            for (target, source) in self.frame.iter_mut().zip(&self.detection) {
                *target = *source;
            }
            let probability = self.score_frame()?;
            scored.push(ScoredPcm {
                pcm: self.pcm.split().freeze(),
                probability,
            });
        }
        Ok(scored)
    }

    fn resample(&mut self, actual_input: usize, limit: Option<u64>) -> Result<(), AdapterError> {
        let input_bytes = actual_input * PCM_SAMPLE_BYTES;
        decode_pcm(
            &self.pcm[self.source_offset..self.source_offset + input_bytes],
            &mut self.resampling_input[..actual_input],
        );
        let resampler = self
            .resampler
            .as_mut()
            .ok_or(AdapterError::InvalidResponse)?;
        let input = InterleavedSlice::new(
            &self.resampling_input[..actual_input],
            MONO_CHANNELS,
            actual_input,
        )
        .map_err(processing_error)?;
        let output_frames = self.resampling_output.len();
        let mut output =
            InterleavedSlice::new_mut(&mut self.resampling_output, MONO_CHANNELS, output_frames)
                .map_err(processing_error)?;
        let indexing = Indexing {
            partial_len: (actual_input < resampler.input_frames_next()).then_some(actual_input),
            ..Indexing::default()
        };
        let (_, produced) = resampler
            .process_into_buffer(&input, &mut output, Some(&indexing))
            .map_err(processing_error)?;
        if produced == 0 || produced > self.resampling_output.len() {
            return Err(AdapterError::InvalidResponse);
        }
        self.source_offset += input_bytes;
        let skipped = self.delay_remaining.min(produced);
        self.delay_remaining -= skipped;
        let valid = limit.map_or(produced - skipped, |expected| {
            (expected - self.resampled_samples).min((produced - skipped) as u64) as usize
        });
        for sample in &self.resampling_output[skipped..skipped + valid] {
            if !sample.is_finite() {
                return Err(AdapterError::InvalidResponse);
            }
            self.detection.push_back(sample.clamp(-1.0, 1.0));
        }
        self.resampled_samples = self
            .resampled_samples
            .checked_add(valid as u64)
            .ok_or(AdapterError::InvalidResponse)?;
        Ok(())
    }

    fn emit_detection_frames(&mut self, output: &mut Vec<ScoredPcm>) -> Result<(), AdapterError> {
        while self.detection.len() >= self.format.frame_samples {
            for (target, source) in self.frame.iter_mut().zip(&self.detection) {
                *target = *source;
            }
            let probability = self.score_frame()?;
            let scored_samples = self
                .scored_samples
                .checked_add(self.format.frame_samples as u64)
                .ok_or(AdapterError::InvalidResponse)?;
            // Integer sample clocks avoid accumulating rounding error over a session.
            let source_end = ((u128::from(scored_samples) * u128::from(self.source_sample_rate))
                / u128::from(self.format.sample_rate))
            .min(u128::from(self.accepted_samples)) as u64;
            let bytes = source_end
                .checked_sub(self.emitted_samples)
                .and_then(|samples| samples.checked_mul(PCM_SAMPLE_BYTES as u64))
                .and_then(|bytes| usize::try_from(bytes).ok())
                .ok_or(AdapterError::InvalidResponse)?;
            if bytes == 0 || bytes > self.pcm.len() || bytes > self.source_offset {
                return Err(AdapterError::InvalidResponse);
            }
            self.scored_samples = scored_samples;
            self.emitted_samples = source_end;
            self.source_offset -= bytes;
            self.detection.drain(..self.format.frame_samples);
            output.push(ScoredPcm {
                pcm: self.pcm.split_to(bytes).freeze(),
                probability,
            });
        }
        Ok(())
    }

    fn score_frame(&mut self) -> Result<f32, AdapterError> {
        let score = self.detector.score(&self.frame)?;
        if !score.is_finite() || !(0.0..=1.0).contains(&score) {
            return Err(AdapterError::InvalidResponse);
        }
        Ok(score)
    }

    fn clear_segment(&mut self) {
        self.pcm.clear();
        self.source_offset = 0;
        self.accepted_samples = 0;
        self.scored_samples = 0;
        self.emitted_samples = 0;
        self.resampled_samples = 0;
        if let Some(resampler) = &mut self.resampler {
            resampler.reset();
            self.delay_remaining = resampler.output_delay();
        }
        self.resampling_input.fill(0.0);
        self.resampling_output.fill(0.0);
        self.detection.clear();
        self.frame.fill(0.0);
    }
}

impl VadAudioSession for PcmVadStream {
    fn push(&mut self, pcm: Bytes) -> Result<Vec<ScoredPcm>, AdapterError> {
        Self::push(self, pcm)
    }

    fn finish(&mut self) -> Result<Vec<ScoredPcm>, AdapterError> {
        Self::finish(self)
    }

    fn reset(&mut self) -> Result<(), AdapterError> {
        Self::reset(self)
    }
}

fn decode_pcm(pcm: &[u8], output: &mut [f32]) {
    for (target, bytes) in output.iter_mut().zip(pcm.chunks_exact(PCM_SAMPLE_BYTES)) {
        *target = f32::from(i16::from_le_bytes([bytes[0], bytes[1]])) / PCM_SCALE;
    }
}

fn processing_error(error: impl std::fmt::Display) -> AdapterError {
    tracing::warn!(%error, "VAD PCM resampling failed");
    AdapterError::UpstreamUnavailable
}

#[cfg(test)]
#[path = "frontend/tests.rs"]
mod tests;
