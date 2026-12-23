//! Voice activity scoring is independent of model loading and audio segmentation.
use crate::providers::AdapterError;
use bytes::Bytes;
use serde::{Deserialize, Serialize};

pub mod turn;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum VadEngineKind {
    Silero,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VadFormat {
    pub sample_rate: u32,
    pub frame_samples: usize,
}

/// One session owns its model's recurrent state. Input is mono PCM in [-1, 1].
pub trait VadSession: Send {
    fn format(&self) -> VadFormat;
    /// Return the probability of speech for exactly one frame in `format()`.
    fn score(&mut self, samples: &[f32]) -> Result<f32, AdapterError>;
    fn reset(&mut self) -> Result<(), AdapterError>;
}

/// Shared model resources create isolated inference state for each audio session.
pub trait VadFactory: Send + Sync {
    fn create(&self) -> Result<Box<dyn VadSession>, AdapterError>;
}

/// A score accompanies a contiguous interval of the unchanged source PCM.
pub struct ScoredPcm {
    pub pcm: Bytes,
    pub probability: f32,
}

/// Synchronous audio preparation and scoring; callers must provide CPU offload.
pub trait VadAudioSession: Send {
    fn push(&mut self, pcm: Bytes) -> Result<Vec<ScoredPcm>, AdapterError>;
    /// Score the remaining source audio without adding synthetic audio to the output.
    fn finish(&mut self) -> Result<Vec<ScoredPcm>, AdapterError>;
    fn reset(&mut self) -> Result<(), AdapterError>;
}

/// Combines a scoring backend with its resampling and source-audio buffers.
pub trait VadAudioFactory: Send + Sync {
    fn create_stream(
        &self,
        source_sample_rate: u32,
        max_buffer_bytes: usize,
    ) -> Result<Box<dyn VadAudioSession>, AdapterError>;
}
