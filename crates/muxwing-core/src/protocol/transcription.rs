//! Selected vocabulary from the pinned OpenAI transcription request schema.
use crate::providers::{AdapterError, OpenAiRequest};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub mod output;

pub const FILE: &str = "file";
pub const TEMPERATURE: &str = "temperature";
pub const STREAM: &str = "stream";

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TranscriptionFormat {
    #[default]
    Json,
    Text,
    Srt,
    VerboseJson,
    Vtt,
    DiarizedJson,
}

impl TranscriptionFormat {
    pub fn is_json(self) -> bool {
        matches!(self, Self::Json | Self::VerboseJson | Self::DiarizedJson)
    }
    pub fn content_type(self) -> &'static str {
        match self {
            Self::Text => "text/plain; charset=utf-8",
            Self::Srt => "application/x-subrip; charset=utf-8",
            Self::Vtt => "text/vtt; charset=utf-8",
            Self::Json | Self::VerboseJson | Self::DiarizedJson => "application/json",
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TimestampGranularity {
    Word,
    Segment,
}

#[derive(Deserialize)]
pub struct TranscriptionParameters {
    #[serde(default)]
    pub response_format: TranscriptionFormat,
    pub language: Option<String>,
    pub languages: Option<Vec<String>>,
    pub prompt: Option<String>,
    pub temperature: Option<f64>,
    pub keywords: Option<Vec<String>>,
    pub include: Option<Vec<String>>,
    pub timestamp_granularities: Option<Vec<TimestampGranularity>>,
    pub chunking_strategy: Option<ChunkingStrategy>,
    pub known_speaker_names: Option<Vec<String>>,
    pub known_speaker_references: Option<Vec<String>>,
    #[serde(flatten)]
    pub extensions: BTreeMap<String, Value>,
}

impl TranscriptionParameters {
    pub fn parse(request: &OpenAiRequest) -> Result<Self, AdapterError> {
        let file = request
            .uploads
            .audio()
            .ok_or(AdapterError::InvalidRequest)?;
        if file.bytes.is_empty()
            || file.filename.trim().is_empty()
            || request.model.trim().is_empty()
        {
            return Err(AdapterError::InvalidRequest);
        }
        let value: Self = serde_json::from_slice(
            &serde_json::to_vec(&request.fields).map_err(|_| AdapterError::InvalidRequest)?,
        )
        .map_err(|_| AdapterError::InvalidRequest)?;
        if value
            .temperature
            .is_some_and(|value| !value.is_finite() || !(0.0..=1.0).contains(&value))
            || value
                .language
                .iter()
                .chain(value.languages.iter().flatten())
                .any(|value| {
                    value.len() != 2 || !value.bytes().all(|byte| byte.is_ascii_lowercase())
                })
            || value.languages.as_ref().is_some_and(Vec::is_empty)
            || value
                .include
                .as_ref()
                .is_some_and(|items| items.iter().any(|item| item != "logprobs"))
            || value.include.as_ref().is_some_and(|items| {
                !items.is_empty() && value.response_format != TranscriptionFormat::Json
            })
            || (value.timestamp_granularities.is_some()
                && value.response_format != TranscriptionFormat::VerboseJson)
            || value
                .known_speaker_names
                .as_ref()
                .is_some_and(|items| items.len() > 4)
            || value
                .known_speaker_references
                .as_ref()
                .is_some_and(|items| items.len() > 4)
            || value.known_speaker_names.as_ref().map(Vec::len)
                != value.known_speaker_references.as_ref().map(Vec::len)
        {
            return Err(AdapterError::InvalidRequest);
        }
        if let Some(ChunkingStrategy::Vad(vad)) = &value.chunking_strategy
            && vad
                .threshold
                .is_some_and(|threshold| !(0.0..=1.0).contains(&threshold))
        {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(value)
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
pub enum ChunkingStrategy {
    Auto(AutoChunking),
    Vad(VadConfig),
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AutoChunking {
    Auto,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VadConfig {
    #[serde(rename = "type")]
    pub kind: VadType,
    pub prefix_padding_ms: Option<u32>,
    pub silence_duration_ms: Option<u32>,
    pub threshold: Option<f64>,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VadType {
    ServerVad,
}
