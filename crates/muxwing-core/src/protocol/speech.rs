//! Vocabulary from the pinned OpenAI CreateSpeechRequest schema.
use crate::providers::{AdapterError, OpenAiRequest};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub const BINARY_CONTENT_TYPE: &str = "application/octet-stream";

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum AudioFormat {
    #[default]
    Mp3,
    Opus,
    Aac,
    Flac,
    Wav,
    Pcm,
}

impl AudioFormat {
    pub fn content_type(self) -> &'static str {
        match self {
            Self::Mp3 => "audio/mpeg",
            Self::Opus => "audio/ogg",
            Self::Aac => "audio/aac",
            Self::Flac => "audio/flac",
            Self::Wav => "audio/wav",
            Self::Pcm => BINARY_CONTENT_TYPE,
        }
    }

    /// The pinned OpenAI speech operation also permits application/octet-stream.
    pub fn accepts_content_type(self, mime: &str) -> bool {
        let mime = mime.split(';').next().unwrap_or_default().trim();
        mime.eq_ignore_ascii_case(BINARY_CONTENT_TYPE)
            || mime.eq_ignore_ascii_case(self.content_type())
            || match self {
                Self::Opus => mime.eq_ignore_ascii_case("audio/opus"),
                Self::Pcm => mime.eq_ignore_ascii_case("audio/pcm"),
                Self::Wav => mime.eq_ignore_ascii_case("audio/x-wav"),
                _ => false,
            }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SpeechStreamFormat {
    #[default]
    Audio,
    Sse,
}

#[derive(Deserialize)]
#[serde(untagged)]
pub enum Voice {
    Named(String),
    Custom(CustomVoice),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CustomVoice {
    pub id: String,
}

#[derive(Deserialize)]
pub struct SpeechParameters {
    pub input: String,
    pub voice: Voice,
    pub instructions: Option<String>,
    #[serde(default)]
    pub response_format: AudioFormat,
    #[serde(default = "normal_speed")]
    pub speed: f64,
    #[serde(default)]
    pub stream_format: SpeechStreamFormat,
    /// Each adapter consumes its named extension and rejects remaining fields.
    #[serde(flatten)]
    pub extensions: BTreeMap<String, Value>,
}

fn normal_speed() -> f64 {
    1.0
}

impl SpeechParameters {
    pub fn parse(request: &OpenAiRequest) -> Result<Self, AdapterError> {
        if request.stream.is_some() || !request.uploads.is_empty() {
            return Err(AdapterError::InvalidRequest);
        }
        let parameters: Self = serde_json::from_slice(
            &serde_json::to_vec(&request.fields).map_err(|_| AdapterError::InvalidRequest)?,
        )
        .map_err(|_| AdapterError::InvalidRequest)?;
        if parameters.input.is_empty()
            || parameters.input.chars().count() > 4096
            || parameters
                .instructions
                .as_ref()
                .is_some_and(|value| value.chars().count() > 4096)
            || !parameters.speed.is_finite()
            || !(0.25..=4.0).contains(&parameters.speed)
            || match &parameters.voice {
                Voice::Named(name) => name.trim().is_empty(),
                Voice::Custom(voice) => voice.id.trim().is_empty(),
            }
        {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(parameters)
    }
}
