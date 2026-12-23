use super::{AdapterError, Extensions};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// Omission preserves the current value; JSON null explicitly clears it.
#[derive(Clone, Default)]
pub enum Patch<T> {
    #[default]
    Missing,
    Set(Option<T>),
}

impl<T> Patch<T> {
    pub fn is_missing(&self) -> bool {
        matches!(self, Self::Missing)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Patch<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Option::<T>::deserialize(deserializer).map(Self::Set)
    }
}

impl<T: Serialize> Serialize for Patch<T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Set(value) => value.serialize(serializer),
            Self::Missing => serializer.serialize_none(),
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionType {
    Transcription,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct SessionUpdate {
    #[serde(rename = "type")]
    pub kind: SessionType,
    #[serde(default, skip_serializing_if = "Patch::is_missing")]
    pub audio: Patch<AudioUpdate>,
    #[serde(default, skip_serializing_if = "Patch::is_missing")]
    pub include: Patch<Vec<String>>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct AudioUpdate {
    #[serde(default, skip_serializing_if = "Patch::is_missing")]
    pub input: Patch<InputUpdate>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct InputUpdate {
    #[serde(default, skip_serializing_if = "Patch::is_missing")]
    pub format: Patch<AudioFormat>,
    #[serde(default, skip_serializing_if = "Patch::is_missing")]
    pub transcription: Patch<TranscriptionUpdate>,
    #[serde(default, skip_serializing_if = "Patch::is_missing")]
    pub noise_reduction: Patch<NoiseReduction>,
    #[serde(default, skip_serializing_if = "Patch::is_missing")]
    pub turn_detection: Patch<TurnDetection>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Default, Deserialize, Serialize)]
pub struct TranscriptionUpdate {
    #[serde(default, skip_serializing_if = "Patch::is_missing")]
    pub model: Patch<String>,
    #[serde(default, skip_serializing_if = "Patch::is_missing")]
    pub language: Patch<String>,
    #[serde(default, skip_serializing_if = "Patch::is_missing")]
    pub prompt: Patch<String>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
pub enum AudioEncoding {
    #[serde(rename = "audio/pcm")]
    Pcm,
    #[serde(rename = "audio/pcmu")]
    Pcmu,
    #[serde(rename = "audio/pcma")]
    Pcma,
}

#[derive(Clone, Deserialize, Serialize)]
pub struct AudioFormat {
    #[serde(rename = "type")]
    pub encoding: AudioEncoding,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate: Option<u32>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

impl Default for AudioFormat {
    fn default() -> Self {
        Self {
            encoding: AudioEncoding::Pcm,
            rate: Some(Self::PCM_RATE),
            extensions: Extensions::new(),
        }
    }
}

impl AudioFormat {
    pub const PCM_RATE: u32 = 24_000;

    pub fn validate(&self) -> Result<(), AdapterError> {
        let valid = match self.encoding {
            AudioEncoding::Pcm => self.rate.is_none_or(|rate| rate == Self::PCM_RATE),
            AudioEncoding::Pcmu | AudioEncoding::Pcma => self.rate.is_none(),
        };
        valid.then_some(()).ok_or(AdapterError::InvalidRequest)
    }

    /// Exact duration of mono raw audio, not a vendor billing estimate.
    pub fn duration_seconds(&self, bytes: usize) -> Result<f64, AdapterError> {
        self.validate()?;
        match self.encoding {
            AudioEncoding::Pcm if !bytes.is_multiple_of(2) => Err(AdapterError::InvalidRequest),
            AudioEncoding::Pcm => Ok(bytes as f64 / (f64::from(Self::PCM_RATE) * 2.0)),
            AudioEncoding::Pcmu | AudioEncoding::Pcma => Ok(bytes as f64 / 8000.0),
        }
    }
}

#[derive(Clone, Deserialize, Serialize)]
pub struct NoiseReduction {
    #[serde(rename = "type")]
    pub kind: NoiseReductionType,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum NoiseReductionType {
    NearField,
    FarField,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TurnDetection {
    ServerVad(ServerVadConfiguration),
    SemanticVad(SemanticVadConfiguration),
}

/// Known optional properties are nonnullable unless the pinned contract says otherwise.
fn nonnull_option<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    T::deserialize(deserializer).map(Some)
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct ServerVadConfiguration {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nonnull_option"
    )]
    pub threshold: Option<f64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nonnull_option"
    )]
    pub prefix_padding_ms: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nonnull_option"
    )]
    pub silence_duration_ms: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nonnull_option"
    )]
    pub create_response: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nonnull_option"
    )]
    pub interrupt_response: Option<bool>,
    /// The official contract permits null to disable idle timeout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_timeout_ms: Option<u64>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct SemanticVadConfiguration {
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nonnull_option"
    )]
    pub eagerness: Option<SemanticVadEagerness>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nonnull_option"
    )]
    pub create_response: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "nonnull_option"
    )]
    pub interrupt_response: Option<bool>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SemanticVadEagerness {
    Low,
    Medium,
    High,
    Auto,
}

/// Native transcription segmentation settings after protocol defaults and validation.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ResolvedServerVad {
    pub threshold: f32,
    pub prefix_padding_ms: u64,
    pub silence_duration_ms: u64,
}

impl ServerVadConfiguration {
    pub const DEFAULT_THRESHOLD: f64 = 0.5;
    pub const DEFAULT_PREFIX_PADDING_MS: u64 = 300;
    pub const DEFAULT_SILENCE_DURATION_MS: u64 = 500;

    pub fn validate(&self) -> Result<(), AdapterError> {
        if self
            .threshold
            .is_some_and(|value| !value.is_finite() || !(0.0..=1.0).contains(&value))
            || self
                .idle_timeout_ms
                .is_some_and(|value| !(5_000..=30_000).contains(&value))
        {
            return Err(AdapterError::InvalidRequest);
        }
        // The contract specifies no maximum for prefix/silence durations.
        // Native execution must bound those buffers with the service's session budget.
        Ok(())
    }

    pub fn resolve_transcription(&self) -> Result<ResolvedServerVad, AdapterError> {
        self.validate()?;
        if !self.extensions.is_empty() {
            return Err(AdapterError::UnsupportedParameter(
                "native transcription VAD does not support these extension parameters",
            ));
        }
        if self.create_response == Some(true) || self.interrupt_response == Some(true) {
            return Err(AdapterError::UnsupportedParameter(
                "native transcription VAD cannot generate or interrupt model responses",
            ));
        }
        if self.idle_timeout_ms.is_some() {
            return Err(AdapterError::UnsupportedParameter(
                "native transcription VAD does not support response idle timeout",
            ));
        }
        Ok(ResolvedServerVad {
            threshold: self.threshold.unwrap_or(Self::DEFAULT_THRESHOLD) as f32,
            prefix_padding_ms: self
                .prefix_padding_ms
                .unwrap_or(Self::DEFAULT_PREFIX_PADDING_MS),
            silence_duration_ms: self
                .silence_duration_ms
                .unwrap_or(Self::DEFAULT_SILENCE_DURATION_MS),
        })
    }
}

impl TurnDetection {
    pub fn validate(&self) -> Result<(), AdapterError> {
        match self {
            Self::ServerVad(value) => value.validate(),
            Self::SemanticVad(_) => Ok(()),
        }
    }

    pub fn resolve_transcription(&self) -> Result<ResolvedServerVad, AdapterError> {
        match self {
            Self::ServerVad(value) => value.resolve_transcription(),
            Self::SemanticVad(_) => Err(AdapterError::UnsupportedParameter(
                "native transcription does not support semantic VAD",
            )),
        }
    }
}

#[derive(Clone, Serialize)]
pub struct TranscriptionSession {
    pub id: String,
    pub object: &'static str,
    pub expires_at: u64,
    #[serde(flatten)]
    pub config: SessionConfiguration,
}

#[derive(Clone, Serialize)]
pub struct SessionConfiguration {
    #[serde(rename = "type")]
    pub kind: SessionType,
    pub audio: AudioConfiguration,
    pub include: Vec<String>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Default, Serialize)]
pub struct AudioConfiguration {
    pub input: InputConfiguration,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Default, Serialize)]
pub struct InputConfiguration {
    pub format: AudioFormat,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transcription: Option<TranscriptionConfiguration>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub noise_reduction: Option<NoiseReduction>,
    pub turn_detection: Option<TurnDetection>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Default, Serialize)]
pub struct TranscriptionConfiguration {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt: Option<String>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

fn update_optional<T: Clone>(target: &mut Option<T>, patch: &Patch<T>) {
    if let Patch::Set(value) = patch {
        *target = value.clone();
    }
}

fn nonnullable<T>(patch: &Patch<T>) -> Result<Option<&T>, AdapterError> {
    match patch {
        Patch::Missing => Ok(None),
        Patch::Set(Some(value)) => Ok(Some(value)),
        Patch::Set(None) => Err(AdapterError::InvalidRequest),
    }
}

impl TranscriptionSession {
    pub fn new(id: String, expires_at: u64) -> Self {
        Self {
            id,
            object: "realtime.transcription_session",
            expires_at,
            config: SessionConfiguration {
                kind: SessionType::Transcription,
                audio: AudioConfiguration::default(),
                include: Vec::new(),
                extensions: Extensions::new(),
            },
        }
    }

    /// Build a candidate without mutating the active configuration. The provider
    /// must accept it before the caller installs it and emits session.updated.
    pub fn updated(&self, update: &SessionUpdate) -> Result<Self, AdapterError> {
        if ["id", "object", "expires_at"]
            .iter()
            .any(|key| update.extensions.contains_key(*key))
        {
            return Err(AdapterError::UnsupportedParameter(
                "server-owned session fields cannot be updated",
            ));
        }
        let mut next = self.clone();
        let config = &mut next.config;
        config.extensions.extend(update.extensions.clone());
        if let Some(include) = nonnullable(&update.include)? {
            config.include = include.clone();
        }
        if let Some(audio) = nonnullable(&update.audio)? {
            config.audio.extensions.extend(audio.extensions.clone());
            if let Some(input) = nonnullable(&audio.input)? {
                let target = &mut config.audio.input;
                target.extensions.extend(input.extensions.clone());
                if let Some(format) = nonnullable(&input.format)? {
                    format.validate()?;
                    target.format = format.clone();
                }
                update_optional(&mut target.noise_reduction, &input.noise_reduction);
                if let Patch::Set(Some(value)) = &input.turn_detection {
                    value.validate()?;
                }
                update_optional(&mut target.turn_detection, &input.turn_detection);
                match &input.transcription {
                    Patch::Missing => (),
                    Patch::Set(None) => target.transcription = None,
                    Patch::Set(Some(patch)) => {
                        let value = target.transcription.get_or_insert_default();
                        if let Some(model) = nonnullable(&patch.model)? {
                            if model.trim().is_empty() {
                                return Err(AdapterError::InvalidRequest);
                            }
                            value.model = Some(model.clone());
                        }
                        update_optional(&mut value.language, &patch.language);
                        update_optional(&mut value.prompt, &patch.prompt);
                        value.extensions.extend(patch.extensions.clone());
                    }
                }
            }
        }
        Ok(next)
    }

    pub fn model(&self) -> Option<&str> {
        self.config
            .audio
            .input
            .transcription
            .as_ref()?
            .model
            .as_deref()
    }
}
