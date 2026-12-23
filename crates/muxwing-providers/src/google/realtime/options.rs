use super::super::transcription::options::{language_codes, segment};
use google_cloud_speech_v2::model::{
    ExplicitDecodingConfig, RecognitionConfig, RecognitionFeatures, StreamingRecognitionConfig,
    StreamingRecognitionFeatures, StreamingRecognizeRequest, explicit_decoding_config,
};
use muxwing_core::{
    protocol::realtime::{AudioEncoding, AudioFormat, TranscriptionSession},
    providers::{
        AdapterError,
        realtime::{RealtimeLimits, native::NativeLimits},
    },
};
use serde::Deserialize;
use std::{collections::BTreeMap, time::Duration};

const G711_SAMPLE_RATE: i32 = 8_000;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RealtimeOptions {
    pub location: String,
    #[serde(default = "recognizer")]
    pub recognizer: String,
    pub language_codes: Vec<String>,
    #[serde(default)]
    pub language_aliases: BTreeMap<String, String>,
    #[serde(default)]
    pub automatic_punctuation: bool,
    #[serde(default = "max_stream_seconds")]
    pub max_stream_seconds: u32,
}

fn recognizer() -> String {
    "_".into()
}
fn max_stream_seconds() -> u32 {
    240
}

impl RealtimeOptions {
    pub fn validate(&self) -> Result<(), AdapterError> {
        if !segment(&self.location)
            || !segment(&self.recognizer)
            || !language_codes(&self.language_codes)
            || !(1..=270).contains(&self.max_stream_seconds)
            || self.language_aliases.iter().any(|(key, value)| {
                key.len() != 2
                    || !key.bytes().all(|b| b.is_ascii_lowercase())
                    || !language_codes(std::slice::from_ref(value))
            })
        {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(())
    }

    pub(super) fn native_limits(
        &self,
        session: &TranscriptionSession,
        limits: &RealtimeLimits,
    ) -> Result<NativeLimits, AdapterError> {
        self.validate()?;
        let format = &session.config.audio.input.format;
        format.validate()?;
        let (bytes_per_second, sample_bytes) = match format.encoding {
            AudioEncoding::Pcm => (
                AudioFormat::PCM_RATE as usize * size_of::<i16>(),
                size_of::<i16>(),
            ),
            AudioEncoding::Pcmu | AudioEncoding::Pcma => (G711_SAMPLE_RATE as usize, 1),
        };
        let vendor_bytes = bytes_per_second
            .checked_mul(self.max_stream_seconds as usize)
            .ok_or(AdapterError::InvalidRequest)?;
        let cap = vendor_bytes.min(limits.max_audio_buffer_bytes);
        let max_segment_bytes = cap - cap % sample_bytes;
        if max_segment_bytes == 0 {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(NativeLimits {
            max_segment_bytes,
            max_connection_duration: Some(Duration::from_secs(u64::from(self.max_stream_seconds))),
            reconnect_after_segment: true,
        })
    }

    pub(super) fn request(
        &self,
        session: &TranscriptionSession,
        project: &str,
        model: &str,
    ) -> Result<StreamingRecognizeRequest, AdapterError> {
        self.validate()?;
        let config = &session.config;
        let input = &config.audio.input;
        let transcription = input
            .transcription
            .as_ref()
            .ok_or(AdapterError::InvalidRequest)?;
        if !config.include.is_empty()
            || !config.extensions.is_empty()
            || !config.audio.extensions.is_empty()
            || !input.extensions.is_empty()
            || !input.format.extensions.is_empty()
            || !transcription.extensions.is_empty()
        {
            return Err(AdapterError::UnsupportedParameter(
                "unsupported Google realtime parameter",
            ));
        }
        if input.noise_reduction.is_some() || input.turn_detection.is_some() {
            return Err(AdapterError::UnsupportedParameter(
                "Google realtime currently requires turn_detection=null and noise_reduction=null",
            ));
        }
        if transcription
            .prompt
            .as_ref()
            .is_some_and(|prompt| !prompt.is_empty())
        {
            return Err(AdapterError::UnsupportedParameter(
                "Google streaming recognition does not accept a transcription prompt",
            ));
        }
        input.format.validate()?;
        let (encoding, rate) = match input.format.encoding {
            AudioEncoding::Pcm => (
                explicit_decoding_config::AudioEncoding::Linear16,
                AudioFormat::PCM_RATE as i32,
            ),
            AudioEncoding::Pcmu => (
                explicit_decoding_config::AudioEncoding::Mulaw,
                G711_SAMPLE_RATE,
            ),
            AudioEncoding::Pcma => (
                explicit_decoding_config::AudioEncoding::Alaw,
                G711_SAMPLE_RATE,
            ),
        };
        let languages = if let Some(language) = &transcription.language {
            vec![self.language_aliases.get(language).cloned().ok_or(
                AdapterError::UnsupportedParameter(
                    "Google realtime language requires a configured BCP-47 alias",
                ),
            )?]
        } else {
            self.language_codes.clone()
        };
        Ok(StreamingRecognizeRequest::new()
            .set_recognizer(format!(
                "projects/{project}/locations/{}/recognizers/{}",
                self.location, self.recognizer
            ))
            .set_streaming_config(
                StreamingRecognitionConfig::new()
                    .set_config(
                        RecognitionConfig::new()
                            .set_model(model)
                            .set_language_codes(languages)
                            .set_explicit_decoding_config(
                                ExplicitDecodingConfig::new()
                                    .set_encoding(encoding)
                                    .set_sample_rate_hertz(rate)
                                    .set_audio_channel_count(1),
                            )
                            .set_features(
                                RecognitionFeatures::new()
                                    .set_enable_automatic_punctuation(self.automatic_punctuation),
                            ),
                    )
                    .set_streaming_features(
                        StreamingRecognitionFeatures::new().set_interim_results(true),
                    ),
            ))
    }
}
