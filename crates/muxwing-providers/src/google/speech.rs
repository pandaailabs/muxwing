//! Cloud Text-to-Speech, using Google's official generated request/response types.
use super::wire;
use bytes::Bytes;
use google_cloud_texttospeech_v1::model::{
    AudioConfig, AudioEncoding, SynthesisInput, SynthesizeSpeechRequest, SynthesizeSpeechResponse,
    VoiceSelectionParams,
};
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::{
    protocol::speech::{AudioFormat, SpeechParameters, SpeechStreamFormat, Voice},
    providers::{
        AdapterContext, AdapterError, AudioUsage, DecodedResponse, OpenAiRequest, ProviderAdapter,
        ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk, UpstreamRequest,
    },
};
use serde::Deserialize;

/// Traditional Cloud TTS selects its model through the native voice name. Named
/// Gemini TTS deployments instead pass their model directly to voice.modelName.
const CLOUD_TTS_MODEL: &str = "cloud-tts";

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct GoogleOptions {
    language_code: Option<String>,
}

pub struct GoogleSpeechAdapter;

impl ProviderAdapter for GoogleSpeechAdapter {
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        let mut parameters = SpeechParameters::parse(request)?;
        let options: GoogleOptions = parameters
            .extensions
            .remove("google")
            .map(serde_json::from_value)
            .transpose()
            .map_err(|_| AdapterError::InvalidRequest)?
            .unwrap_or_default();
        if !parameters.extensions.is_empty() {
            return Err(AdapterError::UnsupportedParameter(
                "unsupported Google speech parameter",
            ));
        }
        if parameters.stream_format != SpeechStreamFormat::Audio {
            return Err(AdapterError::UnsupportedParameter(
                "Google synchronous speech does not support SSE output",
            ));
        }
        if parameters.speed > 2.0 {
            return Err(AdapterError::UnsupportedParameter(
                "Google speech speed must be between 0.25 and 2.0",
            ));
        }
        let encoding = match parameters.response_format {
            AudioFormat::Mp3 => AudioEncoding::Mp3,
            AudioFormat::Opus => AudioEncoding::OggOpus,
            AudioFormat::Wav | AudioFormat::Pcm => AudioEncoding::Linear16,
            AudioFormat::Aac | AudioFormat::Flac => {
                return Err(AdapterError::UnsupportedParameter(
                    "Google speech does not provide the requested audio encoding",
                ));
            }
        };
        let Voice::Named(name) = parameters.voice else {
            return Err(AdapterError::UnsupportedParameter(
                "Google custom voice references require native voice configuration",
            ));
        };
        if name.trim().is_empty() {
            return Err(AdapterError::InvalidRequest);
        }
        let language = options.language_code.or_else(|| {
            let mut parts = name.splitn(3, '-');
            let language = parts.next()?;
            let region = parts.next()?;
            parts.next()?;
            Some(format!("{language}-{region}"))
        }).filter(|value| !value.trim().is_empty())
            .ok_or(AdapterError::UnsupportedParameter("Google speech requires google.language_code when the voice name has no locale prefix"))?;
        let mut voice = VoiceSelectionParams::new()
            .set_name(name)
            .set_language_code(language);
        let mut input = SynthesisInput::new().set_text(parameters.input);
        if context.upstream_model != CLOUD_TTS_MODEL {
            voice = voice.set_model_name(context.upstream_model);
            if let Some(instructions) = parameters.instructions {
                input = input.set_prompt(instructions);
            }
        } else if parameters.instructions.is_some() {
            return Err(AdapterError::UnsupportedParameter(
                "instructions require a promptable Google speech model",
            ));
        }
        let mut audio = AudioConfig::new()
            .set_audio_encoding(encoding)
            .set_speaking_rate(parameters.speed);
        if parameters.response_format == AudioFormat::Pcm {
            // OpenAI PCM is signed 16-bit little endian at 24 kHz, without a header.
            audio = audio.set_sample_rate_hertz(24_000);
        }
        let body = SynthesizeSpeechRequest::new()
            .set_input(input)
            .set_voice(voice)
            .set_audio_config(audio);
        let path = format!(
            "{}/text:synthesize",
            context.base_url.path().trim_end_matches('/')
        );
        wire::prepare_json(
            context,
            path,
            Bytes::from(serde_json::to_vec(&body).map_err(|_| AdapterError::InvalidRequest)?),
        )
    }

    fn response_decoder(&self, request: &OpenAiRequest, _: usize) -> Box<dyn ResponseDecoder> {
        let parameters = SpeechParameters::parse(request).ok();
        let audio = parameters.as_ref().map(|parameters| AudioUsage {
            input_characters: parameters.input.chars().count() as u64,
            ..Default::default()
        });
        Box::new(GoogleSpeechResponse {
            format: parameters.map(|parameters| parameters.response_format),
            metadata: ResponseMetadata {
                audio,
                ..Default::default()
            },
        })
    }
}

struct GoogleSpeechResponse {
    format: Option<AudioFormat>,
    metadata: ResponseMetadata,
}

impl ResponseDecoder for GoogleSpeechResponse {
    fn error_decoder(
        &self,
        status: u16,
        headers: &HeaderMap,
    ) -> Option<&dyn muxwing_core::providers::ErrorDecoder> {
        crate::errors::google_error_decoder(status, headers)
    }

    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        if headers
            .get(CONTENT_TYPE)
            .and_then(|header| header.to_str().ok())
            .and_then(|header| header.split(';').next())
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case("application/json"))
        {
            Ok(ResponseMode::Buffered)
        } else {
            Err(AdapterError::InvalidResponse)
        }
    }

    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        let response: SynthesizeSpeechResponse =
            serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        if response.audio_content.is_empty() {
            return Err(AdapterError::InvalidResponse);
        }
        let format = self.format.ok_or(AdapterError::InvalidRequest)?;
        let bytes = if format == AudioFormat::Pcm {
            super::super::audio::wav_to_pcm(response.audio_content)?
        } else {
            response.audio_content
        };
        if let Some(audio) = &mut self.metadata.audio {
            audio.output_bytes = bytes.len() as u64;
        }
        Ok(DecodedResponse::Audio { bytes, format })
    }

    fn stream(&mut self, _: Bytes) -> Result<StreamChunk, AdapterError> {
        Err(AdapterError::InvalidResponse)
    }
    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        Err(AdapterError::InvalidResponse)
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}
