use super::options::{RequestOptions, TranscriptionOptions, language_codes};
use google_cloud_speech_v2::model::{
    AutoDetectDecodingConfig, BatchRecognizeFileMetadata, BatchRecognizeRequest,
    InlineOutputConfig, NativeOutputFileFormatConfig, OutputFormatConfig, RecognitionConfig,
    RecognitionFeatures, RecognitionOutputConfig, SpeakerDiarizationConfig,
    SrtOutputFileFormatConfig, VttOutputFileFormatConfig,
};
use google_cloud_wkt::FieldMask;
use muxwing_core::{
    protocol::transcription::{TimestampGranularity, TranscriptionFormat, TranscriptionParameters},
    providers::{AdapterError, OpenAiRequest},
};

pub(super) struct Plan {
    pub format: TranscriptionFormat,
    pub input_duration: Option<f64>,
    pub diarize: bool,
    pub native: BatchRecognizeRequest,
}

impl Plan {
    pub fn new(
        request: &OpenAiRequest,
        project: &str,
        model: &str,
        options: &TranscriptionOptions,
    ) -> Result<Self, AdapterError> {
        let mut parameters = TranscriptionParameters::parse(request)?;
        let extension: RequestOptions = parameters
            .extensions
            .remove("google")
            .map(serde_json::from_value)
            .transpose()
            .map_err(|_| AdapterError::InvalidRequest)?
            .unwrap_or_default();
        if request.stream == Some(true)
            || !parameters.extensions.is_empty()
            || parameters.temperature.is_some()
            || parameters.prompt.is_some()
            || parameters.keywords.is_some()
            || parameters.include.as_ref().is_some_and(|v| !v.is_empty())
            || parameters.chunking_strategy.is_some()
            || parameters.known_speaker_names.is_some()
            || parameters.known_speaker_references.is_some()
        {
            return Err(AdapterError::UnsupportedParameter(
                "unsupported Google batch transcription parameter",
            ));
        }
        if parameters.response_format == TranscriptionFormat::VerboseJson
            && !parameters
                .timestamp_granularities
                .as_ref()
                .is_some_and(|values| {
                    !values.is_empty() && values.iter().all(|g| *g == TimestampGranularity::Word)
                })
        {
            return Err(AdapterError::UnsupportedParameter(
                "Google verbose transcription requires word timestamps; Whisper segment statistics are unavailable",
            ));
        }
        let explicit_language = parameters.language.is_some() || parameters.languages.is_some();
        if (parameters.language.is_some() && parameters.languages.is_some())
            || (explicit_language && extension.language_codes.is_some())
        {
            return Err(AdapterError::InvalidRequest);
        }
        let languages = extension.language_codes.unwrap_or_else(|| {
            parameters
                .languages
                .or_else(|| parameters.language.map(|v| vec![v]))
                .map(|values| {
                    values
                        .into_iter()
                        .map(|v| options.language_aliases.get(&v).cloned().unwrap_or(v))
                        .collect()
                })
                .unwrap_or_else(|| options.language_codes.clone())
        });
        if !language_codes(&languages) || model.is_empty() {
            return Err(AdapterError::InvalidRequest);
        }
        let diarized = parameters.response_format == TranscriptionFormat::DiarizedJson;
        if diarized && extension.diarize == Some(false) {
            return Err(AdapterError::InvalidRequest);
        }
        let diarize = diarized || extension.diarize.unwrap_or(options.diarize);
        let mut features = RecognitionFeatures::new()
            .set_enable_word_time_offsets(true)
            .set_enable_automatic_punctuation(
                extension
                    .automatic_punctuation
                    .unwrap_or(options.automatic_punctuation),
            );
        if diarize {
            features = features.set_diarization_config(SpeakerDiarizationConfig::new());
        }
        let config = RecognitionConfig::new()
            .set_model(model)
            .set_language_codes(languages)
            .set_auto_decoding_config(AutoDetectDecodingConfig::new())
            .set_features(features);
        let mut formats = OutputFormatConfig::new().set_native(NativeOutputFileFormatConfig::new());
        match parameters.response_format {
            TranscriptionFormat::Srt => formats = formats.set_srt(SrtOutputFileFormatConfig::new()),
            TranscriptionFormat::Vtt => formats = formats.set_vtt(VttOutputFileFormatConfig::new()),
            _ => (),
        }
        let input_duration = crate::audio::input_duration(
            request
                .uploads
                .audio()
                .ok_or(AdapterError::InvalidRequest)?,
        );
        if matches!(
            parameters.response_format,
            TranscriptionFormat::VerboseJson | TranscriptionFormat::DiarizedJson
        ) && input_duration.is_none()
        {
            return Err(AdapterError::UnsupportedParameter(
                "Google timestamped transcription requires an audio container with duration metadata",
            ));
        }
        Ok(Self {
            format: parameters.response_format,
            input_duration,
            diarize,
            native: BatchRecognizeRequest::new()
                .set_recognizer(format!(
                    "projects/{project}/locations/{}/recognizers/{}",
                    options.location, options.recognizer
                ))
                // Include default-valued fields so an existing recognizer cannot
                // silently enable diarization/punctuation that this call disabled.
                .set_config_mask(FieldMask::default().set_paths([
                    "model",
                    "language_codes",
                    "auto_decoding_config",
                    "features.enable_word_time_offsets",
                    "features.enable_automatic_punctuation",
                    "features.diarization_config",
                ]))
                .set_config(config)
                .set_recognition_output_config(
                    RecognitionOutputConfig::new()
                        .set_inline_response_config(InlineOutputConfig::new())
                        .set_output_format_config(formats),
                ),
        })
    }

    pub fn with_input(mut self, uri: &str) -> Self {
        self.native = self
            .native
            .set_files([BatchRecognizeFileMetadata::new().set_uri(uri)]);
        self
    }
}
