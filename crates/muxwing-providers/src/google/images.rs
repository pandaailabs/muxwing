//! OpenAI image requests mapped to the official Vertex generateContent types.
use super::{usage, wire};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use google_cloud_aiplatform_v1::model::{
    Blob, Content, FileData, GenerateContentRequest, GenerateContentResponse, GenerationConfig,
    ImageConfig, Part, candidate::FinishReason, generation_config::Modality,
};
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::{
    media::{MediaObject, MediaType},
    protocol::images::{GeneratedImage, GeneratedImages, ImageFailure, ImageResponseFormat},
    providers::{
        AdapterContext, AdapterError, DecodedResponse, OpenAiRequest, Operation, ProviderAdapter,
        ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk, UpstreamRequest,
    },
};
use serde::Deserialize;
use serde_json::Value;

mod size;
mod stream;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Parameters {
    prompt: String,
    n: Option<u32>,
    response_format: Option<ImageResponseFormat>,
    size: Option<String>,
    quality: Option<String>,
    background: Option<String>,
    moderation: Option<String>,
    output_format: Option<String>,
    output_compression: Option<i32>,
    partial_images: Option<u32>,
    image: Option<ImageReferences>,
    #[serde(default)]
    google: GoogleOptions,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ImageReferences {
    One(String),
    Many(Vec<String>),
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct GoogleOptions {
    image_config: Option<ImageConfig>,
    seed: Option<i32>,
}

impl Parameters {
    fn parse(request: &OpenAiRequest) -> Result<Self, AdapterError> {
        let parameters: Self = serde_json::from_value(
            serde_json::to_value(&request.fields).map_err(|_| AdapterError::InvalidRequest)?,
        )
        .map_err(|_| AdapterError::InvalidRequest)?;
        if parameters.prompt.trim().is_empty() || parameters.n.is_some_and(|n| n != 1) {
            return Err(AdapterError::InvalidRequest);
        }
        if parameters.partial_images.is_some_and(|n| n != 0) {
            return Err(AdapterError::UnsupportedParameter(
                "Google image streams return completed images without progressive previews",
            ));
        }
        if request.stream == Some(true)
            && parameters.response_format == Some(ImageResponseFormat::Url)
        {
            return Err(AdapterError::UnsupportedParameter(
                "OpenAI image stream events require b64_json; use non-streaming images for URL delivery",
            ));
        }
        for value in [
            &parameters.quality,
            &parameters.background,
            &parameters.moderation,
        ] {
            if value.as_deref().is_some_and(|value| value != "auto") {
                return Err(AdapterError::UnsupportedParameter(
                    "Google image quality/background/moderation only support auto; use native google.image_config for model-specific options",
                ));
            }
        }
        Ok(parameters)
    }
}

pub struct GoogleImageAdapter {
    operation: Operation,
}

impl GoogleImageAdapter {
    pub fn generation() -> Self {
        Self {
            operation: Operation::ImageGenerations,
        }
    }

    pub fn edit() -> Self {
        Self {
            operation: Operation::ImageEdits,
        }
    }
}

impl ProviderAdapter for GoogleImageAdapter {
    fn requires_media_storage(&self, request: &OpenAiRequest) -> bool {
        request.stream != Some(true)
            && Parameters::parse(request)
                .is_ok_and(|p| p.response_format != Some(ImageResponseFormat::B64Json))
    }
    fn prepare_attempt<'a>(
        &'a self,
        context: muxwing_core::providers::PreparationContext<'a>,
        request: &'a OpenAiRequest,
    ) -> muxwing_core::providers::AttemptPreparation<'a> {
        use muxwing_core::providers::{AttemptPreparation, PreparedAttempt};
        let parameters = match Parameters::parse(request) {
            Ok(value) => value,
            Err(error) => return AttemptPreparation::Ready(Err(error)),
        };
        let urls = match parameters.image {
            Some(ImageReferences::One(url)) => vec![url],
            Some(ImageReferences::Many(urls)) => urls,
            None => {
                return AttemptPreparation::Ready(self.prepare(context.adapter, request).map(
                    |upstream| PreparedAttempt {
                        request: upstream,
                        decoder: self.response_decoder(request, context.max_event_bytes),
                    },
                ));
            }
        };
        if urls.is_empty() || urls.len() > 10 || !request.uploads.is_empty() {
            return AttemptPreparation::Ready(Err(AdapterError::InvalidRequest));
        }
        AttemptPreparation::Deferred(Box::pin(async move {
            let options = super::GoogleAccountOptions::parse(context.adapter.account_options)
                .map_err(|_| AdapterError::InvalidRequest)?
                .image_inputs;
            let images = super::media::resolve(&urls, context.deadline, &options).await?;
            let upstream = self.prepare_images(context.adapter, request, &images.images)?;
            Ok(PreparedAttempt {
                request: images.retain(upstream)?,
                decoder: self.response_decoder(request, context.max_event_bytes),
            })
        }))
    }

    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        self.prepare_images(context, request, &super::media::ImageMimeTypes::new())
    }

    fn response_decoder(&self, request: &OpenAiRequest, limit: usize) -> Box<dyn ResponseDecoder> {
        if request.stream == Some(true) {
            return Box::new(stream::GoogleImageStream::new(self.operation, limit));
        }
        let format = Parameters::parse(request)
            .ok()
            .and_then(|p| p.response_format)
            .unwrap_or(ImageResponseFormat::Url);
        Box::new(GoogleImageResponse {
            format,
            metadata: Default::default(),
            finished: false,
        })
    }
}

impl GoogleImageAdapter {
    fn prepare_images(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
        images: &super::media::ImageMimeTypes,
    ) -> Result<UpstreamRequest, AdapterError> {
        if request.uploads.audio().is_some() {
            return Err(AdapterError::InvalidRequest);
        }
        let parameters = Parameters::parse(request)?;
        let mut image_config = parameters.google.image_config.unwrap_or_default();
        if let Some(size) = parameters.size.as_deref().filter(|value| *value != "auto") {
            let (aspect, resolution) = size::controls(size)?;
            if image_config
                .aspect_ratio
                .as_deref()
                .is_some_and(|v| v != aspect)
                || image_config
                    .image_size
                    .as_deref()
                    .is_some_and(|v| v != resolution)
            {
                return Err(AdapterError::InvalidRequest);
            }
            image_config.aspect_ratio = Some(aspect);
            // 1K is the native default, including models without imageSize support.
            if resolution != "1K" {
                image_config.image_size = Some(resolution);
            }
        }
        if let Some(format) = parameters.output_format {
            let content_type = MediaType::from_mime(&format!("image/{format}"))
                .map_err(|_| AdapterError::InvalidRequest)?;
            let options = image_config.image_output_options.get_or_insert_default();
            if options
                .mime_type
                .as_deref()
                .is_some_and(|mime| mime != content_type.mime())
            {
                return Err(AdapterError::InvalidRequest);
            }
            options.mime_type = Some(content_type.mime().into());
        }
        if let Some(quality) = parameters.output_compression {
            if !(0..=100).contains(&quality) {
                return Err(AdapterError::InvalidRequest);
            }
            image_config
                .image_output_options
                .get_or_insert_default()
                .compression_quality = Some(quality);
        }
        let mut parts = vec![Part::new().set_text(parameters.prompt)];
        if let Some(references) = parameters.image {
            if !request.uploads.is_empty() {
                return Err(AdapterError::InvalidRequest);
            }
            let references = match references {
                ImageReferences::One(uri) => vec![uri],
                ImageReferences::Many(uris) => uris,
            };
            if references.is_empty() {
                return Err(AdapterError::InvalidRequest);
            }
            for reference in references {
                let url = url::Url::parse(&reference).map_err(|_| AdapterError::InvalidRequest)?;
                if url.scheme() != "https"
                    || url.host_str().is_none()
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || url.fragment().is_some()
                {
                    return Err(AdapterError::InvalidRequest);
                }
                if let Some(image) = images.get(&reference) {
                    let part = match &image.bytes {
                        Some(bytes) => Part::new().set_inline_data(
                            Blob::new()
                                .set_mime_type(&image.mime)
                                .set_data(bytes.clone()),
                        ),
                        None => Part::new().set_file_data(
                            FileData::new()
                                .set_file_uri(&reference)
                                .set_mime_type(&image.mime),
                        ),
                    };
                    parts.push(part);
                    continue;
                }
                let format = image::ImageFormat::from_path(url.path()).map_err(|_| {
                    AdapterError::UnsupportedParameter(
                        "Google reference URL requires a PNG, JPEG or WebP extension",
                    )
                })?;
                let mime = MediaType::from_mime(format.to_mime_type())
                    .map_err(|_| AdapterError::InvalidRequest)?;
                parts.push(
                    Part::new().set_file_data(
                        FileData::new()
                            .set_file_uri(reference)
                            .set_mime_type(mime.mime()),
                    ),
                );
            }
        }
        if let Some(uploads) = request.uploads.images() {
            if uploads.images.is_empty() {
                return Err(AdapterError::InvalidRequest);
            }
            if uploads.mask.is_some() {
                return Err(AdapterError::UnsupportedParameter(
                    "Google Gemini image editing does not support a pixel mask",
                ));
            }
            for data in &uploads.images {
                let mime =
                    match image::guess_format(data).map_err(|_| AdapterError::InvalidRequest)? {
                        image::ImageFormat::Png => MediaType::Png,
                        image::ImageFormat::Jpeg => MediaType::Jpeg,
                        image::ImageFormat::WebP => MediaType::Webp,
                        _ => return Err(AdapterError::InvalidRequest),
                    };
                parts.push(
                    Part::new().set_inline_data(
                        Blob::new()
                            .set_mime_type(mime.mime())
                            .set_data(data.clone()),
                    ),
                );
            }
        }
        let mut generation = GenerationConfig::new()
            .set_response_modalities([Modality::Text, Modality::Image])
            .set_image_config(image_config);
        generation.seed = parameters.google.seed;
        let native = GenerateContentRequest::new()
            .set_contents([Content::new().set_role("user").set_parts(parts)])
            .set_generation_config(generation);
        wire::prepare(
            context,
            Bytes::from(serde_json::to_vec(&native).map_err(|_| AdapterError::InvalidRequest)?),
            request.stream == Some(true),
        )
    }
}

struct GoogleImageResponse {
    format: ImageResponseFormat,
    metadata: ResponseMetadata,
    finished: bool,
}

impl ResponseDecoder for GoogleImageResponse {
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
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            == Some(super::JSON_MIME)
        {
            Ok(ResponseMode::Buffered)
        } else {
            Err(AdapterError::InvalidResponse)
        }
    }

    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        if self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        self.finished = true;
        let value: Value =
            serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        usage::observe(&mut self.metadata.usage, &value);
        let native: GenerateContentResponse =
            serde_json::from_value(value).map_err(|_| AdapterError::InvalidResponse)?;
        self.decode_images(native).map(DecodedResponse::Images)
    }
    fn stream(&mut self, _: Bytes) -> Result<StreamChunk, AdapterError> {
        Err(AdapterError::InvalidEvent)
    }
    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        Err(AdapterError::MissingTerminal)
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}

impl GoogleImageResponse {
    fn decode_images(
        &mut self,
        native: GenerateContentResponse,
    ) -> Result<GeneratedImages, AdapterError> {
        let rejected = content_rejected(&native);
        self.metadata.actual_model =
            (!native.model_version.is_empty()).then_some(native.model_version);
        self.metadata.response_id = (!native.response_id.is_empty()).then_some(native.response_id);
        // HTTP 200 can carry an explicit refusal instead of an image. Preserve
        // that distinction before the empty/invalid image path classifies it as
        // a provider failure; it must neither trip a circuit nor be replayed.
        if rejected {
            self.metadata.failed = true;
            return Err(AdapterError::ImageGenerationRejected);
        }
        let created = native
            .create_time
            .as_ref()
            .and_then(|t| t.seconds().try_into().ok())
            .unwrap_or_else(|| muxwing_core::usage::now_ms() / 1000);
        let mut images = Vec::new();
        let mut failures = Vec::new();
        let mut text = String::new();
        let mut image_index = 0;
        for candidate in native.candidates {
            self.metadata.partial |= candidate.finish_reason != FinishReason::Stop;
            for part in candidate.content.map(|c| c.parts).unwrap_or_default() {
                if part.thought {
                    continue;
                }
                if let Some(value) = part.text() {
                    text.push_str(value);
                }
                if let Some(blob) = part.inline_data() {
                    let mime = MediaType::from_mime(&blob.mime_type);
                    if let Ok(content_type) = mime
                        && !blob.data.is_empty()
                        && image::guess_format(&blob.data)
                            .is_ok_and(|f| f.to_mime_type() == content_type.mime())
                    {
                        let extra_content = (!part.thought_signature.is_empty()).then(|| serde_json::json!({"google":{"thought_signature":STANDARD.encode(&part.thought_signature)}}));
                        images.push(GeneratedImage {
                            index: image_index,
                            object: MediaObject {
                                bytes: blob.data.clone(),
                                content_type,
                            },
                            extra_content,
                        });
                    } else {
                        failures.push(ImageFailure {
                            image_index,
                            code: "invalid_upstream_image",
                        });
                    }
                    image_index += 1;
                }
            }
        }
        self.metadata.failed = images.is_empty();
        self.metadata.partial |= !failures.is_empty();
        if self.metadata.failed {
            return Err(AdapterError::InvalidResponse);
        }
        Ok(GeneratedImages {
            created,
            images,
            format: self.format,
            text,
            failures,
        })
    }
}

fn content_rejected(native: &GenerateContentResponse) -> bool {
    native.prompt_feedback.as_ref().is_some_and(|feedback| {
        matches!(
            feedback.block_reason.name(),
            Some("SAFETY" | "BLOCKLIST" | "PROHIBITED_CONTENT" | "MODEL_ARMOR" | "JAILBREAK")
        )
    }) || native.candidates.iter().any(|candidate| {
        // The SDK preserves newer enum names as UnknownValue. Only explicit,
        // documented rejection reasons qualify; NO_IMAGE/OTHER remain faults.
        matches!(
            candidate.finish_reason.name(),
            Some(
                "SAFETY"
                    | "RECITATION"
                    | "BLOCKLIST"
                    | "PROHIBITED_CONTENT"
                    | "SPII"
                    | "MODEL_ARMOR"
                    | "IMAGE_SAFETY"
                    | "IMAGE_PROHIBITED_CONTENT"
            )
        )
    })
}
