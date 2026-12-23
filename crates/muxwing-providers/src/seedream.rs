//! Seedream's JSON image API. Native group generation is distinct from OpenAI's exact `n`.
use crate::{
    compatible::{CompatibleAdapter, CompatibleProvider},
    registry::RegistrationError,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::providers::DecodedResponse;
use muxwing_core::{
    protocol::{
        RESPONSE_FORMAT,
        images::{COUNT, IMAGE, ImageOutput, ImageResponseFormat, MUXWING, PROVIDER_USAGE},
    },
    providers::{
        AdapterContext, AdapterError, OpenAiRequest, Operation, ProviderAdapter, ResponseDecoder,
        ResponseMetadata, ResponseMode, StreamChunk, UpstreamRequest,
    },
};
use serde::Deserialize;
use serde_json::{
    Value,
    value::{RawValue, to_raw_value},
};

const GROUP_GENERATION: &str = "sequential_image_generation";
mod profile;

#[derive(Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum GroupGeneration {
    Auto,
    Disabled,
}

pub fn register(provider: &mut CompatibleProvider) -> Result<(), RegistrationError> {
    provider.register(Operation::ImageGenerations, SeedreamAdapter)?;
    provider.register(Operation::ImageEdits, SeedreamEditAdapter)
}

pub struct SeedreamAdapter;
pub struct SeedreamEditAdapter;

impl ProviderAdapter for SeedreamEditAdapter {
    fn validate_request(&self, model: &str, request: &OpenAiRequest) -> Result<(), AdapterError> {
        if profile::enabled(model, request) {
            profile::validate(request)?;
        }
        Ok(())
    }
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        self.validate_request(context.upstream_model, request)?;
        let uploads = request
            .uploads
            .images()
            .ok_or(AdapterError::InvalidRequest)?;
        if uploads.images.is_empty() || request.fields.contains_key(IMAGE) {
            return Err(AdapterError::InvalidRequest);
        }
        if uploads.mask.is_some() {
            return Err(AdapterError::UnsupportedParameter(
                "Seedream does not support pixel-mask image editing",
            ));
        }
        let mut outgoing = request.clone();
        outgoing.uploads = Default::default();
        let references = uploads
            .images
            .iter()
            .map(|data| {
                let mime =
                    match image::guess_format(data).map_err(|_| AdapterError::InvalidRequest)? {
                        image::ImageFormat::Png => "image/png",
                        image::ImageFormat::Jpeg => "image/jpeg",
                        image::ImageFormat::WebP => "image/webp",
                        _ => {
                            return Err(AdapterError::UnsupportedParameter(
                                "Seedream image uploads must be PNG, JPEG or WebP",
                            ));
                        }
                    };
                Ok(format!("data:{mime};base64,{}", STANDARD.encode(data)))
            })
            .collect::<Result<Vec<_>, AdapterError>>()?;
        outgoing.fields.insert(
            IMAGE.into(),
            to_raw_value(&references).map_err(|_| AdapterError::InvalidRequest)?,
        );
        // Form scalar fields are strings on the wire; native option types belong to
        // the provider adapter, not the multipart transport reader.
        if let Some(watermark) = field::<String>(request, "watermark")? {
            let value: bool = watermark
                .parse()
                .map_err(|_| AdapterError::InvalidRequest)?;
            outgoing.fields.insert(
                "watermark".into(),
                to_raw_value(&value).map_err(|_| AdapterError::InvalidRequest)?,
            );
        }
        SeedreamAdapter.prepare(context, &outgoing)
    }

    fn response_decoder(&self, request: &OpenAiRequest, limit: usize) -> Box<dyn ResponseDecoder> {
        SeedreamAdapter.response_decoder(request, limit)
    }
}

fn field<T: serde::de::DeserializeOwned>(
    request: &OpenAiRequest,
    name: &str,
) -> Result<Option<T>, AdapterError> {
    request
        .fields
        .get(name)
        .map(|value| serde_json::from_str(value.get()).map_err(|_| AdapterError::InvalidRequest))
        .transpose()
}

impl ProviderAdapter for SeedreamAdapter {
    fn validate_request(&self, model: &str, request: &OpenAiRequest) -> Result<(), AdapterError> {
        if profile::enabled(model, request) {
            profile::validate(request)?;
        }
        Ok(())
    }
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        self.validate_request(context.upstream_model, request)?;
        let seedream55 = profile::enabled(context.upstream_model, request);
        if field::<String>(request, "prompt")?.is_none_or(|s| s.trim().is_empty()) {
            return Err(AdapterError::InvalidRequest);
        }
        if request.stream == Some(true) {
            return Err(AdapterError::UnsupportedParameter(
                "Seedream image streaming is not implemented yet",
            ));
        }
        if let Some(n) = field::<u64>(request, COUNT)? {
            if n != 1 {
                return Err(AdapterError::UnsupportedParameter(
                    "Seedream upstream requests require a single image",
                ));
            }
            if field::<GroupGeneration>(request, GROUP_GENERATION)?
                .is_some_and(|v| v != GroupGeneration::Disabled)
            {
                return Err(AdapterError::UnsupportedParameter(
                    "Exact n cannot be combined with native group image generation",
                ));
            }
        }
        let mut outgoing = request.clone();
        if seedream55 && outgoing.fields.contains_key("images") {
            let references = profile::references(request)?;
            outgoing.fields.remove("images");
            outgoing.fields.insert(
                IMAGE.into(),
                to_raw_value(&references).map_err(|_| AdapterError::InvalidRequest)?,
            );
        }
        if request.uploads.images().is_none() {
            field::<bool>(request, "watermark")?;
        }
        outgoing.fields.remove(COUNT);
        // Byteplus defaults to a visible watermark. Apply the product default
        // after routing so Google -> Seedream fallback also stays watermark-free,
        // without adding a vendor parameter to the original Google request.
        outgoing
            .fields
            .entry("watermark".into())
            .or_insert_with(|| to_raw_value(&false).expect("boolean watermark is valid JSON"));
        // Do not let an upstream silently ignore standard OpenAI options with different semantics.
        for name in ["quality", "background", "size"] {
            if seedream55 && name == "background" {
                continue;
            }
            if field::<String>(request, name)?.as_deref() == Some("auto") {
                outgoing.fields.remove(name);
            } else if name != "size" && request.fields.contains_key(name) {
                return Err(AdapterError::UnsupportedParameter(
                    "Seedream does not support this OpenAI quality/background setting",
                ));
            }
        }
        for name in [
            "style",
            "moderation",
            "partial_images",
            "output_compression",
            "input_fidelity",
        ] {
            if request.fields.contains_key(name) {
                return Err(AdapterError::UnsupportedParameter(
                    "This OpenAI image option is not supported by Seedream",
                ));
            }
        }
        if field::<ImageResponseFormat>(request, RESPONSE_FORMAT)?.is_none() {
            outgoing.fields.insert(
                RESPONSE_FORMAT.into(),
                to_raw_value(&ImageResponseFormat::Url)
                    .map_err(|_| AdapterError::InvalidRequest)?,
            );
        }
        // Single-image is already the upstream default. Do not inject group options:
        // Seedream 5 Pro rejects the parameter even when its value is "disabled".
        // Explicit native group parameters and reference-image lists stay lossless.
        CompatibleAdapter::new(Operation::ImageGenerations).prepare(context, &outgoing)
    }

    fn response_decoder(&self, _: &OpenAiRequest, _: usize) -> Box<dyn ResponseDecoder> {
        Box::<ImageResponse>::default()
    }
}

#[derive(Default)]
struct ImageResponse {
    metadata: ResponseMetadata,
}

/// Parse metadata before image validation so partial failures retain billable usage.
#[derive(Deserialize)]
struct ImageEnvelope<'a> {
    created: Option<u64>,
    model: Option<String>,
    id: Option<String>,
    usage: Option<Value>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
    #[serde(borrow)]
    error: Option<&'a RawValue>,
}

impl ResponseDecoder for ImageResponse {
    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        match headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
        {
            Some(mime) if mime.trim().eq_ignore_ascii_case("application/json") => {
                Ok(ResponseMode::Buffered)
            }
            _ => Err(AdapterError::InvalidResponse),
        }
    }

    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        let envelope: ImageEnvelope<'_> =
            serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        if let Some(usage) = &envelope.usage {
            self.metadata.usage.observe_usage(usage);
        }
        self.metadata.actual_model = envelope.model.map(|s| s.chars().take(512).collect());
        self.metadata.response_id = envelope.id.map(|s| s.chars().take(256).collect());
        let images = envelope
            .data
            .and_then(|data| serde_json::from_str::<Vec<&RawValue>>(data.get()).ok());
        let mut successes = Vec::new();
        let mut errors = Vec::new();
        if let Some(images) = &images {
            for (index, image) in images.iter().enumerate() {
                if serde_json::from_str::<ImageOutput<'_>>(image.get())
                    .is_ok_and(|image| image.is_success())
                {
                    successes.push(*image);
                } else {
                    errors.push(
                        serde_json::json!({"image_index":index,"code":"upstream_image_failed"}),
                    );
                }
            }
        }
        if envelope.error.is_some() {
            errors.push(serde_json::json!({"code":"upstream_image_error"}));
        }
        self.metadata.failed = envelope.created.is_none() || successes.is_empty();
        if self.metadata.failed {
            return Err(AdapterError::InvalidResponse);
        }
        self.metadata.partial = !errors.is_empty();
        let mut response: std::collections::BTreeMap<String, Box<RawValue>> =
            serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        // Explicit null usage also needs normalization: official usage is optional,
        // but when present must contain the required non-null token breakdown.
        if self.metadata.partial || response.contains_key("usage") {
            let mut extension = serde_json::Map::new();
            if let Some(previous) = response.remove(MUXWING) {
                extension.insert(
                    "upstream_metadata".into(),
                    serde_json::from_str(previous.get())
                        .map_err(|_| AdapterError::InvalidResponse)?,
                );
            }
            // Official ImagesResponse.usage is the GPT Image token breakdown.
            // Seedream does not report the required input counts/details. Preserve
            // its native accounting under our extension instead of inventing zeroes.
            if let Some(usage) = response.remove("usage") {
                extension.insert(
                    PROVIDER_USAGE.into(),
                    serde_json::from_str(usage.get()).map_err(|_| AdapterError::InvalidResponse)?,
                );
            }
            if self.metadata.partial {
                response.remove("error");
                response.insert(
                    "data".into(),
                    to_raw_value(&successes).map_err(|_| AdapterError::InvalidResponse)?,
                );
                extension.insert("status".into(), "partial_success".into());
                extension.insert("succeeded_count".into(), successes.len().into());
                extension.insert("image_errors".into(), errors.into());
            }
            response.insert(
                MUXWING.into(),
                to_raw_value(&extension).map_err(|_| AdapterError::InvalidResponse)?,
            );
            return serde_json::to_vec(&response)
                .map(|bytes| DecodedResponse::Json(Bytes::from(bytes)))
                .map_err(|_| AdapterError::InvalidResponse);
        }
        // Media payloads and signed URLs remain untouched.
        Ok(DecodedResponse::Json(body))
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
