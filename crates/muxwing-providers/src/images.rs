//! Standard OpenAI image transport. Native image protocols register separate adapters.
use crate::{compatible::CompatibleAdapter, multipart};
use muxwing_core::{
    protocol::images::{
        COUNT, IMAGE, IMAGE_ARRAY, IMAGES, MASK, MAX_PARTIAL_IMAGES, MAX_REFERENCE_IMAGES,
        PARTIAL_IMAGES,
    },
    providers::{
        AdapterContext, AdapterError, AttemptPreparation, OpenAiRequest, Operation,
        PreparationContext, PreparedAttempt, ProviderAdapter, ResponseDecoder, UpstreamRequest,
    },
};
use reqwest::multipart::{Form, Part};
use serde::Deserialize;

pub(crate) mod compatibility;
mod reference;
mod response;

pub struct CompatibleImageAdapter {
    operation: Operation,
    compatibility: compatibility::Preparation,
}

impl CompatibleImageAdapter {
    pub fn generation() -> Self {
        Self {
            operation: Operation::ImageGenerations,
            compatibility: Default::default(),
        }
    }
    pub fn edit() -> Self {
        Self {
            operation: Operation::ImageEdits,
            compatibility: Default::default(),
        }
    }
}

impl CompatibleImageAdapter {
    fn prepare_standard(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        let prompt: std::borrow::Cow<'_, str> = serde_json::from_str(
            request
                .fields
                .get("prompt")
                .ok_or(AdapterError::InvalidRequest)?
                .get(),
        )
        .map_err(|_| AdapterError::InvalidRequest)?;
        let partial_images = request
            .fields
            .get(PARTIAL_IMAGES)
            .map(|v| serde_json::from_str::<Option<u32>>(v.get()))
            .transpose()
            .map_err(|_| AdapterError::InvalidRequest)?
            .flatten();
        if prompt.trim().is_empty() || partial_images.is_some_and(|n| n > MAX_PARTIAL_IMAGES) {
            return Err(AdapterError::InvalidRequest);
        }
        if let Some(n) = request.fields.get(COUNT) {
            let n: u32 = serde_json::from_str(n.get()).map_err(|_| AdapterError::InvalidRequest)?;
            if n == 0 {
                return Err(AdapterError::InvalidRequest);
            }
        }
        if request.uploads.audio().is_some() {
            return Err(AdapterError::InvalidRequest);
        }
        let upstream_model = context.upstream_model;
        let mut prepared = CompatibleAdapter::new(self.operation).prepare(context, request)?;
        if let Some(uploads) = request.uploads.images() {
            if self.operation != Operation::ImageEdits
                || uploads.images.is_empty()
                || uploads.images.len() > MAX_REFERENCE_IMAGES
                || request.fields.contains_key(IMAGE)
                || request.fields.contains_key(IMAGES)
            {
                return Err(AdapterError::InvalidRequest);
            }
            let mut form = Form::new().text("model", upstream_model.to_owned());
            for (index, bytes) in uploads.images.iter().enumerate() {
                let mime = image::guess_format(bytes).map_err(|_| AdapterError::InvalidRequest)?;
                let part = Part::stream_with_length(
                    reqwest::Body::from(bytes.clone()),
                    bytes.len() as u64,
                )
                .file_name(format!("image-{index}.{}", mime.extensions_str()[0]))
                .mime_str(mime.to_mime_type())
                .map_err(|_| AdapterError::InvalidRequest)?;
                form = form.part(
                    if uploads.images.len() == 1 {
                        IMAGE
                    } else {
                        IMAGE_ARRAY
                    },
                    part,
                );
            }
            if let Some(mask) = &uploads.mask {
                let part =
                    Part::stream_with_length(reqwest::Body::from(mask.clone()), mask.len() as u64)
                        .file_name("mask.png")
                        .mime_str("image/png")
                        .map_err(|_| AdapterError::InvalidRequest)?;
                form = form.part(MASK, part);
            }
            for (name, value) in &request.fields {
                form = multipart::field(
                    form,
                    name.clone(),
                    serde_json::from_str(value.get()).map_err(|_| AdapterError::InvalidRequest)?,
                );
            }
            if let Some(stream) = request.stream {
                form = form.text("stream", stream.to_string());
            }
            let (mime, body) = multipart::encode(form)?;
            prepared.headers.insert(http::header::CONTENT_TYPE, mime);
            prepared.body = body;
        } else if self.operation == Operation::ImageEdits {
            let images: Vec<ImageReference> = serde_json::from_str(
                request
                    .fields
                    .get(IMAGES)
                    .ok_or(AdapterError::InvalidRequest)?
                    .get(),
            )
            .map_err(|_| AdapterError::InvalidRequest)?;
            if images.is_empty()
                || images.len() > MAX_REFERENCE_IMAGES
                || !images.iter().all(ImageReference::valid)
            {
                return Err(AdapterError::InvalidRequest);
            }
            if let Some(mask) = request.fields.get(MASK) {
                let mask: ImageReference =
                    serde_json::from_str(mask.get()).map_err(|_| AdapterError::InvalidRequest)?;
                if !mask.valid() {
                    return Err(AdapterError::InvalidRequest);
                }
            }
        }
        Ok(prepared)
    }
}

impl ProviderAdapter for CompatibleImageAdapter {
    fn prepare_attempt<'a>(
        &'a self,
        context: PreparationContext<'a>,
        request: &'a OpenAiRequest,
    ) -> AttemptPreparation<'a> {
        match compatibility::Options::parse(context.adapter.account_options) {
            Err(error) => AttemptPreparation::Ready(Err(error)),
            Ok(Some(options)) => {
                self.compatibility
                    .prepare(context, request, self.operation, options)
            }
            Ok(None) => AttemptPreparation::Ready(
                self.prepare_standard(context.adapter, request)
                    .map(|upstream| PreparedAttempt {
                        request: upstream,
                        decoder: self.response_decoder(request, context.max_event_bytes),
                    }),
            ),
        }
    }

    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        if let Some(options) = compatibility::Options::parse(context.account_options)? {
            let plan = compatibility::Plan::parse(request, &options)?;
            if !plan.references.is_empty() {
                return Err(AdapterError::UpstreamUnavailable);
            }
            return self.prepare_standard(context, &plan.request);
        }
        self.prepare_standard(context, request)
    }

    fn response_decoder(&self, request: &OpenAiRequest, limit: usize) -> Box<dyn ResponseDecoder> {
        Box::new(response::ImageResponse::new(self.operation, request, limit))
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImageReference {
    image_url: Option<String>,
    file_id: Option<String>,
}
impl ImageReference {
    fn valid(&self) -> bool {
        match (&self.image_url, &self.file_id) {
            (Some(url), None) => url::Url::parse(url).is_ok(),
            (None, Some(id)) => !id.trim().is_empty(),
            _ => false,
        }
    }
}
