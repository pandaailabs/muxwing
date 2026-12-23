//! Gemini emits complete image parts, not OpenAI progressive preview frames.
use super::{GoogleImageResponse, usage};
use crate::sse::SseDecoder;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use google_cloud_aiplatform_v1::model::{
    Candidate, Content, GenerateContentResponse, Part, candidate::FinishReason,
    generate_content_response::prompt_feedback::BlockedReason,
};
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::{
    protocol::{
        images::{ImageEventKind, ImageFailure, ImageInputTokens, ImageResponseFormat, ImageUsage},
        sse::{DecodeError, StreamDecoder},
    },
    providers::{
        AdapterError, DecodedResponse, Operation, ResponseDecoder, ResponseMetadata, ResponseMode,
        StreamChunk,
    },
};
use serde_json::{Value, json};

pub(super) struct GoogleImageStream {
    kind: ImageEventKind,
    framing: SseDecoder,
    response: GoogleImageResponse,
    parts: Vec<Part>,
    created: Option<google_cloud_wkt::Timestamp>,
    finish: Option<FinishReason>,
    terminal: bool,
    retained: usize,
    limit: usize,
}

impl GoogleImageStream {
    pub(super) fn new(operation: Operation, limit: usize) -> Self {
        Self {
            kind: if operation == Operation::ImageEdits {
                ImageEventKind::EditCompleted
            } else {
                ImageEventKind::GenerationCompleted
            },
            framing: SseDecoder::new(limit),
            response: GoogleImageResponse {
                format: ImageResponseFormat::B64Json,
                metadata: Default::default(),
                finished: false,
            },
            parts: Vec::new(),
            created: None,
            finish: None,
            terminal: false,
            retained: 0,
            limit,
        }
    }

    fn observe(&mut self, value: Value) -> Result<bool, AdapterError> {
        usage::observe(&mut self.response.metadata.usage, &value);
        if value.get("error").is_some_and(|error| !error.is_null()) {
            self.response.metadata.failed = true;
            return Err(AdapterError::InvalidResponse);
        }
        let has_usage = value.get("usageMetadata").is_some();
        let native: GenerateContentResponse =
            serde_json::from_value(value).map_err(|_| AdapterError::InvalidEvent)?;
        let rejected = super::content_rejected(&native);
        for (stored, incoming) in [
            (
                &mut self.response.metadata.actual_model,
                native.model_version,
            ),
            (&mut self.response.metadata.response_id, native.response_id),
        ] {
            if !incoming.is_empty() {
                if stored
                    .as_ref()
                    .is_some_and(|previous| *previous != incoming)
                {
                    return Err(AdapterError::InvalidEvent);
                }
                *stored = Some(incoming);
            }
        }
        if let Some(created) = native.create_time {
            if self
                .created
                .as_ref()
                .is_some_and(|previous| *previous != created)
            {
                return Err(AdapterError::InvalidEvent);
            }
            self.created = Some(created);
        }
        if rejected {
            self.response.metadata.failed = true;
            return Err(AdapterError::ImageGenerationRejected);
        }
        if native
            .prompt_feedback
            .is_some_and(|feedback| feedback.block_reason != BlockedReason::Unspecified)
        {
            self.response.metadata.failed = true;
            return Err(AdapterError::InvalidResponse);
        }
        // One native candidate can contain several complete images. Keep every
        // successful part; usage is one cumulative snapshot of this native request.
        for candidate in native.candidates {
            if candidate.index != 0 || self.finish.is_some() {
                return Err(AdapterError::InvalidEvent);
            }
            self.parts.extend(
                candidate
                    .content
                    .map(|content| content.parts)
                    .unwrap_or_default(),
            );
            if candidate.finish_reason != FinishReason::Unspecified {
                self.finish = Some(candidate.finish_reason);
            }
        }
        // A usage snapshot from an earlier chunk may be incomplete. Completion
        // requires usage alongside the finish reason or in a later metadata chunk.
        Ok(self.finish.is_some() && has_usage)
    }

    fn complete(&mut self) -> Result<Bytes, AdapterError> {
        let usage = image_usage(&self.response.metadata)?;
        let native = GenerateContentResponse::new()
            .set_model_version(
                self.response
                    .metadata
                    .actual_model
                    .clone()
                    .unwrap_or_default(),
            )
            .set_response_id(
                self.response
                    .metadata
                    .response_id
                    .clone()
                    .unwrap_or_default(),
            )
            .set_or_clear_create_time(self.created.take())
            .set_candidates([Candidate::new()
                .set_finish_reason(self.finish.take().ok_or(AdapterError::MissingTerminal)?)
                .set_content(Content::new().set_parts(std::mem::take(&mut self.parts)))]);
        let mut images = self.response.decode_images(native)?;
        let mut valid = Vec::new();
        for image in std::mem::take(&mut images.images) {
            let dimensions = image::guess_format(&image.object.bytes)
                .ok()
                .and_then(|format| {
                    image::ImageReader::with_format(
                        std::io::Cursor::new(&image.object.bytes),
                        format,
                    )
                    .into_dimensions()
                    .ok()
                })
                .filter(|(width, height)| *width > 0 && *height > 0);
            if let Some(dimensions) = dimensions {
                valid.push((image, dimensions));
            } else {
                self.response.metadata.partial = true;
                images.failures.push(ImageFailure {
                    image_index: image.index,
                    code: "invalid_upstream_image",
                });
            }
        }
        if valid.is_empty() {
            self.response.metadata.failed = true;
            return Err(AdapterError::InvalidResponse);
        }
        let mut output = Vec::new();
        for (image, (width, height)) in valid {
            let value = json!({
                "type": self.kind,
                "model": self.response.metadata.actual_model,
                "id": self.response.metadata.response_id,
                "b64_json": STANDARD.encode(&image.object.bytes),
                "created_at": images.created,
                "size": format!("{width}x{height}"),
                "quality": "auto", "background": "auto",
                "output_format": image.object.content_type.mime().trim_start_matches("image/"),
                "usage": usage,
                "extra_content": image.extra_content,
                "muxwing": {
                    "image_index": image.index,
                    "status": if self.response.metadata.partial { "partial_success" } else { "completed" },
                    "text": images.text,
                    "image_errors": images.failures,
                    "usage_scope": "upstream_request",
                    "provider_usage": self.response.metadata.usage.raw,
                },
            });
            output.extend_from_slice(b"event: ");
            output.extend_from_slice(self.kind.name().as_bytes());
            output.extend_from_slice(b"\ndata: ");
            serde_json::to_writer(&mut output, &value)
                .map_err(|_| AdapterError::InvalidResponse)?;
            output.extend_from_slice(b"\n\n");
            if output.len() > self.limit {
                return Err(DecodeError::TooLarge.into());
            }
        }
        self.terminal = true;
        Ok(output.into())
    }
}

impl ResponseDecoder for GoogleImageStream {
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
            .is_some_and(|mime| mime.trim().eq_ignore_ascii_case(super::super::SSE_MIME))
        {
            Ok(ResponseMode::Sse)
        } else {
            Err(AdapterError::InvalidResponse)
        }
    }

    fn decode_buffered(&mut self, _: Bytes) -> Result<DecodedResponse, AdapterError> {
        Err(AdapterError::InvalidResponse)
    }

    fn stream(&mut self, chunk: Bytes) -> Result<StreamChunk, AdapterError> {
        let mut output = Bytes::new();
        for event in self.framing.feed(&chunk)? {
            if self.terminal {
                return Err(AdapterError::AfterTerminal);
            }
            self.retained = self
                .retained
                .checked_add(event.data.len())
                .ok_or(DecodeError::TooLarge)?;
            if self.retained > self.limit {
                return Err(DecodeError::TooLarge.into());
            }
            if self.observe(
                serde_json::from_str(&event.data).map_err(|_| AdapterError::InvalidEvent)?,
            )? {
                output = self.complete()?;
            }
        }
        Ok(StreamChunk {
            has_output: !output.is_empty(),
            bytes: output,
            terminal: self.terminal,
        })
    }

    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        self.framing.finish()?;
        if !self.terminal {
            return Err(AdapterError::MissingTerminal);
        }
        Ok(Bytes::new())
    }

    fn metadata(&self) -> &ResponseMetadata {
        &self.response.metadata
    }
}

fn image_usage(metadata: &ResponseMetadata) -> Result<ImageUsage, AdapterError> {
    let source = &metadata.usage;
    let input = source.input.ok_or(AdapterError::InvalidResponse)?;
    let output = source.output.ok_or(AdapterError::InvalidResponse)?;
    let total = source.total.ok_or(AdapterError::InvalidResponse)?;
    let raw = source.raw.as_ref().ok_or(AdapterError::InvalidResponse)?;
    let details = raw["promptTokensDetails"]
        .as_array()
        .ok_or(AdapterError::InvalidResponse)?;
    let mut counts = ImageInputTokens {
        text_tokens: 0,
        image_tokens: 0,
    };
    for detail in details {
        let count = match detail.get("tokenCount") {
            // tokenCount is a proto3 scalar; an omitted value within a reported
            // modality has zero semantics. Absent primary counts remain unknown.
            None => 0,
            Some(value) => value.as_u64().ok_or(AdapterError::InvalidResponse)?,
        };
        let subtotal = match detail["modality"].as_str() {
            Some("TEXT") => &mut counts.text_tokens,
            Some("IMAGE") => &mut counts.image_tokens,
            _ => return Err(AdapterError::InvalidResponse),
        };
        *subtotal = subtotal
            .checked_add(count)
            .ok_or(AdapterError::InvalidResponse)?;
    }
    if details.is_empty()
        || counts.text_tokens.checked_add(counts.image_tokens) != Some(input)
        || input.checked_add(output) != Some(total)
    {
        return Err(AdapterError::InvalidResponse);
    }
    Ok(ImageUsage {
        input_tokens: input,
        output_tokens: output,
        total_tokens: total,
        input_tokens_details: counts,
    })
}
