use crate::sse::SseDecoder;
use bytes::Bytes;
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::{
    protocol::{
        images::{COUNT, ImageEventKind, ImageOutput, ImageUsage, PARTIAL_IMAGES},
        sse::StreamDecoder,
    },
    providers::{
        AdapterError, DecodedResponse, OpenAiRequest, Operation, ResponseDecoder, ResponseMetadata,
        ResponseMode, StreamChunk,
    },
};
use serde::Deserialize;
use serde_json::{Value, value::RawValue};
use std::borrow::Cow;

pub(super) struct ImageResponse {
    operation: Operation,
    streaming: bool,
    decoder: SseDecoder,
    metadata: ResponseMetadata,
    expected: u32,
    completed: u32,
    next_partial: u32,
    partial_limit: u32,
}

impl ImageResponse {
    pub fn new(operation: Operation, request: &OpenAiRequest, limit: usize) -> Self {
        let number = |name| {
            request
                .fields
                .get(name)
                .and_then(|v| serde_json::from_str(v.get()).ok())
        };
        Self {
            operation,
            streaming: request.stream == Some(true),
            decoder: SseDecoder::new(limit),
            metadata: ResponseMetadata::default(),
            expected: number(COUNT).unwrap_or(1),
            completed: 0,
            next_partial: 0,
            partial_limit: number(PARTIAL_IMAGES).unwrap_or(0),
        }
    }

    fn observe(&mut self, envelope: &Metadata<'_>) -> Result<(), AdapterError> {
        if let Some(raw) = envelope.usage {
            let value: Value =
                serde_json::from_str(raw.get()).map_err(|_| AdapterError::InvalidResponse)?;
            self.metadata.usage.observe_usage(&value);
            // Preserve billable metadata even when its standard schema is incomplete.
            serde_json::from_str::<ImageUsage>(raw.get())
                .map_err(|_| AdapterError::InvalidResponse)?;
        }
        if let Some(model) = &envelope.model {
            self.metadata.actual_model = Some(model.chars().take(512).collect());
        }
        if let Some(id) = &envelope.id {
            self.metadata.response_id = Some(id.chars().take(256).collect());
        }
        Ok(())
    }
}

impl ResponseDecoder for ImageResponse {
    fn error_decoder(
        &self,
        status: u16,
        headers: &HeaderMap,
    ) -> Option<&dyn muxwing_core::providers::ErrorDecoder> {
        crate::errors::openai_error_decoder(status, headers)
    }

    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        let mime = headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .unwrap_or_default()
            .trim();
        match (self.streaming, mime) {
            (true, mime) if mime.eq_ignore_ascii_case("text/event-stream") => Ok(ResponseMode::Sse),
            (false, mime) if mime.eq_ignore_ascii_case("application/json") => {
                Ok(ResponseMode::Buffered)
            }
            _ => Err(AdapterError::InvalidResponse),
        }
    }

    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        let meta: Metadata<'_> =
            serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        self.observe(&meta)?;
        let value: ImageResponseBody<'_> =
            serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        if value.data.is_empty()
            || !value.data.iter().all(ImageOutput::is_success)
            || value.error.is_some()
        {
            return Err(AdapterError::InvalidResponse);
        }
        Ok(DecodedResponse::Json(body))
    }

    fn stream(&mut self, chunk: Bytes) -> Result<StreamChunk, AdapterError> {
        let events = self.decoder.feed(&chunk)?;
        for event in &events {
            if self.completed == self.expected {
                return Err(AdapterError::AfterTerminal);
            }
            let meta: Metadata<'_> =
                serde_json::from_str(&event.data).map_err(|_| AdapterError::InvalidEvent)?;
            self.observe(&meta)?;
            let value: ImageEvent<'_> =
                serde_json::from_str(&event.data).map_err(|_| AdapterError::InvalidEvent)?;
            if value.kind.operation() != self.operation
                || value.b64_json.is_empty()
                || value.size.is_empty()
                || event
                    .event
                    .as_deref()
                    .is_some_and(|name| name != value.kind.name())
            {
                return Err(AdapterError::InvalidEvent);
            }
            if value.kind.completed() {
                if meta.usage.is_none() {
                    return Err(AdapterError::InvalidEvent);
                }
                self.completed += 1;
                self.next_partial = 0;
            } else {
                if value.partial_image_index != Some(self.next_partial)
                    || self.next_partial >= self.partial_limit
                {
                    return Err(AdapterError::InvalidEvent);
                }
                self.next_partial += 1;
            }
        }
        Ok(StreamChunk {
            bytes: chunk,
            has_output: !events.is_empty(),
            terminal: self.completed == self.expected,
        })
    }

    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        self.decoder.finish()?;
        if self.completed != self.expected {
            return Err(AdapterError::MissingTerminal);
        }
        Ok(Bytes::new())
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}

#[derive(Deserialize)]
struct Metadata<'a> {
    #[serde(borrow)]
    usage: Option<&'a RawValue>,
    #[serde(borrow)]
    model: Option<Cow<'a, str>>,
    #[serde(borrow)]
    id: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct ImageResponseBody<'a> {
    #[serde(rename = "created")]
    _created: u64,
    #[serde(borrow)]
    data: Vec<ImageOutput<'a>>,
    #[serde(borrow)]
    error: Option<&'a RawValue>,
}

// Required fields follow the pinned ImageGenStreamEvent / ImageEditStreamEvent schemas.
// Borrow media payloads; forward the original bytes and all unknown extension fields.
#[derive(Deserialize)]
struct ImageEvent<'a> {
    #[serde(rename = "type")]
    kind: ImageEventKind,
    #[serde(borrow)]
    b64_json: Cow<'a, str>,
    #[serde(rename = "created_at")]
    _created_at: u64,
    #[serde(borrow)]
    size: Cow<'a, str>,
    #[serde(rename = "quality")]
    _quality: Quality,
    #[serde(rename = "background")]
    _background: Background,
    #[serde(rename = "output_format")]
    _output_format: OutputFormat,
    partial_image_index: Option<u32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Quality {
    Low,
    Medium,
    High,
    Xhigh,
    Max,
    Auto,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Background {
    Transparent,
    Opaque,
    Auto,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum OutputFormat {
    Png,
    Webp,
    Jpeg,
}
