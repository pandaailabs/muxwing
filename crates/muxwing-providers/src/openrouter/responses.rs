//! OpenRouter appends a Chat-style sentinel to its Responses event stream.
use super::{CompatibleAdapter, CompatibleResponse, encode_event};
use bytes::{Bytes, BytesMut};
use http::HeaderMap;
use muxwing_core::{
    protocol::sse::SseEvent,
    providers::{
        AdapterContext, AdapterError, AttemptPolicy, DecodedResponse, ErrorDecoder, OpenAiRequest,
        Operation, ProviderAdapter, ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk,
        UpstreamRequest,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Number, Value};

#[derive(Default)]
pub(super) struct OpenRouterResponsesAdapter;

impl ProviderAdapter for OpenRouterResponsesAdapter {
    fn validate_request(&self, _: &str, request: &OpenAiRequest) -> Result<(), AdapterError> {
        super::routing::validate(request)
    }
    fn attempt_policy(&self, request: &OpenAiRequest) -> AttemptPolicy {
        CompatibleAdapter::new(Operation::Responses).attempt_policy(request)
    }
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        super::routing::prepare(Operation::Responses, context, request)
    }

    fn response_decoder(
        &self,
        _: &OpenAiRequest,
        max_event_bytes: usize,
    ) -> Box<dyn ResponseDecoder> {
        Box::new(ResponsesDecoder {
            compatible: CompatibleResponse::new(Operation::Responses, max_event_bytes),
            pending_terminal: None,
            terminated: false,
        })
    }
}

struct ResponsesDecoder {
    compatible: CompatibleResponse,
    // Hold just the terminal event until its optional sentinel or HTTP body EOF.
    // A client can close as soon as it sees this event; billing must already be final.
    pending_terminal: Option<SseEvent>,
    terminated: bool,
}

/// OpenRouter does not expose access-program selection. A missing selection
/// uses the standard access program represented by null in the pinned contract.
#[derive(Serialize, Deserialize)]
struct ResponseSnapshot {
    #[serde(default)]
    access_programs: Option<Value>,
    // The pinned contract permits omission, but does not permit explicit null.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prompt_cache_options: Option<Value>,
    #[serde(flatten)]
    fields: Map<String, Value>,
}

#[derive(Deserialize)]
struct CompleteUsage {
    input_tokens: Number,
    input_tokens_details: InputTokenDetails,
    output_tokens: Number,
    output_tokens_details: OutputTokenDetails,
    total_tokens: Number,
}

#[derive(Deserialize)]
struct InputTokenDetails {
    cached_tokens: Number,
    cache_write_tokens: Number,
}

#[derive(Deserialize)]
struct OutputTokenDetails {
    reasoning_tokens: Number,
}

impl CompleteUsage {
    fn matches(value: &Value) -> bool {
        let Ok(usage) = serde_json::from_value::<Self>(value.clone()) else {
            return false;
        };
        [
            usage.input_tokens,
            usage.input_tokens_details.cached_tokens,
            usage.input_tokens_details.cache_write_tokens,
            usage.output_tokens,
            usage.output_tokens_details.reasoning_tokens,
            usage.total_tokens,
        ]
        .iter()
        // JSON Schema's integer type also permits an integral decimal number.
        .all(|count| {
            count.is_i64() || count.is_u64() || count.as_f64().is_some_and(|n| n.fract() == 0.0)
        })
    }
}

impl ResponseSnapshot {
    fn normalize_usage(&mut self) -> Result<(), AdapterError> {
        let Some(usage) = self.fields.get("usage") else {
            return Ok(());
        };
        if usage.is_null() || CompleteUsage::matches(usage) {
            return Ok(());
        }
        let usage = usage.clone();
        // Preserve native counters and costs without inventing missing token details.
        // The compatible monitor has already observed this original snapshot.
        let extension = self
            .fields
            .entry("muxwing")
            .or_insert_with(|| Value::Object(Map::new()));
        if extension.is_null() {
            *extension = Value::Object(Map::new());
        }
        let extension = extension
            .as_object_mut()
            .ok_or(AdapterError::InvalidResponse)?;
        if extension
            .get("provider_usage")
            .is_some_and(|existing| existing != &usage)
        {
            return Err(AdapterError::InvalidResponse);
        }
        extension.insert("provider_usage".into(), usage);
        self.fields.insert("usage".into(), Value::Null);
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct ResponseEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    response: Option<ResponseSnapshot>,
    #[serde(flatten)]
    fields: Map<String, Value>,
}

fn normalize_event(mut event: SseEvent) -> Result<SseEvent, AdapterError> {
    let mut value: ResponseEvent =
        serde_json::from_str(&event.data).map_err(|_| AdapterError::InvalidEvent)?;
    if let Some(response) = &mut value.response {
        response
            .normalize_usage()
            .map_err(|_| AdapterError::InvalidEvent)?;
    }
    event.data = serde_json::to_string(&value).map_err(|_| AdapterError::InvalidEvent)?;
    Ok(event)
}

impl ResponseDecoder for ResponsesDecoder {
    fn error_decoder(&self, status: u16, headers: &HeaderMap) -> Option<&dyn ErrorDecoder> {
        crate::errors::openrouter_error_decoder(status, headers)
    }

    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        self.compatible.mode(headers)
    }

    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        // Observe native usage before normalization. Missing cache-write usage
        // remains unknown; it must not be synthesized to satisfy a schema.
        self.compatible.decode_buffered(body.clone())?;
        let mut response: ResponseSnapshot =
            serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        response.normalize_usage()?;
        let body = serde_json::to_vec(&response).map_err(|_| AdapterError::InvalidResponse)?;
        Ok(DecodedResponse::Json(body.into()))
    }

    fn stream(&mut self, chunk: Bytes) -> Result<StreamChunk, AdapterError> {
        let mut bytes = BytesMut::new();
        for event in self.compatible.frames(&chunk)? {
            if event.data == "[DONE]" {
                let terminal = self
                    .pending_terminal
                    .take()
                    .ok_or(AdapterError::InvalidEvent)?;
                encode_event(&mut bytes, &terminal);
                self.terminated = true;
            } else {
                self.compatible.observe(&event)?;
                let event = normalize_event(event)?;
                if self.compatible.terminal() {
                    self.pending_terminal = Some(event);
                } else {
                    encode_event(&mut bytes, &event);
                }
            }
        }
        Ok(StreamChunk {
            has_output: self.compatible.has_output() && !bytes.is_empty(),
            bytes: bytes.freeze(),
            terminal: self.terminated,
        })
    }

    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        self.compatible.finish_stream()?;
        let mut bytes = BytesMut::new();
        if let Some(terminal) = self.pending_terminal.take() {
            encode_event(&mut bytes, &terminal);
            self.terminated = true;
        }
        Ok(bytes.freeze())
    }

    fn metadata(&self) -> &ResponseMetadata {
        self.compatible.metadata()
    }
}
