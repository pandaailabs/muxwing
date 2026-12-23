//! OpenRouter chat usage trailers may repeat an already completed choice.
//! OpenAI's final usage chunk has empty choices; normalize that provider difference.
use crate::compatible::{CompatibleAdapter, CompatibleProvider, CompatibleResponse};
use bytes::{Bytes, BytesMut};
use http::HeaderMap;
use muxwing_core::{
    protocol::sse::SseEvent,
    providers::{
        AdapterContext, AdapterError, AttemptPolicy, DecodedResponse, OpenAiRequest, Operation,
        Provider, ProviderAdapter, ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk,
        UpstreamRequest,
    },
};
use serde::{Deserialize, de::IgnoredAny};
use serde_json::value::RawValue;
use std::collections::BTreeMap;

mod decisions;
mod images;
mod responses;
mod routing;
pub mod videos;
pub use decisions::OpenRouterDecisionsAdapter;

pub struct OpenRouterProvider {
    compatible: CompatibleProvider,
    chat: OpenRouterChatAdapter,
    responses: responses::OpenRouterResponsesAdapter,
    decisions: OpenRouterDecisionsAdapter,
    images: images::OpenRouterImageAdapter,
    edits: images::OpenRouterImageEditAdapter,
    video_generation: videos::OpenRouterVideoAdapter,
    video_retrieve: videos::OpenRouterVideoAdapter,
    video_delete: videos::OpenRouterVideoAdapter,
}
impl Default for OpenRouterProvider {
    fn default() -> Self {
        Self {
            compatible: Default::default(),
            chat: Default::default(),
            responses: Default::default(),
            decisions: Default::default(),
            images: Default::default(),
            edits: Default::default(),
            video_generation: videos::OpenRouterVideoAdapter(Operation::VideoGenerations),
            video_retrieve: videos::OpenRouterVideoAdapter(Operation::VideoRetrieve),
            video_delete: videos::OpenRouterVideoAdapter(Operation::VideoDelete),
        }
    }
}

impl Provider for OpenRouterProvider {
    fn adapter(&self, endpoint: Operation) -> Option<&dyn ProviderAdapter> {
        match endpoint {
            Operation::Chat => Some(&self.chat),
            Operation::Responses => Some(&self.responses),
            Operation::Decisions => Some(&self.decisions),
            Operation::VideoGenerations => Some(&self.video_generation),
            Operation::VideoRetrieve => Some(&self.video_retrieve),
            Operation::VideoDelete => Some(&self.video_delete),
            Operation::ImageGenerations => Some(&self.images),
            Operation::ImageEdits => Some(&self.edits),
            _ => self.compatible.adapter(endpoint),
        }
    }
}

#[derive(Default)]
pub struct OpenRouterChatAdapter;

impl ProviderAdapter for OpenRouterChatAdapter {
    fn supports_chat_parameter_mapping(&self) -> bool {
        true
    }
    fn prepare_mapped_attempt<'a>(
        &'a self,
        context: muxwing_core::providers::PreparationContext<'a>,
        request: &'a OpenAiRequest,
        mapping: &'a muxwing_core::providers::ChatParameterMapping,
    ) -> muxwing_core::providers::AttemptPreparation<'a> {
        use muxwing_core::providers::{AttemptPreparation, PreparedAttempt};
        AttemptPreparation::Ready(
            routing::prepare_mapped(Operation::Chat, context.adapter, request, mapping).map(
                |upstream| PreparedAttempt {
                    request: upstream,
                    decoder: self.response_decoder(request, context.max_event_bytes),
                },
            ),
        )
    }
    fn validate_request(&self, _: &str, request: &OpenAiRequest) -> Result<(), AdapterError> {
        routing::validate(request)
    }
    fn attempt_policy(&self, request: &OpenAiRequest) -> AttemptPolicy {
        // OpenRouter's reasoning control only tunes inference. It does not
        // enable hosted tools; keep checking every other request extension.
        let mut replay_request = request.clone();
        replay_request.fields.remove("reasoning");
        CompatibleAdapter::new(Operation::Chat).attempt_policy(&replay_request)
    }
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        routing::prepare(Operation::Chat, context, request)
    }

    fn response_decoder(
        &self,
        _: &OpenAiRequest,
        max_event_bytes: usize,
    ) -> Box<dyn ResponseDecoder> {
        Box::new(OpenRouterResponse {
            compatible: CompatibleResponse::new(Operation::Chat, max_event_bytes),
            completed: BTreeMap::new(),
            remaining_state_bytes: max_event_bytes,
        })
    }
}

struct OpenRouterResponse {
    compatible: CompatibleResponse,
    completed: BTreeMap<u64, String>,
    remaining_state_bytes: usize,
}

// Project the fields needed for normalization. Original event JSON and unknown
// provider fields remain intact; only the choices array of a trailer is changed.
#[derive(Deserialize)]
struct ChatChunk<'a> {
    #[serde(default, borrow)]
    choices: Vec<Choice<'a>>,
    #[serde(borrow)]
    usage: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct Choice<'a> {
    index: u64,
    finish_reason: Option<&'a str>,
    #[serde(borrow)]
    delta: &'a RawValue,
    #[serde(borrow)]
    logprobs: Option<&'a RawValue>,
    #[serde(rename = "native_finish_reason")]
    _native_finish_reason: Option<&'a str>,
    #[serde(flatten)]
    extensions: BTreeMap<String, IgnoredAny>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EmptyTrailerDelta<'a> {
    role: Option<&'a str>,
    content: Option<&'a str>,
    reasoning: Option<&'a str>,
    reasoning_content: Option<&'a str>,
    refusal: Option<&'a str>,
}

impl EmptyTrailerDelta<'_> {
    fn matches(raw: &RawValue) -> bool {
        serde_json::from_str::<EmptyTrailerDelta<'_>>(raw.get()).is_ok_and(|delta| {
            delta.role.is_none_or(|role| role == "assistant")
                && [
                    delta.content,
                    delta.reasoning,
                    delta.reasoning_content,
                    delta.refusal,
                ]
                .iter()
                .all(|field| field.is_none_or(str::is_empty))
        })
    }
}

impl OpenRouterResponse {
    fn normalize(&mut self, event: &mut SseEvent) -> Result<(), AdapterError> {
        if event.data == "[DONE]" {
            return Ok(());
        }
        let chunk: ChatChunk<'_> =
            serde_json::from_str(&event.data).map_err(|_| AdapterError::InvalidEvent)?;
        let mut keep = Vec::with_capacity(chunk.choices.len());
        for choice in &chunk.choices {
            if let Some(reason) = self.completed.get(&choice.index) {
                // Never discard late text, tool arguments or continuation data.
                if chunk.usage.is_none()
                    || choice.finish_reason != Some(reason.as_str())
                    || !EmptyTrailerDelta::matches(choice.delta)
                    || choice.logprobs.is_some()
                    || !choice.extensions.is_empty()
                {
                    return Err(AdapterError::AfterTerminal);
                }
                keep.push(false);
            } else {
                if let Some(reason) = choice.finish_reason {
                    // Bound accumulated per-choice state by the configured event budget.
                    self.remaining_state_bytes = self
                        .remaining_state_bytes
                        .checked_sub(size_of::<(u64, String)>() + reason.len())
                        .ok_or(AdapterError::InvalidEvent)?;
                    self.completed.insert(choice.index, reason.to_owned());
                }
                keep.push(true);
            }
        }
        if keep.iter().all(|keep| *keep) {
            return Ok(());
        }
        let mut envelope: BTreeMap<String, Box<RawValue>> =
            serde_json::from_str(&event.data).map_err(|_| AdapterError::InvalidEvent)?;
        let choices = envelope
            .get_mut("choices")
            .ok_or(AdapterError::InvalidEvent)?;
        let mut raw_choices: Vec<Box<RawValue>> =
            serde_json::from_str(choices.get()).map_err(|_| AdapterError::InvalidEvent)?;
        let mut keep = keep.into_iter();
        raw_choices.retain(|_| keep.next().unwrap_or(false));
        *choices = serde_json::value::to_raw_value(&raw_choices)
            .map_err(|_| AdapterError::InvalidEvent)?;
        event.data = serde_json::to_string(&envelope).map_err(|_| AdapterError::InvalidEvent)?;
        Ok(())
    }
}

impl ResponseDecoder for OpenRouterResponse {
    fn error_decoder(
        &self,
        status: u16,
        headers: &HeaderMap,
    ) -> Option<&dyn muxwing_core::providers::ErrorDecoder> {
        crate::errors::openrouter_error_decoder(status, headers)
    }
    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        self.compatible.mode(headers)
    }

    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        self.compatible.decode_buffered(body)
    }

    fn stream(&mut self, chunk: Bytes) -> Result<StreamChunk, AdapterError> {
        let events = self.compatible.events(&chunk)?;
        let has_output = self.compatible.has_output();
        let mut bytes = BytesMut::new();
        for mut event in events {
            self.normalize(&mut event)?;
            encode_event(&mut bytes, &event);
        }
        Ok(StreamChunk {
            bytes: bytes.freeze(),
            has_output,
            terminal: self.compatible.terminal(),
        })
    }

    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        self.compatible.finish_stream()
    }

    fn metadata(&self) -> &ResponseMetadata {
        self.compatible.metadata()
    }
}

fn encode_event(bytes: &mut BytesMut, event: &SseEvent) {
    for (name, value) in [
        ("event", event.event.as_deref()),
        ("id", event.id.as_deref()),
    ] {
        if let Some(value) = value {
            bytes.extend_from_slice(name.as_bytes());
            bytes.extend_from_slice(b": ");
            bytes.extend_from_slice(value.as_bytes());
            bytes.extend_from_slice(b"\n");
        }
    }
    for line in event.data.split('\n') {
        bytes.extend_from_slice(b"data: ");
        bytes.extend_from_slice(line.as_bytes());
        bytes.extend_from_slice(b"\n");
    }
    bytes.extend_from_slice(b"\n");
}
