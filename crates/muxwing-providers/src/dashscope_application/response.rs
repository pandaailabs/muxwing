use super::request::{EXTENSION, Parameters};
use crate::sse::SseDecoder;
use bytes::Bytes;
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::{
    protocol::{
        chat::{
            AssistantMessage, AssistantRole, ChatChoice, ChatObject, ChatResponse, ChatUsage,
            ChoiceBody, FinishReason,
        },
        sse::StreamDecoder,
    },
    providers::{
        AdapterError, DecodedResponse, OpenAiRequest, ResponseDecoder, ResponseMetadata,
        ResponseMode, StreamChunk, TokenUsage,
    },
};
use serde::Deserialize;
use serde_json::{Map, Value};

#[derive(Deserialize)]
struct Envelope {
    request_id: Option<String>,
    code: Option<String>,
    output: Option<Output>,
    usage: Option<Value>,
}

#[derive(Deserialize)]
struct Output {
    text: Option<String>,
    finish_reason: Option<String>,
    session_id: Option<String>,
    // Includes thoughts, document references, images and future native metadata.
    #[serde(flatten)]
    extras: Map<String, Value>,
}

#[derive(Deserialize)]
struct Usage {
    models: Vec<ModelUsage>,
}
#[derive(Deserialize)]
struct ModelUsage {
    model_id: Option<String>,
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
}

pub(super) struct ApplicationResponse {
    framing: SseDecoder,
    metadata: ResponseMetadata,
    id: String,
    model: String,
    created: u64,
    streaming: bool,
    incremental: bool,
    include_usage: bool,
    started: bool,
    terminal: bool,
    finished: bool,
    session: Option<String>,
    binding: Option<String>,
    cumulative_text: String,
    max_event_bytes: usize,
}

impl ApplicationResponse {
    pub fn new(request: &OpenAiRequest, max_event_bytes: usize) -> Self {
        let parameters = Parameters::parse(request).ok();
        Self {
            framing: SseDecoder::new(max_event_bytes),
            metadata: Default::default(),
            id: format!("chatcmpl-{}", uuid::Uuid::new_v4()),
            model: request.model.clone(),
            created: muxwing_core::usage::now_ms() / 1000,
            streaming: request.stream == Some(true),
            incremental: parameters
                .as_ref()
                .and_then(|p| p.native.incremental_output)
                .unwrap_or(true),
            include_usage: parameters
                .as_ref()
                .and_then(|p| p.chat.stream_options.as_ref())
                .is_some_and(|p| p.include_usage),
            started: false,
            terminal: false,
            finished: false,
            session: None,
            binding: None,
            cumulative_text: String::new(),
            max_event_bytes,
        }
    }

    pub fn with_binding(mut self, binding: String) -> Self {
        self.binding = Some(binding);
        self
    }

    fn usage(&mut self, raw: Value) -> Result<(), AdapterError> {
        let usage: Usage =
            serde_json::from_value(raw.clone()).map_err(|_| AdapterError::InvalidResponse)?;
        // Each event is the current complete usage snapshot, including repeated model
        // invocations in a workflow. Sum within a snapshot, never across SSE events.
        let mut input = (!usage.models.is_empty()).then_some(0u64);
        let mut output = input;
        for model in &usage.models {
            input = sum(input, model.input_tokens)?;
            output = sum(output, model.output_tokens)?;
        }
        let total = sum(input, output)?;
        self.metadata.usage = TokenUsage {
            input,
            output,
            total,
            raw: Some(raw),
            ..Default::default()
        };
        self.metadata.actual_model = usage
            .models
            .first()
            .and_then(|m| m.model_id.clone())
            .filter(|id| usage.models.iter().all(|m| m.model_id.as_ref() == Some(id)));
        Ok(())
    }

    fn chat_usage(&self) -> Option<ChatUsage> {
        let usage = &self.metadata.usage;
        Some(ChatUsage {
            prompt_tokens: usage.input?,
            completion_tokens: usage.output?,
            total_tokens: usage.total?,
            prompt_tokens_details: None,
            completion_tokens_details: None,
        })
    }

    fn envelope(&self, choices: Vec<ChatChoice>) -> ChatResponse {
        ChatResponse {
            id: self.id.clone(),
            object: if self.streaming {
                ChatObject::Chunk
            } else {
                ChatObject::Completion
            },
            created: self.created,
            model: self.model.clone(),
            choices,
            usage: None,
        }
    }

    fn convert(&mut self, body: &[u8]) -> Result<ChatResponse, AdapterError> {
        if self.terminal {
            return Err(AdapterError::AfterTerminal);
        }
        let native: Envelope =
            serde_json::from_slice(body).map_err(|_| AdapterError::InvalidResponse)?;
        if let Some(raw) = native.usage {
            self.usage(raw)?;
        }
        if let Some(id) = native.request_id {
            if id.is_empty()
                || self
                    .metadata
                    .response_id
                    .as_ref()
                    .is_some_and(|previous| previous != &id)
            {
                return Err(AdapterError::InvalidResponse);
            }
            self.metadata.response_id = Some(id);
        }
        if native.code.is_some_and(|code| !code.is_empty()) {
            self.metadata.failed = true;
            return Err(AdapterError::InvalidResponse);
        }
        let mut output = native.output.ok_or(AdapterError::InvalidResponse)?;
        if let Some(session) = output.session_id {
            if session.is_empty()
                || self
                    .session
                    .as_ref()
                    .is_some_and(|previous| previous != &session)
            {
                return Err(AdapterError::InvalidResponse);
            }
            self.session = Some(session);
        }
        if let Some(session) = &self.session {
            output
                .extras
                .insert("session_id".into(), Value::String(session.clone()));
            if let Some(binding) = &self.binding {
                output
                    .extras
                    .insert("binding".into(), Value::String(binding.clone()));
            }
        }
        if let Some(id) = &self.metadata.response_id {
            output
                .extras
                .insert("request_id".into(), Value::String(id.clone()));
        }
        let finish = match output.finish_reason.as_deref() {
            Some("stop") => Some(FinishReason::Stop),
            Some("length") => Some(FinishReason::Length),
            Some("content_filter") => Some(FinishReason::ContentFilter),
            None | Some("null") => None,
            _ => return Err(AdapterError::InvalidResponse),
        };
        if !self.streaming && finish.is_none() {
            return Err(AdapterError::MissingTerminal);
        }
        let text = if self.streaming && !self.incremental {
            match output.text {
                Some(text) => {
                    let suffix = text
                        .strip_prefix(&self.cumulative_text)
                        .ok_or(AdapterError::InvalidResponse)?
                        .to_owned();
                    self.cumulative_text = text;
                    Some(suffix)
                }
                None => None,
            }
        } else {
            output.text
        };
        let extra = (!output.extras.is_empty()).then(|| {
            Value::Object(Map::from_iter([(
                EXTENSION.into(),
                Value::Object(output.extras),
            )]))
        });
        let message = AssistantMessage {
            role: (!self.started).then_some(AssistantRole::Assistant),
            content: if self.streaming {
                text
            } else {
                Some(text.unwrap_or_default())
            },
            extra_content: extra,
            ..Default::default()
        };
        let mut response = self.envelope(vec![ChatChoice {
            index: 0,
            finish_reason: finish,
            logprobs: None,
            body: if self.streaming {
                ChoiceBody::Delta { delta: message }
            } else {
                ChoiceBody::Message { message }
            },
        }]);
        response.usage = if self.streaming {
            self.include_usage.then_some(None)
        } else {
            self.chat_usage().map(Some)
        };
        self.started = true;
        self.terminal = finish.is_some();
        Ok(response)
    }

    fn event(&self, value: &ChatResponse, output: &mut Vec<u8>) -> Result<(), AdapterError> {
        let start = output.len();
        output.extend_from_slice(b"data: ");
        serde_json::to_writer(&mut *output, value).map_err(|_| AdapterError::InvalidResponse)?;
        output.extend_from_slice(b"\n\n");
        if output.len() - start > self.max_event_bytes {
            return Err(muxwing_core::protocol::sse::DecodeError::TooLarge.into());
        }
        Ok(())
    }
}

fn sum(left: Option<u64>, right: Option<u64>) -> Result<Option<u64>, AdapterError> {
    match (left, right) {
        (Some(left), Some(right)) => left
            .checked_add(right)
            .map(Some)
            .ok_or(AdapterError::InvalidResponse),
        _ => Ok(None),
    }
}

impl ResponseDecoder for ApplicationResponse {
    fn error_decoder(
        &self,
        status: u16,
        headers: &HeaderMap,
    ) -> Option<&dyn muxwing_core::providers::ErrorDecoder> {
        crate::errors::dashscope_error_decoder(status, headers)
    }

    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        let media = headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .map(str::trim);
        match media {
            Some(value) if self.streaming && value.eq_ignore_ascii_case("text/event-stream") => {
                Ok(ResponseMode::Sse)
            }
            Some(value) if !self.streaming && value.eq_ignore_ascii_case("application/json") => {
                Ok(ResponseMode::Buffered)
            }
            _ => Err(AdapterError::InvalidResponse),
        }
    }

    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        if self.streaming {
            return Err(AdapterError::InvalidResponse);
        }
        let converted = self.convert(&body)?;
        Ok(DecodedResponse::Json(Bytes::from(
            serde_json::to_vec(&converted).map_err(|_| AdapterError::InvalidResponse)?,
        )))
    }

    fn stream(&mut self, chunk: Bytes) -> Result<StreamChunk, AdapterError> {
        if !self.streaming {
            return Err(AdapterError::InvalidResponse);
        }
        let events = self.framing.feed(&chunk)?;
        let mut bytes = Vec::new();
        for event in events {
            let converted = self.convert(event.data.as_bytes())?;
            self.event(&converted, &mut bytes)?;
        }
        Ok(StreamChunk {
            has_output: !bytes.is_empty(),
            bytes: bytes.into(),
            terminal: self.terminal,
        })
    }

    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        self.framing.finish()?;
        if !self.streaming || !self.terminal {
            return Err(AdapterError::MissingTerminal);
        }
        if self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        let mut bytes = Vec::new();
        if self.include_usage {
            let mut response = self.envelope(vec![]);
            response.usage = Some(self.chat_usage());
            self.event(&response, &mut bytes)?;
        }
        bytes.extend_from_slice(b"data: [DONE]\n\n");
        self.finished = true;
        Ok(bytes.into())
    }

    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}
