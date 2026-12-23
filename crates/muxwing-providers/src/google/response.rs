use super::{continuation, usage};
use crate::sse::SseDecoder;
use bytes::Bytes;
use google_cloud_aiplatform_v1::model::{
    GenerateContentResponse, Part, candidate::FinishReason as GoogleFinishReason,
    generate_content_response::prompt_feedback::BlockedReason, part::Data,
};
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::providers::DecodedResponse;
use muxwing_core::{
    protocol::{
        chat::{
            AssistantMessage, AssistantRole, ChatChoice, ChatObject, ChatParameters, ChatResponse,
            ChoiceBody, FinishReason, FunctionCall, FunctionToolType, ToolCall,
        },
        sse::StreamDecoder,
    },
    providers::{
        AdapterError, OpenAiRequest, ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk,
    },
};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Default)]
struct CandidateState {
    started: bool,
    finished: bool,
    calls: usize,
}

pub(super) struct GoogleChatResponse {
    pub(super) cache_recovery: Option<super::context_cache::Recovery>,
    decoder: SseDecoder,
    metadata: ResponseMetadata,
    candidates: BTreeMap<i32, CandidateState>,
    id: String,
    model: String,
    created: u64,
    stream: bool,
    include_usage: bool,
    legacy_functions: bool,
    emitted: bool,
    finished: bool,
    expected_candidates: i32,
    max_event_bytes: usize,
}

impl GoogleChatResponse {
    pub(super) fn new(request: &OpenAiRequest, max_event_bytes: usize) -> Self {
        // prepare() validates parameters before transport constructs the decoder.
        let parameters = ChatParameters::parse(request).ok();
        Self {
            cache_recovery: None,
            decoder: SseDecoder::new(max_event_bytes),
            metadata: ResponseMetadata::default(),
            candidates: BTreeMap::new(),
            id: format!("chatcmpl-{}", uuid::Uuid::new_v4()),
            model: request.model.clone(),
            created: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            stream: request.stream == Some(true),
            include_usage: parameters
                .as_ref()
                .and_then(|v| v.stream_options.as_ref())
                .is_some_and(|v| v.include_usage),
            legacy_functions: parameters.as_ref().is_some_and(|v| v.functions.is_some()),
            emitted: false,
            finished: false,
            expected_candidates: parameters.and_then(|v| v.n).unwrap_or(1),
            max_event_bytes,
        }
    }

    fn envelope(&self, choices: Vec<ChatChoice>, streaming: bool) -> ChatResponse {
        ChatResponse {
            id: self.id.clone(),
            object: if streaming {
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

    fn observe(&mut self, value: Value) -> Result<GenerateContentResponse, AdapterError> {
        #[derive(serde::Deserialize)]
        struct ErrorEnvelope {
            error: Option<Value>,
        }
        usage::observe(&mut self.metadata.usage, &value);
        let error: ErrorEnvelope =
            serde_json::from_value(value.clone()).map_err(|_| AdapterError::InvalidResponse)?;
        if error.error.is_some() {
            self.metadata.failed = true;
            return Err(AdapterError::InvalidResponse);
        }
        let native: GenerateContentResponse =
            serde_json::from_value(value).map_err(|_| AdapterError::InvalidResponse)?;
        if !native.model_version.is_empty() {
            self.metadata.actual_model = Some(native.model_version.clone());
            if !self.emitted {
                self.model = native.model_version.clone();
            }
        }
        if !native.response_id.is_empty() {
            if self
                .metadata
                .response_id
                .as_ref()
                .is_some_and(|id| *id != native.response_id)
            {
                return Err(AdapterError::InvalidResponse);
            }
            self.metadata.response_id = Some(native.response_id.clone());
            if !self.emitted {
                self.id = native.response_id.clone();
            }
        }
        if !self.emitted
            && let Some(time) = &native.create_time
        {
            self.created =
                u64::try_from(time.seconds()).map_err(|_| AdapterError::InvalidResponse)?;
        }
        Ok(native)
    }

    fn convert(
        &mut self,
        value: Value,
        streaming: bool,
    ) -> Result<Option<ChatResponse>, AdapterError> {
        let native = self.observe(value)?;
        let mut choices = Vec::new();
        for candidate in native.candidates {
            let index = candidate.index;
            if index < 0 || index >= self.expected_candidates {
                return Err(AdapterError::InvalidResponse);
            }
            let state = self.candidates.entry(index).or_default();
            if state.finished {
                return Err(AdapterError::AfterTerminal);
            }
            let parts = candidate
                .content
                .map(|content| content.parts)
                .unwrap_or_default();
            let message = map_parts(
                parts,
                state,
                &self.id,
                index,
                streaming,
                self.legacy_functions,
            )?;
            let finish = finish_reason(
                &candidate.finish_reason,
                state.calls > 0,
                self.legacy_functions,
            )?;
            if !streaming && finish.is_none() {
                return Err(AdapterError::MissingTerminal);
            }
            state.finished = finish.is_some();
            state.started = true;
            choices.push(choice(index, message, finish, streaming));
        }
        if choices.is_empty()
            && native
                .prompt_feedback
                .is_some_and(|feedback| feedback.block_reason != BlockedReason::Unspecified)
        {
            if !self.candidates.is_empty() {
                return Err(AdapterError::AfterTerminal);
            }
            self.candidates.insert(
                0,
                CandidateState {
                    started: true,
                    finished: true,
                    calls: 0,
                },
            );
            choices.push(choice(
                0,
                AssistantMessage {
                    role: Some(AssistantRole::Assistant),
                    ..Default::default()
                },
                Some(FinishReason::ContentFilter),
                streaming,
            ));
        }
        if choices.is_empty() && streaming {
            return Ok(None);
        }
        if choices.is_empty() {
            return Err(AdapterError::InvalidResponse);
        }
        let mut output = self.envelope(choices, streaming);
        if !streaming {
            output.usage = usage::openai(&self.metadata.usage).map(Some);
        } else if self.include_usage {
            output.usage = Some(None);
        }
        self.emitted = true;
        Ok(Some(output))
    }

    fn write_event(&self, value: &ChatResponse, output: &mut Vec<u8>) -> Result<(), AdapterError> {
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

fn choice(
    index: i32,
    message: AssistantMessage,
    finish_reason: Option<FinishReason>,
    streaming: bool,
) -> ChatChoice {
    ChatChoice {
        index,
        finish_reason,
        logprobs: None,
        body: if streaming {
            ChoiceBody::Delta { delta: message }
        } else {
            ChoiceBody::Message { message }
        },
    }
}

fn map_parts(
    parts: Vec<Part>,
    state: &mut CandidateState,
    id: &str,
    index: i32,
    streaming: bool,
    legacy: bool,
) -> Result<AssistantMessage, AdapterError> {
    let mut message = AssistantMessage::default();
    if !state.started || !streaming {
        message.role = Some(AssistantRole::Assistant);
    }
    let mut text = String::new();
    let mut thought = String::new();
    let mut calls = Vec::new();
    for part in &parts {
        match &part.data {
            Some(Data::Text(content)) => {
                if part.thought {
                    thought.push_str(content);
                } else {
                    text.push_str(content);
                }
            }
            Some(Data::FunctionCall(function)) => {
                if function.name.is_empty()
                    || !function.partial_args.is_empty()
                    || function.will_continue
                {
                    return Err(AdapterError::InvalidResponse);
                }
                let function = FunctionCall {
                    name: function.name.clone(),
                    extensions: Default::default(),
                    arguments: serde_json::to_string(&function.args.clone().unwrap_or_default())
                        .map_err(|_| AdapterError::InvalidResponse)?,
                };
                if legacy {
                    if state.calls != 0 {
                        return Err(AdapterError::InvalidResponse);
                    }
                    message.function_call = Some(function);
                } else {
                    calls.push(ToolCall {
                        id: format!("call_{id}_{index}_{}", state.calls),
                        kind: FunctionToolType::Function,
                        function,
                        index: streaming.then_some(state.calls),
                        extra_content: if part.thought_signature.is_empty() {
                            None
                        } else {
                            Some(continuation::encode_signature(&part.thought_signature)?)
                        },
                    });
                }
                state.calls += 1;
            }
            None if !part.thought_signature.is_empty() => {}
            _ => return Err(AdapterError::InvalidResponse),
        }
    }
    message.content = (!text.is_empty()).then_some(text);
    message.reasoning_content = (!thought.is_empty()).then_some(thought);
    message.tool_calls = (!calls.is_empty()).then_some(calls);
    if !parts.is_empty() {
        message.extra_content = Some(continuation::encode_parts(parts)?);
    }
    Ok(message)
}

impl ResponseDecoder for GoogleChatResponse {
    fn recover_rejection(
        &mut self,
        status: u16,
        _headers: &HeaderMap,
        body: &[u8],
    ) -> Option<muxwing_core::providers::UpstreamRequest> {
        self.cache_recovery.as_mut()?.reject(status, body)
    }
    fn error_decoder(
        &self,
        status: u16,
        headers: &HeaderMap,
    ) -> Option<&dyn muxwing_core::providers::ErrorDecoder> {
        crate::errors::google_error_decoder(status, headers)
    }

    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        let content_type = headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .map(str::trim);
        match (self.stream, content_type) {
            (true, Some(mime)) if mime.eq_ignore_ascii_case(super::SSE_MIME) => {
                Ok(ResponseMode::Sse)
            }
            (false, Some(mime)) if mime.eq_ignore_ascii_case(super::JSON_MIME) => {
                Ok(ResponseMode::Buffered)
            }
            _ => Err(AdapterError::InvalidResponse),
        }
    }
    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        if self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        let value = serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        let output = self
            .convert(value, false)?
            .ok_or(AdapterError::InvalidResponse)?;
        self.finished = true;
        Ok(DecodedResponse::Json(Bytes::from(
            serde_json::to_vec(&output).map_err(|_| AdapterError::InvalidResponse)?,
        )))
    }
    fn stream(&mut self, chunk: Bytes) -> Result<StreamChunk, AdapterError> {
        if self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        let mut output = Vec::new();
        let mut has_output = false;
        for event in self.decoder.feed(&chunk)? {
            let value =
                serde_json::from_str(&event.data).map_err(|_| AdapterError::InvalidEvent)?;
            if let Some(value) = self.convert(value, true)? {
                has_output |= value.choices.iter().any(|choice| {
                    let (ChoiceBody::Delta { delta: message } | ChoiceBody::Message { message }) =
                        &choice.body;
                    choice.finish_reason.is_some()
                        || [
                            &message.content,
                            &message.refusal,
                            &message.reasoning_content,
                        ]
                        .iter()
                        .any(|text| text.as_ref().is_some_and(|text| !text.is_empty()))
                        || message
                            .tool_calls
                            .as_ref()
                            .is_some_and(|calls| !calls.is_empty())
                        || message.function_call.is_some()
                        || message
                            .extra_content
                            .as_ref()
                            .is_some_and(|value| !value.is_null())
                });
                self.write_event(&value, &mut output)?;
            }
        }
        Ok(StreamChunk {
            has_output,
            bytes: Bytes::from(output),
            terminal: false,
        })
    }
    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        if self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        self.decoder.finish()?;
        if self.candidates.is_empty() || self.candidates.values().any(|state| !state.finished) {
            return Err(AdapterError::MissingTerminal);
        }
        let mut output = Vec::new();
        if self.include_usage
            && let Some(usage) = usage::openai(&self.metadata.usage)
        {
            let mut value = self.envelope(Vec::new(), true);
            value.usage = Some(Some(usage));
            self.write_event(&value, &mut output)?;
        }
        output.extend_from_slice(b"data: [DONE]\n\n");
        self.finished = true;
        Ok(Bytes::from(output))
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}

fn finish_reason(
    reason: &GoogleFinishReason,
    tools: bool,
    legacy: bool,
) -> Result<Option<FinishReason>, AdapterError> {
    Ok(match reason {
        GoogleFinishReason::Unspecified => None,
        GoogleFinishReason::Stop => Some(if tools {
            if legacy {
                FinishReason::FunctionCall
            } else {
                FinishReason::ToolCalls
            }
        } else {
            FinishReason::Stop
        }),
        GoogleFinishReason::MaxTokens => Some(FinishReason::Length),
        GoogleFinishReason::Safety
        | GoogleFinishReason::Recitation
        | GoogleFinishReason::Blocklist
        | GoogleFinishReason::ProhibitedContent
        | GoogleFinishReason::Spii
        | GoogleFinishReason::ModelArmor => Some(FinishReason::ContentFilter),
        _ => return Err(AdapterError::InvalidResponse),
    })
}
