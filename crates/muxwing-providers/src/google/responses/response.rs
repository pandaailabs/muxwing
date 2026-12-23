use super::super::{continuation, usage};
use crate::sse::SseDecoder;
use bytes::Bytes;
use google_cloud_aiplatform_v1::model::{
    GenerateContentResponse, Part, candidate::FinishReason,
    generate_content_response::prompt_feedback::BlockedReason, part::Data,
};
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::{
    protocol::{responses::*, sse::StreamDecoder},
    providers::{
        AdapterError, DecodedResponse, OpenAiRequest, ResponseDecoder, ResponseMetadata,
        ResponseMode, StreamChunk,
    },
};
use serde_json::Value;

pub(super) struct GoogleResponsesResponse {
    parameters: Option<ResponseParameters>,
    metadata: ResponseMetadata,
    id: String,
    model: String,
    created: u64,
    output: Vec<ResponseOutputItem>,
    incomplete: Option<ResponseIncompleteReason>,
    native_finished: bool,
    finished: bool,
    decoder: SseDecoder,
    stream: bool,
    emitted: bool,
    sequence: u64,
    output_bytes: usize,
    max_event_bytes: usize,
    crypto: Option<super::encrypted::Crypto>,
}

impl GoogleResponsesResponse {
    pub(super) fn new(request: &OpenAiRequest, max_event_bytes: usize) -> Self {
        let id = format!("resp_{}", uuid::Uuid::new_v4().simple());
        Self {
            parameters: super::request::parse(request).ok(),
            metadata: ResponseMetadata {
                response_id: Some(id.clone()),
                actual_model: Some(request.model.clone()),
                ..Default::default()
            },
            id,
            model: request.model.clone(),
            created: muxwing_core::usage::now_ms() / 1000,
            output: Vec::new(),
            incomplete: None,
            native_finished: false,
            finished: false,
            decoder: SseDecoder::new(max_event_bytes),
            stream: request.stream == Some(true),
            emitted: false,
            sequence: 0,
            output_bytes: 0,
            max_event_bytes,
            crypto: None,
        }
    }

    pub(super) fn with_crypto(mut self, crypto: Option<super::encrypted::Crypto>) -> Self {
        self.crypto = crypto;
        self
    }

    fn map_part(&self, part: Part) -> Result<Vec<ResponseOutputItem>, AdapterError> {
        let mut visible = map_part(part.clone())?;
        let summary = if part.thought
            && self
                .parameters
                .as_ref()
                .is_some_and(super::request::summaries)
        {
            match &part.data {
                Some(Data::Text(text)) if !text.is_empty() => {
                    vec![ResponseReasoningSummary::SummaryText { text: text.clone() }]
                }
                _ => Vec::new(),
            }
        } else {
            Vec::new()
        };
        let Some(crypto) = &self.crypto else {
            if self
                .parameters
                .as_ref()
                .is_some_and(super::request::summaries)
                && let Some(ResponseOutputItem::Reasoning(item)) = &mut visible
            {
                item.content = None;
                item.summary = summary;
            }
            return Ok(visible.into_iter().collect());
        };
        match &mut visible {
            Some(ResponseOutputItem::Message(message)) => message.extensions.clear(),
            Some(ResponseOutputItem::FunctionCall(call)) => call.extensions.clear(),
            Some(ResponseOutputItem::Reasoning(_)) => visible = None,
            None => return Ok(Vec::new()),
        }
        if !part.thought && part.thought_signature.is_empty() {
            return Ok(visible.into_iter().collect());
        }
        let state = crypto.seal(part, visible.as_ref(), summary)?;
        Ok(std::iter::once(state).chain(visible).collect())
    }

    fn observe(&mut self, value: Value) -> Result<(), AdapterError> {
        usage::observe(&mut self.metadata.usage, &value);
        if value.get("error").is_some_and(|value| !value.is_null()) {
            self.metadata.failed = true;
            return Err(AdapterError::InvalidResponse);
        }
        let native: GenerateContentResponse =
            serde_json::from_value(value).map_err(|_| AdapterError::InvalidResponse)?;
        if !native.response_id.is_empty() {
            if self.emitted && native.response_id != self.id {
                return Err(AdapterError::InvalidResponse);
            }
            self.id = native.response_id.clone();
            self.metadata.response_id = Some(native.response_id);
        }
        if !native.model_version.is_empty() {
            if self.emitted && native.model_version != self.model {
                return Err(AdapterError::InvalidResponse);
            }
            self.model = native.model_version.clone();
            self.metadata.actual_model = Some(native.model_version);
        }
        if let Some(time) = native.create_time {
            let created =
                u64::try_from(time.seconds()).map_err(|_| AdapterError::InvalidResponse)?;
            if self.emitted && created != self.created {
                return Err(AdapterError::InvalidResponse);
            }
            self.created = created;
        }
        let mut seen_candidate = false;
        for candidate in native.candidates {
            if candidate.index != 0 || seen_candidate {
                return Err(AdapterError::InvalidResponse);
            }
            seen_candidate = true;
            if self.native_finished {
                return Err(AdapterError::AfterTerminal);
            }
            for part in candidate
                .content
                .map(|value| value.parts)
                .unwrap_or_default()
            {
                for item in self.map_part(part)? {
                    if self.stream {
                        let bytes = serde_json::to_vec(&item)
                            .map_err(|_| AdapterError::InvalidResponse)?
                            .len();
                        let total = self
                            .output_bytes
                            .checked_add(bytes)
                            .ok_or(muxwing_core::protocol::sse::DecodeError::TooLarge)?;
                        if total > self.max_event_bytes {
                            return Err(muxwing_core::protocol::sse::DecodeError::TooLarge.into());
                        }
                        self.output_bytes = total;
                    }
                    self.output.push(item);
                }
            }
            match candidate.finish_reason {
                FinishReason::Unspecified => {}
                FinishReason::Stop => self.native_finished = true,
                FinishReason::MaxTokens => {
                    self.native_finished = true;
                    self.incomplete = Some(ResponseIncompleteReason::MaxOutputTokens);
                }
                FinishReason::Safety
                | FinishReason::Recitation
                | FinishReason::Blocklist
                | FinishReason::ProhibitedContent
                | FinishReason::Spii
                | FinishReason::ModelArmor => {
                    self.native_finished = true;
                    self.incomplete = Some(ResponseIncompleteReason::ContentFilter);
                }
                _ => return Err(AdapterError::InvalidResponse),
            }
        }
        if !seen_candidate
            && native
                .prompt_feedback
                .is_some_and(|feedback| feedback.block_reason != BlockedReason::Unspecified)
        {
            if self.native_finished || !self.output.is_empty() {
                return Err(AdapterError::AfterTerminal);
            }
            self.native_finished = true;
            self.incomplete = Some(ResponseIncompleteReason::ContentFilter);
        }
        self.metadata.partial = self.incomplete.is_some();
        Ok(())
    }

    fn snapshot(&self, final_response: bool) -> Result<ResponseSnapshot, AdapterError> {
        let parameters = self
            .parameters
            .as_ref()
            .ok_or(AdapterError::InvalidResponse)?;
        Ok(ResponseSnapshot {
            id: self.id.clone(),
            object: ResponseObject::Response,
            created_at: self.created,
            completed_at: (final_response && self.incomplete.is_none())
                .then(|| muxwing_core::usage::now_ms() / 1000),
            status: if !final_response {
                ResponseStatus::InProgress
            } else if self.incomplete.is_some() {
                ResponseStatus::Incomplete
            } else {
                ResponseStatus::Completed
            },
            access_programs: None,
            error: None,
            incomplete_details: self
                .incomplete
                .clone()
                .map(|reason| ResponseIncompleteDetails { reason }),
            instructions: parameters.instructions.clone(),
            model: self.model.clone(),
            output: self.output.clone(),
            parallel_tool_calls: true,
            previous_response_id: None,
            store: false,
            temperature: parameters.temperature,
            top_p: parameters.top_p,
            tool_choice: parameters
                .tool_choice
                .clone()
                .unwrap_or(ResponseToolChoice::Mode(ResponseToolChoiceMode::Auto)),
            tools: parameters.tools.clone().unwrap_or_default(),
            text: ResponseTextConfiguration {
                format: Some(
                    parameters
                        .text
                        .as_ref()
                        .and_then(|text| text.format.clone())
                        .unwrap_or(ResponseTextFormat::Text),
                ),
                extensions: Default::default(),
            },
            metadata: parameters.metadata.clone().unwrap_or_default(),
            max_output_tokens: parameters.max_output_tokens,
            // Vertex does not report cache-write tokens required by the pinned ResponseUsage.
            usage: None,
            muxwing: self
                .metadata
                .usage
                .raw
                .clone()
                .map(|provider_usage| ResponseProviderMetadata { provider_usage }),
        })
    }

    fn write_event(
        &mut self,
        kind: ResponseEventKind,
        output: &mut Vec<u8>,
    ) -> Result<(), AdapterError> {
        let value = serde_json::to_value(ResponseEvent {
            sequence_number: self.sequence,
            kind,
        })
        .map_err(|_| AdapterError::InvalidResponse)?;
        let name = value
            .get("type")
            .and_then(Value::as_str)
            .ok_or(AdapterError::InvalidResponse)?;
        let json = serde_json::to_vec(&value).map_err(|_| AdapterError::InvalidResponse)?;
        if name
            .len()
            .saturating_add(json.len())
            .saturating_add(b"event: \ndata: \n\n".len())
            > self.max_event_bytes
        {
            return Err(muxwing_core::protocol::sse::DecodeError::TooLarge.into());
        }
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or(AdapterError::InvalidResponse)?;
        output.extend_from_slice(b"event: ");
        output.extend_from_slice(name.as_bytes());
        output.extend_from_slice(b"\ndata: ");
        output.extend_from_slice(&json);
        output.extend_from_slice(b"\n\n");
        Ok(())
    }

    fn start_events(&mut self, output: &mut Vec<u8>) -> Result<(), AdapterError> {
        if self.emitted {
            return Ok(());
        }
        let mut response = self.snapshot(false)?;
        response.output.clear();
        response.incomplete_details = None;
        self.write_event(
            ResponseEventKind::Created {
                response: response.clone(),
            },
            output,
        )?;
        self.write_event(ResponseEventKind::InProgress { response }, output)?;
        self.emitted = true;
        Ok(())
    }
}

fn map_part(part: Part) -> Result<Option<ResponseOutputItem>, AdapterError> {
    let extensions = Extensions::from([(
        "extra_content".into(),
        continuation::encode_parts(vec![part.clone()])?,
    )]);
    Ok(match &part.data {
        Some(Data::Text(text)) if part.thought => Some(reasoning(extensions, Some(text.clone()))),
        Some(Data::Text(text)) if text.is_empty() && !part.thought_signature.is_empty() => {
            Some(reasoning(extensions, None))
        }
        Some(Data::Text(text)) if text.is_empty() => None,
        Some(Data::Text(text)) => Some(ResponseOutputItem::Message(ResponseOutputMessage {
            kind: MessageType::Message,
            role: ResponseOutputRole::Assistant,
            id: format!("msg_{}", uuid::Uuid::new_v4().simple()),
            status: ResponseItemStatus::Completed,
            content: vec![ResponseOutputContent::OutputText {
                text: text.clone(),
                annotations: Vec::new(),
                logprobs: Vec::new(),
            }],
            extensions,
        })),
        Some(Data::FunctionCall(call)) if !part.thought => {
            if call.name.is_empty() || !call.partial_args.is_empty() || call.will_continue {
                return Err(AdapterError::InvalidResponse);
            }
            Some(ResponseOutputItem::FunctionCall(ResponseFunctionCall {
                kind: FunctionCallType::FunctionCall,
                id: Some(format!("fc_{}", uuid::Uuid::new_v4().simple())),
                call_id: format!("call_{}", uuid::Uuid::new_v4().simple()),
                name: call.name.clone(),
                arguments: serde_json::to_string(&call.args.clone().unwrap_or_default())
                    .map_err(|_| AdapterError::InvalidResponse)?,
                status: Some(ResponseItemStatus::Completed),
                extensions,
            }))
        }
        None if !part.thought_signature.is_empty() => Some(reasoning(extensions, None)),
        _ => return Err(AdapterError::InvalidResponse),
    })
}

fn reasoning(extensions: Extensions, text: Option<String>) -> ResponseOutputItem {
    ResponseOutputItem::Reasoning(ResponseReasoningItem {
        kind: ReasoningType::Reasoning,
        id: format!("rs_{}", uuid::Uuid::new_v4().simple()),
        summary: Vec::new(),
        content: text.map(|text| vec![ResponseReasoningText::ReasoningText { text }]),
        encrypted_content: None,
        status: Some(ResponseItemStatus::Completed),
        extensions,
    })
}

impl ResponseDecoder for GoogleResponsesResponse {
    fn error_decoder(
        &self,
        status: u16,
        headers: &HeaderMap,
    ) -> Option<&dyn muxwing_core::providers::ErrorDecoder> {
        crate::errors::google_error_decoder(status, headers)
    }

    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        let mime = headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .map(str::trim);
        match (self.stream, mime) {
            (false, Some(mime)) if mime.eq_ignore_ascii_case(super::super::JSON_MIME) => {
                Ok(ResponseMode::Buffered)
            }
            (true, Some(mime)) if mime.eq_ignore_ascii_case(super::super::SSE_MIME) => {
                Ok(ResponseMode::Sse)
            }
            _ => Err(AdapterError::InvalidResponse),
        }
    }

    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        if self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        self.observe(serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?)?;
        if !self.native_finished {
            return Err(AdapterError::MissingTerminal);
        }
        let response = self.snapshot(true)?;
        self.finished = true;
        Ok(DecodedResponse::Json(
            serde_json::to_vec(&response)
                .map_err(|_| AdapterError::InvalidResponse)?
                .into(),
        ))
    }

    fn stream(&mut self, chunk: Bytes) -> Result<StreamChunk, AdapterError> {
        if self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        let mut output = Vec::new();
        for event in self.decoder.feed(&chunk)? {
            let previous = self.output.len();
            self.observe(
                serde_json::from_str(&event.data).map_err(|_| AdapterError::InvalidEvent)?,
            )?;
            if self.output.len() > previous || self.native_finished {
                self.start_events(&mut output)?;
            }
            for index in previous..self.output.len() {
                for kind in super::events::item(index, &self.output[index])? {
                    self.write_event(kind, &mut output)?;
                }
            }
        }
        Ok(StreamChunk {
            has_output: !output.is_empty(),
            bytes: output.into(),
            terminal: false,
        })
    }

    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        if self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        self.decoder.finish()?;
        if !self.native_finished {
            return Err(AdapterError::MissingTerminal);
        }
        let mut output = Vec::new();
        self.start_events(&mut output)?;
        let response = self.snapshot(true)?;
        let kind = if self.incomplete.is_some() {
            ResponseEventKind::Incomplete { response }
        } else {
            ResponseEventKind::Completed { response }
        };
        self.write_event(kind, &mut output)?;
        self.finished = true;
        Ok(output.into())
    }

    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}
