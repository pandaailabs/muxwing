use crate::{registry::RegistrationError, sse::SseDecoder};
use bytes::{Bytes, BytesMut};
use http::{
    HeaderMap, HeaderValue, Method,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE},
};
use muxwing_core::providers::DecodedResponse;
use muxwing_core::{
    protocol::sse::{SseEvent, StreamDecoder},
    providers::{
        AdapterContext, AdapterError, AttemptPolicy, OpenAiRequest, Operation, Provider,
        ProviderAdapter, ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk,
        UpstreamRequest,
    },
};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, btree_map::Entry};

mod chat_usage;
pub(crate) mod vision;

pub struct CompatibleProvider {
    adapters: BTreeMap<Operation, Box<dyn ProviderAdapter>>,
    realtime: Option<Box<dyn muxwing_core::providers::realtime::RealtimeAdapter>>,
    image_compatibility: bool,
}

impl Default for CompatibleProvider {
    fn default() -> Self {
        let adapters = [Operation::Chat, Operation::Responses, Operation::Embeddings]
            .into_iter()
            .map(|endpoint| {
                (
                    endpoint,
                    Box::new(CompatibleAdapter::new(endpoint)) as Box<dyn ProviderAdapter>,
                )
            })
            .collect();
        Self {
            adapters,
            realtime: None,
            image_compatibility: false,
        }
    }
}

impl CompatibleProvider {
    /// Compose operation adapters explicitly; Default retains the standard set.
    pub fn new() -> Self {
        Self {
            adapters: BTreeMap::new(),
            realtime: None,
            image_compatibility: false,
        }
    }

    pub(crate) fn with_image_compatibility(mut self) -> Self {
        self.image_compatibility = true;
        self
    }

    pub fn register_realtime(
        &mut self,
        adapter: impl muxwing_core::providers::realtime::RealtimeAdapter + 'static,
    ) -> Result<(), RegistrationError> {
        if self.realtime.is_some() {
            return Err(RegistrationError::Endpoint(Operation::Realtime));
        }
        self.realtime = Some(Box::new(adapter));
        Ok(())
    }
    pub fn register(
        &mut self,
        endpoint: Operation,
        adapter: impl ProviderAdapter + 'static,
    ) -> Result<(), RegistrationError> {
        match self.adapters.entry(endpoint) {
            Entry::Vacant(entry) => {
                entry.insert(Box::new(adapter));
                Ok(())
            }
            Entry::Occupied(_) => Err(RegistrationError::Endpoint(endpoint)),
        }
    }
}

impl Provider for CompatibleProvider {
    fn prepare_credential(
        &self,
        reference: &muxwing_core::credentials::SecretRef,
        options: &muxwing_core::providers::ProviderOptions,
        secrets: &dyn muxwing_core::credentials::CredentialResolver,
    ) -> Result<
        std::sync::Arc<dyn muxwing_core::credentials::UpstreamCredential>,
        muxwing_core::credentials::CredentialError,
    > {
        use muxwing_core::credentials::CredentialError;
        if self.image_compatibility {
            vision::Options::parse(options)
                .map_err(|_| CredentialError::InvalidOptions("invalid chat image input options"))?;
            crate::images::compatibility::Options::parse(options).map_err(|_| {
                CredentialError::InvalidOptions("invalid OpenAI image compatibility options")
            })?;
        } else if !options.is_empty() {
            return Err(CredentialError::InvalidOptions(
                "this provider does not accept account options",
            ));
        }
        Ok(std::sync::Arc::new(secrets.resolve(reference)?))
    }
    fn realtime(&self) -> Option<&dyn muxwing_core::providers::realtime::RealtimeAdapter> {
        self.realtime.as_deref()
    }
    fn adapter(&self, endpoint: Operation) -> Option<&dyn ProviderAdapter> {
        self.adapters.get(&endpoint).map(Box::as_ref)
    }
}

pub struct CompatibleAdapter {
    endpoint: Operation,
}
impl CompatibleAdapter {
    pub fn new(endpoint: Operation) -> Self {
        Self { endpoint }
    }

    /// Serialize borrowed request fields so target-specific overrides do not
    /// duplicate prompts, schemas or inline media before building the body.
    pub(crate) fn prepare_fields(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
        fields: impl Serialize,
    ) -> Result<UpstreamRequest, AdapterError> {
        #[derive(Serialize)]
        struct Outgoing<'a, T> {
            model: &'a str,
            #[serde(skip_serializing_if = "Option::is_none")]
            stream: Option<bool>,
            #[serde(flatten)]
            fields: T,
        }
        let outgoing = Outgoing {
            model: context.upstream_model,
            stream: request.stream,
            fields,
        };
        let body = serde_json::to_vec(&outgoing).map_err(|_| AdapterError::InvalidRequest)?;
        let mut headers = HeaderMap::new();
        let mut authorization =
            HeaderValue::from_str(&format!("Bearer {}", context.credential.expose()))
                .map_err(|_| AdapterError::InvalidCredential)?;
        authorization.set_sensitive(true);
        headers.insert(AUTHORIZATION, authorization);
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        headers.insert(
            ACCEPT,
            HeaderValue::from_static("application/json, text/event-stream"),
        );
        Ok(UpstreamRequest {
            method: Method::POST,
            path: format!(
                "{}/{}",
                context.base_url.path().trim_end_matches('/'),
                self.endpoint.suffix()
            ),
            headers,
            body: Bytes::from(body).into(),
        })
    }
}
impl ProviderAdapter for CompatibleAdapter {
    fn supports_chat_parameter_mapping(&self) -> bool {
        self.endpoint == Operation::Chat
    }
    fn prepare_mapped_attempt<'a>(
        &'a self,
        context: muxwing_core::providers::PreparationContext<'a>,
        request: &'a OpenAiRequest,
        mapping: &'a muxwing_core::providers::ChatParameterMapping,
    ) -> muxwing_core::providers::AttemptPreparation<'a> {
        use muxwing_core::providers::{AttemptPreparation, PreparedAttempt};
        if mapping.is_empty() {
            return self.prepare_attempt(context, request);
        }
        if !self.supports_chat_parameter_mapping() {
            return AttemptPreparation::Ready(Err(AdapterError::UnsupportedParameter(
                "Adapter does not support chat parameter mapping",
            )));
        }
        match vision::enabled(request, context.adapter.account_options) {
            Ok(true) => {
                return AttemptPreparation::Deferred(Box::pin(vision::prepare(
                    self,
                    context,
                    request,
                    Some(mapping),
                )));
            }
            Err(error) => return AttemptPreparation::Ready(Err(error)),
            Ok(false) => {}
        }
        let prepared = mapping
            .fields(request)
            .and_then(|fields| self.prepare_fields(context.adapter, request, fields))
            .map(|upstream| PreparedAttempt {
                request: upstream,
                decoder: self.response_decoder(request, context.max_event_bytes),
            });
        AttemptPreparation::Ready(prepared)
    }
    fn prepare_attempt<'a>(
        &'a self,
        context: muxwing_core::providers::PreparationContext<'a>,
        request: &'a OpenAiRequest,
    ) -> muxwing_core::providers::AttemptPreparation<'a> {
        use muxwing_core::providers::{AttemptPreparation, PreparedAttempt};
        if self.endpoint == Operation::Chat {
            match vision::enabled(request, context.adapter.account_options) {
                Ok(true) => {
                    return AttemptPreparation::Deferred(Box::pin(vision::prepare(
                        self, context, request, None,
                    )));
                }
                Err(error) => return AttemptPreparation::Ready(Err(error)),
                Ok(false) => {}
            }
        }
        AttemptPreparation::Ready(self.prepare(context.adapter, request).map(|upstream| {
            PreparedAttempt {
                request: upstream,
                decoder: self.response_decoder(request, context.max_event_bytes),
            }
        }))
    }
    fn attempt_policy(&self, request: &OpenAiRequest) -> AttemptPolicy {
        crate::replay::policy(self.endpoint, request)
    }
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        if self.endpoint == Operation::Decisions {
            muxwing_core::protocol::decisions::DecisionParameters::parse(request)?;
        }
        self.prepare_fields(context, request, &request.fields)
    }
    fn response_decoder(
        &self,
        _: &OpenAiRequest,
        max_event_bytes: usize,
    ) -> Box<dyn ResponseDecoder> {
        Box::new(CompatibleResponse::new(self.endpoint, max_event_bytes))
    }
}

pub(crate) struct CompatibleResponse {
    decoder: SseDecoder,
    monitor: StreamMonitor,
    chat_frames: Option<chat_usage::Frames>,
}
impl CompatibleResponse {
    pub(crate) fn new(endpoint: Operation, max_event_bytes: usize) -> Self {
        Self {
            decoder: SseDecoder::new(max_event_bytes),
            monitor: StreamMonitor::new(endpoint),
            chat_frames: (endpoint == Operation::Chat)
                .then(|| chat_usage::Frames::new(max_event_bytes)),
        }
    }

    pub(crate) fn events(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, AdapterError> {
        let events = self.frames(chunk)?;
        for event in &events {
            self.observe(event)?;
        }
        Ok(events)
    }

    pub(crate) fn frames(&mut self, chunk: &[u8]) -> Result<Vec<SseEvent>, AdapterError> {
        Ok(self.decoder.feed(chunk)?)
    }

    pub(crate) fn observe(&mut self, event: &SseEvent) -> Result<(), AdapterError> {
        self.monitor.observe(event)
    }

    pub(crate) fn terminal(&self) -> bool {
        self.monitor.terminal
    }

    pub(crate) fn has_output(&self) -> bool {
        self.monitor.output_started
    }
}
impl ResponseDecoder for CompatibleResponse {
    fn error_decoder(
        &self,
        status: u16,
        headers: &HeaderMap,
    ) -> Option<&dyn muxwing_core::providers::ErrorDecoder> {
        crate::errors::openai_error_decoder(status, headers)
    }
    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        let Some(content_type) = headers.get(CONTENT_TYPE) else {
            return Ok(ResponseMode::Buffered);
        };
        let mime = content_type
            .to_str()
            .map_err(|_| AdapterError::InvalidResponse)?
            .split(';')
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        if mime == "text/event-stream" {
            Ok(ResponseMode::Sse)
        } else if mime == "application/json"
            || (mime.starts_with("application/") && mime.ends_with("+json"))
        {
            Ok(ResponseMode::Buffered)
        } else {
            // Reject an incompatible media type at the headers, without waiting
            // for an arbitrarily long proxy error page or inspecting its words.
            Err(AdapterError::InvalidResponse)
        }
    }
    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        let value = serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        observe_metadata(&mut self.monitor.metadata, self.monitor.endpoint, &value);
        Ok(DecodedResponse::Json(body))
    }
    fn stream(&mut self, chunk: Bytes) -> Result<StreamChunk, AdapterError> {
        if let Some(frames) = &mut self.chat_frames {
            let frames = frames.feed(&chunk)?;
            let mut bytes = BytesMut::new();
            for frame in frames {
                let events = self.events(&frame)?;
                if let Some(event) = events.first()
                    && let Some(normalized) = chat_usage::split_usage(event)?
                {
                    bytes.extend_from_slice(&normalized);
                } else {
                    bytes.extend_from_slice(&frame);
                }
            }
            return Ok(StreamChunk {
                bytes: bytes.freeze(),
                has_output: self.monitor.output_started,
                terminal: self.monitor.terminal,
            });
        }
        self.events(&chunk)?;
        Ok(StreamChunk {
            bytes: chunk,
            has_output: self.monitor.output_started,
            terminal: self.monitor.terminal,
        })
    }
    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        let tail = self.chat_frames.as_mut().map(|frames| frames.take_tail());
        if let Some(tail) = &tail {
            self.events(tail)?;
        }
        self.decoder.finish()?;
        self.monitor.finish()?;
        Ok(tail.unwrap_or_default())
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.monitor.metadata
    }
}

fn observe_metadata(metadata: &mut ResponseMetadata, endpoint: Operation, value: &Value) {
    metadata.usage.observe(value);
    let response = value.get("response").unwrap_or(value);
    if let Some(model) = response.get("model").and_then(Value::as_str) {
        metadata.actual_model = Some(model.chars().take(512).collect());
    }
    if let Some(id) = response.get("id").and_then(Value::as_str) {
        metadata.response_id = Some(id.chars().take(256).collect());
    }
    metadata.failed |= value.get("error").is_some_and(|e| !e.is_null());
    metadata.partial |= endpoint == Operation::Responses
        && response.get("status").and_then(Value::as_str) == Some("incomplete");
}

pub struct StreamMonitor {
    endpoint: Operation,
    terminal: bool,
    output_started: bool,
    pub metadata: ResponseMetadata,
}
impl StreamMonitor {
    pub fn new(endpoint: Operation) -> Self {
        Self {
            endpoint,
            terminal: false,
            output_started: false,
            metadata: ResponseMetadata::default(),
        }
    }
    pub fn observe(&mut self, event: &SseEvent) -> Result<(), AdapterError> {
        if self.terminal {
            return Err(AdapterError::AfterTerminal);
        }
        if event.data == "[DONE]" {
            if self.endpoint != Operation::Chat {
                return Err(AdapterError::InvalidEvent);
            }
            self.terminal = true;
            self.output_started = true;
            return Ok(());
        }
        let value: Value =
            serde_json::from_str(&event.data).map_err(|_| AdapterError::InvalidEvent)?;
        observe_metadata(&mut self.metadata, self.endpoint, &value);
        self.output_started |= if self.endpoint == Operation::Chat {
            chat_has_output(&value)
        } else {
            // Creation/progress envelopes are not usable response output.
            // Unknown events stay observable to avoid unsafe replay of extensions.
            match value
                .get("type")
                .and_then(Value::as_str)
                .or(event.event.as_deref())
            {
                Some("response.created" | "response.in_progress" | "response.queued") => {
                    value.pointer("/response/output").is_some_and(nonempty)
                }
                _ => true,
            }
        };
        if self.endpoint == Operation::Responses {
            let kind = value
                .get("type")
                .and_then(Value::as_str)
                .or(event.event.as_deref());
            match kind {
                Some("response.completed") => self.terminal = true,
                Some("response.incomplete") => {
                    self.terminal = true;
                    self.metadata.partial = true;
                }
                Some("response.failed" | "error") => {
                    self.terminal = true;
                    self.metadata.failed = true;
                }
                _ => {}
            }
        }
        Ok(())
    }
    pub fn finish(&self) -> Result<(), AdapterError> {
        if self.terminal {
            Ok(())
        } else {
            Err(AdapterError::MissingTerminal)
        }
    }
}

fn nonempty(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::String(value) => !value.is_empty(),
        Value::Array(value) => !value.is_empty(),
        Value::Object(value) => !value.is_empty(),
        _ => true,
    }
}

/// Buffer known control-only frames before choosing a fallback; preserve tool
/// calls, reasoning/signatures, refusals and unknown deltas as actual output.
pub(crate) fn chat_has_output(value: &Value) -> bool {
    if value.get("error").is_some_and(nonempty) {
        return true;
    }
    value
        .get("choices")
        .and_then(Value::as_array)
        .is_some_and(|choices| {
            choices.iter().any(|choice| {
                choice.get("finish_reason").is_some_and(nonempty)
                    || choice
                        .get("delta")
                        .and_then(Value::as_object)
                        .is_some_and(|delta| {
                            delta
                                .iter()
                                .any(|(key, value)| key != "role" && nonempty(value))
                        })
            })
        })
}
