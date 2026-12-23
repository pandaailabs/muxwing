//! Compatible providers share lossless protocol mechanics, not account identity.
use crate::{
    credentials::{CredentialError, CredentialResolver, Secret, SecretRef, UpstreamCredential},
    domain::{Capability, ProviderKind},
};
use bytes::Bytes;
use http::{HeaderMap, Method};
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use std::{collections::BTreeMap, pin::Pin, sync::Arc};
use thiserror::Error;
use url::Url;

mod attempt;
pub mod chat_parameters;
mod errors;
pub mod realtime;
mod requirements;
pub use attempt::{AttemptPreparation, ContinuationKeys, PreparationContext, PreparedAttempt};
pub use chat_parameters::ChatParameterMapping;
pub use errors::{ErrorDecoder, HttpFailureKind, UpstreamErrorFacts, UpstreamRejection};

pub type ProviderOptions = serde_json::Map<String, Value>;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Chat,
    Responses,
    Decisions,
    Embeddings,
    ImageGenerations,
    ImageEdits,
    VideoGenerations,
    VideoRetrieve,
    VideoDelete,
    Speech,
    Transcription,
    Realtime,
}

impl Operation {
    pub const ALL: [Self; 12] = [
        Self::Chat,
        Self::Responses,
        Self::Decisions,
        Self::Embeddings,
        Self::ImageGenerations,
        Self::ImageEdits,
        Self::VideoGenerations,
        Self::VideoRetrieve,
        Self::VideoDelete,
        Self::Speech,
        Self::Transcription,
        Self::Realtime,
    ];
    pub fn is_media(self) -> bool {
        !matches!(
            self,
            Self::Chat | Self::Responses | Self::Decisions | Self::Embeddings
        )
    }

    pub fn suffix(self) -> &'static str {
        match self {
            Self::Chat => "chat/completions",
            Self::Responses => "responses",
            Self::Decisions => "decisions",
            Self::Embeddings => "embeddings",
            Self::ImageGenerations => "images/generations",
            Self::ImageEdits => "images/edits",
            Self::VideoGenerations => "videos",
            Self::VideoRetrieve => "videos/{video_id}",
            Self::VideoDelete => "videos/{video_id}",
            Self::Speech => "audio/speech",
            Self::Transcription => "audio/transcriptions",
            Self::Realtime => "realtime",
        }
    }
    pub fn capability(self) -> Capability {
        match self {
            Self::Chat => Capability::Chat,
            Self::Responses => Capability::Responses,
            Self::Decisions => Capability::Decisions,
            Self::Embeddings => Capability::Embeddings,
            Self::ImageGenerations => Capability::Images,
            Self::ImageEdits => Capability::ImageEdits,
            Self::VideoGenerations | Self::VideoRetrieve | Self::VideoDelete => Capability::Videos,
            Self::Speech => Capability::Speech,
            Self::Transcription => Capability::Transcription,
            Self::Realtime => Capability::Realtime,
        }
    }

    /// Only text operations may opt into replay after an ambiguous upstream failure.
    pub fn allows_ambiguous_replay(self) -> bool {
        matches!(
            self,
            Self::Chat | Self::Responses | Self::Decisions | Self::Embeddings
        )
    }
}

/// Inspect only the fields needed for routing. Unknown SDK/CLI fields retain their JSON values.
#[derive(Clone, Debug, Serialize)]
pub struct OpenAiRequest {
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<bool>,
    #[serde(flatten)]
    pub fields: BTreeMap<String, Box<RawValue>>,
    /// Gateway-only controls; never forward these fields to a provider.
    #[serde(skip)]
    pub muxwing: MuxwingRequestOptions,
    #[serde(skip)]
    pub uploads: crate::protocol::uploads::RequestUploads,
    /// Authenticated server-side task binding; never accepted from JSON or multipart.
    #[serde(skip)]
    pub video_task: Option<crate::protocol::videos::VideoTaskBinding>,
    /// Compiled by the authenticated gateway, never accepted from the wire.
    #[serde(skip)]
    pub route_plan: Option<Arc<crate::domain::RoutePlan>>,
    /// Set per deployment by the gateway; callers cannot select vendor capabilities.
    #[serde(skip)]
    pub image_profile: Option<crate::protocol::images::ImageModelProfile>,
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MuxwingRequestOptions {
    pub prefix_cache: bool,
    /// Keep media validation in the gateway so existing upload errors retain
    /// their status and code. Explicit null must not be treated as absence.
    #[serde(deserialize_with = "present_raw")]
    pub media: Option<Box<RawValue>>,
    #[serde(deserialize_with = "present_raw")]
    pub video: Option<Box<RawValue>>,
    #[serde(deserialize_with = "present_raw")]
    pub routing: Option<Box<RawValue>>,
    /// Optional input-image processing. The gateway consumes it once, before fallback.
    #[serde(deserialize_with = "present_raw")]
    pub image_processing: Option<Box<RawValue>>,
    /// Gateway-only business attribution, independent of routing labels.
    #[serde(deserialize_with = "present_raw")]
    pub usage: Option<Box<RawValue>>,
}

fn present_raw<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Box<RawValue>>, D::Error> {
    Box::<RawValue>::deserialize(deserializer).map(Some)
}

impl<'de> Deserialize<'de> for OpenAiRequest {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // serde's flatten deserializer buffers values and cannot preserve RawValue.
        let mut fields = BTreeMap::<String, Box<RawValue>>::deserialize(deserializer)?;
        let model = fields
            .remove("model")
            .ok_or_else(|| serde::de::Error::missing_field("model"))?;
        let model: String = serde_json::from_str(model.get()).map_err(serde::de::Error::custom)?;
        let stream = fields
            .remove("stream")
            .map(|v| serde_json::from_str::<Option<bool>>(v.get()))
            .transpose()
            .map_err(serde::de::Error::custom)?
            .flatten();
        let muxwing = fields
            .remove("muxwing")
            .map(|value| serde_json::from_str(value.get()))
            .transpose()
            .map_err(serde::de::Error::custom)?
            .unwrap_or_default();
        Ok(Self {
            model,
            stream,
            fields,
            muxwing,
            uploads: Default::default(),
            video_task: None,
            route_plan: None,
            image_profile: None,
        })
    }
}

#[derive(Debug, Error)]
pub enum AdapterError {
    #[error("{0}")]
    UnsupportedParameter(&'static str),
    #[error("cannot encode upstream request")]
    InvalidRequest,
    #[error("invalid upstream credential header")]
    InvalidCredential,
    #[error("native provider workflow is unavailable")]
    UpstreamUnavailable,
    #[error("response buffer capacity is exhausted")]
    BufferCapacity,
    #[error("upstream response is not valid JSON")]
    InvalidResponse,
    #[error("image generation was rejected by the content policy")]
    ImageGenerationRejected,
    #[error(transparent)]
    Framing(#[from] crate::protocol::sse::DecodeError),
    #[error("upstream event is not valid JSON")]
    InvalidEvent,
    #[error("upstream stream ended without a terminal event")]
    MissingTerminal,
    #[error("upstream sent an event after stream completion")]
    AfterTerminal,
}

/// Request vocabulary for the inference submission owned by Pingora.
pub struct AdapterContext<'a> {
    pub base_url: &'a Url,
    pub credential: &'a Secret,
    pub upstream_model: &'a str,
    pub account_options: &'a ProviderOptions,
}

/// Relative request target on the configured provider origin. Transport owns Host,
/// framing and connection headers. Deliberately not Debug: headers contain secrets.
pub struct UpstreamRequest {
    pub method: Method,
    pub path: String,
    pub headers: HeaderMap,
    pub body: UpstreamBody,
}

pub type BodyStream =
    Pin<Box<dyn futures_util::Stream<Item = Result<Bytes, AdapterError>> + Send + Sync>>;

/// Every attempt prepares a fresh body; streaming encoders can reuse immutable
/// upload buffers without materializing another complete multipart body.
pub enum UpstreamBody {
    Bytes(Bytes),
    Stream(BodyStream),
}

impl UpstreamBody {
    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(bytes) => Some(bytes),
            Self::Stream(_) => None,
        }
    }

    pub fn content_length(&self) -> Option<usize> {
        self.as_bytes().map(<[u8]>::len)
    }
}

impl From<Bytes> for UpstreamBody {
    fn from(bytes: Bytes) -> Self {
        Self::Bytes(bytes)
    }
}

#[derive(Clone, Debug, Default)]
pub struct ResponseMetadata {
    pub usage: TokenUsage,
    pub audio: Option<AudioUsage>,
    pub actual_model: Option<String>,
    pub response_id: Option<String>,
    pub failed: bool,
    pub partial: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct AudioUsage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_bytes: Option<u64>,
    /// Audio duration from the provider or input container/sample metadata;
    /// independent of billed increments and the last recognized word timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_duration_seconds: Option<f64>,
    /// Unicode code points submitted as speech input, independent of vendor billing.
    pub input_characters: u64,
    /// Normalized audio bytes observed, including partial output on failed attempts.
    pub output_bytes: u64,
    /// Exact upstream character-cost header; not tokens or a locally calculated price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub character_cost: Option<String>,
}

pub struct StreamChunk {
    /// Normalized SSE or audio bytes, according to ResponseMode.
    pub bytes: Bytes,
    /// Usable output is ready to commit: content, tools, reasoning/continuation,
    /// refusal, a terminal outcome, or nonempty audio. Role-only/empty deltas,
    /// comments and creation/progress metadata must not start downstream output.
    /// Their bytes can remain in the gateway's bounded pre-output buffer.
    pub has_output: bool,
    /// The adapter observed a semantic terminal event; HTTP EOF is not required.
    pub terminal: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ResponseMode {
    /// Collect under the response byte limit before validating and delivering.
    Buffered,
    Sse,
    /// Progressive binary audio. Completion requires a successfully framed HTTP EOF.
    AudioStream(crate::protocol::speech::AudioFormat),
}

impl ResponseMode {
    pub fn content_type(self) -> &'static str {
        match self {
            Self::Buffered => "application/json",
            Self::Sse => "text/event-stream",
            Self::AudioStream(format) => format.content_type(),
        }
    }
}

pub enum DecodedResponse {
    /// The submission was accepted; its decoder owns completion of the same
    /// upstream operation. Polling is not another inference/account attempt.
    Pending,
    Json(Bytes),
    Video(Box<crate::protocol::videos::VideoTaskResponse>),
    Content {
        bytes: Bytes,
        content_type: &'static str,
    },
    Images(crate::protocol::images::GeneratedImages),
    Audio {
        bytes: Bytes,
        format: crate::protocol::speech::AudioFormat,
    },
}

impl DecodedResponse {
    pub fn into_json(self) -> Result<Bytes, AdapterError> {
        match self {
            Self::Json(bytes) => Ok(bytes),
            Self::Pending
            | Self::Video(_)
            | Self::Images(_)
            | Self::Audio { .. }
            | Self::Content { .. } => Err(AdapterError::InvalidResponse),
        }
    }
}

/// Account for bytes retained by a native polling/download workflow.
pub trait ResponseBuffer: Send + Sync {
    fn retain(&self, bytes: usize) -> Result<(), AdapterError>;
}

/// Per-attempt state; native adapters normalize both JSON and streaming responses.
#[async_trait::async_trait]
pub trait ResponseDecoder: Send + Sync {
    /// Recover a definitively rejected provider cache reference using the full
    /// original input. Transport permits this once, before any output, under the
    /// same deadline. This is not a retry of an accepted inference.
    fn recover_rejection(
        &mut self,
        _status: u16,
        _headers: &HeaderMap,
        _body: &[u8],
    ) -> Option<UpstreamRequest> {
        None
    }
    /// Opt into bounded error-body inspection for a recognized status and encoding.
    /// Only normalized error semantics leave the provider adapter.
    fn error_decoder(&self, _status: u16, _headers: &HeaderMap) -> Option<&dyn ErrorDecoder> {
        None
    }
    /// Identify upstream framing independently from the normalized downstream media type.
    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError>;
    /// Capture billing metadata even when the response later fails validation.
    fn start(&mut self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        self.mode(headers)
    }
    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError>;
    /// Complete an accepted asynchronous operation. The execution engine bounds
    /// this future by the original deadline and downstream lifetime.
    async fn resolve_pending(
        &mut self,
        _buffer: &dyn ResponseBuffer,
    ) -> Result<DecodedResponse, AdapterError> {
        Err(AdapterError::InvalidResponse)
    }
    fn stream(&mut self, chunk: Bytes) -> Result<StreamChunk, AdapterError>;
    /// Validate upstream completion and emit any final usage/terminal bytes.
    fn finish_stream(&mut self) -> Result<Bytes, AdapterError>;
    fn metadata(&self) -> &ResponseMetadata;
}

/// A provider owns account authentication and its operation-specific adapters.
pub trait Provider: Send + Sync {
    fn prepare_credential(
        &self,
        reference: &SecretRef,
        options: &ProviderOptions,
        secrets: &dyn CredentialResolver,
    ) -> Result<Arc<dyn UpstreamCredential>, CredentialError> {
        if !options.is_empty() {
            return Err(CredentialError::InvalidOptions(
                "this provider does not accept account options",
            ));
        }
        Ok(Arc::new(secrets.resolve(reference)?))
    }

    fn adapter(&self, endpoint: Operation) -> Option<&dyn ProviderAdapter>;

    fn realtime(&self) -> Option<&dyn realtime::RealtimeAdapter> {
        None
    }
}

pub trait ProviderAdapter: Send + Sync {
    fn supports_chat_parameter_mapping(&self) -> bool {
        false
    }

    fn validate_chat_parameter_mapping(
        &self,
        mapping: &ChatParameterMapping,
        request: &OpenAiRequest,
    ) -> Result<(), AdapterError> {
        if mapping.is_empty() {
            return Ok(());
        }
        if !self.supports_chat_parameter_mapping() {
            return Err(AdapterError::UnsupportedParameter(
                "Adapter does not support chat parameter mapping",
            ));
        }
        mapping.fields(request).map(|_| ())
    }

    fn prepare_mapped_attempt<'a>(
        &'a self,
        context: PreparationContext<'a>,
        request: &'a OpenAiRequest,
        mapping: &'a ChatParameterMapping,
    ) -> AttemptPreparation<'a> {
        if !mapping.is_empty() {
            return AttemptPreparation::Ready(Err(AdapterError::UnsupportedParameter(
                "Adapter does not support chat parameter mapping",
            )));
        }
        self.prepare_attempt(context, request)
    }
    /// Pure target validation before credentials, remote media or inference.
    /// Conversion must use the same checks; unsupported parameters skip this
    /// candidate, while malformed requests terminate the logical request.
    fn validate_request(
        &self,
        _upstream_model: &str,
        _request: &OpenAiRequest,
    ) -> Result<(), AdapterError> {
        Ok(())
    }
    fn video_deletion_policy(&self) -> crate::protocol::videos::VideoDeletionPolicy {
        crate::protocol::videos::VideoDeletionPolicy::Native
    }
    /// A provider recognizes its namespaced request extensions before account selection.
    /// State bindings are routing constraints, never an authorization grant.
    fn request_affinity(
        &self,
        _request: &OpenAiRequest,
    ) -> Result<Option<RequestAffinity>, AdapterError> {
        Ok(None)
    }
    /// Configuration validates this static resource constraint before publishing.
    fn fallback_scope(&self) -> FallbackScope {
        FallbackScope::Any
    }
    /// Unknown adapters and request extensions must not opt into replay of an
    /// inference whose upstream acceptance is ambiguous.
    fn attempt_policy(&self, _request: &OpenAiRequest) -> AttemptPolicy {
        AttemptPolicy::default()
    }
    /// Ordinary adapters prepare synchronously without allocating an extra future.
    /// Native workflows may upload a staging object and return a decoder sharing
    /// the resulting operation state with the initial Pingora request.
    /// Preparation must not submit inference. An unavailable preparation can
    /// safely fall back; only the returned request may create a billable task.
    fn prepare_attempt<'a>(
        &'a self,
        context: PreparationContext<'a>,
        request: &'a OpenAiRequest,
    ) -> AttemptPreparation<'a> {
        AttemptPreparation::Ready(self.prepare(context.adapter, request).map(|request_body| {
            PreparedAttempt {
                request: request_body,
                decoder: self.response_decoder(request, context.max_event_bytes),
            }
        }))
    }
    fn requires_media_storage(&self, _request: &OpenAiRequest) -> bool {
        false
    }
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError>;
    fn response_decoder(
        &self,
        request: &OpenAiRequest,
        max_event_bytes: usize,
    ) -> Box<dyn ResponseDecoder>;
}

/// Select by provider identity AND operation: a compatible chat API says nothing
/// about that vendor's image, Responses or audio protocol.
pub trait AdapterResolver: Send + Sync {
    fn resolve(&self, provider: ProviderKind, endpoint: Operation) -> Option<&dyn ProviderAdapter>;
    fn realtime(&self, _provider: ProviderKind) -> Option<&dyn realtime::RealtimeAdapter> {
        None
    }
    fn vad(
        &self,
        _engine: realtime::vad::VadEngineKind,
    ) -> Option<&dyn realtime::vad::VadAudioFactory> {
        None
    }
    fn request_affinity(
        &self,
        _endpoint: Operation,
        _request: &OpenAiRequest,
    ) -> Result<Option<RequestAffinity>, AdapterError> {
        Ok(None)
    }
}

pub struct RequestAffinity {
    pub provider: ProviderKind,
    /// Identifies the account/resource configuration that produced native state.
    pub binding: Option<String>,
    /// Import native state created before this gateway only when routing is unambiguous.
    pub require_unique_target: bool,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum FallbackScope {
    #[default]
    Any,
    /// Credentials may change on a safely rejected first submission; the native
    /// application, endpoint and workspace must remain the same.
    UpstreamResource,
}

#[derive(Clone, Copy, Default)]
pub struct AttemptPolicy {
    /// True only when this request cannot execute upstream tools or workflows.
    /// The model's explicit replay switch and downstream output gate still apply.
    pub allow_ambiguous_replay: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TokenUsage {
    pub input: Option<u64>,
    pub output: Option<u64>,
    pub total: Option<u64>,
    pub cached: Option<u64>,
    pub reasoning: Option<u64>,
    pub raw: Option<Value>,
}
impl TokenUsage {
    pub fn observe(&mut self, value: &Value) {
        let Some(usage) = value
            .get("usage")
            .or_else(|| value.pointer("/response/usage"))
            .filter(|v| v.is_object())
        else {
            return;
        };
        self.observe_usage(usage);
    }

    /// Observe the usage object directly for adapters with typed response envelopes.
    pub fn observe_usage(&mut self, usage: &Value) {
        if !usage.is_object() {
            return;
        }
        // Provider cumulative snapshots replace earlier values. Subtotals are never added to totals.
        self.input = usage
            .get("prompt_tokens")
            .or_else(|| usage.get("input_tokens"))
            .and_then(Value::as_u64)
            .or(self.input);
        self.output = usage
            .get("completion_tokens")
            .or_else(|| usage.get("output_tokens"))
            .and_then(Value::as_u64)
            .or(self.output);
        self.total = usage
            .get("total_tokens")
            .and_then(Value::as_u64)
            .or(self.total);
        self.cached = usage
            .pointer("/prompt_tokens_details/cached_tokens")
            .or_else(|| usage.pointer("/input_tokens_details/cached_tokens"))
            .and_then(Value::as_u64)
            .or(self.cached);
        self.reasoning = usage
            .pointer("/completion_tokens_details/reasoning_tokens")
            .or_else(|| usage.pointer("/output_tokens_details/reasoning_tokens"))
            .and_then(Value::as_u64)
            .or(self.reasoning);
        self.raw = Some(usage.clone());
    }
}
