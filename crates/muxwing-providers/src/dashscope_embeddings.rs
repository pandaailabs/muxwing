//! DashScope text embedding contract:
//! https://help.aliyun.com/en/model-studio/text-embedding-synchronous-api
//! Base64 is float32 little-endian, as decoded by official openai-java v4.69.3
//! models/embeddings/EmbeddingValue.kt and openai-python v3.19.2.
use crate::compatible::CompatibleAdapter;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::providers::{
    AdapterContext, AdapterError, AttemptPolicy, DecodedResponse, ErrorDecoder, OpenAiRequest,
    Operation, ProviderAdapter, ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk,
    UpstreamRequest,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, value::to_raw_value};

const INPUT: &str = "input";
const DIMENSIONS: &str = "dimensions";
const ENCODING_FORMAT: &str = "encoding_format";

struct EmbeddingProfile {
    model: &'static str,
    max_batch: usize,
    default_dimensions: usize,
    dimensions: &'static [usize],
}

// Model-specific protocol limits stay together; new profiles require their own
// verified model contract rather than inheriting another model's assumptions.
const TEXT_EMBEDDING_V3: EmbeddingProfile = EmbeddingProfile {
    model: "text-embedding-v3",
    max_batch: 10,
    default_dimensions: 1024,
    dimensions: &[64, 128, 256, 512, 768, 1024],
};

#[derive(Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum Encoding {
    #[default]
    Float,
    Base64,
}

struct Parameters {
    batch: usize,
    dimensions: usize,
    encoding: Encoding,
}

fn optional<T: DeserializeOwned>(
    request: &OpenAiRequest,
    name: &str,
) -> Result<Option<T>, AdapterError> {
    request
        .fields
        .get(name)
        .map(|value| {
            // Explicit null is invalid for these non-nullable optional parameters.
            serde_json::from_str(value.get()).map_err(|_| AdapterError::InvalidRequest)
        })
        .transpose()
}

impl Parameters {
    fn parse(request: &OpenAiRequest) -> Result<Self, AdapterError> {
        if request.stream.is_some() || !request.uploads.is_empty() {
            return Err(AdapterError::UnsupportedParameter(
                "DashScope embeddings accepts JSON text input without streaming",
            ));
        }
        if request
            .fields
            .keys()
            .any(|key| ![INPUT, DIMENSIONS, ENCODING_FORMAT].contains(&key.as_str()))
        {
            return Err(AdapterError::UnsupportedParameter(
                "DashScope embeddings supports input, dimensions and encoding_format",
            ));
        }
        let input: Value = serde_json::from_str(
            request
                .fields
                .get(INPUT)
                .ok_or(AdapterError::InvalidRequest)?
                .get(),
        )
        .map_err(|_| AdapterError::InvalidRequest)?;
        let batch = match input {
            Value::String(text) if !text.is_empty() => 1,
            Value::Array(texts)
                if !texts.is_empty()
                    && texts.len() <= TEXT_EMBEDDING_V3.max_batch
                    && texts
                        .iter()
                        .all(|text| text.as_str().is_some_and(|text| !text.is_empty())) =>
            {
                texts.len()
            }
            _ => return Err(AdapterError::InvalidRequest),
        };
        let dimensions =
            optional(request, DIMENSIONS)?.unwrap_or(TEXT_EMBEDDING_V3.default_dimensions);
        if !TEXT_EMBEDDING_V3.dimensions.contains(&dimensions) {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(Self {
            batch,
            dimensions,
            encoding: optional(request, ENCODING_FORMAT)?.unwrap_or_default(),
        })
    }
}

#[derive(Default)]
pub struct DashscopeEmbeddingAdapter;

impl ProviderAdapter for DashscopeEmbeddingAdapter {
    fn attempt_policy(&self, request: &OpenAiRequest) -> AttemptPolicy {
        crate::replay::policy(Operation::Embeddings, request)
    }
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        if context.upstream_model != TEXT_EMBEDDING_V3.model {
            return Err(AdapterError::UnsupportedParameter(
                "DashScope embeddings model has no registered profile",
            ));
        }
        Parameters::parse(request)?;
        let mut native = request.clone();
        // DashScope supports float only; the decoder honors the caller's format.
        native.fields.insert(
            ENCODING_FORMAT.into(),
            to_raw_value("float").map_err(|_| AdapterError::InvalidRequest)?,
        );
        CompatibleAdapter::new(Operation::Embeddings).prepare(context, &native)
    }

    fn response_decoder(&self, request: &OpenAiRequest, _: usize) -> Box<dyn ResponseDecoder> {
        Box::new(EmbeddingResponse {
            parameters: Parameters::parse(request).ok(),
            metadata: ResponseMetadata::default(),
        })
    }
}

struct EmbeddingResponse {
    parameters: Option<Parameters>,
    metadata: ResponseMetadata,
}

impl EmbeddingResponse {
    fn observe(&mut self, value: &Value) {
        self.metadata.actual_model = value
            .get("model")
            .and_then(Value::as_str)
            .map(|value| value.chars().take(512).collect());
        self.metadata.response_id = value
            .get("id")
            .and_then(Value::as_str)
            .map(|value| value.chars().take(256).collect());
        if let Some(usage) = value.get("usage").filter(|usage| usage.is_object()) {
            self.metadata.usage.raw = Some(usage.clone());
            self.metadata.usage.total = usage.get("total_tokens").and_then(Value::as_u64);
            // This embeddings endpoint charges only input text tokens. Ali's
            // documented total_tokens is precisely the input tokenizer count.
            self.metadata.usage.input = self.metadata.usage.total;
        }
    }

    fn normalize(&self, value: &mut Value) -> Result<(), AdapterError> {
        let parameters = self
            .parameters
            .as_ref()
            .ok_or(AdapterError::InvalidResponse)?;
        if value["object"] != "list"
            || value["model"] != TEXT_EMBEDDING_V3.model
            || value.get("error").is_some_and(|error| !error.is_null())
        {
            return Err(AdapterError::InvalidResponse);
        }
        if value
            .get("id")
            .is_some_and(|id| id.as_str().is_none_or(str::is_empty))
        {
            return Err(AdapterError::InvalidResponse);
        }
        let raw_usage = value
            .get("usage")
            .filter(|usage| usage.is_object())
            .cloned()
            .ok_or(AdapterError::InvalidResponse)?;
        let total = raw_usage
            .get("total_tokens")
            .and_then(Value::as_u64)
            .ok_or(AdapterError::InvalidResponse)?;
        if raw_usage
            .get("prompt_tokens")
            .is_some_and(|prompt| prompt.as_u64() != Some(total))
        {
            return Err(AdapterError::InvalidResponse);
        }
        let data = value
            .get_mut("data")
            .and_then(Value::as_array_mut)
            .ok_or(AdapterError::InvalidResponse)?;
        if data.len() != parameters.batch {
            return Err(AdapterError::InvalidResponse);
        }
        let mut seen = vec![false; parameters.batch];
        for item in data {
            let index = item
                .get("index")
                .and_then(Value::as_u64)
                .and_then(|index| usize::try_from(index).ok())
                .filter(|index| *index < seen.len())
                .ok_or(AdapterError::InvalidResponse)?;
            if item["object"] != "embedding" || seen[index] {
                return Err(AdapterError::InvalidResponse);
            }
            seen[index] = true;
            let vector = item
                .get("embedding")
                .and_then(Value::as_array)
                .filter(|vector| vector.len() == parameters.dimensions)
                .ok_or(AdapterError::InvalidResponse)?;
            let mut encoded = Vec::new();
            if parameters.encoding == Encoding::Base64 {
                encoded.reserve_exact(parameters.dimensions * size_of::<f32>());
            }
            for number in vector {
                let number = number
                    .as_f64()
                    .filter(|number| number.is_finite())
                    .ok_or(AdapterError::InvalidResponse)?;
                let number = number as f32;
                if !number.is_finite() {
                    return Err(AdapterError::InvalidResponse);
                }
                if parameters.encoding == Encoding::Base64 {
                    encoded.extend_from_slice(&number.to_le_bytes());
                }
            }
            if parameters.encoding == Encoding::Base64 {
                item["embedding"] = Value::String(STANDARD.encode(encoded));
            }
        }
        if raw_usage.get("prompt_tokens").is_none() {
            value["usage"]["prompt_tokens"] = Value::from(total);
            let envelope = value.as_object_mut().ok_or(AdapterError::InvalidResponse)?;
            let native = envelope
                .entry("muxwing")
                .or_insert_with(|| Value::Object(Default::default()))
                .as_object_mut()
                .ok_or(AdapterError::InvalidResponse)?;
            native.insert("provider_usage".into(), raw_usage);
            native.insert(
                "usage_derivations".into(),
                serde_json::json!({"prompt_tokens":"total_tokens"}),
            );
        }
        Ok(())
    }
}

impl ResponseDecoder for EmbeddingResponse {
    fn error_decoder(&self, status: u16, headers: &HeaderMap) -> Option<&dyn ErrorDecoder> {
        crate::errors::openai_error_decoder(status, headers)
    }

    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        if headers
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                value
                    .split(';')
                    .next()
                    .is_some_and(|value| value.trim().eq_ignore_ascii_case("text/event-stream"))
            })
        {
            return Err(AdapterError::InvalidResponse);
        }
        Ok(ResponseMode::Buffered)
    }

    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        let mut value = serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        self.observe(&value);
        self.normalize(&mut value)?;
        Ok(DecodedResponse::Json(
            serde_json::to_vec(&value)
                .map_err(|_| AdapterError::InvalidResponse)?
                .into(),
        ))
    }

    fn stream(&mut self, _: Bytes) -> Result<StreamChunk, AdapterError> {
        Err(AdapterError::InvalidResponse)
    }
    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        Err(AdapterError::InvalidResponse)
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}
