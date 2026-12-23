//! Typed OpenAI → official Vertex request conversion.
use super::{content, media::ImageMimeTypes, tools};
use google_cloud_aiplatform_v1::model::{Content, GenerateContentRequest, GenerationConfig};
use muxwing_core::{
    protocol::chat::{ChatParameters, ReasoningEffort, ResponseFormat},
    providers::{AdapterError, OpenAiRequest},
};

pub(super) fn convert(
    request: &OpenAiRequest,
    upstream_model: &str,
) -> Result<Vec<u8>, AdapterError> {
    let parameters = ChatParameters::parse(request)?;
    convert_parameters(request, parameters, &ImageMimeTypes::new(), upstream_model)
}

pub(super) fn convert_parameters(
    request: &OpenAiRequest,
    parameters: ChatParameters,
    images: &ImageMimeTypes,
    upstream_model: &str,
) -> Result<Vec<u8>, AdapterError> {
    validate(request, &parameters, upstream_model)?;
    let max_tokens = parameters.max_completion_tokens.or(parameters.max_tokens);
    let (contents, system) = content::messages_to_contents(&parameters.messages, images)?;
    let mut native = GenerateContentRequest::new().set_contents(contents);
    if !system.is_empty() {
        native.system_instruction = Some(Content::new().set_parts(system));
    }
    let mut generation = GenerationConfig::new();
    generation.temperature = parameters.temperature;
    generation.top_p = parameters.top_p;
    generation.candidate_count = parameters.n;
    generation.max_output_tokens = max_tokens;
    generation.seed = parameters.seed;
    generation.presence_penalty = parameters.presence_penalty;
    generation.frequency_penalty = parameters.frequency_penalty;
    generation.stop_sequences = parameters.stop.map(|v| v.into_vec()).unwrap_or_default();
    apply_response_format(parameters.response_format, &mut generation)?;
    apply_reasoning_effort(parameters.reasoning_effort, upstream_model, &mut generation)?;
    native.generation_config = Some(generation);
    tools::apply(
        parameters.tools,
        parameters.functions,
        parameters.tool_choice,
        parameters.function_call,
        &mut native,
    )?;
    serde_json::to_vec(&native).map_err(|_| AdapterError::InvalidRequest)
}

// The same controls are checked before remote media inspection and conversion.
// A known target incompatibility must not download images before routing onward.
pub(super) fn validate(
    request: &OpenAiRequest,
    parameters: &ChatParameters,
    upstream_model: &str,
) -> Result<(), AdapterError> {
    muxwing_core::protocol::chat::validate_common_parameters(request)?;
    if parameters.stream_options.is_some() && request.stream != Some(true) {
        return Err(AdapterError::InvalidRequest);
    }
    validate_target(request, upstream_model)
}

pub(super) fn validate_target(
    request: &OpenAiRequest,
    upstream_model: &str,
) -> Result<(), AdapterError> {
    let parallel: Option<bool> = request
        .fields
        .get("parallel_tool_calls")
        .map(|value| serde_json::from_str(value.get()))
        .transpose()
        .map_err(|_| AdapterError::InvalidRequest)?
        .flatten();
    let effort: Option<ReasoningEffort> = request
        .fields
        .get("reasoning_effort")
        .map(|value| serde_json::from_str(value.get()))
        .transpose()
        .map_err(|_| AdapterError::InvalidRequest)?
        .flatten();
    if parallel == Some(false) {
        return Err(AdapterError::UnsupportedParameter(
            "Google does not expose a switch to disable parallel tool calls",
        ));
    }
    let mut generation = GenerationConfig::new();
    apply_reasoning_effort(effort, upstream_model, &mut generation)
}

// Match Google's OpenAI compatibility semantics. Resolve against the selected
// deployment's real model, never the caller's provider-neutral alias.
// https://ai.google.dev/gemini-api/docs/openai#thinking
pub(super) fn apply_reasoning_effort(
    effort: Option<ReasoningEffort>,
    upstream_model: &str,
    generation: &mut GenerationConfig,
) -> Result<(), AdapterError> {
    use google_cloud_aiplatform_v1::model::generation_config::{
        ThinkingConfig, thinking_config::ThinkingLevel,
    };
    let Some(effort) = effort else {
        return Ok(());
    };
    let model = upstream_model.rsplit('/').next().unwrap_or(upstream_model);
    let thinking = if model.starts_with("gemini-2.5-") {
        let budget = match effort {
            ReasoningEffort::None if !model.starts_with("gemini-2.5-pro") => 0,
            ReasoningEffort::Minimal | ReasoningEffort::Low => 1024,
            ReasoningEffort::Medium => 8192,
            ReasoningEffort::High => 24576,
            _ => {
                return Err(AdapterError::UnsupportedParameter(
                    "reasoning_effort is not supported by this Gemini model",
                ));
            }
        };
        ThinkingConfig::new().set_thinking_budget(budget)
    } else if model.starts_with("gemini-3") || model.starts_with("gemini-4") {
        let level = match effort {
            ReasoningEffort::Minimal
                if model.starts_with("gemini-4")
                    || model.starts_with("gemini-3.8-")
                    || model.contains("-pro") =>
            {
                ThinkingLevel::Low
            }
            ReasoningEffort::Minimal => ThinkingLevel::Minimal,
            ReasoningEffort::Low => ThinkingLevel::Low,
            ReasoningEffort::Medium => ThinkingLevel::Medium,
            ReasoningEffort::High => ThinkingLevel::High,
            _ => {
                return Err(AdapterError::UnsupportedParameter(
                    "reasoning_effort is not supported by this Gemini model",
                ));
            }
        };
        ThinkingConfig::new().set_thinking_level(level)
    } else {
        return Err(AdapterError::UnsupportedParameter(
            "reasoning_effort is not supported by this Gemini model",
        ));
    };
    generation.thinking_config = Some(thinking);
    Ok(())
}

pub(super) fn apply_response_format(
    format: Option<ResponseFormat>,
    generation: &mut GenerationConfig,
) -> Result<(), AdapterError> {
    match format {
        None | Some(ResponseFormat::Text) => {}
        Some(ResponseFormat::JsonObject) => generation.response_mime_type = super::JSON_MIME.into(),
        Some(ResponseFormat::JsonSchema { json_schema }) => {
            if !json_schema.schema.is_object() {
                return Err(AdapterError::InvalidRequest);
            }
            generation.response_mime_type = super::JSON_MIME.into();
            generation.response_json_schema = Some(content::native_json(json_schema.schema)?);
        }
    }
    Ok(())
}
