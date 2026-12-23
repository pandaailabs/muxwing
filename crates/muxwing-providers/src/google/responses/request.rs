use super::super::{content, continuation, media::ImageMimeTypes, request, tools};
use google_cloud_aiplatform_v1::model::{
    Content, GenerateContentRequest, GenerationConfig, part::Data,
};
use muxwing_core::{
    domain::ProviderKind,
    protocol::{chat, responses::*},
    providers::{AdapterError, OpenAiRequest, RequestAffinity},
};
use serde_json::Value;
use std::collections::BTreeSet;

pub(in crate::google) fn parse(
    request: &OpenAiRequest,
) -> Result<ResponseParameters, AdapterError> {
    validate_common_parameters(request)?;
    if let Some(text) = request.fields.get("text") {
        let text: Value =
            serde_json::from_str(text.get()).map_err(|_| AdapterError::InvalidRequest)?;
        if let Some(kind) = text.pointer("/format/type").and_then(Value::as_str)
            && !matches!(kind, "text" | "json_object" | "json_schema")
        {
            return Err(AdapterError::UnsupportedParameter(
                "Google Responses does not support this text format",
            ));
        }
    }
    let value = ResponseParameters::parse(request)?;
    for (field, option) in &value.extensions {
        if field == "prompt_cache_key" {
            if !option.is_null()
                && option
                    .as_str()
                    .is_none_or(|value| value.chars().count() > 64)
            {
                return Err(AdapterError::InvalidRequest);
            }
            // Best-effort cache routing hint; Vertex owns its native cache policy.
            continue;
        }
        if field == "client_metadata" {
            let metadata = option.as_object().ok_or(AdapterError::InvalidRequest)?;
            if metadata.keys().any(|key| {
                !matches!(
                    key.as_str(),
                    "turn_id"
                        | "thread_id"
                        | "session_id"
                        | "root_turn_id"
                        | "x-codex-window-id"
                        | "x-codex-installation-id"
                        | "x-codex-turn-metadata"
                )
            }) || metadata.values().any(|value| !value.is_string())
                || option.to_string().len() > 16 * 1024
            {
                return Err(AdapterError::InvalidRequest);
            }
            // Known Codex diagnostic string map, never provider instructions.
            continue;
        }
        if !(matches!(
            (field.as_str(), option),
            ("background", Value::Bool(false) | Value::Null) | ("truncation", Value::Null)
        ) || field == "truncation" && option == "disabled")
        {
            return Err(AdapterError::UnsupportedParameter(
                "Google Responses does not support this request field",
            ));
        }
    }
    if value.store == Some(true) {
        return Err(AdapterError::UnsupportedParameter(
            "Google Responses supports stateless history replay, not response storage",
        ));
    }
    if value.previous_response_id.is_some() {
        return Err(AdapterError::UnsupportedParameter(
            "Google Responses requires full input history instead of previous_response_id",
        ));
    }
    if value.parallel_tool_calls == Some(false) {
        return Err(AdapterError::UnsupportedParameter(
            "Google does not expose a switch to disable parallel tool calls",
        ));
    }
    validate_reasoning(value.reasoning.as_ref())?;
    if value.include.as_ref().is_some_and(|items| {
        items
            .iter()
            .any(|item| item != "reasoning.encrypted_content")
    }) {
        return Err(AdapterError::UnsupportedParameter(
            "Google Responses supports reasoning.encrypted_content inclusion only",
        ));
    }
    if value.max_output_tokens.is_some_and(|v| v < 16)
        || value.temperature.is_some_and(|v| !(0.0..=2.0).contains(&v))
        || value.top_p.is_some_and(|v| !(0.0..=1.0).contains(&v))
        || value.metadata.as_ref().is_some_and(|metadata| {
            metadata.len() > 16
                || metadata
                    .iter()
                    .any(|(k, v)| k.chars().count() > 64 || v.chars().count() > 512)
        })
    {
        return Err(AdapterError::InvalidRequest);
    }
    Ok(value)
}

fn validate_reasoning(
    value: Option<&Value>,
) -> Result<Option<chat::ReasoningEffort>, AdapterError> {
    let effort = reasoning_effort(value)?;
    if value.and_then(Value::as_object).is_some_and(|fields| {
        fields.iter().any(|(name, value)| {
            name != "effort" && (name != "summary" || (!value.is_null() && value != "auto"))
        })
    }) {
        return Err(AdapterError::UnsupportedParameter(
            "Google Responses supports reasoning.effort and summary:auto only",
        ));
    }
    Ok(effort)
}

pub(super) fn validate_target(request: &OpenAiRequest, model: &str) -> Result<(), AdapterError> {
    validate_common_parameters(request)?;
    let reasoning: Option<Value> = request
        .fields
        .get("reasoning")
        .map(|value| serde_json::from_str(value.get()))
        .transpose()
        .map_err(|_| AdapterError::InvalidRequest)?
        .flatten();
    let effort = validate_reasoning(reasoning.as_ref())?;
    if request
        .fields
        .get("parallel_tool_calls")
        .is_some_and(|value| value.get().trim() == "false")
    {
        return Err(AdapterError::UnsupportedParameter(
            "Google does not expose a switch to disable parallel tool calls",
        ));
    }
    request::apply_reasoning_effort(effort, model, &mut GenerationConfig::new())
}

pub(super) fn affinity(request: &OpenAiRequest) -> Result<Option<RequestAffinity>, AdapterError> {
    let Some(input) = request.fields.get("input") else {
        return Ok(None);
    };
    let input: Value =
        serde_json::from_str(input.get()).map_err(|_| AdapterError::InvalidRequest)?;
    let mut native = false;
    let mut binding = None;
    for item in input.as_array().into_iter().flatten() {
        native |= item.pointer("/extra_content/google").is_some();
        if item.get("type").and_then(Value::as_str) == Some("reasoning")
            && let Some(value) = item.get("encrypted_content").and_then(Value::as_str)
            && let Some(next) = super::encrypted::binding(value)?
        {
            if binding.as_ref().is_some_and(|previous| previous != &next) {
                return Err(AdapterError::InvalidRequest);
            }
            binding = Some(next);
            native = true;
        }
    }
    Ok(native.then_some(RequestAffinity {
        provider: ProviderKind::Google,
        binding,
        require_unique_target: false,
    }))
}

pub(super) fn summaries(parameters: &ResponseParameters) -> bool {
    parameters
        .reasoning
        .as_ref()
        .and_then(|value| value.get("summary"))
        .is_some_and(|value| value == "auto")
}

pub(super) fn encrypted_output(parameters: &ResponseParameters) -> bool {
    parameters.include.as_ref().is_some_and(|items| {
        items
            .iter()
            .any(|item| item == "reasoning.encrypted_content")
    })
}

pub(super) fn convert(
    parameters: &ResponseParameters,
    model: &str,
) -> Result<Vec<u8>, AdapterError> {
    convert_with_images(parameters, &ImageMimeTypes::new(), model)
}

pub(in crate::google) fn convert_with_images(
    parameters: &ResponseParameters,
    images: &ImageMimeTypes,
    model: &str,
) -> Result<Vec<u8>, AdapterError> {
    let messages = messages(parameters)?;
    convert_messages(parameters, &messages, images, model)
}

pub(super) fn convert_messages(
    parameters: &ResponseParameters,
    messages: &[chat::ChatMessage],
    images: &ImageMimeTypes,
    model: &str,
) -> Result<Vec<u8>, AdapterError> {
    let (contents, system) = content::messages_to_contents(messages, images)?;
    let mut native = GenerateContentRequest::new().set_contents(contents);
    if !system.is_empty() {
        native.system_instruction = Some(Content::new().set_parts(system));
    }
    let mut generation = GenerationConfig::new();
    generation.max_output_tokens = parameters.max_output_tokens;
    generation.temperature = parameters.temperature;
    generation.top_p = parameters.top_p;
    request::apply_reasoning_effort(
        validate_reasoning(parameters.reasoning.as_ref())?,
        model,
        &mut generation,
    )?;
    if summaries(parameters) {
        // Google documents thought:true Parts as public summaries when opted in:
        // https://ai.google.dev/gemini-api/docs/generate-content/thinking
        generation
            .thinking_config
            .get_or_insert_with(Default::default)
            .include_thoughts = Some(true);
    }
    let format = if let Some(text) = &parameters.text {
        reject_extensions(&text.extensions)?;
        text.format.clone().map(|format| match format {
            ResponseTextFormat::Text => chat::ResponseFormat::Text,
            ResponseTextFormat::JsonObject => chat::ResponseFormat::JsonObject,
            ResponseTextFormat::JsonSchema {
                name,
                description,
                schema,
                strict,
            } => chat::ResponseFormat::JsonSchema {
                json_schema: chat::JsonSchema {
                    name,
                    description,
                    schema,
                    strict,
                },
            },
        })
    } else {
        None
    };
    request::apply_response_format(format, &mut generation)?;
    native.generation_config = Some(generation);
    let mut names = BTreeSet::new();
    let functions = parameters
        .tools
        .as_ref()
        .map(|definitions| {
            definitions
                .iter()
                .map(|definition| {
                    let ResponseTool::Function(function) = definition else {
                        return Err(AdapterError::UnsupportedParameter(
                            "Google Responses supports function tools, not OpenAI hosted tools",
                        ));
                    };
                    reject_extensions(&function.extensions)?;
                    if !names.insert(function.name.clone()) {
                        return Err(AdapterError::InvalidRequest);
                    }
                    Ok(chat::FunctionTool {
                        kind: function.kind,
                        function: chat::FunctionDefinition {
                            name: function.name.clone(),
                            description: function.description.clone(),
                            parameters: function.parameters.clone(),
                            strict: function.strict,
                        },
                    })
                })
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?;
    let choice = match &parameters.tool_choice {
        None => None,
        Some(ResponseToolChoice::Mode(mode)) => Some(chat::ToolChoice::Mode(match mode {
            ResponseToolChoiceMode::Auto => chat::ToolChoiceMode::Auto,
            ResponseToolChoiceMode::None => chat::ToolChoiceMode::None,
            ResponseToolChoiceMode::Required => chat::ToolChoiceMode::Required,
        })),
        Some(ResponseToolChoice::Named(named)) => {
            reject_extensions(&named.extensions)?;
            Some(chat::ToolChoice::Named(chat::NamedToolChoice {
                kind: named.kind,
                function: chat::FunctionName {
                    name: named.name.clone(),
                },
            }))
        }
        Some(ResponseToolChoice::Unsupported(_)) => {
            return Err(AdapterError::UnsupportedParameter(
                "Google Responses does not support this tool_choice",
            ));
        }
    };
    tools::apply(functions, None, choice, None, &mut native)?;
    serde_json::to_vec(&native).map_err(|_| AdapterError::InvalidRequest)
}

pub(in crate::google) fn messages(
    parameters: &ResponseParameters,
) -> Result<Vec<chat::ChatMessage>, AdapterError> {
    let mut messages = Vec::new();
    if let Some(instructions) = &parameters.instructions {
        messages.push(chat::ChatMessage::Developer {
            content: chat::ChatContent::Text(instructions.clone()),
            name: None,
        });
    }
    match &parameters.input {
        ResponseInput::Text(text) => messages.push(chat::ChatMessage::User {
            content: chat::ChatContent::Text(text.clone()),
            name: None,
        }),
        ResponseInput::Items(items) => {
            let mut calls = BTreeSet::new();
            for item in items {
                messages.push(match item {
                    ResponseInputItem::Message(message) => {
                        let extra = item_extension(&message.extensions)?;
                        let content = message_content(&message.content, false)?;
                        match message.role {
                            MessageRole::Assistant => assistant(Some(content), None, extra),
                            role => {
                                if extra.is_some() { return Err(AdapterError::UnsupportedParameter(
                                    "Google native continuation belongs to assistant output items",
                                )); }
                                match role {
                                    MessageRole::User => chat::ChatMessage::User { content, name: None },
                                    MessageRole::System => chat::ChatMessage::System { content, name: None },
                                    MessageRole::Developer => chat::ChatMessage::Developer { content, name: None },
                                    MessageRole::Assistant => unreachable!(),
                                }
                            }
                        }
                    }
                    ResponseInputItem::FunctionCall(call) => {
                        if call.call_id.is_empty() || !calls.insert(call.call_id.clone()) {
                            return Err(AdapterError::InvalidRequest);
                        }
                        assistant(None, Some(vec![chat::ToolCall {
                            id: call.call_id.clone(), kind: chat::FunctionToolType::Function,
                            function: chat::FunctionCall {
                                name: call.name.clone(), arguments: call.arguments.clone(),
                                extensions: Default::default(),
                            }, index: None, extra_content: None,
                        }]), item_extension(&call.extensions)?)
                    }
                    ResponseInputItem::FunctionCallOutput(output) => {
                        reject_extensions(&output.extensions)?;
                        chat::ChatMessage::Tool {
                            tool_call_id: output.call_id.clone(),
                            content: message_content(&output.output, true)?,
                        }
                    }
                    ResponseInputItem::Reasoning(item) => reasoning(item)?,
                    ResponseInputItem::Unsupported(_) => return Err(AdapterError::UnsupportedParameter(
                        "Google Responses does not support this input item",
                    )),
                });
            }
        }
    }
    Ok(messages)
}

fn assistant(
    content: Option<chat::ChatContent>,
    tool_calls: Option<Vec<chat::ToolCall>>,
    extra_content: Option<Value>,
) -> chat::ChatMessage {
    chat::ChatMessage::Assistant {
        content,
        tool_calls,
        extra_content,
        function_call: None,
        reasoning_content: None,
        refusal: None,
        audio: None,
        name: None,
    }
}

fn reasoning(item: &ResponseReasoningItem) -> Result<chat::ChatMessage, AdapterError> {
    if item.encrypted_content.is_some() {
        return Err(AdapterError::UnsupportedParameter(
            "Google encrypted reasoning requires per-attempt authentication",
        ));
    }
    let extra = item_extension(&item.extensions)?.ok_or(AdapterError::UnsupportedParameter(
        "Google reasoning history requires its original native parts",
    ))?;
    let parts = continuation::restore_parts(&extra, &[])?;
    let mut original = String::new();
    for part in parts {
        match part.data {
            Some(Data::Text(text)) => {
                if !part.thought && (!text.is_empty() || part.thought_signature.is_empty()) {
                    return Err(AdapterError::InvalidRequest);
                }
                original.push_str(&text);
            }
            None if !part.thought_signature.is_empty() => {}
            _ => return Err(AdapterError::InvalidRequest),
        }
    }
    let visible = item
        .content
        .as_ref()
        .map(|parts| {
            parts
                .iter()
                .map(|part| match part {
                    ResponseReasoningText::ReasoningText { text } => text.as_str(),
                })
                .collect::<String>()
        })
        .unwrap_or_default();
    let summary = item
        .summary
        .iter()
        .map(|part| match part {
            ResponseReasoningSummary::SummaryText { text } => text.as_str(),
        })
        .collect::<String>();
    if (!item.summary.is_empty() && (summary != original || !visible.is_empty()))
        || (item.summary.is_empty() && visible != original)
    {
        return Err(AdapterError::InvalidRequest);
    }
    Ok(assistant(None, None, Some(extra)))
}

fn message_content(
    value: &ResponseMessageContent,
    tool_output: bool,
) -> Result<chat::ChatContent, AdapterError> {
    match value {
        ResponseMessageContent::Text(text) => Ok(chat::ChatContent::Text(text.clone())),
        ResponseMessageContent::Parts(parts) => Ok(chat::ChatContent::Parts(
            parts
                .iter()
                .map(|part| match part {
                    ResponseInputContent::Text(text) => {
                        reject_extensions(&text.extensions)?;
                        if !text.annotations.is_empty()
                            || text.logprobs.as_ref().is_some_and(|v| !v.is_empty())
                        {
                            return Err(AdapterError::UnsupportedParameter(
                                "Google Responses does not restore annotated or scored output text",
                            ));
                        }
                        Ok(chat::ContentPart::Text {
                            text: text.text.clone(),
                        })
                    }
                    ResponseInputContent::Image(image) if !tool_output => {
                        reject_extensions(&image.extensions)?;
                        if image.file_id.is_some() {
                            return Err(AdapterError::UnsupportedParameter(
                                "Google Responses does not resolve OpenAI file IDs",
                            ));
                        }
                        Ok(chat::ContentPart::ImageUrl {
                            image_url: chat::ImageUrl {
                                url: image
                                    .image_url
                                    .clone()
                                    .ok_or(AdapterError::InvalidRequest)?,
                                detail: image.detail,
                            },
                        })
                    }
                    _ => Err(AdapterError::UnsupportedParameter(
                        "Google Responses does not support this input content",
                    )),
                })
                .collect::<Result<Vec<_>, _>>()?,
        )),
    }
}

fn reject_extensions(extensions: &Extensions) -> Result<(), AdapterError> {
    if extensions.is_empty() {
        Ok(())
    } else {
        Err(AdapterError::UnsupportedParameter(
            "Google Responses does not support this nested request field",
        ))
    }
}

fn item_extension(extensions: &Extensions) -> Result<Option<Value>, AdapterError> {
    if extensions.keys().any(|key| key != "extra_content") {
        return Err(AdapterError::UnsupportedParameter(
            "Google Responses does not support this history item field",
        ));
    }
    Ok(extensions.get("extra_content").cloned())
}
