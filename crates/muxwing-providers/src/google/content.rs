use super::{continuation, media::ImageMimeTypes};
use base64::{Engine, engine::general_purpose::STANDARD};
use google_cloud_aiplatform_v1::model::{
    Blob, Content, FileData, FunctionCall, FunctionResponse, Part,
    part::{Data, MediaResolution, media_resolution::Level},
};
use muxwing_core::{
    protocol::chat::{ChatContent, ChatMessage, ContentPart, FileInput, ImageDetail, ImageUrl},
    providers::AdapterError,
};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::BTreeMap;

// Vertex Content.role is a string in the official SDK.
const USER_ROLE: &str = "user";
const MODEL_ROLE: &str = "model";
pub(super) const IMAGE_MIME_TYPES: &[&str] = &[
    "image/png",
    "image/jpeg",
    "image/webp",
    "image/heic",
    "image/heif",
];

pub(super) fn native_json<T: DeserializeOwned>(value: Value) -> Result<T, AdapterError> {
    serde_json::from_value(value).map_err(|_| AdapterError::InvalidRequest)
}

pub(super) fn messages_to_contents(
    messages: &[ChatMessage],
    images: &ImageMimeTypes,
) -> Result<(Vec<Content>, Vec<Part>), AdapterError> {
    let mut contents: Vec<Content> = Vec::new();
    let mut system = Vec::new();
    let mut calls: BTreeMap<String, String> = BTreeMap::new();
    for message in messages {
        let (role, mut parts) = match message {
            ChatMessage::System { content, name } | ChatMessage::Developer { content, name } => {
                reject_name(name)?;
                let parts = content_parts(content, images)?;
                if parts.iter().any(|v| !matches!(v.data, Some(Data::Text(_)))) {
                    return Err(AdapterError::InvalidRequest);
                }
                system.extend(parts);
                continue;
            }
            ChatMessage::User { content, name } => {
                reject_name(name)?;
                (USER_ROLE, content_parts(content, images)?)
            }
            ChatMessage::Tool {
                tool_call_id,
                content,
            } => {
                let name = calls
                    .remove(tool_call_id)
                    .ok_or(AdapterError::InvalidRequest)?;
                let text = content_text(content)?;
                (USER_ROLE, vec![tool_result(name, &text)?])
            }
            ChatMessage::Function { name, content } => {
                (USER_ROLE, vec![tool_result(name.clone(), content)?])
            }
            ChatMessage::Assistant {
                content,
                tool_calls,
                function_call,
                extra_content,
                refusal,
                audio,
                name,
                ..
            } => {
                reject_name(name)?;
                if refusal.is_some() || audio.is_some() {
                    return Err(AdapterError::UnsupportedParameter(
                        "Google chat cannot map this assistant content",
                    ));
                }
                if tool_calls.is_some() && function_call.is_some() {
                    return Err(AdapterError::InvalidRequest);
                }
                let mut parts = content
                    .as_ref()
                    .map(|content| content_parts(content, images))
                    .transpose()?
                    .unwrap_or_default();
                for call in tool_calls.iter().flatten() {
                    if call.id.is_empty()
                        || calls
                            .insert(call.id.clone(), call.function.name.clone())
                            .is_some()
                    {
                        return Err(AdapterError::InvalidRequest);
                    }
                    let mut part = function_part(&call.function)?;
                    if let Some(extension) = &call.extra_content {
                        continuation::restore_signature(extension, &mut part)?;
                    }
                    parts.push(part);
                }
                if let Some(function) = function_call {
                    parts.push(function_part(function)?);
                }
                if let Some(extension) = extra_content {
                    parts = continuation::restore_parts(extension, &parts)?;
                }
                (MODEL_ROLE, parts)
            }
        };
        if parts.is_empty() {
            return Err(AdapterError::InvalidRequest);
        }
        if let Some(previous) = contents.last_mut().filter(|v| v.role == role) {
            previous.parts.append(&mut parts);
        } else {
            contents.push(Content::new().set_role(role).set_parts(parts));
        }
    }
    if contents.is_empty() || !calls.is_empty() {
        return Err(AdapterError::InvalidRequest);
    }
    Ok((contents, system))
}

fn reject_name(name: &Option<String>) -> Result<(), AdapterError> {
    if name.is_some() {
        return Err(AdapterError::UnsupportedParameter(
            "Google does not expose named chat participants",
        ));
    }
    Ok(())
}

fn function_part(
    function: &muxwing_core::protocol::chat::FunctionCall,
) -> Result<Part, AdapterError> {
    if function.name.is_empty() {
        return Err(AdapterError::InvalidRequest);
    }
    let args: serde_json::Map<String, Value> =
        serde_json::from_str(&function.arguments).map_err(|_| AdapterError::InvalidRequest)?;
    Ok(Part::new().set_function_call(FunctionCall::new().set_name(&function.name).set_args(args)))
}

fn tool_result(name: String, text: &str) -> Result<Part, AdapterError> {
    #[derive(serde::Serialize)]
    struct ToolOutput {
        output: Value,
    }
    if name.is_empty() {
        return Err(AdapterError::InvalidRequest);
    }
    let output = ToolOutput {
        output: serde_json::from_str(text).unwrap_or_else(|_| Value::String(text.into())),
    };
    let response: serde_json::Map<String, Value> =
        native_json(serde_json::to_value(output).map_err(|_| AdapterError::InvalidRequest)?)?;
    Ok(Part::new().set_function_response(
        FunctionResponse::new()
            .set_name(name)
            .set_response(response),
    ))
}

fn content_text(content: &ChatContent) -> Result<String, AdapterError> {
    match content {
        ChatContent::Text(text) => Ok(text.clone()),
        ChatContent::Parts(parts) => {
            let mut text = String::new();
            for part in parts {
                match part {
                    ContentPart::Text { text: value } => text.push_str(value),
                    _ => return Err(AdapterError::InvalidRequest),
                }
            }
            Ok(text)
        }
    }
}

fn content_parts(
    content: &ChatContent,
    images: &ImageMimeTypes,
) -> Result<Vec<Part>, AdapterError> {
    match content {
        ChatContent::Text(text) => Ok(vec![Part::new().set_text(text)]),
        ChatContent::Parts(parts) => parts
            .iter()
            .map(|part| match part {
                ContentPart::Text { text } => Ok(Part::new().set_text(text)),
                ContentPart::ImageUrl { image_url } => image_part(image_url, images),
                ContentPart::File { file } => file_part(file),
            })
            .collect(),
    }
}

fn file_part(file: &FileInput) -> Result<Part, AdapterError> {
    // Chat Completions file_data is a base64 data URL. Provider file IDs cannot
    // be carried across accounts, so callers must supply the document bytes.
    if file.file_id.is_some() {
        return Err(AdapterError::UnsupportedParameter(
            "Google chat requires inline file_data, not file_id",
        ));
    }
    let (mime, data) = file
        .file_data
        .as_deref()
        .and_then(|value| value.strip_prefix("data:"))
        .and_then(|value| value.split_once(";base64,"))
        .ok_or(AdapterError::InvalidRequest)?;
    if !matches!(mime, "application/pdf" | "text/plain") || data.len() > 28 * 1024 * 1024 {
        return Err(AdapterError::InvalidRequest);
    }
    let bytes = STANDARD
        .decode(data)
        .map_err(|_| AdapterError::InvalidRequest)?;
    if bytes.is_empty() || bytes.len() > 20 * 1024 * 1024 {
        return Err(AdapterError::InvalidRequest);
    }
    Ok(Part::new().set_inline_data(Blob::new().set_mime_type(mime).set_data(bytes)))
}

fn image_part(image: &ImageUrl, images: &ImageMimeTypes) -> Result<Part, AdapterError> {
    // Preserve per-image quality choices, including mixed-image requests.
    // https://docs.cloud.google.com/gemini-enterprise-agent-platform/models/start/get-started-with-gemini-3
    let resolution = match image.detail {
        Some(ImageDetail::Low) => Some(MediaResolution::new().set_level(Level::MediaResolutionLow)),
        Some(ImageDetail::High) => {
            Some(MediaResolution::new().set_level(Level::MediaResolutionHigh))
        }
        None | Some(ImageDetail::Auto) => None,
    };
    let part = if let Some(data_url) = image.url.strip_prefix("data:") {
        let (header, data) = data_url
            .split_once(',')
            .ok_or(AdapterError::UnsupportedParameter("Google chat image URLs require media storage resolution; inline data URLs are supported"))?;
        let mime = header
            .strip_suffix(";base64")
            .filter(|value| IMAGE_MIME_TYPES.contains(value))
            .ok_or(AdapterError::InvalidRequest)?;
        let bytes = STANDARD
            .decode(data)
            .map_err(|_| AdapterError::InvalidRequest)?;
        if bytes.is_empty() {
            return Err(AdapterError::InvalidRequest);
        }
        Part::new().set_inline_data(Blob::new().set_mime_type(mime).set_data(bytes))
    } else {
        let image_input = images
            .get(&image.url)
            .ok_or(AdapterError::UnsupportedParameter(
                "Google HTTP image URLs require asynchronous MIME preparation",
            ))?;
        match &image_input.bytes {
            Some(bytes) => Part::new().set_inline_data(
                Blob::new()
                    .set_mime_type(&image_input.mime)
                    .set_data(bytes.clone()),
            ),
            None => Part::new().set_file_data(
                FileData::new()
                    .set_file_uri(&image.url)
                    .set_mime_type(&image_input.mime),
            ),
        }
    };
    Ok(part.set_or_clear_media_resolution(resolution))
}
