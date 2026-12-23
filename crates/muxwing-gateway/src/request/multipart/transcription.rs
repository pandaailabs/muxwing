use super::{invalid_field, invalid_multipart, parse_form, read_form};
use crate::{execution::ExecutionError, request::RequestReader};
use async_trait::async_trait;
use bytes::Bytes;
use multer::Multipart;
use muxwing_config::Snapshot;
use muxwing_core::{
    protocol::{
        transcription::{FILE, STREAM, TEMPERATURE, TranscriptionParameters},
        uploads::{RequestUploads, UploadedFile},
    },
    providers::OpenAiRequest,
};
use pingora::prelude::Session;
use serde_json::{Map, Value};

// Bound recursive JSON objects from bracketed field names before constructing
// them. Standard SDK fields use at most two levels; provider extensions may nest.
const MAX_FORM_FIELD_DEPTH: usize = 16;

pub struct TranscriptionRequestReader;

#[async_trait]
impl RequestReader for TranscriptionRequestReader {
    async fn read(
        &self,
        session: &mut Session,
        snapshot: &Snapshot,
        memory: &crate::buffering::Reservation,
    ) -> Result<OpenAiRequest, ExecutionError> {
        decode_fields(read_form(session, snapshot, memory).await?).await
    }
}

pub async fn decode(
    body: Bytes,
    boundary: &str,
    limit: usize,
) -> Result<OpenAiRequest, ExecutionError> {
    decode_fields(parse_form(body, boundary, limit)?).await
}

async fn decode_fields(mut form: Multipart<'static>) -> Result<OpenAiRequest, ExecutionError> {
    let mut fields = Value::Object(Map::new());
    let mut file = None;
    let mut gateway_options = None;
    while let Some(field) = form.next_field().await.map_err(invalid_multipart)? {
        let name = field.name().ok_or_else(invalid_field)?.to_owned();
        let filename = field.file_name().map(str::to_owned);
        let content_type = field.content_type().map(ToString::to_string);
        let data = field.bytes().await.map_err(invalid_multipart)?;
        if name == FILE {
            if file.is_some() || data.is_empty() {
                return Err(invalid_field());
            }
            file = Some(UploadedFile {
                filename: filename
                    .filter(|value| !value.trim().is_empty())
                    .ok_or_else(invalid_field)?,
                content_type: content_type.unwrap_or_else(|| "application/octet-stream".into()),
                bytes: data,
            });
        } else {
            if filename.is_some() {
                return Err(invalid_field());
            }
            let text = std::str::from_utf8(&data).map_err(|_| invalid_field())?;
            if name == "muxwing" {
                if gateway_options.is_some() {
                    return Err(invalid_field());
                }
                gateway_options = Some(serde_json::from_str(text).map_err(|_| invalid_field())?);
                continue;
            }
            let value = match name.as_str() {
                STREAM => {
                    if text == "null" {
                        Value::Null
                    } else {
                        Value::Bool(text.parse().map_err(|_| invalid_field())?)
                    }
                }
                TEMPERATURE | "chunking_strategy[threshold]" => {
                    let number: serde_json::Number = text.parse().map_err(|_| invalid_field())?;
                    Value::Number(number)
                }
                "chunking_strategy[prefix_padding_ms]"
                | "chunking_strategy[silence_duration_ms]" => {
                    Value::from(text.parse::<u32>().map_err(|_| invalid_field())?)
                }
                _ => Value::String(text.to_owned()),
            };
            insert(&mut fields, &name, value)?;
        }
    }
    // OpenAI permits an explicit null stream parameter.
    if fields.get(STREAM).is_some_and(Value::is_null) {
        fields
            .as_object_mut()
            .ok_or_else(invalid_field)?
            .remove(STREAM);
    }
    if gateway_options.is_some() && fields.get("muxwing").is_some() {
        return Err(invalid_field());
    }
    let mut request: OpenAiRequest = serde_json::from_value(fields).map_err(|_| invalid_field())?;
    if let Some(options) = gateway_options {
        request.muxwing = options;
    }
    request.uploads =
        RequestUploads::Audio(file.ok_or_else(|| {
            ExecutionError::new(400, "missing_file", "An audio file is required")
        })?);
    TranscriptionParameters::parse(&request).map_err(ExecutionError::from)?;
    Ok(request)
}

fn insert(fields: &mut Value, name: &str, value: Value) -> Result<(), ExecutionError> {
    let mut components = name.split('[');
    let root = components
        .next()
        .filter(|name| !name.is_empty() && !name.contains(']'))
        .ok_or_else(invalid_field)?;
    let mut path = vec![root];
    for component in components {
        if path.len() >= MAX_FORM_FIELD_DEPTH {
            return Err(invalid_field());
        }
        path.push(
            component
                .strip_suffix(']')
                .filter(|name| !name.contains(']'))
                .ok_or_else(invalid_field)?,
        );
    }
    let mut target = fields;
    for (index, key) in path.iter().enumerate() {
        let last = index + 1 == path.len();
        if last {
            if key.is_empty() {
                target.as_array_mut().ok_or_else(invalid_field)?.push(value);
            } else {
                let object = target.as_object_mut().ok_or_else(invalid_field)?;
                if object.contains_key(*key) {
                    return Err(invalid_field());
                }
                object.insert((*key).to_owned(), value);
            }
            return Ok(());
        }
        if key.is_empty() {
            return Err(invalid_field());
        }
        target = target
            .as_object_mut()
            .ok_or_else(invalid_field)?
            .entry((*key).to_owned())
            .or_insert_with(|| {
                if path[index + 1].is_empty() {
                    Value::Array(Vec::new())
                } else {
                    Value::Object(Map::new())
                }
            });
    }
    Err(invalid_field())
}
