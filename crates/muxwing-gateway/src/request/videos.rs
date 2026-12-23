use super::{RequestReader, read_body};
use crate::execution::ExecutionError;
use async_trait::async_trait;
use muxwing_config::Snapshot;
use muxwing_core::{
    protocol::{images::ImageUploads, uploads::RequestUploads, videos::DEFAULT_MODEL},
    providers::OpenAiRequest,
};
use pingora::prelude::Session;
use serde_json::value::{RawValue, to_raw_value};
use std::collections::BTreeMap;

pub struct VideoRequestReader;
#[async_trait]
impl RequestReader for VideoRequestReader {
    async fn read(
        &self,
        session: &mut Session,
        snapshot: &Snapshot,
        memory: &crate::buffering::Reservation,
    ) -> Result<OpenAiRequest, ExecutionError> {
        let json = session
            .req_header()
            .headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/json"));
        if json {
            return decode_json(&read_body(session, snapshot, memory).await?);
        }
        let mut form = super::multipart::read_form(session, snapshot, memory).await?;
        let mut values: BTreeMap<String, Box<RawValue>> = BTreeMap::new();
        let mut image = None;
        while let Some(field) = form.next_field().await.map_err(|_| invalid())? {
            let name = field.name().ok_or_else(invalid)?.to_owned();
            let file = field.file_name().is_some()
                || field.content_type().is_some_and(|v| v.type_() == "image");
            let data = field.bytes().await.map_err(|_| invalid())?;
            if name == "input_reference" && file {
                if data.is_empty() || image.replace(data).is_some() || values.contains_key(&name) {
                    return Err(invalid());
                }
                continue;
            }
            if file || values.contains_key(&name) || (name == "input_reference" && image.is_some())
            {
                return Err(invalid());
            }
            let text = std::str::from_utf8(&data).map_err(|_| invalid())?;
            let value = if matches!(name.as_str(), "muxwing" | "input_reference") {
                serde_json::from_str(text).map_err(|_| invalid())?
            } else {
                to_raw_value(text).map_err(|_| invalid())?
            };
            values.insert(name, value);
        }
        values
            .entry("model".into())
            .or_insert_with(|| to_raw_value(DEFAULT_MODEL).expect("static string"));
        let mut request: OpenAiRequest =
            serde_json::from_slice(&serde_json::to_vec(&values).map_err(|_| invalid())?)
                .map_err(|_| invalid())?;
        if let Some(image) = image {
            request.uploads = RequestUploads::Images(ImageUploads {
                images: vec![image],
                mask: None,
            });
        }
        Ok(request)
    }
}
pub fn decode_json(bytes: &[u8]) -> Result<OpenAiRequest, ExecutionError> {
    let mut value: BTreeMap<String, Box<RawValue>> =
        serde_json::from_slice(bytes).map_err(|_| invalid())?;
    value
        .entry("model".into())
        .or_insert_with(|| to_raw_value(DEFAULT_MODEL).expect("static string"));
    serde_json::from_slice(&serde_json::to_vec(&value).map_err(|_| invalid())?)
        .map_err(|_| invalid())
}
fn invalid() -> ExecutionError {
    ExecutionError::new(
        400,
        "invalid_video_request",
        "Invalid, duplicate or unsupported video request field",
    )
}
