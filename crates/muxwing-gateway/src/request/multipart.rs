use super::{RequestReader, read_body};
use crate::execution::ExecutionError;
use async_trait::async_trait;
use bytes::Bytes;
use futures_util::stream;
use multer::{Constraints, Multipart, SizeLimit};
use muxwing_config::Snapshot;
use muxwing_core::{
    protocol::images::{COUNT, IMAGE, IMAGE_ARRAY, ImageUploads, MASK},
    providers::OpenAiRequest,
};
use pingora::prelude::Session;
use serde_json::{Value, value::RawValue};
use std::{collections::BTreeMap, convert::Infallible};

pub mod transcription;

pub struct ImageEditRequestReader;

#[async_trait]
impl RequestReader for ImageEditRequestReader {
    async fn read(
        &self,
        session: &mut Session,
        snapshot: &Snapshot,
        memory: &crate::buffering::Reservation,
    ) -> Result<OpenAiRequest, ExecutionError> {
        if session
            .req_header()
            .headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/json"))
        {
            return super::read_json_request(session, snapshot, memory).await;
        }
        decode_images(read_form(session, snapshot, memory).await?).await
    }
}

pub(crate) async fn read_form(
    session: &mut Session,
    snapshot: &Snapshot,
    memory: &crate::buffering::Reservation,
) -> Result<Multipart<'static>, ExecutionError> {
    let content_type = session
        .req_header()
        .headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let boundary = multer::parse_boundary(content_type).map_err(|_| {
        ExecutionError::new(
            415,
            "unsupported_media_type",
            "Expected multipart/form-data with a valid boundary",
        )
    })?;
    let body = read_body(session, snapshot, memory).await?;
    parse_form(body, &boundary, snapshot.config.limits.max_body_bytes)
}

/// Body collection shares JSON's configured byte limit and deadline. Parsing sees
/// an already bounded buffer, so truncated closing boundaries cannot hide unread input.
pub async fn decode(
    body: Bytes,
    boundary: &str,
    limit: usize,
) -> Result<OpenAiRequest, ExecutionError> {
    decode_images(parse_form(body, boundary, limit)?).await
}

fn parse_form(
    body: Bytes,
    boundary: &str,
    limit: usize,
) -> Result<Multipart<'static>, ExecutionError> {
    if body.len() > limit {
        return Err(ExecutionError::new(
            413,
            "body_too_large",
            "Request body exceeds configured limit",
        ));
    }
    let input = stream::once(async move { Ok::<_, Infallible>(body) });
    let constraints = Constraints::new().size_limit(
        SizeLimit::new()
            .whole_stream(limit as u64)
            .per_field(limit as u64),
    );
    Ok(Multipart::with_constraints(input, boundary, constraints))
}

async fn decode_images(mut multipart: Multipart<'static>) -> Result<OpenAiRequest, ExecutionError> {
    let mut fields: BTreeMap<String, Box<RawValue>> = BTreeMap::new();
    let mut uploads = ImageUploads::default();
    while let Some(field) = multipart.next_field().await.map_err(invalid_multipart)? {
        let name = field.name().ok_or_else(invalid_field)?.to_owned();
        let is_file = field.file_name().is_some();
        let data = field.bytes().await.map_err(invalid_multipart)?;
        match name.as_str() {
            IMAGE | IMAGE_ARRAY => {
                if data.is_empty() {
                    return Err(invalid_field());
                }
                uploads.images.push(data);
            }
            MASK => {
                if data.is_empty() || uploads.mask.replace(data).is_some() {
                    return Err(invalid_field());
                }
            }
            _ => {
                if is_file || fields.contains_key(&name) {
                    return Err(invalid_field());
                }
                let text = std::str::from_utf8(&data).map_err(|_| invalid_field())?;
                if name == "muxwing" {
                    // Preserve the raw routing object so duplicate labels remain
                    // visible to the same validator used by JSON requests.
                    fields.insert(
                        name,
                        serde_json::from_str(text).map_err(|_| invalid_field())?,
                    );
                    continue;
                }
                let value = match name.as_str() {
                    COUNT | "partial_images" | "output_compression" => {
                        Value::from(text.parse::<u64>().map_err(|_| invalid_field())?)
                    }
                    "stream" => Value::from(text.parse::<bool>().map_err(|_| invalid_field())?),
                    _ => Value::String(text.to_owned()),
                };
                fields.insert(
                    name,
                    serde_json::value::to_raw_value(&value).map_err(|_| invalid_field())?,
                );
            }
        }
    }
    if uploads.images.is_empty() {
        return Err(ExecutionError::new(
            400,
            "missing_image",
            "At least one image file is required",
        ));
    }
    let bytes = serde_json::to_vec(&fields).map_err(|_| invalid_field())?;
    let mut request: OpenAiRequest = serde_json::from_slice(&bytes).map_err(|_| invalid_field())?;
    request.uploads = muxwing_core::protocol::uploads::RequestUploads::Images(uploads);
    Ok(request)
}

fn invalid_multipart(_: multer::Error) -> ExecutionError {
    ExecutionError::new(
        400,
        "invalid_multipart",
        "Invalid or incomplete multipart request",
    )
}
fn invalid_field() -> ExecutionError {
    ExecutionError::new(
        400,
        "invalid_multipart_field",
        "Invalid, duplicate or unsupported multipart field",
    )
}
