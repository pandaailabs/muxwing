//! Reqwest supplies MIME encoding only; Pingora remains the HTTP transport.
use futures_util::TryStreamExt;
use http::HeaderValue;
use muxwing_core::{
    protocol::uploads::UploadedFile,
    providers::{AdapterError, UpstreamBody},
};
use reqwest::multipart::{Form, Part};
use serde_json::Value;

pub(crate) fn file(file: &UploadedFile) -> Result<Part, AdapterError> {
    Part::stream_with_length(
        reqwest::Body::from(file.bytes.clone()),
        file.bytes.len() as u64,
    )
    .file_name(file.filename.clone())
    .mime_str(&file.content_type)
    .map_err(|_| AdapterError::InvalidRequest)
}

pub(crate) fn field(mut form: Form, name: String, value: Value) -> Form {
    match value {
        Value::Null => form,
        Value::Array(values) => {
            for value in values {
                form = field(form, format!("{name}[]"), value);
            }
            form
        }
        Value::Object(values) => {
            for (key, value) in values {
                form = field(form, format!("{name}[{key}]"), value);
            }
            form
        }
        Value::String(value) => form.text(name, value),
        value => form.text(name, value.to_string()),
    }
}

pub(crate) fn encode(form: Form) -> Result<(HeaderValue, UpstreamBody), AdapterError> {
    let content_type = format!("multipart/form-data; boundary={}", form.boundary())
        .parse()
        .map_err(|_| AdapterError::InvalidRequest)?;
    Ok((
        content_type,
        UpstreamBody::Stream(Box::pin(
            form.into_stream().map_err(|_| AdapterError::InvalidRequest),
        )),
    ))
}
