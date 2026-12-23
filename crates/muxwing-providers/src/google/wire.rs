use super::GoogleAccountOptions;
use bytes::Bytes;
use http::{
    HeaderMap, HeaderValue, Method,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE},
};
use muxwing_core::providers::{AdapterContext, AdapterError, UpstreamRequest};

pub(super) fn prepare(
    context: AdapterContext<'_>,
    body: Bytes,
    stream: bool,
) -> Result<UpstreamRequest, AdapterError> {
    let account = GoogleAccountOptions::parse(context.account_options)
        .map_err(|_| AdapterError::InvalidRequest)?;
    let model = context.upstream_model;
    if model.is_empty()
        || model.len() > 256
        || !model
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.' | b'@'))
    {
        return Err(AdapterError::InvalidRequest);
    }
    let operation = if stream {
        "streamGenerateContent?alt=sse"
    } else {
        "generateContent"
    };
    let path = format!(
        "{}/projects/{}/locations/{}/publishers/google/models/{}:{}",
        context.base_url.path().trim_end_matches('/'),
        account.project,
        account.location,
        model,
        operation
    );
    prepare_json(context, path, body)
}

pub(super) fn prepare_json(
    context: AdapterContext<'_>,
    path: String,
    body: Bytes,
) -> Result<UpstreamRequest, AdapterError> {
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
        path,
        headers,
        body: body.into(),
    })
}
