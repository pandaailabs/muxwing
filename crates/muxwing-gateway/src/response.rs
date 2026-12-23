use crate::{context::RequestContext, execution::ExecutionError};
use bytes::Bytes;
use muxwing_core::protocol::ErrorResponse;
use pingora::{Error, ErrorType, Result, http::ResponseHeader, prelude::Session};
use serde::Serialize;

pub async fn send_execution_error(
    session: &mut Session,
    ctx: &mut RequestContext,
    error: ExecutionError,
) -> Result<()> {
    let status = error.status;
    let kind = match error.status {
        429 => "rate_limit_error",
        400..=499 => "invalid_request_error",
        _ => "server_error",
    };
    let response = ErrorResponse::new(error.message, kind, error.code);
    ctx.failure = Some(error);
    send_json(session, ctx, status, &response).await
}

pub async fn send_json<T: Serialize>(
    session: &mut Session,
    ctx: &RequestContext,
    status: u16,
    value: &T,
) -> Result<()> {
    send_json_with_headers(session, ctx, status, value, &[]).await
}

pub async fn send_json_with_headers<T: Serialize>(
    session: &mut Session,
    ctx: &RequestContext,
    status: u16,
    value: &T,
    headers: &[(&'static str, &str)],
) -> Result<()> {
    let body = serde_json::to_vec(value).map_err(|_| Error::new(ErrorType::InternalError))?;
    write_json_bytes(session, ctx, status, body.into(), headers).await
}

pub async fn send_json_bytes(
    session: &mut Session,
    ctx: &mut RequestContext,
    status: u16,
    body: Bytes,
    headers: &[(&'static str, &str)],
) -> Result<()> {
    ctx.output_committed = true;
    write_json_bytes(session, ctx, status, body, headers).await
}

async fn write_json_bytes(
    session: &mut Session,
    ctx: &RequestContext,
    status: u16,
    body: Bytes,
    headers: &[(&'static str, &str)],
) -> Result<()> {
    let mut header = ResponseHeader::build(status, None)?;
    header.insert_header("content-type", "application/json")?;
    header.insert_header("content-length", body.len().to_string())?;
    header.insert_header("x-request-id", ctx.request_id.as_str())?;
    header.insert_header("cache-control", "no-store")?;
    for (name, value) in headers {
        header.insert_header(*name, *value)?;
    }
    session
        .write_response_header(Box::new(header), false)
        .await?;
    session.write_response_body(Some(body), true).await
}
