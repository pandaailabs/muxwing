//! Auxiliary storage and operation queries; inference submission stays in Pingora.
use bytes::{Bytes, BytesMut};

use muxwing_core::{
    credentials::UpstreamCredential,
    providers::{AdapterError, ResponseBuffer},
};
use reqwest::{Client, Method, StatusCode};
use serde::de::DeserializeOwned;
use std::{
    sync::Arc,
    time::{Duration, Instant, SystemTime},
};
use url::Url;

#[derive(Clone)]
pub(crate) struct Auxiliary {
    pub client: Client,
    pub credential: Arc<dyn UpstreamCredential>,
    pub deadline: Instant,
    pub max_response_bytes: usize,
}

pub(crate) struct Reply {
    pub status: StatusCode,
    pub body: Bytes,
    retry_after: Option<Duration>,
}

impl Auxiliary {
    #[cfg(feature = "google")]
    pub async fn request(
        &self,
        method: Method,
        url: Url,
        body: Option<(Bytes, &str)>,
    ) -> Result<Reply, AdapterError> {
        self.request_buffered(method, url, body, None).await
    }

    async fn request_buffered(
        &self,
        method: Method,
        url: Url,
        body: Option<(Bytes, &str)>,
        buffer: Option<&dyn ResponseBuffer>,
    ) -> Result<Reply, AdapterError> {
        let token = tokio::time::timeout_at(self.deadline.into(), self.credential.token())
            .await
            .map_err(|_| AdapterError::UpstreamUnavailable)?
            .map_err(|_| AdapterError::UpstreamUnavailable)?;
        let remaining = self
            .deadline
            .checked_duration_since(Instant::now())
            .ok_or(AdapterError::UpstreamUnavailable)?;
        let headers = self.credential.headers_for(&url);
        let mut request = self
            .client
            .request(method, url)
            .bearer_auth(token.expose())
            .timeout(remaining);
        if let Some(headers) = headers {
            request = request.headers(headers.clone());
        }
        if let Some((bytes, content_type)) = body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, content_type)
                .body(bytes);
        }
        let mut response = request
            .send()
            .await
            .map_err(|_| AdapterError::UpstreamUnavailable)?;
        let status = response.status();
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| muxwing_core::protocol::retry_after::parse(value, SystemTime::now()));
        if response
            .content_length()
            .is_some_and(|length| length > self.max_response_bytes as u64)
        {
            return Err(AdapterError::InvalidResponse);
        }
        let mut bytes = BytesMut::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| AdapterError::UpstreamUnavailable)?
        {
            if chunk.len() > self.max_response_bytes.saturating_sub(bytes.len()) {
                return Err(AdapterError::InvalidResponse);
            }
            if let Some(buffer) = buffer {
                buffer.retain(bytes.len() + chunk.len())?;
            }
            bytes.extend_from_slice(&chunk);
        }
        Ok(Reply {
            status,
            body: bytes.freeze(),
            retry_after,
        })
    }

    pub async fn get_json<T: DeserializeOwned>(
        &self,
        url: Url,
        poll_interval: Duration,
        buffer: Option<&dyn ResponseBuffer>,
    ) -> Result<T, AdapterError> {
        loop {
            if Instant::now() >= self.deadline {
                return Err(AdapterError::UpstreamUnavailable);
            }
            let delay = match self
                .request_buffered(Method::GET, url.clone(), None, buffer)
                .await
            {
                Ok(reply) if reply.status.is_success() => return json(&reply.body),
                Ok(reply)
                    if reply.status.is_server_error()
                        || matches!(reply.status.as_u16(), 408 | 429) =>
                {
                    reply
                        .retry_after
                        .unwrap_or(poll_interval)
                        .max(poll_interval)
                }
                Ok(_) => return Err(AdapterError::UpstreamUnavailable),
                Err(AdapterError::UpstreamUnavailable) => poll_interval,
                Err(error) => return Err(error),
            };
            // GET retries do not resubmit inference or consume another account.
            let remaining = self
                .deadline
                .checked_duration_since(Instant::now())
                .ok_or(AdapterError::UpstreamUnavailable)?;
            tokio::time::sleep(delay.min(remaining)).await;
        }
    }
}

pub(crate) fn json<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, AdapterError> {
    serde_json::from_slice(bytes).map_err(|_| AdapterError::InvalidResponse)
}

pub(crate) fn path(base: &Url, segments: &[&str]) -> Result<Url, AdapterError> {
    let mut url = base.clone();
    url.path_segments_mut()
        .map_err(|_| AdapterError::InvalidRequest)?
        .pop_if_empty()
        .extend(segments.iter().copied());
    Ok(url)
}
