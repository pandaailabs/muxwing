use super::request::{AccountOptions, EXTENSION, Plan, TASKS_PATH};
use crate::auxiliary::{Auxiliary, json, path};
use bytes::{Bytes, BytesMut};
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::{
    media::{MediaObject, MediaType},
    protocol::images::{GeneratedImage, GeneratedImages, ImageFailure},
    providers::{
        AdapterError, DecodedResponse, ResponseBuffer, ResponseDecoder, ResponseMetadata,
        ResponseMode, StreamChunk,
    },
};
use serde::Deserialize;
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use url::Url;

#[derive(Deserialize)]
struct Envelope {
    output: Option<Output>,
    usage: Option<Value>,
    code: Option<String>,
}
#[derive(Deserialize)]
struct Output {
    task_id: String,
    task_status: TaskStatus,
    #[serde(default)]
    results: Vec<Image>,
    code: Option<String>,
}
#[derive(Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum TaskStatus {
    Pending,
    Running,
    Succeeded,
    Failed,
    Canceled,
    Unknown,
}
#[derive(Deserialize)]
struct Image {
    url: Option<String>,
    code: Option<String>,
    orig_prompt: Option<String>,
    actual_prompt: Option<String>,
}
struct Prepared {
    http: Auxiliary,
    base_url: Url,
    options: AccountOptions,
}
pub(super) struct ImageTaskResponse {
    plan: Option<Plan>,
    prepared: Option<Prepared>,
    metadata: ResponseMetadata,
    completed: Option<Output>,
    finished: bool,
}
impl ImageTaskResponse {
    pub fn new(plan: Plan) -> Self {
        Self::unprepared(Ok(plan))
    }
    pub fn unprepared(plan: Result<Plan, AdapterError>) -> Self {
        Self {
            plan: plan.ok(),
            prepared: None,
            metadata: Default::default(),
            completed: None,
            finished: false,
        }
    }
    pub fn prepared(mut self, http: Auxiliary, base_url: Url, options: AccountOptions) -> Self {
        self.prepared = Some(Prepared {
            http,
            base_url,
            options,
        });
        self
    }
    fn accept(&mut self, envelope: Envelope) -> Result<(), AdapterError> {
        if self.completed.is_some() || self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        if let Some(usage) = envelope.usage {
            if !usage.is_object() {
                return Err(AdapterError::InvalidResponse);
            }
            self.metadata.usage.observe_usage(&usage);
        }
        if envelope.code.is_some_and(|s| !s.is_empty()) {
            self.metadata.failed = true;
            return Err(AdapterError::InvalidResponse);
        }
        let output = envelope.output.ok_or(AdapterError::InvalidResponse)?;
        if output.task_id.is_empty()
            || output.task_id.len() > 256
            || !output
                .task_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            || self
                .metadata
                .response_id
                .as_ref()
                .is_some_and(|id| id != &output.task_id)
        {
            return Err(AdapterError::InvalidResponse);
        }
        self.metadata.response_id = Some(output.task_id.clone());
        match output.task_status {
            TaskStatus::Pending | TaskStatus::Running => {
                if !output.results.is_empty() || output.code.is_some() {
                    return Err(AdapterError::InvalidResponse);
                }
            }
            TaskStatus::Succeeded => {
                self.completed = Some(output);
            }
            TaskStatus::Failed | TaskStatus::Canceled | TaskStatus::Unknown => {
                self.metadata.failed = true;
                self.finished = true;
                return Err(AdapterError::UpstreamUnavailable);
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl ResponseDecoder for ImageTaskResponse {
    fn error_decoder(
        &self,
        status: u16,
        headers: &HeaderMap,
    ) -> Option<&dyn muxwing_core::providers::ErrorDecoder> {
        crate::errors::dashscope_error_decoder(status, headers)
    }

    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        if headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/json"))
        {
            Ok(ResponseMode::Buffered)
        } else {
            Err(AdapterError::InvalidResponse)
        }
    }
    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        self.accept(json(&body)?)?;
        // Even immediate completion goes through bounded asynchronous media retrieval.
        Ok(DecodedResponse::Pending)
    }
    async fn resolve_pending(
        &mut self,
        buffer: &dyn ResponseBuffer,
    ) -> Result<DecodedResponse, AdapterError> {
        if self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        while self.completed.is_none() {
            let prepared = self.prepared.as_ref().ok_or(AdapterError::InvalidRequest)?;
            let interval = Duration::from_millis(prepared.options.poll_interval_ms);
            let remaining = prepared
                .http
                .deadline
                .checked_duration_since(Instant::now())
                .ok_or(AdapterError::UpstreamUnavailable)?;
            tokio::time::sleep(interval.min(remaining)).await;
            let id = self
                .metadata
                .response_id
                .as_deref()
                .ok_or(AdapterError::InvalidResponse)?;
            let url = path(&prepared.base_url, &[TASKS_PATH, id])?;
            let envelope = prepared.http.get_json(url, interval, Some(buffer)).await?;
            self.accept(envelope)?;
        }
        self.finished = true;
        let output = self.completed.take().ok_or(AdapterError::InvalidResponse)?;
        let plan = self.plan.as_ref().ok_or(AdapterError::InvalidRequest)?;
        let prepared = self.prepared.as_ref().ok_or(AdapterError::InvalidRequest)?;
        if output.results.len() > plan.count {
            return Err(AdapterError::InvalidResponse);
        }
        let mut images = Vec::new();
        let mut failures = Vec::new();
        let mut retained = 0;
        for (index, result) in output.results.into_iter().enumerate() {
            let download = async {
                if result.code.is_some_and(|s| !s.is_empty()) {
                    return Err(AdapterError::InvalidResponse);
                }
                let url = result.url.ok_or(AdapterError::InvalidResponse)?;
                let url = Url::parse(&url).map_err(|_| AdapterError::InvalidResponse)?;
                download(&prepared.http, &prepared.options, url, buffer, retained).await
            }
            .await;
            match download {
                Ok(object) => {
                    retained += object.bytes.len();
                    images.push(GeneratedImage { index,object,extra_content:Some(json!({EXTENSION:{
                    "task_id":output.task_id,"orig_prompt":result.orig_prompt,"actual_prompt":result.actual_prompt}})) });
                }
                Err(AdapterError::BufferCapacity) => return Err(AdapterError::BufferCapacity),
                Err(_) => failures.push(ImageFailure {
                    image_index: index,
                    code: "upstream_image_unavailable",
                }),
            }
        }
        for index in (images.len() + failures.len())..plan.count {
            failures.push(ImageFailure {
                image_index: index,
                code: "upstream_image_missing",
            });
        }
        self.metadata.partial = !failures.is_empty();
        self.metadata.failed = images.is_empty();
        if self.metadata.failed {
            return Err(AdapterError::InvalidResponse);
        }
        Ok(DecodedResponse::Images(GeneratedImages {
            created: muxwing_core::usage::now_ms() / 1000,
            images,
            format: plan.format,
            text: String::new(),
            failures,
        }))
    }
    fn stream(&mut self, _: Bytes) -> Result<StreamChunk, AdapterError> {
        Err(AdapterError::InvalidResponse)
    }
    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        Err(AdapterError::InvalidResponse)
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}

async fn download(
    http: &Auxiliary,
    options: &AccountOptions,
    url: Url,
    buffer: &dyn ResponseBuffer,
    retained: usize,
) -> Result<MediaObject, AdapterError> {
    if !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
        || !options
            .image_origins
            .iter()
            .any(|origin| origin.origin() == url.origin())
    {
        return Err(AdapterError::InvalidResponse);
    }
    let remaining = http
        .deadline
        .checked_duration_since(Instant::now())
        .ok_or(AdapterError::UpstreamUnavailable)?;
    // This request deliberately has no upstream Authorization header. Signed CDN
    // queries retain their original origin; redirects are disabled on this client.
    let mut response = http
        .client
        .get(url)
        .timeout(remaining.min(Duration::from_millis(options.download_timeout_ms)))
        .send()
        .await
        .map_err(|_| AdapterError::UpstreamUnavailable)?;
    if !response.status().is_success()
        || response
            .content_length()
            .is_some_and(|size| size > options.max_image_bytes as u64)
    {
        return Err(AdapterError::InvalidResponse);
    }
    let mime = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .ok_or(AdapterError::InvalidResponse)?;
    let content_type =
        MediaType::from_mime(mime.trim()).map_err(|_| AdapterError::InvalidResponse)?;
    let mut body = BytesMut::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| AdapterError::UpstreamUnavailable)?
    {
        if chunk.len() > options.max_image_bytes.saturating_sub(body.len()) {
            return Err(AdapterError::InvalidResponse);
        }
        buffer.retain(retained + body.len() + chunk.len())?;
        body.extend_from_slice(&chunk);
    }
    let format = image::guess_format(&body).map_err(|_| AdapterError::InvalidResponse)?;
    if !matches!(
        (format, content_type),
        (image::ImageFormat::Png, MediaType::Png)
            | (image::ImageFormat::Jpeg, MediaType::Jpeg)
            | (image::ImageFormat::WebP, MediaType::Webp)
    ) {
        return Err(AdapterError::InvalidResponse);
    }
    Ok(MediaObject {
        bytes: body.freeze(),
        content_type,
    })
}

#[cfg(test)]
mod tests;
