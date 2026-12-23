//! OpenRouter video jobs behind the gateway's existing OpenAI video vocabulary.
use bytes::Bytes;
use http::{HeaderMap, Method};
use muxwing_core::{
    domain::ProviderKind,
    protocol::videos::*,
    providers::{
        AdapterContext, AdapterError, DecodedResponse, OpenAiRequest, Operation, ProviderAdapter,
        RequestAffinity, ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk,
        UpstreamRequest,
    },
};
use serde_json::{Value, json};

const GROK_VIDEO_1_5: &str = "x-ai/grok-imagine-video-1.5";

pub struct OpenRouterVideoAdapter(pub Operation);
impl ProviderAdapter for OpenRouterVideoAdapter {
    fn validate_request(&self, model: &str, request: &OpenAiRequest) -> Result<(), AdapterError> {
        if self.0 == Operation::VideoGenerations {
            create_body(model, request).map(|_| ())
        } else {
            Ok(())
        }
    }
    fn video_deletion_policy(&self) -> VideoDeletionPolicy {
        VideoDeletionPolicy::LocalAfterCompletion
    }
    fn request_affinity(&self, r: &OpenAiRequest) -> Result<Option<RequestAffinity>, AdapterError> {
        Ok(r.video_task
            .as_ref()
            .filter(|t| t.provider == ProviderKind::OpenRouter)
            .map(|t| RequestAffinity {
                provider: ProviderKind::OpenRouter,
                binding: Some(t.target_binding.clone()),
                require_unique_target: false,
            }))
    }
    fn prepare(
        &self,
        c: AdapterContext<'_>,
        r: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        let root = format!("{}/videos", c.base_url.path().trim_end_matches('/'));
        let (method, path, body) = match self.0 {
            Operation::VideoGenerations => (
                Method::POST,
                root,
                Bytes::from(
                    serde_json::to_vec(&create_body(c.upstream_model, r)?)
                        .map_err(|_| AdapterError::InvalidRequest)?,
                ),
            ),
            Operation::VideoRetrieve => {
                let id = &r
                    .video_task
                    .as_ref()
                    .ok_or(AdapterError::InvalidRequest)?
                    .native_id;
                if !valid_id(id) {
                    return Err(AdapterError::InvalidRequest);
                }
                (Method::GET, format!("{root}/{id}"), Bytes::new())
            }
            _ => {
                return Err(unsupported(
                    "OpenRouter does not expose native video deletion",
                ));
            }
        };
        job_request(method, path, body, c.credential.expose())
    }
    fn response_decoder(&self, r: &OpenAiRequest, _: usize) -> Box<dyn ResponseDecoder> {
        job_decoder(r, false)
    }
}
pub(crate) fn job_request(
    method: Method,
    path: String,
    body: Bytes,
    credential: &str,
) -> Result<UpstreamRequest, AdapterError> {
    let mut headers = HeaderMap::new();
    headers.insert(
        "content-type",
        "application/json".parse().expect("static MIME"),
    );
    headers.insert(
        "authorization",
        format!("Bearer {}", credential)
            .parse()
            .map_err(|_| AdapterError::InvalidCredential)?,
    );
    Ok(UpstreamRequest {
        method,
        path,
        headers,
        body: body.into(),
    })
}
pub(crate) fn job_decoder(r: &OpenAiRequest, openai: bool) -> Box<dyn ResponseDecoder> {
    let (seconds, size, created_at) = if let Some(t) = &r.video_task {
        (t.seconds.clone(), t.size.clone(), t.created_at)
    } else {
        let p = VideoParameters::parse(r).expect("validated video request");
        (p.seconds.to_string(), p.size, now())
    };
    Box::new(Decoder {
        openai,
        expected_id: r.video_task.as_ref().map(|t| t.native_id.clone()),
        model: r.model.clone(),
        seconds,
        size,
        created_at,
        metadata: Default::default(),
    })
}
pub fn create_body(model: &str, r: &OpenAiRequest) -> Result<Value, AdapterError> {
    let p = VideoParameters::parse(r)?;
    if p.options.num_frames.is_some() || p.options.motion_control.is_some() {
        return Err(AdapterError::UnsupportedParameter(
            "Motion controls and frame counts require Wan video",
        ));
    }
    if !(1..=15).contains(&p.seconds) {
        return Err(unsupported(
            "Grok videos support durations of 1..=15 seconds",
        ));
    }
    if p.options.watermark || p.options.seed.is_some() {
        return Err(unsupported(
            "Grok video does not expose watermark or seed controls",
        ));
    }
    let (w, h) = dimensions(&p.size)?;
    let resolution = match w.min(h) {
        480 => "480p",
        720 => "720p",
        1080 => "1080p",
        _ => {
            return Err(unsupported(
                "Grok video requires a 480p, 720p or 1080p size",
            ));
        }
    };
    let (mut a, mut b) = (w, h);
    while b != 0 {
        (a, b) = (b, a % b);
    }
    let ratio = format!("{}:{}", w / a, h / a);
    if !["16:9", "9:16", "1:1", "4:3", "3:4", "3:2", "2:3"].contains(&ratio.as_str())
        && !matches!(p.size.as_str(), "854x480" | "480x854")
    {
        return Err(unsupported("Unsupported Grok video aspect ratio"));
    }
    let ratio = match p.size.as_str() {
        "854x480" => "16:9",
        "480x854" => "9:16",
        _ => ratio.as_str(),
    };
    let mut first = p.input_reference;
    let mut references = Vec::new();
    for reference in p.options.references {
        match (reference.kind, reference.role) {
            (ReferenceType::Image, ReferenceRole::FirstFrame) => {
                if first.replace(reference.url).is_some() {
                    return Err(AdapterError::InvalidRequest);
                }
            }
            (ReferenceType::Image, ReferenceRole::Reference) if model == GROK_VIDEO_1_5 => {
                references.push(json!({"type":"image_url","image_url":{"url":reference.url}}));
            }
            (ReferenceType::Image, ReferenceRole::Reference) => {
                return Err(unsupported(
                    "This Grok video model does not support reference images",
                ));
            }
            _ => {
                return Err(unsupported(
                    "OpenRouter Grok video does not support reference videos or last frames",
                ));
            }
        }
    }
    if let Some(uploads) = r.uploads.images() {
        if uploads.images.len() != 1 || uploads.mask.is_some() || first.is_some() {
            return Err(AdapterError::InvalidRequest);
        }
        use base64::Engine;
        let mime = match image::guess_format(&uploads.images[0])
            .map_err(|_| AdapterError::InvalidRequest)?
        {
            image::ImageFormat::Png => "image/png",
            image::ImageFormat::Jpeg => "image/jpeg",
            image::ImageFormat::WebP => "image/webp",
            _ => return Err(unsupported("Unsupported Grok first-frame image format")),
        };
        first = Some(format!(
            "data:{mime};base64,{}",
            base64::engine::general_purpose::STANDARD.encode(&uploads.images[0])
        ));
    } else if !r.uploads.is_empty() {
        return Err(AdapterError::InvalidRequest);
    }
    let mut body = json!({"model":model,"prompt":p.prompt,"duration":p.seconds,"resolution":resolution,"aspect_ratio":ratio,"generate_audio":p.options.generate_audio});
    if !references.is_empty() {
        // OpenRouter selects image-to-video when frame_images is also present.
        if first.is_some() {
            return Err(unsupported(
                "OpenRouter Grok video cannot combine a first frame with reference images",
            ));
        }
        if resolution == "1080p" {
            return Err(unsupported(
                "Grok video with reference images supports up to 720p",
            ));
        }
        body["input_references"] = references.into();
    }
    if let Some(url) = first {
        body["frame_images"] =
            json!([{"type":"image_url","image_url":{"url":url},"frame_type":"first_frame"}]);
    }
    Ok(body)
}
struct Decoder {
    openai: bool,
    expected_id: Option<String>,
    model: String,
    seconds: String,
    size: String,
    created_at: u64,
    metadata: ResponseMetadata,
}
impl ResponseDecoder for Decoder {
    fn error_decoder(
        &self,
        status: u16,
        headers: &HeaderMap,
    ) -> Option<&dyn muxwing_core::providers::ErrorDecoder> {
        crate::errors::openrouter_error_decoder(status, headers)
    }
    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        if headers
            .get("content-type")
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
        let r: Value = serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        let id = r["id"]
            .as_str()
            .filter(|id| valid_id(id))
            .ok_or(AdapterError::InvalidResponse)?;
        if self
            .expected_id
            .as_deref()
            .is_some_and(|expected| expected != id)
        {
            return Err(AdapterError::InvalidResponse);
        }
        let status = match r["status"].as_str() {
            Some("pending" | "queued") => VideoStatus::Queued,
            Some("in_progress") => VideoStatus::InProgress,
            Some("completed") => VideoStatus::Completed,
            Some("failed" | "cancelled" | "expired") => VideoStatus::Failed,
            _ => return Err(AdapterError::InvalidResponse),
        };
        if status == VideoStatus::Completed
            && !self.openai
            && !["unsigned_urls", "urls"].iter().any(|key| {
                r[*key].as_array().is_some_and(|urls| {
                    urls.first()
                        .and_then(Value::as_str)
                        .is_some_and(|v| !v.is_empty())
                })
            })
        {
            return Err(AdapterError::InvalidResponse);
        }
        let error = (status == VideoStatus::Failed).then(|| VideoError {
            code: "video_generation_failed".into(),
            message: r["error"]
                .as_str()
                .or_else(|| r.pointer("/error/message").and_then(Value::as_str))
                .unwrap_or("Video generation failed")
                .chars()
                .take(2048)
                .collect(),
        });
        let completed = status == VideoStatus::Completed;
        let url = if self.openai && completed && !r["url"].is_null() {
            let raw = r["url"].as_str().ok_or(AdapterError::InvalidResponse)?;
            let url = url::Url::parse(raw).map_err(|_| AdapterError::InvalidResponse)?;
            if url.scheme() != "https"
                || url.host_str().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.fragment().is_some()
            {
                return Err(AdapterError::InvalidResponse);
            }
            Some(raw.to_owned())
        } else {
            None
        };
        // OpenAI-compatible jobs can expose a caller-bound content endpoint
        // instead of a signed URL. Only use the validated, pinned task ID.
        let download_path = match (completed, self.openai, url.is_some()) {
            (true, true, false) => Some(format!("videos/{id}/content")),
            (true, false, _) => Some(format!("videos/{id}/content?index=0")),
            _ => None,
        };
        self.metadata.response_id = Some(id.into());
        Ok(DecodedResponse::Video(Box::new(VideoTaskResponse {
            native_failed: r["status"].as_str() == Some("failed"),
            native_id: id.into(),
            download_url: None,
            download_path,
            video: Video {
                url,
                id: id.into(),
                object: "video".into(),
                created_at: self.created_at,
                status,
                model: self.model.clone(),
                progress: if status == VideoStatus::Completed {
                    100
                } else {
                    0
                },
                seconds: if self.openai {
                    r["seconds"].as_str().unwrap_or(&self.seconds).to_owned()
                } else {
                    self.seconds.clone()
                },
                size: self.size.clone(),
                completed_at: (status == VideoStatus::Completed).then(now),
                expires_at: r["expires_at"].as_u64(),
                error,
                muxwing: None,
            },
        })))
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
fn unsupported(message: &'static str) -> AdapterError {
    AdapterError::UnsupportedParameter(message)
}
pub(crate) fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 256
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
}
fn now() -> u64 {
    muxwing_core::usage::now_ms() / 1000
}
