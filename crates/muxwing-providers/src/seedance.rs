//! BytePlus ModelArk asynchronous video tasks behind the OpenAI video vocabulary.
use bytes::Bytes;
use http::{HeaderMap, Method};
use muxwing_core::{
    domain::ProviderKind,
    protocol::videos::{
        ReferenceRole, ReferenceType, Video, VideoError, VideoParameters, VideoStatus,
        VideoTaskResponse,
    },
    providers::{
        AdapterContext, AdapterError, DecodedResponse, OpenAiRequest, Operation, ProviderAdapter,
        RequestAffinity, ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk,
        UpstreamRequest,
    },
};
use serde_json::{Value, json};

pub struct SeedanceAdapter(pub Operation);

impl ProviderAdapter for SeedanceAdapter {
    fn validate_request(&self, model: &str, request: &OpenAiRequest) -> Result<(), AdapterError> {
        if self.0 == Operation::VideoGenerations {
            create_body(model, request).map(|_| ())
        } else {
            Ok(())
        }
    }
    fn request_affinity(
        &self,
        request: &OpenAiRequest,
    ) -> Result<Option<RequestAffinity>, AdapterError> {
        Ok(request
            .video_task
            .as_ref()
            .filter(|task| task.provider == ProviderKind::Byteplus)
            .map(|task| RequestAffinity {
                provider: ProviderKind::Byteplus,
                binding: Some(task.target_binding.clone()),
                require_unique_target: false,
            }))
    }

    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        let root = format!(
            "{}/contents/generations/tasks",
            context.base_url.path().trim_end_matches('/')
        );
        let (method, path, body) = match self.0 {
            Operation::VideoGenerations => (
                Method::POST,
                root,
                Bytes::from(
                    serde_json::to_vec(&create_body(context.upstream_model, request)?)
                        .map_err(|_| AdapterError::InvalidRequest)?,
                ),
            ),
            Operation::VideoRetrieve | Operation::VideoDelete => {
                let task = request
                    .video_task
                    .as_ref()
                    .ok_or(AdapterError::InvalidRequest)?;
                if !valid_id(&task.native_id) {
                    return Err(AdapterError::InvalidRequest);
                }
                (
                    if self.0 == Operation::VideoDelete {
                        Method::DELETE
                    } else {
                        Method::GET
                    },
                    format!("{root}/{}", task.native_id),
                    Bytes::new(),
                )
            }
            _ => return Err(AdapterError::InvalidRequest),
        };
        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            format!("Bearer {}", context.credential.expose())
                .parse()
                .map_err(|_| AdapterError::InvalidCredential)?,
        );
        headers.insert(
            "content-type",
            "application/json".parse().expect("static MIME"),
        );
        Ok(UpstreamRequest {
            method,
            path,
            headers,
            body: body.into(),
        })
    }

    fn response_decoder(&self, request: &OpenAiRequest, _: usize) -> Box<dyn ResponseDecoder> {
        let (seconds, size, created_at) = if let Some(task) = &request.video_task {
            (task.seconds.clone(), task.size.clone(), task.created_at)
        } else {
            let p = VideoParameters::parse(request)
                .expect("video request was validated during preparation");
            (p.seconds.to_string(), p.size, now_seconds())
        };
        Box::new(Decoder {
            operation: self.0,
            expected_id: request.video_task.as_ref().map(|t| t.native_id.clone()),
            model: request.model.clone(),
            seconds,
            size,
            created_at,
            metadata: ResponseMetadata::default(),
        })
    }
}

pub fn create_body(model: &str, request: &OpenAiRequest) -> Result<Value, AdapterError> {
    let p = VideoParameters::parse(request)?;
    if p.options.num_frames.is_some() || p.options.motion_control.is_some() {
        return Err(AdapterError::UnsupportedParameter(
            "Motion controls and frame counts require Wan video",
        ));
    }
    if !(4..=15).contains(&p.seconds) {
        return Err(AdapterError::UnsupportedParameter(
            "Seedance 2.0 supports video durations of 4..=15 seconds",
        ));
    }
    let (resolution, ratio) = match p.size.as_str() {
        "720x1280" => ("720p", "9:16"),
        "1280x720" => ("720p", "16:9"),
        "720x720" => ("720p", "1:1"),
        "960x720" => ("720p", "4:3"),
        "720x960" => ("720p", "3:4"),
        "1680x720" => ("720p", "21:9"),
        "480x864" => ("480p", "9:16"),
        "864x480" => ("480p", "16:9"),
        "480x480" => ("480p", "1:1"),
        "640x480" => ("480p", "4:3"),
        "480x640" => ("480p", "3:4"),
        "1120x480" => ("480p", "21:9"),
        _ => {
            return Err(AdapterError::UnsupportedParameter(
                "Seedance 2.0 requires a supported 480p or 720p size",
            ));
        }
    };
    let mut references = p.options.references.clone();
    if let Some(url) = p.input_reference {
        references.insert(
            0,
            muxwing_core::protocol::videos::VideoReference {
                kind: ReferenceType::Image,
                url,
                role: ReferenceRole::FirstFrame,
            },
        );
    }
    if let Some(uploads) = request.uploads.images() {
        if uploads.images.len() != 1
            || uploads.mask.is_some()
            || request.fields.contains_key("input_reference")
        {
            return Err(AdapterError::InvalidRequest);
        }
        use base64::Engine;
        let mime = match image::guess_format(&uploads.images[0])
            .map_err(|_| AdapterError::InvalidRequest)?
        {
            image::ImageFormat::Png => "image/png",
            image::ImageFormat::Jpeg => "image/jpeg",
            image::ImageFormat::WebP => "image/webp",
            image::ImageFormat::Gif => "image/gif",
            image::ImageFormat::Bmp => "image/bmp",
            image::ImageFormat::Tiff => "image/tiff",
            _ => {
                return Err(AdapterError::UnsupportedParameter(
                    "Unsupported Seedance reference image format",
                ));
            }
        };
        let url = format!(
            "data:{mime};base64,{}",
            base64::engine::general_purpose::STANDARD.encode(&uploads.images[0])
        );
        references.insert(
            0,
            muxwing_core::protocol::videos::VideoReference {
                kind: ReferenceType::Image,
                url,
                role: ReferenceRole::FirstFrame,
            },
        );
    } else if !request.uploads.is_empty() {
        return Err(AdapterError::InvalidRequest);
    }
    let images = references
        .iter()
        .filter(|r| r.kind == ReferenceType::Image)
        .count();
    let videos = references.len() - images;
    let first = references
        .iter()
        .filter(|r| r.role == ReferenceRole::FirstFrame)
        .count();
    let last = references
        .iter()
        .filter(|r| r.role == ReferenceRole::LastFrame)
        .count();
    if images > 9 || videos > 3 || first > 1 || last > 1 || (last > 0 && first == 0) {
        return Err(AdapterError::InvalidRequest);
    }
    if first + last > 0 && first + last != references.len() {
        return Err(AdapterError::UnsupportedParameter(
            "First/last-frame inputs cannot be mixed with reference media; use muxwing.video.references for joint image/video reference",
        ));
    }
    let mut content = vec![json!({"type":"text","text":p.prompt})];
    for reference in references {
        let (kind, key, role) = match (reference.kind, reference.role) {
            (ReferenceType::Image, ReferenceRole::Reference) => {
                ("image_url", "image_url", "reference_image")
            }
            (ReferenceType::Image, ReferenceRole::FirstFrame) => {
                ("image_url", "image_url", "first_frame")
            }
            (ReferenceType::Image, ReferenceRole::LastFrame) => {
                ("image_url", "image_url", "last_frame")
            }
            (ReferenceType::Video, ReferenceRole::Reference) => {
                ("video_url", "video_url", "reference_video")
            }
            _ => return Err(AdapterError::InvalidRequest),
        };
        content.push(json!({"type":kind,(key):{"url":reference.url},"role":role}));
    }
    let mut body = json!({"model":model,"content":content,"duration":p.seconds,"resolution":resolution,"ratio":ratio,"watermark":p.options.watermark,"generate_audio":p.options.generate_audio});
    if let Some(seed) = p.options.seed {
        if !(-1..=u32::MAX as i64).contains(&seed) {
            return Err(AdapterError::InvalidRequest);
        }
        body["seed"] = seed.into();
    }
    Ok(body)
}

struct Decoder {
    operation: Operation,
    expected_id: Option<String>,
    model: String,
    seconds: String,
    size: String,
    created_at: u64,
    metadata: ResponseMetadata,
}
impl ResponseDecoder for Decoder {
    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        if self.operation != Operation::VideoDelete
            && !headers
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .is_some_and(|v| {
                    v.split(';')
                        .next()
                        .is_some_and(|v| v.trim() == "application/json")
                })
        {
            return Err(AdapterError::InvalidResponse);
        }
        Ok(ResponseMode::Buffered)
    }
    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        let raw: Value = if self.operation == Operation::VideoDelete {
            json!({"id":self.expected_id,"status":"cancelled"})
        } else {
            serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?
        };
        let id = raw["id"]
            .as_str()
            .filter(|v| valid_id(v))
            .ok_or(AdapterError::InvalidResponse)?;
        if self
            .expected_id
            .as_deref()
            .is_some_and(|expected| expected != id)
        {
            return Err(AdapterError::InvalidResponse);
        }
        let status = match raw["status"].as_str() {
            Some("queued") | None if self.operation == Operation::VideoGenerations => {
                VideoStatus::Queued
            }
            Some("queued") => VideoStatus::Queued,
            Some("running") => VideoStatus::InProgress,
            Some("succeeded") => VideoStatus::Completed,
            Some("failed" | "cancelled" | "expired") => VideoStatus::Failed,
            _ => return Err(AdapterError::InvalidResponse),
        };
        let download_url = raw
            .pointer("/content/video_url")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if status == VideoStatus::Completed && download_url.is_none() {
            return Err(AdapterError::InvalidResponse);
        }
        if let Some(url) = &download_url {
            let url = url::Url::parse(url).map_err(|_| AdapterError::InvalidResponse)?;
            if !matches!(url.scheme(), "http" | "https")
                || url.host_str().is_none()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.fragment().is_some()
            {
                return Err(AdapterError::InvalidResponse);
            }
        }
        let completed_at = (status == VideoStatus::Completed)
            .then(|| raw["updated_at"].as_u64().unwrap_or_else(now_seconds));
        let error = (status == VideoStatus::Failed).then(|| VideoError {
            code: raw
                .pointer("/error/code")
                .and_then(|v| match v {
                    Value::String(s) => Some(s.clone()),
                    Value::Number(n) => Some(n.to_string()),
                    _ => None,
                })
                .unwrap_or_else(|| raw["status"].as_str().unwrap_or("video_failed").into())
                .chars()
                .take(256)
                .collect(),
            message: raw
                .pointer("/error/message")
                .and_then(Value::as_str)
                .unwrap_or("Video generation did not complete")
                .chars()
                .take(2048)
                .collect(),
        });
        self.metadata.response_id = Some(id.into());
        // Querying task metadata is not another billable inference. Do not re-report
        // cumulative native usage on every client poll.
        Ok(DecodedResponse::Video(Box::new(VideoTaskResponse {
            native_failed: raw["status"].as_str() == Some("failed"),
            native_id: id.into(),
            download_url,
            download_path: None,
            video: Video {
                url: None,
                id: id.into(),
                object: "video".into(),
                created_at: raw["created_at"].as_u64().unwrap_or(self.created_at),
                status,
                muxwing: None,
                model: self.model.clone(),
                progress: if status == VideoStatus::Completed {
                    100
                } else {
                    0
                },
                seconds: raw["duration"]
                    .as_u64()
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| self.seconds.clone()),
                size: self.size.clone(),
                completed_at,
                expires_at: completed_at.map(|v| v.saturating_add(86400)),
                error,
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
fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 256
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
}
fn now_seconds() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
