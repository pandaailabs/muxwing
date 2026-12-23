//! OpenAI-compatible asynchronous video jobs. Vendor reference inputs stay namespaced.
use crate::{
    domain::{DeploymentId, ProviderKind},
    providers::{AdapterError, OpenAiRequest},
};
use serde::{Deserialize, Serialize};

pub const DEFAULT_MODEL: &str = "video-model";

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum VideoStatus {
    Queued,
    InProgress,
    Completed,
    Failed,
}

impl VideoStatus {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VideoError {
    pub code: String,
    pub message: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct Video {
    /// Native, ready-to-use result URL for URL-delivery providers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub id: String,
    pub object: String,
    pub created_at: u64,
    pub status: VideoStatus,
    pub model: String,
    pub progress: u8,
    pub seconds: String,
    pub size: String,
    pub completed_at: Option<u64>,
    pub expires_at: Option<u64>,
    pub error: Option<VideoError>,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub muxwing: Option<VideoMedia>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VideoMedia {
    pub media: crate::media::StoredMedia,
}

/// Metadata of an accepted task. It contains neither the prompt nor input media.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct VideoTaskResponse {
    /// Only an explicit native failed state can start another generation.
    #[serde(default)]
    pub native_failed: bool,
    pub video: Video,
    pub native_id: String,
    pub download_url: Option<String>,
    /// Relative resource on the bound provider origin; credentials are resolved at read time.
    #[serde(default)]
    pub download_path: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum VideoDeletionPolicy {
    #[default]
    Native,
    LocalAfterCompletion,
}

#[derive(Clone, Debug)]
pub struct VideoTaskBinding {
    pub native_id: String,
    pub deployment: DeploymentId,
    pub provider: ProviderKind,
    pub target_binding: String,
    pub seconds: String,
    pub size: String,
    pub created_at: u64,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceType {
    Image,
    Video,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ReferenceRole {
    #[default]
    Reference,
    FirstFrame,
    LastFrame,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct VideoReference {
    #[serde(rename = "type")]
    pub kind: ReferenceType,
    pub url: String,
    #[serde(default)]
    pub role: ReferenceRole,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct VideoOptions {
    pub num_frames: Option<u32>,
    pub motion_control: Option<MotionControl>,
    pub references: Vec<VideoReference>,
    pub watermark: bool,
    pub generate_audio: bool,
    pub seed: Option<i64>,
}

impl Default for VideoOptions {
    fn default() -> Self {
        Self {
            num_frames: None,
            motion_control: None,
            references: vec![],
            watermark: false,
            generate_audio: true,
            seed: None,
        }
    }
}

pub struct VideoParameters {
    pub prompt: String,
    pub seconds: u32,
    pub size: String,
    pub input_reference: Option<String>,
    pub options: VideoOptions,
}

impl VideoParameters {
    pub fn parse(request: &OpenAiRequest) -> Result<Self, AdapterError> {
        if request.stream == Some(true)
            || request.muxwing.prefix_cache
            || request.muxwing.media.is_some()
        {
            return Err(AdapterError::UnsupportedParameter(
                "Videos use asynchronous jobs; streaming, prefix cache and image media options are not supported",
            ));
        }
        if request.fields.keys().any(|key| {
            !matches!(
                key.as_str(),
                "prompt" | "seconds" | "size" | "input_reference"
            )
        }) {
            return Err(AdapterError::UnsupportedParameter(
                "Unsupported video parameter; extra reference media belongs in muxwing.video.references",
            ));
        }
        let prompt: String = field(request, "prompt")?.ok_or(AdapterError::InvalidRequest)?;
        if prompt.trim().is_empty() || prompt.chars().count() > 32000 {
            return Err(AdapterError::InvalidRequest);
        }
        let seconds = match field::<serde_json::Value>(request, "seconds")? {
            None => 4,
            Some(serde_json::Value::String(value)) => {
                value.parse().map_err(|_| AdapterError::InvalidRequest)?
            }
            Some(value) => value
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .ok_or(AdapterError::InvalidRequest)?,
        };
        if seconds == 0 || seconds > 60 {
            return Err(AdapterError::InvalidRequest);
        }
        let size = field::<String>(request, "size")?.unwrap_or_else(|| "720x1280".into());
        dimensions(&size)?;
        let input_reference = if let Some(value) =
            field::<serde_json::Value>(request, "input_reference")?
        {
            let object = value.as_object().ok_or(AdapterError::InvalidRequest)?;
            if object.contains_key("file_id") {
                return Err(AdapterError::UnsupportedParameter(
                    "Video file_id references require a Files API; use image_url or a multipart image upload",
                ));
            }
            if object.len() != 1 {
                return Err(AdapterError::InvalidRequest);
            }
            let url = object
                .get("image_url")
                .and_then(|v| v.as_str())
                .ok_or(AdapterError::InvalidRequest)?;
            validate_reference(url, ReferenceType::Image)?;
            Some(url.to_owned())
        } else {
            None
        };
        let options: VideoOptions = request
            .muxwing
            .video
            .as_ref()
            .map(|value| {
                serde_json::from_str(value.get()).map_err(|_| AdapterError::InvalidRequest)
            })
            .transpose()?
            .unwrap_or_default();
        if let Some(control) = &options.motion_control {
            control.validate()?;
        }
        if options
            .num_frames
            .is_some_and(|n| n <= 1 || (n - 1) % 4 != 0)
        {
            return Err(AdapterError::InvalidRequest);
        }
        if options.references.len() > 12 {
            return Err(AdapterError::InvalidRequest);
        }
        for reference in &options.references {
            validate_reference(&reference.url, reference.kind)?;
            if reference.kind == ReferenceType::Video && reference.role != ReferenceRole::Reference
            {
                return Err(AdapterError::InvalidRequest);
            }
        }
        Ok(Self {
            prompt,
            seconds,
            size,
            input_reference,
            options,
        })
    }
}

pub fn dimensions(value: &str) -> Result<(u32, u32), AdapterError> {
    let (w, h) = value.split_once('x').ok_or(AdapterError::InvalidRequest)?;
    let w: u32 = w.parse().map_err(|_| AdapterError::InvalidRequest)?;
    let h: u32 = h.parse().map_err(|_| AdapterError::InvalidRequest)?;
    if !(256..=4096).contains(&w) || !(256..=4096).contains(&h) {
        return Err(AdapterError::InvalidRequest);
    }
    Ok((w, h))
}

fn field<T: serde::de::DeserializeOwned>(
    r: &OpenAiRequest,
    key: &str,
) -> Result<Option<T>, AdapterError> {
    r.fields
        .get(key)
        .map(|v| serde_json::from_str(v.get()).map_err(|_| AdapterError::InvalidRequest))
        .transpose()
}

fn validate_reference(value: &str, kind: ReferenceType) -> Result<(), AdapterError> {
    if value.len() > 20 * 1024 * 1024 {
        return Err(AdapterError::InvalidRequest);
    }
    let url = url::Url::parse(value).map_err(|_| AdapterError::InvalidRequest)?;
    match url.scheme() {
        "https" | "http"
            if url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none() =>
        {
            Ok(())
        }
        "data"
            if kind == ReferenceType::Image
                && value.starts_with("data:image/")
                && value.contains(";base64,") =>
        {
            Ok(())
        }
        _ => Err(AdapterError::InvalidRequest),
    }
}

/// Optional Wan motion guidance. Unspecified values are left to Ferrum.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct MotionControl {
    pub pose_prompt: Option<String>,
    pub pose_strength: Option<f64>,
    pub reference_image_strength: Option<f64>,
    pub pose_start_percent: Option<f64>,
    pub pose_end_percent: Option<f64>,
    pub video_frame_offset: Option<u64>,
    pub continue_motion: Option<String>,
    pub audio_policy: Option<AudioPolicy>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AudioPolicy {
    PassthroughDriving,
    None,
}

impl MotionControl {
    fn validate(&self) -> Result<(), AdapterError> {
        let start = self.pose_start_percent.unwrap_or(0.0);
        if !(0.0..=1.0).contains(&start)
            || !(start..=1.0).contains(&self.pose_end_percent.unwrap_or(1.0))
            || [self.pose_strength, self.reference_image_strength]
                .into_iter()
                .flatten()
                .any(|v| !(0.0..=10.0).contains(&v))
            || self
                .pose_prompt
                .as_ref()
                .is_some_and(|s| s.is_empty() || s.len() > 32000)
        {
            return Err(AdapterError::InvalidRequest);
        }
        if let Some(anchor) = &self.continue_motion {
            validate_reference(anchor, ReferenceType::Image)?;
            if anchor.starts_with("data:") && !anchor.starts_with("data:image/png;base64,") {
                return Err(AdapterError::InvalidRequest);
            }
        }
        Ok(())
    }
}
