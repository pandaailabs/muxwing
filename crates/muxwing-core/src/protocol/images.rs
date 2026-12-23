//! Shared OpenAI image vocabulary. Adapters retain unknown provider fields separately.
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::borrow::Cow;

pub const IMAGE: &str = "image";
pub const IMAGES: &str = "images";
pub const IMAGE_ARRAY: &str = "image[]";
pub const MASK: &str = "mask";
pub const COUNT: &str = "n";
pub const PARTIAL_IMAGES: &str = "partial_images";
/// Limits in the pinned OpenAI image request schemas.
pub const MAX_PARTIAL_IMAGES: u32 = 3;
pub const MAX_REFERENCE_IMAGES: usize = 16;
pub const MUXWING: &str = "muxwing";
pub const PROVIDER_USAGE: &str = "provider_usage";

/// Deployment-owned capabilities for endpoint IDs that do not identify a model family.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum ImageModelProfile {
    #[serde(rename = "seedream_5_5")]
    Seedream55,
}

/// Uploaded bytes are internal request state, never serialized into the public JSON body.
#[derive(Clone, Default)]
pub struct ImageUploads {
    pub images: Vec<bytes::Bytes>,
    pub mask: Option<bytes::Bytes>,
}

impl std::fmt::Debug for ImageUploads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ImageUploads")
            .field("image_count", &self.images.len())
            .field("has_mask", &self.mask.is_some())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ImageResponseFormat {
    Url,
    B64Json,
}

/// Required token breakdown in the pinned ImagesUsage / image completion schemas.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ImageUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    pub input_tokens_details: ImageInputTokens,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ImageInputTokens {
    pub text_tokens: u64,
    pub image_tokens: u64,
}

#[derive(Clone, Copy, Deserialize, Serialize)]
pub enum ImageEventKind {
    #[serde(rename = "image_generation.partial_image")]
    GenerationPartial,
    #[serde(rename = "image_generation.completed")]
    GenerationCompleted,
    #[serde(rename = "image_edit.partial_image")]
    EditPartial,
    #[serde(rename = "image_edit.completed")]
    EditCompleted,
}

impl ImageEventKind {
    pub fn name(self) -> &'static str {
        match self {
            Self::GenerationPartial => "image_generation.partial_image",
            Self::GenerationCompleted => "image_generation.completed",
            Self::EditPartial => "image_edit.partial_image",
            Self::EditCompleted => "image_edit.completed",
        }
    }

    pub fn operation(self) -> crate::providers::Operation {
        match self {
            Self::GenerationPartial | Self::GenerationCompleted => {
                crate::providers::Operation::ImageGenerations
            }
            Self::EditPartial | Self::EditCompleted => crate::providers::Operation::ImageEdits,
        }
    }

    pub fn completed(self) -> bool {
        matches!(self, Self::GenerationCompleted | Self::EditCompleted)
    }
}

/// Native bytes awaiting asynchronous delivery. Adapters never upload objects.
pub struct GeneratedImage {
    pub index: usize,
    pub object: crate::media::MediaObject,
    pub extra_content: Option<serde_json::Value>,
}

pub struct GeneratedImages {
    pub created: u64,
    pub images: Vec<GeneratedImage>,
    pub format: ImageResponseFormat,
    pub text: String,
    pub failures: Vec<ImageFailure>,
}

#[derive(Serialize)]
pub struct ImageFailure {
    pub image_index: usize,
    pub code: &'static str,
}

/// Borrow large media fields while validating the response; original bytes are forwarded.
#[derive(Deserialize)]
pub struct ImageOutput<'a> {
    #[serde(default, borrow)]
    pub url: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    pub b64_json: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    pub error: Option<&'a RawValue>,
}

impl ImageOutput<'_> {
    pub fn is_success(&self) -> bool {
        self.error.is_none()
            && [self.url.as_deref(), self.b64_json.as_deref()]
                .into_iter()
                .flatten()
                .any(|value| !value.is_empty())
    }
}
