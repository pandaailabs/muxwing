//! Media delivery is independent of inference: retrying an upload never calls a model.
use crate::{
    credentials::{CredentialResolver, SecretRef},
    domain::CallerId,
    protocol::speech::AudioFormat,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc, time::Instant};
use thiserror::Error;
use url::Url;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StorageKind {
    Oss,
    R2,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum MediaDelivery {
    /// Sign the actual storage endpoint; do not replace its host after signing.
    Presigned { expires_seconds: u32 },
    /// Use only for a bucket already readable through this CDN origin.
    Public { base_url: Url },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct StorageTarget {
    pub kind: StorageKind,
    pub endpoint: Url,
    pub region: String,
    pub bucket: String,
    pub access_key_id: SecretRef,
    pub secret_access_key: SecretRef,
    pub delivery: MediaDelivery,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MediaConfig {
    pub targets: BTreeMap<String, StorageTarget>,
    /// First target is primary, remaining targets receive the same bytes after failure.
    pub upload_order: Vec<String>,
    /// Environment-specific prefix, for example muxwing/test.
    pub prefix: String,
    #[serde(default)]
    pub limits: MediaLimits,
}

/// Request overrides select configured storage; credentials and delivery stay server-side.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct MediaUploadOptions {
    pub upload_to_storage: bool,
    /// An explicit target disables fallback to another target.
    pub storage_target: Option<String>,
    /// Relative business directory beneath the configured environment prefix.
    pub directory_prefix: Option<String>,
}

impl MediaUploadOptions {
    /// Validate before inference so invalid requests never generate a billable asset.
    pub fn validate(&self, config: &MediaConfig) -> Result<(), MediaError> {
        if self
            .storage_target
            .as_ref()
            .is_some_and(|name| !config.targets.contains_key(name))
        {
            return Err(MediaError::InvalidOptions(
                "storage_target is not configured",
            ));
        }
        if self.directory_prefix.as_ref().is_some_and(|prefix| {
            prefix.len() > 256
                || !prefix.split('/').all(|segment| {
                    !segment.is_empty()
                        && segment.len() <= 128
                        && segment != "."
                        && segment != ".."
                        && segment
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
                })
        }) {
            return Err(MediaError::InvalidOptions(
                "directory_prefix must be a safe relative directory",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct MediaLimits {
    pub max_object_bytes: usize,
    pub max_concurrency: usize,
    pub total_timeout_ms: u64,
    pub target_timeout_ms: u64,
    pub upload_retries: usize,
}

impl Default for MediaLimits {
    fn default() -> Self {
        Self {
            max_object_bytes: 20 * 1024 * 1024,
            max_concurrency: 16,
            total_timeout_ms: 30_000,
            target_timeout_ms: 15_000,
            upload_retries: 2,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub enum MediaType {
    #[serde(rename = "video/mp4")]
    Mp4,
    #[serde(rename = "image/gif")]
    Gif,
    #[serde(rename = "image/png")]
    Png,
    #[serde(rename = "image/jpeg")]
    Jpeg,
    #[serde(rename = "image/webp")]
    Webp,
    #[serde(rename = "audio/mpeg")]
    Mp3,
    #[serde(rename = "audio/ogg", alias = "audio/opus")]
    Opus,
    #[serde(rename = "audio/aac")]
    Aac,
    #[serde(rename = "audio/flac")]
    Flac,
    #[serde(rename = "audio/wav", alias = "audio/x-wav")]
    Wav,
    #[serde(rename = "application/octet-stream", alias = "audio/pcm")]
    Pcm,
}

impl MediaType {
    pub fn from_mime(mime: &str) -> Result<Self, MediaError> {
        match mime {
            "video/mp4" => Ok(Self::Mp4),
            "image/gif" => Ok(Self::Gif),
            "image/png" => Ok(Self::Png),
            "image/jpeg" => Ok(Self::Jpeg),
            "image/webp" => Ok(Self::Webp),
            "audio/mpeg" => Ok(Self::Mp3),
            "audio/ogg" | "audio/opus" => Ok(Self::Opus),
            "audio/aac" => Ok(Self::Aac),
            "audio/flac" => Ok(Self::Flac),
            "audio/wav" | "audio/x-wav" => Ok(Self::Wav),
            "application/octet-stream" | "audio/pcm" => Ok(Self::Pcm),
            _ => Err(MediaError::InvalidObject),
        }
    }
    pub fn mime(self) -> &'static str {
        match self {
            Self::Mp4 => "video/mp4",
            Self::Gif => "image/gif",
            Self::Png => "image/png",
            Self::Jpeg => "image/jpeg",
            Self::Webp => "image/webp",
            Self::Mp3 => "audio/mpeg",
            Self::Opus => "audio/ogg",
            Self::Aac => "audio/aac",
            Self::Flac => "audio/flac",
            Self::Wav => "audio/wav",
            Self::Pcm => "application/octet-stream",
        }
    }

    pub fn extension(self) -> &'static str {
        match self {
            Self::Mp4 => "mp4",
            Self::Gif => "gif",
            Self::Png => "png",
            Self::Jpeg => "jpg",
            Self::Webp => "webp",
            Self::Mp3 => "mp3",
            Self::Opus => "opus",
            Self::Aac => "aac",
            Self::Flac => "flac",
            Self::Wav => "wav",
            Self::Pcm => "pcm",
        }
    }
}

impl From<AudioFormat> for MediaType {
    fn from(format: AudioFormat) -> Self {
        match format {
            AudioFormat::Mp3 => Self::Mp3,
            AudioFormat::Opus => Self::Opus,
            AudioFormat::Aac => Self::Aac,
            AudioFormat::Flac => Self::Flac,
            AudioFormat::Wav => Self::Wav,
            AudioFormat::Pcm => Self::Pcm,
        }
    }
}

pub struct MediaObject {
    pub bytes: Bytes,
    pub content_type: MediaType,
}

pub struct UploadContext<'a> {
    pub caller: &'a CallerId,
    pub request_id: &'a str,
    pub attempt_id: &'a str,
    pub asset_index: usize,
    pub options: &'a MediaUploadOptions,
}

/// Stable identity survives changes to the default target. URL lifetime is not object lifetime.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoredMedia {
    pub target: String,
    pub backend: StorageKind,
    pub bucket: String,
    pub key: String,
    pub content_type: MediaType,
    pub size_bytes: u64,
    pub sha256: String,
    pub url: Url,
    pub expires_at: Option<u64>,
}

#[derive(Debug, Error)]
pub enum MediaError {
    #[error("invalid media configuration: {0}")]
    InvalidConfig(&'static str),
    #[error("invalid media upload options: {0}")]
    InvalidOptions(&'static str),
    #[error("media object exceeds the configured size limit")]
    TooLarge,
    #[error("invalid media object or upload identity")]
    InvalidObject,
    #[error("media upload concurrency limit reached")]
    Busy,
    #[error("media delivery deadline exceeded")]
    Timeout,
    #[error("media storage is unavailable")]
    Unavailable,
}

#[async_trait::async_trait]
pub trait MediaStore: Send + Sync {
    /// The deadline includes hashing, upload, retries, and preparing the delivery URL.
    async fn upload(
        &self,
        context: UploadContext<'_>,
        object: MediaObject,
        deadline: Instant,
    ) -> Result<StoredMedia, MediaError>;
}

pub trait MediaStoreFactory: Send + Sync {
    /// Prepare a complete immutable storage policy before publishing its configuration.
    fn prepare(
        &self,
        config: &MediaConfig,
        credentials: &dyn CredentialResolver,
    ) -> Result<Arc<dyn MediaStore>, MediaError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_options_default_to_no_request_overrides_and_reject_unknown_fields() {
        let options: MediaUploadOptions = serde_json::from_str("{}").unwrap();
        assert!(!options.upload_to_storage);
        assert!(options.storage_target.is_none());
        assert!(options.directory_prefix.is_none());
        assert!(serde_json::from_str::<MediaUploadOptions>(r#"{"use_public_url":true}"#).is_err());
    }

    #[test]
    fn speech_formats_keep_their_mime_and_file_extension() {
        for (format, extension) in [
            (AudioFormat::Mp3, "mp3"),
            (AudioFormat::Opus, "opus"),
            (AudioFormat::Aac, "aac"),
            (AudioFormat::Flac, "flac"),
            (AudioFormat::Wav, "wav"),
            (AudioFormat::Pcm, "pcm"),
        ] {
            let media_type = MediaType::from(format);
            assert_eq!(media_type.mime(), format.content_type());
            assert_eq!(media_type.extension(), extension);
            assert_eq!(MediaType::from_mime(media_type.mime()).unwrap(), media_type);
            assert_eq!(
                serde_json::to_value(media_type).unwrap(),
                serde_json::json!(format.content_type())
            );
        }
    }
}
