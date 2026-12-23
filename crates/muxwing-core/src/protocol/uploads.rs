//! Binary attachments are separate from the JSON protocol envelope.
use super::images::ImageUploads;
use bytes::Bytes;

#[derive(Clone)]
pub struct UploadedFile {
    pub filename: String,
    pub content_type: String,
    pub bytes: Bytes,
}

impl std::fmt::Debug for UploadedFile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UploadedFile")
            .field("content_type", &self.content_type)
            .field("byte_length", &self.bytes.len())
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Debug, Default)]
pub enum RequestUploads {
    #[default]
    None,
    Images(ImageUploads),
    Audio(UploadedFile),
}

impl RequestUploads {
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::None)
    }
    pub fn images(&self) -> Option<&ImageUploads> {
        match self {
            Self::Images(images) => Some(images),
            _ => None,
        }
    }
    pub fn images_mut(&mut self) -> Option<&mut ImageUploads> {
        match self {
            Self::Images(images) => Some(images),
            _ => None,
        }
    }
    pub fn audio(&self) -> Option<&UploadedFile> {
        match self {
            Self::Audio(audio) => Some(audio),
            _ => None,
        }
    }
}
