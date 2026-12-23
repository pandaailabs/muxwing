#[cfg(feature = "google")]
mod audio;
mod auxiliary;
pub mod compatible;
pub mod dashscope_application;
pub mod dashscope_embeddings;
pub mod dashscope_images;
mod errors;
#[cfg(feature = "google")]
pub mod google;
pub mod images;
mod media_http;
mod multipart;
pub mod openrouter;
#[cfg(feature = "google")]
mod parameters;
pub mod realtime;
pub mod registry;
mod replay;
pub mod seedance;
pub mod seedream;
pub mod speech;
pub mod sse;
pub mod transcription;

mod openai_video;
