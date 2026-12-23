//! Native adapters serialize these selected OpenAI transcription response shapes.
use serde::Serialize;

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TranscriptionUsage {
    Duration { seconds: f64 },
}

#[derive(Serialize)]
pub struct TextTranscription {
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<TranscriptionUsage>,
}

#[derive(Serialize)]
pub struct TranscriptionWord {
    pub word: String,
    pub start: f64,
    pub end: f64,
}

#[derive(Serialize)]
pub struct VerboseTranscription {
    pub text: String,
    pub language: String,
    pub duration: f64,
    pub words: Vec<TranscriptionWord>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<TranscriptionUsage>,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TranscriptionTask {
    Transcribe,
}

#[derive(Serialize)]
pub enum SegmentKind {
    #[serde(rename = "transcript.text.segment")]
    Text,
}

#[derive(Serialize)]
pub struct DiarizedSegment {
    #[serde(rename = "type")]
    pub kind: SegmentKind,
    pub id: String,
    pub start: f64,
    pub end: f64,
    pub text: String,
    pub speaker: String,
}

#[derive(Serialize)]
pub struct DiarizedTranscription {
    pub task: TranscriptionTask,
    pub text: String,
    pub duration: f64,
    pub segments: Vec<DiarizedSegment>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<TranscriptionUsage>,
}
