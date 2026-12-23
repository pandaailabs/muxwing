use crate::sse::SseDecoder;
use bytes::Bytes;
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::{
    protocol::{
        sse::StreamDecoder,
        transcription::{TranscriptionFormat, TranscriptionParameters},
    },
    providers::{
        AdapterError, AudioUsage, DecodedResponse, OpenAiRequest, ResponseDecoder,
        ResponseMetadata, ResponseMode, StreamChunk,
    },
};
use serde::Deserialize;
use serde_json::Value;

pub(super) struct CompatibleTranscriptionResponse {
    format: Option<TranscriptionFormat>,
    requested_stream: bool,
    decoder: SseDecoder,
    terminal: bool,
    metadata: ResponseMetadata,
}

impl CompatibleTranscriptionResponse {
    pub fn new(request: &OpenAiRequest, limit: usize) -> Self {
        Self {
            format: TranscriptionParameters::parse(request)
                .ok()
                .map(|value| value.response_format),
            requested_stream: request.stream == Some(true),
            decoder: SseDecoder::new(limit),
            terminal: false,
            metadata: ResponseMetadata {
                audio: request.uploads.audio().map(|file| AudioUsage {
                    input_bytes: Some(file.bytes.len() as u64),
                    ..Default::default()
                }),
                ..Default::default()
            },
        }
    }

    fn observe(&mut self, usage: Option<&Value>) -> Result<(), AdapterError> {
        if let Some(usage) = usage {
            let parsed: Usage =
                serde_json::from_value(usage.clone()).map_err(|_| AdapterError::InvalidResponse)?;
            if let Usage::Duration { seconds } = parsed {
                duration(seconds)?;
                if let Some(audio) = &mut self.metadata.audio {
                    audio.input_duration_seconds = Some(seconds);
                }
            }
            self.metadata.usage.observe_usage(usage);
        }
        Ok(())
    }
}

impl ResponseDecoder for CompatibleTranscriptionResponse {
    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        let format = self.format.ok_or(AdapterError::InvalidRequest)?;
        let mime = headers
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split(';').next())
            .unwrap_or_default()
            .trim();
        if mime.eq_ignore_ascii_case("text/event-stream") && self.requested_stream {
            return Ok(ResponseMode::Sse);
        }
        let expected = format.content_type().split(';').next().unwrap_or_default();
        // Whisper's stream parameter is explicitly ignored by the official API.
        if mime.eq_ignore_ascii_case(expected)
            || (!format.is_json() && mime.eq_ignore_ascii_case("text/plain"))
        {
            Ok(ResponseMode::Buffered)
        } else {
            Err(AdapterError::InvalidResponse)
        }
    }

    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        let format = self.format.ok_or(AdapterError::InvalidRequest)?;
        if !format.is_json() {
            std::str::from_utf8(&body).map_err(|_| AdapterError::InvalidResponse)?;
            return Ok(DecodedResponse::Content {
                bytes: body,
                content_type: format.content_type(),
            });
        }
        let value: Transcript =
            serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        self.observe(value.usage.as_ref())?;
        if value.error.as_ref().is_some_and(|error| !error.is_null()) {
            self.metadata.failed = true;
            return Err(AdapterError::InvalidResponse);
        }
        if let Some(seconds) = value.duration {
            duration(seconds)?;
            if let Some(audio) = &mut self.metadata.audio {
                audio.input_duration_seconds = Some(seconds);
            }
        }
        match format {
            TranscriptionFormat::VerboseJson => {
                if value.usage.as_ref().is_some_and(|usage| {
                    usage.get("type").and_then(Value::as_str) != Some("duration")
                }) {
                    return Err(AdapterError::InvalidResponse);
                }
                if value.language.is_none() || value.duration.is_none() {
                    return Err(AdapterError::InvalidResponse);
                }
                if let Some(segments) = value.segments {
                    for segment in segments {
                        let segment: VerboseSegment = serde_json::from_value(segment)
                            .map_err(|_| AdapterError::InvalidResponse)?;
                        timestamps(segment.start, segment.end)?;
                    }
                }
            }
            TranscriptionFormat::DiarizedJson => {
                if value.task.as_deref() != Some("transcribe") || value.duration.is_none() {
                    return Err(AdapterError::InvalidResponse);
                }
                for segment in value.segments.ok_or(AdapterError::InvalidResponse)? {
                    let segment: DiarizedSegment = serde_json::from_value(segment)
                        .map_err(|_| AdapterError::InvalidResponse)?;
                    segment.validate()?;
                }
            }
            _ => {}
        }
        if let Some(words) = value.words {
            for word in words {
                timestamps(word.start, word.end)?;
            }
        }
        Ok(DecodedResponse::Json(body))
    }

    fn stream(&mut self, chunk: Bytes) -> Result<StreamChunk, AdapterError> {
        let events = self.decoder.feed(&chunk)?;
        for event in &events {
            if self.terminal {
                return Err(AdapterError::AfterTerminal);
            }
            let value: TranscriptEvent =
                serde_json::from_str(&event.data).map_err(|_| AdapterError::InvalidEvent)?;
            if event
                .event
                .as_deref()
                .is_some_and(|name| name != value.kind())
            {
                return Err(AdapterError::InvalidEvent);
            }
            match value {
                TranscriptEvent::Delta { .. } => {}
                TranscriptEvent::Done { usage, .. } => {
                    if let Some(usage) = &usage
                        && usage.get("type").and_then(Value::as_str) != Some("tokens")
                    {
                        return Err(AdapterError::InvalidEvent);
                    }
                    self.observe(usage.as_ref())?;
                    self.terminal = true;
                }
                TranscriptEvent::Segment(segment) => {
                    if self.format != Some(TranscriptionFormat::DiarizedJson) {
                        return Err(AdapterError::InvalidEvent);
                    }
                    timestamps(segment.start, segment.end)?;
                }
            }
        }
        Ok(StreamChunk {
            bytes: chunk,
            has_output: !events.is_empty(),
            terminal: self.terminal,
        })
    }

    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        self.decoder.finish()?;
        if !self.terminal {
            return Err(AdapterError::MissingTerminal);
        }
        Ok(Bytes::new())
    }

    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}

fn duration(value: f64) -> Result<(), AdapterError> {
    if !value.is_finite() || value < 0.0 {
        Err(AdapterError::InvalidResponse)
    } else {
        Ok(())
    }
}
fn timestamps(start: f64, end: f64) -> Result<(), AdapterError> {
    duration(start)?;
    duration(end)?;
    if end < start {
        Err(AdapterError::InvalidResponse)
    } else {
        Ok(())
    }
}

// These DTOs validate required wire fields even when accounting only reads a subset.
#[derive(Deserialize)]
#[allow(dead_code)]
struct Transcript {
    text: String,
    error: Option<Value>,
    task: Option<String>,
    language: Option<String>,
    duration: Option<f64>,
    segments: Option<Vec<Value>>,
    words: Option<Vec<Word>>,
    usage: Option<Value>,
}
#[derive(Deserialize)]
#[allow(dead_code)]
struct Word {
    word: String,
    start: f64,
    end: f64,
}
#[derive(Deserialize)]
#[allow(dead_code)]
struct VerboseSegment {
    id: i64,
    seek: i64,
    start: f64,
    end: f64,
    text: String,
    tokens: Vec<i64>,
    temperature: f64,
    avg_logprob: f64,
    compression_ratio: f64,
    no_speech_prob: f64,
}
#[derive(Deserialize)]
#[allow(dead_code)]
struct DiarizedSegment {
    #[serde(rename = "type")]
    kind: Option<String>,
    id: String,
    start: f64,
    end: f64,
    text: String,
    speaker: String,
}
impl DiarizedSegment {
    fn validate(&self) -> Result<(), AdapterError> {
        if self.kind.as_deref() != Some("transcript.text.segment") {
            return Err(AdapterError::InvalidResponse);
        }
        timestamps(self.start, self.end)
    }
}
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(dead_code)]
enum Usage {
    Duration {
        seconds: f64,
    },
    Tokens {
        input_tokens: u64,
        output_tokens: u64,
        total_tokens: u64,
    },
}
#[derive(Deserialize)]
#[serde(tag = "type")]
#[allow(dead_code)]
enum TranscriptEvent {
    #[serde(rename = "transcript.text.delta")]
    Delta { delta: String },
    #[serde(rename = "transcript.text.done")]
    Done { text: String, usage: Option<Value> },
    #[serde(rename = "transcript.text.segment")]
    Segment(DiarizedSegment),
}
impl TranscriptEvent {
    fn kind(&self) -> &'static str {
        match self {
            Self::Delta { .. } => "transcript.text.delta",
            Self::Done { .. } => "transcript.text.done",
            Self::Segment(_) => "transcript.text.segment",
        }
    }
}
