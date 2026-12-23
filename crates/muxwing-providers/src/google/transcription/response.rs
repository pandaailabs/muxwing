use super::{
    cleanup::Lease,
    http::{json, path},
    options::segment,
    request::Plan,
};
use bytes::Bytes;
use google_cloud_longrunning::model::{Operation, operation};
use google_cloud_speech_v2::model::{
    BatchRecognizeResponse, InlineResult, WordInfo, batch_recognize_file_result,
};
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::{
    protocol::transcription::{
        TranscriptionFormat,
        output::{
            DiarizedSegment, DiarizedTranscription, SegmentKind, TextTranscription,
            TranscriptionTask, TranscriptionUsage, TranscriptionWord, VerboseTranscription,
        },
    },
    providers::{
        AdapterError, AudioUsage, DecodedResponse, ResponseBuffer, ResponseDecoder,
        ResponseMetadata, ResponseMode, StreamChunk,
    },
};
use serde::Serialize;
use url::Url;

#[cfg(test)]
#[path = "response_tests.rs"]
mod tests;

pub(super) struct PreparedResponse {
    pub lease: Lease,
    pub plan: Plan,
    pub base_url: Url,
    pub project: String,
    pub location: String,
}

#[derive(Default)]
pub(super) struct TranscriptionResponse {
    pub prepared: Option<PreparedResponse>,
    pub metadata: ResponseMetadata,
}

impl TranscriptionResponse {
    fn accept(&mut self, operation: Operation) -> Result<DecodedResponse, AdapterError> {
        let prepared = self.prepared.as_mut().ok_or(AdapterError::InvalidRequest)?;
        let pieces: Vec<_> = operation.name.split('/').collect();
        if pieces.len() != 6
            || pieces[0] != "projects"
            || pieces[2] != "locations"
            || pieces[4] != "operations"
            || pieces[3] != prepared.location
            || !segment(pieces[5])
            || (pieces[1] != prepared.project
                && (pieces[1].is_empty() || !pieces[1].bytes().all(|v| v.is_ascii_digit())))
            || self
                .metadata
                .response_id
                .as_ref()
                .is_some_and(|id| id != &operation.name)
        {
            return Err(AdapterError::InvalidResponse);
        }
        let operation_url = path(&prepared.base_url, &pieces)?;
        prepared.lease.operation = Some(super::cleanup::OperationRef {
            name: operation.name.clone(),
            url: operation_url,
        });
        self.metadata.response_id = Some(operation.name);
        if !operation.done {
            if operation.result.is_some() {
                return Err(AdapterError::InvalidResponse);
            }
            return Ok(DecodedResponse::Pending);
        }
        prepared.lease.terminal = true;
        let Some(operation::Result::Response(response)) = operation.result else {
            return Err(AdapterError::UpstreamUnavailable);
        };
        let batch: BatchRecognizeResponse = response
            .to_msg()
            .map_err(|_| AdapterError::InvalidResponse)?;
        if let Some(duration) = &batch.total_billed_duration {
            seconds(duration)?;
            self.metadata.usage.raw = Some(serde_json::json!({"totalBilledDuration":duration}));
        }
        if batch.results.len() != 1 {
            return Err(AdapterError::InvalidResponse);
        }
        let result = batch
            .results
            .get(&prepared.lease.object.uri)
            .ok_or(AdapterError::InvalidResponse)?;
        if result.error.as_ref().is_some_and(|error| error.code != 0) {
            return Err(AdapterError::UpstreamUnavailable);
        }
        let Some(batch_recognize_file_result::Result::InlineResult(result)) = &result.result else {
            return Err(AdapterError::InvalidResponse);
        };
        normalize(result, &prepared.plan)
    }
}

#[async_trait::async_trait]
impl ResponseDecoder for TranscriptionResponse {
    fn error_decoder(
        &self,
        status: u16,
        headers: &HeaderMap,
    ) -> Option<&dyn muxwing_core::providers::ErrorDecoder> {
        crate::errors::google_error_decoder(status, headers)
    }

    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        if headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|v| v.trim().eq_ignore_ascii_case(super::super::JSON_MIME))
        {
            Ok(ResponseMode::Buffered)
        } else {
            Err(AdapterError::InvalidResponse)
        }
    }
    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        self.accept(json(&body)?)
    }
    async fn resolve_pending(
        &mut self,
        buffer: &dyn ResponseBuffer,
    ) -> Result<DecodedResponse, AdapterError> {
        loop {
            let lease = &self
                .prepared
                .as_ref()
                .ok_or(AdapterError::InvalidRequest)?
                .lease;
            tokio::time::sleep(lease.poll_interval).await;
            let url = lease
                .operation
                .as_ref()
                .ok_or(AdapterError::InvalidResponse)?
                .url
                .clone();
            let operation = lease
                .http
                .get_json(url, lease.poll_interval, Some(buffer))
                .await?;
            let response = self.accept(operation)?;
            if !matches!(response, DecodedResponse::Pending) {
                return Ok(response);
            }
        }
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

pub(super) fn metadata(bytes: usize, duration: Option<f64>) -> ResponseMetadata {
    ResponseMetadata {
        audio: Some(AudioUsage {
            input_bytes: Some(bytes as u64),
            input_duration_seconds: duration,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn normalize(value: &InlineResult, plan: &Plan) -> Result<DecodedResponse, AdapterError> {
    let transcript = value
        .transcript
        .as_ref()
        .ok_or(AdapterError::InvalidResponse)?;
    let mut text = Vec::new();
    let mut words = Vec::new();
    let mut languages = std::collections::BTreeSet::new();
    for result in &transcript.results {
        let alternative = result
            .alternatives
            .first()
            .ok_or(AdapterError::InvalidResponse)?;
        text.push(alternative.transcript.as_str());
        if !result.language_code.is_empty() {
            languages.insert(result.language_code.as_str());
        }
        // Google diarization returns a cumulative word list; later speaker
        // assignments replace earlier hypotheses instead of duplicating words.
        if plan.diarize {
            words.clear();
        }
        words.extend(alternative.words.iter());
    }
    let text = text.join("\n");
    let usage = plan
        .input_duration
        .map(|seconds| TranscriptionUsage::Duration { seconds });
    match plan.format {
        TranscriptionFormat::Json => encode(TextTranscription { text, usage }),
        TranscriptionFormat::Text => Ok(content(text, plan.format)),
        TranscriptionFormat::Srt | TranscriptionFormat::Vtt => {
            let captions = if plan.format == TranscriptionFormat::Srt {
                &value.srt_captions
            } else {
                &value.vtt_captions
            };
            if captions.is_empty() && !text.is_empty() {
                return Err(AdapterError::InvalidResponse);
            }
            Ok(content(captions.clone(), plan.format))
        }
        TranscriptionFormat::VerboseJson => {
            if !text.is_empty() && (words.is_empty() || languages.is_empty()) {
                return Err(AdapterError::InvalidResponse);
            }
            let words = words
                .into_iter()
                .map(|word| {
                    let (start, end) = timing(word)?;
                    Ok(TranscriptionWord {
                        word: word.word.clone(),
                        start,
                        end,
                    })
                })
                .collect::<Result<Vec<_>, AdapterError>>()?;
            encode(VerboseTranscription {
                text,
                language: if languages.is_empty() {
                    "unknown".into()
                } else {
                    languages.into_iter().collect::<Vec<_>>().join(",")
                },
                duration: plan.input_duration.ok_or(AdapterError::InvalidRequest)?,
                words,
                usage,
            })
        }
        TranscriptionFormat::DiarizedJson => {
            let segments = segments(&text, &words)?;
            encode(DiarizedTranscription {
                task: TranscriptionTask::Transcribe,
                text,
                duration: plan.input_duration.ok_or(AdapterError::InvalidRequest)?,
                segments,
                usage,
            })
        }
    }
}

fn seconds(value: &google_cloud_wkt::Duration) -> Result<f64, AdapterError> {
    std::time::Duration::try_from(*value)
        .map(|v| v.as_secs_f64())
        .map_err(|_| AdapterError::InvalidResponse)
}
fn timing(word: &WordInfo) -> Result<(f64, f64), AdapterError> {
    // Speech v2 omits startOffset for a word starting at zero, matching the
    // protobuf getter's default Duration. endOffset is still required.
    let start = word
        .start_offset
        .as_ref()
        .map(seconds)
        .transpose()?
        .unwrap_or(0.0);
    let end = seconds(
        word.end_offset
            .as_ref()
            .ok_or(AdapterError::InvalidResponse)?,
    )?;
    if end < start || word.word.is_empty() {
        return Err(AdapterError::InvalidResponse);
    }
    Ok((start, end))
}
fn segments(text: &str, words: &[&WordInfo]) -> Result<Vec<DiarizedSegment>, AdapterError> {
    let mut segments: Vec<DiarizedSegment> = Vec::new();
    let mut cursor = 0;
    for word in words {
        let (start, end) = timing(word)?;
        let position = text[cursor..]
            .find(&word.word)
            .ok_or(AdapterError::InvalidResponse)?
            + cursor;
        let prefix = &text[cursor..position];
        let speaker = if word.speaker_label.is_empty() {
            "unknown"
        } else {
            &word.speaker_label
        };
        if let Some(last) = segments.last_mut() {
            if start < last.start {
                return Err(AdapterError::InvalidResponse);
            }
            last.text.push_str(prefix);
            if last.speaker == speaker {
                last.text.push_str(&word.word);
                last.end = last.end.max(end);
            } else {
                segments.push(DiarizedSegment {
                    kind: SegmentKind::Text,
                    id: format!("seg_{}", segments.len()),
                    start,
                    end,
                    text: word.word.clone(),
                    speaker: speaker.into(),
                });
            }
        } else {
            segments.push(DiarizedSegment {
                kind: SegmentKind::Text,
                id: "seg_0".into(),
                start,
                end,
                text: format!("{prefix}{}", word.word),
                speaker: speaker.into(),
            });
        }
        cursor = position + word.word.len();
    }
    if let Some(last) = segments.last_mut() {
        last.text.push_str(&text[cursor..]);
    } else if !text.is_empty() {
        return Err(AdapterError::InvalidResponse);
    }
    Ok(segments)
}
fn content(text: String, format: TranscriptionFormat) -> DecodedResponse {
    DecodedResponse::Content {
        bytes: Bytes::from(text),
        content_type: format.content_type(),
    }
}
fn encode<T: Serialize>(value: T) -> Result<DecodedResponse, AdapterError> {
    serde_json::to_vec(&value)
        .map(|v| DecodedResponse::Json(Bytes::from(v)))
        .map_err(|_| AdapterError::InvalidResponse)
}
