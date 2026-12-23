//! One Google recognition RPC owns one typed audio segment and its settled text.
use super::{NativeStream, RealtimeOptions};
use bytes::Bytes;
use google_cloud_speech_v2::model::{StreamingRecognizeRequest, StreamingRecognizeResponse};
use muxwing_core::{
    protocol::realtime::AudioFormat,
    providers::{
        AdapterError, AudioUsage, ResponseMetadata,
        realtime::{
            ConnectError, RealtimeLimits,
            native::{
                NativeInitialization, NativeLimits, NativeOutput, NativeTranscriptionSession,
                SegmentId,
            },
        },
    },
};
use std::{collections::VecDeque, sync::Arc};

// Google's voice-activity streaming bound is smaller than the general 25 KB limit.
const MAX_AUDIO_CHUNK_BYTES: usize = 15_360;

pub(super) struct GoogleRecognitionSession {
    stream: Option<NativeStream>,
    format: AudioFormat,
    limits: NativeLimits,
    max_transcript_bytes: usize,
    metadata: ResponseMetadata,
    status: Option<u16>,
    output: VecDeque<NativeOutput>,
    segment: Option<SegmentId>,
    input_bytes: usize,
    transcript: String,
    closing: bool,
    completed: bool,
    initial_error: Option<ConnectError>,
    initialization: Arc<NativeInitialization>,
}

impl GoogleRecognitionSession {
    pub(super) fn new(
        stream: NativeStream,
        options: &RealtimeOptions,
        session: &muxwing_core::protocol::realtime::TranscriptionSession,
        limits: &RealtimeLimits,
        model: &str,
    ) -> Result<Self, AdapterError> {
        Ok(Self {
            stream: Some(stream),
            format: session.config.audio.input.format.clone(),
            limits: options.native_limits(session, limits)?,
            max_transcript_bytes: limits.max_transcript_bytes,
            metadata: ResponseMetadata {
                actual_model: Some(model.into()),
                audio: Some(AudioUsage::default()),
                ..Default::default()
            },
            status: None,
            output: VecDeque::new(),
            segment: None,
            input_bytes: 0,
            transcript: String::new(),
            closing: false,
            completed: false,
            initial_error: None,
            initialization: Arc::default(),
        })
    }

    fn observe(
        &mut self,
        response: Option<google_cloud_gax::Result<StreamingRecognizeResponse>>,
    ) -> Result<(), AdapterError> {
        let Some(response) = response else {
            if !self.closing {
                return Err(AdapterError::MissingTerminal);
            }
            let segment = self.segment.ok_or(AdapterError::InvalidResponse)?;
            self.status = Some(200);
            self.completed = true;
            self.output.push_back(NativeOutput::Completed {
                segment,
                transcript: self.transcript.clone(),
                input_bytes: self.input_bytes as u64,
            });
            return Ok(());
        };
        self.initialization.establish();
        let response = response.map_err(|error| {
            let connection_error = initial_connect_error(&error);
            let upstream_status = match &connection_error {
                Some(ConnectError::Rejected { status, .. }) => Some(*status),
                _ => None,
            };
            // The pinned Gax sender completes immediately after its bounded
            // channel accepts a request. Count only those successful PCM sends.
            // A config enqueue alone is not evidence of a completed handshake.
            if self.input_bytes == 0 && self.status.is_none() {
                self.initial_error = connection_error;
            }
            if let Some(status) = error.status() {
                self.metadata
                    .usage
                    .raw
                    .get_or_insert_with(|| serde_json::json!({}))["grpcCode"] =
                    serde_json::json!(status.code.name());
            }
            if let Some(status) = upstream_status {
                self.status = Some(status);
            }
            AdapterError::UpstreamUnavailable
        })?;
        self.status = Some(200);
        if let Some(metadata) = response.metadata {
            if !metadata.request_id.is_empty() {
                if metadata.request_id.len() > 512
                    || self
                        .metadata
                        .response_id
                        .as_ref()
                        .is_some_and(|id| id != &metadata.request_id)
                {
                    return Err(AdapterError::InvalidResponse);
                }
                self.metadata.response_id = Some(metadata.request_id);
            }
            if let Some(duration) = metadata.total_billed_duration {
                if duration.seconds() < 0 || duration.nanos() < 0 {
                    return Err(AdapterError::InvalidResponse);
                }
                self.metadata
                    .usage
                    .raw
                    .get_or_insert_with(|| serde_json::json!({}))["totalBilledDuration"] =
                    serde_json::json!(duration);
            }
        }
        let mut delta = String::new();
        for result in response.results {
            if !result.is_final {
                continue;
            }
            if self.segment.is_none() || result.channel_tag > 1 {
                return Err(AdapterError::InvalidResponse);
            }
            let text = &result
                .alternatives
                .first()
                .ok_or(AdapterError::InvalidResponse)?
                .transcript;
            if text.len()
                > self
                    .max_transcript_bytes
                    .saturating_sub(self.transcript.len().saturating_add(delta.len()))
            {
                return Err(AdapterError::InvalidResponse);
            }
            delta.push_str(text);
        }
        self.transcript.push_str(&delta);
        if self.closing && !delta.is_empty() {
            self.output.push_back(NativeOutput::Delta {
                segment: self.segment.ok_or(AdapterError::InvalidResponse)?,
                text: delta,
            });
        }
        Ok(())
    }

    async fn send_audio(
        &mut self,
        stream: &mut NativeStream,
        segment: SegmentId,
        audio: Bytes,
    ) -> Result<(), AdapterError> {
        let mut offset = 0;
        while offset < audio.len() {
            let end = offset
                .saturating_add(MAX_AUDIO_CHUNK_BYTES)
                .min(audio.len());
            let request = StreamingRecognizeRequest::new().set_audio(audio.slice(offset..end));
            loop {
                let sender = stream.sender.as_ref().ok_or(AdapterError::AfterTerminal)?;
                tokio::select! {
                    biased;
                    response = stream.responses.next() => self.observe(response)?,
                    result = sender.send(request.clone()) => {
                        result.map_err(|_| AdapterError::UpstreamUnavailable)?;
                        break;
                    }
                }
            }
            self.segment = Some(segment);
            self.input_bytes += end - offset;
            self.initialization.establish();
            let duration = self.format.duration_seconds(self.input_bytes)?;
            let usage = self
                .metadata
                .audio
                .as_mut()
                .ok_or(AdapterError::InvalidResponse)?;
            usage.input_bytes = Some(self.input_bytes as u64);
            usage.input_duration_seconds = Some(duration);
            offset = end;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl NativeTranscriptionSession for GoogleRecognitionSession {
    fn limits(&self) -> NativeLimits {
        self.limits
    }

    fn initialization(&self) -> Option<Arc<NativeInitialization>> {
        Some(self.initialization.clone())
    }

    fn take_initial_connect_error(&mut self) -> Option<ConnectError> {
        if self.stream.is_none() && self.metadata.failed {
            self.initial_error.take()
        } else {
            None
        }
    }

    async fn append(&mut self, segment: SegmentId, audio: Bytes) -> Result<(), AdapterError> {
        if self.closing || self.stream.is_none() {
            return Err(AdapterError::AfterTerminal);
        }
        if audio.is_empty() || self.segment.is_some_and(|active| active != segment) {
            return Err(AdapterError::InvalidEvent);
        }
        self.format.duration_seconds(audio.len())?;
        let total = self
            .input_bytes
            .checked_add(audio.len())
            .ok_or(AdapterError::InvalidEvent)?;
        if total > self.limits.max_segment_bytes {
            return Err(AdapterError::UnsupportedParameter(
                "Google realtime audio buffer is full; commit before appending more audio",
            ));
        }
        // Cancellation after submission began drops the RPC rather than allowing
        // another append to replay a partially consumed operation.
        let mut stream = self.stream.take().ok_or(AdapterError::AfterTerminal)?;
        let result = self.send_audio(&mut stream, segment, audio).await;
        if result.is_ok() {
            self.stream = Some(stream);
        } else {
            self.metadata.failed = true;
        }
        result
    }

    async fn end_segment(&mut self, segment: SegmentId) -> Result<(), AdapterError> {
        if self.closing || self.stream.is_none() {
            return Err(AdapterError::AfterTerminal);
        }
        if self.segment != Some(segment) || self.input_bytes == 0 {
            return Err(AdapterError::InvalidEvent);
        }
        self.stream
            .as_mut()
            .ok_or(AdapterError::AfterTerminal)?
            .sender = None;
        self.closing = true;
        if !self.transcript.is_empty() {
            self.output.push_back(NativeOutput::Delta {
                segment,
                text: self.transcript.clone(),
            });
        }
        Ok(())
    }

    async fn receive(&mut self) -> Result<Option<NativeOutput>, AdapterError> {
        loop {
            if let Some(output) = self.output.pop_front() {
                return Ok(Some(output));
            }
            if self.completed {
                return Ok(None);
            }
            let response = self
                .stream
                .as_mut()
                .ok_or(AdapterError::AfterTerminal)?
                .responses
                .next()
                .await;
            if let Err(error) = self.observe(response) {
                self.metadata.failed = true;
                self.stream = None;
                return Err(error);
            }
            if self.completed {
                self.stream = None;
            }
            tokio::task::consume_budget().await;
        }
    }

    async fn close(&mut self) -> Result<(), AdapterError> {
        self.stream = None;
        Ok(())
    }

    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
    fn upstream_request_id(&self) -> Option<&str> {
        self.metadata.response_id.as_deref()
    }
    fn upstream_status(&self) -> Option<u16> {
        self.status
    }
    fn has_pending_audio(&self) -> bool {
        self.input_bytes > 0 && !self.completed
    }
}

fn initial_connect_error(error: &google_cloud_gax::error::Error) -> Option<ConnectError> {
    use google_cloud_gax::error::rpc::Code;
    // HTTP mappings come from the pinned public Gax Code documentation.
    let status = error
        .status()
        .and_then(|status| match status.code {
            Code::Cancelled => Some(499),
            Code::Unknown | Code::Internal | Code::DataLoss => Some(500),
            Code::InvalidArgument | Code::FailedPrecondition | Code::OutOfRange => Some(400),
            Code::DeadlineExceeded => Some(504),
            Code::NotFound => Some(404),
            Code::AlreadyExists | Code::Aborted => Some(409),
            Code::PermissionDenied => Some(403),
            Code::ResourceExhausted => Some(429),
            Code::Unimplemented => Some(501),
            Code::Unavailable => Some(503),
            Code::Unauthenticated => Some(401),
            _ => None,
        })
        .or_else(|| {
            error
                .http_status_code()
                .filter(|status| (400..600).contains(status))
        })?;
    Some(ConnectError::Rejected {
        status,
        retry_after: None,
        facts: Default::default(),
        message: error
            .status()
            .map(|s| s.message.chars().take(2048).collect()),
    })
}
