//! OpenAI speech over binary HTTP streaming. Pingora owns HTTP framing and limits.
use crate::compatible::CompatibleAdapter;
use bytes::Bytes;
use http::{
    HeaderMap, HeaderValue,
    header::{ACCEPT, CONTENT_TYPE},
};
use muxwing_core::{
    protocol::speech::{AudioFormat, BINARY_CONTENT_TYPE, SpeechParameters, SpeechStreamFormat},
    providers::{
        AdapterContext, AdapterError, AudioUsage, DecodedResponse, OpenAiRequest, Operation,
        ProviderAdapter, ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk,
        UpstreamRequest,
    },
};

pub struct CompatibleSpeechAdapter;

impl ProviderAdapter for CompatibleSpeechAdapter {
    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        let parameters = SpeechParameters::parse(request)?;
        if parameters.stream_format != SpeechStreamFormat::Audio {
            return Err(AdapterError::UnsupportedParameter(
                "speech SSE output is not yet supported",
            ));
        }
        // Keep custom voices, instructions and provider extensions byte-for-byte
        // through the compatible request envelope; only the model alias changes.
        let mut prepared = CompatibleAdapter::new(Operation::Speech).prepare(context, request)?;
        prepared
            .headers
            .insert(ACCEPT, HeaderValue::from_static(BINARY_CONTENT_TYPE));
        Ok(prepared)
    }

    fn response_decoder(&self, request: &OpenAiRequest, _: usize) -> Box<dyn ResponseDecoder> {
        Box::new(AudioResponse::for_request(request))
    }
}

impl AudioResponse {
    pub(crate) fn for_request(request: &OpenAiRequest) -> Self {
        let parameters = SpeechParameters::parse(request).ok();
        let audio = parameters.as_ref().map(|parameters| AudioUsage {
            input_characters: parameters.input.chars().count() as u64,
            ..Default::default()
        });
        Self {
            format: parameters
                .filter(|parameters| parameters.stream_format == SpeechStreamFormat::Audio)
                .map(|parameters| parameters.response_format),
            received_bytes: 0,
            finished: false,
            metadata: ResponseMetadata {
                audio,
                ..Default::default()
            },
        }
    }
}

pub(crate) struct AudioResponse {
    format: Option<AudioFormat>,
    received_bytes: usize,
    finished: bool,
    metadata: ResponseMetadata,
}

impl ResponseDecoder for AudioResponse {
    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        let format = self.format.ok_or(AdapterError::InvalidRequest)?;
        if !headers
            .get(CONTENT_TYPE)
            .and_then(|header| header.to_str().ok())
            .is_some_and(|mime| format.accepts_content_type(mime))
        {
            return Err(AdapterError::InvalidResponse);
        }
        Ok(ResponseMode::AudioStream(format))
    }

    fn decode_buffered(&mut self, _: Bytes) -> Result<DecodedResponse, AdapterError> {
        Err(AdapterError::InvalidResponse)
    }

    fn stream(&mut self, bytes: Bytes) -> Result<StreamChunk, AdapterError> {
        if self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        self.format.ok_or(AdapterError::InvalidRequest)?;
        self.received_bytes = self
            .received_bytes
            .checked_add(bytes.len())
            .ok_or(AdapterError::InvalidResponse)?;
        if let Some(audio) = &mut self.metadata.audio {
            audio.output_bytes = self.received_bytes as u64;
        }
        Ok(StreamChunk {
            has_output: !bytes.is_empty(),
            bytes,
            terminal: false,
        })
    }

    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        let format = self.format.ok_or(AdapterError::InvalidRequest)?;
        if self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        if self.received_bytes == 0
            || (format == AudioFormat::Pcm && !self.received_bytes.is_multiple_of(2))
        {
            return Err(AdapterError::InvalidResponse);
        }
        self.finished = true;
        Ok(Bytes::new())
    }

    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}
