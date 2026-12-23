//! Keep ordinary SSE bytes intact; separate Together's combined final choice/usage frame.
use bytes::{Bytes, BytesMut};
use muxwing_core::{
    protocol::sse::{DecodeError, SseEvent},
    providers::AdapterError,
};
use serde::Deserialize;
use serde_json::value::{RawValue, to_raw_value};
use std::collections::BTreeMap;

pub(super) struct Frames {
    pending: BytesMut,
    line_bytes: usize,
    skip_lf: bool,
    limit: usize,
}

impl Frames {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            pending: BytesMut::new(),
            line_bytes: 0,
            skip_lf: false,
            limit,
        }
    }

    pub(super) fn feed(&mut self, chunk: &[u8]) -> Result<Vec<Bytes>, AdapterError> {
        let mut frames = Vec::new();
        for &byte in chunk {
            if self.skip_lf {
                self.skip_lf = false;
                if byte == b'\n' {
                    if self.pending.is_empty() {
                        frames.push(Bytes::from_static(b"\n"));
                    } else {
                        self.pending.extend_from_slice(b"\n");
                        self.check_limit()?;
                    }
                    continue;
                }
            }
            self.pending.extend_from_slice(&[byte]);
            self.check_limit()?;
            if matches!(byte, b'\r' | b'\n') {
                if self.line_bytes == 0 {
                    frames.push(self.pending.split().freeze());
                }
                self.line_bytes = 0;
                self.skip_lf = byte == b'\r';
            } else {
                self.line_bytes += 1;
            }
        }
        Ok(frames)
    }

    fn check_limit(&self) -> Result<(), AdapterError> {
        if self.pending.len() > self.limit {
            return Err(DecodeError::TooLarge.into());
        }
        Ok(())
    }

    pub(super) fn take_tail(&mut self) -> Bytes {
        self.pending.split().freeze()
    }
}

#[derive(Deserialize)]
struct Chunk<'a> {
    #[serde(borrow)]
    usage: Option<&'a RawValue>,
    #[serde(default)]
    choices: Vec<Choice>,
}

#[derive(Deserialize)]
struct Choice {
    finish_reason: Option<String>,
}

pub(super) fn split_usage(event: &SseEvent) -> Result<Option<Bytes>, AdapterError> {
    if event.data == "[DONE]" {
        return Ok(None);
    }
    let chunk: Chunk<'_> =
        serde_json::from_str(&event.data).map_err(|_| AdapterError::InvalidEvent)?;
    if chunk.usage.is_none()
        || chunk.choices.is_empty()
        || chunk
            .choices
            .iter()
            .any(|choice| choice.finish_reason.is_none())
    {
        return Ok(None);
    }
    // Raw values preserve extensions, signatures and large numbers exactly.
    let mut envelope: BTreeMap<String, Box<RawValue>> =
        serde_json::from_str(&event.data).map_err(|_| AdapterError::InvalidEvent)?;
    let usage = envelope
        .insert(
            "usage".into(),
            to_raw_value(&()).map_err(|_| AdapterError::InvalidEvent)?,
        )
        .ok_or(AdapterError::InvalidEvent)?;
    let mut bytes = BytesMut::new();
    encode(&mut bytes, event, &envelope)?;
    envelope.insert("usage".into(), usage);
    envelope.insert(
        "choices".into(),
        RawValue::from_string("[]".into()).map_err(|_| AdapterError::InvalidEvent)?,
    );
    encode(&mut bytes, event, &envelope)?;
    Ok(Some(bytes.freeze()))
}

fn encode(
    bytes: &mut BytesMut,
    event: &SseEvent,
    envelope: &BTreeMap<String, Box<RawValue>>,
) -> Result<(), AdapterError> {
    for (key, value) in [
        ("event", event.event.as_deref()),
        ("id", event.id.as_deref()),
    ] {
        if let Some(value) = value {
            bytes.extend_from_slice(format!("{key}: {value}\n").as_bytes());
        }
    }
    bytes.extend_from_slice(b"data: ");
    bytes.extend_from_slice(&serde_json::to_vec(envelope).map_err(|_| AdapterError::InvalidEvent)?);
    bytes.extend_from_slice(b"\n\n");
    Ok(())
}
