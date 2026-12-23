use super::{AttemptFailure, images::failure};
use bytes::Bytes;
use muxwing_config::Snapshot;
use muxwing_core::{
    domain::CallerId,
    media::{MediaError, MediaObject, MediaUploadOptions, StoredMedia, UploadContext},
    protocol::speech::AudioFormat,
    usage::UsageRecord,
};
use serde::Serialize;
use tokio::time::Instant;

#[derive(Serialize)]
struct SpeechResponse {
    url: url::Url,
    muxwing: SpeechInfo,
}

#[derive(Serialize)]
struct SpeechInfo {
    #[serde(flatten)]
    stored: StoredMedia,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_ms: Option<u64>,
}

pub(super) async fn deliver(
    bytes: Bytes,
    format: AudioFormat,
    snapshot: &Snapshot,
    accounting: &UsageRecord,
    options: &MediaUploadOptions,
    deadline: Instant,
) -> Result<Bytes, AttemptFailure> {
    let duration_ms = match format {
        AudioFormat::Wav => wav_duration_ms(&bytes),
        _ => None,
    };
    let caller = CallerId(accounting.caller.clone());
    let store = snapshot
        .media
        .as_ref()
        .ok_or_else(|| failure(MediaError::Unavailable))?;
    let stored = store
        .upload(
            UploadContext {
                caller: &caller,
                request_id: &accounting.request_id,
                attempt_id: &accounting.attempt_id,
                asset_index: 0,
                options,
            },
            MediaObject {
                bytes,
                content_type: format.into(),
            },
            deadline.into_std(),
        )
        .await
        .map_err(failure)?;
    serde_json::to_vec(&SpeechResponse {
        url: stored.url.clone(),
        muxwing: SpeechInfo {
            stored,
            duration_ms,
        },
    })
    .map(Bytes::from)
    .map_err(|_| AttemptFailure::protocol())
}

// WAV duration needs only chunk headers; audio bytes remain in the upload buffer.
fn wav_duration_ms(bytes: &[u8]) -> Option<u64> {
    if bytes.get(..4)? != b"RIFF" || bytes.get(8..12)? != b"WAVE" {
        return None;
    }
    let mut offset = 12_usize;
    let mut byte_rate = None;
    let mut data_bytes = 0_u64;
    while offset.checked_add(8)? <= bytes.len() {
        let kind = &bytes[offset..offset + 4];
        let size = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().ok()?) as usize;
        let start = offset + 8;
        let end = start.checked_add(size)?;
        let chunk = bytes.get(start..end)?;
        if kind == b"fmt " && size >= 16 {
            byte_rate = Some(u32::from_le_bytes(chunk[8..12].try_into().ok()?) as u64);
        } else if kind == b"data" {
            data_bytes = data_bytes.checked_add(size as u64)?;
        }
        offset = end.checked_add(size % 2)?;
    }
    let rate = byte_rate.filter(|rate| *rate > 0)?;
    (data_bytes > 0).then(|| data_bytes.saturating_mul(1000).div_ceil(rate))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wav_duration_reads_headers_and_is_optional() {
        let mut wav = b"RIFF\0\0\0\0WAVEJUNK\x01\0\0\0x\0fmt \x10\0\0\0".to_vec();
        wav.extend_from_slice(&[1, 0, 1, 0]);
        wav.extend_from_slice(&16000_u32.to_le_bytes());
        wav.extend_from_slice(&32000_u32.to_le_bytes());
        wav.extend_from_slice(&[2, 0, 16, 0]);
        wav.extend_from_slice(b"data");
        wav.extend_from_slice(&32000_u32.to_le_bytes());
        wav.resize(wav.len() + 32000, 0);
        let riff_size = (wav.len() - 8) as u32;
        wav[4..8].copy_from_slice(&riff_size.to_le_bytes());
        assert_eq!(wav_duration_ms(&wav), Some(1000));
        assert_eq!(wav_duration_ms(&wav[..wav.len() - 1]), None);
        assert_eq!(wav_duration_ms(b"not wav"), None);
        wav[30..32].copy_from_slice(&3_u16.to_le_bytes());
        assert_eq!(wav_duration_ms(&wav), Some(1000));
    }
}
