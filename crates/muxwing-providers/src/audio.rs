use bytes::{Bytes, BytesMut};
use muxwing_core::providers::AdapterError;
use std::io::Cursor;
use symphonia::core::{
    codecs::audio::well_known::CODEC_ID_PCM_S16LE,
    formats::{TrackType, probe::Hint},
    io::MediaSourceStream,
};

/// Container/sample metadata, independent of provider billing increments or the
/// timestamp of the last recognized word. Unknown duration stays unknown.
pub(crate) fn input_duration(file: &muxwing_core::protocol::uploads::UploadedFile) -> Option<f64> {
    let source = MediaSourceStream::new(
        Box::new(Cursor::new(file.bytes.clone())),
        Default::default(),
    );
    let mut hint = Hint::new();
    hint.mime_type(&file.content_type);
    if let Some(extension) = std::path::Path::new(&file.filename)
        .extension()
        .and_then(|s| s.to_str())
    {
        hint.with_extension(extension);
    }
    let format = symphonia::default::get_probe()
        .probe(&hint, source, Default::default(), Default::default())
        .ok()?;
    let track = format.default_track(TrackType::Audio)?;
    let duration = track
        .time_base
        .zip(track.duration)
        .and_then(|(base, duration)| base.calc_duration(duration))
        .map(|time| time.as_secs_f64())
        .or_else(|| {
            let frames = track.num_frames?;
            let sample_rate = track.codec_params.as_ref()?.audio()?.sample_rate?;
            (sample_rate > 0).then_some(frames as f64 / sample_rate as f64)
        })?;
    (duration.is_finite() && duration >= 0.0).then_some(duration)
}

/// Demux Google's synchronous LINEAR16 WAV output into OpenAI's raw PCM format.
/// Reject a different sample layout rather than relabeling or resampling it.
pub(crate) fn wav_to_pcm(wav: Bytes) -> Result<Bytes, AdapterError> {
    let input_bytes = wav.len();
    let source = MediaSourceStream::new(Box::new(Cursor::new(wav)), Default::default());
    let mut hint = Hint::new();
    hint.with_extension("wav");
    let mut format = symphonia::default::get_probe()
        .probe(&hint, source, Default::default(), Default::default())
        .map_err(|_| AdapterError::InvalidResponse)?;
    let track = format
        .default_track(TrackType::Audio)
        .ok_or(AdapterError::InvalidResponse)?;
    let params = track
        .codec_params
        .as_ref()
        .and_then(|params| params.audio())
        .ok_or(AdapterError::InvalidResponse)?;
    if params.codec != CODEC_ID_PCM_S16LE
        || params.sample_rate != Some(24_000)
        || params
            .channels
            .as_ref()
            .is_none_or(|channels| channels.count() != 1)
        || params.bits_per_sample != Some(16)
        || params.bits_per_coded_sample.is_some_and(|bits| bits != 16)
    {
        return Err(AdapterError::InvalidResponse);
    }
    let id = track.id;
    let expected_bytes = track
        .num_frames
        .and_then(|frames| frames.checked_mul(2))
        .and_then(|size| usize::try_from(size).ok())
        .filter(|size| *size > 0 && *size <= input_bytes)
        .ok_or(AdapterError::InvalidResponse)?;
    let mut pcm = BytesMut::with_capacity(expected_bytes);
    while let Some(packet) = format
        .next_packet()
        .map_err(|_| AdapterError::InvalidResponse)?
    {
        if packet.track_id != id || packet.data.len() > expected_bytes.saturating_sub(pcm.len()) {
            return Err(AdapterError::InvalidResponse);
        }
        pcm.extend_from_slice(&packet.data);
    }
    if pcm.len() != expected_bytes {
        return Err(AdapterError::InvalidResponse);
    }
    Ok(pcm.freeze())
}
