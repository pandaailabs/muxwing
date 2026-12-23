use super::compatibility::{Options, Reference};
use bytes::{Bytes, BytesMut};
use image::{ImageEncoder, ImageReader};
use muxwing_core::providers::AdapterError;
use std::{
    io::{Cursor, Write},
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::{sync::Semaphore, time::timeout_at};

pub(super) async fn prepare(
    client: reqwest::Client,
    reference: &Reference,
    options: &Options,
    deadline: Instant,
) -> Result<Bytes, AdapterError> {
    let bytes = match reference {
        Reference::Upload(bytes) => bytes.clone(),
        Reference::Url(url) => {
            // No PAI credentials, cookies or redirects may reach a reference origin.
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .ok_or(AdapterError::UpstreamUnavailable)?;
            let mut response = client
                .get(url.clone())
                .timeout(remaining.min(Duration::from_millis(options.download_timeout_ms)))
                .send()
                .await
                .map_err(|_| AdapterError::UpstreamUnavailable)?;
            if !response.status().is_success() {
                return Err(AdapterError::UpstreamUnavailable);
            }
            if response
                .content_length()
                .is_some_and(|n| n > options.max_reference_bytes as u64)
            {
                return Err(AdapterError::InvalidRequest);
            }
            let mut bytes = BytesMut::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .map_err(|_| AdapterError::UpstreamUnavailable)?
            {
                if chunk.len() > options.max_reference_bytes.saturating_sub(bytes.len()) {
                    return Err(AdapterError::InvalidRequest);
                }
                bytes.extend_from_slice(&chunk);
            }
            bytes.freeze()
        }
    };
    if bytes.is_empty() || bytes.len() > options.max_reference_bytes {
        return Err(AdapterError::InvalidRequest);
    }
    // Cancellation does not stop spawn_blocking: keep its permit inside the worker.
    // This bounds CPU/image allocations even when callers repeatedly disconnect.
    static CONVERSIONS: OnceLock<Arc<Semaphore>> = OnceLock::new();
    let slots = CONVERSIONS.get_or_init(|| Arc::new(Semaphore::new(2)));
    let permit = timeout_at(deadline.into(), slots.clone().acquire_owned())
        .await
        .map_err(|_| AdapterError::UpstreamUnavailable)?
        .map_err(|_| AdapterError::UpstreamUnavailable)?;
    let options = options.clone();
    timeout_at(
        deadline.into(),
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            normalize(bytes, &options)
        }),
    )
    .await
    .map_err(|_| AdapterError::UpstreamUnavailable)?
    .map_err(|_| AdapterError::InvalidRequest)?
}

fn normalize(bytes: Bytes, options: &Options) -> Result<Bytes, AdapterError> {
    let format = image::guess_format(&bytes).map_err(|_| AdapterError::InvalidRequest)?;
    if !matches!(
        format,
        image::ImageFormat::Png | image::ImageFormat::Jpeg | image::ImageFormat::WebP
    ) {
        return Err(AdapterError::InvalidRequest);
    }
    let reader = || ImageReader::with_format(Cursor::new(bytes.as_ref()), format);
    let (w, h) = reader()
        .into_dimensions()
        .map_err(|_| AdapterError::InvalidRequest)?;
    if w == 0 || h == 0 || u64::from(w) * u64::from(h) > u64::from(options.max_reference_pixels) {
        return Err(AdapterError::InvalidRequest);
    }
    let mut reader = reader();
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(w);
    limits.max_image_height = Some(h);
    limits.max_alloc = Some(u64::from(options.max_reference_pixels) * 8);
    reader.limits(limits);
    let image = reader
        .decode()
        .map_err(|_| AdapterError::InvalidRequest)?
        .to_rgba8();
    let mut output = LimitedOutput {
        bytes: Vec::new(),
        limit: options.max_reference_bytes,
    };
    image::codecs::png::PngEncoder::new_with_quality(
        &mut output,
        image::codecs::png::CompressionType::Fast,
        image::codecs::png::FilterType::Adaptive,
    )
    .write_image(image.as_raw(), w, h, image::ExtendedColorType::Rgba8)
    .map_err(|_| AdapterError::InvalidRequest)?;
    Ok(output.bytes.into())
}

struct LimitedOutput {
    bytes: Vec<u8>,
    limit: usize,
}
impl Write for LimitedOutput {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if buf.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(std::io::Error::other("reference PNG exceeds byte limit"));
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
