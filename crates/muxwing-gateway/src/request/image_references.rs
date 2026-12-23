//! Upload normalization happens once, independently of provider selection.
use crate::{
    buffering::{BufferBudget, Reservation},
    execution::ExecutionError,
};
use bytes::Bytes;
use image::{ImageEncoder, ImageFormat, ImageReader};
use muxwing_config::Limits;
use muxwing_core::{protocol::images::ImageUploads, providers::OpenAiRequest};
use std::{
    io::{Cursor, Write},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::Notify,
    time::{Instant, timeout_at},
};

#[derive(Default)]
pub(crate) struct Normalizer(Arc<Capacity>);

#[derive(Default)]
struct Capacity {
    active: AtomicUsize,
    changed: Notify,
}
struct Permit(Arc<Capacity>);
impl Drop for Permit {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::AcqRel);
        self.0.changed.notify_one();
    }
}
impl Normalizer {
    async fn acquire(&self, limit: usize) -> Permit {
        loop {
            let changed = self.0.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self
                .0
                .active
                .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                    (n < limit).then_some(n + 1)
                })
                .is_ok()
            {
                return Permit(self.0.clone());
            }
            changed.await;
        }
    }

    pub(crate) async fn normalize(
        &self,
        request: &mut OpenAiRequest,
        limits: &Limits,
        budget: &Arc<BufferBudget>,
    ) -> Result<Option<Reservation>, ExecutionError> {
        let Some(files) = request.uploads.images() else {
            return Ok(None);
        };
        if files.images.len() > muxwing_core::protocol::images::MAX_REFERENCE_IMAGES {
            return Err(ExecutionError::new(
                400,
                "too_many_images",
                "Too many reference images",
            ));
        }
        let needs_conversion = files
            .images
            .iter()
            .chain(files.mask.iter())
            .map(|b| classify(b))
            .collect::<Result<Vec<_>, _>>()?
            .iter()
            .any(|f| !matches!(f, Format::Native));
        if !needs_conversion {
            return Ok(None);
        }
        let deadline = Instant::now() + Duration::from_millis(limits.image_references.timeout_ms);
        let required = conversion_bytes(files, limits)?;
        let memory = budget.reserve(true);
        // Acquire CPU and workspace together: a large image waiting for memory
        // must not occupy a CPU slot and starve smaller conversions/transfers.
        let permit = loop {
            let permit = timeout_at(deadline, self.acquire(limits.image_references.concurrency))
                .await
                .map_err(|_| conversion_timeout())?;
            match memory.resize(required) {
                Ok(()) => break permit,
                Err(error) if error.code == "buffer_capacity" => {
                    drop(permit);
                    timeout_at(deadline, tokio::time::sleep(Duration::from_millis(5)))
                        .await
                        .map_err(|_| conversion_timeout())?;
                }
                Err(error) => return Err(error),
            }
        };
        let files = files.clone();
        let limits = limits.clone();
        // A cancelled/timed-out caller cannot release a still-running decoder's
        // CPU permit or memory reservation. Both live inside the blocking job.
        let (files, memory) = timeout_at(
            deadline,
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                convert(files, &limits, memory, deadline)
            }),
        )
        .await
        .map_err(|_| conversion_timeout())?
        .map_err(|_| invalid_image())??;
        *request
            .uploads
            .images_mut()
            .expect("upload variant is unchanged") = files;
        Ok(Some(memory))
    }
}

#[derive(Clone, Copy)]
enum Format {
    Native,
    Gif,
    Heic,
}
fn classify(bytes: &[u8]) -> Result<Format, ExecutionError> {
    match image::guess_format(bytes) {
        Ok(ImageFormat::Png | ImageFormat::Jpeg | ImageFormat::WebP) => Ok(Format::Native),
        Ok(ImageFormat::Gif) => Ok(Format::Gif),
        _ if bytes.get(4..8) == Some(b"ftyp") && heic_rs::ftyp::parse(bytes).is_ok() => {
            Ok(Format::Heic)
        }
        _ => Err(ExecutionError::new(
            400,
            "unsupported_image_format",
            "Reference image must be PNG, JPEG, WebP, GIF or HEIC/HEIF; format is detected from file contents",
        )),
    }
}
fn convert(
    mut files: ImageUploads,
    limits: &Limits,
    memory: Reservation,
    deadline: Instant,
) -> Result<(ImageUploads, Reservation), ExecutionError> {
    let mut retained = files
        .images
        .iter()
        .chain(files.mask.iter())
        .map(Bytes::len)
        .sum::<usize>();
    for bytes in files.images.iter_mut().chain(files.mask.iter_mut()) {
        if Instant::now() >= deadline {
            return Err(conversion_timeout());
        }
        let format = classify(bytes)?;
        if matches!(format, Format::Native) {
            continue;
        }
        let (width, height, pixels) =
            dimensions(bytes, format, limits.image_references.max_pixels)?;
        let (data, width, height) = match format {
            Format::Gif => {
                let mut reader =
                    ImageReader::with_format(Cursor::new(bytes.as_ref()), ImageFormat::Gif);
                let mut bounds = image::Limits::default();
                bounds.max_image_width = Some(width);
                bounds.max_image_height = Some(height);
                bounds.max_alloc = Some((pixels as u64).saturating_mul(8));
                reader.limits(bounds);
                // ImageReader returns the first composited GIF frame, not the animation.
                let image = reader.decode().map_err(|_| invalid_image())?.into_rgba8();
                let (w, h) = image.dimensions();
                (image.into_raw(), w, h)
            }
            Format::Heic => {
                let options = heic_rs::DecodeOptions::default()
                    .with_layout(heic_rs::PixelLayout::Rgba8)
                    .with_max_pixels(Some(u64::from(limits.image_references.max_pixels)));
                let decoded = heic_rs::decode(bytes, &options).map_err(|_| invalid_image())?;
                (decoded.data, decoded.width, decoded.height)
            }
            Format::Native => unreachable!(),
        };
        if Instant::now() >= deadline {
            return Err(conversion_timeout());
        }
        let mut output = BoundedOutput {
            bytes: Vec::new(),
            limit: png_bound(pixels, limits.max_body_bytes),
        };
        image::codecs::png::PngEncoder::new_with_quality(
            &mut output,
            image::codecs::png::CompressionType::Fast,
            image::codecs::png::FilterType::Adaptive,
        )
        .write_image(&data, width, height, image::ExtendedColorType::Rgba8)
        .map_err(|_| too_large())?;
        retained = retained - bytes.len() + output.bytes.len();
        if retained > limits.max_body_bytes {
            return Err(too_large());
        }
        *bytes = output.bytes.into();
    }
    memory.payload(retained)?;
    Ok((files, memory))
}

fn png_bound(pixels: usize, limit: usize) -> usize {
    // RGBA scanlines plus filters, DEFLATE/PNG framing; do not reserve a full
    // 16 MiB encoded output for every small GIF.
    pixels.saturating_mul(6).saturating_add(65_536).min(limit)
}
fn conversion_bytes(files: &ImageUploads, limits: &Limits) -> Result<usize, ExecutionError> {
    let mut retained = files
        .images
        .iter()
        .chain(files.mask.iter())
        .map(Bytes::len)
        .sum::<usize>();
    let mut peak = retained.saturating_mul(3);
    for bytes in files.images.iter().chain(files.mask.iter()) {
        let format = classify(bytes)?;
        if matches!(format, Format::Native) {
            continue;
        }
        let (_, _, pixels) = dimensions(bytes, format, limits.image_references.max_pixels)?;
        let encoded = png_bound(pixels, limits.max_body_bytes);
        peak = peak.max(
            retained
                .saturating_mul(3)
                .saturating_add(pixels.saturating_mul(16))
                .saturating_add(encoded),
        );
        retained = retained.saturating_sub(bytes.len()).saturating_add(encoded);
    }
    peak = peak.max(retained.min(limits.max_body_bytes).saturating_mul(3));
    if peak > limits.max_media_buffered_bytes {
        return Err(too_large());
    }
    Ok(peak)
}

fn dimensions(
    bytes: &[u8],
    format: Format,
    limit: u32,
) -> Result<(u32, u32, usize), ExecutionError> {
    let (w, h, coded) = match format {
        Format::Gif => {
            let (w, h) = ImageReader::with_format(Cursor::new(bytes), ImageFormat::Gif)
                .into_dimensions()
                .map_err(|_| invalid_image())?;
            (w, h, u64::from(w) * u64::from(h))
        }
        Format::Heic => {
            let (w, h, pixels) = muxwing_image_codec::heic_dimensions(bytes, limit).map_err(
                |error| match error {
                    muxwing_image_codec::DecodeError::TooLarge => too_large(),
                    _ => invalid_image(),
                },
            )?;
            (w, h, pixels as u64)
        }
        Format::Native => unreachable!(),
    };
    let pixels = (u64::from(w) * u64::from(h)).max(coded);
    if w == 0 || h == 0 || pixels > u64::from(limit) {
        return Err(too_large());
    }
    Ok((w, h, pixels as usize))
}
struct BoundedOutput {
    bytes: Vec<u8>,
    limit: usize,
}
impl Write for BoundedOutput {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(std::io::Error::other("normalized reference exceeds limit"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn invalid_image() -> ExecutionError {
    ExecutionError::new(
        400,
        "invalid_image",
        "Reference image is corrupt or cannot be decoded",
    )
}
fn too_large() -> ExecutionError {
    ExecutionError::new(
        413,
        "image_reference_too_large",
        "Reference image exceeds the configured pixel or byte limit",
    )
}
fn conversion_timeout() -> ExecutionError {
    ExecutionError::new(
        504,
        "image_conversion_timeout",
        "Reference image conversion timed out",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use muxwing_config::{Config, ConfigCompiler, ConfigStore, Snapshot};
    use muxwing_core::{credentials::SecretRef, protocol::uploads::RequestUploads};
    use serde_json::json;

    fn budget() -> Arc<BufferBudget> {
        let mut config: Config =
            serde_yaml_ng::from_str(include_str!("../../../../config/local.yaml")).unwrap();
        config.callers[0].token = SecretRef::Inline("test".into());
        for a in config.accounts.values_mut() {
            a.credential = SecretRef::Inline("test".into());
        }
        BufferBudget::new(Arc::new(ConfigStore::new(
            Snapshot::compile(config, &ConfigCompiler::default()).unwrap(),
        )))
    }
    fn request(bytes: Bytes) -> OpenAiRequest {
        let mut r: OpenAiRequest =
            serde_json::from_value(json!({"model":"alias","prompt":"Edit"})).unwrap();
        r.uploads = RequestUploads::Images(ImageUploads {
            images: vec![bytes],
            mask: None,
        });
        r
    }
    fn gif() -> Bytes {
        let mut encoded = Vec::new();
        {
            let mut encoder = image::codecs::gif::GifEncoder::new(&mut encoded);
            for color in [[255, 0, 0, 128], [0, 0, 255, 255]] {
                let frame = image::RgbaImage::from_pixel(2, 3, image::Rgba(color));
                encoder.encode_frame(image::Frame::new(frame)).unwrap();
            }
        }
        encoded.into()
    }
    #[tokio::test]
    async fn converts_only_first_gif_frame_and_native_png_bypasses_busy_cpu_pool() {
        let normalizer = Normalizer::default();
        let limits = Limits::default();
        let budget = budget();
        let mut r = request(gif());
        let memory = normalizer
            .normalize(&mut r, &limits, &budget)
            .await
            .unwrap()
            .unwrap();
        let converted = r.uploads.images().unwrap().images[0].clone();
        assert_eq!(image::guess_format(&converted).unwrap(), ImageFormat::Png);
        let decoded = image::load_from_memory(&converted).unwrap().to_rgba8();
        assert_eq!(decoded.dimensions(), (2, 3));
        assert_eq!(decoded.get_pixel(0, 0)[0], 255); // second frame is blue
        drop(memory);
        let _one = normalizer.acquire(2).await;
        let _two = normalizer.acquire(2).await;
        let mut r = request(converted.clone());
        assert!(
            normalizer
                .normalize(&mut r, &limits, &budget)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(r.uploads.images().unwrap().images[0], converted);
    }
    #[tokio::test]
    async fn refuses_bombs_invalid_formats_and_corrupt_gifs_before_inference() {
        let normalizer = Normalizer::default();
        let budget = budget();
        let mut limits = Limits::default();
        limits.image_references.max_pixels = 5;
        let error = normalizer
            .normalize(&mut request(gif()), &limits, &budget)
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, "image_reference_too_large");
        let mut corrupt = gif().to_vec();
        corrupt.truncate(14);
        let error = normalizer
            .normalize(&mut request(corrupt.into()), &Limits::default(), &budget)
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, "invalid_image");
        let error = normalizer
            .normalize(
                &mut request(Bytes::from_static(b"%PDF-1.7")),
                &Limits::default(),
                &budget,
            )
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, "unsupported_image_format");
    }
    #[tokio::test]
    async fn cancelled_worker_keeps_cpu_and_memory_until_actual_completion() {
        let normalizer = Normalizer::default();
        let budget = budget();
        let permit = normalizer.acquire(1).await;
        let memory = budget.reserve(true);
        memory.resize(32 * 1024 * 1024).unwrap();
        let (done, wait) = std::sync::mpsc::channel();
        let worker = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _memory = memory;
            wait.recv().unwrap();
        });
        drop(worker); // dropping JoinHandle must not release resources early
        assert!(
            tokio::time::timeout(Duration::from_millis(20), normalizer.acquire(1))
                .await
                .is_err()
        );
        let other = budget.reserve(true);
        assert!(other.resize(190 * 1024 * 1024).is_err());
        done.send(()).unwrap();
        let _permit = tokio::time::timeout(Duration::from_secs(1), normalizer.acquire(1))
            .await
            .unwrap();
        other.resize(190 * 1024 * 1024).unwrap();
    }
    #[tokio::test]
    async fn memory_wait_releases_cpu_slot_then_recovers_without_rejecting_the_image() {
        let normalizer = Normalizer::default();
        let budget = budget();
        let occupied = budget.reserve(true);
        occupied.resize(192 * 1024 * 1024 - 1024).unwrap();
        let mut request = request(gif());
        let limits = Limits::default();
        let pending = normalizer.normalize(&mut request, &limits, &budget);
        tokio::pin!(pending);
        tokio::select! {
            result = &mut pending => panic!("conversion should await workspace: {}", result.is_ok()),
            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
        }
        assert_eq!(normalizer.0.active.load(Ordering::Acquire), 0);
        drop(occupied);
        assert!(
            tokio::time::timeout(Duration::from_secs(1), pending)
                .await
                .unwrap()
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn conversion_queue_timeout_does_not_block_async_work_or_consume_extra_slots() {
        let normalizer = Normalizer::default();
        let budget = budget();
        let _held = normalizer.acquire(1).await;
        let mut limits = Limits::default();
        limits.image_references.concurrency = 1;
        limits.image_references.timeout_ms = 15;
        let error = normalizer
            .normalize(&mut request(gif()), &limits, &budget)
            .await
            .err()
            .unwrap();
        assert_eq!(error.code, "image_conversion_timeout");
        assert_eq!(normalizer.0.active.load(Ordering::Acquire), 1);
    }
}
