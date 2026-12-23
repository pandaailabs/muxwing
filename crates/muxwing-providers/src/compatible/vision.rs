//! Opt-in image format preparation for compatible Chat accounts. Canonical URLs remain unchanged.
use super::CompatibleAdapter;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::{Bytes, BytesMut};
use image::{ImageEncoder, ImageFormat, ImageReader};
use muxwing_core::providers::{
    AdapterError, ChatParameterMapping, OpenAiRequest, PreparationContext, PreparedAttempt,
    ProviderAdapter, ProviderOptions,
};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    io::{Cursor, Write},
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Options {
    pub normalize: bool,
    pub max_bytes: usize,
    pub max_pixels: u32,
    pub timeout_ms: u64,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            normalize: false,
            max_bytes: 20 * 1024 * 1024,
            max_pixels: 16_777_216,
            timeout_ms: 10_000,
        }
    }
}
impl Options {
    pub(crate) fn parse(options: &ProviderOptions) -> Result<Self, AdapterError> {
        let Some(value) = options.get("image_inputs") else {
            return Ok(Self::default());
        };
        let result: Self =
            serde_json::from_value(value.clone()).map_err(|_| AdapterError::InvalidRequest)?;
        if !(1024..=20 * 1024 * 1024).contains(&result.max_bytes)
            || !(1..=16_777_216).contains(&result.max_pixels)
            || !(1..=30_000).contains(&result.timeout_ms)
        {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(result)
    }
}

pub(super) fn enabled(
    request: &OpenAiRequest,
    options: &ProviderOptions,
) -> Result<bool, AdapterError> {
    Ok(Options::parse(options)?.normalize
        && request
            .fields
            .get("messages")
            .is_some_and(|v| v.get().contains("\"image_url\"")))
}

pub(super) async fn prepare(
    adapter: &CompatibleAdapter,
    context: PreparationContext<'_>,
    request: &OpenAiRequest,
    mapping: Option<&ChatParameterMapping>,
) -> Result<PreparedAttempt, AdapterError> {
    let options = Options::parse(context.adapter.account_options)?;
    let deadline = context
        .deadline
        .min(Instant::now() + Duration::from_millis(options.timeout_ms));
    tokio::time::timeout_at(deadline.into(), async {
        static SLOTS: OnceLock<Arc<Semaphore>> = OnceLock::new();
        let permit = Arc::new(
            SLOTS
                .get_or_init(|| Arc::new(Semaphore::new(2)))
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| AdapterError::UpstreamUnavailable)?,
        );
        let mut messages: Value = serde_json::from_str(
            request
                .fields
                .get("messages")
                .ok_or(AdapterError::InvalidRequest)?
                .get(),
        )
        .map_err(|_| AdapterError::InvalidRequest)?;
        let changed = normalize(
            &mut messages,
            &crate::media_http::client()?,
            &options,
            permit.clone(),
            deadline,
        )
        .await?;
        let mut projected = request.clone();
        if changed {
            projected.fields.insert(
                "messages".into(),
                serde_json::value::to_raw_value(&messages)
                    .map_err(|_| AdapterError::InvalidRequest)?,
            );
        }
        let mut upstream = match mapping {
            Some(mapping) => {
                adapter.prepare_fields(context.adapter, &projected, mapping.fields(&projected)?)
            }
            None => adapter.prepare(context.adapter, &projected),
        }?;
        if changed {
            let muxwing_core::providers::UpstreamBody::Bytes(bytes) = upstream.body else {
                return Err(AdapterError::InvalidRequest);
            };
            if bytes.len() > 32 * 1024 * 1024 {
                return Err(too_large());
            }
            // The final body and every transport clone own the admission slot.
            upstream.body = Bytes::from_owner(Body {
                bytes,
                _permit: permit,
            })
            .into();
        }
        Ok(PreparedAttempt {
            request: upstream,
            decoder: adapter.response_decoder(request, context.max_event_bytes),
        })
    })
    .await
    .map_err(|_| AdapterError::UpstreamUnavailable)?
}
struct Body {
    bytes: Bytes,
    _permit: Arc<OwnedSemaphorePermit>,
}
impl AsRef<[u8]> for Body {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

async fn normalize(
    messages: &mut Value,
    client: &reqwest::Client,
    options: &Options,
    permit: Arc<OwnedSemaphorePermit>,
    deadline: Instant,
) -> Result<bool, AdapterError> {
    let mut resolved = BTreeMap::<String, Option<String>>::new();
    let mut remaining = options.max_bytes;
    let mut output_remaining = options.max_bytes;
    let mut count = 0;
    let mut expanded_bytes = 0usize;
    let mut changed = false;
    for message in messages
        .as_array_mut()
        .ok_or(AdapterError::InvalidRequest)?
    {
        let Some(parts) = message.get_mut("content").and_then(Value::as_array_mut) else {
            continue;
        };
        for part in parts {
            if part.get("type").and_then(Value::as_str) != Some("image_url") {
                continue;
            }
            count += 1;
            if count > 10 {
                return Err(too_large());
            }
            let url = part
                .pointer_mut("/image_url/url")
                .ok_or(AdapterError::InvalidRequest)?;
            let original = url.as_str().ok_or(AdapterError::InvalidRequest)?.to_owned();
            if !resolved.contains_key(&original) {
                let result = resolve(
                    client,
                    &original,
                    options,
                    &mut remaining,
                    &mut output_remaining,
                    permit.clone(),
                    deadline,
                )
                .await?;
                resolved.insert(original.clone(), result);
            }
            if let Some(Some(replacement)) = resolved.get(&original) {
                // Deduplicating downloads does not deduplicate JSON image parts. Bound the
                // expanded copies before cloning/serializing, including repeated references.
                expanded_bytes = expanded_bytes.saturating_add(replacement.len());
                if expanded_bytes > options.max_bytes.saturating_add(2) / 3 * 4 + 10 * 32 {
                    return Err(too_large());
                }
                *url = Value::String(replacement.clone());
                changed = true;
            }
        }
    }
    Ok(changed)
}

async fn resolve(
    client: &reqwest::Client,
    raw: &str,
    options: &Options,
    remaining: &mut usize,
    output_remaining: &mut usize,
    permit: Arc<OwnedSemaphorePermit>,
    deadline: Instant,
) -> Result<Option<String>, AdapterError> {
    let (bytes, inline) = if raw.starts_with("data:") {
        let (header, data) = raw.split_once(',').ok_or(AdapterError::InvalidRequest)?;
        if !header.ends_with(";base64") {
            return Err(AdapterError::InvalidRequest);
        }
        if data.len() > remaining.saturating_add(2) / 3 * 4 {
            return Err(too_large());
        }
        (
            Bytes::from(
                STANDARD
                    .decode(data)
                    .map_err(|_| AdapterError::InvalidRequest)?,
            ),
            true,
        )
    } else {
        let url = crate::media_http::validate_url(raw)?;
        // Inspect actual bytes, even if Content-Type or the extension incorrectly says JPEG.
        let prefix = fetch(client, url.clone(), 512, true).await?;
        if native_mime(&prefix).is_some() {
            return Ok(None);
        }
        if !is_heif(&prefix) && !matches!(image::guess_format(&prefix), Ok(ImageFormat::Gif)) {
            return Err(unsupported());
        }
        (fetch(client, url, *remaining, false).await?, false)
    };
    if bytes.len() > *remaining {
        return Err(too_large());
    }
    *remaining -= bytes.len();
    if let Some(mime) = native_mime(&bytes) {
        if inline && !raw.starts_with(&format!("data:{mime};base64,")) {
            return Ok(Some(format!(
                "data:{mime};base64,{}",
                STANDARD.encode(&bytes)
            )));
        }
        return Ok(None);
    }
    let max_pixels = options.max_pixels;
    let max_output = *output_remaining;
    // A caller cancellation must not release resources owned by a running blocking decoder.
    static DECODERS: OnceLock<Arc<Semaphore>> = OnceLock::new();
    let decoder = DECODERS
        .get_or_init(|| Arc::new(Semaphore::new(1)))
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| AdapterError::UpstreamUnavailable)?;
    let png = tokio::task::spawn_blocking(move || {
        let _decoder = decoder;
        let _permit = permit;
        if Instant::now() >= deadline {
            return Err(AdapterError::UpstreamUnavailable);
        }
        let output = convert(&bytes, max_pixels, max_output)?;
        if Instant::now() >= deadline {
            return Err(AdapterError::UpstreamUnavailable);
        }
        Ok(output)
    })
    .await
    .map_err(|_| AdapterError::InvalidRequest)??;
    *output_remaining -= png.len();
    Ok(Some(format!(
        "data:image/png;base64,{}",
        STANDARD.encode(png)
    )))
}
fn native_mime(bytes: &[u8]) -> Option<&'static str> {
    match image::guess_format(bytes).ok()? {
        ImageFormat::Png => Some("image/png"),
        ImageFormat::Jpeg => Some("image/jpeg"),
        ImageFormat::WebP => Some("image/webp"),
        _ => None,
    }
}
fn is_heif(bytes: &[u8]) -> bool {
    bytes.get(4..8) == Some(b"ftyp") && heic_rs::ftyp::parse(bytes).is_ok()
}

async fn fetch(
    client: &reqwest::Client,
    url: url::Url,
    limit: usize,
    prefix: bool,
) -> Result<Bytes, AdapterError> {
    let mut call = client
        .get(url)
        .header(reqwest::header::ACCEPT_ENCODING, "identity");
    if prefix {
        call = call.header(reqwest::header::RANGE, "bytes=0-511");
    }
    let mut response = call
        .send()
        .await
        .map_err(|_| AdapterError::UpstreamUnavailable)?;
    if !response.status().is_success()
        || !prefix && response.status() == reqwest::StatusCode::PARTIAL_CONTENT
    {
        return Err(AdapterError::UpstreamUnavailable);
    }
    if !prefix
        && response
            .content_length()
            .is_some_and(|len| len > limit as u64)
    {
        return Err(too_large());
    }
    let mut bytes = BytesMut::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| AdapterError::UpstreamUnavailable)?
    {
        let left = limit.saturating_sub(bytes.len());
        if !prefix && chunk.len() > left {
            return Err(too_large());
        }
        bytes.extend_from_slice(&chunk[..chunk.len().min(left)]);
        if prefix && bytes.len() == limit {
            break;
        }
    }
    if bytes.is_empty() {
        return Err(AdapterError::InvalidRequest);
    }
    Ok(bytes.freeze())
}

fn convert(bytes: &[u8], max_pixels: u32, max_output: usize) -> Result<Vec<u8>, AdapterError> {
    let (rgba, width, height) = if is_heif(bytes) {
        muxwing_image_codec::heic_dimensions(bytes, max_pixels).map_err(|error| match error {
            muxwing_image_codec::DecodeError::TooLarge => too_large(),
            muxwing_image_codec::DecodeError::Invalid => AdapterError::InvalidRequest,
        })?;
        let options = heic_rs::DecodeOptions::default()
            .with_layout(heic_rs::PixelLayout::Rgba8)
            .with_max_pixels(Some(u64::from(max_pixels)));
        let image = heic_rs::decode(bytes, &options).map_err(|_| AdapterError::InvalidRequest)?;
        (image.data, image.width, image.height)
    } else if matches!(image::guess_format(bytes), Ok(ImageFormat::Gif)) {
        let mut reader = ImageReader::with_format(Cursor::new(bytes), ImageFormat::Gif);
        let (width, height) = ImageReader::with_format(Cursor::new(bytes), ImageFormat::Gif)
            .into_dimensions()
            .map_err(|_| AdapterError::InvalidRequest)?;
        if u64::from(width) * u64::from(height) > u64::from(max_pixels) {
            return Err(too_large());
        }
        let mut limits = image::Limits::default();
        limits.max_image_width = Some(width);
        limits.max_image_height = Some(height);
        limits.max_alloc = Some(u64::from(max_pixels) * 8);
        reader.limits(limits);
        let image = reader
            .decode()
            .map_err(|_| AdapterError::InvalidRequest)?
            .into_rgba8();
        (image.into_raw(), width, height)
    } else {
        return Err(unsupported());
    };
    let mut output = Output {
        bytes: Vec::new(),
        limit: max_output,
    };
    image::codecs::png::PngEncoder::new_with_quality(
        &mut output,
        image::codecs::png::CompressionType::Fast,
        image::codecs::png::FilterType::Adaptive,
    )
    .write_image(&rgba, width, height, image::ExtendedColorType::Rgba8)
    .map_err(|_| too_large())?;
    Ok(output.bytes)
}
struct Output {
    bytes: Vec<u8>,
    limit: usize,
}
impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(std::io::Error::other("image output too large"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}
fn too_large() -> AdapterError {
    AdapterError::UnsupportedParameter(
        "Chat image normalization exceeds the configured resource budget",
    )
}
fn unsupported() -> AdapterError {
    AdapterError::UnsupportedParameter("Chat image format cannot be normalized for this deployment")
}

#[cfg(test)]
mod tests;
