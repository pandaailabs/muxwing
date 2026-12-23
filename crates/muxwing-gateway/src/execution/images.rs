use super::{AttemptFailure, ExecutionError};
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use muxwing_config::Snapshot;
use muxwing_core::{
    domain::CallerId,
    media::{MediaError, MediaObject, MediaType, MediaUploadOptions, StoredMedia, UploadContext},
    protocol::images::{GeneratedImage, GeneratedImages, ImageFailure, ImageResponseFormat},
    providers::{ResponseMetadata, TokenUsage},
    usage::UsageRecord,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::{Arc, OnceLock};
use tokio::{
    sync::Semaphore,
    time::{Instant, timeout_at},
};

#[derive(Serialize)]
struct ImageData {
    #[serde(skip_serializing_if = "Option::is_none")]
    url: Option<url::Url>,
    #[serde(skip_serializing_if = "Option::is_none")]
    b64_json: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    extra_content: Option<Value>,
    muxwing: ImageInfo,
}
#[derive(Serialize)]
struct ImageInfo {
    mime_type: &'static str,
    #[serde(flatten)]
    stored: Option<StoredMedia>,
}

/// Decoder memory and CPU stay bounded even when clients disconnect. Network
/// uploads use their own async slots, so waiting for I/O does not occupy workers.
async fn decode_image_job(
    deadline: Instant,
    decode: impl FnOnce() -> Result<GeneratedImages, AttemptFailure> + Send + 'static,
) -> Result<GeneratedImages, AttemptFailure> {
    static CPU: OnceLock<Arc<Semaphore>> = OnceLock::new();
    let cpu = CPU.get_or_init(|| {
        let cores = std::thread::available_parallelism().map_or(1, usize::from);
        Arc::new(Semaphore::new(cores.saturating_sub(1).clamp(1, 4)))
    });
    let permit = timeout_at(deadline, cpu.clone().acquire_owned())
        .await
        .map_err(|_| failure(MediaError::Timeout))?
        .map_err(|_| failure(MediaError::Unavailable))?;
    timeout_at(
        deadline,
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            decode()
        }),
    )
    .await
    .map_err(|_| failure(MediaError::Timeout))?
    .map_err(|_| expected_image_bytes())?
}
#[derive(Serialize)]
struct ImageResponse<'a> {
    created: u64,
    data: Vec<ImageData>,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<&'a str>,
    muxwing: ImageMetadata<'a>,
}
#[derive(Serialize)]
struct ImageMetadata<'a> {
    status: &'static str,
    text: &'a str,
    provider_usage: ImageUsage<'a>,
    image_errors: Vec<ImageFailure>,
}
#[derive(Serialize)]
struct ImageUsage<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    input_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output_tokens: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_tokens: Option<u64>,
    raw: &'a Option<Value>,
}
impl<'a> From<&'a TokenUsage> for ImageUsage<'a> {
    fn from(usage: &'a TokenUsage) -> Self {
        Self {
            input_tokens: usage.input,
            output_tokens: usage.output,
            total_tokens: usage.total,
            raw: &usage.raw,
        }
    }
}

pub(super) fn failure(error: MediaError) -> AttemptFailure {
    let (status, code, message) = match error {
        MediaError::InvalidOptions(message) => (400, "invalid_media_options", message),
        MediaError::Timeout => (
            504,
            "media_delivery_timeout",
            "Generated media delivery timed out",
        ),
        MediaError::Busy => (
            503,
            "media_storage_busy",
            "Media upload concurrency limit reached",
        ),
        MediaError::TooLarge => (
            502,
            "media_object_too_large",
            "Generated media exceeds the configured size limit",
        ),
        _ => (
            502,
            "media_storage_failed",
            "Generated media delivery failed",
        ),
    };
    AttemptFailure {
        health: crate::routing::CircuitOutcome::Ignored,
        error: ExecutionError::new(status, code, message),
        safe_to_replay: false,
        retry_cause: None,
    }
}

#[derive(Deserialize)]
struct JsonImages {
    created: u64,
    data: Vec<JsonImage>,
    #[serde(default)]
    text: String,
    #[serde(default)]
    muxwing: JsonImageMetadata,
}

#[derive(Default, Deserialize)]
struct JsonImageMetadata {
    #[serde(default)]
    image_errors: Vec<JsonImageFailure>,
}

#[derive(Deserialize)]
struct JsonImageFailure {
    image_index: Option<usize>,
}

#[derive(Deserialize)]
struct JsonImage {
    b64_json: Option<String>,
    extra_content: Option<Value>,
}

fn expected_image_bytes() -> AttemptFailure {
    AttemptFailure {
        health: crate::routing::CircuitOutcome::Ignored,
        error: ExecutionError::new(
            502,
            "media_image_bytes_required",
            "Managed image upload requires the provider to return valid base64 image bytes",
        ),
        safe_to_replay: false,
        retry_cause: None,
    }
}

fn decode_json_images(
    body: Bytes,
    max_object_bytes: usize,
    max_total_bytes: usize,
) -> Result<GeneratedImages, AttemptFailure> {
    let response: JsonImages = serde_json::from_slice(&body).map_err(|_| expected_image_bytes())?;
    if response.data.is_empty() {
        return Err(expected_image_bytes());
    }
    let failures: Vec<_> = response
        .muxwing
        .image_errors
        .into_iter()
        .filter_map(|failure| failure.image_index)
        .map(|image_index| ImageFailure {
            image_index,
            code: "upstream_image_failed",
        })
        .collect();
    let mut remaining = max_total_bytes;
    let mut images = Vec::with_capacity(response.data.len());
    let mut index = 0_usize;
    for item in response.data {
        while failures.iter().any(|failure| failure.image_index == index) {
            index = index.checked_add(1).ok_or_else(expected_image_bytes)?;
        }
        let encoded = item.b64_json.ok_or_else(expected_image_bytes)?;
        let limit = max_object_bytes.min(remaining);
        if encoded.len() > limit.div_ceil(3).saturating_mul(4) {
            return Err(failure(MediaError::TooLarge));
        }
        let bytes = STANDARD
            .decode(encoded)
            .map_err(|_| expected_image_bytes())?;
        if bytes.len() > limit {
            return Err(failure(MediaError::TooLarge));
        }
        remaining -= bytes.len();
        let content_type = match image::guess_format(&bytes) {
            Ok(image::ImageFormat::Png) => MediaType::Png,
            Ok(image::ImageFormat::Jpeg) => MediaType::Jpeg,
            Ok(image::ImageFormat::WebP) => MediaType::Webp,
            _ => return Err(expected_image_bytes()),
        };
        images.push(GeneratedImage {
            index,
            object: MediaObject {
                bytes: bytes.into(),
                content_type,
            },
            extra_content: item.extra_content,
        });
        index = index.checked_add(1).ok_or_else(expected_image_bytes)?;
    }
    Ok(GeneratedImages {
        created: response.created,
        images,
        format: ImageResponseFormat::Url,
        text: response.text,
        failures,
    })
}

/// Opt-in persistence for providers that otherwise return their original JSON.
/// Decode on a blocking worker; inference admission already bounds these jobs.
pub(super) async fn deliver_json(
    body: Bytes,
    metadata: &ResponseMetadata,
    snapshot: &Snapshot,
    accounting: &UsageRecord,
    options: &MediaUploadOptions,
    deadline: Instant,
    memory: crate::buffering::Reservation,
) -> Result<(Bytes, bool), AttemptFailure> {
    if !options.upload_to_storage {
        return Ok((body, metadata.partial));
    }
    let max_total_bytes = snapshot.config.limits.max_response_bytes;
    if body.len() > max_total_bytes {
        return Err(failure(MediaError::TooLarge));
    }
    let limits = &snapshot
        .config
        .media
        .as_ref()
        .ok_or_else(|| failure(MediaError::Unavailable))?
        .limits;
    let max_object_bytes = limits.max_object_bytes;
    let images = decode_image_job(deadline, move || {
        let _memory = memory;
        decode_json_images(body, max_object_bytes, max_total_bytes)
    })
    .await?;
    deliver(images, metadata, snapshot, accounting, options, deadline).await
}

pub(super) async fn deliver(
    images: GeneratedImages,
    metadata: &ResponseMetadata,
    snapshot: &Snapshot,
    accounting: &UsageRecord,
    options: &MediaUploadOptions,
    deadline: Instant,
) -> Result<(Bytes, bool), AttemptFailure> {
    let caller = CallerId(accounting.caller.clone());
    let mut failures = images.failures;
    let format = if options.upload_to_storage {
        ImageResponseFormat::Url
    } else {
        images.format
    };
    let mut pending = stream::iter(images.images.into_iter().map(|image| {
        let caller = &caller;
        async move {
            let index = image.index;
            let mime_type = image.object.content_type.mime();
            let result = match format {
                ImageResponseFormat::B64Json => Ok(ImageData { url: None, b64_json: Some(STANDARD.encode(&image.object.bytes)),
                    extra_content: image.extra_content, muxwing: ImageInfo { mime_type, stored: None } }),
                ImageResponseFormat::Url => match snapshot.media.as_ref() {
                    Some(store) => store.upload(UploadContext { caller, request_id: &accounting.request_id,
                        attempt_id: &accounting.attempt_id, asset_index: index, options }, image.object, deadline.into_std()).await
                        .map(|stored| {
                            tracing::debug!(request_id = %accounting.request_id, attempt_id = %accounting.attempt_id,
                                target = %stored.target, key = %stored.key, "generated image delivered");
                            ImageData { url: Some(stored.url.clone()), b64_json: None, extra_content: image.extra_content,
                                muxwing: ImageInfo { mime_type, stored: Some(stored) } }
                        }),
                    None => Err(MediaError::Unavailable),
                },
            };
            (index, result)
        }
    })).buffer_unordered(snapshot.config.limits.image_batch_concurrency);
    let mut data = Vec::new();
    let mut last_error = None;
    while let Some((index, result)) = pending.next().await {
        match result {
            Ok(image) => data.push((index, image)),
            Err(error) => {
                let error = failure(error);
                failures.push(ImageFailure {
                    image_index: index,
                    code: error.error.code,
                });
                last_error = Some(error);
            }
        }
    }
    if data.is_empty() {
        return Err(last_error.unwrap_or_else(AttemptFailure::protocol));
    }
    data.sort_by_key(|(index, _)| *index);
    failures.sort_by_key(|error| error.image_index);
    let partial = metadata.partial || !failures.is_empty();
    let response = ImageResponse {
        created: images.created,
        data: data.into_iter().map(|(_, value)| value).collect(),
        model: metadata.actual_model.as_deref(),
        id: metadata.response_id.as_deref(),
        muxwing: ImageMetadata {
            status: if partial {
                "partial_success"
            } else {
                "completed"
            },
            text: &images.text,
            provider_usage: (&metadata.usage).into(),
            image_errors: failures,
        },
    };
    Ok((
        serde_json::to_vec(&response)
            .map(Bytes::from)
            .map_err(|_| AttemptFailure::protocol())?,
        partial,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use muxwing_core::{
        credentials::SecretRef,
        media::{MediaStore, StorageKind},
    };
    use std::{io::Cursor, sync::Arc, time::Duration};

    struct Storage(bool);
    #[async_trait::async_trait]
    impl MediaStore for Storage {
        async fn upload(
            &self,
            context: UploadContext<'_>,
            object: MediaObject,
            _: std::time::Instant,
        ) -> Result<StoredMedia, MediaError> {
            if self.0 || context.asset_index == 1 {
                return Err(MediaError::Unavailable);
            }
            Ok(StoredMedia {
                target: "test".into(),
                backend: StorageKind::R2,
                bucket: "test".into(),
                key: "image.png".into(),
                content_type: object.content_type,
                size_bytes: object.bytes.len() as u64,
                sha256: "test".into(),
                url: "https://cdn.example/image.png".parse().unwrap(),
                expires_at: Some(2000000000),
            })
        }
    }
    fn snapshot() -> Snapshot {
        let mut config: muxwing_config::Config =
            serde_yaml_ng::from_str(include_str!("../../../../config/local.yaml")).unwrap();
        config.callers[0].token = SecretRef::Inline("test-caller".into());
        for account in config.accounts.values_mut() {
            account.credential = SecretRef::Inline("test-upstream".into());
        }
        Snapshot::compile(config, &muxwing_config::ConfigCompiler::default()).unwrap()
    }

    fn managed_snapshot(max_object_bytes: usize) -> Snapshot {
        let mut snapshot = snapshot();
        snapshot.config.media = Some(
            serde_json::from_value(serde_json::json!({
                "targets": {
                    "public-assets": {
                        "kind": "r2",
                        "endpoint": "https://storage.example/",
                        "region": "auto",
                        "bucket": "assets",
                        "access_key_id": {"source": "inline", "value": "key"},
                        "secret_access_key": {"source": "inline", "value": "secret"},
                        "delivery": {"kind": "public", "base_url": "https://cdn.example/"}
                    }
                },
                "upload_order": ["public-assets"],
                "prefix": "muxwing/test",
                "limits": {"max_object_bytes": max_object_bytes}
            }))
            .unwrap(),
        );
        snapshot.media = Some(Arc::new(Storage(false)));
        snapshot
    }

    fn record() -> UsageRecord {
        UsageRecord {
            caller: "caller".into(),
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            ..Default::default()
        }
    }
    fn png(width: u32, height: u32) -> Bytes {
        let image = image::DynamicImage::ImageRgb8(image::RgbImage::new(width, height));
        let mut output = Cursor::new(Vec::new());
        image
            .write_to(&mut output, image::ImageFormat::Png)
            .unwrap();
        output.into_inner().into()
    }

    fn images(format: ImageResponseFormat) -> GeneratedImages {
        GeneratedImages {
            created: 1,
            images: (0..2)
                .map(|index| GeneratedImage {
                    index,
                    object: MediaObject {
                        bytes: png(1, 1),
                        content_type: MediaType::Png,
                    },
                    extra_content: None,
                })
                .collect(),
            format,
            text: "Here are the images".into(),
            failures: Vec::new(),
        }
    }
    #[tokio::test]
    async fn partial_delivery_keeps_successes_and_storage_errors_never_replay_inference() {
        let mut snapshot = snapshot();
        snapshot.media = Some(Arc::new(Storage(false)));
        let record = UsageRecord {
            caller: "caller".into(),
            request_id: "request".into(),
            attempt_id: "attempt".into(),
            ..Default::default()
        };
        let metadata = ResponseMetadata {
            usage: TokenUsage {
                input: Some(3),
                output: Some(7),
                total: Some(10),
                ..Default::default()
            },
            ..Default::default()
        };
        let options = MediaUploadOptions::default();
        let (body, partial) = deliver(
            images(ImageResponseFormat::Url),
            &metadata,
            &snapshot,
            &record,
            &options,
            Instant::now() + Duration::from_secs(1),
        )
        .await
        .unwrap_or_else(|_| panic!("partial delivery failed"));
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert!(partial);
        assert_eq!(body["data"].as_array().unwrap().len(), 1);
        assert_eq!(body["muxwing"]["provider_usage"]["total_tokens"], 10);
        assert_eq!(body["muxwing"]["image_errors"][0]["image_index"], 1);
        snapshot.media = Some(Arc::new(Storage(true)));
        let error = match deliver(
            images(ImageResponseFormat::Url),
            &metadata,
            &snapshot,
            &record,
            &options,
            Instant::now() + Duration::from_secs(1),
        )
        .await
        {
            Err(error) => error,
            Ok(_) => panic!("all failed uploads must fail delivery"),
        };
        assert!(error.retry_cause.is_none() && !error.safe_to_replay);
        let (body, partial) = deliver(
            images(ImageResponseFormat::B64Json),
            &metadata,
            &snapshot,
            &record,
            &options,
            Instant::now() + Duration::from_secs(1),
        )
        .await
        .unwrap_or_else(|_| panic!("base64 delivery used storage"));
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert!(!partial);
        assert_eq!(body["data"].as_array().unwrap().len(), 2);
        assert_eq!(
            STANDARD
                .decode(body["data"][0]["b64_json"].as_str().unwrap())
                .unwrap(),
            png(1, 1)
        );
    }

    struct RequestedStorage;
    #[async_trait::async_trait]
    impl MediaStore for RequestedStorage {
        async fn upload(
            &self,
            context: UploadContext<'_>,
            object: MediaObject,
            deadline: std::time::Instant,
        ) -> Result<StoredMedia, MediaError> {
            assert!(context.options.upload_to_storage);
            assert_eq!(
                context.options.storage_target.as_deref(),
                Some("public-assets")
            );
            assert_eq!(
                context.options.directory_prefix.as_deref(),
                Some("sample/images")
            );
            assert_eq!(object.content_type, MediaType::Png);
            assert_eq!(object.bytes, png(1, 1));
            let mut stored = Storage(false).upload(context, object, deadline).await?;
            stored.target = "public-assets".into();
            stored.expires_at = None;
            Ok(stored)
        }
    }

    fn memory() -> crate::buffering::Reservation {
        crate::buffering::BufferBudget::new(Arc::new(muxwing_config::ConfigStore::new(
            managed_snapshot(1024),
        )))
        .reserve(true)
    }

    #[tokio::test]
    async fn managed_json_images_upload_bytes_and_return_stable_storage_identity() {
        let mut snapshot = managed_snapshot(1024);
        snapshot.media = Some(Arc::new(RequestedStorage));
        let body = Bytes::from(
            serde_json::to_vec(&serde_json::json!({
                "created": 123,
                "data": [{
                    "b64_json": STANDARD.encode(png(1, 1)),
                    "extra_content": {"seed": 42}
                }]
            }))
            .unwrap(),
        );
        let options = MediaUploadOptions {
            upload_to_storage: true,
            storage_target: Some("public-assets".into()),
            directory_prefix: Some("sample/images".into()),
        };
        let metadata = ResponseMetadata {
            actual_model: Some("seedream".into()),
            usage: TokenUsage {
                output: Some(3),
                ..Default::default()
            },
            ..Default::default()
        };
        let (body, partial) = deliver_json(
            body,
            &metadata,
            &snapshot,
            &record(),
            &options,
            Instant::now() + Duration::from_secs(1),
            memory(),
        )
        .await
        .unwrap_or_else(|_| panic!("managed delivery failed"));
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert!(!partial);
        assert_eq!(body["created"], 123);
        assert_eq!(body["model"], "seedream");
        assert!(body["data"][0].get("b64_json").is_none());
        assert_eq!(body["data"][0]["extra_content"]["seed"], 42);
        let item = &body["data"][0];
        assert_eq!(item["url"], "https://cdn.example/image.png");
        assert_eq!(item["muxwing"]["url"], item["url"]);
        assert_eq!(item["muxwing"]["target"], "public-assets");
        assert_eq!(item["muxwing"]["backend"], "r2");
        assert_eq!(item["muxwing"]["bucket"], "test");
        assert_eq!(item["muxwing"]["key"], "image.png");
        assert_eq!(item["muxwing"]["mime_type"], "image/png");
        assert_eq!(item["muxwing"]["content_type"], "image/png");
        assert_eq!(item["muxwing"]["size_bytes"], png(1, 1).len());
        assert_eq!(item["muxwing"]["sha256"], "test");
        assert!(item["muxwing"]["expires_at"].is_null());
        assert_eq!(body["muxwing"]["provider_usage"]["output_tokens"], 3);
    }

    #[tokio::test]
    async fn managed_upload_forces_native_base64_images_to_urls() {
        let snapshot = managed_snapshot(1024);
        let options = MediaUploadOptions {
            upload_to_storage: true,
            ..Default::default()
        };
        let (body, partial) = deliver(
            images(ImageResponseFormat::B64Json),
            &ResponseMetadata::default(),
            &snapshot,
            &record(),
            &options,
            Instant::now() + Duration::from_secs(1),
        )
        .await
        .unwrap_or_else(|_| panic!("managed native delivery failed"));
        let body: Value = serde_json::from_slice(&body).unwrap();
        assert!(partial);
        assert!(body["data"][0].get("b64_json").is_none());
        assert_eq!(body["data"][0]["muxwing"]["expires_at"], 2000000000_u64);
    }

    #[tokio::test]
    async fn ordinary_provider_urls_are_forwarded_and_managed_upload_rejects_them() {
        let body = Bytes::from_static(
            br#"{"created":1,"data":[{"url":"https://provider.example/image.png"}]}"#,
        );
        let snapshot = managed_snapshot(1024);
        let metadata = ResponseMetadata::default();
        let record = record();
        let (ordinary, _) = deliver_json(
            body.clone(),
            &metadata,
            &snapshot,
            &record,
            &MediaUploadOptions::default(),
            Instant::now() + Duration::from_secs(1),
            memory(),
        )
        .await
        .unwrap_or_else(|_| panic!("ordinary image response changed"));
        assert_eq!(ordinary, body);
        let options = MediaUploadOptions {
            upload_to_storage: true,
            ..Default::default()
        };
        let error = match deliver_json(
            body,
            &metadata,
            &snapshot,
            &record,
            &options,
            Instant::now() + Duration::from_secs(1),
            memory(),
        )
        .await
        {
            Ok(_) => panic!("provider URLs must not be downloaded implicitly"),
            Err(error) => error,
        };
        assert_eq!(error.error.status, 502);
        assert_eq!(error.error.code, "media_image_bytes_required");
        assert!(!error.safe_to_replay && error.retry_cause.is_none());
    }

    #[test]
    fn decoded_images_enforce_size_bounds_and_preserve_partial_indices() {
        let make_body = |count| {
            Bytes::from(
                serde_json::to_vec(&serde_json::json!({
                    "created": 1,
                    "data": (0..count).map(|_| serde_json::json!({
                        "b64_json": STANDARD.encode(png(1, 1))
                    })).collect::<Vec<_>>()
                }))
                .unwrap(),
            )
        };
        let size = png(1, 1).len();
        for (max_object_bytes, max_total_bytes) in [(size - 1, 1024), (1024, size * 2 - 1)] {
            let error = match decode_json_images(make_body(2), max_object_bytes, max_total_bytes) {
                Ok(_) => panic!("oversized image bytes were accepted"),
                Err(error) => error,
            };
            assert_eq!(error.error.code, "media_object_too_large");
        }
        let body = Bytes::from(
            serde_json::to_vec(&serde_json::json!({
                "created": 1,
                "data": [{"b64_json": STANDARD.encode(png(1, 1))}],
                "muxwing": {"image_errors": [{"image_index": 0, "code": "upstream_image_failed"}]}
            }))
            .unwrap(),
        );
        let images = decode_json_images(body, 1024, 1024)
            .unwrap_or_else(|_| panic!("partial images rejected"));
        assert_eq!(images.images[0].index, 1);
        assert_eq!(images.failures[0].image_index, 0);
    }
}
