//! OpenRouter's dedicated /images API. Media delivery stays in the gateway.
use crate::compatible::CompatibleAdapter;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{HeaderMap, header::CONTENT_TYPE};
use muxwing_core::{
    media::{MediaObject, MediaType},
    protocol::images::{
        GeneratedImage, GeneratedImages, ImageResponseFormat, MAX_REFERENCE_IMAGES,
    },
    providers::{
        AdapterContext, AdapterError, DecodedResponse, OpenAiRequest, Operation, ProviderAdapter,
        ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk, UpstreamRequest,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json, value::RawValue};
use std::{borrow::Cow, collections::BTreeMap};

#[derive(Default)]
pub struct OpenRouterImageAdapter;
#[derive(Default)]
pub struct OpenRouterImageEditAdapter;

fn field<'a, T: Deserialize<'a>>(
    request: &'a OpenAiRequest,
    key: &str,
) -> Result<Option<T>, AdapterError> {
    request
        .fields
        .get(key)
        .map(|v| serde_json::from_str::<Option<T>>(v.get()))
        .transpose()
        .map_err(|_| AdapterError::InvalidRequest)
        .map(Option::flatten)
}

fn grok(upstream_model: &str) -> bool {
    upstream_model == "x-ai/grok-imagine-image-2.0"
}

// xAI rejects explicit pixel sizes. Only equivalent, verified square tiers
// are converted; unsupported dimensions must select another deployment.
fn grok_size(
    request: &OpenAiRequest,
) -> Result<Option<(&'static str, Option<&'static str>)>, AdapterError> {
    match field::<String>(request, "size")?.as_deref() {
        None | Some("auto") => Ok(None),
        Some("1K") => Ok(Some(("1K", None))),
        Some("2K") => Ok(Some(("2K", None))),
        Some("1024x1024") => Ok(Some(("1K", Some("1:1")))),
        Some("2048x2048") => Ok(Some(("2K", Some("1:1")))),
        _ => Err(AdapterError::UnsupportedParameter(
            "Grok image dimensions cannot preserve this size",
        )),
    }
}

fn validate(upstream_model: &str, request: &OpenAiRequest, edit: bool) -> Result<(), AdapterError> {
    let prompt = field::<String>(request, "prompt")?;
    if prompt.as_deref().is_none_or(|p| p.trim().is_empty()) || request.uploads.audio().is_some() {
        return Err(AdapterError::InvalidRequest);
    }
    let count = field::<u32>(request, "n")?.unwrap_or(1);
    if count == 0 {
        return Err(AdapterError::InvalidRequest);
    }
    if count != 1
        || request.stream == Some(true)
        || field::<u32>(request, "partial_images")?.is_some_and(|n| n != 0)
    {
        return Err(AdapterError::UnsupportedParameter(
            "OpenRouter image deployments currently use single buffered images; the gateway owns multi-image batches",
        ));
    }
    field::<ImageResponseFormat>(request, "response_format")?;
    if request.fields.contains_key("mask")
        || request.uploads.images().is_some_and(|u| u.mask.is_some())
    {
        return Err(AdapterError::UnsupportedParameter(
            "Pixel-mask editing is not supported by this OpenRouter image adapter",
        ));
    }
    for name in ["quality", "background", "moderation"] {
        if field::<String>(request, name)?.as_deref().is_some_and(|v| {
            v != "auto"
                && !(name == "quality" && grok(upstream_model) && matches!(v, "low" | "medium"))
        }) {
            return Err(AdapterError::UnsupportedParameter(
                "This OpenRouter image adapter does not guarantee quality/background/moderation overrides",
            ));
        }
    }
    for name in request.fields.keys() {
        if !matches!(
            name.as_str(),
            "prompt"
                | "n"
                | "size"
                | "response_format"
                | "quality"
                | "background"
                | "moderation"
                | "partial_images"
                | "seed"
                | "user"
                | "image"
                | "images"
        ) {
            return Err(AdapterError::UnsupportedParameter(
                "Unsupported parameter for this OpenRouter image deployment",
            ));
        }
    }
    if let Some(size) = field::<String>(request, "size")?
        && !matches!(
            size.as_str(),
            "auto" | "512" | "768" | "1K" | "1.5K" | "2K" | "4K"
        )
    {
        let (w, h) = size.split_once('x').ok_or(AdapterError::InvalidRequest)?;
        if w.parse::<u32>().ok().is_none_or(|n| n == 0)
            || h.parse::<u32>().ok().is_none_or(|n| n == 0)
        {
            return Err(AdapterError::InvalidRequest);
        }
    }
    field::<i64>(request, "seed")?;
    if let Some(files) = request.uploads.images() {
        if files.images.is_empty()
            || files.images.len() > MAX_REFERENCE_IMAGES
            || request.fields.contains_key("image")
            || request.fields.contains_key("images")
        {
            return Err(AdapterError::InvalidRequest);
        }
    } else {
        let count = reference_urls(request)?.len();
        if (edit && count == 0) || count > MAX_REFERENCE_IMAGES {
            return Err(AdapterError::InvalidRequest);
        }
    }
    if grok(upstream_model) {
        grok_size(request)?;
        let references = match request.uploads.images() {
            Some(files) => files.images.len(),
            None => reference_urls(request)?.len(),
        };
        if references > 3 {
            return Err(AdapterError::UnsupportedParameter(
                "Grok images accepts at most three references",
            ));
        }
    }
    Ok(())
}

fn reference_urls(request: &OpenAiRequest) -> Result<Vec<Cow<'_, str>>, AdapterError> {
    if request.fields.contains_key("image") && request.fields.contains_key("images") {
        return Err(AdapterError::InvalidRequest);
    }
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum References<'a> {
        One(#[serde(borrow)] ReferenceUrl<'a>),
        Many(#[serde(borrow)] Vec<ReferenceUrl<'a>>),
    }
    #[derive(Deserialize)]
    struct ReferenceUrl<'a>(#[serde(borrow)] Cow<'a, str>);
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Reference<'a> {
        #[serde(borrow)]
        image_url: Cow<'a, str>,
    }
    let urls = if let Some(images) = field::<Vec<Reference>>(request, "images")? {
        images.into_iter().map(|v| v.image_url).collect()
    } else {
        match field::<References>(request, "image")? {
            Some(References::One(s)) => vec![s.0],
            Some(References::Many(v)) => v.into_iter().map(|s| s.0).collect(),
            None => vec![],
        }
    };
    for s in &urls {
        // A data URL may contain megabytes. Validate its header without copying
        // or decoding its payload during each candidate's pure preflight.
        if let Some(data) = s.strip_prefix("data:") {
            let (header, payload) = data.split_once(',').ok_or(AdapterError::InvalidRequest)?;
            if !header.starts_with("image/") || !header.ends_with(";base64") || payload.is_empty() {
                return Err(AdapterError::InvalidRequest);
            }
            continue;
        }
        let url = url::Url::parse(s).map_err(|_| AdapterError::InvalidRequest)?;
        if !matches!(url.scheme(), "https" | "http")
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(AdapterError::InvalidRequest);
        }
    }
    Ok(urls)
}

fn prepare(
    context: AdapterContext<'_>,
    request: &OpenAiRequest,
    edit: bool,
) -> Result<UpstreamRequest, AdapterError> {
    validate(context.upstream_model, request, edit)?;
    let mut overrides: BTreeMap<&str, Box<RawValue>> = BTreeMap::new();
    if grok(context.upstream_model) {
        if let Some((resolution, ratio)) = grok_size(request)? {
            overrides.insert(
                "resolution",
                serde_json::value::to_raw_value(resolution)
                    .map_err(|_| AdapterError::InvalidRequest)?,
            );
            if let Some(ratio) = ratio {
                overrides.insert(
                    "aspect_ratio",
                    serde_json::value::to_raw_value(ratio)
                        .map_err(|_| AdapterError::InvalidRequest)?,
                );
            }
        }
        if let Some(quality) = field::<String>(request, "quality")?.filter(|v| v != "auto") {
            overrides.insert(
                "quality",
                serde_json::value::to_raw_value(&quality)
                    .map_err(|_| AdapterError::InvalidRequest)?,
            );
        }
    }
    let mut fields = BTreeMap::new();
    for name in ["prompt", "n", "size", "seed", "user"] {
        if name == "size"
            && (grok(context.upstream_model)
                || field::<String>(request, name)?.as_deref() == Some("auto"))
        {
            continue;
        }
        if let Some(value) = request.fields.get(name) {
            fields.insert(name, value.as_ref());
        }
    }
    fields.extend(overrides.iter().map(|(k, v)| (*k, v.as_ref())));
    let references = if let Some(files) = request.uploads.images() {
        files
            .images
            .iter()
            .map(|bytes| {
                let mime = image::guess_format(bytes).map_err(|_| AdapterError::InvalidRequest)?;
                Ok(Cow::Owned(format!(
                    "data:{};base64,{}",
                    mime.to_mime_type(),
                    STANDARD.encode(bytes)
                )))
            })
            .collect::<Result<Vec<_>, AdapterError>>()?
    } else {
        reference_urls(request)?
    };
    #[derive(Serialize)]
    struct ImageUrl<'a> {
        url: Cow<'a, str>,
    }
    #[derive(Serialize)]
    struct Reference<'a> {
        r#type: &'static str,
        image_url: ImageUrl<'a>,
    }
    #[derive(Serialize)]
    struct NativeRequest<'a> {
        model: &'a str,
        #[serde(flatten)]
        fields: BTreeMap<&'a str, &'a RawValue>,
        #[serde(skip_serializing_if = "Vec::is_empty")]
        input_references: Vec<Reference<'a>>,
        provider: Value,
    }
    // Independent routing and retries stay with muxwing. The upstream selects
    // one eligible endpoint without multiplying our attempt budget.
    let body = serde_json::to_vec(&NativeRequest {
        model: context.upstream_model,
        fields,
        input_references: references
            .into_iter()
            .map(|url| Reference {
                r#type: "image_url",
                image_url: ImageUrl { url },
            })
            .collect(),
        provider: json!({"allow_fallbacks":false}),
    })
    .map_err(|_| AdapterError::InvalidRequest)?;
    // Reuse authentication/header construction with a small request. Serializing
    // the borrowed native request above avoids cloning large reference fields.
    let outgoing: OpenAiRequest = serde_json::from_value(json!({"model":request.model}))
        .map_err(|_| AdapterError::InvalidRequest)?;
    let path = format!("{}/images", context.base_url.path().trim_end_matches('/'));
    let mut prepared =
        CompatibleAdapter::new(Operation::ImageGenerations).prepare(context, &outgoing)?;
    prepared.path = path;
    prepared.body = Bytes::from(body).into();
    Ok(prepared)
}

fn decoder(request: &OpenAiRequest) -> Box<dyn ResponseDecoder> {
    Box::new(ImageResponse {
        format: field(request, "response_format")
            .ok()
            .flatten()
            .unwrap_or(ImageResponseFormat::Url),
        metadata: Default::default(),
        finished: false,
    })
}
fn requires_media(request: &OpenAiRequest) -> bool {
    field::<ImageResponseFormat>(request, "response_format")
        .ok()
        .flatten()
        != Some(ImageResponseFormat::B64Json)
}

macro_rules! adapter {
    ($name:ty,$edit:expr) => {
        impl ProviderAdapter for $name {
            fn validate_request(
                &self,
                upstream_model: &str,
                request: &OpenAiRequest,
            ) -> Result<(), AdapterError> {
                validate(upstream_model, request, $edit)
            }
            fn requires_media_storage(&self, request: &OpenAiRequest) -> bool {
                requires_media(request)
            }
            fn prepare(
                &self,
                context: AdapterContext<'_>,
                request: &OpenAiRequest,
            ) -> Result<UpstreamRequest, AdapterError> {
                prepare(context, request, $edit)
            }
            fn response_decoder(
                &self,
                request: &OpenAiRequest,
                _: usize,
            ) -> Box<dyn ResponseDecoder> {
                decoder(request)
            }
        }
    };
}
adapter!(OpenRouterImageAdapter, false);
adapter!(OpenRouterImageEditAdapter, true);

struct ImageResponse {
    format: ImageResponseFormat,
    metadata: ResponseMetadata,
    finished: bool,
}
#[derive(Deserialize)]
struct Envelope<'a> {
    created: u64,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
    usage: Option<Value>,
    model: Option<String>,
    id: Option<String>,
    error: Option<Value>,
}
#[derive(Deserialize)]
struct NativeImage<'a> {
    #[serde(borrow)]
    b64_json: Cow<'a, str>,
    media_type: Option<String>,
}
impl ResponseDecoder for ImageResponse {
    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        if headers
            .get(CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(';').next())
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("application/json"))
        {
            Ok(ResponseMode::Buffered)
        } else {
            Err(AdapterError::InvalidResponse)
        }
    }
    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        if self.finished {
            return Err(AdapterError::AfterTerminal);
        }
        self.finished = true;
        let v: Envelope<'_> =
            serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        if let Some(usage) = &v.usage {
            self.metadata.usage.observe_usage(usage);
        }
        self.metadata.actual_model = v.model.map(|s| s.chars().take(512).collect());
        self.metadata.response_id = v.id.map(|s| s.chars().take(256).collect());
        if v.error.is_some() {
            return Err(AdapterError::InvalidResponse);
        }
        let data: Vec<NativeImage<'_>> =
            serde_json::from_str(v.data.ok_or(AdapterError::InvalidResponse)?.get())
                .map_err(|_| AdapterError::InvalidResponse)?;
        if data.len() != 1 {
            return Err(AdapterError::InvalidResponse);
        }
        let mut images = Vec::with_capacity(1);
        for image in data {
            let bytes = STANDARD
                .decode(image.b64_json.as_bytes())
                .map_err(|_| AdapterError::InvalidResponse)?;
            let mime = image::guess_format(&bytes)
                .map_err(|_| AdapterError::InvalidResponse)?
                .to_mime_type();
            if image
                .media_type
                .as_deref()
                .is_some_and(|given| given != mime)
            {
                return Err(AdapterError::InvalidResponse);
            }
            let content_type =
                MediaType::from_mime(mime).map_err(|_| AdapterError::InvalidResponse)?;
            images.push(GeneratedImage {
                index: 0,
                object: MediaObject {
                    bytes: bytes.into(),
                    content_type,
                },
                extra_content: None,
            });
        }
        Ok(DecodedResponse::Images(GeneratedImages {
            created: v.created,
            images,
            format: self.format,
            text: String::new(),
            failures: vec![],
        }))
    }
    fn stream(&mut self, _: Bytes) -> Result<StreamChunk, AdapterError> {
        Err(AdapterError::InvalidEvent)
    }
    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        Err(AdapterError::MissingTerminal)
    }
    fn metadata(&self) -> &ResponseMetadata {
        &self.metadata
    }
}
