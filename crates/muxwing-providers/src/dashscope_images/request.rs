use bytes::Bytes;
use http::{
    HeaderMap, HeaderValue, Method,
    header::{AUTHORIZATION, CONTENT_TYPE},
};
use muxwing_core::{
    protocol::images::ImageResponseFormat,
    providers::{AdapterContext, AdapterError, OpenAiRequest, ProviderOptions, UpstreamRequest},
};
use serde::{Deserialize, Serialize};
use url::Url;

pub(super) const EXTENSION: &str = "dashscope_images";
pub(super) const SYNTHESIS_PATH: &str = "services/aigc/text2image/image-synthesis";
pub(super) const TASKS_PATH: &str = "tasks";

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct AccountOptions {
    pub poll_interval_ms: u64,
    pub download_timeout_ms: u64,
    pub max_image_bytes: usize,
    /// Explicit trusted CDN origins; a result cannot redirect to another host.
    pub image_origins: Vec<Url>,
}
impl Default for AccountOptions {
    fn default() -> Self {
        Self {
            poll_interval_ms: 1000,
            download_timeout_ms: 30_000,
            max_image_bytes: 20 * 1024 * 1024,
            image_origins: Vec::new(),
        }
    }
}
impl AccountOptions {
    pub fn parse(options: &ProviderOptions) -> Result<Self, AdapterError> {
        let options: Self = serde_json::from_value(serde_json::Value::Object(options.clone()))
            .map_err(|_| AdapterError::InvalidRequest)?;
        if !(100..=30_000).contains(&options.poll_interval_ms)
            || !(100..=120_000).contains(&options.download_timeout_ms)
            || !(1024..=64 * 1024 * 1024).contains(&options.max_image_bytes)
            || options.image_origins.is_empty()
            || options.image_origins.len() > 32
            || options.image_origins.iter().any(|url| {
                !matches!(url.scheme(), "http" | "https")
                    || url.host_str().is_none()
                    || !url.username().is_empty()
                    || url.password().is_some()
                    || url.query().is_some()
                    || url.fragment().is_some()
                    || url.path() != "/"
            })
        {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(options)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Parameters {
    prompt: String,
    n: Option<u32>,
    size: Option<String>,
    response_format: Option<ImageResponseFormat>,
    quality: Option<String>,
    background: Option<String>,
    #[serde(default)]
    dashscope_images: Options,
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    negative_prompt: Option<String>,
    seed: Option<u32>,
    steps: Option<u32>,
    prompt_extend: Option<bool>,
    watermark: Option<bool>,
}

#[derive(Serialize)]
pub(super) struct Input {
    prompt: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    negative_prompt: Option<String>,
}
#[derive(Serialize)]
pub(super) struct NativeParameters {
    n: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    size: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    seed: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    steps: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt_extend: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    watermark: Option<bool>,
}
pub(super) struct Plan {
    pub input: Input,
    pub parameters: NativeParameters,
    pub format: ImageResponseFormat,
    pub count: usize,
}

impl Plan {
    pub fn parse(request: &OpenAiRequest) -> Result<Self, AdapterError> {
        if !request.uploads.is_empty() {
            return Err(AdapterError::InvalidRequest);
        }
        if request.stream == Some(true) {
            return Err(AdapterError::UnsupportedParameter(
                "DashScope image SSE delivery is not implemented yet",
            ));
        }
        let p: Parameters = serde_json::from_value(
            serde_json::to_value(&request.fields).map_err(|_| AdapterError::InvalidRequest)?,
        )
        .map_err(|_| AdapterError::InvalidRequest)?;
        if p.prompt.trim().is_empty()
            || p.n.is_some_and(|n| !(1..=4).contains(&n))
            || p.dashscope_images.seed.is_some_and(|n| n > i32::MAX as u32)
            || p.dashscope_images.steps == Some(0)
        {
            return Err(AdapterError::InvalidRequest);
        }
        if p.quality.as_deref().is_some_and(|v| v != "auto")
            || p.background.as_deref().is_some_and(|v| v != "auto")
        {
            return Err(AdapterError::UnsupportedParameter(
                "DashScope image-synthesis has no equivalent OpenAI quality/background option",
            ));
        }
        let size = p
            .size
            .filter(|s| s != "auto")
            .map(|s| -> Result<String, AdapterError> {
                let (w, h) = s.split_once('x').ok_or(AdapterError::InvalidRequest)?;
                let w: u32 = w.parse().map_err(|_| AdapterError::InvalidRequest)?;
                let h: u32 = h.parse().map_err(|_| AdapterError::InvalidRequest)?;
                if w == 0 || h == 0 {
                    return Err(AdapterError::InvalidRequest);
                }
                Ok(format!("{w}*{h}"))
            })
            .transpose()?;
        let n = p.n.unwrap_or(1);
        Ok(Self {
            input: Input {
                prompt: p.prompt,
                negative_prompt: p.dashscope_images.negative_prompt,
            },
            parameters: NativeParameters {
                n,
                size,
                seed: p.dashscope_images.seed,
                steps: p.dashscope_images.steps,
                prompt_extend: p.dashscope_images.prompt_extend,
                watermark: p.dashscope_images.watermark,
            },
            format: p.response_format.unwrap_or(ImageResponseFormat::Url),
            count: n as usize,
        })
    }
}

pub(super) fn prepare(
    context: AdapterContext<'_>,
    request: &OpenAiRequest,
) -> Result<UpstreamRequest, AdapterError> {
    AccountOptions::parse(context.account_options)?;
    let plan = Plan::parse(request)?;
    if context.upstream_model.is_empty() {
        return Err(AdapterError::InvalidRequest);
    }
    #[derive(Serialize)]
    struct Native<'a> {
        model: &'a str,
        input: Input,
        parameters: NativeParameters,
    }
    let body = serde_json::to_vec(&Native {
        model: context.upstream_model,
        input: plan.input,
        parameters: plan.parameters,
    })
    .map_err(|_| AdapterError::InvalidRequest)?;
    let mut headers = HeaderMap::new();
    let mut authorization =
        HeaderValue::from_str(&format!("Bearer {}", context.credential.expose()))
            .map_err(|_| AdapterError::InvalidCredential)?;
    authorization.set_sensitive(true);
    headers.insert(AUTHORIZATION, authorization);
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert("x-dashscope-async", HeaderValue::from_static("enable"));
    Ok(UpstreamRequest {
        method: Method::POST,
        path: format!(
            "{}/{SYNTHESIS_PATH}",
            context.base_url.path().trim_end_matches('/')
        ),
        headers,
        body: Bytes::from(body).into(),
    })
}
