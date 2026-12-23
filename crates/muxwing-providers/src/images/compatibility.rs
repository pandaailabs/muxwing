//! Optional request compatibility for OpenAI image endpoints, configured per account.
//! With no options the standard adapter remains lossless and synchronous.
use super::CompatibleImageAdapter;
use bytes::Bytes;
use muxwing_core::{
    protocol::{images::ImageUploads, uploads::RequestUploads},
    providers::{
        AdapterError, AttemptPreparation, OpenAiRequest, Operation, PreparationContext,
        PreparedAttempt, ProviderAdapter, ProviderOptions,
    },
};
use ring::rand::{SecureRandom, SystemRandom};
use serde::Deserialize;
use std::sync::OnceLock;
use url::Url;

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Options {
    pub reference_mode: Option<ReferenceMode>,
    pub reference_origins: Vec<Url>,
    pub download_timeout_ms: u64,
    pub max_reference_bytes: usize,
    pub max_reference_pixels: u32,
    pub max_references: usize,
    pub allow_mask: bool,
    pub max_images: Option<u32>,
    pub sizes: Vec<String>,
    pub default_size: Option<String>,
    /// Supply a fresh seed when the client omits it or sends null.
    /// Opt in only for upstreams that accept the seed extension.
    pub random_seed: bool,
    pub drop_fields: Vec<String>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ReferenceMode {
    MultipartPng,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            reference_mode: None,
            reference_origins: Vec::new(),
            download_timeout_ms: 5000,
            max_reference_bytes: 16 * 1024 * 1024,
            max_reference_pixels: 16_777_216,
            max_references: 16,
            allow_mask: true,
            max_images: None,
            sizes: Vec::new(),
            default_size: None,
            random_seed: false,
            drop_fields: Vec::new(),
        }
    }
}

impl Options {
    pub fn parse(options: &ProviderOptions) -> Result<Option<Self>, AdapterError> {
        if options.is_empty() {
            return Ok(None);
        }
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Account {
            images: Option<Options>,
            #[serde(rename = "image_inputs")]
            _image_inputs: Option<crate::compatible::vision::Options>,
        }
        let account: Account = serde_json::from_value(options.clone().into())
            .map_err(|_| AdapterError::InvalidRequest)?;
        let Some(result) = account.images else {
            return Ok(None);
        };
        if result.reference_mode.is_none()
            || !(1..=30_000).contains(&result.download_timeout_ms)
            || !(1..=16_777_216).contains(&result.max_reference_bytes)
            || !(1..=16_777_216).contains(&result.max_reference_pixels)
            || !(1..=16).contains(&result.max_references)
            || result.max_images == Some(0)
            || result.reference_origins.len() > 32
            || result.reference_origins.iter().any(|u| {
                !matches!(u.scheme(), "https" | "http")
                    || u.host_str().is_none()
                    || !u.username().is_empty()
                    || u.password().is_some()
                    || !matches!(u.path(), "" | "/")
                    || u.query().is_some()
                    || u.fragment().is_some()
            })
            || result.sizes.len() > 32
            || result.sizes.iter().any(|s| s.is_empty() || s.len() > 64)
            || result.default_size.as_ref().is_some_and(|s| {
                s.is_empty()
                    || s.len() > 64
                    || (!result.sizes.is_empty() && !result.sizes.contains(s))
            })
            || result.drop_fields.len() > 32
            || (result.random_seed && result.drop_fields.iter().any(|s| s == "seed"))
            || result.drop_fields.iter().any(|s| {
                s.is_empty()
                    || s.len() > 64
                    || !s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
                    || matches!(
                        s.as_str(),
                        "model"
                            | "prompt"
                            | "image"
                            | "images"
                            | "n"
                            | "size"
                            | "response_format"
                            | "mask"
                    )
            })
        {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(Some(result))
    }
}

pub(super) enum Reference {
    Url(Url),
    Upload(Bytes),
}
pub(super) struct Plan {
    pub request: OpenAiRequest,
    pub references: Vec<Reference>,
    mask: Option<Bytes>,
}

impl Plan {
    pub fn parse(request: &OpenAiRequest, options: &Options) -> Result<Self, AdapterError> {
        if request.uploads.audio().is_some() || request.stream == Some(true) {
            return Err(AdapterError::InvalidRequest);
        }
        let prompt: String = request
            .fields
            .get("prompt")
            .and_then(|v| serde_json::from_str(v.get()).ok())
            .ok_or(AdapterError::InvalidRequest)?;
        if prompt.trim().is_empty() {
            return Err(AdapterError::InvalidRequest);
        }
        let mut request = request.clone();
        for field in &options.drop_fields {
            request.fields.remove(field);
        }
        if options.random_seed
            && request
                .fields
                .get("seed")
                .is_none_or(|v| v.get().trim() == "null")
        {
            let mut bytes = [0_u8; 4];
            SystemRandom::new()
                .fill(&mut bytes)
                .map_err(|_| AdapterError::UpstreamUnavailable)?;
            // Stay within the nonnegative signed 32-bit range accepted by image APIs.
            let seed = u32::from_le_bytes(bytes) & i32::MAX as u32;
            request.fields.insert(
                "seed".into(),
                serde_json::value::to_raw_value(&seed).map_err(|_| AdapterError::InvalidRequest)?,
            );
        }
        if !request.fields.contains_key("size")
            && let Some(size) = &options.default_size
        {
            request.fields.insert(
                "size".into(),
                serde_json::value::to_raw_value(size).map_err(|_| AdapterError::InvalidRequest)?,
            );
        }
        if !options.sizes.is_empty()
            && let Some(raw) = request.fields.get("size")
        {
            let size: String =
                serde_json::from_str(raw.get()).map_err(|_| AdapterError::InvalidRequest)?;
            if !options.sizes.contains(&size) {
                return Err(AdapterError::InvalidRequest);
            }
        }
        let n: u32 = request
            .fields
            .get("n")
            .map(|v| serde_json::from_str(v.get()))
            .transpose()
            .map_err(|_| AdapterError::InvalidRequest)?
            .unwrap_or(1);
        if n == 0 || options.max_images.is_some_and(|maximum| n > maximum) {
            return Err(AdapterError::InvalidRequest);
        }
        let (references, mask) = if let Some(upload) = request.uploads.images() {
            if request.fields.contains_key("image")
                || request.fields.contains_key("images")
                || (!options.allow_mask && upload.mask.is_some())
            {
                return Err(AdapterError::InvalidRequest);
            }
            (
                upload
                    .images
                    .iter()
                    .cloned()
                    .map(Reference::Upload)
                    .collect(),
                upload.mask.clone(),
            )
        } else {
            if !options.allow_mask && request.fields.contains_key("mask") {
                return Err(AdapterError::UnsupportedParameter("mask"));
            }
            #[derive(Deserialize)]
            #[serde(untagged)]
            enum Input {
                One(String),
                Many(Vec<String>),
            }
            let urls = if let Some(raw) = request.fields.remove("image") {
                if request.fields.contains_key("images") {
                    return Err(AdapterError::InvalidRequest);
                }
                let urls = match serde_json::from_str::<Input>(raw.get())
                    .map_err(|_| AdapterError::InvalidRequest)?
                {
                    Input::One(u) => vec![u],
                    Input::Many(u) => u,
                };
                if urls.is_empty() {
                    return Err(AdapterError::InvalidRequest);
                }
                urls
            } else if let Some(raw) = request.fields.remove("images") {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Image {
                    image_url: String,
                }
                serde_json::from_str::<Vec<Image>>(raw.get())
                    .map_err(|_| AdapterError::InvalidRequest)?
                    .into_iter()
                    .map(|i| i.image_url)
                    .collect()
            } else {
                Vec::new()
            };
            let mut references = Vec::new();
            for url in urls {
                let url = Url::parse(&url).map_err(|_| AdapterError::InvalidRequest)?;
                if !url.username().is_empty()
                    || url.password().is_some()
                    || url.fragment().is_some()
                    || !options
                        .reference_origins
                        .iter()
                        .any(|origin| origin.origin() == url.origin())
                {
                    return Err(AdapterError::InvalidRequest);
                }
                references.push(Reference::Url(url));
            }
            (references, None)
        };
        if references.len() > options.max_references {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(Self {
            request,
            references,
            mask,
        })
    }
}

#[derive(Default)]
pub(super) struct Preparation {
    client: OnceLock<reqwest::Client>,
}

impl Preparation {
    fn client(&self) -> Result<reqwest::Client, AdapterError> {
        if let Some(client) = self.client.get() {
            return Ok(client.clone());
        }
        let client = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()
            .map_err(|_| AdapterError::UpstreamUnavailable)?;
        let _ = self.client.set(client.clone());
        Ok(self.client.get().cloned().unwrap_or(client))
    }
    pub fn prepare<'a>(
        &'a self,
        context: PreparationContext<'a>,
        request: &'a OpenAiRequest,
        operation: Operation,
        options: Options,
    ) -> AttemptPreparation<'a> {
        AttemptPreparation::Deferred(Box::pin(async move {
            let mut plan = Plan::parse(request, &options)?;
            let mut operation = operation;
            if !plan.references.is_empty() {
                let mut images = Vec::new();
                let mut remaining = options.max_reference_bytes;
                for reference in &plan.references {
                    let mut bounded = options.clone();
                    bounded.max_reference_bytes = remaining;
                    let png = super::reference::prepare(
                        self.client()?,
                        reference,
                        &bounded,
                        context.deadline,
                    )
                    .await?;
                    remaining = remaining
                        .checked_sub(png.len())
                        .ok_or(AdapterError::InvalidRequest)?;
                    images.push(png);
                }
                plan.request.uploads = RequestUploads::Images(ImageUploads {
                    images,
                    mask: plan.mask,
                });
                operation = Operation::ImageEdits;
            }
            let adapter = match operation {
                Operation::ImageEdits => CompatibleImageAdapter::edit(),
                _ => CompatibleImageAdapter::generation(),
            };
            Ok(PreparedAttempt {
                request: adapter.prepare_standard(context.adapter, &plan.request)?,
                decoder: adapter.response_decoder(&plan.request, context.max_event_bytes),
            })
        }))
    }
}
