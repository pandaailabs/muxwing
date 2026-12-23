use super::{ImageInput, ImageMimeTypes, probe, validate_url};
use bytes::{Bytes, BytesMut};
use muxwing_core::providers::{AdapterError, UpstreamRequest};
use serde::Deserialize;
use std::{
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Options {
    pub http: Transport,
    pub max_bytes: usize,
    pub download_timeout_ms: u64,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Transport {
    #[default]
    Auto,
    Inline,
    Url,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            http: Transport::Auto,
            max_bytes: 20 * 1024 * 1024,
            download_timeout_ms: 10000,
        }
    }
}

impl Options {
    pub fn validate(&self) -> Result<(), &'static str> {
        if !(1024..=20 * 1024 * 1024).contains(&self.max_bytes)
            || !(1..=30000).contains(&self.download_timeout_ms)
        {
            return Err("invalid Google image input byte or download limit");
        }
        Ok(())
    }

    fn inline(&self, url: &url::Url) -> bool {
        match self.http {
            Transport::Inline => true,
            Transport::Url => false,
            // Includes signed object URLs and URL wrappers (for example a proxy's u= parameter).
            // Do not decode/re-sign/strip the query; fetch the exact URL supplied by the caller.
            Transport::Auto => url.query().is_some_and(|query| !query.is_empty()),
        }
    }
}

pub struct ResolvedImages {
    pub images: ImageMimeTypes,
    permit: Option<Arc<OwnedSemaphorePermit>>,
}

impl ResolvedImages {
    pub fn body(&self, body: Vec<u8>) -> Result<Bytes, AdapterError> {
        if self.permit.is_some() && body.len() > 32 * 1024 * 1024 {
            return Err(AdapterError::UnsupportedParameter(
                "Google inline image request exceeds transport budget",
            ));
        }
        Ok(match self.permit.clone() {
            Some(permit) => Bytes::from_owner(OwnedBody {
                bytes: body,
                _permit: permit,
            }),
            None => body.into(),
        })
    }

    pub fn retain(self, mut request: UpstreamRequest) -> Result<UpstreamRequest, AdapterError> {
        let muxwing_core::providers::UpstreamBody::Bytes(bytes) = request.body else {
            return Err(AdapterError::InvalidRequest);
        };
        if self.permit.is_some() && bytes.len() > 32 * 1024 * 1024 {
            return Err(AdapterError::UnsupportedParameter(
                "Google inline image request exceeds transport budget",
            ));
        }
        request.body = match self.permit {
            Some(permit) => Bytes::from_owner(OwnedBody {
                bytes,
                _permit: permit,
            })
            .into(),
            None => bytes.into(),
        };
        Ok(request)
    }
}

struct OwnedBody<T: AsRef<[u8]>> {
    bytes: T,
    _permit: Arc<OwnedSemaphorePermit>,
}
impl<T: AsRef<[u8]>> AsRef<[u8]> for OwnedBody<T> {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

pub(super) async fn resolve(
    client: &reqwest::Client,
    urls: &[String],
    deadline: Instant,
    options: &Options,
) -> Result<ResolvedImages, AdapterError> {
    let deadline =
        deadline.min(Instant::now() + Duration::from_millis(options.download_timeout_ms));
    tokio::time::timeout_at(deadline.into(), async {
        let urls = urls
            .iter()
            .map(|raw| validate_url(raw).map(|url| (raw, url)))
            .collect::<Result<Vec<_>, _>>()?;
        let needs_inline = urls.iter().any(|(_, url)| options.inline(url));
        static SLOTS: OnceLock<Arc<Semaphore>> = OnceLock::new();
        let permit = if needs_inline {
            Some(Arc::new(
                SLOTS
                    .get_or_init(|| Arc::new(Semaphore::new(2)))
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| AdapterError::UpstreamUnavailable)?,
            ))
        } else {
            None
        };
        let mut images = ImageMimeTypes::new();
        let mut remaining = options.max_bytes;
        for (raw, url) in urls {
            if images.contains_key(raw) {
                continue;
            }
            let image = if options.inline(&url) {
                let bytes = download(client, url, remaining).await?;
                remaining -= bytes.len();
                let mime =
                    if bytes.get(4..8) == Some(b"ftyp") && heic_rs::ftyp::parse(&bytes).is_ok() {
                        "image/heif"
                    } else {
                        image::guess_format(&bytes)
                            .map_err(|_| AdapterError::InvalidRequest)?
                            .to_mime_type()
                    };
                if !super::super::content::IMAGE_MIME_TYPES.contains(&mime) {
                    return Err(AdapterError::InvalidRequest);
                }
                ImageInput {
                    mime: mime.into(),
                    bytes: Some(bytes),
                }
            } else {
                ImageInput {
                    mime: probe(client, url).await?,
                    bytes: None,
                }
            };
            images.insert(raw.clone(), image);
        }
        Ok(ResolvedImages { images, permit })
    })
    .await
    .map_err(|_| AdapterError::UpstreamUnavailable)?
}

async fn download(
    client: &reqwest::Client,
    url: url::Url,
    limit: usize,
) -> Result<Bytes, AdapterError> {
    // Client has public-only DNS, no redirects, proxy, cookies or provider Authorization.
    let mut response = client
        .get(url)
        .header(reqwest::header::ACCEPT_ENCODING, "identity")
        .send()
        .await
        .map_err(|_| AdapterError::UpstreamUnavailable)?;
    if !response.status().is_success() || response.status() == reqwest::StatusCode::PARTIAL_CONTENT
    {
        return Err(AdapterError::UpstreamUnavailable);
    }
    if response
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
        if chunk.len() > limit.saturating_sub(bytes.len()) {
            return Err(too_large());
        }
        bytes.extend_from_slice(&chunk);
    }
    if bytes.is_empty() {
        return Err(AdapterError::InvalidRequest);
    }
    Ok(bytes.freeze())
}

fn too_large() -> AdapterError {
    AdapterError::UnsupportedParameter(
        "Google inline images exceed transport budget; try another deployment",
    )
}

#[cfg(test)]
mod tests;
