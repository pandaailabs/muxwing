//! Request-scoped cloud image processing. This layer never downloads or decodes images.
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use url::Url;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ImageFormat {
    #[default]
    Preserve,
    /// Use WebP rather than browser Accept negotiation: model fetchers may accept AVIF
    /// even when the model cannot decode it. WebP preserves an existing alpha channel.
    Auto,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ImageProcessingOptions {
    pub max_long_edge: Option<u16>,
    pub quality: Option<u8>,
    pub format: ImageFormat,
}

impl ImageProcessingOptions {
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.max_long_edge.is_some_and(|v| !(1..=4096).contains(&v)) {
            return Err("max_long_edge must be an integer in 1..=4096");
        }
        if self.quality.is_some_and(|v| !(1..=100).contains(&v)) {
            return Err("quality must be an integer in 1..=100");
        }
        if self.max_long_edge.is_none()
            && self.quality.is_none()
            && self.format == ImageFormat::Preserve
        {
            return Err("Specify max_long_edge, quality or format=auto");
        }
        Ok(())
    }

    fn oss_process(&self) -> String {
        let mut value = String::from("image");
        if let Some(edge) = self.max_long_edge {
            value.push_str(&format!("/resize,m_lfit,w_{edge},h_{edge},limit_1"));
        }
        if self.format == ImageFormat::Auto {
            value.push_str("/format,webp");
        }
        if let Some(quality) = self.quality {
            value.push_str(&format!("/quality,Q_{quality}"));
        }
        value
    }
}

/// Domain mappings are server-owned and hot-reloaded; they do not enable processing
/// for requests that omit muxwing.image_processing. Native OSS hosts need no mapping.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ImageProcessingConfig {
    pub origins: BTreeMap<String, ImageOrigin>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ImageOrigin {
    Oss,
}

impl ImageProcessingConfig {
    pub fn is_empty(&self) -> bool {
        self.origins.is_empty()
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        if self.origins.len() > 128 {
            return Err("image_processing supports at most 128 origin domains");
        }
        for host in self.origins.keys() {
            let url = Url::parse(&format!("https://{host}/"))
                .map_err(|_| "image_processing origins must be exact lowercase domain names")?;
            if host.is_empty()
                || host.ends_with('.')
                || host.contains('*')
                || url.host_str() != Some(host.as_str())
                || !matches!(url.host(), Some(url::Host::Domain(_)))
                || url.port().is_some()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.path() != "/"
                || url.query().is_some()
                || url.fragment().is_some()
            {
                return Err("image_processing origins must be exact lowercase domain names");
            }
        }
        Ok(())
    }

    /// None means preserve the caller's original string byte-for-byte. In particular,
    /// do not canonicalize unknown hosts, credentials, signatures or existing styles.
    pub fn rewrite(&self, original: &str, options: &ImageProcessingOptions) -> Option<String> {
        let url = Url::parse(original).ok()?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || url.port().is_some()
        {
            return None;
        }
        let host = url.host_str()?;
        if !native_oss_host(host) && !self.origins.contains_key(host) {
            return None;
        }
        // Only unsigned, unprocessed references are rewritten. Re-signing an arbitrary
        // caller URL using the gateway's storage identity could grant unintended access.
        if url.query_pairs().any(|(key, _)| protected_query(&key)) {
            return None;
        }
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("x-oss-process", &options.oss_process())
            .finish();
        let separator = if url.query().is_some() {
            if original.ends_with('?') || original.ends_with('&') {
                ""
            } else {
                "&"
            }
        } else {
            "?"
        };
        Some(format!("{original}{separator}{query}"))
    }
}

fn native_oss_host(host: &str) -> bool {
    let Some(prefix) = host.strip_suffix(".aliyuncs.com") else {
        return false;
    };
    let Some((bucket, endpoint)) = prefix.split_once('.') else {
        return false;
    };
    !bucket.is_empty()
        && endpoint.starts_with("oss-")
        && endpoint.len() > 4
        && endpoint
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn protected_query(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    key == "x-oss-process"
        || key.starts_with("x-oss-")
        || key.starts_with("x-amz-")
        || key.contains("signature")
        || key.contains("token")
        || matches!(
            key.as_str(),
            "ossaccesskeyid" | "sig" | "expires" | "exp" | "auth_key" | "auth"
        )
}
