//! Capabilities of Seedream 5.5, explicitly bound to deployments using opaque EP IDs.
use super::field;
use muxwing_core::{
    protocol::images::ImageModelProfile,
    providers::{AdapterError, OpenAiRequest},
};
use serde::Deserialize;
use std::borrow::Cow;

pub(super) fn enabled(model: &str, request: &OpenAiRequest) -> bool {
    request.image_profile == Some(ImageModelProfile::Seedream55)
        || model.starts_with("dola-seedream-5-5-")
        || model.starts_with("doubao-seedream-5-5-")
}

pub(super) fn references(request: &OpenAiRequest) -> Result<Vec<Cow<'_, str>>, AdapterError> {
    if request.fields.contains_key("image") && request.fields.contains_key("images") {
        return Err(AdapterError::InvalidRequest);
    }
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Images<'a> {
        One(#[serde(borrow)] Cow<'a, str>),
        Many(#[serde(borrow)] Vec<Cow<'a, str>>),
    }
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Reference<'a> {
        #[serde(borrow)]
        image_url: Cow<'a, str>,
    }
    let urls = if let Some(value) = request.fields.get("images") {
        serde_json::from_str::<Vec<Reference>>(value.get())
            .map_err(|_| AdapterError::InvalidRequest)?
            .into_iter()
            .map(|r| r.image_url)
            .collect()
    } else if let Some(value) = request.fields.get("image") {
        match serde_json::from_str(value.get()).map_err(|_| AdapterError::InvalidRequest)? {
            Images::One(url) => vec![url],
            Images::Many(urls) => urls,
        }
    } else {
        Vec::new()
    };
    for value in &urls {
        if let Some(data) = value.strip_prefix("data:") {
            let (head, body) = data.split_once(',').ok_or(AdapterError::InvalidRequest)?;
            if !head.starts_with("image/") || !head.ends_with(";base64") || body.is_empty() {
                return Err(AdapterError::InvalidRequest);
            }
        } else {
            let url = url::Url::parse(value).map_err(|_| AdapterError::InvalidRequest)?;
            if !matches!(url.scheme(), "http" | "https")
                || !url.username().is_empty()
                || url.password().is_some()
            {
                return Err(AdapterError::InvalidRequest);
            }
        }
    }
    Ok(urls)
}

pub(super) fn validate(request: &OpenAiRequest) -> Result<(), AdapterError> {
    for name in request.fields.keys() {
        if !matches!(
            name.as_str(),
            "prompt"
                | "n"
                | "size"
                | "response_format"
                | "watermark"
                | "image"
                | "images"
                | "quality"
                | "background"
                | "output_format"
                | "optimize_prompt_options"
        ) {
            return Err(AdapterError::UnsupportedParameter(
                "This parameter is not supported by the Seedream 5.5 image adapter",
            ));
        }
    }
    let background = field::<String>(request, "background")?;
    if background
        .as_deref()
        .is_some_and(|v| !matches!(v, "auto" | "transparent" | "opaque"))
    {
        return Err(AdapterError::InvalidRequest);
    }
    let format = field::<String>(request, "output_format")?;
    if format
        .as_deref()
        .is_some_and(|v| !matches!(v, "png" | "jpeg"))
    {
        return Err(AdapterError::UnsupportedParameter(
            "Seedream 5.5 outputs PNG or JPEG",
        ));
    }
    if background.as_deref() == Some("transparent") && format.as_deref() == Some("jpeg") {
        return Err(AdapterError::UnsupportedParameter(
            "Transparent Seedream images require PNG output",
        ));
    }
    if let Some(options) = field::<serde_json::Value>(request, "optimize_prompt_options")?
        && options.as_object().is_none_or(|v| {
            v.len() != 1 || v.get("mode").and_then(|v| v.as_str()) != Some("standard")
        })
    {
        return Err(AdapterError::UnsupportedParameter(
            "Seedream 5.5 supports only standard prompt optimization",
        ));
    }
    if let Some(files) = request.uploads.images() {
        if files.images.is_empty()
            || request.fields.contains_key("image")
            || request.fields.contains_key("images")
        {
            return Err(AdapterError::InvalidRequest);
        }
        if files.mask.is_some() {
            return Err(AdapterError::UnsupportedParameter(
                "Seedream 5.5 does not support pixel-mask editing",
            ));
        }
        if files.images.len() > 10 || files.images.iter().any(|b| b.len() > 30 * 1024 * 1024) {
            return Err(AdapterError::UnsupportedParameter(
                "Seedream 5.5 accepts at most 10 references of at most 30 MiB each",
            ));
        }
    } else {
        let refs = references(request)?;
        if refs.len() > 10 {
            return Err(AdapterError::UnsupportedParameter(
                "Seedream 5.5 accepts at most 10 reference images",
            ));
        }
        if (request.fields.contains_key("image") || request.fields.contains_key("images"))
            && refs.is_empty()
        {
            return Err(AdapterError::InvalidRequest);
        }
    }
    Ok(())
}
