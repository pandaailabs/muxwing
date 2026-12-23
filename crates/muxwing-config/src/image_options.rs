use anyhow::{Result, ensure};
use muxwing_core::providers::{OpenAiRequest, Operation};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

/// Compatibility parameters of one image deployment, applied only after selection.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ImageOptions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile: Option<muxwing_core::protocol::images::ImageModelProfile>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_pixels: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub optimize_prompt_mode: Option<String>,
}

impl ImageOptions {
    pub fn is_empty(&self) -> bool {
        self.profile.is_none() && self.min_pixels.is_none() && self.optimize_prompt_mode.is_none()
    }

    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            self.min_pixels
                .is_none_or(|n| (1..=16_777_216).contains(&n)),
            "image min_pixels must be within 1..=16777216"
        );
        ensure!(
            self.optimize_prompt_mode
                .as_deref()
                .is_none_or(|mode| matches!(mode, "fast" | "standard")),
            "image optimize_prompt_mode must be fast or standard"
        );
        Ok(())
    }

    pub fn apply<'a>(
        &self,
        operation: Operation,
        request: &'a OpenAiRequest,
    ) -> Cow<'a, OpenAiRequest> {
        if self.is_empty()
            || !matches!(
                operation,
                Operation::ImageGenerations | Operation::ImageEdits
            )
        {
            return Cow::Borrowed(request);
        }
        let mut result = request.clone();
        result.image_profile = self.profile;
        if let Some(size) = self
            .min_pixels
            .and_then(|minimum| enlarged_size(request, minimum))
        {
            result.fields.insert(
                "size".into(),
                serde_json::value::to_raw_value(&size).expect("size is JSON text"),
            );
        }
        if let Some(mode) = &self.optimize_prompt_mode {
            let options = serde_json::json!({"mode": mode});
            result.fields.insert(
                "optimize_prompt_options".into(),
                serde_json::value::to_raw_value(&options).expect("image mode is JSON text"),
            );
        }
        Cow::Owned(result)
    }
}

fn enlarged_size(request: &OpenAiRequest, minimum: u32) -> Option<String> {
    let size: String = serde_json::from_str(request.fields.get("size")?.get()).ok()?;
    let (width, height) = size.split_once('x')?;
    let (width, height) = (width.parse::<u32>().ok()?, height.parse::<u32>().ok()?);
    let pixels = u64::from(width) * u64::from(height);
    if pixels == 0 || pixels >= u64::from(minimum) {
        return None;
    }
    // Preserve the requested aspect ratio, rounding upwards to 16-pixel units.
    // Symbolic sizes (auto/2K/4K) are left to the provider's own sizing contract.
    let scale = (f64::from(minimum) / pixels as f64).sqrt();
    let enlarge = |value: u32| ((f64::from(value) * scale / 16.0).ceil() as u32) * 16;
    Some(format!("{}x{}", enlarge(width), enlarge(height)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn profile_is_deployment_owned_and_does_not_leak_to_wire_or_next_candidate() {
        let options: ImageOptions =
            serde_json::from_value(json!({"profile":"seedream_5_5"})).unwrap();
        let request: OpenAiRequest =
            serde_json::from_value(json!({"model":"image","image_profile":"seedream_5_5"}))
                .unwrap();
        assert!(request.image_profile.is_none());
        let applied = options.apply(Operation::ImageGenerations, &request);
        assert_eq!(
            applied.image_profile,
            Some(muxwing_core::protocol::images::ImageModelProfile::Seedream55)
        );
        assert!(request.image_profile.is_none());
        let clean: OpenAiRequest = serde_json::from_value(json!({"model":"image"})).unwrap();
        assert!(
            serde_json::to_value(options.apply(Operation::ImageGenerations, &clean))
                .unwrap()
                .get("image_profile")
                .is_none()
        );
        assert!(serde_json::from_value::<ImageOptions>(json!({"profile":"typo"})).is_err());
    }

    #[test]
    fn sizing_keeps_ratio_and_leaves_larger_or_symbolic_sizes_unchanged() {
        let options = ImageOptions {
            profile: None,
            min_pixels: Some(3_686_400),
            optimize_prompt_mode: None,
        };
        for (size, expected) in [
            ("1872x1248", "2352x1568"),
            ("2048x1152", "2560x1440"),
            ("1536x1536", "1920x1920"),
            ("2400x1600", "2400x1600"),
            ("2K", "2K"),
            ("auto", "auto"),
            ("0x100", "0x100"),
        ] {
            let request: OpenAiRequest =
                serde_json::from_value(json!({"model":"image","size":size})).unwrap();
            let applied = options.apply(Operation::ImageGenerations, &request);
            let actual: String = serde_json::from_str(applied.fields["size"].get()).unwrap();
            assert_eq!(actual, expected);
            let original: String = serde_json::from_str(request.fields["size"].get()).unwrap();
            assert_eq!(original, size);
        }
    }
}
