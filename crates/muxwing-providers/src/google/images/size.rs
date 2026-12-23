use muxwing_core::providers::AdapterError;

/// Translate pixel intent to Google's aspect/size controls, without requiring
/// the provider's eventual output to have those exact dimensions.
pub(super) fn controls(size: &str) -> Result<(String, String), AdapterError> {
    let (width, height) = size.split_once('x').ok_or(AdapterError::InvalidRequest)?;
    let width: u32 = width.parse().map_err(|_| AdapterError::InvalidRequest)?;
    let height: u32 = height.parse().map_err(|_| AdapterError::InvalidRequest)?;
    if width == 0 || height == 0 {
        return Err(AdapterError::InvalidRequest);
    }
    // Preserve existing Java/native pixel presets, including their 2K/4K
    // scaled forms. Those presets are not necessarily exact rational ratios.
    for scale in [1, 2, 4] {
        if width.is_multiple_of(scale)
            && height.is_multiple_of(scale)
            && let Some(aspect) = legacy_aspect(width / scale, height / scale)
        {
            return Ok((aspect.into(), format!("{scale}K")));
        }
    }
    let (mut a, mut b) = (width, height);
    while b != 0 {
        (a, b) = (b, a % b);
    }
    let ratio = (width / a, height / a);
    let aspect = if ratio == (7, 3) {
        "21:9".into()
    } else {
        format!("{}:{}", ratio.0, ratio.1)
    };
    let resolution = width.max(height).div_ceil(1024).next_power_of_two();
    // Model-specific support is decided by Google. Do not reject a dimension
    // merely because it is absent from the legacy preset table.
    Ok((aspect, format!("{resolution}K")))
}

fn legacy_aspect(width: u32, height: u32) -> Option<&'static str> {
    Some(match (width, height) {
        (1024, 1024) => "1:1",
        (832, 1248) | (848, 1264) => "2:3",
        (1248, 832) | (1264, 848) => "3:2",
        (864, 1184) | (896, 1200) => "3:4",
        (1184, 864) | (1200, 896) => "4:3",
        (896, 1152) | (928, 1152) => "4:5",
        (1152, 896) | (1152, 928) => "5:4",
        (768, 1344) | (768, 1376) => "9:16",
        (1344, 768) | (1376, 768) => "16:9",
        (1536, 672) | (1584, 672) => "21:9",
        _ => return None,
    })
}
