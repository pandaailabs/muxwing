//! Shared HEIF bounds for image edits and chat image inputs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    Invalid,
    TooLarge,
}

pub fn heic_dimensions(bytes: &[u8], limit: u32) -> Result<(u32, u32, usize), DecodeError> {
    let context = heic_rs::context::Context::open(bytes).map_err(|_| DecodeError::Invalid)?;
    for item in &context.meta.items {
        let properties = context.props(item.id).map_err(|_| DecodeError::Invalid)?;
        if let Some(size) = properties.ispe {
            check_pixels(size.width, size.height, limit)?;
        }
        if let Some(codec) = properties.hvcc {
            let info =
                heic_rs::hevc::probe(&codec.parameter_sets()).map_err(|_| DecodeError::Invalid)?;
            check_pixels(info.width, info.height, limit)?;
        }
    }
    let info = heic_rs::probe(bytes).map_err(|_| DecodeError::Invalid)?;
    let coded = info.grid.map_or(
        u64::from(info.coded_width) * u64::from(info.coded_height),
        |g| {
            [g.rows, g.columns, g.tile_width, g.tile_height]
                .into_iter()
                .fold(1_u64, |n, v| n.saturating_mul(u64::from(v)))
        },
    );
    let pixels = coded.max(u64::from(info.width) * u64::from(info.height));
    if info.width == 0 || info.height == 0 || pixels > u64::from(limit) {
        return Err(too_large());
    }
    Ok((info.width, info.height, pixels as usize))
}
fn check_pixels(w: u32, h: u32, limit: u32) -> Result<(), DecodeError> {
    if w == 0 || h == 0 || u64::from(w) * u64::from(h) > u64::from(limit) {
        return Err(too_large());
    }
    Ok(())
}
fn too_large() -> DecodeError {
    DecodeError::TooLarge
}
