use cairn_models_types::embedding::{EmbeddingCapabilities, EmbeddingWidths};

use crate::interface::embed::{EmbedError, Width};

pub(crate) fn admit(
    capabilities: &EmbeddingCapabilities,
    requested: Width,
) -> Result<Option<u32>, EmbedError> {
    match requested {
        Width::Native => Ok(None),
        Width::Exactly(width) => exactly(capabilities, width),
        Width::Preferred(width) => Ok(exactly(capabilities, width).unwrap_or(None)),
    }
}

fn exactly(capabilities: &EmbeddingCapabilities, width: u32) -> Result<Option<u32>, EmbedError> {
    let Some(native) = capabilities.native_dims else {
        return Err(EmbedError::Unsupported(format!(
            "its native width is not known, so it is only asked for that width, not {width}"
        )));
    };
    if width == native {
        return Ok(None);
    }
    let admitted = match &capabilities.widths {
        EmbeddingWidths::NativeOnly => false,
        EmbeddingWidths::Choices(widths) => widths.contains(&width),
        EmbeddingWidths::UpTo { min } => (*min..=native).contains(&width),
    };
    if admitted {
        return Ok(Some(width));
    }
    let offered = match &capabilities.widths {
        EmbeddingWidths::NativeOnly => format!("only its native {native}"),
        EmbeddingWidths::Choices(widths) => format!(
            "{native} or {}",
            widths
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        ),
        EmbeddingWidths::UpTo { min } => format!("any width from {min} to {native}"),
    };
    Err(EmbedError::Unsupported(format!(
        "it returns {offered}, not {width}"
    )))
}
