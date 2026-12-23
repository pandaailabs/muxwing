//! Provider extensions preserve opaque native parts without putting Google types in core.
use base64::{Engine, engine::general_purpose::STANDARD};
use google_cloud_aiplatform_v1::model::{FunctionCall, Part, part::Data};
use muxwing_core::providers::AdapterError;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ExtraContent {
    google: GoogleExtras,
}
#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct GoogleExtras {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    parts: Vec<Part>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    thought_signature: Option<String>,
}

pub(super) fn encode_parts(parts: Vec<Part>) -> Result<Value, AdapterError> {
    serde_json::to_value(ExtraContent {
        google: GoogleExtras {
            parts,
            ..Default::default()
        },
    })
    .map_err(|_| AdapterError::InvalidResponse)
}

pub(super) fn encode_signature(signature: &[u8]) -> Result<Value, AdapterError> {
    serde_json::to_value(ExtraContent {
        google: GoogleExtras {
            thought_signature: Some(STANDARD.encode(signature)),
            ..Default::default()
        },
    })
    .map_err(|_| AdapterError::InvalidResponse)
}

pub(super) fn restore_parts(
    extension: &Value,
    visible: &[Part],
) -> Result<Vec<Part>, AdapterError> {
    let extension: ExtraContent =
        serde_json::from_value(extension.clone()).map_err(|_| AdapterError::InvalidRequest)?;
    if projection(&extension.google.parts)? != projection(visible)? {
        return Err(AdapterError::InvalidRequest);
    }
    Ok(extension.google.parts)
}

pub(super) fn restore_signature(extension: &Value, part: &mut Part) -> Result<(), AdapterError> {
    let extension: ExtraContent =
        serde_json::from_value(extension.clone()).map_err(|_| AdapterError::InvalidRequest)?;
    if let Some(signature) = extension.google.thought_signature {
        part.thought_signature = STANDARD
            .decode(signature)
            .map_err(|_| AdapterError::InvalidRequest)?
            .into();
    }
    Ok(())
}

#[derive(Default, PartialEq)]
struct VisibleContent {
    text: String,
    calls: Vec<FunctionCall>,
}
fn projection(parts: &[Part]) -> Result<VisibleContent, AdapterError> {
    let mut result = VisibleContent::default();
    for part in parts {
        if part.thought {
            continue;
        }
        match &part.data {
            Some(Data::Text(text)) => result.text.push_str(text),
            Some(Data::FunctionCall(call)) => {
                result.calls.push(
                    FunctionCall::new()
                        .set_name(&call.name)
                        .set_args(call.args.clone().unwrap_or_default()),
                );
            }
            None if !part.thought_signature.is_empty() => {}
            _ => return Err(AdapterError::InvalidRequest),
        }
    }
    Ok(result)
}
