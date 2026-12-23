//! Validate common controls without copying messages, schemas or image data.
use super::ReasoningEffort;
use crate::providers::{AdapterError, OpenAiRequest};
use serde::de::DeserializeOwned;

fn optional<T: DeserializeOwned>(
    request: &OpenAiRequest,
    key: &str,
) -> Result<Option<T>, AdapterError> {
    request.fields.get(key).map_or(Ok(None), |value| {
        serde_json::from_str(value.get()).map_err(|_| AdapterError::InvalidRequest)
    })
}

/// Unknown extensions remain lossless. A malformed common parameter is a
/// request error, independent of which provider happens to be selected first.
pub fn validate_common_parameters(request: &OpenAiRequest) -> Result<(), AdapterError> {
    let max_tokens = optional::<i64>(request, "max_tokens")?;
    let max_completion_tokens = optional::<i64>(request, "max_completion_tokens")?;
    if (max_tokens.is_some() && max_completion_tokens.is_some())
        || max_tokens.is_some_and(|n| n <= 0)
        || max_completion_tokens.is_some_and(|n| n <= 0)
        || optional::<i64>(request, "n")?.is_some_and(|n| n <= 0)
    {
        return Err(AdapterError::InvalidRequest);
    }
    optional::<ReasoningEffort>(request, "reasoning_effort")?;
    optional::<bool>(request, "parallel_tool_calls")?;
    for (key, min, max) in [
        ("temperature", 0.0, 2.0),
        ("top_p", 0.0, 1.0),
        ("presence_penalty", -2.0, 2.0),
        ("frequency_penalty", -2.0, 2.0),
    ] {
        if optional::<f64>(request, key)?.is_some_and(|value| !(min..=max).contains(&value)) {
            return Err(AdapterError::InvalidRequest);
        }
    }
    Ok(())
}
