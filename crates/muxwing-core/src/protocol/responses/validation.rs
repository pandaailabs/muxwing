//! Validate small controls without materializing input history or media.
use crate::{
    protocol::chat::ReasoningEffort,
    providers::{AdapterError, OpenAiRequest},
};
use serde::de::DeserializeOwned;
use serde_json::Value;

fn optional<T: DeserializeOwned>(
    request: &OpenAiRequest,
    key: &str,
) -> Result<Option<T>, AdapterError> {
    request.fields.get(key).map_or(Ok(None), |value| {
        serde_json::from_str(value.get()).map_err(|_| AdapterError::InvalidRequest)
    })
}

/// Unknown reasoning extensions remain visible to the selected adapter.
pub fn reasoning_effort(
    reasoning: Option<&Value>,
) -> Result<Option<ReasoningEffort>, AdapterError> {
    let Some(reasoning) = reasoning.filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    let fields = reasoning.as_object().ok_or(AdapterError::InvalidRequest)?;
    if fields
        .get("summary")
        .is_some_and(|value| !value.is_null() && !value.is_string())
    {
        return Err(AdapterError::InvalidRequest);
    }
    fields.get("effort").map_or(Ok(None), |value| {
        serde_json::from_value(value.clone()).map_err(|_| AdapterError::InvalidRequest)
    })
}

pub fn validate_common_parameters(request: &OpenAiRequest) -> Result<(), AdapterError> {
    if optional::<i64>(request, "max_output_tokens")?.is_some_and(|n| n < 16) {
        return Err(AdapterError::InvalidRequest);
    }
    let reasoning = optional::<Value>(request, "reasoning")?;
    reasoning_effort(reasoning.as_ref())?;
    optional::<bool>(request, "parallel_tool_calls")?;
    for (key, max) in [("temperature", 2.0), ("top_p", 1.0)] {
        if optional::<f64>(request, key)?.is_some_and(|value| !(0.0..=max).contains(&value)) {
            return Err(AdapterError::InvalidRequest);
        }
    }
    Ok(())
}
