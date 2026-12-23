use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;

/// Native options arrive as JSON from configuration or scalar strings from SDK multipart.
pub(crate) fn optional_scalar<'de, D: serde::Deserializer<'de>, T: DeserializeOwned>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    match Value::deserialize(deserializer)? {
        Value::Null => Ok(None),
        Value::String(value) => serde_json::from_str(&value),
        value => serde_json::from_value(value),
    }
    .map_err(serde::de::Error::custom)
}
