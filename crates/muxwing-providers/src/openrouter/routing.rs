//! Muxwing owns failover and its deadline; an upstream router gets one attempt.
use crate::compatible::CompatibleAdapter;
use muxwing_core::providers::{
    AdapterContext, AdapterError, OpenAiRequest, Operation, UpstreamRequest,
};
use serde_json::value::RawValue;
use std::collections::BTreeMap;

fn provider(request: &OpenAiRequest) -> Result<BTreeMap<String, Box<RawValue>>, AdapterError> {
    for field in ["models", "route"] {
        if request.fields.get(field).is_some_and(|v| v.get() != "null") {
            return Err(AdapterError::UnsupportedParameter(
                "nested OpenRouter model routing is not supported",
            ));
        }
    }
    let mut options: BTreeMap<String, Box<RawValue>> = match request.fields.get("provider") {
        None => BTreeMap::new(),
        Some(raw) if raw.get() == "null" => BTreeMap::new(),
        Some(raw) => serde_json::from_str(raw.get()).map_err(|_| AdapterError::InvalidRequest)?,
    };
    if let Some(raw) = options.get("allow_fallbacks") {
        match serde_json::from_str::<bool>(raw.get()) {
            Ok(false) => {}
            Ok(true) => {
                return Err(AdapterError::UnsupportedParameter(
                    "OpenRouter fallback is managed by muxwing",
                ));
            }
            Err(_) => return Err(AdapterError::InvalidRequest),
        }
    }
    options.insert(
        "allow_fallbacks".into(),
        serde_json::value::to_raw_value(&false).map_err(|_| AdapterError::InvalidRequest)?,
    );
    Ok(options)
}

pub(super) fn validate(request: &OpenAiRequest) -> Result<(), AdapterError> {
    provider(request).map(|_| ())
}

pub(super) fn prepare(
    operation: Operation,
    context: AdapterContext<'_>,
    request: &OpenAiRequest,
) -> Result<UpstreamRequest, AdapterError> {
    prepare_mapped(operation, context, request, &Default::default())
}

pub(super) fn prepare_mapped(
    operation: Operation,
    context: AdapterContext<'_>,
    request: &OpenAiRequest,
    mapping: &muxwing_core::providers::ChatParameterMapping,
) -> Result<UpstreamRequest, AdapterError> {
    let options = serde_json::value::to_raw_value(&provider(request)?)
        .map_err(|_| AdapterError::InvalidRequest)?;
    let mut fields = if operation == Operation::Chat {
        mapping.fields(request)?
    } else {
        request
            .fields
            .iter()
            .map(|(k, v)| (k.as_str(), std::borrow::Cow::Borrowed(v.as_ref())))
            .collect()
    };
    if operation == Operation::Chat
        && context
            .upstream_model
            .strip_prefix("x-ai/grok-")
            .is_some_and(|suffix| !suffix.is_empty())
        && let Some(format) = fields
            .get("response_format")
            .and_then(|v| grok_response_format(v))
    {
        fields.insert("response_format", std::borrow::Cow::Owned(format));
    }
    fields.insert("provider", std::borrow::Cow::Owned(options));
    CompatibleAdapter::new(operation).prepare_fields(context, request, fields)
}

// Grok can reject a bare root anyOf even when each alternative describes an
// object. Give it the field types without lifting branch-specific constraints.
// Keep the original anyOf as raw JSON (including numeric bounds and enums).
fn grok_response_format(raw: &RawValue) -> Option<Box<RawValue>> {
    use serde_json::{Value, value::to_raw_value};
    type Fields<'a> = BTreeMap<&'a str, &'a RawValue>;

    let mut format: Fields<'_> = serde_json::from_str(raw.get()).ok()?;
    if format.get("type")?.get() != r#""json_schema""# {
        return None;
    }
    let mut definition: Fields<'_> = serde_json::from_str(format.get("json_schema")?.get()).ok()?;
    if definition.get("strict").is_some_and(|v| v.get() != "false") {
        return None;
    }
    let mut root: Fields<'_> = serde_json::from_str(definition.get("schema")?.get()).ok()?;
    if root
        .keys()
        .any(|k| !matches!(*k, "anyOf" | "type" | "title" | "description"))
        || root.get("type").is_some_and(|v| v.get() != r#""object""#)
    {
        return None;
    }

    let branches: Vec<Value> = serde_json::from_str(root.get("anyOf")?.get()).ok()?;
    let mut properties = BTreeMap::new();
    for branch in &branches {
        // With open objects another branch could accept this field with a
        // different type. In that case adding a root type would narrow it.
        if branch.get("type")? != "object"
            || branch.get("additionalProperties")? != false
            || branch.get("patternProperties").is_some()
        {
            return None;
        }
        for (name, field) in branch.get("properties")?.as_object()? {
            let kind = field.get("type")?.as_str()?;
            if properties.insert(name, kind).is_some_and(|old| old != kind) {
                return None;
            }
        }
    }
    if properties.is_empty() {
        return None;
    }
    let hints: BTreeMap<_, _> = properties
        .into_iter()
        .map(|(name, kind)| (name, BTreeMap::from([("type", kind)])))
        .collect();
    let kind = to_raw_value(&"object").ok()?;
    let hints = to_raw_value(&hints).ok()?;
    root.insert("type", &kind);
    root.insert("properties", &hints);
    let schema = to_raw_value(&root).ok()?;
    definition.insert("schema", &schema);
    let json_schema = to_raw_value(&definition).ok()?;
    format.insert("json_schema", &json_schema);
    to_raw_value(&format).ok()
}

#[cfg(test)]
mod tests {
    use super::grok_response_format;
    use serde_json::{Value, json, value::to_raw_value};

    #[test]
    fn grok_keeps_existing_and_ambiguous_schemas_unchanged() {
        let closed = json!({"type":"object","additionalProperties":false,
            "properties":{"key":{"type":"string"}}});
        let mut conflict = closed.clone();
        conflict["properties"]["key"]["type"] = json!("integer");
        for schema in [
            json!({"anyOf":[closed, conflict]}),
            json!({"anyOf":[closed, {"type":"null"}]}),
            json!({"anyOf":[closed, {"type":"object","properties":{}}]}),
            json!({"anyOf":[closed, {"type":"object","properties":{},
                "additionalProperties":false,"patternProperties":{"^k":{"type":"number"}}}]}),
            json!({"type":"object","properties":{},"anyOf":[closed]}),
            json!({"additionalProperties":false,"anyOf":[closed]}),
            json!({"type":"object","properties":{"nested":{"anyOf":[closed]}}}),
            json!({"anyOf":[]}),
        ] {
            let format =
                json!({"type":"json_schema","json_schema":{"name":"result","schema":schema}});
            assert!(
                grok_response_format(&to_raw_value(&format).unwrap()).is_none(),
                "{schema}"
            );
        }
        let strict = json!({"type":"json_schema","json_schema":{"name":"result",
            "strict":true,"schema":{"anyOf":[closed]}}});
        for format in [
            strict,
            json!({"type":"json_object"}),
            json!({"type":"text"}),
        ] {
            assert!(grok_response_format(&to_raw_value(&format).unwrap()).is_none());
        }
    }

    #[test]
    fn grok_preserves_raw_constraints_and_only_adds_redundant_types_once() {
        let raw = r#"{"type":"json_schema","json_schema":{"name":"value","schema":{"type":"object",
            "anyOf":[{"type":"object","properties":{"n":{"type":"number","minimum":0.123456789123456789}},
            "additionalProperties":false}]}}}"#;
        let adapted = grok_response_format(serde_json::from_str(raw).unwrap()).unwrap();
        let body: Value = serde_json::from_str(adapted.get()).unwrap();
        assert_eq!(
            body["json_schema"]["schema"]["properties"],
            json!({"n":{"type":"number"}})
        );
        assert!(adapted.get().contains("0.123456789123456789"));
        assert!(grok_response_format(&adapted).is_none());
    }
}
