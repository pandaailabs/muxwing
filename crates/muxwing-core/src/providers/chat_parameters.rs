//! Bounded, deployment-owned wire controls. Prompts, tools and schemas stay borrowed.
use super::{AdapterError, OpenAiRequest};
use crate::protocol::chat::{ReasoningEffort, validate_common_parameters};
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use std::{borrow::Cow, collections::BTreeMap};

pub type ChatFields<'a> = BTreeMap<&'a str, Cow<'a, RawValue>>;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ChatParameterMapping {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_limit: Option<TokenLimitField>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<ReasoningMapping>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TokenLimitField {
    MaxTokens,
    MaxCompletionTokens,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReasoningMapping {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort_field: Option<EffortField>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled_field: Option<EnabledField>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub values: BTreeMap<ReasoningEffort, NativeEffort>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum EffortField {
    #[serde(rename = "reasoning_effort")]
    Root,
    #[serde(rename = "reasoning.effort")]
    Reasoning,
    #[serde(rename = "chat_template_kwargs.reasoning_effort")]
    ChatTemplate,
}

impl EffortField {
    fn path(self) -> (&'static str, Option<&'static str>) {
        match self {
            Self::Root => ("reasoning_effort", None),
            Self::Reasoning => ("reasoning", Some("effort")),
            Self::ChatTemplate => ("chat_template_kwargs", Some("reasoning_effort")),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum EnabledField {
    #[serde(rename = "reasoning.enabled")]
    Reasoning,
    #[serde(rename = "enable_thinking")]
    Root,
    #[serde(rename = "chat_template_kwargs.enable_thinking")]
    ChatTemplate,
    #[serde(rename = "thinking.type")]
    ThinkingType,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum NativeEffort {
    Name(String),
    Number(u32),
}

impl ChatParameterMapping {
    pub fn is_empty(&self) -> bool {
        self.token_limit.is_none() && self.reasoning.is_none()
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        let Some(reasoning) = &self.reasoning else {
            return Ok(());
        };
        if reasoning.effort_field.is_none() && reasoning.enabled_field.is_none() {
            return Err("reasoning mapping requires an output field");
        }
        if reasoning.effort_field.is_some() == reasoning.values.is_empty() {
            return Err("effort_field and nonempty values must be configured together");
        }
        if reasoning.enabled_field.is_some()
            && reasoning.values.contains_key(&ReasoningEffort::None)
        {
            return Err("none must use enabled_field when configured, not an effort value");
        }
        for (effort, value) in &reasoning.values {
            let disables = matches!(value, NativeEffort::Name(name) if name == "none");
            if (*effort == ReasoningEffort::None) != disables {
                return Err("none must remain disabled; enabled efforts cannot map to none");
            }
        }
        if reasoning.values.values().any(|value| match value {
            NativeEffort::Name(name) => {
                name.is_empty()
                    || name.len() > 32
                    || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
            }
            NativeEffort::Number(number) => !(1..=65_536).contains(number),
        }) {
            return Err("native effort must be a bounded name or a positive integer <= 65536");
        }
        Ok(())
    }

    /// The same projection is used for preflight and serialization. It never
    /// mutates the canonical request used for fallback or replay safety.
    pub fn fields<'a>(&self, request: &'a OpenAiRequest) -> Result<ChatFields<'a>, AdapterError> {
        validate_common_parameters(request)?;
        let mut fields: ChatFields<'a> = request
            .fields
            .iter()
            .map(|(key, value)| (key.as_str(), Cow::Borrowed(value.as_ref())))
            .collect();
        if let Some(target) = self.token_limit {
            let legacy = fields.remove("max_tokens");
            let current = fields.remove("max_completion_tokens");
            let value = current.filter(|v| v.get() != "null").or(legacy);
            if let Some(value) = value {
                fields.insert(
                    match target {
                        TokenLimitField::MaxTokens => "max_tokens",
                        TokenLimitField::MaxCompletionTokens => "max_completion_tokens",
                    },
                    value,
                );
            }
        }
        if let Some(mapping) = &self.reasoning {
            let effort = request
                .fields
                .get("reasoning_effort")
                .map(|v| serde_json::from_str::<Option<ReasoningEffort>>(v.get()))
                .transpose()
                .map_err(|_| AdapterError::InvalidRequest)?
                .flatten();
            // null has OpenAI's omitted/default semantics; do not force thinking on.
            fields.remove("reasoning_effort");
            if let Some(effort) = effort {
                mapping.apply(effort, &mut fields)?;
            }
        }
        Ok(fields)
    }
}

impl ReasoningMapping {
    fn apply(
        &self,
        effort: ReasoningEffort,
        fields: &mut ChatFields<'_>,
    ) -> Result<(), AdapterError> {
        let enabled = effort != ReasoningEffort::None;
        if !enabled && let Some(field) = self.effort_field {
            let (root, child) = field.path();
            if let (Some(child), Some(value)) = (child, control_value(fields, root)?) {
                if !value.is_null() && !value.is_object() {
                    return Err(conflict());
                }
                if value
                    .get(child)
                    .is_some_and(|value| !value.is_null() && value != "none")
                {
                    return Err(conflict());
                }
            }
        }
        if enabled || self.enabled_field.is_none() {
            let value = self
                .values
                .get(&effort)
                .ok_or(AdapterError::UnsupportedParameter(
                    "Requested reasoning effort has no deployment mapping",
                ))?;
            let (root, child) = self
                .effort_field
                .ok_or(AdapterError::UnsupportedParameter(
                    "Requested reasoning effort has no deployment output field",
                ))?
                .path();
            insert_control(
                fields,
                root,
                child,
                serde_json::to_value(value).map_err(|_| AdapterError::InvalidRequest)?,
            )?;
        }
        if let Some(field) = self.enabled_field {
            let (root, child, value) = match field {
                EnabledField::Reasoning => ("reasoning", Some("enabled"), Value::Bool(enabled)),
                EnabledField::Root => ("enable_thinking", None, Value::Bool(enabled)),
                EnabledField::ChatTemplate => (
                    "chat_template_kwargs",
                    Some("enable_thinking"),
                    Value::Bool(enabled),
                ),
                EnabledField::ThinkingType => (
                    "thinking",
                    Some("type"),
                    Value::String(if enabled { "enabled" } else { "disabled" }.into()),
                ),
            };
            insert_control(fields, root, child, value)?;
        }
        Ok(())
    }
}

fn conflict() -> AdapterError {
    AdapterError::UnsupportedParameter(
        "Native reasoning control conflicts with the standard request",
    )
}

fn insert_control(
    fields: &mut ChatFields<'_>,
    root: &'static str,
    child: Option<&'static str>,
    value: Value,
) -> Result<(), AdapterError> {
    let existing = control_value(fields, root)?;
    let result = if let Some(child) = child {
        let mut object = match existing {
            None | Some(Value::Null) => serde_json::Map::new(),
            Some(Value::Object(object)) => object,
            _ => return Err(conflict()),
        };
        if object
            .get(child)
            .is_some_and(|previous| !previous.is_null() && previous != &value)
        {
            return Err(conflict());
        }
        object.insert(child.into(), value);
        Value::Object(object)
    } else {
        if existing
            .as_ref()
            .is_some_and(|previous| !previous.is_null() && previous != &value)
        {
            return Err(conflict());
        }
        value
    };
    fields.insert(
        root,
        Cow::Owned(
            serde_json::value::to_raw_value(&result).map_err(|_| AdapterError::InvalidRequest)?,
        ),
    );
    Ok(())
}

fn control_value(fields: &ChatFields<'_>, root: &str) -> Result<Option<Value>, AdapterError> {
    // Only small control objects are parsed; never duplicate inline media/messages.
    fields
        .get(root)
        .map(|raw| {
            if raw.get().len() > 4096 {
                return Err(conflict());
            }
            serde_json::from_str(raw.get()).map_err(|_| conflict())
        })
        .transpose()
}
