//! Decisions vocabulary selected from contracts/openai/decisions.lock.json.
//! Validation leaves the original request bytes available to compatible adapters.
use crate::providers::{AdapterError, OpenAiRequest};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionParameters {
    pub input: Value,
    pub questions: Vec<DecisionQuestion>,
    pub prompt_cache_key: Option<String>,
    pub prompt_cache_options: Option<Value>,
    pub safety_identifier: Option<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum DecisionQuestion {
    Predicate {
        name: Option<String>,
        instructions: Value,
    },
    Choice {
        name: Option<String>,
        instructions: Value,
        choices: Vec<DecisionChoice>,
    },
    Score {
        name: Option<String>,
        instructions: Value,
        levels: Vec<DecisionLevel>,
    },
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionChoice {
    pub value: ChoiceValue,
    pub description: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(untagged)]
pub enum ChoiceValue {
    Text(String),
    Boolean(bool),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionLevel {
    pub label: String,
    pub description: Option<String>,
}

impl DecisionQuestion {
    pub fn name(&self) -> Option<&str> {
        match self {
            Self::Predicate { name, .. } | Self::Choice { name, .. } | Self::Score { name, .. } => {
                name.as_deref()
            }
        }
    }
    pub fn instructions(&self) -> &Value {
        match self {
            Self::Predicate { instructions, .. }
            | Self::Choice { instructions, .. }
            | Self::Score { instructions, .. } => instructions,
        }
    }
}

impl DecisionParameters {
    pub fn parse(request: &OpenAiRequest) -> Result<Self, AdapterError> {
        if request.stream.is_some() {
            return Err(AdapterError::UnsupportedParameter(
                "Decisions does not support stream",
            ));
        }
        let parameters: Self = serde_json::from_value(
            serde_json::to_value(&request.fields).map_err(|_| AdapterError::InvalidRequest)?,
        )
        .map_err(|_| AdapterError::InvalidRequest)?;
        if !(1..=400).contains(&parameters.questions.len()) {
            return Err(AdapterError::UnsupportedParameter(
                "Decisions requires 1..=400 questions",
            ));
        }
        validate_input(&parameters.input)?;
        for question in &parameters.questions {
            validate_parts(question.instructions(), PartContext::Question)?;
            match question {
                DecisionQuestion::Choice { choices, .. } => {
                    let unique: BTreeSet<_> = choices.iter().map(|choice| &choice.value).collect();
                    if !(2..=255).contains(&choices.len()) || unique.len() != choices.len() {
                        return Err(AdapterError::UnsupportedParameter(
                            "Decision choices must contain 2..=255 unique string or boolean values",
                        ));
                    }
                }
                DecisionQuestion::Score { levels, .. } if !(2..=10).contains(&levels.len()) => {
                    return Err(AdapterError::UnsupportedParameter(
                        "Decision scores require 2..=10 levels",
                    ));
                }
                _ => {}
            }
        }
        if parameters
            .prompt_cache_key
            .as_ref()
            .is_some_and(|key| key.len() > 64)
            || parameters
                .safety_identifier
                .as_ref()
                .is_some_and(|key| key.len() > 128)
        {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(parameters)
    }

    pub fn has_images(&self) -> bool {
        let parts_have_image = |value: &Value| {
            value.as_array().is_some_and(|parts| {
                parts
                    .iter()
                    .any(|part| part.get("type").and_then(Value::as_str) == Some("input_image"))
            })
        };
        self.questions
            .iter()
            .any(|question| parts_have_image(question.instructions()))
            || self.input.as_array().is_some_and(|items| {
                items.iter().any(|item| {
                    item.get("content")
                        .or_else(|| item.get("output"))
                        .is_some_and(parts_have_image)
                })
            })
    }
}

#[derive(Clone, Copy)]
enum PartContext {
    User,
    Developer,
    Assistant,
    Tool,
    Question,
}

fn validate_parts(value: &Value, context: PartContext) -> Result<(), AdapterError> {
    if value.is_string() {
        return Ok(());
    }
    let parts = value.as_array().ok_or(AdapterError::InvalidRequest)?;
    if parts.len() > 16384 || (matches!(context, PartContext::Question) && parts.is_empty()) {
        return Err(AdapterError::InvalidRequest);
    }
    for part in parts {
        let kind = part
            .get("type")
            .and_then(Value::as_str)
            .ok_or(AdapterError::InvalidRequest)?;
        let valid = match kind {
            "input_text" if !matches!(context, PartContext::Assistant) => {
                part.get("text").is_some_and(Value::is_string)
            }
            "output_text" if matches!(context, PartContext::Assistant) => {
                part.get("text").is_some_and(Value::is_string)
            }
            "refusal" if matches!(context, PartContext::Assistant) => {
                part.get("refusal").is_some_and(Value::is_string)
            }
            "input_image"
                if matches!(
                    context,
                    PartContext::User | PartContext::Tool | PartContext::Question
                ) =>
            {
                part.get("image_url")
                    .and_then(Value::as_str)
                    .is_some_and(|url| {
                        url.starts_with("https://")
                            || url.starts_with("http://")
                            || url.starts_with("data:")
                    })
                    && part.get("detail").is_none_or(|detail| {
                        detail.is_null()
                            || detail.as_str().is_some_and(|detail| {
                                matches!(detail, "auto" | "low" | "high" | "original")
                            })
                    })
            }
            "input_json" if matches!(context, PartContext::User | PartContext::Question) => {
                part.get("data").is_some_and(|data| {
                    data.is_object()
                        || data
                            .as_array()
                            .is_some_and(|items| items.iter().all(Value::is_object))
                })
            }
            _ => false,
        };
        if !valid {
            return Err(AdapterError::InvalidRequest);
        }
    }
    Ok(())
}

fn validate_input(input: &Value) -> Result<(), AdapterError> {
    if input.is_string() {
        return Ok(());
    }
    let items = input.as_array().ok_or(AdapterError::InvalidRequest)?;
    if items.len() > 131072 {
        return Err(AdapterError::InvalidRequest);
    }
    let mut calls = BTreeMap::new();
    for item in items {
        match item
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("message")
        {
            "message" => {
                let role = match item.get("role").and_then(Value::as_str).unwrap_or("user") {
                    "user" => PartContext::User,
                    "system" | "developer" => PartContext::Developer,
                    "assistant" => PartContext::Assistant,
                    _ => return Err(AdapterError::InvalidRequest),
                };
                validate_parts(
                    item.get("content").ok_or(AdapterError::InvalidRequest)?,
                    role,
                )?;
            }
            kind @ ("function_call" | "custom_tool_call") => {
                let id = item
                    .get("call_id")
                    .and_then(Value::as_str)
                    .filter(|id| !id.is_empty())
                    .ok_or(AdapterError::InvalidRequest)?;
                let payload = if kind == "function_call" {
                    "arguments"
                } else {
                    "input"
                };
                if item
                    .get("name")
                    .and_then(Value::as_str)
                    .is_none_or(|name| name.is_empty())
                    || !item.get(payload).is_some_and(Value::is_string)
                    || calls.insert(id, kind).is_some()
                {
                    return Err(AdapterError::InvalidRequest);
                }
            }
            kind @ ("function_call_output" | "custom_tool_call_output") => {
                let id = item
                    .get("call_id")
                    .and_then(Value::as_str)
                    .ok_or(AdapterError::InvalidRequest)?;
                let expected = if kind == "function_call_output" {
                    "function_call"
                } else {
                    "custom_tool_call"
                };
                if calls.get(id).copied() != Some(expected) {
                    return Err(AdapterError::InvalidRequest);
                }
                validate_parts(
                    item.get("output").ok_or(AdapterError::InvalidRequest)?,
                    PartContext::Tool,
                )?;
            }
            _ => return Err(AdapterError::InvalidRequest),
        }
    }
    Ok(())
}
