use anyhow::{Result, ensure};
use muxwing_core::{
    protocol::chat::ReasoningEffort,
    providers::{AdapterError, OpenAiRequest, Operation},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Verified deployment restrictions expressed in the caller's standard protocol.
/// Omission delegates to the adapter. This never rewrites explicit caller intent.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ParameterSupport {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_efforts: Option<Vec<ReasoningEffort>>,
    /// Upper bound in the target's verified output budget semantics. Never clamp.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u32>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub sampling: BTreeMap<SamplingParameter, ParameterRange>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum SamplingParameter {
    Temperature,
    TopP,
    PresencePenalty,
    FrequencyPenalty,
}

impl SamplingParameter {
    fn name(self) -> &'static str {
        match self {
            Self::Temperature => "temperature",
            Self::TopP => "top_p",
            Self::PresencePenalty => "presence_penalty",
            Self::FrequencyPenalty => "frequency_penalty",
        }
    }
    fn bounds(self) -> (f64, f64) {
        match self {
            Self::Temperature => (0.0, 2.0),
            Self::TopP => (0.0, 1.0),
            _ => (-2.0, 2.0),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ParameterRange {
    pub min: f64,
    pub max: f64,
}

impl ParameterSupport {
    pub fn is_empty(&self) -> bool {
        self.reasoning_efforts.is_none()
            && self.max_output_tokens.is_none()
            && self.sampling.is_empty()
    }

    pub(crate) fn validate(&self, defaults: &crate::RequestDefaults) -> Result<()> {
        ensure!(
            self.max_output_tokens.is_none_or(|value| value > 0),
            "max_output_tokens must be positive"
        );
        for (parameter, range) in &self.sampling {
            let (min, max) = parameter.bounds();
            ensure!(
                range.min.is_finite()
                    && range.max.is_finite()
                    && min <= range.min
                    && range.min <= range.max
                    && range.max <= max,
                "sampling range for {} must be inside {min}..={max}",
                parameter.name()
            );
        }
        if let Some(efforts) = &self.reasoning_efforts {
            ensure!(!efforts.is_empty(), "reasoning_efforts must not be empty");
            ensure!(
                efforts
                    .iter()
                    .enumerate()
                    .all(|(i, e)| !efforts[..i].contains(e)),
                "reasoning_efforts must not contain duplicates"
            );
            for effort in [
                defaults
                    .chat
                    .as_ref()
                    .and_then(|chat| chat.reasoning_effort),
                defaults
                    .responses
                    .as_ref()
                    .and_then(|r| r.reasoning.as_ref())
                    .and_then(|r| r.effort),
            ]
            .into_iter()
            .flatten()
            {
                ensure!(
                    efforts.contains(&effort),
                    "deployment reasoning default is outside parameter_support"
                );
            }
        }
        for operation in [Operation::Chat, Operation::Responses] {
            let mut request: OpenAiRequest = serde_json::from_str(r#"{"model":"defaults"}"#)?;
            defaults.apply(operation, &mut request);
            self.validate_request(operation, &request)
                .map_err(|error| {
                    anyhow::anyhow!("deployment defaults exceed parameter_support: {error}")
                })?;
        }
        Ok(())
    }

    pub fn validate_request(
        &self,
        operation: Operation,
        request: &OpenAiRequest,
    ) -> Result<(), AdapterError> {
        if matches!(operation, Operation::Chat | Operation::Responses) {
            self.validate_ranges(operation, request)?;
        }
        let Some(supported) = &self.reasoning_efforts else {
            return Ok(());
        };
        let effort = match operation {
            Operation::Chat => request
                .fields
                .get("reasoning_effort")
                .map(|raw| serde_json::from_str::<Option<ReasoningEffort>>(raw.get()))
                .transpose()
                .map_err(|_| AdapterError::InvalidRequest)?
                .flatten(),
            Operation::Responses => {
                // Project the small control field without copying the input or extensions.
                #[derive(Deserialize)]
                struct Reasoning {
                    effort: Option<ReasoningEffort>,
                }
                request
                    .fields
                    .get("reasoning")
                    .map(|raw| serde_json::from_str::<Option<Reasoning>>(raw.get()))
                    .transpose()
                    .map_err(|_| AdapterError::InvalidRequest)?
                    .flatten()
                    .and_then(|r| r.effort)
            }
            _ => None,
        };
        if effort.is_some_and(|effort| !supported.contains(&effort)) {
            return Err(AdapterError::UnsupportedParameter(
                "Requested reasoning effort is not supported by this deployment",
            ));
        }
        Ok(())
    }

    fn validate_ranges(
        &self,
        operation: Operation,
        request: &OpenAiRequest,
    ) -> Result<(), AdapterError> {
        let fields: &[&str] = if operation == Operation::Chat {
            &["max_tokens", "max_completion_tokens"]
        } else {
            &["max_output_tokens"]
        };
        if let Some(max) = self.max_output_tokens {
            for key in fields {
                let limit = request
                    .fields
                    .get(*key)
                    .map(|raw| serde_json::from_str::<Option<i64>>(raw.get()))
                    .transpose()
                    .map_err(|_| AdapterError::InvalidRequest)?
                    .flatten();
                if limit.is_some_and(|limit| limit > i64::from(max)) {
                    return Err(AdapterError::UnsupportedParameter(
                        "Requested output token budget exceeds this deployment's limit",
                    ));
                }
            }
        }
        for (parameter, range) in &self.sampling {
            let value = request
                .fields
                .get(parameter.name())
                .map(|raw| serde_json::from_str::<Option<f64>>(raw.get()))
                .transpose()
                .map_err(|_| AdapterError::InvalidRequest)?
                .flatten();
            if value
                .is_some_and(|value| !value.is_finite() || value < range.min || value > range.max)
            {
                return Err(AdapterError::UnsupportedParameter(
                    "Requested sampling parameter is outside this deployment's supported range",
                ));
            }
        }
        Ok(())
    }
}
