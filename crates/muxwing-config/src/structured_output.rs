use muxwing_core::{
    protocol::chat::{ReasoningEffort, ResponseFormat},
    providers::{AdapterError, OpenAiRequest, Operation},
};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;

/// Compatibility constraints for JSON output on one selected deployment.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct StructuredOutputOptions {
    /// Required effort for Chat JSON output. An incompatible explicit effort
    /// skips this deployment; only an absent effort receives this value.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<ReasoningEffort>,
}

impl StructuredOutputOptions {
    pub fn is_empty(&self) -> bool {
        self.reasoning_effort.is_none()
    }

    pub fn apply(
        &self,
        operation: Operation,
        request: &mut Cow<'_, OpenAiRequest>,
    ) -> Result<(), AdapterError> {
        let Some(effort) = self.reasoning_effort else {
            return Ok(());
        };
        if operation != Operation::Chat || !requests_json(request) {
            return Ok(());
        }
        if let Some(value) = request.fields.get("reasoning_effort") {
            let explicit: Option<ReasoningEffort> =
                serde_json::from_str(value.get()).map_err(|_| AdapterError::InvalidRequest)?;
            if let Some(explicit) = explicit {
                return if explicit == effort {
                    Ok(())
                } else {
                    Err(AdapterError::UnsupportedParameter(
                        "Requested reasoning effort is incompatible with this deployment's structured output",
                    ))
                };
            }
        }
        request.to_mut().fields.insert(
            "reasoning_effort".into(),
            serde_json::value::to_raw_value(&effort).expect("reasoning effort is a JSON enum"),
        );
        Ok(())
    }
}

fn requests_json(request: &OpenAiRequest) -> bool {
    request
        .fields
        .get("response_format")
        .and_then(|format| serde_json::from_str::<ResponseFormat>(format.get()).ok())
        .is_some_and(|format| {
            matches!(
                format,
                ResponseFormat::JsonObject | ResponseFormat::JsonSchema { .. }
            )
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn disabled_thinking() -> StructuredOutputOptions {
        serde_json::from_value(json!({"reasoning_effort":"none"})).unwrap()
    }

    #[test]
    fn incompatible_json_deployment_preserves_explicit_effort_and_can_fill_absent_effort() {
        for format in [
            json!({"type":"json_object"}),
            json!({"type":"json_schema","json_schema":{"name":"film","schema":{"type":"object"}}}),
        ] {
            let original: OpenAiRequest = serde_json::from_value(json!({
                "model":"reasoning-model","messages":[{"role":"user","content":"keep me"}],
                "reasoning_effort":"low","max_completion_tokens":4096,
                "response_format":format,"stream":true
            }))
            .unwrap();
            let mut request = Cow::Borrowed(&original);
            assert!(matches!(
                disabled_thinking().apply(Operation::Chat, &mut request),
                Err(AdapterError::UnsupportedParameter(_))
            ));
            assert!(matches!(request, Cow::Borrowed(_)));
            assert_eq!(original.fields["reasoning_effort"].get(), "\"low\"");

            let mut next_deployment = Cow::Borrowed(&original);
            StructuredOutputOptions::default()
                .apply(Operation::Chat, &mut next_deployment)
                .unwrap();
            assert!(matches!(next_deployment, Cow::Borrowed(_)));
            assert_eq!(next_deployment.fields["reasoning_effort"].get(), "\"low\"");

            let mut absent = original.clone();
            absent.fields.remove("reasoning_effort");
            let mut request = Cow::Borrowed(&absent);
            disabled_thinking()
                .apply(Operation::Chat, &mut request)
                .unwrap();
            assert_eq!(request.fields["reasoning_effort"].get(), "\"none\"");
        }
    }

    #[test]
    fn text_tools_other_operations_and_invalid_formats_are_untouched() {
        for format in [
            None,
            Some(json!({"type":"text"})),
            Some(json!(null)),
            Some(json!({"type":"invalid"})),
        ] {
            let mut body = json!({"model":"m","messages":[],"reasoning_effort":"low","tools":[]});
            if let Some(format) = format {
                body["response_format"] = format;
            }
            let original: OpenAiRequest = serde_json::from_value(body).unwrap();
            let mut request = Cow::Borrowed(&original);
            disabled_thinking()
                .apply(Operation::Chat, &mut request)
                .unwrap();
            assert!(matches!(request, Cow::Borrowed(_)));
        }
        let original: OpenAiRequest = serde_json::from_value(json!({
            "model":"m","response_format":{"type":"json_object"},"reasoning_effort":"low"
        }))
        .unwrap();
        for operation in [
            Operation::Responses,
            Operation::Embeddings,
            Operation::ImageGenerations,
        ] {
            let mut request = Cow::Borrowed(&original);
            disabled_thinking().apply(operation, &mut request).unwrap();
            assert!(matches!(request, Cow::Borrowed(_)));
        }
    }

    #[test]
    fn settings_are_opt_in_and_reject_typos_or_invalid_effort() {
        assert!(StructuredOutputOptions::default().is_empty());
        assert!(!disabled_thinking().is_empty());
        for value in [
            json!({"reasoning_effort":"invalid"}),
            json!({"reasoning_efforrt":"none"}),
        ] {
            assert!(serde_json::from_value::<StructuredOutputOptions>(value).is_err());
        }
    }
}
