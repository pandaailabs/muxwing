use muxwing_core::{
    planning::{ExecutionPlan, PlanningLimits, RequestPlanner},
    providers::{AdapterError, OpenAiRequest},
};

/// Plan foreground Responses before account selection. The pinned CreateResponse
/// schema permits boolean or null background values; true requires a lifecycle
/// with later retrieval and cancellation that this service does not yet provide.
pub struct ResponsesPlanner;

impl RequestPlanner for ResponsesPlanner {
    fn plan(
        &self,
        request: OpenAiRequest,
        _: PlanningLimits,
    ) -> Result<ExecutionPlan, AdapterError> {
        let background = request
            .fields
            .get("background")
            .map(|value| serde_json::from_str::<Option<bool>>(value.get()))
            .transpose()
            .map_err(|_| AdapterError::InvalidRequest)?
            .flatten();
        if background == Some(true) {
            return Err(AdapterError::UnsupportedParameter(
                "Responses background execution is not supported",
            ));
        }
        Ok(ExecutionPlan::Direct(request))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    fn plan(value: Value) -> Result<ExecutionPlan, AdapterError> {
        ResponsesPlanner.plan(
            serde_json::from_value(value).unwrap(),
            PlanningLimits {
                max_images: 1,
                max_response_bytes: 8192,
                image_concurrency: 1,
            },
        )
    }

    #[test]
    fn foreground_preserves_history_continuation_and_raw_extensions() {
        let source = r#"{"model":"agent","previous_response_id":"resp_parent","input":[{"type":"reasoning","encrypted_content":"opaque"},{"type":"custom_tool_call_output","call_id":"call_1","output":"done"}],"extension":{"large":123456789012345678901234567890}}"#;
        for background in [None, Some("false"), Some("null")] {
            let mut request: OpenAiRequest = serde_json::from_str(source).unwrap();
            if let Some(value) = background {
                request
                    .fields
                    .insert("background".into(), serde_json::from_str(value).unwrap());
            }
            let before = serde_json::to_vec(&request).unwrap();
            let planned = ResponsesPlanner
                .plan(
                    request,
                    PlanningLimits {
                        max_images: 1,
                        max_response_bytes: 8192,
                        image_concurrency: 1,
                    },
                )
                .unwrap();
            assert!(matches!(&planned, ExecutionPlan::Direct(_)));
            assert_eq!(serde_json::to_vec(planned.request()).unwrap(), before);
        }
    }

    #[test]
    fn background_and_malformed_values_fail_before_execution() {
        assert!(matches!(
            plan(json!({"model":"agent","background":true})),
            Err(AdapterError::UnsupportedParameter(_))
        ));
        for value in [json!("true"), json!(1), json!(0), json!([]), json!({})] {
            assert!(matches!(
                plan(json!({"model":"agent","background":value})),
                Err(AdapterError::InvalidRequest)
            ));
        }
    }
}
