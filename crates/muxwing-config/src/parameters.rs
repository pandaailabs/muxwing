//! Logical-model input policy, applied once before planning or choosing a provider.
use muxwing_core::providers::{AdapterError, OpenAiRequest, Operation};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum UnknownParameters {
    #[default]
    Ignore,
    Reject,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ParameterPolicy {
    pub unknown: UnknownParameters,
}

impl ParameterPolicy {
    pub fn is_default(&self) -> bool {
        self.unknown == UnknownParameters::Ignore
    }

    pub fn apply(
        &self,
        operation: Operation,
        request: &mut OpenAiRequest,
    ) -> Result<(), AdapterError> {
        if self.unknown == UnknownParameters::Reject
            && request.fields.keys().any(|name| !known(operation, name))
        {
            return Err(AdapterError::UnsupportedParameter(
                "Unknown parameter is forbidden by this model's parameters policy",
            ));
        }
        request.fields.retain(|name, _| known(operation, name));
        Ok(())
    }
}

// This catalog recognizes protocol fields, not per-provider support. A recognized
// field survives selection even when the first provider cannot implement it.
// Nested tools, schemas, metadata and vendor option objects remain byte-for-byte intact.
fn known(operation: Operation, name: &str) -> bool {
    match operation {
        Operation::Chat => matches!(
            name,
            "messages"
                | "audio"
                | "frequency_penalty"
                | "function_call"
                | "functions"
                | "logit_bias"
                | "logprobs"
                | "max_completion_tokens"
                | "max_tokens"
                | "metadata"
                | "modalities"
                | "n"
                | "parallel_tool_calls"
                | "prediction"
                | "presence_penalty"
                | "prompt_cache_key"
                | "prompt_cache_retention"
                | "reasoning_effort"
                | "response_format"
                | "safety_identifier"
                | "seed"
                | "service_tier"
                | "stop"
                | "store"
                | "stream_options"
                | "temperature"
                | "tool_choice"
                | "tools"
                | "top_logprobs"
                | "top_p"
                | "user"
                | "verbosity"
                | "web_search_options"
                | "google"
                | "dashscope_application"
                | "provider"
                | "reasoning"
                | "include_reasoning"
                | "transforms"
                | "plugins"
                | "route"
                | "models"
                | "usage"
                | "thinking"
                | "enable_thinking"
                | "thinking_budget"
                | "enable_search"
                | "search_options"
        ),
        Operation::Responses => matches!(
            name,
            "input"
                | "instructions"
                | "background"
                | "conversation"
                | "include"
                | "max_output_tokens"
                | "max_tool_calls"
                | "metadata"
                | "parallel_tool_calls"
                | "previous_response_id"
                | "prompt"
                | "prompt_cache_key"
                | "prompt_cache_retention"
                | "reasoning"
                | "safety_identifier"
                | "service_tier"
                | "store"
                | "stream_options"
                | "temperature"
                | "text"
                | "tool_choice"
                | "tools"
                | "top_logprobs"
                | "top_p"
                | "truncation"
                | "user"
                | "google"
                | "provider"
                | "plugins"
        ),
        Operation::ImageGenerations | Operation::ImageEdits => matches!(
            name,
            "prompt"
                | "n"
                | "size"
                | "response_format"
                | "image"
                | "images"
                | "mask"
                | "quality"
                | "background"
                | "moderation"
                | "output_format"
                | "output_compression"
                | "partial_images"
                | "input_fidelity"
                | "style"
                | "user"
                | "seed"
                | "watermark"
                | "sequential_image_generation"
                | "sequential_image_generation_options"
                | "optimize_prompt_options"
                | "layer_decomposition"
                | "layer_decomposition_options"
                | "google"
                | "dashscope_images"
                | "resolution"
                | "aspect_ratio"
                | "negative_prompt"
        ),
        Operation::VideoGenerations => {
            matches!(name, "prompt" | "seconds" | "size" | "input_reference")
        }
        Operation::Embeddings => {
            matches!(name, "input" | "dimensions" | "encoding_format" | "user")
        }
        Operation::Speech => matches!(
            name,
            "input"
                | "voice"
                | "instructions"
                | "response_format"
                | "speed"
                | "stream_format"
                | "google"
                | "elevenlabs"
        ),
        Operation::Transcription => matches!(
            name,
            "language"
                | "languages"
                | "keywords"
                | "prompt"
                | "response_format"
                | "temperature"
                | "timestamp_granularities"
                | "chunking_strategy"
                | "include"
                | "known_speaker_names"
                | "known_speaker_references"
                | "google"
                | "elevenlabs"
        ),
        Operation::Decisions => matches!(
            name,
            "input"
                | "questions"
                | "prompt_cache_key"
                | "prompt_cache_options"
                | "safety_identifier"
        ),
        Operation::VideoRetrieve | Operation::VideoDelete | Operation::Realtime => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ignore_is_default_for_text_images_and_video_but_keeps_known_values() {
        for (operation, body, retained) in [
            (
                Operation::Chat,
                json!({"messages":[{"role":"user","content":"hi"}],"temperature":"bad","tools":[{"arbitrary_nested":"preserved"}]}),
                "temperature",
            ),
            (
                Operation::ImageGenerations,
                json!({"prompt":"cup","watermark":false,"google":{"image_config":{"aspect_ratio":"1:1"}}}),
                "watermark",
            ),
            (
                Operation::VideoGenerations,
                json!({"prompt":"cup","seconds":"bad","input_reference":"https://example/a.png"}),
                "seconds",
            ),
        ] {
            let mut body = body;
            body["model"] = json!("alias");
            body["foo"] = json!({"never_sent":true});
            let mut request: OpenAiRequest = serde_json::from_value(body).unwrap();
            let before = request.fields[retained].get().to_owned();
            ParameterPolicy::default()
                .apply(operation, &mut request)
                .unwrap();
            assert!(!request.fields.contains_key("foo"));
            assert_eq!(request.fields[retained].get(), before);
        }
    }

    #[test]
    fn reject_is_opt_in_and_unknown_policy_values_are_invalid() {
        let policy: ParameterPolicy = serde_json::from_value(json!({"unknown":"reject"})).unwrap();
        let mut request: OpenAiRequest =
            serde_json::from_value(json!({"model":"image","prompt":"cup","foo":1})).unwrap();
        assert!(matches!(
            policy.apply(Operation::ImageGenerations, &mut request),
            Err(AdapterError::UnsupportedParameter(_))
        ));
        assert!(
            serde_json::from_value::<ParameterPolicy>(json!({"unknown":"passthrough"})).is_err()
        );
    }
}
