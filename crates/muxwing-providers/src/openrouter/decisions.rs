//! OpenAI Decisions -> OpenRouter's alpha Decisions protocol.
use crate::compatible::{CompatibleAdapter, CompatibleResponse};
use bytes::Bytes;
use http::HeaderMap;
use muxwing_core::{
    protocol::decisions::{DecisionParameters, DecisionQuestion},
    providers::{
        AdapterContext, AdapterError, AttemptPolicy, DecodedResponse, ErrorDecoder, OpenAiRequest,
        Operation, ProviderAdapter, ResponseDecoder, ResponseMetadata, ResponseMode, StreamChunk,
        UpstreamRequest,
    },
};
use serde_json::{Map, Value, json};

#[derive(Default)]
pub struct OpenRouterDecisionsAdapter;

impl ProviderAdapter for OpenRouterDecisionsAdapter {
    fn attempt_policy(&self, request: &OpenAiRequest) -> AttemptPolicy {
        CompatibleAdapter::new(Operation::Decisions).attempt_policy(request)
    }

    fn prepare(
        &self,
        context: AdapterContext<'_>,
        request: &OpenAiRequest,
    ) -> Result<UpstreamRequest, AdapterError> {
        let parameters = DecisionParameters::parse(request)?;
        if parameters.prompt_cache_key.is_some() || parameters.prompt_cache_options.is_some() {
            return Err(AdapterError::UnsupportedParameter(
                "OpenRouter Decisions does not support OpenAI prompt cache controls",
            ));
        }
        let mut questions = Map::new();
        for (index, question) in parameters.questions.iter().enumerate() {
            let instructions = question_instructions(question.instructions())?;
            let value = match question {
                DecisionQuestion::Predicate { .. } => {
                    json!({"type":"noul", "instructions":instructions})
                }
                DecisionQuestion::Choice { choices, .. } => {
                    // Internal keys preserve both boolean true and string "true", arbitrary
                    // labels, duplicate/missing question names and original array ordering.
                    let criteria: Map<String, Value> = choices
                        .iter()
                        .enumerate()
                        .map(|(index, choice)| {
                            (
                                choice_key(index),
                                json!({"value":choice.value, "description":choice.description}),
                            )
                        })
                        .collect();
                    json!({"type":"choice", "instructions":instructions, "criteria":criteria})
                }
                DecisionQuestion::Score { levels, .. } => {
                    let criteria: Vec<_> = levels
                        .iter()
                        .map(|level| json!({"label":level.label, "description":level.description}))
                        .collect();
                    json!({"type":"score", "instructions":instructions, "criteria":criteria})
                }
            };
            questions.insert(question_key(index), value);
        }
        let mut body = json!({"model":context.upstream_model,"state":state(&parameters.input)?,"questions":questions});
        if let Some(user) = parameters.safety_identifier {
            body["user"] = user.into();
        }
        let mut upstream =
            CompatibleAdapter::new(Operation::Decisions).prepare(context, request)?;
        // OpenRouter's alpha endpoint is a sibling of /api/v1, not a child.
        // A per-operation base_url ending in /alpha is also supported.
        let base = upstream
            .path
            .strip_suffix("/decisions")
            .ok_or(AdapterError::InvalidRequest)?;
        upstream.path = match base.strip_suffix("/v1") {
            Some(root) => format!("{root}/alpha/decisions"),
            None => format!("{base}/decisions"),
        };
        upstream.body =
            Bytes::from(serde_json::to_vec(&body).map_err(|_| AdapterError::InvalidRequest)?)
                .into();
        Ok(upstream)
    }

    fn response_decoder(
        &self,
        request: &OpenAiRequest,
        max_event_bytes: usize,
    ) -> Box<dyn ResponseDecoder> {
        Box::new(DecisionsDecoder {
            parameters: DecisionParameters::parse(request).ok(),
            compatible: CompatibleResponse::new(Operation::Decisions, max_event_bytes),
        })
    }
}

fn question_key(index: usize) -> String {
    format!("q{index:03}")
}
fn choice_key(index: usize) -> String {
    format!("c{index:03}")
}

fn question_instructions(value: &Value) -> Result<Value, AdapterError> {
    if value.is_string() {
        return Ok(value.clone());
    }
    let mut converted = Vec::new();
    for part in value.as_array().ok_or(AdapterError::InvalidRequest)? {
        match part["type"].as_str() {
            Some("input_text") => converted.push(part["text"].clone()),
            Some("input_json") => converted.push(json!(
                serde_json::to_string(&part["data"]).map_err(|_| AdapterError::InvalidRequest)?
            )),
            _ => {
                return Err(AdapterError::UnsupportedParameter(
                    "OpenRouter Decisions requires question images to be supplied in shared input",
                ));
            }
        }
    }
    Ok(converted.into())
}

fn state(input: &Value) -> Result<Value, AdapterError> {
    if input.is_string() {
        return Ok(input.clone());
    }
    let mut result = Vec::new();
    for item in input.as_array().ok_or(AdapterError::InvalidRequest)? {
        if item["type"].as_str().is_none_or(|kind| kind == "message") {
            result.push(json!({"role":item.get("role").cloned().unwrap_or_else(|| json!("user")), "phase":item.get("phase")}));
            append_content(&item["content"], &mut result)?;
        } else if matches!(
            item["type"].as_str(),
            Some("function_call_output" | "custom_tool_call_output")
        ) {
            let mut header = item.clone();
            header
                .as_object_mut()
                .ok_or(AdapterError::InvalidRequest)?
                .remove("output");
            result.push(header);
            append_content(&item["output"], &mut result)?;
        } else {
            result.push(item.clone());
        }
    }
    Ok(result.into())
}

fn append_content(content: &Value, result: &mut Vec<Value>) -> Result<(), AdapterError> {
    if content.is_string() {
        result.push(content.clone());
        return Ok(());
    }
    for part in content.as_array().ok_or(AdapterError::InvalidRequest)? {
        if part
            .get("prompt_cache_breakpoint")
            .is_some_and(|value| !value.is_null())
        {
            return Err(AdapterError::UnsupportedParameter(
                "OpenRouter Decisions does not support explicit OpenAI cache breakpoints",
            ));
        }
        match part["type"].as_str() {
            Some("input_text" | "output_text") => result.push(part["text"].clone()),
            Some("refusal") => result.push(json!({"refusal":part["refusal"]})),
            // JSON evidence must never become an OpenRouter image/audio protocol
            // part merely because its application data contains a `type` key.
            Some("input_json") => result.push(json!(
                serde_json::to_string(&part["data"]).map_err(|_| AdapterError::InvalidRequest)?
            )),
            Some("input_image") => {
                let mut image = json!({"url":part["image_url"]});
                if let Some(detail) = part.get("detail").filter(|value| !value.is_null()) {
                    image["detail"] = detail.clone();
                }
                result.push(json!({"type":"image_url","image_url":image}));
            }
            _ => return Err(AdapterError::InvalidRequest),
        }
    }
    Ok(())
}

struct DecisionsDecoder {
    parameters: Option<DecisionParameters>,
    compatible: CompatibleResponse,
}

fn number(value: &Value) -> Result<f64, AdapterError> {
    value
        .as_f64()
        .filter(|value| value.is_finite())
        .ok_or(AdapterError::InvalidResponse)
}
fn probability(value: &Value) -> Result<f64, AdapterError> {
    let result = number(value)?;
    if !(0.0..=1.0).contains(&result) {
        return Err(AdapterError::InvalidResponse);
    }
    Ok(result)
}

impl DecisionsDecoder {
    fn normalize(&self, upstream: &Value) -> Result<Value, AdapterError> {
        let parameters = self
            .parameters
            .as_ref()
            .ok_or(AdapterError::InvalidResponse)?;
        let source = upstream["answers"]
            .as_object()
            .ok_or(AdapterError::InvalidResponse)?;
        if source.len() != parameters.questions.len() {
            return Err(AdapterError::InvalidResponse);
        }
        let mut answers = Vec::new();
        for (index, question) in parameters.questions.iter().enumerate() {
            let answer = source
                .get(&question_key(index))
                .ok_or(AdapterError::InvalidResponse)?;
            let mut result = match (question, answer["type"].as_str()) {
                (_, Some("refusal")) => json!({"type":"refusal"}),
                (DecisionQuestion::Predicate { .. }, Some("noul")) => {
                    json!({"type":"predicate","probability":probability(&answer["noul"])?})
                }
                (DecisionQuestion::Choice { choices, .. }, Some("choice")) => {
                    let selected = answer["choice"]
                        .as_str()
                        .ok_or(AdapterError::InvalidResponse)?;
                    let index = (0..choices.len())
                        .find(|index| choice_key(*index) == selected)
                        .ok_or(AdapterError::InvalidResponse)?;
                    let distribution = answer["probabilities"]
                        .as_object()
                        .ok_or(AdapterError::InvalidResponse)?;
                    if distribution.len() != choices.len() {
                        return Err(AdapterError::InvalidResponse);
                    }
                    let probabilities: Result<Vec<_>, AdapterError> = choices
                        .iter()
                        .enumerate()
                        .map(|(index, choice)| {
                            let probability = probability(
                                distribution
                                    .get(&choice_key(index))
                                    .ok_or(AdapterError::InvalidResponse)?,
                            )?;
                            Ok(json!({"value":choice.value,"probability":probability}))
                        })
                        .collect();
                    let probabilities = probabilities?;
                    validate_distribution(&probabilities)?;
                    json!({"type":"choice","choice":choices[index].value,"confidence":probability(&answer["confidence"])?,"probabilities":probabilities})
                }
                (DecisionQuestion::Score { levels, .. }, Some("score")) => {
                    let score = number(&answer["score"])?;
                    if score < 0.0 || score > (levels.len() - 1) as f64 {
                        return Err(AdapterError::InvalidResponse);
                    }
                    let distribution = answer["probabilities"]
                        .as_object()
                        .ok_or(AdapterError::InvalidResponse)?;
                    if distribution.len() != levels.len() {
                        return Err(AdapterError::InvalidResponse);
                    }
                    let probabilities: Result<Vec<_>, AdapterError> = levels
                        .iter()
                        .enumerate()
                        .map(|(index, level)| {
                            let probability = probability(
                                distribution
                                    .get(&index.to_string())
                                    .ok_or(AdapterError::InvalidResponse)?,
                            )?;
                            Ok(json!({"value":index,"label":level.label,"probability":probability}))
                        })
                        .collect();
                    let probabilities = probabilities?;
                    validate_distribution(&probabilities)?;
                    json!({"type":"score","score":score,"confidence":probability(&answer["confidence"])?,"probabilities":probabilities})
                }
                _ => return Err(AdapterError::InvalidResponse),
            };
            result["name"] = question.name().map_or(Value::Null, |name| json!(name));
            answers.push(result);
        }
        let raw_usage = upstream.get("usage").ok_or(AdapterError::InvalidResponse)?;
        let input = raw_usage["input_tokens"]
            .as_u64()
            .ok_or(AdapterError::InvalidResponse)?;
        let output = raw_usage["output_tokens"]
            .as_u64()
            .ok_or(AdapterError::InvalidResponse)?;
        let cached = match raw_usage.pointer("/input_tokens_details/cached_tokens") {
            Some(value) => value.as_u64().ok_or(AdapterError::InvalidResponse)?,
            None => 0,
        };
        let total = input
            .checked_add(output)
            .ok_or(AdapterError::InvalidResponse)?;
        let model = upstream["model"]
            .as_str()
            .ok_or(AdapterError::InvalidResponse)?;
        Ok(json!({"model":model,"answers":answers,"usage":{
            "input_tokens":input,"input_tokens_details":{"cached_tokens":cached,"cache_write_tokens":0},
            "output_tokens":output,"output_tokens_details":{"reasoning_tokens":0},"total_tokens":total},
            "muxwing":{"provider_usage":raw_usage,"provider":upstream.get("provider"),"response_id":upstream.get("id")}}))
    }
}

fn validate_distribution(probabilities: &[Value]) -> Result<(), AdapterError> {
    let sum: f64 = probabilities
        .iter()
        .filter_map(|value| value["probability"].as_f64())
        .sum();
    if (sum - 1.0).abs() > 0.02 {
        return Err(AdapterError::InvalidResponse);
    }
    Ok(())
}

impl ResponseDecoder for DecisionsDecoder {
    fn error_decoder(&self, status: u16, headers: &HeaderMap) -> Option<&dyn ErrorDecoder> {
        crate::errors::openrouter_error_decoder(status, headers)
    }
    fn mode(&self, headers: &HeaderMap) -> Result<ResponseMode, AdapterError> {
        match self.compatible.mode(headers)? {
            ResponseMode::Buffered => Ok(ResponseMode::Buffered),
            _ => Err(AdapterError::InvalidResponse),
        }
    }
    fn decode_buffered(&mut self, body: Bytes) -> Result<DecodedResponse, AdapterError> {
        // Observe the original billed counters even if the provider's answer is invalid.
        self.compatible.decode_buffered(body.clone())?;
        let value: Value =
            serde_json::from_slice(&body).map_err(|_| AdapterError::InvalidResponse)?;
        let result = self.normalize(&value)?;
        Ok(DecodedResponse::Json(Bytes::from(
            serde_json::to_vec(&result).map_err(|_| AdapterError::InvalidResponse)?,
        )))
    }
    fn stream(&mut self, _: Bytes) -> Result<StreamChunk, AdapterError> {
        Err(AdapterError::InvalidResponse)
    }
    fn finish_stream(&mut self) -> Result<Bytes, AdapterError> {
        Err(AdapterError::InvalidResponse)
    }
    fn metadata(&self) -> &ResponseMetadata {
        self.compatible.metadata()
    }
}
