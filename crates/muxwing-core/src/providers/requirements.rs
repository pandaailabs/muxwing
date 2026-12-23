use super::{OpenAiRequest, Operation};
use crate::domain::{Capability, RouteRequirements};
use serde::{Deserialize, de::IgnoredAny};
use serde_json::value::RawValue;
use std::collections::BTreeSet;

// These projections inspect routing semantics without validating or rewriting
// the full provider payload. Unknown protocol fields remain in RawValue.
#[derive(Deserialize)]
struct Format {
    #[serde(rename = "type")]
    kind: String,
}

#[derive(Deserialize)]
struct TextConfiguration {
    format: Option<Format>,
}

#[derive(Deserialize)]
struct InputItemContent<'a> {
    #[serde(rename = "type")]
    kind: Option<String>,
    role: Option<String>,
    #[serde(borrow)]
    content: Option<&'a RawValue>,
    #[serde(borrow)]
    output: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct ContentPart {
    #[serde(rename = "type")]
    kind: String,
}

impl OpenAiRequest {
    pub fn requirements(&self, endpoint: Operation) -> RouteRequirements {
        let mut capabilities = BTreeSet::from([endpoint.capability()]);
        let has_tools = match endpoint {
            Operation::Chat => self.nonempty_array("tools") || self.nonempty_array("functions"),
            Operation::Responses => self.nonempty_array("tools"),
            _ => false,
        };
        if has_tools {
            capabilities.insert(Capability::Tools);
        }
        if self.has_image_content(endpoint) {
            capabilities.insert(Capability::Vision);
        }
        if endpoint == Operation::Decisions
            && crate::protocol::decisions::DecisionParameters::parse(self)
                .is_ok_and(|parameters| parameters.has_images())
        {
            capabilities.insert(Capability::Vision);
        }
        let format = match endpoint {
            Operation::Chat => self
                .fields
                .get(crate::protocol::RESPONSE_FORMAT)
                .and_then(|value| serde_json::from_str::<Format>(value.get()).ok()),
            Operation::Responses => self
                .fields
                .get("text")
                .and_then(|value| serde_json::from_str::<TextConfiguration>(value.get()).ok())
                .and_then(|value| value.format),
            _ => None,
        };
        if format.is_some_and(|format| format.kind == "json_schema") {
            capabilities.insert(Capability::StructuredOutput);
        }
        RouteRequirements {
            model: self.model.clone(),
            capabilities,
            affinity: self.video_task.as_ref().map(|task| task.deployment.clone()),
            route_plan: self.route_plan.clone(),
        }
    }

    fn nonempty_array(&self, field: &str) -> bool {
        self.fields.get(field).is_some_and(|value| {
            serde_json::from_str::<Vec<IgnoredAny>>(value.get())
                .is_ok_and(|items| !items.is_empty())
        })
    }

    fn has_image_content(&self, endpoint: Operation) -> bool {
        let (field, image_kind) = match endpoint {
            Operation::Chat => ("messages", "image_url"),
            Operation::Responses => ("input", "input_image"),
            _ => return false,
        };
        let Some(items) = self
            .fields
            .get(field)
            .and_then(|value| serde_json::from_str::<Vec<&RawValue>>(value.get()).ok())
        else {
            return false;
        };
        items.into_iter().any(|item| {
            let Ok(item) = serde_json::from_str::<InputItemContent<'_>>(item.get()) else {
                return false;
            };
            let content = if endpoint == Operation::Chat {
                item.content
            } else {
                // Responses accepts omitted message types and multimodal tool outputs.
                // Tool definitions and call arguments are not image input content.
                match item.kind.as_deref() {
                    Some("message") => item.content,
                    None if item.role.is_some() => item.content,
                    Some("function_call_output" | "custom_tool_call_output") => item.output,
                    _ => None,
                }
            };
            content.is_some_and(|content| {
                serde_json::from_str::<Vec<&RawValue>>(content.get()).is_ok_and(|parts| {
                    parts.into_iter().any(|part| {
                        serde_json::from_str::<ContentPart>(part.get()).is_ok_and(|part| {
                            part.kind == image_kind
                                || (endpoint == Operation::Chat && part.kind == "file")
                        })
                    })
                })
            })
        })
    }
}
