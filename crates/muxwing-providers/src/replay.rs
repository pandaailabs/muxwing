//! Replay is an execution capability, not a consequence of a text-shaped path.
//! These selected request contracts describe client-executed functions. Unknown
//! vendor fields still pass through normally, but cannot authorize ambiguous replay.
use muxwing_core::{
    protocol::{
        chat::ChatParameters,
        responses::{
            ResponseInput, ResponseInputContent, ResponseInputItem, ResponseMessageContent,
            ResponseParameters,
        },
    },
    providers::{AttemptPolicy, OpenAiRequest, Operation},
};
use serde::Deserialize;
use serde_json::{Map, Value};

pub(crate) fn policy(operation: Operation, request: &OpenAiRequest) -> AttemptPolicy {
    let allow_ambiguous_replay = match operation {
        Operation::Chat => ChatParameters::parse(request).is_ok(),
        Operation::Decisions => {
            muxwing_core::protocol::decisions::DecisionParameters::parse(request).is_ok()
        }
        Operation::Responses => ResponseParameters::parse(request).is_ok_and(|parameters| {
            parameters.extensions.is_empty()
                // An opaque stored response can refer to prior hosted workflow state.
                && parameters.previous_response_id.is_none()
                && client_input(&parameters.input)
                && client_tools(request)
                && client_choice(request)
        }),
        Operation::Embeddings => request.fields.keys().all(|field| {
            matches!(
                field.as_str(),
                "input" | "dimensions" | "encoding_format" | "user" | "text_type"
            )
        }),
        _ => false,
    };
    AttemptPolicy {
        allow_ambiguous_replay,
    }
}

/// Input can introduce tools; opaque items cannot prove client-only execution.
/// Recognized client history is safe only without unknown item/content extensions.
fn client_input(input: &ResponseInput) -> bool {
    match input {
        ResponseInput::Text(_) => true,
        ResponseInput::Items(items) => items.iter().all(|item| match item {
            ResponseInputItem::Message(message) => {
                message.extensions.is_empty() && client_content(&message.content)
            }
            ResponseInputItem::FunctionCall(call) => call.extensions.is_empty(),
            ResponseInputItem::FunctionCallOutput(output) => {
                output.extensions.is_empty() && client_content(&output.output)
            }
            ResponseInputItem::Reasoning(reasoning) => reasoning.extensions.is_empty(),
            ResponseInputItem::Unsupported(_) => false,
        }),
    }
}

fn client_content(content: &ResponseMessageContent) -> bool {
    match content {
        ResponseMessageContent::Text(_) => true,
        ResponseMessageContent::Parts(parts) => parts.iter().all(|part| match part {
            ResponseInputContent::Text(text) => text.extensions.is_empty(),
            ResponseInputContent::Image(image) => image.extensions.is_empty(),
            ResponseInputContent::Unsupported(_) => false,
        }),
    }
}

fn client_tools(request: &OpenAiRequest) -> bool {
    request.fields.get("tools").is_none_or(|raw| {
        serde_json::from_str::<Option<Vec<ClientTool>>>(raw.get()).is_ok_and(|tools| {
            tools.is_none_or(|tools| tools.iter().all(|tool| !tool.name().is_empty()))
        })
    })
}

fn client_choice(request: &OpenAiRequest) -> bool {
    request.fields.get("tool_choice").is_none_or(|raw| {
        serde_json::from_str::<Option<ClientChoice>>(raw.get()).is_ok_and(|choice| match choice {
            None => true,
            Some(ClientChoice::Mode(mode)) => matches!(
                mode,
                ChoiceMode::Auto | ChoiceMode::None | ChoiceMode::Required
            ),
            Some(ClientChoice::Named(named)) => !named.name().is_empty(),
        })
    })
}

/// Function JSON Schema is opaque payload; it cannot activate a hosted tool.
/// Extensions beside the schema, including server/container settings, are rejected.
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum ClientTool {
    Function {
        name: String,
        #[serde(rename = "description")]
        _description: Option<String>,
        #[serde(rename = "parameters")]
        _parameters: Option<Map<String, Value>>,
        #[serde(rename = "strict")]
        _strict: Option<bool>,
    },
    Custom {
        name: String,
        #[serde(rename = "description")]
        _description: Option<String>,
        #[serde(rename = "format")]
        _format: Option<CustomFormat>,
    },
}
impl ClientTool {
    fn name(&self) -> &str {
        match self {
            Self::Function { name, .. } | Self::Custom { name, .. } => name,
        }
    }
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum CustomFormat {
    Text,
    Grammar {
        #[serde(rename = "syntax")]
        _syntax: GrammarSyntax,
        #[serde(rename = "definition")]
        _definition: String,
    },
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum GrammarSyntax {
    Lark,
    Regex,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum ClientChoice {
    Mode(ChoiceMode),
    Named(NamedChoice),
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ChoiceMode {
    Auto,
    None,
    Required,
}
#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum NamedChoice {
    Function { name: String },
    Custom { name: String },
}
impl NamedChoice {
    fn name(&self) -> &str {
        match self {
            Self::Function { name } | Self::Custom { name } => name,
        }
    }
}
