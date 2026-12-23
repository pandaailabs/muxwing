use super::*;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChatParameters {
    pub messages: Vec<ChatMessage>,
    pub max_tokens: Option<i32>,
    pub max_completion_tokens: Option<i32>,
    pub temperature: Option<f32>,
    pub top_p: Option<f32>,
    pub n: Option<i32>,
    pub stop: Option<StopSequences>,
    pub seed: Option<i32>,
    pub presence_penalty: Option<f32>,
    pub frequency_penalty: Option<f32>,
    pub tools: Option<Vec<FunctionTool>>,
    pub tool_choice: Option<ToolChoice>,
    pub functions: Option<Vec<FunctionDefinition>>,
    pub function_call: Option<FunctionChoice>,
    pub response_format: Option<ResponseFormat>,
    pub stream_options: Option<StreamOptions>,
    pub parallel_tool_calls: Option<bool>,
    pub reasoning_effort: Option<ReasoningEffort>,
}

#[derive(Clone, Copy, Debug, Deserialize, serde::Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum ReasoningEffort {
    None,
    Minimal,
    Low,
    Medium,
    High,
    Xhigh,
    Max,
}

impl ChatParameters {
    pub fn parse(
        request: &crate::providers::OpenAiRequest,
    ) -> Result<Self, crate::providers::AdapterError> {
        let fields = serde_json::to_value(&request.fields)
            .map_err(|_| crate::providers::AdapterError::InvalidRequest)?;
        serde_json::from_value(fields).map_err(|_| crate::providers::AdapterError::InvalidRequest)
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "role", rename_all = "snake_case", deny_unknown_fields)]
pub enum ChatMessage {
    System {
        content: ChatContent,
        name: Option<String>,
    },
    Developer {
        content: ChatContent,
        name: Option<String>,
    },
    User {
        content: ChatContent,
        name: Option<String>,
    },
    Assistant {
        content: Option<ChatContent>,
        tool_calls: Option<Vec<ToolCall>>,
        function_call: Option<Box<FunctionCall>>,
        extra_content: Option<Value>,
        reasoning_content: Option<String>,
        refusal: Option<String>,
        audio: Option<Value>,
        name: Option<String>,
    },
    Tool {
        tool_call_id: String,
        content: ChatContent,
    },
    Function {
        name: String,
        content: String,
    },
}

#[derive(Deserialize)]
#[serde(untagged)]
pub enum StopSequences {
    One(String),
    Many(Vec<String>),
}
impl StopSequences {
    pub fn into_vec(self) -> Vec<String> {
        match self {
            Self::One(v) => vec![v],
            Self::Many(v) => v,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamOptions {
    #[serde(default)]
    pub include_usage: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FunctionTool {
    #[serde(rename = "type")]
    pub kind: FunctionToolType,
    pub function: FunctionDefinition,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FunctionDefinition {
    pub name: String,
    pub description: Option<String>,
    pub parameters: Option<Value>,
    pub strict: Option<bool>,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolChoiceMode {
    Auto,
    None,
    Required,
}

#[derive(Deserialize)]
#[serde(untagged)]
pub enum ToolChoice {
    Mode(ToolChoiceMode),
    Named(NamedToolChoice),
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamedToolChoice {
    #[serde(rename = "type")]
    pub kind: FunctionToolType,
    pub function: FunctionName,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FunctionName {
    pub name: String,
}
#[derive(Deserialize)]
#[serde(untagged)]
pub enum FunctionChoice {
    Mode(ToolChoiceMode),
    Named(FunctionName),
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResponseFormat {
    Text,
    JsonObject,
    JsonSchema { json_schema: JsonSchema },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JsonSchema {
    pub name: String,
    pub description: Option<String>,
    pub strict: Option<bool>,
    pub schema: Value,
}
