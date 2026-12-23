//! Selected Responses wire types from the pinned OpenAI 2.3.0 contract.
//! Native adapters decide which semantics they can implement; unknown fields remain visible.
use crate::providers::{AdapterError, OpenAiRequest};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

mod validation;
pub use validation::{reasoning_effort, validate_common_parameters};

pub type Extensions = BTreeMap<String, Value>;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ResponseParameters {
    pub input: ResponseInput,
    pub instructions: Option<String>,
    pub max_output_tokens: Option<i32>,
    pub temperature: Option<f32>,
    pub top_p: Option<f32>,
    pub tools: Option<Vec<ResponseTool>>,
    pub tool_choice: Option<ResponseToolChoice>,
    pub parallel_tool_calls: Option<bool>,
    pub text: Option<ResponseTextConfiguration>,
    pub metadata: Option<BTreeMap<String, String>>,
    pub store: Option<bool>,
    pub previous_response_id: Option<String>,
    pub reasoning: Option<Value>,
    pub include: Option<Vec<String>>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

impl ResponseParameters {
    pub fn parse(request: &OpenAiRequest) -> Result<Self, AdapterError> {
        let fields =
            serde_json::to_value(&request.fields).map_err(|_| AdapterError::InvalidRequest)?;
        serde_json::from_value(fields).map_err(|_| AdapterError::InvalidRequest)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum ResponseInput {
    Text(String),
    Items(Vec<ResponseInputItem>),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum ResponseInputItem {
    Message(ResponseInputMessage),
    FunctionCall(ResponseFunctionCall),
    FunctionCallOutput(ResponseFunctionCallOutput),
    Reasoning(ResponseReasoningItem),
    Unsupported(Value),
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MessageRole {
    User,
    Assistant,
    System,
    Developer,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum MessageType {
    #[serde(rename = "message")]
    Message,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ResponseInputMessage {
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<MessageType>,
    pub role: MessageRole,
    pub content: ResponseMessageContent,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<ResponseItemStatus>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum ResponseMessageContent {
    Text(String),
    Parts(Vec<ResponseInputContent>),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum ResponseInputContent {
    Text(ResponseTextContent),
    Image(ResponseImageContent),
    Unsupported(Value),
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResponseTextType {
    InputText,
    OutputText,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ResponseTextContent {
    #[serde(rename = "type")]
    pub kind: ResponseTextType,
    pub text: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub annotations: Vec<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logprobs: Option<Vec<Value>>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum ImageType {
    #[serde(rename = "input_image")]
    InputImage,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ResponseImageContent {
    #[serde(rename = "type")]
    pub kind: ImageType,
    pub image_url: Option<String>,
    pub file_id: Option<String>,
    pub detail: Option<super::chat::ImageDetail>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum FunctionCallType {
    #[serde(rename = "function_call")]
    FunctionCall,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ResponseFunctionCall {
    #[serde(rename = "type")]
    pub kind: FunctionCallType,
    pub call_id: String,
    pub name: String,
    pub arguments: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<ResponseItemStatus>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum FunctionCallOutputType {
    #[serde(rename = "function_call_output")]
    FunctionCallOutput,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ResponseFunctionCallOutput {
    #[serde(rename = "type")]
    pub kind: FunctionCallOutputType,
    pub call_id: String,
    pub output: ResponseMessageContent,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
pub enum ReasoningType {
    #[serde(rename = "reasoning")]
    Reasoning,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ResponseReasoningItem {
    #[serde(rename = "type")]
    pub kind: ReasoningType,
    pub id: String,
    pub summary: Vec<ResponseReasoningSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<Vec<ResponseReasoningText>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encrypted_content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status: Option<ResponseItemStatus>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResponseReasoningSummary {
    SummaryText { text: String },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResponseReasoningText {
    ReasoningText { text: String },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum ResponseTool {
    Function(ResponseFunctionTool),
    Unsupported(Value),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ResponseFunctionTool {
    #[serde(rename = "type")]
    pub kind: super::chat::FunctionToolType,
    pub name: String,
    pub description: Option<String>,
    pub parameters: Option<Value>,
    pub strict: Option<bool>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum ResponseToolChoice {
    Mode(ResponseToolChoiceMode),
    Named(ResponseNamedToolChoice),
    Unsupported(Value),
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResponseToolChoiceMode {
    Auto,
    None,
    Required,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ResponseNamedToolChoice {
    #[serde(rename = "type")]
    pub kind: super::chat::FunctionToolType,
    pub name: String,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ResponseTextConfiguration {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub format: Option<ResponseTextFormat>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResponseTextFormat {
    Text,
    JsonObject,
    JsonSchema {
        name: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        description: Option<String>,
        schema: Value,
        strict: Option<bool>,
    },
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResponseItemStatus {
    InProgress,
    Completed,
    Incomplete,
}

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResponseStatus {
    InProgress,
    Completed,
    Incomplete,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResponseSnapshot {
    pub id: String,
    pub object: ResponseObject,
    pub created_at: u64,
    pub completed_at: Option<u64>,
    pub status: ResponseStatus,
    pub access_programs: Option<Value>,
    pub error: Option<Value>,
    pub incomplete_details: Option<ResponseIncompleteDetails>,
    pub instructions: Option<String>,
    pub model: String,
    pub output: Vec<ResponseOutputItem>,
    pub parallel_tool_calls: bool,
    pub previous_response_id: Option<String>,
    pub store: bool,
    pub temperature: Option<f32>,
    pub top_p: Option<f32>,
    pub tool_choice: ResponseToolChoice,
    pub tools: Vec<ResponseTool>,
    pub text: ResponseTextConfiguration,
    pub metadata: BTreeMap<String, String>,
    pub max_output_tokens: Option<i32>,
    pub usage: Option<ResponseUsage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub muxwing: Option<ResponseProviderMetadata>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResponseProviderMetadata {
    pub provider_usage: Value,
}

#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum ResponseOutputItem {
    Message(ResponseOutputMessage),
    FunctionCall(ResponseFunctionCall),
    Reasoning(ResponseReasoningItem),
}

#[derive(Clone, Debug, Serialize)]
pub struct ResponseOutputMessage {
    #[serde(rename = "type")]
    pub kind: MessageType,
    pub role: ResponseOutputRole,
    pub id: String,
    pub status: ResponseItemStatus,
    pub content: Vec<ResponseOutputContent>,
    #[serde(flatten)]
    pub extensions: Extensions,
}

#[derive(Clone, Debug, Serialize)]
pub enum ResponseOutputRole {
    #[serde(rename = "assistant")]
    Assistant,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ResponseOutputContent {
    OutputText {
        text: String,
        annotations: Vec<Value>,
        logprobs: Vec<Value>,
    },
}

#[derive(Clone, Debug, Serialize)]
pub enum ResponseObject {
    #[serde(rename = "response")]
    Response,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResponseIncompleteDetails {
    pub reason: ResponseIncompleteReason,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ResponseIncompleteReason {
    MaxOutputTokens,
    ContentFilter,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResponseUsage {
    pub input_tokens: u64,
    pub input_tokens_details: ResponseInputTokenDetails,
    pub output_tokens: u64,
    pub output_tokens_details: ResponseOutputTokenDetails,
    pub total_tokens: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResponseInputTokenDetails {
    pub cached_tokens: u64,
    pub cache_write_tokens: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResponseOutputTokenDetails {
    pub reasoning_tokens: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ResponseEvent {
    pub sequence_number: u64,
    #[serde(flatten)]
    pub kind: ResponseEventKind,
}

#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type")]
pub enum ResponseEventKind {
    #[serde(rename = "response.created")]
    Created { response: ResponseSnapshot },
    #[serde(rename = "response.in_progress")]
    InProgress { response: ResponseSnapshot },
    #[serde(rename = "response.completed")]
    Completed { response: ResponseSnapshot },
    #[serde(rename = "response.incomplete")]
    Incomplete { response: ResponseSnapshot },
    #[serde(rename = "response.output_item.added")]
    OutputItemAdded {
        output_index: usize,
        item: ResponseOutputItem,
    },
    #[serde(rename = "response.output_item.done")]
    OutputItemDone {
        output_index: usize,
        item: ResponseOutputItem,
    },
    #[serde(rename = "response.content_part.added")]
    ContentPartAdded {
        item_id: String,
        output_index: usize,
        content_index: usize,
        part: ResponseOutputContent,
    },
    #[serde(rename = "response.content_part.done")]
    ContentPartDone {
        item_id: String,
        output_index: usize,
        content_index: usize,
        part: ResponseOutputContent,
    },
    #[serde(rename = "response.output_text.delta")]
    OutputTextDelta {
        item_id: String,
        output_index: usize,
        content_index: usize,
        delta: String,
        logprobs: Vec<Value>,
    },
    #[serde(rename = "response.output_text.done")]
    OutputTextDone {
        item_id: String,
        output_index: usize,
        content_index: usize,
        text: String,
        logprobs: Vec<Value>,
    },
    #[serde(rename = "response.function_call_arguments.delta")]
    FunctionCallArgumentsDelta {
        item_id: String,
        output_index: usize,
        delta: String,
    },
    #[serde(rename = "response.function_call_arguments.done")]
    FunctionCallArgumentsDone {
        item_id: String,
        output_index: usize,
        arguments: String,
    },
    #[serde(rename = "response.reasoning_text.delta")]
    ReasoningTextDelta {
        item_id: String,
        output_index: usize,
        content_index: usize,
        delta: String,
    },
    #[serde(rename = "response.reasoning_text.done")]
    ReasoningTextDone {
        item_id: String,
        output_index: usize,
        content_index: usize,
        text: String,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn parameters(input: Value) -> ResponseParameters {
        let request = serde_json::from_value(json!({
            "model":"test", "input":input, "store":false,
            "future_semantics":{"enabled":true}
        }))
        .unwrap();
        ResponseParameters::parse(&request).unwrap()
    }

    #[test]
    fn input_union_preserves_easy_messages_full_history_and_unknown_items() {
        let input = json!([
            {"role":"user","content":"Hello"},
            {"type":"reasoning","id":"rs_1","summary":[],"extra_content":{"google":{"parts":[{"thoughtSignature":"AQID"}]}}},
            {"type":"function_call","id":"fc_1","status":"completed","call_id":"call_1","name":"run","arguments":"{}"},
            {"type":"function_call_output","call_id":"call_1","output":"42"},
            {"type":"future_action","payload":{"opaque":true}}
        ]);
        let value = parameters(input.clone());
        let ResponseInput::Items(items) = value.input else {
            panic!("items")
        };
        assert!(matches!(items[0], ResponseInputItem::Message(_)));
        assert!(matches!(items[1], ResponseInputItem::Reasoning(_)));
        assert!(matches!(items[2], ResponseInputItem::FunctionCall(_)));
        assert!(matches!(items[3], ResponseInputItem::FunctionCallOutput(_)));
        assert!(matches!(&items[4], ResponseInputItem::Unsupported(v) if *v == input[4]));
        let ResponseInputItem::Reasoning(item) = &items[1] else {
            unreachable!()
        };
        assert_eq!(item.extensions["extra_content"], input[1]["extra_content"]);
        assert_eq!(
            value.extensions["future_semantics"],
            json!({"enabled":true})
        );
    }

    #[test]
    fn unknown_tools_and_content_cannot_be_mistaken_for_selected_semantics() {
        let request = serde_json::from_value(json!({"model":"test","input":[
            {"role":"user","content":[{"type":"input_file","file_id":"file_1"}]}
        ],"tools":[{"type":"web_search"}],"tool_choice":{"type":"allowed_tools","tools":[]}}))
        .unwrap();
        let value = ResponseParameters::parse(&request).unwrap();
        let ResponseInput::Items(items) = value.input else {
            panic!("items")
        };
        let ResponseInputItem::Message(message) = &items[0] else {
            panic!("message")
        };
        let ResponseMessageContent::Parts(parts) = &message.content else {
            panic!("parts")
        };
        assert!(matches!(parts[0], ResponseInputContent::Unsupported(_)));
        assert!(matches!(
            value.tools.unwrap()[0],
            ResponseTool::Unsupported(_)
        ));
        assert!(matches!(
            value.tool_choice,
            Some(ResponseToolChoice::Unsupported(_))
        ));
    }
}
