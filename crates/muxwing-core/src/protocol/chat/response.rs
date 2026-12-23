use super::*;

#[derive(Serialize)]
pub struct ChatResponse {
    pub id: String,
    pub object: ChatObject,
    pub created: u64,
    pub model: String,
    pub choices: Vec<ChatChoice>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Option<ChatUsage>>,
}
#[derive(Serialize)]
pub enum ChatObject {
    #[serde(rename = "chat.completion")]
    Completion,
    #[serde(rename = "chat.completion.chunk")]
    Chunk,
}
#[derive(Serialize)]
pub struct ChatChoice {
    pub index: i32,
    pub finish_reason: Option<FinishReason>,
    pub logprobs: Option<()>,
    #[serde(flatten)]
    pub body: ChoiceBody,
}
#[derive(Serialize)]
#[serde(untagged)]
pub enum ChoiceBody {
    Message { message: AssistantMessage },
    Delta { delta: AssistantMessage },
}
#[derive(Default, Serialize)]
pub struct AssistantMessage {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<AssistantRole>,
    pub content: Option<String>,
    pub refusal: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<Vec<ToolCall>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub function_call: Option<FunctionCall>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_content: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub extra_content: Option<Value>,
}
#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AssistantRole {
    Assistant,
}
#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    Stop,
    Length,
    ToolCalls,
    FunctionCall,
    ContentFilter,
}
#[derive(Serialize)]
pub struct ChatUsage {
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub total_tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_tokens_details: Option<PromptTokenDetails>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completion_tokens_details: Option<CompletionTokenDetails>,
}
#[derive(Serialize)]
pub struct PromptTokenDetails {
    pub cached_tokens: u64,
}
#[derive(Serialize)]
pub struct CompletionTokenDetails {
    pub reasoning_tokens: u64,
}
