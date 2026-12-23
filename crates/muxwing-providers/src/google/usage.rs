use muxwing_core::protocol::chat::{ChatUsage, CompletionTokenDetails, PromptTokenDetails};
use muxwing_core::providers::TokenUsage;
use serde_json::Value;

pub(super) fn observe(target: &mut TokenUsage, response: &Value) {
    let Some(usage) = response.get("usageMetadata").filter(|v| v.is_object()) else {
        return;
    };
    // Missing primary counts stay unknown. Optional subtotals have proto3 zero semantics.
    target.input = usage["promptTokenCount"]
        .as_u64()
        .and_then(|n| n.checked_add(usage["toolUsePromptTokenCount"].as_u64().unwrap_or(0)));
    target.output = usage["candidatesTokenCount"]
        .as_u64()
        .and_then(|n| n.checked_add(usage["thoughtsTokenCount"].as_u64().unwrap_or(0)));
    target.total = usage["totalTokenCount"].as_u64();
    target.cached = usage["cachedContentTokenCount"].as_u64();
    target.reasoning = usage["thoughtsTokenCount"].as_u64();
    target.raw = Some(usage.clone());
}

pub(super) fn openai(usage: &TokenUsage) -> Option<ChatUsage> {
    Some(ChatUsage {
        prompt_tokens: usage.input?,
        completion_tokens: usage.output?,
        total_tokens: usage.total?,
        prompt_tokens_details: usage
            .cached
            .map(|cached_tokens| PromptTokenDetails { cached_tokens }),
        completion_tokens_details: usage
            .reasoning
            .map(|reasoning_tokens| CompletionTokenDetails { reasoning_tokens }),
    })
}
