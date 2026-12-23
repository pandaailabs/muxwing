use anyhow::{Result, ensure};
use muxwing_core::providers::{OpenAiRequest, Operation};
use serde::{Deserialize, Serialize};

/// Standard parameters supplied only when the caller omits them.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RequestDefaults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chat: Option<ChatDefaults>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub responses: Option<ResponsesDefaults>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub images: Option<ImageDefaults>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub videos: Option<VideoDefaults>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ImageDefaults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quality: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct VideoDefaults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seconds: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ChatDefaults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<muxwing_core::protocol::chat::ReasoningEffort>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_completion_tokens: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<i32>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ResponsesDefaults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reasoning: Option<ReasoningDefaults>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct ReasoningDefaults {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub effort: Option<muxwing_core::protocol::chat::ReasoningEffort>,
}

impl RequestDefaults {
    pub fn is_empty(&self) -> bool {
        self.chat.as_ref().is_none_or(|value| {
            value.max_completion_tokens.is_none()
                && value.max_tokens.is_none()
                && value.reasoning_effort.is_none()
        }) && self.responses.as_ref().is_none_or(|value| {
            value.max_output_tokens.is_none()
                && value
                    .reasoning
                    .as_ref()
                    .is_none_or(|reasoning| reasoning.effort.is_none())
        }) && self
            .videos
            .as_ref()
            .is_none_or(|v| v.seconds.is_none() && v.size.is_none())
            && self.images.as_ref().is_none_or(|i| i.quality.is_none())
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if let Some(quality) = self
            .images
            .as_ref()
            .and_then(|images| images.quality.as_deref())
        {
            ensure!(
                matches!(
                    quality,
                    "auto" | "low" | "medium" | "high" | "standard" | "hd"
                ),
                "invalid image quality default"
            );
        }

        if let Some(videos) = &self.videos {
            ensure!(
                videos
                    .seconds
                    .as_ref()
                    .is_none_or(|v| v.parse::<u32>().is_ok_and(|n| (1..=60).contains(&n))),
                "video default seconds must be 1..=60"
            );
            ensure!(
                videos
                    .size
                    .as_ref()
                    .is_none_or(|v| muxwing_core::protocol::videos::dimensions(v).is_ok()),
                "video default size must be width x height"
            );
        }
        if let Some(chat) = &self.chat {
            ensure!(
                chat.max_completion_tokens.is_none() || chat.max_tokens.is_none(),
                "chat defaults may declare only one token limit"
            );
            for limit in [chat.max_completion_tokens, chat.max_tokens]
                .into_iter()
                .flatten()
            {
                ensure!(limit > 0, "chat default token limit must be positive");
            }
        }
        if let Some(responses) = &self.responses {
            ensure!(
                responses.max_output_tokens.is_none_or(|limit| limit >= 16),
                "responses default token limit must be at least 16"
            );
        }
        Ok(())
    }

    /// Apply a compiled policy before planning and capability selection. Presence
    /// includes explicit null; the two Chat token fields share one precedence rule.
    pub fn apply(&self, operation: Operation, request: &mut OpenAiRequest) {
        if matches!(
            operation,
            Operation::ImageGenerations | Operation::ImageEdits
        ) && let Some(quality) = self
            .images
            .as_ref()
            .and_then(|images| images.quality.as_ref())
        {
            request.fields.entry("quality".into()).or_insert_with(|| {
                serde_json::value::to_raw_value(quality).expect("image quality is valid JSON")
            });
        }

        if operation == Operation::VideoGenerations
            && let Some(videos) = &self.videos
        {
            for (key, value) in [
                ("seconds", videos.seconds.as_ref()),
                ("size", videos.size.as_ref()),
            ] {
                if let Some(value) = value {
                    request.fields.entry(key.into()).or_insert_with(|| {
                        serde_json::value::to_raw_value(value).expect("video default is a string")
                    });
                }
            }
        }
        if operation == Operation::Chat
            && let Some(effort) = self.chat.as_ref().and_then(|chat| chat.reasoning_effort)
        {
            request
                .fields
                .entry("reasoning_effort".into())
                .or_insert_with(|| {
                    serde_json::value::to_raw_value(&effort)
                        .expect("reasoning effort enum is valid JSON")
                });
        }
        if operation == Operation::Responses
            && let Some(effort) = self
                .responses
                .as_ref()
                .and_then(|responses| responses.reasoning.as_ref())
                .and_then(|reasoning| reasoning.effort)
        {
            use std::collections::btree_map::Entry;
            match request.fields.entry("reasoning".into()) {
                Entry::Vacant(entry) => {
                    entry.insert(
                        serde_json::value::to_raw_value(&serde_json::json!({"effort":effort}))
                            .expect("reasoning default is valid JSON"),
                    );
                }
                Entry::Occupied(mut entry) => {
                    // An explicit null suppresses defaults; an object may set a
                    // summary independently of effort. Never replace extensions.
                    if let Ok(mut fields) = serde_json::from_str::<
                        std::collections::BTreeMap<String, Box<serde_json::value::RawValue>>,
                    >(entry.get().get())
                        && !fields.contains_key("effort")
                    {
                        fields.insert(
                            "effort".into(),
                            serde_json::value::to_raw_value(&effort)
                                .expect("reasoning effort is valid JSON"),
                        );
                        entry.insert(
                            serde_json::value::to_raw_value(&fields)
                                .expect("reasoning fields are valid JSON"),
                        );
                    }
                }
            }
        }
        let selected = match operation {
            Operation::Chat
                if !request.fields.contains_key("max_completion_tokens")
                    && !request.fields.contains_key("max_tokens") =>
            {
                self.chat.as_ref().and_then(|chat| {
                    chat.max_completion_tokens
                        .map(|limit| ("max_completion_tokens", limit))
                        .or_else(|| chat.max_tokens.map(|limit| ("max_tokens", limit)))
                })
            }
            Operation::Responses => self.responses.as_ref().and_then(|responses| {
                responses
                    .max_output_tokens
                    .map(|limit| ("max_output_tokens", limit))
            }),
            _ => None,
        };
        if let Some((field, limit)) = selected {
            request.fields.entry(field.into()).or_insert_with(|| {
                serde_json::value::to_raw_value(&limit).expect("integer token limit is valid JSON")
            });
        }
    }
}
