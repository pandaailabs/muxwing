//! Application invocation contract: https://www.alibabacloud.com/help/en/model-studio/application-api-reference
use http::{
    HeaderMap, HeaderValue, Method,
    header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE},
};
use muxwing_core::{
    protocol::chat::{ChatContent, ChatMessage, ChatParameters, ContentPart},
    providers::{AdapterContext, AdapterError, OpenAiRequest, UpstreamRequest},
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub(super) const EXTENSION: &str = "dashscope_application";
pub(super) const SSE_HEADER: &str = "x-dashscope-sse";
const WORKSPACE_HEADER: &str = "x-dashscope-workspace";

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Options {
    pub session_id: Option<String>,
    pub binding: Option<String>,
    #[serde(default)]
    pub resume_legacy_session: bool,
    pub has_thoughts: Option<bool>,
    pub incremental_output: Option<bool>,
    pub rag_options: Option<Map<String, Value>>,
    pub biz_params: Option<Map<String, Value>>,
}

impl Options {
    pub fn parse(request: &OpenAiRequest) -> Result<Option<Self>, AdapterError> {
        request
            .fields
            .get(EXTENSION)
            .map(|raw| {
                let options: Self =
                    serde_json::from_str(raw.get()).map_err(|_| AdapterError::InvalidRequest)?;
                options.validate_binding()?;
                Ok(options)
            })
            .transpose()
    }

    fn validate_binding(&self) -> Result<(), AdapterError> {
        if self.resume_legacy_session {
            if self.session_id.is_none() || self.binding.is_some() {
                return Err(AdapterError::InvalidRequest);
            }
            // The gateway requires exactly one configured upstream target before routing.
            return Ok(());
        }
        if self.session_id.is_some() != self.binding.is_some() {
            return Err(AdapterError::UnsupportedParameter(
                "Session continuation requires session_id and binding from the previous application response",
            ));
        }
        if self.binding.as_ref().is_some_and(|binding| {
            binding.len() != 64 || !binding.bytes().all(|b| b.is_ascii_hexdigit())
        }) {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(())
    }
}

#[derive(Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct AccountOptions {
    pub workspace: Option<String>,
}

pub(super) struct Parameters {
    pub chat: ChatParameters,
    pub native: Options,
}

impl Parameters {
    pub fn parse(request: &OpenAiRequest) -> Result<Self, AdapterError> {
        let mut standard = request.clone();
        let native = Options::parse(request)?.unwrap_or_default();
        standard.fields.remove(EXTENSION);
        let chat = ChatParameters::parse(&standard)?;
        if chat.max_tokens.is_some()
            || chat.max_completion_tokens.is_some()
            || chat.temperature.is_some()
            || chat.top_p.is_some()
            || chat.stop.is_some()
            || chat.seed.is_some()
            || chat.presence_penalty.is_some()
            || chat.frequency_penalty.is_some()
            || chat.tools.is_some()
            || chat.tool_choice.is_some()
            || chat.functions.is_some()
            || chat.function_call.is_some()
            || chat.response_format.is_some()
            || chat.parallel_tool_calls.is_some()
            || chat.reasoning_effort.is_some()
            || chat.n.is_some_and(|n| n != 1)
        {
            return Err(AdapterError::UnsupportedParameter(
                "DashScope application model and tools are configured in the application",
            ));
        }
        if request.stream != Some(true) && chat.stream_options.is_some() {
            return Err(AdapterError::InvalidRequest);
        }
        Ok(Self { chat, native })
    }
}

#[derive(Serialize)]
struct Body {
    input: Input,
    parameters: NativeParameters,
}

#[derive(Serialize)]
struct Input {
    #[serde(skip_serializing_if = "Option::is_none")]
    prompt: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    messages: Option<Vec<Message>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    biz_params: Option<Map<String, Value>>,
}

#[derive(Serialize)]
struct NativeParameters {
    #[serde(skip_serializing_if = "Option::is_none")]
    incremental_output: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    has_thoughts: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rag_options: Option<Map<String, Value>>,
}

#[derive(Serialize)]
struct Message {
    role: Role,
    content: String,
}
#[derive(Serialize, PartialEq)]
#[serde(rename_all = "snake_case")]
enum Role {
    System,
    User,
    Assistant,
}

fn content(value: ChatContent) -> Result<String, AdapterError> {
    match value {
        ChatContent::Text(text) => Ok(text),
        ChatContent::Parts(parts) => parts
            .into_iter()
            .map(|part| match part {
                ContentPart::Text { text } => Ok(text),
                _ => Err(AdapterError::UnsupportedParameter(
                    "DashScope application accepts text messages",
                )),
            })
            .collect(),
    }
}

fn message(value: ChatMessage) -> Result<Message, AdapterError> {
    let (role, value) = match value {
        ChatMessage::System {
            content,
            name: None,
        } => (Role::System, content),
        ChatMessage::User {
            content,
            name: None,
        } => (Role::User, content),
        ChatMessage::Assistant {
            content: Some(content),
            tool_calls: None,
            function_call: None,
            extra_content: None,
            reasoning_content: None,
            refusal: None,
            audio: None,
            name: None,
        } => (Role::Assistant, content),
        _ => {
            return Err(AdapterError::UnsupportedParameter(
                "DashScope application accepts system, user and assistant text history",
            ));
        }
    };
    Ok(Message {
        role,
        content: content(value)?,
    })
}

pub(super) fn prepare(
    context: AdapterContext<'_>,
    request: &OpenAiRequest,
) -> Result<UpstreamRequest, AdapterError> {
    let options = Parameters::parse(request)?;
    let account: AccountOptions =
        serde_json::from_value(Value::Object(context.account_options.clone()))
            .map_err(|_| AdapterError::InvalidRequest)?;
    let app_id = context.upstream_model;
    if app_id.is_empty()
        || app_id.len() > 256
        || !app_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(AdapterError::InvalidRequest);
    }
    let mut messages: Vec<_> = options
        .chat
        .messages
        .into_iter()
        .map(message)
        .collect::<Result<_, _>>()?;
    if messages.is_empty() || messages.last().is_none_or(|m| m.role != Role::User) {
        return Err(AdapterError::InvalidRequest);
    }
    let mut input = Input {
        prompt: None,
        session_id: options.native.session_id,
        messages: None,
        biz_params: options.native.biz_params,
    };
    if let Some(session) = &input.session_id {
        // The native API ignores session_id when messages is also present.
        if session.trim().is_empty() || session.len() > 1024 || messages.len() != 1 {
            return Err(AdapterError::UnsupportedParameter(
                "Session continuation requires one user message; use full messages history without session_id",
            ));
        }
        input.prompt = Some(messages.remove(0).content);
    } else {
        input.messages = Some(messages);
    }
    let stream = request.stream == Some(true);
    if !stream && options.native.incremental_output.is_some() {
        return Err(AdapterError::InvalidRequest);
    }
    let body = Body {
        input,
        parameters: NativeParameters {
            incremental_output: stream.then_some(options.native.incremental_output.unwrap_or(true)),
            has_thoughts: options.native.has_thoughts,
            rag_options: options.native.rag_options,
        },
    };
    let mut headers = HeaderMap::new();
    let mut credential = HeaderValue::from_str(&format!("Bearer {}", context.credential.expose()))
        .map_err(|_| AdapterError::InvalidCredential)?;
    credential.set_sensitive(true);
    headers.insert(AUTHORIZATION, credential);
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(
        ACCEPT,
        HeaderValue::from_static(if stream {
            "text/event-stream"
        } else {
            "application/json"
        }),
    );
    if stream {
        headers.insert(SSE_HEADER, HeaderValue::from_static("enable"));
    }
    if let Some(workspace) = account.workspace {
        if workspace.trim().is_empty() {
            return Err(AdapterError::InvalidRequest);
        }
        headers.insert(
            WORKSPACE_HEADER,
            HeaderValue::from_str(&workspace).map_err(|_| AdapterError::InvalidRequest)?,
        );
    }
    Ok(UpstreamRequest {
        method: Method::POST,
        path: format!(
            "{}/apps/{app_id}/completion",
            context.base_url.path().trim_end_matches('/')
        ),
        headers,
        body: bytes::Bytes::from(
            serde_json::to_vec(&body).map_err(|_| AdapterError::InvalidRequest)?,
        )
        .into(),
    })
}
