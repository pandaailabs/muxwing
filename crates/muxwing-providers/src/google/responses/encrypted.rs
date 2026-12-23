//! Authenticated, caller- and target-bound native state in standard Responses items.
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use google_cloud_aiplatform_v1::model::{Part, part::Data};
use muxwing_core::{
    protocol::responses::*,
    providers::{AdapterError, ContinuationKeys},
};
use ring::{
    aead,
    rand::{SecureRandom, SystemRandom},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::HashSet, sync::Arc};

const PREFIX: &str = "igc1.";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Header {
    version: u8,
    provider: String,
    kid: String,
    target_binding: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    header: Header,
    nonce: String,
    ciphertext: String,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload {
    parts: Vec<Part>,
    // The next visible item is replaced, never appended a second time. Function
    // call IDs are authenticated too, since native Part has no OpenAI call ID.
    projection: Option<Value>,
    summary: Vec<ResponseReasoningSummary>,
}

pub(super) struct Crypto {
    pub(super) caller: String,
    pub(super) target: String,
    pub(super) keys: Arc<ContinuationKeys>,
}

fn envelope(value: &str) -> Result<Envelope, AdapterError> {
    let bytes = URL_SAFE_NO_PAD
        .decode(
            value
                .strip_prefix(PREFIX)
                .ok_or(AdapterError::InvalidRequest)?,
        )
        .map_err(|_| AdapterError::InvalidRequest)?;
    let envelope: Envelope =
        serde_json::from_slice(&bytes).map_err(|_| AdapterError::InvalidRequest)?;
    if envelope.header.version != 1
        || envelope.header.provider != "google"
        || envelope.header.kid.is_empty()
        || envelope.header.kid.len() > 64
        || envelope.header.target_binding.is_empty()
        || envelope.header.target_binding.len() > 512
    {
        return Err(AdapterError::InvalidRequest);
    }
    Ok(envelope)
}

/// Untrusted header only narrows an already authorized route; preparation must
/// authenticate it with the pinned keyring, actual caller and selected target.
pub(super) fn binding(value: &str) -> Result<Option<String>, AdapterError> {
    if !value.starts_with(PREFIX) {
        return Ok(None);
    }
    Ok(Some(envelope(value)?.header.target_binding))
}

impl Crypto {
    pub(super) fn seal(
        &self,
        part: Part,
        visible: Option<&ResponseOutputItem>,
        summary: Vec<ResponseReasoningSummary>,
    ) -> Result<ResponseOutputItem, AdapterError> {
        let header = Header {
            version: 1,
            provider: "google".into(),
            kid: self.keys.active_key_id().into(),
            target_binding: self.target.clone(),
        };
        let key = self
            .keys
            .key(&header.kid)
            .ok_or(AdapterError::InvalidResponse)?;
        let key = aead::LessSafeKey::new(
            aead::UnboundKey::new(&aead::AES_256_GCM, key)
                .map_err(|_| AdapterError::InvalidResponse)?,
        );
        let mut nonce = [0u8; 12];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| AdapterError::InvalidResponse)?;
        let projection = visible
            .map(|item| serde_json::to_value(item).map_err(|_| AdapterError::InvalidResponse))
            .transpose()?
            .map(|value| projection(&value))
            .transpose()?;
        let mut ciphertext = serde_json::to_vec(&Payload {
            parts: vec![part],
            projection,
            summary: summary.clone(),
        })
        .map_err(|_| AdapterError::InvalidResponse)?;
        let aad = serde_json::to_vec(&(&header, &self.caller))
            .map_err(|_| AdapterError::InvalidResponse)?;
        key.seal_in_place_append_tag(
            aead::Nonce::assume_unique_for_key(nonce),
            aead::Aad::from(aad),
            &mut ciphertext,
        )
        .map_err(|_| AdapterError::InvalidResponse)?;
        let envelope = Envelope {
            header,
            nonce: URL_SAFE_NO_PAD.encode(nonce),
            ciphertext: URL_SAFE_NO_PAD.encode(ciphertext),
        };
        let encoded = serde_json::to_vec(&envelope).map_err(|_| AdapterError::InvalidResponse)?;
        Ok(ResponseOutputItem::Reasoning(ResponseReasoningItem {
            kind: ReasoningType::Reasoning,
            id: format!("rs_{}", uuid::Uuid::new_v4().simple()),
            summary,
            content: None,
            encrypted_content: Some(format!("{PREFIX}{}", URL_SAFE_NO_PAD.encode(encoded))),
            status: Some(ResponseItemStatus::Completed),
            extensions: Default::default(),
        }))
    }

    fn open(
        &self,
        value: &str,
        seen: &mut HashSet<(String, [u8; 12])>,
    ) -> Result<Payload, AdapterError> {
        let envelope = envelope(value)?;
        if envelope.header.target_binding != self.target {
            return Err(AdapterError::InvalidRequest);
        }
        let key = self
            .keys
            .key(&envelope.header.kid)
            .ok_or(AdapterError::InvalidRequest)?;
        let key = aead::LessSafeKey::new(
            aead::UnboundKey::new(&aead::AES_256_GCM, key)
                .map_err(|_| AdapterError::InvalidRequest)?,
        );
        let nonce: [u8; 12] = URL_SAFE_NO_PAD
            .decode(envelope.nonce)
            .map_err(|_| AdapterError::InvalidRequest)?
            .try_into()
            .map_err(|_| AdapterError::InvalidRequest)?;
        if !seen.insert((envelope.header.kid.clone(), nonce)) {
            return Err(AdapterError::InvalidRequest);
        }
        let mut ciphertext = URL_SAFE_NO_PAD
            .decode(envelope.ciphertext)
            .map_err(|_| AdapterError::InvalidRequest)?;
        let aad = serde_json::to_vec(&(&envelope.header, &self.caller))
            .map_err(|_| AdapterError::InvalidRequest)?;
        let plaintext = key
            .open_in_place(
                aead::Nonce::assume_unique_for_key(nonce),
                aead::Aad::from(aad),
                &mut ciphertext,
            )
            .map_err(|_| AdapterError::InvalidRequest)?;
        serde_json::from_slice(plaintext).map_err(|_| AdapterError::InvalidRequest)
    }

    /// Restore before image URL discovery or any upstream I/O.
    pub(super) fn restore(&self, parameters: &mut ResponseParameters) -> Result<(), AdapterError> {
        let ResponseInput::Items(items) = &mut parameters.input else {
            return Ok(());
        };
        let mut source = std::mem::take(items).into_iter();
        let mut seen = HashSet::new();
        while let Some(mut item) = source.next() {
            let ResponseInputItem::Reasoning(reasoning) = &mut item else {
                items.push(item);
                continue;
            };
            let Some(encrypted) = &reasoning.encrypted_content else {
                items.push(item);
                continue;
            };
            if reasoning.content.is_some() || !reasoning.extensions.is_empty() {
                return Err(AdapterError::InvalidRequest);
            }
            let payload = self.open(encrypted, &mut seen)?;
            if serde_json::to_value(&reasoning.summary).ok()
                != serde_json::to_value(&payload.summary).ok()
            {
                return Err(AdapterError::InvalidRequest);
            }
            let extra = super::super::continuation::encode_parts(payload.parts.clone())?;
            if let Some(expected) = payload.projection {
                let mut visible = source.next().ok_or(AdapterError::InvalidRequest)?;
                let value =
                    serde_json::to_value(&visible).map_err(|_| AdapterError::InvalidRequest)?;
                if projection(&value)? != expected {
                    return Err(AdapterError::InvalidRequest);
                }
                let extensions = match &mut visible {
                    ResponseInputItem::Message(message) => &mut message.extensions,
                    ResponseInputItem::FunctionCall(call) => &mut call.extensions,
                    _ => return Err(AdapterError::InvalidRequest),
                };
                if !extensions.is_empty() {
                    return Err(AdapterError::InvalidRequest);
                }
                extensions.insert("extra_content".into(), extra);
                items.push(visible);
            } else {
                // Reuse the existing native restore validator internally. The
                // decrypted text is never re-serialized into a public response.
                reasoning.encrypted_content = None;
                reasoning.summary.clear();
                let text = payload
                    .parts
                    .iter()
                    .filter_map(|part| match &part.data {
                        Some(Data::Text(text)) => Some(text.as_str()),
                        _ => None,
                    })
                    .collect::<String>();
                reasoning.content = (!text.is_empty())
                    .then_some(vec![ResponseReasoningText::ReasoningText { text }]);
                reasoning.extensions.insert("extra_content".into(), extra);
                items.push(item);
            }
        }
        Ok(())
    }
}

fn projection(value: &Value) -> Result<Value, AdapterError> {
    match value.get("type").and_then(Value::as_str) {
        Some("function_call") => Ok(
            json!({"type":"function_call", "call_id":value.get("call_id").ok_or(AdapterError::InvalidRequest)?, "name":value.get("name").ok_or(AdapterError::InvalidRequest)?, "arguments":serde_json::from_str::<Value>(value.get("arguments").and_then(Value::as_str).ok_or(AdapterError::InvalidRequest)?).map_err(|_| AdapterError::InvalidRequest)?}),
        ),
        Some("message") | None
            if value.get("role").and_then(Value::as_str) == Some("assistant") =>
        {
            let text = match value.get("content") {
                Some(Value::String(text)) => text.clone(),
                Some(Value::Array(parts)) => parts
                    .iter()
                    .map(|part| {
                        if !matches!(
                            part.get("type").and_then(Value::as_str),
                            Some("input_text" | "output_text")
                        ) {
                            return Err(AdapterError::InvalidRequest);
                        }
                        part.get("text")
                            .and_then(Value::as_str)
                            .ok_or(AdapterError::InvalidRequest)
                    })
                    .collect::<Result<String, _>>()?,
                _ => return Err(AdapterError::InvalidRequest),
            };
            Ok(json!({"type":"message", "role":"assistant", "text":text}))
        }
        _ => Err(AdapterError::InvalidRequest),
    }
}
