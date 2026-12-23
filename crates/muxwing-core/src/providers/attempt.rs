//! Per-attempt preparation and completion keep native workflows bound to routing.
use super::{AdapterContext, AdapterError, ResponseDecoder, UpstreamCredential, UpstreamRequest};
use futures_util::future::BoxFuture;
use std::{collections::BTreeMap, sync::Arc, time::Instant};

/// Shared, versioned keys for provider-owned opaque continuation state.
/// Prepared with the configuration snapshot; raw keys are never serializable.
pub struct ContinuationKeys {
    active_key_id: String,
    keys: BTreeMap<String, [u8; 32]>,
}

impl ContinuationKeys {
    pub fn new(
        active_key_id: String,
        keys: BTreeMap<String, [u8; 32]>,
    ) -> Result<Self, &'static str> {
        if !keys.contains_key(&active_key_id) {
            return Err("continuation active key is missing");
        }
        if keys.keys().any(|id| {
            id.is_empty()
                || id.len() > 64
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        }) {
            return Err(
                "continuation key IDs must contain 1..=64 ASCII letters, digits, '-' or '_'",
            );
        }
        Ok(Self {
            active_key_id,
            keys,
        })
    }

    pub fn active_key_id(&self) -> &str {
        &self.active_key_id
    }

    pub fn key(&self, id: &str) -> Option<&[u8; 32]> {
        self.keys.get(id)
    }
}

pub struct PreparationContext<'a> {
    pub adapter: AdapterContext<'a>,
    /// Authenticated gateway caller, never supplied by the request body.
    pub caller: &'a str,
    pub continuation_keys: Option<Arc<ContinuationKeys>>,
    /// Stable account/resource binding for native continuation data.
    pub target_binding: &'a str,
    /// Pinned account credentials; long operations can refresh access tokens.
    pub credential: Arc<dyn UpstreamCredential>,
    pub deadline: Instant,
    pub max_event_bytes: usize,
    pub max_response_bytes: usize,
}

pub struct PreparedAttempt {
    pub request: UpstreamRequest,
    pub decoder: Box<dyn ResponseDecoder>,
}

pub enum AttemptPreparation<'a> {
    Ready(Result<PreparedAttempt, AdapterError>),
    Deferred(BoxFuture<'a, Result<PreparedAttempt, AdapterError>>),
}
