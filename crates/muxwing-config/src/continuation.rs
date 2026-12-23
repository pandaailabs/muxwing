use anyhow::{Context, Result};
use base64::{Engine, engine::general_purpose::STANDARD};
use muxwing_core::{
    credentials::{CredentialResolver, SecretRef},
    providers::ContinuationKeys,
};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

/// New responses use the active key; retained keys decrypt existing history.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ContinuationConfig {
    pub active_key_id: String,
    pub keys: BTreeMap<String, SecretRef>,
}

impl ContinuationConfig {
    pub(crate) fn prepare(
        &self,
        resolver: &dyn CredentialResolver,
    ) -> Result<Arc<ContinuationKeys>> {
        let keys = self
            .keys
            .iter()
            .map(|(id, reference)| {
                let secret = resolver.resolve(reference)?;
                let bytes = STANDARD.decode(secret.expose()).map_err(|_| {
                    anyhow::anyhow!("continuation key must be a base64-encoded 32-byte key")
                })?;
                let key: [u8; 32] = bytes.try_into().map_err(|_| {
                    anyhow::anyhow!("continuation key must be a base64-encoded 32-byte key")
                })?;
                Ok((id.clone(), key))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        ContinuationKeys::new(self.active_key_id.clone(), keys)
            .map(Arc::new)
            .map_err(anyhow::Error::msg)
            .context("invalid continuation configuration")
    }
}
