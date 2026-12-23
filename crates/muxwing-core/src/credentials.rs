use serde::{Deserialize, Serialize};
use std::{fmt, path::PathBuf, sync::Arc};
use thiserror::Error;

#[derive(Clone, Deserialize, Serialize)]
#[serde(from = "SecretRefWire", into = "SecretRefWire")]
pub enum SecretRef {
    Env(String),
    File(PathBuf),
    Inline(String),
    Encrypted(EncryptedSecret),
}

/// Only ciphertext and public metadata belong in the serializable policy.
#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EncryptedSecret {
    pub kid: String,
    pub credential_version: u64,
    pub value: String,
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "source", rename_all = "snake_case", deny_unknown_fields)]
enum SecretRefWire {
    Env { name: String },
    File { name: PathBuf },
    Inline { value: String },
    Encrypted(EncryptedSecret),
}

impl From<SecretRefWire> for SecretRef {
    fn from(value: SecretRefWire) -> Self {
        match value {
            SecretRefWire::Env { name } => Self::Env(name),
            SecretRefWire::File { name } => Self::File(name),
            SecretRefWire::Inline { value } => Self::Inline(value),
            SecretRefWire::Encrypted(envelope) => Self::Encrypted(envelope),
        }
    }
}

impl From<SecretRef> for SecretRefWire {
    fn from(value: SecretRef) -> Self {
        match value {
            SecretRef::Env(name) => Self::Env { name },
            SecretRef::File(name) => Self::File { name },
            SecretRef::Inline(value) => Self::Inline { value },
            SecretRef::Encrypted(envelope) => Self::Encrypted(envelope),
        }
    }
}

impl fmt::Debug for SecretRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Env(name) => f.debug_tuple("Env").field(name).finish(),
            Self::File(path) => f.debug_tuple("File").field(path).finish(),
            Self::Inline(_) => f.write_str("Inline([REDACTED])"),
            Self::Encrypted(_) => f.write_str("Encrypted([REDACTED])"),
        }
    }
}

#[async_trait::async_trait]
pub trait UpstreamCredential: Send + Sync {
    async fn token(&self) -> Result<Secret, CredentialError>;

    /// Additional authentication for a specific origin, separate from the provider token.
    fn headers_for(&self, _url: &url::Url) -> Option<&http::HeaderMap> {
        None
    }
}

/// Never derives Debug/Serialize for credential contents.
#[derive(Clone)]
pub struct Secret(Arc<str>);

impl Secret {
    pub fn parse(value: &str, reference: &SecretRef) -> Result<Self, CredentialError> {
        let value = value.trim();
        if value.is_empty() || value.contains(['\r', '\n']) {
            return Err(CredentialError::unavailable(reference));
        }
        Ok(Self(Arc::from(value)))
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret([REDACTED])")
    }
}

#[async_trait::async_trait]
impl UpstreamCredential for Secret {
    async fn token(&self) -> Result<Secret, CredentialError> {
        Ok(self.clone())
    }
}

#[derive(Debug, Error)]
pub enum CredentialError {
    #[error("credential refresh failed: {0}")]
    Refresh(String),
    #[error("credential reference is unavailable or invalid: {reference}")]
    Unavailable { reference: String },
    #[error("invalid provider account options: {0}")]
    InvalidOptions(&'static str),
}

impl CredentialError {
    pub fn unavailable(reference: &SecretRef) -> Self {
        Self::Unavailable {
            reference: format!("{reference:?}"),
        }
    }
}

pub trait CredentialResolver: Send + Sync {
    /// Called while preparing configuration, never on the request data path.
    fn resolve(&self, reference: &SecretRef) -> Result<Secret, CredentialError>;

    /// Prepare reusable account authentication while validating a configuration snapshot.
    fn prepare(
        &self,
        _provider: crate::domain::ProviderKind,
        reference: &SecretRef,
        options: &crate::providers::ProviderOptions,
    ) -> Result<Arc<dyn UpstreamCredential>, CredentialError> {
        if !options.is_empty() {
            return Err(CredentialError::InvalidOptions(
                "account options require a provider implementation",
            ));
        }
        Ok(Arc::new(self.resolve(reference)?))
    }
}
