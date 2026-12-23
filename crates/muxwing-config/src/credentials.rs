use anyhow::{Result, ensure};
use http::{HeaderMap, HeaderValue};
use muxwing_core::credentials::{
    CredentialError, CredentialResolver, Secret, SecretRef, UpstreamCredential,
};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use url::{Origin, Url};

pub struct LocalCredentials;
impl CredentialResolver for LocalCredentials {
    fn resolve(&self, reference: &SecretRef) -> Result<Secret, CredentialError> {
        let value = match reference {
            SecretRef::Env(name) if name != crate::encryption::KEYRING_ENV => {
                std::env::var(name).ok()
            }
            SecretRef::Env(_) | SecretRef::Encrypted(_) => None,
            SecretRef::File(path) => std::fs::read_to_string(path).ok(),
            SecretRef::Inline(value) => Some(value.clone()),
        };
        Secret::parse(value.as_deref().unwrap_or(""), reference)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CloudflareAccess {
    pub client_id: SecretRef,
    pub client_secret: SecretRef,
}

impl CloudflareAccess {
    pub(crate) fn prepare(
        client_id: &SecretRef,
        client_secret: &SecretRef,
        provider: Arc<dyn UpstreamCredential>,
        base_url: &Url,
        resolver: &dyn CredentialResolver,
    ) -> Result<Arc<dyn UpstreamCredential>> {
        ensure!(
            base_url.scheme() == "https",
            "cloudflare_access requires an HTTPS provider base_url"
        );
        let mut headers = HeaderMap::with_capacity(2);
        for (name, reference) in [
            ("cf-access-client-id", client_id),
            ("cf-access-client-secret", client_secret),
        ] {
            let secret = resolver.resolve(reference)?;
            let mut value = HeaderValue::from_str(secret.expose())
                .map_err(|_| CredentialError::unavailable(reference))?;
            value.set_sensitive(true);
            headers.insert(name, value);
        }
        Ok(Arc::new(AccessCredential {
            provider,
            origin: base_url.origin(),
            headers,
        }))
    }
}

struct AccessCredential {
    provider: Arc<dyn UpstreamCredential>,
    origin: Origin,
    headers: HeaderMap,
}

#[async_trait::async_trait]
impl UpstreamCredential for AccessCredential {
    async fn token(&self) -> Result<Secret, CredentialError> {
        self.provider.token().await
    }

    fn headers_for(&self, url: &Url) -> Option<&HeaderMap> {
        (url.origin() == self.origin).then_some(&self.headers)
    }
}
