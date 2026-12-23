//! Resource identity is independent of routing weights and configuration revision.
use crate::Config;
use anyhow::{Result, ensure};
use muxwing_core::{
    credentials::SecretRef,
    domain::DeploymentId,
    providers::{AdapterResolver, FallbackScope, Operation},
};
use sha2::{Digest, Sha256};

// Rewrapping the same key changes HPKE randomness and kid, not target health.
// Preserve the previous serialized identity for all legacy sources.
#[derive(serde::Serialize)]
#[serde(untagged)]
enum CredentialIdentity<'a> {
    Legacy(&'a SecretRef),
    Encrypted { credential_version: u64 },
}
impl<'a> From<&'a SecretRef> for CredentialIdentity<'a> {
    fn from(reference: &'a SecretRef) -> Self {
        match reference {
            SecretRef::Encrypted(s) => Self::Encrypted {
                credential_version: s.credential_version,
            },
            other => Self::Legacy(other),
        }
    }
}
#[derive(serde::Serialize)]
struct AccessIdentity<'a> {
    client_id: CredentialIdentity<'a>,
    client_secret: CredentialIdentity<'a>,
}

impl Config {
    fn resource_binding(&self, id: &DeploymentId, operation: Operation) -> Result<String> {
        let deployment = &self.deployments[id];
        let account = &self.accounts[&deployment.account];
        let provider = &self.providers[&account.provider];
        digest(&(
            provider.kind,
            provider.endpoint(operation).base_url.as_str(),
            &deployment.model,
            &account.options,
        ))
    }

    pub fn target_binding(&self, id: &DeploymentId, operation: Operation) -> Result<String> {
        let deployment = &self.deployments[id];
        let account = &self.accounts[&deployment.account];
        digest(&(
            self.resource_binding(id, operation)?,
            &account.provider,
            &deployment.account,
            account.credential_generation,
        ))
    }

    /// Circuit health follows the configured target, credential reference and
    /// discovery identity, independently of weights, revision and breaker policy.
    /// Changing a mounted credential's contents requires incrementing the account's
    /// `credential_generation`; reading secret contents is outside this identity.
    pub fn circuit_binding(&self, id: &DeploymentId, operation: Operation) -> Result<String> {
        let deployment = &self.deployments[id];
        let account = &self.accounts[&deployment.account];
        let provider = &self.providers[&account.provider];
        let identity = (
            self.target_binding(id, operation)?,
            CredentialIdentity::from(&account.credential),
            provider.endpoint(operation).discovery,
        );
        match &account.cloudflare_access {
            Some(access) => digest(&(
                identity,
                AccessIdentity {
                    client_id: (&access.client_id).into(),
                    client_secret: (&access.client_secret).into(),
                },
            )),
            None => digest(&identity),
        }
    }

    pub(crate) fn validate_fallback_scopes(&self, adapters: &dyn AdapterResolver) -> Result<()> {
        for (alias, group) in &self.models {
            for operation in Operation::ALL {
                let candidates: Vec<_> = group
                    .deployments
                    .iter()
                    .filter(|id| {
                        self.deployments[*id]
                            .capabilities
                            .contains(&operation.capability())
                    })
                    .collect();
                for id in &candidates {
                    let account = &self.accounts[&self.deployments[*id].account];
                    let kind = self.providers[&account.provider].kind;
                    if adapters.resolve(kind, operation).is_some_and(|adapter| {
                        adapter.fallback_scope() == FallbackScope::UpstreamResource
                    }) {
                        let expected = self.resource_binding(id, operation)?;
                        for candidate in &candidates {
                            ensure!(
                                self.resource_binding(candidate, operation)? == expected,
                                "model {alias}: fallback changes a provider-bound application resource"
                            );
                        }
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}

fn digest(value: &impl serde::Serialize) -> Result<String> {
    Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(value)?)))
}
