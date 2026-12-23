//! Account keys are opened only while preparing a candidate snapshot. The
//! serializable Config, file digest and policy cache retain the original wire values.
mod crypto;
pub use crypto::{MAX_SECRET_BYTES, generate};

use crate::{Account, Config, Provider, credentials::CloudflareAccess};
use anyhow::{Result, anyhow, bail, ensure};
use muxwing_core::{
    credentials::{CredentialResolver, EncryptedSecret, SecretRef, UpstreamCredential},
    domain::{AccountId, ProviderId},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use zeroize::{Zeroize, Zeroizing};

pub const KEYRING_ENV: &str = "MUXWING_CREDENTIAL_KEYRING";

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialEncryption {
    pub require_encrypted: bool,
    /// Public X25519 keys indexed by kid. Older snapshots may omit the map.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub public_keys: BTreeMap<String, String>,
}

impl CredentialEncryption {
    /// An operator can pin the public key directly or use the reviewed configuration
    /// key with a fingerprint from the deployment. Never trust a new recipient
    /// supplied solely by the document being migrated.
    pub fn sealing_key<'a>(
        &'a self,
        kid: &str,
        pinned: Option<&'a str>,
        fingerprint: Option<&str>,
    ) -> Result<&'a str> {
        validate_kid(kid)?;
        let configured = self.public_keys.get(kid).map(String::as_str);
        ensure!(
            self.public_keys.is_empty() || configured.is_some(),
            "unknown public key identifier"
        );
        let key = configured
            .or(pinned)
            .ok_or_else(|| anyhow!("missing public key"))?;
        ensure!(
            pinned.is_some() || fingerprint.is_some(),
            "a trusted public key or fingerprint is required"
        );
        if let Some(pin) = pinned {
            ensure!(key == pin, "credential public key mismatch");
        }
        if let Some(pin) = fingerprint {
            ensure!(
                crypto::fingerprint(key)? == pin,
                "credential public key fingerprint mismatch"
            );
        }
        Ok(key)
    }
}

#[derive(Clone, Copy, Debug, Serialize, clap::ValueEnum)]
#[serde(rename_all = "snake_case")]
pub enum Field {
    Credential,
    ClientId,
    ClientSecret,
}

#[derive(Serialize)]
pub struct Scope {
    namespace: String,
    group: String,
    data_id: String,
}

impl Scope {
    pub fn new(namespace: &str, group: &str, data_id: &str) -> Self {
        Self {
            namespace: namespace.into(),
            group: group.into(),
            data_id: data_id.into(),
        }
    }
}

impl Default for Scope {
    fn default() -> Self {
        Self::new("local", "DEFAULT_GROUP", "muxwing.yaml")
    }
}

/// Stable identity shared with the offline tool. Provider includes every
/// endpoint override and discovery target, but no mutable weights or revision.
#[derive(Clone, Copy, Serialize)]
pub struct Binding<'a> {
    pub scope: &'a Scope,
    pub account: &'a AccountId,
    pub provider: &'a ProviderId,
    pub target: &'a Provider,
    pub field: Field,
}

pub fn validate_kid(kid: &str) -> Result<()> {
    ensure!(
        (1..=64).contains(&kid.len())
            && kid
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_')),
        "invalid credential key identifier"
    );
    Ok(())
}

impl Binding<'_> {
    fn aad(&self, kid: &str, version: u64) -> Result<Vec<u8>> {
        validate_kid(kid)?;
        ensure!(version > 0, "credential_version must be positive");
        Ok(serde_json::to_vec(&(self, kid, version))?)
    }

    pub fn seal(
        &self,
        public_key: &str,
        kid: &str,
        version: u64,
        plaintext: &[u8],
    ) -> Result<SecretRef> {
        let aad = self.aad(kid, version)?;
        Ok(SecretRef::Encrypted(EncryptedSecret {
            kid: kid.into(),
            credential_version: version,
            value: crypto::seal(public_key, &aad, plaintext)?,
        }))
    }
}

#[derive(Default)]
pub struct Keyring {
    scope: Scope,
    keys: BTreeMap<String, crypto::PrivateKey>,
    allowed_refs: Option<BTreeSet<String>>,
}

impl Keyring {
    /// Safe to log before the first encrypted policy is published.
    pub fn public_key_fingerprints(&self) -> Result<BTreeMap<String, String>> {
        self.keys
            .iter()
            .map(|(kid, key)| Ok((kid.clone(), crypto::fingerprint(&crypto::public_key(key))?)))
            .collect()
    }

    pub fn from_environment(remote_scope: Option<(&str, &str, &str)>) -> Result<Self> {
        let raw = match std::env::var(KEYRING_ENV) {
            Ok(value) => Zeroizing::new(value),
            Err(std::env::VarError::NotPresent) => return Ok(Self::default()),
            Err(_) => bail!("credential keyring is not UTF-8"),
        };
        let scope = remote_scope
            .map(|(ns, group, id)| Scope::new(ns, group, id))
            .unwrap_or_default();
        let mut ring = Self::parse(scope, &raw)?;
        if remote_scope.is_some() {
            let list = std::env::var("MUXWING_CONFIG_ALLOWED_SECRET_REFS").unwrap_or_default();
            ring.allowed_refs = Some(
                list.split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(String::from)
                    .collect(),
            );
        }
        Ok(ring)
    }

    pub fn parse(scope: Scope, json: &str) -> Result<Self> {
        let raw: BTreeMap<String, String> =
            serde_json::from_str(json).map_err(|_| anyhow!("invalid credential keyring JSON"))?;
        ensure!(
            (1..=16).contains(&raw.len()),
            "credential keyring must have 1..=16 entries"
        );
        let mut keys = BTreeMap::new();
        for (kid, encoded) in raw {
            let encoded = Zeroizing::new(encoded);
            validate_kid(&kid)?;
            keys.insert(kid, crypto::private_key(&encoded)?);
        }
        Ok(Self {
            scope,
            keys,
            allowed_refs: None,
        })
    }

    /// Offline migration. Both old and new key identifiers must be installed
    /// locally for a rewrap. Never emit a decrypted value or accept a new
    /// destination public key from the remote document.
    pub fn migrate_field(
        &self,
        config: &Config,
        id: &AccountId,
        field: Field,
        kid: &str,
    ) -> Result<SecretRef> {
        let account = config
            .accounts
            .get(id)
            .ok_or_else(|| anyhow!("unknown account"))?;
        let provider = config
            .providers
            .get(&account.provider)
            .ok_or_else(|| anyhow!("unknown provider"))?;
        let binding = Binding {
            scope: &self.scope,
            account: id,
            provider: &account.provider,
            target: provider,
            field,
        };
        let cf = || {
            account
                .cloudflare_access
                .as_ref()
                .ok_or_else(|| anyhow!("missing Cloudflare Access"))
        };
        let source = match field {
            Field::Credential => &account.credential,
            Field::ClientId => &cf()?.client_id,
            Field::ClientSecret => &cf()?.client_secret,
        };
        let version = match source {
            SecretRef::Inline(_) => 1,
            SecretRef::Encrypted(s) => s.credential_version,
            _ => bail!("migration requires inline or encrypted input"),
        };
        let target_key = self
            .keys
            .get(kid)
            .ok_or_else(|| anyhow!("unknown destination key identifier"))?;
        let public_key = crypto::public_key(target_key);
        config
            .credential_encryption
            .sealing_key(kid, Some(&public_key), None)?;
        let opened = self.open(binding, source, false)?;
        let SecretRef::Inline(value) = opened.reference() else {
            bail!("invalid source");
        };
        binding.seal(&public_key, kid, version, value.as_bytes())
    }

    // Remote configuration cannot choose arbitrary process environment variables or local
    // files when a private key is present, even via a non-account field.
    fn check_source(&self, source: &SecretRef) -> Result<()> {
        if let SecretRef::Env(name) = source {
            ensure!(name != KEYRING_ENV, "reserved credential source");
        }
        if let Some(allowed) = &self.allowed_refs {
            let name = match source {
                SecretRef::Env(name) => format!("env:{name}"),
                SecretRef::File(path) => format!(
                    "file:{}",
                    path.to_str()
                        .ok_or_else(|| anyhow!("invalid secret path"))?
                ),
                _ => return Ok(()),
            };
            ensure!(
                allowed.contains(&name),
                "local secret reference not allowed by deployment"
            );
        }
        Ok(())
    }

    pub(crate) fn validate_sources(&self, config: &Config) -> Result<()> {
        // Derive each public key locally. A malformed or substituted recipient
        // rejects the candidate snapshot even if no credential uses it yet.
        for (kid, public) in &config.credential_encryption.public_keys {
            validate_kid(kid)?;
            let private = self
                .keys
                .get(kid)
                .ok_or_else(|| anyhow!("unknown credential key identifier"))?;
            ensure!(
                crypto::public_key(private) == *public,
                "credential public key mismatch"
            );
        }
        let refs = config
            .callers
            .iter()
            .map(|c| &c.token)
            .chain(config.usage.mysql_url.iter())
            .chain(config.shared_state.redis_url.iter())
            .chain(config.continuation.iter().flat_map(|c| c.keys.values()))
            .chain(
                config
                    .media
                    .iter()
                    .flat_map(|m| m.targets.values())
                    .flat_map(|t| [&t.access_key_id, &t.secret_access_key]),
            );
        for reference in refs {
            ensure!(
                !matches!(reference, SecretRef::Encrypted(_)),
                "encryption is only supported for upstream accounts"
            );
            self.check_source(reference)?;
        }
        Ok(())
    }

    fn open<'a>(
        &self,
        binding: Binding<'_>,
        reference: &'a SecretRef,
        strict: bool,
    ) -> Result<Opened<'a>> {
        self.check_source(reference)?;
        let SecretRef::Encrypted(secret) = reference else {
            ensure!(!strict, "account requires an encrypted credential");
            return Ok(Opened::Existing(reference));
        };
        let key = self
            .keys
            .get(&secret.kid)
            .ok_or_else(|| anyhow!("unknown credential key identifier"))?;
        let aad = binding.aad(&secret.kid, secret.credential_version)?;
        let value = crypto::open(key, &aad, &secret.value)?;
        Ok(Opened::Temporary(SecretRef::Inline(value)))
    }

    pub(crate) fn prepare_account(
        &self,
        config: &Config,
        id: &AccountId,
        account: &Account,
        resolver: &dyn CredentialResolver,
    ) -> Result<Option<Arc<dyn UpstreamCredential>>> {
        let provider = &config.providers[&account.provider];
        let binding = |field| Binding {
            scope: &self.scope,
            account: id,
            provider: &account.provider,
            target: provider,
            field,
        };
        let strict = config.credential_encryption.require_encrypted;
        let credential = self.open(binding(Field::Credential), &account.credential, strict)?;
        let access = account
            .cloudflare_access
            .as_ref()
            .map(|c| -> Result<_> {
                Ok((
                    self.open(binding(Field::ClientId), &c.client_id, strict)?,
                    self.open(binding(Field::ClientSecret), &c.client_secret, strict)?,
                ))
            })
            .transpose()?;
        // Validate encrypted disabled accounts, without requiring legacy
        // placeholders on disabled accounts to resolve during migration.
        if !account.enabled && !matches!(credential, Opened::Temporary(_)) {
            return Ok(None);
        }
        let mut prepared =
            resolver.prepare(provider.kind, credential.reference(), &account.options)?;
        if let Some((client_id, client_secret)) = &access {
            prepared = CloudflareAccess::prepare(
                client_id.reference(),
                client_secret.reference(),
                prepared,
                &provider.base_url,
                resolver,
            )?;
        }
        Ok(account.enabled.then_some(prepared))
    }
}

/// Never inserted into Config. Drop the temporary input even if preparation
/// fails. Providers retain only their runtime token, signer or sensitive header.
enum Opened<'a> {
    Existing(&'a SecretRef),
    Temporary(SecretRef),
}
impl Opened<'_> {
    fn reference(&self) -> &SecretRef {
        match self {
            Self::Existing(r) => r,
            Self::Temporary(r) => r,
        }
    }
}
impl Drop for Opened<'_> {
    fn drop(&mut self) {
        if let Self::Temporary(SecretRef::Inline(value)) = self {
            value.zeroize();
        }
    }
}
