use google_cloud_auth::credentials::{AccessTokenCredentials, service_account};
use muxwing_core::credentials::{
    CredentialError, CredentialResolver, Secret, SecretRef, UpstreamCredential,
};
use muxwing_core::providers::{Operation, Provider, ProviderAdapter, ProviderOptions};
use rustls::pki_types::{PrivateKeyDer, pem::PemObject};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io::Read,
    sync::{Arc, Mutex, Weak},
};

const MAX_SERVICE_ACCOUNT_BYTES: usize = 64 * 1024;

mod chat;
mod content;
mod context_cache;
mod continuation;
mod images;
mod media;
pub mod realtime;
mod request;
mod response;
mod responses;
mod speech;
mod tools;
mod transcription;
mod usage;
mod wire;

const JSON_MIME: &str = "application/json";
const SSE_MIME: &str = "text/event-stream";

pub use chat::GoogleChatAdapter;
pub use images::GoogleImageAdapter;
pub use responses::GoogleResponsesAdapter;
pub use speech::GoogleSpeechAdapter;
pub use transcription::{GoogleTranscriptionAdapter, TranscriptionOptions};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GoogleAccountOptions {
    pub project: String,
    #[serde(default = "global_location")]
    pub location: String,
    #[serde(default)]
    pub transcription: Option<TranscriptionOptions>,
    #[serde(default)]
    pub realtime: Option<realtime::RealtimeOptions>,
    #[serde(default)]
    pub context_cache: Option<context_cache::Options>,
    #[serde(default)]
    pub image_inputs: media::Options,
}

fn global_location() -> String {
    "global".into()
}

impl GoogleAccountOptions {
    pub fn parse(options: &ProviderOptions) -> Result<Self, CredentialError> {
        let value: Self = serde_json::from_value(Value::Object(options.clone())).map_err(|_| {
            CredentialError::InvalidOptions("Google requires project and an optional location")
        })?;
        if [&value.project, &value.location].iter().any(|value| {
            value.is_empty()
                || value.len() > 63
                || !value
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-')
        }) {
            return Err(CredentialError::InvalidOptions(
                "Google project and location must be valid resource segments",
            ));
        }
        if let Some(options) = &value.transcription {
            options.validate().map_err(|_| {
                CredentialError::InvalidOptions("invalid Google transcription configuration")
            })?;
        }
        if let Some(options) = &value.realtime {
            options.validate().map_err(|_| {
                CredentialError::InvalidOptions("invalid Google realtime configuration")
            })?;
        }
        if let Some(options) = &value.context_cache {
            options.validate()?;
        }
        value
            .image_inputs
            .validate()
            .map_err(CredentialError::InvalidOptions)?;
        Ok(value)
    }
}

/// Share managed credentials across policy revisions while keeping old snapshots usable.
pub struct GoogleProvider {
    managed: Mutex<BTreeMap<[u8; 32], Weak<dyn UpstreamCredential>>>,
    chat: GoogleChatAdapter,
    responses: GoogleResponsesAdapter,
    images: GoogleImageAdapter,
    image_edits: GoogleImageAdapter,
    speech: GoogleSpeechAdapter,
    transcription: GoogleTranscriptionAdapter,
    realtime: realtime::GoogleRealtimeAdapter,
}

impl Default for GoogleProvider {
    fn default() -> Self {
        Self {
            managed: Mutex::default(),
            chat: GoogleChatAdapter,
            responses: GoogleResponsesAdapter,
            images: GoogleImageAdapter::generation(),
            image_edits: GoogleImageAdapter::edit(),
            speech: GoogleSpeechAdapter,
            transcription: GoogleTranscriptionAdapter::default(),
            realtime: realtime::GoogleRealtimeAdapter::default(),
        }
    }
}

impl Provider for GoogleProvider {
    fn realtime(&self) -> Option<&dyn muxwing_core::providers::realtime::RealtimeAdapter> {
        Some(&self.realtime)
    }
    fn prepare_credential(
        &self,
        reference: &SecretRef,
        options: &ProviderOptions,
        _secrets: &dyn CredentialResolver,
    ) -> Result<Arc<dyn UpstreamCredential>, CredentialError> {
        GoogleAccountOptions::parse(options)?;
        self.credential(reference)
    }

    fn adapter(&self, endpoint: Operation) -> Option<&dyn ProviderAdapter> {
        match endpoint {
            Operation::Chat => Some(&self.chat),
            Operation::Responses => Some(&self.responses),
            Operation::ImageGenerations => Some(&self.images),
            Operation::ImageEdits => Some(&self.image_edits),
            Operation::Speech => Some(&self.speech),
            Operation::Transcription => Some(&self.transcription),
            _ => None,
        }
    }
}

impl GoogleProvider {
    fn credential(
        &self,
        reference: &SecretRef,
    ) -> Result<Arc<dyn UpstreamCredential>, CredentialError> {
        let invalid = || CredentialError::unavailable(reference);
        let bytes = match reference {
            // HPKE payloads must first be opened with the account and endpoint context.
            SecretRef::Encrypted(_) => return Err(invalid()),
            SecretRef::File(path) => {
                let mut bytes = Vec::new();
                std::fs::File::open(path)
                    .map_err(|_| invalid())?
                    .take(MAX_SERVICE_ACCOUNT_BYTES as u64 + 1)
                    .read_to_end(&mut bytes)
                    .map_err(|_| invalid())?;
                bytes
            }
            SecretRef::Env(name) => std::env::var(name).map_err(|_| invalid())?.into_bytes(),
            SecretRef::Inline(value) => value.as_bytes().to_vec(),
        };
        if bytes.len() > MAX_SERVICE_ACCOUNT_BYTES {
            return Err(invalid());
        }
        let key: Value = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
        if key["type"] != "service_account" {
            return Err(invalid());
        }
        // Canonical JSON avoids recreating token caches on whitespace-only changes.
        let fingerprint: [u8; 32] =
            Sha256::digest(serde_json::to_vec(&key).map_err(|_| invalid())?).into();
        let mut cache = self.managed.lock().map_err(|_| invalid())?;
        cache.retain(|_, value| value.strong_count() > 0);
        if let Some(existing) = cache.get(&fingerprint).and_then(Weak::upgrade) {
            return Ok(existing);
        }
        // The SDK checks JSON structure at construction, but checks the private key
        // when issuing a token. Validate it now so a bad hot update is rejected.
        let pem = key["private_key"].as_str().ok_or_else(invalid)?;
        let der = PrivateKeyDer::from_pem_slice(pem.as_bytes()).map_err(|_| invalid())?;
        if !matches!(der, PrivateKeyDer::Pkcs8(_)) {
            return Err(invalid());
        }
        // The SDK needs a process-wide signing provider for credential refresh.
        // Respect an existing application provider, otherwise match Pingora's ring backend.
        if rustls::crypto::CryptoProvider::get_default().is_none() {
            #[expect(deprecated, reason = "ring is the TLS provider enabled by this build")]
            let _ = rustls::crypto::ring::default_provider().install_default();
        }
        let signer = rustls::crypto::CryptoProvider::get_default()
            .ok_or_else(invalid)?
            .key_provider
            .load_private_key(der)
            .map_err(|_| invalid())?;
        if signer
            .choose_scheme(&[rustls::SignatureScheme::RSA_PKCS1_SHA256])
            .is_none()
        {
            return Err(invalid());
        }
        let credentials = service_account::Builder::new(key)
            .build_access_token_credentials()
            .map_err(|_| invalid())?;
        let prepared: Arc<dyn UpstreamCredential> = Arc::new(GoogleCredential {
            credentials,
            // The SDK owns the prepared signer. Do not retain a second copy of the JSON.
            reference: match reference {
                SecretRef::Inline(_) => SecretRef::Inline(String::new()),
                other => other.clone(),
            },
        });
        cache.insert(fingerprint, Arc::downgrade(&prepared));
        Ok(prepared)
    }
}

struct GoogleCredential {
    credentials: AccessTokenCredentials,
    reference: SecretRef,
}

#[async_trait::async_trait]
impl UpstreamCredential for GoogleCredential {
    async fn token(&self) -> Result<Secret, CredentialError> {
        let token = self.credentials.access_token().await.map_err(|error| {
            // Service account JWTs are signed locally. Keep the SDK reason,
            // never the signing material or an embedded HTTP response body.
            let text = error.to_string();
            let reason = text.split(", body=<").next().unwrap_or_default();
            CredentialError::Refresh(reason.chars().take(512).collect())
        })?;
        Secret::parse(&token.token, &self.reference)
    }
}
