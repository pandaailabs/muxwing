use crate::credentials::LocalCredentials;
use muxwing_core::{credentials::CredentialResolver, media::MediaStoreFactory};
use std::sync::Arc;

/// Resources used to prepare a configuration snapshot. Factories stay outside the
/// configuration crate; in-flight requests own the resources from their snapshot.
pub struct ConfigCompiler {
    pub(crate) keyring: crate::encryption::Keyring,
    pub(crate) credentials: Arc<dyn CredentialResolver>,
    pub(crate) media: Option<Arc<dyn MediaStoreFactory>>,
    pub(crate) adapters: Option<Arc<dyn muxwing_core::providers::AdapterResolver>>,
}

impl ConfigCompiler {
    pub fn new(credentials: Arc<dyn CredentialResolver>) -> Self {
        Self {
            keyring: Default::default(),
            credentials,
            media: None,
            adapters: None,
        }
    }

    pub fn with_keyring(mut self, keyring: crate::encryption::Keyring) -> Self {
        self.keyring = keyring;
        self
    }

    pub fn with_adapters(
        mut self,
        adapters: Arc<dyn muxwing_core::providers::AdapterResolver>,
    ) -> Self {
        self.adapters = Some(adapters);
        self
    }

    pub fn with_media(mut self, media: Arc<dyn MediaStoreFactory>) -> Self {
        self.media = Some(media);
        self
    }
}

impl Default for ConfigCompiler {
    fn default() -> Self {
        Self::new(Arc::new(LocalCredentials))
    }
}
