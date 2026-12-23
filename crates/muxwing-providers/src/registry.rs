use crate::{
    compatible::CompatibleProvider, openrouter::OpenRouterProvider, realtime::vad::VadRegistry,
    seedream, speech::CompatibleSpeechAdapter,
};
use muxwing_core::{
    credentials::{CredentialError, CredentialResolver, Secret, SecretRef, UpstreamCredential},
    domain::ProviderKind,
    providers::{
        AdapterError, AdapterResolver, OpenAiRequest, Operation, Provider, ProviderAdapter,
        ProviderOptions, RequestAffinity,
        realtime::vad::{VadAudioFactory, VadEngineKind, VadFactory},
    },
};
use std::{
    collections::{BTreeMap, btree_map::Entry},
    sync::Arc,
};

#[derive(Debug, thiserror::Error)]
pub enum RegistrationError {
    #[error("duplicate provider: {0:?}")]
    Provider(ProviderKind),
    #[error("duplicate provider endpoint: {0:?}")]
    Endpoint(Operation),
}

pub struct ProviderRegistry {
    providers: BTreeMap<ProviderKind, Box<dyn Provider>>,
    secrets: Arc<dyn CredentialResolver>,
    vad: VadRegistry,
}

impl ProviderRegistry {
    pub fn new(secrets: Arc<dyn CredentialResolver>) -> Self {
        Self {
            providers: BTreeMap::new(),
            secrets,
            vad: VadRegistry::default(),
        }
    }

    pub fn register(
        &mut self,
        kind: ProviderKind,
        provider: impl Provider + 'static,
    ) -> Result<(), RegistrationError> {
        match self.providers.entry(kind) {
            Entry::Vacant(entry) => {
                entry.insert(Box::new(provider));
                Ok(())
            }
            Entry::Occupied(_) => Err(RegistrationError::Provider(kind)),
        }
    }

    pub fn register_vad(
        &mut self,
        kind: VadEngineKind,
        factory: Arc<dyn VadFactory>,
    ) -> Result<(), crate::realtime::vad::RegistrationError> {
        self.vad.register(kind, factory)
    }
}

impl AdapterResolver for ProviderRegistry {
    fn vad(&self, engine: VadEngineKind) -> Option<&dyn VadAudioFactory> {
        self.vad.audio(engine)
    }

    fn realtime(
        &self,
        provider: ProviderKind,
    ) -> Option<&dyn muxwing_core::providers::realtime::RealtimeAdapter> {
        self.providers.get(&provider)?.realtime()
    }
    fn resolve(&self, provider: ProviderKind, endpoint: Operation) -> Option<&dyn ProviderAdapter> {
        self.providers.get(&provider)?.adapter(endpoint)
    }

    fn request_affinity(
        &self,
        endpoint: Operation,
        request: &OpenAiRequest,
    ) -> Result<Option<RequestAffinity>, AdapterError> {
        let mut affinity = None;
        for (kind, provider) in &self.providers {
            if let Some(adapter) = provider.adapter(endpoint)
                && let Some(next) = adapter.request_affinity(request)?
            {
                if next.provider != *kind || affinity.is_some() {
                    return Err(AdapterError::InvalidRequest);
                }
                affinity = Some(next);
            }
        }
        Ok(affinity)
    }
}

impl CredentialResolver for ProviderRegistry {
    fn resolve(&self, reference: &SecretRef) -> Result<Secret, CredentialError> {
        self.secrets.resolve(reference)
    }

    fn prepare(
        &self,
        provider: ProviderKind,
        reference: &SecretRef,
        options: &ProviderOptions,
    ) -> Result<Arc<dyn UpstreamCredential>, CredentialError> {
        self.providers
            .get(&provider)
            .ok_or_else(|| CredentialError::unavailable(reference))?
            .prepare_credential(reference, options, self.secrets.as_ref())
    }
}

pub fn register_builtin(registry: &mut ProviderRegistry) -> Result<(), RegistrationError> {
    let mut openai = CompatibleProvider::default().with_image_compatibility();
    openai.register_realtime(crate::realtime::CompatibleRealtimeAdapter)?;
    openai.register(
        Operation::ImageGenerations,
        crate::images::CompatibleImageAdapter::generation(),
    )?;
    openai.register(
        Operation::ImageEdits,
        crate::images::CompatibleImageAdapter::edit(),
    )?;
    openai.register(Operation::Speech, CompatibleSpeechAdapter)?;
    openai.register(
        Operation::Decisions,
        crate::compatible::CompatibleAdapter::new(Operation::Decisions),
    )?;
    openai.register(
        Operation::Transcription,
        crate::transcription::CompatibleTranscriptionAdapter,
    )?;
    for op in [
        Operation::VideoGenerations,
        Operation::VideoRetrieve,
        Operation::VideoDelete,
    ] {
        openai.register(op, crate::openai_video::OpenAiVideoAdapter(op))?;
    }
    registry.register(ProviderKind::OpenAi, openai)?;
    registry.register(ProviderKind::Xai, CompatibleProvider::default())?;
    let mut dashscope = CompatibleProvider::new();
    for operation in [Operation::Chat, Operation::Responses] {
        dashscope.register(
            operation,
            crate::compatible::CompatibleAdapter::new(operation),
        )?;
    }
    dashscope.register(
        Operation::Embeddings,
        crate::dashscope_embeddings::DashscopeEmbeddingAdapter,
    )?;
    registry.register(ProviderKind::Dashscope, dashscope)?;
    registry.register(ProviderKind::OpenRouter, OpenRouterProvider::default())?;
    let mut byteplus = CompatibleProvider::default();
    seedream::register(&mut byteplus)?;
    for operation in [
        Operation::VideoGenerations,
        Operation::VideoRetrieve,
        Operation::VideoDelete,
    ] {
        byteplus.register(operation, crate::seedance::SeedanceAdapter(operation))?;
    }
    registry.register(ProviderKind::Byteplus, byteplus)?;
    #[cfg(feature = "google")]
    registry.register(
        ProviderKind::Google,
        crate::google::GoogleProvider::default(),
    )?;
    registry.register(
        ProviderKind::DashscopeApplication,
        crate::dashscope_application::DashscopeApplicationProvider,
    )?;
    registry.register(
        ProviderKind::DashscopeImages,
        crate::dashscope_images::DashscopeImageProvider::default(),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use muxwing_config::credentials::LocalCredentials;
    use muxwing_core::providers::realtime::vad::{VadFormat, VadSession};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Factory(Arc<AtomicUsize>);
    struct Detector;

    impl VadFactory for Factory {
        fn create(&self) -> Result<Box<dyn VadSession>, AdapterError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(Detector))
        }
    }

    impl VadSession for Detector {
        fn format(&self) -> VadFormat {
            VadFormat {
                sample_rate: 16000,
                frame_samples: 512,
            }
        }

        fn score(&mut self, _: &[f32]) -> Result<f32, AdapterError> {
            Ok(0.75)
        }

        fn reset(&mut self) -> Result<(), AdapterError> {
            Ok(())
        }
    }

    #[test]
    fn adapter_resolver_exposes_only_explicitly_registered_vad_factories() {
        let mut registry = ProviderRegistry::new(Arc::new(LocalCredentials));
        register_builtin(&mut registry).unwrap();
        assert!(AdapterResolver::vad(&registry, VadEngineKind::Silero).is_none());
        let created = Arc::new(AtomicUsize::new(0));
        registry
            .register_vad(VadEngineKind::Silero, Arc::new(Factory(created.clone())))
            .unwrap();
        assert!(
            registry
                .register_vad(VadEngineKind::Silero, Arc::new(Factory(created.clone())))
                .is_err()
        );
        let resolver: &dyn AdapterResolver = &registry;
        let mut stream = resolver
            .vad(VadEngineKind::Silero)
            .unwrap()
            .create_stream(16000, 4096)
            .unwrap();
        assert_eq!(created.load(Ordering::Relaxed), 1);
        let frames = stream.push(bytes::Bytes::from(vec![0; 1024])).unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].probability, 0.75);
        assert_eq!(frames[0].pcm.len(), 1024);
    }
}
