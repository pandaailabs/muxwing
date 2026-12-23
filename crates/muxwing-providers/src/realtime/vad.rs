//! Detection backends are registered independently of ASR vendor accounts.
use muxwing_core::providers::{
    AdapterError,
    realtime::vad::{VadAudioFactory, VadAudioSession, VadEngineKind, VadFactory, VadSession},
};
use std::{collections::BTreeMap, sync::Arc};

pub mod frontend;

#[derive(Debug, thiserror::Error)]
#[error("duplicate VAD engine registration: {0:?}")]
pub struct RegistrationError(pub VadEngineKind);

#[derive(Default)]
pub struct VadRegistry {
    factories: BTreeMap<VadEngineKind, PcmVadFactory>,
}

impl VadRegistry {
    pub fn register(
        &mut self,
        kind: VadEngineKind,
        factory: Arc<dyn VadFactory>,
    ) -> Result<(), RegistrationError> {
        match self.factories.entry(kind) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(PcmVadFactory { scoring: factory });
                Ok(())
            }
            std::collections::btree_map::Entry::Occupied(_) => Err(RegistrationError(kind)),
        }
    }

    pub fn resolve(&self, kind: VadEngineKind) -> Option<&dyn VadFactory> {
        self.factories
            .get(&kind)
            .map(|factory| factory.scoring.as_ref())
    }

    pub fn audio(&self, kind: VadEngineKind) -> Option<&dyn VadAudioFactory> {
        self.factories
            .get(&kind)
            .map(|factory| factory as &dyn VadAudioFactory)
    }

    pub fn create(&self, kind: VadEngineKind) -> Result<Box<dyn VadSession>, AdapterError> {
        self.resolve(kind)
            .ok_or(AdapterError::UnsupportedParameter(
                "VAD engine is not configured",
            ))?
            .create()
    }
}

struct PcmVadFactory {
    scoring: Arc<dyn VadFactory>,
}

impl VadAudioFactory for PcmVadFactory {
    fn create_stream(
        &self,
        source_sample_rate: u32,
        max_buffer_bytes: usize,
    ) -> Result<Box<dyn VadAudioSession>, AdapterError> {
        Ok(Box::new(frontend::PcmVadStream::new(
            self.scoring.create()?,
            source_sample_rate,
            max_buffer_bytes,
        )?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use muxwing_core::providers::realtime::vad::VadFormat;

    struct Factory;
    struct Detector {
        scored: usize,
    }
    impl VadFactory for Factory {
        fn create(&self) -> Result<Box<dyn VadSession>, AdapterError> {
            Ok(Box::new(Detector { scored: 0 }))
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
            self.scored += 1;
            Ok(self.scored as f32 / 10.0)
        }
        fn reset(&mut self) -> Result<(), AdapterError> {
            self.scored = 0;
            Ok(())
        }
    }

    #[test]
    fn registry_rejects_missing_and_duplicate_engines_and_creates_isolated_sessions() {
        let mut registry = VadRegistry::default();
        assert!(registry.create(VadEngineKind::Silero).is_err());
        assert!(registry.audio(VadEngineKind::Silero).is_none());
        registry
            .register(VadEngineKind::Silero, Arc::new(Factory))
            .unwrap();
        assert!(
            registry
                .register(VadEngineKind::Silero, Arc::new(Factory))
                .is_err()
        );
        let mut a = registry.create(VadEngineKind::Silero).unwrap();
        let mut b = registry.create(VadEngineKind::Silero).unwrap();
        assert_eq!(a.score(&[]).unwrap(), 0.1);
        assert_eq!(a.score(&[]).unwrap(), 0.2);
        assert_eq!(b.score(&[]).unwrap(), 0.1);
        a.reset().unwrap();
        assert_eq!(a.score(&[]).unwrap(), 0.1);
        let factory = registry.audio(VadEngineKind::Silero).unwrap();
        let mut audio_a = factory.create_stream(16000, 4096).unwrap();
        let mut audio_b = factory.create_stream(16000, 4096).unwrap();
        let pcm = bytes::Bytes::from(vec![0; 1024]);
        assert_eq!(audio_a.push(pcm.clone()).unwrap()[0].probability, 0.1);
        assert_eq!(audio_a.push(pcm.clone()).unwrap()[0].probability, 0.2);
        assert_eq!(audio_b.push(pcm).unwrap()[0].probability, 0.1);
    }
}
