use super::*;
use muxwing_core::providers::realtime::vad::{ScoredPcm, VadAudioFactory, VadAudioSession};
use std::{
    sync::{Mutex, mpsc},
    time::Duration,
};
use tokio::{
    sync::mpsc::{UnboundedSender, unbounded_channel},
    time::timeout,
};

struct GatedFactory {
    entered: UnboundedSender<()>,
    release: Mutex<Option<mpsc::Receiver<()>>>,
}
struct GatedStream {
    entered: UnboundedSender<()>,
    release: mpsc::Receiver<()>,
    calls: usize,
}
impl VadAudioFactory for GatedFactory {
    fn create_stream(&self, _: u32, _: usize) -> Result<Box<dyn VadAudioSession>, AdapterError> {
        Ok(Box::new(GatedStream {
            entered: self.entered.clone(),
            release: self.release.lock().unwrap().take().unwrap(),
            calls: 0,
        }))
    }
}
impl VadAudioSession for GatedStream {
    fn push(&mut self, pcm: Bytes) -> Result<Vec<ScoredPcm>, AdapterError> {
        self.calls += 1;
        if self.calls == 2 {
            self.entered.send(()).unwrap();
            self.release.recv_timeout(Duration::from_secs(2)).unwrap();
        }
        Ok(vec![ScoredPcm {
            pcm,
            probability: 0.9,
        }])
    }
    fn finish(&mut self) -> Result<Vec<ScoredPcm>, AdapterError> {
        Ok(Vec::new())
    }
    fn reset(&mut self) -> Result<(), AdapterError> {
        Ok(())
    }
}

#[tokio::test(flavor = "current_thread")]
async fn cancelling_active_audio_cannot_bypass_worker_invalidation_through_manual_commit() {
    let (entered, mut entering) = unbounded_channel();
    let (release, releasing) = mpsc::channel();
    let permits = Arc::new(Semaphore::new(1));
    let factory = GatedFactory {
        entered,
        release: Mutex::new(Some(releasing)),
    };
    let mut stream = VadPipeline::new(
        &factory,
        ResolvedServerVad {
            threshold: 0.5,
            prefix_padding_ms: 0,
            silence_duration_ms: 32,
        },
        VadPipelineOptions {
            source_sample_rate: 16000,
            start_sample: 0,
            max_buffer_bytes: 8192,
            max_turns: 8,
        },
        permits.clone(),
    )
    .unwrap();
    stream.push(pcm(10000, 512)).await.unwrap();
    assert_eq!(stream.active_turn(), Some(0));
    let mut pending = Box::pin(stream.push(pcm(10000, 512)));
    timeout(Duration::from_secs(2), async {
        tokio::select! {
            result=entering.recv()=>assert!(result.is_some()),
            result=&mut pending=>panic!("gated work unexpectedly completed: {}",result.is_ok()),
        }
    })
    .await
    .unwrap();
    drop(pending);
    assert!(matches!(
        stream.commit_turn(),
        Err(AdapterError::UpstreamUnavailable)
    ));
    assert_eq!(stream.source_cursor(), 512);
    assert_eq!(permits.available_permits(), 0);
    release.send(()).unwrap();
    let finished = timeout(Duration::from_secs(2), permits.acquire())
        .await
        .unwrap()
        .unwrap();
    drop(finished);
    assert!(matches!(
        stream.clear().await,
        Err(AdapterError::UpstreamUnavailable)
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn cancelling_a_capacity_wait_keeps_existing_audio_available_for_manual_commit() {
    let mut registry = VadRegistry::default();
    registry
        .register(VadEngineKind::Silero, Arc::new(Factory { invalid: false }))
        .unwrap();
    let permits = Arc::new(Semaphore::new(1));
    let mut stream = VadPipeline::new(
        registry.audio(VadEngineKind::Silero).unwrap(),
        ResolvedServerVad {
            threshold: 0.5,
            prefix_padding_ms: 0,
            silence_duration_ms: 32,
        },
        VadPipelineOptions {
            source_sample_rate: 16000,
            start_sample: 0,
            max_buffer_bytes: 8192,
            max_turns: 8,
        },
        permits.clone(),
    )
    .unwrap();
    stream.push(pcm(10000, 512)).await.unwrap();
    let occupied = permits.acquire().await.unwrap();
    let mut waiting = Box::pin(stream.push(pcm(10000, 512)));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    drop(waiting);
    assert!(stream.commit_turn().is_ok());
    assert_eq!(stream.source_cursor(), 512);
    drop(occupied);
}
