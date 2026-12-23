//! Public audio segmentation survives individual native recognition connections.
use bytes::Bytes;
use muxwing_core::{
    protocol::realtime::ResolvedServerVad,
    providers::{
        AdapterError,
        realtime::vad::{
            ScoredPcm, VadAudioFactory,
            turn::{TurnAction, TurnController},
        },
    },
};
use std::sync::Arc;
use tokio::sync::Semaphore;

#[path = "vad/worker.rs"]
mod worker;
use worker::VadWorker;

pub struct VadPipelineOptions {
    pub source_sample_rate: u32,
    pub start_sample: u64,
    pub max_buffer_bytes: usize,
    pub max_turns: usize,
}

/// The caller owns transport, public item IDs and pending native audio actions.
pub struct VadPipeline {
    worker: VadWorker,
    controller: TurnController,
    source_cursor: u64,
    max_buffer_bytes: usize,
    failed: bool,
}

impl VadPipeline {
    pub fn new(
        factory: &dyn VadAudioFactory,
        config: ResolvedServerVad,
        options: VadPipelineOptions,
        cpu_permits: Arc<Semaphore>,
    ) -> Result<Self, AdapterError> {
        let controller = TurnController::new(
            config,
            options.source_sample_rate,
            options.start_sample,
            options.max_buffer_bytes,
            options.max_turns,
        )?;
        let stream = factory.create_stream(options.source_sample_rate, options.max_buffer_bytes)?;
        Ok(Self {
            worker: VadWorker::new(stream, cpu_permits),
            controller,
            source_cursor: options.start_sample,
            max_buffer_bytes: options.max_buffer_bytes,
            failed: false,
        })
    }

    pub fn source_cursor(&self) -> u64 {
        self.source_cursor
    }

    pub fn active_turn(&self) -> Option<u64> {
        self.controller.active_turn()
    }

    /// Original PCM retained by the scoring stream and the quiet prefix buffer.
    pub fn buffered_bytes(&self) -> Result<usize, AdapterError> {
        self.ensure_live()?;
        self.source_cursor
            .checked_sub(self.controller.cursor())
            .and_then(|samples| samples.checked_mul(2))
            .and_then(|bytes| usize::try_from(bytes).ok())
            .and_then(|bytes| bytes.checked_add(self.controller.buffered_bytes()))
            .ok_or(AdapterError::InvalidResponse)
    }

    pub fn milliseconds(&self, source_sample: u64) -> Result<u64, AdapterError> {
        self.controller.milliseconds(source_sample)
    }

    pub async fn push(&mut self, pcm: Bytes) -> Result<Vec<TurnAction>, AdapterError> {
        self.ensure_live()?;
        if pcm.is_empty() || !pcm.len().is_multiple_of(2) {
            return Err(AdapterError::InvalidEvent);
        }
        let queued = self.buffered_bytes()?;
        if pcm.len() > self.max_buffer_bytes.saturating_sub(queued) {
            return Err(AdapterError::UnsupportedParameter(
                "VAD audio buffer is full",
            ));
        }
        let count = u64::try_from(pcm.len() / 2).map_err(|_| AdapterError::InvalidEvent)?;
        let next = self
            .source_cursor
            .checked_add(count)
            .ok_or(AdapterError::InvalidEvent)?;
        let scores = match self.worker.push(pcm).await {
            Ok(scores) => scores,
            Err(error) => {
                self.failed = true;
                return Err(error);
            }
        };
        self.source_cursor = next;
        self.segment(scores)
    }

    /// Flush actual residual audio before processing a caller's manual commit.
    /// Internal vendor segment rollover must leave detector/resampler state intact.
    pub async fn flush_audio(&mut self) -> Result<Vec<TurnAction>, AdapterError> {
        self.ensure_live()?;
        let scores = match self.worker.finish().await {
            Ok(scores) => scores,
            Err(error) => {
                self.failed = true;
                return Err(error);
            }
        };
        let actions = self.segment(scores)?;
        if self.controller.cursor() != self.source_cursor {
            self.failed = true;
            return Err(AdapterError::InvalidResponse);
        }
        Ok(actions)
    }

    /// Call after flushing. An empty buffer is a recoverable invalid client event.
    pub fn commit_turn(&mut self) -> Result<Vec<TurnAction>, AdapterError> {
        self.ensure_live()?;
        if self.controller.cursor() != self.source_cursor {
            return Err(AdapterError::InvalidEvent);
        }
        self.controller.commit()
    }

    pub async fn clear(&mut self) -> Result<(), AdapterError> {
        self.ensure_live()?;
        if let Err(error) = self.worker.reset().await {
            self.failed = true;
            return Err(error);
        }
        self.controller.clear_at(self.source_cursor)
    }

    fn ensure_live(&self) -> Result<(), AdapterError> {
        if self.failed || !self.worker.is_live() {
            Err(AdapterError::UpstreamUnavailable)
        } else {
            Ok(())
        }
    }

    fn segment(&mut self, scores: Vec<ScoredPcm>) -> Result<Vec<TurnAction>, AdapterError> {
        let result = (|| {
            let mut actions = Vec::new();
            for ScoredPcm { pcm, probability } in scores {
                let count =
                    u64::try_from(pcm.len() / 2).map_err(|_| AdapterError::InvalidResponse)?;
                if count > self.source_cursor.saturating_sub(self.controller.cursor()) {
                    return Err(AdapterError::InvalidResponse);
                }
                actions.extend(self.controller.frame(pcm, probability)?);
            }
            Ok(actions)
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }
}
