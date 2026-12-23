//! Decode-free original audio input and public turn segmentation.
use crate::vad::{VadPipeline, VadPipelineOptions};
use bytes::Bytes;
use muxwing_core::{
    protocol::realtime::{AudioEncoding, AudioFormat, TranscriptionSession},
    providers::{
        AdapterError,
        realtime::{
            RealtimeLimits,
            vad::{
                VadAudioFactory,
                turn::{Boundary, TurnAction},
            },
        },
    },
};
use std::sync::Arc;
use tokio::sync::Semaphore;

enum Mode {
    Manual { cursor: u64, active: Option<u64> },
    Vad(Box<VadPipeline>),
}

pub struct NativeInput {
    format: AudioFormat,
    sample_bytes: usize,
    max_buffer_bytes: usize,
    max_turns: u64,
    next_turn: u64,
    turn_offset: u64,
    mode: Mode,
    failed: bool,
}

impl NativeInput {
    pub fn new(
        session: &TranscriptionSession,
        limits: &RealtimeLimits,
        factory: Option<&dyn VadAudioFactory>,
        cpu: Arc<Semaphore>,
        start_sample: u64,
        next_turn: u64,
    ) -> Result<Self, AdapterError> {
        limits
            .validate()
            .map_err(|_| AdapterError::InvalidRequest)?;
        let input = &session.config.audio.input;
        input.format.validate()?;
        let max_turns =
            u64::try_from(limits.max_session_items).map_err(|_| AdapterError::InvalidRequest)?;
        let remaining = max_turns
            .checked_sub(next_turn)
            .filter(|remaining| *remaining > 0)
            .ok_or(AdapterError::UnsupportedParameter(
                "realtime transcription item limit reached",
            ))?;
        let mode = if let Some(detection) = &input.turn_detection {
            if input.format.encoding != AudioEncoding::Pcm {
                return Err(AdapterError::UnsupportedParameter(
                    "server VAD requires mono PCM16 at 24000 Hz",
                ));
            }
            let config = detection.resolve_transcription()?;
            let factory = factory.ok_or(AdapterError::UnsupportedParameter(
                "server VAD engine is unavailable",
            ))?;
            Mode::Vad(Box::new(VadPipeline::new(
                factory,
                config,
                VadPipelineOptions {
                    source_sample_rate: AudioFormat::PCM_RATE,
                    start_sample,
                    max_buffer_bytes: limits.max_audio_buffer_bytes,
                    max_turns: usize::try_from(remaining)
                        .map_err(|_| AdapterError::InvalidRequest)?,
                },
                cpu,
            )?))
        } else {
            Mode::Manual {
                cursor: start_sample,
                active: None,
            }
        };
        Ok(Self {
            sample_bytes: match input.format.encoding {
                AudioEncoding::Pcm => 2,
                AudioEncoding::Pcmu | AudioEncoding::Pcma => 1,
            },
            format: input.format.clone(),
            max_buffer_bytes: limits.max_audio_buffer_bytes,
            max_turns,
            next_turn,
            turn_offset: next_turn,
            mode,
            failed: false,
        })
    }

    /// Reject malformed or over-budget input before handing any bytes to inference.
    pub async fn append(
        &mut self,
        audio: Bytes,
        external_queued_bytes: usize,
    ) -> Result<Vec<TurnAction>, AdapterError> {
        self.ensure_live()?;
        if audio.is_empty() || self.format.duration_seconds(audio.len()).is_err() {
            return Err(AdapterError::InvalidEvent);
        }
        let buffered = self.buffered_bytes()?;
        let total = external_queued_bytes
            .checked_add(buffered)
            .and_then(|bytes| bytes.checked_add(audio.len()))
            .ok_or(AdapterError::UnsupportedParameter(
                "pending native audio buffer is full",
            ))?;
        if total > self.max_buffer_bytes {
            return Err(AdapterError::UnsupportedParameter(
                "pending native audio buffer is full",
            ));
        }
        let samples = u64::try_from(audio.len() / self.sample_bytes)
            .map_err(|_| AdapterError::InvalidEvent)?;
        let next_cursor = self
            .cursor()
            .checked_add(samples)
            .ok_or(AdapterError::InvalidEvent)?;
        match &mut self.mode {
            Mode::Manual { cursor, active } => {
                let mut actions = Vec::with_capacity(2);
                let turn = match *active {
                    Some(turn) => turn,
                    None => {
                        if self.next_turn >= self.max_turns {
                            return Err(AdapterError::UnsupportedParameter(
                                "realtime transcription item limit reached",
                            ));
                        }
                        let turn = self.next_turn;
                        self.next_turn += 1;
                        *active = Some(turn);
                        actions.push(TurnAction::Started {
                            turn,
                            start_sample: *cursor,
                            speech_started: false,
                        });
                        turn
                    }
                };
                *cursor = next_cursor;
                actions.push(TurnAction::Audio { turn, pcm: audio });
                Ok(actions)
            }
            Mode::Vad(pipeline) => {
                let actions = match pipeline.push(audio).await {
                    Ok(actions) => actions,
                    Err(error) => {
                        self.failed = true;
                        return Err(error);
                    }
                };
                if pipeline.source_cursor() != next_cursor {
                    self.failed = true;
                    return Err(AdapterError::InvalidResponse);
                }
                self.rebase(actions)
            }
        }
    }

    pub async fn commit(&mut self) -> Result<Vec<TurnAction>, AdapterError> {
        self.ensure_live()?;
        if !self.has_buffered_audio() {
            return Err(AdapterError::InvalidEvent);
        }
        match &mut self.mode {
            Mode::Manual { cursor, active } => {
                let turn = active.take().ok_or(AdapterError::InvalidEvent)?;
                Ok(vec![TurnAction::Finished {
                    turn,
                    end_sample: *cursor,
                    boundary: Boundary::Manual,
                    commit_audio: true,
                }])
            }
            Mode::Vad(pipeline) => {
                let mut actions = match pipeline.flush_audio().await {
                    Ok(actions) => actions,
                    Err(error) => {
                        self.failed = true;
                        return Err(error);
                    }
                };
                match pipeline.commit_turn() {
                    Ok(commit) => actions.extend(commit),
                    // Flushing can reach a silence boundary, including the tail
                    // stop after a prior manual commit. Preserve those actions.
                    Err(AdapterError::InvalidEvent)
                        if actions
                            .iter()
                            .any(|action| matches!(action, TurnAction::Finished { .. })) => {}
                    Err(error) => {
                        self.failed = true;
                        return Err(error);
                    }
                }
                self.rebase(actions)
            }
        }
    }

    pub async fn clear(&mut self) -> Result<(), AdapterError> {
        self.ensure_live()?;
        match &mut self.mode {
            Mode::Manual { active, .. } => *active = None,
            Mode::Vad(pipeline) => {
                if let Err(error) = pipeline.clear().await {
                    self.failed = true;
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    pub fn cursor(&self) -> u64 {
        match &self.mode {
            Mode::Manual { cursor, .. } => *cursor,
            Mode::Vad(pipeline) => pipeline.source_cursor(),
        }
    }

    pub fn next_turn(&self) -> u64 {
        self.next_turn
    }

    pub fn is_live(&self) -> bool {
        self.ensure_live().is_ok()
    }

    pub fn has_buffered_audio(&self) -> bool {
        self.failed
            || match &self.mode {
                Mode::Manual { active, .. } => active.is_some(),
                Mode::Vad(pipeline) => {
                    pipeline.active_turn().is_some()
                        || pipeline.buffered_bytes().map_or(true, |bytes| bytes > 0)
                }
            }
    }

    fn buffered_bytes(&self) -> Result<usize, AdapterError> {
        match &self.mode {
            Mode::Manual { .. } => Ok(0),
            Mode::Vad(pipeline) => pipeline.buffered_bytes(),
        }
    }

    fn ensure_live(&self) -> Result<(), AdapterError> {
        if self.failed {
            return Err(AdapterError::UpstreamUnavailable);
        }
        self.buffered_bytes()?;
        Ok(())
    }

    fn rebase(&mut self, mut actions: Vec<TurnAction>) -> Result<Vec<TurnAction>, AdapterError> {
        let result = (|| {
            let mut next_turn = self.next_turn;
            for action in &mut actions {
                let (turn, started) = match action {
                    TurnAction::Started { turn, .. } => (turn, true),
                    TurnAction::Audio { turn, .. } | TurnAction::Finished { turn, .. } => {
                        (turn, false)
                    }
                };
                *turn = self
                    .turn_offset
                    .checked_add(*turn)
                    .ok_or(AdapterError::InvalidResponse)?;
                if started {
                    if *turn != next_turn || *turn >= self.max_turns {
                        return Err(AdapterError::InvalidResponse);
                    }
                    next_turn = turn.checked_add(1).ok_or(AdapterError::InvalidResponse)?;
                }
            }
            self.next_turn = next_turn;
            Ok(actions)
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BytesMut;
    use muxwing_core::{
        protocol::realtime::{ServerVadConfiguration, TurnDetection},
        providers::realtime::vad::{ScoredPcm, VadAudioSession},
    };
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Factory {
        frame_bytes: usize,
        fail: bool,
        pushes: Arc<AtomicUsize>,
    }

    impl Factory {
        fn new(frame_bytes: usize) -> Self {
            Self {
                frame_bytes,
                fail: false,
                pushes: Arc::default(),
            }
        }
    }

    struct Stream {
        frame_bytes: usize,
        fail: bool,
        pushes: Arc<AtomicUsize>,
        pending: BytesMut,
    }

    fn scored(pcm: Bytes) -> ScoredPcm {
        ScoredPcm {
            probability: if pcm[0] == 0 { 0.0 } else { 1.0 },
            pcm,
        }
    }

    impl VadAudioFactory for Factory {
        fn create_stream(
            &self,
            rate: u32,
            _: usize,
        ) -> Result<Box<dyn VadAudioSession>, AdapterError> {
            assert_eq!(rate, AudioFormat::PCM_RATE);
            Ok(Box::new(Stream {
                frame_bytes: self.frame_bytes,
                fail: self.fail,
                pushes: self.pushes.clone(),
                pending: BytesMut::new(),
            }))
        }
    }

    impl VadAudioSession for Stream {
        fn push(&mut self, pcm: Bytes) -> Result<Vec<ScoredPcm>, AdapterError> {
            self.pushes.fetch_add(1, Ordering::SeqCst);
            if self.fail {
                return Err(AdapterError::InvalidResponse);
            }
            self.pending.extend_from_slice(&pcm);
            let mut output = Vec::new();
            while self.pending.len() >= self.frame_bytes {
                output.push(scored(self.pending.split_to(self.frame_bytes).freeze()));
            }
            Ok(output)
        }

        fn finish(&mut self) -> Result<Vec<ScoredPcm>, AdapterError> {
            Ok(if self.pending.is_empty() {
                Vec::new()
            } else {
                vec![scored(self.pending.split().freeze())]
            })
        }

        fn reset(&mut self) -> Result<(), AdapterError> {
            self.pending.clear();
            Ok(())
        }
    }

    fn vad_session(silence_ms: u64) -> TranscriptionSession {
        let mut session = TranscriptionSession::new("session".into(), 1000);
        session.config.audio.input.turn_detection =
            Some(TurnDetection::ServerVad(ServerVadConfiguration {
                prefix_padding_ms: Some(0),
                silence_duration_ms: Some(silence_ms),
                ..Default::default()
            }));
        session
    }

    fn cpu() -> Arc<Semaphore> {
        Arc::new(Semaphore::new(1))
    }

    fn original(actions: &[TurnAction]) -> Vec<u8> {
        actions
            .iter()
            .filter_map(|action| match action {
                TurnAction::Audio { pcm, .. } => Some(pcm.as_ref()),
                _ => None,
            })
            .flatten()
            .copied()
            .collect()
    }

    #[tokio::test]
    async fn manual_modes_keep_original_encoding_and_clock_with_one_turn_per_commit() {
        for encoding in [AudioEncoding::Pcm, AudioEncoding::Pcmu, AudioEncoding::Pcma] {
            let mut session = TranscriptionSession::new("session".into(), 1000);
            session.config.audio.input.format = AudioFormat {
                encoding,
                rate: (encoding == AudioEncoding::Pcm).then_some(AudioFormat::PCM_RATE),
                extensions: Default::default(),
            };
            let mut input =
                NativeInput::new(&session, &RealtimeLimits::default(), None, cpu(), 10, 5).unwrap();
            let first = Bytes::from_static(&[0, 255, 128, 1]);
            let second = Bytes::from_static(&[2, 3, 4, 5]);
            let mut actions = input.append(first.clone(), 0).await.unwrap();
            assert!(matches!(
                actions[0],
                TurnAction::Started {
                    turn: 5,
                    start_sample: 10,
                    speech_started: false
                }
            ));
            assert!(input.has_buffered_audio());
            actions.extend(input.append(second.clone(), 0).await.unwrap());
            actions.extend(input.commit().await.unwrap());
            assert_eq!(
                original(&actions),
                [first.as_ref(), second.as_ref()].concat()
            );
            let end = 10 + if encoding == AudioEncoding::Pcm { 4 } else { 8 };
            assert_eq!(input.cursor(), end);
            assert_eq!(input.next_turn(), 6);
            assert!(matches!(actions.last().unwrap(), TurnAction::Finished {
                turn: 5, end_sample, boundary: Boundary::Manual, commit_audio: true
            } if *end_sample == end));
            assert!(!input.has_buffered_audio());
            assert!(matches!(
                input.commit().await,
                Err(AdapterError::InvalidEvent)
            ));
            let started = input.append(first, 0).await.unwrap();
            assert!(
                matches!(started[0], TurnAction::Started { turn: 6, start_sample, .. } if start_sample == end)
            );
        }
    }

    #[tokio::test]
    async fn vad_actions_keep_source_pcm_and_quiet_manual_commit() {
        let factory = Factory::new(4);
        let mut input = NativeInput::new(
            &vad_session(0),
            &RealtimeLimits::default(),
            Some(&factory),
            cpu(),
            100,
            5,
        )
        .unwrap();
        let first = Bytes::from_static(&[1, 2, 3, 4, 5, 6]);
        let second = Bytes::from_static(&[7, 8, 0, 0, 0, 0]);
        let mut actions = input.append(first.clone(), 0).await.unwrap();
        assert!(matches!(
            actions[0],
            TurnAction::Started {
                turn: 5,
                start_sample: 100,
                speech_started: true
            }
        ));
        actions.extend(input.append(second.clone(), 0).await.unwrap());
        assert!(actions.iter().any(|action| matches!(
            action,
            TurnAction::Finished {
                turn: 5,
                end_sample: 104,
                boundary: Boundary::Silence,
                commit_audio: true
            }
        )));
        let quiet = input.commit().await.unwrap();
        assert!(matches!(
            quiet[0],
            TurnAction::Started {
                turn: 6,
                start_sample: 104,
                speech_started: false
            }
        ));
        actions.extend(quiet);
        assert_eq!(
            original(&actions),
            [first.as_ref(), second.as_ref()].concat()
        );
        assert_eq!(input.cursor(), 106);
        assert_eq!(input.next_turn(), 7);
        assert!(!input.has_buffered_audio());
    }

    #[tokio::test]
    async fn combined_budget_rejects_before_clock_detector_or_turn_state_advances() {
        let limits = RealtimeLimits {
            max_audio_buffer_bytes: 12,
            ..RealtimeLimits::default()
        };
        let session = vad_session(0);
        let factory = Factory::new(4);
        let mut input = NativeInput::new(&session, &limits, Some(&factory), cpu(), 0, 0).unwrap();
        let pcm = Bytes::from_static(&[1, 2, 3, 4, 5, 6]);
        assert!(input.append(pcm.clone(), 8).await.is_err());
        assert_eq!(input.cursor(), 0);
        assert_eq!(input.next_turn(), 0);
        assert_eq!(factory.pushes.load(Ordering::SeqCst), 0);
        input.append(pcm, 6).await.unwrap();
        assert_eq!(input.buffered_bytes().unwrap(), 2);
        assert!(
            input
                .append(Bytes::from_static(&[7, 8, 9, 10]), 7)
                .await
                .is_err()
        );
        assert_eq!(input.cursor(), 3);
        assert_eq!(factory.pushes.load(Ordering::SeqCst), 1);
        input
            .append(Bytes::from_static(&[7, 8, 9, 10]), 6)
            .await
            .unwrap();
        assert_eq!(input.cursor(), 5);

        let mut quiet = NativeInput::new(&session, &limits, Some(&factory), cpu(), 0, 0).unwrap();
        quiet
            .append(Bytes::from_static(&[0, 0, 0, 0]), 0)
            .await
            .unwrap();
        assert_eq!(quiet.buffered_bytes().unwrap(), 4);
        assert!(
            quiet
                .append(Bytes::from_static(&[1, 2, 3, 4]), 5)
                .await
                .is_err()
        );
        assert_eq!(quiet.cursor(), 2);

        let manual = TranscriptionSession::new("session".into(), 1000);
        let mut input = NativeInput::new(&manual, &limits, None, cpu(), 0, 0).unwrap();
        assert!(
            input
                .append(Bytes::from_static(&[1, 2, 3, 4]), 9)
                .await
                .is_err()
        );
        assert_eq!(input.cursor(), 0);
        assert_eq!(input.next_turn(), 0);
        input
            .append(Bytes::from_static(&[1, 2, 3, 4]), 8)
            .await
            .unwrap();
        assert_eq!(input.cursor(), 2);
    }

    #[tokio::test]
    async fn clear_and_configuration_epoch_keep_source_clock_ids_and_session_budget() {
        let limits = RealtimeLimits {
            max_pending_items: 8,
            max_session_items: 8,
            ..RealtimeLimits::default()
        };
        let session = vad_session(0);
        let factory = Factory::new(4);
        let mut input = NativeInput::new(&session, &limits, Some(&factory), cpu(), 10, 5).unwrap();
        input
            .append(Bytes::from_static(&[1, 2, 3, 4]), 0)
            .await
            .unwrap();
        input.clear().await.unwrap();
        assert_eq!((input.cursor(), input.next_turn()), (12, 6));
        assert!(!input.has_buffered_audio());
        let actions = input
            .append(Bytes::from_static(&[5, 6, 7, 8]), 0)
            .await
            .unwrap();
        assert!(matches!(
            actions[0],
            TurnAction::Started {
                turn: 6,
                start_sample: 12,
                ..
            }
        ));
        input.commit().await.unwrap();
        let mut epoch = NativeInput::new(
            &session,
            &limits,
            Some(&factory),
            cpu(),
            input.cursor(),
            input.next_turn(),
        )
        .unwrap();
        let actions = epoch
            .append(Bytes::from_static(&[9, 10, 11, 12]), 0)
            .await
            .unwrap();
        assert!(matches!(
            actions[0],
            TurnAction::Started {
                turn: 7,
                start_sample: 14,
                ..
            }
        ));
        epoch.commit().await.unwrap();
        assert_eq!((epoch.cursor(), epoch.next_turn()), (16, 8));
        assert!(
            NativeInput::new(
                &session,
                &limits,
                Some(&factory),
                cpu(),
                epoch.cursor(),
                epoch.next_turn()
            )
            .is_err()
        );

        let manual = TranscriptionSession::new("session".into(), 1000);
        let mut input = NativeInput::new(&manual, &limits, None, cpu(), 10, 5).unwrap();
        input
            .append(Bytes::from_static(&[1, 2, 3, 4]), 0)
            .await
            .unwrap();
        input.clear().await.unwrap();
        assert_eq!((input.cursor(), input.next_turn()), (12, 6));
        assert!(!input.has_buffered_audio());
        assert!(input.commit().await.is_err());
        let mut epoch = NativeInput::new(
            &manual,
            &limits,
            None,
            cpu(),
            input.cursor(),
            input.next_turn(),
        )
        .unwrap();
        let actions = epoch
            .append(Bytes::from_static(&[5, 6, 7, 8]), 0)
            .await
            .unwrap();
        assert!(matches!(
            actions[0],
            TurnAction::Started {
                turn: 6,
                start_sample: 12,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn malformed_input_is_recoverable_but_inference_failure_is_terminal() {
        let mut factory = Factory::new(4);
        factory.fail = true;
        let mut input = NativeInput::new(
            &vad_session(0),
            &RealtimeLimits::default(),
            Some(&factory),
            cpu(),
            0,
            0,
        )
        .unwrap();
        assert!(matches!(
            input.append(Bytes::new(), 0).await,
            Err(AdapterError::InvalidEvent)
        ));
        assert!(matches!(
            input.append(Bytes::from_static(&[1, 2, 3]), 0).await,
            Err(AdapterError::InvalidEvent)
        ));
        assert_eq!(factory.pushes.load(Ordering::SeqCst), 0);
        assert_eq!(input.cursor(), 0);
        assert!(input.is_live());
        assert!(matches!(
            input.append(Bytes::from_static(&[1, 2, 3, 4]), 0).await,
            Err(AdapterError::InvalidResponse)
        ));
        assert!(matches!(
            input.append(Bytes::from_static(&[1, 2, 3, 4]), 0).await,
            Err(AdapterError::UpstreamUnavailable)
        ));
        assert!(matches!(
            input.commit().await,
            Err(AdapterError::UpstreamUnavailable)
        ));
        assert!(matches!(
            input.clear().await,
            Err(AdapterError::UpstreamUnavailable)
        ));
        assert_eq!(factory.pushes.load(Ordering::SeqCst), 1);
        assert!(!input.is_live());
        assert!(input.has_buffered_audio());
    }

    #[tokio::test]
    async fn flush_reaching_silence_boundary_preserves_completed_actions() {
        let factory = Factory::new(64);
        let mut input = NativeInput::new(
            &vad_session(1),
            &RealtimeLimits::default(),
            Some(&factory),
            cpu(),
            0,
            0,
        )
        .unwrap();
        let mut source = vec![1; 64];
        source.extend([0; 48]);
        let mut actions = input.append(Bytes::from(source.clone()), 0).await.unwrap();
        let committed = input.commit().await.unwrap();
        assert!(matches!(
            committed.last().unwrap(),
            TurnAction::Finished {
                turn: 0,
                end_sample: 56,
                boundary: Boundary::Silence,
                commit_audio: true
            }
        ));
        actions.extend(committed);
        assert_eq!(original(&actions), source);
        assert_eq!(input.next_turn(), 1);
        assert_eq!(input.cursor(), 56);
        assert!(!input.has_buffered_audio());
        assert!(matches!(
            input.commit().await,
            Err(AdapterError::InvalidEvent)
        ));
    }

    #[tokio::test]
    async fn flush_preserves_the_tail_stop_after_an_earlier_manual_commit() {
        let factory = Factory::new(64);
        let mut input = NativeInput::new(
            &vad_session(1),
            &RealtimeLimits::default(),
            Some(&factory),
            cpu(),
            0,
            0,
        )
        .unwrap();
        input.append(Bytes::from(vec![1; 64]), 0).await.unwrap();
        assert!(matches!(
            input.commit().await.unwrap()[0],
            TurnAction::Finished {
                turn: 0,
                boundary: Boundary::Manual,
                commit_audio: true,
                ..
            }
        ));
        assert!(
            input
                .append(Bytes::from(vec![0; 48]), 0)
                .await
                .unwrap()
                .is_empty()
        );
        let tail = input.commit().await.unwrap();
        assert_eq!(tail.len(), 1);
        assert!(matches!(
            tail[0],
            TurnAction::Finished {
                turn: 0,
                end_sample: 56,
                boundary: Boundary::Silence,
                commit_audio: false
            }
        ));
        assert_eq!(input.next_turn(), 1);
        assert!(input.is_live());
        assert!(!input.has_buffered_audio());
    }

    #[test]
    fn vad_requires_the_configured_factory_and_original_pcm_format() {
        let mut session = vad_session(0);
        assert!(NativeInput::new(&session, &RealtimeLimits::default(), None, cpu(), 0, 0).is_err());
        session.config.audio.input.format = AudioFormat {
            encoding: AudioEncoding::Pcmu,
            rate: None,
            extensions: Default::default(),
        };
        assert!(
            NativeInput::new(
                &session,
                &RealtimeLimits::default(),
                Some(&Factory::new(4)),
                cpu(),
                0,
                0
            )
            .is_err()
        );
        session.config.audio.input.format = AudioFormat {
            rate: Some(16_000),
            ..AudioFormat::default()
        };
        assert!(
            NativeInput::new(
                &session,
                &RealtimeLimits::default(),
                Some(&Factory::new(4)),
                cpu(),
                0,
                0
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn source_clock_overflow_rejects_without_opening_a_manual_turn() {
        let session = TranscriptionSession::new("session".into(), 1000);
        let mut input = NativeInput::new(
            &session,
            &RealtimeLimits::default(),
            None,
            cpu(),
            u64::MAX,
            0,
        )
        .unwrap();
        assert!(matches!(
            input.append(Bytes::from_static(&[1, 2]), 0).await,
            Err(AdapterError::InvalidEvent)
        ));
        assert_eq!(input.cursor(), u64::MAX);
        assert_eq!(input.next_turn(), 0);
        assert!(!input.has_buffered_audio());
    }
}
