use super::turns::PublicTurns;
use bytes::Bytes;
use muxwing_core::{
    protocol::realtime::{AudioEncoding, AudioFormat, ServerEventKind},
    providers::{
        AdapterError,
        realtime::{
            RealtimeLimits,
            native::{NativeLimits, NativeOutput, SegmentId},
            vad::turn::TurnAction,
        },
    },
};
use std::collections::VecDeque;

pub enum NativeCommand {
    Append { segment: SegmentId, pcm: Bytes },
    End { segment: SegmentId },
}

pub enum NativeObservation {
    Continue,
    Reconnect,
    Hypothesis {
        item_id: String,
        transcript: String,
    },
    Failed {
        status: u16,
        code: &'static str,
        message: &'static str,
    },
}

struct QueuedAudio {
    turn: u64,
    pcm: Bytes,
}
struct Segment {
    id: SegmentId,
    turn: u64,
    bytes: usize,
    text: String,
    ending: bool,
}

pub struct NativeScheduler {
    turns: PublicTurns,
    audio: VecDeque<QueuedAudio>,
    queued_bytes: usize,
    max_buffer_bytes: usize,
    sample_bytes: usize,
    segment: Option<Segment>,
    next_segment: u64,
    limits: Option<NativeLimits>,
    force_end: bool,
    retire_connection: bool,
    failed: bool,
}

impl NativeScheduler {
    pub fn new(format: AudioFormat, limits: &RealtimeLimits) -> Result<Self, AdapterError> {
        format.validate()?;
        Ok(Self {
            sample_bytes: match format.encoding {
                AudioEncoding::Pcm => 2,
                _ => 1,
            },
            turns: PublicTurns::new(format, limits)?,
            audio: VecDeque::new(),
            queued_bytes: 0,
            max_buffer_bytes: limits.max_audio_buffer_bytes,
            segment: None,
            next_segment: 0,
            limits: None,
            force_end: false,
            retire_connection: false,
            failed: false,
        })
    }

    pub fn connected(&mut self, mut limits: NativeLimits) -> Result<(), AdapterError> {
        self.ensure_live()?;
        if self.limits.is_some()
            || self.segment.is_some()
            || limits.max_segment_bytes < self.sample_bytes
            || limits
                .max_connection_duration
                .is_some_and(|duration| duration.is_zero())
        {
            return Err(AdapterError::InvalidResponse);
        }
        // The vendor byte cap may be odd, but an original PCM sample is indivisible.
        limits.max_segment_bytes -= limits.max_segment_bytes % self.sample_bytes;
        self.limits = Some(limits);
        Ok(())
    }

    pub fn queued_bytes(&self) -> usize {
        self.queued_bytes
    }
    pub fn next_turn(&self) -> u64 {
        self.turns.next_turn()
    }
    pub fn needs_connection(&self) -> bool {
        self.limits.is_none() && !self.audio.is_empty()
    }
    pub fn can_reconfigure(&self) -> bool {
        self.segment.is_none() && self.audio.is_empty() && self.turns.can_reconfigure()
    }
    pub fn pop_event(&mut self) -> Option<ServerEventKind> {
        self.turns.pop_event()
    }

    /// Only the provider's terminal zero-accepted initial failure certificate
    /// permits returning a consumed command. Accepted/unknown writes never call this.
    pub fn retry_initial_connection(
        &mut self,
        command: Option<&NativeCommand>,
    ) -> Result<(), AdapterError> {
        self.ensure_live()?;
        if self.limits.is_none() {
            return Err(AdapterError::InvalidResponse);
        }
        match command {
            None if self.segment.is_none() => (),
            Some(NativeCommand::Append { segment, pcm }) => {
                let active = self.segment.as_ref().ok_or(AdapterError::InvalidResponse)?;
                if active.id != *segment
                    || active.bytes != pcm.len()
                    || active.ending
                    || !active.text.is_empty()
                    || pcm.is_empty()
                    || pcm.len() > self.max_buffer_bytes.saturating_sub(self.queued_bytes)
                {
                    return Err(AdapterError::InvalidResponse);
                }
                self.audio.push_front(QueuedAudio {
                    turn: active.turn,
                    pcm: pcm.clone(),
                });
                self.queued_bytes += pcm.len();
                self.segment = None;
            }
            _ => return Err(AdapterError::InvalidResponse),
        }
        self.limits = None;
        self.force_end = false;
        self.retire_connection = false;
        Ok(())
    }

    pub fn enqueue(&mut self, actions: Vec<TurnAction>) -> Result<(), AdapterError> {
        self.ensure_live()?;
        let bytes = actions
            .iter()
            .try_fold(0usize, |total, action| match action {
                TurnAction::Audio { pcm, .. } => total.checked_add(pcm.len()),
                _ => Some(total),
            })
            .ok_or(AdapterError::InvalidEvent)?;
        if bytes > self.max_buffer_bytes.saturating_sub(self.queued_bytes) {
            return Err(AdapterError::UnsupportedParameter(
                "pending native audio buffer is full",
            ));
        }
        let result = (|| {
            for action in actions {
                match action {
                    TurnAction::Started {
                        turn,
                        start_sample,
                        speech_started,
                    } => self.turns.start(turn, start_sample, speech_started)?,
                    TurnAction::Audio { turn, pcm } => {
                        if pcm.is_empty() || !pcm.len().is_multiple_of(self.sample_bytes) {
                            return Err(AdapterError::InvalidResponse);
                        }
                        self.turns.audio(turn, pcm.len())?;
                        self.queued_bytes += pcm.len();
                        self.audio.push_back(QueuedAudio { turn, pcm });
                    }
                    TurnAction::Finished {
                        turn,
                        end_sample,
                        boundary,
                        commit_audio,
                    } => self
                        .turns
                        .finish(turn, end_sample, boundary, commit_audio)?,
                }
            }
            Ok(())
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    /// Accepted or ambiguous writes are single-use. Only a certified zero-accepted
    /// initial failure may return a command through `retry_initial_connection`.
    pub fn next_command(&mut self) -> Result<Option<NativeCommand>, AdapterError> {
        self.ensure_live()?;
        let Some(limits) = self.limits else {
            return Ok(None);
        };
        if let Some(segment) = &mut self.segment {
            if segment.ending {
                return Ok(None);
            }
            if self.force_end
                || segment.bytes == limits.max_segment_bytes
                || self
                    .audio
                    .front()
                    .is_some_and(|next| next.turn != segment.turn)
                || (self.audio.is_empty() && self.turns.is_committed(segment.turn))
            {
                segment.ending = true;
                self.force_end = false;
                return Ok(Some(NativeCommand::End {
                    segment: segment.id,
                }));
            }
        }
        let Some(mut next) = self.audio.pop_front() else {
            return Ok(None);
        };
        if self.segment.is_none() {
            let id = SegmentId(self.next_segment);
            self.next_segment = self
                .next_segment
                .checked_add(1)
                .ok_or(AdapterError::InvalidResponse)?;
            self.segment = Some(Segment {
                id,
                turn: next.turn,
                bytes: 0,
                text: String::new(),
                ending: false,
            });
        }
        let segment = self.segment.as_mut().expect("queued audio opens a segment");
        let count = next.pcm.len().min(limits.max_segment_bytes - segment.bytes);
        let pcm = next.pcm.split_to(count);
        if !next.pcm.is_empty() {
            self.audio.push_front(next);
        }
        segment.bytes += count;
        self.queued_bytes -= count;
        Ok(Some(NativeCommand::Append {
            segment: segment.id,
            pcm,
        }))
    }

    pub fn observe(&mut self, output: NativeOutput) -> Result<NativeObservation, AdapterError> {
        self.ensure_live()?;
        let result = self.observe_inner(output);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn observe_inner(&mut self, output: NativeOutput) -> Result<NativeObservation, AdapterError> {
        if let NativeOutput::Failed {
            status,
            code,
            message,
        } = output
        {
            self.failed = true;
            return Ok(NativeObservation::Failed {
                status,
                code,
                message,
            });
        }
        let active = self.segment.as_mut().ok_or(AdapterError::InvalidResponse)?;
        match output {
            NativeOutput::Hypothesis { segment, text } => {
                if segment != active.id {
                    return Err(AdapterError::InvalidResponse);
                }
                self.turns.check_text(active.turn, text.len())?;
                Ok(NativeObservation::Hypothesis {
                    item_id: self
                        .turns
                        .item_id(active.turn)
                        .ok_or(AdapterError::InvalidResponse)?
                        .to_owned(),
                    transcript: text,
                })
            }
            NativeOutput::Delta { segment, text } => {
                if segment != active.id {
                    return Err(AdapterError::InvalidResponse);
                }
                if active.text.is_empty() {
                    self.turns.segment_delta(active.turn, text.clone())?;
                } else {
                    self.turns.delta(active.turn, text.clone())?;
                }
                active.text.push_str(&text);
                Ok(NativeObservation::Continue)
            }
            NativeOutput::Completed {
                segment,
                transcript,
                input_bytes,
            } => {
                if segment != active.id
                    || !active.ending
                    || input_bytes != active.bytes as u64
                    || !transcript.starts_with(&active.text)
                {
                    return Err(AdapterError::InvalidResponse);
                }
                let suffix = transcript[active.text.len()..].to_owned();
                if active.text.is_empty() {
                    self.turns.segment_delta(active.turn, suffix)?;
                } else {
                    self.turns.delta(active.turn, suffix)?;
                }
                self.turns.recognized(active.turn, input_bytes)?;
                self.segment = None;
                let reconnect = self
                    .limits
                    .ok_or(AdapterError::InvalidResponse)?
                    .reconnect_after_segment
                    || self.retire_connection;
                self.retire_connection = false;
                self.force_end = false;
                if reconnect {
                    self.limits = None;
                }
                Ok(if reconnect {
                    NativeObservation::Reconnect
                } else {
                    NativeObservation::Continue
                })
            }
            NativeOutput::Failed { .. } => unreachable!(),
        }
    }

    /// Return true when an idle native connection can close immediately.
    pub fn rotate_connection(&mut self) -> Result<bool, AdapterError> {
        self.ensure_live()?;
        if self.segment.is_some() {
            self.force_end = true;
            self.retire_connection = true;
            Ok(false)
        } else {
            self.limits = None;
            Ok(true)
        }
    }

    /// Committed turns still drain; discarding active recognition requires cancellation.
    pub fn clear(&mut self) -> Result<bool, AdapterError> {
        self.ensure_live()?;
        let discarded = self.turns.clear_uncommitted();
        self.audio.retain(|next| !discarded.contains(&next.turn));
        self.queued_bytes = self.audio.iter().map(|next| next.pcm.len()).sum();
        let cancel = self
            .segment
            .as_ref()
            .is_some_and(|segment| discarded.contains(&segment.turn));
        if cancel {
            self.segment = None;
            self.limits = None;
            self.force_end = false;
            self.retire_connection = false;
        }
        Ok(cancel)
    }

    fn ensure_live(&self) -> Result<(), AdapterError> {
        if self.failed {
            Err(AdapterError::UpstreamUnavailable)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use muxwing_core::providers::realtime::vad::turn::Boundary;

    #[test]
    fn certified_initial_append_restores_exact_original_bytes_without_counting_the_turn_twice() {
        let mut scheduler =
            NativeScheduler::new(AudioFormat::default(), &RealtimeLimits::default()).unwrap();
        let limits = NativeLimits {
            max_segment_bytes: 4,
            max_connection_duration: None,
            reconnect_after_segment: true,
        };
        scheduler.connected(limits).unwrap();
        let original = Bytes::from_static(&[1, 0, 2, 0, 3, 0, 4, 0]);
        scheduler
            .enqueue(vec![
                TurnAction::Started {
                    turn: 0,
                    start_sample: 0,
                    speech_started: true,
                },
                TurnAction::Audio {
                    turn: 0,
                    pcm: original.clone(),
                },
                TurnAction::Finished {
                    turn: 0,
                    end_sample: 4,
                    boundary: Boundary::Manual,
                    commit_audio: true,
                },
            ])
            .unwrap();
        let first = scheduler.next_command().unwrap().unwrap();
        assert_eq!(scheduler.queued_bytes(), 4);
        scheduler.retry_initial_connection(Some(&first)).unwrap();
        assert_eq!(scheduler.queued_bytes(), original.len());
        assert!(scheduler.next_command().unwrap().is_none());
        assert!(scheduler.retry_initial_connection(Some(&first)).is_err());
        assert_eq!(scheduler.queued_bytes(), original.len());
        scheduler
            .connected(NativeLimits {
                max_segment_bytes: 8,
                ..limits
            })
            .unwrap();
        let mut submitted = Vec::new();
        let mut segment = None;
        while let Some(command) = scheduler.next_command().unwrap() {
            match command {
                NativeCommand::Append { segment: id, pcm } => {
                    assert!(segment.is_none_or(|previous| previous == id));
                    segment = Some(id);
                    submitted.extend_from_slice(&pcm);
                }
                NativeCommand::End { segment: id } => {
                    assert_eq!(segment, Some(id));
                    scheduler
                        .observe(NativeOutput::Completed {
                            segment: id,
                            transcript: "one turn".into(),
                            input_bytes: submitted.len() as u64,
                        })
                        .unwrap();
                }
            }
        }
        assert_eq!(submitted, original);
        assert_eq!(scheduler.queued_bytes(), 0);
        let events = std::iter::from_fn(|| scheduler.pop_event()).collect::<Vec<_>>();
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, ServerEventKind::SpeechStarted { .. }))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|event| matches!(event, ServerEventKind::Committed { .. }))
                .count(),
            1
        );
        let completed = events
            .iter()
            .filter(|event| matches!(event, ServerEventKind::Completed { .. }))
            .collect::<Vec<_>>();
        assert_eq!(completed.len(), 1);
        assert!(
            matches!(completed[0],ServerEventKind::Completed { transcript, usage: muxwing_core::protocol::transcription::output::TranscriptionUsage::Duration {seconds}, .. } if transcript == "one turn" && *seconds == original.len() as f64 / 48_000.0)
        );
    }

    #[test]
    fn initial_restore_rejects_wrong_segment_partial_command_and_native_output() {
        for mutation in [0, 1, 2] {
            let mut scheduler =
                NativeScheduler::new(AudioFormat::default(), &RealtimeLimits::default()).unwrap();
            scheduler
                .connected(NativeLimits {
                    max_segment_bytes: 4,
                    max_connection_duration: None,
                    reconnect_after_segment: true,
                })
                .unwrap();
            scheduler
                .enqueue(vec![
                    TurnAction::Started {
                        turn: 0,
                        start_sample: 0,
                        speech_started: true,
                    },
                    TurnAction::Audio {
                        turn: 0,
                        pcm: Bytes::from_static(&[1, 0, 2, 0]),
                    },
                ])
                .unwrap();
            let NativeCommand::Append { segment, pcm } = scheduler.next_command().unwrap().unwrap()
            else {
                panic!("expected original append")
            };
            let changed = match mutation {
                0 => NativeCommand::Append {
                    segment: SegmentId(segment.0 + 1),
                    pcm,
                },
                1 => NativeCommand::Append {
                    segment,
                    pcm: pcm.slice(..2),
                },
                _ => {
                    scheduler
                        .observe(NativeOutput::Delta {
                            segment,
                            text: "native side effect".into(),
                        })
                        .unwrap();
                    NativeCommand::Append { segment, pcm }
                }
            };
            assert!(scheduler.retry_initial_connection(Some(&changed)).is_err());
            assert!(scheduler.retry_initial_connection(None).is_err());
            assert_eq!(scheduler.queued_bytes(), 0);
        }
    }

    #[test]
    fn multiple_segments_join_only_at_the_first_settled_text_and_keep_native_prefixes() {
        let mut scheduler =
            NativeScheduler::new(AudioFormat::default(), &RealtimeLimits::default()).unwrap();
        scheduler
            .connected(NativeLimits {
                max_segment_bytes: 2,
                max_connection_duration: None,
                reconnect_after_segment: false,
            })
            .unwrap();
        scheduler
            .enqueue(vec![
                TurnAction::Started {
                    turn: 0,
                    start_sample: 0,
                    speech_started: true,
                },
                TurnAction::Audio {
                    turn: 0,
                    pcm: Bytes::from_static(&[0; 6]),
                },
                TurnAction::Finished {
                    turn: 0,
                    end_sample: 3,
                    boundary: Boundary::Silence,
                    commit_audio: true,
                },
            ])
            .unwrap();
        let mut events = Vec::new();
        for (index, transcript, deltas) in [
            (0, "The", vec![]),
            (1, "gateway", vec!["", "gate", "way"]),
            (2, "test.", vec!["te"]),
        ] {
            let segment = SegmentId(index);
            assert!(
                matches!(scheduler.next_command().unwrap(), Some(NativeCommand::Append {segment: id, ..}) if id == segment)
            );
            if index == 1 {
                assert!(matches!(
                    scheduler
                        .observe(NativeOutput::Hypothesis {
                            segment,
                            text: "revisable text".into()
                        })
                        .unwrap(),
                    NativeObservation::Hypothesis { .. }
                ));
            }
            for text in deltas {
                scheduler
                    .observe(NativeOutput::Delta {
                        segment,
                        text: text.into(),
                    })
                    .unwrap();
            }
            assert!(
                matches!(scheduler.next_command().unwrap(), Some(NativeCommand::End {segment: id}) if id == segment)
            );
            scheduler
                .observe(NativeOutput::Completed {
                    segment,
                    transcript: transcript.into(),
                    input_bytes: 2,
                })
                .unwrap();
            events.extend(std::iter::from_fn(|| scheduler.pop_event()));
        }
        let deltas: String = events
            .iter()
            .filter_map(|event| match event {
                ServerEventKind::Delta { delta, .. } => Some(delta.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(deltas, "The gateway test.");
        let completed = events
            .iter()
            .filter_map(|event| match event {
                ServerEventKind::Completed { transcript, .. } => Some(transcript.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(completed, [deltas.as_str()]);
    }
}
