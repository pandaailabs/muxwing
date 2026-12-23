//! Sample-based segmentation of original mono PCM; scoring and transport are external.
use crate::{protocol::realtime::ResolvedServerVad, providers::AdapterError};
use bytes::Bytes;
use std::collections::VecDeque;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Boundary {
    Silence,
    Manual,
}

#[derive(Debug, PartialEq, Eq)]
pub enum TurnAction {
    Started {
        turn: u64,
        start_sample: u64,
        speech_started: bool,
    },
    Audio {
        turn: u64,
        pcm: Bytes,
    },
    Finished {
        turn: u64,
        end_sample: u64,
        boundary: Boundary,
        commit_audio: bool,
    },
}

struct Active {
    turn: u64,
    last_voice_end: u64,
}

struct Speech {
    turn: u64,
    last_voice_end: u64,
}

pub struct TurnController {
    sample_rate: u32,
    threshold: f32,
    prefix_samples: usize,
    silence_samples: u64,
    cursor: u64,
    next_turn: u64,
    max_turns: u64,
    max_buffer_bytes: usize,
    idle: VecDeque<u8>,
    active: Option<Active>,
    speech: Option<Speech>,
}

impl TurnController {
    pub fn new(
        config: ResolvedServerVad,
        sample_rate: u32,
        start_sample: u64,
        max_buffer_bytes: usize,
        max_turns: usize,
    ) -> Result<Self, AdapterError> {
        if sample_rate == 0
            || max_turns == 0
            || !config.threshold.is_finite()
            || !(0.0..=1.0).contains(&config.threshold)
        {
            return Err(AdapterError::InvalidRequest);
        }
        let samples = |ms: u64| {
            ms.checked_mul(u64::from(sample_rate))
                .map(|value| value / 1000)
                .ok_or(AdapterError::InvalidRequest)
        };
        let prefix = samples(config.prefix_padding_ms)?;
        let silence = samples(config.silence_duration_ms)?;
        let budget =
            u64::try_from(max_buffer_bytes / 2).map_err(|_| AdapterError::InvalidRequest)?;
        if prefix > budget || silence > budget {
            return Err(AdapterError::UnsupportedParameter(
                "VAD padding or silence exceeds the audio buffer budget",
            ));
        }
        Ok(Self {
            sample_rate,
            threshold: config.threshold,
            prefix_samples: usize::try_from(prefix).map_err(|_| AdapterError::InvalidRequest)?,
            silence_samples: silence,
            cursor: start_sample,
            next_turn: 0,
            max_turns: u64::try_from(max_turns).map_err(|_| AdapterError::InvalidRequest)?,
            max_buffer_bytes,
            idle: VecDeque::new(),
            active: None,
            speech: None,
        })
    }

    pub fn cursor(&self) -> u64 {
        self.cursor
    }

    pub fn active_turn(&self) -> Option<u64> {
        self.active.as_ref().map(|active| active.turn)
    }

    pub fn buffered_bytes(&self) -> usize {
        self.idle.len()
    }

    pub fn milliseconds(&self, sample: u64) -> Result<u64, AdapterError> {
        let rate = u64::from(self.sample_rate);
        let whole = (sample / rate)
            .checked_mul(1000)
            .ok_or(AdapterError::InvalidEvent)?;
        whole
            .checked_add((sample % rate) * 1000 / rate)
            .ok_or(AdapterError::InvalidEvent)
    }

    fn check_buffer_budget(&self, bytes: usize) -> Result<(), AdapterError> {
        if self
            .idle
            .len()
            .checked_add(bytes)
            .is_none_or(|total| total > self.max_buffer_bytes)
        {
            return Err(AdapterError::UnsupportedParameter(
                "VAD audio buffer is full",
            ));
        }
        Ok(())
    }

    /// `pcm` covers the next contiguous source interval assigned to this score.
    /// A detector may use a resampled copy; emitted audio retains the original bytes.
    pub fn frame(&mut self, pcm: Bytes, probability: f32) -> Result<Vec<TurnAction>, AdapterError> {
        if pcm.is_empty() || !pcm.len().is_multiple_of(2) {
            return Err(AdapterError::InvalidEvent);
        }
        if !probability.is_finite() || !(0.0..=1.0).contains(&probability) {
            return Err(AdapterError::InvalidResponse);
        }
        self.check_buffer_budget(pcm.len())?;
        let count = u64::try_from(pcm.len() / 2).map_err(|_| AdapterError::InvalidEvent)?;
        let start = self.cursor;
        let end = start.checked_add(count).ok_or(AdapterError::InvalidEvent)?;
        let voiced = probability >= self.threshold;
        if voiced && end.checked_add(self.silence_samples).is_none() {
            return Err(AdapterError::InvalidEvent);
        }
        if self.active.is_none() && voiced && self.next_turn >= self.max_turns {
            return Err(AdapterError::UnsupportedParameter(
                "VAD transcription item limit reached",
            ));
        }
        let mut output = Vec::new();
        if self.active.is_none() {
            if !voiced {
                if let Some(speech) = &self.speech {
                    let stop = speech
                        .last_voice_end
                        .checked_add(self.silence_samples)
                        .ok_or(AdapterError::InvalidEvent)?;
                    if end >= stop {
                        output.push(TurnAction::Finished {
                            turn: speech.turn,
                            end_sample: stop,
                            boundary: Boundary::Silence,
                            commit_audio: false,
                        });
                        self.speech = None;
                        let suffix = usize::try_from(stop - start)
                            .map_err(|_| AdapterError::InvalidEvent)?
                            * 2;
                        self.idle.clear();
                        self.idle.extend(&pcm[suffix..]);
                        self.cursor = end;
                        return Ok(output);
                    }
                }
                self.idle.extend(pcm.as_ref());
                self.cursor = end;
                return Ok(output);
            }
            let turn = self.next_turn;
            let head_bytes = self.idle.len().min(self.prefix_samples * 2);
            let head_samples =
                u64::try_from(head_bytes / 2).map_err(|_| AdapterError::InvalidEvent)?;
            let start_sample = start
                .checked_sub(head_samples)
                .ok_or(AdapterError::InvalidEvent)?;
            self.next_turn += 1;
            self.idle.drain(..self.idle.len() - head_bytes);
            output.push(TurnAction::Started {
                turn,
                start_sample,
                speech_started: self.speech.is_none(),
            });
            if !self.idle.is_empty() {
                output.push(TurnAction::Audio {
                    turn,
                    pcm: Bytes::from(self.idle.drain(..).collect::<Vec<_>>()),
                });
            }
            self.active = Some(Active {
                turn,
                last_voice_end: end,
            });
            self.speech = Some(Speech {
                turn,
                last_voice_end: end,
            });
        }
        let active = self.active.as_mut().expect("voiced frame opened a turn");
        if voiced {
            active.last_voice_end = end;
            self.speech = Some(Speech {
                turn: active.turn,
                last_voice_end: end,
            });
        }
        let stop = active
            .last_voice_end
            .checked_add(self.silence_samples)
            .ok_or(AdapterError::InvalidEvent)?;
        if !voiced && end >= stop {
            let accepted =
                usize::try_from(stop - start).map_err(|_| AdapterError::InvalidEvent)? * 2;
            let turn = active.turn;
            if accepted > 0 {
                output.push(TurnAction::Audio {
                    turn,
                    pcm: pcm.slice(..accepted),
                });
            }
            output.push(TurnAction::Finished {
                turn,
                end_sample: stop,
                boundary: Boundary::Silence,
                commit_audio: true,
            });
            self.active = None;
            self.speech = None;
            self.idle.extend(&pcm[accepted..]);
        } else {
            output.push(TurnAction::Audio {
                turn: active.turn,
                pcm,
            });
        }
        self.cursor = end;
        Ok(output)
    }

    /// A caller commit is distinct from a detected speech stop.
    pub fn commit(&mut self) -> Result<Vec<TurnAction>, AdapterError> {
        if let Some(active) = self.active.take() {
            self.idle.clear();
            return Ok(vec![TurnAction::Finished {
                turn: active.turn,
                end_sample: self.cursor,
                boundary: Boundary::Manual,
                commit_audio: true,
            }]);
        }
        if self.idle.is_empty() {
            return Err(AdapterError::InvalidEvent);
        }
        if self.next_turn >= self.max_turns {
            return Err(AdapterError::UnsupportedParameter(
                "VAD transcription item limit reached",
            ));
        }
        let samples = u64::try_from(self.idle.len() / 2).map_err(|_| AdapterError::InvalidEvent)?;
        let start_sample = self
            .cursor
            .checked_sub(samples)
            .ok_or(AdapterError::InvalidEvent)?;
        let turn = self.next_turn;
        self.next_turn += 1;
        Ok(vec![
            TurnAction::Started {
                turn,
                start_sample,
                speech_started: false,
            },
            TurnAction::Audio {
                turn,
                pcm: Bytes::from(self.idle.drain(..).collect::<Vec<_>>()),
            },
            TurnAction::Finished {
                turn,
                end_sample: self.cursor,
                boundary: Boundary::Manual,
                commit_audio: true,
            },
        ])
    }

    /// Clear discards audio but never rewinds the session's source time or IDs.
    pub fn clear(&mut self) {
        self.active = None;
        self.speech = None;
        self.idle.clear();
    }

    /// Include source audio still queued in the resampler when a client clears.
    pub fn clear_at(&mut self, source_sample: u64) -> Result<(), AdapterError> {
        if source_sample < self.cursor {
            return Err(AdapterError::InvalidEvent);
        }
        self.clear();
        self.cursor = source_sample;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(prefix: u64, silence: u64) -> ResolvedServerVad {
        ResolvedServerVad {
            threshold: 0.5,
            prefix_padding_ms: prefix,
            silence_duration_ms: silence,
        }
    }
    fn pcm(start: u16, samples: usize) -> Bytes {
        Bytes::from(
            (0..samples)
                .flat_map(|i| start.wrapping_add(i as u16).to_le_bytes())
                .collect::<Vec<_>>(),
        )
    }
    fn audio(actions: &[TurnAction]) -> Vec<u8> {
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

    #[test]
    fn exact_prefix_and_silence_split_preserve_original_pcm_and_the_remaining_suffix() {
        let mut controller = TurnController::new(config(3, 5), 1000, 0, 128, 8).unwrap();
        let original = pcm(0, 23);
        assert!(
            controller
                .frame(original.slice(..10), 0.1)
                .unwrap()
                .is_empty()
        );
        let started = controller.frame(original.slice(10..18), 0.8).unwrap();
        assert_eq!(
            started[0],
            TurnAction::Started {
                turn: 0,
                start_sample: 2,
                speech_started: true,
            }
        );
        let stopped = controller.frame(original.slice(18..34), 0.1).unwrap();
        assert_eq!(
            stopped.last().unwrap(),
            &TurnAction::Finished {
                turn: 0,
                end_sample: 14,
                boundary: Boundary::Silence,
                commit_audio: true,
            }
        );
        let mut first = audio(&started);
        first.extend(audio(&stopped));
        assert_eq!(first, original[4..28]);
        let next = controller.frame(original.slice(34..), 0.8).unwrap();
        assert_eq!(
            next[0],
            TurnAction::Started {
                turn: 1,
                start_sample: 14,
                speech_started: true,
            }
        );
        assert_eq!(audio(&next), original[28..]);
        assert_eq!(controller.cursor(), 23);
    }

    #[test]
    fn quiet_manual_commit_keeps_all_original_audio_without_synthesizing_speech() {
        let mut controller = TurnController::new(config(3, 5), 1000, 100, 64, 3).unwrap();
        assert!(controller.frame(pcm(0, 4), 0.1).unwrap().is_empty());
        assert!(controller.frame(pcm(4, 6), 0.1).unwrap().is_empty());
        assert_eq!(controller.buffered_bytes(), 20);
        assert_eq!(controller.cursor(), 110);
        assert_eq!(
            controller.commit().unwrap(),
            vec![
                TurnAction::Started {
                    turn: 0,
                    start_sample: 100,
                    speech_started: false
                },
                TurnAction::Audio {
                    turn: 0,
                    pcm: pcm(0, 10)
                },
                TurnAction::Finished {
                    turn: 0,
                    end_sample: 110,
                    boundary: Boundary::Manual,
                    commit_audio: true
                },
            ]
        );
        assert_eq!(controller.buffered_bytes(), 0);
        assert_eq!(controller.cursor(), 110);
        assert!(controller.active_turn().is_none());
        assert!(matches!(
            controller.commit(),
            Err(AdapterError::InvalidEvent)
        ));
        controller.frame(pcm(10, 2), 0.1).unwrap();
        let next = controller.commit().unwrap();
        assert_eq!(
            next[0],
            TurnAction::Started {
                turn: 1,
                start_sample: 110,
                speech_started: false
            }
        );
        assert_eq!(audio(&next), pcm(10, 2));
    }

    #[test]
    fn automatic_start_uses_only_prefix_and_manual_commit_uses_the_full_stop_suffix() {
        let mut controller = TurnController::new(config(3, 5), 1000, 0, 128, 4).unwrap();
        controller.frame(pcm(0, 10), 0.1).unwrap();
        assert_eq!(controller.buffered_bytes(), 20);
        let start = controller.frame(pcm(10, 2), 0.9).unwrap();
        assert_eq!(
            start[0],
            TurnAction::Started {
                turn: 0,
                start_sample: 7,
                speech_started: true
            }
        );
        assert_eq!(audio(&start), pcm(7, 5));
        assert_eq!(controller.buffered_bytes(), 0);
        let stop = controller.frame(pcm(12, 8), 0.1).unwrap();
        assert_eq!(audio(&stop), pcm(12, 5));
        assert_eq!(
            stop.last().unwrap(),
            &TurnAction::Finished {
                turn: 0,
                end_sample: 17,
                boundary: Boundary::Silence,
                commit_audio: true
            }
        );
        assert_eq!(controller.buffered_bytes(), 6);
        let manual = controller.commit().unwrap();
        assert_eq!(
            manual[0],
            TurnAction::Started {
                turn: 1,
                start_sample: 17,
                speech_started: false
            }
        );
        assert_eq!(audio(&manual), pcm(17, 3));
        assert_eq!(
            manual.last().unwrap(),
            &TurnAction::Finished {
                turn: 1,
                end_sample: 20,
                boundary: Boundary::Manual,
                commit_audio: true
            }
        );
    }

    #[test]
    fn budget_and_turn_limit_rejections_preserve_idle_audio_clock_and_ids() {
        let mut controller = TurnController::new(config(1, 1), 1000, 0, 8, 1).unwrap();
        controller.frame(pcm(0, 3), 0.1).unwrap();
        for probability in [0.1, 0.9] {
            assert!(matches!(
                controller.frame(pcm(3, 2), probability),
                Err(AdapterError::UnsupportedParameter(_))
            ));
            assert_eq!(controller.cursor(), 3);
            assert_eq!(controller.buffered_bytes(), 6);
            assert!(controller.active_turn().is_none());
        }
        controller.frame(pcm(3, 1), 0.1).unwrap();
        assert_eq!(controller.buffered_bytes(), 8);
        let manual = controller.commit().unwrap();
        assert_eq!(
            manual[0],
            TurnAction::Started {
                turn: 0,
                start_sample: 0,
                speech_started: false
            }
        );
        assert_eq!(audio(&manual), pcm(0, 4));
        controller.frame(pcm(4, 1), 0.1).unwrap();
        assert!(matches!(
            controller.commit(),
            Err(AdapterError::UnsupportedParameter(_))
        ));
        assert!(matches!(
            controller.frame(pcm(5, 1), 0.9),
            Err(AdapterError::UnsupportedParameter(_))
        ));
        assert_eq!(controller.cursor(), 5);
        assert_eq!(controller.buffered_bytes(), 2);
        controller.clear();
        assert_eq!(controller.buffered_bytes(), 0);
        assert_eq!(controller.cursor(), 5);
        assert!(matches!(
            controller.commit(),
            Err(AdapterError::InvalidEvent)
        ));
    }

    #[test]
    fn manual_speech_stop_discards_uncommitted_tail_and_keeps_only_post_stop_audio() {
        let mut controller = TurnController::new(config(3, 5), 1000, 0, 128, 4).unwrap();
        controller.frame(pcm(0, 5), 0.9).unwrap();
        controller.commit().unwrap();
        controller.frame(pcm(5, 2), 0.1).unwrap();
        assert_eq!(controller.buffered_bytes(), 4);
        assert_eq!(
            controller.frame(pcm(7, 6), 0.1).unwrap(),
            vec![TurnAction::Finished {
                turn: 0,
                end_sample: 10,
                boundary: Boundary::Silence,
                commit_audio: false
            }]
        );
        assert_eq!(controller.buffered_bytes(), 6);
        let manual = controller.commit().unwrap();
        assert_eq!(
            manual[0],
            TurnAction::Started {
                turn: 1,
                start_sample: 10,
                speech_started: false
            }
        );
        assert_eq!(audio(&manual), pcm(10, 3));
        assert_eq!(controller.buffered_bytes(), 0);
    }

    #[test]
    fn clear_discards_quiet_audio_and_pending_speech_without_rewinding_turn_ids() {
        let mut controller = TurnController::new(config(3, 5), 1000, 0, 128, 4).unwrap();
        controller.frame(pcm(0, 5), 0.9).unwrap();
        controller.commit().unwrap();
        controller.frame(pcm(5, 2), 0.1).unwrap();
        assert_eq!(controller.buffered_bytes(), 4);
        controller.clear_at(11).unwrap();
        assert_eq!(controller.cursor(), 11);
        assert_eq!(controller.buffered_bytes(), 0);
        assert!(matches!(
            controller.commit(),
            Err(AdapterError::InvalidEvent)
        ));
        let next = controller.frame(pcm(11, 2), 0.9).unwrap();
        assert_eq!(
            next[0],
            TurnAction::Started {
                turn: 1,
                start_sample: 11,
                speech_started: true
            }
        );
        assert_eq!(audio(&next), pcm(11, 2));
    }

    #[test]
    fn silence_is_contiguous_and_a_brief_pause_does_not_finish_a_turn() {
        let mut controller = TurnController::new(config(0, 5), 1000, 0, 128, 8).unwrap();
        controller.frame(pcm(0, 3), 0.9).unwrap();
        assert!(matches!(
            controller.frame(pcm(3, 4), 0.1).unwrap()[0],
            TurnAction::Audio { .. }
        ));
        controller.frame(pcm(7, 2), 0.8).unwrap();
        let stopped = controller.frame(pcm(9, 8), 0.1).unwrap();
        assert_eq!(
            stopped.last().unwrap(),
            &TurnAction::Finished {
                turn: 0,
                end_sample: 14,
                boundary: Boundary::Silence,
                commit_audio: true,
            }
        );
    }

    #[test]
    fn clear_and_manual_commit_do_not_rewind_the_source_timeline_or_reuse_ids() {
        let mut controller = TurnController::new(config(3, 5), 1000, 100, 128, 8).unwrap();
        controller.frame(pcm(0, 5), 0.8).unwrap();
        assert_eq!(
            controller.commit().unwrap(),
            vec![TurnAction::Finished {
                turn: 0,
                end_sample: 105,
                boundary: Boundary::Manual,
                commit_audio: true,
            }]
        );
        controller.frame(pcm(5, 4), 0.1).unwrap();
        controller.clear();
        let next = controller.frame(pcm(9, 5), 0.8).unwrap();
        assert_eq!(
            next[0],
            TurnAction::Started {
                turn: 1,
                start_sample: 109,
                speech_started: true,
            }
        );
        assert_eq!(audio(&next), pcm(9, 5));
        assert_eq!(controller.milliseconds(controller.cursor()).unwrap(), 114);
    }

    #[test]
    fn invalid_frames_and_exhausted_item_budget_leave_the_cursor_unchanged() {
        let mut controller = TurnController::new(config(0, 0), 1000, 0, 128, 1).unwrap();
        for (bytes, score) in [
            (Bytes::new(), 0.8),
            (Bytes::from_static(&[1]), 0.8),
            (pcm(0, 2), f32::NAN),
        ] {
            assert!(controller.frame(bytes, score).is_err());
            assert_eq!(controller.cursor(), 0);
        }
        controller.frame(pcm(0, 2), 0.8).unwrap();
        controller.commit().unwrap();
        assert!(controller.frame(pcm(2, 2), 0.8).is_err());
        assert_eq!(controller.cursor(), 2);
        assert!(TurnController::new(config(u64::MAX, 5), 24000, 0, 128, 8).is_err());
        assert!(TurnController::new(config(100, 5), 24000, 0, 128, 8).is_err());
    }

    #[test]
    fn manual_commit_during_speech_opens_a_new_item_without_repeating_speech_started() {
        let mut controller = TurnController::new(config(3, 5), 1000, 0, 128, 8).unwrap();
        controller.frame(pcm(0, 5), 0.8).unwrap();
        controller.commit().unwrap();
        let continued = controller.frame(pcm(5, 4), 0.8).unwrap();
        assert_eq!(
            continued[0],
            TurnAction::Started {
                turn: 1,
                start_sample: 5,
                speech_started: false,
            }
        );
        assert_eq!(audio(&continued), pcm(5, 4));
        let stopped = controller.frame(pcm(9, 8), 0.1).unwrap();
        assert_eq!(
            stopped.last().unwrap(),
            &TurnAction::Finished {
                turn: 1,
                end_sample: 14,
                boundary: Boundary::Silence,
                commit_audio: true,
            }
        );
        let resumed = controller.frame(pcm(17, 4), 0.8).unwrap();
        assert_eq!(
            resumed[0],
            TurnAction::Started {
                turn: 2,
                start_sample: 14,
                speech_started: true,
            }
        );
    }

    #[test]
    fn silence_after_a_manual_commit_stops_speech_without_a_second_audio_commit() {
        let mut controller = TurnController::new(config(3, 5), 1000, 0, 128, 8).unwrap();
        controller.frame(pcm(0, 5), 0.8).unwrap();
        controller.commit().unwrap();
        assert!(controller.frame(pcm(5, 2), 0.1).unwrap().is_empty());
        let stop = controller.frame(pcm(7, 6), 0.1).unwrap();
        assert_eq!(
            stop,
            [TurnAction::Finished {
                turn: 0,
                end_sample: 10,
                boundary: Boundary::Silence,
                commit_audio: false,
            }]
        );
        let next = controller.frame(pcm(13, 2), 0.8).unwrap();
        assert_eq!(
            next[0],
            TurnAction::Started {
                turn: 1,
                start_sample: 10,
                speech_started: true,
            }
        );
        assert_eq!(audio(&next), pcm(10, 5));
    }

    #[test]
    fn clear_includes_queued_source_samples_and_keeps_the_clock_monotonic() {
        let mut controller = TurnController::new(config(3, 5), 24000, 0, 24000, 8).unwrap();
        controller.frame(pcm(0, 512), 0.8).unwrap();
        controller.clear_at(720).unwrap();
        assert!(controller.clear_at(719).is_err());
        assert_eq!(controller.cursor(), 720);
        let next = controller.frame(pcm(720, 512), 0.8).unwrap();
        assert_eq!(
            next[0],
            TurnAction::Started {
                turn: 1,
                start_sample: 720,
                speech_started: true,
            }
        );
        assert_eq!(controller.milliseconds(720).unwrap(), 30);
        assert_eq!(audio(&next), pcm(720, 512));
    }

    #[test]
    fn clock_overflow_is_rejected_before_advancing_segmentation() {
        let mut controller = TurnController::new(config(0, 5), 1000, u64::MAX - 3, 128, 8).unwrap();
        assert!(controller.frame(pcm(0, 2), 0.8).is_err());
        assert_eq!(controller.cursor(), u64::MAX - 3);
        assert!(controller.active_turn().is_none());
        assert!(controller.frame(pcm(0, 4), 0.1).is_err());
        assert_eq!(controller.cursor(), u64::MAX - 3);
        assert_eq!(controller.milliseconds(u64::MAX).unwrap(), u64::MAX);
        let slow_clock = TurnController::new(config(0, 0), 1, 0, 128, 8).unwrap();
        assert!(slow_clock.milliseconds(u64::MAX).is_err());
    }
}
