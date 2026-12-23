//! Public transcription items outlive individual native recognition segments.
use muxwing_core::providers::realtime::vad::turn::Boundary;
use muxwing_core::{
    protocol::{
        realtime::{AudioEncoding, AudioFormat, ServerEventKind},
        transcription::output::TranscriptionUsage,
    },
    providers::{AdapterError, realtime::RealtimeLimits},
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

// One finish can produce stopped, committed, buffered delta and completed.
// Reserve this bounded tail even when max_pending_items is one.
const FINISH_EVENT_RESERVE: usize = 4;
const ASCII_SEGMENT_END_PUNCTUATION: &[char] =
    &['.', '!', '?', ',', ';', ':', ')', ']', '}', '"', '\''];

/// Independent ASCII words/sentences need a separator; native deltas and
/// scripts written without spaces retain their original concatenation.
fn needs_segment_space(previous: &str, next: &str) -> bool {
    previous.chars().next_back().is_some_and(|last| {
        (last.is_ascii_alphanumeric() || ASCII_SEGMENT_END_PUNCTUATION.contains(&last))
            && next
                .chars()
                .next()
                .is_some_and(|first| first.is_ascii_alphanumeric())
    })
}

struct Identity {
    item_id: String,
    start_sample: u64,
    stopped: bool,
    cleared: bool,
}

struct Pending {
    source_bytes: u64,
    recognized_bytes: u64,
    transcript: String,
    committed: bool,
}

pub(super) struct PublicTurns {
    format: AudioFormat,
    sample_rate: u32,
    max_pending: usize,
    max_session: usize,
    max_transcript_bytes: usize,
    max_events: usize,
    next_turn: u64,
    previous_item_id: Option<String>,
    // Completed identities retain no transcript, but can receive a later VAD stop.
    identities: BTreeMap<u64, Identity>,
    pending: BTreeMap<u64, Pending>,
    events: VecDeque<ServerEventKind>,
}

impl PublicTurns {
    pub(super) fn new(format: AudioFormat, limits: &RealtimeLimits) -> Result<Self, AdapterError> {
        format.validate()?;
        limits
            .validate()
            .map_err(|_| AdapterError::InvalidRequest)?;
        let sample_rate = match format.encoding {
            AudioEncoding::Pcm => AudioFormat::PCM_RATE,
            AudioEncoding::Pcmu | AudioEncoding::Pcma => 8_000,
        };
        let max_events = limits
            .max_pending_items
            .checked_add(FINISH_EVENT_RESERVE)
            .ok_or(AdapterError::InvalidRequest)?;
        Ok(Self {
            format,
            sample_rate,
            max_pending: limits.max_pending_items,
            max_session: limits.max_session_items,
            max_transcript_bytes: limits.max_transcript_bytes,
            max_events,
            next_turn: 0,
            previous_item_id: None,
            identities: BTreeMap::new(),
            pending: BTreeMap::new(),
            events: VecDeque::new(),
        })
    }

    pub(super) fn start(
        &mut self,
        turn: u64,
        start_sample: u64,
        speech_started: bool,
    ) -> Result<(), AdapterError> {
        let next = turn.checked_add(1).ok_or(AdapterError::InvalidEvent)?;
        if turn < self.next_turn || self.pending.values().any(|turn| !turn.committed) {
            return Err(AdapterError::InvalidEvent);
        }
        if self.pending.len() >= self.max_pending || self.identities.len() >= self.max_session {
            return Err(AdapterError::UnsupportedParameter(
                "realtime transcription item limit reached",
            ));
        }
        let start_ms = self.milliseconds(start_sample)?;
        self.check_events(usize::from(speech_started))?;
        let item_id = format!("item_{}", uuid::Uuid::new_v4().simple());
        if speech_started {
            self.events.push_back(ServerEventKind::SpeechStarted {
                audio_start_ms: start_ms,
                item_id: item_id.clone(),
            });
        }
        self.identities.insert(
            turn,
            Identity {
                item_id,
                start_sample,
                stopped: false,
                cleared: false,
            },
        );
        self.pending.insert(
            turn,
            Pending {
                source_bytes: 0,
                recognized_bytes: 0,
                transcript: String::new(),
                committed: false,
            },
        );
        self.next_turn = next;
        Ok(())
    }

    pub(super) fn audio(&mut self, turn: u64, bytes: usize) -> Result<(), AdapterError> {
        if bytes == 0 {
            return Err(AdapterError::InvalidEvent);
        }
        self.format.duration_seconds(bytes)?;
        let pending = self
            .pending
            .get_mut(&turn)
            .ok_or(AdapterError::InvalidEvent)?;
        if pending.committed {
            return Err(AdapterError::InvalidEvent);
        }
        let bytes = u64::try_from(bytes).map_err(|_| AdapterError::InvalidEvent)?;
        let total = pending
            .source_bytes
            .checked_add(bytes)
            .ok_or(AdapterError::InvalidEvent)?;
        usize::try_from(total).map_err(|_| AdapterError::InvalidEvent)?;
        pending.source_bytes = total;
        Ok(())
    }

    pub(super) fn finish(
        &mut self,
        turn: u64,
        end_sample: u64,
        boundary: Boundary,
        commit_audio: bool,
    ) -> Result<(), AdapterError> {
        let identity = self
            .identities
            .get(&turn)
            .ok_or(AdapterError::InvalidEvent)?;
        if identity.cleared
            || end_sample < identity.start_sample
            || (boundary == Boundary::Manual && !commit_audio)
            || (boundary == Boundary::Silence && identity.stopped)
            || (!commit_audio && self.pending.get(&turn).is_some_and(|turn| !turn.committed))
        {
            return Err(AdapterError::InvalidEvent);
        }
        let mut events = Vec::with_capacity(FINISH_EVENT_RESERVE);
        if boundary == Boundary::Silence {
            events.push(ServerEventKind::SpeechStopped {
                audio_end_ms: self.milliseconds(end_sample)?,
                item_id: identity.item_id.clone(),
            });
        }
        let completed = if commit_audio {
            let pending = self.pending.get(&turn).ok_or(AdapterError::InvalidEvent)?;
            if pending.committed || pending.source_bytes == 0 {
                return Err(AdapterError::InvalidEvent);
            }
            events.push(ServerEventKind::Committed {
                item_id: identity.item_id.clone(),
                previous_item_id: self.previous_item_id.clone(),
            });
            if !pending.transcript.is_empty() {
                events.push(ServerEventKind::Delta {
                    item_id: identity.item_id.clone(),
                    content_index: 0,
                    delta: pending.transcript.clone(),
                });
            }
            self.completed_event(turn, pending.recognized_bytes, true)?
        } else {
            None
        };
        let is_completed = completed.is_some();
        events.extend(completed);
        self.check_events(events.len())?;
        if boundary == Boundary::Silence {
            self.identities.get_mut(&turn).unwrap().stopped = true;
        }
        if commit_audio {
            self.previous_item_id = Some(self.identities[&turn].item_id.clone());
            self.pending.get_mut(&turn).unwrap().committed = true;
        }
        if is_completed {
            self.pending.remove(&turn);
        }
        self.events.extend(events);
        Ok(())
    }

    pub(super) fn check_text(&self, turn: u64, bytes: usize) -> Result<(), AdapterError> {
        let pending = self
            .pending
            .get(&turn)
            .ok_or(AdapterError::InvalidResponse)?;
        if bytes
            > self
                .max_transcript_bytes
                .saturating_sub(pending.transcript.len())
        {
            return Err(AdapterError::UnsupportedParameter(
                "realtime transcription text budget exceeded",
            ));
        }
        Ok(())
    }

    pub(super) fn delta(&mut self, turn: u64, text: String) -> Result<(), AdapterError> {
        self.check_text(turn, text.len())?;
        let pending = self
            .pending
            .get(&turn)
            .ok_or(AdapterError::InvalidResponse)?;
        let emit = pending.committed && !text.is_empty();
        self.check_events(usize::from(emit))?;
        if emit {
            self.events.push_back(ServerEventKind::Delta {
                item_id: self.identities[&turn].item_id.clone(),
                content_index: 0,
                delta: text.clone(),
            });
        }
        self.pending
            .get_mut(&turn)
            .unwrap()
            .transcript
            .push_str(&text);
        Ok(())
    }

    /// Only the first settled text of an independent native segment enters here.
    /// Inserted separators count toward the same bounded public transcript.
    pub(super) fn segment_delta(
        &mut self,
        turn: u64,
        mut text: String,
    ) -> Result<(), AdapterError> {
        let pending = self
            .pending
            .get(&turn)
            .ok_or(AdapterError::InvalidResponse)?;
        if needs_segment_space(&pending.transcript, &text) {
            let bytes = text
                .len()
                .checked_add(1)
                .ok_or(AdapterError::InvalidResponse)?;
            self.check_text(turn, bytes)?;
            text.insert(0, ' ');
        }
        self.delta(turn, text)
    }

    /// Each call is one completed native segment's bytes, never connection totals.
    pub(super) fn recognized(&mut self, turn: u64, input_bytes: u64) -> Result<(), AdapterError> {
        let bytes = usize::try_from(input_bytes).map_err(|_| AdapterError::InvalidResponse)?;
        if bytes == 0 || self.format.duration_seconds(bytes).is_err() {
            return Err(AdapterError::InvalidResponse);
        }
        let pending = self
            .pending
            .get(&turn)
            .ok_or(AdapterError::InvalidResponse)?;
        let total = pending
            .recognized_bytes
            .checked_add(input_bytes)
            .filter(|total| *total <= pending.source_bytes)
            .ok_or(AdapterError::InvalidResponse)?;
        let completed = self.completed_event(turn, total, pending.committed)?;
        self.check_events(usize::from(completed.is_some()))?;
        self.pending.get_mut(&turn).unwrap().recognized_bytes = total;
        if let Some(event) = completed {
            self.pending.remove(&turn);
            self.events.push_back(event);
        }
        Ok(())
    }

    pub(super) fn is_committed(&self, turn: u64) -> bool {
        self.pending.get(&turn).is_some_and(|turn| turn.committed)
    }

    pub(super) fn item_id(&self, turn: u64) -> Option<&str> {
        self.identities
            .get(&turn)
            .filter(|identity| !identity.cleared)
            .map(|identity| identity.item_id.as_str())
    }

    pub(super) fn clear_uncommitted(&mut self) -> Vec<u64> {
        let turns: Vec<_> = self
            .pending
            .iter()
            .filter_map(|(turn, pending)| (!pending.committed).then_some(*turn))
            .collect();
        let mut cleared_ids = BTreeSet::new();
        for turn in &turns {
            self.pending.remove(turn);
            let identity = self.identities.get_mut(turn).unwrap();
            identity.cleared = true;
            cleared_ids.insert(identity.item_id.clone());
        }
        self.events.retain(|event| {
            !matches!(event,
                ServerEventKind::SpeechStarted { item_id, .. } if cleared_ids.contains(item_id)
            )
        });
        turns
    }

    pub(super) fn can_reconfigure(&self) -> bool {
        self.pending.is_empty()
    }

    pub(super) fn next_turn(&self) -> u64 {
        self.next_turn
    }

    pub(super) fn pop_event(&mut self) -> Option<ServerEventKind> {
        self.events.pop_front()
    }

    fn completed_event(
        &self,
        turn: u64,
        recognized_bytes: u64,
        committed: bool,
    ) -> Result<Option<ServerEventKind>, AdapterError> {
        let pending = &self.pending[&turn];
        if !committed || recognized_bytes != pending.source_bytes {
            return Ok(None);
        }
        let bytes =
            usize::try_from(pending.source_bytes).map_err(|_| AdapterError::InvalidResponse)?;
        Ok(Some(ServerEventKind::Completed {
            item_id: self.identities[&turn].item_id.clone(),
            content_index: 0,
            transcript: pending.transcript.clone(),
            usage: TranscriptionUsage::Duration {
                seconds: self.format.duration_seconds(bytes)?,
            },
        }))
    }

    fn milliseconds(&self, sample: u64) -> Result<u64, AdapterError> {
        let rate = u64::from(self.sample_rate);
        (sample / rate)
            .checked_mul(1000)
            .and_then(|whole| whole.checked_add((sample % rate) * 1000 / rate))
            .ok_or(AdapterError::InvalidEvent)
    }

    fn check_events(&self, count: usize) -> Result<(), AdapterError> {
        if count > self.max_events.saturating_sub(self.events.len()) {
            return Err(AdapterError::UnsupportedParameter(
                "realtime event queue is full",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn turns() -> PublicTurns {
        PublicTurns::new(AudioFormat::default(), &RealtimeLimits::default()).unwrap()
    }

    fn drain(turns: &mut PublicTurns) -> Vec<serde_json::Value> {
        std::iter::from_fn(|| turns.pop_event())
            .map(|event| serde_json::to_value(event).unwrap())
            .collect()
    }

    #[test]
    fn independent_segment_words_and_sentences_keep_spacing_and_non_ascii_text() {
        for (first, next, expected) in [
            ("The", "gateway", "The gateway"),
            ("done.", "Next", "done. Next"),
            ("done!", "Next", "done! Next"),
            ("one,", "two", "one, two"),
            ("go", "go", "go go"),
            ("hello ", "world", "hello world"),
            ("hello", " world", "hello world"),
            ("hello\n", "world", "hello\nworld"),
            ("hello", ".", "hello."),
            ("(", "word", "(word"),
            ("", "word", "word"),
            ("word", "", "word"),
            ("你好", "世界", "你好世界"),
            ("你好。", "世界", "你好。世界"),
            ("test", "你好", "test你好"),
            ("你好", "test", "你好test"),
        ] {
            let mut turns = turns();
            turns.start(0, 0, false).unwrap();
            turns.audio(0, 2).unwrap();
            turns.segment_delta(0, first.into()).unwrap();
            turns.segment_delta(0, next.into()).unwrap();
            assert_eq!(
                turns.pending[&0].transcript, expected,
                "{first:?}, {next:?}"
            );
        }
    }

    #[test]
    fn inserted_segment_space_is_counted_before_transcript_mutation() {
        let limits = RealtimeLimits {
            max_transcript_bytes: 3,
            ..RealtimeLimits::default()
        };
        let mut turns = PublicTurns::new(AudioFormat::default(), &limits).unwrap();
        turns.start(0, 0, false).unwrap();
        turns.audio(0, 2).unwrap();
        turns.segment_delta(0, "ab".into()).unwrap();
        assert!(turns.segment_delta(0, "c".into()).is_err());
        assert_eq!(turns.pending[&0].transcript, "ab");
        turns.delta(0, "c".into()).unwrap();
        assert_eq!(turns.pending[&0].transcript, "abc");
    }

    #[test]
    fn native_segments_keep_one_public_item_and_exact_repeated_text() {
        let mut turns = turns();
        turns.start(0, 24_000, true).unwrap();
        let id = turns.item_id(0).unwrap().to_owned();
        turns.audio(0, 48_000).unwrap();
        turns.delta(0, "go ".into()).unwrap();
        turns.recognized(0, 48_000).unwrap();
        turns.audio(0, 48_000).unwrap();
        turns.delta(0, "go".into()).unwrap();
        turns.finish(0, 72_000, Boundary::Silence, true).unwrap();
        assert!(turns.is_committed(0));
        assert!(!turns.can_reconfigure());
        turns.recognized(0, 48_000).unwrap();
        let events = drain(&mut turns);
        assert_eq!(events.len(), 5);
        assert_eq!(events[0]["audio_start_ms"], 1000);
        assert_eq!(events[1]["audio_end_ms"], 3000);
        assert_eq!(events[3]["delta"], "go go");
        assert_eq!(events[4]["transcript"], "go go");
        assert_eq!(events[4]["usage"]["seconds"], 2.0);
        assert!(events.iter().all(|event| event["item_id"] == id));
        assert!(!turns.pending.contains_key(&0));
        assert!(turns.can_reconfigure());
    }

    #[test]
    fn settled_deltas_on_both_sides_of_commit_form_one_complete_transcript() {
        let mut turns = turns();
        turns.start(0, 0, true).unwrap();
        turns.audio(0, 96_000).unwrap();
        turns.delta(0, "before ".into()).unwrap();
        turns.recognized(0, 48_000).unwrap();
        turns.finish(0, 48_000, Boundary::Manual, true).unwrap();
        turns.delta(0, "after".into()).unwrap();
        turns.recognized(0, 48_000).unwrap();
        let events = drain(&mut turns);
        assert_eq!(
            events
                .iter()
                .filter(|event| event["type"] == "input_audio_buffer.speech_stopped")
                .count(),
            0
        );
        let deltas: String = events
            .iter()
            .filter_map(|event| event["delta"].as_str())
            .collect();
        assert_eq!(deltas, "before after");
        assert_eq!(events.last().unwrap()["transcript"], deltas);
    }

    #[test]
    fn recognized_before_public_finish_completes_after_commit_and_retains_stop_identity() {
        let mut turns = turns();
        turns.start(0, 0, true).unwrap();
        turns.audio(0, 48_000).unwrap();
        turns.delta(0, "done".into()).unwrap();
        turns.recognized(0, 48_000).unwrap();
        assert_eq!(drain(&mut turns).len(), 1);
        turns.finish(0, 24_000, Boundary::Manual, true).unwrap();
        let events = drain(&mut turns);
        assert_eq!(events.len(), 3);
        let id = events[2]["item_id"].as_str().unwrap().to_owned();
        assert_eq!(events[2]["transcript"], "done");
        assert!(!turns.pending.contains_key(&0));
        turns.finish(0, 36_000, Boundary::Silence, false).unwrap();
        let stop = drain(&mut turns);
        assert_eq!(stop.len(), 1);
        assert_eq!(stop[0]["type"], "input_audio_buffer.speech_stopped");
        assert_eq!(stop[0]["item_id"], id);
        assert_eq!(stop[0]["audio_end_ms"], 1500);
        assert!(turns.finish(0, 36_000, Boundary::Silence, false).is_err());
    }

    #[test]
    fn commits_chain_in_public_order_while_clear_keeps_pending_committed_work() {
        let mut turns = turns();
        turns.start(0, 0, true).unwrap();
        let first_id = turns.item_id(0).unwrap().to_owned();
        turns.audio(0, 48_000).unwrap();
        turns.finish(0, 24_000, Boundary::Manual, true).unwrap();
        turns.start(1, 24_000, false).unwrap();
        turns.audio(1, 48_000).unwrap();
        turns.delta(1, "discard".into()).unwrap();
        assert_eq!(turns.clear_uncommitted(), vec![1]);
        assert!(turns.pending.contains_key(&0));
        assert!(!turns.pending.contains_key(&1));
        assert!(turns.item_id(1).is_none());
        assert_eq!(turns.next_turn(), 2);
        assert!(turns.start(1, 48_000, true).is_err());
        turns.start(2, 48_000, true).unwrap();
        turns.audio(2, 48_000).unwrap();
        turns.finish(2, 72_000, Boundary::Silence, true).unwrap();
        turns.delta(0, "first".into()).unwrap();
        turns.recognized(0, 48_000).unwrap();
        turns.delta(2, "second".into()).unwrap();
        turns.recognized(2, 48_000).unwrap();
        let events = drain(&mut turns);
        let committed: Vec<_> = events
            .iter()
            .filter(|event| event["type"] == "input_audio_buffer.committed")
            .collect();
        assert_eq!(committed.len(), 2);
        assert!(committed[0]["previous_item_id"].is_null());
        assert_eq!(committed[1]["previous_item_id"], first_id);
        assert!(events.iter().all(|event| event["delta"] != "discard"));
        assert!(turns.can_reconfigure());
    }

    #[test]
    fn malformed_bytes_and_unrecognized_audio_never_complete() {
        let mut turns = turns();
        turns.start(0, 0, true).unwrap();
        assert!(turns.start(1, 0, true).is_err());
        assert!(turns.audio(0, 1).is_err());
        assert!(turns.audio(0, 0).is_err());
        turns.audio(0, 48_000).unwrap();
        assert!(turns.recognized(0, 48_002).is_err());
        assert!(turns.recognized(0, 1).is_err());
        turns.recognized(0, 24_000).unwrap();
        turns.finish(0, 24_000, Boundary::Manual, true).unwrap();
        assert!(turns.audio(0, 2).is_err());
        assert!(
            drain(&mut turns)
                .iter()
                .all(|event| event["type"]
                    != "conversation.item.input_audio_transcription.completed")
        );
        turns.recognized(0, 24_000).unwrap();
        assert_eq!(drain(&mut turns).len(), 1);
        assert!(turns.recognized(0, 24_000).is_err());
    }

    #[test]
    fn transcript_and_event_budgets_reject_before_state_changes() {
        let limits = RealtimeLimits {
            max_pending_items: 1,
            max_transcript_bytes: 5,
            ..RealtimeLimits::default()
        };
        let mut turns = PublicTurns::new(AudioFormat::default(), &limits).unwrap();
        turns.start(0, 0, false).unwrap();
        turns.audio(0, 48_000).unwrap();
        turns.delta(0, "hello".into()).unwrap();
        assert!(turns.delta(0, "!".into()).is_err());
        turns.finish(0, 24_000, Boundary::Manual, true).unwrap();
        assert!(turns.start(1, 24_000, true).is_err());
        turns.recognized(0, 48_000).unwrap();
        assert_eq!(drain(&mut turns).last().unwrap()["transcript"], "hello");

        let limits = RealtimeLimits {
            max_pending_items: 1,
            ..RealtimeLimits::default()
        };
        let mut turns = PublicTurns::new(AudioFormat::default(), &limits).unwrap();
        turns.start(0, 0, true).unwrap();
        turns.audio(0, 48_000).unwrap();
        turns.finish(0, 24_000, Boundary::Manual, true).unwrap();
        for text in ["a", "b", "c"] {
            turns.delta(0, text.into()).unwrap();
        }
        assert!(turns.delta(0, "discard".into()).is_err());
        assert!(turns.recognized(0, 48_000).is_err());
        assert!(turns.pending.contains_key(&0));
        turns.pop_event().unwrap();
        turns.recognized(0, 48_000).unwrap();
        assert_eq!(drain(&mut turns).last().unwrap()["transcript"], "abc");
    }

    #[test]
    fn rejected_finish_leaves_commit_and_stop_state_unchanged() {
        let limits = RealtimeLimits {
            max_pending_items: 1,
            ..RealtimeLimits::default()
        };
        let mut turns = PublicTurns::new(AudioFormat::default(), &limits).unwrap();
        turns.start(0, 0, false).unwrap();
        turns.audio(0, 2).unwrap();
        turns.recognized(0, 2).unwrap();
        turns.finish(0, 1, Boundary::Manual, true).unwrap();
        let first_id = turns.item_id(0).unwrap().to_owned();
        turns.start(1, 1, true).unwrap();
        turns.audio(1, 2).unwrap();
        turns.delta(1, "final".into()).unwrap();
        turns.recognized(1, 2).unwrap();
        assert!(turns.finish(1, 2, Boundary::Silence, true).is_err());
        assert!(!turns.is_committed(1));
        assert!(!turns.identities[&1].stopped);
        assert_eq!(drain(&mut turns).len(), 3);
        turns.finish(1, 2, Boundary::Silence, true).unwrap();
        let events = drain(&mut turns);
        assert_eq!(events.len(), FINISH_EVENT_RESERVE);
        assert_eq!(events[1]["previous_item_id"], first_id);
        assert_eq!(events[3]["transcript"], "final");
    }

    #[test]
    fn cleared_identities_and_completed_identities_share_session_item_budget() {
        let limits = RealtimeLimits {
            max_pending_items: 1,
            max_session_items: 2,
            ..RealtimeLimits::default()
        };
        let mut turns = PublicTurns::new(AudioFormat::default(), &limits).unwrap();
        turns.start(0, 0, true).unwrap();
        assert_eq!(turns.clear_uncommitted(), vec![0]);
        assert!(drain(&mut turns).is_empty());
        assert!(turns.finish(0, 0, Boundary::Silence, false).is_err());
        turns.start(1, 0, false).unwrap();
        turns.audio(1, 2).unwrap();
        turns.recognized(1, 2).unwrap();
        turns.finish(1, 1, Boundary::Manual, true).unwrap();
        drain(&mut turns);
        assert!(turns.start(2, 1, false).is_err());
        assert_eq!(turns.next_turn(), 2);
    }

    #[test]
    fn source_sample_clock_uses_selected_audio_encoding() {
        let format = AudioFormat {
            encoding: AudioEncoding::Pcmu,
            rate: None,
            extensions: Default::default(),
        };
        let mut turns = PublicTurns::new(format, &RealtimeLimits::default()).unwrap();
        turns.start(0, 8_000, true).unwrap();
        turns.audio(0, 8_000).unwrap();
        turns.recognized(0, 8_000).unwrap();
        turns.finish(0, 16_000, Boundary::Silence, true).unwrap();
        let events = drain(&mut turns);
        assert_eq!(events[0]["audio_start_ms"], 1000);
        assert_eq!(events[1]["audio_end_ms"], 2000);
        assert_eq!(events.last().unwrap()["usage"]["seconds"], 1.0);
    }
}
