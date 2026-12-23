use muxwing_core::providers::{AdapterError, TokenUsage, realtime::RealtimeLimits};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Clone, Copy, PartialEq)]
enum ItemState {
    Pending,
    Completed,
    Failed,
}

/// Retains every committed item until the bounded session ends. Terminal items
/// consume the same budget as pending ones, and duplicate events cannot reopen them.
pub(super) struct SessionUsage {
    items: BTreeMap<String, ItemState>,
    limit: usize,
    pending_limit: usize,
    pending: usize,
    completed: usize,
    tokens: TokenUsage,
    duration: Option<f64>,
}

impl SessionUsage {
    pub fn new(limits: &RealtimeLimits) -> Self {
        Self {
            items: BTreeMap::new(),
            limit: limits.max_session_items,
            pending_limit: limits.max_pending_items,
            pending: 0,
            completed: 0,
            tokens: TokenUsage::default(),
            duration: None,
        }
    }

    pub fn check_audio_capacity(&self, unacknowledged: usize) -> Result<(), AdapterError> {
        if self.items.len() + unacknowledged >= self.limit {
            return Err(AdapterError::UnsupportedParameter(
                "realtime session transcription limit reached",
            ));
        }
        Ok(())
    }

    pub fn check_commit_capacity(&self, unacknowledged: usize) -> Result<(), AdapterError> {
        self.check_audio_capacity(unacknowledged)?;
        if self.pending + unacknowledged >= self.pending_limit {
            return Err(AdapterError::UnsupportedParameter(
                "realtime pending transcription limit reached",
            ));
        }
        Ok(())
    }

    /// Returns true only for the first acknowledgement of this item.
    pub fn committed(&mut self, item: &str) -> Result<bool, AdapterError> {
        if self.items.contains_key(item) {
            return Ok(false);
        }
        if self.items.len() >= self.limit || self.pending >= self.pending_limit {
            return Err(AdapterError::InvalidResponse);
        }
        self.items.insert(item.into(), ItemState::Pending);
        self.pending += 1;
        Ok(true)
    }

    pub fn failed(&mut self, item: &str) -> Result<(), AdapterError> {
        let state = self
            .items
            .get_mut(item)
            .ok_or(AdapterError::InvalidResponse)?;
        match state {
            ItemState::Failed => return Ok(()),
            ItemState::Completed => return Err(AdapterError::InvalidResponse),
            ItemState::Pending => (),
        }
        *state = ItemState::Failed;
        self.pending -= 1;
        Ok(())
    }

    pub fn observe(&mut self, item: &str, usage: &Value) -> Result<(), AdapterError> {
        let state = self
            .items
            .get_mut(item)
            .ok_or(AdapterError::InvalidResponse)?;
        match state {
            ItemState::Completed => return Ok(()),
            ItemState::Failed => return Err(AdapterError::InvalidResponse),
            ItemState::Pending => (),
        }
        let first = self.completed == 0;
        let mut next = TokenUsage::default();
        match usage["type"].as_str() {
            Some("tokens") => {
                next.observe_usage(usage);
                if next.input.is_none() || next.output.is_none() || next.total.is_none() {
                    return Err(AdapterError::InvalidResponse);
                }
                self.duration = None;
            }
            Some("duration") => {
                let seconds = usage["seconds"]
                    .as_f64()
                    .filter(|value| value.is_finite() && *value >= 0.0)
                    .ok_or(AdapterError::InvalidResponse)?;
                self.duration = if first {
                    Some(seconds)
                } else {
                    self.duration
                        .map(|total| total + seconds)
                        .filter(|v| v.is_finite())
                };
            }
            _ => return Err(AdapterError::InvalidResponse),
        }
        for (total, current) in [
            (&mut self.tokens.input, next.input),
            (&mut self.tokens.output, next.output),
            (&mut self.tokens.total, next.total),
            (&mut self.tokens.cached, next.cached),
            (&mut self.tokens.reasoning, next.reasoning),
        ] {
            *total = if first {
                current
            } else {
                total.zip(current).and_then(|(a, b)| a.checked_add(b))
            };
        }
        *state = ItemState::Completed;
        self.pending -= 1;
        self.completed += 1;
        self.tokens.raw = Some(
            json!({"scope":"realtime_session","completed_items":self.completed,
            "input_tokens":self.tokens.input,"output_tokens":self.tokens.output,"total_tokens":self.tokens.total,
            "cached_tokens":self.tokens.cached,"reasoning_tokens":self.tokens.reasoning,
            "duration_seconds":self.duration,"last_item_usage":usage}),
        );
        Ok(())
    }

    pub fn tokens(&self) -> TokenUsage {
        self.tokens.clone()
    }
    pub fn duration(&self) -> Option<f64> {
        self.duration
    }
    pub fn completed(&self) -> usize {
        self.completed
    }
    pub fn pending(&self) -> usize {
        self.pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_usage_sums_turns_deduplicates_completion_and_preserves_unknowns() {
        let mut usage = SessionUsage::new(&RealtimeLimits {
            max_session_items: 2,
            max_pending_items: 2,
            ..Default::default()
        });
        usage.committed("first").unwrap();
        usage
            .observe(
                "first",
                &json!({"type":"tokens","input_tokens":2,"output_tokens":3,"total_tokens":5}),
            )
            .unwrap();
        usage
            .observe(
                "first",
                &json!({"type":"tokens","input_tokens":2,"output_tokens":3,"total_tokens":5}),
            )
            .unwrap();
        assert_eq!(usage.tokens().total, Some(5));
        assert_eq!(usage.completed(), 1);
        usage.committed("second").unwrap();
        usage
            .observe("second", &json!({"type":"duration","seconds":0.25}))
            .unwrap();
        assert!(usage.tokens().total.is_none());
        assert!(usage.duration().is_none());
        assert!(usage.committed("third").is_err());
        assert!(
            usage
                .observe("third", &json!({"type":"duration","seconds":1.0}))
                .is_err()
        );
        assert_eq!(usage.completed(), 2);
    }

    #[test]
    fn invalid_native_usage_is_not_marked_as_completed() {
        let mut usage = SessionUsage::new(&RealtimeLimits::default());
        usage.committed("item").unwrap();
        for invalid in [
            json!({"type":"duration","seconds":-1.0}),
            json!({"type":"tokens","total_tokens":10}),
            json!({}),
        ] {
            assert!(usage.observe("item", &invalid).is_err());
            assert_eq!(usage.completed(), 0);
            assert_eq!(usage.pending(), 1);
        }
        usage
            .observe("item", &json!({"type":"duration","seconds":0.25}))
            .unwrap();
        usage.committed("next").unwrap();
        usage
            .observe("next", &json!({"type":"duration","seconds":1.125}))
            .unwrap();
        assert_eq!(usage.duration(), Some(1.375));
        assert!(usage.tokens().total.is_none());
    }

    #[test]
    fn lifetime_and_pending_limits_include_unacknowledged_and_failed_items() {
        let mut usage = SessionUsage::new(&RealtimeLimits {
            max_session_items: 3,
            max_pending_items: 2,
            ..Default::default()
        });
        usage.check_commit_capacity(1).unwrap();
        assert!(usage.check_commit_capacity(2).is_err());
        usage.committed("failed").unwrap();
        assert!(usage.check_commit_capacity(1).is_err());
        usage.failed("failed").unwrap();
        usage.failed("failed").unwrap();
        assert!(!usage.committed("failed").unwrap());
        usage.check_commit_capacity(1).unwrap();
        assert!(usage.check_audio_capacity(2).is_err());
        usage.committed("second").unwrap();
        usage.committed("third").unwrap();
        assert!(usage.committed("fourth").is_err());
        usage.failed("second").unwrap();
        usage.failed("third").unwrap();
        assert_eq!(usage.pending(), 0);
        assert!(usage.check_audio_capacity(0).is_err());
        assert!(usage.committed("fourth").is_err());
    }

    #[test]
    fn unknown_or_conflicting_terminal_items_do_not_change_usage() {
        let mut usage = SessionUsage::new(&RealtimeLimits::default());
        let duration = json!({"type":"duration","seconds":0.25});
        assert!(usage.observe("unknown", &duration).is_err());
        assert!(usage.failed("unknown").is_err());
        usage.committed("failed").unwrap();
        usage.failed("failed").unwrap();
        assert!(usage.observe("failed", &duration).is_err());
        usage.committed("completed").unwrap();
        usage.observe("completed", &duration).unwrap();
        assert!(!usage.committed("completed").unwrap());
        usage.observe("completed", &duration).unwrap();
        assert!(usage.failed("completed").is_err());
        assert_eq!(usage.pending(), 0);
        assert_eq!(usage.completed(), 1);
        assert_eq!(usage.duration(), Some(0.25));
    }
}
