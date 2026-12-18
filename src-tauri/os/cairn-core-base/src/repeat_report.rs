use std::collections::HashMap;
use std::hash::Hash;
use std::time::{Duration, Instant};

#[derive(Debug)]
pub struct RepeatReporter {
    interval: Duration,
    last_signature: Option<String>,
    last_reported_at: Option<Instant>,
    last_seen_at: Option<Instant>,
    suppressed: u64,
}

impl RepeatReporter {
    pub fn new(interval: Duration) -> Self {
        Self {
            interval,
            last_signature: None,
            last_reported_at: None,
            last_seen_at: None,
            suppressed: 0,
        }
    }

    pub fn record(&mut self, now: Instant, signature: &str, message: &str) -> Option<String> {
        self.record_with(now, signature, || message.to_owned())
    }

    pub fn record_with(
        &mut self,
        now: Instant,
        signature: &str,
        message: impl FnOnce() -> String,
    ) -> Option<String> {
        self.note(now, signature).map(|due| due.line(&message()))
    }

    pub fn note(&mut self, now: Instant, signature: &str) -> Option<DueReport> {
        self.last_seen_at = Some(now);
        let changed = self.last_signature.as_deref() != Some(signature);
        let report_due = self
            .last_reported_at
            .is_none_or(|last| now.duration_since(last) >= self.interval);
        if !(changed || report_due) {
            self.suppressed = self.suppressed.saturating_add(1);
            return None;
        }
        let suppressed = if changed { 0 } else { self.suppressed };
        self.last_signature = Some(signature.to_string());
        self.last_reported_at = Some(now);
        self.suppressed = 0;
        Some(DueReport { suppressed })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DueReport {
    suppressed: u64,
}

impl DueReport {
    pub fn line(self, message: &str) -> String {
        if self.suppressed == 0 {
            message.to_owned()
        } else {
            format!(
                "{message} ({} identical attempts suppressed)",
                self.suppressed
            )
        }
    }
}

#[derive(Debug)]
pub struct KeyedRepeatReporter<K> {
    interval: Duration,
    reporters: HashMap<K, RepeatReporter>,
    last_pruned_at: Option<Instant>,
}

impl<K: Eq + Hash> KeyedRepeatReporter<K> {
    pub fn new(interval: Duration) -> Self {
        Self {
            interval,
            reporters: HashMap::new(),
            last_pruned_at: None,
        }
    }

    pub fn record(
        &mut self,
        now: Instant,
        key: K,
        signature: &str,
        message: &str,
    ) -> Option<String> {
        self.record_with(now, key, signature, || message.to_owned())
    }

    pub fn record_with(
        &mut self,
        now: Instant,
        key: K,
        signature: &str,
        message: impl FnOnce() -> String,
    ) -> Option<String> {
        self.note(now, key, signature)
            .map(|due| due.line(&message()))
    }

    pub fn note(&mut self, now: Instant, key: K, signature: &str) -> Option<DueReport> {
        self.prune(now);
        let interval = self.interval;
        self.reporters
            .entry(key)
            .or_insert_with(|| RepeatReporter::new(interval))
            .note(now, signature)
    }

    pub fn forget(&mut self, matches: impl Fn(&K) -> bool) {
        self.reporters.retain(|key, _| !matches(key));
    }

    fn prune(&mut self, now: Instant) {
        let horizon = self.interval.saturating_mul(3);
        if self
            .last_pruned_at
            .is_some_and(|last| now.duration_since(last) < self.interval)
        {
            return;
        }
        self.last_pruned_at = Some(now);
        self.reporters.retain(|_, reporter| {
            reporter
                .last_seen_at
                .is_some_and(|seen| now.duration_since(seen) < horizon)
        });
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.reporters.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INTERVAL: Duration = Duration::from_secs(60);

    #[test]
    fn a_repeat_is_suppressed_and_summarized_by_the_next_periodic_report() {
        let start = Instant::now();
        let mut reporter = RepeatReporter::new(INTERVAL);
        let record = |reporter: &mut RepeatReporter, at| {
            reporter.record(at, "executor disconnected", "executor disconnected")
        };
        assert_eq!(
            record(&mut reporter, start).as_deref(),
            Some("executor disconnected")
        );
        assert_eq!(record(&mut reporter, start + Duration::from_secs(2)), None);
        assert_eq!(record(&mut reporter, start + Duration::from_secs(4)), None);
        assert_eq!(
            record(&mut reporter, start + INTERVAL).as_deref(),
            Some("executor disconnected (2 identical attempts suppressed)")
        );
    }

    #[test]
    fn a_changed_signature_reports_at_once_and_a_changed_message_does_not() {
        let start = Instant::now();
        let mut reporter = RepeatReporter::new(INTERVAL);
        assert!(reporter.record(start, "stale", "silence 80s").is_some());
        assert_eq!(
            reporter.record(start + Duration::from_secs(1), "stale", "silence 81s"),
            None
        );
        assert_eq!(
            reporter
                .record(start + Duration::from_secs(2), "declined", "declined: cpu")
                .as_deref(),
            Some("declined: cpu")
        );
    }

    #[test]
    fn the_message_is_built_only_when_a_report_is_due() {
        let start = Instant::now();
        let mut reporters = KeyedRepeatReporter::new(INTERVAL);
        let mut built = 0;
        let mut record = |at, signature: &str| {
            reporters.record_with(at, "request", signature, || {
                built += 1;
                format!("rejected: {signature}")
            })
        };
        assert_eq!(record(start, "stale").as_deref(), Some("rejected: stale"));
        assert_eq!(record(start + Duration::from_secs(1), "stale"), None);
        assert_eq!(record(start + Duration::from_secs(2), "stale"), None);
        assert_eq!(
            record(start + INTERVAL, "stale").as_deref(),
            Some("rejected: stale (2 identical attempts suppressed)")
        );
        assert_eq!(
            record(start + INTERVAL + Duration::from_secs(1), "stale"),
            None
        );
        assert_eq!(
            record(start + INTERVAL + Duration::from_secs(2), "drained").as_deref(),
            Some("rejected: drained"),
            "a changed signature reports at once, without the summary"
        );
        drop(record);
        assert_eq!(built, 3, "only the three due reports built a message");
    }

    #[test]
    fn keys_report_independently_and_idle_keys_are_dropped() {
        let start = Instant::now();
        let mut reporters = KeyedRepeatReporter::new(INTERVAL);
        assert!(reporters.record(start, "a", "stale", "a stale").is_some());
        assert!(reporters.record(start, "b", "stale", "b stale").is_some());
        assert!(reporters.record(start, "a", "stale", "a stale").is_none());
        assert_eq!(reporters.len(), 2);
        reporters.forget(|key| *key == "a");
        assert_eq!(reporters.len(), 1);
        let later = start + INTERVAL * 4;
        assert!(reporters.record(later, "c", "stale", "c stale").is_some());
        assert_eq!(reporters.len(), 1, "b went idle and was dropped");
    }
}
