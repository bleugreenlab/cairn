use serde::de::{Deserializer, Error, Unexpected, Visitor};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fmt;
use std::time::Duration;

pub const MAX_BATCH_PRS: u32 = 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct BatchedMergeSettings {
    #[serde(deserialize_with = "enabled")]
    pub enabled: bool,
    #[serde(deserialize_with = "min")]
    pub min: u32,
    #[serde(deserialize_with = "max_lines")]
    pub max_lines: u32,
    #[serde(deserialize_with = "every_minutes")]
    pub every_minutes: u32,
}

impl Default for BatchedMergeSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            min: 2,
            max_lines: 1000,
            every_minutes: 15,
        }
    }
}

impl BatchedMergeSettings {
    pub fn every(&self) -> Duration {
        Duration::from_secs(u64::from(self.every_minutes) * 60)
    }

    pub fn lone_pr_flush_after(&self) -> Duration {
        self.every() * 2
    }

    pub fn due(&self, waiting: &[WaitingPull], now: i64) -> bool {
        self.full(waiting) || self.due_at(waiting).is_some_and(|at| now >= at)
    }

    fn full(&self, waiting: &[WaitingPull]) -> bool {
        let lines: u64 = waiting.iter().map(|pull| pull.lines).sum();
        lines >= u64::from(self.max_lines) || waiting.len() >= MAX_BATCH_PRS as usize
    }

    pub fn quorum(&self) -> u32 {
        self.min.min(MAX_BATCH_PRS)
    }

    pub fn due_at(&self, waiting: &[WaitingPull]) -> Option<i64> {
        let oldest = waiting.iter().map(|pull| pull.enrolled_at).min()?;
        let wait = if self.full(waiting) {
            Duration::ZERO
        } else if waiting.len() >= self.quorum() as usize {
            self.every()
        } else {
            self.lone_pr_flush_after()
        };
        Some(oldest.saturating_add(i64::try_from(wait.as_secs()).unwrap_or(i64::MAX)))
    }

    pub fn pack(&self, waiting: &[WaitingPull]) -> Vec<String> {
        let mut line: Vec<&WaitingPull> = waiting.iter().collect();
        line.sort_by(|a, b| (a.enrolled_at, &a.id).cmp(&(b.enrolled_at, &b.id)));
        let Some((seed, rest)) = line.split_first() else {
            return Vec::new();
        };
        let budget = u64::from(self.max_lines);
        let mut packed = vec![seed.id.clone()];
        let mut lines = seed.lines;
        let mut areas = seed.areas.clone();
        for pull in rest {
            if packed.len() >= MAX_BATCH_PRS as usize || lines >= budget {
                break;
            }
            if pull.suites == seed.suites
                && !pull.areas.is_disjoint(&areas)
                && lines + pull.lines <= budget
            {
                packed.push(pull.id.clone());
                lines += pull.lines;
                areas.extend(pull.areas.iter().cloned());
            }
        }
        packed
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitingPull {
    pub id: String,
    pub enrolled_at: i64,
    pub lines: u64,
    pub suites: BTreeSet<String>,
    pub areas: BTreeSet<String>,
}

fn enabled<'de, D: Deserializer<'de>>(deserializer: D) -> Result<bool, D::Error> {
    struct Switch;

    impl Visitor<'_> for Switch {
        type Value = bool;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("batchedMerge.enabled to be true or false")
        }

        fn visit_bool<E: Error>(self, value: bool) -> Result<bool, E> {
            Ok(value)
        }
    }

    deserializer.deserialize_bool(Switch)
}

fn min<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    deserializer.deserialize_u32(AtLeastOne("min"))
}

fn max_lines<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    deserializer.deserialize_u32(AtLeastOne("maxLines"))
}

fn every_minutes<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
    deserializer.deserialize_u32(AtLeastOne("everyMinutes"))
}

// WHY: serde_json reports a bad value without its path, so the settings
// transport names the field only if the expectation does.
struct AtLeastOne(&'static str);

impl Visitor<'_> for AtLeastOne {
    type Value = u32;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "batchedMerge.{} to be a whole number from 1 to {}",
            self.0,
            u32::MAX
        )
    }

    fn visit_u64<E: Error>(self, value: u64) -> Result<u32, E> {
        u32::try_from(value)
            .ok()
            .filter(|value| *value >= 1)
            .ok_or_else(|| E::invalid_value(Unexpected::Unsigned(value), &self))
    }

    fn visit_i64<E: Error>(self, value: i64) -> Result<u32, E> {
        match u64::try_from(value) {
            Ok(value) => self.visit_u64(value),
            Err(_) => Err(E::invalid_value(Unexpected::Signed(value), &self)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EVERY: i64 = 15 * 60;

    fn pull(
        id: &str,
        enrolled_at: i64,
        lines: u64,
        suites: &[&str],
        areas: &[&str],
    ) -> WaitingPull {
        let set = |names: &[&str]| names.iter().map(ToString::to_string).collect();
        WaitingPull {
            id: id.into(),
            enrolled_at,
            lines,
            suites: set(suites),
            areas: set(areas),
        }
    }

    fn small(count: usize) -> Vec<WaitingPull> {
        (0..count)
            .map(|n| pull(&format!("p{n:02}"), n as i64, 1, &["rust"], &["core"]))
            .collect()
    }

    #[test]
    fn a_batch_is_due_on_size_count_or_the_oldest_wait() {
        let settings = BatchedMergeSettings::default();
        let one = |lines| [pull("a", 0, lines, &[], &[])];
        assert!(!settings.due(&[], 1_000_000));
        assert!(!settings.due(&one(999), 0));
        assert!(settings.due(&one(1000), 0));
        assert!(!settings.due(&one(1), 2 * EVERY - 1));
        assert!(settings.due(&one(1), 2 * EVERY));

        let half = [pull("a", 0, 500, &[], &[]), pull("b", 0, 500, &[], &[])];
        assert!(settings.due(&half, 0));
        assert!(!settings.due(&small(2), EVERY - 1));
        assert!(settings.due(&small(2), EVERY));

        let wide = BatchedMergeSettings {
            min: 12,
            ..settings
        };
        assert!(!wide.due(&small(9), EVERY));
        assert!(wide.due(&small(10), 9));
    }

    #[test]
    fn the_due_time_is_the_oldest_wait_until_a_cap_makes_it_now() {
        let settings = BatchedMergeSettings::default();
        let at = |lines: &[u64]| {
            let pulls: Vec<_> = lines
                .iter()
                .enumerate()
                .map(|(n, lines)| pull(&format!("p{n}"), 100 + n as i64, *lines, &[], &[]))
                .collect();
            settings.due_at(&pulls)
        };
        assert_eq!(at(&[]), None);
        assert_eq!(at(&[1]), Some(100 + 2 * EVERY));
        assert_eq!(at(&[1, 1]), Some(100 + EVERY));
        assert_eq!(at(&[999]), Some(100 + 2 * EVERY));
        assert_eq!(at(&[600, 400]), Some(100), "the line cap");
        assert_eq!(at(&[1; 9]), Some(100 + EVERY));
        assert_eq!(at(&[1; 10]), Some(100), "the count cap");
        assert!(
            settings.due(&[pull("a", 100, 1000, &[], &[])], 0),
            "a full pool seals even when the clock is behind"
        );
    }

    #[test]
    fn a_batch_starts_with_the_oldest_and_takes_related_pulls_in_line() {
        let settings = BatchedMergeSettings::default();
        let waiting = [
            pull("huge", 5, 4000, &["rust"], &["core"]),
            pull("late", 9, 100, &["rust"], &["ui"]),
            pull("bridge", 4, 300, &["rust"], &["core", "ui"]),
            pull("seed", 1, 500, &["rust"], &["core"]),
            pull("other-suites", 2, 1, &["web"], &["core"]),
            pull("elsewhere", 3, 1, &["rust"], &["ios"]),
            pull("too-big", 6, 201, &["rust"], &["core"]),
        ];
        assert_eq!(settings.pack(&waiting), ["seed", "bridge", "late"]);

        let large_first = [
            pull("huge", 1, 4000, &["rust"], &["core"]),
            pull("small", 2, 0, &["rust"], &["core"]),
        ];
        assert_eq!(settings.pack(&large_first), ["huge"]);

        let tied = [pull("b", 1, 1, &[], &["x"]), pull("a", 1, 1, &[], &["x"])];
        assert_eq!(settings.pack(&tied), ["a", "b"]);
        assert_eq!(settings.pack(&small(12)).len(), 10);
    }
}
