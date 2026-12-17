//! The merge queue's declarations in `.cairn/config.yaml` and its batch-size
//! policy (docs/checks.md, "Merge queue").
//!
//! A check opts into the queue with a `mergeQueue:` block naming the role its
//! lane plays when the queue tests a candidate ([`MergeQueueLaneDecl`]); the
//! project's top-level `mergeQueue:` block ([`MergeQueueSettings`]) carries
//! the opt-in, the paths every lane reads, and the queue's runtime policy.
//! Every number here is runtime config, validated when the file is loaded.

use serde::{Deserialize, Serialize};

/// A check's `mergeQueue:` declaration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MergeQueueLaneDecl {
    /// Which pool's candidates the lane judges: `fast` lanes alone may admit
    /// a candidate to Pool M; any `heavy` lane puts it in Pool H.
    pub lane: MergeQueueLaneRole,
    /// `full` runs the check's whole-tree form for every candidate, and its
    /// verdict is recorded as a full selection. Absent, the lane runs the
    /// selection its ordinary plan makes for the candidate's diff.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<MergeQueueSelection>,
    /// Makes the lane a platform lane: it runs only for candidates that
    /// trigger it, and only on `os`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform: Option<MergeQueuePlatformTrigger>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "camelCase")]
pub enum MergeQueueLaneRole {
    Fast,
    Heavy,
}

impl MergeQueueLaneRole {
    pub fn as_str(self) -> &'static str {
        match self {
            MergeQueueLaneRole::Fast => "fast",
            MergeQueueLaneRole::Heavy => "heavy",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[serde(rename_all = "camelCase")]
pub enum MergeQueueSelection {
    Full,
}

/// When a platform lane runs: a changed path matches `paths`, or, with
/// `cfg`, a Rust change inside the check's inputs touches code gated to `os`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MergeQueuePlatformTrigger {
    /// Lowercase OS name; equal to the check's `executor.os` and one of its
    /// `verdictPlatforms`.
    pub os: String,
    /// Repo-relative globs whose change always triggers the lane.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<String>,
    /// Trigger on platform `cfg` edits found in the change itself.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cfg: bool,
}

/// The project's `mergeQueue:` block. Absent, the queue is unavailable.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MergeQueueSettings {
    /// The project's opt-in. The queue also refuses to run until every port
    /// it drives is installed.
    #[serde(default)]
    pub enabled: bool,
    /// Repo-relative globs of inputs every lane reads (workspace manifests,
    /// lockfiles, toolchain pins, the project config). A head changing one
    /// runs alone.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub barriers: Vec<String>,
    #[serde(default)]
    pub sizing: BatchSizing,
    #[serde(default)]
    pub breaker: BreakerPolicy,
    #[serde(default)]
    pub platform_wait: PlatformWaitPolicy,
    /// How long an ordinary batch below its cap waits, from its oldest
    /// member's check-in, for more heads before it dispatches. Absent, a batch
    /// dispatches at once.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coalesce_window: Option<ConfigDuration>,
    /// How often the driver re-reads config and policy when nothing else
    /// wakes it.
    #[serde(default = "default_heartbeat")]
    pub heartbeat: ConfigDuration,
    /// The thread the queue's operational notices (platform waits,
    /// escalations) are sent to. Enabling the queue requires one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice_thread: Option<String>,
    /// After this many requeues of one head by stale batches, its owner is
    /// told the base keeps moving under it.
    #[serde(default = "default_stale_notify")]
    pub stale_notify: u32,
}

fn default_heartbeat() -> ConfigDuration {
    ConfigDuration("1m".into())
}

fn default_stale_notify() -> u32 {
    3
}

impl Default for MergeQueueSettings {
    fn default() -> Self {
        Self {
            enabled: false,
            barriers: Vec::new(),
            sizing: BatchSizing::default(),
            breaker: BreakerPolicy::default(),
            platform_wait: PlatformWaitPolicy::default(),
            coalesce_window: None,
            heartbeat: default_heartbeat(),
            notice_thread: None,
            stale_notify: default_stale_notify(),
        }
    }
}

/// The incident-wide circuit breaker: after `rounds` fix rounds within
/// `window`, the queue escalates instead of opening another.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct BreakerPolicy {
    pub rounds: u32,
    pub window: ConfigDuration,
}

impl Default for BreakerPolicy {
    fn default() -> Self {
        Self {
            rounds: 2,
            window: ConfigDuration("30m".into()),
        }
    }
}

/// How often a head waiting on a missing platform host is renotified.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct PlatformWaitPolicy {
    pub renotify: ConfigDuration,
}

impl Default for PlatformWaitPolicy {
    fn default() -> Self {
        Self {
            renotify: ConfigDuration("30m".into()),
        }
    }
}

/// A duration written `<n>s`, `<n>m` or `<n>h`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct ConfigDuration(pub String);

impl ConfigDuration {
    /// The duration in seconds; an error names the text it could not read.
    pub fn seconds(&self) -> Result<u64, String> {
        let text = self.0.trim();
        let unit = text.chars().last().unwrap_or(' ');
        let scale = match unit {
            's' => 1,
            'm' => 60,
            'h' => 3600,
            _ => {
                return Err(format!(
                    "`{text}` is not a duration; write a whole number with s, m or h"
                ))
            }
        };
        let count: u64 = text[..text.len() - 1].parse().map_err(|_| {
            format!("`{text}` is not a duration; write a whole number with s, m or h")
        })?;
        if count == 0 {
            return Err(format!("`{text}` is not a positive duration"));
        }
        count
            .checked_mul(scale)
            .ok_or_else(|| format!("`{text}` is too long"))
    }
}

/// Bounds on the ordinary Pool H batch-size cap. The persisted cap is
/// clamped into them on every use, so a tightened policy takes effect without
/// touching stored state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct BatchSizing {
    pub initial: u32,
    pub floor: u32,
    pub ceiling: u32,
}

impl Default for BatchSizing {
    fn default() -> Self {
        Self {
            initial: 4,
            floor: 1,
            ceiling: 6,
        }
    }
}

/// What a settled batch says about the batch size. Only an ordinary batch's
/// own outcome moves the cap: infrastructure loss, flake-only reds, recovery
/// probes, forced solo runs and stale or externally superseded batches are
/// [`SizingSignal::None`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SizingSignal {
    /// An original, deterministic red: halve, rounding down.
    DeterministicRed,
    /// A clean green: grow by one.
    CleanGreen,
    None,
}

impl BatchSizing {
    pub fn validate(&self) -> Result<(), String> {
        if self.floor == 0 {
            return Err("merge queue batch floor must be at least 1".into());
        }
        if !(self.floor <= self.initial && self.initial <= self.ceiling) {
            return Err(format!(
                "merge queue batch sizing needs floor <= initial <= ceiling, got {} <= {} <= {}",
                self.floor, self.initial, self.ceiling
            ));
        }
        Ok(())
    }

    /// The cap in force: the persisted one clamped into these bounds, or the
    /// initial cap when none was persisted.
    pub fn current(&self, persisted: Option<i64>) -> u32 {
        match persisted {
            Some(cap) => {
                let cap = u32::try_from(cap.max(0)).unwrap_or(u32::MAX);
                cap.clamp(self.floor, self.ceiling)
            }
            None => self.initial,
        }
    }

    /// The cap after one settled batch.
    pub fn next(&self, cap: u32, signal: SizingSignal) -> u32 {
        let cap = cap.clamp(self.floor, self.ceiling);
        match signal {
            SizingSignal::DeterministicRed => (cap / 2).max(self.floor),
            SizingSignal::CleanGreen => cap.saturating_add(1).min(self.ceiling),
            SizingSignal::None => cap,
        }
    }
}

impl MergeQueueSettings {
    /// What the deserializer cannot say: sizing bounds that order, a breaker
    /// that allows at least one round, and positive durations.
    pub fn validate_policy(&self) -> Result<(), String> {
        self.sizing
            .validate()
            .map_err(|error| format!("sizing: {error}"))?;
        if self.breaker.rounds == 0 {
            return Err("breaker.rounds must be at least 1".into());
        }
        if self.stale_notify == 0 {
            return Err("staleNotify must be at least 1".into());
        }
        self.breaker
            .window
            .seconds()
            .map_err(|error| format!("breaker.window: {error}"))?;
        self.platform_wait
            .renotify
            .seconds()
            .map_err(|error| format!("platformWait.renotify: {error}"))?;
        if let Some(window) = &self.coalesce_window {
            window
                .seconds()
                .map_err(|error| format!("coalesceWindow: {error}"))?;
        }
        self.heartbeat
            .seconds()
            .map_err(|error| format!("heartbeat: {error}"))?;
        if self
            .notice_thread
            .as_deref()
            .is_some_and(|thread| thread.trim().is_empty())
        {
            return Err("noticeThread must name a thread".into());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sizing_halves_on_red_grows_on_green_and_stays_in_bounds() {
        let sizing = BatchSizing::default();
        sizing.validate().unwrap();
        assert_eq!(sizing.current(None), 4);
        assert_eq!(sizing.current(Some(40)), 6);
        assert_eq!(sizing.current(Some(-3)), 1);
        assert_eq!(sizing.next(4, SizingSignal::DeterministicRed), 2);
        assert_eq!(sizing.next(5, SizingSignal::DeterministicRed), 2);
        assert_eq!(sizing.next(1, SizingSignal::DeterministicRed), 1);
        assert_eq!(sizing.next(4, SizingSignal::CleanGreen), 5);
        assert_eq!(sizing.next(6, SizingSignal::CleanGreen), 6);
        assert_eq!(sizing.next(3, SizingSignal::None), 3);
        assert!(BatchSizing {
            initial: 7,
            floor: 1,
            ceiling: 6
        }
        .validate()
        .is_err());
    }

    #[test]
    fn durations_read_seconds_minutes_and_hours_and_refuse_the_rest() {
        let seconds = |text: &str| ConfigDuration(text.into()).seconds();
        assert_eq!(seconds("45s"), Ok(45));
        assert_eq!(seconds("30m"), Ok(1800));
        assert_eq!(seconds("2h"), Ok(7200));
        for bad in ["0m", "30", "m", "1.5h", "-3m", ""] {
            assert!(seconds(bad).is_err(), "{bad:?}");
        }
    }

    /// A misspelt key would otherwise read as its default and silently
    /// change what the queue does.
    #[test]
    fn every_settings_block_refuses_a_key_it_does_not_know() {
        fn refuses<T: serde::de::DeserializeOwned + std::fmt::Debug>(known: &str, typo: &str) {
            serde_yaml::from_str::<T>(known).unwrap_or_else(|error| panic!("{known}: {error}"));
            let error = serde_yaml::from_str::<T>(typo).unwrap_err().to_string();
            let key = typo.split(':').next().unwrap().trim_start_matches("{ ");
            assert!(error.contains(key), "{typo}: {error}");
        }
        refuses::<MergeQueueSettings>("coalesceWindow: 2m", "coalesceWindw: 2m");
        refuses::<MergeQueueSettings>("staleNotify: 3", "staleNotfy: 3");
        refuses::<BatchSizing>("ceiling: 6", "cieling: 6");
        refuses::<BreakerPolicy>("window: 30m", "windw: 30m");
        refuses::<PlatformWaitPolicy>("renotify: 30m", "renotfy: 30m");
    }
}
