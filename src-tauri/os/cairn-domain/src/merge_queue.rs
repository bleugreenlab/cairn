use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MergeQueueLaneDecl {
    pub lane: MergeQueueLaneRole,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<MergeQueueSelection>,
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MergeQueuePlatformTrigger {
    pub os: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub paths: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cfg: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MergeQueueSettings {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub barriers: Vec<String>,
    #[serde(default)]
    pub sizing: BatchSizing,
    #[serde(default)]
    pub breaker: BreakerPolicy,
    #[serde(default)]
    pub platform_wait: PlatformWaitPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coalesce_window: Option<ConfigDuration>,
    #[serde(default = "default_heartbeat")]
    pub heartbeat: ConfigDuration,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice_thread: Option<String>,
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct PlatformWaitPolicy {
    pub notify_after: ConfigDuration,
    pub renotify: ConfigDuration,
}

impl Default for PlatformWaitPolicy {
    fn default() -> Self {
        Self {
            notify_after: ConfigDuration("5m".into()),
            renotify: ConfigDuration("30m".into()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(transparent)]
pub struct ConfigDuration(pub String);

impl ConfigDuration {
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SizingSignal {
    DeterministicRed,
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

    pub fn current(&self, persisted: Option<i64>) -> u32 {
        match persisted {
            Some(cap) => {
                let cap = u32::try_from(cap.max(0)).unwrap_or(u32::MAX);
                cap.clamp(self.floor, self.ceiling)
            }
            None => self.initial,
        }
    }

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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntryWait {
    PolicyBlocked,
    AwaitingPlatform,
    AwaitingPlacement,
    IdentifierRules,
    Coalescing,
    Infrastructure,
    BaseRed,
}

impl EntryWait {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PolicyBlocked => "policy_blocked",
            Self::AwaitingPlatform => "awaiting_platform",
            Self::AwaitingPlacement => "awaiting_placement",
            Self::IdentifierRules => "identifier_rules",
            Self::Coalescing => "coalescing",
            Self::Infrastructure => "infrastructure",
            Self::BaseRed => "base_red",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BatchPurpose {
    Ordinary,
    RecoveryProbe,
    Survivor,
    MainRedFix,
}

impl BatchPurpose {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ordinary => "ordinary",
            Self::RecoveryProbe => "recovery_probe",
            Self::Survivor => "survivor",
            Self::MainRedFix => "main_red_fix",
        }
    }
}

impl BatchPurpose {
    pub fn derives_from_parent(self) -> bool {
        matches!(self, Self::RecoveryProbe | Self::Survivor)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NonTrainingReason {
    MergeConflict,
    Infra,
    Unattributed,
    Flaky,
}

impl NonTrainingReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::MergeConflict => "merge_conflict",
            Self::Infra => "infra",
            Self::Unattributed => "unattributed",
            Self::Flaky => "flaky",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum EjectionKind {
    CodeFailure,
    MergeConflict,
    BaseMoved,
}

impl EjectionKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::CodeFailure => "code_failure",
            Self::MergeConflict => "merge_conflict",
            Self::BaseMoved => "base_moved",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FailureIdentity {
    pub suite: String,
    pub platform: String,
    pub kind: FailureKind,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum FailureKind {
    Test {
        id: String,
    },
    Compile {
        #[serde(rename = "crate")]
        krate: String,
        code: Option<String>,
        primary_span: Option<String>,
    },
    Lint {
        id: String,
    },
    Audit {
        id: String,
    },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LaneVerdict {
    StrictGreen,
    FlakyGreen { retried_tests: BTreeSet<String> },
    Red { failures: BTreeSet<FailureIdentity> },
    Infrastructure { reason: String },
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExactBaseEvidence {
    Strict {
        observation_id: String,
        failures: BTreeSet<FailureIdentity>,
    },
    Absent,
    Unusable {
        reason: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntryPriority {
    P0Unblock,
    QueueFix,
    Ordinary,
}

impl EntryPriority {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::P0Unblock => "p0_unblock",
            Self::QueueFix => "queue_fix",
            Self::Ordinary => "ordinary",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RiskTier {
    Ordinary,
    High,
}

impl RiskTier {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ordinary => "ordinary",
            Self::High => "high",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Pool {
    M,
    H,
}

impl Pool {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::M => "m",
            Self::H => "h",
        }
    }
}

impl EntryPriority {
    pub fn rank(self) -> u8 {
        match self {
            Self::P0Unblock => 0,
            Self::QueueFix => 1,
            Self::Ordinary => 2,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScopedLane {
    pub suite: String,
    pub role: MergeQueueLaneRole,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<MergeQueueSelection>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
}

impl ScopedLane {
    pub fn lane_key(&self) -> String {
        match &self.platform {
            Some(platform) => format!("{}@{platform}", self.suite),
            None => self.suite.clone(),
        }
    }
}
