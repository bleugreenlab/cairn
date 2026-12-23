use super::rules::{Acquirable, Preference};
use crate::pools::{Pool, PoolKey};
use cairn_common::executor_protocol::StartTiming;
use cairn_inference::DeploymentId;
use std::{collections::BTreeMap, fmt};

use serde::Serialize;

pub type Ms = i64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MeasuredLoad {
    pub secs: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum SettingOrigin {
    Operator,
    Measured(MeasuredLoad),
    BuiltIn,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Setting {
    pub secs: u64,
    pub origin: SettingOrigin,
}

impl Setting {
    pub fn ms(self) -> Ms {
        Ms::try_from(self.secs.saturating_mul(1_000)).unwrap_or(Ms::MAX)
    }
}

impl fmt::Display for Setting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", duration_label(self.secs))?;
        match self.origin {
            SettingOrigin::Operator => f.write_str(" (operator)"),
            SettingOrigin::Measured(load) => write!(
                f,
                " (from the latest measured engine load of {})",
                duration_label(load.secs)
            ),
            SettingOrigin::BuiltIn => f.write_str(" (built-in; no engine load measured yet)"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveSettings {
    pub idle: Setting,
    pub min_residency: Setting,
    pub load_bound: Setting,
}

struct Rule {
    multiple: u64,
    floor: u64,
    built_in: u64,
}

const MINUTE: u64 = 60;

const IDLE: Rule = Rule {
    multiple: 6,
    floor: 15 * MINUTE,
    built_in: 30 * MINUTE,
};
const MIN_RESIDENCY: Rule = Rule {
    multiple: 4,
    floor: 10 * MINUTE,
    built_in: 20 * MINUTE,
};
const LOAD_BOUND: Rule = Rule {
    multiple: 3,
    floor: 5 * MINUTE,
    built_in: 30 * MINUTE,
};

fn derived(rule: Rule, measured: Option<MeasuredLoad>) -> Setting {
    match measured {
        Some(load) => Setting {
            secs: load.secs.saturating_mul(rule.multiple).max(rule.floor),
            origin: SettingOrigin::Measured(load),
        },
        None => Setting {
            secs: rule.built_in,
            origin: SettingOrigin::BuiltIn,
        },
    }
}

impl EffectiveSettings {
    pub fn derive(idle_override_secs: Option<u64>, measured: Option<MeasuredLoad>) -> Self {
        Self {
            idle: match idle_override_secs {
                Some(secs) => Setting {
                    secs,
                    origin: SettingOrigin::Operator,
                },
                None => derived(IDLE, measured),
            },
            min_residency: derived(MIN_RESIDENCY, measured),
            load_bound: derived(LOAD_BOUND, measured),
        }
    }
}

impl Default for EffectiveSettings {
    fn default() -> Self {
        Self::derive(None, None)
    }
}

pub fn duration_label(secs: u64) -> String {
    let (h, m, s) = (secs / 3_600, (secs % 3_600) / 60, secs % 60);
    match (h, m, s) {
        (0, 0, s) => format!("{s}s"),
        (0, m, 0) => format!("{m}m"),
        (0, m, s) => format!("{m}m {s}s"),
        (h, 0, _) => format!("{h}h"),
        (h, m, _) => format!("{h}h {m}m"),
    }
}

pub fn relative(at: Ms, now: Ms) -> String {
    let secs = |ms: Ms| u64::try_from(ms / 1_000).unwrap_or(0);
    if at <= now {
        format!("{} ago", duration_label(secs(now - at)))
    } else {
        format!("in {}", duration_label(secs(at - now)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn warm(secs: u64) -> Option<MeasuredLoad> {
        Some(MeasuredLoad { secs })
    }

    #[test]
    fn the_override_wins_for_the_idle_window_and_the_rest_always_derive() {
        let measured = EffectiveSettings::derive(Some(90), warm(8 * MINUTE));
        assert_eq!(
            measured.idle,
            Setting {
                secs: 90,
                origin: SettingOrigin::Operator
            }
        );
        assert_eq!(measured.min_residency.secs, 32 * MINUTE);
        assert_eq!(
            measured.load_bound.origin,
            SettingOrigin::Measured(MeasuredLoad { secs: 8 * MINUTE })
        );
        assert_eq!(
            measured.load_bound.to_string(),
            "24m (from the latest measured engine load of 8m)"
        );
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct LoadRow {
    pub profile: String,
    pub requested_at: i64,
    pub sent_at: Option<i64>,
    pub finished_at: i64,
    pub healthy: bool,
    pub load_ms: Option<u64>,
    pub reason: Option<String>,
    pub footprint: Option<BTreeMap<String, u64>>,
    pub peak: Option<BTreeMap<String, u64>>,
    pub footprint_source: Option<FootprintSource>,
    pub timing: Option<StartTiming>,
}

impl LoadRow {
    pub fn engine_load_ms(&self) -> Option<u64> {
        self.timing.as_ref()?.engine_load_ms
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FootprintSource {
    EngineTree,
    GpuReading,
}

impl FootprintSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::EngineTree => "engine_tree",
            Self::GpuReading => "gpu_reading",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        [Self::EngineTree, Self::GpuReading]
            .into_iter()
            .find(|source| source.as_str() == value)
    }
}

impl LoadRow {
    pub fn peak_evidence(&self) -> Option<&BTreeMap<String, u64>> {
        self.peak
            .as_ref()
            .filter(|_| self.footprint_source == Some(FootprintSource::EngineTree))
    }

    pub fn footprint_evidence(&self, attributed_only: bool) -> Option<&BTreeMap<String, u64>> {
        self.footprint.as_ref().filter(|_| {
            !attributed_only || self.footprint_source == Some(FootprintSource::EngineTree)
        })
    }
}

pub fn reference_load(loads: &[LoadRow]) -> Option<&LoadRow> {
    loads
        .iter()
        .find(|load| load.healthy && load.engine_load_ms().is_some())
}

pub fn pool_settings(
    pools: &[Pool],
    catalog: &BTreeMap<DeploymentId, Acquirable>,
    history: &BTreeMap<DeploymentId, Vec<LoadRow>>,
    preferences: &BTreeMap<PoolKey, Preference>,
) -> BTreeMap<PoolKey, EffectiveSettings> {
    pools
        .iter()
        .map(|pool| {
            let measured = catalog
                .values()
                .filter(|a| a.pool.as_ref() == Some(&pool.key))
                .filter_map(|a| reference_load(history.get(&a.deployment)?))
                .filter_map(|load| {
                    Some(MeasuredLoad {
                        secs: load.engine_load_ms()?.div_ceil(1_000),
                    })
                })
                .max_by_key(|load| load.secs);
            let idle = preferences
                .get(&pool.key)
                .and_then(|p| p.idle_override_secs);
            (pool.key.clone(), EffectiveSettings::derive(idle, measured))
        })
        .collect()
}
