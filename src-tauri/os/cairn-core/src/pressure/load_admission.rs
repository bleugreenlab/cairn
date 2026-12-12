//! Whether the host's load admits a long, whole-machine piece of maintenance.
//!
//! One rule, two users: the weekly integrity sweep
//! (`orchestrator::integrity_sweep`) and the preview seed refresh
//! (`previews::refresh`). Both read every byte of a large database, so both
//! wait until the host's 1- and 5-minute load averages are under its logical
//! core count. The census window (`scripts/db-census-window.ts`, `loadAdmits`)
//! applies the same rule, and `load_admission_cases.json` is the table both
//! implementations are tested against, so they cannot drift apart silently.

use std::time::Duration;

use tokio::time::Instant;

/// What the host's load says about starting now.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum LoadAdmission {
    Admit {
        one: f64,
        five: f64,
        limit: usize,
    },
    /// The platform has no load average (Windows). Nothing else in the runtime
    /// gates on load there, and inventing a value would be worse than
    /// admitting.
    AdmitNoLoadSignal,
    Postpone {
        one: f64,
        five: f64,
        limit: usize,
    },
}

impl LoadAdmission {
    pub fn admits(&self) -> bool {
        !matches!(self, Self::Postpone { .. })
    }

    /// The postponement as one phrase, `load 1m=… 5m=… not under N cores`.
    pub fn postponement(&self) -> Option<String> {
        match self {
            Self::Postpone { one, five, limit } => Some(format!(
                "load 1m={one:.1} 5m={five:.1} not under {limit} cores"
            )),
            _ => None,
        }
    }
}

/// Admit when the 1- and 5-minute load averages are both finite, at least
/// zero, and under `cores`, the host's logical core count (zero is treated as
/// one). The 15-minute average does not count. On the 16-core production host
/// that is the clone procedure's old "both under 15" rule plus one, scaled to
/// whatever host this is.
pub fn host_load_admission(load: Option<[f64; 3]>, cores: usize) -> LoadAdmission {
    let Some([one, five, _]) = load else {
        return LoadAdmission::AdmitNoLoadSignal;
    };
    let limit = cores.max(1);
    let under = |value: f64| value.is_finite() && value >= 0.0 && value < limit as f64;
    if under(one) && under(five) {
        LoadAdmission::Admit { one, five, limit }
    } else {
        LoadAdmission::Postpone { one, five, limit }
    }
}

/// This host's logical core count, at least one.
pub fn logical_cores() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
}

/// How often a postponement that persists says so again.
const POSTPONED_LINE_EVERY: Duration = Duration::from_secs(60 * 60);

/// When a postponement is worth a log line: the first, then once an hour.
#[derive(Debug, Default)]
pub(crate) struct PostponedLine {
    last: Option<Instant>,
}

impl PostponedLine {
    pub(crate) fn due(&mut self, now: Instant) -> bool {
        if self
            .last
            .is_some_and(|at| now.saturating_duration_since(at) < POSTPONED_LINE_EVERY)
        {
            return false;
        }
        self.last = Some(now);
        true
    }

    /// Forget the last line, so the next postponement is reported at once.
    pub(crate) fn reset(&mut self) {
        self.last = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn value(raw: &serde_json::Value) -> f64 {
        match raw {
            serde_json::Value::String(text) => text.parse().expect("NaN or Infinity"),
            other => other.as_f64().expect("a number"),
        }
    }

    /// The same table `scripts/db-census-window.test.ts` reads.
    #[test]
    fn the_shared_case_table_holds() {
        let cases: Vec<serde_json::Value> =
            serde_json::from_str(include_str!("load_admission_cases.json")).unwrap();
        assert!(cases.len() >= 10);
        for case in cases {
            let load = case["load"].as_array().unwrap();
            let load = [value(&load[0]), value(&load[1]), value(&load[2])];
            let cores = case["cores"].as_u64().unwrap() as usize;
            let admission = host_load_admission(Some(load), cores);
            assert_eq!(
                admission.admits(),
                case["admits"].as_bool().unwrap(),
                "{}: {load:?} on {cores} cores gave {admission:?}",
                case["why"]
            );
        }
    }

    #[test]
    fn no_load_signal_admits_and_a_postponement_names_its_load() {
        assert_eq!(
            host_load_admission(None, 16),
            LoadAdmission::AdmitNoLoadSignal
        );
        assert_eq!(
            host_load_admission(Some([20.0, 18.0, 1.0]), 16)
                .postponement()
                .as_deref(),
            Some("load 1m=20.0 5m=18.0 not under 16 cores")
        );
        assert!(matches!(
            host_load_admission(Some([0.5, 0.5, 0.5]), 0),
            LoadAdmission::Admit { limit: 1, .. }
        ));
    }
}
