use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

use crate::catalog::ModelPricing;
use crate::usage::{BillingUnit, Charge, ProviderUsageWindow};

pub const EXPIRING_THRESHOLD_PERCENT: f64 = 5.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum CostClass {
    Expiring,
    Headroom,
    HeadroomUnknown,
    Metered,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WindowReading {
    pub name: String,
    pub remaining_percent: f64,
    pub hours_to_reset: Option<f64>,
    pub projected_unused_percent: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", tag = "class")]
pub enum Cost {
    Expiring {
        percent: f64,
        window: WindowReading,
    },
    Headroom {
        percent: f64,
        window: WindowReading,
    },
    HeadroomUnknown {
        measured_before: bool,
    },
    Metered {
        output_per_mtok: Option<f64>,
        input_per_mtok: Option<f64>,
    },
}

impl Cost {
    pub fn class(&self) -> CostClass {
        match self {
            Self::Expiring { .. } => CostClass::Expiring,
            Self::Headroom { .. }
            | Self::HeadroomUnknown {
                measured_before: false,
            } => CostClass::Headroom,
            Self::HeadroomUnknown {
                measured_before: true,
            } => CostClass::HeadroomUnknown,
            Self::Metered { .. } => CostClass::Metered,
        }
    }

    fn headroom(&self) -> Option<f64> {
        match self {
            Self::Headroom { percent, .. } => Some(*percent),
            // WHY: a never-measured account is a fresh sign-in, and ranking it below
            // measured accounts would starve the sessions that measure it.
            Self::HeadroomUnknown {
                measured_before: false,
            } => Some(100.0),
            _ => None,
        }
    }

    pub fn compare(&self, other: &Self) -> Ordering {
        self.class()
            .cmp(&other.class())
            .then_with(|| match (self, other) {
                (Self::Expiring { percent: a, .. }, Self::Expiring { percent: b, .. }) => {
                    b.total_cmp(a)
                }
                _ if self.class() == CostClass::Headroom => {
                    let a = self.headroom().unwrap_or(0.0);
                    let b = other.headroom().unwrap_or(0.0);
                    b.total_cmp(&a)
                }
                (
                    Self::Metered {
                        output_per_mtok: ao,
                        input_per_mtok: ai,
                    },
                    Self::Metered {
                        output_per_mtok: bo,
                        input_per_mtok: bi,
                    },
                ) => price_order(*ao, *bo).then_with(|| price_order(*ai, *bi)),
                _ => Ordering::Equal,
            })
    }

    pub fn describe(&self) -> String {
        match self {
            Self::Expiring { percent, window } => format!(
                "{}, ~{}% would expire unused",
                describe_window(window),
                percent.round()
            ),
            Self::Headroom { window, .. } => describe_window(window),
            Self::HeadroomUnknown {
                measured_before: false,
            } => "no usage measured yet".to_string(),
            Self::HeadroomUnknown {
                measured_before: true,
            } => "usage windows reset since last measured".to_string(),
            Self::Metered {
                output_per_mtok,
                input_per_mtok,
            } => match (input_per_mtok, output_per_mtok) {
                (Some(input), Some(output)) => {
                    format!("metered ${input:.2}/${output:.2} per Mtok")
                }
                (None, Some(output)) => format!("metered ${output:.2} per Mtok out"),
                _ => "metered, unpriced".to_string(),
            },
        }
    }
}

fn price_order(a: Option<f64>, b: Option<f64>) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => a.total_cmp(&b),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

fn describe_window(window: &WindowReading) -> String {
    let mut text = format!("{} {}% left", window.name, window.remaining_percent.round());
    if let Some(hours) = window.hours_to_reset {
        text.push_str(&format!(", resets in {}", describe_hours(hours)));
    }
    text
}

fn describe_hours(hours: f64) -> String {
    if hours < 1.0 {
        format!("{}m", (hours * 60.0).round().max(1.0))
    } else if hours < 48.0 {
        format!("{}h", hours.round())
    } else {
        format!("{}d", (hours / 24.0).round())
    }
}

pub fn projected_unused(window: &ProviderUsageWindow, now: i64) -> Option<f64> {
    let duration_h = f64::from(window.window_duration_mins?) / 60.0;
    let hours_to_reset = (window.resets_at? - now) as f64 / 3600.0;
    let elapsed_h = duration_h - hours_to_reset;
    if duration_h <= 0.0 || elapsed_h <= 0.0 || hours_to_reset < 0.0 {
        return None;
    }
    let burn = window.used_percent / elapsed_h;
    Some((window.remaining_percent - burn * hours_to_reset).max(0.0))
}

fn reading(window: &ProviderUsageWindow, now: i64) -> WindowReading {
    WindowReading {
        name: window.family_name(),
        remaining_percent: window.remaining_percent,
        hours_to_reset: window
            .resets_at
            .map(|resets_at| ((resets_at - now) as f64 / 3600.0).max(0.0)),
        projected_unused_percent: projected_unused(window, now),
    }
}

pub fn account_cost(
    windows: Option<(&[ProviderUsageWindow], i64)>,
    requested_model: Option<&str>,
    now: i64,
) -> Option<Cost> {
    account_cost_for_backend("", windows, requested_model, now)
}

pub fn account_cost_for_backend(
    backend: &str,
    windows: Option<(&[ProviderUsageWindow], i64)>,
    requested_model: Option<&str>,
    now: i64,
) -> Option<Cost> {
    let Some((windows, captured_at)) = windows else {
        return Some(Cost::HeadroomUnknown {
            measured_before: false,
        });
    };
    let live: Vec<&ProviderUsageWindow> = windows
        .iter()
        .filter(|window| window.is_live_at(captured_at, now))
        .filter(|window| window.matches_model(requested_model))
        .collect();
    if live.is_empty() {
        return Some(Cost::HeadroomUnknown {
            measured_before: !windows.is_empty(),
        });
    }
    if live.iter().any(|window| window.remaining_percent <= 0.0) {
        return None;
    }
    let tightest = live
        .iter()
        .min_by(|a, b| a.remaining_percent.total_cmp(&b.remaining_percent))
        .expect("non-empty");
    if backend == crate::catalog::AGY_BACKEND_KEY {
        return Some(Cost::Headroom {
            percent: tightest.remaining_percent,
            window: reading(tightest, now),
        });
    }
    let projections: Option<Vec<(f64, &ProviderUsageWindow)>> = live
        .iter()
        .map(|window| projected_unused(window, now).map(|x| (x, *window)))
        .collect();
    let binding = projections
        .and_then(|projections| projections.into_iter().min_by(|a, b| a.0.total_cmp(&b.0)));
    Some(match binding {
        Some((percent, window)) if percent >= EXPIRING_THRESHOLD_PERCENT => Cost::Expiring {
            percent,
            window: reading(window, now),
        },
        _ => Cost::Headroom {
            percent: tightest.remaining_percent,
            window: reading(tightest, now),
        },
    })
}

pub fn metered_cost(pricing: Option<&ModelPricing>) -> Cost {
    let per_mtok = |charge: Charge| {
        pricing
            .and_then(|pricing| pricing.usd_per(charge, None, BillingUnit::Tokens))
            .and_then(|usd| usd.parse::<f64>().ok())
            .map(|usd| usd * 1_000_000.0)
    };
    Cost::Metered {
        output_per_mtok: per_mtok(Charge::Output),
        input_per_mtok: per_mtok(Charge::Input),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Price;
    use crate::usage::{Meter, ProviderUsageScope};

    const HOUR: i64 = 3600;
    const NOW: i64 = 1_000_000;

    fn week(used: f64, hours_to_reset: i64) -> ProviderUsageWindow {
        ProviderUsageWindow {
            id: "week".into(),
            label: "Weekly".into(),
            scope: ProviderUsageScope::Weekly,
            scope_target: None,
            used_percent: used,
            remaining_percent: 100.0 - used,
            resets_at: Some(NOW + hours_to_reset * HOUR),
            reset_at_text: None,
            window_duration_mins: Some(7 * 24 * 60),
        }
    }

    fn five_hour(used: f64, hours_to_reset: i64) -> ProviderUsageWindow {
        ProviderUsageWindow {
            id: "5h".into(),
            label: "5h".into(),
            scope: ProviderUsageScope::RollingWindow,
            window_duration_mins: Some(300),
            ..week(used, hours_to_reset)
        }
    }

    fn cost(windows: &[ProviderUsageWindow]) -> Option<Cost> {
        account_cost(Some((windows, NOW)), None, NOW)
    }

    #[test]
    fn a_slow_burn_late_in_the_week_is_expiring() {
        let cost = cost(&[week(36.0, 14)]).unwrap();
        let Cost::Expiring { percent, .. } = cost else {
            panic!("{cost:?}")
        };
        assert!((percent - 60.73).abs() < 0.01, "{percent}");
    }

    #[test]
    fn claude_weekly_usage_beats_codex_when_more_allowance_would_expire() {
        // WHY: matches the `weekly_all` window the Claude OAuth limits parser emits.
        let claude = ProviderUsageWindow {
            id: "weekly_all".into(),
            label: "Current week (all models)".into(),
            scope: ProviderUsageScope::Weekly,
            scope_target: None,
            used_percent: 11.0,
            remaining_percent: 89.0,
            resets_at: Some(NOW + 5 * 24 * HOUR),
            reset_at_text: None,
            window_duration_mins: Some(10_080),
        };
        let claude = cost(&[claude]).unwrap();
        let codex = cost(&[week(49.0, 3 * 24)]).unwrap();
        assert_eq!(claude.class(), CostClass::Expiring);
        assert_eq!(codex.class(), CostClass::Expiring);
        assert_eq!(claude.compare(&codex), Ordering::Less);
    }

    #[test]
    fn a_fast_burn_is_headroom_and_the_tightest_window_binds() {
        let fast = cost(&[week(78.0, 120)]).unwrap();
        assert_eq!(fast.class(), CostClass::Headroom);
        let both = cost(&[week(36.0, 14), five_hour(60.0, 2)]).unwrap();
        let Cost::Headroom { percent, window } = both else {
            panic!("{both:?}")
        };
        assert_eq!((percent, window.name.as_str()), (40.0, "5-hour"));
    }

    #[test]
    fn an_undefined_projection_is_headroom_not_expiring() {
        let mut unknown = week(10.0, 14);
        unknown.window_duration_mins = None;
        assert_eq!(cost(&[unknown]).unwrap().class(), CostClass::Headroom);
        assert_eq!(
            cost(&[week(0.0, 168)]).unwrap().class(),
            CostClass::Headroom
        );
    }

    #[test]
    fn an_empty_window_excludes_the_account() {
        assert_eq!(cost(&[week(30.0, 14), five_hour(100.0, 1)]), None);
    }

    #[test]
    fn rolled_over_usage_ranks_after_measured_and_a_fresh_login_competes_as_full() {
        let fresh = account_cost(None, None, NOW).unwrap();
        let mut rolled = week(10.0, 14);
        rolled.resets_at = Some(NOW - HOUR);
        let stale = cost(&[rolled]).unwrap();
        let measured = cost(&[week(90.0, 120)]).unwrap();
        assert_eq!(stale.class(), CostClass::HeadroomUnknown);
        assert_eq!(measured.compare(&stale), Ordering::Less);
        assert_eq!(fresh.compare(&measured), Ordering::Less);
        assert_eq!(
            cost(&[week(36.0, 14)]).unwrap().compare(&fresh),
            Ordering::Less
        );
    }

    #[test]
    fn metered_orders_by_output_then_input_price_with_unpriced_last() {
        let priced = |input: &str, output: &str| {
            metered_cost(Some(&ModelPricing {
                prices: vec![
                    Price {
                        meter: Meter::tokens(Charge::Input),
                        usd: input.into(),
                    },
                    Price {
                        meter: Meter::tokens(Charge::Output),
                        usd: output.into(),
                    },
                ],
                ..ModelPricing::default()
            }))
        };
        let sonnet = priced("0.000003", "0.000015");
        let cheap_out = priced("0.000005", "0.000010");
        let same_out_cheaper_in = priced("0.000001", "0.000015");
        let unpriced = metered_cost(None);
        let mut costs = vec![
            unpriced.clone(),
            sonnet.clone(),
            same_out_cheaper_in.clone(),
            cheap_out.clone(),
        ];
        costs.sort_by(Cost::compare);
        assert_eq!(
            costs,
            [cheap_out, same_out_cheaper_in, sonnet.clone(), unpriced]
        );
    }
}
