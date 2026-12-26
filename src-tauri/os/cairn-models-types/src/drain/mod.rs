mod burn;
pub mod fit;
pub use burn::{AccountBurn, BurnBasis, BurnFit, CompletedSlack};
pub mod report;
mod size;
pub use size::{ContextBasis, SizeBasis, SizeEstimate, SizeSample, TaskSizes};

use std::collections::BTreeMap;

use serde::Serialize;

use crate::subscription::{plan_price, SubscriptionProvider};
use crate::usage::model_scope_matches;

pub use fit::{current_windows, fit};

pub const Z90: f64 = 1.644_853_6;

pub const ROUNDING_VARIANCE: f64 = 1.0 / 12.0;

pub const DAYS_PER_MONTH: f64 = 30.44;

const READING_ROUNDING_HALF_WIDTH: f64 = 0.5;

const AS_7_1_26_P: f64 = 0.327_591_1;
const AS_7_1_26_A1: f64 = 0.254_829_592;
const AS_7_1_26_A2: f64 = -0.284_496_736;
const AS_7_1_26_A3: f64 = 1.421_413_741;
const AS_7_1_26_A4: f64 = -1.453_152_027;
const AS_7_1_26_A5: f64 = 1.061_405_429;

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Components {
    pub input: f64,
    pub cache_read: f64,
    pub cache_write: f64,
    pub output: f64,
}

impl Components {
    pub const NAMES: [&'static str; 4] = ["input", "cache read", "cache write", "output"];

    pub fn total(&self) -> f64 {
        self.input + self.cache_read + self.cache_write + self.output
    }

    pub fn as_array(&self) -> [f64; 4] {
        [self.input, self.cache_read, self.cache_write, self.output]
    }

    pub fn from_array(values: [f64; 4]) -> Self {
        Self {
            input: values[0],
            cache_read: values[1],
            cache_write: values[2],
            output: values[3],
        }
    }

    pub fn add(&mut self, other: &Self) {
        self.input += other.input;
        self.cache_read += other.cache_read;
        self.cache_write += other.cache_write;
        self.output += other.output;
    }

    pub fn scaled(&self, by: f64) -> Self {
        Self::from_array(self.as_array().map(|value| value * by))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Rates {
    pub input: f64,
    pub cache_read: f64,
    pub cache_write: f64,
    pub output: f64,
}

impl Rates {
    pub fn cost(&self, tokens: &Components) -> f64 {
        (tokens.input * self.input
            + tokens.cache_read * self.cache_read
            + tokens.cache_write * self.cache_write
            + tokens.output * self.output)
            / 1_000_000.0
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Mix {
    pub tokens: Components,
    pub usd: Components,
}

impl Mix {
    pub fn add(&mut self, other: &Self) {
        self.tokens.add(&other.tokens);
        self.usd.add(&other.usd);
    }

    pub fn usd_per_token(&self) -> Option<f64> {
        let tokens = self.tokens.total();
        (tokens > 0.0).then(|| self.usd.total() / tokens)
    }
}

pub fn family_of(model: &str) -> Option<String> {
    let model = model.trim().to_ascii_lowercase();
    let model = model.strip_suffix("[1m]").unwrap_or(&model);
    let parts: Vec<&str> = model
        .split(['-', '/', ' ', '_'])
        .filter(|part| !part.is_empty())
        .filter(|part| !part.starts_with(|c: char| c.is_ascii_digit()))
        .filter(|part| !matches!(*part, "claude" | "anthropic" | "openai"))
        .collect();
    (!parts.is_empty()).then(|| parts.join("-"))
}

pub fn window_admits(scope_target: Option<&str>, family: &str) -> bool {
    scope_target.is_none_or(|target| model_scope_matches(target, family))
}

pub fn nominal_multiple(provider: &str, plan: &str) -> Option<f64> {
    if let Some(n) = plan
        .strip_prefix("max_")
        .and_then(|rest| rest.strip_suffix('x'))
        .and_then(|n| n.parse::<f64>().ok())
    {
        return Some(n);
    }
    let provider = SubscriptionProvider::for_backend(provider)?;
    if provider == SubscriptionProvider::Claude && plan == "pro" {
        return Some(1.0);
    }
    plan_price(provider, plan)
        .and_then(|price| price.monthly_usd())
        .filter(|usd| *usd > 0.0)
}

#[derive(Debug, Clone, PartialEq)]
pub struct Reading {
    pub provider: String,
    pub account: String,
    pub window_id: String,
    pub window_name: String,
    pub scope_target: Option<String>,
    pub used_pct: f64,
    pub resets_at: Option<i64>,
    pub duration_mins: Option<i64>,
    pub captured_at: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Spend {
    pub account: String,
    pub hour: i64,
    pub family: String,
    pub mix: Mix,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PlanSpan {
    pub account: String,
    pub provider: String,
    pub plan: Option<String>,
    pub started_at: i64,
    pub ended_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DroppedSpend {
    pub account: String,
    pub model: String,
    pub reason: String,
    pub tokens: f64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Watermark {
    pub reading_id: i64,
    pub rollup_bucket: i64,
    pub rollup_events: i64,
    pub completed_count: i64,
    pub completed_max: i64,
    pub completed_sum: i64,
}

#[derive(Debug, Clone, Default)]
pub struct DrainInputs {
    pub readings: Vec<Reading>,
    pub spend: Vec<Spend>,
    pub plans: Vec<PlanSpan>,
    pub rates: BTreeMap<String, Rates>,
    pub dropped: Vec<DroppedSpend>,
    pub now: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DrainSample {
    pub at: i64,
    pub used_pct: f64,
    pub spend: BTreeMap<String, Mix>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Estimate {
    pub value: f64,
    pub low: f64,
    pub high: f64,
}

impl Estimate {
    pub fn exact(value: f64) -> Self {
        Self {
            value,
            low: value,
            high: value,
        }
    }

    pub fn scaled(&self, by: f64) -> Self {
        Self {
            value: self.value * by,
            low: self.low * by,
            high: self.high * by,
        }
    }

    pub fn relative_half_width(&self) -> f64 {
        if self.value > 0.0 {
            (self.high - self.low) / 2.0 / self.value
        } else {
            f64::INFINITY
        }
    }

    pub fn contains(&self, value: f64) -> bool {
        self.low <= value && value <= self.high
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum IntervalKind {
    Bootstrap,
    SampleLevel,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum Support {
    Measured,
    Pooled {
        families: Vec<String>,
    },
    PooledAll,
    #[serde(rename_all = "camelCase")]
    Prior {
        from: String,
        multiple: f64,
        from_multiple: f64,
    },
}

impl Support {
    pub fn label(&self) -> String {
        match self {
            Self::Measured => "measured".to_string(),
            Self::Pooled { families } => format!("pooled({})", families.join("+")),
            Self::PooledAll => "pooled(all)".to_string(),
            Self::Prior {
                from,
                multiple,
                from_multiple,
            } => format!("prior({from} × {multiple}/{from_multiple})"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FamilyRate {
    pub family: String,
    pub percent_per_usd: Estimate,
    pub support: Support,
    pub instances: usize,
    pub spend_usd: f64,
    pub mix: Mix,
}

impl FamilyRate {
    pub fn tokens_per_window(&self) -> Option<Estimate> {
        let per_token = self.mix.usd_per_token()?;
        let k = self.percent_per_usd;
        (k.value > 0.0).then(|| Estimate {
            value: 100.0 / k.value / per_token,
            low: if k.high.is_finite() && k.high > 0.0 {
                100.0 / k.high / per_token
            } else {
                0.0
            },
            high: if k.low > 0.0 {
                100.0 / k.low / per_token
            } else {
                f64::INFINITY
            },
        })
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountScale {
    pub account: String,
    pub scale: Estimate,
    pub instances: usize,
    pub served: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HoldoutRow {
    pub account: String,
    pub started_at: i64,
    pub ended_at: i64,
    pub observed: f64,
    pub predicted: f64,
    pub predicted_per_account: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Validation {
    pub training_instances: usize,
    pub end_mae: f64,
    pub end_mae_per_account: f64,
    pub sample_rmse: f64,
    pub rows: Vec<HoldoutRow>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ComponentCheck {
    pub family: String,
    pub fitted: [Estimate; 4],
    pub list_implied: [f64; 4],
    pub usd_share: [f64; 4],
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WeekFit {
    pub week_start: i64,
    pub instances: usize,
    pub percent_per_usd: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ScopeCheck {
    pub out_of_scope_usd: f64,
    pub percent_per_usd: Estimate,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WindowFit {
    pub provider: String,
    pub plan: String,
    pub window_name: String,
    pub scope_target: Option<String>,
    pub duration_mins: i64,
    pub instances: usize,
    pub accounts: usize,
    pub samples: usize,
    pub interval: IntervalKind,
    pub families: Vec<FamilyRate>,
    pub all: Estimate,
    pub residual_sd: f64,
    pub account_scales: Vec<AccountScale>,
    pub validation: Option<Validation>,
    pub component_check: Option<ComponentCheck>,
    pub stability: Vec<WeekFit>,
    pub scope_check: Option<ScopeCheck>,
}

impl WindowFit {
    pub fn family(&self, family: &str) -> Option<&FamilyRate> {
        self.families.iter().find(|rate| rate.family == family)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CurrentWindow {
    pub provider: String,
    pub account: String,
    pub window_id: String,
    pub window_name: String,
    pub scope_target: Option<String>,
    pub used_pct: f64,
    pub resets_at: Option<i64>,
    pub captured_at: i64,
    pub burn_pct_per_hour: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountPlan {
    pub account: String,
    pub provider: String,
    pub plan: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AccountMix {
    pub account: String,
    pub family: String,
    pub recent: Option<Mix>,
    pub all_time: Mix,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DrainFit {
    pub fitted_at: i64,
    pub windows: Vec<WindowFit>,
    pub plans: Vec<AccountPlan>,
    pub mixes: Vec<AccountMix>,
    pub rates: BTreeMap<String, Rates>,
    pub families: BTreeMap<String, String>,
    pub dropped: Vec<DroppedSpend>,
    pub skipped_instances: BTreeMap<String, usize>,
    pub readings: usize,
    #[serde(skip)]
    pub burns: BurnFit,
}

#[derive(Debug, Clone, Copy)]
pub struct AccountRef<'a> {
    pub id: &'a str,
    pub provider: &'a str,
    pub plan: Option<&'a str>,
}

#[derive(Debug, Clone, Copy)]
pub struct LatestReading<'a> {
    pub window_name: &'a str,
    pub scope_target: Option<&'a str>,
    pub used_pct: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Rate {
    pub family: String,
    pub window_name: String,
    pub percent_per_usd: Estimate,
    pub support: Support,
    pub instances: usize,
    pub residual_sd: f64,
    pub account_scale: f64,
    pub duration_mins: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Capacity {
    pub remaining_percent: f64,
    pub usd: Estimate,
    pub tokens: Option<Estimate>,
    pub rate: Rate,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct FitProbability {
    pub probability: Option<f64>,
    pub unfitted_windows: Vec<String>,
}

impl DrainFit {
    pub fn window_fit(&self, provider: &str, plan: &str, window_name: &str) -> Option<&WindowFit> {
        self.windows.iter().find(|window| {
            window.provider == provider && window.plan == plan && window.window_name == window_name
        })
    }

    pub fn families_on<'a>(&'a self, provider: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.families
            .iter()
            .filter(move |(_, on)| on.as_str() == provider)
            .map(|(family, _)| family.as_str())
    }

    pub fn plan_of(&self, account: &str) -> Option<&AccountPlan> {
        self.plans.iter().find(|plan| plan.account == account)
    }

    pub fn mix(&self, account: &str, family: &str) -> Option<&Mix> {
        self.mixes
            .iter()
            .find(|mix| mix.account == account && mix.family == family)
            .map(|mix| mix.recent.as_ref().unwrap_or(&mix.all_time))
    }

    pub fn rate(&self, account: &AccountRef, window_name: &str, model: &str) -> Option<Rate> {
        let family = family_of(model)?;
        if self.families.get(&family).map(String::as_str) != Some(account.provider) {
            return None;
        }
        let (window, prior) = match account
            .plan
            .and_then(|plan| self.window_fit(account.provider, plan, window_name))
        {
            Some(window) => (window, None),
            None => self.prior_window(account, window_name)?,
        };
        if !window_admits(window.scope_target.as_deref(), &family) {
            return None;
        }
        let (k, support, instances) = match window.family(&family) {
            Some(rate) => (rate.percent_per_usd, rate.support.clone(), rate.instances),
            None => (window.all, Support::PooledAll, window.instances),
        };
        let (k, support, account_scale) = match prior {
            Some((multiple, from_multiple)) => (
                k.scaled(from_multiple / multiple),
                Support::Prior {
                    from: window.plan.clone(),
                    multiple,
                    from_multiple,
                },
                1.0,
            ),
            None => {
                let scale = window
                    .account_scales
                    .iter()
                    .find(|scale| scale.account == account.id)
                    .map_or(1.0, |scale| scale.served);
                (k.scaled(scale), support, scale)
            }
        };
        Some(Rate {
            family,
            window_name: window.window_name.clone(),
            percent_per_usd: k,
            support,
            instances,
            residual_sd: window.residual_sd,
            account_scale,
            duration_mins: window.duration_mins,
        })
    }

    fn prior_window(
        &self,
        account: &AccountRef,
        window_name: &str,
    ) -> Option<(&WindowFit, Option<(f64, f64)>)> {
        let multiple = nominal_multiple(account.provider, account.plan?)?;
        self.windows
            .iter()
            .filter(|window| {
                window.provider == account.provider && window.window_name == window_name
            })
            .filter_map(|window| Some((window, nominal_multiple(&window.provider, &window.plan)?)))
            .max_by_key(|(window, _)| window.instances)
            .map(|(window, from)| (window, Some((multiple, from))))
    }

    pub fn remaining(
        &self,
        account: &AccountRef,
        latest: &LatestReading,
        model: &str,
        mix: Option<&Mix>,
    ) -> Option<Capacity> {
        let rate = self.rate(account, latest.window_name, model)?;
        let k = rate.percent_per_usd;
        if k.value <= 0.0 {
            return None;
        }
        let remaining = (100.0 - latest.used_pct).clamp(0.0, 100.0);
        let slack = READING_ROUNDING_HALF_WIDTH + Z90 * rate.residual_sd;
        let usd = Estimate {
            value: remaining / k.value,
            low: if k.high.is_finite() && k.high > 0.0 {
                (remaining - slack).max(0.0) / k.high
            } else {
                0.0
            },
            high: if k.low > 0.0 {
                (remaining + slack).min(100.0) / k.low
            } else {
                f64::INFINITY
            },
        };
        let tokens = mix
            .and_then(Mix::usd_per_token)
            .map(|per_token| usd.scaled(1.0 / per_token));
        Some(Capacity {
            remaining_percent: remaining,
            usd,
            tokens,
            rate,
        })
    }

    pub fn percent_for(
        &self,
        account: &AccountRef,
        window_name: &str,
        model: &str,
        usd: f64,
    ) -> Option<Estimate> {
        let rate = self.rate(account, window_name, model)?;
        Some(rate.percent_per_usd.scaled(usd))
    }

    pub fn fit_probability(
        &self,
        account: &AccountRef,
        model: &str,
        usd: f64,
        latest: &[LatestReading],
    ) -> FitProbability {
        let mut result = FitProbability::default();
        let Some(family) = family_of(model) else {
            return result;
        };
        for reading in latest {
            if !window_admits(reading.scope_target, &family) {
                continue;
            }
            let Some(rate) = self.rate(account, reading.window_name, model) else {
                result
                    .unfitted_windows
                    .push(reading.window_name.to_string());
                continue;
            };
            let k = rate.percent_per_usd;
            let k_sd = if k.high.is_finite() {
                (k.high - k.low) / (2.0 * Z90)
            } else {
                k.value
            };
            let mean = k.value * usd;
            let sd = ((k_sd * usd).powi(2) + rate.residual_sd.powi(2) + ROUNDING_VARIANCE).sqrt();
            let remaining = (100.0 - reading.used_pct).clamp(0.0, 100.0);
            let p = normal_cdf((remaining - mean) / sd);
            result.probability = Some(result.probability.unwrap_or(1.0) * p);
        }
        result
    }

    pub fn percent_per_list_dollar(
        &self,
        account: &AccountRef,
        window_name: &str,
        model: &str,
    ) -> Option<Estimate> {
        self.rate(account, window_name, model)
            .map(|rate| rate.percent_per_usd)
    }

    pub fn dollars_per_token(
        &self,
        account: &AccountRef,
        model: &str,
        plan_monthly_usd: f64,
        window_name: &str,
        mix: &Mix,
    ) -> Option<Estimate> {
        let rate = self.rate(account, window_name, model)?;
        let per_token = mix.usd_per_token()?;
        Some(
            rate.percent_per_usd
                .scaled(dollars_per_percent(plan_monthly_usd, rate.duration_mins) * per_token),
        )
    }
}

pub fn dollars_per_percent(monthly_usd: f64, duration_mins: i64) -> f64 {
    let windows_per_month = DAYS_PER_MONTH * 24.0 * 60.0 / duration_mins.max(1) as f64;
    monthly_usd / windows_per_month / 100.0
}

pub fn normal_cdf(x: f64) -> f64 {
    if x.is_nan() {
        return 0.5;
    }
    let z = x.abs() / std::f64::consts::SQRT_2;
    let t = 1.0 / (1.0 + AS_7_1_26_P * z);
    let poly = t
        * (AS_7_1_26_A1
            + t * (AS_7_1_26_A2 + t * (AS_7_1_26_A3 + t * (AS_7_1_26_A4 + t * AS_7_1_26_A5))));
    let erf = 1.0 - poly * (-z * z).exp();
    if x >= 0.0 {
        0.5 * (1.0 + erf)
    } else {
        0.5 * (1.0 - erf)
    }
}
