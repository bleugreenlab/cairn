use std::collections::BTreeMap;

use super::fit::Instance;
use super::{DrainFit, Estimate, Z90};

const DAY: i64 = 86_400;
const HOUR: i64 = 3_600;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BurnBasis {
    Account,
    Plan,
    Provider,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AccountBurn {
    pub per_hour: Estimate,
    pub sd_per_sqrt_hour: f64,
    pub instances: usize,
    pub basis: BurnBasis,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CompletedSlack {
    pub mean: f64,
    pub sd: f64,
    pub instances: usize,
}

type Key = (String, String, String);

#[derive(Debug, Clone, Default, PartialEq)]
pub struct BurnFit {
    accounts: BTreeMap<Key, AccountBurn>,
    plans: BTreeMap<Key, AccountBurn>,
    providers: BTreeMap<Key, AccountBurn>,
    slack: BTreeMap<Key, CompletedSlack>,
    window_ids: BTreeMap<Key, Option<String>>,
}

#[derive(Default)]
struct BurnSamples {
    intervals: Vec<(f64, f64)>,
    instances: usize,
}

impl BurnSamples {
    fn add(&mut self, intervals: &[(f64, f64)]) {
        self.intervals.extend_from_slice(intervals);
        self.instances += 1;
    }

    fn estimate(self, basis: BurnBasis) -> AccountBurn {
        let hours: f64 = self.intervals.iter().map(|(hours, _)| hours).sum();
        let mean = self.intervals.iter().map(|(_, delta)| delta).sum::<f64>() / hours;
        let n = self.intervals.len();
        let sd = (self
            .intervals
            .iter()
            .map(|(hours, delta)| (delta - mean * hours).powi(2) / hours)
            .sum::<f64>()
            / n.saturating_sub(1).max(1) as f64)
            .sqrt();
        let half_width = Z90 * sd / hours.sqrt();
        AccountBurn {
            per_hour: Estimate {
                value: mean,
                low: (mean - half_width).max(0.0),
                high: mean + half_width,
            },
            sd_per_sqrt_hour: sd,
            instances: self.instances,
            basis,
        }
    }
}

fn increments(readings: &[(i64, f64)], since: i64, until: i64) -> Vec<(f64, f64)> {
    let readings: Vec<_> = readings
        .iter()
        .copied()
        .filter(|&(at, used)| (since..=until).contains(&at) && used.is_finite())
        .collect();
    let Some(&(mut start, mut used)) = readings.first() else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (i, &(at, value)) in readings.iter().enumerate().skip(1) {
        while at - start >= DAY {
            let (before, previous) = readings[i - 1];
            let end = start + DAY;
            let end_used =
                previous + (value - previous) * (end - before) as f64 / (at - before) as f64;
            out.push((24.0, (end_used - used).max(0.0)));
            start = end;
            used = end_used;
        }
    }
    if let Some(&(at, end_used)) = readings.last() {
        if out.is_empty() && at - start >= HOUR {
            out.push((
                (at - start) as f64 / HOUR as f64,
                (end_used - used).max(0.0),
            ));
        }
    }
    out
}

impl BurnFit {
    pub(super) fn fit(instances: &[Instance], now: i64) -> Self {
        let since = now.saturating_sub(28 * DAY);
        let mut accounts = BTreeMap::<Key, BurnSamples>::new();
        let mut plans = BTreeMap::<Key, BurnSamples>::new();
        let mut providers = BTreeMap::<Key, BurnSamples>::new();
        let mut slack = BTreeMap::<Key, Vec<f64>>::new();
        let mut window_ids = BTreeMap::new();
        for instance in instances {
            window_ids
                .entry((
                    instance.provider.clone(),
                    instance.plan.clone(),
                    instance.window_name.clone(),
                ))
                .and_modify(|id: &mut Option<String>| {
                    if id.as_deref() != Some(&instance.window_id) {
                        *id = None;
                    }
                })
                .or_insert_with(|| Some(instance.window_id.clone()));
            if !instance.complete {
                continue;
            }
            let plan = (
                instance.provider.clone(),
                instance.plan.clone(),
                instance.window_id.clone(),
            );
            let last = instance.readings.last().copied();
            if let Some((at, used)) =
                last.filter(|(at, used)| (since..=now).contains(at) && used.is_finite())
            {
                if instance.resets_at.is_some_and(|reset| {
                    (at..=at.saturating_add(HOUR)).contains(&reset) && reset <= now
                }) {
                    slack
                        .entry(plan.clone())
                        .or_default()
                        .push((100.0 - used).clamp(0.0, 100.0));
                }
            }
            let samples = increments(&instance.readings, since, now);
            if samples.is_empty() {
                continue;
            }
            accounts
                .entry((
                    instance.account.clone(),
                    instance.plan.clone(),
                    instance.window_id.clone(),
                ))
                .or_default()
                .add(&samples);
            plans.entry(plan).or_default().add(&samples);
            providers
                .entry((
                    instance.provider.clone(),
                    String::new(),
                    instance.window_id.clone(),
                ))
                .or_default()
                .add(&samples);
        }
        let estimates = |groups: BTreeMap<Key, BurnSamples>, basis| {
            groups
                .into_iter()
                .map(|(key, group)| (key, group.estimate(basis)))
                .collect()
        };
        Self {
            accounts: estimates(accounts, BurnBasis::Account),
            plans: estimates(plans, BurnBasis::Plan),
            providers: estimates(providers, BurnBasis::Provider),
            window_ids,
            slack: slack
                .into_iter()
                .map(|(key, observations)| {
                    let instances = observations.len();
                    let mean = observations.iter().sum::<f64>() / instances as f64;
                    let sd = (observations.iter().map(|x| (x - mean).powi(2)).sum::<f64>()
                        / instances.saturating_sub(1).max(1) as f64)
                        .sqrt();
                    (
                        key,
                        CompletedSlack {
                            mean,
                            sd,
                            instances,
                        },
                    )
                })
                .collect(),
        }
    }
}

impl DrainFit {
    pub fn window_id(&self, provider: &str, plan: &str, window_name: &str) -> Option<&str> {
        self.burns
            .window_ids
            .get(&(provider.into(), plan.into(), window_name.into()))?
            .as_deref()
    }

    pub fn burn(
        &self,
        account: &str,
        provider: &str,
        plan: Option<&str>,
        window_id: &str,
    ) -> Option<AccountBurn> {
        plan.and_then(|plan| {
            self.burns
                .accounts
                .get(&(account.into(), plan.into(), window_id.into()))
                .or_else(|| {
                    self.burns
                        .plans
                        .get(&(provider.into(), plan.into(), window_id.into()))
                })
        })
        .or_else(|| {
            self.burns
                .providers
                .get(&(provider.into(), String::new(), window_id.into()))
        })
        .copied()
    }

    pub fn completed_slack(
        &self,
        provider: &str,
        plan: &str,
        window_id: &str,
    ) -> Option<CompletedSlack> {
        self.burns
            .slack
            .get(&(provider.into(), plan.into(), window_id.into()))
            .copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_windows_supply_account_then_plan_then_provider_and_exclude_stale_terminal_slack() {
        let instance = Instance {
            provider: "claude".into(),
            account: "a".into(),
            window_id: "week".into(),
            window_name: "Week".into(),
            scope_target: None,
            plan: "max_20x".into(),
            readings: vec![(0, 0.0), (DAY, 12.0), (2 * DAY, 60.0)],
            resets_at: Some(2 * DAY + 30),
            duration_mins: None,
            complete: true,
        };
        let now = 3 * DAY;
        let mut stale = instance.clone();
        stale.resets_at = Some(now);
        let fit = DrainFit {
            burns: BurnFit::fit(&[instance, stale], now),
            ..Default::default()
        };
        assert_eq!(fit.window_id("claude", "max_20x", "Week"), Some("week"));
        let own = fit.burn("a", "claude", Some("max_20x"), "week").unwrap();
        assert_eq!(own.basis, BurnBasis::Account);
        assert_eq!(own.per_hour.value, 1.25);
        assert!(own.sd_per_sqrt_hour > 0.0);
        assert_eq!(
            fit.burn("b", "claude", Some("max_20x"), "week")
                .unwrap()
                .basis,
            BurnBasis::Plan
        );
        assert_eq!(
            fit.burn("b", "claude", Some("max_5x"), "week")
                .unwrap()
                .basis,
            BurnBasis::Provider
        );
        assert_eq!(
            fit.completed_slack("claude", "max_20x", "week").unwrap(),
            CompletedSlack {
                mean: 40.0,
                sd: 0.0,
                instances: 1
            }
        );
    }
}
