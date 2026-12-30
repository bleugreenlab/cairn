use std::fmt;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WindowPosition {
    pub name: String,
    pub duration_hours: f64,
    pub remaining_percent: f64,
    pub committed_percent: f64,
    pub queued_percent: f64,
    pub hours_to_reset: Option<f64>,
    pub captured_at: Option<i64>,
    pub resets_at: Option<i64>,
    pub slack_mean: f64,
    pub slack_sd: f64,
}

impl WindowPosition {
    fn headroom(&self) -> f64 {
        (self.remaining_percent - self.committed_percent - self.queued_percent).max(0.0)
    }

    fn valid(&self) -> bool {
        self.duration_hours.is_finite()
            && self.duration_hours > 0.0
            && self.slack_mean.is_finite()
            && self.hours_to_reset.is_none_or(nonnegative)
            && [
                self.remaining_percent,
                self.committed_percent,
                self.queued_percent,
                self.slack_sd,
            ]
            .into_iter()
            .all(nonnegative)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RatedWindow {
    pub position: WindowPosition,
    pub mean_drain: f64,
    pub rate_log_sd: f64,
}

impl RatedWindow {
    fn median_log_drain(&self, task_log_sd: f64) -> f64 {
        self.mean_drain.ln() - 0.5 * (task_log_sd.powi(2) + self.rate_log_sd.powi(2))
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct WindowQuantities {
    pub recovered_share: f64,
    pub overflow_share: f64,
    pub displaced_share: f64,
    pub p_fit: f64,
    pub paid_mean_drain: f64,
    pub binding: WindowPosition,
}

#[derive(Debug, Clone, PartialEq)]
pub enum BandOffer {
    Metered {
        dollars: f64,
        basis: Vec<String>,
    },
    Subscription {
        quantities: WindowQuantities,
        dollars_per_paid_percent: f64,
        basis: Vec<String>,
    },
    Unpriced {
        basis: Vec<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EffectiveCost {
    pub dollars: Option<f64>,
    pub recovered: f64,
    pub displaced: f64,
    pub overflow: f64,
    pub reprime: f64,
    pub hold: f64,
    pub p_fit: Option<f64>,
    pub binding: Option<WindowPosition>,
    pub basis: Vec<String>,
    #[serde(skip)]
    pub alternative: Option<usize>,
}

fn nonnegative(value: f64) -> bool {
    value.is_finite() && value >= 0.0
}

fn probability(value: f64) -> bool {
    (0.0..=1.0).contains(&value)
}

fn normal_pdf(z: f64) -> f64 {
    (-0.5 * z * z).exp() / (2.0 * std::f64::consts::PI).sqrt()
}

fn normal_expectation(f: impl Fn(f64) -> f64) -> f64 {
    const STEPS: i32 = 128;
    const STEP: f64 = 16.0 / STEPS as f64;
    (0..=STEPS)
        .map(|i| {
            let z = f64::from(i) * STEP - 8.0;
            let weight = if i == 0 || i == STEPS { 0.5 } else { 1.0 };
            weight * normal_pdf(z) * f(z)
        })
        .sum::<f64>()
        * STEP
}

fn normal_left(bound: f64, sd: f64) -> f64 {
    if sd == 0.0 {
        if bound >= 0.0 {
            1.0
        } else {
            0.0
        }
    } else {
        crate::drain::normal_cdf(bound / sd)
    }
}

fn valid_windows(windows: &[RatedWindow], task_log_sd: f64) -> bool {
    !windows.is_empty()
        && nonnegative(task_log_sd)
        && windows.iter().all(|w| {
            w.position.valid()
                && w.mean_drain.is_finite()
                && w.mean_drain > 0.0
                && nonnegative(w.rate_log_sd)
                && w.median_log_drain(task_log_sd).is_finite()
        })
}

fn fit_log_bounds(windows: &[RatedWindow], task_log_sd: f64) -> Vec<(f64, f64)> {
    windows
        .iter()
        .map(|w| {
            let headroom = w.position.headroom();
            let bound = if task_log_sd == 0.0 && w.rate_log_sd == 0.0 {
                if w.mean_drain <= headroom {
                    0.0
                } else {
                    f64::NEG_INFINITY
                }
            } else {
                headroom.ln() - w.median_log_drain(task_log_sd)
            };
            (bound, w.rate_log_sd)
        })
        .collect()
}

fn joint_fit(bounds: &[(f64, f64)], task_log_sd: f64, rate_tilt: f64, task_tilt: f64) -> f64 {
    if task_log_sd == 0.0 {
        let mut bound = f64::INFINITY;
        for &(limit, rate_sd) in bounds {
            if rate_sd == 0.0 {
                if limit < 0.0 {
                    return 0.0;
                }
            } else {
                bound = bound.min(limit / rate_sd - rate_tilt);
            }
        }
        return normal_left(bound, 1.0);
    }

    if bounds.iter().all(|&(_, sd)| sd == bounds[0].1) {
        let rate_sd = bounds[0].1;
        let limit = bounds
            .iter()
            .map(|&(bound, _)| bound)
            .fold(f64::INFINITY, f64::min);
        return normal_left(
            limit - rate_sd * rate_tilt - task_log_sd * task_tilt,
            rate_sd.hypot(task_log_sd),
        );
    }
    let conditional_fit = |rate_z: f64| {
        let bound = bounds
            .iter()
            .map(|&(limit, rate_sd)| limit - rate_sd * (rate_z + rate_tilt))
            .fold(f64::INFINITY, f64::min);
        normal_left(bound - task_log_sd * task_tilt, task_log_sd)
    };

    // WHY: Sharing the rate quantile couples duplicate constraints without inventing
    // per-window independence. Split around sharp transitions and binding-window changes.
    let mut cuts = vec![-8.0, 8.0];
    let mut cut = |z: f64| {
        if (-8.0..8.0).contains(&z) {
            cuts.push(z);
        }
    };
    for (i, &(limit, rate_sd)) in bounds.iter().enumerate() {
        if rate_sd > 0.0 {
            let center = (limit - task_log_sd * task_tilt) / rate_sd - rate_tilt;
            let width = 8.0 * task_log_sd / rate_sd;
            cut(center - width);
            cut(center);
            cut(center + width);
        }
        for &(other, other_sd) in &bounds[..i] {
            if rate_sd != other_sd {
                cut((limit - other) / (rate_sd - other_sd) - rate_tilt);
            }
        }
    }
    cuts.sort_unstable_by(f64::total_cmp);
    cuts.dedup();
    cuts.windows(2)
        .map(|segment| integrate_fit_segment(segment, &conditional_fit))
        .sum()
}

fn integrate_fit_segment(segment: &[f64], fit: &impl Fn(f64) -> f64) -> f64 {
    const NODES: [f64; 4] = [
        0.183_434_642_495_649_8,
        0.525_532_409_916_329,
        0.796_666_477_413_626_7,
        0.960_289_856_497_536_3,
    ];
    const WEIGHTS: [f64; 4] = [
        0.362_683_783_378_362,
        0.313_706_645_877_887_3,
        0.222_381_034_453_374_5,
        0.101_228_536_290_376_3,
    ];
    let width = segment[1] - segment[0];
    let panels = (width / 2.0).ceil() as usize;
    let half = 0.5 * width / panels as f64;
    let integrand = |z| normal_pdf(z) * fit(z);
    (0..panels)
        .map(|i| {
            let middle = segment[0] + (2.0 * i as f64 + 1.0) * half;
            NODES
                .iter()
                .zip(WEIGHTS)
                .map(|(&node, weight)| {
                    weight * (integrand(middle - half * node) + integrand(middle + half * node))
                })
                .sum::<f64>()
                * half
        })
        .sum()
}

pub fn fitting_drain(
    windows: &[RatedWindow],
    task_log_sd: f64,
    window_index: usize,
) -> Option<(f64, f64)> {
    let window = windows.get(window_index)?;
    if !valid_windows(windows, task_log_sd) {
        return None;
    }
    let bounds = fit_log_bounds(windows, task_log_sd);
    let p_fit = joint_fit(&bounds, task_log_sd, 0.0, 0.0).clamp(0.0, 1.0);
    let drain_share = joint_fit(&bounds, task_log_sd, window.rate_log_sd, task_log_sd);
    Some((p_fit, window.mean_drain * drain_share.clamp(0.0, 1.0)))
}

fn expected_positive_normal(mean: f64, sd: f64) -> f64 {
    if sd == 0.0 {
        return mean.max(0.0);
    }
    let z = mean / sd;
    mean * normal_left(mean, sd) + sd * normal_pdf(z)
}

fn recovered_share(window: &RatedWindow, task_log_sd: f64) -> f64 {
    let WindowPosition {
        slack_mean,
        slack_sd,
        ..
    } = window.position;
    let sd = task_log_sd.hypot(window.rate_log_sd);
    let available = expected_positive_normal(slack_mean, slack_sd);
    let recovery_at_drain = |drain: f64| {
        if slack_sd == 0.0 {
            return drain.min(slack_mean.max(0.0));
        }
        (available - expected_positive_normal(slack_mean - drain, slack_sd)).clamp(0.0, drain)
    };
    let recovery = if sd == 0.0 {
        recovery_at_drain(window.mean_drain)
    } else {
        let log_median = window.median_log_drain(task_log_sd);
        normal_expectation(|z| recovery_at_drain((log_median + sd * z).exp().min(f64::MAX)))
    };
    (recovery / window.mean_drain).clamp(0.0, 1.0)
}

fn overflow_share(window: &RatedWindow, task_log_sd: f64) -> f64 {
    let headroom = window.position.headroom();
    let sd = task_log_sd.hypot(window.rate_log_sd);
    if sd == 0.0 {
        return (1.0 - headroom / window.mean_drain).max(0.0);
    }
    if headroom == 0.0 {
        return 1.0;
    }
    let bound = (window.median_log_drain(task_log_sd) - headroom.ln()) / sd;
    (crate::drain::normal_cdf(bound + sd)
        - headroom / window.mean_drain * crate::drain::normal_cdf(bound))
    .clamp(0.0, 1.0)
}

pub fn window_quantities(windows: &[RatedWindow], task_log_sd: f64) -> Option<WindowQuantities> {
    if !valid_windows(windows, task_log_sd) {
        return None;
    }
    let paid = windows.iter().min_by(|a, b| {
        b.position
            .duration_hours
            .total_cmp(&a.position.duration_hours)
            .then_with(|| a.position.name.cmp(&b.position.name))
    })?;
    let mut recovered = (1.0, paid);
    let mut overflow = (0.0, paid);
    for window in windows {
        let r = recovered_share(window, task_log_sd);
        let o = overflow_share(window, task_log_sd);
        if !probability(r) || !probability(o) {
            return None;
        }
        if r < recovered.0 || (r == recovered.0 && window.position.name < recovered.1.position.name)
        {
            recovered = (r, window);
        }
        if o > overflow.0 || (o == overflow.0 && window.position.name < overflow.1.position.name) {
            overflow = (o, window);
        }
    }
    let runnable = 1.0 - overflow.0;
    let recovered_share = recovered.0.min(runnable);
    let binding = if overflow.0 > 1.0 - recovered.0 {
        overflow.1
    } else {
        recovered.1
    };
    let bounds = fit_log_bounds(windows, task_log_sd);
    let p_fit = joint_fit(&bounds, task_log_sd, 0.0, 0.0).clamp(0.0, 1.0);
    Some(WindowQuantities {
        recovered_share,
        overflow_share: overflow.0,
        displaced_share: runnable - recovered_share,
        p_fit,
        paid_mean_drain: paid.mean_drain,
        binding: binding.position.clone(),
    })
}

impl BandOffer {
    fn terminal(&self) -> Option<f64> {
        match self {
            Self::Metered { dollars, .. } if nonnegative(*dollars) => Some(*dollars),
            Self::Subscription {
                quantities: q,
                dollars_per_paid_percent,
                ..
            } if nonnegative(*dollars_per_paid_percent)
                && q.binding.valid()
                && q.paid_mean_drain > 0.0
                && probability(q.p_fit)
                && [q.recovered_share, q.displaced_share, q.overflow_share]
                    .into_iter()
                    .all(probability)
                && close(
                    q.recovered_share + q.displaced_share + q.overflow_share,
                    1.0,
                ) =>
            {
                let dollars = dollars_per_paid_percent * q.paid_mean_drain;
                nonnegative(dollars).then_some(dollars)
            }
            _ => None,
        }
    }

    fn basis(&self) -> Vec<String> {
        match self {
            Self::Metered { basis, .. }
            | Self::Subscription { basis, .. }
            | Self::Unpriced { basis } => basis.clone(),
        }
    }

    fn evaluate(&self, terminal: f64, alternative: f64, reprime: Option<f64>) -> EffectiveCost {
        let mut quote = EffectiveCost {
            dollars: Some(terminal),
            recovered: 0.0,
            displaced: 0.0,
            overflow: 0.0,
            reprime: 0.0,
            hold: 0.0,
            p_fit: Some(1.0),
            binding: None,
            basis: self.basis(),
            alternative: None,
        };
        if let Self::Subscription { quantities: q, .. } = self {
            quote.recovered = -terminal * q.recovered_share;
            let opportunity_cost = alternative.max(0.0);
            quote.displaced = q.displaced_share * opportunity_cost;
            quote.overflow = q.overflow_share * opportunity_cost;
            quote.reprime = (1.0 - q.p_fit) * reprime.unwrap_or(0.0);
            if q.p_fit < 1.0 && reprime.is_none() {
                quote
                    .basis
                    .push("re-prime valuation unavailable for selected alternative".into());
            }
            let dollars = quote.recovered + quote.displaced + quote.overflow + quote.reprime;
            quote.dollars = dollars.is_finite().then_some(dollars);
            quote.p_fit = Some(q.p_fit);
            quote.binding = Some(q.binding.clone());
        }
        quote
    }

    fn linear(&self, terminal: f64, reprime: f64, positive: bool) -> (f64, f64) {
        match self {
            Self::Subscription { quantities: q, .. } => {
                let base = -terminal * q.recovered_share + (1.0 - q.p_fit) * reprime;
                let slope = if positive {
                    q.displaced_share + q.overflow_share
                } else {
                    0.0
                };
                (base, slope)
            }
            _ => (terminal, 0.0),
        }
    }

    fn unpriced(&self) -> EffectiveCost {
        let mut basis = self.basis();
        if !matches!(self, Self::Unpriced { .. }) {
            basis.push("invalid cost inputs".into());
        }
        EffectiveCost {
            dollars: None,
            recovered: 0.0,
            displaced: 0.0,
            overflow: 0.0,
            reprime: 0.0,
            hold: 0.0,
            p_fit: None,
            binding: None,
            basis,
            alternative: None,
        }
    }
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() <= 1e-10 * (1.0 + a.abs().max(b.abs()))
}

fn cheapest_pair(values: &[Option<f64>]) -> [Option<usize>; 2] {
    let mut first = None;
    let mut second = None;
    for (i, value) in values.iter().enumerate() {
        if let Some(value) = value {
            let precedes = |index: usize| *value < values[index].unwrap();
            if first.is_none_or(precedes) {
                second = first;
                first = Some(i);
            } else if second.is_none_or(precedes) {
                second = Some(i);
            }
        }
    }
    [first, second]
}

fn step(
    offers: &[BandOffer],
    reprime: impl Fn(usize, usize) -> Option<f64> + Copy,
    terminals: &[Option<f64>],
    values: &[Option<f64>],
) -> Vec<EffectiveCost> {
    let [first, second] = cheapest_pair(values);
    offers
        .iter()
        .enumerate()
        .map(|(i, offer)| {
            let Some(terminal) = terminals[i] else {
                return offer.unpriced();
            };
            if matches!(offer, BandOffer::Metered { .. }) {
                return offer.evaluate(terminal, terminal, Some(0.0));
            }
            let target = if first == Some(i) { second } else { first };
            let mut cost = offer.evaluate(
                terminal,
                target.and_then(|j| values[j]).unwrap_or(terminal),
                reprime(i, target.unwrap_or(i)),
            );
            cost.alternative = target;
            if target.is_none() {
                cost.basis.push("alternative: own reset valuation".into());
            }
            cost
        })
        .collect()
}

fn consistent(
    offers: &[BandOffer],
    reprime: impl Fn(usize, usize) -> Option<f64> + Copy,
    terminals: &[Option<f64>],
    quotes: &[EffectiveCost],
    values: &[Option<f64>],
) -> bool {
    if values
        .iter()
        .zip(terminals)
        .any(|(value, terminal)| terminal.is_some() && value.is_none())
    {
        return false;
    }

    if let [Some(i), Some(j)] = cheapest_pair(values) {
        let (x, y) = (values[i].unwrap(), values[j].unwrap());
        let (_, b) = offers[i].linear(
            terminals[i].unwrap(),
            reprime(i, j).unwrap_or(0.0),
            y >= 0.0,
        );
        let (_, d) = offers[j].linear(
            terminals[j].unwrap(),
            reprime(j, i).unwrap_or(0.0),
            x >= 0.0,
        );
        if (1.0 - b * d).abs() < 1e-10 {
            return false;
        }
    }
    step(offers, reprime, terminals, values)
        .iter()
        .zip(quotes)
        .all(|(next, quote)| {
            next.alternative == quote.alternative
                && match (next.dollars, quote.dollars) {
                    (Some(a), Some(b)) => close(a, b),
                    (None, None) => true,
                    _ => false,
                }
        })
}

fn linear_pair(
    offers: &[BandOffer],
    reprime: impl Fn(usize, usize) -> Option<f64> + Copy,
    terminals: &[Option<f64>],
    i: usize,
    j: usize,
    i_positive: bool,
    j_positive: bool,
) -> Option<Vec<EffectiveCost>> {
    let (ti, tj) = (terminals[i]?, terminals[j]?);
    let (a, b) = offers[i].linear(ti, reprime(i, j).unwrap_or(0.0), j_positive);
    let (c, d) = offers[j].linear(tj, reprime(j, i).unwrap_or(0.0), i_positive);
    let determinant = 1.0 - b * d;
    if determinant.abs() < 1e-10 {
        return None;
    }
    let x = (a + b * c) / determinant;
    let y = (c + d * a) / determinant;
    if !x.is_finite()
        || !y.is_finite()
        || (i_positive && x < 0.0)
        || (!i_positive && x > 0.0)
        || (j_positive && y < 0.0)
        || (!j_positive && y > 0.0)
    {
        return None;
    }
    let (first, second) = if x < y || (x == y && i < j) {
        ((i, x), (j, y))
    } else {
        ((j, y), (i, x))
    };
    let quotes: Vec<_> = offers
        .iter()
        .enumerate()
        .map(|(k, offer)| {
            let Some(terminal) = terminals[k] else {
                return offer.unpriced();
            };
            let (target, alternative) = if k == first.0 { second } else { first };
            let mut cost = offer.evaluate(terminal, alternative, reprime(k, target));
            if matches!(offer, BandOffer::Subscription { .. }) {
                cost.alternative = Some(target);
            }
            cost
        })
        .collect();
    let values = quotes.iter().map(|quote| quote.dollars).collect::<Vec<_>>();
    (cheapest_pair(&values) == [Some(first.0), Some(second.0)]
        && consistent(offers, reprime, terminals, &quotes, &values))
    .then_some(quotes)
}

pub fn solve_band(
    offers: &[BandOffer],
    cache_write_dollars: &[Vec<Option<f64>>],
) -> Vec<EffectiveCost> {
    if !cache_write_dollars.is_empty()
        && (cache_write_dollars.len() != offers.len()
            || cache_write_dollars.iter().any(|row| {
                row.len() != offers.len()
                    || row.iter().flatten().any(|&dollars| !nonnegative(dollars))
            }))
    {
        return offers
            .iter()
            .map(|offer| {
                let mut cost = offer.unpriced();
                cost.basis
                    .push("invalid origin/target cache-write valuations".into());
                cost
            })
            .collect();
    }
    let reprime = |origin: usize, target: usize| {
        if cache_write_dollars.is_empty() {
            Some(0.0)
        } else {
            cache_write_dollars[origin][target]
        }
    };
    let terminals: Vec<_> = offers.iter().map(BandOffer::terminal).collect();
    let metered_seed = offers
        .iter()
        .zip(&terminals)
        .enumerate()
        .filter_map(|(i, (offer, terminal))| {
            matches!(offer, BandOffer::Metered { .. }).then_some((i, (*terminal)?))
        })
        .min_by(|a, b| a.1.total_cmp(&b.1));
    let seeds: Vec<_> = terminals
        .iter()
        .map(|terminal| terminal.map(|t| metered_seed.map_or(t, |(_, dollars)| dollars)))
        .collect();
    let seeds: Vec<_> = offers
        .iter()
        .zip(&terminals)
        .zip(seeds)
        .map(|((offer, terminal), seed)| {
            if matches!(offer, BandOffer::Metered { .. }) {
                *terminal
            } else {
                seed
            }
        })
        .collect();
    let mut quotes = step(offers, reprime, &terminals, &seeds);
    for _ in 0..64 {
        let values = quotes.iter().map(|quote| quote.dollars).collect::<Vec<_>>();
        if consistent(offers, reprime, &terminals, &quotes, &values) {
            return quotes;
        }
        quotes = step(offers, reprime, &terminals, &values);
    }
    for i in 0..offers.len() {
        for j in 0..i {
            for (x, y) in [(false, false), (false, true), (true, false), (true, true)] {
                if let Some(quotes) = linear_pair(offers, reprime, &terminals, i, j, x, y) {
                    return quotes;
                }
            }
        }
    }
    offers
        .iter()
        .zip(terminals)
        .enumerate()
        .map(|(i, (offer, terminal))| {
            let Some(terminal) = terminal else {
                return offer.unpriced();
            };
            let mut cost = offer.evaluate(terminal, terminal, Some(0.0));
            if let BandOffer::Subscription { quantities, .. } = offer {
                let (target, valuation) = metered_seed.unwrap_or((i, terminal));
                let terminal_cache_write = reprime(i, target);
                let terminal_reprime =
                    (1.0 - quantities.p_fit) * terminal_cache_write.unwrap_or(0.0);
                if quantities.p_fit < 1.0 && terminal_cache_write.is_none() {
                    cost.basis
                        .push("re-prime valuation unavailable for terminal alternative".into());
                }
                let dollars = valuation + terminal_reprime;
                cost.dollars = dollars.is_finite().then_some(dollars);
                cost.recovered = 0.0;
                cost.displaced = 0.0;
                cost.overflow = 0.0;
                cost.reprime = terminal_reprime;
                cost.p_fit = Some(quantities.p_fit);
                cost.basis.push(
                    if metered_seed.is_some() {
                        "solver fallback: terminal metered valuation"
                    } else {
                        "solver fallback: terminal reset valuation"
                    }
                    .into(),
                );
            }
            cost
        })
        .collect()
}

#[cfg(test)]
mod signed_tests;

#[derive(Debug, Clone, PartialEq)]
pub struct Shortfall {
    pub reason: String,
    pub supply: bool,
    pub resets_at: Option<i64>,
    pub reset_account: Option<String>,
}

impl fmt::Display for Shortfall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct CapacityRefusal {
    pub subject: String,
    pub reason: String,
    pub retry_at: Option<i64>,
    pub retry_account: Option<String>,
}

impl fmt::Display for CapacityRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

impl CapacityRefusal {
    pub fn of(
        subject: impl Into<String>,
        reason: impl Into<String>,
        shortfall: &Shortfall,
    ) -> Self {
        Self {
            subject: subject.into(),
            reason: reason.into(),
            retry_at: shortfall.resets_at,
            retry_account: shortfall.reset_account.clone(),
        }
    }
}
