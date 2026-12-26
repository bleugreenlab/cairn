use std::collections::BTreeMap;

use super::{Components, Rates};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizeBasis {
    RoleFamily,
    FamilyPooled,
    RoleTokens,
    PooledTokens,
}

impl SizeBasis {
    pub fn label(self) -> &'static str {
        match self {
            Self::RoleFamily => "role and model family",
            Self::FamilyPooled => "pooled across roles in this family",
            Self::RoleTokens => "role tokens at this model's rates",
            Self::PooledTokens => "pooled tokens at this model's rates",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContextBasis {
    EventMedian,
    HourlyMeanProxy,
}

impl ContextBasis {
    pub fn label(self) -> &'static str {
        match self {
            Self::EventMedian => "median per request",
            Self::HourlyMeanProxy => "weighted hourly per-request proxy",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct SizeEstimate {
    pub log_mean: f64,
    pub log_sd: f64,
    pub mean_tokens: Components,
    pub context_tokens: Option<f64>,
    pub basis: SizeBasis,
    pub context_basis: Option<ContextBasis>,
    pub samples: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SizeSample {
    pub role: Option<String>,
    pub family: Option<String>,
    pub tokens: Components,
    pub list_usd: f64,
}

#[derive(Clone, Copy, Debug, Default)]
struct Moments {
    n: usize,
    mean: f64,
    ss: f64,
}

impl Moments {
    fn add(&mut self, value: f64) {
        self.n += 1;
        let delta = value - self.mean;
        self.mean += delta / self.n as f64;
        self.ss += delta * (value - self.mean);
    }

    fn variance(self) -> f64 {
        self.ss.max(0.0) / self.n.saturating_sub(1).max(1) as f64
    }
}

#[derive(Clone, Debug, Default)]
pub struct TaskSizes {
    fitted: BTreeMap<(Option<String>, String), SizeEstimate>,
    tokens: BTreeMap<Option<String>, Vec<Components>>,
    context: BTreeMap<(Option<String>, Option<String>), (f64, ContextBasis)>,
    fallback_variance: f64,
}

impl TaskSizes {
    pub fn fit(
        samples: &[SizeSample],
        context: BTreeMap<(Option<String>, Option<String>), (f64, ContextBasis)>,
    ) -> Self {
        let mut fit = Self {
            context,
            ..Self::default()
        };
        let mut families = BTreeMap::<&str, Vec<&SizeSample>>::new();
        for sample in samples {
            if sample.family.is_none() && sample.tokens.total() > 0.0 {
                fit.tokens.entry(None).or_default().push(sample.tokens);
                if sample.role.is_some() {
                    fit.tokens
                        .entry(sample.role.clone())
                        .or_default()
                        .push(sample.tokens);
                }
            }
            if let Some(family) = sample.family.as_deref() {
                if sample.list_usd.is_finite() && sample.list_usd > 0.0 {
                    families.entry(family).or_default().push(sample);
                }
            }
        }
        let mut family_stats = BTreeMap::new();
        for (family, members) in families {
            let mut pooled = Moments::default();
            let mut roles = BTreeMap::<Option<String>, (Moments, Components)>::new();
            let mut tokens = Components::default();
            for member in members {
                let log_usd = member.list_usd.ln();
                pooled.add(log_usd);
                tokens.add(&member.tokens);
                let (moments, role_tokens) = roles.entry(member.role.clone()).or_default();
                moments.add(log_usd);
                role_tokens.add(&member.tokens);
            }
            family_stats.insert(family, (pooled, tokens, roles));
        }
        let (ss, df) = family_stats
            .values()
            .fold((0.0, 0usize), |(ss, df), (m, _, _)| {
                (ss + m.ss, df + m.n.saturating_sub(1))
            });
        fit.fallback_variance = ss.max(0.0) / df.max(1) as f64;
        for (family, (pooled, tokens, roles)) in family_stats {
            let pooled_variance = if pooled.n > 1 {
                pooled.variance()
            } else {
                fit.fallback_variance
            };
            fit.fitted.insert(
                (None, family.into()),
                size(pooled, pooled_variance, tokens, SizeBasis::FamilyPooled),
            );
            let groups = roles.len();
            let within_df = pooled.n - groups;
            let within = if within_df > 0 {
                roles.values().map(|(m, _)| m.ss).sum::<f64>().max(0.0) / within_df as f64
            } else {
                fit.fallback_variance
            };
            let between = if groups > 1 {
                let squares = roles
                    .values()
                    .map(|(m, _)| (m.n as f64).powi(2))
                    .sum::<f64>();
                let n = pooled.n as f64;
                let weight = (n - squares / n) / (groups - 1) as f64;
                let mean_square = roles
                    .values()
                    .map(|(m, _)| m.n as f64 * (m.mean - pooled.mean).powi(2))
                    .sum::<f64>()
                    / (groups - 1) as f64;
                ((mean_square - within) / weight).max(0.0)
            } else {
                0.0
            };
            for (role, (mut cell, role_tokens)) in roles {
                if role.is_none() {
                    continue;
                }
                let noise = within / cell.n as f64;
                let gain = if between + noise > 0.0 {
                    between / (between + noise)
                } else {
                    1.0
                };
                cell.mean = pooled.mean + gain * (cell.mean - pooled.mean);
                let variance = if cell.n > 1 {
                    gain * cell.variance() + (1.0 - gain) * within
                } else {
                    within
                };
                fit.fitted.insert(
                    (role, family.into()),
                    size(
                        cell,
                        variance + gain * noise,
                        role_tokens,
                        SizeBasis::RoleFamily,
                    ),
                );
            }
        }
        fit
    }

    pub fn estimate(&self, role: Option<&str>, family: &str, rates: Rates) -> Option<SizeEstimate> {
        let role = role.map(str::to_owned);
        let family = family.to_owned();
        let mut estimate = self
            .fitted
            .get(&(role.clone(), family.clone()))
            .or_else(|| self.fitted.get(&(None, family.clone())))
            .copied()
            .or_else(|| self.reprice(role.as_ref(), rates))?;
        let context = self
            .context
            .get(&(role.clone(), Some(family.clone())))
            .or_else(|| self.context.get(&(None, Some(family))))
            .or_else(|| self.context.get(&(role, None)))
            .or_else(|| self.context.get(&(None, None)));
        if let Some(&(tokens, basis)) = context {
            estimate.context_tokens = Some(tokens);
            estimate.context_basis = Some(basis);
        }
        Some(estimate)
    }

    fn reprice(&self, role: Option<&String>, rates: Rates) -> Option<SizeEstimate> {
        let (samples, basis) = match role.and_then(|role| self.tokens.get(&Some(role.clone()))) {
            Some(samples) => (samples, SizeBasis::RoleTokens),
            None => (self.tokens.get(&None)?, SizeBasis::PooledTokens),
        };
        let mut moments = Moments::default();
        let mut tokens = Components::default();
        for sample in samples {
            let usd = rates.cost(sample);
            if usd.is_finite() && usd > 0.0 {
                moments.add(usd.ln());
                tokens.add(sample);
            }
        }
        (moments.n > 0).then(|| {
            size(
                moments,
                if moments.n > 1 {
                    moments.variance()
                } else {
                    self.fallback_variance
                },
                tokens,
                basis,
            )
        })
    }
}

fn size(moments: Moments, variance: f64, tokens: Components, basis: SizeBasis) -> SizeEstimate {
    SizeEstimate {
        log_mean: moments.mean,
        log_sd: variance.sqrt(),
        mean_tokens: tokens.scaled(1.0 / moments.n as f64),
        context_tokens: None,
        basis,
        context_basis: None,
        samples: moments.n,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_sparse_role_shrinks_and_an_unseen_family_reprices_the_roles_samples() {
        let mut samples: Vec<_> = (1..=9)
            .map(|v| SizeSample {
                role: Some("common".into()),
                family: Some("opus".into()),
                tokens: Components {
                    output: 1e6,
                    ..Default::default()
                },
                list_usd: v as f64,
            })
            .collect();
        samples.push(SizeSample {
            role: Some("sparse".into()),
            list_usd: 30.0,
            ..samples[0].clone()
        });
        samples.extend(
            samples
                .clone()
                .into_iter()
                .map(|s| SizeSample { family: None, ..s }),
        );
        let fit = TaskSizes::fit(&samples, BTreeMap::new());
        let rates = Rates {
            output: 2.0,
            ..Default::default()
        };
        let pooled = fit.estimate(None, "opus", rates).unwrap();
        let rare = fit.estimate(Some("sparse"), "opus", rates).unwrap();
        assert_eq!(pooled.basis, SizeBasis::FamilyPooled);
        assert_eq!(rare.basis, SizeBasis::RoleFamily);
        assert!(rare.log_mean >= pooled.log_mean && rare.log_mean < 30.0_f64.ln());
        let unseen = fit.estimate(Some("sparse"), "unseen", rates).unwrap();
        assert_eq!(unseen.basis, SizeBasis::RoleTokens);
        assert_eq!(unseen.log_mean, 2.0_f64.ln());
    }
}
