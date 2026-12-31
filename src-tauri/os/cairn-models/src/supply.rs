use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use cairn_credentials::{
    ProviderAccount, ProviderAuth, ProviderMetadata, RoutedAvailability, RoutedProvider, SecretRef,
};
use cairn_models_types::catalog::{ModelPricing, ProviderCategory, OPENCODE_BACKEND_KEY};
use cairn_models_types::drain::{
    dollars_per_percent, family_of, AccountRef, DrainFit, Rates, SizeEstimate, TaskSizes,
    ROUNDING_VARIANCE, Z90,
};
use cairn_models_types::provider_id::ApiProvider;
use cairn_models_types::subscription::{plan_price, SubscriptionProvider};
use cairn_models_types::supply::{
    fitting_drain, solve_band, window_quantities, BandOffer, EffectiveCost, RatedWindow, Shortfall,
    WindowPosition,
};
use cairn_models_types::usage::{
    agent_account_name, model_scope_matches, BillingUnit, Charge, ProviderUsageWindow,
};
use serde::{Deserialize, Serialize};

use crate::interface::CatalogProvider;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SupplyAccount {
    pub id: String,
    pub label: String,
}

pub type ProviderWindows<'a> = &'a dyn Fn(&str) -> Option<(Vec<ProviderUsageWindow>, i64)>;

#[derive(Debug, Clone)]
pub struct SupplyModel {
    pub drain: Arc<DrainFit>,
    pub sizes: TaskSizes,
}

#[derive(Clone, Copy)]
pub struct BandCandidate<'a> {
    pub provider: &'a CatalogProvider,
    pub model: &'a str,
    pub provider_order: usize,
}

pub struct CommittedAssignment {
    pub account_id: String,
    pub model: String,
    pub role: Option<String>,
    pub assigned_at: i64,
}

pub struct WaitingDemand<'a> {
    pub project_id: Option<&'a str>,
    pub role: Option<&'a str>,
    pub pinned_account_id: Option<&'a str>,
    pub bands: &'a [Vec<BandCandidate<'a>>],
}

pub struct SupplyInputs<'a> {
    pub store: Option<&'a ProviderMetadata>,
    pub project_id: Option<&'a str>,
    pub role: Option<&'a str>,
    pub model: Option<&'a SupplyModel>,
    pub committed: &'a [CommittedAssignment],
    pub waiting: Option<&'a [WaitingDemand<'a>]>,
    pub waiting_incomplete: bool,
    pub assignments_incomplete: bool,
    pub provider_windows: ProviderWindows<'a>,
    pub subscription_rates: &'a dyn Fn(&str) -> Option<Rates>,
    pub now: i64,
}

#[derive(Debug, Clone)]
pub struct Supply {
    pub cost: EffectiveCost,
    pub account: Option<SupplyAccount>,
    pub other_accounts: Vec<(SupplyAccount, EffectiveCost)>,
    pub task: Option<SizeEstimate>,
}

#[derive(Debug, Clone)]
pub struct RankedSupply {
    pub index: usize,
    pub supply: Result<Supply, Shortfall>,
}

enum Eligible<'a> {
    Metered(Option<&'a ProviderAccount<SecretRef>>),
    Subscription(
        Option<&'a ProviderAccount<SecretRef>>,
        Vec<ProviderUsageWindow>,
        Option<i64>,
    ),
}

impl Eligible<'_> {
    fn account(&self) -> Option<&ProviderAccount<SecretRef>> {
        match self {
            Self::Metered(account) | Self::Subscription(account, _, _) => *account,
        }
    }
}

fn shortfall(reason: String, supply: bool) -> Shortfall {
    Shortfall {
        reason,
        supply,
        resets_at: None,
        reset_account: None,
    }
}

fn eligible<'a>(
    candidate: BandCandidate<'_>,
    inputs: &SupplyInputs<'a>,
    explicit: Option<&str>,
    excluded: Option<&str>,
) -> Result<Vec<Eligible<'a>>, Shortfall> {
    let key = candidate.provider.descriptor.key.as_ref();
    let name = candidate.provider.descriptor.display_name.as_ref();
    let model = candidate.model;
    if let Some(routed) = RoutedProvider::for_backend(key) {
        if let Some(store) = inputs.store {
            let explicit =
                explicit.or_else(|| store.routed_project_override(routed, inputs.project_id));
            let accounts = store.eligible_routed_accounts(
                routed,
                inputs.project_id,
                explicit,
                excluded,
                Some(model),
                inputs.now,
            );
            if !accounts.is_empty() {
                return Ok(accounts
                    .into_iter()
                    .map(|account| {
                        if matches!(account.auth, ProviderAuth::ApiKey { .. }) {
                            Eligible::Metered(Some(account))
                        } else {
                            let (windows, captured_at) = account.health.as_ref().map_or_else(
                                || (Vec::new(), None),
                                |health| {
                                    (
                                        health.windows.clone(),
                                        Some(
                                            health
                                                .windows_captured_at
                                                .unwrap_or(health.captured_at),
                                        ),
                                    )
                                },
                            );
                            Eligible::Subscription(Some(account), windows, captured_at)
                        }
                    })
                    .collect());
            }
            if let Some(account) = explicit
                .is_none()
                .then(|| {
                    store.eligible_routed_api_key_fallback(
                        routed,
                        inputs.project_id,
                        excluded,
                        Some(model),
                        inputs.now,
                    )
                })
                .flatten()
            {
                return Ok(vec![Eligible::Metered(Some(account))]);
            }
            if explicit.is_none() && !store.routes_any(routed, inputs.project_id) {
                return Err(shortfall(format!("no {name} account is signed in"), false));
            }
            let diagnostics = store.routed_account_diagnostics(
                routed,
                inputs.project_id,
                explicit,
                excluded,
                Some(model),
                inputs.now,
            );
            let supply = diagnostics.iter().any(|account| {
                account
                    .cause
                    .is_some_and(cairn_credentials::RejectionCause::is_supply)
            });
            let reasons: Vec<_> = diagnostics
                .into_iter()
                .filter_map(|account| {
                    account
                        .rejection
                        .map(|why| format!("{}: {why}", account.account_id))
                })
                .collect();
            let mut reason = format!("every {name} account is blocked or out of usage for {model}");
            if !reasons.is_empty() {
                reason.push_str(&format!(" ({})", reasons.join("; ")));
            }
            let mut refusal = shortfall(reason, supply);
            let availability = store.routed_availability_excluding(
                routed,
                inputs.project_id,
                explicit,
                excluded,
                Some(model),
                inputs.now,
            );
            if let RoutedAvailability::At(at, account) = availability {
                refusal.resets_at = Some(at);
                refusal.reset_account = Some(account);
            }
            return Err(refusal);
        }
        if routed == RoutedProvider::Agy {
            return Err(shortfall(format!("no {name} account is signed in"), false));
        }
    }

    let shared_subscription = if key == OPENCODE_BACKEND_KEY {
        inputs.store.and_then(|store| {
            store
                .accounts_for_provider(ApiProvider::OpenCode, None)
                .into_iter()
                .find(|account| account.serves_backend(key))
        })
    } else {
        None
    };
    if let Some((windows, captured_at)) = (inputs.provider_windows)(key) {
        let mut exhausted = windows
            .iter()
            .filter(|window| {
                window.is_live_at(captured_at, inputs.now)
                    && window.matches_model(Some(model))
                    && window.remaining_percent <= 0.0
            })
            .peekable();
        if exhausted.peek().is_some() {
            let mut refusal = shortfall(format!("{name} is out of usage for {model}"), true);
            refusal.resets_at = exhausted
                .map(|window| window.resets_at)
                .try_fold(0, |latest, reset| reset.map(|reset| latest.max(reset)));
            return Err(refusal);
        }
        return Ok(vec![Eligible::Subscription(
            shared_subscription,
            windows,
            Some(captured_at),
        )]);
    }

    if shared_subscription.is_some()
        || key == OPENCODE_BACKEND_KEY
        || (candidate.provider.descriptor.category == ProviderCategory::Subscription
            && candidate.provider.pricing(model).is_none())
    {
        return Ok(vec![Eligible::Subscription(
            shared_subscription,
            Vec::new(),
            None,
        )]);
    }
    Ok(vec![Eligible::Metered(None)])
}

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
struct WindowKey {
    backend: String,
    account: String,
    window: String,
}

struct Prepared {
    account: Option<SupplyAccount>,
    task: Option<SizeEstimate>,
    windows: Vec<(WindowKey, RatedWindow)>,
    offer: BandOffer,
    monthly_usd: Option<f64>,
    paid_window_minutes: Option<i64>,
    cache_write_per_mtok: Option<f64>,
}

fn valid_price(value: f64) -> bool {
    value.is_finite() && value >= 0.0
}

fn catalog_token_rate(pricing: &ModelPricing, charge: Charge) -> Option<f64> {
    pricing
        .usd_per(charge, None, BillingUnit::Tokens)
        .and_then(|usd| usd.parse::<f64>().ok())
        .map(|usd| usd * 1_000_000.0)
        .filter(|usd| valid_price(*usd))
}

fn metered_rates(pricing: &ModelPricing, basis: &mut Vec<String>) -> Option<Rates> {
    let price = |charge| catalog_token_rate(pricing, charge);
    let input = price(Charge::Input)?;
    let output = price(Charge::Output)?;
    let cache_read = price(Charge::CacheRead);
    let cache_write = price(Charge::CacheWrite);
    if cache_read.is_none() || cache_write.is_none() {
        basis.push("metered: missing cache price uses input price".into());
    }
    Some(Rates {
        input,
        output,
        cache_read: cache_read.unwrap_or(input),
        cache_write: cache_write.unwrap_or(input),
    })
}

fn plan_for(
    backend: &str,
    store: Option<&ProviderMetadata>,
    account: Option<&ProviderAccount<SecretRef>>,
    drain: Option<&DrainFit>,
    basis: &mut Vec<String>,
) -> (Option<String>, Option<f64>) {
    if let Some(plan) = store
        .zip(account)
        .and_then(|(store, account)| store.account_plan(account))
    {
        if plan.key.is_some() {
            return (plan.key, plan.monthly_usd);
        }
        if let Some((key, price)) = plan
            .options
            .into_iter()
            .filter_map(|option| Some((option.key, option.monthly_usd?)))
            .min_by(|(left_key, left), (right_key, right)| {
                left.total_cmp(right).then_with(|| left_key.cmp(right_key))
            })
        {
            basis.push(format!(
                "plan unresolved: conservative admitted price ({key})"
            ));
            return (Some(key), Some(price));
        }
    }
    let key = account.and_then(|account| drain?.plan_of(&account.id)?.plan.clone());
    let price = key.as_deref().and_then(|key| {
        plan_price(SubscriptionProvider::for_backend(backend)?, key)?.monthly_usd()
    });
    if price.is_none() {
        basis.push("plan unresolved: no supported price".into());
    }
    (key, price)
}

fn estimate(
    inputs: &SupplyInputs<'_>,
    role: Option<&str>,
    model: &str,
    rates: Rates,
) -> Option<SizeEstimate> {
    let family = family_of(model);
    inputs
        .model?
        .sizes
        .estimate(role, family.as_deref().unwrap_or(model), rates)
}

fn task_mean(size: &SizeEstimate) -> f64 {
    (size.log_mean + size.log_sd.powi(2) / 2.0).exp()
}

struct WindowSpec {
    id: Option<String>,
    name: String,
    scope_target: Option<String>,
    duration_mins: Option<i64>,
    reading: Option<(f64, i64)>,
    resets_at: Option<i64>,
}

fn specs(
    windows: Vec<ProviderUsageWindow>,
    captured_at: Option<i64>,
    model: &str,
) -> Vec<WindowSpec> {
    windows
        .into_iter()
        .filter(|window| window.matches_model(Some(model)))
        .map(|window| {
            let duration_mins = window
                .window_duration_mins
                .filter(|&minutes| minutes > 0)
                .map(i64::from);
            WindowSpec {
                name: window.family_name(),
                id: Some(window.id),
                scope_target: window.scope_target,
                duration_mins,
                reading: captured_at.map(|at| (window.remaining_percent, at)),
                resets_at: window.resets_at,
            }
        })
        .collect()
}

fn projected_reading(spec: &WindowSpec, now: i64) -> Option<(f64, i64, Option<i64>, bool)> {
    let (remaining, captured_at) = spec.reading?;
    if captured_at > now || !remaining.is_finite() {
        return None;
    }
    if let Some(reset) = spec.resets_at.filter(|&reset| reset <= now) {
        let span = spec.duration_mins?.checked_mul(60)?;
        let latest = now.checked_sub(now.checked_sub(reset)?.rem_euclid(span))?;
        return Some((100.0, latest, latest.checked_add(span), true));
    }
    if spec.resets_at.is_none() && spec.id.as_deref() == Some("claude") && now - captured_at >= 300
    {
        return None;
    }
    Some((
        remaining.clamp(0.0, 100.0),
        captured_at,
        spec.resets_at,
        false,
    ))
}

fn committed_drain(
    inputs: &SupplyInputs<'_>,
    account: &AccountRef<'_>,
    window: &WindowSpec,
    since: i64,
) -> (f64, usize) {
    let Some(fit) = inputs.model else {
        return (0.0, 0);
    };
    let mut missing = 0;
    let mut drain = 0.0;
    for assignment in inputs.committed.iter().filter(|assignment| {
        assignment.account_id == account.id
            && (since..=inputs.now).contains(&assignment.assigned_at)
            && window
                .scope_target
                .as_deref()
                .is_none_or(|target| model_scope_matches(target, &assignment.model))
    }) {
        let estimate_drain = || {
            let rate = fit.drain.rate(account, &window.name, &assignment.model)?;
            let prices = (inputs.subscription_rates)(&assignment.model)?;
            let size = estimate(
                inputs,
                assignment.role.as_deref(),
                &assignment.model,
                prices,
            )?;
            Some(rate.percent_per_usd.value * task_mean(&size))
        };
        if let Some(percent) = estimate_drain().filter(|percent| valid_price(*percent)) {
            drain += percent;
        } else {
            missing += 1;
        }
    }
    (drain, missing)
}

fn rated_window(
    inputs: &SupplyInputs<'_>,
    account: &AccountRef<'_>,
    spec: &WindowSpec,
    model: &str,
    task: &SizeEstimate,
    account_created_at: Option<i64>,
    basis: &mut Vec<String>,
) -> Option<(WindowKey, RatedWindow)> {
    let fit = &inputs.model?.drain;
    let rate = fit.rate(account, &spec.name, model)?;
    let k = rate.percent_per_usd;
    let mean_drain = k.value * task_mean(task);
    if !(mean_drain.is_finite() && mean_drain > 0.0) {
        return None;
    }
    basis.push(format!(
        "{} drain: {} (n={})",
        spec.name,
        rate.support.label(),
        rate.instances
    ));
    let rate_log_sd = if k.low > 0.0 && k.high >= k.low {
        (k.high.ln() - k.low.ln()) / (2.0 * Z90)
    } else {
        basis.push(format!("{} drain: log uncertainty unavailable", spec.name));
        0.0
    };
    let duration = spec.duration_mins.unwrap_or(rate.duration_mins);
    let prior = || {
        account
            .plan
            .and_then(|plan| fit.completed_slack(account.provider, plan, spec.id.as_deref()?))
    };
    let mut position = WindowPosition {
        name: spec.name.clone(),
        duration_hours: duration as f64 / 60.0,
        remaining_percent: 0.0,
        committed_percent: 0.0,
        queued_percent: 0.0,
        hours_to_reset: None,
        captured_at: None,
        resets_at: None,
        slack_mean: 0.0,
        slack_sd: 0.0,
    };
    if let Some((remaining, since, reset, rolled)) = projected_reading(spec, inputs.now) {
        let (committed, missing) = committed_drain(inputs, account, spec, since);
        if missing != 0 {
            basis.push(format!(
                "{}: {missing} committed assignments without a drain estimate",
                spec.name
            ));
        }
        position.remaining_percent = remaining;
        position.committed_percent = committed;
        position.captured_at = spec.reading.map(|(_, captured_at)| captured_at);
        position.resets_at = reset;
        position.hours_to_reset = reset.map(|at| (at - inputs.now) as f64 / 3600.0);
        let available = remaining - committed;
        if rolled {
            basis.push(format!(
                "{}: reset since last reading, assumed fresh",
                spec.name
            ));
        }
        match position.hours_to_reset.and_then(|hours| {
            Some((
                hours,
                fit.burn(
                    account.id,
                    account.provider,
                    account.plan,
                    spec.id.as_deref()?,
                )?,
            ))
        }) {
            Some((hours, burn)) => {
                position.slack_mean = available - hours * burn.per_hour.value;
                position.slack_sd =
                    (hours * burn.sd_per_sqrt_hour.powi(2) + ROUNDING_VARIANCE).sqrt();
                basis.push(format!(
                    "{} burn: {:?} (n={})",
                    spec.name, burn.basis, burn.instances
                ));
            }
            None => {
                let (mean, sd) = prior().map_or((0.0, 0.0), |prior| (prior.mean, prior.sd));
                position.slack_mean = (mean - committed).min(available);
                position.slack_sd = sd;
                basis.push(format!(
                    "{}: burn or reset unavailable; {}",
                    spec.name,
                    if prior().is_some() {
                        "completed-window slack prior"
                    } else {
                        "no projected slack credit"
                    }
                ));
            }
        }
    } else {
        if let Some((_, captured_at)) = spec.reading {
            position.captured_at = Some(captured_at);
            basis.push(format!(
                "{}: no usable position from the last reading",
                spec.name
            ));
        }
        let (mean, sd) = match prior() {
            Some(prior) => {
                basis.push(format!(
                    "{} unmeasured: plan prior (n={})",
                    spec.name, prior.instances
                ));
                (prior.mean, prior.sd)
            }
            None => {
                basis.push(format!("{} unmeasured: uniform 0–100 prior", spec.name));
                (50.0, 100.0 / 12_f64.sqrt())
            }
        };
        let since = spec
            .reading
            .map(|(_, at)| at)
            .or(account_created_at)
            .unwrap_or(inputs.now)
            .max(inputs.now.saturating_sub(duration.saturating_mul(60)));
        let (committed, missing) = committed_drain(inputs, account, spec, since);
        if missing != 0 {
            basis.push(format!(
                "{}: {missing} committed assignments without a drain estimate",
                spec.name
            ));
        }
        position.remaining_percent = mean;
        position.committed_percent = committed;
        position.slack_mean = mean - committed;
        position.slack_sd = sd;
    }
    Some((
        WindowKey {
            backend: account.provider.into(),
            account: account.id.into(),
            window: spec.id.clone().unwrap_or_else(|| spec.name.clone()),
        },
        RatedWindow {
            position,
            mean_drain,
            rate_log_sd,
        },
    ))
}

fn prepare(
    candidate: BandCandidate<'_>,
    eligible: Eligible<'_>,
    inputs: &SupplyInputs<'_>,
) -> Prepared {
    let model = candidate.model;
    let backend = candidate.provider.descriptor.key.as_ref();
    let account = eligible.account();
    let account_label = account.map(|account| SupplyAccount {
        id: account.id.clone(),
        label: agent_account_name(&account.id, &account.label).to_owned(),
    });
    let mut basis = Vec::new();
    let is_metered = matches!(eligible, Eligible::Metered(_));
    let rates = if is_metered {
        candidate
            .provider
            .pricing(model)
            .and_then(|pricing| metered_rates(pricing, &mut basis))
    } else {
        (inputs.subscription_rates)(model)
    };
    let task = rates.and_then(|rates| estimate(inputs, inputs.role, model, rates));
    if let Some(task) = &task {
        basis.push(format!("size: {} (n={})", task.basis.label(), task.samples));
        basis.push(format!(
            "cache context: {}",
            task.context_basis
                .map_or("unavailable", |basis| basis.label())
        ));
    } else {
        basis.push(
            if rates.is_some() {
                "task size unavailable"
            } else {
                "model token rates unavailable"
            }
            .into(),
        );
    }
    let cache_write_per_mtok = if is_metered {
        candidate
            .provider
            .pricing(model)
            .and_then(|pricing| catalog_token_rate(pricing, Charge::CacheWrite))
    } else {
        rates
            .map(|rates| rates.cache_write)
            .filter(|rate| valid_price(*rate))
    };

    let mut prepared = Prepared {
        account: account_label,
        task,
        windows: Vec::new(),
        offer: BandOffer::Unpriced { basis: Vec::new() },
        monthly_usd: None,
        paid_window_minutes: None,
        cache_write_per_mtok,
    };
    match eligible {
        Eligible::Metered(_) => {
            let dollars = rates.and_then(|rates| {
                if [
                    rates.input,
                    rates.output,
                    rates.cache_read,
                    rates.cache_write,
                ] == [0.0; 4]
                {
                    basis.push("metered: all effective catalog token rates are zero".into());
                    return Some(0.0);
                }
                let size = prepared.task.as_ref()?;
                let dollars = rates.cost(&size.mean_tokens);
                valid_price(dollars).then(|| {
                    basis.push("metered: task tokens at catalog rates".into());
                    dollars
                })
            });
            prepared.offer = match dollars {
                Some(dollars) => BandOffer::Metered { dollars, basis },
                None => BandOffer::Unpriced { basis },
            };
        }
        Eligible::Subscription(account, windows, captured_at) => {
            let fit = inputs.model.map(|model| model.drain.as_ref());
            let (plan, monthly_usd) = plan_for(backend, inputs.store, account, fit, &mut basis);
            let account_created_at = account.map(|account| account.created_at);
            let account = AccountRef {
                id: account.map_or("", |account| account.id.as_str()),
                provider: backend,
                plan: plan.as_deref(),
            };
            if let Some(size) = &prepared.task {
                let mut specs = specs(windows, captured_at, model);
                prepared.paid_window_minutes =
                    specs.iter().filter_map(|spec| spec.duration_mins).max();
                let priors = || {
                    let mut windows: Vec<_> = fit
                        .into_iter()
                        .flat_map(|fit| &fit.windows)
                        .filter(|window| window.provider == backend)
                        .filter(|window| {
                            window
                                .scope_target
                                .as_deref()
                                .is_none_or(|target| model_scope_matches(target, model))
                        })
                        .filter(|window| {
                            fit.is_some_and(|fit| {
                                fit.rate(&account, &window.window_name, model).is_some()
                            })
                        })
                        .collect();
                    windows.sort_by(|left, right| {
                        right
                            .duration_mins
                            .cmp(&left.duration_mins)
                            .then_with(|| {
                                (Some(right.plan.as_str()) == account.plan)
                                    .cmp(&(Some(left.plan.as_str()) == account.plan))
                            })
                            .then_with(|| left.window_name.cmp(&right.window_name))
                    });
                    windows.into_iter().map(|window| WindowSpec {
                        id: fit
                            .and_then(|fit| {
                                fit.window_id(backend, plan.as_deref()?, &window.window_name)
                            })
                            .map(str::to_owned),
                        name: window.window_name.clone(),
                        scope_target: window.scope_target.clone(),
                        duration_mins: Some(window.duration_mins),
                        reading: None,
                        resets_at: None,
                    })
                };
                if specs.is_empty() {
                    for prior in priors() {
                        if !specs.iter().any(|spec| spec.name == prior.name) {
                            specs.push(prior);
                        }
                    }
                    if specs.is_empty() {
                        basis.push("applicable windows unavailable".into());
                    }
                }
                specs.sort_by(|left, right| {
                    left.name
                        .cmp(&right.name)
                        .then_with(|| left.id.cmp(&right.id))
                });
                for spec in &specs {
                    if let Some(rated) = rated_window(
                        inputs,
                        &account,
                        spec,
                        model,
                        size,
                        account_created_at,
                        &mut basis,
                    ) {
                        prepared.windows.push(rated);
                    } else {
                        basis.push(format!("window unfitted: {}", spec.name));
                    }
                }
                if prepared.windows.is_empty() {
                    if let Some(prior) = priors().next() {
                        if let Some(rated) = rated_window(
                            inputs,
                            &account,
                            &prior,
                            model,
                            size,
                            account_created_at,
                            &mut basis,
                        ) {
                            basis.push(format!("paid-window prior: {}", prior.name));
                            prepared.windows.push(rated);
                        }
                    }
                }
            }
            if inputs.model.is_none() {
                basis.push("drain fit unavailable".into());
            }
            if inputs.waiting.is_none() {
                basis.push("waiting demand unavailable".into());
            } else if inputs.waiting_incomplete {
                basis.push("waiting demand incomplete".into());
            }
            if inputs.assignments_incomplete {
                basis.push("committed assignments incomplete".into());
            }
            prepared.monthly_usd = monthly_usd;
            prepared.offer = BandOffer::Unpriced { basis };
        }
    }
    prepared
}

fn demand(inputs: &SupplyInputs<'_>) -> BTreeMap<WindowKey, f64> {
    let mut demand = BTreeMap::new();
    for waiting in inputs.waiting.into_iter().flatten() {
        let waiting_inputs = SupplyInputs {
            project_id: waiting.project_id,
            role: waiting.role,
            ..*inputs
        };
        let Some(mut eligible_band) = waiting.bands.iter().find_map(|band| {
            let eligible_band: Vec<_> = band
                .iter()
                .flat_map(|&candidate| {
                    eligible(candidate, &waiting_inputs, waiting.pinned_account_id, None)
                        .into_iter()
                        .flatten()
                        .filter(|offer| {
                            waiting.pinned_account_id.is_none_or(|id| {
                                offer.account().is_some_and(|account| account.id == id)
                            })
                        })
                        .map(move |offer| (candidate, offer))
                })
                .collect();
            (!eligible_band.is_empty()).then_some(eligible_band)
        }) else {
            continue;
        };
        eligible_band.sort_by(|(left, _), (right, _)| candidate_order(*left, *right));
        let mut by_account = BTreeMap::<(String, String), (f64, Vec<(WindowKey, f64)>)>::new();
        for (candidate, offer) in eligible_band {
            let Eligible::Subscription(..) = offer else {
                continue;
            };
            let prepared = prepare(candidate, offer, &waiting_inputs);
            let Some(size) = prepared.task else { continue };
            let windows: Vec<_> = prepared
                .windows
                .iter()
                .map(|(_, window)| window.clone())
                .collect();
            let Some((probability, _)) = fitting_drain(&windows, size.log_sd, 0) else {
                continue;
            };
            if probability <= 0.0 {
                continue;
            }
            let key = &prepared.windows[0].0;
            let account_key = (key.backend.clone(), key.account.clone());
            if by_account
                .get(&account_key)
                .is_some_and(|(prior, _)| *prior >= probability)
            {
                continue;
            }
            let fitting = prepared
                .windows
                .into_iter()
                .enumerate()
                .filter_map(|(index, (key, _))| {
                    let (_, drain) = fitting_drain(&windows, size.log_sd, index)?;
                    Some((key, drain))
                })
                .collect();
            by_account.insert(account_key, (probability, fitting));
        }
        let total: f64 = by_account
            .values()
            .map(|(probability, _)| probability)
            .sum();
        for (probability, fitting) in by_account.into_values() {
            for (key, drain) in fitting {
                *demand.entry(key).or_insert(0.0) += probability / total * drain;
            }
        }
    }
    demand
}

fn subscription_offer(
    prepared: &Prepared,
    drain_scale: f64,
    task_log_sd: f64,
    mut basis: Vec<String>,
) -> BandOffer {
    let Some(monthly_usd) = prepared.monthly_usd else {
        return BandOffer::Unpriced { basis };
    };
    let windows: Vec<_> = prepared
        .windows
        .iter()
        .map(|(_, window)| {
            let mut window = window.clone();
            window.mean_drain *= drain_scale;
            window
        })
        .collect();
    let Some(quantities) = window_quantities(&windows, task_log_sd) else {
        basis.push("no supported window quantities".into());
        return BandOffer::Unpriced { basis };
    };
    let paid_hours = windows
        .iter()
        .map(|window| window.position.duration_hours)
        .fold(0.0, f64::max);
    let paid_minutes = (paid_hours * 60.0).round() as i64;
    if prepared
        .paid_window_minutes
        .is_some_and(|longest| longest > paid_minutes)
    {
        basis.push("paid window unfitted: no rate for the longest applicable window".into());
        return BandOffer::Unpriced { basis };
    }
    let dollars_per_paid_percent = dollars_per_percent(monthly_usd, paid_minutes);
    if paid_minutes <= 0 || !valid_price(dollars_per_paid_percent) {
        basis.push("paid window price unavailable".into());
        return BandOffer::Unpriced { basis };
    }
    BandOffer::Subscription {
        quantities,
        dollars_per_paid_percent,
        basis,
    }
}

fn price(prepared: &mut Prepared, queued: &BTreeMap<WindowKey, f64>) {
    let BandOffer::Unpriced { basis } = &mut prepared.offer else {
        return;
    };
    let Some(size) = prepared.task else { return };
    if prepared.windows.is_empty() {
        return;
    }
    for (key, window) in &mut prepared.windows {
        window.position.queued_percent = queued.get(key).copied().unwrap_or_default();
        window.position.slack_mean -= window.position.queued_percent;
    }
    let basis = std::mem::take(basis);
    prepared.offer = subscription_offer(prepared, 1.0, size.log_sd, basis);
}

fn cache_only_offer(target: &Prepared, context_tokens: f64) -> BandOffer {
    let cache_dollars = target
        .cache_write_per_mtok
        .map(|rate| context_tokens / 1_000_000.0 * rate)
        .filter(|&dollars| valid_price(dollars));
    match (&target.offer, cache_dollars) {
        (BandOffer::Metered { .. } | BandOffer::Subscription { .. }, Some(0.0)) => {
            BandOffer::Metered {
                dollars: 0.0,
                basis: Vec::new(),
            }
        }
        (BandOffer::Metered { .. }, Some(dollars)) => BandOffer::Metered {
            dollars,
            basis: Vec::new(),
        },
        (BandOffer::Subscription { .. }, Some(dollars)) => {
            let mean = target.task.as_ref().map(task_mean).unwrap_or(0.0);
            if mean.is_finite() && mean > 0.0 {
                subscription_offer(target, dollars / mean, 0.0, Vec::new())
            } else {
                BandOffer::Unpriced {
                    basis: vec!["target task size unavailable".into()],
                }
            }
        }
        _ => BandOffer::Unpriced {
            basis: vec!["target cache-write price unavailable".into()],
        },
    }
}

#[derive(Clone, Default)]
struct CacheQuote {
    dollars: Option<f64>,
    basis: Vec<String>,
}

struct CacheQuotes {
    band: Vec<CacheQuote>,
    reset: Vec<CacheQuote>,
}

fn reset_cache_write(offer: &BandOffer) -> Option<f64> {
    match offer {
        BandOffer::Metered { dollars, .. } => Some(*dollars),
        BandOffer::Subscription {
            quantities,
            dollars_per_paid_percent,
            ..
        } => Some(quantities.paid_mean_drain * dollars_per_paid_percent),
        BandOffer::Unpriced { .. } => None,
    }
    .filter(|&dollars| valid_price(dollars))
}

fn reprime_costs(pairs: &[(usize, Prepared)]) -> Vec<Vec<CacheQuote>> {
    let may_failover = |offer: &BandOffer| matches!(offer, BandOffer::Subscription { quantities, .. } if quantities.p_fit < 1.0);
    if !pairs
        .iter()
        .any(|(_, prepared)| may_failover(&prepared.offer))
    {
        return Vec::new();
    }
    let mut by_context = BTreeMap::new();
    pairs
        .iter()
        .enumerate()
        .map(|(origin, (_, source))| {
            let context = source
                .task
                .and_then(|task| task.context_tokens)
                .filter(|&tokens| valid_price(tokens) && may_failover(&source.offer));
            let Some(context) = context else {
                return vec![CacheQuote::default(); pairs.len()];
            };
            if context == 0.0 {
                return vec![
                    CacheQuote {
                        dollars: Some(0.0),
                        basis: Vec::new()
                    };
                    pairs.len()
                ];
            }
            let quotes = by_context.entry(context.to_bits()).or_insert_with(|| {
                let offers: Vec<_> = pairs
                    .iter()
                    .map(|(_, target)| cache_only_offer(target, context))
                    .collect();
                CacheQuotes {
                    band: solve_band(&offers, &[])
                        .into_iter()
                        .map(|cost| CacheQuote {
                            dollars: cost.dollars.map(|dollars| dollars.max(0.0)),
                            basis: cost.basis,
                        })
                        .collect(),
                    reset: offers
                        .iter()
                        .map(|offer| CacheQuote {
                            dollars: reset_cache_write(offer),
                            basis: Vec::new(),
                        })
                        .collect(),
                }
            });
            let mut row = quotes.band.clone();
            row[origin] = quotes.reset[origin].clone();
            row
        })
        .collect()
}

fn candidate_order(left: BandCandidate<'_>, right: BandCandidate<'_>) -> Ordering {
    left.provider_order
        .cmp(&right.provider_order)
        .then_with(|| left.model.cmp(right.model))
}

fn cost_order(left: &EffectiveCost, right: &EffectiveCost) -> Ordering {
    match (left.dollars, right.dollars) {
        (Some(left), Some(right)) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

pub fn rank_band(candidates: &[BandCandidate<'_>], inputs: &SupplyInputs<'_>) -> Vec<RankedSupply> {
    rank(candidates, inputs, None, None)
}

pub fn rank_band_excluding(
    candidates: &[BandCandidate<'_>],
    inputs: &SupplyInputs<'_>,
    excluded_account_id: &str,
) -> Vec<RankedSupply> {
    rank(candidates, inputs, None, Some(excluded_account_id))
}

fn rank(
    candidates: &[BandCandidate<'_>],
    inputs: &SupplyInputs<'_>,
    explicit: Option<&str>,
    excluded: Option<&str>,
) -> Vec<RankedSupply> {
    let mut order: Vec<_> = (0..candidates.len()).collect();
    order.sort_by(|&left, &right| candidate_order(candidates[left], candidates[right]));
    let mut pairs = Vec::new();
    let mut ranked = Vec::new();
    let queued = demand(inputs);
    for index in order {
        let candidate = candidates[index];
        match eligible(candidate, inputs, explicit, excluded) {
            Ok(accounts) => {
                for account in accounts {
                    let mut prepared = prepare(candidate, account, inputs);
                    price(&mut prepared, &queued);
                    pairs.push((index, prepared));
                }
            }
            Err(shortfall) => ranked.push(RankedSupply {
                index,
                supply: Err(shortfall),
            }),
        }
    }

    let reprime = reprime_costs(&pairs);
    let cache_write_dollars: Vec<Vec<_>> = reprime
        .iter()
        .map(|row| row.iter().map(|quote| quote.dollars).collect())
        .collect();
    let offers: Vec<_> = pairs
        .iter()
        .map(|(_, prepared)| prepared.offer.clone())
        .collect();
    let mut by_candidate = BTreeMap::<usize, Vec<_>>::new();
    let costs = solve_band(&offers, &cache_write_dollars);
    for (origin, ((index, prepared), mut cost)) in pairs.into_iter().zip(costs).enumerate() {
        if cost.p_fit.is_some_and(|p_fit| p_fit < 1.0) {
            if let Some(quote) = reprime
                .get(origin)
                .and_then(|row| row.get(cost.alternative.unwrap_or(origin)))
            {
                cost.basis.extend(
                    quote
                        .basis
                        .iter()
                        .map(|reason| format!("cache-only target: {reason}")),
                );
            }
        }
        by_candidate
            .entry(index)
            .or_default()
            .push((prepared.account, cost, prepared.task));
    }
    for (index, mut pairs) in by_candidate {
        pairs.sort_by(|(_, left, _), (_, right, _)| cost_order(left, right));
        let mut pairs = pairs.into_iter();
        if let Some((account, cost, task)) = pairs.next() {
            let other_accounts = pairs
                .filter_map(|(account, cost, _)| Some((account?, cost)))
                .collect();
            ranked.push(RankedSupply {
                index,
                supply: Ok(Supply {
                    cost,
                    account,
                    other_accounts,
                    task,
                }),
            });
        }
    }
    ranked.sort_by(|left, right| {
        match (&left.supply, &right.supply) {
            (Ok(left), Ok(right)) => cost_order(&left.cost, &right.cost),
            (Ok(_), Err(_)) => Ordering::Less,
            (Err(_), Ok(_)) => Ordering::Greater,
            (Err(_), Err(_)) => Ordering::Equal,
        }
        .then_with(|| candidate_order(candidates[left.index], candidates[right.index]))
    });
    ranked
}

pub fn rank_routed_account(
    candidate: BandCandidate<'_>,
    inputs: &SupplyInputs<'_>,
    pinned: Option<&str>,
    excluded: Option<&str>,
) -> Result<Supply, Shortfall> {
    let candidates = [candidate];
    let pinned = pinned.filter(|pinned| {
        RoutedProvider::for_backend(candidate.provider.descriptor.key.as_ref())
            .zip(inputs.store)
            .is_some_and(|(provider, store)| {
                !store
                    .eligible_routed_accounts(
                        provider,
                        inputs.project_id,
                        Some(pinned),
                        excluded,
                        Some(candidate.model),
                        inputs.now,
                    )
                    .is_empty()
            })
    });
    rank(&candidates, inputs, pinned, excluded)
        .pop()
        .expect("the single candidate has a supply verdict")
        .supply
}

pub fn describe(provider_name: &str, supply: &Supply) -> String {
    let mut description = supply.account.as_ref().map_or_else(
        || provider_name.to_owned(),
        |account| format!("{} ({provider_name})", account.label),
    );
    match supply.cost.dollars {
        Some(dollars) => description.push_str(&format!(": {dollars:+.2} USD for this task")),
        None => description.push_str(": unpriced for this task"),
    }
    if let Some(fit) = supply.cost.p_fit {
        description.push_str(&format!(" (fits {:.0}%)", fit * 100.0));
    }
    if let Some(window) = &supply.cost.binding {
        description.push_str(&format!(
            "; {} {:.1}% left",
            window.name, window.remaining_percent
        ));
    }
    for basis in &supply.cost.basis {
        description.push_str("; ");
        description.push_str(basis);
    }
    description
}

pub fn provenance_line(
    asked: &str,
    chosen: &str,
    effort: Option<&str>,
    clause: &str,
    notes: &[String],
) -> String {
    let mut line = pick_line(asked, chosen, effort);
    line.push_str(&format!(": {clause}"));
    for note in notes {
        line.push_str(&format!("; {note}"));
    }
    line
}

pub fn pick_line(asked: &str, chosen: &str, effort: Option<&str>) -> String {
    match effort {
        Some(effort) => format!("{asked} → {chosen} @ {effort}"),
        None => format!("{asked} → {chosen}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn provider(key: &str) -> CatalogProvider {
        CatalogProvider {
            descriptor: cairn_models_types::catalog::descriptor(key)
                .unwrap()
                .clone(),
            installed: true,
            models: None,
            serves: Vec::new(),
            unable: Vec::new(),
            discovery: None,
            alias_resolutions: Vec::new(),
        }
    }

    fn no_fit_inputs() -> SupplyInputs<'static> {
        SupplyInputs {
            store: None,
            project_id: None,
            role: None,
            model: None,
            committed: &[],
            waiting: Some(&[]),
            waiting_incomplete: false,
            assignments_incomplete: false,
            provider_windows: &|_| None,
            subscription_rates: &|_| None,
            now: 200,
        }
    }

    #[test]
    fn refuses_a_zero_allowance_before_pricing_and_preserves_unpriced_tie_order() {
        let provider = provider("openrouter");
        let keys = [(1, "alpha"), (0, "zeta"), (0, "bravo")];
        let candidates: Vec<_> = keys
            .into_iter()
            .map(|(provider_order, model)| BandCandidate {
                provider: &provider,
                model,
                provider_order,
            })
            .collect();
        let inputs = no_fit_inputs();
        let ranked = rank_band(&candidates, &inputs);
        assert_eq!(
            ranked.iter().map(|row| row.index).collect::<Vec<_>>(),
            vec![2, 1, 0]
        );
        assert!(ranked
            .iter()
            .all(|row| row.supply.as_ref().unwrap().cost.dollars.is_none()));

        let window = ProviderUsageWindow {
            id: "weekly_scope".into(),
            label: "Week".into(),
            scope: cairn_models_types::usage::ProviderUsageScope::Weekly,
            scope_target: Some("bravo".into()),
            used_percent: 100.0,
            remaining_percent: 0.0,
            resets_at: Some(300),
            reset_at_text: None,
            window_duration_mins: Some(10_080),
        };
        let windows = |_: &str| Some((vec![window.clone()], 100));
        let ranked = rank_band(
            &candidates,
            &SupplyInputs {
                provider_windows: &windows,
                ..inputs
            },
        );
        let refusal = ranked.last().unwrap();
        assert_eq!(refusal.index, 2);
        assert_eq!(refusal.supply.as_ref().unwrap_err().resets_at, Some(300));
        assert!(refusal.supply.as_ref().unwrap_err().supply);
    }

    fn metadata(accounts: Vec<ProviderAccount<SecretRef>>) -> ProviderMetadata {
        ProviderMetadata::from(cairn_credentials::CredentialStore {
            user_id: "operator".into(),
            accounts,
            git_identities: Vec::new(),
            project_overrides: Default::default(),
            retired_logins: Vec::new(),
            config_dir: Default::default(),
        })
    }

    #[test]
    fn a_routed_provider_without_credentials_is_not_a_supply_shortfall() {
        let store = metadata(Vec::new());
        for key in ["claude", "codex", "agy"] {
            let provider = provider(key);
            let candidate = BandCandidate {
                provider: &provider,
                model: "model",
                provider_order: 0,
            };
            let input = SupplyInputs {
                store: Some(&store),
                ..no_fit_inputs()
            };
            let mut ranked = rank_band(&[candidate], &input);
            let refusal = ranked.pop().unwrap().supply.unwrap_err();
            assert!(!refusal.supply, "{key}: {refusal}");
            assert!(
                refusal.reason.contains("account is signed in"),
                "{key}: {refusal}"
            );
        }
    }

    #[test]
    fn only_known_zero_metered_rates_price_a_task_without_size() {
        use cairn_models_types::catalog::{claude_models, Price, ProviderModelCatalog};
        use cairn_models_types::usage::Meter;

        let models = [
            (
                "a-paid-cache",
                vec![
                    (Charge::Input, "0"),
                    (Charge::Output, "0"),
                    (Charge::CacheWrite, "0.000001"),
                ],
            ),
            ("b-missing", vec![(Charge::Input, "0")]),
            (
                "c-paid",
                vec![(Charge::Input, "0"), (Charge::Output, "0.000001")],
            ),
            ("z-free", vec![(Charge::Input, "0"), (Charge::Output, "0")]),
        ];
        let mut provider = provider("openrouter");
        let template = claude_models().remove(0);
        provider.models = Some(ProviderModelCatalog {
            backend: "openrouter".into(),
            models: models
                .iter()
                .map(|(id, rates)| {
                    let mut model = template.clone();
                    model.id = (*id).into();
                    model.model = model.id.clone();
                    model.pricing = Some(ModelPricing {
                        prices: rates
                            .iter()
                            .map(|(charge, usd)| Price {
                                meter: Meter::tokens(*charge),
                                usd: (*usd).into(),
                            })
                            .collect(),
                        ..Default::default()
                    });
                    model
                })
                .collect(),
            options: Vec::new(),
            refreshed_at: Some(100),
            error: None,
        });
        let candidates: Vec<_> = models
            .iter()
            .map(|(model, _)| BandCandidate {
                provider: &provider,
                model,
                provider_order: 0,
            })
            .collect();
        let ranked = rank_band(&candidates, &no_fit_inputs());
        assert_eq!(
            ranked.iter().map(|row| row.index).collect::<Vec<_>>(),
            vec![3, 0, 1, 2]
        );
        for (position, row) in ranked.into_iter().enumerate() {
            let supply = row.supply.unwrap();
            assert_eq!(supply.cost.dollars, (position == 0).then_some(0.0));
            assert!(supply.task.is_none());
        }
    }

    #[test]
    fn metered_catalog_pricing_does_not_require_a_drain_fit() {
        use cairn_models_types::catalog::{claude_models, Price, ProviderModelCatalog};
        use cairn_models_types::drain::{Components, SizeSample};
        use cairn_models_types::usage::Meter;

        let mut provider = provider("openrouter");
        let mut model = claude_models().remove(0);
        model.id = "vendor/model".into();
        model.model = model.id.clone();
        model.pricing = Some(ModelPricing {
            prices: vec![
                Price {
                    meter: Meter::tokens(Charge::Input),
                    usd: "0.000001".into(),
                },
                Price {
                    meter: Meter::tokens(Charge::Output),
                    usd: "0.000003".into(),
                },
            ],
            ..Default::default()
        });
        provider.models = Some(ProviderModelCatalog {
            backend: "openrouter".into(),
            models: vec![model],
            options: Vec::new(),
            refreshed_at: Some(100),
            error: None,
        });
        let supply_model = SupplyModel {
            drain: Arc::new(DrainFit::default()),
            sizes: TaskSizes::fit(
                &[SizeSample {
                    role: None,
                    family: None,
                    list_usd: 0.0,
                    tokens: Components {
                        input: 1_000_000.0,
                        output: 2_000_000.0,
                        ..Default::default()
                    },
                }],
                Default::default(),
            ),
        };
        let inputs = SupplyInputs {
            model: Some(&supply_model),
            ..no_fit_inputs()
        };
        let mut ranked = rank_band(
            &[BandCandidate {
                provider: &provider,
                model: "vendor/model",
                provider_order: 0,
            }],
            &inputs,
        );
        let supply = ranked.pop().unwrap().supply.unwrap();
        assert_eq!(supply.cost.dollars, Some(7.0));
        assert!(supply.account.is_none());
        assert!(supply.cost.binding.is_none());
    }

    #[test]
    fn failover_prices_source_context_at_the_target_and_recomputes_cache_only_fit() {
        use cairn_models_types::drain::{Components, ContextBasis, SizeBasis};

        let size = |context| SizeEstimate {
            log_mean: 0.0,
            log_sd: 0.0,
            mean_tokens: Components::default(),
            context_tokens: Some(context),
            basis: SizeBasis::FamilyPooled,
            context_basis: Some(ContextBasis::EventMedian),
            samples: 1,
        };
        let subscription = |context| {
            let mut prepared = Prepared {
                account: None,
                task: Some(size(context)),
                offer: BandOffer::Unpriced { basis: Vec::new() },
                windows: vec![(
                    WindowKey {
                        backend: "claude".into(),
                        account: "profile".into(),
                        window: "weekly_all".into(),
                    },
                    RatedWindow {
                        position: WindowPosition {
                            name: "Week".into(),
                            duration_hours: 168.0,
                            remaining_percent: 4.0,
                            committed_percent: 0.0,
                            queued_percent: 0.0,
                            hours_to_reset: Some(1.0),
                            captured_at: Some(100),
                            resets_at: Some(3700),
                            slack_mean: 4.0,
                            slack_sd: 0.0,
                        },
                        mean_drain: 8.0,
                        rate_log_sd: 0.0,
                    },
                )],
                monthly_usd: Some(20.0),
                paid_window_minutes: Some(10_080),
                cache_write_per_mtok: Some(1.0),
            };
            price(&mut prepared, &BTreeMap::new());
            prepared
        };
        let small = subscription(500_000.0);
        let large = subscription(1_500_000.0);
        let meter = Prepared {
            account: None,
            task: Some(size(20_000_000.0)),
            offer: BandOffer::Metered {
                dollars: 7.0,
                basis: Vec::new(),
            },
            windows: Vec::new(),
            monthly_usd: None,
            paid_window_minutes: None,
            cache_write_per_mtok: Some(3.0),
        };
        let BandOffer::Subscription {
            quantities: full, ..
        } = &large.offer
        else {
            panic!("priced subscription")
        };
        let BandOffer::Subscription {
            quantities: cache, ..
        } = cache_only_offer(&large, 500_000.0)
        else {
            panic!("priced cache writes")
        };
        assert_eq!(full.p_fit, 0.0);
        assert_eq!(cache.p_fit, 1.0);
        assert_eq!(cache.paid_mean_drain, 4.0);

        let reprime = reprime_costs(&[(0, small), (1, large), (2, meter)]);
        assert_eq!(reprime[0][2].dollars, Some(1.5));
        assert_eq!(reprime[1][2].dollars, Some(4.5));
        assert_eq!(
            reprime[0][1].dollars,
            Some(0.0),
            "cache-only work fits and recovers allowance"
        );
        assert!(
            reprime[0][0].dollars.unwrap() > 0.0,
            "terminal re-prime uses paid reset value"
        );
    }

    fn claude_profile(id: &str, sort_order: i32, remaining: f64) -> ProviderAccount<SecretRef> {
        use cairn_credentials::{AccountSource, ProviderAccountHealth};
        use cairn_models_types::usage::ProviderUsageScope;

        ProviderAccount {
            id: id.into(),
            label: id.into(),
            api_provider: ApiProvider::Anthropic,
            source: AccountSource::Configured,
            auth: ProviderAuth::ClaudeProfile {
                oauth: Some(
                    SecretRef::parse("secret-store/sl_0123456789abcdef0123456789abcdef").unwrap(),
                ),
            },
            project_id: None,
            sort_order,
            created_at: 50,
            last_used_at: None,
            email: None,
            plan: Some("max".into()),
            plan_choice: Some("max_20x".into()),
            health: Some(ProviderAccountHealth {
                captured_at: 190,
                windows_captured_at: Some(100),
                windows: vec![ProviderUsageWindow {
                    id: "weekly_all".into(),
                    label: "Week".into(),
                    scope: ProviderUsageScope::Weekly,
                    scope_target: None,
                    used_percent: 100.0 - remaining,
                    remaining_percent: remaining,
                    resets_at: Some(300),
                    reset_at_text: None,
                    window_duration_mins: Some(10_080),
                }],
                blocked_until: None,
                blocked_until_declared: false,
                held: None,
            }),
        }
    }

    fn weekly_drain_fit(fit: &mut DrainFit) {
        use cairn_models_types::drain::{Estimate, IntervalKind, WindowFit};

        fit.windows.push(WindowFit {
            provider: "claude".into(),
            plan: "max_20x".into(),
            window_name: "Week".into(),
            scope_target: None,
            duration_mins: 10_080,
            instances: 1,
            accounts: 1,
            samples: 2,
            interval: IntervalKind::SampleLevel,
            families: Vec::new(),
            all: Estimate::exact(2.0),
            residual_sd: 0.0,
            account_scales: Vec::new(),
            validation: None,
            component_check: None,
            stability: Vec::new(),
            scope_check: None,
        });
    }

    #[test]
    fn a_reference_only_account_is_priced_by_its_recorded_tier() {
        use cairn_credentials::SubscriptionMetadata;

        let mut account = claude_profile("profile", 0, 90.0);
        account.plan_choice = None;
        let mut store = metadata(vec![account]);
        for (tier, expected) in [
            ("default_claude_max_5x", ("max_5x", 100.0)),
            ("default_claude_max_20x", ("max_20x", 200.0)),
        ] {
            store.subscriptions.insert(
                "profile".into(),
                SubscriptionMetadata {
                    rate_limit_tier: Some(tier.into()),
                    ..Default::default()
                },
            );
            let mut basis = Vec::new();
            let (key, price) = plan_for(
                "claude",
                Some(&store),
                store.accounts.first(),
                None,
                &mut basis,
            );
            assert_eq!(
                (key.as_deref(), price),
                (Some(expected.0), Some(expected.1))
            );
            assert!(basis.is_empty(), "{basis:?}");
        }
    }

    #[test]
    fn a_lapsed_sign_in_in_metadata_is_refused_and_the_next_account_ranks() {
        use cairn_credentials::sign_in::{SignInExpiry, SignInExpirySource};
        use cairn_credentials::SubscriptionMetadata;

        let mut store = metadata(vec![
            claude_profile("lapsed", 0, 90.0),
            claude_profile("current", 1, 90.0),
        ]);
        store.subscriptions.insert(
            "lapsed".into(),
            SubscriptionMetadata {
                sign_in_expiry: Some(SignInExpiry {
                    expires_at: 150,
                    source: SignInExpirySource::Provider,
                }),
                ..Default::default()
            },
        );
        let claude = provider("claude");
        let candidate = BandCandidate {
            provider: &claude,
            model: "opus",
            provider_order: 0,
        };
        let inputs = SupplyInputs {
            store: Some(&store),
            ..no_fit_inputs()
        };
        let supply = rank_routed_account(candidate, &inputs, None, None).unwrap();
        assert_eq!(supply.account.unwrap().id, "current");
        assert!(supply.other_accounts.is_empty());

        let refusal = rank_routed_account(candidate, &inputs, None, Some("current")).unwrap_err();
        assert!(refusal.reason.contains("lapsed: "), "{refusal}");
        assert_eq!(refusal.resets_at, None);
    }

    #[test]
    fn a_project_account_ranks_only_inside_its_project() {
        let mut private = claude_profile("private", 0, 90.0);
        private.project_id = Some("project".into());
        let store = metadata(vec![private]);
        let claude = provider("claude");
        let candidate = BandCandidate {
            provider: &claude,
            model: "opus",
            provider_order: 0,
        };
        let rank_in = |project_id| {
            rank_routed_account(
                candidate,
                &SupplyInputs {
                    store: Some(&store),
                    project_id,
                    ..no_fit_inputs()
                },
                None,
                None,
            )
        };
        assert_eq!(
            rank_in(Some("project")).unwrap().account.unwrap().id,
            "private"
        );
        assert!(!rank_in(Some("other")).unwrap_err().supply);
        assert!(!rank_in(None).unwrap_err().supply);
    }

    #[test]
    fn same_model_prefers_roomy_account_over_exhausted_first_account() {
        assert_roomy_subscription_wins(false);
    }

    #[test]
    fn cross_model_prefers_roomy_model_over_exhausted_first_model() {
        assert_roomy_subscription_wins(true);
    }

    fn assert_roomy_subscription_wins(cross_model: bool) {
        use cairn_models_types::drain::{
            fit, Components, ContextBasis, DrainInputs, PlanSpan, Reading, SizeSample,
        };

        let mut exhausted = claude_profile("exhausted", 0, 1.0);
        let mut roomy = claude_profile("roomy", 1, 90.0);
        if cross_model {
            for (account, blocked_model) in [(&mut exhausted, "sonnet"), (&mut roomy, "opus")] {
                let windows = &mut account.health.as_mut().unwrap().windows;
                windows.push(ProviderUsageWindow {
                    id: format!("weekly_{blocked_model}"),
                    scope_target: Some(blocked_model.into()),
                    used_percent: 100.0,
                    remaining_percent: 0.0,
                    ..windows[0].clone()
                });
            }
        }
        let store = metadata(vec![exhausted, roomy]);
        let mut drain = fit(&DrainInputs {
            now: 200,
            readings: vec![Reading {
                provider: "claude".into(),
                account: "roomy".into(),
                window_id: "weekly_all".into(),
                window_name: "Week".into(),
                scope_target: None,
                used_pct: 60.0,
                resets_at: Some(80),
                duration_mins: Some(10_080),
                captured_at: 70,
            }],
            plans: vec![PlanSpan {
                account: "roomy".into(),
                provider: "claude".into(),
                plan: Some("max_20x".into()),
                started_at: 0,
                ended_at: None,
            }],
            ..Default::default()
        });
        weekly_drain_fit(&mut drain);
        for family in ["opus", "sonnet"] {
            drain.families.insert(family.into(), "claude".into());
        }
        let model = SupplyModel {
            drain: Arc::new(drain),
            sizes: TaskSizes::fit(
                &[SizeSample {
                    role: None,
                    family: None,
                    list_usd: 1.0,
                    tokens: Components {
                        output: 1_000_000.0,
                        ..Default::default()
                    },
                }],
                BTreeMap::from([((None, None), (500_000.0, ContextBasis::EventMedian))]),
            ),
        };
        let claude = provider("claude");
        let mut candidates = vec![BandCandidate {
            provider: &claude,
            model: "opus",
            provider_order: 0,
        }];
        if cross_model {
            candidates.push(BandCandidate {
                provider: &claude,
                model: "sonnet",
                provider_order: 0,
            });
        }
        let ranked = rank_band(
            &candidates,
            &SupplyInputs {
                store: Some(&store),
                model: Some(&model),
                committed: &[CommittedAssignment {
                    account_id: "exhausted".into(),
                    model: "opus".into(),
                    role: None,
                    assigned_at: 120,
                }],
                subscription_rates: &|_| {
                    Some(Rates {
                        output: 1.0,
                        cache_write: 1.0,
                        ..Default::default()
                    })
                },
                ..no_fit_inputs()
            },
        );
        assert_eq!(ranked[0].index, usize::from(cross_model));
        let winner = ranked[0].supply.as_ref().unwrap();
        assert_eq!(winner.account.as_ref().unwrap().id, "roomy");
        assert_eq!(winner.cost.p_fit, Some(1.0));
        assert!(winner.cost.dollars.unwrap() < 0.0);
        let (exhausted_account, exhausted_cost) = if cross_model {
            let exhausted = ranked[1].supply.as_ref().unwrap();
            (exhausted.account.as_ref().unwrap(), &exhausted.cost)
        } else {
            let (account, cost) = &winner.other_accounts[0];
            (account, cost)
        };
        assert_eq!(exhausted_account.id, "exhausted");
        assert_eq!(exhausted_cost.p_fit, Some(0.0));
        assert_eq!(exhausted_cost.reprime, 0.0);
        assert_eq!(exhausted_cost.dollars, Some(0.0));
    }

    #[test]
    fn weighted_waiting_drain_uses_joint_fit_after_committed_work_and_respects_pins() {
        use cairn_models_types::drain::{Components, SizeSample};

        let store = metadata(vec![
            claude_profile("roomy", 1, 9.0),
            claude_profile("sliver", 0, 3.0),
        ]);
        let rates = Rates {
            output: 1.0,
            ..Default::default()
        };
        let mut fit = DrainFit::default();
        fit.families.insert("opus".into(), "claude".into());
        weekly_drain_fit(&mut fit);
        let sizes = TaskSizes::fit(
            &[SizeSample {
                role: Some("Builder".into()),
                family: Some("opus".into()),
                tokens: Components {
                    output: 1_000_000.0,
                    ..Default::default()
                },
                list_usd: 1.0,
            }],
            Default::default(),
        );
        let supply_model = SupplyModel {
            drain: Arc::new(fit),
            sizes,
        };
        let claude = provider("claude");
        let agy = provider("agy");
        let opus = BandCandidate {
            provider: &claude,
            model: "opus",
            provider_order: 0,
        };
        let bands = vec![
            vec![BandCandidate {
                provider: &agy,
                model: "unavailable",
                provider_order: 0,
            }],
            vec![opus, opus],
        ];
        let waiting = [WaitingDemand {
            project_id: None,
            role: Some("Builder"),
            pinned_account_id: None,
            bands: &bands,
        }];
        let assigned = |assigned_at| CommittedAssignment {
            account_id: "sliver".into(),
            model: "opus".into(),
            role: Some("Builder".into()),
            assigned_at,
        };
        let inputs = SupplyInputs {
            store: Some(&store),
            role: Some("Builder"),
            model: Some(&supply_model),
            waiting: Some(&waiting),
            committed: &[assigned(90), assigned(120)],
            subscription_rates: &|_| Some(rates),
            ..no_fit_inputs()
        };
        let pinned_waiting = [WaitingDemand {
            pinned_account_id: Some("sliver"),
            ..waiting[0]
        }];
        assert!(demand(&SupplyInputs {
            waiting: Some(&pinned_waiting),
            ..inputs
        })
        .is_empty());
        let queued = demand(&inputs);
        assert_eq!(queued.len(), 1, "the sliver cannot fit the waiting task");
        let (key, drain) = queued.first_key_value().unwrap();
        assert_eq!(key.account, "roomy");
        assert!(
            (drain - 2.0).abs() < 1e-8,
            "duplicate model entries do not double count"
        );

        let pinned = rank_routed_account(opus, &inputs, Some("sliver"), None).unwrap();
        assert_eq!(pinned.account.unwrap().id, "sliver");
        assert_eq!(pinned.cost.p_fit, Some(0.0));
        let position = pinned.cost.binding.unwrap();
        assert_eq!(position.captured_at, Some(100));
        assert!((position.committed_percent - 2.0).abs() < 1e-8);

        let roomy = rank_routed_account(opus, &inputs, Some("roomy"), None).unwrap();
        assert_eq!(roomy.cost.p_fit, Some(1.0));
        assert!((roomy.cost.binding.unwrap().queued_percent - 2.0).abs() < 1e-8);
    }

    #[test]
    fn reset_rollover_requires_duration_and_moves_the_assignment_cutoff() {
        let mut window = WindowSpec {
            id: Some("weekly_all".into()),
            name: "Week".into(),
            scope_target: None,
            duration_mins: None,
            reading: Some((4.0, 6900)),
            resets_at: Some(7000),
        };
        assert_eq!(projected_reading(&window, 10_700), None);
        window.duration_mins = Some(60);
        assert_eq!(
            projected_reading(&window, 10_700),
            Some((100.0, 10_600, Some(14_200), true))
        );
        assert_eq!(
            projected_reading(&window, 6999),
            Some((4.0, 6900, Some(7000), false))
        );
    }
}
