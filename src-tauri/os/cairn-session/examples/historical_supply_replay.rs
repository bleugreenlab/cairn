use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_analytics::drain_inputs::{drain_inputs, list_price};
use cairn_analytics::task_sizes::{task_size_samples, task_sizes};
use cairn_db::storage::{DbResult, LocalDb, RowExt};
use cairn_models::accounts::{
    AccountSource, CredentialStore, ProviderAccount, ProviderAccountHealth, ProviderAuth,
    ProviderMetadata, RoutedProvider, SecretRef,
};
use cairn_models::interface::CatalogProvider;
use cairn_models::supply::{
    rank_band, BandCandidate, CommittedAssignment, SupplyInputs, SupplyModel,
};
use cairn_models::types::{
    catalog::{
        descriptor, DiscoveredModel, ModelPricing, Price, ProviderModelCatalog, PROVIDER_CATALOG,
    },
    drain::{fit, PlanSpan, Rates, SizeEstimate, SizeSample, Z90},
    usage::{Charge, Meter, ProviderUsageScope, ProviderUsageWindow},
};
use serde::Deserialize;
use serde_json::{json, Value};

const DAY: i64 = 86_400;
const EXAMPLE_LIMIT: usize = 3;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RecordedCandidate {
    model: String,
    band: Option<String>,
    class: Option<String>,
}

#[derive(Deserialize)]
struct RecordedChoice {
    backend: String,
    model: String,
}

#[derive(Deserialize)]
struct RecordedSelection {
    band: Option<String>,
    candidates: Vec<RecordedCandidate>,
    chosen: RecordedChoice,
}

struct Launch {
    id: String,
    at: i64,
    role: Option<String>,
    selection: Option<RecordedSelection>,
}

struct Reading {
    at: i64,
    window: ProviderUsageWindow,
}

struct Assignment {
    job: String,
    value: CommittedAssignment,
}

struct Evidence {
    plans: Vec<PlanSpan>,
    readings: BTreeMap<String, Vec<Reading>>,
    assignments: Vec<Assignment>,
}

#[derive(Default)]
struct Coverage {
    stale_windows: usize,
    dark_accounts: usize,
}

fn progress(phase: &str, current: usize, total: usize) {
    if let Some(path) = std::env::var_os("CAIRN_BATCH_PROGRESS") {
        let _ = std::fs::write(
            path,
            format!(
                "{}\n",
                json!({
                    "phase": phase, "current": current, "total": total, "unit": "UTC days"
                })
            ),
        );
    }
}

fn rates(model: &str) -> Option<Rates> {
    Some(list_price(model)?.rates)
}

fn catalog(backend: &str, model: &str, metered: bool) -> Option<CatalogProvider> {
    let pricing = metered
        .then(|| rates(model))
        .flatten()
        .map(|rates| ModelPricing {
            prices: [
                (Charge::Input, rates.input),
                (Charge::CacheRead, rates.cache_read),
                (Charge::CacheWrite, rates.cache_write),
                (Charge::Output, rates.output),
            ]
            .into_iter()
            .map(|(charge, per_million)| Price {
                meter: Meter::tokens(charge),
                usd: (per_million / 1_000_000.0).to_string(),
            })
            .collect(),
            ..Default::default()
        });
    Some(CatalogProvider {
        descriptor: descriptor(backend)?.clone(),
        installed: true,
        models: Some(ProviderModelCatalog {
            backend: backend.into(),
            options: Vec::new(),
            refreshed_at: None,
            error: None,
            models: vec![DiscoveredModel {
                id: model.into(),
                model: model.into(),
                display_name: model.into(),
                pricing,
                availability: None,
                availability_by_verb: Default::default(),
                description: None,
                hidden: false,
                is_default: false,
                default_reasoning_effort: None,
                supported_reasoning_efforts: Vec::new(),
                context_window: None,
                canonical_slug: None,
                serving_account_ids: Vec::new(),
                supported_parameters: Vec::new(),
                router: false,
                modalities: None,
                serves: None,
                tokenizer: None,
                maker: None,
            }],
        }),
        serves: Vec::new(),
        unable: Vec::new(),
        discovery: None,
        alias_resolutions: Vec::new(),
    })
}

fn account(
    id: &str,
    provider: RoutedProvider,
    auth: ProviderAuth<SecretRef>,
    started: i64,
) -> ProviderAccount<SecretRef> {
    ProviderAccount {
        id: id.into(),
        label: String::new(),
        api_provider: provider.api_provider(),
        auth,
        source: AccountSource::Configured,
        created_at: started,
        sort_order: 0,
        project_id: None,
        last_used_at: None,
        email: None,
        plan: None,
        plan_choice: None,
        health: None,
    }
}

fn windows_at(history: &[Reading], at: i64) -> Vec<&Reading> {
    let end = history.partition_point(|r| r.at <= at);
    let mut latest = BTreeMap::new();
    for reading in history[..end].iter().rev() {
        latest.entry(reading.window.id.as_str()).or_insert(reading);
    }
    latest.into_values().collect()
}

fn proxy_accounts(
    evidence: &Evidence,
    at: i64,
    types: &BTreeMap<&str, bool>,
) -> (ProviderMetadata, Coverage) {
    let mut store = CredentialStore {
        user_id: String::new(),
        accounts: Vec::new(),
        git_identities: Vec::new(),
        project_overrides: Default::default(),
        retired_logins: Vec::new(),
        config_dir: PathBuf::new(),
    };
    let slot = SecretRef::parse("secret-store/sl_00000000000000000000000000000000").unwrap();
    let mut coverage = Coverage::default();
    for (&backend, &metered) in types {
        let Some(provider) = RoutedProvider::for_backend(backend) else {
            continue;
        };
        if metered {
            store.accounts.push(account(
                &format!("replay-metered-{backend}"),
                provider,
                ProviderAuth::ApiKey {
                    value: slot.clone(),
                },
                at,
            ));
            continue;
        }
        for plan in evidence.plans.iter().filter(|p| {
            p.provider == backend && p.started_at <= at && p.ended_at.is_none_or(|end| at < end)
        }) {
            let auth = match backend {
                "claude" => ProviderAuth::ClaudeProfile { oauth: None },
                "codex" => ProviderAuth::OAuthToken {
                    value: slot.clone(),
                },
                _ => continue,
            };
            let mut account = account(&plan.account, provider, auth, plan.started_at);
            let plan_key = plan.plan.as_deref();
            account.plan = match (backend, plan_key) {
                ("claude", Some("max_5x" | "max_20x")) => Some("max"),
                ("claude", Some("team_standard" | "team_premium")) => Some("team"),
                ("codex", Some("pro_100")) => Some("prolite"),
                ("codex", Some("pro_200")) => Some("pro"),
                ("codex", Some("pro_500")) => Some("promax"),
                ("codex", Some("business_standard" | "business_premium")) => Some("business"),
                (_, key) => key,
            }
            .map(str::to_owned);
            account.plan_choice.clone_from(&plan.plan);
            let windows = windows_at(
                evidence
                    .readings
                    .get(&plan.account)
                    .map_or(&[], Vec::as_slice),
                at,
            );
            if windows.is_empty() {
                coverage.dark_accounts += 1;
            }
            if let Some(captured_at) = windows.iter().map(|r| r.at).min() {
                coverage.stale_windows += windows
                    .iter()
                    .filter(|r| at - r.at >= DAY || !r.window.is_live_at(r.at, at))
                    .count();
                account.health = Some(ProviderAccountHealth {
                    captured_at,
                    windows_captured_at: Some(captured_at),
                    windows: windows.iter().map(|r| r.window.clone()).collect(),
                    ..Default::default()
                });
            }
            store.accounts.push(account);
        }
    }
    (ProviderMetadata::from(store), coverage)
}

fn normalized(dollars: f64, task: SizeEstimate, rates: Rates) -> Option<f64> {
    let list_usd = rates.cost(&task.mean_tokens);
    let result = dollars * rates.output / list_usd;
    (rates.output > 0.0 && list_usd > 0.0 && result.is_finite()).then_some(result)
}

fn safe_model(model: &str) -> String {
    model
        .split_once('/')
        .and_then(|(backend, name)| {
            Some(format!(
                "{}/{}",
                descriptor(backend)?.key,
                list_price(name)?.canonical
            ))
        })
        .unwrap_or_else(|| "other model".into())
}

fn safe_band(band: &str) -> &str {
    match band {
        "xs" | "sm" | "md" | "lg" | "xl" | "xxl" => band,
        _ => "other band",
    }
}

#[derive(Default)]
struct Replay {
    counts: BTreeMap<&'static str, usize>,
    transitions: BTreeMap<(String, String, String), usize>,
    examples: Vec<(u8, Value)>,
}

impl Replay {
    fn count(&mut self, key: &'static str, n: usize) {
        *self.counts.entry(key).or_default() += n;
    }

    fn report(mut self) -> Value {
        self.examples.sort_by_key(|(priority, _)| *priority);
        json!({
            "counts": self.counts,
            "transitions": self.transitions.into_iter().map(|((band, from, to), n)| {
                json!({"band": band, "from": from, "to": to, "count": n})
            }).collect::<Vec<_>>(),
            "examples": self.examples.into_iter().map(|(_, example)| example).collect::<Vec<_>>(),
        })
    }
}

fn replay_launch(replay: &mut Replay, launch: &Launch, evidence: &Evidence, fit: &SupplyModel) {
    replay.count("launch_rows", 1);
    let Some(selection) = &launch.selection else {
        replay.count("unreadable_selection", 1);
        return;
    };
    let Some(band) = selection.band.as_deref() else {
        replay.count("no_recorded_band", 1);
        return;
    };
    let old = format!("{}/{}", selection.chosen.backend, selection.chosen.model);
    let mut candidates = Vec::new();
    let mut types = BTreeMap::new();
    for row in selection
        .candidates
        .iter()
        .filter(|row| row.band.as_deref() == Some(band))
    {
        let metered = match row.class.as_deref() {
            Some("metered") => true,
            Some("expiring" | "headroom" | "headroomUnknown") => false,
            _ => continue,
        };
        let Some((backend, model)) = row.model.split_once('/') else {
            replay.count("unrecognized_candidate", 1);
            return;
        };
        if types
            .insert(backend, metered)
            .is_some_and(|previous| previous != metered)
        {
            replay.count("mixed_routed_backend_supply", 1);
            return;
        }
        let Some(catalog) = catalog(backend, model, metered) else {
            replay.count("unsupported_provider", 1);
            return;
        };
        if !metered && !matches!(backend, "claude" | "codex") {
            replay.count("unsupported_subscription", 1);
            return;
        }
        let order = PROVIDER_CATALOG
            .iter()
            .position(|p| p.key == backend)
            .unwrap_or(usize::MAX);
        candidates.push((row.model.as_str(), model, catalog, order));
    }
    if !candidates.iter().any(|(name, ..)| *name == old) {
        replay.count("no_observed_eligible_old_winner", 1);
        return;
    }
    let offers: Vec<_> = candidates
        .iter()
        .map(|(_, model, provider, provider_order)| BandCandidate {
            model,
            provider,
            provider_order: *provider_order,
        })
        .collect();
    let (store, coverage) = proxy_accounts(evidence, launch.at, &types);
    replay.count(
        "launches_with_stale_windows",
        usize::from(coverage.stale_windows > 0),
    );
    replay.count(
        "launches_with_dark_accounts",
        usize::from(coverage.dark_accounts > 0),
    );
    replay.count("stale_window_launch_instances", coverage.stale_windows);
    replay.count("dark_account_launch_instances", coverage.dark_accounts);
    let accounts: BTreeSet<_> = store.accounts.iter().map(|a| a.id.as_str()).collect();
    let first = evidence
        .assignments
        .partition_point(|a| a.value.assigned_at < launch.at - 31 * DAY);
    let committed: Vec<_> = evidence.assignments[first..]
        .iter()
        .take_while(|a| a.value.assigned_at < launch.at)
        .filter(|a| a.job != launch.id && accounts.contains(a.value.account_id.as_str()))
        .map(|a| CommittedAssignment {
            account_id: a.value.account_id.clone(),
            assigned_at: a.value.assigned_at,
            model: a.value.model.clone(),
            role: a.value.role.clone(),
        })
        .collect();
    let ranked = rank_band(
        &offers,
        &SupplyInputs {
            store: Some(&store),
            project_id: None,
            role: launch.role.as_deref(),
            model: Some(fit),
            committed: &committed,
            waiting: None,
            waiting_incomplete: true,
            assignments_incomplete: true,
            provider_windows: &|_| None,
            subscription_rates: &rates,
            now: launch.at,
        },
    );
    replay.count("ranked_launches", 1);
    replay.count("reconstructed_assignment_launch_instances", committed.len());
    let mut priced = Vec::new();
    let mut prior = false;
    let mut missing = false;
    for result in &ranked {
        let Ok(supply) = &result.supply else {
            replay.count("refused_offers", 1);
            missing = true;
            continue;
        };
        prior |= supply.cost.basis.iter().any(|term| term.contains("prior"));
        let Some(dollars) = supply.cost.dollars else {
            replay.count("unpriced_offers", 1);
            missing = true;
            continue;
        };
        let (name, model, ..) = &candidates[result.index];
        let rate = rates(model);
        let per_million = supply
            .task
            .zip(rate)
            .and_then(|(task, rates)| normalized(dollars, task, rates));
        priced.push((
            *name,
            supply,
            per_million,
            types[candidates[result.index].2.descriptor.key.as_ref()],
        ));
    }
    replay.count("launches_using_priors", usize::from(prior));
    if missing {
        replay.count("partially_reconstructed_band", 1);
        return;
    }
    let Some((winner, _, _, _)) = priced.first() else {
        return;
    };
    replay.count("comparable_launches", 1);
    let changed = *winner != old;
    replay.count("changed_choices", usize::from(changed));
    let normalized_winner = priced.iter().all(|x| x.2.is_some()).then(|| {
        priced
            .iter()
            .min_by(|a, b| a.2.unwrap().total_cmp(&b.2.unwrap()))
            .unwrap()
            .0
    });
    let normalized_differs = normalized_winner.is_some_and(|other| other != *winner);
    replay.count(
        "normalized_comparable_launches",
        usize::from(normalized_winner.is_some()),
    );
    replay.count(
        "normalized_different_choices",
        usize::from(normalized_differs),
    );
    let band = safe_band(band);
    *replay
        .transitions
        .entry((band.into(), safe_model(&old), safe_model(winner)))
        .or_default() += 1;
    let priority = if normalized_differs {
        0
    } else if changed {
        1
    } else {
        2
    };
    let old_label = safe_model(&old);
    let winner_label = safe_model(winner);
    let normalized_label = normalized_winner.map(safe_model);
    let duplicate = replay.examples.iter().any(|(_, example)| {
        example["band"] == band
            && example["old"] == old_label
            && example["signed"] == winner_label
            && example["normalized"] == json!(normalized_label)
    });
    if !duplicate
        && (replay.examples.len() < EXAMPLE_LIMIT
            || replay.examples.iter().any(|(p, _)| *p > priority))
    {
        if replay.examples.len() == EXAMPLE_LIMIT {
            let last = replay
                .examples
                .iter()
                .enumerate()
                .max_by_key(|(_, (p, _))| p)
                .unwrap()
                .0;
            replay.examples.remove(last);
        }
        replay.examples.push((priority, json!({
            "band": band, "old": safe_model(&old), "signed": safe_model(winner),
            "normalized": normalized_winner.map(safe_model),
            "offers": priced.iter().map(|(model, supply, normalized, metered)| {
                let cost = &supply.cost;
                json!({
                    "model": safe_model(model), "metered": metered,
                    "dollars": cost.dollars, "recovered": cost.recovered, "displaced": cost.displaced,
                    "overflow": cost.overflow, "reprime": cost.reprime, "hold": cost.hold,
                    "p_fit": cost.p_fit, "size_samples": supply.task.map(|t| t.samples),
                    "binding": cost.binding.as_ref().map(|w| json!({
                        "duration_hours": w.duration_hours, "remaining_percent": w.remaining_percent,
                        "committed_percent": w.committed_percent, "hours_to_reset": w.hours_to_reset,
                        "slack_mean": w.slack_mean, "slack_sd": w.slack_sd,
                    })),
                    "size_p50_list_usd": supply.task.map(|t| t.log_mean.exp()),
                    "usd_per_million_output_equivalent_tokens": normalized,
                })
            }).collect::<Vec<_>>(),
        })));
    }
}

async fn load_launches(db: &LocalDb, start: i64, end: i64) -> DbResult<Vec<Launch>> {
    db.query_all(
        "SELECT id, COALESCE(started_at, created_at), agent_config_id, selection
         FROM jobs WHERE selection IS NOT NULL AND COALESCE(started_at, created_at) >= ?1
           AND COALESCE(started_at, created_at) < ?2
         ORDER BY COALESCE(started_at, created_at), id",
        (start, end),
        |row| {
            Ok(Launch {
                id: row.text(0)?,
                at: row.i64(1)?,
                role: row.opt_text(2)?,
                selection: serde_json::from_str(&row.text(3)?).ok(),
            })
        },
    )
    .await
}

async fn load_evidence(db: &LocalDb, start: i64, end: i64) -> DbResult<Evidence> {
    let plans = db
        .query_all(
            "SELECT account_id, provider, plan_key, started_at, ended_at
         FROM subscription_periods WHERE started_at < ?2 AND (ended_at IS NULL OR ended_at >= ?1)
         ORDER BY account_id, started_at",
            (start, end),
            |r| {
                Ok(PlanSpan {
                    account: r.text(0)?,
                    provider: r.text(1)?,
                    plan: r.opt_text(2)?,
                    started_at: r.i64(3)?,
                    ended_at: r.opt_i64(4)?,
                })
            },
        )
        .await?;
    let rows = db
        .query_all(
            "SELECT account_id, captured_at, window_id, window_name, scope, scope_target,
                remaining_percent, window_duration_mins, resets_at
         FROM usage_window_readings WHERE captured_at >= ?1 AND captured_at < ?2
         ORDER BY captured_at, id",
            (start - 60 * DAY, end),
            |r| {
                let remaining = r.f64(6)?;
                Ok((
                    r.text(0)?,
                    Reading {
                        at: r.i64(1)?,
                        window: ProviderUsageWindow {
                            id: r.text(2)?,
                            label: r.text(3)?,
                            scope: match r.text(4)?.as_str() {
                                "session" => ProviderUsageScope::Session,
                                "weekly" => ProviderUsageScope::Weekly,
                                "rolling_window" => ProviderUsageScope::RollingWindow,
                                _ => ProviderUsageScope::Custom,
                            },
                            scope_target: r.opt_text(5)?,
                            remaining_percent: remaining,
                            used_percent: 100.0 - remaining,
                            window_duration_mins: r.opt_i64(7)?.and_then(|v| i32::try_from(v).ok()),
                            resets_at: r.opt_i64(8)?,
                            reset_at_text: None,
                        },
                    },
                ))
            },
        )
        .await?;
    let mut readings = BTreeMap::<String, Vec<Reading>>::new();
    for (id, reading) in rows {
        readings.entry(id).or_default().push(reading);
    }
    let assignments = db
        .query_all(
            "SELECT s.job_id, s.account_id, MIN(r.started_at) AS assigned_at, j.model, j.agent_config_id
         FROM sessions s JOIN jobs j ON j.id = s.job_id
         JOIN runs r ON r.session_id = s.id
         WHERE s.account_id IS NOT NULL AND r.started_at < ?2
         GROUP BY s.id, s.job_id, s.account_id, j.model, j.agent_config_id
         HAVING MIN(r.started_at) >= ?1
         ORDER BY assigned_at, s.id",
            (start - 31 * DAY, end),
            |r| {
                Ok(Assignment {
                    job: r.text(0)?,
                    value: CommittedAssignment {
                        account_id: r.text(1)?,
                        assigned_at: r.i64(2)?,
                        model: r.opt_text(3)?.unwrap_or_default(),
                        role: r.opt_text(4)?,
                    },
                })
            },
        )
        .await?;
    Ok(Evidence {
        plans,
        readings,
        assignments,
    })
}

#[derive(Default)]
struct Calibration {
    labels: usize,
    scored: usize,
    covered: usize,
    absolute_log_error: f64,
    absolute_error_usd: f64,
}

impl Calibration {
    fn observe(&mut self, actual_usd: f64, estimate: Option<SizeEstimate>) {
        self.labels += 1;
        let Some(estimate) = estimate else { return };
        let delta = actual_usd.ln() - estimate.log_mean;
        self.scored += 1;
        self.covered += usize::from(delta.abs() <= Z90 * estimate.log_sd);
        self.absolute_log_error += delta.abs();
        self.absolute_error_usd += (actual_usd - estimate.log_mean.exp()).abs();
    }
    fn report(&self) -> Value {
        let average = |sum: f64| (self.scored > 0).then(|| sum / self.scored as f64);
        json!({
            "labels": self.labels, "scored": self.scored,
            "p50_mean_absolute_error_usd": average(self.absolute_error_usd),
            "p50_mean_absolute_log_error": average(self.absolute_log_error),
            "central_90_coverage": average(self.covered as f64),
        })
    }
}

fn size_holdout(model: &SupplyModel, samples: Vec<SizeSample>) -> Value {
    let mut roles = BTreeMap::<Option<String>, Calibration>::new();
    for sample in samples {
        let Some(family) = sample.family.as_deref() else {
            continue;
        };
        if !sample.list_usd.is_finite() || sample.list_usd <= 0.0 {
            continue;
        }
        let estimate = model
            .drain
            .rates
            .get(family)
            .copied()
            .or_else(|| rates(family))
            .and_then(|rates| model.sizes.estimate(sample.role.as_deref(), family, rates));
        roles
            .entry(sample.role)
            .or_default()
            .observe(sample.list_usd, estimate);
    }
    roles.into_iter().enumerate().map(|(i, (role, stats))| {
        json!({"role": if role.is_some() { format!("role-{i}") } else { "unset".into() }, "stats": stats.report()})
    }).collect::<Vec<_>>().into()
}

async fn replay_db(db: &LocalDb, end: i64) -> DbResult<Value> {
    let start = end - 7 * DAY;
    let launches = load_launches(db, start, end).await?;
    let evidence = load_evidence(db, start, end).await?;
    let mut daily = Vec::new();
    let mut replay = Replay::default();
    let mut holdout = Value::Null;
    for day in 0..7 {
        progress("fit and rank", day, 7);
        let as_of = start + day as i64 * DAY;
        let inputs = drain_inputs(db, as_of).await?;
        let drain = tokio::task::spawn_blocking(move || fit(&inputs))
            .await
            .map_err(|_| cairn_db::storage::DbError::internal("drain fit failed"))?;
        let fit_started = std::time::Instant::now();
        let sizes = task_sizes(db, as_of).await?;
        let size_fit_elapsed_ms = fit_started.elapsed().as_secs_f64() * 1000.0;
        let size_fit_samples = task_size_samples(db, as_of - 30 * DAY, as_of).await?.len();
        let model = SupplyModel {
            drain: Arc::new(drain),
            sizes,
        };
        if day == 0 {
            holdout = size_holdout(&model, task_size_samples(db, start, end).await?);
        }
        let first = launches.partition_point(|l| l.at < as_of);
        let last = launches.partition_point(|l| l.at < as_of + DAY);
        for launch in &launches[first..last] {
            replay_launch(&mut replay, launch, &evidence, &model);
        }
        daily.push(json!({
            "fit_as_of": as_of, "launch_rows": last - first,
            "fit_readings": model.drain.readings,
            "size_fit_samples": size_fit_samples,
            "size_fit_elapsed_ms": size_fit_elapsed_ms,
            "fit_windows": model.drain.windows.len(),
            "fit_window_samples": model.drain.windows.iter().map(|w| w.samples).sum::<usize>(),
        }));
    }
    progress("fit and rank", 7, 7);
    Ok(json!({
        "start_inclusive": start, "end_exclusive": end,
        "daily_fits": daily, "model_replay": replay.report(), "size_holdout_by_anonymized_role": holdout,
        "limits": [
            "Sensitivity replay, not a recreation of historical choices. Historical credentials, holds, pins, account ordering, project overrides, and mutable waiting transitions are unavailable.",
            "Candidates are recorded-eligible models in the recorded band only. Claude and Codex account proxies use active plan spans and the latest recorded point per window as of launch. Unchanged readings are deduplicated in storage. The ranker accepts one capture time per account, so replay conservatively uses the oldest selected point for debits.",
            "A stale window is a recorded point at least 24h old or no longer live; a dark account has no point in the supplied history as of launch. Deduplication means an old observation does not prove the live probe was stale.",
            "The launch clock is jobs.started_at, falling back to created_at; substitutions and role/model mutations cannot be dated exactly. Committed session assignments use each session's first started run, not its creation time. They are partial evidence, not reconstructed queue demand.",
            "Current bundled list prices proxy historical catalog rates for metered offers; built-in provider order proxies historical ordering.",
            "Only fully priced, reconstructed bands enter comparisons. Signed dollars and signed USD per million output-equivalent tokens compare the same projected account per model; equivalent tokens are predicted base-list spend divided by the model's base output rate.",
            "Holdout labels are production family list-cost samples for completed jobs in the seven days after the first fit. Samples without rates for prediction are counted but not scored; role labels are anonymized."
        ],
    }))
}

fn specimen(path: &Path) -> Result<PathBuf, &'static str> {
    if !path.is_absolute() {
        return Err("specimen path must be absolute");
    }
    let path = path.canonicalize().map_err(|_| "cannot resolve specimen")?;
    let live = cairn_common::paths::os_home_dir().is_some_and(|home| {
        [
            ".cairn",
            ".cairn-dev",
            "Library/Application Support/com.cairn.desktop",
            ".local/share/cairn",
        ]
        .into_iter()
        .any(|root| path.starts_with(home.join(root)))
    });
    if live || !path.is_file() {
        return Err(
            "provide an authorized offline database specimen outside live Cairn directories",
        );
    }
    Ok(path)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), &'static str> {
    let mut args = std::env::args_os().skip(1);
    let usage = "usage: historical_supply_replay /absolute/authorized/specimen.db <end-utc-midnight-unix-seconds> (the offline specimen must be disposable and have compatible replay tables)";
    let path = args.next().ok_or(usage)?;
    let end: i64 = args
        .next()
        .and_then(|a| a.to_str()?.parse().ok())
        .ok_or(usage)?;
    if args.next().is_some()
        || end < 90 * DAY
        || end % DAY != 0
        || end > chrono::Utc::now().timestamp()
    {
        return Err(usage);
    }
    let path = specimen(Path::new(&path))?;
    let db = LocalDb::open(path)
        .await
        .map_err(|_| "cannot open offline database specimen")?;
    let result = replay_db(&db, end)
        .await
        .map_err(|_| "replay failed; verify the specimen schema and integrity")?;
    println!(
        "{}",
        serde_json::to_string_pretty(&result).map_err(|_| "cannot serialize report")?
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires an explicitly authorized offline specimen"]
    async fn authorized_specimen() {
        let path = std::env::var_os("CAIRN_REPLAY_SPECIMEN").expect("CAIRN_REPLAY_SPECIMEN");
        let end = std::env::var("CAIRN_REPLAY_END")
            .expect("CAIRN_REPLAY_END")
            .parse()
            .expect("UTC midnight in Unix seconds");
        let path = specimen(Path::new(&path)).expect("authorized offline specimen");
        let db = LocalDb::open(path).await.expect("open offline specimen");
        let report = replay_db(&db, end).await.expect("replay offline specimen");
        println!("{report}");
    }

    #[tokio::test]
    async fn migrated_specimen_exercises_daily_fits_signed_ranking_and_holdout() {
        let dir = tempfile::tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(dir.path().join("specimen.db"))
            .await
            .unwrap();
        let start = 100 * DAY;
        let end = start + 7 * DAY;
        let selection = json!({
            "band": "lg",
            "chosen": {"backend": "claude", "model": "claude-opus-5-5"},
            "candidates": [
                {"band": "lg", "model": "claude/claude-opus-5-5", "class": "metered"},
                {"band": "lg", "model": "claude/claude-haiku-4-5", "class": "metered"},
                {"band": "lg", "model": "unknown/never-eligible"},
                {"band": "sm", "model": "unknown/lower-band", "class": "metered"}
            ],
        });
        db.execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('proj', 'default', 'Proj', 'PRJ', '/tmp/specimen', 1, 1);
             INSERT INTO jobs(id, project_id, status, model, node_name, agent_config_id,
                              created_at, updated_at, started_at, completed_at, selection)
             VALUES ('train-private-id','proj','running','claude-opus-5-5','builder','private-role',1,1,1,{train},NULL),
                    ('launch-private-id','proj','running','claude-opus-5-5','builder','private-role',1,1,{launch},{holdout},'{selection}'),
                    ('boundary','proj','running','claude-opus-5-5','builder','private-role',1,1,{end},NULL,'{{}}');
             INSERT INTO sessions(id, job_id, account_id, created_at, updated_at)
             VALUES ('queued-session','train-private-id','private-account',1,1);
             INSERT INTO runs(id, session_id, started_at, created_at, updated_at)
             VALUES ('retry','queued-session',{launch},1,1),
                    ('first-start','queued-session',{first_run},1,1),
                    ('never-started','queued-session',NULL,1,1);
             INSERT INTO token_rollup(id,bucket_start,run_id,job_id,backend,model,input_tokens,output_tokens,token_event_count)
             VALUES ('train-rollup',{train_hour},'train','train-private-id','claude','claude-opus-5-5',1000,100000,1),
                    ('holdout-rollup',{holdout_hour},'holdout','launch-private-id','claude','claude-opus-5-5',1000,500000,1);",
            train = start - 200,
            train_hour = start - 3600,
            launch = start + 3600,
            first_run = start + 1800,
            holdout = start + 11_000,
            holdout_hour = start + 7200,
        )).await.unwrap();

        let reading_at = start + 900;
        let evidence = load_evidence(&db, start, end).await.unwrap();
        assert_eq!(evidence.assignments.len(), 1);
        let assigned_at = evidence.assignments[0].value.assigned_at;
        assert_eq!(assigned_at, start + 1800);
        assert!(assigned_at >= reading_at && assigned_at < start + 3600);

        let report = replay_db(&db, end).await.unwrap();
        assert_eq!(report["daily_fits"].as_array().unwrap().len(), 7);
        assert_eq!(report["daily_fits"][0]["fit_as_of"], start);
        assert_eq!(report["daily_fits"][6]["fit_as_of"], end - DAY);
        let replay = &report["model_replay"];
        assert_eq!(replay["counts"]["launch_rows"], 1);
        assert_eq!(replay["counts"]["comparable_launches"], 1);
        assert_eq!(replay["counts"]["normalized_comparable_launches"], 1);
        assert_eq!(replay["counts"]["changed_choices"], 1);
        assert_eq!(replay["transitions"][0]["band"], "lg");
        assert_eq!(replay["transitions"][0]["from"], "claude/claude-opus-5.5");
        assert_eq!(replay["transitions"][0]["to"], "claude/claude-haiku-4.5");
        assert_eq!(replay["examples"][0]["offers"][1]["size_samples"], 1);
        let stats = &report["size_holdout_by_anonymized_role"][0]["stats"];
        assert_eq!(stats["labels"], 1);
        assert_eq!(stats["scored"], 1);
        assert!(stats["p50_mean_absolute_error_usd"].as_f64().unwrap() > 7.9);
        assert!(!report.to_string().contains("private"));
    }

    #[test]
    fn future_readings_cannot_rescue_an_exhausted_historical_offer() {
        let now = 100 * DAY;
        let reading = |at, remaining_percent| Reading {
            at,
            window: ProviderUsageWindow {
                id: "weekly_all".into(),
                label: "Week".into(),
                scope: ProviderUsageScope::Weekly,
                scope_target: None,
                used_percent: 100.0 - remaining_percent,
                remaining_percent,
                resets_at: Some(now + DAY),
                reset_at_text: None,
                window_duration_mins: Some(10080),
            },
        };
        let evidence = Evidence {
            plans: vec![PlanSpan {
                account: "private-account".into(),
                provider: "claude".into(),
                plan: Some("max_5x".into()),
                started_at: now - DAY,
                ended_at: None,
            }],
            readings: BTreeMap::from([(
                "private-account".into(),
                vec![reading(now - 1, 0.0), reading(now + 1, 100.0)],
            )]),
            assignments: Vec::new(),
        };
        let selection = serde_json::from_value(json!({
            "band": "lg",
            "chosen": {"backend": "claude", "model": "claude-opus-5-5"},
            "candidates": [{"band": "lg", "model": "claude/claude-opus-5-5", "class": "headroom"}],
        }))
        .unwrap();
        let mut replay = Replay::default();
        replay_launch(
            &mut replay,
            &Launch {
                id: "private-id".into(),
                role: None,
                at: now,
                selection: Some(selection),
            },
            &evidence,
            &SupplyModel {
                drain: Arc::default(),
                sizes: Default::default(),
            },
        );
        assert_eq!(replay.counts["refused_offers"], 1);
        assert_eq!(replay.counts["partially_reconstructed_band"], 1);
        assert!(!replay.counts.contains_key("comparable_launches"));
    }
}
