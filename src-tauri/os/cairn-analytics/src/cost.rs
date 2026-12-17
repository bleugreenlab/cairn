use std::collections::HashMap;

use cairn_db::storage::{DbResult, LocalDb};

use super::pricing::{self, TieredUsage};
use super::queries;
use super::subscriptions;
use super::types::{
    BackendCostPoint, Bucket, CostPoint, EffectiveCostPoint, ProjectCost, Scope, TimeRange,
};

pub(super) fn exact_or_priced(
    backend: &str,
    model: Option<&str>,
    unmetered_usage: &TieredUsage,
    exact_cost: f64,
) -> f64 {
    exact_cost + pricing::cost_usd(backend, model, unmetered_usage)
}

fn group_cost(row: &queries::CostComponentRow) -> f64 {
    exact_or_priced(
        &row.backend,
        row.model.as_deref(),
        &row.unmetered_usage,
        row.exact_cost,
    )
}

#[derive(Debug, Clone, PartialEq)]
pub struct ProviderModelCost {
    pub model: String,
    pub cost_usd: f64,
    pub billable_tokens: i64,
    pub runs: i64,
}

pub async fn cost_timeseries(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<CostPoint>> {
    let rows = queries::cost_components(db, scope, range, bucket).await?;
    let mut buckets: HashMap<i64, (f64, i64)> = HashMap::new();
    for row in &rows {
        let entry = buckets.entry(row.bucket_start).or_insert((0.0, 0));
        entry.0 += group_cost(row);
        entry.1 += row.billable;
    }
    let mut points: Vec<CostPoint> = buckets
        .into_iter()
        .map(|(bucket_start, (cost_usd, billable_tokens))| CostPoint {
            bucket_start,
            cost_usd,
            billable_tokens,
        })
        .collect();
    points.sort_by_key(|p| p.bucket_start);
    Ok(points)
}

pub async fn cost_by_backend_timeseries(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<BackendCostPoint>> {
    let rows = queries::cost_components(db, scope, range, bucket).await?;
    let mut buckets: HashMap<(i64, String), (f64, i64)> = HashMap::new();
    for row in &rows {
        let entry = buckets
            .entry((row.bucket_start, row.backend.clone()))
            .or_insert((0.0, 0));
        entry.0 += group_cost(row);
        entry.1 += row.billable;
    }
    let mut points: Vec<BackendCostPoint> = buckets
        .into_iter()
        .map(
            |((bucket_start, backend), (cost_usd, billable_tokens))| BackendCostPoint {
                bucket_start,
                backend,
                cost_usd,
                billable_tokens,
            },
        )
        .collect();
    points.sort_by(|a, b| {
        a.bucket_start
            .cmp(&b.bucket_start)
            .then_with(|| a.backend.cmp(&b.backend))
    });
    Ok(points)
}

pub async fn cost_by_project(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<ProjectCost>> {
    let rows = queries::cost_by_project(db, scope, range).await?;
    let mut by_project: HashMap<String, (String, f64, i64)> = HashMap::new();
    for row in &rows {
        let cost = exact_or_priced(
            &row.backend,
            row.model.as_deref(),
            &row.unmetered_usage,
            row.exact_cost,
        );
        let entry = by_project
            .entry(row.project_id.clone())
            .or_insert_with(|| (row.project_name.clone(), 0.0, 0));
        entry.1 += cost;
        entry.2 += row.billable;
    }
    let mut out: Vec<ProjectCost> = by_project
        .into_iter()
        .map(
            |(project_id, (project_name, cost_usd, billable_tokens))| ProjectCost {
                project_id,
                project_name,
                cost_usd,
                billable_tokens,
            },
        )
        .collect();
    out.sort_by(|a, b| {
        b.cost_usd
            .partial_cmp(&a.cost_usd)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    Ok(out)
}

pub async fn provider_model_costs(
    db: &LocalDb,
    backend: &str,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<ProviderModelCost>> {
    let rows = queries::provider_model_components(db, backend, scope, range).await?;
    let mut costs: Vec<ProviderModelCost> = rows
        .into_iter()
        .map(|row| {
            let cost_usd = exact_or_priced(
                backend,
                row.model.as_deref(),
                &row.unmetered_usage,
                row.exact_cost,
            );
            let model = row
                .model
                .filter(|m| !m.is_empty())
                .unwrap_or_else(|| "unknown".to_string());
            ProviderModelCost {
                model,
                cost_usd,
                billable_tokens: row.billable,
                runs: row.runs,
            }
        })
        .collect();
    costs.sort_by(|a, b| {
        b.cost_usd
            .partial_cmp(&a.cost_usd)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    Ok(costs)
}

fn month_floor(epoch: i64) -> i64 {
    use chrono::{Datelike, TimeZone, Utc};
    let Some(dt) = Utc.timestamp_opt(epoch, 0).single() else {
        return 0;
    };
    Utc.with_ymd_and_hms(dt.year(), dt.month(), 1, 0, 0, 0)
        .single()
        .map(|d| d.timestamp())
        .unwrap_or(0)
}

fn current_month_start() -> i64 {
    month_floor(chrono::Utc::now().timestamp())
}

fn split_effective(
    effective: f64,
    input_list: f64,
    output_list: f64,
    input_tokens: i64,
    output_tokens: i64,
) -> (f64, f64) {
    let list_denom = input_list + output_list;
    let frac_in = if list_denom > 0.0 {
        input_list / list_denom
    } else {
        let tok_denom = input_tokens + output_tokens;
        if tok_denom > 0 {
            input_tokens as f64 / tok_denom as f64
        } else {
            0.0
        }
    };
    (effective * frac_in, effective * (1.0 - frac_in))
}

fn next_month(month_start: i64) -> i64 {
    use chrono::{Datelike, TimeZone, Utc};
    let Some(dt) = Utc.timestamp_opt(month_start, 0).single() else {
        return month_start;
    };
    let (year, month) = if dt.month() == 12 {
        (dt.year() + 1, 1)
    } else {
        (dt.year(), dt.month() + 1)
    };
    Utc.with_ymd_and_hms(year, month, 1, 0, 0, 0)
        .single()
        .map(|d| d.timestamp())
        .unwrap_or(month_start)
}

pub async fn effective_cost(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<EffectiveCostPoint>> {
    let periods = subscriptions::plan_periods(db).await?;
    let workspace = Scope::new(None);
    let workspace_rows = queries::cost_components(db, &workspace, range, Bucket::Month).await?;
    let scoped_rows = queries::cost_components(db, scope, range, bucket).await?;

    let mut workspace_cost: HashMap<(i64, String), f64> = HashMap::new();
    for row in &workspace_rows {
        *workspace_cost
            .entry((row.bucket_start, row.backend.clone()))
            .or_default() += group_cost(row);
    }

    #[derive(Default)]
    struct FineAgg {
        cost: f64,
        billable: i64,
        input_tokens: i64,
        output_tokens: i64,
        input_list: f64,
        output_list: f64,
    }
    let mut fine: HashMap<(i64, String), FineAgg> = HashMap::new();
    for row in &scoped_rows {
        let model = row.model.as_deref();
        let input_list = pricing::cost_usd(&row.backend, model, &row.usage.input_side());
        let output_list = pricing::cost_usd(&row.backend, model, &row.usage.output_side());
        let entry = fine
            .entry((row.bucket_start, row.backend.clone()))
            .or_default();
        entry.cost += group_cost(row);
        entry.billable += row.billable;
        entry.input_tokens += row.usage.all.prompt();
        entry.output_tokens += row.usage.all.output;
        entry.input_list += input_list;
        entry.output_list += output_list;
    }

    let current_month = current_month_start();
    let mut months: HashMap<(i64, String), subscriptions::MonthSubscriptions> = HashMap::new();
    let mut points: Vec<EffectiveCostPoint> = fine
        .into_iter()
        .map(|((bucket_start, backend), agg)| {
            let month_start = month_floor(bucket_start);
            let workspace_list = workspace_cost
                .get(&(month_start, backend.clone()))
                .copied()
                .unwrap_or(0.0);
            let month = months
                .entry((month_start, backend.clone()))
                .or_insert_with(|| {
                    subscriptions::month_subscriptions(
                        &periods,
                        &backend,
                        month_start,
                        next_month(month_start),
                    )
                })
                .clone();
            let provisional = month_start == current_month;
            let metered = !month.any();

            let (ratio, effective_cost) = match month.paid {
                _ if metered => (Some(1.0), agg.cost),
                Some(paid) if workspace_list > 0.0 => {
                    let ratio = paid / workspace_list;
                    (Some(ratio), agg.cost * ratio)
                }
                Some(_) => (None, 0.0),
                None => (None, agg.cost),
            };
            let (effective_input_cost, effective_output_cost) = split_effective(
                effective_cost,
                agg.input_list,
                agg.output_list,
                agg.input_tokens,
                agg.output_tokens,
            );
            EffectiveCostPoint {
                month_start,
                bucket_start,
                backend,
                metered,
                provisional,
                subscription_cost: month.paid,
                plans: month.plans,
                unpriced_accounts: month.unpriced,
                list_cost: workspace_list,
                scoped_cost: agg.cost,
                ratio,
                effective_cost,
                billable_tokens: agg.billable,
                input_tokens: agg.input_tokens,
                output_tokens: agg.output_tokens,
                effective_input_cost,
                effective_output_cost,
            }
        })
        .collect();
    points.sort_by(|a, b| {
        a.bucket_start
            .cmp(&b.bucket_start)
            .then_with(|| a.backend.cmp(&b.backend))
    });
    Ok(points)
}
