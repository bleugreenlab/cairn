use std::collections::HashMap;

use cairn_db::storage::{DbResult, LocalDb};

use super::cost::exact_or_priced;
use super::pricing;
use super::queries;
use super::roles::normalize_role;
use super::types::{
    Bucket, EconomicsRow, IssueLeadTimePoint, MergedPrEconomics, ModelRoleEconomics,
    PrCostTrendPoint, PrEconomicsRow, Scope, TimeRange,
};

#[derive(Default)]
struct Acc {
    billable: i64,
    cost: f64,
    runs: i64,
    input: i64,
    cache_read: i64,
    cache_create: i64,
    output: i64,
    thinking: i64,
}

impl Acc {
    fn add(&mut self, row: &queries::GranularRow, cost: f64) {
        self.billable += row.billable;
        self.cost += cost;
        self.runs += row.runs;
        self.input += row.usage.all.input;
        self.cache_read += row.usage.all.cache_read;
        self.cache_create += row.usage.all.cache_create;
        self.output += row.usage.all.output;
        self.thinking += row.thinking;
    }
}

fn finalize(map: HashMap<String, Acc>) -> Vec<EconomicsRow> {
    let mut rows: Vec<EconomicsRow> = map
        .into_iter()
        .map(|(key, a)| {
            let total_input = a.input + a.cache_read + a.cache_create;
            let cache_hit_ratio = if total_input > 0 {
                a.cache_read as f64 / total_input as f64
            } else {
                0.0
            };
            let thinking_share = if a.output > 0 {
                a.thinking as f64 / a.output as f64
            } else {
                0.0
            };
            EconomicsRow {
                key,
                billable_tokens: a.billable,
                cost_usd: a.cost,
                runs: a.runs,
                input_tokens: a.input,
                cache_read_tokens: a.cache_read,
                cache_create_tokens: a.cache_create,
                output_tokens: a.output,
                thinking_tokens: a.thinking,
                cache_hit_ratio,
                thinking_share,
            }
        })
        .collect();
    rows.sort_by_key(|row| std::cmp::Reverse(row.billable_tokens));
    rows
}

#[derive(Default)]
struct PrAcc {
    pr_count: i64,
    cost: f64,
    billable: i64,
    lines: i64,
}

impl PrAcc {
    fn add(&mut self, row: &queries::MergedPrEconRow, cost: f64) {
        self.pr_count += row.pr_count;
        self.cost += cost;
        self.billable += row.billable;
        self.lines += row.lines;
    }
}

fn finalize_pr(map: HashMap<String, PrAcc>) -> Vec<PrEconomicsRow> {
    let mut rows: Vec<PrEconomicsRow> = map
        .into_iter()
        .map(|(key, a)| {
            let cost_per_pr = if a.pr_count > 0 {
                a.cost / a.pr_count as f64
            } else {
                0.0
            };
            let tokens_per_pr = if a.pr_count > 0 {
                a.billable as f64 / a.pr_count as f64
            } else {
                0.0
            };
            let tokens_per_line = if a.lines > 0 {
                a.billable as f64 / a.lines as f64
            } else {
                0.0
            };
            PrEconomicsRow {
                key,
                pr_count: a.pr_count,
                cost_usd: a.cost,
                billable_tokens: a.billable,
                lines_changed: a.lines,
                cost_per_pr,
                tokens_per_pr,
                tokens_per_line,
            }
        })
        .collect();
    rows.sort_by(|a, b| {
        b.cost_usd
            .partial_cmp(&a.cost_usd)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    rows
}

pub async fn model_role_economics(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<ModelRoleEconomics> {
    let rows = queries::economics_granular(db, scope, range).await?;
    let mut by_model: HashMap<String, Acc> = HashMap::new();
    let mut by_role: HashMap<String, Acc> = HashMap::new();
    for row in &rows {
        let cost = exact_or_priced(
            &row.backend,
            row.model.as_deref(),
            &row.unmetered_usage,
            row.exact_cost,
        );
        let model_key = row
            .model
            .clone()
            .filter(|m| !m.is_empty())
            .unwrap_or_else(|| "unknown".to_string());
        by_model.entry(model_key).or_default().add(row, cost);
        // WHY: Delegated jobs can use task titles as node names; those are not agent roles.
        by_role
            .entry(normalize_role(row.agent_config_id.as_deref()))
            .or_default()
            .add(row, cost);
    }
    Ok(ModelRoleEconomics {
        by_model: finalize(by_model),
        by_role: finalize(by_role),
        price_source_date: pricing::PRICE_SOURCE_DATE.to_string(),
    })
}

pub async fn merged_pr_economics(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<MergedPrEconomics> {
    let rows = queries::merged_pr_economics_rows(db, scope, range).await?;
    let mut by_model: HashMap<String, PrAcc> = HashMap::new();
    let mut by_role: HashMap<String, PrAcc> = HashMap::new();
    for row in &rows {
        let cost = exact_or_priced(
            &row.backend,
            row.model.as_deref(),
            &row.unmetered_usage,
            row.exact_cost,
        );
        let model_key = row
            .model
            .clone()
            .filter(|m| !m.is_empty())
            .unwrap_or_else(|| "unknown".to_string());
        by_model.entry(model_key).or_default().add(row, cost);
        by_role
            .entry(normalize_role(row.agent_config_id.as_deref()))
            .or_default()
            .add(row, cost);
    }
    Ok(MergedPrEconomics {
        by_model: finalize_pr(by_model),
        by_role: finalize_pr(by_role),
        price_source_date: pricing::PRICE_SOURCE_DATE.to_string(),
    })
}

pub async fn merged_pr_cost_trend(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
    bucket: Bucket,
) -> DbResult<Vec<PrCostTrendPoint>> {
    let rows = queries::merged_pr_cost_trend_rows(db, scope, range, bucket).await?;
    let mut buckets: HashMap<i64, (i64, f64, i64, i64)> = HashMap::new();
    for row in &rows {
        let cost = exact_or_priced(
            &row.backend,
            row.model.as_deref(),
            &row.unmetered_usage,
            row.exact_cost,
        );
        let e = buckets.entry(row.bucket_start).or_insert((0, 0.0, 0, 0));
        e.0 += row.pr_count;
        e.1 += cost;
        e.2 += row.billable;
        e.3 += row.lines;
    }
    let mut points: Vec<PrCostTrendPoint> = buckets
        .into_iter()
        .map(
            |(bucket_start, (pr_count, cost_usd, billable_tokens, lines_changed))| {
                PrCostTrendPoint {
                    bucket_start,
                    pr_count,
                    cost_usd,
                    billable_tokens,
                    lines_changed,
                }
            },
        )
        .collect();
    points.sort_by_key(|p| p.bucket_start);
    Ok(points)
}

pub async fn issue_lead_times(
    db: &LocalDb,
    scope: &Scope,
    range: &TimeRange,
) -> DbResult<Vec<IssueLeadTimePoint>> {
    let rows = queries::issue_lead_times(db, scope, range).await?;
    Ok(rows
        .into_iter()
        .map(|r| IssueLeadTimePoint {
            lead_seconds: r.lead_seconds,
            merged_at: r.merged_at,
        })
        .collect())
}
