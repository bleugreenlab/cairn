use std::collections::BTreeMap;

use cairn_db::storage::{DbResult, LocalDb, RowExt};
use cairn_models_types::drain::{family_of, Components, ContextBasis, SizeSample, TaskSizes};

use crate::{pricing, queries};

const HORIZON: i64 = 30 * 86_400;
type ContextKey = (Option<String>, Option<String>);
type ContextHours = BTreeMap<ContextKey, BTreeMap<i64, (f64, i64)>>;

fn keys(role: &Option<String>, family: &Option<String>) -> impl Iterator<Item = ContextKey> {
    let mut keys = vec![(None, None)];
    if role.is_some() {
        keys.push((role.clone(), None));
    }
    if family.is_some() {
        keys.push((None, family.clone()));
    }
    if role.is_some() && family.is_some() {
        keys.push((role.clone(), family.clone()));
    }
    keys.into_iter()
}

fn median(values: &mut [(f64, i64)]) -> Option<f64> {
    values.sort_by(|a, b| a.0.total_cmp(&b.0));
    let count = values.iter().map(|(_, n)| n).sum::<i64>();
    let at_rank = |rank| {
        let mut through = 0;
        values.iter().find_map(|&(value, n)| {
            through += n;
            (rank < through).then_some(value)
        })
    };
    Some((at_rank((count - 1) / 2)? + at_rank(count / 2)?) / 2.0)
}

async fn rollup_samples(
    db: &LocalDb,
    since: i64,
    now: i64,
) -> DbResult<(Vec<SizeSample>, ContextHours)> {
    let rows = db.query_all(
        "SELECT j.id, j.agent_config_id, tr.backend, tr.model, tr.token_event_count, tr.bucket_start,
                tr.input_tokens, tr.cache_read_tokens, tr.cache_create_tokens, tr.output_tokens,
                tr.long_input_tokens, tr.long_cache_read_tokens, tr.long_cache_create_tokens, tr.long_output_tokens
         FROM token_rollup tr JOIN jobs j ON j.id = tr.job_id
         WHERE j.completed_at > ?1 AND j.completed_at <= ?2
           AND tr.token_event_count > 0 AND tr.bucket_start <= (j.completed_at / 3600) * 3600
           AND tr.bucket_start < (?2 / 3600) * 3600
         ORDER BY j.id, tr.bucket_start, tr.id",
        (since, now),
        |row| Ok((row.text(0)?, row.opt_text(1)?, row.text(2)?, row.opt_text(3)?, row.i64(4)?, row.i64(5)?, queries::usage_at(row, 6)?)),
    ).await?;
    let mut jobs = BTreeMap::new();
    let mut hourly = ContextHours::new();
    for (job, role, backend, model, count, hour, usage) in rows {
        let model = model.as_deref();
        let family = model.and_then(|m| {
            pricing::canonical_model(&backend, m)
                .and_then(family_of)
                .or_else(|| family_of(m))
        });
        let all = usage.all;
        let tokens = Components::from_array([
            all.input as f64,
            all.cache_read as f64,
            all.cache_create as f64,
            all.output as f64,
        ]);
        let sample = jobs
            .entry((job, family.clone()))
            .or_insert_with(|| SizeSample {
                role: role.clone(),
                family: family.clone(),
                tokens: Components::default(),
                list_usd: 0.0,
            });
        sample.tokens.add(&tokens);
        sample.list_usd += pricing::cost_usd(&backend, model, &usage);
        for key in keys(&role, &family) {
            let bucket = hourly.entry(key).or_default().entry(hour).or_default();
            bucket.0 += tokens.cache_read + tokens.cache_write;
            bucket.1 += count;
        }
    }
    let mut pooled_jobs = BTreeMap::new();
    let mut samples = Vec::with_capacity(jobs.len());
    for ((job, _), sample) in jobs {
        let pooled = pooled_jobs.entry(job).or_insert_with(|| SizeSample {
            role: sample.role.clone(),
            family: None,
            tokens: Components::default(),
            list_usd: 0.0,
        });
        pooled.tokens.add(&sample.tokens);
        if sample.family.is_some() {
            samples.push(sample);
        }
    }
    samples.extend(pooled_jobs.into_values());
    Ok((samples, hourly))
}

pub async fn task_size_samples(db: &LocalDb, since: i64, now: i64) -> DbResult<Vec<SizeSample>> {
    Ok(rollup_samples(db, since, now).await?.0)
}

pub async fn task_sizes(db: &LocalDb, now: i64) -> DbResult<TaskSizes> {
    let since = now.saturating_sub(HORIZON);
    let (samples, hourly) = rollup_samples(db, since, now).await?;
    let context = hourly
        .into_iter()
        .filter_map(|(key, buckets)| {
            let mut proxy: Vec<_> = buckets
                .into_values()
                .map(|(tokens, n)| (tokens / n as f64, n))
                .collect();
            Some((key, (median(&mut proxy)?, ContextBasis::HourlyMeanProxy)))
        })
        .collect();
    Ok(TaskSizes::fit(&samples, context))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proxy_weights_hourly_means_by_event_count() {
        assert_eq!(median(&mut [(1000.0, 1), (5.0, 10), (50.0, 1)]), Some(5.0));
        assert_eq!(median(&mut [(100.0, 2), (0.0, 2)]), Some(50.0));
    }
}
