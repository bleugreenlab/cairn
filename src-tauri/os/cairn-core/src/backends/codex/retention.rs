use std::collections::BTreeMap;
use std::fmt::Display;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_core_base::storage::{run_db_blocking, LocalDb};
use cairn_domain::conversation_retention::Tally;
use cairn_models::session::codex::retention::{
    plan_retention, prune_codex_home, scan_threads, RetentionPlan, RetentionReport, RetentionStop,
};

use crate::backends::conversation_retention::facts_across;

pub(crate) const PASS_BUDGET: Duration = Duration::from_secs(10 * 60);

pub(crate) const BACKLOG_INTERVAL: Duration = Duration::from_secs(30 * 60);

pub(crate) const STEADY_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

#[doc(hidden)]
pub async fn plan_pass(
    dbs: &[Arc<LocalDb>],
    home: PathBuf,
    now: i64,
) -> Result<RetentionPlan, String> {
    let scan = tokio::task::spawn_blocking(move || {
        scan_threads(&home).map_err(|error| format!("could not scan {}: {error}", home.display()))
    })
    .await
    .map_err(|error| format!("the scan ended abnormally: {error}"))??;
    let ids: Vec<String> = scan
        .threads
        .iter()
        .map(|thread| thread.thread_id.clone())
        .collect();
    let facts = facts_across(dbs, &ids)
        .await
        .map_err(|error| format!("Cairn's session record could not be read: {error}"))?;
    Ok(plan_retention(scan, &facts, now))
}

#[doc(hidden)]
pub async fn execute_pass(
    dbs: Vec<Arc<LocalDb>>,
    codex: String,
    plan: RetentionPlan,
    budget: Duration,
) -> Result<RetentionReport, String> {
    tokio::task::spawn_blocking(move || {
        let started = Instant::now();
        let mut facts_now = |thread: &str| {
            let (dbs, ids) = (dbs.clone(), [thread.to_string()]);
            run_db_blocking(move || async move {
                facts_across(&dbs, &ids)
                    .await
                    .map(|mut facts| facts.remove(&ids[0]).unwrap_or_default())
            })
        };
        let mut report = prune_codex_home(&codex, &plan, &mut facts_now, budget);
        report.elapsed = started.elapsed();
        report
    })
    .await
    .map_err(|error| format!("the pass ended abnormally: {error}"))
}

fn mib(bytes: u64) -> String {
    format!("{:.1} MiB", bytes as f64 / (1024.0 * 1024.0))
}

fn by_reason<K: Display>(tallies: &BTreeMap<K, Tally>) -> String {
    if tallies.is_empty() {
        return "none".to_string();
    }
    tallies
        .iter()
        .map(|(why, tally)| format!("{why} {} ({})", tally.count, mib(tally.bytes)))
        .collect::<Vec<_>>()
        .join(", ")
}

#[doc(hidden)]
pub fn summary(report: &RetentionReport) -> String {
    let deletable: Tally = report.deletable.values().copied().sum();
    format!(
        "Codex home retention: {} threads ({}) scanned; kept {}; {} deletable ({}): {}; \
         deleted {}, already gone {}, live again {}, written since the scan {}, held by Codex {}, \
         refused {}, not reached {}; reclaimed {} in {:.1}s",
        report.scanned.count,
        mib(report.scanned.bytes),
        by_reason(&report.kept),
        deletable.count,
        mib(deletable.bytes),
        by_reason(&report.deletable),
        report.deleted,
        report.already_gone,
        report.live_again,
        report.changed_since_scan,
        report.held,
        report.refused,
        report.remaining,
        mib(report.reclaimed_bytes),
        report.elapsed.as_secs_f64(),
    )
}

pub(crate) fn log_report(report: &RetentionReport) {
    let summary = summary(report);
    match &report.stopped {
        None => log::info!("{summary}"),
        Some(RetentionStop::Budget) => {
            log::info!("{summary}; budget spent, the rest follows in the next pass")
        }
        Some(RetentionStop::Refusals(count)) => log::warn!(
            "{summary}; stopped after {count} refusals in a row: {:?}",
            report.refusal_samples
        ),
        Some(RetentionStop::Record(reason)) => {
            log::warn!("{summary}; stopped: Cairn's session record could not be read: {reason}")
        }
        Some(RetentionStop::Server(reason)) => log::warn!("{summary}; stopped: {reason}"),
    }
    if report.refused > 0 && !matches!(report.stopped, Some(RetentionStop::Refusals(_))) {
        log::info!(
            "Codex home retention refusals: {:?}",
            report.refusal_samples
        );
    }
}
