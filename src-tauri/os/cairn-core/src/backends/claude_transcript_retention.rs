use std::time::Duration;

pub(crate) use cairn_session::backends::claude_transcript_retention::*;

pub(crate) const PASS_BUDGET: Duration = Duration::from_secs(5 * 60);

pub(crate) const BACKLOG_INTERVAL: Duration = Duration::from_secs(30 * 60);

pub(crate) const STEADY_INTERVAL: Duration = Duration::from_secs(6 * 60 * 60);

fn gib(bytes: u64) -> String {
    format!("{:.2} GiB", bytes as f64 / (1024.0 * 1024.0 * 1024.0))
}

pub(crate) fn event_detail(report: &RetentionReport) -> serde_json::Value {
    serde_json::json!({
        "dry_run": report.dry_run,
        "held_bytes": report.held_bytes(),
        "scanned": report.scanned,
        "ignored": report.ignored,
        "kept": report.kept,
        "candidates": report.candidates,
        "deleted_bytes": report.deleted.bytes,
        "deleted_records": report.deleted.count,
        "deleted_files": report.deleted_files,
        "orphans_deleted": report.orphans_deleted,
        "already_gone": report.already_gone,
        "changed_since_walk": report.changed_since_walk,
        "failed": report.failed,
        "failure_samples": report.failure_samples,
        "remaining": report.remaining,
        "stopped_on_budget": report.stopped_on_budget,
        "elapsed_ms": report.elapsed.as_millis() as u64,
    })
}

pub(crate) fn summary(report: &RetentionReport) -> String {
    let kept = report
        .kept
        .iter()
        .map(|(why, tally)| format!("{why} {} ({})", tally.count, gib(tally.bytes)))
        .collect::<Vec<_>>()
        .join(", ");
    let candidates = report.candidate_tally();
    format!(
        "Claude transcript retention{}: {} records ({}) scanned, {} other names ({}) ignored; kept {kept}; \
         {} judged reclaimable ({}): deleted {} ({}, {} orphans), already gone {}, written since the walk {}, \
         failed {}, not reached {}; {} held, in {:.1}s",
        if report.dry_run { " (dry run)" } else { "" },
        report.scanned.count,
        gib(report.scanned.bytes),
        report.ignored.count,
        gib(report.ignored.bytes),
        candidates.count,
        gib(candidates.bytes),
        report.deleted.count,
        gib(report.deleted.bytes),
        report.orphans_deleted,
        report.already_gone,
        report.changed_since_walk,
        report.failed,
        report.remaining,
        gib(report.held_bytes()),
        report.elapsed.as_secs_f64(),
    )
}
