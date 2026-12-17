//! Attribution for orphaned work inherited from an earlier runner incarnation.

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

pub(crate) const RUNNER_OUTAGE_RECOVERY: &str = "runner_outage_recovery";

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RunnerOutage {
    pub last_observed_activity_at_ms: Option<i64>,
    pub restarted_at_ms: i64,
}

impl RunnerOutage {
    pub(crate) fn opening(&self) -> String {
        let time = |ms| {
            chrono::DateTime::from_timestamp_millis(ms)
                .map(|at| at.format("%Y-%m-%d %H:%M:%S UTC").to_string())
                .unwrap_or_else(|| format!("epoch {ms} ms"))
        };
        match self.last_observed_activity_at_ms {
            Some(last) => format!("Cairn's runner was interrupted sometime after the last recorded activity at {} and restarted at {}.", time(last), time(self.restarted_at_ms)),
            None => format!("Cairn's runner was interrupted before restarting at {}; the outage start is unknown.", time(self.restarted_at_ms)),
        }
    }
}

/// The process registry and boot fence establish inheritance, not inactivity.
/// Numeric watchdog boot ids use the same seconds as the run ownership fence;
/// the journal's millisecond incarnation is separate. A missing journal never
/// turns an inherited watchdog deadline into provider silence.
pub(crate) async fn inherited_outage(
    orch: &Orchestrator,
    db: &LocalDb,
    run_id: &str,
    now: i64,
) -> DbResult<Option<RunnerOutage>> {
    if orch.boot_at <= 0
        || now < orch.boot_at
        || orch.process_state.has_process(run_id) != Some(false)
    {
        return Ok(None);
    }
    let Some(began) = db
        .query_opt(
            "SELECT COALESCE(started_at,created_at) FROM runs WHERE id=?1",
            (run_id.to_string(),),
            |row| row.i64(0),
        )
        .await?
    else {
        return Ok(None);
    };
    if began >= orch.boot_at {
        return Ok(None);
    }
    let lease_boot = db.query_opt(
        "SELECT runner_boot_id FROM codex_watchdog_leases WHERE run_id=?1 ORDER BY armed_at DESC LIMIT 1",
        (run_id.to_string(),), |row| row.text(0),
    ).await?;
    if lease_boot.as_deref() == Some(orch.boot_at.to_string().as_str()) {
        return Ok(None);
    }
    let prior_boot = orch.db.local.query_opt(
        "SELECT occurred_at_ms FROM runner_events WHERE kind='runner_started' AND occurred_at_ms < ?1 ORDER BY occurred_at_ms DESC LIMIT 1",
        (orch.boot_at.saturating_mul(1000),), |row| row.i64(0),
    ).await?;
    let numeric_prior_lease = lease_boot
        .as_deref()
        .and_then(|boot| boot.parse::<i64>().ok())
        .is_some_and(|boot| boot < orch.boot_at);
    if !numeric_prior_lease && prior_boot.is_none() {
        return Ok(None);
    }
    let last = db
        .query_opt(
            "SELECT MAX(at) FROM (
           SELECT created_at * 1000 AS at FROM events WHERE run_id=?1 AND created_at < ?2
           UNION ALL SELECT MAX(last_provider_progress_at,last_worker_heartbeat_at) * 1000
             FROM codex_watchdog_leases WHERE run_id=?1
               AND MAX(last_provider_progress_at,last_worker_heartbeat_at) < ?2
         )",
            (run_id.to_string(), orch.boot_at),
            |row| row.opt_i64(0),
        )
        .await?
        .flatten();
    let restarted = if let Some(incarnation) = orch.fleet.runner_incarnation() {
        orch.db.local.query_opt(
            "SELECT occurred_at_ms FROM runner_events WHERE kind='runner_started' AND runner_incarnation=?1 LIMIT 1",
            (incarnation.to_string(),), |row| row.i64(0),
        ).await?.filter(|at| *at <= now.saturating_mul(1000)).unwrap_or(orch.boot_at.saturating_mul(1000))
    } else {
        orch.boot_at.saturating_mul(1000)
    };
    Ok(Some(RunnerOutage {
        last_observed_activity_at_ms: last,
        restarted_at_ms: restarted,
    }))
}
