//! Sequential reconciliation of upstream PR observations and local receipts,
//! beside an independent worker that scans fork landings for upstreamed
//! patches.

use std::future::Future;
use std::time::Duration;

use cairn_db::storage::{fork_ledger, upstream_contributions as store};
use tokio::task::JoinHandle;

use super::{activity, github, ledger, refresh};
use crate::github::cli::UpstreamRepo;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

const POLL_INTERVAL: Duration = Duration::from_secs(3 * 60);

/// Starts the contribution poll and the fork-landing scan as two workers.
///
/// A first scan of a long fork history can run for minutes, so it never
/// shares a loop with the activity poll. One scan worker takes every
/// database and project in turn, so at most one comparison is in flight per
/// project, and a pass that overruns delays the next instead of overlapping it.
pub fn spawn_poller(orch: &Orchestrator) {
    let boot = orch.clone();
    cairn_common::task::spawn(async move { super::cut::rearm_live_cuts(&boot).await });
    let polls = orch.clone();
    every(POLL_INTERVAL, move || {
        let orch = polls.clone();
        async move {
            // WHY: an `open` act a restart interrupted settles before anything
            // polls, so a pull request it may have opened is never filed twice.
            if let Err(error) =
                crate::operator_requests::upstream_contribution::open::recover_interrupted(&orch)
                    .await
            {
                log::warn!("Interrupted open acts not settled yet: {error}");
            }
            let login = github::TickLogin::new();
            for db in orch.db.all_dbs().await {
                match store::pollable(&db).await {
                    Ok(rows) => {
                        for row in rows {
                            poll_row(&orch, &db, row, &login).await;
                        }
                    }
                    Err(error) => {
                        log::warn!("Could not list upstream contribution poll work: {error}")
                    }
                }
            }
            crate::operator_requests::upstream_contribution::parked::reconcile_parked(&orch).await;
        }
    });
    let scans = orch.clone();
    every(POLL_INTERVAL, move || {
        let orch = scans.clone();
        async move {
            for db in orch.db.all_dbs().await {
                ledger::scan_projects(&orch, &db).await;
            }
        }
    });
}

/// Runs `pass` on its own counted task, at once and then every `period`. A
/// pass runs to its end before the next starts.
#[track_caller]
pub(super) fn every<F, Fut>(period: Duration, mut pass: F) -> JoinHandle<()>
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    cairn_common::task::spawn(async move {
        let mut interval = tokio::time::interval(period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            pass().await;
        }
    })
}

pub(crate) async fn poll_row(
    orch: &Orchestrator,
    db: &LocalDb,
    mut row: store::ContributionRow,
    login: &github::TickLogin,
) {
    let poll_github = !row.state.is_settled() && row.pr_number.is_some();
    let label = format!("{}#{:?}", row.upstream_full_name, row.pr_number);
    let report = |step, result: Result<(), String>| {
        if let Err(error) = result {
            log::warn!("Upstream contribution {label}: {step}: {error}");
        }
    };
    if poll_github {
        report(
            "observe state",
            refresh::observe(db, &row).await.map(|_| ()),
        );
        // Use the committed state, not a GitHub observation that a newer
        // filing might have superseded while the read was in flight.
        match store::get(db, &row.id).await {
            Ok(Some(latest)) => row = latest,
            Ok(None) => return,
            Err(error) => {
                report("reload", Err(error.to_string()));
                return;
            }
        }
    }
    match store::final_activity_due(db, &row.id).await {
        Ok(due) if poll_github || due => {
            report("observe activity", observe_activity(db, &row, login).await)
        }
        Ok(_) => {}
        Err(error) => report("read activity retry", Err(error.to_string())),
    }
    report("settle", refresh::settle_observation(orch, db, &row).await);
    if row.state == store::ContributionState::Merged && row.merged_sha.is_some() {
        report("mark sources", ledger::mark_by_record(db, &row).await);
        crate::operator_requests::upstream_contribution::parked::reconcile_dependents(
            orch, &row.id,
        )
        .await;
    }
    report("deliver activity", activity::deliver(orch, db, &row).await);
    if row.state.is_settled() {
        report(
            "reference source issues",
            reference_sources(orch, db, &row).await,
        );
    }
}

async fn observe_activity(
    db: &LocalDb,
    row: &store::ContributionRow,
    login: &github::TickLogin,
) -> Result<(), String> {
    let Some(number) = row.pr_number else {
        return Ok(());
    };
    let upstream = UpstreamRepo::new(&row.upstream_full_name)?;
    let now = chrono::Utc::now().timestamp_millis();
    let mut items = github::read_activity(&upstream, number, login).await?;
    if row.state.is_settled() {
        if let Some(cutoff) = store::settled_at_ms(db, &row.id)
            .await
            .map_err(|e| e.to_string())?
        {
            // GitHub timestamps have second precision. Include comments in
            // the closing second but not conversation after the PR settled.
            items.retain(|item| item.created_at_ms <= cutoff);
        }
    }
    store::record_activity(db, &row.id, items, now)
        .await
        .map_err(|e| e.to_string())
}

pub(crate) async fn reference_sources(
    orch: &Orchestrator,
    db: &LocalDb,
    row: &store::ContributionRow,
) -> Result<(), String> {
    let (Some(request), Some(number)) = (row.opened_by_request_id.as_deref(), row.pr_number) else {
        return Ok(());
    };
    let pr = format!("{}#{number}", row.upstream_full_name);
    let sha = (row.state == store::ContributionState::Merged)
        .then_some(row.merged_sha.as_deref())
        .flatten();
    let issues = fork_ledger::owed_reference_issues(db, &row.id)
        .await
        .map_err(|e| e.to_string())?;
    for issue in issues {
        let issue_db = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, &issue)
            .await
            .map_err(|e| e.to_string())?;
        let issue_uri = crate::orchestrator::attention::read_issue_for_attention(&issue_db, &issue)
            .await?
            .issue_uri();
        cairn_db::storage::requests::enqueue_upstream_reference(
            &orch.db.local,
            request,
            &issue,
            &issue_uri,
            row.state.as_str(),
            &pr,
            sha,
        )
        .await
        .map_err(|e| e.to_string())?;
        fork_ledger::record_reference(db, &row.id, &issue, row.state.as_str())
            .await
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}
