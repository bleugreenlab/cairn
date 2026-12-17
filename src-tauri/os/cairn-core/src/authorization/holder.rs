//! Who a run is, as a grant holder matches it.
//!
//! [`holder_facts_conn`] is the one derivation of [`HolderFacts`]: the run's
//! project, the thread it acts for, and the issue it belongs to with that
//! issue's resolution and nearest thread ancestor. Every fact is read from
//! storage when the run asks, never from anything the run wrote, so a grant
//! held by an issue stops covering it the moment the issue resolves, moves to
//! another thread, or its delegating thread closes, whichever path changed it.

use cairn_common::standing_grant::{HolderFacts, HolderIssue, ParentThread};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;

use crate::models::IssueStatus;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, RowExt};

/// The facts a holder is matched against for `run_id`, or `None` for a run
/// with no row or no project.
pub async fn holder_facts_conn(
    conn: &TrackedConnection,
    run_id: &str,
) -> DbResult<Option<HolderFacts>> {
    let mut rows = conn
        .query(
            "SELECT project_id, job_id FROM runs WHERE id = ?1",
            params![run_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(None);
    };
    let (project_id, job_id) = (row.opt_text(0)?, row.opt_text(1)?);
    drop(rows);
    let Some(project_id) = project_id else {
        return Ok(None);
    };
    let (thread_id, issue) = match job_id.as_deref() {
        Some(job_id) => {
            let thread_id = cairn_db::lineage::owning_thread_conn(conn, job_id)
                .await?
                .map(|owner| owner.thread_id);
            let issue = match cairn_db::lineage::issue_for_job_conn(conn, job_id).await? {
                Some(issue_id) => Some(issue_facts_conn(conn, &issue_id).await?),
                None => None,
            };
            (thread_id, issue)
        }
        None => (None, None),
    };
    Ok(Some(HolderFacts {
        project_id,
        run_id: run_id.to_string(),
        thread_id,
        issue,
    }))
}

/// An issue's resolution and nearest thread ancestor, as a holder reads them.
///
/// Resolved means [`IssueStatus::is_finished`], the same predicate as the SQL
/// `cairn_db::resolved_issue_statuses_sql!`. A status this build cannot read
/// counts as resolved, so an unknown state never extends a grant.
pub async fn issue_facts_conn(conn: &TrackedConnection, issue_id: &str) -> DbResult<HolderIssue> {
    let mut rows = conn
        .query("SELECT status FROM issues WHERE id = ?1", params![issue_id])
        .await?;
    let status = match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    };
    drop(rows);
    let resolved = status
        .and_then(|status| status.parse::<IssueStatus>().ok())
        .is_none_or(|status| status.is_finished());
    let parent_thread = match cairn_db::lineage::issue_parent_thread_conn(conn, issue_id).await? {
        Some((thread_id, _)) => Some(ParentThread {
            active: thread_is_active_conn(conn, &thread_id).await?,
            thread_id,
        }),
        None => None,
    };
    Ok(HolderIssue {
        issue_id: issue_id.to_string(),
        resolved,
        parent_thread,
    })
}

/// Whether a thread exists and is active.
pub async fn thread_is_active_conn(conn: &TrackedConnection, thread_id: &str) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT status FROM threads WHERE id = ?1",
            params![thread_id],
        )
        .await?;
    Ok(match rows.next().await? {
        Some(row) => row.opt_text(0)?.as_deref() == Some("active"),
        None => false,
    })
}

/// [`holder_facts_conn`] for a run, read from whichever database holds it.
pub async fn holder_facts_for_run(
    orch: &Orchestrator,
    run_id: &str,
) -> Result<HolderFacts, String> {
    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
        .await
        .map_err(|error| error.to_string())?;
    let run_id = run_id.to_string();
    db.read(move |conn| {
        let run_id = run_id.clone();
        Box::pin(async move { holder_facts_conn(conn, &run_id).await })
    })
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| "this run belongs to no project, so it holds no grant".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every status, listed through an exhaustive match so a new variant
    /// fails to compile here until it is classified.
    fn every_status() -> Vec<IssueStatus> {
        use IssueStatus::*;
        let all = vec![
            Backlog, Queued, Parked, Active, Waiting, Complete, Failed, Merged, Closed, Done,
        ];
        for status in &all {
            match status {
                Backlog | Queued | Parked | Active | Waiting | Complete | Failed | Merged
                | Closed | Done => {}
            }
        }
        all
    }

    /// The holder's resolution and the SQL every live-grant query filters on
    /// are one predicate.
    #[test]
    fn resolution_is_one_predicate_in_rust_and_sql() {
        let sql = cairn_db::resolved_issue_statuses_sql!();
        for status in every_status() {
            let quoted = format!("'{status}'");
            assert_eq!(
                status.is_finished(),
                sql.split(',').any(|listed| listed == quoted),
                "{status}"
            );
        }
    }
}
