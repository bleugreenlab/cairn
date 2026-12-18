//! Per-execution stored facts: its gate standing, and what its issue's
//! sidebar row shows about it.
//!
//! | column | value | written by |
//! |---|---|---|
//! | `gate_standing`, `gate_reason_json` | below | filing, supersession, release, withdrawal, a gate patch, issue resolve and reopen |
//! | `current_pr_id` | the merge request most recently opened by the execution's work | [`pr_opened`], from the one merge-request-open seam |
//! | `awaiting_artifacts` | artifact chains ending in an unconfirmed, non-create-pr version | [`artifact_version_inserted`], [`artifact_confirmed`], [`job_artifacts_removing`] |
//!
//! An issue's current execution is its canonical one (`lifecycle`), so the
//! sidebar reads these from that row; a new canonical execution starts with
//! neither, which is why a lineage change writes nothing here.
//!
//! ## Gate standing
//!
//! Whether a gated, unreleased execution is waiting to start (`held`) or never
//! will (`wont_start`), and why.
//!
//! The issue list and every issue read show each gated, unreleased execution
//! with its census. Which of the two lists it belongs in used to be derived on
//! every read from lifecycle, release, the gate rows, the supersession audit
//! and the issue's resolution. It is stored here instead, by the site whose
//! action moved it: filing, supersession, release, withdrawal, a gate patch,
//! and the issue's resolution and reopening.
//!
//! `gate_standing` is NULL for every execution that is not gated and
//! unreleased. A `wont_start` execution's `gate_reason_json` is a
//! [`GateReason`] with one entry per cause that ended it, so each writer
//! records only its own cause: reopening the issue removes the issue's entry
//! and leaves a supersession standing. Each entry being a fact of the same row
//! is what lets a writer decide its write without reading any other table.

use serde::{Deserialize, Serialize};

use super::{projection, StatusWritten};
use crate::storage::{DbResult, RowExt, TrackedConnection};
use crate::turso::params;

/// Gated, unreleased and live: the sweep releases it once its gates are met.
pub const HELD: &str = "held";
/// Gated and unreleased, but superseded, withdrawn or on a resolved issue.
pub const WONT_START: &str = "wont_start";

/// Why a gated, unreleased execution can never start. Every entry that is
/// `Some` holds; an empty reason means the execution is held.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateReason {
    /// A later launch on its issue fenced it.
    #[serde(default)]
    pub superseded: Option<Superseded>,
    /// Its issue was merged, closed or resolved done.
    #[serde(default)]
    pub issue: Option<IssueResolved>,
    /// Someone withdrew it.
    #[serde(default)]
    pub withdrawn: Option<Withdrawal>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Superseded {
    /// The seq of the execution whose launch fenced this one, when known.
    #[serde(default)]
    pub successor_seq: Option<i64>,
}

/// The issue's resolution columns, as bits: an issue can be closed and later
/// merged, and a merge outranks a close in what the reader says.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueResolved {
    #[serde(default)]
    pub merged: bool,
    #[serde(default)]
    pub closed: bool,
    #[serde(default)]
    pub done: bool,
}

/// Who withdrew it and when, from the withdrawal's audit row.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Withdrawal {
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default, rename = "ref")]
    pub reference: Option<String>,
    #[serde(default)]
    pub at: Option<i64>,
}

impl GateReason {
    /// The stored reason, or none for a NULL or unreadable column.
    pub fn decode(json: Option<&str>) -> Self {
        json.and_then(|json| serde_json::from_str(json).ok())
            .unwrap_or_default()
    }

    fn ends_it(&self) -> bool {
        self.superseded.is_some()
            || self
                .issue
                .is_some_and(|issue| issue.merged || issue.closed || issue.done)
            || self.withdrawn.is_some()
    }

    /// The `(gate_standing, gate_reason_json)` pair this reason stores for a
    /// gated, unreleased execution.
    fn stored(&self) -> (&'static str, Option<String>) {
        if self.ends_it() {
            (WONT_START, serde_json::to_string(self).ok())
        } else {
            (HELD, None)
        }
    }
}

/// The resolution an issue's resolve wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IssueResolution {
    Merged,
    Closed,
    Done,
}

/// Write both columns, only on change, and announce the project's issue list
/// when they moved.
async fn write(
    conn: &TrackedConnection,
    execution_id: &str,
    project_id: Option<&str>,
    standing: Option<&str>,
    reason: Option<String>,
) -> DbResult<StatusWritten> {
    let rows = conn
        .execute(
            "UPDATE executions SET gate_standing = ?2, gate_reason_json = ?3
              WHERE id = ?1 AND (gate_standing IS NOT ?2 OR gate_reason_json IS NOT ?3)",
            params![execution_id, standing, reason.as_deref()],
        )
        .await?;
    let written = StatusWritten::from_rows(rows);
    if written.changed() {
        if let Some(project_id) = project_id {
            conn.announce_on_commit(projection::ISSUE_LIST, project_id);
        }
    }
    Ok(written)
}

/// The execution was filed with gates, or its gates were replaced, while it
/// can still start: it is waiting.
pub async fn set_held(
    conn: &TrackedConnection,
    execution_id: &str,
    project_id: Option<&str>,
) -> DbResult<StatusWritten> {
    write(conn, execution_id, project_id, Some(HELD), None).await
}

/// The execution is no longer gated and unreleased: it was released, it was
/// withdrawn (which removes its gates), or its last gate was removed.
pub async fn set_ungated(
    conn: &TrackedConnection,
    execution_id: &str,
    project_id: Option<&str>,
) -> DbResult<StatusWritten> {
    write(conn, execution_id, project_id, None, None).await
}

/// A later launch fenced the execution. Only a gated, unreleased execution
/// has a standing to move; any other keeps none.
pub async fn set_superseded(
    conn: &TrackedConnection,
    execution_id: &str,
    project_id: Option<&str>,
    successor_seq: Option<i64>,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "SELECT gate_standing, gate_reason_json FROM executions WHERE id = ?1",
            params![execution_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    if row.opt_text(0)?.is_none() {
        return Ok(StatusWritten::UNCHANGED);
    }
    let mut reason = GateReason::decode(row.opt_text(1)?.as_deref());
    drop(rows);
    reason.superseded = Some(Superseded { successor_seq });
    let (standing, json) = reason.stored();
    write(conn, execution_id, project_id, Some(standing), json).await
}

/// Every gated, unreleased execution on the issue, with its stored reason.
async fn standing_on_issue(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<Vec<(String, GateReason)>> {
    let mut rows = conn
        .query(
            "SELECT id, gate_reason_json FROM executions
              WHERE issue_id = ?1 AND gate_standing IS NOT NULL",
            params![issue_id],
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push((
            row.text(0)?,
            GateReason::decode(row.opt_text(1)?.as_deref()),
        ));
    }
    Ok(out)
}

/// The issue was merged, closed or resolved done: none of its gated, unreleased executions
/// will ever start.
pub async fn set_issue_resolved(
    conn: &TrackedConnection,
    issue_id: &str,
    project_id: Option<&str>,
    resolution: IssueResolution,
) -> DbResult<StatusWritten> {
    let mut written = StatusWritten::UNCHANGED;
    for (execution_id, mut reason) in standing_on_issue(conn, issue_id).await? {
        let mut issue = reason.issue.unwrap_or_default();
        match resolution {
            IssueResolution::Merged => issue.merged = true,
            IssueResolution::Closed => issue.closed = true,
            IssueResolution::Done => issue.done = true,
        }
        reason.issue = Some(issue);
        let (standing, json) = reason.stored();
        written =
            written.merge(write(conn, &execution_id, project_id, Some(standing), json).await?);
    }
    Ok(written)
}

/// The issue was reopened: its resolution no longer ends anything. An
/// execution superseded or withdrawn meanwhile still won't start; the rest
/// are waiting again.
pub async fn set_issue_reopened(
    conn: &TrackedConnection,
    issue_id: &str,
    project_id: Option<&str>,
) -> DbResult<StatusWritten> {
    let mut written = StatusWritten::UNCHANGED;
    for (execution_id, mut reason) in standing_on_issue(conn, issue_id).await? {
        if reason.issue.take().is_none() {
            continue;
        }
        let (standing, json) = reason.stored();
        written =
            written.merge(write(conn, &execution_id, project_id, Some(standing), json).await?);
    }
    Ok(written)
}

// ---------------------------------------------------------------------------
// What the issue's sidebar row shows
// ---------------------------------------------------------------------------

/// The artifact type whose review is its pull request's, never an artifact
/// waiting on its own.
const CREATE_PR_TYPE: &str = "create-pr";

/// Whether a chain-head version of `artifact_type`, confirmed or not, counts
/// toward `awaiting_artifacts`.
fn awaits(artifact_type: &str, confirmed: bool) -> bool {
    !confirmed && artifact_type != CREATE_PR_TYPE
}

/// Add `delta` to `execution_id`'s `awaiting_artifacts`, announcing the issue
/// rollup of its project when it moved.
///
/// The sum floors at zero. An artifact that reached the table without passing
/// [`artifact_version_inserted`] (a raw fixture, a row older than the
/// backfill) was never counted, and confirming or deleting it must still
/// succeed: a sidebar counter never blocks a confirmation. The oracle walks in
/// `notifications::stored_tests` are what hold the count exact.
async fn add_awaiting(
    conn: &TrackedConnection,
    execution_id: &str,
    delta: i64,
) -> DbResult<StatusWritten> {
    if delta == 0 {
        return Ok(StatusWritten::UNCHANGED);
    }
    let mut rows = conn
        .query(
            "UPDATE executions SET awaiting_artifacts = MAX(awaiting_artifacts + ?2, 0)
              WHERE id = ?1 AND awaiting_artifacts IS NOT MAX(awaiting_artifacts + ?2, 0)
             RETURNING project_id",
            params![execution_id, delta],
        )
        .await?;
    let project = match rows.next().await? {
        Some(row) => Some(row.opt_text(0)?),
        None => None,
    };
    drop(rows);
    match project {
        Some(project_id) => {
            if let Some(project_id) = project_id {
                conn.announce_on_commit(projection::ISSUE_STATUS, &project_id);
            }
            Ok(StatusWritten { changed: true })
        }
        None => Ok(StatusWritten::UNCHANGED),
    }
}

/// Artifact `artifact_id` was just inserted: the one call every
/// artifact-version inserter makes (through
/// [`super::notifications::artifact_version_written`]). A version above its
/// chain's previous head replaces it; one level with it joins it; one below
/// changes nothing.
pub async fn artifact_version_inserted(
    conn: &TrackedConnection,
    artifact_id: &str,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "SELECT a.job_id, a.output_name, a.version, a.confirmed, a.artifact_type, j.execution_id
               FROM artifacts a JOIN jobs j ON j.id = a.job_id WHERE a.id = ?1",
            params![artifact_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Ok(StatusWritten::UNCHANGED);
    };
    let (job_id, output_name, version, confirmed, artifact_type, execution_id) = (
        row.text(0)?,
        row.opt_text(1)?,
        row.i64(2)?,
        row.i64(3)? != 0,
        row.text(4)?,
        row.opt_text(5)?,
    );
    drop(rows);
    let Some(execution_id) = execution_id else {
        return Ok(StatusWritten::UNCHANGED);
    };
    let mut rows = conn
        .query(
            "SELECT MAX(version) FROM artifacts
              WHERE job_id = ?1 AND output_name IS ?2 AND id <> ?3",
            params![job_id.as_str(), output_name.as_deref(), artifact_id],
        )
        .await?;
    let previous_head = match rows.next().await? {
        Some(row) => row.opt_i64(0)?,
        None => None,
    };
    drop(rows);
    let mut delta = i64::from(awaits(&artifact_type, confirmed));
    match previous_head {
        Some(head) if head > version => delta = 0,
        Some(head) if head < version => {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM artifacts
                      WHERE job_id = ?1 AND output_name IS ?2 AND id <> ?3 AND version = ?4
                        AND confirmed = 0 AND artifact_type <> ?5",
                    params![
                        job_id.as_str(),
                        output_name.as_deref(),
                        artifact_id,
                        head,
                        CREATE_PR_TYPE
                    ],
                )
                .await?;
            if let Some(row) = rows.next().await? {
                delta -= row.i64(0)?;
            }
        }
        _ => {}
    }
    add_awaiting(conn, &execution_id, delta).await
}

/// True when artifact `a` is the newest version of its chain. A legacy chain
/// with a NULL `output_name` is compared among its own versions by the second
/// probe, because `NULL = NULL` is never true. Two probes rather than one `OR`
/// keep both on the `idx_artifacts_output_job_version` seek, where the `OR`
/// plans as a multi-index union.
macro_rules! newest_in_chain_sql {
    () => {
        "NOT EXISTS (SELECT 1 FROM artifacts newer
                     WHERE newer.output_name = a.output_name AND newer.job_id = a.job_id
                       AND newer.version > a.version)
         AND NOT EXISTS (SELECT 1 FROM artifacts legacy
                     WHERE a.output_name IS NULL AND legacy.output_name IS NULL
                       AND legacy.job_id = a.job_id AND legacy.version > a.version)"
    };
}

/// Artifact `artifact_id` was just confirmed; `was_confirmed` is what the
/// confirming site read before its write. A chain head that was waiting stops
/// waiting.
pub async fn artifact_confirmed(
    conn: &TrackedConnection,
    artifact_id: &str,
    was_confirmed: bool,
) -> DbResult<StatusWritten> {
    if was_confirmed {
        return Ok(StatusWritten::UNCHANGED);
    }
    let mut rows = conn
        .query(
            concat!(
                "SELECT j.execution_id FROM artifacts a JOIN jobs j ON j.id = a.job_id
                  WHERE a.id = ?1 AND a.artifact_type <> ?2 AND ",
                newest_in_chain_sql!()
            ),
            params![artifact_id, CREATE_PR_TYPE],
        )
        .await?;
    let execution_id = match rows.next().await? {
        Some(row) => row.opt_text(0)?,
        None => None,
    };
    drop(rows);
    match execution_id {
        Some(execution_id) => add_awaiting(conn, &execution_id, -1).await,
        None => Ok(StatusWritten::UNCHANGED),
    }
}

/// Every artifact of job `job_id` is about to be deleted (the job itself, or
/// a checkpoint reset): the chains it held waiting stop counting. Call before
/// the delete, in its transaction.
pub async fn job_artifacts_removing(
    conn: &TrackedConnection,
    job_id: &str,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            concat!(
                "SELECT j.execution_id, COUNT(a.id) FROM jobs j JOIN artifacts a ON a.job_id = j.id
                  WHERE j.id = ?1 AND a.confirmed = 0 AND a.artifact_type <> ?2 AND ",
                newest_in_chain_sql!(),
                " GROUP BY j.execution_id"
            ),
            params![job_id, CREATE_PR_TYPE],
        )
        .await?;
    let counted = match rows.next().await? {
        Some(row) => match row.opt_text(0)? {
            Some(execution_id) => Some((execution_id, row.i64(1)?)),
            None => None,
        },
        None => None,
    };
    drop(rows);
    match counted {
        Some((execution_id, count)) => add_awaiting(conn, &execution_id, -count).await,
        None => Ok(StatusWritten::UNCHANGED),
    }
}

/// Every version of job `job_id`'s chain `output_name` is about to be deleted
/// (a deleted page): a chain head that was waiting stops counting. Call before
/// the delete, in its transaction.
pub async fn artifact_chain_removing(
    conn: &TrackedConnection,
    job_id: &str,
    output_name: &str,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "SELECT j.execution_id, COUNT(a.id) FROM jobs j JOIN artifacts a ON a.job_id = j.id
              WHERE j.id = ?1 AND a.output_name = ?2 AND a.confirmed = 0 AND a.artifact_type <> ?3
                AND NOT EXISTS (
                    SELECT 1 FROM artifacts newer
                     WHERE newer.job_id = a.job_id AND newer.output_name = a.output_name
                       AND newer.version > a.version)
              GROUP BY j.execution_id",
            params![job_id, output_name, CREATE_PR_TYPE],
        )
        .await?;
    let counted = match rows.next().await? {
        Some(row) => match row.opt_text(0)? {
            Some(execution_id) => Some((execution_id, row.i64(1)?)),
            None => None,
        },
        None => None,
    };
    drop(rows);
    match counted {
        Some((execution_id, count)) => add_awaiting(conn, &execution_id, -count).await,
        None => Ok(StatusWritten::UNCHANGED),
    }
}

/// Merge request `merge_request_id` was just opened, or set open again: it is
/// the pull request its owning execution shows, its owner being a job of the
/// execution or a PR action run under one. Called from the one seam every
/// merge-request opener goes through
/// ([`super::notifications::pr_row_opened`]).
pub async fn pr_opened(
    conn: &TrackedConnection,
    merge_request_id: &str,
) -> DbResult<StatusWritten> {
    let mut rows = conn
        .query(
            "UPDATE executions SET current_pr_id = ?1
              WHERE id = COALESCE(
                    (SELECT j.execution_id FROM merge_requests m JOIN jobs j ON j.id = m.job_id
                      WHERE m.id = ?1),
                    (SELECT j.execution_id FROM merge_requests m
                       JOIN action_runs ar ON ar.id = m.job_id
                       JOIN jobs j ON j.id = ar.parent_job_id
                      WHERE m.id = ?1))
                AND current_pr_id IS NOT ?1
             RETURNING project_id",
            params![merge_request_id],
        )
        .await?;
    let project = match rows.next().await? {
        Some(row) => Some(row.opt_text(0)?),
        None => None,
    };
    drop(rows);
    match project {
        Some(project_id) => {
            if let Some(project_id) = project_id {
                conn.announce_on_commit(projection::ISSUE_STATUS, &project_id);
            }
            Ok(StatusWritten { changed: true })
        }
        None => Ok(StatusWritten::UNCHANGED),
    }
}

#[cfg(test)]
mod tests {
    use crate::storage::{LocalDb, RowExt};

    /// Execution `e` with job `j`, holding a legacy chain with a NULL
    /// `output_name` (versions `n1`, `n2`) and a named chain `plan` (`p1`,
    /// `p2`), all unconfirmed, and an awaiting count of `awaiting`.
    async fn world(awaiting: i64) -> LocalDb {
        let db = crate::storage::migrated_test_db("artifact-chains.db").await;
        db.execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'default', 'P', 'prj', '/tmp/p', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, progress, attention,
                                created_at, updated_at)
               VALUES('i', 'p', 1, 'I', 'active', 'active', 'none', 1, 1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
               VALUES('e', 'r', 'i', 'p', 'running', 1, 1);
             UPDATE executions SET awaiting_artifacts = {awaiting} WHERE id = 'e';
             INSERT INTO jobs(id, execution_id, project_id, issue_id, node_name, status,
                              created_at, updated_at)
               VALUES('j', 'e', 'p', 'i', 'builder', 'running', 1, 1);
             INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name,
                                   confirmed, created_at, updated_at)
               VALUES('n1', 'j', 'plan', '{{}}', 1, NULL, 0, 1, 1),
                     ('n2', 'j', 'plan', '{{}}', 2, NULL, 0, 2, 2),
                     ('p1', 'j', 'plan', '{{}}', 1, 'plan', 0, 1, 1),
                     ('p2', 'j', 'plan', '{{}}', 2, 'plan', 0, 2, 2);"
        ))
        .await
        .unwrap();
        db
    }

    async fn awaiting(db: &LocalDb) -> i64 {
        db.query_all(
            "SELECT awaiting_artifacts FROM executions WHERE id = 'e'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap()[0]
    }

    /// Only a chain's newest version moves the count, and a legacy chain's
    /// versions are one chain: its older version is not mistaken for a head.
    /// The starting count sits above the true one so the floor at zero cannot
    /// hide an extra decrement.
    #[tokio::test]
    async fn only_a_chains_newest_version_moves_the_awaiting_count() {
        let db = world(5).await;
        for older in ["n1", "p1"] {
            let written = db
                .write(|conn| Box::pin(super::artifact_confirmed(conn, older, false)))
                .await
                .unwrap();
            assert!(!written.changed, "confirming older version {older}");
        }
        assert_eq!(awaiting(&db).await, 5);
        let written = db
            .write(|conn| Box::pin(super::artifact_confirmed(conn, "n2", false)))
            .await
            .unwrap();
        assert!(written.changed);
        assert_eq!(awaiting(&db).await, 4, "confirming the legacy head");

        let db = world(5).await;
        let written = db
            .write(|conn| Box::pin(super::job_artifacts_removing(conn, "j")))
            .await
            .unwrap();
        assert!(written.changed);
        assert_eq!(awaiting(&db).await, 3, "removing the job counts two heads");

        let db = world(5).await;
        let written = db
            .write(|conn| Box::pin(super::artifact_chain_removing(conn, "j", "plan")))
            .await
            .unwrap();
        assert!(written.changed);
        assert_eq!(awaiting(&db).await, 4, "removing a chain counts its head");
    }
}
