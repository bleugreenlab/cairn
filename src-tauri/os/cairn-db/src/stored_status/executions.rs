use serde::{Deserialize, Serialize};

use super::{projection, StatusWritten};
use crate::storage::{DbResult, RowExt, TrackedConnection};
use crate::turso::params;

pub const HELD: &str = "held";
pub const WONT_START: &str = "wont_start";

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateReason {
    #[serde(default)]
    pub superseded: Option<Superseded>,
    #[serde(default)]
    pub issue: Option<IssueResolved>,
    #[serde(default)]
    pub withdrawn: Option<Withdrawal>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Superseded {
    #[serde(default)]
    pub successor_seq: Option<i64>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IssueResolved {
    #[serde(default)]
    pub merged: bool,
    #[serde(default)]
    pub closed: bool,
    #[serde(default)]
    pub done: bool,
}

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

    fn stored(&self) -> (&'static str, Option<String>) {
        if self.ends_it() {
            (WONT_START, serde_json::to_string(self).ok())
        } else {
            (HELD, None)
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IssueResolution {
    Merged,
    Closed,
    Done,
}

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

pub async fn set_held(
    conn: &TrackedConnection,
    execution_id: &str,
    project_id: Option<&str>,
) -> DbResult<StatusWritten> {
    write(conn, execution_id, project_id, Some(HELD), None).await
}

pub async fn set_ungated(
    conn: &TrackedConnection,
    execution_id: &str,
    project_id: Option<&str>,
) -> DbResult<StatusWritten> {
    write(conn, execution_id, project_id, None, None).await
}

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

const CREATE_PR_TYPE: &str = "create-pr";

fn awaits(artifact_type: &str, confirmed: bool) -> bool {
    !confirmed && artifact_type != CREATE_PR_TYPE
}

// WHY: floors at zero: a row from before the backfill, or a raw fixture, was
// never counted, and confirming or deleting it must still succeed.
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

// WHY: two probes rather than one OR keep both on the
// idx_artifacts_output_job_version seek, where the OR plans as a multi-index
// union; the second compares a legacy chain, as `NULL = NULL` is never true.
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

// WHY: call before the delete, in its transaction: it reads the rows the
// delete removes.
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

// WHY: call before the delete, in its transaction: it reads the rows the
// delete removes.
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

pub async fn pr_seed_retired(
    conn: &TrackedConnection,
    seed: &str,
    job_id: &str,
    canonical: Option<&str>,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "UPDATE executions SET current_pr_id = ?1 WHERE id = (SELECT execution_id FROM jobs WHERE id = ?3)
               AND current_pr_id = ?2
             RETURNING project_id",
            params![canonical, seed, job_id],
        )
        .await?;
    while let Some(row) = rows.next().await? {
        if let Some(project_id) = row.opt_text(0)? {
            conn.announce_on_commit(projection::ISSUE_STATUS, &project_id);
        }
    }
    Ok(())
}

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

    // WHY: the starting count sits above the true one so the floor at zero cannot
    // hide an extra decrement.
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
