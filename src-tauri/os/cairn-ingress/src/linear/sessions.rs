use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::storage::address_lookup::ISSUE_BY_NUMBER;
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;

use super::store::{self, now, Outgoing};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Caller {
    Operator,
    Job(String),
}

#[derive(Debug, Clone)]
pub struct Target {
    pub caller: Caller,
    pub project_id: String,
    pub session_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Queued {
    Sending,
    AwaitingSignIn,
}

fn refused<T>(why: impl Into<String>) -> DbResult<T> {
    Err(DbError::Internal(why.into()))
}

async fn text(conn: &TrackedConnection, sql: &str, id: &str) -> DbResult<Option<String>> {
    let mut rows = conn.query(sql, params![id]).await?;
    match rows.next().await? {
        Some(row) => row.text(0).map(Some),
        None => Ok(None),
    }
}

async fn admit_caller_conn(
    conn: &TrackedConnection,
    caller: &Caller,
    project_id: &str,
) -> DbResult<()> {
    let Caller::Job(job_id) = caller else {
        return Ok(());
    };
    let owner = text(conn, "SELECT project_id FROM jobs WHERE id = ?1", job_id).await?;
    if owner.as_deref() == Some(project_id) {
        Ok(())
    } else {
        refused("only the operator and this project's own agents may write to its channels")
    }
}

pub async fn admit_caller(db: &LocalDb, caller: &Caller, project_id: &str) -> Result<(), String> {
    db.read(|conn| {
        let (caller, project_id) = (caller.clone(), project_id.to_string());
        Box::pin(async move { admit_caller_conn(conn, &caller, &project_id).await })
    })
    .await
    .map_err(|error| error.to_string())
}

impl Target {
    async fn admit_conn(&self, conn: &TrackedConnection) -> DbResult<()> {
        admit_caller_conn(conn, &self.caller, &self.project_id).await?;
        let owner = text(
            conn,
            "SELECT project_id FROM linear_sessions WHERE id = ?1",
            &self.session_id,
        )
        .await?;
        if owner.as_deref() == Some(self.project_id.as_str()) {
            Ok(())
        } else {
            refused(format!(
                "this project has no Linear session `{}`",
                self.session_id
            ))
        }
    }

    async fn issue_conn(&self, conn: &TrackedConnection, number: i64) -> DbResult<String> {
        match ISSUE_BY_NUMBER
            .fetch_one(conn, (self.project_id.as_str(), number))
            .await?
        {
            Some(row) => row.text(0),
            None => refused(format!("this project has no issue {number}")),
        }
    }

    async fn queue_state_conn(&self, conn: &TrackedConnection) -> DbResult<Queued> {
        let status = text(
            conn,
            "SELECT status FROM project_linear_connections WHERE project_id = ?1",
            &self.project_id,
        )
        .await?;
        let queued = match status.as_deref() {
            Some(store::CONNECTED) => Queued::Sending,
            Some(store::NEEDS_SIGN_IN) => Queued::AwaitingSignIn,
            _ => {
                return refused(
                    "this project is not connected to Linear; the operator connects it in the project's Settings",
                )
            }
        };
        if store::admits_conn(conn, &self.session_id, false).await? {
            Ok(queued)
        } else {
            refused("this session belongs to a Linear app or workspace the project is no longer connected to")
        }
    }
}

pub async fn set_issue(
    db: &LocalDb,
    target: &Target,
    number: Option<i64>,
    dry_run: bool,
) -> Result<(), String> {
    if dry_run {
        db.read(|conn| {
            let target = target.clone();
            Box::pin(async move { issue_to_set_conn(conn, &target, number).await.map(drop) })
        })
        .await
    } else {
        db.write(|conn| {
            let target = target.clone();
            Box::pin(async move {
                let issue_id = issue_to_set_conn(conn, &target, number).await?;
                let at = now();
                conn.execute(
                    "UPDATE linear_sessions
                        SET issue_id = ?2, attached_at = ?3, stopped_at = NULL, updated_at = ?4
                      WHERE id = ?1",
                    params![
                        target.session_id.as_str(),
                        issue_id.as_deref(),
                        issue_id.is_some().then_some(at),
                        at
                    ],
                )
                .await?;
                store::withdraw_previews_conn(conn, &target.session_id).await
            })
        })
        .await
    }
    .map_err(|error| error.to_string())
}

async fn issue_to_set_conn(
    conn: &TrackedConnection,
    target: &Target,
    number: Option<i64>,
) -> DbResult<Option<String>> {
    target.admit_conn(conn).await?;
    match number {
        Some(number) => target.issue_conn(conn, number).await.map(Some),
        None => Ok(None),
    }
}

const WORK_HAS_RUN: &str = "SELECT j.id FROM jobs j JOIN issues i ON i.id = j.issue_id
      WHERE i.id = ?1 AND i.status NOT IN ('merged', 'closed', 'done')
        AND j.status NOT IN ('complete', 'failed', 'cancelled')
        AND EXISTS (SELECT 1 FROM runs r WHERE r.job_id = j.id) LIMIT 1";

// WHY: this reads after the attachment is committed. A launch creates its run before it reads the
// attachment, so a job starting meanwhile is found here, or reads the session itself, or both.
pub async fn attachment_notice(
    db: &LocalDb,
    project_id: &str,
    number: i64,
) -> Result<Option<String>, String> {
    let issue_id = db
        .query_text(
            "SELECT id FROM issues WHERE project_id = ?1 AND number = ?2",
            (project_id.to_string(), number),
        )
        .await
        .map_err(|error| error.to_string())?;
    let Some(issue_id) = issue_id else {
        return Ok(None);
    };
    let working = db
        .query_text(WORK_HAS_RUN, (issue_id.clone(),))
        .await
        .map_err(|error| error.to_string())?;
    if working.is_none() {
        return Ok(None);
    }
    let sessions = cairn_core::linear::attached_sessions(db, &issue_id).await?;
    Ok(cairn_core::linear::render_attached_sessions(&sessions))
}

#[derive(Debug, Clone, PartialEq)]
pub struct Activity {
    pub content: serde_json::Value,
    pub ephemeral: bool,
}

pub async fn say(
    db: &LocalDb,
    target: &Target,
    activity: &Activity,
    dry_run: bool,
) -> Result<Queued, String> {
    if dry_run {
        db.read(|conn| {
            let target = target.clone();
            Box::pin(async move {
                target.admit_conn(conn).await?;
                target.queue_state_conn(conn).await
            })
        })
        .await
    } else {
        let key = format!("reply:{}", uuid::Uuid::new_v4());
        db.write(|conn| {
            let target = target.clone();
            let outgoing = Outgoing {
                dedupe_key: key.clone(),
                content: activity.content.clone(),
                major: false,
                progress: false,
                ephemeral: activity.ephemeral,
            };
            Box::pin(async move {
                target.admit_conn(conn).await?;
                let queued = target.queue_state_conn(conn).await?;
                store::enqueue_conn(conn, &target.project_id, &target.session_id, &outgoing)
                    .await?;
                Ok(queued)
            })
        })
        .await
    }
    .map_err(|error| error.to_string())
}
