use crate::transitions::Resolution;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Cleanup {
    Issue {
        issue_id: String,
        resolution: Resolution,
        generation: i64,
        token: String,
        attempts: i64,
        pending_reason: Option<String>,
    },
    Calls {
        turn_id: String,
        run_id: String,
        resolution: Resolution,
        attempts: i64,
        pending_reason: Option<String>,
    },
}

pub const RETRY_BASE_MS: i64 = 5_000;
pub const RETRY_CAP_MS: i64 = 60_000;

pub fn retry_delay_ms(attempts: i64) -> i64 {
    let doublings = attempts.clamp(0, 16) as u32;
    RETRY_BASE_MS
        .saturating_mul(1_i64 << doublings)
        .min(RETRY_CAP_MS)
}

fn resolution_text(resolution: Resolution) -> &'static str {
    resolution.status()
}

pub(crate) fn parse_resolution(status: &str) -> Option<Resolution> {
    match status {
        "merged" => Some(Resolution::Merged),
        "closed" => Some(Resolution::Closed),
        "done" => Some(Resolution::Done),
        _ => None,
    }
}

pub async fn record_issue(
    conn: &TrackedConnection,
    issue_id: &str,
    resolution: Resolution,
) -> DbResult<()> {
    conn.execute(
        concat!("INSERT INTO resolution_cleanups(kind,subject_id,run_id,resolution,resolution_generation,token,recorded_at)
         SELECT 'issue', id, NULL, ?2, resolution_generation, lower(hex(randomblob(16))), unixepoch()
           FROM issues WHERE id=?1 AND status IN (", cairn_db::resolved_issue_statuses_sql!(), ")
         ON CONFLICT(kind,subject_id) DO UPDATE SET
             resolution=excluded.resolution,
             resolution_generation=excluded.resolution_generation,
             token=excluded.token,
             recorded_at=excluded.recorded_at,
             attempts=0,
             retry_at_ms=NULL,
             pending_reason=NULL,
             resources_settled_at_ms=NULL,
             tail_settled_at_ms=NULL,
             teardown_settled_at_ms=NULL,
             scratch_settled_at_ms=NULL"),
        params![issue_id, resolution_text(resolution)],
    )
    .await?;
    Ok(())
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub async fn record_acquisition_for_test(
    conn: &TrackedConnection,
    issue_id: &str,
    resolution: Resolution,
) -> DbResult<()> {
    record_acquisition(conn, issue_id, resolution).await
}

pub(crate) async fn record_acquisition(
    conn: &TrackedConnection,
    issue_id: &str,
    resolution: Resolution,
) -> DbResult<()> {
    conn.execute(
        concat!("INSERT INTO resolution_cleanups(kind,subject_id,run_id,resolution,resolution_generation,token,recorded_at,
                                          tail_settled_at_ms,teardown_settled_at_ms,scratch_settled_at_ms)
         SELECT 'issue', id, NULL, ?2, resolution_generation, lower(hex(randomblob(16))), unixepoch(),
                unixepoch()*1000, unixepoch()*1000, unixepoch()*1000
           FROM issues WHERE id=?1 AND status IN (", cairn_db::resolved_issue_statuses_sql!(), ")
         ON CONFLICT(kind,subject_id) DO UPDATE SET
             resolution=excluded.resolution,
             resolution_generation=excluded.resolution_generation,
             token=excluded.token,
             recorded_at=excluded.recorded_at,
             attempts=0,
             retry_at_ms=NULL,
             pending_reason=NULL,
             resources_settled_at_ms=NULL"),
        params![issue_id, resolution_text(resolution)],
    )
    .await?;
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[doc(hidden)]
pub struct IssueEntry {
    pub resolution: Resolution,
    pub generation: i64,
    pub token: String,
    pub resources_settled_at_ms: Option<i64>,
    pub tail_settled_at_ms: Option<i64>,
    pub teardown_settled_at_ms: Option<i64>,
    pub scratch_settled_at_ms: Option<i64>,
}

#[doc(hidden)]
pub async fn issue_entry(db: &LocalDb, issue_id: &str) -> DbResult<Option<IssueEntry>> {
    let row = db
        .query_opt(
            "SELECT resolution, resolution_generation, token, resources_settled_at_ms,
                    tail_settled_at_ms, teardown_settled_at_ms, scratch_settled_at_ms
             FROM resolution_cleanups WHERE kind='issue' AND subject_id=?1",
            params![issue_id],
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_i64(1)?,
                    row.opt_text(2)?,
                    (
                        row.opt_i64(3)?,
                        row.opt_i64(4)?,
                        row.opt_i64(5)?,
                        row.opt_i64(6)?,
                    ),
                ))
            },
        )
        .await?;
    Ok(row.and_then(|(resolution, generation, token, marks)| {
        Some(IssueEntry {
            resolution: parse_resolution(&resolution)?,
            generation: generation.unwrap_or_default(),
            token: token.unwrap_or_default(),
            resources_settled_at_ms: marks.0,
            tail_settled_at_ms: marks.1,
            teardown_settled_at_ms: marks.2,
            scratch_settled_at_ms: marks.3,
        })
    }))
}

const CLEAR_SETTLED_SQL: &str = "DELETE FROM resolution_cleanups
     WHERE kind='issue' AND subject_id=?1
       AND resources_settled_at_ms IS NOT NULL
       AND tail_settled_at_ms IS NOT NULL
       AND teardown_settled_at_ms IS NOT NULL
       AND scratch_settled_at_ms IS NOT NULL";

#[doc(hidden)]
pub async fn mark_resources_settled(db: &LocalDb, issue_id: &str, token: &str) -> DbResult<bool> {
    mark(
        db,
        "UPDATE resolution_cleanups SET resources_settled_at_ms=?3
         WHERE kind='issue' AND subject_id=?1 AND token=?2",
        issue_id,
        cairn_db::turso::Value::Text(token.to_string()),
    )
    .await
}

#[doc(hidden)]
pub async fn mark_tail_settled(db: &LocalDb, issue_id: &str, generation: i64) -> DbResult<bool> {
    mark(
        db,
        "UPDATE resolution_cleanups SET tail_settled_at_ms=?3
         WHERE kind='issue' AND subject_id=?1 AND resolution_generation=?2",
        issue_id,
        cairn_db::turso::Value::Integer(generation),
    )
    .await
}

#[doc(hidden)]
pub async fn mark_teardown_settled(
    db: &LocalDb,
    issue_id: &str,
    generation: i64,
) -> DbResult<bool> {
    mark(
        db,
        "UPDATE resolution_cleanups SET teardown_settled_at_ms=?3
         WHERE kind='issue' AND subject_id=?1 AND resolution_generation=?2",
        issue_id,
        cairn_db::turso::Value::Integer(generation),
    )
    .await
}

#[doc(hidden)]
pub async fn mark_scratch_settled(db: &LocalDb, issue_id: &str, generation: i64) -> DbResult<bool> {
    mark(
        db,
        "UPDATE resolution_cleanups SET scratch_settled_at_ms=?3
         WHERE kind='issue' AND subject_id=?1 AND resolution_generation=?2",
        issue_id,
        cairn_db::turso::Value::Integer(generation),
    )
    .await
}

async fn mark(
    db: &LocalDb,
    update: &'static str,
    issue_id: &str,
    enrolment: cairn_db::turso::Value,
) -> DbResult<bool> {
    let issue_id = issue_id.to_string();
    let now_ms = chrono::Utc::now().timestamp_millis();
    db.write(move |conn| {
        let (issue_id, enrolment) = (issue_id.clone(), enrolment.clone());
        Box::pin(async move {
            conn.execute(update, params![issue_id.as_str(), enrolment, now_ms])
                .await?;
            let cleared = conn
                .execute(CLEAR_SETTLED_SQL, params![issue_id.as_str()])
                .await?;
            Ok(cleared > 0)
        })
    })
    .await
}

#[doc(hidden)]
pub async fn issue_enrolment(db: &LocalDb, issue_id: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT token FROM resolution_cleanups WHERE kind='issue' AND subject_id=?1",
        params![issue_id],
        |row| row.opt_text(0),
    )
    .await
    .map(Option::flatten)
}

#[doc(hidden)]
pub async fn clear_issue(db: &LocalDb, issue_id: &str, token: &str) -> DbResult<()> {
    db.execute(
        "DELETE FROM resolution_cleanups
         WHERE kind='issue' AND subject_id=?1 AND token=?2",
        params![issue_id, token],
    )
    .await?;
    Ok(())
}

pub(crate) async fn clear_issue_any(conn: &TrackedConnection, issue_id: &str) -> DbResult<()> {
    conn.execute(
        "DELETE FROM resolution_cleanups WHERE kind='issue' AND subject_id=?1",
        params![issue_id],
    )
    .await?;
    Ok(())
}

#[doc(hidden)]
pub async fn clear_calls(db: &LocalDb, turn_id: &str) -> DbResult<()> {
    db.execute(
        "DELETE FROM resolution_cleanups WHERE kind='calls' AND subject_id=?1",
        params![turn_id],
    )
    .await?;
    Ok(())
}

#[doc(hidden)]
pub async fn defer_issue(
    db: &LocalDb,
    issue_id: &str,
    token: &str,
    attempts: i64,
    now_ms: i64,
    reason: &str,
) -> DbResult<bool> {
    let deferred = db
        .execute(
            "UPDATE resolution_cleanups
             SET attempts=attempts+1, retry_at_ms=?3, pending_reason=?4
             WHERE kind='issue' AND subject_id=?1 AND token=?2",
            params![
                issue_id,
                token,
                now_ms.saturating_add(retry_delay_ms(attempts)),
                reason
            ],
        )
        .await?;
    Ok(deferred > 0)
}

pub(crate) async fn defer_calls(
    db: &LocalDb,
    turn_id: &str,
    attempts: i64,
    now_ms: i64,
    reason: &str,
) -> DbResult<bool> {
    let deferred = db
        .execute(
            "UPDATE resolution_cleanups
             SET attempts=attempts+1, retry_at_ms=?2, pending_reason=?3
             WHERE kind='calls' AND subject_id=?1",
            params![
                turn_id,
                now_ms.saturating_add(retry_delay_ms(attempts)),
                reason
            ],
        )
        .await?;
    Ok(deferred > 0)
}

pub(crate) async fn pending(db: &LocalDb, now_ms: i64) -> DbResult<Vec<Cleanup>> {
    let rows = db
        .query_all(
            "SELECT kind, subject_id, run_id, resolution, resolution_generation, token,
                    attempts, pending_reason
             FROM resolution_cleanups
             WHERE retry_at_ms IS NULL OR retry_at_ms <= ?1",
            params![now_ms],
            |row| {
                Ok((
                    (row.text(0)?, row.text(1)?, row.opt_text(2)?, row.text(3)?),
                    (row.opt_i64(4)?, row.opt_text(5)?),
                    (row.i64(6)?, row.opt_text(7)?),
                ))
            },
        )
        .await?;
    Ok(rows
        .into_iter()
        .filter_map(
            |((kind, subject, run, resolution), (generation, token), (attempts, reason))| {
                let resolution = parse_resolution(&resolution)?;
                match kind.as_str() {
                    "issue" => Some(Cleanup::Issue {
                        issue_id: subject,
                        resolution,
                        generation: generation.unwrap_or_default(),
                        token: token.unwrap_or_default(),
                        attempts,
                        pending_reason: reason,
                    }),
                    "calls" => Some(Cleanup::Calls {
                        turn_id: subject,
                        run_id: run?,
                        resolution,
                        attempts,
                        pending_reason: reason,
                    }),
                    _ => None,
                }
            },
        )
        .collect())
}

pub async fn note_acquisition(db: &LocalDb, job_id: &str) -> Result<usize, String> {
    let found = crate::execution::teardown::resolved_resource_issues(db, job_id).await?;
    if found.is_empty() {
        return Ok(0);
    }
    let recorded = found.len();
    db.write(|conn| {
        let found = found.clone();
        Box::pin(async move {
            for (issue_id, status) in &found {
                if let Some(resolution) = parse_resolution(status) {
                    record_acquisition(conn, issue_id, resolution).await?;
                }
            }
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    Ok(recorded)
}

#[doc(hidden)]
pub async fn note_acquisition_conn(conn: &TrackedConnection, job_id: &str) -> DbResult<()> {
    let mut rows = conn
        .query(
            crate::execution::teardown::RESOLVED_RESOURCE_ISSUES_SQL,
            params![job_id],
        )
        .await?;
    let mut found = Vec::new();
    while let Some(row) = rows.next().await? {
        found.push((row.text(0)?, row.text(1)?));
    }
    drop(rows);
    for (issue_id, status) in found {
        if let Some(resolution) = parse_resolution(&status) {
            record_acquisition(conn, &issue_id, resolution).await?;
        }
    }
    Ok(())
}

pub async fn register_output_capture(
    conn: &TrackedConnection,
    capture: &cairn_core_base::execution_outputs::BatchCapture,
) -> DbResult<()> {
    if capture.register_in(conn).await? {
        note_acquisition_conn(conn, capture.job_id()).await?;
    }
    Ok(())
}

pub async fn note_job_acquisition(dbs: &cairn_core_base::db::DbState, job_id: &str) {
    let result = match cairn_core_base::routing::owning_db_for_job(dbs, job_id).await {
        Ok(db) => note_acquisition(&db, job_id).await,
        Err(error) => Err(error.to_string()),
    };
    if let Err(error) = result {
        tracing::warn!(target: "execution::teardown", %job_id, %error,
            "could not check a new resource's owner against resolved issues");
    }
}

pub(crate) async fn note_acquisition_logged(db: &LocalDb, job_id: &str) {
    if let Err(error) = note_acquisition(db, job_id).await {
        tracing::warn!(target: "execution::teardown", %job_id, %error,
            "could not check a new resource's owner against resolved issues");
    }
}

pub fn observe_job_residencies(orch: &crate::orchestrator::Orchestrator) {
    let dbs = orch.db.clone();
    orch.fleet.subscribe_job_residency_observed(move |job_id| {
        let dbs = dbs.clone();
        cairn_common::task::spawn(async move {
            note_job_acquisition(&dbs, &job_id).await;
        });
    });
}

#[cfg(any(test, feature = "test-utils"))]
#[path = "resolution_cleanups_testing.rs"]
pub mod testing;
