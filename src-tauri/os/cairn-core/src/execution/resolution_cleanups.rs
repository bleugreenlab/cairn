//! The resolution cleanups still owed, as a stored set.
//!
//! After a resolution's row, this set is the one record of what the
//! resolution still owes, and only the holder of the issue's resolution guard
//! settles it. An `issue` entry owes three things, each marked when it is
//! settled:
//!
//! - the **tail**: the steps after the row (check cancellation, the job
//!   projection, the announcement, the nudges), marked by
//!   `issues::status::resolve_terminal_locked` when they have run;
//! - the **teardown**: browsers, previews, dev instances, archival and branch
//!   retirement, marked by `execution::teardown` when it ends; and the
//!   issue's **scratch**, marked separately because it is removed only once
//!   the resources are settled, which can be after the teardown;
//! - the **resources** its jobs hold: processes, terminals and their output,
//!   batches, check requests, execution environments, and the unanswered tool
//!   calls of the turns it cancelled, marked by a settlement pass that leaves
//!   nothing pending and no process live.
//!
//! Any of the three can be cut short (an executor away, an exit not yet
//! reported, a restart mid-tail), so something must finish it. The retry reads
//! `resolution_cleanups` and nothing else (`execution::teardown::settle_owed`);
//! it never re-derives which resolved owners still hold resources.
//!
//! The set is kept true at the moments it changes, in the transaction that
//! changes it:
//!
//! - an issue resolving records an `issue` entry owing all three
//!   ([`record_issue`], from `issues::crud::resolve`), and reopening deletes
//!   it ([`clear_issue_any`]);
//! - each mark is written for the enrolment it settled, and the entry is
//!   deleted once all are set ([`mark_resources_settled`],
//!   [`mark_tail_settled`], [`mark_teardown_settled`], [`mark_scratch_settled`]);
//! - a resource acquired for an owner whose issue is already resolved records
//!   an entry owing resources ([`note_acquisition`]). Every production insert
//!   into a table settlement reads is held to this by a source scan in this
//!   module's tests;
//! - a turn cancelled by resolution records a `calls` entry through the
//!   `resolution_cleanups_cancelled_turn` trigger (the migration's), and the
//!   retry deletes it once the turn has no open call ([`clear_calls`]).
//!
//! The resources mark is written against the enrolment's token, because an
//! acquisition adds resources and mints a new token. The tail and teardown
//! marks are written against the resolution generation: an acquisition owes
//! neither, so it must not make a tail already under way miss its own mark.
//!
//! A pass that leaves an entry owed defers it ([`defer_issue`],
//! [`defer_calls`]) by [`retry_delay_ms`], and [`pending`] returns only the
//! entries that are due. Every write of an `issue` entry makes it due at once,
//! so an acquisition or re-resolution is never held behind a deferral. Most
//! blockers clear without writing here (a process or terminal exits, a batch
//! ends, a check request settles), so the delay is capped at a minute: that is
//! the most a deferral adds before resolved resources are released.

use crate::transitions::Resolution;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::params;

/// One owed cleanup, as [`pending`] reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Cleanup {
    /// A resolved issue that may still hold resources, as of the resolution
    /// generation it was resolved under.
    Issue {
        issue_id: String,
        resolution: Resolution,
        generation: i64,
        /// This enrolment's token: [`clear_issue`] with it deletes this
        /// enrolment and no later one.
        token: String,
        /// Passes that left this enrolment owed.
        attempts: i64,
        /// Why the last of them did.
        pending_reason: Option<String>,
    },
    /// A resolution-cancelled turn that may still have unanswered calls.
    Calls {
        turn_id: String,
        run_id: String,
        resolution: Resolution,
        attempts: i64,
        pending_reason: Option<String>,
    },
}

/// The first retry of an entry a pass left owed.
pub const RETRY_BASE_MS: i64 = 5_000;
/// The longest an owed entry waits between passes.
pub const RETRY_CAP_MS: i64 = 60_000;

/// How long an entry that `attempts` earlier passes already left owed waits
/// before the next: doubling from [`RETRY_BASE_MS`], capped at
/// [`RETRY_CAP_MS`].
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

/// Record that `issue_id`, just resolved as `resolution`, owes its tail, its
/// teardown and its resources. The generation is the issue's own, read in the
/// same statement, and the row is written only while the issue reads
/// resolved. Every write mints a new token, so a settlement already under way
/// cannot delete or defer this enrolment, and makes the entry due now.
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

/// Record that `issue_id`, already resolved as `resolution`, owes the
/// settlement of a resource acquired since. A new entry owes resources only:
/// the resolution's tail and teardown ran when it was resolved. An existing
/// entry keeps whatever tail and teardown it still owes.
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

/// An issue's `resolution_cleanups` entry, as read under its resolution guard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IssueEntry {
    pub resolution: Resolution,
    pub generation: i64,
    pub token: String,
    /// When a settlement pass left no resource pending (unix ms).
    pub resources_settled_at_ms: Option<i64>,
    /// When the steps after the row ran (unix ms).
    pub tail_settled_at_ms: Option<i64>,
    /// When the background teardown ran (unix ms).
    pub teardown_settled_at_ms: Option<i64>,
    /// When the issue's scratch was removed (unix ms).
    pub scratch_settled_at_ms: Option<i64>,
}

/// The issue's entry, if it has one: what its resolution still owes.
pub(crate) async fn issue_entry(db: &LocalDb, issue_id: &str) -> DbResult<Option<IssueEntry>> {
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

/// Delete the issue's entry once everything it owes is settled.
const CLEAR_SETTLED_SQL: &str = "DELETE FROM resolution_cleanups
     WHERE kind='issue' AND subject_id=?1
       AND resources_settled_at_ms IS NOT NULL
       AND tail_settled_at_ms IS NOT NULL
       AND teardown_settled_at_ms IS NOT NULL
       AND scratch_settled_at_ms IS NOT NULL";

/// Mark the issue's resources settled for the enrolment `token` names, and
/// delete the entry if its tail and teardown are settled too. A newer
/// enrolment (an acquisition since) is never marked. Whether the entry is
/// gone.
pub(crate) async fn mark_resources_settled(
    db: &LocalDb,
    issue_id: &str,
    token: &str,
) -> DbResult<bool> {
    mark(
        db,
        "UPDATE resolution_cleanups SET resources_settled_at_ms=?3
         WHERE kind='issue' AND subject_id=?1 AND token=?2",
        issue_id,
        cairn_db::turso::Value::Text(token.to_string()),
    )
    .await
}

/// Mark the steps after the row settled for resolution `generation`, and
/// delete the entry if its resources and teardown are settled too.
pub(crate) async fn mark_tail_settled(
    db: &LocalDb,
    issue_id: &str,
    generation: i64,
) -> DbResult<bool> {
    mark(
        db,
        "UPDATE resolution_cleanups SET tail_settled_at_ms=?3
         WHERE kind='issue' AND subject_id=?1 AND resolution_generation=?2",
        issue_id,
        cairn_db::turso::Value::Integer(generation),
    )
    .await
}

/// Mark the background teardown settled for resolution `generation`, and
/// delete the entry if its resources and tail are settled too.
pub(crate) async fn mark_teardown_settled(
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

/// Mark the issue's scratch removed for resolution `generation`, and delete
/// the entry if nothing else is owed.
pub(crate) async fn mark_scratch_settled(
    db: &LocalDb,
    issue_id: &str,
    generation: i64,
) -> DbResult<bool> {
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

/// The token of the issue's current enrolment, if it has one. A settlement
/// reads it before it settles anything and clears with it afterwards.
pub(crate) async fn issue_enrolment(db: &LocalDb, issue_id: &str) -> DbResult<Option<String>> {
    db.query_opt(
        "SELECT token FROM resolution_cleanups WHERE kind='issue' AND subject_id=?1",
        params![issue_id],
        |row| row.opt_text(0),
    )
    .await
    .map(Option::flatten)
}

/// Delete the issue's entry if it is still the enrolment `token` names, owed
/// or not: the entry is stale (the issue no longer reads the resolution it
/// names). An acquisition, a re-resolution or a reopen-then-resolve that wrote
/// the entry since keeps its newer enrolment.
pub(crate) async fn clear_issue(db: &LocalDb, issue_id: &str, token: &str) -> DbResult<()> {
    db.execute(
        "DELETE FROM resolution_cleanups
         WHERE kind='issue' AND subject_id=?1 AND token=?2",
        params![issue_id, token],
    )
    .await?;
    Ok(())
}

/// Delete the issue's entry whatever its generation: the issue reopened, and
/// a retry must never touch reopened work. `calls` entries are kept.
pub(crate) async fn clear_issue_any(conn: &TrackedConnection, issue_id: &str) -> DbResult<()> {
    conn.execute(
        "DELETE FROM resolution_cleanups WHERE kind='issue' AND subject_id=?1",
        params![issue_id],
    )
    .await?;
    Ok(())
}

/// Delete a turn's `calls` entry: none of its calls is open any more.
pub(crate) async fn clear_calls(db: &LocalDb, turn_id: &str) -> DbResult<()> {
    db.execute(
        "DELETE FROM resolution_cleanups WHERE kind='calls' AND subject_id=?1",
        params![turn_id],
    )
    .await?;
    Ok(())
}

/// A pass left the issue's enrolment `token` owed, after `attempts` earlier
/// passes had: it is next due at `now_ms` plus [`retry_delay_ms`]. A newer
/// enrolment is never deferred. Whether a row was deferred.
pub(crate) async fn defer_issue(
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

/// [`defer_issue`] for a turn's `calls` entry.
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

/// Every owed cleanup in `db` that is due at `now_ms`, in one statement.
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

/// A resource was just acquired for `job_id`. If an issue the job's resources
/// settle under (its own, an ancestor's, or the source of the branch it was cut
/// from) is already resolved, record that issue as owed a settlement, so the
/// retry finds the resource. Never refuses the acquisition.
///
/// `db` is the job's own database. Call after the acquisition commits: a
/// resolution that commits in between records its own entry, and one that
/// commits before is seen here.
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

/// [`note_acquisition`] inside the transaction that acquires the resource, for
/// a site that holds that transaction but not its database.
pub(crate) async fn note_acquisition_conn(conn: &TrackedConnection, job_id: &str) -> DbResult<()> {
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

/// Register captured output and record any cleanup obligation in the same transaction.
pub async fn register_output_capture(
    conn: &TrackedConnection,
    capture: &cairn_core_base::execution_outputs::BatchCapture,
) -> DbResult<()> {
    if capture.register_in(conn).await? {
        note_acquisition_conn(conn, capture.job_id()).await?;
    }
    Ok(())
}

/// [`note_acquisition`] for a site that holds the orchestrator's databases but
/// not the job's own: the job's database is routed to first. A failure is
/// logged and never fails the acquisition it follows.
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

/// [`note_acquisition`] on `db`, logging instead of failing.
pub(crate) async fn note_acquisition_logged(db: &LocalDb, job_id: &str) {
    if let Err(error) = note_acquisition(db, job_id).await {
        tracing::warn!(target: "execution::teardown", %job_id, %error,
            "could not check a new resource's owner against resolved issues");
    }
}

/// Record an entry whenever an executor is first seen holding a job's
/// residency: a placement for a resolved owner, or an executor re-advertising
/// an environment after this runner restarted. Installed once per runner.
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

#[cfg(test)]
#[path = "resolution_cleanups_tests.rs"]
mod tests;
