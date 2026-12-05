//! One-shot scheduled measurements owned by a durable thread home.
//!
//! `append {measure:{at|in, sql, source, reason, issue?}}` on a thread's wakes
//! resource files a read-only query over existing telemetry (`cairn://db`, or a
//! search corpus's `?sql=`) to run once at a due time. The statement is
//! validated when filed, so a typo fails now rather than when it comes due. At
//! the due time the recipe scheduler, the same loop that fires recurring wake
//! schedules, runs it as the thread's own read (so the source's read-only rules,
//! bound and paging all apply) and wakes the thread with the reason, the query,
//! the rows or the error, and a link that re-runs it. A measurement that names
//! an issue also lands there as a comment, beside the change it judges.

use crate::mcp::types::McpCallbackRequest;
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use crate::storage::{AdHocRead, DbError, LocalDb, RowExt};
use cairn_common::query::QueryParam;
use cairn_common::read::{NaturalUnit, ReadSegment, SegmentKind, SegmentMeta};
use cairn_db::turso::params;
use cairn_uri::CairnResource;

/// The furthest ahead a measurement may be filed.
pub const MAX_MEASURE_DELAY_SECS: i64 = 180 * 24 * 60 * 60;

/// The application database, the one source that is not a search corpus.
pub const APP_DB_SOURCE: &str = "cairn://db";

/// Preparing a statement at filing only plans it; anything longer is a sign
/// the catalog is locked, not that the statement is wrong.
const PREPARE_BOUND: std::time::Duration = std::time::Duration::from_secs(5);

/// The token budget a delivered result renders under. A message rides in the
/// recipient's next prompt, so it is sized like one read segment and pages the
/// rest through the `continue:` footer the read view writes.
const RESULT_TOKEN_BUDGET: u32 = 4_000;

/// How many due measurements one scheduler pass fires.
const DUE_PAGE: i64 = 32;

const SOURCE_EXPECTED: &str = "measure source must be cairn://db (the application database), \
     cairn:@/search (this project's search corpus) or cairn://search (every project's)";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WakeMeasure {
    pub id: String,
    pub home_id: String,
    pub due_at: i64,
    /// Canonical: `cairn://db`, `cairn://p/<project>/search` or `cairn://search`.
    pub source: String,
    pub sql: String,
    pub reason: String,
    pub issue_uri: Option<String>,
    /// `pending` until it fires, then `fired`.
    pub state: String,
    /// `rows`, `error`, or `closed` (the thread was closed when it came due).
    pub outcome: Option<String>,
    pub fired_at: Option<i64>,
    pub created_by: String,
    pub created_at: i64,
}

impl WakeMeasure {
    /// The read the measurement runs, which its delivery offers to re-run.
    pub fn read_uri(&self) -> String {
        measure_read_uri(&self.source, &self.sql)
    }
}

pub fn measure_read_uri(source: &str, sql: &str) -> String {
    format!(
        "{source}?{}",
        cairn_common::query::encode_query_params(&[QueryParam {
            key: "sql".to_string(),
            value: sql.to_string(),
        }])
    )
}

/// What a filing names, validated and canonical.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasureSpec {
    pub due_at: i64,
    pub source: String,
    pub sql: String,
    pub reason: String,
    pub issue_uri: Option<String>,
}

/// The due instant `at` (RFC 3339) or `in` (a compact duration) names, which
/// must lie in the future and within [`MAX_MEASURE_DELAY_SECS`].
pub fn parse_due(at: Option<&str>, after: Option<&str>, now: i64) -> Result<i64, String> {
    let due = match (at, after) {
        (Some(_), Some(_)) => return Err("give the measure at or in, not both".to_string()),
        (None, None) => {
            return Err(
                "payload.measure needs at (RFC 3339, e.g. 2026-12-18T17:00:00-08:00) or in \
                 (e.g. \"14d\")"
                    .to_string(),
            )
        }
        (Some(at), None) => chrono::DateTime::parse_from_rfc3339(at.trim())
            .map_err(|error| {
                format!(
                    "invalid measure at \"{at}\": {error}; write RFC 3339 with an offset, e.g. \
                     2026-12-18T17:00:00-08:00"
                )
            })?
            .timestamp(),
        (None, Some(after)) => {
            let ms = crate::duration::parse_duration_ms(after.trim())
                .map_err(|error| format!("invalid measure in \"{after}\": {error}"))?;
            if ms == 0 {
                return Err("measure in must be longer than zero".to_string());
            }
            let secs = i64::try_from(ms.div_ceil(1_000))
                .map_err(|_| "measure in is too large".to_string())?;
            now.saturating_add(secs)
        }
    };
    if due <= now {
        return Err(format!(
            "measure at {} is not in the future",
            crate::clock::stamp(due).unwrap_or_else(|| due.to_string())
        ));
    }
    if due - now > MAX_MEASURE_DELAY_SECS {
        return Err("a measurement may be filed at most 180 days ahead".to_string());
    }
    Ok(due)
}

/// The canonical address `raw` names: `cairn://db`, a project's search (the
/// deictic `cairn:@/search` resolved against `project`), or `cairn://search`.
pub fn canonical_source(raw: &str, project: &str) -> Result<String, String> {
    let raw = raw.trim();
    let resource = match raw.strip_prefix("cairn:@/") {
        Some("search") => CairnResource::ProjectSearch {
            project: project.to_string(),
        },
        Some(_) => return Err(format!("{SOURCE_EXPECTED} (got \"{raw}\")")),
        None => cairn_uri::classify_uri(raw)
            .map_err(|_| format!("{SOURCE_EXPECTED} (got \"{raw}\")"))?,
    };
    match resource {
        CairnResource::Db => Ok(APP_DB_SOURCE.to_string()),
        CairnResource::ProjectSearch { .. } | CairnResource::WorkspaceSearch => {
            Ok(resource.to_uri())
        }
        _ => Err(format!("{SOURCE_EXPECTED} (got \"{raw}\")")),
    }
}

/// Refuse now what would fail at the due time: the read-only policy
/// `cairn://db?sql=` and search `sql=` apply, and, for the application
/// database, a statement that does not prepare (a parse error, an unknown
/// table or column).
pub async fn validate_measure_sql(
    orch: &Orchestrator,
    source: &str,
    sql: &str,
) -> Result<(), String> {
    let statement = sql.trim().trim_end_matches(';').trim().to_string();
    if source != APP_DB_SOURCE {
        return crate::search::validate_sql(&statement);
    }
    crate::resources::sql_policy::validate_read_only_sql(&statement)?;
    orch.db
        .local
        .read_ad_hoc(
            AdHocRead {
                bound: PREPARE_BOUND,
                on_behalf_of: None,
            },
            move |conn| {
                Box::pin(async move {
                    conn.prepare(&statement).await?;
                    Ok(())
                })
            },
        )
        .await
        .map_err(|error| format!("SQL does not prepare against cairn://db: {error}"))
}

/// The canonical issue `raw` names, refused unless it exists.
pub async fn validate_measure_issue(orch: &Orchestrator, raw: &str) -> Result<String, String> {
    let raw = raw.trim();
    let Ok(CairnResource::Issue { project, number }) = cairn_uri::classify_uri(raw) else {
        return Err(format!(
            "measure issue must be an issue URI, cairn://p/<project>/<number> (got \"{raw}\")"
        ));
    };
    let key = cairn_uri::canonical_project(&project);
    let found = orch
        .db
        .for_project(&key)
        .await
        .query_opt_i64(
            "SELECT 1 FROM issues i JOIN projects p ON i.project_id = p.id \
             WHERE p.key = ?1 AND i.number = ?2 LIMIT 1",
            (key.clone(), number),
        )
        .await
        .map_err(|error| format!("could not look up {raw}: {error}"))?;
    match found {
        Some(_) => Ok(cairn_uri::build_issue_uri(&key, number)),
        None => Err(format!("measure issue {raw} does not exist")),
    }
}

const SELECT_MEASURE: &str = "SELECT id, home_id, due_at, source, sql, reason, issue_uri, state, \
     outcome, fired_at, created_by, created_at FROM wake_measures";

fn measure_from_row(row: &cairn_db::turso::Row) -> Result<WakeMeasure, DbError> {
    Ok(WakeMeasure {
        id: row.text(0)?,
        home_id: row.text(1)?,
        due_at: row.i64(2)?,
        source: row.text(3)?,
        sql: row.text(4)?,
        reason: row.text(5)?,
        issue_uri: row.opt_text(6)?,
        state: row.text(7)?,
        outcome: row.opt_text(8)?,
        fired_at: row.opt_i64(9)?,
        created_by: row.text(10)?,
        created_at: row.i64(11)?,
    })
}

async fn query_measures(
    db: &LocalDb,
    sql: String,
    bind: Vec<cairn_db::turso::Value>,
) -> Result<Vec<WakeMeasure>, String> {
    db.read(move |conn| {
        let sql = sql.clone();
        let bind = bind.clone();
        Box::pin(async move {
            let mut rows = conn.query(&sql, bind).await?;
            let mut measures = Vec::new();
            while let Some(row) = rows.next().await? {
                measures.push(measure_from_row(&row)?);
            }
            Ok(measures)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// A thread's measurements, pending ones first by due time.
pub async fn list_wake_measures(db: &LocalDb, thread_id: &str) -> Result<Vec<WakeMeasure>, String> {
    query_measures(
        db,
        format!(
            "{SELECT_MEASURE} WHERE home_kind = 'thread' AND home_id = ?1 \
             ORDER BY state = 'fired', due_at, id"
        ),
        vec![thread_id.into()],
    )
    .await
}

pub async fn create_wake_measure(
    db: &LocalDb,
    thread_id: &str,
    spec: MeasureSpec,
    created_by: &str,
) -> Result<WakeMeasure, String> {
    if spec.reason.trim().is_empty() {
        return Err("Measure reason cannot be empty".into());
    }
    if !matches!(created_by, "agent" | "user" | "system") {
        return Err("Measure creator must be agent, user, or system".into());
    }
    let measure = WakeMeasure {
        id: uuid::Uuid::new_v4().to_string(),
        home_id: thread_id.to_string(),
        due_at: spec.due_at,
        source: spec.source,
        sql: spec.sql.trim().to_string(),
        reason: spec.reason.trim().to_string(),
        issue_uri: spec.issue_uri,
        state: "pending".into(),
        outcome: None,
        fired_at: None,
        created_by: created_by.to_string(),
        created_at: chrono::Utc::now().timestamp(),
    };
    let saved = measure.clone();
    db.write(move |conn| {
        let m = saved.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status FROM threads WHERE id = ?1",
                    params![m.home_id.as_str()],
                )
                .await?;
            let status = rows.next().await?.map(|row| row.text(0)).transpose()?;
            drop(rows);
            if status.as_deref() != Some("active") {
                return Err(DbError::Internal(format!(
                    "thread is not active: {}",
                    m.home_id
                )));
            }
            conn.execute(
                "INSERT INTO wake_measures (id, home_kind, home_id, due_at, source, sql, reason, \
                 issue_uri, state, created_by, created_at, updated_at) \
                 VALUES (?1, 'thread', ?2, ?3, ?4, ?5, ?6, ?7, 'pending', ?8, ?9, ?9)",
                params![
                    m.id.as_str(),
                    m.home_id.as_str(),
                    m.due_at,
                    m.source.as_str(),
                    m.sql.as_str(),
                    m.reason.as_str(),
                    m.issue_uri.as_deref(),
                    m.created_by.as_str(),
                    m.created_at
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())?;
    Ok(measure)
}

/// Cancel a measurement, pending or fired.
pub async fn delete_wake_measure(db: &LocalDb, thread_id: &str, id: &str) -> Result<bool, String> {
    let (thread_id, id) = (thread_id.to_string(), id.to_string());
    db.write(move |conn| {
        let (thread_id, id) = (thread_id.clone(), id.clone());
        Box::pin(async move {
            Ok(conn
                .execute(
                    "DELETE FROM wake_measures \
                     WHERE id = ?1 AND home_kind = 'thread' AND home_id = ?2",
                    params![id.as_str(), thread_id.as_str()],
                )
                .await?
                > 0)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// The earliest pending due time, read through the partial due index.
pub async fn next_measure_due(db: &LocalDb) -> Result<Option<i64>, String> {
    db.query_opt_i64(
        "SELECT MIN(due_at) FROM wake_measures WHERE state = 'pending'",
        (),
    )
    .await
    .map_err(|error| error.to_string())
}

async fn due_measures(db: &LocalDb, now: i64) -> Result<Vec<WakeMeasure>, String> {
    query_measures(
        db,
        format!(
            "{SELECT_MEASURE} WHERE state = 'pending' AND due_at <= ?1 \
             ORDER BY due_at, id LIMIT {DUE_PAGE}"
        ),
        vec![now.into()],
    )
    .await
}

/// What one firing did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeasureFiring {
    /// Ran and delivered to the thread.
    Delivered,
    /// The thread was closed; consumed without running.
    Closed,
    /// Already fired or deleted.
    Gone,
    /// The thread has no run to address yet; still pending.
    Waiting,
}

enum Recipient {
    Run { job_id: String, run_id: String },
    Waiting,
    Closed,
    Gone,
}

/// Fire every due measurement. `Ok(true)` when one is still waiting for its
/// thread's first run, which the scheduler retries after a pause.
pub async fn fire_due_measures(orch: &Orchestrator, now: i64) -> Result<bool, String> {
    let mut waiting = false;
    let mut first_error = None;
    for measure in due_measures(&orch.db.local, now).await? {
        match fire_wake_measure(orch, &measure, now).await {
            Ok(MeasureFiring::Waiting) => waiting = true,
            Ok(_) => {}
            Err(error) => {
                log::error!("Failed to fire wake measure '{}': {error}", measure.id);
                first_error.get_or_insert(error);
            }
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(waiting),
    }
}

/// Run one measurement and deliver it, exactly once.
///
/// The query runs, and the issue comment is written, before the transaction
/// that rechecks the row is still pending, inserts the `measure:{id}` push and
/// marks it fired. A failure anywhere before that commit leaves it due, so it
/// is retried rather than dropped; the comment is the one effect a crash in
/// that window can repeat.
pub async fn fire_wake_measure(
    orch: &Orchestrator,
    measure: &WakeMeasure,
    now: i64,
) -> Result<MeasureFiring, String> {
    let db = orch.db.local.clone();
    let (id, thread_id) = (measure.id.clone(), measure.home_id.clone());
    let recipient = db
        .write(move |conn| {
            let (id, thread_id) = (id.clone(), thread_id.clone());
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT state FROM wake_measures WHERE id = ?1",
                        params![id.as_str()],
                    )
                    .await?;
                let state = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                if state.as_deref() != Some("pending") {
                    return Ok(Recipient::Gone);
                }
                let mut rows = conn
                    .query(
                        "SELECT status FROM threads WHERE id = ?1",
                        params![thread_id.as_str()],
                    )
                    .await?;
                let status = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                if status.as_deref() != Some("active") {
                    conn.execute(
                        "UPDATE wake_measures SET state = 'fired', outcome = 'closed', \
                         fired_at = ?1, updated_at = ?1 WHERE id = ?2",
                        params![now, id.as_str()],
                    )
                    .await?;
                    return Ok(Recipient::Closed);
                }
                let job_id =
                    crate::threads::ensure_thread_session_conn(conn, &thread_id, None).await?;
                let mut runs = conn
                    .query(
                        "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
                        params![job_id.as_str()],
                    )
                    .await?;
                let run_id = runs.next().await?.map(|row| row.text(0)).transpose()?;
                Ok(match run_id {
                    Some(run_id) => Recipient::Run { job_id, run_id },
                    None => Recipient::Waiting,
                })
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let (job_id, run_id) = match recipient {
        Recipient::Run { job_id, run_id } => (job_id, run_id),
        Recipient::Waiting => return Ok(MeasureFiring::Waiting),
        Recipient::Closed => return Ok(MeasureFiring::Closed),
        Recipient::Gone => return Ok(MeasureFiring::Gone),
    };

    let request = thread_read_request(&run_id);
    let result = run_measure_read(orch, &request, &measure.read_uri()).await;
    let report = render_report(measure, &result);
    let mut content = report.clone();
    if let Some(issue) = measure.issue_uri.as_deref() {
        let note = match comment_on_issue(orch, &request, issue, &report).await {
            Ok(()) => format!("Recorded as a comment on {issue}."),
            Err(error) => format!("Recording this on {issue} failed: {error}"),
        };
        content.push_str("\n\n");
        content.push_str(&note);
    }

    let outcome = if result.failed { "error" } else { "rows" };
    let (id, push_job, push_run) = (measure.id.clone(), job_id.clone(), run_id);
    let delivered = db
        .write(move |conn| {
            let (id, job_id, run_id, content) = (
                id.clone(),
                push_job.clone(),
                push_run.clone(),
                content.clone(),
            );
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT state FROM wake_measures WHERE id = ?1",
                        params![id.as_str()],
                    )
                    .await?;
                let state = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                if state.as_deref() != Some("pending") {
                    return Ok(false);
                }
                let push_key = format!("measure:{id}");
                cairn_attention::direct::insert_system_direct_push_with_key_conn(
                    conn,
                    &job_id,
                    &run_id,
                    &content,
                    DeliveryUrgency::Steer,
                    Some(&push_key),
                )
                .await?;
                conn.execute(
                    "UPDATE wake_measures SET state = 'fired', outcome = ?1, fired_at = ?2, \
                     updated_at = ?2 WHERE id = ?3",
                    params![outcome, now, id.as_str()],
                )
                .await?;
                Ok(true)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if !delivered {
        return Ok(MeasureFiring::Gone);
    }
    // The push is durable once committed: a nudge that cannot resume the
    // session now leaves it for the thread's next wake, not undelivered.
    if let Err(error) =
        crate::messages::delivery::nudge_job_for_urgency(orch, &job_id, DeliveryUrgency::Steer)
    {
        log::warn!(
            "Wake measure '{}' delivered but not nudged: {error}",
            measure.id
        );
    }
    Ok(MeasureFiring::Delivered)
}

/// A model-facing read on behalf of the thread's run, so the measurement is
/// held to exactly what the thread's own `read` of the address would be: its
/// search grant, the source's read-only bound, and a paged row limit.
fn thread_read_request(run_id: &str) -> McpCallbackRequest {
    let mut payload = serde_json::json!({});
    cairn_common::protocol::stamp_callback_origin(
        &mut payload,
        cairn_common::protocol::MODEL_FACING_ORIGIN,
    );
    McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: Some(run_id.to_string()),
        tool: "read".to_string(),
        payload,
        tool_use_id: None,
        origin: None,
    }
}

struct MeasureResult {
    failed: bool,
    text: String,
}

async fn run_measure_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    uri: &str,
) -> MeasureResult {
    let rendered = crate::resources::produce_cairn_resource(orch, request, uri).await;
    // A SQL read that succeeds is a page of records; its refusals and failures
    // (a bound cut, a dropped table) come back as a failed segment or a line.
    if rendered.failed || rendered.natural_unit != NaturalUnit::Record {
        return MeasureResult {
            failed: true,
            text: rendered.content.trim().to_string(),
        };
    }
    let mut meta = SegmentMeta::new(uri, SegmentKind::Resource, rendered.natural_unit);
    meta.total_units = rendered.total_units;
    meta.shown_units = rendered.shown_units.unwrap_or(0);
    meta.offset = rendered.offset.unwrap_or(0).max(0) as usize;
    meta.limit = rendered.limit;
    meta.unit_noun = rendered.unit_noun.map(str::to_string);
    meta.record_prelude_lines = rendered.record_prelude_lines;
    meta.more_records = rendered.more_records;
    meta.unit_ends = rendered.unit_ends;
    let text = crate::storage::render::render_segment(
        ReadSegment::text(rendered.content, meta),
        RESULT_TOKEN_BUDGET,
        &crate::token_meters::O200K_TOKEN_METER,
    )
    .text;
    MeasureResult {
        failed: false,
        text: text.trim_end().to_string(),
    }
}

fn render_report(measure: &WakeMeasure, result: &MeasureResult) -> String {
    let stamp = |at: i64| crate::clock::stamp(at).unwrap_or_else(|| at.to_string());
    let mut out = format!(
        "Scheduled measurement: {}\n\nFiled {} for {}",
        measure.reason,
        stamp(measure.created_at),
        stamp(measure.due_at)
    );
    if let Some(issue) = measure.issue_uri.as_deref() {
        out.push_str(&format!(", judging {issue}"));
    }
    out.push_str(&format!(
        ".\n\nQuery on {}:\n```sql\n{}\n```\n\n",
        measure.source, measure.sql
    ));
    out.push_str(if result.failed {
        "The query failed:\n"
    } else {
        "Result:\n"
    });
    out.push_str(&format!("```\n{}\n```\n\n", result.text));
    out.push_str(&format!("Re-run: read `{}`", measure.read_uri()));
    out
}

async fn comment_on_issue(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    issue: &str,
    content: &str,
) -> Result<(), String> {
    let Ok(CairnResource::Issue { project, number }) = cairn_uri::classify_uri(issue) else {
        return Err(format!("{issue} is not an issue URI"));
    };
    crate::mcp::handlers::comments_artifacts::append_issue_comment(
        orch, request, &project, number, content,
    )
    .await
    .map(drop)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::DbState;
    use crate::orchestrator::OrchestratorBuilder;
    use crate::services::testing::TestServicesBuilder;
    use crate::storage::SearchIndex;
    use std::sync::Arc;

    fn orchestrator_over(db: Arc<DbState>) -> Orchestrator {
        OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            tempfile::tempdir().unwrap().keep(),
        )
        .build()
    }

    /// A project `p` with issue 7, an active thread with a session and a run,
    /// and a `samples` table for measurements to count.
    async fn fixture(name: &str) -> (Arc<DbState>, String) {
        let local = crate::storage::migrated_test_db(name).await;
        local
            .execute_script(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
                   VALUES('p','w','P','p','/tmp',1,1);
                 INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                   VALUES('issue-7','p',7,'Judged change','active',1,1);
                 INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
                   VALUES('thread','p','general','active','none',1,1);
                 CREATE TABLE samples(id INTEGER PRIMARY KEY, label TEXT);
                 CREATE TABLE retired(id INTEGER PRIMARY KEY);
                 INSERT INTO samples(id, label) VALUES (1, 'alpha'), (2, 'beta');",
            )
            .await
            .unwrap();
        let job_id = local
            .write(|conn| {
                Box::pin(async move {
                    let job_id =
                        crate::threads::ensure_thread_session_conn(conn, "thread", None).await?;
                    conn.execute(
                        "INSERT INTO runs(id, project_id, job_id, status, created_at, updated_at)
                         VALUES('measure-run','p',?1,'live',1,1)",
                        params![job_id.as_str()],
                    )
                    .await?;
                    Ok(job_id)
                })
            })
            .await
            .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        (Arc::new(DbState::new(Arc::new(local), search)), job_id)
    }

    async fn file(db: &LocalDb, sql: &str, issue: Option<&str>) -> WakeMeasure {
        let now = chrono::Utc::now().timestamp();
        create_wake_measure(
            db,
            "thread",
            MeasureSpec {
                due_at: parse_due(None, Some("1s"), now).unwrap(),
                source: APP_DB_SOURCE.to_string(),
                sql: sql.to_string(),
                reason: "adoption of samples".to_string(),
                issue_uri: issue.map(str::to_string),
            },
            "agent",
        )
        .await
        .unwrap()
    }

    /// The system messages delivered to `job_id`, one per `measure:` push.
    async fn delivered(db: &LocalDb, job_id: &str) -> Vec<String> {
        let pushes = db
            .query_opt_i64(
                "SELECT COUNT(*) FROM attention_pushes WHERE recipient = ?1 AND key LIKE 'measure:%'",
                (job_id.to_string(),),
            )
            .await
            .unwrap()
            .unwrap_or(0);
        let ids = db
            .query_all(
                "SELECT message_id FROM message_recipients WHERE recipient_job_id = ?1",
                (job_id.to_string(),),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(pushes as usize, ids.len(), "one message per push");
        let mut contents = Vec::new();
        for id in ids {
            let message = crate::messages::db::get_message_by_id_async(db, &id)
                .await
                .unwrap()
                .unwrap();
            contents.push(message.content);
        }
        contents
    }

    async fn comments(db: &LocalDb) -> Vec<String> {
        db.query_all(
            "SELECT content FROM comments WHERE issue_id = 'issue-7'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn filing_refuses_writes_and_statements_that_do_not_prepare() {
        let (db, _) = fixture("measure-validate.db").await;
        let orch = orchestrator_over(db);
        validate_measure_sql(&orch, APP_DB_SOURCE, "SELECT count(*) FROM samples;")
            .await
            .unwrap();
        for (sql, expected) in [
            ("DELETE FROM samples", "Unsupported SQL statement 'DELETE'"),
            (
                "WITH x AS (SELECT 1) INSERT INTO samples SELECT * FROM x",
                "not read-only",
            ),
            ("SELECT label FROM samples WHERE", "does not prepare"),
            ("SELECT * FROM no_such_table", "does not prepare"),
        ] {
            let error = validate_measure_sql(&orch, APP_DB_SOURCE, sql)
                .await
                .unwrap_err();
            assert!(error.contains(expected), "{sql}: {error}");
        }
        let search = canonical_source("cairn:@/search", "p").unwrap();
        assert_eq!(search, "cairn://p/p/search");
        validate_measure_sql(&orch, &search, "SELECT count(*) FROM documents")
            .await
            .unwrap();
        validate_measure_sql(&orch, &search, "DELETE FROM documents")
            .await
            .unwrap_err();
        canonical_source("cairn:~/db", "p").unwrap_err();
        assert!(validate_measure_issue(&orch, "cairn://p/p/7").await.is_ok());
        validate_measure_issue(&orch, "cairn://p/p/8")
            .await
            .unwrap_err();
    }

    #[test]
    fn the_due_time_is_in_the_future_and_bounded() {
        let now = 1_000_000;
        assert_eq!(parse_due(None, Some("1s"), now), Ok(now + 1));
        assert_eq!(parse_due(None, Some("14d"), now), Ok(now + 14 * 86_400));
        assert_eq!(
            parse_due(Some("1970-01-12T13:46:41Z"), None, now),
            Ok(now + 1)
        );
        parse_due(Some("1970-01-01T00:00:00Z"), None, now).unwrap_err();
        parse_due(None, Some("181d"), now).unwrap_err();
        parse_due(Some("2026-12-18"), None, now).unwrap_err();
        parse_due(Some("1970-01-12T13:46:41Z"), Some("1s"), now).unwrap_err();
        parse_due(None, None, now).unwrap_err();
    }

    /// Filed with `in:"1s"`, measurements survive a restart (a fresh
    /// orchestrator over the same database finds them through the due index)
    /// and each fires once: one delivers its rows and records them on its
    /// issue, and one whose table was dropped meanwhile delivers its error.
    #[tokio::test]
    async fn due_measures_deliver_rows_or_their_error_and_fire_once() {
        let (db, job_id) = fixture("measure-fire.db").await;
        let (measure, broken) = {
            let before_restart = orchestrator_over(db.clone());
            (
                file(
                    &before_restart.db.local,
                    "SELECT label FROM samples ORDER BY id",
                    Some("cairn://p/p/7"),
                )
                .await,
                file(&before_restart.db.local, "SELECT id FROM retired", None).await,
            )
        };
        db.local.execute("DROP TABLE retired", ()).await.unwrap();
        let orch = orchestrator_over(db.clone());
        let first_due = measure.due_at.min(broken.due_at);
        let last_due = measure.due_at.max(broken.due_at);
        assert_eq!(
            next_measure_due(&orch.db.local).await.unwrap(),
            Some(first_due)
        );
        assert!(!fire_due_measures(&orch, first_due - 1).await.unwrap());
        assert!(
            delivered(&db.local, &job_id).await.is_empty(),
            "not due yet"
        );

        for _ in 0..2 {
            assert!(!fire_due_measures(&orch, last_due).await.unwrap());
        }
        let pushes = delivered(&db.local, &job_id).await;
        assert_eq!(pushes.len(), 2, "{pushes:?}");
        let push = pushes
            .iter()
            .find(|push| push.contains("FROM samples"))
            .unwrap();
        for expected in [
            "adoption of samples",
            "SELECT label FROM samples ORDER BY id",
            "alpha\nbeta",
            "Re-run: read `cairn://db?sql=",
            "Recorded as a comment on cairn://p/p/7.",
        ] {
            assert!(push.contains(expected), "{expected:?} in {push}");
        }
        let comments = comments(&db.local).await;
        assert_eq!(comments.len(), 1, "{comments:?}");
        assert!(comments[0].contains("alpha\nbeta"), "{}", comments[0]);

        let failed = pushes
            .iter()
            .find(|push| push.contains("FROM retired"))
            .unwrap();
        assert!(failed.contains("The query failed"), "{failed}");
        assert!(failed.contains("no such table"), "{failed}");

        let outcomes: Vec<_> = list_wake_measures(&db.local, "thread")
            .await
            .unwrap()
            .into_iter()
            .map(|listed| (listed.id, listed.state, listed.outcome))
            .collect();
        for (id, outcome) in [(&measure.id, "rows"), (&broken.id, "error")] {
            assert!(
                outcomes.contains(&(id.clone(), "fired".into(), Some(outcome.into()))),
                "{outcomes:?}"
            );
        }
        assert_eq!(next_measure_due(&db.local).await.unwrap(), None);
    }
}
