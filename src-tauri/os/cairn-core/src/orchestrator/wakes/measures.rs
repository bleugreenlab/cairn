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
//!
//! A change that adds a table or column merges before it is deployed, so its
//! own measurement names schema the running build lacks. When that is the only
//! reason the statement does not prepare, and the measure's `issue` is merged
//! but not contained in the running build (the rebuild wake's store-ancestry
//! test), the filing is accepted with its validation pending. The boot pass
//! ([`validate_pending_measures`]) prepares it at the first boot whose build
//! contains the issue: silently recorded `validated`, or `failed` with one wake
//! to the thread so it can re-file long before the due time. A due time that
//! arrives first simply runs the query, as any measurement does.

use super::rebuild::{current_boot, issue_merge_commit, Containment, RunnerBoot, StoreContainment};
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
    pub validation: MeasureValidation,
    /// Why the boot pass found the statement still does not prepare.
    pub validation_error: Option<String>,
}

/// Whether a measurement's statement has prepared against a schema holding
/// everything it names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeasureValidation {
    /// Prepared at filing, or at the first boot containing its issue.
    Validated,
    /// Filed naming schema its undeployed `issue` adds; the first boot whose
    /// build contains the issue prepares it.
    Pending,
    /// That boot found it still does not prepare; the thread was told once.
    Failed,
}

impl MeasureValidation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Validated => "validated",
            Self::Pending => "pending",
            Self::Failed => "failed",
        }
    }

    fn parse(raw: &str) -> Result<Self, DbError> {
        match raw {
            "validated" => Ok(Self::Validated),
            "pending" => Ok(Self::Pending),
            "failed" => Ok(Self::Failed),
            other => Err(DbError::Internal(format!(
                "unknown wake measure validation '{other}'"
            ))),
        }
    }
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
    pub validation: MeasureValidation,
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

/// Why a statement was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasureSqlError {
    pub message: String,
    /// The table or column the statement names but the schema lacks, when
    /// that is why it does not prepare; `None` for every other refusal.
    pub missing: Option<String>,
}

impl std::fmt::Display for MeasureSqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// The name in a prepare error's `no such column: X` or `no such table: X`.
fn missing_schema_name(error: &str) -> Option<String> {
    ["no such column: ", "no such table: "]
        .iter()
        .find_map(|marker| {
            let at = error.find(marker)? + marker.len();
            let name: String = error[at..]
                .chars()
                .take_while(|c| !c.is_whitespace() && !matches!(c, ',' | ';' | ')'))
                .collect();
            let name = name.trim_matches(|c| matches!(c, '"' | '\'' | '`'));
            (!name.is_empty()).then(|| name.to_string())
        })
}

/// Refuse now what would fail at the due time: the read-only policy
/// `cairn://db?sql=` and search `sql=` apply, and, for the application
/// database, a statement that does not prepare (a parse error, an unknown
/// table or column, the last named in [`MeasureSqlError::missing`]).
pub async fn validate_measure_sql(
    orch: &Orchestrator,
    source: &str,
    sql: &str,
) -> Result<(), MeasureSqlError> {
    let refused = |message: String| MeasureSqlError {
        message,
        missing: None,
    };
    let statement = sql.trim().trim_end_matches(';').trim().to_string();
    if source != APP_DB_SOURCE {
        return crate::search::validate_sql(&statement).map_err(refused);
    }
    crate::resource_support::sql_policy::validate_read_only_sql(&statement).map_err(refused)?;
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
        .map_err(|error| {
            let message = format!("SQL does not prepare against cairn://db: {error}");
            MeasureSqlError {
                missing: missing_schema_name(&message),
                message,
            }
        })
}

/// `cairn://p/cairn/8251` as `cairn/8251`.
fn issue_label(issue_uri: &str) -> String {
    match cairn_uri::classify_uri(issue_uri) {
        Ok(CairnResource::Issue { project, number }) => {
            format!("{}/{number}", cairn_uri::canonical_project(&project))
        }
        _ => issue_uri.to_string(),
    }
}

/// Whether the running build contains an issue's merge, by the rebuild
/// wake's test: the issue's recorded merge commit against the boot's source
/// commit, in the issue's project store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IssueDeployment {
    Deployed,
    /// Merged, and the running build does not contain the merge commit.
    Undeployed,
    /// Neither can be established; why.
    Unknown(String),
}

pub async fn issue_deployment(
    orch: &Orchestrator,
    issue_uri: &str,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
) -> Result<IssueDeployment, String> {
    let Ok(CairnResource::Issue { project, number }) = cairn_uri::classify_uri(issue_uri) else {
        return Err(format!("{issue_uri} is not an issue URI"));
    };
    let project = cairn_uri::canonical_project(&project);
    let label = format!("{project}/{number}");
    let Some(merge) = issue_merge_commit(orch, &project, number).await? else {
        return Ok(IssueDeployment::Unknown(format!("{label} has not merged")));
    };
    let Some(boot) = boot else {
        return Ok(IssueDeployment::Unknown(
            "this host recorded no runner boot to compare against".to_string(),
        ));
    };
    let Some(boot_commit) = boot.source_commit.as_deref() else {
        return Ok(IssueDeployment::Unknown(
            "the running build records no source commit".to_string(),
        ));
    };
    Ok(
        match containment.contains(&project, &merge, boot_commit).await {
            Ok(true) => IssueDeployment::Deployed,
            Ok(false) => IssueDeployment::Undeployed,
            Err(error) => IssueDeployment::Unknown(format!(
                "the store could not answer whether the running build contains {label}'s merge ({error})"
            )),
        },
    )
}

/// A filing accepted before the schema its query names is deployed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeferredValidation {
    pub missing: String,
    pub issue_uri: String,
}

impl DeferredValidation {
    pub fn describe(&self) -> String {
        let label = issue_label(&self.issue_uri);
        format!(
            "Its query names `{}`, which the running build lacks because it predates {label}'s merge, so the query is validated at the first boot whose build contains {label}.",
            self.missing
        )
    }
}

const DEFER_HINT: &str = "naming in issue the merged issue that adds it lets the measure be accepted while the running build predates that merge, validated at the first boot whose build contains it";

/// Validate a filing's statement: `Ok(None)` when it prepares,
/// `Ok(Some(..))` when it is accepted with validation pending because the
/// one thing it lacks is schema its undeployed `issue` adds, and otherwise
/// the refusal.
pub async fn validate_measure_filing(
    orch: &Orchestrator,
    source: &str,
    sql: &str,
    issue_uri: Option<&str>,
    boot: Option<&RunnerBoot>,
    containment: &dyn Containment,
) -> Result<Option<DeferredValidation>, String> {
    let error = match validate_measure_sql(orch, source, sql).await {
        Ok(()) => return Ok(None),
        Err(error) => error,
    };
    let refused =
        |detail: String| format!("payload.measure.sql is refused: {}{detail}", error.message);
    let Some(missing) = error.missing.clone() else {
        return Err(refused(String::new()));
    };
    let Some(issue) = issue_uri else {
        return Err(refused(format!(
            ". If `{missing}` comes from a change that is merged but not yet deployed, {DEFER_HINT}"
        )));
    };
    let label = issue_label(issue);
    match issue_deployment(orch, issue, boot, containment).await? {
        IssueDeployment::Undeployed => Ok(Some(DeferredValidation {
            missing,
            issue_uri: issue.to_string(),
        })),
        IssueDeployment::Deployed => Err(refused(format!(
            ". The running build already contains {label}, so its schema is what the query runs against; if `{missing}` comes from another change that is merged but not yet deployed, {DEFER_HINT}"
        ))),
        IssueDeployment::Unknown(why) => Err(refused(format!(
            ". It cannot be accepted pending deployment of {label} because {why}; {DEFER_HINT}"
        ))),
    }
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
     outcome, fired_at, created_by, created_at, validation, validation_error FROM wake_measures";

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
        validation: MeasureValidation::parse(&row.text(12)?)?,
        validation_error: row.opt_text(13)?,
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
        validation: spec.validation,
        validation_error: None,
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
                 issue_uri, state, created_by, created_at, updated_at, validation) \
                 VALUES (?1, 'thread', ?2, ?3, ?4, ?5, ?6, ?7, 'pending', ?8, ?9, ?9, ?10)",
                params![
                    m.id.as_str(),
                    m.home_id.as_str(),
                    m.due_at,
                    m.source.as_str(),
                    m.sql.as_str(),
                    m.reason.as_str(),
                    m.issue_uri.as_deref(),
                    m.created_by.as_str(),
                    m.created_at,
                    m.validation.as_str()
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

/// The run a thread home's measurement message is addressed to: its latest,
/// or `Waiting` before its first, or `Closed` when the thread is not active.
async fn thread_recipient_conn(
    conn: &cairn_db::storage::TrackedConnection,
    thread_id: &str,
) -> Result<Recipient, DbError> {
    let mut rows = conn
        .query(
            "SELECT status FROM threads WHERE id = ?1",
            params![thread_id],
        )
        .await?;
    let status = rows.next().await?.map(|row| row.text(0)).transpose()?;
    drop(rows);
    if status.as_deref() != Some("active") {
        return Ok(Recipient::Closed);
    }
    let job_id = crate::threads::ensure_thread_session_conn(conn, thread_id, None).await?;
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
                let recipient = thread_recipient_conn(conn, &thread_id).await?;
                if matches!(recipient, Recipient::Closed) {
                    conn.execute(
                        "UPDATE wake_measures SET state = 'fired', outcome = 'closed', \
                         fired_at = ?1, updated_at = ?1 WHERE id = ?2",
                        params![now, id.as_str()],
                    )
                    .await?;
                }
                Ok(recipient)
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

/// Pending measurements whose validation waits for a build containing their
/// issue.
async fn validation_pending_measures(db: &LocalDb) -> Result<Vec<WakeMeasure>, String> {
    query_measures(
        db,
        format!(
            "{SELECT_MEASURE} WHERE state = 'pending' AND validation = 'pending' \
             ORDER BY due_at, id"
        ),
        Vec::new(),
    )
    .await
}

/// What one boot's validation pass did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct MeasureValidationPass {
    /// Prepared now that the build contains their issue.
    pub validated: usize,
    /// Still did not prepare; their thread was told.
    pub failed: usize,
    /// This boot does not contain their issue (or cannot say).
    pub waiting: usize,
}

/// Prepare every measurement filed ahead of its issue's deployment whose
/// issue `boot` contains. One that prepares is recorded validated without a
/// word; one that does not is recorded failed and its thread woken once with
/// the error, so a typo surfaces at deployment rather than at the due time.
pub async fn validate_pending_measures(
    orch: &Orchestrator,
    boot: &RunnerBoot,
    containment: &dyn Containment,
) -> Result<MeasureValidationPass, String> {
    let mut pass = MeasureValidationPass::default();
    for measure in validation_pending_measures(&orch.db.local).await? {
        let Some(issue) = measure.issue_uri.as_deref() else {
            pass.waiting += 1;
            continue;
        };
        match issue_deployment(orch, issue, Some(boot), containment).await? {
            IssueDeployment::Deployed => {}
            IssueDeployment::Undeployed => {
                pass.waiting += 1;
                continue;
            }
            IssueDeployment::Unknown(why) => {
                log::info!("wake measure '{}' stays unvalidated: {why}", measure.id);
                pass.waiting += 1;
                continue;
            }
        }
        match validate_measure_sql(orch, &measure.source, &measure.sql).await {
            Ok(()) => {
                orch.db
                    .local
                    .execute(
                        "UPDATE wake_measures SET validation = 'validated', updated_at = ?1 \
                         WHERE id = ?2 AND validation = 'pending'",
                        params![chrono::Utc::now().timestamp(), measure.id.as_str()],
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                pass.validated += 1;
            }
            Err(error) => {
                if report_validation_failure(orch, &measure, &error.message).await? {
                    pass.failed += 1;
                } else {
                    pass.waiting += 1;
                }
            }
        }
    }
    Ok(pass)
}

enum ValidationReport {
    /// Another pass settled it, or it fired or was deleted meanwhile.
    Settled,
    /// The thread has no run to address yet; left pending for the next boot.
    Waiting,
    /// Recorded failed; the thread is closed, so nobody is told.
    RecordedClosed,
    /// Recorded failed and pushed to this job.
    Told(String),
}

/// Record `measure` failed and wake its thread with `error`, once. `false`
/// when the thread has no run to address yet, leaving it for the next boot.
async fn report_validation_failure(
    orch: &Orchestrator,
    measure: &WakeMeasure,
    error: &str,
) -> Result<bool, String> {
    let content = render_validation_failure(measure, error);
    let (id, thread_id, error) = (
        measure.id.clone(),
        measure.home_id.clone(),
        error.to_string(),
    );
    let outcome = orch
        .db
        .local
        .write(move |conn| {
            let (id, thread_id, error, content) = (
                id.clone(),
                thread_id.clone(),
                error.clone(),
                content.clone(),
            );
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT validation FROM wake_measures WHERE id = ?1 AND state = 'pending'",
                        params![id.as_str()],
                    )
                    .await?;
                let validation = rows.next().await?.map(|row| row.text(0)).transpose()?;
                drop(rows);
                if validation.as_deref() != Some("pending") {
                    return Ok(ValidationReport::Settled);
                }
                let recipient = thread_recipient_conn(conn, &thread_id).await?;
                if matches!(recipient, Recipient::Waiting) {
                    return Ok(ValidationReport::Waiting);
                }
                conn.execute(
                    "UPDATE wake_measures SET validation = 'failed', validation_error = ?1, \
                     updated_at = ?2 WHERE id = ?3",
                    params![error.as_str(), chrono::Utc::now().timestamp(), id.as_str()],
                )
                .await?;
                let Recipient::Run { job_id, run_id } = recipient else {
                    return Ok(ValidationReport::RecordedClosed);
                };
                cairn_attention::direct::insert_system_direct_push_with_key_conn(
                    conn,
                    &job_id,
                    &run_id,
                    &content,
                    DeliveryUrgency::Steer,
                    Some(&format!("measure-validation:{id}")),
                )
                .await?;
                Ok(ValidationReport::Told(job_id))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    match outcome {
        ValidationReport::Settled | ValidationReport::RecordedClosed => Ok(true),
        ValidationReport::Waiting => Ok(false),
        ValidationReport::Told(job_id) => {
            if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(
                orch,
                &job_id,
                DeliveryUrgency::Steer,
            ) {
                log::warn!(
                    "Wake measure '{}' validation failure delivered but not nudged: {error}",
                    measure.id
                );
            }
            Ok(true)
        }
    }
}

fn render_validation_failure(measure: &WakeMeasure, error: &str) -> String {
    let issue = measure
        .issue_uri
        .as_deref()
        .map(issue_label)
        .unwrap_or_else(|| "its issue".to_string());
    let due = crate::clock::stamp(measure.due_at).unwrap_or_else(|| measure.due_at.to_string());
    format!(
        "Scheduled measurement `{id}` ({reason}) was accepted before {issue} was deployed, and the running build contains {issue} now, but its query still does not prepare:\n```\n{error}\n```\n\nQuery on {source}:\n```sql\n{sql}\n```\n\nIt stays scheduled for {due} and would deliver this error then. Re-file it corrected and cancel this one with delete {{unsubscribe:{{kind:\"measure\",ref:\"{id}\"}}}}.",
        id = measure.id,
        reason = measure.reason,
        source = measure.source,
        sql = measure.sql,
    )
}

/// The runner's boot-time validation of measurements filed ahead of their
/// issue's deployment. Called after the startup catch-up, beside the rebuild
/// wakes, so the store holds the commit this build came from.
pub async fn validate_pending_measures_at_boot(orch: &Orchestrator) {
    let Some(boot) = current_boot() else {
        return;
    };
    if boot.source_commit.is_none() {
        return;
    }
    match validate_pending_measures(orch, boot, &StoreContainment::new(orch)).await {
        Ok(pass) if pass == MeasureValidationPass::default() => {}
        Ok(pass) => log::info!(
            "pending wake measures this boot: {} validated, {} failed, {} waiting",
            pass.validated,
            pass.failed,
            pass.waiting
        ),
        Err(error) => log::warn!("pending wake measures were not validated this boot: {error}"),
    }
}

/// The `cairn:~/wakes` state of a measurement.
pub fn describe_measure_state(measure: &WakeMeasure) -> String {
    if measure.state != "pending" {
        return measure.state.clone();
    }
    let issue = measure
        .issue_uri
        .as_deref()
        .map(issue_label)
        .unwrap_or_else(|| "its issue".to_string());
    match measure.validation {
        MeasureValidation::Validated => measure.state.clone(),
        MeasureValidation::Pending => {
            format!("pending, unvalidated until a build contains {issue}")
        }
        MeasureValidation::Failed => format!(
            "pending, does not prepare on a build containing {issue}: {}",
            measure
                .validation_error
                .as_deref()
                .unwrap_or("unknown error")
        ),
    }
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
    let rendered = orch.resources().produce_resource(orch, request, uri).await;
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
            crate::resource_support::testing::port(),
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
            assert!(error.message.contains(expected), "{sql}: {error}");
        }
        let missing = |sql: &'static str| {
            let orch = &orch;
            async move {
                validate_measure_sql(orch, APP_DB_SOURCE, sql)
                    .await
                    .unwrap_err()
                    .missing
            }
        };
        assert_eq!(
            missing("SELECT * FROM no_such_table").await.as_deref(),
            Some("no_such_table")
        );
        assert_eq!(
            missing("SELECT s.done_at FROM samples s").await.as_deref(),
            Some("s.done_at")
        );
        assert_eq!(missing("SELECT label FROM samples WHERE").await, None);
        assert_eq!(missing("DELETE FROM samples").await, None);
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

    const MERGED: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const CONTAINING: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const OLDER: &str = "cccccccccccccccccccccccccccccccccccccccc";
    const UNDEPLOYED_SQL: &str = "SELECT s.done_at FROM samples s";

    /// `CONTAINING` contains `MERGED`; `OLDER` contains nothing.
    struct Graph;

    impl Containment for Graph {
        fn contains<'a>(
            &'a self,
            _project: &'a str,
            target_commit: &'a str,
            boot_commit: &'a str,
        ) -> futures_util::future::BoxFuture<'a, Result<bool, String>> {
            let answer = target_commit == boot_commit
                || (target_commit == MERGED && boot_commit == CONTAINING);
            Box::pin(async move { Ok(answer) })
        }
    }

    fn boot(source_commit: &str) -> RunnerBoot {
        RunnerBoot {
            booted_at: 1_800_000_000,
            version: "0.13.9".to_string(),
            build_id: "content-v2:test".to_string(),
            source_commit: Some(source_commit.to_string()),
            build_change: None,
        }
    }

    /// The fixture, with issue 7 merged as `MERGED` and issue 8 unmerged.
    async fn merged_fixture(name: &str) -> (Orchestrator, String) {
        let (db, job_id) = fixture(name).await;
        db.local
            .execute_script(format!(
                "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                   VALUES('issue-8','p',8,'Unmerged','active',1,1);
                 INSERT INTO merge_requests(id, job_id, project_id, issue_id, title, source_branch,
                                            target_branch, status, opened_at, updated_at,
                                            merged_commit, merged_at)
                   VALUES ('mr', '{job_id}', 'p', 'issue-7', 'Judged', 'agent/b', 'main',
                           'merged', 1, 5, '{MERGED}', 5);"
            ))
            .await
            .unwrap();
        (orchestrator_over(db), job_id)
    }

    async fn file_pending(orch: &Orchestrator) -> WakeMeasure {
        let deferred = validate_measure_filing(
            orch,
            APP_DB_SOURCE,
            UNDEPLOYED_SQL,
            Some("cairn://p/p/7"),
            Some(&boot(OLDER)),
            &Graph,
        )
        .await
        .unwrap()
        .expect("accepted pending validation");
        assert_eq!(deferred.missing, "s.done_at");
        let reply = deferred.describe();
        for expected in ["`s.done_at`", "predates p/7's merge", "first boot"] {
            assert!(reply.contains(expected), "{expected:?} in {reply}");
        }
        create_wake_measure(
            &orch.db.local,
            "thread",
            MeasureSpec {
                due_at: chrono::Utc::now().timestamp() + 14 * 86_400,
                source: APP_DB_SOURCE.to_string(),
                sql: UNDEPLOYED_SQL.to_string(),
                reason: "adoption of done_at".to_string(),
                issue_uri: Some("cairn://p/p/7".to_string()),
                validation: MeasureValidation::Pending,
            },
            "agent",
        )
        .await
        .unwrap()
    }

    async fn listed(orch: &Orchestrator) -> WakeMeasure {
        let mut measures = list_wake_measures(&orch.db.local, "thread").await.unwrap();
        assert_eq!(measures.len(), 1);
        measures.remove(0)
    }

    async fn validation_pushes(orch: &Orchestrator) -> Vec<String> {
        orch.db
            .local
            .query_all(
                "SELECT m.content FROM attention_pushes ap
                   JOIN message_recipients mr ON mr.recipient_job_id = ap.recipient
                   JOIN messages m ON m.id = mr.message_id
                  WHERE ap.key LIKE 'measure-validation:%'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    /// A query naming a column its merged issue adds is accepted while the
    /// running build predates the merge; a boot that does not contain the
    /// merge leaves it pending, and the first that does validates it without
    /// a word once the column exists.
    #[tokio::test]
    async fn an_undeployed_issue_s_column_is_accepted_pending_and_validated_silently() {
        let (orch, _) = merged_fixture("measure-pending-ok.db").await;
        file_pending(&orch).await;
        assert_eq!(
            describe_measure_state(&listed(&orch).await),
            "pending, unvalidated until a build contains p/7"
        );

        let pass = validate_pending_measures(&orch, &boot(OLDER), &Graph)
            .await
            .unwrap();
        assert_eq!(pass.waiting, 1, "{pass:?}");
        assert_eq!(listed(&orch).await.validation, MeasureValidation::Pending);

        orch.db
            .local
            .execute("ALTER TABLE samples ADD COLUMN done_at INTEGER", ())
            .await
            .unwrap();
        let pass = validate_pending_measures(&orch, &boot(CONTAINING), &Graph)
            .await
            .unwrap();
        assert_eq!(pass.validated, 1, "{pass:?}");
        let measure = listed(&orch).await;
        assert_eq!(measure.validation, MeasureValidation::Validated);
        assert_eq!(describe_measure_state(&measure), "pending");
        assert!(validation_pushes(&orch).await.is_empty());
    }

    /// At the first boot containing its issue, a query that still does not
    /// prepare wakes the filing thread once, with the error and the id.
    #[tokio::test]
    async fn a_pending_query_that_still_fails_at_its_boot_wakes_the_filer_once() {
        let (orch, _) = merged_fixture("measure-pending-fail.db").await;
        let measure = file_pending(&orch).await;
        for _ in 0..2 {
            validate_pending_measures(&orch, &boot(CONTAINING), &Graph)
                .await
                .unwrap();
        }
        let pushes = validation_pushes(&orch).await;
        assert_eq!(pushes.len(), 1, "{pushes:?}");
        for expected in [measure.id.as_str(), "no such column", "p/7", UNDEPLOYED_SQL] {
            assert!(
                pushes[0].contains(expected),
                "{expected:?} in {}",
                pushes[0]
            );
        }
        let listed = listed(&orch).await;
        assert_eq!(listed.validation, MeasureValidation::Failed);
        assert_eq!(listed.state, "pending", "still runs at its due time");
        assert!(
            describe_measure_state(&listed).starts_with("pending, does not prepare"),
            "{}",
            describe_measure_state(&listed)
        );
    }

    /// Only a missing name with a merged, undeployed issue is deferred; every
    /// other refusal stands, and a missing name says how to be accepted.
    #[tokio::test]
    async fn every_other_unprepared_query_is_refused_as_before() {
        let (orch, _) = merged_fixture("measure-pending-refuse.db").await;
        let refusal = |sql: &'static str, issue: Option<&'static str>, at: &'static str| {
            let orch = &orch;
            async move {
                validate_measure_filing(orch, APP_DB_SOURCE, sql, issue, Some(&boot(at)), &Graph)
                    .await
                    .unwrap_err()
            }
        };
        let hint = "naming in issue the merged issue that adds it";

        let no_issue = refusal(UNDEPLOYED_SQL, None, OLDER).await;
        assert!(no_issue.contains("no such column"), "{no_issue}");
        assert!(no_issue.contains(hint), "{no_issue}");

        let deployed = refusal(UNDEPLOYED_SQL, Some("cairn://p/p/7"), CONTAINING).await;
        assert!(deployed.contains("already contains p/7"), "{deployed}");
        assert!(deployed.contains(hint), "{deployed}");

        let unmerged = refusal(UNDEPLOYED_SQL, Some("cairn://p/p/8"), OLDER).await;
        assert!(unmerged.contains("p/8 has not merged"), "{unmerged}");

        for sql in ["SELECT label FROM samples WHERE", "DELETE FROM samples"] {
            let error = refusal(sql, Some("cairn://p/p/7"), OLDER).await;
            assert!(
                error.starts_with("payload.measure.sql is refused"),
                "{error}"
            );
            assert!(!error.contains(hint), "{sql}: {error}");
        }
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
}
