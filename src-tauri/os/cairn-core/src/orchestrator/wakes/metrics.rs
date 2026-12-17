//! Project metrics (cairn/8648, tenet 1509): named, owned numbers a project
//! reads on a schedule or is told, kept over time in one project collection,
//! each with an optional alert rule. `docs/metrics.md` is the design;
//! cairn-db `storage::metrics` holds the rows, statements and the alert state
//! machine this module drives.
//!
//! An SQL metric is the scheduled measurement made to recur: the recipe
//! scheduler admits it, and a bounded task runs its query as the owner
//! thread's own `cairn://db?sql=` read (the same read-only policy, 60 s cut
//! and requester name), with no turn started. Admission spends the start
//! budget by inserting the attempt `running`, in the exclusive writer, so a
//! restart neither replenishes the budget nor loses the attempt: one that
//! outlives its lease is recorded interrupted and the metric runs a cadence
//! later. A finished attempt, its alert state and every alert message commit
//! in one transaction, each message keyed by metric, reading, transition and
//! recipient, so a crash before the nudge loses nothing and a retry repeats
//! nothing; the drain finds the committed push.

pub mod payload;

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, OnceLock};

use cairn_db::storage::metrics::{
    self as store, AlertRule, Metric, MetricChange, MetricStatus, NewMetric, Push, Reading,
    Recorded, SourceKind, Transition, Validation,
};
use cairn_db::storage::TrackedConnection;
use cairn_db::turso::{params, Value};
use tokio::sync::Notify;

use super::measures::{self, DeferredValidation, APP_DB_SOURCE};
use super::rebuild::{current_boot, Containment, StoreContainment};
use crate::callback::types::McpCallbackRequest;
use crate::messages::queued::DeliveryUrgency;
use crate::orchestrator::Orchestrator;
use crate::resource_support::sql_values::TypedRows;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
pub use payload::{AlertSpec, Definition, ItemPatch, SourceSpec};

/// The outer bound on one evaluation, past the read's own 60 s cut: a read
/// that somehow outlives both is failed here rather than holding its lease.
const EVALUATION_CEILING: std::time::Duration = std::time::Duration::from_secs(75);

pub fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

/// `cairn://p/<project>/metrics/<name>`.
pub fn metric_uri(project_key: &str, name: &str) -> String {
    cairn_uri::build_project_metric_uri(project_key, name)
}

/// The scheduler's wake for metrics: a definition change, a finished
/// evaluation or a freed budget. A permit is kept when nobody waits, so a
/// change made while the scheduler runs is seen on its next sleep.
pub fn scheduler_wake() -> &'static Notify {
    static WAKE: OnceLock<Notify> = OnceLock::new();
    WAKE.get_or_init(Notify::new)
}

/// When due work that admission could not start (every slot or the start
/// budget taken) is next worth admitting; 0 when nothing is blocked. A
/// finished evaluation clears it, so the scheduler never spins on a due row.
static BLOCKED_UNTIL_MS: AtomicI64 = AtomicI64::new(0);

/// Who a write acts as: the operator, or a thread by stable id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Actor {
    Operator,
    Thread { id: String, name: String },
}

impl Actor {
    fn may_change(&self, metric: &Metric) -> bool {
        match self {
            Actor::Operator => true,
            Actor::Thread { id, .. } => metric.owner_thread_id.as_deref() == Some(id),
        }
    }
}

fn owner_refusal(metric: &Metric, uri: &str) -> String {
    format!(
        "{uri} belongs to {}; only its owner or the operator may change it, retire it or push to it",
        metric.owner_name
    )
}

/// A metric's reading from a query's rows: exactly one row, a finite number
/// first and optionally a non-negative whole count second. Anything else is
/// an error, never zero.
pub fn reading_from_rows(rows: &TypedRows) -> Result<(f64, Option<i64>), String> {
    const SHAPE: &str = "a metric's query returns exactly one row: a finite number, then optionally a count of the events it rests on, and nothing else";
    if !(1..=2).contains(&rows.columns.len()) {
        return Err(format!(
            "it returned {} columns; {SHAPE}",
            rows.columns.len()
        ));
    }
    let row = match (rows.rows.as_slice(), rows.more) {
        ([row], false) => row,
        ([], _) => return Err(format!("it returned no rows; {SHAPE}")),
        _ => return Err(format!("it returned more than one row; {SHAPE}")),
    };
    let value = match &row[0] {
        Value::Integer(value) => *value as f64,
        Value::Real(value) if value.is_finite() => *value,
        Value::Real(_) => return Err(format!("its value is not finite; {SHAPE}")),
        Value::Null => return Err(format!("its value is NULL; {SHAPE}")),
        Value::Text(text) => return Err(format!("its value is the text {text:?}; {SHAPE}")),
        Value::Blob(_) => return Err(format!("its value is a blob; {SHAPE}")),
    };
    let n = match row.get(1) {
        None | Some(Value::Null) => None,
        Some(Value::Integer(n)) if *n >= 0 => Some(*n),
        Some(Value::Real(n)) if *n >= 0.0 && n.fract() == 0.0 && *n < 9.0e15 => Some(*n as i64),
        Some(other) => {
            return Err(format!(
                "its count is {other:?}, not a whole number of 0 or more; {SHAPE}"
            ))
        }
    };
    Ok((value, n))
}

/// Run a metric's query as `request`'s own `cairn://db?sql=` read and take
/// its reading.
pub async fn read_metric_sql(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    sql: &str,
) -> Result<(f64, Option<i64>), String> {
    let statement = sql.trim().trim_end_matches(';').trim().to_string();
    crate::resource_support::sql_policy::refuse_retired_rulings(&statement)?;
    crate::resource_support::sql_policy::validate_read_only_sql(&statement)?;
    let params = [cairn_common::query::QueryParam {
        key: "sql".to_string(),
        value: statement.clone(),
    }];
    let read = orch
        .resources()
        .agent_sql_read(orch, request, &params)
        .await;
    let rows =
        crate::resource_support::sql_values::read_typed_rows(&orch.db.local, read, &statement, 1)
            .await
            .map_err(|error| match error {
                DbError::ReadBoundExceeded { bound, elapsed, .. } => format!(
            "the query was cut after {elapsed:.1?}: cairn://db reads are bounded at {bound:?}"
        ),
                DbError::ReadInterruptedForMaintenance {
                    elapsed,
                    attempts,
                    still_closed_after,
                    ..
                } => crate::resource_support::sql_values::maintenance_interruption(
                    elapsed,
                    attempts,
                    still_closed_after,
                ),
                other => format!("SQL query failed: {other}"),
            })?;
    reading_from_rows(&rows)
}

// ---- thread lookups -------------------------------------------------------

async fn project_id(
    orch: &Orchestrator,
    project_key: &str,
) -> Result<(Arc<LocalDb>, String), String> {
    let db = orch.db.for_project(project_key).await;
    let id = cairn_core_base::run_context::project_id_by_key(&db, project_key).await?;
    Ok((db, id))
}

async fn project_key_conn(conn: &TrackedConnection, project_id: &str) -> DbResult<String> {
    let mut rows = conn
        .query(
            "SELECT key FROM projects WHERE id = ?1",
            params![project_id],
        )
        .await?;
    match rows.next().await? {
        Some(row) => row.text(0),
        None => Err(DbError::Internal(format!("project {project_id} not found"))),
    }
}

async fn thread_status_conn(
    conn: &TrackedConnection,
    thread_id: &str,
) -> DbResult<Option<(String, String)>> {
    let mut rows = conn
        .query(
            "SELECT name, status FROM threads WHERE id = ?1",
            params![thread_id],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| Ok((row.text(0)?, row.text(1)?)))
        .transpose()
}

/// A thread address in `project_key` as `(id, name, active)`.
async fn resolve_thread(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    uri: &str,
) -> Result<(String, String, bool), String> {
    let home = match cairn_uri::parse_uri(uri.trim())
        .as_ref()
        .and_then(cairn_uri::thread_root)
    {
        Some((project, home)) => {
            if cairn_uri::canonical_project(&project) != cairn_uri::canonical_project(project_key) {
                return Err(format!(
                    "{uri} is a thread of another project; a metric's owner and recipients are threads of {project_key}"
                ));
            }
            home
        }
        _ => {
            return Err(format!(
                "`{uri}` is not a thread address; write cairn://p/{project_key}/<thread>"
            ))
        }
    };
    let id = cairn_core_base::threads::address::thread_id_in_project(db, project_id, &home)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("{uri} names no thread"))?;
    let status = db
        .query_opt_text("SELECT status FROM threads WHERE id = ?1", (id.clone(),))
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("{uri} names no thread"))?;
    Ok((id, home.path(), status == "active"))
}

async fn resolve_recipients(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    uris: Option<&[String]>,
) -> Result<Option<Vec<String>>, String> {
    let Some(uris) = uris else {
        return Ok(None);
    };
    let mut ids = Vec::new();
    for uri in uris {
        let (id, _, _) = resolve_thread(db, project_id, project_key, uri).await?;
        if !ids.contains(&id) {
            ids.push(id);
        }
    }
    Ok(Some(ids))
}

async fn alert_rule(
    db: &LocalDb,
    project_id: &str,
    project_key: &str,
    spec: Option<&AlertSpec>,
) -> Result<Option<AlertRule>, String> {
    let Some(spec) = spec else {
        return Ok(None);
    };
    Ok(Some(AlertRule {
        op: spec.comparison,
        threshold: spec.threshold,
        consecutive: spec.consecutive,
        recipients: resolve_recipients(db, project_id, project_key, spec.recipients.as_deref())
            .await?,
    }))
}

/// The run a thread's scheduled read acts through, or why there is none.
enum OwnerRun {
    Run(String),
    /// Active, but it has never run: wait without starting a turn.
    Waiting,
    /// Closed or deleted.
    Unavailable,
}

async fn latest_run_conn(conn: &TrackedConnection, job_id: &str) -> DbResult<Option<String>> {
    let mut rows = conn
        .query(
            "SELECT id FROM runs WHERE job_id = ?1 ORDER BY created_at DESC LIMIT 1",
            params![job_id],
        )
        .await?;
    rows.next().await?.map(|row| row.text(0)).transpose()
}

async fn owner_run_conn(conn: &TrackedConnection, metric: &Metric) -> DbResult<OwnerRun> {
    let Some(owner) = metric.owner_thread_id.as_deref() else {
        return Ok(OwnerRun::Unavailable);
    };
    match thread_status_conn(conn, owner).await? {
        Some((_, status)) if status == "active" => {}
        _ => return Ok(OwnerRun::Unavailable),
    }
    let Some(job) = crate::threads::live_session_job_id_conn(conn, owner).await? else {
        return Ok(OwnerRun::Waiting);
    };
    Ok(match latest_run_conn(conn, &job).await? {
        Some(run) => OwnerRun::Run(run),
        None => OwnerRun::Waiting,
    })
}

/// Record an active metric whose owner was closed or deleted as
/// `owner_unavailable`, so the state is never invisibly stale. `true` when
/// it changed.
async fn refresh_owner_conn(
    conn: &TrackedConnection,
    metric: &mut Metric,
    now: i64,
) -> DbResult<bool> {
    if metric.status != MetricStatus::Active {
        return Ok(false);
    }
    let available = match metric.owner_thread_id.as_deref() {
        None => false,
        Some(owner) => {
            matches!(thread_status_conn(conn, owner).await?, Some((_, status)) if status == "active")
        }
    };
    if available {
        return Ok(false);
    }
    store::mark_owner_unavailable_conn(conn, metric, now).await?;
    metric.status = MetricStatus::OwnerUnavailable;
    metric.unavailable_since_ms = Some(now);
    metric.current_attempt_id = None;
    Ok(true)
}

// ---- alert messages -------------------------------------------------------

/// A number as a person writes it: `720`, `0.25`, `1e-9`.
pub fn format_value(value: f64) -> String {
    if value.fract() == 0.0 && value.abs() < 1e15 {
        format!("{}", value as i64)
    } else {
        format!("{value}")
    }
}

fn with_unit(value: f64, unit: Option<&str>) -> String {
    match unit {
        Some(unit) => format!("{} {unit}", format_value(value)),
        None => format_value(value),
    }
}

/// The one sentence a transition sends, e.g.
/// `execution.queue-wait-p95 is 720 seconds, above 600 seconds for 2
/// consecutive readings. cairn://p/cairn/metrics/execution.queue-wait-p95`.
pub fn alert_message(
    metric: &Metric,
    rule: &AlertRule,
    value: f64,
    transition: Transition,
    uri: &str,
) -> String {
    let unit = metric.unit.as_deref();
    let threshold = with_unit(rule.threshold, unit);
    let reading = with_unit(value, unit);
    match transition {
        Transition::Onset => {
            let run = if rule.consecutive > 1 {
                format!(" for {} consecutive readings", rule.consecutive)
            } else {
                String::new()
            };
            format!(
                "{} is {reading}, {} {threshold}{run}. {uri}",
                metric.name,
                rule.op.phrase()
            )
        }
        Transition::Recovery => format!(
            "{} recovered: {reading}, no longer {} {threshold}. {uri}",
            metric.name,
            rule.op.phrase()
        ),
    }
}

/// The idempotency key of one transition's message to one recipient.
pub fn alert_key(
    metric_id: i64,
    reading_id: i64,
    transition: Transition,
    thread_id: &str,
) -> String {
    format!(
        "metric:{metric_id}:{reading_id}:{}:{thread_id}",
        transition.as_str()
    )
}

/// Write each recipient's message for `recorded`'s transition inside the
/// caller's transaction, and return the runs worth nudging after it commits.
/// An onset wakes an active recipient; a recovery is passive. A closed
/// recipient's message is recorded passive on its existing session and wakes
/// nothing; a recipient with no run yet gets a message its first run reads,
/// and no turn is started for it.
async fn deliver_conn(
    conn: &TrackedConnection,
    recorded: &Recorded,
) -> DbResult<Vec<(String, DeliveryUrgency)>> {
    let (Some(transition), Some(rule), Some(value)) = (
        recorded.transition,
        recorded.metric.alert.as_ref(),
        recorded.reading.value,
    ) else {
        return Ok(Vec::new());
    };
    let metric = &recorded.metric;
    let project_key = project_key_conn(conn, &metric.project_id).await?;
    let content = alert_message(
        metric,
        rule,
        value,
        transition,
        &metric_uri(&project_key, &metric.name),
    );
    let recipients: Vec<String> = match &rule.recipients {
        Some(ids) => ids.clone(),
        None => metric.owner_thread_id.iter().cloned().collect(),
    };
    let mut nudges = Vec::new();
    for thread_id in recipients {
        nudges.extend(
            deliver_to_thread_conn(
                conn,
                &thread_id,
                &content,
                transition == Transition::Onset,
                &alert_key(metric.id, recorded.reading.id, transition, &thread_id),
            )
            .await?,
        );
    }
    Ok(nudges)
}

/// Write one system message to a thread inside the caller's transaction,
/// once per `key`, and return the session worth nudging after it commits.
/// `wake` asks to wake an active thread; anything else is passive. A closed
/// thread's message is recorded passive on its existing session and wakes
/// nothing; a thread with no run yet gets a message its first run reads, and
/// no turn is started for it. Metric alerts and success-criterion verdicts
/// share it.
pub(crate) async fn deliver_to_thread_conn(
    conn: &TrackedConnection,
    thread_id: &str,
    content: &str,
    wake: bool,
    key: &str,
) -> DbResult<Option<(String, DeliveryUrgency)>> {
    let Some((_, status)) = thread_status_conn(conn, thread_id).await? else {
        return Ok(None);
    };
    let active = status == "active";
    let job = if active {
        crate::threads::ensure_thread_session_conn(conn, thread_id, None).await?
    } else {
        match crate::threads::live_session_job_id_conn(conn, thread_id).await? {
            Some(job) => job,
            None => return Ok(None),
        }
    };
    let run = latest_run_conn(conn, &job).await?;
    let urgency = if wake && active {
        DeliveryUrgency::Steer
    } else {
        DeliveryUrgency::Passive
    };
    let (_, _, inserted) = crate::messages::delivery::insert_system_direct_push_once_conn(
        conn,
        &job,
        run.as_deref(),
        content,
        urgency,
        key,
    )
    .await?;
    Ok(
        (inserted && run.is_some() && urgency != DeliveryUrgency::Passive)
            .then_some((job, urgency)),
    )
}

pub(crate) fn nudge_all(orch: &Orchestrator, nudges: Vec<(String, DeliveryUrgency)>) {
    for (job, urgency) in nudges {
        // The message is durable once committed: a nudge that cannot reach
        // the session leaves it for the drain, not undelivered.
        if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(orch, &job, urgency) {
            log::warn!("metric alert committed for {job} but not nudged: {error}");
        }
    }
}

fn announce(orch: &Orchestrator, project_id: &str) {
    for table in ["metrics", "metric_readings"] {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": table, "action": "update", "projectId": project_id}),
        );
    }
}

// ---- definitions ----------------------------------------------------------

/// A query refused, or accepted with its validation pending on an
/// undeployed issue (cairn/8420's rule, shared with wake measures). An
/// accepted query that prepares is also run once, as the definer, to refuse
/// a result of the wrong shape now; that trial is neither stored nor
/// alerted on.
async fn validate_sql(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    sql: &str,
    issue: Option<&str>,
) -> Result<(Validation, Option<String>, Option<DeferredValidation>), String> {
    let issue = match issue {
        Some(issue) => Some(measures::validate_measure_issue(orch, issue).await?),
        None => None,
    };
    let deferred = measures::validate_measure_filing(
        orch,
        APP_DB_SOURCE,
        sql,
        issue.as_deref(),
        current_boot(),
        &StoreContainment::new(orch),
        &measures::StoreMergePatch::new(orch),
    )
    .await
    .map_err(|error| error.replacen("payload.measure.sql", "sql", 1))?;
    if deferred.is_some() {
        return Ok((Validation::Pending, issue, deferred));
    }
    read_metric_sql(orch, request, sql)
        .await
        .map_err(|error| format!("sql is refused: a trial read failed: {error}"))?;
    Ok((Validation::Validated, issue, None))
}

/// How a definition's reply says the metric will be read.
fn schedule_phrase(source: SourceKind, cadence: Option<i64>, validation: Validation) -> String {
    match (source, cadence) {
        (SourceKind::Sql, Some(cadence)) if validation == Validation::Pending => {
            format!("read every {} once validated", describe_cadence(cadence))
        }
        (SourceKind::Sql, Some(cadence)) => {
            format!("read every {}, first now", describe_cadence(cadence))
        }
        _ => "told by push: append {value, n?, at?, revision?} to it".to_string(),
    }
}

/// What a definition accepted with its validation pending does until then.
const PENDING_READS: &str = "It is not read, and records no reading, until that boot validates it; it is read at once then.";

/// What an SQL metric's unsettled validation means, as its health and its
/// page say it: waiting for a build, or invalid with the error. `None` once
/// validated.
pub fn validation_state(metric: &Metric) -> Option<String> {
    let issue = metric
        .validation_issue_uri
        .as_deref()
        .map(measures::issue_label)
        .unwrap_or_else(|| "its issue".to_string());
    match metric.validation {
        Validation::Validated => None,
        Validation::Pending => Some(format!("waiting for a build that contains {issue}")),
        Validation::Failed => Some(format!(
            "**invalid** on a build containing {issue}: {}",
            metric
                .validation_error
                .as_deref()
                .unwrap_or("unknown error")
        )),
    }
}

pub fn describe_cadence(seconds: i64) -> String {
    match seconds {
        s if s % 86_400 == 0 => format!("{}d", s / 86_400),
        s if s % 3_600 == 0 => format!("{}h", s / 3_600),
        s if s % 60 == 0 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

/// Define a metric. A thread owns what it defines; the operator names the
/// owner. Returns the write's summary.
pub async fn define_metric(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    actor: &Actor,
    definition: Definition,
    dry_run: bool,
) -> Result<String, String> {
    let (db, project_id) = project_id(orch, project_key).await?;
    let (owner_id, owner_name) = match (actor, definition.owner.as_deref()) {
        (Actor::Thread { .. }, Some(_)) => {
            return Err(
                "owner is the operator's to give: a metric a thread defines is owned by that thread (transfer it afterwards with patch {owner})"
                    .to_string(),
            )
        }
        (Actor::Thread { id, name }, None) => (id.clone(), name.clone()),
        (Actor::Operator, Some(uri)) => {
            let (id, name, active) = resolve_thread(&db, &project_id, project_key, uri).await?;
            if !active {
                return Err(format!("{uri} is closed; a metric's owner is an active thread"));
            }
            (id, name)
        }
        (Actor::Operator, None) => {
            return Err(
                "name the owning thread: owner:\"cairn://p/<project>/<thread>\"".to_string(),
            )
        }
    };
    let alert = alert_rule(&db, &project_id, project_key, definition.alert.as_ref()).await?;
    let (source, sql, cadence, validation, issue, deferred) = match definition.source {
        SourceSpec::Sql {
            sql,
            cadence_seconds,
            issue,
        } => {
            let (validation, issue, deferred) =
                validate_sql(orch, request, &sql, issue.as_deref()).await?;
            (
                SourceKind::Sql,
                Some(sql.trim().to_string()),
                Some(cadence_seconds),
                validation,
                issue,
                deferred,
            )
        }
        SourceSpec::Push => (
            SourceKind::Push,
            None,
            None,
            Validation::Validated,
            None,
            None,
        ),
    };
    let uri = metric_uri(project_key, &definition.name);
    let pending = deferred
        .map(|deferred| format!(" {} {PENDING_READS}", deferred.describe()))
        .unwrap_or_default();
    let new = NewMetric {
        project_id: project_id.clone(),
        name: definition.name,
        owner_thread_id: owner_id,
        owner_name: owner_name.clone(),
        source,
        sql,
        cadence_seconds: cadence,
        unit: definition.unit,
        description: definition.description,
        validation_issue_uri: issue,
        validation,
        alert,
        created_by: match actor {
            Actor::Operator => "user".to_string(),
            Actor::Thread { .. } => "agent".to_string(),
        },
    };
    let how = schedule_phrase(source, cadence, validation);
    if dry_run {
        return Ok(format!(
            "Would define {uri}, owned by {owner_name}, {how}.{pending}"
        ));
    }
    let now = now_ms();
    db.exclusive(move |conn| {
        let new = new.clone();
        Box::pin(async move { store::insert_metric_conn(conn, &new, now).await })
    })
    .await
    .map_err(|error| error.to_string())??;
    wake_scheduler();
    announce(orch, &project_id);
    Ok(format!(
        "Defined {uri}, owned by {owner_name}, {how}.{pending}"
    ))
}

async fn load_named(db: &LocalDb, project_id: &str, name: &str) -> Result<Metric, String> {
    let (project_id, name) = (project_id.to_string(), name.to_string());
    db.read(move |conn| {
        let (project_id, name) = (project_id.clone(), name.clone());
        Box::pin(async move { store::metric_by_name_conn(conn, &project_id, &name).await })
    })
    .await
    .map_err(|error| error.to_string())?
    .ok_or_else(|| "no metric has that name in this project".to_string())
}

/// Change, transfer or retire a metric.
pub async fn patch_metric(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    name: &str,
    actor: &Actor,
    patch: ItemPatch,
    dry_run: bool,
) -> Result<String, String> {
    let (db, project_id) = project_id(orch, project_key).await?;
    let uri = metric_uri(project_key, name);
    let metric = load_named(&db, &project_id, name)
        .await
        .map_err(|why| format!("{uri}: {why}"))?;
    if !actor.may_change(&metric) {
        return Err(owner_refusal(&metric, &uri));
    }
    let patch = match patch {
        ItemPatch::Retire => {
            if dry_run {
                return Ok(format!("Would retire {uri}, keeping its readings"));
            }
            let retired = commit_retire(&db, metric.id, actor, now_ms())
                .await?
                .map_err(|why| format!("{uri}: {why}"))?;
            announce(orch, &project_id);
            return Ok(if retired {
                format!("Retired {uri}: it is no longer read or pushed to and its alert is off; its readings are kept")
            } else {
                format!("{uri} was already retired")
            });
        }
        ItemPatch::Change(patch) => patch,
    };
    if metric.status == MetricStatus::Retired {
        return Err(format!("{uri} is retired; define a new metric instead"));
    }
    if metric.source == SourceKind::Push
        && (patch.sql.is_some() || patch.cadence_seconds.is_some() || patch.issue.is_some())
    {
        return Err(format!(
            "{uri} is told by push; sql, every and issue belong to an SQL metric (its source cannot change: define a new metric)"
        ));
    }
    let mut change = MetricChange {
        cadence_seconds: patch.cadence_seconds,
        unit: patch.unit,
        description: patch.description,
        ..MetricChange::default()
    };
    let mut notes = Vec::new();
    if let Some(owner) = &patch.owner {
        let (id, owner_name, active) = resolve_thread(&db, &project_id, project_key, owner).await?;
        if !active {
            return Err(format!(
                "{owner} is closed; a metric's owner is an active thread"
            ));
        }
        notes.push(format!("now owned by {owner_name}"));
        change.owner = Some((id, owner_name));
    }
    if let Some(alert) = &patch.alert {
        change.alert = Some(alert_rule(&db, &project_id, project_key, alert.as_ref()).await?);
        notes.push("its alert rule replaced, its state reset without a message".to_string());
    }
    if patch.sql.is_some() || patch.issue.is_some() {
        let sql = patch.sql.clone().or(metric.sql.clone()).unwrap_or_default();
        let issue = match &patch.issue {
            Some(issue) => issue.clone(),
            None => metric.validation_issue_uri.clone(),
        };
        let (validation, issue, deferred) =
            validate_sql(orch, request, &sql, issue.as_deref()).await?;
        change.sql = patch.sql;
        change.validation_issue_uri = Some(issue);
        change.validation = Some(validation);
        if let Some(deferred) = deferred {
            notes.push(format!("{} {PENDING_READS}", deferred.describe()));
        }
    }
    if change.is_empty() {
        return Ok(format!("{uri} is unchanged"));
    }
    let mut summary = if notes.is_empty() {
        format!("Updated {uri}")
    } else {
        format!("Updated {uri}: {}", notes.join("; "))
    };
    // A change to what is read starts a new definition generation, and a
    // criterion whose window spans two generations cannot be judged.
    let (criteria_project, criteria_metric) = (project_id.clone(), metric.name.clone());
    let judging = if !store::changes_reading(&metric, &change) {
        0
    } else {
        db.read(move |conn| {
            let (project, metric) = (criteria_project.clone(), criteria_metric.clone());
            Box::pin(async move {
                crate::issues::criteria::judging_on_metric_conn(conn, &project, &metric).await
            })
        })
        .await
        .unwrap_or(0)
    };
    if judging > 0 {
        let (noun, verb) = match (judging, dry_run) {
            (1, true) => ("criterion", "would"),
            (1, false) => ("criterion", "will now"),
            (_, true) => ("criteria", "would"),
            (_, false) => ("criteria", "will now"),
        };
        summary.push_str(&format!(
            "\n{judging} {noun} judging this metric {verb} answer not enough data: this change starts a new definition generation inside their window."
        ));
    }
    if dry_run {
        return Ok(format!(
            "Would {}",
            summary.replacen("Updated", "update", 1)
        ));
    }
    commit_patch(&db, metric.id, metric.generation, actor, change, now_ms())
        .await?
        .map_err(|why| format!("{uri}: {why}"))?;
    wake_scheduler();
    announce(orch, &project_id);
    Ok(summary)
}

/// Accept one pushed reading from the owner (or the operator, or a service
/// acting for the owner, which the caller resolved to `actor`), through the
/// same budgets, alert state and transactional delivery as a scheduled one.
pub async fn push_reading(
    orch: &Orchestrator,
    project_key: &str,
    name: &str,
    actor: &Actor,
    push: Push,
    dry_run: bool,
) -> Result<String, String> {
    let (db, project_id) = project_id(orch, project_key).await?;
    let uri = metric_uri(project_key, name);
    let metric = load_named(&db, &project_id, name)
        .await
        .map_err(|why| format!("{uri}: {why}"))?;
    if !actor.may_change(&metric) {
        return Err(owner_refusal(&metric, &uri));
    }
    if metric.source != SourceKind::Push {
        return Err(format!(
            "{uri} is read from SQL on its schedule; only a push metric (push:true) takes pushed readings"
        ));
    }
    if dry_run {
        return Ok(format!(
            "Would record {} on {uri}",
            format_value(push.value)
        ));
    }
    let (recorded, nudges) = commit_push(&db, metric.id, actor, push, now_ms())
        .await?
        .map_err(|why| format!("{uri}: {why}"))?;
    nudge_all(orch, nudges);
    announce(orch, &project_id);
    let mut summary = format!(
        "Recorded {} on {uri} (reading {})",
        with_unit(
            push_value(&recorded.reading),
            recorded.metric.unit.as_deref()
        ),
        recorded.reading.id
    );
    match recorded.transition {
        Some(Transition::Onset) => {
            summary.push_str("; its alert started holding and its recipients were told")
        }
        Some(Transition::Recovery) => {
            summary.push_str("; its alert stopped holding and its recipients were told")
        }
        None => {}
    }
    if let (Some(evidence), true) = (
        recorded.metric.alert_state.evidence_at_ms,
        recorded.metric.alert.is_some(),
    ) {
        if recorded.reading.at_ms < evidence {
            summary.push_str("; observed before the last reading that counted, so it is history and does not move the alert");
        }
    }
    Ok(summary)
}

/// The refusal a commit gives when its actor no longer owns the metric: a
/// transfer committed between the caller's read and this transaction.
fn ownership_moved(metric: &Metric) -> String {
    format!(
        "it now belongs to {}; only its owner or the operator may change, retire or push to it",
        metric.owner_name
    )
}

async fn reload_conn(conn: &TrackedConnection, id: i64) -> DbResult<Metric> {
    store::metric_by_id_conn(conn, id)
        .await?
        .ok_or_else(|| DbError::Internal(format!("metric {id} vanished")))
}

/// Retire `id` as `actor`, authorized against the row this transaction reads.
/// `Ok(Ok(false))` when it was already retired.
pub(crate) async fn commit_retire(
    db: &LocalDb,
    id: i64,
    actor: &Actor,
    now: i64,
) -> Result<Result<bool, String>, String> {
    let actor = actor.clone();
    db.write(move |conn| {
        let actor = actor.clone();
        Box::pin(async move {
            let metric = reload_conn(conn, id).await?;
            if !actor.may_change(&metric) {
                return Ok(Err(ownership_moved(&metric)));
            }
            store::retire_conn(conn, &metric, now).await.map(Ok)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// Apply `change` as `actor`, authorized against the row this transaction
/// reads, and only to the definition generation the change was validated
/// against: a concurrent transfer, retirement or edit refuses it.
pub(crate) async fn commit_patch(
    db: &LocalDb,
    id: i64,
    validated_generation: i64,
    actor: &Actor,
    change: MetricChange,
    now: i64,
) -> Result<Result<Metric, String>, String> {
    let actor = actor.clone();
    db.write(move |conn| {
        let (actor, change) = (actor.clone(), change.clone());
        Box::pin(async move {
            let metric = reload_conn(conn, id).await?;
            if !actor.may_change(&metric) {
                return Ok(Err(ownership_moved(&metric)));
            }
            if metric.generation != validated_generation {
                return Ok(Err(
                    "it changed while this patch was being checked; read it again and retry"
                        .to_string(),
                ));
            }
            if metric.status == MetricStatus::Retired {
                return Ok(Err("it is retired; define a new metric instead".to_string()));
            }
            store::apply_change_conn(conn, &metric, &change, now)
                .await
                .map(Ok)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// Accept `push` as `actor` in the exclusive writer, authorized against the
/// row this transaction reads, with its alert messages in the same commit.
pub(crate) async fn commit_push(
    db: &LocalDb,
    id: i64,
    actor: &Actor,
    push: Push,
    now: i64,
) -> Result<Result<(Recorded, Vec<(String, DeliveryUrgency)>), String>, String> {
    let actor = actor.clone();
    db.exclusive(move |conn| {
        let (actor, push) = (actor.clone(), push.clone());
        Box::pin(async move {
            let mut metric = reload_conn(conn, id).await?;
            if !actor.may_change(&metric) {
                return Ok(Err(ownership_moved(&metric)));
            }
            refresh_owner_conn(conn, &mut metric, now).await?;
            match metric.status {
                MetricStatus::Retired => {
                    return Ok(Err("it is retired and takes no readings".to_string()))
                }
                MetricStatus::OwnerUnavailable => {
                    return Ok(Err(
                        "its owner is unavailable, so it takes no readings until the operator transfers it (patch {owner})"
                            .to_string(),
                    ))
                }
                MetricStatus::Active => {}
            }
            let recorded = match store::accept_push_conn(conn, &metric, &push, now).await? {
                Ok(recorded) => recorded,
                Err(refusal) => return Ok(Err(refusal)),
            };
            let mut nudges = deliver_conn(conn, &recorded).await?;
            nudges.extend(
                crate::issues::criteria::on_reading_conn(
                    conn,
                    &recorded.metric,
                    &recorded.reading,
                    now,
                )
                .await?,
            );
            Ok(Ok((recorded, nudges)))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

fn push_value(reading: &Reading) -> f64 {
    reading.value.unwrap_or(f64::NAN)
}

// ---- scheduling -----------------------------------------------------------

/// One attempt admission started.
#[derive(Debug, Clone)]
pub struct Started {
    pub metric: Metric,
    pub attempt: i64,
    /// The owner's run the read acts as.
    pub run_id: String,
}

#[derive(Debug, Default)]
pub struct Admission {
    pub started: Vec<Started>,
    /// Due work left unstarted for capacity: worth admitting again at this
    /// time (or on a finished evaluation, whichever is first).
    pub blocked_until_ms: Option<i64>,
}

/// Admit due SQL metrics in one exclusive transaction: expire attempts past
/// their lease, then, oldest due first, start each whose owner can be read
/// as, within the global slots, the start budget and two per owner. A metric
/// whose active owner has never run waits a minute without a turn; one whose
/// owner is closed or deleted becomes `owner_unavailable`. A metric whose
/// owner is at its limit is deferred to when that owner's earliest lease
/// ends (its due time, and so its lateness, unmoved), and admission walks on
/// through at most [`ADMISSION_PAGES`] bounded pages, so one owner's backlog
/// never hides another owner's due work.
pub async fn admit(db: &LocalDb, now: i64) -> Result<Admission, String> {
    db.exclusive(move |conn| {
        Box::pin(async move {
            store::expire_stale_attempts_conn(conn, now).await?;
            let mut admission = Admission::default();
            let budget = store::start_budget_conn(conn, now).await?;
            let mut room = budget.room();
            for _ in 0..ADMISSION_PAGES {
                let deferred = admit_page(conn, now, &budget, &mut room, &mut admission).await?;
                if room == 0 || deferred == 0 {
                    break;
                }
            }
            Ok(admission)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

/// Due pages one admission may walk.
const ADMISSION_PAGES: usize = 4;

/// One page of due metrics; returns how many it moved out of the due set
/// (deferred or marked unavailable), which is what makes another page worth
/// reading.
async fn admit_page(
    conn: &TrackedConnection,
    now: i64,
    budget: &store::StartBudget,
    room: &mut i64,
    admission: &mut Admission,
) -> DbResult<usize> {
    let mut moved = 0;
    {
        let due = store::due_metrics_conn(conn, now).await?;
        for mut metric in due {
            // Still holding an attempt (one past the expiry page, or
            // another scheduler's unexpired claim): not startable, and
            // never a reason to abort the rest of the batch.
            if metric.current_attempt_id.is_some() {
                continue;
            }
            if *room == 0 {
                admission.blocked_until_ms =
                    Some(budget.frees_at_ms.unwrap_or(now + store::BUDGET_WINDOW_MS));
                break;
            }
            let run = match owner_run_conn(conn, &metric).await? {
                OwnerRun::Run(run) => run,
                OwnerRun::Waiting => {
                    store::defer_conn(conn, metric.id, now + store::OWNER_WAIT_MS).await?;
                    moved += 1;
                    continue;
                }
                OwnerRun::Unavailable => {
                    refresh_owner_conn(conn, &mut metric, now).await?;
                    moved += 1;
                    continue;
                }
            };
            // Counted in this transaction, so it includes attempts this
            // pass already began.
            let owner = metric.owner_thread_id.clone().unwrap_or_default();
            let held = store::owner_running_conn(conn, &metric.project_id, &owner).await?;
            if held >= store::MAX_IN_FLIGHT_PER_OWNER {
                let free_at = store::owner_free_at_conn(conn, &metric.project_id, &owner)
                    .await?
                    .unwrap_or(now + store::ATTEMPT_LEASE_MS)
                    .max(now + 1);
                store::defer_conn(conn, metric.id, free_at).await?;
                moved += 1;
                continue;
            }
            let attempt = store::begin_attempt_conn(conn, &metric, now).await?;
            *room -= 1;
            admission.started.push(Started {
                metric,
                attempt,
                run_id: run,
            });
        }
    }
    Ok(moved)
}

/// Finish an attempt and deliver what its reading changed, in one
/// transaction; nudge after it commits. `None` when the attempt was no
/// longer current (expired, fenced or already finished).
pub async fn record_attempt(
    orch: &Orchestrator,
    db: &LocalDb,
    attempt: i64,
    outcome: Result<(f64, Option<i64>), String>,
    now: i64,
) -> Result<Option<Recorded>, String> {
    let written = db
        .write(move |conn| {
            let outcome = outcome.clone();
            Box::pin(async move {
                // The owner may have been closed or deleted while the query
                // ran, and nothing else told this row. Resolved here, in the
                // completing transaction: an unavailable owner fences the
                // attempt, so the reading is recorded failed and the alert
                // stays frozen.
                let metric_id = {
                    let mut rows = conn
                        .query(
                            "SELECT metric_id FROM metric_readings WHERE id = ?1",
                            params![attempt],
                        )
                        .await?;
                    rows.next().await?.map(|row| row.i64(0)).transpose()?
                };
                let Some(metric_id) = metric_id else {
                    return Ok(None);
                };
                let mut metric = reload_conn(conn, metric_id).await?;
                refresh_owner_conn(conn, &mut metric, now).await?;
                let Some(recorded) =
                    store::finish_attempt_conn(conn, attempt, &outcome, now).await?
                else {
                    return Ok(None);
                };
                if let Some(owner) = recorded.metric.owner_thread_id.as_deref() {
                    store::release_owner_deferrals_conn(
                        conn,
                        &recorded.metric.project_id,
                        owner,
                        now,
                    )
                    .await?;
                }
                let mut nudges = deliver_conn(conn, &recorded).await?;
                nudges.extend(
                    crate::issues::criteria::on_reading_conn(
                        conn,
                        &recorded.metric,
                        &recorded.reading,
                        now,
                    )
                    .await?,
                );
                Ok(Some((recorded, nudges)))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    let Some((recorded, nudges)) = written else {
        return Ok(None);
    };
    nudge_all(orch, nudges);
    announce(orch, &recorded.metric.project_id);
    Ok(Some(recorded))
}

/// Read one started metric as its owner and record the outcome.
pub async fn evaluate(orch: Orchestrator, db: Arc<LocalDb>, started: Started) {
    let request = measures::thread_read_request(&started.run_id);
    let sql = started.metric.sql.clone().unwrap_or_default();
    let outcome = match tokio::time::timeout(
        EVALUATION_CEILING,
        read_metric_sql(&orch, &request, &sql),
    )
    .await
    {
        Ok(outcome) => outcome,
        Err(_) => Err(format!(
            "the query did not return within {}s",
            EVALUATION_CEILING.as_secs()
        )),
    };
    if let Err(error) = record_attempt(&orch, &db, started.attempt, outcome, now_ms()).await {
        log::error!(
            "metric {} attempt {} was read but not recorded: {error}",
            started.metric.name,
            started.attempt
        );
    }
    wake_scheduler();
}

/// Clear any capacity block and wake the scheduler: a finished evaluation
/// or a changed definition may make due work startable now, and a frozen or
/// started success criterion may move the next deadline.
pub(crate) fn wake_scheduler() {
    BLOCKED_UNTIL_MS.store(0, Ordering::Release);
    scheduler_wake().notify_one();
}

/// When the scheduler should next admit metrics, if ever: the earliest due
/// time in any database, or, while due work waits on capacity, the time
/// capacity frees (a finished evaluation wakes it sooner).
pub async fn next_metric_wake(orch: &Orchestrator, now: i64) -> Option<i64> {
    let mut soonest: Option<i64> = None;
    for db in orch.db.all_dbs().await {
        match db.query_opt_i64(store::NEXT_DUE, ()).await {
            Ok(Some(due)) => soonest = Some(soonest.map_or(due, |at| at.min(due))),
            Ok(None) => {}
            Err(error) => log::error!("Failed to load the next metric due: {error}"),
        }
    }
    let blocked = BLOCKED_UNTIL_MS.load(Ordering::Acquire);
    soonest.map(|due| {
        if due <= now && blocked > now {
            blocked
        } else {
            due
        }
    })
}

/// Admit due metrics in every database and start each admitted read as its
/// own task: the scheduler loop never waits on a query. The capacity block is
/// recorded before any read starts, so a read that finishes at once clears
/// it rather than being overwritten by it. `false` when an admission failed,
/// which the scheduler answers with its error backoff instead of spinning.
pub async fn fire_due_metrics(orch: &Orchestrator, now: i64) -> bool {
    let mut blocked = 0;
    let mut admitted = Vec::new();
    let mut ok = true;
    for db in orch.db.all_dbs().await {
        match admit(&db, now).await {
            Ok(admission) => {
                if let Some(until) = admission.blocked_until_ms {
                    blocked = blocked.max(until);
                }
                admitted.extend(
                    admission
                        .started
                        .into_iter()
                        .map(|started| (db.clone(), started)),
                );
            }
            Err(error) => {
                log::error!("Failed to admit due metrics: {error}");
                ok = false;
            }
        }
    }
    BLOCKED_UNTIL_MS.store(blocked, Ordering::Release);
    for (db, started) in admitted {
        cairn_common::task::spawn(evaluate(orch.clone(), db, started));
    }
    ok
}

// ---- boot validation ------------------------------------------------------

/// Validate every metric accepted before its issue's deployment, once a boot
/// contains that issue, with the checks a definition gets: silently
/// `validated` and due at once, or `failed` (unscheduled) with one message to
/// the owner. Until then a pending metric has no due time, so it is never
/// read and its alert sees no evidence.
pub async fn validate_pending_metrics(
    orch: &Orchestrator,
    boot: &super::rebuild::RunnerBoot,
    containment: &dyn Containment,
) -> Result<usize, String> {
    settle_pending_metrics(orch, Some(boot), containment, None).await
}

pub(super) async fn settle_pending_metrics(
    orch: &Orchestrator,
    boot: Option<&super::rebuild::RunnerBoot>,
    containment: &dyn Containment,
    only_issue: Option<&str>,
) -> Result<usize, String> {
    let mut settled = 0;
    for db in orch.db.all_dbs().await {
        let pending = db
            .read(|conn| Box::pin(async move { store::validation_pending_conn(conn).await }))
            .await
            .map_err(|error| error.to_string())?;
        for metric in pending {
            let Some(issue) = metric.validation_issue_uri.as_deref() else {
                continue;
            };
            if only_issue.is_some_and(|target| !target.eq_ignore_ascii_case(issue)) {
                continue;
            }
            let (error, closed) =
                match measures::issue_deployment(orch, issue, boot, containment).await? {
                    measures::IssueDeployment::Deployed => {
                        (validation_error(orch, &db, &metric).await, false)
                    }
                    measures::IssueDeployment::Closed(reason) => (Some(reason), true),
                    _ => continue,
                };
            let (id, generation, now) = (metric.id, metric.generation, now_ms());
            let nudges = db
                .write(move |conn| {
                    let error = error.clone();
                    Box::pin(async move {
                        let Some(metric) = store::settle_validation_conn(
                            conn,
                            id,
                            generation,
                            error.as_deref(),
                            now,
                        )
                        .await?
                        else {
                            return Ok(Vec::new());
                        };
                        let Some(error) = error else {
                            return Ok(Vec::new());
                        };
                        let content = if closed {
                            cairn_db::storage::criteria::withdraw_for_metric_conn(
                                conn, &metric.project_id, &metric.name, &error, now,
                            ).await?;
                            format!("Metric `{}` will not be read: {error}. Its unanswered criteria were withdrawn.", metric.name)
                        } else {
                            validation_failure(&metric, &error)
                        };
                        tell_owner_conn(
                            conn,
                            &metric,
                            &content,
                            &format!("metric-validation:{id}:{generation}"),
                        )
                        .await
                    })
                })
                .await
                .map_err(|error| error.to_string())?;
            nudge_all(orch, nudges);
            announce(orch, &metric.project_id);
            settled += 1;
        }
    }
    if settled > 0 {
        wake_scheduler();
    }
    Ok(settled)
}

/// Why a pending metric's query fails on this build, if it does: it must
/// prepare, and then a trial read as its owner must return a reading, as a
/// definition's does. An owner with no run to read as yet leaves preparing as
/// the whole check, and the first scheduled read is the trial.
async fn validation_error(orch: &Orchestrator, db: &LocalDb, metric: &Metric) -> Option<String> {
    let sql = metric.sql.clone().unwrap_or_default();
    if let Err(error) = measures::validate_measure_sql(orch, APP_DB_SOURCE, &sql).await {
        return Some(error.message);
    }
    let owner = metric.clone();
    let run = match db
        .read(move |conn| {
            let owner = owner.clone();
            Box::pin(async move { owner_run_conn(conn, &owner).await })
        })
        .await
    {
        Ok(OwnerRun::Run(run)) => run,
        Ok(OwnerRun::Waiting | OwnerRun::Unavailable) => return None,
        Err(error) => {
            log::warn!(
                "metric {}: its owner's run could not be read for a trial read ({error}); validated on preparing alone",
                metric.name
            );
            return None;
        }
    };
    let request = measures::thread_read_request(&run);
    match tokio::time::timeout(EVALUATION_CEILING, read_metric_sql(orch, &request, &sql)).await {
        Ok(Ok(_)) => None,
        Ok(Err(error)) => Some(format!("a trial read failed: {error}")),
        Err(_) => Some(format!(
            "a trial read did not return within {}s",
            EVALUATION_CEILING.as_secs()
        )),
    }
}

fn validation_failure(metric: &Metric, error: &str) -> String {
    format!(
        "Metric `{}` was accepted before {} was deployed, and the running build contains it now, but its query still fails there:\n```\n{error}\n```\nIt is not read until it is patched with corrected sql.",
        metric.name,
        metric.validation_issue_uri.as_deref().unwrap_or("its issue"),
    )
}

/// One waking message to a metric's owner, keyed so it is sent once.
async fn tell_owner_conn(
    conn: &TrackedConnection,
    metric: &Metric,
    content: &str,
    key: &str,
) -> DbResult<Vec<(String, DeliveryUrgency)>> {
    let Some(owner) = metric.owner_thread_id.as_deref() else {
        return Ok(Vec::new());
    };
    if !matches!(thread_status_conn(conn, owner).await?, Some((_, status)) if status == "active") {
        return Ok(Vec::new());
    }
    let job = crate::threads::ensure_thread_session_conn(conn, owner, None).await?;
    let run = latest_run_conn(conn, &job).await?;
    let (_, _, inserted) = crate::messages::delivery::insert_system_direct_push_once_conn(
        conn,
        &job,
        run.as_deref(),
        content,
        DeliveryUrgency::Steer,
        key,
    )
    .await?;
    Ok(if inserted && run.is_some() {
        vec![(job, DeliveryUrgency::Steer)]
    } else {
        Vec::new()
    })
}

/// The boot pass, beside the wake measures' own.
pub async fn validate_pending_metrics_at_boot(orch: &Orchestrator) {
    let Some(boot) = current_boot() else {
        return;
    };
    if boot.source_commit.is_none() {
        return;
    }
    match validate_pending_metrics(orch, boot, &StoreContainment::new(orch)).await {
        Ok(0) => {}
        Ok(settled) => log::info!("pending metric validations settled this boot: {settled}"),
        Err(error) => log::warn!("pending metrics were not validated this boot: {error}"),
    }
}

// ---- reads ----------------------------------------------------------------

/// A metric as a read shows it: its row with the owner's current name and
/// state, its latest successful reading and its latest attempt.
#[derive(Debug, Clone)]
pub struct MetricView {
    pub metric: Metric,
    /// The owner's current name, or the recorded one once it is deleted.
    pub owner_name: String,
    pub latest_ok: Option<Reading>,
    pub latest: Option<Reading>,
    pub owner_uri: Option<String>,
    pub trend: Vec<Reading>,
}

async fn view_conn(conn: &TrackedConnection, metric: Metric) -> DbResult<MetricView> {
    let owner_home = match metric.owner_thread_id.as_deref() {
        Some(owner) => cairn_db::lineage::home_for_thread_conn(conn, owner).await?,
        None => None,
    };
    let owner_name = owner_home
        .as_ref()
        .map(|(_, home)| home.own_name().to_owned())
        .unwrap_or_else(|| metric.owner_name.clone());
    let owner_uri = owner_home.map(|(key, home)| cairn_uri::build_thread_uri(&key, &home));
    Ok(MetricView {
        latest_ok: store::latest_conn(conn, metric.id, true).await?,
        latest: store::latest_conn(conn, metric.id, false).await?,
        owner_name,
        owner_uri,
        trend: Vec::new(),
        metric,
    })
}

/// Mark any of `metrics` whose owner went away, so a read never shows a
/// stale active state. Writes only when one changed.
async fn refresh_owners(db: &LocalDb, metrics: &mut [Metric]) -> Result<(), String> {
    let ids: Vec<i64> = metrics
        .iter()
        .filter(|metric| metric.status == MetricStatus::Active)
        .map(|metric| metric.id)
        .collect();
    if ids.is_empty() {
        return Ok(());
    }
    let now = now_ms();
    let changed = db
        .write(move |conn| {
            let ids = ids.clone();
            Box::pin(async move {
                let mut changed = Vec::new();
                for id in ids {
                    if let Some(mut metric) = store::metric_by_id_conn(conn, id).await? {
                        if refresh_owner_conn(conn, &mut metric, now).await? {
                            changed.push(metric);
                        }
                    }
                }
                Ok(changed)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    for updated in changed {
        if let Some(slot) = metrics.iter_mut().find(|metric| metric.id == updated.id) {
            *slot = updated;
        }
    }
    Ok(())
}

/// Whose metrics a list shows.
#[derive(Debug, Clone, Default)]
pub struct ListFilter {
    /// A thread address in the project.
    pub owner: Option<String>,
    pub alerting: bool,
    /// The last name a previous page showed.
    pub after: Option<String>,
    pub limit: i64,
    pub trend: bool,
}

/// One page of a project's metrics by name, and whether more follow.
pub async fn list_metrics(
    orch: &Orchestrator,
    project_key: &str,
    filter: &ListFilter,
) -> Result<(Vec<MetricView>, bool), String> {
    let (db, project_id) = project_id(orch, project_key).await?;
    let owner = match filter.owner.as_deref() {
        Some(uri) => Some(resolve_thread(&db, &project_id, project_key, uri).await?.0),
        None => None,
    };
    let (after, limit, alerting) = (filter.after.clone(), filter.limit, filter.alerting);
    // `alerting` filters after the seek, so read past the page until it is
    // full or the project's (at most a few hundred) metrics run out.
    let mut metrics = Vec::new();
    let mut cursor = after;
    let mut more = false;
    loop {
        let (project_id, owner, page_after) = (project_id.clone(), owner.clone(), cursor.clone());
        let mut page = db
            .read(move |conn| {
                let (project_id, owner, page_after) =
                    (project_id.clone(), owner.clone(), page_after.clone());
                Box::pin(async move {
                    store::list_conn(
                        conn,
                        &project_id,
                        owner.as_deref(),
                        page_after.as_deref(),
                        limit + 1,
                    )
                    .await
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        let exhausted = page.len() as i64 <= limit;
        cursor = page.last().map(|metric| metric.name.clone());
        if alerting {
            refresh_owners(&db, &mut page).await?;
        }
        for metric in page {
            if alerting && (metric.status != MetricStatus::Active || !metric.alert_state.alerting) {
                continue;
            }
            if metrics.len() as i64 == limit {
                more = true;
                break;
            }
            metrics.push(metric);
        }
        if more || exhausted || !alerting {
            if !alerting && !exhausted {
                more = true;
            }
            break;
        }
    }
    if !alerting {
        refresh_owners(&db, &mut metrics).await?;
    }
    let trend = filter.trend;
    let views = db
        .read(move |conn| {
            let metrics = metrics.clone();
            Box::pin(async move {
                let mut recent = std::collections::HashMap::<i64, Vec<Reading>>::new();
                if trend {
                    let ids: Vec<_> = metrics.iter().map(|metric| metric.id).collect();
                    for reading in store::recent_for_metrics_conn(conn, &ids).await? {
                        recent.entry(reading.metric_id).or_default().push(reading);
                    }
                }
                let mut views = Vec::with_capacity(metrics.len());
                for metric in metrics {
                    let mut view = view_conn(conn, metric).await?;
                    view.trend = recent.remove(&view.metric.id).unwrap_or_default();
                    views.push(view);
                }
                Ok(views)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    Ok((views, more))
}

pub struct DetailPage {
    pub readings: store::HistoryPage,
    pub alerts: Option<store::HistoryPage>,
    pub predictions: Option<store::HistoryPage>,
}

pub struct MetricDetail {
    pub view: MetricView,
    pub readings: Vec<Reading>,
    pub alerts: Option<Vec<store::AlertEvent>>,
    pub predictions: Option<Vec<cairn_db::storage::criteria::MetricCriterion>>,
}

/// One metric and independent pages of its requested histories.
pub async fn metric_detail(
    orch: &Orchestrator,
    project_key: &str,
    name: &str,
    page: DetailPage,
) -> Result<MetricDetail, String> {
    let (db, project_id) = project_id(orch, project_key).await?;
    let uri = metric_uri(project_key, name);
    let metric = load_named(&db, &project_id, name)
        .await
        .map_err(|why| format!("{uri}: {why}"))?;
    let mut metrics = vec![metric];
    refresh_owners(&db, &mut metrics).await?;
    let metric = metrics.remove(0);
    db.read(move |conn| {
        let metric = metric.clone();
        let readings = page.readings.clone();
        let alerts = page.alerts.clone();
        let predictions = page.predictions.clone();
        Box::pin(async move {
            let readings = store::history_conn(conn, metric.id, &readings).await?;
            let alerts = match alerts {
                Some(page) => Some(store::alert_history_conn(conn, metric.id, &page).await?),
                None => None,
            };
            let predictions = match predictions {
                Some(page) => Some(
                    cairn_db::storage::criteria::metric_criteria_conn(
                        conn,
                        &metric.project_id,
                        &metric.name,
                        page.before,
                        page.limit,
                    )
                    .await?,
                ),
                None => None,
            };
            Ok(MetricDetail {
                view: view_conn(conn, metric).await?,
                readings,
                alerts,
                predictions,
            })
        })
    })
    .await
    .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests;
