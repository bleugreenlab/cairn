//! Project metrics storage (cairn/8648, tenet 1509): the `metrics` and
//! `metric_readings` rows, the statements every caller reaches them through,
//! and the alert state machine. cairn-core `orchestrator::wakes::metrics`
//! reads, admits, alerts and delivers on top of this; `docs/metrics.md` is the
//! design.
//!
//! A scheduled SQL read is a reading row inserted `running` before the query
//! runs and finalized once, so the same table is the durable start budget and
//! what a restart recovers. Every statement that names a running row spells
//! `status = 'running'` literally, and every statement over starts spells
//! `started_at_ms IS NOT NULL`, so the partial indexes are chosen; the plan
//! tests below pin that.

use super::{DbError, DbResult, RowExt, TrackedConnection};
use crate::turso::{params, Row, Value};

/// Non-retired definitions of one source kind a project may hold.
pub const MAX_METRICS_PER_SOURCE: i64 = 100;
/// SQL evaluations running at once, across every project.
pub const MAX_IN_FLIGHT: i64 = 4;
/// SQL evaluations running at once for one owner thread.
pub const MAX_IN_FLIGHT_PER_OWNER: i64 = 2;
/// SQL starts in any rolling [`BUDGET_WINDOW_MS`], across every project,
/// counted from persisted attempts so a restart does not replenish it.
pub const MAX_STARTS_PER_WINDOW: i64 = 24;
/// Accepted pushes in any rolling window, per project and per metric. These
/// are storage ceilings, not sampling advice.
pub const MAX_PROJECT_PUSHES_PER_WINDOW: i64 = 12;
pub const MAX_METRIC_PUSHES_PER_WINDOW: i64 = 2;
pub const BUDGET_WINDOW_MS: i64 = 60_000;
/// Due definitions one admission considers.
pub const DUE_CANDIDATES: i64 = 32;
/// How long a started attempt holds its metric before recovery may expire
/// it: past the read's own 60 s cut, with room to finalize.
pub const ATTEMPT_LEASE_MS: i64 = 90_000;
/// How long a due metric whose active owner has never run waits before it is
/// considered again.
pub const OWNER_WAIT_MS: i64 = 60_000;
pub const MIN_CADENCE_SECONDS: i64 = 300;
pub const MAX_CADENCE_SECONDS: i64 = 30 * 86_400;
pub const MAX_NAME_BYTES: usize = 128;
pub const MAX_TEXT_BYTES: usize = 16 * 1024;
pub const MAX_UNIT_BYTES: usize = 128;
pub const MAX_ERROR_BYTES: usize = 512;
pub const MAX_RECIPIENTS: usize = 20;
pub const MAX_CONSECUTIVE: i64 = 1000;
/// A push may not be observed more than this long ago: older evidence than
/// the retention horizon would be evicted on arrival.
pub const MAX_PUSH_AGE_MS: i64 = 365 * 86_400_000;

/// Why `name` is not a metric name, if it is not one: lowercase ASCII
/// letters and digits in runs joined by single dots or hyphens, at most
/// [`MAX_NAME_BYTES`].
pub fn metric_name_refusal(name: &str) -> Option<String> {
    let shape = "lowercase letters and digits in runs joined by single `.` or `-`, e.g. execution.queue-wait-p95";
    if name.is_empty() {
        return Some(format!("a metric name is required: {shape}"));
    }
    if name.len() > MAX_NAME_BYTES {
        return Some(format!(
            "metric name is {} bytes; at most {MAX_NAME_BYTES}",
            name.len()
        ));
    }
    let runs_ok = name.split(['.', '-']).all(|run| {
        !run.is_empty()
            && run
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    });
    (!runs_ok).then(|| format!("`{name}` is not a metric name: {shape}"))
}

/// `text` cut to at most [`MAX_ERROR_BYTES`] on a character boundary.
pub fn bounded_error(text: &str) -> String {
    let text = text.trim();
    if text.len() <= MAX_ERROR_BYTES {
        return text.to_string();
    }
    let mut end = MAX_ERROR_BYTES - '…'.len_utf8();
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

macro_rules! text_enum {
    ($name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub enum $name { $($variant),+ }
        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $text),+ }
            }
            pub fn parse(raw: &str) -> DbResult<Self> {
                match raw {
                    $($text => Ok(Self::$variant),)+
                    other => Err(DbError::Row(format!(
                        concat!("unknown ", stringify!($name), " '{}'"), other
                    ))),
                }
            }
        }
    };
}

text_enum!(SourceKind { Sql => "sql", Push => "push" });
text_enum!(MetricStatus { Active => "active", OwnerUnavailable => "owner_unavailable", Retired => "retired" });
text_enum!(Validation { Validated => "validated", Pending => "pending", Failed => "failed" });
text_enum!(ReadingStatus { Running => "running", Ok => "ok", Failed => "failed" });
text_enum!(AlertOp { Lt => "<", Le => "<=", Gt => ">", Ge => ">=", Eq => "=" });

impl AlertOp {
    pub fn holds(self, value: f64, threshold: f64) -> bool {
        match self {
            Self::Lt => value < threshold,
            Self::Le => value <= threshold,
            Self::Gt => value > threshold,
            Self::Ge => value >= threshold,
            Self::Eq => value == threshold,
        }
    }

    /// The relation in words: "above" for `>`.
    pub fn phrase(self) -> &'static str {
        match self {
            Self::Lt => "below",
            Self::Le => "at or below",
            Self::Gt => "above",
            Self::Ge => "at or above",
            Self::Eq => "equal to",
        }
    }
}

/// When a metric tells someone: `op threshold` holding for `consecutive`
/// readings in a row. `recipients` are thread ids; `None` tells whoever owns
/// the metric when the alert changes.
#[derive(Debug, Clone, PartialEq)]
pub struct AlertRule {
    pub op: AlertOp,
    pub threshold: f64,
    pub consecutive: i64,
    pub recipients: Option<Vec<String>>,
}

/// An alert's stored state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AlertState {
    /// Consecutive qualifying readings while clear.
    pub streak: i64,
    pub alerting: bool,
    /// Observed time of the last reading that counted.
    pub evidence_at_ms: Option<i64>,
}

text_enum!(Transition { Onset => "onset", Recovery => "recovery" });

#[derive(Debug, Clone, PartialEq)]
pub struct AlertEvent {
    pub id: i64,
    pub metric_id: i64,
    pub transition: Transition,
    pub reading_id: i64,
    pub reading_at_ms: i64,
    pub recorded_at_ms: i64,
    pub generation: i64,
    pub rule: AlertRule,
}

/// What one successful reading does to an alert, and the transition it
/// makes, if any.
///
/// A reading resting on no events (`n = 0`) is no evidence: it neither moves
/// a streak nor fires or clears the alert. Nor is a reading observed before
/// the last one that counted (a backfilled push): it is kept as history, but
/// the alert follows live evidence in the order it was accepted. While clear,
/// a qualifying reading extends the streak and the `consecutive`th enters
/// the alert; any other resets it. While alerting, a qualifying reading does
/// nothing and the first that does not clears it once.
pub fn step(
    rule: &AlertRule,
    state: AlertState,
    value: f64,
    n: Option<i64>,
    at_ms: i64,
) -> (AlertState, Option<Transition>) {
    if n == Some(0) || state.evidence_at_ms.is_some_and(|last| at_ms < last) {
        return (state, None);
    }
    let holds = rule.op.holds(value, rule.threshold);
    let mut next = AlertState {
        evidence_at_ms: Some(at_ms),
        ..state
    };
    let transition = match (state.alerting, holds) {
        (true, true) => None,
        (true, false) => {
            next.alerting = false;
            next.streak = 0;
            Some(Transition::Recovery)
        }
        (false, true) => {
            next.streak = state.streak + 1;
            (next.streak >= rule.consecutive).then(|| {
                next.alerting = true;
                Transition::Onset
            })
        }
        (false, false) => {
            next.streak = 0;
            None
        }
    };
    (next, transition)
}

#[derive(Debug, Clone, PartialEq)]
pub struct Metric {
    pub id: i64,
    pub project_id: String,
    pub name: String,
    /// `None` once the owner thread was deleted.
    pub owner_thread_id: Option<String>,
    /// The owner's name as last recorded, shown when it no longer exists.
    pub owner_name: String,
    pub source: SourceKind,
    pub sql: Option<String>,
    pub cadence_seconds: Option<i64>,
    pub unit: Option<String>,
    pub description: Option<String>,
    pub validation_issue_uri: Option<String>,
    pub validation: Validation,
    pub validation_error: Option<String>,
    pub status: MetricStatus,
    pub unavailable_since_ms: Option<i64>,
    pub generation: i64,
    pub created_by: String,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub retired_at_ms: Option<i64>,
    pub scheduled_due_at_ms: Option<i64>,
    pub next_due_at_ms: Option<i64>,
    pub last_started_at_ms: Option<i64>,
    pub current_attempt_id: Option<i64>,
    pub lease_until_ms: Option<i64>,
    pub alert: Option<AlertRule>,
    pub alert_state: AlertState,
    alert_coverage_started_at_ms: Option<i64>,
}

impl Metric {
    /// Earliest transition record time covered by the retained ledger.
    /// A metric may already be firing at this boundary.
    pub fn alert_coverage_start_ms(&self, now_ms: i64) -> i64 {
        self.alert_coverage_started_at_ms
            .unwrap_or(self.created_at_ms)
            .max(super::retention::metric_history_cutoff_ms(
                now_ms.div_euclid(1_000),
            ))
    }

    /// How far behind its due time an SQL metric is at `now_ms`, if it is.
    pub fn overdue_ms(&self, now_ms: i64) -> Option<i64> {
        if self.status != MetricStatus::Active || self.current_attempt_id.is_some() {
            return None;
        }
        self.scheduled_due_at_ms
            .map(|due| now_ms - due)
            .filter(|late| *late > 0)
    }

    /// Late is more than two cadences behind: shown, never a failure, and it
    /// never touches the alert.
    pub fn is_late(&self, now_ms: i64) -> bool {
        match (self.overdue_ms(now_ms), self.cadence_seconds) {
            (Some(late), Some(cadence)) => late > 2 * cadence * 1_000,
            _ => false,
        }
    }
}

pub const METRIC_COLUMNS: &str = "id, project_id, name, owner_thread_id, owner_name, source_kind, sql, \
     cadence_seconds, unit, description, validation_issue_uri, validation, validation_error, status, \
     unavailable_since_ms, generation, created_by, created_at_ms, updated_at_ms, retired_at_ms, \
     scheduled_due_at_ms, next_due_at_ms, last_started_at_ms, current_attempt_id, lease_until_ms, \
     alert_op, alert_threshold, alert_consecutive, alert_recipients, alert_streak, alerting, \
     alert_evidence_at_ms, alert_coverage_started_at_ms";

pub fn metric_from_row(row: &Row) -> DbResult<Metric> {
    let alert = match row.opt_text(25)? {
        None => None,
        Some(op) => Some(AlertRule {
            op: AlertOp::parse(&op)?,
            threshold: row.f64(26)?,
            consecutive: row.i64(27)?,
            recipients: parse_recipients(row, 28)?,
        }),
    };
    Ok(Metric {
        id: row.i64(0)?,
        project_id: row.text(1)?,
        name: row.text(2)?,
        owner_thread_id: row.opt_text(3)?,
        owner_name: row.text(4)?,
        source: SourceKind::parse(&row.text(5)?)?,
        sql: row.opt_text(6)?,
        cadence_seconds: row.opt_i64(7)?,
        unit: row.opt_text(8)?,
        description: row.opt_text(9)?,
        validation_issue_uri: row.opt_text(10)?,
        validation: Validation::parse(&row.text(11)?)?,
        validation_error: row.opt_text(12)?,
        status: MetricStatus::parse(&row.text(13)?)?,
        unavailable_since_ms: row.opt_i64(14)?,
        generation: row.i64(15)?,
        created_by: row.text(16)?,
        created_at_ms: row.i64(17)?,
        updated_at_ms: row.i64(18)?,
        retired_at_ms: row.opt_i64(19)?,
        scheduled_due_at_ms: row.opt_i64(20)?,
        next_due_at_ms: row.opt_i64(21)?,
        last_started_at_ms: row.opt_i64(22)?,
        current_attempt_id: row.opt_i64(23)?,
        lease_until_ms: row.opt_i64(24)?,
        alert,
        alert_state: AlertState {
            streak: row.i64(29)?,
            alerting: row.i64(30)? != 0,
            evidence_at_ms: row.opt_i64(31)?,
        },
        alert_coverage_started_at_ms: row.opt_i64(32)?,
    })
}

#[derive(Debug, Clone, PartialEq)]
pub struct Reading {
    pub id: i64,
    pub metric_id: i64,
    pub generation: i64,
    pub status: ReadingStatus,
    pub at_ms: i64,
    pub recorded_at_ms: i64,
    pub started_at_ms: Option<i64>,
    pub completed_at_ms: Option<i64>,
    pub value: Option<f64>,
    pub n: Option<i64>,
    pub revision: Option<String>,
    pub error: Option<String>,
}

pub const READING_COLUMNS: &str = "id, metric_id, generation, status, at_ms, recorded_at_ms, \
     started_at_ms, completed_at_ms, value, n, revision, error";

pub fn reading_from_row(row: &Row) -> DbResult<Reading> {
    Ok(Reading {
        id: row.i64(0)?,
        metric_id: row.i64(1)?,
        generation: row.i64(2)?,
        status: ReadingStatus::parse(&row.text(3)?)?,
        at_ms: row.i64(4)?,
        recorded_at_ms: row.i64(5)?,
        started_at_ms: row.opt_i64(6)?,
        completed_at_ms: row.opt_i64(7)?,
        value: row.opt_f64(8)?,
        n: row.opt_i64(9)?,
        revision: row.opt_text(10)?,
        error: row.opt_text(11)?,
    })
}

async fn one<T>(
    conn: &TrackedConnection,
    sql: &str,
    binds: Vec<Value>,
    map: impl Fn(&Row) -> DbResult<T>,
) -> DbResult<Option<T>> {
    let mut rows = conn.query(sql, binds).await?;
    rows.next().await?.map(|row| map(&row)).transpose()
}

async fn all<T>(
    conn: &TrackedConnection,
    sql: &str,
    binds: Vec<Value>,
    map: impl Fn(&Row) -> DbResult<T>,
) -> DbResult<Vec<T>> {
    let mut rows = conn.query(sql, binds).await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(map(&row)?);
    }
    Ok(out)
}

async fn count(conn: &TrackedConnection, sql: &str, binds: Vec<Value>) -> DbResult<i64> {
    Ok(one(conn, sql, binds, |row| row.i64(0)).await?.unwrap_or(0))
}

pub async fn metric_by_id_conn(conn: &TrackedConnection, id: i64) -> DbResult<Option<Metric>> {
    one(
        conn,
        &format!("SELECT {METRIC_COLUMNS} FROM metrics WHERE id = ?1"),
        vec![id.into()],
        metric_from_row,
    )
    .await
}

pub const METRIC_BY_NAME: &str = "WHERE project_id = ?1 AND name = ?2";

pub async fn metric_by_name_conn(
    conn: &TrackedConnection,
    project_id: &str,
    name: &str,
) -> DbResult<Option<Metric>> {
    one(
        conn,
        &format!("SELECT {METRIC_COLUMNS} FROM metrics {METRIC_BY_NAME}"),
        vec![project_id.into(), name.into()],
        metric_from_row,
    )
    .await
}

/// Non-retired definitions of `source` in a project, unavailable owners
/// included. Turso otherwise prefers the unique `(project_id, name)` index and
/// reads every metric in the project.
pub const COUNT_DEFINITIONS: &str = "SELECT COUNT(*) FROM metrics \
     INDEXED BY idx_metrics_project_source WHERE project_id = ?1 AND source_kind = ?2 AND status <> 'retired'";

pub async fn count_definitions_conn(
    conn: &TrackedConnection,
    project_id: &str,
    source: SourceKind,
) -> DbResult<i64> {
    count(
        conn,
        COUNT_DEFINITIONS,
        vec![project_id.into(), source.as_str().into()],
    )
    .await
}

/// A definition to insert, validated.
#[derive(Debug, Clone, PartialEq)]
pub struct NewMetric {
    pub project_id: String,
    pub name: String,
    pub owner_thread_id: String,
    pub owner_name: String,
    pub source: SourceKind,
    pub sql: Option<String>,
    pub cadence_seconds: Option<i64>,
    pub unit: Option<String>,
    pub description: Option<String>,
    pub validation_issue_uri: Option<String>,
    pub validation: Validation,
    pub alert: Option<AlertRule>,
    pub created_by: String,
}

fn parse_recipients(row: &Row, column: usize) -> DbResult<Option<Vec<String>>> {
    row.opt_text(column)?
        .map(|json| serde_json::from_str(&json))
        .transpose()
        .map_err(|error| DbError::Row(format!("metric alert_recipients: {error}")))
}

fn recipients_json(alert: Option<&AlertRule>) -> Option<String> {
    alert
        .and_then(|rule| rule.recipients.as_ref())
        .map(|ids| serde_json::Value::from(ids.clone()).to_string())
}

/// Insert a definition, refusing a taken name (retired names stay taken) and
/// a project already at [`MAX_METRICS_PER_SOURCE`]. Run it in the exclusive
/// writer so two concurrent definitions cannot both pass the count. A
/// validated SQL metric is due at once; one whose validation is pending has
/// no due time, so it is never admitted, until [`settle_validation_conn`]
/// validates it.
pub async fn insert_metric_conn(
    conn: &TrackedConnection,
    new: &NewMetric,
    now_ms: i64,
) -> DbResult<Result<i64, String>> {
    if let Some(existing) = metric_by_name_conn(conn, &new.project_id, &new.name).await? {
        let state = if existing.status == MetricStatus::Retired {
            "a retired metric, and retired names are not reused"
        } else {
            "an existing metric"
        };
        return Ok(Err(format!(
            "`{}` is already {state}; choose another name (patch the existing one to change it)",
            new.name
        )));
    }
    let held = count_definitions_conn(conn, &new.project_id, new.source).await?;
    if held >= MAX_METRICS_PER_SOURCE {
        return Ok(Err(format!(
            "this project already has {held} {} metrics, the most it may hold; retire one first",
            new.source.as_str()
        )));
    }
    let due = (new.source == SourceKind::Sql && new.validation == Validation::Validated)
        .then_some(now_ms);
    let alert = new.alert.as_ref();
    let mut rows = conn
        .query(
            "INSERT INTO metrics (project_id, name, owner_thread_id, owner_name, source_kind, sql, \
             cadence_seconds, unit, description, validation_issue_uri, validation, created_by, \
             created_at_ms, updated_at_ms, scheduled_due_at_ms, next_due_at_ms, alert_op, \
             alert_threshold, alert_consecutive, alert_recipients) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?13, ?14, ?14, ?15, \
             ?16, ?17, ?18) RETURNING id",
            params![
                new.project_id.as_str(),
                new.name.as_str(),
                new.owner_thread_id.as_str(),
                new.owner_name.as_str(),
                new.source.as_str(),
                new.sql.as_deref(),
                new.cadence_seconds,
                new.unit.as_deref(),
                new.description.as_deref(),
                new.validation_issue_uri.as_deref(),
                new.validation.as_str(),
                new.created_by.as_str(),
                now_ms,
                due,
                alert.map(|rule| rule.op.as_str()),
                alert.map(|rule| rule.threshold),
                alert.map(|rule| rule.consecutive),
                recipients_json(alert)
            ],
        )
        .await?;
    let id = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Internal("metric insert returned no id".into()))?
        .i64(0)?;
    Ok(Ok(id))
}

/// The definition fields a patch replaces, each `Some` when it changes.
/// `Some(None)` clears a nullable field.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MetricChange {
    pub sql: Option<String>,
    pub cadence_seconds: Option<i64>,
    pub unit: Option<Option<String>>,
    pub description: Option<Option<String>>,
    pub validation_issue_uri: Option<Option<String>>,
    pub validation: Option<Validation>,
    pub alert: Option<Option<AlertRule>>,
    /// `(thread id, thread name)`.
    pub owner: Option<(String, String)>,
}

impl MetricChange {
    pub fn is_empty(&self) -> bool {
        *self == Self::default()
    }
}

/// Fail the metric's running attempt, if it has one, with `why`, and clear
/// it. A worker still evaluating it finds the row no longer running and
/// commits nothing.
pub async fn fence_attempt_conn(
    conn: &TrackedConnection,
    metric: &Metric,
    why: &str,
    now_ms: i64,
) -> DbResult<()> {
    if let Some(attempt) = metric.current_attempt_id {
        conn.execute(
            "UPDATE metric_readings SET status = 'failed', error = ?2, completed_at_ms = ?3 \
             WHERE id = ?1 AND status = 'running'",
            params![attempt, bounded_error(why).as_str(), now_ms],
        )
        .await?;
    }
    Ok(())
}

/// Whether `change` changes what a reading of `metric` means: its query or
/// its cadence (the source kind never changes). Only that starts a new
/// definition generation; an alert, owner, unit or description edit reads
/// the same number, so readings on either side of it still compare.
pub fn changes_reading(metric: &Metric, change: &MetricChange) -> bool {
    change
        .sql
        .as_ref()
        .is_some_and(|sql| metric.sql.as_ref() != Some(sql))
        || change
            .cadence_seconds
            .is_some_and(|cadence| metric.cadence_seconds != Some(cadence))
}

/// Apply a patch in one transaction: fence the running attempt, write the
/// changed fields, and start a new generation when the change alters what a
/// reading means ([`changes_reading`]). A replaced or removed alert rule
/// resets the alert silently: an edit is not a recovery. A transfer keeps
/// the alert's state. A changed query or cadence, or one newly validated, is
/// due at once; otherwise the schedule stands, less the fenced attempt's
/// lease. A metric left unvalidated (pending or failed) is unscheduled.
pub async fn apply_change_conn(
    conn: &TrackedConnection,
    metric: &Metric,
    change: &MetricChange,
    now_ms: i64,
) -> DbResult<Metric> {
    fence_attempt_conn(conn, metric, "superseded by a definition change", now_ms).await?;
    let mut next = metric.clone();
    if changes_reading(metric, change) {
        next.generation += 1;
    }
    next.updated_at_ms = now_ms;
    next.current_attempt_id = None;
    next.lease_until_ms = None;
    let mut reschedule = metric.current_attempt_id.is_some();
    if let Some(sql) = &change.sql {
        next.sql = Some(sql.clone());
        reschedule = true;
    }
    if let Some(cadence) = change.cadence_seconds {
        next.cadence_seconds = Some(cadence);
        reschedule = true;
    }
    if let Some(unit) = &change.unit {
        next.unit = unit.clone();
    }
    if let Some(description) = &change.description {
        next.description = description.clone();
    }
    if let Some(issue) = &change.validation_issue_uri {
        next.validation_issue_uri = issue.clone();
    }
    if let Some(validation) = change.validation {
        reschedule |= validation == Validation::Validated && metric.validation != validation;
        next.validation = validation;
        next.validation_error = None;
    }
    if let Some(alert) = &change.alert {
        next.alert = alert.clone();
        next.alert_state = AlertState::default();
    }
    if let Some((thread_id, thread_name)) = &change.owner {
        next.owner_thread_id = Some(thread_id.clone());
        next.owner_name = thread_name.clone();
        if next.status == MetricStatus::OwnerUnavailable {
            next.status = MetricStatus::Active;
            next.unavailable_since_ms = None;
            reschedule = true;
        }
    }
    if next.source == SourceKind::Sql && next.validation != Validation::Validated {
        next.scheduled_due_at_ms = None;
        next.next_due_at_ms = None;
    } else if reschedule && next.source == SourceKind::Sql && next.status == MetricStatus::Active {
        next.scheduled_due_at_ms = Some(now_ms);
        next.next_due_at_ms = Some(now_ms);
    }
    let alert = next.alert.as_ref();
    conn.execute(
        "UPDATE metrics SET owner_thread_id = ?2, owner_name = ?3, sql = ?4, cadence_seconds = ?5, \
         unit = ?6, description = ?7, validation_issue_uri = ?8, validation = ?9, \
         validation_error = ?10, status = ?11, unavailable_since_ms = ?12, generation = ?13, \
         updated_at_ms = ?14, scheduled_due_at_ms = ?15, next_due_at_ms = ?16, \
         current_attempt_id = NULL, lease_until_ms = NULL, alert_op = ?17, alert_threshold = ?18, \
         alert_consecutive = ?19, alert_recipients = ?20, alert_streak = ?21, alerting = ?22, \
         alert_evidence_at_ms = ?23 WHERE id = ?1",
        params![
            next.id,
            next.owner_thread_id.as_deref(),
            next.owner_name.as_str(),
            next.sql.as_deref(),
            next.cadence_seconds,
            next.unit.as_deref(),
            next.description.as_deref(),
            next.validation_issue_uri.as_deref(),
            next.validation.as_str(),
            next.validation_error.as_deref(),
            next.status.as_str(),
            next.unavailable_since_ms,
            next.generation,
            now_ms,
            next.scheduled_due_at_ms,
            next.next_due_at_ms,
            alert.map(|rule| rule.op.as_str()),
            alert.map(|rule| rule.threshold),
            alert.map(|rule| rule.consecutive),
            recipients_json(alert),
            next.alert_state.streak,
            i64::from(next.alert_state.alerting),
            next.alert_state.evidence_at_ms
        ],
    )
    .await?;
    Ok(next)
}

/// Retire a metric: terminal, idempotent, history kept, no recovery sent.
/// `false` when it was already retired.
pub async fn retire_conn(conn: &TrackedConnection, metric: &Metric, now_ms: i64) -> DbResult<bool> {
    if metric.status == MetricStatus::Retired {
        return Ok(false);
    }
    fence_attempt_conn(conn, metric, "the metric was retired", now_ms).await?;
    conn.execute(
        "UPDATE metrics SET status = 'retired', retired_at_ms = ?2, updated_at_ms = ?2, \
         generation = generation + 1, current_attempt_id = NULL, lease_until_ms = NULL, \
         next_due_at_ms = NULL, scheduled_due_at_ms = NULL WHERE id = ?1",
        params![metric.id, now_ms],
    )
    .await?;
    Ok(true)
}

/// Record that a metric's owner can no longer read as or be told: reading
/// and pushes stop and the alert freezes where it stands, until the operator
/// transfers it.
pub async fn mark_owner_unavailable_conn(
    conn: &TrackedConnection,
    metric: &Metric,
    now_ms: i64,
) -> DbResult<()> {
    fence_attempt_conn(conn, metric, "the metric's owner is unavailable", now_ms).await?;
    conn.execute(
        "UPDATE metrics SET status = 'owner_unavailable', unavailable_since_ms = ?2, \
         updated_at_ms = ?2, current_attempt_id = NULL, lease_until_ms = NULL \
         WHERE id = ?1 AND status = 'active'",
        params![metric.id, now_ms],
    )
    .await?;
    Ok(())
}

/// Due SQL metrics, oldest due first. Both partial predicates are spelled
/// exactly as `idx_metrics_due` declares them.
pub const DUE_METRICS: &str = "WHERE status = 'active' AND source_kind = 'sql' \
     AND next_due_at_ms <= ?1 ORDER BY next_due_at_ms, id LIMIT ?2";

pub async fn due_metrics_conn(conn: &TrackedConnection, now_ms: i64) -> DbResult<Vec<Metric>> {
    all(
        conn,
        &format!("SELECT {METRIC_COLUMNS} FROM metrics {DUE_METRICS}"),
        vec![now_ms.into(), DUE_CANDIDATES.into()],
        metric_from_row,
    )
    .await
}

/// The earliest time any SQL metric may next start.
pub const NEXT_DUE: &str = "SELECT next_due_at_ms FROM metrics \
     WHERE status = 'active' AND source_kind = 'sql' AND next_due_at_ms IS NOT NULL \
     ORDER BY next_due_at_ms, id LIMIT 1";

/// Attempts running anywhere.
pub const RUNNING_COUNT: &str = "SELECT COUNT(*) FROM metric_readings WHERE status = 'running'";
/// Attempts started at or after `?1`, every outcome counted.
pub const STARTS_SINCE: &str = "SELECT COUNT(*) FROM metric_readings \
     WHERE started_at_ms IS NOT NULL AND started_at_ms >= ?1";
/// The oldest start in the window, which is when the budget next frees.
pub const OLDEST_START_SINCE: &str = "SELECT started_at_ms FROM metric_readings \
     WHERE started_at_ms IS NOT NULL AND started_at_ms >= ?1 ORDER BY started_at_ms, id LIMIT 1";
/// One owner's metrics holding an attempt.
pub const OWNER_RUNNING: &str = "SELECT COUNT(*) FROM metrics \
     WHERE project_id = ?1 AND owner_thread_id = ?2 AND current_attempt_id IS NOT NULL";

/// What the global start budget allows now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartBudget {
    pub running: i64,
    pub started_in_window: i64,
    /// When the window's oldest start leaves it, if the window is full.
    pub frees_at_ms: Option<i64>,
}

impl StartBudget {
    pub fn room(&self) -> i64 {
        (MAX_IN_FLIGHT - self.running)
            .min(MAX_STARTS_PER_WINDOW - self.started_in_window)
            .max(0)
    }
}

pub async fn start_budget_conn(conn: &TrackedConnection, now_ms: i64) -> DbResult<StartBudget> {
    let since = now_ms - BUDGET_WINDOW_MS;
    let started_in_window = count(conn, STARTS_SINCE, vec![since.into()]).await?;
    let frees_at_ms = if started_in_window >= MAX_STARTS_PER_WINDOW {
        one(conn, OLDEST_START_SINCE, vec![since.into()], |row| {
            row.i64(0)
        })
        .await?
        .map(|oldest| oldest + BUDGET_WINDOW_MS)
    } else {
        None
    };
    Ok(StartBudget {
        running: count(conn, RUNNING_COUNT, Vec::new()).await?,
        started_in_window,
        frees_at_ms,
    })
}

pub async fn owner_running_conn(
    conn: &TrackedConnection,
    project_id: &str,
    owner_thread_id: &str,
) -> DbResult<i64> {
    count(
        conn,
        OWNER_RUNNING,
        vec![project_id.into(), owner_thread_id.into()],
    )
    .await
}

/// When one owner next has a free evaluation slot: its earliest running
/// attempt's lease end.
pub const OWNER_FREE_AT: &str = "SELECT MIN(lease_until_ms) FROM metrics \
     WHERE project_id = ?1 AND owner_thread_id = ?2 AND current_attempt_id IS NOT NULL";

pub async fn owner_free_at_conn(
    conn: &TrackedConnection,
    project_id: &str,
    owner_thread_id: &str,
) -> DbResult<Option<i64>> {
    Ok(one(
        conn,
        OWNER_FREE_AT,
        vec![project_id.into(), owner_thread_id.into()],
        |row| row.opt_i64(0),
    )
    .await?
    .flatten())
}

/// Make an owner's overdue metrics eligible again once one of its slots
/// frees, undoing the capacity deferral admission gave them; their due time
/// was never moved.
pub async fn release_owner_deferrals_conn(
    conn: &TrackedConnection,
    project_id: &str,
    owner_thread_id: &str,
    now_ms: i64,
) -> DbResult<()> {
    conn.execute(
        "UPDATE metrics SET next_due_at_ms = scheduled_due_at_ms \
         WHERE project_id = ?1 AND owner_thread_id = ?2 AND status = 'active' \
         AND source_kind = 'sql' AND current_attempt_id IS NULL \
         AND scheduled_due_at_ms <= ?3 AND next_due_at_ms > ?3",
        params![project_id, owner_thread_id, now_ms],
    )
    .await?;
    Ok(())
}

/// Defer a due metric's next eligibility without touching its due time, so
/// its lateness still shows.
pub async fn defer_conn(conn: &TrackedConnection, metric_id: i64, until_ms: i64) -> DbResult<()> {
    conn.execute(
        "UPDATE metrics SET next_due_at_ms = ?2 WHERE id = ?1",
        params![metric_id, until_ms],
    )
    .await?;
    Ok(())
}

/// Spend one start: insert the attempt `running` and give the metric its
/// lease, which is also its next eligibility should the attempt never
/// finish. `metric` must have been read in this transaction.
pub async fn begin_attempt_conn(
    conn: &TrackedConnection,
    metric: &Metric,
    now_ms: i64,
) -> DbResult<i64> {
    let mut rows = conn
        .query(
            "INSERT INTO metric_readings (metric_id, generation, status, at_ms, recorded_at_ms, \
             started_at_ms) VALUES (?1, ?2, 'running', ?3, ?3, ?3) RETURNING id",
            params![metric.id, metric.generation, now_ms],
        )
        .await?;
    let attempt = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Internal("attempt insert returned no id".into()))?
        .i64(0)?;
    drop(rows);
    let lease = now_ms + ATTEMPT_LEASE_MS;
    let claimed = conn
        .execute(
            "UPDATE metrics SET current_attempt_id = ?3, lease_until_ms = ?4, next_due_at_ms = ?4, \
             last_started_at_ms = ?5 WHERE id = ?1 AND generation = ?2 AND status = 'active' \
             AND current_attempt_id IS NULL",
            params![metric.id, metric.generation, attempt, lease, now_ms],
        )
        .await?;
    if claimed == 0 {
        return Err(DbError::Internal(format!(
            "metric {} changed while its attempt was admitted",
            metric.id
        )));
    }
    Ok(attempt)
}

/// What a finished attempt or an accepted push did.
#[derive(Debug, Clone, PartialEq)]
pub struct Recorded {
    /// The metric after the reading.
    pub metric: Metric,
    pub reading: Reading,
    pub transition: Option<Transition>,
}

/// A successful reading's effect on the alert, stored. Only an active
/// metric's alert moves: one whose owner is unavailable keeps it frozen.
async fn apply_evidence_conn(
    conn: &TrackedConnection,
    metric: &mut Metric,
    reading: &Reading,
) -> DbResult<Option<Transition>> {
    let (Some(rule), Some(value)) = (metric.alert.as_ref(), reading.value) else {
        return Ok(None);
    };
    if metric.status != MetricStatus::Active || reading.status != ReadingStatus::Ok {
        return Ok(None);
    }
    let (state, transition) = step(rule, metric.alert_state, value, reading.n, reading.at_ms);
    if state != metric.alert_state {
        conn.execute(
            "UPDATE metrics SET alert_streak = ?2, alerting = ?3, alert_evidence_at_ms = ?4 \
             WHERE id = ?1",
            params![
                metric.id,
                state.streak,
                i64::from(state.alerting),
                state.evidence_at_ms
            ],
        )
        .await?;
        metric.alert_state = state;
    }
    if let Some(transition) = transition {
        conn.execute(
            "INSERT INTO metric_alert_events (metric_id, transition, reading_id, reading_at_ms, \
             recorded_at_ms, generation, alert_op, alert_threshold, alert_consecutive, alert_recipients) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                metric.id,
                transition.as_str(),
                reading.id,
                reading.at_ms,
                reading.completed_at_ms.unwrap_or(reading.recorded_at_ms),
                reading.generation,
                rule.op.as_str(),
                rule.threshold,
                rule.consecutive,
                recipients_json(Some(rule)),
            ],
        )
        .await?;
    }
    Ok(transition)
}

async fn reading_by_id_conn(conn: &TrackedConnection, id: i64) -> DbResult<Reading> {
    one(
        conn,
        &format!("SELECT {READING_COLUMNS} FROM metric_readings WHERE id = ?1"),
        vec![id.into()],
        reading_from_row,
    )
    .await?
    .ok_or_else(|| DbError::Internal(format!("metric reading {id} vanished")))
}

/// Finish an attempt once: record its value or its error, release the
/// metric, schedule its next occurrence a cadence from now (missed periods
/// are not replayed), and move the alert. `None` when the attempt is no
/// longer the metric's running one (expired, fenced by a definition change,
/// or already finished): a late result commits nothing.
pub async fn finish_attempt_conn(
    conn: &TrackedConnection,
    attempt_id: i64,
    outcome: &Result<(f64, Option<i64>), String>,
    now_ms: i64,
) -> DbResult<Option<Recorded>> {
    let Some(attempt) = one(
        conn,
        &format!("SELECT {READING_COLUMNS} FROM metric_readings WHERE id = ?1"),
        vec![attempt_id.into()],
        reading_from_row,
    )
    .await?
    else {
        return Ok(None);
    };
    let Some(mut metric) = metric_by_id_conn(conn, attempt.metric_id).await? else {
        return Ok(None);
    };
    if attempt.status != ReadingStatus::Running
        || metric.current_attempt_id != Some(attempt_id)
        || metric.generation != attempt.generation
    {
        return Ok(None);
    }
    let changed = match outcome {
        Ok((value, n)) => {
            conn.execute(
                "UPDATE metric_readings SET status = 'ok', value = ?2, n = ?3, completed_at_ms = ?4 \
                 WHERE id = ?1 AND status = 'running'",
                params![attempt_id, *value, *n, now_ms],
            )
            .await?
        }
        Err(error) => {
            conn.execute(
                "UPDATE metric_readings SET status = 'failed', error = ?2, completed_at_ms = ?3 \
                 WHERE id = ?1 AND status = 'running'",
                params![attempt_id, bounded_error(error).as_str(), now_ms],
            )
            .await?
        }
    };
    if changed == 0 {
        return Ok(None);
    }
    let next_due = now_ms + metric.cadence_seconds.unwrap_or(MIN_CADENCE_SECONDS) * 1_000;
    conn.execute(
        "UPDATE metrics SET current_attempt_id = NULL, lease_until_ms = NULL, \
         scheduled_due_at_ms = ?3, next_due_at_ms = ?3 WHERE id = ?1 AND current_attempt_id = ?2",
        params![metric.id, attempt_id, next_due],
    )
    .await?;
    metric.current_attempt_id = None;
    metric.lease_until_ms = None;
    metric.scheduled_due_at_ms = Some(next_due);
    metric.next_due_at_ms = Some(next_due);
    let reading = reading_by_id_conn(conn, attempt_id).await?;
    let transition = apply_evidence_conn(conn, &mut metric, &reading).await?;
    Ok(Some(Recorded {
        metric,
        reading,
        transition,
    }))
}

/// Running attempts whose lease has passed, oldest first.
pub const STALE_ATTEMPTS: &str = "SELECT id FROM metric_readings \
     WHERE status = 'running' AND started_at_ms <= ?1 ORDER BY started_at_ms, id LIMIT ?2";

/// Expire every attempt at or past its lease as `interrupted`, freeing its
/// metric to run a cadence from now. An unexpired attempt, which another
/// scheduler may still be evaluating, is left alone, and a result that
/// arrives after expiry is refused by [`finish_attempt_conn`].
pub async fn expire_stale_attempts_conn(conn: &TrackedConnection, now_ms: i64) -> DbResult<usize> {
    let stale = all(
        conn,
        STALE_ATTEMPTS,
        vec![(now_ms - ATTEMPT_LEASE_MS).into(), DUE_CANDIDATES.into()],
        |row| row.i64(0),
    )
    .await?;
    for attempt in &stale {
        let outcome = Err("interrupted: the attempt outlived its lease (the runner restarted or the read never returned)".to_string());
        if finish_attempt_conn(conn, *attempt, &outcome, now_ms)
            .await?
            .is_none()
        {
            // Not its metric's current attempt (already fenced); close it so
            // it stops counting as running.
            conn.execute(
                "UPDATE metric_readings SET status = 'failed', error = 'interrupted', \
                 completed_at_ms = ?2 WHERE id = ?1 AND status = 'running'",
                params![*attempt, now_ms],
            )
            .await?;
        }
    }
    Ok(stale.len())
}

/// Accepted pushes to a project's push metrics, retired ones included, since
/// `?2` by receipt time. Pinned to the source index for the same reason as
/// [`COUNT_DEFINITIONS`].
pub const PROJECT_PUSHES_SINCE: &str = "SELECT COUNT(*) FROM metrics m \
     INDEXED BY idx_metrics_project_source JOIN metric_readings r ON r.metric_id = m.id \
     WHERE m.project_id = ?1 AND m.source_kind = 'push' AND r.recorded_at_ms >= ?2 \
     AND r.status = 'ok'";
pub const METRIC_PUSHES_SINCE: &str = "SELECT COUNT(*) FROM metric_readings \
     WHERE metric_id = ?1 AND recorded_at_ms >= ?2 AND status = 'ok'";
pub const OLDEST_PUSH_SINCE: &str = "SELECT recorded_at_ms FROM metric_readings \
     WHERE metric_id = ?1 AND recorded_at_ms >= ?2 ORDER BY recorded_at_ms, id LIMIT 1";

/// One pushed reading, validated.
#[derive(Debug, Clone, PartialEq)]
pub struct Push {
    pub value: f64,
    pub n: Option<i64>,
    pub at_ms: Option<i64>,
    pub revision: Option<String>,
}

/// Accept a push to an active push metric within its budgets, or say why
/// not (and, for a budget, when to retry). Run it in the exclusive writer.
pub async fn accept_push_conn(
    conn: &TrackedConnection,
    metric: &Metric,
    push: &Push,
    now_ms: i64,
) -> DbResult<Result<Recorded, String>> {
    let since = now_ms - BUDGET_WINDOW_MS;
    let retry = |reason: String, frees: Option<i64>| {
        let after = frees
            .map(|at| ((at - now_ms).max(0) + 999) / 1_000)
            .unwrap_or(60);
        Ok(Err(format!(
            "{reason}; nothing was stored. Retry in {after} s."
        )))
    };
    let per_metric = count(
        conn,
        METRIC_PUSHES_SINCE,
        vec![metric.id.into(), since.into()],
    )
    .await?;
    if per_metric >= MAX_METRIC_PUSHES_PER_WINDOW {
        let frees = one(
            conn,
            OLDEST_PUSH_SINCE,
            vec![metric.id.into(), since.into()],
            |row| row.i64(0),
        )
        .await?
        .map(|oldest| oldest + BUDGET_WINDOW_MS);
        return retry(
            format!("{} already took {per_metric} readings in the last minute, the most one metric accepts", metric.name),
            frees,
        );
    }
    let per_project = count(
        conn,
        PROJECT_PUSHES_SINCE,
        vec![metric.project_id.clone().into(), since.into()],
    )
    .await?;
    if per_project >= MAX_PROJECT_PUSHES_PER_WINDOW {
        return retry(
            format!("this project's push metrics took {per_project} readings in the last minute, the most it accepts"),
            None,
        );
    }
    let at_ms = push.at_ms.unwrap_or(now_ms);
    let mut rows = conn
        .query(
            "INSERT INTO metric_readings (metric_id, generation, status, at_ms, recorded_at_ms, \
             value, n, revision) VALUES (?1, ?2, 'ok', ?3, ?4, ?5, ?6, ?7) RETURNING id",
            params![
                metric.id,
                metric.generation,
                at_ms,
                now_ms,
                push.value,
                push.n,
                push.revision.as_deref()
            ],
        )
        .await?;
    let id = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Internal("push insert returned no id".into()))?
        .i64(0)?;
    drop(rows);
    let reading = reading_by_id_conn(conn, id).await?;
    let mut metric = metric.clone();
    let transition = apply_evidence_conn(conn, &mut metric, &reading).await?;
    Ok(Ok(Recorded {
        metric,
        reading,
        transition,
    }))
}

/// The newest reading of any status (the latest attempt), and the newest
/// successful one, each a reverse seek on `(metric_id, at_ms, id)`.
pub const LATEST_READING: &str = "WHERE metric_id = ?1 ORDER BY at_ms DESC, id DESC LIMIT 1";
pub const LATEST_OK: &str =
    "WHERE metric_id = ?1 AND status = 'ok' ORDER BY at_ms DESC, id DESC LIMIT 1";

pub async fn latest_conn(
    conn: &TrackedConnection,
    metric_id: i64,
    ok_only: bool,
) -> DbResult<Option<Reading>> {
    let filter = if ok_only { LATEST_OK } else { LATEST_READING };
    one(
        conn,
        &format!("SELECT {READING_COLUMNS} FROM metric_readings {filter}"),
        vec![metric_id.into()],
        reading_from_row,
    )
    .await
}

/// Recent attempts for one collection page. Each branch seeks into the
/// metric/observed-time index and stops at its own limit.
pub async fn recent_for_metrics_conn(
    conn: &TrackedConnection,
    ids: &[i64],
) -> DbResult<Vec<Reading>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let selects = ids
        .iter()
        .map(|_| {
            format!(
                "SELECT * FROM (SELECT {READING_COLUMNS} FROM metric_readings {LATEST_READING_TREND})"
            )
        })
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    all(
        conn,
        &format!("{selects} ORDER BY metric_id, at_ms DESC, id DESC"),
        ids.iter().copied().map(Value::from).collect(),
        reading_from_row,
    )
    .await
}

const LATEST_READING_TREND: &str = "WHERE metric_id = ? ORDER BY at_ms DESC, id DESC LIMIT 24";

/// One page of a metric's history, newest first. `until` is exclusive and
/// `since` inclusive (observed time); `before` is the keyset cursor, the
/// `(at_ms, id)` of the last row the previous page showed. The cursor is a
/// seek, not a filter: `at_ms <= ? AND NOT (at_ms = ? AND id >= ?)`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HistoryPage {
    pub since_ms: Option<i64>,
    pub until_ms: Option<i64>,
    pub before: Option<(i64, i64)>,
    pub limit: i64,
}

impl HistoryPage {
    fn upper_bound(&self) -> Option<(i64, i64)> {
        Some(match (self.before, self.until_ms) {
            (Some((at, id)), Some(until)) if at < until => (at, id),
            (Some(_), Some(until)) | (None, Some(until)) => (until.checked_sub(1)?, i64::MAX),
            (Some((at, id)), None) => (at, id),
            (None, None) => (i64::MAX, i64::MAX),
        })
    }
}

pub const HISTORY: &str = "WHERE metric_id = ?1 AND at_ms >= ?2 AND at_ms <= ?3 \
     AND NOT (at_ms = ?3 AND id >= ?4) ORDER BY at_ms DESC, id DESC LIMIT ?5";

pub async fn history_conn(
    conn: &TrackedConnection,
    metric_id: i64,
    page: &HistoryPage,
) -> DbResult<Vec<Reading>> {
    let Some((upper, upper_id)) = page.upper_bound() else {
        return Ok(Vec::new());
    };
    all(
        conn,
        &format!("SELECT {READING_COLUMNS} FROM metric_readings {HISTORY}"),
        vec![
            metric_id.into(),
            page.since_ms.unwrap_or(i64::MIN).into(),
            upper.into(),
            upper_id.into(),
            page.limit.into(),
        ],
        reading_from_row,
    )
    .await
}

/// Retained transitions for a previously authorized metric, newest first.
/// The range and keyset cursor are over transition record time, not the
/// triggering reading's observed time.
pub async fn alert_history_conn(
    conn: &TrackedConnection,
    metric_id: i64,
    page: &HistoryPage,
) -> DbResult<Vec<AlertEvent>> {
    let Some((upper, upper_id)) = page.upper_bound() else {
        return Ok(Vec::new());
    };
    all(
        conn,
        "SELECT id, metric_id, transition, reading_id, reading_at_ms, recorded_at_ms, \
         generation, alert_op, alert_threshold, alert_consecutive, alert_recipients \
         FROM metric_alert_events WHERE metric_id = ?1 \
         AND recorded_at_ms >= ?2 AND recorded_at_ms <= ?3 \
         AND NOT (recorded_at_ms = ?3 AND id >= ?4) \
         ORDER BY recorded_at_ms DESC, id DESC LIMIT ?5",
        vec![
            metric_id.into(),
            page.since_ms.unwrap_or(i64::MIN).into(),
            upper.into(),
            upper_id.into(),
            page.limit.clamp(0, 201).into(),
        ],
        |row| {
            Ok(AlertEvent {
                id: row.i64(0)?,
                metric_id: row.i64(1)?,
                transition: Transition::parse(&row.text(2)?)?,
                reading_id: row.i64(3)?,
                reading_at_ms: row.i64(4)?,
                recorded_at_ms: row.i64(5)?,
                generation: row.i64(6)?,
                rule: AlertRule {
                    op: AlertOp::parse(&row.text(7)?)?,
                    threshold: row.f64(8)?,
                    consecutive: row.i64(9)?,
                    recipients: parse_recipients(row, 10)?,
                },
            })
        },
    )
    .await
}

/// What a span of a metric's finished readings holds, as a success criterion
/// judges it (cairn/8651). Evidence is an `ok` reading resting on enough
/// events: `n` unknown, or at least `max(1, min_n)`, so `n = 0` is never
/// evidence. The generations span every finished reading, failed ones too,
/// so a definition changed mid-window is seen.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct WindowAggregate {
    pub evidence: i64,
    /// The mean of the evidence readings' values; `None` with no evidence.
    pub mean: Option<f64>,
    pub failed: i64,
    pub min_generation: Option<i64>,
    pub max_generation: Option<i64>,
}

/// The aggregate over the finished readings observed in `[?2, ?3)`, evidence
/// resting on at least `?4` events: one range seek on `(metric_id, at_ms, id)`.
pub const WINDOW_AGGREGATE: &str = "SELECT \
     COALESCE(SUM(CASE WHEN status = 'ok' AND (n IS NULL OR n >= ?4) THEN 1 ELSE 0 END), 0), \
     AVG(CASE WHEN status = 'ok' AND (n IS NULL OR n >= ?4) THEN value END), \
     COALESCE(SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END), 0), \
     MIN(generation), MAX(generation) FROM metric_readings \
     WHERE metric_id = ?1 AND at_ms >= ?2 AND at_ms < ?3 AND status <> 'running'";
/// The same aggregate over the finished readings recorded at revision `?2`,
/// evidence resting on at least `?3` events: one seek on
/// `(metric_id, revision, at_ms, id)`.
pub const REVISION_AGGREGATE: &str = "SELECT \
     COALESCE(SUM(CASE WHEN status = 'ok' AND (n IS NULL OR n >= ?3) THEN 1 ELSE 0 END), 0), \
     AVG(CASE WHEN status = 'ok' AND (n IS NULL OR n >= ?3) THEN value END), \
     COALESCE(SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END), 0), \
     MIN(generation), MAX(generation) FROM metric_readings \
     WHERE metric_id = ?1 AND revision = ?2 AND status <> 'running'";

fn aggregate_from_row(row: &Row) -> DbResult<WindowAggregate> {
    Ok(WindowAggregate {
        evidence: row.i64(0)?,
        mean: row.opt_f64(1)?,
        failed: row.i64(2)?,
        min_generation: row.opt_i64(3)?,
        max_generation: row.opt_i64(4)?,
    })
}

/// The evidence floor a criterion's `min_n` sets.
fn evidence_floor(min_n: Option<i64>) -> i64 {
    min_n.unwrap_or(1).max(1)
}

pub async fn window_conn(
    conn: &TrackedConnection,
    metric_id: i64,
    from_ms: i64,
    to_ms: i64,
    min_n: Option<i64>,
) -> DbResult<WindowAggregate> {
    let binds = vec![
        metric_id.into(),
        from_ms.into(),
        to_ms.into(),
        evidence_floor(min_n).into(),
    ];
    Ok(one(conn, WINDOW_AGGREGATE, binds, aggregate_from_row)
        .await?
        .unwrap_or_default())
}

pub async fn at_revision_conn(
    conn: &TrackedConnection,
    metric_id: i64,
    revision: &str,
    min_n: Option<i64>,
) -> DbResult<WindowAggregate> {
    let binds = vec![
        metric_id.into(),
        revision.into(),
        evidence_floor(min_n).into(),
    ];
    Ok(one(conn, REVISION_AGGREGATE, binds, aggregate_from_row)
        .await?
        .unwrap_or_default())
}

/// A project's metrics by name, optionally one owner's, after a name cursor.
pub async fn list_conn(
    conn: &TrackedConnection,
    project_id: &str,
    owner_thread_id: Option<&str>,
    after_name: Option<&str>,
    limit: i64,
) -> DbResult<Vec<Metric>> {
    let after = after_name.unwrap_or("").to_string();
    match owner_thread_id {
        Some(owner) => {
            all(
                conn,
                &format!(
                    "SELECT {METRIC_COLUMNS} FROM metrics WHERE project_id = ?1 \
                     AND owner_thread_id = ?2 AND name > ?3 ORDER BY name LIMIT ?4"
                ),
                vec![project_id.into(), owner.into(), after.into(), limit.into()],
                metric_from_row,
            )
            .await
        }
        None => {
            all(
                conn,
                &format!(
                    "SELECT {METRIC_COLUMNS} FROM metrics WHERE project_id = ?1 AND name > ?2 \
                     ORDER BY name LIMIT ?3"
                ),
                vec![project_id.into(), after.into(), limit.into()],
                metric_from_row,
            )
            .await
        }
    }
}

/// Every metric whose validation waits on its issue's deployment.
pub async fn validation_pending_conn(conn: &TrackedConnection) -> DbResult<Vec<Metric>> {
    all(
        conn,
        &format!(
            "SELECT {METRIC_COLUMNS} FROM metrics WHERE validation = 'pending' \
             AND status <> 'retired' ORDER BY id"
        ),
        Vec::new(),
        metric_from_row,
    )
    .await
}

/// Settle a pending validation at the boot whose build contains its issue:
/// with no `error` the metric is `validated` and due at once; otherwise it is
/// `failed` with the error and stays unscheduled until a patch corrects it.
/// The metric as it was, or `None` when the row moved on meanwhile (a new
/// generation, or no longer pending), which settles nothing.
pub async fn settle_validation_conn(
    conn: &TrackedConnection,
    id: i64,
    generation: i64,
    error: Option<&str>,
    now_ms: i64,
) -> DbResult<Option<Metric>> {
    let Some(metric) = metric_by_id_conn(conn, id).await? else {
        return Ok(None);
    };
    if metric.generation != generation || metric.validation != Validation::Pending {
        return Ok(None);
    }
    match error {
        None => {
            conn.execute(
                "UPDATE metrics SET validation = 'validated', validation_error = NULL, \
                 scheduled_due_at_ms = ?2, next_due_at_ms = ?2 WHERE id = ?1",
                params![id, now_ms],
            )
            .await?
        }
        Some(error) => {
            conn.execute(
                "UPDATE metrics SET validation = 'failed', validation_error = ?2, \
                 scheduled_due_at_ms = NULL, next_due_at_ms = NULL WHERE id = ?1",
                params![id, bounded_error(error).as_str()],
            )
            .await?
        }
    };
    Ok(Some(metric))
}

#[cfg(test)]
mod tests;
