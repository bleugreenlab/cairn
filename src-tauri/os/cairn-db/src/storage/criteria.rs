//! An issue's success criteria (cairn/8651, tenet 1509 step 2): the
//! `issue_criteria` rows and the statements every caller reaches them through.
//! cairn-core `issues::criteria` files, freezes, starts, judges and delivers on
//! top of this; `docs/metrics.md`, "Success criteria", is the design.
//!
//! Every write that moves a criterion's state names the states it moves from,
//! so a retried pass, a second scheduler or a racing resolution changes
//! nothing: the row moves once. Every statement over the waiting and due sets
//! spells the partial index's state predicate literally, so the index is
//! chosen; the plan tests pin that.

use super::metrics::{AlertOp, WindowAggregate};
use super::{DbError, DbResult, RowExt, TrackedConnection};
use crate::turso::{params, Row, Value};

/// The shortest and longest `within` a criterion may name. The longest is the
/// one-shot measure's own ceiling, and keeps a baseline window plus a judged
/// window inside the 365 days readings are kept.
pub const MIN_WITHIN_SECONDS: i64 = 3_600;
pub const MAX_WITHIN_SECONDS: i64 = 180 * 86_400;
/// How long a start waiting on a runner boot, or on a `liveAt` that could not
/// be read, waits before the criterion answers not enough data.
pub const START_BOUND_MS: i64 = 30 * 86_400_000;
/// Room past a window's end for a read already in flight to land.
pub const JUDGE_GRACE_MS: i64 = 120_000;
/// Due criteria one scheduler pass takes.
pub const DUE_CANDIDATES: i64 = 32;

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

text_enum!(CriterionState {
    PendingBaseline => "pending_baseline",
    Open => "open",
    AwaitingStart => "awaiting_start",
    Judging => "judging",
    Met => "met",
    Missed => "missed",
    Insufficient => "insufficient",
    Dropped => "dropped",
    Withdrawn => "withdrawn",
});
text_enum!(Starts { Live => "live", Merge => "merge", Revision => "revision" });
text_enum!(StartKind { Merge => "merge", RunnerBoot => "runner_boot", Revision => "revision" });

impl CriterionState {
    /// Before the merge: the prediction may still be edited or withdrawn.
    pub fn is_editable(self) -> bool {
        matches!(self, Self::PendingBaseline | Self::Open)
    }

    /// A verdict, a drop or a withdrawal: nothing moves it again.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Met | Self::Missed | Self::Insufficient | Self::Dropped | Self::Withdrawn
        )
    }

    /// Judged: met, missed, or not enough data.
    pub fn is_answered(self) -> bool {
        matches!(self, Self::Met | Self::Missed | Self::Insufficient)
    }
}

/// What a criterion predicts, as filed or edited.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CriterionSpec {
    pub comparison: AlertOp,
    pub threshold: f64,
    pub within_seconds: i64,
    pub starts: Starts,
    pub min_n: Option<i64>,
    pub confidence: Option<f64>,
}

/// The evidence a criterion's metric held before the change.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Baseline {
    pub from_ms: i64,
    pub to_ms: i64,
    /// The mean of the evidence readings; `None` when there were none.
    pub value: Option<f64>,
    pub readings: i64,
    pub failed: i64,
    pub at_ms: i64,
}

impl Baseline {
    pub fn of(window: &WindowAggregate, from_ms: i64, to_ms: i64, at_ms: i64) -> Self {
        Self {
            from_ms,
            to_ms,
            value: window.mean,
            readings: window.evidence,
            failed: window.failed,
            at_ms,
        }
    }
}

/// What the merge fixed about a criterion.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Freeze {
    pub frozen_at_ms: i64,
    pub merge_commit: Option<String>,
    pub base_commit: Option<String>,
    pub live_at_raw: Option<String>,
    pub start_kind: Option<StartKind>,
    pub recipe: Option<String>,
    pub model: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Criterion {
    pub id: i64,
    pub project_id: String,
    pub issue_id: String,
    pub metric_name: String,
    pub metric_id: Option<i64>,
    pub recipient_thread_id: Option<String>,
    pub created_by: String,
    pub filed_recipe: Option<String>,
    pub filed_model: Option<String>,
    pub filed_effort: Option<String>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub edit_count: i64,
    pub spec: CriterionSpec,
    pub first_comparison: AlertOp,
    pub first_threshold: f64,
    pub first_within_seconds: i64,
    pub state: CriterionState,
    pub reason: Option<String>,
    pub baseline: Option<Baseline>,
    pub freeze: Option<Freeze>,
    pub start_at_ms: Option<i64>,
    pub deadline_at_ms: Option<i64>,
    pub metric_generation: Option<i64>,
    pub judged_value: Option<f64>,
    pub judged_readings: Option<i64>,
    pub judged_failed: Option<i64>,
    pub verdict_at_ms: Option<i64>,
}

impl Criterion {
    /// Whether the prediction differs from what was first filed.
    pub fn moved_since_filing(&self) -> bool {
        self.spec.comparison != self.first_comparison
            || self.spec.threshold != self.first_threshold
            || self.spec.within_seconds != self.first_within_seconds
    }
}

pub const CRITERION_COLUMNS: &str = "id, project_id, issue_id, metric_name, metric_id, \
     recipient_thread_id, created_by, filed_recipe, filed_model, filed_effort, created_at_ms, \
     updated_at_ms, edit_count, comparison, threshold, within_seconds, starts, min_n, confidence, \
     first_comparison, first_threshold, first_within_seconds, state, reason, baseline_from_ms, \
     baseline_to_ms, baseline_value, baseline_readings, baseline_failed, baseline_at_ms, \
     frozen_at_ms, merge_commit, base_commit, live_at_raw, start_kind, recipe, model, \
     start_at_ms, deadline_at_ms, metric_generation, judged_value, judged_readings, \
     judged_failed, verdict_at_ms";

pub fn criterion_from_row(row: &Row) -> DbResult<Criterion> {
    let baseline = match row.opt_i64(29)? {
        None => None,
        Some(at_ms) => Some(Baseline {
            from_ms: row.i64(24)?,
            to_ms: row.i64(25)?,
            value: row.opt_f64(26)?,
            readings: row.i64(27)?,
            failed: row.i64(28)?,
            at_ms,
        }),
    };
    let freeze = match row.opt_i64(30)? {
        None => None,
        Some(frozen_at_ms) => Some(Freeze {
            frozen_at_ms,
            merge_commit: row.opt_text(31)?,
            base_commit: row.opt_text(32)?,
            live_at_raw: row.opt_text(33)?,
            start_kind: row
                .opt_text(34)?
                .map(|kind| StartKind::parse(&kind))
                .transpose()?,
            recipe: row.opt_text(35)?,
            model: row.opt_text(36)?,
        }),
    };
    Ok(Criterion {
        id: row.i64(0)?,
        project_id: row.text(1)?,
        issue_id: row.text(2)?,
        metric_name: row.text(3)?,
        metric_id: row.opt_i64(4)?,
        recipient_thread_id: row.opt_text(5)?,
        created_by: row.text(6)?,
        filed_recipe: row.opt_text(7)?,
        filed_model: row.opt_text(8)?,
        filed_effort: row.opt_text(9)?,
        created_at_ms: row.i64(10)?,
        updated_at_ms: row.i64(11)?,
        edit_count: row.i64(12)?,
        spec: CriterionSpec {
            comparison: AlertOp::parse(&row.text(13)?)?,
            threshold: row.f64(14)?,
            within_seconds: row.i64(15)?,
            starts: Starts::parse(&row.text(16)?)?,
            min_n: row.opt_i64(17)?,
            confidence: row.opt_f64(18)?,
        },
        first_comparison: AlertOp::parse(&row.text(19)?)?,
        first_threshold: row.f64(20)?,
        first_within_seconds: row.i64(21)?,
        state: CriterionState::parse(&row.text(22)?)?,
        reason: row.opt_text(23)?,
        baseline,
        freeze,
        start_at_ms: row.opt_i64(37)?,
        deadline_at_ms: row.opt_i64(38)?,
        metric_generation: row.opt_i64(39)?,
        judged_value: row.opt_f64(40)?,
        judged_readings: row.opt_i64(41)?,
        judged_failed: row.opt_i64(42)?,
        verdict_at_ms: row.opt_i64(43)?,
    })
}

async fn all(
    conn: &TrackedConnection,
    filter: &str,
    binds: Vec<Value>,
) -> DbResult<Vec<Criterion>> {
    let mut rows = conn
        .query(
            &format!("SELECT {CRITERION_COLUMNS} FROM issue_criteria {filter}"),
            binds,
        )
        .await?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().await? {
        out.push(criterion_from_row(&row)?);
    }
    Ok(out)
}

/// An issue's criteria that are not withdrawn, by metric name: a walk of
/// `(issue_id, metric_name)`.
pub const ISSUE_CRITERIA: &str =
    "WHERE issue_id = ?1 AND state <> 'withdrawn' ORDER BY metric_name";
/// The one live criterion an issue holds on a metric.
pub const ISSUE_METRIC: &str = "WHERE issue_id = ?1 AND metric_name = ?2 AND state <> 'withdrawn'";
/// Criteria the scheduler owes a pass, earliest deadline first.
pub const DUE: &str = "WHERE state IN ('awaiting_start','judging') AND deadline_at_ms <= ?1 \
     ORDER BY deadline_at_ms, id LIMIT ?2";
/// The earliest deadline of any criterion waiting to start or being judged.
pub const NEXT_DUE: &str = "SELECT deadline_at_ms FROM issue_criteria \
     WHERE state IN ('awaiting_start','judging') AND deadline_at_ms IS NOT NULL \
     ORDER BY deadline_at_ms, id LIMIT 1";
/// A project's criteria on one metric that a landed reading may move: a
/// pending baseline, or a start waiting on revision readings.
pub const WAITING: &str = "WHERE project_id = ?1 AND metric_name = ?2 \
     AND (state IN ('pending_baseline','awaiting_start') OR (state = 'judging' AND baseline_at_ms IS NULL)) ORDER BY id";
/// Frozen criteria whose start the merge left for the scheduler to resolve
/// (the base commit, the `liveAt` there, the boot): no start kind yet and no
/// `liveAt` recorded. Neither is set by the merge, so the store is never read
/// inside the write that settles it.
pub const PENDING_START: &str = "WHERE state IN ('awaiting_start','judging') \
     AND deadline_at_ms IS NOT NULL AND state = 'awaiting_start' \
     AND start_kind IS NULL AND live_at_raw IS NULL ORDER BY deadline_at_ms, id";
/// Criteria waiting on a runner boot that contains their merge.
pub const AWAITING_BOOT: &str = "WHERE state IN ('awaiting_start','judging') \
     AND deadline_at_ms IS NOT NULL AND state = 'awaiting_start' \
     AND start_kind = 'runner_boot' ORDER BY deadline_at_ms, id";

pub async fn issue_criteria_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<Vec<Criterion>> {
    all(conn, ISSUE_CRITERIA, vec![issue_id.into()]).await
}

/// Criteria shown on an issue, including withdrawals Cairn made with a reason.
pub async fn issue_criteria_for_display_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<Vec<Criterion>> {
    all(
        conn,
        "WHERE issue_id = ?1 AND (state <> 'withdrawn' OR reason <> 'withdrawn before merge')
         ORDER BY metric_name, id",
        vec![issue_id.into()],
    )
    .await
}

/// A stored criterion and the issue that filed it.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricCriterion {
    pub criterion: Criterion,
    pub issue_number: i64,
    pub issue_title: String,
}

/// One page of a project's predictions for a metric, newest filings first.
/// Use the last returned `(created_at_ms, id)` as the exclusive next cursor.
/// Names, not metric IDs, also find predictions awaiting their first reading.
pub async fn metric_criteria_conn(
    conn: &TrackedConnection,
    project_id: &str,
    metric_name: &str,
    before: Option<(i64, i64)>,
    limit: i64,
) -> DbResult<Vec<MetricCriterion>> {
    if limit <= 0 {
        return Ok(Vec::new());
    }
    let (before_ms, before_id) = before.map_or((None, None), |(ms, id)| (Some(ms), Some(id)));
    let mut rows = conn
        .query(
            &format!(
                "SELECT {CRITERION_COLUMNS}, issue_number, issue_title FROM issue_criteria
                 JOIN (SELECT id AS linked_id, project_id AS linked_project,
                              number AS issue_number, title AS issue_title FROM issues)
                   ON linked_id = issue_id AND linked_project = project_id
                 WHERE project_id = ?1 AND metric_name = ?2
                   AND (?3 IS NULL OR created_at_ms < ?3 OR (created_at_ms = ?3 AND id < ?4))
                 ORDER BY created_at_ms DESC, id DESC LIMIT ?5"
            ),
            params![project_id, metric_name, before_ms, before_id, limit],
        )
        .await?;
    let mut page = Vec::new();
    while let Some(row) = rows.next().await? {
        page.push(MetricCriterion {
            criterion: criterion_from_row(&row)?,
            issue_number: row.i64(44)?,
            issue_title: row.text(45)?,
        });
    }
    Ok(page)
}

pub async fn issue_metric_conn(
    conn: &TrackedConnection,
    issue_id: &str,
    metric_name: &str,
) -> DbResult<Option<Criterion>> {
    Ok(all(
        conn,
        ISSUE_METRIC,
        vec![issue_id.into(), metric_name.into()],
    )
    .await?
    .into_iter()
    .next())
}

pub async fn criterion_conn(conn: &TrackedConnection, id: i64) -> DbResult<Option<Criterion>> {
    Ok(all(conn, "WHERE id = ?1", vec![id.into()])
        .await?
        .into_iter()
        .next())
}

pub async fn due_conn(conn: &TrackedConnection, now_ms: i64) -> DbResult<Vec<Criterion>> {
    all(conn, DUE, vec![now_ms.into(), DUE_CANDIDATES.into()]).await
}

pub async fn waiting_conn(
    conn: &TrackedConnection,
    project_id: &str,
    metric_name: &str,
) -> DbResult<Vec<Criterion>> {
    all(conn, WAITING, vec![project_id.into(), metric_name.into()]).await
}

pub async fn awaiting_boot_conn(conn: &TrackedConnection) -> DbResult<Vec<Criterion>> {
    all(conn, AWAITING_BOOT, Vec::new()).await
}

pub async fn pending_start_conn(conn: &TrackedConnection) -> DbResult<Vec<Criterion>> {
    all(conn, PENDING_START, Vec::new()).await
}

/// What resolving a pending start writes.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedStart {
    pub base_commit: Option<String>,
    /// Set (with `start_kind` left `None`) when `liveAt` could not be read,
    /// which takes the row out of the pending set while it waits out its bound.
    pub live_at_raw: Option<String>,
    pub start_kind: Option<StartKind>,
    pub state: CriterionState,
    pub reason: Option<String>,
    pub start_at_ms: Option<i64>,
    /// `None` keeps the bound the merge set.
    pub deadline_at_ms: Option<i64>,
    pub metric_generation: Option<i64>,
}

/// Resolve a pending start once. `false` when another pass resolved it, or
/// it answered, first.
pub async fn resolve_start_conn(
    conn: &TrackedConnection,
    id: i64,
    resolved: &ResolvedStart,
    now_ms: i64,
) -> DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE issue_criteria SET base_commit = ?2, live_at_raw = ?3, start_kind = ?4, \
             state = ?5, reason = ?6, start_at_ms = ?7, \
             deadline_at_ms = COALESCE(?8, deadline_at_ms), metric_generation = ?9, \
             updated_at_ms = ?10 WHERE id = ?1 AND state = 'awaiting_start' \
             AND start_kind IS NULL AND live_at_raw IS NULL",
            vec![
                id.into(),
                opt_text(resolved.base_commit.as_deref()),
                opt_text(resolved.live_at_raw.as_deref()),
                opt_text(resolved.start_kind.map(StartKind::as_str)),
                resolved.state.as_str().into(),
                opt_text(resolved.reason.as_deref()),
                resolved.start_at_ms.map_or(Value::Null, Value::Integer),
                resolved.deadline_at_ms.map_or(Value::Null, Value::Integer),
                resolved
                    .metric_generation
                    .map_or(Value::Null, Value::Integer),
                now_ms.into(),
            ],
        )
        .await?;
    Ok(changed > 0)
}

/// A criterion to insert, validated.
#[derive(Debug, Clone, PartialEq)]
pub struct NewCriterion {
    pub project_id: String,
    pub issue_id: String,
    pub metric_name: String,
    pub metric_id: Option<i64>,
    pub recipient_thread_id: Option<String>,
    pub created_by: String,
    pub filed_recipe: Option<String>,
    pub filed_model: Option<String>,
    pub filed_effort: Option<String>,
    pub spec: CriterionSpec,
    pub state: CriterionState,
    pub reason: Option<String>,
    pub baseline: Option<Baseline>,
}

fn baseline_params(baseline: Option<&Baseline>) -> [Value; 6] {
    match baseline {
        None => std::array::from_fn(|_| Value::Null),
        Some(b) => [
            b.from_ms.into(),
            b.to_ms.into(),
            b.value.map_or(Value::Null, Value::Real),
            b.readings.into(),
            b.failed.into(),
            b.at_ms.into(),
        ],
    }
}

pub async fn insert_conn(
    conn: &TrackedConnection,
    new: &NewCriterion,
    now_ms: i64,
) -> DbResult<i64> {
    let spec = &new.spec;
    let mut binds: Vec<Value> = vec![
        new.project_id.as_str().into(),
        new.issue_id.as_str().into(),
        new.metric_name.as_str().into(),
        new.metric_id.map_or(Value::Null, Value::Integer),
        opt_text(new.recipient_thread_id.as_deref()),
        new.created_by.as_str().into(),
        opt_text(new.filed_recipe.as_deref()),
        opt_text(new.filed_model.as_deref()),
        opt_text(new.filed_effort.as_deref()),
        now_ms.into(),
        spec.comparison.as_str().into(),
        Value::Real(spec.threshold),
        spec.within_seconds.into(),
        spec.starts.as_str().into(),
        spec.min_n.map_or(Value::Null, Value::Integer),
        spec.confidence.map_or(Value::Null, Value::Real),
        new.state.as_str().into(),
        opt_text(new.reason.as_deref()),
    ];
    binds.extend(baseline_params(new.baseline.as_ref()));
    let mut rows = conn
        .query(
            "INSERT INTO issue_criteria (project_id, issue_id, metric_name, metric_id, \
             recipient_thread_id, created_by, filed_recipe, filed_model, filed_effort, \
             created_at_ms, updated_at_ms, comparison, threshold, within_seconds, starts, min_n, \
             confidence, first_comparison, first_threshold, first_within_seconds, state, reason, \
             baseline_from_ms, baseline_to_ms, baseline_value, baseline_readings, baseline_failed, \
             baseline_at_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?10, ?11, ?12, ?13, \
             ?14, ?15, ?16, ?11, ?12, ?13, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24) RETURNING id",
            binds,
        )
        .await?;
    rows.next()
        .await?
        .ok_or_else(|| DbError::Internal("criterion insert returned no id".into()))?
        .i64(0)
}

fn opt_text(text: Option<&str>) -> Value {
    text.map_or(Value::Null, Value::from)
}

/// Write an edit made before the merge: the prediction, the metric it now
/// resolves to, and the baseline the edit kept or re-captured. Counts the
/// edit. `false` when the criterion was frozen, dropped or withdrawn first.
pub async fn save_edit_conn(
    conn: &TrackedConnection,
    criterion: &Criterion,
    now_ms: i64,
) -> DbResult<bool> {
    let spec = &criterion.spec;
    let mut binds: Vec<Value> = vec![
        criterion.id.into(),
        criterion.metric_name.as_str().into(),
        criterion.metric_id.map_or(Value::Null, Value::Integer),
        spec.comparison.as_str().into(),
        Value::Real(spec.threshold),
        spec.within_seconds.into(),
        spec.starts.as_str().into(),
        spec.min_n.map_or(Value::Null, Value::Integer),
        spec.confidence.map_or(Value::Null, Value::Real),
        criterion.state.as_str().into(),
        opt_text(criterion.reason.as_deref()),
        now_ms.into(),
    ];
    binds.extend(baseline_params(criterion.baseline.as_ref()));
    let changed = conn
        .execute(
            "UPDATE issue_criteria SET metric_name = ?2, metric_id = ?3, comparison = ?4, \
             threshold = ?5, within_seconds = ?6, starts = ?7, min_n = ?8, confidence = ?9, \
             state = ?10, reason = ?11, updated_at_ms = ?12, edit_count = edit_count + 1, \
             baseline_from_ms = ?13, baseline_to_ms = ?14, baseline_value = ?15, \
             baseline_readings = ?16, baseline_failed = ?17, baseline_at_ms = ?18 \
             WHERE id = ?1 AND state IN ('pending_baseline','open')",
            binds,
        )
        .await?;
    Ok(changed > 0)
}

/// Withdraw a criterion before the merge; the row is kept.
pub async fn withdraw_conn(
    conn: &TrackedConnection,
    id: i64,
    reason: &str,
    now_ms: i64,
) -> DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE issue_criteria SET state = 'withdrawn', reason = ?2, updated_at_ms = ?3, \
             verdict_at_ms = ?3 WHERE id = ?1 AND state IN ('pending_baseline','open')",
            params![id, reason, now_ms],
        )
        .await?;
    Ok(changed > 0)
}

/// Withdraw every unanswered prediction whose metric can never deploy.
pub async fn withdraw_for_metric_conn(
    conn: &TrackedConnection,
    project_id: &str,
    metric_name: &str,
    reason: &str,
    now_ms: i64,
) -> DbResult<()> {
    conn.execute(
        "UPDATE issue_criteria SET state = 'withdrawn', reason = ?3,
         updated_at_ms = ?4, verdict_at_ms = ?4
         WHERE project_id = ?1 AND metric_name = ?2 AND
           (state IN ('pending_baseline','open','awaiting_start','judging')
            OR (state = 'dropped' AND reason IN ('issue closed without merging','resolved done without a merge')))",
        params![project_id, metric_name, reason, now_ms],
    ).await?;
    Ok(())
}

/// Record the first evidence baseline without changing a frozen criterion's state.
pub async fn capture_baseline_conn(
    conn: &TrackedConnection,
    id: i64,
    metric_id: i64,
    baseline: &Baseline,
) -> DbResult<bool> {
    let mut binds: Vec<Value> = vec![id.into(), metric_id.into()];
    binds.extend(baseline_params(Some(baseline)));
    let changed = conn
        .execute(
            "UPDATE issue_criteria SET \
             state = CASE WHEN state = 'pending_baseline' THEN 'open' ELSE state END, \
             reason = CASE WHEN state = 'pending_baseline' THEN NULL ELSE reason END, metric_id = ?2, \
             baseline_from_ms = ?3, baseline_to_ms = ?4, baseline_value = ?5, \
             baseline_readings = ?6, baseline_failed = ?7, baseline_at_ms = ?8 \
             WHERE id = ?1 AND (state = 'pending_baseline' OR (metric_id = ?2 \
             AND state IN ('awaiting_start','judging') AND baseline_at_ms IS NULL))",
            binds,
        )
        .await?;
    Ok(changed > 0)
}

/// What a freeze writes besides the [`Freeze`] itself.
#[derive(Debug, Clone, PartialEq)]
pub struct Frozen {
    pub freeze: Freeze,
    pub state: CriterionState,
    pub reason: Option<String>,
    pub metric_id: Option<i64>,
    /// Recorded when the metric exists but never read before the merge.
    pub baseline: Option<Baseline>,
    pub start_at_ms: Option<i64>,
    pub deadline_at_ms: Option<i64>,
    pub metric_generation: Option<i64>,
}

/// Freeze a criterion at its issue's merge. `false` when it was no longer
/// editable (already frozen, dropped or withdrawn).
pub async fn freeze_conn(conn: &TrackedConnection, id: i64, frozen: &Frozen) -> DbResult<bool> {
    let f = &frozen.freeze;
    let mut binds: Vec<Value> = vec![
        id.into(),
        frozen.state.as_str().into(),
        opt_text(frozen.reason.as_deref()),
        f.frozen_at_ms.into(),
        opt_text(f.merge_commit.as_deref()),
        opt_text(f.base_commit.as_deref()),
        opt_text(f.live_at_raw.as_deref()),
        opt_text(f.start_kind.map(StartKind::as_str)),
        opt_text(f.recipe.as_deref()),
        opt_text(f.model.as_deref()),
        frozen.start_at_ms.map_or(Value::Null, Value::Integer),
        frozen.deadline_at_ms.map_or(Value::Null, Value::Integer),
        frozen.metric_generation.map_or(Value::Null, Value::Integer),
        frozen.metric_id.map_or(Value::Null, Value::Integer),
    ];
    binds.extend(baseline_params(frozen.baseline.as_ref()));
    let changed = conn
        .execute(
            "UPDATE issue_criteria SET state = ?2, reason = ?3, frozen_at_ms = ?4, \
             updated_at_ms = ?4, merge_commit = ?5, base_commit = ?6, live_at_raw = ?7, \
             start_kind = ?8, recipe = ?9, model = ?10, start_at_ms = ?11, deadline_at_ms = ?12, \
             metric_generation = ?13, metric_id = COALESCE(?14, metric_id), \
             baseline_from_ms = COALESCE(baseline_from_ms, ?15), \
             baseline_to_ms = COALESCE(baseline_to_ms, ?16), \
             baseline_value = CASE WHEN baseline_at_ms IS NULL THEN ?17 ELSE baseline_value END, \
             baseline_readings = COALESCE(baseline_readings, ?18), \
             baseline_failed = COALESCE(baseline_failed, ?19), \
             baseline_at_ms = COALESCE(baseline_at_ms, ?20) \
             WHERE id = ?1 AND state IN ('pending_baseline','open')",
            binds,
        )
        .await?;
    Ok(changed > 0)
}

/// Drop every criterion of `issue_id` that has not answered: the issue was
/// resolved without the merge its prediction waited on. Returns the ids.
pub async fn drop_unanswered_conn(
    conn: &TrackedConnection,
    issue_id: &str,
    reason: &str,
    now_ms: i64,
) -> DbResult<Vec<i64>> {
    let mut rows = conn
        .query(
            "UPDATE issue_criteria SET state = 'dropped', reason = ?2, updated_at_ms = ?3, \
             verdict_at_ms = ?3 WHERE issue_id = ?1 \
             AND state IN ('pending_baseline','open','awaiting_start','judging') RETURNING id",
            params![issue_id, reason, now_ms],
        )
        .await?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next().await? {
        ids.push(row.i64(0)?);
    }
    Ok(ids)
}

/// Start a waiting criterion's clock. `false` when it had already started or
/// answered.
pub async fn start_conn(
    conn: &TrackedConnection,
    id: i64,
    start_at_ms: i64,
    deadline_at_ms: i64,
    metric_generation: Option<i64>,
    now_ms: i64,
) -> DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE issue_criteria SET state = 'judging', reason = NULL, start_at_ms = ?2, \
             deadline_at_ms = ?3, metric_generation = ?4, updated_at_ms = ?5 \
             WHERE id = ?1 AND state = 'awaiting_start'",
            params![id, start_at_ms, deadline_at_ms, metric_generation, now_ms],
        )
        .await?;
    Ok(changed > 0)
}

/// Say what a waiting start is waiting on.
pub async fn set_waiting_reason_conn(
    conn: &TrackedConnection,
    id: i64,
    reason: &str,
) -> DbResult<()> {
    conn.execute(
        "UPDATE issue_criteria SET reason = ?2 WHERE id = ?1 AND state = 'awaiting_start'",
        params![id, reason],
    )
    .await?;
    Ok(())
}

/// A judgment to record.
#[derive(Debug, Clone, PartialEq)]
pub struct Verdict {
    pub state: CriterionState,
    pub judged: Option<WindowAggregate>,
    pub reason: Option<String>,
    /// A revision criterion's baseline, read at judgment from the base commit.
    pub baseline: Option<Baseline>,
    pub at_ms: i64,
}

/// Record a verdict once. `false` when another pass answered first.
pub async fn verdict_conn(conn: &TrackedConnection, id: i64, verdict: &Verdict) -> DbResult<bool> {
    debug_assert!(verdict.state.is_answered());
    let judged = verdict.judged.as_ref();
    let mut binds: Vec<Value> = vec![
        id.into(),
        verdict.state.as_str().into(),
        opt_text(verdict.reason.as_deref()),
        judged
            .and_then(|window| window.mean)
            .map_or(Value::Null, Value::Real),
        judged.map_or(Value::Null, |window| window.evidence.into()),
        judged.map_or(Value::Null, |window| window.failed.into()),
        verdict.at_ms.into(),
    ];
    binds.extend(baseline_params(verdict.baseline.as_ref()));
    let changed = conn
        .execute(
            "UPDATE issue_criteria SET state = ?2, reason = ?3, judged_value = ?4, \
             judged_readings = ?5, judged_failed = ?6, verdict_at_ms = ?7, updated_at_ms = ?7, \
             baseline_from_ms = COALESCE(?8, baseline_from_ms), \
             baseline_to_ms = COALESCE(?9, baseline_to_ms), \
             baseline_value = CASE WHEN ?13 IS NULL THEN baseline_value ELSE ?10 END, \
             baseline_readings = COALESCE(?11, baseline_readings), \
             baseline_failed = COALESCE(?12, baseline_failed), \
             baseline_at_ms = COALESCE(?13, baseline_at_ms) \
             WHERE id = ?1 AND state IN ('awaiting_start','judging')",
            binds,
        )
        .await?;
    Ok(changed > 0)
}

/// Drop one criterion that has not answered, with why.
pub async fn drop_conn(
    conn: &TrackedConnection,
    id: i64,
    reason: &str,
    now_ms: i64,
) -> DbResult<bool> {
    let changed = conn
        .execute(
            "UPDATE issue_criteria SET state = 'dropped', reason = ?2, updated_at_ms = ?3, \
             verdict_at_ms = ?3 WHERE id = ?1 \
             AND state IN ('pending_baseline','open','awaiting_start','judging')",
            params![id, reason, now_ms],
        )
        .await?;
    Ok(changed > 0)
}

#[cfg(test)]
mod tests;
