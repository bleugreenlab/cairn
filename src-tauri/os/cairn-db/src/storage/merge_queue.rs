//! The merge queue's durable state: checked-in exact heads, the candidate
//! batches built from them, the check lanes each batch sealed, and the events
//! and follow-up effects every transition owes (docs/checks.md, "Merge
//! queue").
//!
//! Every write is one short transaction over this database alone; nothing here
//! waits on the fleet, a store or the forge. A write that can be refused reads
//! what it depends on before it writes anything, so a refusal commits nothing,
//! and those reads conflict with any concurrent writer of the same rows. Batch
//! transitions are fenced: the writer names the `claim_generation` it read, and
//! loses (changing nothing) when another writer moved the batch first. Each
//! transition writes its `merge_queue_events` row and any outbox items in the
//! same transaction.

use super::{DbError, DbResult, LocalDb, RowExt, TrackedConnection};
use crate::turso::Value;

macro_rules! text_enum {
    ($(#[$meta:meta])* $name:ident { $($(#[$vmeta:meta])* $variant:ident => $text:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
        pub enum $name { $($(#[$vmeta])* $variant),+ }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $text),+ }
            }

            pub fn parse(text: &str) -> DbResult<Self> {
                match text {
                    $($text => Ok(Self::$variant),)+
                    other => Err(DbError::Row(format!(
                        concat!("unreadable ", stringify!($name), " {:?}"),
                        other
                    ))),
                }
            }
        }
    };
}

pub use cairn_domain::merge_queue::EntryPriority;

fn parse_entry_priority(text: &str) -> DbResult<EntryPriority> {
    match text {
        "p0_unblock" => Ok(EntryPriority::P0Unblock),
        "queue_fix" => Ok(EntryPriority::QueueFix),
        "ordinary" => Ok(EntryPriority::Ordinary),
        other => Err(DbError::Row(format!("unreadable EntryPriority {other:?}"))),
    }
}

text_enum!(
    EntryPrecondition {
        PinBump => "pin_bump",
    }
);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedPrecondition {
    pub kind: EntryPrecondition,
    pub base_sha: String,
}

pub use cairn_domain::merge_queue::RiskTier;

fn parse_risk_tier(text: &str) -> DbResult<RiskTier> {
    match text {
        "ordinary" => Ok(RiskTier::Ordinary),
        "high" => Ok(RiskTier::High),
        other => Err(DbError::Row(format!("unreadable RiskTier {other:?}"))),
    }
}

text_enum!(
    /// Where a checked-in head stands. `Queued` and `Batched` are active; at
    /// most one active entry exists per PR.
    EntryState {
        Queued => "queued",
        Batched => "batched",
        Landed => "landed",
        Ejected => "ejected",
        Withdrawn => "withdrawn",
    }
);

impl EntryState {
    pub fn is_active(self) -> bool {
        matches!(self, Self::Queued | Self::Batched)
    }
}

pub type EntryActivityHook =
    for<'a> fn(&'a TrackedConnection, &'a str) -> futures_util::future::BoxFuture<'a, DbResult<()>>;

static ENTRY_ACTIVITY: std::sync::OnceLock<EntryActivityHook> = std::sync::OnceLock::new();

// WHY: an issue's stored attention reads whether its PR is actively queued, and the
// projection that writes it lives above this crate; the hook runs inside the writer's
// transaction so the issue's attention commits with the entry state that changed it.
pub fn on_entry_activity(hook: EntryActivityHook) {
    let _ = ENTRY_ACTIVITY.set(hook);
}

async fn entry_activity_changed(conn: &TrackedConnection, issue_id: &str) -> DbResult<()> {
    match ENTRY_ACTIVITY.get() {
        Some(hook) => hook(conn, issue_id).await,
        None => Ok(()),
    }
}

text_enum!(
    /// Why an entry left the queue without landing or being ejected.
    WithdrawReason {
        FilerRequested => "filer_requested",
        OperatorRequested => "operator_requested",
        OperatorDirectMerge => "operator_direct_merge",
        IssueClosed => "issue_closed",
        /// The PR closed without landing, in Cairn or on the forge.
        PullRequestClosed => "pull_request_closed",
        /// The PR's head moved off the checked-in head.
        HeadMoved => "head_moved",
    }
);

pub use cairn_domain::merge_queue::EntryWait;

fn parse_entry_wait(text: &str) -> DbResult<EntryWait> {
    match text {
        "policy_blocked" => Ok(EntryWait::PolicyBlocked),
        "awaiting_platform" => Ok(EntryWait::AwaitingPlatform),
        "awaiting_placement" => Ok(EntryWait::AwaitingPlacement),
        "identifier_rules" => Ok(EntryWait::IdentifierRules),
        "coalescing" => Ok(EntryWait::Coalescing),
        "infrastructure" => Ok(EntryWait::Infrastructure),
        "base_red" => Ok(EntryWait::BaseRed),
        other => Err(DbError::Row(format!("unreadable EntryWait {other:?}"))),
    }
}

text_enum!(
    /// Where a recovery incident stands.
    IncidentState {
        Open => "open",
        /// The breaker's round bound was reached; a person was asked.
        Escalated => "escalated",
        Resolved => "resolved",
    }
);

pub use cairn_domain::merge_queue::Pool;

pub fn parse_pool(text: &str) -> DbResult<Pool> {
    match text {
        "m" => Ok(Pool::M),
        "h" => Ok(Pool::H),
        other => Err(DbError::Row(format!("unreadable Pool {other:?}"))),
    }
}

pub use cairn_domain::merge_queue::BatchPurpose;

fn parse_batch_purpose(text: &str) -> DbResult<BatchPurpose> {
    match text {
        "ordinary" => Ok(BatchPurpose::Ordinary),
        "recovery_probe" => Ok(BatchPurpose::RecoveryProbe),
        "survivor" => Ok(BatchPurpose::Survivor),
        "main_red_fix" => Ok(BatchPurpose::MainRedFix),
        other => Err(DbError::Row(format!("unreadable BatchPurpose {other:?}"))),
    }
}

text_enum!(
    BatchState {
        Queued => "queued",
        Running => "running",
        VerifyingSurvivors => "verifying_survivors",
        Landed => "landed",
        Ejected => "ejected",
        Aborted => "aborted",
    }
);

impl BatchState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Landed | Self::Ejected | Self::Aborted)
    }

    /// Whether a batch in `self` may move to `to`. A live batch may stay in
    /// its state (changing only its wait or reason); a terminal batch never
    /// moves. A red batch verifies its survivors in child batches and ends
    /// ejected or aborted itself: survivors land through their own batch.
    pub fn can_become(self, to: Self) -> bool {
        use BatchState::*;
        match (self, to) {
            (from, _) if from.is_terminal() => false,
            (from, to) if from == to => true,
            (Queued, Running | Aborted) => true,
            (Running, VerifyingSurvivors | Landed | Ejected | Aborted) => true,
            (VerifyingSurvivors, Ejected | Aborted) => true,
            _ => false,
        }
    }
}

text_enum!(
    /// An operational wait inside a live batch state. A wait is never a
    /// verdict: a batch waiting on capacity or results is not red.
    BatchWait {
        AwaitingPlacement => "awaiting_placement",
        AwaitingPlatform => "awaiting_platform",
        AwaitingResults => "awaiting_results",
        Publishing => "publishing",
    }
);

text_enum!(
    /// What becomes of a member entry when its batch settles.
    EntryDisposition {
        Landed => "landed",
        Ejected => "ejected",
        Escalated => "escalated",
        /// Back to the queue with its priority and check-in time unchanged.
        Requeued => "queued",
    }
);

impl EntryDisposition {
    fn state(self) -> EntryState {
        match self {
            Self::Landed => EntryState::Landed,
            Self::Ejected | Self::Escalated => EntryState::Ejected,
            Self::Requeued => EntryState::Queued,
        }
    }
}

/// An authorized exact head to check in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewEntry {
    pub project_id: String,
    pub issue_id: String,
    pub branch: String,
    pub head_sha: String,
    pub authorization_ref: String,
    pub priority: EntryPriority,
    pub risk_tier: RiskTier,
    pub risk_reason: Option<String>,
    pub scope_json: Option<String>,
    /// The entry this one re-enters after (a fix round); its first check-in
    /// time carries forward.
    pub reentry_of: Option<String>,
    pub fix_round: i64,
    /// The harness publication, execution and node that asked for the head.
    pub publication_id: Option<String>,
    pub execution_id: Option<String>,
    pub node_id: Option<String>,
    /// The harness submission the head came from.
    pub submission_id: Option<String>,
    pub precondition: Option<VerifiedPrecondition>,
    pub now_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueEntry {
    pub id: String,
    pub project_id: String,
    pub issue_id: String,
    pub branch: String,
    pub head_sha: String,
    pub authorization_ref: String,
    pub priority: EntryPriority,
    pub risk_tier: RiskTier,
    pub risk_reason: Option<String>,
    pub scope_json: Option<String>,
    pub evaluated_base_sha: Option<String>,
    pub quarantine_ref: Option<String>,
    pub reentry_of: Option<String>,
    pub fix_round: i64,
    pub checked_in_at_ms: i64,
    pub first_checked_in_at_ms: i64,
    pub state: EntryState,
    pub state_reason: Option<String>,
    pub state_since_ms: i64,
    /// The batch holding a batched entry's claim, the only one that may
    /// settle it. `None` exactly when the entry is not batched.
    pub owner_batch_id: Option<String>,
    pub publication_id: Option<String>,
    pub execution_id: Option<String>,
    pub node_id: Option<String>,
    pub submission_id: Option<String>,
    /// The wait the entry stands in, cleared whenever its state changes.
    pub wait: Option<EntryWait>,
    pub wait_since_ms: Option<i64>,
    /// When the wait's owner was last told of it.
    pub wait_notified_ms: Option<i64>,
    /// The incident the entry was ejected under, or its fix re-entry
    /// inherited.
    pub incident_ref: Option<String>,
    /// The base a `base_red` wait holds the entry off.
    pub wait_base_sha: Option<String>,
    pub precondition: Option<VerifiedPrecondition>,
}

const ENTRY_COLUMNS: &str = "id, project_id, issue_id, branch, head_sha, authorization_ref, \
     priority, risk_tier, risk_reason, scope_json, evaluated_base_sha, quarantine_ref, \
     reentry_of, fix_round, checked_in_at_ms, first_checked_in_at_ms, state, state_reason, \
     state_since_ms, owner_batch_id, publication_id, execution_id, node_id, submission_id, \
     wait, wait_since_ms, wait_notified_ms, incident_ref, wait_base_sha, precondition, \
     precondition_base_sha";

fn precondition_of(
    kind: Option<String>,
    base_sha: Option<String>,
) -> DbResult<Option<VerifiedPrecondition>> {
    match (kind, base_sha) {
        (None, _) => Ok(None),
        (Some(kind), Some(base_sha)) => Ok(Some(VerifiedPrecondition {
            kind: EntryPrecondition::parse(&kind)?,
            base_sha,
        })),
        (Some(kind), None) => Err(DbError::Row(format!(
            "precondition {kind:?} has no verified base"
        ))),
    }
}

fn map_entry(row: &turso::Row) -> DbResult<QueueEntry> {
    Ok(QueueEntry {
        id: row.text(0)?,
        project_id: row.text(1)?,
        issue_id: row.text(2)?,
        branch: row.text(3)?,
        head_sha: row.text(4)?,
        authorization_ref: row.text(5)?,
        priority: parse_entry_priority(&row.text(6)?)?,
        risk_tier: parse_risk_tier(&row.text(7)?)?,
        risk_reason: row.opt_text(8)?,
        scope_json: row.opt_text(9)?,
        evaluated_base_sha: row.opt_text(10)?,
        quarantine_ref: row.opt_text(11)?,
        reentry_of: row.opt_text(12)?,
        fix_round: row.i64(13)?,
        checked_in_at_ms: row.i64(14)?,
        first_checked_in_at_ms: row.i64(15)?,
        state: EntryState::parse(&row.text(16)?)?,
        state_reason: row.opt_text(17)?,
        state_since_ms: row.i64(18)?,
        owner_batch_id: row.opt_text(19)?,
        publication_id: row.opt_text(20)?,
        execution_id: row.opt_text(21)?,
        node_id: row.opt_text(22)?,
        submission_id: row.opt_text(23)?,
        wait: row
            .opt_text(24)?
            .map(|wait| parse_entry_wait(&wait))
            .transpose()?,
        wait_since_ms: row.opt_i64(25)?,
        wait_notified_ms: row.opt_i64(26)?,
        incident_ref: row.opt_text(27)?,
        wait_base_sha: row.opt_text(28)?,
        precondition: precondition_of(row.opt_text(29)?, row.opt_text(30)?)?,
    })
}

/// How a check-in ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckIn {
    Inserted(String),
    /// The same head is already active: check-in is idempotent.
    AlreadyActive(String),
    ActiveUnderOtherPrecondition(String),
    /// The PR is active at another head; that entry must be withdrawn first.
    ActiveAtOtherHead {
        entry_id: String,
        head_sha: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewBatch {
    pub project_id: String,
    pub pool: Pool,
    pub purpose: BatchPurpose,
    pub parent_batch_id: Option<String>,
    pub incident_ref: Option<String>,
    pub base_sha: String,
    /// Members in candidate order.
    pub entry_ids: Vec<String>,
    pub now_ms: i64,
}

/// How an attempt to assemble a batch ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BatchAssembly {
    Created(String),
    /// The batch does not fit its parent: a recovery batch runs on its
    /// parent's base while the parent verifies survivors. Nothing was written.
    Refused(String),
    /// A member could not be claimed (another batch took it, it was
    /// withdrawn, or it is not the parent's member); nothing was written.
    Stale {
        entry_id: String,
        reason: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueBatch {
    pub id: String,
    pub project_id: String,
    pub pool: Pool,
    pub purpose: BatchPurpose,
    pub parent_batch_id: Option<String>,
    pub incident_ref: Option<String>,
    pub base_sha: String,
    pub candidate_sha: Option<String>,
    pub tree_oid: Option<String>,
    pub sealed_json: Option<String>,
    pub publication_ref: Option<String>,
    pub state: BatchState,
    pub wait: Option<BatchWait>,
    pub state_reason: Option<String>,
    pub claim_generation: i64,
    pub created_at_ms: i64,
    pub state_since_ms: i64,
    pub finished_at_ms: Option<i64>,
}

const BATCH_COLUMNS: &str = "id, project_id, pool, purpose, parent_batch_id, incident_ref, \
     base_sha, candidate_sha, tree_oid, sealed_json, publication_ref, state, wait, state_reason, \
     claim_generation, created_at_ms, state_since_ms, finished_at_ms";

fn map_batch(row: &turso::Row) -> DbResult<QueueBatch> {
    Ok(QueueBatch {
        id: row.text(0)?,
        project_id: row.text(1)?,
        pool: parse_pool(&row.text(2)?)?,
        purpose: parse_batch_purpose(&row.text(3)?)?,
        parent_batch_id: row.opt_text(4)?,
        incident_ref: row.opt_text(5)?,
        base_sha: row.text(6)?,
        candidate_sha: row.opt_text(7)?,
        tree_oid: row.opt_text(8)?,
        sealed_json: row.opt_text(9)?,
        publication_ref: row.opt_text(10)?,
        state: BatchState::parse(&row.text(11)?)?,
        wait: row
            .opt_text(12)?
            .map(|wait| BatchWait::parse(&wait))
            .transpose()?,
        state_reason: row.opt_text(13)?,
        claim_generation: row.i64(14)?,
        created_at_ms: row.i64(15)?,
        state_since_ms: row.i64(16)?,
        finished_at_ms: row.opt_i64(17)?,
    })
}

/// The outbox kind that tells the harness an entry's ejection is confirmed and
/// opens its fix. A transition may owe one only for an entry it ejects.
pub const CONFIRMED_EJECTION: &str = "confirmed_ejection";
pub const ESCALATION: &str = "escalation";

/// The outbox kind that owes the cancellation of a batch's open lanes.
pub const ABORT_BATCH: &str = "abort_batch";

/// Owe a follow-up effect outside a batch transition (a withdrawal's abort).
/// Deduplicated by `dedupe_key`, like a transition's.
pub async fn enqueue_outbox(
    db: &LocalDb,
    project_id: &str,
    item: &NewOutboxItem,
    now_ms: i64,
) -> DbResult<()> {
    if item.kind == CONFIRMED_EJECTION {
        return Err(DbError::internal(
            "a confirmed ejection is owed only by the transition that ejects",
        ));
    }
    let (project_id, item) = (project_id.to_string(), item.clone());
    db.write(move |conn| {
        let (project_id, item) = (project_id.clone(), item.clone());
        Box::pin(async move { enqueue_outbox_conn(conn, &project_id, &item, now_ms).await })
    })
    .await
}

/// A follow-up effect a transition owes, deduplicated per project by
/// `dedupe_key` so a replayed transition never owes it twice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewOutboxItem {
    pub dedupe_key: String,
    pub kind: String,
    pub subject_id: String,
    pub payload_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboxItem {
    pub id: i64,
    pub project_id: String,
    pub dedupe_key: String,
    pub kind: String,
    pub subject_id: String,
    pub payload_json: String,
    pub attempts: i64,
}

/// A fenced batch transition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchTransition {
    pub batch_id: String,
    /// The generation the writer read; the transition applies only at it.
    pub expected_generation: i64,
    pub to: BatchState,
    pub wait: Option<BatchWait>,
    pub reason: Option<String>,
    /// What becomes of member entries, each of which must be a member of this
    /// batch and currently batched.
    pub entries: Vec<(String, EntryDisposition)>,
    pub outbox: Vec<NewOutboxItem>,
    /// The breaker bookkeeping the decision owes, committed with it.
    pub incident: Option<IncidentUpdate>,
    pub now_ms: i64,
}

/// What a recovery decision does to its incident, applied in the transaction
/// of the batch transition that carries the decision, so a lost or replayed
/// decision never counts a round, escalates or attaches twice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncidentUpdate {
    pub incident_id: String,
    /// Fix rounds to count, each through the breaker window.
    pub rounds: u32,
    pub window_ms: i64,
    /// Settle the incident escalated.
    pub escalate: bool,
    /// Entries ejected under the incident, which their fix re-entries
    /// inherit.
    pub attach: Vec<String>,
}

const INCIDENT_ROUND_SQL: &str = "UPDATE merge_queue_incidents SET \
     rounds = CASE WHEN window_started_ms IS NULL OR ?1 - window_started_ms > ?3 \
                   THEN 1 ELSE rounds + 1 END, \
     window_started_ms = CASE WHEN window_started_ms IS NULL OR ?1 - window_started_ms > ?3 \
                   THEN ?1 ELSE window_started_ms END, \
     updated_ms = ?1 \
     WHERE id = ?2 AND state = 'open'";

const INCIDENT_SETTLE_SQL: &str = "UPDATE merge_queue_incidents SET state = ?1, updated_ms = ?2, \
     escalated_at_ms = CASE WHEN ?1 = 'escalated' THEN ?2 ELSE escalated_at_ms END \
     WHERE id = ?3 AND state = 'open'";

/// How a fenced write ended. Every variant but `Applied` changed nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fenced {
    Applied {
        generation: i64,
    },
    Unknown,
    /// Another writer moved the batch first.
    Lost {
        generation: i64,
        state: BatchState,
    },
    Illegal {
        from: BatchState,
        to: BatchState,
    },
    /// A named member entry is not this batch's to settle.
    EntryNotHeld {
        entry_id: String,
    },
    /// The write does not fit the batch as it stands.
    Refused(String),
}

fn text(value: &str) -> Value {
    Value::Text(value.to_string())
}

fn opt_text(value: Option<&str>) -> Value {
    value.map_or(Value::Null, text)
}

pub const CHANGED_PROJECTION: &str = "merge_queue";

pub(super) fn announce_changed(conn: &TrackedConnection, project_id: &str) {
    conn.announce_on_commit(CHANGED_PROJECTION, project_id);
}

pub async fn announce_main_incident_issue(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<()> {
    let mut rows = conn
        .query(
            "SELECT m.project_id FROM main_incidents m
             JOIN issues i ON i.id = m.issue_id AND +i.project_id = m.project_id
             WHERE m.issue_id = ?1 LIMIT 1",
            (issue_id,),
        )
        .await?;
    if let Some(row) = rows.next().await? {
        announce_changed(conn, &row.text(0)?);
    }
    Ok(())
}

pub(super) async fn write_project_change(
    db: &LocalDb,
    sql: &str,
    params: Vec<Value>,
) -> DbResult<u64> {
    write_returning_projects(db, sql.to_owned(), params, "project_id").await
}

pub async fn write_check_request_change(
    db: &LocalDb,
    sql: impl Into<String>,
    params: impl crate::turso::IntoParams,
) -> DbResult<u64> {
    write_returning_projects(db, sql.into(), params, CHECK_REQUEST_PROJECT).await
}

const CHECK_REQUEST_PROJECT: &str =
    "CASE WHEN merge_queue_batch_id IS NOT NULL AND merge_queue_lane IS NOT NULL THEN project_id END";

async fn write_returning_projects(
    db: &LocalDb,
    sql: String,
    params: impl crate::turso::IntoParams,
    project_column: &str,
) -> DbResult<u64> {
    let sql = format!("{sql} RETURNING {project_column}");
    let params = params.into_params()?;
    db.write(move |conn| {
        let (sql, params) = (sql.clone(), params.clone());
        Box::pin(async move { announce_returned_projects(conn, &sql, params).await })
    })
    .await
}

pub async fn check_request_change_conn(
    conn: &TrackedConnection,
    sql: impl AsRef<str>,
    params: impl crate::turso::IntoParams,
) -> DbResult<u64> {
    let sql = format!("{} RETURNING {CHECK_REQUEST_PROJECT}", sql.as_ref());
    announce_returned_projects(conn, &sql, params).await
}

async fn announce_returned_projects(
    conn: &TrackedConnection,
    sql: &str,
    params: impl crate::turso::IntoParams,
) -> DbResult<u64> {
    let mut rows = conn.query(sql, params).await?;
    let mut changed = 0;
    while let Some(row) = rows.next().await? {
        changed += 1;
        if let Some(project_id) = row.opt_text(0)? {
            announce_changed(conn, &project_id);
        }
    }
    Ok(changed)
}

#[allow(clippy::too_many_arguments)]
async fn record_event_conn(
    conn: &TrackedConnection,
    project_id: &str,
    subject_kind: &str,
    subject_id: &str,
    from: Option<&str>,
    to: &str,
    wait: Option<&str>,
    reason: Option<&str>,
    at_ms: i64,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO merge_queue_events \
         (project_id, subject_kind, subject_id, from_state, to_state, wait, reason, at_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        vec![
            text(project_id),
            text(subject_kind),
            text(subject_id),
            opt_text(from),
            text(to),
            opt_text(wait),
            opt_text(reason),
            Value::Integer(at_ms),
        ],
    )
    .await?;
    announce_changed(conn, project_id);
    Ok(())
}

async fn enqueue_outbox_conn(
    conn: &TrackedConnection,
    project_id: &str,
    item: &NewOutboxItem,
    now_ms: i64,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO merge_queue_outbox \
         (project_id, dedupe_key, kind, subject_id, payload_json, created_at_ms, next_attempt_ms) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6) \
         ON CONFLICT(project_id, dedupe_key) DO NOTHING",
        vec![
            text(project_id),
            text(&item.dedupe_key),
            text(&item.kind),
            text(&item.subject_id),
            text(&item.payload_json),
            Value::Integer(now_ms),
        ],
    )
    .await?;
    Ok(())
}

pub async fn enqueue_platform_wait(
    db: &LocalDb,
    project_id: &str,
    item: &NewOutboxItem,
    now_ms: i64,
    renotify_ms: i64,
) -> DbResult<i64> {
    let (project_id, item) = (project_id.to_string(), item.clone());
    db.write(move |conn| {
        let (project_id, item) = (project_id.clone(), item.clone());
        Box::pin(async move {
            conn.execute(
                "INSERT INTO merge_queue_outbox \
                 (project_id, dedupe_key, kind, subject_id, payload_json, created_at_ms, next_attempt_ms) \
                 SELECT ?1, ?2, ?3, ?4, ?5, ?6, ?6 WHERE NOT EXISTS ( \
                     SELECT 1 FROM merge_queue_outbox WHERE project_id = ?1 AND kind = ?3 \
                         AND subject_id = ?4 AND created_at_ms > ?7) \
                 ON CONFLICT(project_id, dedupe_key) DO NOTHING",
                vec![text(&project_id), text(&item.dedupe_key), text(&item.kind),
                     text(&item.subject_id), text(&item.payload_json), Value::Integer(now_ms),
                     Value::Integer(now_ms.saturating_sub(renotify_ms))],
            ).await?;
            let mut rows = conn.query(
                "SELECT created_at_ms FROM merge_queue_outbox \
                 WHERE project_id = ?1 AND kind = ?2 AND subject_id = ?3 \
                 ORDER BY created_at_ms DESC LIMIT 1",
                vec![text(&project_id), text(&item.kind), text(&item.subject_id)],
            ).await?;
            let row = rows.next().await?.ok_or_else(|| DbError::internal("platform wait outbox row missing"))?;
            row.i64(0)
        })
    }).await
}

async fn entry_conn(conn: &TrackedConnection, entry_id: &str) -> DbResult<Option<QueueEntry>> {
    let mut rows = conn
        .query(
            format!("SELECT {ENTRY_COLUMNS} FROM merge_queue_entries WHERE id = ?1"),
            vec![text(entry_id)],
        )
        .await?;
    rows.next().await?.map(|row| map_entry(&row)).transpose()
}

async fn member_ids_conn(conn: &TrackedConnection, batch_id: &str) -> DbResult<Vec<String>> {
    let mut rows = conn
        .query(
            "SELECT entry_id FROM merge_queue_batch_members WHERE batch_id = ?1 ORDER BY position",
            vec![text(batch_id)],
        )
        .await?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next().await? {
        ids.push(row.text(0)?);
    }
    Ok(ids)
}

/// Why `batch` may not confirm the ejection of exactly `ejected`, or `None`
/// when it may. The decision is judged whole: which entries go and which stay.
///
/// A suspect stays tentatively quarantined (batched, held by the red batch)
/// until the evidence is in. When some of the batch's members are retained,
/// that evidence is a survivor batch of exactly the retained members that
/// actually landed: a smaller or different survivor set proves nothing about
/// the combination that would remain, and a queued, red or aborted survivor
/// confirms nothing. A landed survivor contrasts one suspect at a time, so
/// ejecting several beside retained members also needs each of them witnessed
/// red alone. When no member is retained, every ejected entry needs that solo
/// witness: the batch itself held only that entry, or a recovery probe of that
/// entry alone ended red. Requeueing a member is retaining it unverified, so it
/// never counts as the no-survivor case.
async fn ejection_unwitnessed(
    conn: &TrackedConnection,
    batch: &QueueBatch,
    ejected: &[&str],
) -> DbResult<Option<String>> {
    let members = member_ids_conn(conn, &batch.id).await?;
    let mut retained: Vec<&str> = members
        .iter()
        .map(String::as_str)
        .filter(|member| !ejected.contains(member))
        .collect();
    retained.sort_unstable();
    let mut rows = conn
        .query(
            "SELECT id, purpose, state FROM merge_queue_batches WHERE parent_batch_id = ?1",
            vec![text(&batch.id)],
        )
        .await?;
    let mut children = Vec::new();
    while let Some(row) = rows.next().await? {
        children.push((
            row.text(0)?,
            parse_batch_purpose(&row.text(1)?)?,
            BatchState::parse(&row.text(2)?)?,
        ));
    }
    drop(rows);
    if !retained.is_empty() {
        let mut verified = false;
        for (child, purpose, state) in &children {
            if *purpose == BatchPurpose::Survivor && *state == BatchState::Landed {
                let mut landed = member_ids_conn(conn, child).await?;
                landed.sort_unstable();
                if landed == retained {
                    verified = true;
                    break;
                }
            }
        }
        if !verified {
            return Ok(Some(format!(
                "ejecting {} retains {}, so it needs a landed survivor batch of exactly those",
                ejected.join(", "),
                retained.join(", ")
            )));
        }
        if ejected.len() == 1 {
            return Ok(None);
        }
    }
    for suspect in ejected {
        let mut witnessed = members == [*suspect];
        for (probe, purpose, state) in &children {
            if witnessed {
                break;
            }
            witnessed = *purpose == BatchPurpose::RecoveryProbe
                && *state == BatchState::Ejected
                && member_ids_conn(conn, probe).await? == [*suspect];
        }
        if !witnessed {
            return Ok(Some(format!("{suspect} has no witnessed solo red")));
        }
    }
    Ok(None)
}

async fn batch_conn(conn: &TrackedConnection, batch_id: &str) -> DbResult<Option<QueueBatch>> {
    let mut rows = conn
        .query(
            format!("SELECT {BATCH_COLUMNS} FROM merge_queue_batches WHERE id = ?1"),
            vec![text(batch_id)],
        )
        .await?;
    rows.next().await?.map(|row| map_batch(&row)).transpose()
}

/// Move `entry` to `to`, held by `owner` (which must be set exactly when `to`
/// is batched), conditional on the state and owner the caller read.
async fn set_entry_state_conn(
    conn: &TrackedConnection,
    entry: &QueueEntry,
    to: EntryState,
    owner: Option<&str>,
    reason: Option<&str>,
    now_ms: i64,
) -> DbResult<()> {
    let changed = conn
        .execute(
            "UPDATE merge_queue_entries SET state = ?1, owner_batch_id = ?2, state_reason = ?3, \
             state_since_ms = ?4, updated_ms = ?4, wait = NULL, wait_since_ms = NULL, \
             wait_notified_ms = NULL, wait_base_sha = NULL \
             WHERE id = ?5 AND state = ?6 AND owner_batch_id IS ?7",
            vec![
                text(to.as_str()),
                opt_text(owner),
                opt_text(reason),
                Value::Integer(now_ms),
                text(&entry.id),
                text(entry.state.as_str()),
                opt_text(entry.owner_batch_id.as_deref()),
            ],
        )
        .await?;
    if changed != 1 {
        return Err(DbError::internal(format!(
            "merge queue entry {} left {} inside the transaction that read it",
            entry.id,
            entry.state.as_str()
        )));
    }
    record_event_conn(
        conn,
        &entry.project_id,
        "entry",
        &entry.id,
        Some(entry.state.as_str()),
        to.as_str(),
        None,
        reason,
        now_ms,
    )
    .await?;
    // WHY: a landed PR is still open until the landing receipt resolves it after this
    // transaction; recomputing here would project needs_approval for an issue about to merge.
    if entry.state.is_active() != to.is_active() && to != EntryState::Landed {
        entry_activity_changed(conn, &entry.issue_id).await?;
    }
    Ok(())
}

/// Check an authorized exact head into the queue in its own transaction.
pub async fn check_in(db: &LocalDb, entry: &NewEntry) -> DbResult<CheckIn> {
    let entry = entry.clone();
    db.write(move |conn| {
        let entry = entry.clone();
        Box::pin(async move { check_in_tx(conn, &entry).await })
    })
    .await
}

/// Check an authorized exact head into the queue inside the caller's
/// transaction, so the check-in commits or rolls back with the caller's own
/// writes. Idempotent for the same head; a PR active at another head is
/// refused until that entry leaves.
pub async fn check_in_tx(conn: &TrackedConnection, entry: &NewEntry) -> DbResult<CheckIn> {
    let mut rows = conn
        .query(
            "SELECT id, head_sha, precondition, precondition_base_sha FROM merge_queue_entries \
             WHERE project_id = ?1 AND issue_id = ?2 AND state IN ('queued', 'batched')",
            vec![text(&entry.project_id), text(&entry.issue_id)],
        )
        .await?;
    if let Some(row) = rows.next().await? {
        let (entry_id, head_sha) = (row.text(0)?, row.text(1)?);
        let active = precondition_of(row.opt_text(2)?, row.opt_text(3)?)?;
        return Ok(if head_sha != entry.head_sha {
            CheckIn::ActiveAtOtherHead { entry_id, head_sha }
        } else if active != entry.precondition {
            CheckIn::ActiveUnderOtherPrecondition(entry_id)
        } else {
            CheckIn::AlreadyActive(entry_id)
        });
    }
    drop(rows);
    let first_checked_in_at_ms = match &entry.reentry_of {
        Some(previous) => match entry_conn(conn, previous).await? {
            Some(previous)
                if previous.project_id == entry.project_id
                    && previous.issue_id == entry.issue_id =>
            {
                previous.first_checked_in_at_ms
            }
            _ => {
                let refusal = format!("merge queue re-entry {previous} is another PR's");
                return Err(DbError::internal(refusal));
            }
        },
        None => entry.now_ms,
    };
    let id = uuid::Uuid::new_v4().to_string();
    conn.execute(
        "INSERT INTO merge_queue_entries (id, project_id, issue_id, branch, head_sha, \
         authorization_ref, priority, risk_tier, risk_reason, scope_json, reentry_of, \
         fix_round, checked_in_at_ms, first_checked_in_at_ms, state, state_since_ms, \
         updated_ms, publication_id, execution_id, node_id, submission_id, precondition, \
         precondition_base_sha) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, 'queued', \
         ?13, ?13, ?15, ?16, ?17, ?18, ?19, ?20)",
        vec![
            text(&id),
            text(&entry.project_id),
            text(&entry.issue_id),
            text(&entry.branch),
            text(&entry.head_sha),
            text(&entry.authorization_ref),
            text(entry.priority.as_str()),
            text(entry.risk_tier.as_str()),
            opt_text(entry.risk_reason.as_deref()),
            opt_text(entry.scope_json.as_deref()),
            opt_text(entry.reentry_of.as_deref()),
            Value::Integer(entry.fix_round),
            Value::Integer(entry.now_ms),
            Value::Integer(first_checked_in_at_ms),
            opt_text(entry.publication_id.as_deref()),
            opt_text(entry.execution_id.as_deref()),
            opt_text(entry.node_id.as_deref()),
            opt_text(entry.submission_id.as_deref()),
            opt_text(entry.precondition.as_ref().map(|p| p.kind.as_str())),
            opt_text(entry.precondition.as_ref().map(|p| p.base_sha.as_str())),
        ],
    )
    .await?;
    record_event_conn(
        conn,
        &entry.project_id,
        "entry",
        &id,
        None,
        EntryState::Queued.as_str(),
        None,
        None,
        entry.now_ms,
    )
    .await?;
    entry_activity_changed(conn, &entry.issue_id).await?;
    Ok(CheckIn::Inserted(id))
}

/// How a withdrawal ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Withdrawal {
    /// Withdrawn. `live_batch` names the live batch it was a member of, whose
    /// abort the withdrawal owes through the outbox ([`abort_batch_key`]),
    /// written in the same transaction: the candidate no longer has its
    /// authority.
    Withdrawn {
        live_batch: Option<String>,
    },
    /// The entry's batch was admitted to publication before this withdrawal
    /// ([`admit_publication`]), so the publication is ordered first and the
    /// entry is unchanged. Its landing outcome follows; a withdrawal after a
    /// publication that did not land applies.
    Publishing {
        batch_id: String,
    },
    /// Already out of the queue; nothing changed.
    AlreadyInactive(EntryState),
    Unknown,
}

/// The outbox key of the abort owed for `batch_id`, one per batch.
pub fn abort_batch_key(batch_id: &str) -> String {
    format!("{ABORT_BATCH}:{batch_id}")
}

async fn assess_withdrawal_conn(
    conn: &TrackedConnection,
    entry: &QueueEntry,
) -> DbResult<Withdrawal> {
    if !entry.state.is_active() {
        return Ok(Withdrawal::AlreadyInactive(entry.state));
    }
    let live_batch = entry.owner_batch_id.clone();
    if let Some(batch_id) = &live_batch {
        if batch_conn(conn, batch_id).await?.is_some_and(|batch| {
            !batch.state.is_terminal() && batch.wait == Some(BatchWait::Publishing)
        }) {
            return Ok(Withdrawal::Publishing {
                batch_id: batch_id.clone(),
            });
        }
    }
    Ok(Withdrawal::Withdrawn { live_batch })
}

pub async fn assess_withdrawal(db: &LocalDb, entry_id: &str) -> DbResult<Withdrawal> {
    let entry_id = entry_id.to_string();
    db.read(move |conn| {
        let entry_id = entry_id.clone();
        Box::pin(async move {
            match entry_conn(conn, &entry_id).await? {
                Some(entry) => assess_withdrawal_conn(conn, &entry).await,
                None => Ok(Withdrawal::Unknown),
            }
        })
    })
    .await
}

/// Withdraw an entry. Idempotent. A withdrawal from a live batch owes that
/// batch's abort in the same transaction, so no crash can leave the entry
/// withdrawn and the abort unowed.
pub async fn withdraw(
    db: &LocalDb,
    entry_id: &str,
    reason: WithdrawReason,
    now_ms: i64,
) -> DbResult<Withdrawal> {
    let entry_id = entry_id.to_string();
    db.write(move |conn| {
        let entry_id = entry_id.clone();
        Box::pin(async move {
            let Some(entry) = entry_conn(conn, &entry_id).await? else {
                return Ok(Withdrawal::Unknown);
            };
            let live_batch = match assess_withdrawal_conn(conn, &entry).await? {
                Withdrawal::Withdrawn { live_batch } => live_batch,
                refusal => return Ok(refusal),
            };
            set_entry_state_conn(
                conn,
                &entry,
                EntryState::Withdrawn,
                None,
                Some(reason.as_str()),
                now_ms,
            )
            .await?;
            if let Some(batch_id) = &live_batch {
                enqueue_outbox_conn(
                    conn,
                    &entry.project_id,
                    &NewOutboxItem {
                        dedupe_key: abort_batch_key(batch_id),
                        kind: ABORT_BATCH.to_string(),
                        subject_id: batch_id.clone(),
                        payload_json: format!(r#"{{"reason":"withdrawn:{}"}}"#, reason.as_str()),
                    },
                    now_ms,
                )
                .await?;
            }
            Ok(Withdrawal::Withdrawn { live_batch })
        })
    })
    .await
}

/// Whether a batch was admitted to publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublicationAdmission {
    /// Admitted under `policy_json`, the stored base-merge policy the gate
    /// read in the admitting transaction. The batch now waits `publishing`.
    Admitted {
        generation: i64,
        policy_json: Option<String>,
    },
    /// Not admitted; nothing changed.
    Refused(String),
}

/// The stored base-merge policy (`None`: the project has none) decides
/// whether the queue may land: `Err` names why not.
pub type PolicyOpen = std::sync::Arc<dyn Fn(Option<&str>) -> Result<(), String> + Send + Sync>;

/// Admit batch `batch_id` to publication as attempt `publication_id`: the one
/// point publication is ordered against withdrawal and the base-merge policy.
/// In one transaction it checks the batch is live and not already publishing,
/// that each `(entry_id, head_sha)` in `members` is still batched by it at
/// that head with an authorization, and that `policy_open` accepts the
/// project's stored policy, then marks the batch `publishing` and records the
/// attempt as its `publication_ref`. A withdrawal or policy change that
/// committed earlier refuses here; one that commits later is ordered after the
/// publication (a withdrawal answers [`Withdrawal::Publishing`]). The recorded
/// attempt is what lets an admission a crash left behind be reconciled against
/// the attempt's journal ([`publishing_batches`]).
pub async fn admit_publication(
    db: &LocalDb,
    batch_id: &str,
    publication_id: &str,
    members: Vec<(String, String)>,
    policy_open: PolicyOpen,
    now_ms: i64,
) -> DbResult<PublicationAdmission> {
    let (batch_id, publication_id) = (batch_id.to_string(), publication_id.to_string());
    db.write(move |conn| {
        let (batch_id, publication_id, members, policy_open) = (
            batch_id.clone(),
            publication_id.clone(),
            members.clone(),
            policy_open.clone(),
        );
        Box::pin(async move {
            let refused = |why: String| Ok(PublicationAdmission::Refused(why));
            let Some(batch) = batch_conn(conn, &batch_id).await? else {
                return refused("the batch no longer exists".to_string());
            };
            if batch.state.is_terminal() {
                return refused(format!("the batch is already {}", batch.state.as_str()));
            }
            if batch.wait == Some(BatchWait::Publishing) {
                return refused("the batch is already being published".to_string());
            }
            if members.is_empty() {
                return refused("the candidate seals no member".to_string());
            }
            let held = member_ids_conn(conn, &batch_id).await?;
            for (entry_id, head_sha) in &members {
                if !held.contains(entry_id) {
                    return refused(format!("entry {entry_id} is not a member of the batch"));
                }
                let Some(entry) = entry_conn(conn, entry_id).await? else {
                    return refused(format!("entry {entry_id} no longer exists"));
                };
                if entry.state != EntryState::Batched
                    || entry.owner_batch_id.as_deref() != Some(batch_id.as_str())
                {
                    return refused(format!(
                        "entry {entry_id} is {} held by {}, not batched by this batch",
                        entry.state.as_str(),
                        entry.owner_batch_id.as_deref().unwrap_or("no batch")
                    ));
                }
                if entry.head_sha != *head_sha {
                    return refused(format!(
                        "entry {entry_id}'s head is {}, not the sealed {head_sha}",
                        entry.head_sha
                    ));
                }
                if entry.authorization_ref.is_empty() {
                    return refused(format!("entry {entry_id} holds no authorization"));
                }
            }
            let mut rows = conn
                .query(
                    "SELECT human_base_merge_policy FROM projects WHERE id = ?1",
                    vec![text(&batch.project_id)],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return refused(format!("project {} is gone", batch.project_id));
            };
            let policy_json = row.opt_text(0)?;
            drop(rows);
            if let Err(why) = policy_open(policy_json.as_deref()) {
                return refused(why);
            }
            let generation = set_batch_wait_conn(
                conn,
                &batch,
                Some(BatchWait::Publishing),
                Some(&publication_id),
                now_ms,
            )
            .await?;
            Ok(PublicationAdmission::Admitted {
                generation,
                policy_json,
            })
        })
    })
    .await
}

/// Release batch `batch_id`'s admission to publication as attempt
/// `publication_id`, after that attempt published nothing (refused, stale,
/// never sent, or settled not landed), so its members may be withdrawn and it
/// may be published again. `false` when the batch is finished, is not
/// publishing, or is publishing as another attempt.
pub async fn release_publication(
    db: &LocalDb,
    batch_id: &str,
    publication_id: &str,
    now_ms: i64,
) -> DbResult<bool> {
    let (batch_id, publication_id) = (batch_id.to_string(), publication_id.to_string());
    db.write(move |conn| {
        let (batch_id, publication_id) = (batch_id.clone(), publication_id.clone());
        Box::pin(async move {
            let Some(batch) = batch_conn(conn, &batch_id).await? else {
                return Ok(false);
            };
            if batch.state.is_terminal()
                || batch.wait != Some(BatchWait::Publishing)
                || batch.publication_ref.as_deref() != Some(publication_id.as_str())
            {
                return Ok(false);
            }
            set_batch_wait_conn(conn, &batch, None, None, now_ms).await?;
            Ok(true)
        })
    })
    .await
}

/// Every live batch admitted to publication, across projects: each names the
/// attempt it was admitted as in `publication_ref`.
pub async fn publishing_batches(db: &LocalDb) -> DbResult<Vec<QueueBatch>> {
    db.query_all(
        format!(
            "SELECT {BATCH_COLUMNS} FROM merge_queue_batches \
             WHERE wait = 'publishing' AND state NOT IN ('landed', 'ejected', 'aborted') \
             ORDER BY id"
        ),
        Vec::<Value>::new(),
        map_batch,
    )
    .await
}

/// Set a live batch's wait to `wait` in its current state, advancing its
/// claim generation and recording the event. `publication_ref`, when given,
/// replaces the batch's recorded publication attempt.
async fn set_batch_wait_conn(
    conn: &TrackedConnection,
    batch: &QueueBatch,
    wait: Option<BatchWait>,
    publication_ref: Option<&str>,
    now_ms: i64,
) -> DbResult<i64> {
    let generation = batch.claim_generation + 1;
    conn.execute(
        "UPDATE merge_queue_batches SET wait = ?1, claim_generation = ?2, updated_ms = ?3, \
         publication_ref = COALESCE(?6, publication_ref) \
         WHERE id = ?4 AND claim_generation = ?5",
        vec![
            opt_text(wait.map(BatchWait::as_str)),
            Value::Integer(generation),
            Value::Integer(now_ms),
            text(&batch.id),
            Value::Integer(batch.claim_generation),
            opt_text(publication_ref),
        ],
    )
    .await?;
    record_event_conn(
        conn,
        &batch.project_id,
        "batch",
        &batch.id,
        Some(batch.state.as_str()),
        batch.state.as_str(),
        wait.map(BatchWait::as_str),
        Some(if wait.is_some() {
            "publication admitted"
        } else {
            "publication released"
        }),
        now_ms,
    )
    .await?;
    Ok(generation)
}

/// Assemble a batch and claim its members in one transaction. An ordinary or
/// main-red-fix batch claims queued entries. A recovery batch runs on its
/// parent's base while the parent verifies survivors, and names entries the
/// parent holds: a survivor batch takes over their claim (it is the batch that
/// may land them), while a recovery probe only reads them, since its target-only
/// evidence settles nothing.
pub async fn create_batch(db: &LocalDb, batch: &NewBatch) -> DbResult<BatchAssembly> {
    if batch.entry_ids.is_empty() {
        return Err(DbError::internal("a merge queue batch needs a member"));
    }
    if batch.purpose.derives_from_parent() != batch.parent_batch_id.is_some() {
        return Err(DbError::internal(format!(
            "a {} merge queue batch {} a parent batch",
            batch.purpose.as_str(),
            if batch.purpose.derives_from_parent() {
                "needs"
            } else {
                "takes no"
            }
        )));
    }
    let batch = batch.clone();
    db.write(move |conn| {
        let batch = batch.clone();
        Box::pin(async move {
            let parent = match &batch.parent_batch_id {
                None => None,
                Some(parent_id) => {
                    let Some(parent) = batch_conn(conn, parent_id).await? else {
                        return Err(DbError::internal(format!(
                            "merge queue parent batch {parent_id} does not exist"
                        )));
                    };
                    if parent.project_id != batch.project_id {
                        return Ok(BatchAssembly::Refused(
                            "the parent batch belongs to another project".into(),
                        ));
                    }
                    if parent.state != BatchState::VerifyingSurvivors {
                        return Ok(BatchAssembly::Refused(format!(
                            "the parent batch is {}, not verifying survivors",
                            parent.state.as_str()
                        )));
                    }
                    if parent.base_sha != batch.base_sha {
                        return Ok(BatchAssembly::Refused(format!(
                            "a recovery batch runs on its parent's base {}, not {}",
                            parent.base_sha, batch.base_sha
                        )));
                    }
                    Some(parent)
                }
            };
            let (want_state, want_owner) = match &parent {
                None => (EntryState::Queued, None),
                Some(parent) => (EntryState::Batched, Some(parent.id.as_str())),
            };
            let mut claimed = Vec::with_capacity(batch.entry_ids.len());
            for entry_id in &batch.entry_ids {
                let stale = |reason: String| {
                    Ok(BatchAssembly::Stale {
                        entry_id: entry_id.clone(),
                        reason,
                    })
                };
                if claimed.iter().any(|e: &QueueEntry| e.id == *entry_id) {
                    return stale("entry is named twice".into());
                }
                let Some(entry) = entry_conn(conn, entry_id).await? else {
                    return stale("no such entry".into());
                };
                if entry.project_id != batch.project_id {
                    return stale("entry belongs to another project".into());
                }
                if entry.state != want_state || entry.owner_batch_id.as_deref() != want_owner {
                    return stale(format!(
                        "entry is {} held by {}",
                        entry.state.as_str(),
                        entry.owner_batch_id.as_deref().unwrap_or("no batch")
                    ));
                }
                claimed.push(entry);
            }
            let id = uuid::Uuid::new_v4().to_string();
            conn.execute(
                "INSERT INTO merge_queue_batches (id, project_id, pool, purpose, \
                 parent_batch_id, incident_ref, base_sha, state, created_at_ms, state_since_ms, \
                 updated_ms) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 'queued', ?8, ?8, ?8)",
                vec![
                    text(&id),
                    text(&batch.project_id),
                    text(batch.pool.as_str()),
                    text(batch.purpose.as_str()),
                    opt_text(batch.parent_batch_id.as_deref()),
                    opt_text(batch.incident_ref.as_deref()),
                    text(&batch.base_sha),
                    Value::Integer(batch.now_ms),
                ],
            )
            .await?;
            for (position, entry) in claimed.iter().enumerate() {
                conn.execute(
                    "INSERT INTO merge_queue_batch_members (batch_id, entry_id, project_id, \
                     position) VALUES (?1, ?2, ?3, ?4)",
                    vec![
                        text(&id),
                        text(&entry.id),
                        text(&batch.project_id),
                        Value::Integer(position as i64),
                    ],
                )
                .await?;
                if batch.purpose != BatchPurpose::RecoveryProbe {
                    set_entry_state_conn(
                        conn,
                        entry,
                        EntryState::Batched,
                        Some(&id),
                        Some(batch.purpose.as_str()),
                        batch.now_ms,
                    )
                    .await?;
                }
            }
            record_event_conn(
                conn,
                &batch.project_id,
                "batch",
                &id,
                None,
                BatchState::Queued.as_str(),
                None,
                Some(batch.purpose.as_str()),
                batch.now_ms,
            )
            .await?;
            Ok(BatchAssembly::Created(id))
        })
    })
    .await
}

/// Apply a fenced transition, with its member dispositions, event and outbox
/// items, in one transaction.
pub async fn transition_batch(db: &LocalDb, transition: &BatchTransition) -> DbResult<Fenced> {
    transition_batch_with_cap(db, transition, None).await
}

pub async fn transition_batch_with_cap(
    db: &LocalDb,
    transition: &BatchTransition,
    batch_cap: Option<i64>,
) -> DbResult<Fenced> {
    let transition = transition.clone();
    db.write(move |conn| {
        let t = transition.clone();
        Box::pin(async move {
            let Some(batch) = batch_conn(conn, &t.batch_id).await? else {
                return Ok(Fenced::Unknown);
            };
            if batch.claim_generation != t.expected_generation {
                return Ok(Fenced::Lost {
                    generation: batch.claim_generation,
                    state: batch.state,
                });
            }
            if !batch.state.can_become(t.to) {
                return Ok(Fenced::Illegal {
                    from: batch.state,
                    to: t.to,
                });
            }
            if batch.candidate_sha.is_none() {
                match t.to {
                    BatchState::Running => {
                        return Ok(Fenced::Refused(
                            "a batch runs only a sealed candidate".into(),
                        ))
                    }
                    BatchState::Landed => {
                        return Ok(Fenced::Refused(
                            "a batch lands only a sealed candidate".into(),
                        ))
                    }
                    _ => {}
                }
            }
            if batch.purpose == BatchPurpose::RecoveryProbe {
                if matches!(t.to, BatchState::Landed | BatchState::VerifyingSurvivors) {
                    return Ok(Fenced::Refused(format!(
                        "a recovery probe is evidence, never {}",
                        t.to.as_str()
                    )));
                }
                if !t.entries.is_empty() {
                    return Ok(Fenced::Refused("a recovery probe settles no entry".into()));
                }
            }
            let mut settling: Vec<(QueueEntry, EntryDisposition)> =
                Vec::with_capacity(t.entries.len());
            for (entry_id, disposition) in &t.entries {
                if settling.iter().any(|(e, _)| e.id == *entry_id) {
                    return Ok(Fenced::Refused(format!(
                        "entry {entry_id} is settled twice"
                    )));
                }
                let held = entry_conn(conn, entry_id).await?.filter(|entry| {
                    entry.state == EntryState::Batched
                        && entry.owner_batch_id.as_deref() == Some(batch.id.as_str())
                });
                let Some(entry) = held else {
                    return Ok(Fenced::EntryNotHeld {
                        entry_id: entry_id.clone(),
                    });
                };
                settling.push((entry, *disposition));
            }
            for (entry, disposition) in &settling {
                if *disposition == EntryDisposition::Escalated
                    && (batch.purpose != BatchPurpose::Ordinary
                        || t.to != BatchState::Aborted
                        || !t.incident.as_ref().is_some_and(|update| {
                            update.escalate && update.attach.contains(&entry.id)
                        })
                        || !t
                            .outbox
                            .iter()
                            .any(|item| item.kind == ESCALATION && item.subject_id == entry.id))
                {
                    return Ok(Fenced::Refused(format!(
                        "{} needs an aborted ordinary batch, an escalated incident and a notice",
                        entry.id
                    )));
                }
                if *disposition != EntryDisposition::Ejected {
                    continue;
                }
                if t.to != BatchState::Ejected {
                    return Ok(Fenced::Refused(format!(
                        "{} is ejected only as its batch ends ejected",
                        entry.id
                    )));
                }
            }
            let lands = |entry: &str| {
                settling.iter().any(|(held, disposition)| {
                    held.id == entry && *disposition == EntryDisposition::Landed
                })
            };
            if t.to == BatchState::Landed {
                for member in member_ids_conn(conn, &batch.id).await? {
                    if !lands(&member) {
                        return Ok(Fenced::Refused(format!(
                            "a batch lands only with every member it sealed: {member} does not \
                             land here"
                        )));
                    }
                }
            } else if let Some((entry, _)) = settling
                .iter()
                .find(|(_, disposition)| *disposition == EntryDisposition::Landed)
            {
                return Ok(Fenced::Refused(format!(
                    "{} lands only as its batch lands",
                    entry.id
                )));
            }
            let ejected: Vec<&str> = settling
                .iter()
                .filter(|(_, disposition)| *disposition == EntryDisposition::Ejected)
                .map(|(entry, _)| entry.id.as_str())
                .collect();
            if !ejected.is_empty() {
                if let Some(why) = ejection_unwitnessed(conn, &batch, &ejected).await? {
                    return Ok(Fenced::Refused(why));
                }
            }
            for item in &t.outbox {
                if item.kind == CONFIRMED_EJECTION
                    && !settling.iter().any(|(entry, disposition)| {
                        entry.id == item.subject_id && *disposition == EntryDisposition::Ejected
                    })
                {
                    return Ok(Fenced::Refused(format!(
                        "a confirmed ejection of {} is owed only by the transition that ejects it",
                        item.subject_id
                    )));
                }
            }
            if t.to.is_terminal() {
                let mut rows = conn
                    .query(
                        "SELECT id FROM merge_queue_entries \
                         WHERE owner_batch_id = ?1 AND state = 'batched' ORDER BY id",
                        vec![text(&batch.id)],
                    )
                    .await?;
                while let Some(row) = rows.next().await? {
                    let held = row.text(0)?;
                    if !settling.iter().any(|(e, _)| e.id == held) {
                        return Ok(Fenced::Refused(format!(
                            "the batch still holds entry {held}: a batch ends only once every \
                             entry it holds is settled or handed to a survivor batch"
                        )));
                    }
                }
            }
            let generation = batch.claim_generation + 1;
            let finished = t.to.is_terminal().then_some(t.now_ms);
            let moved = t.to != batch.state;
            conn.execute(
                "UPDATE merge_queue_batches SET state = ?1, wait = ?2, state_reason = ?3, \
                 claim_generation = ?4, updated_ms = ?5, \
                 state_since_ms = CASE WHEN ?6 THEN ?5 ELSE state_since_ms END, \
                 finished_at_ms = ?7 WHERE id = ?8 AND claim_generation = ?9",
                vec![
                    text(t.to.as_str()),
                    opt_text(t.wait.map(BatchWait::as_str)),
                    opt_text(t.reason.as_deref()),
                    Value::Integer(generation),
                    Value::Integer(t.now_ms),
                    Value::Integer(i64::from(moved)),
                    finished.map_or(Value::Null, Value::Integer),
                    text(&batch.id),
                    Value::Integer(batch.claim_generation),
                ],
            )
            .await?;
            record_event_conn(
                conn,
                &batch.project_id,
                "batch",
                &batch.id,
                Some(batch.state.as_str()),
                t.to.as_str(),
                t.wait.map(BatchWait::as_str),
                t.reason.as_deref(),
                t.now_ms,
            )
            .await?;
            for (entry, disposition) in &settling {
                set_entry_state_conn(
                    conn,
                    entry,
                    disposition.state(),
                    None,
                    Some(&batch.id),
                    t.now_ms,
                )
                .await?;
            }
            if let Some(cap) = batch_cap {
                set_batch_cap_conn(conn, &batch.project_id, cap, t.now_ms).await?;
            }
            for item in &t.outbox {
                enqueue_outbox_conn(conn, &batch.project_id, item, t.now_ms).await?;
            }
            if let Some(update) = &t.incident {
                for _ in 0..update.rounds {
                    conn.execute(
                        INCIDENT_ROUND_SQL,
                        vec![
                            Value::Integer(t.now_ms),
                            text(&update.incident_id),
                            Value::Integer(update.window_ms),
                        ],
                    )
                    .await?;
                }
                if update.escalate {
                    conn.execute(
                        INCIDENT_SETTLE_SQL,
                        vec![
                            text(IncidentState::Escalated.as_str()),
                            Value::Integer(t.now_ms),
                            text(&update.incident_id),
                        ],
                    )
                    .await?;
                }
                for entry_id in &update.attach {
                    conn.execute(
                        "UPDATE merge_queue_entries SET incident_ref = ?1, updated_ms = ?2 \
                         WHERE id = ?3",
                        vec![
                            text(&update.incident_id),
                            Value::Integer(t.now_ms),
                            text(entry_id),
                        ],
                    )
                    .await?;
                }
            }
            Ok(Fenced::Applied { generation })
        })
    })
    .await
}

/// Record the sealed candidate a queued batch will run and publish. A batch
/// seals once: the candidate it is checked on is the one it publishes.
pub async fn seal_candidate(
    db: &LocalDb,
    batch_id: &str,
    expected_generation: i64,
    candidate_sha: &str,
    tree_oid: &str,
    sealed_json: &str,
    now_ms: i64,
) -> DbResult<Fenced> {
    let (batch_id, candidate_sha, tree_oid, sealed_json) = (
        batch_id.to_string(),
        candidate_sha.to_string(),
        tree_oid.to_string(),
        sealed_json.to_string(),
    );
    db.write(move |conn| {
        let (batch_id, candidate_sha, tree_oid, sealed_json) = (
            batch_id.clone(),
            candidate_sha.clone(),
            tree_oid.clone(),
            sealed_json.clone(),
        );
        Box::pin(async move {
            let Some(batch) = batch_conn(conn, &batch_id).await? else {
                return Ok(Fenced::Unknown);
            };
            if batch.claim_generation != expected_generation {
                return Ok(Fenced::Lost {
                    generation: batch.claim_generation,
                    state: batch.state,
                });
            }
            if batch.state != BatchState::Queued || batch.candidate_sha.is_some() {
                return Ok(Fenced::Refused(format!(
                    "a batch seals once, while queued; this one is {}{}",
                    batch.state.as_str(),
                    if batch.candidate_sha.is_some() {
                        " and sealed"
                    } else {
                        ""
                    }
                )));
            }
            let generation = batch.claim_generation + 1;
            conn.execute(
                "UPDATE merge_queue_batches SET candidate_sha = ?1, tree_oid = ?2, \
                 sealed_json = ?3, claim_generation = ?4, updated_ms = ?5 \
                 WHERE id = ?6 AND claim_generation = ?7",
                vec![
                    text(&candidate_sha),
                    text(&tree_oid),
                    text(&sealed_json),
                    Value::Integer(generation),
                    Value::Integer(now_ms),
                    text(&batch.id),
                    Value::Integer(batch.claim_generation),
                ],
            )
            .await?;
            announce_changed(conn, &batch.project_id);
            Ok(Fenced::Applied { generation })
        })
    })
    .await
}

pub async fn get_entry(db: &LocalDb, entry_id: &str) -> DbResult<Option<QueueEntry>> {
    db.query_opt(
        format!("SELECT {ENTRY_COLUMNS} FROM merge_queue_entries WHERE id = ?1"),
        vec![text(entry_id)],
        map_entry,
    )
    .await
}

/// The issue's active entry. At most one exists: `check_in_tx` keys the
/// active entry by issue, since an issue has one PR at a time.
pub async fn active_entry_for_issue_conn(
    conn: &TrackedConnection,
    issue_id: &str,
) -> DbResult<Option<QueueEntry>> {
    let mut rows = conn
        .query(
            format!(
                "SELECT {ENTRY_COLUMNS} FROM merge_queue_entries \
                 WHERE issue_id = ?1 AND state IN ('queued', 'batched') LIMIT 1"
            ),
            vec![text(issue_id)],
        )
        .await?;
    rows.next().await?.map(|row| map_entry(&row)).transpose()
}

pub async fn active_entry_for_issue(db: &LocalDb, issue_id: &str) -> DbResult<Option<QueueEntry>> {
    db.query_opt(
        format!(
            "SELECT {ENTRY_COLUMNS} FROM merge_queue_entries \
             WHERE issue_id = ?1 AND state IN ('queued', 'batched') LIMIT 1"
        ),
        vec![text(issue_id)],
        map_entry,
    )
    .await
}

pub async fn get_entry_conn(
    conn: &TrackedConnection,
    entry_id: &str,
) -> DbResult<Option<QueueEntry>> {
    entry_conn(conn, entry_id).await
}

/// A project's active entries, oldest check-in first.
pub async fn active_entries(db: &LocalDb, project_id: &str) -> DbResult<Vec<QueueEntry>> {
    db.query_all(
        format!(
            "SELECT {ENTRY_COLUMNS} FROM merge_queue_entries \
             WHERE project_id = ?1 AND state IN ('queued', 'batched') \
             ORDER BY checked_in_at_ms, id"
        ),
        vec![text(project_id)],
        map_entry,
    )
    .await
}

pub async fn get_batch(db: &LocalDb, batch_id: &str) -> DbResult<Option<QueueBatch>> {
    db.query_opt(
        format!("SELECT {BATCH_COLUMNS} FROM merge_queue_batches WHERE id = ?1"),
        vec![text(batch_id)],
        map_batch,
    )
    .await
}

pub struct TerminalEvent {
    pub is_batch: bool,
    pub subject_id: String,
    pub outcome: String,
    pub reason: Option<String>,
    pub at_ms: i64,
    pub batch_id: Option<String>,
}

pub async fn recent_terminal_events(
    db: &LocalDb,
    project_id: &str,
) -> DbResult<Vec<TerminalEvent>> {
    db.query_all(
        "SELECT subject_kind, subject_id, to_state, reason, at_ms,
                (SELECT m.batch_id FROM merge_queue_batch_members m
                   WHERE m.entry_id = ev.subject_id AND m.batch_id = ev.reason),
                (SELECT b.state_reason FROM merge_queue_batches b WHERE b.id = ev.reason AND b.project_id = ev.project_id)
           FROM merge_queue_events ev
          WHERE project_id = ?1
            AND ((subject_kind = 'entry' AND to_state IN ('landed', 'ejected', 'withdrawn'))
              OR (subject_kind = 'batch' AND to_state = 'aborted'))
          ORDER BY at_ms DESC, id DESC LIMIT 12",
        vec![text(project_id)],
        |row| {
            let batch_id = row.opt_text(5)?;
            Ok(TerminalEvent {
                is_batch: row.text(0)? == "batch",
                subject_id: row.text(1)?,
                outcome: row.text(2)?,
                reason: if batch_id.is_none() {
                    row.opt_text(3)?
                } else {
                    row.opt_text(6)?
                },
                at_ms: row.i64(4)?,
                batch_id,
            })
        },
    )
    .await
}

pub async fn active_incidents(db: &LocalDb, project_id: &str) -> DbResult<Vec<QueueIncident>> {
    db.query_all(
        format!("SELECT {INCIDENT_COLUMNS} FROM merge_queue_incidents
                 WHERE project_id = ?1 AND state IN ('open', 'escalated') ORDER BY opened_at_ms, id"),
        vec![text(project_id)],
        map_incident,
    ).await
}

/// A project's live batches, oldest first.
pub async fn live_batches(db: &LocalDb, project_id: &str) -> DbResult<Vec<QueueBatch>> {
    db.query_all(
        format!(
            "SELECT {BATCH_COLUMNS} FROM merge_queue_batches \
             WHERE project_id = ?1 AND state IN ('queued', 'running', 'verifying_survivors') \
             ORDER BY created_at_ms, id"
        ),
        vec![text(project_id)],
        map_batch,
    )
    .await
}

/// A batch's member entry ids in candidate order.
pub async fn batch_members(db: &LocalDb, batch_id: &str) -> DbResult<Vec<String>> {
    db.query_all(
        "SELECT entry_id FROM merge_queue_batch_members WHERE batch_id = ?1 ORDER BY position",
        vec![text(batch_id)],
        |row| row.text(0),
    )
    .await
}

/// Record the check request filed for one of a batch's sealed lanes. A lane
/// keeps the first request recorded for it, so a replayed filing returns the
/// request already persisted rather than a second one.
pub async fn record_lane_request(
    db: &LocalDb,
    batch_id: &str,
    lane_key: &str,
    check_request_id: &str,
    now_ms: i64,
) -> DbResult<String> {
    let (batch_id, lane_key, request) = (
        batch_id.to_string(),
        lane_key.to_string(),
        check_request_id.to_string(),
    );
    db.write(move |conn| {
        let (batch_id, lane_key, request) = (batch_id.clone(), lane_key.clone(), request.clone());
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT check_request_id FROM merge_queue_batch_lanes \
                     WHERE batch_id = ?1 AND lane_key = ?2",
                    vec![text(&batch_id), text(&lane_key)],
                )
                .await?;
            if let Some(row) = rows.next().await? {
                if let Some(existing) = row.opt_text(0)? {
                    return Ok(existing);
                }
            }
            drop(rows);
            let Some(batch) = batch_conn(conn, &batch_id).await? else {
                return Err(DbError::internal(format!("no merge queue batch {batch_id}")));
            };
            conn.execute(
                "INSERT INTO merge_queue_batch_lanes (batch_id, lane_key, project_id, \
                 check_request_id, created_at_ms) VALUES (?1, ?2, ?3, ?4, ?5) \
                 ON CONFLICT(batch_id, lane_key) DO UPDATE SET check_request_id = excluded.check_request_id",
                vec![
                    text(&batch_id),
                    text(&lane_key),
                    text(&batch.project_id),
                    text(&request),
                    Value::Integer(now_ms),
                ],
            )
            .await?;
            announce_changed(conn, &batch.project_id);
            Ok(request)
        })
    })
    .await
}

/// Record the observation that settled a lane. False when the lane has no
/// request or already settled with another observation.
pub async fn settle_lane(
    db: &LocalDb,
    batch_id: &str,
    lane_key: &str,
    observation_id: &str,
    now_ms: i64,
) -> DbResult<bool> {
    let changed = write_project_change(
        db,
        "UPDATE merge_queue_batch_lanes SET observation_id = ?1, settled_at_ms = ?2 \
             WHERE batch_id = ?3 AND lane_key = ?4 AND check_request_id IS NOT NULL \
               AND (observation_id IS NULL OR observation_id = ?1)",
        vec![
            text(observation_id),
            Value::Integer(now_ms),
            text(batch_id),
            text(lane_key),
        ],
    )
    .await?;
    Ok(changed == 1)
}

/// A batch's lanes: key, request and settling observation.
pub async fn batch_lanes(
    db: &LocalDb,
    batch_id: &str,
) -> DbResult<Vec<(String, Option<String>, Option<String>)>> {
    db.query_all(
        "SELECT lane_key, check_request_id, observation_id FROM merge_queue_batch_lanes \
         WHERE batch_id = ?1 ORDER BY lane_key",
        vec![text(batch_id)],
        |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
    )
    .await
}

/// Outbox items due at `now_ms`, oldest first.
pub async fn due_outbox(db: &LocalDb, now_ms: i64, limit: usize) -> DbResult<Vec<OutboxItem>> {
    db.query_all(
        "SELECT id, project_id, dedupe_key, kind, subject_id, payload_json, attempts \
         FROM merge_queue_outbox WHERE delivered_at_ms IS NULL AND next_attempt_ms <= ?1 \
         ORDER BY next_attempt_ms, id LIMIT ?2",
        vec![
            Value::Integer(now_ms),
            Value::Integer(super::sql_limit(Some(limit))),
        ],
        |row| {
            Ok(OutboxItem {
                id: row.i64(0)?,
                project_id: row.text(1)?,
                dedupe_key: row.text(2)?,
                kind: row.text(3)?,
                subject_id: row.text(4)?,
                payload_json: row.text(5)?,
                attempts: row.i64(6)?,
            })
        },
    )
    .await
}

/// Mark the outbox item `dedupe_key` of `project_id` delivered, for an effect
/// delivered eagerly by the writer that owed it. Idempotent.
pub async fn mark_outbox_delivered_by_key(
    db: &LocalDb,
    project_id: &str,
    dedupe_key: &str,
    now_ms: i64,
) -> DbResult<()> {
    db.execute(
        "UPDATE merge_queue_outbox SET delivered_at_ms = ?1, attempts = attempts + 1 \
         WHERE project_id = ?2 AND dedupe_key = ?3 AND delivered_at_ms IS NULL",
        vec![Value::Integer(now_ms), text(project_id), text(dedupe_key)],
    )
    .await?;
    Ok(())
}

/// Mark an outbox item delivered. Idempotent.
pub async fn mark_outbox_delivered(db: &LocalDb, id: i64, now_ms: i64) -> DbResult<()> {
    db.execute(
        "UPDATE merge_queue_outbox SET delivered_at_ms = ?1, attempts = attempts + 1 \
         WHERE id = ?2 AND delivered_at_ms IS NULL",
        vec![Value::Integer(now_ms), Value::Integer(id)],
    )
    .await?;
    Ok(())
}

/// Record a failed delivery attempt and when to try again.
pub async fn defer_outbox(
    db: &LocalDb,
    id: i64,
    error: &str,
    next_attempt_ms: i64,
) -> DbResult<()> {
    db.execute(
        "UPDATE merge_queue_outbox SET attempts = attempts + 1, last_error = ?1, \
         next_attempt_ms = ?2 WHERE id = ?3 AND delivered_at_ms IS NULL",
        vec![
            text(error),
            Value::Integer(next_attempt_ms),
            Value::Integer(id),
        ],
    )
    .await?;
    Ok(())
}

/// The project's persisted ordinary batch-size cap, if one was ever set.
pub async fn batch_cap(db: &LocalDb, project_id: &str) -> DbResult<Option<i64>> {
    db.query_opt(
        "SELECT batch_cap FROM merge_queue_project_state WHERE project_id = ?1",
        vec![text(project_id)],
        |row| row.i64(0),
    )
    .await
}

pub async fn set_batch_cap(db: &LocalDb, project_id: &str, cap: i64, now_ms: i64) -> DbResult<()> {
    let project_id = project_id.to_owned();
    db.write(move |conn| {
        let project_id = project_id.clone();
        Box::pin(async move { set_batch_cap_conn(conn, &project_id, cap, now_ms).await })
    })
    .await
}

async fn set_batch_cap_conn(
    conn: &TrackedConnection,
    project_id: &str,
    cap: i64,
    now_ms: i64,
) -> DbResult<()> {
    conn.execute(
        "INSERT INTO merge_queue_project_state (project_id, batch_cap, updated_ms) \
         VALUES (?1, ?2, ?3) ON CONFLICT(project_id) DO UPDATE SET \
         batch_cap = excluded.batch_cap, updated_ms = excluded.updated_ms",
        vec![
            text(project_id),
            Value::Integer(cap),
            Value::Integer(now_ms),
        ],
    )
    .await?;
    announce_changed(conn, project_id);
    Ok(())
}

/// Put an active entry in `wait`, or take it out of any with `None`.
/// `base_sha` is the base a `base_red` wait holds it off, and is cleared with
/// any other wait. A change starts the wait's clock, clears its last notice,
/// and appends an entry event naming the wait; setting the wait (and base) it
/// already stands in changes nothing. False when the entry is unknown or no
/// longer active.
pub async fn set_entry_wait(
    db: &LocalDb,
    entry_id: &str,
    wait: Option<EntryWait>,
    base_sha: Option<&str>,
    now_ms: i64,
) -> DbResult<bool> {
    let (entry_id, base_sha) = (entry_id.to_string(), base_sha.map(str::to_string));
    db.write(move |conn| {
        let (entry_id, base_sha) = (entry_id.clone(), base_sha.clone());
        Box::pin(async move {
            let Some(entry) = entry_conn(conn, &entry_id).await? else {
                return Ok(false);
            };
            if !entry.state.is_active() {
                return Ok(false);
            }
            set_entry_wait_conn(conn, &entry, wait, base_sha.as_deref(), now_ms).await?;
            Ok(true)
        })
    })
    .await
}

async fn set_entry_wait_conn(
    conn: &TrackedConnection,
    entry: &QueueEntry,
    wait: Option<EntryWait>,
    base_sha: Option<&str>,
    now_ms: i64,
) -> DbResult<()> {
    if entry.wait == wait && entry.wait_base_sha.as_deref() == base_sha {
        return Ok(());
    }
    conn.execute(
        "UPDATE merge_queue_entries SET wait = ?1, wait_since_ms = ?2, wait_notified_ms = NULL, \
         updated_ms = ?3, wait_base_sha = ?5 WHERE id = ?4",
        vec![
            opt_text(wait.map(EntryWait::as_str)),
            wait.map_or(Value::Null, |_| Value::Integer(now_ms)),
            Value::Integer(now_ms),
            text(&entry.id),
            opt_text(base_sha),
        ],
    )
    .await?;
    record_event_conn(
        conn,
        &entry.project_id,
        "entry",
        &entry.id,
        Some(entry.state.as_str()),
        entry.state.as_str(),
        wait.map(EntryWait::as_str),
        Some("wait"),
        now_ms,
    )
    .await
}

/// Stand every active entry of a project in the policy-blocked wait, in one
/// transaction. Rows are neither withdrawn nor re-authorized: each keeps its
/// frozen authorization for when the policy lets the queue land again.
/// Returns how many entries moved into the wait.
pub async fn mark_policy_blocked(db: &LocalDb, project_id: &str, now_ms: i64) -> DbResult<usize> {
    let project_id = project_id.to_string();
    db.write(move |conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    format!(
                        "SELECT {ENTRY_COLUMNS} FROM merge_queue_entries \
                         WHERE project_id = ?1 AND state IN ('queued', 'batched') \
                         ORDER BY checked_in_at_ms, id"
                    ),
                    vec![text(&project_id)],
                )
                .await?;
            let mut entries = Vec::new();
            while let Some(row) = rows.next().await? {
                entries.push(map_entry(&row)?);
            }
            drop(rows);
            let mut moved = 0;
            for entry in entries {
                if entry.wait != Some(EntryWait::PolicyBlocked) {
                    set_entry_wait_conn(conn, &entry, Some(EntryWait::PolicyBlocked), None, now_ms)
                        .await?;
                    moved += 1;
                }
            }
            Ok(moved)
        })
    })
    .await
}

/// Eject a queued entry at `expected_head` before any batch holds it, owing
/// `outbox` (its `confirmed_ejection`) in the same transaction. A queued head
/// is ejected only on a contrast it carries alone: its own head conflicts
/// with the exact base, or its own commit breaks a bound-identifier rule
/// against it. `reason` is recorded as the entry's state reason. False, with
/// nothing written, when the entry is unknown, no longer queued or at another
/// head.
pub async fn eject_queued(
    db: &LocalDb,
    entry_id: &str,
    expected_head: &str,
    reason: &str,
    outbox: &NewOutboxItem,
    now_ms: i64,
) -> DbResult<bool> {
    if outbox.kind != CONFIRMED_EJECTION || outbox.subject_id != entry_id {
        return Err(DbError::internal(format!(
            "ejecting queued entry {entry_id} owes only its own confirmed ejection, not a {} of {}",
            outbox.kind, outbox.subject_id
        )));
    }
    let (entry_id, expected_head, reason, outbox) = (
        entry_id.to_string(),
        expected_head.to_string(),
        reason.to_string(),
        outbox.clone(),
    );
    db.write(move |conn| {
        let (entry_id, expected_head, reason, outbox) = (
            entry_id.clone(),
            expected_head.clone(),
            reason.clone(),
            outbox.clone(),
        );
        Box::pin(async move {
            let Some(entry) = entry_conn(conn, &entry_id).await? else {
                return Ok(false);
            };
            if entry.state != EntryState::Queued || entry.head_sha != expected_head {
                return Ok(false);
            }
            set_entry_state_conn(
                conn,
                &entry,
                EntryState::Ejected,
                None,
                Some(&reason),
                now_ms,
            )
            .await?;
            enqueue_outbox_conn(conn, &entry.project_id, &outbox, now_ms).await?;
            Ok(true)
        })
    })
    .await
}

pub const PROTECTED_RISK_REASON: &str = "protected verification boundary";

pub async fn set_entry_scope(
    db: &LocalDb,
    entry_id: &str,
    scope_json: &str,
    protected_risk: bool,
    now_ms: i64,
) -> DbResult<bool> {
    let changed = write_project_change(
        db,
            "UPDATE merge_queue_entries SET scope_json = ?1, updated_ms = ?2, \
             risk_reason = CASE WHEN ?4 = 1 AND risk_tier = 'ordinary' THEN ?5 ELSE risk_reason END, \
             risk_tier = CASE WHEN ?4 = 1 THEN 'high' ELSE risk_tier END \
             WHERE id = ?3 AND state = 'queued'",
            vec![text(scope_json), Value::Integer(now_ms), text(entry_id), Value::Integer(i64::from(protected_risk)), text(PROTECTED_RISK_REASON)],
        )
        .await?;
    Ok(changed == 1)
}

/// Every batch started under `parent_id`, live or finished, oldest first.
pub async fn child_batches(db: &LocalDb, parent_id: &str) -> DbResult<Vec<QueueBatch>> {
    db.query_all(
        format!(
            "SELECT {BATCH_COLUMNS} FROM merge_queue_batches WHERE parent_batch_id = ?1 \
             ORDER BY created_at_ms, id"
        ),
        vec![text(parent_id)],
        map_batch,
    )
    .await
}

/// `project_id`'s outbox items due at `now_ms` that may deliver now, oldest
/// first. `phases` orders a batch's follow-ups by kind: an item whose kind
/// has a phase is held back while an undelivered item of a lower phase names
/// the same `batchId`. Both filters apply before `limit`, so another
/// project's backlog or held-back follow-ups never fill the page.
pub async fn due_outbox_for(
    db: &LocalDb,
    project_id: &str,
    now_ms: i64,
    limit: usize,
    phases: &[(&str, i64)],
) -> DbResult<Vec<OutboxItem>> {
    let mut params = vec![
        text(project_id),
        Value::Integer(now_ms),
        Value::Integer(super::sql_limit(Some(limit))),
    ];
    let phase_of = |alias: &str| {
        if phases.is_empty() {
            return "NULL".to_string();
        }
        let arms: String = (0..phases.len())
            .map(|i| format!(" WHEN ?{} THEN ?{}", 4 + 2 * i, 5 + 2 * i))
            .collect();
        format!("(CASE {alias}.kind{arms} END)")
    };
    for (kind, phase) in phases {
        params.push(text(kind));
        params.push(Value::Integer(*phase));
    }
    db.query_all(
        format!(
            "SELECT o.id, o.project_id, o.dedupe_key, o.kind, o.subject_id, o.payload_json, \
                    o.attempts \
               FROM merge_queue_outbox o \
              WHERE o.project_id = ?1 AND o.delivered_at_ms IS NULL AND o.next_attempt_ms <= ?2 \
                AND NOT EXISTS (SELECT 1 FROM merge_queue_outbox e \
                                 WHERE e.project_id = o.project_id AND e.delivered_at_ms IS NULL \
                                   AND e.id <> o.id \
                                   AND json_extract(e.payload_json, '$.batchId') = \
                                       json_extract(o.payload_json, '$.batchId') \
                                   AND {} < {}) \
              ORDER BY o.next_attempt_ms, o.id LIMIT ?3",
            phase_of("e"),
            phase_of("o")
        ),
        params,
        |row| {
            Ok(OutboxItem {
                id: row.i64(0)?,
                project_id: row.text(1)?,
                dedupe_key: row.text(2)?,
                kind: row.text(3)?,
                subject_id: row.text(4)?,
                payload_json: row.text(5)?,
                attempts: row.i64(6)?,
            })
        },
    )
    .await
}

/// One time a batch handed an entry back to the queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Requeue {
    pub batch_id: String,
    /// The reason the batch ended with, when it has ended.
    pub batch_reason: Option<String>,
    pub at_ms: i64,
}

/// Every time a batch requeued `entry_id`, oldest first, with the reason that
/// batch ended with: the entry's `batched → queued` events, whose reason is
/// the batch, joined to that batch's terminal event.
pub async fn requeue_history(db: &LocalDb, entry_id: &str) -> DbResult<Vec<Requeue>> {
    db.query_all(
        "SELECT e.reason, \
                (SELECT b.reason FROM merge_queue_events b \
                  WHERE b.subject_kind = 'batch' AND b.subject_id = e.reason \
                    AND b.to_state IN ('landed', 'ejected', 'aborted') \
                  ORDER BY b.id DESC LIMIT 1), \
                e.at_ms \
           FROM merge_queue_events e \
          WHERE e.subject_kind = 'entry' AND e.subject_id = ?1 \
            AND e.from_state = 'batched' AND e.to_state = 'queued' AND e.reason IS NOT NULL \
          ORDER BY e.id",
        vec![text(entry_id)],
        |row| {
            Ok(Requeue {
                batch_id: row.text(0)?,
                batch_reason: row.opt_text(1)?,
                at_ms: row.i64(2)?,
            })
        },
    )
    .await
}

/// Record that `entry_ids` were ejected under (or inherit) `incident_id`.
pub async fn attach_incident(
    db: &LocalDb,
    entry_ids: &[String],
    incident_id: &str,
    now_ms: i64,
) -> DbResult<()> {
    let (entry_ids, incident_id) = (entry_ids.to_vec(), incident_id.to_string());
    db.write(move |conn| {
        let (entry_ids, incident_id) = (entry_ids.clone(), incident_id.clone());
        Box::pin(async move {
            for entry_id in &entry_ids {
                announce_returned_projects(
                    conn,
                    "UPDATE merge_queue_entries SET incident_ref = ?1, updated_ms = ?2 \
                     WHERE id = ?3 RETURNING project_id",
                    vec![text(&incident_id), Value::Integer(now_ms), text(entry_id)],
                )
                .await?;
            }
            Ok(())
        })
    })
    .await
}

pub async fn mark_wait_notified(
    db: &LocalDb,
    entry_id: &str,
    wait: EntryWait,
    now_ms: i64,
) -> DbResult<bool> {
    let changed = write_project_change(
        db,
        "UPDATE merge_queue_entries SET wait_notified_ms = ?1 WHERE id = ?2 AND wait = ?3 \
         AND (wait_notified_ms IS NULL OR wait_notified_ms < ?1)",
        vec![Value::Integer(now_ms), text(entry_id), text(wait.as_str())],
    )
    .await?;
    Ok(changed == 1)
}

/// One recovery incident: the breaker's persisted count of fix rounds spent
/// on a failure signature.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueIncident {
    pub id: String,
    pub project_id: String,
    pub signature_json: String,
    pub opened_at_ms: i64,
    pub rounds: i64,
    pub state: IncidentState,
    pub escalated_at_ms: Option<i64>,
    pub updated_ms: i64,
    /// The tentative attribution: entries the red was matched to, with the
    /// identities that matched them.
    pub suspects_json: Option<String>,
    /// When the breaker's current window of rounds began.
    pub window_started_ms: Option<i64>,
}

const INCIDENT_COLUMNS: &str = "id, project_id, signature_json, opened_at_ms, rounds, state, \
     escalated_at_ms, updated_ms, suspects_json, window_started_ms";

fn map_incident(row: &turso::Row) -> DbResult<QueueIncident> {
    Ok(QueueIncident {
        id: row.text(0)?,
        project_id: row.text(1)?,
        signature_json: row.text(2)?,
        opened_at_ms: row.i64(3)?,
        rounds: row.i64(4)?,
        state: IncidentState::parse(&row.text(5)?)?,
        escalated_at_ms: row.opt_i64(6)?,
        updated_ms: row.i64(7)?,
        suspects_json: row.opt_text(8)?,
        window_started_ms: row.opt_i64(9)?,
    })
}

/// Open an incident on `signature_json` with no rounds spent.
pub async fn open_incident(
    db: &LocalDb,
    project_id: &str,
    signature_json: &str,
    now_ms: i64,
) -> DbResult<String> {
    let id = uuid::Uuid::new_v4().to_string();
    write_project_change(
        db,
        "INSERT INTO merge_queue_incidents (id, project_id, signature_json, opened_at_ms, rounds, \
         state, updated_ms) VALUES (?1, ?2, ?3, ?4, 0, 'open', ?4)",
        vec![
            text(&id),
            text(project_id),
            text(signature_json),
            Value::Integer(now_ms),
        ],
    )
    .await?;
    Ok(id)
}

pub async fn get_incident(db: &LocalDb, incident_id: &str) -> DbResult<Option<QueueIncident>> {
    db.query_opt(
        format!("SELECT {INCIDENT_COLUMNS} FROM merge_queue_incidents WHERE id = ?1"),
        vec![text(incident_id)],
        map_incident,
    )
    .await
}

/// A project's open incidents, oldest first.
pub async fn open_incidents(db: &LocalDb, project_id: &str) -> DbResult<Vec<QueueIncident>> {
    db.query_all(
        format!(
            "SELECT {INCIDENT_COLUMNS} FROM merge_queue_incidents \
             WHERE project_id = ?1 AND state = 'open' ORDER BY opened_at_ms, id"
        ),
        vec![text(project_id)],
        map_incident,
    )
    .await
}

/// Rewrite an open incident's tentative attribution. False when the incident
/// is unknown or closed.
pub async fn set_incident_suspects(
    db: &LocalDb,
    incident_id: &str,
    suspects_json: &str,
    now_ms: i64,
) -> DbResult<bool> {
    let changed = write_project_change(
        db,
        "UPDATE merge_queue_incidents SET suspects_json = ?1, updated_ms = ?2 \
             WHERE id = ?3 AND state = 'open'",
        vec![
            text(suspects_json),
            Value::Integer(now_ms),
            text(incident_id),
        ],
    )
    .await?;
    Ok(changed == 1)
}

/// Count one more fix round on an open incident and return the new count, or
/// `None` when the incident is unknown or no longer open. A round more than
/// `window_ms` after the current window began starts a new window, at one.
pub async fn record_incident_round(
    db: &LocalDb,
    incident_id: &str,
    window_ms: i64,
    now_ms: i64,
) -> DbResult<Option<i64>> {
    let incident_id = incident_id.to_string();
    db.write(move |conn| {
        let incident_id = incident_id.clone();
        Box::pin(async move {
            let changed = conn
                .execute(
                    INCIDENT_ROUND_SQL,
                    vec![
                        Value::Integer(now_ms),
                        text(&incident_id),
                        Value::Integer(window_ms),
                    ],
                )
                .await?;
            if changed != 1 {
                return Ok(None);
            }
            let mut rows = conn
                .query(
                    "SELECT rounds, project_id FROM merge_queue_incidents WHERE id = ?1",
                    vec![text(&incident_id)],
                )
                .await?;
            let Some(row) = rows.next().await? else {
                return Ok(None);
            };
            announce_changed(conn, &row.text(1)?);
            Ok(Some(row.i64(0)?))
        })
    })
    .await
}

/// Move an open incident to `to`. Escalation stamps when it happened. False
/// when the incident is unknown or already closed.
pub async fn settle_incident(
    db: &LocalDb,
    incident_id: &str,
    to: IncidentState,
    now_ms: i64,
) -> DbResult<bool> {
    if to == IncidentState::Open {
        return Err(DbError::internal(
            "an incident is opened, never settled open",
        ));
    }
    let changed = write_project_change(
        db,
        INCIDENT_SETTLE_SQL,
        vec![text(to.as_str()), Value::Integer(now_ms), text(incident_id)],
    )
    .await?;
    Ok(changed == 1)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn db() -> LocalDb {
        let db = super::super::migrated_test_db("merge_queue").await;
        db.execute(super::super::TEST_PROJECT_SQL, ())
            .await
            .unwrap();
        db
    }

    fn entry(issue: &str, head: &str, now_ms: i64) -> NewEntry {
        NewEntry {
            project_id: "project".into(),
            issue_id: issue.into(),
            branch: format!("agent/{issue}"),
            head_sha: head.into(),
            authorization_ref: format!("auth-{issue}-{head}"),
            priority: EntryPriority::Ordinary,
            risk_tier: RiskTier::Ordinary,
            risk_reason: None,
            scope_json: None,
            reentry_of: None,
            fix_round: 0,
            publication_id: None,
            execution_id: None,
            node_id: None,
            submission_id: None,
            precondition: None,
            now_ms,
        }
    }

    async fn inserted(db: &LocalDb, new: NewEntry) -> String {
        match check_in(db, &new).await.unwrap() {
            CheckIn::Inserted(id) => id,
            other => panic!("expected an insert, got {other:?}"),
        }
    }

    fn ordinary(entry_ids: Vec<String>) -> NewBatch {
        NewBatch {
            project_id: "project".into(),
            pool: Pool::H,
            purpose: BatchPurpose::Ordinary,
            parent_batch_id: None,
            incident_ref: None,
            base_sha: "base".into(),
            entry_ids,
            now_ms: 10,
        }
    }

    fn transition(batch_id: &str, generation: i64, to: BatchState) -> BatchTransition {
        BatchTransition {
            batch_id: batch_id.into(),
            expected_generation: generation,
            to,
            wait: None,
            reason: None,
            entries: Vec::new(),
            outbox: Vec::new(),
            incident: None,
            now_ms: 20,
        }
    }

    #[tokio::test]
    async fn scope_risk_is_persisted_without_lowering_existing_risk() {
        let db = db().await;
        let id = inserted(&db, entry("i1", "h1", 1)).await;
        assert!(
            set_entry_scope(&db, &id, "{\"protectedRisk\":true}", true, 2)
                .await
                .unwrap()
        );
        let updated = get_entry(&db, &id).await.unwrap().unwrap();
        assert_eq!(updated.risk_tier, RiskTier::High);
        assert_eq!(updated.risk_reason.as_deref(), Some(PROTECTED_RISK_REASON));
        assert_eq!(
            updated.scope_json.as_deref(),
            Some("{\"protectedRisk\":true}")
        );
        assert!(
            set_entry_scope(&db, &id, "{\"protectedRisk\":false}", false, 3)
                .await
                .unwrap()
        );
        let retained = get_entry(&db, &id).await.unwrap().unwrap();
        assert_eq!(retained.risk_tier, RiskTier::High);
        assert_eq!(retained.risk_reason.as_deref(), Some(PROTECTED_RISK_REASON));
    }

    #[tokio::test]
    async fn check_in_is_one_active_entry_per_pr_and_a_reentry_keeps_its_first_time() {
        let db = db().await;
        let first = inserted(&db, entry("i1", "h1", 1)).await;
        assert_eq!(
            check_in(&db, &entry("i1", "h1", 2)).await.unwrap(),
            CheckIn::AlreadyActive(first.clone())
        );
        assert_eq!(
            check_in(&db, &entry("i1", "h2", 3)).await.unwrap(),
            CheckIn::ActiveAtOtherHead {
                entry_id: first.clone(),
                head_sha: "h1".into()
            }
        );
        assert_eq!(
            withdraw(&db, &first, WithdrawReason::FilerRequested, 4)
                .await
                .unwrap(),
            Withdrawal::Withdrawn { live_batch: None }
        );
        assert_eq!(
            withdraw(&db, &first, WithdrawReason::FilerRequested, 5)
                .await
                .unwrap(),
            Withdrawal::AlreadyInactive(EntryState::Withdrawn)
        );
        let mut again = entry("i1", "h2", 6);
        again.reentry_of = Some(first.clone());
        again.fix_round = 1;
        let second = inserted(&db, again).await;
        let second = get_entry(&db, &second).await.unwrap().unwrap();
        assert_eq!(
            (second.checked_in_at_ms, second.first_checked_in_at_ms),
            (6, 1)
        );
    }

    #[tokio::test]
    async fn a_member_claimed_by_one_batch_is_stale_for_the_next_and_nothing_is_written() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let b = inserted(&db, entry("b", "hb", 2)).await;
        let BatchAssembly::Created(first) =
            create_batch(&db, &ordinary(vec![a.clone()])).await.unwrap()
        else {
            panic!("first batch should assemble");
        };
        let stale = create_batch(&db, &ordinary(vec![b.clone(), a.clone()]))
            .await
            .unwrap();
        assert!(
            matches!(&stale, BatchAssembly::Stale { entry_id, .. } if *entry_id == a),
            "{stale:?}"
        );
        // `b` was read before `a` refused the batch, and stays queued.
        assert_eq!(
            get_entry(&db, &b).await.unwrap().unwrap().state,
            EntryState::Queued
        );
        assert_eq!(live_batches(&db, "project").await.unwrap().len(), 1);
        assert_eq!(batch_members(&db, &first).await.unwrap(), vec![a.clone()]);
        assert_eq!(
            withdraw(&db, &a, WithdrawReason::IssueClosed, 3)
                .await
                .unwrap(),
            Withdrawal::Withdrawn {
                live_batch: Some(first)
            }
        );
    }

    #[tokio::test]
    async fn transitions_are_fenced_by_generation_and_settle_their_members() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let b = inserted(&db, entry("b", "hb", 2)).await;
        let BatchAssembly::Created(batch) =
            create_batch(&db, &ordinary(vec![a.clone(), b.clone()]))
                .await
                .unwrap()
        else {
            panic!("batch should assemble");
        };
        assert_eq!(
            transition_batch(&db, &transition(&batch, 0, BatchState::Running))
                .await
                .unwrap(),
            Fenced::Refused("a batch runs only a sealed candidate".into()),
        );
        assert_eq!(
            seal_candidate(&db, &batch, 0, "cand", "tree", "{}", 11)
                .await
                .unwrap(),
            Fenced::Applied { generation: 1 }
        );
        assert!(matches!(
            seal_candidate(&db, &batch, 1, "other", "tree", "{}", 12)
                .await
                .unwrap(),
            Fenced::Refused(_)
        ));
        // A writer holding the pre-seal generation loses.
        assert_eq!(
            transition_batch(&db, &transition(&batch, 0, BatchState::Running))
                .await
                .unwrap(),
            Fenced::Lost {
                generation: 1,
                state: BatchState::Queued
            }
        );
        let mut running = transition(&batch, 1, BatchState::Running);
        running.wait = Some(BatchWait::AwaitingResults);
        assert_eq!(
            transition_batch(&db, &running).await.unwrap(),
            Fenced::Applied { generation: 2 }
        );
        let mut landed = transition(&batch, 2, BatchState::Landed);
        landed.entries = vec![
            (a.clone(), EntryDisposition::Landed),
            ("elsewhere".into(), EntryDisposition::Landed),
        ];
        assert_eq!(
            transition_batch(&db, &landed).await.unwrap(),
            Fenced::EntryNotHeld {
                entry_id: "elsewhere".into()
            }
        );
        landed.entries = vec![
            (a.clone(), EntryDisposition::Landed),
            (b.clone(), EntryDisposition::Requeued),
        ];
        assert!(matches!(
            transition_batch(&db, &landed).await.unwrap(),
            Fenced::Refused(_)
        ));
        landed.entries = vec![
            (a.clone(), EntryDisposition::Landed),
            (b.clone(), EntryDisposition::Landed),
        ];
        let outcome = NewOutboxItem {
            dedupe_key: format!("landed:{a}"),
            kind: "queue_outcome".into(),
            subject_id: a.clone(),
            payload_json: "{}".into(),
        };
        landed.outbox = vec![outcome.clone(), outcome];
        assert_eq!(
            transition_batch(&db, &landed).await.unwrap(),
            Fenced::Applied { generation: 3 }
        );
        assert_eq!(
            transition_batch(&db, &transition(&batch, 3, BatchState::Aborted))
                .await
                .unwrap(),
            Fenced::Illegal {
                from: BatchState::Landed,
                to: BatchState::Aborted
            }
        );
        let (a, b) = (
            get_entry(&db, &a).await.unwrap().unwrap(),
            get_entry(&db, &b).await.unwrap().unwrap(),
        );
        assert_eq!((a.state, b.state), (EntryState::Landed, EntryState::Landed));
        assert_eq!(due_outbox(&db, 100, 10).await.unwrap().len(), 1);
        assert!(live_batches(&db, "project").await.unwrap().is_empty());

        let c = inserted(&db, entry("c", "hc", 3)).await;
        let aborted = created(&db, ordinary(vec![c.clone()])).await;
        let generation = run(&db, &aborted).await;
        let mut abort = transition(&aborted, generation, BatchState::Aborted);
        abort.entries = vec![(c.clone(), EntryDisposition::Requeued)];
        assert_eq!(
            transition_batch(&db, &abort).await.unwrap(),
            Fenced::Applied { generation: 3 }
        );
        let c = get_entry(&db, &c).await.unwrap().unwrap();
        assert_eq!(c.state, EntryState::Queued);
        assert_eq!(c.checked_in_at_ms, 3, "a requeued entry keeps its place");
        assert!(live_batches(&db, "project").await.unwrap().is_empty());
    }

    /// Seal `batch` and start it running; returns the generation it runs at.
    async fn run(db: &LocalDb, batch: &str) -> i64 {
        assert_eq!(
            seal_candidate(db, batch, 0, "cand", "tree", "{}", 11)
                .await
                .unwrap(),
            Fenced::Applied { generation: 1 }
        );
        assert_eq!(
            transition_batch(db, &transition(batch, 1, BatchState::Running))
                .await
                .unwrap(),
            Fenced::Applied { generation: 2 }
        );
        2
    }

    async fn created(db: &LocalDb, batch: NewBatch) -> String {
        match create_batch(db, &batch).await.unwrap() {
            BatchAssembly::Created(id) => id,
            other => panic!("expected a batch, got {other:?}"),
        }
    }

    fn open_policy(open: bool) -> PolicyOpen {
        std::sync::Arc::new(move |_| match open {
            true => Ok(()),
            false => Err("approval required".into()),
        })
    }

    async fn owed_aborts(db: &LocalDb) -> Vec<String> {
        due_outbox(db, i64::MAX, 10)
            .await
            .unwrap()
            .into_iter()
            .filter(|item| item.kind == ABORT_BATCH)
            .map(|item| item.dedupe_key)
            .collect()
    }

    /// Admission orders a publication against withdrawal and the policy: a
    /// withdrawal or closed policy before it refuses it, a withdrawal after it
    /// leaves the entry to the publication, and releasing the admission lets
    /// the withdrawal apply, owing the batch's abort in the same transaction.
    #[tokio::test]
    async fn publication_admission_orders_withdrawal_and_policy() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let b = inserted(&db, entry("b", "hb", 2)).await;
        let batch = created(&db, ordinary(vec![a.clone(), b.clone()])).await;
        let members = vec![(a.clone(), "ha".to_string()), (b.clone(), "hb".to_string())];

        assert!(matches!(
            admit_publication(&db, &batch, "pub-0", members.clone(), open_policy(false), 30)
                .await
                .unwrap(),
            PublicationAdmission::Refused(why) if why == "approval required"
        ));
        let stale_head = vec![(a.clone(), "other".to_string())];
        assert!(matches!(
            admit_publication(&db, &batch, "pub-0", stale_head, open_policy(true), 30)
                .await
                .unwrap(),
            PublicationAdmission::Refused(_)
        ));

        assert!(matches!(
            admit_publication(&db, &batch, "pub-1", members.clone(), open_policy(true), 30)
                .await
                .unwrap(),
            PublicationAdmission::Admitted { .. }
        ));
        assert_eq!(
            publishing_batches(&db)
                .await
                .unwrap()
                .iter()
                .map(|batch| (batch.id.clone(), batch.publication_ref.clone()))
                .collect::<Vec<_>>(),
            vec![(batch.clone(), Some("pub-1".to_string()))]
        );
        assert!(matches!(
            admit_publication(&db, &batch, "pub-2", members.clone(), open_policy(true), 31)
                .await
                .unwrap(),
            PublicationAdmission::Refused(_)
        ));
        assert_eq!(
            withdraw(&db, &a, WithdrawReason::FilerRequested, 32)
                .await
                .unwrap(),
            Withdrawal::Publishing {
                batch_id: batch.clone()
            }
        );
        assert_eq!(
            get_entry(&db, &a).await.unwrap().unwrap().state,
            EntryState::Batched
        );
        assert!(owed_aborts(&db).await.is_empty());

        assert!(
            !release_publication(&db, &batch, "pub-other", 33)
                .await
                .unwrap(),
            "only the admitted attempt releases its admission"
        );
        assert!(release_publication(&db, &batch, "pub-1", 33).await.unwrap());
        assert!(!release_publication(&db, &batch, "pub-1", 34).await.unwrap());
        assert!(publishing_batches(&db).await.unwrap().is_empty());
        assert_eq!(
            withdraw(&db, &a, WithdrawReason::FilerRequested, 35)
                .await
                .unwrap(),
            Withdrawal::Withdrawn {
                live_batch: Some(batch.clone())
            }
        );
        assert_eq!(owed_aborts(&db).await, vec![abort_batch_key(&batch)]);
        assert!(matches!(
            admit_publication(&db, &batch, "pub-3", members, open_policy(true), 36)
                .await
                .unwrap(),
            PublicationAdmission::Refused(why) if why.contains(&a)
        ));

        mark_outbox_delivered_by_key(&db, "project", &abort_batch_key(&batch), 37)
            .await
            .unwrap();
        assert!(owed_aborts(&db).await.is_empty());
    }

    fn recovery(purpose: BatchPurpose, parent: &str, base: &str, ids: Vec<String>) -> NewBatch {
        NewBatch {
            purpose,
            parent_batch_id: Some(parent.into()),
            base_sha: base.into(),
            ..ordinary(ids)
        }
    }

    #[tokio::test]
    async fn a_batch_that_requeued_an_entry_cannot_settle_it_after_another_claims_it() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let b = inserted(&db, entry("b", "hb", 2)).await;
        let old = created(&db, ordinary(vec![a.clone(), b.clone()])).await;
        let generation = run(&db, &old).await;
        let mut requeue = transition(&old, generation, BatchState::Running);
        requeue.entries = vec![(a.clone(), EntryDisposition::Requeued)];
        assert_eq!(
            transition_batch(&db, &requeue).await.unwrap(),
            Fenced::Applied { generation: 3 }
        );
        let new = created(&db, ordinary(vec![a.clone()])).await;
        let mut stale = transition(&old, 3, BatchState::Landed);
        stale.entries = vec![
            (a.clone(), EntryDisposition::Landed),
            (b.clone(), EntryDisposition::Landed),
        ];
        assert_eq!(
            transition_batch(&db, &stale).await.unwrap(),
            Fenced::EntryNotHeld {
                entry_id: a.clone()
            }
        );
        assert_eq!(
            withdraw(&db, &a, WithdrawReason::FilerRequested, 30)
                .await
                .unwrap(),
            Withdrawal::Withdrawn {
                live_batch: Some(new)
            }
        );
    }

    #[tokio::test]
    async fn a_batch_ends_only_after_settling_every_entry_it_holds() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let b = inserted(&db, entry("b", "hb", 2)).await;
        let batch = created(&db, ordinary(vec![a.clone(), b.clone()])).await;
        let mut abort = transition(&batch, 0, BatchState::Aborted);
        assert!(matches!(
            transition_batch(&db, &abort).await.unwrap(),
            Fenced::Refused(_)
        ));
        abort.entries = vec![(a.clone(), EntryDisposition::Requeued)];
        assert!(matches!(
            transition_batch(&db, &abort).await.unwrap(),
            Fenced::Refused(_)
        ));
        abort.entries.push((b.clone(), EntryDisposition::Requeued));
        assert_eq!(
            transition_batch(&db, &abort).await.unwrap(),
            Fenced::Applied { generation: 1 }
        );
        for id in [&a, &b] {
            let entry = get_entry(&db, id).await.unwrap().unwrap();
            assert_eq!(
                (entry.state, entry.owner_batch_id),
                (EntryState::Queued, None)
            );
        }
    }

    #[tokio::test]
    async fn recovery_runs_on_the_parents_base_and_only_survivors_take_over_and_land() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let b = inserted(&db, entry("b", "hb", 2)).await;
        let c = inserted(&db, entry("c", "hc", 3)).await;
        let parent = created(&db, ordinary(vec![a.clone(), b.clone(), c.clone()])).await;
        let generation = run(&db, &parent).await;
        let survivors = || vec![b.clone(), c.clone()];
        assert!(matches!(
            create_batch(
                &db,
                &recovery(BatchPurpose::Survivor, &parent, "base", survivors())
            )
            .await
            .unwrap(),
            BatchAssembly::Refused(_)
        ));
        assert_eq!(
            transition_batch(
                &db,
                &transition(&parent, generation, BatchState::VerifyingSurvivors)
            )
            .await
            .unwrap(),
            Fenced::Applied { generation: 3 }
        );
        assert!(matches!(
            create_batch(
                &db,
                &recovery(BatchPurpose::Survivor, &parent, "moved", survivors())
            )
            .await
            .unwrap(),
            BatchAssembly::Refused(_)
        ));

        let probe = created(
            &db,
            recovery(
                BatchPurpose::RecoveryProbe,
                &parent,
                "base",
                vec![a.clone()],
            ),
        )
        .await;
        let probe_generation = run(&db, &probe).await;
        let mut probe_lands = transition(&probe, probe_generation, BatchState::Landed);
        assert!(matches!(
            transition_batch(&db, &probe_lands).await.unwrap(),
            Fenced::Refused(_)
        ));
        probe_lands.to = BatchState::Aborted;
        probe_lands.entries = vec![(a.clone(), EntryDisposition::Ejected)];
        assert!(matches!(
            transition_batch(&db, &probe_lands).await.unwrap(),
            Fenced::Refused(_)
        ));

        let survivor = created(
            &db,
            recovery(BatchPurpose::Survivor, &parent, "base", survivors()),
        )
        .await;
        assert!(matches!(
            create_batch(
                &db,
                &recovery(BatchPurpose::Survivor, &parent, "base", vec![b.clone()])
            )
            .await
            .unwrap(),
            BatchAssembly::Stale { .. }
        ));
        // The survivors were handed off, so the parent settles only `a`, and
        // only once the survivors have landed.
        let mut eject = transition(&parent, 3, BatchState::Ejected);
        eject.entries = vec![(a.clone(), EntryDisposition::Ejected)];
        eject.outbox = vec![confirmed_ejection(&a)];
        assert!(matches!(
            transition_batch(&db, &eject).await.unwrap(),
            Fenced::Refused(_)
        ));
        let survivor_generation = run(&db, &survivor).await;
        assert!(matches!(
            transition_batch(&db, &eject).await.unwrap(),
            Fenced::Refused(_)
        ));
        let mut land = transition(&survivor, survivor_generation, BatchState::Landed);
        land.entries = vec![
            (b.clone(), EntryDisposition::Landed),
            (c.clone(), EntryDisposition::Landed),
        ];
        assert_eq!(
            transition_batch(&db, &land).await.unwrap(),
            Fenced::Applied { generation: 3 }
        );
        assert_eq!(
            transition_batch(&db, &eject).await.unwrap(),
            Fenced::Applied { generation: 4 }
        );
        assert!(active_entries(&db, "project").await.unwrap().is_empty());
        assert_eq!(due_outbox(&db, 100, 10).await.unwrap().len(), 1);
    }

    fn confirmed_ejection(entry_id: &str) -> NewOutboxItem {
        NewOutboxItem {
            dedupe_key: format!("ejected:{entry_id}"),
            kind: CONFIRMED_EJECTION.into(),
            subject_id: entry_id.into(),
            payload_json: "{}".into(),
        }
    }

    #[tokio::test]
    async fn an_aborted_survivor_confirms_no_ejection_and_only_a_witness_does() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let b = inserted(&db, entry("b", "hb", 2)).await;
        let parent = created(&db, ordinary(vec![a.clone(), b.clone()])).await;
        let generation = run(&db, &parent).await;
        // A live transition never ejects, and a fix is never owed without an
        // ejection.
        let mut live = transition(&parent, generation, BatchState::VerifyingSurvivors);
        live.entries = vec![(a.clone(), EntryDisposition::Ejected)];
        assert!(matches!(
            transition_batch(&db, &live).await.unwrap(),
            Fenced::Refused(_)
        ));
        live.entries.clear();
        live.outbox = vec![confirmed_ejection(&a)];
        assert!(matches!(
            transition_batch(&db, &live).await.unwrap(),
            Fenced::Refused(_)
        ));
        live.outbox.clear();
        assert_eq!(
            transition_batch(&db, &live).await.unwrap(),
            Fenced::Applied { generation: 3 }
        );
        let survivor = created(
            &db,
            recovery(BatchPurpose::Survivor, &parent, "base", vec![b.clone()]),
        )
        .await;
        let mut abort = transition(&survivor, 0, BatchState::Aborted);
        abort.entries = vec![(b.clone(), EntryDisposition::Requeued)];
        assert_eq!(
            transition_batch(&db, &abort).await.unwrap(),
            Fenced::Applied { generation: 1 }
        );
        let mut eject = transition(&parent, 3, BatchState::Ejected);
        eject.entries = vec![(a.clone(), EntryDisposition::Ejected)];
        assert!(matches!(
            transition_batch(&db, &eject).await.unwrap(),
            Fenced::Refused(_)
        ));
        // The suspect leaves quarantine unconvicted.
        let mut release = transition(&parent, 3, BatchState::Aborted);
        release.entries = vec![(a.clone(), EntryDisposition::Requeued)];
        assert_eq!(
            transition_batch(&db, &release).await.unwrap(),
            Fenced::Applied { generation: 4 }
        );

        // A solo batch's own red is a witness.
        let solo = created(&db, ordinary(vec![a.clone()])).await;
        let solo_generation = run(&db, &solo).await;
        let mut red = transition(&solo, solo_generation, BatchState::Ejected);
        red.entries = vec![(a.clone(), EntryDisposition::Ejected)];
        red.outbox = vec![confirmed_ejection(&a)];
        assert_eq!(
            transition_batch(&db, &red).await.unwrap(),
            Fenced::Applied { generation: 3 }
        );
    }

    /// Run a recovery probe of `entry` under `parent` and leave it red.
    async fn red_probe(db: &LocalDb, parent: &str, entry: &str) {
        let probe = created(
            db,
            recovery(
                BatchPurpose::RecoveryProbe,
                parent,
                "base",
                vec![entry.to_string()],
            ),
        )
        .await;
        let generation = run(db, &probe).await;
        assert_eq!(
            transition_batch(db, &transition(&probe, generation, BatchState::Ejected))
                .await
                .unwrap(),
            Fenced::Applied { generation: 3 }
        );
    }

    #[tokio::test]
    async fn an_ejection_is_witnessed_by_the_exact_retained_set_or_solo_reds() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let b = inserted(&db, entry("b", "hb", 2)).await;
        let c = inserted(&db, entry("c", "hc", 3)).await;
        let parent = created(&db, ordinary(vec![a.clone(), b.clone(), c.clone()])).await;
        let generation = run(&db, &parent).await;
        assert_eq!(
            transition_batch(
                &db,
                &transition(&parent, generation, BatchState::VerifyingSurvivors)
            )
            .await
            .unwrap(),
            Fenced::Applied { generation: 3 }
        );
        let decide = |entries: Vec<(String, EntryDisposition)>| {
            let mut decision = transition(&parent, 3, BatchState::Ejected);
            decision.entries = entries;
            decision
        };
        let refused = |fenced: Fenced| matches!(fenced, Fenced::Refused(_));

        // A red probe of `b` alone is no survivor verification for `a` and `c`.
        red_probe(&db, &parent, &b).await;
        let shortcut = decide(vec![
            (b.clone(), EntryDisposition::Ejected),
            (a.clone(), EntryDisposition::Requeued),
            (c.clone(), EntryDisposition::Requeued),
        ]);
        assert!(refused(transition_batch(&db, &shortcut).await.unwrap()));

        // A landed survivor of `a` alone does not verify retaining `a` and `c`,
        // nor convict `c` beside `b`.
        let survivor = created(
            &db,
            recovery(BatchPurpose::Survivor, &parent, "base", vec![a.clone()]),
        )
        .await;
        let survivor_generation = run(&db, &survivor).await;
        let mut land = transition(&survivor, survivor_generation, BatchState::Landed);
        land.entries = vec![(a.clone(), EntryDisposition::Landed)];
        assert_eq!(
            transition_batch(&db, &land).await.unwrap(),
            Fenced::Applied { generation: 3 }
        );
        let subset = decide(vec![
            (b.clone(), EntryDisposition::Ejected),
            (c.clone(), EntryDisposition::Requeued),
        ]);
        assert!(refused(transition_batch(&db, &subset).await.unwrap()));
        let both = decide(vec![
            (b.clone(), EntryDisposition::Ejected),
            (c.clone(), EntryDisposition::Ejected),
        ]);
        assert!(refused(transition_batch(&db, &both).await.unwrap()));

        // With `c` witnessed red alone as well, both go.
        red_probe(&db, &parent, &c).await;
        assert_eq!(
            transition_batch(&db, &both).await.unwrap(),
            Fenced::Applied { generation: 4 }
        );
    }

    #[tokio::test]
    async fn a_batch_lands_only_by_landing_every_member_it_sealed() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let b = inserted(&db, entry("b", "hb", 2)).await;
        let c = inserted(&db, entry("c", "hc", 3)).await;
        let parent = created(&db, ordinary(vec![a.clone(), b.clone(), c.clone()])).await;
        let generation = run(&db, &parent).await;
        assert_eq!(
            transition_batch(
                &db,
                &transition(&parent, generation, BatchState::VerifyingSurvivors)
            )
            .await
            .unwrap(),
            Fenced::Applied { generation: 3 }
        );
        let survivor = created(
            &db,
            recovery(
                BatchPurpose::Survivor,
                &parent,
                "base",
                vec![a.clone(), c.clone()],
            ),
        )
        .await;
        let survivor_generation = run(&db, &survivor).await;
        let refused = |fenced: Fenced| matches!(fenced, Fenced::Refused(_));
        let mut land = transition(&survivor, survivor_generation, BatchState::Landed);
        for entries in [
            vec![
                (a.clone(), EntryDisposition::Requeued),
                (c.clone(), EntryDisposition::Requeued),
            ],
            vec![
                (a.clone(), EntryDisposition::Landed),
                (c.clone(), EntryDisposition::Requeued),
            ],
        ] {
            land.entries = entries;
            assert!(refused(transition_batch(&db, &land).await.unwrap()));
        }
        // Landing is never a disposition of a batch that does not land.
        let mut abort = transition(&survivor, survivor_generation, BatchState::Aborted);
        abort.entries = vec![
            (a.clone(), EntryDisposition::Landed),
            (c.clone(), EntryDisposition::Requeued),
        ];
        assert!(refused(transition_batch(&db, &abort).await.unwrap()));
        // A member released mid-run cannot be landed afterwards.
        let mut release = transition(&survivor, survivor_generation, BatchState::Running);
        release.entries = vec![(c.clone(), EntryDisposition::Requeued)];
        assert_eq!(
            transition_batch(&db, &release).await.unwrap(),
            Fenced::Applied { generation: 3 }
        );
        let mut late = transition(&survivor, 3, BatchState::Landed);
        late.entries = vec![(a.clone(), EntryDisposition::Landed)];
        assert!(refused(transition_batch(&db, &late).await.unwrap()));
        // The survivor never landed, so `b` is not convicted.
        let mut eject = transition(&parent, 3, BatchState::Ejected);
        eject.entries = vec![(b.clone(), EntryDisposition::Ejected)];
        assert!(refused(transition_batch(&db, &eject).await.unwrap()));
    }

    #[test]
    fn batch_states_move_forward_only() {
        use BatchState::*;
        assert!(Queued.can_become(Running));
        assert!(Running.can_become(Running), "a wait change keeps the state");
        assert!(Running.can_become(VerifyingSurvivors));
        assert!(!VerifyingSurvivors.can_become(Landed));
        assert!(!Queued.can_become(Landed));
        for terminal in [Landed, Ejected, Aborted] {
            assert!(!terminal.can_become(terminal));
        }
    }

    async fn entry_events(db: &LocalDb, entry_id: &str) -> Vec<(String, Option<String>)> {
        db.query_all(
            "SELECT to_state, wait FROM merge_queue_events \
             WHERE subject_kind = 'entry' AND subject_id = ?1 ORDER BY id",
            vec![text(entry_id)],
            |row| Ok((row.text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn an_entry_wait_is_timed_evented_and_cleared_by_a_state_change() {
        let db = db().await;
        let mut new = entry("a", "ha", 1);
        new.publication_id = Some("pub-1".into());
        new.submission_id = Some("sub-1".into());
        let a = inserted(&db, new).await;
        let stored = get_entry(&db, &a).await.unwrap().unwrap();
        assert_eq!(stored.publication_id.as_deref(), Some("pub-1"));
        assert_eq!(stored.submission_id.as_deref(), Some("sub-1"));

        assert!(
            set_entry_wait(&db, &a, Some(EntryWait::AwaitingPlatform), None, 5)
                .await
                .unwrap()
        );
        // The same wait again neither restarts its clock nor adds an event.
        assert!(
            set_entry_wait(&db, &a, Some(EntryWait::AwaitingPlatform), None, 9)
                .await
                .unwrap()
        );
        assert!(mark_wait_notified(&db, &a, EntryWait::AwaitingPlatform, 7)
            .await
            .unwrap());
        assert!(!mark_wait_notified(&db, &a, EntryWait::Coalescing, 8)
            .await
            .unwrap());
        let waiting = get_entry(&db, &a).await.unwrap().unwrap();
        assert_eq!(
            (
                waiting.wait,
                waiting.wait_since_ms,
                waiting.wait_notified_ms
            ),
            (Some(EntryWait::AwaitingPlatform), Some(5), Some(7))
        );

        let BatchAssembly::Created(_) =
            create_batch(&db, &ordinary(vec![a.clone()])).await.unwrap()
        else {
            panic!("batch should assemble");
        };
        let batched = get_entry(&db, &a).await.unwrap().unwrap();
        assert_eq!(
            (
                batched.wait,
                batched.wait_since_ms,
                batched.wait_notified_ms
            ),
            (None, None, None)
        );
        assert_eq!(
            entry_events(&db, &a).await,
            vec![
                ("queued".to_string(), None),
                ("queued".to_string(), Some("awaiting_platform".to_string())),
                ("batched".to_string(), None),
            ]
        );
    }

    #[tokio::test]
    async fn a_policy_block_marks_every_active_entry_once_and_withdraws_none() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let b = inserted(&db, entry("b", "hb", 2)).await;
        let gone = inserted(&db, entry("c", "hc", 3)).await;
        withdraw(&db, &gone, WithdrawReason::FilerRequested, 4)
            .await
            .unwrap();
        assert_eq!(mark_policy_blocked(&db, "project", 10).await.unwrap(), 2);
        assert_eq!(mark_policy_blocked(&db, "project", 11).await.unwrap(), 0);
        for id in [&a, &b] {
            let blocked = get_entry(&db, id).await.unwrap().unwrap();
            assert_eq!(blocked.state, EntryState::Queued);
            assert_eq!(blocked.wait, Some(EntryWait::PolicyBlocked));
            assert_eq!(blocked.wait_since_ms, Some(10));
        }
        assert_eq!(get_entry(&db, &gone).await.unwrap().unwrap().wait, None);
    }

    #[tokio::test]
    async fn an_incident_counts_rounds_until_it_settles() {
        let db = db().await;
        let id = open_incident(&db, "project", r#"{"test":"t"}"#, 1)
            .await
            .unwrap();
        let window = 100;
        assert_eq!(
            record_incident_round(&db, &id, window, 2).await.unwrap(),
            Some(1)
        );
        assert_eq!(
            record_incident_round(&db, &id, window, 3).await.unwrap(),
            Some(2)
        );
        // A round past the window starts a new one.
        assert_eq!(
            record_incident_round(&db, &id, window, 200).await.unwrap(),
            Some(1)
        );
        assert_eq!(
            record_incident_round(&db, &id, window, 201).await.unwrap(),
            Some(2)
        );
        let open = get_incident(&db, &id).await.unwrap().unwrap();
        assert_eq!(open.window_started_ms, Some(200));
        assert!(set_incident_suspects(&db, &id, r#"[{"entry":"a"}]"#, 202)
            .await
            .unwrap());
        assert_eq!(
            get_incident(&db, &id).await.unwrap().unwrap().suspects_json,
            Some(r#"[{"entry":"a"}]"#.to_string())
        );
        assert_eq!(open_incidents(&db, "project").await.unwrap().len(), 1);
        assert!(settle_incident(&db, &id, IncidentState::Escalated, 4)
            .await
            .unwrap());
        assert!(!settle_incident(&db, &id, IncidentState::Resolved, 5)
            .await
            .unwrap());
        assert_eq!(
            record_incident_round(&db, &id, window, 6).await.unwrap(),
            None
        );
        assert!(!set_incident_suspects(&db, &id, "[]", 7).await.unwrap());
        let settled = get_incident(&db, &id).await.unwrap().unwrap();
        assert_eq!(
            (settled.rounds, settled.state, settled.escalated_at_ms),
            (2, IncidentState::Escalated, Some(4))
        );
        assert!(open_incidents(&db, "project").await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_queued_head_is_ejected_once_owing_only_its_own_confirmed_ejection() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let owed = confirmed_ejection(&a);
        let mut other = owed.clone();
        other.kind = ABORT_BATCH.into();
        assert!(
            eject_queued(&db, &a, "ha", "merge_conflict:base", &other, 5)
                .await
                .is_err()
        );
        assert!(
            !eject_queued(&db, &a, "moved", "merge_conflict:base", &owed, 5)
                .await
                .unwrap(),
            "a head that moved is not the one judged"
        );
        assert!(eject_queued(&db, &a, "ha", "merge_conflict:base", &owed, 5)
            .await
            .unwrap());
        assert!(
            !eject_queued(&db, &a, "ha", "merge_conflict:base", &owed, 6)
                .await
                .unwrap()
        );
        let ejected = get_entry(&db, &a).await.unwrap().unwrap();
        assert_eq!(
            (ejected.state, ejected.state_reason.as_deref()),
            (EntryState::Ejected, Some("merge_conflict:base"))
        );
        let kinds: Vec<String> = due_outbox(&db, 100, 10)
            .await
            .unwrap()
            .into_iter()
            .map(|item| item.kind)
            .collect();
        assert_eq!(kinds, vec![CONFIRMED_EJECTION.to_string()]);

        attach_incident(&db, std::slice::from_ref(&a), "incident-1", 7)
            .await
            .unwrap();
        assert_eq!(
            get_entry(&db, &a).await.unwrap().unwrap().incident_ref,
            Some("incident-1".to_string())
        );
    }

    async fn wait_of(
        db: &LocalDb,
        entry_id: &str,
    ) -> (Option<EntryWait>, Option<String>, Option<i64>) {
        let entry = get_entry(db, entry_id).await.unwrap().unwrap();
        (entry.wait, entry.wait_base_sha, entry.wait_since_ms)
    }

    #[tokio::test]
    async fn a_base_red_wait_keeps_its_base_until_the_wait_or_state_changes() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        set_entry_wait(&db, &a, Some(EntryWait::BaseRed), Some("b1"), 5)
            .await
            .unwrap();
        assert_eq!(
            wait_of(&db, &a).await,
            (Some(EntryWait::BaseRed), Some("b1".into()), Some(5))
        );
        set_entry_wait(&db, &a, Some(EntryWait::BaseRed), Some("b2"), 6)
            .await
            .unwrap();
        assert_eq!(
            wait_of(&db, &a).await,
            (Some(EntryWait::BaseRed), Some("b2".into()), Some(6))
        );
        set_entry_wait(&db, &a, Some(EntryWait::Infrastructure), None, 7)
            .await
            .unwrap();
        assert_eq!(
            wait_of(&db, &a).await,
            (Some(EntryWait::Infrastructure), None, Some(7))
        );
        set_entry_wait(&db, &a, Some(EntryWait::BaseRed), Some("b3"), 8)
            .await
            .unwrap();
        created(&db, ordinary(vec![a.clone()])).await;
        assert_eq!(wait_of(&db, &a).await, (None, None, None));
    }

    fn outbox(key: &str, kind: &str, batch: Option<&str>) -> NewOutboxItem {
        NewOutboxItem {
            dedupe_key: key.into(),
            kind: kind.into(),
            subject_id: key.into(),
            payload_json: match batch {
                Some(batch) => format!(r#"{{"batchId":"{batch}"}}"#),
                None => "{}".into(),
            },
        }
    }

    /// Another project's backlog and a batch's held-back follow-ups never
    /// fill the page: eligibility applies before the limit.
    #[tokio::test]
    async fn the_due_page_holds_only_this_projects_deliverable_rows() {
        let db = db().await;
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) \
             VALUES ('other', 'default', 'Other', 'other', '/tmp/other', 1, 1)",
            (),
        )
        .await
        .unwrap();
        for i in 0..40 {
            let item = outbox(&format!("other-{i}"), "notice", None);
            enqueue_outbox(&db, "other", &item, 1).await.unwrap();
        }
        // A promotion not yet due holds back the batch's receipts.
        let promote = outbox("promote:b", "promote", Some("b"));
        enqueue_outbox(&db, "project", &promote, 1).await.unwrap();
        defer_outbox(
            &db,
            due_outbox(&db, 2, 100)
                .await
                .unwrap()
                .iter()
                .find(|item| item.dedupe_key == "promote:b")
                .unwrap()
                .id,
            "busy",
            1_000,
        )
        .await
        .unwrap();
        for i in 0..40 {
            let item = outbox(&format!("accepted-{i}"), "accepted_receipt", Some("b"));
            enqueue_outbox(&db, "project", &item, 2).await.unwrap();
        }
        enqueue_outbox(&db, "project", &outbox("note", "notice", None), 3)
            .await
            .unwrap();
        let phases = [("promote", 0), ("accepted_receipt", 2)];
        let keys = |items: Vec<OutboxItem>| -> Vec<String> {
            items.into_iter().map(|item| item.dedupe_key).collect()
        };
        assert_eq!(
            keys(
                due_outbox_for(&db, "project", 10, 32, &phases)
                    .await
                    .unwrap()
            ),
            vec!["note".to_string()]
        );
        // Once the promotion is due it is in the page, and still holds the
        // receipts back.
        assert_eq!(
            keys(
                due_outbox_for(&db, "project", 1_000, 32, &phases)
                    .await
                    .unwrap()
            ),
            vec!["note".to_string(), "promote:b".to_string()]
        );
        mark_outbox_delivered_by_key(&db, "project", "promote:b", 1_001)
            .await
            .unwrap();
        assert_eq!(
            due_outbox_for(&db, "project", 1_001, 32, &phases)
                .await
                .unwrap()
                .len(),
            32
        );
    }

    /// A decision's breaker bookkeeping commits only with its transition: a
    /// transition that loses its fence counts, escalates and attaches nothing.
    #[tokio::test]
    async fn breaker_bookkeeping_commits_only_with_its_transition() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let incident = open_incident(&db, "project", "[]", 1).await.unwrap();
        let batch = created(&db, ordinary(vec![a.clone()])).await;
        let generation = run(&db, &batch).await;
        let mut eject = transition(&batch, generation, BatchState::Ejected);
        eject.entries = vec![(a.clone(), EntryDisposition::Ejected)];
        eject.incident = Some(IncidentUpdate {
            incident_id: incident.clone(),
            rounds: 2,
            window_ms: 1_000,
            escalate: true,
            attach: vec![a.clone()],
        });
        let mut lost = eject.clone();
        lost.expected_generation = generation - 1;
        assert!(matches!(
            transition_batch(&db, &lost).await.unwrap(),
            Fenced::Lost { .. }
        ));
        let untouched = get_incident(&db, &incident).await.unwrap().unwrap();
        assert_eq!(
            (untouched.rounds, untouched.state),
            (0, IncidentState::Open)
        );
        assert_eq!(
            get_entry(&db, &a).await.unwrap().unwrap().incident_ref,
            None
        );

        assert!(matches!(
            transition_batch(&db, &eject).await.unwrap(),
            Fenced::Applied { .. }
        ));
        let settled = get_incident(&db, &incident).await.unwrap().unwrap();
        assert_eq!(
            (settled.rounds, settled.state),
            (2, IncidentState::Escalated)
        );
        assert_eq!(
            get_entry(&db, &a).await.unwrap().unwrap().incident_ref,
            Some(incident)
        );
    }

    #[tokio::test]
    async fn cap_changes_only_when_the_requeue_wins_its_fence() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let batch = created(&db, ordinary(vec![a.clone()])).await;
        let generation = run(&db, &batch).await;
        set_batch_cap(&db, "project", 3, 0).await.unwrap();
        let mut abort = transition(&batch, generation - 1, BatchState::Aborted);
        abort.entries = vec![(a, EntryDisposition::Requeued)];
        let lost = transition_batch_with_cap(&db, &abort, Some(1))
            .await
            .unwrap();
        assert!(matches!(lost, Fenced::Lost { .. }));
        assert_eq!(batch_cap(&db, "project").await.unwrap(), Some(3));

        abort.expected_generation = generation;
        let applied = transition_batch_with_cap(&db, &abort, Some(1))
            .await
            .unwrap();
        assert!(matches!(applied, Fenced::Applied { .. }));
        assert_eq!(batch_cap(&db, "project").await.unwrap(), Some(1));
    }

    #[tokio::test]
    async fn requeue_history_names_each_batch_and_the_reason_it_ended_with() {
        let db = db().await;
        let a = inserted(&db, entry("a", "ha", 1)).await;
        let mut batches = Vec::new();
        for reason in ["stale", "infrastructure:lost"] {
            let batch = created(&db, ordinary(vec![a.clone()])).await;
            let mut abort = transition(&batch, 0, BatchState::Aborted);
            abort.reason = Some(reason.into());
            abort.entries = vec![(a.clone(), EntryDisposition::Requeued)];
            assert_eq!(
                transition_batch(&db, &abort).await.unwrap(),
                Fenced::Applied { generation: 1 }
            );
            batches.push(batch);
        }
        assert_eq!(
            requeue_history(&db, &a).await.unwrap(),
            vec![
                Requeue {
                    batch_id: batches[0].clone(),
                    batch_reason: Some("stale".into()),
                    at_ms: 20,
                },
                Requeue {
                    batch_id: batches[1].clone(),
                    batch_reason: Some("infrastructure:lost".into()),
                    at_ms: 20,
                },
            ]
        );
    }
}
