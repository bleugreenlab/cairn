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

text_enum!(
    /// Admission order class. The planner takes P0 unblocks first, then queue
    /// fixes, then ordinary heads, each oldest first.
    EntryPriority {
        P0Unblock => "p0_unblock",
        QueueFix => "queue_fix",
        Ordinary => "ordinary",
    }
);

/// How many queue-fix rounds an ejected head gets before the breaker stops
/// repairing it (tenet 1547). An ejected entry whose `fix_round` is below this
/// still has a repair owed, which the run queue's head-of-line tier reads.
pub const MERGE_QUEUE_FIX_ROUNDS: i64 = 2;

impl EntryPriority {
    /// Lower is admitted first.
    pub fn rank(self) -> u8 {
        match self {
            Self::P0Unblock => 0,
            Self::QueueFix => 1,
            Self::Ordinary => 2,
        }
    }
}

text_enum!(
    /// The rule-based risk tier recorded at check-in. A high-risk head runs
    /// alone. Model scores are judgment's ledger, never this column.
    RiskTier {
        Ordinary => "ordinary",
        High => "high",
    }
);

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

text_enum!(
    /// Why an entry left the queue without landing or being ejected.
    WithdrawReason {
        FilerRequested => "filer_requested",
        OperatorDirectMerge => "operator_direct_merge",
        IssueClosed => "issue_closed",
    }
);

text_enum!(
    /// The admission pool a batch runs in. Pool M runs declared fast lanes and
    /// never waits on Pool H.
    Pool {
        M => "m",
        H => "h",
    }
);

text_enum!(
    /// What a batch is for.
    BatchPurpose {
        /// Checked-in heads assembled on the current tip.
        Ordinary => "ordinary",
        /// A subset run to locate a culprit; never a landing verdict.
        RecoveryProbe => "recovery_probe",
        /// The members of a red batch left after a suspect is set aside,
        /// verified fresh before any of them land.
        Survivor => "survivor",
        /// A solo fix for a failure already on the base.
        MainRedFix => "main_red_fix",
    }
);

impl BatchPurpose {
    /// Whether the batch is built from members of a parent batch rather than
    /// from queued entries.
    pub fn derives_from_parent(self) -> bool {
        matches!(self, Self::RecoveryProbe | Self::Survivor)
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
        /// Back to the queue with its priority and check-in time unchanged.
        Requeued => "queued",
    }
);

impl EntryDisposition {
    fn state(self) -> EntryState {
        match self {
            Self::Landed => EntryState::Landed,
            Self::Ejected => EntryState::Ejected,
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
}

const ENTRY_COLUMNS: &str = "id, project_id, issue_id, branch, head_sha, authorization_ref, \
     priority, risk_tier, risk_reason, scope_json, evaluated_base_sha, quarantine_ref, \
     reentry_of, fix_round, checked_in_at_ms, first_checked_in_at_ms, state, state_reason, \
     state_since_ms, owner_batch_id";

fn map_entry(row: &turso::Row) -> DbResult<QueueEntry> {
    Ok(QueueEntry {
        id: row.text(0)?,
        project_id: row.text(1)?,
        issue_id: row.text(2)?,
        branch: row.text(3)?,
        head_sha: row.text(4)?,
        authorization_ref: row.text(5)?,
        priority: EntryPriority::parse(&row.text(6)?)?,
        risk_tier: RiskTier::parse(&row.text(7)?)?,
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
    })
}

/// How a check-in ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckIn {
    Inserted(String),
    /// The same head is already active: check-in is idempotent.
    AlreadyActive(String),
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
        pool: Pool::parse(&row.text(2)?)?,
        purpose: BatchPurpose::parse(&row.text(3)?)?,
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
    pub now_ms: i64,
}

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

#[allow(clippy::too_many_arguments)]
async fn record_event_conn(
    conn: &TrackedConnection,
    project_id: &str,
    subject_kind: &str,
    subject_id: &str,
    from: Option<&str>,
    to: &str,
    wait: Option<BatchWait>,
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
            opt_text(wait.map(BatchWait::as_str)),
            opt_text(reason),
            Value::Integer(at_ms),
        ],
    )
    .await?;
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
            BatchPurpose::parse(&row.text(1)?)?,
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
             state_since_ms = ?4, updated_ms = ?4 \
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
    .await
}

/// Check an authorized exact head into the queue. Idempotent for the same
/// head; a PR active at another head is refused until that entry leaves.
pub async fn check_in(db: &LocalDb, entry: &NewEntry) -> DbResult<CheckIn> {
    let entry = entry.clone();
    db.write(move |conn| {
        let entry = entry.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, head_sha FROM merge_queue_entries \
                     WHERE project_id = ?1 AND issue_id = ?2 AND state IN ('queued', 'batched')",
                    vec![text(&entry.project_id), text(&entry.issue_id)],
                )
                .await?;
            if let Some(row) = rows.next().await? {
                let (entry_id, head_sha) = (row.text(0)?, row.text(1)?);
                return Ok(if head_sha == entry.head_sha {
                    CheckIn::AlreadyActive(entry_id)
                } else {
                    CheckIn::ActiveAtOtherHead { entry_id, head_sha }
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
                 updated_ms) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, 'queued', \
                 ?13, ?13)",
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
            Ok(CheckIn::Inserted(id))
        })
    })
    .await
}

/// How a withdrawal ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Withdrawal {
    /// Withdrawn. `live_batch` names the live batch it was a member of, which
    /// the coordinator must abort: the candidate no longer has its authority.
    Withdrawn {
        live_batch: Option<String>,
    },
    /// Already out of the queue; nothing changed.
    AlreadyInactive(EntryState),
    Unknown,
}

/// Withdraw an entry. Idempotent.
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
            if !entry.state.is_active() {
                return Ok(Withdrawal::AlreadyInactive(entry.state));
            }
            let live_batch = entry.owner_batch_id.clone();
            set_entry_state_conn(
                conn,
                &entry,
                EntryState::Withdrawn,
                None,
                Some(reason.as_str()),
                now_ms,
            )
            .await?;
            Ok(Withdrawal::Withdrawn { live_batch })
        })
    })
    .await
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
                t.wait,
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
            for item in &t.outbox {
                enqueue_outbox_conn(conn, &batch.project_id, item, t.now_ms).await?;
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
    let changed = db
        .execute(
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
    db.execute(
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
    Ok(())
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
            now_ms: 20,
        }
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
}
