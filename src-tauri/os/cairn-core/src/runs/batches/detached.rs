//! A `run` batch that keeps running after its call has answered.
//!
//! A call that cannot suspend (its carrier cannot resume it in place, or the
//! project store stayed busy past its answer deadline) used to cancel its batch
//! so the call could answer in time. The executor was healthy; the batch died
//! only because Cairn could not record a wait. Now the call answers with a
//! handle instead and the batch runs to its own end. Its life from that moment
//! is one durable row, `run_batch_detached`, written before the call answers:
//!
//! - its result settles the row and, in the same write, queues Cairn's own
//!   notice for the job ([`settle_and_deliver`]), never a message from anyone;
//! - the node reads it at `cairn:~/batches/<request_id>`;
//! - an identical reissue is refused while it runs;
//! - the replay mutation boundary holds the branch while it runs unsettled, and
//!   its ending releases that hold through [`end`], the one place a detached
//!   batch reaches `base_advance::on_branch_hold_released`.
//!
//! A batch no machine has been handed yet is `parked`: its row names what it
//! waits for and holds no branch, and it becomes `running` when it is
//! granted a machine ([`bind_granted`]). A parked row never claims work that exists
//! nowhere.
//!
//! A runner restart does not settle it. Only the batch's report, or evidence
//! that it can no longer report, does. For a batch an earlier runner placed,
//! that evidence is about the machine that held it ([`holder_of`]): its own
//! report since the restart, not whether every other machine is attached.
//!
//! Its owner can always end it. A cancel that reaches no runner task and no
//! machine settles it `lost` ([`cancel_unheld`]), which releases the branch.
//! A lost batch's result that arrives afterwards is recorded on the row and
//! reported to the job ([`report_late`]), and never published: the branch was
//! released, and others may already have built on it.

use cairn_db::turso::params;

use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{DbResult, LocalDb, RowExt};

/// Where a detached batch stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DetachedState {
    /// No machine has been handed it yet; `waiting_on` says why.
    Parked,
    /// It has not reported, and nothing shows it cannot.
    Running,
    /// Its result arrived.
    Settled,
    /// Evidence shows it can no longer report; its outcome is unknown.
    Lost,
}

impl DetachedState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Parked => "parked",
            Self::Running => "running",
            Self::Settled => "settled",
            Self::Lost => "lost",
        }
    }

    fn parse(raw: &str) -> Self {
        match raw {
            "parked" => Self::Parked,
            "settled" => Self::Settled,
            "lost" => Self::Lost,
            _ => Self::Running,
        }
    }
}

/// One `run_batch_detached` row.
#[derive(Clone, Debug)]
pub struct DetachedBatch {
    pub request_id: String,
    pub job_id: String,
    pub run_id: String,
    pub label: Option<String>,
    /// The batch's normalized payload, compared by the reissue refusal.
    pub identity: Option<String>,
    pub commits: bool,
    /// Branch commit authority, derived by the canonical predicate when read
    /// and ended by [`Self::published_ms`]. The stored cache is not authority
    /// for legacy rows.
    pub holds_branch: bool,
    pub state: DetachedState,
    pub verdict: Option<String>,
    pub output: Option<String>,
    pub commit_id: Option<String>,
    /// Why its call could not suspend.
    pub reason: String,
    pub lost_evidence: Option<String>,
    pub created_ms: i64,
    pub settled_ms: Option<i64>,
    pub notified_ms: Option<i64>,
    /// What a later runner process needs to settle and publish the batch from
    /// a result it adopts (see [`super::adopted`]).
    pub settlement: Option<super::PersistedSettlement>,
    /// What a parked batch waits for, in a sentence.
    pub waiting_on: Option<String>,
    /// What a lost batch's machine reported after it was settled lost.
    pub late_report: Option<LateReport>,
    /// When its commit barrier finished ([`release_published`]): its commit
    /// is published, or it had none to publish. From then on it holds no
    /// branch, though its call may still be waiting inline for the write
    /// checks that commit fired.
    pub published_ms: Option<i64>,
    /// The number its ledger row took within its job: its `batches/{n}`
    /// handle. `None` for a batch received before the ledger existed.
    pub number: Option<u64>,
    /// Its owning job's home, resolved when the row is loaded. It decides how
    /// [`Self::handle`] names the batch ([`batch_handle`]).
    pub owner_home: Option<String>,
}

impl DetachedBatch {
    /// Its handle, as its owner's reader resolves it ([`batch_handle`]).
    pub fn handle(&self) -> String {
        batch_handle(self.owner_home.as_deref(), self.number, &self.request_id)
    }
}

/// A result that arrived for a batch already settled lost: recorded and
/// reported, never published.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LateReport {
    pub(crate) verdict: String,
    pub(crate) machine: String,
    pub(crate) received_ms: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub(crate) compile_footer: String,
    /// The commit its machine sealed, which was not published.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) commit: Option<String>,
}

const COLUMNS: &str = "request_id,job_id,run_id,label,identity,commits,holds_branch,state,verdict,output,commit_id,reason,lost_evidence,created_ms,settled_ms,notified_ms,settlement_json,waiting_on,late_report";

/// [`COLUMNS`] and the batch's number from its ledger row, for every read.
const SELECT_COLUMNS: &str = "request_id,job_id,run_id,label,identity,commits,holds_branch,state,verdict,output,commit_id,reason,lost_evidence,created_ms,settled_ms,notified_ms,settlement_json,waiting_on,late_report,(SELECT r.number FROM run_batch_requests r WHERE r.request_id=run_batch_detached.request_id),published_ms";

fn from_row(row: &cairn_db::turso::Row) -> DbResult<DetachedBatch> {
    let published_ms = row.opt_i64(20)?;
    Ok(DetachedBatch {
        request_id: row.text(0)?,
        job_id: row.text(1)?,
        run_id: row.text(2)?,
        label: row.opt_text(3)?,
        identity: row.opt_text(4)?,
        commits: row.i64(5)? != 0,
        // Host batches cannot carry commit authority. Ignore legacy cached
        // hold bits, including commitless home batches recorded as holding.
        // A published batch has nothing left to move on its branch.
        holds_branch: crate::runs::durable_suspend::run_batch_holds_branch(row.i64(5)? != 0, false)
            && published_ms.is_none()
            && DetachedState::parse(&row.text(7)?) == DetachedState::Running,
        state: DetachedState::parse(&row.text(7)?),
        verdict: row.opt_text(8)?,
        output: row.opt_text(9)?,
        commit_id: row.opt_text(10)?,
        reason: row.text(11)?,
        lost_evidence: row.opt_text(12)?,
        created_ms: row.i64(13)?,
        settled_ms: row.opt_i64(14)?,
        notified_ms: row.opt_i64(15)?,
        // A row this build cannot read keeps its batch settleable, with the
        // precise report in place of the commit.
        settlement: row
            .opt_text(16)?
            .and_then(|json| serde_json::from_str(&json).ok()),
        waiting_on: row.opt_text(17)?,
        late_report: row
            .opt_text(18)?
            .and_then(|json| serde_json::from_str(&json).ok()),
        number: row.opt_i64(19)?.and_then(|n| u64::try_from(n).ok()),
        published_ms,
        owner_home: None,
    })
}

/// `batches` with each one's owner home resolved, once per job.
async fn with_owner_homes(db: &LocalDb, mut batches: Vec<DetachedBatch>) -> Vec<DetachedBatch> {
    let mut homes: std::collections::HashMap<String, Option<String>> = Default::default();
    for batch in &mut batches {
        if !homes.contains_key(&batch.job_id) {
            let home = cairn_core_base::jobs::queries::home_uri_for_job(db, &batch.job_id)
                .await
                .ok()
                .flatten();
            homes.insert(batch.job_id.clone(), home);
        }
        batch.owner_home = homes[&batch.job_id].clone();
    }
    batches
}

/// Request ids whose detached batch has a resolver waiting on it in this
/// process. A `running` row outside this set was left by an earlier runner
/// incarnation: nothing here will hear its answer, so only its executor's
/// report or evidence that it can no longer report settles it.
static LIVE_RESOLVERS: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

/// Marks one detached batch as awaited in this process for as long as it lives.
pub struct LiveResolver(String);

impl LiveResolver {
    pub fn claim(request_id: &str) -> Self {
        LIVE_RESOLVERS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(request_id.to_string());
        Self(request_id.to_string())
    }
}

impl Drop for LiveResolver {
    fn drop(&mut self) {
        LIVE_RESOLVERS
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.0);
    }
}

/// The batches whose task is still running in this process, from preparation
/// through publication, by request id. It covers what the fleet registry does
/// not: a batch between placement attempts, or settling after its process
/// ended. Each entry is the batch's own control, so a cancel addressed by
/// request id reaches the one batch it names ([`super::cancel`]).
static LIVE_BATCHES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, std::sync::Arc<super::BatchControl>>>,
> = std::sync::LazyLock::new(Default::default);

/// Marks one batch's task as running for as long as it lives.
pub struct LiveBatch(String);

impl LiveBatch {
    pub fn claim(control: &std::sync::Arc<super::BatchControl>) -> Self {
        let request_id = control.request_id.clone();
        LIVE_BATCHES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(request_id.clone(), control.clone());
        PLACED_HERE
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(request_id.clone());
        Self(request_id)
    }

    /// A live batch under `request_id` with nothing behind it, for a test
    /// outside this module that needs only the registry to say it is alive.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn claim_for_test(request_id: &str) -> Self {
        Self::claim(&super::BatchControl::with_request_id(request_id, false))
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub fn begin_settling_for_test(&self) {
        assert!(live_control(&self.0).unwrap().begin_settling());
    }
}

/// The control of a batch whose task is running in this process.
pub fn live_control(request_id: &str) -> Option<std::sync::Arc<super::BatchControl>> {
    LIVE_BATCHES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .get(request_id)
        .cloned()
}

/// Snapshot admitted mutating batches, including calls that never detached.
pub(crate) fn live_mutating_owners() -> Vec<(String, BatchOwner)> {
    LIVE_BATCHES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .filter(|(_, control)| control.commits)
        .filter_map(|(id, control)| control.owner().map(|owner| (id.clone(), owner)))
        .collect()
}

/// Snapshot batches still holding their owner's environment, including read-only
/// batches admitted into the home rather than a disposable cell.
pub(crate) fn live_environment_owners() -> Vec<(String, BatchOwner)> {
    LIVE_BATCHES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .iter()
        .filter(|(_, control)| control.holds_branch())
        .filter_map(|(id, control)| control.owner().map(|owner| (id.clone(), owner)))
        .collect()
}

/// Who a live batch belongs to: its job, and that job's home URI (the
/// node or task whose `batches/<request_id>` addresses it).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchOwner {
    pub job_id: String,
    pub home: Option<String>,
}

/// The handle segment of a batch whose task is running in this process: its
/// number, or its request id before its ledger row exists.
pub fn live_segment(request_id: &str) -> Option<String> {
    live_control(request_id)
        .map(|control| batch_segment(control.ledger.number(), &control.request_id))
}

/// The owner of a batch whose task is running in this process, once its run
/// context has resolved.
pub fn live_owner(request_id: &str) -> Option<BatchOwner> {
    live_control(request_id)?.owner()
}

/// Where a batch whose task runs in this process stands now, in the terms a
/// reader deciding whether to wait for it needs.
pub fn live_progress(orch: &Orchestrator, request_id: &str) -> Option<BatchProgress> {
    orch.fleet
        .observed_home_checkout(request_id)
        .map(|(on, finishing)| BatchProgress::JobEnvironmentCheckout { on, finishing })
        .or_else(|| live_control(request_id).map(|control| control.progress(&orch.fleet)))
        .or_else(|| {
            orch.fleet
                .observed_publication(request_id)
                .map(BatchProgress::from)
        })
        .or_else(|| {
            orch.fleet
                .observed_preparation(request_id)
                .map(|(on, preparation)| BatchProgress::Preparing { on, preparation })
        })
}

/// The publication phase shared by batch and executor status surfaces, for a
/// batch whose task runs here. [`live_state`] also reads the fleet's own
/// observation, which covers a batch an earlier runner placed.
pub fn live_publication(request_id: &str) -> Option<BatchProgress> {
    live_control(request_id)?.publication_progress()
}

/// Name the observed upload on a live batch. A record only: whether the
/// result publishes is decided by the machine's terminal outcome.
pub fn note_publishing(request_id: &str, observed: &crate::fleet::ObservedPublication) {
    if let Some(control) = live_control(request_id) {
        control.note_publishing(observed);
    }
}

/// Record a cancel that was not sent because the batch was already
/// publishing. It goes where the batch already lives: its live task, whose
/// result text carries it and whose next attempt honours it if this one is
/// lost, and its durable settlement (a parked call's wait, a detached row),
/// from which a later runner that adopts the result seals it into the report.
/// A detached row's reason names it too, for its batch page. No record is
/// created for it: a parked call's own resolver delivers that result, and a
/// row would deliver it a second time.
pub async fn record_publication_cancel(
    db: &LocalDb,
    request_id: &str,
    by: &str,
) -> Result<(), String> {
    let note = format!(
        "{LATE_CANCEL_LEAD}; left to publish (by {by}, at {})",
        chrono::Utc::now().format("%H:%M UTC")
    );
    if let Some(control) = live_control(request_id) {
        control.record_late_cancel(by, note.clone());
    }
    let recorded = note_on_settlement(db, request_id, SettlementNote::LateCancel(note.clone()))
        .await
        .map_err(|error| format!("record late cancel: {error}"))?;
    if recorded == 0 {
        log::info!("run batch {request_id}: {note}; no new durable note recorded (already noted, sealed, or no settlement record)");
    }
    Ok(())
}

/// Record a principal's cancel, about to be sent to the batch's machine, on
/// its durable settlement: the one durable record of who cancelled a batch.
/// The machine's `Cancelled` answer may reach a later runner with no task for
/// it, and that runner names the cancel from this ([`attributed_result`]).
/// The first cancel is kept. A record whose settlement does not exist yet is
/// left without one rather than given a partial settlement.
pub(crate) async fn record_cancel(
    db: &LocalDb,
    request_id: &str,
    cancel: &super::DurableCancel,
) -> Result<(), String> {
    note_on_settlement(db, request_id, SettlementNote::Cancelled(cancel.clone()))
        .await
        .map(|_| ())
        .map_err(|error| format!("record cancel: {error}"))
}

/// How every late-cancel note opens, so a row with no settlement to key it
/// on can still tell whether its reason already names one.
const LATE_CANCEL_LEAD: &str = "cancel arrived after its commands finished";

/// What a cancel leaves on a batch's durable settlement.
#[derive(Clone, Debug)]
pub(crate) enum SettlementNote {
    /// A cancel left unsent because the batch was already publishing.
    LateCancel(String),
    /// A principal's cancel sent to the batch's machine.
    Cancelled(super::DurableCancel),
}

impl SettlementNote {
    /// Set this note on `settlement` unless it already carries one of its
    /// kind, reporting whether it did.
    fn apply(&self, settlement: &mut super::PersistedSettlement) -> bool {
        match self {
            Self::LateCancel(note) if settlement.late_cancel.is_none() => {
                settlement.late_cancel = Some(note.clone());
                true
            }
            Self::Cancelled(cancel) if settlement.cancelled.is_none() => {
                settlement.cancelled = Some(cancel.clone());
                true
            }
            _ => false,
        }
    }
}

/// The adopted outcome that closes a late cancel out: a sealed report.
const LATE_CANCEL_CLOSED_SQL: &str = "SELECT 1 FROM run_batch_adopted_outcomes WHERE request_id=?1 AND state IN ('published','delivered') LIMIT 1";

/// The adopted outcome that closes a principal's cancel out: any. Its
/// machine had already answered, so the cancel ended nothing that report
/// could name.
const CANCELLED_CLOSED_SQL: &str =
    "SELECT 1 FROM run_batch_adopted_outcomes WHERE request_id=?1 LIMIT 1";

/// A late cancel on an unsettled row: the first note of its settlement and its
/// reason, together. A row with no settlement keys first-ness on its reason.
const LATE_CANCEL_ROW_SQL: &str = "UPDATE run_batch_detached SET reason=reason || char(10) || ?2,
     settlement_json=CASE WHEN json_type(settlement_json)='object' THEN json_set(settlement_json,'$.late_cancel',?2) ELSE settlement_json END
     WHERE request_id=?1 AND state IN ('parked','running')
       AND CASE WHEN json_type(settlement_json)='object' THEN json_extract(settlement_json,'$.late_cancel') IS NULL ELSE instr(reason,?3)=0 END";

/// A principal's cancel on an unsettled row's settlement, first kept.
const CANCELLED_ROW_SQL: &str =
    "UPDATE run_batch_detached SET settlement_json=json_set(settlement_json,'$.cancelled',json(?2))
     WHERE request_id=?1 AND state IN ('parked','running')
       AND json_type(settlement_json)='object'
       AND json_extract(settlement_json,'$.cancelled') IS NULL";

/// Set `note` on the durable settlement of each unsettled record of
/// `request_id`, once, in one write: its active run-batch wait, rewritten
/// through the canonical condition writer, and its unsettled detached row.
/// The first note of each kind is kept. Nothing is written once the batch's
/// adopted outcome closes the note out; the seal reads the note in a write of
/// its own, so a note lands either before it and is sealed, or after and is
/// refused.
pub(crate) async fn note_on_settlement(
    db: &LocalDb,
    request_id: &str,
    note: SettlementNote,
) -> DbResult<u64> {
    use crate::runs::durable_suspend::{self, Condition, ConditionColumns};
    let request_id = request_id.to_owned();
    db.write(move |c| {
        let (request_id, note) = (request_id.clone(), note.clone());
        Box::pin(async move {
            let closed = match note {
                SettlementNote::LateCancel(_) => LATE_CANCEL_CLOSED_SQL,
                SettlementNote::Cancelled(_) => CANCELLED_CLOSED_SQL,
            };
            let mut rows = c.query(closed, params![request_id.as_str()]).await?;
            if rows.next().await?.is_some() {
                return Ok(0);
            }
            drop(rows);
            let mut written = 0;
            if let Some(mut wait) =
                durable_suspend::active_run_batch_wait_conn(c, &request_id).await?
            {
                if let Condition::RunBatch {
                    settlement: Some(settlement),
                    ..
                } = &mut wait.condition
                {
                    if note.apply(settlement) {
                        let columns = ConditionColumns::of(&wait.condition, wait.deadline)
                            .map_err(cairn_core_base::storage::DbError::internal)?;
                        if durable_suspend::store_columns_conn(c, &wait.id, &columns, wait.deadline)
                            .await?
                        {
                            written += 1;
                        }
                    }
                }
            }
            written += match &note {
                SettlementNote::LateCancel(text) => {
                    c.execute(
                        LATE_CANCEL_ROW_SQL,
                        params![request_id.as_str(), text.as_str(), LATE_CANCEL_LEAD],
                    )
                    .await?
                }
                SettlementNote::Cancelled(cancel) => {
                    let json = serde_json::to_string(cancel).map_err(|error| {
                        cairn_core_base::storage::DbError::internal(error.to_string())
                    })?;
                    c.execute(
                        CANCELLED_ROW_SQL,
                        params![request_id.as_str(), json.as_str()],
                    )
                    .await?
                }
            };
            Ok(written)
        })
    })
    .await
}

/// The `Adjusted:` lines the call of live batch `request_id` carries
/// ([`super::BatchControl::call_notes`]), for a wait that takes that call over
/// and so answers it; empty when there is no such batch or no line.
pub fn call_notes(request_id: Option<&str>) -> Vec<String> {
    request_id
        .and_then(live_control)
        .and_then(|control| control.call_notes.get().cloned())
        .unwrap_or_default()
}

/// Item `index` of a live batch has started. Reached from the host item loop
/// and from a machine's per-item report; a request with no live batch here (a
/// check lane, a batch an earlier runner placed) is ignored.
pub fn note_item_started(request_id: &str, index: usize) {
    if let Some(control) = live_control(request_id) {
        control.item_started(index, chrono::Utc::now().timestamp_millis());
    }
}

/// Item `index` of a live batch has finished, succeeding or not. Reports come
/// through the attempt's own runner context, which settles before any retry
/// begins, so a lost attempt's reports never reach the next one.
pub fn note_item_finished(request_id: &str, index: usize, succeeded: bool) {
    if let Some(control) = live_control(request_id) {
        control.item_finished(index, succeeded);
    }
}

/// Item `index` of a live batch reported progress: `line` is the latest thing
/// its MCP server said, already bounded and scrubbed for display. Display
/// only; it changes nothing about how the batch settles.
pub fn note_item_progress(request_id: &str, index: usize, line: String) {
    if let Some(control) = live_control(request_id) {
        control.item_progress(index, line);
    }
}

/// The longest item header a progress line quotes; a shell item's header is
/// its whole command line.
const PROGRESS_HEADER_CHARS: usize = 80;

/// Where a live batch stands, for the rebase hold and the batch's own page.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BatchProgress {
    /// No machine has it: `waiting` is what it waits for.
    Queued { waiting: String },
    /// One item is running: item `index` (0-based) of `total`, since
    /// `since_ms` (Unix milliseconds). `note` is the latest progress its MCP
    /// server reported, if it is an MCP-tool item that reported any.
    Running {
        index: usize,
        total: usize,
        header: String,
        since_ms: i64,
        note: Option<String>,
    },
    /// Several items of a parallel batch are running, the earliest since
    /// `since_ms`. `note` is the lowest-indexed running item's latest reported
    /// progress, with its index.
    Parallel {
        running: usize,
        total: usize,
        since_ms: i64,
        note: Option<(usize, String)>,
    },
    /// A machine has admitted it and is preparing it: no command has
    /// spawned. `preparation` is the machine's own report of the phase, the
    /// cell, and since when.
    Preparing {
        on: String,
        preparation: cairn_common::executor_protocol::PreparingCellRequest,
    },
    /// The batch has answered; its independently owned shared-home move has not.
    JobEnvironmentCheckout {
        on: String,
        finishing: cairn_common::executor_protocol::FinishingCellRequest,
    },
    /// A machine has it, but it has not reported per-item progress.
    Placed { on: String },
    /// Its task is alive here but no machine holds it: between placement
    /// attempts.
    InRunner,
    /// Settlement has begun: it is publishing its result, and any commit it
    /// carries is being written.
    Settling,
    /// Commands ended; the machine is assembling or uploading its result.
    Publishing {
        delta_bytes: Option<u64>,
        since_ms: i64,
    },
    /// Its result is published and its branch released; its call is still
    /// waiting inline for the write checks its commit fired.
    AwaitingWriteChecks { since_ms: i64 },
}

impl BatchProgress {
    /// The stage this names, as the request ledger records a call dropped
    /// while its batch stood here.
    pub fn stage(&self) -> String {
        match self {
            Self::Queued { waiting } => format!("admission ({waiting})"),
            Self::Running { .. } | Self::Parallel { .. } => "running".to_string(),
            Self::Preparing { on, preparation } => {
                format!("preparing on {on} ({})", preparation.phase.describe())
            }
            Self::JobEnvironmentCheckout { .. } => {
                "finishing its job environment's checkout".into()
            }
            Self::Placed { on } => format!("placed on {on}"),
            Self::InRunner => "received".to_string(),
            Self::Settling | Self::Publishing { .. } => "publishing".to_string(),
            Self::AwaitingWriteChecks { .. } => "published, awaiting write checks".to_string(),
        }
    }
}

impl From<crate::fleet::ObservedPublication> for BatchProgress {
    fn from(observed: crate::fleet::ObservedPublication) -> Self {
        Self::Publishing {
            delta_bytes: observed.delta_bytes,
            since_ms: observed.since_ms,
        }
    }
}

impl BatchProgress {
    /// One clause, as `now_ms` sees it: ``now running item 3 of 5 (`cargo
    /// nextest run`) for 14m 2s``.
    pub fn describe(&self, now_ms: i64) -> String {
        let elapsed = |since: i64| {
            cairn_core_base::duration::human_duration(now_ms.saturating_sub(since).max(0) as u64)
        };
        match self {
            Self::Queued { waiting } => format!("queued for a machine: {waiting}"),
            Self::Running {
                index,
                total,
                header,
                since_ms,
                note,
            } => {
                let mut quoted: String = header.chars().take(PROGRESS_HEADER_CHARS).collect();
                if header.chars().count() > PROGRESS_HEADER_CHARS {
                    quoted.push('…');
                }
                let reported = note
                    .as_ref()
                    .map(|note| format!("; its server last reported \"{note}\""))
                    .unwrap_or_default();
                format!(
                    "now running item {} of {total} (`{quoted}`) for {}{reported}",
                    index + 1,
                    elapsed(*since_ms)
                )
            }
            Self::Parallel {
                running,
                total,
                since_ms,
                note,
            } => {
                let reported = note
                    .as_ref()
                    .map(|(index, note)| format!("; item {} last reported \"{note}\"", index + 1))
                    .unwrap_or_default();
                format!(
                    "now running {running} of its {total} items in parallel, the first for {}{reported}",
                    elapsed(*since_ms)
                )
            }
            Self::Preparing { on, preparation } => describe_preparation(on, preparation, now_ms),
            Self::JobEnvironmentCheckout { on, finishing } => {
                let since_ms = finishing.phase_since_unix_ms as i64;
                let since = chrono::DateTime::from_timestamp_millis(since_ms)
                    .map(|time| time.format("%H:%M:%S UTC").to_string())
                    .unwrap_or_else(|| "unknown".into());
                format!(
                    "the batch has stopped; its job environment is finishing a checkout move in cell `{}` on `{on}` since {since} ({}), holding the environment until the move ends",
                    finishing.cell_id,
                    elapsed(since_ms)
                )
            }
            Self::Placed { on } => {
                format!("placed on `{on}`; it has not reported per-item progress")
            }
            Self::InRunner => {
                "between placement attempts; no machine holds it right now".to_string()
            }
            Self::Publishing {
                delta_bytes,
                since_ms,
            } => {
                let since = chrono::DateTime::from_timestamp_millis(*since_ms)
                    .map(|time| time.format("%H:%M").to_string())
                    .unwrap_or_else(|| "unknown".into());
                match delta_bytes {
                    Some(bytes) => format!(
                        "publishing result (delta upload {:.1} MB, since {since})",
                        *bytes as f64 / 1_000_000.0
                    ),
                    None => format!("publishing result (since {since})"),
                }
            }
            Self::Settling => {
                "publishing its result now; a commit it carries is being written".to_string()
            }
            Self::AwaitingWriteChecks { since_ms } => published_phrase(*since_ms),
        }
    }
}

/// A batch whose barrier finished at `since_ms`, as every surface says it.
fn published_phrase(since_ms: i64) -> String {
    let since = chrono::DateTime::from_timestamp_millis(since_ms)
        .map(|time| time.format("%H:%M:%S UTC").to_string())
        .unwrap_or_else(|| "unknown".into());
    format!("published its result at {since} and holds no branch; its call is waiting for the write checks its commit fired")
}

/// The longest preparation detail a progress line quotes: a setup command
/// line, or why a new cell is cold.
const PREPARATION_DETAIL_CHARS: usize = 200;

/// One clause for a batch its machine is still preparing: ``preparing on
/// `local` since 05:43:39 UTC (4m 52s); no command has started: running
/// project setup in cell `slot-490` (`bun install`) for 4m 44s``.
fn describe_preparation(
    on: &str,
    preparation: &cairn_common::executor_protocol::PreparingCellRequest,
    now_ms: i64,
) -> String {
    use cairn_common::executor_protocol::PreparationPhase;
    let elapsed = |since: u64| {
        cairn_core_base::duration::human_duration(now_ms.saturating_sub(since as i64).max(0) as u64)
    };
    let since = chrono::DateTime::from_timestamp_millis(preparation.preparing_since_unix_ms as i64)
        .map(|time| time.format("%H:%M:%S UTC").to_string())
        .unwrap_or_else(|| "an unknown time".into());
    let cell = preparation
        .cell_id
        .as_ref()
        .map(|cell| format!(" in cell `{cell}`"))
        .unwrap_or_default();
    let detail = preparation
        .detail
        .as_deref()
        .filter(|detail| !detail.is_empty())
        .map(|detail| {
            let mut quoted: String = detail.chars().take(PREPARATION_DETAIL_CHARS).collect();
            if detail.chars().count() > PREPARATION_DETAIL_CHARS {
                quoted.push('…');
            }
            match preparation.phase {
                // A setup detail is the commands themselves.
                PreparationPhase::Setup => format!(" (`{quoted}`)"),
                _ => format!(": {quoted}"),
            }
        })
        .unwrap_or_default();
    format!(
        "preparing on `{on}` since {since} ({}); no command has started: {}{cell}{detail}, for {}",
        elapsed(preparation.preparing_since_unix_ms),
        preparation.phase.describe(),
        elapsed(preparation.phase_since_unix_ms),
    )
}

/// Every request this runner process started a batch task for. For one of
/// these, the task and fleet registries are complete, so their silence is
/// verified death; for any other, only its machines' reports speak.
static PLACED_HERE: std::sync::LazyLock<std::sync::Mutex<std::collections::HashSet<String>>> =
    std::sync::LazyLock::new(Default::default);

pub(crate) fn placed_here(request_id: &str) -> bool {
    PLACED_HERE
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .contains(request_id)
}

impl Drop for LiveBatch {
    fn drop(&mut self) {
        LIVE_BATCHES
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.0);
    }
}

/// Whether a batch placed by this runner incarnation is still alive: its task
/// is running here, or the fleet still holds its request. For a request this
/// incarnation placed, `false` is verified death.
pub fn batch_is_live(orch: &Orchestrator, request_id: &str) -> bool {
    LIVE_BATCHES
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .contains_key(request_id)
        || orch.is_cell_request_in_flight(request_id)
}

/// Whether a resolver in this process is waiting on the batch's answer.
pub(crate) fn has_live_resolver(request_id: &str) -> bool {
    LIVE_RESOLVERS
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .contains(request_id)
}

/// Where an unsettled batch actually stands. A parked row says it itself
/// (`waiting_on`); for a running one the row says only that nothing has
/// settled it, so this asks the fleet's queue whether a machine has it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LiveState {
    Publishing {
        phase: String,
    },
    /// Its barrier finished at `since_ms` ([`DetachedBatch::published_ms`]):
    /// nothing of it is left to publish, and its call waits for write checks.
    Published {
        since_ms: i64,
    },
    /// Not yet handed to the fleet; `waiting` is what it waits for.
    Parked {
        waiting: String,
    },
    /// A machine claimed its attempt and reports preparing it: no command of
    /// it has started.
    Preparing {
        on: String,
    },
    /// A machine claimed its attempt and may be running it.
    Placed {
        on: String,
    },
    /// In the placement queue, and no machine has claimed it.
    Unplaced {
        wait: String,
    },
    /// Its task is alive here but no machine holds it right now: it is
    /// between placement attempts, or is publishing its result.
    InRunner,
    /// Nothing in this runner holds it, and a machine that could hold it has
    /// not reported since Cairn restarted; `machines` names them (empty when
    /// no machine is attached at all).
    Awaiting {
        machines: Vec<String>,
    },
    /// Nothing in this runner holds it; a batch an earlier runner placed is
    /// settled from its machine's report or from evidence it cannot report.
    Untracked,
}

/// `machines` as one phrase: `` `a` ``, `` `a`, `b` ``, or a machine.
fn machines_phrase(machines: &[String]) -> String {
    if machines.is_empty() {
        return "a machine".to_string();
    }
    machines
        .iter()
        .map(|machine| format!("`{machine}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

impl LiveState {
    /// The state as a running row's `State:` line and the batch list state it.
    fn headline(&self) -> String {
        match self {
            Self::Publishing { phase } => phase.clone(),
            Self::Published { .. } => {
                "published; its call is waiting for its write checks".to_string()
            }
            Self::Parked { waiting } => format!("parked, {waiting}"),
            Self::Preparing { on } => format!("preparing on `{on}`"),
            Self::Placed { on } => format!("running on `{on}`"),
            Self::Unplaced { .. } => "queued, not yet placed on any machine".to_string(),
            Self::InRunner => "in this runner, held by no machine right now".to_string(),
            Self::Awaiting { machines } => {
                format!("waiting for {} to report", machines_phrase(machines))
            }
            Self::Untracked => "running".to_string(),
        }
    }

    /// One sentence for a reader deciding whether to wait.
    pub fn sentence(&self) -> String {
        match self {
            Self::Parked { waiting } => format!("it has not started: it is {waiting}, and it holds no branch until a machine has it"),
            Self::Publishing { phase } => format!("it is {phase}; its branch releases when the result settles"),
            Self::Published { since_ms } => format!(
                "it {}. Its result returns on that call; writers on its branch are not held by it",
                published_phrase(*since_ms)
            ),
            Self::Preparing { on } => format!("`{on}` is preparing it; none of its commands has started yet"),
            Self::Placed { on } => format!("it is running on `{on}`"),
            Self::Unplaced { wait } => format!("no machine has taken it: it is {wait}"),
            Self::InRunner => "it is between placement attempts or publishing its result; no machine holds it right now".to_string(),
            Self::Awaiting { machines } => format!(
                "this runner holds no task for it, and {}, which could hold it, has not reported since Cairn restarted. It settles from that report; cancelling it settles it as lost now and releases its branch",
                machines_phrase(machines)
            ),
            Self::Untracked => "this runner holds no task for it, so it settles from its machine's own report or from evidence that it cannot report".to_string(),
        }
    }
}

/// Where an unsettled detached batch stands now: its own row for a parked
/// one, and the fleet's queue and this runner's task registry for a running
/// one.
pub fn live_state(orch: &Orchestrator, batch: &DetachedBatch) -> LiveState {
    let request_id = batch.request_id.as_str();
    if let Some(since_ms) = batch.published_ms {
        return LiveState::Published { since_ms };
    }
    if let Some(progress) = live_publication(request_id).or_else(|| {
        orch.fleet
            .observed_publication(request_id)
            .map(BatchProgress::from)
    }) {
        return LiveState::Publishing {
            phase: progress.describe(chrono::Utc::now().timestamp_millis()),
        };
    }
    if batch.state == DetachedState::Parked {
        return LiveState::Parked {
            waiting: batch
                .waiting_on
                .clone()
                .unwrap_or_else(|| "waiting to be placed".to_string()),
        };
    }
    match orch.fleet.cell_standing(request_id) {
        Some(cairn_fleet::execution_lifetime::CellStanding::Preparing { on, .. }) => {
            return LiveState::Preparing { on }
        }
        Some(cairn_fleet::execution_lifetime::CellStanding::Placed { on, .. }) => {
            return LiveState::Placed { on }
        }
        Some(cairn_fleet::execution_lifetime::CellStanding::Unplaced { wait, .. }) => {
            return LiveState::Unplaced { wait }
        }
        None => {}
    }
    if batch_is_live(orch, request_id) {
        return LiveState::InRunner;
    }
    let holder = batch
        .settlement
        .as_ref()
        .and_then(|settlement| settlement.placed_on.as_ref())
        .map(|placed| placed.executor_id.as_str());
    match orch.fleet.request_report(request_id, holder) {
        cairn_fleet::execution_lifetime::RequestReport::Held { executor_id } => LiveState::Placed {
            on: orch.fleet.executor_name_for_text(&executor_id),
        },
        cairn_fleet::execution_lifetime::RequestReport::Unknown { awaiting } => {
            LiveState::Awaiting { machines: awaiting }
        }
        _ => LiveState::Untracked,
    }
}

/// The machine durable evidence says held a batch an earlier runner placed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Holder {
    /// A machine claimed its attempt: named by the batch's own record, or by
    /// the execution queue journal's `claimed` event.
    Machine {
        placed: super::PlacedOn,
        /// When the journal recorded the claim.
        claimed_ms: Option<i64>,
        /// The claimed attempt's result reached a runner process that has
        /// since ended (the journal's `completed`, under a closed runner
        /// incarnation), at this time.
        delivered_ms: Option<i64>,
    },
    /// The journal shows it queued and never claimed by any machine, and
    /// every runner that queued it has ended. A later runner never places an
    /// earlier one's entries: its start closes them as expired
    /// (`fleet::queue::expire_previous_incarnations`), so no machine ever will.
    NeverClaimed {
        incarnation: String,
        last_state: String,
        last_ms: i64,
    },
    /// Nothing durable names a machine.
    Unrecorded,
}

impl Holder {
    /// The machine whose report decides the batch, when one is known.
    pub(crate) fn executor_id(&self) -> Option<&str> {
        match self {
            Self::Machine { placed, .. } => Some(placed.executor_id.as_str()),
            _ => None,
        }
    }

    pub(crate) fn placed(&self) -> Option<&super::PlacedOn> {
        match self {
            Self::Machine { placed, .. } => Some(placed),
            _ => None,
        }
    }
}

/// One `execution_queue` journal row, as [`holder_of`] reads it.
struct JournalRow {
    entry_id: String,
    state: String,
    executor_id: Option<String>,
    incarnation: String,
    created_ms: i64,
}

/// Who held `request_id`, from the batch's own record (`placed_on`) and the
/// runner's execution queue journal. The journal is runner-local, so it is
/// read from the private database whichever database holds the batch.
///
/// The queue journal exists to explain a binding, never to rebuild one
/// (`fleet::queue::QueueJournalRow`); this reads it as exactly that: evidence
/// about which machine one request was bound to.
pub async fn holder_of(
    orch: &Orchestrator,
    request_id: &str,
    placed_on: Option<&super::PlacedOn>,
) -> Result<Holder, String> {
    let local = &orch.db.local;
    let rows = local
        .query_all(
            "SELECT entry_id,state,executor_id,runner_incarnation,created_at FROM execution_queue INDEXED BY idx_execution_queue_request WHERE request_id=?1 ORDER BY created_at,sequence",
            params![request_id.to_string()],
            |row| {
                Ok(JournalRow {
                    entry_id: row.text(0)?,
                    state: row.text(1)?,
                    executor_id: row.opt_text(2)?,
                    incarnation: row.text(3)?,
                    created_ms: row.i64(4)?,
                })
            },
        )
        .await
        .map_err(|error| format!("read the queue journal of request {request_id}: {error}"))?;
    let closed = |incarnation: String| async move {
        local
            .query_opt_text(
                "SELECT runner_incarnation FROM execution_queue_closed_incarnations WHERE runner_incarnation=?1",
                (incarnation,),
            )
            .await
            .map(|found| found.is_some())
            .map_err(|error| format!("read which runners have ended: {error}"))
    };
    let claim = rows.iter().rev().find(|row| row.state == "claimed");
    let placed = match (placed_on, claim) {
        (Some(placed), _) => Some(placed.clone()),
        (None, Some(claim)) => claim
            .executor_id
            .as_ref()
            .map(|executor_id| super::PlacedOn {
                name: orch.fleet.executor_name_for_text(executor_id),
                executor_id: executor_id.clone(),
            }),
        (None, None) => None,
    };
    if let Some(placed) = placed {
        // The journal's account of the attempt, when it is the same machine's.
        let claim = claim.filter(|claim| claim.executor_id.as_deref() == Some(&placed.executor_id));
        let mut delivered_ms = None;
        if let Some(claim) = claim {
            let completed = rows.iter().find(|row| {
                row.entry_id == claim.entry_id
                    && row.state == "completed"
                    && row.created_ms >= claim.created_ms
            });
            if let Some(completed) = completed {
                if closed(completed.incarnation.clone()).await? {
                    delivered_ms = Some(completed.created_ms);
                }
            }
        }
        return Ok(Holder::Machine {
            placed,
            claimed_ms: claim.map(|claim| claim.created_ms),
            delivered_ms,
        });
    }
    // A start's expiry rows are written under the runner that closed the
    // entry, so only the rows that queued and offered it name who placed it.
    let placing: Vec<&JournalRow> = rows.iter().filter(|row| row.state != "expired").collect();
    let Some(last) = placing.last() else {
        return Ok(Holder::Unrecorded);
    };
    let mut incarnations: Vec<&str> = placing.iter().map(|row| row.incarnation.as_str()).collect();
    incarnations.dedup();
    for incarnation in &incarnations {
        if !closed(incarnation.to_string()).await? {
            return Ok(Holder::Unrecorded);
        }
    }
    Ok(Holder::NeverClaimed {
        incarnation: last.incarnation.clone(),
        last_state: last.state.clone(),
        last_ms: last.created_ms,
    })
}

/// A journal or row time, in the form the batch texts use.
fn at(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|time| time.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_else(|| ms.to_string())
}

/// Why a batch the journal shows was never claimed is lost.
pub(crate) fn never_claimed_evidence(incarnation: &str, last_state: &str, last_ms: i64) -> String {
    format!(
        "it was never claimed by any machine: the runner that queued it (incarnation {incarnation}) has ended with it still {last_state} (last recorded at {}), and a later runner does not place another runner's work",
        at(last_ms)
    )
}

/// Why a batch its holder no longer holds or lists is lost.
fn holder_gone_evidence(orch: &Orchestrator, holder: &Holder) -> String {
    let Holder::Machine {
        placed,
        claimed_ms,
        delivered_ms,
    } = holder
    else {
        return "every machine has reported its work since Cairn restarted, and none holds or finished it".to_string();
    };
    let claimed = claimed_ms
        .map(|ms| format!(" at {}", at(ms)))
        .unwrap_or_default();
    let mut evidence = if orch.fleet.link_generation(&placed.executor_id).is_some() {
        format!(
            "`{}`, which claimed it{claimed}, has reported since Cairn restarted and neither holds nor lists it",
            placed.name
        )
    } else {
        format!(
            "`{}`, which claimed it{claimed}, is no longer enrolled, so it can never report it",
            placed.name
        )
    };
    if let Some(delivered) = delivered_ms {
        evidence.push_str(&format!(
            "; its machine delivered its result at {} to a runner process that ended before settling it",
            at(*delivered)
        ));
    }
    evidence
}

/// Whether `home` has a batches collection. A node, task or thread home does;
/// a service home does not.
pub fn home_has_batches(home: &str) -> bool {
    matches!(
        cairn_uri::parse_uri(&format!("{home}/batches"))
            .and_then(|resource| cairn_uri::delegate_thread_descendant(resource).ok()),
        Some(
            cairn_uri::CairnResource::NodeBatches { .. }
                | cairn_uri::CairnResource::TaskBatches { .. }
        )
    )
}

/// How a text names a batch for whoever reads it; the handle reads the batch's
/// whole lifecycle.
///
/// Where the owner's home has a batches collection, the owner is the reader and
/// the handle is `cairn:~/batches/{n}`, which that home resolves. A service
/// home has none, and its call's result is read by another job, whose own `~`
/// would open a different batch of the same number; so the handle is the
/// project's request address, which names the same batch from any home. With
/// no owner resolved yet, the reader is the caller.
pub fn batch_handle(owner_home: Option<&str>, number: Option<u64>, request_id: &str) -> String {
    owner_home
        .and_then(|home| request_address_beside(home, request_id))
        .unwrap_or_else(|| format!("cairn:~/batches/{}", batch_segment(number, request_id)))
}

/// The project request address of a batch whose owner `home` has no batches
/// collection; `None` when it has one, or names no project.
fn request_address_beside(home: &str, request_id: &str) -> Option<String> {
    if home_has_batches(home) {
        return None;
    }
    let home = cairn_uri::parse_uri(home)?;
    Some(cairn_uri::build_project_request_uri(
        home.project_key()?,
        request_id,
    ))
}

/// A batch's handle segment: its number, or for a batch received before the
/// ledger numbered batches, the request id it was addressed by then.
pub fn batch_segment(number: Option<u64>, request_id: &str) -> String {
    number.map_or_else(|| request_id.to_string(), |number| number.to_string())
}

/// A batch's canonical address from its owner's home URI: the typed node or
/// task batch builder when the home parses as one and the batch has its number,
/// the project's request address when the home has no batches collection
/// ([`home_has_batches`]), and its handle segment beneath the home otherwise.
pub fn batch_uri_under(home: &str, number: Option<u64>, request_id: &str) -> String {
    if let Some(address) = request_address_beside(home, request_id) {
        return address;
    }
    match (number, cairn_uri::parse_uri(home)) {
        (
            Some(batch),
            Some(cairn_uri::CairnResource::Node {
                project,
                number,
                exec_seq,
                node_id,
            }),
        ) => cairn_uri::build_node_batch_uri(&project, number, exec_seq, &node_id, batch),
        (
            Some(batch),
            Some(cairn_uri::CairnResource::Task {
                project,
                number,
                exec_seq,
                node_id,
                task_name,
            }),
        ) => {
            cairn_uri::build_task_batch_uri(&project, number, exec_seq, &node_id, &task_name, batch)
        }
        _ => format!("{home}/batches/{}", batch_segment(number, request_id)),
    }
}

/// The handle of the batch `request_id` names, from its ledger row's number and
/// owning job in whichever database holds it.
pub(crate) async fn handle_for(orch: &Orchestrator, request_id: &str) -> String {
    for db in orch.db.all_dbs().await {
        let row = db
            .query_opt(
                "SELECT number, job_id FROM run_batch_requests WHERE request_id=?1",
                params![request_id.to_string()],
                |row| Ok((row.opt_i64(0)?, row.text(1)?)),
            )
            .await;
        if let Ok(Some((number, job_id))) = row {
            let home = cairn_core_base::jobs::queries::home_uri_for_job(&db, &job_id)
                .await
                .ok()
                .flatten();
            return batch_handle(
                home.as_deref(),
                number.and_then(|number| u64::try_from(number).ok()),
                request_id,
            );
        }
    }
    batch_handle(None, None, request_id)
}

/// The sentence every handle text ends with: the exact call that pauses until
/// the batch settles. It names `handle` as given, so a reader of another
/// node's batch waits on the same address it was told about.
pub fn wait_line(handle: &str) -> String {
    format!(
        "To pause until it settles, wait on it: `run({{commands:[{{waitFor:{{kind:\"batch\",ref:\"{handle}\"}}}}]}})`."
    )
}

/// What a call that detached answers with.
pub fn detach_answer_text(handle: &str, reason: &str) -> String {
    format!(
        "This batch is still running. Cairn could not suspend this call ({reason}), so the call answers now instead. Nothing was cancelled. When it settles, Cairn delivers its result to this job as a notice, and you can read it and its whole lifecycle any time at `{handle}`. Do not re-run it. {}",
        wait_line(handle)
    )
}

/// What a call answers with when a steered message from `from` (an agent's
/// home, the operator, or `system`) set it aside while its batch ran (tenet
/// 1439): the turn reads the message next. One sentence each says that the
/// work is still running, where its result arrives, and that running it again
/// would duplicate it.
pub fn steered_answer_text(handle: &str, from: &str) -> String {
    format!(
        "This batch is still running: this call answered early so a message from {from} could reach you, and that message follows this result. Its result arrives in this job as a notice when the batch settles, and `{handle}` shows where it stands now. Running it again would start the same work a second time beside this one; if the message means you no longer need it, cancel it at `{handle}`. {}",
        wait_line(handle)
    )
}

/// [`steered_answer_text`] for a batch no machine has yet: it keeps its place
/// in the queue rather than running.
pub fn steered_unplaced_answer_text(handle: &str, from: &str, waiting: &str) -> String {
    format!(
        "This batch has not started yet: it is {waiting} and keeps its place in the queue, and this call answered early so a message from {from} could reach you; that message follows this result. Its result arrives in this job as a notice when the batch settles, and `{handle}` shows where it stands now. Running it again would start the same work a second time beside this one; if the message means you no longer need it, cancel it at `{handle}`. {}",
        wait_line(handle)
    )
}

/// What a call answers with when the turn that made it ended before its batch
/// did. The turn's end-of-turn settlement writes the agent's own answer
/// ([`crate::orchestrator::lifecycle::unanswered_calls`]); this one goes to a
/// socket nobody reads, and says the same.
pub fn turn_ended_answer_text(handle: &str) -> String {
    format!(
        "Your turn ended before this call answered. Cairn kept its batch running; its result arrives in this job as a notice when it settles, and `{handle}` shows where it stands now. Do not run it again. {}",
        wait_line(handle)
    )
}

/// What a call answers with when its batch finished after a sibling call
/// suspended its turn and its carrier ended the call with it. Nobody reads this
/// reply; the result itself went to the job as a notice.
pub fn turn_suspended_answer_text(handle: &str) -> String {
    format!(
        "This batch finished after a sibling call suspended this turn, which ended this call, so the call could not carry its result. Cairn kept its output and delivered it to this job as a notice; `{handle}` holds the output and its whole lifecycle. Do not re-run it."
    )
}

/// What a call whose host batch went to the background answers with: an
/// item asked for it, or an MCP-tool call that declared no `timeout` outlived
/// the window. Nothing failed, so this is not an error. It names the handle and
/// the notice, shows how to cancel, and warns that calling the tool again only
/// starts the same work a second time.
pub fn background_answer_text(handle: &str, reason: &str) -> String {
    format!(
        "This batch is still running in the background ({reason}), so the call answers now and your turn continues. Nothing was cancelled. When it settles, Cairn delivers its result to this job as a notice, and `{handle}` shows where it stands and its whole lifecycle. Do not call the tool again: a second call starts the same work over beside this one. To stop it, write {{target:\"{handle}\", mode:\"patch\", payload:{{action:\"cancel\"}}}}. To have a call wait for an MCP-tool or response item's answer instead, give the item `background: false` or a `timeout`. {}",
        wait_line(handle)
    )
}

/// Why a running row that never left this Cairn process can no longer report:
/// no settlement names a machine and the execution queue never saw it. That is
/// a host batch (the MCP-tool, response and model calls Cairn makes itself), or
/// a routed batch stopped before it was queued.
const RAN_INSIDE_CAIRN: &str = "it was running inside Cairn itself rather than on a machine, and Cairn restarted before it answered, which ended it";

/// What a call that detached a batch no machine has yet answers with.
pub fn detach_answer_parked_text(handle: &str, reason: &str, waiting: &str) -> String {
    format!(
        "This batch has not started yet: it is {waiting}. Cairn could not suspend this call ({reason}), so the call answers now instead. Nothing was cancelled, and it holds no branch until it starts. When it settles, Cairn delivers its result to this job as a notice, and `{handle}` shows where it stands and its whole lifecycle. Do not re-run it. {}",
        wait_line(handle)
    )
}

/// What a reissue of a batch still unsettled detached is told: which batch
/// it is, where it stands now, and how to wait on it.
pub fn reissue_refusal_text(handle: &str, live: &LiveState) -> String {
    format!(
        "This batch is already in flight as `{handle}`, detached from the call that issued it: {}. Nothing new was started. Wait on it instead of re-running it: its result reaches this job as a notice when it settles, and `{handle}` shows where it stands now. {}",
        live.sentence(),
        wait_line(handle),
    )
}

/// Save the comparison before finishing the row and queuing its notice.
/// A call that has not detached has no row; its settlement carries the same
/// value if it detaches later.
pub(crate) async fn record_snapshot(
    db: &LocalDb,
    request_id: &str,
    attribution: &super::SnapshotAttribution,
) -> Result<(), String> {
    let attribution = serde_json::to_string(attribution).map_err(|error| error.to_string())?;
    db.execute(
        "UPDATE run_batch_detached SET settlement_json=json_set(settlement_json,'$.snapshot_attribution',json(?2)) WHERE request_id=?1 AND settlement_json IS NOT NULL",
        params![request_id, attribution],
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

pub fn snapshot_phrase(batch: &DetachedBatch) -> Option<String> {
    batch
        .settlement
        .as_ref()?
        .snapshot_attribution
        .as_ref()
        .map(super::SnapshotAttribution::line)
}

fn label_of(batch: &DetachedBatch) -> &str {
    batch.label.as_deref().unwrap_or("unnamed")
}

/// How the notice and the handle state what the batch committed. A batch with
/// no `commit_msg` cannot have committed, and says so plainly.
pub fn commit_phrase(batch: &DetachedBatch) -> String {
    match (batch.commits, batch.commit_id.as_deref()) {
        (true, Some(commit)) => format!("commit {}", &commit[..commit.len().min(12)]),
        _ => "committed nothing".to_string(),
    }
}

/// Cairn's sentence about a detached batch, as its job receives it. It is the
/// whole notice: the full output stays behind the handle.
pub(crate) fn notice_sentence(batch: &DetachedBatch) -> String {
    let handle = batch.handle();
    match batch.state {
        DetachedState::Lost => format!(
            "Your run batch '{}' ({handle}) can no longer report ({}); its outcome is unknown, and the handle shows what was recorded.",
            label_of(batch),
            batch.lost_evidence.as_deref().unwrap_or("no evidence was recorded")
        ),
        _ => format!(
            "Your run batch '{}' ({handle}) finished: {}, {}.{}",
            label_of(batch),
            batch.verdict.as_deref().unwrap_or("finished"),
            commit_phrase(batch),
            snapshot_phrase(batch).map(|line| format!(" {line}")).unwrap_or_default()
        ),
    }
}

pub use cairn_workflow::advancement::recompute::INLINE_CAPTURE;

pub async fn detach_inline(db: &LocalDb, request_id: &str, reason: &str) -> Result<(), String> {
    db.execute(
        "UPDATE run_batch_detached SET reason=?2 WHERE request_id=?1 AND reason=?3",
        (
            request_id.to_string(),
            reason.to_string(),
            INLINE_CAPTURE.to_string(),
        ),
    )
    .await
    .map(|_| ())
    .map_err(|error| error.to_string())
}

/// What became of a late result's changes.
fn late_publication_sentence(batch: &DetachedBatch, late: &LateReport) -> String {
    match (late.commit.as_deref(), batch.commits) {
        (Some(commit), _) => format!(
            "Its commit {} was not published, because the batch had already been settled and its branch released; re-run it if the work still matters.",
            &commit[..commit.len().min(12)]
        ),
        (None, true) => "Nothing of it was published, because the batch had already been settled and its branch released; re-run it if the work still matters.".to_string(),
        (None, false) => "It had no commit_msg, so it changed nothing.".to_string(),
    }
}

/// Cairn's second notice for a lost batch whose machine reported afterwards.
pub fn late_notice_sentence(batch: &DetachedBatch, late: &LateReport) -> String {
    format!(
        "Your run batch '{}' ({}), settled lost at {} ({}), reported afterwards from {}: {}. {}{}",
        label_of(batch),
        batch.handle(),
        batch
            .settled_ms
            .map(at)
            .unwrap_or_else(|| "an earlier time".into()),
        batch
            .lost_evidence
            .as_deref()
            .unwrap_or("no evidence was recorded"),
        late.machine,
        late.verdict,
        late_publication_sentence(batch, late),
        late.compile_footer
    )
}

/// One line for the node's batch list.
pub fn summary_line(batch: &DetachedBatch, home: &str, live: &LiveState) -> String {
    let state = match batch.state {
        DetachedState::Parked => format!(
            "parked, {}",
            batch
                .waiting_on
                .as_deref()
                .unwrap_or("waiting to be placed")
        ),
        DetachedState::Running => live.headline(),
        DetachedState::Settled => format!(
            "{}, {}",
            batch.verdict.as_deref().unwrap_or("finished"),
            commit_phrase(batch)
        ),
        DetachedState::Lost => "lost".to_string(),
    };
    format!(
        "`{home}/batches/{}` '{}': {state}",
        batch_segment(batch.number, &batch.request_id),
        label_of(batch)
    )
}

/// The verdict a settled batch's composed text states, when no settlement
/// recorded one: a failure of the run itself names itself by its opening.
/// The verdict of a batch every item of which succeeded. Every other verdict
/// names a failure, so a delivery that holds only a verdict (a result adopted
/// after a restart) answers its call as a failed tool result unless it is this.
pub const SUCCEEDED_VERDICT: &str = "succeeded";

pub fn verdict_from_text(text: &str) -> String {
    use super::records::{RUN_CANCELLED, RUN_NOT_EXECUTED, RUN_NOT_PUBLISHED, RUN_OUTCOME_UNKNOWN};
    if text.starts_with(RUN_NOT_EXECUTED) {
        "it could not execute".into()
    } else if text.starts_with(RUN_NOT_PUBLISHED) {
        "its commands ran but their changes could not be published".into()
    } else if text.starts_with(RUN_OUTCOME_UNKNOWN) {
        "its outcome is unknown".into()
    } else if text.starts_with(RUN_CANCELLED) {
        "it was cancelled".into()
    } else {
        "finished".into()
    }
}

/// Turn a run-batch wait whose batch outlives the wait into a detached batch:
/// `running`, carrying the wait's identity and branch scope, and settled later
/// by the wait's resolver or by its machine's report. Called inside the same
/// transaction as the wait's abandonment or diversion, and ahead of a
/// restart's resolution of it, so there is never a moment when a live batch
/// has no unsettled row. A wait that names no run batch writes nothing. The
/// settlement is wait `wait_id`'s as stored now, which carries any cancel
/// noted after `condition` was read.
pub(crate) async fn insert_converted(
    c: &cairn_db::storage::TrackedConnection,
    wait_id: &str,
    job_id: &str,
    run_id: &str,
    condition: &crate::runs::durable_suspend::Condition,
    reason: &str,
    now_ms: i64,
) -> DbResult<()> {
    insert_converted_as(c, wait_id, job_id, run_id, condition, reason, now_ms, None).await
}

/// [`insert_converted`] for a batch whose stage is known: `waiting_on` names
/// what a batch no machine has yet waits for, and its row is written parked,
/// for its live control to admit ([`super::BatchControl::adopt_converted_row`]).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn insert_converted_as(
    c: &cairn_db::storage::TrackedConnection,
    wait_id: &str,
    job_id: &str,
    run_id: &str,
    condition: &crate::runs::durable_suspend::Condition,
    reason: &str,
    now_ms: i64,
    waiting_on: Option<&str>,
) -> DbResult<()> {
    let crate::runs::durable_suspend::Condition::RunBatch {
        request_id,
        commits,
        label,
        identity,
        settlement,
        ..
    } = condition
    else {
        return Ok(());
    };
    let settlement = settlement
        .as_ref()
        .and_then(|settlement| serde_json::to_string(settlement).ok());
    c.execute(
        "INSERT OR IGNORE INTO run_batch_detached(request_id,job_id,run_id,label,identity,commits,holds_branch,state,reason,created_ms,settlement_json,waiting_on)
         VALUES(?1,?2,?3,?4,?5,?6,?7,CASE WHEN ?12 IS NULL THEN 'running' ELSE 'parked' END,?8,?9,
           COALESCE((SELECT json_extract(condition_json,'$.settlement')
             FROM agent_waits WHERE id=?11),?10),?12)",
        params![
            request_id.as_str(),
            job_id,
            run_id,
            label.as_deref(),
            identity.as_deref(),
            *commits as i64,
            condition.holds_branch() as i64,
            reason,
            now_ms,
            settlement,
            wait_id,
            waiting_on
        ],
    )
    .await?;
    crate::execution::resolution_cleanups::note_acquisition_conn(c, job_id).await?;
    // An inline capture already owns this request's row. Transfer delivery
    // with the wait's abandonment, in this same transaction.
    c.execute(
        "UPDATE run_batch_detached SET reason=?2 WHERE request_id=?1 AND reason=?3",
        params![request_id.as_str(), reason, INLINE_CAPTURE],
    )
    .await?;
    Ok(())
}

/// What a completion a machine still lists says about a batch whose runner
/// restarted before it reported, when the result itself never reached this
/// runner: its machine evicted it past its retention bound, or delivered it to
/// a runner process that did not live to record it.
pub(crate) fn completion_result(
    completion: &cairn_common::executor_protocol::CellCompletion,
    commits: bool,
) -> (String, String) {
    use cairn_common::executor_protocol::CellCompletionVerdict;
    let verdict = match completion.verdict {
        CellCompletionVerdict::Succeeded => SUCCEEDED_VERDICT,
        CellCompletionVerdict::Failed => "failed",
        CellCompletionVerdict::TimedOut => "timed out",
        CellCompletionVerdict::Cancelled => "it was cancelled",
        CellCompletionVerdict::Unavailable => "it could not execute",
    };
    let mut output = String::from(
        "Cairn restarted before this batch reported, so its full output was not recovered; its machine kept only the completion.",
    );
    if let Some(eviction) = completion.result_evicted.as_ref() {
        output.push_str(&format!(
            " Its machine dropped the full result, past the {} MiB it retains of results Cairn has not yet received.",
            eviction.bound_bytes / (1024 * 1024)
        ));
        if let Some(delta) = eviction.delta_commit.as_deref() {
            output.push_str(&format!(
                " The commit it sealed ({}) was dropped with it.",
                &delta[..delta.len().min(12)]
            ));
        }
    }
    if commits {
        output.push_str(" Its changes were not published: publication happens when Cairn receives the result, and it never did. Re-run it with its commit_msg if the work still matters.");
    }
    if let Some(tail) = completion.failure_output_tail.as_deref() {
        output.push_str("\n\nThe tail its machine kept:\n");
        output.push_str(tail);
    }
    (verdict.to_string(), output)
}

/// Settle the running rows whose resolver can no longer hear them, on evidence
/// only:
///
/// - a batch this runner process placed whose task, fleet request, and
///   resolver are all gone ended here without its result reaching anyone;
/// - a batch an earlier process placed is settled from the report of the
///   machine that claimed it ([`holder_of`], judged by
///   [`crate::fleet::Fleet::request_report`]): finished with the completion a
///   machine lists, or lost once its holder has reported without holding or
///   listing it. With no holder on record every machine that could hold it
///   must have reported;
/// - a batch the journal shows no machine ever claimed, queued by runners
///   that have all ended, is lost: no later runner places it.
///
/// A timer, a restart, attachment, or a registry miss alone settles nothing:
/// until the evidence arrives the row stands, says which machine it waits
/// for, and holds its branch until its owner cancels it. Each pass also wakes
/// jobs whose result notice is still waiting, so a wake lost to a crash after
/// settlement is made good.
pub async fn sweep_unreported(orch: &Orchestrator) -> usize {
    use cairn_fleet::execution_lifetime::RequestReport;
    let mut settled = 0;
    for db in orch.db.all_dbs().await {
        if let Ok(rows) = all_running(&db).await {
            for batch in rows {
                let id = batch.request_id.as_str();
                if has_live_resolver(id) || batch_is_live(orch, id) {
                    continue;
                }
                // An adopted result settles the row through its driver, and
                // its commit publishes there (`runs::batches::adopted`).
                if !placed_here(id) {
                    match super::adopted::has_open_adoption(&db, id).await {
                        Ok(false) => {}
                        Ok(true) => continue,
                        Err(error) => {
                            log::warn!("could not read whether run batch {id} has an adopted result: {error}");
                            continue;
                        }
                    }
                }
                let placed_on = batch
                    .settlement
                    .as_ref()
                    .and_then(|settlement| settlement.placed_on.as_ref());
                // A parked batch was never handed to any machine, so once the
                // task that would have placed it is gone nothing ever will.
                let finished = if batch.state == DetachedState::Parked {
                    super::adopted::settle_never_dispatched_captures(orch, &db, id).await;
                    mark_lost(
                        orch,
                        &db,
                        id,
                        &format!(
                            "it was never placed: it was still {} when the runner task that would have placed it ended",
                            batch.waiting_on.as_deref().unwrap_or("waiting to be placed")
                        ),
                    )
                    .await
                } else if placed_here(id) {
                    mark_lost(
                        orch,
                        &db,
                        id,
                        "its batch ended in this runner without its result reaching Cairn",
                    )
                    .await
                } else if batch.settlement.is_none() && never_queued(orch, id).await {
                    // No machine's report can ever decide it, so waiting for
                    // one would leave it running forever.
                    mark_lost(orch, &db, id, RAN_INSIDE_CAIRN).await
                } else if placed_on.is_some_and(super::PlacedOn::colocated) {
                    mark_lost(
                        orch,
                        &db,
                        id,
                        "it ran on `local`, this machine's own executor, which stops with Cairn when Cairn restarts",
                    )
                    .await
                } else {
                    let holder = match holder_of(orch, id, placed_on).await {
                        Ok(holder) => holder,
                        Err(error) => {
                            log::warn!("could not read which machine held run batch {id}: {error}");
                            continue;
                        }
                    };
                    // A reporting machine that holds or lists it decides it
                    // whatever the journal says: the journal explains, the
                    // machines' reports are the evidence.
                    match (orch.fleet.request_report(id, holder.executor_id()), &holder) {
                        (RequestReport::Held { .. }, _) => continue,
                        (
                            RequestReport::Unknown { .. } | RequestReport::Gone { .. },
                            Holder::NeverClaimed {
                                incarnation,
                                last_state,
                                last_ms,
                            },
                        ) => {
                            super::adopted::settle_never_dispatched_captures(orch, &db, id).await;
                            mark_lost(
                                orch,
                                &db,
                                id,
                                &never_claimed_evidence(incarnation, last_state, *last_ms),
                            )
                            .await
                        }
                        (RequestReport::Unknown { .. }, _) => continue,
                        (RequestReport::Completed(completion), _) => {
                            super::adopted::settle_completion_captures(orch, &db, &completion)
                                .await;
                            let (verdict, output) = completion_result(&completion, batch.commits);
                            end(
                                orch,
                                &db,
                                id,
                                Finish::Settled {
                                    verdict: &verdict,
                                    output: &output,
                                    commit_id: None,
                                },
                                true,
                            )
                            .await
                        }
                        (RequestReport::Gone { inventoried }, _) => {
                            super::adopted::settle_gone_captures(
                                orch,
                                &db,
                                id,
                                holder.executor_id(),
                                inventoried,
                            )
                            .await;
                            mark_lost(orch, &db, id, &holder_gone_evidence(orch, &holder)).await
                        }
                    }
                };
                if let Ok(Some(batch)) = finished {
                    wake_job(orch, &batch.job_id, &batch.request_id).await;
                    settled += 1;
                }
            }
        }
        for job_id in jobs_with_waiting_notices(&db).await {
            wake_job(orch, &job_id, "a waiting result notice").await;
        }
    }
    settled
}

/// Whether the execution queue journal has never seen `request_id`, so no
/// machine was ever offered it. A journal that cannot be read answers `false`:
/// the row then waits for a machine's report as before rather than being
/// written lost on no evidence.
async fn never_queued(orch: &Orchestrator, request_id: &str) -> bool {
    match orch
        .db
        .local
        .query_opt_text(
            "SELECT request_id FROM execution_queue INDEXED BY idx_execution_queue_request WHERE request_id=?1 LIMIT 1",
            (request_id.to_string(),),
        )
        .await
    {
        Ok(found) => found.is_none(),
        Err(error) => {
            log::warn!("could not read whether run batch {request_id} was ever queued: {error}");
            false
        }
    }
}

/// Jobs with a result notice Cairn owes them still queued: a run batch's, a
/// suspended call's whose turn had ended (`durable_suspend`), or a write's
/// that outlived its answer (`write::outcome`).
async fn jobs_with_waiting_notices(db: &LocalDb) -> Vec<String> {
    use crate::orchestrator::wakes::{
        SOURCE_KIND_DURABLE_WAIT, SOURCE_KIND_RUN_BATCH, SOURCE_KIND_WRITE_OUTCOME,
    };
    let cutoff =
        chrono::Utc::now().timestamp() - crate::orchestrator::wakes::NOTICE_DELIVERY_HORIZON_SECS;
    db.query_all(
        "SELECT DISTINCT job_id FROM suppressed_wakes WHERE source_kind IN (?2, ?3, ?4) AND delivered_at IS NULL AND created_at > ?1",
        params![
            cutoff,
            SOURCE_KIND_RUN_BATCH,
            SOURCE_KIND_DURABLE_WAIT,
            SOURCE_KIND_WRITE_OUTCOME
        ],
        |row| row.text(0),
    )
    .await
    .unwrap_or_default()
}

pub async fn insert(db: &LocalDb, batch: &DetachedBatch) -> Result<(), String> {
    let batch = batch.clone();
    db.write(|c| {
        let b = batch.clone();
        Box::pin(async move {
            c.execute(
                &format!("INSERT INTO run_batch_detached({COLUMNS}) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19)"),
                params![
                    b.request_id.as_str(),
                    b.job_id.as_str(),
                    b.run_id.as_str(),
                    b.label.as_deref(),
                    b.identity.as_deref(),
                    b.commits as i64,
                    b.holds_branch as i64,
                    b.state.as_str(),
                    b.verdict.as_deref(),
                    b.output.as_deref(),
                    b.commit_id.as_deref(),
                    b.reason.as_str(),
                    b.lost_evidence.as_deref(),
                    b.created_ms,
                    b.settled_ms,
                    b.notified_ms,
                    b.settlement
                        .as_ref()
                        .and_then(|settlement| serde_json::to_string(settlement).ok()),
                    b.waiting_on.as_deref(),
                    b.late_report
                        .as_ref()
                        .and_then(|late| serde_json::to_string(late).ok())
                ],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| format!("record detached run batch: {error}"))?;
    crate::execution::resolution_cleanups::note_acquisition_logged(db, &batch.job_id).await;
    Ok(())
}

pub async fn load(db: &LocalDb, request_id: &str) -> Result<Option<DetachedBatch>, String> {
    let batch = db
        .query_opt(
            format!("SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE request_id=?1"),
            params![request_id.to_string()],
            from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(with_owner_homes(db, batch.into_iter().collect())
        .await
        .pop())
}

/// Every detached batch of one job, newest first.
pub async fn for_job(db: &LocalDb, job_id: &str) -> Result<Vec<DetachedBatch>, String> {
    let batches = db
        .query_all(
            format!(
                "SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE job_id=?1 ORDER BY created_ms DESC"
            ),
            params![job_id.to_string()],
            from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(with_owner_homes(db, batches).await)
}

/// Record the bound execution metadata and hold in the same durable operation.
/// A restart must never see running authority with the provisional base.
/// Cancel notes can be patched concurrently without the runner's record gate;
/// their durable provenance wins over the replacement snapshot.
pub async fn bind_granted(
    db: &LocalDb,
    request_id: &str,
    holds_branch: bool,
    settlement_json: &str,
) -> Result<bool, String> {
    db.execute(
        "UPDATE run_batch_detached SET state='running',holds_branch=?2,waiting_on=NULL,settlement_json=json_set(?3,'$.cancelled',json(COALESCE(json_extract(settlement_json,'$.cancelled'),json_extract(?3,'$.cancelled'),'null')),'$.late_cancel',COALESCE(json_extract(settlement_json,'$.late_cancel'),json_extract(?3,'$.late_cancel'))) WHERE request_id=?1 AND state IN ('parked','running')",
        (request_id.to_owned(), holds_branch as i64, settlement_json.to_owned()),
    ).await
        .map(|changed| changed > 0)
        .map_err(|error| format!("bind detached run batch: {error}"))
}

/// Withdraw a candidate that never reached Granted. The completed database
/// write is observed before this runs, so it cannot race a late COMMIT.
pub(crate) async fn discard_granted(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    settlement_json: &str,
) -> Result<(), String> {
    let changed = db.execute(
        "UPDATE run_batch_detached SET state='parked',holds_branch=0,waiting_on='waiting to be placed',settlement_json=json_set(?2,'$.cancelled',json(COALESCE(json_extract(settlement_json,'$.cancelled'),json_extract(?2,'$.cancelled'),'null')),'$.late_cancel',COALESCE(json_extract(settlement_json,'$.late_cancel'),json_extract(?2,'$.late_cancel'))) WHERE request_id=?1 AND state='running' AND published_ms IS NULL",
        (request_id.to_owned(), settlement_json.to_owned()),
    ).await.map_err(|error| format!("Could not withdraw durable grant: {error}"))?;
    if changed > 0 {
        if let Some(batch) = load(db, request_id).await? {
            if batch.commits {
                crate::orchestrator::base_advance::on_branch_hold_released(orch, &batch.job_id);
            }
        }
    }
    Ok(())
}

/// A parked batch has been submitted to the fleet. Its state changes without
/// changing commit authority's hold. `false` when the row was not parked.
pub(crate) async fn mark_admitted(
    db: &LocalDb,
    request_id: &str,
    holds_branch: bool,
) -> Result<bool, String> {
    let id = request_id.to_string();
    db.write(|c| {
        let id = id.clone();
        Box::pin(async move {
            let changed = c
                .execute(
                    "UPDATE run_batch_detached SET state='running',holds_branch=?2,waiting_on=NULL WHERE request_id=?1 AND state='parked'",
                    params![id, holds_branch as i64],
                )
                .await?;
            Ok(changed > 0)
        })
    })
    .await
    .map_err(|error| format!("admit detached run batch: {error}"))
}

/// The batch's commit barrier has finished: its commit is published, or it had
/// none to publish. Nothing it still does can move its branch, so its hold ends
/// here rather than when its call answers, which for a committing batch is
/// after the inline wait for its write checks (up to two minutes). A fixer
/// commit from that wave publishes through its own branch preparation, never
/// under this batch's hold. The row itself stays unsettled until the call
/// answers. `true` when this call released it.
pub(crate) async fn release_published(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
) -> Result<bool, String> {
    let now = chrono::Utc::now().timestamp_millis();
    let id = request_id.to_string();
    let released = db
        .write(|c| {
            let id = id.clone();
            Box::pin(async move {
                let changed = c
                    .execute(
                        "UPDATE run_batch_detached SET published_ms=?2,holds_branch=0 WHERE request_id=?1 AND state IN ('parked','running') AND published_ms IS NULL",
                        params![id.clone(), now],
                    )
                    .await?;
                if changed == 0 {
                    return Ok(None);
                }
                let mut rows = c
                    .query(
                        "SELECT job_id, commits FROM run_batch_detached WHERE request_id=?1",
                        params![id],
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => Some((row.text(0)?, row.i64(1)? != 0)),
                    None => None,
                })
            })
        })
        .await
        .map_err(|error| format!("release published run batch: {error}"))?;
    let Some((job_id, commits)) = released else {
        return Ok(false);
    };
    if let Some(control) = live_control(request_id) {
        control.note_awaiting_write_checks(now);
    }
    if commits {
        crate::orchestrator::base_advance::on_branch_hold_released(orch, &job_id);
    }
    Ok(true)
}

/// Restate what a parked batch waits for.
pub(crate) async fn note_waiting(db: &LocalDb, request_id: &str, waiting: &str) {
    let (id, waiting) = (request_id.to_string(), waiting.to_string());
    let updated = db
        .write(|c| {
            let (id, waiting) = (id.clone(), waiting.clone());
            Box::pin(async move {
                c.execute(
                    "UPDATE run_batch_detached SET waiting_on=?2 WHERE request_id=?1 AND state='parked'",
                    params![id, waiting],
                )
                .await?;
                Ok(())
            })
        })
        .await;
    if let Err(error) = updated {
        log::warn!("could not restate what parked run batch {request_id} waits for: {error}");
    }
}

/// Up to `limit` of the job's batches, newest first, that were unsettled at
/// `since_ms`: received by then, and still unsettled or settled since.
pub(crate) async fn overlapping(
    db: &LocalDb,
    job_id: &str,
    since_ms: i64,
    limit: usize,
) -> Result<Vec<DetachedBatch>, String> {
    let batches = db
        .query_all(
            format!(
                "SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE job_id=?1 AND created_ms<=?2 \
                 AND (state IN ('parked','running') OR settled_ms>=?2) ORDER BY created_ms DESC LIMIT ?3"
            ),
            params![job_id.to_string(), since_ms, limit as i64],
            from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(with_owner_homes(db, batches).await)
}

/// Batches leaving `parked`/`running`, and calls that carried a batch ending,
/// so a `waitFor` on a batch learns of either without polling.
static SETTLED: std::sync::LazyLock<tokio::sync::watch::Sender<u64>> =
    std::sync::LazyLock::new(|| tokio::sync::watch::channel(0).0);

/// A receiver that changes whenever any batch settles or its call ends.
pub fn subscribe_settlements() -> tokio::sync::watch::Receiver<u64> {
    SETTLED.subscribe()
}

/// Tell every batch waiter to re-read its rows. Sent after the write that
/// moved one has committed, so a waiter woken by it reads the new state.
pub(crate) fn note_settlement() {
    SETTLED.send_modify(|count| *count = count.wrapping_add(1));
}

/// The job's batches still unsettled detached: parked or running.
pub async fn running_for_job(db: &LocalDb, job_id: &str) -> Result<Vec<DetachedBatch>, String> {
    let batches = db
        .query_all(
            format!("SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE job_id=?1 AND state IN ('parked','running')"),
            params![job_id.to_string()],
            from_row,
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(with_owner_homes(db, batches).await)
}

/// Every batch still unsettled detached in this database: parked or running.
pub(crate) async fn all_running(db: &LocalDb) -> Result<Vec<DetachedBatch>, String> {
    let batches = all_running_unhomed(db).await?;
    Ok(with_owner_homes(db, batches).await)
}

/// [`all_running`] without each batch's owner home: one statement, for a
/// reader that needs only whose each batch is and what it holds.
pub(crate) async fn all_running_unhomed(db: &LocalDb) -> Result<Vec<DetachedBatch>, String> {
    db.query_all(
        format!(
            "SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE state IN ('parked','running')"
        ),
        (),
        from_row,
    )
    .await
    .map_err(|error| error.to_string())
}

/// How a running batch ends.
enum Finish<'a> {
    Settled {
        verdict: &'a str,
        output: &'a str,
        commit_id: Option<&'a str>,
    },
    Lost {
        evidence: &'a str,
    },
    Parked {
        verdict: &'a str,
        output: &'a str,
        commit_id: Option<&'a str>,
    },
}

/// Queue Cairn's notice for a finished batch on the connection settling it.
/// Keyed by the request, so a batch is queued once however often it is
/// reported.
pub async fn queue_notice(
    c: &cairn_db::storage::TrackedConnection,
    job_id: &str,
    request_id: &str,
    sentence: &str,
    now_secs: i64,
) -> DbResult<()> {
    let id = crate::orchestrator::wakes::run_batch_notice_id(request_id);
    queue_notice_as(c, &id, job_id, request_id, sentence, now_secs).await
}

/// The notice id of a lost batch's late report: distinct from its first
/// notice's, so it is queued even after that one was delivered.
fn late_notice_id(request_id: &str) -> String {
    format!(
        "{}:late",
        crate::orchestrator::wakes::run_batch_notice_id(request_id)
    )
}

async fn queue_notice_as(
    c: &cairn_db::storage::TrackedConnection,
    notice_id: &str,
    job_id: &str,
    request_id: &str,
    sentence: &str,
    now_secs: i64,
) -> DbResult<()> {
    crate::messages::side_channel::queue_owed_notice(
        c,
        notice_id,
        job_id,
        crate::orchestrator::wakes::SOURCE_KIND_RUN_BATCH,
        request_id,
        sentence,
        now_secs,
    )
    .await
}

/// End a parked or running batch, and, when `notify`, queue its notice in the same
/// transaction: a finished batch is never left without the notice its job is
/// owed, whatever crashes after. `None` when it was not running, so something
/// else already finished it and this call queues nothing.
///
/// A batch with an adopted result still open is never settled lost: its
/// result has arrived and its driver is publishing it. That is checked in the
/// same write, so a loss and an adoption serialize and exactly one wins.
async fn finish(
    db: &LocalDb,
    request_id: &str,
    finish: Finish<'_>,
    notify: bool,
) -> Result<Option<(DetachedBatch, bool)>, String> {
    let parked = matches!(finish, Finish::Parked { .. });
    let (state, verdict, output, commit, evidence) = match finish {
        Finish::Settled {
            verdict,
            output,
            commit_id,
        }
        | Finish::Parked {
            verdict,
            output,
            commit_id,
        } => (
            "settled",
            Some(verdict.to_string()),
            Some(output.to_string()),
            commit_id.map(str::to_string),
            None,
        ),
        Finish::Lost { evidence } => ("lost", None, None, None, Some(evidence.to_string())),
    };
    let output = match output {
        Some(output) => Some(
            attributed_result(
                db,
                request_id,
                verdict.as_deref().unwrap_or_default(),
                &output,
            )
            .await?,
        ),
        None => None,
    };
    let lost = state == "lost";
    let id = request_id.to_string();
    db.write(|c| {
        let (id, verdict, output, commit, evidence) = (
            id.clone(),
            verdict.clone(),
            output.clone(),
            commit.clone(),
            evidence.clone(),
        );
        Box::pin(async move {
            // Terminal rows correctly derive no current hold. Remember the
            // authority this transition discharges inside the same transaction,
            // so its release is neither lost nor emitted for an ungranted row.
            let mut before = c.query(
                &format!("SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE request_id=?1"),
                params![id.clone()],
            ).await?;
            let held_branch = match before.next().await? {
                Some(row) => from_row(&row)?.holds_branch,
                None => return Ok(None),
            };
            drop(before);
            let now = chrono::Utc::now().timestamp_millis();
            let changed = c
                .execute(
                    "UPDATE run_batch_detached SET state=?2,verdict=?3,output=?4,commit_id=?5,lost_evidence=?6,settled_ms=?7,waiting_on=NULL WHERE request_id=?1 AND state IN ('parked','running') AND (?8=0 OR NOT EXISTS (SELECT 1 FROM run_batch_adopted_outcomes WHERE request_id=?1 AND state<>'delivered'))",
                    params![id.clone(), state, verdict, output, commit, evidence, now, lost as i64],
                )
                .await?;
            if changed == 0 {
                return Ok(None);
            }
            let mut rows = c
                .query(
                    &format!("SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE request_id=?1"),
                    params![id.clone()],
                )
                .await?;
            let mut batch = match rows.next().await? {
                Some(row) => from_row(&row)?,
                None => return Ok(None),
            };
            drop(rows);
            batch.owner_home = cairn_core_base::jobs::queries::home_uri_for_job_conn(c, &batch.job_id)
                .await
                .ok()
                .flatten();
            if notify && (!parked || batch.reason != INLINE_CAPTURE) {
                queue_notice(c, &batch.job_id, &id, &notice_sentence(&batch), now / 1000)
                    .await?;
                c.execute(
                    "UPDATE run_batch_detached SET notified_ms=?2 WHERE request_id=?1",
                    params![id, now],
                )
                .await?;
                batch.notified_ms = Some(now);
            }
            Ok(Some((batch, held_branch)))
        })
    })
    .await
    .map_err(|error| format!("finish detached run batch: {error}"))
}

/// [`finish`] a running batch, then release the branch hold it made. Every
/// way a detached batch ends (its answer settling it with a notice or inline,
/// a completion its machine lists, or evidence that it was lost) comes through
/// here, so its hold is released exactly once: only the call whose write
/// actually moved the row off `parked` or `running` releases it, and a batch that never
/// held the branch releases nothing. The release is spawned, so it never runs
/// under whatever guard, reservation or permit the caller holds; it does
/// nothing while anything else still holds the branch.
async fn end(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    how: Finish<'_>,
    notify: bool,
) -> Result<Option<DetachedBatch>, String> {
    let Some((batch, held_branch)) = finish(db, request_id, how, notify).await? else {
        return Ok(None);
    };
    note_settlement();
    if held_branch {
        crate::orchestrator::base_advance::on_branch_hold_released(orch, &batch.job_id);
    }
    Ok(Some(batch))
}

/// Settle a running batch as lost, naming the evidence that it can no longer
/// report, and queue the notice that says so. `None` when it was not running.
pub async fn mark_lost(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    evidence: &str,
) -> Result<Option<DetachedBatch>, String> {
    end(orch, db, request_id, Finish::Lost { evidence }, true).await
}

/// What a parked call is told when its batch was settled lost: the outcome is
/// unknown, the branch is released, and a later result is only reported.
/// `handle` is the batch's `batches/{n}` handle, which reads its lifecycle.
pub(crate) fn lost_text_for_wait(handle: &str, evidence: &str, commits: bool) -> String {
    format!(
        "{}: this run batch was settled lost ({evidence}). It no longer holds its branch, and a result that arrives later is reported to this job and not published.{}\n\nLifecycle: `{handle}`.",
        super::records::RUN_OUTCOME_UNKNOWN,
        if commits {
            " It carried a commit_msg; read `cairn:@/vcs/log?limit=5` before re-running it."
        } else {
            " Re-run it if the work still matters."
        }
    )
}

/// [`lost_text_for_wait`] from a lost row's own record.
pub(crate) fn lost_wait_text(batch: &DetachedBatch) -> String {
    lost_text_for_wait(
        &batch.handle(),
        batch
            .lost_evidence
            .as_deref()
            .unwrap_or("no evidence was recorded"),
        batch.commits,
    )
}

/// Why a cancel that reached no runner task and no machine settled a batch,
/// stamped with when it was cancelled.
pub(crate) fn cancel_evidence(by: &str, at: chrono::DateTime<chrono::Utc>) -> String {
    format!(
        "cancelled by {by} at {}; no runner task or machine held it, so its outcome is unknown",
        at.format("%H:%M UTC")
    )
}

#[cfg(test)]
thread_local! {
    /// A pinned reading for [`cancel_clock`] and the step it advances by on
    /// every read, so a test can make any second reading land in another
    /// minute.
    static PINNED_CANCEL_CLOCK: std::cell::Cell<Option<(chrono::DateTime<chrono::Utc>, chrono::Duration)>> =
        const { std::cell::Cell::new(None) };
}

/// Pin this thread's [`cancel_clock`] to `at`, advancing by `step` after
/// every read.
#[cfg(test)]
pub(crate) fn pin_cancel_clock(at: chrono::DateTime<chrono::Utc>, step: chrono::Duration) {
    PINNED_CANCEL_CLOCK.with(|clock| clock.set(Some((at, step))));
}

/// When an unheld cancel happened: read once per cancellation, and from then
/// on carried only by the evidence persisted on its row.
fn cancel_clock() -> chrono::DateTime<chrono::Utc> {
    #[cfg(test)]
    if let Some((at, step)) = PINNED_CANCEL_CLOCK.with(std::cell::Cell::get) {
        PINNED_CANCEL_CLOCK.with(|clock| clock.set(Some((at + step, step))));
        return at;
    }
    chrono::Utc::now()
}

/// Settle as lost, on `by`'s cancel, a parked or running batch that no task in
/// this runner and no machine holds (one an earlier runner placed), queue its
/// notice, and wake its job. Lost rather than cancelled: it may have run
/// before the restart, so nothing here can say it did not. `None` when it was
/// not unsettled, or an adopted result for it is open.
pub(crate) async fn cancel_unheld(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    by: &str,
) -> Result<Option<DetachedBatch>, String> {
    let ended = mark_lost(orch, db, request_id, &cancel_evidence(by, cancel_clock())).await?;
    if let Some(batch) = ended.as_ref() {
        wake_job(orch, &batch.job_id, request_id).await;
    }
    Ok(ended)
}

/// Record a result that arrived for a batch already settled lost, queue the
/// second notice that says so in the same write, and wake its job. Its commit
/// is never published. `false` when no lost row without a late report claims
/// it here.
pub(crate) async fn report_late(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    late: &LateReport,
    outcome: &crate::fleet::CellOutcome,
) -> Result<bool, String> {
    let mut late = late.clone();
    if let Some(batch) = load(db, request_id).await? {
        if batch.state == DetachedState::Lost && batch.late_report.is_none() {
            late.compile_footer =
                super::settlement::adopted_compile_footer(orch, batch.settlement.as_ref(), outcome)
                    .await;
            if let Some(evidence) = batch.lost_evidence.as_deref() {
                log::info!(
                    "late result for run batch {request_id} discarded ({evidence}): {}",
                    late.verdict
                );
                late.verdict = format!(
                    "{evidence}; its {} was discarded",
                    if batch.commits { "commit" } else { "result" }
                );
            }
        }
    }
    let (id, late) = (request_id.to_string(), late);
    let recorded = db
        .write(|c| {
            let (id, late) = (id.clone(), late.clone());
            Box::pin(async move {
                let json = serde_json::to_string(&late)
                    .map_err(|error| cairn_db::storage::DbError::internal(error.to_string()))?;
                let changed = c
                    .execute(
                        "UPDATE run_batch_detached SET late_report=?2 WHERE request_id=?1 AND state='lost' AND late_report IS NULL",
                        params![id.clone(), json],
                    )
                    .await?;
                if changed == 0 {
                    return Ok(None);
                }
                let mut rows = c
                    .query(
                        &format!("SELECT {SELECT_COLUMNS} FROM run_batch_detached WHERE request_id=?1"),
                        params![id.clone()],
                    )
                    .await?;
                let mut batch = match rows.next().await? {
                    Some(row) => from_row(&row)?,
                    None => return Ok(None),
                };
                drop(rows);
                batch.owner_home =
                    cairn_core_base::jobs::queries::home_uri_for_job_conn(c, &batch.job_id)
                        .await
                        .ok()
                        .flatten();
                queue_notice_as(
                    c,
                    &late_notice_id(&id),
                    &batch.job_id,
                    &id,
                    &late_notice_sentence(&batch, &late),
                    chrono::Utc::now().timestamp(),
                )
                .await?;
                Ok(Some(batch))
            })
        })
        .await
        .map_err(|error| format!("record the late report of run batch {request_id}: {error}"))?;
    match recorded {
        Some(batch) => {
            wake_job(orch, &batch.job_id, request_id).await;
            Ok(true)
        }
        None => Ok(false),
    }
}

/// Wake a job whose result notice is queued, if it is idle. A job busy
/// with a turn takes the notice at its next tool boundary; one suspended on
/// its own work takes it when that resumes.
pub async fn wake_job(orch: &Orchestrator, job_id: &str, what: &str) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "suppressed_wakes", "action": "insert"}),
    );
    let (owned, job) = (orch.clone(), job_id.to_string());
    let nudged = tokio::task::spawn_blocking(move || {
        crate::messages::delivery::nudge_job_for_urgency(
            &owned,
            &job,
            crate::messages::queued::DeliveryUrgency::Queue,
        )
    })
    .await;
    let short = &job_id[..job_id.len().min(8)];
    match nudged {
        Ok(Ok(outcome)) => log::debug!("woke job {short} for {what}: {outcome:?}"),
        Ok(Err(error)) => log::warn!("could not wake job {short} for {what}: {error}"),
        Err(error) => log::warn!("waking job {short} for {what} failed: {error}"),
    }
}

/// A parked call delivers through its wait, not a second notice.
/// Abandonment transfers the inline row's reason in the wait transaction.
pub async fn settle_after_park(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    verdict: &str,
    output: &str,
) {
    let commit = cairn_core_base::git::commit_report::run_commit_sha(output);
    let settled = Finish::Parked {
        verdict,
        output,
        commit_id: commit.as_deref(),
    };
    match end(orch, db, request_id, settled, true).await {
        Ok(Some(batch)) if batch.notified_ms.is_some() => {
            wake_job(orch, &batch.job_id, &batch.request_id).await;
        }
        Ok(_) => {}
        Err(error) => log::warn!("could not settle parked run batch authority: {error}"),
    }
}

/// Settle a running batch with its answer, queue its notice in the same
/// write, and wake its job. This is the one path a batch's result takes to a
/// job whose call can no longer receive it. Reports whether this call settled
/// it.
pub async fn settle_and_deliver(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    verdict: &str,
    output: &str,
) -> bool {
    let commit = cairn_core_base::git::commit_report::run_commit_sha(output);
    let settled = Finish::Settled {
        verdict,
        output,
        commit_id: commit.as_deref(),
    };
    match end(orch, db, request_id, settled, true).await {
        Ok(Some(batch)) => {
            wake_job(orch, &batch.job_id, &batch.request_id).await;
            true
        }
        Ok(None) => false,
        Err(error) => {
            log::warn!("detached run batch {request_id} could not be settled: {error}");
            false
        }
    }
}

/// Settle a running batch whose call received the answer inline, so no notice
/// is owed. Used when the row was written ahead of need, or when a wait
/// converted at abandonment was answered on its socket after all.
pub async fn settle_answered_inline(
    orch: &Orchestrator,
    db: &LocalDb,
    request_id: &str,
    verdict: &str,
    output: &str,
) {
    let commit = cairn_core_base::git::commit_report::run_commit_sha(output);
    let settled = Finish::Settled {
        verdict,
        output,
        commit_id: commit.as_deref(),
    };
    if let Err(error) = end(orch, db, request_id, settled, false).await {
        log::warn!("detached run batch {request_id} could not be settled: {error}");
    }
}

/// Name the cancel a batch's durable settlement recorded ([`record_cancel`])
/// in a result composed without the task that took it: a completion a machine
/// kept past a restart, or an adopted answer. A recorded cancel is evidence of
/// who asked, not proof the cancel ended the batch, so only a cancellation
/// verdict names it, and a text that already names it is left alone.
pub(crate) async fn attributed_result(
    db: &LocalDb,
    request_id: &str,
    verdict: &str,
    text: &str,
) -> Result<String, String> {
    let before_placement = verdict.starts_with("it was never placed");
    if !before_placement && !verdict.starts_with("it was cancelled") {
        return Ok(text.to_string());
    }
    let Some((cancel, commits)) = recorded_cancel(db, request_id)
        .await
        .map_err(|error| format!("read run batch cancellation attribution: {error}"))?
    else {
        return Ok(text.to_string());
    };
    if text.contains(&format!("cancelled by {}", cancel.by)) {
        return Ok(text.to_string());
    }
    Ok(format!(
        "{text}\n\nIt was {}",
        cancel.detail(commits, before_placement)
    ))
}

/// The first cancel a batch's durable settlement records, with whether the
/// batch commits: its detached row's, else its pending wait's. A record whose
/// settlement does not exist yet carries none; until that settlement is
/// written, before any attempt is dispatched, its live control holds the
/// cancel and the settlement write copies it in.
async fn recorded_cancel(
    db: &LocalDb,
    request_id: &str,
) -> Result<Option<(super::DurableCancel, bool)>, String> {
    use crate::runs::durable_suspend::{self, Condition};
    if let Some(batch) = load(db, request_id).await? {
        if let Some(cancel) = batch.settlement.and_then(|settlement| settlement.cancelled) {
            return Ok(Some((cancel, batch.commits)));
        }
    }
    Ok(durable_suspend::pending_run_batch_wait(db, request_id)
        .await?
        .and_then(|wait| match wait.condition {
            Condition::RunBatch {
                commits,
                settlement: Some(settlement),
                ..
            } => settlement.cancelled.map(|cancel| (cancel, commits)),
            _ => None,
        }))
}

/// Fixtures this module's tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;

    pub fn batch(state: DetachedState, commits: bool, commit_id: Option<&str>) -> DetachedBatch {
        DetachedBatch {
            request_id: "req-1".into(),
            job_id: "job".into(),
            run_id: "run".into(),
            label: Some("cargo test".into()),
            identity: None,
            commits,
            holds_branch: true,
            state,
            verdict: Some("succeeded".into()),
            output: Some("ok".into()),
            commit_id: commit_id.map(str::to_string),
            reason: "the project store was busy past its answer deadline".into(),
            lost_evidence: Some("its machine's enrolment is gone".into()),
            created_ms: 1,
            settled_ms: None,
            notified_ms: None,
            settlement: None,
            waiting_on: None,
            late_report: None,
            published_ms: None,
            number: None,
            owner_home: None,
        }
    }

    /// An orchestrator over [`db_with_job`], for the ending paths that release
    /// a branch hold.
    pub async fn orch_with_job() -> Orchestrator {
        orch_with_db(std::sync::Arc::new(db_with_job().await))
    }

    pub fn orch_with_db(db: std::sync::Arc<LocalDb>) -> Orchestrator {
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(
                tempfile::tempdir().unwrap().keep(),
            )
            .unwrap(),
        );
        crate::orchestrator::OrchestratorBuilder::new(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(db, search)),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            tempfile::tempdir().unwrap().keep(),
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    pub async fn db_with_job() -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db("detached.db").await;
        for sql in [
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1)",
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1)",
            "INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i','p',1,'I','active','active','none',1,1)",
            "INSERT INTO jobs(id, project_id, issue_id, status, created_at, updated_at) VALUES('job','p','i','running',1,1)",
        ] {
            db.execute(sql, ()).await.unwrap();
        }
        db
    }

    pub fn running(request_id: &str) -> DetachedBatch {
        DetachedBatch {
            request_id: request_id.into(),
            verdict: None,
            output: None,
            ..batch(DetachedState::Running, false, None)
        }
    }
}

#[cfg(test)]
mod tests {
    pub use super::testing::*;
    use super::*;

    /// A handle is home-relative only where the owner's home has a batches
    /// collection; a service's batch is named by its project request address,
    /// which reads the same batch from whichever home reads it.
    #[test]
    fn a_handle_is_relative_only_beneath_a_home_with_batches() {
        for home in [
            "cairn://p/prj/2/1/builder",
            "cairn://p/prj/2/1/builder/task/explore",
            "cairn://p/prj/devops",
            "cairn://p/prj/devops/task/explore",
        ] {
            assert!(home_has_batches(home), "{home}");
            assert_eq!(
                batch_handle(Some(home), Some(496), "req-1"),
                "cairn:~/batches/496",
                "{home}"
            );
        }
        for home in [
            "cairn://p/prj/services/svc-1",
            "cairn://p/prj/devops/services/monitor",
        ] {
            assert!(!home_has_batches(home), "{home}");
            assert_eq!(
                batch_handle(Some(home), Some(496), "req-1"),
                "cairn://p/prj/requests/req-1",
                "{home}"
            );
            assert_eq!(
                batch_uri_under(home, Some(496), "req-1"),
                "cairn://p/prj/requests/req-1",
                "{home}"
            );
        }
        assert_eq!(batch_handle(None, Some(3), "req-1"), "cairn:~/batches/3");
        assert_eq!(batch_handle(None, None, "req-1"), "cairn:~/batches/req-1");
        assert_eq!(
            batch_handle(Some("cairn://p/prj/2/1/builder"), None, "req-1"),
            "cairn:~/batches/req-1"
        );
    }

    /// The specimen of cairn/8162: placed at 05:43:39, then nearly five
    /// minutes in project setup on a cold cell. Its progress names the
    /// machine, when preparation began, the phase, the cell and the setup
    /// command, and how long the whole and the phase have run.
    #[test]
    fn a_batch_in_preparation_names_its_phase_cell_and_start() {
        use cairn_common::executor_protocol::{PreparationPhase, PreparingCellRequest};
        let since = chrono::DateTime::parse_from_rfc3339("2026-12-04T05:43:39Z")
            .unwrap()
            .timestamp_millis();
        let setup = PreparingCellRequest {
            request_id: "req-1".into(),
            attempt_id: "attempt".into(),
            command: "cargo test".into(),
            cell_id: Some("slot-490".into()),
            phase: PreparationPhase::Setup,
            detail: Some("bun install --frozen-lockfile".into()),
            preparing_since_unix_ms: since as u64,
            phase_since_unix_ms: since as u64 + 8_000,
        };
        let progress = BatchProgress::Preparing {
            on: "local".into(),
            preparation: setup.clone(),
        };
        assert_eq!(
            progress.describe(since + 292_000),
            "preparing on `local` since 05:43:39 UTC (4m 52s); no command has started: \
             running project setup in cell `slot-490` (`bun install --frozen-lockfile`), for 4m 44s"
        );
        assert_eq!(
            progress.stage(),
            "preparing on local (running project setup)"
        );

        // Before a cell is chosen there is none to name, and a detail that
        // is not a command reads as the reason it is.
        let cold = BatchProgress::Preparing {
            on: "local".into(),
            preparation: PreparingCellRequest {
                cell_id: None,
                phase: PreparationPhase::Materializing,
                detail: Some("from nothing: the clone from slot-429 was declined".into()),
                phase_since_unix_ms: since as u64,
                ..setup
            },
        };
        assert_eq!(
            cold.describe(since + 5_000),
            "preparing on `local` since 05:43:39 UTC (5s); no command has started: \
             materializing a cell: from nothing: the clone from slot-429 was declined, for 5s"
        );
        assert_eq!(
            LiveState::Preparing { on: "local".into() }.sentence(),
            "`local` is preparing it; none of its commands has started yet"
        );
    }

    /// A recorded cancel names a cancellation result composed without its
    /// task, once, and never relabels a success. A row whose settlement does
    /// not exist yet takes no partial one from a cancel.
    #[tokio::test(flavor = "current_thread")]
    async fn cancellation_request_survives_until_report_without_relabelling_success() {
        let orch = orch_with_job().await;
        let db = &orch.db.local;
        let mut row = running("cancel-attribution");
        row.settlement = Some(super::super::PersistedSettlement::for_test(
            None, None, None,
        ));
        insert(db, &row).await.unwrap();
        insert(db, &running("captured")).await.unwrap();
        let by = "cairn://p/cairn/execution (reason: stuck placement)";
        let first = super::super::DurableCancel {
            by: by.into(),
            at_ms: 0,
        };
        for id in ["cancel-attribution", "captured"] {
            record_cancel(db, id, &first).await.unwrap();
            record_cancel(db, id, &super::super::DurableCancel::now("operator"))
                .await
                .unwrap();
        }
        // A binder may have snapshotted the settlement before either cancel
        // note landed. Both its atomic replacement and a withdrawn grant's
        // restoration must retain the independently recorded provenance.
        let stale = serde_json::to_string(&row.settlement).unwrap();
        note_on_settlement(
            db,
            "cancel-attribution",
            SettlementNote::LateCancel("first late cancel".into()),
        )
        .await
        .unwrap();
        assert!(bind_granted(db, "cancel-attribution", true, &stale)
            .await
            .unwrap());
        let bound = load(db, "cancel-attribution").await.unwrap().unwrap();
        assert_eq!(
            bound.settlement.as_ref().unwrap().cancelled.as_ref(),
            Some(&first)
        );
        assert_eq!(
            bound.settlement.as_ref().unwrap().late_cancel.as_deref(),
            Some("first late cancel")
        );
        discard_granted(&orch, db, "cancel-attribution", &stale)
            .await
            .unwrap();
        let restored = load(db, "cancel-attribution").await.unwrap().unwrap();
        assert_eq!(restored.state, DetachedState::Parked);
        assert_eq!(
            restored.settlement.as_ref().unwrap().cancelled.as_ref(),
            Some(&first)
        );
        assert_eq!(
            restored.settlement.as_ref().unwrap().late_cancel.as_deref(),
            Some("first late cancel")
        );
        let bare: Vec<Option<String>> = db
            .query_all(
                "SELECT settlement_json FROM run_batch_detached WHERE request_id='captured'",
                (),
                |row| row.opt_text(0),
            )
            .await
            .unwrap();
        assert_eq!(bare, vec![None]);
        assert_eq!(
            attributed_result(db, "captured", "it was cancelled", "stopped")
                .await
                .unwrap(),
            "stopped"
        );
        record_snapshot(
            db,
            "cancel-attribution",
            &super::super::SnapshotAttribution {
                ran_commit: "abc123".into(),
                branch: "agent/test".into(),
                current_commit: Some("abc123".into()),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            attributed_result(db, "cancel-attribution", "it passed", "success")
                .await
                .unwrap(),
            "success"
        );
        let text = attributed_result(db, "cancel-attribution", "it was cancelled", "stopped")
            .await
            .unwrap();
        settle_answered_inline(&orch, db, "cancel-attribution", "it was cancelled", &text).await;
        let batch = load(db, "cancel-attribution").await.unwrap().unwrap();
        assert_eq!(
            batch.settlement.as_ref().and_then(|s| s.cancelled.clone()),
            Some(first)
        );
        assert!(notices(db).await.is_empty());
    }
    async fn notices(db: &LocalDb) -> Vec<String> {
        crate::messages::side_channel::peek_pending_side_channel_for_job_async(db, "job")
            .await
            .unwrap()
            .iter()
            .map(|notice| notice.render())
            .collect()
    }
    /// The crash boundary: the notice a finished batch owes its job is written
    /// by the same transaction that finishes it, so no crash or failed wake
    /// after that write can leave a settled row with no notice. A second report
    /// finds nothing to finish and queues nothing; an inline answer owes none.
    #[tokio::test(flavor = "current_thread")]
    async fn finishing_a_batch_queues_its_notice_in_the_same_write() {
        let orch = orch_with_job().await;
        let db: &LocalDb = &orch.db.local;
        let mut row = running("req-1");
        row.settlement = Some(super::super::PersistedSettlement::for_test(
            None, None, None,
        ));
        insert(db, &row).await.unwrap();
        let attribution = super::super::SnapshotAttribution {
            ran_commit: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
            branch: "feature".into(),
            current_commit: Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".into()),
        };
        // The row may have been inserted before comparison, or only after
        // settlement completed and the call's transport closed.
        record_snapshot(db, "req-1", &attribution).await.unwrap();
        let (settled, _) = finish(
            db,
            "req-1",
            Finish::Settled {
                verdict: "succeeded",
                output: "ok",
                commit_id: None,
            },
            true,
        )
        .await
        .unwrap()
        .expect("it was running");
        assert!(settled.notified_ms.is_some());
        assert_eq!(notices(db).await, vec![notice_sentence(&settled)]);
        assert_eq!(
            settled
                .settlement
                .as_ref()
                .unwrap()
                .snapshot_attribution
                .as_ref(),
            Some(&attribution),
        );
        assert_eq!(settled.commit_id, None, "input is not a produced commit");

        assert!(finish(db, "req-1", Finish::Lost { evidence: "x" }, true)
            .await
            .unwrap()
            .is_none());
        assert_eq!(notices(db).await.len(), 1);

        insert(db, &running("req-2")).await.unwrap();
        settle_answered_inline(&orch, db, "req-2", "succeeded", "inline").await;
        assert_eq!(
            load(db, "req-2").await.unwrap().unwrap().state,
            DetachedState::Settled
        );
        assert_eq!(
            notices(db).await.len(),
            1,
            "an inline answer owes no notice"
        );

        let mut inline = running("req-parked-inline");
        inline.reason = INLINE_CAPTURE.into();
        insert(db, &inline).await.unwrap();
        settle_after_park(&orch, db, &inline.request_id, "succeeded", "resumed").await;
        assert_eq!(
            notices(db).await.len(),
            1,
            "normal park owes no second delivery"
        );
        assert_eq!(
            load(db, &inline.request_id).await.unwrap().unwrap().state,
            DetachedState::Settled
        );

        let mut transferred = running("req-parked-transferred");
        transferred.reason = INLINE_CAPTURE.into();
        insert(db, &transferred).await.unwrap();
        detach_inline(db, &transferred.request_id, "its wait was abandoned")
            .await
            .unwrap();
        settle_after_park(&orch, db, &transferred.request_id, "succeeded", "notice").await;
        assert_eq!(
            notices(db).await.len(),
            2,
            "transferred delivery owes one notice"
        );

        insert(db, &running("req-3")).await.unwrap();
        let lost = mark_lost(&orch, db, "req-3", "its machine's enrolment is gone")
            .await
            .unwrap()
            .unwrap();
        assert!(notices(db).await.contains(&notice_sentence(&lost)));
    }
    /// cairn/6440: a session whose detached batch is running is releasable
    /// under pipe pressure, and the batch's completion still reaches the job
    /// as a notice, with the session open and the job's terminal running.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_detached_batch_still_reports_to_its_job_after_its_idle_process_is_released() {
        for grounds in [
            crate::orchestrator::lifecycle::RetireGrounds::PipePressure,
            crate::orchestrator::lifecycle::RetireGrounds::PipeBudget,
        ] {
            detached_batch_reports_after_release(grounds).await;
        }
    }

    async fn detached_batch_reports_after_release(
        grounds: crate::orchestrator::lifecycle::RetireGrounds,
    ) {
        let mut orch = orch_with_job().await;
        orch.warm_gc = Some(std::sync::Arc::new(
            crate::agent_process::gc::WarmProcessGC::new(6),
        ));
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES('session','job','claude','open',1,1,1);
             INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES('run','job','session','live',1,1);
             INSERT INTO job_terminals(id,job_id,session_id,command,status,created_at,slug)
               VALUES('terminal','job','terminal-session','sleep 100','running',1,'dev');",
        )
        .await
        .unwrap();
        insert(&db, &running("req-1")).await.unwrap();
        let mut handle =
            crate::agent_process::process::RunHandle::test_handle(Some("session"), Some("job"));
        handle.transition_to_warm();
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("run".into(), handle);
        let released = crate::orchestrator::lifecycle::retire_unowned_idle(&orch, "run", grounds);
        assert!(released.is_ok(), "{released:?}");

        assert!(settle_and_deliver(&orch, &db, "req-1", "succeeded", "ok").await);
        let settled = load(&db, "req-1").await.unwrap().unwrap();
        assert!(notices(&db).await.contains(&notice_sentence(&settled)));
        for (sql, expected) in [
            ("SELECT status FROM sessions WHERE id='session'", "open"),
            (
                "SELECT status FROM job_terminals WHERE id='terminal'",
                "running",
            ),
        ] {
            assert_eq!(
                db.query_opt_text(sql, ()).await.unwrap().as_deref(),
                Some(expected)
            );
        }
    }
    /// A detached batch's ending, settled with its answer or written lost,
    /// serves the replay deferred behind its branch hold, and only once no
    /// other batch still holds the branch: the first of two endings leaves the
    /// request queued, the second serves it. The queued request's resolution
    /// is unreadable, so serving it closes it with no store to replay in.
    #[tokio::test(flavor = "multi_thread")]
    #[allow(clippy::single_element_loop)]
    async fn a_detached_batchs_ending_serves_the_replay_once_no_other_hold_remains() {
        for settled_first in [true] {
            let orch = orch_with_job().await;
            let db: &LocalDb = &orch.db.local;
            let repo = orch.config_dir.join("repo");
            let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
            std::fs::create_dir_all(&store).unwrap();
            db.execute(
                "UPDATE projects SET repo_path=?1 WHERE id='p'",
                (repo.to_string_lossy().into_owned(),),
            )
            .await
            .unwrap();
            db.execute("UPDATE jobs SET branch='agent/held' WHERE id='job'", ())
                .await
                .unwrap();
            let request = crate::orchestrator::conflict_session::queue_replay_request(
                db,
                "p",
                &store,
                "main",
                "0000",
                "agent/held",
                None,
                false,
                None,
            )
            .await
            .unwrap();
            db.execute(
                "UPDATE jj_reconcile_items SET replay_resolution='unreadable' WHERE replay_request_id=?1",
                (request.id.clone(),),
            )
            .await
            .unwrap();
            for request in ["req-settled", "req-lost"] {
                let mut held = running(request);
                held.commits = true;
                insert(db, &held).await.unwrap();
                assert!(load(db, request).await.unwrap().unwrap().holds_branch);
            }
            let mut published = running("req-published");
            published.commits = true;
            insert(db, &published).await.unwrap();
            db.execute(
                "UPDATE run_batch_detached SET published_ms=1 WHERE request_id='req-published'",
                (),
            )
            .await
            .unwrap();
            let (terminal, released) = finish(
                db,
                "req-published",
                Finish::Lost {
                    evidence: "gone after publication",
                },
                false,
            )
            .await
            .unwrap()
            .unwrap();
            assert!(!released, "publication already discharged the branch hold");
            assert!(!terminal.holds_branch);
            assert!(finish(
                db,
                "req-published",
                Finish::Lost {
                    evidence: "repeated report"
                },
                false,
            )
            .await
            .unwrap()
            .is_none());
            let mut queued = running("req-ungranted");
            queued.commits = true;
            queued.state = DetachedState::Parked;
            insert(db, &queued).await.unwrap();
            assert!(
                !load(db, "req-ungranted")
                    .await
                    .unwrap()
                    .unwrap()
                    .holds_branch
            );
            let pending = || async {
                crate::orchestrator::conflict_session::list_pending_replay_requests(db)
                    .await
                    .unwrap()
                    .len()
            };
            let end_one = |settled: bool| {
                let orch = orch.clone();
                async move {
                    let db: &LocalDb = &orch.db.local;
                    if settled {
                        assert!(
                            settle_and_deliver(&orch, db, "req-settled", "succeeded", "ok").await
                        );
                    } else {
                        assert!(mark_lost(
                            &orch,
                            db,
                            "req-lost",
                            "its machine's enrolment is gone"
                        )
                        .await
                        .unwrap()
                        .is_some());
                    }
                    let request = if settled { "req-settled" } else { "req-lost" };
                    assert!(!load(db, request).await.unwrap().unwrap().holds_branch);
                }
            };

            end_one(settled_first).await;
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            assert_eq!(
                pending().await,
                1,
                "a release while another batch holds the branch must leave the replay queued (settled first: {settled_first})"
            );

            end_one(!settled_first).await;
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
            while pending().await > 0 {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the last hold's release never served the deferred replay (settled first: {settled_first})"
                );
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        }
    }
    /// cairn/6991: a loss and an adoption arbitrate in the store. A batch
    /// whose result was adopted (its driver may be publishing it) is never
    /// written lost, by the sweep or by a cancel, however the reads that
    /// preceded the write interleaved with the adoption.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_with_an_open_adoption_is_never_written_lost() {
        let orch = orch_with_job().await;
        let db: &LocalDb = &orch.db.local;
        insert(db, &running("req-1")).await.unwrap();
        db.execute(
            "INSERT INTO run_batch_adopted_outcomes(request_id,attempt_id,job_id,executor_id,machine,outcome_json,state,received_ms) VALUES('req-1','a','job','exec-a','exec-a','{}','publishing',1)",
            (),
        )
        .await
        .unwrap();
        assert!(cancel_unheld(&orch, db, "req-1", "operator")
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            load(db, "req-1").await.unwrap().unwrap().state,
            DetachedState::Running
        );
        assert!(
            settle_and_deliver(&orch, db, "req-1", "succeeded", "ok").await,
            "the adopted result itself still settles it"
        );
    }
    /// A journal row of one request under one runner incarnation.
    async fn journal(
        db: &LocalDb,
        request_id: &str,
        incarnation: &str,
        sequence: i64,
        state: &str,
        executor_id: Option<&str>,
    ) {
        db.execute(
            "INSERT INTO execution_queue(event_id,entry_id,sequence,runner_incarnation,request_id,attempt_id,project_id,state,executor_id,constraints_json,scoring_json,horizon_unix_ms,created_at) VALUES(?1,?2,?3,?4,?5,'attempt','p',?6,?7,'{}','{}',0,?8)",
            params![
                format!("{request_id}:{state}:{sequence}"),
                format!("entry-{request_id}"),
                sequence,
                incarnation,
                request_id,
                state,
                executor_id,
                1_000 + sequence
            ],
        )
        .await
        .unwrap();
    }
    /// cairn/6991: a batch an earlier runner placed is settled from the report
    /// of the machine that claimed it, named by its own record or by the queue
    /// journal, however long another enrolled machine stays away; one no
    /// machine ever claimed, queued by runners that have ended, is lost; and
    /// one whose holder is the machine away stays running and says it waits
    /// for that machine.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_restart_detached_batch_is_judged_by_the_machine_that_claimed_it() {
        // Seed the complete previous process before construction starts the
        // queue journal's incarnation sweep, which also writes closure markers.
        let db = std::sync::Arc::new(db_with_job().await);
        let placed_on = |executor_id: &str| {
            Some(super::super::PersistedSettlement::for_test(
                None,
                None,
                Some(super::super::PlacedOn {
                    executor_id: executor_id.into(),
                    name: executor_id.into(),
                }),
            ))
        };
        insert(
            &db,
            &DetachedBatch {
                settlement: placed_on("bgsrv-mac"),
                ..running("req-recorded")
            },
        )
        .await
        .unwrap();
        insert(&db, &running("req-journal")).await.unwrap();
        for (sequence, state, executor) in [
            (1, "queued", None),
            (2, "offered", Some("bgsrv-mac")),
            (3, "claimed", Some("bgsrv-mac")),
            (4, "completed", Some("bgsrv-mac")),
        ] {
            journal(&db, "req-journal", "runner-old", sequence, state, executor).await;
        }
        // A host batch (an MCP-tool call Cairn made itself) has no settlement
        // and never reached the queue: no machine's report can ever settle it.
        insert(&db, &running("req-host")).await.unwrap();
        insert(&db, &running("req-unclaimed")).await.unwrap();
        journal(&db, "req-unclaimed", "runner-old", 1, "queued", None).await;
        journal(
            &db,
            "req-unclaimed",
            "runner-old",
            2,
            "offered",
            Some("bgsrv-ub2"),
        )
        .await;
        db.execute(
            "INSERT INTO execution_queue_closed_incarnations(runner_incarnation,closed_by,expired_entries,closed_at) VALUES('runner-old','runner-new',1,5000)",
            (),
        )
        .await
        .unwrap();
        insert(
            &db,
            &DetachedBatch {
                settlement: placed_on("bgsrv-ub2"),
                ..running("req-away")
            },
        )
        .await
        .unwrap();

        let orch = orch_with_db(db.clone());
        let _frames = orch
            .fleet
            .attach_reported_machine_for_test("bgsrv-mac", &[]);
        orch.fleet
            .declare_enrolled_remote("bgsrv-ub2", "bgsrv-ub2", "linux", "x86_64");

        assert_eq!(sweep_unreported(&orch).await, 4);
        let host = load(&db, "req-host").await.unwrap().unwrap();
        assert_eq!(host.state, DetachedState::Lost);
        assert_eq!(host.lost_evidence.as_deref(), Some(RAN_INSIDE_CAIRN));
        assert!(notice_sentence(&host).contains("Cairn restarted before it answered"));
        for id in ["req-recorded", "req-journal"] {
            let row = load(&db, id).await.unwrap().unwrap();
            assert_eq!(row.state, DetachedState::Lost, "{id}");
        }
        let unclaimed = load(&db, "req-unclaimed").await.unwrap().unwrap();
        assert_eq!(unclaimed.state, DetachedState::Lost);

        let away = load(&db, "req-away").await.unwrap().unwrap();
        assert_eq!(away.state, DetachedState::Running);
        let live = live_state(&orch, &away);
        assert_eq!(
            live,
            LiveState::Awaiting {
                machines: vec!["bgsrv-ub2".into()]
            }
        );
    }
    /// A batch a machine finished while Cairn was down settles from the
    /// completion it lists, and says what was lost with the old process.
    #[test]
    fn a_listed_completion_settles_with_what_survived() {
        let completion: cairn_common::executor_protocol::CellCompletion =
            serde_json::from_value(serde_json::json!({
                "requestId": "req-1",
                "attemptId": "a",
                "commandClass": "other",
                "command": "cargo test",
                "priority": "reviewCheck",
                "queuedAtUnixMs": 1,
                "finishedAtUnixMs": 2,
                "durationMs": 1,
                "verdict": "failed",
                "failureOutputTail": "test x ... FAILED",
                "servedAtUnixMs": 2
            }))
            .unwrap();
        let (verdict, output) = completion_result(&completion, true);
        assert_eq!(verdict, "failed");
        assert!(output.ends_with("test x ... FAILED"), "{output}");
    }
    #[test]
    fn the_notice_names_the_handle_the_verdict_and_what_it_committed() {
        assert_eq!(
            notice_sentence(&batch(DetachedState::Settled, false, None)),
            "Your run batch 'cargo test' (cairn:~/batches/req-1) finished: succeeded, committed nothing."
        );
        assert_eq!(
            notice_sentence(&batch(
                DetachedState::Settled,
                true,
                Some("0123456789abcdef0123")
            )),
            "Your run batch 'cargo test' (cairn:~/batches/req-1) finished: succeeded, commit 0123456789ab."
        );
        assert_eq!(
            notice_sentence(&batch(DetachedState::Lost, true, None)),
            "Your run batch 'cargo test' (cairn:~/batches/req-1) can no longer report (its machine's enrolment is gone); its outcome is unknown, and the handle shows what was recorded."
        );
    }
    /// A running row no machine has taken reads queued with what it waits on,
    /// never `running`; a parked one reads its own wait; and the reissue
    /// refusal names the request, that wait, and the handle to wait on.
    #[test]
    fn an_unsettled_row_reads_where_its_request_stands() {
        let queued = LiveState::Unplaced {
            wait: "waiting to be placed since 2026-11-07T03:46:44Z (360s); `local` declined it (ProjectProvisioning): project p is provisioning for request holder".into(),
        };
        let row = running("req-1");
        assert!(summary_line(&row, "cairn://p/x/1/1/builder", &queued)
            .ends_with("queued, not yet placed on any machine"));
        let refusal = reissue_refusal_text(&batch_handle(None, Some(1), "req"), &queued);
        assert!(
            refusal.contains("already in flight as `cairn:~/batches/1`"),
            "{refusal}"
        );
        assert!(refusal.contains("ProjectProvisioning"), "{refusal}");
        assert!(
            refusal.contains("`cairn:~/batches/1` shows where it stands now"),
            "{refusal}"
        );
        assert!(summary_line(
            &row,
            "cairn://p/x/1/1/builder",
            &LiveState::Placed {
                on: "bgsrv-ub".into()
            }
        )
        .ends_with("running on `bgsrv-ub`"));
        let parked = LiveState::Parked {
            waiting: "waiting for the job's residency on bgsrv-mac: running `batch-1`".into(),
        };
        let refusal = reissue_refusal_text(&batch_handle(None, Some(2), "req"), &parked);
        assert!(
            refusal.contains("already in flight as `cairn:~/batches/2`"),
            "{refusal}"
        );
        assert!(refusal.contains("running `batch-1`"), "{refusal}");
        assert!(refusal.contains("holds no branch"), "{refusal}");
    }
    /// Every text that hands an agent a batch handle names the one call that
    /// waits on that handle, so a timer is never the only way it is offered.
    #[test]
    fn every_handle_text_names_the_batch_wait_for_its_handle() {
        let handle = "cairn://p/x/1/1/builder/batches/4";
        let line = "waitFor:{kind:\"batch\",ref:\"cairn://p/x/1/1/builder/batches/4\"}";
        let queued = LiveState::Placed { on: "m".into() };
        for text in [
            detach_answer_text(handle, "r"),
            detach_answer_parked_text(handle, "r", "waiting for room"),
            steered_answer_text(handle, "system"),
            steered_unplaced_answer_text(handle, "system", "waiting for room"),
            turn_ended_answer_text(handle),
            background_answer_text(handle, "r"),
            reissue_refusal_text(handle, &queued),
        ] {
            assert!(text.contains(line), "{text}");
        }
        // A batch that already finished has nothing left to wait for.
        assert!(!turn_suspended_answer_text(handle).contains("waitFor"));
    }
    #[test]
    fn the_detach_answer_says_nothing_was_cancelled_and_names_the_handle() {
        assert_eq!(
            detach_answer_text(
                &batch_handle(None, Some(1), "req"),
                "the project store was busy past its answer deadline"
            ),
            "This batch is still running. Cairn could not suspend this call (the project store was busy past its answer deadline), so the call answers now instead. Nothing was cancelled. When it settles, Cairn delivers its result to this job as a notice, and you can read it and its whole lifecycle any time at `cairn:~/batches/1`. Do not re-run it. To pause until it settles, wait on it: `run({commands:[{waitFor:{kind:\"batch\",ref:\"cairn:~/batches/1\"}}]})`."
        );
        assert!(
            !crate::runs::batches::records::envelope_reports_run_failure(&detach_answer_text(
                &batch_handle(None, Some(1), "req"),
                "x"
            ))
        );
    }
    /// The ending functions, enumerated from the source: a detached row leaves
    /// `parked` or `running` in exactly one production statement, inside
    /// [`finish`]. Grant binding and legacy admission move rows to `running`;
    /// withdrawing an unsent grant restores `parked` without ending the batch;
    /// `finish` is called only by [`end`]; the branch-hold release is called
    /// by `end`, by withdrawal of an unsent grant, and by [`release_published`],
    /// which ends the hold of a
    /// batch whose commit is published without ending the batch, and only
    /// for a row it moved to published itself; and every way a batch ends
    /// reaches `end`. No other
    /// production module of the run path, or the durable-suspend resolution
    /// that converts waits into these rows, writes a row's state. A new ending
    /// that bypassed `end` would leave the branch held until some unrelated
    /// release, so it fails here.
    #[test]
    fn every_detached_ending_releases_its_branch_hold_through_end() {
        // A source with its top-level `#[cfg(test)]` modules removed. Their
        // bodies are indented, so each ends at the first column-0 brace.
        fn production(source: &str) -> String {
            let mut kept = String::new();
            let mut rest = source;
            while let Some(start) = rest.find("#[cfg(test)]\nmod ") {
                kept.push_str(&rest[..start]);
                let module = &rest[start..];
                let close = module.find("\n}\n").map_or(module.len(), |at| at + 3);
                rest = &module[close..];
            }
            kept.push_str(rest);
            kept
        }
        fn body<'a>(source: &'a str, signature: &str) -> &'a str {
            let start = source
                .find(signature)
                .unwrap_or_else(|| panic!("`{signature}` is not in detached.rs"));
            let rest = &source[start + signature.len()..];
            let close = rest.find("\n}\n").expect("a top-level body ends");
            &rest[..close]
        }
        let own = production(include_str!("detached.rs"));
        let state_write = "UPDATE run_batch_detached SET state";
        assert_eq!(own.matches(state_write).count(), 4);
        assert!(body(&own, "async fn finish(").contains(state_write));
        let admission = body(&own, "pub(crate) async fn mark_admitted(");
        assert!(
            admission.contains("SET state='running',") && admission.contains("AND state='parked'"),
            "legacy admission only admits a parked row"
        );
        let binding = body(&own, "pub async fn bind_granted(");
        assert!(binding.contains("SET state='running',") && binding.contains("settlement_json="));
        let rollback = body(&own, "pub(crate) async fn discard_granted(");
        assert!(
            rollback.contains("SET state='parked',") && rollback.contains("AND state='running'")
        );
        let release = "base_advance::on_branch_hold_released";
        assert!(body(&own, "async fn end(").contains(release));
        let published = body(&own, "pub(crate) async fn release_published(");
        assert!(
            published.contains(release) && published.contains("AND published_ms IS NULL"),
            "publication releases a hold once, for the row it moved"
        );
        assert_eq!(
            own.matches(&format!("{release}(")).count(),
            3,
            "only ending, publication, and withdrawal release a detached batch's hold"
        );
        // The definition and the one call, in `end`.
        assert_eq!(
            own.matches("finish(").count(),
            2,
            "`finish` is called only by `end`"
        );
        assert!(body(&own, "async fn end(").contains("finish(db,"));
        for (name, other) in [
            (
                "run/mod.rs",
                production(include_str!(
                    "../../../../cairn-mcp/src/handlers/run/mod.rs"
                )),
            ),
            (
                "durable_suspend.rs",
                production(include_str!("../durable_suspend.rs")),
            ),
            ("run/adopted.rs", production(include_str!("adopted.rs"))),
        ] {
            for update in other.split("UPDATE run_batch_detached SET ").skip(1) {
                let assignments = update.split(" WHERE ").next().unwrap();
                assert!(
                    !assignments.split(',').any(|assignment| {
                        assignment.split('=').next().unwrap().trim() == "state"
                    }),
                    "{name} writes a detached row's state outside `finish`"
                );
            }
        }
    }
}
