//! Live batch ownership, admission, and settlement control.

use uuid::Uuid;

use super::super::{branch, durable_suspend};
use super::records::RUN_CANCELLED;
use super::{
    detached, ledger, DurableCancel, PersistedResolution, PersistedSettlement, PlacedOn,
    SnapshotAttribution,
};
use crate::callback::answer_timeline::{self, AnswerOutcome};
use crate::fleet::CellRequest;
use crate::orchestrator::Orchestrator;
use crate::responses::{Interrupter, Interruption};

/// What a response item journals, and an MCP-tool item reports, when the `run`
/// call carrying it was dropped before it could suspend (the transport went
/// away).
pub const CALL_ABANDONED_REASON: &str =
    "the `run` call that issued it was abandoned before it answered";

/// When a host batch's call answers with the batch's handle instead of its
/// result. The batch keeps running, and its result
/// reaches the job as a notice. Nothing failed, so that answer is not an error.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Background {
    /// The call waits: inline, then held or parked past the window.
    #[default]
    Never,
    /// An MCP-tool item declared neither `timeout` nor `background`. The call
    /// waits through the window and then answers with the handle: an agent
    /// that named no bound has not said it needs the answer before it goes on,
    /// and killing the call at a guessed bound would discard its work.
    PastWindow,
    /// An MCP-tool or response item asked for `background: true`: the call
    /// answers at once.
    Now,
}

/// How a `run` nested in another verb's call answers: today a `write`'s run
/// request that the filer's own `run` already runs
/// (`operator_requests::fenced_command::direct_run`). Either way its call never
/// parks: the carrying call's tool use is not the run's, so a parked result
/// would have nowhere to land.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NestedAnswer {
    /// Inline through the call's window, then with the batch's handle.
    InlineThenHandle,
    /// With the batch's handle as soon as the batch is prepared.
    HandleAtOnce,
    /// Inline to a JavaScript cell's deadline, then with the batch's handle.
    /// Whatever ends the call first (the window, the cell's cancellation or
    /// its time running out), the batch is detached rather than cancelled or
    /// capped, so admitted work reports its late outcome to the job
    /// ([`crate::runs::inline_child`]).
    InlineChild,
}

/// Why a JavaScript cell's child run answered with its handle.
pub const INLINE_CHILD_DETACHED: &str =
    "it runs inside a JavaScript cell's call, which cannot suspend for it";

/// Why a nested run that outlived its window answered with its handle.
pub const NESTED_IN_WRITE: &str =
    "it runs inside a write's run request, which cannot suspend for it";

/// Why a nested run filed with `wait: false` answered with its handle at once.
pub const FILED_WITHOUT_WAIT: &str = "its run request was filed with wait:false";

/// How often a cancel note is written onto an admitted record before the
/// note is left to the next flush, and the backoff unit between tries.
const CANCEL_NOTE_ATTEMPTS: u32 = 3;
const CANCEL_NOTE_RETRY: std::time::Duration = std::time::Duration::from_millis(50);

/// What preparation learned about a batch that decides how its call may end.
#[derive(Clone)]
pub struct BatchFacts {
    /// The store whose lock brackets a durable record's admission.
    pub store_lock: Option<std::path::PathBuf>,
    /// The batch executes on the host and holds no working tree.
    pub host: bool,
    /// The batch may outlive grace and so may park. A host batch of only
    /// decide or REPL items is capped at grace and never parks.
    pub may_park: bool,
    /// The batch runs against a pinned revision in a checkout of its own
    /// (`branch:`), so the branch moving never disturbs it.
    pub verdict_only: bool,
    /// When the call answers with the batch's handle instead of its result.
    pub background: Background,
}

/// Where a batch stands on its way to a machine, as its detached row says.
pub struct PlacementStage {
    /// A grant has bound the batch. Before then its durable row stays parked.
    pub(crate) admitted: bool,
    /// What it waits for while it is not admitted, in a sentence.
    pub(crate) waiting: Option<String>,
    /// The database of its detached row, once the row is written.
    pub row: Option<std::sync::Arc<cairn_core_base::storage::LocalDb>>,
}

const SETTLE_RUNNING: u8 = 0;
const SETTLE_STARTED: u8 = 1;
const SETTLE_ABANDONED: u8 = 2;

/// What the call's future and the batch's own task share. The batch runs on
/// a task of its own from preparation through publication, so the call can
/// stop waiting for it (park, or cancel and answer) without abandoning a
/// half-settled batch.
pub struct BatchControl {
    /// The request every attempt of the batch is placed under: what a
    /// cancellation and a durable record both name.
    pub request_id: String,
    pub commits: bool,
    /// Wakes pre-placement waits; claimed attempts still settle from the fleet.
    pub stop_placement: cairn_fleet::execution_lifetime::PlacementStop,
    /// Whether settlement (and with it publication) has begun, or the call
    /// abandoned the batch first. Exactly one of the two wins.
    settle_gate: std::sync::atomic::AtomicU8,
    facts: std::sync::Mutex<BatchFacts>,
    /// Preparation installed the execution facts needed to detach. The one
    /// call owner may begin steering before placement grants a machine.
    pub prepared_for_steering: tokio::sync::Notify,
    /// The verdict settlement reached, for a result that reaches its job as a
    /// notice rather than on its call.
    verdict: std::sync::Mutex<Option<String>>,
    pub snapshot_attribution: std::sync::Arc<std::sync::Mutex<Option<SnapshotAttribution>>>,
    interrupter: std::sync::Mutex<Option<Interrupter>>,
    phases: std::sync::Mutex<(std::time::Instant, Vec<(&'static str, std::time::Duration)>)>,
    /// What a durable record of this batch carries so a later runner process
    /// can settle it; `None` for a host batch, which cannot outlive one.
    persisted: std::sync::Mutex<Option<PersistedSettlement>>,
    /// The execution base fixed atomically with the durable grant.
    pub bound: std::sync::OnceLock<branch::BranchResolution>,
    pending_grant: std::sync::Mutex<Option<PendingGrant>>,
    stage: std::sync::Mutex<PlacementStage>,
    /// Serializes grant binding with a call recording its durable batch.
    pub record_gate: tokio::sync::Mutex<()>,
    /// A machine claimed one of the batch's attempts, so it may have run.
    ever_claimed: std::sync::atomic::AtomicBool,
    /// What it was waiting on when it was stopped, taken before the fleet
    /// withdraws its request, because the withdrawal forgets the declines.
    stopped_unplaced: std::sync::Mutex<Option<String>>,
    /// The job the batch runs for and its home, once its run context has
    /// resolved: what a cancel's authority check and the executor page name.
    owner: std::sync::Mutex<Option<detached::BatchOwner>>,
    /// Its items' headers and which of them are running, for a reader asking
    /// how long the batch will hold its branch.
    items: std::sync::Mutex<ItemProgress>,
    /// The principal that cancelled this one batch,
    /// which its cancelled result names.
    cancelled_by: std::sync::Mutex<Option<DurableCancel>>,
    /// What this runner's object server has observed of the batch's result
    /// upload. It names the phase only: whether a commit stands is the
    /// machine's terminal outcome's to say.
    publication: std::sync::Mutex<Option<detached::BatchProgress>>,
    /// Who ended the call's inline wait for its write checks, once a cancel
    /// has: the batch has published by then, so the cancel can end only the
    /// wait, never the commit ([`Self::end_check_wait`]).
    check_wait_ended: tokio::sync::watch::Sender<Option<String>>,
    /// A cancel that arrived once the upload was observed (or settlement had
    /// begun) and so was not sent, for a batch with no detached row to carry
    /// it; its result's text says so. The principal is kept so that a retry
    /// after this attempt is lost is cancelled rather than run.
    late_cancel: std::sync::Mutex<Option<(String, String)>>,
    /// The attempt now placed. Publication observed for another attempt is
    /// not this one's phase.
    attempt: std::sync::Mutex<Option<String>>,
    /// When the call arrived (unix milliseconds), which its timeouts and the
    /// batch ceiling are measured from.
    pub arrived_ms: i64,
    /// The request's durable lifecycle row ([`ledger`]).
    pub ledger: ledger::Ledger,
    /// The effective label and deadline input after expansion, without scoped
    /// tool arguments or executable bodies. The call keeps its own identity.
    pub expanded: std::sync::OnceLock<serde_json::Value>,
    /// The payload of the call that asked for a re-run, as it was sent. The
    /// batch's own request carries [`Self::expanded`], so this is what every
    /// durable row's identity and tool-use claim compare instead
    /// ([`Self::sent`]): a reissue of the same `from` call must match it.
    pub call: std::sync::OnceLock<serde_json::Value>,
    /// Fired once preparation finds an item that asked for `background:
    /// true`, so the call answers with the handle at once rather than at its
    /// window ([`Background::Now`]).
    pub backgrounded: tokio::sync::Notify,
    /// What set the open call aside: a steered message that asked it to
    /// answer now, or the end of the turn that made it.
    steered_by: std::sync::Mutex<Option<super::open_calls::SetAside>>,
    /// Fired with `steered_by`, so the call's wait answers with the handle.
    pub steered: tokio::sync::Notify,
    /// Set when the batch runs inside another verb's call rather than a `run`
    /// call of its own: its call never parks, and one that answers with its
    /// handle at once goes to the background ([`NestedAnswer`]).
    pub nested: std::sync::OnceLock<NestedAnswer>,
    /// Held for the batch's whole life when it is a JavaScript cell's child
    /// call, so a crossing it raises after the cell has ended is still
    /// withdrawn rather than parked on its caller's turn.
    pub inline_child: std::sync::OnceLock<crate::runs::inline_child::InlineChildMark>,
    /// The call answered with the batch's handle, and the batch runs on.
    pub answered_detached: std::sync::atomic::AtomicBool,
    /// The `Adjusted:` lines the call's grammar wrote. An item that suspends
    /// into a wait of its own (an MCP continuation) answers the call from that
    /// wait, so it carries these into its answer; the batch's own answer is
    /// then only the suspension marker, which must stay whole.
    pub call_notes: std::sync::OnceLock<Vec<String>>,
    /// Taken once a durable row claims the batch for a later runner process,
    /// so this runner's orderly stop leaves its remote work running.
    next_runner_hold: std::sync::Mutex<Option<crate::fleet::RunBatchHold>>,
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) grant_hooks: GrantTestHooks,
}

/// A batch's hold for the next runner, taken before its durable row is
/// written ([`BatchControl::hold_before_writing`]).
pub struct PendingHold<'a> {
    control: &'a BatchControl,
    hold: Option<crate::fleet::RunBatchHold>,
}

impl PendingHold<'_> {
    /// The row is written: the batch keeps the hold for as long as it lives.
    pub fn keep(self) {
        drop(self);
    }

    /// The write is known not to have landed: no row claims the batch for
    /// the next runner, so a stop that kept it running cancels it now.
    pub fn withdraw(mut self) {
        if let Some(hold) = self.hold.take() {
            hold.withdraw_unrecorded();
        }
    }
}

/// A pending hold that is neither kept nor withdrawn ends with a write whose
/// outcome is unknown: its future was dropped mid-write, possibly after the
/// row committed (a park commits its wait before its handoff). Keeping the
/// batch's work running without a claim costs a result reported only in the
/// log; cancelling work a committed row claims costs the batch. So it keeps.
impl Drop for PendingHold<'_> {
    fn drop(&mut self) {
        let Some(hold) = self.hold.take() else {
            return;
        };
        let mut slot = self
            .control
            .next_runner_hold
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if slot.is_none() {
            *slot = Some(hold);
        }
    }
}

/// How long a machine that claimed a batch waits, holding its resources, for
/// the runner to bind the batch's branch before the claim is withdrawn.
use cairn_fleet::host::GRANT_BINDING_BUDGET;

/// Test hands on the two clocks a grant timeout races: the durable bind's
/// database COMMIT, and the dispatcher's [`GRANT_BINDING_BUDGET`]. Each is
/// armed once and consumed by the next bind or budget. The COMMIT gate injects
/// a pending operation around the real write; it does not interrupt the
/// engine's own COMMIT.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Default)]
pub(crate) struct GrantTestHooks {
    commit: std::sync::Mutex<Option<CommitGate>>,
    budget: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    retry: std::sync::Mutex<Option<RetryGate>>,
}

/// Replaces the capacity pause before a grant-binding retry: `paused` fires
/// once the restored batch is between attempts, and it re-enters placement
/// when `resume` is sent.
#[cfg(any(test, feature = "test-utils"))]
struct RetryGate {
    paused: tokio::sync::oneshot::Sender<()>,
    resume: tokio::sync::oneshot::Receiver<()>,
}

#[cfg(any(test, feature = "test-utils"))]
struct CommitGate {
    reached: tokio::sync::oneshot::Sender<()>,
    outcome: tokio::sync::oneshot::Receiver<BindCommit>,
    landed: LandedGate,
}

#[cfg(any(test, feature = "test-utils"))]
struct LandedGate {
    landed: tokio::sync::oneshot::Sender<()>,
    observe: tokio::sync::oneshot::Receiver<()>,
}

/// Whether a gated bind's COMMIT reaches the database.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindCommit {
    Lands,
    Fails,
}

/// The test's side of a gated bind: `reached` fires once the bind is at its
/// COMMIT and is waiting on `outcome`; after a landed COMMIT, `landed` fires
/// and the bind does not return to its awaiter until `observe` is sent.
#[cfg(any(test, feature = "test-utils"))]
pub struct BindCommitProbe {
    pub reached: tokio::sync::oneshot::Receiver<()>,
    pub outcome: tokio::sync::oneshot::Sender<BindCommit>,
    pub landed: tokio::sync::oneshot::Receiver<()>,
    pub observe: tokio::sync::oneshot::Sender<()>,
}

#[cfg(any(test, feature = "test-utils"))]
impl GrantTestHooks {
    /// `Err` when the armed COMMIT is told not to land.
    async fn before_commit(&self) -> Result<Option<LandedGate>, ()> {
        let gate = self.commit.lock().unwrap_or_else(|p| p.into_inner()).take();
        let Some(gate) = gate else {
            return Ok(None);
        };
        let _ = gate.reached.send(());
        match gate.outcome.await {
            Ok(BindCommit::Lands) => Ok(Some(gate.landed)),
            _ => Err(()),
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl GrantTestHooks {
    /// `true` when an armed gate stood in for the capacity pause.
    pub(crate) async fn pace_retry(&self) -> bool {
        let gate = self.retry.lock().unwrap_or_else(|p| p.into_inner()).take();
        let Some(gate) = gate else {
            return false;
        };
        let _ = gate.paused.send(());
        let _ = gate.resume.await;
        true
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl LandedGate {
    pub(crate) async fn hold(self) {
        let _ = self.landed.send(());
        let _ = self.observe.await;
    }
}

/// A durable bind whose dispatcher has not yet accepted the grant. A timeout
/// withdraws the machine first, then drains the database commit and undoes this
/// candidate before another placement can start.
struct PendingGrant {
    resolution: Option<branch::BranchResolution>,
    settlement: PersistedSettlement,
}

/// What a batch's items are doing, as its own task and its machine report.
#[derive(Default)]
struct ItemProgress {
    headers: Vec<String>,
    /// Running items: index and start (Unix milliseconds).
    running: Vec<(usize, i64)>,
    /// Items reported finished. Once every item has, the batch's commands are
    /// over and only its result publication remains.
    finished: std::collections::BTreeSet<usize>,
    /// The latest progress line each running MCP-tool item's server reported.
    notes: std::collections::BTreeMap<usize, String>,
    /// A sequential batch that stops at its first failure: a failed item is
    /// its last command, and the skipped items never report. A parallel batch
    /// runs every item whatever fails, so it waits for all of them.
    stops_at_first_failure: bool,
}

struct DispatchGrantBinding<'a> {
    control: &'a BatchControl,
    orch: &'a Orchestrator,
}

impl cairn_fleet::host::GrantBinding for DispatchGrantBinding<'_> {
    fn set_waiting(&self, reason: String) -> futures_util::future::BoxFuture<'_, ()> {
        Box::pin(self.control.set_waiting(reason))
    }

    fn record_claim(&self, reservation: &cairn_common::executor_protocol::ResourceReservation) {
        self.control.record_claim(reservation);
    }

    fn bind_at_grant<'a>(
        &'a self,
        request: &'a mut CellRequest,
    ) -> futures_util::future::BoxFuture<'a, Result<(), cairn_fleet::host::GrantBindingError>> {
        Box::pin(self.control.bind_at_grant(self.orch, request))
    }

    fn grant_binding_budget(&self) -> futures_util::future::BoxFuture<'_, ()> {
        Box::pin(self.control.grant_binding_budget())
    }

    fn discard_ungranted(&self) -> futures_util::future::BoxFuture<'_, Result<(), String>> {
        Box::pin(self.control.discard_ungranted(self.orch))
    }

    fn accept_grant(&self) {
        self.control.accept_grant();
    }

    fn record_release(&self, alone_waited_ms: Option<u64>) {
        self.control.record_release(alone_waited_ms);
    }
}

impl BatchControl {
    pub fn fleet_grant_binding<'a>(
        &'a self,
        orch: &'a Orchestrator,
    ) -> impl cairn_fleet::host::GrantBinding + 'a {
        DispatchGrantBinding {
            control: self,
            orch,
        }
    }

    /// The batch's handle, which reads its whole lifecycle, as its owner's
    /// reader resolves it ([`detached::batch_handle`]).
    pub fn handle(&self) -> String {
        let home = self.owner().and_then(|owner| owner.home);
        detached::batch_handle(home.as_deref(), self.ledger.number(), &self.request_id)
    }

    /// The payload this batch runs: its expansion when it was a re-run, else
    /// `call`, the payload of the call that asked for it.
    pub fn runs<'a>(&'a self, call: &'a serde_json::Value) -> &'a serde_json::Value {
        self.expanded.get().unwrap_or(call)
    }

    // WHY: a re-run or scoped-tool batch executes an expanded payload, but the transcript records
    // the call as sent, so anything matching a batch to its tool call must compare this one.
    pub fn correlation_payload<'a>(
        &'a self,
        payload: &'a serde_json::Value,
    ) -> &'a serde_json::Value {
        self.call.get().unwrap_or(payload)
    }

    pub fn new(commits: bool) -> std::sync::Arc<Self> {
        Self::with_request_id(&Uuid::new_v4().to_string(), commits)
    }

    pub fn with_request_id(request_id: &str, commits: bool) -> std::sync::Arc<Self> {
        std::sync::Arc::new(Self {
            request_id: request_id.to_string(),
            commits,
            stop_placement: cairn_fleet::execution_lifetime::PlacementStop::default(),
            settle_gate: std::sync::atomic::AtomicU8::new(SETTLE_RUNNING),
            facts: std::sync::Mutex::new(BatchFacts {
                store_lock: None,
                host: false,
                may_park: true,
                verdict_only: false,
                background: Background::Never,
            }),
            prepared_for_steering: tokio::sync::Notify::new(),
            verdict: std::sync::Mutex::new(None),
            snapshot_attribution: Default::default(),
            interrupter: std::sync::Mutex::new(None),
            phases: std::sync::Mutex::new((std::time::Instant::now(), Vec::new())),
            persisted: std::sync::Mutex::new(None),
            bound: std::sync::OnceLock::new(),
            pending_grant: std::sync::Mutex::new(None),
            // Admitted until a routed placement says otherwise: only that path
            // has a stage before a machine.
            stage: std::sync::Mutex::new(PlacementStage {
                admitted: true,
                waiting: None,
                row: None,
            }),
            record_gate: tokio::sync::Mutex::new(()),
            ever_claimed: std::sync::atomic::AtomicBool::new(false),
            stopped_unplaced: std::sync::Mutex::new(None),
            owner: std::sync::Mutex::new(None),
            items: std::sync::Mutex::new(ItemProgress::default()),
            cancelled_by: std::sync::Mutex::new(None),
            publication: std::sync::Mutex::new(None),
            check_wait_ended: tokio::sync::watch::Sender::new(None),
            late_cancel: std::sync::Mutex::new(None),
            attempt: std::sync::Mutex::new(None),
            arrived_ms: chrono::Utc::now().timestamp_millis(),
            ledger: ledger::Ledger::default(),
            expanded: std::sync::OnceLock::new(),
            call: std::sync::OnceLock::new(),
            backgrounded: tokio::sync::Notify::new(),
            steered_by: std::sync::Mutex::new(None),
            steered: tokio::sync::Notify::new(),
            nested: std::sync::OnceLock::new(),
            inline_child: std::sync::OnceLock::new(),
            answered_detached: std::sync::atomic::AtomicBool::new(false),
            call_notes: std::sync::OnceLock::new(),
            next_runner_hold: std::sync::Mutex::new(None),
            #[cfg(any(test, feature = "test-utils"))]
            grant_hooks: GrantTestHooks::default(),
        })
    }

    /// Hold the batch for a later runner process before writing the durable
    /// row that claims it for that runner (its held or parked wait, or its
    /// detached row), so an orderly stop of this runner that lands during the
    /// write already leaves the batch's remote work running rather than
    /// cancelling it. The writer keeps the hold once the row is written
    /// ([`PendingHold::keep`]); a write that fails or is abandoned withdraws
    /// it. `None` when an earlier row already holds the batch.
    pub fn hold_before_writing<'a>(
        &'a self,
        fleet: &crate::fleet::Fleet,
    ) -> Option<PendingHold<'a>> {
        let held = self
            .next_runner_hold
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some();
        (!held).then(|| PendingHold {
            control: self,
            hold: Some(fleet.hold_run_batch(&self.request_id)),
        })
    }

    /// Whether this runner's orderly stop left the batch running on its
    /// machine for the next runner ([`crate::fleet::Fleet::left_running_at_stop`]).
    /// Its durable row is then that runner's to settle with the result the
    /// machine resends, so the answer in hand, which is the stop's rather than
    /// the machine's, settles nothing: a row settled with it would leave the
    /// resent result with no claim to deliver it to. The answer's results stay
    /// unacknowledged for the same resend.
    pub fn left_for_next_runner(
        &self,
        orch: &Orchestrator,
        answer: super::settlement::BatchAnswer,
    ) -> Option<super::settlement::BatchAnswer> {
        if !orch.fleet.left_running_at_stop(&self.request_id) {
            return Some(answer);
        }
        log::info!(
            "run batch {} keeps its durable row for the next runner: this runner's stop left it running ({})",
            self.request_id,
            answer.summary()
        );
        answer.retain_results();
        None
    }

    /// Ask this batch's open call to answer now with the batch's handle, for
    /// `message`, when its batch can run on detached: a routed batch, queued
    /// or running, whichever machine it is bound for, or a host batch with an
    /// item allowed past the window (an MCP-tool, response or model
    /// `complete`/`image`/`speak` item), whose task runs on exactly as one
    /// that went to the background does ([`Self::steerable`]). A host batch
    /// of only items capped at the window keeps its call, which answers
    /// within that window; `Err` says so, for the sender. The end of the
    /// call's turn detaches every batch: no tool boundary is left for the
    /// call to reach, so its answer within the window would reach nobody, and
    /// only the detached row's notice carries its result.
    pub fn steer(&self, cause: &super::open_calls::SetAside) -> Result<(), &'static str> {
        if matches!(cause, super::open_calls::SetAside::Notice) {
            return Err(UNSTEERED_FOR_NOTICE);
        }
        if !self.steerable() && matches!(cause, super::open_calls::SetAside::Message(_)) {
            return Err(UNSTEERED_CAPPED_HOST_BATCH);
        }
        *self.steered_by.lock().unwrap_or_else(|p| p.into_inner()) = Some(cause.clone());
        self.steered.notify_one();
        Ok(())
    }

    /// Whether a steered message may answer this batch's call early: every
    /// batch that may park, which is every one but a host batch of only items
    /// capped at the window (decide, embed and REPL items).
    fn steerable(&self) -> bool {
        self.facts().may_park
    }

    /// Take a detached row that a steered message wrote for this batch while its
    /// call was parked, so the batch's own admission moves it from parked to
    /// running. A batch admitted between that write and this one is admitted
    /// here instead, exactly as [`record_detached`] does for a row it writes.
    pub(crate) async fn adopt_converted_row(
        &self,
        db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    ) {
        if self.row_written(db.clone()) {
            self.mark_row_admitted(&db).await;
        }
    }

    pub fn steered_by(&self) -> Option<super::open_calls::SetAside> {
        self.steered_by
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// How the call ended, as the request ledger records it. A parked call
    /// has not ended: its resumed turn is the end.
    pub fn record_end(&self, outcome: AnswerOutcome, output_bytes: usize) {
        use ledger::End;
        let (end, detail) = match outcome {
            AnswerOutcome::Parked => return,
            AnswerOutcome::Detached => (End::Detached, None),
            AnswerOutcome::Cancelled => (
                End::Cancelled,
                Some(match self.cancelled() {
                    Some(cancel) => format!("by {}", cancel.by),
                    None => "by Cairn, so its call could answer in time".to_string(),
                }),
            ),
            AnswerOutcome::Refused | AnswerOutcome::Error => (End::Refused, self.ledger.refusal()),
            AnswerOutcome::Answered | AnswerOutcome::Held => {
                match (self.cancelled(), self.ledger.refusal()) {
                    (Some(cancel), _) => (End::Cancelled, Some(format!("by {}", cancel.by))),
                    (None, Some(refusal)) => (End::Refused, Some(refusal)),
                    (None, None) => (End::Answered, None),
                }
            }
        };
        self.ledger.end(end, detail, Some(output_bytes));
    }

    pub fn set_owner(&self, owner: detached::BatchOwner) {
        *self.owner.lock().unwrap_or_else(|p| p.into_inner()) = Some(owner);
    }

    pub fn owner(&self) -> Option<detached::BatchOwner> {
        self.owner.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    pub fn set_items(&self, headers: Vec<String>) {
        self.items.lock().unwrap_or_else(|p| p.into_inner()).headers = headers;
    }

    pub fn item_started(&self, index: usize, at_ms: i64) {
        let mut items = self.items.lock().unwrap_or_else(|p| p.into_inner());
        if !items.running.iter().any(|(running, _)| *running == index) {
            items.running.push((index, at_ms));
            self.ledger.look();
        }
    }

    pub(crate) fn item_progress(&self, index: usize, line: String) {
        self.items
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .notes
            .insert(index, line);
    }

    pub fn set_stops_at_first_failure(&self, stops: bool) {
        self.items
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .stops_at_first_failure = stops;
    }

    /// A new attempt is placed: it runs the commands again, so nothing the
    /// previous attempt reported about its commands or its upload holds. Returns
    /// the principal of a cancel that was left to the previous attempt's
    /// publication, which now cancels this attempt instead.
    pub fn begin_attempt(&self, attempt_id: &str) -> Option<String> {
        let mut attempt = self.attempt.lock().unwrap_or_else(|p| p.into_inner());
        *attempt = Some(attempt_id.to_owned());
        *self.publication.lock().unwrap_or_else(|p| p.into_inner()) = None;
        {
            let mut items = self.items.lock().unwrap_or_else(|p| p.into_inner());
            items.running.clear();
            items.finished.clear();
            items.notes.clear();
        }
        self.late_cancel
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .map(|(by, _)| by)
    }

    pub fn item_finished(&self, index: usize, succeeded: bool) {
        let commands_ended = {
            let mut items = self.items.lock().unwrap_or_else(|p| p.into_inner());
            items.running.retain(|(running, _)| *running != index);
            items.finished.insert(index);
            items.notes.remove(&index);
            !items.headers.is_empty()
                && items.running.is_empty()
                && ((items.stops_at_first_failure && !succeeded)
                    || (0..items.headers.len()).all(|item| items.finished.contains(&item)))
        };
        if commands_ended {
            let mut publication = self.publication.lock().unwrap_or_else(|p| p.into_inner());
            if publication.is_none() {
                *publication = Some(detached::BatchProgress::Publishing {
                    delta_bytes: None,
                    since_ms: chrono::Utc::now().timestamp_millis(),
                });
            }
        }
    }

    pub(super) fn publication_progress(&self) -> Option<detached::BatchProgress> {
        self.publication
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub(super) fn note_awaiting_write_checks(&self, since_ms: i64) {
        *self.publication.lock().unwrap_or_else(|p| p.into_inner()) =
            Some(detached::BatchProgress::AwaitingWriteChecks { since_ms });
    }

    /// Whether the batch is known to be past its commands: every item reported
    /// finished, or its result upload was seen.
    pub fn commands_ended(&self) -> bool {
        self.publication
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
    }

    /// Record the result upload the object server observed. A record, never a
    /// gate: it decides nothing about whether the result publishes.
    pub(crate) fn note_publishing(&self, observed: &crate::fleet::ObservedPublication) {
        // Keep the attempt pinned until its phase is recorded: a retry must
        // not reset between the identity check and this publication write.
        let attempt = self.attempt.lock().unwrap_or_else(|p| p.into_inner());
        if attempt
            .as_deref()
            .is_some_and(|attempt| attempt != observed.attempt_id)
        {
            return;
        }
        let mut publication = self.publication.lock().unwrap_or_else(|p| p.into_inner());
        // The phase began when the last command finished, if that was seen.
        let since_ms = match publication.as_ref() {
            Some(detached::BatchProgress::Publishing { since_ms, .. }) => *since_ms,
            _ => observed.since_ms,
        };
        *publication = Some(detached::BatchProgress::Publishing {
            delta_bytes: observed.delta_bytes,
            since_ms,
        });
    }

    pub fn record_late_cancel(&self, by: &str, note: String) {
        let mut late = self.late_cancel.lock().unwrap_or_else(|p| p.into_inner());
        if late.is_none() {
            *late = Some((by.to_owned(), note));
        }
    }

    pub fn late_cancel_note(&self) -> Option<String> {
        self.late_cancel
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|(_, note)| note.clone())
    }

    /// Whether its commit barrier has finished and released its branch, so all
    /// that is left is its call's wait for write checks.
    fn published(&self) -> bool {
        matches!(
            *self.publication.lock().unwrap_or_else(|p| p.into_inner()),
            Some(detached::BatchProgress::AwaitingWriteChecks { .. })
        )
    }

    /// End the call's inline wait for its write checks on behalf of `by`.
    /// `false` when the batch has not published, so there is no such wait to
    /// end. The first principal is kept.
    pub(crate) fn end_check_wait(&self, by: &str) -> bool {
        if !self.published() {
            return false;
        }
        self.check_wait_ended.send_if_modified(|ended| {
            if ended.is_some() {
                return false;
            }
            *ended = Some(by.to_owned());
            true
        });
        true
    }

    /// Resolves with the principal once [`Self::end_check_wait`] has run,
    /// whether before or after this was first polled.
    pub async fn check_wait_ended(&self) -> String {
        let mut ended = self.check_wait_ended.subscribe();
        let by = ended
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|by| by.clone());
        match by {
            Some(by) => by,
            // The sender lives on `self`, so it cannot close while borrowed.
            None => std::future::pending().await,
        }
    }

    /// Whether settlement, and with it any commit, has begun.
    pub(crate) fn settling(&self) -> bool {
        self.settle_gate.load(std::sync::atomic::Ordering::SeqCst) == SETTLE_STARTED
    }

    pub fn set_cancelled_by(&self, by: &str) {
        let mut cancelled = self.cancelled_by.lock().unwrap_or_else(|p| p.into_inner());
        if cancelled.is_none() {
            *cancelled = Some(DurableCancel::now(by));
        }
    }

    /// The principal's cancel, as a durable record of this batch carries it.
    pub fn cancelled(&self) -> Option<DurableCancel> {
        self.cancelled_by
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The detail a batch cancelled by a principal settles with, so its call
    /// resumes saying who ended it.
    pub fn cancelled_detail(&self) -> Option<String> {
        self.cancelled()
            .map(|cancel| cancel.detail(self.commits, self.never_placed().is_some()))
    }

    /// The verdict settlement reached, once it has.
    pub fn settled_verdict(&self) -> Option<String> {
        self.verdict
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Where the batch stands now: settling, waiting for a machine, the item
    /// a machine (or the host loop) reports running, or placed with none
    /// reported yet.
    pub fn progress(&self, fleet: &crate::fleet::Fleet) -> detached::BatchProgress {
        use detached::BatchProgress;
        if let Some(publishing) = self
            .publication
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            return publishing;
        }
        if self.settling() {
            return BatchProgress::Settling;
        }
        if let Some(waiting) = self.unplaced() {
            return BatchProgress::Queued {
                waiting: fleet.unplaced_wait(&self.request_id).unwrap_or(waiting),
            };
        }
        {
            let items = self.items.lock().unwrap_or_else(|p| p.into_inner());
            match items.running.as_slice() {
                [] => {}
                [(index, since_ms)] => {
                    return BatchProgress::Running {
                        index: *index,
                        total: items.headers.len().max(index + 1),
                        header: items.headers.get(*index).cloned().unwrap_or_default(),
                        since_ms: *since_ms,
                        note: items.notes.get(index).cloned(),
                    }
                }
                many => {
                    return BatchProgress::Parallel {
                        running: many.len(),
                        total: items.headers.len().max(many.len()),
                        since_ms: many.iter().map(|(_, since)| *since).min().unwrap_or(0),
                        note: many
                            .iter()
                            .filter_map(|(index, _)| {
                                items.notes.get(index).map(|note| (*index, note.clone()))
                            })
                            .min_by_key(|(index, _)| *index),
                    }
                }
            }
        }
        if let Some((on, preparation)) = fleet.observed_preparation(&self.request_id) {
            return BatchProgress::Preparing { on, preparation };
        }
        if let Some(executor_id) = fleet.claimed_executor_of(&self.request_id) {
            return BatchProgress::Placed {
                on: fleet.executor_name_for_text(&executor_id),
            };
        }
        if let Some(waiting) = fleet.unplaced_wait(&self.request_id) {
            return BatchProgress::Queued { waiting };
        }
        BatchProgress::InRunner
    }

    pub fn stage(&self) -> std::sync::MutexGuard<'_, PlacementStage> {
        self.stage.lock().unwrap_or_else(|p| p.into_inner())
    }

    pub fn note_claimed(&self) {
        self.ever_claimed
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub(super) fn was_claimed(&self) -> bool {
        self.ever_claimed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Record, once, where the batch stood when it was stopped: claimed by a
    /// machine, or the wait it had not got past (the fleet queue's account of
    /// an admitted request, or the stage's own of one not yet admitted).
    fn note_stopped(&self, host: &dyn cairn_fleet::project_services::runs::BatchStopHost) {
        if host.claimed(&self.request_id) {
            self.note_claimed();
            return;
        }
        let wait = host
            .unplaced_wait(&self.request_id)
            .or_else(|| self.unplaced())
            .unwrap_or_else(|| "not yet in the placement queue".to_string());
        let mut stopped = self
            .stopped_unplaced
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if stopped.is_none() {
            *stopped = Some(wait);
        }
    }

    /// What the batch was waiting on when it was stopped, when no machine had
    /// ever claimed it: evidence that none of its commands ran.
    pub fn never_placed(&self) -> Option<String> {
        if self.was_claimed() {
            return None;
        }
        self.stopped_unplaced
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Copy the settled comparison after a late detachment has written its row.
    pub async fn persist_snapshot(&self, db: &cairn_core_base::storage::LocalDb) {
        let attribution = self.snapshot_attribution.lock().unwrap().clone();
        if let Some(attribution) = attribution {
            if let Err(error) = detached::record_snapshot(db, &self.request_id, &attribution).await
            {
                log::warn!("could not persist batch snapshot attribution: {error}");
            }
        }
    }

    /// The verdict and output a detached batch's row settles with. A batch
    /// stopped before any machine claimed it settles as never placed, naming
    /// what it waited on, rather than as an unexplained cancellation.
    pub fn detached_settlement(&self, text: &str) -> (String, String) {
        if text.starts_with(RUN_CANCELLED) {
            if let Some(wait) = self.never_placed() {
                return (
                    format!("it was never placed ({wait})"),
                    format!("{text}\n\nNo machine ever claimed this batch, so none of its commands ran and it committed nothing. When it was stopped it was {wait}."),
                );
            }
        }
        (self.verdict_for(text), text.to_string())
    }

    /// The batch starts toward a machine, waiting for `waiting`, in the job's
    /// home or not.
    pub fn begin_placement(&self, waiting: String) {
        let mut stage = self.stage();
        stage.admitted = false;
        stage.waiting = Some(waiting);
    }

    /// [`Self::unplaced`], for a reader outside this module.
    pub(crate) fn unplaced_wait(&self) -> Option<String> {
        self.unplaced()
    }

    /// What the batch waits for, while no machine has it.
    pub fn unplaced(&self) -> Option<String> {
        let stage = self.stage();
        (!stage.admitted).then(|| {
            stage
                .waiting
                .clone()
                .unwrap_or_else(|| "waiting to be placed".to_string())
        })
    }

    /// Restate what the unplaced batch waits for, on its row too.
    pub async fn set_waiting(&self, waiting: String) {
        let row = {
            let mut stage = self.stage();
            if stage.admitted || stage.waiting.as_deref() == Some(waiting.as_str()) {
                return;
            }
            stage.waiting = Some(waiting.clone());
            stage.row.clone()
        };
        if let Some(db) = row {
            detached::note_waiting(&db, &self.request_id, &waiting).await;
        }
    }

    /// The batch runs on a cell of its own, not in the job's home.
    pub fn leave_home(&self) {
        if let Some(persisted) = self
            .persisted
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            persisted.detached = true;
        }
    }

    pub async fn mark_row_admitted(&self, db: &cairn_core_base::storage::LocalDb) {
        if let Err(error) = detached::mark_admitted(db, &self.request_id, self.holds_branch()).await
        {
            log::warn!(
                "parked run batch {} was admitted but its row still reads parked: {error}",
                self.request_id
            );
        }
    }

    /// Remember the detached row's database. `true` when the batch was
    /// admitted by now, so a row written as parked must be admitted by the
    /// writer: the batch's own admission found no row to update.
    pub fn row_written(&self, db: std::sync::Arc<cairn_core_base::storage::LocalDb>) -> bool {
        let mut stage = self.stage();
        stage.row = Some(db);
        stage.admitted
    }

    pub fn recorded_db(&self) -> Option<std::sync::Arc<cairn_core_base::storage::LocalDb>> {
        self.stage().row.clone()
    }

    /// Bind before the executor receives any authority to run. The short outer
    /// dispatch budget covers resolution and recording; fair lock queues share
    /// a shorter deadline so cleanup retains time within the provisioning ticket.
    pub(crate) async fn bind_at_grant(
        &self,
        orch: &Orchestrator,
        request: &mut CellRequest,
    ) -> Result<(), cairn_fleet::host::GrantBindingError> {
        use cairn_fleet::host::GrantBindingError::{Permanent, Retry};
        // Leave time for durable cleanup inside the outer claiming-machine budget.
        // Both fair queues share this deadline, including pre-lock lookup time.
        let queue_deadline = tokio::time::Instant::now()
            + GRANT_BINDING_BUDGET.saturating_sub(std::time::Duration::from_secs(1));
        let remaining = || queue_deadline.saturating_duration_since(tokio::time::Instant::now());
        let _record = self.record_gate.lock().await;
        let mut persisted = self
            .persisted_for_record(&orch.fleet)
            .ok_or_else(|| Permanent("The batch has no settlement to bind.".into()))?;
        let facts = self.facts();
        // Ambient and explicit/service-branch runs keep their prepared input.
        // A commit_msg alone does not give them a managed publication coordinate.
        let commits = durable_suspend::run_batch_holds_branch(self.commits, facts.host)
            && facts.store_lock.is_some()
            && !facts.verdict_only;
        let location = if commits {
            Some(
                branch::resolve_current_for_read(orch, &persisted.request)
                    .await
                    .map_err(Permanent)?,
            )
        } else {
            None
        };
        let _reservation = match location.as_ref() {
            Some(location) => Some(
                orch.reserve_branches(
                    &location.repository_path,
                    &[&location.rev],
                    "run batch grant",
                    remaining(),
                )
                .await
                .map_err(Retry)?,
            ),
            None => None,
        };
        let _guard = match location.as_ref() {
            Some(location) => Some(
                orch.acquire_jj_store_lock_with_timeout(
                    &location.repository_path,
                    crate::orchestrator::StoreLockClass::Foreground,
                    "run batch grant",
                    Some(remaining()),
                )
                .await
                .map_err(|crate::orchestrator::StoreLockTimedOut| {
                    Retry("The project's store is busy at grant.".into())
                })?,
            ),
            None => None,
        };
        let bound = match location {
            Some(location) => {
                let bound = match self.bound.get() {
                    Some(bound) => bound.clone(),
                    None => branch::resolve_current_for_read(orch, &persisted.request)
                        .await
                        .map_err(Permanent)?,
                };
                if bound.repository_path != location.repository_path || bound.rev != location.rev {
                    return Err(Permanent(
                        "The run's branch coordinate changed before grant; nothing ran.".into(),
                    ));
                }
                if bound.commit_id != request.base_commit {
                    let run_id = persisted
                        .request
                        .run_id
                        .as_deref()
                        .ok_or_else(|| Permanent("missing cache run identity".into()))?;
                    let db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
                        .await
                        .map_err(|error| Permanent(error.to_string()))?;
                    let run = cairn_core_base::run_context::lookup_run_by_id(&db, run_id)
                        .await
                        .map_err(Permanent)?;
                    let caches = branch::resolve_bound_project_caches(orch, &bound, &run)
                        .await
                        .map_err(Permanent)?;
                    if request.project_caches.is_none() && caches.is_some() {
                        return Err(Permanent("project caches appeared after placement; retry the batch with the new checkout".into()));
                    }
                    request.project_caches = caches;
                }
                persisted.resolution = Some(PersistedResolution {
                    project_id: bound.project_id.clone(),
                    repository_path: bound.repository_path.clone(),
                    object_repository_path: bound.object_repository_path.clone(),
                    rev: bound.rev.clone(),
                    commit_id: bound.commit_id.clone(),
                    default_commit_id: bound.default_commit_id.clone(),
                    default_branch: bound.default_branch.clone(),
                });
                if let Some(routed) = persisted.routed_request.as_mut() {
                    routed.base_commit = bound.commit_id.clone();
                    routed.project_caches = request.project_caches.clone();
                }
                Some(bound)
            }
            None => None,
        };
        // A grant can replace the placement hint. In that case use the
        // bound checkout, not the integration context of the provisional head.
        let checkout = if let Some(bound) = bound.as_ref() {
            persisted.compile_coordinates = tokio::time::timeout(
                remaining().min(std::time::Duration::from_millis(500)),
                branch::own_run_compile_coordinates(orch, &persisted.request, bound),
            )
            .await
            .ok()
            .flatten();
            &bound.commit_id
        } else {
            &request.base_commit
        };
        persisted.compile_coordinates = persisted
            .compile_coordinates
            .filter(|coordinates| &coordinates.head == checkout);
        persisted.compile_attempt = persisted
            .compile_coordinates
            .as_ref()
            .map(|_| request.attempt_id.clone());
        persisted
            .granted_ms
            .get_or_insert_with(|| chrono::Utc::now().timestamp_millis());
        *self.pending_grant.lock().unwrap_or_else(|p| p.into_inner()) = Some(PendingGrant {
            resolution: bound.clone(),
            settlement: persisted.clone(),
        });
        if let Some(db) = self.recorded_db() {
            let json = serde_json::to_string(&persisted)
                .map_err(|error| Permanent(format!("Could not serialize grant: {error}")))?;
            #[cfg(any(test, feature = "test-utils"))]
            let landed = self
                .grant_hooks
                .before_commit()
                .await
                .map_err(|()| Retry("the grant's database commit did not land".into()))?;
            if !detached::bind_granted(&db, &self.request_id, commits, &json)
                .await
                .map_err(Retry)?
            {
                return Err(Permanent(
                    "The batch was retired before grant; nothing ran.".into(),
                ));
            }
            #[cfg(any(test, feature = "test-utils"))]
            if let Some(landed) = landed {
                landed.hold().await;
            }
        } else if commits {
            return Err(Permanent(
                "The committing batch has no durable row at grant.".into(),
            ));
        }
        if let Some(bound) = bound {
            request.base_commit = bound.commit_id;
        }
        Ok(())
    }

    /// Resolves when the claiming machine has waited [`GRANT_BINDING_BUDGET`]
    /// for this batch's bind; dispatch then withdraws the claim.
    pub(crate) async fn grant_binding_budget(&self) {
        #[cfg(any(test, feature = "test-utils"))]
        {
            let held = self
                .grant_hooks
                .budget
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take();
            if let Some(expire) = held {
                if expire.await.is_err() {
                    std::future::pending::<()>().await;
                }
                return;
            }
        }
        tokio::time::sleep(GRANT_BINDING_BUDGET).await;
    }

    /// Gate this batch's next durable bind at its COMMIT.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn gate_bind_commit_for_test(&self) -> BindCommitProbe {
        let (reached_tx, reached) = tokio::sync::oneshot::channel();
        let (outcome, outcome_rx) = tokio::sync::oneshot::channel();
        let (landed_tx, landed) = tokio::sync::oneshot::channel();
        let (observe, observe_rx) = tokio::sync::oneshot::channel();
        *self
            .grant_hooks
            .commit
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(CommitGate {
            reached: reached_tx,
            outcome: outcome_rx,
            landed: LandedGate {
                landed: landed_tx,
                observe: observe_rx,
            },
        });
        BindCommitProbe {
            reached,
            outcome,
            landed,
            observe,
        }
    }

    /// Hold the next grant-binding retry between attempts: the returned
    /// receiver fires once it is paused, and the sender lets it re-enter
    /// placement.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn hold_grant_retry_for_test(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (paused_tx, paused) = tokio::sync::oneshot::channel();
        let (resume, resume_rx) = tokio::sync::oneshot::channel();
        *self
            .grant_hooks
            .retry
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(RetryGate {
            paused: paused_tx,
            resume: resume_rx,
        });
        (paused, resume)
    }

    /// Replace the next binding budget with one that expires when the
    /// returned sender fires (and never, if it is dropped).
    #[cfg(any(test, feature = "test-utils"))]
    pub fn hold_grant_budget_for_test(&self) -> tokio::sync::oneshot::Sender<()> {
        let (expire, held) = tokio::sync::oneshot::channel();
        *self
            .grant_hooks
            .budget
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(held);
        expire
    }

    /// Accept in the same poll that observed the completed bind, before Granted.
    /// A machine claimed this batch at `reservation`
    /// ([`ledger::Ledger::claimed`]).
    pub(crate) fn record_claim(
        &self,
        reservation: &cairn_common::executor_protocol::ResourceReservation,
    ) {
        self.ledger.claimed(reservation);
    }

    /// The claimed attempt's result reached the runner
    /// ([`ledger::Ledger::released`]).
    pub(crate) fn record_release(&self, alone_waited_ms: Option<u64>) {
        self.ledger.released(alone_waited_ms);
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn pace_grant_retry_for_test(&self) -> bool {
        self.grant_hooks.pace_retry().await
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn bind_at_grant_for_test(
        &self,
        orch: &Orchestrator,
        request: &mut CellRequest,
    ) -> Result<(), String> {
        self.bind_at_grant(orch, request)
            .await
            .map_err(|error| format!("{error:?}"))
    }

    pub fn accept_grant(&self) {
        let pending = self
            .pending_grant
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .expect("only a completed durable bind can be accepted");
        if let Some(bound) = pending.resolution {
            let _ = self.bound.set(bound);
        }
        self.set_persisted(pending.settlement);
        let mut stage = self.stage();
        stage.admitted = true;
        stage.waiting = None;
        drop(stage);
        self.note_claimed();
    }

    /// A dropped database COMMIT can still commit. Dispatch therefore drains
    /// its bind after withdrawing the machine and restores this ungranted row
    /// before retrying. A previous real grant keeps its original authority.
    pub(crate) async fn discard_ungranted(&self, orch: &Orchestrator) -> Result<(), String> {
        let _record = self.record_gate.lock().await;
        let pending = self
            .pending_grant
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        if pending.is_none() || self.bound.get().is_some() {
            return Ok(());
        }
        if let Some(db) = self.recorded_db() {
            let json = serde_json::to_string(&self.persisted())
                .map_err(|error| format!("Could not serialize ungranted settlement: {error}"))?;
            detached::discard_granted(orch, &db, &self.request_id, &json).await?;
        }
        Ok(())
    }

    /// Only a granted committing batch holds its execution base.
    pub fn holds_branch(&self) -> bool {
        durable_suspend::run_batch_holds_branch(self.commits, self.facts().host)
            && self.bound.get().is_some()
    }

    /// Enrich the parked record before placement. Grant rewrites this snapshot
    /// with the bound execution base atomically with its running authority.
    pub async fn persist_recorded_settlement(
        &self,
        fleet: &crate::fleet::Fleet,
    ) -> Result<(), String> {
        let Some(db) = self.recorded_db() else {
            return Ok(());
        };
        let json = serde_json::to_string(&self.persisted_for_record(fleet))
            .map_err(|error| format!("Could not record run settlement: {error}"))?;
        let changed = db.execute(
            "UPDATE run_batch_detached SET settlement_json=?2 WHERE request_id=?1 AND state IN ('parked','running')",
            (self.request_id.clone(), json),
        )
        .await
        .map_err(|error| format!("Could not record run settlement before placement: {error}"))?;
        if changed == 0 {
            return Err("This batch's durable authority was retired before placement; nothing was dispatched.".into());
        }
        // The rewrite replaced the whole settlement with a snapshot taken
        // before it, and a cancel in between found no settlement to patch.
        self.flush_admitted_cancel_notes(&db).await;
        Ok(())
    }

    pub fn set_persisted(&self, persisted: PersistedSettlement) {
        *self.persisted.lock().unwrap_or_else(|p| p.into_inner()) = Some(persisted);
    }

    pub fn set_placed_on(&self, placed: PlacedOn) {
        if let Some(persisted) = self
            .persisted
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            persisted.placed_on = Some(placed);
        }
    }

    /// The settlement's data half as it stands now, placement included.
    pub(super) fn persisted(&self) -> Option<PersistedSettlement> {
        self.persisted
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The data half a durable row records. Placement names the machine only
    /// when it binds the batch itself (a pin, the job's home); otherwise this
    /// names the machine that has claimed the batch's attempt by now.
    pub fn persisted_for_record(&self, fleet: &crate::fleet::Fleet) -> Option<PersistedSettlement> {
        let mut persisted = self.persisted()?;
        if persisted.placed_on.is_none() {
            persisted.placed_on = fleet
                .claimed_executor_of(&self.request_id)
                .map(|executor_id| PlacedOn {
                    name: fleet.executor_name_for_text(&executor_id),
                    executor_id,
                });
        }
        // Cancels this task already holds belong to a record written after
        // them, so a later runner adopting the result still names them.
        if persisted.late_cancel.is_none() {
            persisted.late_cancel = self.late_cancel_note();
        }
        if persisted.cancelled.is_none() {
            persisted.cancelled = self.cancelled();
        }
        Some(persisted)
    }

    // A cancel can arrive after a durable snapshot but before its insert.
    // Re-read after insertion: earlier cancels are copied here, and later
    // cancels can already patch the row themselves.
    pub(crate) async fn persist_cancel_notes(
        &self,
        db: &cairn_core_base::storage::LocalDb,
    ) -> Result<(), String> {
        if let Some(note) = self.late_cancel_note() {
            detached::note_on_settlement(
                db,
                &self.request_id,
                detached::SettlementNote::LateCancel(note),
            )
            .await
            .map_err(|error| format!("persist late cancel: {error}"))?;
        }
        if let Some(cancel) = self.cancelled() {
            detached::record_cancel(db, &self.request_id, &cancel).await?;
        }
        Ok(())
    }

    /// Flush cancel notes onto records that already admitted this batch. The
    /// admitting write holds the batch's authority, so a failed flush never
    /// revokes it: the notes are retried, stay in memory for the live
    /// settlement, and are re-flushed by the settlement write before placement.
    /// Only a restart before then loses who cancelled.
    pub async fn flush_admitted_cancel_notes(&self, db: &cairn_core_base::storage::LocalDb) {
        let mut attempt = 1;
        loop {
            let Err(error) = self.persist_cancel_notes(db).await else {
                return;
            };
            if attempt == CANCEL_NOTE_ATTEMPTS {
                log::error!(
                    "run batch {} keeps its durable record without its cancellation after {attempt} attempts: {error}",
                    self.request_id
                );
                return;
            }
            tokio::time::sleep(CANCEL_NOTE_RETRY * attempt).await;
            attempt += 1;
        }
    }

    pub fn facts(&self) -> BatchFacts {
        self.facts.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// A nested batch that answers with its handle at once goes to the
    /// background whatever its items say.
    pub fn set_facts(&self, mut facts: BatchFacts) {
        if self.nested.get() == Some(&NestedAnswer::HandleAtOnce) {
            facts.background = Background::Now;
        }
        *self.facts.lock().unwrap_or_else(|p| p.into_inner()) = facts;
    }

    pub fn set_verdict(&self, verdict: String) {
        *self.verdict.lock().unwrap_or_else(|p| p.into_inner()) = Some(verdict);
    }

    /// The settled verdict, or the one the composed text states.
    pub fn verdict_for(&self, text: &str) -> String {
        self.verdict
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .unwrap_or_else(|| detached::verdict_from_text(text))
    }

    pub fn set_interrupter(&self, interrupter: Interrupter) {
        *self.interrupter.lock().unwrap_or_else(|p| p.into_inner()) = Some(interrupter);
    }

    pub fn interrupt(&self, interruption: Interruption) {
        if let Some(interrupter) = self
            .interrupter
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            interrupter.interrupt(interruption);
        }
    }

    /// Close the phase that ran since the last one closed.
    pub fn phase_done(&self, name: &'static str) {
        let mut phases = self.phases.lock().unwrap_or_else(|p| p.into_inner());
        let took = phases.0.elapsed();
        phases.0 = std::time::Instant::now();
        phases.1.push((name, took));
    }

    pub fn record_phases(&self) {
        let phases = self.phases.lock().unwrap_or_else(|p| p.into_inner());
        for (name, took) in &phases.1 {
            answer_timeline::record_phase(name, *took);
        }
    }

    /// Claim settlement for the batch. `false` means the call abandoned it
    /// first, so nothing may be published.
    pub fn begin_settling(&self) -> bool {
        self.settle_gate
            .compare_exchange(
                SETTLE_RUNNING,
                SETTLE_STARTED,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok()
            || self.settle_gate.load(std::sync::atomic::Ordering::SeqCst) == SETTLE_STARTED
    }

    /// Stop the batch for good. `true` when it was stopped before settlement
    /// began, so nothing from it is published; `false` when settlement had
    /// already begun and may have committed.
    pub fn abandon(&self, orch: &Orchestrator) -> bool {
        self.interrupt(Interruption::Cancelled(CALL_ABANDONED_REASON.into()));
        let before_settling = self
            .settle_gate
            .compare_exchange(
                SETTLE_RUNNING,
                SETTLE_ABANDONED,
                std::sync::atomic::Ordering::SeqCst,
                std::sync::atomic::Ordering::SeqCst,
            )
            .is_ok();
        self.stop(orch);
        before_settling
    }

    /// Stop placement and any attempt in flight. Settlement still runs, so a
    /// batch stopped by its ceiling reports through the ordinary
    /// cancelled-outcome tail.
    pub fn stop(&self, orch: &Orchestrator) {
        self.stop_on(orch);
    }

    fn stop_on(&self, host: &dyn cairn_fleet::project_services::runs::BatchStopHost) {
        self.note_stopped(host);
        self.stop_placement.stop();
        host.cancel(&self.request_id);
    }
}

/// Why a steered message did not answer a host batch whose items are all capped at the window.
#[doc(hidden)]
pub const UNSTEERED_CAPPED_HOST_BATCH: &str = "its batch runs inside Cairn on the runner (decide, embed or REPL items), which are capped at the call's window, so it answers within that window";

/// Why a waking notice never answers a `run` call early: a notice is the
/// agent's own work reporting, and detaching a batch because another finished
/// would only scatter its results.
#[doc(hidden)]
pub const UNSTEERED_FOR_NOTICE: &str = "a notice from Cairn never answers a run call early";

/// A delegated run's batch stops the way its own call would: its items are
/// interrupted as cancelled, then its placement and fleet request end.
impl cairn_fleet::project_services::runs::BatchStop for BatchControl {
    fn stop(&self, host: &dyn cairn_fleet::project_services::runs::BatchStopHost) {
        self.interrupt(Interruption::Cancelled("the call ended".into()));
        self.stop_on(host);
    }
}
