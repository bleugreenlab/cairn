use cairn_fleet::handle::SelectionFleetInternal as _;
use uuid::Uuid;

use super::super::{branch, durable_suspend};
use super::records::RUN_CANCELLED;
use super::{
    detached, ledger, DurableCancel, PersistedResolution, PersistedSettlement, PlacedOn,
    SnapshotAttribution,
};
use crate::callback::answer_timeline::{self, AnswerOutcome};
use crate::orchestrator::Orchestrator;
use crate::responses::{Interrupter, Interruption};
use cairn_common::executor_protocol::CellRequest;

pub const CALL_ABANDONED_REASON: &str =
    "the `run` call that issued it was abandoned before it answered";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Background {
    #[default]
    Never,
    PastWindow,
    Now,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NestedAnswer {
    InlineThenHandle,
    HandleAtOnce,
    InlineChild,
}

pub const INLINE_CHILD_DETACHED: &str =
    "it runs inside a JavaScript cell's call, which cannot suspend for it";

pub const NESTED_IN_WRITE: &str =
    "it runs inside a write's run request, which cannot suspend for it";

pub const FILED_WITHOUT_WAIT: &str = "its run request was filed with wait:false";

const CANCEL_NOTE_ATTEMPTS: u32 = 3;
const CANCEL_NOTE_RETRY: std::time::Duration = std::time::Duration::from_millis(50);

#[derive(Clone)]
pub struct BatchFacts {
    pub store_lock: Option<std::path::PathBuf>,
    pub host: bool,
    pub may_park: bool,
    pub verdict_only: bool,
    pub background: Background,
}

pub struct PlacementStage {
    pub(crate) admitted: bool,
    pub(crate) waiting: Option<String>,
    pub row: Option<std::sync::Arc<cairn_core_base::storage::LocalDb>>,
}

const SETTLE_RUNNING: u8 = 0;
const SETTLE_STARTED: u8 = 1;
const SETTLE_ABANDONED: u8 = 2;

pub struct BatchControl {
    pub request_id: String,
    pub commits: bool,
    pub stop_placement: cairn_fleet::execution_lifetime::PlacementStop,
    settle_gate: std::sync::atomic::AtomicU8,
    facts: std::sync::Mutex<BatchFacts>,
    pub prepared_for_steering: tokio::sync::Notify,
    verdict: std::sync::Mutex<Option<String>>,
    pub snapshot_attribution: std::sync::Arc<std::sync::Mutex<Option<SnapshotAttribution>>>,
    interrupter: std::sync::Mutex<Option<Interrupter>>,
    phases: std::sync::Mutex<(std::time::Instant, Vec<(&'static str, std::time::Duration)>)>,
    persisted: std::sync::Mutex<Option<PersistedSettlement>>,
    pub bound: std::sync::OnceLock<branch::BranchResolution>,
    pub unfenced: std::sync::OnceLock<cairn_fleet::unfenced::UnfencedMachine>,
    pending_grant: std::sync::Mutex<Option<PendingGrant>>,
    stage: std::sync::Mutex<PlacementStage>,
    pub record_gate: tokio::sync::Mutex<()>,
    ever_claimed: std::sync::atomic::AtomicBool,
    stopped_unplaced: std::sync::Mutex<Option<String>>,
    owner: std::sync::Mutex<Option<detached::BatchOwner>>,
    items: std::sync::Mutex<ItemProgress>,
    cancelled_by: std::sync::Mutex<Option<DurableCancel>>,
    publication: std::sync::Mutex<Option<detached::BatchProgress>>,
    check_wait_ended: tokio::sync::watch::Sender<Option<String>>,
    late_cancel: std::sync::Mutex<Option<(String, String)>>,
    attempt: std::sync::Mutex<Option<String>>,
    pub arrived_ms: i64,
    pub ledger: ledger::Ledger,
    pub expanded: std::sync::OnceLock<serde_json::Value>,
    pub call: std::sync::OnceLock<serde_json::Value>,
    pub backgrounded: tokio::sync::Notify,
    steered_by: std::sync::Mutex<Option<super::open_calls::SetAside>>,
    pub steered: tokio::sync::Notify,
    #[cfg(any(test, feature = "test-utils"))]
    pub pending_steer_window: tokio::sync::watch::Sender<Option<tokio::time::Instant>>,
    pub nested: std::sync::OnceLock<NestedAnswer>,
    pub inline_child: std::sync::OnceLock<crate::runs::inline_child::InlineChildMark>,
    pub answered_detached: std::sync::atomic::AtomicBool,
    pub call_notes: std::sync::OnceLock<Vec<String>>,
    next_runner_hold: std::sync::Mutex<Option<cairn_fleet::handle::RunBatchHold>>,
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) grant_hooks: GrantTestHooks,
}

pub struct PendingHold<'a> {
    control: &'a BatchControl,
    hold: Option<cairn_fleet::handle::RunBatchHold>,
}

impl PendingHold<'_> {
    pub fn keep(self) {
        drop(self);
    }

    pub fn withdraw(mut self) {
        if let Some(hold) = self.hold.take() {
            hold.withdraw_unrecorded();
        }
    }
}

// WHY: a hold neither kept nor withdrawn was dropped mid-write, possibly after its row committed.
// Cancelling work a committed row claims costs the batch, while keeping unclaimed work costs only
// a result reported in the log, so it keeps.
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

use cairn_fleet::host::GRANT_BINDING_BUDGET;

#[cfg(any(test, feature = "test-utils"))]
#[derive(Default)]
pub(crate) struct GrantTestHooks {
    commit: std::sync::Mutex<Option<CommitGate>>,
    budget: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    retry: std::sync::Mutex<Option<RetryGate>>,
}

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

#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindCommit {
    Lands,
    Fails,
}

#[cfg(any(test, feature = "test-utils"))]
pub struct BindCommitProbe {
    pub reached: tokio::sync::oneshot::Receiver<()>,
    pub outcome: tokio::sync::oneshot::Sender<BindCommit>,
    pub landed: tokio::sync::oneshot::Receiver<()>,
    pub observe: tokio::sync::oneshot::Sender<()>,
}

#[cfg(any(test, feature = "test-utils"))]
impl GrantTestHooks {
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

struct PendingGrant {
    resolution: Option<branch::BranchResolution>,
    settlement: PersistedSettlement,
}

#[derive(Default)]
struct ItemProgress {
    headers: Vec<String>,
    running: Vec<(usize, i64)>,
    finished: std::collections::BTreeSet<usize>,
    notes: std::collections::BTreeMap<usize, String>,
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

    pub fn handle(&self) -> String {
        let home = self.owner().and_then(|owner| owner.home);
        detached::batch_handle(home.as_deref(), self.ledger.number(), &self.request_id)
    }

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
            unfenced: std::sync::OnceLock::new(),
            pending_grant: std::sync::Mutex::new(None),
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
            #[cfg(any(test, feature = "test-utils"))]
            pending_steer_window: tokio::sync::watch::Sender::new(None),
            nested: std::sync::OnceLock::new(),
            inline_child: std::sync::OnceLock::new(),
            answered_detached: std::sync::atomic::AtomicBool::new(false),
            call_notes: std::sync::OnceLock::new(),
            next_runner_hold: std::sync::Mutex::new(None),
            #[cfg(any(test, feature = "test-utils"))]
            grant_hooks: GrantTestHooks::default(),
        })
    }

    pub fn hold_before_writing<'a>(
        &'a self,
        fleet: &cairn_fleet::Fleet,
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

    // WHY: a batch this runner's stop left running belongs to the next runner, which settles its
    // row with the result the machine resends; settling it with the stop's answer would leave that
    // resend no claim, so its results also stay unacknowledged.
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

    pub fn steer(&self, cause: &super::open_calls::SetAside) -> Result<(), &'static str> {
        self.admits_steer(cause)?;
        *self.steered_by.lock().unwrap_or_else(|p| p.into_inner()) = Some(cause.clone());
        self.steered.notify_one();
        Ok(())
    }

    pub fn steer_unless_set_aside(&self, cause: &super::open_calls::SetAside) {
        if self.admits_steer(cause).is_err() {
            return;
        }
        let mut steered_by = self.steered_by.lock().unwrap_or_else(|p| p.into_inner());
        if steered_by.is_none() {
            *steered_by = Some(cause.clone());
            self.steered.notify_one();
        }
    }

    fn admits_steer(&self, cause: &super::open_calls::SetAside) -> Result<(), &'static str> {
        if matches!(cause, super::open_calls::SetAside::Notice) {
            return Err(UNSTEERED_FOR_NOTICE);
        }
        if !self.steerable() && matches!(cause, super::open_calls::SetAside::Message(_)) {
            return Err(UNSTEERED_CAPPED_HOST_BATCH);
        }
        Ok(())
    }

    fn steerable(&self) -> bool {
        self.facts().may_park
    }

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

    pub fn commands_ended(&self) -> bool {
        self.publication
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
    }

    pub(crate) fn note_publishing(&self, observed: &cairn_fleet::runtime::ObservedPublication) {
        // WHY: the attempt stays pinned until its phase is recorded, so a retry cannot reset
        // between the identity check and this publication write.
        let attempt = self.attempt.lock().unwrap_or_else(|p| p.into_inner());
        if attempt
            .as_deref()
            .is_some_and(|attempt| attempt != observed.attempt_id)
        {
            return;
        }
        let mut publication = self.publication.lock().unwrap_or_else(|p| p.into_inner());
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

    fn published(&self) -> bool {
        matches!(
            *self.publication.lock().unwrap_or_else(|p| p.into_inner()),
            Some(detached::BatchProgress::AwaitingWriteChecks { .. })
        )
    }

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

    pub async fn check_wait_ended(&self) -> String {
        let mut ended = self.check_wait_ended.subscribe();
        let by = ended
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|by| by.clone());
        match by {
            Some(by) => by,
            None => std::future::pending().await,
        }
    }

    pub(crate) fn settling(&self) -> bool {
        self.settle_gate.load(std::sync::atomic::Ordering::SeqCst) == SETTLE_STARTED
    }

    pub fn set_cancelled_by(&self, by: &str) {
        let mut cancelled = self.cancelled_by.lock().unwrap_or_else(|p| p.into_inner());
        if cancelled.is_none() {
            *cancelled = Some(DurableCancel::now(by));
        }
    }

    pub fn cancelled(&self) -> Option<DurableCancel> {
        self.cancelled_by
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn cancelled_detail(&self) -> Option<String> {
        self.cancelled()
            .map(|cancel| cancel.detail(self.commits, self.never_placed().is_some()))
    }

    pub fn settled_verdict(&self) -> Option<String> {
        self.verdict
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn progress(&self, fleet: &cairn_fleet::Fleet) -> detached::BatchProgress {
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

    pub fn never_placed(&self) -> Option<String> {
        if self.was_claimed() {
            return None;
        }
        self.stopped_unplaced
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub async fn persist_snapshot(&self, db: &cairn_core_base::storage::LocalDb) {
        let attribution = self.snapshot_attribution.lock().unwrap().clone();
        if let Some(attribution) = attribution {
            if let Err(error) = detached::record_snapshot(db, &self.request_id, &attribution).await
            {
                log::warn!("could not persist batch snapshot attribution: {error}");
            }
        }
    }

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

    pub fn begin_placement(&self, waiting: String) {
        let mut stage = self.stage();
        stage.admitted = false;
        stage.waiting = Some(waiting);
    }

    pub(crate) fn unplaced_wait(&self) -> Option<String> {
        self.unplaced()
    }

    pub fn unplaced(&self) -> Option<String> {
        let stage = self.stage();
        (!stage.admitted).then(|| {
            stage
                .waiting
                .clone()
                .unwrap_or_else(|| "waiting to be placed".to_string())
        })
    }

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

    pub fn row_written(&self, db: std::sync::Arc<cairn_core_base::storage::LocalDb>) -> bool {
        let mut stage = self.stage();
        stage.row = Some(db);
        stage.admitted
    }

    pub fn recorded_db(&self) -> Option<std::sync::Arc<cairn_core_base::storage::LocalDb>> {
        self.stage().row.clone()
    }

    pub(crate) async fn bind_at_grant(
        &self,
        orch: &Orchestrator,
        request: &mut CellRequest,
    ) -> Result<(), cairn_fleet::host::GrantBindingError> {
        use cairn_fleet::host::GrantBindingError::{Permanent, Retry};
        // WHY: a second of the claiming machine's budget is left for durable cleanup, and both
        // fair queues share this deadline, pre-lock lookup included.
        let queue_deadline = tokio::time::Instant::now()
            + GRANT_BINDING_BUDGET.saturating_sub(std::time::Duration::from_secs(1));
        let remaining = || queue_deadline.saturating_duration_since(tokio::time::Instant::now());
        let _record = self.record_gate.lock().await;
        let mut persisted = self
            .persisted_for_record(&orch.fleet)
            .ok_or_else(|| Permanent("The batch has no settlement to bind.".into()))?;
        let facts = self.facts();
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
        // WHY: an earlier attempt's pin can still name another machine; the claim being bound decides.
        if let Some(executor_id) = orch.fleet.claimed_executor_of(&self.request_id) {
            persisted.placed_on = Some(PlacedOn {
                name: orch.fleet.executor_name_for_text(&executor_id),
                executor_id,
            });
        }
        // WHY: a batch can queue for hours, so the operator's entry is read again when a machine
        // takes it; an unsandboxed batch may start only on the machine it was decided for.
        if let Some(machine) = self.unfenced.get() {
            let granted = persisted
                .placed_on
                .as_ref()
                .map(|placed| &placed.executor_id);
            if granted != Some(&machine.executor_id)
                || crate::fleet::unfenced::current(orch, &machine.executor_id)
                    .await
                    .is_none()
            {
                return Err(Permanent(format!(
                    "{} may no longer run agents' commands without a sandbox; nothing ran. See {}.",
                    machine.name,
                    cairn_fleet::unfenced::SETTING
                )));
            }
            log::warn!(
                "run batch {} runs without a sandbox on {}: unfencedExecutors lists this machine ({})",
                self.request_id,
                machine.name,
                machine.gap
            );
            persisted.unfenced = Some(machine.clone());
        }
        persisted.grant = persisted
            .placed_on
            .as_ref()
            .map(|placed| super::GrantedAttempt {
                attempt_id: request.attempt_id.clone(),
                executor_id: placed.executor_id.clone(),
                base_commit: checkout.clone(),
            });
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
            if let Some(owner) = self.owner() {
                super::call_batches::announce(orch, &owner.job_id);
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

    pub(crate) fn record_claim(
        &self,
        reservation: &cairn_common::executor_protocol::ResourceReservation,
    ) {
        self.ledger.claimed(reservation);
    }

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

    // WHY: a dropped database COMMIT can still commit, so dispatch drains its bind after
    // withdrawing the machine and restores this ungranted row before retrying.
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

    pub fn holds_branch(&self) -> bool {
        durable_suspend::run_batch_holds_branch(self.commits, self.facts().host)
            && self.bound.get().is_some()
    }

    pub async fn persist_recorded_settlement(
        &self,
        fleet: &cairn_fleet::Fleet,
    ) -> Result<(), String> {
        // WHY: this precedes every placement, so an earlier attempt loses its upload authority
        // before another can be granted.
        if let Some(persisted) = self
            .persisted
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            persisted.grant = None;
        }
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
        // WHY: the rewrite replaced the whole settlement with a snapshot taken before it, and a
        // cancel in between found no settlement to patch.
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

    pub(super) fn persisted(&self) -> Option<PersistedSettlement> {
        self.persisted
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn persisted_for_record(&self, fleet: &cairn_fleet::Fleet) -> Option<PersistedSettlement> {
        let mut persisted = self.persisted()?;
        if persisted.placed_on.is_none() {
            persisted.placed_on = fleet
                .claimed_executor_of(&self.request_id)
                .map(|executor_id| PlacedOn {
                    name: fleet.executor_name_for_text(&executor_id),
                    executor_id,
                });
        }
        if persisted.late_cancel.is_none() {
            persisted.late_cancel = self.late_cancel_note();
        }
        if persisted.cancelled.is_none() {
            persisted.cancelled = self.cancelled();
        }
        Some(persisted)
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub async fn persist_cancel_notes_for_test(
        &self,
        db: &cairn_core_base::storage::LocalDb,
    ) -> Result<(), String> {
        self.persist_cancel_notes(db).await
    }

    // WHY: a cancel can arrive after a durable snapshot but before its insert, so the row is
    // re-read after insertion; later cancels can already patch it themselves.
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

    pub fn set_facts(&self, mut facts: BatchFacts) {
        if self.nested.get() == Some(&NestedAnswer::HandleAtOnce) {
            facts.background = Background::Now;
        }
        *self.facts.lock().unwrap_or_else(|p| p.into_inner()) = facts;
    }

    pub fn set_verdict(&self, verdict: String) {
        *self.verdict.lock().unwrap_or_else(|p| p.into_inner()) = Some(verdict);
    }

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

    pub fn stop(&self, orch: &Orchestrator) {
        self.stop_on(orch);
    }

    fn stop_on(&self, host: &dyn cairn_fleet::project_services::runs::BatchStopHost) {
        self.note_stopped(host);
        self.stop_placement.stop();
        host.cancel(&self.request_id);
    }
}

#[doc(hidden)]
pub const UNSTEERED_CAPPED_HOST_BATCH: &str = "its batch runs inside Cairn on the runner (decide, embed or REPL items), which are capped at the call's window, so it answers within that window";

#[doc(hidden)]
pub const UNSTEERED_FOR_NOTICE: &str = "a notice from Cairn never answers a run call early";

impl cairn_fleet::project_services::runs::BatchStop for BatchControl {
    fn stop(&self, host: &dyn cairn_fleet::project_services::runs::BatchStopHost) {
        self.interrupt(Interruption::Cancelled("the call ended".into()));
        self.stop_on(host);
    }
}
