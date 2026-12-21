//! Request-store claims own operator executions and their unacknowledged
//! results. A link disappearing is not evidence that an accepted command died.
//!
//! Every operator act is owned while the process that submitted it runs, a
//! `lands` act included: its runs wait out a closed link for the machine's own
//! outcome or its loss exactly as a raw act's do. Only raw acts are preloaded
//! across a runner restart. A `lands` act's runs belong to the loop that seals
//! and lands their deltas, which a restart ends, so its recovery reads the
//! landing (`recover_lands`) rather than a cell.
use super::*;
use cairn_common::requests::RequestKind;
use cairn_core_base::storage::RowExt;
use cairn_db::storage::requests as store;
use cairn_fleet::execution_lifetime::GrantRecord;
#[cfg(test)]
use cairn_fleet::execution_lifetime::{GrantMarker, GRANT_MARK_BUDGET, STOPPING_MARK_FENCE};

#[derive(Default)]
pub(super) struct OperatorAdoptions {
    acts: HashMap<String, OperatorClaim>,
    changed: Arc<tokio::sync::Notify>,
    lost_before_reload: HashMap<String, String>,
    /// Each submitted operator cell's grant-record policy, by cell identity,
    /// while the submission is in flight. Every `fenced_command` cell has one;
    /// placement refuses to send one that does not.
    grant_records: HashMap<RequestIdentity, GrantRecord>,
    /// While a rebuild waits to relaunch, a new operator act for this Mac's
    /// executor waits before it is placed, so it neither starts under a
    /// runner about to stop nor keeps the wait going ([`Fleet::set_relaunch_hold`]).
    relaunch_hold: bool,
    /// Acts for this Mac that passed the hold while it was released, by
    /// request attempt, with when (Unix ms): each counts as held until its
    /// submission ends, granted or not, so an act already queued for
    /// placement when the hold engages is waited for rather than missed.
    relaunch_admitted: HashMap<String, i64>,
    /// Holds each grant-record write until released, so a test can park it.
    #[cfg(test)]
    grant_mark_gate: Option<Arc<tokio::sync::Semaphore>>,
}

struct OperatorClaim {
    executor_id: String,
    awaiting_account: bool,
    live_account_generation: Option<u64>,
    timeout: TimeoutState,
    generation: Option<u64>,
    /// The cell attempt of the act's later run, once one was registered: the
    /// rerun with no sandbox, or a `lands` act's run on a moved tip. `None`
    /// reads as the rerun, which is all a reloaded claim can have.
    later: Option<String>,
    /// Whether the later run is the active cell.
    rerun: bool,
    first: Option<CellOutcome>,
    second: Option<CellOutcome>,
    gone: Option<String>,
    partial_output: PartialOutput,
    /// Whether `partial_output` is this process's relay of the active cell
    /// from its start. A claim reloaded after a restart has heard none of what
    /// ran before it, so its empty buffer is not "printed nothing".
    relayed_from_start: bool,
}

#[derive(PartialEq, Eq)]
enum TimeoutState {
    Available,
    Reserved,
    Committed,
}

pub(crate) struct OperatorTimeoutReservation<'a> {
    fleet: &'a Fleet,
    attempt_id: &'a str,
}

impl OperatorTimeoutReservation<'_> {
    pub(crate) fn commit(self) {
        let mut state = self.fleet.operator_adoptions.lock().unwrap();
        if let Some(claim) = state.acts.get_mut(self.attempt_id) {
            claim.timeout = TimeoutState::Committed;
        }
    }
}

impl Drop for OperatorTimeoutReservation<'_> {
    fn drop(&mut self) {
        let mut state = self.fleet.operator_adoptions.lock().unwrap();
        if let Some(claim) = state
            .acts
            .get_mut(self.attempt_id)
            .filter(|claim| claim.timeout == TimeoutState::Reserved)
        {
            claim.timeout = TimeoutState::Available;
            state.changed.notify_waiters();
        }
    }
}

/// How much of an act's live output the orchestrator keeps while it runs.
const PARTIAL_OUTPUT_HEAD_BYTES: usize = 64 * 1024;
const PARTIAL_OUTPUT_TAIL_BYTES: usize = 192 * 1024;

/// The output an act's machine has relayed so far: its first
/// [`PARTIAL_OUTPUT_HEAD_BYTES`] and its latest [`PARTIAL_OUTPUT_TAIL_BYTES`],
/// so a reader of a long run sees both how it began and where it is now.
#[derive(Default)]
struct PartialOutput {
    head: String,
    tail: String,
    omitted_bytes: u64,
}

fn floor_char_boundary(text: &str, mut at: usize) -> usize {
    at = at.min(text.len());
    while !text.is_char_boundary(at) {
        at -= 1;
    }
    at
}

impl PartialOutput {
    fn is_empty(&self) -> bool {
        self.head.is_empty()
    }

    fn clear(&mut self) {
        *self = Self::default();
    }

    fn push(&mut self, mut payload: &str) {
        if self.tail.is_empty() && self.omitted_bytes == 0 {
            let room = PARTIAL_OUTPUT_HEAD_BYTES.saturating_sub(self.head.len());
            let end = floor_char_boundary(payload, room);
            self.head.push_str(&payload[..end]);
            payload = &payload[end..];
        }
        self.tail.push_str(payload);
        if self.tail.len() > PARTIAL_OUTPUT_TAIL_BYTES {
            let mut cut = self.tail.len() - PARTIAL_OUTPUT_TAIL_BYTES;
            while !self.tail.is_char_boundary(cut) {
                cut += 1;
            }
            self.omitted_bytes += cut as u64;
            self.tail.drain(..cut);
        }
    }

    fn text(&self) -> String {
        if self.omitted_bytes == 0 {
            return format!("{}{}", self.head, self.tail);
        }
        let head = if self.head.ends_with('\n') { "" } else { "\n" };
        format!(
            "{}{head}[... {} bytes omitted ...]\n{}",
            self.head, self.omitted_bytes, self.tail
        )
    }
}

/// Where an operator act's active cell stands while its request is open, as
/// the request page, its list row and the not-started notice word it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OperatorActStanding {
    /// No machine has taken it. `wait` is placement's account of the wait
    /// (the batch page's sentence); `None` while it is still being prepared
    /// for placement.
    Waiting {
        since_ms: Option<u64>,
        wait: Option<String>,
    },
    /// `on` claimed it and is preparing it; no command has started. A command
    /// held back to run alone waits here.
    Preparing {
        on: String,
        phase: cairn_common::executor_protocol::PreparationPhase,
        detail: Option<String>,
        since_ms: u64,
    },
    /// `on` claimed it and has not yet reported preparing or running it.
    Claimed {
        on: String,
    },
    /// `on` reports its command executing, since it started.
    Running {
        on: String,
        since_ms: u64,
    },
    AwaitingAccount,
    Gone,
    Completed,
}

/// `23:57Z (1h 5m)`: a moment and how long ago it was.
fn moment(ms: u64, now_ms: u64) -> String {
    let clock = chrono::DateTime::from_timestamp_millis(ms as i64)
        .map(|at| at.format("%H:%MZ").to_string())
        .unwrap_or_else(|| "an unknown time".into());
    format!(
        "{clock} ({})",
        cairn_core_base::duration::human_duration(now_ms.saturating_sub(ms))
    )
}

impl OperatorActStanding {
    pub fn state(&self) -> &'static str {
        match self {
            Self::Waiting { .. } => "waiting",
            Self::Preparing { .. } => "preparing",
            Self::Claimed { .. } => "claimed",
            Self::Running { .. } => "running",
            Self::AwaitingAccount => "awaiting_executor_account",
            Self::Gone => "gone",
            Self::Completed => "completed",
        }
    }

    /// Whether its command has certainly not started: no machine has it, or
    /// the one that has it is still preparing it (or holding it to run alone).
    pub fn not_started(&self) -> bool {
        matches!(self, Self::Waiting { .. } | Self::Preparing { .. })
    }

    /// Why its command has not started, as a clause, when it has not:
    /// placement's account of the wait, or what its machine is doing first.
    pub fn not_started_account(&self, now_ms: u64) -> Option<String> {
        match self {
            Self::Waiting {
                wait: Some(wait), ..
            } => Some(format!("no machine has taken it: it is {wait}")),
            Self::Waiting { wait: None, .. } => Some("it is being prepared for placement".into()),
            Self::Preparing {
                on,
                phase,
                detail,
                since_ms,
            } => Some(format!(
                "`{on}` is preparing it ({}{}, since {}); the command has not started",
                phase.describe(),
                detail
                    .as_deref()
                    .map(|d| format!(": {d}"))
                    .unwrap_or_default(),
                moment(*since_ms, now_ms),
            )),
            _ => None,
        }
    }

    /// The page's `Execution:` sentence.
    pub fn sentence(&self, now_ms: u64) -> String {
        const KEEP: &str = "Do not resubmit it.";
        if let Some(account) = self.not_started_account(now_ms) {
            return format!("not started; {account}. {KEEP}");
        }
        match self {
            Self::Waiting { .. } | Self::Preparing { .. } => unreachable!("answered above"),
            Self::Claimed { on } => format!(
                "`{on}` has taken it and has not yet reported preparing or running it. {KEEP}"
            ),
            Self::Running { on, since_ms } => {
                format!("running on `{on}` since {}. {KEEP}", moment(*since_ms, now_ms))
            }
            Self::AwaitingAccount => "awaiting the executor's account; the command may still be running. Do not resubmit it.".into(),
            Self::Completed => "the executor returned a result; saving the request report.".into(),
            Self::Gone => "the executor reported the cell gone; saving the inconclusive report.".into(),
        }
    }

    /// The list row's short form.
    pub fn summary(&self, now_ms: u64) -> String {
        match self {
            Self::Waiting {
                since_ms: Some(since),
                ..
            } => {
                format!("waiting for a machine since {}", moment(*since, now_ms))
            }
            Self::Waiting { since_ms: None, .. } => "waiting for a machine".into(),
            Self::Preparing { on, phase, .. } => {
                format!("preparing on {on} ({})", phase.describe())
            }
            Self::Claimed { on } => format!("taken by {on}, not yet reported running"),
            Self::Running { on, since_ms } => {
                format!("running on {on} since {}", moment(*since_ms, now_ms))
            }
            Self::AwaitingAccount => "awaiting the executor's account".into(),
            Self::Completed => "saving the result".into(),
            Self::Gone => "cell gone; saving the inconclusive report".into(),
        }
    }

    fn since_ms(&self) -> Option<u64> {
        match self {
            Self::Waiting { since_ms, .. } => *since_ms,
            Self::Preparing { since_ms, .. } | Self::Running { since_ms, .. } => Some(*since_ms),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum OperatorActRecovery {
    Pending,
    Finished {
        first: Option<Box<CellOutcome>>,
        rerun: Option<Box<CellOutcome>>,
    },
    Gone {
        detail: String,
        output: String,
    },
    RunnerStopping,
}

fn request_id(attempt: &str) -> String {
    format!("fenced_command:{attempt}")
}

impl OperatorClaim {
    /// The attempt's first cell and its later one.
    fn cells(&self, attempt: &str) -> [RequestIdentity; 2] {
        let later = self
            .later
            .clone()
            .unwrap_or_else(|| format!("{attempt}-unsandboxed"));
        [
            (request_id(attempt), attempt.into()),
            (request_id(attempt), later),
        ]
    }
}

impl OperatorAdoptions {
    fn claim_for(&self, key: &RequestIdentity) -> Option<&OperatorClaim> {
        let attempt = key.0.strip_prefix("fenced_command:")?;
        let claim = self.acts.get(attempt)?;
        claim.cells(attempt).contains(key).then_some(claim)
    }

    fn register(&mut self, attempt: &str, executor_id: &str, reloaded: bool) -> &mut OperatorClaim {
        let gone = reloaded
            .then(|| self.lost_before_reload.get(executor_id).cloned())
            .flatten();
        self.acts
            .entry(attempt.into())
            .or_insert_with(|| OperatorClaim {
                executor_id: executor_id.into(),
                awaiting_account: reloaded && gone.is_none(),
                generation: None,
                live_account_generation: None,
                timeout: TimeoutState::Available,
                later: None,
                rerun: false,
                first: None,
                second: None,
                gone,
                partial_output: PartialOutput::default(),
                relayed_from_start: !reloaded,
            })
    }
}

impl Fleet {
    pub(crate) fn note_operator_grant_record(&self, key: &RequestIdentity, record: GrantRecord) {
        self.operator_adoptions
            .lock()
            .unwrap()
            .grant_records
            .insert(key.clone(), record);
    }

    pub(crate) fn forget_operator_grant_record(&self, key: &RequestIdentity) {
        self.operator_adoptions
            .lock()
            .unwrap()
            .grant_records
            .remove(key);
    }

    pub(super) fn operator_grant_record(&self, key: &RequestIdentity) -> Option<GrantRecord> {
        self.operator_adoptions
            .lock()
            .unwrap()
            .grant_records
            .get(key)
            .cloned()
    }

    #[cfg(test)]
    pub(super) fn grant_mark_gate(&self) -> Option<Arc<tokio::sync::Semaphore>> {
        self.operator_adoptions
            .lock()
            .unwrap()
            .grant_mark_gate
            .clone()
    }

    #[cfg(not(test))]
    pub(super) fn grant_mark_gate(&self) -> Option<Arc<tokio::sync::Semaphore>> {
        None
    }

    /// Park every later grant-record write until the returned semaphore is
    /// given a permit.
    #[cfg(test)]
    pub(crate) fn hold_grant_marks_for_test(&self) -> Arc<tokio::sync::Semaphore> {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        self.operator_adoptions.lock().unwrap().grant_mark_gate = Some(gate.clone());
        gate
    }

    pub(super) fn owns_operator_act(&self, key: &RequestIdentity) -> bool {
        self.operator_adoptions
            .lock()
            .unwrap()
            .claim_for(key)
            .is_some()
    }

    pub(super) fn operator_act_executor(&self, key: &RequestIdentity) -> Option<String> {
        self.operator_adoptions
            .lock()
            .unwrap()
            .claim_for(key)
            .map(|c| c.executor_id.clone())
    }

    /// Own the act's cell from before its grant, so a fallback the runner
    /// raises once the grant crossed is answered by the machine
    /// ([`Self::await_operator_act_cell`]). A cell other than the attempt's
    /// first becomes the later run; a `lands` act registers each run on a
    /// moved tip in turn, and the one it replaces was already read, so its
    /// held result is acknowledged here.
    pub(crate) fn register_operator_act(
        &self,
        act: &crate::operator_requests::fenced_command::OperatorAct,
    ) {
        let Some(attempt) = act.cell_request_id().strip_prefix("fenced_command:") else {
            return;
        };
        let cell = act.cell_attempt_id();
        let superseded = {
            let mut state = self.operator_adoptions.lock().unwrap();
            let claim = state.register(attempt, &act.act().executor_id, false);
            if cell == attempt || claim.later.as_deref() == Some(cell) {
                return;
            }
            let superseded = claim
                .second
                .take()
                .map(|_| (claim.executor_id.clone(), claim.cells(attempt)[1].clone()));
            claim.later = Some(cell.into());
            claim.rerun = true;
            claim.generation = None;
            claim.live_account_generation = None;
            claim.partial_output.clear();
            claim.relayed_from_start = true;
            superseded
        };
        if let Some((executor_id, key)) = superseded {
            self.send_result_ack(&executor_id, &key.0, &key.1);
        }
    }

    pub(crate) fn operator_act_granted(&self, key: &RequestIdentity, generation: u64) {
        let Some(attempt) = key.0.strip_prefix("fenced_command:") else {
            return;
        };
        if let Some(claim) = self
            .operator_adoptions
            .lock()
            .unwrap()
            .acts
            .get_mut(attempt)
        {
            claim.generation = Some(generation);
        }
    }

    /// Capture before queue settlement: delivery into a live waiter is not the
    /// durable request report and must not acknowledge the executor's only copy.
    pub(super) fn hold_operator_act_result(
        &self,
        key: &RequestIdentity,
        executor_id: &str,
        outcome: &CellOutcome,
    ) -> bool {
        let mut state = self.operator_adoptions.lock().unwrap();
        if state
            .claim_for(key)
            .is_none_or(|c| c.executor_id != executor_id)
        {
            return false;
        }
        let attempt = key.0.strip_prefix("fenced_command:").unwrap();
        let claim = state.acts.get_mut(attempt).unwrap();
        if key.1 == attempt {
            claim.first = Some(outcome.clone());
        } else {
            if !claim.rerun {
                claim.live_account_generation = None;
            }
            claim.rerun = true;
            claim.second = Some(outcome.clone());
        }
        if !claim.rerun || claim.second.is_some() {
            claim.gone = None;
        }
        state.changed.notify_waiters();
        true
    }

    /// Only scrubbed text from a context this process holds enters this buffer.
    /// It is best effort, not a durable or complete executor output spool.
    pub(super) fn note_operator_output(&self, stream_id: &str, payload: &str) {
        let Some(attempt) = stream_id
            .strip_prefix("fenced_command:")
            .and_then(|id| id.strip_suffix(":item-0"))
        else {
            return;
        };
        let mut state = self.operator_adoptions.lock().unwrap();
        let Some(claim) = state.acts.get_mut(attempt) else {
            return;
        };
        claim.partial_output.push(payload);
    }

    /// What the act's active cell has printed so far, as relayed to this
    /// process: its head and latest tail past the buffer's bound. `None` when
    /// this process holds no claim for it, and when its claim was reloaded
    /// after a restart and has relayed nothing since, whose empty buffer says
    /// nothing about what the command printed.
    pub fn operator_act_output(&self, attempt_id: &str) -> Option<String> {
        let state = self.operator_adoptions.lock().unwrap();
        let claim = state.acts.get(attempt_id)?;
        (claim.relayed_from_start || !claim.partial_output.is_empty())
            .then(|| claim.partial_output.text())
    }

    /// Never submits. Absence of a current link leaves the claim pending.
    pub(crate) fn operator_act_recovery(
        &self,
        attempt_id: &str,
        executor_id: &str,
    ) -> OperatorActRecovery {
        let state = self.operator_adoptions.lock().unwrap();
        let Some(claim) = state.acts.get(attempt_id) else {
            return OperatorActRecovery::Pending;
        };
        if claim.executor_id != executor_id {
            return OperatorActRecovery::Pending;
        }
        if self.runner_stop.at().is_some() {
            return OperatorActRecovery::RunnerStopping;
        }
        if claim.awaiting_account {
            return OperatorActRecovery::Pending;
        }
        if let Some(detail) = &claim.gone {
            return OperatorActRecovery::Gone {
                detail: detail.clone(),
                output: if !claim.partial_output.is_empty() {
                    claim.partial_output.text()
                } else {
                    claim.first.as_ref().and_then(|outcome| match outcome {
                        CellOutcome::Completed { output, .. } => Some(if claim.rerun {
                            format!("[retained output from the first run; rerun output unavailable]\n{output}")
                        } else {
                            output.clone()
                        }),
                        _ => None,
                    }).unwrap_or_default()
                },
            };
        }
        match (&claim.first, &claim.second, claim.rerun) {
            (first, Some(second), _) => OperatorActRecovery::Finished {
                first: first.clone().map(Box::new),
                rerun: Some(Box::new(second.clone())),
            },
            (Some(first), None, false) => OperatorActRecovery::Finished {
                first: Some(Box::new(first.clone())),
                rerun: None,
            },
            _ => OperatorActRecovery::Pending,
        }
    }

    pub(super) fn record_ungranted_operator_outcome(
        &self,
        key: &RequestIdentity,
        outcome: &CellOutcome,
    ) {
        let ungranted = self
            .operator_adoptions
            .lock()
            .unwrap()
            .claim_for(key)
            .is_some_and(|claim| {
                claim.generation.is_none() && !claim.awaiting_account && claim.gone.is_none()
            });
        if ungranted && self.runner_stop.at().is_none() {
            if let Some(executor_id) = self.operator_act_executor(key) {
                self.hold_operator_act_result(key, &executor_id, outcome);
            }
        }
    }

    /// A live queue may stop waiting when a link closes. The request claim
    /// remains the owner; wait for an actual result, positive loss, or shutdown.
    pub(crate) async fn await_operator_act_cell(
        &self,
        key: &RequestIdentity,
        fallback: CellOutcome,
    ) -> CellOutcome {
        let changed = self.operator_adoptions.lock().unwrap().changed.clone();
        loop {
            let notified = changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let state = self.operator_adoptions.lock().unwrap();
                let Some(claim) = state.claim_for(key) else {
                    return fallback;
                };
                let attempt = key.0.strip_prefix("fenced_command:").unwrap();
                let outcome = if key.1 == attempt {
                    &claim.first
                } else {
                    &claim.second
                };
                if let Some(outcome) = outcome {
                    return outcome.clone();
                }
                if let Some(detail) = &claim.gone {
                    return CellOutcome::FailedAfterExecution {
                        request_id: key.0.clone(),
                        attempt_id: key.1.clone(),
                        diagnostic: detail.clone(),
                    };
                }
                // No grant crossed the boundary; preparation/admission can fail
                // definitively without any executor outcome.
                if claim.generation.is_none() {
                    return fallback;
                }
            }
            tokio::select! {
                biased;
                at = self.runner_stop.stopped() => return self.stopped_outcome(at, key, None),
                () = &mut notified => {}
            }
        }
    }

    /// Engage or release the relaunch hold. Released, every act waiting on it
    /// goes on to placement. Only the macOS rebuild consumer relaunches this
    /// runner, so the hold is engaged and its held acts read there alone.
    #[cfg(any(target_os = "macos", test))]
    pub(crate) fn set_relaunch_hold(&self, held: bool) {
        let mut state = self.operator_adoptions.lock().unwrap();
        if state.relaunch_hold != held {
            state.relaunch_hold = held;
            state.changed.notify_waiters();
        }
    }

    #[cfg(all(test, target_os = "macos"))]
    pub(crate) fn relaunch_hold_for_test(&self) -> bool {
        self.operator_adoptions.lock().unwrap().relaunch_hold
    }

    /// Wait while the relaunch hold stands for an act bound for this Mac's
    /// executor, then admit it. The admission is taken under the same lock
    /// the hold is set under, and counts the act as held until it drops at
    /// the end of its submission, so a rebuild sees every act that passed
    /// before the hold engaged, placed yet or not.
    ///
    /// Acts on other machines never wait: a rebuild stops only this one.
    /// Neither does a later cell of an attempt already sent (a rerun with no
    /// sandbox, a `lands` run on a moved tip): the attempt's grant already
    /// holds the relaunch, and parking its next cell would wait on itself.
    /// `Err` is the runner stopping first: the act is withdrawn before any
    /// grant, so a restart carries its acceptance (tenet 1512).
    pub(super) async fn await_relaunch_hold(
        &self,
        executor_id: &str,
        grant: &GrantRecord,
        key: &RequestIdentity,
    ) -> Result<Option<RelaunchAdmission>, Box<CellOutcome>> {
        let GrantRecord::RecordBeforeSend(marker) = grant else {
            return Ok(None);
        };
        if executor_id != COLOCATED_EXECUTOR_ID {
            return Ok(None);
        }
        let changed = self.operator_adoptions.lock().unwrap().changed.clone();
        loop {
            let notified = changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.operator_adoptions.lock().unwrap();
                if !state.relaunch_hold {
                    state
                        .relaunch_admitted
                        .insert(marker.attempt_id.clone(), unix_time_ms() as i64);
                    return Ok(Some(RelaunchAdmission {
                        state: self.operator_adoptions.clone(),
                        attempt: marker.attempt_id.clone(),
                    }));
                }
            }
            tokio::select! {
                biased;
                at = self.runner_stop.stopped() => return Err(Box::new(self.stopped_outcome(at, key, None))),
                () = &mut notified => {}
            }
        }
    }

    /// What a waiting relaunch holds for: every act for this Mac sent to it
    /// and unsettled, and every act admitted past the hold and not yet
    /// finished. The admissions are read first: one that finishes before the
    /// store read is either granted there or never ran.
    #[cfg(any(target_os = "macos", test))]
    pub(crate) async fn relaunch_held_acts(
        &self,
        db: &cairn_core_base::storage::LocalDb,
    ) -> Result<Vec<RelaunchHeldAct>, String> {
        self.relaunch_held_acts_on(db, COLOCATED_EXECUTOR_ID).await
    }

    /// [`Fleet::relaunch_held_acts`] for the acts accepted for `executor_id`.
    #[cfg(any(target_os = "macos", test))]
    pub(crate) async fn relaunch_held_acts_on(
        &self,
        db: &cairn_core_base::storage::LocalDb,
        executor_id: &str,
    ) -> Result<Vec<RelaunchHeldAct>, String> {
        let admitted = self
            .operator_adoptions
            .lock()
            .unwrap()
            .relaunch_admitted
            .clone();
        let unsettled = store::unsettled_operator_acts_on(db, executor_id)
            .await
            .map_err(|error| error.to_string())?;
        Ok(relaunch_held_acts(&unsettled, &admitted))
    }

    /// Only the consumer calls this, after its request report commits.
    pub(crate) fn finish_operator_act(&self, attempt_id: &str) {
        let claim = self
            .operator_adoptions
            .lock()
            .unwrap()
            .acts
            .remove(attempt_id);
        if let Some(claim) = claim {
            for (key, received) in claim
                .cells(attempt_id)
                .into_iter()
                .zip([claim.first.is_some(), claim.second.is_some()])
            {
                if received {
                    self.send_result_ack(&claim.executor_id, &key.0, &key.1);
                }
            }
        }
    }

    fn live_account_until_ms(
        claim: &OperatorClaim,
        connections: &ConnectionsGuard<'_>,
    ) -> Option<u64> {
        if claim.awaiting_account || claim.gone.is_some() {
            return None;
        }
        let generation = claim.generation?;
        if claim.live_account_generation != Some(generation) {
            return None;
        }
        let entry = connections
            .get(&claim.executor_id)
            .filter(|entry| entry.generation == generation)?;
        let now = unix_time_ms();
        matches!(
            cairn_fleet::connection::judge_link(entry, now, EXECUTOR_PROGRESS_FRESHNESS_MS),
            link_clock::LinkJudgement::Fresh
        )
        .then(|| now.saturating_add(EXECUTOR_PROGRESS_FRESHNESS_MS))
    }

    pub(crate) fn operator_act_live_until_ms(&self, attempt_id: &str) -> Option<u64> {
        let connections = self.lock_connections();
        let state = self.operator_adoptions.lock().unwrap();
        Self::live_account_until_ms(state.acts.get(attempt_id)?, &connections)
    }

    pub(crate) fn reserve_operator_timeout<'a>(
        &'a self,
        attempt_id: &'a str,
        executor_id: &str,
    ) -> Option<OperatorTimeoutReservation<'a>> {
        // WHY: Take the connection guard first so the claim decision sees the
        // current link, ordered account, and retained results together.
        let connections = self.lock_connections();
        let mut state = self.operator_adoptions.lock().unwrap();
        let claim = state.acts.get_mut(attempt_id)?;
        if claim.executor_id != executor_id
            || claim.timeout != TimeoutState::Available
            || self.runner_stop.at().is_some()
            || claim.gone.is_some()
            || claim.first.is_some()
            || claim.second.is_some()
            || Self::live_account_until_ms(claim, &connections).is_some()
        {
            return None;
        }
        claim.timeout = TimeoutState::Reserved;
        Some(OperatorTimeoutReservation {
            fleet: self,
            attempt_id,
        })
    }

    pub(super) fn operator_act_request_ids(&self, executor_id: &str) -> Vec<String> {
        self.operator_adoptions
            .lock()
            .unwrap()
            .acts
            .iter()
            .filter(|(_, claim)| claim.executor_id == executor_id)
            .map(|(attempt, _)| request_id(attempt))
            .collect()
    }

    /// Where the act's active cell stands, with its machine's id and the
    /// cell's identity. While it is unsettled the queue and the claiming
    /// machine's snapshot answer ([`Fleet::cell_standing`]), the same account
    /// a detached batch's page reads. A claim the queue no longer holds (one
    /// reloaded after a restart) is read from its machine's snapshot at the
    /// claim's own generation, by its exact cell; a grant alone is never read
    /// as a start.
    pub fn operator_act_standing(
        &self,
        attempt_id: &str,
    ) -> Option<(OperatorActStanding, String, RequestIdentity)> {
        let (executor_id, cell, settled, generation) = {
            let state = self.operator_adoptions.lock().unwrap();
            let claim = state.acts.get(attempt_id)?;
            let cell = claim.cells(attempt_id)[usize::from(claim.rerun)].clone();
            let settled = if claim.awaiting_account {
                Some(OperatorActStanding::AwaitingAccount)
            } else if claim.gone.is_some() {
                Some(OperatorActStanding::Gone)
            } else if claim.first.is_some() && (!claim.rerun || claim.second.is_some()) {
                Some(OperatorActStanding::Completed)
            } else {
                None
            };
            (claim.executor_id.clone(), cell, settled, claim.generation)
        };
        let standing = settled.unwrap_or_else(|| {
            match self.cell_standing(&cell.0).or_else(|| {
                generation
                    .and_then(|generation| self.snapshot_standing(&executor_id, generation, &cell))
            }) {
                Some(CellStanding::Unplaced { since_ms, wait }) => OperatorActStanding::Waiting {
                    since_ms: Some(since_ms),
                    wait: Some(wait),
                },
                Some(CellStanding::Preparing { on, preparation }) => {
                    OperatorActStanding::Preparing {
                        on,
                        phase: preparation.phase,
                        detail: preparation.detail,
                        since_ms: preparation.preparing_since_unix_ms,
                    }
                }
                Some(CellStanding::Placed {
                    on,
                    started_at_ms: Some(since),
                }) => OperatorActStanding::Running {
                    on,
                    since_ms: since,
                },
                Some(CellStanding::Placed {
                    on,
                    started_at_ms: None,
                }) => OperatorActStanding::Claimed { on },
                // A grant crossed and its machine's snapshot says neither
                // preparing nor executing: it holds the cell, nothing more is known.
                None if generation.is_some() => OperatorActStanding::Claimed {
                    on: self.executor_name_for_text(&executor_id),
                },
                None => OperatorActStanding::Waiting {
                    since_ms: None,
                    wait: None,
                },
            }
        });
        Some((standing, executor_id, cell))
    }

    /// Public request-resource projection, without exposing transport outcomes.
    pub fn operator_act_state(&self, attempt_id: &str) -> Option<serde_json::Value> {
        let (standing, executor_id, cell) = self.operator_act_standing(attempt_id)?;
        let now = unix_time_ms();
        let (wait, phase) = match &standing {
            OperatorActStanding::Waiting { wait, .. } => (wait.clone(), None),
            OperatorActStanding::Preparing { phase, .. } => (None, Some(phase.describe())),
            _ => (None, None),
        };
        Some(serde_json::json!({
            "state": standing.state(),
            "executor_id": executor_id,
            "executor": self.executor_name_for_text(&executor_id),
            "cell_request_id": cell.0,
            "cell_attempt_id": cell.1,
            "since_ms": standing.since_ms(),
            "wait": wait,
            "phase": phase,
            "sentence": standing.sentence(now),
            "summary": standing.summary(now),
        }))
    }

    pub(super) fn account_operator_acts(
        &self,
        executor_id: &str,
        generation: u64,
        first: bool,
        listed: &HashSet<RequestIdentity>,
        completions: &[cairn_common::executor_protocol::CellCompletion],
        is_live: impl Fn(&RequestIdentity) -> bool,
    ) {
        let completed: HashSet<_> = completions
            .iter()
            .map(|completion| (completion.request_id.clone(), completion.attempt_id.clone()))
            .collect();
        let mut state = self.operator_adoptions.lock().unwrap();
        state.changed.notify_waiters();
        for (attempt, claim) in &mut state.acts {
            if claim.executor_id != executor_id {
                continue;
            }
            let keys = claim.cells(attempt);
            let rerun_seen = listed.contains(&keys[1])
                || completed.contains(&keys[1])
                || is_live(&keys[1])
                || claim.second.is_some();
            claim.rerun |= rerun_seen;
            let active = &keys[usize::from(claim.rerun)];
            let live = is_live(active);
            claim.live_account_generation = live.then_some(generation);
            let completion = completions.iter().find(|completion| {
                completion.request_id == active.0 && completion.attempt_id == active.1
            });
            if claim.partial_output.is_empty() {
                if let Some(output) =
                    completion.and_then(|completion| completion.failure_output_tail.as_ref())
                {
                    claim.partial_output.push(output);
                }
            }
            let received = if claim.rerun {
                claim.second.is_some()
            } else {
                claim.first.is_some()
            };
            let authoritative = claim.awaiting_account
                || (first && claim.generation.is_some_and(|g| generation > g));
            if authoritative {
                claim.awaiting_account = false;
                claim.generation = Some(generation);
                if !received && !listed.contains(active) && !live {
                    claim.gone = Some(match completion {
                        Some(_) => format!(
                            "executor {executor_id}'s ordered account at generation {generation} reports request {} attempt {} completed, but it resent no retained outcome",
                            active.0, active.1
                        ),
                        None => format!(
                            "executor {executor_id}'s ordered account at generation {generation} omits request {} attempt {}; no retained result was received",
                            active.0, active.1
                        ),
                    });
                }
            }
        }
    }

    pub(crate) fn operator_machine_lost(&self, executor_id: &str, evidence: &str) {
        let mut state = self.operator_adoptions.lock().unwrap();
        state.changed.notify_waiters();
        state
            .lost_before_reload
            .insert(executor_id.into(), evidence.into());
        for claim in state.acts.values_mut() {
            if claim.executor_id == executor_id {
                if claim.generation.is_none() && !claim.awaiting_account {
                    // This process has not granted it. Preparation/admission
                    // will return positive pre-effect failure to its waiter.
                    continue;
                }
                claim.awaiting_account = false;
                if if claim.rerun {
                    claim.second.is_none()
                } else {
                    claim.first.is_none()
                } {
                    claim.gone = Some(evidence.into());
                }
            }
        }
    }

    pub(super) fn operator_witnessed_absence(&self, executor_id: &str, key: &RequestIdentity) {
        let Some(attempt) = key.0.strip_prefix("fenced_command:") else {
            return;
        };
        let mut state = self.operator_adoptions.lock().unwrap();
        state.changed.notify_waiters();
        let Some(claim) = state.acts.get_mut(attempt) else {
            return;
        };
        if claim.executor_id == executor_id
            && claim.cells(attempt).contains(key)
            && (if key.1 == attempt {
                claim.first.is_none()
            } else {
                claim.second.is_none()
            })
        {
            claim.gone = Some(format!(
                "executor {executor_id}'s ordered report no longer lists witnessed request {} attempt {}",
                key.0, key.1
            ));
            claim.awaiting_account = false;
        }
    }
}

/// One operator act this Mac's executor is running: what a rebuild's
/// relaunch waits for.
#[cfg(any(target_os = "macos", test))]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RelaunchHeldAct {
    /// The request's `cairn://requests/N`.
    pub request: String,
    pub attempt: String,
    /// When its act was sent to the machine.
    pub started_at_unix_ms: i64,
    /// Its start plus its own timeout: no wait for it lasts longer.
    pub deadline_unix_ms: i64,
}

/// An act's admission past the relaunch hold; dropping it ends the act's
/// count against a waiting relaunch.
pub(crate) struct RelaunchAdmission {
    state: Arc<Mutex<OperatorAdoptions>>,
    attempt: String,
}

impl Drop for RelaunchAdmission {
    fn drop(&mut self) {
        self.state
            .lock()
            .unwrap()
            .relaunch_admitted
            .remove(&self.attempt);
    }
}

/// The acts a relaunch waits for, from the unsettled acts for this Mac and
/// the admissions past the hold. A sent act counts from its grant until its
/// own timeout. One admitted and not yet sent counts from its admission, and
/// may still wait out a placement as long as any batch's before its timeout.
/// One neither sent nor admitted is parked behind the hold, or carried, and
/// cannot start before the runner stops.
#[cfg(any(target_os = "macos", test))]
pub(crate) fn relaunch_held_acts(
    unsettled: &[store::UnsettledFencedAct],
    admitted: &HashMap<String, i64>,
) -> Vec<RelaunchHeldAct> {
    unsettled
        .iter()
        .filter_map(|act| {
            let (started, placement) = match (act.granted_at, admitted.get(&act.attempt_id)) {
                (Some(granted), _) => (granted, 0),
                (None, Some(at)) => (
                    *at,
                    i64::from(cairn_common::run_contract::RUN_BATCH_CEILING_MS),
                ),
                (None, None) => return None,
            };
            Some(RelaunchHeldAct {
                request: act.request_uri.clone(),
                attempt: act.attempt_id.clone(),
                started_at_unix_ms: started,
                deadline_unix_ms: started
                    .saturating_add(placement)
                    .saturating_add(act.timeout_ms),
            })
        })
        .collect()
}

/// Attach must finish this before opening Ready/result ingestion. Failure is
/// not an empty registry: retry while the existing boot gate stays closed.
pub(super) async fn preload(
    state: &Arc<Mutex<OperatorAdoptions>>,
    db: &Arc<cairn_core_base::storage::LocalDb>,
) {
    loop {
        let loaded = async {
            let attempts = store::unresolved_claims(db, RequestKind::FencedCommand).await?;
            let mut granted = HashSet::new();
            for attempt in &attempts {
                if store::attempt_granted(db, &attempt.acceptance.attempt_id).await? {
                    granted.insert(attempt.acceptance.attempt_id.clone());
                }
            }
            let revoked = db.query_all(
                "SELECT enrolled_endpoint_id FROM executor_enrollments WHERE device_kind='executor' AND revoked_at IS NOT NULL",
                (), |row| row.text(0),
            ).await?;
            Ok::<_, cairn_core_base::storage::DbError>((attempts, granted, revoked))
        }.await;
        match loaded {
            Ok((attempts, granted, revoked)) => {
                let mut state = state.lock().unwrap();
                for executor in revoked {
                    state.lost_before_reload.insert(executor, "this executor's enrollment was durably revoked; it can no longer report the command".into());
                }
                for attempt in attempts {
                    let Some(accepted) = &attempt.acceptance.fenced_command else {
                        continue;
                    };
                    // A `lands` act's recovery reads its landing, not a cell
                    // (see the module doc).
                    if accepted
                        .act
                        .declaration
                        .as_ref()
                        .is_some_and(|d| d.lands.is_some())
                    {
                        continue;
                    }
                    // No machine holds an attempt never sent: there is no
                    // account to wait for, only a carry to evaluate.
                    if !granted.contains(&attempt.acceptance.attempt_id) {
                        continue;
                    }
                    state.register(
                        &attempt.acceptance.attempt_id,
                        &accepted.act.executor_id,
                        true,
                    );
                }
                return;
            }
            Err(error) => {
                log::error!(
                    "operator-act adoption preload failed; keeping restart gate closed: {error}"
                );
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn identities(attempt: &str) -> [RequestIdentity; 2] {
        [
            (request_id(attempt), attempt.into()),
            (request_id(attempt), format!("{attempt}-unsandboxed")),
        ]
    }

    fn fleet(reloaded: bool) -> Fleet {
        let fleet = Fleet::default();
        fleet
            .operator_adoptions
            .lock()
            .unwrap()
            .register("attempt", "executor", reloaded);
        fleet
    }

    /// cairn/9125: while a rebuild waits to relaunch, a new act for this
    /// Mac's executor waits before placement, an act for another machine
    /// does not, releasing the hold lets the waiter go, and a runner stop
    /// during the hold withdraws it before any grant.
    ///
    /// An act admitted before the hold engaged stays counted, sent or not,
    /// until its submission ends; a later cell of an attempt already sent is
    /// never parked, since the attempt's own grant is what the wait counts.
    #[tokio::test]
    async fn the_relaunch_hold_parks_only_new_acts_for_this_mac() {
        let fleet = Fleet::default();
        let key = (request_id("held"), "held".to_string());
        let first = GrantRecord::RecordBeforeSend(GrantMarker {
            attempt_id: "held".into(),
            claim_id: "claim".into(),
        });
        let admitted = fleet
            .await_relaunch_hold(COLOCATED_EXECUTOR_ID, &first, &key)
            .await
            .unwrap()
            .expect("an act for this Mac is admitted");
        fleet.set_relaunch_hold(true);
        assert!(fleet
            .operator_adoptions
            .lock()
            .unwrap()
            .relaunch_admitted
            .contains_key("held"));
        drop(admitted);
        assert!(fleet
            .operator_adoptions
            .lock()
            .unwrap()
            .relaunch_admitted
            .is_empty());

        assert!(fleet
            .await_relaunch_hold("studio", &first, &key)
            .await
            .unwrap()
            .is_none());
        assert!(fleet
            .await_relaunch_hold(COLOCATED_EXECUTOR_ID, &GrantRecord::AlreadyGranted, &key)
            .await
            .unwrap()
            .is_none());
        let parked = fleet.await_relaunch_hold(COLOCATED_EXECUTOR_ID, &first, &key);
        tokio::pin!(parked);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut parked)
                .await
                .is_err(),
            "a new act for this Mac goes on while the hold stands"
        );
        fleet.set_relaunch_hold(false);
        assert!(parked.await.unwrap().is_some());

        fleet.set_relaunch_hold(true);
        let parked = fleet.await_relaunch_hold(COLOCATED_EXECUTOR_ID, &first, &key);
        fleet.runner_stop.begin(unix_time_ms());
        assert!(matches!(
            parked.await.map_err(|stopped| *stopped),
            Err(CellOutcome::Unavailable {
                reason: CellUnavailableReason::RunnerStopping { .. },
                ..
            })
        ));
    }

    /// A relaunch waits for every act sent to this Mac until its timeout,
    /// and for one admitted before the hold that placement has not sent yet;
    /// an act neither sent nor admitted cannot start, so it is not waited for.
    #[test]
    fn the_relaunch_waits_for_sent_and_admitted_acts_only() {
        let act = |attempt: &str, granted_at| store::UnsettledFencedAct {
            attempt_id: attempt.into(),
            request_uri: format!("cairn://requests/{attempt}"),
            granted_at,
            timeout_ms: 60_000,
        };
        let unsettled = [
            act("sent", Some(1_000)),
            act("queued", None),
            act("parked", None),
        ];
        let admitted = HashMap::from([("queued".to_string(), 2_000)]);
        let held = relaunch_held_acts(&unsettled, &admitted);
        assert_eq!(
            held.iter()
                .map(|act| act.attempt.as_str())
                .collect::<Vec<_>>(),
            ["sent", "queued"]
        );
        assert_eq!(held[0].started_at_unix_ms, 1_000);
        assert_eq!(held[0].deadline_unix_ms, 61_000);
        assert_eq!(held[1].started_at_unix_ms, 2_000);
        assert_eq!(
            held[1].deadline_unix_ms,
            2_000 + i64::from(cairn_common::run_contract::RUN_BATCH_CEILING_MS) + 60_000
        );
    }

    fn result(key: &RequestIdentity) -> CellOutcome {
        CellOutcome::Cancelled {
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
        }
    }

    #[test]
    fn timeout_arbitrates_result_and_ordered_account_publication() {
        let [key, _] = identities("attempt");
        for result_first in [true, false] {
            let fleet = fleet(true);
            let reserve = || fleet.reserve_operator_timeout("attempt", "executor");
            let publish =
                || assert!(fleet.hold_operator_act_result(&key, "executor", &result(&key)));
            if result_first {
                publish();
                assert!(reserve().is_none());
            } else {
                let timeout = reserve().unwrap();
                assert!(reserve().is_none());
                publish();
                drop(timeout);
            }
            fleet.account_operator_acts("executor", 1, true, &HashSet::new(), &[], |_| false);
            assert!(matches!(
                fleet.operator_act_recovery("attempt", "executor"),
                OperatorActRecovery::Finished { .. }
            ));
            assert!(reserve().is_none());
        }

        let fleet = fleet(true);
        fleet.account_operator_acts("executor", 1, true, &HashSet::new(), &[], |_| false);
        assert!(fleet
            .reserve_operator_timeout("attempt", "executor")
            .is_none());

        let fleet = self::fleet(true);
        let timeout = fleet
            .reserve_operator_timeout("attempt", "executor")
            .unwrap();
        timeout.commit();
        assert!(fleet.hold_operator_act_result(&key, "executor", &result(&key)));
        assert!(fleet
            .reserve_operator_timeout("attempt", "executor")
            .is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn operator_claim_has_no_silence_deadline_and_survives_closed_live_channel() {
        let fleet = fleet(false);
        let key = identities("attempt")[0].clone();
        fleet.operator_act_granted(&key, 1);
        let (tx, rx) = oneshot::channel();
        let wait = fleet.await_claimed_result(&key, unix_time_ms(), rx);
        tokio::pin!(wait);
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(24 * 3600)).await;
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        drop(tx);
        assert!(matches!(
            wait.await,
            cairn_fleet::execution_lifetime::ClaimedWait::ChannelClosed
        ));

        let fallback = executor_unavailable("transport closed".into());
        let adopted = fleet.await_operator_act_cell(&key, fallback);
        tokio::pin!(adopted);
        assert!(futures_util::poll!(adopted.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(24 * 3600)).await;
        assert!(futures_util::poll!(adopted.as_mut()).is_pending());
        let outcome = result(&key);
        fleet.hold_operator_act_result(&key, "executor", &outcome);
        assert_eq!(adopted.await, outcome);
        assert!(fleet.owns_operator_act(&key));
        fleet.begin_runner_shutdown();
        assert!(fleet.check_shutdown(&key, unix_time_ms()));
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::RunnerStopping
        ));
        assert!(fleet.owns_operator_act(&key));
    }

    #[test]
    fn ordered_absence_requires_boot_or_new_connection_and_retained_result_wins() {
        let fleet = fleet(false);
        let key = identities("attempt")[0].clone();
        fleet.operator_act_granted(&key, 4);
        let empty = HashSet::new();
        fleet.account_operator_acts("executor", 4, true, &empty, &[], |_| false);
        fleet.account_operator_acts("executor", 5, false, &empty, &[], |_| false);
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Pending
        ));
        fleet.note_operator_output("fenced_command:attempt:item-0", "partial output");
        fleet.account_operator_acts("executor", 5, true, &empty, &[], |_| false);
        assert!(
            matches!(fleet.operator_act_recovery("attempt", "executor"), OperatorActRecovery::Gone { output, .. } if output == "partial output")
        );
        fleet.hold_operator_act_result(&key, "executor", &result(&key));
        fleet.account_operator_acts("executor", 6, true, &empty, &[], |_| false);
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Finished { .. }
        ));

        fleet
            .operator_adoptions
            .lock()
            .unwrap()
            .register("evicted", "executor", true);
        let key = identities("evicted")[0].clone();
        let completion = cairn_common::executor_protocol::CellCompletion {
            executor_id: "executor".into(),
            request_id: key.0,
            attempt_id: key.1,
            owner: None,
            command_class: cairn_common::executor_protocol::CellCommandClass::classify("echo"),
            command: "echo".into(),
            priority: cairn_common::wire_vocabulary::CellPriority::AgentInteractive,
            queued_at_unix_ms: 1,
            started_at_unix_ms: Some(2),
            finished_at_unix_ms: 3,
            duration_ms: 1,
            verdict: cairn_common::executor_protocol::CellCompletionVerdict::Failed,
            failure_output_tail: Some("retained failure tail".into()),
            transcript_event_uri: None,
            resource_reservation: None,
            learned_estimate: None,
            actuals: None,
            cached: false,
            subscriber_count: 1,
            served_at_unix_ms: 3,
            result_evicted: Some(cairn_common::executor_protocol::ResultEviction {
                delta_commit: None,
                bound_bytes: 1024,
            }),
        };
        fleet.account_operator_acts("executor", 7, true, &empty, &[completion], |_| false);
        assert!(matches!(
            fleet.operator_act_recovery("evicted", "executor"),
            OperatorActRecovery::Gone { output, detail } if output == "retained failure tail" && detail.contains("completed")
        ));
        fleet
            .operator_adoptions
            .lock()
            .unwrap()
            .register("reconnect", "executor", true);
        let reconnect = identities("reconnect")[0].clone();
        fleet.account_operator_acts(
            "executor",
            8,
            true,
            &HashSet::from([reconnect]),
            &[],
            |_| false,
        );
        assert!(matches!(
            fleet.operator_act_recovery("reconnect", "executor"),
            OperatorActRecovery::Pending
        ));
        fleet.account_operator_acts("executor", 9, true, &empty, &[], |_| false);
        assert!(matches!(
            fleet.operator_act_recovery("reconnect", "executor"),
            OperatorActRecovery::Gone { .. }
        ));
    }

    #[test]
    fn boot_result_waits_for_account_and_first_resend_cannot_erase_rerun_loss() {
        let fleet = fleet(true);
        let [first, second] = identities("attempt");
        assert_eq!(
            fleet.waiting_request_ids("executor", 1),
            vec![first.0.clone()]
        );
        assert!(fleet.waiting_request_ids("another-executor", 1).is_empty());
        fleet.hold_operator_act_result(&first, "executor", &result(&first));
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Pending
        ));
        let listed = HashSet::from([second.clone()]);
        fleet.account_operator_acts("executor", 1, true, &listed, &[], |_| false);
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Pending
        ));
        fleet.operator_machine_lost("executor", "removed by operator");
        fleet.hold_operator_act_result(&first, "executor", &result(&first));
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Gone { .. }
        ));
        fleet.hold_operator_act_result(&second, "executor", &result(&second));
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Finished { rerun: Some(_), .. }
        ));
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Finished { rerun: Some(_), .. }
        ));
        fleet.finish_operator_act("attempt");
        assert!(!fleet.owns_operator_act(&first));
        assert!(!fleet.owns_operator_act(&second));
        assert!(fleet.waiting_request_ids("executor", 1).is_empty());
    }

    /// A grant-record cleanup never waits on a wedged write past its bound:
    /// the grant budget while the runner runs, and the stopping fence from
    /// the moment it stops, even when the wait was already under way.
    #[tokio::test(start_paused = true)]
    async fn a_cleanup_wait_is_bounded_running_and_from_the_moment_the_runner_stops() {
        let fleet = Fleet::default();
        let started = tokio::time::Instant::now();
        assert_eq!(
            fleet.bounded_cleanup(std::future::pending::<()>()).await,
            None
        );
        assert_eq!(started.elapsed(), GRANT_MARK_BUDGET);

        let wait = fleet.bounded_cleanup(std::future::pending::<()>());
        tokio::pin!(wait);
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(2)).await;
        assert!(futures_util::poll!(wait.as_mut()).is_pending());
        fleet.runner_stop.begin(unix_time_ms());
        let stopped = tokio::time::Instant::now();
        assert_eq!(wait.await, None);
        assert!(stopped.elapsed() <= STOPPING_MARK_FENCE);
        // A wait that finishes is still answered after the stop.
        assert_eq!(fleet.bounded_cleanup(async { 7 }).await, Some(7));
    }

    /// A `lands` act's run on a moved tip becomes the claim's later cell, in
    /// place of the run before it, and is answered by the machine after its
    /// link closes exactly as the first run is.
    #[tokio::test(start_paused = true)]
    async fn each_later_run_of_an_act_is_owned_in_turn() {
        let fleet = Fleet::default();
        let act = cairn_common::requests::FencedCommandAct {
            executor_id: "executor".into(),
            device_id: "device".into(),
            project_id: "project".into(),
            branch: "agent/x".into(),
            commit: "a".repeat(40),
            cwd: String::new(),
            command: "make lock".into(),
            timeout_ms: 60_000,
            node: "cairn://p/p/1/1/builder".into(),
            sandbox: None,
            declaration: None,
        };
        let register = |cell: &str| {
            fleet.register_operator_act(
                &crate::operator_requests::fenced_command::OperatorAct::for_test_cell(
                    act.clone(),
                    &request_id("attempt"),
                    cell,
                ),
            );
            (request_id("attempt"), cell.to_string())
        };
        let first = register("attempt");
        fleet.operator_act_granted(&first, 1);
        fleet.hold_operator_act_result(&first, "executor", &result(&first));
        let run2 = register("attempt-run2");
        fleet.operator_act_granted(&run2, 1);
        fleet.hold_operator_act_result(&run2, "executor", &result(&run2));
        let run3 = register("attempt-run3");
        assert!(fleet.owns_operator_act(&first));
        assert!(fleet.owns_operator_act(&run3));
        assert!(!fleet.owns_operator_act(&run2));
        assert!(!fleet.owns_operator_act(&identities("attempt")[1]));
        assert_eq!(
            fleet.operator_act_state("attempt").unwrap()["cell_attempt_id"],
            "attempt-run3"
        );

        // Refused before its grant, the runner's own answer stands.
        let refused = executor_unavailable("not placed".into());
        assert_eq!(
            fleet.await_operator_act_cell(&run3, refused.clone()).await,
            refused
        );
        fleet.operator_act_granted(&run3, 1);
        let adopted = fleet.await_operator_act_cell(&run3, executor_unavailable("closed".into()));
        tokio::pin!(adopted);
        assert!(futures_util::poll!(adopted.as_mut()).is_pending());
        let outcome = result(&run3);
        fleet.hold_operator_act_result(&run3, "executor", &outcome);
        assert_eq!(adopted.await, outcome);
        fleet.finish_operator_act("attempt");
        assert!(!fleet.owns_operator_act(&run3));
    }

    /// Past its bound the live buffer keeps how the output began and where it
    /// is now, with what it dropped between them marked.
    #[test]
    fn the_live_output_keeps_its_head_and_its_latest_tail() {
        let mut output = PartialOutput::default();
        output.push("start\n");
        assert_eq!(output.text(), "start\n");
        let filler = "x".repeat(PARTIAL_OUTPUT_HEAD_BYTES + PARTIAL_OUTPUT_TAIL_BYTES);
        output.push(&filler);
        output.push("latest line\n");
        let text = output.text();
        assert!(text.starts_with("start\nxxx"));
        assert!(text.ends_with("xxx\nlatest line\n") || text.ends_with("latest line\n"));
        assert!(text.contains("bytes omitted ...]\n"), "marker");
        assert!(text.len() <= PARTIAL_OUTPUT_HEAD_BYTES + PARTIAL_OUTPUT_TAIL_BYTES + 64);
        // Multi-byte text is never cut inside a character.
        let mut wide = PartialOutput::default();
        wide.push(&"é".repeat(PARTIAL_OUTPUT_HEAD_BYTES + PARTIAL_OUTPUT_TAIL_BYTES));
        assert!(wide.text().contains("omitted"));
    }

    /// A claim the queue holds nothing for and no snapshot describes is not
    /// started before its grant and only `claimed` after it, never running;
    /// settled claims keep their own states. A reloaded claim has no relayed
    /// output to report.
    #[test]
    fn a_grant_alone_is_never_read_as_a_start() {
        let fleet = fleet(false);
        let key = identities("attempt")[0].clone();
        let (standing, _, cell) = fleet.operator_act_standing("attempt").unwrap();
        assert_eq!(
            standing,
            OperatorActStanding::Waiting {
                since_ms: None,
                wait: None
            }
        );
        assert!(standing.not_started());
        assert_eq!(cell, key);
        assert_eq!(fleet.operator_act_output("attempt").as_deref(), Some(""));
        fleet.operator_act_granted(&key, 1);
        let state = fleet.operator_act_state("attempt").unwrap();
        assert_eq!(state["state"], "claimed");
        assert!(state["sentence"]
            .as_str()
            .unwrap()
            .starts_with("`executor` has taken it and has not yet reported"));
        fleet.note_operator_output("fenced_command:attempt:item-0", "hello\n");
        assert_eq!(
            fleet.operator_act_output("attempt").as_deref(),
            Some("hello\n")
        );
        fleet.hold_operator_act_result(&key, "executor", &result(&key));
        assert_eq!(
            fleet.operator_act_state("attempt").unwrap()["state"],
            "completed"
        );

        let reloaded = super::super::Fleet::default();
        reloaded
            .operator_adoptions
            .lock()
            .unwrap()
            .register("attempt", "executor", true);
        assert_eq!(reloaded.operator_act_output("attempt"), None);
        assert_eq!(
            reloaded.operator_act_state("attempt").unwrap()["state"],
            "awaiting_executor_account"
        );
    }

    #[test]
    fn removal_before_preload_is_positive_loss_without_waiting_for_a_link() {
        let fleet = Fleet::default();
        fleet.operator_machine_lost("executor", "enrollment revoked during preload");
        fleet
            .operator_adoptions
            .lock()
            .unwrap()
            .register("attempt", "executor", true);
        assert!(matches!(
            fleet.operator_act_recovery("attempt", "executor"),
            OperatorActRecovery::Gone { .. }
        ));
    }
}
