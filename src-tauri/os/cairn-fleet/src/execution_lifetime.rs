use crate::runtime::FleetRuntime;
use crate::{compact_duration, RequestIdentity};
use crate::{
    connection::link_silence_ms, placement_record::executor_unavailable, queue, unix_time_ms,
};
use cairn_common::executor_protocol::ExecutorMessage;
use cairn_common::executor_protocol::{
    CellOutcome, CellUnavailableReason, ClaimedAttemptAccount, FleetSnapshot,
    EXECUTOR_LINK_STALL_REMEDIATION_MS,
};
use cairn_common::executor_protocol::{
    MaterializationReadFailureKind, MaterializationReadResult, ResidencyFailureKind,
    ResidencyResult,
};
use cairn_common::executor_protocol::{
    RepositoryLocator, ResidencyHolder, RESIDENCY_ACQUIRE_ATTEMPT_ID,
};
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use cairn_core_base::node_scratch::plane::AcceptedScratchAccess;
use std::collections::HashSet;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::sync::oneshot;

// WHY: Account silence outlasts link remediation; live attempts have no elapsed-work deadline.
pub const CLAIMED_ATTEMPT_SILENCE_BOUND_MS: u64 = 4 * EXECUTOR_LINK_STALL_REMEDIATION_MS;

pub const CLAIMED_ATTEMPT_POLL_MS: u64 = 5_000;

#[derive(Clone, Debug)]
pub struct ClaimedAttemptSilenceBound(pub Arc<AtomicU64>);

impl Default for ClaimedAttemptSilenceBound {
    fn default() -> Self {
        Self(Arc::new(AtomicU64::new(CLAIMED_ATTEMPT_SILENCE_BOUND_MS)))
    }
}

impl ClaimedAttemptSilenceBound {
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

pub enum ClaimedWait {
    Answered(Box<CellOutcome>),
    ChannelClosed,
    Silent(ClaimedAttemptSilence),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClaimedAttemptWatch {
    pub last_progress_unix_ms: u64,
    pub last_progress: Option<ClaimedAttemptAccount>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClaimedAttemptSilence {
    pub quiet_ms: u64,
    pub last_progress: Option<ClaimedAttemptAccount>,
    pub final_account: ClaimedAttemptAccount,
}

impl ClaimedAttemptWatch {
    pub fn granted_at(granted_at_unix_ms: u64) -> Self {
        Self {
            last_progress_unix_ms: granted_at_unix_ms,
            last_progress: None,
        }
    }

    pub fn observe(
        &mut self,
        account: ClaimedAttemptAccount,
        now_unix_ms: u64,
        bound_ms: u64,
    ) -> Option<ClaimedAttemptSilence> {
        if account.is_progress() {
            self.last_progress_unix_ms = self.last_progress_unix_ms.max(now_unix_ms);
            self.last_progress = Some(account);
            return None;
        }
        let quiet_ms = now_unix_ms.saturating_sub(self.last_progress_unix_ms);
        (quiet_ms >= bound_ms).then_some(ClaimedAttemptSilence {
            quiet_ms,
            last_progress: self.last_progress,
            final_account: account,
        })
    }
}

impl ClaimedAttemptSilence {
    pub fn outcome(&self, key: &RequestIdentity, executor_name: String) -> CellOutcome {
        let last = match self.last_progress {
            Some(account) => format!(
                "the last time it accounted for the attempt, it {}",
                account.describe()
            ),
            None => "it never listed the attempt after the grant".to_string(),
        };
        let quiet = compact_duration(self.quiet_ms);
        let diagnostic = if self.final_account == ClaimedAttemptAccount::ClaimBindingMissing {
            format!(
                "The runner could not verify request {} attempt {} on {executor_name}: when it stopped waiting after {quiet} without confirmed progress, the queue no longer held a claim for the attempt. This does not establish whether the machine was connected; whether the commands ran is unknown",
                key.0, key.1,
            )
        } else {
            format!(
                "{executor_name} gave no account of request {} attempt {} for {quiet}: when the runner stopped waiting, the machine {}, and {last}. The runner waits on a claimed attempt for as long as its machine accounts for it, so this ended on that silence rather than on elapsed time; the attempt was cancelled and whether its commands ran is unknown",
                key.0,
                key.1,
                self.final_account.describe(),
            )
        };
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ClaimedAttemptSilent {
                executor_name,
                quiet_ms: self.quiet_ms,
                last_progress: self.last_progress,
                final_account: self.final_account,
            },
            diagnostic,
        }
    }
}

// WHY: The executor writes a result ahead of any snapshot that drops the attempt from
// its grants, so a listed completion with no result here is a lost result, not
// progress.
pub fn account_of_claimed_attempt(
    snapshot: &FleetSnapshot,
    link_silent: bool,
    key: &RequestIdentity,
) -> ClaimedAttemptAccount {
    if link_silent {
        return ClaimedAttemptAccount::LinkSilent;
    }
    let names = |request_id: &str, attempt_id: &str| request_id == key.0 && attempt_id == key.1;
    if snapshot
        .executing_requests
        .iter()
        .any(|request| names(&request.request_id, &request.attempt_id))
    {
        ClaimedAttemptAccount::Executing
    } else if snapshot
        .queued_requests
        .iter()
        .any(|request| names(&request.request_id, &request.attempt_id))
    {
        ClaimedAttemptAccount::Queued
    } else if snapshot
        .granted_attempts
        .iter()
        .any(|attempt| names(&attempt.request_id, &attempt.attempt_id))
    {
        ClaimedAttemptAccount::Held
    } else if snapshot
        .recent_completions
        .iter()
        .any(|completion| names(&completion.request_id, &completion.attempt_id))
    {
        ClaimedAttemptAccount::CompletedWithoutResult
    } else {
        ClaimedAttemptAccount::NotListed
    }
}

pub struct PlacementStop {
    stopped: tokio::sync::watch::Sender<bool>,
    cause: std::sync::OnceLock<CancelCause>,
}

impl Default for PlacementStop {
    fn default() -> Self {
        let (stopped, _) = tokio::sync::watch::channel(false);
        Self {
            stopped,
            cause: std::sync::OnceLock::new(),
        }
    }
}

impl PlacementStop {
    pub fn stop_because(&self, cause: CancelCause) {
        let _ = self.cause.set(cause);
        self.stop();
    }

    pub fn cause(&self) -> CancelCause {
        self.cause.get().cloned().unwrap_or(CancelCause::Unrecorded)
    }

    pub fn stop(&self) {
        self.stopped.send_replace(true);
    }

    pub fn is_stopped(&self) -> bool {
        *self.stopped.borrow()
    }

    pub fn stopped(&self) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            let mut observed = self.stopped.subscribe();
            let _ = observed.wait_for(|stopped| *stopped).await;
        })
    }

    pub async fn until<T>(&self, work: impl std::future::Future<Output = T>) -> Option<T> {
        tokio::select! {
            biased;
            () = self.stopped() => None,
            result = work => Some(result),
        }
    }
}

pub struct RunnerStop {
    pub stopped_at: tokio::sync::watch::Sender<Option<u64>>,
}

impl Default for RunnerStop {
    fn default() -> Self {
        let (stopped_at, _) = tokio::sync::watch::channel(None);
        Self { stopped_at }
    }
}

impl RunnerStop {
    pub fn begin(&self, at_unix_ms: u64) {
        self.stopped_at.send_if_modified(|stopped_at| {
            if stopped_at.is_some() {
                return false;
            }
            *stopped_at = Some(at_unix_ms);
            true
        });
    }

    pub fn at(&self) -> Option<u64> {
        *self.stopped_at.borrow()
    }

    pub async fn stopped(&self) -> u64 {
        let mut observed = self.stopped_at.subscribe();
        let stopped_at = observed
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|at| *at);
        match stopped_at {
            Some(at) => at,
            None => std::future::pending().await,
        }
    }
}

// WHY: One lock covers both maps, so a stop keeping a batch and an owner withdrawing an
// unrecorded hold cannot interleave.
#[derive(Default)]
pub struct RunBatchHolds {
    pub counts: HashMap<String, usize>,
    pub left_running: HashMap<String, (String, String, u64)>,
}

// WHY: The next runner adopts the batch's result through its durable row. Take the hold
// before writing that row, so no stop can land between a committed row and its hold.
pub struct RunBatchHold<H> {
    fleet: Arc<FleetRuntime<H>>,
    request_id: String,
    released: bool,
}

impl<H> RunBatchHold<H> {
    pub fn withdraw_unrecorded(mut self) {
        self.released = true;
        let kept = {
            let mut holds = self.fleet.run_batch_holds.lock().unwrap();
            release_count(&mut holds.counts, &self.request_id);
            if holds.counts.contains_key(&self.request_id) {
                None
            } else {
                holds.left_running.remove(&self.request_id)
            }
        };
        if let Some((attempt_id, executor_id, generation)) = kept {
            log::info!(
                "cancelling request {} on {}: the stop left it running, but its durable row was never written",
                self.request_id,
                self.fleet.executor_name_for_text(&executor_id)
            );
            let _ = self.fleet.send_to(
                &executor_id,
                generation,
                ExecutorMessage::Cancel {
                    request_id: self.request_id.clone(),
                    attempt_id,
                },
            );
        }
    }
}

fn release_count(counts: &mut HashMap<String, usize>, request_id: &str) {
    if let Some(count) = counts.get_mut(request_id) {
        *count = count.saturating_sub(1);
        if *count == 0 {
            counts.remove(request_id);
        }
    }
}

impl<H> Drop for RunBatchHold<H> {
    fn drop(&mut self) {
        if self.released || self.fleet.runner_stop.at().is_some() {
            return;
        }
        release_count(
            &mut self.fleet.run_batch_holds.lock().unwrap().counts,
            &self.request_id,
        );
    }
}

impl<H> FleetRuntime<H> {
    pub fn hold_run_batch(self: &Arc<Self>, request_id: &str) -> RunBatchHold<H> {
        *self
            .run_batch_holds
            .lock()
            .unwrap()
            .counts
            .entry(request_id.to_owned())
            .or_default() += 1;
        RunBatchHold {
            fleet: self.clone(),
            request_id: request_id.to_owned(),
            released: false,
        }
    }

    // WHY: The colocated executor shuts down with this runner, so no later runner can
    // adopt a batch there.
    pub fn run_batch_shutdown(
        &self,
        identity: &RequestIdentity,
        executor_id: &str,
        generation: u64,
    ) -> bool {
        if executor_id == COLOCATED_EXECUTOR_ID {
            return false;
        }
        {
            let mut holds = self.run_batch_holds.lock().unwrap();
            if !holds.counts.contains_key(&identity.0) {
                return false;
            }
            holds.left_running.insert(
                identity.0.clone(),
                (identity.1.clone(), executor_id.to_owned(), generation),
            );
        }
        log::info!(
            "left request {} running on {} for the next runner: a durable run-batch row claims it",
            identity.0,
            self.executor_name_for_text(executor_id)
        );
        true
    }

    pub fn left_running_at_stop(&self, request_id: &str) -> bool {
        self.run_batch_holds
            .lock()
            .unwrap()
            .left_running
            .contains_key(request_id)
    }
}

pub fn residency_queue_entry_id(holder: &ResidencyHolder) -> String {
    format!("residency-acquire:{}", holder.storage_key())
}

pub type HeldExecutions = (u64, HashMap<RequestIdentity, queue::HeldClaim>);

pub struct WitnessedAccount<'a> {
    pub executor_id: &'a str,
    pub generation: u64,
    pub witnessed: &'a HashSet<RequestIdentity>,
    pub snapshot: &'a FleetSnapshot,
}

impl<H> FleetRuntime<H> {
    pub fn claimed_attempt_account(
        &self,
        key: &RequestIdentity,
        now_unix_ms: u64,
    ) -> Option<ClaimedAttemptAccount> {
        let binding = self
            .queue
            .with_entry_by_identity(key, |entry| match &entry.state {
                queue::EntryState::Claimed {
                    executor_id,
                    generation,
                    ..
                } => Some((executor_id.clone(), *generation)),
                _ => None,
            })?;
        let Some((executor_id, generation)) = binding else {
            return Some(ClaimedAttemptAccount::ClaimBindingMissing);
        };
        let connections = self.connections.lock();
        let Some(entry) = connections
            .get(&executor_id)
            .filter(|entry| entry.generation == generation)
        else {
            return Some(ClaimedAttemptAccount::LinkDown);
        };
        Some(account_of_claimed_attempt(
            &entry.snapshot,
            link_silence_ms(entry, now_unix_ms).is_some(),
            key,
        ))
    }

    pub fn reconcile_witnessed_attempts<P>(
        &self,
        account: WitnessedAccount<'_>,
        before_settle: impl FnOnce() -> P,
        witnessed_absence: impl Fn(&RequestIdentity),
        settle_purpose: impl FnOnce(P, &HashSet<RequestIdentity>),
    ) {
        let WitnessedAccount {
            executor_id,
            generation,
            witnessed,
            snapshot,
        } = account;
        let absent: HashSet<RequestIdentity> = witnessed
            .iter()
            .filter(|key| {
                !snapshot
                    .granted_attempts
                    .iter()
                    .any(|a| (&a.request_id, &a.attempt_id) == (&key.0, &key.1))
                    && !snapshot
                        .executing_requests
                        .iter()
                        .any(|a| (&a.request_id, &a.attempt_id) == (&key.0, &key.1))
                    && !snapshot
                        .queued_requests
                        .iter()
                        .any(|a| (&a.request_id, &a.attempt_id) == (&key.0, &key.1))
                    && !snapshot
                        .recent_completions
                        .iter()
                        .any(|a| (&a.request_id, &a.attempt_id) == (&key.0, &key.1))
            })
            .cloned()
            .collect();
        if absent.is_empty() {
            return;
        }
        let purpose_context = before_settle();
        for key in &absent {
            witnessed_absence(key);
            self.shared_attempt_ended(key, executor_id, generation);
            self.queue.settle(
                key,
                Some((executor_id, generation)),
                queue::TerminalState::Completed,
                executor_unavailable(format!(
                    "executor {executor_id} no longer lists witnessed request {} attempt {} at generation {generation}; no result is coming",
                    key.0, key.1
                )),
                unix_time_ms(),
            );
        }
        settle_purpose(purpose_context, &absent);
        if let Some(entry) = self
            .connections
            .lock()
            .get_mut(executor_id)
            .filter(|entry| entry.generation == generation)
        {
            entry.witnessed_grants.retain(|key| !absent.contains(key));
        }
    }

    pub fn reconcile_held_executions(
        &self,
        executor_id: &str,
        generation: u64,
        snapshot: &FleetSnapshot,
    ) {
        let held = {
            let mut carried = self.unreconciled_executions.lock().unwrap();
            match carried.get(executor_id) {
                Some((held_generation, _)) if *held_generation == generation => {
                    carried.remove(executor_id).map(|(_, keys)| keys)
                }
                _ => None,
            }
        };
        let Some(held) = held else { return };
        let identify =
            |request_id: &String, attempt_id: &String| (request_id.clone(), attempt_id.clone());
        let accounted: HashSet<RequestIdentity> = snapshot
            .granted_attempts
            .iter()
            .map(|attempt| identify(&attempt.request_id, &attempt.attempt_id))
            .chain(
                snapshot
                    .executing_requests
                    .iter()
                    .map(|request| identify(&request.request_id, &request.attempt_id)),
            )
            .chain(
                snapshot
                    .queued_requests
                    .iter()
                    .map(|request| identify(&request.request_id, &request.attempt_id)),
            )
            .chain(
                snapshot
                    .recent_completions
                    .iter()
                    .map(|completion| identify(&completion.request_id, &completion.attempt_id)),
            )
            .chain(
                snapshot
                    .in_flight_residency_operations
                    .keys()
                    .map(|request_id| {
                        (request_id.clone(), RESIDENCY_ACQUIRE_ATTEMPT_ID.to_owned())
                    }),
            )
            .chain(
                snapshot
                    .cells
                    .iter()
                    .filter_map(|cell| cell.residency.as_ref())
                    .map(|residency| {
                        (
                            residency_queue_entry_id(&residency.holder),
                            RESIDENCY_ACQUIRE_ATTEMPT_ID.to_owned(),
                        )
                    }),
            )
            .collect();
        let now = unix_time_ms();
        for (key, claim) in held.iter().filter(|(key, _)| !accounted.contains(*key)) {
            let settled = self.queue.settle(
                key,
                Some((executor_id, generation)),
                queue::TerminalState::Completed,
                executor_unavailable(format!(
                    "executor {executor_id}: reattached at generation {generation} without request {} attempt {}, \
                     which it claimed {}s earlier and was running at generation {}: it is no longer \
                     running or queued on that machine, so no result is coming",
                    key.0,
                    key.1,
                    now.saturating_sub(claim.claimed_at_unix_ms) / 1000,
                    claim.lost_generation,
                )),
                now,
            );
            if settled {
                self.shared_attempt_ended(key, executor_id, generation);
                log::warn!(
                    "executor_id={executor_id} reattached at generation {generation} without request {} attempt {} (running at generation {})",
                    key.0,
                    key.1,
                    claim.lost_generation,
                );
            }
        }
    }
}

pub struct PendingLifetimeResult {
    pub executor_id: String,
    pub generation: u64,
    pub waiter: oneshot::Sender<ResidencyResult>,
    pub granted_entry_id: Option<String>,
}
pub type PendingResidencyResults = HashMap<String, PendingLifetimeResult>;

pub struct PendingMaterializationRead {
    pub executor_id: String,
    pub generation: u64,
    pub waiter: oneshot::Sender<MaterializationReadResult>,
}

pub type PendingMaterializationReads = HashMap<String, PendingMaterializationRead>;

pub struct PendingPolicyResult {
    pub executor_id: String,
    pub generation: u64,
    pub waiter:
        oneshot::Sender<Result<cairn_common::executor_protocol::ExecutorRuntimePolicy, String>>,
}

pub struct PendingMemoryDiagnosticResult {
    pub generation: u64,
    pub waiter: oneshot::Sender<Result<(), String>>,
}

pub struct PendingDrainResult {
    pub executor_id: String,
    pub generation: u64,
    pub waiter: oneshot::Sender<Result<bool, String>>,
}

pub struct PendingTreeAdoptionResult {
    pub generation: u64,
    pub waiter: oneshot::Sender<
        Result<cairn_common::executor_protocol::ProcessTreeAdoptionOutcome, String>,
    >,
}

pub fn residency_core_failure(
    kind: ResidencyFailureKind,
    diagnostic: impl Into<String>,
    outcome: Option<CellOutcome>,
) -> ResidencyResult {
    ResidencyResult::Failed {
        kind,
        diagnostic: diagnostic.into(),
        cell_outcome: outcome.map(Box::new),
        contended: false,
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn abandon_held_executions(self: &Arc<Self>, executor_id: &str, diagnostic: &str) {
        self.unreconciled_executions
            .lock()
            .unwrap()
            .remove(executor_id);
        self.queue
            .fail_claims_for(executor_id, diagnostic, unix_time_ms());
        self.settle_purpose_debts_for_lost_machine(executor_id, diagnostic);
    }
}

impl<H> FleetRuntime<H> {
    pub fn hold_executions_across_link_gap(
        &self,
        executor_id: &str,
        held_claims: Vec<RequestIdentity>,
    ) -> usize {
        self.fail_link_calls_for_executor(
            executor_id,
            "executor connection closed before answering this call",
        );
        let held = held_claims.len();
        if held > 0 {
            log::info!(
                "holding {held} claimed execution(s) for executor_id={executor_id} across a link gap"
            );
        }
        held
    }

    pub fn rebind_held_executions(
        &self,
        executor_id: &str,
        generation: u64,
    ) -> HashMap<RequestIdentity, queue::HeldClaim> {
        let rebound = self.queue.rebind(executor_id, generation);
        {
            let accesses = self.accepted_scratch_accesses.lock().unwrap();
            for key in rebound.keys() {
                if let Some(access) = accesses.get(key) {
                    access.rebind(executor_id, generation);
                }
            }
        }
        for pending in self.pending_residency.lock().unwrap().values_mut() {
            if pending.executor_id == executor_id && pending.granted_entry_id.as_deref().is_some_and(|entry_id|
                matches!(self.queue.state_of(entry_id), Some(queue::EntryState::Claimed { generation: bound, .. }) if bound == generation)) {
                pending.generation = generation;
            }
        }
        rebound
    }

    pub fn fail_calls_for_executor(&self, executor_id: &str, diagnostic: &str) {
        self.fail_residency_calls(executor_id, diagnostic, false);
    }

    pub fn fail_link_calls_for_executor(&self, executor_id: &str, diagnostic: &str) {
        self.fail_residency_calls(executor_id, diagnostic, true);
    }

    pub fn fail_residency_calls(&self, executor_id: &str, diagnostic: &str, preserve_grants: bool) {
        let mut lifetime = self.pending_residency.lock().unwrap();
        let correlations: Vec<_> = lifetime
            .iter()
            .filter(|(_, entry)| {
                entry.executor_id == executor_id
                    && !(preserve_grants
                        && entry.granted_entry_id.as_deref().is_some_and(|entry_id| {
                            matches!(
                                self.queue.state_of(entry_id),
                                Some(queue::EntryState::Claimed { .. })
                            )
                        }))
            })
            .map(|(correlation, _)| correlation.clone())
            .collect();
        for correlation in correlations {
            if let Some(entry) = lifetime.remove(&correlation) {
                let _ = entry.waiter.send(residency_core_failure(
                    ResidencyFailureKind::Admission,
                    diagnostic.to_string(),
                    None,
                ));
            }
        }
        drop(lifetime);
        let mut reads = self.pending_materialization_reads.lock().unwrap();
        let correlations: Vec<_> = reads
            .iter()
            .filter(|(_, entry)| entry.executor_id == executor_id)
            .map(|(correlation, _)| correlation.clone())
            .collect();
        for correlation in correlations {
            if let Some(entry) = reads.remove(&correlation) {
                let _ = entry.waiter.send(MaterializationReadResult::Failed {
                    kind: MaterializationReadFailureKind::MaterializationUnavailable,
                    diagnostic: diagnostic.to_string(),
                });
            }
        }
    }
}

use crate::host::{GrantBinding, GrantBindingError};
use cairn_common::executor_protocol::ExecutorCapabilities;
use cairn_common::wire_vocabulary::CellPriority;
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CancelCause {
    JobStopped,
    IssueMerged,
    IssueClosed,
    IssueDone,
    OperatorCompact,
    MessageEdited,
    OperatorRetracted,
    Superseded,
    RunnerStopping,
    Preempted(Arc<Preemption>),
    Unrecorded,
}

impl CancelCause {
    pub fn sentence(&self) -> String {
        match self {
            Self::JobStopped => "job stopped".into(),
            Self::IssueMerged => "its issue was merged".into(),
            Self::IssueClosed => "its issue was closed".into(),
            Self::IssueDone => "its issue was resolved done".into(),
            Self::OperatorCompact => "the operator compacted the job".into(),
            Self::MessageEdited => "the operator edited an earlier message".into(),
            Self::OperatorRetracted => "the operator cancelled this request".into(),
            Self::Superseded => "a newer request for the same answer replaced it".into(),
            Self::RunnerStopping => "Cairn's runner is stopping".into(),
            Self::Preempted(preemption) => preemption.sentence(),
            Self::Unrecorded => "cause not recorded".into(),
        }
    }

    pub fn is_intentional(&self) -> bool {
        match self {
            Self::JobStopped
            | Self::IssueMerged
            | Self::IssueClosed
            | Self::IssueDone
            | Self::OperatorCompact
            | Self::MessageEdited
            | Self::OperatorRetracted
            | Self::Superseded => true,
            Self::RunnerStopping | Self::Preempted(_) | Self::Unrecorded => false,
        }
    }

    pub fn ends_job_work_at(&self, priority: CellPriority) -> bool {
        !matches!(self, Self::OperatorCompact | Self::MessageEdited)
            || priority == CellPriority::AgentInteractive
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CellAccount {
    pub cancel_cause: Option<CancelCause>,
    pub placement: Option<CellPlacement>,
    pub left_running: Option<LeftRunningAttempt>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LeftRunningAttempt {
    pub machine: String,
    pub request_id: String,
    pub attempt_id: String,
    pub executor_id: String,
    pub stopped_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CellPlacement {
    pub executor_id: String,
    pub generation: u64,
    pub name: String,
    pub platform: Option<ExecutorPlatform>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict_target: Option<cairn_common::executor_protocol::VerdictTarget>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ExecutorPlatform {
    pub os: String,
    pub arch: String,
}

impl ExecutorPlatform {
    pub fn advertised(capabilities: &ExecutorCapabilities) -> Self {
        Self {
            os: capabilities.os.to_ascii_lowercase(),
            arch: capabilities.arch.to_ascii_lowercase(),
        }
    }

    pub fn this_process() -> Self {
        Self {
            os: std::env::consts::OS.to_string(),
            arch: std::env::consts::ARCH.to_string(),
        }
    }
}

impl std::fmt::Display for ExecutorPlatform {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.os, self.arch)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Preemption {
    pub deployment: String,
    pub model: String,
    pub executor: String,
    pub need_bytes: u64,
    pub free_bytes: u64,
    pub resident_bytes: u64,
}

impl Preemption {
    pub fn sentence(&self) -> String {
        format!(
            "preempted to load {} (inference deployment {}) on {}, which needed {} there with {} free while this work held {}, measured",
            self.model,
            self.deployment,
            self.executor,
            cairn_common::executor_protocol::describe_gib(self.need_bytes),
            cairn_common::executor_protocol::describe_gib(self.free_bytes),
            cairn_common::executor_protocol::describe_gib(self.resident_bytes)
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AboveMemoryCeiling {
    pub executor_name: String,
    pub ceiling: cairn_common::executor_protocol::MemoryCeiling,
    pub largest: Option<(String, u64)>,
    pub holdable_elsewhere: bool,
    pub unknown_elsewhere: bool,
}

impl AboveMemoryCeiling {
    pub fn note(&self) -> String {
        use cairn_common::executor_protocol::describe_gib;
        let demand = describe_gib(self.ceiling.estimate_bytes);
        let ceiling = describe_gib(self.ceiling.ceiling_bytes);
        if self.holdable_elsewhere {
            return format!(
                "Note: this batch's measured memory (~{demand}) is above **{}**'s single-request share ({ceiling}), and no machine that holds it within one was usable, so it was placed there at its whole measured demand.",
                self.executor_name,
            );
        }
        if self.unknown_elsewhere {
            return format!(
                "Note: this batch's measured memory (~{demand}) is above **{}**'s single-request share ({ceiling}), and no usable machine is known to hold it within one, so it was placed there at its whole measured demand.",
                self.executor_name,
            );
        }
        let largest = self
            .largest
            .as_ref()
            .map(|(name, bytes)| format!(" (largest share {} on {name})", describe_gib(*bytes)))
            .unwrap_or_default();
        format!(
            "Note: no executor holds this batch's measured ~{demand} within its single-request share{largest}; it was placed on **{}** at its whole measured demand.",
            self.executor_name
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrantWithoutResult {
    pub executor_name: String,
    pub granted_at_unix_ms: u64,
    pub connection_drops: Option<usize>,
}

pub fn grant_binding_failure(error: GrantBindingError) -> ExecutedRequest {
    let (diagnostic, retry) = match error {
        GrantBindingError::Retry(reason) => (reason, true),
        GrantBindingError::Permanent(reason) => (reason, false),
    };
    let mut executed: ExecutedRequest = CellOutcome::Unavailable {
        reason: CellUnavailableReason::Preparation,
        diagnostic: diagnostic.clone(),
    }
    .into();
    executed.grant_binding_retry = retry.then_some(diagnostic);
    executed
}

pub struct ExecutedRequest {
    pub grant_binding_retry: Option<String>,
    pub outcome: CellOutcome,
    pub grant_without_result: Option<GrantWithoutResult>,
    pub abandoned_grant: Option<String>,
    pub above_ceiling: Option<AboveMemoryCeiling>,
    pub account: CellAccount,
    pub pace: Option<BatchPace>,
    pub admission_note: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BatchPace {
    pub lowered: bool,
    pub expected_ms: Vec<Option<u64>>,
}

impl From<CellOutcome> for ExecutedRequest {
    fn from(outcome: CellOutcome) -> Self {
        Self {
            outcome,
            grant_without_result: None,
            grant_binding_retry: None,
            abandoned_grant: None,
            above_ceiling: None,
            account: CellAccount::default(),
            pace: None,
            admission_note: None,
        }
    }
}

pub fn grant_left_without_result(outcome: &CellOutcome) -> bool {
    // WHY: This refusal is issued before leasing the cell; other refusals do not prove nothing ran.
    match outcome {
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ResidencySuperseded,
            ..
        } => false,
        CellOutcome::Unavailable { .. } | CellOutcome::StorageFailure { .. } => true,
        CellOutcome::Completed { .. }
        | CellOutcome::FailedAfterExecution { .. }
        | CellOutcome::Cancelled { .. } => false,
    }
}

pub fn name_placement_in_object_refusal(
    outcome: CellOutcome,
    executor_id: &str,
    generation: u64,
) -> CellOutcome {
    match outcome {
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ObjectInfrastructure(stage),
            diagnostic,
        } => CellOutcome::Unavailable {
            reason: CellUnavailableReason::ObjectInfrastructure(stage),
            diagnostic: format!("on executor {executor_id} generation {generation}: {diagnostic}"),
        },
        other => other,
    }
}

#[cfg(test)]
mod grant_binding_tests {
    use super::*;

    #[test]
    fn grant_binding_failure_retries_only_transient_failures_without_a_grant() {
        for (error, expected_retry) in [
            (
                GrantBindingError::Retry("branch busy".into()),
                Some("branch busy"),
            ),
            (GrantBindingError::Permanent("branch gone".into()), None),
        ] {
            let executed = grant_binding_failure(error);
            assert_eq!(executed.grant_binding_retry.as_deref(), expected_retry);
            assert!(matches!(
                executed.outcome,
                CellOutcome::Unavailable {
                    reason: CellUnavailableReason::Preparation,
                    ..
                }
            ));
            assert!(executed.grant_without_result.is_none());
            assert!(executed.abandoned_grant.is_none());
            assert!(executed.account.placement.is_none());
            assert!(executed.account.left_running.is_none());
        }
    }
}

// WHY: A missing terminal outcome must not retain its cause forever.
const RECENT_CANCEL_CAUSES: usize = 256;

#[derive(Default)]
pub struct CancelCauses {
    order: std::collections::VecDeque<RequestIdentity>,
    causes: HashMap<RequestIdentity, CancelCause>,
}

impl CancelCauses {
    pub fn record(&mut self, identity: RequestIdentity, cause: CancelCause) {
        if self.causes.contains_key(&identity) {
            return;
        }
        if self.order.len() >= RECENT_CANCEL_CAUSES {
            if let Some(evicted) = self.order.pop_front() {
                self.causes.remove(&evicted);
            }
        }
        self.causes.insert(identity.clone(), cause);
        self.order.push_back(identity);
    }

    pub fn take(&mut self, identity: &RequestIdentity) -> Option<CancelCause> {
        let cause = self.causes.remove(identity)?;
        self.order.retain(|recorded| recorded != identity);
        Some(cause)
    }

    pub fn preempted(&self, identity: &RequestIdentity) -> bool {
        matches!(self.causes.get(identity), Some(CancelCause::Preempted(_)))
    }
}

#[cfg(test)]
#[test]
fn the_first_cancel_cause_stands_and_the_ledger_stays_bounded() {
    let mut causes = CancelCauses::default();
    let first = ("first".to_string(), "attempt".to_string());
    causes.record(first.clone(), CancelCause::Superseded);
    causes.record(first.clone(), CancelCause::JobStopped);
    assert_eq!(causes.take(&first), Some(CancelCause::Superseded));
    assert_eq!(causes.take(&first), None);

    for index in 0..=RECENT_CANCEL_CAUSES {
        causes.record((index.to_string(), "a".into()), CancelCause::JobStopped);
    }
    assert_eq!(causes.causes.len(), RECENT_CANCEL_CAUSES);
    assert_eq!(causes.take(&("0".to_string(), "a".to_string())), None);
}

use crate::{
    connection::{executor_public_name, memory_brake_exists, process_fit, SelectedExecutor},
    placement_facts::ProcessFit,
    resource_profiles,
};
use cairn_common::executor_protocol::{
    MaterializationReadRequest, PlacementRejectionReason, ResidencyFence,
};
use std::time::Duration;
use tokio::time::Instant;

pub const RESIDENCY_RESPONSE_FLOOR_MS: u64 = 30_000;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MaterializationReadCandidate {
    pub executor_id: String,
    pub generation: u64,
    pub cell_id: String,
    pub materialization_generation: Option<String>,
    pub fence: ResidencyFence,
}
pub enum ResidencyGrantAnswer {
    Answered(Box<ResidencyResult>),
    Requeued,
    Gone(Box<CellOutcome>),
    LinkSilent,
    Rebound { generation: u64 },
}

impl<H> FleetRuntime<H> {
    pub fn select_materialization_read_candidate(
        &self,
        run_id: &str,
        job_id: &str,
        project_id: &str,
        repository: &cairn_common::executor_protocol::RepositoryIdentity,
        base_commit: &str,
    ) -> Result<MaterializationReadCandidate, MaterializationReadFailureKind> {
        let connections = self.connections.lock();
        let mut candidates = Vec::new();
        for (executor_id, connection) in connections.iter() {
            for cell in &connection.snapshot.cells {
                if cell.project_id != project_id
                    || cell.lifecycle
                        != cairn_common::executor_protocol::PersistentCellLifecycle::Active
                {
                    continue;
                }
                let Some(residency) = cell.residency.as_ref() else {
                    continue;
                };
                if residency.phase != cairn_common::executor_protocol::ResidencyPhase::Active
                    || residency.current_base_commit != base_commit
                    || residency.repository.identity() != *repository
                {
                    continue;
                }
                let holder_rank = match residency.holder {
                    ResidencyHolder::Job { .. } => 0u8,
                    ResidencyHolder::ProjectTerminals { .. } => 1,
                    ResidencyHolder::Workflow { .. } => 2,
                    ResidencyHolder::DevInstance { .. } => 3,
                    ResidencyHolder::BranchPreview { .. } => 4,
                    ResidencyHolder::Service { .. } => 5,
                };
                let owner_ref_matches = residency.owner_ref.as_ref().is_some_and(|owner| {
                    owner.project_id == project_id && owner.job_id.as_deref() == Some(job_id)
                });
                let holder_id = match &residency.holder {
                    ResidencyHolder::Job { job_id } => job_id.clone(),
                    ResidencyHolder::DevInstance { instance_id } => instance_id.clone(),
                    ResidencyHolder::ProjectTerminals { project_id } => project_id.clone(),
                    ResidencyHolder::Workflow { run_id } => run_id.clone(),
                    ResidencyHolder::Service { service_id } => service_id.clone(),
                    ResidencyHolder::BranchPreview { preview_id } => preview_id.clone(),
                };
                let holder_id_matches =
                    residency.owner_ref.is_none() && (holder_id == job_id || holder_id == run_id);
                if !owner_ref_matches && !holder_id_matches {
                    continue;
                }
                let specificity = if owner_ref_matches { 0u8 } else { 1u8 };
                candidates.push((
                    (
                        specificity,
                        holder_rank,
                        holder_id,
                        residency.holder.storage_key(),
                        executor_id,
                        &cell.cell_id,
                        &residency.incarnation_id,
                        cell.cell_epoch,
                        &cell.preparation_fingerprint,
                    ),
                    connection.generation,
                    &residency.holder,
                ));
            }
        }
        candidates.sort_by(|left, right| left.0.cmp(&right.0));
        let Some((selected, generation, holder)) = candidates.first() else {
            return Err(MaterializationReadFailureKind::NoActiveMaterializationLease);
        };
        if candidates
            .get(1)
            .is_some_and(|(next, _, _)| next == selected)
        {
            return Err(MaterializationReadFailureKind::MaterializationUnavailable);
        }
        let (_, _, _, _, executor_id, cell_id, incarnation_id, cell_epoch, fingerprint) = selected;
        Ok(MaterializationReadCandidate {
            executor_id: executor_id.to_string(),
            generation: *generation,
            cell_id: cell_id.to_string(),
            materialization_generation: Option::clone(fingerprint),
            fence: ResidencyFence {
                holder: ResidencyHolder::clone(holder),
                incarnation_id: incarnation_id.to_string(),
                cell_epoch: *cell_epoch,
            },
        })
    }

    pub async fn read_resident_materialization(
        &self,
        executor_id: &str,
        generation: u64,
        request: MaterializationReadRequest,
    ) -> MaterializationReadResult {
        let fail = |kind, diagnostic: &str| MaterializationReadResult::Failed {
            kind,
            diagnostic: diagnostic.to_string(),
        };
        let sender = {
            let connections = self.connections.lock();
            let Some(connection) = connections
                .get(executor_id)
                .filter(|connection| connection.generation == generation)
            else {
                return fail(
                    MaterializationReadFailureKind::MaterializationUnavailable,
                    "selected executor generation is unavailable",
                );
            };
            connection.sender.clone()
        };
        let correlation_id = uuid::Uuid::new_v4().to_string();
        let (tx, rx) = oneshot::channel();
        self.pending_materialization_reads.lock().unwrap().insert(
            correlation_id.clone(),
            PendingMaterializationRead {
                executor_id: executor_id.to_string(),
                generation,
                waiter: tx,
            },
        );
        if sender
            .send(ExecutorMessage::MaterializationReadRequest {
                correlation_id: correlation_id.clone(),
                request: request.clone(),
            })
            .is_err()
        {
            self.pending_materialization_reads
                .lock()
                .unwrap()
                .remove(&correlation_id);
            return fail(
                MaterializationReadFailureKind::MaterializationUnavailable,
                "executor connection closed during materialization read dispatch",
            );
        }
        let timeout = Duration::from_millis(
            request
                .deadline_unix_ms
                .saturating_sub(unix_time_ms())
                .max(1),
        );
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => fail(
                MaterializationReadFailureKind::MaterializationUnavailable,
                "executor dropped the materialization read response",
            ),
            Err(_) => {
                self.pending_materialization_reads
                    .lock()
                    .unwrap()
                    .remove(&correlation_id);
                fail(
                    MaterializationReadFailureKind::DeadlineExceeded,
                    "materialization read response deadline elapsed",
                )
            }
        }
    }

    pub async fn await_residency_grant(
        &self,
        entry_id: &str,
        response: &mut oneshot::Receiver<ResidencyResult>,
        entry_rx: &mut oneshot::Receiver<CellOutcome>,
        dispatched_generation: u64,
    ) -> ResidencyGrantAnswer {
        let mut deadline = Instant::now() + Duration::from_millis(RESIDENCY_RESPONSE_FLOOR_MS);
        let mut observed = Instant::now();
        loop {
            let Some(wake) = self.queue.wake_of(entry_id) else {
                return ResidencyGrantAnswer::Gone(Box::new(
                    entry_rx
                        .await
                        .unwrap_or_else(|_| executor_unavailable("acquisition cancelled".into())),
                ));
            };
            let notified = wake.notified();
            let connection_ready = self.connection_ready.notified();
            let binding = match self.queue.state_of(entry_id) {
                Some(queue::EntryState::Queued) => return ResidencyGrantAnswer::Requeued,
                Some(queue::EntryState::Claimed {
                    executor_id,
                    generation,
                    ..
                }) => (executor_id, generation),
                _ => {
                    return ResidencyGrantAnswer::Gone(Box::new(entry_rx.await.unwrap_or_else(
                        |_| executor_unavailable("acquisition cancelled".into()),
                    )));
                }
            };
            if binding.1 != dispatched_generation {
                return ResidencyGrantAnswer::Rebound {
                    generation: binding.1,
                };
            }
            let now = Instant::now();
            if self.residency_link_is_fresh(&binding.0, binding.1) {
                deadline += now.saturating_duration_since(observed);
            }
            observed = now;
            let remaining = deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                return ResidencyGrantAnswer::LinkSilent;
            }
            tokio::select! {
                result = &mut *response => {
                    // WHY: A requeued entry supersedes a result arriving from the revoked binding.
                    match self.queue.state_of(entry_id) {
                        Some(queue::EntryState::Queued) => return ResidencyGrantAnswer::Requeued,
                        Some(queue::EntryState::Claimed { .. }) => return ResidencyGrantAnswer::Answered(Box::new(result.unwrap_or_else(|_|
                            residency_core_failure(ResidencyFailureKind::Admission, "executor dropped the residency acquisition response", None)))),
                        _ => return ResidencyGrantAnswer::Gone(Box::new(entry_rx.await.unwrap_or_else(|_| executor_unavailable("acquisition cancelled".into())))),
                    }
                },
                outcome = &mut *entry_rx => return ResidencyGrantAnswer::Gone(Box::new(outcome.unwrap_or_else(|_| executor_unavailable("acquisition cancelled".into())))),
                _ = notified => {},
                _ = connection_ready => {},
                _ = tokio::time::sleep(remaining.min(Duration::from_millis(250))) => {},
            }
        }
    }

    pub async fn resident_command_misfit(
        &self,
        db: Arc<cairn_db::storage::LocalDb>,
        selected: &SelectedExecutor,
        project_id: &str,
        launch_command: Option<&str>,
    ) -> Option<String> {
        let context = selected.profile_context();
        self.learn_resident_kills(db.clone(), &selected.executor_id, &context)
            .await;
        let command = launch_command?;
        let class = cairn_common::executor_protocol::CellCommandClass::classify(command);
        let identity = resource_profiles::ad_hoc_identity(project_id, command, class);
        let suite = resource_profiles::suite_key(project_id, identity.as_ref(), class)?;
        let evidence = resource_profiles::resolve_process_demand(
            db,
            identity.as_ref(),
            Some(&suite),
            class,
            None,
            &context,
        )
        .await;
        let connections = self.connections.lock();
        let entry = connections.get(&selected.executor_id)?;
        // WHY: A terminal cannot move like a batch, so a measured misfit for its own suite is final.
        let own_suite = suite.split_once('/').map(|(_, name)| name);
        let reason = match process_fit(&evidence, entry)? {
            ProcessFit::Refused(reason) => reason,
            ProcessFit::Deferred(misfit) if misfit.suite.as_deref() == own_suite => {
                PlacementRejectionReason::ProcessTooLarge(misfit)
            }
            _ => return None,
        };
        Some(format!(
            "{} cannot run this terminal's command: {}. Nothing was started; run the command as a batch, which placement sends to a machine that can hold it and whose measurement then judges this command in a terminal, or start the terminal on such a machine.",
            executor_public_name(entry),
            reason.describe()
        ))
    }

    pub async fn learn_resident_kills(
        &self,
        db: Arc<cairn_db::storage::LocalDb>,
        executor_id: &str,
        context: &resource_profiles::ProfileContext,
    ) {
        let (kills, memory_brake): (
            Vec<(
                String,
                cairn_common::executor_protocol::OomKillReport,
                Option<u64>,
            )>,
            bool,
        ) = {
            let connections = self.connections.lock();
            let Some(entry) = connections.get(executor_id) else {
                return;
            };
            let memory_brake = memory_brake_exists(entry);
            let total = entry
                .health
                .machine
                .memory
                .value()
                .map(|memory| memory.total_bytes);
            let kills = entry
                .health
                .memory_record
                .oom_kills
                .iter()
                .filter(|kill| {
                    unix_time_ms().saturating_sub(kill.killed_at_unix_ms)
                        <= resource_profiles::RESIDENT_KILL_LEARNING_HORIZON_MS
                })
                .filter_map(|kill| {
                    if !matches!(
                        kill.owner,
                        Some(cairn_common::executor_protocol::LiveUsageSubject::Resident { .. })
                    ) {
                        return None;
                    }
                    let suite = resource_profiles::suite_key(
                        kill.project_id.as_deref()?,
                        None,
                        kill.command_class?,
                    )?;
                    Some((suite, kill.clone(), total))
                })
                .collect();
            (kills, memory_brake)
        };
        for (suite, kill, total) in kills {
            resource_profiles::observe_suite_kill(
                db.clone(),
                &suite,
                context,
                &kill,
                total,
                memory_brake,
            )
            .await;
        }
    }

    pub fn residency_link_is_fresh(&self, executor_id: &str, generation: u64) -> bool {
        self.connections
            .lock()
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
            .is_some_and(|entry| link_silence_ms(entry, unix_time_ms()).is_none())
    }
}

use crate::connection::{link_deadline_evidence, ExecutorConnectionState};
use cairn_common::executor_protocol::{
    ExecutorSubstrateEvidence, ExecutorSubstrateState, EXECUTOR_PROGRESS_FRESHNESS_MS,
};
pub enum LinkBoundResponse<T> {
    Answered(T),
    Dropped,
    LinkSilent,
}
pub fn selected_link_dispatch_error(
    connections: &HashMap<String, ExecutorConnectionState>,
    selected: &SelectedExecutor,
    now_unix_ms: u64,
) -> Option<String> {
    let Some(current) = connections.get(&selected.executor_id) else {
        return Some(format!(
            "selected executor {} disconnected before residency dispatch (selected connection generation {})",
            selected.executor_id, selected.generation
        ));
    };
    if current.generation != selected.generation {
        return Some(format!(
            "selected executor {} reconnected before residency dispatch (selected connection generation {}, current generation {}); the old generation is fenced",
            selected.executor_id, selected.generation, current.generation
        ));
    }
    if current.sender.is_closed() {
        return Some(format!(
            "selected executor {} closed connection generation {} before residency dispatch",
            selected.executor_id, selected.generation
        ));
    }
    link_silence_ms(current, now_unix_ms).map(|silence_ms| {
        format!(
            "selected executor {} connection generation {} became stale before residency dispatch: no progress for {}ms (liveness bound {}ms)",
            selected.executor_id,
            selected.generation,
            silence_ms,
            EXECUTOR_PROGRESS_FRESHNESS_MS
        )
    })
}
pub struct ResidencyDispatchGuard<'a, H> {
    pub pool: &'a FleetRuntime<H>,
    pub correlation_id: String,
    pub route: Option<ResidencyRoute>,
    pub authority: Option<(
        Arc<cairn_core_base::object_plane::ObjectPlaneState>,
        String,
        String,
        String,
        u64,
    )>,
}
impl<H> Drop for ResidencyDispatchGuard<'_, H> {
    fn drop(&mut self) {
        self.pool
            .pending_residency
            .lock()
            .unwrap()
            .remove(&self.correlation_id);
        if let Some(route) = &self.route {
            self.pool.clear_pending_residency_route(route);
        }
        if let Some((plane, request_id, attempt_id, executor_id, generation)) = &self.authority {
            plane.revoke_request(request_id, attempt_id, executor_id, *generation);
        }
    }
}

pub struct PreparedResidencyDispatch {
    pub selected: SelectedExecutor,
    pub executor_config: cairn_common::executor_protocol::ResidencyRuntimeConfig,
    pub operation: cairn_common::executor_protocol::ResidencyOperation,
    pub admission_request: Option<cairn_common::executor_protocol::CellRequest>,
    pub object_request: Option<cairn_common::executor_protocol::CellRequest>,
    pub object_plane: Option<Arc<cairn_core_base::object_plane::ObjectPlaneState>>,
}

impl<H> FleetRuntime<H> {
    pub async fn await_link_bound_response<T>(
        &self,
        mut rx: oneshot::Receiver<T>,
        executor_id: &str,
        generation: u64,
    ) -> LinkBoundResponse<T> {
        let silence_budget = Duration::from_millis(RESIDENCY_RESPONSE_FLOOR_MS);
        let mut watchdog_deadline = Instant::now() + silence_budget;
        let mut last_observed_at = Instant::now();
        loop {
            let notified = self.connection_ready.notified();
            let now = Instant::now();
            if self.residency_link_is_fresh(executor_id, generation) {
                watchdog_deadline += now.saturating_duration_since(last_observed_at);
            }
            last_observed_at = now;
            let remaining = watchdog_deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                return LinkBoundResponse::LinkSilent;
            }
            tokio::select! {
                result = &mut rx => return match result {
                    Ok(value) => LinkBoundResponse::Answered(value),
                    Err(_) => LinkBoundResponse::Dropped,
                },
                _ = tokio::time::sleep(remaining.min(Duration::from_millis(250))) => {}
                _ = notified => {}
            }
        }
    }

    pub fn request_substrate_hold(
        &self,
        executor_id: &str,
        generation: u64,
        request_id: &str,
        attempt_id: &str,
    ) -> Option<ExecutorSubstrateEvidence> {
        let connections = self.connections.lock();
        let entry = connections
            .get(executor_id)
            .filter(|entry| entry.generation == generation)?;
        if let Some(execution) = entry.snapshot.executing_requests.iter().find(|execution| {
            execution.request_id == request_id && execution.attempt_id == attempt_id
        }) {
            return Some(ExecutorSubstrateEvidence::without_queue(
                ExecutorSubstrateState::ExecutionRunning,
                execution.started_at_unix_ms,
                entry.last_progress_unix_ms,
            ));
        }
        if let Some(evidence) = entry
            .snapshot
            .in_flight_residency_operations
            .get(request_id)
        {
            return Some(evidence.clone());
        }
        if link_silence_ms(entry, unix_time_ms()).is_some() {
            return None;
        }
        entry.snapshot.substrate_state.clone().or_else(|| {
            entry
                .snapshot
                .queued_requests
                .iter()
                .find(|queued| queued.request_id == request_id)
                .map(|queued| {
                    queued.substrate_hold.clone().unwrap_or_else(|| {
                        let queue_position = entry
                            .snapshot
                            .queued_requests
                            .iter()
                            .position(|candidate| candidate.request_id == request_id)
                            .map(|position| position + 1);
                        ExecutorSubstrateEvidence {
                            state: ExecutorSubstrateState::CapacityBusy,
                            since_unix_ms: queued.queued_at_unix_ms,
                            last_progress_unix_ms: entry.last_progress_unix_ms,
                            diagnostic: Some(
                                "executor reported queue membership before its admission reason"
                                    .into(),
                            ),
                            queue_depth: Some(entry.snapshot.queued_requests.len()),
                            queue_position,
                            active_cell_count: Some(entry.snapshot.executing_requests.len()),
                            oldest_running_started_at_unix_ms: entry
                                .snapshot
                                .executing_requests
                                .iter()
                                .map(|request| request.started_at_unix_ms)
                                .min(),
                        }
                    })
                })
        })
    }

    pub fn executor_deadline_evidence(
        &self,
        executor_id: &str,
        generation: u64,
    ) -> ExecutorSubstrateEvidence {
        let connections = self.connections.lock();
        let Some(entry) = connections
            .get(executor_id)
            .filter(|entry| entry.generation == generation)
        else {
            let now = unix_time_ms();
            return ExecutorSubstrateEvidence::without_queue(
                ExecutorSubstrateState::ConnectedStalled,
                now,
                now,
            );
        };
        let evidence = entry.snapshot.substrate_state.clone().unwrap_or_else(|| {
            ExecutorSubstrateEvidence::without_queue(
                ExecutorSubstrateState::ConnectedStalled,
                entry.last_progress_unix_ms,
                entry.last_progress_unix_ms,
            )
        });
        link_deadline_evidence(entry, unix_time_ms(), evidence)
    }

    pub fn attach_object_route(
        &self,
        host: &dyn crate::host::ResidencyHost,
        request: &cairn_common::executor_protocol::CellRequest,
        selected: &SelectedExecutor,
        message: &mut ExecutorMessage,
    ) -> Option<cairn_core_base::object_plane::PendingObjectRoute> {
        if selected.colocated {
            return None;
        }
        let routes = match message {
            ExecutorMessage::Granted { object_routes, .. }
            | ExecutorMessage::ResidencyRequest { object_routes, .. } => object_routes,
            _ => return None,
        };
        let pending =
            host.issue_object_route(request, &selected.executor_id, selected.generation, routes)?;
        // WHY: An optional mirror route must not make a valid launch exceed its frame limit.
        if crate::admission_policy::validate_launch_frame(message).is_err() {
            match message {
                ExecutorMessage::Granted { object_routes, .. }
                | ExecutorMessage::ResidencyRequest { object_routes, .. } => object_routes.clear(),
                _ => unreachable!(),
            }
            return None;
        }
        Some(pending)
    }

    fn address_residency_result(
        &self,
        executor_id: &str,
        mut result: ResidencyResult,
    ) -> ResidencyResult {
        if let ResidencyResult::State { cell } = &mut result {
            cell.executor_id = executor_id.to_string();
            cell.executor_display_name = Some(self.executor_name_for_text(executor_id));
        }
        result
    }

    pub async fn dispatch_prepared_residency(
        &self,
        orch: &dyn crate::host::ResidencyHost,
        input: PreparedResidencyDispatch,
    ) -> ResidencyResult {
        use cairn_common::executor_protocol::ResidencyOperation;
        let PreparedResidencyDispatch {
            selected,
            executor_config,
            operation,
            admission_request,
            object_request,
            object_plane,
        } = input;
        let dispatch_error = {
            let connections = self.connections.lock();
            selected_link_dispatch_error(&connections, &selected, unix_time_ms())
        };
        if let Some(diagnostic) = dispatch_error {
            return residency_core_failure(ResidencyFailureKind::Admission, diagnostic, None);
        }
        if let ResidencyOperation::StartProcess { process, kind, .. } = &operation {
            if process.needs_external_program_support(kind)
                && !selected.capabilities.external_program_residents
            {
                return residency_core_failure(
                    ResidencyFailureKind::InvalidState,
                    format!(
                        "nothing was sent to {}: its cairn-exec is too old to run a program from outside Cairn; update that executor",
                        self.executor_name_for_text(&selected.executor_id)
                    ),
                    None,
                );
            }
            if let Err(diagnostic) = orch.validate_resident_start(process) {
                return residency_core_failure(
                    ResidencyFailureKind::InvalidState,
                    diagnostic,
                    None,
                );
            }
        }
        let correlation_id = uuid::Uuid::new_v4().to_string();
        let mut message = ExecutorMessage::ResidencyRequest {
            correlation_id: correlation_id.clone(),
            config: executor_config,
            operation,
            granted_entry_id: None,
            object_routes: Vec::new(),
        };
        if let Err(diagnostic) = crate::admission_policy::validate_launch_frame(&message) {
            return residency_core_failure(
                ResidencyFailureKind::InvalidDeclaration,
                diagnostic,
                None,
            );
        }
        let operation = match &message {
            ExecutorMessage::ResidencyRequest { operation, .. } => operation,
            _ => unreachable!("the preflighted residency operation is immutable"),
        };
        let (tx, rx) = oneshot::channel();
        self.pending_residency.lock().unwrap().insert(
            correlation_id.clone(),
            PendingLifetimeResult {
                executor_id: selected.executor_id.clone(),
                generation: selected.generation,
                waiter: tx,
                granted_entry_id: None,
            },
        );
        let dispatch = ResidencyDispatchGuard {
            pool: self,
            correlation_id: correlation_id.clone(),
            route: None,
            authority: object_request.as_ref().zip(object_plane.as_ref()).map(
                |(request, plane)| {
                    (
                        plane.clone(),
                        request.request_id.clone(),
                        request.attempt_id.clone(),
                        selected.executor_id.clone(),
                        selected.generation,
                    )
                },
            ),
        };
        if let (Some(request), Some(plane)) = (&object_request, &object_plane) {
            plane.authorize_request(request, &selected.executor_id, selected.generation);
        }
        if let ResidencyOperation::StartProcess {
            fence,
            process_key,
            process,
            ..
        } = &operation
        {
            self.resident_output.lock().unwrap().declare_stdout_framing(
                &selected.executor_id,
                &fence.holder.storage_key(),
                process_key,
                process.stdout_framing,
            );
        }
        if let ResidencyOperation::StartProcess { process, .. } = &operation {
            if let Some(grant) = &process.node_scratch {
                orch.object_plane().scratch.authorize(
                    &selected.executor_id,
                    selected.generation,
                    &grant.scratch_id,
                );
            }
        }
        let relayed_start = match &operation {
            ResidencyOperation::StartProcess {
                process_key,
                process,
                ..
            } if process.relay.is_some() => {
                let grant = process.relay.as_ref().expect("guarded above");
                if let Err(diagnostic) = self.resident_relays().bind(
                    &grant.relay_id,
                    &selected.executor_id,
                    selected.generation,
                ) {
                    self.pending_residency
                        .lock()
                        .unwrap()
                        .remove(&correlation_id);
                    return residency_core_failure(
                        ResidencyFailureKind::InvalidState,
                        diagnostic,
                        None,
                    );
                }
                Some((grant.relay_id.clone(), process_key.clone()))
            }
            ResidencyOperation::StopProcess { fence, process_key } => {
                self.resident_relays()
                    .revoke_process(&fence.holder, process_key);
                None
            }
            ResidencyOperation::Release { fence } => {
                self.resident_relays().revoke_holder(&fence.holder);
                None
            }
            _ => None,
        };
        let new_admission = matches!(
            &operation,
            ResidencyOperation::Acquire { .. } | ResidencyOperation::StartProcess { .. }
        );
        let object_route = object_request
            .as_ref()
            .and_then(|request| self.attach_object_route(orch, request, &selected, &mut message));
        let sent = if new_admission {
            self.send_new_admission(
                &selected,
                admission_request
                    .as_ref()
                    .expect("new admissions carry placement identity"),
                true,
                message,
            )
            .map_err(|refusal| {
                let kind = if refusal.invalid_launch {
                    ResidencyFailureKind::InvalidDeclaration
                } else {
                    ResidencyFailureKind::Admission
                };
                (kind, refusal.diagnostic)
            })
        } else {
            selected.sender.send(message).map_err(|_| {
                (
                    ResidencyFailureKind::Admission,
                    "executor connection closed while sending residency operation".to_string(),
                )
            })
        };
        if let Err((kind, diagnostic)) = sent {
            self.pending_residency
                .lock()
                .unwrap()
                .remove(&correlation_id);
            return residency_core_failure(kind, diagnostic, None);
        }
        if let Some(route) = object_route {
            route.delivered(&orch.object_plane());
        }
        let result = match self
            .await_link_bound_response(rx, &selected.executor_id, selected.generation)
            .await
        {
            LinkBoundResponse::Answered(result) => result,
            LinkBoundResponse::Dropped => residency_core_failure(
                ResidencyFailureKind::Admission,
                "executor dropped the residency operation response",
                None,
            ),
            LinkBoundResponse::LinkSilent => {
                self.pending_residency
                    .lock()
                    .unwrap()
                    .remove(&correlation_id);
                let substrate =
                    self.executor_deadline_evidence(&selected.executor_id, selected.generation);
                let diagnostic =
                    self.residency_silence_diagnostic(&selected.executor_id, selected.generation);
                residency_core_failure(
                    ResidencyFailureKind::Admission,
                    diagnostic.clone(),
                    Some(CellOutcome::Unavailable {
                        reason: CellUnavailableReason::Deadline {
                            host_pressure: None,
                            substrate: Some(substrate),
                        },
                        diagnostic,
                    }),
                )
            }
        };
        let result = self.address_residency_result(&selected.executor_id, result);
        self.record_residency_result(&selected.executor_id, selected.generation, &result);
        if let Some((relay_id, process_key)) = relayed_start {
            let started = match &result {
                ResidencyResult::State { cell } => cell
                    .occupancy
                    .processes
                    .get(&process_key)
                    .map(|process| process.generation),
                _ => None,
            };
            let mut relays = self.resident_relays();
            match started {
                Some(generation) => relays.learn_generation(&relay_id, generation),
                None => relays.revoke(&relay_id),
            }
        }
        drop(dispatch);
        result
    }
}

use crate::{connection::selected_executor, host::ResidencyHost, residency_store::ResidencyRoute};
use cairn_common::executor_protocol::{
    CellRequest, ExecutorConfig, ResidencyAcquireRequest, ResidencyOperation,
    ResidencyRuntimeConfig,
};

pub struct AcquisitionDispatch<'a> {
    pub selected: &'a SelectedExecutor,
    pub placement: &'a CellRequest,
    pub request: &'a CellRequest,
    pub acquisition: &'a ResidencyAcquireRequest,
    pub entry_id: &'a str,
    pub route: ResidencyRoute,
    pub config: &'a ExecutorConfig,
    pub object_plane: &'a Arc<cairn_core_base::object_plane::ObjectPlaneState>,
    pub needs_objects: bool,
}

pub struct GrantedAcquisition<'a, H> {
    pub guard: ResidencyDispatchGuard<'a, H>,
    pub receiver: oneshot::Receiver<ResidencyResult>,
}

impl<H> FleetRuntime<H> {
    pub fn dispatch_acquisition(
        &self,
        orch: &dyn ResidencyHost,
        input: AcquisitionDispatch<'_>,
    ) -> Result<Option<GrantedAcquisition<'_, H>>, Box<ResidencyResult>> {
        let AcquisitionDispatch {
            selected,
            placement,
            request,
            acquisition,
            entry_id,
            route,
            config,
            object_plane,
            needs_objects,
        } = input;
        let correlation_id = uuid::Uuid::new_v4().to_string();
        let mut dispatch = ResidencyDispatchGuard {
            pool: self,
            correlation_id: correlation_id.clone(),
            route: Some(route.clone()),
            authority: None,
        };
        if let Err(error) = self.reserve_pending_residency_route(route) {
            return Err(Box::new(residency_core_failure(
                ResidencyFailureKind::Persistence,
                format!("persist pending residency route authority: {error}"),
                None,
            )));
        }
        let (tx, rx) = oneshot::channel();
        self.pending_residency.lock().unwrap().insert(
            correlation_id.clone(),
            PendingLifetimeResult {
                executor_id: selected.executor_id.clone(),
                generation: selected.generation,
                waiter: tx,
                granted_entry_id: Some(entry_id.to_owned()),
            },
        );
        match self.queue.state_of(entry_id) {
            Some(queue::EntryState::Queued) => {
                drop(dispatch);
                return Ok(None);
            }
            Some(queue::EntryState::Claimed {
                executor_id,
                generation,
                ..
            }) if executor_id == selected.executor_id && generation == selected.generation => {}
            _ => {
                return Err(Box::new(residency_core_failure(
                    ResidencyFailureKind::Admission,
                    "residency acquisition claim changed before its grant",
                    None,
                )));
            }
        }
        // WHY: Persist the route before issuing authority; the dispatch guard revokes authority on every exit.
        if needs_objects {
            dispatch.authority = Some((
                object_plane.clone(),
                request.request_id.clone(),
                request.attempt_id.clone(),
                selected.executor_id.clone(),
                selected.generation,
            ));
            object_plane.authorize_request(request, &selected.executor_id, selected.generation);
        }
        let mut message = ExecutorMessage::ResidencyRequest {
            correlation_id,
            config: ResidencyRuntimeConfig::Install(config.clone()),
            operation: ResidencyOperation::Acquire {
                request: Box::new(acquisition.clone()),
            },
            granted_entry_id: Some(entry_id.to_owned()),
            object_routes: Vec::new(),
        };
        let object_route = self.attach_object_route(orch, request, selected, &mut message);
        if let Err(refusal) = self.send_new_admission(selected, placement, false, message) {
            drop(object_route);
            drop(dispatch);
            if matches!(
                self.queue.state_of(entry_id),
                Some(queue::EntryState::Queued)
            ) {
                return Ok(None);
            }
            if refusal.no_room {
                return Err(Box::new(residency_core_failure(
                    ResidencyFailureKind::Admission,
                    refusal.diagnostic.clone(),
                    Some(unsent_grant_outcome(*refusal)),
                )));
            }
            return Err(Box::new(residency_core_failure(
                ResidencyFailureKind::Admission,
                "executor connection closed while granting residency acquisition",
                None,
            )));
        }
        if let Some(route) = object_route {
            route.delivered(object_plane);
        }

        Ok(Some(GrantedAcquisition {
            guard: dispatch,
            receiver: rx,
        }))
    }

    pub fn redispatch_rebound_acquisition(
        &self,
        (orch, request): (&dyn ResidencyHost, &CellRequest),
        dispatch: &mut ResidencyDispatchGuard<'_, H>,
        entry_id: &str,
        (executor_id, generation): (&str, u64),
        acquisition: &ResidencyAcquireRequest,
        config: &ExecutorConfig,
    ) -> Option<oneshot::Receiver<ResidencyResult>> {
        let selected = {
            let connections = self.connections.lock();
            connections
                .get(executor_id)
                .filter(|entry| entry.generation == generation)
                .map(selected_executor)
        }?;
        let correlation_id = uuid::Uuid::new_v4().to_string();
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = self.pending_residency.lock().unwrap();
            pending.remove(&dispatch.correlation_id);
            pending.insert(
                correlation_id.clone(),
                PendingLifetimeResult {
                    executor_id: executor_id.to_owned(),
                    generation,
                    waiter: tx,
                    granted_entry_id: Some(entry_id.to_owned()),
                },
            );
        }
        dispatch.correlation_id = correlation_id.clone();
        // WHY: The guard must revoke the generation that inherited the claim.
        if let Some(authority) = dispatch.authority.as_mut() {
            authority.4 = generation;
        }
        log::info!(
            "executor_id={executor_id} generation={generation} asking the returning machine to converge on claimed acquisition {entry_id}"
        );
        // WHY: A refused send leaves the waiter for reconciliation on the next link.
        let mut message = ExecutorMessage::ResidencyRequest {
            correlation_id,
            config: ResidencyRuntimeConfig::Install(config.clone()),
            operation: ResidencyOperation::Acquire {
                request: Box::new(acquisition.clone()),
            },
            granted_entry_id: None,
            object_routes: Vec::new(),
        };
        let route = self.attach_object_route(orch, request, &selected, &mut message);
        if selected.sender.send(message).is_ok() {
            if let Some(route) = route {
                route.delivered(&orch.object_plane());
            }
        }
        Some(rx)
    }
}

pub struct AcquisitionSettlement<'a> {
    pub entry_id: &'a str,
    pub selected: &'a SelectedExecutor,
    pub request: &'a CellRequest,
    pub placement: &'a CellRequest,
    pub acquisition: &'a ResidencyAcquireRequest,
    pub config: &'a ExecutorConfig,
}

pub enum AcquisitionAnswer {
    Requeued,
    Failed(Box<ResidencyResult>),
    Settled {
        result: Box<ResidencyResult>,
        retry: Option<String>,
    },
}

impl<H> FleetRuntime<H> {
    pub async fn settle_acquisition(
        &self,
        host: &dyn ResidencyHost,
        mut granted: GrantedAcquisition<'_, H>,
        input: AcquisitionSettlement<'_>,
        entry_rx: &mut oneshot::Receiver<CellOutcome>,
    ) -> AcquisitionAnswer {
        let AcquisitionSettlement {
            entry_id,
            selected,
            request,
            placement,
            acquisition,
            config,
        } = input;
        let mut dispatched_generation = selected.generation;
        loop {
            match self
                .await_residency_grant(
                    entry_id,
                    &mut granted.receiver,
                    entry_rx,
                    dispatched_generation,
                )
                .await
            {
                ResidencyGrantAnswer::Rebound { generation } => {
                    if let Some(receiver) = self.redispatch_rebound_acquisition(
                        (host, request),
                        &mut granted.guard,
                        entry_id,
                        (&selected.executor_id, generation),
                        acquisition,
                        config,
                    ) {
                        granted.receiver = receiver;
                    }
                    dispatched_generation = generation;
                }
                ResidencyGrantAnswer::Requeued => return AcquisitionAnswer::Requeued,
                ResidencyGrantAnswer::Gone(outcome) => {
                    return AcquisitionAnswer::Failed(Box::new(residency_core_failure(
                        ResidencyFailureKind::Admission,
                        "execution environment acquisition left the queue",
                        Some(*outcome),
                    )));
                }
                ResidencyGrantAnswer::LinkSilent => {
                    return AcquisitionAnswer::Failed(Box::new(residency_core_failure(
                        ResidencyFailureKind::Admission,
                        self.residency_silence_diagnostic(
                            &selected.executor_id,
                            selected.generation,
                        ),
                        Some(CellOutcome::Unavailable {
                            reason: CellUnavailableReason::Deadline {
                                host_pressure: None,
                                substrate: Some(self.executor_deadline_evidence(
                                    &selected.executor_id,
                                    selected.generation,
                                )),
                            },
                            diagnostic: self.residency_silence_diagnostic(
                                &selected.executor_id,
                                selected.generation,
                            ),
                        }),
                    )));
                }
                ResidencyGrantAnswer::Answered(result) => {
                    let another_remains = matches!(*result, ResidencyResult::Failed { .. })
                        && self.home_candidate_remains(placement, &selected.executor_id);
                    let (result, withdrawn) = self.withdraw_refusing_home(
                        &acquisition.holder,
                        selected,
                        crate::eligibility::PlacementScope::of(placement).targeted()
                            && !another_remains,
                        *result,
                    );
                    let result = self.address_residency_result(&selected.executor_id, result);
                    self.record_residency_result(
                        &selected.executor_id,
                        dispatched_generation,
                        &result,
                    );
                    drop(granted.guard);
                    let retry = match &result {
                        ResidencyResult::Failed { diagnostic, .. }
                            if withdrawn && another_remains =>
                        {
                            Some(diagnostic.clone())
                        }
                        _ => None,
                    };
                    return AcquisitionAnswer::Settled {
                        result: Box::new(result),
                        retry,
                    };
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CellStanding {
    Preparing {
        on: String,
        preparation: cairn_common::executor_protocol::PreparingCellRequest,
    },
    Placed {
        on: String,
        started_at_ms: Option<u64>,
    },
    Unplaced {
        since_ms: u64,
        wait: String,
    },
}

impl<H> FleetRuntime<H> {
    pub fn claimed_executor_of(&self, request_id: &str) -> Option<String> {
        let (attempt_id, _, _) = self.queue.attempt_binding_of(request_id)?;
        self.queue
            .claimed_binding_of(&(request_id.to_string(), attempt_id))
            .map(|(executor_id, _)| executor_id)
    }
    pub fn observed_preparation(
        &self,
        request_id: &str,
    ) -> Option<(
        String,
        cairn_common::executor_protocol::PreparingCellRequest,
    )> {
        let (attempt_id, _, _) = self.queue.attempt_binding_of(request_id)?;
        let (executor_id, generation) = self
            .queue
            .claimed_binding_of(&(request_id.to_string(), attempt_id.clone()))?;
        let preparation = {
            let connections = self.connections.lock();
            let snapshot = &connections
                .get(&executor_id)
                .filter(|entry| entry.generation == generation)?
                .snapshot;
            let this_attempt = |id: &str, attempt: &str| id == request_id && attempt == attempt_id;
            if snapshot
                .executing_requests
                .iter()
                .any(|executing| this_attempt(&executing.request_id, &executing.attempt_id))
            {
                return None;
            }
            snapshot
                .preparing_requests
                .iter()
                .find(|preparing| this_attempt(&preparing.request_id, &preparing.attempt_id))?
                .clone()
        };
        Some((self.executor_name_for_text(&executor_id), preparation))
    }
    fn observed_start(&self, request_id: &str) -> Option<u64> {
        let (attempt_id, _, _) = self.queue.attempt_binding_of(request_id)?;
        let (executor_id, generation) = self
            .queue
            .claimed_binding_of(&(request_id.to_string(), attempt_id.clone()))?;
        let connections = self.connections.lock();
        connections
            .get(&executor_id)
            .filter(|entry| entry.generation == generation)?
            .snapshot
            .executing_requests
            .iter()
            .find(|executing| {
                executing.request_id == request_id && executing.attempt_id == attempt_id
            })
            .map(|executing| executing.started_at_unix_ms)
    }
    pub fn snapshot_standing(
        &self,
        executor_id: &str,
        generation: u64,
        key: &RequestIdentity,
    ) -> Option<CellStanding> {
        let found = {
            let connections = self.connections.lock();
            let snapshot = &connections
                .get(executor_id)
                .filter(|entry| entry.generation == generation)?
                .snapshot;
            let this = |request: &str, attempt: &str| request == key.0 && attempt == key.1;
            if let Some(executing) = snapshot
                .executing_requests
                .iter()
                .find(|executing| this(&executing.request_id, &executing.attempt_id))
            {
                Ok(executing.started_at_unix_ms)
            } else {
                Err(snapshot
                    .preparing_requests
                    .iter()
                    .find(|preparing| this(&preparing.request_id, &preparing.attempt_id))?
                    .clone())
            }
        };
        let on = self.executor_name_for_text(executor_id);
        Some(match found {
            Ok(started) => CellStanding::Placed {
                on,
                started_at_ms: Some(started),
            },
            Err(preparation) => CellStanding::Preparing { on, preparation },
        })
    }
    pub fn cell_standing(
        &self,
        request_id: &str,
        unplaced_account: impl FnOnce() -> Option<(u64, String)>,
    ) -> Option<CellStanding> {
        if let Some((on, preparation)) = self.observed_preparation(request_id) {
            return Some(CellStanding::Preparing { on, preparation });
        }
        if let Some(executor_id) = self.claimed_executor_of(request_id) {
            return Some(CellStanding::Placed {
                on: self.executor_name_for_text(&executor_id),
                started_at_ms: self.observed_start(request_id),
            });
        }
        unplaced_account().map(|(since_ms, wait)| CellStanding::Unplaced { since_ms, wait })
    }
    pub fn observed_home_checkout(
        &self,
        request_id: &str,
    ) -> Option<(
        String,
        cairn_common::executor_protocol::FinishingCellRequest,
    )> {
        use cairn_common::executor_protocol::FinishingPhase;
        let observations: Vec<_> = self
            .connections
            .lock()
            .iter()
            .flat_map(|(executor_id, entry)| {
                entry
                    .snapshot
                    .finishing_requests
                    .iter()
                    .filter(|finishing| {
                        finishing.request_id == request_id
                            && finishing.phase == FinishingPhase::JobEnvironmentCheckout
                    })
                    .map(|finishing| (executor_id.clone(), finishing.clone()))
            })
            .collect();
        let (executor_id, finishing) = observations
            .into_iter()
            .find(|(_, finishing)| !self.replaced_attempt(request_id, &finishing.attempt_id))?;
        Some((self.executor_name_for_text(&executor_id), finishing))
    }
    pub fn link_generation(&self, executor_id: &str) -> Option<u64> {
        self.connections
            .lock()
            .get(executor_id)
            .map(|entry| entry.generation)
    }
    pub fn replaced_attempt(&self, request_id: &str, attempt_id: &str) -> bool {
        self.queue
            .attempt_identity_of(request_id)
            .is_some_and(|(_, current)| current != attempt_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestReport {
    Unknown { awaiting: Vec<String> },
    Held { executor_id: String },
    Completed(Box<cairn_common::executor_protocol::CellCompletion>),
    Gone { inventoried: bool },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReportedAttempt {
    pub executor_id: String,
    pub generation: u64,
    pub identity: RequestIdentity,
}

impl<H> FleetRuntime<H> {
    pub fn request_report(&self, request_id: &str, holder: Option<&str>) -> RequestReport {
        let restoring = self.link_restoration() == crate::placement::LinkRestoration::Restoring;
        let enrollment_known = self.enrolled_remotes_loaded();
        let away: Vec<(String, String)> = self
            .unattached_enrolled_remotes()
            .into_iter()
            .map(|remote| (remote.executor_id, remote.name))
            .collect();
        let holder_may_report = holder.is_some_and(|holder| {
            holder == COLOCATED_EXECUTOR_ID || !enrollment_known || self.is_enrolled_remote(holder)
        });
        let connections = self.connections.lock();
        let reported = |entry: &ExecutorConnectionState| {
            entry.snapshots_received >= 1 && !(entry.colocated && restoring)
        };
        let mut completed = None;
        for (executor_id, connection) in connections.iter().filter(|(_, entry)| reported(entry)) {
            let snapshot = &connection.snapshot;
            let held = snapshot
                .granted_attempts
                .iter()
                .any(|attempt| attempt.request_id == request_id)
                || snapshot
                    .executing_requests
                    .iter()
                    .any(|executing| executing.request_id == request_id)
                || snapshot
                    .queued_requests
                    .iter()
                    .any(|queued| queued.request_id == request_id)
                || snapshot.cells.iter().any(|cell| {
                    cell.occupancy
                        .command
                        .as_ref()
                        .is_some_and(|command| command.request_id == request_id)
                });
            if held {
                return RequestReport::Held {
                    executor_id: executor_id.clone(),
                };
            }
            if completed.is_none() {
                completed = snapshot
                    .recent_completions
                    .iter()
                    .find(|completion| completion.request_id == request_id)
                    .cloned();
            }
        }
        if let Some(completion) = completed {
            return RequestReport::Completed(Box::new(completion));
        }
        if let Some(holder) = holder {
            return match connections.get(holder) {
                Some(entry) if reported(entry) => RequestReport::Gone { inventoried: true },
                Some(entry) => RequestReport::Unknown {
                    awaiting: vec![executor_public_name(entry)],
                },
                None if !holder_may_report => RequestReport::Gone { inventoried: false },
                None => RequestReport::Unknown {
                    awaiting: vec![away
                        .iter()
                        .find(|(executor_id, _)| executor_id == holder)
                        .map(|(_, name)| name.clone())
                        .unwrap_or_else(|| {
                            if holder == COLOCATED_EXECUTOR_ID {
                                cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME.to_string()
                            } else {
                                holder.to_string()
                            }
                        })],
                },
            };
        }
        let mut awaiting: Vec<String> = away.into_iter().map(|(_, name)| name).collect();
        if restoring && !connections.contains_key(COLOCATED_EXECUTOR_ID) {
            awaiting.push(cairn_common::executor_protocol::LOCAL_EXECUTOR_NAME.to_string());
        }
        awaiting.extend(
            connections
                .values()
                .filter(|entry| !reported(entry))
                .map(executor_public_name),
        );
        if enrollment_known && awaiting.is_empty() && !connections.is_empty() {
            RequestReport::Gone { inventoried: true }
        } else {
            RequestReport::Unknown { awaiting }
        }
    }

    pub fn cancel_reported_attempts(&self, request_id: &str) -> usize {
        let granted: Vec<ReportedAttempt> = self
            .connections
            .lock()
            .iter()
            .flat_map(|(executor_id, entry)| {
                entry
                    .snapshot
                    .granted_attempts
                    .iter()
                    .filter(|attempt| attempt.request_id == request_id)
                    .map(|attempt| ReportedAttempt {
                        executor_id: executor_id.clone(),
                        generation: entry.generation,
                        identity: (attempt.request_id.clone(), attempt.attempt_id.clone()),
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        granted
            .iter()
            .filter(|attempt| self.cancel_reported_attempt(attempt))
            .count()
    }

    pub fn cancel_reported_attempt(&self, attempt: &ReportedAttempt) -> bool {
        let (request_id, attempt_id) = attempt.identity.clone();
        self.send_to(
            &attempt.executor_id,
            attempt.generation,
            ExecutorMessage::Cancel {
                request_id,
                attempt_id,
            },
        )
        .is_ok()
    }

    // WHY: `granted_attempts` also lists an attempt whose commands have ended and whose result
    // waits for its acknowledgement, which a Cancel has nothing left to stop.
    pub fn attempts_at_work(&self) -> Vec<ReportedAttempt> {
        let connections = self.connections.lock();
        let mut attempts = Vec::new();
        for (executor_id, entry) in connections.iter() {
            let snapshot = &entry.snapshot;
            let identities: HashSet<RequestIdentity> =
                snapshot
                    .executing_requests
                    .iter()
                    .filter(|request| request.adopted.is_none())
                    .map(|request| (request.request_id.clone(), request.attempt_id.clone()))
                    .chain(
                        snapshot.preparing_requests.iter().map(|request| {
                            (request.request_id.clone(), request.attempt_id.clone())
                        }),
                    )
                    .chain(
                        snapshot.queued_requests.iter().map(|request| {
                            (request.request_id.clone(), request.attempt_id.clone())
                        }),
                    )
                    .collect();
            attempts.extend(identities.into_iter().map(|identity| ReportedAttempt {
                executor_id: executor_id.clone(),
                generation: entry.generation,
                identity,
            }));
        }
        attempts
    }

    pub fn machine_last_running(&self, leader: &RequestIdentity) -> Option<String> {
        self.connections
            .lock()
            .values()
            .find(|entry| {
                entry.snapshot.executing_requests.iter().any(|execution| {
                    execution.request_id == leader.0 && execution.attempt_id == leader.1
                })
            })
            .map(executor_public_name)
    }

    pub fn claim_binding(&self, request_id: &str, attempt_id: &str) -> Option<(String, u64)> {
        self.queue
            .claim_binding_of(&(request_id.to_string(), attempt_id.to_string()))
    }

    pub fn set_adopting(&self, request_ids: HashSet<String>) {
        *self.adopting.lock().unwrap() = request_ids;
    }
}

pub trait WithdrawalHost: Send + Sync {
    fn keeps_withdrawn_attempt(
        &self,
        identity: &RequestIdentity,
        granted_to: Option<&str>,
        claimed_by: Option<(&str, u64)>,
        stopped_at: Option<u64>,
    ) -> bool;
}
pub struct EntryDropGuard<'a, H> {
    pub runtime: &'a FleetRuntime<H>,
    pub host: &'a dyn WithdrawalHost,
    pub request_id: String,
    pub attempt_id: String,
    pub entry_id: String,
    pub granted_to: Option<String>,
    pub cause: Option<WithdrawalCause>,
    pub armed: bool,
}
pub enum WithdrawalCause {
    RunnerStopped(u64),
    ClaimedAttemptSilent(String),
}
pub fn withdraw_claim(selected: &SelectedExecutor, entry_id: &str) {
    let _ = selected.sender.send(ExecutorMessage::Lost {
        entry_id: entry_id.to_owned(),
    });
}

impl<H> EntryDropGuard<'_, H> {
    pub fn disarm(&mut self) {
        self.armed = false;
    }
}

impl<H> Drop for EntryDropGuard<'_, H> {
    fn drop(&mut self) {
        // WHY: a residency acquisition retries unplaced under one deterministic
        // request id, so forgetting on every drop restates every rejection on
        // every retry; the reporter prunes idle keys itself.
        if self.granted_to.is_some() {
            let request_id = &self.request_id;
            self.runtime
                .placement_rejection_log
                .lock()
                .unwrap()
                .forget(|(rejected, _)| rejected == request_id);
        }
        if !self.armed {
            return;
        }
        let identity = (self.request_id.clone(), self.attempt_id.clone());
        let claimed_by = self.runtime.queue.claimed_binding_of(&identity);
        let phase = self
            .runtime
            .withdrawal_phase(&identity, self.granted_to.as_deref());
        let stopped_at = match &self.cause {
            Some(WithdrawalCause::RunnerStopped(at)) => Some(*at),
            Some(WithdrawalCause::ClaimedAttemptSilent(_)) => None,
            None => self.runtime.runner_stop.at(),
        };
        let cause = match (&self.cause, stopped_at) {
            (Some(WithdrawalCause::ClaimedAttemptSilent(progress_gap)), _) => format!(
                "withdrawn: {progress_gap}, so the runner stopped waiting while it was {phase}"
            ),
            (_, Some(stopped_at)) => format!(
                "withdrawn: this runner began shutting down at {} while the request was {phase}",
                describe_runner_stop(stopped_at)
            ),
            (_, None) => format!(
                "withdrawn: the caller awaiting this request went away while it was {phase}"
            ),
        };
        self.runtime
            .queue
            .withdraw(&identity, cause, unix_time_ms());
        if self.host.keeps_withdrawn_attempt(
            &identity,
            self.granted_to.as_deref(),
            claimed_by
                .as_ref()
                .map(|(id, generation)| (id.as_str(), *generation)),
            stopped_at,
        ) {
            return;
        }
        if let Some((executor_id, generation)) = claimed_by {
            let message = if self.granted_to.as_deref() == Some(executor_id.as_str()) {
                ExecutorMessage::Cancel {
                    request_id: self.request_id.clone(),
                    attempt_id: self.attempt_id.clone(),
                }
            } else {
                ExecutorMessage::Lost {
                    entry_id: self.entry_id.clone(),
                }
            };
            let _ = self.runtime.send_to(&executor_id, generation, message);
        }
    }
}

impl<H> FleetRuntime<H> {
    pub fn withdrawal_phase(&self, identity: &RequestIdentity, granted_to: Option<&str>) -> String {
        let state = self
            .queue
            .with_entry_by_identity(identity, |entry| entry.state.clone());
        match state {
            None => "not held in the queue".to_string(),
            Some(queue::EntryState::Queued) => "waiting to be placed".to_string(),
            Some(queue::EntryState::Offered { executor_id, .. }) => {
                format!("offered to {}", self.executor_name_for_text(&executor_id))
            }
            Some(queue::EntryState::Claimed { executor_id, .. }) => {
                let name = self.executor_name_for_text(&executor_id);
                if granted_to == Some(executor_id.as_str()) {
                    format!("running on {name}")
                } else {
                    format!("claimed by {name}")
                }
            }
        }
    }
}
pub fn describe_runner_stop(stopped_at_unix_ms: u64) -> String {
    cairn_platform::clock::stamp_millis_with_seconds(stopped_at_unix_ms as i64)
        .unwrap_or_else(|| format!("unix ms {stopped_at_unix_ms}"))
}

impl<H> FleetRuntime<H> {
    pub fn handle_execution_response(
        &self,
        executor_id: &str,
        generation: u64,
        message: ExecutorMessage,
        refused: impl FnOnce(Vec<String>),
        machine_facts_posted: impl FnOnce(&str),
    ) -> bool {
        match message {
            ExecutorMessage::PreStartCancelled { nonce, cancelled } => {
                let key = (executor_id.to_string(), generation, nonce);
                if let Some(waiter) = self.pre_start_cancellations.lock().unwrap().remove(&key) {
                    let _ = waiter.send(cancelled);
                }
                false
            }
            ExecutorMessage::TransfersReauthorized {
                request_id,
                attempt_id,
                transfers,
            } => {
                let waiter = self
                    .reauthorizations
                    .lock()
                    .unwrap()
                    .remove(&(request_id.clone(), attempt_id.clone()));
                match waiter {
                    Some(waiter) => {
                        let _ = waiter.send(transfers);
                    }
                    None => log::warn!(
                        "executor_id={executor_id} reauthorized the transfers of request {request_id} attempt {attempt_id}, which nothing here is waiting for"
                    ),
                }
                false
            }

            // WHY: The local room forgets a released hold at once, but a shared
            // lifetime charge waits for this acknowledgment.
            ExecutorMessage::HeadroomReleased { entry_id } => {
                self.shared_headroom_released(&entry_id, executor_id, generation);
                false
            }
            ExecutorMessage::Claim { entry_id } => {
                let verdict = self
                    .queue
                    .claim(&entry_id, executor_id, generation, unix_time_ms());
                self.answer_claim(&entry_id, executor_id, generation, verdict, refused);
                self.offer_answered(executor_id, generation, machine_facts_posted);
                false
            }
            ExecutorMessage::Decline {
                entry_id,
                reason,
                detail,
                disk,
            } => {
                self.counters.refusal();
                let executor = self
                    .executor_public_name(executor_id)
                    .unwrap_or_else(|| executor_id.to_string());
                let line = format!(
                    "executor_id={executor_id} executor={executor} declined entry {entry_id} ({reason:?}): {}{}",
                    detail.as_deref().unwrap_or("no detail"),
                    disk.as_ref()
                        .map(|disk| format!("; {}", queue::disk_decline_summary(disk)))
                        .unwrap_or_default()
                );
                // WHY: A parked request is re-asked whenever the machine announces
                // newer room, so the same answer can repeat for as long as a hold
                // lasts. A refusal after a grant is not proof that nothing ran.
                let recorded = self.queue.decline(
                    &entry_id,
                    executor_id,
                    generation,
                    reason,
                    detail,
                    disk,
                    unix_time_ms(),
                );
                match recorded {
                    queue::DeclineRecord::Recorded { repeat: false } => log::info!("{line}"),
                    queue::DeclineRecord::Recorded { repeat: true } => log::debug!("{line}"),
                    queue::DeclineRecord::Stale => {
                        log::debug!("{line} (the entry had moved on; ignored)")
                    }
                }
                if matches!(recorded, queue::DeclineRecord::Recorded { .. }) {
                    self.shared_offer_refused(&entry_id, executor_id, generation);
                    let room_seq = self
                        .connections
                        .lock()
                        .get(executor_id)
                        .filter(|entry| entry.generation == generation)
                        .and_then(|entry| entry.room.as_ref().map(|room| room.seq));
                    if let Some(room_seq) = room_seq {
                        self.queue
                            .note_decline_room(&entry_id, executor_id, room_seq);
                    }
                    self.dispatcher_declined(&entry_id, executor_id, refused);
                }
                self.offer_answered(executor_id, generation, machine_facts_posted);
                false
            }

            ExecutorMessage::ResidencyResponse {
                correlation_id,
                result,
            } => {
                let pending = self
                    .pending_residency
                    .lock()
                    .unwrap()
                    .remove(&correlation_id);
                if let Some(pending) = pending {
                    if pending.executor_id != executor_id || pending.generation != generation {
                        self.pending_residency
                            .lock()
                            .unwrap()
                            .insert(correlation_id, pending);
                        return false;
                    }
                    if pending.granted_entry_id.as_deref().is_some_and(|entry_id| {
                        !matches!(self.queue.state_of(entry_id), Some(queue::EntryState::Claimed {
                            executor_id: ref bound, generation: bound_generation, ..
                        }) if bound == executor_id && bound_generation == generation)
                    }) {
                        return false;
                    }
                    let _ = pending.waiter.send(result);
                }
                false
            }
            ExecutorMessage::MaterializationReadResponse {
                correlation_id,
                result,
            } => {
                let pending = self
                    .pending_materialization_reads
                    .lock()
                    .unwrap()
                    .remove(&correlation_id);
                if let Some(pending) = pending {
                    if pending.executor_id != executor_id || pending.generation != generation {
                        self.pending_materialization_reads
                            .lock()
                            .unwrap()
                            .insert(correlation_id, pending);
                        return false;
                    }
                    let _ = pending.waiter.send(result);
                }
                false
            }
            ExecutorMessage::MemoryDiagnosticResponse {
                correlation_id,
                result,
            } => {
                let mut pending = self.pending_memory_diagnostic.lock().unwrap();
                if pending.get(&correlation_id).is_some_and(|request| {
                    executor_id == COLOCATED_EXECUTOR_ID && request.generation == generation
                }) {
                    if let Some(request) = pending.remove(&correlation_id) {
                        let _ = request.waiter.send(result);
                    }
                }
                false
            }
            ExecutorMessage::ProcessTreeAdoptionResponse {
                correlation_id,
                result,
            } => {
                let mut pending = self.pending_tree_adoption.lock().unwrap();
                if pending.get(&correlation_id).is_some_and(|request| {
                    executor_id == COLOCATED_EXECUTOR_ID && request.generation == generation
                }) {
                    if let Some(request) = pending.remove(&correlation_id) {
                        let _ = request.waiter.send(result);
                    }
                }
                false
            }
            ExecutorMessage::RuntimePolicyResponse {
                correlation_id,
                result,
            } => {
                let pending = self.pending_policy.lock().unwrap().remove(&correlation_id);
                if let Some(pending) = pending {
                    if pending.executor_id != executor_id || pending.generation != generation {
                        self.pending_policy
                            .lock()
                            .unwrap()
                            .insert(correlation_id, pending);
                        return false;
                    }
                    let _ = pending.waiter.send(result);
                }
                false
            }
            ExecutorMessage::DrainModeResponse {
                correlation_id,
                result,
            } => {
                let pending = self.pending_drain.lock().unwrap().remove(&correlation_id);
                if let Some(pending) = pending {
                    if pending.executor_id != executor_id || pending.generation != generation {
                        self.pending_drain
                            .lock()
                            .unwrap()
                            .insert(correlation_id, pending);
                        return false;
                    }
                    let _ = pending.waiter.send(result);
                }
                false
            }
            ExecutorMessage::DeploymentReport {
                command_id,
                deployment,
                phase,
            } => {
                self.deliver_deployment_report(
                    executor_id,
                    generation,
                    command_id,
                    deployment,
                    phase,
                );
                false
            }
            ExecutorMessage::WeightHoldings {
                files,
                refs,
                local,
                roots,
            } => {
                self.record_weight_holdings(executor_id, files, refs, local, roots);
                false
            }
            ExecutorMessage::InferenceWitnessResponse {
                request_id,
                nonce,
                generation: reported_generation,
                result,
            } => {
                if reported_generation == generation {
                    self.deliver_inference_witness(
                        executor_id,
                        generation,
                        request_id,
                        nonce,
                        result,
                    );
                }
                false
            }
            ExecutorMessage::BlobGrantsAck {
                correlation_id,
                accepted,
                serving,
            } => {
                self.deliver_blob_ack(&correlation_id, accepted, serving);
                false
            }
            ExecutorMessage::AdapterStaged {
                request_id,
                outcome,
            } => {
                self.deliver_adapter_staged(executor_id, generation, &request_id, outcome);
                false
            }
            ExecutorMessage::PeerSourceFailed {
                holder,
                file,
                reason,
            } => {
                self.note_peer_source_failed(executor_id, holder, file, reason);
                false
            }
            _ => false,
        }
    }
    pub fn answer_claim(
        &self,
        entry_id: &str,
        executor_id: &str,
        generation: u64,
        verdict: queue::ClaimVerdict,
        refused: impl FnOnce(Vec<String>),
    ) {
        match verdict {
            queue::ClaimVerdict::Granted => self.dispatcher_claimed(entry_id, executor_id, refused),
            queue::ClaimVerdict::Lost => {
                let _ = self.send_to(
                    executor_id,
                    generation,
                    ExecutorMessage::Lost {
                        entry_id: entry_id.into(),
                    },
                );
            }
            queue::ClaimVerdict::Deferred => {}
        }
    }

    pub fn offer_answered(
        &self,
        executor_id: &str,
        generation: u64,
        machine_facts_posted: impl FnOnce(&str),
    ) {
        let cleared = self
            .connections
            .lock()
            .get_mut(executor_id)
            .filter(|entry| entry.generation == generation)
            .and_then(|entry| {
                entry.offer_answers += 1;
                entry.offer_silence.take()
            });
        if let Some(silence) = cleared {
            log::info!(
                "executor_id={executor_id} generation={generation} answered an offer; its unanswered-offer cooldown (strike {}) is cleared",
                silence.strikes
            );
            machine_facts_posted(executor_id);
        }
    }
}

#[derive(Clone, Debug)]
pub struct UnboundResult {
    pub executor_id: String,
    pub machine: String,
    pub request_id: String,
    pub attempt_id: String,
    pub outcome: CellOutcome,
}

pub fn outcome_matches(outcome: &CellOutcome, request_id: &str, attempt_id: &str) -> bool {
    match outcome {
        CellOutcome::Completed {
            request_id: r,
            attempt_id: a,
            ..
        }
        | CellOutcome::FailedAfterExecution {
            request_id: r,
            attempt_id: a,
            ..
        }
        | CellOutcome::StorageFailure {
            request_id: r,
            attempt_id: a,
            ..
        }
        | CellOutcome::Cancelled {
            request_id: r,
            attempt_id: a,
        } => r == request_id && a == attempt_id,
        CellOutcome::Unavailable { .. } => true,
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    fn receive_execution_result(
        self: &Arc<Self>,
        scrub_outcome: impl Fn(&mut CellOutcome),
        executor_id: &str,
        generation: u64,
        request_id: String,
        attempt_id: String,
        mut outcome: CellOutcome,
    ) -> bool {
        if !outcome_matches(&outcome, &request_id, &attempt_id) {
            return false;
        }
        let key = (request_id, attempt_id);
        if self.operator_act_executor(&key).as_deref() == Some(executor_id) {
            scrub_outcome(&mut outcome);
            if let CellOutcome::Completed { metadata, .. } = &mut outcome {
                let connections = self.connections.lock();
                let Some(connection) = connections.get(executor_id) else {
                    return false;
                };
                metadata.executor_id = connection.identity.executor_id.clone();
                metadata.executor_device_id = connection.identity.device_id.clone();
                metadata.executor_connection_generation = connection.generation;
                metadata.executor_protocol_version = self.queue.placed_protocol_of(&key);
            }
            self.hold_operator_act_result(&key, executor_id, &outcome);
            if self.queue.binding_of(&key).is_none() {
                return false;
            }
        }
        if self.queue.binding_of(&key).is_none()
            && self.is_direct_check_result(&key, executor_id)
            && self
                .link_generation(executor_id)
                .is_some_and(|current| current >= generation)
        {
            self.receive_direct_check_result(&key, executor_id);
            return false;
        }
        if self.adoption_owner(&key).is_some()
            && self
                .check_claim(&key)
                .is_some_and(|claim| claim.executor_id == executor_id)
            && self.queue.binding_of(&key).is_none()
        {
            scrub_outcome(&mut outcome);
            self.hold_check_adoption(UnboundResult {
                executor_id: executor_id.to_owned(),
                machine: self.executor_name_for_text(executor_id),
                request_id: key.0,
                attempt_id: key.1,
                outcome,
            });
            return false;
        }
        let binding = self.queue.binding_of(&key);
        let bound_generation = match &binding {
            Some((bound, bound_generation))
                if bound == executor_id && *bound_generation >= generation =>
            {
                *bound_generation
            }
            _ => {
                let bound = match binding {
                    Some((bound, bound_generation)) => {
                        format!("it is bound to {bound} at generation {bound_generation}")
                    }
                    None => "no binding in this runner process holds it".to_string(),
                };
                log::info!(
                    "result of request {} attempt {} from executor_id={executor_id} generation {generation} is not this process's to settle ({bound}); offering it for adoption",
                    key.0,
                    key.1,
                );
                scrub_outcome(&mut outcome);
                let machine = self.executor_name_for_text(executor_id);
                self.offer_unbound_result(UnboundResult {
                    executor_id: executor_id.to_string(),
                    machine,
                    request_id: key.0,
                    attempt_id: key.1,
                    outcome,
                });
                return false;
            }
        };
        if bound_generation != generation {
            log::info!(
                "executor_id={executor_id} result of request {} attempt {} arrived on replaced generation {generation}; settling it against generation {bound_generation}, which carries the claim",
                key.0,
                key.1,
            );
        }
        let _ = self.settle_runner_contexts_for_request(&key.0, &key.1);
        scrub_outcome(&mut outcome);
        if let CellOutcome::Completed { metadata, .. } = &mut outcome {
            let canonical = self
                .connections
                .lock()
                .get(executor_id)
                .filter(|connection| connection.generation == bound_generation)
                .map(|connection| {
                    (
                        connection.identity.executor_id.clone(),
                        connection.identity.device_id.clone(),
                    )
                });
            let Some((canonical_id, device_id)) = canonical else {
                log::warn!(
                    "discarded the result of request {} attempt {} from executor_id={executor_id} generation {generation}: generation {bound_generation}, which carries the claim, is no longer that machine's link",
                    key.0,
                    key.1,
                );
                return false;
            };
            metadata.executor_id = canonical_id;
            metadata.executor_device_id = device_id;
            metadata.executor_connection_generation = bound_generation;
            metadata.executor_protocol_version = self.queue.placed_protocol_of(&key);
        }
        self.shared_attempt_ended(&key, executor_id, bound_generation);
        let direct = self.is_direct_check_result(&key, executor_id);
        if direct {
            self.receive_direct_check_result(&key, executor_id);
        }
        self.queue.settle(
            &key,
            Some((executor_id, bound_generation)),
            queue::TerminalState::Completed,
            outcome,
            unix_time_ms(),
        );
        if !direct {
            self.acknowledge_settled_result(executor_id, &key);
        }
        false
    }
}

type PreStartCancellationKey = (String, u64, uuid::Uuid);
pub(crate) type PreStartCancellations =
    std::collections::HashMap<PreStartCancellationKey, oneshot::Sender<bool>>;

struct PreStartCancellationWait<'a> {
    pending: &'a std::sync::Mutex<PreStartCancellations>,
    key: PreStartCancellationKey,
}

impl Drop for PreStartCancellationWait<'_> {
    fn drop(&mut self) {
        self.pending.lock().unwrap().remove(&self.key);
    }
}

pub(crate) type ReauthorizationWaiter =
    oneshot::Sender<Vec<cairn_common::executor_protocol::ReauthorizedTransfer>>;

#[derive(Default)]
pub(crate) struct UnboundResults {
    sink: Option<tokio::sync::mpsc::UnboundedSender<UnboundResult>>,
    // WHY: Adoption must see pending results before any acknowledgment can retire them.
    pending: Vec<UnboundResult>,
}

impl<H> FleetRuntime<H> {
    pub fn install_unbound_result_sink(
        &self,
        sink: tokio::sync::mpsc::UnboundedSender<UnboundResult>,
    ) {
        let mut results = self.unbound_results.lock().unwrap();
        for result in std::mem::take(&mut results.pending) {
            let _ = sink.send(result);
        }
        results.sink = Some(sink);
    }

    pub fn offer_unbound_result(&self, result: UnboundResult) {
        let mut results = self.unbound_results.lock().unwrap();
        let result = match results.sink.as_ref() {
            Some(sink) => match sink.send(result) {
                Ok(()) => return,
                Err(tokio::sync::mpsc::error::SendError(result)) => result,
            },
            None => result,
        };
        results.sink = None;
        results.pending.push(result);
    }

    pub async fn cancel_before_start(
        &self,
        executor_id: &str,
        generation: u64,
        identity: &RequestIdentity,
    ) -> Result<bool, String> {
        let nonce = uuid::Uuid::new_v4();
        let key = (executor_id.to_string(), generation, nonce);
        let (tx, rx) = oneshot::channel();
        self.pre_start_cancellations
            .lock()
            .unwrap()
            .insert(key.clone(), tx);
        let _wait = PreStartCancellationWait {
            pending: &self.pre_start_cancellations,
            key,
        };
        self.send_to(
            executor_id,
            generation,
            ExecutorMessage::CancelPreStart {
                nonce,
                request_id: identity.0.clone(),
                attempt_id: identity.1.clone(),
            },
        )?;
        tokio::time::timeout(std::time::Duration::from_secs(5), rx)
            .await
            .ok()
            .and_then(Result::ok)
            .ok_or_else(|| "the executor did not confirm pre-start cancellation".to_string())
    }

    pub fn reauthorize_transfers(
        &self,
        executor_id: &str,
        generation: u64,
        request_id: &str,
        attempt_id: &str,
    ) -> Result<oneshot::Receiver<Vec<cairn_common::executor_protocol::ReauthorizedTransfer>>, String>
    {
        let key = (request_id.to_string(), attempt_id.to_string());
        let (tx, rx) = oneshot::channel();
        self.reauthorizations
            .lock()
            .unwrap()
            .insert(key.clone(), tx);
        if let Err(error) = self.send_to(
            executor_id,
            generation,
            ExecutorMessage::ReauthorizeTransfers {
                request_id: key.0.clone(),
                attempt_id: key.1.clone(),
            },
        ) {
            self.reauthorizations.lock().unwrap().remove(&key);
            return Err(error);
        }
        Ok(rx)
    }
}

impl<H> FleetRuntime<H> {
    fn durable_waiting_request_ids(&self, executor_id: &str) -> Vec<String> {
        let mut ids = self.operator_act_request_ids(executor_id);
        ids.extend(
            self.check_claims_for_machine(executor_id)
                .into_iter()
                .map(|(key, _)| key.0),
        );
        ids
    }

    pub fn waiting_request_ids(&self, executor_id: &str, generation: u64) -> Vec<String> {
        // WHY: Release the placing lock before taking the queue lock.
        let reserved = self.reserved_on_link(executor_id, generation);
        let mut ids = self
            .queue
            .waiting_request_ids(executor_id, generation, &reserved);
        ids.extend(self.adopting.lock().unwrap().iter().cloned());
        ids.extend(self.durable_waiting_request_ids(executor_id));
        ids.sort();
        ids.dedup();
        ids
    }

    pub fn report_waiting_requests(&self, executor_id: &str, generation: u64) {
        let request_ids = self.waiting_request_ids(executor_id, generation);
        let _ = self.send_to(
            executor_id,
            generation,
            ExecutorMessage::WaitingRequests {
                request_ids,
                shared_memory_ack: self.shared_memory_settlement_ack(executor_id, generation),
                shared_memory_tracking: Some(self.shared_memory_tracking(executor_id)),
            },
        );
    }

    pub(crate) fn send_result_ack_frame(
        &self,
        executor_id: &str,
        request_id: &str,
        attempt_id: &str,
        before_send: impl FnOnce(),
    ) {
        let Some(generation) = self.link_generation(executor_id) else {
            return;
        };
        before_send();
        if let Err(error) = self.send_to(
            executor_id,
            generation,
            ExecutorMessage::ResultAck {
                request_id: request_id.to_string(),
                attempt_id: attempt_id.to_string(),
            },
        ) {
            log::info!(
                "could not acknowledge request {request_id} attempt {attempt_id} to executor_id={executor_id}: {error}; it will resend"
            );
        }
    }
}

use crate::placement_state::{CheckDispatchDecline, CheckDispatchPhase};
#[derive(Clone, Copy)]
pub struct LeaderPreparation {
    pub since_unix_ms: u64,
    pub last_progress_unix_ms: u64,
}

impl<H> FleetRuntime<H> {
    pub(crate) fn request_dispatch_state(
        &self,
        identity: &RequestIdentity,
    ) -> Option<(CheckDispatchPhase, Option<String>)> {
        let queued = self.queue.with_entry_by_identity(identity, |entry| {
            (
                entry.state.clone(),
                entry.queued_at_unix_ms(),
                (entry.id.clone(), entry.declined.clone()),
                entry
                    .request
                    .owner
                    .as_ref()
                    .and_then(crate::occupancy::describe_owner),
            )
        });
        let (phase, owner) = match queued {
            Some((
                queue::EntryState::Claimed {
                    executor_id,
                    at_unix_ms,
                    generation,
                },
                _,
                _,
                owner,
            )) => (
                CheckDispatchPhase::Running {
                    executor_name: self.executor_name_for_text(&executor_id),
                    slot: self
                        .connections
                        .lock()
                        .get(&executor_id)
                        .filter(|entry| entry.generation == generation)
                        .and_then(|entry| {
                            entry
                                .snapshot
                                .executing_requests
                                .iter()
                                .find(|execution| {
                                    execution.request_id == identity.0
                                        && execution.attempt_id == identity.1
                                        && execution.adopted.is_none()
                                })
                                .map(|execution| execution.cell_id.clone())
                        }),
                    since_unix_ms: at_unix_ms,
                },
                owner,
            ),
            Some((state, since_unix_ms, (entry_id, raw_declines), owner)) => {
                let now = unix_time_ms();
                let placement =
                    self.placement_account(&entry_id, &raw_declines, state.executor_id(), now);
                let takes_room_on = self.room_taken_first_on(identity, now, || {
                    self.purposes.lock().unwrap().main_cadence_holders()
                });
                let turn = (!takes_room_on.is_empty())
                    .then(|| crate::eligibility::describe_room_taken_first(&takes_room_on));
                let mut declines: Vec<_> = raw_declines
                    .into_iter()
                    .map(|(executor_id, decline)| {
                        CheckDispatchDecline::from_entry(
                            &self.executor_name_for_text(&executor_id),
                            &decline,
                        )
                    })
                    .collect();
                declines.sort_by(|a, b| {
                    b.at_unix_ms
                        .cmp(&a.at_unix_ms)
                        .then_with(|| a.executor_name.cmp(&b.executor_name))
                });
                (
                    CheckDispatchPhase::Placing {
                        since_unix_ms,
                        declines,
                        placement,
                        turn,
                    },
                    owner,
                )
            }
            None => {
                let preparing = self
                    .preparing_leaders
                    .lock()
                    .unwrap()
                    .get(identity)
                    .copied()?;
                let since_unix_ms = preparing.since_unix_ms;
                let phase = match self.run_ahead_of(identity) {
                    Some(ahead) => CheckDispatchPhase::AwaitingWithdrawnRun {
                        since_unix_ms,
                        executor_name: self
                            .queue
                            .claimed_binding_of(&ahead)
                            .map(|(executor_id, _)| self.executor_name_for_text(&executor_id)),
                    },
                    None => CheckDispatchPhase::Preparing { since_unix_ms },
                };
                (phase, None)
            }
        };
        Some((phase, owner))
    }
}

impl<H> FleetRuntime<H> {
    pub fn leader_substrate_hold(
        &self,
        leader: &RequestIdentity,
    ) -> Option<ExecutorSubstrateEvidence> {
        let owner = self.queue.binding_of(leader);
        if let Some((executor_id, generation)) = owner {
            if let Some(hold) =
                self.request_substrate_hold(&executor_id, generation, &leader.0, &leader.1)
            {
                return Some(hold);
            }
        }
        if let Some(preparing) = self
            .preparing_leaders
            .lock()
            .unwrap()
            .get(leader)
            .copied()
            .filter(|preparing| {
                unix_time_ms().saturating_sub(preparing.last_progress_unix_ms)
                    <= EXECUTOR_PROGRESS_FRESHNESS_MS
            })
        {
            return Some(ExecutorSubstrateEvidence::without_queue(
                ExecutorSubstrateState::DispatchPreparing,
                preparing.since_unix_ms,
                preparing.last_progress_unix_ms,
            ));
        }
        self.colocated_substrate().filter(|evidence| {
            unix_time_ms().saturating_sub(evidence.last_progress_unix_ms)
                <= EXECUTOR_PROGRESS_FRESHNESS_MS
        })
    }

    pub fn leader_deadline_evidence(
        &self,
        leader: Option<&RequestIdentity>,
    ) -> ExecutorSubstrateEvidence {
        let Some(leader) = leader else {
            let now = unix_time_ms();
            return ExecutorSubstrateEvidence::without_queue(
                ExecutorSubstrateState::ConnectedStalled,
                now,
                now,
            );
        };
        let owner = self.queue.binding_of(leader);
        let Some((executor_id, generation)) = owner else {
            return self.colocated_substrate().map_or_else(
                || {
                    let now = unix_time_ms();
                    ExecutorSubstrateEvidence::without_queue(
                        ExecutorSubstrateState::ConnectedStalled,
                        now,
                        now,
                    )
                },
                |evidence| {
                    crate::connection::substrate_deadline_evidence(
                        unix_time_ms(),
                        evidence.last_progress_unix_ms,
                        evidence,
                    )
                },
            );
        };
        let connections = self.connections.lock();
        let Some(entry) = connections
            .get(&executor_id)
            .filter(|entry| entry.generation == generation)
        else {
            drop(connections);
            return self.executor_deadline_evidence(&executor_id, generation);
        };
        let queued = entry
            .snapshot
            .queued_requests
            .iter()
            .find(|queued| queued.request_id == leader.0);
        let evidence = queued
            .and_then(|queued| queued.substrate_hold.clone())
            .unwrap_or_else(|| {
                let queue_position = entry
                    .snapshot
                    .queued_requests
                    .iter()
                    .position(|queued| queued.request_id == leader.0)
                    .map(|position| position + 1);
                let oldest_running_started_at_unix_ms = entry
                    .snapshot
                    .executing_requests
                    .iter()
                    .map(|request| request.started_at_unix_ms)
                    .min();
                ExecutorSubstrateEvidence {
                    state: ExecutorSubstrateState::CapacityBusy,
                    since_unix_ms: oldest_running_started_at_unix_ms
                        .or_else(|| queued.map(|queued| queued.queued_at_unix_ms))
                        .unwrap_or(entry.last_progress_unix_ms),
                    last_progress_unix_ms: entry.last_progress_unix_ms,
                    diagnostic: None,
                    queue_depth: Some(entry.snapshot.queued_requests.len()),
                    queue_position,
                    active_cell_count: Some(entry.snapshot.executing_requests.len()),
                    oldest_running_started_at_unix_ms,
                }
            });
        link_deadline_evidence(entry, unix_time_ms(), evidence)
    }
}

impl<H> FleetRuntime<H> {
    pub async fn await_claimed_result(
        &self,
        key: &RequestIdentity,
        granted_at_unix_ms: u64,
        mut rx: oneshot::Receiver<CellOutcome>,
    ) -> ClaimedWait {
        if self.owns_operator_act(key) {
            return match rx.await {
                Ok(outcome) => ClaimedWait::Answered(Box::new(outcome)),
                Err(_) => ClaimedWait::ChannelClosed,
            };
        }
        let mut watch = ClaimedAttemptWatch::granted_at(granted_at_unix_ms);
        loop {
            let bound_ms = self.claimed_attempt_silence.get();
            let now = unix_time_ms();
            let silence = self
                .claimed_attempt_account(key, now)
                .and_then(|account| watch.observe(account, now, bound_ms));
            if let Some(silence) = silence {
                // WHY: A result that lands between the silence read and verdict must win.
                return match rx.try_recv() {
                    Ok(outcome) => ClaimedWait::Answered(Box::new(outcome)),
                    Err(oneshot::error::TryRecvError::Closed) => ClaimedWait::ChannelClosed,
                    Err(oneshot::error::TryRecvError::Empty) => ClaimedWait::Silent(silence),
                };
            }
            let poll = Duration::from_millis((bound_ms / 8).clamp(10, CLAIMED_ATTEMPT_POLL_MS));
            tokio::select! {
                biased;
                result = &mut rx => {
                    return match result {
                        Ok(outcome) => ClaimedWait::Answered(Box::new(outcome)),
                        Err(_) => ClaimedWait::ChannelClosed,
                    };
                }
                _ = tokio::time::sleep(poll) => {}
            }
        }
    }

    pub async fn send_command_grant(
        &self,
        orch: &dyn crate::host::FleetHost,
        object_plane: &Arc<cairn_core_base::object_plane::ObjectPlaneState>,
        selected: &SelectedExecutor,
        admission_request: &cairn_common::executor_protocol::CellRequest,
        mut message: ExecutorMessage,
    ) -> Result<(), Box<crate::runtime::AdmissionSendError>> {
        let context = match &message {
            ExecutorMessage::Granted { batch, .. } => batch
                .as_ref()
                .and_then(|batch| batch.runner_context_id.as_deref()),
            _ => unreachable!("command admission requires a grant"),
        };
        let capture = context.and_then(|id| {
            self.runner_contexts
                .lock()
                .unwrap()
                .get(id)
                .and_then(|entry| entry.context.output.lock().unwrap().capture.clone())
        });
        // WHY: An executor may return output before the grant sender observes success.
        let mut capture_gate = match &capture {
            Some(capture) => Some(capture.lock().await),
            None => None,
        };
        if let Some(gate) = &mut capture_gate {
            gate.prepare_grant(orch).await;
        }
        let object_route =
            self.attach_object_route(orch.residency(), admission_request, selected, &mut message);
        let admission = self.send_new_admission(
            selected,
            admission_request,
            crate::admission_policy::resident_work(admission_request, &selected.executor_id),
            message,
        );
        let sent = admission.is_ok();
        if let Some(gate) = &mut capture_gate {
            gate.granted = sent;
            if !sent {
                gate.discard_unsent_grant(orch).await;
            }
        }
        drop(capture_gate);
        if let (true, Some(route)) = (sent, object_route) {
            route.delivered(object_plane);
        }
        admission
    }
}

impl<H> FleetRuntime<H> {
    pub async fn retired_or_stopped(&self, key: &RequestIdentity, stop: Option<&PlacementStop>) {
        tokio::select! {
            () = self.retired(key) => {}
            () = async {
                match stop {
                    Some(stop) => stop.stopped().await,
                    None => std::future::pending().await,
                }
            } => {}
        }
    }

    pub async fn retired(&self, key: &RequestIdentity) {
        loop {
            let notified = self.retirements.notified();
            if self.cancelled_leaders.lock().unwrap().remove(key) {
                return;
            }
            notified.await;
        }
    }

    pub fn stopped_outcome(
        &self,
        stopped_at: u64,
        identity: &RequestIdentity,
        granted_to: Option<&str>,
    ) -> CellOutcome {
        let phase = self.withdrawal_phase(identity, granted_to);
        crate::placement_record::runner_stopping(
            stopped_at,
            format!(
                "this runner began shutting down at {} while this request was {phase}; it was withdrawn, and neither the machine nor the work is implicated",
                describe_runner_stop(stopped_at)
            ),
        )
    }
}

impl<H> FleetRuntime<H> {
    fn command_enqueue_refusal(
        &self,
        key: &RequestIdentity,
        stop: Option<&PlacementStop>,
    ) -> Option<CellOutcome> {
        if let Some(stopped_at) = self.runner_stop.at() {
            return Some(self.stopped_outcome(stopped_at, key, None));
        }
        if self.cancelled_leaders.lock().unwrap().remove(key)
            || stop.is_some_and(PlacementStop::is_stopped)
        {
            self.preparing_leaders.lock().unwrap().remove(key);
            return Some(CellOutcome::Cancelled {
                request_id: key.0.clone(),
                attempt_id: key.1.clone(),
            });
        }
        None
    }

    pub fn enqueue_command(
        &self,
        request: &cairn_common::executor_protocol::CellRequest,
        batch: Option<&cairn_common::executor_protocol::ProcessBatch>,
        snapshot: crate::coalescing::SeatSnapshot,
        wait_horizon: Option<crate::placement_record::WaitHorizon>,
    ) -> Option<(queue::EntryId, oneshot::Receiver<CellOutcome>)> {
        use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};
        let enqueued = self
            .queue
            .enqueue_with_horizon(
                queue::NewEntry {
                    request: request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: request.priority == CellPriority::AgentInteractive,
                    execution_residency: batch.and_then(|batch| batch.execution_residency.clone()),
                    hosted_work: None,
                    seat: snapshot.seat,
                },
                unix_time_ms(),
                wait_horizon,
                snapshot.subscribers,
            )
            .ok()?;
        self.preparing_leaders
            .lock()
            .unwrap()
            .remove(&(request.request_id.clone(), request.attempt_id.clone()));
        Some(enqueued)
    }
}

pub struct PreflightedCommand {
    pub placement: CellPlacement,
    pub admission_request: cairn_common::executor_protocol::CellRequest,
    pub message: ExecutorMessage,
}

impl<H> EntryDropGuard<'_, H> {
    pub fn preflight_command(
        &mut self,
        key: &RequestIdentity,
        selected: &SelectedExecutor,
        executor_config: cairn_common::executor_protocol::ExecutorConfig,
        request: cairn_common::executor_protocol::CellRequest,
        mut batch: Option<cairn_common::executor_protocol::ProcessBatch>,
    ) -> Result<PreflightedCommand, Box<CellOutcome>> {
        use crate::eligibility::{cross_verdict_target, native_verdict_platform};
        let verdict_target = if native_verdict_platform(
            &request.verdict_platforms,
            &selected.capabilities.os,
            &selected.capabilities.arch,
        ) {
            None
        } else {
            match (
                cross_verdict_target(
                    &request.verdict_platforms,
                    &request.cross_verdict_targets,
                    &selected.capabilities,
                ),
                batch.as_mut().filter(|batch| !batch.items.is_empty()),
            ) {
                (Some(target), Some(batch)) => {
                    for item in &mut batch.items {
                        item.verdict_target = Some(target.clone());
                    }
                    Some(target.clone())
                }
                _ => {
                    withdraw_claim(selected, &self.entry_id);
                    self.runtime
                        .queue
                        .take(key, queue::TerminalState::Cancelled, unix_time_ms());
                    self.disarm();
                    return Err(Box::new(executor_unavailable(
                        "selected executor cannot stamp the required cross verdict target".into(),
                    )));
                }
            }
        };
        self.runtime
            .queue
            .record_placed_protocol(key, selected.peer_protocol.version());
        let placement = CellPlacement {
            executor_id: selected.executor_id.clone(),
            generation: selected.generation,
            name: self.runtime.executor_name_for_text(&selected.executor_id),
            platform: Some(ExecutorPlatform::advertised(&selected.capabilities)),
            verdict_target,
        };
        let admission_request = request.clone();
        let message = ExecutorMessage::Granted {
            entry_id: self.entry_id.clone(),
            config: executor_config,
            request,
            batch,
            object_routes: Vec::new(),
        };
        if let Err(diagnostic) = crate::admission_policy::validate_launch_frame(&message) {
            withdraw_claim(selected, &self.entry_id);
            self.runtime
                .queue
                .take(key, queue::TerminalState::Cancelled, unix_time_ms());
            self.disarm();
            return Err(Box::new(CellOutcome::Unavailable {
                reason: CellUnavailableReason::AdmissionRejected {
                    reason:
                        cairn_common::executor_protocol::AdmissionRejectionReason::RequestTooLarge,
                },
                diagnostic,
            }));
        }
        Ok(PreflightedCommand {
            placement,
            admission_request,
            message,
        })
    }
}

pub struct CommandWaitOutcome {
    pub outcome: CellOutcome,
    pub ended_by_runner: bool,
    pub abandoned_grant: Option<String>,
}

impl<H> EntryDropGuard<'_, H> {
    pub async fn wait_for_command_result(
        &mut self,
        key: &RequestIdentity,
        granted_at_unix_ms: u64,
        rx: oneshot::Receiver<CellOutcome>,
        placement: &mut CellPlacement,
        binding: Option<&dyn crate::host::GrantBinding>,
    ) -> CommandWaitOutcome {
        let waited = tokio::select! {
            biased;
            waited = async { self.runtime.await_claimed_result(key, granted_at_unix_ms, rx).await } => Ok(waited),
            stopped_at = self.runtime.runner_stop.stopped() => Err(stopped_at),
        };
        // WHY: A reconnect can carry a claim to a later link generation before it answers.
        if let Some((executor_id, generation)) = self
            .runtime
            .queue
            .take_settled_binding(key)
            .or_else(|| self.runtime.queue.binding_of(key))
        {
            if executor_id == placement.executor_id {
                placement.generation = generation;
            }
        }
        let (outcome, ended_by_runner, abandoned_grant) = match waited {
            Ok(ClaimedWait::Answered(outcome)) => {
                let abandoned = match &*outcome {
                    CellOutcome::Unavailable {
                        reason: CellUnavailableReason::RunnerStopping { stopped_at_unix_ms },
                        ..
                    } => Some(format!(
                        "this runner began shutting down at {}",
                        describe_runner_stop(*stopped_at_unix_ms)
                    )),
                    _ => None,
                };
                (*outcome, false, abandoned)
            }
            Ok(ClaimedWait::ChannelClosed) => (
                executor_unavailable(format!(
                    "executor {} (generation {}): result channel closed",
                    placement.executor_id, placement.generation
                )),
                false,
                Some("its result channel closed before the machine answered".to_string()),
            ),
            Err(stopped_at) => {
                self.cause = Some(WithdrawalCause::RunnerStopped(stopped_at));
                (
                    self.runtime
                        .stopped_outcome(stopped_at, key, Some(&placement.executor_id)),
                    true,
                    Some(format!(
                        "this runner began shutting down at {}",
                        describe_runner_stop(stopped_at)
                    )),
                )
            }
            Ok(ClaimedWait::Silent(silence)) => {
                let executor_name = self.runtime.executor_name_for_text(&placement.executor_id);
                log::warn!(
                    "no confirmed progress for request {} attempt {} on {executor_name} for {}ms ({:?}, last progress {:?}); ending the wait",
                    key.0,
                    key.1,
                    silence.quiet_ms,
                    silence.final_account,
                    silence.last_progress,
                );
                let quiet = compact_duration(silence.quiet_ms);
                let abandoned = match silence.final_account {
                    ClaimedAttemptAccount::ClaimBindingMissing => {
                        format!("the queue had no claim binding after {quiet} without progress")
                    }
                    _ => format!("{executor_name} gave no account of it for {quiet}"),
                };
                self.cause = Some(WithdrawalCause::ClaimedAttemptSilent(abandoned.clone()));
                (silence.outcome(key, executor_name), true, Some(abandoned))
            }
        };
        // WHY: A runner-ended wait does not prove the machine released its execution hold.
        if !ended_by_runner && abandoned_grant.is_none() {
            if let Some(control) = binding {
                control.record_release(match &outcome {
                    CellOutcome::Completed { metadata, .. } => {
                        crate::resource_profiles::alone_waited_ms(metadata)
                    }
                    _ => None,
                });
            }
        }
        CommandWaitOutcome {
            outcome,
            ended_by_runner,
            abandoned_grant,
        }
    }
}

pub struct CommandSettlement<'a> {
    pub outcome: CellOutcome,
    pub ended_by_runner: bool,
    pub abandoned_grant: Option<String>,
    pub placement: CellPlacement,
    pub claimed_above_ceiling: Option<AboveMemoryCeiling>,
    pub granted_at_unix_ms: u64,
    pub stated_admission: Option<&'a crate::resource_profiles::StatedBatchAdmission>,
}

impl<H> EntryDropGuard<'_, H> {
    pub async fn finish_command(
        &mut self,
        settlement: CommandSettlement<'_>,
        observation: CompletionObservation<'_>,
        left_running_attempt: impl FnOnce() -> Option<LeftRunningAttempt>,
    ) -> ExecutedRequest {
        let CommandSettlement {
            outcome,
            ended_by_runner,
            abandoned_grant,
            placement,
            claimed_above_ceiling,
            granted_at_unix_ms,
            stated_admission,
        } = settlement;
        let selected = observation.selected;
        let request = observation.request;
        let grant_without_result =
            grant_left_without_result(&outcome).then(|| GrantWithoutResult {
                executor_name: self.runtime.executor_name_for_text(&selected.executor_id),
                granted_at_unix_ms,
                connection_drops: self
                    .runtime
                    .queue
                    .with_entry(
                        &self.entry_id,
                        queue::QueueEntry::connection_drops_since_claim,
                    )
                    .flatten(),
            });
        let (left_running, pace, admission_note) = if ended_by_runner {
            (left_running_attempt(), None, None)
        } else {
            let pace = self
                .runtime
                .learn_command_completion(observation, &outcome)
                .await;
            let admission_note = match &outcome {
                CellOutcome::Completed { metadata, .. } => {
                    crate::resource_profiles::admission_feedback(
                        stated_admission,
                        request.command_class,
                        &request.resource_reservation,
                        metadata,
                        &self.runtime.executor_name_for_text(&selected.executor_id),
                        granted_at_unix_ms.saturating_sub(request.waiting_since_unix_ms),
                    )
                }
                _ => None,
            };
            self.disarm();
            (None, pace, admission_note)
        };
        ExecutedRequest {
            outcome,
            grant_without_result,
            grant_binding_retry: None,
            abandoned_grant,
            above_ceiling: claimed_above_ceiling,
            account: CellAccount {
                left_running,
                cancel_cause: None,
                placement: Some(placement),
            },
            pace,
            admission_note,
        }
    }
}

pub struct CompletionObservation<'a> {
    pub db: Arc<cairn_core_base::storage::LocalDb>,
    pub selected: &'a SelectedExecutor,
    pub request: &'a cairn_common::executor_protocol::CellRequest,
    pub source_store: Option<&'a std::path::Path>,
    pub profile_identity: Option<&'a cairn_common::executor_protocol::CommandResourceIdentity>,
    pub profile_context: &'a crate::resource_profiles::ProfileContext,
    pub request_suite: Option<&'a str>,
    pub batch_suites: &'a [crate::reservation_plan::BatchSuite],
    pub batch_items_share_the_machine: bool,
}

impl<H> FleetRuntime<H> {
    async fn learn_command_completion(
        &self,
        input: CompletionObservation<'_>,
        outcome: &CellOutcome,
    ) -> Option<BatchPace> {
        let CompletionObservation {
            db,
            selected,
            request,
            source_store,
            profile_identity,
            profile_context,
            request_suite,
            batch_suites,
            batch_items_share_the_machine,
        } = input;
        let mut pace = None;
        if let CellOutcome::Completed { .. } = outcome {
            self.learn_resident_kills(db.clone(), &selected.executor_id, profile_context)
                .await;
        }
        if let CellOutcome::Completed {
            output,
            metadata,
            exit_code,
            timed_out,
            ..
        } = outcome
        {
            let committed_at_unix_ms = Box::pin(crate::resource_profiles::source_committed_at(
                source_store,
                &request.base_commit,
            ))
            .await;
            use crate::check_declaration::SuiteLearning;
            let source = |began_on_the_cell, learning| crate::resource_profiles::CompletedSource {
                committed_at_unix_ms,
                began_on_the_cell,
                representative_class_compile: learning == SuiteLearning::Representative,
            };
            if batch_suites.is_empty() {
                if let Some(identity) = profile_identity {
                    record_command_outcome(
                        db.clone(),
                        identity,
                        &profile_context.os,
                        &selected.executor_id,
                        crate::reliability::CommandOutcome::classify(
                            *exit_code,
                            *timed_out,
                            metadata.stop.as_ref(),
                            crate::check_declaration::declared_empty_selection(output),
                        ),
                        metadata.duration_ms,
                        metadata.finished_at_unix_ms,
                    )
                    .await;
                }
                crate::resource_profiles::observe_memory_kill(
                    db.clone(),
                    profile_identity,
                    profile_context,
                    metadata,
                )
                .await;
                let kind = crate::resource_profiles::CompletionKind::classify(
                    *exit_code == Some(0) && !*timed_out,
                    output,
                );
                let (learned_identity, learned_suite) = crate::resource_profiles::learned_as(
                    &request.project_id,
                    profile_identity,
                    request_suite,
                    request.command_class,
                    output,
                );
                let learning = if learned_identity
                    .as_ref()
                    .is_some_and(|identity| identity.suite.is_some())
                {
                    SuiteLearning::Attributable
                } else {
                    SuiteLearning::for_shell(
                        &request.command,
                        request.command_class,
                        None,
                        &request.env,
                    )
                };
                crate::resource_profiles::observe_suite_with_budget(
                    db.clone(),
                    learning.suite(learned_suite.as_deref()),
                    request.command_class,
                    profile_context,
                    metadata,
                    kind,
                    resource_profiles::MachineAdmission {
                        memory_brake: selected.memory_brake,
                        batch_siblings: 0,
                    },
                    source(true, learning),
                    selected.capabilities.memory_budget_bytes,
                )
                .await;
                crate::resource_profiles::observe_completed(
                    db,
                    learned_identity.as_ref(),
                    request.command_class,
                    profile_context,
                    metadata,
                    kind,
                    source(true, SuiteLearning::Attributable),
                )
                .await;
            } else if let Ok(items) = serde_json::from_str::<
                Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome>,
            >(output)
            {
                // WHY: Snapshot predictions before this completion can train their profiles.
                let mut expected_ms = Vec::with_capacity(items.len());
                for (suite, item) in batch_suites.iter().zip(&items) {
                    expected_ms.push(match &suite.identity {
                        Some(identity) => {
                            crate::resource_profiles::learned_expectation(
                                db.clone(),
                                identity,
                                profile_context,
                                &metadata.for_batch_item(item),
                            )
                            .await
                        }
                        None => None,
                    });
                }
                if batch_suites.iter().any(|suite| suite.identity.is_some()) {
                    pace = Some(BatchPace {
                        lowered: selected.colocated,
                        expected_ms,
                    });
                }
                let machine = resource_profiles::MachineAdmission {
                    memory_brake: selected.memory_brake,
                    batch_siblings: if batch_items_share_the_machine {
                        items.len().saturating_sub(1) as u32
                    } else {
                        0
                    },
                };
                let began_on_the_cell = |index: usize| index == 0 && !batch_items_share_the_machine;
                let learned: Vec<_> = items
                    .iter()
                    .zip(batch_suites)
                    .map(|(item, suite)| {
                        crate::resource_profiles::learned_as(
                            &request.project_id,
                            suite.identity.as_ref(),
                            suite.suite.as_deref(),
                            suite.class,
                            &item.body,
                        )
                    })
                    .collect();
                for (index, (item, suite)) in items.iter().zip(batch_suites).enumerate() {
                    if item.suspended {
                        continue;
                    }
                    let learning = suite.learning;
                    crate::resource_profiles::observe_suite_with_budget(
                        db.clone(),
                        learning.suite(learned[index].1.as_deref()),
                        suite.class,
                        profile_context,
                        &metadata.for_batch_item(item),
                        crate::resource_profiles::CompletionKind::classify(
                            item.succeeded && !item.timed_out,
                            &item.body,
                        ),
                        machine,
                        source(began_on_the_cell(index), learning),
                        selected.capabilities.memory_budget_bytes,
                    )
                    .await;
                }
                for (index, (suite, item)) in batch_suites.iter().zip(items).enumerate() {
                    let Some(identity) = &suite.identity else {
                        continue;
                    };
                    let item_meta = metadata.for_batch_item(&item);
                    if !item.suspended {
                        record_command_outcome(
                            db.clone(),
                            identity,
                            &profile_context.os,
                            &selected.executor_id,
                            crate::reliability::CommandOutcome::classify(
                                item.exit_code,
                                item.timed_out,
                                item.stop.as_ref(),
                                crate::check_declaration::declared_empty_selection(&item.body),
                            ),
                            Some(item.duration_ms),
                            item.finished_at_unix_ms,
                        )
                        .await;
                    }
                    let kind = crate::resource_profiles::CompletionKind::classify(
                        item.succeeded && !item.timed_out && !item.suspended,
                        &item.body,
                    );
                    crate::resource_profiles::observe_memory_kill(
                        db.clone(),
                        Some(identity),
                        profile_context,
                        &item_meta,
                    )
                    .await;
                    crate::resource_profiles::observe_completed(
                        db.clone(),
                        learned[index].0.as_ref(),
                        suite.class,
                        profile_context,
                        &item_meta,
                        kind,
                        source(began_on_the_cell(index), SuiteLearning::Attributable),
                    )
                    .await;
                }
            }
        }
        pace
    }
}

#[allow(clippy::too_many_arguments)]
async fn record_command_outcome(
    db: Arc<cairn_core_base::storage::LocalDb>,
    identity: &cairn_common::executor_protocol::CommandResourceIdentity,
    os: &str,
    executor_id: &str,
    outcome: Option<crate::reliability::CommandOutcome>,
    duration_ms: Option<u64>,
    finished_at_unix_ms: u64,
) {
    let Some(outcome) = outcome else {
        return;
    };
    if let Err(error) = crate::reliability::record(
        db,
        identity,
        os,
        executor_id,
        &outcome,
        duration_ms,
        finished_at_unix_ms,
    )
    .await
    {
        tracing::warn!(%executor_id, %error, "could not record a command outcome");
    }
}

// WHY: Object authority opens only after durable grant preparation, immediately before the grant is sent.
pub fn authorize_command_objects(
    object_plane: &cairn_core_base::object_plane::ObjectPlaneState,
    selected: &SelectedExecutor,
    request: &cairn_common::executor_protocol::CellRequest,
    batch: Option<&cairn_common::executor_protocol::ProcessBatch>,
) -> Option<String> {
    if matches!(request.repository, RepositoryLocator::ManagedObjects { .. }) {
        object_plane.authorize_request(request, &selected.executor_id, selected.generation);
    }
    if let Some(grant) = batch.and_then(|batch| batch.node_scratch.as_ref()) {
        object_plane.scratch.authorize(
            &selected.executor_id,
            selected.generation,
            &grant.scratch_id,
        );
    }
    match batch
        .and_then(|batch| batch.execution_residency.as_ref())
        .map(|fence| &fence.holder)
    {
        Some(ResidencyHolder::Job { job_id }) => Some(job_id.clone()),
        _ => None,
    }
}

fn authorize_accepted_command_scratch(
    object_plane: &cairn_core_base::object_plane::ObjectPlaneState,
    selected: &SelectedExecutor,
    batch: Option<&ProcessBatch>,
    marker: Option<&GrantMarker>,
) -> Result<Option<AcceptedScratchAccess>, Box<crate::runtime::AdmissionSendError>> {
    let Some(grant) = batch.and_then(|batch| batch.node_scratch.as_ref()) else {
        return Ok(None);
    };
    let Some(selector) = &grant.accepted_snapshot else {
        return Ok(None);
    };
    let access = marker
        .filter(|marker| {
            marker.attempt_id == selector.attempt_id && marker.claim_id == selector.claim_id
        })
        .and_then(|_| {
            object_plane.scratch.authorize_accepted_snapshot(
                &selected.executor_id,
                selected.generation,
                &grant.scratch_id,
                selector,
            )
        });
    access.map(Some).ok_or_else(|| {
        let diagnostic = "the accepted scratch selector has no matching dispatch grant".to_owned();
        Box::new(crate::runtime::AdmissionSendError {
            invalid_launch: false,
            no_room: false,
            blockers: Vec::new(),
            reason: cairn_common::executor_protocol::PlacementRejectionReason::Declined {
                reason: cairn_common::executor_protocol::DeclineReason::Constraint,
                detail: Some(diagnostic.clone()),
                declined_at_unix_ms: unix_time_ms(),
            },
            diagnostic,
        })
    })
}

pub fn revoke_command_objects(
    object_plane: &cairn_core_base::object_plane::ObjectPlaneState,
    selected: &SelectedExecutor,
    key: &RequestIdentity,
    generation: u64,
) {
    object_plane.revoke_request(&key.0, &key.1, &selected.executor_id, generation);
}

use crate::placement_dispatch::{
    OfferAnswer, PendingSharedGrant, Placement, PlacementJoinHost, PlacementOffer,
    PlacementOfferObserver,
};
use crate::preparation::{takes_build_service_env, with_cell_client_env};

pub struct ClaimedCommand<'a, H> {
    pub selected: SelectedExecutor,
    pub request: cairn_common::executor_protocol::CellRequest,
    pub batch: Option<cairn_common::executor_protocol::ProcessBatch>,
    pub profile_context: crate::resource_profiles::ProfileContext,
    pub claimed_above_ceiling: Option<AboveMemoryCeiling>,
    pub shared_grant: PendingSharedGrant<'a, H>,
}

pub struct OperatorWaitReplay<'a> {
    pub selected: &'a SelectedExecutor,
    pub proof: &'a cairn_common::executor_protocol::PreStartAttemptProof,
    pub marker: &'a GrantMarker,
    pub runner_device_id: &'a str,
    pub request: CellRequest,
    pub batch: ProcessBatch,
}

#[derive(Debug, PartialEq, Eq)]
pub enum OperatorWaitReplayOutcome {
    Sent,
    NotSent,
    ChangedAndCancelled,
}

type PreStartProof = cairn_common::executor_protocol::PreStartAttemptProof;

async fn grant_matches_or_cancel(
    reconstructed: Option<&PreStartProof>,
    original: &PreStartProof,
    cancel: impl AsyncFnOnce() -> Result<bool, String>,
) -> Result<Option<OperatorWaitReplayOutcome>, String> {
    if reconstructed == Some(original) {
        return Ok(None);
    }
    match cancel().await {
        Ok(true) => Ok(Some(OperatorWaitReplayOutcome::ChangedAndCancelled)),
        Ok(false) => Err("the changed grant was not resent; the executor did not confirm it was cancelled before start".into()),
        Err(error) => Err(format!("the changed grant was not resent; pre-start cancellation is unconfirmed: {error}")),
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub async fn replay_operator_wait(
        &self,
        host: &dyn crate::host::ResidencyHost,
        prepared: crate::preparation::PreparedExecution,
        replay: OperatorWaitReplay<'_>,
    ) -> Result<OperatorWaitReplayOutcome, String> {
        use cairn_common::executor_protocol::accepted_scratch_pre_start_proof;

        let OperatorWaitReplay {
            selected,
            proof,
            marker,
            runner_device_id,
            mut request,
            batch,
        } = replay;
        if !selected
            .peer_protocol
            .supports(cairn_common::executor_protocol::PeerFeature::AcceptedScratchSnapshots)
            || request.pinned_executor_id.as_deref() != Some(selected.executor_id.as_str())
        {
            return Err("the original executor cannot resume accepted scratch".into());
        }
        request.repository = command_offer_repository(request.repository, None, selected.colocated);
        request.wait_horizon_unix_ms = proof.wait_horizon_unix_ms;
        request.waiting_since_unix_ms = proof.waiting_since_unix_ms;
        let config = prepared.executor_config;
        let reconstructed = accepted_scratch_pre_start_proof(
            runner_device_id,
            &selected.executor_id,
            &config,
            &request,
            Some(&batch),
        )?;
        let key = (request.request_id.clone(), request.attempt_id.clone());
        if key.0 != proof.request_id || key.1 != proof.attempt_id || marker.attempt_id != key.1 {
            return Ok(OperatorWaitReplayOutcome::NotSent);
        }
        if let Some(outcome) = grant_matches_or_cancel(reconstructed.as_ref(), proof, async || {
            if !self
                .operator_wait_replay_proof(&selected.executor_id, &proof.attempt_id)
                .is_some_and(|(current, present)| {
                    current.generation == selected.generation && present == *proof
                })
            {
                return Ok(false);
            }
            self.cancel_before_start(&selected.executor_id, selected.generation, &key)
                .await
        })
        .await?
        {
            return Ok(outcome);
        }
        let mut message = ExecutorMessage::Granted {
            entry_id: uuid::Uuid::new_v4().to_string(),
            config,
            request: request.clone(),
            batch: Some(batch),
            object_routes: Vec::new(),
        };
        crate::admission_policy::validate_launch_frame(&message)?;
        let object_plane = prepared.object_plane;
        let sent = (|| {
            let ExecutorMessage::Granted { batch, .. } = &message else {
                unreachable!()
            };
            authorize_command_objects(&object_plane, selected, &request, batch.as_ref());
            let grant = batch
                .as_ref()
                .and_then(|batch| batch.node_scratch.as_ref())
                .ok_or("the original grant has no accepted scratch scope")?;
            let selector = grant
                .accepted_snapshot
                .as_ref()
                .filter(|selector| {
                    selector.attempt_id == marker.attempt_id && selector.claim_id == marker.claim_id
                })
                .ok_or("the accepted scratch scope does not match the original claim")?;
            self.rebind_replay_scratch(selected, &proof.attempt_id);
            let binding = cairn_core_base::node_scratch::plane::CasBinding {
                scratch_id: grant.scratch_id.clone(),
                executor_id: selected.executor_id.clone(),
                generation: selected.generation,
                expires_at: 0,
            };
            let access = if object_plane
                .scratch
                .accepted_snapshot_id(&binding, selector)
                .is_some()
            {
                None
            } else {
                authorize_accepted_command_scratch(
                    &object_plane,
                    selected,
                    batch.as_ref(),
                    Some(marker),
                )
                .map_err(|error| error.diagnostic)?
            };
            let route = self.attach_object_route(host, &request, selected, &mut message);
            let wait = crate::operator_adoptions::ResumedWait {
                plane: object_plane.clone(),
                executor_id: selected.executor_id.clone(),
                key: key.clone(),
                generation: selected.generation,
                scratch: access,
            };
            let sent = self.send_proven_operator_wait(selected, proof, message, wait)?;
            if let (true, Some(route)) = (sent, route) {
                route.delivered(&object_plane);
            }
            Ok(sent)
        })();
        if !matches!(sent, Ok(true)) {
            revoke_command_objects(&object_plane, selected, &key, selected.generation);
        }
        sent.map(|sent| {
            if sent {
                OperatorWaitReplayOutcome::Sent
            } else {
                OperatorWaitReplayOutcome::NotSent
            }
        })
    }
}

#[tokio::test]
async fn changed_operator_grant_requires_positive_cancellation_acknowledgement() {
    let original = PreStartProof {
        request_id: "request".into(),
        attempt_id: "attempt".into(),
        grant_binding: [1; 32],
        wait_horizon_unix_ms: 100,
        waiting_since_unix_ms: 1,
    };
    let changed = PreStartProof {
        grant_binding: [2; 32],
        ..original.clone()
    };
    let verified = grant_matches_or_cancel(Some(&original), &original, async || {
        panic!("an exact match must not cancel")
    })
    .await;
    assert_eq!(verified, Ok(None));
    let refused = grant_matches_or_cancel(Some(&changed), &original, async || Ok(false)).await;
    assert!(refused.is_err());
    let lost =
        grant_matches_or_cancel(
            Some(&changed),
            &original,
            async || Err("link closed".into()),
        )
        .await;
    assert!(lost.is_err());
    let cancelled = grant_matches_or_cancel(Some(&changed), &original, async || Ok(true)).await;
    assert_eq!(
        cancelled,
        Ok(Some(OperatorWaitReplayOutcome::ChangedAndCancelled))
    );
}

fn command_offer_repository(
    repository: RepositoryLocator,
    resident: Option<&RepositoryLocator>,
    colocated: bool,
) -> RepositoryLocator {
    if colocated {
        return match resident {
            Some(resident @ RepositoryLocator::ManagedObjects { .. })
                if resident.identity() == repository.identity() =>
            {
                resident.clone()
            }
            _ => repository,
        };
    }
    let identity = repository.identity();
    RepositoryLocator::ManagedObjects {
        project_id: identity.project_id,
        repository_id: identity.repository_id,
        object_format: identity.object_format,
    }
}

#[test]
fn command_offer_preserves_managed_custody_for_colocated_residency() {
    let local = RepositoryLocator::ColocatedPath {
        project_id: "project".into(),
        repository_id: "repository".into(),
        absolute_path: "/workspace".into(),
    };
    let managed = command_offer_repository(local.clone(), None, false);
    assert!(matches!(managed, RepositoryLocator::ManagedObjects { .. }));
    assert_eq!(
        command_offer_repository(local.clone(), Some(&managed), true),
        managed
    );
    let unrelated = RepositoryLocator::ManagedObjects {
        project_id: "unrelated".into(),
        repository_id: "repository".into(),
        object_format: managed.identity().object_format,
    };
    assert_eq!(
        command_offer_repository(local.clone(), Some(&unrelated), true),
        local
    );
    assert_eq!(command_offer_repository(local.clone(), None, true), local);
}

struct CommandAttempt<'a, J> {
    key: &'a RequestIdentity,
    stop: Option<&'a PlacementStop>,
    binding: Option<&'a dyn GrantBinding>,
    join_host: &'a J,
    fleet_host: &'a dyn crate::host::FleetHost,
}

impl<'a, H> EntryDropGuard<'a, H> {
    async fn claim_command(
        &mut self,
        attempt: &CommandAttempt<'_, impl PlacementJoinHost>,
        request: CellRequest,
        batch: Option<ProcessBatch>,
        plan: &Arc<crate::reservation_plan::ReservationPlan>,
        cell_client_env: &[(String, String)],
        observer: &impl PlacementOfferObserver,
    ) -> Result<ClaimedCommand<'a, H>, Box<ExecutedRequest>> {
        let &CommandAttempt {
            key,
            stop,
            binding,
            join_host,
            fleet_host,
        } = attempt;
        use crate::host::GRANT_BINDING_BUDGET;
        use cairn_common::executor_protocol::{ObjectTransferCoordinate, PlacementOutcome};
        let runtime = self.runtime;
        let entry_id = self.entry_id.clone();
        let mut deliveries = None;
        if let Some(control) = binding.as_ref() {
            control
                .set_waiting("waiting for a machine in the fleet queue".into())
                .await;
        }
        loop {
            let Placement {
                shared_charge_id,
                selected,
                reservation,
                mut decision,
                above_ceiling,
                headroom,
                admission,
            } = match tokio::select! {
                biased;
                stopped_at = runtime.runner_stop.stopped() => {
                    self.cause = Some(WithdrawalCause::RunnerStopped(stopped_at));
                    return Err(Box::new(runtime.stopped_outcome(stopped_at, key, None).into()));
                }
                () = runtime.retired_or_stopped(key, stop) => {
                    runtime.queue.withdraw(
                        key,
                        "withdrawn: retired before any machine claimed it".into(),
                        unix_time_ms(),
                    );
                    self.disarm();
                    return Err(Box::new(CellOutcome::Cancelled {
                        request_id: key.0.clone(),
                        attempt_id: key.1.clone(),
                    }
                    .into()));
                }
                selection = runtime.await_assignment(
                    &entry_id,
                    &request,
                    Some(plan),
                    &mut deliveries,
                    join_host,
                ) => selection,
            } {
                Ok(placement) => placement,
                Err(outcome) => {
                    if let CellOutcome::Unavailable {
                        reason: CellUnavailableReason::HomeCannotPlace { .. },
                        diagnostic,
                    } = &outcome
                    {
                        runtime.queue.withdraw(
                            key,
                            format!("withdrawn: released from its warm home: {diagnostic}"),
                            unix_time_ms(),
                        );
                    } else {
                        runtime
                            .queue
                            .take(key, queue::TerminalState::Expired, unix_time_ms());
                    }
                    self.disarm();
                    return Err(Box::new(outcome.into()));
                }
            };
            let shared_grant = runtime.hold_shared_grant(shared_charge_id);
            let mut attempt_batch = match batch.clone() {
                Some(batch)
                    if selected.colocated
                        && !cell_client_env.is_empty()
                        && takes_build_service_env(&batch) =>
                {
                    Some(with_cell_client_env(batch, cell_client_env))
                }
                batch => batch,
            };
            if let Some(grant) = attempt_batch
                .as_mut()
                .and_then(|batch| batch.node_scratch.as_mut())
            {
                let horizon = Duration::from_millis(
                    request.wait_horizon_unix_ms.saturating_sub(unix_time_ms()),
                );
                let exact = grant.require_exact_head;
                let preserve_head =
                    cairn_common::requests::fenced_command_attempt(&key.0).is_some();
                tokio::select! {
                    biased;
                    stopped_at = runtime.runner_stop.stopped() => {
                        self.cause = Some(WithdrawalCause::RunnerStopped(stopped_at));
                        return Err(Box::new(runtime.stopped_outcome(stopped_at, key, None).into()));
                    }
                    () = runtime.retired_or_stopped(key, stop) => {
                        runtime.queue.take(key, queue::TerminalState::Cancelled, unix_time_ms());
                        self.disarm();
                        return Err(Box::new(CellOutcome::Cancelled {
                            request_id: key.0.clone(),
                            attempt_id: key.1.clone(),
                        }.into()));
                    }
                    () = tokio::time::sleep(horizon) => {
                        let outcome = runtime.refuse_at_horizon(&request, Some(&entry_id), Vec::new(), || join_host.refusal_policy(&request));
                        runtime.queue.take(key, queue::TerminalState::Expired, unix_time_ms());
                        self.disarm();
                        return Err(Box::new(outcome.into()));
                    }
                    prepared = fleet_host.prepare_scratch_grant(grant, selected.peer_protocol, preserve_head) => {
                        if let Err((failure, diagnostic)) = prepared {
                            runtime.queue.take(key, queue::TerminalState::Cancelled, unix_time_ms());
                            self.disarm();
                            return Err(Box::new(CellOutcome::Unavailable {
                                reason: if exact {
                                    CellUnavailableReason::HeldScratchInput { failure, blockers: Vec::new() }
                                } else {
                                    CellUnavailableReason::Preparation
                                },
                                diagnostic,
                            }.into()));
                        }
                    }
                }
            }
            let profile_context = selected.profile_context();
            let mut attempt_request = request.clone();
            if let Some(resolved) = reservation {
                attempt_request.resource_reservation = resolved.reservation;
                attempt_request.learned_estimate = resolved.learned_estimate;
            }
            attempt_request.resource_reservation.admission = admission;
            let resident = attempt_batch
                .as_ref()
                .and_then(|batch| batch.execution_residency.as_ref())
                .and_then(|fence| {
                    runtime
                        .routed_cell(&selected.executor_id, &fence.holder)
                        .filter(|cell| {
                            cell.selected.generation == selected.generation
                                && cell.cell_epoch == fence.cell_epoch
                                && cell.residency.incarnation_id == fence.incarnation_id
                        })
                        .map(|cell| cell.residency.repository)
                });
            attempt_request.repository = command_offer_repository(
                attempt_request.repository,
                resident.as_ref(),
                selected.colocated,
            );
            if matches!(
                attempt_request.repository,
                RepositoryLocator::ManagedObjects { .. }
            ) {
                if let PlacementOutcome::Selected(selection) = &mut decision.outcome {
                    selection.object_transfer = Some(ObjectTransferCoordinate {
                        repository: attempt_request.repository.identity(),
                        request_id: attempt_request.request_id.clone(),
                        attempt_id: attempt_request.attempt_id.clone(),
                        executor_id: selected.executor_id.clone(),
                        connection_generation: selected.generation,
                    });
                }
            }
            let answer = tokio::select! {
                biased;
                stopped_at = runtime.runner_stop.stopped() => {
                    self.cause = Some(WithdrawalCause::RunnerStopped(stopped_at));
                    return Err(Box::new(runtime.stopped_outcome(stopped_at, key, None).into()));
                }
                () = runtime.retired_or_stopped(key, stop) => {
                    runtime.queue.withdraw(
                        key,
                        "withdrawn: retired while offered, before any grant".into(),
                        unix_time_ms(),
                    );
                    self.disarm();
                    withdraw_claim(&selected, &entry_id);
                    return Err(Box::new(CellOutcome::Cancelled {
                        request_id: key.0.clone(),
                        attempt_id: key.1.clone(),
                    }
                    .into()));
                }
                answer = runtime.offer_once(
                    PlacementOffer {
                        entry_id: &entry_id,
                        request: &attempt_request,
                        selected: &selected,
                        headroom,
                        shared_charge_id,
                    },
                    &mut decision,
                    observer,
                ) => answer,
            };
            match answer {
                OfferAnswer::Claimed => {
                    if let Some(control) = binding.as_ref() {
                        control.record_claim(&attempt_request.resource_reservation);
                        let horizon = std::time::Duration::from_millis(
                            request.wait_horizon_unix_ms.saturating_sub(unix_time_ms()),
                        );
                        let mut binding_finished = false;
                        let mut bind = control.bind_at_grant(&mut attempt_request);
                        let bound = tokio::select! {
                            biased;
                            stopped_at = runtime.runner_stop.stopped() => {
                                Err(runtime.stopped_outcome(stopped_at, key, None).into())
                            }
                            () = runtime.retired_or_stopped(key, stop) => {
                                Err(CellOutcome::Cancelled {
                                    request_id: key.0.clone(),
                                    attempt_id: key.1.clone(),
                                }.into())
                            }
                            () = tokio::time::sleep(horizon) => {
                                Err(runtime.refuse_at_horizon(
                                    &request, Some(&entry_id), Vec::new(), || join_host.refusal_policy(&request),
                                ).into())
                            }
                            () = control.grant_binding_budget() => {
                                Err(grant_binding_failure(GrantBindingError::Retry(format!(
                                    "binding the branch at grant exceeded {} seconds",
                                    GRANT_BINDING_BUDGET.as_secs(),
                                ))))
                            }
                            result = &mut bind => {
                                binding_finished = true;
                                result.map_err(grant_binding_failure)
                            },
                        };
                        if let Err(executed) = bound {
                            withdraw_claim(&selected, &entry_id);
                            runtime.queue.take(
                                key,
                                queue::TerminalState::Cancelled,
                                unix_time_ms(),
                            );
                            self.disarm();
                            drop(shared_grant);
                            // WHY: A dropped commit can still land; wait before discarding ungranted authority.
                            if !binding_finished {
                                let _ = bind.await;
                            } else {
                                drop(bind);
                            }
                            if let Err(error) = control.discard_ungranted().await {
                                return Err(Box::new(grant_binding_failure(
                                    GrantBindingError::Permanent(error),
                                )));
                            }
                            return Err(Box::new(executed));
                        }
                        drop(bind);
                    }
                    return Ok(ClaimedCommand {
                        selected,
                        request: attempt_request,
                        batch: attempt_batch,
                        profile_context,
                        claimed_above_ceiling: above_ceiling,
                        shared_grant,
                    });
                }
                OfferAnswer::Requeued => continue,
                OfferAnswer::Expired => {
                    let outcome = runtime.refuse_at_horizon(
                        &request,
                        Some(&entry_id),
                        vec![runtime.unanswered_offer_rejection(
                            &selected.executor_id,
                            &entry_id,
                            request.wait_horizon_unix_ms,
                        )],
                        || join_host.refusal_policy(&request),
                    );
                    runtime
                        .queue
                        .take(key, queue::TerminalState::Expired, unix_time_ms());
                    self.disarm();
                    return Err(Box::new(outcome.into()));
                }
                OfferAnswer::Gone => {
                    self.disarm();
                    withdraw_claim(&selected, &entry_id);
                    return Err(Box::new(
                        CellOutcome::Cancelled {
                            request_id: key.0.clone(),
                            attempt_id: key.1.clone(),
                        }
                        .into(),
                    ));
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrantRecord {
    RecordBeforeSend(GrantMarker),
    AlreadyGranted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantMarker {
    pub attempt_id: String,
    pub claim_id: String,
}

pub const GRANT_MARK_BUDGET: Duration = Duration::from_secs(5);
pub const STOPPING_MARK_FENCE: Duration = Duration::from_secs(1);

impl<H> FleetRuntime<H> {
    pub async fn take_back_operator_grant<F>(
        &self,
        host: &dyn crate::host::FleetHost,
        marker: &GrantMarker,
        marked_at: i64,
        unfinished_write: Option<F>,
    ) where
        F: std::future::Future + Unpin,
    {
        if let Some(write) = unfinished_write {
            let _ = self.bounded_cleanup(write).await;
        }
        let clear =
            host.clear_unsent_operator_grant(&marker.attempt_id, &marker.claim_id, marked_at);
        let cleared = self
            .bounded_cleanup(clear)
            .await
            .unwrap_or_else(|| Err("the write did not finish within its bound".into()));
        if let Err(error) = cleared {
            log::warn!(
                "request attempt {}'s grant record could not be taken back ({error}); it reads as possibly started and will not be carried",
                marker.attempt_id
            );
        }
    }

    pub async fn bounded_cleanup<F: std::future::Future>(&self, work: F) -> Option<F::Output> {
        tokio::pin!(work);
        if self.runner_stop.at().is_none() {
            tokio::select! {
                biased;
                output = &mut work => return Some(output),
                _ = self.runner_stop.stopped() => {}
                () = tokio::time::sleep(GRANT_MARK_BUDGET) => return None,
            }
        }
        tokio::time::timeout(STOPPING_MARK_FENCE, work).await.ok()
    }
}

impl<'a, H> EntryDropGuard<'a, H> {
    // WHY: Record before sending so an unmarked durable operator attempt can be carried safely.
    async fn record_command_grant(
        &mut self,
        orch: &dyn crate::host::FleetHost,
        attempt: &CommandAttempt<'_, impl PlacementJoinHost>,
        request: &CellRequest,
        selected: &SelectedExecutor,
        observer: &impl CommandExecutionObserver,
        shared_grant: PendingSharedGrant<'a, H>,
    ) -> Result<(PendingSharedGrant<'a, H>, Option<(GrantMarker, i64)>), Box<ExecutedRequest>> {
        let &CommandAttempt {
            key,
            stop,
            binding,
            join_host,
            ..
        } = attempt;
        let runtime = self.runtime;
        let entry_id = self.entry_id.clone();
        let mut grant_mark = None;
        let grant_record = observer.operator_grant_record(key);
        if grant_record.is_none()
            && cairn_common::requests::fenced_command_attempt(&key.0).is_some()
        {
            withdraw_claim(selected, &entry_id);
            runtime
                .queue
                .take(key, queue::TerminalState::Cancelled, unix_time_ms());
            self.disarm();
            if let Some(control) = binding.as_ref() {
                if let Err(error) = control.discard_ungranted().await {
                    return Err(Box::new(grant_binding_failure(
                        GrantBindingError::Permanent(error),
                    )));
                }
            }
            return Err(Box::new(executor_unavailable(
                "a fenced_command cell reached its grant with no grant-record policy; it was refused, not sent unrecorded".into(),
            )
            .into()));
        }
        if let Some(GrantRecord::RecordBeforeSend(marker)) = grant_record {
            let marked_at = chrono::Utc::now().timestamp_millis();
            let horizon = std::time::Duration::from_millis(
                request.wait_horizon_unix_ms.saturating_sub(unix_time_ms()),
            );
            let mut write_finished = false;
            let gate = observer.grant_mark_gate();
            let write_marker = marker.clone();
            let mut write = Box::pin(async move {
                if let Some(gate) = gate {
                    let _ = gate.acquire().await;
                }
                orch.record_operator_grant(
                    &write_marker.attempt_id,
                    &write_marker.claim_id,
                    marked_at,
                )
                .await
            });
            let marked: Result<(), ExecutedRequest> = tokio::select! {
                biased;
                stopped_at = runtime.runner_stop.stopped() => {
                    Err(runtime.stopped_outcome(stopped_at, key, None).into())
                }
                () = runtime.retired_or_stopped(key, stop) => {
                    Err(CellOutcome::Cancelled {
                        request_id: key.0.clone(),
                        attempt_id: key.1.clone(),
                    }.into())
                }
                () = tokio::time::sleep(horizon) => {
                    Err(runtime.refuse_at_horizon(
                        request, Some(&entry_id), Vec::new(), || join_host.refusal_policy(request),
                    ).into())
                }
                () = tokio::time::sleep(GRANT_MARK_BUDGET) => {
                    Err(executor_unavailable(format!(
                        "recording request attempt {}'s grant exceeded {} seconds; nothing was sent",
                        marker.attempt_id,
                        GRANT_MARK_BUDGET.as_secs(),
                    )).into())
                }
                result = &mut write => {
                    write_finished = true;
                    result.map_err(|error| executor_unavailable(format!(
                        "request attempt {}'s grant could not be recorded, so nothing was sent: {error}",
                        marker.attempt_id,
                    )).into())
                }
            };
            if let Err(executed) = marked {
                withdraw_claim(selected, &entry_id);
                runtime
                    .queue
                    .take(key, queue::TerminalState::Cancelled, unix_time_ms());
                self.disarm();
                drop(shared_grant);
                runtime
                    .take_back_operator_grant(
                        orch,
                        &marker,
                        marked_at,
                        (!write_finished).then_some(write),
                    )
                    .await;
                if let Some(control) = binding.as_ref() {
                    if let Err(error) = control.discard_ungranted().await {
                        return Err(Box::new(grant_binding_failure(
                            GrantBindingError::Permanent(error),
                        )));
                    }
                }
                return Err(Box::new(executed));
            }
            drop(write);
            grant_mark = Some((marker, marked_at));
        }
        Ok((shared_grant, grant_mark))
    }
}

pub trait CommandGrantObserver: Sync {
    fn home_granted(&self, job_id: &str, request_id: &str);
    fn grant_not_delivered(&self, key: &RequestIdentity);
    fn purpose_dispatched(
        &self,
        key: &RequestIdentity,
        executor_id: &str,
        generation: u64,
        at: u64,
    );
    fn record_output_dispatch<'a>(
        &'a self,
        db: &'a cairn_core_base::storage::LocalDb,
        request_id: &'a str,
        granted_at: i64,
    ) -> futures_util::future::BoxFuture<'a, ()>;
}

struct CommandScratchAccess<'a, H> {
    runtime: &'a FleetRuntime<H>,
    key: RequestIdentity,
}

impl<H> Drop for CommandScratchAccess<'_, H> {
    fn drop(&mut self) {
        self.runtime
            .accepted_scratch_accesses
            .lock()
            .unwrap()
            .remove(&self.key);
    }
}

pub struct CommandGrantDelivery<'a, 'runtime, H> {
    pub key: &'a RequestIdentity,
    pub db: &'a cairn_core_base::storage::LocalDb,
    pub object_plane: &'a Arc<cairn_core_base::object_plane::ObjectPlaneState>,
    pub selected: &'a SelectedExecutor,
    pub admission_request: &'a cairn_common::executor_protocol::CellRequest,
    pub message: ExecutorMessage,
    pub placement: CellPlacement,
    pub granted_at_unix_ms: u64,
    pub stop: Option<&'a PlacementStop>,
    pub binding: Option<&'a dyn crate::host::GrantBinding>,
    pub grant_mark: Option<(GrantMarker, i64)>,
    pub shared_grant: PendingSharedGrant<'runtime, H>,
}

impl<'runtime, H> EntryDropGuard<'runtime, H> {
    async fn deliver_command_grant(
        &mut self,
        orch: &dyn crate::host::FleetHost,
        observer: &dyn CommandGrantObserver,
        delivery: CommandGrantDelivery<'_, 'runtime, H>,
    ) -> Result<(CellPlacement, Option<CommandScratchAccess<'runtime, H>>), Box<ExecutedRequest>>
    {
        let CommandGrantDelivery {
            key,
            db,
            object_plane,
            selected,
            admission_request,
            message,
            placement,
            granted_at_unix_ms,
            stop,
            binding,
            grant_mark,
            mut shared_grant,
        } = delivery;
        let runtime = self.runtime;
        let entry_id = self.entry_id.clone();
        let (home_job, access) = match &message {
            ExecutorMessage::Granted { request, batch, .. } => (
                authorize_command_objects(object_plane, selected, request, batch.as_ref()),
                authorize_accepted_command_scratch(
                    object_plane,
                    selected,
                    batch.as_ref(),
                    grant_mark.as_ref().map(|(marker, _)| marker),
                ),
            ),
            _ => unreachable!("the preflighted grant is immutable"),
        };
        let (scratch_access, admission) = match access {
            Ok(access) => {
                let access = access.map(|access| {
                    runtime
                        .accepted_scratch_accesses
                        .lock()
                        .unwrap()
                        .insert(key.clone(), access);
                    CommandScratchAccess {
                        runtime,
                        key: key.clone(),
                    }
                });
                let sent = runtime
                    .send_command_grant(orch, object_plane, selected, admission_request, message)
                    .await;
                (access, sent)
            }
            Err(refusal) => (None, Err(refusal)),
        };
        let sent = admission.is_ok();
        if sent {
            if let Some(control) = binding.as_ref() {
                control.accept_grant();
            }
            if let Some(job_id) = &home_job {
                observer.home_granted(job_id, &key.0);
            }
            shared_grant.delivered();
            self.granted_to = Some(selected.executor_id.clone());
            observer.purpose_dispatched(
                key,
                &selected.executor_id,
                selected.generation,
                granted_at_unix_ms,
            );
            if binding.is_some() {
                observer
                    .record_output_dispatch(db, &key.0, granted_at_unix_ms as i64)
                    .await;
            }
        }
        let cancelled_before_correlation = runtime.cancelled_leaders.lock().unwrap().remove(key)
            || stop.is_some_and(PlacementStop::is_stopped);
        if cancelled_before_correlation && sent {
            let _ = runtime.send_to(
                &selected.executor_id,
                selected.generation,
                ExecutorMessage::Cancel {
                    request_id: key.0.clone(),
                    attempt_id: key.1.clone(),
                },
            );
        }
        if !sent {
            drop(scratch_access);
            if let Some((marker, marked_at)) = &grant_mark {
                runtime
                    .take_back_operator_grant(
                        orch,
                        marker,
                        *marked_at,
                        None::<std::future::Ready<()>>,
                    )
                    .await;
            }
            let refusal = admission.expect_err("an unsent grant has an admission error");
            observer.grant_not_delivered(key);
            withdraw_claim(selected, &entry_id);
            runtime
                .queue
                .take(key, queue::TerminalState::Cancelled, unix_time_ms());
            revoke_command_objects(object_plane, selected, key, selected.generation);
            self.disarm();
            if let Some(control) = binding.as_ref() {
                if let Err(error) = control.discard_ungranted().await {
                    return Err(Box::new(grant_binding_failure(
                        GrantBindingError::Permanent(error),
                    )));
                }
            }
            let mut executed: ExecutedRequest = unsent_grant_outcome(*refusal).into();
            executed.account.placement = Some(placement);
            return Err(Box::new(executed));
        }
        Ok((placement, scratch_access))
    }
}

use cairn_common::executor_protocol::ProcessBatch;

fn unsent_grant_outcome(refusal: crate::runtime::AdmissionSendError) -> CellOutcome {
    use cairn_common::executor_protocol::AdmissionRejectionReason;

    let reason = if refusal.invalid_launch {
        AdmissionRejectionReason::RequestTooLarge
    } else if refusal.no_room {
        AdmissionRejectionReason::QueueFull
    } else {
        return executor_unavailable(refusal.diagnostic);
    };
    CellOutcome::Unavailable {
        reason: CellUnavailableReason::AdmissionRejected { reason },
        diagnostic: refusal.diagnostic,
    }
}

#[test]
fn only_a_grant_refused_for_room_is_waited_out() {
    let waits = |invalid_launch, no_room| {
        crate::placement::classify_cell_outcome(
            &unsent_grant_outcome(crate::runtime::AdmissionSendError {
                invalid_launch,
                no_room,
                diagnostic: "refused".into(),
                blockers: Vec::new(),
                reason: cairn_common::executor_protocol::PlacementRejectionReason::Drained,
            }),
            crate::placement::LinkRestoration::NotRestoring,
        )
        .is_capacity()
    };
    assert!(waits(false, true));
    assert!(!waits(false, false));
    assert!(!waits(true, false));
}

pub trait CommandExecutionObserver: CommandGrantObserver + WithdrawalHost {
    fn claim_check_at_grant<'a>(
        &'a self,
        key: &'a RequestIdentity,
        selected: &'a SelectedExecutor,
        at: u64,
    ) -> futures_util::future::BoxFuture<'a, ()>;
    fn grant_retired(&self, key: &RequestIdentity);
    fn operator_grant_record(&self, key: &RequestIdentity) -> Option<GrantRecord>;
    fn grant_mark_gate(&self) -> Option<Arc<tokio::sync::Semaphore>>;
    fn operator_act_granted(&self, key: &RequestIdentity, generation: u64);
    fn retire_attempt_publication(&self, request_id: &str, attempt_id: &str);
    fn left_running_attempt(&self, key: &RequestIdentity) -> Option<LeftRunningAttempt>;
}

struct CommandPlacementGuard<'a, H> {
    runtime: &'a FleetRuntime<H>,
    entry_id: &'a str,
    host: &'a dyn PlacementJoinHost,
}

impl<H> Drop for CommandPlacementGuard<'_, H> {
    fn drop(&mut self) {
        self.runtime
            .leave_dispatcher(self.entry_id, |rooms| self.host.room_refused(rooms));
    }
}

pub struct PreparedCommand {
    pub request: CellRequest,
    pub batch: Option<ProcessBatch>,
    pub preparation: crate::preparation::PreparedExecution,
}

impl<H> FleetRuntime<H> {
    async fn execute_entry(
        &self,
        orch: &dyn crate::host::FleetHost,
        command: PreparedCommand,
        stop: Option<&PlacementStop>,
        binding: Option<&dyn GrantBinding>,
        observer: &(impl CommandExecutionObserver + PlacementOfferObserver),
        join_host: &impl PlacementJoinHost,
    ) -> ExecutedRequest {
        let PreparedCommand {
            mut request,
            batch,
            preparation: prepared,
        } = command;
        let plan = match prepared.plan(&mut request, batch.as_ref()) {
            Ok(plan) => plan,
            Err(diagnostic) => {
                return CellOutcome::Unavailable {
                    reason: CellUnavailableReason::NoMatchingExecutor {
                        rejected: Vec::new(),
                    },
                    diagnostic,
                }
                .into();
            }
        };
        let crate::preparation::PreparedExecution {
            executor_config,
            object_plane,
            db,
            cell_client_env,
            placement_policy: _,
            wait_horizon,
            source_store,
            batch_compile_closures: _,
        } = prepared;
        let key = (request.request_id.clone(), request.attempt_id.clone());
        if let Some(outcome) = self.command_enqueue_refusal(&key, stop) {
            return outcome.into();
        }
        let stated_admission = plan.admission.clone();
        let request_suite = plan.suite.clone();
        let batch_items_share_the_machine = plan.parallel_width > 1;
        let profile_identity = request.command_resource_identity.clone();
        let seat = join_host.seat_snapshot(&key);
        let Some((entry_id, rx)) =
            self.enqueue_command(&request, batch.as_ref(), seat, wait_horizon)
        else {
            return executor_unavailable("duplicate cell request identity".into()).into();
        };
        let mut guard = EntryDropGuard {
            runtime: self,
            host: observer,
            request_id: key.0.clone(),
            attempt_id: key.1.clone(),
            entry_id: entry_id.clone(),
            granted_to: None,
            cause: None,
            armed: true,
        };
        if request.mutation_policy == cairn_common::executor_protocol::MutationPolicy::PureVerdict {
            orch.check_queue_registered(&request.project_id, &key).await;
            if self.queue.state_of(&entry_id).is_none() {
                guard.disarm();
                return CellOutcome::Cancelled {
                    request_id: key.0,
                    attempt_id: key.1,
                }
                .into();
            }
        }
        let plan = Arc::new(plan);
        let _joined = CommandPlacementGuard {
            runtime: self,
            entry_id: &entry_id,
            host: join_host,
        };
        let attempt = CommandAttempt {
            key: &key,
            stop,
            binding,
            join_host,
            fleet_host: orch,
        };
        let ClaimedCommand {
            selected,
            request,
            batch,
            profile_context,
            claimed_above_ceiling,
            shared_grant,
        } = match guard
            .claim_command(&attempt, request, batch, &plan, &cell_client_env, observer)
            .await
        {
            Ok(claim) => claim,
            Err(executed) => return *executed,
        };
        let PreflightedCommand {
            placement,
            admission_request,
            message,
        } = match guard.preflight_command(&key, &selected, executor_config, request, batch) {
            Ok(grant) => grant,
            Err(outcome) => {
                if let Some(control) = binding.as_ref() {
                    if let Err(error) = control.discard_ungranted().await {
                        return grant_binding_failure(GrantBindingError::Permanent(error));
                    }
                }
                return (*outcome).into();
            }
        };
        let (request, batch) = match &message {
            ExecutorMessage::Granted { request, batch, .. } => (request, batch),
            _ => unreachable!("the preflighted grant is immutable"),
        };
        if let Err(diagnostic) = self.bind_runner_context(
            batch.as_ref(),
            request,
            &selected.executor_id,
            selected.generation,
        ) {
            self.queue
                .take(&key, queue::TerminalState::Cancelled, unix_time_ms());
            guard.disarm();
            withdraw_claim(&selected, &entry_id);
            if let Some(control) = binding.as_ref() {
                if let Err(error) = control.discard_ungranted().await {
                    return grant_binding_failure(GrantBindingError::Permanent(error));
                }
            }
            return executor_unavailable(diagnostic).into();
        }
        let project_id = request.project_id.clone();
        let setup_identity = request.project_requirements.setup_identity.clone();
        let runs_in_home = request.pinned_executor_id.is_some();
        let granted_at_unix_ms = unix_time_ms();
        observer
            .claim_check_at_grant(&key, &selected, granted_at_unix_ms)
            .await;
        if self.cancelled_leaders.lock().unwrap().remove(&key)
            || stop.is_some_and(PlacementStop::is_stopped)
        {
            observer.grant_retired(&key);
            self.queue
                .take(&key, queue::TerminalState::Cancelled, unix_time_ms());
            guard.disarm();
            withdraw_claim(&selected, &entry_id);
            if let Some(control) = binding.as_ref() {
                if let Err(error) = control.discard_ungranted().await {
                    return grant_binding_failure(GrantBindingError::Permanent(error));
                }
            }
            return CellOutcome::Cancelled {
                request_id: key.0,
                attempt_id: key.1,
            }
            .into();
        }
        let (shared_grant, grant_mark) = match guard
            .record_command_grant(orch, &attempt, request, &selected, observer, shared_grant)
            .await
        {
            Ok(marked) => marked,
            Err(executed) => return *executed,
        };
        let (mut placement, scratch_access) = match guard
            .deliver_command_grant(
                orch,
                observer,
                CommandGrantDelivery {
                    key: &key,
                    db: &db,
                    object_plane: &object_plane,
                    selected: &selected,
                    admission_request: &admission_request,
                    message,
                    placement,
                    granted_at_unix_ms,
                    stop,
                    binding,
                    grant_mark,
                    shared_grant,
                },
            )
            .await
        {
            Ok(placement) => placement,
            Err(executed) => return *executed,
        };
        observer.operator_act_granted(&key, selected.generation);
        let CommandWaitOutcome {
            outcome,
            ended_by_runner,
            abandoned_grant,
        } = guard
            .wait_for_command_result(&key, granted_at_unix_ms, rx, &mut placement, binding)
            .await;
        drop(scratch_access);
        if abandoned_grant.is_some() && !self.owns_operator_act(&key) {
            observer.retire_attempt_publication(&key.0, &key.1);
            revoke_command_objects(&object_plane, &selected, &key, placement.generation);
        }
        let outcome = if selected.colocated {
            outcome
        } else {
            name_placement_in_object_refusal(outcome, &selected.executor_id, selected.generation)
        };
        let outcome = self.note_preparation_refusal(
            outcome,
            &selected.executor_id,
            &project_id,
            &setup_identity,
            runs_in_home,
        );
        guard
            .finish_command(
                CommandSettlement {
                    outcome,
                    ended_by_runner,
                    abandoned_grant,
                    placement,
                    claimed_above_ceiling,
                    granted_at_unix_ms,
                    stated_admission: stated_admission.as_ref(),
                },
                CompletionObservation {
                    db,
                    selected: &selected,
                    request: &admission_request,
                    source_store: source_store.as_deref(),
                    profile_identity: profile_identity.as_ref(),
                    profile_context: &profile_context,
                    request_suite: request_suite.as_deref(),
                    batch_suites: &plan.batch_suites,
                    batch_items_share_the_machine,
                },
                || observer.left_running_attempt(&key),
            )
            .await
    }
}

impl<H> FleetRuntime<H> {
    pub async fn release_workspace_residencies(
        &self,
        host: &dyn ResidencyHost,
        executor_id: &str,
        generation: u64,
    ) -> bool {
        use cairn_common::executor_protocol::{ResidencyFence, ResidencyOperation};

        let (selected, fences) = {
            let connections = self.connections.lock();
            let Some(entry) = connections
                .get(executor_id)
                .filter(|entry| entry.generation == generation)
            else {
                return false;
            };
            let fences: Vec<_> = entry
                .occupancy()
                .cells
                .iter()
                .filter_map(|cell| {
                    let residency = cell.residency.as_ref()?;
                    Some(ResidencyFence {
                        holder: residency.holder.clone(),
                        incarnation_id: residency.incarnation_id.clone(),
                        cell_epoch: cell.cell_epoch,
                    })
                })
                .collect();
            (selected_executor(entry), fences)
        };
        let releases = fences.into_iter().map(|fence| {
            self.dispatch_prepared_residency(
                host,
                PreparedResidencyDispatch {
                    selected: selected.clone(),
                    executor_config: ResidencyRuntimeConfig::NotRequired,
                    operation: ResidencyOperation::Release { fence },
                    admission_request: None,
                    object_request: None,
                    object_plane: None,
                },
            )
        });
        futures_util::future::join_all(releases)
            .await
            .into_iter()
            .all(|result| {
                matches!(
                    result,
                    ResidencyResult::Released { .. }
                        | ResidencyResult::Failed {
                            kind: ResidencyFailureKind::NotFound,
                            ..
                        }
                )
            })
    }
}

#[cfg(test)]
mod materialization_selection_tests {
    use super::*;
    use crate::testing::{dev_instance_request, fleet_entry_at, materialization_read_cell};
    use cairn_common::executor_protocol::ResidencyFence;

    fn connection() -> crate::connection::ExecutorConnectionState {
        fleet_entry_at("executor", "macos", 0, &[], 1_000_000_000).1
    }

    #[test]
    fn materialization_read_selection_is_stable_across_snapshot_order() {
        let repository = dev_instance_request("identity").repository.identity();
        let select = |reverse: bool| {
            let pool = FleetRuntime::<()>::default().open_admission_for_test();
            let mut connection = connection();
            Arc::make_mut(&mut connection.snapshot).cells = vec![
                materialization_read_cell("cell-b", "job"),
                materialization_read_cell("cell-a", "job"),
            ];
            if reverse {
                Arc::make_mut(&mut connection.snapshot).cells.reverse();
            }
            pool.connections
                .lock()
                .insert("executor".into(), connection);
            pool.select_materialization_read_candidate("run", "job", "p", &repository, "base")
                .unwrap()
                .cell_id
        };
        assert_eq!(select(false), "cell-a");
        assert_eq!(select(true), "cell-a");
    }

    #[test]
    fn materialization_read_selection_rejects_owner_mismatch() {
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let mut connection = connection();
        Arc::make_mut(&mut connection.snapshot).cells =
            vec![materialization_read_cell("cell", "different-job")];
        let repository = dev_instance_request("identity").repository.identity();
        pool.connections
            .lock()
            .insert("executor".into(), connection);
        assert!(matches!(
            pool.select_materialization_read_candidate("run", "job", "p", &repository, "base"),
            Err(MaterializationReadFailureKind::NoActiveMaterializationLease)
        ));
    }

    fn same_id_cell_in_other_project(
        held_by: Option<&str>,
    ) -> cairn_common::executor_protocol::PersistentCellState {
        let mut cell = materialization_read_cell("slot-1", held_by.unwrap_or("idle"));
        cell.project_id = "other".into();
        match held_by {
            Some(_) => {
                cell.residency.as_mut().unwrap().incarnation_id = "incarnation-other".into();
            }
            None => {
                cell.lifecycle = cairn_common::executor_protocol::PersistentCellLifecycle::Idle;
                cell.residency = None;
            }
        }
        cell
    }

    fn select_with_colliding_cell(
        colliding: cairn_common::executor_protocol::PersistentCellState,
    ) -> Result<MaterializationReadCandidate, MaterializationReadFailureKind> {
        let repository = dev_instance_request("identity").repository.identity();
        let pool = FleetRuntime::<()>::default().open_admission_for_test();
        let mut connection = connection();
        Arc::make_mut(&mut connection.snapshot).cells =
            vec![colliding, materialization_read_cell("slot-1", "job")];
        pool.connections
            .lock()
            .insert("executor".into(), connection);
        pool.select_materialization_read_candidate("run", "job", "p", &repository, "base")
    }

    fn expected_fence() -> ResidencyFence {
        ResidencyFence {
            holder: ResidencyHolder::Job {
                job_id: "job".into(),
            },
            incarnation_id: "incarnation-slot-1".into(),
            cell_epoch: 7,
        }
    }

    #[test]
    fn materialization_read_survives_an_idle_cell_sharing_its_id_in_another_project() {
        let candidate = select_with_colliding_cell(same_id_cell_in_other_project(None)).unwrap();
        assert_eq!(candidate.cell_id, "slot-1");
        assert_eq!(candidate.fence, expected_fence());
    }

    #[test]
    fn materialization_read_fences_its_own_holder_not_another_projects() {
        let candidate =
            select_with_colliding_cell(same_id_cell_in_other_project(Some("other-job"))).unwrap();
        assert_eq!(candidate.fence, expected_fence());
    }
}

impl<H: Send> FleetRuntime<H> {
    pub async fn execute_prepared_command(
        &self,
        host: &dyn crate::host::FleetHost,
        command: PreparedCommand,
        stop: Option<&PlacementStop>,
        binding: Option<&dyn GrantBinding>,
        observer: &(impl CommandExecutionObserver + PlacementOfferObserver),
        join_host: &impl PlacementJoinHost,
    ) -> ExecutedRequest {
        let key = (
            command.request.request_id.clone(),
            command.request.attempt_id.clone(),
        );
        let mut executed = cairn_platform::stack::off_frame(|| {
            self.execute_entry(host, command, stop, binding, observer, join_host)
        })
        .await;
        if stop.is_some() {
            self.cancelled_leaders.lock().unwrap().remove(&key);
        }
        executed.account.cancel_cause = self.cancel_causes.lock().unwrap().take(&key);
        if executed.account.left_running.is_none()
            && !self.has_deferred_result_acknowledgements(&key.0)
        {
            self.settle_request_publication(&key.0);
        }
        // WHY: each annotation counts one display of a notice, which holds only because no caller
        // re-presents a `NoMatchingExecutor` it got from here: placement classifies it structural,
        // so neither the run loop nor a check lane retries it.
        host.annotate_placement_refusal(&mut executed.outcome).await;
        executed
    }
}

pub trait ExecutorIngressHost: Send + Sync {
    fn scrub_outcome(&self, outcome: &mut CellOutcome);
    fn machine_facts_posted(&self, executor_id: &str);
    fn publisher_facts_posted(&self, executor_id: &str);
    fn memory_facts_posted(&self, executor_id: &str);
    fn placement_room_changed(&self, executor_id: &str);
    fn dispatch_room_refusals(&self, machines: Vec<String>);
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn handle_executor_message_with_host(
        self: &Arc<Self>,
        host: &impl ExecutorIngressHost,
        executor_id: &str,
        generation: u64,
        message: ExecutorMessage,
    ) -> bool {
        if !matches!(message, ExecutorMessage::Result { .. })
            && self
                .connections
                .lock()
                .get(executor_id)
                .is_none_or(|entry| entry.generation != generation)
        {
            return false;
        }
        match message {
            ExecutorMessage::Result {
                request_id,
                attempt_id,
                outcome,
            } => self.receive_execution_result(
                |outcome| host.scrub_outcome(outcome),
                executor_id,
                generation,
                request_id,
                attempt_id,
                outcome,
            ),
            ExecutorMessage::ResidentProcessEvent { event } => {
                if self.resident_event_is_current(executor_id, generation, &event) {
                    self.end_relay_of_exited_process(executor_id, &event);
                    for event in self.settle_resident_event(executor_id, event) {
                        self.publish_resident_process_event(event);
                    }
                }
                false
            }
            ExecutorMessage::SnapshotResponse { .. } => false,
            ExecutorMessage::HealthUpdated { health } => {
                self.apply_executor_health_observed(executor_id, generation, health, || {
                    host.memory_facts_posted(executor_id)
                });
                false
            }
            ExecutorMessage::SnapshotUpdated { snapshot, health } => self
                .apply_executor_snapshot_observed(
                    executor_id,
                    generation,
                    snapshot,
                    health,
                    || host.memory_facts_posted(executor_id),
                ),
            ExecutorMessage::WorkPolicyApplied {
                generation: reported,
                revision,
                status,
            } => {
                let accepted = generation == reported
                    && self
                        .connections
                        .lock()
                        .get_mut(executor_id)
                        .filter(|entry| entry.generation == generation)
                        .and_then(|entry| entry.work_policy.as_mut())
                        .is_some_and(|policy| policy.acknowledge(revision, status));
                if accepted {
                    self.connection_ready.notify_waiters();
                    host.machine_facts_posted(executor_id);
                }
                accepted
            }
            ExecutorMessage::Heartbeat {
                advertisement,
                health,
                last_update,
                machine,
            } => {
                // WHY: the report is paced off the executor's own beat rather than a runner-side
                // timer, so both sides size the reap window from one constant.
                self.report_waiting_requests(executor_id, generation);
                let changes = self.update_advertisement_and_health(
                    executor_id,
                    generation,
                    advertisement,
                    health,
                    last_update,
                    machine,
                );
                self.publish_advertisement_changes_with_host(host, executor_id, generation, changes)
            }
            ExecutorMessage::AdvertisementUpdated { advertisement } => {
                let changes =
                    self.update_advertisement_with(executor_id, generation, advertisement, |_| {});
                self.publish_advertisement_changes_with_host(host, executor_id, generation, changes)
            }
            ExecutorMessage::WarmRootsChanged { revision, change } => {
                self.apply_warm_roots(executor_id, generation, revision, change);
                false
            }
            ExecutorMessage::MachineSampled { sample } => {
                self.record_machine_sample(executor_id, generation, sample, || {
                    host.memory_facts_posted(executor_id)
                });
                false
            }
            ExecutorMessage::Room { seq, room } => {
                if self.post_placement_room(executor_id, generation, seq, room, |rooms| {
                    host.dispatch_room_refusals(rooms)
                }) {
                    host.placement_room_changed(executor_id);
                }
                false
            }
            ExecutorMessage::InfrastructureDiagnostic { diagnostic } => {
                self.queue
                    .fail_claims_for(executor_id, &diagnostic, unix_time_ms());
                self.settle_purpose_debts_for_lost_machine(executor_id, &diagnostic);
                self.fail_calls_for_executor(executor_id, &diagnostic);
                false
            }
            ExecutorMessage::ExactScratchProbeResult {
                correlation_id,
                scratch_id,
                result,
                finite_holders_only,
            } => {
                use crate::runtime::ExactScratchAvailability;
                let result = result.map(|blockers| {
                    if blockers.is_empty() {
                        ExactScratchAvailability::Clear
                    } else if finite_holders_only {
                        ExactScratchAvailability::FiniteHolders(blockers)
                    } else {
                        ExactScratchAvailability::Blocked(blockers)
                    }
                });
                self.complete_exact_scratch_probe(
                    executor_id,
                    generation,
                    &correlation_id,
                    &scratch_id,
                    result,
                );
                false
            }
            ExecutorMessage::NodeScratchDeleted { scratch_id } => {
                self.emit_node_scratch_event(crate::node_scratch::NodeScratchEvent::Deleted {
                    executor_id: executor_id.to_owned(),
                    scratch_id,
                });
                false
            }
            other => self.handle_execution_response(
                executor_id,
                generation,
                other,
                |machines| host.dispatch_room_refusals(machines),
                |executor_id| host.machine_facts_posted(executor_id),
            ),
        }
    }

    pub fn publish_advertisement_changes_with_host(
        self: &Arc<Self>,
        host: &impl ExecutorIngressHost,
        executor_id: &str,
        generation: u64,
        changes: Option<crate::connection::AdvertisementChanges>,
    ) -> bool {
        let Some(changes) = changes else {
            return false;
        };
        if changes.isolation_changed || changes.recovered {
            self.publisher_changes.bump();
            host.publisher_facts_posted(executor_id);
        }
        if changes.containment_changed || changes.recovered {
            self.observe_facts_change(crate::host::FleetFactsChange::Executor(executor_id));
        }
        if let Some(replicas) = changes.replicas {
            self.emit_node_scratch_event(crate::node_scratch::NodeScratchEvent::Advertised {
                executor_id: executor_id.to_owned(),
                generation,
                replicas,
            });
        }
        host.memory_facts_posted(executor_id);
        if self.retire_public_requirements(&changes.public_repositories, executor_id) {
            let machines: Vec<String> = self.connections.lock().keys().cloned().collect();
            for machine in machines {
                host.machine_facts_posted(&machine);
            }
        }
        true
    }
}

#[cfg(test)]
mod waiting_report_tests {
    use super::*;
    use crate::dispatcher::Dispatcher;
    use crate::testing::targeted_request;
    use cairn_common::wire_vocabulary::CellAdmissionKind;
    use cairn_config::fleet::COLOCATED_EXECUTOR_ID;

    fn with_dispatcher<T>(pool: &FleetRuntime<()>, act: impl FnOnce(&mut Dispatcher) -> T) -> T {
        act(&mut pool.placing.lock().unwrap().core)
    }

    pub(super) fn claim_entry(
        pool: &FleetRuntime<()>,
        key: &RequestIdentity,
        executor_id: &str,
        generation: u64,
        requesting_job_id: Option<&str>,
    ) -> oneshot::Receiver<CellOutcome> {
        let (entry_id, receiver) = enqueue_entry(pool, key, requesting_job_id);
        assert!(
            pool.queue.offer(
                &entry_id,
                executor_id,
                executor_id,
                generation,
                unix_time_ms()
            ),
            "a freshly queued entry can be offered"
        );
        assert_eq!(
            pool.queue
                .claim(&entry_id, executor_id, generation, unix_time_ms()),
            queue::ClaimVerdict::Granted,
            "the machine the entry was offered to can claim it"
        );
        receiver
    }

    pub(super) fn enqueue_entry(
        pool: &FleetRuntime<()>,
        key: &RequestIdentity,
        requesting_job_id: Option<&str>,
    ) -> (String, oneshot::Receiver<CellOutcome>) {
        let mut request = targeted_request("linux");
        request.request_id.clone_from(&key.0);
        request.attempt_id.clone_from(&key.1);
        request.requesting_job_id = requesting_job_id.map(str::to_string);
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        pool.queue
            .enqueue(
                queue::NewEntry {
                    request,
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                unix_time_ms(),
            )
            .expect("a fresh request identity enqueues")
    }

    #[test]
    fn the_waiting_report_names_exactly_the_requests_with_a_live_waiter() {
        let pool = FleetRuntime::<()>::default();
        let (live_tx, _live_rx) = oneshot::channel::<CellOutcome>();
        let (abandoned_tx, abandoned_rx) = oneshot::channel::<CellOutcome>();
        drop(abandoned_rx);
        drop((live_tx, abandoned_tx));
        let live_key = ("live".to_string(), "attempt".to_string());
        let abandoned_key = ("abandoned".to_string(), "attempt".to_string());
        let _live_holder = claim_entry(&pool, &live_key, COLOCATED_EXECUTOR_ID, 1, None);
        drop(claim_entry(
            &pool,
            &abandoned_key,
            COLOCATED_EXECUTOR_ID,
            1,
            None,
        ));
        assert_eq!(
            pool.waiting_request_ids(COLOCATED_EXECUTOR_ID, 1),
            vec!["live".to_string()]
        );

        let holder = ResidencyHolder::Job {
            job_id: "job-1".into(),
        };
        let _acquire_rx = claim_entry(
            &pool,
            &(
                residency_queue_entry_id(&holder),
                RESIDENCY_ACQUIRE_ATTEMPT_ID.into(),
            ),
            COLOCATED_EXECUTOR_ID,
            1,
            None,
        );
        assert_eq!(
            pool.waiting_request_ids(COLOCATED_EXECUTOR_ID, 1),
            vec!["live".to_string(), residency_queue_entry_id(&holder)]
        );

        drop(_live_holder);
        pool.queue
            .fail_claims_for(COLOCATED_EXECUTOR_ID, "test teardown", unix_time_ms());
        pool.pending_residency.lock().unwrap().clear();
        assert!(pool
            .waiting_request_ids(COLOCATED_EXECUTOR_ID, 1)
            .is_empty());
    }

    #[test]
    fn a_waiting_report_never_asserts_liveness_for_another_link() {
        let pool = FleetRuntime::<()>::default();
        let holder = ResidencyHolder::Job {
            job_id: "shared-job".into(),
        };
        let shared_entry_id = residency_queue_entry_id(&holder);

        let _remote_rx = claim_entry(
            &pool,
            &(shared_entry_id.clone(), "remote".into()),
            "remote-executor",
            1,
            None,
        );
        let _stale_rx = claim_entry(
            &pool,
            &(shared_entry_id.clone(), "stale".into()),
            COLOCATED_EXECUTOR_ID,
            1,
            None,
        );

        assert_eq!(
            pool.waiting_request_ids("remote-executor", 1),
            vec![shared_entry_id.clone()],
            "the link that owns the waiter is told about it"
        );
        assert!(
            pool.waiting_request_ids(COLOCATED_EXECUTOR_ID, 2)
                .is_empty(),
            "a live waiter on another link, and on a bounced generation of this one, must not \
                 assert liveness for an entry queued here"
        );
        assert_eq!(
            pool.waiting_request_ids(COLOCATED_EXECUTOR_ID, 1),
            vec![shared_entry_id],
            "the generation that does own a waiter still hears about it"
        );
    }

    #[test]
    fn a_waiting_report_names_a_reserved_entry_until_its_hold_ends() {
        use crate::dispatcher::{Candidate, Waiting};
        use cairn_common::executor_protocol::{
            Allowance, AnnouncedRoom, CellCommandClass, CompileSlots, DiskRoom, MemoryRoom, Need,
            ResourceReservation, ResourceReservationSource,
        };
        const GIB: u64 = 1 << 30;
        let now = unix_time_ms();
        let need = Need::of(
            &ResourceReservation {
                memory_bytes: 8 * GIB,
                disk_growth_bytes: GIB,
                concurrency_units: 8,
                source: ResourceReservationSource::Learned,
                ..ResourceReservation::default()
            },
            CellCommandClass::Other,
            cairn_common::wire_vocabulary::CellAdmissionKind::Command,
            false,
            cairn_common::pipe_health::PipeFloorWork::Process,
            true,
            None,
            CompileSlots::of(8),
        );
        let busy = AnnouncedRoom {
            slots: CompileSlots::of(32),
            compiling: 0,
            test_cores: 0,
            standing: Default::default(),
            cores: Allowance {
                limit: 32,
                committed: 32,
            },
            memory: Some(MemoryRoom {
                available_bytes: 64 * GIB,
                owed_bytes: 0,
                total_bytes: 64 * GIB,
            }),
            memory_budget: None,
            disk: Some(DiskRoom {
                free_bytes: 1_000 * GIB,
                watermark_bytes: 10 * GIB,
                reserved_bytes: 0,
                inodes: None,
            }),
            disk_budget: None,
            reclaimable_memory_bytes: 0,
            alone: None,
            cell_room: None,
            provisioning: Vec::new(),
            holds: Vec::new(),
            closures: Vec::new(),
            transient_work: None,
        };
        let candidates = |machines: &[&str]| {
            machines
                .iter()
                .map(|machine| {
                    (
                        machine.to_string(),
                        Candidate {
                            need: need.clone(),
                            os: String::new(),
                            warm: false,
                            preference: Default::default(),
                            key: Default::default(),
                            away: false,
                            idle_fallback: Default::default(),
                            hosted: None,
                        },
                    )
                })
                .collect::<HashMap<_, _>>()
        };
        let reserved = |machines: &[&str]| {
            let pool = FleetRuntime::<()>::default();
            let key = ("held".to_string(), "attempt".to_string());
            let (entry_id, waiter) = enqueue_entry(&pool, &key, None);
            let waiting = Waiting {
                entry_id: entry_id.clone(),
                seat: crate::seat::Seat::cadence(now),
                priority: cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
                queued_at_unix_ms: now,
                sequence: 0,
                horizon_unix_ms: now + 3_600_000,
                reserve_from_unix_ms: now,
                pinned_interactive_compile: None,
                candidates: candidates(machines),
                warm_home: None,
                may_spill: true,
            };
            with_dispatcher(&pool, |core| {
                let mut admit = |_: &str, _: &str| true;
                for machine in machines {
                    core.attach_link(machine, 1, now, &mut admit);
                    core.set_room(machine, 1, 1, busy.clone(), now, &mut admit);
                }
                let joined = core.enqueue(waiting, now, &mut admit);
                assert_eq!(joined.assigned.len(), 1);
                assert!(joined.assigned[0].reserve);
                assert_eq!(joined.assigned[0].executor_id, "exec");
                core.decline(&entry_id, "exec", 1, now, &mut admit);
                assert_eq!(core.reserved_on(&entry_id), Some("exec"));
            });
            (pool, entry_id, waiter)
        };
        let named = |pool: &FleetRuntime<()>, executor_id: &str, generation: u64| {
            pool.waiting_request_ids(executor_id, generation)
        };
        let held = vec!["held".to_string()];

        let (pool, entry_id, _waiter) = reserved(&["exec", "other"]);
        assert_eq!(named(&pool, "exec", 1), held);
        assert!(named(&pool, "other", 1).is_empty(), "another link");
        assert!(named(&pool, "exec", 2).is_empty(), "another generation");
        with_dispatcher(&pool, |core| {
            core.claimed(&entry_id, "other", now, &mut |_, _| true)
        });
        assert!(named(&pool, "exec", 1).is_empty(), "claimed elsewhere");

        let (pool, entry_id, _waiter) = reserved(&["exec"]);
        with_dispatcher(&pool, |core| {
            core.withdraw(&entry_id, now, &mut |_, _| true)
        });
        assert!(named(&pool, "exec", 1).is_empty(), "withdrawn");

        let (pool, _, waiter) = reserved(&["exec"]);
        drop(waiter);
        assert!(named(&pool, "exec", 1).is_empty(), "its waiter went away");

        let (pool, entry_id, _waiter) = reserved(&["exec", "other"]);
        with_dispatcher(&pool, |core| {
            let moved =
                core.set_candidates(&entry_id, candidates(&["other"]), now, &mut |_, _| true);
            assert!(moved.assigned[0].reserve);
        });
        assert!(
            named(&pool, "exec", 1).is_empty(),
            "moved to another machine"
        );
        assert_eq!(
            named(&pool, "other", 1),
            held,
            "asked of the machine it moved to"
        );

        let (pool, entry_id, _waiter) = reserved(&["exec"]);
        let read_first = pool.reserved_on_link("exec", 1);
        assert!(pool.queue.offer(&entry_id, "exec", "exec", 1, now));
        assert_eq!(
            pool.queue.waiting_request_ids("exec", 1, &read_first),
            held,
            "re-offered between the two reads"
        );
        assert_eq!(named(&pool, "exec", 1), held, "offered");

        let (pool, _, _waiter) = reserved(&["exec"]);
        with_dispatcher(&pool, |core| core.detach("exec", 1, now, &mut |_, _| true));
        assert!(named(&pool, "exec", 1).is_empty(), "its link ended");
    }
}

#[cfg(test)]
mod link_lifetime_tests;

#[cfg(test)]
mod terminal_identity_tests {
    use super::*;

    #[test]
    fn mismatched_terminal_identity_is_rejected() {
        let outcome = CellOutcome::Cancelled {
            request_id: "r".into(),
            attempt_id: "old".into(),
        };
        assert!(!outcome_matches(&outcome, "r", "new"));
    }
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub fn preempt_execution(
        self: &Arc<Self>,
        request: RequestIdentity,
        preemption: Preemption,
    ) -> bool {
        if self.queue.binding_of(&request).is_none() {
            return false;
        }
        log::info!(
            "inference: preempting request {} attempt {}: {}",
            request.0,
            request.1,
            preemption.sentence()
        );
        self.retire_item(&request, CancelCause::Preempted(Arc::new(preemption)));
        true
    }
}

struct QueuedCheckWithdrawal<'a, H: Send + 'static> {
    fleet: &'a FleetRuntime<H>,
    entry_id: queue::EntryId,
}

impl<H: Send + 'static> Drop for QueuedCheckWithdrawal<'_, H> {
    fn drop(&mut self) {
        if let Some((executor, generation, verdict)) = self
            .fleet
            .queue
            .finish_queued_withdrawal(&self.entry_id, unix_time_ms())
        {
            self.fleet
                .answer_claim(&self.entry_id, &executor, generation, verdict, |machines| {
                    self.fleet.note_dispatch_room_refusals(machines)
                });
        }
    }
}

struct QueuedHoldDelivery<'a, H: Send + 'static> {
    fleet: &'a FleetRuntime<H>,
    subscriber: RequestIdentity,
    key: crate::coalescing::CoalescingKey,
    original: Option<oneshot::Sender<crate::coalescing::CoalescedDelivery<H>>>,
    deferred: Option<oneshot::Receiver<crate::coalescing::CoalescedDelivery<H>>>,
}

impl<H: Send + 'static> QueuedHoldDelivery<'_, H> {
    fn settle(mut self, line: String) {
        if let Some(original) = self.original.take() {
            let _ = original.send(Err(crate::coalescing::CoalescedWaitError::Held(line)));
        }
    }
}

impl<H: Send + 'static> Drop for QueuedHoldDelivery<'_, H> {
    fn drop(&mut self) {
        let Some(original) = self.original.take() else {
            return;
        };
        {
            let mut registry = self.fleet.in_flight.lock().unwrap();
            if registry.subscriber_keys.get(&self.subscriber) == Some(&self.key) {
                if let Some(waiter) = registry
                    .by_key
                    .get_mut(&self.key)
                    .and_then(|execution| execution.subscribers.get_mut(&self.subscriber))
                {
                    waiter.waiter = original;
                    return;
                }
            }
        }
        if let Some(deferred) = self.deferred.take() {
            self.fleet.spawn_placement_task(async move {
                if let Ok(delivery) = deferred.await {
                    let _ = original.send(delivery);
                }
            });
        }
    }
}

enum QueuedCheckWithdrawalTarget {
    Request(String, CancelCause, bool),
    Hold {
        consumer: &'static str,
        consumer_ref: String,
        check_name: String,
        line: String,
    },
    MainCadence(RequestIdentity),
}

impl<H: Send + 'static> FleetRuntime<H> {
    pub async fn withdraw_queued_main_cadence(
        self: &Arc<Self>,
        purpose: &crate::purpose::PurposeKey,
        check_name: &str,
    ) -> Result<bool, String> {
        // WHY: The withdrawal outlives a caller that stops waiting, so it names the subscriber
        // pending now; by purpose alone, a late one would withdraw the lane's successor.
        let subscribers =
            self.check_subscribers("main_cadence", purpose.as_str(), Some(check_name));
        let pending = {
            let registry = self.in_flight.lock().unwrap();
            let mut pending = subscribers
                .into_iter()
                .filter(|subscriber| registry.subscriber_keys.contains_key(subscriber));
            match (pending.next(), pending.next()) {
                (Some(subscriber), None) => subscriber,
                _ => return Ok(false),
            }
        };
        self.settle_queued_check_withdrawal(
            QueuedCheckWithdrawalTarget::MainCadence(pending),
            std::future::ready(Ok(true)),
        )
        .await
    }

    pub async fn hold_queued_check(
        self: &Arc<Self>,
        consumer: &'static str,
        consumer_ref: &str,
        check_name: &str,
        line: String,
        persist: impl std::future::Future<Output = Result<bool, String>> + Send + 'static,
    ) -> Result<bool, String> {
        self.settle_queued_check_withdrawal(
            QueuedCheckWithdrawalTarget::Hold {
                consumer,
                consumer_ref: consumer_ref.into(),
                check_name: check_name.into(),
                line,
            },
            persist,
        )
        .await
    }

    pub async fn withdraw_queued_check_request(
        self: &Arc<Self>,
        row_id: &str,
        cause: CancelCause,
        allow_unsubmitted: bool,
        persist: impl std::future::Future<Output = Result<bool, String>> + Send + 'static,
    ) -> Result<bool, String> {
        self.settle_queued_check_withdrawal(
            QueuedCheckWithdrawalTarget::Request(row_id.into(), cause, allow_unsubmitted),
            persist,
        )
        .await
    }

    async fn settle_queued_check_withdrawal(
        self: &Arc<Self>,
        target: QueuedCheckWithdrawalTarget,
        persist: impl std::future::Future<Output = Result<bool, String>> + Send + 'static,
    ) -> Result<bool, String> {
        let fleet = self.clone();
        let (send, receive) = oneshot::channel();
        self.spawn_placement_task(async move {
            let result = fleet.withdraw_queued_check_consumer(target, persist).await;
            let _ = send.send(result);
        });
        receive
            .await
            .map_err(|_| "fleet queued check withdrawal ended without a decision".to_string())?
    }

    async fn withdraw_queued_check_consumer(
        self: &Arc<Self>,
        target: QueuedCheckWithdrawalTarget,
        persist: impl std::future::Future<Output = Result<bool, String>> + Send,
    ) -> Result<bool, String> {
        let gate = self.check_adoption_mutation();
        let _adoption = gate.lock().await;
        use crate::coalescing::CoalescedWaitError;
        let cadence = matches!(&target, QueuedCheckWithdrawalTarget::MainCadence(_));
        let (subscribers, outcome) = match target {
            QueuedCheckWithdrawalTarget::Request(row_id, cause, allow_unsubmitted) => {
                let subscribers = self.requested_subscribers(&row_id);
                if allow_unsubmitted && subscribers.is_empty() {
                    return persist.await;
                }
                (subscribers, CoalescedWaitError::Cancelled(cause))
            }
            QueuedCheckWithdrawalTarget::Hold {
                consumer,
                consumer_ref,
                check_name,
                line,
            } => (
                self.check_subscribers(consumer, &consumer_ref, Some(&check_name)),
                CoalescedWaitError::Held(line),
            ),
            QueuedCheckWithdrawalTarget::MainCadence(subscriber) => (
                vec![subscriber],
                CoalescedWaitError::Cancelled(CancelCause::Superseded),
            ),
        };
        let held = matches!(&outcome, CoalescedWaitError::Held(_));
        let (subscriber, leader, reservation, hold_delivery) = {
            let mut registry = self.in_flight.lock().unwrap();
            let mut candidates = subscribers.iter().filter_map(|subscriber| {
                let key = registry.subscriber_keys.get(subscriber)?;
                Some((subscriber, key))
            });
            let Some((subscriber, key)) = candidates.next() else {
                return Ok(false);
            };
            if candidates.next().is_some() {
                return Ok(false);
            }
            let key = key.clone();
            let Some(waiter) = registry
                .by_key
                .get_mut(&key)
                .and_then(|execution| execution.subscribers.get_mut(subscriber))
            else {
                return Ok(false);
            };
            let Some(entry_id) = self.queue.reserve_queued_withdrawal(&key.leader) else {
                return Ok(false);
            };
            // WHY: Physical completion can remove this execution during persistence, but only
            // the hold decision owns delivery to this subscriber until persistence settles.
            let hold_delivery = held.then(|| {
                let (send, receive) = oneshot::channel();
                let original = std::mem::replace(&mut waiter.waiter, send);
                QueuedHoldDelivery {
                    fleet: self,
                    subscriber: subscriber.clone(),
                    key: key.clone(),
                    original: Some(original),
                    deferred: Some(receive),
                }
            });
            (
                subscriber.clone(),
                key.leader.clone(),
                QueuedCheckWithdrawal {
                    fleet: self,
                    entry_id,
                },
                hold_delivery,
            )
        };
        if !persist.await? {
            return Ok(false);
        }
        let evidence = match &outcome {
            CoalescedWaitError::Held(line) => line.as_str(),
            _ => "superseded before any machine claimed it",
        };
        self.retire_queued_adoption_consumer(&subscriber, evidence);
        if cadence {
            // WHY: The successor's admission retires whatever run still holds the purpose, claimed
            // or not, so a run other consumers keep must stop holding it before the waiter wakes.
            self.settle_leader_purpose(&leader, None);
        }
        let detail = match &outcome {
            CoalescedWaitError::Held(line) => line.clone(),
            _ => "withdrawn before any machine claimed it".into(),
        };
        let remove_placement = || {
            self.queue.withdraw(&leader, detail.clone(), unix_time_ms());
            if held {
                self.withdraw_dispatcher(&reservation.entry_id, |rooms| {
                    self.note_dispatch_room_refusals(rooms)
                });
            }
        };
        let retired = match self.detach_coalesced_waiter(&subscriber, Some(outcome)) {
            crate::coalescing::Detachment::Retired { .. } => true,
            crate::coalescing::Detachment::Released { .. } => false,
            crate::coalescing::Detachment::Unknown => !self
                .in_flight
                .lock()
                .unwrap()
                .by_key
                .iter()
                .any(|(key, execution)| key.leader == leader && !execution.subscribers.is_empty()),
        };
        if retired {
            remove_placement();
        }
        drop(reservation);
        if let Some(delivery) = hold_delivery {
            delivery.settle(detail);
        }
        Ok(true)
    }
}

#[cfg(test)]
mod dispatch_connection_generation_tests {
    use super::*;
    use crate::testing::{fleet_entry, NOW};

    #[test]
    fn residency_dispatch_fences_the_selected_connection_generation() {
        let (id, entry) = fleet_entry("fedora", "linux", 0, &[]);
        let selected = SelectedExecutor {
            executor_id: id.clone(),
            device_id: entry.identity.device_id.clone(),
            generation: entry.generation,
            capacity_revision: entry.capacity_revision,
            memory_brake: false,
            sender: entry.sender.clone(),
            colocated: false,
            capabilities: entry.advertisement.capabilities.clone(),
            peer_protocol: entry.peer_protocol,
        };
        let mut reconnected = entry;
        reconnected.generation += 1;
        selected_link_dispatch_error(&HashMap::from([(id, reconnected)]), &selected, NOW).unwrap();
    }
}
