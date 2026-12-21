use super::node_scratch::NodeScratchEvent;
use super::purpose::{PurposeAdmissionGuard, PurposeGate};
#[cfg(test)]
use super::ResultAckProbe;
use super::{
    assignments, check_index_from_stream_id, output_guard, purpose, queue,
    register_manual_check_publications, CheckDispatch, CoalescedCellOutcome, CoalescedDelivery,
    CoalescedSubscriber, CoalescedWaitError, DeferredResultAck, Fleet, InFlightExecution,
    LeaderSettlement, PureVerdictBatchItem, RequestIdentity,
};
use crate::runs::batches::types::{ResolvedRunBatch, RunSpec};
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, CellUnavailableReason, ExecutorMessage, ExecutorSubstrateEvidence,
    ExecutorSubstrateState, FleetSnapshot, MutationPolicy, PlacementWorkClass, ProcessBatch,
    ProcessBatchExecution, ProcessBatchItem, ProcessSandboxMode, RunnerCallback,
    RunnerCallbackResult,
};
use cairn_domain::CheckResultIdentity;
use cairn_fleet::callback_sink::CallbackSink;
use cairn_fleet::callback_sink::{RunnerCallbackContext, RunnerContextEntry};
use cairn_fleet::check_declaration::{
    check_batch_containment, check_process_batch, verdict_process_batch,
};
use cairn_fleet::coalescing::{check_subscriber, restamp_outcome, CoalescingKey, PlacementDemand};
use cairn_fleet::execution_lifetime::{CancelCause, CellAccount, UnboundResult};
use cairn_fleet::execution_lifetime::{
    CommandExecutionObserver, CommandGrantObserver, GrantRecord, LeftRunningAttempt,
};
use cairn_fleet::host::{DeclaredCheckPolicy, FleetHost, GrantBinding};
use cairn_fleet::placement_record::executor_unavailable;
use cairn_fleet::placement_state::CheckDispatchPhase;
use cairn_fleet::preparation::{batch_sandbox_mode, runs_in_live_checkout, PreparedExecution};
use cairn_fleet::unix_time_ms;
use cairn_platform::stack::off_frame;
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

pub(super) struct CoalescedLeaderCompletionGuard {
    pub(super) pool: Fleet,
    pub(super) leader: RequestIdentity,
    pub(super) work_class: PlacementWorkClass,
    pub(super) keys: Vec<CoalescingKey>,
    pub(super) runner_context_id: Option<String>,
    pub(super) armed: bool,
}

impl CoalescedLeaderCompletionGuard {
    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}

use cairn_fleet::callback_sink::lock_through_poison;

/// The error line for a coalesced leader that ended without an outcome.
///
/// Two populations end this way and look nothing alike to the person reading
/// the log: a leader whose task panicked, and one whose task was dropped
/// unfinished, which is what a runtime shutting down does to every task on it.
pub(super) fn unfinished_leader_line(
    leader: &RequestIdentity,
    work_class: PlacementWorkClass,
    machine: Option<&str>,
    panicking: bool,
) -> String {
    let ending = if panicking {
        "its task panicked; the panic is logged just before this line"
    } else {
        "its task was dropped unfinished, as a runtime shutting down drops the tasks on it"
    };
    let machine = machine.map_or_else(
        || "no machine reported running it".to_string(),
        |machine| format!("last reported running on {machine}"),
    );
    format!(
        "coalesced {} leader {leader:?} ended without publishing a terminal outcome: {ending}; \
         {machine}; its subscribers are told it vanished",
        work_class.as_str()
    )
}

impl Drop for CoalescedLeaderCompletionGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        lock_through_poison(&self.pool.cancelled_leaders).remove(&self.leader);
        lock_through_poison(&self.pool.coalesced_leaders).remove(&self.leader);
        lock_through_poison(&self.pool.preparing_leaders).remove(&self.leader);
        if let Some(id) = &self.runner_context_id {
            self.pool.end_runner_context(id);
        }
        // The leader's queue entry is withdrawn by its own guard, which drops
        // first, so the binding is usually gone by now; the machine's last
        // snapshot still names the request until it next reports.
        let machine = self
            .pool
            .queue
            .binding_of(&self.leader)
            .and_then(|(executor_id, _)| self.pool.executor_public_name(&executor_id))
            .or_else(|| self.pool.machine_last_running(&self.leader));
        log::error!(
            "{}",
            unfinished_leader_line(
                &self.leader,
                self.work_class,
                machine.as_deref(),
                std::thread::panicking(),
            )
        );
        // A leader that ended without an outcome proves nothing about the
        // machine it may have been granted to. Before a grant its question
        // owes nothing; after one, the debt stays, unconfirmed, naming that
        // machine.
        if lock_through_poison(&self.pool.purposes).end_unconfirmed(
            &self.leader,
            purpose::UnconfirmedReason::LeaderVanished,
            unix_time_ms(),
        ) {
            self.pool.purpose_quiesced.notify_waiters();
        }
        let settlement = if !std::thread::panicking() {
            self.pool
                .left_running_attempt(&self.leader)
                .map(|left_running| LeaderSettlement::Settled {
                    outcome: self.pool.stopped_outcome(
                        left_running.stopped_at_ms,
                        &self.leader,
                        Some(&left_running.executor_id),
                    ),
                    account: CellAccount {
                        left_running: Some(left_running),
                        ..CellAccount::default()
                    },
                })
                .unwrap_or(LeaderSettlement::Vanished)
        } else {
            LeaderSettlement::Vanished
        };
        for key in &self.keys {
            self.pool
                .complete_coalesced_for_leader(key, settlement.clone());
        }
    }
}

/// Scrub the free-form text an executor reports with a terminal outcome.
///
/// Unlike live output it arrives whole, so one exact pass covers chunk
/// boundaries. Diagnostics can quote commands, paths, and their output too.
pub(super) fn scrub_cell_outcome(outcome: &mut CellOutcome) {
    use crate::security::{Crossing, DetectionReport, Sanitizer};

    let mut sanitizer = Sanitizer::exact();
    if sanitizer.is_noop() {
        return;
    }
    match outcome {
        CellOutcome::Completed { output, .. } => sanitizer.text_in_place(output),
        CellOutcome::Unavailable { diagnostic, .. }
        | CellOutcome::FailedAfterExecution { diagnostic, .. }
        | CellOutcome::StorageFailure { diagnostic, .. } => sanitizer.text_in_place(diagnostic),
        CellOutcome::Cancelled { .. } => {}
    }
    for report in DetectionReport::from_detections(
        &sanitizer.into_detections(),
        Crossing::ProcessOutput,
        None,
        None,
    ) {
        report.log();
    }
}

use cairn_fleet::execution_lifetime::LeaderPreparation;

pub(super) struct CoalescedSubscriberDropGuard {
    pub(super) pool: Fleet,
    pub(super) identity: RequestIdentity,
    pub(super) armed: bool,
}

impl CoalescedSubscriberDropGuard {
    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for CoalescedSubscriberDropGuard {
    fn drop(&mut self) {
        if self.armed {
            self.pool.detach_coalesced_subscriber(&self.identity, None);
        }
    }
}

/// What detaching one subscriber did to the execution it was waiting on.
pub(super) enum Detachment {
    /// The last subscriber let go, so the execution itself is retired.
    Retired { leader: RequestIdentity },
    /// Interest released; the execution continues for the subscribers left.
    Released { remaining: usize },
    /// No such subscriber.
    Unknown,
}

/// Release a racing claim when the withdrawal decision has been applied.
struct QueuedCheckWithdrawal<'a> {
    fleet: &'a Fleet,
    entry_id: queue::EntryId,
}

impl Drop for QueuedCheckWithdrawal<'_> {
    fn drop(&mut self) {
        if let Some((executor, generation, verdict)) = self
            .fleet
            .queue
            .finish_queued_withdrawal(&self.entry_id, unix_time_ms())
        {
            self.fleet
                .answer_claim(&self.entry_id, &executor, generation, verdict);
        }
    }
}

/// What a retraction did, in terms a surface can state without guessing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "camelCase", tag = "outcome")]
pub enum CancelOutcome {
    /// Nobody else wanted this answer, so the work has been told to stop.
    /// Ungranted work ends through the runner's cancellation tail; granted work
    /// still needs its machine's terminal report, not just a delivered Cancel.
    Stopping,
    /// This requester let go and the work continues for the ones that remain.
    Released { remaining: usize },
    /// Nothing live goes by that name: it finished, or was already retired,
    /// between the row rendering and the click landing.
    Unknown,
}

use cairn_fleet::execution_lifetime::WithdrawalHost;

pub(super) type EntryDropGuard<'a> = cairn_fleet::execution_lifetime::EntryDropGuard<
    'a,
    { cfg!(test) },
    super::assignments::SnapshotHook,
>;

impl WithdrawalHost for Fleet {
    fn keeps_withdrawn_attempt(
        &self,
        identity: &RequestIdentity,
        granted_to: Option<&str>,
        claimed_by: Option<(&str, u64)>,
        stopped_at: Option<u64>,
    ) -> bool {
        if granted_to.is_some() && self.owns_operator_act(identity) {
            return true;
        }
        let Some(stopped_at) = stopped_at else {
            return false;
        };
        if granted_to.is_some() && self.check_shutdown(identity, stopped_at) {
            return true;
        }
        claimed_by.is_some_and(|(executor_id, generation)| {
            granted_to == Some(executor_id)
                && self.run_batch_shutdown(identity, executor_id, generation)
        })
    }
}

pub(crate) type RunBatchHold =
    cairn_fleet::execution_lifetime::RunBatchHold<{ cfg!(test) }, super::assignments::SnapshotHook>;

impl Fleet {
    pub(crate) fn hold_run_batch(&self, request_id: &str) -> RunBatchHold {
        self.runtime.hold_run_batch(request_id)
    }

    pub fn handle_executor_message(
        &self,
        executor_id: &str,
        generation: u64,
        message: ExecutorMessage,
    ) -> bool {
        // Every frame on a retired link is superseded by what the current one
        // says, except a result: it is the only record that a command ran, and
        // the runner may already have read it off the old socket when a redial
        // replaced that link and carried the claim forward. The `Result` arm
        // judges it against the claim's binding instead.
        if !matches!(message, ExecutorMessage::Result { .. })
            && self
                .lock_connections()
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
            } => {
                if cairn_fleet::execution_lifetime::outcome_matches(
                    &outcome,
                    &request_id,
                    &attempt_id,
                ) {
                    self.confirm_merge_queue_attempt(
                        &(request_id.clone(), attempt_id.clone()),
                        Some(executor_id),
                    );
                }
                self.runtime.receive_execution_result(
                    self,
                    executor_id,
                    generation,
                    request_id,
                    attempt_id,
                    outcome,
                )
            }
            // A machine takes responsibility for an entry it was offered. This
            // is the moment work binds; the placement pass waiting on the entry
            // sees the transition and sends the grant.
            ExecutorMessage::ResidentProcessEvent { event } => {
                if self.resident_event_is_current(executor_id, generation, &event) {
                    self.end_relay_of_exited_process(executor_id, &event);
                    for event in self.settle_resident_event(executor_id, event) {
                        self.publish_resident_process_event(event);
                    }
                }
                false
            }
            // Solicited responses are composed outside the serialized snapshot
            // publisher and can arrive after a newer account. They cannot
            // replace posted state or establish disappearance.
            ExecutorMessage::SnapshotResponse { .. } => false,
            ExecutorMessage::HealthUpdated { health } => {
                self.apply_executor_health(executor_id, generation, health);
                false
            }
            ExecutorMessage::SnapshotUpdated { snapshot, health } => {
                self.apply_executor_snapshot(executor_id, generation, snapshot, health)
            }
            ExecutorMessage::WorkPolicyApplied {
                generation: reported,
                revision,
                status,
            } => {
                let accepted = generation == reported
                    && self
                        .lock_connections()
                        .get_mut(executor_id)
                        .filter(|entry| entry.generation == generation)
                        .and_then(|entry| entry.work_policy.as_mut())
                        .is_some_and(|policy| policy.acknowledge(revision, status));
                if accepted {
                    self.runtime.connection_ready.notify_waiters();
                    self.machine_facts_posted(executor_id);
                }
                accepted
            }
            ExecutorMessage::Heartbeat {
                advertisement,
                health,
                last_update,
                machine,
            } => {
                // Answer every beat with who is still waiting. Pacing the report
                // off the executor's own beat rather than a runner-side timer is
                // what lets both sides size the reap window from one constant.
                self.report_waiting_requests(executor_id, generation);
                self.update_advertisement_and_health(
                    executor_id,
                    generation,
                    advertisement,
                    health,
                    last_update,
                    machine,
                )
            }
            ExecutorMessage::AdvertisementUpdated { advertisement } => {
                self.update_advertisement(executor_id, generation, advertisement)
            }
            // Placement reads the roots; the public fleet reading does not.
            ExecutorMessage::WarmRootsChanged { revision, change } => {
                self.apply_warm_roots(executor_id, generation, revision, change);
                false
            }
            // Health only: the public fleet reading did not change shape, as
            // the CPU snapshot this frame replaced almost never did either.
            ExecutorMessage::MachineSampled { sample } => {
                self.record_machine_sample(executor_id, generation, sample);
                false
            }
            // What the dispatcher places by (cairn/7303).
            ExecutorMessage::Room { seq, room } => {
                self.record_room(executor_id, generation, seq, room);
                false
            }
            ExecutorMessage::InfrastructureDiagnostic { diagnostic } => {
                self.fail_for_executor(executor_id, &diagnostic);
                false
            }
            ExecutorMessage::ExactScratchProbeResult {
                correlation_id,
                scratch_id,
                result,
            } => {
                let mut pending = self.pending_exact_scratch.lock().unwrap();
                if pending.get(&correlation_id).is_some_and(|probe| {
                    probe.executor_id == executor_id
                        && probe.generation == generation
                        && probe.scratch_id == scratch_id
                }) {
                    if let Some(probe) = pending.remove(&correlation_id) {
                        let _ = probe.waiter.send(result);
                    }
                }
                false
            }
            ExecutorMessage::NodeScratchDeleted { scratch_id } => {
                self.emit_node_scratch_event(NodeScratchEvent::Deleted {
                    executor_id: executor_id.to_owned(),
                    scratch_id,
                });
                false
            }
            other => self.runtime.handle_execution_response(
                executor_id,
                generation,
                other,
                |machines| self.note_dispatch_room_refusals(machines),
                |executor_id| self.machine_facts_posted(executor_id),
            ),
        }
    }

    fn durable_waiting_request_ids(&self, executor_id: &str) -> Vec<String> {
        let mut ids = self.operator_act_request_ids(executor_id);
        ids.extend(
            self.check_claims_for_machine(executor_id)
                .into_iter()
                .map(|(key, _)| key.0),
        );
        ids
    }

    #[cfg(test)]
    pub(super) fn waiting_request_ids(&self, executor_id: &str, generation: u64) -> Vec<String> {
        self.runtime
            .waiting_request_ids(executor_id, generation, || {
                self.durable_waiting_request_ids(executor_id)
            })
    }

    pub(super) fn report_waiting_requests(&self, executor_id: &str, generation: u64) {
        self.runtime
            .report_waiting_requests(executor_id, generation, || {
                self.durable_waiting_request_ids(executor_id)
            });
    }

    pub(super) fn coalesced_leader(&self, identity: &RequestIdentity) -> Option<RequestIdentity> {
        self.in_flight.lock().unwrap().leader_of(identity)
    }

    /// Where the execution behind one pure-verdict check subscriber stands:
    /// preparing, placing (with each machine's latest decline), or running on
    /// a named machine since its claim, and whose run it is when it coalesced
    /// onto another request's.
    ///
    /// `subscriber` is the identity [`check_subscriber`] mints for a
    /// check request. `None` when no execution
    /// is known for it, or the one it had is between leaving the queue and
    /// settling; a caller treats that as nothing new to say.
    ///
    /// A pure read. The in-flight registry is released before the queue and
    /// the preparation table are read, so it never holds two of those locks.
    pub(crate) fn check_dispatch_phase(
        &self,
        subscriber: &RequestIdentity,
    ) -> Option<CheckDispatch> {
        let leader = self.coalesced_leader(subscriber)?;
        let own = cairn_fleet::coalescing::check_subscriber_origin(&subscriber.0)
            .is_some_and(|request_id| request_id == leader.0);
        let (phase, owner) = self.request_dispatch_state(&leader)?;
        Some(CheckDispatch {
            phase,
            joined: (!own).then(|| owner.unwrap_or_else(|| "another request".to_string())),
        })
    }

    /// Where one request's own execution stands, read by the identity it was
    /// queued under: `(request_id, attempt_id)`. A write-check batch is never
    /// coalesced, so it is read here directly rather than through a subscriber.
    /// `None` while it is being prepared outside the preparation table, or once
    /// it has left the queue.
    pub(crate) fn request_dispatch_phase(
        &self,
        identity: &RequestIdentity,
    ) -> Option<CheckDispatchPhase> {
        self.request_dispatch_state(identity)
            .map(|(phase, _)| phase)
    }

    /// Why a request is still queued, from the queue entry that holds it
    /// (cairn/6499): each machine's latest refusal in its own words with the
    /// room it came under, what the latest placement pass did with each
    /// machine it named, and the turns it waits behind. Answers for any queued
    /// request, pinned or free to move. This is the one account of a queued
    /// request: the check board, and through it a check request's durable
    /// row, are written from this same phase. `None` once a machine has
    /// claimed it or it has left the queue.
    pub fn queued_request_account(&self, request_id: &str) -> Option<CheckDispatchPhase> {
        let identity = self.queue.attempt_identity_of(request_id)?;
        match self.request_dispatch_phase(&identity)? {
            phase @ CheckDispatchPhase::Placing { .. } => Some(phase),
            _ => None,
        }
    }

    fn request_dispatch_state(
        &self,
        identity: &RequestIdentity,
    ) -> Option<(CheckDispatchPhase, Option<String>)> {
        self.runtime
            .request_dispatch_state(identity, || self.cadence_precedence())
    }

    pub(super) fn leader_substrate_hold(
        &self,
        identity: &RequestIdentity,
    ) -> Option<ExecutorSubstrateEvidence> {
        self.runtime
            .leader_substrate_hold(&self.coalesced_leader(identity)?)
    }

    pub(super) fn leader_deadline_evidence(
        &self,
        identity: &RequestIdentity,
    ) -> ExecutorSubstrateEvidence {
        self.runtime
            .leader_deadline_evidence(self.coalesced_leader(identity).as_ref())
    }

    /// Whether this runner's registry holds a live subscriber for the request.
    ///
    /// A per-incarnation answer: right after a boot the registry is empty while
    /// remote batches are still running, so a miss is evidence of death only
    /// for a request this incarnation placed, or once its machine has
    /// reattached without rebinding it (tenets 308, 309 and 311).
    pub fn is_request_in_flight(&self, request_id: &str) -> bool {
        self.in_flight
            .lock()
            .unwrap()
            .subscriber_keys
            .keys()
            .any(|(id, _)| id == request_id)
    }

    /// Whether any attempt of `request_id` was retired (told to cancel).
    #[cfg(any(test, feature = "test-utils"))]
    pub fn was_retired_for_test(&self, request_id: &str) -> bool {
        self.cancelled_leaders
            .lock()
            .unwrap()
            .iter()
            .any(|(id, _)| id == request_id)
    }

    fn answer_claim(
        &self,
        entry_id: &str,
        executor_id: &str,
        generation: u64,
        verdict: queue::ClaimVerdict,
    ) {
        self.runtime
            .answer_claim(entry_id, executor_id, generation, verdict, |machines| {
                self.note_dispatch_room_refusals(machines)
            });
    }
    /// Persist a supersession only after reserving the exact queued check
    /// consumer against its physical claim, then detach it from that execution.
    /// Look up the durable row's subscriber even before its progress is stored.
    pub(crate) async fn withdraw_queued_check_request(
        &self,
        row_id: &str,
        persist: impl std::future::Future<Output = Result<bool, String>> + Send + 'static,
    ) -> Result<bool, String> {
        // A dropped Turso commit can still become durable. The fleet owns
        // persistence and detachment once started, even if filing goes away.
        let fleet = self.clone();
        let row_id = row_id.to_string();
        let (send, receive) = oneshot::channel();
        self.spawn_leader(async move {
            let result = fleet.withdraw_queued_check_consumer(row_id, persist).await;
            let _ = send.send(result);
        });
        receive
            .await
            .map_err(|_| "fleet queued check withdrawal ended without a decision".to_string())?
    }

    async fn withdraw_queued_check_consumer(
        &self,
        row_id: String,
        persist: impl std::future::Future<Output = Result<bool, String>>,
    ) -> Result<bool, String> {
        // Do not race a late subscriber's adoption registration. Claim cannot
        // start a durable grant for this execution until the reservation ends.
        let gate = self.check_adoptions.lock().unwrap().mutation.clone();
        let _adoption = gate.lock().await;
        let (subscriber, leader, reservation) = {
            let subscribers = self.requested_subscribers(&row_id);
            let registry = self.in_flight.lock().unwrap();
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
            let Some(entry_id) = self.queue.reserve_queued_withdrawal(&key.leader) else {
                return Ok(false);
            };
            (
                subscriber.clone(),
                key.leader.clone(),
                QueuedCheckWithdrawal {
                    fleet: self,
                    entry_id,
                },
            )
        };
        if !persist.await? {
            return Ok(false);
        }
        self.retire_queued_adoption_consumer(&subscriber);
        let retired = match self
            .detach_coalesced_subscriber(&subscriber, Some(CancelCause::Superseded))
        {
            Detachment::Retired { .. } => true,
            Detachment::Released { .. } => {
                self.reseat_leader(&leader);
                false
            }
            // The waiter may have gone away independently during persistence.
            // Do not resume its pending claim if nobody still needs the work.
            Detachment::Unknown => !self
                .in_flight
                .lock()
                .unwrap()
                .by_key
                .iter()
                .any(|(key, execution)| key.leader == leader && !execution.subscribers.is_empty()),
        };
        if retired {
            // Remove the entry before releasing the claim fence. Its
            // normal retirement tail gives back any outstanding offer.
            self.queue.withdraw(
                &leader,
                "withdrawn: superseded before any machine claimed it".into(),
                unix_time_ms(),
            );
        }
        drop(reservation);
        Ok(true)
    }

    pub(crate) fn cancel_request(&self, request_id: &str) -> CancelOutcome {
        self.cancel_request_with_cause(request_id, CancelCause::OperatorRetracted)
    }

    /// Withdraw one request's own consumer, and the work behind it only when
    /// nobody else is waiting on that work.
    ///
    /// A request is found by its consumer first. A check request waits under
    /// its check subscriber ([`check_subscriber`]) rather than under the
    /// identity it leads with, so both names are looked up: missing it would
    /// fall through to retiring the queue item, and with it every other
    /// request that coalesced onto that item.
    pub(crate) fn cancel_request_with_cause(
        &self,
        request_id: &str,
        cause: CancelCause,
    ) -> CancelOutcome {
        let (subscriber, remaining_after) = self
            .in_flight
            .lock()
            .unwrap()
            .subscriber_for_request(request_id);
        // A request whose result upload this runner has seen is past its
        // commands: nothing is left to stop, and its result settles it.
        if self.request_is_publishing(request_id) {
            return CancelOutcome::Unknown;
        }
        if let Some(identity) = subscriber {
            // A purpose item that only joined another leader's execution ends
            // through its own retirement, which releases its subscriptions and
            // its cadence consumers and leaves the question owing the joined
            // execution if this was its last subscriber.
            let joiner = self
                .purpose_joiners
                .lock()
                .unwrap()
                .iter()
                .find(|(_, (_, subscribers))| subscribers.contains(&identity))
                .map(|(item, _)| item.clone());
            if let Some(item) = joiner {
                self.retire_item(&item, cause);
                return match remaining_after {
                    0 => CancelOutcome::Stopping,
                    remaining => CancelOutcome::Released { remaining },
                };
            }
            return match self.detach_coalesced_subscriber(&identity, Some(cause.clone())) {
                Detachment::Retired { leader } => {
                    // Retiring, not retired: the key stays owed until this
                    // leader's terminal outcome lands, so a fresh answer to the
                    // same question waits for the death rather than starting
                    // beside it.
                    self.purposes
                        .lock()
                        .unwrap()
                        .retire(&leader, unix_time_ms());
                    CancelOutcome::Stopping
                }
                Detachment::Released { remaining } => CancelOutcome::Released { remaining },
                Detachment::Unknown => CancelOutcome::Unknown,
            };
        }
        let Some(identity) = self.queue.attempt_identity_of(request_id) else {
            return CancelOutcome::Unknown;
        };
        // The item leads an execution other requests still wait on, and this
        // request's own consumer is already gone: retiring the item would end
        // their answers for a cancel none of them asked for.
        let others_waiting = self
            .in_flight
            .lock()
            .unwrap()
            .subscribers_of_leader(&identity);
        if others_waiting > 0 {
            return CancelOutcome::Released {
                remaining: others_waiting,
            };
        }
        self.purposes
            .lock()
            .unwrap()
            .retire(&identity, unix_time_ms());
        // An executor built from this tree binds the request identity when it
        // CLAIMS an offer, on its message loop and before anything is spawned,
        // so a Cancel naming it is found whatever phase it has reached.
        //
        // The honest word is "stopping" whether or not the Cancel could be
        // delivered. A delivered instruction is not a stopped process, and an
        // undelivered one leaves the work's question owing a death this click
        // just recorded; either way the row stays until evidence says the work
        // ended. Reporting "unknown" over a debt the runner now holds would
        // hide the one thing the operator needs to know.
        self.retire_item(&identity, cause);
        CancelOutcome::Stopping
    }

    /// Deliver a leader's settlement to everyone waiting on the execution `key`
    /// names. The key carries the leader, so a completion can only ever settle
    /// the execution its own leader opened, never a later one for the same
    /// content.
    /// Run a coalesced leader to its terminal outcome on the runtime that hosts
    /// this fleet, so that it ends only by settling, never because the caller
    /// that opened it went away. See [`Fleet::host_runtime`].
    pub(super) fn spawn_leader(
        &self,
        leader: impl std::future::Future<Output = ()> + Send + 'static,
    ) {
        match &self.host_runtime {
            Some(runtime) => {
                cairn_common::task::spawn_on(runtime, leader);
            }
            None => {
                cairn_common::task::spawn(leader);
            }
        }
    }

    /// Deliver `settlement` to every subscriber of `key`.
    ///
    /// Reached from the leader's completion guard during an unwind, so its locks
    /// recover from poison rather than panicking a second time.
    pub(super) fn complete_coalesced_for_leader(
        &self,
        key: &CoalescingKey,
        settlement: impl Into<LeaderSettlement>,
    ) -> bool {
        let settlement = settlement.into();
        let Some(execution) = self.take_coalesced(key) else {
            return false;
        };
        let drained = self.release_drained_leader(&key.leader);
        self.send_coalesced(execution, &settlement);
        if drained {
            self.leader_settled(&key.leader, &settlement);
        }
        true
    }

    /// Take `key`'s execution out of the registry, so exactly one settlement
    /// ever answers its subscribers.
    fn take_coalesced(&self, key: &CoalescingKey) -> Option<InFlightExecution> {
        lock_through_poison(&self.in_flight).take(key)
    }

    fn send_coalesced(&self, execution: InFlightExecution, settlement: &LeaderSettlement) {
        for (identity, subscriber) in execution.subscribers {
            let delivery = match settlement {
                LeaderSettlement::Settled { outcome, account } => Ok(CoalescedCellOutcome {
                    outcome: restamp_outcome(outcome, &identity),
                    publication: execution
                        .publication
                        .for_subscriber(self.take_check_consumer_guard(&identity)),
                    account: account.clone(),
                }),
                LeaderSettlement::Vanished => {
                    drop(self.take_check_consumer_guard(&identity));
                    Err(CoalescedWaitError::LeaderVanished)
                }
            };
            let _ = subscriber.waiter.send(delivery);
        }
    }

    /// Forget `leader` as a coalesced leader once none of its keys is left to
    /// deliver, and say whether that was so.
    fn release_drained_leader(&self, leader: &RequestIdentity) -> bool {
        let leader_still_active = lock_through_poison(&self.in_flight).holds_leader(leader);
        if !leader_still_active {
            lock_through_poison(&self.coalesced_leaders).remove(leader);
        }
        !leader_still_active
    }

    fn leader_settled(&self, leader: &RequestIdentity, settlement: &LeaderSettlement) {
        if matches!(settlement, LeaderSettlement::Settled { account, .. } if account.left_running.is_none())
        {
            self.check_leader_completed(leader);
        }
    }

    /// Release one subscriber's interest in a coalesced execution.
    ///
    /// `on_behalf` is the cause when someone other than the subscriber's own
    /// wait is ending it — a job stop, a session closing, an operator. That
    /// subscriber's waiter is still listening, so it is told why before its
    /// entry goes; a removed sender with nothing sent would read as the result
    /// channel failing. `None` is the waiter detaching itself, with nobody left
    /// to tell.
    pub(super) fn detach_coalesced_subscriber(
        &self,
        identity: &RequestIdentity,
        on_behalf: Option<CancelCause>,
    ) -> Detachment {
        drop(self.take_check_consumer_guard(identity));
        let (remaining, removed, leader_to_cancel) = {
            let mut registry = self.in_flight.lock().unwrap();
            let Some(detached) = registry.detach(identity, |leader| {
                self.cancelled_leaders
                    .lock()
                    .unwrap()
                    .insert(leader.clone());
            }) else {
                return Detachment::Unknown;
            };
            detached
        };
        if let (Some(cause), Some(subscriber)) = (on_behalf.clone(), removed) {
            let _ = subscriber
                .waiter
                .send(Err(CoalescedWaitError::Cancelled(cause)));
        }
        let Some(leader) = leader_to_cancel else {
            return Detachment::Released { remaining };
        };
        if self.runner_stop.at().is_some() && self.adoption_owner(&leader).is_some() {
            self.cancelled_leaders.lock().unwrap().remove(&leader);
            return Detachment::Released { remaining };
        }
        // A leader nobody waits on any more ends now if it was never granted,
        // rather than whenever a machine happens to claim it.
        self.retirements.notify_waiters();
        // The execution stays coalescible until its terminal outcome, so a
        // follower can still join it after this. Recorded against the leader,
        // the cause reaches that follower with the cancelled outcome.
        if let Some(cause) = on_behalf {
            self.cancel_causes
                .lock()
                .unwrap()
                .record(leader.clone(), cause);
        }
        let owner = self
            .queue
            .claimed_binding_of(&leader)
            .map(|(executor_id, generation)| (executor_id, generation, leader.clone()));
        if let Some((executor_id, generation, (request_id, attempt_id))) = owner {
            let _ = self.send_to(
                &executor_id,
                generation,
                ExecutorMessage::Cancel {
                    request_id,
                    attempt_id,
                },
            );
        }
        Detachment::Retired { leader }
    }

    /// Cancel everything one job is waiting on that `cause` ends
    /// ([`CancelCause::ends_job_work_at`]).
    ///
    /// Job-wide on purpose: every consumer in the job the cause covers is
    /// ended, so only a caller ending the whole job (or, for a compaction, the
    /// whole session) may call it. A caller abandoning its own requests drops
    /// the futures awaiting them instead, and leaves the job's other consumers
    /// their answers.
    pub(crate) fn cancel_job_requests(&self, job_id: &str, cause: CancelCause) -> usize {
        let subscribers: Vec<_> = self
            .in_flight
            .lock()
            .unwrap()
            .by_key
            .values()
            .flat_map(|execution| execution.subscribers.iter())
            .filter(|(_, subscriber)| {
                subscriber.requesting_job_id.as_deref() == Some(job_id)
                    && cause.ends_job_work_at(subscriber.priority)
            })
            .map(|(identity, _)| identity.clone())
            .collect();
        let subscriber_count = subscribers.len();
        for identity in subscribers {
            self.detach_coalesced_subscriber(&identity, Some(cause.clone()));
        }

        let coalesced_leaders = self.coalesced_leaders.lock().unwrap().clone();
        let pending: Vec<_> = self
            .queue
            .bindings_for_job(job_id, |priority| cause.ends_job_work_at(priority))
            .into_iter()
            .filter(|(identity, _, _)| !coalesced_leaders.contains(identity))
            .map(|((request_id, attempt_id), executor_id, generation)| {
                (request_id, attempt_id, executor_id, generation)
            })
            .collect();
        subscriber_count
            + pending
                .into_iter()
                .filter(|(request_id, attempt_id, executor_id, generation)| {
                    self.cancel_causes
                        .lock()
                        .unwrap()
                        .record((request_id.clone(), attempt_id.clone()), cause.clone());
                    self.send_to(
                        executor_id,
                        *generation,
                        ExecutorMessage::Cancel {
                            request_id: request_id.clone(),
                            attempt_id: attempt_id.clone(),
                        },
                    )
                    .is_ok()
                })
                .count()
    }

    pub async fn submit(&self, orch: &dyn FleetHost, request: CellRequest) -> CellOutcome {
        self.submit_execution(orch, request, None).await
    }

    #[allow(clippy::result_large_err)]
    pub(crate) async fn submit_pure_verdict(
        &self,
        orch: &dyn FleetHost,
        result_identity: CheckResultIdentity,
        mut request: CellRequest,
    ) -> CoalescedDelivery {
        if request.mutation_policy != MutationPolicy::PureVerdict {
            return Err(CoalescedWaitError::refused(CellOutcome::Unavailable {
                reason: CellUnavailableReason::ExecutorUnavailable,
                diagnostic: "coalesced submission requires pure-verdict mutation policy".into(),
            }));
        }
        let prepared = self
            .prepare_execution(orch.residency(), &mut request)
            .await
            .map_err(CoalescedWaitError::refused)?;
        let public_identity = (request.request_id.clone(), request.attempt_id.clone());
        let (adoption_gate, metadata) = {
            let state = self.check_adoptions.lock().unwrap();
            (
                state.mutation.clone(),
                state.templates.get(&public_identity).cloned(),
            )
        };
        let adoption_admission = adoption_gate.lock().await;
        let check_name = result_identity.check_name.clone();
        let wait_horizon_unix_ms = request.wait_horizon_unix_ms;
        let (tx, rx) = oneshot::channel();
        let mut leader_request = None;
        let demand = PlacementDemand::of(&request);
        let admission_work_class = request.placement_work_class;
        let key = {
            let mut registry = self.in_flight.lock().unwrap();
            if registry.subscriber_keys.contains_key(&public_identity) {
                return Err(CoalescedWaitError::refused(executor_unavailable(
                    "duplicate coalesced subscriber identity".into(),
                )));
            }
            let (key, opened) = registry.admit(
                result_identity,
                &demand,
                &public_identity,
                public_identity.clone(),
                CoalescedSubscriber {
                    waiter: tx,
                    priority: request.priority,
                    requesting_job_id: request.requesting_job_id.clone(),
                    seat: super::seat::Seat::Ordinary,
                },
            );
            if opened {
                self.coalesced_leaders
                    .lock()
                    .unwrap()
                    .insert(public_identity.clone());
                leader_request = Some(request);
            }
            key
        };
        let admission_subscriber = CoalescedSubscriberDropGuard {
            pool: self.clone(),
            identity: public_identity.clone(),
            armed: true,
        };
        let mut admission_leader = CoalescedLeaderCompletionGuard {
            pool: self.clone(),
            leader: public_identity.clone(),
            work_class: admission_work_class,
            keys: vec![key.clone()],
            runner_context_id: None,
            armed: leader_request.is_some(),
        };
        if let Some(metadata) = metadata {
            self.track_check_consumer(
                public_identity.clone(),
                key.leader.clone(),
                &check_name,
                &metadata,
            );
            if let Err(error) = self
                .register_check_join_locked(&key.leader, &check_name, &metadata)
                .await
            {
                self.detach_coalesced_subscriber(&public_identity, None);
                if leader_request.is_some() {
                    self.complete_coalesced_for_leader(&key, executor_unavailable(error.clone()));
                }
                self.check_adoptions
                    .lock()
                    .unwrap()
                    .templates
                    .remove(&public_identity);
                return Err(CoalescedWaitError::refused(executor_unavailable(format!(
                    "persist configured check consumer JOIN: {error}"
                ))));
            }
        }
        if leader_request.is_none() {
            self.check_adoptions
                .lock()
                .unwrap()
                .templates
                .remove(&public_identity);
        }
        drop(adoption_admission);
        if let Some(mut request) = leader_request {
            if let Some(priority) =
                self.in_flight
                    .lock()
                    .unwrap()
                    .by_key
                    .get(&key)
                    .and_then(|execution| {
                        execution
                            .subscribers
                            .values()
                            .map(|subscriber| subscriber.priority)
                            .max()
                    })
            {
                // Executor protocol has no queued priority update. Subscribers that arrive
                // after this send inherit the admitted priority until that protocol grows one.
                request.priority = priority;
            }
            let pool = self.clone();
            let host = orch.retain_for_dispatch();
            let completion_guard = CoalescedLeaderCompletionGuard {
                pool: pool.clone(),
                leader: (request.request_id.clone(), request.attempt_id.clone()),
                work_class: request.placement_work_class,
                keys: vec![key.clone()],
                runner_context_id: None,
                armed: true,
            };
            self.spawn_leader(async move {
                let mut completion_guard = completion_guard;
                if !pool.in_flight.lock().unwrap().by_key.contains_key(&key) {
                    let identity = (request.request_id.clone(), request.attempt_id.clone());
                    pool.cancelled_leaders.lock().unwrap().remove(&identity);
                    pool.coalesced_leaders.lock().unwrap().remove(&identity);
                    completion_guard.disarm();
                    return;
                }
                let leader = (request.request_id.clone(), request.attempt_id.clone());
                let executed = pool
                    .execute_prepared_accounted(host.as_ref(), request, None, prepared, None, None)
                    .await;
                pool.cancelled_leaders.lock().unwrap().remove(&leader);
                pool.coalesced_leaders.lock().unwrap().remove(&leader);
                // This leader names no question of its own, but a purpose item
                // that joined it may have left the question owing this
                // execution's death.
                pool.settle_leader_purpose(&leader, executed.abandoned_grant.clone());
                pool.complete_coalesced_for_leader(
                    &key,
                    LeaderSettlement::Settled {
                        outcome: executed.outcome,
                        account: executed.account,
                    },
                );
                completion_guard.disarm();
            });
        }
        admission_leader.disarm();
        let delivery = self
            .await_coalesced(public_identity, wait_horizon_unix_ms, rx)
            .await;
        drop(admission_subscriber);
        delivery
    }

    #[allow(clippy::result_large_err)]
    pub(super) async fn await_coalesced(
        &self,
        identity: RequestIdentity,
        wait_horizon_unix_ms: u64,
        mut rx: oneshot::Receiver<CoalescedDelivery>,
    ) -> CoalescedDelivery {
        let mut guard = CoalescedSubscriberDropGuard {
            pool: self.clone(),
            identity: identity.clone(),
            armed: true,
        };
        let mut execution_started = false;
        loop {
            let now = unix_time_ms();
            if self
                .leader_substrate_hold(&identity)
                .is_some_and(|hold| hold.state == ExecutorSubstrateState::ExecutionRunning)
            {
                execution_started = true;
            }
            let remaining = wait_horizon_unix_ms.saturating_sub(now);
            if !execution_started && remaining == 0 {
                let substrate = self.leader_deadline_evidence(&identity);
                self.detach_coalesced_subscriber(&identity, None);
                guard.disarm();
                return Err(CoalescedWaitError::refused(CellOutcome::Unavailable {
                    diagnostic: format!(
                        "cell subscriber deadline elapsed with {:?}; last progress at {}",
                        substrate.state, substrate.last_progress_unix_ms
                    ),
                    reason: CellUnavailableReason::Deadline {
                        host_pressure: None,
                        substrate: Some(substrate),
                    },
                }));
            }
            let wait = if execution_started {
                Duration::from_millis(250)
            } else {
                Duration::from_millis(remaining.clamp(1, 250))
            };
            match tokio::time::timeout(wait, &mut rx).await {
                Ok(Ok(delivery)) => {
                    guard.disarm();
                    return delivery;
                }
                Ok(Err(_)) => {
                    guard.disarm();
                    log::error!(
                        "coalesced result channel for {identity:?} closed with nothing sent; \
                         every path that removes a waiter answers it first, so this is a bug"
                    );
                    return Err(CoalescedWaitError::Orphaned);
                }
                Err(_) => {}
            }
        }
    }

    /// Ask for one check suite's verdict, coalescing onto an execution already
    /// answering the same question when one exists. A check request is always
    /// one suite: it is placed, priced and settled by itself.
    pub(crate) async fn submit_pure_verdict_check(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        item: PureVerdictBatchItem,
        run_context: Option<cairn_core_base::run_context::RunContext>,
        check_status_board: Option<Arc<dyn cairn_fleet::CheckProgress>>,
        seat: super::seat::CheckSeat,
    ) -> CoalescedDelivery {
        let queue_lane = seat
            .merge_queue_cell()
            .and(item.manual_request_id.as_deref());
        let purpose = queue_lane
            .map(super::purpose::merge_queue_lane_purpose)
            .or_else(|| seat.purpose().cloned());
        let queue_lane = queue_lane.is_some();
        if request.mutation_policy != MutationPolicy::PureVerdict {
            return Err(CoalescedWaitError::refused(executor_unavailable(
                "a check verdict requires the pure-verdict mutation policy".into(),
            )));
        }
        let leader = (request.request_id.clone(), request.attempt_id.clone());
        // The chokepoint. An item that names a purpose holds that purpose alone:
        // admitting it is, in the same locked transition, the retirement of
        // whatever older item was answering the same question, and no phase of
        // the older one is exempt from being displaced.
        //
        // Winning the key is only half of it. The successor then waits for the
        // predecessor's terminal outcome before dispatching, because retirement
        // is something the displaced work does rather than something the record
        // says about it.
        let mut admission_guard = None;
        if let Some(key) = &purpose {
            // Not before the debts a previous runner process left are back:
            // admitting first could dispatch beside one this process has not
            // read yet.
            self.await_purpose_debts_loaded().await;
            let armed_at = unix_time_ms();
            let admission =
                self.purposes
                    .lock()
                    .unwrap()
                    .admit(key.clone(), leader.clone(), armed_at);
            match admission {
                purpose::Admission::Admitted => {}
                purpose::Admission::Replaced { retire, phase } => {
                    log::info!(
                        "purpose {key} moves to {leader:?}, retiring {retire:?} from {phase:?}"
                    );
                    self.retire_item(&retire, CancelCause::Superseded);
                }
                purpose::Admission::Superseded { holder } => {
                    // Newest-wins is decided here rather than by which item
                    // reaches an executor first, so a stale one never dispatches
                    // at all and never takes an occupancy row.
                    log::info!(
                        "purpose {key} is already held by {holder:?}; {leader:?} is stale and will not dispatch"
                    );
                    return Err(CoalescedWaitError::Cancelled(CancelCause::Superseded));
                }
            }
            admission_guard = Some(PurposeAdmissionGuard {
                pool: self.clone(),
                item: leader.clone(),
                armed: true,
            });
            // Nothing below this line may run while a displaced answer to the
            // same question is still alive somewhere in the fleet.
            match self.await_purpose_quiescent(key, &leader).await {
                PurposeGate::Clear => {}
                PurposeGate::Displaced => {
                    log::info!(
                        "purpose {key} moved on while {leader:?} waited to dispatch; it never ran"
                    );
                    return Err(CoalescedWaitError::Cancelled(CancelCause::Superseded));
                }
                PurposeGate::Owed { outstanding } => {
                    // Refusing is the whole point. Dispatching here would
                    // knowingly create the overlap this gate exists to prevent,
                    // and a log line is a record rather than a decision anyone
                    // made. A refused wave is visible, is retried by the next
                    // cadence, and leaves the operator a red they can act on;
                    // a silent second attestation leaves them the symptom that
                    // opened this issue.
                    let diagnostic = self.purpose_refusal_diagnostic(key, &outstanding);
                    log::warn!("{diagnostic}");
                    self.purposes.lock().unwrap().finish(&leader);
                    self.purpose_quiesced.notify_waiters();
                    return Err(CoalescedWaitError::refused(executor_unavailable(
                        diagnostic,
                    )));
                }
            }
        }
        let (adoption_gate, joining_metadata) = {
            let state = self.check_adoptions.lock().unwrap();
            (
                state.mutation.clone(),
                state.templates.get(&leader).cloned(),
            )
        };
        // The durable JOIN boundary and the recorder's final acknowledgement
        // share this gate; admitting a join cannot race ahead of its row.
        let adoption_admission = adoption_gate.lock().await;
        let wait_horizon_unix_ms = request.wait_horizon_unix_ms;
        let mut manual_publications = Vec::new();
        let mut keys = Vec::new();
        let demand = if queue_lane {
            PlacementDemand::of_merge_queue_attempt(&request)
        } else {
            PlacementDemand::of(&request)
        };
        let subscriber = check_subscriber(&request);
        let check_name = item.result_identity.check_name.clone();
        let (tx, rx) = oneshot::channel();
        let (physical, newly_claimed) = {
            let mut registry = self.in_flight.lock().unwrap();
            let (key, opened) = registry.admit(
                item.result_identity.clone(),
                &demand,
                &leader,
                subscriber.clone(),
                CoalescedSubscriber {
                    waiter: tx,
                    priority: request.priority,
                    requesting_job_id: request.requesting_job_id.clone(),
                    seat: seat.seat(),
                },
            );
            if let Some(handle) = &item.manual_request_id {
                let publication = &registry.by_key[&key].publication;
                manual_publications.push((handle.clone(), publication.id().to_string()));
            }
            let physical = key.leader.clone();
            if opened {
                keys.push(key);
                (physical, Some(item))
            } else {
                if let Some(board) = &check_status_board {
                    // Answered by an execution another leader opened, whose
                    // item reports go to that leader. Say so, rather than
                    // leave the lane reading as queued until it returns.
                    if let Some(index) = check_index_from_stream_id(&item.process.stream_id) {
                        board.transition(index, "shared", None);
                    }
                }
                (physical, None)
            }
        };
        // A joined execution now answers this request too, so it waits in
        // the seat of all its requests together: a review lifts a one-off or
        // a fresh main-cadence run out of yielding, and a main-cadence lane
        // brings its ceiling.
        if newly_claimed.is_none() {
            self.reseat_leader(&physical);
        }
        let admission_subscriber = CoalescedSubscriberDropGuard {
            pool: self.clone(),
            identity: subscriber.clone(),
            armed: true,
        };
        let mut admission_leader = CoalescedLeaderCompletionGuard {
            pool: self.clone(),
            leader: leader.clone(),
            work_class: request.placement_work_class,
            keys: keys.clone(),
            runner_context_id: None,
            armed: !keys.is_empty(),
        };
        if let Some(source) = &joining_metadata {
            let source = source.clone();
            self.track_check_consumer(subscriber.clone(), physical.clone(), &check_name, &source);
            if let Err(error) = self
                .register_check_join_locked(&physical, &check_name, &source)
                .await
            {
                let diagnostic = format!("persist configured check consumer JOIN: {error}");
                self.detach_coalesced_subscriber(&subscriber, None);
                for key in &keys {
                    self.complete_coalesced_for_leader(
                        key,
                        executor_unavailable(diagnostic.clone()),
                    );
                }
                self.check_adoptions
                    .lock()
                    .unwrap()
                    .templates
                    .remove(&leader);
                return Err(CoalescedWaitError::refused(executor_unavailable(
                    diagnostic,
                )));
            }
        }
        // Only a newly opened execution runs in this physical grant. A joined
        // check is recorded against its existing leader's claim instead.
        {
            let mut adoptions = self.check_adoptions.lock().unwrap();
            match &newly_claimed {
                None => {
                    adoptions.templates.remove(&leader);
                }
                Some(item) => {
                    if let Some(template) = adoptions.templates.get_mut(&leader) {
                        let position = template
                            .check_names
                            .iter()
                            .zip(&template.input_hashes)
                            .position(|(name, hash)| {
                                name == &item.result_identity.check_name
                                    && hash == &item.result_identity.input_hash
                            });
                        template.recording_plans = position
                            .and_then(|index| template.recording_plans.get(index).cloned())
                            .into_iter()
                            .collect();
                        template.check_names = vec![item.result_identity.check_name.clone()];
                        template.input_hashes = vec![item.result_identity.input_hash.clone()];
                    }
                }
            }
        }
        drop(adoption_admission);
        // Admission records the actual shared execution before this caller can
        // wait for it. The publisher may already be committing its source; recovery
        // joins this identity even if we never receive its direct observation ID.
        if !manual_publications.is_empty() {
            let mut subscriber_guard = CoalescedSubscriberDropGuard {
                pool: self.clone(),
                identity: subscriber.clone(),
                armed: true,
            };
            let mut leader_guard = CoalescedLeaderCompletionGuard {
                pool: self.clone(),
                leader: leader.clone(),
                work_class: request.placement_work_class,
                keys: keys.clone(),
                runner_context_id: None,
                armed: !keys.is_empty(),
            };
            let registration = async {
                let db = orch.owning_project_db(&request.project_id).await?;
                register_manual_check_publications(
                    &db,
                    request.project_id.clone(),
                    manual_publications,
                )
                .await
            }
            .await;
            subscriber_guard.disarm();
            leader_guard.disarm();
            if let Err(error) = registration {
                let diagnostic = format!("persist manual check publication: {error}");
                self.detach_coalesced_subscriber(&subscriber, None);
                for key in &keys {
                    self.complete_coalesced_for_leader(
                        key,
                        executor_unavailable(diagnostic.clone()),
                    );
                }
                if !keys.is_empty() {
                    self.cancelled_leaders.lock().unwrap().remove(&leader);
                }
                return Err(CoalescedWaitError::refused(executor_unavailable(
                    diagnostic,
                )));
            }
        }
        // A check that joined an execution another leader opened has no
        // leader of its own. Its subscription is its stake in the fleet, so
        // retiring it has to end it, and that ending is its end.
        if let (true, Some(key)) = (newly_claimed.is_none(), &purpose) {
            self.purpose_joiners
                .lock()
                .unwrap()
                .insert(leader.clone(), (key.clone(), vec![subscriber.clone()]));
            // Displaced between the gate and this registration: the
            // retirement found nothing to detach, so do it here.
            if !self.purposes.lock().unwrap().is_live_holder(key, &leader) {
                self.detach_purpose_joiner(&leader, CancelCause::Superseded);
            }
        }
        if let Some(item) = newly_claimed {
            self.coalesced_leaders
                .lock()
                .unwrap()
                .insert(leader.clone());
            let now = unix_time_ms();
            self.preparing_leaders.lock().unwrap().insert(
                leader.clone(),
                LeaderPreparation {
                    since_unix_ms: now,
                    last_progress_unix_ms: now,
                },
            );
            let coalesced_output = output_guard::RelayedOutput::shared();
            let flushed_context = run_context.clone();
            // Item callbacks report progress; only the enclosing result may
            // settle checks after storage enforcement and cleanup have ended.
            let runner_context_id = {
                let id = uuid::Uuid::new_v4().to_string();
                self.runner_contexts.lock().unwrap().insert(
                    id.clone(),
                    RunnerContextEntry::new(
                        &id,
                        &request.request_id,
                        RunnerCallbackContext {
                            request: None,
                            run_context,
                            check_status_board,
                            run_batch_request_id: None,
                            live_checkout: false,
                            executor_binding: None,
                            output: coalesced_output.clone(),
                        },
                    ),
                );
                Some(id)
            };
            let batch = verdict_process_batch(&request, item.process, runner_context_id.clone());
            let pool = self.clone();
            let host = orch.retain_for_dispatch();
            let completion_guard = CoalescedLeaderCompletionGuard {
                pool: pool.clone(),
                leader: leader.clone(),
                work_class: request.placement_work_class,
                keys: keys.clone(),
                runner_context_id: runner_context_id.clone(),
                armed: true,
            };
            // From here the leader's own terminal path, or its completion
            // guard, answers for this item's question.
            if let Some(guard) = admission_guard.as_mut() {
                guard.armed = false;
            }
            self.spawn_leader(async move {
                let mut completion_guard = completion_guard;
                let mut request = request;
                let (outcome, account, abandoned_grant) =
                    match pool.prepare_execution(host.residency(), &mut request).await {
                        Ok(prepared) => {
                            if let Some(preparing) =
                                pool.preparing_leaders.lock().unwrap().get_mut(&leader)
                            {
                                preparing.last_progress_unix_ms = unix_time_ms();
                            }
                            let executed = pool
                                .execute_prepared_accounted(
                                    host.as_ref(),
                                    request,
                                    Some(batch),
                                    prepared,
                                    None,
                                    None,
                                )
                                .await;
                            (executed.outcome, executed.account, executed.abandoned_grant)
                        }
                        Err(outcome) => (outcome, CellAccount::default(), None),
                    };
                let settled = |outcome: CellOutcome| LeaderSettlement::Settled {
                    outcome,
                    account: account.clone(),
                };
                pool.preparing_leaders.lock().unwrap().remove(&leader);
                if let Some(id) = runner_context_id {
                    output_guard::flush_batch_output(
                        host.as_ref(),
                        &coalesced_output,
                        flushed_context.as_ref(),
                    );
                    pool.settle_runner_context(&id);
                }
                pool.cancelled_leaders.lock().unwrap().remove(&leader);
                pool.settle_leader_purpose(&leader, abandoned_grant);
                // The enclosing outcome is authoritative for every item,
                // including a storage failure after its command exited.
                let settle_at_end = |key: &CoalescingKey, settlement: LeaderSettlement| {
                    pool.complete_coalesced_for_leader(key, settlement);
                };
                match &outcome {
                    CellOutcome::Completed {
                        output,
                        metadata,
                        mutation_delta: None,
                        tracked_modifications: None,
                        ..
                    } => match serde_json::from_str::<
                        Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome>,
                    >(output)
                    {
                        Ok(results) if results.len() == keys.len() => {
                            for (key, result) in keys.iter().zip(results) {
                                let item_meta = metadata.for_batch_item(&result);
                                settle_at_end(
                                    key,
                                    settled(CellOutcome::Completed {
                                        request_id: leader.0.clone(),
                                        attempt_id: leader.1.clone(),
                                        exit_code: result.exit_code,
                                        output: result.body,
                                        timed_out: result.timed_out,
                                        metadata: item_meta,
                                        mutation_delta: None,
                                        sandbox_denials: result.sandbox_denials,
                                        tracked_modifications: result.tracked_modifications,
                                        node_scratch: None,
                                    }),
                                );
                            }
                        }
                        Ok(results) => {
                            let failure = CellOutcome::FailedAfterExecution {
                                request_id: leader.0.clone(),
                                attempt_id: leader.1.clone(),
                                diagnostic: format!(
                                    "executor returned {} item outcomes for {} claimed checks",
                                    results.len(),
                                    keys.len()
                                ),
                            };
                            for key in &keys {
                                settle_at_end(key, settled(failure.clone()));
                            }
                        }
                        Err(error) => {
                            let failure = CellOutcome::FailedAfterExecution {
                                request_id: leader.0.clone(),
                                attempt_id: leader.1.clone(),
                                diagnostic: format!("decode typed check batch outcomes: {error}"),
                            };
                            for key in &keys {
                                settle_at_end(key, settled(failure.clone()));
                            }
                        }
                    },
                    CellOutcome::Completed {
                        tracked_modifications: Some(_),
                        ..
                    } => {
                        let failure = CellOutcome::FailedAfterExecution {
                            request_id: leader.0.clone(),
                            attempt_id: leader.1.clone(),
                            diagnostic:
                                "executor returned unattributed batch-level mutation evidence"
                                    .into(),
                        };
                        for key in &keys {
                            settle_at_end(key, settled(failure.clone()));
                        }
                    }
                    _ => {
                        for key in &keys {
                            settle_at_end(key, settled(outcome.clone()));
                        }
                    }
                }
                completion_guard.disarm();
            });
        }
        admission_leader.disarm();
        let delivery = self
            .await_coalesced(subscriber, wait_horizon_unix_ms, rx)
            .await;
        // Still armed only for a check that led nothing: its subscription has
        // ended, and with it its stake in the fleet.
        drop(admission_guard);
        drop(admission_subscriber);
        delivery
    }

    pub async fn submit_run_batch(
        &self,
        orch: &dyn FleetHost,
        mut request: CellRequest,
        batch: ResolvedRunBatch,
        stop: &PlacementStop,
        binding: Option<&dyn GrantBinding>,
    ) -> ExecutedRequest {
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        let cancelled = || CellOutcome::Cancelled {
            request_id: identity.0.clone(),
            attempt_id: identity.1.clone(),
        };
        let runner_context_id = uuid::Uuid::new_v4().to_string();
        let output = output_guard::RelayedOutput::shared();
        let capture = output_guard::BatchCapture::shared(
            &identity.0,
            identity.1.clone(),
            &batch.tool_use_id,
            &batch.output_owners,
        );
        output.lock().unwrap().capture = capture.clone();
        let run_context = batch.run_context.clone();
        self.runner_contexts.lock().unwrap().insert(
            runner_context_id.clone(),
            RunnerContextEntry::new(
                &runner_context_id,
                &format!("{}:{}", request.request_id, request.attempt_id),
                RunnerCallbackContext {
                    request: Some({
                        let mut origin = batch.request.clone();
                        origin.tool_use_id = Some(batch.tool_use_id.clone());
                        origin
                    }),
                    run_context: batch.run_context.clone(),
                    check_status_board: None,
                    run_batch_request_id: Some(request.request_id.clone()),
                    live_checkout: runs_in_live_checkout(&request.repository),
                    executor_binding: None,
                    output: output.clone(),
                },
            ),
        );
        // A page-call envelope decides the mode by itself: page-call work runs
        // only under the page-call policy, whatever a fence would say, and the
        // policy is the one its machine proved.
        let page_call = request
            .executor
            .as_ref()
            .and_then(|selector| selector.containment.as_ref())
            .is_some_and(cairn_common::executor_protocol::WorkloadEnvelope::is_page_call);
        let sandbox_mode = if page_call {
            ProcessSandboxMode::PageCall
        } else {
            let resolved = stop.until(orch.run_fence(&batch.request)).await;
            let Some(resolved) = resolved else {
                self.settle_runner_context(&runner_context_id);
                return cancelled().into();
            };
            let resolved_fence = match resolved {
                Ok(fence) => fence,
                Err(diagnostic) => {
                    self.end_runner_context(&runner_context_id);
                    return CellOutcome::Unavailable {
                        reason: CellUnavailableReason::RunnerContext,
                        diagnostic,
                    }
                    .into();
                }
            };
            batch_sandbox_mode(resolved_fence, &request.repository)
        };
        // A project-declared check among the batch's shell items runs as the
        // check cadences run it, judged by what the project's canonical main
        // checkout declares (`DeclaredChecks`). Never
        // in the project's live checkout, which stays read-only, and never in
        // a page call, whose policy is its whole regime.
        let declared_checks = match batch.run_context.as_ref() {
            Some(run_context) if !page_call && !runs_in_live_checkout(&request.repository) => Some(
                orch.declared_checks(&run_context.project_id, &batch.request.cwd)
                    .await,
            ),
            _ => None,
        };
        // An ad hoc compile is narrow only by the project's own declaration
        // of what makes its checks heavy. A batch in the live checkout
        // compiles what is on disk there, not its commit, so it is never
        // proved narrow.
        let narrow_declaration = declared_checks
            .as_deref()
            .and_then(DeclaredCheckPolicy::narrow_memory_class);
        let node_scratch = batch.node_scratch.clone();
        let mut batch = match serialize_process_batch(
            batch,
            &request.env,
            runner_context_id.clone(),
            sandbox_mode,
            declared_checks.as_deref(),
            request
                .executor
                .as_ref()
                .and_then(|selector| selector.containment.clone()),
        ) {
            Ok(batch) => batch,
            Err(diagnostic) => {
                self.end_runner_context(&runner_context_id);
                return CellOutcome::Unavailable {
                    reason: CellUnavailableReason::Spawn,
                    diagnostic,
                }
                .into();
            }
        };
        batch.node_scratch = node_scratch;
        request.fenced_spawn = batch.spawns_fenced();
        request.required_peer_features = batch.required_peer_features();
        // An agent's batch is the one submission whose requester reads the
        // outcome as a statement about whether its commands ran, so it is the
        // one that keeps the account of a grant without a result.
        let executed = match stop
            .until(self.prepare_execution(orch.residency(), &mut request))
            .await
        {
            Some(Ok(mut prepared)) => {
                if let Some(declaration) = narrow_declaration.as_ref() {
                    prepared.batch_compile_closures =
                        Box::pin(super::narrow_compile::batch_compile_closures(
                            orch.jj_environment(),
                            prepared.source_store.as_deref(),
                            &request.base_commit,
                            &batch.items,
                            declaration,
                        ))
                        .await;
                }
                self.execute_prepared_accounted(
                    orch,
                    request,
                    Some(batch),
                    prepared,
                    Some(stop),
                    binding,
                )
                .await
            }
            Some(Err(outcome)) => outcome.into(),
            None => cancelled().into(),
        };
        self.settle_runner_context(&runner_context_id);
        if let Some(capture) = capture {
            capture.lock().await.drain(orch, &executed.outcome).await;
        }
        output_guard::flush_batch_output(orch, &output, run_context.as_ref());
        executed
    }

    /// Submit one cadence-coherent check batch without result coalescing.
    ///
    /// Mutating write checks cannot be coalesced per item: the executor returns a
    /// single end-of-batch delta and every item must observe earlier mutations.
    /// Review checks continue through the pure-verdict submission path.
    pub(crate) async fn submit_write_check_batch(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        items: Vec<ProcessBatchItem>,
        run_context: Option<cairn_core_base::run_context::RunContext>,
        check_status_board: Option<Arc<dyn cairn_fleet::CheckProgress>>,
        regeneration: Option<&purpose::RegenerationLease>,
    ) -> ExecutedRequest {
        if request.mutation_policy != MutationPolicy::AllowDelta {
            return executor_unavailable(
                "write-check batch submission requires allow-delta mutation policy".into(),
            )
            .into();
        }
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        // WHY: A direct check's result waiter can end while a merge-queue input is still fetchable.
        let regeneration_stop = regeneration.map(|lease| &lease.stop);
        let purpose = regeneration.map(|lease| {
            let purpose = purpose::merge_queue_lane_purpose(&lease.owner);
            self.purposes
                .lock()
                .unwrap()
                .admit(purpose.clone(), identity.clone(), unix_time_ms());
            purpose
        });
        let mut purpose_guard = purpose.as_ref().map(|_| PurposeAdmissionGuard {
            pool: self.clone(),
            item: identity.clone(),
            armed: true,
        });
        self.register_direct_check(identity.clone());
        let runner_context_id = uuid::Uuid::new_v4().to_string();
        let output = output_guard::RelayedOutput::shared();
        let flushed_context = run_context.clone();
        self.runner_contexts.lock().unwrap().insert(
            runner_context_id.clone(),
            RunnerContextEntry::new(
                &runner_context_id,
                &format!("{}:{}", request.request_id, request.attempt_id),
                RunnerCallbackContext {
                    request: None,
                    run_context,
                    check_status_board,
                    run_batch_request_id: None,
                    live_checkout: false,
                    executor_binding: None,
                    output: output.clone(),
                },
            ),
        );
        let batch = check_process_batch(
            items,
            Some(runner_context_id.clone()),
            check_batch_containment(&request),
            cairn_fleet::check_declaration::WRITE_CHECK_SILENCE_BOUND_MS,
        );
        let mut request = request;
        let preparing = &mut request;
        let preparing = off_frame(move || self.prepare_execution(orch.residency(), preparing));
        let prepared = match regeneration_stop {
            Some(stop) => stop.until(preparing).await,
            None => Some(preparing.await),
        };
        let executed = match prepared {
            Some(Ok(prepared)) => {
                let execution = off_frame(|| {
                    self.execute_prepared_accounted(
                        orch,
                        request,
                        Some(batch),
                        prepared,
                        regeneration_stop,
                        None,
                    )
                });
                match regeneration_stop {
                    None => execution.await,
                    Some(stop) => {
                        tokio::pin!(execution);
                        tokio::select! {
                            biased;
                            result = &mut execution => result,
                            () = stop.stopped() => {
                                self.retire_item(&identity, CancelCause::Unrecorded);
                                execution.await
                            }
                        }
                    }
                }
            }
            Some(Err(outcome)) => outcome.into(),
            None => CellOutcome::Cancelled {
                request_id: identity.0.clone(),
                attempt_id: identity.1.clone(),
            }
            .into(),
        };
        output_guard::flush_batch_output(orch, &output, flushed_context.as_ref());
        self.settle_runner_context(&runner_context_id);
        if let Some(purpose) = purpose {
            self.settle_leader_purpose(&identity, executed.abandoned_grant.clone());
            if let Some(guard) = &mut purpose_guard {
                guard.armed = false;
            }
            self.purpose_debt_cleared(&purpose).await;
        }
        if self.check_claim(&identity).is_none() {
            self.check_leader_completed(&identity);
        }
        executed
    }

    pub async fn handle_link_process_output(
        &self,
        orch: &dyn FleetHost,
        executor_id: &str,
        generation: u64,
        callback: RunnerCallback,
    ) -> RunnerCallbackResult {
        self.runtime
            .handle_link_process_output(
                orch,
                executor_id,
                generation,
                callback,
                &|stream, payload| self.note_operator_output(stream, payload),
            )
            .await
    }

    pub async fn handle_runner_callback(
        &self,
        orch: &dyn CallbackSink,
        callback: RunnerCallback,
    ) -> RunnerCallbackResult {
        self.runtime
            .handle_runner_callback(orch, callback, &|stream, payload| {
                self.note_operator_output(stream, payload)
            })
            .await
    }

    pub(super) async fn submit_execution(
        &self,
        orch: &dyn FleetHost,
        mut request: CellRequest,
        batch: Option<ProcessBatch>,
    ) -> CellOutcome {
        let prepared = match self.prepare_execution(orch.residency(), &mut request).await {
            Ok(prepared) => prepared,
            Err(outcome) => return outcome,
        };
        self.execute_prepared(orch, request, batch, prepared).await
    }

    /// Why dispatch refuses a Workspace check-class cell that carries no seal.
    pub(crate) const UNSEALED_WORKSPACE_CHECK: &'static str =
        "a Workspace check reached dispatch without its sealed configuration";

    pub(super) async fn execute_prepared(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        batch: Option<ProcessBatch>,
        prepared: PreparedExecution,
    ) -> CellOutcome {
        self.execute_prepared_accounted(orch, request, batch, prepared, None, None)
            .await
            .outcome
    }

    /// [`Self::execute_prepared`], also reporting a grant it delivered that
    /// produced no result, and why Cairn cancelled the request when it did.
    ///
    /// The cause is joined here, at the one exit every queued request passes,
    /// because the executor's `Cancelled` carries none: the runner recorded it
    /// when it sent `Cancel`, and taking it here also clears the record.
    pub(super) async fn execute_prepared_accounted(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        batch: Option<ProcessBatch>,
        prepared: PreparedExecution,
        stop: Option<&PlacementStop>,
        binding: Option<&dyn GrantBinding>,
    ) -> ExecutedRequest {
        let key = (request.request_id.clone(), request.attempt_id.clone());
        let mut executed = off_frame(|| async {
            let policy = prepared.placement_policy.clone();
            self.runtime
                .execute_entry(
                    orch,
                    cairn_fleet::execution_lifetime::PreparedCommand {
                        request,
                        batch,
                        preparation: prepared,
                    },
                    stop,
                    binding,
                    self,
                    &assignments::JoinHost {
                        fleet: self,
                        policy: &policy,
                    },
                )
                .await
        })
        .await;
        if stop.is_some() {
            self.cancelled_leaders.lock().unwrap().remove(&key);
        }
        executed.account.cancel_cause = self.cancel_causes.lock().unwrap().take(&key);
        if executed.account.left_running.is_none()
            && !self.deferred_acks.lock().unwrap().contains_key(&key.0)
        {
            // A request with no deferred acknowledgement settles here; a run
            // batch's observed upload is retired by its own acknowledgement.
            self.settle_request_publication(&key.0);
        }
        // Each annotation counts one display of a notice. That holds because no
        // caller re-presents a `NoMatchingExecutor` it got from here: placement
        // classifies it structural, so the run loop returns it rather than
        // waiting, and a check lane surfaces a placement refusal rather than
        // retrying it. Making it capacity-shaped would make every retry count.
        orch.annotate_placement_refusal(&mut executed.outcome).await;
        executed
    }

    #[cfg(any(test, feature = "test-utils"))]
    pub async fn submit_bound_for_test(
        &self,
        orch: &dyn FleetHost,
        mut request: CellRequest,
        batch: ProcessBatch,
        binding: &dyn GrantBinding,
    ) -> ExecutedRequest {
        let prepared = match self.prepare_execution(orch.residency(), &mut request).await {
            Ok(prepared) => prepared,
            Err(outcome) => return outcome.into(),
        };
        self.execute_prepared_accounted(orch, request, Some(batch), prepared, None, Some(binding))
            .await
    }

    /// Wait for a granted attempt's result for as long as its machine accounts
    /// for it.
    ///
    /// Progress is the machine's own account: connected, reporting, and listing
    /// the attempt as queued, held, or executing. That covers every phase a
    /// granted attempt passes through on the machine, including the ones with
    /// no process (cell acquisition, checkout materialization, the gap between
    /// batch items), because the executor holds a grant from the moment it
    /// handles it until its result is queued. A command that prints nothing for
    /// an hour is still progress: whether it is hung is the item's own timeout
    /// or an explicit cancel to decide, never this wait.
    #[cfg(test)]
    pub(super) async fn await_claimed_result(
        &self,
        key: &RequestIdentity,
        granted_at_unix_ms: u64,
        rx: oneshot::Receiver<CellOutcome>,
    ) -> ClaimedWait {
        self.runtime
            .await_claimed_result(key, granted_at_unix_ms, self.owns_operator_act(key), rx)
            .await
    }

    pub(crate) fn cell_standing(
        &self,
        request_id: &str,
    ) -> Option<cairn_fleet::execution_lifetime::CellStanding> {
        self.runtime
            .cell_standing(request_id, || self.unplaced_account(request_id))
    }

    /// Tell a machine the runner holds one of its results, on whatever link it
    /// is attached on now. A machine not attached keeps the result and sends it
    /// again when it is, and the decision is simply made again.
    #[cfg(test)]
    pub(crate) fn set_result_ack_probe_for_test(&self, probe: ResultAckProbe) {
        *self.result_ack_probe.lock().unwrap() = Some(probe);
    }

    pub(crate) fn send_result_ack(&self, executor_id: &str, request_id: &str, attempt_id: &str) {
        self.retire_attempt_publication(request_id, attempt_id);
        self.runtime
            .send_result_ack(executor_id, request_id, attempt_id, || {
                #[cfg(test)]
                if let Some(probe) = self.result_ack_probe.lock().unwrap().clone() {
                    probe(request_id, attempt_id);
                }
            });
    }
    /// A result settled into its waiter in this process: acknowledge it now,
    /// unless it belongs to a run batch whose settlement acknowledges it.
    pub(super) fn acknowledge_settled_result(&self, executor_id: &str, key: &RequestIdentity) {
        if self.owns_operator_act(key) {
            return;
        }
        {
            // Keep the exact claim and its ACK fence atomic with cancellation's
            // partition of request-scoped deferrals.
            let state = self.check_adoptions.lock().unwrap();
            let mut deferred = self.deferred_acks.lock().unwrap();
            if state.claims.contains_key(key) {
                deferred.entry(key.0.clone()).or_default();
            }
            if let Some(delivered) = deferred.get_mut(&key.0) {
                let attempt = (key.1.clone(), executor_id.to_string());
                if !delivered.contains(&attempt) {
                    delivered.push(attempt);
                }
                return;
            }
        }
        self.send_result_ack(executor_id, &key.0, &key.1);
    }

    /// Acknowledge this run batch's results only when the returned guard is
    /// dropped, rather than when they settle into its waiter.
    pub fn defer_result_ack(&self, request_id: &str) -> DeferredResultAck {
        self.deferred_acks
            .lock()
            .unwrap()
            .entry(request_id.to_string())
            .or_default();
        DeferredResultAck {
            fleet: self.clone(),
            request_id: request_id.to_string(),
            retain: false,
        }
    }

    pub(super) fn reconcile_witnessed_attempts(
        &self,
        executor_id: &str,
        generation: u64,
        witnessed: &HashSet<RequestIdentity>,
        snapshot: &FleetSnapshot,
    ) {
        self.runtime.reconcile_witnessed_attempts(
            cairn_fleet::execution_lifetime::WitnessedAccount {
                executor_id,
                generation,
                witnessed,
                snapshot,
            },
            || self.protected_check_claims(executor_id),
            |key| {
                self.confirm_merge_queue_attempt(key, Some(executor_id));
                self.operator_witnessed_absence(executor_id, key);
                self.account_witnessed_check_absence(executor_id, generation, key);
            },
            |protected, absent| {
                let mut registry = self.purposes.lock().unwrap();
                let merge_queue = registry.merge_queue_attempts();
                let settled = registry.settle_on_machine(executor_id, |key, placement| {
                    placement.generation == generation && !placement.awaiting_post_boot_account
                        && absent.contains(key) && (!protected.contains(key) || merge_queue.contains(key))
                });
                self.note_purpose_settlements(&settled, "the machine's ordered same-generation report no longer lists its witnessed grant");
            },
        );
    }

    pub fn workspace_teardown_attempts_remain(&self, executor_id: &str) -> bool {
        !self.queue.identities_bound_to(executor_id).is_empty()
            || self
                .lock_connections()
                .get(executor_id)
                .and_then(|entry| entry.posted_account.as_ref())
                .is_some_and(|account| {
                    account
                        .granted_attempts
                        .iter()
                        .any(|attempt| !account.unacknowledged_results.contains(attempt))
                })
    }

    pub fn cancel_workspace_teardown_attempts(&self, executor_id: &str, generation: u64) {
        for identity in self.queue.identities_bound_to(executor_id) {
            if self
                .queue
                .binding_of(&identity)
                .is_some_and(|(id, bound)| id == executor_id && bound == generation)
            {
                self.retire_item(&identity, CancelCause::RunnerStopping);
            }
        }
    }

    /// Give up on everything a machine holds, because its enrollment is gone.
    ///
    /// Called when an operator removes an enrolled remote or revokes its
    /// enrollment ([`management::enrollment_revoked`]), whether or not it is
    /// attached: a detached machine's held work has no live connection to
    /// end, and nothing else would ever answer it. Both revoke the machine's
    /// credential, so no result it might still produce can be accepted, and
    /// that is what makes its work gone by this runner's authority. Its
    /// purpose debts settle with it.
    pub fn abandon_held_executions(&self, executor_id: &str, diagnostic: &str) {
        self.unreconciled_executions
            .lock()
            .unwrap()
            .remove(executor_id);
        self.fail_executions_for_executor(executor_id, diagnostic);
    }

    /// Resolve everything this executor owed, because none of it is coming.
    pub(super) fn fail_for_executor(&self, executor_id: &str, diagnostic: &str) {
        self.fail_executions_for_executor(executor_id, diagnostic);
        self.fail_calls_for_executor(executor_id, diagnostic);
    }

    /// Resolve the cell executions this executor was running.
    ///
    /// Separate from the calls below because only this half has work behind it.
    /// An execution is a command that is running on a machine right now, and
    /// deciding it is lost is a decision about that machine's process — not one
    /// a socket is entitled to make on its own.
    pub(super) fn fail_executions_for_executor(&self, executor_id: &str, diagnostic: &str) {
        self.queue
            .fail_claims_for(executor_id, diagnostic, unix_time_ms());
        // The same decision settles the debts this machine holds, including
        // those whose attempts nothing waits on any more and the ones a
        // previous runner process left.
        self.settle_purpose_debts_for_lost_machine(executor_id, diagnostic);
    }
}

pub(super) fn serialize_process_batch(
    batch: ResolvedRunBatch,
    env: &[(String, String)],
    runner_context_id: String,
    sandbox_mode: ProcessSandboxMode,
    declared_checks: Option<&dyn DeclaredCheckPolicy>,
    containment: Option<cairn_common::executor_protocol::WorkloadEnvelope>,
) -> Result<ProcessBatch, String> {
    let commands = batch.resolved.into_iter().map(|(header, spec)| {
        use cairn_fleet::preparation::NativeCommand;
        let command =
            match spec.map_err(|error| format!("resolve process item {header}: {error}"))? {
                RunSpec::Shell {
                    command,
                    timeout,
                    args,
                    admission,
                } => NativeCommand {
                    execution: ProcessBatchExecution::NativeShell,
                    program: String::new(),
                    args: std::iter::once(command).chain(args).collect(),
                    stdin: None,
                    timeout,
                    admission,
                },
                RunSpec::Script {
                    program,
                    args,
                    timeout,
                    stdin,
                    admission,
                } => NativeCommand {
                    execution: ProcessBatchExecution::Direct,
                    program,
                    args,
                    stdin,
                    timeout,
                    admission,
                },
                RunSpec::McpCall(_)
                | RunSpec::ResponseCall { .. }
                | RunSpec::ModelDoor { .. }
                | RunSpec::ReplSend { .. } => {
                    return Err(format!(
                        "{header} is not process-backed and cannot use a build cell"
                    ))
                }
            };
        Ok((header, command))
    });
    let mut process = cairn_fleet::preparation::native_process_batch(
        cairn_fleet::preparation::NativeBatch {
            commands,
            tool_use_id: &batch.tool_use_id,
            env,
            runner_context_id,
            sandbox_mode,
            declared_checks,
            containment,
            grant_widening: batch.grant_widening,
            sequential: batch.originally_sequential,
            stop_on_error: batch.stop_on_error,
            execution_residency: batch.execution_residency,
        },
        crate::runtime::sdk_packages,
    )?;
    if !batch.scoped_tools.is_empty() && batch.scoped_tools.len() != process.items.len() {
        return Err("Scoped tool inputs do not align with process items".into());
    }
    for (index, item) in process.items.iter_mut().enumerate() {
        item.env
            .retain(|(key, _)| !cairn_common::run_contract::is_tool_parameter_env(key));
        if let Some(Some(snapshot)) = batch.scoped_tools.get(index) {
            if sandbox_mode == ProcessSandboxMode::PageCall {
                return Err(
                    "Page calls cannot invoke scoped tools with process input files".into(),
                );
            }
            let contents = serde_json::to_string(&snapshot.arguments)
                .map_err(|_| "Cannot serialize scoped tool arguments")?;
            item.files
                .push(cairn_common::executor_protocol::ProcessBatchFile {
                    env: cairn_common::run_contract::TOOL_PARAMS_ENV.into(),
                    contents,
                });
            item.env
                .extend(crate::tools::params::scalar_env(&snapshot.arguments));
        }
    }
    Ok(process)
}

#[cfg(test)]
use cairn_fleet::execution_lifetime::ClaimedWait;

use cairn_fleet::execution_lifetime::ExecutedRequest;

use cairn_fleet::execution_lifetime::PlacementStop;

impl cairn_fleet::execution_lifetime::ResultDurability for Fleet {
    fn is_operator_result(&self, key: &RequestIdentity, executor_id: &str) -> bool {
        self.operator_act_executor(key).as_deref() == Some(executor_id)
    }

    fn hold_operator_result(
        &self,
        key: &RequestIdentity,
        executor_id: &str,
        outcome: &CellOutcome,
    ) {
        self.hold_operator_act_result(key, executor_id, outcome);
    }

    fn is_direct_result(&self, key: &RequestIdentity, executor_id: &str) -> bool {
        self.is_direct_check_result(key, executor_id)
    }

    fn receive_direct_result(&self, key: &RequestIdentity, executor_id: &str) {
        self.receive_direct_check_result(key, executor_id);
    }

    fn is_check_adoption(&self, key: &RequestIdentity, executor_id: &str) -> bool {
        self.adoption_owner(key).is_some()
            && self
                .check_claim(key)
                .is_some_and(|claim| claim.executor_id == executor_id)
    }

    fn hold_check_result(&self, result: UnboundResult) {
        self.hold_check_adoption(result);
    }

    fn acknowledge_bound(&self, executor_id: &str, key: &RequestIdentity) {
        self.acknowledge_settled_result(executor_id, key);
    }

    fn scrub_outcome(&self, outcome: &mut CellOutcome) {
        scrub_cell_outcome(outcome);
    }
}

impl CommandGrantObserver for Fleet {
    fn purpose_dispatched(
        &self,
        key: &RequestIdentity,
        executor_id: &str,
        generation: u64,
        at: u64,
    ) {
        self.purposes
            .lock()
            .unwrap()
            .dispatched(key, executor_id, generation, at);
    }

    fn home_granted(&self, job_id: &str, request_id: &str) {
        self.note_home_granted(job_id, request_id);
    }

    fn grant_not_delivered(&self, key: &RequestIdentity) {
        self.confirm_merge_queue_attempt(key, None);
        self.settle_check_claim(
            key,
            "cancelled",
            "the executor grant was not delivered".into(),
            true,
        );
    }

    fn record_output_dispatch<'a>(
        &'a self,
        db: &'a cairn_core_base::storage::LocalDb,
        request_id: &'a str,
        granted_at: i64,
    ) -> futures_util::future::BoxFuture<'a, ()> {
        Box::pin(async move {
            if crate::runs::batches::ledger::record_first_output_dispatch(
                db, request_id, granted_at,
            )
            .await
            .is_err()
            {
                log::warn!("Could not record first process output dispatch");
            }
        })
    }
}

impl CommandExecutionObserver for Fleet {
    fn record_merge_queue_grant<'a>(
        &'a self,
        key: &'a RequestIdentity,
        selected: &'a super::SelectedExecutor,
        at: u64,
    ) -> futures_util::future::BoxFuture<'a, Result<(), String>> {
        Box::pin(Fleet::record_merge_queue_grant(self, key, selected, at))
    }

    fn claim_check_at_grant<'a>(
        &'a self,
        key: &'a RequestIdentity,
        selected: &'a super::SelectedExecutor,
        at: u64,
    ) -> futures_util::future::BoxFuture<'a, ()> {
        Box::pin(Fleet::claim_check_at_grant(self, key, selected, at))
    }
    fn grant_retired(&self, key: &RequestIdentity) {
        self.confirm_merge_queue_attempt(key, None);
        self.settle_check_claim(
            key,
            "cancelled",
            "stopped before the executor grant".into(),
            true,
        );
    }
    fn operator_grant_record(&self, key: &RequestIdentity) -> Option<GrantRecord> {
        Fleet::operator_grant_record(self, key)
    }
    fn grant_mark_gate(&self) -> Option<Arc<tokio::sync::Semaphore>> {
        Fleet::grant_mark_gate(self)
    }
    fn operator_act_granted(&self, key: &RequestIdentity, generation: u64) {
        Fleet::operator_act_granted(self, key, generation);
    }
    fn owns_operator_act(&self, key: &RequestIdentity) -> bool {
        Fleet::owns_operator_act(self, key)
    }
    fn retire_attempt_publication(&self, request_id: &str, attempt_id: &str) {
        Fleet::retire_attempt_publication(self, request_id, attempt_id);
    }
    fn left_running_attempt(&self, key: &RequestIdentity) -> Option<LeftRunningAttempt> {
        Fleet::left_running_attempt(self, key)
    }
}
