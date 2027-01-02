use super::purpose::{PurposeAdmissionGuard, PurposeGate};
use super::{
    check_index_from_stream_id, output_guard, purpose, register_manual_check_publications,
    CoalescedDelivery, CoalescedSubscriber, CoalescedWaitError, Fleet, RequestIdentity,
};
use crate::callback_sink::{RunnerCallbackContext, RunnerContextEntry};
use crate::check_declaration::PureVerdictBatchItem;
use crate::check_declaration::{
    check_batch_containment, check_process_batch, verdict_process_batch,
};
use crate::coalescing::{
    check_subscriber, CoalescedLeaderCompletionGuard, CoalescedSubscriberDropGuard, CoalescingKey,
    LeaderSettlement, PlacementDemand,
};
use crate::execution_lifetime::CancelCause;
use crate::handle::*;
use crate::host::{FleetHost, GrantBinding};
use crate::placement_record::executor_unavailable;
use crate::preparation::PreparedExecution;
use crate::unix_time_ms;
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, CellUnavailableReason, MutationPolicy, ProcessBatch, ProcessBatchItem,
};
use cairn_domain::CheckResultIdentity;
use cairn_platform::stack::off_frame;
use std::sync::Arc;
use tokio::sync::oneshot;

mod process;
pub use process::DispatchFleetExt;

#[doc(hidden)]
pub fn scrub_cell_outcome(outcome: &mut CellOutcome) {
    use cairn_common::security::{
        crossing::{Crossing, DetectionReport},
        sanitize::Sanitizer,
    };

    let mut sanitizer = Sanitizer::exact();
    if sanitizer.is_noop() {
        return;
    }
    match outcome {
        CellOutcome::Completed {
            output, metadata, ..
        } => {
            sanitizer.text_in_place(output);
            if let Some(settlement) = &mut metadata.checkout_settlement {
                for diagnostic in settlement
                    .cleanup_failure
                    .iter_mut()
                    .chain(settlement.publication_failure.iter_mut())
                    .chain(&mut settlement.excluded_nested_repositories)
                {
                    sanitizer.text_in_place(diagnostic);
                }
            }
        }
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

use crate::execution_lifetime::LeaderPreparation;

use crate::execution_lifetime::WithdrawalHost;

pub type EntryDropGuard<'a> = crate::execution_lifetime::EntryDropGuard<'a, ()>;

impl WithdrawalHost for FleetHooks<'_> {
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

pub type RunBatchHold = crate::execution_lifetime::RunBatchHold<()>;

#[doc(hidden)]
pub trait DispatchFleetInternal {
    fn spawn_leader(&self, leader: impl std::future::Future<Output = ()> + Send + 'static);
    #[allow(clippy::result_large_err)]
    fn submit_pure_verdict(
        &self,
        orch: &dyn FleetHost,
        result_identity: CheckResultIdentity,
        request: CellRequest,
    ) -> impl std::future::Future<Output = CoalescedDelivery> + Send;
    #[allow(clippy::result_large_err)]
    fn submit_pure_verdict_check(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        item: PureVerdictBatchItem,
        run_context: Option<cairn_core_base::run_context::RunContext>,
        check_status_board: Option<Arc<dyn crate::CheckProgress>>,
        seat: super::seat::CheckSeat,
    ) -> impl std::future::Future<Output = CoalescedDelivery> + Send;
    fn submit_write_check_batch(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        items: Vec<ProcessBatchItem>,
        run_context: Option<cairn_core_base::run_context::RunContext>,
        check_status_board: Option<Arc<dyn crate::CheckProgress>>,
        stop: Option<&PlacementStop>,
    ) -> impl std::future::Future<Output = ExecutedRequest> + Send;
    fn submit_execution(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        batch: Option<ProcessBatch>,
    ) -> impl std::future::Future<Output = CellOutcome> + Send;
    const UNSEALED_WORKSPACE_CHECK: &'static str;
    fn execute_prepared(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        batch: Option<ProcessBatch>,
        prepared: PreparedExecution,
    ) -> impl std::future::Future<Output = CellOutcome> + Send;
    fn execute_prepared_accounted(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        batch: Option<ProcessBatch>,
        prepared: PreparedExecution,
        stop: Option<&PlacementStop>,
        binding: Option<&dyn GrantBinding>,
    ) -> impl std::future::Future<Output = ExecutedRequest> + Send;
    fn cell_standing(&self, request_id: &str) -> Option<crate::execution_lifetime::CellStanding>;
}

impl DispatchFleetInternal for Fleet {
    fn spawn_leader(&self, leader: impl std::future::Future<Output = ()> + Send + 'static) {
        match &self.host_runtime {
            Some(runtime) => {
                cairn_common::task::spawn_on(runtime, leader);
            }
            None => {
                cairn_common::task::spawn(leader);
            }
        }
    }

    #[allow(clippy::result_large_err)]
    async fn submit_pure_verdict(
        &self,
        orch: &dyn FleetHost,
        result_identity: CheckResultIdentity,
        request: CellRequest,
    ) -> CoalescedDelivery {
        if request.mutation_policy != MutationPolicy::PureVerdict {
            return Err(CoalescedWaitError::refused(CellOutcome::Unavailable {
                reason: CellUnavailableReason::ExecutorUnavailable,
                diagnostic: "coalesced submission requires pure-verdict mutation policy".into(),
            }));
        }
        let public_identity = (request.request_id.clone(), request.attempt_id.clone());
        let (adoption_gate, metadata) = self.check_adoption_template_and_gate(&public_identity);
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
                    check_seat: Some(super::seat::CheckSeat::Ordinary),
                    manual_request_id: None,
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
                self.select_check_adoption_template(&public_identity, None);
                return Err(CoalescedWaitError::refused(executor_unavailable(format!(
                    "persist configured check consumer JOIN: {error}"
                ))));
            }
        }
        if leader_request.is_none() {
            self.select_check_adoption_template(&public_identity, None);
            self.reseat_leader(&key.leader);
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
                // WHY: the executor protocol has no queued priority update, so subscribers that
                // arrive after this send inherit the admitted priority.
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
                let executed = match pool.await_withdrawn_runs(&leader).await {
                    Some(cancelled) => cancelled,
                    None => match pool.prepare_execution(host.residency(), &mut request).await {
                        Ok(prepared) => {
                            pool.execute_prepared_accounted(
                                host.as_ref(),
                                request,
                                None,
                                prepared,
                                None,
                                None,
                            )
                            .await
                        }
                        Err(outcome) => outcome.into(),
                    },
                };
                pool.cancelled_leaders.lock().unwrap().remove(&leader);
                pool.coalesced_leaders.lock().unwrap().remove(&leader);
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
    async fn submit_pure_verdict_check(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        item: PureVerdictBatchItem,
        run_context: Option<cairn_core_base::run_context::RunContext>,
        check_status_board: Option<Arc<dyn crate::CheckProgress>>,
        seat: super::seat::CheckSeat,
    ) -> CoalescedDelivery {
        let purpose = seat.purpose().cloned();
        if request.mutation_policy != MutationPolicy::PureVerdict {
            return Err(CoalescedWaitError::refused(executor_unavailable(
                "a check verdict requires the pure-verdict mutation policy".into(),
            )));
        }
        let leader = (request.request_id.clone(), request.attempt_id.clone());
        let mut admission_guard = None;
        if let Some(key) = &purpose {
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
            match self.await_purpose_quiescent(key, &leader).await {
                PurposeGate::Clear => {}
                PurposeGate::Displaced => {
                    log::info!(
                        "purpose {key} moved on while {leader:?} waited to dispatch; it never ran"
                    );
                    return Err(CoalescedWaitError::Cancelled(CancelCause::Superseded));
                }
                PurposeGate::Owed { outstanding } => {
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
        let (adoption_gate, joining_metadata) = self.check_adoption_template_and_gate(&leader);
        let adoption_admission = adoption_gate.lock().await;
        let wait_horizon_unix_ms = request.wait_horizon_unix_ms;
        let mut manual_publications = Vec::new();
        let mut keys = Vec::new();
        let demand = PlacementDemand::of(&request);
        let subscriber = check_subscriber(&request);
        let check_name = item.result_identity.check_name.clone();
        let (tx, rx) = oneshot::channel();
        let (physical, newly_claimed) = {
            let mut registry = self.in_flight.lock().unwrap();
            // WHY: A caller resubmits with the seat it was first given, which a handoff can have
            // changed since.
            let seat = item
                .manual_request_id
                .as_ref()
                .and_then(|id| registry.requested_seats.get(id))
                .map(|requested| requested.seat.clone())
                .unwrap_or(seat);
            let (key, opened) = registry.admit(
                item.result_identity.clone(),
                &demand,
                &leader,
                subscriber.clone(),
                CoalescedSubscriber {
                    check_seat: Some(seat.clone()),
                    manual_request_id: item.manual_request_id.clone(),
                    waiter: tx,
                    priority: request.priority,
                    requesting_job_id: request.requesting_job_id.clone(),
                    seat: seat.seat(),
                },
            );
            if let Some(handle) = &item.manual_request_id {
                registry.note_joined(&key, handle);
                let publication = &registry.by_key[&key].publication;
                manual_publications.push((handle.clone(), publication.id().to_string()));
            }
            let physical = key.leader.clone();
            if opened {
                keys.push(key);
                (physical, Some(item))
            } else {
                if let Some(board) = &check_status_board {
                    if let Some(index) = check_index_from_stream_id(&item.process.stream_id) {
                        board.transition(index, "shared", None);
                    }
                }
                (physical, None)
            }
        };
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
        // WHY: The branch head is read only after this check has joined the registry and before its
        // leader can be offered. A head installed before the join is therefore always seen here,
        // and one installed after it finds a check already in the fleet. The adoption gate keeps
        // any other consumer from joining the leader until this is decided.
        if let Some(source) = joining_metadata
            .as_ref()
            .filter(|claim| claim.consumer == "requested")
        {
            let handle = source.consumer_ref.clone();
            let unplaceable = off_frame(|| async {
                orch.mark_superseded_check_request(&request.project_id, &handle)
                    .await?;
                let db = orch.owning_project_db(&request.project_id).await?;
                db.query_opt(
                    "SELECT 1 FROM check_requests WHERE id=?1 AND cadence='requested'
                       AND (cancel_requested_by IS NOT NULL OR state NOT IN ('accepted','queued','granted','running'))",
                    (handle,),
                    |_| Ok(()),
                )
                .await
                .map(|row| row.is_some())
                .map_err(|error| error.to_string())
            })
            .await;
            match unplaceable {
                Ok(false) => {}
                outcome => {
                    self.detach_coalesced_subscriber(&subscriber, None);
                    let (diagnostic, refusal) = match outcome {
                        Err(error) => (
                            error.clone(),
                            CoalescedWaitError::refused(executor_unavailable(error)),
                        ),
                        Ok(_) => (
                            "the check request was withdrawn as it was admitted".to_string(),
                            CoalescedWaitError::Cancelled(CancelCause::Unrecorded),
                        ),
                    };
                    for key in &keys {
                        self.complete_coalesced_for_leader(
                            key,
                            executor_unavailable(diagnostic.clone()),
                        );
                    }
                    self.select_check_adoption_template(&leader, None);
                    return Err(refusal);
                }
            }
        }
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
                self.select_check_adoption_template(&leader, None);
                return Err(CoalescedWaitError::refused(executor_unavailable(
                    diagnostic,
                )));
            }
        }
        self.select_check_adoption_template(
            &leader,
            newly_claimed.as_ref().map(|item| {
                (
                    item.result_identity.check_name.as_str(),
                    item.result_identity.input_hash.as_str(),
                )
            }),
        );
        drop(adoption_admission);
        if newly_claimed.is_none()
            && joining_metadata
                .as_ref()
                .is_some_and(|source| source.consumer == "turn_end")
        {
            orch.check_queue_registered(&request.project_id, &physical)
                .await;
        }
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
        if let (true, Some(key)) = (newly_claimed.is_none(), &purpose) {
            self.purpose_joiners
                .lock()
                .unwrap()
                .insert(leader.clone(), (key.clone(), vec![subscriber.clone()]));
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
            if let Some(guard) = admission_guard.as_mut() {
                guard.armed = false;
            }
            self.spawn_leader(async move {
                let mut completion_guard = completion_guard;
                let mut request = request;
                let executed = match pool.await_withdrawn_runs(&leader).await {
                    Some(cancelled) => cancelled,
                    None => match pool.prepare_execution(host.residency(), &mut request).await {
                        Ok(prepared) => {
                            if let Some(preparing) =
                                pool.preparing_leaders.lock().unwrap().get_mut(&leader)
                            {
                                preparing.last_progress_unix_ms = unix_time_ms();
                            }
                            pool.execute_prepared_accounted(
                                host.as_ref(),
                                request,
                                Some(batch),
                                prepared,
                                None,
                                None,
                            )
                            .await
                        }
                        Err(outcome) => outcome.into(),
                    },
                };
                let (outcome, account, abandoned_grant) =
                    (executed.outcome, executed.account, executed.abandoned_grant);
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
                let settle_at_end = |key: &CoalescingKey, settlement: LeaderSettlement| {
                    pool.complete_coalesced_for_leader(key, settlement);
                };
                match &outcome {
                    CellOutcome::Completed {
                        output,
                        metadata,
                        mutation_delta: None,
                        tracked_modifications,
                        ..
                    } if tracked_modifications.is_none()
                        || metadata
                            .checkout_settlement
                            .as_ref()
                            .is_some_and(|settlement| settlement.cleanup_failure.is_some()) =>
                    {
                        match serde_json::from_str::<
                            Vec<cairn_common::executor_protocol::ProcessBatchItemOutcome>,
                        >(output)
                        {
                            Ok(results) if results.len() == keys.len() => {
                                for (key, mut result) in keys.iter().zip(results) {
                                    let item_meta = metadata.for_batch_item(&result);
                                    crate::check_declaration::append_unsettled_check_batch_evidence(
                                        &mut result.body,
                                        tracked_modifications.as_ref(),
                                    );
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
                                    started_at_unix_ms: None,
                                };
                                for key in &keys {
                                    settle_at_end(key, settled(failure.clone()));
                                }
                            }
                            Err(error) => {
                                let failure = CellOutcome::FailedAfterExecution {
                                    request_id: leader.0.clone(),
                                    attempt_id: leader.1.clone(),
                                    diagnostic: format!(
                                        "decode typed check batch outcomes: {error}"
                                    ),
                                    started_at_unix_ms: None,
                                };
                                for key in &keys {
                                    settle_at_end(key, settled(failure.clone()));
                                }
                            }
                        }
                    }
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
                            started_at_unix_ms: None,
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
        drop(admission_guard);
        drop(admission_subscriber);
        delivery
    }

    async fn submit_write_check_batch(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        items: Vec<ProcessBatchItem>,
        run_context: Option<cairn_core_base::run_context::RunContext>,
        check_status_board: Option<Arc<dyn crate::CheckProgress>>,
        stop: Option<&PlacementStop>,
    ) -> ExecutedRequest {
        if request.mutation_policy != MutationPolicy::AllowDelta {
            return executor_unavailable(
                "write-check batch submission requires allow-delta mutation policy".into(),
            )
            .into();
        }
        let identity = (request.request_id.clone(), request.attempt_id.clone());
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
            crate::check_declaration::WRITE_CHECK_SILENCE_BOUND_MS,
        );
        let mut request = request;
        let preparing = &mut request;
        let preparing = off_frame(move || self.prepare_execution(orch.residency(), preparing));
        let prepared = match stop {
            Some(stop) => stop.until(preparing).await,
            None => Some(preparing.await),
        };
        let executed = match prepared {
            Some(Ok(prepared)) => {
                off_frame(|| {
                    self.execute_prepared_accounted(
                        orch,
                        request,
                        Some(batch),
                        prepared,
                        stop,
                        None,
                    )
                })
                .await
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
        if self.check_claim(&identity).is_none() {
            self.check_leader_completed(&identity);
        }
        executed
    }

    async fn submit_execution(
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

    const UNSEALED_WORKSPACE_CHECK: &'static str =
        "a Workspace check reached dispatch without its sealed configuration";

    async fn execute_prepared(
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

    async fn execute_prepared_accounted(
        &self,
        orch: &dyn FleetHost,
        request: CellRequest,
        batch: Option<ProcessBatch>,
        prepared: PreparedExecution,
        stop: Option<&PlacementStop>,
        binding: Option<&dyn GrantBinding>,
    ) -> ExecutedRequest {
        let policy = prepared.placement_policy.clone();
        self.as_ref()
            .execute_prepared_command(
                orch,
                crate::execution_lifetime::PreparedCommand {
                    request,
                    batch,
                    preparation: prepared,
                },
                stop,
                binding,
                &FleetHooks(self),
                &self.placement_join_scope(&policy, Self::after_placement_snapshot),
            )
            .await
    }

    fn cell_standing(&self, request_id: &str) -> Option<crate::execution_lifetime::CellStanding> {
        self.as_ref()
            .cell_standing(request_id, || self.unplaced_account(request_id))
    }
}

use crate::execution_lifetime::{ExecutedRequest, PlacementStop};
