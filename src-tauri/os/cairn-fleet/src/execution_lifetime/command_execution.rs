use super::command_claim::CommandAttempt;
use super::{
    grant_binding_failure, name_placement_in_object_refusal, revoke_command_objects,
    withdraw_claim, ClaimedCommand, CommandGrantDelivery, CommandGrantObserver, CommandSettlement,
    CommandWaitOutcome, CompletionObservation, EntryDropGuard, ExecutedRequest, GrantRecord,
    LeftRunningAttempt, PlacementStop, PreflightedCommand, WithdrawalHost,
};
use crate::connection::SelectedExecutor;
use crate::host::{GrantBinding, GrantBindingError};
use crate::placement_dispatch::{PlacementJoinHost, PlacementOfferObserver};
use crate::placement_record::executor_unavailable;
use crate::runtime::FleetRuntime;
use crate::{queue, unix_time_ms, RequestIdentity};
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, CellUnavailableReason, ExecutorMessage, ProcessBatch,
};
use std::sync::Arc;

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
