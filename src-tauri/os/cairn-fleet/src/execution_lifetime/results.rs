use crate::runtime::FleetRuntime;
use crate::{queue, unix_time_ms, RequestIdentity};
use cairn_common::executor_protocol::{CellOutcome, ExecutorMessage};
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use std::sync::Arc;
use tokio::sync::oneshot;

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
            queue::ClaimVerdict::Granted => {
                let mut registry = self.in_flight.lock().unwrap();
                self.queue.with_entry(entry_id, |entry| {
                    registry.note_claimed(&entry.identity(), |id| entry.seat_of_request(id));
                });
                drop(registry);
                self.dispatcher_claimed(entry_id, executor_id, refused)
            }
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
    pub(super) fn receive_execution_result(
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
