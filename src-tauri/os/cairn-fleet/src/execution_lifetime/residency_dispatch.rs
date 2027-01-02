use super::{residency_core_failure, PendingLifetimeResult, RESIDENCY_RESPONSE_FLOOR_MS};
use crate::connection::{
    link_deadline_evidence, link_silence_ms, ExecutorConnectionState, SelectedExecutor,
};
use crate::residency_store::ResidencyRoute;
use crate::runtime::FleetRuntime;
use crate::unix_time_ms;
use cairn_common::executor_protocol::{
    CellOutcome, CellUnavailableReason, ExecutorMessage, ExecutorSubstrateEvidence,
    ExecutorSubstrateState, ResidencyFailureKind, ResidencyResult, EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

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

    pub(super) fn address_residency_result(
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
