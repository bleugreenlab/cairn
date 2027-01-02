use super::command_grant::unsent_grant_outcome;
use super::{
    residency_core_failure, PendingLifetimeResult, ResidencyDispatchGuard, ResidencyGrantAnswer,
};
use crate::connection::{selected_executor, SelectedExecutor};
use crate::host::ResidencyHost;
use crate::queue;
use crate::residency_store::ResidencyRoute;
use crate::runtime::FleetRuntime;
use cairn_common::executor_protocol::{
    CellOutcome, CellRequest, CellUnavailableReason, ExecutorConfig, ExecutorMessage,
    ResidencyAcquireRequest, ResidencyFailureKind, ResidencyOperation, ResidencyResult,
    ResidencyRuntimeConfig,
};
use std::sync::Arc;
use tokio::sync::oneshot;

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
