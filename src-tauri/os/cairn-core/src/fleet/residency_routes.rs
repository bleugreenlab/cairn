#[cfg(any(test, feature = "test-utils"))]
use super::link_clock;
use super::{
    executor_unavailable, queue, runs_project_setup, selected_executor,
    selected_link_dispatch_error, withdraw_claim, Arc, CellAdmissionKind, CellOutcome, CellRequest,
    CellUnavailableReason, Duration, EntryDropGuard, Fleet, ObjectTransferCoordinate, OfferAnswer,
    PathBuf, Placement, PlacementOutcome, RemoteConnectionTransition, RepositoryLocator,
    ReservationPlan, ResidencyAcquireRequest, ResidencyFailureKind, ResidencyHolder,
    ResidencyOperation, ResidencyResult, ResidencyRuntimeConfig, SelectedExecutor,
    RESIDENCY_ACQUIRE_ATTEMPT_ID,
};
use crate::fleet::*;
use crate::orchestrator::Orchestrator;
use cairn_fleet::candidate::HostedWork;
use cairn_fleet::eligibility::ENVIRONMENT_LEASE_GRACE_MS;
use cairn_fleet::execution_lifetime::{
    AcquisitionAnswer, AcquisitionDispatch, AcquisitionSettlement, PreparedResidencyDispatch,
};
use cairn_fleet::host::ResidencyHost;
use cairn_fleet::placement;
use cairn_fleet::residency_store::describe_holder;
use cairn_fleet::residency_store::describe_quiet_ms;
use cairn_fleet::residency_store::{EnvironmentEviction, EvictionCause};
use cairn_fleet::residency_store::{RouteAnswer, RoutedCell, Unanswered, UnansweredCause};
use cairn_fleet::unix_time_ms;

use cairn_fleet::residency_store::residency_runtime_config_request;
use cairn_fleet::residency_store::ResidencyRoute;

pub(super) const REATTACH_REFUSED_PACE_MS: u64 = 250;

#[doc(hidden)]
pub enum Reattached {
    Answered(Box<ResidencyResult>),
    RouteForgotten,
    DevSetupAdmissionRequired,
}

use cairn_fleet::residency_store::HomePrices;

pub(super) fn naming_earlier_refusals(
    result: ResidencyResult,
    refused: &[String],
) -> ResidencyResult {
    match result {
        ResidencyResult::Failed {
            kind,
            diagnostic,
            cell_outcome,
            contended,
        } if !refused.is_empty() => ResidencyResult::Failed {
            kind,
            diagnostic: format!("{}. {diagnostic}", refused.join(". ")),
            cell_outcome,
            contended,
        },
        other => other,
    }
}

#[doc(hidden)]
pub trait ResidencyRoutesFleetInternal {
    fn with_residency_route_path(path: PathBuf) -> Self;
}

impl ResidencyRoutesFleetInternal for Fleet {
    fn with_residency_route_path(path: PathBuf) -> Self {
        let runtime = cairn_fleet::runtime::FleetRuntime::with_residency_route_path(path);
        #[cfg(test)]
        let runtime = runtime.open_admission_for_test();
        let mut runtime = runtime;
        // WHY: Coalesced work answers for every joiner, so it cannot use an opener's temporary runtime.
        runtime.host_runtime = tokio::runtime::Handle::try_current().ok();
        Arc::new(runtime)
    }
}

#[doc(hidden)]
pub trait ResidencyRoutesFleetInternal2 {
    fn residency_acquisition_repository(
        &self,
        submitted: &RepositoryLocator,
        colocated: bool,
    ) -> RepositoryLocator;
    fn acquire_priced_home(
        &self,
        orch: &dyn ResidencyHost,
        request: ResidencyAcquireRequest,
        prices: HomePrices,
    ) -> impl std::future::Future<Output = ResidencyResult> + Send;
    fn acquire_residency(
        &self,
        orch: &dyn ResidencyHost,
        original: ResidencyAcquireRequest,
        prices: HomePrices,
    ) -> impl std::future::Future<Output = ResidencyResult> + Send;
    fn reattach_residency(
        &self,
        orch: &dyn ResidencyHost,
        acquisition: ResidencyAcquireRequest,
        executor_id: &str,
        original: &ResidencyAcquireRequest,
    ) -> impl std::future::Future<Output = Reattached> + Send;
    fn acquire_residency_attempt(
        &self,
        orch: &dyn ResidencyHost,
        original: &ResidencyAcquireRequest,
        prices: &HomePrices,
        retry: &mut Option<String>,
    ) -> impl std::future::Future<Output = ResidencyResult> + Send;
    fn operate_residency_rpc(
        &self,
        orch: &dyn ResidencyHost,
        operation: ResidencyOperation,
        scratch_host: Option<&Orchestrator>,
    ) -> impl std::future::Future<Output = ResidencyResult> + Send;
    #[cfg(any(test, feature = "test-utils"))]
    fn stage_link_absent(&self, executor_id: &str, ago_ms: u64);
    #[allow(clippy::result_large_err)]
    fn resolve_residency_acquire_route(
        &self,
        request: &mut ResidencyAcquireRequest,
    ) -> Result<Option<SelectedExecutor>, ResidencyResult>;
    #[allow(clippy::result_large_err)]
    fn evict_lost_environment(
        &self,
        holder: &ResidencyHolder,
        lost: &[(ResidencyRoute, Unanswered)],
    ) -> Result<(), ResidencyResult>;
    fn refresh_project_setup(
        &self,
        orch: &dyn ResidencyHost,
        acquisition: &ResidencyAcquireRequest,
    ) -> impl std::future::Future<Output = ()> + Send;
}

impl ResidencyRoutesFleetInternal2 for Fleet {
    fn residency_acquisition_repository(
        &self,
        submitted: &RepositoryLocator,
        colocated: bool,
    ) -> RepositoryLocator {
        residency_offer_repository(
            submitted,
            colocated && !self.colocated_requires_managed_custody(),
        )
    }

    async fn acquire_priced_home(
        &self,
        orch: &dyn ResidencyHost,
        request: ResidencyAcquireRequest,
        prices: HomePrices,
    ) -> ResidencyResult {
        Box::pin(self.acquire_residency(orch, request, prices)).await
    }

    async fn acquire_residency(
        &self,
        orch: &dyn ResidencyHost,
        original: ResidencyAcquireRequest,
        prices: HomePrices,
    ) -> ResidencyResult {
        // WHY: route resolution may evict the home on the project's setup, so it judges by the
        // current canonical setup; boxed, because inlining preparation overflowed a terminal
        // acquisition's stack.
        Box::pin(self.refresh_project_setup(orch, &original)).await;
        let mut refused = Vec::new();
        loop {
            let mut retry = None;
            // WHY: boxed for the same stack depth.
            let result =
                Box::pin(self.acquire_residency_attempt(orch, &original, &prices, &mut retry))
                    .await;
            match retry {
                Some(diagnostic) => refused.push(diagnostic),
                None => return naming_earlier_refusals(result, &refused),
            }
        }
    }

    async fn reattach_residency(
        &self,
        orch: &dyn ResidencyHost,
        acquisition: ResidencyAcquireRequest,
        executor_id: &str,
        original: &ResidencyAcquireRequest,
    ) -> Reattached {
        let holder = acquisition.holder.clone();
        let reattaching = self.begin_reattachment(&holder, executor_id);
        let result = self
            .operate_residency_rpc(
                orch,
                ResidencyOperation::Acquire {
                    request: Box::new(acquisition),
                },
                None,
            )
            .await;
        drop(reattaching);
        if matches!(
            result,
            ResidencyResult::Failed {
                kind: ResidencyFailureKind::DevSetupAdmissionRequired,
                ..
            }
        ) {
            return Reattached::DevSetupAdmissionRequired;
        }
        if !matches!(
            result,
            ResidencyResult::Failed {
                kind: ResidencyFailureKind::NotFound,
                ..
            }
        ) {
            return Reattached::Answered(Box::new(result));
        }
        tracing::info!(
            %holder,
            executor = %self.executor_name_for_text(executor_id),
            "the routed executor holds no environment for this owner; placing it through the queue"
        );
        self.forget_unheld_route(&holder, executor_id);
        let remaining = original.wait_horizon_unix_ms.saturating_sub(unix_time_ms());
        if remaining == 0 {
            return Reattached::Answered(Box::new(result));
        }
        tokio::time::sleep(Duration::from_millis(
            remaining.min(REATTACH_REFUSED_PACE_MS),
        ))
        .await;
        Reattached::RouteForgotten
    }

    async fn acquire_residency_attempt(
        &self,
        orch: &dyn ResidencyHost,
        original: &ResidencyAcquireRequest,
        prices: &HomePrices,
        retry: &mut Option<String>,
    ) -> ResidencyResult {
        let identity = (
            residency_queue_entry_id(&original.holder),
            RESIDENCY_ACQUIRE_ATTEMPT_ID.into(),
        );
        let (entry_id, mut entry_rx, placement, prepared) = loop {
            if let Some((entry_id, state, wake)) = self.queue.wake_by_identity(&identity) {
                // WHY: created before the state is read again, because a `Notified` hears every
                // later `notify_waiters` without being polled, so a change in between still wakes it.
                let notified = wake.notified();
                if self
                    .queue
                    .wake_by_identity(&identity)
                    .map(|(id, state, _)| (id, state))
                    != Some((entry_id.clone(), state.clone()))
                {
                    continue;
                }
                let remaining = original.wait_horizon_unix_ms.saturating_sub(unix_time_ms());
                if remaining == 0 {
                    return residency_core_failure(
                        ResidencyFailureKind::Admission,
                        format!(
                            "wait horizon elapsed while acquisition entry {entry_id} was {state:?}"
                        ),
                        Some(self.as_ref().wait_horizon_outcome(
                            &prices.placement(original),
                            &self.as_ref().recorded_declines(&entry_id),
                        )),
                    );
                }
                tokio::select! {
                    _ = notified => {},
                    _ = tokio::time::sleep(Duration::from_millis(remaining)) => {},
                }
                continue;
            }
            let mut acquisition = original.clone();
            let mut readmit_executor_id = None;
            match self.resolve_residency_acquire_route(&mut acquisition) {
                Ok(Some(selected)) => {
                    if self
                        .queue
                        .with_entry_by_identity(&identity, |_| ())
                        .is_some()
                    {
                        continue;
                    }
                    if let Some(detail) = self.unfenceable_service_home(
                        &acquisition.holder,
                        &selected.executor_id,
                        prices,
                    ) {
                        if let Err(failure) = self.evict_home(
                            &acquisition.holder,
                            &selected,
                            EvictionCause::CannotFence { detail },
                        ) {
                            return failure;
                        }
                        continue;
                    }
                    match self
                        .reattach_residency(
                            orch,
                            acquisition.clone(),
                            &selected.executor_id,
                            original,
                        )
                        .await
                    {
                        Reattached::Answered(result) => return *result,
                        Reattached::RouteForgotten => continue,
                        Reattached::DevSetupAdmissionRequired => {
                            readmit_executor_id = Some(selected.executor_id);
                        }
                    }
                }
                Ok(None) => {}
                Err(failure) => return failure,
            }
            if unix_time_ms() >= original.wait_horizon_unix_ms {
                return residency_core_failure(
                    ResidencyFailureKind::Admission,
                    "execution environment acquisition wait horizon elapsed",
                    Some(
                        self.as_ref()
                            .wait_horizon_outcome(&prices.placement(original), &[]),
                    ),
                );
            }
            let mut placement = prices.placement(&acquisition);
            if let Some(executor_id) = readmit_executor_id.as_ref() {
                placement.pinned_executor_id = Some(executor_id.clone());
            }
            let prepared = match self.prepare_execution(orch, &mut placement).await {
                Ok(prepared) => prepared,
                Err(outcome) => {
                    return residency_core_failure(
                        ResidencyFailureKind::Admission,
                        "prepare execution environment placement",
                        Some(outcome),
                    );
                }
            };
            if let Err(diagnostic) = cairn_fleet::preparation::require_colocated_population(
                &mut placement,
                &prepared.executor_config,
            ) {
                return residency_core_failure(ResidencyFailureKind::Admission, diagnostic, None);
            }
            let withdrawals = self.withdrawals_that_steer(&placement, &original.holder);
            placement.avoided_executor_ids.extend(withdrawals);
            placement.home_affinity = prices.home_affinity.clone();
            placement.scratch_sync = prices.scratch_sync.clone();
            let Ok((entry_id, entry_rx)) = self.queue.enqueue(
                queue::NewEntry {
                    request: placement.clone(),
                    admission_kind: CellAdmissionKind::Residency,
                    interactive: original.holder.is_interactive(),
                    execution_residency: None,
                    hosted_work: HostedWork::of_acquisition(
                        prices.hosted_work.as_ref(),
                        &placement,
                    ),
                    seat: cairn_fleet::seat::Seat::Ordinary,
                },
                unix_time_ms(),
            ) else {
                continue;
            };
            let mut acquisition = original.clone();
            let routed = self.resolve_residency_acquire_route(&mut acquisition);
            if !matches!(routed, Ok(None))
                && !matches!(&routed, Ok(Some(selected)) if Some(&selected.executor_id) == readmit_executor_id.as_ref())
            {
                self.queue
                    .take(&identity, queue::TerminalState::Cancelled, unix_time_ms());
                match routed {
                    Ok(Some(selected)) => {
                        match self
                            .reattach_residency(orch, acquisition, &selected.executor_id, original)
                            .await
                        {
                            Reattached::Answered(result) => return *result,
                            Reattached::RouteForgotten | Reattached::DevSetupAdmissionRequired => {
                                continue
                            }
                        }
                    }
                    Err(failure) => return failure,
                    Ok(None) => unreachable!(),
                }
            }
            break (entry_id, entry_rx, placement, prepared);
        };
        let mut entry_guard = EntryDropGuard {
            runtime: self,
            host: &FleetHooks(self),
            request_id: identity.0.clone(),
            attempt_id: identity.1.clone(),
            entry_id: entry_id.clone(),
            granted_to: None,
            cause: None,
            armed: true,
        };
        let plan: Option<Arc<ReservationPlan>> = None;
        let _joined =
            cairn_fleet::placement_dispatch::JoinedDispatcher::new(self, entry_id.clone());
        let mut deliveries = None;
        'offer: loop {
            // WHY: an entry reaches here only after returning to the queue, so a grant to an
            // earlier claim says nothing about the next; remembering it would Cancel a claim no
            // grant reached and leave its ticket standing.
            entry_guard.granted_to = None;
            let Placement {
                selected,
                mut decision,
                headroom,
                shared_charge_id,
                ..
            } = match self
                .await_assignment(
                    &entry_id,
                    &placement,
                    plan.as_ref(),
                    &prepared.placement_policy,
                    &mut deliveries,
                )
                .await
            {
                Ok(placed) => placed,
                Err(outcome) => {
                    return residency_core_failure(
                        ResidencyFailureKind::Admission,
                        "select execution environment executor",
                        Some(outcome),
                    );
                }
            };
            let mut shared_grant = self.hold_shared_grant(shared_charge_id);
            let mut acquisition = original.clone();
            let mut attempt_request = placement.clone();
            acquisition.repository =
                self.residency_acquisition_repository(&original.repository, selected.colocated);
            attempt_request.repository = acquisition.repository.clone();
            let needs_objects = matches!(
                acquisition.repository,
                RepositoryLocator::ManagedObjects { .. }
            );
            if needs_objects {
                if let PlacementOutcome::Selected(selection) = &mut decision.outcome {
                    selection.object_transfer = Some(ObjectTransferCoordinate {
                        repository: attempt_request.repository.identity(),
                        request_id: identity.0.clone(),
                        attempt_id: identity.1.clone(),
                        executor_id: selected.executor_id.clone(),
                        connection_generation: selected.generation,
                    });
                }
            }
            match self
                .offer_once(
                    &entry_id,
                    &attempt_request,
                    &selected,
                    &mut decision,
                    headroom,
                    shared_charge_id,
                )
                .await
            {
                OfferAnswer::Requeued => continue,
                OfferAnswer::Expired => {
                    return residency_core_failure(
                        ResidencyFailureKind::Admission,
                        "execution environment acquisition wait horizon elapsed",
                        Some(self.refuse_at_horizon(
                            &placement,
                            &prepared.placement_policy,
                            Some(&entry_id),
                            vec![self.as_ref().unanswered_offer_rejection(
                                &selected.executor_id,
                                &entry_id,
                                placement.wait_horizon_unix_ms,
                            )],
                        )),
                    );
                }
                OfferAnswer::Gone => {
                    withdraw_claim(&selected, &entry_id);
                    return residency_core_failure(
                        ResidencyFailureKind::Admission,
                        "execution environment acquisition left the queue",
                        Some(entry_rx.await.unwrap_or_else(|_| {
                            executor_unavailable("acquisition cancelled".into())
                        })),
                    );
                }
                OfferAnswer::Claimed => {}
            }
            let dispatch_error = {
                let connections = self.lock_connections();
                selected_link_dispatch_error(&connections, &selected, unix_time_ms())
            };
            if let Some(diagnostic) = dispatch_error {
                if matches!(
                    self.queue.state_of(&entry_id),
                    Some(queue::EntryState::Queued)
                ) {
                    continue;
                }
                return residency_core_failure(ResidencyFailureKind::Admission, diagnostic, None);
            }
            let route = ResidencyRoute {
                holder: acquisition.holder.clone(),
                repository: acquisition.repository.clone(),
                executor_id: selected.executor_id.clone(),
                pending: true,
            };
            let moved_off_drain = self
                .environment_evictions
                .lock()
                .unwrap()
                .get(&acquisition.holder.storage_key())
                .filter(|eviction| eviction.cause == EvictionCause::Drained)
                .map(|eviction| eviction.executor.clone());
            if let Some(from) = moved_off_drain {
                tracing::info!(
                    holder = %acquisition.holder,
                    %from,
                    to = %self.executor_name_for_text(&selected.executor_id),
                    "an idle execution environment left a drained machine and is acquired on another"
                );
            }
            let granted = match self.as_ref().dispatch_acquisition(
                orch,
                AcquisitionDispatch {
                    selected: &selected,
                    placement: &placement,
                    request: &attempt_request,
                    acquisition: &acquisition,
                    entry_id: &entry_id,
                    route,
                    config: &prepared.executor_config,
                    object_plane: &prepared.object_plane,
                    needs_objects,
                },
            ) {
                Ok(Some(granted)) => granted,
                Ok(None) => continue,
                Err(failure) => return *failure,
            };
            let granted_request = acquisition;
            shared_grant.delivered();
            entry_guard.granted_to = Some(selected.executor_id.clone());
            match self
                .as_ref()
                .settle_acquisition(
                    orch,
                    granted,
                    AcquisitionSettlement {
                        entry_id: &entry_id,
                        selected: &selected,
                        request: &attempt_request,
                        placement: &placement,
                        acquisition: &granted_request,
                        config: &prepared.executor_config,
                    },
                    &mut entry_rx,
                )
                .await
            {
                AcquisitionAnswer::Requeued => continue 'offer,
                AcquisitionAnswer::Failed(result) => return *result,
                AcquisitionAnswer::Settled {
                    result,
                    retry: next,
                } => {
                    self.queue
                        .take(&identity, queue::TerminalState::Completed, unix_time_ms());
                    entry_guard.disarm();
                    if let Some(next) =
                        next.filter(|_| unix_time_ms() < placement.wait_horizon_unix_ms)
                    {
                        *retry = Some(next);
                    }
                    return *result;
                }
            }
        }
    }

    async fn operate_residency_rpc(
        &self,
        orch: &dyn ResidencyHost,
        mut operation: ResidencyOperation,
        scratch_host: Option<&Orchestrator>,
    ) -> ResidencyResult {
        let mut admission_request = None;
        let (selected, executor_config, object_request, object_plane) = match &mut operation {
            ResidencyOperation::Acquire {
                request: acquisition,
            } => {
                let selected = match self.resolve_residency_acquire_route(acquisition) {
                    Ok(Some(selected)) => selected,
                    Ok(None) => {
                        return residency_core_failure(
                            ResidencyFailureKind::Unavailable,
                            "execution environment route disappeared before reattachment",
                            None,
                        );
                    }
                    Err(failure) => return failure,
                };
                let mut placement = residency_placement_request(acquisition);
                placement.resident_executor_id = Some(selected.executor_id.clone());
                admission_request = Some(placement.clone());
                let prepared = match self.prepare_execution(orch, &mut placement).await {
                    Ok(prepared) => prepared,
                    Err(outcome) => {
                        return residency_core_failure(
                            ResidencyFailureKind::Admission,
                            "prepare execution environment reattachment",
                            Some(outcome),
                        );
                    }
                };
                (
                    selected,
                    ResidencyRuntimeConfig::Install(prepared.executor_config),
                    None,
                    None,
                )
            }
            _ => {
                let Some(holder) = residency_operation_holder(&operation) else {
                    return residency_core_failure(
                        ResidencyFailureKind::InvalidDeclaration,
                        "this operation names no execution environment",
                        None,
                    );
                };
                let RoutedCell {
                    selected,
                    residency,
                    ..
                } = match self.resolve_residency_operation_route(holder) {
                    Ok(routed) => routed,
                    Err(refusal) => return refusal,
                };
                if let ResidencyOperation::RecoverService { fence, .. } = &operation {
                    if !selected.capabilities.service_recovery {
                        operation = ResidencyOperation::Renew {
                            fence: fence.clone(),
                        };
                    }
                }
                if let ResidencyOperation::StartProcess { process_key, .. } = &operation {
                    let mut request = residency_runtime_config_request(&residency);
                    request.request_id = format!("{}:start:{process_key}", request.request_id);
                    request.attempt_id = "start-process".into();
                    request.resident_executor_id = Some(selected.executor_id.clone());
                    let caller = super::leases::current_caller();
                    request.requesting_job_id = caller.clone();
                    if let Some(owner) = request.owner.as_mut() {
                        owner.job_id = caller;
                    }
                    admission_request = Some(request);
                }
                if let ResidencyOperation::StartProcess { process, .. } = &operation {
                    if let Some(refusal) = self
                        .resident_command_misfit(
                            orch.local_database(),
                            &selected,
                            &residency.repository.identity().project_id,
                            process.launch_command.as_deref(),
                        )
                        .await
                    {
                        return residency_core_failure(
                            ResidencyFailureKind::Admission,
                            refusal,
                            None,
                        );
                    }
                }
                let executor_config = if matches!(
                    operation,
                    ResidencyOperation::StartProcess { .. }
                        | ResidencyOperation::RefreshCheckout { .. }
                        | ResidencyOperation::MaterializeConflict { .. }
                ) {
                    let mut config_request = residency_runtime_config_request(&residency);
                    match self.prepare_execution(orch, &mut config_request).await {
                        Ok(prepared) => ResidencyRuntimeConfig::Install(prepared.executor_config),
                        Err(outcome) => {
                            return residency_core_failure(
                                ResidencyFailureKind::Admission,
                                "prepare execution environment operation",
                                Some(outcome),
                            );
                        }
                    }
                } else {
                    ResidencyRuntimeConfig::NotRequired
                };
                if !selected.colocated
                    || matches!(
                        residency.repository,
                        RepositoryLocator::ManagedObjects { .. }
                    )
                {
                    if let ResidencyOperation::RefreshCheckout {
                        fence, base_commit, ..
                    } = &operation
                    {
                        let request = residency_refresh_request(&residency, fence, base_commit);
                        (
                            selected,
                            executor_config,
                            Some(request),
                            Some(orch.object_plane()),
                        )
                    } else {
                        (selected, executor_config, None, None)
                    }
                } else {
                    (selected, executor_config, None, None)
                }
            }
        };
        if let (Some(host), ResidencyOperation::StartProcess { process, .. }) =
            (scratch_host, &mut operation)
        {
            if let Some(grant) = process.node_scratch.as_mut() {
                if let Err((_, diagnostic)) =
                    crate::node_scratch::prepare_grant(host, grant, selected.peer_protocol, false)
                        .await
                {
                    return residency_core_failure(
                        ResidencyFailureKind::InvalidState,
                        diagnostic,
                        None,
                    );
                }
            }
        }
        self.dispatch_prepared_residency(
            orch,
            PreparedResidencyDispatch {
                selected,
                executor_config,
                operation,
                admission_request,
                object_request,
                object_plane,
            },
        )
        .await
    }

    #[cfg(any(test, feature = "test-utils"))]
    fn stage_link_absent(&self, executor_id: &str, ago_ms: u64) {
        self.link_absence_since.lock().unwrap().insert(
            executor_id.to_string(),
            link_clock::stamp_awake_ms_ago(ago_ms),
        );
    }

    #[allow(clippy::result_large_err)]
    fn resolve_residency_acquire_route(
        &self,
        request: &mut ResidencyAcquireRequest,
    ) -> Result<Option<SelectedExecutor>, ResidencyResult> {
        if let Err(error) = self.ensure_residency_route_store_available() {
            return Err(residency_core_failure(
                ResidencyFailureKind::Persistence,
                format!("residency route authority is unavailable: {error}"),
                None,
            ));
        }
        let existing = {
            let known = self.residency_routes.lock().unwrap();
            known
                .values()
                .filter(|route| route.holder == request.holder)
                .cloned()
                .collect::<Vec<_>>()
        };
        if existing.is_empty() {
            return Ok(None);
        }
        // WHY: liveness uses the rule dispatch judges by; a presence test would keep a silent
        // connection's route while dispatch refused every batch on it.
        let now = unix_time_ms();
        let mut unanswered = Vec::new();
        let mut answering = Vec::new();
        for route in &existing {
            match self.route_answer(&route.executor_id, now) {
                RouteAnswer::Live => answering.push(route.clone()),
                RouteAnswer::Unanswered(quiet) => unanswered.push((route.clone(), quiet)),
            }
        }
        let mut live = {
            let connections = self.lock_connections();
            answering
                .into_iter()
                .filter_map(|route| {
                    connections
                        .get(&route.executor_id)
                        .map(|entry| (route.clone(), selected_executor(entry)))
                })
                .collect::<Vec<_>>()
        };
        if live.len() > 1 {
            return Err(residency_core_failure(
                ResidencyFailureKind::ConflictingDeclaration,
                "multiple executors report the same execution environment",
                None,
            ));
        }
        let Some((route, selected)) = live.pop() else {
            self.evict_lost_environment(&request.holder, &unanswered)?;
            return Ok(None);
        };
        if request.dev_home_actor.is_some() {
            let machine = self.executor_name_for_text(&selected.executor_id);
            if let Some(wanted) = request.explicit_executor_name.as_ref().filter(|wanted| {
                !cairn_common::executor_protocol::executor_names_match(wanted, &machine)
            }) {
                return Err(residency_core_failure(
                    ResidencyFailureKind::ConflictingDeclaration,
                    format!("the dev instance already resides on '{machine}', not '{wanted}'"),
                    None,
                ));
            }
            let placement = residency_placement_request(request);
            let connections = self.lock_connections();
            let refusal = connections.get(&selected.executor_id).map_or_else(
                || Some("the existing executor disconnected".into()),
                |entry| {
                    cairn_fleet::connection::candidate_rejection(
                        entry,
                        cairn_fleet::eligibility::PlacementScope::of(&placement),
                        now,
                    )
                    .map(|reason| reason.describe())
                },
            );
            if let Some(reason) = refusal {
                return Err(residency_core_failure(
                    ResidencyFailureKind::Admission,
                    format!("{machine}: {reason}"),
                    None,
                ));
            }
        }
        if route.repository.identity() != request.repository.identity() {
            return Err(residency_core_failure(
                ResidencyFailureKind::ConflictingDeclaration,
                "this owner's execution environment already holds another repository",
                None,
            ));
        }
        request.repository = route.repository.clone();
        let project_id = route.repository.identity().project_id;
        if let Some(reason) =
            self.home_preparation_rejection(&selected.executor_id, &route.repository, &project_id)
        {
            self.evict_home(
                &request.holder,
                &selected,
                EvictionCause::CannotPrepareProject {
                    project_id,
                    detail: reason.describe(),
                },
            )?;
            return Ok(None);
        }
        if self.drained_home_can_withdraw(&selected.executor_id, request) {
            self.evict_home(&request.holder, &selected, EvictionCause::Drained)?;
            return Ok(None);
        }
        self.forget_superseded_routes(&request.holder, &route.executor_id);
        Ok(Some(selected))
    }

    #[allow(clippy::result_large_err)]
    fn evict_lost_environment(
        &self,
        holder: &ResidencyHolder,
        lost: &[(ResidencyRoute, Unanswered)],
    ) -> Result<(), ResidencyResult> {
        if let Some((restoring, _)) = lost.iter().find(|(route, _)| {
            self.executor_link_restoration(&route.executor_id)
                == placement::LinkRestoration::Restoring
        }) {
            let diagnostic = format!(
                "the machine holding this execution environment ({}) is reconnecting",
                self.executor_name_for_text(&restoring.executor_id)
            );
            return Err(residency_core_failure(
                ResidencyFailureKind::Admission,
                diagnostic.clone(),
                Some(CellOutcome::Unavailable {
                    reason: CellUnavailableReason::ExecutorUnavailable,
                    diagnostic,
                }),
            ));
        }
        let now = unix_time_ms();
        let Some((deciding, quiet)) = lost
            .iter()
            .min_by_key(|(_, quiet)| now.saturating_sub(quiet.since_unix_ms))
        else {
            return Ok(());
        };
        let quiet_ms = now.saturating_sub(quiet.since_unix_ms);
        let lost_processes = self.resident_processes_held_for(holder, lost);
        if quiet_ms < ENVIRONMENT_LEASE_GRACE_MS {
            let machine = self.executor_name_for_text(&deciding.executor_id);
            let remaining =
                describe_quiet_ms((ENVIRONMENT_LEASE_GRACE_MS - quiet_ms).div_ceil(1_000) * 1_000);
            let state = match quiet.cause {
                UnansweredCause::Disconnected => format!(
                    "has not answered for {}; if it does not reconnect",
                    describe_quiet_ms(quiet_ms)
                ),
                UnansweredCause::Silent { .. } => format!(
                    "is connected but has not answered for {}; if it stays silent",
                    describe_quiet_ms(quiet_ms)
                ),
            };
            let cost = match lost_processes.as_slice() {
                [] => String::new(),
                processes => format!(
                    ", and {} running there would not survive",
                    processes.join(", ")
                ),
            };
            let diagnostic = format!(
                "the machine holding this execution environment ({machine}) {state}, this job's environment is rebuilt elsewhere in {remaining}{cost}"
            );
            return Err(residency_core_failure(
                ResidencyFailureKind::Admission,
                diagnostic.clone(),
                Some(CellOutcome::Unavailable {
                    reason: CellUnavailableReason::ExecutorUnavailable,
                    diagnostic,
                }),
            ));
        }
        let cause = match quiet.cause {
            UnansweredCause::Disconnected => EvictionCause::Disconnected {
                absent_ms: quiet_ms,
            },
            UnansweredCause::Silent { generation } => EvictionCause::Silent {
                silent_ms: quiet_ms,
                generation,
            },
        };
        let mut names = lost
            .iter()
            .map(|(route, _)| self.executor_name_for_text(&route.executor_id))
            .collect::<Vec<_>>();
        names.sort();
        names.dedup();
        let executor = names.join(", ");
        let fences = self.residency_fences_held_on_silent(holder, lost);
        if let Err(error) = self.update_residency_routes(|routes| {
            routes.retain(|_, route| route.holder != *holder);
        }) {
            return Err(residency_core_failure(
                ResidencyFailureKind::Persistence,
                format!("release the lost execution environment route: {error}"),
                None,
            ));
        }
        for (executor_id, generation, fence) in fences {
            self.release_residency_on(&executor_id, generation, fence);
        }
        for (route, quiet) in lost {
            let reason = match quiet.cause {
                UnansweredCause::Disconnected => format!(
                    "{}'s execution environment rebuilt elsewhere: disconnected {}",
                    describe_holder(holder),
                    describe_quiet_ms(now.saturating_sub(quiet.since_unix_ms))
                ),
                UnansweredCause::Silent { generation } => format!(
                    "{}'s execution environment rebuilt elsewhere: silent {} on generation {generation}",
                    describe_holder(holder),
                    describe_quiet_ms(now.saturating_sub(quiet.since_unix_ms))
                ),
            };
            self.record_remote_connection_transition(
                &route.executor_id,
                RemoteConnectionTransition {
                    occurred_at_unix_ms: now,
                    phase:
                        cairn_common::executor_protocol::RemoteConnectionPhase::EnvironmentEvicted,
                    generation: match quiet.cause {
                        UnansweredCause::Silent { generation } => Some(generation),
                        UnansweredCause::Disconnected => None,
                    },
                    reason: Some(reason),
                    remote_process_exit_status: None,
                    last_stderr: None,
                    memory_at_generation_end: None,
                },
            );
        }
        tracing::warn!(
            %holder,
            %executor,
            ?cause,
            "execution environment's machine stopped answering past the lease grace; rebuilding it through placement"
        );
        self.environment_evictions.lock().unwrap().insert(
            holder.storage_key(),
            EnvironmentEviction {
                executor,
                cause,
                lost_processes,
            },
        );
        Ok(())
    }

    async fn refresh_project_setup(
        &self,
        orch: &dyn ResidencyHost,
        acquisition: &ResidencyAcquireRequest,
    ) {
        let mut probe = residency_placement_request(acquisition);
        if !runs_project_setup(&probe.repository) {
            return;
        }
        if self.prepare_execution(orch, &mut probe).await.is_err() {
            self.known_project_requirements
                .lock()
                .unwrap()
                .remove(&probe.project_id);
        }
    }
}

pub trait ResidencyRoutesFleetExt {
    fn operate_residency(
        &self,
        orch: &dyn ResidencyHost,
        operation: ResidencyOperation,
    ) -> impl std::future::Future<Output = ResidencyResult> + Send;
    fn update_alternative(&self, home: &str, request: &CellRequest) -> Option<String>;
    fn home_unavailable_for_rejoin(
        &self,
        holder: &ResidencyHolder,
        job_id: &str,
    ) -> Option<(String, String)>;
}

impl ResidencyRoutesFleetExt for Fleet {
    async fn operate_residency(
        &self,
        orch: &dyn ResidencyHost,
        operation: ResidencyOperation,
    ) -> ResidencyResult {
        // WHY: boxed, because these futures are large and a caller awaiting this under
        // `block_on` overflowed its stack at terminal start.
        match operation {
            ResidencyOperation::Acquire { request } => {
                self.acquire_priced_home(orch, *request, HomePrices::default())
                    .await
            }
            operation => Box::pin(self.operate_residency_rpc(orch, operation, None)).await,
        }
    }

    fn update_alternative(&self, home: &str, request: &CellRequest) -> Option<String> {
        self.machine_other_than(home, request.clone())
    }

    fn home_unavailable_for_rejoin(
        &self,
        holder: &ResidencyHolder,
        job_id: &str,
    ) -> Option<(String, String)> {
        let executor_id = self.residency_route_executor(holder)?;
        let name = self.executor_name_for_text(&executor_id);
        if let RouteAnswer::Unanswered(unanswered) =
            self.route_answer(&executor_id, cairn_fleet::unix_time_ms())
        {
            let how = match unanswered.cause {
                UnansweredCause::Disconnected => "is not connected",
                UnansweredCause::Silent { .. } => "has stopped answering",
            };
            return Some((executor_id, format!("{name} {how}")));
        }
        let connections = self.lock_connections();
        let entry = connections.get(&executor_id)?;
        let refusal = if cairn_fleet::connection::entry_refuses(entry, true) {
            Some(cairn_fleet::connection::drain_rejection(entry))
        } else {
            cairn_fleet::connection::lease_rejection(
                entry,
                cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
                [Some(job_id), None],
            )
        };
        refusal.map(|reason| {
            (
                executor_id.clone(),
                format!("{name}: {}", reason.describe()),
            )
        })
    }
}

use cairn_fleet::execution_lifetime::residency_queue_entry_id;

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn residency_placement_request_for_test(request: &ResidencyAcquireRequest) -> CellRequest {
    residency_placement_request(request)
}

use cairn_fleet::execution_lifetime::residency_core_failure;
use cairn_fleet::residency_store::{
    residency_operation_holder, residency_placement_request, residency_refresh_request,
};

fn residency_offer_repository(
    repository: &RepositoryLocator,
    colocated: bool,
) -> RepositoryLocator {
    if colocated || matches!(repository, RepositoryLocator::ScratchOnly { .. }) {
        return repository.clone();
    }
    let identity = repository.identity();
    RepositoryLocator::ManagedObjects {
        project_id: identity.project_id,
        repository_id: identity.repository_id,
        object_format: identity.object_format,
    }
}

#[cfg(test)]
#[test]
fn residency_offer_preserves_managed_custody_on_colocated_executor() {
    let local = RepositoryLocator::ColocatedPath {
        project_id: "project".into(),
        repository_id: "repository".into(),
        absolute_path: "/workspace".into(),
    };
    let managed = residency_offer_repository(&local, false);
    assert!(matches!(managed, RepositoryLocator::ManagedObjects { .. }));
    assert_eq!(residency_offer_repository(&managed, true), managed);
    assert_eq!(residency_offer_repository(&local, true), local);
}

#[cfg(test)]
#[test]
fn colocated_acquisition_keeps_the_submitted_path_the_placement_rewrote() {
    let original = cairn_fleet::testing::fleet_residency_request(ResidencyHolder::Job {
        job_id: "job".into(),
    });
    let placement = residency_placement_request(&original);
    assert!(matches!(
        placement.repository,
        RepositoryLocator::ManagedObjects { .. }
    ));
    let fleet = crate::fleet::open_test_fleet();
    let acquired = fleet.residency_acquisition_repository(&original.repository, true);
    assert_eq!(acquired, original.repository);
    assert!(matches!(acquired, RepositoryLocator::ColocatedPath { .. }));
    let remote = fleet.residency_acquisition_repository(&original.repository, false);
    assert_eq!(remote, placement.repository);
    assert_eq!(
        fleet.residency_acquisition_repository(&placement.repository, true),
        placement.repository
    );
}

#[cfg(test)]
#[test]
fn contained_colocated_executor_acquires_managed_custody() {
    let original = cairn_fleet::testing::fleet_residency_request(ResidencyHolder::Job {
        job_id: "job".into(),
    });
    let fleet = crate::fleet::open_test_fleet();
    fleet.require_colocated_managed_custody();
    assert_eq!(
        fleet.residency_acquisition_repository(&original.repository, true),
        residency_placement_request(&original).repository
    );
}
