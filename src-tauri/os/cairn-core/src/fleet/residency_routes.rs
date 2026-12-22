#[cfg(test)]
use super::link_clock;
use super::{
    assignments, executor_unavailable, queue, runs_project_setup, selected_executor,
    selected_link_dispatch_error, withdraw_claim, Arc, CellAdmissionKind, CellOutcome, CellRequest,
    CellUnavailableReason, Duration, EntryDropGuard, Fleet, ObjectTransferCoordinate, OfferAnswer,
    PathBuf, Placement, PlacementOutcome, RemoteConnectionTransition, RepositoryLocator,
    ReservationPlan, ResidencyAcquireRequest, ResidencyFailureKind, ResidencyHolder,
    ResidencyOperation, ResidencyResult, ResidencyRuntimeConfig, SelectedExecutor,
    RESIDENCY_ACQUIRE_ATTEMPT_ID,
};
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

/// How long an acquisition whose reattachment found no environment waits
/// before resolving its route again, so a snapshot still reporting a cell the
/// executor is releasing cannot spin it.
pub(super) const REATTACH_REFUSED_PACE_MS: u64 = 250;

/// What [`Fleet::reattach_residency`] leaves the acquisition to do.
pub(super) enum Reattached {
    /// The executor's answer, which is the acquisition's.
    Answered(Box<ResidencyResult>),
    /// The route named an environment its executor no longer holds and is
    /// gone; place the acquisition again.
    RouteForgotten,
    DevSetupAdmissionRequired,
}

use cairn_fleet::residency_store::HomePrices;

/// A final acquisition result, with what the machines before it answered. A
/// refusal keeps its kind and outcome, so it classifies as it would have alone.
/// A success needs no account: the batch's result names the machine it ran
/// on, and the refusals before it stay in the log and the placement record.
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

impl Fleet {
    pub(crate) fn with_residency_route_path(path: PathBuf) -> Self {
        Self {
            runtime: Arc::new(cairn_fleet::runtime::FleetRuntime::with_residency_route_path(path)),
            host_runtime: tokio::runtime::Handle::try_current().ok(),
            ..Self::default()
        }
    }
}

impl Fleet {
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

    pub async fn release_workspace_residencies(
        &self,
        orch: &crate::orchestrator::Orchestrator,
        executor_id: &str,
        generation: u64,
    ) -> bool {
        use cairn_common::executor_protocol::ResidencyFence;

        let (selected, fences) = {
            let connections = self.lock_connections();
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
                orch.residency_ports().as_ref(),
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

    pub async fn operate_residency(
        &self,
        orch: &dyn ResidencyHost,
        operation: ResidencyOperation,
    ) -> ResidencyResult {
        // Boxed: both futures are large (placement, preparation, and route
        // resolution all live inside them), and a caller that awaits this
        // under `block_on` would otherwise carry their whole state on its
        // stack, which deep callers such as terminal start overflowed.
        match operation {
            ResidencyOperation::Acquire { request } => {
                self.acquire_priced_home(orch, *request, HomePrices::default())
                    .await
            }
            operation => Box::pin(self.operate_residency_rpc(orch, operation)).await,
        }
    }

    /// Acquire an environment whose fresh home is priced by `prices`. Boxed for
    /// the same reason as [`Self::operate_residency`].
    pub(crate) async fn acquire_priced_home(
        &self,
        orch: &dyn ResidencyHost,
        request: ResidencyAcquireRequest,
        prices: HomePrices,
    ) -> ResidencyResult {
        Box::pin(self.acquire_residency(orch, request, prices)).await
    }

    /// Acquire an environment, treating a machine that refuses to provision it
    /// as one more claim rather than the end of the call: the machine is
    /// withdrawn, and the same acquisition goes to the next machine inside the
    /// same wait horizon. Only when none remains is the caller refused, and then
    /// the refusal names every machine that answered.
    pub(super) async fn acquire_residency(
        &self,
        orch: &dyn ResidencyHost,
        original: ResidencyAcquireRequest,
        prices: HomePrices,
    ) -> ResidencyResult {
        // Route resolution below may evict the existing home on what the
        // project's setup needs, so the setup it judges by must be the current
        // canonical one, not whatever the last preparation cached.
        //
        // Boxed: preparation's future is large, and inlining it into this
        // already-deep acquisition future overflowed the stack of a terminal
        // acquisition.
        Box::pin(self.refresh_project_setup(orch, &original)).await;
        let mut refused = Vec::new();
        loop {
            let mut retry = None;
            // Boxed for the same reason: this future holds placement, preparation
            // and route resolution across its awaits.
            let result =
                Box::pin(self.acquire_residency_attempt(orch, &original, &prices, &mut retry))
                    .await;
            match retry {
                Some(diagnostic) => refused.push(diagnostic),
                None => return naming_earlier_refusals(result, &refused),
            }
        }
    }

    /// Reattach an owner to the environment its route says `executor_id`
    /// holds: an acquisition sent with no queue grant, which the executor
    /// answers only by converging on a residency it still has.
    ///
    /// The route can outlive the environment. An executor that reclaimed or
    /// released the residency (a lapsed heartbeat, a release still finishing
    /// that a snapshot reported mid-way) answers `NotFound`, and asking it
    /// again would get the same answer forever: the service supervisor's
    /// restarts were refused this way until the service was marked failed
    /// (cairn/6528). So that route is forgotten and the caller places the same
    /// acquisition through the queue, the one path that can build a fresh
    /// environment. Retrying is paced, because a snapshot taken before the
    /// release finished can report the cell again and restore the route, and
    /// bounded by the acquisition's wait horizon.
    pub(super) async fn reattach_residency(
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

    /// One claim on one machine. `retry` is set, with the refusal's sentence,
    /// when the machine granted this attempt refused and another may take it.
    pub(super) async fn acquire_residency_attempt(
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
        // Duplicate refusal is a signal to converge, not a failed acquisition.
        // Always inspect the live identity before consulting route authority:
        // the winner may already have published its still-pending route.
        let (entry_id, mut entry_rx, placement, prepared) = loop {
            if let Some((entry_id, state, wake)) = self.queue.wake_by_identity(&identity) {
                // Registered before the state is read again, so a change in
                // between is not missed.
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
                        Some(self.runtime.wait_horizon_outcome(
                            &prices.placement(original),
                            &self.runtime.recorded_declines(&entry_id),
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
                    // A winner may have entered between the first check and
                    // route resolution. Do not dispatch into its pending route.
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
                        self.runtime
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
            // A machine that just refused to provision this owner's environment
            // would refuse it again, and an idle one claims every fresh
            // acquisition first. Placement looks past it until it lapses.
            let withdrawals = self.withdrawals_that_steer(&placement, &original.holder);
            placement.avoided_executor_ids.extend(withdrawals);
            placement.home_affinity = prices.home_affinity.clone();
            placement.scratch_sync = prices.scratch_sync.clone();
            let Ok((entry_id, entry_rx)) = self.queue.enqueue(
                queue::NewEntry {
                    request: placement.clone(),
                    admission_kind: CellAdmissionKind::Residency,
                    interactive: original.holder.is_interactive(),
                    // An acquisition is what provisions the environment, so
                    // it never names one to run inside.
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
            // Preparing can yield for long enough for a winner to acquire and
            // leave the queue. Recheck authority under our new identity hold.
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
            runtime: &self.runtime,
            host: self,
            request_id: identity.0.clone(),
            attempt_id: identity.1.clone(),
            entry_id: entry_id.clone(),
            granted_to: None,
            cause: None,
            armed: true,
        };
        let plan: Option<Arc<ReservationPlan>> = None;
        let _joined = assignments::JoinedDispatcher {
            pool: self.clone(),
            entry_id: entry_id.clone(),
        };
        let mut deliveries = None;
        'offer: loop {
            // An entry comes back here only when it has returned to the queue,
            // so whatever claim follows is a new one. A grant delivered to an
            // earlier claim -- even by the same machine, reconnected -- says
            // nothing about it, and remembering it would make the guard Cancel
            // a claim no grant reached, leaving that claim's ticket standing.
            // A held claim rebound across a link gap never passes through here,
            // so it keeps its grant.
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
            // An acquisition is what provisions the environment, so it never
            // names one to run inside.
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
                            vec![self.runtime.unanswered_offer_rejection(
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
                // A machine declaration may already have made this claim
                // offerable. A link gap alone never does.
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
            let granted = match self.runtime.dispatch_acquisition(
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
                .runtime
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

    pub(super) async fn operate_residency_rpc(
        &self,
        orch: &dyn ResidencyHost,
        mut operation: ResidencyOperation,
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
                    // A start is the work of the caller that asked for it, not of
                    // whoever holds the residency it starts in: a shared project
                    // residency names its first acquirer. A machine lease judges
                    // it by this, and a start no caller named is no one's work.
                    let caller = super::leases::current_caller();
                    request.requesting_job_id = caller.clone();
                    if let Some(owner) = request.owner.as_mut() {
                        owner.job_id = caller;
                    }
                    admission_request = Some(request);
                }
                // Judged before anything is prepared: a refusal costs nothing.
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

    /// Stage a machine absent for `ago_ms` of awake time.
    #[cfg(test)]
    pub(crate) fn stage_link_absent(&self, executor_id: &str, ago_ms: u64) {
        self.link_absence_since.lock().unwrap().insert(
            executor_id.to_string(),
            link_clock::stamp_awake_ms_ago(ago_ms),
        );
    }

    /// Where an acquisition for an owner that already has an environment must
    /// go, or `None` when it is free to be placed.
    ///
    /// A route is a **lease against a live executor session**, not a permanent
    /// binding. The cell it names lives inside that session, so a session that
    /// ended took the environment with it and the route that survives names
    /// nothing. Reading such a route as authority anyway is what stranded jobs
    /// indefinitely (CAIRN-4332): every batch resolved the dead binding and was
    /// refused structurally, while nothing ever removed the route, because route
    /// reconciliation rewrites an executor's routes from that executor's own
    /// snapshots and a disconnected executor sends none. The refusal was
    /// therefore permanent, on a fleet with live machines that could have
    /// rebuilt the environment in seconds.
    ///
    /// So a route with no live session behind it is evicted here and the
    /// acquisition falls through to ordinary placement, which materializes the
    /// environment again at the state the durable side holds. The one exception
    /// is a link the runner is actively restoring: that environment is not gone,
    /// it is seconds away, so the failure is capacity-shaped and the caller
    /// waits for it rather than moving.
    #[allow(clippy::result_large_err)]
    pub(super) fn resolve_residency_acquire_route(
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
        // A route counts as live by the same rule dispatch will judge it by. A
        // connection still in the table that has stopped answering would pass a
        // presence test here and then fail dispatch for staleness, refusing every
        // batch while nothing ever evicted it (cairn/4931).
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
        // Two machines both claiming to hold one owner's environment right now is
        // a contradiction only they can resolve, and picking one would be picking
        // which live cell to orphan.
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
        // The route carries the coordinate the executor actually holds, which is
        // where an acquirer's own repository locator can legitimately differ
        // (a colocated path resolved differently, say). The identity above is
        // what makes them the same environment; this is the address.
        request.repository = route.repository.clone();
        // A home on a machine that cannot prepare its project fails every batch
        // pinned there before it runs, so it is not worth keeping: rebuild it
        // where the project can be prepared. Uncommitted state is lost, which
        // the eviction notice says, and is the lesser loss than a job that can
        // run nothing at all.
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
        // Release waits behind a bound batch's operation lock. A live process
        // cannot survive release, so only processes bind a drained home.
        if self.drained_home_can_withdraw(&selected.executor_id, request) {
            self.evict_home(&request.holder, &selected, EvictionCause::Drained)?;
            return Ok(None);
        }
        // One live session answers for this environment, so a route left over
        // from a session that ended is stale by construction. Dropping it now
        // keeps a later reconnection from resurrecting an ambiguity that no
        // acquisition could resolve.
        self.forget_superseded_routes(&request.holder, &route.executor_id);
        Ok(Some(selected))
    }

    /// Where a batch whose home `home` cannot run it until that machine's
    /// executor updates runs instead: a machine that would take `request`
    /// pinned to it, by THE eligibility relation placement uses, the colocated
    /// machine first and then by id. `None` when no other connected machine
    /// can, and the batch keeps its warm home and waits for the update.
    ///
    /// The answer is a pin, as for a home that cannot hold the batch's memory:
    /// the batch's request is not mobile, so without one it could only wait on
    /// the colocated machine, which may be the outdated home itself.
    pub fn update_alternative(&self, home: &str, request: &CellRequest) -> Option<String> {
        self.machine_other_than(home, request.clone())
    }

    /// Answer for an environment whose every route names an executor that is not
    /// answering, and leave the route authority in the state that answer implies.
    ///
    /// Disconnected and silent are one case measured from one instant: when the
    /// machine last answered. A machine that stays attached while saying nothing
    /// cannot serve a batch any better than one that left, and a half-open
    /// remote socket can stay attached indefinitely, so presence earns no more
    /// grace than absence does.
    ///
    /// Absence from the connection map is not death. A transport that dropped
    /// leaves the executor process running and its cells intact, so treating the
    /// first missed connection as proof the environment is gone would turn every
    /// network blip into lost uncommitted files, packages, and resident
    /// processes. What separates the two is time: a link that flapped comes back,
    /// and a machine that left does not. So the environment is held for a grace
    /// period during which the failure is capacity-shaped and the caller waits,
    /// and only a machine still unreachable at the end of it is treated as gone.
    ///
    /// Evicting the routes is what makes the next step placement rather than
    /// refusal, and it is done before anything is placed so the two cannot
    /// disagree about how many environments this owner has.
    #[allow(clippy::result_large_err)]
    pub(super) fn evict_lost_environment(
        &self,
        holder: &ResidencyHolder,
        lost: &[(ResidencyRoute, Unanswered)],
    ) -> Result<(), ResidencyResult> {
        if let Some((restoring, _)) = lost.iter().find(|(route, _)| {
            self.executor_link_restoration(&route.executor_id)
                == placement::LinkRestoration::Restoring
        }) {
            // Not lost, just away: the supervisor says it is bringing this link
            // back, and rebuilding the environment somewhere else would abandon a
            // cell that is about to answer again. Carrying the placement evidence
            // is what makes this a wait rather than a refusal.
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
        // The most recently heard machine decides: while any of this owner's
        // routes still has a machine that might answer, the environment is not
        // yet gone.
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
            // Rounded up: a deadline stated a second early is one the caller
            // can watch pass with nothing happening.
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
        // Named in a stable order, because this reaches an agent as prose and
        // the map these came from has no order of its own.
        let mut names = lost
            .iter()
            .map(|(route, _)| self.executor_name_for_text(&route.executor_id))
            .collect::<Vec<_>>();
        names.sort();
        names.dedup();
        let executor = names.join(", ");
        // A silent machine still holds the cell, and may start answering again
        // before the rebuild has reported in. Telling it now to let go keeps it
        // from re-recording this owner's environment beside the new one.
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

    /// Resolve the project's setup from canonical configuration now, updating
    /// the cached requirements and forgetting refusals recorded under a setup
    /// it no longer runs. If it cannot be resolved, the cache is dropped, so
    /// no home is evicted on a setup this runner cannot confirm.
    pub(super) async fn refresh_project_setup(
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

    /// Why the machine `holder`'s recorded route names cannot take a rejoin
    /// now, as `(executor id, sentence)`: its link dropped or went silent, it
    /// refuses resident work (a full drain), or a whole-machine lease keeps
    /// `job_id` off it. `None` when it can, or when nothing is routed.
    ///
    /// Read before a run batch acquires its home. Acquisition waits out a
    /// dropped link's grace, is refused by a lease, and evicts a drained home,
    /// none of which work pinned there only for warmth should meet: it runs
    /// elsewhere instead and leaves the route as it is (tenet 1395).
    pub fn home_unavailable_for_rejoin(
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

#[cfg(test)]
pub(crate) fn residency_placement_request_for_test(
    request: &ResidencyAcquireRequest,
) -> CellRequest {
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
    let original = super::testing::fleet_residency_request(ResidencyHolder::Job {
        job_id: "job".into(),
    });
    let placement = residency_placement_request(&original);
    assert!(matches!(
        placement.repository,
        RepositoryLocator::ManagedObjects { .. }
    ));
    let fleet = Fleet::default();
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
    let original = super::testing::fleet_residency_request(ResidencyHolder::Job {
        job_id: "job".into(),
    });
    let fleet = Fleet::default();
    fleet.require_colocated_managed_custody();
    assert_eq!(
        fleet.residency_acquisition_repository(&original.repository, true),
        residency_placement_request(&original).repository
    );
}
