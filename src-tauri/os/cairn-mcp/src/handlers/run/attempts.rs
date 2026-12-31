use super::capture;
use super::placement::{
    acquire_home_reporting, home_wait_sentence, resolve_home_executor, BatchPlacement,
    CapacityWait, HOME_WAIT_POLL,
};
use cairn_common::executor_protocol::{CellOutcome, PinBasis};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::runs::batches::records::BatchResidence;
use cairn_core::internal::runs::batches::residence::{
    outdated_home_note, ran_on_line, ran_on_platform, unavailable_home_note, CannotPlace, UpdateGap,
};
use cairn_core::internal::runs::batches::settlement::PlacementNotes;
use cairn_core::internal::runs::batches::types::ResolvedRunBatch;
use cairn_core::internal::runs::batches::{occupancy, BatchControl, PlacedOn};

pub(super) enum PlacedBatch {
    Cell(Box<CellOutcome>, BatchResidence, Box<PlacementNotes>),
    Refused(String),
    NoEnvironment(String),
    NoRoom(String),
}

pub(super) struct BatchAttempts {
    pub(super) placed: PlacedBatch,
    pub(super) grant_without_result: Option<cairn_fleet::execution_lifetime::GrantWithoutResult>,
}

pub(super) async fn place_and_run_batch(
    orch: &Orchestrator,
    placement: BatchPlacement,
    batch: ResolvedRunBatch,
    control: std::sync::Arc<BatchControl>,
) -> BatchAttempts {
    let mut grant_without_result = None;
    let placed =
        place_and_run_attempts(orch, placement, batch, &control, &mut grant_without_result).await;
    BatchAttempts {
        placed,
        grant_without_result,
    }
}

async fn place_and_run_attempts(
    orch: &Orchestrator,
    mut placement: BatchPlacement,
    batch: ResolvedRunBatch,
    control: &std::sync::Arc<BatchControl>,
    grant_without_result: &mut Option<cairn_fleet::execution_lifetime::GrantWithoutResult>,
) -> PlacedBatch {
    let cancelled = &control.stop_placement;
    let request_id = placement.template.request_id.clone();
    let cancelled_batch = |residence| {
        PlacedBatch::Cell(
            Box::new(CellOutcome::Cancelled {
                request_id: request_id.clone(),
                attempt_id: String::new(),
            }),
            residence,
            Box::default(),
        )
    };
    if cancelled.is_stopped() {
        return cancelled_batch(placement.residence);
    }
    let mut provisioning = CapacityWait::new(None);
    let mut waiting_for_room: Option<CapacityWait> = None;
    let mut wait_horizon = None;
    let mut home_ceiling: Option<CannotPlace> = None;
    let mut last_release: Option<(Option<String>, CannotPlace)> = None;
    let mut pending_unpin: Option<(String, &'static str)> = None;
    let mut superseded_fence: Option<cairn_common::executor_protocol::ResidencyFence> = None;
    let mut hermetic = None;
    let tenancy = match placement.environment.as_ref().map(|env| env.job_id.clone()) {
        None => None,
        Some(job_id) => loop {
            match occupancy::claim(
                &job_id,
                &request_id,
                &control.handle(),
                placement.commit_present,
            ) {
                occupancy::HomeClaim::Tenant(tenancy) => {
                    let refresh_orch = orch.clone();
                    let refresh_job = job_id.clone();
                    break Some(tenancy.refresh_on_release(move || {
                        cairn_core::internal::orchestrator::base_advance::refresh_vacated_job_terminals(
                            refresh_orch,
                            refresh_job,
                        );
                    }));
                }
                occupancy::HomeClaim::Elsewhere(occupant) => {
                    log::info!(
                        "run batch {request_id} has no commit_msg and its job's home is running {}; it runs on a cell of its own",
                        occupant.request_id
                    );
                    let home_machine = occupant.executor_id.clone().or_else(|| {
                        orch.fleet
                            .predicted_job_home(
                                &cairn_common::executor_protocol::ResidencyHolder::Job {
                                    job_id: job_id.clone(),
                                },
                            )
                            .map(|home| home.executor_id)
                    });
                    let home_name = home_machine
                        .as_deref()
                        .map(|id| orch.fleet.executor_name_for_text(id));
                    hermetic =
                        Some(placement.go_hermetic(&occupant, home_machine, home_name.as_deref()));
                    control.leave_home();
                    break None;
                }
                occupancy::HomeClaim::Wait(occupant) => {
                    let machine = occupant
                        .executor_id
                        .as_deref()
                        .map(|id| orch.fleet.executor_name_for_text(id));
                    let waiting = home_wait_sentence(&occupant, machine.as_deref());
                    if control.unplaced().as_deref() != Some(waiting.as_str()) {
                        log::info!("run batch {request_id} carries a commit_msg and is {waiting}");
                    }
                    control.set_waiting(waiting).await;
                    if cancelled
                        .until(occupancy::vacancy(&job_id, &request_id, HOME_WAIT_POLL))
                        .await
                        .is_none()
                    {
                        return cancelled_batch(placement.residence);
                    }
                }
            }
        },
    };
    let hermetic_home = placement.hermetic_pin.clone();
    loop {
        if cancelled.is_stopped() {
            return cancelled_batch(placement.residence);
        }
        let unavailable_home = match cancelled.until(placement.unavailable_home(orch)).await {
            Some(unavailable) => unavailable,
            None => return cancelled_batch(placement.residence),
        };
        if let Some((home_id, sentence)) = unavailable_home.as_ref() {
            log::info!(
                "run batch {request_id} does not rejoin its job's home: {sentence}; it waits to run on a fitting peer"
            );
            pending_unpin = Some((home_id.clone(), "unavailable"));
        } else if placement.environment.is_some() {
            control
                .set_waiting("acquiring the job's execution environment".to_string())
                .await;
        }
        let fence = match placement
            .environment
            .as_ref()
            .filter(|_| unavailable_home.is_none())
        {
            None => None,
            Some(environment) => match cancelled
                .until(async {
                    tokio::select! {
                        acquired = acquire_home_reporting(
                            orch,
                            control,
                            &request_id,
                            &environment.job_id,
                            placement.capacity_wait_budget,
                            cairn_core::internal::fleet::residency::acquire_job_residency(
                                orch,
                                &environment.db,
                                &environment.job_id,
                                &environment.base_commit,
                                placement.ceiling_horizon_unix_ms,
                                placement.template.waiting_since_unix_ms,
                                placement.home_selector.as_ref(),
                                placement.template.explicit_executor_name.as_deref(),
                                placement.template.scratch_sync.clone(),
                                placement.template.fenced_spawn,
                                placement.hosted_work.clone(),
                            ),
                        ) => Some(acquired),
                        () = placement.alternative_appears(orch) => None,
                    }
                })
                .await
            {
                Some(None) => {
                    log::info!(
                        "run batch {request_id} stops waiting on its job's unavailable home: another machine can run it now"
                    );
                    continue;
                }
                Some(Some(Ok(fence))) => Some(fence),
                Some(Some(Err(refusal))) if refusal.verdict.is_capacity() => {
                    control
                        .set_waiting(format!("waiting for room: {}", refusal.diagnostic))
                        .await;
                    let wait = waiting_for_room.as_mut().unwrap_or(&mut provisioning);
                    match cancelled
                        .until(wait.hold(&control.handle(), &refusal.diagnostic))
                        .await
                    {
                        Some(Ok(())) => continue,
                        Some(Err(spent)) => return PlacedBatch::NoRoom(spent),
                        None => return cancelled_batch(placement.residence),
                    }
                }
                Some(Some(Err(refusal))) => return PlacedBatch::NoEnvironment(refusal.diagnostic),
                None => return cancelled_batch(placement.residence),
            },
        };
        if waiting_for_room.is_none() {
            let (wait, horizon) = placement.begin_waiting_for_room();
            waiting_for_room = Some(wait);
            wait_horizon = horizon;
        }
        let home = resolve_home_executor(orch, fence.as_ref());
        if let (Some(tenancy), Some(home)) = (tenancy.as_ref(), home.as_ref()) {
            tenancy.located(&home.executor_id);
        }
        let home_id = home
            .as_ref()
            .map(|home| home.executor_id.clone())
            .or_else(|| hermetic_home.clone());
        let about_home = home_ceiling.clone().or_else(|| {
            last_release
                .as_ref()
                .filter(|(from, release)| {
                    released_away_from_home(from.as_deref(), release, home_id.as_deref())
                })
                .map(|(_, release)| release.clone())
        });
        let (residence, gap, basis) = if unavailable_home.is_some() {
            (BatchResidence::Detached, None, PinBasis::Warmth)
        } else {
            match cancelled
                .until(placement.residence_for(orch, home.as_ref(), about_home.as_ref()))
                .await
            {
                Some(Ok(decided)) => decided,
                Some(Err(refusal)) => return PlacedBatch::Refused(refusal),
                None => return cancelled_batch(placement.residence),
            }
        };
        let release = last_release
            .as_ref()
            .map(|(_, release)| release.clone())
            .or_else(|| home_ceiling.clone());
        let drained_home = match residence {
            BatchResidence::Home if !matches!(basis, PinBasis::Warmth) => fence
                .as_ref()
                .and_then(|fence| orch.fleet.drained_home_holding(&fence.holder))
                .map(|home| home.sentence()),
            BatchResidence::Home | BatchResidence::Detached => None,
        };
        if let Some(UpdateGap::Waits(outdated)) = &gap {
            control
                .set_waiting(format!("waiting for the job's residency: {outdated}"))
                .await;
            let wait = waiting_for_room
                .as_mut()
                .expect("the batch began waiting for room once its home was acquired");
            match cancelled
                .until(wait.hold(&control.handle(), outdated))
                .await
            {
                Some(Ok(())) => continue,
                Some(Err(spent)) => return PlacedBatch::NoRoom(spent),
                None => return cancelled_batch(residence),
            }
        }
        let detached_by_release = release
            .as_ref()
            .filter(|_| residence == BatchResidence::Detached);
        let home_executor_id = home_id
            .as_deref()
            .or(unavailable_home.as_ref().map(|(id, _)| id.as_str()));
        let excluded_home = if detached_by_release.is_some() || unavailable_home.is_some() {
            home_executor_id.or(pending_unpin.as_ref().map(|(id, _)| id.as_str()))
        } else {
            None
        };
        let mut request = placement.attempt_with_home_exclusion(
            home.as_ref(),
            fence.is_some(),
            residence,
            basis,
            excluded_home,
        );
        if let Some(by) = control.begin_attempt(&request.attempt_id) {
            control.set_cancelled_by(&by);
            control.stop(orch);
            return cancelled_batch(residence);
        }
        let detached_for_update = match &gap {
            Some(UpdateGap::LeavesFor {
                executor_id,
                detail,
            }) if detached_by_release.is_none() => {
                request.pinned_executor_id = Some(executor_id.clone());
                request.pin_basis = Some(PinBasis::Warmth);
                Some((
                    orch.fleet.executor_name_for_text(executor_id),
                    detail.clone(),
                ))
            }
            _ => None,
        };
        let home_name = home_executor_id
            .filter(|_| hermetic_home.is_none() || excluded_home.is_some())
            .map(|id| orch.fleet.executor_name_for_text(id));
        let mut attempt = batch.clone();
        attempt.execution_residency = match residence {
            BatchResidence::Home => fence,
            BatchResidence::Detached => None,
        };
        let sent_fence = attempt.execution_residency.clone();
        request.resident_executor_id = sent_fence
            .as_ref()
            .and_then(|_| home.as_ref().map(|home| home.executor_id.clone()));
        let bound = request.pinned_executor_id.clone().or_else(|| {
            (residence == BatchResidence::Home)
                .then(|| home.as_ref().map(|home| home.executor_id.clone()))
                .flatten()
        });
        use crate::benchmark_containment as policy;
        if policy::configured() == policy::Mode::Project
            && (!request.fenced_spawn
                || residence != BatchResidence::Home
                || !policy::executor_id().is_some_and(|id| {
                    request.pinned_executor_id.as_deref() == Some(id.as_str())
                        && request.resident_executor_id.as_deref() == Some(id.as_str())
                }))
        {
            return PlacedBatch::Refused(policy::REFUSAL.to_string());
        }
        if let Some(executor_id) = bound {
            control.set_placed_on(PlacedOn {
                name: orch.fleet.executor_name_for_text(&executor_id),
                executor_id,
            });
        }
        if let Err(error) = control.persist_recorded_settlement(&orch.fleet).await {
            return PlacedBatch::Refused(error);
        }
        control.ledger.pinned(
            request.pinned_executor_id.as_deref(),
            request.pin_basis.as_ref(),
        );
        let attempt_pin = request.pinned_executor_id.clone();
        let capture_attempt = request.attempt_id.clone();
        let has_excluded_home = excluded_home.is_some();
        let home_return = excluded_home
            .filter(|_| home_ceiling.is_none() && grant_without_result.is_none())
            .map(|home| orch.fleet.watch_home_return(&request, home));
        let executed = cairn_core::internal::fleet::submit_run_batch(
            &orch.fleet,
            orch,
            request,
            attempt,
            cancelled,
            Some(&control.fleet_grant_binding(orch)),
            wait_horizon,
        )
        .await;
        if let Some(diagnostic) = executed.grant_binding_retry.as_deref() {
            control
                .set_waiting(format!("waiting to bind at grant: {diagnostic}"))
                .await;
            #[cfg(any(test, feature = "test-utils"))]
            if control.pace_grant_retry_for_test().await {
                continue;
            }
            let wait = waiting_for_room
                .as_mut()
                .expect("the batch entered placement before grant");
            match cancelled
                .until(wait.hold_binding(&control.handle(), diagnostic))
                .await
            {
                Some(Ok(())) => continue,
                Some(Err(spent)) => return PlacedBatch::Refused(spent),
                None => return cancelled_batch(residence),
            }
        }
        let lost_this_grant = executed.grant_without_result.is_some();
        if let Some(grant) = executed.grant_without_result {
            *grant_without_result = Some(grant);
        }
        let above_ceiling = executed.above_ceiling;
        let pace = executed.pace;
        let admission_note = executed.admission_note;
        let claimed = executed.account.placement;
        if claimed.is_some() {
            last_release = None;
            control.note_claimed();
            if let Some((from, label)) = pending_unpin.take() {
                if residence == BatchResidence::Detached {
                    control.ledger.unpinned(&from, label);
                }
            }
        }
        let outcome = executed.outcome;
        if reacquire_after_superseded(&outcome, sent_fence.as_ref(), &mut superseded_fence) {
            if !lost_this_grant {
                capture::release_attempt(orch, &batch.output_owners, &capture_attempt).await;
            }
            log::info!(
                "run batch {request_id}: its job's execution environment was replaced while it waited; acquiring the current one"
            );
            continue;
        }
        if let Some(learned) = CannotPlace::from_outcome(&outcome) {
            if !lost_this_grant {
                capture::release_attempt(orch, &batch.output_owners, &capture_attempt).await;
            }
            if let Some(from) = attempt_pin.as_ref().filter(|_| attempt_pin == home_id) {
                pending_unpin = Some((from.clone(), learned.label()));
            }
            let diagnostic = match &outcome {
                CellOutcome::Unavailable { diagnostic, .. } => diagnostic.clone(),
                _ => String::new(),
            };
            log::info!("run batch {request_id} was released from its warm pin: {diagnostic}");
            if learned.sticky() && attempt_pin.is_some() && attempt_pin == home_id {
                home_ceiling = Some(learned.clone());
            }
            last_release = Some((attempt_pin.clone(), learned));
            placement.hermetic_pin = None;
            let wait = waiting_for_room
                .as_ref()
                .expect("the batch began waiting for room before its first presentation");
            // WHY: the fleet holds the released slot only briefly for this retry.
            if let Err(spent) = wait.check_budget(
                &control.handle(),
                &diagnostic,
                "the job's home could not place the batch",
            ) {
                return PlacedBatch::NoRoom(spent);
            }
            continue;
        }
        let capacity =
            cairn_fleet::placement::classify_cell_outcome(&outcome, orch.fleet.link_restoration())
                .is_capacity();
        if has_excluded_home
            && home_ceiling.is_none()
            && (home_return.as_ref().is_some_and(|home| home.requested())
                || last_release
                    .as_ref()
                    .is_some_and(|(from, _)| from.is_some() && from == &home_id))
            && claimed.is_none()
            && grant_without_result.is_none()
            && cairn_fleet::unix_time_ms() < placement.ceiling_horizon_unix_ms
            && detached_placement_can_reconsider_home(&outcome, capacity)
        {
            capture::release_attempt(orch, &batch.output_owners, &capture_attempt).await;
            let wait = waiting_for_room
                .as_ref()
                .expect("the batch entered placement before detaching");
            if let Err(spent) = wait.check_budget(
                &control.handle(),
                "the detached attempt could not take peer room",
                "the machine had no room to run it",
            ) {
                return PlacedBatch::NoRoom(spent);
            }
            last_release = None;
            pending_unpin = None;
            continue;
        }
        if !capacity {
            if !lost_this_grant && !matches!(outcome, CellOutcome::Completed { .. }) {
                capture::finish_interrupted(orch, &batch.output_owners, Some(&capture_attempt))
                    .await;
            }
            let detached_from = match residence {
                BatchResidence::Detached => home_name.as_deref(),
                BatchResidence::Home => None,
            };
            let notes = PlacementNotes {
                ran_on: ran_on_line(
                    orch,
                    claimed.as_ref(),
                    &outcome,
                    detached_from,
                    placement.node_default,
                )
                .map(|line| match control.unfenced.get() {
                    Some(machine) => format!("{line} {}", machine.note()),
                    None => line,
                }),
                ran_on_platform: match (
                    detached_from,
                    placement.template.explicit_executor_name.as_ref(),
                ) {
                    (None, None) => {
                        ran_on_platform(orch, claimed.as_ref(), &outcome, placement.node_default)
                    }
                    _ => None,
                },
                ran_elsewhere: detached_by_release
                    .and_then(|release| {
                        let executor_id = claimed
                            .as_ref()
                            .map(|placement| placement.executor_id.as_str())
                            .or(match &outcome {
                                CellOutcome::Completed { metadata, .. } => {
                                    Some(metadata.executor_id.as_str())
                                }
                                _ => None,
                            })
                            .filter(|id| !id.is_empty())?;
                        let home = home_name.as_deref().unwrap_or("its home");
                        Some(if executor_id == release.alternative_executor_id {
                            release.ran_elsewhere_note(home)
                        } else {
                            format!(
                                "It ran away from its job's environment on **{home}**, which could not take this batch. Your execution environment there is unchanged."
                            )
                        })
                    })
                    .or_else(|| {
                        unavailable_home.as_ref().map(|(_, sentence)| {
                            unavailable_home_note(
                                home_name.as_deref().unwrap_or("its home"),
                                sentence,
                            )
                        })
                    })
                    .or_else(|| {
                        detached_for_update.as_ref().map(|(alternative, detail)| {
                            outdated_home_note(
                                home_name.as_deref().unwrap_or("its home"),
                                alternative,
                                detail,
                            )
                        })
                    }),
                above_ceiling: above_ceiling.map(|above| above.note()),
                drained_home,
                scratch: None,
                scratch_affinity: None,
                pace,
                hermetic: hermetic.clone(),
                admission: admission_note,
            };
            return PlacedBatch::Cell(Box::new(outcome), residence, Box::new(notes));
        }
        if !lost_this_grant {
            capture::release_attempt(orch, &batch.output_owners, &capture_attempt).await;
        }
        let diagnostic = match &outcome {
            CellOutcome::Unavailable { diagnostic, .. } => diagnostic.clone(),
            _ => String::new(),
        };
        let wait = waiting_for_room
            .as_mut()
            .expect("the batch began waiting for room before its first presentation");
        match cancelled
            .until(wait.hold(&control.handle(), &diagnostic))
            .await
        {
            Some(Ok(())) => {}
            Some(Err(spent)) => return PlacedBatch::NoRoom(spent),
            None => return cancelled_batch(residence),
        }
    }
}

pub(super) fn detached_placement_can_reconsider_home(
    outcome: &CellOutcome,
    capacity: bool,
) -> bool {
    use cairn_common::executor_protocol::CellUnavailableReason;
    matches!(
        outcome,
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::ExecutorUnavailable
                | CellUnavailableReason::NoMatchingExecutor { .. },
            ..
        }
    ) || capacity
}

pub(super) fn released_away_from_home(
    from: Option<&str>,
    release: &CannotPlace,
    home_id: Option<&str>,
) -> bool {
    from.is_some() && (from == home_id || home_id != Some(release.alternative_executor_id.as_str()))
}

pub(super) fn reacquire_after_superseded(
    outcome: &CellOutcome,
    sent: Option<&cairn_common::executor_protocol::ResidencyFence>,
    last_refused: &mut Option<cairn_common::executor_protocol::ResidencyFence>,
) -> bool {
    let superseded = matches!(
        outcome,
        CellOutcome::Unavailable {
            reason: cairn_common::executor_protocol::CellUnavailableReason::ResidencySuperseded,
            ..
        }
    );
    let Some(sent) = sent.filter(|_| superseded) else {
        return false;
    };
    if last_refused.as_ref() == Some(sent) {
        return false;
    }
    *last_refused = Some(sent.clone());
    true
}
