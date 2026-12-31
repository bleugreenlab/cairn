use super::*;

#[doc(hidden)]
pub async fn submit_planned_check(
    host: &dyn ChecksHost,
    request: PlannedCheckRequest,
) -> Result<PlannedCheckBatchOutcome, String> {
    submit_admitted_check_batch(host, request.into_batch(MutationPolicy::PureVerdict)).await
}

pub async fn submit_regeneration_lease(
    host: &dyn ChecksHost,
    lease: PlannedCheckBatchRequest,
) -> Result<PlannedCheckBatchOutcome, String> {
    if lease.mutation_policy == MutationPolicy::PureVerdict {
        return Err(
            "a verdict is asked for one suite at a time; a lease is only for work whose changes come back"
                .into(),
        );
    }
    off_frame(|| submit_check_batch(host, lease)).await
}

#[cfg(any(test, feature = "test-utils"))]
pub type SubmissionGate = Arc<tokio::sync::Semaphore>;

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub static SUBMISSION_GATES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<std::path::PathBuf, SubmissionGate>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(any(test, feature = "test-utils"))]
async fn pause_before_fleet_submission(config_dir: &std::path::Path) {
    let gate = SUBMISSION_GATES.lock().unwrap().get(config_dir).cloned();
    if let Some(gate) = gate {
        gate.acquire()
            .await
            .expect("submission gate remains open")
            .forget();
    }
}

pub async fn submit_admitted_check_batch(
    host: &dyn ChecksHost,
    batch: PlannedCheckBatchRequest,
) -> Result<PlannedCheckBatchOutcome, String> {
    off_frame(|| submit_check_batch(host, batch)).await
}

async fn submit_check_batch(
    host: &dyn ChecksHost,
    mut batch: PlannedCheckBatchRequest,
) -> Result<PlannedCheckBatchOutcome, String> {
    use crate::run::impact_slice::{run_lanes, runner_globs};
    batch.on_group_complete = batch
        .on_group_complete
        .take()
        .map(complete_each_member_once);
    let (runner_items, mut cell_items): (Vec<_>, Vec<_>) = std::mem::take(&mut batch.items)
        .into_iter()
        .partition(|item| runner_globs(item).is_some());
    let unreadable =
        refuse_items_under_unreadable_config(host, &batch.project_id, &mut cell_items).await;
    let allows_cross = batch.producer.consumer != CheckConsumer::MainCadence
        && batch.mutation_policy == MutationPolicy::PureVerdict;
    let late_question =
        LatePlacementQuestion::before_enrollment(host.fleet(), &cell_items, allows_cross);
    let unplaceable = refuse_unplaceable_items(host.fleet(), &mut cell_items, allows_cross);
    cell_items.extend(runner_items);
    let (admitted, mut refused) =
        reserve_batch_items(host.dbs().local.clone(), &batch.project_id, cell_items);
    refused.extend(unreadable);
    refused.extend(unplaceable);
    let (sliced, celled): (Vec<_>, Vec<_>) = admitted
        .into_iter()
        .partition(|item| runner_globs(item).is_some());
    batch.items = celled;
    let sliced = sliced
        .into_iter()
        .filter_map(|item| runner_globs(&item).map(|globs| (item, globs)))
        .collect::<Vec<_>>();
    if let Some(complete) = &batch.on_group_complete {
        if !refused.is_empty() {
            complete(&refused).await;
        }
    }
    let slice_batch = batch.clone();
    let slice_run = async move {
        let results = if sliced.is_empty() {
            HashMap::new()
        } else {
            run_lanes(&slice_batch, sliced).await
        };
        if let Some(complete) = &slice_batch.on_group_complete {
            if !results.is_empty() {
                complete(&results).await;
            }
        }
        results
    };
    if batch.items.is_empty() {
        refused.extend(slice_run.await);
        return Ok(PlannedCheckBatchOutcome {
            results: refused,
            request: None,
            delta: None,
            store_dir: Some(batch.store_dir.clone()),
        });
    }
    let cell_run = async {
        let patience = CheckPatience::declare(&batch);
        let names = batch
            .items
            .iter()
            .map(|item| item.name.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        loop {
            let presented = off_frame(|| {
                submit_reserved_check_batch(host, batch.clone(), &patience, late_question.as_ref())
            })
            .await?;
            let CapacityRetry::Again { backoff } = capacity_retry_decision(&presented.outcome)
            else {
                break Ok::<_, String>(presented.outcome);
            };
            log::info!(
                "check batch [{names}] retained no executor queue entry after a capacity response; re-presenting for placement — {}",
                describe_capacity_waits(&presented.outcome)
            );
            tokio::time::sleep(backoff).await;
        }
    };
    let (slice_results, outcome) = tokio::join!(slice_run, cell_run);
    let mut outcome = outcome?;
    outcome.results.extend(refused);
    outcome.results.extend(slice_results);
    Ok(outcome)
}

#[doc(hidden)]
pub fn attribute_capacity_wait(outcome: &mut PlannedCheckBatchOutcome, wait: &GroupWait) {
    for result in outcome.results.values_mut() {
        if let Err(CheckExecutionFailure::Substrate(failure)) = result {
            if failure.shape() == SubstrateFailureShape::Capacity {
                failure.name_the_wait(&wait.description);
            }
        }
    }
}

pub fn describe_capacity_waits(outcome: &PlannedCheckBatchOutcome) -> String {
    let mut waits: Vec<&str> = outcome
        .results
        .values()
        .filter_map(|result| match result {
            Err(CheckExecutionFailure::Substrate(failure)) => failure.waited_on(),
            _ => None,
        })
        .collect();
    waits.sort_unstable();
    waits.dedup();
    waits.join("; also ")
}

pub fn capacity_retry_decision(outcome: &PlannedCheckBatchOutcome) -> CapacityRetry {
    crate::failure::capacity_retry_decision(
        outcome.results.values(),
        std::time::Duration::from_millis(CAPACITY_RETRY_BACKOFF_MS),
    )
}

#[doc(hidden)]
pub fn complete_each_member_once(complete: CheckGroupCompletion) -> CheckGroupCompletion {
    let answered = Arc::new(tokio::sync::Mutex::new(
        std::collections::HashSet::<usize>::new(),
    ));
    Arc::new(move |results: &CheckGroupResults| {
        let answered = answered.clone();
        let complete = complete.clone();
        Box::pin(async move {
            let mut answered = answered.lock_owned().await;
            let fresh: CheckGroupResults = results
                .iter()
                .filter(|(index, _)| !answered.contains(*index))
                .map(|(index, result)| (*index, result.clone()))
                .collect();
            if fresh.is_empty() {
                return crate::run::batch::CheckGroupUnrecorded::new();
            }
            let members: crate::run::batch::CheckGroupUnrecorded = fresh.keys().copied().collect();
            let recording = cairn_common::task::spawn(async move {
                let unrecorded = complete(&fresh).await;
                answered.extend(fresh.keys().filter(|index| !unrecorded.contains(*index)));
                unrecorded
            });
            recording.await.unwrap_or(members)
        })
    })
}

pub struct PresentedBatch {
    pub outcome: PlannedCheckBatchOutcome,
}

async fn submit_reserved_check_batch(
    host: &dyn ChecksHost,
    batch: PlannedCheckBatchRequest,
    patience: &CheckPatience,
    late_question: Option<&LatePlacementQuestion>,
) -> Result<PresentedBatch, String> {
    let (forecast_selector, forecast_verdict_platforms) =
        merge_batch_selector(&batch.items).unwrap_or_default();
    let forecast_avoid = merge_batch_avoid(&batch.items).unwrap_or_default();
    let wait = patience.for_group(
        host,
        &batch,
        forecast_selector.as_ref(),
        &forecast_verdict_platforms,
        &crate::run::wire::batch_cross_verdict_targets(&batch),
        &forecast_avoid,
    );
    let complete = batch.on_group_complete.clone();
    let mut outcome =
        off_frame(|| submit_single_planned_check_batch(host, batch, &wait, patience)).await?;
    if let Some(question) = late_question {
        question.answer(host.fleet(), &mut outcome);
    }
    attribute_capacity_wait(&mut outcome, &wait);
    if capacity_retry_decision(&outcome) == CapacityRetry::Surface {
        if let Some(complete) = complete {
            complete(&outcome.results).await;
        }
    }
    Ok(PresentedBatch { outcome })
}

async fn submit_single_planned_check_batch(
    host: &dyn ChecksHost,
    batch: PlannedCheckBatchRequest,
    wait: &GroupWait,
    patience: &CheckPatience,
) -> Result<PlannedCheckBatchOutcome, String> {
    let request_id = uuid::Uuid::new_v4().to_string();
    let wire =
        match planned_batch_wire(&batch, request_id.clone(), uuid::Uuid::new_v4().to_string()) {
            Ok(wire) => wire,
            Err(BatchWireRefusal::Configuration(error)) => return Err(error),
            Err(BatchWireRefusal::NoSingleMachine(conflict)) => {
                return Ok(PlannedCheckBatchOutcome::failed(
                    batch.items.iter().map(|item| item.index).collect(),
                    SubstrateFailure::new(SubstrateFailureShape::Dispatch, conflict),
                ));
            }
        };
    if let Some(failure) = active_build_service_failure(&host.build_service()) {
        return Ok(PlannedCheckBatchOutcome::failed(
            batch.items.iter().map(|item| item.index).collect(),
            SubstrateFailure::new(SubstrateFailureShape::Dispatch, failure)
                .implicating_build_service(),
        ));
    }
    let mut temporary_ref = match publish_check_commit_ref(
        host,
        Path::new(&batch.repository),
        &batch.store_dir,
        &batch.sealed_commit,
        &request_id,
    )
    .await
    {
        Ok(reference) => reference,
        Err(error) => {
            return Ok(PlannedCheckBatchOutcome::failed(
                batch.items.iter().map(|item| item.index).collect(),
                SubstrateFailure::new(SubstrateFailureShape::Dispatch, error),
            ));
        }
    };
    let wait_scope = (
        wire.request.executor.clone(),
        wire.request.verdict_platforms.clone(),
        wire.request.cross_verdict_targets.clone(),
        wire.request.avoided_executor_ids.clone(),
    );
    let indexed: Vec<_> = batch.items.iter().map(|item| item.index).collect();
    let mut request = wire.request;
    request.waiting_since_unix_ms = patience.waiting_since_unix_ms;
    let items = wire.items;
    let consumer = batch.producer.consumer.as_str();
    let consumer_ref = batch.producer.consumer_ref.clone();
    let adoption_claim = cairn_core_base::storage::check_lane_adoptions::Claim {
        executor_protocol_version: None,
        request_id: request.request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        project_id: batch.project_id.clone(),
        check_names: batch.items.iter().map(|item| item.name.clone()).collect(),
        recording_plans: batch
            .items
            .iter()
            .map(|item| {
                serde_json::to_value(&item.recording_plan).unwrap_or(serde_json::Value::Null)
            })
            .collect(),
        platform: request
            .executor
            .as_ref()
            .and_then(|selector| selector.os.clone())
            .or_else(|| {
                batch
                    .items
                    .first()
                    .and_then(|item| item.verdict_platforms.first().cloned())
            })
            .unwrap_or_else(|| "any".to_string()),
        commit_sha: batch.sealed_commit.clone(),
        input_hashes: batch
            .items
            .iter()
            .map(|item| item.input_hash.clone())
            .collect(),
        consumer: consumer.to_string(),
        consumer_ref,
        executor_id: String::new(),
        machine: String::new(),
        granted_at_ms: 0,
        state: "running".to_string(),
        stopped_at_ms: None,
        evidence: None,
        observation_id: None,
        updated_ms: 0,
    };
    let identity = (request.request_id.clone(), request.attempt_id.clone());
    host.fleet()
        .register_check_claim(identity.clone(), adoption_claim.clone());
    let mutation_policy = request.mutation_policy.clone();
    let durable_write =
        batch.producer.consumer == CheckConsumer::Write && batch.producer.request_id.is_some();
    let direct_consumer_guards: Vec<_> = if mutation_policy != MutationPolicy::PureVerdict {
        batch
            .items
            .iter()
            .map(|item| {
                let guard =
                    host.fleet()
                        .check_consumer_guard_for(&identity, &item.name, &adoption_claim);
                if durable_write {
                    guard.transfer_to_durable_driver();
                }
                guard
            })
            .collect()
    } else {
        Vec::new()
    };
    if let Some(board) = &batch.status_board {
        board.note_request(&request.request_id);
        board.set_phase(
            Some("queued"),
            Some("queued"),
            Some(wait.description.clone()),
        );
    }
    if let Some(on_submitted) = &batch.on_submitted {
        on_submitted(identity.clone()).await;
    }
    #[cfg(any(test, feature = "test-utils"))]
    pause_before_fleet_submission(host.config_dir()).await;
    let placement_stop = if batch.producer.consumer == CheckConsumer::Write {
        batch
            .producer
            .request_id
            .as_deref()
            .and_then(|id| host.request_placement_stop(id))
    } else {
        None
    };
    let submitted_at = std::time::Instant::now();
    let submitted = if mutation_policy == MutationPolicy::PureVerdict {
        let subscriber = cairn_fleet::coalescing::check_subscriber(&request);
        let mut item = items
            .into_iter()
            .next()
            .expect("a verdict request was checked to carry one suite");
        item.manual_request_id = adoption_claim
            .recording_plans
            .first()
            .and_then(|value| {
                serde_json::from_value::<CheckAdoptionRecordingPlan>(value.clone()).ok()
            })
            .and_then(|recording| recording.producer.request_id);
        let wait_batch = PlannedCheckBatchRequest {
            items: Vec::new(),
            status_board: None,
            ..batch.clone()
        };
        let board = batch.status_board.clone();
        // WHY: Heap-allocate the fleet submission future so its size does not compound in callers' poll frames.
        let submission = off_frame(|| {
            host.submit_pure_verdict_check(
                request.clone(),
                item,
                batch.run_context,
                batch
                    .status_board
                    .clone()
                    .filter(|board| board.engine_owns_verdicts() || board.is_observed())
                    .map(|board| Arc::new(board) as Arc<dyn cairn_fleet::CheckProgress>),
                batch.seat,
            )
        });
        let submission = off_frame(|| async {
            match placement_stop.as_ref() {
                Some(stop) => {
                    tokio::pin!(submission);
                    tokio::select! {
                        biased;
                        () = stop.stopped() => {
                            // WHY: Dropping the submission would retire its run without a cause.
                            host.fleet()
                                .cancel_request_with_cause(&request.request_id, stop.cause());
                            Err(cairn_fleet::coalescing::CoalescedWaitError::Cancelled(
                                stop.cause(),
                            ))
                        }
                        delivery = &mut submission => delivery,
                    }
                }
                None => submission.await,
            }
        });
        match board {
            None => submission.await,
            Some(board) => {
                narrate_dispatch(
                    submission,
                    wait,
                    || check_dispatch(host.fleet(), &subscriber),
                    || {
                        patience.for_group(
                            host,
                            &wait_batch,
                            wait_scope.0.as_ref(),
                            &wait_scope.1,
                            &wait_scope.2,
                            &wait_scope.3,
                        )
                    },
                    |status| board.show_phase(status),
                )
                .await
            }
        }
    } else {
        let processes = items.into_iter().map(|item| item.process).collect();
        let identity = (request.request_id.clone(), request.attempt_id.clone());
        let wait_batch = PlannedCheckBatchRequest {
            items: Vec::new(),
            status_board: None,
            ..batch.clone()
        };
        let board = batch.status_board.clone();
        // WHY: Heap-allocate this submission future for the same poll-frame constraint as pure verdicts.
        let submission = off_frame(|| {
            host.submit_write_check_batch(
                request.clone(),
                processes,
                batch.run_context,
                batch
                    .status_board
                    .map(|board| Arc::new(board) as Arc<dyn cairn_fleet::CheckProgress>),
                placement_stop.as_deref(),
            )
        });
        let executed = match board {
            None => submission.await,
            Some(board) => {
                narrate_dispatch(
                    submission,
                    wait,
                    || {
                        host.fleet().request_dispatch_phase(&identity).map(|phase| {
                            cairn_fleet::coalescing::CheckDispatch {
                                phase,
                                joined: None,
                            }
                        })
                    },
                    || {
                        patience.for_group(
                            host,
                            &wait_batch,
                            wait_scope.0.as_ref(),
                            &wait_scope.1,
                            &wait_scope.2,
                            &wait_scope.3,
                        )
                    },
                    |status| board.show_phase(status),
                )
                .await
            }
        };
        let (mut item_outcomes, delta) =
            split_write_check_batch_outcome(executed.outcome, &executed.account, indexed.len());
        for (item, guard) in item_outcomes.iter_mut().zip(direct_consumer_guards) {
            if let Ok(result) = item {
                result.publication = Some(
                    crate::run::batch::PublicationCoordination::for_request(identity.clone())
                        .with_consumer_guard(guard),
                );
            }
        }
        let mut results = indexed.iter().copied().zip(item_outcomes).collect();
        stamp_substrate_elapsed(&mut results, submitted_at.elapsed());
        if !durable_write {
            settle_unrecordable_delivery(host, &request, &results).await;
        }
        temporary_ref.retire();
        return Ok(PlannedCheckBatchOutcome {
            results,
            request: Some(request),
            delta,
            store_dir: Some(batch.store_dir),
        });
    };
    let left_running = host
        .fleet()
        .check_left_running(&(request.request_id.clone(), request.attempt_id.clone()))
        .and_then(|claim| {
            host.fleet().runner_stopping_since().map(|stopped_at_ms| {
                cairn_fleet::execution_lifetime::LeftRunningAttempt {
                    machine: claim.machine,
                    request_id: claim.request_id,
                    attempt_id: claim.attempt_id,
                    executor_id: claim.executor_id,
                    stopped_at_ms,
                }
            })
        });
    let result = match left_running {
        Some(attempt)
            if !matches!(
                &submitted,
                Err(cairn_fleet::coalescing::CoalescedWaitError::Held(_))
            ) =>
        {
            Err(CheckExecutionFailure::LeftRunning(attempt))
        }
        _ => check_result_from_delivery(submitted),
    };
    if durable_write {
        if let Ok(result) = &result {
            if let Some(guard) = result
                .publication
                .as_ref()
                .and_then(|publication| publication.consumer_guard())
            {
                guard.transfer_to_durable_driver();
            }
        }
    }
    let mut results = HashMap::from([(indexed[0], result)]);
    stamp_substrate_elapsed(&mut results, submitted_at.elapsed());
    if !durable_write {
        settle_unrecordable_delivery(host, &request, &results).await;
    }
    temporary_ref.retire();
    Ok(PlannedCheckBatchOutcome {
        results,
        request: Some(request),
        delta: None,
        store_dir: Some(batch.store_dir),
    })
}

pub async fn lose_check_claim(host: &dyn ChecksHost, identity: &(String, String), evidence: &str) {
    let Some(claim) = host.fleet().check_claim(identity) else {
        return;
    };
    loop {
        let settled = cairn_core_base::storage::check_lane_adoptions::settle_failure(
            &host.dbs().local,
            &identity.0,
            &identity.1,
            "lost",
            evidence,
        )
        .await;
        match settled {
            Ok(()) => {
                host.fleet()
                    .cancel_adopted(&identity.0, &identity.1, &claim.executor_id);
                return;
            }
            Err(error) => {
                log::error!(
                    "could not settle check claim {}: {error}; retaining the result and retrying without acknowledgement",
                    identity.0
                );
                tokio::time::sleep(cairn_fleet::check_adoptions::RETAINED_RESULT_RETRY).await;
            }
        }
    }
}

pub async fn settle_unrecordable_delivery(
    host: &dyn ChecksHost,
    request: &CellRequest,
    results: &CheckGroupResults,
) {
    if results.values().any(|result| matches!(result, Err(error) if !matches!(error, CheckExecutionFailure::LeftRunning(_) | CheckExecutionFailure::BaseCompileHeld(_)))) {
        lose_check_claim(
            host, &(request.request_id.clone(), request.attempt_id.clone()),
            "the granted check did not deliver every item to its recorder",
        ).await;
    }
}
