#[cfg(any(test, feature = "test-utils"))]
use super::observation::OBSERVATION_INSERT_PAUSES;
use super::observation::{recorded_observation, warn_unattached, ObservationReplay};
use super::runner::{ExecuteCheck, RecordObservation};
use super::*;

pub(super) struct AttemptContext<'a, 'c> {
    pub(super) db: &'a Arc<LocalDb>,
    pub(super) project_id: &'a str,
    pub(super) commit: CheckRunCommit<'a>,
    pub(super) tree_hash: &'a str,
    pub(super) job_id: &'a str,
    pub(super) plans: &'a [(CheckPlan, String)],
    pub(super) sealed_coordinates: &'a [crate::cache::SealedCheckCoordinate],
    pub(super) infra_scopes: &'a [InfraScopes],
    pub(super) tool_use_id: &'a str,
    pub(super) producer: &'a CheckProducer,
    pub(super) diagnostic_host: Option<&'a dyn ChecksHost>,
    pub(super) effective_env: &'a [(String, String)],
    pub(super) record_observation: &'a RecordObservation<'a>,
    pub(super) execute: &'a ExecuteCheck<'c>,
    pub(super) board: &'a CheckStatusBoard,
}

pub(super) async fn run_attempts(
    context: &AttemptContext<'_, '_>,
    index: usize,
) -> (usize, CheckOutcome) {
    let &AttemptContext {
        db,
        project_id,
        commit,
        tree_hash,
        job_id,
        plans,
        sealed_coordinates,
        infra_scopes,
        tool_use_id,
        producer,
        diagnostic_host,
        effective_env,
        record_observation,
        execute,
        board,
    } = context;
    let (plan, input_hash) = &plans[index];
    let infra_scopes = &infra_scopes[index];
    // WHY: A local permit before executor admission would let a review hold capacity ahead of a later write check.
    let mut uncached_retry = false;
    let mut pending_publication = None;
    loop {
        board.transition(index, "running", None);
        let stream_id = crate::run::batch::check_stream_id(tool_use_id, index);
        let command = if uncached_retry {
            uncached_retry_command(&plan.command)
        } else {
            plan.command.clone()
        };
        let started = Instant::now();
        // WHY: Keep the deep submission future off the caller's poll frame.
        let exec_outcome = execute(index, command, stream_id).await;

        let exec_outcome = match exec_outcome {
            Err(CheckExecutionFailure::Suppressed(suppressed)) => {
                let outcome = record_suppressed_check(
                    db,
                    tree_hash,
                    job_id,
                    commit.evaluated,
                    &plan.name,
                    &suppressed,
                );
                board.transition(index, "failed", summary_annotation(&outcome));
                return (index, outcome);
            }
            Err(CheckExecutionFailure::NotPlaceable(reason)) => {
                let outcome = record_unplaceable_check(
                    db, project_id, commit, tree_hash, job_id, &plan.name, input_hash, &reason,
                );
                board.transition(index, "unverified", summary_annotation(&outcome));
                return (index, outcome);
            }
            Err(CheckExecutionFailure::UnknownExecutorName(warning)) => {
                let outcome = record_unattempted_check(
                    db,
                    project_id,
                    commit,
                    tree_hash,
                    job_id,
                    &plan.name,
                    input_hash,
                    CheckFailureKind::UnknownExecutorName,
                    warning,
                );
                board.transition(index, "unverified", summary_annotation(&outcome));
                return (index, outcome);
            }
            Err(CheckExecutionFailure::ConfigUnreadable(refusal)) => {
                let outcome = record_unreadable_config_check(
                    db, project_id, commit, tree_hash, job_id, &plan.name, input_hash, &refusal,
                );
                board.transition(index, "unverified", summary_annotation(&outcome));
                return (index, outcome);
            }
            Err(CheckExecutionFailure::BaseCompileHeld(line)) => {
                let outcome = CheckOutcome::base_compile_held(plan.name.clone(), line);
                board.transition(index, "unverified", Some(outcome.output_tail.clone()));
                return (index, outcome);
            }
            Err(CheckExecutionFailure::LeftRunning(attempt)) => {
                let outcome = record_left_running_check(&plan.name, attempt);
                board.transition(index, "unverified", Some(outcome.output_tail.clone()));
                return (index, outcome);
            }
            Err(CheckExecutionFailure::Cancelled(cause)) => {
                let outcome = record_cancelled_check(job_id, &plan.name, cause);
                board.transition(index, "unverified", summary_annotation(&outcome));
                return (index, outcome);
            }
            other => other,
        };

        let mut exec_outcome = exec_outcome;
        let unapplied_fix = exec_outcome.as_mut().is_ok_and(|result| {
            fail_unapplied_fix(
                plan,
                &mut result.exit_code,
                result.timed_out,
                &result.unapplied_changes,
                &mut result.output,
            )
        });

        let transient_within_grace = false;

        let (
            exit_code,
            output,
            timed_out,
            spawn_error,
            authoritative_duration_ms,
            substrate_failure,
            provenance,
            publication,
        ) = match exec_outcome {
            Ok(CheckExecResult {
                exit_code,
                output,
                timed_out,
                duration_ms,
                provenance,
                unapplied_changes: _,
                publication,
            }) => (
                exit_code,
                output,
                timed_out,
                false,
                duration_ms,
                None,
                provenance,
                publication,
            ),
            Err(CheckExecutionFailure::Process(err)) => {
                (None, err, false, true, None, None, None, None)
            }
            Err(CheckExecutionFailure::Substrate(failure)) => {
                let provenance = failure.provenance().cloned();
                (
                    None,
                    failure.agent_message(),
                    false,
                    false,
                    failure.elapsed_ms(),
                    Some(failure),
                    provenance,
                    None,
                )
            }
            Err(
                CheckExecutionFailure::Suppressed(_)
                | CheckExecutionFailure::NotPlaceable(_)
                | CheckExecutionFailure::UnknownExecutorName(_)
                | CheckExecutionFailure::ConfigUnreadable(_)
                | CheckExecutionFailure::Cancelled(_)
                | CheckExecutionFailure::BaseCompileHeld(_)
                | CheckExecutionFailure::LeftRunning(_),
            ) => {
                unreachable!("a refused submission returns above")
            }
        };
        let duration_ms =
            authoritative_duration_ms.unwrap_or_else(|| started.elapsed().as_millis() as i64);
        let passed = exit_code == Some(0);

        let parsed = parse_check_output(&plan.command, &output);
        let mut classification = if let Some(substrate) = substrate_failure.as_ref() {
            Some(FailureClassification {
                kind: substrate_failure_kind(substrate),
                reason: "Cairn: this check produced no verdict because Cairn's own \
                             infrastructure failed"
                    .to_string(),
                evidence_line: None,
                cache_corruption: false,
                implied_requirement: None,
            })
        } else if unapplied_fix {
            None
        } else {
            classify_check_failure(
                &plan.command,
                exit_code,
                timed_out,
                spawn_error,
                parsed.as_ref(),
                &output,
            )
        };
        attach_executor_provenance(
            &mut classification,
            provenance.as_ref().map(|meta| meta.executor_id.as_str()),
        );
        let cache_corruption = classification
            .as_ref()
            .is_some_and(|classification| classification.cache_corruption);
        let failure_kind = classification.as_ref().map(|c| c.kind);
        if producer.consumer == CheckConsumer::TurnEnd
            && failure_kind.is_none()
            && !unapplied_fix
            && exit_code.is_some_and(|code| code != 0)
            && parsed
                .as_ref()
                .is_none_or(|result| !result.is_test_runner() || result.failed == 0)
            && output.contains("error")
        {
            if let (Some(host), Some(platform)) = (
                diagnostic_host,
                provenance
                    .as_ref()
                    .and_then(|meta| meta.verdict_platform.as_deref()),
            ) {
                if let Some(held) = Box::pin(
                    host.attribute_review_compile(ReviewCompile {
                        db: db.clone(),
                        job_id,
                        project_id,
                        commit: commit.evaluated,
                        attempt: &producer.consumer_ref,
                        check_name: &plan.name,
                        input_hash,
                        platform,
                        output: &output,
                        publication: publication
                            .as_ref()
                            .map(crate::run::batch::PublicationCoordination::id),
                    }),
                )
                .await
                {
                    board.transition(index, "unverified", Some(held.output_tail.clone()));
                    return (index, held);
                }
            }
        }
        // WHY: An executor that reattached has a new measured identity; never charge the earlier environment.
        let environment_still_current = provenance.as_ref().is_some_and(|meta| {
            diagnostic_host.is_none_or(|host| {
                host.fleet()
                    .live_generation(&meta.executor_id)
                    .is_none_or(|live| live == meta.executor_connection_generation)
            })
        });
        let ran_on = provenance.as_ref().and_then(|meta| {
            cairn_common::wire_vocabulary::platform_label(
                meta.verdict_platform.as_deref(),
                meta.verdict_arch.as_deref(),
            )
        });
        let infra_scope = infra_scopes.scope_for(
            infra_repair_domain(
                substrate_failure.as_ref().map(SubstrateFailure::shape),
                failure_kind,
            ),
            provenance
                .as_ref()
                .filter(|_| environment_still_current)
                .map(|meta| meta.executor_id.as_str()),
            ran_on.as_deref(),
        );
        let target_results_json = parsed.as_ref().and_then(|p| serde_json::to_string(p).ok());
        let mut output_tail = if substrate_failure.is_some() {
            tail(&output, OUTPUT_TAIL_CHARS)
        } else {
            classified_output_excerpt(&output, classification.as_ref(), parsed.as_ref())
        };

        if failure_kind.is_some_and(CheckFailureKind::is_infrastructure) {
            let resources = cairn_procmem::resources::read_process_resources();
            let host = cairn_procmem::resources::read_host_resources();
            let process_tree = cairn_platform::process_tree::sample_ps_rows()
                .map(|rows| {
                    let mut rows = cairn_platform::process_tree::select_process_tree(
                        &rows,
                        std::process::id(),
                    );
                    rows.sort_by_key(|row| std::cmp::Reverse(row.rss_kb));
                    rows.into_iter()
                        .take(16)
                        .map(|row| {
                            serde_json::json!({
                                "pid": row.pid,
                                "parentPid": row.ppid,
                                "cpuPercent": row.cpu_percent,
                                "rssKb": row.rss_kb,
                                "command": row.command,
                            })
                        })
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            let build_service = diagnostic_host.map(|host| host.build_service());
            output_tail = with_build_service_advisory(
                output_tail,
                build_service.as_ref(),
                substrate_failure.as_ref(),
            );
            log::warn!(
                "{}",
                infrastructure_failure_log_line(
                    &plan.name,
                    substrate_failure.as_ref().map(SubstrateFailure::diagnostic),
                    serde_json::json!({
                        "jobId": job_id,
                        "suiteId": tool_use_id,
                        "cadence": producer.consumer.cadence(),
                        "resourceClass": plan.resource_class.as_str(),
                        "declaredConcurrencyUnits": declared_check_reservation(plan.resource_class).concurrency_units,
                        "durationMs": duration_ms,
                        "exitCode": exit_code,
                        "timedOut": timed_out,
                        "runnerRssBytes": resources.rss_bytes,
                        "runnerPhysicalFootprintBytes": resources.phys_footprint_bytes,
                        "hostTotalMemoryBytes": host.total_memory_bytes,
                        "hostAvailableMemoryBytes": host.available_memory_bytes,
                        "hostLoadAverage": host.load_average,
                        "processTree": process_tree,
                        "buildService": build_service.as_ref().map(|report| &report.diagnostic),
                    })
                )
            );
        }

        let consumer_guard = publication
            .as_ref()
            .and_then(|publication| publication.consumer_guard());
        let request_identity = publication
            .as_ref()
            .and_then(|publication| publication.request_identity());
        let delivered_by_request = publication
            .as_ref()
            .is_some_and(|publication| publication.is_delivered_by_durable_request());
        let (publication_role, publication_id) =
            if let Some((guard, id)) = pending_publication.take() {
                (
                    Some(crate::run::batch::PublicationRole::Publisher(guard)),
                    id,
                )
            } else {
                match publication {
                    Some(publication) => {
                        let id = Some(publication.id().to_string());
                        (Some(publication.acquire().await), id)
                    }
                    None => (None, None),
                }
            };
        if cache_corruption && !uncached_retry {
            if let (Some(host), Some(request)) = (diagnostic_host, request_identity.as_ref()) {
                lose_check_claim(host, request, "the result requires an uncached retry; the original attempt produced no accepted observation").await;
            }
            match publication_role {
                Some(crate::run::batch::PublicationRole::Publisher(guard)) => {
                    pending_publication = Some((guard, publication_id));
                }
                Some(crate::run::batch::PublicationRole::Published(recorded)) => {
                    let attachment_error = match (producer.request_id.as_deref(), recorded.as_ref())
                    {
                        (Some(handle), Some(source)) => {
                            match crate::cache::attach_manual_check_observation(
                                db,
                                project_id,
                                handle,
                                &source.id,
                                commit.evaluated,
                                tree_hash,
                                input_hash,
                                "fresh",
                            )
                            .await
                            {
                                Ok(attachment) => {
                                    warn_unattached(&source.id, &attachment);
                                    None
                                }
                                Err(error) => Some(error.to_string()),
                            }
                        }
                        _ => None,
                    };
                    let entry = get_check_result(db.clone(), project_id, &plan.name, input_hash)
                        .ok()
                        .flatten()
                        .expect("published check observation must have a canonical cache row");
                    let parsed = entry
                        .target_results_json
                        .as_deref()
                        .and_then(|json| serde_json::from_str(json).ok());
                    let outcome = CheckOutcome {
                        left_running: None,
                        consumer_guard: None,
                        cancelled: None,
                        name: plan.name.clone(),
                        passed: entry.passed,
                        exit_code: Some(entry.exit_code),
                        failure_kind: entry
                            .failure_kind
                            .as_deref()
                            .and_then(CheckFailureKind::from_stored),
                        parsed,
                        output_tail: entry.output_tail,
                        cached: false,
                        duration_ms: entry.duration_ms,
                        suppressed_after: None,
                        recorded,
                        not_recorded: attachment_error,
                    };
                    let (state, annotation) = board_entry(&plan.command, &outcome);
                    board.transition(index, state, annotation);
                    return (index, outcome);
                }
                None => {}
            }
            if let Some(host) = diagnostic_host {
                host.report_compile_cache_corruption(&output_tail);
            }
            uncached_retry = true;
            continue;
        }

        let (recorded, published_here, mut not_recorded) = match publication_role {
            Some(crate::run::batch::PublicationRole::Published(recorded)) => {
                (recorded, false, None)
            }
            role => {
                let observed_on = ObservedOn::resolve(
                    provenance.as_ref(),
                    substrate_failure
                        .as_ref()
                        .and_then(SubstrateFailure::placement),
                    substrate_failure.is_some(),
                );
                let (verdict_platform, verdict_arch) =
                    observed_on.verdict_platform(&plan.verdict_platforms);
                let legacy_write = CheckResultCacheWrite {
                    project_id: project_id.to_string(),
                    defined_by_commit_sha: match commit.governing_revision {
                        ConfigRevision::InTreeCommit(sha) => Some(sha.clone()),
                        _ => None,
                    },
                    tree_hash: tree_hash.to_string(),
                    input_hash: input_hash.clone(),
                    check_name: plan.name.clone(),
                    exit_code: exit_code.unwrap_or(-1),
                    passed,
                    output_tail: output_tail.clone(),
                    duration_ms,
                    target_results_json,
                    job_id: Some(job_id.to_string()),
                    cached: Some(false),
                    failure_kind: failure_kind.map(|kind| kind.as_str().to_string()),
                    executor_id: observed_on.executor_id(),
                    executor_device_id: provenance
                        .as_ref()
                        .map(|meta| meta.executor_device_id.clone()),
                    executor_connection_generation: observed_on.connection_generation(),
                    executor_cell_id: provenance.as_ref().map(|meta| meta.cell_id.clone()),
                    executor_lease_epoch: provenance.as_ref().map(|meta| meta.cell_epoch as i64),
                    executor_started_at_unix_ms: provenance
                        .as_ref()
                        .map(|meta| meta.started_at_unix_ms as i64),
                    executor_finished_at_unix_ms: provenance
                        .as_ref()
                        .map(|meta| meta.finished_at_unix_ms as i64),
                    toolchain_fingerprint: observed_on.toolchain_fingerprint(),
                    environment_fingerprint: infra_scope.clone(),
                    verdict_platform,
                    verdict_arch,
                    verdict_environment_hash: provenance
                        .as_ref()
                        .and_then(|meta| meta.verdict_environment_hash.clone()),
                    transient_within_grace,
                };
                // WHY: a reusable red would answer the next write wave at this key from the
                // cache, and the fixer would never run to fold its fix.
                let reuse = if unapplied_fix {
                    CheckReuseDecision {
                        reusable: false,
                        reason: Some("the fixer's changes are not in the evaluated commit".into()),
                    }
                } else {
                    check_reuse_decision(&plan.command, failure_kind, parsed.as_ref())
                };
                let mut observation = fresh_observation_write(
                    project_id,
                    &sealed_coordinates[index],
                    plan,
                    job_id,
                    producer,
                    exit_code.unwrap_or(-1),
                    failure_kind,
                    duration_ms,
                    &output_tail,
                    observed_on,
                    parsed.as_ref(),
                    reuse,
                    infra_scopes.verdict_scopes(
                        provenance.as_ref().map(|meta| meta.executor_id.as_str()),
                        ran_on.as_deref(),
                    ),
                );
                observation.publication_id = publication_id;
                let mut compile_command = plan.command.clone();
                let mut compile_evidence = plan.compile_evidence;
                let claim = request_identity.as_ref().and_then(|request| {
                    diagnostic_host.and_then(|host| host.fleet().check_claim(request))
                });
                let physical_plan = claim.as_ref().and_then(|claim| {
                    let index = claim
                        .check_names
                        .iter()
                        .position(|name| name == &plan.name)?;
                    let recording: CheckAdoptionRecordingPlan =
                        serde_json::from_value(claim.recording_plans.get(index)?.clone()).ok()?;
                    (claim.project_id == project_id
                        && recording.plan.name == plan.name
                        && claim.input_hashes.get(index) == Some(&recording.input_hash)
                        && recording.evaluated_commit == claim.commit_sha)
                        .then_some(recording)
                });
                let write_handle = physical_plan.as_ref().and_then(|physical| {
                    (physical.producer.consumer == CheckConsumer::Write)
                        .then_some(physical.producer.request_id.as_deref())
                        .flatten()
                });
                let write_publisher = producer.consumer == CheckConsumer::Write
                    && producer.request_id.is_some()
                    && producer.request_id.as_deref() == write_handle;
                if let Some((request, attempt)) = &request_identity {
                    observation.id = format!("remote-check:{request}:{attempt}:{}", plan.name);
                    if let Some(physical) = physical_plan
                        .as_ref()
                        .filter(|physical| physical.input_hash == *input_hash && !write_publisher)
                    {
                        observation.sealed_coordinate = crate::cache::SealedCheckCoordinate::new(
                            &physical.evaluated_commit,
                            physical.governing_revision.clone(),
                            &physical.tree_hash,
                            &physical.input_hash,
                        );
                        observation.commit_sha = physical.evaluated_commit.clone();
                        observation.governing_revision = physical.governing_revision.clone();
                        observation.tree_hash = physical.tree_hash.clone();
                        observation.job_id = Some(physical.job_id.clone());
                        observation.manual_handle = physical.producer.request_id.clone();
                        observation.run_id = physical.producer.request_id.clone();
                        observation.cadence = physical.producer.consumer.cadence().to_string();
                        compile_command.clone_from(&physical.plan.command);
                        compile_evidence = physical.plan.compile_evidence;
                        if physical.plan.scope == CheckScope::Partial {
                            observation.selection = Some("partial".to_string());
                        }
                    }
                }
                if failure_kind.is_none() {
                    observation.compile_diagnostic_json = crate::failure::main_compile_evidence(
                        compile_evidence,
                        &compile_command,
                        exit_code,
                        parsed.as_ref(),
                        &output,
                    );
                }
                if let Some(kind) = failure_kind {
                    let (cause, evidence) = failure_cause_and_evidence(
                        substrate_failure.as_ref(),
                        classification.as_ref(),
                        &output,
                    );
                    observation.failure_signature = Some(crate::lane_breaker::failure_signature(
                        kind.as_str(),
                        &cause,
                        exit_code.unwrap_or(-1),
                        &evidence,
                    ));
                    observation.placement_facts = Some(infra_scopes.placement_facts());
                    observation.substrate_shape = substrate_failure
                        .as_ref()
                        .map(|failure| failure.shape().stored().to_string());
                }
                let retry_recording = claim.is_some();
                let physical_attempt = claim.as_ref().filter(|claim| {
                    claim.project_id == project_id
                        && observation.executor_id.as_deref() == Some(claim.executor_id.as_str())
                        && observation
                            .executor_cell_id
                            .as_ref()
                            .is_some_and(|cell| !cell.is_empty())
                        && observation.executor_lease_epoch.is_some()
                        && (write_publisher
                            || claim
                                .check_names
                                .iter()
                                .zip(&claim.input_hashes)
                                .any(|(suite, input)| suite == &plan.name && input == input_hash))
                });
                let replay = if physical_attempt.is_some() {
                    Some(ObservationReplay::Physical { write_handle })
                } else if claim.is_none() && request_identity.is_some() {
                    Some(ObservationReplay::Sealed)
                } else {
                    None
                };
                let find_recorded = || async {
                    match replay {
                        Some(replay) => recorded_observation(db, &observation, replay).await,
                        None => Ok(None),
                    }
                };
                let recording = loop {
                    let existing = find_recorded().await;
                    let identity = cairn_domain::RecordedCheckObservation {
                        id: observation.id.clone(),
                        number: 0,
                        ran_at: observation.ran_at,
                        environment_fingerprint: observation.environment_fingerprint.clone(),
                        executor_id: observation.executor_id.clone(),
                        reusable: observation.reusable,
                    };
                    let attempt = match existing {
                        Ok(Some(existing)) => Ok(existing),
                        Ok(None) => {
                            #[cfg(any(test, feature = "test-utils"))]
                            {
                                let pause = OBSERVATION_INSERT_PAUSES
                                    .lock()
                                    .unwrap()
                                    .remove(&observation.id);
                                if let Some((reached, paused)) = pause {
                                    if reached.send(()).is_ok() {
                                        let _ = paused.await;
                                    }
                                }
                            }
                            match record_observation(db.clone(), observation.clone()) {
                                Ok(attachment) => {
                                    warn_unattached(&observation.id, &attachment);
                                    cairn_db::storage::address_numbers::number_of(
                                            db,
                                            cairn_db::storage::address_numbers::Numbered::CheckObservation,
                                            None,
                                            &observation.id,
                                        )
                                        .await
                                        .map(|number| cairn_domain::RecordedCheckObservation {
                                            number: number.unwrap_or_default(),
                                            ..identity
                                        })
                                        .map_err(crate::cache::ObservationWriteError::Transient)
                                }
                                Err(error @ crate::cache::ObservationWriteError::Refused(_))
                                    if replay.is_some() =>
                                {
                                    find_recorded()
                                        .await
                                        .and_then(|existing| existing.ok_or(error))
                                }
                                Err(error) => Err(error),
                            }
                        }
                        Err(error) => Err(error),
                    };
                    match &attempt {
                        Err(crate::cache::ObservationWriteError::Transient(error))
                            if retry_recording =>
                        {
                            log::error!(
                                        "remote check observation {} could not commit: {error}; retaining its result and retrying the same immutable write",
                                        observation.id
                                    );
                            #[cfg(any(test, feature = "test-utils"))]
                            crate::retry_probe::notify_adoption_retry(&observation.id, error);
                            tokio::time::sleep(cairn_fleet::check_adoptions::RETAINED_RESULT_RETRY)
                                .await;
                            continue;
                        }
                        Err(crate::cache::ObservationWriteError::Refused(error)) => {
                            log::error!(
                                "check observation {} was refused: {error}; it is not recorded",
                                observation.id
                            );
                            if let (true, Some(host), Some(request)) =
                                (retry_recording, diagnostic_host, request_identity.as_ref())
                            {
                                lose_check_claim(
                                            host,
                                            request,
                                            &format!("its observation {} was refused, so the result is not recorded: {error}", observation.id),
                                        )
                                        .await;
                            }
                        }
                        _ => {}
                    }
                    break attempt.map_err(String::from);
                };
                let (recorded, not_recorded) = match recording {
                    Ok(identity) => {
                        if let Some(host) = diagnostic_host {
                            host.invalidate_project_check_results(project_id);
                            host.observation_recorded(project_id, &identity.id);
                        }
                        let reason = provenance.as_ref().is_some_and(|meta| {
                                meta.executor_id != cairn_config::fleet::COLOCATED_EXECUTOR_ID
                                    && meta.environment_fingerprint.is_empty()
                            }).then(|| "the selected legacy executor did not report a complete verdict environment identity".to_string());
                        (Some(identity), reason)
                    }
                    Err(error) => {
                        log::warn!("failed to record immutable check observation: {error}");
                        (
                            None,
                            Some(format!(
                                "{}{error}",
                                crate::run::batch::OBSERVATION_WRITE_FAILED
                            )),
                        )
                    }
                };
                if failure_kind.is_some_and(CheckFailureKind::is_infrastructure) {
                    let _ = store_check_result(db.clone(), legacy_write);
                }
                if let Some(crate::run::batch::PublicationRole::Publisher(guard)) = role {
                    guard.published(recorded.clone());
                }
                (recorded, true, not_recorded)
            }
        };

        if let Some(source) = recorded.as_ref() {
            let retry_projection = request_identity.as_ref().is_some_and(|request| {
                diagnostic_host.is_some_and(|host| host.fleet().check_claim(request).is_some())
            });
            loop {
                let projected = async {
                    if request_identity.is_some()
                        && reusable_verdict_for_plan(
                            db.clone(),
                            project_id,
                            commit.governing_revision,
                            plan,
                            input_hash,
                            effective_env,
                        )
                        .is_some_and(|reused| reused.source_observation_id == source.id)
                    {
                        record_cached_check_observation(
                            db.clone(),
                            CachedCheckObservationWrite {
                                manual_handle: None,
                                project_id: project_id.to_string(),
                                commit_sha: commit.evaluated.to_string(),
                                governing_revision: commit.governing_revision.clone(),
                                tree_hash: tree_hash.to_string(),
                                check_name: plan.name.clone(),
                                input_hash: input_hash.clone(),
                                environment_fingerprint: source.environment_fingerprint.clone(),
                                result_schema_version:
                                    crate::check_identity::CHECK_RESULT_SCHEMA_VERSION as i64,
                                source_observation_id: source.id.clone(),
                                evaluated_at: chrono::Utc::now().timestamp_millis(),
                            },
                        )?;
                    }
                    if let Some(handle) = producer.request_id.as_deref() {
                        let attachment = crate::cache::attach_manual_check_observation(
                            db,
                            project_id,
                            handle,
                            &source.id,
                            commit.evaluated,
                            tree_hash,
                            input_hash,
                            "fresh",
                        )
                        .await?;
                        warn_unattached(&source.id, &attachment);
                    }
                    Ok::<_, crate::cache::ObservationWriteError>(())
                }
                .await;
                match projected {
                    Ok(()) => break,
                    Err(crate::cache::ObservationWriteError::Transient(error))
                        if retry_projection =>
                    {
                        log::error!(
                                    "check observation {} is durable, but consumer projection failed: {error}; retaining the result and retrying",
                                    source.id
                                );
                        #[cfg(any(test, feature = "test-utils"))]
                        crate::retry_probe::notify_adoption_retry(&source.id, &error);
                        tokio::time::sleep(cairn_fleet::check_adoptions::RETAINED_RESULT_RETRY)
                            .await;
                    }
                    Err(error) => {
                        if let (
                            crate::cache::ObservationWriteError::Refused(reason),
                            true,
                            Some(host),
                            Some(request),
                        ) = (
                            &error,
                            retry_projection,
                            diagnostic_host,
                            request_identity.as_ref(),
                        ) {
                            log::error!(
                                        "check observation {} is durable, but its consumer projection was refused: {reason}",
                                        source.id
                                    );
                            lose_check_claim(
                                        host,
                                        request,
                                        &format!("observation {} is recorded, but its consumer projection was refused: {reason}", source.id),
                                    )
                                    .await;
                        }
                        not_recorded = Some(error.to_string());
                        break;
                    }
                }
            }
        }
        if let (Some(host), Some(request), Some(recorded)) = (
            diagnostic_host,
            request_identity.as_ref(),
            recorded.as_ref(),
        ) {
            loop {
                let settlement = async {
                    host.fleet()
                        .record_check_claim_observation(request, &plan.name, &recorded.id)
                        .await?;
                    if !host.fleet().is_check_adoption_reloaded(request)
                        && producer.consumer != CheckConsumer::MainCadence
                        && !(producer.consumer == CheckConsumer::Write
                            && producer.request_id.is_some())
                        && !delivered_by_request
                        && host.fleet().check_claim(request).is_some()
                    {
                        if let Some(guard) = consumer_guard.as_ref() {
                            guard.deliver(&recorded.id).await?;
                        } else {
                            let consumer = producer.consumer.as_str();
                            let consumer_ref = &producer.consumer_ref;
                            host.fleet()
                                .deliver_check_consumer(
                                    request,
                                    &plan.name,
                                    consumer,
                                    consumer_ref,
                                    &recorded.id,
                                )
                                .await?;
                        }
                    }
                    Ok::<(), crate::cache::ObservationWriteError>(())
                }
                .await;
                match settlement {
                    Ok(()) => break,
                    Err(crate::cache::ObservationWriteError::Transient(error)) => {
                        log::error!(
                                    "check observation {} committed, but claim settlement failed: {error}; retaining the result and retrying without acknowledgement",
                                    recorded.id
                                );
                        #[cfg(any(test, feature = "test-utils"))]
                        crate::retry_probe::notify_adoption_retry(&recorded.id, &error);
                        tokio::time::sleep(cairn_fleet::check_adoptions::RETAINED_RESULT_RETRY)
                            .await;
                    }
                    Err(crate::cache::ObservationWriteError::Refused(error)) => {
                        log::error!(
                                    "check observation {} committed, but its claim settlement was refused: {error}",
                                    recorded.id
                                );
                        lose_check_claim(
                                    host,
                                    request,
                                    &format!("observation {} is recorded, but its claim settlement was refused: {error}", recorded.id),
                                )
                                .await;
                        break;
                    }
                }
            }
        }
        if let (true, Some(host), Some(implied), Some(meta), Some(recorded)) = (
            published_here,
            diagnostic_host,
            classification
                .as_ref()
                .and_then(|classification| classification.implied_requirement.clone()),
            provenance.as_ref(),
            recorded.as_ref(),
        ) {
            host.fleet()
                .learn_project_requirement(
                    project_id,
                    implied.capability,
                    implied.repository,
                    &meta.executor_id,
                    &recorded.id,
                )
                .await;
        }

        if published_here && failure_kind.is_some_and(CheckFailureKind::is_infrastructure) {
            match claim_infra_escalation(
                db.clone(),
                project_id,
                &plan.name,
                input_hash,
                &infra_scope,
            ) {
                Ok(true) => log::error!(
                    "check infrastructure failure: {}",
                    serde_json::json!({
                        "escalation": "suppressed",
                        "check": plan.name,
                        "projectId": project_id,
                        "inputHash": input_hash,
                        "jobId": job_id,
                        "suiteId": tool_use_id,
                        "bound": crate::cache::OBSERVED_INFRA_FAILURE_BOUND,
                        "lastDiagnostic": output_tail,
                        "consequence": "Cairn has stopped executing this check for these inputs. It \
                                        runs again when its inputs change, or for these same inputs \
                                        once the repair this failure names moves its identity: \
                                        a machine re-measured or declared repaired, or the \
                                        fleet that can run it changing.",
                    })
                ),
                Ok(false) => {}
                Err(error) => log::warn!(
                    "failed to claim the infrastructure escalation for check {:?}: {error}",
                    plan.name
                ),
            }
        }

        let outcome = CheckOutcome {
            left_running: None,
            consumer_guard,
            name: plan.name.clone(),
            passed,
            exit_code,
            failure_kind,
            parsed,
            output_tail,
            cached: false,
            duration_ms,
            suppressed_after: None,
            recorded,
            not_recorded,
            cancelled: None,
        };
        let (state, annotation) = board_entry(&plan.command, &outcome);
        board.transition(index, state, annotation);
        return (index, outcome);
    }
}
