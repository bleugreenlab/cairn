use super::*;

pub async fn submit_review_check(
    host: &dyn ChecksHost,
    result_identity: cairn_domain::CheckResultIdentity,
    request: CellRequest,
    mut recording_plan: CheckAdoptionRecordingPlan,
) -> Result<CheckExecResult, CheckExecutionFailure> {
    let enrollment_known = host.fleet().enrolled_remotes_loaded();
    if let Some(warning) = unknown_executor_name_warning(host.fleet(), request.executor.as_ref()) {
        return Err(CheckExecutionFailure::UnknownExecutorName(warning));
    }
    let selector = request.executor.clone();
    let build_service = host.build_service();
    if let Some(failure) = active_build_service_failure(&build_service) {
        return Err(CheckExecutionFailure::Substrate(
            SubstrateFailure::new(SubstrateFailureShape::Dispatch, failure)
                .implicating_build_service(),
        ));
    }
    let consumer = recording_plan.producer.consumer.as_str();
    let consumer_ref = recording_plan.producer.consumer_ref.clone();
    let cross_item = (!request.cross_verdict_targets.is_empty()).then(|| {
        crate::run::wire::review_verdict_item(&request, result_identity.clone(), &recording_plan)
    });
    recording_plan.result_shape = if cross_item.is_some() {
        CheckAdoptionResultShape::Batch
    } else {
        CheckAdoptionResultShape::Single
    };
    host.fleet().register_check_claim(
        (request.request_id.clone(), request.attempt_id.clone()),
        cairn_core_base::storage::check_lane_adoptions::Claim {
            executor_protocol_version: None,
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            project_id: result_identity.project_id.clone(),
            check_names: vec![result_identity.check_name.clone()],
            recording_plans: vec![
                serde_json::to_value(recording_plan).map_err(|error| error.to_string())?
            ],
            input_hashes: vec![result_identity.input_hash.clone()],
            platform: request
                .executor
                .as_ref()
                .and_then(|selector| selector.os.clone())
                .unwrap_or_else(|| "any".into()),
            commit_sha: request.base_commit.clone(),
            consumer: consumer.into(),
            consumer_ref,
            executor_id: String::new(),
            machine: String::new(),
            granted_at_ms: 0,
            state: "running".into(),
            stopped_at_ms: None,
            evidence: None,
            observation_id: None,
            updated_ms: 0,
        },
    );
    let identity = (request.request_id.clone(), request.attempt_id.clone());
    let result = check_result_from_delivery(match cross_item {
        Some(item) => {
            host.submit_pure_verdict_check(
                request,
                item,
                None,
                None,
                cairn_fleet::seat::CheckSeat::Ordinary,
            )
            .await
        }
        None => host.submit_pure_verdict(result_identity, request).await,
    });
    if matches!(&result, Err(error) if !matches!(error, CheckExecutionFailure::LeftRunning(_))) {
        lose_check_claim(
            host,
            &identity,
            "the granted check did not deliver an item to its recorder",
        )
        .await;
    }
    if !enrollment_known && found_no_machine(&result) {
        if let Some(warning) = unknown_executor_name_warning(host.fleet(), selector.as_ref()) {
            return Err(CheckExecutionFailure::UnknownExecutorName(warning));
        }
    }
    result
}

#[derive(Debug)]
pub enum ReviewTreeGateResult {
    Green,
    CheckFailed {
        name: String,
        // WHY: Child landing reports a content failure here, but asks for a retry on infrastructure failure.
        detail: String,
    },
    InfrastructureFailure(String),
    ConfigurationWarning {
        name: String,
        // WHY: Child landing blocks on an unknown executor without treating it as a red verdict.
        warning: String,
    },
    Cancelled(String),
}

#[allow(clippy::too_many_arguments)]
pub async fn verify_review_tree(
    host: &dyn ChecksHost,
    result_db: std::sync::Arc<LocalDb>,
    project_id: &str,
    repository: &str,
    planning_root: &Path,
    commit_id: &str,
    base_commit_id: &str,
    tree_hash: &str,
    tree_entries: &[(String, String)],
    changed: &[GraphFileChange],
    requesting_job_id: &str,
    priority: CellPriority,
) -> ReviewTreeGateResult {
    match run_prospective_tree_checks(
        host,
        result_db,
        project_id,
        repository,
        planning_root,
        commit_id,
        base_commit_id,
        tree_hash,
        tree_entries,
        changed,
        requesting_job_id,
        priority,
    )
    .await
    {
        Ok(outcomes) => review_tree_gate_result(outcomes),
        Err(error) => ReviewTreeGateResult::InfrastructureFailure(error),
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn run_prospective_tree_checks(
    host: &dyn ChecksHost,
    result_db: std::sync::Arc<LocalDb>,
    project_id: &str,
    repository: &str,
    planning_root: &Path,
    commit_id: &str,
    base_commit_id: &str,
    tree_hash: &str,
    tree_entries: &[(String, String)],
    changed: &[GraphFileChange],
    requesting_job_id: &str,
    priority: CellPriority,
) -> Result<Vec<CheckOutcome>, String> {
    if changed.is_empty() {
        return Ok(Vec::new());
    }
    let sealed = match host
        .checks_contract_at_commit(&result_db, project_id, Path::new(repository), commit_id)
        .await
    {
        Ok(sealed) => sealed,
        Err(
            CommitChecksContractError::Missing
            | CommitChecksContractError::NoChecks
            | CommitChecksContractError::Untrusted(_),
        ) => return Ok(Vec::new()),
        Err(error) => return Err(error.manual_diagnostic(commit_id)),
    };
    let sealed_workspace_check = sealed.workspace_check_config();
    let CommitChecksContract {
        contract:
            ChecksContract {
                checks,
                extra_inputs,
                ..
            },
        governing_revision,
        workspace_policy,
        ..
    } = sealed;
    if let ConfigRevision::InTreeCommit(defining) = &governing_revision {
        assert_eq!(
            defining, commit_id,
            "a combined-tree gate must be defined by the tree it verifies"
        );
    }
    let gate_repository = PathBuf::from(repository);
    let gate_jj = immutable_read_jj(
        &cairn_core_base::jj::environment(host.jj_binary_path(), host.config_dir()),
        &gate_repository,
        &[commit_id, base_commit_id],
    )?;
    let blobs = TreeBlobs {
        jj: &gate_jj,
        repository: &gate_repository,
    };
    let snapshot = TreeSnapshot::new(Some(tree_entries), &blobs);
    let inputs = ResolvedInputs::resolve(&checks, &extra_inputs, &snapshot);
    let expected_toolchain =
        crate::check_identity::expected_planning_toolchain(&checks, planning_root);
    let mut plans =
        applicable_combined_tree_gate_checks(&checks, &inputs, changed, &expected_toolchain);
    retain_gating_platform_plans(&mut plans, &checks, &crate::check_identity::this_platform());
    if plans.is_empty() {
        return Ok(Vec::new());
    }
    if let Some(error) = plans.iter().find_map(|plan| plan.config_error.as_deref()) {
        return Err(format!("check planning failed before execution: {error}"));
    }
    if workspace_policy.is_some() {
        crate::inputs::workspace_runner_support(&snapshot)?;
    }

    let platform = check_platform_identity();
    let toolchain = check_toolchain_identity();
    let base_entries = key_base_entries(
        &checks,
        &gate_jj,
        &gate_repository,
        base_commit_id,
        commit_id,
        changed,
    );
    let base_findings = if plans
        .iter()
        .any(|plan| crate::lint_baseline::subtracts_base_findings(&plan.name))
    {
        let planned: Vec<String> = plans.iter().map(|plan| plan.name.clone()).collect();
        let governing = crate::lint_baseline::BaselineGoverning::sealed(
            &governing_revision,
            &checks,
            &extra_inputs,
            workspace_policy.as_ref(),
        );
        let (jj, repository, base, head, db, project) = (
            gate_jj.clone(),
            gate_repository.clone(),
            base_commit_id.to_string(),
            commit_id.to_string(),
            result_db.clone(),
            project_id.to_string(),
        );
        let in_tree_contract = host.in_tree_contract();
        tokio::task::spawn_blocking(move || {
            let source = crate::lint_baseline::LintBaselineSource {
                governing: &governing,
                jj: &jj,
                object_repository: &repository,
                repository: &repository,
                base: &base,
                head: &head,
                base_label: None,
            };
            crate::lint_baseline::lint_baseline_for(
                &source,
                db.clone(),
                &project,
                planned.iter().map(String::as_str),
                || in_tree_contract(&source, &db, &project),
            )
        })
        .await
        .map_err(|error| format!("lint baseline task failed: {error}"))?
    } else {
        None
    };
    let mut keyed = key_review_tree_plans(
        plans,
        &checks,
        &inputs,
        tree_entries,
        tree_hash,
        &platform,
        toolchain,
        ChangeBasis::Against {
            changed,
            base_entries: base_entries.as_deref(),
            base_findings: base_findings.as_ref(),
        },
    );

    if let Some(policy) = &workspace_policy {
        for (plan, key) in &mut keyed {
            let check = checks
                .get(&plan.name)
                .expect("planned check retains definition");
            *key = crate::check_identity::workspace_input_hash(key, check, policy, &extra_inputs);
            plan.workspace_inputs_reusable =
                crate::check_identity::workspace_inputs_reusable(policy);
        }
    }

    let attributed_changed = changed;
    let base_content = if keyed
        .iter()
        .any(|(plan, _)| needs_executor_base_content(&plan.name))
    {
        match executor_base_content_bundle(
            &gate_jj,
            &gate_repository,
            base_commit_id,
            commit_id,
            attributed_changed,
        ) {
            Ok(content) => Some(content),
            Err(error) => {
                return Err(format!(
                    "build executor protocol base content from {base_commit_id}: {error}"
                ));
            }
        }
    } else {
        None
    };
    // WHY: Coordinator-local comparison paths cannot be read by a remote cell.
    let mut transport = check_transport(attributed_changed, base_content);
    transport.extend(
        base_findings
            .as_ref()
            .map(crate::lint_baseline::lint_baseline_env),
    );
    let timeouts: Vec<u32> = keyed
        .iter()
        .map(|(plan, _)| {
            resolve_check_timeout_ms(checks.get(&plan.name), DEFAULT_REVIEW_CHECK_TIMEOUT_MS)
        })
        .collect();
    let command_identity_inputs: Vec<_> = keyed
        .iter()
        .map(|(plan, _)| {
            let configured = checks
                .get(&plan.name)
                .expect("planned check must retain its configured definition");
            let mut executed = configured.clone();
            executed.command = plan.command.clone();
            CheckResourceIdentityInput::Configured {
                name: plan.name.clone(),
                check: executed,
                memory_class: plan.memory_class,
            }
        })
        .collect();
    let executors: Vec<_> = keyed
        .iter()
        .map(|(plan, _)| {
            checks
                .get(&plan.name)
                .and_then(|check| check.executor.clone())
        })
        .collect();
    let verdict_platforms: Vec<_> = keyed
        .iter()
        .map(|(plan, _)| {
            checks
                .get(&plan.name)
                .map(crate::check_identity::verdict_platforms)
                .unwrap_or_default()
        })
        .collect();
    let cross_verdict_targets: Vec<_> = keyed
        .iter()
        .map(|(plan, _)| {
            checks
                .get(&plan.name)
                .map(crate::run::wire::declared_cross_verdict_targets)
                .unwrap_or_default()
        })
        .collect();
    let project = project_id.to_string();
    let repository = repository.to_string();
    let commit = commit_id.to_string();
    let job = requesting_job_id.to_string();
    let infra_scopes = plan_infra_scopes(
        Some(host),
        InfraScopeInputs {
            project_id,
            workspace_policy: workspace_policy.as_ref(),
            job_id: requesting_job_id,
            commit_sha: commit_id,
            repository: &repository,
            mutation_policy: MutationPolicy::PureVerdict,
            work_class: cairn_fleet::check_declaration::check_placement_work_class(priority),
        },
        &(0..keyed.len())
            .map(|index| CheckPlacementQuestion {
                explicit_executor_name: None,
                selector: executors[index].clone(),
                verdict_platforms: verdict_platforms[index].clone(),
                cross_verdict_targets: cross_verdict_targets[index].clone(),
                compiles_rust: CheckPlacementQuestion::command_compiles_rust(
                    &keyed[index].0.command,
                ),
            })
            .collect::<Vec<_>>(),
    )
    .await;
    let resolved_owner = host
        .job_coords(&result_db, requesting_job_id)
        .await
        .ok()
        .flatten()
        .map(|coords| cairn_common::executor_protocol::CellOwnerRef {
            project_id: coords.project_id,
            project_key: Some(coords.project_key),
            issue_number: Some(coords.number),
            job_id: Some(requesting_job_id.to_string()),
            execution_seq: Some(coords.exec_seq),
            node_kind: Some(coords.node_segment),
        });
    for ((plan, _), selector) in keyed.iter_mut().zip(&executors) {
        if let Some(warning) = unknown_executor_name_warning(host.fleet(), selector.as_ref()) {
            plan.reuse_refusal = Some(warning);
        }
    }
    let keyed_ref = &keyed;
    let outcomes = {
        let commit_coordinate = CheckRunCommit {
            evaluated: commit_id,
            governing_revision: &governing_revision,
        };
        let sealed_coordinates = sealed_coordinates(commit_coordinate, tree_hash, &keyed);
        let recording_plans: Vec<_> = keyed
            .iter()
            .zip(&sealed_coordinates)
            .map(|((plan, _), coordinate)| {
                CheckAdoptionRecordingPlan::new(
                    plan,
                    coordinate,
                    requesting_job_id,
                    &format!("merge-gate:{requesting_job_id}"),
                    &[],
                    &CheckProducer::new(CheckConsumer::Requested, requesting_job_id),
                )
            })
            .collect();
        run_planned_checks_at_commit_with_env_and_coordinates(
            result_db,
            project_id,
            commit_coordinate,
            tree_hash,
            requesting_job_id,
            &keyed,
            &sealed_coordinates,
            &infra_scopes,
            &format!("merge-gate:{requesting_job_id}"),
            &CheckProducer::new(CheckConsumer::Requested, requesting_job_id),
            CheckExecMode::Isolated,
            Some(host),
            &[],
            move |index, command, _| {
                let project = project.clone();
                let repository = repository.clone();
                let commit = commit.clone();
                let job = job.clone();
                let owner = resolved_owner.clone();
                let env = transport_for_check(&keyed_ref[index].0.name, &transport).to_env();
                let timeout_ms = timeouts[index];
                let executor = executors[index].clone();
                let verdict_platforms = verdict_platforms[index].clone();
                let resource_identity = command_identity_inputs[index].clone();
                let resource_class = keyed_ref[index].0.resource_class;
                let check_name = keyed_ref[index].0.name.clone();
                let recording_plan = recording_plans[index].clone();
                let sealed_workspace_check = sealed_workspace_check.clone();
                async move {
                    let request_id = uuid::Uuid::new_v4().to_string();
                    host.set_turn_end_check_request_id(
                        &job,
                        check_name.clone(),
                        request_id.clone(),
                    );
                    let mut request = build_review_check_request(ReviewCheckWireInput {
                        request_id,
                        attempt_id: uuid::Uuid::new_v4().to_string(),
                        project_id: project.clone(),
                        repository,
                        base_commit: commit,
                        command,
                        owner,
                        env,
                        priority,
                        timeout_ms: timeout_ms.into(),
                        requesting_job_id: job.clone(),
                        executor,
                        verdict_platforms,
                        resource_identity,
                        resource_class,
                    });
                    request.sealed_workspace_check = sealed_workspace_check;
                    let result_identity = cairn_domain::CheckResultIdentity::new(
                        &project,
                        &keyed_ref[index].0.name,
                        &keyed_ref[index].1,
                    );
                    submit_review_check(host, result_identity, request, recording_plan).await
                }
            },
            |_| {},
        )
        .await
    };
    Ok(outcomes)
}

#[doc(hidden)]
pub fn review_tree_gate_result(outcomes: Vec<CheckOutcome>) -> ReviewTreeGateResult {
    let mut cancelled = None;
    for outcome in outcomes {
        if outcome.passed {
            continue;
        }
        if outcome.failure_kind == Some(CheckFailureKind::Cancelled) {
            cancelled.get_or_insert_with(|| {
                format!(
                    "check '{}' {}",
                    outcome.name,
                    outcome.not_recorded.as_deref().unwrap_or("cancelled")
                )
            });
            continue;
        }
        if outcome.failure_kind == Some(CheckFailureKind::UnknownExecutorName) {
            return ReviewTreeGateResult::ConfigurationWarning {
                name: outcome.name,
                warning: outcome.output_tail,
            };
        }
        if outcome
            .failure_kind
            .is_some_and(CheckFailureKind::is_infrastructure)
        {
            return ReviewTreeGateResult::InfrastructureFailure(format!(
                "check '{}': {}",
                outcome.name, outcome.output_tail
            ));
        }
        return ReviewTreeGateResult::CheckFailed {
            name: outcome.name,
            detail: outcome.output_tail,
        };
    }
    match cancelled {
        Some(detail) => ReviewTreeGateResult::Cancelled(detail),
        None => ReviewTreeGateResult::Green,
    }
}
