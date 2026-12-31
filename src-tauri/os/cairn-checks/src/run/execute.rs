use super::*;

pub type ReleaseOnDrop = Box<dyn Send>;

#[derive(Debug)]
pub enum ContractRunError {
    RequestClosed,
    Other(String),
}

impl From<String> for ContractRunError {
    fn from(error: String) -> Self {
        Self::Other(error)
    }
}

impl std::fmt::Display for ContractRunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RequestClosed => write!(f, "the check request closed before it was seated"),
            Self::Other(error) => write!(f, "{error}"),
        }
    }
}

#[doc(hidden)]
pub const UNCACHED_RETRY_PREFIX: &str = "export CAIRN_BUILD_SERVICE_UNFIT=1\n";

pub fn uncached_retry_command(command: &str) -> String {
    format!("{UNCACHED_RETRY_PREFIX}{command}")
}

#[doc(hidden)]
pub fn require_snapshot_command(
    expected: &str,
    submitted: &str,
) -> Result<(), CheckExecutionFailure> {
    if submitted == expected || submitted == uncached_retry_command(expected) {
        Ok(())
    } else {
        Err(CheckExecutionFailure::substrate(
            SubstrateFailureShape::Result,
            "manual check command diverged from its immutable contract snapshot",
        ))
    }
}

#[derive(Clone, Debug)]
#[doc(hidden)]
pub struct AdoptedAttempt {
    pub request_id: String,
    pub attempt_id: String,
    pub executor_id: String,
    pub item_index: usize,
    pub item_count: usize,
}

#[doc(hidden)]
pub async fn execute_adopted_check_item(
    host: &dyn ChecksHost,
    db: Arc<LocalDb>,
    claim: &cairn_core_base::storage::check_lane_adoptions::Claim,
    item_index: usize,
) -> Result<ManualConfiguredCheckResult, String> {
    let value = claim.recording_plans.get(item_index).ok_or_else(|| {
        format!(
            "request {} has no recording contract for item {item_index}",
            claim.request_id
        )
    })?;
    let recording: CheckAdoptionRecordingPlan =
        serde_json::from_value(value.clone()).map_err(|error| {
            format!(
                "request {} item {item_index} has an unreadable recording contract: {error}",
                claim.request_id
            )
        })?;
    if claim.check_names.get(item_index) != Some(&recording.plan.name)
        || claim.input_hashes.get(item_index) != Some(&recording.input_hash)
        || claim.commit_sha != recording.evaluated_commit
    {
        return Err(format!(
            "request {} item {item_index} recording contract disagrees with its granted suite, input hash, or commit",
            claim.request_id
        ));
    }
    let project_key = db
        .query_opt_text(
            "SELECT key FROM projects WHERE id=?1",
            (claim.project_id.clone(),),
        )
        .await
        .map_err(|error| error.to_string())?
        .ok_or("the adoption project no longer exists")?;
    recording
        .governing_revision
        .validate_for_project(&claim.project_id)?;
    if let Some(name) = recording
        .plan
        .name
        .strip_prefix(cairn_config::project_settings::CONTRIBUTION_CHECK_PREFIX)
    {
        host.requested_upstream_check(
            &db,
            &claim.project_id,
            name,
            Some(&recording.governing_revision),
        )
        .await?;
    } else if matches!(
        recording.governing_revision,
        ConfigRevision::WorkspaceCommit { .. }
    ) {
        let repository = db
            .query_opt_text(
                "SELECT repo_path FROM projects WHERE id=?1",
                (claim.project_id.clone(),),
            )
            .await
            .map_err(|error| error.to_string())?
            .ok_or("the adoption project has no repository")?;
        host.checks_contract(
            &db,
            &claim.project_id,
            Path::new(&repository),
            &recording.evaluated_commit,
            &recording.governing_revision,
        )
        .await
        .map_err(|error| error.manual_diagnostic(&recording.evaluated_commit))?;
    }
    let coordinate = crate::cache::SealedCheckCoordinate::new(
        &recording.evaluated_commit,
        recording.governing_revision.clone(),
        &recording.tree_hash,
        &recording.input_hash,
    );
    let keyed = vec![(recording.plan.clone(), recording.input_hash.clone())];
    let identity = (claim.request_id.clone(), claim.attempt_id.clone());
    let executor = claim.executor_id.clone();
    let item_count = claim.check_names.len();
    let result_shape = recording.result_shape;
    if matches!(result_shape, CheckAdoptionResultShape::Single) && item_count != 1 {
        return Err("a single-command adoption contract names multiple batch items".into());
    }
    host.fleet().defer_result_ack(&identity.0).retain();
    let executed = host.fleet().bind_adopted(identity.clone(), &executor).await;
    let current = cairn_core_base::storage::check_lane_adoptions::lookup(
        &host.dbs().local,
        &identity.0,
        &identity.1,
    )
    .await
    .map_err(|error| error.to_string())?
    .ok_or("the adopted physical grant no longer has a durable claim")?;
    if matches!(current.state.as_str(), "lost" | "cancelled")
        || host.fleet().check_claim(&identity).is_none()
    {
        return Err(current.evidence.unwrap_or_else(|| {
            "the fleet settled or released the adopted physical grant before recording".into()
        }));
    }
    let submitted_identity = identity.clone();
    let outcomes = run_planned_checks_with_board(
        db.clone(),
        &claim.project_id,
        CheckRunCommit {
            evaluated: &recording.evaluated_commit,
            governing_revision: &recording.governing_revision,
        },
        &recording.tree_hash,
        &recording.job_id,
        &keyed,
        &[coordinate],
        &[InfraScopes::head_only(
            &recording.job_id,
            &recording.evaluated_commit,
        )],
        &recording.tool_use_id,
        &recording.producer,
        CheckExecMode::Shared,
        Some(host),
        None,
        &recording.verdict_environment,
        true,
        move |_, _, _| {
            let identity = submitted_identity.clone();
            let outcome = executed.outcome.clone();
            let account = executed.account.clone();
            async move {
                let mut result = match result_shape {
                    CheckAdoptionResultShape::Batch => {
                        split_write_check_batch_outcome(outcome, &account, item_count)
                            .0
                            .remove(item_index)
                    }
                    CheckAdoptionResultShape::Single => {
                        check_result_from_cell_outcome(outcome, &account, None)
                    }
                };
                if let Ok(result) = &mut result {
                    result.publication = Some(
                        crate::run::batch::PublicationCoordination::for_request(identity),
                    );
                }
                result
            }
        },
        |_| {},
    )
    .await;
    let outcome = outcomes
        .into_iter()
        .next()
        .ok_or("the adopted item produced no outcome")?;
    if outcome.failure_kind == Some(CheckFailureKind::BaseCompileHeld) {
        host.fleet()
            .withdraw_check_consumer(
                &identity,
                &recording.plan.name,
                recording.producer.consumer.as_str(),
                &recording.producer.consumer_ref,
                &outcome.output_tail,
            )
            .await?;
    } else if outcome.left_running.is_none() {
        let observation = outcome.recorded.as_ref().ok_or_else(|| {
            outcome
                .not_recorded
                .clone()
                .unwrap_or_else(|| "the adopted item produced no durable observation".into())
        })?;
        host.fleet()
            .record_check_claim_observation(&identity, &recording.plan.name, &observation.id)
            .await?;
    }
    if let Some(lost) = cairn_core_base::storage::check_lane_adoptions::lookup(
        &host.dbs().local,
        &identity.0,
        &identity.1,
    )
    .await
    .map_err(|error| error.to_string())?
    .filter(|claim| claim.state == "lost")
    {
        return Err(lost
            .evidence
            .unwrap_or_else(|| "the adopted grant was settled lost while recording".into()));
    }
    Ok(manual_configured_check_result(
        &recording.plan.name,
        &project_key,
        recording.evaluated_commit,
        recording.tree_hash,
        recording.input_hash,
        Some(&recording.plan.command),
        outcome,
    ))
}

pub fn recordable_without_adopter(
    claim: &cairn_core_base::storage::check_lane_adoptions::Claim,
) -> bool {
    claim.recording_plans.len() == claim.check_names.len()
        && !claim.recording_plans.iter().any(serde_json::Value::is_null)
        && !claim
            .evidence
            .as_deref()
            .is_some_and(|evidence| evidence.starts_with("not adoptable:"))
}

pub async fn record_unowned_adoption(
    host: &dyn ChecksHost,
    claim: cairn_core_base::storage::check_lane_adoptions::Claim,
) {
    let identity = (claim.request_id.clone(), claim.attempt_id.clone());
    let db = match cairn_core_base::routing::owning_db_for_project(host.dbs(), &claim.project_id)
        .await
    {
        Ok(db) => db,
        Err(error) => {
            lose_check_claim(
                host,
                &identity,
                &format!(
                    "no live consumer remained, and its project store is unavailable: {error}"
                ),
            )
            .await;
            return;
        }
    };
    for index in 0..claim.check_names.len() {
        if let Err(error) = execute_adopted_check_item(host, db.clone(), &claim, index).await {
            log::warn!(
                "retained result of request {} with no live consumer was not recorded: {error}",
                claim.request_id
            );
            lose_check_claim(
                host,
                &identity,
                &format!(
                    "no live consumer remained, and its result could not be recorded: {error}"
                ),
            )
            .await;
            return;
        }
    }
}

#[doc(hidden)]
pub struct CheckRunProducer {
    pub identity: CheckProducer,
    pub adopt: Option<AdoptedAttempt>,
    pub tool_use_id: String,
    pub node_kind: String,
    pub owner_job_id: Option<String>,
    pub seat: cairn_fleet::seat::CheckSeat,
}

#[derive(Clone)]
pub struct ContractSubmission {
    producer: CheckProducer,
    project_id: String,
    repository: String,
    store_dir: PathBuf,
    sealed_commit: String,
    requesting_job_id: String,
    owner_job_id: Option<String>,
    node_kind: String,
    priority: CellPriority,
    pub item: PlannedCheckBatchItem,
    seat: cairn_fleet::seat::CheckSeat,
    project_caches: Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>,
}

impl ContractSubmission {
    pub fn request(
        self,
        command: String,
        stream_id: String,
        status_board: Option<CheckStatusBoard>,
    ) -> PlannedCheckBatchRequest {
        let mut batch = PlannedCheckRequest {
            producer: self.producer,
            project_id: self.project_id.clone(),
            repository: self.repository,
            store_dir: self.store_dir,
            sealed_commit: self.sealed_commit,
            requesting_job_id: self.requesting_job_id,
            owner: cairn_common::executor_protocol::CellOwnerRef {
                project_id: self.project_id,
                project_key: None,
                issue_number: None,
                job_id: self.owner_job_id,
                execution_seq: None,
                node_kind: Some(self.node_kind),
            },
            priority: self.priority,
            env: Vec::new(),
            item: PlannedCheckBatchItem {
                command,
                stream_id,
                ..self.item
            },
            run_context: None,
            status_board,
            on_complete: None,
            seat: self.seat,
            publication: None,
        }
        .into_batch(MutationPolicy::PureVerdict);
        batch.project_caches = self.project_caches;
        batch
    }
}

pub async fn contract_submission(
    host: &dyn ChecksHost,
    contract: &CheckContractSnapshot,
    producer: &CheckRunProducer,
) -> Result<ContractSubmission, String> {
    let check_name = contract.plan.name.as_str();
    let transport = {
        let change = contract.change.clone();
        let name = check_name.to_string();
        tokio::task::spawn_blocking(move || base_relative_transport_for(&change, &name))
            .await
            .map_err(|error| format!("manual check transport task failed: {error}"))
            .and_then(|transport| transport)
    }
    .map_err(|error| {
        format!(
            "Manual-check planning infrastructure failure: could not compute the base-relative \
             inputs {check_name} runs against: {error}"
        )
    })?;
    let priority = CellPriority::ReviewCheck;
    let context = &contract.context;
    let explicit_executor_name = if producer.identity.consumer == CheckConsumer::Requested {
        contract
            .placement
            .explicit_executor_name()
            .map(str::to_string)
    } else {
        None
    };
    let infra_scopes = plan_infra_scopes(
        Some(host),
        InfraScopeInputs {
            project_id: &context.project_id,
            workspace_policy: contract.workspace_policy.as_ref(),
            job_id: &context.job_id,
            commit_sha: &context.commit_sha,
            repository: &contract.repository_path,
            mutation_policy: MutationPolicy::PureVerdict,
            work_class: cairn_fleet::check_declaration::check_placement_work_class(priority),
        },
        &[CheckPlacementQuestion {
            explicit_executor_name: explicit_executor_name.clone(),
            selector: contract.placement.selector.clone(),
            verdict_platforms: contract.placement.verdict_platforms.clone(),
            cross_verdict_targets: if producer.identity.consumer == CheckConsumer::MainCadence {
                Vec::new()
            } else {
                crate::run::wire::declared_cross_verdict_targets(&contract.configured_check)
            },
            compiles_rust: CheckPlacementQuestion::command_compiles_rust(&contract.plan.command),
        }],
    )
    .await;
    let mut item = manual_check_batch_item(
        check_name,
        &context.input_hash,
        &contract.configured_check,
        &contract.placement,
        &contract.plan,
        contract.timeout_ms,
        infra_scopes[0].clone(),
        transport,
    );
    item.explicit_executor_name = explicit_executor_name;
    item.sealed_workspace_check = contract.sealed_workspace_check.clone();
    if contract.project_caches.is_some() && crate::run::impact_slice::runner_globs(&item).is_some()
    {
        return Err("project caches cannot be projected into a heterogeneous runner check".into());
    }
    Ok(ContractSubmission {
        producer: producer.identity.clone(),
        project_id: context.project_id.clone(),
        repository: contract.repository_path.clone(),
        store_dir: cairn_core_base::jj::project_store_dir(
            host.config_dir(),
            Path::new(&contract.repository_path),
        ),
        sealed_commit: context.commit_sha.clone(),
        requesting_job_id: context.job_id.clone(),
        owner_job_id: producer.owner_job_id.clone(),
        node_kind: producer.node_kind.clone(),
        priority,
        item,
        seat: producer.seat.clone(),
        project_caches: contract.project_caches.clone(),
    })
}

#[doc(hidden)]
pub async fn execute_check_contract(
    host: &dyn ChecksHost,
    db: Arc<LocalDb>,
    contract: CheckContractSnapshot,
    producer: CheckRunProducer,
    retry: bool,
    progress: ManualCheckProgress,
) -> Result<ManualConfiguredCheckResult, String> {
    execute_prepared_check_contract(host, db, contract, producer, retry, progress, None)
        .await
        .map_err(|error| error.to_string())
}

pub async fn execute_prepared_check_contract(
    host: &dyn ChecksHost,
    db: Arc<LocalDb>,
    contract: CheckContractSnapshot,
    producer: CheckRunProducer,
    retry: bool,
    progress: ManualCheckProgress,
    preparation: Option<(
        ReleaseOnDrop,
        &cairn_fleet::execution_lifetime::PlacementStop,
    )>,
) -> Result<ManualConfiguredCheckResult, ContractRunError> {
    if let Some(adopt) = &producer.adopt {
        drop(preparation);
        let claim = host
            .fleet()
            .check_claim(&(adopt.request_id.clone(), adopt.attempt_id.clone()))
            .ok_or_else(|| "the adopted physical grant has no open durable claim".to_string())?;
        if claim.executor_id != adopt.executor_id
            || claim.check_names.len() != adopt.item_count
            || claim.check_names.get(adopt.item_index) != Some(&contract.plan.name)
            || claim.input_hashes.get(adopt.item_index) != Some(&contract.context.input_hash)
        {
            return Err(
                "the rebuilt check contract does not match its adopted physical item"
                    .to_string()
                    .into(),
            );
        }
        let mut result = execute_adopted_check_item(host, db, &claim, adopt.item_index).await?;
        result.selection = contract.related.as_ref().map(|related| related.label(None));
        result.capture = contract
            .capture
            .filter(|capture| capture.head_after == result.commit_sha);
        return Ok(result);
    }
    let mut submission = contract_submission(host, &contract, &producer).await?;
    let check_name = contract.plan.name.clone();
    let check_name = check_name.as_str();
    let capture = contract.capture;
    let related = contract.related;
    let placement = contract.placement;
    let context = contract.context;
    let mut plan = contract.plan;
    if let Some(warning) = crate::check_placement::unknown_executor_name_warning(
        host.fleet(),
        placement.selector.as_ref(),
    ) {
        plan.reuse_refusal = Some(warning);
    }
    let keyed = vec![(plan.clone(), context.input_hash.clone())];
    let sealed_coordinates = vec![contract.sealed_coordinate];
    let progress_notify = progress.clone();
    let request_cell: Arc<std::sync::Mutex<Option<String>>> = Arc::default();
    let noted_request = request_cell.clone();
    let mut status_board = CheckStatusBoard::new(
        keyed.iter().map(|(plan, _)| plan.name.clone()),
        Arc::new(move |checks, phase| {
            let request_id = noted_request.lock().unwrap().clone();
            progress_notify(manual_progress_update(&checks, phase, request_id))
        }),
    );
    status_board.request = request_cell;
    let CheckRunProducer {
        identity: producer_identity,
        tool_use_id,
        ..
    } = producer;
    let project_id = context.project_id.clone();
    let job_id = context.job_id.clone();
    let commit_sha = context.commit_sha.clone();
    let snapshot_command = plan.command.clone();
    submission.item.recording_plan = Some(CheckAdoptionRecordingPlan::new(
        &plan,
        &sealed_coordinates[0],
        &job_id,
        &tool_use_id,
        &submission.item.env,
        &producer_identity,
    ));
    let infra_scopes = vec![submission.item.infra_scopes.clone()];
    let submission_host = host.handle();
    let submission_tool = tool_use_id.clone();
    let attempts = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
    let submitted_attempts = attempts.clone();
    // WHY: Finish in-flight repository preparation before releasing its slot, even if the
    // request was cancelled. The placement stop still prevents any late fleet submission.
    let stop = preparation.map(|(permit, stop)| {
        drop(permit);
        stop
    });
    let execution = async {
        let outcomes = run_planned_checks_with_board(
            db.clone(),
            &project_id,
            CheckRunCommit {
                evaluated: &commit_sha,
                governing_revision: &contract.governing_revision,
            },
            &context.tree_hash,
            &job_id,
            &keyed,
            &sealed_coordinates,
            &infra_scopes,
            &tool_use_id,
            &producer_identity,
            CheckExecMode::Shared,
            Some(host),
            Some(status_board.clone()),
            &[],
            retry,
            move |_index, command, stream_id| {
                let host = submission_host.clone();
                let submission = submission.clone();
                let tool_use_id = submission_tool.clone();
                let snapshot_command = snapshot_command.clone();
                let status_board = status_board.clone();
                let attempts = submitted_attempts.clone();
                async move {
                    require_snapshot_command(&snapshot_command, &command)?;
                    let mut batch_outcome = submit_admitted_check_batch(
                        &*host,
                        submission.request(command, stream_id, Some(status_board)),
                    )
                    .await?;
                    if let Some(request) = &batch_outcome.request {
                        attempts
                            .lock()
                            .unwrap()
                            .push((request.request_id.clone(), request.attempt_id.clone()));
                    }
                    batch_outcome.results.remove(&0).ok_or_else(|| {
                        CheckExecutionFailure::substrate(
                            SubstrateFailureShape::Result,
                            format!("missing manual batch outcome for {tool_use_id}"),
                        )
                    })?
                }
            },
            move |_| {},
        )
        .await;
        let outcome = outcomes.into_iter().next().ok_or_else(|| {
            format!("Cairn lost the result of {check_name}. Run the same command again.")
        })?;
        let attempts = attempts.lock().unwrap().clone();
        for identity in attempts {
            if let Some(claim) = host.fleet().check_claim(&identity) {
                if let Some(recorded) = &outcome.recorded {
                    host.fleet()
                        .record_check_claim_observation(&identity, check_name, &recorded.id)
                        .await?;
                } else if outcome.left_running.is_none()
                    && host.fleet().adoption_owner(&identity).is_some()
                {
                    let evidence = outcome
                        .not_recorded
                        .as_deref()
                        .unwrap_or("the check recorder returned no durable observation");
                    cairn_core_base::storage::check_lane_adoptions::transition(
                        &host.dbs().local,
                        &identity.0,
                        &identity.1,
                        "lost",
                        Some(evidence),
                        None,
                        None,
                    )
                    .await
                    .map_err(|error| format!("could not record lost check claim: {error}"))?;
                    host.fleet()
                        .cancel_adopted(&identity.0, &identity.1, &claim.executor_id);
                }
            }
        }
        let selection = related
            .as_ref()
            .map(|related| related.label(outcome.parsed.as_ref()));
        let mut result = manual_configured_check_result(
            check_name,
            &context.project_key,
            commit_sha,
            context.tree_hash,
            context.input_hash,
            Some(plan.command.as_str()),
            outcome,
        );
        result.selection = selection;
        let machine = result.observation_id.as_deref().and_then(|id| {
            crate::cache::get_check_observation_machine(db.clone(), &project_id, id)
                .ok()
                .flatten()
        });
        let instruments = keyed[0]
            .0
            .verdict_runtime
            .iter()
            .map(|(name, _)| name.clone())
            .collect::<Vec<_>>();
        enrich_manual_check_result(host, &mut result, machine, &placement, &instruments);
        result.capture = capture;
        Ok::<_, String>(result)
    };
    match stop {
        Some(stop) => stop
            .until(execution)
            .await
            .ok_or(ContractRunError::RequestClosed)?,
        None => execution.await,
    }
    .map_err(Into::into)
}
