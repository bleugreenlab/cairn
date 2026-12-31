use super::*;

pub struct JobVerdictResult {
    pub coordinate: String,
    pub exit_code: Option<i32>,
    pub output: String,
    pub timed_out: bool,
}

pub async fn execute_job_verdict(
    host: &dyn ChecksHost,
    job_id: &str,
    name: &str,
    command: &str,
) -> Result<JobVerdictResult, String> {
    let db = cairn_core_base::routing::owning_db_for_job(host.dbs(), job_id)
        .await
        .map_err(|error| error.to_string())?;
    let job_id_owned = job_id.to_string();
    let (project_id, project_key, branch, repository) = db
        .read(move |conn| {
            let job_id = job_id_owned.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT j.project_id, p.key, j.branch, p.repo_path
                         FROM jobs j
                         JOIN projects p ON p.id = j.project_id
                         WHERE j.id = ?1 AND j.branch IS NOT NULL
                         LIMIT 1",
                        (job_id.as_str(),),
                    )
                    .await?;
                let row = rows.next().await?.ok_or_else(|| {
                    cairn_core_base::storage::DbError::Row(format!(
                        "checkpoint job {job_id} has no resolvable branch coordinate"
                    ))
                })?;
                Ok((row.text(0)?, row.text(1)?, row.text(2)?, row.text(3)?))
            })
        })
        .await
        .map_err(|error| error.to_string())?;

    let repository_path = std::path::PathBuf::from(&repository);
    let coordinate_repository = {
        let jj_binary_path = host.jj_binary_path().to_string();
        let config_dir = host.config_dir().to_path_buf();
        let project_repo = repository_path.clone();
        tokio::task::spawn_blocking(move || {
            let jj = cairn_core_base::jj::environment(&jj_binary_path, &config_dir);
            cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &project_repo)
        })
        .await
        .map_err(|error| format!("checkpoint coordinate repository task failed: {error}"))??
    };
    let store_dir = coordinate_repository.clone();
    let coordinate = cairn_vcs::resolve_coordinate(&coordinate_repository, &branch)
        .await
        .map_err(|error| format!("checkpoint branch '{branch}' is unresolvable: {error}"))?;

    let request = job_verdict_request(
        host,
        &db,
        JobVerdictTarget {
            project_id,
            project_key,
            repository,
            store_dir,
            coordinate: coordinate.clone(),
        },
        job_id,
        name,
        command,
    )
    .await?;
    let outcome = submit_planned_check(host, request).await?;
    let result = outcome
        .results
        .into_iter()
        .find_map(|(index, result)| (index == 0).then_some(result))
        .ok_or_else(|| "checkpoint executor returned no result".to_string())?
        .map_err(|error| match error {
            CheckExecutionFailure::Process(error) => error,
            CheckExecutionFailure::Substrate(failure) => {
                log::warn!(
                    "checkpoint check infrastructure failure: {}",
                    serde_json::json!({
                        "jobId": job_id,
                        "checkpoint": name,
                        "substrateDiagnostic": failure.diagnostic(),
                    })
                );
                failure.agent_message()
            }
            CheckExecutionFailure::Suppressed(suppressed) => suppressed_check_message(&suppressed),
            CheckExecutionFailure::NotPlaceable(reason)
            | CheckExecutionFailure::UnknownExecutorName(reason)
            | CheckExecutionFailure::ConfigUnreadable(reason)
            | CheckExecutionFailure::BaseCompileHeld(reason) => reason,
            CheckExecutionFailure::LeftRunning(attempt) => left_running_message(&attempt),
            CheckExecutionFailure::Cancelled(cause) => format!(
                "Cairn cancelled this check before it produced a verdict: {}.",
                cause.sentence()
            ),
        })?;
    Ok(JobVerdictResult {
        coordinate,
        exit_code: result.exit_code,
        output: result.output,
        timed_out: result.timed_out,
    })
}

#[doc(hidden)]
pub struct JobVerdictTarget {
    #[doc(hidden)]
    pub project_id: String,
    #[doc(hidden)]
    pub project_key: String,
    #[doc(hidden)]
    pub repository: String,
    #[doc(hidden)]
    pub store_dir: PathBuf,
    #[doc(hidden)]
    pub coordinate: String,
}

#[doc(hidden)]
pub async fn job_verdict_request(
    host: &dyn ChecksHost,
    db: &LocalDb,
    target: JobVerdictTarget,
    job_id: &str,
    name: &str,
    command: &str,
) -> Result<PlannedCheckRequest, String> {
    let sealed_workspace_check = host
        .seal_workspace_command(
            db,
            &target.project_id,
            &target.store_dir,
            &target.coordinate,
        )
        .await?;
    let JobVerdictTarget {
        project_id,
        project_key,
        repository,
        store_dir,
        coordinate,
    } = target;
    Ok(PlannedCheckRequest {
        producer: CheckProducer::new(CheckConsumer::Requested, job_id),
        project_id: project_id.clone(),
        repository,
        store_dir,
        sealed_commit: coordinate.clone(),
        requesting_job_id: job_id.to_string(),
        owner: cairn_common::executor_protocol::CellOwnerRef {
            project_id,
            project_key: Some(project_key),
            issue_number: None,
            job_id: Some(job_id.to_string()),
            execution_seq: None,
            node_kind: Some(name.to_string()),
        },
        priority: CellPriority::ReviewCheck,
        // WHY: Do not forward the coordinator's PATH; tools resolve on the selected executor.
        env: Vec::new(),
        item: PlannedCheckBatchItem {
            explicit_executor_name: None,
            sealed_workspace_check,
            recording_plan: None,
            index: 0,
            name: name.to_string(),
            input_hash: coordinate.clone(),
            resource_identity: CheckResourceIdentityInput::Checkpoint {
                name: name.to_string(),
                command: command.to_string(),
            },
            command: command.to_string(),
            stream_id: format!("checkpoint:{job_id}"),
            env: Vec::new(),
            transport: Default::default(),
            verdict_environment_names: Vec::new(),
            timeout_ms: 0,
            executor: None,
            verdict_platforms: vec![crate::check_identity::gating_platform().to_string()],
            resource_class: CheckResourceClass::Shared,
            infra_scopes: InfraScopes::head_only(job_id, &coordinate),
            avoid_executor_ids: Vec::new(),
        },
        run_context: None,
        status_board: None,
        on_complete: None,
        seat: cairn_fleet::seat::CheckSeat::Ordinary,
        publication: None,
    })
}
