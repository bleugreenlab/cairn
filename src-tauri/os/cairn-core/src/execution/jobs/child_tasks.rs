use super::*;

pub fn create_child_task(
    orch: &Orchestrator,
    input: CreateChildTaskInput,
) -> Result<CreateChildTaskResult, String> {
    create_child_task_inner(orch, input, None)
}

pub fn create_child_task_attributed(
    orch: &Orchestrator,
    mut input: CreateChildTaskInput,
    actor: &cairn_common::identity::PrincipalRef,
    source: Option<&cairn_db::operator_deliveries::OperatorSource>,
) -> Result<CreateChildTaskResult, String> {
    if let Some(source) = source {
        source.validate_content(&input.prompt)?;
        input.description = "Operator task".to_string();
    }
    create_child_task_inner(orch, input, Some((actor, source)))
}

fn create_child_task_inner(
    orch: &Orchestrator,
    input: CreateChildTaskInput,
    operator: Option<(
        &cairn_common::identity::PrincipalRef,
        Option<&cairn_db::operator_deliveries::OperatorSource>,
    )>,
) -> Result<CreateChildTaskResult, String> {
    let db = run_db({
        let dbs = orch.db.clone();
        let parent_job_id = input.parent_job_id.clone();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &parent_job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let parent_job = run_db(load_job(
        db.clone(),
        input.parent_job_id.clone(),
        "Parent job not found",
    ))?;
    let project_id = parent_job.project_id.clone();
    let issue_id = parent_job.issue_id.clone();
    let thread_id = parent_job.thread_id.clone();
    let execution_id = parent_job.execution_id.clone();

    let roots = orch.library_roots(Some(&project_id))?;
    let mut agent_config: AgentConfig = {
        let file_agent = match config_agents::get_agent(&roots, &input.subagent_type) {
            Ok(Some(agent)) => agent,
            Ok(None) => {
                let agents = config_agents::list_agents(&roots).unwrap_or_default();
                let mut found = None;
                for result in agents {
                    if let ConfigResult::Ok(agent) = result {
                        if agent.name == input.subagent_type {
                            found = Some(agent);
                            break;
                        }
                    }
                }
                found.ok_or_else(|| format!("Agent config not found: {}", input.subagent_type))?
            }
            Err(e) => return Err(format!("Failed to load agent config: {}", e)),
        };
        file_agent.agent_config(&project_id)
    };

    let job_id = ids::mint_child(&project_id);
    let run_id = ids::mint_child(&job_id);
    let session_id = ids::mint_session_id().into_string();
    let now = chrono::Utc::now().timestamp() as i32;

    let record = orch.select_for_agent(
        &project_id,
        input.models.as_deref(),
        &agent_config.models,
        crate::execution::model_selection::SelectionSubject {
            issue_id: issue_id.clone(),
            execution_id: execution_id.clone(),
            node_id: None,
            job_id: Some(job_id.clone()),
        },
    )?;
    let selected_model = Some(record.chosen.model.clone());
    agent_config.selection = Some(record.chosen.clone());
    agent_config.extras = Some(record.extras.clone());

    let branch = parent_job.branch.clone().ok_or_else(|| {
        format!(
            "Cannot create child task: parent job {} has no branch",
            input.parent_job_id
        )
    })?;
    let base_commit = parent_job.base_commit.clone();

    let execution_id = run_db_borrowed(insert_child_with_agent_snapshot(
        orch,
        db.clone(),
        ChildInsert {
            job_id: job_id.clone(),
            run_id: run_id.clone(),
            session_id: session_id.clone(),
            parent_job_id: Some(input.parent_job_id.clone()),
            branch: Some(branch),
            agent_config_id: agent_config.id.clone(),
            project_id: project_id.clone(),
            issue_id: issue_id.clone(),
            execution_id: execution_id.clone(),
            description: input.description.clone(),
            model: selected_model.as_ref().map(|m| m.to_string()),
            selection: Some(record.chosen.clone()),
            base_commit,
            output_contract: None,
            label: None,
            phase: None,
            parent_tool_use_id: None,
            task_index: None,
            now,
        },
    ))?;

    orch.store_job_selection(&job_id, &record)?;

    let turn_id = ids::mint_child(&job_id);
    super::turns::create_initial_turn(orch, &turn_id, &session_id, &job_id)?;

    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::job_db_change_ids(
            "insert",
            &job_id,
            issue_id.as_deref(),
            thread_id.as_deref(),
            execution_id.as_deref(),
            Some(&input.parent_job_id),
            None,
            &project_id,
        ),
    );
    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::run_db_change_ids(
            "insert",
            &run_id,
            Some(&job_id),
            issue_id.as_deref(),
            Some(&project_id),
        ),
    );

    if let Some((actor, source)) = operator {
        let queue_id = ids::mint_child(&job_id);
        let message = crate::messages::queued::enqueue_idempotent_attributed(
            &db,
            &job_id,
            &input.prompt,
            crate::messages::queued::DeliveryUrgency::Queue,
            &queue_id,
            actor,
            source,
        )?;
        run_db_borrowed(crate::messages::queued::claim_all_for_job_async(
            &db, &job_id,
        ))?;
        snapshots::store_transcript_event_with_turn(
            orch,
            &run_id,
            &session_id,
            now,
            Some(&turn_id),
            snapshots::queued_transcript_event(&session_id, &message),
            snapshots::Carries::Nothing,
        )?;
    } else {
        store_launch_event_with_turn(
            orch,
            &run_id,
            &session_id,
            &input.prompt,
            now,
            Some(&turn_id),
        )?;
    }

    let output_schema = OutputSchemaInfo {
        schema: OutputSchema::Preset("return".to_string()),
        artifact_name: Some("result".to_string()),
        confirm_policy: crate::models::ConfirmPolicy::default(),
        tool_name: None,
        description: Some("Submit the task result".to_string()),
    };

    super::start_prepared_job_session(
        orch,
        PreparedJob {
            launch_branch: None,
            resume_json: None,
            job_id: job_id.clone(),
            project_id,
            run_id: run_id.clone(),
            session_id: session_id.clone(),
            session_start: crate::backends::SessionStart::New {
                session_id: session_id.clone(),
            },
            prompt: input.prompt,
            job_model: selected_model,
            agent_config: Some(agent_config),
            artifact_schema_info: Some(output_schema),
            execution_id,
            turn_id,
            start_reason: TurnStartReason::Initial,
            origin: cairn_core_base::storage::LaunchOrigin::Background,
            launch_claim: None,
        },
        None,
    )?;

    Ok(CreateChildTaskResult { job_id, run_id })
}
