use super::*;

pub(crate) fn load_job_prompt_pins(
    orch: &Orchestrator,
    job_id: String,
) -> Result<super::snapshots::JobPromptPins, String> {
    let dbs = orch.db.clone();
    run_db(async move {
        let db = cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
            .await
            .map_err(|error| error.to_string())?;
        super::snapshots::job_prompt_pins(&db, &job_id).await
    })
}

// WHY: Pin writers take this execution lock; read the job model and agent snapshot together to avoid combining two pin revisions.
#[doc(hidden)]
pub fn load_launch_agent_config(
    orch: &Orchestrator,
    job: &mut DbJob,
) -> Result<Option<AgentConfig>, String> {
    if crate::threads::owner_of_job(job) != crate::threads::JobOwner::Thread {
        return load_agent_config(orch, job);
    }
    let Some(execution_id) = job.execution_id.clone() else {
        return load_agent_config(orch, job);
    };
    run_db_borrowed(async {
        let lock = orch.execution_lock(&execution_id);
        let _guard = lock.lock().await;
        let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, &job.id)
            .await
            .map_err(|error| error.to_string())?;
        job.model = load_job(owning, job.id.clone(), "Job not found at launch")
            .await?
            .model;
        load_agent_config(orch, job)
    })
}

#[doc(hidden)]
pub fn load_agent_config(orch: &Orchestrator, job: &DbJob) -> Result<Option<AgentConfig>, String> {
    let Some(mut agent) = load_agent_definition(orch, job)? else {
        return Ok(None);
    };
    if let Some(record) = orch.job_selection(&job.id)? {
        match &agent.selection {
            _ if job.parent_job_id.is_some() => {
                agent.selection = Some(record.chosen);
                agent.extras = Some(record.extras);
            }
            None => {
                agent.selection = Some(record.chosen);
                agent.extras = Some(record.extras);
            }
            Some(selection)
                if selection.backend == record.chosen.backend
                    && selection.model == record.chosen.model =>
            {
                agent.selection = Some(record.chosen);
                if agent.extras.is_none() {
                    agent.extras = Some(record.extras);
                }
            }
            Some(selection)
                if selection.model != record.chosen.model
                    && job.model.as_deref() == Some(record.chosen.model.as_str()) =>
            {
                agent.selection = Some(record.chosen);
                agent.extras = Some(record.extras);
            }
            Some(_) => {}
        }
    }
    Ok(Some(agent))
}

fn load_agent_definition(orch: &Orchestrator, job: &DbJob) -> Result<Option<AgentConfig>, String> {
    let Some(aid) = &job.agent_config_id else {
        return Ok(None);
    };

    let mut snapshot_models = None;
    if let Some(exec_id) = &job.execution_id {
        log::info!(
            "load_agent_config: job {} has execution_id={}, trying snapshot for agent '{}'",
            job.id,
            exec_id,
            aid
        );
        let exec_db = run_db({
            let dbs = orch.db.clone();
            let exec_id = exec_id.clone();
            async move {
                cairn_core_base::routing::owning_db_for_execution(&dbs, &exec_id)
                    .await
                    .map_err(|e| e.to_string())
            }
        })?;
        let snapshot_data = run_db(load_agent_snapshot_data(
            exec_db,
            exec_id.clone(),
            aid.clone(),
        ))?;
        if let Some(agent) = snapshot_data.agent {
            if !agent.prompt.is_empty() {
                log::info!(
                    "load_agent_config: loaded agent '{}' from snapshot (prompt len={})",
                    aid,
                    agent.prompt.len()
                );
                return Ok(Some(agent));
            }
            snapshot_models = Some(agent.models.clone()).filter(|models| !models.is_empty());
            log::info!(
                "load_agent_config: snapshot agent '{}' has empty prompt, falling through to config files",
                aid
            );
        } else {
            log::info!(
                "load_agent_config: agent '{}' not found in snapshot for execution {}",
                aid,
                exec_id
            );
        }
    } else {
        log::info!(
            "load_agent_config: job {} has no execution_id, using file-based config for '{}'",
            job.id,
            aid
        );
    }

    let project_id = &job.project_id;
    let roots = orch.library_roots(Some(project_id))?;
    let agent = config_agents::get_agent(&roots, aid)?.map(|fa| {
        let snapshot = fa.snapshot();
        AgentConfig {
            classification: fa.classification(),
            read_only: fa.read_only,
            id: snapshot.id,
            name: snapshot.name,
            description: snapshot.description,
            prompt: snapshot.prompt,
            models: snapshot_models.clone().unwrap_or(snapshot.models),
            workspace_id: if fa.is_project_scoped() {
                None
            } else {
                Some("workspace".to_string())
            },
            project_id: if fa.is_project_scoped() {
                Some(project_id.clone())
            } else {
                None
            },
            created_at: 0,
            updated_at: 0,
            skills: snapshot.skills,
            fence: snapshot.fence,
            network: snapshot.network,
            allowed_mcp_servers: snapshot.allowed_mcp_servers,
            icon: fa.icon.clone(),
            selection: snapshot.selection,
            extras: snapshot.extras,
        }
    });

    if config_agents::retired_agent(aid).is_some()
        && agent
            .as_ref()
            .is_none_or(|agent| agent.prompt.trim().is_empty())
    {
        return Err(format!(
            "Cannot start '{}': agent '{}' has no saved instructions and no usable current definition.",
            job.id, aid
        ));
    }
    Ok(agent)
}

pub(super) const SESSION_COLUMNS: &str =
    "id, job_id, chat_id, backend, account_id, status, parent_session_id,
    replaced_by_id, terminal_reason, sequence, created_at, closed_at, updated_at, backend_id";
