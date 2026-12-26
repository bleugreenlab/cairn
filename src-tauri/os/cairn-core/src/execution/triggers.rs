use std::future::Future;

use crate::execution::Initiator;
use crate::models::{
    ExecutionSnapshot, JobEndedEvent, Recipe, RecipeNodeType, RecipeTrigger, SkillCalledEvent,
    TriggerScope, TriggerType,
};
use crate::orchestrator::Orchestrator;
use cairn_common::ids;

use super::accumulator;
use super::recipe::{create_jobs_for_execution, start_event_triggered_execution};

#[doc(hidden)]
pub fn matches_job_ended(recipe: &Recipe, event: &JobEndedEvent) -> bool {
    if recipe.trigger != RecipeTrigger::JobEnded {
        return false;
    }

    let filter = recipe
        .nodes
        .iter()
        .find(|n| n.node_type == RecipeNodeType::Trigger)
        .and_then(|n| n.trigger_config.as_ref())
        .and_then(|tc| tc.event_filter.as_ref());

    if let Some(filter) = filter {
        if let Some(ref statuses) = filter.job_status {
            if !statuses.is_empty() && !statuses.contains(&event.status) {
                return false;
            }
        }
        if let Some(ref agent_filter) = filter.node_filter {
            if !agent_filter.ids.is_empty() {
                let agent_id = event.agent_config_id.as_deref().unwrap_or("");
                let in_list = agent_filter.ids.iter().any(|id| id == agent_id);
                match agent_filter.mode {
                    crate::models::AgentFilterMode::Allow => {
                        if !in_list {
                            return false;
                        }
                    }
                    crate::models::AgentFilterMode::Exclude => {
                        if in_list {
                            return false;
                        }
                    }
                }
            }
        }
    }

    true
}

pub(crate) fn find_recipes_for_job_ended(
    orch: &Orchestrator,
    project_id: &str,
    event: &JobEndedEvent,
) -> Result<Vec<Recipe>, String> {
    let recipes = orch.list_recipes_for_context(project_id)?;
    Ok(recipes
        .into_iter()
        .filter(|r| matches_job_ended(r, event))
        .collect())
}

#[doc(hidden)]
pub fn matches_skill_called(recipe: &Recipe, event: &SkillCalledEvent) -> bool {
    if recipe.trigger != RecipeTrigger::SkillCalled {
        log::debug!(
            "trigger-match: recipe '{}' trigger={}, want SkillCalled — skip",
            recipe.name,
            recipe.trigger,
        );
        return false;
    }

    let trigger_node = recipe
        .nodes
        .iter()
        .find(|n| n.node_type == RecipeNodeType::Trigger);

    let filter = trigger_node
        .and_then(|n| n.trigger_config.as_ref())
        .and_then(|tc| tc.event_filter.as_ref());

    log::info!(
        "trigger-match: recipe '{}' has_trigger_node={} has_filter={} skill='{}'",
        recipe.name,
        trigger_node.is_some(),
        filter.is_some(),
        event.skill_id,
    );

    if let Some(filter) = filter {
        if let Some(ref skill_ids) = filter.skill_ids {
            if !skill_ids.is_empty() && !skill_ids.contains(&event.skill_id) {
                log::info!(
                    "trigger-match: recipe '{}' filter rejects skill '{}' (allowed: {:?})",
                    recipe.name,
                    event.skill_id,
                    skill_ids,
                );
                return false;
            }
        }
    }

    true
}

pub(crate) fn find_recipes_for_skill_called(
    orch: &Orchestrator,
    project_id: &str,
    event: &SkillCalledEvent,
) -> Result<Vec<Recipe>, String> {
    let recipes = orch.list_recipes_for_context(project_id)?;
    Ok(recipes
        .into_iter()
        .filter(|r| matches_skill_called(r, event))
        .collect())
}

#[doc(hidden)]
pub fn is_event_triggered(snapshot: &ExecutionSnapshot) -> bool {
    matches!(
        snapshot.trigger_context.trigger_type,
        TriggerType::JobEnded | TriggerType::SkillCalled
    )
}

pub(crate) fn dispatch_event_recipes(
    orch: &Orchestrator,
    recipes: Vec<Recipe>,
    trigger_type: TriggerType,
    event_payload: serde_json::Value,
    event_issue_id: Option<&str>,
    project_id: &str,
    initiator: Option<Initiator>,
) {
    for recipe in recipes {
        if recipe.scope() == TriggerScope::Issue {
            if let Some(issue_id) = event_issue_id {
                let admission = cairn_core_base::storage::run_db_blocking(|| async {
                    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project_id)
                        .await
                        .map_err(|error| error.to_string())?;
                    crate::upstream_contributions::filing::admit_plain_launch(&db, issue_id).await
                });
                if let Err(error) = admission {
                    log::info!("Skipping issue-scoped recipe '{}': {error}", recipe.name);
                    continue;
                }
            }
        }
        let effective_payload = if let Some(policy) = accumulator::get_accumulation_policy(&recipe)
        {
            let db = orch.db.local.clone();
            let recipe_id = recipe.id.clone();
            let payload = event_payload.clone();
            let project_id = project_id.to_string();
            let issue_id = event_issue_id.map(str::to_string);
            match block_on_trigger_db(async move {
                accumulator::try_accumulate(
                    &db,
                    &recipe_id,
                    &policy,
                    &payload,
                    &project_id,
                    issue_id.as_deref(),
                )
                .await
            }) {
                Ok(Some(payload)) => payload,
                Ok(None) => continue,
                Err(error) => {
                    log::error!(
                        "Failed to accumulate event for recipe '{}': {}",
                        recipe.name,
                        error
                    );
                    continue;
                }
            }
        } else {
            event_payload.clone()
        };

        let scope = recipe.scope();
        let issue_id = match scope {
            TriggerScope::Issue => match event_issue_id {
                Some(id) => Some(id),
                None => {
                    log::info!(
                        "Skipping issue-scoped recipe '{}': source event has no issue_id",
                        recipe.name
                    );
                    continue;
                }
            },
            TriggerScope::Project => None,
        };

        match cairn_core_base::storage::run_db_blocking(|| {
            start_event_triggered_execution(
                orch,
                &recipe,
                trigger_type.clone(),
                effective_payload.clone(),
                issue_id,
                project_id,
                initiator.clone(),
            )
        }) {
            Ok(execution) => {
                if let Err(error) = record_trigger_sources(orch, &execution.id, &effective_payload)
                {
                    log::error!(
                        "Failed to record trigger sources for execution {}: {}",
                        &execution.id[..execution.id.len().min(8)],
                        error
                    );
                }

                match cairn_core_base::storage::run_db_blocking(|| {
                    create_jobs_for_execution(orch, &execution.id)
                }) {
                    Ok(jobs) => {
                        log::info!(
                            "Created {} job(s) for event-triggered execution {}",
                            jobs.len(),
                            &execution.id[..execution.id.len().min(8)]
                        );
                        for job in &jobs {
                            let _ = orch
                                .services
                                .emitter
                                .emit("db-change", crate::notify::job_db_change(job, "insert"));
                        }
                    }
                    Err(error) => {
                        log::error!(
                            "Failed to create jobs for event-triggered execution {}: {}",
                            &execution.id[..execution.id.len().min(8)],
                            error
                        );
                        continue;
                    }
                }

                let _ = orch.services.emitter.emit(
                    "db-change",
                    crate::notify::execution_db_change_ids(
                        "insert",
                        &execution.id,
                        execution.issue_id.as_deref(),
                        execution.project_id.as_deref().unwrap_or(project_id),
                    ),
                );
                let _ = orch.services.emitter.emit(
                    "db-change",
                    serde_json::json!({"table": "execution_trigger_sources", "action": "insert"}),
                );

                if let Some(ref tx) = orch.effect_tx {
                    let _ = tx.send(crate::effects::types::WorkflowEffect::AdvanceDag {
                        execution_id: execution.id.clone(),
                        outbox_entry_id: None,
                    });
                } else {
                    log::error!(
                        "No effect_tx configured — cannot advance event-triggered execution {}",
                        &execution.id[..execution.id.len().min(8)]
                    );
                }

                log::info!(
                    "Event-triggered recipe '{}' started (execution {})",
                    recipe.name,
                    &execution.id[..8]
                );
            }
            Err(e) => {
                log::error!(
                    "Failed to start event-triggered recipe '{}': {}",
                    recipe.name,
                    e
                );
            }
        }
    }
}

fn block_on_trigger_db<T, Fut>(future: Fut) -> Result<T, String>
where
    T: Send + 'static,
    Fut: Future<Output = Result<T, String>> + Send + 'static,
{
    cairn_core_base::storage::run_db_blocking(move || future)
}

fn record_trigger_sources(
    orch: &Orchestrator,
    execution_id: &str,
    payload: &serde_json::Value,
) -> Result<usize, String> {
    let source_job_ids = extract_source_job_ids(payload);
    if source_job_ids.is_empty() {
        return Ok(0);
    }

    let db = block_on_trigger_db({
        let dbs = orch.db.clone();
        let execution_id = execution_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_execution(&dbs, &execution_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let execution_id = execution_id.to_string();
    block_on_trigger_db(async move {
        db.write(|conn| {
            let source_job_ids = source_job_ids.clone();
            let execution_id = execution_id.clone();
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp() as i32;
                for source_job_id in &source_job_ids {
                    let id = ids::mint_child(&execution_id);
                    conn.execute(
                        "INSERT INTO execution_trigger_sources(
                            id, source_job_id, triggered_execution_id, created_at
                         )
                         VALUES (?1, ?2, ?3, ?4)",
                        (
                            id.as_str(),
                            source_job_id.as_str(),
                            execution_id.as_str(),
                            now,
                        ),
                    )
                    .await?;
                }
                Ok(source_job_ids.len())
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

fn extract_source_job_ids(payload: &serde_json::Value) -> Vec<String> {
    let mut ids = Vec::new();

    if let Some(id) = payload.get("sourceJobId").and_then(|v| v.as_str()) {
        ids.push(id.to_string());
        return ids;
    }

    if let Some(events) = payload.get("events").and_then(|v| v.as_array()) {
        let mut seen = std::collections::HashSet::new();
        for event in events {
            if let Some(id) = event.get("sourceJobId").and_then(|v| v.as_str()) {
                if seen.insert(id.to_string()) {
                    ids.push(id.to_string());
                }
            }
        }
    }

    ids
}

#[cfg(feature = "test-utils")]
pub fn dispatch_event_recipes_for_test(
    orch: &Orchestrator,
    recipes: Vec<Recipe>,
    trigger_type: TriggerType,
    event_payload: serde_json::Value,
    event_issue_id: Option<&str>,
    project_id: &str,
    initiator: Option<Initiator>,
) {
    dispatch_event_recipes(
        orch,
        recipes,
        trigger_type,
        event_payload,
        event_issue_id,
        project_id,
        initiator,
    )
}
