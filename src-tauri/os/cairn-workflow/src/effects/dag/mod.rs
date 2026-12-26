use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use crate::advancement::{
    advance_execution_impl, create_jobs_for_new_nodes, find_ready_condition_nodes,
    load_execution_snapshot, load_job, load_nodes_from_execution, run_advancement_db,
};
use crate::checkpoint_cache::normalize_command;
use crate::db_records::{DbJob, DbRecipeNode};
use crate::models::{
    AgentGitConfig, AgentNodeConfig, BranchMode, ContextNodeConfig, DelegatedOutputContract,
    DelegatedStatus, DelegatedWorkPacket, ExecutionSnapshot, Job, NodePosition, RecipeEdge,
    RecipeEdgeType, RecipeNode, RecipeNodeType, SchemaConfig,
};
use crate::pr_publish_attempts::{self, PreparedPrRetry};
use crate::runtime::{WorkflowOwner, WorkflowRuntime};
use crate::storage::{DbError, LocalDb, RowExt};
use cairn_config::agents as config_agents;
use cairn_config::derive_unique_task_slug;
use cairn_db::turso::params;
use uuid::Uuid;

use super::types::{EffectContext, EffectSource, WorkflowEffect};

mod checkpoints;
pub mod delegation;
mod graph;

use checkpoints::*;
use delegation::*;
pub use graph::*;

pub async fn reduce_dag(
    runtime: &WorkflowRuntime,
    execution_id: &str,
) -> Result<(Vec<Job>, Vec<WorkflowEffect>), crate::advancement::AdvanceError> {
    let prepared = pr_publish_attempts::prepare_failed_pr_retries(runtime, execution_id).await?;
    let _guard = runtime.host.execution_snapshot_guard(execution_id).await;
    reduce_dag_under_guard(runtime, execution_id, prepared)
}

fn reduce_dag_under_guard(
    runtime: &WorkflowRuntime,
    execution_id: &str,
    prepared: Vec<PreparedPrRetry>,
) -> Result<(Vec<Job>, Vec<WorkflowEffect>), crate::advancement::AdvanceError> {
    let owning_db = runtime.database(WorkflowOwner::Execution(execution_id))?;

    crate::advancement::rearm_blocked_checkpoints(runtime, execution_id)?;

    let rearmed_pr_dispatches = run_advancement_db({
        let runtime = runtime.clone();
        async move { pr_publish_attempts::claim_failed_pr_retries(&runtime, prepared).await }
    })?
    .iter()
    .map(|action| action.effect())
    .collect();

    expand_delegated_packets(runtime, &owning_db, execution_id)?;
    let ready_jobs = advance_execution_impl(runtime, execution_id)?;

    // WHY: these jobs are already claimed in the store, so any later failure must
    // return them in `AdvanceError`, or no caller ever starts them.
    let mut node_map: HashMap<String, DbRecipeNode> = HashMap::new();
    if let Some(first_job) = ready_jobs.first() {
        if let Some(exec_id) = &first_job.execution_id {
            if let Ok(nodes) = load_nodes_from_execution(owning_db.clone(), exec_id) {
                for node in nodes {
                    node_map.insert(node.id.clone(), node);
                }
            }
        }
    }
    let claimed_agent_jobs: Vec<Job> = ready_jobs
        .iter()
        .filter(|job| {
            job.recipe_node_id
                .as_ref()
                .and_then(|node_id| node_map.get(node_id))
                .is_none_or(|node| node.node_type == "agent")
        })
        .cloned()
        .collect();
    reduce_claimed_jobs(
        runtime,
        &owning_db,
        execution_id,
        ready_jobs,
        &node_map,
        rearmed_pr_dispatches,
    )
    .map_err(|message| crate::advancement::AdvanceError {
        message,
        claimed_agent_jobs,
        unexecuted: Vec::new(),
        unacked_outbox_ids: Vec::new(),
    })
}

fn reduce_claimed_jobs(
    runtime: &WorkflowRuntime,
    owning_db: &Arc<LocalDb>,
    execution_id: &str,
    ready_jobs: Vec<Job>,
    node_map: &HashMap<String, DbRecipeNode>,
    mut effects: Vec<WorkflowEffect>,
) -> Result<(Vec<Job>, Vec<WorkflowEffect>), String> {
    let mut agent_jobs = Vec::new();
    let mut node_jobs: Vec<(DbJob, DbRecipeNode)> = Vec::new();

    {
        for job in ready_jobs {
            if let Some(node_id) = &job.recipe_node_id {
                if let Some(node) = node_map.get(node_id) {
                    let db_job = load_job(owning_db.clone(), &job.id)?
                        .ok_or_else(|| format!("Failed to load job: {}", job.id))?;
                    node_jobs.push((db_job, node.clone()));
                    continue;
                }
            }
            agent_jobs.push(job);
        }
    }

    for (db_job, node) in node_jobs {
        match node.node_type.as_str() {
            "checkpoint" => {
                handle_checkpoint_node(
                    runtime,
                    owning_db,
                    &db_job,
                    &node,
                    execution_id,
                    &mut effects,
                )?;
            }
            "agent" => {
                agent_jobs.push(Job::try_from(db_job)?);
            }
            "action" => {
                log::warn!(
                    "Found job for action node - this shouldn't happen with new architecture"
                );
            }
            _ => {
                log::warn!("Unknown node type '{}', skipping", node.node_type);
            }
        }
    }

    {
        let ready_action_nodes =
            crate::advancement::find_ready_action_nodes(owning_db.clone(), execution_id)?;

        for node in ready_action_nodes {
            let action_run_id =
                crate::advancement::create_action_run(runtime, execution_id, &node)?;

            effects.push(WorkflowEffect::ExecuteAction {
                action_run_id,
                execution_id: execution_id.to_string(),
                node_id: node.id.clone(),
                ctx: EffectContext {
                    job_id: None,
                    run_id: None,
                    execution_id: Some(execution_id.to_string()),
                    source: EffectSource::DagAdvancement,
                },
            });
        }
    }

    {
        let ready_condition_nodes = find_ready_condition_nodes(owning_db.clone(), execution_id)?;

        for node in ready_condition_nodes {
            run_advancement_db({
                let db = owning_db.clone();
                let execution_id = execution_id.to_string();
                let node_id = node.id.clone();
                async move {
                    crate::conditions::gather_condition_context(
                        db.as_ref(),
                        &execution_id,
                        &node_id,
                    )
                    .await
                    .map(|_| ())
                }
            })?;

            effects.push(WorkflowEffect::EvaluateCondition {
                execution_id: execution_id.to_string(),
                node_id: node.id.clone(),
                node_name: node.name.clone(),
                ctx: EffectContext {
                    job_id: None,
                    run_id: None,
                    execution_id: Some(execution_id.to_string()),
                    source: EffectSource::DagAdvancement,
                },
            });
        }
    }

    Ok((agent_jobs, effects))
}
