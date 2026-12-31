use super::*;

pub async fn advance_execution_with_actions(
    orch: &Orchestrator,
    execution_id: &str,
) -> Result<Vec<Job>, String> {
    let result = cairn_workflow::advancement::advance_execution_with_actions(
        &crate::workflow_host::runtime(orch),
        execution_id,
    )
    .await;
    settle_advance(orch, result).await
}

pub(crate) async fn settle_advance<T>(
    orch: &Orchestrator,
    result: Result<T, cairn_workflow::advancement::AdvanceError>,
) -> Result<T, String> {
    settle_advance_chain(orch, result)
        .await
        .map_err(|error| error.message)
}

pub(crate) async fn settle_advance_chain<T>(
    orch: &Orchestrator,
    result: Result<T, cairn_workflow::advancement::AdvanceError>,
) -> Result<T, cairn_workflow::effects::dispatch::ChainFailure> {
    match result {
        Ok(jobs) => Ok(jobs),
        Err(error) => {
            if !error.claimed_agent_jobs.is_empty() {
                hand_over_claimed_jobs(orch, error.claimed_agent_jobs, &error.message).await;
            }
            Err(cairn_workflow::effects::dispatch::ChainFailure {
                message: error.message,
                unexecuted: error.unexecuted,
                unacked_outbox_ids: error.unacked_outbox_ids,
            })
        }
    }
}

async fn hand_over_claimed_jobs(orch: &Orchestrator, jobs: Vec<Job>, cause: &str) {
    let handed = match orch.executor.get() {
        Some(executor) => executor
            .execute(
                orch,
                cairn_workflow::runtime::Workload::AgentJobs {
                    jobs: jobs.clone(),
                    cause: cairn_workflow::effects::types::WakeCause::System,
                    credential_prompt_allowed: false,
                },
            )
            .await
            .map(|_| ()),
        None => Err("no executor is configured".to_string()),
    };
    let Err(handover) = handed else {
        return;
    };
    for job in jobs {
        let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job.id)
            .await
            .unwrap_or_else(|_| orch.db.local.clone());
        crate::execution::jobs::mark_job_start_failed(
            orch,
            &db,
            &job.id,
            &format!(
                "advancement failed after claiming this job ({cause}), and handing it to a runner failed: {handover}"
            ),
            true,
        )
        .await;
    }
}

pub fn block_job(orch: &Orchestrator, job_id: &str) -> Result<(), String> {
    cairn_workflow::advancement::block_job(&crate::workflow_host::runtime(orch), job_id)
}

pub fn mark_job_failed(orch: &Orchestrator, job_id: &str, error: &str) -> Result<(), String> {
    cairn_workflow::advancement::mark_job_failed(
        &crate::workflow_host::runtime(orch),
        job_id,
        error,
    )
}

pub async fn rerun_checkpoint_job(orch: &Orchestrator, job_id: &str) -> Result<Vec<Job>, String> {
    let result = cairn_workflow::advancement::rerun_checkpoint_job(
        &crate::workflow_host::runtime(orch),
        job_id,
    )
    .await;
    settle_advance(orch, result).await
}

pub async fn reevaluate_condition(
    orch: &Orchestrator,
    execution_id: &str,
    node_id: &str,
) -> Result<cairn_workflow::conditions::ConditionVerdict, String> {
    let result = cairn_workflow::advancement::reevaluate_condition(
        &crate::workflow_host::runtime(orch),
        execution_id,
        node_id,
    )
    .await;
    settle_advance(orch, result).await
}

pub async fn reevaluable_condition(
    orch: &Orchestrator,
    execution_id: &str,
    node_id: &str,
) -> Result<String, String> {
    cairn_workflow::advancement::reevaluable_condition(
        &crate::workflow_host::runtime(orch),
        execution_id,
        node_id,
    )
    .await
}

pub fn rearm_failed_pr_actions(
    orch: &Orchestrator,
    execution_id: &str,
) -> Result<Vec<cairn_workflow::pr_publish_attempts::RearmedPrAction>, String> {
    cairn_workflow::advancement::rearm_failed_pr_actions(
        &crate::workflow_host::runtime(orch),
        execution_id,
    )
}
pub async fn validate_pr_publish_retry(
    orch: &Orchestrator,
    action_run_id: &str,
) -> Result<(), String> {
    cairn_workflow::advancement::validate_pr_publish_retry(
        &crate::workflow_host::runtime(orch),
        action_run_id,
    )
    .await
}
pub async fn retry_pr_publish(orch: &Orchestrator, action_run_id: &str) -> Result<(), String> {
    cairn_workflow::advancement::retry_pr_publish(
        &crate::workflow_host::runtime(orch),
        action_run_id,
    )
    .await
}

pub async fn replay_pr_publish(
    orch: &Orchestrator,
    payload: &str,
) -> Result<Option<crate::effects::types::WorkflowEffect>, String> {
    cairn_workflow::pr_publish_attempts::replay_dispatch(
        &crate::workflow_host::runtime(orch),
        payload,
        orch.boot_at.saturating_mul(1000),
    )
    .await
}
