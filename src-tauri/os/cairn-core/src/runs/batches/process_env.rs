use crate::orchestrator::Orchestrator;

pub fn placed_process_env(
    run_id: Option<&str>,
    home_uri: Option<&str>,
    branch_target_rev: Option<&str>,
    managed_workspace_branch: Option<&str>,
    batch_executor: Option<&cairn_common::executor_protocol::ExecutorSelector>,
) -> Vec<(String, String)> {
    let mut env = Vec::new();
    if let Some(run_id) = run_id.filter(|run_id| !run_id.is_empty()) {
        env.push(("CAIRN_RUN_ID".to_string(), run_id.to_string()));
        if let Some(home_uri) = home_uri {
            env.push(("CAIRN_HOME_URI".to_string(), home_uri.to_string()));
        }
    }
    if let Some(branch) = branch_target_rev.or(managed_workspace_branch) {
        env.push(("CAIRN_WORKTREE_BRANCH".to_string(), branch.to_string()));
    }
    if let Some(pin) = batch_executor.and_then(|selector| selector.placement_pin()) {
        env.push((
            cairn_common::executor_protocol::BATCH_EXECUTOR_ENV.to_string(),
            serde_json::to_string(&pin).expect("an executor selector serializes"),
        ));
    }
    env
}

pub async fn job_home_uri(orch: &Orchestrator, run_id: &str, job_id: &str) -> Option<String> {
    let resolved = async {
        let db = cairn_core_base::routing::routing_db_for_id(&orch.db, run_id)
            .await
            .map_err(|error| error.to_string())?;
        cairn_core_base::jobs::queries::home_uri_for_job(&db, job_id)
            .await
            .map_err(|error| error.to_string())
    }
    .await;
    resolved.unwrap_or_else(|error: String| {
        tracing::warn!(%job_id, %error, "could not resolve a job's home URI");
        None
    })
}
