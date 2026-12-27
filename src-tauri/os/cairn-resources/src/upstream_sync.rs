use cairn_core::internal::{
    callback::types::McpCallbackRequest,
    orchestrator::{upstream_resolution, Orchestrator},
};

pub(crate) async fn owner(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
) -> Result<String, String> {
    let db = orch.db.for_project(project).await;
    let rows = crate::NodeRebaseRows::read(&db, project, number, exec_seq, node_id).await?;
    crate::mutations::dispatch::authorize_branch_owner(
        orch,
        request,
        &rows.job_id,
        "upstream sync",
    )
    .await?;
    Ok(rows.job_id)
}

pub(crate) async fn read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    json: bool,
) -> Result<String, String> {
    let job_id = owner(orch, request, project, number, exec_seq, node_id).await?;
    let status = upstream_resolution::status(orch, &job_id).await?;
    let body = serde_json::to_string_pretty(&status).map_err(|error| error.to_string())?;
    if json {
        Ok(body)
    } else {
        Ok(format!("# Upstream sync\n\n```json\n{body}\n```"))
    }
}
