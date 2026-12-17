use crate::callback::types::McpCallbackRequest;
use cairn_core_base::issues::comments::append_issue_comment_db;

pub async fn append_issue_comment(
    orch: &crate::orchestrator::Orchestrator,
    request: &crate::callback::types::McpCallbackRequest,
    project_key: &str,
    issue_number: i32,
    content: &str,
) -> Result<String, String> {
    append_issue_comment_canonical(
        orch,
        request,
        project_key,
        issue_number,
        content,
        "agent",
        None,
    )
    .await
}

async fn append_issue_comment_canonical(
    orch: &crate::orchestrator::Orchestrator,
    request: &McpCallbackRequest,
    project_key: &str,
    issue_number: i32,
    content: &str,
    source: &str,
    intent_id: Option<&str>,
) -> Result<String, String> {
    let services = &orch.services;
    let project_key_upper = cairn_uri::canonical_project(project_key);
    let (_comment_id, issue_id, _now) = append_issue_comment_db(
        &orch.db,
        &project_key_upper,
        issue_number,
        content.to_string(),
        source,
        intent_id,
    )
    .await?;

    let _ = services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "comments", "action": "insert"}),
    );

    let exclude_job_id = cairn_core_base::run_context::lookup_run(&orch.db.local, request)
        .await
        .ok()
        .map(|ctx| ctx.job_id);
    if let Err(error) =
        crate::messages::side_channel::record_issue_comment_side_channel_for_intent_async(
            orch,
            &issue_id,
            source,
            content,
            exclude_job_id.as_deref(),
            intent_id,
        )
        .await
    {
        if intent_id.is_some() {
            return Err(format!(
                "Failed to record issue comment side-channel notices: {error}"
            ));
        }
        log::warn!("Failed to record issue comment side-channel notices: {error}");
    }

    Ok(format!(
        "Appended comment to issue {}/{}",
        project_key_upper, issue_number
    ))
}
