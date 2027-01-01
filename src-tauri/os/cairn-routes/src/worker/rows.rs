use std::collections::HashMap;

use serde_json::Value;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::project_source_context::ProjectSourceContext;
use cairn_core_base::storage::FactRow;

pub fn fact_row_uri(project_key: Option<&str>, id: i64) -> String {
    match project_key {
        Some(project) => cairn_uri::build_project_event_uri(project, id),
        None => cairn_uri::build_workspace_event_uri(id),
    }
}

pub async fn event_uri(orch: &Orchestrator, row: &FactRow) -> String {
    fact_row_uri(project_key(orch, row).await.as_deref(), row.id)
}

pub async fn project_key(orch: &Orchestrator, row: &FactRow) -> Option<String> {
    let project_id = row.project_id.clone()?;
    orch.db
        .local
        .query_opt_text("SELECT key FROM projects WHERE id = ?1", (project_id,))
        .await
        .ok()
        .flatten()
        .or_else(|| {
            serde_json::from_str::<HashMap<String, Value>>(&row.fields_json)
                .ok()
                .and_then(|fields| fields.get("project")?.as_str().map(str::to_owned))
        })
}

#[doc(hidden)]
pub async fn project_source(
    orch: &Orchestrator,
    project_id: Option<&str>,
) -> Result<Option<ProjectSourceContext>, String> {
    let Some(project_id) = project_id else {
        return Ok(None);
    };
    ProjectSourceContext::load_in(&orch.db.local, &orch.config_dir, project_id)
        .await
        .map(Some)
}
