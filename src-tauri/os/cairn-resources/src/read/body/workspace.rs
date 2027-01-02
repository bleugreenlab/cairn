use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::paging::ReadLimits;
use cairn_core_base::storage::LocalDb;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use super::resource_json_format;
use crate::common::reject_query_params;
use crate::project::{
    read_project_reference, read_project_references, read_project_settings, read_projects,
};
use crate::read::sql_read::wants_json;
use crate::settings::read_settings;

pub(super) async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    db: &LocalDb,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::ProjectEvents { project } => {
            off_frame(|| async move {
                crate::events::list(
                    orch,
                    Some(&project),
                    &params,
                    ReadLimits::for_request(request),
                )
                .await
            })
            .await?
        }
        CairnResource::ProjectEvent { project, id } => {
            off_frame(
                || async move { crate::events::member(orch, Some(&project), id, &params).await },
            )
            .await?
        }
        CairnResource::ProjectEventEndpoints { project } => {
            off_frame(|| async move { crate::event_endpoints::list(orch, &project, &params).await })
                .await?
        }
        CairnResource::ProjectEventEndpoint { project, name } => {
            off_frame(|| async move {
                crate::event_endpoints::member(orch, &project, &name, &params).await
            })
            .await?
        }
        CairnResource::ProjectEventDelivery { project, name, id } => {
            off_frame(|| async move {
                crate::event_endpoints::delivery(orch, &project, &name, id, &params).await
            })
            .await?
        }
        CairnResource::WorkspaceEvents => {
            off_frame(|| async move {
                crate::events::list(orch, None, &params, ReadLimits::for_request(request)).await
            })
            .await?
        }
        CairnResource::WorkspaceEvent { id } => {
            off_frame(|| async move { crate::events::member(orch, None, id, &params).await })
                .await?
        }
        CairnResource::SettingsSection { section } => {
            off_frame(|| async move {
                let json = resource_json_format(&params, "settings section", &[])?;
                crate::settings::read_section(orch, section, json).await
            })
            .await?
        }
        CairnResource::Settings => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("settings", &params) {
                    Err(error)
                } else {
                    read_settings(orch).await
                }
            })
            .await?
        }
        CairnResource::Projects => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("projects", &params) {
                    Err(error)
                } else {
                    read_projects(db).await
                }
            })
            .await?
        }
        CairnResource::ProjectSettings { project } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project settings", &params) {
                    Err(error)
                } else {
                    read_project_settings(orch, &project).await
                }
            })
            .await?
        }
        CairnResource::ProjectSettingsSection { project, section } => {
            off_frame(|| async move {
                let json = resource_json_format(&params, "project settings section", &[])?;
                crate::settings::read_project_section(orch, &project, section, json).await
            })
            .await?
        }
        CairnResource::ProjectPreferences { project } => {
            off_frame(|| async move {
                if let Some(param) = params
                    .iter()
                    .find(|param| param.key != "format" || param.value != "json")
                {
                    return Err(format!(
                        "Project preferences take only format=json, not {}={}",
                        param.key, param.value
                    ));
                }
                crate::preferences::read(orch, &project, wants_json(&params)).await
            })
            .await?
        }
        CairnResource::ProjectReferences { project } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project references", &params) {
                    Err(error)
                } else {
                    read_project_references(orch, &project).await
                }
            })
            .await?
        }
        CairnResource::ProjectReference { project, name } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project reference", &params) {
                    Err(error)
                } else {
                    read_project_reference(orch, &project, &name).await
                }
            })
            .await?
        }
        other => unreachable!("{other:?} is not routed to the workspace bodies"),
    };
    Ok(body)
}
