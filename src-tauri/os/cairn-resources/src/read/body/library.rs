use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::resource_support::query::find_query_value;
use cairn_core_base::storage::LocalDb;
use cairn_platform::stack::off_frame;
use cairn_uri::CairnResource;

use crate::actions::{read_action, read_actions_collection};
use crate::agents::{read_agent, read_agents_collection};
use crate::common::reject_query_params;
use crate::labels::{read_label, read_labels};

pub(super) async fn render(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    db: &LocalDb,
    params: Vec<QueryParam>,
) -> Result<String, String> {
    let body = match resource.clone() {
        CairnResource::Skills => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("skills", &params) {
                    Err(error)
                } else {
                    cairn_mcp::handlers::skills_resources::read_skills_collection(
                        orch, request, None,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::Skill { skill_id, path } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("skill", &params) {
                    Err(error)
                } else {
                    cairn_mcp::handlers::skills_resources::read_skill(
                        orch, request, &skill_id, &path, None,
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::ProjectSkills { project } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project skills", &params) {
                    Err(error)
                } else {
                    cairn_mcp::handlers::skills_resources::read_skills_collection(
                        orch,
                        request,
                        Some(&project),
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::ProjectSkill {
            project,
            skill_id,
            path,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project skill", &params) {
                    Err(error)
                } else {
                    cairn_mcp::handlers::skills_resources::read_skill(
                        orch,
                        request,
                        &skill_id,
                        &path,
                        Some(&project),
                    )
                    .await
                }
            })
            .await?
        }
        CairnResource::Packs => {
            let state = find_query_value(&params, "state").map(str::to_string);
            match state.as_deref() {
                Some(value) if value != "installed" && value != "available" => {
                    return Err(format!(
                        "Unsupported ?state={value} (installed | available)"
                    ));
                }
                _ => crate::packs::read_packs(
                    &orch.config_dir,
                    &orch.library,
                    &cairn_core::config::machine_services::MachineServiceSnapshot::capture(orch),
                    state.as_deref(),
                ),
            }
        }
        CairnResource::Pack { pack_id } => {
            if let Some(error) = reject_query_params("pack", &params) {
                return Err(error);
            } else {
                crate::packs::read_pack(
                    &orch.config_dir,
                    &orch.library,
                    &cairn_core::config::machine_services::MachineServiceSnapshot::capture(orch),
                    &pack_id,
                )?
            }
        }
        CairnResource::PackItem {
            pack_id,
            item_kind,
            name,
        } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("pack item", &params) {
                    Err(error)
                } else {
                    crate::pack_items::read_pack_item(orch, request, &pack_id, item_kind, &name)
                        .await
                }
            })
            .await?
        }
        CairnResource::Labels => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("labels", &params) {
                    Err(error)
                } else {
                    read_labels(db).await
                }
            })
            .await?
        }
        CairnResource::Label { label_id } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("label", &params) {
                    Err(error)
                } else {
                    read_label(db, &label_id).await
                }
            })
            .await?
        }
        CairnResource::Routes => {
            off_frame(
                || async move { crate::routes::collection(orch, request, None, &params).await },
            )
            .await?
        }
        CairnResource::Route { route_id } => {
            off_frame(|| async move { crate::routes::member(orch, request, &route_id, None).await })
                .await?
        }
        CairnResource::RouteHistory { route_id } => {
            off_frame(|| async move { crate::routes::history(orch, &route_id, None).await }).await?
        }
        CairnResource::RouteHistoryEntry { route_id, seq } => {
            off_frame(|| async move { crate::routes::entry(orch, &route_id, seq, None).await })
                .await?
        }
        CairnResource::ProjectRoutes { project } => {
            off_frame(|| async move {
                crate::routes::collection(orch, request, Some(&project), &params).await
            })
            .await?
        }
        CairnResource::ProjectRoute { project, route_id } => {
            off_frame(|| async move {
                crate::routes::member(orch, request, &route_id, Some(&project)).await
            })
            .await?
        }
        CairnResource::ProjectRouteHistory { project, route_id } => {
            off_frame(
                || async move { crate::routes::history(orch, &route_id, Some(&project)).await },
            )
            .await?
        }
        CairnResource::ProjectRouteHistoryEntry {
            project,
            route_id,
            seq,
        } => {
            off_frame(
                || async move { crate::routes::entry(orch, &route_id, seq, Some(&project)).await },
            )
            .await?
        }
        CairnResource::Responses => {
            off_frame(|| async move { crate::responses::collection(orch, request, None).await })
                .await?
        }
        CairnResource::Response { response_id } => {
            off_frame(|| async move {
                crate::responses::member(orch, request, &response_id, None).await
            })
            .await?
        }
        CairnResource::ResponseHistory { response_id } => {
            off_frame(|| async move { crate::responses::history(orch, &response_id, None).await })
                .await?
        }
        CairnResource::ResponseHistoryEntry { response_id, seq } => {
            off_frame(
                || async move { crate::responses::entry(orch, &response_id, seq, None).await },
            )
            .await?
        }
        CairnResource::ProjectResponses { project } => {
            off_frame(|| async move {
                crate::responses::collection(orch, request, Some(&project)).await
            })
            .await?
        }
        CairnResource::ProjectResponse {
            project,
            response_id,
        } => {
            off_frame(|| async move {
                crate::responses::member(orch, request, &response_id, Some(&project)).await
            })
            .await?
        }
        CairnResource::ProjectResponseHistory {
            project,
            response_id,
        } => {
            off_frame(|| async move {
                crate::responses::history(orch, &response_id, Some(&project)).await
            })
            .await?
        }
        CairnResource::ProjectResponseHistoryEntry {
            project,
            response_id,
            seq,
        } => {
            off_frame(|| async move {
                crate::responses::entry(orch, &response_id, seq, Some(&project)).await
            })
            .await?
        }
        CairnResource::Addons | CairnResource::ProjectAddons { .. } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("addons", &params) {
                    return Err(error);
                }
                crate::addons::collection(orch, request, resource.project_key()).await
            })
            .await?
        }
        CairnResource::Addon { addon_id } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("addon", &params) {
                    return Err(error);
                }
                crate::addons::item(orch, request, &addon_id, None).await
            })
            .await?
        }
        CairnResource::ProjectAddon { project, addon_id } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project addon", &params) {
                    return Err(error);
                }
                crate::addons::item(orch, request, &addon_id, Some(&project)).await
            })
            .await?
        }
        CairnResource::Agents => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("agents", &params) {
                    Err(error)
                } else {
                    read_agents_collection(orch, request, None).await
                }
            })
            .await?
        }
        CairnResource::Agent { agent_id } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("agent", &params) {
                    Err(error)
                } else {
                    read_agent(orch, request, &agent_id, None).await
                }
            })
            .await?
        }
        CairnResource::ProjectAgents { project } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project agents", &params) {
                    Err(error)
                } else {
                    read_agents_collection(orch, request, Some(&project)).await
                }
            })
            .await?
        }
        CairnResource::ProjectAgent { project, agent_id } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project agent", &params) {
                    Err(error)
                } else {
                    read_agent(orch, request, &agent_id, Some(&project)).await
                }
            })
            .await?
        }
        CairnResource::Actions => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("actions", &params) {
                    Err(error)
                } else {
                    read_actions_collection(orch, request, None).await
                }
            })
            .await?
        }
        CairnResource::Action { action_id } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("action", &params) {
                    Err(error)
                } else {
                    read_action(orch, &action_id, None).await
                }
            })
            .await?
        }
        CairnResource::ProjectActions { project } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project actions", &params) {
                    Err(error)
                } else {
                    read_actions_collection(orch, request, Some(&project)).await
                }
            })
            .await?
        }
        CairnResource::ProjectAction { project, action_id } => {
            off_frame(|| async move {
                if let Some(error) = reject_query_params("project action", &params) {
                    Err(error)
                } else {
                    read_action(orch, &action_id, Some(&project)).await
                }
            })
            .await?
        }
        other => unreachable!("{other:?} is not routed to the library bodies"),
    };
    Ok(body)
}
