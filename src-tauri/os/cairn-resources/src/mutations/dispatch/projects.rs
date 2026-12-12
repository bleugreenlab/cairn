//! Project, project-settings, and project-reference mutation dispatch.

use super::super::build_failure;
use super::super::projects::{
    apply_project_patch, apply_project_reference_create, apply_project_reference_delete,
    apply_project_reference_patch, apply_project_settings_patch, apply_projects_create,
    resolve_project,
};
use cairn_core::internal::mcp::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::{JjStoreGuard, Orchestrator};
use cairn_core::internal::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
    held_store: Option<&JjStoreGuard>,
) -> ResourceMutationResult<Option<String>> {
    let project = match (resource, item.mode) {
        (CairnResource::ProjectReferences { project }, ChangeMode::Create)
        | (
            CairnResource::ProjectReference { project, .. },
            ChangeMode::Patch | ChangeMode::Delete,
        )
        | (CairnResource::ProjectSettings { project }, ChangeMode::Patch) => Some(project),
        _ => None,
    };
    // InTree and previews retain identity-free validation. A persistent Workspace
    // edit requires the authenticated actor, never author text in its payload.
    let principal = if let Some(project) = project.filter(|_| !dry_run) {
        let (db, id, _, _) = resolve_project(orch, project)
            .await
            .map_err(|error| build_failure(index, item, error))?;
        let context = cairn_core::config::project_source_context::ProjectSourceContext::load_in(
            &db,
            &orch.config_dir,
            &id,
        )
        .await
        .map_err(|error| build_failure(index, item, error))?;
        if context.is_workspace() {
            Some(
                cairn_core::authorization::mutation_principal(orch, request)
                    .await
                    .map_err(|error| build_failure(index, item, error))?,
            )
        } else {
            None
        }
    } else {
        None
    };
    let payload = || {
        item.payload
            .as_ref()
            .ok_or_else(|| build_failure(index, item, "mutation requires payload"))
    };
    let summary = match (resource, item.mode) {
        (CairnResource::ProjectReferences { project }, ChangeMode::Create) => {
            apply_project_reference_create(orch, project, payload()?, dry_run, principal.as_ref())
                .await
                .map_err(|error| build_failure(index, item, error))?
        }
        (CairnResource::ProjectReference { project, name }, ChangeMode::Patch) => {
            apply_project_reference_patch(
                orch,
                project,
                name,
                payload()?,
                dry_run,
                principal.as_ref(),
            )
            .await
            .map_err(|error| build_failure(index, item, error))?
        }
        (CairnResource::ProjectReference { project, name }, ChangeMode::Delete) => {
            apply_project_reference_delete(orch, project, name, dry_run, principal.as_ref())
                .await
                .map_err(|error| build_failure(index, item, error))?
        }
        (CairnResource::Projects, ChangeMode::Create) => {
            let payload = payload()?;
            // A project is born with its general thread, and a thread exists
            // only by the operator's act (tenet 1527). A resource write proves
            // the operator only when the verified desktop makes it.
            if !dry_run && !request.is_desktop_operator() {
                return Err(build_failure(
                    index,
                    item,
                    "Creating a project brings its general thread into existence, which only the operator does: the operator adds a project in the app. Nothing was created.",
                ));
            }
            let source = super::super::projects::creation_config_source(payload)
                .map_err(|error| build_failure(index, item, error))?;
            let principal = if !dry_run
                && source == cairn_core::models::CreateProjectConfigSource::Workspace
            {
                let actor = cairn_core::authorization::mutation_principal(orch, request)
                    .await
                    .map_err(|error| {
                        build_failure(
                            index,
                            item,
                            format!("{error} Workspace is the default for project creation. If checkout-held configuration is intended, explicitly pass configSource: in_tree."),
                        )
                    })?;
                Some(actor)
            } else {
                None
            };
            apply_projects_create(orch, payload, dry_run, principal.as_ref())
                .await
                .map_err(|error| build_failure(index, item, error))?
        }
        (CairnResource::Project { project }, ChangeMode::Patch) => {
            let payload = payload()?;
            if let Some(refusal) = operator_only_upstream_switch(payload, request.run_id.is_some())
            {
                return Err(build_failure(index, item, refusal));
            }
            apply_project_patch(orch, project, payload, dry_run)
                .await
                .map_err(|error| build_failure(index, item, error))?
        }
        (CairnResource::ProjectSettings { project }, ChangeMode::Patch) => {
            let payload = payload()?;
            if let Some(refusal) = operator_only_upstream_switch(payload, request.run_id.is_some())
            {
                return Err(build_failure(index, item, refusal));
            }
            apply_project_settings_patch(
                orch,
                project,
                payload,
                dry_run,
                held_store,
                principal.as_ref(),
            )
            .await
            .map_err(|error| build_failure(index, item, error))?
        }
        _ => return Ok(None),
    };
    Ok(Some(summary))
}

/// Following upstream decides what Cairn may later merge into the fork's
/// default branch, and syncing with it writes that branch, so both switches
/// are the operator's call, on every patch path that could carry them. A
/// request that carries a run is an agent's.
fn operator_only_upstream_switch(payload: &serde_json::Value, agent: bool) -> Option<&'static str> {
    if !agent {
        return None;
    }
    if payload.get("upstreamTracking").is_some() {
        return Some(
            "Refused: only the operator turns upstream tracking on or off; ask them to use the \
             project's settings. Nothing changed.",
        );
    }
    if payload.get("upstreamAutoSync").is_some() {
        return Some(
            "Refused: only the operator turns automatic sync with upstream on or off; ask them \
             to use the project's settings. Nothing changed.",
        );
    }
    None
}
