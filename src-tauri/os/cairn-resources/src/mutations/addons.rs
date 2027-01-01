use cairn_common::contract::ChangeItem;
use cairn_config::library::{located, LibraryKind, Origin};
use cairn_core::config::addons;
use cairn_core::internal::callback::types::{ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::{
    addons::{addon_definition_path, write_addon_definition, AddonModelPins},
    Orchestrator,
};
use cairn_core_base::resource_support::values::ResourceMutationResult;
use cairn_uri::CairnResource;
use serde_json::Value;

pub(super) fn content(payload: &Value) -> Result<&str, String> {
    payload
        .get("content")
        .and_then(Value::as_str)
        .ok_or_else(|| "payload.content must be addon Markdown".to_string())
}

pub(super) fn pin_patch(payload: Option<&Value>) -> bool {
    payload.is_some_and(|payload| {
        payload.get("models").is_some() || payload.get("delegateModels").is_some()
    })
}

pub(super) async fn dispatch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    index: usize,
    item: &ChangeItem,
    dry_run: bool,
    resource: &CairnResource,
) -> ResourceMutationResult<Option<String>> {
    use CairnResource::*;
    let (project, addressed) = match resource {
        Addons => (None, None),
        ProjectAddons { project } => (Some(project.as_str()), None),
        Addon { addon_id } => (None, Some(addon_id.as_str())),
        ProjectAddon { project, addon_id } => (Some(project.as_str()), Some(addon_id.as_str())),
        _ => return Ok(None),
    };
    apply(orch, request, item, project, addressed, dry_run)
        .await
        .map(Some)
        .map_err(|error| super::build_failure(index, item, error))
}

async fn apply(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    item: &ChangeItem,
    project: Option<&str>,
    addressed: Option<&str>,
    dry_run: bool,
) -> Result<String, String> {
    let empty = serde_json::json!({});
    let payload = item.payload.as_ref().unwrap_or(&empty);
    let roots = super::scope_roots(orch, request, project).await?;
    let id = addressed
        .or_else(|| payload.get("id").and_then(Value::as_str))
        .ok_or("payload.id is required")?;
    if pin_patch(Some(payload)) {
        if project.is_some() {
            return Err("Model pins belong to a pack addon, not a project definition".into());
        }
        let pins: AddonModelPins =
            serde_json::from_value(payload.clone()).map_err(|e| e.to_string())?;
        if dry_run {
            pins.validate(&roots, id)?;
        } else {
            orch.apply_addon_model_pins(&roots, id, pins)?;
        }
        return Ok(format!(
            "{} model pins for addon '{id}'",
            if dry_run { "Would update" } else { "Updated" }
        ));
    }

    let explicit_layer = super::write_layer(Some(payload), &roots, project)?;
    let layer = match explicit_layer {
        Some(layer) => layer,
        None if item.mode == ChangeMode::Create => Origin::Workspace,
        None => {
            let workspace_path = addon_definition_path(&roots, &Origin::Workspace, id)?;
            if workspace_path.exists() {
                Origin::Workspace
            } else {
                let (origin, path) =
                    located(addons::resolve_addon(&roots, id), |addon| addon.file_path)?
                        .ok_or_else(|| format!("Addon not found: {id}"))?;
                if let Origin::Pack { id: pack } = &origin {
                    if item.mode == ChangeMode::Delete {
                        if dry_run {
                            return Ok(format!("Would remove addon '{id}' from pack {pack}"));
                        }
                        return super::packs::apply_pack_item_removal(
                            orch,
                            pack,
                            cairn_core::config::pack::PackItemKind::Addon,
                            path.file_stem()
                                .and_then(|stem| stem.to_str())
                                .unwrap_or(id),
                        )
                        .map(|result| result.summary);
                    }
                    return Err(cairn_config::library::pack_edit_refusal(
                        LibraryKind::Addon,
                        id,
                        pack,
                    ));
                }
                origin
            }
        }
    };
    let source = if item.mode == ChangeMode::Delete {
        None
    } else {
        Some(content(payload)?)
    };
    let path = write_addon_definition(
        &roots,
        &layer,
        id,
        source,
        item.mode == ChangeMode::Create,
        dry_run,
    )?;
    if !dry_run {
        cairn_core::config::commit_config_paths(
            &[path],
            &format!("cairn: {} addon {id}", item.mode.as_str()),
        );
    }
    if !dry_run {
        let action = match item.mode {
            ChangeMode::Create => "created",
            ChangeMode::Delete => "removed",
            _ => "modified",
        };
        orch.emit_addon_config_change(action, id);
    }
    let uri = match project {
        Some(project) => cairn_uri::build_project_addon_uri(project, id),
        None => cairn_uri::build_addon_uri(id),
    };
    Ok(format!(
        "{} addon [{id}]({uri}) in {layer}",
        if dry_run {
            format!("Would {}", item.mode.as_str())
        } else {
            match item.mode {
                ChangeMode::Create => "Created".into(),
                ChangeMode::Delete => "Deleted".into(),
                _ => "Updated".into(),
            }
        }
    ))
}
