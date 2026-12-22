use cairn_config::library::{LibraryKind, LibraryRoots, Origin};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::{FactRegistry, RouteDefinition};
use std::path::PathBuf;

async fn write_roots(o: &Orchestrator, p: Option<&str>) -> Result<LibraryRoots, String> {
    Ok(crate::library_scope::LibraryScope::for_project(o, p)
        .await?
        .roots)
}

fn route_path(roots: &LibraryRoots, layer: &Origin, id: &str) -> Result<PathBuf, String> {
    Ok(roots
        .layer_dir(LibraryKind::Route, layer)
        .ok_or("a route layer has a directory")?
        .join(format!("{id}.yaml")))
}
fn emit_change(o: &Orchestrator, action: &str, id: &str) {
    cairn_core::routes::invalidate_trigger_index(o);
    let _ = o.services.emitter.emit(
        "config-changed",
        serde_json::json!({"entity_type": "route", "action": action, "id": id}),
    );
}
const RESERVED_ROUTE_ID: &str = "events";

fn reject(r: &McpCallbackRequest, id: &str, p: Option<&str>) -> Result<(), String> {
    if p.is_some() && r.run_id.is_some() {
        Err(format!("Project route '{id}' must be edited through a relative .cairn/routes file target with commit_msg"))
    } else {
        Ok(())
    }
}
pub(super) fn definition(
    pay: &serde_json::Value,
) -> Result<(String, String, RouteDefinition), String> {
    let value = pay
        .get("definition")
        .ok_or("payload.definition is required")?;
    let route = cairn_core::routes::parse_definition(
        &serde_yaml::to_string(value).map_err(|e| e.to_string())?,
        &FactRegistry::default(),
    )?;
    let text = serde_yaml::to_string(&route).map_err(|e| e.to_string())?;
    Ok((cairn_core::models::slugify(&route.name), text, route))
}
async fn validate_references(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    project: Option<&str>,
    route: &RouteDefinition,
) -> Result<(), String> {
    let roots = super::scope_roots(o, r, project).await?;
    cairn_core::routes::validate_references_with(
        o,
        route,
        &|reference| {
            cairn_core::config::responses::get_response(&roots, reference)
                .map(|file| file.map(|file| file.definition))
        },
        &|reference| {
            cairn_core::config::recipes::get_recipe(&roots, reference).map(|file| file.is_some())
        },
    )
    .await
}
pub(super) async fn refuse_unanswerable(
    o: &Orchestrator,
    route: &RouteDefinition,
    project_key: Option<&str>,
) -> Result<(), String> {
    let project_id = match project_key {
        Some(key) => {
            let db = o.db.for_project(key).await;
            Some(cairn_core_base::run_context::project_id_by_key(&db, key).await?)
        }
        None => None,
    };
    cairn_core::routes::decision::refuse_unanswerable_decisions(o, route, project_id.as_deref())
        .await
}

async fn ack(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    text: String,
    layer: &Origin,
    id: &str,
) -> String {
    if !layer.is_workspace() {
        return text;
    }
    match super::scope_roots(o, r, None).await {
        Ok(roots) => super::workspace_write_ack(text, &roots, LibraryKind::Route, id),
        Err(_) => text,
    }
}
pub(super) async fn create(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    pay: &serde_json::Value,
    p: Option<&str>,
    dry: bool,
) -> Result<String, String> {
    let (id, text, route) = definition(pay)?;
    if id == RESERVED_ROUTE_ID {
        return Err(format!(
            "'{RESERVED_ROUTE_ID}' is reserved: cairn://routes/{RESERVED_ROUTE_ID} is the workspace fact log. Rename the route."
        ));
    }
    reject(r, &id, p)?;
    validate_references(o, r, p, &route).await?;
    refuse_unanswerable(o, &route, p).await?;
    let roots = write_roots(o, p).await?;
    let layer = super::write_layer(Some(pay), &roots, p)?.unwrap_or(Origin::Workspace);
    let path = route_path(&roots, &layer, &id)?;
    if path.exists() {
        return Err(format!("Route already exists: {id}"));
    }
    if dry {
        return Ok(format!("Would create route '{id}'"));
    }
    std::fs::create_dir_all(path.parent().unwrap()).map_err(|e| e.to_string())?;
    std::fs::write(&path, text).map_err(|e| e.to_string())?;
    cairn_core::config::commit_config_paths(&[path], &format!("cairn: create route {id}"));
    emit_change(o, "created", &id);
    Ok(ack(o, r, format!("Created route '{id}'"), &layer, &id).await)
}
pub(super) async fn patch(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    pay: &serde_json::Value,
    id: &str,
    p: Option<&str>,
    dry: bool,
) -> Result<String, String> {
    reject(r, id, p)?;
    let (_, text, route) = definition(pay)?;
    validate_references(o, r, p, &route).await?;
    refuse_unanswerable(o, &route, p).await?;
    let roots = write_roots(o, p).await?;
    let requested = super::write_layer(Some(pay), &roots, p)?;
    let layer = requested.clone().unwrap_or(Origin::Workspace);
    let path = route_path(&roots, &layer, id)?;
    if !path.exists() {
        let roots = cairn_config::library::LibraryRoots::workspace(&o.config_dir);
        match cairn_core::config::routes::resolve_route(&roots, id) {
            Ok(resolved) => match resolved.origin.pack_id() {
                Some(_) if requested.as_ref().is_some_and(Origin::is_workspace) => {}
                Some(pack) => {
                    return Err(cairn_config::library::pack_edit_refusal(
                        cairn_config::library::LibraryKind::Route,
                        id,
                        pack,
                    ))
                }
                None => return Err(format!("Route not found: {id}")),
            },
            Err(_) => return Err(format!("Route not found: {id}")),
        }
    }
    if dry {
        return Ok(format!("Would update route '{id}'"));
    }
    std::fs::create_dir_all(path.parent().expect("a route file has a directory"))
        .map_err(|e| e.to_string())?;
    std::fs::write(&path, text).map_err(|e| e.to_string())?;
    cairn_core::config::commit_config_paths(&[path], &format!("cairn: update route {id}"));
    emit_change(o, "modified", id);
    Ok(ack(o, r, format!("Updated route '{id}'"), &layer, id).await)
}
pub(super) async fn delete(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    pay: Option<&serde_json::Value>,
    id: &str,
    p: Option<&str>,
    dry: bool,
) -> Result<String, String> {
    reject(r, id, p)?;
    let roots = write_roots(o, p).await?;
    let layer = super::write_layer(pay, &roots, p)?;
    let exists = match &layer {
        Some(Origin::Workspace) => route_path(&roots, &Origin::Workspace, id)?.is_file(),
        Some(_) => cairn_core::config::routes::get_project_route(&roots, id)
            .map(|route| route.is_some())
            .unwrap_or(true),
        None => cairn_core::config::routes::get_route(&roots, id)
            .map(|route| route.is_some())
            .unwrap_or(false),
    };
    if !exists {
        return Err(format!("Route not found: {id}"));
    }
    if dry {
        return Ok(format!("Would delete route '{id}'"));
    }
    let changed = cairn_core::config::routes::delete_route(&roots, id, layer.as_ref())?
        .ok_or_else(|| format!("Route not found: {id}"))?;
    cairn_core::config::commit_config_paths(&[changed], &format!("cairn: delete route {id}"));
    emit_change(o, "removed", id);
    if p.is_none() {
        o.emit_pack_registry_change();
    }
    Ok(format!("Deleted route '{id}'"))
}
