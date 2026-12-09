use cairn_config::library::{LibraryKind, LibraryRoots, Origin};
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::routes::{FactRegistry, RouteDefinition};
use std::path::PathBuf;

/// The roots a route write addresses: the explicit project's selected source,
/// else the workspace alone.
async fn write_roots(o: &Orchestrator, p: Option<&str>) -> Result<LibraryRoots, String> {
    Ok(crate::library_scope::LibraryScope::for_project(o, p)
        .await?
        .roots)
}

/// Where route `id` lives in the layer `roots` writes to.
fn route_path(roots: &LibraryRoots, id: &str) -> Result<PathBuf, String> {
    let layer = roots.project_origin().unwrap_or(Origin::Workspace);
    Ok(roots
        .layer_dir(LibraryKind::Route, &layer)
        .ok_or("a route layer has a directory")?
        .join(format!("{id}.yaml")))
}
/// Announce that a route file moved.
///
/// A route is a file, not a database row, so nothing else tells the settings
/// surface that this list changed. The client already listens for this event and
/// refetches on it; without the emit, a route an agent creates through
/// `cairn://routes` stays invisible until the window is reloaded.
fn emit_change(o: &Orchestrator, action: &str, id: &str) {
    cairn_core::routes::invalidate_trigger_index(o);
    let _ = o.services.emitter.emit(
        "config-changed",
        serde_json::json!({"entity_type": "route", "action": action, "id": id}),
    );
}
/// The route id `cairn://routes/events` would collide with: the workspace view
/// of the fact log lives there.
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
    // The file is written from the parsed definition, not from what was sent, so
    // a route submitted in the older linear form lands on disk as the graph it
    // healed into rather than as a second serialization that lives on.
    let text = serde_yaml::to_string(&route).map_err(|e| e.to_string())?;
    Ok((cairn_core::config::slugify(&route.name), text, route))
}
/// Check the responses and recipes `route` names resolve in the write's
/// context: the explicit project's library, else the calling run's.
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
/// The settings canvas and this door hold a route to one standard: a decision
/// nothing in scope can answer is refused when it is written, not discovered
/// when it fires.
pub(super) async fn refuse_unanswerable(
    o: &Orchestrator,
    route: &RouteDefinition,
    project_key: Option<&str>,
) -> Result<(), String> {
    // An explicit project that does not resolve is refused, never checked
    // against the no-project policy.
    let project_id = match project_key {
        Some(key) => {
            let db = o.db.for_project(key).await;
            Some(
                cairn_core::internal::mcp::handlers::run_context::project_id_by_key(&db, key)
                    .await?,
            )
        }
        None => None,
    };
    cairn_core::routes::decision::refuse_unanswerable_decisions(o, route, project_id.as_deref())
        .await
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
    let path = route_path(&write_roots(o, p).await?, &id)?;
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
    Ok(format!("Created route '{id}'"))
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
    let mut path = route_path(&write_roots(o, p).await?, id)?;
    if !path.exists() {
        // Only a pack's own route may stand behind a missing local file, and
        // it is never edited: naming the workspace layer defines one in
        // front of it.
        let roots = cairn_config::library::LibraryRoots::workspace(&o.config_dir);
        match cairn_core::config::routes::resolve_route(&roots, id) {
            Ok(resolved) => match resolved.origin.pack_id() {
                Some(pack)
                    if p.is_none()
                        && super::payload_trimmed_non_empty_str(pay, "layer", &[])
                            == Some("workspace") =>
                {
                    let _ = pack;
                    path = o.config_dir.join("routes").join(format!("{id}.yaml"));
                }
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
    Ok(format!("Updated route '{id}'"))
}
pub(super) async fn delete(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    id: &str,
    p: Option<&str>,
    dry: bool,
) -> Result<String, String> {
    reject(r, id, p)?;
    let roots = write_roots(o, p).await?;
    let layer = p.and(roots.project_origin());
    let exists = match &layer {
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
    // An explicit project deletes only the project's own file; otherwise the
    // definition the id resolves to goes: a local file outright, or a pack's
    // own route recorded as removed from its pack.
    let changed = cairn_core::config::routes::delete_route(&roots, id, layer.as_ref())?
        .ok_or_else(|| format!("Route not found: {id}"))?;
    cairn_core::config::commit_config_paths(&[changed], &format!("cairn: delete route {id}"));
    emit_change(o, "removed", id);
    if p.is_none() {
        o.emit_pack_registry_change();
    }
    Ok(format!("Deleted route '{id}'"))
}
