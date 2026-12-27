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
    let project_id = project_id(o, project).await?;
    cairn_core::routes::validate_references(
        o,
        route,
        &|reference| {
            cairn_core::config::responses::get_response(&roots, reference)
                .map(|file| file.map(|file| file.definition))
        },
        &|settings| {
            cairn_core::internal::execution::recipe::check_execution_settings(
                o,
                &roots,
                project_id.as_deref(),
                settings,
            )
        },
    )
    .await
}
pub(super) async fn project_id(
    o: &Orchestrator,
    project_key: Option<&str>,
) -> Result<Option<String>, String> {
    let Some(key) = project_key else {
        return Ok(None);
    };
    let db = o.db.for_project(key).await;
    cairn_core_base::run_context::project_id_by_key(&db, key)
        .await
        .map(Some)
}
pub(super) async fn refuse_unanswerable(
    o: &Orchestrator,
    route: &RouteDefinition,
    project_key: Option<&str>,
) -> Result<(), String> {
    let project_id = project_id(o, project_key).await?;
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
    let (path, id) = patch_destination(&roots, &layer, requested.is_some(), id)?;
    if dry {
        return Ok(format!("Would update route '{id}'"));
    }
    std::fs::create_dir_all(path.parent().expect("a route file has a directory"))
        .map_err(|e| e.to_string())?;
    std::fs::write(&path, text).map_err(|e| e.to_string())?;
    cairn_core::config::commit_config_paths(&[path], &format!("cairn: update route {id}"));
    emit_change(o, "modified", &id);
    Ok(ack(o, r, format!("Updated route '{id}'"), &layer, &id).await)
}

fn patch_destination(
    roots: &LibraryRoots,
    layer: &Origin,
    explicit_layer: bool,
    id: &str,
) -> Result<(PathBuf, String), String> {
    use cairn_core::config::routes::{resolve_route, route_file_in};
    if let Some(path) = route_file_in(roots, layer, id)? {
        let stored_id = path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap()
            .to_owned();
        return Ok((path, stored_id));
    }
    let mut workspace = roots.clone();
    workspace.project = None;
    match resolve_route(&workspace, id) {
        Ok(resolved) => match resolved.origin.pack_id() {
            Some(_) if explicit_layer && layer.is_workspace() => {
                let id = resolved.item.id;
                Ok((route_path(roots, layer, &id)?, id))
            }
            Some(pack) => Err(cairn_config::library::pack_edit_refusal(
                LibraryKind::Route,
                id,
                pack,
            )),
            None => Err(format!("Route not found: {id}")),
        },
        Err(error) if error.is_not_found() => Err(format!("Route not found: {id}")),
        Err(error) => Err(error.to_string()),
    }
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
        Some(origin) => cairn_core::config::routes::route_file_in(&roots, origin, id)?.is_some(),
        None => {
            let resolved = cairn_core::config::routes::resolve_route(&roots, id);
            cairn_config::library::located(resolved, |route| route.file_path)?.is_some()
        }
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

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_config::library::PackLayer;

    #[test]
    fn mixed_case_patch_keeps_workspace_and_pack_route_spelling() {
        let temp = tempfile::tempdir().unwrap();
        let workspace = temp.path().join("workspace");
        let pack = temp.path().join("pack");
        let stored = workspace.join("routes/stored.yaml");
        let bundled = pack.join("routes/bundled.yaml");
        for path in [&stored, &bundled] {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(
                path,
                "name: Fixture\ndescription: A route fixture\nwhen:\n  - fact: attention\n    presence: away\ntransforms: []\nto:\n  kind: channel\n  register: notify\n  initiatedBy: operator_subscription\ndedupe: 10m\n",
            )
            .unwrap();
        }
        let mut roots = LibraryRoots::workspace(&workspace);
        roots.packs = vec![PackLayer {
            id: "test".into(),
            root: pack,
            removed: Default::default(),
        }];
        assert_eq!(
            patch_destination(&roots, &Origin::Workspace, false, "Stored").unwrap(),
            (stored, "stored".into())
        );
        assert_eq!(
            patch_destination(&roots, &Origin::Workspace, true, "Bundled").unwrap(),
            (workspace.join("routes/bundled.yaml"), "bundled".into())
        );
    }
}
