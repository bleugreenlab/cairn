use cairn_config::library::{self, LibraryKind, LibraryRoots, Origin};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;

async fn scope_roots(o: &Orchestrator, p: Option<&str>) -> Result<LibraryRoots, String> {
    Ok(crate::library_scope::LibraryScope::for_project(o, p)
        .await?
        .roots)
}
fn reject(r: &McpCallbackRequest, id: &str, p: Option<&str>) -> Result<(), String> {
    if p.is_some() && r.run_id.is_some() {
        Err(format!("Project response '{id}' must be edited through a relative .cairn/responses file target with commit_msg"))
    } else {
        Ok(())
    }
}
pub(super) fn markdown(
    payload: &serde_json::Value,
    old: Option<&cairn_core::config::responses::FileResponse>,
) -> Result<String, String> {
    let mut v = old
        .map(|x| serde_json::to_value(&x.definition).unwrap())
        .unwrap_or_else(|| serde_json::json!({}));
    let m = v.as_object_mut().unwrap();
    for k in [
        "name",
        "description",
        "models",
        "options",
        "variables",
        "output",
        "timeout",
        "examples",
    ] {
        if let Some(x) = payload.get(k) {
            m.insert(k.into(), x.clone());
        }
    }
    let prompt = payload
        .get("prompt")
        .and_then(|x| x.as_str())
        .map(str::to_owned)
        .or_else(|| old.map(|x| x.definition.template.clone()))
        .ok_or("payload.prompt is required")?;
    let text = format!(
        "---\n{}---\n{}",
        serde_yaml::to_string(&v).map_err(|e| e.to_string())?,
        prompt
    );
    cairn_core::responses::parse_definition(&text)?;
    Ok(text)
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
        Ok(roots) => super::workspace_write_ack(text, &roots, LibraryKind::Response, id),
        Err(_) => text,
    }
}
pub(super) async fn create(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    pay: &serde_json::Value,
    p: Option<&str>,
) -> Result<String, String> {
    let name =
        super::payload_trimmed_non_empty_str(pay, "name", &[]).ok_or("payload.name is required")?;
    let id = cairn_core::models::slugify(name);
    reject(r, &id, p)?;
    let roots = scope_roots(o, p).await?;
    let layer = super::write_layer(Some(pay), &roots, p)?.unwrap_or(Origin::Workspace);
    let path = roots
        .layer_dir(LibraryKind::Response, &layer)
        .ok_or("a response layer has a directory")?
        .join(format!("{id}.md"));
    if path.exists() {
        return Err(format!("Response already exists: {id}"));
    }
    std::fs::create_dir_all(path.parent().unwrap()).map_err(|e| e.to_string())?;
    std::fs::write(&path, markdown(pay, None)?).map_err(|e| e.to_string())?;
    cairn_core::config::commit_config_paths(&[path], &format!("cairn: create response {id}"));
    Ok(ack(o, r, format!("Created response '{id}'"), &layer, &id).await)
}
pub(super) async fn patch(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    pay: &serde_json::Value,
    id: &str,
    p: Option<&str>,
) -> Result<String, String> {
    reject(r, id, p)?;
    let roots = scope_roots(o, p).await?;
    let resolved = match p {
        Some(_) => match roots.project_origin() {
            Some(layer) => cairn_core::config::responses::resolve_response_in(&roots, &layer, id),
            None => return Err(format!("Response not found: {id}")),
        },
        None => cairn_core::config::responses::resolve_response(&roots, id),
    };
    let x = match resolved {
        Ok(resolved) => resolved.item,
        Err(error) if error.is_not_found() => return Err(format!("Response not found: {id}")),
        Err(error) => return Err(error.to_string()),
    };
    let id = x.id.as_str();
    let target = super::write_layer(Some(pay), &roots, p)?.unwrap_or_else(|| x.origin.clone());
    let path = patch_destination(&roots, &target, &x)?;
    std::fs::create_dir_all(path.parent().expect("a response file has a directory"))
        .map_err(|e| e.to_string())?;
    std::fs::write(&path, markdown(pay, Some(&x))?).map_err(|e| e.to_string())?;
    cairn_core::config::commit_config_paths(&[path], &format!("cairn: update response {id}"));
    Ok(ack(o, r, format!("Updated response '{id}'"), &target, id).await)
}
fn patch_destination(
    roots: &LibraryRoots,
    target: &Origin,
    response: &cairn_core::config::responses::FileResponse,
) -> Result<std::path::PathBuf, String> {
    match target {
        Origin::Pack { id: pack } => Err(library::pack_edit_refusal(
            LibraryKind::Response,
            &response.id,
            pack,
        )),
        layer if *layer == response.origin => Ok(response.file_path.clone()),
        layer => Ok(roots
            .layer_dir(LibraryKind::Response, layer)
            .ok_or("Project path required for a project-scoped response")?
            .join(format!("{}.md", response.id))),
    }
}

pub(super) async fn delete(
    o: &Orchestrator,
    r: &McpCallbackRequest,
    pay: Option<&serde_json::Value>,
    id: &str,
    p: Option<&str>,
) -> Result<String, String> {
    reject(r, id, p)?;
    let roots = scope_roots(o, p).await?;
    let layer = super::write_layer(pay, &roots, p)?;
    let changed = cairn_core::config::responses::delete_response(&roots, id, layer.as_ref())?
        .ok_or_else(|| format!("Response not found: {id}"))?;
    cairn_core::config::commit_config_paths(&[changed], &format!("cairn: delete response {id}"));
    if p.is_none() {
        o.emit_pack_registry_change();
    }
    Ok(format!("Deleted response '{id}'"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_config::library::PackLayer;

    #[test]
    fn mixed_case_pack_response_override_keeps_stored_spelling() {
        let temp = tempfile::tempdir().unwrap();
        let workspace = temp.path().join("workspace");
        let pack = temp.path().join("pack");
        let bundled = pack.join("responses/bundled.md");
        std::fs::create_dir_all(bundled.parent().unwrap()).unwrap();
        std::fs::write(
            bundled,
            include_str!("../../../../packs/core/responses/conveyor.md"),
        )
        .unwrap();
        let mut roots = LibraryRoots::workspace(&workspace);
        roots.packs = vec![PackLayer {
            id: "test".into(),
            root: pack,
            removed: Default::default(),
        }];
        let resolved = cairn_core::config::responses::resolve_response(&roots, "Bundled").unwrap();
        assert_eq!(
            patch_destination(&roots, &Origin::Workspace, &resolved.item).unwrap(),
            workspace.join("responses/bundled.md")
        );
    }
}
