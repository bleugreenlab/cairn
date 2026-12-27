use cairn_config::library::{self, LibraryKind, LibraryRoots, Origin, ResolveError, Resolved};

use cairn_uri::{build_project_recipe_uri, build_recipe_uri};

use cairn_core::config::recipes::{self as config_recipes, FileRecipe};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::slugify;
use cairn_core::models::RecipeDefinition;
use cairn_core_base::text_edits::text_replacement::TextReplacement;

fn recipe_file_exists(roots: &LibraryRoots, id: &str, layer: &Origin) -> bool {
    roots
        .layer_dir(LibraryKind::Recipe, layer)
        .is_some_and(|dir| {
            ["yaml", "yml"]
                .iter()
                .any(|ext| dir.join(format!("{id}.{ext}")).exists())
        })
}

fn resolve_addressed_recipe(
    roots: &LibraryRoots,
    recipe_id: &str,
    explicit_project: Option<&str>,
) -> Result<Resolved<FileRecipe>, ResolveError> {
    match (explicit_project, roots.project_origin()) {
        (Some(_), Some(layer)) => config_recipes::find_recipe_in(roots, &layer, recipe_id),
        _ => config_recipes::resolve_recipe(roots, recipe_id),
    }
}

fn addressed_recipe(
    roots: &LibraryRoots,
    recipe_id: &str,
    explicit_project: Option<&str>,
) -> Result<FileRecipe, String> {
    match resolve_addressed_recipe(roots, recipe_id, explicit_project) {
        Ok(resolved) => Ok(resolved.item),
        Err(error) if error.is_not_found() => Err(not_found(recipe_id, explicit_project)),
        Err(error) => Err(error.to_string()),
    }
}

pub(super) async fn apply_recipe_create(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let content = super::payload_str(payload, "content", &[])
        .filter(|value| !value.trim().is_empty())
        .ok_or("payload.content is required and must be the recipe YAML body")?;
    let definition = RecipeDefinition::parse(content)?;

    let id = super::payload_trimmed_non_empty_str(payload, "id", &[])
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| match &definition {
            RecipeDefinition::Dag(file) => slugify(&file.name),
            RecipeDefinition::Preset(file) => slugify(&file.name),
        });
    if id.is_empty() {
        return Err("Could not derive recipe id from payload.id or the recipe name".to_string());
    }

    let roots = super::scope_roots(orch, request, explicit_project).await?;
    let layer =
        super::write_layer(Some(payload), &roots, explicit_project)?.unwrap_or(Origin::Workspace);
    if recipe_file_exists(&roots, &id, &layer) {
        return Err(format!("Recipe already exists: {id}"));
    }

    let file_recipe = config_recipes::compile_recipe_definition(definition, &id, layer)?;
    let path = config_recipes::save_recipe(&roots, &file_recipe, None)?;
    cairn_core::config::commit_config_paths(
        std::slice::from_ref(&path),
        &format!("cairn: create recipe {id}"),
    );
    let recipe_uri = match explicit_project {
        Some(project) => build_project_recipe_uri(project, &id),
        None => build_recipe_uri(&id),
    };
    Ok(super::library_write_ack(
        super::created_resource_ack("recipe", &id, &recipe_uri),
        &roots,
        LibraryKind::Recipe,
        &file_recipe.origin,
        &file_recipe,
    ))
}

fn recipe_patch_ack(ack: String, roots: &LibraryRoots, layer: &Origin, id: &str) -> String {
    match config_recipes::find_recipe_in(roots, layer, id) {
        Ok(found) => super::library_write_ack(ack, roots, LibraryKind::Recipe, layer, &found.item),
        Err(_) => ack,
    }
}

pub(super) async fn apply_recipe_patch(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &serde_json::Value,
    recipe_id: &str,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let roots = super::scope_roots(orch, request, explicit_project).await?;
    let layer = super::write_layer(Some(payload), &roots, explicit_project)?;
    let view = super::layer_view(&roots, layer.as_ref());
    let existing = addressed_recipe(&view, recipe_id, explicit_project)?;
    let target = layer.unwrap_or_else(|| existing.origin.clone());
    if let Origin::Pack { id: pack } = &target {
        return Err(library::pack_edit_refusal(
            LibraryKind::Recipe,
            &existing.recipe.id,
            pack,
        ));
    }
    let write_path = if target == existing.origin {
        existing.file_path.clone()
    } else {
        roots
            .layer_dir(LibraryKind::Recipe, &target)
            .ok_or("Project path required for a project-scoped recipe")?
            .join(format!("{}.yaml", existing.recipe.id))
    };

    let text_replacement = TextReplacement::from_payload(payload)?;
    let has_content = super::payload_str(payload, "content", &[])
        .map(|value| !value.trim().is_empty())
        .unwrap_or(false);

    if let Some(edit) = text_replacement {
        if has_content {
            return Err(
                "payload.content cannot be combined with old_string/new_string; \
                 use one full-content replace OR one targeted text replacement"
                    .to_string(),
            );
        }
        let source = std::fs::read_to_string(&existing.file_path)
            .map_err(|e| format!("Failed to read recipe source: {e}"))?;
        let updated = recipe_text_replacement(&source, edit, &existing.recipe.id, target.clone())?;
        if let Some(dir) = write_path.parent() {
            std::fs::create_dir_all(dir).map_err(|e| format!("Failed to create directory: {e}"))?;
        }
        std::fs::write(&write_path, &updated)
            .map_err(|e| format!("Failed to write recipe file: {e}"))?;
        cairn_core::config::commit_config_paths(
            std::slice::from_ref(&write_path),
            &format!("cairn: edit recipe {recipe_id}"),
        );
        return Ok(recipe_patch_ack(
            format!("Edited recipe '{recipe_id}'"),
            &roots,
            &target,
            &existing.recipe.id,
        ));
    }

    let content = super::payload_str(payload, "content", &[])
        .filter(|value| !value.trim().is_empty())
        .ok_or(
            "payload.content (full recipe YAML body) or old_string/new_string (targeted edit) is required",
        )?;
    let mut file_recipe = config_recipes::compile_recipe_definition(
        RecipeDefinition::parse(content)?,
        &existing.recipe.id,
        target.clone(),
    )?;
    file_recipe.file_path = write_path;
    let path = config_recipes::save_recipe(&roots, &file_recipe, None)?;
    cairn_core::config::commit_config_paths(
        std::slice::from_ref(&path),
        &format!("cairn: update recipe {recipe_id}"),
    );
    Ok(recipe_patch_ack(
        format!("Updated recipe '{recipe_id}'"),
        &roots,
        &target,
        &existing.recipe.id,
    ))
}

fn recipe_text_replacement(
    source: &str,
    edit: TextReplacement<'_>,
    id: &str,
    origin: Origin,
) -> Result<String, String> {
    let updated = edit.apply(source)?;
    config_recipes::compile_recipe_definition(RecipeDefinition::parse(&updated)?, id, origin)?;
    Ok(updated)
}

pub(super) async fn apply_recipe_delete(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: Option<&serde_json::Value>,
    recipe_id: &str,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let roots = super::scope_roots(orch, request, explicit_project).await?;
    let origin = match super::write_layer(payload, &roots, explicit_project)? {
        Some(layer) if explicit_project.is_none() => layer,
        _ => {
            library::located(
                resolve_addressed_recipe(&roots, recipe_id, explicit_project),
                |recipe| recipe.file_path,
            )?
            .ok_or_else(|| not_found(recipe_id, explicit_project))?
            .0
        }
    };
    let changed = config_recipes::delete_recipe(&roots, recipe_id, Some(&origin))?
        .ok_or_else(|| not_found(recipe_id, explicit_project))?;
    cairn_core::config::commit_config_paths(
        std::slice::from_ref(&changed),
        &format!("cairn: delete recipe {recipe_id}"),
    );
    Ok(match origin.pack_id() {
        Some(pack) => format!("Removed recipe '{recipe_id}' from pack {pack}"),
        None => format!("Deleted recipe '{recipe_id}'"),
    })
}

fn not_found(recipe_id: &str, explicit_project: Option<&str>) -> String {
    match explicit_project {
        Some(project) => format!(
            "Recipe not found in project {}: {recipe_id}",
            cairn_uri::canonical_project(project)
        ),
        None => format!("Recipe not found: {recipe_id}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn edit_recipe(source: &str, edit: TextReplacement<'_>) -> Result<String, String> {
        recipe_text_replacement(source, edit, "build-flow", Origin::Workspace)
    }

    const VALID_SOURCE: &str = "cairnVersion: 1\nname: Build Flow\ndescription: A flow\ntrigger: issue\ncontext: issue\n\nnodes:\n  - id: trigger-1\n    type: trigger\n    name: Trigger\n    position: 0@0\n\nedges: []\n";

    fn edit<'a>(old: &'a str, new: &'a str) -> TextReplacement<'a> {
        TextReplacement {
            old,
            new,
            replace_all: false,
        }
    }

    #[test]
    fn text_replacement_edits_one_field_and_round_trips() {
        let updated = edit_recipe(VALID_SOURCE, edit("name: Build Flow", "name: Renamed Flow"))
            .expect("valid edit should succeed");
        assert!(updated.contains("name: Renamed Flow"));
        assert!(!updated.contains("name: Build Flow"));
        let definition = RecipeDefinition::parse(&updated).unwrap();
        assert!(matches!(definition, RecipeDefinition::Dag(file) if file.name == "Renamed Flow"));
    }

    #[test]
    fn text_replacement_yielding_invalid_yaml_is_rejected() {
        let result = edit_recipe(VALID_SOURCE, edit("name: Build Flow", "name: [unclosed"));
        assert!(
            result.is_err(),
            "invalid YAML must be rejected, got {result:?}"
        );
    }

    #[test]
    fn text_replacement_yielding_invalid_recipe_is_rejected() {
        let result = edit_recipe(
            VALID_SOURCE,
            edit(
                "nodes:\n  - id: trigger-1\n    type: trigger\n    name: Trigger\n    position: 0@0\n",
                "nodes: []\n",
            ),
        );
        assert!(
            result.is_err(),
            "a recipe with no nodes must be rejected, got {result:?}"
        );
    }

    #[test]
    fn text_replacement_missing_anchor_errors() {
        let result = edit_recipe(VALID_SOURCE, edit("name: Nonexistent", "name: X"));
        assert!(result.is_err(), "a non-matching old_string must error");
    }
}
