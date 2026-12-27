use cairn_config::library::{self, LibraryKind, LibraryRoots, Listed};

use crate::library_scope::LibraryScope;
use cairn_core::config::recipes::{self as config_recipes, FileRecipe};
use cairn_core::config::ConfigResult;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::library_listing::{origin_lines, render_collection};

fn render_rows(
    rows: Vec<Listed<FileRecipe>>,
    roots: &LibraryRoots,
    project_key: Option<&str>,
    project_only: bool,
    policy: &cairn_core::config::contextual_packages::ContextualPackagesConfig,
) -> String {
    let rows = rows
        .into_iter()
        .filter(|row| match &row.entry {
            ConfigResult::Ok(recipe) => policy.is_selected(
                cairn_core::config::contextual_packages::ContextualPackageKind::Recipe,
                &row.name,
                &recipe.bundles,
            ),
            ConfigResult::Err { .. } => true,
        })
        .collect();
    render_collection(
        "Recipes",
        "recipe",
        LibraryKind::Recipe,
        rows,
        project_key,
        project_only,
        roots,
        |recipe: &FileRecipe| recipe.recipe.name.clone(),
    )
}

pub(crate) async fn read_recipes_collection(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let scope = LibraryScope::resolve(orch, request, explicit_project).await?;
    let rows = match config_recipes::list_recipe_rows(&scope.roots) {
        Ok(rows) => rows,
        Err(e) => return Err(format!("Error listing recipes: {e}")),
    };
    let policy = scope.contextual_packages();
    Ok(render_rows(
        rows,
        &scope.roots,
        scope.project_key(),
        explicit_project.is_some(),
        &policy,
    ))
}

pub(crate) async fn read_recipe(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    recipe_id: &str,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let scope = LibraryScope::resolve(orch, request, explicit_project).await?;
    let resolved = match config_recipes::resolve_recipe(&scope.roots, recipe_id) {
        Ok(resolved) => resolved,
        Err(error) if error.is_not_found() => return Err(not_found(recipe_id, explicit_project)),
        Err(error) => return Err(format!("{error}\n")),
    };

    if explicit_project.is_some() && !resolved.origin.is_project() {
        return Err(not_found(recipe_id, explicit_project));
    }
    let recipe = &resolved.item;
    let policy = scope.contextual_packages();
    if !policy.is_selected(
        cairn_core::config::contextual_packages::ContextualPackageKind::Recipe,
        recipe_id,
        &recipe.bundles,
    ) {
        return Err(not_found(recipe_id, explicit_project));
    }

    let source = match std::fs::read_to_string(&recipe.file_path) {
        Ok(source) => source,
        Err(e) => return Err(format!("Error reading recipe source: {e}")),
    };
    let diagnostics = orch.decision_diagnostics(&recipe.recipe.nodes, scope.project_id());
    Ok(render_recipe_full_source(&resolved, &source, &diagnostics))
}

pub(crate) fn render_recipe_full_source(
    resolved: &library::Resolved<FileRecipe>,
    source: &str,
    diagnostics: &[cairn_core::internal::orchestrator::DecisionDiagnostic],
) -> String {
    let recipe = &resolved.item;
    let mut out = format!(
        "# Recipe `{}` — {}\n\n{}\n",
        recipe.recipe.id,
        recipe.recipe.name,
        origin_lines(
            LibraryKind::Recipe,
            &recipe.recipe.id,
            &resolved.origin,
            &resolved.shadows
        ),
    );
    if !diagnostics.is_empty() {
        out.push_str("## decisions\n\n");
        for diagnostic in diagnostics {
            let standing = if diagnostic.blocking {
                "refused at save and launch"
            } else {
                "note"
            };
            out.push_str(&format!("- {standing}: {}\n", diagnostic.message));
        }
        out.push('\n');
    }
    out.push_str("## source\n\n");
    out.push_str(source.trim_end());
    out.push('\n');
    out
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
    #[allow(unused_imports)]
    use cairn_config::library::Origin;
    use std::path::Path;
    use tempfile::tempdir;

    fn write_recipe(dir: &Path, id: &str, name: &str) {
        let recipes_dir = dir.join("recipes");
        std::fs::create_dir_all(&recipes_dir).unwrap();
        let content = format!(
            "cairnVersion: 1\nname: {name}\ndescription: Description for {id}\ntrigger: issue\ncontext: issue\n\nnodes:\n  - id: trigger-1\n    type: trigger\n    name: Trigger\n    position: 0@0\n\nedges: []\n"
        );
        std::fs::write(recipes_dir.join(format!("{id}.yaml")), content).unwrap();
    }

    #[test]
    fn read_renders_full_yaml_source() {
        let temp = tempdir().unwrap();
        write_recipe(temp.path(), "build", "Build Flow");

        let recipe =
            config_recipes::resolve_recipe(&LibraryRoots::workspace(temp.path()), "build").unwrap();
        let source = std::fs::read_to_string(&recipe.item.file_path).unwrap();
        let rendered = render_recipe_full_source(&recipe, &source, &[]);
        assert!(rendered.contains("type: trigger"));
    }
}
