use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};

use cairn_config::library::{
    self, LibraryItem, LibraryKind, LibraryRef, LibraryRoots, Listed, Origin, ResolveError,
    Resolved,
};

use crate::models::{Recipe, RecipeFile, RecipeNodeType};
use cairn_domain::{ExecutionPresetFile, ExecutionSettings, RecipeDefinition, SystemWorker};

use super::{id_from_path, ConfigResult};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileRecipe {
    #[serde(flatten)]
    pub recipe: Recipe,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preset: Option<ExecutionPresetFile>,
    #[serde(default)]
    pub bundles: Vec<String>,
    pub origin: Origin,
    pub file_path: PathBuf,
}

impl FileRecipe {
    pub fn is_project_scoped(&self) -> bool {
        self.origin.is_project()
    }
}

impl LibraryItem for FileRecipe {
    fn library_id(&self) -> &str {
        &self.recipe.id
    }

    fn authority(&self) -> Map<String, Value> {
        use crate::models::decision::DecisionNode;
        use crate::models::{
            ActionNodeConfig, AgentNodeConfig, ArtifactNodeConfig, CheckpointNodeConfig,
            ConditionNodeConfig, ContextNodeConfig, RecipeEdge, RecipeNode, SchemaConfig,
        };

        let FileRecipe {
            recipe,
            preset,
            bundles: _,
            origin: _,
            file_path: _,
        } = self;
        let Recipe {
            id: _,
            name: _,
            description: _,
            trigger,
            workspace_id: _,
            project_id: _,
            is_system: _,
            version: _,
            parent_recipe_id: _,
            child_recipe_id: _,
            created_at: _,
            updated_at: _,
            nodes,
            edges,
            execution: _,
            branch_targets,
        } = recipe;

        // WHY: Loading mints fresh node IDs; file order makes the authority projection stable across loads.
        let label: std::collections::HashMap<&str, String> = nodes
            .iter()
            .enumerate()
            .map(|(index, node)| (node.id.as_str(), format!("n{index}")))
            .collect();
        let named = |id: &str| label.get(id).cloned().unwrap_or_else(|| id.to_string());

        let mut fields = Map::new();
        fields.insert("trigger".into(), json!(trigger));
        fields.insert("branchTargets".into(), json!(branch_targets));
        if let Some(preset) = preset {
            fields.insert("execution".into(), json!(preset.execution));
        }
        let mut graph: Vec<String> = edges
            .iter()
            .map(|edge| {
                let RecipeEdge {
                    id: _,
                    edge_type,
                    source_node_id,
                    source_handle,
                    target_node_id,
                    target_handle,
                } = edge;
                format!(
                    "{}:{source_handle} -> {}:{target_handle} ({})",
                    named(source_node_id),
                    named(target_node_id),
                    serde_json::to_value(edge_type)
                        .ok()
                        .and_then(|v| v.as_str().map(str::to_string))
                        .unwrap_or_default()
                )
            })
            .collect();
        graph.sort();
        if !graph.is_empty() {
            fields.insert("edges".into(), json!(graph));
        }

        let gate = |schema: &SchemaConfig| {
            let SchemaConfig {
                name: _,
                schema: _,
                confirm_policy,
                tool_name: _,
                description: _,
            } = schema;
            json!(confirm_policy)
        };

        for node in nodes {
            let RecipeNode {
                id,
                node_type,
                name: _,
                position: _,
                parent_id: _,
                trigger_config,
                agent_config,
                action_config,
                checkpoint_config,
                artifact_config,
                condition_config,
                decision_config,
                context_config,
            } = node;
            let mut node_fields = Map::new();
            node_fields.insert("type".into(), json!(node_type));
            if let Some(trigger) = trigger_config {
                node_fields.insert("trigger".into(), json!(trigger));
            }
            if let Some(agent) = agent_config {
                let AgentNodeConfig {
                    agent_config_id,
                    models,
                    constraints,
                    output_schema,
                    git_config,
                    rounds,
                } = agent;
                node_fields.insert("agentConfigId".into(), json!(agent_config_id));
                if let Some(rounds) = rounds {
                    node_fields.insert("rounds".into(), json!(rounds));
                }
                if let Some(models) = models {
                    node_fields.insert("models".into(), json!(models));
                }
                if !constraints.is_empty() {
                    node_fields.insert("constraints".into(), json!(constraints));
                }
                if let Some(git) = git_config {
                    node_fields.insert("gitConfig".into(), json!(git));
                }
                if let Some(schema) = output_schema {
                    node_fields.insert("confirmPolicy".into(), gate(schema));
                }
            }
            if let Some(action) = action_config {
                let ActionNodeConfig {
                    action_config_id,
                    action,
                    action_params,
                    input_schema: _,
                    output_schema,
                } = action;
                node_fields.insert("actionConfigId".into(), json!(action_config_id));
                node_fields.insert("action".into(), json!(action));
                node_fields.insert("actionParams".into(), action_params.clone());
                if let Some(schema) = output_schema {
                    node_fields.insert("confirmPolicy".into(), gate(schema));
                }
            }
            if let Some(checkpoint) = checkpoint_config {
                let CheckpointNodeConfig { command, prompt: _ } = checkpoint;
                if let Some(command) = command {
                    node_fields.insert("command".into(), json!(command));
                }
            }
            if let Some(artifact) = artifact_config {
                let ArtifactNodeConfig {
                    name: _,
                    schema: _,
                    confirm_policy,
                    content: _,
                } = artifact;
                if *node_type == RecipeNodeType::Artifact {
                    node_fields.insert("confirmPolicy".into(), json!(confirm_policy));
                }
            }
            if let Some(condition) = condition_config {
                let ConditionNodeConfig {
                    expression,
                    ports,
                    on_error,
                    default_port,
                } = condition;
                node_fields.insert(
                    "condition".into(),
                    json!({
                        "expression": expression,
                        "ports": ports,
                        "onError": on_error,
                        "defaultPort": default_port,
                    }),
                );
            }
            if let Some(decision) = decision_config {
                let DecisionNode {
                    questions: _,
                    models,
                    thresholds,
                } = decision;
                if let Some(models) = models {
                    node_fields.insert("models".into(), json!(models));
                }
                if !thresholds.is_empty() {
                    node_fields.insert("thresholds".into(), json!(thresholds));
                }
            }
            if let Some(context) = context_config {
                let ContextNodeConfig { content: _ } = context;
            }
            fields.insert(format!("node:{}", named(id)), Value::Object(node_fields));
        }
        fields
    }
}

pub fn recipe_file_in(dir: &Path, id: &str) -> Result<Option<PathBuf>, String> {
    library::matching_definition(dir, id, |path| {
        let rank = match path.extension()?.to_str()? {
            "yaml" => 0,
            "yml" => 1,
            _ => return None,
        };
        (!path.is_dir()).then_some((path.file_stem()?.to_str()?, rank))
    })
}

fn load_recipe_in(dir: &Path, id: &str, origin: &Origin) -> Option<ConfigResult<FileRecipe>> {
    match recipe_file_in(dir, id) {
        Ok(Some(path)) => Some(load_recipe_file(&path, origin.clone())),
        Ok(None) => None,
        Err(error) => Some(ConfigResult::Err {
            path: dir.to_path_buf(),
            error,
        }),
    }
}

fn enumerate_recipes(
    dir: &Path,
    origin: &Origin,
) -> Result<Vec<(String, ConfigResult<FileRecipe>)>, String> {
    let mut results = Vec::new();
    for entry in
        std::fs::read_dir(dir).map_err(|e| format!("Failed to read recipes directory: {e}"))?
    {
        let path = entry
            .map_err(|e| format!("Failed to read directory entry: {e}"))?
            .path();
        if path.is_dir() {
            continue;
        }
        let ext = path.extension().and_then(|e| e.to_str());
        if ext != Some("yaml") && ext != Some("yml") {
            continue;
        }
        if let Some(id) = id_from_path(&path) {
            results.push((id, load_recipe_file(&path, origin.clone())));
        }
    }
    Ok(results)
}

pub fn list_recipe_rows(roots: &LibraryRoots) -> Result<Vec<Listed<FileRecipe>>, String> {
    roots.list(LibraryKind::Recipe, enumerate_recipes)
}

pub fn list_recipes(roots: &LibraryRoots) -> Result<Vec<ConfigResult<FileRecipe>>, String> {
    Ok(library::active(list_recipe_rows(roots)?))
}

pub use crate::models::is_recipe_id;
use crate::models::RECIPE_ID_SHAPE;

fn recipe_id_refusal(roots: &LibraryRoots, id: &str) -> String {
    let last = id.rsplit(['/', '\\']).next().unwrap_or(id).trim();
    let stem = last
        .strip_suffix(".yaml")
        .or_else(|| last.strip_suffix(".yml"))
        .unwrap_or(last)
        .trim_start_matches('.');
    let canonical = is_recipe_id(stem)
        .then(|| {
            roots
                .resolve(
                    LibraryKind::Recipe,
                    &LibraryRef::Bare(stem.to_string()),
                    load_recipe_in,
                )
                .ok()
        })
        .flatten()
        .map(|resolved| resolved.item.recipe.id);
    match canonical {
        Some(canonical) => {
            format!("`{id}` is not a recipe id: {RECIPE_ID_SHAPE}. Use `{canonical}`.")
        }
        None => format!("`{id}` is not a recipe id: {RECIPE_ID_SHAPE}, like `build`."),
    }
}

fn recipe_reference(roots: &LibraryRoots, reference: &str) -> Result<LibraryRef, ResolveError> {
    let invalid = |error: String| ResolveError::Invalid {
        path: PathBuf::new(),
        error,
        origin: None,
    };
    let parsed = LibraryRef::parse(LibraryKind::Recipe, reference).map_err(invalid)?;
    if !is_recipe_id(parsed.name()) {
        return Err(invalid(recipe_id_refusal(roots, reference)));
    }
    Ok(parsed)
}

pub fn resolve_recipe(
    roots: &LibraryRoots,
    reference: &str,
) -> Result<Resolved<FileRecipe>, ResolveError> {
    let reference = recipe_reference(roots, reference)?;
    let reference = match reference {
        LibraryRef::Bare(name) if is_core_setup_recipe(&name) => LibraryRef::Pack {
            pack: "core".into(),
            name,
        },
        reference => reference,
    };
    roots.resolve(LibraryKind::Recipe, &reference, load_recipe_in)
}

pub fn resolve_recipe_in(
    roots: &LibraryRoots,
    layer: &Origin,
    id: &str,
) -> Result<Resolved<FileRecipe>, ResolveError> {
    if !is_recipe_id(id) {
        return Err(ResolveError::Invalid {
            path: PathBuf::new(),
            error: recipe_id_refusal(roots, id),
            origin: None,
        });
    }
    roots.resolve_in(LibraryKind::Recipe, layer, id, load_recipe_in)
}

pub fn find_recipe_in(
    roots: &LibraryRoots,
    layer: &Origin,
    id: &str,
) -> Result<Resolved<FileRecipe>, ResolveError> {
    if !is_recipe_id(id) {
        return Err(ResolveError::Invalid {
            path: PathBuf::new(),
            error: recipe_id_refusal(roots, id),
            origin: None,
        });
    }
    roots.find_in(LibraryKind::Recipe, layer, id, load_recipe_in)
}

pub fn get_recipe(roots: &LibraryRoots, id: &str) -> Result<Option<FileRecipe>, String> {
    match resolve_recipe(roots, id) {
        Ok(resolved) => Ok(Some(resolved.item)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

pub fn save_recipe(
    roots: &LibraryRoots,
    file_recipe: &FileRecipe,
    layer: Option<&Origin>,
) -> Result<PathBuf, String> {
    let target = layer.unwrap_or(&file_recipe.origin);
    if let Origin::Pack { id: pack } = target {
        return Err(library::pack_edit_refusal(
            LibraryKind::Recipe,
            &file_recipe.recipe.id,
            pack,
        ));
    }
    if is_core_setup_recipe(&file_recipe.recipe.id) {
        return Err("Only the core pack may define the setup recipe".into());
    }
    if file_recipe.recipe.is_system || reserved_system_recipe(&file_recipe.recipe.id) {
        return Err("Only the core pack may define system recipes".into());
    }
    let path = if layer.is_none() && !file_recipe.file_path.as_os_str().is_empty() {
        if let Some(parent) = file_recipe.file_path.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("Failed to create directory: {}", e))?;
        }
        file_recipe.file_path.clone()
    } else {
        if !is_recipe_id(&file_recipe.recipe.id) {
            return Err(format!(
                "cannot save recipe `{}`: {RECIPE_ID_SHAPE}",
                file_recipe.recipe.id
            ));
        }
        let dir = roots
            .layer_dir(LibraryKind::Recipe, target)
            .ok_or("Project path required for project-scoped recipe")?;
        std::fs::create_dir_all(&dir)
            .map_err(|e| format!("Failed to create recipes directory: {}", e))?;
        dir.join(format!("{}.yaml", file_recipe.recipe.id))
    };

    let mut recipe_file: RecipeFile = file_recipe.recipe.clone().into();
    recipe_file.bundles = file_recipe.bundles.clone();
    let yaml = match &file_recipe.preset {
        Some(preset) => serde_yaml::to_string(preset).map_err(|error| error.to_string())?,
        None => recipe_file.to_yaml()?,
    };

    std::fs::write(&path, yaml).map_err(|e| format!("Failed to write recipe file: {}", e))?;

    Ok(path)
}

pub fn delete_recipe(
    roots: &LibraryRoots,
    id: &str,
    layer: Option<&Origin>,
) -> Result<Option<PathBuf>, String> {
    let resolved = match layer {
        Some(layer) => match layer {
            Origin::Project { .. } | Origin::Workspace => {
                if !is_recipe_id(id) {
                    return Err(recipe_id_refusal(roots, id));
                }
                let dir = roots
                    .layer_dir(LibraryKind::Recipe, layer)
                    .ok_or_else(|| format!("No {layer} layer to delete recipe `{id}` from"))?;
                match recipe_file_in(&dir, id)? {
                    Some(path) => (layer.clone(), path),
                    None => return Ok(None),
                }
            }
            Origin::Pack { .. } => match resolve_recipe_in(roots, layer, id) {
                Ok(resolved) => (resolved.origin, resolved.item.file_path),
                Err(ResolveError::Invalid {
                    path,
                    origin: Some(origin),
                    ..
                }) => (origin, path),
                Err(error) if error.is_not_found() => return Ok(None),
                Err(error) => return Err(error.to_string()),
            },
        },
        None => match resolve_recipe(roots, id) {
            Ok(resolved) => (resolved.origin, resolved.item.file_path),
            Err(ResolveError::Invalid {
                path,
                origin: Some(origin),
                ..
            }) => (origin, path),
            Err(error) if error.is_not_found() => return Ok(None),
            Err(error) => return Err(error.to_string()),
        },
    };
    let (origin, path) = resolved;
    let canonical = id_from_path(&path).unwrap_or_else(|| id.to_string());
    library::remove_definition(roots, LibraryKind::Recipe, &canonical, &origin, &path).map(Some)
}

pub(crate) fn reserved_system_worker(id: &str) -> Option<SystemWorker> {
    match id.to_ascii_lowercase().as_str() {
        "inference-generate" => Some(SystemWorker::InferenceProfiler),
        _ => None,
    }
}

fn is_core_setup_recipe(id: &str) -> bool {
    id.eq_ignore_ascii_case("setup")
}

pub(crate) fn reserved_system_recipe(id: &str) -> bool {
    reserved_system_worker(id).is_some()
}

fn load_recipe_file(path: &Path, origin: Origin) -> ConfigResult<FileRecipe> {
    let id = match id_from_path(path) {
        Some(id) => id,
        None => {
            return ConfigResult::Err {
                path: path.to_path_buf(),
                error: "Could not determine recipe ID from filename".to_string(),
            }
        }
    };
    if !is_recipe_id(&id) {
        return ConfigResult::Err {
            path: path.to_path_buf(),
            error: format!(
                "the recipe file name `{id}` is not a recipe id: {RECIPE_ID_SHAPE}. Rename the file."
            ),
        };
    }

    let content = match std::fs::read_to_string(path) {
        Ok(c) => c,
        Err(e) => {
            return ConfigResult::Err {
                path: path.to_path_buf(),
                error: format!("Failed to read file: {}", e),
            }
        }
    };

    let load = || {
        let mut recipe =
            compile_recipe_definition(RecipeDefinition::parse(&content)?, &id, origin)?;
        recipe.file_path = path.to_owned();
        Ok(recipe)
    };
    match load() {
        Ok(recipe) => ConfigResult::Ok(recipe),
        Err(error) => ConfigResult::Err {
            path: path.to_owned(),
            error,
        },
    }
}

pub fn compile_recipe_definition(
    definition: RecipeDefinition,
    id: &str,
    origin: Origin,
) -> Result<FileRecipe, String> {
    if !is_recipe_id(id) {
        return Err(format!("Invalid recipe id '{id}': {RECIPE_ID_SHAPE}"));
    }
    if is_core_setup_recipe(id) && origin.pack_id() != Some("core") {
        return Err("Only the core pack may define the setup recipe".into());
    }
    let (mut recipe, mut bundles, preset) = match definition {
        RecipeDefinition::Dag(file) => {
            let validation = file.validate();
            if !validation.valid {
                return Err(format!("Invalid recipe: {}", validation.errors.join(", ")));
            }
            let bundles = file.bundles.clone();
            (file.into_recipe(None, None), bundles, None)
        }
        RecipeDefinition::Preset(preset) => {
            if origin.pack_id() != Some("core") && (preset.system || reserved_system_recipe(id)) {
                return Err(format!(
                    "Only the core pack may define system recipe '{id}'"
                ));
            }
            let settings = ExecutionSettings::default().resolve(&preset.execution)?;
            let worker = preset.system.then(|| reserved_system_worker(id)).flatten();
            let mut recipe = preset.compile_projection(&settings, worker)?;
            recipe.execution = Some(preset.execution.clone());
            (recipe, preset.bundles.clone(), Some(preset))
        }
    };
    if origin.pack_id() != Some("core") && (recipe.is_system || reserved_system_recipe(id)) {
        return Err(format!(
            "Only the core pack may define system recipe '{id}'"
        ));
    }
    super::contextual_packages::normalize_bundles(&mut bundles)?;
    recipe.is_system |= reserved_system_recipe(id);
    recipe.id = id.to_owned();
    Ok(FileRecipe {
        recipe,
        preset,
        bundles,
        origin,
        file_path: PathBuf::new(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[allow(unused_imports)]
    use cairn_config::library::{LibraryRoots, Origin};
    use tempfile::tempdir;

    fn minimal_recipe(id: &str, name: &str) -> Recipe {
        use crate::models::{NodePosition, RecipeNode, RecipeNodeType, RecipeTrigger};
        Recipe {
            execution: None,
            branch_targets: cairn_db::models::default_branch_targets(),
            id: id.to_string(),
            name: name.to_string(),
            description: None,
            trigger: RecipeTrigger::Manual,
            workspace_id: Some("default".to_string()),
            project_id: None,
            is_system: false,
            version: 1,
            parent_recipe_id: None,
            child_recipe_id: None,
            nodes: vec![RecipeNode {
                id: "t1".to_string(),
                node_type: RecipeNodeType::Trigger,
                name: "Trigger".to_string(),
                position: NodePosition { x: 0.0, y: 0.0 },
                parent_id: None,
                trigger_config: None,
                agent_config: None,
                action_config: None,
                checkpoint_config: None,
                artifact_config: None,
                condition_config: None,
                decision_config: None,
                context_config: None,
            }],
            edges: vec![],
            created_at: 0,
            updated_at: 0,
        }
    }

    #[test]
    fn test_load_recipe_roundtrip() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("test-recipe.yaml");

        let content = r#"cairnVersion: 1
name: Test Recipe
description: A test recipe
trigger: issue
context: issue

nodes:
  - id: trigger-1
    type: trigger
    name: Trigger
    position: 0@0

edges: []
"#;

        std::fs::write(&path, content).unwrap();

        let result = load_recipe_file(&path, Origin::Workspace);
        match result {
            ConfigResult::Ok(file_recipe) => {
                assert_eq!(
                    file_recipe.recipe.description,
                    Some("A test recipe".to_string())
                );
                assert_eq!(file_recipe.recipe.nodes.len(), 1);
            }
            ConfigResult::Err { error, .. } => panic!("Failed to load: {}", error),
        }
    }

    #[test]
    fn save_recipe_uses_id_for_filename() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path();

        let recipe = minimal_recipe("custom-id", "My Fancy Recipe Name");
        let file_recipe = FileRecipe {
            recipe,
            preset: None,
            bundles: Vec::new(),
            origin: Origin::Workspace,
            file_path: PathBuf::new(),
        };

        let saved_path =
            save_recipe(&LibraryRoots::workspace(config_dir), &file_recipe, None).unwrap();

        assert_eq!(
            saved_path.file_name().unwrap().to_str().unwrap(),
            "custom-id.yaml"
        );

        let loaded = get_recipe(&LibraryRoots::workspace(config_dir), "custom-id")
            .unwrap()
            .expect("should find recipe by id");
        assert_eq!(loaded.recipe.name, "My Fancy Recipe Name");
    }

    #[test]
    fn save_recipe_respects_existing_file_path() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path();
        let explicit_path = config_dir.join("recipes").join("explicit-name.yaml");

        let recipe = minimal_recipe("some-id", "Some Recipe");
        let file_recipe = FileRecipe {
            recipe,
            preset: None,
            bundles: Vec::new(),
            origin: Origin::Workspace,
            file_path: explicit_path.clone(),
        };

        let saved_path =
            save_recipe(&LibraryRoots::workspace(config_dir), &file_recipe, None).unwrap();
        assert_eq!(saved_path, explicit_path);
    }

    #[test]
    fn get_recipe_project_shadows_workspace() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("config");
        let project_dir = temp.path().join("project");

        let ws_recipe = minimal_recipe("shared", "Workspace Version");
        let ws_file = FileRecipe {
            recipe: ws_recipe,
            preset: None,
            bundles: Vec::new(),
            origin: Origin::Workspace,
            file_path: PathBuf::new(),
        };
        save_recipe(&LibraryRoots::workspace(&config_dir), &ws_file, None).unwrap();

        let mut proj_recipe = minimal_recipe("shared", "Project Version");
        proj_recipe.workspace_id = None;
        proj_recipe.project_id = Some("p1".to_string());
        let proj_file = FileRecipe {
            recipe: proj_recipe,
            preset: None,
            bundles: Vec::new(),
            origin: Origin::Project { key: "demo".into() },
            file_path: PathBuf::new(),
        };
        save_recipe(
            &crate::config::trusted_roots(&config_dir, &project_dir),
            &proj_file,
            None,
        )
        .unwrap();

        let loaded = get_recipe(
            &crate::config::trusted_roots(&config_dir, &project_dir),
            "shared",
        )
        .unwrap()
        .expect("should find recipe");
        assert_eq!(loaded.recipe.name, "Project Version");
        assert!(loaded.is_project_scoped());

        let loaded_ws = get_recipe(&LibraryRoots::workspace(&config_dir), "shared")
            .unwrap()
            .expect("should find workspace recipe");
        assert_eq!(loaded_ws.recipe.name, "Workspace Version");
        assert!(!loaded_ws.is_project_scoped());

        use cairn_config::library::test_support;
        test_support::install_pack_lock(&config_dir, "core", &[]);
        test_support::write_item(
            &test_support::pack_root(&config_dir, "core"),
            LibraryKind::Recipe,
            "build",
            "cairnVersion: 1\nname: Core build\nexecution: {deliver: pr}",
        );
        test_support::write_item(
            &project_dir.join(".cairn"),
            LibraryKind::Recipe,
            "build",
            "cairnVersion: 1\nname: Project build\nexecution: {deliver: report}",
        );
        let roots = crate::config::trusted_roots(&config_dir, &project_dir);
        let project = get_recipe(&roots, "build").unwrap().unwrap();
        assert!(project.preset.is_some());
        assert_eq!(project.recipe.name, "Project build");
        assert!(project.is_project_scoped());
        assert_eq!(
            get_recipe(&roots, "cairn://packs/core/recipes/build")
                .unwrap()
                .unwrap()
                .recipe
                .name,
            "Core build"
        );
    }

    #[test]
    fn noncanonical_recipe_ids_are_refused_for_every_operation() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("config");
        save_recipe(
            &LibraryRoots::workspace(&config_dir),
            &FileRecipe {
                recipe: minimal_recipe("deploy", "Deploy"),
                preset: None,
                bundles: Vec::new(),
                origin: Origin::Workspace,
                file_path: PathBuf::new(),
            },
            None,
        )
        .unwrap();
        let absolute = config_dir.join("recipes/deploy").display().to_string();
        for spelling in [
            "./deploy",
            "deploy.yaml",
            "deploy.yml",
            ".deploy",
            "../recipes/deploy",
            "recipes\\deploy",
            " deploy",
            absolute.as_str(),
        ] {
            get_recipe(&LibraryRoots::workspace(&config_dir), spelling).unwrap_err();
            assert!(delete_recipe(&LibraryRoots::workspace(&config_dir), spelling, None).is_err());
        }
        get_recipe(&LibraryRoots::workspace(&config_dir), "../nowhere").unwrap_err();
        assert!(get_recipe(&LibraryRoots::workspace(&config_dir), "").is_err());

        let escaping = FileRecipe {
            recipe: minimal_recipe("../escaped", "Escaped"),
            preset: None,
            bundles: Vec::new(),
            origin: Origin::Workspace,
            file_path: PathBuf::new(),
        };
        assert!(save_recipe(&LibraryRoots::workspace(&config_dir), &escaping, None).is_err());
        assert!(!config_dir.join("escaped.yaml").exists());
        assert!(config_dir.join("recipes/deploy.yaml").exists());
    }

    #[test]
    fn a_case_variant_resolves_to_the_files_own_id() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("config");
        let save = |id: &str| {
            save_recipe(
                &LibraryRoots::workspace(&config_dir),
                &FileRecipe {
                    recipe: minimal_recipe(id, id),
                    preset: None,
                    bundles: Vec::new(),
                    origin: Origin::Workspace,
                    file_path: PathBuf::new(),
                },
                None,
            )
            .unwrap()
        };
        save("PlanCoord");
        let loaded = get_recipe(&LibraryRoots::workspace(&config_dir), "plancoord")
            .unwrap()
            .expect("a case variant resolves");
        assert_eq!(loaded.recipe.id, "PlanCoord");
        assert_eq!(
            get_recipe(&LibraryRoots::workspace(&config_dir), "PlanCoord")
                .unwrap()
                .unwrap()
                .recipe
                .id,
            "PlanCoord"
        );
        delete_recipe(&LibraryRoots::workspace(&config_dir), "PLANCOORD", None).unwrap();
        assert!(
            get_recipe(&LibraryRoots::workspace(&config_dir), "PlanCoord")
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_recipe_file_with_a_noncanonical_name_lists_as_an_error() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("v1.2.yaml");
        std::fs::write(
            &path,
            "cairnVersion: 1\nname: Dotted\ntrigger: manual\nnodes: []\nedges: []\n",
        )
        .unwrap();
        match load_recipe_file(&path, Origin::Workspace) {
            ConfigResult::Err { .. } => {}
            ConfigResult::Ok(_) => panic!("a dotted file name is not a recipe id"),
        }
    }

    #[test]
    fn load_recipe_enforces_the_system_origin() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("system-recipe.yaml");
        let content = r#"cairnVersion: 1
name: System Recipe
trigger: manual
system: true
nodes:
  - id: trigger-1
    type: trigger
    name: Trigger
    position: 0@0
edges: []
"#;
        std::fs::write(&path, content).unwrap();
        assert!(matches!(
            load_recipe_file(&path, Origin::Workspace),
            ConfigResult::Err { .. }
        ));
        let reserved = temp.path().join("Inference-Generate.yaml");
        std::fs::write(&reserved, content.replace("system: true\n", "")).unwrap();
        for origin in [
            Origin::Project { key: "test".into() },
            Origin::Workspace,
            Origin::Pack {
                id: "third-party".into(),
            },
        ] {
            assert!(matches!(
                load_recipe_file(&reserved, origin),
                ConfigResult::Err { .. }
            ));
        }
        let ordinary = temp.path().join("queue-fix.yaml");
        std::fs::write(&ordinary, content.replace("system: true\n", "")).unwrap();
        match load_recipe_file(&ordinary, Origin::Workspace) {
            ConfigResult::Ok(fr) => assert!(!fr.recipe.is_system),
            ConfigResult::Err { error, .. } => panic!("{error}"),
        }
        match load_recipe_file(&path, Origin::Pack { id: "core".into() }) {
            ConfigResult::Ok(fr) => assert!(fr.recipe.is_system),
            ConfigResult::Err { error, .. } => panic!("Failed to load: {}", error),
        }
    }
}
