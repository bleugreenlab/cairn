use cairn_common::identity::PrincipalRef;
use cairn_config::library::{LibraryRoots, Origin};
use std::path::{Path, PathBuf};

use crate::config::{recipes as config_recipes, ConfigResult};
use crate::models::{
    default_branch_targets, slugify, CreateRecipe, ExecutionPresetFile, Recipe, RecipeDefinition,
    RecipeFile, RecipeFileValidation, RecipeTrigger, RecipeVersionInfo, UpdateRecipe,
    CURRENT_CAIRN_VERSION,
};

use super::config_resource::{self, merge_optional, ConfigResource};
use super::config_store_write::ProjectWrite;
use super::Orchestrator;

fn file_recipe_to_model(
    file_recipe: config_recipes::FileRecipe,
    workspace_id: Option<String>,
    project_id: Option<String>,
    _now: i64,
) -> Recipe {
    let mut recipe = file_recipe.recipe;
    recipe.workspace_id = workspace_id;
    recipe.project_id = project_id;
    recipe
}

fn prepare_preset(file: &mut config_recipes::FileRecipe) -> Result<(), String> {
    let recipe = &file.recipe;
    let Some(execution) = recipe.execution.clone() else {
        return Ok(());
    };
    if recipe.trigger != RecipeTrigger::Manual {
        return Err("Declarative execution presets require a manual trigger".into());
    }
    let preset = ExecutionPresetFile {
        cairn_version: CURRENT_CAIRN_VERSION,
        name: recipe.name.clone(),
        description: recipe.description.clone(),
        bundles: file.bundles.clone(),
        system: recipe.is_system,
        branch_targets: recipe.branch_targets.clone(),
        execution,
    };
    let compiled = config_recipes::compile_recipe_definition(
        RecipeDefinition::Preset(preset),
        &recipe.id,
        file.origin.clone(),
    )?;
    if file.preset.is_some() {
        let graph = |recipe: &Recipe| {
            serde_json::to_value((&recipe.nodes, &recipe.edges)).map_err(|err| err.to_string())
        };
        if graph(recipe)? != graph(&compiled.recipe)? {
            return Err(
                "The graph of a declarative preset is read-only. Update its execution settings instead."
                    .into(),
            );
        }
    }
    file.recipe.nodes = compiled.recipe.nodes;
    file.recipe.edges = compiled.recipe.edges;
    file.preset = compiled.preset;
    Ok(())
}

pub(crate) struct RecipeResource;

impl ConfigResource for RecipeResource {
    type Config = Recipe;
    type File = config_recipes::FileRecipe;
    type CreateInput = CreateRecipe;

    fn prepare_before_save(
        orch: &Orchestrator,
        file: &mut Self::File,
        project_id: Option<&str>,
    ) -> Result<(), String> {
        prepare_preset(file)?;
        let recipe_file: crate::models::RecipeFile = file.recipe.clone().into();
        let mut errors = recipe_file.decision_errors();
        errors.extend(recipe_file.publication_errors());
        if !errors.is_empty() {
            return Err(format!("Invalid recipe: {}", errors.join(", ")));
        }
        orch.refuse_unanswerable_decisions(&file.recipe.nodes, project_id)
    }
    type UpdateInput = UpdateRecipe;

    const ENTITY_TYPE: &'static str = "recipe";
    const TABLE: &'static str = "recipes";
    const SUBDIR: &'static str = "recipes";
    const LIBRARY_KIND: cairn_config::library::LibraryKind =
        cairn_config::library::LibraryKind::Recipe;
    const GET_SEARCHES_ALL_PROJECTS: bool = false;
    const UPDATE_SEARCHES_ALL_PROJECTS: bool = false;

    fn list_files(roots: &LibraryRoots) -> Result<Vec<ConfigResult<Self::File>>, String> {
        config_recipes::list_recipes(roots)
    }

    fn get_file(roots: &LibraryRoots, id: &str) -> Result<Option<Self::File>, String> {
        config_recipes::get_recipe(roots, id)
    }

    fn save_file(
        roots: &LibraryRoots,
        file: &Self::File,
        layer: Option<&Origin>,
    ) -> Result<PathBuf, String> {
        config_recipes::save_recipe(roots, file, layer)
    }

    fn delete_file(roots: &LibraryRoots, id: &str) -> Result<Option<PathBuf>, String> {
        config_recipes::delete_recipe(roots, id, None)
    }

    fn file_origin(file: &Self::File) -> Origin {
        file.origin.clone()
    }

    fn file_is_project_scoped(file: &Self::File) -> bool {
        file.is_project_scoped()
    }

    fn file_bundles(file: &Self::File) -> &[String] {
        &file.bundles
    }

    fn package_kind() -> crate::config::contextual_packages::ContextualPackageKind {
        crate::config::contextual_packages::ContextualPackageKind::Recipe
    }

    fn to_config(
        file: Self::File,
        workspace_id: Option<String>,
        project_id: Option<String>,
        now: i64,
    ) -> Self::Config {
        file_recipe_to_model(file, workspace_id, project_id, now)
    }

    fn config_name(cfg: &Self::Config) -> &str {
        &cfg.name
    }

    fn config_id(cfg: &Self::Config) -> String {
        cfg.id.clone()
    }

    fn create_id(input: &Self::CreateInput) -> String {
        slugify(&input.name)
    }

    fn create_input_scopes(input: &Self::CreateInput) -> (Option<String>, Option<String>) {
        (input.workspace_id.clone(), input.project_id.clone())
    }

    fn build_create_file(
        input: Self::CreateInput,
        id: String,
        origin: Origin,
        now: i64,
    ) -> Self::File {
        let recipe = Recipe {
            branch_targets: input.branch_targets.unwrap_or_else(default_branch_targets),
            execution: input.execution,
            id,
            name: input.name,
            description: input.description,
            trigger: input.trigger.unwrap_or_default(),
            workspace_id: input.workspace_id,
            project_id: input.project_id,
            is_system: input.is_system.unwrap_or(false),
            version: 1,
            parent_recipe_id: None,
            child_recipe_id: None,
            nodes: input.nodes.unwrap_or_default(),
            edges: input.edges.unwrap_or_default(),
            created_at: now,
            updated_at: now,
        };
        config_recipes::FileRecipe {
            recipe,
            preset: None,
            bundles: Vec::new(),
            origin,
            file_path: PathBuf::new(),
        }
    }

    fn update_scope(
        _existing: &Self::File,
        input: &Self::UpdateInput,
        target_project_id: Option<&str>,
    ) -> (bool, Option<String>) {
        let project_id = input.project_id.as_ref().and_then(Clone::clone);
        let scope_is_changing = project_id != target_project_id.map(|s| s.to_string());
        if scope_is_changing {
            (project_id.is_some(), project_id)
        } else {
            (target_project_id.is_some(), project_id)
        }
    }

    fn build_update_file(
        existing: &Self::File,
        input: Self::UpdateInput,
        _id: &str,
        new_origin: Origin,
        scope_changing: bool,
        now: i64,
    ) -> Self::File {
        let mut recipe = existing.recipe.clone();
        if let Some(name) = input.name {
            recipe.name = name;
        }
        recipe.description = merge_optional(&recipe.description, &input.description);
        if let Some(trigger) = input.trigger {
            recipe.trigger = trigger;
        }
        if let Some(is_system) = input.is_system {
            recipe.is_system = is_system;
        }
        let preset = if let Some(execution) = input.execution {
            recipe.execution = Some(execution);
            None
        } else {
            existing.preset.clone()
        };
        if let Some(branch_targets) = input.branch_targets {
            recipe.branch_targets = branch_targets;
        }
        if let Some(nodes) = input.nodes {
            recipe.nodes = nodes;
        }
        if let Some(edges) = input.edges {
            recipe.edges = edges;
        }
        recipe.workspace_id = if new_origin.is_project() {
            None
        } else {
            Some("default".to_string())
        };
        recipe.project_id = input.project_id.and_then(|p| p);
        recipe.updated_at = now;

        config_recipes::FileRecipe {
            recipe,
            preset,
            bundles: existing.bundles.clone(),
            origin: new_origin,
            file_path: if scope_changing {
                PathBuf::new()
            } else {
                existing.file_path.clone()
            },
        }
    }

    fn cleanup_after_scope_change(existing: &Self::File, _dest_path: &Path) {
        if let Err(e) = std::fs::remove_file(&existing.file_path) {
            log::warn!(
                "Failed to delete old recipe file {:?}: {}",
                existing.file_path,
                e
            );
        }
    }

    fn target_exists(layer_root: &Path, id: &str) -> bool {
        let dir = layer_root.join(Self::SUBDIR);
        ["yaml", "yml"]
            .into_iter()
            .any(|ext| dir.join(format!("{}.{}", id, ext)).exists())
    }

    fn build_scoped_copy(
        source: &Self::File,
        id: &str,
        origin: Origin,
        workspace_id: Option<String>,
        project_id: Option<String>,
        now: i64,
    ) -> Self::File {
        let mut recipe = source.recipe.clone();
        recipe.id = id.to_string();
        recipe.workspace_id = workspace_id;
        recipe.project_id = project_id;
        recipe.created_at = now;
        recipe.updated_at = now;

        config_recipes::FileRecipe {
            recipe,
            preset: source.preset.clone(),
            bundles: source.bundles.clone(),
            origin,
            file_path: PathBuf::new(),
        }
    }

    fn primary_path(file: &Self::File) -> PathBuf {
        file.file_path.clone()
    }

    fn post_save_copy(_source: &Self::File, _dest_path: &Path) -> Result<(), String> {
        Ok(())
    }
}

struct RecipeChangeEvent<'a> {
    event_id: &'a str,
    config_action: &'a str,
    db_action: &'a str,
}

impl Orchestrator {
    fn save_recipe_change(
        &self,
        config_root: &Path,
        recipe: Recipe,
        project: Option<ProjectWrite>,
        event: RecipeChangeEvent<'_>,
    ) -> Result<Recipe, String> {
        crate::config::ensure_project_config_write_allowed(
            project.as_ref().and_then(ProjectWrite::reviewed_checkout),
        )?;
        let workspace_roots = LibraryRoots::workspace(config_root);
        let roots = project
            .as_ref()
            .map_or(&workspace_roots, ProjectWrite::roots);
        let mut file_recipe = config_recipes::FileRecipe {
            recipe,
            preset: None,
            bundles: Vec::new(),
            origin: config_resource::scope_origin(roots),
            file_path: PathBuf::new(),
        };
        prepare_preset(&mut file_recipe)?;
        let saved_path = config_recipes::save_recipe(roots, &file_recipe, None)?;
        let recipe = file_recipe.recipe;
        let action = if event.config_action == "created" {
            "create"
        } else {
            "update"
        };
        let message = format!("cairn: {action} recipe {}", event.event_id);
        match project {
            Some(ProjectWrite::Store(staging)) => {
                config_resource::check_staged::<RecipeResource>(&staging, &recipe.id)?;
                staging.commit(self, &message)?;
            }
            Some(ProjectWrite::Operator { .. }) => {}
            _ => crate::config::commit_and_maybe_push(
                std::slice::from_ref(&saved_path),
                &message,
                Some(config_root),
            ),
        }

        config_resource::emit_config_change::<RecipeResource>(
            self,
            event.config_action,
            event.event_id,
        );
        config_resource::emit_db_change::<RecipeResource>(self, event.db_action);

        Ok(recipe)
    }

    pub fn list_recipes(
        &self,
        workspace_id: Option<&str>,
        project_id: Option<&str>,
    ) -> Result<Vec<Recipe>, String> {
        config_resource::list_configs::<RecipeResource>(self, workspace_id, project_id)
    }

    pub fn get_recipe(
        &self,
        recipe_id: &str,
        project_id: Option<&str>,
    ) -> Result<Option<Recipe>, String> {
        config_resource::get_config::<RecipeResource>(self, recipe_id, project_id)
    }

    pub fn create_recipe(
        &self,
        input: CreateRecipe,
        principal: Option<&PrincipalRef>,
    ) -> Result<Recipe, String> {
        config_resource::create_config::<RecipeResource>(self, input, principal)
    }

    pub fn update_recipe(
        &self,
        recipe_id: &str,
        input: UpdateRecipe,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<Recipe, String> {
        self.update_recipe_in_layer(recipe_id, input, project_id, workspace_id, None, principal)
    }

    pub fn update_recipe_in_layer(
        &self,
        recipe_id: &str,
        input: UpdateRecipe,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        target_layer: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<Recipe, String> {
        config_resource::update_config::<RecipeResource>(
            self,
            recipe_id,
            input,
            project_id,
            workspace_id,
            target_layer,
            principal,
        )
    }

    pub fn delete_recipe(
        &self,
        recipe_id: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<(), String> {
        config_resource::delete_config::<RecipeResource>(
            self,
            recipe_id,
            project_id,
            workspace_id,
            principal,
        )
    }

    pub(crate) fn list_recipes_for_context(&self, project_id: &str) -> Result<Vec<Recipe>, String> {
        config_resource::list_for_context::<RecipeResource>(self, project_id)
    }

    pub fn list_picker_recipes(&self, project_id: &str) -> Result<Vec<Recipe>, String> {
        Ok(self
            .list_recipes_for_context(project_id)?
            .into_iter()
            .filter(|r| !r.is_system)
            .collect())
    }

    pub fn copy_recipe_config(
        &self,
        source_id: &str,
        source_project_id: Option<&str>,
        target_id: &str,
        target_project_id: Option<&str>,
        target_workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<Recipe, String> {
        config_resource::copy_config::<RecipeResource>(
            self,
            source_id,
            source_project_id,
            target_id,
            target_project_id,
            target_workspace_id,
            principal,
        )
    }

    pub fn archive_recipe(
        &self,
        recipe_id: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<(), String> {
        self.delete_recipe(recipe_id, project_id, workspace_id, principal)
    }

    pub fn duplicate_recipe(
        &self,
        recipe_id: &str,
        new_name: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<Recipe, String> {
        let config_root: PathBuf = if project_id.is_some() {
            self.config_dir.clone()
        } else {
            match workspace_id {
                Some(ws) => self.workspace_write_root(ws)?,
                None => self.config_dir.clone(),
            }
        };
        let roots = match project_id {
            Some(pid) => self.library_roots(Some(pid))?,
            None => LibraryRoots::workspace(&config_root),
        };

        let existing = config_recipes::get_recipe(&roots, recipe_id)?
            .ok_or_else(|| format!("Recipe not found: {}", recipe_id))?;

        let new_id = slugify(new_name);
        let now = chrono::Utc::now().timestamp();

        let mut new_recipe = existing.recipe.clone();
        new_recipe.id = new_id.clone();
        new_recipe.name = new_name.to_string();
        new_recipe.version = 1;
        new_recipe.parent_recipe_id = None;
        new_recipe.child_recipe_id = None;
        new_recipe.created_at = now;
        new_recipe.updated_at = now;

        let target = match project_id {
            Some(pid) if existing.is_project_scoped() => Some(self.project_write(pid, principal)?),
            _ => None,
        };
        config_resource::refuse_existing_target::<RecipeResource>(
            target.as_ref(),
            &config_root,
            &new_id,
        )?;
        self.save_recipe_change(
            &config_root,
            new_recipe,
            target,
            RecipeChangeEvent {
                event_id: &new_id,
                config_action: "created",
                db_action: "insert",
            },
        )
    }

    pub fn get_recipe_versions(&self, recipe_id: &str) -> Vec<RecipeVersionInfo> {
        vec![RecipeVersionInfo {
            id: recipe_id.to_string(),
            version: 1,
            created_at: chrono::Utc::now().timestamp(),
            is_current: true,
        }]
    }

    pub fn export_recipe(
        &self,
        recipe_id: &str,
        format: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
    ) -> Result<String, String> {
        let roots = match (project_id, workspace_id) {
            (Some(pid), _) => self.library_roots(Some(pid))?,
            (None, Some(ws)) => LibraryRoots::workspace(self.workspace_write_root(ws)?),
            (None, None) => LibraryRoots::workspace(&self.config_dir),
        };
        let file_recipe = config_recipes::get_recipe(&roots, recipe_id)?
            .ok_or_else(|| format!("Recipe '{}' not found", recipe_id))?;

        let file: RecipeFile = file_recipe.recipe.into();
        match format.to_lowercase().as_str() {
            "yaml" => file.to_yaml(),
            "json" => file.to_json(),
            _ => Err(format!("Invalid format '{}'. Use 'yaml' or 'json'", format)),
        }
    }

    pub fn import_recipe(
        &self,
        content: &str,
        format: &str,
        workspace_id: Option<String>,
        project_id: Option<String>,
        principal: Option<&PrincipalRef>,
    ) -> Result<Recipe, String> {
        let recipe_file: RecipeFile = match format.to_lowercase().as_str() {
            "yaml" | "yml" => RecipeFile::from_yaml(content)?,
            "json" => RecipeFile::from_json(content)?,
            _ => return Err(format!("Unsupported format: {}", format)),
        };

        let validation = self.validate_with_decisions(&recipe_file, project_id.as_deref());
        if !validation.valid {
            return Err(format!("Invalid recipe: {}", validation.errors.join(", ")));
        }

        let config_root: PathBuf = if project_id.is_some() {
            self.config_dir.clone()
        } else {
            match workspace_id.as_deref() {
                Some(ws) => self.workspace_write_root(ws)?,
                None => self.config_dir.clone(),
            }
        };

        let project = project_id
            .as_deref()
            .map(|pid| self.project_write(pid, principal))
            .transpose()?;
        let mut recipe = recipe_file.into_recipe(workspace_id.clone(), project_id.clone());
        let id = slugify(&recipe.name);
        config_resource::refuse_existing_target::<RecipeResource>(
            project.as_ref(),
            &config_root,
            &id,
        )?;
        recipe.id = id.clone();

        self.save_recipe_change(
            &config_root,
            recipe,
            project,
            RecipeChangeEvent {
                event_id: &id,
                config_action: "created",
                db_action: "insert",
            },
        )
    }

    pub fn validate_recipe_file(
        &self,
        content: &str,
        format: &str,
    ) -> Result<RecipeFileValidation, String> {
        let file: RecipeFile = match format.to_lowercase().as_str() {
            "yaml" => RecipeFile::from_yaml(content)?,
            "json" => RecipeFile::from_json(content)?,
            "auto" => RecipeFile::parse(content)?,
            _ => {
                return Err(format!(
                    "Invalid format '{}'. Use 'yaml', 'json', or 'auto'",
                    format
                ))
            }
        };
        Ok(self.validate_with_decisions(&file, None))
    }

    fn validate_with_decisions(
        &self,
        file: &RecipeFile,
        project_id: Option<&str>,
    ) -> RecipeFileValidation {
        let mut validation = file.validate();
        let nodes = file.clone().into_recipe(None, None).nodes;
        let problems = self.decision_problems(&nodes, project_id);
        if !problems.is_empty() {
            validation.valid = false;
            validation.errors.extend(problems);
        }
        validation
    }
}

#[cfg(test)]
mod tests {
    use super::RecipeResource;
    use crate::models::{Recipe, RecipeTrigger, UpdateRecipe};
    use crate::orchestrator::config_resource::ConfigResource;
    #[allow(unused_imports)]
    use cairn_config::library::{LibraryRoots, Origin};
    use std::path::PathBuf;

    fn existing_recipe(is_system: bool) -> crate::config::recipes::FileRecipe {
        crate::config::recipes::FileRecipe {
            recipe: Recipe {
                execution: None,
                branch_targets: cairn_db::models::default_branch_targets(),
                id: "recipe".to_string(),
                name: "Recipe".to_string(),
                description: None,
                trigger: RecipeTrigger::Manual,
                workspace_id: Some("default".to_string()),
                project_id: None,
                is_system,
                version: 1,
                parent_recipe_id: None,
                child_recipe_id: None,
                nodes: Vec::new(),
                edges: Vec::new(),
                created_at: 1,
                updated_at: 1,
            },
            preset: None,
            bundles: Vec::new(),
            origin: Origin::Workspace,
            file_path: PathBuf::from("recipe.yaml"),
        }
    }

    fn update_input(is_system: Option<bool>) -> UpdateRecipe {
        UpdateRecipe {
            name: None,
            description: None,
            trigger: None,
            workspace_id: None,
            project_id: None,
            is_system,
            nodes: None,
            edges: None,
            execution: None,
            branch_targets: None,
        }
    }

    #[test]
    fn recipe_update_can_clear_system_flag() {
        let updated = RecipeResource::build_update_file(
            &existing_recipe(true),
            update_input(Some(false)),
            "recipe",
            Origin::Workspace,
            false,
            2,
        );

        assert!(!updated.recipe.is_system);
    }

    #[test]
    fn recipe_update_preserves_system_flag_when_unspecified() {
        let updated = RecipeResource::build_update_file(
            &existing_recipe(true),
            update_input(None),
            "recipe",
            Origin::Workspace,
            false,
            2,
        );

        assert!(updated.recipe.is_system);
    }

    const LEGACY_AI_CONDITION: &str = r#"cairnVersion: 1
name: Legacy Condition
trigger: manual
nodes:
  - id: trigger-1
    type: trigger
    name: Trigger
    position: 0@0
    config:
      triggerType: manual
  - id: db
    type: condition
    name: Touches the DB?
    position: 200@0
    config:
      conditionType: ai
      question: Does the issue touch the database?
      ports: [yes, no]
edges:
  - from: trigger-1@control-out
    to: db@control-in
    type: control
"#;

    #[tokio::test(flavor = "multi_thread")]
    async fn a_decision_recipe_is_refused_until_something_can_answer_it() {
        use crate::credentials::{CustomModelPolicy, CustomProtocol, CustomSampling, ProviderAuth};

        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;

        let validation = orch
            .validate_recipe_file(LEGACY_AI_CONDITION, "yaml")
            .unwrap();
        assert!(!validation.valid);
        let [problem] = validation.errors.as_slice() else {
            panic!("one problem, the decision: {:?}", validation.errors);
        };
        assert!(
            problem.starts_with(
                "Decision node 'Touches the DB?' can't be answered: No decision-capable model is configured"
            ),
            "{problem}"
        );
        orch.import_recipe(LEGACY_AI_CONDITION, "yaml", None, None, None)
            .unwrap_err();
        let nodes = crate::models::RecipeFile::from_yaml(LEGACY_AI_CONDITION)
            .unwrap()
            .into_recipe(None, None)
            .nodes;
        assert!(orch.refuse_unanswerable_decisions(&nodes, None).is_err());

        let jev = orch
            .add_custom_provider(
                "TypeSafe".into(),
                ProviderAuth::custom_endpoint(
                    "https://ai-gateway.vercel.sh/v1",
                    CustomProtocol::Decisions,
                    Some("gateway-key"),
                    &[],
                    CustomModelPolicy::Explicit {
                        ids: vec!["typesafe-ai/jev".into()],
                    },
                    CustomSampling::default(),
                    1,
                )
                .unwrap(),
                None,
            )
            .unwrap();
        orch.refresh_provider_model_catalog_blocking(&cairn_models::types::catalog::custom_key(
            &jev.id,
        ));

        let validation = orch
            .validate_recipe_file(LEGACY_AI_CONDITION, "yaml")
            .unwrap();
        assert!(validation.valid, "{:?}", validation.errors);
        assert!(orch.refuse_unanswerable_decisions(&nodes, None).is_ok());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_new_recipe_never_overwrites_the_recipe_its_name_folds_to() {
        let orch = crate::orchestrator::models::testing::bare_orchestrator().await;
        let create = |name: &str| {
            orch.create_recipe(
                crate::models::CreateRecipe {
                    name: name.into(),
                    description: None,
                    trigger: None,
                    workspace_id: Some("default".into()),
                    project_id: None,
                    is_system: None,
                    nodes: None,
                    edges: None,
                    execution: None,
                    branch_targets: None,
                },
                None,
            )
        };
        let import = |name: &str| {
            orch.import_recipe(
                &format!("cairnVersion: 1\nname: {name}\ntrigger: manual\nnodes:\n- id: trigger-1\n  type: trigger\n  name: Trigger\n  position: 0@0\n  config:\n    triggerType: manual\n    scope: issue\nedges: []\n"),
                "yaml",
                None,
                None,
                None,
            )
        };
        assert_eq!(import("Reviseur").unwrap().id, "reviseur");
        let path = orch.config_dir.join("recipes/reviseur.yaml");
        let before = std::fs::read_to_string(&path).unwrap();

        let refusals = [
            create("Réviseur").unwrap_err(),
            orch.duplicate_recipe("reviseur", "RE\u{301}VISEUR", None, None, None)
                .unwrap_err(),
            import("Réviseur").unwrap_err(),
        ];
        for refusal in refusals {
            assert!(
                refusal.contains("`reviseur` already exists in the workspace"),
                "{refusal}"
            );
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), before);
    }
}
