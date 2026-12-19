//! Orchestrator recipe operations.
//!
//! File-based recipe management: workspace-scoped (`~/.cairn/recipes/`) vs
//! project-scoped (`[project]/.cairn/recipes/`).

use cairn_common::identity::PrincipalRef;
use cairn_config::library::{LibraryRoots, Origin};
use std::path::{Path, PathBuf};

use crate::config::{recipes as config_recipes, ConfigResult};
use crate::models::{
    slugify, CreateRecipe, Recipe, RecipeFile, RecipeFileValidation, RecipeVersionInfo,
    UpdateRecipe,
};

use super::config_resource::{self, merge_optional, ConfigResource};
use super::config_store_write::ProjectWrite;
use super::Orchestrator;

/// Convert a file recipe to the API model.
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

pub(crate) struct RecipeResource;

impl ConfigResource for RecipeResource {
    type Config = Recipe;
    type File = config_recipes::FileRecipe;
    type CreateInput = CreateRecipe;

    /// A recipe whose decision nodes cannot be asked, or that nothing in its
    /// scope can answer, is refused here rather than written: the loader
    /// would drop a structurally invalid file, and a launch would refuse an
    /// unanswerable one.
    fn check_before_save(
        orch: &Orchestrator,
        file: &Self::File,
        project_id: Option<&str>,
    ) -> Result<(), String> {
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
            branch_targets: cairn_db::models::default_branch_targets(),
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
            preset: None,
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
    /// Save `recipe` into `project`'s library layer, or the workspace layer at
    /// `config_root` when there is no project.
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
        let file_recipe = config_recipes::FileRecipe {
            recipe: recipe.clone(),
            preset: None,
            bundles: Vec::new(),
            origin: config_resource::scope_origin(roots),
            file_path: PathBuf::new(),
        };
        let saved_path = config_recipes::save_recipe(roots, &file_recipe, None)?;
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
            // The operator's save commits its staged copy once this returns.
            Some(ProjectWrite::Operator { .. }) => {}
            // Mirror create/update/delete: offer the resolved workspace root as
            // the push target so a team-workspace duplicate/import pushes the
            // shared config repo, while personal-workspace and project writes
            // stay commit-only. commit_and_maybe_push pushes only if that repo
            // committed AND has a remote.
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

    /// List recipe configurations with optional scope filters.
    pub fn list_recipes(
        &self,
        workspace_id: Option<&str>,
        project_id: Option<&str>,
    ) -> Result<Vec<Recipe>, String> {
        config_resource::list_configs::<RecipeResource>(self, workspace_id, project_id)
    }

    /// Get a single recipe by ID.
    pub fn get_recipe(
        &self,
        recipe_id: &str,
        project_id: Option<&str>,
    ) -> Result<Option<Recipe>, String> {
        config_resource::get_config::<RecipeResource>(self, recipe_id, project_id)
    }

    /// Create a new recipe. `principal` authors the store commit when the
    /// target project keeps its config in Cairn's store.
    pub fn create_recipe(
        &self,
        input: CreateRecipe,
        principal: Option<&PrincipalRef>,
    ) -> Result<Recipe, String> {
        config_resource::create_config::<RecipeResource>(self, input, principal)
    }

    /// Update an existing recipe.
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

    /// Update a recipe, saving an edit to a pack's recipe as the user's own
    /// definition in `target_layer` (`workspace` or `project`).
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

    /// Delete a recipe.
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

    /// List recipes for a project context with workspace→project shadowing.
    ///
    /// Returns every recipe in scope, including system recipes — trigger
    /// evaluation depends on seeing them. The issue-create picker uses
    /// [`Self::list_picker_recipes`] instead, which drops system recipes.
    pub(crate) fn list_recipes_for_context(&self, project_id: &str) -> Result<Vec<Recipe>, String> {
        config_resource::list_for_context::<RecipeResource>(self, project_id)
    }

    /// Recipes offered in the issue-create picker: the project-context list
    /// minus system recipes (backend/machinery workflows a human never picks).
    pub fn list_picker_recipes(&self, project_id: &str) -> Result<Vec<Recipe>, String> {
        Ok(self
            .list_recipes_for_context(project_id)?
            .into_iter()
            .filter(|r| !r.is_system)
            .collect())
    }

    /// Copy a recipe from any scope into a target scope under a chosen id.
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

    /// Archive a recipe (in file-only mode, same as delete). `workspace_id`
    /// resolves the same fail-closed root as delete, so archiving a
    /// team-workspace recipe targets that team's clone, never the personal home.
    pub fn archive_recipe(
        &self,
        recipe_id: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<(), String> {
        self.delete_recipe(recipe_id, project_id, workspace_id, principal)
    }

    /// Duplicate a recipe with a new name. `workspace_id` resolves the read/write
    /// root fail-closed (personal `~/.cairn` for "default"/None, a team clone for
    /// a team-workspace id), so duplicating a team-workspace recipe reads the
    /// source from and writes the copy into that team's clone.
    pub fn duplicate_recipe(
        &self,
        recipe_id: &str,
        new_name: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<Recipe, String> {
        // Project-scoped duplicates keep `config_dir` as the base (the
        // project's roots drive the location); a workspace-scoped duplicate
        // resolves the team clone, fail-closed.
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

        // The copy lands in the layer the duplicate was asked for, never
        // inside a pack the source may have come from.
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

    /// Get recipe version history (stub — file-based recipes have no version history).
    pub fn get_recipe_versions(&self, recipe_id: &str) -> Vec<RecipeVersionInfo> {
        vec![RecipeVersionInfo {
            id: recipe_id.to_string(),
            version: 1,
            created_at: chrono::Utc::now().timestamp(),
            is_current: true,
        }]
    }

    /// Export a recipe to YAML or JSON. `workspace_id`/`project_id` resolve the
    /// same root the write paths use, so a team-workspace recipe exports from
    /// that team's clone rather than the personal `~/.cairn`.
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

    /// Import a recipe from YAML or JSON content.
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

        // The workspace root the import writes into, fail-closed: personal
        // `~/.cairn` for "default"/None, a team clone for a team-workspace id.
        // Project-scoped imports keep config_dir as the base (the project's
        // roots drive the location).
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

    /// Validate recipe file content without saving.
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

    /// A recipe file's structural validation plus one check only the
    /// workspace can make: that something can answer each decision node.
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

    /// A recipe as stored before decision nodes: its AI condition loads as a
    /// decision node, so it is checked like one.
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
