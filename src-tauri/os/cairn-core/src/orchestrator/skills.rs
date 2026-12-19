//! Orchestrator skill configuration operations.
//!
//! Mirrors the agent pattern for skills — workspace vs project scope resolution.

use cairn_common::identity::PrincipalRef;
use cairn_config::library::{LibraryRoots, Origin};
use std::path::{Path, PathBuf};

use crate::config::{skills as config_skills, ConfigResult};
use crate::models::{slugify, CreateSkillConfig, SkillConfig, UpdateSkillConfig};

use super::config_resource::{self, merge_optional, ConfigResource};
use super::config_store_write::ProjectWrite;
use super::Orchestrator;

/// Convert a file skill to the API model.
fn file_skill_to_config(
    skill: config_skills::FileSkill,
    workspace_id: Option<String>,
    project_id: Option<String>,
    now: i64,
) -> SkillConfig {
    let now = now as i32;
    SkillConfig {
        id: skill.id,
        name: skill.name,
        description: skill.description,
        prompt: skill.prompt,
        allowed_tools: skill.allowed_tools,
        workspace_id,
        project_id,
        created_at: now,
        updated_at: now,
    }
}

pub(crate) struct SkillResource;

impl ConfigResource for SkillResource {
    type Config = SkillConfig;
    type File = config_skills::FileSkill;
    type CreateInput = CreateSkillConfig;
    type UpdateInput = UpdateSkillConfig;

    const ENTITY_TYPE: &'static str = "skill";
    const TABLE: &'static str = "skill_configs";
    const SUBDIR: &'static str = "skills";
    const LIBRARY_KIND: cairn_config::library::LibraryKind =
        cairn_config::library::LibraryKind::Skill;

    fn list_files(roots: &LibraryRoots) -> Result<Vec<ConfigResult<Self::File>>, String> {
        config_skills::list_skills(roots)
    }

    fn get_file(roots: &LibraryRoots, id: &str) -> Result<Option<Self::File>, String> {
        config_skills::get_skill(roots, id)
    }

    fn save_file(
        roots: &LibraryRoots,
        file: &Self::File,
        layer: Option<&Origin>,
    ) -> Result<PathBuf, String> {
        config_skills::save_skill(roots, file, layer, None)
    }

    fn delete_file(roots: &LibraryRoots, id: &str) -> Result<Option<PathBuf>, String> {
        config_skills::delete_skill(roots, id, None)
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
        crate::config::contextual_packages::ContextualPackageKind::Skill
    }

    fn to_config(
        file: Self::File,
        workspace_id: Option<String>,
        project_id: Option<String>,
        now: i64,
    ) -> Self::Config {
        file_skill_to_config(file, workspace_id, project_id, now)
    }

    fn config_name(cfg: &Self::Config) -> &str {
        &cfg.name
    }

    fn config_id(cfg: &Self::Config) -> String {
        cfg.id.clone()
    }

    fn create_id(input: &Self::CreateInput) -> String {
        input.id.clone().unwrap_or_else(|| slugify(&input.name))
    }

    fn create_input_scopes(input: &Self::CreateInput) -> (Option<String>, Option<String>) {
        (input.workspace_id.clone(), input.project_id.clone())
    }

    fn build_create_file(
        input: Self::CreateInput,
        id: String,
        origin: Origin,
        _now: i64,
    ) -> Self::File {
        config_skills::FileSkill {
            id,
            name: input.name,
            parent: None,
            description: input.description,
            prompt: input.prompt,
            allowed_tools: input.allowed_tools,
            bundles: Vec::new(),
            origin,
            file_path: PathBuf::new(),
            dir_path: PathBuf::new(),
            meta: None,
            has_references: false,
            has_scripts: false,
            has_assets: false,
        }
    }

    fn update_scope(
        existing: &Self::File,
        input: &Self::UpdateInput,
        _target_project_id: Option<&str>,
    ) -> (bool, Option<String>) {
        let is_project_scoped = match (&input.workspace_id, &input.project_id) {
            (Some(Some(_)), _) => false,
            (_, Some(Some(_))) => true,
            _ => existing.is_project_scoped(),
        };
        let project_id = match &input.project_id {
            Some(Some(pid)) => Some(pid.clone()),
            _ => None,
        };
        (is_project_scoped, project_id)
    }

    fn build_update_file(
        existing: &Self::File,
        input: Self::UpdateInput,
        id: &str,
        new_origin: Origin,
        scope_changing: bool,
        _now: i64,
    ) -> Self::File {
        config_skills::FileSkill {
            id: id.to_string(),
            name: input.name.unwrap_or_else(|| existing.name.clone()),
            parent: existing.parent.clone(),
            description: input
                .description
                .unwrap_or_else(|| existing.description.clone()),
            prompt: input.prompt.unwrap_or_else(|| existing.prompt.clone()),
            allowed_tools: merge_optional(&existing.allowed_tools, &input.allowed_tools),
            bundles: existing.bundles.clone(),
            origin: new_origin,
            file_path: if scope_changing {
                PathBuf::new()
            } else {
                existing.file_path.clone()
            },
            dir_path: if scope_changing {
                PathBuf::new()
            } else {
                existing.dir_path.clone()
            },
            meta: existing.meta.clone(),
            has_references: existing.has_references,
            has_scripts: existing.has_scripts,
            has_assets: existing.has_assets,
        }
    }

    fn cleanup_after_scope_change(existing: &Self::File, dest_path: &Path) {
        if let Some(dest_dir) = dest_path.parent() {
            if let Err(e) = config_skills::copy_skill_package(&existing.dir_path, dest_dir) {
                log::warn!("Failed to copy skill package contents: {}", e);
            }
        }
        if existing.dir_path.exists() {
            if let Err(e) = std::fs::remove_dir_all(&existing.dir_path) {
                log::warn!(
                    "Failed to delete old skill directory {:?}: {}",
                    existing.dir_path,
                    e
                );
            }
        }
    }

    fn target_exists(layer_root: &Path, id: &str) -> bool {
        layer_root
            .join(Self::SUBDIR)
            .join(id)
            .join("SKILL.md")
            .exists()
    }

    fn build_scoped_copy(
        source: &Self::File,
        id: &str,
        origin: Origin,
        _workspace_id: Option<String>,
        _project_id: Option<String>,
        _now: i64,
    ) -> Self::File {
        config_skills::FileSkill {
            id: id.to_string(),
            name: source.name.clone(),
            parent: source.parent.clone(),
            description: source.description.clone(),
            prompt: source.prompt.clone(),
            allowed_tools: source.allowed_tools.clone(),
            bundles: source.bundles.clone(),
            origin,
            file_path: PathBuf::new(),
            dir_path: PathBuf::new(),
            meta: None,
            has_references: false,
            has_scripts: false,
            has_assets: false,
        }
    }

    fn post_save_copy(source: &Self::File, dest_path: &Path) -> Result<(), String> {
        if let Some(dest_dir) = dest_path.parent() {
            config_skills::copy_skill_package(&source.dir_path, dest_dir)?;
        }
        Ok(())
    }

    fn primary_path(file: &Self::File) -> PathBuf {
        file.file_path.clone()
    }

    fn package_path(file: &Self::File) -> PathBuf {
        file.dir_path.clone()
    }

    fn stage_paths(_write_root: &Path, primary_path: &Path) -> Vec<PathBuf> {
        // primary_path is the skill's SKILL.md; stage the enclosing directory so
        // .meta.json and package subdirs (references/scripts/assets) commit too.
        vec![primary_path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| primary_path.to_path_buf())]
    }
}

impl Orchestrator {
    /// List skill configurations with optional scope filters.
    pub fn list_skill_configs(
        &self,
        workspace_id: Option<&str>,
        project_id: Option<&str>,
    ) -> Result<Vec<SkillConfig>, String> {
        config_resource::list_configs::<SkillResource>(self, workspace_id, project_id)
    }

    /// Get a single skill configuration by ID.
    pub fn get_skill_config(
        &self,
        id: &str,
        project_id: Option<&str>,
    ) -> Result<Option<SkillConfig>, String> {
        config_resource::get_config::<SkillResource>(self, id, project_id)
    }

    /// Create a new skill configuration. `principal` authors the store commit
    /// when the target project keeps its config in Cairn's store.
    pub fn create_skill_config(
        &self,
        input: CreateSkillConfig,
        principal: Option<&PrincipalRef>,
    ) -> Result<SkillConfig, String> {
        config_resource::create_config::<SkillResource>(self, input, principal)
    }

    /// Update an existing skill configuration.
    pub fn update_skill_config(
        &self,
        id: &str,
        input: UpdateSkillConfig,
        target_project_id: Option<&str>,
        workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<SkillConfig, String> {
        self.update_skill_config_in_layer(
            id,
            input,
            target_project_id,
            workspace_id,
            None,
            principal,
        )
    }

    /// Update a skill, saving an edit to a pack's skill as the user's own
    /// definition in `target_layer` (`workspace` or `project`).
    pub fn update_skill_config_in_layer(
        &self,
        id: &str,
        input: UpdateSkillConfig,
        target_project_id: Option<&str>,
        workspace_id: Option<&str>,
        target_layer: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<SkillConfig, String> {
        config_resource::update_config::<SkillResource>(
            self,
            id,
            input,
            target_project_id,
            workspace_id,
            target_layer,
            principal,
        )
    }

    /// Delete a skill configuration.
    pub fn delete_skill_config(
        &self,
        id: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<(), String> {
        config_resource::delete_config::<SkillResource>(
            self,
            id,
            project_id,
            workspace_id,
            principal,
        )
    }

    /// Preview a local portable `.skill` archive.
    pub fn preview_skill_archive(
        &self,
        path: &Path,
    ) -> Result<crate::config::skill_package::FetchedSkill, String> {
        validate_skill_archive_file(path)?;
        let bytes =
            std::fs::read(path).map_err(|e| format!("Failed to read selected .skill file: {e}"))?;
        let filename = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("import.skill");
        crate::config::skill_archive::parse_skill_archive(&bytes, filename)
    }

    /// Install a local portable `.skill` archive to the selected scope.
    pub fn install_skill_archive(
        &self,
        path: &Path,
        project_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<SkillConfig, String> {
        let fetched = self.preview_skill_archive(path)?;
        self.install_fetched_skill_package(fetched, project_id, principal)
    }

    /// Export the resolved installed package to an exact user-selected `.skill` path.
    pub fn export_skill_archive(
        &self,
        id: &str,
        project_id: Option<&str>,
        workspace_id: Option<&str>,
        destination: &Path,
    ) -> Result<(), String> {
        if destination
            .extension()
            .and_then(|ext| ext.to_str())
            .map(|ext| ext.eq_ignore_ascii_case("skill"))
            != Some(true)
        {
            return Err("Export destination must use the .skill extension".into());
        }
        let roots = match (project_id, workspace_id) {
            (Some(pid), _) => self.library_roots(Some(pid))?,
            (None, Some(ws)) => LibraryRoots::workspace(self.workspace_write_root(ws)?),
            (None, None) => LibraryRoots::workspace(&self.config_dir),
        };
        let skill = config_skills::get_skill(&roots, id)?
            .ok_or_else(|| format!("Skill '{id}' was not found in the selected scope"))?;
        let bytes = crate::config::skill_archive::build_skill_archive(&skill.id, &skill.dir_path)?;
        std::fs::write(destination, bytes)
            .map_err(|e| format!("Failed to write .skill archive: {e}"))
    }

    fn install_fetched_skill_package(
        &self,
        fetched: crate::config::skill_package::FetchedSkill,
        project_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<SkillConfig, String> {
        // A project install lands in the project's selected source: its
        // checkout, or a staged copy of its config store that commits the
        // whole package at once.
        let project = project_id
            .map(|pid| self.project_write(pid, principal))
            .transpose()?;
        // A skill is instructions agents load: a versioned checkout's skills
        // arrive through a reviewed branch, like every other project definition.
        crate::config::ensure_project_config_write_allowed(
            project.as_ref().and_then(ProjectWrite::reviewed_checkout),
        )?;

        let workspace_roots = LibraryRoots::workspace(&self.config_dir);
        let roots = project
            .as_ref()
            .map_or(&workspace_roots, ProjectWrite::roots);
        let installed_dir = crate::config::skill_package::install_fetched_skill(&fetched, roots)?;

        // Derive the final skill ID from the installed directory name
        let final_id = installed_dir
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or(&fetched.skill_id)
            .to_string();

        if let Some(ProjectWrite::Store(staging)) = project {
            config_resource::check_staged::<SkillResource>(&staging, &final_id)?;
            staging.commit(self, &format!("cairn: create skill {final_id}"))?;
        }

        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({"entity_type": "skill", "action": "created", "id": final_id}),
        );
        let _ = self.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "skill_configs", "action": "insert"}),
        );

        let now = chrono::Utc::now().timestamp() as i32;
        Ok(SkillConfig {
            id: final_id,
            name: fetched.name,
            description: fetched.description,
            prompt: fetched.prompt,
            allowed_tools: fetched.allowed_tools,
            workspace_id: if project_id.is_none() {
                Some("default".to_string())
            } else {
                None
            },
            project_id: project_id.map(|s| s.to_string()),
            created_at: now,
            updated_at: now,
        })
    }

    /// List skills for a project context with workspace→project shadowing.
    /// Copy a skill from any scope into a target scope under a chosen id.
    pub fn copy_skill_config(
        &self,
        source_id: &str,
        source_project_id: Option<&str>,
        target_id: &str,
        target_project_id: Option<&str>,
        target_workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<SkillConfig, String> {
        config_resource::copy_config::<SkillResource>(
            self,
            source_id,
            source_project_id,
            target_id,
            target_project_id,
            target_workspace_id,
            principal,
        )
    }

    pub fn list_skills_for_context(&self, project_id: &str) -> Result<Vec<SkillConfig>, String> {
        config_resource::list_for_context::<SkillResource>(self, project_id)
    }
}

fn validate_skill_archive_file(path: &Path) -> Result<(), String> {
    if path
        .extension()
        .and_then(|ext| ext.to_str())
        .map(|ext| ext.eq_ignore_ascii_case("skill"))
        != Some(true)
    {
        return Err("Selected file must use the .skill extension".into());
    }
    let metadata =
        std::fs::metadata(path).map_err(|e| format!("Selected .skill file is unavailable: {e}"))?;
    if !metadata.is_file() {
        return Err("Selected .skill path is not a regular file".into());
    }
    if metadata.len() > crate::config::skill_archive::MAX_COMPRESSED_BYTES {
        return Err("Selected .skill file exceeds the 50 MB compressed limit".into());
    }
    Ok(())
}
