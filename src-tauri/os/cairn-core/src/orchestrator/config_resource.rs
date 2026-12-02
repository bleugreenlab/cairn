//! Shared orchestration for workspace/project-scoped config resources.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use cairn_config::library::Origin;

use crate::config::ConfigResult;
use crate::storage::{run_db_blocking, RowExt};

use super::Orchestrator;

/// The layer a write scoped by `project_path` lands in: that project's, or
/// the workspace's when there is none.
pub(crate) fn scope_origin(project_path: Option<&Path>) -> Origin {
    match project_path {
        Some(path) => Origin::Project {
            key: cairn_config::library::trust::project_layer(path).key,
        },
        None => Origin::Workspace,
    }
}

async fn project_paths_from_db(
    db: std::sync::Arc<crate::storage::LocalDb>,
) -> Result<Vec<(String, String, PathBuf)>, String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, name, repo_path
                     FROM projects
                     WHERE COALESCE(is_workspace, 0) = 0
                     ORDER BY name ASC",
                    (),
                )
                .await?;
            let mut projects = Vec::new();
            while let Some(row) = rows.next().await? {
                projects.push((row.text(0)?, row.text(1)?, PathBuf::from(row.text(2)?)));
            }
            Ok(projects)
        })
    })
    .await
    .map_err(|e| e.to_string())
}

impl Orchestrator {
    /// List all project (id, repo_path) pairs across every open database — the
    /// private DB plus each open team replica — so a team project's recipes,
    /// agents, and skills are listed. A team project's `projects` row lives in
    /// its team replica, not the private DB (CAIRN-2126/2129 routing), so a
    /// private-only read silently dropped team projects (CAIRN-2194). Deduped by
    /// id and name-sorted to match the project-list ordering.
    pub(crate) fn all_project_paths(&self) -> Result<Vec<(String, PathBuf)>, String> {
        let dbs = self.db.clone();
        run_db_blocking(move || async move {
            let mut seen = HashSet::new();
            let mut rows: Vec<(String, String, PathBuf)> = Vec::new();
            for db in dbs.all_dbs().await {
                for (id, name, path) in project_paths_from_db(db).await? {
                    if seen.insert(id.clone()) {
                        rows.push((id, name, path));
                    }
                }
            }
            rows.sort_by(|a, b| a.1.cmp(&b.1));
            Ok(rows
                .into_iter()
                .map(|(id, _name, path)| (id, path))
                .collect())
        })
    }

    /// Resolve project_id → repo path across every open database. A team
    /// project's `projects` row lives in its team replica, not the private DB,
    /// so this routes through `owning_db` to find whichever open database holds
    /// the row (CAIRN-2194); a private-only read returned `Project not found`
    /// for a team project, which emptied the recipe/agent/skill pickers.
    pub(crate) fn project_path(&self, project_id: &str) -> Result<PathBuf, String> {
        let dbs = self.db.clone();
        let project_id = project_id.to_string();
        let missing_id = project_id.clone();
        let path = run_db_blocking(move || async move {
            let db = crate::projects::crud::owning_db(&dbs, &project_id)
                .await
                .map_err(|e| e.to_string())?;
            crate::projects::crud::repo_path(&db, &project_id)
                .await
                .map_err(|e| e.to_string())
        })?;

        path.map(PathBuf::from)
            .ok_or_else(|| format!("Project not found: {}", missing_id))
    }

    /// Resolve the on-disk root a workspace-scoped config WRITE targets.
    ///
    /// Only `"default"` (the personal workspace) is supported and resolves to
    /// `config_dir` (`~/.cairn`).
    pub(crate) fn workspace_write_root(&self, workspace_id: &str) -> Result<PathBuf, String> {
        if workspace_id == "default" {
            return Ok(self.config_dir.clone());
        }
        Err(format!(
            "unsupported workspace id (expected \"default\"): {workspace_id}"
        ))
    }

    /// List every config file that failed to parse, across agents, recipes, and
    /// skills. Powers the Settings "invalid config" rows so a file the loader
    /// rejected is visible with its error instead of silently missing.
    ///
    /// Scope follows the same rules as the per-entity list methods: both `None`
    /// aggregates workspace plus every project.
    pub fn list_invalid_configs(
        &self,
        workspace_id: Option<&str>,
        project_id: Option<&str>,
        entity_type: Option<&str>,
    ) -> Result<Vec<InvalidConfig>, String> {
        let mut invalid = Vec::new();
        if entity_type.is_none() || entity_type == Some("agent") {
            invalid.extend(
                list_configs_with_invalid::<super::agents::AgentResource>(
                    self,
                    workspace_id,
                    project_id,
                )?
                .1,
            );
        }
        if entity_type.is_none() || entity_type == Some("recipe") {
            invalid.extend(
                list_configs_with_invalid::<super::recipes::RecipeResource>(
                    self,
                    workspace_id,
                    project_id,
                )?
                .1,
            );
        }
        if entity_type.is_none() || entity_type == Some("skill") {
            invalid.extend(
                list_configs_with_invalid::<super::skills::SkillResource>(
                    self,
                    workspace_id,
                    project_id,
                )?
                .1,
            );
        }
        if entity_type.is_none() || entity_type == Some("workflow") {
            invalid.extend(self.list_invalid_workflow_configs(workspace_id, project_id)?);
        }
        Ok(invalid)
    }
}

pub(crate) fn merge_optional<T: Clone>(
    existing: &Option<T>,
    update: &Option<Option<T>>,
) -> Option<T> {
    match update {
        None => existing.clone(),
        Some(None) => None,
        Some(Some(value)) => Some(value.clone()),
    }
}

pub(crate) trait ConfigResource {
    type Config;
    type File;
    type CreateInput;
    type UpdateInput;

    const ENTITY_TYPE: &'static str;
    const TABLE: &'static str;
    const SUBDIR: &'static str;
    const GET_SEARCHES_ALL_PROJECTS: bool = true;
    const UPDATE_SEARCHES_ALL_PROJECTS: bool = true;

    fn list_files(
        config_dir: &Path,
        project_path: Option<&Path>,
    ) -> Result<Vec<ConfigResult<Self::File>>, String>;
    fn get_file(
        config_dir: &Path,
        id: &str,
        project_path: Option<&Path>,
    ) -> Result<Option<Self::File>, String>;
    /// Write `file` into `layer`, or the layer its origin names when `layer`
    /// is `None` (a pack's own item then accepts only what that kind allows
    /// without a layer, such as an agent's pins). A pack item saved with a
    /// layer becomes a definition in that layer, in front of the pack's.
    fn save_file(
        config_dir: &Path,
        file: &Self::File,
        project_path: Option<&Path>,
        layer: Option<&Origin>,
    ) -> Result<PathBuf, String>;
    /// Delete what `id` resolves to; returns the path that changed.
    fn delete_file(
        config_dir: &Path,
        id: &str,
        project_path: Option<&Path>,
    ) -> Result<Option<PathBuf>, String>;
    fn file_origin(file: &Self::File) -> Origin;

    /// Refuse a file the workspace could not run, before it is written.
    /// Called by create and update with the scope the file is being saved
    /// into. Accepts everything unless a resource says otherwise.
    fn check_before_save(
        _orch: &Orchestrator,
        _file: &Self::File,
        _project_id: Option<&str>,
    ) -> Result<(), String> {
        Ok(())
    }

    fn file_is_project_scoped(file: &Self::File) -> bool;
    fn file_bundles(file: &Self::File) -> &[String];
    fn package_kind() -> crate::config::contextual_packages::ContextualPackageKind;
    fn to_config(
        file: Self::File,
        workspace_id: Option<String>,
        project_id: Option<String>,
        now: i64,
    ) -> Self::Config;
    fn config_name(cfg: &Self::Config) -> &str;
    fn config_id(cfg: &Self::Config) -> String;

    fn create_id(input: &Self::CreateInput) -> String;
    fn create_input_scopes(input: &Self::CreateInput) -> (Option<String>, Option<String>);
    fn build_create_file(
        input: Self::CreateInput,
        id: String,
        origin: Origin,
        now: i64,
    ) -> Self::File;

    fn update_scope(
        existing: &Self::File,
        input: &Self::UpdateInput,
        target_project_id: Option<&str>,
    ) -> (bool, Option<String>);
    fn build_update_file(
        existing: &Self::File,
        input: Self::UpdateInput,
        id: &str,
        new_origin: Origin,
        scope_changing: bool,
        now: i64,
    ) -> Self::File;
    fn cleanup_after_scope_change(existing: &Self::File, dest_path: &Path);

    fn target_exists(scope_root: &Path, id: &str, is_project_scoped: bool) -> bool;
    fn build_scoped_copy(
        source: &Self::File,
        id: &str,
        origin: Origin,
        workspace_id: Option<String>,
        project_id: Option<String>,
        now: i64,
    ) -> Self::File;
    fn post_save_copy(source: &Self::File, dest_path: &Path) -> Result<(), String>;

    /// The on-disk path that identifies `file` (an agent/recipe file, or a
    /// skill's SKILL.md). Used to stage a delete or an old-scope cleanup.
    fn primary_path(file: &Self::File) -> PathBuf;

    /// Map a primary path (as returned by `save_file` or `primary_path`) to the
    /// path(s) git should stage for this entity, given the workspace root the
    /// write went through. Single-file resources stage the file itself;
    /// directory-backed resources (skills) override to stage the enclosing
    /// directory so sidecar files like `.meta.json` are captured.
    fn stage_paths(_write_root: &Path, primary_path: &Path) -> Vec<PathBuf> {
        vec![primary_path.to_path_buf()]
    }
}

/// A config file the loader could not parse.
///
/// Config files (agents, recipes, skills) are the source of truth, but a file
/// that fails to parse used to be dropped from list results with no log and no
/// UI surface — so a broken agent simply vanished. These entries make the
/// exclusion loud: every dropped file is both logged and carried out of the
/// list path so the Settings UI can render it as a visible "invalid config" row
/// with its parse error.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InvalidConfig {
    /// ID derived from the filename (the file stem).
    pub(crate) id: String,
    /// One of `agent`, `recipe`, `skill`.
    pub(crate) entity_type: String,
    /// Absolute path to the offending file.
    pub(crate) path: String,
    /// Project this file belongs to, or `None` for a workspace-scoped file.
    pub(crate) project_id: Option<String>,
    /// The parse error, verbatim.
    pub(crate) error: String,
}

/// Log a dropped config file and record it as an `InvalidConfig`.
fn record_invalid<R: ConfigResource>(
    path: &Path,
    error: String,
    project_id: Option<String>,
    out: &mut Vec<InvalidConfig>,
) {
    log::warn!(
        "Skipping invalid {} config at {:?}: {}",
        R::ENTITY_TYPE,
        path,
        error
    );
    out.push(InvalidConfig {
        id: crate::config::id_from_path(path).unwrap_or_default(),
        entity_type: R::ENTITY_TYPE.to_string(),
        path: path.to_string_lossy().into_owned(),
        project_id,
        error,
    });
}

pub(crate) fn list_configs<R: ConfigResource>(
    orch: &Orchestrator,
    workspace_id: Option<&str>,
    project_id: Option<&str>,
) -> Result<Vec<R::Config>, String> {
    Ok(list_configs_with_invalid::<R>(orch, workspace_id, project_id)?.0)
}

/// Like [`list_configs`], but also returns every config file that failed to
/// parse. Both arms share one implementation so agents, recipes, and skills
/// surface broken files identically. Dropped files are always logged via
/// [`record_invalid`].
fn list_configs_with_invalid<R: ConfigResource>(
    orch: &Orchestrator,
    workspace_id: Option<&str>,
    project_id: Option<&str>,
) -> Result<(Vec<R::Config>, Vec<InvalidConfig>), String> {
    let mut all_configs = Vec::new();
    let mut invalid = Vec::new();
    let now = now_timestamp();

    if workspace_id.is_none() && project_id.is_none() {
        for result in R::list_files(&orch.config_dir, None)? {
            match result {
                ConfigResult::Ok(file) => {
                    if !R::file_is_project_scoped(&file) {
                        all_configs.push(R::to_config(
                            file,
                            Some("default".to_string()),
                            None,
                            now,
                        ));
                    }
                }
                ConfigResult::Err { path, error } => {
                    record_invalid::<R>(&path, error, None, &mut invalid)
                }
            }
        }

        for (pid, project_path) in orch.all_project_paths()? {
            for result in R::list_files(&orch.config_dir, Some(&project_path))? {
                match result {
                    ConfigResult::Ok(file) => {
                        if R::file_is_project_scoped(&file) {
                            all_configs.push(R::to_config(file, None, Some(pid.clone()), now));
                        }
                    }
                    ConfigResult::Err { path, error } => {
                        // `list_files` returns the project dir AND the workspace
                        // dir, so only record errors actually under this project
                        // to avoid re-recording workspace files once per project.
                        if path.starts_with(&project_path) {
                            record_invalid::<R>(&path, error, Some(pid.clone()), &mut invalid);
                        }
                    }
                }
            }
        }
    } else {
        let project_path: Option<PathBuf> =
            project_id.map(|pid| orch.project_path(pid)).transpose()?;
        // Resolve the workspace list base with the same fail-closed semantics as
        // the write path: a team-workspace `workspace_id` lists from that team's
        // machine-local clone, not the personal `~/.cairn`, so team-authored
        // configs surface under the Team Workspace scope and personal configs are
        // never mislabeled as team-scoped. `"default"` and the project-only
        // filter keep `config_dir` (workspace_write_root("default") == config_dir).
        let list_root = match (workspace_id, project_id) {
            (Some(ws), None) => orch.workspace_write_root(ws)?,
            _ => orch.config_dir.clone(),
        };
        for result in R::list_files(&list_root, project_path.as_deref())? {
            match result {
                ConfigResult::Ok(file) => {
                    let include = match (workspace_id, project_id) {
                        (Some(_), None) => !R::file_is_project_scoped(&file),
                        (None, Some(_)) => R::file_is_project_scoped(&file),
                        _ => true,
                    };

                    if include {
                        let (ws_id, proj_id) = if R::file_is_project_scoped(&file) {
                            (None, project_id.map(|s| s.to_string()))
                        } else {
                            (workspace_id.map(|s| s.to_string()), None)
                        };
                        all_configs.push(R::to_config(file, ws_id, proj_id, now));
                    }
                }
                ConfigResult::Err { path, error } => {
                    // Mirror the Ok scope filter: a file under the project dir is
                    // project-scoped, otherwise it is the workspace copy.
                    let is_project_err = project_path
                        .as_deref()
                        .map(|pp| path.starts_with(pp))
                        .unwrap_or(false);
                    let include = match (workspace_id, project_id) {
                        (Some(_), None) => !is_project_err,
                        (None, Some(_)) => is_project_err,
                        _ => true,
                    };
                    if include {
                        let pid = is_project_err
                            .then(|| project_id.map(|s| s.to_string()))
                            .flatten();
                        record_invalid::<R>(&path, error, pid, &mut invalid);
                    }
                }
            }
        }
    }

    sort_configs::<R>(&mut all_configs);
    invalid.sort_by(|a, b| a.id.cmp(&b.id));
    Ok((all_configs, invalid))
}

pub(crate) fn get_config<R: ConfigResource>(
    orch: &Orchestrator,
    id: &str,
    project_id: Option<&str>,
) -> Result<Option<R::Config>, String> {
    let now = now_timestamp();
    if let Some(pid) = project_id {
        let project_path = orch.project_path(pid)?;
        if let Some(f) = R::get_file(&orch.config_dir, id, Some(&project_path))? {
            if R::file_is_project_scoped(&f) {
                return Ok(Some(R::to_config(f, None, Some(pid.to_string()), now)));
            }
        }
        if let Some(f) = R::get_file(&orch.config_dir, id, None)? {
            if !R::file_is_project_scoped(&f) {
                return Ok(Some(R::to_config(
                    f,
                    Some("default".to_string()),
                    None,
                    now,
                )));
            }
        }
        return Ok(None);
    }

    if let Some(file) = R::get_file(&orch.config_dir, id, None)? {
        if !R::file_is_project_scoped(&file) {
            return Ok(Some(R::to_config(
                file,
                Some("default".to_string()),
                None,
                now,
            )));
        }
    }

    if R::GET_SEARCHES_ALL_PROJECTS {
        for (pid, project_path) in orch.all_project_paths()? {
            if let Some(file) = R::get_file(&orch.config_dir, id, Some(&project_path))? {
                if R::file_is_project_scoped(&file) {
                    return Ok(Some(R::to_config(file, None, Some(pid), now)));
                }
            }
        }
    }

    Ok(None)
}

pub(crate) fn create_config<R: ConfigResource>(
    orch: &Orchestrator,
    input: R::CreateInput,
) -> Result<R::Config, String> {
    let (workspace_id, project_id) = R::create_input_scopes(&input);
    if workspace_id.is_none() == project_id.is_none() {
        return Err("Exactly one of workspace_id or project_id must be set".to_string());
    }

    let project_path: Option<PathBuf> = project_id
        .as_deref()
        .map(|pid| orch.project_path(pid))
        .transpose()?;
    let is_project_scoped = project_path.is_some();
    // The workspace root a workspace-scoped create writes into: personal
    // `~/.cairn` for `"default"`, or a team's machine-local clone for a
    // team-workspace id (fail-closed). Project-scoped creates keep `config_dir`
    // as the base — `project_path` drives their on-disk location — so the
    // resolved root only diverges for a team-workspace author.
    let write_root: PathBuf = match &workspace_id {
        Some(ws) => orch.workspace_write_root(ws)?,
        None => orch.config_dir.clone(),
    };
    let id = R::create_id(&input);
    let now = now_timestamp();
    let origin = if is_project_scoped {
        scope_origin(project_path.as_deref())
    } else {
        Origin::Workspace
    };
    let file = R::build_create_file(input, id.clone(), origin, now);
    R::check_before_save(orch, &file, project_id.as_deref())?;

    let dest_path = R::save_file(&write_root, &file, project_path.as_deref(), None)?;
    // Offer the resolved write root as the push target; commit_and_maybe_push
    // only pushes when that repo actually received one of these commits AND has a
    // remote, so a project-scoped create and a personal-workspace create stay
    // commit-only while a team-workspace create pushes the shared config repo.
    crate::config::commit_and_maybe_push(
        &R::stage_paths(&write_root, &dest_path),
        &config_commit_message::<R>("create", &id),
        Some(write_root.as_path()),
    );

    emit_config_change::<R>(orch, "created", &id);
    emit_db_change::<R>(orch, "insert");

    Ok(R::to_config(file, workspace_id, project_id, now))
}

pub(crate) fn update_config<R: ConfigResource>(
    orch: &Orchestrator,
    id: &str,
    input: R::UpdateInput,
    target_project_id: Option<&str>,
    workspace_id: Option<&str>,
    target_layer: Option<&str>,
) -> Result<R::Config, String> {
    let existing = find_for_update::<R>(orch, id, target_project_id, workspace_id)?;
    if let Some(layer) = target_layer {
        return save_pack_item_in_layer::<R>(
            orch,
            id,
            existing,
            input,
            target_project_id,
            workspace_id,
            layer,
        );
    }
    let (new_is_project_scoped, new_project_id) =
        R::update_scope(&existing, &input, target_project_id);
    let scope_changing = new_is_project_scoped != R::file_is_project_scoped(&existing);

    let new_project_path: Option<PathBuf> = if new_is_project_scoped {
        if let Some(pid) = new_project_id.as_deref().or(target_project_id) {
            Some(orch.project_path(pid)?)
        } else if scope_changing {
            return Err("Project ID required when changing to project scope".to_string());
        } else {
            None
        }
    } else {
        None
    };

    // The workspace root a workspace-scoped update writes into. Project-scoped
    // updates keep `config_dir` as the base (`new_project_path` drives their
    // location); a team-workspace update resolves the team clone, fail-closed.
    let write_base: PathBuf = if new_is_project_scoped {
        orch.config_dir.clone()
    } else {
        match workspace_id {
            Some(ws) => orch.workspace_write_root(ws)?,
            None => orch.config_dir.clone(),
        }
    };

    let now = now_timestamp();
    let new_origin = if scope_changing {
        scope_origin(new_project_path.as_deref())
    } else {
        R::file_origin(&existing)
    };
    let file = R::build_update_file(&existing, input, id, new_origin, scope_changing, now);
    R::check_before_save(orch, &file, new_project_id.as_deref())?;
    let dest_path = R::save_file(&write_base, &file, new_project_path.as_deref(), None)?;

    let mut commit_targets = R::stage_paths(&write_base, &dest_path);
    if scope_changing && R::file_origin(&existing).pack_id().is_none() {
        R::cleanup_after_scope_change(&existing, &dest_path);
        // The old-scope file was just removed; stage that path too so its
        // deletion commits in whichever repo (workspace or project) held it.
        commit_targets.extend(R::stage_paths(&write_base, &R::primary_path(&existing)));
    }
    // Offer the resolved write root as the push target: a team-workspace update
    // pushes the shared config repo, while personal-workspace and project updates
    // stay commit-only. commit_and_maybe_push pushes only if that repo actually
    // committed AND has a remote.
    crate::config::commit_and_maybe_push(
        &commit_targets,
        &config_commit_message::<R>("update", id),
        Some(write_base.as_path()),
    );

    emit_config_change::<R>(orch, "modified", id);
    emit_db_change::<R>(orch, "update");

    let result_workspace_id = if new_is_project_scoped {
        None
    } else {
        Some(workspace_id.unwrap_or("default").to_string())
    };
    Ok(R::to_config(file, result_workspace_id, new_project_id, now))
}

/// Save an edit to a pack's item as the user's own definition in `layer`
/// (`workspace` or `project`), in front of the pack's, which is left as the
/// pack shipped it. The editor asks which layer when a save would change more
/// than a pin.
fn save_pack_item_in_layer<R: ConfigResource>(
    orch: &Orchestrator,
    id: &str,
    existing: R::File,
    input: R::UpdateInput,
    target_project_id: Option<&str>,
    workspace_id: Option<&str>,
    layer: &str,
) -> Result<R::Config, String> {
    let existing_origin = R::file_origin(&existing);
    if existing_origin.pack_id().is_none() {
        return Err(format!(
            "`{id}` is already your {} definition; a layer is chosen only when saving over a pack's item",
            existing_origin.label()
        ));
    }
    let (origin, project_path, project_id) = match layer {
        "workspace" => (Origin::Workspace, None, None),
        "project" => {
            let pid =
                target_project_id.ok_or("Saving as this project's definition needs the project")?;
            let path = orch.project_path(pid)?;
            (scope_origin(Some(&path)), Some(path), Some(pid.to_string()))
        }
        other => {
            return Err(format!(
                "unknown layer `{other}`: save as `workspace` or `project`"
            ))
        }
    };
    let write_base = match (&origin, workspace_id) {
        (Origin::Workspace, Some(ws)) => orch.workspace_write_root(ws)?,
        _ => orch.config_dir.clone(),
    };
    let now = now_timestamp();
    let file = R::build_update_file(&existing, input, id, existing_origin, false, now);
    R::check_before_save(orch, &file, project_id.as_deref())?;
    let dest_path = R::save_file(&write_base, &file, project_path.as_deref(), Some(&origin))?;
    crate::config::commit_and_maybe_push(
        &R::stage_paths(&write_base, &dest_path),
        &config_commit_message::<R>("update", id),
        Some(write_base.as_path()),
    );
    emit_config_change::<R>(orch, "modified", id);
    emit_db_change::<R>(orch, "update");
    let saved = R::get_file(&orch.config_dir, id, project_path.as_deref())?
        .ok_or_else(|| format!("`{id}` was saved but does not resolve"))?;
    let workspace = project_id
        .is_none()
        .then(|| workspace_id.unwrap_or("default").to_string());
    Ok(R::to_config(saved, workspace, project_id, now))
}

pub(crate) fn delete_config<R: ConfigResource>(
    orch: &Orchestrator,
    id: &str,
    project_id: Option<&str>,
    workspace_id: Option<&str>,
) -> Result<(), String> {
    let project_path: Option<PathBuf> = project_id.map(|pid| orch.project_path(pid)).transpose()?;

    // Capture the on-disk path before deleting so we can stage exactly it. A
    // project-scoped delete reads/writes under `config_dir` + `project_path`; a
    // workspace-scoped delete targets the resolved workspace root (personal
    // `~/.cairn` or a team clone), which is also its commit/push root.
    let (delete_root, delete_project) = match &project_path {
        Some(pp) => (orch.config_dir.clone(), Some(pp.as_path())),
        None => {
            let ws_root = match workspace_id {
                Some(ws) => orch.workspace_write_root(ws)?,
                None => orch.config_dir.clone(),
            };
            (ws_root, None)
        }
    };
    if let Some(changed) = R::delete_file(&delete_root, id, delete_project)? {
        crate::config::commit_and_maybe_push(
            &R::stage_paths(&delete_root, &changed),
            &config_commit_message::<R>("delete", id),
            Some(delete_root.as_path()),
        );
    }

    emit_config_change::<R>(orch, "removed", id);
    emit_db_change::<R>(orch, "delete");

    Ok(())
}

pub(crate) fn migrate_contextual_disables_blocking(
    orch: &Orchestrator,
    project_id: &str,
    project_path: &Path,
) -> Result<usize, String> {
    let db = orch.db.local.clone();
    let project_id = project_id.to_string();
    let project_path = project_path.to_path_buf();
    run_db_blocking(move || async move {
        crate::config_disables::migrate_contextual_disables(&db, &project_id, &project_path).await
    })
}

pub(crate) fn list_for_context<R: ConfigResource>(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<Vec<R::Config>, String> {
    let project_path = orch.project_path(project_id)?;
    migrate_contextual_disables_blocking(orch, project_id, &project_path)?;
    let mut configs_map: HashMap<String, (R::Config, Vec<String>)> = HashMap::new();
    let now = now_timestamp();

    for result in R::list_files(&orch.config_dir, None)? {
        match result {
            ConfigResult::Ok(file) => {
                if !R::file_is_project_scoped(&file) {
                    let bundles = R::file_bundles(&file).to_vec();
                    let config = R::to_config(file, Some("default".to_string()), None, now);
                    configs_map.insert(R::config_id(&config), (config, bundles));
                }
            }
            ConfigResult::Err { path, error } => {
                log::warn!(
                    "Skipping invalid {} config at {:?}: {}",
                    R::ENTITY_TYPE,
                    path,
                    error
                );
            }
        }
    }

    for result in R::list_files(&orch.config_dir, Some(&project_path))? {
        match result {
            ConfigResult::Ok(file) => {
                if R::file_is_project_scoped(&file) {
                    let bundles = R::file_bundles(&file).to_vec();
                    let config = R::to_config(file, None, Some(project_id.to_string()), now);
                    configs_map.insert(R::config_id(&config), (config, bundles));
                }
            }
            ConfigResult::Err { path, error } => {
                if path.starts_with(&project_path) {
                    log::warn!(
                        "Skipping invalid {} config at {:?}: {}",
                        R::ENTITY_TYPE,
                        path,
                        error
                    );
                }
            }
        }
    }

    let policy = crate::config::contextual_packages::load_contextual_packages(Some(&project_path));
    let mut configs: Vec<R::Config> = configs_map
        .into_values()
        .filter_map(|(config, bundles)| {
            policy
                .is_selected(R::package_kind(), &R::config_id(&config), &bundles)
                .then_some(config)
        })
        .collect();
    sort_configs::<R>(&mut configs);
    Ok(configs)
}

fn find_for_update<R: ConfigResource>(
    orch: &Orchestrator,
    id: &str,
    target_project_id: Option<&str>,
    workspace_id: Option<&str>,
) -> Result<R::File, String> {
    if let Some(pid) = target_project_id {
        let project_path = orch.project_path(pid)?;
        return R::get_file(&orch.config_dir, id, Some(&project_path))?
            .ok_or_else(|| format!("{} not found: {}", title_case(R::ENTITY_TYPE), id));
    }

    // Workspace-scoped: read from the resolved workspace root — personal
    // `~/.cairn` for `"default"`/`None`, or a team's machine-local clone for a
    // team-workspace id — so a team-authored config is found for editing.
    let ws_root = match workspace_id {
        Some(ws) => orch.workspace_write_root(ws)?,
        None => orch.config_dir.clone(),
    };
    if let Some(file) = R::get_file(&ws_root, id, None)? {
        return Ok(file);
    }

    if R::UPDATE_SEARCHES_ALL_PROJECTS {
        for (_pid, project_path) in orch.all_project_paths()? {
            if let Some(file) = R::get_file(&orch.config_dir, id, Some(&project_path))? {
                return Ok(file);
            }
        }
    }

    Err(format!("{} not found: {}", title_case(R::ENTITY_TYPE), id))
}

/// Copy any source artifact (from any scope) into a target scope under a chosen
/// id. Same id as an inherited workspace artifact + project target shadows it;
/// a new id is additive. Hard copy: no parent link, no propagation.
///
/// This is the single canonical scope-mutation primitive: a same-id copy into a
/// project shadows the inherited workspace artifact, a same-id copy into the
/// workspace promotes a project-only artifact, and a new id is an additive copy.
pub(crate) fn copy_config<R: ConfigResource>(
    orch: &Orchestrator,
    source_id: &str,
    source_project_id: Option<&str>,
    target_id: &str,
    target_project_id: Option<&str>,
    target_workspace_id: Option<&str>,
) -> Result<R::Config, String> {
    let source_project_path: Option<PathBuf> = source_project_id
        .map(|pid| orch.project_path(pid))
        .transpose()?;
    // get_file resolves project-first-then-workspace, so an inherited workspace
    // source is found when the source project hasn't redefined it.
    let source = R::get_file(&orch.config_dir, source_id, source_project_path.as_deref())?
        .ok_or_else(|| format!("{} not found: {}", title_case(R::ENTITY_TYPE), source_id))?;

    // Resolve the target's on-disk base and scope. A project target writes under
    // `config_dir` + the project path; a workspace target writes into the
    // resolved workspace root — personal `~/.cairn` for `"default"`/`None` or a
    // team's machine-local clone (fail-closed) for a team-workspace id.
    let (save_base, target_project_path, workspace_id, project_id_string, is_project_scoped) =
        match target_project_id {
            Some(pid) => (
                orch.config_dir.clone(),
                Some(orch.project_path(pid)?),
                None,
                Some(pid.to_string()),
                true,
            ),
            None => {
                let ws = target_workspace_id.unwrap_or("default");
                (
                    orch.workspace_write_root(ws)?,
                    None,
                    Some(ws.to_string()),
                    None,
                    false,
                )
            }
        };

    // The existence check root: the project repo for a project target, else the
    // workspace root itself.
    let exists_root = target_project_path.as_deref().unwrap_or(&save_base);
    if R::target_exists(exists_root, target_id, is_project_scoped) {
        return Err(format!(
            "{} '{}' already exists at {}",
            title_case(R::ENTITY_TYPE),
            target_id,
            if is_project_scoped {
                "this project"
            } else {
                "workspace scope"
            }
        ));
    }

    let now = now_timestamp();
    let origin = if is_project_scoped {
        scope_origin(target_project_path.as_deref())
    } else {
        Origin::Workspace
    };
    let file = R::build_scoped_copy(
        &source,
        target_id,
        origin,
        workspace_id.clone(),
        project_id_string.clone(),
        now,
    );
    let dest_path = R::save_file(&save_base, &file, target_project_path.as_deref(), None)?;
    R::post_save_copy(&source, &dest_path)?;
    crate::config::commit_and_maybe_push(
        &R::stage_paths(&save_base, &dest_path),
        &config_commit_message::<R>("create", target_id),
        Some(save_base.as_path()),
    );

    emit_config_change::<R>(orch, "created", target_id);
    emit_db_change::<R>(orch, "insert");

    Ok(R::to_config(file, workspace_id, project_id_string, now))
}

pub(crate) fn emit_config_change<R: ConfigResource>(orch: &Orchestrator, action: &str, id: &str) {
    let _ = orch.services.emitter.emit(
        "config-changed",
        serde_json::json!({"entity_type": R::ENTITY_TYPE, "action": action, "id": id}),
    );
}

impl Orchestrator {
    /// Announce that the resolved resource-pack registry changed.
    ///
    /// A pack install, update, restore, uninstall, or single-item removal moves
    /// content across every list a pack can contribute to — agents, skills,
    /// recipes, workflows, responses, routes, and the MCP registry — none of which are
    /// database rows, so none of them produce a `db-change`. Without this one
    /// signal a settings screen keeps showing the pre-change workspace until the
    /// app restarts, which is exactly what CAIRN-3819 recorded happening live.
    ///
    /// Callers emit only after the filesystem, lock, and Git work has
    /// succeeded: an event for a workspace that did not move is a refetch that
    /// can only confuse.
    ///
    /// The routing worker's cached route sets are invalidated here too. A pack
    /// that adds or drops a route changes which routes fire, and a cache left to
    /// age out would keep running a removed route's sinks, or mark facts
    /// unmatched that a restored route should have taken.
    pub fn emit_pack_registry_change(&self) {
        crate::routes::invalidate_trigger_index(self);
        // A pack installed or removed may declare a machine service the row
        // selects; its cells start or drain with it.
        crate::project_services::supervisor::machine::spawn_apply(self, "pack change");
        let _ = self
            .services
            .emitter
            .emit("config-changed", serde_json::json!({"entity_type": "pack"}));
    }

    /// Tell open windows that a machine service's readiness moved, so a verdict
    /// that is re-derived on every read gets read.
    ///
    /// The same event as [`Self::emit_pack_registry_change`] without its apply:
    /// applying changes cell state, and that change is what calls this.
    pub fn emit_machine_service_change(&self) {
        let _ = self
            .services
            .emitter
            .emit("config-changed", serde_json::json!({"entity_type": "pack"}));
    }
}

pub(crate) fn emit_db_change<R: ConfigResource>(orch: &Orchestrator, action: &str) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": R::TABLE, "action": action}),
    );
}

fn now_timestamp() -> i64 {
    chrono::Utc::now().timestamp()
}

/// Build a config commit subject like `cairn: update agent planner`.
fn config_commit_message<R: ConfigResource>(action: &str, id: &str) -> String {
    format!("cairn: {action} {} {}", R::ENTITY_TYPE, id)
}

fn sort_configs<R: ConfigResource>(configs: &mut [R::Config]) {
    configs.sort_by(|a, b| R::config_name(a).cmp(R::config_name(b)));
}

fn title_case(value: &str) -> String {
    let mut chars = value.chars();
    match chars.next() {
        Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
        None => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::project_paths_from_db;
    use crate::storage::LocalDb;
    use std::sync::Arc;
    use tempfile::tempdir;

    #[tokio::test]
    async fn project_paths_from_db_excludes_workspace_project() {
        let temp = tempdir().unwrap();
        let db = LocalDb::open_migrated_for_test(temp.path().join("cairn.db"))
            .await
            .unwrap();
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                     VALUES ('workspace', 'default', 'Workspace', 'CANON', '/tmp/cairn', 1, 1, 1)",
                    (),
                ).await?;
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                     VALUES ('project', 'default', 'Project', 'proj', '/tmp/project', 1, 1, 0)",
                    (),
                ).await?;
                Ok(())
            })
        }).await.unwrap();

        let paths: Vec<(String, std::path::PathBuf)> = project_paths_from_db(Arc::new(db))
            .await
            .unwrap()
            .into_iter()
            .map(|(id, _name, path)| (id, path))
            .collect();
        assert_eq!(
            paths,
            vec![(
                "project".to_string(),
                std::path::PathBuf::from("/tmp/project")
            )]
        );
    }

    /// End-to-end through the public Settings-UI path: a workspace agent
    /// create/update/delete each commit to the workspace repo, staging only the
    /// agent file and leaving unrelated dirty state untouched.
    #[tokio::test]
    async fn workspace_agent_lifecycle_commits_only_touched_file() {
        use crate::db::DbState;
        use crate::models::{CreateAgentConfig, UpdateAgentConfig};
        use crate::orchestrator::OrchestratorBuilder;
        use crate::services::testing::TestServicesBuilder;
        use crate::storage::{LocalDb, SearchIndex};
        use std::path::Path;
        use std::sync::Arc;

        fn git(args: &[&str], dir: &Path) -> std::process::Output {
            crate::env::git()
                .args(args)
                .current_dir(dir)
                .output()
                .unwrap()
        }
        fn porcelain(dir: &Path) -> String {
            String::from_utf8_lossy(&git(&["status", "--porcelain"], dir).stdout)
                .trim()
                .to_string()
        }

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let config_dir = root.join("config");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        // The workspace config dir is a git repo, as CAIRN-1468 makes ~/.cairn.
        assert!(git(&["init", "-b", "main", "-q"], &config_dir)
            .status
            .success());
        // Unrelated dirty state in the same repo must survive every commit.
        std::fs::write(config_dir.join("settings.yaml"), "tiers: [sm]\n").unwrap();

        let db = LocalDb::open_migrated_for_test(root.join("test.db"))
            .await
            .unwrap();
        let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
        let services = Arc::new(TestServicesBuilder::new().build());
        let orch = OrchestratorBuilder::new(db_state, services, config_dir.clone()).build();

        orch.create_agent_config(CreateAgentConfig {
            id: "planner".to_string(),
            name: "Planner".to_string(),
            description: "Plans things".to_string(),
            prompt: "Plan.".to_string(),
            models: Vec::new(),
            workspace_id: Some("default".to_string()),
            project_id: None,
            skills: None,
            fence: None,
            sandbox: None,
            on_escape: None,
            icon: None,
        })
        .unwrap();
        let status = porcelain(&config_dir);
        assert!(
            status.contains("settings.yaml"),
            "unrelated settings.yaml must stay dirty: {status:?}"
        );
        assert!(
            !status.contains("planner.md"),
            "the new agent file must be committed: {status:?}"
        );

        orch.update_agent_config(
            "planner",
            UpdateAgentConfig {
                description: Some("Plans better".to_string()),
                ..Default::default()
            },
            None,
            None,
        )
        .unwrap();
        assert!(porcelain(&config_dir).contains("settings.yaml"));

        orch.delete_agent_config("planner", None, None).unwrap();
        let status = porcelain(&config_dir);
        assert!(
            status.contains("settings.yaml") && !status.contains("planner.md"),
            "delete should commit only the agent file: {status:?}"
        );
    }

    /// Regression: moving a workspace-scoped config into a project commits the
    /// workspace-side deletion into `~/.cairn` AND pushes it to the workspace
    /// remote, while the project repo's origin is never touched. Guards the
    /// asymmetry where keying push_root on the *new* (project) scope dropped the
    /// push of the workspace deletion.
    #[tokio::test]
    async fn workspace_to_project_move_pushes_workspace_deletion_only() {
        use crate::db::DbState;
        use crate::models::{CreateAgentConfig, UpdateAgentConfig};
        use crate::orchestrator::OrchestratorBuilder;
        use crate::services::testing::TestServicesBuilder;
        use crate::storage::{LocalDb, SearchIndex};
        use std::path::Path;
        use std::sync::Arc;

        fn git(args: &[&str], dir: &Path) -> std::process::Output {
            crate::env::git()
                .args(args)
                .current_dir(dir)
                .output()
                .unwrap()
        }
        fn rev(dir: &Path, r: &str) -> String {
            String::from_utf8_lossy(&git(&["rev-parse", r], dir).stdout)
                .trim()
                .to_string()
        }
        fn branch(dir: &Path) -> String {
            String::from_utf8_lossy(&git(&["rev-parse", "--abbrev-ref", "HEAD"], dir).stdout)
                .trim()
                .to_string()
        }
        fn origin_ref(origin: &Path, branch: &str) -> Option<String> {
            let out = git(
                &[
                    "rev-parse",
                    "--verify",
                    "--quiet",
                    &format!("refs/heads/{branch}"),
                ],
                origin,
            );
            out.status
                .success()
                .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
        }
        fn init_repo(dir: &Path) {
            assert!(git(&["init", "-b", "main", "-q"], dir).status.success());
        }
        fn init_bare(dir: &Path) {
            std::fs::create_dir_all(dir).unwrap();
            assert!(git(&["init", "-b", "main", "--bare", "-q"], dir)
                .status
                .success());
        }
        fn set_origin(repo: &Path, origin: &Path) {
            assert!(
                git(&["remote", "add", "origin", origin.to_str().unwrap()], repo)
                    .status
                    .success()
            );
        }

        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();

        // Workspace repo (~/.cairn) with a bare origin.
        let config_dir = root.join("config");
        std::fs::create_dir_all(config_dir.join("agents")).unwrap();
        init_repo(&config_dir);
        let ws_origin = root.join("ws-origin.git");
        init_bare(&ws_origin);
        set_origin(&config_dir, &ws_origin);

        // Project repo with its own bare origin, to prove it is never pushed.
        let project_repo = root.join("project");
        std::fs::create_dir_all(&project_repo).unwrap();
        init_repo(&project_repo);
        let proj_origin = root.join("proj-origin.git");
        init_bare(&proj_origin);
        set_origin(&project_repo, &proj_origin);

        let db = LocalDb::open_migrated_for_test(root.join("test.db"))
            .await
            .unwrap();
        // Register the project so orch.project_path("project") resolves to its repo.
        let repo_path = project_repo.to_str().unwrap().to_string();
        db.write(move |conn| {
            let repo_path = repo_path.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                     VALUES ('project', 'default', 'Project', 'proj', ?1, 1, 1, 0)",
                    (repo_path.as_str(),),
                ).await?;
                Ok(())
            })
        }).await.unwrap();

        let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
        let services = Arc::new(TestServicesBuilder::new().build());
        let orch = OrchestratorBuilder::new(db_state, services, config_dir.clone()).build();

        orch.create_agent_config(CreateAgentConfig {
            id: "planner".to_string(),
            name: "Planner".to_string(),
            description: "Plans things".to_string(),
            prompt: "Plan.".to_string(),
            models: Vec::new(),
            workspace_id: Some("default".to_string()),
            project_id: None,
            skills: None,
            fence: None,
            sandbox: None,
            on_escape: None,
            icon: None,
        })
        .unwrap();

        // Move it into the project: the workspace file is deleted+committed in
        // `~/.cairn`, and the new project file is committed in the project repo.
        orch.update_agent_config(
            "planner",
            UpdateAgentConfig {
                project_id: Some(Some("project".to_string())),
                ..Default::default()
            },
            Some("project"),
            None,
        )
        .unwrap();

        let ws_branch = branch(&config_dir);
        let ws_head = rev(&config_dir, "HEAD");

        // The workspace deletion must reach the workspace origin. The push is a
        // detached best-effort thread, so poll briefly for it to land.
        let mut pushed = false;
        for _ in 0..120 {
            if origin_ref(&ws_origin, &ws_branch).as_deref() == Some(ws_head.as_str()) {
                pushed = true;
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        assert!(
            pushed,
            "workspace origin should advance to the deletion commit {ws_head}"
        );

        // The project origin must never receive a push: project scope is commit-only.
        let proj_branch = branch(&project_repo);
        assert!(
            origin_ref(&proj_origin, &proj_branch).is_none(),
            "project origin must not be pushed on a config scope change"
        );
    }
}
