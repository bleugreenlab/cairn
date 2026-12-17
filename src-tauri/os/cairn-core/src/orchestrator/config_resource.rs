//! Shared orchestration for workspace/project-scoped config resources.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use cairn_config::file_memo::FileMemo;
use cairn_config::library::{self, LibraryKind, LibraryRoots, Origin};

use cairn_common::identity::PrincipalRef;

use crate::config::library_roots;
use crate::config::project_source_context::ProjectSourceContext;
use crate::config::ConfigResult;
use cairn_core_base::storage::{run_db_blocking, RowExt};

use super::config_store_write::{ProjectWrite, StoreStaging};
use super::Orchestrator;

/// The layer a write into `roots` lands in: its project's, or the workspace's
/// when it has none.
pub(crate) fn scope_origin(roots: &LibraryRoots) -> Origin {
    roots.project_origin().unwrap_or(Origin::Workspace)
}

/// Refuse a staged store edit whose result the loader cannot read back as
/// the project's own `id`, before anything is committed.
pub(crate) fn check_staged<R: ConfigResource>(
    staging: &StoreStaging,
    id: &str,
) -> Result<(), String> {
    match R::get_file(staging.roots(), id)? {
        Some(file) if R::file_origin(&file).is_project() => Ok(()),
        _ => Err(format!(
            "{} `{id}` does not load from the edited project config, so it was not committed; no project config was changed.",
            title_case(R::ENTITY_TYPE)
        )),
    }
}

/// The refusal of a move between the workspace and a project that keeps its
/// definitions in a git checkout, during the operator's Settings save. The
/// workspace half would commit before the project half lands, so a landing
/// that failed would lose the definition.
fn operator_move_refusal<R: ConfigResource>(id: &str) -> String {
    format!(
        "Not saved: moving the {} `{id}` between your workspace and a project that is a git checkout isn't supported from Settings. Copy it to where you want it, then delete the original. Nothing was changed.",
        R::ENTITY_TYPE
    )
}

/// The project's own `id` as the staging copy holds it, so an edit rewrites
/// the staged file rather than the immutable view it was read from.
fn restage<R: ConfigResource>(staging: &LibraryRoots, id: &str) -> Result<R::File, String> {
    R::get_file(staging, id)?
        .filter(|file| R::file_origin(file).is_project())
        .ok_or_else(|| {
            format!(
                "{} not found in the project's config store: {id}",
                title_case(R::ENTITY_TYPE)
            )
        })
}

/// `id` as a store commit just published it, read through a freshly resolved
/// source so what a write returns comes from the new committed view rather
/// than the staging copy it was planned in.
fn committed<R: ConfigResource>(
    orch: &Orchestrator,
    project_id: Option<&str>,
    id: &str,
) -> Result<R::File, String> {
    R::get_file(&orch.library_roots(project_id)?, id)?
        .ok_or_else(|| format!("`{id}` was committed but does not resolve"))
}

/// The workspace root a workspace-scoped write for `workspace_id` targets.
fn workspace_root(orch: &Orchestrator, workspace_id: Option<&str>) -> Result<PathBuf, String> {
    match workspace_id {
        Some(ws) => orch.workspace_write_root(ws),
        None => Ok(orch.config_dir.clone()),
    }
}

async fn project_paths_from_db(
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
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

    /// The project's selected config source, resolved from its row.
    pub fn project_source_context(&self, project_id: &str) -> Result<ProjectSourceContext, String> {
        let db = &self.db.local;
        let home = &self.config_dir;
        run_db_blocking(|| ProjectSourceContext::load_in(db, home, project_id))
    }

    /// The library roots `project_id` resolves through (its selected source),
    /// or the workspace alone for `None`.
    pub fn library_roots(&self, project_id: Option<&str>) -> Result<LibraryRoots, String> {
        library_roots::load_blocking(&self.db.local, &self.config_dir, project_id)
    }

    /// [`Self::library_roots`] from async code.
    pub async fn library_roots_async(
        &self,
        project_id: Option<&str>,
    ) -> Result<LibraryRoots, String> {
        library_roots::load(&self.db.local, &self.config_dir, project_id).await
    }

    /// Every project's (id, roots), in project-list order. A project whose
    /// source cannot be resolved is left out with a warning rather than
    /// emptying every other project's listing; it never falls back to its
    /// checkout.
    pub fn all_project_library_roots(&self) -> Result<Vec<(String, LibraryRoots)>, String> {
        Ok(self
            .all_project_paths()?
            .into_iter()
            .filter_map(|(id, _)| match self.library_roots(Some(&id)) {
                Ok(roots) => Some((id, roots)),
                Err(error) => {
                    log::warn!("Skipping project {id}'s library: {error}");
                    None
                }
            })
            .collect())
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
    /// The library kind `list_files` lists, which names the layer directories
    /// a cached listing is stamped against.
    const LIBRARY_KIND: LibraryKind;
    const GET_SEARCHES_ALL_PROJECTS: bool = true;
    const UPDATE_SEARCHES_ALL_PROJECTS: bool = true;

    fn list_files(roots: &LibraryRoots) -> Result<Vec<ConfigResult<Self::File>>, String>;
    /// Files outside the library layers that `list_files` also reads, so a
    /// cached listing goes stale when one of them changes.
    fn extra_list_inputs(_config_dir: &Path) -> Vec<PathBuf> {
        Vec::new()
    }
    fn get_file(roots: &LibraryRoots, id: &str) -> Result<Option<Self::File>, String>;
    /// Write `file` into `layer`, or the layer its origin names when `layer`
    /// is `None` (a pack's own item then accepts only what that kind allows
    /// without a layer, such as an agent's pins). A pack item saved with a
    /// layer becomes a definition in that layer, in front of the pack's.
    fn save_file(
        roots: &LibraryRoots,
        file: &Self::File,
        layer: Option<&Origin>,
    ) -> Result<PathBuf, String>;
    /// Delete what `id` resolves to; returns the path that changed.
    fn delete_file(roots: &LibraryRoots, id: &str) -> Result<Option<PathBuf>, String>;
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

    /// Whether `id` is already defined in the layer whose kind directories
    /// sit directly under `layer_root`.
    fn target_exists(layer_root: &Path, id: &str) -> bool;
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

    /// Everything on disk that is `file`'s own definition: the file itself,
    /// or a package's folder. An operator save reads exactly this in when git
    /// ignores it ([`crate::config::operator_save::stage_ignored`]).
    fn package_path(file: &Self::File) -> PathBuf {
        Self::primary_path(file)
    }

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

/// The parse error each invalid config file was last warned about.
///
/// Every listing re-reads every file, so without this a broken file in the
/// workspace was warned about on every list call in every project (200 lines in
/// 89 minutes for one agent). A file is warned about once per distinct error,
/// and again only after it has loaded cleanly in between or its error changes.
/// The file stays in every `InvalidConfig` result regardless; only the log line
/// is deduplicated.
fn warned_invalid() -> MutexGuard<'static, HashMap<PathBuf, String>> {
    static WARNED: OnceLock<Mutex<HashMap<PathBuf, String>>> = OnceLock::new();
    WARNED
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

/// Warn that `path` was skipped for `error`, unless that was already said.
/// Returns whether it logged.
fn warn_invalid_once(entity_type: &str, path: &Path, error: &str) -> bool {
    {
        let mut warned = warned_invalid();
        if warned.get(path).is_some_and(|said| said == error) {
            return false;
        }
        warned.insert(path.to_path_buf(), error.to_string());
    }
    log::warn!("Skipping invalid {entity_type} config at {path:?}: {error}");
    true
}

/// Forget the warnings of files that have since loaded cleanly, so breaking
/// one again is warned about again.
fn forget_warned(loaded: &[PathBuf]) {
    let mut warned = warned_invalid();
    if warned.is_empty() {
        return;
    }
    for path in loaded {
        warned.remove(path);
    }
}

/// Log a dropped config file and record it as an `InvalidConfig`.
fn record_invalid<R: ConfigResource>(
    path: &Path,
    error: String,
    project_id: Option<String>,
    out: &mut Vec<InvalidConfig>,
) {
    warn_invalid_once(R::ENTITY_TYPE, path, &error);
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
        for result in R::list_files(&LibraryRoots::workspace(&orch.config_dir))? {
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

        for (pid, roots) in orch.all_project_library_roots()? {
            for result in R::list_files(&roots)? {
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
                        if in_project_layer(&roots, &path) {
                            record_invalid::<R>(&path, error, Some(pid.clone()), &mut invalid);
                        }
                    }
                }
            }
        }
    } else {
        // Resolve the workspace list base with the same fail-closed semantics as
        // the write path: a team-workspace `workspace_id` lists from that team's
        // machine-local clone, not the personal `~/.cairn`, so team-authored
        // configs surface under the Team Workspace scope and personal configs are
        // never mislabeled as team-scoped. `"default"` and the project-only
        // filter keep `config_dir` (workspace_write_root("default") == config_dir).
        let roots = match (workspace_id, project_id) {
            (Some(ws), None) => LibraryRoots::workspace(orch.workspace_write_root(ws)?),
            _ => orch.library_roots(project_id)?,
        };
        for result in R::list_files(&roots)? {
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
                    let is_project_err = in_project_layer(&roots, &path);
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

/// Whether `path`, a file a listing of `roots` read, is in its project layer.
fn in_project_layer(roots: &LibraryRoots, path: &Path) -> bool {
    roots
        .project
        .as_ref()
        .is_some_and(|project| path.starts_with(&project.definitions_root))
}

pub(crate) fn get_config<R: ConfigResource>(
    orch: &Orchestrator,
    id: &str,
    project_id: Option<&str>,
) -> Result<Option<R::Config>, String> {
    let now = now_timestamp();
    let workspace = LibraryRoots::workspace(&orch.config_dir);
    if let Some(pid) = project_id {
        if let Some(f) = R::get_file(&orch.library_roots(Some(pid))?, id)? {
            if R::file_is_project_scoped(&f) {
                return Ok(Some(R::to_config(f, None, Some(pid.to_string()), now)));
            }
        }
        if let Some(f) = R::get_file(&workspace, id)? {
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

    if let Some(file) = R::get_file(&workspace, id)? {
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
        for (pid, roots) in orch.all_project_library_roots()? {
            if let Some(file) = R::get_file(&roots, id)? {
                if R::file_is_project_scoped(&file) {
                    return Ok(Some(R::to_config(file, None, Some(pid), now)));
                }
            }
        }
    }

    Ok(None)
}

pub(crate) fn refuse_existing_target<R: ConfigResource>(
    project: Option<&ProjectWrite>,
    workspace_root: &Path,
    id: &str,
) -> Result<(), String> {
    let layer_root = project
        .and_then(|write| write.roots().project.as_ref())
        .map_or(workspace_root, |layer| layer.definitions_root.as_path());
    if !R::target_exists(layer_root, id) {
        return Ok(());
    }
    Err(format!(
        "{} `{id}` already exists {}; nothing was changed.",
        title_case(R::ENTITY_TYPE),
        if project.is_some() {
            "in this project"
        } else {
            "in the workspace"
        }
    ))
}

pub(crate) fn create_config<R: ConfigResource>(
    orch: &Orchestrator,
    input: R::CreateInput,
    principal: Option<&PrincipalRef>,
) -> Result<R::Config, String> {
    let (workspace_id, project_id) = R::create_input_scopes(&input);
    if workspace_id.is_none() == project_id.is_none() {
        return Err("Exactly one of workspace_id or project_id must be set".to_string());
    }

    // The workspace root a workspace-scoped create writes into: personal
    // `~/.cairn` for `"default"`, or a team's machine-local clone for a
    // team-workspace id (fail-closed). Project-scoped creates keep `config_dir`
    // as the base — the project's roots drive their on-disk location — so the
    // resolved root only diverges for a team-workspace author.
    let write_root = workspace_root(orch, workspace_id.as_deref())?;
    let project = project_id
        .as_deref()
        .map(|pid| orch.project_write(pid, principal))
        .transpose()?;
    let workspace_roots = LibraryRoots::workspace(&write_root);
    let roots = project
        .as_ref()
        .map_or(&workspace_roots, ProjectWrite::roots);
    let id = R::create_id(&input);
    refuse_existing_target::<R>(project.as_ref(), &write_root, &id)?;
    let now = now_timestamp();
    let origin = scope_origin(roots);
    let file = R::build_create_file(input, id.clone(), origin, now);
    R::check_before_save(orch, &file, project_id.as_deref())?;

    crate::config::ensure_project_config_write_allowed(
        project.as_ref().and_then(ProjectWrite::reviewed_checkout),
    )?;
    let dest_path = R::save_file(roots, &file, None)?;
    let message = config_commit_message::<R>("create", &id);
    let file = match project {
        Some(ProjectWrite::Store(staging)) => {
            check_staged::<R>(&staging, &id)?;
            staging.commit(orch, &message)?;
            committed::<R>(orch, project_id.as_deref(), &id)?
        }
        // The operator's save commits its staged copy once this returns.
        Some(ProjectWrite::Operator { .. }) => file,
        // Offer the resolved write root as the push target; commit_and_maybe_push
        // only pushes when that repo actually received one of these commits AND
        // has a remote, so a project-scoped create and a personal-workspace
        // create stay commit-only while a team-workspace create pushes the
        // shared config repo.
        _ => {
            crate::config::commit_and_maybe_push(
                &R::stage_paths(&write_root, &dest_path),
                &message,
                Some(write_root.as_path()),
            );
            file
        }
    };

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
    principal: Option<&PrincipalRef>,
) -> Result<R::Config, String> {
    let (existing, existing_project) =
        find_for_update::<R>(orch, id, target_project_id, workspace_id)?;
    if let Some(layer) = target_layer {
        return save_pack_item_in_layer::<R>(
            orch,
            id,
            existing,
            input,
            target_project_id,
            workspace_id,
            layer,
            principal,
        );
    }
    let (new_is_project_scoped, new_project_id) =
        R::update_scope(&existing, &input, target_project_id);
    let scope_changing = new_is_project_scoped != R::file_is_project_scoped(&existing);

    let target_pid: Option<String> = if new_is_project_scoped {
        match new_project_id.as_deref().or(target_project_id) {
            Some(pid) => Some(pid.to_string()),
            None if scope_changing => {
                return Err("Project ID required when changing to project scope".to_string())
            }
            None => None,
        }
    } else {
        None
    };
    let project = target_pid
        .as_deref()
        .map(|pid| orch.project_write(pid, principal))
        .transpose()?;

    // A project definition held in a config store is edited in a staged copy:
    // the target's own staging when it stays in that project, else a staging
    // of the store it is leaving, committed alongside.
    let existing_is_project = R::file_origin(&existing).is_project();
    let mut source: Option<StoreStaging> = None;
    let existing = match (existing_is_project, existing_project.as_deref(), &project) {
        (true, Some(pid), Some(ProjectWrite::Store(staging)))
            if target_pid.as_deref() == Some(pid) =>
        {
            restage::<R>(staging.roots(), id)?
        }
        (true, Some(pid), Some(ProjectWrite::Operator { roots, .. }))
            if target_pid.as_deref() == Some(pid) =>
        {
            crate::config::operator_save::stage_ignored(&R::package_path(&existing))?;
            restage::<R>(roots, id)?
        }
        (true, Some(pid), _) if target_pid.as_deref() != Some(pid) => {
            match orch.project_write(pid, principal)? {
                ProjectWrite::Store(staging) => {
                    let staged = restage::<R>(staging.roots(), id)?;
                    source = Some(staging);
                    staged
                }
                ProjectWrite::Operator { .. } => return Err(operator_move_refusal::<R>(id)),
                ProjectWrite::InTree(_) => existing,
            }
        }
        _ => existing,
    };

    // The workspace root a workspace-scoped update writes into. Project-scoped
    // updates keep `config_dir` as the base (the project's roots drive their
    // location); a team-workspace update resolves the team clone, fail-closed.
    let write_base: PathBuf = if new_is_project_scoped {
        orch.config_dir.clone()
    } else {
        workspace_root(orch, workspace_id)?
    };
    let workspace_roots = LibraryRoots::workspace(&write_base);
    let roots = project
        .as_ref()
        .map_or(&workspace_roots, ProjectWrite::roots);

    // Moves that cannot be made atomic are refused before any effect: a
    // definition held in one project's store cannot move into a project
    // (two stores, or a store and a checkout, commit separately), and a move
    // out of a store never replaces a workspace definition, so the only
    // rollback a refused store commit needs is removing the copy made here.
    let moves_source = scope_changing && R::file_origin(&existing).pack_id().is_none();
    if moves_source && project.as_ref().is_some_and(ProjectWrite::is_operator_save) {
        return Err(operator_move_refusal::<R>(id));
    }
    if source.is_some() && project.is_some() {
        return Err(format!(
            "{} `{id}` is held in another project's config store; moving a definition between projects is not supported. Nothing was changed.",
            title_case(R::ENTITY_TYPE)
        ));
    }
    if source.is_some() && moves_source && R::target_exists(&write_base, id) {
        return Err(format!(
            "{} `{id}` already exists in the workspace; moving the project's definition there would replace it. Nothing was changed.",
            title_case(R::ENTITY_TYPE)
        ));
    }

    let now = now_timestamp();
    let new_origin = if scope_changing {
        scope_origin(roots)
    } else {
        R::file_origin(&existing)
    };
    crate::config::ensure_project_config_write_allowed(
        project.as_ref().and_then(ProjectWrite::reviewed_checkout),
    )?;
    if existing_is_project {
        library_roots::refuse_store_view_path(&orch.config_dir, &R::primary_path(&existing))?;
        crate::config::operator_save::ensure_write_allowed(R::primary_path(&existing).parent())?;
    }
    let mut file = R::build_update_file(&existing, input, id, new_origin, scope_changing, now);
    R::check_before_save(orch, &file, new_project_id.as_deref())?;
    let dest_path = R::save_file(roots, &file, None)?;

    let message = config_commit_message::<R>("update", id);
    match (project, source) {
        // The operator's save commits its staged copy once this returns; a
        // move was refused above.
        (Some(ProjectWrite::Operator { .. }), _) => {}
        (Some(ProjectWrite::Store(target)), _) => {
            // Into a store: the package travels with the staged copy, and the
            // workspace original is removed only after the store commit, so a
            // refused commit loses nothing.
            if moves_source {
                R::post_save_copy(&existing, &dest_path)?;
            }
            check_staged::<R>(&target, id)?;
            target.commit(orch, &message)?;
            file = committed::<R>(orch, target_pid.as_deref(), id)?;
            if moves_source {
                let source_root = workspace_root(orch, workspace_id)?;
                match R::delete_file(&LibraryRoots::workspace(&source_root), id) {
                    Ok(Some(changed)) => crate::config::commit_and_maybe_push(
                        &R::stage_paths(&source_root, &changed),
                        &message,
                        Some(source_root.as_path()),
                    ),
                    Ok(None) => {}
                    Err(error) => {
                        return Err(format!(
                            "{} `{id}` was committed to the project's config store, but its workspace original could not be removed ({error}); both copies now exist, so remove the workspace one by hand.",
                            title_case(R::ENTITY_TYPE)
                        ))
                    }
                }
            }
        }
        (_, Some(source)) => {
            // An edit of a store definition found without its project, or a
            // move out of a store into the workspace. A move copies the
            // package fallibly into the workspace copy (checked absent above),
            // confirms that copy loads, and only then deletes the staged
            // original; any failure before the store commit takes the
            // workspace copy back and leaves the store unchanged.
            let prepared = if moves_source {
                (|| {
                    R::post_save_copy(&existing, &dest_path)?;
                    match R::get_file(&workspace_roots, id)? {
                        Some(copy) if matches!(R::file_origin(&copy), Origin::Workspace) => {}
                        _ => return Err(format!("the workspace copy of `{id}` does not load")),
                    }
                    R::delete_file(source.roots(), id)?;
                    Ok(())
                })()
            } else {
                Ok(())
            };
            if let Err(error) = prepared.and_then(|()| source.commit(orch, &message).map(drop)) {
                if moves_source {
                    if let Err(undo) = R::delete_file(&workspace_roots, id) {
                        return Err(format!(
                            "{error}. The new workspace copy of `{id}` could not be taken back ({undo}) and remains beside the unchanged project definition."
                        ));
                    }
                }
                return Err(error);
            }
            if moves_source {
                crate::config::commit_and_maybe_push(
                    &R::stage_paths(&write_base, &dest_path),
                    &message,
                    Some(write_base.as_path()),
                );
            }
        }
        (_, None) => {
            let mut commit_targets = R::stage_paths(&write_base, &dest_path);
            if moves_source {
                R::cleanup_after_scope_change(&existing, &dest_path);
                // The old-scope file was just removed; stage that path too so its
                // deletion commits in whichever repo (workspace or project) held it.
                commit_targets.extend(R::stage_paths(&write_base, &R::primary_path(&existing)));
            }
            // Offer the resolved write root as the push target: a team-workspace
            // update pushes the shared config repo, while personal-workspace and
            // project updates stay commit-only. commit_and_maybe_push pushes only
            // if that repo actually committed AND has a remote.
            crate::config::commit_and_maybe_push(
                &commit_targets,
                &message,
                Some(write_base.as_path()),
            );
        }
    }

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
#[allow(clippy::too_many_arguments)]
fn save_pack_item_in_layer<R: ConfigResource>(
    orch: &Orchestrator,
    id: &str,
    existing: R::File,
    input: R::UpdateInput,
    target_project_id: Option<&str>,
    workspace_id: Option<&str>,
    layer: &str,
    principal: Option<&PrincipalRef>,
) -> Result<R::Config, String> {
    let existing_origin = R::file_origin(&existing);
    if existing_origin.pack_id().is_none() {
        return Err(format!(
            "`{id}` is already your {} definition; a layer is chosen only when saving over a pack's item",
            existing_origin.label()
        ));
    }
    let (project, project_id) = match layer {
        "workspace" => (None, None),
        "project" => {
            let pid =
                target_project_id.ok_or("Saving as this project's definition needs the project")?;
            (
                Some(orch.project_write(pid, principal)?),
                Some(pid.to_string()),
            )
        }
        other => {
            return Err(format!(
                "unknown layer `{other}`: save as `workspace` or `project`"
            ))
        }
    };
    let write_base = match project {
        None => workspace_root(orch, workspace_id)?,
        Some(_) => orch.config_dir.clone(),
    };
    let workspace_roots = LibraryRoots::workspace(&write_base);
    let roots = project
        .as_ref()
        .map_or(&workspace_roots, ProjectWrite::roots);
    let origin = scope_origin(roots);
    let now = now_timestamp();
    let file = R::build_update_file(&existing, input, id, existing_origin, false, now);
    R::check_before_save(orch, &file, project_id.as_deref())?;
    crate::config::ensure_project_config_write_allowed(
        project.as_ref().and_then(ProjectWrite::reviewed_checkout),
    )?;
    let dest_path = R::save_file(roots, &file, Some(&origin))?;
    let message = config_commit_message::<R>("update", id);
    // An operator save's copy is real only once the save finishes, so what it
    // saved is read back from the staged copy.
    let staged_roots = project
        .as_ref()
        .filter(|project| project.is_operator_save())
        .map(|project| project.roots().clone());
    match project {
        Some(ProjectWrite::Store(staging)) => {
            check_staged::<R>(&staging, id)?;
            staging.commit(orch, &message)?;
        }
        Some(ProjectWrite::Operator { .. }) => {}
        _ => crate::config::commit_and_maybe_push(
            &R::stage_paths(&write_base, &dest_path),
            &message,
            Some(write_base.as_path()),
        ),
    }
    emit_config_change::<R>(orch, "modified", id);
    emit_db_change::<R>(orch, "update");
    let read_roots = match staged_roots {
        Some(roots) => roots,
        None => orch.library_roots(project_id.as_deref())?,
    };
    let saved = R::get_file(&read_roots, id)?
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
    principal: Option<&PrincipalRef>,
) -> Result<(), String> {
    // Capture the on-disk path before deleting so we can stage exactly it. A
    // project-scoped delete reads/writes under `config_dir` + the project's
    // roots; a workspace-scoped delete targets the resolved workspace root
    // (personal `~/.cairn` or a team clone), which is also its commit/push root.
    let (delete_root, project) = match project_id {
        Some(pid) => (
            orch.config_dir.clone(),
            Some(orch.project_write(pid, principal)?),
        ),
        None => (workspace_root(orch, workspace_id)?, None),
    };
    let workspace_roots = LibraryRoots::workspace(&delete_root);
    let roots = project
        .as_ref()
        .map_or(&workspace_roots, ProjectWrite::roots);
    // A project definition git ignores is read into the operator's save before
    // the staged roots resolve the id, so they find it rather than reaching
    // past it to a same-named definition in another layer.
    if let (Some(pid), Some(ProjectWrite::Operator { .. })) = (project_id, &project) {
        if let Some(real) = R::get_file(&orch.library_roots(Some(pid))?, id)? {
            if R::file_origin(&real).is_project() {
                crate::config::operator_save::stage_ignored(&R::package_path(&real))?;
            }
        }
    }
    let existing_is_project = match R::get_file(roots, id)? {
        Some(existing) if R::file_origin(&existing).is_project() => {
            crate::config::operator_save::ensure_write_allowed(
                R::primary_path(&existing).parent(),
            )?;
            true
        }
        _ => false,
    };
    if let Some(changed) = R::delete_file(roots, id)? {
        let message = config_commit_message::<R>("delete", id);
        match project {
            Some(ProjectWrite::Store(staging)) if existing_is_project => {
                staging.commit(orch, &message)?;
            }
            // The operator's save commits its staged copy once this returns.
            Some(ProjectWrite::Operator { .. }) if existing_is_project => {}
            _ => crate::config::commit_and_maybe_push(
                &R::stage_paths(&delete_root, &changed),
                &message,
                Some(delete_root.as_path()),
            ),
        }
    }

    emit_config_change::<R>(orch, "removed", id);
    emit_db_change::<R>(orch, "delete");

    Ok(())
}

/// Move a project's legacy `config_disables` rows for agents, skills and
/// recipes into its `contextualPackages` policy, once per project per process.
///
/// Nothing writes those rows any more (disabling an inherited agent, skill or
/// recipe edits the project's settings), so once a project has migrated there
/// is nothing left for a later call to find. Remembering that keeps the
/// `config_disables` query off every context listing and session launch.
pub(crate) fn migrate_contextual_disables_blocking(
    orch: &Orchestrator,
    project_id: &str,
    source: &ProjectSourceContext,
) -> Result<usize, String> {
    let cache = &orch.context_lists;
    if cache.migrated_lock().contains(project_id) {
        return Ok(0);
    }
    #[cfg(test)]
    cache.migrations.fetch_add(1, Ordering::Relaxed);
    let db = &orch.db.local;
    let moved = run_db_blocking(|| {
        crate::config_disables::migrate_contextual_disables(db, project_id, source)
    })?;
    cache.migrated_lock().insert(project_id.to_string());
    Ok(moved)
}

/// What a context listing is kept under: the resource kind, the project, the
/// project's trust and layer key as the resolver sees them, and its definitions
/// root. Trust lives in memory rather than in a file, so it is part of the key
/// instead of a stamp; a store-backed project's root names the commit its view
/// was published for, so a store commit is a new key.
type ContextListKey = (&'static str, String, bool, String, PathBuf);

/// A context listing that misses the cache and takes at least this long is
/// logged at Info with its phases; a faster one at Debug.
const SLOW_CONTEXT_LIST: Duration = Duration::from_millis(250);

/// The resolved `list_*_for_context` answers, per resource kind and project.
///
/// A listing walks the project, workspace and every installed pack directory
/// and parses every definition, which the pickers and trigger evaluation asked
/// for many times a minute. Each answer is kept until a stat of one of the
/// paths it was read from changes ([`library::list_inputs`], the resource's
/// [`ConfigResource::extra_list_inputs`], an in-tree project's
/// `.cairn/config.yaml` and the pack install records the contextual policy
/// reads), or the project's trust or definitions root changes. So every way a
/// definition moves invalidates it by construction: a save through Cairn, a
/// pin, a pack install, a trust grant, a hand edit, a `git` merge into the
/// checkout, or a commit to the project's config store. A file modified within
/// [`cairn_config::file_memo::STAMP_SETTLE`] is read afresh until it settles.
///
/// An in-tree project's source (its checkout) is a database fact rather than a
/// file. It is kept here too and forgotten whenever a `projects` row changes,
/// which the post-commit `db-change` decorator
/// (`generation_cache::ProjectionInvalidatingEmitter`) reports. A store-backed
/// source pins the store's current commit, which moves without a row change,
/// so it is resolved afresh on every listing and never kept.
#[derive(Default)]
pub(crate) struct ContextListCache {
    sources: Mutex<HashMap<String, ProjectSourceContext>>,
    /// Advanced on every forget, so a lookup that raced one is not kept.
    sources_generation: AtomicU64,
    /// Projects whose legacy contextual disables this process has migrated.
    migrated: Mutex<HashSet<String>>,
    lists: FileMemo<ContextListKey, Arc<dyn Any + Send + Sync>>,
    #[cfg(test)]
    source_lookups: AtomicU64,
    #[cfg(test)]
    migrations: AtomicU64,
}

impl ContextListCache {
    /// A `projects` row changed: a checkout or source may have moved, or a
    /// project gone.
    pub(crate) fn forget_project_sources(&self) {
        let mut sources = lock(&self.sources);
        self.sources_generation.fetch_add(1, Ordering::AcqRel);
        sources.clear();
    }

    fn source(
        &self,
        orch: &Orchestrator,
        project_id: &str,
    ) -> Result<ProjectSourceContext, String> {
        let generation = {
            let sources = lock(&self.sources);
            if let Some(source) = sources.get(project_id) {
                return Ok(source.clone());
            }
            self.sources_generation.load(Ordering::Acquire)
        };
        #[cfg(test)]
        self.source_lookups.fetch_add(1, Ordering::Relaxed);
        let source = orch.project_source_context(project_id)?;
        if !source.is_workspace() {
            let mut sources = lock(&self.sources);
            if self.sources_generation.load(Ordering::Acquire) == generation {
                sources.insert(project_id.to_string(), source.clone());
            }
        }
        Ok(source)
    }

    fn migrated_lock(&self) -> MutexGuard<'_, HashSet<String>> {
        lock(&self.migrated)
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Every definition of `R` in force for `project_id` (the project's own
/// shadowing the workspace's and the packs'), narrowed by the project's
/// contextual package policy and sorted by name. Served from
/// [`ContextListCache`] while nothing it was read from has changed.
pub(crate) fn list_for_context<R>(
    orch: &Orchestrator,
    project_id: &str,
) -> Result<Vec<R::Config>, String>
where
    R: ConfigResource,
    R::Config: Clone + Send + Sync + 'static,
{
    let started = Instant::now();
    let cache = &orch.context_lists;
    let source = cache.source(orch, project_id)?;
    migrate_contextual_disables_blocking(orch, project_id, &source)?;
    let roots = library_roots::roots(&orch.config_dir, Some(&source));
    let resolved = started.elapsed();

    let layer = library_roots::project_layer(&source);
    let mut inputs = library::list_inputs(&roots, R::LIBRARY_KIND);
    inputs.extend(R::extra_list_inputs(&orch.config_dir));
    // A store-backed project's config.yaml is inside its committed view, whose
    // root is part of the key.
    if !source.is_workspace() {
        inputs.push(crate::config::project_source::live_config_path(
            &source.checkout,
        ));
    }
    // The contextual policy names packs by the locks under the personal home
    // (`load_contextual_packages`), which is `config_dir` outside tests.
    inputs.extend(library::pack_install_inputs(
        &cairn_common::paths::cairn_home(),
    ));
    let stamped = started.elapsed();

    let key = (
        R::ENTITY_TYPE,
        project_id.to_string(),
        layer.trust.is_trusted(),
        layer.key,
        layer.definitions_root,
    );
    let listed = cache.lists.get(key, &inputs, || {
        let configs = compute_context_list::<R>(project_id, &roots, &source)?;
        let total = started.elapsed();
        let level = if total >= SLOW_CONTEXT_LIST {
            log::Level::Info
        } else {
            log::Level::Debug
        };
        log::log!(
            level,
            "context list computed kind={} project={project_id} configs={} inputs={} resolve_ms={} stamp_ms={} total_ms={}",
            R::ENTITY_TYPE,
            configs.len(),
            inputs.len(),
            resolved.as_millis(),
            (stamped - resolved).as_millis(),
            total.as_millis(),
        );
        Ok::<_, String>(Arc::new(configs) as Arc<dyn Any + Send + Sync>)
    })?;
    listed
        .downcast_ref::<Vec<R::Config>>()
        .cloned()
        .ok_or_else(|| format!("cached {} context list has the wrong type", R::ENTITY_TYPE))
}

/// One walk over the project's roots: the project's definitions where it is
/// trusted, else the workspace's and the packs'. Every definition carries the
/// scope it came from, so the workspace layer needs no walk of its own.
fn compute_context_list<R: ConfigResource>(
    project_id: &str,
    roots: &LibraryRoots,
    source: &ProjectSourceContext,
) -> Result<Vec<R::Config>, String> {
    let walk = Instant::now();
    let files = R::list_files(roots)?;
    let walk_ms = walk.elapsed().as_millis();

    let now = now_timestamp();
    let mut loaded = Vec::new();
    let mut listed = Vec::new();
    for result in files {
        match result {
            ConfigResult::Ok(file) => {
                loaded.push(R::primary_path(&file));
                let bundles = R::file_bundles(&file).to_vec();
                let config = if R::file_is_project_scoped(&file) {
                    R::to_config(file, None, Some(project_id.to_string()), now)
                } else {
                    R::to_config(file, Some("default".to_string()), None, now)
                };
                listed.push((config, bundles));
            }
            ConfigResult::Err { path, error } => {
                warn_invalid_once(R::ENTITY_TYPE, &path, &error);
            }
        }
    }
    forget_warned(&loaded);

    let policy_started = Instant::now();
    let policy = library_roots::contextual_packages(Some(source));
    let mut configs: Vec<R::Config> = listed
        .into_iter()
        .filter_map(|(config, bundles)| {
            policy
                .is_selected(R::package_kind(), &R::config_id(&config), &bundles)
                .then_some(config)
        })
        .collect();
    sort_configs::<R>(&mut configs);
    log::debug!(
        "context list phases kind={} project={project_id} list_files_ms={walk_ms} policy_ms={}",
        R::ENTITY_TYPE,
        policy_started.elapsed().as_millis()
    );
    Ok(configs)
}

/// The definition an update edits, and the project whose roots resolved it
/// (`None` when it was found in the workspace).
fn find_for_update<R: ConfigResource>(
    orch: &Orchestrator,
    id: &str,
    target_project_id: Option<&str>,
    workspace_id: Option<&str>,
) -> Result<(R::File, Option<String>), String> {
    if let Some(pid) = target_project_id {
        return R::get_file(&orch.library_roots(Some(pid))?, id)?
            .map(|file| (file, Some(pid.to_string())))
            .ok_or_else(|| format!("{} not found: {}", title_case(R::ENTITY_TYPE), id));
    }

    // Workspace-scoped: read from the resolved workspace root — personal
    // `~/.cairn` for `"default"`/`None`, or a team's machine-local clone for a
    // team-workspace id — so a team-authored config is found for editing.
    let ws_root = match workspace_id {
        Some(ws) => orch.workspace_write_root(ws)?,
        None => orch.config_dir.clone(),
    };
    if let Some(file) = R::get_file(&LibraryRoots::workspace(&ws_root), id)? {
        return Ok((file, None));
    }

    if R::UPDATE_SEARCHES_ALL_PROJECTS {
        for (pid, roots) in orch.all_project_library_roots()? {
            if let Some(file) = R::get_file(&roots, id)? {
                return Ok((file, Some(pid)));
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
    principal: Option<&PrincipalRef>,
) -> Result<R::Config, String> {
    // get_file resolves project-first-then-workspace, so an inherited workspace
    // source is found when the source project hasn't redefined it.
    let source = R::get_file(&orch.library_roots(source_project_id)?, source_id)?
        .ok_or_else(|| format!("{} not found: {}", title_case(R::ENTITY_TYPE), source_id))?;

    // Resolve the target's on-disk base and scope. A project target writes
    // through the project's selected source; a workspace target writes into the
    // resolved workspace root — personal `~/.cairn` for `"default"`/`None` or a
    // team's machine-local clone (fail-closed) for a team-workspace id.
    let (save_base, project, workspace_id, project_id_string) = match target_project_id {
        Some(pid) => (
            orch.config_dir.clone(),
            Some(orch.project_write(pid, principal)?),
            None,
            Some(pid.to_string()),
        ),
        None => {
            let ws = target_workspace_id.unwrap_or("default");
            (
                orch.workspace_write_root(ws)?,
                None,
                Some(ws.to_string()),
                None,
            )
        }
    };
    let workspace_roots = LibraryRoots::workspace(&save_base);
    let roots = project
        .as_ref()
        .map_or(&workspace_roots, ProjectWrite::roots);

    refuse_existing_target::<R>(project.as_ref(), &save_base, target_id)?;

    let now = now_timestamp();
    let origin = scope_origin(roots);
    let file = R::build_scoped_copy(
        &source,
        target_id,
        origin,
        workspace_id.clone(),
        project_id_string.clone(),
        now,
    );
    crate::config::ensure_project_config_write_allowed(
        project.as_ref().and_then(ProjectWrite::reviewed_checkout),
    )?;
    let dest_path = R::save_file(roots, &file, None)?;
    R::post_save_copy(&source, &dest_path)?;
    let message = config_commit_message::<R>("create", target_id);
    let file = match project {
        Some(ProjectWrite::Store(staging)) => {
            check_staged::<R>(&staging, target_id)?;
            staging.commit(orch, &message)?;
            committed::<R>(orch, project_id_string.as_deref(), target_id)?
        }
        // The operator's save commits its staged copy once this returns.
        Some(ProjectWrite::Operator { .. }) => file,
        _ => {
            crate::config::commit_and_maybe_push(
                &R::stage_paths(&save_base, &dest_path),
                &message,
                Some(save_base.as_path()),
            );
            file
        }
    };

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
    use cairn_core_base::storage::LocalDb;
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
        use crate::models::{CreateAgentConfig, UpdateAgentConfig};
        use crate::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{LocalDb, SearchIndex};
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
        let orch = OrchestratorBuilder::new(
            db_state,
            services,
            config_dir.clone(),
            crate::surface_testing::surface_ports(),
        )
        .build();

        orch.create_agent_config(
            CreateAgentConfig {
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
            },
            None,
        )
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
            None,
        )
        .unwrap();
        assert!(porcelain(&config_dir).contains("settings.yaml"));

        orch.delete_agent_config("planner", None, None, None)
            .unwrap();
        let status = porcelain(&config_dir);
        assert!(
            status.contains("settings.yaml") && !status.contains("planner.md"),
            "delete should commit only the agent file: {status:?}"
        );
    }

    /// Refusing a move into a versioned project preserves the workspace source.
    #[tokio::test]
    async fn workspace_to_project_move_refuses_without_changing_either_side() {
        use crate::models::{CreateAgentConfig, UpdateAgentConfig};
        use crate::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{LocalDb, SearchIndex};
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
        // Register the project so its selected source resolves to this checkout.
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
        let orch = OrchestratorBuilder::new(
            db_state,
            services,
            config_dir.clone(),
            crate::surface_testing::surface_ports(),
        )
        .build();

        orch.create_agent_config(
            CreateAgentConfig {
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
            },
            None,
        )
        .unwrap();

        let source = config_dir.join("agents/planner.md");
        let original = std::fs::read(&source).unwrap();
        let ws_head = rev(&config_dir, "HEAD");
        // The source creation pushes asynchronously; settle it before measuring the move.
        for _ in 0..120 {
            if origin_ref(&ws_origin, "main").as_deref() == Some(ws_head.as_str()) {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        assert_eq!(
            origin_ref(&ws_origin, "main").as_deref(),
            Some(ws_head.as_str())
        );
        let ws_origin_before = origin_ref(&ws_origin, "main");
        let error = orch
            .update_agent_config(
                "planner",
                UpdateAgentConfig {
                    project_id: Some(Some("project".to_string())),
                    ..Default::default()
                },
                Some("project"),
                None,
                None,
            )
            .unwrap_err();
        assert!(error.to_string().contains("reviewed branch"), "{error}");
        assert_eq!(std::fs::read(&source).unwrap(), original);
        assert!(!project_repo.join(".cairn/agents/planner.md").exists());
        assert_eq!(rev(&config_dir, "HEAD"), ws_head);
        assert!(!git(&["rev-parse", "--verify", "HEAD"], &project_repo)
            .status
            .success());
        assert_eq!(origin_ref(&ws_origin, "main"), ws_origin_before);
        assert!(origin_ref(&proj_origin, "main").is_none());
    }

    mod context_lists {
        use super::super::{forget_warned, warn_invalid_once};
        use crate::config::library::{test_support, trust, LibraryKind, ProjectTrust};
        use crate::models::CreateAgentConfig;
        use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{LocalDb, SearchIndex};
        use std::path::{Path, PathBuf};
        use std::sync::atomic::Ordering;
        use std::sync::Arc;

        const AGENT: &str = "---\nname: Planner\ndescription: plans\ntools: Read\n---\n\nprompt";

        struct Fixture {
            _temp: tempfile::TempDir,
            config_dir: PathBuf,
            project: PathBuf,
            orch: Orchestrator,
        }

        impl Fixture {
            /// A workspace agent and skill, a trusted project `p1` with its
            /// own agent, and an orchestrator over them.
            async fn new() -> Self {
                let temp = tempfile::tempdir().unwrap();
                let config_dir = temp.path().join("config");
                let project = temp.path().join("project");
                test_support::write_item(&config_dir, LibraryKind::Agent, "planner", AGENT);
                test_support::write_item(
                    &config_dir,
                    LibraryKind::Skill,
                    "writer",
                    "---\nname: writer\ndescription: Writes\n---\n\nWrite.",
                );
                test_support::write_item(
                    &test_support::project_root(&project),
                    LibraryKind::Agent,
                    "local",
                    &AGENT.replace("Planner", "Local"),
                );

                let db = LocalDb::open_migrated_for_test(temp.path().join("test.db"))
                    .await
                    .unwrap();
                let repo_path = project.to_string_lossy().into_owned();
                db.write(move |conn| {
                    let repo_path = repo_path.clone();
                    Box::pin(async move {
                        conn.execute(
                            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace)
                             VALUES ('p1', 'default', 'Proj', 'proj', ?1, 1, 1, 0)",
                            (repo_path.as_str(),),
                        )
                        .await?;
                        Ok(())
                    })
                })
                .await
                .unwrap();
                crate::config::trust_for_test(&project, "proj");

                let search =
                    Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap());
                let db = Arc::new(DbState::new(Arc::new(db), search));
                let services = Arc::new(TestServicesBuilder::new().build());
                let orch = OrchestratorBuilder::new(
                    db,
                    services,
                    config_dir.clone(),
                    crate::surface_testing::surface_ports(),
                )
                .build();
                Self {
                    _temp: temp,
                    config_dir,
                    project,
                    orch,
                }
            }

            /// Backdate everything past the stamp settle window, so what is
            /// read next is kept rather than treated as racily clean.
            fn settle(&self) {
                let old = filetime::FileTime::from_system_time(
                    std::time::SystemTime::now() - std::time::Duration::from_secs(3600),
                );
                for root in [&self.config_dir, &self.project] {
                    for path in walk(root) {
                        filetime::set_file_mtime(&path, old).unwrap();
                    }
                }
            }

            fn agent_ids(&self) -> Vec<String> {
                self.orch
                    .list_agents_for_context("p1")
                    .unwrap()
                    .into_iter()
                    .map(|agent| agent.id)
                    .collect()
            }

            fn fills(&self) -> u64 {
                self.orch.context_lists.lists.fills()
            }

            /// Settle, then read the agents twice: the first read fills and the
            /// second is served kept, so the change that follows has a kept
            /// listing to invalidate.
            fn warm(&self) {
                self.settle();
                self.agent_ids();
                let filled = self.fills();
                self.agent_ids();
                assert_eq!(self.fills(), filled, "a settled listing is kept");
            }
        }

        fn walk(root: &Path) -> Vec<PathBuf> {
            let mut paths = vec![root.to_path_buf()];
            if root.is_dir() {
                for entry in std::fs::read_dir(root).unwrap().flatten() {
                    paths.extend(walk(&entry.path()));
                }
            }
            paths
        }

        /// Repeat listings are served without walking the library again,
        /// without resolving the project's checkout again, and without
        /// querying for legacy disables again.
        #[tokio::test]
        async fn repeat_listings_do_no_work_until_a_projects_row_changes() {
            let f = Fixture::new().await;
            f.settle();
            for _ in 0..3 {
                assert_eq!(f.agent_ids(), ["local", "planner"]);
                assert_eq!(f.orch.list_skills_for_context("p1").unwrap().len(), 1);
            }
            let cache = &f.orch.context_lists;
            assert_eq!(f.fills(), 2, "one walk per kind");
            assert_eq!(cache.source_lookups.load(Ordering::Relaxed), 1);
            assert_eq!(cache.migrations.load(Ordering::Relaxed), 1);

            // A projects row may have moved the checkout or source, so the
            // source is looked up again. Nothing the listing read changed, so it is not
            // walked again, and the project stays migrated.
            f.orch
                .services
                .emitter
                .emit(
                    "db-change",
                    serde_json::json!({"table": "projects", "action": "update"}),
                )
                .unwrap();
            assert_eq!(f.agent_ids(), ["local", "planner"]);
            assert_eq!(cache.source_lookups.load(Ordering::Relaxed), 2);
            assert_eq!(f.fills(), 2);
            assert_eq!(cache.migrations.load(Ordering::Relaxed), 1);
        }

        /// Every way a definition in a project's context can move reaches the
        /// next listing, through Cairn or around it.
        #[tokio::test]
        async fn every_change_to_a_listing_input_reaches_the_next_listing() {
            let f = Fixture::new().await;

            f.warm();
            f.orch
                .create_agent_config(
                    CreateAgentConfig {
                        id: "helper".to_string(),
                        name: "Helper".to_string(),
                        description: "Helps".to_string(),
                        prompt: "Help.".to_string(),
                        models: Vec::new(),
                        workspace_id: Some("default".to_string()),
                        project_id: None,
                        skills: None,
                        fence: None,
                        sandbox: None,
                        on_escape: None,
                        icon: None,
                    },
                    None,
                )
                .unwrap();
            assert!(f.agent_ids().contains(&"helper".to_string()), "created");

            f.warm();
            f.orch
                .delete_agent_config("helper", None, Some("default"), None)
                .unwrap();
            assert!(!f.agent_ids().contains(&"helper".to_string()), "deleted");

            f.warm();
            std::fs::write(
                cairn_config::agent_pins::pins_path(&f.config_dir),
                "agents:\n  planner:\n    icon: rocket\n",
            )
            .unwrap();
            let planner = f
                .orch
                .list_agents_for_context("p1")
                .unwrap()
                .into_iter()
                .find(|agent| agent.id == "planner")
                .unwrap();
            assert_eq!(planner.icon.as_deref(), Some("rocket"), "pinned");

            f.warm();
            let source = crate::config::project_source::ProjectConfigSource::InTree {
                checkout: &f.project,
            };
            let mut settings =
                crate::config::project_settings::load_project_settings_read_only(&source);
            settings
                .contextual_packages
                .get_or_insert_default()
                .disable(crate::config::contextual_packages::ContextualPackageRef {
                    kind: crate::config::contextual_packages::ContextualPackageKind::Agent,
                    id: "planner".to_string(),
                });
            crate::config::project_settings::save_project_settings(&source, &settings).unwrap();
            assert_eq!(f.agent_ids(), ["local"], "disabled by the project");

            f.warm();
            test_support::install_pack_lock(&f.config_dir, "extras", &[]);
            test_support::write_item(
                &test_support::pack_root(&f.config_dir, "extras"),
                LibraryKind::Agent,
                "packer",
                &AGENT.replace("Planner", "Packer"),
            );
            assert_eq!(f.agent_ids(), ["local", "packer"], "installed by a pack");

            f.warm();
            trust::set(&f.project, "proj", ProjectTrust::Untrusted);
            assert_eq!(f.agent_ids(), ["packer"], "trust revoked");
            trust::set(&f.project, "proj", ProjectTrust::Trusted);
            assert_eq!(f.agent_ids(), ["local", "packer"], "trust granted");

            f.warm();
            test_support::write_item(
                &test_support::project_root(&f.project),
                LibraryKind::Agent,
                "local",
                &AGENT.replace("Planner", "Zeta"),
            );
            let names: Vec<String> = f
                .orch
                .list_agents_for_context("p1")
                .unwrap()
                .into_iter()
                .map(|agent| agent.name)
                .collect();
            assert_eq!(names, ["Packer", "Zeta"], "edited by hand");
        }

        #[test]
        fn an_invalid_config_is_warned_about_once_per_error() {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("agents").join("broken.md");
            assert!(warn_invalid_once("agent", &path, "bad frontmatter"));
            assert!(!warn_invalid_once("agent", &path, "bad frontmatter"));
            assert!(
                warn_invalid_once("agent", &path, "another error"),
                "a new error is news"
            );
            forget_warned(std::slice::from_ref(&path));
            assert!(
                warn_invalid_once("agent", &path, "another error"),
                "breaking a file that loaded cleanly is news again"
            );
        }

        /// A broken file is warned about once however often it is listed, and
        /// stays in every invalid-config answer.
        #[tokio::test]
        async fn a_broken_agent_is_reported_every_time_and_warned_once() {
            let f = Fixture::new().await;
            let broken = test_support::write_item(
                &f.config_dir,
                LibraryKind::Agent,
                "broken",
                "---\nname: [unclosed\n---\n",
            );
            let mut errors = Vec::new();
            for _ in 0..3 {
                assert_eq!(f.agent_ids(), ["local", "planner"]);
                let invalid = f
                    .orch
                    .list_invalid_configs(None, Some("p1"), Some("agent"))
                    .unwrap();
                let invalid = f
                    .orch
                    .list_invalid_configs(Some("default"), None, Some("agent"))
                    .unwrap()
                    .into_iter()
                    .chain(invalid)
                    .find(|config| Path::new(&config.path) == broken)
                    .expect("the broken agent is reported");
                errors.push(invalid.error);
            }
            errors.dedup();
            assert_eq!(errors.len(), 1, "one error for one unchanged file");
            assert!(
                !warn_invalid_once("agent", &broken, &errors[0]),
                "the listings already warned about it"
            );
        }
    }
}
