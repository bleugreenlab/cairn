//! `write` over project lifecycle and project settings.
//!
//! - `cairn://projects` create registers a new project from a local git repo.
//! - `cairn://p/PROJECT` patch renames, hides/unhides, or attaches a remote.
//! - `cairn://p/PROJECT/settings` patch routes each field to its store:
//!   the checkout's `.cairn/config.yaml` (setup/terminal commands, worktree
//!   populate, default branch, references), the projects DB row (default branch,
//!   name, hidden), and the per-project identity overrides store. Workspace
//!   checks publish through the selected config store; InTree checks require a
//!   committed tree edit: see [`checks_settings_refusal`].

use cairn_core::internal::resource_support::values::ProjectCrossing;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use cairn_common::identity::PrincipalRef;
use cairn_core::config::project_settings::{
    load_project_settings_read_only, prepare_project_settings_document, PopulateConfig,
    ProjectSettingsFile, PROJECT_SETTINGS_KEYS,
};
use cairn_core::config::project_source_context::ProjectSourceContext;
use cairn_core::credentials::AccountOverrides;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode};
use cairn_core::internal::orchestrator::{JjStoreGuard, Orchestrator};
use cairn_core::models::{CreateProject, CreateProjectConfigSource, TerminalCommand};
use cairn_core::projects::crud;
use cairn_core::projects::default_branch::{
    write_project_settings, ConfigDefault, DefaultBranchChange,
};
use cairn_core::references::ProjectReference;
use cairn_core_base::services::RealClock;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_uri::{parse_uri, CairnResource};

/// The declaration a `checks` refusal tells the caller to commit.
const CHECKS_CONFIG_EXAMPLE: &str = "checks:
  typecheck:
    command: bunx tsc --noEmit
    when: review
  unit-tests:
    command: bun test {changedFiles}
    fullCommand: bun test
    when: review
";

/// Check keys the refusal names beyond its example.
const CHECK_OPTIONAL_KEYS: &[&str] = &[
    "fullCommand",
    "impact",
    "scope",
    "policy",
    "when",
    "timeout",
];

/// The refusal for a project-settings patch carrying `checks`.
///
/// For InTree projects every cadence reads check declarations
/// from the tree of the commit it evaluates. A settings patch can only edit the
/// operator checkout's uncommitted `.cairn/config.yaml`, which no branch or
/// merge carries, so accepting it would report success for a declaration that
/// never takes effect.
pub(crate) fn checks_settings_refusal(
    payload: Option<&Value>,
    source: &cairn_config::project_source::ProjectConfigSource<'_>,
) -> Option<String> {
    if matches!(
        source,
        cairn_config::project_source::ProjectConfigSource::Workspace { .. }
    ) {
        return None;
    }
    payload?.get("checks")?;
    Some(format!(
        "`checks` cannot be set through project settings: checks are declared in the committed \
         `.cairn/config.yaml` and every check run reads them from the tree of the commit it \
         evaluates, while a settings write would only edit the operator checkout's uncommitted \
         copy, which no branch or merge carries. To add or change checks, commit \
         `.cairn/config.yaml` on a branch (your own, or a child issue's builder) and merge it; \
         they take effect for commits that contain it. Example:\n\n{CHECKS_CONFIG_EXAMPLE}\n\
         Each check needs `command` (a `{{changedFiles}}` or `{{targets}}` placeholder makes it \
         selective); optional keys include {}. Reference: docs/checks.md. The checks the default \
         branch declares now are listed by reading cairn://p/PROJECT/settings.",
        CHECK_OPTIONAL_KEYS
            .iter()
            .map(|key| format!("`{key}`"))
            .collect::<Vec<_>>()
            .join(", ")
    ))
}

fn emit_db_change(orch: &Orchestrator, action: &str) {
    orch.invalidate_sidebar_active_issues();
    if let Err(error) = orch
        .services
        .emitter
        .emit("db-change", json!({"table": "projects", "action": action}))
    {
        log::error!("Failed to emit db-change event: {error}");
    }
}

fn first_value<'a>(payload: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    keys.iter().find_map(|key| payload.get(*key))
}

fn req_str(payload: &Value, keys: &[&str], label: &str) -> Result<String, String> {
    first_value(payload, keys)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| format!("'{label}' is required and must be a non-empty string"))
}

fn opt_trimmed(payload: &Value, keys: &[&str]) -> Option<String> {
    first_value(payload, keys)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

fn array<'a>(value: &'a Value, key: &str) -> Result<Vec<&'a Value>, String> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => Ok(items.iter().collect()),
        Some(_) => Err(format!("'{key}' must be an array")),
    }
}

fn string_array(value: &Value, key: &str) -> Result<Vec<String>, String> {
    array(value, key)?
        .into_iter()
        .map(|item| {
            item.as_str()
                .map(str::to_string)
                .ok_or_else(|| format!("'{key}' entries must be strings"))
        })
        .collect()
}

/// The non-empty `repoPath` a `cairn://projects` create would init/git outside
/// the worktree, if any. An empty/absent path means a pure DB insert (no fs
/// write), so no fence crossing.
fn project_create_repo_path(payload: Option<&Value>) -> Option<PathBuf> {
    payload
        .and_then(|p| first_value(p, &["repoPath", "repo_path"]))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// The destination of a `cairn://p/PROJECT` patch with `action: "export"`.
fn project_export_path(payload: Option<&Value>) -> Option<PathBuf> {
    let payload = payload?;
    if opt_trimmed(payload, &["action"]).as_deref() != Some("export") {
        return None;
    }
    opt_trimmed(payload, &["path"]).map(PathBuf::from)
}

/// True when a `cairn://p/PROJECT` patch carries a non-empty `remoteUrl` — the
/// only project-patch field that runs git on the repo (rename/hide are pure DB).
fn project_patch_has_remote(payload: Option<&Value>) -> bool {
    payload
        .and_then(|p| first_value(p, &["remoteUrl", "remote_url"]))
        .and_then(Value::as_str)
        .map(str::trim)
        .map(|value| !value.is_empty())
        .unwrap_or(false)
}

/// If `item` is a project write that creates/inits or runs git on a repo outside
/// the worktree, or exports the project to a local directory, return that path
/// so the change handler can gate it through the same worktree fence as
/// workspace settings/MCP writes. Pure-DB writes (rename/hide, or a create with
/// an empty repoPath) return `None`.
pub(crate) async fn project_write_crossing_path(
    orch: &Orchestrator,
    item: &ChangeItem,
) -> Option<ProjectCrossing> {
    match parse_uri(&item.target) {
        Some(CairnResource::Projects) if item.mode == ChangeMode::Create => {
            project_create_repo_path(item.payload.as_ref()).map(|path| ProjectCrossing {
                path,
                ambient_allowed: false,
            })
        }
        Some(CairnResource::Project { project }) if item.mode == ChangeMode::Patch => {
            if let Some(path) = project_export_path(item.payload.as_ref()) {
                return Some(ProjectCrossing {
                    path,
                    ambient_allowed: true,
                });
            }
            if !project_patch_has_remote(item.payload.as_ref()) {
                return None;
            }
            resolve_project(orch, &project)
                .await
                .ok()
                .map(|(_, _, repo_path, _)| ProjectCrossing {
                    path: PathBuf::from(repo_path),
                    ambient_allowed: false,
                })
        }
        _ => None,
    }
}

/// Resolve a project by key to `(owning_db, id, repo_path, default_branch)`.
///
/// Routes through `for_project(key)` so a team-only project (whose `projects` row
/// lives only in its team replica) resolves to and is read from that replica; a
/// local project resolves to the private database (a strict no-op). The returned
/// handle is the one every project-patch seam must mutate, so a routed patch lands
/// in the same database the row was read from.
pub(super) async fn resolve_project(
    orch: &Orchestrator,
    project_key: &str,
) -> Result<(Arc<LocalDb>, String, String, Option<String>), String> {
    let db = orch.db.for_project(project_key).await;
    let lookup = cairn_uri::canonical_project(project_key);
    let row = db
        .read(move |conn| {
            let lookup = lookup.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, repo_path, default_branch FROM projects WHERE key = ?1 LIMIT 1",
                        (lookup.as_str(),),
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => Ok(Some((row.text(0)?, row.text(1)?, row.opt_text(2)?))),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|error| format!("Failed to load project: {error}"))?;
    row.map(|(id, repo_path, default_branch)| (db, id, repo_path, default_branch))
        .ok_or_else(|| format!("Project '{project_key}' not found"))
}

/// A create's explicit default must agree with the repository's declared one:
/// the config's `defaultBranch` is the effective default, and the row mirrors it
/// from creation. Refused before the route, the row, or any file is written.
fn refuse_default_contradicting_config(repo_path: &Path, requested: &str) -> Result<(), String> {
    // Only InTree creation consults checkout declarations.
    let effective =
        cairn_core::projects::crud::in_tree_creation_default(repo_path, Some(requested));
    if effective == requested {
        return Ok(());
    }
    Err(format!(
        "{} declares defaultBranch `{effective}`, which wins over the requested `{requested}`; \
         omit defaultBranch, pass `{effective}`, or change the declaration in the config file \
         first. No project was created.",
        cairn_core::config::project_source::live_config_path(repo_path).display()
    ))
}

pub(super) fn creation_config_source(payload: &Value) -> Result<CreateProjectConfigSource, String> {
    match payload.get("configSource") {
        None => Ok(CreateProjectConfigSource::Workspace),
        Some(value) => serde_json::from_value(value.clone()).map_err(|error| error.to_string()),
    }
}

pub(super) async fn apply_projects_create(
    orch: &Orchestrator,
    payload: &Value,
    dry_run: bool,
    principal: Option<&PrincipalRef>,
) -> Result<String, String> {
    if first_value(
        payload,
        &["humanBaseMergePolicy", "human_base_merge_policy"],
    )
    .is_some()
    {
        return Err(
            "provably-human base-merge policy changes require operator project settings and cannot be self-approved through an agent resource mutation"
                .to_string(),
        );
    }
    let key = req_str(payload, &["key"], "key")?;
    let name = req_str(payload, &["name"], "name")?;
    let repo_path = req_str(payload, &["repoPath", "repo_path"], "repoPath")?;
    let default_branch = opt_trimmed(payload, &["defaultBranch", "default_branch"]);
    let config_source = creation_config_source(payload)?;
    if config_source == CreateProjectConfigSource::InTree {
        if let Some(requested) = default_branch.as_deref() {
            refuse_default_contradicting_config(Path::new(&repo_path), requested)?;
        }
    }

    if dry_run {
        return Ok(format!("Would create project {key} at {repo_path}"));
    }

    let creator = if config_source == CreateProjectConfigSource::Workspace {
        let principal = principal
            .ok_or("Workspace project creation requires an authenticated writing principal")?;
        principal
            .validate_at(cairn_common::identity::PrincipalPosition::DecisionActor)
            .map_err(|error| error.to_string())?;
        Some(principal)
    } else {
        None
    };
    // Resolved after the dry-run return, so a dry run never touches the network.
    let upstream =
        cairn_core::projects::inspection::resolve_upstream(PathBuf::from(&repo_path)).await;
    let input = CreateProject {
        upstream,
        id: None,
        name,
        key: key.clone(),
        repo_path,
        config_source,
    };
    let store_init = Some(crud::StoreInit {
        jj_binary_path: &orch.jj_binary_path,
        config_dir: &orch.config_dir,
    });
    let device_id = orch.anon_device_manager.device_id();
    let project = match creator {
        Some(creator) => {
            crud::create_with_workspace_config(
                &orch.db.local,
                &RealClock,
                input,
                None,
                store_init,
                &orch.config_dir,
                creator,
                &device_id,
            )
            .await
        }
        None => {
            crud::create(
                &orch.db.local,
                &RealClock,
                input,
                None,
                store_init,
                &device_id,
            )
            .await
        }
    };
    if project.is_err() {
        // A failed creation can have deleted a project visible to other writers.
        if let Err(error) = cairn_core::execution::queue::settle(orch).await {
            log::warn!("Queue settlement after project creation rollback failed: {error}");
        }
    }
    let project = project.map_err(|error| error.to_string())?;

    // The project was created by this call, so no job can reference its
    // default yet and no installer can be reading it.
    if let Some(branch) = default_branch {
        cairn_core_base::projects::crud::seed_default_branch_db(
            &orch.db.local,
            &project.id,
            &branch,
        )
        .await
        .map_err(|error| error.to_string())?;
    }

    cairn_core::projects::library_trust::refresh(&orch.db, principal).await?;
    emit_db_change(orch, "insert");
    Ok(format!("Created project {key}"))
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpstreamLedgerPatch {
    commit: String,
    upstream_sha: Option<String>,
    reason: String,
}

impl UpstreamLedgerPatch {
    fn parse(payload: &Value) -> Result<Option<Self>, String> {
        let (key, value) = if let Some(value) = payload.get("markUpstreamed") {
            ("markUpstreamed", value)
        } else if let Some(value) = payload.get("unmarkUpstreamed") {
            ("unmarkUpstreamed", value)
        } else {
            return Ok(None);
        };
        if payload.as_object().is_some_and(|object| object.len() != 1) {
            return Err(format!("Send {key} as a separate project patch."));
        }
        let patch: Self = serde_json::from_value(value.clone())
            .map_err(|error| format!("Invalid {key}: {error}"))?;
        if patch.commit.trim().is_empty() || patch.reason.trim().is_empty() {
            return Err(format!("{key} requires a commit and a non-empty reason."));
        }
        match (key, patch.upstream_sha.as_deref()) {
            ("markUpstreamed", Some(sha)) if !sha.trim().is_empty() => {}
            ("markUpstreamed", _) => return Err("markUpstreamed requires upstreamSha.".into()),
            (_, Some(_)) => return Err("unmarkUpstreamed takes only commit and reason.".into()),
            _ => {}
        }
        Ok(Some(patch))
    }

    async fn apply(
        self,
        orch: &Orchestrator,
        db: &LocalDb,
        id: &str,
        dry_run: bool,
        principal: Option<&PrincipalRef>,
    ) -> Result<String, String> {
        use cairn_core::upstream_contributions::ledger;
        let project = cairn_core_base::projects::crud::get_db(db, id)
            .await
            .map_err(|error| error.to_string())?
            .ok_or("Project not found.")?;
        if project.upstream_full_name.is_none() {
            return Err("The project records no upstream repository.".into());
        }
        let actor = match principal {
            Some(principal) => {
                serde_json::to_string(principal).map_err(|error| error.to_string())?
            }
            None if dry_run => String::new(),
            None => return Err("An authenticated principal is required.".into()),
        };
        let commit = self.commit.trim();
        let reason = self.reason.trim();
        if let Some(upstream_sha) = &self.upstream_sha {
            ledger::mark_manual(
                orch,
                db,
                &project,
                commit,
                upstream_sha.trim(),
                reason,
                &actor,
                dry_run,
            )
            .await?;
            if !dry_run {
                emit_db_change(orch, "update");
            }
            Ok(format!(
                "{} {commit} upstreamed as {}",
                if dry_run { "Would mark" } else { "Marked" },
                upstream_sha.trim()
            ))
        } else {
            ledger::unmark_manual(db, id, commit, reason, &actor, dry_run).await?;
            if !dry_run {
                emit_db_change(orch, "update");
            }
            Ok(format!(
                "{} manual upstreamed mark for {commit}",
                if dry_run { "Would clear" } else { "Cleared" }
            ))
        }
    }
}

pub(super) async fn apply_project_patch(
    orch: &Orchestrator,
    project_key: &str,
    payload: &Value,
    dry_run: bool,
    principal: Option<&PrincipalRef>,
) -> Result<String, String> {
    if let Some(ledger_patch) = UpstreamLedgerPatch::parse(payload)? {
        let (db, id, _, _) = resolve_project(orch, project_key).await?;
        return ledger_patch.apply(orch, &db, &id, dry_run, principal).await;
    }
    if let Some(action) = opt_trimmed(payload, &["action"]) {
        return apply_project_action(orch, project_key, &action, payload, dry_run).await;
    }
    let (db, id, repo_path, default_branch) = resolve_project(orch, project_key).await?;
    let mut ops: Vec<&str> = Vec::new();

    if let Some(name) = opt_trimmed(payload, &["name"]) {
        if !dry_run {
            cairn_core_base::projects::crud::set_name_db(&db, &id, &name)
                .await
                .map_err(|error| error.to_string())?;
        }
        ops.push("rename");
    }
    if let Some(hidden) = payload.get("hidden") {
        let hidden = hidden.as_bool().ok_or("payload.hidden must be a boolean")?;
        if !dry_run {
            cairn_core_base::projects::crud::set_hidden_db(&db, &id, hidden)
                .await
                .map_err(|error| error.to_string())?;
        }
        ops.push("hidden");
    }
    if let Some(tracking) = payload_bool_value(payload, "upstreamTracking")? {
        let recorded = cairn_core_base::projects::crud::get_db(&db, &id)
            .await
            .map_err(|error| error.to_string())?
            .is_some_and(|project| project.upstream_full_name.is_some());
        if !recorded {
            return Err(format!(
                "project {project_key} records no upstream repository, so there is nothing to track"
            ));
        }
        if !dry_run {
            cairn_core::internal::orchestrator::upstream_sync::set_tracking(orch, &id, tracking)
                .await?;
        }
        ops.push(if tracking {
            "track upstream"
        } else {
            "stop tracking upstream"
        });
    }
    if let Some(auto_sync) = payload_bool_value(payload, "upstreamAutoSync")? {
        if !dry_run {
            cairn_core::internal::orchestrator::upstream_sync::set_auto_sync(orch, &id, auto_sync)
                .await?;
        }
        ops.push(if auto_sync {
            "sync with upstream automatically"
        } else {
            "stop syncing with upstream automatically"
        });
    }
    if let Some(remote_url) = opt_trimmed(payload, &["remoteUrl", "remote_url"]) {
        let branch = default_branch.clone().unwrap_or_else(|| "main".to_string());
        if !dry_run {
            cairn_core_base::projects::remote::attach_remote(
                orch.services.git.as_ref(),
                Path::new(&repo_path),
                &branch,
                &remote_url,
            )?;
        }
        ops.push("attach remote");
    }

    if let Some(value) = first_value(payload, &["refStorePrune", "ref_store_prune"]) {
        let confirmed = value
            .as_bool()
            .ok_or("payload.refStorePrune must be a boolean")?;
        if repo_path.trim().is_empty() {
            return Err("this project has no repository on this machine to prune".to_string());
        }
        if !dry_run {
            let store =
                cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
            cairn_core::internal::vcs_maintenance::set_prune_confirmed(
                &orch.db.local,
                &id,
                &store,
                confirmed,
            )
            .await?;
        }
        ops.push(if confirmed {
            "confirm ref-store prune"
        } else {
            "opt out of ref-store prune"
        });
    }

    if ops.is_empty() {
        return Err(
            "payload must set at least one of: name, hidden, upstreamTracking, \
             upstreamAutoSync, remoteUrl, refStorePrune"
                .to_string(),
        );
    }
    if !dry_run {
        emit_db_change(orch, "update");
    }
    let verb = if dry_run { "Would patch" } else { "Patched" };
    Ok(format!("{verb} project {project_key}: {}", ops.join(", ")))
}

/// A project patch that performs an action rather than setting fields.
async fn apply_project_action(
    orch: &Orchestrator,
    project_key: &str,
    action: &str,
    payload: &Value,
    dry_run: bool,
) -> Result<String, String> {
    if action != "export" {
        return Err(format!(
            "unknown project action '{action}' (supported: export)"
        ));
    }
    let mixed: Vec<&str> = payload
        .as_object()
        .map(|fields| {
            fields
                .keys()
                .map(String::as_str)
                .filter(|key| !matches!(*key, "action" | "path"))
                .collect()
        })
        .unwrap_or_default();
    if !mixed.is_empty() {
        return Err(format!(
            "action:export takes only path; patch {} in a separate change",
            mixed.join(", ")
        ));
    }
    let destination = PathBuf::from(req_str(payload, &["path"], "path")?);
    resolve_project(orch, project_key).await?;
    if dry_run {
        return cairn_core_base::projects::export::plan_summary(project_key, &destination).await;
    }
    // Detached so the export runs to its manifest even if the request that
    // started it is dropped: an export of a large project outlives a socket
    // more often than not, and a half-written archive with no manifest is
    // exactly what this guards against.
    let key = project_key.to_string();
    let task = cairn_common::task::spawn(cairn_core_base::projects::export::export_project(
        orch.db.local.clone(),
        key.clone(),
        destination,
    ));
    let report = task
        .await
        .map_err(|error| format!("project export task failed: {error}"))??;
    Ok(report.summary(&key))
}

struct ReferenceOps {
    count: usize,
    side_effects: Vec<ReferenceSideEffect>,
}

enum ReferenceSideEffect {
    Create(ProjectReference),
    Refresh(ProjectReference),
    Patch(ReferencePatchPlan),
}

fn nullable_trimmed(payload: &Value, key: &str) -> Result<Option<Option<String>>, String> {
    match payload.get(key) {
        None => Ok(None),
        Some(Value::Null) => Ok(Some(None)),
        Some(Value::String(value)) => Ok(Some({
            let trimmed = value.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_string())
            }
        })),
        Some(_) => Err(format!("'{key}' must be a string or null")),
    }
}

fn payload_bool_value(payload: &Value, key: &str) -> Result<Option<bool>, String> {
    match payload.get(key) {
        None => Ok(None),
        Some(value) => value
            .as_bool()
            .map(Some)
            .ok_or_else(|| format!("'{key}' must be a boolean")),
    }
}

fn validate_reference_source(reference: &ProjectReference) -> Result<(), String> {
    match (reference.git.as_ref(), reference.path.as_ref()) {
        (Some(_), None) => Ok(()),
        (None, Some(_)) if reference.branch.is_none() => Ok(()),
        (None, Some(_)) => Err("'branch' is only valid for git references".to_string()),
        (Some(_), Some(_)) => Err("reference must set exactly one of 'git' or 'path'".to_string()),
        (None, None) => Err("reference must set exactly one of 'git' or 'path'".to_string()),
    }
}

fn reference_from_create_payload(payload: &Value) -> Result<ProjectReference, String> {
    let reference = ProjectReference {
        name: req_str(payload, &["name"], "name")?,
        git: opt_trimmed(payload, &["git"]),
        path: opt_trimmed(payload, &["path"]),
        description: nullable_trimmed(payload, "description")?.flatten(),
        branch: nullable_trimmed(payload, "branch")?.flatten(),
    };
    validate_reference_source(&reference)?;
    Ok(reference)
}

fn clone_and_save_reference_metadata(
    orch: &Orchestrator,
    reference: &ProjectReference,
) -> Result<(), String> {
    if reference.git.is_some() {
        cairn_core::references::clone_reference(&orch.config_dir, reference)?;
    }
    if let Some(description) = &reference.description {
        if !description.is_empty() {
            cairn_core::references::save_reference_description(
                &orch.config_dir,
                &reference.name,
                description,
            )?;
        }
    }
    Ok(())
}

fn add_reference_to_config(
    config: &mut ProjectSettingsFile,
    payload: &Value,
) -> Result<ProjectReference, String> {
    let reference = reference_from_create_payload(payload)?;
    if let Some(existing) = &config.references {
        if existing.iter().any(|r| r.name == reference.name) {
            return Err(format!("reference '{}' already exists", reference.name));
        }
    }
    config
        .references
        .get_or_insert_with(Vec::new)
        .push(reference.clone());
    Ok(reference)
}

fn create_reference_in_config(
    config: &mut ProjectSettingsFile,
    payload: &Value,
) -> Result<ProjectReference, String> {
    add_reference_to_config(config, payload)
}

fn delete_reference_in_config(config: &mut ProjectSettingsFile, name: &str) -> bool {
    let mut changed = false;
    if let Some(existing) = &mut config.references {
        let before = existing.len();
        existing.retain(|r| r.name != name);
        changed = existing.len() != before;
        if existing.is_empty() {
            config.references = None;
        }
    }
    changed
}

#[derive(Debug)]
struct ReferencePatchPlan {
    reference: ProjectReference,
    #[cfg(test)]
    changed: bool,
    source_changed: bool,
    description_present: bool,
    branch_changed: bool,
    refresh: bool,
}

fn plan_reference_patch(
    reference: &ProjectReference,
    payload: &Value,
) -> Result<ReferencePatchPlan, String> {
    let mut patched = reference.clone();
    let mut changed = false;
    let mut source_changed = false;
    let mut description_present = false;
    let mut branch_changed = false;

    if let Some(value) = nullable_trimmed(payload, "git")? {
        if patched.git != value {
            patched.git = value;
            changed = true;
            source_changed = true;
        }
    }
    if let Some(value) = nullable_trimmed(payload, "path")? {
        if patched.path != value {
            patched.path = value;
            changed = true;
            source_changed = true;
        }
    }
    if let Some(value) = nullable_trimmed(payload, "description")? {
        description_present = true;
        if patched.description != value {
            patched.description = value;
            changed = true;
        }
    }
    if let Some(value) = nullable_trimmed(payload, "branch")? {
        if patched.branch != value {
            patched.branch = value;
            changed = true;
            branch_changed = true;
        }
    }
    let refresh = payload_bool_value(payload, "refresh")?.unwrap_or(false);

    if !changed && !refresh {
        return Err(
            "payload must set at least one of: git, path, description, branch, refresh".to_string(),
        );
    }
    validate_reference_source(&patched)?;

    Ok(ReferencePatchPlan {
        reference: patched,
        #[cfg(test)]
        changed,
        source_changed,
        description_present,
        branch_changed,
        refresh,
    })
}

fn patch_reference_in_config_pure(
    config: &mut ProjectSettingsFile,
    name: &str,
    payload: &Value,
) -> Result<ReferencePatchPlan, String> {
    let references = config
        .references
        .as_mut()
        .ok_or_else(|| format!("reference '{name}' not found"))?;
    let reference = references
        .iter_mut()
        .find(|r| r.name == name)
        .ok_or_else(|| format!("reference '{name}' not found"))?;
    let plan = plan_reference_patch(reference, payload)?;
    *reference = plan.reference.clone();
    Ok(plan)
}

fn apply_reference_patch_side_effects(
    orch: &Orchestrator,
    plan: &ReferencePatchPlan,
) -> Result<(), String> {
    if (plan.source_changed || plan.branch_changed) && plan.reference.git.is_some() {
        cairn_core::references::clone_reference(&orch.config_dir, &plan.reference)?;
    }
    if plan.description_present {
        cairn_core::references::save_reference_description(
            &orch.config_dir,
            &plan.reference.name,
            plan.reference.description.as_deref().unwrap_or(""),
        )?;
    } else if let Some(description) = &plan.reference.description {
        if !description.is_empty() {
            cairn_core::references::save_reference_description(
                &orch.config_dir,
                &plan.reference.name,
                description,
            )?;
        }
    }
    if plan.refresh {
        cairn_core::references::refresh_reference(&orch.config_dir, &plan.reference)?;
    }
    Ok(())
}

async fn load_project_settings_read_only_for_mutation(
    orch: &Orchestrator,
    project_key: &str,
) -> Result<
    (
        String,
        Arc<LocalDb>,
        ProjectSourceContext,
        ProjectSettingsFile,
    ),
    String,
> {
    let (db, id, _, _) = resolve_project(orch, project_key).await?;
    let context = ProjectSourceContext::load_in(&db, &orch.config_dir, &id).await?;
    let config = load_project_settings_read_only(&context.source());
    Ok((
        cairn_uri::canonical_project(project_key),
        db,
        context,
        config,
    ))
}

fn emit_project_settings_change(orch: &Orchestrator) {
    let _ = orch
        .services
        .emitter
        .emit("config-changed", json!({"entity_type": "project_settings"}));
    emit_db_change(orch, "update");
}

pub(super) async fn apply_project_reference_create(
    orch: &Orchestrator,
    project_key: &str,
    payload: &Value,
    dry_run: bool,
    principal: Option<&PrincipalRef>,
) -> Result<String, String> {
    let (project, db, context, _config) =
        load_project_settings_read_only_for_mutation(orch, project_key).await?;
    let reference = if dry_run {
        cairn_core::config::project_settings::prepare_project_settings(
            &context.source(),
            |config| create_reference_in_config(config, payload),
        )
        .map_err(|error| error.to_string())?
        .output
    } else {
        write_project_settings(
            orch,
            &db,
            &context.project_id,
            &context.checkout,
            None,
            None,
            principal,
            |config| create_reference_in_config(config, payload),
        )
        .await?
    };
    if !dry_run {
        clone_and_save_reference_metadata(orch, &reference)?;
        emit_project_settings_change(orch);
    }
    let verb = if dry_run { "Would create" } else { "Created" };
    Ok(format!(
        "{verb} project reference '{project}/{}'",
        reference.name
    ))
}

pub(super) async fn apply_project_reference_patch(
    orch: &Orchestrator,
    project_key: &str,
    name: &str,
    payload: &Value,
    dry_run: bool,
    principal: Option<&PrincipalRef>,
) -> Result<String, String> {
    let (project, db, context, _config) =
        load_project_settings_read_only_for_mutation(orch, project_key).await?;
    let plan = if dry_run {
        cairn_core::config::project_settings::prepare_project_settings(
            &context.source(),
            |config| patch_reference_in_config_pure(config, name, payload),
        )
        .map_err(|error| error.to_string())?
        .output
    } else {
        write_project_settings(
            orch,
            &db,
            &context.project_id,
            &context.checkout,
            None,
            None,
            principal,
            |config| patch_reference_in_config_pure(config, name, payload),
        )
        .await?
    };
    if !dry_run {
        apply_reference_patch_side_effects(orch, &plan)?;
        emit_project_settings_change(orch);
    }
    let verb = if dry_run { "Would patch" } else { "Patched" };
    Ok(format!("{verb} project reference '{project}/{name}'"))
}

pub(super) async fn apply_project_reference_delete(
    orch: &Orchestrator,
    project_key: &str,
    name: &str,
    dry_run: bool,
    principal: Option<&PrincipalRef>,
) -> Result<String, String> {
    let (project, db, context, _config) =
        load_project_settings_read_only_for_mutation(orch, project_key).await?;
    if dry_run {
        cairn_core::config::project_settings::prepare_project_settings(
            &context.source(),
            |config| {
                delete_reference_in_config(config, name);
                Ok(())
            },
        )
        .map_err(|error| error.to_string())?;
    } else {
        write_project_settings(
            orch,
            &db,
            &context.project_id,
            &context.checkout,
            None,
            None,
            principal,
            |config| {
                delete_reference_in_config(config, name);
                Ok(())
            },
        )
        .await?;
        emit_project_settings_change(orch);
    }
    let verb = if dry_run { "Would delete" } else { "Deleted" };
    Ok(format!("{verb} project reference '{project}/{name}'"))
}

fn apply_references(
    config: &mut ProjectSettingsFile,
    refs: &Value,
) -> Result<ReferenceOps, String> {
    let mut count = 0;
    let mut side_effects = Vec::new();

    for item in array(refs, "add")? {
        let reference = create_reference_in_config(config, item)?;
        side_effects.push(ReferenceSideEffect::Create(reference));
        count += 1;
    }

    for name in string_array(refs, "remove")? {
        delete_reference_in_config(config, &name);
        count += 1;
    }

    for name in string_array(refs, "refresh")? {
        let reference = config
            .references
            .as_ref()
            .and_then(|references| references.iter().find(|reference| reference.name == name))
            .cloned()
            .ok_or_else(|| format!("reference '{name}' not found"))?;
        side_effects.push(ReferenceSideEffect::Refresh(reference));
        count += 1;
    }

    Ok(ReferenceOps {
        count,
        side_effects,
    })
}

async fn apply_workspace_settings_patch(
    orch: &Orchestrator,
    db: &LocalDb,
    context: &ProjectSourceContext,
    payload: &Value,
    dry_run: bool,
    held: Option<&JjStoreGuard>,
    principal: Option<&PrincipalRef>,
) -> Result<String, String> {
    let fields = payload
        .as_object()
        .ok_or("settings patch must be an object")?;
    for key in fields.keys() {
        if !PROJECT_SETTINGS_KEYS.contains(&key.as_str())
            && !matches!(key.as_str(), "accountOverrides" | "materializationPopulate")
        {
            return Err(format!(
                "unknown Workspace settings field '{key}'; use canonical camelCase config keys"
            ));
        }
    }
    if fields.is_empty() {
        return Err("settings patch must contain at least one field".into());
    }
    if fields.contains_key("materialization") && fields.contains_key("materializationPopulate") {
        return Err("set materialization or materializationPopulate, not both".into());
    }
    for (key, value) in fields {
        if key == "accountOverrides" || (key == "references" && value.is_object()) {
            continue;
        }
        if key == "materializationPopulate" {
            cairn_core::config::project_settings::validate_workspace_settings_field(
                "materialization",
                &json!({"populate":value}),
            )?;
        } else {
            cairn_core::config::project_settings::validate_workspace_settings_field(key, value)?;
        }
    }
    let overrides = fields
        .get("accountOverrides")
        .map(|value| {
            if value.is_null() {
                Ok(None)
            } else {
                serde_json::from_value::<AccountOverrides>(value.clone())
                    .map(Some)
                    .map_err(|error| format!("invalid accountOverrides: {error}"))
            }
        })
        .transpose()?;
    let prepare = || {
        prepare_project_settings_document(&context.source(), |root| {
            let mut effects = ReferenceOps {
                count: 0,
                side_effects: Vec::new(),
            };
            for (key, value) in fields {
                if key == "accountOverrides" {
                    continue;
                }
                if key == "materializationPopulate" {
                    let populate: PopulateConfig = serde_json::from_value(value.clone())
                        .map_err(|error| format!("invalid materializationPopulate: {error}"))?;
                    let materialization = root
                        .entry(serde_yaml::Value::String("materialization".into()))
                        .or_insert_with(|| serde_yaml::Value::Mapping(Default::default()));
                    let mapping = materialization
                        .as_mapping_mut()
                        .ok_or("materialization must be a mapping")?;
                    mapping.insert(
                        serde_yaml::Value::String("populate".into()),
                        serde_yaml::to_value(populate).map_err(|error| error.to_string())?,
                    );
                    continue;
                }
                if key == "references" && value.is_array() {
                    let previous = root.get(serde_yaml::Value::String("references".into()))
                        .cloned().map(serde_yaml::from_value::<Vec<ProjectReference>>)
                        .transpose().map_err(|error| error.to_string())?.unwrap_or_default();
                    let mut references = Vec::new();
                    for item in value.as_array().expect("array checked") {
                        if item.as_object().is_none_or(|fields| fields.keys().any(|key| !matches!(key.as_str(), "name" | "git" | "path" | "description" | "branch"))) {
                            return Err("reference entries must contain only name, git, path, description, branch".into());
                        }
                        let reference = reference_from_create_payload(item)?;
                        if references.iter().any(|existing: &ProjectReference| existing.name == reference.name) {
                            return Err(format!("duplicate reference '{}'", reference.name));
                        }
                        if let Some(old) = previous.iter().find(|old| old.name == reference.name) {
                            effects.side_effects.push(ReferenceSideEffect::Patch(ReferencePatchPlan {
                                source_changed: old.git != reference.git || old.path != reference.path,
                                branch_changed: old.branch != reference.branch,
                                description_present: old.description != reference.description,
                                refresh: false,
                                #[cfg(test)]
                                changed: true,
                                reference: reference.clone(),
                            }));
                        } else {
                            effects.side_effects.push(ReferenceSideEffect::Create(reference.clone()));
                        }
                        references.push(reference);
                    }
                    root.insert(serde_yaml::Value::String(key.clone()), serde_yaml::to_value(references).map_err(|error| error.to_string())?);
                    continue;
                }
                if key == "references" && value.is_object() {
                    if value.as_object().expect("object checked").keys().any(|key| !matches!(key.as_str(), "add" | "remove" | "refresh")) {
                        return Err("references operations accept only add, remove, refresh".into());
                    }
                    let document =
                        serde_yaml::to_string(root).map_err(|error| error.to_string())?;
                    let mut config =
                        cairn_core::config::project_settings::parse_project_settings(&document)?.0;
                    for item in array(value, "add")? {
                        if item.as_object().is_none_or(|fields| fields.keys().any(|key| !matches!(key.as_str(), "name" | "git" | "path" | "description" | "branch"))) {
                            return Err("reference entries must contain only name, git, path, description, branch".into());
                        }
                    }
                    effects = apply_references(&mut config, value)?;
                    root.insert(
                        serde_yaml::Value::String(key.clone()),
                        serde_yaml::to_value(config.references)
                            .map_err(|error| error.to_string())?,
                    );
                    continue;
                }
                let key = serde_yaml::Value::String(key.clone());
                if value.is_null() {
                    root.remove(&key);
                } else {
                    root.insert(
                        key,
                        serde_yaml::to_value(value).map_err(|error| error.to_string())?,
                    );
                }
            }
            Ok(effects)
        })
        .map_err(|error| error.to_string())
    };
    let effects = if dry_run {
        prepare()?.output
    } else {
        cairn_core::projects::default_branch::write_workspace_settings_document(
            orch,
            db,
            context,
            principal.ok_or("Workspace settings write requires an authenticated principal")?,
            held,
            fields.contains_key("defaultBranch"),
            prepare,
        )
        .await?
    };
    if !dry_run {
        if let Some(overrides) = overrides {
            orch.set_project_overrides(&context.project_id, overrides)?;
        }
        for effect in effects.side_effects {
            let result = match effect {
                ReferenceSideEffect::Create(reference) => {
                    clone_and_save_reference_metadata(orch, &reference)
                }
                ReferenceSideEffect::Patch(plan) => apply_reference_patch_side_effects(orch, &plan),
                ReferenceSideEffect::Refresh(reference) => {
                    cairn_core::references::refresh_reference(&orch.config_dir, &reference)
                }
            };
            result.map_err(|error| {
                format!("Settings committed, but reference side effect failed: {error}")
            })?;
        }
        emit_project_settings_change(orch);
    }
    Ok(format!(
        "{} Workspace project settings for {}: {}",
        if dry_run { "Would patch" } else { "Patched" },
        context.project_key,
        fields.keys().cloned().collect::<Vec<_>>().join(", ")
    ))
}

/// `held_store` is the store guard the calling write batch already holds. A
/// `defaultBranch` change on that store runs under it; the guard is not
/// reentrant, so acquiring it again would wait on the batch itself.
pub(super) async fn apply_project_settings_patch(
    orch: &Orchestrator,
    project_key: &str,
    payload: &Value,
    dry_run: bool,
    held_store: Option<&JjStoreGuard>,
    principal: Option<&PrincipalRef>,
) -> Result<String, String> {
    let (db, id, repo_path, _db_default_branch) = resolve_project(orch, project_key).await?;
    let repo = Path::new(&repo_path);
    let context = ProjectSourceContext::load_in(&db, &orch.config_dir, &id).await?;
    if let Some(refusal) = checks_settings_refusal(Some(payload), &context.source()) {
        return Err(refusal);
    }
    if context.is_workspace() {
        return apply_workspace_settings_patch(
            orch, &db, &context, payload, dry_run, held_store, principal,
        )
        .await;
    }

    if payload.get("contribution").is_some() {
        return Err(
            "`contribution` cannot be patched through InTree project settings. Commit the \
             contribution block in `.cairn/config.yaml` on a branch instead."
                .into(),
        );
    }

    let setup_commands = first_value(payload, &["setupCommands", "setup_commands"])
        .map(|value| {
            serde_json::from_value::<Vec<String>>(value.clone())
                .map_err(|error| format!("invalid setupCommands: {error}"))
        })
        .transpose()?;
    let terminal_commands = first_value(payload, &["terminalCommands", "terminal_commands"])
        .map(|value| {
            serde_json::from_value::<Vec<TerminalCommand>>(value.clone())
                .map_err(|error| format!("invalid terminalCommands: {error}"))
        })
        .transpose()?;
    let populate = first_value(
        payload,
        &["materializationPopulate", "materialization_populate"],
    )
    .map(|value| {
        serde_json::from_value::<PopulateConfig>(value.clone())
            .map_err(|error| format!("invalid materializationPopulate: {error}"))
    })
    .transpose()?;
    let default_branch = opt_trimmed(payload, &["defaultBranch", "default_branch"]);
    let account_overrides = first_value(payload, &["accountOverrides", "account_overrides"])
        .map(|value| {
            if value.is_null() {
                Ok(None)
            } else {
                serde_json::from_value::<AccountOverrides>(value.clone())
                    .map(Some)
                    .map_err(|error| format!("invalid accountOverrides: {error}"))
            }
        })
        .transpose()?;
    let references = payload.get("references");

    let mut ops = Vec::new();
    if setup_commands.is_some() {
        ops.push("setupCommands".to_string());
    }
    if terminal_commands.is_some() {
        ops.push("terminalCommands".to_string());
    }
    if populate.is_some() {
        ops.push("materializationPopulate".to_string());
    }
    if default_branch.is_some() {
        ops.push("defaultBranch".to_string());
    }
    if account_overrides.is_some() {
        ops.push("accountOverrides".to_string());
    }

    let mutate_file = |config: &mut ProjectSettingsFile| -> Result<ReferenceOps, String> {
        if let Some(commands) = &setup_commands {
            config.setup_commands = Some(commands.clone());
        }
        if let Some(commands) = &terminal_commands {
            config.terminal_commands = Some(commands.clone());
        }
        if let Some(populate) = &populate {
            config
                .materialization
                .get_or_insert_with(Default::default)
                .populate = populate.clone();
        }
        match references {
            Some(refs) => apply_references(config, refs),
            None => Ok(ReferenceOps {
                count: 0,
                side_effects: Vec::new(),
            }),
        }
    };

    let has_file_fields = setup_commands.is_some()
        || terminal_commands.is_some()
        || populate.is_some()
        || default_branch.is_some()
        || references.is_some();
    let reference_ops = if has_file_fields {
        if dry_run {
            let mut config = load_project_settings_read_only(&context.source());
            mutate_file(&mut config)?
        } else {
            let change = default_branch.as_deref().map(|branch| DefaultBranchChange {
                branch,
                config: ConfigDefault::Declare,
            });
            write_project_settings(
                orch,
                &db,
                &id,
                repo,
                change,
                held_store,
                principal,
                mutate_file,
            )
            .await?
        }
    } else {
        ReferenceOps {
            count: 0,
            side_effects: Vec::new(),
        }
    };
    if references.is_some() {
        ops.push(format!("references ({} op(s))", reference_ops.count));
    }

    if ops.is_empty() {
        return Err(
            "payload must set at least one of: setupCommands, terminalCommands, materializationPopulate, defaultBranch, accountOverrides, references"
                .to_string(),
        );
    }

    if !dry_run {
        if let Some(overrides) = account_overrides {
            orch.set_project_overrides(&id, overrides)?;
        }
        for effect in reference_ops.side_effects {
            match effect {
                ReferenceSideEffect::Create(reference) => {
                    clone_and_save_reference_metadata(orch, &reference)?;
                }
                ReferenceSideEffect::Patch(plan) => {
                    apply_reference_patch_side_effects(orch, &plan)?;
                }
                ReferenceSideEffect::Refresh(reference) => {
                    cairn_core::references::refresh_reference(&orch.config_dir, &reference)?;
                }
            }
        }
        emit_project_settings_change(orch);
    }

    let verb = if dry_run { "Would patch" } else { "Patched" };
    Ok(format!(
        "{verb} project settings for {project_key}: {}",
        ops.join(", ")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ledger_patches_require_evidence_and_one_operation() {
        let invalid = [
            json!({"markUpstreamed": {"commit": "fork", "reason": "matched"}}),
            json!({"markUpstreamed": {"commit": "fork", "upstreamSha": "up", "reason": " "}}),
            json!({"unmarkUpstreamed": {"commit": "fork", "reason": "wrong landing"}, "hidden": true}),
            json!({"unmarkUpstreamed": {"commit": "fork", "upstreamSha": "up", "reason": "wrong landing"}}),
        ];
        for payload in invalid {
            assert!(UpstreamLedgerPatch::parse(&payload).is_err(), "{payload}");
        }
        let valid = json!({"unmarkUpstreamed": {"commit": "fork", "reason": "wrong landing"}});
        assert!(UpstreamLedgerPatch::parse(&valid).unwrap().is_some());
    }

    #[tokio::test]
    async fn public_creation_selects_source_before_preflight_and_settings_publish() {
        use cairn_core::projects::default_branch::testing::git;
        use cairn_core_base::project_config_store::ProjectConfigStore;
        let fixture = cairn_core::projects::default_branch::testing::unversioned_fixture().await;
        let orch = &fixture.orch;
        let repo = fixture._root.path().join("checkout");
        std::fs::create_dir_all(repo.join(".cairn")).unwrap();
        let tree = repo.join(".cairn/config.yaml");
        let planted = "defaultBranch: shipped\nsetupCommands: [planted]\n";
        std::fs::write(&tree, planted).unwrap();
        git(&["init", "-q", "-b", "main"], &repo);
        git(&["config", "user.email", "t@example.com"], &repo);
        git(&["config", "user.name", "Test"], &repo);
        git(&["add", "."], &repo);
        git(&["commit", "-qm", "fixture"], &repo);
        let principal = PrincipalRef::Agent {
            node: "cairn://p/demo/1/1/builder".into(),
            run_id: Some("creation-run".into()),
        };
        let mut payload = json!({
            "key":"added", "name":"Added", "repoPath":repo,
            "defaultBranch":"main"
        });
        for source in [None, Some("workspace")] {
            if let Some(source) = source {
                payload["configSource"] = json!(source);
            }
            apply_projects_create(orch, &payload, true, None)
                .await
                .unwrap();
        }
        payload["configSource"] = json!("in_tree");
        assert!(apply_projects_create(orch, &payload, true, None)
            .await
            .is_err());
        for bad in [json!("other"), json!(null), json!(1)] {
            payload["configSource"] = bad;
            assert!(apply_projects_create(orch, &payload, true, None)
                .await
                .is_err());
        }
        payload.as_object_mut().unwrap().remove("configSource");
        assert!(apply_projects_create(orch, &payload, false, None)
            .await
            .is_err());
        assert!(resolve_project(orch, "added").await.is_err());
        for sql in [
            "INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at) VALUES ('i','p',1,'Fixture','active',1,1)",
            "INSERT INTO executions (id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES ('e','recipe','i','p','running',1,1)",
            "INSERT INTO jobs (id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES ('j','e','i','p','Builder','running',1,1,'builder')",
            "INSERT INTO sessions (id,job_id,status,backend_id,created_at,updated_at) VALUES ('s','j','open','handle',1,1)",
            "INSERT INTO runs (id,issue_id,project_id,job_id,status,session_id,created_at,updated_at) VALUES ('creation-run','i','p','j','live','s',1,1)",
        ] {
            orch.db.local.execute(sql, ()).await.unwrap();
        }
        let request = cairn_core::internal::callback::types::McpCallbackRequest {
            cwd: repo.to_string_lossy().into_owned(),
            run_id: Some("creation-run".into()),
            tool: "write".into(),
            payload: json!({}),
            tool_use_id: None,
            thread_id: None,
            answer_bound_ms: None,
            origin: None,
            callback_id: None,
        };
        assert_eq!(
            cairn_core::authorization::mutation_principal(orch, &request)
                .await
                .unwrap(),
            principal
        );
        // Only the operator adds a project, so an agent's create is refused
        // at the door; the operator's own creation carries on below.
        let refused = super::super::dispatch::dispatch_resource_change(
            orch,
            &request,
            0,
            &ChangeItem {
                target: "cairn://projects".into(),
                mode: ChangeMode::Create,
                payload: Some(payload.clone()),
            },
            false,
        )
        .await
        .unwrap_err();
        assert!(
            refused
                .error
                .contains("Only the operator can add a project"),
            "{}",
            refused.error
        );
        assert!(resolve_project(orch, "added").await.is_err());
        apply_projects_create(orch, &payload, false, Some(&principal))
            .await
            .unwrap();
        let layer = cairn_config::library::trust::project_layer(&repo);
        assert_eq!(layer.key, "added");
        assert!(!layer.trust.is_trusted());
        let (_, id, _, branch) = resolve_project(orch, "added").await.unwrap();
        assert_eq!(branch.as_deref(), Some("main"));
        let context = ProjectSourceContext::load_in(&orch.db.local, &orch.config_dir, &id)
            .await
            .unwrap();
        assert!(context.is_workspace());
        let store = ProjectConfigStore::open(&orch.config_dir, &id).unwrap();
        let initial = store.snapshot().unwrap();
        assert!(initial.file("config.yaml").unwrap().is_some());
        let roots = cairn_core::config::library_roots::roots(&orch.config_dir, Some(&context));
        assert!(roots.project.as_ref().unwrap().trust.is_trusted());
        assert!(roots.project.as_ref().unwrap().pinned);
        super::super::dispatch::dispatch_resource_change(
            orch,
            &request,
            0,
            &ChangeItem {
                target: "cairn://p/added/settings".into(),
                mode: ChangeMode::Patch,
                payload: Some(json!({"setupCommands":["selected"]})),
            },
            false,
        )
        .await
        .unwrap();
        let updated = store.snapshot().unwrap();
        assert_ne!(initial.sha(), updated.sha());
        let config = load_project_settings_read_only(
            &cairn_config::project_source::ProjectConfigSource::Workspace { snapshot: &updated },
        );
        assert_eq!(config.setup_commands.unwrap(), vec!["selected"]);
        let commit = std::process::Command::new("git")
            .arg("-C")
            .arg(updated.repo_path())
            .args(["show", "-s", "--format=%B", updated.sha()])
            .output()
            .unwrap();
        assert!(commit.status.success());
        assert!(String::from_utf8(commit.stdout)
            .unwrap()
            .contains("creation-run"));
        assert_eq!(std::fs::read_to_string(tree).unwrap(), planted);
        let status = std::process::Command::new("git")
            .arg("-C")
            .arg(&repo)
            .args(["status", "--porcelain"])
            .output()
            .unwrap();
        assert!(status.status.success());
        assert!(status.stdout.is_empty());

        payload["key"] = json!("tree");
        payload["configSource"] = json!("in_tree");
        payload["defaultBranch"] = json!("shipped");
        apply_projects_create(orch, &payload, false, None)
            .await
            .unwrap();
        let (_, tree_id, _, branch) = resolve_project(orch, "tree").await.unwrap();
        assert_eq!(branch.as_deref(), Some("shipped"));
        let context = ProjectSourceContext::load_in(&orch.db.local, &orch.config_dir, &tree_id)
            .await
            .unwrap();
        assert!(!context.is_workspace());
        assert_eq!(
            std::fs::read_to_string(repo.join(".cairn/config.yaml")).unwrap(),
            planted
        );
    }

    /// Creating through the resource from a fork folder records its upstream;
    /// a dry run of the same create asks GitHub nothing.
    #[tokio::test]
    async fn resource_creation_detects_a_fork_and_a_dry_run_looks_nothing_up() {
        use cairn_core::projects::default_branch::testing::git;
        use cairn_core::projects::inspection::{github_stub, GhRequest};
        let fork = GhRequest::Repository("s6-resource-me/repo".into());
        github_stub::stub(
            fork.clone(),
            Some(Ok(br#"{"isFork":true,"viewerPermission":"WRITE","parent":{"name":"repo","owner":{"login":"s6-resource-up"}},"defaultBranchRef":{"name":"main"}}"#.to_vec())),
        );
        github_stub::stub(
            GhRequest::Repository("s6-resource-up/repo".into()),
            Some(Ok(br#"{"isFork":false,"viewerPermission":"READ","parent":null,"defaultBranchRef":{"name":"trunk"}}"#.to_vec())),
        );
        let fixture = cairn_core::projects::default_branch::testing::unversioned_fixture().await;
        let orch = &fixture.orch;
        let repo = fixture._root.path().join("fork-checkout");
        std::fs::create_dir_all(&repo).unwrap();
        git(&["init", "-q", "-b", "main"], &repo);
        let offline = format!("url.{}/offline/.insteadOf", repo.display());
        git(&["config", &offline, "git@github.com:"], &repo);
        git(
            &[
                "remote",
                "add",
                "origin",
                "git@github.com:s6-resource-me/repo.git",
            ],
            &repo,
        );
        git(
            &[
                "-c",
                "user.name=T",
                "-c",
                "user.email=t@example.com",
                "commit",
                "--allow-empty",
                "-qm",
                "x",
            ],
            &repo,
        );
        let payload = json!({
            "key": "forked", "name": "Forked", "repoPath": repo, "configSource": "in_tree"
        });

        apply_projects_create(orch, &payload, true, None)
            .await
            .unwrap();
        assert_eq!(
            github_stub::calls(&fork),
            0,
            "a dry run must not look anything up"
        );

        apply_projects_create(orch, &payload, false, None)
            .await
            .unwrap();
        assert_eq!(github_stub::calls(&fork), 1);
        let recorded = orch
            .db
            .local
            .query_opt_text(
                "SELECT upstream_full_name || ' ' || upstream_default_branch FROM projects WHERE key = 'forked'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(recorded.as_deref(), Some("s6-resource-up/repo trunk"));
        let remote = std::process::Command::new("git")
            .args(["config", "--get", "remote.upstream.url"])
            .current_dir(&repo)
            .output()
            .unwrap();
        assert_eq!(
            String::from_utf8_lossy(&remote.stdout).trim(),
            "git@github.com:s6-resource-up/repo.git"
        );
    }

    #[tokio::test]
    async fn workspace_settings_commit_all_policy_fields_and_preserve_checkout() {
        use cairn_core_base::project_config_store::ProjectConfigStore;
        let fixture = cairn_core::projects::default_branch::testing::unversioned_fixture().await;
        let orch = &fixture.orch;
        let principal = PrincipalRef::Agent {
            node: "cairn://p/demo/1/1/builder".into(),
            run_id: Some("r".into()),
        };
        let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
        orch.db
            .local
            .execute(
                "UPDATE projects SET config_source = 'workspace' WHERE id = 'p'",
                (),
            )
            .await
            .unwrap();
        let tree = cairn_config::project_source::live_config_path(&fixture.repo);
        std::fs::create_dir_all(tree.parent().unwrap()).unwrap();
        std::fs::write(&tree, "setupCommands: [planted]\n").unwrap();
        let before = store.snapshot().unwrap().sha().to_string();
        apply_project_settings_patch(
            orch,
            "demo",
            &json!({"defaultBranch":null}),
            false,
            None,
            Some(&principal),
        )
        .await
        .unwrap();
        assert_eq!(store.snapshot().unwrap().sha(), before);
        let stale_context = ProjectSourceContext::load_in(&orch.db.local, &orch.config_dir, "p")
            .await
            .unwrap();
        let stale_noop = cairn_core::config::project_settings::prepare_project_settings(
            &stale_context.source(),
            |_| Ok(()),
        )
        .unwrap();
        assert!(stale_noop.bytes.is_none());
        let patch = json!({
            "setupCommands": ["store"], "defaultBranch": "develop",
            "checks": {"gate": {"command":"true", "policy":"gate", "when":"review"}},
            "approvedCommands": {"echo": {"label":"Echo", "consequence":"Print", "command":"echo ok"}},
            "landing": {"merge": []},
            "pinBumps": {"tool": {"pin":"pin.json", "checks":["gate"], "platforms":["linux"]}},
            "activeBackend":"claude", "scratch":{"ceilingMiB":7}
        });
        apply_project_settings_patch(orch, "demo", &patch, true, None, None)
            .await
            .unwrap();
        assert_eq!(store.snapshot().unwrap().sha(), before);
        apply_project_settings_patch(orch, "demo", &patch, false, None, Some(&principal))
            .await
            .unwrap();
        let snapshot = store.snapshot().unwrap();
        assert_ne!(snapshot.sha(), before);
        // A stale no-op follows the current publication without overwriting it.
        cairn_core::projects::default_branch::write_workspace_settings_document(
            orch,
            &orch.db.local,
            &stale_context,
            &principal,
            None,
            true,
            || Ok(stale_noop),
        )
        .await
        .unwrap();
        assert_eq!(store.snapshot().unwrap().sha(), snapshot.sha());
        assert_eq!(fixture.stored_default().await.as_deref(), Some("develop"));
        let config = load_project_settings_read_only(
            &cairn_config::project_source::ProjectConfigSource::Workspace {
                snapshot: &snapshot,
            },
        );
        assert_eq!(config.setup_commands.unwrap(), vec!["store"]);
        assert!(config.checks.unwrap().contains_key("gate"));
        assert!(config.approved_commands.unwrap().contains_key("echo"));
        assert!(config.pin_bumps.unwrap().contains_key("tool"));
        assert!(config.landing.is_some());
        assert_eq!(config.active_backend.as_deref(), Some("claude"));
        assert_eq!(fixture.stored_default().await.as_deref(), Some("develop"));
        assert_eq!(
            std::fs::read_to_string(&tree).unwrap(),
            "setupCommands: [planted]\n"
        );
        let rendered = crate::project::read_project_settings(orch, "demo")
            .await
            .unwrap();
        assert!(rendered.contains(snapshot.sha()));
        assert!(rendered.contains("workspace"));
        let head = snapshot.sha().to_string();
        for bad in [
            json!({"unknown":1}),
            json!({"scratch":{"ceilingMB":1}}),
            json!({"setupCommands":3}),
            json!({"materialization":{"typo":true}}),
            json!({"checks":{"new":{"command":"true","when":"future"}}}),
            json!({"references":[{"name":"bad","path":"/tmp/docs","typo":true}]}),
        ] {
            assert!(apply_project_settings_patch(
                orch,
                "demo",
                &bad,
                false,
                None,
                Some(&principal)
            )
            .await
            .is_err());
            assert_eq!(store.snapshot().unwrap().sha(), head);
        }
        apply_project_settings_patch(
            orch,
            "demo",
            &json!({"activeBackend":null, "scratch":null}),
            false,
            None,
            Some(&principal),
        )
        .await
        .unwrap();
        let snapshot = store.snapshot().unwrap();
        let config = load_project_settings_read_only(
            &cairn_config::project_source::ProjectConfigSource::Workspace {
                snapshot: &snapshot,
            },
        );
        assert!(config.active_backend.is_none());
        assert!(config.scratch.is_none());
        assert!(config.approved_commands.unwrap().contains_key("echo"));
        apply_project_reference_create(
            orch,
            "demo",
            &json!({"name":"docs", "path":"/tmp/docs"}),
            false,
            Some(&principal),
        )
        .await
        .unwrap();
        apply_project_reference_patch(
            orch,
            "demo",
            "docs",
            &json!({"description":"updated"}),
            true,
            None,
        )
        .await
        .unwrap();
        apply_project_reference_delete(orch, "demo", "docs", false, Some(&principal))
            .await
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(&tree).unwrap(),
            "setupCommands: [planted]\n"
        );
    }

    #[tokio::test]
    async fn contribution_settings_follow_the_selected_source_without_registering_checks() {
        use cairn_config::project_settings::{checks_contract_from, load_project_settings_strict};
        use cairn_core_base::project_config_store::{
            ProjectConfigStore, StoreEffect, WorkspaceSnapshot,
        };

        let fixture = cairn_core::projects::default_branch::testing::unversioned_fixture().await;
        let orch = &fixture.orch;
        let db = &orch.db.local;
        let principal = PrincipalRef::Agent {
            node: "cairn://p/demo/1/1/builder".into(),
            run_id: Some("contribution-test-run".into()),
        };
        db.execute(
            "UPDATE projects SET config_source = 'in_tree', upstream_full_name = 'registered/parent',
             upstream_default_branch = 'trunk' WHERE id = 'p'",
            (),
        )
        .await
        .unwrap();
        let tree = cairn_config::project_source::live_config_path(&fixture.repo);
        std::fs::create_dir_all(tree.parent().unwrap()).unwrap();
        let planted =
            "contribution:\n  checks:\n    - name: checkout-only\n      command: test-checkout\n";
        std::fs::write(&tree, planted).unwrap();

        let read = || crate::project::read_project_settings(orch, "demo");
        let rendered = read().await.unwrap();
        assert!(rendered.contains("Declared in the selected configuration"));
        assert!(rendered.contains("checkout-only"));
        assert!(rendered.contains("- upstream: `registered/parent` (default branch `trunk`)"));

        let patch = |payload: Value, preview: bool, authenticated: bool| {
            let principal = &principal;
            async move {
                apply_project_settings_patch(
                    orch,
                    "demo",
                    &payload,
                    preview,
                    None,
                    authenticated.then_some(principal),
                )
                .await
            }
        };
        let refusal = patch(json!({"contribution": null}), false, true)
            .await
            .unwrap_err();
        assert!(
            refusal.contains("Commit the contribution block in `.cairn/config.yaml` on a branch")
        );
        assert_eq!(std::fs::read_to_string(&tree).unwrap(), planted);

        std::fs::write(
            &tree,
            "contribution:\n  links:\n    contributorAgreement: {kind: cla, typoNote: text}\n",
        )
        .unwrap();
        let rendered = read().await.unwrap();
        assert!(rendered.contains("Invalid configuration"));
        assert!(rendered.contains("typoNote"));
        assert!(!rendered.contains("defaults shown"));
        std::fs::write(&tree, planted).unwrap();

        let store = ProjectConfigStore::initialize(&orch.config_dir, "p", &principal).unwrap();
        db.execute(
            "UPDATE projects SET config_source = 'workspace' WHERE id = 'p'",
            (),
        )
        .await
        .unwrap();
        let unrelated = "# keep me\nupstream: {repository: ignored/parent, defaultBranch: ignored}\ncustom: [untouched]\n";
        store
            .publish_file_effects(
                &store.snapshot().unwrap(),
                &principal,
                "Plant unrelated YAML",
                vec![StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: unrelated.as_bytes().to_vec(),
                }],
            )
            .unwrap();

        let before = store.snapshot().unwrap();
        let config_at = |snapshot: &WorkspaceSnapshot| {
            load_project_settings_strict(
                &cairn_config::project_source::ProjectConfigSource::Workspace { snapshot },
            )
            .unwrap()
            .0
        };
        assert!(checks_contract_from(config_at(&before)).is_none());
        let rendered = read().await.unwrap();
        assert!(rendered.contains("defaults shown"));
        assert!(!rendered.contains("checkout-only"));
        assert!(rendered.contains("- upstream: `registered/parent` (default branch `trunk`)"));
        assert!(!rendered.contains("- upstream: `ignored/parent`"));

        let valid = json!({"contribution": {"checks": [{"name": "pre-publish", "command": "pytest -q"}], "draft": true}});
        assert!(patch(valid.clone(), false, false)
            .await
            .unwrap_err()
            .contains("authenticated"));
        patch(valid.clone(), true, false).await.unwrap();
        for preview in [true, false] {
            let error = patch(
                json!({"contribution": {"humanFields": [{"name": "tldr", "anchor": {"headding": "TLDR"}, "obtain": "operator", "required": true}]}}),
                preview, true,
            ).await.unwrap_err();
            assert!(error.contains("headding"), "{error}");
            assert!(error.contains("anchor"), "{error}");
            assert_eq!(store.snapshot().unwrap().sha(), before.sha());
        }

        patch(valid, false, true).await.unwrap();
        let published = store.snapshot().unwrap();
        assert_ne!(published.sha(), before.sha());
        assert!(config_at(&published).contribution.is_some());
        assert!(checks_contract_from(config_at(&published)).is_none());
        let rendered = read().await.unwrap();
        assert!(rendered.contains("Declared in the selected configuration"));
        assert!(rendered.contains("name: pre-publish"));
        assert!(rendered.contains("draft: true"));
        let commit = std::process::Command::new("git")
            .arg("-C")
            .arg(published.repo_path())
            .args(["show", "-s", "--format=%B", published.sha()])
            .output()
            .unwrap();
        assert!(commit.status.success());
        assert!(String::from_utf8(commit.stdout)
            .unwrap()
            .contains("contribution-test-run"));

        patch(json!({"setupCommands": ["separate"]}), false, true)
            .await
            .unwrap();
        assert!(read().await.unwrap().contains("name: pre-publish"));
        patch(json!({"contribution": {"draft": true}}), false, true)
            .await
            .unwrap();
        assert!(!read().await.unwrap().contains("pre-publish"));
        patch(json!({"contribution": null}), false, true)
            .await
            .unwrap();
        let reset = store.snapshot().unwrap();
        assert!(config_at(&reset).contribution.is_none());
        assert!(read().await.unwrap().contains("defaults shown"));
        let bytes = reset.file("config.yaml").unwrap().unwrap();
        assert!(std::str::from_utf8(&bytes).unwrap().contains(unrelated));
        assert_eq!(std::fs::read_to_string(tree).unwrap(), planted);

        db.execute(
            "UPDATE projects SET default_branch = 'project-default' WHERE id = 'p'",
            (),
        )
        .await
        .unwrap();
        let invalid = "defaultBranch: ignored\ncontribution: {draftt: true}\n";
        store
            .publish_file_effects(
                &reset,
                &principal,
                "Plant invalid Workspace YAML",
                vec![StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: invalid.as_bytes().to_vec(),
                }],
            )
            .unwrap();
        let rendered = read().await.unwrap();
        assert!(rendered.contains("Invalid configuration"));
        assert!(rendered.contains("## Selected configuration\n\n```yaml\n"));
        assert!(rendered.contains(invalid));
        assert!(rendered.contains("- defaultBranch: `project-default`"));
        assert!(rendered.contains("## Identity overrides"));
        assert!(rendered.contains("## Contribution policy\n\nUnavailable"));
        assert!(!rendered.contains("defaults shown"));

        let contract =
            cairn_common::contract::contract_for(cairn_uri::ResourceKind::ProjectSettings).unwrap();
        let optional = &contract.mutations[0].optional;
        assert!(optional.iter().any(|key| key.key == "contribution"));
        assert!(!optional.iter().any(|key| key.key.starts_with("upstream")));
    }

    #[test]
    fn a_settings_patch_naming_checks_is_refused_toward_a_commit() {
        let source = cairn_config::project_source::ProjectConfigSource::InTree {
            checkout: Path::new("."),
        };
        assert_eq!(checks_settings_refusal(None, &source), None);
        assert_eq!(
            checks_settings_refusal(Some(&json!({"setupCommands": ["bun install"]})), &source),
            None
        );
        // An empty map once meant "clear all"; it is just as unreachable.
        for checks in [json!({}), json!({"typecheck": {"command": "bunx tsc"}})] {
            checks_settings_refusal(Some(&json!({ "checks": checks })), &source).unwrap();
        }
    }

    #[test]
    fn create_crossing_path_only_for_nonempty_repo_path() {
        let with_path = json!({"key": "DEMO", "name": "Demo", "repoPath": "/abs/repo"});
        assert_eq!(
            project_create_repo_path(Some(&with_path)),
            Some(PathBuf::from("/abs/repo"))
        );
        // snake_case alias is accepted.
        let snake = json!({"repo_path": "/abs/repo2"});
        assert_eq!(
            project_create_repo_path(Some(&snake)),
            Some(PathBuf::from("/abs/repo2"))
        );
        // Empty or absent path -> pure DB insert, no fence crossing.
        assert_eq!(
            project_create_repo_path(Some(&json!({"key": "DEMO", "repoPath": "  "}))),
            None
        );
        assert_eq!(
            project_create_repo_path(Some(&json!({"key": "DEMO"}))),
            None
        );
        assert_eq!(project_create_repo_path(None), None);
    }

    #[test]
    fn export_crossing_path_only_for_the_export_action() {
        let export = json!({"action": "export", "path": "/tmp/rs-export"});
        assert_eq!(
            project_export_path(Some(&export)),
            Some(PathBuf::from("/tmp/rs-export"))
        );
        // A path on any other patch is not a destination.
        assert_eq!(project_export_path(Some(&json!({"path": "/tmp/x"}))), None);
        assert_eq!(
            project_export_path(Some(&json!({"action": "prune", "path": "/tmp/x"}))),
            None
        );
        // An export with no path crosses nothing; the action itself rejects it.
        assert_eq!(
            project_export_path(Some(&json!({"action": "export"}))),
            None
        );
        assert_eq!(project_export_path(None), None);
    }

    #[test]
    fn reference_create_rejects_duplicate_names() {
        let mut config = ProjectSettingsFile {
            references: Some(vec![ProjectReference {
                name: "docs".to_string(),
                git: None,
                path: Some("/tmp/docs".to_string()),
                description: None,
                branch: None,
            }]),
            ..Default::default()
        };
        let payload = json!({"name": "docs", "path": "/tmp/other"});

        add_reference_to_config(&mut config, &payload).unwrap_err();
        assert_eq!(config.references.as_ref().unwrap().len(), 1);
    }

    #[test]
    fn reference_create_stores_local_path_without_git_fields() {
        let mut config = ProjectSettingsFile::default();
        let payload = json!({
            "name": "docs",
            "path": "/tmp/docs",
            "description": "Project docs"
        });

        let reference = add_reference_to_config(&mut config, &payload).unwrap();

        assert_eq!(reference.name, "docs");
        assert_eq!(reference.path.as_deref(), Some("/tmp/docs"));
        assert_eq!(reference.git, None);
        assert_eq!(reference.description.as_deref(), Some("Project docs"));
        assert_eq!(config.references.as_ref().unwrap().len(), 1);
    }

    #[test]
    fn reference_source_validation_requires_exactly_one_source() {
        let mut reference = ProjectReference {
            name: "bad".to_string(),
            git: None,
            path: None,
            description: None,
            branch: None,
        };
        assert!(validate_reference_source(&reference).is_err());

        reference.git = Some("https://example.com/repo.git".to_string());
        reference.path = Some("/tmp/repo".to_string());
        assert!(validate_reference_source(&reference).is_err());

        reference.git = None;
        reference.branch = Some("main".to_string());
        assert!(validate_reference_source(&reference).is_err());

        reference.branch = None;
        assert!(validate_reference_source(&reference).is_ok());
    }

    #[test]
    fn reference_patch_updates_present_fields_only_and_clears_nullable_fields() {
        let reference = ProjectReference {
            name: "docs".to_string(),
            git: Some("https://example.com/docs.git".to_string()),
            path: None,
            description: Some("Old docs".to_string()),
            branch: Some("main".to_string()),
        };
        let payload = json!({"description": null, "branch": null});

        let plan = plan_reference_patch(&reference, &payload).unwrap();

        assert!(plan.changed);
        assert!(!plan.source_changed);
        assert!(plan.description_present);
        assert!(plan.branch_changed);
        assert_eq!(
            plan.reference.git.as_deref(),
            Some("https://example.com/docs.git")
        );
        assert_eq!(plan.reference.path, None);
        assert_eq!(plan.reference.description, None);
        assert_eq!(plan.reference.branch, None);
    }

    #[test]
    fn reference_patch_rejects_empty_payload_and_missing_member() {
        let reference = ProjectReference {
            name: "docs".to_string(),
            git: None,
            path: Some("/tmp/docs".to_string()),
            description: None,
            branch: None,
        };
        plan_reference_patch(&reference, &json!({})).unwrap_err();

        let mut config = ProjectSettingsFile {
            references: Some(vec![reference]),
            ..Default::default()
        };
        patch_reference_in_config_pure(&mut config, "missing", &json!({"description": "Updated"}))
            .unwrap_err();
    }

    #[test]
    fn reference_patch_source_switch_requires_clearing_old_source() {
        let reference = ProjectReference {
            name: "docs".to_string(),
            git: None,
            path: Some("/tmp/docs".to_string()),
            description: None,
            branch: None,
        };

        plan_reference_patch(&reference, &json!({"git": "https://example.com/docs.git"}))
            .unwrap_err();

        let plan = plan_reference_patch(
            &reference,
            &json!({"git": "https://example.com/docs.git", "path": null, "branch": "main"}),
        )
        .unwrap();
        assert!(plan.changed);
        assert!(plan.source_changed);
        assert!(plan.branch_changed);
        assert_eq!(
            plan.reference.git.as_deref(),
            Some("https://example.com/docs.git")
        );
        assert_eq!(plan.reference.path, None);
        assert_eq!(plan.reference.branch.as_deref(), Some("main"));
    }

    #[test]
    fn reference_delete_removes_config_entry_without_clone_cleanup() {
        let mut config = ProjectSettingsFile {
            references: Some(vec![ProjectReference {
                name: "docs".to_string(),
                git: None,
                path: Some("/tmp/docs".to_string()),
                description: None,
                branch: None,
            }]),
            ..Default::default()
        };

        assert!(delete_reference_in_config(&mut config, "docs"));
        assert!(config.references.is_none());
    }

    #[test]
    fn patch_needs_fence_only_when_attaching_remote() {
        assert!(project_patch_has_remote(Some(&json!({
            "remoteUrl": "git@github.com:o/r.git"
        }))));
        // rename/hide are pure DB -> no git, no fence.
        assert!(!project_patch_has_remote(Some(&json!({"name": "Renamed"}))));
        assert!(!project_patch_has_remote(Some(&json!({"hidden": true}))));
        assert!(!project_patch_has_remote(Some(&json!({"remoteUrl": "  "}))));
        assert!(!project_patch_has_remote(None));
    }
}
