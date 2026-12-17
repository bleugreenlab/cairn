//! Orchestrator workflow-configuration operations (settings surface).
//!
//! Workflows are file-backed packages (`config::workflows`), listed and edited by
//! the Settings Workflows page. Unlike agents/skills/recipes they have NO
//! team-workspace authoring home, so scope resolution here is the simpler two-way
//! split of personal workspace (`config_dir`) vs a project's definitions layer.
//!
//! A project's layer comes from its configuration source. An in-tree project's
//! definitions are its checkout's `.cairn/`, written only through a reviewed
//! branch. A workspace-sourced project's definitions live in its project config
//! store: reads see the committed snapshot view, and a write is one store
//! transaction authored by the authenticated principal, never a file write into
//! the view or the checkout.
//!
//! The heavy generic scope machinery in [`super::config_resource`] is built
//! around the DB-shadow + team-workspace + copy model and a single `File` type;
//! a workflow's editor payload also carries the SCRIPT text (separate from the
//! manifest), so these methods are dedicated rather than routed through that
//! trait. They reuse the `config::workflows` loader for every read and its
//! validated `save_workflow` for every write, so a save round-trips through the
//! same load/validation path the loader uses.

use cairn_common::identity::PrincipalRef;
use cairn_config::library::{LibraryKind, LibraryRoots, Origin};
use std::path::{Path, PathBuf};

use crate::config::library_roots;
use crate::config::project_source_context::ProjectSourceContext;
use crate::config::workflows::{self as config_workflows, FileWorkflow, WorkflowBranchMode};
use crate::config::ConfigResult;
use crate::models::{slugify, SaveWorkflowConfig, WorkflowConfig, WorkflowConfigDetail};
use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect, WorkspaceSnapshot};

use super::config_resource::InvalidConfig;
use super::Orchestrator;

/// The store-relative path of one file in workflow package `id`. The store root
/// holds the library kind directories directly (no `.cairn/`).
fn store_package_path(id: &str, file: &str) -> String {
    format!("{}/{id}/{file}", LibraryKind::Workflow.dir())
}

/// The committed snapshot a workspace-sourced project's writes go through, or
/// `None` for an in-tree project (or no project).
fn workspace_snapshot(ctx: Option<&ProjectSourceContext>) -> Option<&WorkspaceSnapshot> {
    ctx.and_then(|ctx| ctx.workspace.as_ref())
}

/// Refuse a package id that is not one plain path component before it is joined
/// into a store path.
fn require_plain_id(id: &str) -> Result<(), String> {
    if config_workflows::is_plain_component(id) {
        Ok(())
    } else {
        Err(format!("Workflow id must be a plain name: {id}"))
    }
}

/// Map a loaded [`FileWorkflow`] to the API [`WorkflowConfig`] with the resolved
/// scope ids.
fn to_workflow_config(
    w: FileWorkflow,
    workspace_id: Option<String>,
    project_id: Option<String>,
    now: i32,
) -> WorkflowConfig {
    WorkflowConfig {
        id: w.id,
        name: w.name,
        description: w.description,
        script: w.script,
        branch: w.branch.as_str().to_string(),
        args_schema: w.args_schema,
        output: w.output,
        workspace_id,
        project_id,
        created_at: now,
        updated_at: now,
    }
}

/// Derive the visible id for an invalid package from its manifest error path
/// (`.../<id>/workflow.yaml` → `<id>`).
fn invalid_id(path: &Path) -> String {
    path.parent()
        .and_then(|p| p.file_name())
        .and_then(|n| n.to_str())
        .map(str::to_string)
        .unwrap_or_default()
}

fn now_ts() -> i32 {
    chrono::Utc::now().timestamp() as i32
}

/// Where the project layer's definitions actually live (the checkout's `.cairn/`
/// or a store snapshot view), which is what a project-layer load error's path
/// sits under.
fn project_definitions_root(roots: &LibraryRoots) -> Option<PathBuf> {
    roots.project.as_ref().map(|p| p.definitions_root.clone())
}

impl Orchestrator {
    fn emit_workflow_change(&self, action: &str, id: &str) {
        let _ = self.services.emitter.emit(
            "config-changed",
            serde_json::json!({ "entity_type": "workflow", "action": action, "id": id }),
        );
    }

    /// Commit `effects` to a workspace-sourced project's config store as one
    /// transaction planned on `snapshot`. A concurrent change to other files
    /// is kept; one to the same files is refused rather than overwritten.
    fn commit_workflow_store_effects(
        &self,
        snapshot: &WorkspaceSnapshot,
        principal: Option<&PrincipalRef>,
        message: &str,
        effects: &[StoreEffect],
    ) -> Result<(), String> {
        let project_id = snapshot.project_id();
        let principal = principal.ok_or_else(|| {
            format!(
                "Changing project {project_id}'s workspace-held config needs an authenticated caller to author the commit; no project config was changed."
            )
        })?;
        let publication = ProjectConfigStore::open(&self.config_dir, project_id)?
            .publish_file_effects(snapshot, principal, message, effects.to_vec())?;
        crate::execution::checks_main::config_publication::published(
            self,
            project_id,
            &publication.before,
            publication.after.sha(),
        );
        Ok(())
    }

    /// List workflow packages with optional scope filters, mirroring the
    /// skills/agents list semantics: both `None` aggregates the personal
    /// workspace plus every project; a `workspace_id` ("default") lists
    /// workspace-only; a `project_id` lists that project's own packages.
    pub fn list_workflow_configs(
        &self,
        workspace_id: Option<&str>,
        project_id: Option<&str>,
    ) -> Result<Vec<WorkflowConfig>, String> {
        let now = now_ts();
        let mut out = Vec::new();

        if workspace_id.is_none() && project_id.is_none() {
            for result in
                config_workflows::list_workflows(&LibraryRoots::workspace(&self.config_dir))?
            {
                if let ConfigResult::Ok(w) = result {
                    if !w.is_project_scoped() {
                        out.push(to_workflow_config(
                            w,
                            Some("default".to_string()),
                            None,
                            now,
                        ));
                    }
                }
            }
            for (pid, roots) in self.all_project_library_roots()? {
                for result in config_workflows::list_workflows(&roots)? {
                    if let ConfigResult::Ok(w) = result {
                        if w.is_project_scoped() {
                            out.push(to_workflow_config(w, None, Some(pid.clone()), now));
                        }
                    }
                }
            }
        } else {
            for result in config_workflows::list_workflows(&self.library_roots(project_id)?)? {
                if let ConfigResult::Ok(w) = result {
                    let include = match (workspace_id, project_id) {
                        (Some(_), None) => !w.is_project_scoped(),
                        (None, Some(_)) => w.is_project_scoped(),
                        _ => true,
                    };
                    if include {
                        let (ws, pj) = if w.is_project_scoped() {
                            (None, project_id.map(str::to_string))
                        } else {
                            (workspace_id.map(str::to_string), None)
                        };
                        out.push(to_workflow_config(w, ws, pj, now));
                    }
                }
            }
        }

        out.sort_by_key(|config| config.name.to_lowercase());
        Ok(out)
    }

    /// Load one workflow's manifest AND script text for the editor. Resolves
    /// project-then-workspace (project shadows workspace by id).
    pub fn get_workflow_config_detail(
        &self,
        id: &str,
        project_id: Option<&str>,
    ) -> Result<Option<WorkflowConfigDetail>, String> {
        let now = now_ts();
        let Some(w) = config_workflows::get_workflow(&self.library_roots(project_id)?, id)? else {
            return Ok(None);
        };
        let script_content = config_workflows::read_workflow_script(&w)?;
        let (ws, pj) = if w.is_project_scoped() {
            (None, project_id.map(str::to_string))
        } else {
            (Some("default".to_string()), None)
        };
        Ok(Some(WorkflowConfigDetail {
            config: to_workflow_config(w, ws, pj, now),
            script_content,
        }))
    }

    /// Create or update a workflow package (`workflow.yaml` + script). Exactly one
    /// of `workspace_id` / `project_id` selects the write scope. The manifest is
    /// validated through the loader's path before anything is written. A
    /// workspace-sourced project's package is committed to its config store
    /// authored by `principal`.
    pub fn save_workflow_config(
        &self,
        input: SaveWorkflowConfig,
        principal: Option<&PrincipalRef>,
    ) -> Result<WorkflowConfig, String> {
        if input.workspace_id.is_some() == input.project_id.is_some() {
            return Err("Exactly one of workspaceId or projectId must be set".to_string());
        }
        let is_project = input.project_id.is_some();
        let project_ctx: Option<ProjectSourceContext> = input
            .project_id
            .as_deref()
            .map(|pid| self.project_source_context(pid))
            .transpose()?;
        let roots = library_roots::roots(&self.config_dir, project_ctx.as_ref());
        let layer = if is_project {
            roots
                .project_origin()
                .ok_or("Project path required for project-scoped workflow")?
        } else {
            Origin::Workspace
        };

        let explicit_id = input.id.clone().filter(|s| !s.trim().is_empty());
        let minted = explicit_id.is_none();
        let id = explicit_id.unwrap_or_else(|| slugify(&input.name));
        if id.trim().is_empty() {
            return Err("Workflow name must produce a non-empty id".to_string());
        }
        if minted {
            let exists = match workspace_snapshot(project_ctx.as_ref()) {
                Some(snapshot) => snapshot
                    .file(&store_package_path(&id, "workflow.yaml"))?
                    .is_some(),
                None => roots
                    .layer_dir(LibraryKind::Workflow, &layer)
                    .is_some_and(|dir| dir.join(&id).exists()),
            };
            if exists {
                return Err(format!(
                    "Workflow `{id}` already exists {}; nothing was changed.",
                    if is_project {
                        "in this project"
                    } else {
                        "in the workspace"
                    }
                ));
            }
        }

        let branch = match input.branch.as_deref() {
            None | Some("") => WorkflowBranchMode::None,
            Some(v) => {
                WorkflowBranchMode::parse(v).ok_or_else(|| format!("Invalid branch mode: {v}"))?
            }
        };
        let script = input
            .script
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| config_workflows::DEFAULT_SCRIPT.to_string());

        let spec = config_workflows::SaveWorkflowSpec {
            id: &id,
            name: &input.name,
            description: &input.description,
            script: &script,
            branch,
            args_schema: input.args_schema.as_ref(),
            output: input.output.as_ref(),
            script_content: &input.script_content,
            layer: &layer,
        };
        let message = format!("cairn: save workflow {id}");
        if let Some(snapshot) = workspace_snapshot(project_ctx.as_ref()) {
            let effects: Vec<StoreEffect> = config_workflows::workflow_package_files(&spec)?
                .into_iter()
                .map(|(file, content)| StoreEffect::Write {
                    path: store_package_path(&id, &file),
                    bytes: content.into_bytes(),
                })
                .collect();
            self.commit_workflow_store_effects(snapshot, principal, &message, &effects)?;
        } else if let Some((staged, _)) = operator_staged_roots(project_ctx.as_ref(), &roots)? {
            // A package git ignores is read in first, so its other files are
            // kept and the save writes over what it read, in place.
            if let Some(dir) = staged.layer_dir(LibraryKind::Workflow, &layer) {
                crate::config::operator_save::stage_ignored(&dir.join(&id))?;
            }
            // The operator's save commits its staged copy once this returns.
            config_workflows::save_workflow(&staged, &spec)?;
        } else {
            let project_path = project_ctx.as_ref().map(|ctx| ctx.checkout.as_path());
            crate::config::ensure_project_config_write_allowed(project_path)?;
            let dest = config_workflows::save_workflow(&roots, &spec)?;
            crate::config::commit_and_maybe_push(
                &[dest],
                &message,
                Some(project_path.unwrap_or(self.config_dir.as_path())),
            );
        }
        self.emit_workflow_change("saved", &id);

        let now = now_ts();
        Ok(WorkflowConfig {
            id,
            name: input.name,
            description: input.description,
            script,
            branch: branch.as_str().to_string(),
            args_schema: input.args_schema,
            output: input.output,
            workspace_id: if is_project {
                None
            } else {
                Some(input.workspace_id.unwrap_or_else(|| "default".to_string()))
            },
            project_id: input.project_id,
            created_at: now,
            updated_at: now,
        })
    }

    /// Delete a workflow package. `workspace_id` is accepted for parity with the
    /// other config deletes; workflows have no team-workspace home, so it is only
    /// ever `"default"`/`None` and does not reroute the write. A
    /// workspace-sourced project's package (valid or not) is removed from its
    /// config store in one transaction authored by `principal`; with no project
    /// package the delete falls through to the inherited one, as for in-tree.
    pub fn delete_workflow_config(
        &self,
        id: &str,
        project_id: Option<&str>,
        _workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<(), String> {
        let project_ctx: Option<ProjectSourceContext> = project_id
            .map(|pid| self.project_source_context(pid))
            .transpose()?;
        if let Some(snapshot) = workspace_snapshot(project_ctx.as_ref()) {
            require_plain_id(id)?;
            let prefix = store_package_path(id, "");
            let effects: Vec<StoreEffect> = snapshot
                .files()
                .keys()
                .filter(|path| path.starts_with(&prefix))
                .map(|path| StoreEffect::Delete { path: path.clone() })
                .collect();
            if !effects.is_empty() {
                self.commit_workflow_store_effects(
                    snapshot,
                    principal,
                    &format!("cairn: delete workflow {id}"),
                    &effects,
                )?;
                self.emit_workflow_change("removed", id);
                return Ok(());
            }
        }
        let project_path = project_ctx.as_ref().map(|ctx| ctx.checkout.as_path());
        let checkout_roots = library_roots::roots(&self.config_dir, project_ctx.as_ref());
        let (roots, operator_save) =
            match operator_staged_roots(project_ctx.as_ref(), &checkout_roots)? {
                Some((staged, _)) => (staged, true),
                None => (checkout_roots.clone(), false),
            };
        if operator_save {
            if let Some(existing) = config_workflows::get_workflow(&checkout_roots, id)? {
                if existing.origin.is_project() {
                    crate::config::operator_save::stage_ignored(&existing.dir_path)?;
                }
            }
        }
        let mut deletes_project_package = false;
        if let Some(existing) = config_workflows::get_workflow(&roots, id)? {
            if existing.origin.is_project() {
                crate::config::operator_save::ensure_write_allowed(Some(&existing.dir_path))?;
                deletes_project_package = true;
            }
        }
        let changed = config_workflows::delete_workflow(&roots, id, None)?;
        // The operator's save commits a deletion from its staged copy itself.
        if let Some(changed) = changed.filter(|_| !(operator_save && deletes_project_package)) {
            let root: &Path = project_path.unwrap_or(self.config_dir.as_path());
            crate::config::commit_and_maybe_push(
                std::slice::from_ref(&changed),
                &format!("cairn: delete workflow {id}"),
                Some(root),
            );
        }
        self.emit_workflow_change("removed", id);
        Ok(())
    }

    /// Copy a workflow package (from any scope) into a target scope under a chosen
    /// id. A same-id copy into a project shadows the inherited workspace package;
    /// a new id is additive. Hard copy: the whole package directory is duplicated.
    /// Into a workspace-sourced project the package's files are committed to its
    /// config store authored by `principal`.
    pub fn copy_workflow_config(
        &self,
        source_id: &str,
        source_project_id: Option<&str>,
        target_id: &str,
        target_project_id: Option<&str>,
        target_workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<WorkflowConfig, String> {
        // Preserve the target id byte-for-byte. A same-id copy must shadow the
        // source package by its EXACT directory id: ids come straight from the
        // package directory name and are not required to be `slugify` output, so
        // normalizing here would change a legitimate id like `RepoAudit` (breaking
        // the shadow) or collapse a non-ASCII id to the empty string (targeting the
        // workflows root). The UI passes the source id for copy-to-edit;
        // display-name defense lives at that call site, not here.
        if target_id.trim().is_empty() {
            return Err("Copy target id must not be empty".to_string());
        }
        let source =
            config_workflows::get_workflow(&self.library_roots(source_project_id)?, source_id)?
                .ok_or_else(|| format!("Workflow not found: {source_id}"))?;

        let is_project = target_project_id.is_some();
        let already_exists = || {
            format!(
                "Workflow '{target_id}' already exists in {}",
                if is_project {
                    "this project"
                } else {
                    "workspace scope"
                }
            )
        };
        let target_ctx: Option<ProjectSourceContext> = target_project_id
            .map(|pid| self.project_source_context(pid))
            .transpose()?;
        let message = format!("cairn: copy workflow {target_id}");
        if let Some(snapshot) = workspace_snapshot(target_ctx.as_ref()) {
            require_plain_id(target_id)?;
            let manifest = store_package_path(target_id, config_workflows::MANIFEST_FILE);
            if snapshot.files().contains_key(&manifest) {
                return Err(already_exists());
            }
            let effects: Vec<StoreEffect> = config_workflows::read_package_files(&source.dir_path)?
                .into_iter()
                .map(|(file, bytes)| StoreEffect::Write {
                    path: store_package_path(target_id, &file),
                    bytes,
                })
                .collect();
            self.commit_workflow_store_effects(snapshot, principal, &message, &effects)?;
        } else if let Some(staged) = target_ctx
            .as_ref()
            .map(crate::config::operator_save::staged_checkout)
            .transpose()?
            .flatten()
        {
            // The operator's save commits its staged copy once this returns.
            let dest_dir = cairn_config::project_source::library_kind_dir(&staged, "workflows")
                .join(target_id);
            if dest_dir.join(config_workflows::MANIFEST_FILE).exists() {
                return Err(already_exists());
            }
            config_workflows::copy_workflow_package(&source.dir_path, &dest_dir)?;
            self.emit_workflow_change("created", target_id);
            let roots = library_roots::roots(&self.config_dir, target_ctx.as_ref());
            let staged_roots = operator_staged_roots(target_ctx.as_ref(), &roots)?
                .map(|(roots, _)| roots)
                .unwrap_or(roots);
            let copied = config_workflows::get_workflow(&staged_roots, target_id)?
                .ok_or_else(|| "Copied workflow failed to load".to_string())?;
            return Ok(to_workflow_config(
                copied,
                None,
                target_project_id.map(str::to_string),
                now_ts(),
            ));
        } else {
            let target_project_path = target_ctx.as_ref().map(|ctx| ctx.checkout.as_path());
            let dest_workflows_dir = match target_project_path {
                Some(p) => cairn_config::project_source::library_kind_dir(p, "workflows"),
                None => self.config_dir.join("workflows"),
            };
            let dest_dir = dest_workflows_dir.join(target_id);
            if dest_dir.join(config_workflows::MANIFEST_FILE).exists() {
                return Err(already_exists());
            }
            crate::config::ensure_project_config_write_allowed(target_project_path)?;
            config_workflows::copy_workflow_package(&source.dir_path, &dest_dir)?;
            crate::config::commit_and_maybe_push(
                &[dest_dir],
                &message,
                Some(target_project_path.unwrap_or(self.config_dir.as_path())),
            );
        }
        self.emit_workflow_change("created", target_id);

        // Re-resolve: a store commit published a new snapshot view.
        let copied =
            config_workflows::get_workflow(&self.library_roots(target_project_id)?, target_id)?
                .ok_or_else(|| "Copied workflow failed to load".to_string())?;
        let now = now_ts();
        let (ws, pj) = if is_project {
            (None, target_project_id.map(str::to_string))
        } else {
            (
                Some(target_workspace_id.unwrap_or("default").to_string()),
                None,
            )
        };
        Ok(to_workflow_config(copied, ws, pj, now))
    }

    /// Every workflow package that failed to load, for the Settings invalid-config
    /// surface. Scope arms mirror [`Orchestrator::list_workflow_configs`].
    pub(crate) fn list_invalid_workflow_configs(
        &self,
        workspace_id: Option<&str>,
        project_id: Option<&str>,
    ) -> Result<Vec<InvalidConfig>, String> {
        let mut invalid = Vec::new();
        let mut push = |path: &Path, error: String, pid: Option<String>| {
            invalid.push(InvalidConfig {
                id: invalid_id(path),
                entity_type: "workflow".to_string(),
                path: path.to_string_lossy().into_owned(),
                project_id: pid,
                error,
            });
        };

        if workspace_id.is_none() && project_id.is_none() {
            for result in
                config_workflows::list_workflows(&LibraryRoots::workspace(&self.config_dir))?
            {
                if let ConfigResult::Err { path, error } = result {
                    push(&path, error, None);
                }
            }
            for (pid, roots) in self.all_project_library_roots()? {
                let Some(definitions_root) = project_definitions_root(&roots) else {
                    continue;
                };
                for result in config_workflows::list_workflows(&roots)? {
                    if let ConfigResult::Err { path, error } = result {
                        if path.starts_with(&definitions_root) {
                            push(&path, error, Some(pid.clone()));
                        }
                    }
                }
            }
        } else {
            let roots = self.library_roots(project_id)?;
            let definitions_root = project_definitions_root(&roots);
            for result in config_workflows::list_workflows(&roots)? {
                if let ConfigResult::Err { path, error } = result {
                    let is_project_err = definitions_root
                        .as_deref()
                        .map(|root| path.starts_with(root))
                        .unwrap_or(false);
                    let include = match (workspace_id, project_id) {
                        (Some(_), None) => !is_project_err,
                        (None, Some(_)) => is_project_err,
                        _ => true,
                    };
                    if include {
                        let pid = is_project_err
                            .then(|| project_id.map(str::to_string))
                            .flatten();
                        push(&path, error, pid);
                    }
                }
            }
        }

        invalid.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(invalid)
    }
}

/// `roots` with the project layer at the operator save's staged copy, when the
/// current invoke is the operator's own Settings save of an in-tree project.
fn operator_staged_roots(
    project: Option<&ProjectSourceContext>,
    roots: &cairn_config::library::LibraryRoots,
) -> Result<Option<(cairn_config::library::LibraryRoots, PathBuf)>, String> {
    match project {
        Some(project) => crate::config::operator_save::staged_roots(project, roots.clone()),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::project_config_store::ProjectConfigStore;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use std::sync::Arc;
    use tempfile::tempdir;

    fn write_workflow(dir: &Path, manifest: &str) {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join("workflow.yaml"), manifest).unwrap();
        std::fs::write(dir.join("main.ts"), "// script\n").unwrap();
    }

    async fn orch_with_project(config_dir: &Path, project_dir: &Path) -> Orchestrator {
        orch_with_project_source(config_dir, project_dir, "in_tree").await
    }

    async fn orch_with_project_source(
        config_dir: &Path,
        project_dir: &Path,
        config_source: &str,
    ) -> Orchestrator {
        let local = Arc::new(cairn_core_base::storage::migrated_test_db("wf-cfg-local.db").await);
        let repo = project_dir.to_string_lossy().to_string();
        local
            .execute(
                "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at, is_workspace, config_source)
                 VALUES ('proj1', 'default', 'Proj One', 'proj', ?1, 1, 1, 0, ?2)",
                (repo, config_source.to_string()),
            )
            .await
            .unwrap();
        let index =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let dbs = Arc::new(DbState::new(local, index));
        let services = Arc::new(TestServicesBuilder::new().build());
        OrchestratorBuilder::new(
            dbs,
            services,
            config_dir.to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn lists_both_scopes_and_reads_detail() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("cairn-home");
        std::fs::create_dir_all(&config_dir).unwrap();
        let project_dir = temp.path().join("proj");
        std::fs::create_dir_all(&project_dir).unwrap();

        write_workflow(
            &config_dir.join("workflows").join("ws-flow"),
            "name: WS Flow\ndescription: workspace\n",
        );
        write_workflow(
            &project_dir
                .join(".cairn")
                .join("workflows")
                .join("proj-flow"),
            "name: Proj Flow\ndescription: project\nbranch: inherit\n",
        );

        let orch = orch_with_project(&config_dir, &project_dir).await;
        crate::config::trust_for_test(&project_dir, "PROJ");

        // Both scopes aggregate.
        let all = orch.list_workflow_configs(None, None).unwrap();
        assert_eq!(all.len(), 2);
        let ws = all.iter().find(|w| w.id == "ws-flow").unwrap();
        assert_eq!(ws.workspace_id.as_deref(), Some("default"));
        assert!(ws.project_id.is_none());
        let proj = all.iter().find(|w| w.id == "proj-flow").unwrap();
        assert_eq!(proj.project_id.as_deref(), Some("proj1"));
        assert_eq!(proj.branch, "inherit");

        // Workspace-only filter drops the project package.
        let ws_only = orch.list_workflow_configs(Some("default"), None).unwrap();
        assert_eq!(ws_only.len(), 1);
        assert_eq!(ws_only[0].id, "ws-flow");

        // Project-only filter drops the workspace package.
        let proj_only = orch.list_workflow_configs(None, Some("proj1")).unwrap();
        assert_eq!(proj_only.len(), 1);
        assert_eq!(proj_only[0].id, "proj-flow");

        // Detail carries the script text.
        let detail = orch
            .get_workflow_config_detail("ws-flow", None)
            .unwrap()
            .unwrap();
        assert_eq!(detail.config.name, "WS Flow");
        assert_eq!(detail.script_content, "// script\n");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn save_create_update_and_delete_roundtrip() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("cairn-home");
        std::fs::create_dir_all(&config_dir).unwrap();
        let project_dir = temp.path().join("proj");
        std::fs::create_dir_all(&project_dir).unwrap();
        let orch = orch_with_project(&config_dir, &project_dir).await;

        // Create at workspace scope; id derives from the name.
        let created = orch
            .save_workflow_config(
                SaveWorkflowConfig {
                    id: None,
                    name: "My Flow".to_string(),
                    description: "desc".to_string(),
                    script: None,
                    branch: Some("inherit".to_string()),
                    args_schema: Some(serde_json::json!({
                        "type": "object",
                        "properties": { "topic": { "type": "string" } },
                        "required": ["topic"],
                    })),
                    output: None,
                    script_content: "export {};\n".to_string(),
                    workspace_id: Some("default".to_string()),
                    project_id: None,
                },
                None,
            )
            .unwrap();
        assert_eq!(created.id, "my-flow");
        assert_eq!(created.branch, "inherit");

        // Re-read round-trips manifest + script.
        let detail = orch
            .get_workflow_config_detail("my-flow", None)
            .unwrap()
            .unwrap();
        assert_eq!(detail.config.description, "desc");
        assert_eq!(
            detail.config.args_schema.as_ref().unwrap()["required"][0],
            "topic"
        );
        assert_eq!(detail.script_content, "export {};\n");

        // Update changes the manifest.
        orch.save_workflow_config(
            SaveWorkflowConfig {
                id: Some("my-flow".to_string()),
                name: "My Flow".to_string(),
                description: "updated".to_string(),
                script: None,
                branch: Some("none".to_string()),
                args_schema: None,
                output: None,
                script_content: "export {};\n// v2\n".to_string(),
                workspace_id: Some("default".to_string()),
                project_id: None,
            },
            None,
        )
        .unwrap();
        let after = orch
            .get_workflow_config_detail("my-flow", None)
            .unwrap()
            .unwrap();
        assert_eq!(after.config.description, "updated");
        assert_eq!(after.config.branch, "none");
        assert!(after.config.args_schema.is_none());
        assert_eq!(after.script_content, "export {};\n// v2\n");

        // An invalid args schema is rejected as a save error.
        let err = orch.save_workflow_config(
            SaveWorkflowConfig {
                id: Some("my-flow".to_string()),
                name: "My Flow".to_string(),
                description: "x".to_string(),
                script: None,
                branch: None,
                args_schema: Some(serde_json::json!({ "type": "string", "pattern": "(" })),
                output: None,
                script_content: "x".to_string(),
                workspace_id: Some("default".to_string()),
                project_id: None,
            },
            None,
        );
        assert!(err.is_err());

        // A new save whose name mints an existing id is refused untouched.
        let refused = orch
            .save_workflow_config(
                SaveWorkflowConfig {
                    id: None,
                    name: "Mý Flow".to_string(),
                    description: "other".to_string(),
                    script: None,
                    branch: None,
                    args_schema: None,
                    output: None,
                    script_content: "// other\n".to_string(),
                    workspace_id: Some("default".to_string()),
                    project_id: None,
                },
                None,
            )
            .unwrap_err();
        assert!(
            refused.contains("`my-flow` already exists in the workspace"),
            "{refused}"
        );
        let kept = orch
            .get_workflow_config_detail("my-flow", None)
            .unwrap()
            .unwrap();
        assert_eq!(kept.config.description, "updated");
        assert_eq!(kept.script_content, "export {};\n// v2\n");

        // Delete removes it.
        orch.delete_workflow_config("my-flow", None, Some("default"), None)
            .unwrap();
        assert!(orch
            .get_workflow_config_detail("my-flow", None)
            .unwrap()
            .is_none());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn copy_workspace_into_project_shadows_by_id() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("cairn-home");
        std::fs::create_dir_all(&config_dir).unwrap();
        let project_dir = temp.path().join("proj");
        std::fs::create_dir_all(&project_dir).unwrap();
        write_workflow(
            &config_dir.join("workflows").join("shared"),
            "name: Shared\ndescription: ws\n",
        );
        let orch = orch_with_project(&config_dir, &project_dir).await;

        let copied = orch
            .copy_workflow_config("shared", None, "shared", Some("proj1"), None, None)
            .unwrap();
        assert_eq!(copied.project_id.as_deref(), Some("proj1"));
        assert!(project_dir
            .join(".cairn")
            .join("workflows")
            .join("shared")
            .join("main.ts")
            .exists());

        // A second copy onto the existing project package is rejected.
        assert!(orch
            .copy_workflow_config("shared", None, "shared", Some("proj1"), None, None)
            .is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn copy_preserves_exact_source_id() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("cairn-home");
        std::fs::create_dir_all(&config_dir).unwrap();
        let project_dir = temp.path().join("proj");
        std::fs::create_dir_all(&project_dir).unwrap();
        // A manually-authored workspace workflow whose id is NOT a `slugify`
        // output (`slugify("RepoAudit") == "repoaudit"`).
        write_workflow(
            &config_dir.join("workflows").join("RepoAudit"),
            "name: Repo Audit\ndescription: ws\n",
        );
        let orch = orch_with_project(&config_dir, &project_dir).await;

        // Copy-to-edit passes the exact source id; the project copy shadows it
        // byte-for-byte — no normalization that would change `RepoAudit`.
        let copied = orch
            .copy_workflow_config("RepoAudit", None, "RepoAudit", Some("proj1"), None, None)
            .unwrap();
        assert_eq!(copied.id, "RepoAudit");
        assert_eq!(copied.project_id.as_deref(), Some("proj1"));
        // The destination directory is named with the EXACT source id (not a
        // slug). Checked via the directory entry name rather than path existence,
        // since a case-insensitive filesystem would resolve a `repoaudit` path to
        // the same directory and hide a normalization bug.
        let entries: Vec<String> = std::fs::read_dir(project_dir.join(".cairn").join("workflows"))
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["RepoAudit".to_string()]);
        assert!(project_dir
            .join(".cairn")
            .join("workflows")
            .join("RepoAudit")
            .join("main.ts")
            .exists());
    }

    fn store_author() -> PrincipalRef {
        PrincipalRef::Machine {
            device_id: "test-device".into(),
        }
    }

    fn project_save(id: &str, script_content: &str) -> SaveWorkflowConfig {
        SaveWorkflowConfig {
            id: Some(id.to_string()),
            name: id.to_string(),
            description: "store".to_string(),
            script: None,
            branch: None,
            args_schema: None,
            output: None,
            script_content: script_content.to_string(),
            workspace_id: None,
            project_id: Some("proj1".to_string()),
        }
    }

    fn store_head(config_dir: &Path) -> cairn_core_base::project_config_store::WorkspaceSnapshot {
        ProjectConfigStore::open(config_dir, "proj1")
            .unwrap()
            .snapshot()
            .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn workspace_project_reads_and_writes_only_its_config_store() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("cairn-home");
        std::fs::create_dir_all(&config_dir).unwrap();
        let project_dir = temp.path().join("proj");
        let tree_workflows = project_dir.join(".cairn").join("workflows");
        // A trusted, planted checkout package must stay inert for a workspace-sourced project.
        write_workflow(
            &tree_workflows.join("tree-flow"),
            "name: Tree Flow\ndescription: planted\n",
        );
        crate::config::trust_for_test(&project_dir, "PROJ");
        ProjectConfigStore::initialize(&config_dir, "proj1", &store_author()).unwrap();
        let orch = orch_with_project_source(&config_dir, &project_dir, "workspace").await;

        assert!(orch
            .list_workflow_configs(None, Some("proj1"))
            .unwrap()
            .is_empty());
        assert!(orch
            .get_workflow_config_detail("tree-flow", Some("proj1"))
            .unwrap()
            .is_none());

        // Without an authenticated author the store write is refused and HEAD stays put.
        let initial = store_head(&config_dir);
        assert!(orch
            .save_workflow_config(project_save("store-flow", "// v1\n"), None)
            .is_err());
        assert_eq!(store_head(&config_dir).sha(), initial.sha());

        let author = store_author();
        orch.save_workflow_config(project_save("store-flow", "// v1\n"), Some(&author))
            .unwrap();
        let saved = store_head(&config_dir);
        assert_ne!(saved.sha(), initial.sha());
        assert_eq!(
            saved
                .file("workflows/store-flow/main.ts")
                .unwrap()
                .as_deref(),
            Some(b"// v1\n".as_slice())
        );
        let log = std::process::Command::new("git")
            .arg("-C")
            .arg(saved.repo_path())
            .args(["log", "-1", "--format=%an%n%B", saved.sha()])
            .output()
            .unwrap();
        let log = String::from_utf8(log.stdout).unwrap();
        assert!(log.starts_with("Cairn machine"), "{log}");
        assert!(log.contains("cairn: save workflow store-flow"), "{log}");

        let listed = orch.list_workflow_configs(None, Some("proj1")).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, "store-flow");
        assert_eq!(listed[0].project_id.as_deref(), Some("proj1"));
        let all = orch.list_workflow_configs(None, None).unwrap();
        assert!(all.iter().any(|w| w.id == "store-flow"));
        assert!(all.iter().all(|w| w.id != "tree-flow"));
        let detail = orch
            .get_workflow_config_detail("store-flow", Some("proj1"))
            .unwrap()
            .unwrap();
        assert_eq!(detail.script_content, "// v1\n");

        // Copying a workspace package in commits its files to the store.
        write_workflow(
            &config_dir.join("workflows").join("shared"),
            "name: Shared\ndescription: ws\n",
        );
        let copied = orch
            .copy_workflow_config("shared", None, "shared", Some("proj1"), None, Some(&author))
            .unwrap();
        assert_eq!(copied.project_id.as_deref(), Some("proj1"));
        assert!(store_head(&config_dir)
            .file("workflows/shared/main.ts")
            .unwrap()
            .is_some());
        assert!(orch
            .copy_workflow_config("shared", None, "shared", Some("proj1"), None, Some(&author))
            .is_err());

        orch.delete_workflow_config("store-flow", Some("proj1"), None, Some(&author))
            .unwrap();
        let after = store_head(&config_dir);
        assert!(after
            .files()
            .keys()
            .all(|path| !path.starts_with("workflows/store-flow/")));
        // The old commit stays readable after the delete.
        assert!(ProjectConfigStore::open(&config_dir, "proj1")
            .unwrap()
            .snapshot_at(saved.sha())
            .unwrap()
            .file("workflows/store-flow/workflow.yaml")
            .unwrap()
            .is_some());

        // No store edit ever touched the checkout.
        let tree_entries: Vec<String> = std::fs::read_dir(&tree_workflows)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(tree_entries, vec!["tree-flow".to_string()]);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn invalid_package_surfaces_in_invalid_list() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("cairn-home");
        let dir = config_dir.join("workflows").join("broken");
        std::fs::create_dir_all(&dir).unwrap();
        // Manifest present but no script entry -> invalid on load.
        std::fs::write(dir.join("workflow.yaml"), "name: Broken\n").unwrap();
        let project_dir = temp.path().join("proj");
        std::fs::create_dir_all(&project_dir).unwrap();
        let orch = orch_with_project(&config_dir, &project_dir).await;

        // It does not appear in the valid list...
        assert!(orch.list_workflow_configs(None, None).unwrap().is_empty());
        // ...but does appear in the invalid list, keyed by its dir id.
        let invalid = orch.list_invalid_workflow_configs(None, None).unwrap();
        assert_eq!(invalid.len(), 1);
        assert_eq!(invalid[0].id, "broken");
        assert_eq!(invalid[0].entity_type, "workflow");
    }
}
