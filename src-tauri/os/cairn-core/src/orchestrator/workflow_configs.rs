use cairn_common::identity::PrincipalRef;
use cairn_config::library::{LibraryKind, LibraryRoots, Origin};
use std::path::{Path, PathBuf};

use crate::config::ConfigResult;
use crate::models::{slugify, SaveWorkflowConfig, WorkflowConfig, WorkflowConfigDetail};
use cairn_config::workflows::{self as config_workflows, FileWorkflow, WorkflowBranchMode};
use cairn_core_base::library_roots;
use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect, WorkspaceSnapshot};
use cairn_core_base::project_source_context::ProjectSourceContext;

use super::config_resource::{layer_of, scope_origin, InvalidConfig};
use super::Orchestrator;

fn store_package_path(id: &str, file: &str) -> String {
    format!("{}/{id}/{file}", LibraryKind::Workflow.dir())
}

fn workspace_snapshot(ctx: Option<&ProjectSourceContext>) -> Option<&WorkspaceSnapshot> {
    ctx.and_then(|ctx| ctx.workspace.as_ref())
}

fn require_plain_id(id: &str) -> Result<(), String> {
    if config_workflows::is_plain_component(id) {
        Ok(())
    } else {
        Err(format!("Workflow id must be a plain name: {id}"))
    }
}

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
        cairn_checks::main_cadence::config_publication::published(
            &self.checks_host(),
            project_id,
            &publication.before,
            publication.after.sha(),
        );
        Ok(())
    }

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
            if let Some(dir) = staged.layer_dir(LibraryKind::Workflow, &layer) {
                cairn_core_base::operator_save::stage_ignored(&dir.join(&id))?;
            }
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
        let layer = scope_origin(&roots);
        if operator_save {
            if let Some(dir) = config_workflows::workflow_dir_in(&checkout_roots, &layer, id)? {
                cairn_core_base::operator_save::stage_ignored(&dir)?;
            }
        }
        let dir = config_workflows::workflow_dir_in(&roots, &layer, id)?
            .ok_or_else(|| format!("Workflow not found in {}: {id}", layer.place()))?;
        if layer.is_project() {
            cairn_core_base::operator_save::ensure_write_allowed(Some(&dir))?;
        }
        let changed = config_workflows::delete_workflow(&roots, id, Some(&layer))?;
        if operator_save && changed.is_some() {
            let project_id = project_id.map(str::to_owned);
            let orch = self.clone();
            let name = id.to_owned();
            cairn_core_base::operator_save::describe_reset(id, move || {
                let live_roots = orch.library_roots(project_id.as_deref())?;
                config_workflows::get_workflow(&live_roots, &name)
                    .map(|workflow| workflow.map(|workflow| workflow.origin))
            });
        }
        if let Some(changed) = changed.filter(|_| !operator_save) {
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

    pub fn copy_workflow_config(
        &self,
        source_id: &str,
        source_project_id: Option<&str>,
        target_id: &str,
        target_project_id: Option<&str>,
        target_workspace_id: Option<&str>,
        principal: Option<&PrincipalRef>,
    ) -> Result<WorkflowConfig, String> {
        // WHY: package ids are directory names, not `slugify` output, so normalizing
        // would break a same-id shadow (`RepoAudit`) or collapse a non-ASCII id to the
        // workflows root.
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
        let target_roots = library_roots::roots(&self.config_dir, target_ctx.as_ref());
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
        } else if let Some((staged_roots, staged)) =
            operator_staged_roots(target_ctx.as_ref(), &target_roots)?
        {
            let dest_dir = cairn_config::project_source::library_kind_dir(&staged, "workflows")
                .join(target_id);
            if dest_dir.join(config_workflows::MANIFEST_FILE).exists() {
                return Err(already_exists());
            }
            config_workflows::copy_workflow_package(&source.dir_path, &dest_dir)?;
            self.emit_workflow_change("created", target_id);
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

    #[doc(hidden)]
    pub fn list_invalid_workflow_configs(
        &self,
        workspace_id: Option<&str>,
        project_id: Option<&str>,
    ) -> Result<Vec<InvalidConfig>, String> {
        let mut invalid = Vec::new();
        let mut push = |roots: &LibraryRoots, path: &Path, error: String, pid: Option<String>| {
            invalid.push(InvalidConfig {
                id: invalid_id(path),
                entity_type: "workflow".to_string(),
                path: path.to_string_lossy().into_owned(),
                project_id: pid,
                origin: layer_of(roots, path),
                error,
            });
        };

        if workspace_id.is_none() && project_id.is_none() {
            let workspace = LibraryRoots::workspace(&self.config_dir);
            for result in config_workflows::list_workflows(&workspace)? {
                if let ConfigResult::Err { path, error } = result {
                    push(&workspace, &path, error, None);
                }
            }
            for (pid, roots) in self.all_project_library_roots()? {
                let Some(definitions_root) = project_definitions_root(&roots) else {
                    continue;
                };
                for result in config_workflows::list_workflows(&roots)? {
                    if let ConfigResult::Err { path, error } = result {
                        if path.starts_with(&definitions_root) {
                            push(&roots, &path, error, Some(pid.clone()));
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
                        push(&roots, &path, error, pid);
                    }
                }
            }
        }

        invalid.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(invalid)
    }
}

fn operator_staged_roots(
    project: Option<&ProjectSourceContext>,
    roots: &cairn_config::library::LibraryRoots,
) -> Result<Option<(cairn_config::library::LibraryRoots, PathBuf)>, String> {
    if let Some((_, error)) = &roots.unavailable_project {
        return Err(error.clone());
    }
    let Some(project) = project else {
        return Ok(None);
    };
    let staged = cairn_core_base::operator_save::staged_roots(project, roots.clone())?;
    if staged.is_none() && roots.recorded_project.is_some() {
        return Err(
            "The recorded project library is read-only outside an attributed Settings save."
                .to_string(),
        );
    }
    Ok(staged)
}
