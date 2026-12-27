mod definitions;
use super::RequestedLayer;
use cairn_config::library::{LibraryKind, LibraryKindLayout};
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode, McpCallbackRequest};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::{
    ResourceFileMutation, ResourceFilePlan, ResourceMutationFailure,
};
use cairn_core::internal::runs::branch;
use cairn_core_base::run_context;
use cairn_uri::CairnResource;
use std::collections::BTreeMap;

fn address(r: &CairnResource) -> Option<(LibraryKind, Option<&str>, Option<&str>)> {
    use CairnResource::*;
    Some(match r {
        Addons => (LibraryKind::Addon, None, None),
        ProjectAddons { project } => (LibraryKind::Addon, Some(project), None),
        Addon { addon_id } => (LibraryKind::Addon, None, Some(addon_id)),
        ProjectAddon { project, addon_id } => (LibraryKind::Addon, Some(project), Some(addon_id)),
        Agents => (LibraryKind::Agent, None, None),
        ProjectAgents { project } => (LibraryKind::Agent, Some(project), None),
        Agent { agent_id } => (LibraryKind::Agent, None, Some(agent_id)),
        ProjectAgent { project, agent_id } => (LibraryKind::Agent, Some(project), Some(agent_id)),
        Recipes => (LibraryKind::Recipe, None, None),
        ProjectRecipes { project } => (LibraryKind::Recipe, Some(project), None),
        Recipe { recipe_id } => (LibraryKind::Recipe, None, Some(recipe_id)),
        ProjectRecipe { project, recipe_id } => {
            (LibraryKind::Recipe, Some(project), Some(recipe_id))
        }
        Skills => (LibraryKind::Skill, None, None),
        ProjectSkills { project } => (LibraryKind::Skill, Some(project), None),
        Skill { skill_id, path } if path.is_empty() => (LibraryKind::Skill, None, Some(skill_id)),
        ProjectSkill {
            project,
            skill_id,
            path,
        } if path.is_empty() => (LibraryKind::Skill, Some(project), Some(skill_id)),
        Responses => (LibraryKind::Response, None, None),
        ProjectResponses { project } => (LibraryKind::Response, Some(project), None),
        Response { response_id } => (LibraryKind::Response, None, Some(response_id)),
        ProjectResponse {
            project,
            response_id,
        } => (LibraryKind::Response, Some(project), Some(response_id)),
        Routes => (LibraryKind::Route, None, None),
        ProjectRoutes { project } => (LibraryKind::Route, Some(project), None),
        Route { route_id } => (LibraryKind::Route, None, Some(route_id)),
        ProjectRoute { project, route_id } => (LibraryKind::Route, Some(project), Some(route_id)),
        _ => return None,
    })
}
pub(crate) fn changes_definition_files(item: &ChangeItem, resource: &CairnResource) -> bool {
    matches!(
        item.mode,
        ChangeMode::Create | ChangeMode::Patch | ChangeMode::Delete
    ) && address(resource).is_some()
}

pub(super) fn layer_refusal(
    resource: &CairnResource,
    payload: Option<&serde_json::Value>,
) -> Option<String> {
    let (_, project, _) = address(resource)?;
    super::requested_layer(payload, project).err()
}
pub(super) fn definition_exists(dir: &std::path::Path, kind: LibraryKind, id: &str) -> bool {
    if kind == LibraryKind::Addon {
        return !matches!(
            cairn_config::library::matching_definition(dir, id, |path| {
                cairn_config::library::file_definition(path, "md")
            }),
            Ok(None)
        );
    }
    let relative = kind.item_rel_path(id);
    let tail = relative
        .split_once('/')
        .map_or(relative.as_str(), |(_, tail)| tail);
    let path = dir.join(tail);
    path.exists()
        || path.with_extension("yml").exists()
        || (kind == LibraryKind::Skill && dir.join(format!("{id}.md")).exists())
        || (kind == LibraryKind::Recipe
            && std::fs::read_dir(dir).ok().is_some_and(|entries| {
                entries.flatten().any(|entry| {
                    let path = entry.path();
                    path.file_stem()
                        .and_then(|stem| stem.to_str())
                        .is_some_and(|stem| stem.eq_ignore_ascii_case(id))
                        && path
                            .extension()
                            .and_then(|ext| ext.to_str())
                            .is_some_and(|ext| matches!(ext, "yaml" | "yml"))
                })
            }))
}
fn existing_path(
    files: &BTreeMap<String, String>,
    kind: LibraryKind,
    id: &str,
) -> Result<Option<String>, String> {
    if matches!(
        kind,
        LibraryKind::Agent | LibraryKind::Addon | LibraryKind::Recipe | LibraryKind::Skill
    ) {
        return definitions::existing_path(kind, id, files);
    }
    let path = cairn_config::project_source::tree_rel(&kind.item_rel_path(id));
    if files.contains_key(&path) {
        return Ok(Some(path));
    }
    let Some(yml) = path.strip_suffix(".yaml").map(|p| format!("{p}.yml")) else {
        return Ok(None);
    };
    Ok(files.contains_key(&yml).then_some(yml))
}
fn edit(path: String, old: Option<&str>, new: Option<String>) -> ChangeItem {
    let (mode, payload) = match (old, new) {
        (_, None) => (ChangeMode::Delete, None),
        (None, Some(content)) => (
            ChangeMode::Create,
            Some(serde_json::json!({"content":content})),
        ),
        (Some(""), Some(content)) => (
            ChangeMode::Replace,
            Some(serde_json::json!({"content":content})),
        ),
        (Some(old), Some(new)) => (
            ChangeMode::Patch,
            Some(serde_json::json!({"old_string":old,"new_string":new})),
        ),
    };
    ChangeItem {
        target: format!("file:{path}"),
        mode,
        payload,
    }
}
pub(crate) async fn plan(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    changes: &[ChangeItem],
    preview: bool,
    refused: &[usize],
) -> Result<Option<ResourceFilePlan>, ResourceMutationFailure> {
    let mut addressed = Vec::new();
    for (index, item) in changes.iter().enumerate() {
        if refused.contains(&index) {
            continue;
        }
        let Some(resource) = cairn_uri::parse_uri(&item.target) else {
            continue;
        };
        let Some((kind, project, id)) = address(&resource) else {
            continue;
        };
        super::dispatch::gate_resource_change(index, item, &resource)?;
        if changes_definition_files(item, &resource)
            && !(kind == LibraryKind::Addon && super::addons::pin_patch(item.payload.as_ref()))
        {
            addressed.push((
                index,
                kind,
                project.map(str::to_owned),
                id.map(str::to_owned),
            ));
        }
    }
    if addressed.is_empty() {
        return Ok(None);
    }
    let fail = |index, error| super::build_failure(index, &changes[index], error);
    let index = addressed[0].0;
    let (run, db, project_id, project_key) = if request.run_id.is_some() {
        let (run, db) = run_context::lookup_run_routed(&orch.db, request)
            .await
            .map_err(|e| fail(index, e))?;
        let id = run.project_id.clone();
        let key = run.project_key.clone();
        (Some(run), db, id, key)
    } else {
        let Some(project) = addressed
            .iter()
            .find_map(|(_, _, project, _)| project.as_deref())
        else {
            return Ok(None);
        };
        let (db, id, _, _) = super::projects::resolve_project(orch, project)
            .await
            .map_err(|e| fail(index, e))?;
        (None, db, id, project.to_string())
    };
    for (index, _, project, _) in &addressed {
        if project.as_ref().is_some_and(|p| {
            cairn_uri::canonical_project(p) != cairn_uri::canonical_project(&project_key)
        }) {
            return Err(fail(*index,format!("Project library writes must match the caller's project ({}). Use a child issue / branch in the target project, or the workspace layer.",project_key)));
        }
    }
    let mut direct = true;
    for (index, _, project, _) in &addressed {
        let item = &changes[*index];
        let layer = super::requested_layer(item.payload.as_ref(), project.as_deref())
            .map_err(|e| fail(*index, e))?;
        direct &= match layer {
            Some(RequestedLayer::Workspace) => true,
            Some(RequestedLayer::Project) => false,
            None => item.mode == ChangeMode::Create,
        };
    }
    if direct {
        return Ok(None);
    }
    let context = cairn_core::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        &project_id,
    )
    .await
    .map_err(|e| fail(index, e))?;
    if run.is_none() && !context.is_workspace() {
        return Ok(None);
    }
    let resolution = if context.is_workspace() {
        None
    } else {
        Some(
            branch::resolve_current_for_read(orch, request)
                .await
                .map_err(|e| fail(index, e))?,
        )
    };
    let mut bytes = if let Some(snapshot) = &context.workspace {
        snapshot
            .files()
            .iter()
            .map(|(path, bytes)| (cairn_config::project_source::tree_rel(path), bytes.clone()))
            .collect()
    } else {
        cairn_mcp::handlers::write::library_planning_files(
            resolution.as_ref().expect("InTree resolution"),
            request,
            changes,
        )
        .map_err(|e| fail(index, e))?
        .into_iter()
        .collect::<BTreeMap<_, _>>()
    };
    let mut files = bytes
        .iter()
        .map(|(path, bytes)| {
            (
                path.clone(),
                String::from_utf8(bytes.clone()).unwrap_or_default(),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let mut mutations = BTreeMap::new();
    let mut lowered = changes.to_vec();
    let mut replacements = Vec::new();
    let mut preceding = 0;
    let project_layer = cairn_config::library::Origin::Project {
        key: project_key.clone(),
    };
    let unreviewed_beneath = context
        .is_workspace()
        .then(|| cairn_config::library::LibraryRoots::workspace(&orch.config_dir));
    for (index, kind, project, id) in addressed {
        for earlier in &changes[preceding..index] {
            if !context.is_workspace()
                && earlier.target.starts_with("file:")
                && cairn_mcp::handlers::write::advance_file_planning_bytes(
                    &request.cwd,
                    &mut bytes,
                    earlier,
                )
                .is_ok()
            {
                files = bytes
                    .iter()
                    .map(|(path, content)| {
                        (
                            path.clone(),
                            String::from_utf8(content.clone()).unwrap_or_default(),
                        )
                    })
                    .collect();
            }
        }
        preceding = index + 1;
        let item = &changes[index];
        let empty = serde_json::json!({});
        let payload = item.payload.as_ref().unwrap_or(&empty);
        let layer = super::requested_layer(item.payload.as_ref(), project.as_deref())
            .map_err(|e| fail(index, e))?;
        let existing = id
            .as_deref()
            .map(|id| existing_path(&files, kind, id))
            .transpose()
            .map_err(|e| fail(index, e))?
            .flatten();
        let project_write = layer == Some(RequestedLayer::Project)
            || (layer.is_none() && item.mode != ChangeMode::Create && existing.is_some());
        if !project_write {
            continue;
        }
        if !preview && !context.is_workspace() {
            let own = db
                .query_opt_text(
                    "SELECT branch FROM jobs WHERE id = ?1 AND project_id = ?2",
                    (
                        run.as_ref().expect("InTree agent").job_id.clone(),
                        project_id.clone(),
                    ),
                )
                .await
                .map_err(|e| fail(index, e.to_string()))?;
            if own.as_deref().is_none_or(|b| b.trim().is_empty())
                || own.as_deref()
                    == Some(
                        resolution
                            .as_ref()
                            .expect("InTree resolution")
                            .default_branch
                            .as_str(),
                    )
            {
                return Err(fail(index,"Project library writes require a job with its own branch. Create a child issue / branch so the definition arrives by review, or use the workspace layer. To validate without persistence, use preview:true.".to_string()));
            }
        }
        if let (LibraryKind::Agent, ChangeMode::Delete, Some(beneath), Some(path)) =
            (kind, item.mode, &unreviewed_beneath, &existing)
        {
            cairn_core::config::agents::refuse_uncovering_a_wider_fence(
                beneath,
                &project_layer,
                id.as_deref().unwrap_or_default(),
                bytes.get(path).map(Vec::as_slice).unwrap_or_default(),
            )
            .map_err(|e| fail(index, e))?;
        }
        let mut inputs = files.clone();
        let mut inherited = None;
        let mut inherited_package = BTreeMap::new();
        if item.mode == ChangeMode::Patch && kind != LibraryKind::Addon {
            if let Some(id) = id.as_deref() {
                if existing.is_none() {
                    let (source, package) =
                        inherited_definition(orch, kind, id).map_err(|e| fail(index, e))?;
                    if let Some(package) = package {
                        inherited_package =
                            skill_package_files(&package, id).map_err(|e| fail(index, e))?;
                    }
                    let path = cairn_config::project_source::tree_rel(&kind.item_rel_path(id));
                    inputs.insert(path.clone(), source);
                    inherited = Some(path);
                }
            }
        }
        let mut planned = if matches!(
            kind,
            LibraryKind::Agent | LibraryKind::Addon | LibraryKind::Recipe | LibraryKind::Skill
        ) {
            definitions::plan(
                kind,
                item.mode,
                id.as_deref(),
                payload,
                &inputs,
                &project_layer,
                unreviewed_beneath.as_ref().filter(|_| existing.is_none()),
            )
            .map_err(|e| fail(index, e))?
        } else {
            plan_other(
                orch,
                &project_key,
                kind,
                item.mode,
                id.as_deref(),
                payload,
                &inputs,
            )
            .await
            .map_err(|e| fail(index, e))?
        };
        if let Some(path) = inherited {
            for change in &mut planned {
                if change.target == format!("file:{path}") {
                    let content = change.payload.as_ref().unwrap()["new_string"].clone();
                    change.mode = ChangeMode::Create;
                    change.payload = Some(serde_json::json!({"content":content}));
                }
            }
        }
        if kind == LibraryKind::Skill && item.mode != ChangeMode::Delete {
            let primary = planned.first().expect("skill definition");
            let path = primary
                .target
                .strip_prefix("file:")
                .unwrap()
                .strip_suffix("SKILL.md")
                .expect("skill primary");
            let candidate = primary
                .payload
                .as_ref()
                .and_then(|payload| payload.get("new_string").or_else(|| payload.get("content")))
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| fail(index, "Missing staged skill markdown".into()))?;
            definitions::validate_skill_group(&orch.config_dir, &files, path, candidate)
                .map_err(|e| fail(index, e))?;
            let meta_path = format!("{path}.meta.json");
            let old = files.get(&meta_path).map(String::as_str);
            let source_issue = super::payload_str(payload, "sourceIssue", &[])
                .map(str::to_owned)
                .or_else(|| run.as_ref().and_then(|run| run.issue_key()));
            let content = cairn_core::config::skills::render_skill_meta(
                old,
                cairn_core::config::skills::SkillMetaUpdate {
                    updated_by: request.run_id.clone(),
                    source_issue,
                    source_run_id: request.run_id.clone(),
                },
            )
            .map_err(|e| fail(index, e))?;
            planned.push(edit(meta_path, old, Some(content)));
        }
        let mut effects = typed_effects(planned, &bytes).map_err(|e| fail(index, e))?;
        for (path, content) in inherited_package {
            effects.push(ResourceFileMutation {
                before: bytes.get(&path).cloned(),
                path,
                after: Some(content),
            });
        }
        let mut carrier = file_carrier(&effects);
        let carrier_payload = carrier.payload.as_mut().expect("resource file carrier");
        carrier_payload["_resource_target"] = serde_json::json!(item.target);
        carrier_payload["_resource_mode"] = serde_json::json!(item.mode.as_str());
        for effect in &effects {
            match &effect.after {
                Some(content) => {
                    bytes.insert(effect.path.clone(), content.clone());
                    files.insert(
                        effect.path.clone(),
                        String::from_utf8(content.clone()).unwrap_or_default(),
                    );
                }
                None => {
                    bytes.remove(&effect.path);
                    files.remove(&effect.path);
                }
            }
        }
        mutations.insert(index, effects);
        replacements.push((
            index,
            if context.is_workspace() {
                vec![item.clone()]
            } else {
                vec![carrier]
            },
        ));
    }
    if replacements.is_empty() {
        return Ok(None);
    }
    for (index, planned) in replacements.into_iter().rev() {
        lowered.splice(index..=index, planned);
    }
    let workspace = if let Some(snapshot) = &context.workspace {
        for effects in mutations.values_mut() {
            for effect in effects {
                effect.path = effect
                    .path
                    .strip_prefix(&format!("{}/", cairn_config::project_source::PROJECT_DIR))
                    .ok_or_else(|| fail(index, "Library effect outside definitions root".into()))?
                    .to_string();
            }
        }
        Some(
            cairn_core::internal::resource_support::values::ResourceStorePlan {
                project_id,
                sha: snapshot.sha().to_string(),
                mutations: std::mem::take(&mut mutations),
            },
        )
    } else {
        None
    };
    Ok(Some(ResourceFilePlan {
        changes: lowered,
        commit_id: resolution.map(|r| r.commit_id).unwrap_or_default(),
        mutations,
        workspace,
    }))
}
async fn plan_other(
    orch: &Orchestrator,
    project: &str,
    kind: LibraryKind,
    mode: ChangeMode,
    id: Option<&str>,
    payload: &serde_json::Value,
    files: &BTreeMap<String, String>,
) -> Result<Vec<ChangeItem>, String> {
    let mut content = None;
    let id = if mode == ChangeMode::Create {
        match kind {
            LibraryKind::Response => {
                content = Some(super::responses::markdown(payload, None)?);
                cairn_core::models::slugify(
                    super::payload_trimmed_non_empty_str(payload, "name", &[])
                        .ok_or("payload.name is required")?,
                )
            }
            LibraryKind::Route => {
                let (id, text, _) = super::routes::definition(payload)?;
                content = Some(text);
                id
            }
            _ => unreachable!(),
        }
    } else {
        id.ok_or("Library patch/delete requires an item target")?
            .to_string()
    };
    if id.is_empty() || id == "." || id == ".." || id.contains(['/', '\\']) {
        return Err("Invalid definition id".into());
    }
    if kind == LibraryKind::Route && id == "events" {
        return Err("'events' is reserved for the workspace fact log".into());
    }
    let existing = existing_path(files, kind, &id)?;
    if mode == ChangeMode::Create && existing.is_some() {
        return Err(format!("Definition already exists: {id}"));
    }
    let path = existing
        .unwrap_or_else(|| cairn_config::project_source::tree_rel(&kind.item_rel_path(&id)));
    let old = files.get(&path);
    if mode != ChangeMode::Create && old.is_none() {
        return Err(format!("Project definition not found: {id}"));
    }
    if mode == ChangeMode::Patch {
        content = Some(match kind {
            LibraryKind::Response => {
                let previous = cairn_core::config::responses::FileResponse {
                    id: id.clone(),
                    definition: cairn_core::responses::parse_definition(old.unwrap())?,
                    origin: cairn_config::library::Origin::Project {
                        key: project.into(),
                    },
                    file_path: path.clone().into(),
                };
                super::responses::markdown(payload, Some(&previous))?
            }
            LibraryKind::Route => super::routes::definition(payload)?.1,
            _ => unreachable!(),
        });
    }
    if kind == LibraryKind::Route && mode != ChangeMode::Delete {
        let (_, _, route) = super::routes::definition(payload)?;
        let roots = cairn_config::library::LibraryRoots::workspace(&orch.config_dir);
        let project_id = super::routes::project_id(orch, Some(project)).await?;
        cairn_core::routes::validate_references(
            orch,
            &route,
            &|reference| {
                if let Some(path) = existing_path(files, LibraryKind::Response, reference)? {
                    return cairn_core::responses::parse_definition(&files[&path]).map(Some);
                }
                cairn_core::config::responses::get_response(&roots, reference)
                    .map(|file| file.map(|file| file.definition))
            },
            &|settings| {
                cairn_core::internal::execution::recipe::check_execution_settings(
                    orch,
                    &roots,
                    project_id.as_deref(),
                    &without_project_definitions(settings, files, &roots)?,
                )
            },
        )
        .await?;
        super::routes::refuse_unanswerable(orch, &route, Some(project)).await?;
    }
    Ok(vec![edit(path, old.map(String::as_str), content)])
}

fn without_project_definitions(
    settings: &cairn_core::models::ExecutionSettings,
    files: &BTreeMap<String, String>,
    roots: &cairn_config::library::LibraryRoots,
) -> Result<cairn_core::models::ExecutionSettings, String> {
    use cairn_core::models::ExecutionChoice;
    let mut settings = settings.clone();
    if let Some(agent) = &settings.agent {
        if existing_path(files, LibraryKind::Agent, agent)?.is_some() {
            settings.agent = None;
        }
    }
    for (kind, choice) in [
        (LibraryKind::Addon, &mut settings.addons),
        (LibraryKind::Skill, &mut settings.skills),
    ] {
        let Some(ExecutionChoice::Value(names)) = choice else {
            continue;
        };
        let mut elsewhere = Vec::new();
        for name in names.iter() {
            // WHY: `resolve_execution_owner` lets a read-only agent deliver a PR when `team` is
            // selected, so the library's `team` stands in for a project's own.
            let library_team = kind == LibraryKind::Addon
                && name.eq_ignore_ascii_case("team")
                && cairn_config::addons::resolve_and_pin_addon(roots, name).is_ok();
            if library_team || existing_path(files, kind, name)?.is_none() {
                elsewhere.push(name.clone());
            }
        }
        *names = elsewhere;
    }
    Ok(settings)
}

pub(super) async fn refuse_direct(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
    item: &ChangeItem,
) -> Result<(), String> {
    let Some((kind, project, id)) = address(resource) else {
        return Ok(());
    };
    if kind == LibraryKind::Addon && super::addons::pin_patch(item.payload.as_ref()) {
        return Ok(());
    }
    let layer = super::requested_layer(item.payload.as_ref(), project)?;
    let scope = crate::library_scope::LibraryScope::resolve(orch, request, project).await?;
    let directory = scope
        .roots
        .project_origin()
        .and_then(|origin| scope.roots.layer_dir(kind, &origin));
    let implicit = id.zip(directory.as_ref()).is_some_and(|(id, dir)| {
        scope.roots.broken_definition(kind, id).is_some() || definition_exists(dir, kind, id)
    });
    if layer == Some(RequestedLayer::Project)
        || (layer.is_none() && item.mode != ChangeMode::Create && implicit)
    {
        if scope
            .source
            .as_ref()
            .is_some_and(|source| source.is_workspace())
        {
            return Err("Workspace project library writes must publish through their attributed store transaction; no definition was changed.".into());
        }
        if request.run_id.is_some() {
            return Err("Project library writes must flow through write's logical branch transaction. Use a child issue / branch, or the workspace layer; use preview:true to validate without persistence.".into());
        }
        cairn_core::config::ensure_project_config_write_allowed(
            scope
                .source
                .as_ref()
                .map(|source| source.checkout.as_path()),
        )?;
    }
    Ok(())
}

struct InheritedDefinition {
    id: String,
    content: String,
    path: std::path::PathBuf,
}
impl cairn_config::library::LibraryItem for InheritedDefinition {
    fn library_id(&self) -> &str {
        &self.id
    }
    fn authority(&self) -> serde_json::Map<String, serde_json::Value> {
        Default::default()
    }
}
fn inherited_definition(
    orch: &Orchestrator,
    kind: LibraryKind,
    id: &str,
) -> Result<(String, Option<std::path::PathBuf>), String> {
    use cairn_config::library::{LibraryRef, LibraryRoots};
    use cairn_core::config::ConfigResult;
    let roots = LibraryRoots::workspace(&orch.config_dir);
    let reference = LibraryRef::parse(kind, id)?;
    let found = roots
        .resolve(kind, &reference, |dir, name, origin| {
            let relative = kind.item_rel_path(name);
            let relative = relative
                .split_once('/')
                .map(|(_, tail)| tail)
                .unwrap_or(&relative);
            let mut path = dir.join(relative);
            if matches!(kind, LibraryKind::Recipe | LibraryKind::Agent) {
                let found = if kind == LibraryKind::Agent {
                    cairn_config::library::matching_definition(dir, name, |path| {
                        cairn_config::library::file_definition(path, "md")
                    })
                } else {
                    cairn_core::config::recipes::recipe_file_in(dir, name)
                };
                match found {
                    Ok(Some(found)) => path = found,
                    Ok(None) => return None,
                    Err(error) => {
                        return Some(ConfigResult::Err {
                            path: dir.to_path_buf(),
                            error,
                        })
                    }
                }
            }
            if kind == LibraryKind::Skill && !path.exists() && origin.is_workspace() {
                path = dir.join(format!("{name}.md"));
            }
            if !path.is_file() {
                return None;
            }
            Some(match std::fs::read_to_string(&path) {
                Ok(content) => ConfigResult::Ok(InheritedDefinition {
                    id: name.to_string(),
                    content,
                    path,
                }),
                Err(error) => ConfigResult::Err {
                    path,
                    error: error.to_string(),
                },
            })
        })
        .map_err(|e| e.to_string())?;
    let package = (kind == LibraryKind::Skill && found.origin.pack_id().is_some()).then(|| {
        found
            .item
            .path
            .parent()
            .expect("skill directory")
            .to_path_buf()
    });
    Ok((found.item.content, package))
}

fn typed_effects(
    changes: Vec<ChangeItem>,
    files: &BTreeMap<String, Vec<u8>>,
) -> Result<Vec<ResourceFileMutation>, String> {
    changes
        .into_iter()
        .map(|change| {
            let path = change
                .target
                .strip_prefix("file:")
                .ok_or("Library plan must address files")?
                .to_string();
            let after = if change.mode == ChangeMode::Delete {
                None
            } else {
                let payload = change
                    .payload
                    .as_ref()
                    .ok_or("Missing library file payload")?;
                let content = payload
                    .get("new_string")
                    .or_else(|| payload.get("content"))
                    .and_then(|value| value.as_str())
                    .ok_or("Missing library file content")?;
                Some(content.as_bytes().to_vec())
            };
            Ok(ResourceFileMutation {
                before: files.get(&path).cloned(),
                path,
                after,
            })
        })
        .collect()
}

fn file_carrier(effects: &[ResourceFileMutation]) -> ChangeItem {
    let mut patch = String::from("*** Begin Patch\n");
    for effect in effects {
        if effect.after.is_some() {
            patch.push_str(&format!("*** Add File: {}\n+\n", effect.path));
        } else {
            patch.push_str(&format!("*** Delete File: {}\n", effect.path));
        }
    }
    patch.push_str("*** End Patch\n");
    ChangeItem {
        target: "file:".into(),
        mode: ChangeMode::UnifiedPatch,
        payload: Some(serde_json::json!({"patch":patch,"_resource_effects":true})),
    }
}

fn skill_package_files(
    source: &std::path::Path,
    id: &str,
) -> Result<BTreeMap<String, Vec<u8>>, String> {
    fn visit(
        source: &std::path::Path,
        destination: &str,
        out: &mut BTreeMap<String, Vec<u8>>,
    ) -> Result<(), String> {
        for entry in std::fs::read_dir(source).map_err(|error| error.to_string())? {
            let entry = entry.map_err(|error| error.to_string())?;
            let name = entry
                .file_name()
                .into_string()
                .map_err(|_| "Skill package path is not UTF-8")?;
            let target = format!("{destination}/{name}");
            let kind = entry.file_type().map_err(|error| error.to_string())?;
            if kind.is_dir() {
                visit(&entry.path(), &target, out)?;
            } else if kind.is_file() || kind.is_symlink() {
                out.insert(
                    target,
                    std::fs::read(entry.path()).map_err(|error| error.to_string())?,
                );
            }
        }
        Ok(())
    }
    let mut out = BTreeMap::new();
    for directory in ["scripts", "references", "assets"] {
        let path = source.join(directory);
        if path.is_dir() {
            visit(
                &path,
                &cairn_config::project_source::tree_rel(&format!("skills/{id}/{directory}")),
                &mut out,
            )?;
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn workspace_library_plan_is_ordered_branchless_and_preview_only() {
        use cairn_common::identity::PrincipalRef;
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::project_config_store::ProjectConfigStore;
        use cairn_core_base::services::{testing::TestServicesBuilder, RealClock};
        use cairn_core_base::storage::{LocalDb, SearchIndex};
        use std::sync::Arc;
        let temp = tempfile::tempdir().unwrap();
        let home = temp.path().join("home");
        std::fs::create_dir_all(&home).unwrap();
        let checkout = temp.path().join("checkout");
        std::fs::create_dir_all(checkout.join(".cairn/agents")).unwrap();
        std::fs::write(
            checkout.join(".cairn/agents/stored.md"),
            "planted checkout bytes",
        )
        .unwrap();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(temp.path().join("library.db"))
                .await
                .unwrap(),
        );
        let project = cairn_core_base::projects::crud::create_db(
            &db,
            &RealClock,
            &cairn_core::models::CreateProject {
                upstream: None,
                config_source: cairn_core::models::CreateProjectConfigSource::InTree,
                id: None,
                name: "Library".into(),
                key: "library".into(),
                repo_path: checkout.to_string_lossy().into_owned(),
            },
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE projects SET config_source = 'workspace' WHERE id = ?1",
            (project.id.clone(),),
        )
        .await
        .unwrap();
        let store = ProjectConfigStore::initialize(
            &home,
            &project.id,
            &PrincipalRef::Machine {
                device_id: "library-test".into(),
            },
        )
        .unwrap();
        let before = store.snapshot().unwrap().sha().to_string();
        let state = Arc::new(DbState::new(
            db,
            Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap()),
        ));
        let orch = OrchestratorBuilder::new(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            home,
            crate::test_support::test_surface_ports(),
        )
        .build();
        let request = McpCallbackRequest {
            cwd: checkout.to_string_lossy().into_owned(),
            ..Default::default()
        };
        let changes = vec![
            ChangeItem {
                target: "cairn://p/library/agents".into(),
                mode: ChangeMode::Create,
                payload: Some(
                    serde_json::json!({"name":"Stored", "description":"Stored fixture", "prompt":"first"}),
                ),
            },
            ChangeItem {
                target: "cairn://p/library/agents/stored".into(),
                mode: ChangeMode::Patch,
                payload: Some(serde_json::json!({"prompt":"second"})),
            },
        ];
        let prepared = plan(&orch, &request, &changes, true, &[])
            .await
            .unwrap()
            .unwrap();
        assert!(prepared.mutations.is_empty());
        assert!(prepared.commit_id.is_empty());
        assert!(prepared
            .changes
            .iter()
            .all(|item| !item.target.starts_with("file:")));
        let workspace = prepared.workspace.unwrap();
        assert_eq!(workspace.sha, before);
        assert_eq!(workspace.mutations[&0][0].path, "agents/stored.md");
        assert_eq!(
            workspace.mutations[&1][0].before,
            workspace.mutations[&0][0].after
        );
        assert!(
            String::from_utf8(workspace.mutations[&1][0].after.clone().unwrap())
                .unwrap()
                .contains("second")
        );
        for item in &changes {
            let resource = cairn_uri::parse_uri(&item.target).unwrap();
            let error = refuse_direct(&orch, &request, &resource, item)
                .await
                .unwrap_err();
            assert!(error.contains("attributed store transaction"), "{error}");
        }
        assert_eq!(store.snapshot().unwrap().sha(), before);

        cairn_config::library::test_support::write_item(
            &orch.config_dir,
            LibraryKind::Agent,
            "stored",
            "---\nname: Beneath\ndescription: d\n---\n\np",
        );
        let mut delete = changes.clone();
        delete[1].mode = ChangeMode::Delete;
        delete[1].payload = None;
        plan(&orch, &request, &delete, true, &[]).await.unwrap();
        delete[0].payload.as_mut().unwrap()["fence"] = serde_json::json!("deny");
        let refused = plan(&orch, &request, &delete, true, &[]).await;
        let error = refused.err().expect("uncovering a wider fence is refused");
        assert!(error.error.contains("cairn:~/questions"), "{error:?}");

        assert_eq!(
            std::fs::read_to_string(checkout.join(".cairn/agents/stored.md")).unwrap(),
            "planted checkout bytes"
        );
    }

    #[test]
    fn skill_definition_and_metadata_share_one_file_carrier() {
        let package = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(package.path().join("assets")).unwrap();
        let binary = vec![0, 255, 128, 10, 13, 0];
        std::fs::write(package.path().join("assets/image.bin"), &binary).unwrap();
        let copied = skill_package_files(package.path(), "example").unwrap();
        assert_eq!(copied[".cairn/skills/example/assets/image.bin"], binary);
        let mut binding = BTreeMap::from([(
            0,
            vec![
                ResourceFileMutation {
                    path: ".cairn/skills/example/assets/image.bin".into(),
                    before: None,
                    after: Some(binary.clone()),
                },
                ResourceFileMutation {
                    path: ".cairn/skills/example/.meta.json".into(),
                    before: None,
                    after: Some(br#"{"updated_at":"first","source_issue":"P-1"}"#.to_vec()),
                },
            ],
        )]);
        let digest = |effects: &BTreeMap<usize, Vec<ResourceFileMutation>>| {
            cairn_core::internal::resource_support::values::resource_file_effects_hash(effects).hash
        };
        let original = digest(&binding);
        binding.get_mut(&0).unwrap()[1].after =
            Some(br#"{"updated_at":"second","source_issue":"P-1"}"#.to_vec());
        assert_eq!(original, digest(&binding));
        binding.get_mut(&0).unwrap()[1].path = ".cairn/skills/example/assets/.meta.json".into();
        let asset_digest = digest(&binding);
        binding.get_mut(&0).unwrap()[1].after =
            Some(br#"{"updated_at":"third","source_issue":"P-1"}"#.to_vec());
        assert_ne!(asset_digest, digest(&binding));
        binding.get_mut(&0).unwrap()[0].after = Some(vec![0, 255, 129]);
        assert_ne!(original, digest(&binding));
        let files = BTreeMap::from([
            (".cairn/skills/example/SKILL.md".into(), b"old\n".to_vec()),
            (".cairn/skills/example/.meta.json".into(), b"{}".to_vec()),
        ]);
        for content in ["new", "new\n", "new\r\n", ""] {
            let effects = typed_effects(
                vec![
                    edit(
                        ".cairn/skills/example/SKILL.md".into(),
                        Some("old\n"),
                        Some(content.into()),
                    ),
                    edit(
                        ".cairn/skills/example/.meta.json".into(),
                        Some("{}"),
                        Some("{\"updated_by\":\"run\"}".into()),
                    ),
                ],
                &files,
            )
            .unwrap();
            let carrier = file_carrier(&effects);
            assert_eq!(carrier.mode, ChangeMode::UnifiedPatch);
            assert_eq!(carrier.target, "file:");
            assert_eq!(carrier.payload.as_ref().unwrap()["_resource_effects"], true);
            assert_eq!(effects[0].before.as_deref(), Some(&b"old\n"[..]));
            assert_eq!(effects[0].after.as_deref(), Some(content.as_bytes()));
        }
    }
}
