use cairn_config::library::{LibraryKind, LibraryRoots, Listed};
use std::path::{Path, PathBuf};

use cairn_core::internal::resource_support::library_listing::render_collection;

use cairn_config::skills as config_skills;
use cairn_config::skills::FileSkill;
use cairn_core::config::ConfigResult;
use cairn_core::internal::authorization::protected::read_guard;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::library_roots;
use cairn_core_base::project_source_context::ProjectSourceContext;
use cairn_sandbox::read_guard::ReadGuard;
use cairn_uri::{build_project_skill_uri, build_skill_uri, CairnResource};

#[derive(Debug, Clone)]
pub enum SkillScopeUri {
    Contextual,
    Project(String),
}

impl SkillScopeUri {
    fn skill_uri(&self, id: &str, path: &[String]) -> String {
        match self {
            SkillScopeUri::Contextual => build_skill_uri(id, path),
            SkillScopeUri::Project(project) => build_project_skill_uri(project, id, path),
        }
    }
}

pub async fn current_run_project(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<(String, Option<PathBuf>)> {
    let (ctx, db) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    let path = cairn_core_base::run_context::project_path(&db, &ctx.project_id)
        .await
        .ok()
        .flatten()
        .map(PathBuf::from);
    Some((ctx.project_key, path))
}

pub async fn project_path_by_key(
    orch: &Orchestrator,
    project_key: &str,
) -> Result<PathBuf, String> {
    let key = cairn_uri::canonical_project(project_key);
    let lookup_key = key.clone();
    let id = orch
        .db
        .local
        .query_text(
            "SELECT id FROM projects WHERE key = ?1 LIMIT 1",
            (lookup_key,),
        )
        .await
        .map_err(|e| format!("Failed to load project: {e}"))?
        .ok_or_else(|| format!("No project found with key '{key}'"))?;
    cairn_core_base::run_context::project_path(&orch.db.local, &id)
        .await?
        .map(PathBuf::from)
        .ok_or_else(|| format!("Project '{key}' has no repository path"))
}

pub(crate) async fn current_run_source(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<Option<ProjectSourceContext>, String> {
    let Ok((ctx, _)) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await
    else {
        return Ok(None);
    };
    ProjectSourceContext::load_in(&orch.db.local, &orch.config_dir, &ctx.project_id)
        .await
        .map(Some)
}

pub(crate) async fn project_source_by_key(
    orch: &Orchestrator,
    project_key: &str,
) -> Result<ProjectSourceContext, String> {
    let id = cairn_core_base::run_context::project_id_by_key(&orch.db.local, project_key).await?;
    ProjectSourceContext::load_in(&orch.db.local, &orch.config_dir, &id).await
}

async fn scope_source(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    explicit_project: Option<&str>,
) -> Result<Option<ProjectSourceContext>, String> {
    match explicit_project {
        Some(project) => project_source_by_key(orch, project).await.map(Some),
        None => current_run_source(orch, request).await,
    }
}

pub fn resolve_skill_for_scope(
    roots: &LibraryRoots,
    skill_id: &str,
    explicit_project: bool,
) -> Result<Option<FileSkill>, String> {
    if !explicit_project {
        return config_skills::get_skill(roots, skill_id);
    }
    if let Some((_, error)) = &roots.unavailable_project {
        return Err(error.clone());
    }
    let Some(layer) = roots.project_origin() else {
        return Ok(None);
    };
    match config_skills::resolve_skill_in(roots, &layer, skill_id) {
        Ok(resolved) => Ok(Some(resolved.item)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

pub(crate) async fn resolve_skill_script(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
) -> Result<(String, String), String> {
    let (skill_id, path, explicit_project) = match resource {
        CairnResource::Skill { skill_id, path } => (skill_id.clone(), path.clone(), None),
        CairnResource::ProjectSkill {
            project,
            skill_id,
            path,
        } => (skill_id.clone(), path.clone(), Some(project.clone())),
        other => {
            return Err(format!(
                "Not a skill script target: {} (expected cairn://skills/<id>/scripts/<name>)",
                other.to_uri()
            ))
        }
    };

    if path.first().map(String::as_str) != Some("scripts") || path.len() < 2 {
        return Err(format!(
            "Skill script target must address scripts/<name>, got '{}'",
            path.join("/")
        ));
    }

    validate_path_segments(&path)?;
    let source = scope_source(orch, request, explicit_project.as_deref()).await?;
    let roots = library_roots::roots(&orch.config_dir, source.as_ref());
    let pinned =
        pinned_skill_for_request(orch, request, &skill_id, explicit_project.as_deref()).await?;
    let policy =
        library_roots::contextual_packages(&orch.db.local, &orch.config_dir, source.as_ref())
            .await?;
    let selected = |skill: &FileSkill| {
        policy.is_selected(
            cairn_core::config::contextual_packages::ContextualPackageKind::Skill,
            &skill.id,
            &skill.bundles,
        )
    };
    let name = path.last().cloned().ok_or("No script name")?;
    if let Some((pin, package)) = pinned {
        use cairn_config::library::Origin;
        let origin = if let Some(project) = pin
            .uri
            .strip_prefix("cairn://p/")
            .and_then(|rest| rest.split('/').next())
        {
            Origin::Project {
                key: project.to_owned(),
            }
        } else if let Some(pack) = pin
            .uri
            .strip_prefix("cairn://packs/")
            .and_then(|rest| rest.split('/').next())
        {
            Origin::Pack {
                id: pack.to_owned(),
            }
        } else {
            Origin::Workspace
        };
        if explicit_project.is_some() && !origin.is_project() {
            return Err(format!("Pinned skill '{skill_id}' is not project scoped"));
        }
        let skill = config_skills::resolve_skill_in(&roots, &origin, &skill_id)
            .map_err(|error| {
                format!("The pinned skill's script authority is unavailable: {error}")
            })?
            .item;
        if !selected(&skill) {
            return Err(format!("Skill not found: {skill_id}"));
        }
        if cairn_config::library::LibraryItem::authority(&skill) != package.authority {
            return Err(format!(
                "The trusted script authority for '{skill_id}' has changed since revision {} was pinned",
                pin.revision
            ));
        }
        let key = path.join("/");
        let content = package.files.get(&key).ok_or_else(|| {
            format!(
                "Script '{key}' does not exist in pinned revision {}",
                pin.revision
            )
        })?;
        return Ok((
            name,
            String::from_utf8(content.clone())
                .map_err(|error| format!("Pinned script '{key}' is not UTF-8: {error}"))?,
        ));
    }
    let skill = resolve_skill_for_scope(&roots, &skill_id, explicit_project.is_some())?
        .filter(selected)
        .ok_or_else(|| format!("Skill not found: {skill_id}"))?;
    let script = resolve_safe_path(&skill.dir_path, &path)?;
    let name = script
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or("No script name")?
        .to_owned();
    let content = read_guard(&orch.config_dir)
        .read_to_string(&script)
        .map_err(|error| {
            format!(
                "Failed to read skill script '{}': {error}",
                script.display()
            )
        })?;
    Ok((name, content))
}

fn scope_label(skill: &FileSkill) -> String {
    match &skill.origin {
        cairn_config::library::Origin::Project { .. } => "project".to_string(),
        cairn_config::library::Origin::Workspace => "workspace".to_string(),
        cairn_config::library::Origin::Pack { id } => format!("pack {id}"),
    }
}

fn render_rows(
    rows: Vec<Listed<FileSkill>>,
    roots: &LibraryRoots,
    project_key: Option<&str>,
    project_only: bool,
    policy: &cairn_core::config::contextual_packages::ContextualPackagesConfig,
) -> String {
    let rows = rows
        .into_iter()
        .filter(|row| match &row.entry {
            ConfigResult::Ok(skill) => policy.is_selected(
                cairn_core::config::contextual_packages::ContextualPackageKind::Skill,
                &row.name,
                &skill.bundles,
            ),
            ConfigResult::Err { .. } => true,
        })
        .collect();
    render_collection(
        "Skills",
        "skill",
        LibraryKind::Skill,
        rows,
        project_key,
        project_only,
        roots,
        |skill: &FileSkill| skill.description.clone(),
    )
}

pub async fn read_skills_collection(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let source = scope_source(orch, request, explicit_project).await?;
    let project_key = match explicit_project {
        Some(project) => Some(cairn_uri::canonical_project(project)),
        None => source.as_ref().map(|source| source.project_key.clone()),
    };

    let roots = library_roots::roots(&orch.config_dir, source.as_ref());
    let rows = match config_skills::list_skill_rows(&roots) {
        Ok(rows) => rows,
        Err(e) => return Err(format!("Error listing skills: {e}")),
    };
    let policy =
        library_roots::contextual_packages(&orch.db.local, &orch.config_dir, source.as_ref())
            .await?;
    Ok(render_rows(
        rows,
        &roots,
        project_key.as_deref(),
        explicit_project.is_some(),
        &policy,
    ))
}

async fn pinned_skill_for_request(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    skill_id: &str,
    explicit_project: Option<&str>,
) -> Result<
    Option<(
        cairn_core::models::ExecutionSkillPin,
        cairn_core::models::PinnedSkillPackage,
    )>,
    String,
> {
    let Ok((ctx, db)) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await
    else {
        return Ok(None);
    };
    if explicit_project.is_some_and(|project| !project.eq_ignore_ascii_case(&ctx.project_key)) {
        return Ok(None);
    }
    cairn_core::execution::jobs::snapshots::pinned_skill_for_job(&db, &ctx.job_id, skill_id).await
}

pub async fn read_skill(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    skill_id: &str,
    path: &[String],
    explicit_project: Option<&str>,
) -> Result<String, String> {
    let scope = match explicit_project {
        Some(project) => SkillScopeUri::Project(cairn_uri::canonical_project(project)),
        None => SkillScopeUri::Contextual,
    };
    if let Some((pin, package)) =
        pinned_skill_for_request(orch, request, skill_id, explicit_project).await?
    {
        if explicit_project.is_none() || pin.uri.starts_with("cairn://p/") {
            return read_pinned_skill(&pin, &package, path, &scope);
        }
    }

    let source = scope_source(orch, request, explicit_project).await?;
    let roots = library_roots::roots(&orch.config_dir, source.as_ref());
    let skill = match resolve_skill_for_scope(&roots, skill_id, explicit_project.is_some()) {
        Ok(Some(skill)) => skill,
        Ok(None) => {
            return Err(match explicit_project {
                Some(project) => {
                    format!(
                        "Skill not found in project {}: {skill_id}",
                        cairn_uri::canonical_project(project)
                    )
                }
                None => format!("Skill not found: {skill_id}"),
            });
        }
        Err(e) => return Err(format!("Error loading skill: {e}")),
    };

    let policy =
        library_roots::contextual_packages(&orch.db.local, &orch.config_dir, source.as_ref())
            .await?;
    if !policy.is_selected(
        cairn_core::config::contextual_packages::ContextualPackageKind::Skill,
        &skill.id,
        &skill.bundles,
    ) {
        return Err(match explicit_project {
            Some(project) => format!(
                "Skill not found in project {}: {skill_id}",
                cairn_uri::canonical_project(project)
            ),
            None => format!("Skill not found: {skill_id}"),
        });
    }

    if path.is_empty() {
        let mut rendered = render_skill(&skill, Some(&scope));
        if explicit_project.is_none() && skill.parent.is_none() {
            let groups = config_skills::contextual_skill_groups(&roots, &policy)?;
            let children = groups.children(&skill.id);
            if children.len() > 0 {
                rendered.push_str("\n## Related skills\n\n");
                for child in children {
                    let uri = build_skill_uri(&child.id, &[]);
                    rendered.push_str(&format!(
                        "- [{}]({uri}): {}\n",
                        child.name, child.description
                    ));
                }
            }
        }
        return Ok(rendered);
    }

    if path.len() == 1 && path[0].eq_ignore_ascii_case("SKILL.md") {
        return Err(format!(
            "SKILL.md content is served at the skill root: {}",
            scope.skill_uri(&skill.id, &[])
        ));
    }

    read_skill_subpath(&skill, path, &scope, &read_guard(&orch.config_dir))
}

fn read_pinned_skill(
    pin: &cairn_core::models::ExecutionSkillPin,
    package: &cairn_core::models::PinnedSkillPackage,
    path: &[String],
    scope: &SkillScopeUri,
) -> Result<String, String> {
    validate_path_segments(path)?;
    let key = path.join("/");
    let text = |name: &str, bytes: &[u8]| {
        String::from_utf8(bytes.to_vec())
            .map_err(|error| format!("Pinned skill file '{name}' is not UTF-8: {error}"))
    };
    if !key.is_empty() {
        if let Some(bytes) = package.files.get(&key) {
            return text(&key, bytes);
        }
    }
    let prefix = if key.is_empty() {
        String::new()
    } else {
        format!("{key}/")
    };
    let entries = package
        .files
        .keys()
        .filter_map(|name| {
            let tail = name.strip_prefix(&prefix)?;
            if key.is_empty() && tail == "SKILL.md" {
                return None;
            }
            Some(
                tail.split_once('/')
                    .map(|(dir, _)| (dir, true))
                    .unwrap_or((tail, false)),
            )
        })
        .collect::<std::collections::BTreeSet<_>>();
    let mut out = if key.is_empty() {
        let markdown = package
            .files
            .get("SKILL.md")
            .ok_or_else(|| format!("Pinned skill '{}' is missing SKILL.md", pin.name))?;
        format!(
            "# Pinned skill: {}\n\nRevision: `{}`\n\n{}\n\n",
            pin.name,
            pin.revision,
            text("SKILL.md", markdown)?
        )
    } else {
        if entries.is_empty() {
            return Err(format!(
                "'{key}' is not in pinned skill '{}' at revision {}",
                pin.name, pin.revision
            ));
        }
        format!("# {}/{key}\n\n", pin.name)
    };
    for (name, is_dir) in entries {
        let mut child = path.to_vec();
        child.push(name.to_string());
        let suffix = if is_dir { "/" } else { "" };
        out.push_str(&format!(
            "- [{name}{suffix}]({})\n",
            scope.skill_uri(&pin.name, &child)
        ));
    }
    Ok(out)
}

pub fn render_skill(skill: &FileSkill, scope: Option<&SkillScopeUri>) -> String {
    let mut out = format!("# Skill: {} (`{}`)\n\n", skill.name, skill.id);
    out.push_str(&format!("[{}]\n\n", scope_label(skill)));
    out.push_str(&format!("{}\n\n", skill.description));

    out.push_str(skill.prompt.trim_end());
    out.push_str("\n\n");

    if let Some(meta) = &skill.meta {
        let mut provenance = Vec::new();
        if let Some(updated) = &meta.updated_at {
            provenance.push(format!("- updated: {}", &updated[..10.min(updated.len())]));
        }
        if let Some(by) = &meta.updated_by {
            provenance.push(format!("- updated by: {by}"));
        }
        if let Some(issue) = &meta.source_issue {
            provenance.push(format!("- source issue: {issue}"));
        }
        if !provenance.is_empty() {
            out.push_str("## provenance\n");
            out.push_str(&provenance.join("\n"));
            out.push_str("\n\n");
        }
    }

    let package: Vec<&str> = [
        (skill.has_references, "references"),
        (skill.has_scripts, "scripts"),
        (skill.has_assets, "assets"),
    ]
    .into_iter()
    .filter_map(|(present, dir)| present.then_some(dir))
    .collect();
    if !package.is_empty() {
        out.push_str("## package\n");
        for dir in &package {
            match scope {
                Some(scope) => out.push_str(&format!(
                    "- [{dir}]({})\n",
                    scope.skill_uri(&skill.id, &[dir.to_string()])
                )),
                None => out.push_str(&format!("- {dir}/\n")),
            }
        }
        if scope.is_none() {
            out.push_str(
                "\nThese are the pack's own files. While a nearer definition shadows this skill \
                 they have no address of their own: the skill's package address reads the \
                 nearer definition's files.\n",
            );
        }
        out.push('\n');
    }

    out
}

fn read_skill_subpath(
    skill: &FileSkill,
    path: &[String],
    scope: &SkillScopeUri,
    guard: &ReadGuard,
) -> Result<String, String> {
    let resolved = resolve_safe_path(&skill.dir_path, path)?;
    if let Some(refusal) = guard.refusal(&resolved) {
        return Err(refusal.to_string());
    }

    if resolved.is_dir() {
        render_directory(skill, path, &resolved, scope)
    } else {
        match guard.read_to_string(&resolved) {
            Ok(content) => Ok(content),
            Err(e) => Err(format!("Failed to read {}: {e}", path.join("/"))),
        }
    }
}

fn render_directory(
    skill: &FileSkill,
    path: &[String],
    resolved: &Path,
    scope: &SkillScopeUri,
) -> Result<String, String> {
    let rel = path.join("/");
    let mut out = format!("# {}/{}\n\n", skill.id, rel);

    let mut entries: Vec<(String, bool)> = match std::fs::read_dir(resolved) {
        Ok(reader) => reader
            .filter_map(|entry| entry.ok())
            .filter_map(|entry| {
                let name = entry.file_name().to_str()?.to_string();
                let is_dir = entry.path().is_dir();
                Some((name, is_dir))
            })
            .collect(),
        Err(e) => return Err(format!("Failed to read directory {rel}: {e}")),
    };
    entries.sort();

    if entries.is_empty() {
        out.push_str("(empty)\n");
        return Ok(out);
    }

    for (name, is_dir) in entries {
        let mut child = path.to_vec();
        child.push(name.clone());
        let label = if is_dir { format!("{name}/") } else { name };
        out.push_str(&format!(
            "- [{}]({})\n",
            label,
            scope.skill_uri(&skill.id, &child)
        ));
    }
    Ok(out)
}

fn validate_path_segments(segments: &[String]) -> Result<(), String> {
    for segment in segments {
        if segment.is_empty()
            || segment == "."
            || segment == ".."
            || segment.contains('/')
            || segment.contains('\\')
        {
            return Err(format!("Invalid path segment: {segment:?}"));
        }
    }

    Ok(())
}

fn resolve_safe_path(dir_path: &Path, segments: &[String]) -> Result<PathBuf, String> {
    validate_path_segments(segments)?;
    let mut joined = dir_path.to_path_buf();
    for segment in segments {
        joined.push(segment);
    }

    let canonical_dir = dir_path
        .canonicalize()
        .map_err(|e| format!("Failed to resolve skill directory: {e}"))?;
    let canonical = joined
        .canonicalize()
        .map_err(|_| format!("Path not found: {}", segments.join("/")))?;
    if !canonical.starts_with(&canonical_dir) {
        return Err("Path escapes skill directory".to_string());
    }
    Ok(canonical)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn write_skill(dir: &Path, id: &str, description: &str) -> FileSkill {
        let skill_dir = dir.join(id);
        std::fs::create_dir_all(&skill_dir).unwrap();
        std::fs::write(
            skill_dir.join("SKILL.md"),
            format!("---\nname: {id}\ndescription: {description}\n---\n\nBody for {id}.\n"),
        )
        .unwrap();
        match config_skills::get_skill(&LibraryRoots::workspace(dir.parent().unwrap()), id) {
            Ok(Some(skill)) => skill,
            _ => panic!("failed to load fixture skill"),
        }
    }

    fn write_project_skill(project_dir: &Path, id: &str, description: &str) {
        let skill_dir = project_dir.join(".cairn").join("skills").join(id);
        std::fs::create_dir_all(&skill_dir).unwrap();
        std::fs::write(
            skill_dir.join("SKILL.md"),
            format!("---\nname: {id}\ndescription: {description}\n---\n\nProject body for {id}.\n"),
        )
        .unwrap();
    }

    fn render(config_dir: &Path, source: Option<&ProjectSourceContext>) -> String {
        let roots = library_roots::roots(config_dir, source);
        render_rows(
            config_skills::list_skill_rows(&roots).unwrap(),
            &roots,
            Some("cairn"),
            false,
            &library_roots::contextual_policy(
                source
                    .map(|ctx| {
                        ctx.live_config(config_dir)
                            .unwrap()
                            .settings_in_force()
                            .unwrap()
                    })
                    .as_ref(),
            ),
        )
    }

    #[test]
    fn project_skill_shadows_workspace_by_id() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("config");
        let project_dir = temp.path().join("project");
        std::fs::create_dir_all(config_dir.join("skills")).unwrap();
        write_skill(&config_dir.join("skills"), "shared", "Workspace Version");
        write_project_skill(&project_dir, "shared", "Project Version");
        cairn_core::config::trust_for_test(&project_dir, "cairn");

        let source = ProjectSourceContext {
            project_id: "p".into(),
            project_key: "cairn".into(),
            checkout: project_dir.clone(),
            workspace: None,
            stored_default_branch: None,
        };
        let rendered = render(&config_dir, Some(&source));
        assert!(rendered.contains("cairn://p/cairn/skills/shared"));
        assert!(
            rendered.contains("[@, shadows ~] — Project Version"),
            "{rendered}"
        );
        assert!(!rendered.contains("Workspace Version"));
    }

    #[test]
    fn resolve_safe_path_rejects_traversal() {
        let temp = tempdir().unwrap();
        let dir = temp.path().join("skills").join("ui");
        std::fs::create_dir_all(dir.join("references")).unwrap();
        std::fs::write(dir.join("references/a.md"), "hello").unwrap();

        assert!(resolve_safe_path(&dir, &["..".to_string()]).is_err());
        assert!(resolve_safe_path(&dir, &["references".to_string(), "..".to_string()]).is_err());
        assert!(resolve_safe_path(&dir, &["references".to_string(), "a.md".to_string()]).is_ok());
    }

    #[test]
    fn render_skill_serves_body_and_package_links() {
        let temp = tempdir().unwrap();
        let skills = temp.path().join("skills");
        std::fs::create_dir_all(&skills).unwrap();
        let skill = write_skill(&skills, "ui", "UI work");
        let rendered = render_skill(&skill, Some(&SkillScopeUri::Contextual));
        assert!(rendered.contains("Body for ui."));
        assert!(!rendered.contains("cairn://skills/ui/SKILL.md"));
        assert!(!rendered.contains("cairn://skills/ui/references"));

        std::fs::create_dir_all(skills.join("ui/references")).unwrap();
        let skill = write_skill(&skills, "ui", "UI work");
        let rendered = render_skill(&skill, Some(&SkillScopeUri::Project("cairn".to_string())));
        assert!(rendered.contains("cairn://p/cairn/skills/ui/references"));
        assert!(!rendered.contains("cairn://p/cairn/skills/ui/SKILL.md"));
        assert!(rendered.contains("Body for ui."));
    }

    #[cfg(unix)]
    #[test]
    fn a_skill_folder_linked_to_a_home_does_not_serve_its_credentials() {
        let temp = tempdir().unwrap();
        let home = temp.path().join("home");
        let skills = home.join("skills");
        std::fs::create_dir_all(&skills).unwrap();
        std::fs::create_dir_all(home.join("clients")).unwrap();
        std::fs::write(home.join("mcp_auth_secret"), "planted").unwrap();
        std::fs::write(home.join("notes.md"), "ordinary").unwrap();
        let mut skill = write_skill(&skills, "ui", "UI work");
        skill.dir_path = temp.path().join("linked");
        std::os::unix::fs::symlink(&home, &skill.dir_path).unwrap();
        let guard = read_guard(&home);
        let read = |name: &str| {
            read_skill_subpath(
                &skill,
                &[name.to_string()],
                &SkillScopeUri::Contextual,
                &guard,
            )
        };
        assert_eq!(read("notes.md").unwrap(), "ordinary");
        for name in ["mcp_auth_secret", "clients"] {
            let error = read(name).unwrap_err();
            assert!(error.contains("operator credential boundary"), "{error}");
        }
    }

    #[test]
    fn read_subpath_returns_file_and_lists_dir() {
        let temp = tempdir().unwrap();
        let guard = read_guard(temp.path());
        let skills = temp.path().join("skills");
        std::fs::create_dir_all(skills.join("ui/references")).unwrap();
        std::fs::write(skills.join("ui/references/a.md"), "alpha").unwrap();
        let skill = write_skill(&skills, "ui", "UI work");

        let listing = read_skill_subpath(
            &skill,
            &["references".to_string()],
            &SkillScopeUri::Contextual,
            &guard,
        );
        assert!(listing.unwrap().contains("a.md"));

        let content = read_skill_subpath(
            &skill,
            &["references".to_string(), "a.md".to_string()],
            &SkillScopeUri::Contextual,
            &guard,
        );
        assert_eq!(content.unwrap(), "alpha");
        let missing = read_skill_subpath(
            &skill,
            &["references".to_string(), "missing.md".to_string()],
            &SkillScopeUri::Contextual,
            &guard,
        );
        assert!(missing.unwrap_err().contains("Path not found"));
        assert!(read_skill_subpath(
            &skill,
            &["..".to_string()],
            &SkillScopeUri::Contextual,
            &guard
        )
        .is_err());
    }
}
