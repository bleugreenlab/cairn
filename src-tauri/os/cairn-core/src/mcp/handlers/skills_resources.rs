//! Skill resources exposed through the canonical cairn:// URI graph.
//!
//! Skills are readable as `cairn://skills` (contextual collection) and
//! `cairn://skills/{id}` (the skill's SKILL.md content, served inline with
//! provenance and links to the `references/`, `scripts/`, and `assets/`
//! package directories). SKILL.md lives at the skill root URI — there is no
//! separate `.../SKILL.md` sub-resource. The explicit project forms
//! `cairn://p/PROJECT/skills[/...]` resolve against a named project's context.
//!
//! This module also exposes the small scope-resolution helpers used by the
//! `write` tool to route skill mutations (create/patch/delete).

use cairn_config::library::{LibraryKind, LibraryRoots, Listed};
use std::path::{Path, PathBuf};

use crate::resources::library_listing::{links, render_collection};

use crate::config::skills::FileSkill;
use crate::config::{skills as config_skills, ConfigResult};
use crate::mcp::types::McpCallbackRequest;
use crate::orchestrator::Orchestrator;
use cairn_uri::{build_project_skill_uri, build_skill_uri, CairnResource};

/// Whether a skill subtree is addressed contextually or under an explicit project.
#[derive(Debug, Clone)]
pub(crate) enum SkillScopeUri {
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

/// The project key + repo path of the current run, when one can be resolved.
pub(crate) async fn current_run_project(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Option<(String, Option<PathBuf>)> {
    let (ctx, db) = super::run_context::lookup_run_routed(&orch.db, request)
        .await
        .ok()?;
    let path = super::run_context::project_path(&db, &ctx.project_id)
        .await
        .ok()
        .flatten()
        .map(PathBuf::from);
    Some((ctx.project_key, path))
}

/// Resolve a project's repo path by key (for explicit `cairn://p/PROJECT/skills`).
pub(crate) async fn project_path_by_key(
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
    super::run_context::project_path(&orch.db.local, &id)
        .await?
        .map(PathBuf::from)
        .ok_or_else(|| format!("Project '{key}' has no repository path"))
}

/// Resolve a skill for a given scope.
///
/// Contextual scope (no explicit project) resolves project-first then workspace,
/// mirroring `get_skill`. Explicit project scope is **project-only**: it must not
/// fall back to a workspace skill, because the caller asserted *where* the skill
/// lives — silently editing/deleting the shared workspace skill instead would have
/// a blast radius across every project.
pub(crate) fn resolve_skill_for_scope(
    config_dir: &Path,
    skill_id: &str,
    explicit_project: bool,
    project_path: Option<&Path>,
) -> Result<Option<FileSkill>, String> {
    let roots = LibraryRoots::at(config_dir, project_path);
    if !explicit_project {
        return config_skills::get_skill(&roots, skill_id);
    }
    // Reject the workspace fallthrough: only the project's own definition
    // counts, and it is behind the project's trust gate.
    let Some(layer) = roots.project_origin() else {
        return Ok(None);
    };
    match config_skills::resolve_skill_in(&roots, &layer, skill_id) {
        Ok(resolved) => Ok(Some(resolved.item)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

/// Resolve a skill-script URI (`cairn://skills/<id>/scripts/<name>` or the
/// project-scoped `cairn://p/<PROJECT>/skills/<id>/scripts/<name>`) to its
/// on-disk path. Reuses skill scope resolution and the package-relative safe
/// path join, so traversal is rejected exactly as for readable skill subpaths.
/// Only paths under `scripts/` are allowed.
pub(crate) async fn resolve_skill_script_path(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    resource: &CairnResource,
) -> Result<PathBuf, String> {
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

    let project_path: Option<PathBuf> = if let Some(project) = &explicit_project {
        let base = project_path_by_key(orch, project).await?;
        Some(base)
    } else {
        match super::run_context::lookup_run(&orch.db.local, request).await {
            Ok(ctx) => {
                let base = super::run_context::project_path(&orch.db.local, &ctx.project_id)
                    .await
                    .ok()
                    .flatten()
                    .map(PathBuf::from);
                base
            }
            Err(_) => None,
        }
    };

    let skill = resolve_skill_for_scope(
        &orch.config_dir,
        &skill_id,
        explicit_project.is_some(),
        project_path.as_deref(),
    )?
    .ok_or_else(|| format!("Skill not found: {skill_id}"))?;
    let policy =
        crate::config::contextual_packages::load_contextual_packages(project_path.as_deref());
    if !policy.is_selected(
        crate::config::contextual_packages::ContextualPackageKind::Skill,
        &skill.id,
        &skill.bundles,
    ) {
        return Err(format!("Skill not found: {skill_id}"));
    }

    resolve_safe_path(&skill.dir_path, &path)
}

fn scope_label(skill: &FileSkill) -> String {
    match &skill.origin {
        cairn_config::library::Origin::Project { .. } => "project".to_string(),
        cairn_config::library::Origin::Workspace => "workspace".to_string(),
        cairn_config::library::Origin::Pack { id } => format!("pack {id}"),
    }
}

/// The rows a project's contextual-package policy selects, rendered the way
/// every library collection is: the rows in force with their layer and what
/// they shadow, then the project definitions that are not in force and why.
fn render_rows(
    rows: Vec<Listed<FileSkill>>,
    project_key: Option<&str>,
    project_only: bool,
    policy: &crate::config::contextual_packages::ContextualPackagesConfig,
) -> String {
    let rows = rows
        .into_iter()
        .filter(|row| match &row.entry {
            ConfigResult::Ok(skill) => policy.is_selected(
                crate::config::contextual_packages::ContextualPackageKind::Skill,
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
        &links(LibraryKind::Skill),
        |skill: &FileSkill| skill.description.clone(),
    )
}

/// Render the skills collection (workspace + project, project shadows workspace by id).
pub(crate) async fn read_skills_collection(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    explicit_project: Option<&str>,
) -> String {
    // Resolve project context: explicit project key + id + path, or current run.
    let (_project_id, project_key, project_path) = if let Some(project) = explicit_project {
        match project_path_by_key(orch, project).await {
            Ok(base) => {
                let id = super::run_context::project_id_by_key(&orch.db.local, project)
                    .await
                    .ok();
                (id, Some(cairn_uri::canonical_project(project)), Some(base))
            }
            Err(e) => return e,
        }
    } else {
        match super::run_context::lookup_run(&orch.db.local, request).await {
            Ok(ctx) => {
                let base = super::run_context::project_path(&orch.db.local, &ctx.project_id)
                    .await
                    .ok()
                    .flatten()
                    .map(PathBuf::from);
                (Some(ctx.project_id), Some(ctx.project_key), base)
            }
            Err(_) => (None, None, None),
        }
    };

    let rows = match config_skills::list_skill_rows(&LibraryRoots::at(
        &orch.config_dir,
        project_path.as_deref(),
    )) {
        Ok(rows) => rows,
        Err(e) => return format!("Error listing skills: {e}"),
    };
    let policy =
        crate::config::contextual_packages::load_contextual_packages(project_path.as_deref());
    let mut out = render_rows(
        rows,
        project_key.as_deref(),
        explicit_project.is_some(),
        &policy,
    );

    let create_uri = match explicit_project {
        Some(project) => cairn_uri::build_project_skills_uri(project),
        None => cairn_uri::build_skills_uri(),
    };
    out.push_str("## actions\n");
    out.push_str(&format!(
        "- [create skill]({create_uri}): required `payload.name`, `payload.description`, `payload.prompt`; optional `payload.allowedTools`, `payload.model`, `payload.sourceIssue`\n",
    ));
    out
}

/// Resolve and render a skill package given a scope URI context.
pub(crate) async fn read_skill(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    skill_id: &str,
    path: &[String],
    explicit_project: Option<&str>,
) -> String {
    let (_project_id, project_path) = if let Some(project) = explicit_project {
        match project_path_by_key(orch, project).await {
            Ok(base) => {
                let id = super::run_context::project_id_by_key(&orch.db.local, project)
                    .await
                    .ok();
                (id, Some(base))
            }
            Err(e) => return e,
        }
    } else {
        match super::run_context::lookup_run(&orch.db.local, request).await {
            Ok(ctx) => {
                let base = super::run_context::project_path(&orch.db.local, &ctx.project_id)
                    .await
                    .ok()
                    .flatten()
                    .map(PathBuf::from);
                (Some(ctx.project_id), base)
            }
            Err(_) => (None, None),
        }
    };

    let skill = match resolve_skill_for_scope(
        &orch.config_dir,
        skill_id,
        explicit_project.is_some(),
        project_path.as_deref(),
    ) {
        Ok(Some(skill)) => skill,
        Ok(None) => {
            return match explicit_project {
                Some(project) => {
                    format!(
                        "Skill not found in project {}: {skill_id}",
                        cairn_uri::canonical_project(project)
                    )
                }
                None => format!("Skill not found: {skill_id}"),
            }
        }
        Err(e) => return format!("Error loading skill: {e}"),
    };

    let policy =
        crate::config::contextual_packages::load_contextual_packages(project_path.as_deref());
    if !policy.is_selected(
        crate::config::contextual_packages::ContextualPackageKind::Skill,
        &skill.id,
        &skill.bundles,
    ) {
        return match explicit_project {
            Some(project) => format!(
                "Skill not found in project {}: {skill_id}",
                cairn_uri::canonical_project(project)
            ),
            None => format!("Skill not found: {skill_id}"),
        };
    }

    let scope = match explicit_project {
        Some(project) => SkillScopeUri::Project(cairn_uri::canonical_project(project)),
        None => SkillScopeUri::Contextual,
    };

    if path.is_empty() {
        return render_skill(&skill, Some(&scope));
    }

    // SKILL.md content is served at the skill root, not as a sub-resource.
    if path.len() == 1 && path[0].eq_ignore_ascii_case("SKILL.md") {
        return format!(
            "SKILL.md content is served at the skill root: {}",
            scope.skill_uri(&skill.id, &[])
        );
    }

    read_skill_subpath(&skill, path, &scope)
}

/// Render a skill at its root URI: the SKILL.md instruction body inline, plus
/// provenance, links to supporting package directories, and actions. SKILL.md
/// content lives here — there is no separate `.../SKILL.md` sub-resource.
///
/// `scope` is `None` for a pack's own version that a nearer definition
/// shadows: its root is the pack item address, its package files have no
/// address of their own, and it is never edited.
pub(crate) fn render_skill(skill: &FileSkill, scope: Option<&SkillScopeUri>) -> String {
    let mut out = format!("# Skill: {} (`{}`)\n\n", skill.name, skill.id);
    out.push_str(&format!("[{}]\n\n", scope_label(skill)));
    out.push_str(&format!("{}\n\n", skill.description));

    // The SKILL.md instruction body is the skill's content; serve it inline.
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

    // Supporting package directories (SKILL.md itself is served at this URI).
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

    let Some(scope) = scope else {
        return out;
    };
    let skill_uri = scope.skill_uri(&skill.id, &[]);
    out.push_str("## actions\n");
    out.push_str(&format!(
        "- [patch skill]({skill_uri}): optional `payload.description`, one of `payload.prompt` | `payload.appendToPrompt` | `payload.replaceSection`, `payload.allowedTools`, `payload.model`\n",
    ));
    out.push_str(&format!(
        "- [delete skill]({skill_uri}): optional `payload.reason`\n",
    ));
    out
}

fn read_skill_subpath(skill: &FileSkill, path: &[String], scope: &SkillScopeUri) -> String {
    let resolved = match resolve_safe_path(&skill.dir_path, path) {
        Ok(resolved) => resolved,
        Err(e) => return e,
    };

    if resolved.is_dir() {
        render_directory(skill, path, &resolved, scope)
    } else {
        match std::fs::read_to_string(&resolved) {
            Ok(content) => content,
            Err(e) => format!("Failed to read {}: {e}", path.join("/")),
        }
    }
}

fn render_directory(
    skill: &FileSkill,
    path: &[String],
    resolved: &Path,
    scope: &SkillScopeUri,
) -> String {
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
        Err(e) => return format!("Failed to read directory {rel}: {e}"),
    };
    entries.sort();

    if entries.is_empty() {
        out.push_str("(empty)\n");
        return out;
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
    out
}

/// Join package-relative segments under `dir_path`, rejecting traversal/escape.
fn resolve_safe_path(dir_path: &Path, segments: &[String]) -> Result<PathBuf, String> {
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

    /// Render the collection directly from listed rows, bypassing run-context
    /// resolution (which needs a DB). Mirrors `read_skills_collection`'s body.
    fn render(config_dir: &Path, project_path: Option<&Path>) -> String {
        render_rows(
            config_skills::list_skill_rows(&LibraryRoots::at(config_dir, project_path)).unwrap(),
            Some("cairn"),
            false,
            &crate::config::contextual_packages::load_contextual_packages(project_path),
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
        crate::config::trust_for_test(&config_dir, &project_dir, "cairn");

        let rendered = render(&config_dir, Some(&project_dir));
        // Project version wins and links project-scoped.
        assert!(rendered.contains("cairn://p/cairn/skills/shared"));
        assert!(
            rendered.contains("[@, shadows ~] — Project Version"),
            "{rendered}"
        );
        assert!(!rendered.contains("Workspace Version"));
    }

    #[test]
    fn untrusted_project_skill_is_listed_as_not_in_force() {
        let temp = tempdir().unwrap();
        let config_dir = temp.path().join("config");
        let project_dir = temp.path().join("project");
        std::fs::create_dir_all(config_dir.join("skills")).unwrap();
        write_project_skill(&project_dir, "helper", "Project helper");

        let rendered = render(&config_dir, Some(&project_dir));
        let (in_force, skipped) = rendered.split_once("## Not in force").expect(&rendered);
        assert!(in_force.contains("No skills found."), "{rendered}");
        assert!(
            skipped.contains("[@, untrusted: skipped] — Project helper"),
            "{rendered}"
        );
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
        // The SKILL.md body is served inline; there is no SKILL.md sub-resource link.
        assert!(rendered.contains("Body for ui."));
        assert!(!rendered.contains("cairn://skills/ui/SKILL.md"));
        assert!(!rendered.contains("cairn://skills/ui/references"));

        // Add a references dir and reload.
        std::fs::create_dir_all(skills.join("ui/references")).unwrap();
        let skill = write_skill(&skills, "ui", "UI work");
        let rendered = render_skill(&skill, Some(&SkillScopeUri::Project("cairn".to_string())));
        assert!(rendered.contains("cairn://p/cairn/skills/ui/references"));
        assert!(!rendered.contains("cairn://p/cairn/skills/ui/SKILL.md"));
        assert!(rendered.contains("Body for ui."));
    }

    #[test]
    fn read_subpath_returns_file_and_lists_dir() {
        let temp = tempdir().unwrap();
        let skills = temp.path().join("skills");
        std::fs::create_dir_all(skills.join("ui/references")).unwrap();
        std::fs::write(skills.join("ui/references/a.md"), "alpha").unwrap();
        let skill = write_skill(&skills, "ui", "UI work");

        let listing = read_skill_subpath(
            &skill,
            &["references".to_string()],
            &SkillScopeUri::Contextual,
        );
        assert!(listing.contains("a.md"));
        assert!(listing.contains("cairn://skills/ui/references/a.md"));

        let content = read_skill_subpath(
            &skill,
            &["references".to_string(), "a.md".to_string()],
            &SkillScopeUri::Contextual,
        );
        assert_eq!(content, "alpha");
    }

    // --- worktree-vs-base project skill resolution -----------------------
    //
    // These exercise the real read path end-to-end against a migrated DB with a
    // seeded run, proving that an active worktree run resolves project skills
    // from its branch checkout while a no-worktree run keeps the base-checkout
    // resolution.
}
