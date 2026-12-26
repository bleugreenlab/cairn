use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use cairn_config::library::{
    self, LibraryItem, LibraryKind, LibraryRef, LibraryRoots, Listed, Origin, ResolveError,
    Resolved,
};

use crate::skills::{parse_skill_markdown, skill_to_markdown_spec, SkillExportDataSpec};

use super::ConfigResult;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SkillMeta {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_issue: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) source_run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) source_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) source_file: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct SkillMetaUpdate {
    pub updated_by: Option<String>,
    pub source_issue: Option<String>,
    pub source_run_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FileSkill {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<String>,
    pub name: String,
    pub description: String,
    pub prompt: String,
    pub allowed_tools: Option<Vec<String>>,
    #[serde(default)]
    pub bundles: Vec<String>,
    pub origin: Origin,
    pub file_path: PathBuf,
    pub dir_path: PathBuf,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub meta: Option<SkillMeta>,
    #[serde(default)]
    pub has_references: bool,
    #[serde(default)]
    pub has_scripts: bool,
    #[serde(default)]
    pub has_assets: bool,
}

impl FileSkill {
    pub fn is_project_scoped(&self) -> bool {
        self.origin.is_project()
    }
}

impl LibraryItem for FileSkill {
    fn library_id(&self) -> &str {
        &self.id
    }

    fn authority(&self) -> Map<String, Value> {
        let FileSkill {
            id: _,
            parent: _,
            name: _,
            description: _,
            prompt: _,
            allowed_tools,
            bundles: _,
            origin: _,
            file_path: _,
            dir_path,
            meta: _,
            has_references: _,
            has_scripts: _,
            has_assets: _,
        } = self;
        let mut fields = Map::new();
        if let Some(tools) = allowed_tools {
            fields.insert("allowedTools".into(), json!(tools));
        }
        let scripts = dir_path.join("scripts");
        if scripts.is_dir() {
            let hash = match cairn_packs::hash_tree(&scripts) {
                Ok(cairn_packs::ContentHash::Present(hash)) => hash,
                Ok(cairn_packs::ContentHash::Missing) => String::new(),
                Err(error) => format!("unreadable: {error}"),
            };
            fields.insert("scripts".into(), json!(hash));
        }
        fields
    }
}

fn recognizes_legacy(origin: &Origin) -> bool {
    !matches!(origin, Origin::Pack { .. })
}

fn skill_definition<'a>(path: &'a Path, origin: &Origin) -> Option<(&'a str, u8)> {
    if path.join("SKILL.md").exists() {
        return Some((path.file_name()?.to_str()?, 0));
    }
    if recognizes_legacy(origin) {
        return library::file_definition(path, "md").map(|(stem, _)| (stem, 1));
    }
    None
}

fn load_skill_in(dir: &Path, id: &str, origin: &Origin) -> Option<ConfigResult<FileSkill>> {
    library::load_matching(
        dir,
        id,
        |path| skill_definition(path, origin),
        |path| {
            if path.is_dir() {
                return load_skill_dir(&path, origin.clone());
            }
            let id = path.file_stem().and_then(|stem| stem.to_str()).unwrap();
            let dir_path = dir.join(id);
            if origin.is_project() {
                return load_skill_file(&dir_path, path, origin.clone());
            }
            match migrate_legacy_skill(dir, id) {
                Ok(()) => load_skill_dir(&dir_path, origin.clone()),
                Err(error) => ConfigResult::Err { path, error },
            }
        },
    )
}

fn enumerate_skills(
    dir: &Path,
    origin: &Origin,
) -> Result<Vec<(String, ConfigResult<FileSkill>)>, String> {
    let entries: Vec<_> = std::fs::read_dir(dir)
        .map_err(|e| format!("Failed to read skills directory: {}", e))?
        .filter_map(|e| e.ok())
        .collect();

    let mut results = Vec::new();
    let mut dir_ids = std::collections::HashSet::new();
    for entry in &entries {
        let path = entry.path();
        if path.is_dir() && path.join("SKILL.md").exists() {
            if let Some(id) = path.file_name().and_then(|n| n.to_str()) {
                dir_ids.insert(id.to_string());
                results.push((id.to_string(), load_skill_dir(&path, origin.clone())));
            }
        }
    }

    if recognizes_legacy(origin) {
        for entry in &entries {
            let path = entry.path();
            if !path.is_file() || path.extension().and_then(|e| e.to_str()) != Some("md") {
                continue;
            }
            let Some(id) = super::id_from_path(&path) else {
                continue;
            };
            if dir_ids.contains(&id) {
                continue;
            }
            if origin.is_project() {
                let skill = load_skill_file(&dir.join(&id), path, origin.clone());
                results.push((id, skill));
                continue;
            }
            match migrate_legacy_skill(dir, &id) {
                Ok(()) => {
                    log::info!("Auto-migrated legacy skill: {}", id);
                    let migrated_dir = dir.join(&id);
                    results.push((id, load_skill_dir(&migrated_dir, origin.clone())));
                }
                Err(e) => {
                    log::warn!("Failed to auto-migrate skill {}: {}", id, e);
                    results.push((
                        id,
                        ConfigResult::Err {
                            path: path.clone(),
                            error: format!("Legacy skill needs migration: {}", e),
                        },
                    ));
                }
            }
        }
    }

    Ok(results)
}

pub fn list_skill_rows(roots: &LibraryRoots) -> Result<Vec<Listed<FileSkill>>, String> {
    roots.list(LibraryKind::Skill, |dir, origin| {
        enumerate_skills(dir, origin)
    })
}

pub fn list_skills(roots: &LibraryRoots) -> Result<Vec<ConfigResult<FileSkill>>, String> {
    Ok(library::active(list_skill_rows(roots)?))
}

pub struct SkillGroups {
    skills: BTreeMap<String, FileSkill>,
    parents: BTreeMap<String, String>,
    children: BTreeMap<String, Vec<String>>,
}

impl SkillGroups {
    pub fn top_level(&self) -> impl Iterator<Item = &FileSkill> {
        self.skills
            .values()
            .filter(|skill| !self.parents.contains_key(&skill.id))
    }

    pub fn children(&self, id: &str) -> impl ExactSizeIterator<Item = &FileSkill> {
        self.children
            .get(id)
            .map_or(&[][..], Vec::as_slice)
            .iter()
            .map(|id| &self.skills[id])
    }
}

pub fn contextual_skill_groups(
    roots: &LibraryRoots,
    policy: &super::contextual_packages::ContextualPackagesConfig,
) -> Result<SkillGroups, String> {
    use super::contextual_packages::ContextualPackageKind;

    let mut skills = BTreeMap::new();
    for result in list_skills(roots)? {
        if let ConfigResult::Ok(skill) = result {
            skills.entry(skill.id.clone()).or_insert(skill);
        }
    }
    skills.retain(|id, skill| policy.is_selected(ContextualPackageKind::Skill, id, &skill.bundles));

    let mut parents = BTreeMap::new();
    let mut children: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (id, skill) in &skills {
        if let Some(parent) = &skill.parent {
            if skills
                .get(parent)
                .is_some_and(|parent| parent.parent.is_none())
            {
                parents.insert(id.clone(), parent.clone());
                children.entry(parent.clone()).or_default().push(id.clone());
            }
        }
    }
    Ok(SkillGroups {
        skills,
        parents,
        children,
    })
}

pub fn validate_prospective_skill(
    roots: &LibraryRoots,
    target: &Origin,
    id: &str,
    parent: Option<&str>,
    bundles: &[String],
) -> Result<(), String> {
    use super::contextual_packages::{ContextualPackageKind, ContextualPackagesConfig};

    crate::skills::validate_skill_parent(id, parent)?;
    if target.is_project()
        && !roots
            .project
            .as_ref()
            .is_some_and(|project| project.trust.is_trusted())
    {
        return Ok(());
    }
    let policy: ContextualPackagesConfig = roots
        .project
        .as_ref()
        .and_then(|project| {
            std::fs::read_to_string(project.definitions_root.join("config.yaml")).ok()
        })
        .and_then(|text| cairn_config::project_settings::parse_project_settings(&text).ok())
        .and_then(|(settings, _)| settings.contextual_packages)
        .unwrap_or_default();
    let policy = policy.with_pack_ownership();
    let rows = list_skill_rows(roots)?;
    if target.is_workspace()
        && rows
            .iter()
            .any(|row| row.name == id && row.status.is_active() && row.origin.is_project())
    {
        return Ok(());
    }
    if !policy.is_selected(ContextualPackageKind::Skill, id, bundles) {
        return Ok(());
    }
    let winners: BTreeMap<_, _> = library::active(rows)
        .into_iter()
        .filter_map(|entry| match entry {
            ConfigResult::Ok(skill)
                if skill.id != id
                    && policy.is_selected(
                        ContextualPackageKind::Skill,
                        &skill.id,
                        &skill.bundles,
                    ) =>
            {
                Some((skill.id, skill.parent))
            }
            _ => None,
        })
        .collect();
    validate_group_relationship(&winners, id, parent)
}

pub fn validate_group_relationship(
    winners: &BTreeMap<String, Option<String>>,
    id: &str,
    parent: Option<&str>,
) -> Result<(), String> {
    if let Some(parent) = parent {
        if winners.get(parent).is_some_and(Option::is_some) {
            return Err(format!("Skill `{id}` cannot use `{parent}` as a parent because `{parent}` declares a parent of its own"));
        }
        if let Some((child, _)) = winners
            .iter()
            .find(|(_, declared)| declared.as_deref() == Some(id))
        {
            return Err(format!(
                "Skill `{id}` cannot declare a parent while `{child}` names it as its parent"
            ));
        }
    }
    Ok(())
}

fn resolve_with(
    resolve: impl FnOnce(
        &dyn Fn(&Path, &str, &Origin) -> Option<ConfigResult<FileSkill>>,
    ) -> Result<Resolved<FileSkill>, ResolveError>,
) -> Result<Resolved<FileSkill>, ResolveError> {
    let load = |dir: &Path, name: &str, origin: &Origin| load_skill_in(dir, name, origin);
    resolve(&load)
}

pub fn resolve_skill(
    roots: &LibraryRoots,
    reference: &str,
) -> Result<Resolved<FileSkill>, ResolveError> {
    let parsed = LibraryRef::parse(LibraryKind::Skill, reference).map_err(|error| {
        ResolveError::Invalid {
            path: PathBuf::new(),
            error,
            origin: None,
        }
    })?;
    resolve_with(|load| roots.resolve(LibraryKind::Skill, &parsed, load))
}

#[doc(hidden)]
pub fn capture_execution_skill(
    roots: &LibraryRoots,
    name: &str,
    source: cairn_domain::ExecutionSource,
) -> Result<
    (
        cairn_domain::ExecutionSkillPin,
        cairn_domain::PinnedSkillPackage,
    ),
    String,
> {
    if name.is_empty()
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
    {
        return Err(format!("Expected a bare skill name, got '{name}'"));
    }
    let resolved = resolve_skill(roots, name)
        .map_err(|error| format!("Cannot attach skill '{name}': {error}"))?;
    let skill = resolved.item;
    let uri = match resolved.origin {
        Origin::Project { key } => format!("cairn://p/{key}/skills/{}", skill.id),
        Origin::Workspace => format!("cairn://skills/{}", skill.id),
        Origin::Pack { id } => library::pack_item_uri(&id, LibraryKind::Skill, &skill.id),
    };
    let capture = || -> Result<cairn_domain::PinnedSkillPackage, String> {
        let mut files = BTreeMap::new();
        match std::fs::symlink_metadata(&skill.dir_path) {
            Ok(meta) if meta.is_dir() => {
                collect_skill_files(&skill.dir_path, &skill.dir_path, &mut files)?
            }
            Ok(_) => return Err("skill package is not a real directory".into()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.to_string()),
        }
        if skill.file_path != skill.dir_path.join("SKILL.md") {
            let meta =
                std::fs::symlink_metadata(&skill.file_path).map_err(|error| error.to_string())?;
            if !meta.is_file() {
                return Err("legacy skill is not a regular file".into());
            }
            files.insert(
                "SKILL.md".into(),
                std::fs::read(&skill.file_path).map_err(|error| error.to_string())?,
            );
        }
        Ok(cairn_domain::PinnedSkillPackage {
            authority: skill.authority(),
            files,
        })
    };
    let package = capture().map_err(|error| format!("Cannot capture skill '{name}': {error}"))?;
    let revision = execution_skill_revision(&package)?;
    let current = resolve_skill(roots, name)
        .map_err(|error| format!("Skill '{name}' changed during capture: {error}"))?;
    if current.item.file_path != skill.file_path
        || current.item.origin != skill.origin
        || current.item.authority() != package.authority
        || execution_skill_revision(&capture()?)? != revision
    {
        return Err(format!("Skill '{name}' changed during capture"));
    }
    let has_scripts = package
        .files
        .keys()
        .any(|path| path.starts_with("scripts/"));
    Ok((
        cairn_domain::ExecutionSkillPin {
            name: skill.id,
            uri,
            revision,
            has_scripts,
            source,
        },
        package,
    ))
}

fn collect_skill_files(
    root: &Path,
    dir: &Path,
    files: &mut BTreeMap<String, Vec<u8>>,
) -> Result<(), String> {
    for entry in std::fs::read_dir(dir).map_err(|error| error.to_string())? {
        let entry = entry.map_err(|error| error.to_string())?;
        let path = entry.path();
        let relative = path.strip_prefix(root).map_err(|error| error.to_string())?;
        let name = relative
            .iter()
            .map(|segment| {
                let segment = segment
                    .to_str()
                    .ok_or("skill package contains a non-UTF-8 path")?;
                if segment.contains('\\') {
                    return Err("skill package contains a nonportable path");
                }
                Ok(segment)
            })
            .collect::<Result<Vec<_>, _>>()?
            .join("/");
        let file_type = entry.file_type().map_err(|error| error.to_string())?;
        if file_type.is_dir() {
            collect_skill_files(root, &path, files)?;
        } else if file_type.is_file() {
            files.insert(
                name,
                std::fs::read(&path).map_err(|error| error.to_string())?,
            );
        } else {
            return Err(format!(
                "skill package entry '{name}' is not a regular file or directory"
            ));
        }
    }
    Ok(())
}

pub(crate) fn execution_skill_revision(
    package: &cairn_domain::PinnedSkillPackage,
) -> Result<String, String> {
    use sha2::{Digest, Sha256};
    let bytes = serde_json::to_vec(package).map_err(|error| error.to_string())?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

pub(crate) type VerifiedSkillPin = (
    cairn_domain::ExecutionSkillPin,
    cairn_domain::PinnedSkillPackage,
);

#[doc(hidden)]
pub fn verify_job_skill_pins<'a>(
    pins: impl Iterator<Item = &'a cairn_domain::ExecutionSkillPin>,
    packages: &BTreeMap<String, cairn_domain::PinnedSkillPackage>,
) -> Result<Vec<VerifiedSkillPin>, cairn_core_base::storage::DbError> {
    use cairn_core_base::storage::DbError;
    pins.map(|pin| {
        let package = packages
            .get(&pin.name)
            .ok_or_else(|| DbError::Row(format!("Missing pinned skill '{}'", pin.name)))?;
        if execution_skill_revision(package).map_err(DbError::Row)? != pin.revision {
            return Err(DbError::Row(format!(
                "Corrupt content for pinned skill '{}'",
                pin.name
            )));
        }
        Ok((pin.clone(), package.clone()))
    })
    .collect()
}

#[doc(hidden)]
pub fn matching_pinned_skill_index<'a>(
    names: impl Iterator<Item = &'a str>,
    requested: &str,
) -> Option<usize> {
    let mut folded = None;
    let mut ambiguous = false;
    for (index, name) in names.enumerate() {
        if name == requested {
            return Some(index);
        }
        if name.eq_ignore_ascii_case(requested) && folded.replace(index).is_some() {
            ambiguous = true;
        }
    }
    if ambiguous {
        None
    } else {
        folded
    }
}

pub async fn pinned_skill_for_job(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
    skill_name: &str,
) -> Result<Option<VerifiedSkillPin>, String> {
    let mut skills = crate::execution::jobs::job_prompt_pins(db, job_id)
        .await?
        .skills;
    let index =
        matching_pinned_skill_index(skills.iter().map(|(pin, _)| pin.name.as_str()), skill_name);
    Ok(index.map(|index| skills.remove(index)))
}

#[doc(hidden)]
pub fn pinned_skill_prompt(
    pin: &cairn_domain::ExecutionSkillPin,
    package: &cairn_domain::PinnedSkillPackage,
) -> Result<String, String> {
    let markdown = package
        .files
        .get("SKILL.md")
        .and_then(|bytes| std::str::from_utf8(bytes).ok())
        .ok_or_else(|| format!("Pinned skill '{}' has no valid SKILL.md", pin.name))?;
    Ok(parse_skill_markdown(markdown)?.prompt)
}

pub fn resolve_skill_in(
    roots: &LibraryRoots,
    layer: &Origin,
    id: &str,
) -> Result<Resolved<FileSkill>, ResolveError> {
    resolve_with(|load| roots.resolve_in(LibraryKind::Skill, layer, id, load))
}

pub fn find_skill_in(
    roots: &LibraryRoots,
    layer: &Origin,
    id: &str,
) -> Result<Resolved<FileSkill>, ResolveError> {
    resolve_with(|load| roots.find_in(LibraryKind::Skill, layer, id, load))
}

pub fn get_skill(roots: &LibraryRoots, id: &str) -> Result<Option<FileSkill>, String> {
    match resolve_skill(roots, id) {
        Ok(resolved) => Ok(Some(resolved.item)),
        Err(error) if error.is_not_found() => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

pub fn save_skill(
    roots: &LibraryRoots,
    skill: &FileSkill,
    layer: Option<&Origin>,
    meta_update: Option<SkillMetaUpdate>,
) -> Result<PathBuf, String> {
    crate::skills::validate_skill_parent(&skill.id, skill.parent.as_deref())?;
    let target = layer.unwrap_or(&skill.origin);
    if let Origin::Pack { id: pack } = target {
        return Err(library::pack_edit_refusal(
            LibraryKind::Skill,
            &skill.id,
            pack,
        ));
    }
    let skill_dir = if layer.is_none() && !skill.dir_path.as_os_str().is_empty() {
        skill.dir_path.clone()
    } else {
        roots
            .layer_dir(LibraryKind::Skill, target)
            .ok_or("Project path required for project-scoped skill")?
            .join(&skill.id)
    };
    validate_prospective_skill(
        roots,
        target,
        &skill.id,
        skill.parent.as_deref(),
        &skill.bundles,
    )?;
    std::fs::create_dir_all(&skill_dir)
        .map_err(|e| format!("Failed to create skill directory: {}", e))?;
    if skill.origin.pack_id().is_some() && skill.dir_path.is_dir() && skill.dir_path != skill_dir {
        copy_skill_package(&skill.dir_path, &skill_dir)?;
    }

    let markdown = skill_to_markdown_spec(SkillExportDataSpec {
        slug: &skill.id,
        parent: skill.parent.as_deref(),
        display_name: &skill.name,
        description: &skill.description,
        allowed_tools: skill.allowed_tools.as_deref(),
        bundles: &skill.bundles,
        prompt: &skill.prompt,
    });

    let skill_md_path = skill_dir.join("SKILL.md");
    std::fs::write(&skill_md_path, &markdown)
        .map_err(|e| format!("Failed to write SKILL.md: {}", e))?;

    if let Some(update) = meta_update {
        write_meta(&skill_dir, update)?;
    }

    Ok(skill_md_path)
}

#[doc(hidden)]
pub fn write_meta(skill_dir: &Path, update: SkillMetaUpdate) -> Result<(), String> {
    let meta_path = skill_dir.join(".meta.json");
    let source = std::fs::read_to_string(&meta_path).ok();
    let meta_json = render_skill_meta(source.as_deref(), update)?;
    std::fs::write(&meta_path, meta_json).map_err(|e| format!("Failed to write .meta.json: {}", e))
}

pub fn render_skill_meta(source: Option<&str>, update: SkillMetaUpdate) -> Result<String, String> {
    let now = chrono::Utc::now().to_rfc3339();
    let mut meta = source
        .and_then(|source| serde_json::from_str::<SkillMeta>(source).ok())
        .unwrap_or_default();

    meta.updated_at = Some(now.clone());
    if let Some(by) = update.updated_by {
        meta.updated_by = Some(by);
        if meta.created_by.is_none() {
            meta.created_by = meta.updated_by.clone();
        }
    }
    if meta.created_at.is_none() {
        meta.created_at = Some(now);
    }
    if let Some(issue) = update.source_issue {
        meta.source_issue = Some(issue);
    }
    if let Some(run_id) = update.source_run_id {
        meta.source_run_id = Some(run_id);
    }

    serde_json::to_string_pretty(&meta)
        .map_err(|e| format!("Failed to serialize .meta.json: {}", e))
}

pub(crate) fn copy_skill_package(source_dir: &Path, dest_dir: &Path) -> Result<(), String> {
    for subdir in &["scripts", "references", "assets"] {
        let src = source_dir.join(subdir);
        if src.is_dir() {
            let dst = dest_dir.join(subdir);
            copy_dir_recursive(&src, &dst)
                .map_err(|e| format!("Failed to copy {}: {}", subdir, e))?;
        }
    }
    Ok(())
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        if src_path.is_dir() {
            copy_dir_recursive(&src_path, &dst_path)?;
        } else {
            std::fs::copy(&src_path, &dst_path)?;
        }
    }
    Ok(())
}

pub fn delete_skill(
    roots: &LibraryRoots,
    id: &str,
    layer: Option<&Origin>,
) -> Result<Option<PathBuf>, String> {
    let (origin, dir) = match layer {
        Some(origin @ (Origin::Project { .. } | Origin::Workspace)) => {
            let dir = roots
                .layer_dir(LibraryKind::Skill, origin)
                .ok_or_else(|| format!("No {origin} layer to delete skill `{id}` from"))?;
            let Some(path) =
                library::matching_definition(&dir, id, |path| skill_definition(path, origin))?
            else {
                return Ok(None);
            };
            (origin.clone(), path)
        }
        Some(origin) => match resolve_skill_in(roots, origin, id) {
            Ok(resolved) => (resolved.origin, resolved.item.dir_path),
            Err(ResolveError::Invalid {
                path,
                origin: Some(origin),
                ..
            }) => (origin, path.parent().map(Path::to_path_buf).unwrap_or(path)),
            Err(error) if error.is_not_found() => return Ok(None),
            Err(error) => return Err(error.to_string()),
        },
        None => match resolve_skill(roots, id) {
            Ok(resolved) => (resolved.origin, resolved.item.dir_path),
            Err(ResolveError::Invalid {
                path,
                origin: Some(origin),
                ..
            }) => (origin, path.parent().map(Path::to_path_buf).unwrap_or(path)),
            Err(error) if error.is_not_found() => return Ok(None),
            Err(error) => return Err(error.to_string()),
        },
    };
    library::remove_definition(roots, LibraryKind::Skill, id, &origin, &dir).map(Some)
}

#[doc(hidden)]
pub fn migrate_legacy_skill(skills_dir: &Path, id: &str) -> Result<(), String> {
    let legacy_path = skills_dir.join(format!("{}.md", id));
    if !legacy_path.exists() {
        return Err(format!("Legacy skill file not found: {}", id));
    }

    let content = std::fs::read_to_string(&legacy_path)
        .map_err(|e| format!("Failed to read legacy skill: {}", e))?;
    let parsed =
        parse_skill_markdown(&content).map_err(|e| format!("Parse error for {}: {}", id, e))?;

    crate::skills::validate_skill_parent(id, parsed.parent.as_deref())?;
    let skill_dir = skills_dir.join(id);
    std::fs::create_dir_all(&skill_dir)
        .map_err(|e| format!("Failed to create skill directory: {}", e))?;

    let markdown = skill_to_markdown_spec(SkillExportDataSpec {
        slug: id,
        parent: parsed.parent.as_deref(),
        display_name: &parsed.name,
        description: &parsed.description,
        allowed_tools: parsed.allowed_tools.as_deref(),
        bundles: &parsed.bundles,
        prompt: &parsed.prompt,
    });
    std::fs::write(skill_dir.join("SKILL.md"), &markdown)
        .map_err(|e| format!("Failed to write SKILL.md: {}", e))?;

    let now = chrono::Utc::now().to_rfc3339();
    let meta = SkillMeta {
        created_at: Some(now.clone()),
        updated_at: Some(now),
        ..Default::default()
    };
    std::fs::write(
        skill_dir.join(".meta.json"),
        serde_json::to_string_pretty(&meta).map_err(|e| format!("Failed: {}", e))?,
    )
    .map_err(|e| format!("Failed to write .meta.json: {}", e))?;

    std::fs::remove_file(&legacy_path)
        .map_err(|e| format!("Failed to remove legacy file: {}", e))?;
    Ok(())
}

#[doc(hidden)]
pub fn load_skill_dir(dir_path: &Path, origin: Origin) -> ConfigResult<FileSkill> {
    load_skill_file(dir_path, dir_path.join("SKILL.md"), origin)
}

fn load_skill_file(
    dir_path: &Path,
    skill_md_path: PathBuf,
    origin: Origin,
) -> ConfigResult<FileSkill> {
    let id = match dir_path.file_name().and_then(|n| n.to_str()) {
        Some(name) => name.to_string(),
        None => {
            return ConfigResult::Err {
                path: dir_path.to_path_buf(),
                error: "Could not determine skill ID from directory name".to_string(),
            }
        }
    };

    let content = match std::fs::read_to_string(&skill_md_path) {
        Ok(c) => c,
        Err(e) => {
            return ConfigResult::Err {
                path: skill_md_path,
                error: format!("Failed to read SKILL.md: {}", e),
            }
        }
    };

    match parse_skill_markdown(&content).and_then(|parsed| {
        crate::skills::validate_skill_parent(&id, parsed.parent.as_deref())?;
        Ok(parsed)
    }) {
        Ok(parsed) => ConfigResult::Ok(FileSkill {
            id,
            name: parsed.name,
            parent: parsed.parent,
            description: parsed.description,
            prompt: parsed.prompt,
            allowed_tools: parsed.allowed_tools,
            bundles: parsed.bundles,
            origin,
            file_path: skill_md_path,
            dir_path: dir_path.to_path_buf(),
            meta: load_meta(dir_path),
            has_references: dir_path.join("references").is_dir(),
            has_scripts: dir_path.join("scripts").is_dir(),
            has_assets: dir_path.join("assets").is_dir(),
        }),
        Err(e) => ConfigResult::Err {
            path: skill_md_path,
            error: e,
        },
    }
}

fn load_meta(dir_path: &Path) -> Option<SkillMeta> {
    std::fs::read_to_string(dir_path.join(".meta.json"))
        .ok()
        .and_then(|s| serde_json::from_str(&s).ok())
}
