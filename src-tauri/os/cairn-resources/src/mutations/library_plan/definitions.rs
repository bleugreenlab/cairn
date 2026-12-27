use std::collections::BTreeMap;

use cairn_config::library::{LibraryKind, LibraryRoots, Origin};
use cairn_core::agents::{agent_to_markdown, AgentExportData};
use cairn_core::config::agents::FileAgent;
use cairn_core::internal::callback::types::{ChangeItem, ChangeMode};
use cairn_core::models::slugify;
use cairn_core::models::RecipeFile;
use cairn_core::skills::{parse_skill_markdown, replace_section_in_prompt, validate_skill_name};
use cairn_core_base::text_edits::text_replacement::TextReplacement;
use serde_json::{json, Value};

use super::super::{payload_str, payload_trimmed_non_empty_str, payload_value};

pub(super) fn plan(
    kind: LibraryKind,
    mode: ChangeMode,
    id: Option<&str>,
    payload: &Value,
    files: &BTreeMap<String, String>,
    layer: &Origin,
    beneath: Option<&LibraryRoots>,
) -> Result<Vec<ChangeItem>, String> {
    if !matches!(
        mode,
        ChangeMode::Create | ChangeMode::Patch | ChangeMode::Delete
    ) {
        return Err(format!(
            "Unsupported library definition mode: {}",
            mode.as_str()
        ));
    }
    let id = if mode == ChangeMode::Create {
        match kind {
            LibraryKind::Agent => slugify(required_name(payload)?),
            LibraryKind::Addon => payload_str(payload, "id", &[])
                .ok_or("payload.id is required")?
                .to_string(),
            LibraryKind::Recipe => {
                let recipe = recipe(required_content(payload)?)?;
                payload_trimmed_non_empty_str(payload, "id", &[])
                    .map(str::to_owned)
                    .unwrap_or_else(|| slugify(&recipe.name))
            }
            LibraryKind::Skill => required_name(payload)?.to_string(),
            _ => return Err("Not a library definition kind".into()),
        }
    } else {
        id.ok_or("A library definition id is required")?.to_string()
    };
    validate_id(kind, &id)?;
    let existing = existing_path(kind, &id, files)?;
    if mode == ChangeMode::Create && existing.is_some() {
        return Err(format!("Library definition already exists: {id}"));
    }
    if mode != ChangeMode::Create
        && existing.is_none()
        && !(kind == LibraryKind::Addon && mode == ChangeMode::Patch)
    {
        return Err(format!("Library definition not found in project: {id}"));
    }
    let path = existing.unwrap_or_else(|| match kind {
        LibraryKind::Agent => cairn_config::project_source::tree_rel(&format!("agents/{id}.md")),
        LibraryKind::Addon => cairn_config::project_source::tree_rel(&format!("addons/{id}.md")),
        LibraryKind::Recipe => {
            cairn_config::project_source::tree_rel(&format!("recipes/{id}.yaml"))
        }
        LibraryKind::Skill => {
            cairn_config::project_source::tree_rel(&format!("skills/{id}/SKILL.md"))
        }
        _ => unreachable!(),
    });
    if mode == ChangeMode::Delete {
        let paths = if kind == LibraryKind::Skill && path.ends_with("/SKILL.md") {
            let prefix = format!("{}/", path.strip_suffix("/SKILL.md").unwrap());
            files
                .keys()
                .filter(|p| p.starts_with(&prefix))
                .cloned()
                .collect()
        } else {
            vec![path]
        };
        return Ok(paths
            .into_iter()
            .map(|path| change(path, ChangeMode::Delete, None))
            .collect());
    }
    let source = files.get(&path).map(String::as_str);
    let content = match kind {
        LibraryKind::Agent => {
            let canonical_id = path
                .rsplit('/')
                .next()
                .and_then(|file| file.strip_suffix(".md"))
                .unwrap_or(&id);
            agent(canonical_id, source, payload, layer, beneath)?
        }
        LibraryKind::Addon => {
            let content = crate::mutations::addons::content(payload)?;
            let canonical = std::path::Path::new(&path)
                .file_stem()
                .and_then(|name| name.to_str())
                .ok_or("Invalid addon filename")?;
            cairn_core::config::addons::parse_addon(canonical, content, Origin::Workspace)?;
            content.to_string()
        }
        LibraryKind::Recipe => recipe_content(source, payload)?,
        LibraryKind::Skill => skill(&id, source, payload)?,
        _ => unreachable!(),
    };
    if kind == LibraryKind::Skill && !path.ends_with("/SKILL.md") {
        return Ok(vec![
            change(
                cairn_config::project_source::tree_rel(&format!("skills/{id}/SKILL.md")),
                ChangeMode::Create,
                Some(json!({"content":content})),
            ),
            change(path, ChangeMode::Delete, None),
        ]);
    }
    let (mode, payload) = match source {
        Some("") if kind == LibraryKind::Addon => {
            (ChangeMode::Replace, json!({"content": content}))
        }
        Some("") => return Err("Cannot safely patch an empty library definition".into()),
        Some(source) => (
            ChangeMode::Patch,
            json!({"old_string": source, "new_string": content, "replace_all": false}),
        ),
        None => (ChangeMode::Create, json!({"content": content})),
    };
    Ok(vec![change(path, mode, Some(payload))])
}

fn change(path: String, mode: ChangeMode, payload: Option<Value>) -> ChangeItem {
    ChangeItem {
        target: format!("file:{path}"),
        mode,
        payload,
    }
}

fn required_name(payload: &Value) -> Result<&str, String> {
    payload_trimmed_non_empty_str(payload, "name", &[])
        .ok_or_else(|| "payload.name is required and must be a non-empty string".into())
}

fn required_content(payload: &Value) -> Result<&str, String> {
    payload_str(payload, "content", &[])
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| "payload.content is required and must be the recipe YAML body".into())
}

fn validate_id(kind: LibraryKind, id: &str) -> Result<(), String> {
    if id.is_empty() || id == "." || id == ".." || id.contains(['/', '\\', '\0']) || id.trim() != id
    {
        return Err(format!("Invalid library definition id: {id:?}"));
    }
    if kind == LibraryKind::Skill {
        validate_skill_name(id)?;
    }
    if matches!(kind, LibraryKind::Recipe | LibraryKind::Addon)
        && !cairn_core::config::recipes::is_recipe_id(id)
    {
        return Err(format!(
            "Invalid {kind} id {id:?}: {}",
            cairn_core::models::RECIPE_ID_SHAPE
        ));
    }
    Ok(())
}

pub(super) fn existing_path(
    kind: LibraryKind,
    id: &str,
    files: &BTreeMap<String, String>,
) -> Result<Option<String>, String> {
    match kind {
        LibraryKind::Addon => {
            use std::path::{Path, PathBuf};
            let dir = cairn_config::project_source::tree_rel("addons");
            let dir = Path::new(&dir);
            let candidates = files
                .keys()
                .map(Path::new)
                .filter(|path| path.parent() == Some(dir))
                .map(PathBuf::from);
            cairn_config::library::matching_definition_paths(dir, id, candidates, |path| {
                if path.extension()?.to_str()? != "md" {
                    return None;
                }
                Some((path.file_stem()?.to_str()?, 0))
            })
            .map(|path| path.map(|path| path.to_string_lossy().into_owned()))
        }
        LibraryKind::Agent => {
            let path = cairn_config::project_source::tree_rel(&format!("agents/{id}.md"));
            Ok(files.contains_key(&path).then_some(path))
        }
        LibraryKind::Skill => {
            let path = cairn_config::project_source::tree_rel(&format!("skills/{id}/SKILL.md"));
            if files.contains_key(&path) {
                return Ok(Some(path));
            }
            let legacy = cairn_config::project_source::tree_rel(&format!("skills/{id}.md"));
            Ok(files.contains_key(&legacy).then_some(legacy))
        }
        LibraryKind::Recipe => {
            let mut candidates = Vec::new();
            for path in files.keys() {
                let Some(name) =
                    path.strip_prefix(&cairn_config::project_source::tree_rel("recipes/"))
                else {
                    continue;
                };
                if name.contains('/') {
                    continue;
                }
                let Some((stem, extension)) = name.rsplit_once('.') else {
                    continue;
                };
                let rank = match extension {
                    "yaml" => 0,
                    "yml" => 1,
                    _ => continue,
                };
                if stem.eq_ignore_ascii_case(id) {
                    candidates.push((stem != id, rank, stem, path));
                }
            }
            candidates.sort();
            if let Some((inexact, _, stem, path)) = candidates.first() {
                if *inexact && candidates.iter().any(|candidate| candidate.2 != *stem) {
                    return Err(format!(
                        "Recipe id {id:?} matches multiple definitions; name one exactly"
                    ));
                }
                Ok(Some((*path).clone()))
            } else {
                Ok(None)
            }
        }
        _ => Err("Not a library definition kind".into()),
    }
}

fn agent(
    id: &str,
    source: Option<&str>,
    payload: &Value,
    layer: &Origin,
    beneath: Option<&LibraryRoots>,
) -> Result<String, String> {
    use cairn_config::agent_markdown::parse_agent_markdown_in;
    let mut agent = if let Some(source) = source {
        let parsed = parse_agent_markdown_in(source, Some(id), &Origin::Workspace)?;
        FileAgent {
            id: id.to_string(),
            name: parsed.name,
            description: parsed.description,
            prompt: parsed.prompt,
            models: parsed.models,
            fence: parsed.fence,
            skills: parsed.skills,
            hooks: parsed.hooks,
            icon: parsed.icon,
            bundles: parsed.bundles,
            seed_budget_tokens: parsed.seed_budget_tokens,
            seed_eras: parsed.seed_eras,
            read_only: parsed.read_only,
            system: parsed.system,
            origin: Origin::Workspace,
            file_path: Default::default(),
        }
    } else {
        FileAgent {
            id: id.to_string(),
            name: required_name(payload)?.to_string(),
            description: String::new(),
            prompt: String::new(),
            models: Vec::new(),
            fence: None,
            skills: None,
            hooks: None,
            icon: None,
            bundles: Vec::new(),
            seed_budget_tokens: None,
            seed_eras: None,
            read_only: false,
            system: false,
            origin: Origin::Workspace,
            file_path: Default::default(),
        }
    };
    if let Some(name) = payload_trimmed_non_empty_str(payload, "name", &[]) {
        agent.name = name.to_string();
    }
    let replaced = source.map(|_| agent.fence.unwrap_or_default());
    super::super::agents::apply_fields(&mut agent, payload)?;
    cairn_core::config::agents::refuse_saving_a_wider_fence(
        beneath,
        layer,
        id,
        replaced,
        agent.fence,
    )?;
    let markdown = agent_to_markdown(AgentExportData {
        id: &agent.id,
        name: &agent.name,
        description: &agent.description,
        models: &agent.models,
        prompt: &agent.prompt,
        fence: agent.fence,
        skills: agent.skills.as_deref(),
        hooks: agent.hooks.as_ref(),
        icon: agent.icon.as_deref(),
        bundles: &agent.bundles,
        seed_budget_tokens: agent.seed_budget_tokens,
        seed_eras: agent.seed_eras,
        read_only: agent.read_only,
    });
    parse_agent_markdown_in(&markdown, Some(id), &Origin::Workspace)?;
    Ok(markdown)
}

fn recipe(content: &str) -> Result<RecipeFile, String> {
    let mut recipe = RecipeFile::from_yaml(content)?;
    cairn_core::config::contextual_packages::normalize_bundles(&mut recipe.bundles)?;
    let validation = recipe.validate();
    if !validation.valid {
        return Err(format!("Invalid recipe: {}", validation.errors.join(", ")));
    }
    Ok(recipe)
}

fn recipe_content(source: Option<&str>, payload: &Value) -> Result<String, String> {
    if let Some(source) = source {
        recipe(source)?;
    }
    if let Some(edit) = TextReplacement::from_payload(payload)? {
        if payload_str(payload, "content", &[]).is_some_and(|s| !s.trim().is_empty()) {
            return Err("payload.content cannot be combined with old_string/new_string".into());
        }
        let updated = edit.apply(source.ok_or("Text replacement requires an existing recipe")?)?;
        recipe(&updated)?;
        return Ok(updated);
    }
    let parsed = recipe(required_content(payload)?)?;
    let bundles = parsed.bundles.clone();
    let mut normalized: RecipeFile = parsed.into_recipe(None, None).into();
    normalized.bundles = bundles;
    normalized.to_yaml()
}

fn string_array(payload: &Value, key: &str) -> Result<Option<Vec<String>>, String> {
    match payload.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Array(values)) => values
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| format!("payload.{key} must be an array of strings"))
            })
            .collect::<Result<Vec<_>, _>>()
            .map(Some),
        _ => Err(format!("payload.{key} must be an array of strings")),
    }
}

pub(super) fn validate_skill_group(
    config_dir: &std::path::Path,
    files: &BTreeMap<String, String>,
    directory: &str,
    candidate: &str,
) -> Result<(), String> {
    use cairn_core::config::{contextual_packages::*, skills, ConfigResult};

    let prefix = cairn_config::project_source::tree_rel("skills/");
    let Some(id) = directory
        .strip_prefix(&prefix)
        .and_then(|path| path.strip_suffix('/'))
    else {
        return Err("Staged skill must be in the project skills directory".into());
    };
    let proposed = parse_skill_markdown(candidate)?;
    if proposed.parent.is_none() {
        return Ok(());
    }
    let policy = files
        .get(&cairn_config::project_source::tree_rel("config.yaml"))
        .and_then(|text| cairn_config::project_settings::parse_project_settings(text).ok())
        .and_then(|(settings, _)| settings.contextual_packages)
        .unwrap_or_default()
        .with_pack_ownership();
    let selected = |id: &str, bundles: &[String]| {
        policy.is_selected(ContextualPackageKind::Skill, id, bundles)
    };
    if !selected(id, &proposed.bundles) {
        return Ok(());
    }

    let roots = cairn_config::library::LibraryRoots::workspace(config_dir);
    let mut winners: BTreeMap<_, _> = skills::list_skills(&roots)?
        .into_iter()
        .filter_map(|entry| match entry {
            ConfigResult::Ok(skill) if selected(&skill.id, &skill.bundles) => {
                Some((skill.id, skill.parent))
            }
            _ => None,
        })
        .collect();
    for (path, text) in files {
        let Some(slug) = path
            .strip_prefix(&prefix)
            .and_then(|path| path.strip_suffix("/SKILL.md"))
        else {
            continue;
        };
        if validate_skill_name(slug).is_err() {
            continue;
        }
        winners.remove(slug);
        if let Ok(skill) = parse_skill_markdown(text) {
            if selected(slug, &skill.bundles) {
                winners.insert(slug.to_owned(), skill.parent);
            }
        }
    }
    winners.remove(id);
    skills::validate_group_relationship(&winners, id, proposed.parent.as_deref())
}

fn skill(id: &str, source: Option<&str>, payload: &Value) -> Result<String, String> {
    let mut parsed = if let Some(source) = source {
        parse_skill_markdown(source)?
    } else {
        let description = payload_str(payload, "description", &[])
            .filter(|s| !s.is_empty())
            .ok_or("payload.description is required and must be a non-empty string")?;
        if description.len() > 1024 {
            return Err("payload.description must be 1024 characters or fewer".into());
        }
        cairn_core::skills::ParsedSkill {
            id: id.to_string(),
            id_generated: false,
            parent: None,
            name: cairn_core::skills::titlecase_slug(id),
            description: description.to_string(),
            prompt: payload_str(payload, "prompt", &[])
                .ok_or("payload.prompt is required")?
                .to_string(),
            allowed_tools: None,
            bundles: Vec::new(),
        }
    };
    if source.is_some() {
        let prompt = payload_str(payload, "prompt", &[]);
        let append = payload_str(payload, "appendToPrompt", &["append_to_prompt"]);
        let section = payload_value(payload, "replaceSection", &["replace_section"]);
        if [prompt.is_some(), append.is_some(), section.is_some()]
            .into_iter()
            .filter(|v| *v)
            .count()
            > 1
        {
            return Err(
                "At most one of prompt, appendToPrompt, or replaceSection may be set".into(),
            );
        }
        if let Some(description) = payload_str(payload, "description", &[]) {
            parsed.description = description.to_string();
        }
        if let Some(prompt) = prompt {
            parsed.prompt = prompt.to_string();
        } else if let Some(append) = append {
            parsed.prompt.push('\n');
            parsed.prompt.push_str(append);
        } else if let Some(section) = section {
            let heading = section
                .get("heading")
                .and_then(Value::as_str)
                .ok_or("payload.replaceSection.heading is required")?;
            let content = section
                .get("content")
                .and_then(Value::as_str)
                .ok_or("payload.replaceSection.content is required")?;
            parsed.prompt = replace_section_in_prompt(&parsed.prompt, heading, content)
                .map_err(|e| format!("Section replacement failed: {e}"))?;
        }
    }
    if let Some(tools) = string_array(payload, "allowedTools")? {
        parsed.allowed_tools = (!tools.is_empty()).then_some(tools);
    }
    let markdown =
        cairn_core::skills::skill_to_markdown_spec(cairn_core::skills::SkillExportDataSpec {
            slug: id,
            display_name: &parsed.name,
            parent: parsed.parent.as_deref(),
            description: &parsed.description,
            allowed_tools: parsed.allowed_tools.as_deref(),
            bundles: &parsed.bundles,
            prompt: &parsed.prompt,
        });
    parse_skill_markdown(&markdown)?;
    Ok(markdown)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recipe_resolution_retains_branch_spelling_and_refuses_ambiguous_names() {
        let files = BTreeMap::from([
            (".cairn/recipes/Build.yml".into(), String::new()),
            (".cairn/recipes/Build.yaml".into(), String::new()),
        ]);
        let changes = plan(
            LibraryKind::Recipe,
            ChangeMode::Delete,
            Some("build"),
            &Value::Null,
            &files,
            &Origin::Workspace,
            None,
        )
        .unwrap();
        assert_eq!(changes[0].target, "file:.cairn/recipes/Build.yaml");
        let mut ambiguous = files;
        ambiguous.insert(".cairn/recipes/BUILD.yml".into(), String::new());
        assert!(plan(
            LibraryKind::Recipe,
            ChangeMode::Delete,
            Some("build"),
            &Value::Null,
            &ambiguous,
            &Origin::Workspace,
            None,
        )
        .is_err());
    }

    #[test]
    fn skill_delete_removes_only_the_addressed_package() {
        let files = BTreeMap::from([
            (".cairn/skills/rust-dev/SKILL.md".into(), String::new()),
            (
                ".cairn/skills/rust-dev/references/guide.md".into(),
                String::new(),
            ),
            (".cairn/skills/rust-dev/.meta.json".into(), String::new()),
            (
                ".cairn/skills/rust-dev-extra/SKILL.md".into(),
                String::new(),
            ),
        ]);
        let changes = plan(
            LibraryKind::Skill,
            ChangeMode::Delete,
            Some("rust-dev"),
            &Value::Null,
            &files,
            &Origin::Workspace,
            None,
        )
        .unwrap();
        assert_eq!(changes.len(), 3);
        assert!(changes.iter().all(|change| {
            change.mode == ChangeMode::Delete
                && change.target.starts_with("file:.cairn/skills/rust-dev/")
        }));
    }

    #[test]
    fn agent_patch_is_guarded_by_branch_source_and_preserves_untouched_fields() {
        let source = "---\nname: Original\ndescription: Existing\nreadOnly: true\nbundles: [core]\n---\n\nOld prompt";
        let files = BTreeMap::from([(".cairn/agents/custom.md".into(), source.into())]);
        let changes = plan(
            LibraryKind::Agent,
            ChangeMode::Patch,
            Some("custom"),
            &json!({"name": "Renamed", "prompt": "New prompt"}),
            &files,
            &Origin::Workspace,
            None,
        )
        .unwrap();
        assert_eq!(changes[0].target, "file:.cairn/agents/custom.md");
        assert_eq!(changes[0].mode, ChangeMode::Patch);
        let payload = changes[0].payload.as_ref().unwrap();
        assert_eq!(payload["old_string"], source);
        assert_eq!(payload["replace_all"], false);
        let parsed = cairn_config::agent_markdown::parse_agent_markdown(
            payload["new_string"].as_str().unwrap(),
        )
        .unwrap();
        assert_eq!(parsed.name, "Renamed");
        assert_eq!(parsed.description, "Existing");
        assert_eq!(parsed.prompt, "New prompt");
        assert!(parsed.read_only);
        assert_eq!(parsed.bundles, vec!["core"]);
        assert_eq!(files[".cairn/agents/custom.md"], source);
    }
}

#[cfg(test)]
mod legacy_tests {
    use super::*;
    #[test]
    fn legacy_skill_patch_plans_reviewed_layout_migration() {
        let files = BTreeMap::from([(
            ".cairn/skills/example.md".into(),
            "---\nname: example\ndescription: old\n---\nOld prompt".into(),
        )]);
        let changes = plan(
            LibraryKind::Skill,
            ChangeMode::Patch,
            Some("example"),
            &json!({"prompt":"New prompt"}),
            &files,
            &Origin::Workspace,
            None,
        )
        .unwrap();
        assert_eq!(changes[0].target, "file:.cairn/skills/example/SKILL.md");
        assert_eq!(changes[0].mode, ChangeMode::Create);
        assert_eq!(changes[1].target, "file:.cairn/skills/example.md");
        assert_eq!(changes[1].mode, ChangeMode::Delete);
        assert_eq!(files.len(), 1);
    }
}
