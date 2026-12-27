use std::path::PathBuf;

use cairn_config::library::{LibraryKind, LibraryRoots, Origin};

use crate::skills::parse_skill_markdown;

use super::skills::SkillMeta;

#[derive(Debug, Clone)]
pub struct FetchedFile {
    pub relative_path: String,
    pub content: Vec<u8>,
    pub is_binary: bool,
}

#[derive(Debug, Clone)]
pub struct FetchedSkill {
    pub source_file: String,
    pub skill_id: String,
    pub name: String,
    pub description: String,
    pub prompt: String,
    pub allowed_tools: Option<Vec<String>>,
    pub files: Vec<FetchedFile>,
    pub has_scripts: bool,
}

pub(crate) fn build_fetched_skill(
    files: Vec<FetchedFile>,
    source_file: String,
) -> Result<FetchedSkill, String> {
    let skill_md = files
        .iter()
        .find(|f| f.relative_path == "SKILL.md")
        .ok_or_else(|| "No SKILL.md found in the package".to_string())?;

    let content_str = String::from_utf8(skill_md.content.clone())
        .map_err(|_| "SKILL.md is not valid UTF-8".to_string())?;

    let parsed = parse_skill_markdown(&content_str)?;

    let has_scripts = files
        .iter()
        .any(|f| f.relative_path.starts_with("scripts/"));

    Ok(FetchedSkill {
        source_file,
        skill_id: parsed.id,
        name: parsed.name,
        description: parsed.description,
        prompt: parsed.prompt,
        allowed_tools: parsed.allowed_tools,
        files,
        has_scripts,
    })
}

pub(crate) fn install_fetched_skill(
    skill: &FetchedSkill,
    roots: &LibraryRoots,
) -> Result<PathBuf, String> {
    let target = roots.project_origin().unwrap_or(Origin::Workspace);
    let skills_dir = roots
        .layer_dir(LibraryKind::Skill, &target)
        .ok_or("Missing skill install directory")?;

    crate::skills::validate_skill_name(&skill.skill_id)?;
    let mut final_id = skill.skill_id.clone();
    let mut counter = 1;
    while skills_dir.join(&final_id).join("SKILL.md").exists() {
        if roots.recorded_project.as_ref().is_some_and(|recorded| {
            recorded
                .ignored_files
                .contains(&PathBuf::from("skills").join(&final_id).join("SKILL.md"))
        }) {
            return Err(format!(
                "Not installed: the project already has a Git-ignored local skill `{final_id}`. Nothing was changed."
            ));
        }
        final_id = format!("{}-{}", skill.skill_id, counter);
        counter += 1;
    }

    for file in &skill.files {
        super::skill_archive::validate_portable_relative_path(&file.relative_path)?;
    }

    crate::skills::validate_skill_name(&final_id)?;
    let markdown = skill
        .files
        .iter()
        .find(|file| file.relative_path == "SKILL.md")
        .ok_or("No SKILL.md found in the package")?;
    let source =
        std::str::from_utf8(&markdown.content).map_err(|_| "SKILL.md is not valid UTF-8")?;
    let parsed = parse_skill_markdown(source)?;
    super::skills::validate_prospective_skill(
        roots,
        &target,
        &final_id,
        parsed.parent.as_deref(),
        &parsed.bundles,
    )?;
    let renamed = if final_id == parsed.id {
        None
    } else {
        let (frontmatter, prompt) = crate::markdown_frontmatter::split_yaml_frontmatter(source)?;
        let mut fields: serde_yaml::Mapping =
            serde_yaml::from_str(frontmatter).map_err(|e| e.to_string())?;
        fields.remove(serde_yaml::Value::from("id"));
        fields.insert("name".into(), final_id.as_str().into());
        let frontmatter = serde_yaml::to_string(&fields).map_err(|e| e.to_string())?;
        let markdown = format!("---\n{frontmatter}---\n\n{prompt}\n");
        let rewritten = parse_skill_markdown(&markdown)?;
        if rewritten.id != final_id {
            return Err(format!("Renamed skill does not resolve as `{final_id}`"));
        }
        Some(markdown)
    };
    let target_dir = skills_dir.join(&final_id);
    std::fs::create_dir_all(&target_dir)
        .map_err(|e| format!("Failed to create skill directory: {}", e))?;

    for file in &skill.files {
        let dest = target_dir.join(&file.relative_path);
        if let Some(parent) = dest.parent() {
            std::fs::create_dir_all(parent)
                .map_err(|e| format!("Failed to create directory: {}", e))?;
        }
        let content = if file.relative_path == "SKILL.md" {
            renamed
                .as_deref()
                .map_or(file.content.as_slice(), str::as_bytes)
        } else {
            &file.content
        };
        std::fs::write(&dest, content)
            .map_err(|e| format!("Failed to write {}: {}", file.relative_path, e))?;
    }

    let now = chrono::Utc::now().to_rfc3339();
    let meta = SkillMeta {
        created_at: Some(now.clone()),
        updated_at: Some(now),
        source_file: Some(skill.source_file.clone()),
        ..Default::default()
    };
    let meta_json = serde_json::to_string_pretty(&meta)
        .map_err(|e| format!("Failed to serialize .meta.json: {}", e))?;
    std::fs::write(target_dir.join(".meta.json"), meta_json)
        .map_err(|e| format!("Failed to write .meta.json: {}", e))?;

    Ok(target_dir)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_skill_md(dir: &std::path::Path, markdown: &str) {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join("SKILL.md"), markdown).unwrap();
    }

    fn fetched_file(relative_path: &str, content: impl AsRef<[u8]>) -> FetchedFile {
        FetchedFile {
            relative_path: relative_path.to_string(),
            content: content.as_ref().to_vec(),
            is_binary: false,
        }
    }

    fn skill_md_content(skill_id: &str, description: &str, prompt: &str) -> Vec<u8> {
        format!("---\nname: {skill_id}\ndescription: {description}\n---\n\n{prompt}\n").into_bytes()
    }

    fn fetched_skill(skill_id: &str, description: &str, files: Vec<FetchedFile>) -> FetchedSkill {
        let has_scripts = files
            .iter()
            .any(|file| file.relative_path.starts_with("scripts/"));
        FetchedSkill {
            source_file: format!("{skill_id}.skill"),
            skill_id: skill_id.to_string(),
            name: skill_id.to_string(),
            description: description.to_string(),
            prompt: "Do stuff.".to_string(),
            allowed_tools: None,
            files,
            has_scripts,
        }
    }

    fn markdown_skill(skill_id: &str, description: &str) -> FetchedSkill {
        fetched_skill(
            skill_id,
            description,
            vec![fetched_file(
                "SKILL.md",
                skill_md_content(skill_id, description, "Do stuff."),
            )],
        )
    }

    #[test]
    fn installing_writes_every_file_and_records_the_local_source() {
        let temp = tempfile::tempdir().unwrap();
        let config_dir = temp.path();
        std::fs::create_dir_all(config_dir.join("skills")).unwrap();

        let skill = fetched_skill(
            "my-skill",
            "A test skill",
            vec![
                fetched_file(
                    "SKILL.md",
                    skill_md_content("my-skill", "A test skill", "Do stuff."),
                ),
                fetched_file("scripts/run.py", b"print('hello')"),
                fetched_file("references/guide.md", b"# Guide\nSome docs."),
                fetched_file("scripts/tools/deep/run.py", b"print('deep')"),
            ],
        );

        let result = install_fetched_skill(&skill, &LibraryRoots::workspace(config_dir)).unwrap();
        assert!(result.join("SKILL.md").exists());
        assert!(result.join("scripts/run.py").exists());
        assert!(result.join("references/guide.md").exists());
        assert!(result.join("scripts/tools/deep/run.py").exists());
        let meta: SkillMeta =
            serde_json::from_str(&std::fs::read_to_string(result.join(".meta.json")).unwrap())
                .unwrap();
        assert_eq!(meta.source_file.as_deref(), Some("my-skill.skill"));
    }

    #[test]
    fn a_taken_id_increments_until_free() {
        let temp = tempfile::tempdir().unwrap();
        let config_dir = temp.path();
        for name in ["my-skill", "my-skill-1"] {
            write_skill_md(
                &config_dir.join("skills").join(name),
                "---\nname: my-skill\ndescription: Existing\n---\n\nOld.",
            );
        }
        let result = install_fetched_skill(
            &markdown_skill("my-skill", "New"),
            &LibraryRoots::workspace(config_dir),
        )
        .unwrap();
        assert!(result.ends_with("my-skill-2"));
        assert!(config_dir.join("skills/my-skill/SKILL.md").exists());
    }

    #[test]
    fn renamed_import_exports_a_readable_archive_with_its_parent() {
        use super::super::skill_archive::{build_skill_archive, parse_skill_archive};

        let temp = tempfile::tempdir().unwrap();
        let roots = LibraryRoots::workspace(temp.path());
        let source = tempfile::tempdir().unwrap();
        write_skill_md(source.path(), "---\nname: child\ndescription: A child\nmetadata:\n  parent: guide\n---\n\nAuthored instructions.");
        let archive = build_skill_archive("child", source.path()).unwrap();
        let fetched = parse_skill_archive(&archive, "child.skill").unwrap();
        install_fetched_skill(&fetched, &roots).unwrap();
        let renamed = install_fetched_skill(&fetched, &roots).unwrap();
        let exported = build_skill_archive("child-1", &renamed).unwrap();
        let imported = parse_skill_archive(&exported, "child-1.skill").unwrap();
        assert_eq!(imported.skill_id, "child-1");
        assert_eq!(imported.prompt, "Authored instructions.");
        let skill = super::super::skills::get_skill(&roots, "child-1")
            .unwrap()
            .unwrap();
        assert_eq!(skill.parent.as_deref(), Some("guide"));
    }

    #[test]
    fn a_project_scope_installs_under_the_project() {
        let temp = tempfile::tempdir().unwrap();
        let config_dir = temp.path().join("config");
        let project_path = temp.path().join("project");
        let result = install_fetched_skill(
            &markdown_skill("test-skill", "Test"),
            &LibraryRoots::at(&config_dir, Some(&project_path)),
        )
        .unwrap();
        assert!(result.starts_with(project_path.join(".cairn/skills")));
        assert!(result.join("SKILL.md").exists());
    }

    #[test]
    fn an_ignored_project_skill_collision_is_refused_before_suffixing() {
        let temp = tempfile::tempdir().unwrap();
        let project = temp.path().join("project");
        let skill_path = project.join(".cairn/skills/test-skill");
        let original = "---\nname: test-skill\ndescription: Local\n---\n\nOriginal.";
        write_skill_md(&skill_path, original);
        let mut roots = LibraryRoots::at(temp.path().join("home"), Some(&project));
        roots.recorded_project = Some(cairn_config::library::RecordedProjectLibrary {
            lease: None,
            branch: "main".into(),
            commit: "recorded".into(),
            store: temp.path().join("store"),
            origin_authority: true,
            committed_root: temp.path().join("recorded"),
            ignored_files: [PathBuf::from("skills/test-skill/SKILL.md")].into(),
            broken: Vec::new(),
        });

        let error =
            install_fetched_skill(&markdown_skill("test-skill", "Archive"), &roots).unwrap_err();
        assert!(error.contains("Git-ignored local skill"));
        assert_eq!(
            std::fs::read_to_string(skill_path.join("SKILL.md")).unwrap(),
            original
        );
        assert!(!project.join(".cairn/skills/test-skill-1").exists());
    }

    #[test]
    fn a_package_needs_a_utf8_skill_md_and_scripts_are_detected() {
        build_fetched_skill(vec![fetched_file("README.md", b"# Hello")], "x".into()).unwrap_err();
        build_fetched_skill(
            vec![fetched_file("SKILL.md", vec![0xFF, 0xFE, 0x00, 0x01])],
            "x".into(),
        )
        .unwrap_err();

        let skill_md = b"---\nname: test\ndescription: A test\n---\n\nDo things.\n".to_vec();
        let plain =
            build_fetched_skill(vec![fetched_file("SKILL.md", skill_md.clone())], "x".into())
                .unwrap();
        assert!(!plain.has_scripts);
        let scripted = build_fetched_skill(
            vec![
                fetched_file("SKILL.md", skill_md),
                fetched_file("scripts/run.sh", b"#!/bin/bash"),
            ],
            "x".into(),
        )
        .unwrap();
        assert!(scripted.has_scripts);
    }
}
