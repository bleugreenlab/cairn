#[allow(unused_imports)]
use cairn_config::library::{LibraryRoots, Origin};
use cairn_config::skills::*;
use cairn_core::config::ConfigResult;
use cairn_core::execution::jobs::snapshots::verify_job_skill_pins;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use tempfile::tempdir;

#[test]
fn grouping_uses_only_trusted_selected_winners_across_layers() {
    use cairn_config::library::{PackLayer, ProjectLayer, ProjectTrust};

    let temp = tempfile::tempdir().unwrap();
    let workspace = temp.path().join("workspace");
    let project = temp.path().join("project");
    let pack = temp.path().join("pack");
    write_skill_md(
        &pack.join("skills/guide"),
        "---\nname: guide\ndescription: Pack parent\n---\n\nBody",
    );
    write_skill_md(
        &pack.join("skills/topic"),
        "---\nname: topic\ndescription: Pack child\nmetadata:\n  parent: guide\n---\n\nBody",
    );
    write_skill_md(
        &workspace.join("skills/topic"),
        "---\nname: topic\ndescription: Workspace child\nmetadata:\n  parent: guide\n---\n\nBody",
    );
    write_skill_md(
        &project.join("skills/topic"),
        "---\nname: topic\ndescription: Project child\nmetadata:\n  parent: guide\n---\n\nBody",
    );
    let mut roots = LibraryRoots::workspace(&workspace).with_project(ProjectLayer {
        key: "test".into(),
        path: project.clone(),
        definitions_root: project.clone(),
        trust: ProjectTrust::Untrusted,
        pinned: false,
    });
    roots.packs = vec![PackLayer {
        id: "fixture".into(),
        root: pack,
        removed: Default::default(),
    }];

    let render =
        |roots: &LibraryRoots,
         policy: &cairn_core::config::contextual_packages::ContextualPackagesConfig| {
            contextual_skill_groups(roots, policy).unwrap()
        };
    let policy = Default::default();
    let groups = render(&roots, &policy);
    assert_eq!(
        groups.children("guide").next().unwrap().description,
        "Workspace child"
    );
    roots.project.as_mut().unwrap().trust = ProjectTrust::Trusted;
    let groups = render(&roots, &policy);
    assert_eq!(
        groups.children("guide").next().unwrap().description,
        "Project child"
    );
    let excluded = serde_yaml::from_str("disabled: [{kind: skill, id: guide}]").unwrap();
    let groups = render(&roots, &excluded);
    assert_eq!(groups.top_level().next().unwrap().id, "topic");
    assert_eq!(groups.children("guide").len(), 0);

    write_skill_md(
        &project.join("skills/guide"),
        "---\nname: guide\ndescription: Shadowing parent\nmetadata:\n  parent: absent\n---\n\nBody",
    );
    let groups = render(&roots, &policy);
    assert_eq!(groups.children("guide").len(), 0);
    assert_eq!(groups.top_level().count(), 2);
    std::fs::remove_file(project.join("skills/guide/SKILL.md")).unwrap();
    roots.packs.clear();
    let groups = render(&roots, &policy);
    assert_eq!(groups.top_level().next().unwrap().id, "topic");
}

#[test]
fn saves_reject_known_nested_relationships_and_live_groups_fall_back() {
    let temp = tempfile::tempdir().unwrap();
    let roots = LibraryRoots::workspace(temp.path());
    let write = |id, parent: Option<&str>| {
        let metadata = parent.map_or(String::new(), |parent| {
            format!("metadata:\n  parent: {parent}\n")
        });
        write_skill_md(
            &temp.path().join("skills").join(id),
            &format!("---\nname: {id}\ndescription: {id} instructions\n{metadata}---\n\nBody"),
        );
    };
    write("guide", None);
    write("topic", Some("guide"));
    write("detail", None);
    let mut detail = get_skill(&roots, "detail").unwrap().unwrap();
    detail.parent = Some("topic".into());
    assert!(save_skill(&roots, &detail, None, None).is_err());
    let mut guide = get_skill(&roots, "guide").unwrap().unwrap();
    guide.parent = Some("absent".into());
    assert!(save_skill(&roots, &guide, None, None).is_err());
    let policy = cairn_core::config::contextual_packages::ContextualPackagesConfig::default();
    let groups = contextual_skill_groups(&roots, &policy).unwrap();
    assert_eq!(
        groups
            .children("guide")
            .map(|skill| skill.id.as_str())
            .collect::<Vec<_>>(),
        ["topic"]
    );

    write("guide", Some("topic"));
    write("detail", Some("topic"));
    let groups = contextual_skill_groups(&roots, &policy).unwrap();
    assert_eq!(
        groups
            .top_level()
            .map(|skill| skill.id.as_str())
            .collect::<Vec<_>>(),
        ["detail", "guide", "topic"]
    );

    write("topic", None);
    let groups = contextual_skill_groups(&roots, &policy).unwrap();
    assert_eq!(groups.children("topic").len(), 2);
}

fn write_skill_md(dir: &std::path::Path, markdown: &str) {
    std::fs::create_dir_all(dir).unwrap();
    std::fs::write(dir.join("SKILL.md"), markdown).unwrap();
}

#[test]
fn pinned_skill_lookup_prefers_exact_names_and_reads_old_mixed_case_pins() {
    assert_eq!(
        matching_pinned_skill_index(["Rust-Dev"].into_iter(), "rust-dev"),
        Some(0)
    );
    let variants = ["Rust-Dev", "rust-dev"];
    assert_eq!(
        matching_pinned_skill_index(variants.into_iter(), "rust-dev"),
        Some(1)
    );
    assert_eq!(
        matching_pinned_skill_index(variants.into_iter(), "RUST-DEV"),
        None
    );
}

#[test]
fn execution_skill_capture_excludes_children_and_checks_the_revision() {
    use cairn_domain::ExecutionSource;
    let temp = tempdir().unwrap();
    let root = temp.path();
    let dir = root.join("skills/parent");
    write_skill_md(
        &dir,
        "---\nname: Parent\ndescription: Parent skill\n---\n\nOriginal",
    );
    std::fs::create_dir_all(dir.join("scripts")).unwrap();
    std::fs::write(dir.join("scripts/example.sh"), "printf original").unwrap();
    let roots = LibraryRoots::workspace(root);
    let (pin, mut package) =
        capture_execution_skill(&roots, "parent", ExecutionSource::Explicit).unwrap();
    assert!(pin.has_scripts);
    assert_eq!(pin.source, ExecutionSource::Explicit);
    write_skill_md(
        &root.join("skills/child"),
        "---\nname: Child\ndescription: Child skill\nmetadata:\n  parent: parent\n---\n\nChild",
    );
    let (after_child, _) =
        capture_execution_skill(&roots, "parent", ExecutionSource::AutoPolicy).unwrap();
    assert_eq!(pin.revision, after_child.revision);
    std::fs::write(dir.join("scripts/example.sh"), "printf changed").unwrap();
    let (after_edit, _) =
        capture_execution_skill(&roots, "parent", ExecutionSource::Explicit).unwrap();
    assert_ne!(pin.revision, after_edit.revision);
    assert!(pinned_skill_prompt(&pin, &package)
        .unwrap()
        .contains("Original"));
    package
        .files
        .get_mut("scripts/example.sh")
        .unwrap()
        .push(b'!');
    let packages = BTreeMap::from([(pin.name.clone(), package)]);
    assert!(verify_job_skill_pins(std::iter::once(&pin), &packages).is_err());

    let project = root.join("project");
    let shadow = project.join(".cairn/skills/parent");
    write_skill_md(
        &shadow,
        "---\nname: Parent\ndescription: Project skill\n---\n\nProject body",
    );
    std::fs::create_dir_all(shadow.join("scripts")).unwrap();
    std::fs::write(shadow.join("scripts/example.sh"), "printf project").unwrap();
    use cairn_config::library::{test_support, ProjectTrust};
    let filer_roots = LibraryRoots::workspace(root).with_project(test_support::project(
        &project,
        "project",
        ProjectTrust::Untrusted,
    ));
    let isolated_roots = LibraryRoots::workspace(root.join("isolated")).with_project(
        test_support::project(&project, "project", ProjectTrust::Untrusted),
    );
    for source in [ExecutionSource::Explicit, ExecutionSource::AutoPolicy] {
        let (fallback, _) = capture_execution_skill(&filer_roots, "parent", source).unwrap();
        assert_eq!(fallback.revision, after_edit.revision);
        let error = capture_execution_skill(&isolated_roots, "parent", source).unwrap_err();
        assert!(error.to_lowercase().contains("trust"), "{error}");
    }

    let trusted_filer_roots = LibraryRoots::workspace(root).with_project(test_support::project(
        &project,
        "project",
        ProjectTrust::Trusted,
    ));
    let (shadow_pin, shadow_package) =
        capture_execution_skill(&trusted_filer_roots, "parent", ExecutionSource::Explicit).unwrap();
    assert_eq!(shadow_pin.uri, "cairn://p/project/skills/parent");
    assert_ne!(shadow_pin.revision, pin.revision);
    assert!(pinned_skill_prompt(&shadow_pin, &shadow_package)
        .unwrap()
        .contains("Project body"));
}

#[test]
fn bundled_skills_load_and_include_workflows() {
    let src_tauri = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .expect("cairn-core manifest is nested under src-tauri");
    let packs = cairn_core::config::pack::discover_available_packs(src_tauri);
    assert!(
        !packs.is_empty(),
        "the repo ships packs under src-tauri/packs"
    );
    let skill_dirs: Vec<std::path::PathBuf> = packs
        .iter()
        .flat_map(|manifest| {
            std::fs::read_dir(manifest.root.join("skills"))
                .into_iter()
                .flatten()
                .filter_map(|entry| entry.ok())
                .map(|entry| entry.path())
        })
        .collect();
    assert!(!skill_dirs.is_empty(), "shipped packs carry skills");

    for path in skill_dirs {
        if !path.join("SKILL.md").exists() {
            continue;
        }
        let id = path.file_name().unwrap().to_str().unwrap().to_string();
        match load_skill_dir(&path, Origin::Workspace) {
            ConfigResult::Ok(skill) => {
                assert!(
                    !skill.description.trim().is_empty(),
                    "bundled skill `{id}` must declare a description"
                );
            }
            ConfigResult::Err { error, .. } => {
                panic!("bundled skill `{id}` failed to load: {error}")
            }
        }
    }
}

#[test]
fn test_load_skill_dir_basic() {
    let temp = tempdir().unwrap();
    let skill_dir = temp.path().join("skills").join("testing");
    write_skill_md(&skill_dir, "---\nname: testing\ndescription: Test skill\nallowed-tools: Read Grep\nmetadata:\n  model: sonnet\n  display-name: Testing\n---\n\nRun the tests.\n");

    match load_skill_dir(&skill_dir, Origin::Workspace) {
        ConfigResult::Ok(s) => {
            assert_eq!(s.name, "Testing");
        }
        ConfigResult::Err { error, .. } => panic!("{}", error),
    }
}

#[test]
fn test_load_skill_dir_with_meta() {
    let temp = tempdir().unwrap();
    let d = temp.path().join("skills").join("testing");
    write_skill_md(&d, "---\nname: testing\ndescription: Test\n---\n\nPrompt.");
    std::fs::write(
        d.join(".meta.json"),
        r#"{"created_by":"Reviewer","source_issue":"cairn-949"}"#,
    )
    .unwrap();

    match load_skill_dir(&d, Origin::Workspace) {
        ConfigResult::Ok(s) => {
            let m = s.meta.unwrap();
            assert_eq!(m.created_by, Some("Reviewer".to_string()));
        }
        ConfigResult::Err { error, .. } => panic!("{}", error),
    }
}

#[test]
fn test_save_and_load_roundtrip() {
    let temp = tempdir().unwrap();
    let cfg = temp.path();
    std::fs::create_dir_all(cfg.join("skills")).unwrap();

    let skill = FileSkill {
        recorded_view: None,
        id: "testing".into(),
        parent: None,
        name: "Testing".into(),
        description: "A test skill".into(),
        prompt: "Do things.".into(),
        allowed_tools: Some(vec!["Read".into(), "Grep".into()]),
        bundles: vec!["coding".into()],
        origin: Origin::Workspace,
        file_path: PathBuf::new(),
        dir_path: PathBuf::new(),
        meta: None,
        has_references: false,
        has_scripts: false,
        has_assets: false,
    };

    save_skill(
        &LibraryRoots::workspace(cfg),
        &skill,
        None,
        Some(SkillMetaUpdate {
            updated_by: Some("test".into()),
            source_issue: Some("cairn-999".into()),
            ..Default::default()
        }),
    )
    .unwrap();

    let loaded = get_skill(&LibraryRoots::workspace(cfg), "testing")
        .unwrap()
        .unwrap();
    assert_eq!(loaded.id, "testing");
    assert_eq!(
        loaded.allowed_tools,
        Some(vec!["Read".into(), "Grep".into()])
    );
    assert!(loaded.meta.unwrap().source_issue == Some("cairn-999".into()));
}

#[test]
fn test_save_preserves_created_at() {
    let temp = tempdir().unwrap();
    let cfg = temp.path();
    let d = cfg.join("skills/testing");
    std::fs::create_dir_all(&d).unwrap();
    std::fs::write(
        d.join(".meta.json"),
        r#"{"created_at":"2026-01-01T00:00:00Z","created_by":"original"}"#,
    )
    .unwrap();
    write_skill_md(&d, "---\nname: testing\ndescription: Test\n---\n\nPrompt.");

    let skill = FileSkill {
        recorded_view: None,
        id: "testing".into(),
        parent: None,
        name: "Testing".into(),
        description: "Updated".into(),
        prompt: "Updated.".into(),
        allowed_tools: None,
        bundles: Vec::new(),
        origin: Origin::Workspace,
        file_path: PathBuf::new(),
        dir_path: PathBuf::new(),
        meta: None,
        has_references: false,
        has_scripts: false,
        has_assets: false,
    };
    save_skill(
        &LibraryRoots::workspace(cfg),
        &skill,
        None,
        Some(SkillMetaUpdate {
            updated_by: Some("updater".into()),
            ..Default::default()
        }),
    )
    .unwrap();

    let m: SkillMeta =
        serde_json::from_str(&std::fs::read_to_string(d.join(".meta.json")).unwrap()).unwrap();
    assert_eq!(m.created_at, Some("2026-01-01T00:00:00Z".into()));
    assert_eq!(m.created_by, Some("original".into()));
    assert_eq!(m.updated_by, Some("updater".into()));
}

#[test]
fn test_delete_skill() {
    let temp = tempdir().unwrap();
    let cfg = temp.path();
    let d = cfg.join("skills/testing");
    write_skill_md(&d, "---\nname: testing\ndescription: Test\n---\n\nPrompt.");

    assert_eq!(
        delete_skill(
            &LibraryRoots::workspace(cfg),
            "Testing",
            Some(&Origin::Workspace)
        )
        .unwrap(),
        Some(d.clone())
    );
    assert!(!d.exists());

    let skills = cfg.join("skills");
    let package = skills.join("SKILL");
    write_skill_md(&package, "no frontmatter");
    std::fs::write(package.join("notes.txt"), "asset").unwrap();
    let flat = skills.join("flat.md");
    std::fs::write(&flat, "no frontmatter").unwrap();
    for (id, removed) in [("flat", &flat), ("SKILL", &package)] {
        assert!(removed.exists());
        assert_eq!(
            delete_skill(&LibraryRoots::workspace(cfg), id, None).unwrap(),
            Some(removed.clone())
        );
        assert!(!removed.exists());
        assert!(skills.is_dir());
    }
}

#[test]
fn test_migrate_legacy_skill() {
    let temp = tempdir().unwrap();
    let sd = temp.path().join("skills");
    std::fs::create_dir_all(&sd).unwrap();
    std::fs::write(sd.join("testing.md"), "---\nname: Testing\ndescription: Test patterns\nallowedTools: Read, Grep, Glob\nmodel: sonnet\n---\n\nHow to test.\n").unwrap();

    migrate_legacy_skill(&sd, "testing").unwrap();
    assert!(!sd.join("testing.md").exists());
    let content = std::fs::read_to_string(sd.join("testing/SKILL.md")).unwrap();
    assert!(content.contains("name: testing"));
    assert!(content.contains("allowed-tools: Read Grep Glob"));
    assert!(sd.join("testing/.meta.json").exists());
}

#[test]
fn test_migrate_bad_parse_preserves_file() {
    let temp = tempdir().unwrap();
    let sd = temp.path().join("skills");
    std::fs::create_dir_all(&sd).unwrap();
    std::fs::write(sd.join("broken.md"), "not valid frontmatter").unwrap();

    assert!(migrate_legacy_skill(&sd, "broken").is_err());
    assert!(sd.join("broken.md").exists());
    assert!(!sd.join("broken").exists());
}

#[test]
fn test_list_skills_auto_migrates_legacy_and_skips_empty_dirs() {
    let temp = tempdir().unwrap();
    let sd = temp.path().join("skills");
    std::fs::create_dir_all(&sd).unwrap();

    std::fs::write(
        sd.join("legacy.md"),
        "---\nname: Legacy\ndescription: Old\n---\n\nPrompt.",
    )
    .unwrap();

    std::fs::create_dir_all(sd.join("empty-dir")).unwrap();

    let valid = sd.join("valid-skill");
    write_skill_md(
        &valid,
        "---\nname: valid-skill\ndescription: Valid\n---\n\nPrompt.",
    );

    let results = list_skills(&LibraryRoots::workspace(temp.path())).unwrap();
    assert_eq!(results.len(), 2);
    let mut ids: Vec<String> = results
        .iter()
        .filter_map(|r| match r {
            ConfigResult::Ok(s) => Some(s.id.clone()),
            _ => None,
        })
        .collect();
    ids.sort();
    assert_eq!(ids, vec!["legacy", "valid-skill"]);

    assert!(!sd.join("legacy.md").exists());
    assert!(sd.join("legacy/SKILL.md").exists());
}

#[test]
fn test_delete_skill_project_scoped_leaves_workspace() {
    let temp = tempdir().unwrap();
    let cfg = temp.path();

    let ws_dir = cfg.join("skills/my-skill");
    write_skill_md(
        &ws_dir,
        "---\nname: my-skill\ndescription: WS\n---\n\nWS prompt.",
    );

    let proj = temp.path().join("project");
    let proj_dir = proj.join(".cairn/skills/my-skill");
    write_skill_md(
        &proj_dir,
        "---\nname: my-skill\ndescription: Proj\n---\n\nProj prompt.",
    );

    delete_skill(
        &cairn_config::library::test_support::trusted_roots(cfg, &proj),
        "my-skill",
        None,
    )
    .unwrap();

    assert!(!proj_dir.exists());
    assert!(ws_dir.exists());
}

#[test]
fn test_get_skill_project_shadows_workspace() {
    let temp = tempdir().unwrap();
    let cfg = temp.path();

    let ws_dir = cfg.join("skills/my-skill");
    write_skill_md(
        &ws_dir,
        "---\nname: my-skill\ndescription: Workspace version\n---\n\nWS.",
    );

    let proj = temp.path().join("project");
    let proj_dir = proj.join(".cairn/skills/my-skill");
    write_skill_md(
        &proj_dir,
        "---\nname: my-skill\ndescription: Project version\n---\n\nProj.",
    );

    let skill = get_skill(
        &cairn_config::library::test_support::trusted_roots(cfg, &proj),
        "my-skill",
    )
    .unwrap()
    .unwrap();
    assert_eq!(skill.description, "Project version");
    assert!(skill.is_project_scoped());
}

#[test]
fn test_write_meta_sets_created_by_from_updated_by_on_new() {
    let temp = tempdir().unwrap();
    let d = temp.path().join("skill");
    std::fs::create_dir_all(&d).unwrap();

    write_meta(
        &d,
        SkillMetaUpdate {
            updated_by: Some("builder-1".into()),
            source_issue: None,
            source_run_id: None,
        },
    )
    .unwrap();

    let m: SkillMeta =
        serde_json::from_str(&std::fs::read_to_string(d.join(".meta.json")).unwrap()).unwrap();
    assert_eq!(m.created_by, Some("builder-1".into()));
    assert_eq!(m.updated_by, Some("builder-1".into()));
    assert!(m.created_at.is_some());
}

fn init_git_repo(path: &Path) {
    assert!(cairn_core::internal::env::git()
        .args(["init", "-b", "main", "-q"])
        .current_dir(path)
        .status()
        .unwrap()
        .success());
}

fn commit_all(repo: &Path, msg: &str) {
    cairn_core::internal::env::git()
        .args(["add", "-A"])
        .current_dir(repo)
        .status()
        .unwrap();
    cairn_core::internal::env::git()
        .args([
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@local.invalid",
            "commit",
            "-q",
            "-m",
            msg,
        ])
        .current_dir(repo)
        .status()
        .unwrap();
}

fn git_status(path: &Path) -> String {
    let out = cairn_core::internal::env::git()
        .args(["status", "--porcelain"])
        .current_dir(path)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

fn git_head_subject(path: &Path) -> String {
    let out = cairn_core::internal::env::git()
        .args(["log", "-1", "--pretty=%s"])
        .current_dir(path)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
fn legacy_project_skill_reads_preserve_definition_without_mutating_checkout() {
    let temp = tempdir().unwrap();
    let config_dir = temp.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let project = temp.path().join("project");
    std::fs::create_dir_all(&project).unwrap();
    init_git_repo(&project);

    let skills_dir = project.join(".cairn").join("skills");
    std::fs::create_dir_all(&skills_dir).unwrap();
    std::fs::write(
        skills_dir.join("legacy.md"),
        "---\nname: Legacy\ndescription: Old skill\n---\n\nBody.\n",
    )
    .unwrap();
    commit_all(&project, "seed legacy skill");

    let roots = LibraryRoots::workspace(&config_dir).with_project(
        cairn_config::library::test_support::project(
            &project,
            "demo",
            cairn_config::library::ProjectTrust::Trusted,
        ),
    );
    let skill = get_skill(&roots, "legacy").unwrap().unwrap();
    assert_eq!(skill.description, "Old skill");
    assert!(skill.origin.is_project());
    assert_eq!(skill.file_path, skills_dir.join("legacy.md"));
    let rows = list_skills(&roots).unwrap();
    assert!(matches!(&rows[0], ConfigResult::Ok(skill) if skill.description == "Old skill"));
    assert!(!skills_dir.join("legacy/SKILL.md").exists());
    assert!(skills_dir.join("legacy.md").exists());

    assert!(
        git_status(&project).is_empty(),
        "migration left the canonical repo dirty"
    );
    assert_eq!(git_head_subject(&project), "seed legacy skill");
}
