use super::super::mutate::guard_destructive_change;
use super::*;
use std::path::Path;

#[test]
fn a_settings_rebase_keeps_both_edits_and_names_a_key_both_changed() {
    let path = Path::new("config.yaml");
    let base = b"# kept\nsetupCommands: [a]\nmcpServers:\n  one: {command: one}\n";
    let ours =
        b"# kept\nsetupCommands: [a]\nmcpServers:\n  one: {command: one}\n  two: {command: two}\n";
    let head = b"# kept\nsetupCommands: [b]\nmcpServers:\n  one: {command: one}\n  three: {command: three}\n";
    let merged = rebase_project_settings(path, Some(base), ours, Some(head))
        .unwrap()
        .unwrap();
    let merged = String::from_utf8(merged).unwrap();
    assert!(merged.starts_with("# kept\n"), "{merged}");
    let (settings, _) = parse_project_settings(&merged).unwrap();
    assert_eq!(settings.setup_commands.unwrap(), ["b"]);
    let mut servers: Vec<_> = settings.mcp_servers.unwrap().into_keys().collect();
    servers.sort();
    assert_eq!(servers, ["one", "three", "two"]);
    assert!(rebase_project_settings(path, Some(base), ours, Some(ours))
        .unwrap()
        .is_none());
    let conflicting = b"# kept\nsetupCommands: [c]\nmcpServers:\n  one: {command: changed}\n";
    match rebase_project_settings(path, Some(base), conflicting, Some(head)) {
        Err(SettingsRebaseError::Conflict(keys)) => assert_eq!(keys, ["setupCommands"]),
        other => panic!("expected a conflict, got {other:?}"),
    }
    let both = b"setupCommands: [a]\nmcpServers:\n  one: {command: mine}\n";
    let theirs = b"setupCommands: [a]\nmcpServers:\n  one: {command: theirs}\n";
    match rebase_project_settings(path, Some(base), both, Some(theirs)) {
        Err(SettingsRebaseError::Conflict(keys)) => {
            assert_eq!(keys, ["mcpServers.one.command"])
        }
        other => panic!("expected a conflict, got {other:?}"),
    }
}

#[test]
fn workspace_settings_prepare_exact_snapshot_without_touching_files() {
    struct Snapshot;
    impl crate::project_source::WorkspaceSnapshotAccess for Snapshot {
        fn project_id(&self) -> &str {
            "stable"
        }
        fn sha(&self) -> &str {
            "sealed"
        }
        fn definitions_root(&self) -> &Path {
            Path::new("/must-not-read")
        }
        fn file(&self, path: &str) -> Result<Option<Vec<u8>>, String> {
            assert_eq!(path, "config.yaml");
            Ok(Some(
                b"# retained\nsetupCommands: [store]\nactiveBackend: claude\n".to_vec(),
            ))
        }
    }
    let source = ProjectConfigSource::Workspace {
        snapshot: &Snapshot,
    };
    assert!(validate_workspace_settings_field(
        "materialization",
        &serde_json::json!({"poplate": {}})
    )
    .is_err());
    assert!(validate_workspace_settings_field(
        "checks",
        &serde_json::json!({"unit":{"command":"true", "typo":true}})
    )
    .is_err());
    assert!(validate_workspace_settings_field(
        "checks",
        &serde_json::json!({"unit":{"command":"true", "policy":"gate", "when":"review"}})
    )
    .is_ok());
    assert_eq!(load_setup_commands(&source).unwrap(), vec!["store"]);
    let prepared = prepare_project_settings_document(&source, |root| {
        root.remove(serde_yaml::Value::String("activeBackend".into()));
        root.insert(
            serde_yaml::Value::String("scratch".into()),
            serde_yaml::from_str("ceilingMiB: 7").unwrap(),
        );
        Ok(42)
    })
    .unwrap();
    assert_eq!(prepared.output, 42);
    let bytes = prepared.bytes.unwrap();
    let content = std::str::from_utf8(&bytes).unwrap();
    assert!(content.contains("# retained"));
    let settings = parse_project_settings(content).unwrap().0;
    assert!(settings.active_backend.is_none());
    assert_eq!(settings.scratch.unwrap().ceiling_mib, Some(7));
    assert!(prepare_project_settings_document(&source, |_| Ok(()))
        .unwrap()
        .bytes
        .is_none());
    assert!(prepare_project_settings_document(&source, |root| {
        root.insert(
            serde_yaml::Value::String("scratch".into()),
            serde_yaml::from_str("typo: 7").unwrap(),
        );
        Ok(())
    })
    .is_err());
    assert!(mutate_project_settings(&source, |_| Ok(())).is_err());
}

#[test]
fn saving_onto_generated_template_preserves_comments_and_appends_keys() {
    let temp = TempDir::new().unwrap();
    create_default_project_config(temp.path()).unwrap();
    let config_path = crate::project_source::live_config_path(temp.path());
    let template = std::fs::read_to_string(&config_path).unwrap();

    let settings = ProjectSettingsFile {
        default_branch: Some("develop".to_string()),
        setup_commands: Some(vec!["bun install".to_string()]),
        ..Default::default()
    };
    save_project_settings(
        &ProjectConfigSource::InTree {
            checkout: temp.path(),
        },
        &settings,
    )
    .unwrap();

    let written = std::fs::read_to_string(&config_path).unwrap();
    assert!(
        written.starts_with(&template),
        "comment template must survive"
    );
    let (reloaded, _) = load_project_settings_strict(&ProjectConfigSource::InTree {
        checkout: temp.path(),
    })
    .unwrap();
    assert_eq!(reloaded.default_branch.as_deref(), Some("develop"));
    assert_eq!(
        reloaded.setup_commands,
        Some(vec!["bun install".to_string()])
    );
}

#[test]
fn a_legacy_rewrite_keeps_batched_merge() {
    let temp = TempDir::new().unwrap();
    let source = ProjectConfigSource::InTree {
        checkout: temp.path(),
    };
    let path = source_config_path(&source);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(
        &path,
        "ciCommands: [old]\nbatchedMerge:\n  enabled: true\n  maxLines: 400\n",
    )
    .unwrap();
    mutate_project_settings(&source, |_| Ok(())).unwrap();

    assert!(!std::fs::read_to_string(&path)
        .unwrap()
        .contains("ciCommands"));
    assert_eq!(
        load_project_settings_strict(&source)
            .unwrap()
            .0
            .batched_merge,
        Some(BatchedMergeSettings {
            enabled: true,
            max_lines: 400,
            ..Default::default()
        })
    );
}

#[test]
fn transactional_mutation_refuses_malformed_and_preserves_unknown_content() {
    let temp = TempDir::new().unwrap();
    let path = crate::project_source::live_config_path(temp.path());
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, "checks: [").unwrap();
    let error = mutate_project_settings(
        &ProjectConfigSource::InTree {
            checkout: temp.path(),
        },
        |settings| {
            settings.default_branch = Some("next".into());
            Ok(())
        },
    )
    .unwrap_err();
    assert!(matches!(error, ProjectConfigError::Parse { .. }));
    assert_eq!(std::fs::read_to_string(&path).unwrap(), "checks: [");

    let original = "# keep me\nfutureKey:\n  nested: true\ndefaultBranch: main\n";
    std::fs::write(&path, original).unwrap();
    mutate_project_settings(
        &ProjectConfigSource::InTree {
            checkout: temp.path(),
        },
        |settings| {
            settings.default_branch = Some("next".into());
            Ok(())
        },
    )
    .unwrap();
    let rendered = std::fs::read_to_string(&path).unwrap();
    assert!(rendered.contains("# keep me"));
    assert!(rendered.contains("futureKey:\n  nested: true"));
    assert!(rendered.contains("defaultBranch: next"));
}

#[test]
fn transactional_mutation_creates_noops_and_guards_large_deletions() {
    let temp = TempDir::new().unwrap();
    let path = crate::project_source::live_config_path(temp.path());
    mutate_project_settings(
        &ProjectConfigSource::InTree {
            checkout: temp.path(),
        },
        |settings| {
            settings.default_branch = Some("main".into());
            Ok(())
        },
    )
    .unwrap();
    let created = std::fs::read(&path).unwrap();
    mutate_project_settings(
        &ProjectConfigSource::InTree {
            checkout: temp.path(),
        },
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), created);

    let before = (0..30)
        .map(|index| format!("unknown{index}: {}\n", "x".repeat(40)))
        .collect::<String>()
        + "defaultBranch: main\n";
    std::fs::write(&path, &before).unwrap();
    let error =
        guard_destructive_change(&path, before.as_bytes(), b"defaultBranch: main\n").unwrap_err();
    assert!(matches!(
        error,
        ProjectConfigError::DestructiveChange {
            before_lines: 31,
            after_lines: 1,
            ..
        }
    ));
}

#[test]
fn a_settings_save_keeps_a_check_this_build_cannot_read() {
    let temp = TempDir::new().unwrap();
    let path = crate::project_source::live_config_path(temp.path());
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(
        &path,
        "checks:\n  # from a newer Cairn\n  future:\n    command: cargo check\n    when: nightly\n  frontend:\n    command: vitest run\n",
    )
    .unwrap();

    let (loaded, _) = load_project_settings_strict(&ProjectConfigSource::InTree {
        checkout: temp.path(),
    })
    .unwrap();
    assert!(loaded.unsupported_checks.contains_key("future"));
    mutate_project_settings(
        &ProjectConfigSource::InTree {
            checkout: temp.path(),
        },
        |settings| {
            let mut checks = settings.checks.clone().unwrap();
            checks.get_mut("frontend").unwrap().policy = CheckPolicy::Gate;
            settings.checks = Some(checks);
            Ok(())
        },
    )
    .unwrap();

    let rendered = std::fs::read_to_string(&path).unwrap();
    assert!(rendered.contains("when: nightly"), "{rendered}");
    assert!(rendered.contains("# from a newer Cairn"), "{rendered}");
    let (reloaded, _) = load_project_settings_strict(&ProjectConfigSource::InTree {
        checkout: temp.path(),
    })
    .unwrap();
    assert_eq!(reloaded.unsupported_checks["future"].value, "nightly");
    assert_eq!(
        reloaded.checks.unwrap()["frontend"].policy,
        CheckPolicy::Gate
    );
}

#[test]
fn test_legacy_copy_files_triggers_migration() {
    let temp = TempDir::new().unwrap();
    let project_path = temp.path();

    let legacy_content = r#"setupCommands:
  - npm install
copyFiles:
  - .env
  - config/secrets.yaml
"#;
    let config_path = crate::project_source::live_config_path(project_path);
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    std::fs::write(&config_path, legacy_content).unwrap();

    let loaded = mutate_project_settings(
        &ProjectConfigSource::InTree {
            checkout: project_path,
        },
        |settings| Ok(settings.clone()),
    )
    .unwrap();
    assert_eq!(loaded.setup_commands, Some(vec!["npm install".to_string()]));

    let migrated_content = std::fs::read_to_string(&config_path).unwrap();
    assert!(!migrated_content.contains("copyFiles"));
}

#[test]
fn test_file_save_and_load() {
    let temp = TempDir::new().unwrap();
    let project_path = temp.path();

    let settings = ProjectSettingsFile {
        setup_commands: Some(vec!["cargo build".to_string()]),
        default_branch: Some("main".to_string()),
        ..Default::default()
    };

    save_project_settings(
        &ProjectConfigSource::InTree {
            checkout: project_path,
        },
        &settings,
    )
    .unwrap();

    let loaded = load_project_settings_read_only(&ProjectConfigSource::InTree {
        checkout: project_path,
    });
    assert_eq!(loaded.setup_commands, settings.setup_commands);
    assert_eq!(loaded.default_branch, settings.default_branch);
}

fn git_init(path: &Path) {
    assert!(crate::env::git()
        .args(["init", "-b", "main", "-q"])
        .current_dir(path)
        .status()
        .unwrap()
        .success());
}

fn git_bare(path: &Path) {
    assert!(crate::env::git()
        .args(["init", "-b", "main", "--bare", "-q"])
        .current_dir(path)
        .status()
        .unwrap()
        .success());
}

fn git_set_origin(repo: &Path, origin: &Path) {
    assert!(crate::env::git()
        .args(["remote", "add", "origin"])
        .arg(origin)
        .current_dir(repo)
        .status()
        .unwrap()
        .success());
}

fn git_commit_count(path: &Path) -> usize {
    let out = crate::env::git()
        .args(["rev-list", "--count", "HEAD"])
        .current_dir(path)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse()
        .unwrap_or(0)
}

fn origin_has_branch(origin: &Path, branch: &str) -> bool {
    crate::env::git()
        .args(["rev-parse", "--verify", "--quiet"])
        .arg(format!("refs/heads/{branch}"))
        .current_dir(origin)
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

#[test]
fn save_project_settings_refuses_versioned_project_without_commit_or_push() {
    let temp = TempDir::new().unwrap();
    let origin = temp.path().join("origin.git");
    std::fs::create_dir_all(&origin).unwrap();
    git_bare(&origin);
    let proj = temp.path().join("proj");
    std::fs::create_dir_all(&proj).unwrap();
    git_init(&proj);
    git_set_origin(&proj, &origin);
    std::fs::write(proj.join("unrelated.txt"), "dirty").unwrap();

    let settings = ProjectSettingsFile {
        setup_commands: Some(vec!["npm install".to_string()]),
        ..Default::default()
    };
    let before = git_status(&proj);
    let error = save_project_settings(&ProjectConfigSource::InTree { checkout: &proj }, &settings)
        .unwrap_err();
    assert!(error.contains("reviewed branch"), "{error}");
    assert_eq!(git_commit_count(&proj), 0);
    assert_eq!(git_status(&proj), before);
    assert!(!crate::project_source::live_config_path(&proj).exists());
    assert!(!origin_has_branch(&origin, "main"));
}

#[test]
fn test_create_default_config_no_overwrite() {
    let temp = TempDir::new().unwrap();
    let project_path = temp.path();

    let settings = ProjectSettingsFile {
        setup_commands: Some(vec!["custom".to_string()]),
        ..Default::default()
    };
    save_project_settings(
        &ProjectConfigSource::InTree {
            checkout: project_path,
        },
        &settings,
    )
    .unwrap();

    create_default_project_config(project_path).unwrap();

    let loaded = load_project_settings_read_only(&ProjectConfigSource::InTree {
        checkout: project_path,
    });
    assert_eq!(loaded.setup_commands, Some(vec!["custom".to_string()]));
}

fn init_git_repo(path: &Path) {
    assert!(crate::env::git()
        .args(["init", "-b", "main", "-q"])
        .current_dir(path)
        .status()
        .unwrap()
        .success());
}

fn commit_all(repo: &Path, msg: &str) {
    crate::env::git()
        .args(["add", "-A"])
        .current_dir(repo)
        .status()
        .unwrap();
    crate::env::git()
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
    let out = crate::env::git()
        .args(["status", "--porcelain"])
        .current_dir(path)
        .output()
        .unwrap();
    String::from_utf8_lossy(&out.stdout).trim().to_string()
}

#[test]
fn legacy_config_migration_refuses_versioned_project_without_rewriting() {
    let temp = TempDir::new().unwrap();
    let project_path = temp.path();
    init_git_repo(project_path);

    let config_path = crate::project_source::live_config_path(project_path);
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    std::fs::write(
        &config_path,
        "ciCommands:\n  - npm test\nsetupCommands:\n  - npm install\n",
    )
    .unwrap();
    commit_all(project_path, "seed legacy config");

    let before = std::fs::read(&config_path).unwrap();
    let error = mutate_project_settings(
        &ProjectConfigSource::InTree {
            checkout: project_path,
        },
        |settings| Ok(settings.clone()),
    )
    .unwrap_err();
    assert!(matches!(error, ProjectConfigError::Mutation { .. }));
    assert_eq!(std::fs::read(&config_path).unwrap(), before);
    assert_eq!(git_commit_count(project_path), 1);
    assert!(git_status(project_path).is_empty());
}

#[test]
fn refused_transaction_preserves_staged_config_and_worktree() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path().join("repo");
    std::fs::create_dir(&repo).unwrap();
    #[cfg(unix)]
    let repo = {
        let alias = temp.path().join("alias");
        std::os::unix::fs::symlink(&repo, &alias).unwrap();
        alias
    };
    let project_path = repo.as_path();
    init_git_repo(project_path);
    let config_path = crate::project_source::live_config_path(project_path);
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    std::fs::write(&config_path, "defaultBranch: main\n").unwrap();
    commit_all(project_path, "seed config");

    std::fs::write(&config_path, "defaultBranch: staged\n").unwrap();
    assert!(crate::env::git()
        .args(["add", "--", ".cairn/config.yaml"])
        .current_dir(project_path)
        .status()
        .unwrap()
        .success());
    std::fs::write(&config_path, "defaultBranch: worktree\n").unwrap();

    let before = git_status(project_path);
    let error = mutate_project_settings(
        &ProjectConfigSource::InTree {
            checkout: project_path,
        },
        |settings| {
            settings.default_branch = Some("app".to_string());
            Ok(())
        },
    )
    .unwrap_err();
    assert!(matches!(error, ProjectConfigError::Mutation { .. }));
    assert_eq!(git_commit_count(project_path), 1);
    assert_eq!(git_status(project_path), before);

    let staged = crate::env::git()
        .args(["show", ":.cairn/config.yaml"])
        .current_dir(project_path)
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&staged.stdout),
        "defaultBranch: staged\n"
    );
    let committed = crate::env::git()
        .args(["show", "HEAD:.cairn/config.yaml"])
        .current_dir(project_path)
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8_lossy(&committed.stdout),
        "defaultBranch: main\n"
    );
    assert_eq!(
        std::fs::read_to_string(config_path).unwrap(),
        "defaultBranch: worktree\n"
    );
}
