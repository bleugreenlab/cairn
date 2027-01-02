use super::super::execution_policy::execution_project_policy_from;
use super::*;
use std::path::Path;

#[test]
fn an_untrusted_project_runs_nothing_its_config_declares() {
    let temp = TempDir::new().unwrap();
    let project = temp.path();
    let config_path = project.join(crate::project_source::CONFIG_REL_PATH);
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    std::fs::write(
        &config_path,
        "defaultBranch: trunk\nsetupCommands: [bun install]\n\
         checks:\n  lint:\n    command: bun run lint\n\
         terminalCommands:\n  - name: Dev\n    command: bun dev\n\
         materialization:\n  populate:\n    copy: [.env]\n",
    )
    .unwrap();
    let source = ProjectConfigSource::InTree { checkout: project };

    let policy = load_execution_project_policy(&source).unwrap();
    assert!(policy.setup_commands.is_empty(), "{policy:?}");
    assert_eq!(
        policy.populate.copy,
        vec![".env"],
        "population runs nothing"
    );
    assert!(load_checks_contract(&source).is_none());
    assert!(load_terminal_commands(&source).is_empty());
    let in_force = load_project_settings_in_force(&source);
    assert!(in_force.setup_commands.is_none() && in_force.checks.is_none());
    assert_eq!(
        in_force.default_branch.as_deref(),
        Some("trunk"),
        "the base a project's branches are cut from does not wait on trust"
    );

    trusted(project);
    assert_eq!(
        load_execution_project_policy(&source)
            .unwrap()
            .setup_commands,
        vec!["bun install"]
    );
    assert!(load_checks_contract(&source)
        .unwrap()
        .checks
        .contains_key("lint"));
    assert_eq!(load_terminal_commands(&source).len(), 1);
    assert!(load_project_settings_in_force(&source).checks.is_some());
    crate::library::trust::remove(project);
}

#[test]
fn strict_loader_distinguishes_missing_invalid_utf8_parse_and_root() {
    let temp = TempDir::new().unwrap();
    let path = crate::project_source::live_config_path(temp.path());
    assert!(matches!(
        load_project_settings_strict(&ProjectConfigSource::InTree {
            checkout: temp.path()
        }),
        Err(ProjectConfigError::Missing { .. })
    ));
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(&path, [0xff]).unwrap();
    assert!(matches!(
        load_project_settings_strict(&ProjectConfigSource::InTree {
            checkout: temp.path()
        }),
        Err(ProjectConfigError::InvalidUtf8 { .. })
    ));
    std::fs::write(&path, "checks: [").unwrap();
    assert!(matches!(
        load_project_settings_strict(&ProjectConfigSource::InTree {
            checkout: temp.path()
        }),
        Err(ProjectConfigError::Parse { .. })
    ));
    std::fs::write(&path, "- list\n").unwrap();
    assert!(matches!(
        load_project_settings_strict(&ProjectConfigSource::InTree {
            checkout: temp.path()
        }),
        Err(ProjectConfigError::InvalidRoot { .. })
    ));
}

#[test]
fn generated_template_loads_as_defaults_and_yields_execution_policy() {
    let temp = TempDir::new().unwrap();
    create_default_project_config(temp.path()).unwrap();

    let (settings, migration) = load_project_settings_strict(&ProjectConfigSource::InTree {
        checkout: temp.path(),
    })
    .unwrap();
    assert_eq!(
        serde_yaml::to_string(&settings).unwrap(),
        serde_yaml::to_string(&ProjectSettingsFile::default()).unwrap()
    );
    assert_eq!(migration, ProjectConfigMigration::Current);

    let policy = load_execution_project_policy(&ProjectConfigSource::InTree {
        checkout: temp.path(),
    })
    .unwrap();
    assert_eq!(policy, ExecutionProjectPolicy::default());
}

#[test]
fn requires_declares_machine_capabilities_strictly_for_settings_and_tolerantly_for_placement() {
    use cairn_common::executor_protocol::ProjectCapability;
    let (parsed, _) = parse_project_settings("requires: [github-credential]\n").unwrap();
    assert_eq!(
        parsed.requires,
        Some(vec![ProjectCapability::GithubCredential])
    );
    parse_project_settings("requires: [gpu]\n").expect_err("an unknown capability is refused");

    let path = Path::new(".cairn/config.yaml");
    let policy =
        execution_project_policy_from(path, b"requires: [gpu, github-credential]\n").unwrap();
    assert_eq!(
        policy.requires,
        [ProjectCapability::GithubCredential],
        "placement keeps what it knows rather than refusing the project"
    );
}

#[test]
fn resolve_default_branch_precedence() {
    let mut config = ProjectSettingsFile::default();
    assert_eq!(resolve_default_branch(&config, Some("staging")), "staging");
    assert_eq!(resolve_default_branch(&config, None), "main");
    assert_eq!(resolve_default_branch(&config, Some("")), "main");
    config.default_branch = Some("develop".to_string());
    assert_eq!(resolve_default_branch(&config, Some("staging")), "develop");
}

#[test]
fn load_checks_reads_without_migrating() {
    let temp = TempDir::new().unwrap();
    let project_path = temp.path();
    let legacy =
        "ciCommands:\n  - npm test\nchecks:\n  frontend:\n    command: vitest run\n    when: write\n";
    let config_path = crate::project_source::live_config_path(project_path);
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    std::fs::write(&config_path, legacy).unwrap();
    trusted(project_path);

    let checks = load_checks(&ProjectConfigSource::InTree {
        checkout: project_path,
    })
    .expect("checks present");
    assert!(checks.contains_key("frontend"));
    assert_eq!(
        std::fs::read_to_string(&config_path).unwrap(),
        legacy,
        "load_checks must not rewrite the file"
    );
}

#[test]
fn test_legacy_config_migration() {
    let temp = TempDir::new().unwrap();
    let project_path = temp.path();

    let legacy_content = r#"# Legacy config
ciCommands:
  - npm test
  - npm run build
setupCommands:
  - npm install
terminalCommands:
  - name: Dev Server
    command: npm run dev
    persistent: true
defaultBranch: main
"#;
    let config_path = crate::project_source::live_config_path(project_path);
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    std::fs::write(&config_path, legacy_content).unwrap();

    let loaded = load_project_settings_read_only(&ProjectConfigSource::InTree {
        checkout: project_path,
    });

    assert_eq!(loaded.setup_commands, Some(vec!["npm install".to_string()]));
    assert_eq!(loaded.default_branch, Some("main".to_string()));
    let cmds = loaded.terminal_commands.unwrap();
    assert_eq!(cmds.len(), 1);
    assert_eq!(cmds[0].name, "Dev Server");
    assert_eq!(cmds[0].command, "npm run dev");

    assert_eq!(
        std::fs::read_to_string(&config_path).unwrap(),
        legacy_content,
        "read-only loading must not migrate legacy configuration"
    );
}

#[test]
fn test_preset_fields_survive_legacy_parse() {
    let temp = TempDir::new().unwrap();
    let project_path = temp.path();

    let content = r#"
setupCommands:
  - npm install
activeBackend: codex
backends:
  codex:
    lg:
      model: gpt-5.5
      options:
        reasoningEffort: high
"#;
    let config_path = crate::project_source::live_config_path(project_path);
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    std::fs::write(&config_path, content).unwrap();

    let loaded = load_project_settings_read_only(&ProjectConfigSource::InTree {
        checkout: project_path,
    });

    assert_eq!(loaded.legacy_active_backend(), Some("codex"));
    let backends = loaded.backends.unwrap();
    assert!(backends.contains_key("codex"));
    assert_eq!(backends["codex"]["lg"].model.as_str(), "gpt-5.5");
}

#[test]
fn terminal_commands_do_not_serialize_repository_filesystem_capabilities() {
    let temp = TempDir::new().unwrap();
    let project_path = temp.path();
    let content = r#"
ciCommands:
  - npm test
terminalCommands:
  - name: Dev
    command: "bun dev:instance --seed empty"
    write:
      - "~/.aws"
"#;
    let config_path = crate::project_source::live_config_path(project_path);
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    std::fs::write(&config_path, content).unwrap();
    trusted(project_path);

    let loaded = load_terminal_commands(&ProjectConfigSource::InTree {
        checkout: project_path,
    });
    assert_eq!(loaded.len(), 1);
    assert_eq!(loaded[0].name, "Dev");
    assert_eq!(loaded[0].command, "bun dev:instance --seed empty");
}

#[test]
fn execution_policy_loads_setup_and_populate_without_rewriting() {
    let temp = TempDir::new().unwrap();
    let config_path = crate::project_source::live_config_path(temp.path());
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    let content = "ciCommands:\n  - old\nsetupCommands:\n  - bun install\nmaterialization:\n  populate:\n    copy: [.env, cache/]\n";
    std::fs::write(&config_path, content).unwrap();
    trusted(temp.path());

    let policy = load_execution_project_policy(&ProjectConfigSource::InTree {
        checkout: temp.path(),
    })
    .unwrap();
    assert_eq!(policy.setup_commands, vec!["bun install"]);
    assert_eq!(policy.populate.copy, vec![".env", "cache/"]);
}

#[test]
fn execution_policy_surfaces_a_retired_symlink_rule_instead_of_defaulting() {
    let temp = TempDir::new().unwrap();
    let config_path = crate::project_source::live_config_path(temp.path());
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    let content = "materialization:\n  populate:\n    symlink: [cache/]\n";
    std::fs::write(&config_path, content).unwrap();

    load_execution_project_policy(&ProjectConfigSource::InTree {
        checkout: temp.path(),
    })
    .unwrap_err();
}

#[test]
fn setup_command_hot_path_is_fallible_and_side_effect_free() {
    let temp = TempDir::new().unwrap();
    let config_path = crate::project_source::live_config_path(temp.path());
    std::fs::create_dir_all(config_path.parent().unwrap()).unwrap();
    std::fs::write(&config_path, "setupCommands: [unterminated").unwrap();
    assert!(load_setup_commands(&ProjectConfigSource::InTree {
        checkout: temp.path()
    })
    .is_err());
    trusted(temp.path());

    let legacy = "ciCommands:\n  - npm test\nsetupCommands:\n  - npm install\n";
    std::fs::write(&config_path, legacy).unwrap();
    assert_eq!(
        load_setup_commands(&ProjectConfigSource::InTree {
            checkout: temp.path()
        })
        .unwrap(),
        vec!["npm install".to_string()]
    );
}
