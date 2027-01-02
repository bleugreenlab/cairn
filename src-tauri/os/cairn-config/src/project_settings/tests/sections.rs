use super::*;

#[test]
fn instinct_shadow_is_opt_in_and_removed_without_trust() {
    let parse = |yaml| super::parse_project_settings(yaml).unwrap().0;
    assert!(parse("{}").instinct_shadow.is_none());
    let enabled = parse("instinctShadow: {}");
    assert_eq!(
        enabled.instinct_shadow.unwrap().model.id(),
        "bglab/instinct-c1-oQ4e"
    );
    assert!(enabled.without_commands().instinct_shadow.is_none());
    assert_eq!(
        parse("instinctShadow: { model: bglab/instinct-c1-oQ2.5e }")
            .instinct_shadow
            .unwrap()
            .model
            .id(),
        "bglab/instinct-c1-oQ2.5e"
    );
    assert!(super::parse_project_settings("instinctShadow: { model: other }").is_err());
}

#[test]
fn scratch_ceiling_parses_strictly_and_defaults_to_512_mib() {
    let parsed: ProjectSettingsFile =
        serde_yaml::from_str("scratch:\n  ceilingMiB: 2048\n").unwrap();
    assert_eq!(
        ScratchSettings::ceiling_bytes(parsed.scratch.as_ref()),
        2048 * 1024 * 1024
    );
}

#[test]
fn publish_parses_strictly() {
    let (parsed, _) = parse_project_settings(
        "publish:\n  liveTargets: [x86_64-unknown-linux-gnu, aarch64-unknown-linux-gnu]\n",
    )
    .unwrap();
    assert_eq!(
        parsed.publish.unwrap().live_targets,
        ["x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"]
    );
}

#[test]
fn batched_merge_defaults_bounds_and_unknown_keys() {
    let parse = |yaml: &str| parse_project_settings(yaml).map(|(file, _)| file.batched_merge);
    assert_eq!(parse("setupCommands: []\n").unwrap(), None);
    let defaults = BatchedMergeSettings {
        enabled: false,
        min: 2,
        max_lines: 1000,
        every_minutes: 15,
    };
    assert_eq!(parse("batchedMerge: {}\n").unwrap(), Some(defaults));
    assert_eq!(
        parse("batchedMerge:\n  enabled: true\n  everyMinutes: 1\n").unwrap(),
        Some(BatchedMergeSettings {
            enabled: true,
            every_minutes: 1,
            ..defaults
        })
    );
    assert_eq!(
        defaults.lone_pr_flush_after(),
        std::time::Duration::from_secs(30 * 60)
    );

    for (field, value) in [
        ("enabled", serde_json::json!("yes")),
        ("min", serde_json::json!(0)),
        ("maxLines", serde_json::json!(-1)),
        ("everyMinutes", serde_json::json!(1.5)),
        ("everyMinutes", serde_json::json!("15m")),
        ("maxLines", serde_json::json!(4_294_967_296_u64)),
        ("every", serde_json::json!(15)),
    ] {
        let block = serde_json::json!({ field: value });
        let yaml = serde_yaml::to_string(&serde_json::json!({ "batchedMerge": block })).unwrap();
        for error in [
            parse(&yaml).unwrap_err(),
            validate_workspace_settings_field("batchedMerge", &block).unwrap_err(),
            serde_json::from_value::<BatchedMergeSettings>(block)
                .unwrap_err()
                .to_string(),
        ] {
            assert!(error.contains(field), "{field}: {error}");
        }
    }
}

#[test]
fn pin_bumps_parse_round_trip_and_refuse_unknown_keys() {
    let yaml = r#"
pinBumps:
  codex:
    pin: tools/codex-pin.json
    frozen: [integration]
    checks: [codex-pin, codex-contract]
    platforms: [linux, macos]
"#;
    let (settings, legacy) = parse_project_settings(yaml).unwrap();
    assert!(!legacy);
    let bumps = settings.pin_bumps.as_ref().unwrap();
    assert_eq!(
        bumps.get("codex"),
        Some(&PinBumpSpec {
            pin: "tools/codex-pin.json".to_string(),
            frozen: vec!["integration".to_string()],
            checks: vec!["codex-pin".to_string(), "codex-contract".to_string()],
            platforms: vec!["linux".to_string(), "macos".to_string()],
        })
    );
    let serialized = serde_yaml::to_string(&settings).unwrap();
    let (reparsed, _) = parse_project_settings(&serialized).unwrap();
    assert_eq!(reparsed.pin_bumps, settings.pin_bumps);
}

#[test]
fn retired_symlink_populate_strategy_is_rejected_with_its_replacement_named() {
    let empty = "materialization:\n  populate:\n    copy: [\".env\"]\n    symlink: []\n";
    let (settings, _) = parse_project_settings(empty).unwrap();
    assert_eq!(settings.populate_config().copy, vec![".env"]);
}

#[test]
fn test_populate_config_save_and_load_roundtrip() {
    let temp = TempDir::new().unwrap();
    let project_path = temp.path();

    let settings = ProjectSettingsFile {
        materialization: Some(MaterializationSettings {
            seed_ignored: None,
            populate: PopulateConfig {
                copy: vec![".env".to_string(), ".env.*".to_string()],
            },
        }),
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
    let config = loaded.populate_config();
    assert_eq!(config.copy, vec![".env", ".env.*"]);
}

#[test]
fn test_legacy_seed_populate_config_is_ignored() {
    let raw = r#"
materialization:
  populate:
    copy:
      - ".env"
    seed:
      - from: "~/.warm/target"
        to: "src-tauri/target"
        exclude: ["*/incremental"]
"#;

    let settings: ProjectSettingsFile = serde_yaml::from_str(raw).unwrap();
    let config = settings.populate_config();
    assert_eq!(config.copy, vec![".env"]);
}

#[test]
fn test_reference_serde_git() {
    let yaml = r#"
references:
  - name: openpnp
    git: https://github.com/openpnp/openpnp.git
    description: OpenPnP source code
    branch: develop
  - name: local-specs
    path: ~/Documents/specs
    description: Hardware specifications
"#;
    let settings: ProjectSettingsFile = serde_yaml::from_str(yaml).unwrap();
    let references = settings.references.unwrap();
    assert_eq!(references.len(), 2);

    assert_eq!(references[0].name, "openpnp");
    assert_eq!(
        references[0].git.as_deref(),
        Some("https://github.com/openpnp/openpnp.git")
    );
    assert!(references[0].path.is_none());
    assert_eq!(references[0].branch.as_deref(), Some("develop"));

    assert_eq!(references[1].name, "local-specs");
    assert!(references[1].git.is_none());
    assert_eq!(references[1].path.as_deref(), Some("~/Documents/specs"));
    assert!(references[1].branch.is_none());
}
