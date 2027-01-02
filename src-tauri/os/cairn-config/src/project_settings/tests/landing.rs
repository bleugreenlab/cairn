use super::*;

#[test]
fn the_repository_config_regenerates_the_workspace_hack_before_the_notices() {
    // WHY: notices resolve the regenerated hack manifest with locked Cargo metadata.
    let Some(repository) = live_repo_config() else {
        return;
    };
    let (settings, _) = parse_project_settings(&repository).unwrap();
    let rules = landing_from(&settings).regenerate;
    let position = |path: &str| {
        rules
            .iter()
            .position(|rule| rule.paths.iter().any(|glob| glob == path))
            .unwrap_or_else(|| panic!("landing.regenerate declares {path}"))
    };
    let hack = position("src-tauri/os/cairn-workspace-hack/Cargo.toml");
    assert!(hack < position("web/src/pages/docs/third-party-inventory.json"));
    assert!(
        rules
            .iter()
            .all(|rule| rule.paths.iter().all(|glob| !glob.ends_with("Cargo.lock"))),
        "a lockfile is an input main moves, never a regenerable output"
    );
}

#[test]
fn a_regenerate_rule_parses_whole_or_fails_the_file() {
    let declared = r#"
landing:
  regenerate:
  - paths:
    - packages/ui/src/uri-wasm/**
    regenerate: bun run build:uri-wasm
    check: bun run build:uri-wasm --check
    executor:
      requiredToolchains: [bun, rust]
    timeout: 900
    lane: uri-wasm
"#;
    let (settings, _) = parse_project_settings(declared).unwrap();
    let landing = landing_from(&settings);
    assert_eq!(
        landing.regenerate,
        vec![LandingRegenerateRule {
            paths: vec!["packages/ui/src/uri-wasm/**".into()],
            regenerate: "bun run build:uri-wasm".into(),
            check: "bun run build:uri-wasm --check".into(),
            executor: Some(cairn_common::executor_protocol::ExecutorSelector {
                required_toolchains: vec!["bun".into(), "rust".into()],
                ..Default::default()
            }),
            timeout: Some(900),
            lane: Some("uri-wasm".into()),
        }]
    );

    let blank_check =
        "landing:\n  regenerate:\n  - paths: [gen/**]\n    regenerate: make gen\n    check: ' '\n";
    parse_project_settings(blank_check).expect_err("a blank `check` is refused");

    let no_paths =
        "landing:\n  regenerate:\n  - paths: []\n    regenerate: make gen\n    check: make check\n";
    parse_project_settings(no_paths).expect_err("a rule covers something");
}

#[test]
fn a_regenerate_rule_placed_outside_its_lanes_platforms_is_refused() {
    let config = |os: &str| {
        format!(
            r#"
checks:
  workspace-hack:
    command: bun run check:workspace-hack
    verdictPlatforms: [linux, macos]
landing:
  regenerate:
  - paths: [src-tauri/os/cairn-workspace-hack/Cargo.toml]
    regenerate: bun run workspace-hack:generate
    check: bun run check:workspace-hack
    executor:
      os: {os}
    lane: workspace-hack
"#
        )
    };
    let refused = parse_project_settings(&config("windows")).unwrap_err();
    assert!(
        refused.contains("landing.regenerate[0]")
            && refused.contains("`executor.os: windows`")
            && refused.contains("`workspace-hack`"),
        "{refused}"
    );
    parse_project_settings(&config("Linux")).expect("a platform the lane counts is accepted");

    let qualified =
        |selector: &str| config(selector).replace("[linux, macos]", "[linux/x86_64, macos]");
    let refused = parse_project_settings(&qualified("linux\n      arch: aarch64")).unwrap_err();
    assert!(
        refused.contains("`executor.os: linux/aarch64`") && refused.contains("linux/x86_64"),
        "{refused}"
    );
    parse_project_settings(&qualified("linux\n      arch: x86_64")).unwrap();
    parse_project_settings(&qualified("linux")).unwrap();
}
