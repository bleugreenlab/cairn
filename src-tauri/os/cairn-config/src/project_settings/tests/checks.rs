use super::super::judgement::judge_landing_config_under;
use super::*;
use std::collections::BTreeMap;

#[test]
fn check_budgets_parse_strictly_and_ride_the_checks_contract() {
    let (parsed, _) = parse_project_settings(
        "checks:\n  lint:\n    command: 'true'\ncheckBudgets:\n  reviewWaveSeconds: 120\n",
    )
    .unwrap();
    let contract = checks_contract_from(parsed).unwrap();
    assert_eq!(contract.budgets.review_wave_ms(), Some(120_000));
}

#[test]
fn test_checks_parse_and_roundtrip() {
    let yaml = r#"
checks:
  frontend:
    command: vitest related {changedFiles}
    fullCommand: vitest run
    impact:
      - src/**
      - packages/ui/**
    policy: gate
    when: idle
    verdictEnvironment:
      - FEATURE_FLAG
      - SERVICE_TOKEN
    executor: build-slot
  typecheck:
    command: tsc --noEmit
"#;
    let settings: ProjectSettingsFile = serde_yaml::from_str(yaml).unwrap();
    let checks = settings.checks.as_ref().unwrap();
    let frontend = checks.get("frontend").unwrap();
    assert_eq!(frontend.command, "vitest related {changedFiles}");
    assert_eq!(frontend.full_command.as_deref(), Some("vitest run"));
    assert_eq!(frontend.policy, CheckPolicy::Gate);
    assert_eq!(frontend.when, CheckWhen::Review);
    assert_eq!(
        frontend.verdict_environment,
        vec!["FEATURE_FLAG".to_string(), "SERVICE_TOKEN".to_string()]
    );
    assert_eq!(
        frontend.impact.as_deref(),
        Some(&["src/**".to_string(), "packages/ui/**".to_string()][..])
    );

    let typecheck = checks.get("typecheck").unwrap();
    assert_eq!(typecheck.command, "tsc --noEmit");

    let serialized = serde_yaml::to_string(&settings).unwrap();
    let reparsed: ProjectSettingsFile = serde_yaml::from_str(&serialized).unwrap();
    assert_eq!(reparsed.checks, settings.checks);
}

#[test]
fn test_check_timeout_parses_and_round_trips() {
    let yaml = r#"
checks:
  rust-full:
    command: bun run test:rust
    when: review
    timeout: 2400
  frontend:
    command: vitest run
"#;
    let settings: ProjectSettingsFile = serde_yaml::from_str(yaml).unwrap();
    let checks = settings.checks.as_ref().unwrap();
    assert_eq!(checks.get("rust-full").unwrap().timeout, Some(2400));

    let serialized = serde_yaml::to_string(&settings).unwrap();
    let reparsed: ProjectSettingsFile = serde_yaml::from_str(&serialized).unwrap();
    assert_eq!(reparsed.checks, settings.checks);
}

#[test]
fn a_main_cadence_platform_names_only_an_os() {
    let config = |platform: &str| {
        format!(
            "checks:\n  uri-wasm:\n    command: bun test\n    verdictPlatforms: [linux/x86_64]\n    mainCadence:\n      platforms: [{platform}]\n      notify: testing\n"
        )
    };
    parse_project_settings(&config("linux")).unwrap();
    let refused = parse_project_settings(&config("linux/x86_64")).unwrap_err();
    assert!(refused.contains("write `linux` instead"), "{refused}");
}

const CONFIG_WITH_LANDING_COMPILE: &str = r#"
setupCommands:
- bun install --frozen-lockfile
defaultBranch: main
checks:
  containment-inventory:
    command: bun run containment:inventory:check
    policy: advisory
    when: write
    impact:
    - src-tauri/os/cairn-common/src/executor_protocol.rs
    - docs/security/executor-containment.md
  licenses:
    command: bun run check:licenses
    when: review
    policy: advisory
    impact:
    - src-tauri/Cargo.lock
    - src-tauri/deny.toml
  invoke-admission:
    command: 'bun run test:rust -p cairn-transport --lib routes::invoke::admission::'
    executor:
      requiredToolchains:
      - bun
      - rust
    verdictPlatforms:
    - linux
    policy: advisory
    when: write
    impact:
    - src-tauri/cairn-transport/src/routes/invoke/**
  landing-compile:
    command: cargo check --manifest-path src-tauri/Cargo.toml --workspace --exclude cairn --tests --locked
    executor:
      requiredToolchains:
      - bun
      - rust
    verdictPlatforms:
    - linux
    when: landing
    budgetSeconds: 600
    timeout: 1800
    impact:
    - src-tauri/**
    - rust-toolchain*
    - .cairn/config.yaml
    - package.json
    - scripts/**
    - fixtures/**
    - test-fixtures/**
"#;

#[test]
fn a_check_with_a_cadence_this_build_lacks_is_set_aside_alone() {
    assert_only_landing_compile_set_aside(CONFIG_WITH_LANDING_COMPILE, 3);
}

#[test]
fn the_repository_config_with_landing_compile_put_back_sets_aside_only_that_check() {
    let Some(repository) = live_repo_config() else {
        return;
    };
    let fixture: serde_yaml::Value = serde_yaml::from_str(CONFIG_WITH_LANDING_COMPILE).unwrap();
    let landing_compile = fixture["checks"]["landing-compile"].clone();

    let mut document: serde_yaml::Value = serde_yaml::from_str(&repository).unwrap();
    let checks = document
        .get_mut("checks")
        .and_then(serde_yaml::Value::as_mapping_mut)
        .expect("the repository config declares checks");
    checks.remove("landing-compile");
    let others = checks.len();
    checks.insert("landing-compile".into(), landing_compile);

    assert_only_landing_compile_set_aside(&serde_yaml::to_string(&document).unwrap(), others);
}

fn assert_only_landing_compile_set_aside(content: &str, others: usize) {
    let (settings, _) = parse_project_settings(content)
        .expect("one unknown cadence must not fail the project config");
    let unsupported = settings
        .unsupported_checks
        .get("landing-compile")
        .expect("landing-compile is listed as unsupported");
    assert_eq!(unsupported.field, "when");
    assert_eq!(unsupported.value, "landing");
    assert_eq!(settings.unsupported_checks.len(), 1);
    let checks = settings.checks.as_ref().unwrap();
    assert!(!checks.contains_key("landing-compile"));
    assert_eq!(checks.len(), others, "every other check is intact");

    let contract = checks_contract_from(settings).unwrap();
    assert_eq!(contract.checks.len(), others);
    assert!(contract.unsupported.contains_key("landing-compile"));
}

#[test]
fn a_config_reads_as_what_failing_it_would_cost_the_project() {
    let read = |content: &str| read_project_config(Some(content.as_bytes()));
    assert_eq!(
        read_project_config(None),
        ProjectConfigReading::Readable {
            unsupported: BTreeMap::new()
        }
    );
    let ProjectConfigReading::Unreadable(placement) = read("setupCommands: 7\n") else {
        panic!("a setupCommands that is not a list cannot load placement");
    };
    assert_eq!(placement.cost, UnreadableConfigCost::EveryExecution);
    let ProjectConfigReading::Unreadable(yaml) = read("checks: [unterminated") else {
        panic!("a document that is not YAML cannot load placement");
    };
    assert_eq!(yaml.cost, UnreadableConfigCost::EveryExecution);
    let ProjectConfigReading::Unreadable(settings) =
        read("checks:\n  frontend:\n    when: review\n")
    else {
        panic!("a check with no command fails the settings");
    };
    assert_eq!(settings.cost, UnreadableConfigCost::ChecksAndSettings);
}

#[test]
fn landing_judges_only_what_the_branch_changed_against_the_target() {
    let vocabulary = CheckVocabulary::this_build();
    let with_landing = CONFIG_WITH_LANDING_COMPILE;
    let base = "checks:\n  frontend:\n    command: vitest run\n";
    let broken = "checks:\n  frontend:\n    when: review\n";
    let judge = |fork: &str, target: &str, head: &str| {
        judge_landing_config_under(
            Some(fork.as_bytes()),
            Some(target.as_bytes()),
            Some(head.as_bytes()),
            &vocabulary,
        )
    };

    let LandingConfigJudgement::NeedsNewerBuild(unsupported) = judge(base, base, with_landing)
    else {
        panic!("a landed check this build cannot run must be named");
    };
    assert_eq!(unsupported.keys().collect::<Vec<_>>(), ["landing-compile"]);
    assert_eq!(unsupported["landing-compile"].value, "landing");
    assert_eq!(
        judge(base, with_landing, &format!("{with_landing}\n# edited\n")),
        LandingConfigJudgement::Unaffected
    );

    let LandingConfigJudgement::Unreadable(unreadable) = judge(base, base, broken) else {
        panic!("a landed file that stops loading must be refused");
    };
    assert_eq!(unreadable.cost, UnreadableConfigCost::ChecksAndSettings);
    let LandingConfigJudgement::Unreadable(placement) =
        judge(base, base, "setupCommands: [unterminated")
    else {
        panic!("a landed file placement cannot read must be refused");
    };
    assert_eq!(placement.cost, UnreadableConfigCost::EveryExecution);

    assert_eq!(
        judge(base, broken, broken),
        LandingConfigJudgement::Unaffected
    );
    assert_eq!(
        judge(broken, base, broken),
        LandingConfigJudgement::Unaffected
    );
    assert_eq!(
        judge_landing_config_under(
            Some(base.as_bytes()),
            Some(base.as_bytes()),
            None,
            &vocabulary
        ),
        LandingConfigJudgement::Unaffected
    );
}

#[test]
fn retired_merge_queue_keys_follow_unknown_key_policy() {
    let yaml = "mergeQueue: { anything: invalid }\nchecks:\n  old:\n    command: old\n    mergeQueue: { lane: fast }\n  current:\n    command: current\n";
    let (settings, _) = parse_project_settings(yaml).unwrap();
    assert_eq!(settings.unsupported_checks["old"].field, "mergeQueue");
    assert!(settings.checks.unwrap().contains_key("current"));
    assert!(!PROJECT_SETTINGS_KEYS.contains(&"mergeQueue"));
}

#[test]
fn cross_targets_parse_and_validate_against_verdict_platforms() {
    let digest = "a".repeat(64);
    let declared = format!(
        "checks:\n  rust-lint:\n    command: bun run check:rust\n    verdictPlatforms: [linux]\n    crossTargets:\n      - triple: x86_64-unknown-linux-gnu\n        hostOs: macos\n        sysrootDigest: {digest}\n"
    );
    let (settings, _) = parse_project_settings(&declared).expect("a Linux triple for macOS parses");
    let targets = &settings.checks.as_ref().unwrap()["rust-lint"].cross_targets;
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].triple, "x86_64-unknown-linux-gnu");
    assert_eq!(targets[0].host_os, "macos");
    assert_eq!(targets[0].sysroot_digest, digest);

    let error = |yaml: &str| parse_project_settings(yaml).expect_err("refused");
    let without_linux = declared.replace("verdictPlatforms: [linux]", "verdictPlatforms: [macos]");
    assert!(
        error(&without_linux).contains("needs linux in verdictPlatforms"),
        "{without_linux}"
    );
    let bad_triple = declared.replace("x86_64-unknown-linux-gnu", "x86_64-apple-darwin");
    assert!(error(&bad_triple).contains("is not a supported Linux triple"));
    let unsupported_arch =
        declared.replace("x86_64-unknown-linux-gnu", "arm-unknown-linux-gnueabihf");
    assert!(error(&unsupported_arch).contains("is not a supported Linux triple"));
    let linux_host = declared.replace("hostOs: macos", "hostOs: linux");
    assert!(error(&linux_host).contains("hostOs must not be linux"));
    let short_digest = declared.replace(&digest, "abcd");
    assert!(error(&short_digest).contains("sysrootDigest"));
    let upper_digest = declared.replace(&digest, &"A".repeat(64));
    assert!(error(&upper_digest).contains("sysrootDigest"));
}

#[test]
fn a_main_only_check_needs_a_main_cadence_and_cannot_gate() {
    let main_only = "checks:\n  compile:\n    command: cargo check\n    when: main\n    \
                     mainCadence:\n      platforms: [windows]\n      notify: testing\n";
    let (settings, _) = parse_project_settings(main_only).expect("a main-only check parses");
    assert_eq!(settings.checks.unwrap()["compile"].when, CheckWhen::Main);

    let unrun = "checks:\n  compile:\n    command: cargo check\n    when: main\n";
    parse_project_settings(unrun).expect_err("nothing would run it");

    let gate = format!("{main_only}    policy: gate\n");
    parse_project_settings(&gate).expect_err("a gate needs a tip verdict");
}

#[test]
fn main_cadence_min_interval_must_be_a_positive_duration() {
    let config = "checks:\n  compile:\n    command: cargo check\n    when: main\n    \
                  mainCadence:\n      platforms: [linux]\n      notify: testing\n";
    for (value, expected) in [
        ("", 1_800_000),
        ("      minInterval: 1m\n", 60_000),
        ("      minInterval: 2h\n", 7_200_000),
    ] {
        let (settings, _) = parse_project_settings(&format!("{config}{value}")).unwrap();
        let cadence = settings.checks.unwrap()["compile"]
            .main_cadence
            .clone()
            .unwrap();
        assert_eq!(cadence.min_interval_ms(), expected);
    }
    for value in ["0h", "2", "-2h", "2w", "18446744073709551615d"] {
        assert!(
            parse_project_settings(&format!("{config}      minInterval: {value}\n")).is_err(),
            "{value}"
        );
    }
}

#[test]
fn main_impact_needs_a_main_cadence_inputs_to_add_to_and_valid_globs() {
    let check = "checks:\n  tests:\n    command: cargo test\n    impact: [src/**]\n    \
                 mainImpact: [docs/**]\n";
    let cadence = "    mainCadence:\n      platforms: [linux]\n      notify: testing\n";
    let (settings, _) =
        parse_project_settings(&format!("{check}{cadence}")).expect("mainImpact parses");
    assert_eq!(
        settings.checks.unwrap()["tests"].main_impact,
        vec!["docs/**"]
    );

    let error = parse_project_settings(check).expect_err("nothing would run on mainImpact");
    assert!(
        error.contains("`mainImpact` needs a `mainCadence`"),
        "{error}"
    );

    let unkeyed =
        format!("checks:\n  tests:\n    command: cargo test\n    mainImpact: [docs/**]\n{cadence}");
    let error = parse_project_settings(&unkeyed).expect_err("no inputs to add to");
    assert!(error.contains("needs `impact` or `scope`"), "{error}");

    for glob in ["''", "'../x/**'", "'docs/{a'"] {
        let bad = format!(
            "checks:\n  tests:\n    command: cargo test\n    impact: [src/**]\n    \
             mainImpact: [{glob}]\n{cadence}"
        );
        let error = parse_project_settings(&bad).expect_err(glob);
        assert!(error.contains("mainImpact:"), "{glob}: {error}");
    }
}

#[test]
fn a_handoff_check_parses_with_or_without_a_main_cadence_and_cannot_gate() {
    let handoff = "checks:\n  tests:\n    command: cargo test\n    when: handoff\n";
    let (settings, _) = parse_project_settings(handoff).expect("a handoff check parses");
    assert_eq!(settings.checks.unwrap()["tests"].when, CheckWhen::Handoff);

    let with_main =
        format!("{handoff}    mainCadence:\n      platforms: [linux]\n      notify: testing\n");
    parse_project_settings(&with_main).expect("a handoff check may also run on main");

    let gate = format!("{handoff}    policy: gate\n");
    parse_project_settings(&gate).expect_err("nothing gates before handoff");
}

#[test]
fn a_batch_check_parses_with_or_without_a_main_cadence_and_cannot_gate() {
    let batch = "checks:\n  tests:\n    command: cargo test\n    when: batch\n";
    let (settings, _) = parse_project_settings(batch).expect("a batch check parses");
    assert_eq!(settings.checks.unwrap()["tests"].when, CheckWhen::Batch);

    let with_main =
        format!("{batch}    mainCadence:\n      platforms: [linux]\n      notify: testing\n");
    parse_project_settings(&with_main).expect("a batch check may also run on main");

    let error = parse_project_settings(&format!("{batch}    policy: gate\n"))
        .expect_err("a member branch has no batch verdict to gate on");
    assert!(error.contains("when: batch"), "{error}");
}
