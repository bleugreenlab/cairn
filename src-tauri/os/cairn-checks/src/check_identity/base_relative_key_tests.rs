use super::*;
use crate::inputs::TreeSnapshot;
use cairn_config::project_settings::{CheckPolicy, CheckResourceClass, CheckWhen};
use std::collections::HashMap;

const MIGRATION: &str = "src-tauri/turso_migrations/NEXT_x.sql";

fn check(yaml: &str) -> CheckCommand {
    serde_yaml::from_str(yaml).unwrap()
}

fn change(path: &str) -> GraphFileChange {
    GraphFileChange {
        path: path.to_string(),
        previous_path: None,
        status: "added".to_string(),
        additions: 1,
        deletions: 0,
    }
}

fn key(name: &str, check: &CheckCommand, basis: ChangeBasis<'_>) -> String {
    let selector = InputSelector::from_globs(check.impact.as_deref().unwrap_or(&[]));
    let entries = vec![(MIGRATION.to_string(), "blob".to_string())];
    check_result_key(
        check,
        &selector,
        Some(&entries),
        "tree",
        "macos-aarch64",
        "rustc=1;bun=1",
        CheckChange { name, basis },
    )
}

fn against(changed: &[GraphFileChange]) -> ChangeBasis<'_> {
    ChangeBasis::Against {
        changed,
        base_entries: None,
        base_findings: None,
    }
}

#[test]
fn the_same_tree_against_a_different_change_does_not_share_a_key() {
    let migrations = check(
        "command: bun run check:migrations\nbaseRelative: true\nimpact: [src-tauri/turso_migrations/**]\n",
    );
    let with_next = [change(MIGRATION)];
    let without = [change("src-tauri/turso_migrations/0337_x.sql")];
    assert_ne!(
        key("migrations", &migrations, against(&with_next)),
        key("migrations", &migrations, against(&without)),
    );
    assert_eq!(
        key("migrations", &migrations, against(&with_next)),
        key("migrations", &migrations, against(&with_next)),
        "the same change reuses"
    );
    let elsewhere = [change(MIGRATION), change("src/lib.rs")];
    assert_eq!(
        key("migrations", &migrations, against(&with_next)),
        key("migrations", &migrations, against(&elsewhere)),
    );
}

#[test]
fn a_renames_source_is_part_of_the_change() {
    let migrations = check(
        "command: bun run check:migrations\nbaseRelative: true\nimpact: [src-tauri/turso_migrations/**]\n",
    );
    let added = [change(MIGRATION)];
    let mut moved = change(MIGRATION);
    moved.status = "renamed".to_string();
    moved.previous_path = Some("src-tauri/turso_migrations/0337_x.sql".to_string());
    assert_ne!(
        key("migrations", &migrations, against(&added)),
        key(
            "migrations",
            &migrations,
            against(std::slice::from_ref(&moved))
        ),
    );
}

#[test]
fn a_check_read_off_its_tree_ignores_the_change() {
    let fmt = check("command: cargo fmt --check\nimpact: [src-tauri/turso_migrations/**]\n");
    let with_next = [change(MIGRATION)];
    assert_eq!(
        key("fmt", &fmt, against(&with_next)),
        key("fmt", &fmt, against(&[])),
    );
    assert_eq!(
        key("fmt", &fmt, against(&with_next)),
        key("fmt", &fmt, ChangeBasis::Unknown),
    );
}

#[test]
fn an_unknown_change_shares_no_key() {
    let migrations = check(
        "command: bun run check:migrations\nbaseRelative: true\nimpact: [src-tauri/turso_migrations/**]\n",
    );
    assert_ne!(
        key("migrations", &migrations, ChangeBasis::Unknown),
        key("migrations", &migrations, ChangeBasis::Unknown),
    );
}

#[test]
fn a_base_content_check_names_its_base_blobs() {
    let protocol = check("command: bun run check:executor-protocol\nimpact: [src-tauri/**]\n");
    let changed = [change(EXECUTOR_PROTOCOL_SOURCE)];
    let base = |blob: &str| vec![(EXECUTOR_PROTOCOL_SOURCE.to_string(), Some(blob.to_string()))];
    let (v40, v41) = (base("v40"), base("v41"));
    let key_against = |entries: Option<&[(String, Option<String>)]>| {
        key(
            EXECUTOR_PROTOCOL_CHECK,
            &protocol,
            ChangeBasis::Against {
                changed: &changed,
                base_entries: entries,
                base_findings: None,
            },
        )
    };
    assert!(is_base_relative(EXECUTOR_PROTOCOL_CHECK, &protocol));
    assert_eq!(key_against(Some(&v40)), key_against(Some(&v40)));
    assert_ne!(key_against(Some(&v40)), key_against(Some(&v41)));
    assert_ne!(key_against(None), key_against(None));
}

#[test]
fn a_base_subtracting_key_names_its_mode_and_never_the_set() {
    use crate::lint_baseline::{LintBaselineTransport, LintBaselines};
    let lint = check("command: bun run check:lint\nimpact: [src/**]\n");
    let changed = [change("src/Queue.tsx")];
    let entry = |fingerprints: Option<&[&str]>| LintBaselineTransport {
        base: "main".to_string(),
        commit: "base-a".to_string(),
        tree: "tree-a".to_string(),
        input_hash: "input-a".to_string(),
        fingerprints: fingerprints.map(|set| {
            set.iter()
                .map(|fingerprint| fingerprint.to_string())
                .collect()
        }),
        missing: fingerprints
            .is_none()
            .then(|| "no recorded lint result".to_string()),
    };
    let shipped =
        |fingerprints: Option<&[&str]>| LintBaselines::of([("lint", entry(fingerprints))]);
    let key_shipping = |changed: &[GraphFileChange], set: Option<&LintBaselines>| {
        key(
            "lint",
            &lint,
            ChangeBasis::Against {
                changed,
                base_entries: None,
                base_findings: set,
            },
        )
    };
    let base_a = shipped(Some(&["F"]));

    for set in [&base_a, &shipped(None), &shipped(Some(&[]))] {
        assert_ne!(
            key_shipping(&changed, Some(set)),
            key_shipping(&changed, None),
            "a branch run is never the whole-tree measurement"
        );
        assert_eq!(
            key_shipping(&changed, Some(set)),
            key_shipping(&changed, Some(&base_a)),
            "an unrecorded, a clean and a dirty base set are one measurement"
        );
    }
    assert_eq!(
        key_shipping(&changed, None),
        key("lint", &lint, ChangeBasis::Unknown),
        "shipping no set keys as the base's own row, which the lookup names"
    );
    assert_eq!(
        key_shipping(&[], Some(&LintBaselines::OwnBase)),
        key("lint", &lint, ChangeBasis::Unknown),
        "a run of its own base keys exactly as before the own-base document existed"
    );
    assert_eq!(
        key_shipping(&changed, Some(&base_a)),
        key_shipping(&[change("src/Other.tsx")], Some(&base_a)),
        "lint does not read the change"
    );

    let fmt = check("command: cargo fmt --check\nimpact: [src/**]\n");
    assert_eq!(
        key(
            "fmt",
            &fmt,
            ChangeBasis::Against {
                changed: &changed,
                base_entries: None,
                base_findings: Some(&base_a),
            },
        ),
        key("fmt", &fmt, against(&changed)),
    );
}

#[test]
fn a_rust_lint_key_reads_only_its_own_entry() {
    use crate::lint_baseline::{LintBaselineTransport, LintBaselines};
    let rust_lint = check("command: bun run check:rust\nimpact: ['src-tauri/**/*.rs']\n");
    let changed = [change("src-tauri/os/cairn-core/src/lib.rs")];
    let entry = |fingerprints: Option<&[&str]>| LintBaselineTransport {
        base: "main".to_string(),
        commit: "base-a".to_string(),
        tree: "tree-a".to_string(),
        input_hash: "input-a".to_string(),
        fingerprints: fingerprints.map(|set| set.iter().map(|print| print.to_string()).collect()),
        missing: fingerprints.is_none().then(|| "unrecorded".to_string()),
    };
    let key_shipping = |changed: &[GraphFileChange], set: Option<&LintBaselines>| {
        key(
            "rust-lint",
            &rust_lint,
            ChangeBasis::Against {
                changed,
                base_entries: None,
                base_findings: set,
            },
        )
    };
    let clippy = &["clippy|clippy::needless_borrow|src-tauri/a.rs|m"][..];
    let both = LintBaselines::of([("lint", entry(None)), ("rust-lint", entry(Some(clippy)))]);

    assert_eq!(
        key_shipping(&changed, Some(&LintBaselines::of([("lint", entry(None))]))),
        key_shipping(&changed, None),
        "eslint's entry is not rust-lint's"
    );
    assert_eq!(
        key_shipping(&changed, Some(&both)),
        key_shipping(
            &changed,
            Some(&LintBaselines::of([("rust-lint", entry(None))]))
        ),
        "its own set does not enter its key"
    );
    assert_ne!(
        key_shipping(&changed, Some(&both)),
        key_shipping(&changed, None),
        "its own entry does"
    );
    assert_eq!(
        key_shipping(&changed, Some(&both)),
        key_shipping(
            &[change("src-tauri/os/cairn-core/src/other.rs")],
            Some(&both)
        ),
        "not base-relative: the change does not enter the key"
    );
    assert_eq!(
        key_shipping(&changed, None),
        key("rust-lint", &rust_lint, ChangeBasis::Unknown),
        "shipping no set keys as the base's own whole-tree row, which the lookup names"
    );
}

fn key_under(
    name: &str,
    check: &CheckCommand,
    command: &str,
    basis: ChangeBasis<'_>,
    semantics: &str,
) -> String {
    let mut executed = check.clone();
    executed.command = command.to_string();
    let selector = InputSelector::from_globs(check.impact.as_deref().unwrap_or(&[]));
    let entries = vec![(MIGRATION.to_string(), "blob".to_string())];
    check_command_identity(
        &executed,
        &selector,
        Some(&entries),
        "tree",
        "macos-aarch64",
        "rustc=1;bun=1",
        CheckChange { name, basis },
        semantics,
    )
}

#[test]
fn lane_inputs_separate_keys_under_one_check_semantics_identity() {
    const FIXED: &str = "semantics-v1:fixed";
    for (name, yaml, inside, other, outside) in [
        (
            "rust-fmt",
            "command: bun run fmt:check\nbaseRelative: true\nimpact: ['src-tauri/**/*.rs']\n",
            "src-tauri/os/a/src/lib.rs",
            "src-tauri/os/b/src/lib.rs",
            "src/app.tsx",
        ),
        (
            "dead-code",
            "command: bun run check:dead\nbaseRelative: true\nimpact: ['src/**']\n",
            "src/a.tsx",
            "src/b.tsx",
            "src-tauri/os/a/src/lib.rs",
        ),
        (
            "migrations",
            "command: bun run check:migrations\nbaseRelative: true\nimpact: [src-tauri/turso_migrations/**]\n",
            MIGRATION,
            "src-tauri/turso_migrations/0337_x.sql",
            "src/a.tsx",
        ),
    ] {
        let lane = check(yaml);
        let at = |paths: &[&str]| {
            let changed: Vec<_> = paths.iter().map(|path| change(path)).collect();
            key_under(name, &lane, &lane.command, against(&changed), FIXED)
        };
        assert_ne!(at(&[inside]), at(&[other]), "{name}: changed paths");
        assert_eq!(
            at(&[inside]),
            at(&[inside, outside]),
            "{name}: paths outside its inputs"
        );
    }

    let rust_tests = check(
        "command: bun run test:rust {changedFiles}\nfullCommand: bun run test:rust:full\nimpact: ['src-tauri/**']\n",
    );
    let ran = |command: &str| key_under("rust-tests", &rust_tests, command, against(&[]), FIXED);
    assert_ne!(
        ran("bun run test:rust src-tauri/os/a/src/lib.rs"),
        ran("bun run test:rust src-tauri/os/b/src/lib.rs")
    );
    assert_ne!(
        ran("bun run test:rust src-tauri/os/a/src/lib.rs"),
        ran("bun run test:rust:full")
    );

    assert_ne!(
        key_under(
            "rust-tests",
            &rust_tests,
            "bun run test:rust:full",
            against(&[]),
            "semantics-v1:other"
        ),
        ran("bun run test:rust:full")
    );
}

#[test]
fn the_repository_lanes_that_read_the_change_key_it() {
    use crate::inputs::{fixtures::real_workspace, resolve_one, TreeSnapshot};

    let config = include_str!("../../../../../.cairn/config.yaml");
    let (settings, _) = cairn_config::project_settings::parse_project_settings(config)
        .expect("repository project config must parse");
    let contract = cairn_config::project_settings::checks_contract_from(settings)
        .expect("repository must declare checks");
    let lane = |name: &str| contract.checks.get(name).expect(name).clone();
    for name in ["frontend-tests", "rust-fmt", "dead-code", "migrations"] {
        assert!(
            is_base_relative(name, &lane(name)),
            "{name} reads the change it is shipped and must declare baseRelative"
        );
    }

    let frontend = lane("frontend-tests");
    let fixture = real_workspace();
    let entries = fixture.entries();
    let selector = resolve_one(
        &frontend,
        &contract.extra_inputs,
        &TreeSnapshot::new(Some(&entries), &fixture),
    );
    assert!(selector.narrows(), "the scope resolves to a closure");
    let (app, ui) = ("src/app.tsx", "packages/ui/src/button.tsx");
    assert!(selector.matches(app) && selector.matches(ui));

    let selected = |path: &str| {
        check_command_identity(
            &frontend,
            &selector,
            Some(&entries),
            "tree",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange {
                name: "frontend-tests",
                basis: against(&[change(path)]),
            },
            "semantics-v1:fixed",
        )
    };
    assert_ne!(
        selected(app),
        selected(ui),
        "different changed files select different workspaces"
    );
    assert_eq!(selected(app), selected(app));
}

fn selector(check: &CheckCommand) -> InputSelector {
    crate::inputs::resolve_one(check, &HashMap::new(), &TreeSnapshot::empty())
}

#[test]
fn result_key_is_impact_filtered_and_includes_definition_platform_and_toolchain() {
    let mut definition: CheckCommand = serde_yaml::from_str(
        "command: cargo test\nimpact: [src/**]\nexecutor: {requiredToolchains: [rust]}",
    )
    .unwrap();
    let base = vec![
        ("src/lib.rs".to_string(), "blob-a".to_string()),
        ("docs/readme.md".to_string(), "docs-a".to_string()),
    ];
    let key = check_result_key(
        &definition,
        &selector(&definition),
        Some(&base),
        "whole-tree-a",
        "macos-aarch64",
        "rustc=1;bun=1",
        CheckChange::unknown("test"),
    );

    let mut changed_definition = definition.clone();
    changed_definition.command = "cargo test --all".to_string();
    assert_ne!(
        key,
        check_result_key(
            &changed_definition,
            &selector(&changed_definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    changed_definition = definition.clone();
    changed_definition.policy = CheckPolicy::Gate;
    assert_ne!(
        key,
        check_result_key(
            &changed_definition,
            &selector(&changed_definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    changed_definition = definition.clone();
    changed_definition.resource_class = CheckResourceClass::Exclusive;
    assert_ne!(
        key,
        check_result_key(
            &changed_definition,
            &selector(&changed_definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    changed_definition = definition.clone();
    changed_definition.timeout = Some(42);
    assert_ne!(
        key,
        check_result_key(
            &changed_definition,
            &selector(&changed_definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    changed_definition = definition.clone();
    changed_definition.executor = Some(cairn_common::executor_protocol::ExecutorSelector {
        arch: None,
        name: Some("bglab-mac".to_string()),
        os: None,
        required_toolchains: vec!["rust".to_string()],
        requires_macos_nested_sandbox_write: false,
        containment: None,
        page_call_programs: Vec::new(),
    });
    assert_ne!(
        key,
        check_result_key(
            &changed_definition,
            &selector(&changed_definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    assert_ne!(
        key,
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&base),
            "whole-tree-a",
            "linux-x86_64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    assert_ne!(
        key,
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=2;bun=1",
            CheckChange::unknown("test")
        )
    );

    let inside_changed = vec![
        ("src/lib.rs".to_string(), "blob-b".to_string()),
        ("docs/readme.md".to_string(), "docs-a".to_string()),
    ];
    assert_ne!(
        key,
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&inside_changed),
            "whole-tree-b",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
    let outside_changed = vec![
        ("src/lib.rs".to_string(), "blob-a".to_string()),
        ("docs/readme.md".to_string(), "docs-b".to_string()),
    ];
    assert_eq!(
        key,
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&outside_changed),
            "whole-tree-b",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );

    definition.impact = Some(vec!["docs/**".to_string()]);
    assert_ne!(
        key,
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&base),
            "whole-tree-a",
            "macos-aarch64",
            "rustc=1;bun=1",
            CheckChange::unknown("test")
        )
    );
}

const TEST_PLATFORM: &str = "test-platform";
const TEST_TOOLCHAIN: &str = "test-toolchain";

fn workspace_tree(sources: &[(&str, &str)]) -> crate::inputs::fixtures::TreeFixture {
    use crate::inputs::fixtures::TreeFixture;

    let mut fixture = TreeFixture::new()
        .file(
            "src-tauri/Cargo.toml",
            r#"[workspace]
members = ["os/cairn-cmd", "os/cairn-common", "os/cairn-core", "os/cairn-db", "os/cairn-vcs"]
"#,
        )
        .file(
            "src-tauri/os/cairn-common/Cargo.toml",
            "[package]\nname = \"cairn-common\"\n",
        )
        .file(
            "src-tauri/os/cairn-vcs/Cargo.toml",
            "[package]\nname = \"cairn-vcs\"\n",
        )
        .file(
            "src-tauri/os/cairn-db/Cargo.toml",
            r#"[package]
name = "cairn-db"
[dependencies]
cairn-common = { path = "../cairn-common" }
"#,
        )
        .file(
            "src-tauri/os/cairn-core/Cargo.toml",
            r#"[package]
name = "cairn-core"
[dependencies]
cairn-common = { path = "../cairn-common" }
cairn-db = { path = "../cairn-db" }
cairn-vcs = { path = "../cairn-vcs" }
"#,
        )
        .file(
            "src-tauri/os/cairn-cmd/Cargo.toml",
            r#"[package]
name = "cairn-cmd"
[dependencies]
cairn-common = { path = "../cairn-common" }
"#,
        );
    for (path, version) in sources {
        fixture = fixture.source(path, version);
    }
    fixture
}

fn scoped(command: &str, tokens: &[&str]) -> CheckCommand {
    let mut definition = configured_check(command, None, CheckWhen::Review);
    definition.scope = Some(cairn_config::project_settings::CheckScopeSelector::Many(
        tokens.iter().map(|token| token.to_string()).collect(),
    ));
    definition
}

fn scoped_key(
    definition: &CheckCommand,
    extra_inputs: &HashMap<String, Vec<String>>,
    fixture: &crate::inputs::fixtures::TreeFixture,
) -> String {
    let entries = fixture.entries();
    let snapshot = TreeSnapshot::new(Some(&entries), fixture);
    let selector = crate::inputs::resolve_one(definition, extra_inputs, &snapshot);
    check_result_key(
        definition,
        &selector,
        Some(&entries),
        "whole-tree",
        TEST_PLATFORM,
        TEST_TOOLCHAIN,
        CheckChange::unknown("test"),
    )
}

fn configured_check(command: &str, impact: Option<&[&str]>, when: CheckWhen) -> CheckCommand {
    CheckCommand {
        command: command.to_string(),
        full_command: None,
        impact: impact.map(|globs| globs.iter().map(|s| s.to_string()).collect()),
        scope: None,
        main_impact: Vec::new(),
        policy: CheckPolicy::Advisory,
        when,
        resource_class: CheckResourceClass::Shared,
        timeout: None,
        executor: None,
        verdict_environment: Vec::new(),
        verdict_platforms: None,
        cross_targets: Vec::new(),
        fixes: false,
        base_relative: false,
        main_cadence: None,
        tree: Default::default(),
        narrow_memory_class: None,
        compile_evidence: None,
    }
}

#[test]
fn a_change_outside_a_scoped_check_s_closure_reuses_its_verdict() {
    let rust = scoped("bun run test:rust", &["rust:cairn-core"]);
    let no_extra = HashMap::new();
    let before = workspace_tree(&[
        ("src/App.tsx", "v1"),
        ("src-tauri/os/cairn-core/src/lib.rs", "v1"),
    ]);
    let frontend_only = workspace_tree(&[
        ("src/App.tsx", "v2"),
        ("src-tauri/os/cairn-core/src/lib.rs", "v1"),
    ]);
    assert_eq!(
        scoped_key(&rust, &no_extra, &before),
        scoped_key(&rust, &no_extra, &frontend_only),
        "a frontend-only commit changes no Rust input, so the verdict is reused"
    );

    for path in [
        "src-tauri/os/cairn-core/src/lib.rs",
        "src-tauri/os/cairn-vcs/src/lib.rs",
        "src-tauri/Cargo.lock",
    ] {
        let changed = workspace_tree(&[
            ("src/App.tsx", "v1"),
            ("src-tauri/os/cairn-core/src/lib.rs", "v1"),
            (path, "v2"),
        ]);
        assert_ne!(
            scoped_key(&rust, &no_extra, &before),
            scoped_key(&rust, &no_extra, &changed),
            "{path} is an input of rust:cairn-core and must produce a new key"
        );
    }
}

#[test]
fn retargeting_a_scope_or_an_extra_input_produces_a_new_key() {
    let tree = workspace_tree(&[("src-tauri/os/cairn-core/src/lib.rs", "v1")]);
    let no_extra = HashMap::new();
    let core = scoped("bun run test:rust", &["rust:cairn-core"]);
    let cmd = scoped("bun run test:rust", &["rust:cairn-cmd"]);
    assert_ne!(
        scoped_key(&core, &no_extra, &tree),
        scoped_key(&cmd, &no_extra, &tree),
        "the selector definition is part of the key"
    );

    let with_extra = HashMap::from([(
        "rust:cairn-db".to_string(),
        vec!["src-tauri/turso_migrations/**".to_string()],
    )]);
    assert_ne!(
        scoped_key(&core, &no_extra, &tree),
        scoped_key(&core, &with_extra, &tree),
        "declaring an extra input its closure reaches re-keys the check"
    );
}

#[test]
fn a_migration_is_an_input_of_every_check_whose_closure_reaches_cairn_db() {
    let extra_inputs = HashMap::from([(
        "rust:cairn-db".to_string(),
        vec!["src-tauri/turso_migrations/**".to_string()],
    )]);
    let core = scoped("bun run test:rust", &["rust:cairn-core"]);
    let cmd = scoped("bun run test:rust", &["rust:cairn-cmd"]);
    let before = workspace_tree(&[("src-tauri/turso_migrations/0084_x.sql", "v1")]);
    let after = workspace_tree(&[("src-tauri/turso_migrations/0084_x.sql", "v2")]);
    assert_ne!(
        scoped_key(&core, &extra_inputs, &before),
        scoped_key(&core, &extra_inputs, &after)
    );
    assert_eq!(
        scoped_key(&cmd, &extra_inputs, &before),
        scoped_key(&cmd, &extra_inputs, &after),
        "cairn-cmd never compiles the migrations in"
    );
}

#[test]
fn spec_mutation_keys_on_its_workflow_model_and_not_other_specs() {
    use crate::inputs::fixtures::real_workspace;

    let config = include_str!("../../../../../.cairn/config.yaml");
    let (settings, _) = cairn_config::project_settings::parse_project_settings(config).unwrap();
    let contract = cairn_config::project_settings::checks_contract_from(settings).unwrap();
    let definition = &contract.checks["spec-mutation"];
    let key_with = |path: &str, version: &str| {
        let fixture = real_workspace().source(path, version);
        scoped_key(definition, &contract.extra_inputs, &fixture)
    };

    for path in [
        ".cairn/config.yaml",
        "src-tauri/verification-specs/tests/specs.rs",
        "src-tauri/verification-specs/spec-manifest.toml",
        "src-tauri/os/cairn-common/src/lib.rs",
        "src-tauri/os/cairn-domain/src/lib.rs",
        "src-tauri/os/cairn-sandbox/src/lib.rs",
        "src-tauri/os/cairn-uri/src/lib.rs",
        "src-tauri/os/cairn-codec/src/lib.rs",
    ] {
        assert_eq!(key_with(path, "v1"), key_with(path, "v2"), "{path}");
    }

    for path in [
        ".cargo/config.toml",
        "rust-toolchain.toml",
        "scripts/aarch64-linux-lld-cc.sh",
        "scripts/spec-mutation.ts",
        "src-tauri/os/cairn-workflow-core/src/turn.rs",
        "src-tauri/os/cairn-workflow-types/src/lib.rs",
        "src-tauri/workflow-specs/tests/workflow.rs",
        "src-tauri/workflow-specs/spec-manifest.toml",
        "src-tauri/workflow-specs/spec-mutation-ratchet.json",
    ] {
        assert_ne!(key_with(path, "v1"), key_with(path, "v2"), "{path}");
    }

    let mut changed_definition = definition.clone();
    changed_definition.command.push_str(" --changed");
    let fixture = real_workspace();
    assert_ne!(
        scoped_key(definition, &contract.extra_inputs, &fixture),
        scoped_key(&changed_definition, &contract.extra_inputs, &fixture),
    );
}

#[test]
fn managed_pins_keys_on_what_its_suite_compiles_and_runs() {
    use crate::inputs::fixtures::real_workspace;

    let config = include_str!("../../../../../.cairn/config.yaml");
    let (settings, _) = cairn_config::project_settings::parse_project_settings(config)
        .expect("repository project config must parse");
    let contract = cairn_config::project_settings::checks_contract_from(settings)
        .expect("repository must declare checks");
    let managed_pins = contract
        .checks
        .get("managed-pins")
        .expect("managed-pins is configured")
        .clone();
    let extra_inputs = contract.extra_inputs;

    let key_with = |path: &str, version: &str| {
        let fixture = real_workspace()
            .source("scripts/tool-pin.ts", "v1")
            .source("scripts/lib/managed-tools.ts", "v1")
            .source("src-tauri/os/cairn-common/src/lib.rs", "v1")
            .source("src-tauri/cairn-orch/src/executor_supervisor.rs", "v1")
            .source(path, version);
        scoped_key(&managed_pins, &extra_inputs, &fixture)
    };
    let base = key_with("docs/checks.md", "v1");
    assert_eq!(
        base,
        key_with("docs/checks.md", "v2"),
        "a doc edit is no input"
    );
    assert_eq!(
        base,
        key_with("src-tauri/cairn-orch/src/executor_supervisor.rs", "v2"),
        "cairn-orch is the sidecar prerequisite's input, not the suite's"
    );
    for input in [
        "src-tauri/os/cairn-common/src/lib.rs",
        "src-tauri/os/cairn-models/src/session/codex/pin.rs",
        "src-tauri/os/cairn-models/codex-pin.json",
        "src-tauri/os/cairn-models/claude-pin.json",
        "src-tauri/os/cairn-models/agy-pin.json",
        "scripts/tool-pin.ts",
        "scripts/lib/managed-tools.ts",
        "scripts/lib/codex-app-server-smoke.ts",
        "scripts/lib/pinned-download.ts",
        "package.json",
    ] {
        assert_ne!(
            base,
            key_with(input, "v2"),
            "{input} must re-key managed-pins"
        );
    }
}

#[test]
fn provisioned_runtime_pins_and_their_runner_enter_repository_check_keys() {
    use crate::inputs::fixtures::real_workspace;

    let (settings, _) = cairn_config::project_settings::parse_project_settings(include_str!(
        "../../../../../.cairn/config.yaml"
    ))
    .unwrap();
    let contract = cairn_config::project_settings::checks_contract_from(settings).unwrap();
    for (names, path) in [
        (
            &["frontend-tests", "input-reads", "benchmark-ladder"][..],
            "scripts/lib/pinned-tools.ts",
        ),
        (&["frontend-tests"][..], "scripts/test-frontend.ts"),
        (&["skip-census", "input-reads"][..], "scripts/bun-suite.ts"),
        (&["skip-census", "input-reads"][..], "package.json"),
    ] {
        let key = |name: &str, version| {
            let fixture = real_workspace().source(path, version);
            let entries = fixture.entries();
            let snapshot = TreeSnapshot::new(Some(&entries), &fixture);
            let check = &contract.checks[name];
            let selector = crate::inputs::resolve_one(check, &contract.extra_inputs, &snapshot);
            let tree = crate::selection::check_input_hash(
                &entries,
                &InputSelector::from_globs(&["**".into()]),
            );
            check_input_hash(
                check,
                &selector,
                Some(&entries),
                &tree,
                CheckChange::unknown(name),
            )
        };
        for name in names {
            assert_ne!(
                key(name, "v1"),
                key(name, "v2"),
                "{name} must key on {path}"
            );
        }
    }
}

#[test]
fn a_check_result_key_ignores_the_hosts_node() {
    let check: CheckCommand = serde_yaml::from_str(
        "command: bun run test:frontend\nexecutor: {requiredToolchains: [bun]}\n",
    )
    .unwrap();
    let selector = InputSelector::from_globs(&["**".to_string()]);
    let key = |toolchain: &str| {
        check_result_key(
            &check,
            &selector,
            None,
            "tree",
            "macos-aarch64",
            toolchain,
            CheckChange::unknown("test"),
        )
    };
    let before_node = "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14);bun=1.4.4";
    assert_eq!(
        key(&format!("{before_node};node=26.12.1")),
        key(before_node)
    );
    assert_ne!(
        key(before_node),
        key("rustc=rustc 1.97.1 (8bab26f4f 2026-07-14);bun=1.4.5"),
        "a keyed instrument still moves the key"
    );
}

use std::path::Path;
use std::process::Command;
use tempfile::TempDir;

fn git(repo: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .args(args)
        .current_dir(repo)
        .output()
        .expect("git should run in cache-key fixture");
    assert!(
        output.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn git_tree_entries(repo: &Path, revision: &str) -> Vec<(String, String)> {
    git(repo, &["ls-tree", "-r", revision])
        .lines()
        .map(|line| {
            let (metadata, path) = line.split_once('\t').expect("ls-tree row has a path");
            let blob = metadata
                .split_whitespace()
                .nth(2)
                .expect("ls-tree row has an object id");
            (path.to_string(), blob.to_string())
        })
        .collect()
}

#[test]
fn repository_checks_declare_only_the_toolchains_their_lanes_require() {
    let config = include_str!("../../../../../.cairn/config.yaml");
    let (settings, _) = cairn_config::project_settings::parse_project_settings(config)
        .expect("repository project config must parse");
    let contract = cairn_config::project_settings::checks_contract_from(settings)
        .expect("repository must declare checks");

    for (name, check) in contract.checks {
        let declared = &check
            .executor
            .as_ref()
            .unwrap_or_else(|| panic!("{name} must declare required toolchains"))
            .required_toolchains;
        assert!(
            !check.command.split_whitespace().any(|word| word == "bunx"),
            "{name} must pass package entry points directly to Bun; bunx can reach host Node"
        );
        let expected: &[&str] = match name.as_str() {
            "infra-stacks" => &["node", "npm"],
            "rust-fmt"
            | "lockfile"
            | "licenses"
            | "rust-lint"
            | "rust-lint-macos"
            | "rust-tests"
            | "spec-mutation"
            | "cairn-sim-integration"
            | "source-audits"
            | "external-host"
            | "managed-pins"
            | "codex-contract"
            | "claude-contract"
            | "uri-wasm"
            | "uri-wasm-inputs"
            | "ios-wire"
            | "ios-approvals-wire"
            | "macos-tests"
            | "macos-app-compile"
            | "windows-tests"
            | "windows-app-tests"
            | "third-party-notices"
            | "shipped-features"
            | "workspace-hack" => &["bun", "rust"],
            "executor-windows-check" | "macos-compile" => &["rust"],
            _ if check
                .command
                .split_whitespace()
                .any(|word| word == "bun" || word == "bunx") =>
            {
                &["bun"]
            }
            _ => panic!(
                "{name} has an unclassified check command: {}",
                check.command
            ),
        };
        assert_eq!(declared, expected, "{name} overdeclares its toolchains");
    }
}

#[test]
fn result_key_uses_tree_content_not_commit_history() {
    let temp = TempDir::new().unwrap();
    let repo = temp.path();
    git(repo, &["init", "-b", "main", "--quiet"]);
    git(repo, &["config", "user.name", "Cairn Test"]);
    git(repo, &["config", "user.email", "cairn@example.test"]);
    std::fs::create_dir_all(repo.join("src")).unwrap();
    std::fs::write(repo.join("src/lib.rs"), "pub fn value() -> u8 { 1 }\n").unwrap();
    std::fs::write(repo.join("README.md"), "fixture\n").unwrap();
    git(repo, &["add", "."]);
    git(repo, &["commit", "--quiet", "-m", "first message"]);

    let first_commit = git(repo, &["rev-parse", "HEAD"]);
    let tree = git(repo, &["rev-parse", "HEAD^{tree}"]);
    let second_commit = {
        let mut child = Command::new("git")
            .args(["commit-tree", tree.as_str(), "-p", first_commit.as_str()])
            .current_dir(repo)
            .env("GIT_AUTHOR_NAME", "Cairn Test")
            .env("GIT_AUTHOR_EMAIL", "cairn@example.test")
            .env("GIT_COMMITTER_NAME", "Cairn Test")
            .env("GIT_COMMITTER_EMAIL", "cairn@example.test")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        use std::io::Write;
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(b"different message and parent\n")
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    };
    assert_ne!(first_commit, second_commit);

    let definition = configured_check("cargo test", Some(&["src/**"]), CheckWhen::Review);
    let first_entries = git_tree_entries(repo, &first_commit);
    let second_entries = git_tree_entries(repo, &second_commit);
    assert_eq!(
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&first_entries),
            &tree,
            "test-platform",
            "test-toolchain",
            CheckChange::unknown("test"),
        ),
        check_result_key(
            &definition,
            &selector(&definition),
            Some(&second_entries),
            &tree,
            "test-platform",
            "test-toolchain",
            CheckChange::unknown("test"),
        ),
        "identical impact-filtered trees must hit despite different commit history"
    );
}

#[test]
fn every_configured_check_is_keyed_by_the_shared_input_hash() {
    let checks = HashMap::from([
        (
            "rust".to_string(),
            configured_check("cargo test", Some(&["src/**"]), CheckWhen::Review),
        ),
        (
            "docs".to_string(),
            configured_check("bun run docs", Some(&["docs/**"]), CheckWhen::Write),
        ),
    ]);
    let inputs = ResolvedInputs::resolve(&checks, &HashMap::new(), &TreeSnapshot::empty());
    let before = vec![
        ("src/lib.rs".to_string(), "blob-a".to_string()),
        ("docs/readme.md".to_string(), "docs-a".to_string()),
    ];
    let after = vec![
        ("src/lib.rs".to_string(), "blob-a".to_string()),
        ("docs/readme.md".to_string(), "docs-b".to_string()),
    ];
    let keyed = check_input_hashes(
        &checks,
        &inputs,
        Some(&before),
        "tree-a",
        ChangeBasis::Unknown,
    );
    for (name, definition) in &checks {
        assert_eq!(
            keyed[name],
            check_result_key(
                definition,
                inputs.for_check(name),
                Some(&before),
                "tree-a",
                &check_platform_identity(),
                check_toolchain_identity(),
                CheckChange::unknown("test"),
            ),
            "{name}: the shared key is the engine's key on this host"
        );
    }
    let moved = check_input_hashes(
        &checks,
        &inputs,
        Some(&after),
        "tree-b",
        ChangeBasis::Unknown,
    );
    assert_eq!(
        keyed["rust"], moved["rust"],
        "untouched inputs keep their key"
    );
    assert_ne!(
        keyed["docs"], moved["docs"],
        "touched inputs move their key"
    );
}
