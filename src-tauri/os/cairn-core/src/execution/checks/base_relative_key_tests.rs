use super::*;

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

/// The cairn/5942 reuse: a red computed against a change that omitted the
/// `NEXT_` file was replayed for the same tree measured against the change
/// that does carry it. Same tree, different change: no shared key, so the
/// second evaluation cannot reuse the first one's verdict.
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
    // What the change touched outside the check's inputs is not something
    // the check depends on, so it neither moves the key nor costs a re-run.
    let elsewhere = [change(MIGRATION), change("src/lib.rs")];
    assert_eq!(
        key("migrations", &migrations, against(&with_next)),
        key("migrations", &migrations, against(&elsewhere)),
    );
}

/// Both sides of a rename are part of the change a base-relative key names.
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

/// A check that does not declare `baseRelative` keeps the key it had, byte
/// for byte, whatever change it is handed.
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

/// A base-relative check with no change to name gets a key nothing else
/// produces: it neither reuses a verdict nor leaves one behind.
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

/// The executor-protocol guard is shipped its base's content, so its key
/// names the base blob each bundled path came from: the same tree and
/// change compared against a different base protocol source is a
/// different question. Without the base's listing it has no key to share.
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

/// Lint is not base-relative, and its key names only whether it is judged
/// against a distinct base, never that base's finding set (cairn/9077). The
/// row records a measurement, the tree's set, which is the same whatever the
/// base recorded, and its verdict is judged against the base's set when read
/// (`lint_baseline::judge_recorded_row_conn`), so a set that lands after a run
/// recorded its absence finds the run instead of orphaning it. A run shipped
/// no set keys as the base's own whole-tree row does, which is the row the
/// baseline lookup names, and a branch run is a different measurement from
/// that one (rust-lint's whole-tree verdict includes rustfmt).
#[test]
fn a_base_subtracting_key_names_its_mode_and_never_the_set() {
    use crate::execution::lint_baseline::{LintBaselineTransport, LintBaselines};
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
    // Every branch's baseline lookup names the base's own row by this key, so
    // the own-base document a run of main ships must move it by nothing.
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

    // A check that subtracts nothing never reads the document.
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

/// rust-lint is the second base-subtracting check (tenet 1515). One run ships
/// both lanes' entries in one document, and each lane's key reads only whether
/// the document gives it an entry: eslint's entry never makes rust-lint a
/// branch measurement. Like lint, rust-lint is not base-relative.
#[test]
fn a_rust_lint_key_reads_only_its_own_entry() {
    use crate::execution::lint_baseline::{LintBaselineTransport, LintBaselines};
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

/// The key under an explicit check-semantics identity, with `command` as the
/// command that actually executed (placeholders expanded).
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

/// With the check-semantics identity held fixed, every lane-specific input
/// still separates keys: the identity replaced only the build slot, which was
/// one constant per build and so never told two evaluations apart.
#[test]
fn lane_inputs_separate_keys_under_one_check_semantics_identity() {
    const FIXED: &str = "semantics-v1:fixed";
    // Base-relative lanes name the changed paths their inputs select.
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

    // rust-tests runs its placeholder expansion, and a whole-suite fallback
    // runs another command: what executed is in the key.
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

    // And the identity itself still separates: the same lane input under two
    // check-semantics identities never shares a key.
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

/// The lanes whose runner selects from the changed-file transport declare
/// `baseRelative` in this repository's own configuration, so the change they
/// were shipped is in their key and two different selections of one tree never
/// share a verdict.
#[test]
fn the_repository_lanes_that_read_the_change_key_it() {
    use crate::execution::inputs::{fixtures::real_workspace, resolve_one, TreeSnapshot};

    let config = include_str!("../../../../../../.cairn/config.yaml");
    let (settings, _) = crate::config::project_settings::parse_project_settings(config)
        .expect("repository project config must parse");
    let contract = crate::config::project_settings::checks_contract_from(settings)
        .expect("repository must declare checks");
    let lane = |name: &str| contract.checks.get(name).expect(name).clone();
    for name in ["frontend-tests", "rust-fmt", "dead-code", "migrations"] {
        assert!(
            is_base_relative(name, &lane(name)),
            "{name} reads the change it is shipped and must declare baseRelative"
        );
    }

    // The lane's inputs as production resolves them: its `scope` closure over
    // the repository's real workspace manifests, with the declared extraInputs.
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
