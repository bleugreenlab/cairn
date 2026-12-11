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

/// cairn/6374: lint is not base-relative, but its command subtracts the
/// base finding set it is shipped, so its verdict at one tree differs by
/// base. Its key names that set: two bases with different recorded sets,
/// and a base whose set is unrecorded against one that recorded none, are
/// different questions. A run shipped no set keys as the base's own
/// whole-tree row does, which is the row the baseline lookup names.
#[test]
fn a_base_subtracting_key_names_the_finding_set_it_is_shipped() {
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
    let unrecorded = shipped(None);

    for set in [&base_a, &unrecorded] {
        assert_ne!(
            key_shipping(&changed, Some(set)),
            key_shipping(&changed, None),
            "a shipped set is never the whole-tree question"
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

    // The set decides the verdict; where it was read from only labels the
    // report, and lint does not read the change.
    let relabeled = LintBaselines::of([(
        "lint",
        LintBaselineTransport {
            base: "agent/parent".to_string(),
            commit: "base-c".to_string(),
            tree: "tree-c".to_string(),
            input_hash: "input-c".to_string(),
            ..entry(Some(&["F"]))
        },
    )]);
    assert_eq!(
        key_shipping(&changed, Some(&base_a)),
        key_shipping(&[change("src/Other.tsx")], Some(&relabeled)),
    );
    assert_eq!(
        key_shipping(&changed, Some(&shipped(Some(&["F", "G"])))),
        key_shipping(&changed, Some(&shipped(Some(&["G", "F"])))),
        "a set, in any order"
    );
    assert_ne!(
        key_shipping(&changed, Some(&shipped(Some(&["F"])))),
        key_shipping(&changed, Some(&shipped(Some(&["F", "F"])))),
        "identical findings in one file are counted, so the multiset is the set"
    );

    // A check that subtracts nothing never reads the set.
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
/// both lanes' sets in one document, and each lane's key folds its own entry
/// and never the other's: an eslint baseline arriving moves no rust-lint key.
/// Like lint, rust-lint is not base-relative, so the change never enters it.
#[test]
fn a_rust_lint_key_folds_its_own_finding_set_and_never_eslints() {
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
    let both = |eslint: Option<&[&str]>, clippy: Option<&[&str]>| {
        LintBaselines::of([("lint", entry(eslint)), ("rust-lint", entry(clippy))])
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

    assert_eq!(
        key_shipping(&changed, Some(&both(None, Some(clippy)))),
        key_shipping(
            &changed,
            Some(&both(Some(&["eslint|r|src/a.tsx|m"]), Some(clippy)))
        ),
        "eslint's set is not rust-lint's question"
    );
    assert_ne!(
        key_shipping(&changed, Some(&both(None, Some(clippy)))),
        key_shipping(&changed, Some(&both(None, Some(&[])))),
        "its own set is"
    );
    assert_ne!(
        key_shipping(&changed, Some(&both(None, None))),
        key_shipping(&changed, Some(&both(None, Some(&[])))),
        "an unrecorded base is not a clean one"
    );
    assert_eq!(
        key_shipping(&changed, Some(&both(None, Some(clippy)))),
        key_shipping(
            &[change("src-tauri/os/cairn-core/src/other.rs")],
            Some(&both(None, Some(clippy)))
        ),
        "not base-relative: the change does not enter the key"
    );
    assert_eq!(
        key_shipping(&changed, None),
        key("rust-lint", &rust_lint, ChangeBasis::Unknown),
        "shipping no set keys as the base's own whole-tree row, which the lookup names"
    );
}
