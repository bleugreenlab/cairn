use cairn_common::executor_protocol_ledger as ledger;
use cairn_core::config::project_settings::IdentifierRule;
use cairn_core::internal::orchestrator::landing::bind::*;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

fn names(list: &[&str]) -> BTreeSet<String> {
    list.iter().map(|name| (*name).to_string()).collect()
}

const DIR: &str = "src-tauri/turso_migrations";

fn bind(tip: &[&str], target: &[&str], changed: &[(&str, &str)]) -> Result<BindPlan, String> {
    let mut plan = BindPlan::default();
    let changed: Vec<(String, String)> = changed
        .iter()
        .map(|(path, text)| ((*path).to_string(), (*text).to_string()))
        .collect();
    plan_numbered_file(
        "migration",
        DIR,
        4,
        &names(tip),
        &names(target),
        &changed,
        &mut plan,
    )?;
    Ok(plan)
}

#[test]
fn two_next_files_against_one_tip_bind_consecutively_in_lexical_order() {
    let plan = bind(
        &["0283_old.sql", "NEXT_b.sql", "NEXT1_a.sql"],
        &["0283_old.sql"],
        &[],
    )
    .unwrap();
    assert_eq!(
        plan.edits,
        vec![
            FileEdit::Rename {
                from: format!("{DIR}/NEXT1_a.sql"),
                to: format!("{DIR}/0284_a.sql"),
            },
            FileEdit::Rename {
                from: format!("{DIR}/NEXT_b.sql"),
                to: format!("{DIR}/0285_b.sql"),
            },
        ]
    );
}

#[test]
fn back_to_back_landings_take_n_plus_one_then_n_plus_two() {
    let first = bind(&["0283_old.sql", "NEXT_a.sql"], &["0283_old.sql"], &[]).unwrap();
    assert_eq!(first.allocations[0].value, 284);
    let second = bind(
        &["0283_old.sql", "0284_a.sql", "NEXT_b.sql"],
        &["0283_old.sql", "0284_a.sql"],
        &[],
    )
    .unwrap();
    assert_eq!(second.allocations[0].value, 285);
    assert_eq!(second.allocations[0].name, "0285_b");
    assert_eq!(second.allocations[0].provisional, "NEXT_b");
}

#[test]
fn a_hand_numbered_collision_is_rebound_and_its_literals_reported() {
    let plan = bind(
        &["0283_old.sql", "0284_theirs.sql", "0284_mine.sql"],
        &["0283_old.sql", "0284_theirs.sql"],
        &[(
            "src-tauri/os/cairn-db/src/x.rs",
            "let m = \"0284\"; // the version\n",
        )],
    )
    .unwrap();
    assert_eq!(
        plan.edits[0],
        FileEdit::Rename {
            from: format!("{DIR}/0284_mine.sql"),
            to: format!("{DIR}/0285_mine.sql"),
        }
    );
    assert!(
        plan.notes
            .iter()
            .any(|note| note.contains("src-tauri/os/cairn-db/src/x.rs:1")),
        "{:?}",
        plan.notes
    );
}

#[test]
fn a_hand_number_that_is_already_next_is_kept_and_still_recorded() {
    let plan = bind(&["0283_old.sql", "0284_mine.sql"], &["0283_old.sql"], &[]).unwrap();
    assert!(plan.edits.is_empty());
    assert_eq!(plan.allocations.len(), 1);
    assert_eq!(plan.allocations[0].name, "0284_mine");
}

#[test]
fn the_stem_token_is_rewritten_in_every_branch_changed_file() {
    let plan = bind(
        &["0283_old.sql", "NEXT_mine.sql"],
        &["0283_old.sql"],
        &[
            ("docs/notes.md", "see NEXT_mine.sql, not NEXT_mine_two\n"),
            (
                "src-tauri/turso_migrations/NEXT_mine.sql",
                "-- lineage: shared\n-- follows NEXT_mine\nSELECT 1;\n",
            ),
            ("src/untouched.rs", "fn nothing() {}\n"),
        ],
    )
    .unwrap();
    assert_eq!(
        plan.edits,
        vec![
            FileEdit::Rename {
                from: format!("{DIR}/NEXT_mine.sql"),
                to: format!("{DIR}/0284_mine.sql"),
            },
            FileEdit::Rewrite {
                path: "docs/notes.md".into(),
                content: "see 0284_mine.sql, not NEXT_mine_two\n".into(),
            },
            FileEdit::Rewrite {
                path: format!("{DIR}/0284_mine.sql"),
                content: "-- lineage: shared\n-- follows 0284_mine\nSELECT 1;\n".into(),
            },
        ]
    );
}

#[test]
fn a_rust_reference_to_the_stem_is_rewritten_and_not_called_equivalent() {
    let plan = bind(
        &["0283_old.sql", "NEXT_mine.sql"],
        &["0283_old.sql"],
        &[("src/lib.rs", "include_str!(\"../NEXT_mine.sql\");\n")],
    )
    .unwrap();
    assert!(plan.edits.contains(&FileEdit::Rewrite {
        path: "src/lib.rs".into(),
        content: "include_str!(\"../0284_mine.sql\");\n".into(),
    }));
}

#[test]
fn a_provisional_stem_quoted_alone_is_refused_with_every_site() {
    let error = bind(
            &["0327_prev.sql", "NEXT_channel_ambient.sql"],
            &["0327_prev.sql"],
            &[
                (
                    "src-tauri/os/cairn-db/src/storage/migrations.rs",
                    "let head = TURSO_MIGRATIONS\n    .iter()\n    .take_while(|migration| migration.version != \"NEXT_channel_ambient\")\n",
                ),
                (
                    "scripts/lib/migration-check.test.ts",
                    "expect(version).toBe('NEXT_channel_ambient');\n",
                ),
                ("docs/notes.md", "\"NEXT_channel_ambient\" in prose is a reference\n"),
            ],
        )
        .unwrap_err();
    assert!(
        error.contains("src-tauri/os/cairn-db/src/storage/migrations.rs:3"),
        "{error}"
    );
    assert!(
        error.contains("scripts/lib/migration-check.test.ts:1"),
        "{error}"
    );
    assert!(!error.contains("docs/notes.md"), "{error}");
}

#[test]
fn file_references_and_names_still_bind_beside_number_literals() {
    let migrations = "// NEXT_channel_ambient rebuilds two tables\n\
                          include_str!(\"../turso_migrations/NEXT_channel_ambient.sql\");\n\
                          .take_while(|m| m.version != \"0130\")\n\
                          .take_while(|m| m.name != \"channel_ambient\")\n";
    let plan = bind(
        &["0327_prev.sql", "NEXT_channel_ambient.sql"],
        &["0327_prev.sql"],
        &[(
            "src-tauri/os/cairn-db/src/storage/migrations.rs",
            migrations,
        )],
    )
    .unwrap();
    assert!(plan.edits.contains(&FileEdit::Rewrite {
        path: "src-tauri/os/cairn-db/src/storage/migrations.rs".into(),
        content: migrations.replace("NEXT_channel_ambient", "0328_channel_ambient"),
    }));
}

#[test]
fn a_hand_numbered_stem_quoted_alone_is_rewritten() {
    let plan = bind(
        &["0283_old.sql", "0284_theirs.sql", "0284_mine.sql"],
        &["0283_old.sql", "0284_theirs.sql"],
        &[("src/x.rs", "let stem = \"0284_mine\";\n")],
    )
    .unwrap();
    assert!(plan.edits.contains(&FileEdit::Rewrite {
        path: "src/x.rs".into(),
        content: "let stem = \"0285_mine\";\n".into(),
    }));
}

#[test]
fn the_numbered_invariant_refuses_next_a_duplicate_and_a_gap() {
    let target = names(&["0283_old.sql"]);
    assert!(numbered_invariant(
        "m",
        DIR,
        4,
        &names(&["0283_old.sql", "0284_a.sql"]),
        &target
    )
    .is_ok());
    assert!(numbered_invariant(
        "m",
        DIR,
        4,
        &names(&["0283_old.sql", "NEXT_a.sql"]),
        &target
    )
    .unwrap_err()
    .contains("unbound"));
    assert!(numbered_invariant(
        "m",
        DIR,
        4,
        &names(&["0283_old.sql", "0283_a.sql"]),
        &target
    )
    .unwrap_err()
    .contains("would be taken by"));
    assert!(numbered_invariant(
        "m",
        DIR,
        4,
        &names(&["0283_old.sql", "0285_a.sql"]),
        &target
    )
    .unwrap_err()
    .contains("exactly the next numbers"));
}

const PROTOCOL: &str = "src-tauri/os/cairn-common/src/executor_protocol.rs";
const ANCHOR: &str = "EXECUTOR_PROTOCOL_VERSION";
const CONSTANT: &str =
    "pub const EXECUTOR_PROTOCOL_VERSION: u32 = derived::EXECUTOR_PROTOCOL_VERSION;\n";

#[test]
fn a_next_heading_binds_one_above_the_tip() {
    let target = format!("/// Version 157 adds main's.\n{CONSTANT}");
    let tip = format!(
        "/// Version 157 adds main's.\n///\n/// Version NEXT (cairn/5222) adds x.\n{CONSTANT}"
    );
    let mut plan = BindPlan::default();
    plan_version_heading(
        "executor-protocol",
        PROTOCOL,
        ANCHOR,
        &tip,
        &target,
        &mut plan,
    )
    .unwrap();
    let FileEdit::Rewrite { content, .. } = &plan.edits[0] else {
        panic!("a rewrite");
    };
    assert!(content.contains("/// Version 158 (cairn/5222) adds x.\n"));
    assert_eq!(ledger::landed_invariant(content, &target, ANCHOR), Ok(()));
}

#[test]
fn two_next_headings_landing_back_to_back_take_consecutive_versions() {
    let main = format!("/// Version 157 adds main's.\n{CONSTANT}");
    let first =
        format!("/// Version 157 adds main's.\n///\n/// Version NEXT (cairn/1) a.\n{CONSTANT}");
    let mut plan = BindPlan::default();
    plan_version_heading("p", PROTOCOL, ANCHOR, &first, &main, &mut plan).unwrap();
    let FileEdit::Rewrite {
        content: landed, ..
    } = plan.edits[0].clone()
    else {
        panic!("a rewrite");
    };
    let second = landed.replace(
        CONSTANT,
        &format!("///\n/// Version NEXT (cairn/2) b.\n{CONSTANT}"),
    );
    let mut plan = BindPlan::default();
    plan_version_heading("p", PROTOCOL, ANCHOR, &second, &landed, &mut plan).unwrap();
    assert_eq!(plan.allocations[0].value, 159);
}

#[test]
fn a_collided_hand_heading_is_rebound_and_moves_what_the_code_sees() {
    let target = format!("/// Version 157 adds main's.\n{CONSTANT}");
    let tip = format!("/// Version 157 adds main's.\n///\n/// Version 157 adds mine.\n{CONSTANT}");
    let mut plan = BindPlan::default();
    plan_version_heading("p", PROTOCOL, ANCHOR, &tip, &target, &mut plan).unwrap();
    assert_eq!(plan.allocations[0].value, 158);
    assert_eq!(plan.allocations[0].provisional, "Version 157");
}

fn repair(files: &[(&str, &str)]) -> Result<BindPlan, String> {
    let files: BTreeMap<String, String> = files
        .iter()
        .map(|(path, text)| ((*path).to_string(), (*text).to_string()))
        .collect();
    let names = |directory: &str| {
        let prefix = format!("{directory}/");
        Ok(files
            .keys()
            .filter_map(|path| path.strip_prefix(&prefix))
            .filter(|name| !name.contains('/'))
            .map(ToOwned::to_owned)
            .collect())
    };
    let text = |path: &str| Ok(files.get(path).cloned());
    let naming = |tokens: &[String]| {
        let erase: BTreeMap<String, String> = tokens
            .iter()
            .map(|token| (token.clone(), String::new()))
            .collect();
        Ok(files
            .iter()
            .filter(|(_, text)| replace_tokens(text, &erase) != **text)
            .map(|(path, text)| (path.clone(), text.clone()))
            .collect())
    };
    let rules = [
        (
            "migration".to_string(),
            IdentifierRule::NumberedFile {
                directory: DIR.into(),
                width: 4,
            },
        ),
        (
            "executor-protocol".to_string(),
            IdentifierRule::VersionHeading {
                file: PROTOCOL.into(),
                anchor: ANCHOR.into(),
            },
        ),
    ];
    plan_repair_of(
        &rules,
        &TipReader {
            names: &names,
            text: &text,
            naming: &naming,
        },
    )
}

const ROWID_SQL: &str = "CREATE TABLE placements (id INTEGER PRIMARY KEY);\n";

fn protocol(headings: &[&str]) -> String {
    let block = headings
        .iter()
        .map(|heading| format!("/// Version {heading}.\n"))
        .collect::<Vec<_>>()
        .join("///\n");
    format!("{block}{CONSTANT}")
}

#[test]
fn a_tip_carrying_a_next_migration_and_heading_binds_both_in_one_plan() {
    let tip_protocol = protocol(&["157 (cairn/1) a", "NEXT (cairn/8783) b"]);
    let notes = "see NEXT_rowid.sql\n";
    let plan = repair(&[
        (&format!("{DIR}/0283_old.sql"), "SELECT 1;\n"),
        (&format!("{DIR}/NEXT_rowid.sql"), ROWID_SQL),
        ("docs/notes.md", notes),
        (PROTOCOL, &tip_protocol),
    ])
    .unwrap();
    let bound_protocol = tip_protocol.replace("Version NEXT", "Version 158");
    assert_eq!(
        plan.edits,
        vec![
            FileEdit::Rename {
                from: format!("{DIR}/NEXT_rowid.sql"),
                to: format!("{DIR}/0284_rowid.sql"),
            },
            FileEdit::Rewrite {
                path: "docs/notes.md".into(),
                content: "see 0284_rowid.sql\n".into(),
            },
            FileEdit::Rewrite {
                path: PROTOCOL.into(),
                content: bound_protocol.clone(),
            },
        ],
        "the migration is renamed, never rewritten"
    );
    assert_eq!(
        plan.summary(),
        "migration 0284_rowid, executor-protocol 158"
    );
    assert!(plan.commit_message().starts_with(BIND_SUBJECT));

    let repaired = repair(&[
        (&format!("{DIR}/0283_old.sql"), "SELECT 1;\n"),
        (&format!("{DIR}/0284_rowid.sql"), ROWID_SQL),
        ("docs/notes.md", "see 0284_rowid.sql\n"),
        (PROTOCOL, &bound_protocol),
    ])
    .unwrap();
    assert_eq!(
        repaired,
        BindPlan::default(),
        "a repaired tip needs nothing"
    );
}

#[test]
fn a_repair_after_an_in_flight_landing_binds_past_its_numbers() {
    let plan = repair(&[
        (&format!("{DIR}/0283_old.sql"), "SELECT 1;\n"),
        (&format!("{DIR}/0284_landed.sql"), "SELECT 2;\n"),
        (&format!("{DIR}/NEXT_rowid.sql"), ROWID_SQL),
        (
            PROTOCOL,
            &protocol(&["157 a", "158 (cairn/2) landed", "NEXT (cairn/8783) b"]),
        ),
    ])
    .unwrap();
    let values: Vec<(&str, u64)> = plan
        .allocations
        .iter()
        .map(|allocation| (allocation.kind.as_str(), allocation.value))
        .collect();
    assert_eq!(values, [("migration", 285), ("executor-protocol", 159)]);
    assert_eq!(plan.allocations[0].provisional, "NEXT_rowid");
}

#[test]
fn the_git_reader_plans_what_the_jj_reader_plans() {
    use cairn_core_base::jj::testing::{git, git_stdout, init_project};
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let root = tempfile::tempdir().unwrap();
    let repo = root.path().join("repo");
    std::fs::create_dir_all(repo.join(DIR)).unwrap();
    std::fs::create_dir_all(repo.join("src-tauri/os/cairn-common/src")).unwrap();
    std::fs::create_dir_all(repo.join("docs")).unwrap();
    init_project(&repo);
    std::fs::write(repo.join(DIR).join("0283_old.sql"), "SELECT 1;\n").unwrap();
    std::fs::write(
        repo.join(PROTOCOL),
        format!("/// Version 157 adds main's.\n{CONSTANT}"),
    )
    .unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-q", "-m", "target"]);
    let target = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "-q", "-b", "agent"]);
    std::fs::write(repo.join(DIR).join("NEXT_b.sql"), "SELECT 2;\n").unwrap();
    std::fs::write(repo.join(DIR).join("NEXT_a.sql"), "-- before NEXT_b\n").unwrap();
    std::fs::write(repo.join("docs/notes.md"), "see NEXT_a.sql\n").unwrap();
    std::fs::write(
        repo.join(PROTOCOL),
        format!("/// Version 157 adds main's.\n///\n/// Version NEXT (cairn/1) x.\n{CONSTANT}"),
    )
    .unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-q", "-m", "agent"]);
    let tip = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "-q", "main"]);

    let config_dir = root.path().join("config");
    std::fs::create_dir_all(&config_dir).unwrap();
    let jj = cairn_core_base::jj::environment(&bin, &config_dir);
    let store = cairn_core_base::jj::project_store_dir(&config_dir, &repo);
    cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();

    let rules = vec![
        (
            "migration".to_string(),
            IdentifierRule::NumberedFile {
                directory: DIR.into(),
                width: 4,
            },
        ),
        (
            "executor-protocol".to_string(),
            IdentifierRule::VersionHeading {
                file: PROTOCOL.into(),
                anchor: ANCHOR.into(),
            },
        ),
    ];
    let through_jj = plan_between(
        &JjBindTrees {
            jj: &jj,
            store: &store,
        },
        &target,
        &tip,
        &rules,
    )
    .unwrap();
    let git_dir = repo.join(".git");
    let through_git =
        plan_between(&GitBindTrees { git_dir: &git_dir }, &target, &tip, &rules).unwrap();
    assert_eq!(through_git, through_jj);
    let values: Vec<(&str, u64)> = through_git
        .allocations
        .iter()
        .map(|allocation| (allocation.name.as_str(), allocation.value))
        .collect();
    assert_eq!(
        values,
        [("0284_a", 284), ("0285_b", 285), ("Version 158", 158)]
    );
    assert!(through_git.edits.contains(&FileEdit::Rewrite {
        path: "docs/notes.md".into(),
        content: "see 0284_a.sql\n".into(),
    }));
}

#[test]
fn whole_tokens_only() {
    let substitutions = BTreeMap::from([("NEXT_a".to_string(), "0284_a".to_string())]);
    assert_eq!(
        replace_tokens("NEXT_a NEXT_a_b xNEXT_a \"NEXT_a.sql\"", &substitutions),
        "0284_a NEXT_a_b xNEXT_a \"0284_a.sql\""
    );
}
