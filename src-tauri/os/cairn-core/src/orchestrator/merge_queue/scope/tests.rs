use std::sync::atomic::{AtomicUsize, Ordering};

use cairn_domain::merge_queue::MergeQueueSelection;

use super::*;
use crate::execution::inputs::fixtures::TreeFixture;

const CONFIG: &str = r#"
mergeQueue:
  barriers: [src-tauri/Cargo.lock, .cairn/config.yaml]
landing:
  identifiers:
    migration: { kind: numbered-file, directory: src-tauri/turso_migrations }
checks:
  typecheck:
    command: bunx tsc
    impact: ["src/**", "packages/**"]
    mergeQueue: { lane: fast }
  rust-tests:
    command: bun run test:rust {changedFiles}
    impact: ["src-tauri/**"]
    mergeQueue: { lane: heavy }
  windows-check:
    command: cargo check
    impact: ["src-tauri/**"]
    executor: { os: windows }
    verdictPlatforms: [windows]
    mergeQueue:
      lane: heavy
      platform: { os: windows, paths: ["src-tauri/src/**"], cfg: true }
  docs-lint:
    command: bun run docs
    impact: ["docs/**"]
"#;

fn config(content: &str) -> ScopeConfig {
    ScopeConfig::from_settings(parse_project_settings(content).unwrap().0)
}

fn tree(files: &[(&str, &str)]) -> TreeFixture {
    files
        .iter()
        .fold(TreeFixture::new(), |tree, (path, content)| {
            tree.file(path, content)
        })
}

fn change(path: &str, status: &str) -> GraphFileChange {
    GraphFileChange {
        path: path.into(),
        previous_path: None,
        status: status.into(),
        additions: 0,
        deletions: 0,
    }
}

fn rename(from: &str, to: &str) -> GraphFileChange {
    GraphFileChange {
        previous_path: Some(from.into()),
        ..change(to, "renamed")
    }
}

fn classify_with(
    base: &[(&str, &str)],
    candidate: &[(&str, &str)],
    changes: &[GraphFileChange],
    base_config: Option<&ScopeConfig>,
    candidate_config: Option<&ScopeConfig>,
) -> CandidateScope {
    let (base_tree, candidate_tree) = (tree(base), tree(candidate));
    let (base_entries, candidate_entries) = (base_tree.entries(), candidate_tree.entries());
    classify_sides(
        &ScopeSide {
            config: base_config,
            entries: &base_entries,
            blobs: &base_tree,
        },
        &ScopeSide {
            config: candidate_config,
            entries: &candidate_entries,
            blobs: &candidate_tree,
        },
        changes,
    )
}

/// One file edited from `before` to `after`, under [`CONFIG`] on both sides.
fn classify_edit(path: &str, before: &str, after: &str) -> CandidateScope {
    let config = config(CONFIG);
    classify_with(
        &[(path, before)],
        &[(path, after)],
        &[change(path, "modified")],
        Some(&config),
        Some(&config),
    )
}

fn lane_keys(scope: &CandidateScope) -> Vec<String> {
    scope.lanes.iter().map(ScopedLane::lane_key).collect()
}

#[test]
fn a_typecheck_only_change_runs_in_pool_m() {
    let scope = classify_edit("src/app.ts", "let a = 1;\n", "let a = 2;\n");
    assert_eq!(scope.pool, Some(Pool::M));
    assert_eq!(lane_keys(&scope), ["typecheck"]);
    assert_eq!(scope.proof, LaneProof::Proven);
    assert!(!scope.all_scope_barrier);
}

#[test]
fn an_ungated_rust_change_runs_in_pool_h_without_a_platform_lane() {
    let scope = classify_edit(
        "src-tauri/os/x/src/lib.rs",
        "pub fn a() -> u32 {\n    1\n}\n",
        "pub fn a() -> u32 {\n    2\n}\n",
    );
    assert_eq!(scope.pool, Some(Pool::H));
    assert_eq!(lane_keys(&scope), ["rust-tests"]);
}

#[test]
fn a_non_rust_file_rust_tests_read_runs_in_pool_h() {
    for path in [
        "src-tauri/packs/core/agents/build.md",
        "src-tauri/turso_migrations/0001_a.sql",
    ] {
        let scope = classify_edit(path, "a\n", "b\n");
        assert_eq!(scope.pool, Some(Pool::H), "{path}");
        assert_eq!(lane_keys(&scope), ["rust-tests"], "{path}");
    }
}

#[test]
fn an_unresolved_selector_or_an_unreadable_config_proves_no_pool() {
    let unknown = config(&CONFIG.replace(
        "impact: [\"src-tauri/**\"]\n    mergeQueue: { lane: heavy }",
        "scope: \"rust:no-such-crate\"\n    mergeQueue: { lane: heavy }",
    ));
    let edit = [("src/app.ts", "a\n")];
    let scope = classify_with(
        &edit,
        &[("src/app.ts", "b\n")],
        &[change("src/app.ts", "modified")],
        Some(&unknown),
        Some(&unknown),
    );
    assert_eq!(scope.pool, None);
    assert!(matches!(scope.proof, LaneProof::Unproven { .. }));
    // A pool-less head is never Pool M.
    assert_eq!(scope.entry_scope().pool(), Pool::H);

    let readable = config(CONFIG);
    let scope = classify_with(
        &edit,
        &[("src/app.ts", "b\n")],
        &[change("src/app.ts", "modified")],
        Some(&readable),
        None,
    );
    assert_eq!(scope.pool, None);
    assert!(scope.all_scope_barrier);
}

#[test]
fn a_rename_out_of_a_heavy_scope_and_a_deletion_still_apply_it() {
    let config = config(CONFIG);
    let moved = "pub fn a() {}\n";
    let scope = classify_with(
        &[
            ("src-tauri/a.rs", moved),
            ("src-tauri/b.rs", "pub fn b() {}\n"),
        ],
        &[("docs/a.rs", moved)],
        &[
            rename("src-tauri/a.rs", "docs/a.rs"),
            change("src-tauri/b.rs", "deleted"),
        ],
        Some(&config),
        Some(&config),
    );
    assert_eq!(scope.pool, Some(Pool::H));
    assert_eq!(lane_keys(&scope), ["rust-tests"]);
}

#[test]
fn a_candidate_config_cannot_waive_a_lane_its_base_requires() {
    let base = config(CONFIG);
    let candidate = config(&CONFIG.replace("    mergeQueue: { lane: heavy }\n", ""));
    let path = "src-tauri/os/x/src/lib.rs";
    let scope = classify_with(
        &[(path, "pub fn a() {}\n")],
        &[(path, "pub fn b() {}\n")],
        &[change(path, "modified")],
        Some(&base),
        Some(&candidate),
    );
    assert_eq!(lane_keys(&scope), ["rust-tests"]);
    assert!(
        scope.all_scope_barrier,
        "a checks contract change runs alone"
    );
}

#[test]
fn a_candidate_cannot_weaken_a_lane_both_sides_declare() {
    let base = config(&CONFIG.replace(
        "    mergeQueue: { lane: heavy }\n",
        "    mergeQueue: { lane: heavy, selection: full }\n",
    ));
    let path = "src-tauri/os/x/src/lib.rs";
    for weaker in ["{ lane: heavy }", "{ lane: fast }"] {
        let candidate = config(&CONFIG.replace(
            "    mergeQueue: { lane: heavy }\n",
            &format!("    mergeQueue: {weaker}\n"),
        ));
        let scope = classify_with(
            &[(path, "pub fn a() {}\n")],
            &[(path, "pub fn b() {}\n")],
            &[change(path, "modified")],
            Some(&base),
            Some(&candidate),
        );
        assert_eq!(
            scope.lanes,
            [ScopedLane {
                suite: "rust-tests".into(),
                role: MergeQueueLaneRole::Heavy,
                selection: Some(MergeQueueSelection::Full),
                platform: None,
            }],
            "{weaker}"
        );
        assert_eq!(scope.pool, Some(Pool::H), "{weaker}");
    }
}

#[test]
fn a_platform_path_outside_the_lanes_inputs_still_triggers_it() {
    let outside = config(&CONFIG.replace(
        "paths: [\"src-tauri/src/**\"]",
        "paths: [\"rust-toolchain.toml\"]",
    ));
    let windows = "windows-check@windows".to_string();
    let edited = classify_with(
        &[("rust-toolchain.toml", "a\n")],
        &[("rust-toolchain.toml", "b\n")],
        &[change("rust-toolchain.toml", "modified")],
        Some(&outside),
        Some(&outside),
    );
    assert_eq!(lane_keys(&edited), std::slice::from_ref(&windows));
    let renamed = classify_with(
        &[("rust-toolchain.toml", "a\n")],
        &[("toolchain.old", "a\n")],
        &[rename("rust-toolchain.toml", "toolchain.old")],
        Some(&outside),
        Some(&outside),
    );
    assert_eq!(lane_keys(&renamed), [windows]);
}

#[test]
fn each_barrier_path_runs_alone() {
    for path in ["src-tauri/Cargo.lock", ".cairn/config.yaml"] {
        assert!(
            classify_edit(path, "a\n", "b\n").all_scope_barrier,
            "{path}"
        );
    }
    assert!(!classify_edit("src-tauri/os/x/Cargo.lock", "a\n", "b\n").all_scope_barrier);
}

#[test]
fn a_docs_only_change_needs_no_lanes() {
    let scope = classify_edit("docs/checks.md", "a\n", "b\n");
    assert_eq!(scope.proof, LaneProof::NoLanes);
    assert!(scope.lanes.is_empty());
    assert_eq!(scope.pool, Some(Pool::M));
}

#[test]
fn a_platform_lane_runs_for_its_paths_its_gated_code_and_its_gated_files() {
    let windows = "windows-check@windows";
    let by_path = classify_edit("src-tauri/src/main.rs", "fn main() {}\n", "fn main() { }\n");
    assert!(lane_keys(&by_path).contains(&windows.to_string()));

    let by_gate = classify_edit(
        "src-tauri/os/x/src/lib.rs",
        "#[cfg(windows)]\nfn w() -> u32 {\n    1\n}\n",
        "#[cfg(windows)]\nfn w() -> u32 {\n    2\n}\n",
    );
    assert!(lane_keys(&by_gate).contains(&windows.to_string()));

    let config = config(CONFIG);
    let crate_files = |win: &'static str| {
        vec![
            ("src-tauri/os/x/Cargo.toml", "[package]\nname = \"x\"\n"),
            (
                "src-tauri/os/x/src/lib.rs",
                "#[cfg(windows)]\nmod win;\nmod any;\n",
            ),
            ("src-tauri/os/x/src/win.rs", win),
            ("src-tauri/os/x/src/any.rs", "pub fn any() {}\n"),
        ]
    };
    let by_module = classify_with(
        &crate_files("pub fn w() {}\n"),
        &crate_files("pub fn w() { }\n"),
        &[change("src-tauri/os/x/src/win.rs", "modified")],
        Some(&config),
        Some(&config),
    );
    assert!(lane_keys(&by_module).contains(&windows.to_string()));

    let mut ungated = crate_files("pub fn w() {}\n");
    ungated[3].1 = "pub fn any() { }\n";
    let not_gated = classify_with(
        &crate_files("pub fn w() {}\n"),
        &ungated,
        &[change("src-tauri/os/x/src/any.rs", "modified")],
        Some(&config),
        Some(&config),
    );
    assert_eq!(lane_keys(&not_gated), ["rust-tests"]);
}

#[test]
fn a_change_to_a_numbered_directory_names_its_identifier_rule() {
    let config = config(CONFIG);
    let path = "src-tauri/turso_migrations/NEXT_x.sql";
    let scope = classify_with(
        &[],
        &[(path, "SELECT 1;\n")],
        &[change(path, "added")],
        Some(&config),
        Some(&config),
    );
    assert_eq!(
        scope.identifier_rules,
        BTreeSet::from(["migration".to_string()])
    );
    assert_eq!(scope.entry_scope().identifier_rules, scope.identifier_rules);
}

#[test]
fn git_classification_pairs_a_rename_and_reads_its_old_path() {
    use crate::orchestrator::merge_queue::test_repo::Repo;
    let repo = Repo::new();
    let body = "pub fn moved() -> u32 {\n    1\n}\n";
    let base = repo.commit_files(&[("src-tauri/a.rs", Some(body)), ("README.md", Some("r\n"))]);
    let candidate = repo.commit_files(&[("src-tauri/a.rs", None), ("docs/a.rs", Some(body))]);
    let changes = changes_between(&repo.git_dir(), &base, &candidate).unwrap();
    assert_eq!(changes, [rename("src-tauri/a.rs", "docs/a.rs")]);
    let config = config(CONFIG);
    let scope = classify(
        &repo.git_dir(),
        &base,
        &candidate,
        Some(&config),
        Some(&config),
    )
    .unwrap();
    assert_eq!(lane_keys(&scope), ["rust-tests"]);
    let git_dir = repo.git_dir();
    let tree = GitTree::read(&git_dir, &candidate).unwrap();
    assert_eq!(tree.text("docs/a.rs"), Ok(Some(body.to_string())));
    assert_eq!(tree.text("src-tauri/a.rs"), Ok(None));
}

fn cfg_only_config() -> ScopeConfig {
    let mut yaml = String::from("checks:\n");
    for os in ["windows", "macos", "linux"] {
        yaml.push_str(&format!(
            "  cfg-{os}:\n    command: cargo check\n    impact: ['**/*.rs']\n    executor: {{ os: {os} }}\n    verdictPlatforms: [{os}]\n    mergeQueue: {{ lane: heavy, platform: {{ os: {os}, cfg: true }} }}\n"
        ));
    }
    let config = config(&yaml);
    assert_eq!(config.queue_check_names().len(), 3);
    config
}

#[test]
fn platform_lanes_resolve_sibling_modules_per_tree_and_fail_closed() {
    const ROOT: &str = "os/first/src/lib.rs";
    const OTHER_ROOT: &str = "os/other-crate/src/lib.rs";
    const HELPER: &str = "os/other-crate/tests/support/helper.rs";
    const REL: &str = "../../other-crate/tests/support/helper.rs";
    const OLD: &str = "fn common() {}\n";
    const NEW: &str = "fn common() {}\n#[cfg(target_os = \"linux\")]\nfn linux_only() {}\n";

    struct Blobs {
        files: HashMap<String, Vec<u8>>,
        helper_reads: AtomicUsize,
        fail: bool,
    }

    impl BlobReader for Blobs {
        fn read(&self, ids: &[&str]) -> Result<HashMap<String, Vec<u8>>, String> {
            if ids.contains(&HELPER) {
                self.helper_reads.fetch_add(1, Ordering::Relaxed);
                if self.fail {
                    return Err("failed to read helper blob".into());
                }
            }
            Ok(ids
                .iter()
                .filter_map(|id| Some((id.to_string(), self.files.get(*id)?.clone())))
                .collect())
        }
    }

    let fixture = |source: &str, target: &str, helper: Option<&[u8]>, fail| {
        let conditional = if fail || target == "optional.rs" || helper == Some(&[255][..]) {
            "#[cfg(test)]\n"
        } else {
            ""
        };
        let boundary = format!("{conditional}#[path = r\"{target}\"]\nmod helper;\n");
        let mut files: HashMap<String, Vec<u8>> = [
            (ROOT, source),
            (OTHER_ROOT, source),
            ("os/first/Cargo.toml", ""),
            ("os/other-crate/Cargo.toml", ""),
            ("os/first/tests/one.rs", boundary.as_str()),
            ("os/first/tests/two.rs", boundary.as_str()),
            ("os/first/tests/support/decoy.rs", ""),
        ]
        .into_iter()
        .map(|(path, text)| (path.into(), text.as_bytes().to_vec()))
        .collect();
        if let Some(bytes) = helper {
            let path = if target == "support/decoy.rs" {
                "os/first/tests/support/decoy.rs"
            } else {
                HELPER
            };
            files.insert(path.into(), bytes.to_vec());
        }
        let mut entries: Vec<_> = files
            .keys()
            .map(|path| (path.clone(), path.clone()))
            .collect();
        entries.sort();
        (
            entries,
            Blobs {
                files,
                helper_reads: AtomicUsize::new(0),
                fail,
            },
        )
    };
    let config = cfg_only_config();
    let run = |target, helper, fail| {
        let (old_entries, old_blobs) = fixture(OLD, REL, Some(b""), false);
        let (new_entries, new_blobs) = fixture(NEW, target, helper, fail);
        let scope = classify_sides(
            &ScopeSide {
                config: Some(&config),
                entries: &old_entries,
                blobs: &old_blobs,
            },
            &ScopeSide {
                config: Some(&config),
                entries: &new_entries,
                blobs: &new_blobs,
            },
            &[change(ROOT, "modified"), change(OTHER_ROOT, "modified")],
        );
        (
            lane_keys(&scope),
            old_blobs.helper_reads.load(Ordering::Relaxed),
            new_blobs.helper_reads.load(Ordering::Relaxed),
        )
    };

    assert_eq!(
        run(REL, Some(b""), false),
        (vec!["cfg-linux@linux".into()], 1, 1)
    );
    assert_eq!(
        run("optional.rs", None, false),
        (vec!["cfg-linux@linux".into()], 1, 0)
    );
    for (target, helper, fail, reads) in [
        (REL, None, false, 0),
        ("../../../../escape.rs", None, false, 0),
        ("/support/decoy.rs", None, false, 0),
        (r"\decoy.rs", None, false, 0),
        ("C:decoy.rs", None, false, 0),
        (REL, Some(&b""[..]), true, 1),
        (REL, Some(&[255][..]), false, 1),
        ("support/decoy.rs", Some(&[255][..]), false, 0),
    ] {
        assert_eq!(
            run(target, helper, fail),
            (
                vec![
                    "cfg-linux@linux".into(),
                    "cfg-macos@macos".into(),
                    "cfg-windows@windows".into()
                ],
                1,
                reads
            ),
            "{target}"
        );
    }
}

#[test]
fn protected_verification_changes_are_high_risk() {
    let config = config(CONFIG);
    for changed in [
        change("src-tauri/verification-specs/tests/specs.rs", "modified"),
        change("src-tauri/verification-specs/spec-manifest.toml", "deleted"),
        rename("src-tauri/verification-specs/a.rs", "elsewhere.rs"),
        rename("elsewhere.rs", "src-tauri/verification-specs/a.rs"),
    ] {
        assert!(classify_with(&[], &[], &[changed], Some(&config), Some(&config)).protected_risk);
    }
    assert!(
        !classify_with(
            &[],
            &[],
            &[change(
                "src-tauri/verification-specs-neighbor/a.rs",
                "modified"
            )],
            Some(&config),
            Some(&config),
        )
        .protected_risk
    );
}
