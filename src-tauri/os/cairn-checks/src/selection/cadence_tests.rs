use super::*;
use crate::check_identity::check_result_key;
use crate::inputs::TreeSnapshot;
use cairn_config::project_settings::CheckResourceClass;
use cairn_config::project_source::ConfigRevision;

fn inputs(checks: &HashMap<String, CheckCommand>) -> ResolvedInputs {
    ResolvedInputs::resolve(checks, &HashMap::new(), &TreeSnapshot::empty())
}

fn inputs_for(name: &str, check: &CheckCommand) -> ResolvedInputs {
    inputs(&HashMap::from([(name.to_string(), check.clone())]))
}

fn selector(check: &CheckCommand) -> InputSelector {
    crate::inputs::resolve_one(check, &HashMap::new(), &TreeSnapshot::empty())
}

fn check(command: &str, impact: Option<&[&str]>, when: CheckWhen) -> CheckCommand {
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

fn change(path: &str) -> GraphFileChange {
    GraphFileChange {
        path: path.to_string(),
        previous_path: None,
        status: "modified".to_string(),
        additions: 1,
        deletions: 0,
    }
}

fn cache_entry(check_name: &str, tree_hash: &str, passed: bool) -> CheckResultCacheEntry {
    CheckResultCacheEntry {
        source_observation_id: None,
        source_observation_evicted: false,
        project_id: "project-a".to_string(),
        tree_hash: tree_hash.to_string(),
        input_hash: format!("input-{tree_hash}"),
        check_name: check_name.to_string(),
        exit_code: if passed { 0 } else { 1 },
        passed,
        output_tail: String::new(),
        duration_ms: 1,
        ran_at: 1,
        target_results_json: None,
        job_id: None,
        cached: None,
        failure_kind: None,
        infra_failure_streak: 0,
        executor_id: None,
        executor_device_id: None,
        executor_connection_generation: None,
        executor_cell_id: None,
        executor_lease_epoch: None,
        executor_started_at_unix_ms: None,
        executor_finished_at_unix_ms: None,
        toolchain_fingerprint: None,
        defined_by_commit_sha: Some(format!("commit-{tree_hash}")),
        governing_revision: Some(ConfigRevision::InTreeCommit(format!("commit-{tree_hash}"))),
    }
}

#[test]
fn tree_entry_delta_reports_added_changed_removed_under_impact_globs() {
    let baseline = vec![
        ("src/a.ts".to_string(), "a1".to_string()),
        ("src/b.ts".to_string(), "b1".to_string()),
        ("src/removed.ts".to_string(), "r1".to_string()),
        ("docs/ignored.md".to_string(), "d1".to_string()),
    ];
    let current = vec![
        ("src/a.ts".to_string(), "a2".to_string()),
        ("src/b.ts".to_string(), "b1".to_string()),
        ("src/added.ts".to_string(), "n1".to_string()),
        ("docs/ignored.md".to_string(), "d2".to_string()),
    ];
    let impact = vec!["src/**".to_string()];

    let delta =
        diff_tree_entries_for_selector(&baseline, &current, &InputSelector::from_globs(&impact));
    let observed: Vec<(&str, &str)> = delta
        .iter()
        .map(|change| (change.path.as_str(), change.status.as_str()))
        .collect();
    assert_eq!(
        observed,
        vec![
            ("src/a.ts", "modified"),
            ("src/added.ts", "added"),
            ("src/removed.ts", "deleted"),
        ]
    );
}

const TEST_PLATFORM: &str = "test-platform";
const TEST_TOOLCHAIN: &str = "test-toolchain";

fn cache_entry_under(
    check_name: &str,
    tree_hash: &str,
    passed: bool,
    check: &CheckCommand,
    baseline_entries: &[(String, String)],
) -> CheckResultCacheEntry {
    let mut entry = cache_entry(check_name, tree_hash, passed);
    entry.input_hash = check_result_key(
        check,
        &selector(check),
        Some(baseline_entries),
        tree_hash,
        TEST_PLATFORM,
        TEST_TOOLCHAIN,
        CheckChange::unknown("test"),
    );
    entry
}

fn delta_for(
    row: Option<&CheckResultCacheEntry>,
    baseline: Option<&[(String, String)]>,
    current: Option<&[(String, String)]>,
    check: &CheckCommand,
    cumulative: &[GraphFileChange],
) -> Vec<GraphFileChange> {
    baseline_delta_changed_files(
        row,
        baseline,
        current,
        check,
        None,
        &selector(check),
        &selector(check),
        TEST_PLATFORM,
        TEST_TOOLCHAIN,
        cumulative,
    )
}

#[test]
fn a_baseline_keyed_by_its_range_command_anchors_only_when_that_command_is_known() {
    let baseline = vec![("src/a.ts".to_string(), "a1".to_string())];
    let current = vec![
        ("src/a.ts".to_string(), "a1".to_string()),
        ("src/b.ts".to_string(), "b1".to_string()),
    ];
    let frontend = check(
        "bunx vitest related {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let cumulative = vec![change("src/a.ts"), change("src/b.ts")];
    let ran = "bunx vitest related src/a.ts";
    let mut passing = cache_entry("frontend", "tree-a", true);
    passing.input_hash = check_result_key_for_executed_command(
        &frontend,
        ran,
        &selector(&frontend),
        Some(&baseline),
        "tree-a",
        TEST_PLATFORM,
        TEST_TOOLCHAIN,
        CheckChange::unknown("frontend"),
    );
    let selected = |baseline_command| {
        baseline_delta_changed_files(
            Some(&passing),
            Some(&baseline),
            Some(&current),
            &frontend,
            baseline_command,
            &selector(&frontend),
            &selector(&frontend),
            TEST_PLATFORM,
            TEST_TOOLCHAIN,
            &cumulative,
        )
        .into_iter()
        .map(|change| change.path)
        .collect::<Vec<_>>()
    };
    assert_eq!(selected(Some(ran)), ["src/b.ts"]);
    for unproven in [None, Some("bunx vitest related src/other.ts")] {
        assert_eq!(selected(unproven), ["src/a.ts", "src/b.ts"], "{unproven:?}");
    }
}

#[test]
fn baseline_decision_uses_delta_only_from_passing_baseline() {
    let baseline = vec![("src/a.ts".to_string(), "a1".to_string())];
    let current = vec![
        ("src/a.ts".to_string(), "a1".to_string()),
        ("src/b.ts".to_string(), "b1".to_string()),
    ];
    let frontend = check(
        "bunx vitest related {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let cumulative = vec![change("src/a.ts"), change("src/b.ts")];
    let passing = cache_entry_under("frontend", "tree-a", true, &frontend, &baseline);
    let failing = cache_entry_under("frontend", "tree-a", false, &frontend, &baseline);

    let narrowed = delta_for(
        Some(&passing),
        Some(&baseline),
        Some(&current),
        &frontend,
        &cumulative,
    );
    assert_eq!(
        narrowed.iter().map(|c| c.path.as_str()).collect::<Vec<_>>(),
        vec!["src/b.ts"]
    );

    let from_fail = delta_for(
        Some(&failing),
        Some(&baseline),
        Some(&current),
        &frontend,
        &cumulative,
    );
    assert_eq!(from_fail, cumulative);

    let from_missing = delta_for(
        None,
        Some(&baseline),
        Some(&current),
        &frontend,
        &cumulative,
    );
    assert_eq!(from_missing, cumulative);
}

#[test]
fn baseline_decision_falls_back_to_cumulative_on_empty_or_uncertain_delta() {
    let entries = vec![("src/a.ts".to_string(), "a1".to_string())];
    let frontend = check(
        "bunx vitest related {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let cumulative = vec![change("src/a.ts")];
    let passing = cache_entry_under("frontend", "tree-a", true, &frontend, &entries);

    let empty_delta = delta_for(
        Some(&passing),
        Some(&entries),
        Some(&entries),
        &frontend,
        &cumulative,
    );
    assert_eq!(empty_delta, cumulative);

    let unreadable_current =
        delta_for(Some(&passing), Some(&entries), None, &frontend, &cumulative);
    assert_eq!(unreadable_current, cumulative);
}

#[test]
fn widened_impact_discards_a_baseline_that_never_covered_the_new_glob() {
    let baseline = vec![
        ("packages/ui/x.ts".to_string(), "x1".to_string()),
        ("src/a.ts".to_string(), "a1".to_string()),
    ];
    let narrow = check(
        "bunx vitest related {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let green = cache_entry_under("frontend", "tree-a", true, &narrow, &baseline);

    let widened = check(
        "bunx vitest related {changedFiles}",
        Some(&["src/**", "packages/ui/**"]),
        CheckWhen::Write,
    );
    let current = vec![
        ("packages/ui/x.ts".to_string(), "x1".to_string()),
        ("src/a.ts".to_string(), "a1".to_string()),
        ("src/b.ts".to_string(), "b1".to_string()),
    ];
    let cumulative = vec![
        change("packages/ui/x.ts"),
        change("src/a.ts"),
        change("src/b.ts"),
    ];

    let selected = delta_for(
        Some(&green),
        Some(&baseline),
        Some(&current),
        &widened,
        &cumulative,
    );

    assert_eq!(
        selected, cumulative,
        "a baseline written under narrower impact must not anchor narrowing"
    );
}

#[test]
fn changed_command_discards_the_baseline() {
    let baseline = vec![("src/a.ts".to_string(), "a1".to_string())];
    let current = vec![
        ("src/a.ts".to_string(), "a1".to_string()),
        ("src/b.ts".to_string(), "b1".to_string()),
    ];
    let before = check(
        "bunx vitest related {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let after = check(
        "bunx vitest related --reporter=json {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let green = cache_entry_under("frontend", "tree-a", true, &before, &baseline);
    let cumulative = vec![change("src/a.ts"), change("src/b.ts")];

    let selected = delta_for(
        Some(&green),
        Some(&baseline),
        Some(&current),
        &after,
        &cumulative,
    );
    assert_eq!(selected, cumulative);
}

#[test]
fn passing_baseline_delta_replans_changed_files_selector_to_new_file_only() {
    let baseline = vec![("src/f1.ts".to_string(), "f1-a".to_string())];
    let current = vec![
        ("src/f1.ts".to_string(), "f1-a".to_string()),
        ("src/f2.ts".to_string(), "f2-b".to_string()),
    ];
    let check = check(
        "bunx vitest related --reporter=json {changedFiles}",
        Some(&["src/**"]),
        CheckWhen::Write,
    );
    let cumulative = vec![change("src/f1.ts"), change("src/f2.ts")];
    let passing = cache_entry_under("frontend", "tree-a", true, &check, &baseline);
    let selected = delta_for(
        Some(&passing),
        Some(&baseline),
        Some(&current),
        &check,
        &cumulative,
    );

    let plan = replan_one_check(
        "frontend",
        &check,
        &inputs_for("frontend", &check),
        &selected,
        "",
    )
    .unwrap();
    assert_eq!(
        plan.command,
        "bunx vitest related --reporter=json src/f2.ts"
    );
    assert_eq!(plan.scope, CheckScope::Partial);
}

fn cadence_checks() -> HashMap<String, CheckCommand> {
    let mut checks = HashMap::new();
    checks.insert(
        "w".to_string(),
        check("run-w", Some(&["src/**"]), CheckWhen::Write),
    );
    checks.insert(
        "r".to_string(),
        check("run-r", Some(&["src/**"]), CheckWhen::Review),
    );
    checks.insert(
        "h".to_string(),
        check("run-h", Some(&["src/**"]), CheckWhen::Handoff),
    );
    checks.insert(
        "m".to_string(),
        check("run-m", Some(&["src/**"]), CheckWhen::Main),
    );
    checks
}

#[test]
fn no_branch_wave_runs_a_main_only_check() {
    let checks = cadence_checks();
    let changed = [change("src/App.tsx")];
    let write: Vec<String> = applicable_write_checks(&checks, &inputs(&checks), &changed, "")
        .into_iter()
        .map(|plan| plan.name)
        .collect();
    assert_eq!(write, vec!["w"]);
}

#[test]
fn turn_end_gate_runs_review_not_write() {
    let plans = applicable_turn_end_checks(
        &cadence_checks(),
        &inputs(&cadence_checks()),
        &[change("src/App.tsx")],
        "",
    );
    let names: Vec<&str> = plans.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(
        names,
        vec!["r"],
        "review runs at every turn-end; write and handoff never run here"
    );
}

#[test]
fn turn_end_selection_keeps_advisory_and_gate_review_checks() {
    let mut checks = cadence_checks();
    let mut gate = check("run-gate", Some(&["src/**"]), CheckWhen::Review);
    gate.policy = CheckPolicy::Gate;
    checks.insert("g".to_string(), gate);

    let plans = applicable_turn_end_checks(&checks, &inputs(&checks), &[change("src/App.tsx")], "");
    let names: Vec<&str> = plans.iter().map(|plan| plan.name.as_str()).collect();
    assert_eq!(names, vec!["g", "r"]);
}

#[test]
fn combined_tree_selection_excludes_default_advisory_review_checks() {
    let default_advisory: CheckCommand =
        serde_yaml::from_str("command: run-advisory\nimpact:\n  - src/**\nwhen: review\n").unwrap();
    let checks = HashMap::from([("advisory".to_string(), default_advisory)]);

    let plans = applicable_combined_tree_gate_checks(
        &checks,
        &inputs(&checks),
        &[change("src/App.tsx")],
        "",
    );
    assert!(plans.is_empty());
}

#[test]
fn combined_tree_selection_keeps_only_applicable_review_gates() {
    let mut applicable = check("run-gate", Some(&["src/**"]), CheckWhen::Review);
    applicable.policy = CheckPolicy::Gate;
    let mut impact_mismatch = check("run-docs", Some(&["docs/**"]), CheckWhen::Review);
    impact_mismatch.policy = CheckPolicy::Gate;
    let mut write = check("run-write", Some(&["src/**"]), CheckWhen::Write);
    write.policy = CheckPolicy::Gate;
    let checks = HashMap::from([
        ("applicable".to_string(), applicable),
        ("impact-mismatch".to_string(), impact_mismatch),
        ("write".to_string(), write),
    ]);

    let plans = applicable_combined_tree_gate_checks(
        &checks,
        &inputs(&checks),
        &[change("src/App.tsx")],
        "",
    );
    let names: Vec<&str> = plans.iter().map(|plan| plan.name.as_str()).collect();
    assert_eq!(names, vec!["applicable"]);
}

#[test]
fn turn_end_gate_runs_an_idle_aliased_check() {
    let aliased: CheckWhen = serde_yaml::from_str("idle").unwrap();
    assert_eq!(aliased, CheckWhen::Review);
}

#[test]
fn a_config_error_runs_nothing_and_caches_nothing() {
    let mut slice = check(
        "bun run check:migrations",
        Some(&["src-tauri/turso_migrations/**"]),
        CheckWhen::Write,
    );
    slice.tree = cairn_config::project_settings::CheckTree::Impact;
    slice.scope = Some(cairn_config::project_settings::CheckScopeSelector::One(
        "rust:cairn-db".to_string(),
    ));
    let map = HashMap::from([("migrations".to_string(), slice)]);
    let plans = plan_checks(
        &map,
        &inputs(&map),
        &[change("src-tauri/turso_migrations/0001_x.sql")],
        "",
    );
    let plan = plans.first().expect("one plan");
    plan.config_error
        .as_deref()
        .expect("an impact slice cannot carry a scope closure");
}

#[test]
fn rust_tests_starts_for_what_it_reads_and_not_for_an_unrelated_script() {
    let config = include_str!("../../../../../.cairn/config.yaml");
    let (settings, _) = cairn_config::project_settings::parse_project_settings(config)
        .expect("repository project config must parse");
    let contract = cairn_config::project_settings::checks_contract_from(settings)
        .expect("repository must declare checks");
    let rust_tests = contract
        .checks
        .get("rust-tests")
        .expect("rust-tests is configured")
        .clone();
    let map = HashMap::from([("rust-tests".to_string(), rust_tests)]);
    let resolved = inputs(&map);
    let selector = resolved.for_check("rust-tests");
    let applies = |paths: &[&str]| {
        let changed: Vec<_> = paths.iter().map(|path| change(path)).collect();
        plan_checks(&map, &resolved, &changed, "")
            .pop()
            .expect("one plan")
            .applies
    };
    assert!(!applies(&[
        "scripts/build-uri-wasm.ts",
        "scripts/build-uri-wasm.test.ts",
        "packages/ui/src/uri-wasm/build.json",
    ]));
    for path in [
        "scripts/lib/rust-related.ts",
        "scripts/test-rust-nextest.ts",
        "scripts/lib/extra-inputs.ts",
        "docs/search.md",
        "docs/security/operator-act-encoding.md",
        "src-tauri/os/cairn-common/src/lib.rs",
    ] {
        assert!(applies(&[path]), "{path} starts rust-tests");
    }
    for path in [
        "docs/checks.md",
        "src/App.tsx",
        "packages/ui/src/lib/x.ts",
        ".cairn/skills/x/SKILL.md",
        "scripts/rebuild.ts",
    ] {
        assert!(!applies(&[path]), "{path} starts a branch rust-tests lane");
        assert!(
            keyed_by_change(selector, &[change(path)]),
            "main's rust-tests does not answer to {path}"
        );
        let tree = |v: &str| {
            vec![
                (
                    "src-tauri/os/cairn-common/src/lib.rs".to_string(),
                    "a".to_string(),
                ),
                (path.to_string(), v.to_string()),
            ]
        };
        assert_ne!(
            super::check_input_hash(&tree("1"), selector),
            super::check_input_hash(&tree("2"), selector),
            "{path} is not in rust-tests' key"
        );
    }
}

#[test]
fn full_command_is_part_of_a_checks_identity() {
    let key = |full: Option<&str>| {
        let mut configured = check(
            "bun run test:rust {changedFiles}",
            Some(&["src-tauri/**"]),
            CheckWhen::Review,
        );
        configured.full_command = full.map(str::to_string);
        check_result_key(
            &configured,
            &selector(&configured),
            None,
            "tree",
            TEST_PLATFORM,
            TEST_TOOLCHAIN,
            CheckChange::unknown("test"),
        )
    };
    assert_ne!(key(Some("tool full-a")), key(Some("tool full-b")));
}

use crate::check_identity::{check_input_hash, check_input_hashes, whole_suite_input_hashes};
use tempfile::TempDir;

fn rust_tests_shaped_checks() -> HashMap<String, CheckCommand> {
    let mut configured = check(
        "bun run test:rust {changedFiles}",
        Some(&["src-tauri/**"]),
        CheckWhen::Review,
    );
    configured.full_command = Some("bun run test:rust:full".to_string());
    HashMap::from([("rust-tests".to_string(), configured)])
}

#[test]
fn manual_rust_tests_plan_runs_the_whole_suite() {
    let checks = rust_tests_shaped_checks();
    let resolved = inputs(&checks);
    let entries = [(
        "src-tauri/os/cairn-core/src/lib.rs".to_string(),
        "blob".to_string(),
    )];
    let temp = TempDir::new().unwrap();
    let plan_for = |related: Option<&[GraphFileChange]>| {
        manual_check_plan(
            &checks,
            &resolved,
            Some(&entries),
            "tree",
            "rust-tests",
            temp.path(),
            ChangeBasis::Unknown,
            related,
        )
        .expect("rust-tests is runnable manually")
    };
    let (plan, key) = plan_for(None);
    assert_eq!(plan.scope, CheckScope::Full);
    assert_eq!(plan.command, "bun run test:rust:full");
    assert!(plan.config_error.is_none());
    assert_eq!(
        plan_for(Some(&[])),
        (plan.clone(), key.clone()),
        "a main revision's empty diff runs and keys the whole suite"
    );

    let (_, main_health_key) = key_review_tree_plans(
        vec![plan.clone()],
        &checks,
        &resolved,
        &entries,
        "tree",
        &check_platform_identity(),
        check_toolchain_identity(),
        ChangeBasis::Unknown,
    )
    .pop()
    .unwrap();
    assert_eq!(key, main_health_key, "one sealed-tree evaluation, one key");
}

#[test]
fn manual_rust_tests_plan_on_a_branch_runs_the_related_selection() {
    let checks = rust_tests_shaped_checks();
    let resolved = inputs(&checks);
    let entries = [
        (
            "src-tauri/os/cairn-core/src/execution/selection.rs".to_string(),
            "blob-a".to_string(),
        ),
        (
            "src-tauri/os/cairn-core/src/lib.rs".to_string(),
            "blob-b".to_string(),
        ),
    ];
    let temp = TempDir::new().unwrap();
    let plan_for = |related: Option<&[GraphFileChange]>| {
        manual_check_plan(
            &checks,
            &resolved,
            Some(&entries),
            "tree",
            "rust-tests",
            temp.path(),
            ChangeBasis::Unknown,
            related,
        )
        .expect("rust-tests is runnable manually")
    };
    let one_module = [change("src-tauri/os/cairn-core/src/execution/selection.rs")];
    let (plan, key) = plan_for(Some(&one_module));
    assert_eq!(plan.scope, CheckScope::Partial);
    assert_eq!(
        plan.command,
        "bun run test:rust src-tauri/os/cairn-core/src/execution/selection.rs"
    );

    let (_, review_key) = key_review_tree_plans(
        plan_checks(
            &checks,
            &resolved,
            &one_module,
            &cairn_checkenv::expected_toolchain_identity_in(temp.path()),
        ),
        &checks,
        &resolved,
        &entries,
        "tree",
        &check_platform_identity(),
        check_toolchain_identity(),
        ChangeBasis::Unknown,
    )
    .pop()
    .unwrap();
    assert_eq!(key, review_key, "the review lane's plan, under its key");

    let (_, full_key) = plan_for(None);
    assert_ne!(
        key, full_key,
        "a related verdict never answers for the suite"
    );

    let older_base = [
        change("src-tauri/os/cairn-core/src/execution/selection.rs"),
        change("src-tauri/os/cairn-core/src/lib.rs"),
    ];
    let (wider, wider_key) = plan_for(Some(&older_base));
    assert_eq!(wider.scope, CheckScope::Partial);
    assert_ne!(key, wider_key, "another base's change set keys apart");
    let (_, other_key) = plan_for(Some(&[change("src-tauri/os/cairn-core/src/lib.rs")]));
    assert_ne!(key, other_key, "another change set keys apart");
    assert_ne!(full_key, wider_key);
}

#[test]
fn the_head_projections_whole_suite_key_is_the_full_manual_runs_key() {
    let mut checks = rust_tests_shaped_checks();
    checks.insert(
        "frontend-tests".to_string(),
        serde_yaml::from_str(
            "command: bun run test:frontend:scoped\nfullCommand: bun run test:frontend\nbaseRelative: true\nwhen: review\nimpact: ['src/**', 'src-tauri/**']",
        )
        .unwrap(),
    );
    checks.insert(
        "typecheck".to_string(),
        check("bunx tsc --noEmit", Some(&["src/**"]), CheckWhen::Review),
    );
    let resolved = inputs(&checks);
    let entries = [
        ("src/app.ts".to_string(), "blob-a".to_string()),
        (
            "src-tauri/os/cairn-core/src/lib.rs".to_string(),
            "blob-b".to_string(),
        ),
    ];
    let temp = TempDir::new().unwrap();
    let one = [change("src/app.ts")];
    let other = [
        change("src/app.ts"),
        change("src-tauri/os/cairn-core/src/lib.rs"),
    ];
    let against = |changed| ChangeBasis::Against {
        changed,
        base_entries: None,
        base_findings: None,
    };
    let whole_suite =
        whole_suite_input_hashes(&checks, &resolved, Some(&entries), "tree", against(&one));
    let lanes = check_input_hashes(&checks, &resolved, Some(&entries), "tree", against(&one));
    assert!(
        !whole_suite.contains_key("typecheck"),
        "a check whose command is its whole suite keys its full run under the lane's key"
    );
    for name in ["frontend-tests", "rust-tests"] {
        let (plan, manual_key) = manual_check_plan(
            &checks,
            &resolved,
            Some(&entries),
            "tree",
            name,
            temp.path(),
            against(&one),
            None,
        )
        .unwrap();
        assert_eq!(plan.scope, CheckScope::Full, "{name}");
        assert_eq!(whole_suite[name], manual_key, "{name}");
        assert_ne!(whole_suite[name], lanes[name], "{name}");
        let mut edited = entries.clone();
        for entry in &mut edited {
            entry.1.push_str("-edited");
        }
        let elsewhere =
            whole_suite_input_hashes(&checks, &resolved, Some(&edited), "tree", against(&one));
        assert_ne!(whole_suite[name], elsewhere[name], "{name}: other inputs");
    }
    let moved =
        whole_suite_input_hashes(&checks, &resolved, Some(&entries), "tree", against(&other));
    assert_ne!(
        whole_suite["frontend-tests"], moved["frontend-tests"],
        "a base-relative check's whole suite still names its change"
    );
}

#[test]
fn a_related_manual_run_of_a_placeholder_free_check_is_its_review_lane() {
    let checks: HashMap<String, CheckCommand> = serde_yaml::from_str(
        "rust-lint: {command: 'bun run check:rust', fullCommand: 'CAIRN_CHECK_RAW=1 bun run check:rust', when: review, impact: ['src/**']}\n\
         frontend-tests: {command: 'bun run test:frontend:scoped', fullCommand: 'bun run test:frontend', baseRelative: true, when: review, impact: ['src/**']}",
    )
    .unwrap();
    let resolved = inputs(&checks);
    let entries = [("src/app".to_string(), "blob".to_string())];
    let temp = TempDir::new().unwrap();
    let changed = [change("src/app")];
    let basis = ChangeBasis::Against {
        changed: &changed,
        base_entries: None,
        base_findings: None,
    };
    let lanes = check_input_hashes(&checks, &resolved, Some(&entries), "tree", basis);
    let whole_suite = whole_suite_input_hashes(&checks, &resolved, Some(&entries), "tree", basis);
    let review = key_review_tree_plans(
        plan_checks(
            &checks,
            &resolved,
            &changed,
            &crate::check_identity::expected_planning_toolchain(&checks, temp.path()),
        ),
        &checks,
        &resolved,
        &entries,
        "tree",
        &check_platform_identity(),
        check_toolchain_identity(),
        basis,
    );
    assert_eq!(review.len(), 2);
    for (review_plan, review_key) in review {
        let name = review_plan.name.as_str();
        let plan_for = |related: Option<&[GraphFileChange]>| {
            manual_check_plan(
                &checks,
                &resolved,
                Some(&entries),
                "tree",
                name,
                temp.path(),
                basis,
                related,
            )
            .unwrap()
        };
        let (plan, key) = plan_for(Some(&changed));
        assert_eq!(plan.command, checks[name].command, "{name}");
        assert_eq!(plan.scope, review_plan.scope, "{name}");
        assert_eq!(plan.memory_class, review_plan.memory_class, "{name}");
        assert_eq!(key, review_key, "{name}");
        assert_eq!(key, lanes[name], "{name}");
        assert_ne!(key, whole_suite[name], "{name}");

        for whole in [None, Some(&[][..])] {
            let (plan, key) = plan_for(whole);
            assert_eq!(
                Some(plan.command.as_str()),
                checks[name].full_command.as_deref(),
                "{name}"
            );
            assert_eq!(key, whole_suite[name], "{name}");
        }
    }
}

#[test]
fn a_related_manual_run_widened_to_every_target_keeps_its_lanes_key() {
    let mut configured = check("cargo test {targets}", Some(&["src/**"]), CheckWhen::Review);
    configured.full_command = Some("cargo test --workspace".to_string());
    let checks = HashMap::from([("rust".to_string(), configured)]);
    let resolved = inputs(&checks);
    let entries = [("src/app".to_string(), "blob".to_string())];
    let temp = TempDir::new().unwrap();
    let (plan, key) = manual_check_plan(
        &checks,
        &resolved,
        Some(&entries),
        "tree",
        "rust",
        temp.path(),
        ChangeBasis::Unknown,
        Some(&[change("src/app")]),
    )
    .unwrap();
    assert_eq!(plan.scope, CheckScope::Full);
    assert_eq!(plan.command, "cargo test");
    let lanes = check_input_hashes(
        &checks,
        &resolved,
        Some(&entries),
        "tree",
        ChangeBasis::Unknown,
    );
    assert_eq!(key, lanes["rust"]);
}

#[test]
fn a_related_manual_run_reports_its_lanes_config_error() {
    let mut configured = check(
        "tool {changedFiles} --after",
        Some(&["src/**"]),
        CheckWhen::Review,
    );
    configured.full_command = Some("tool --all".to_string());
    let checks = HashMap::from([("tool".to_string(), configured)]);
    let resolved = inputs(&checks);
    let temp = TempDir::new().unwrap();
    let plan_for = |related: Option<&[GraphFileChange]>| {
        manual_check_plan(
            &checks,
            &resolved,
            None,
            "tree",
            "tool",
            temp.path(),
            ChangeBasis::Unknown,
            related,
        )
    };
    let refusal = plan_for(Some(&[change("src/app")]))
        .expect_err("the lane cannot expand its command either");
    assert!(refusal.contains("is unrunnable"), "{refusal}");
    assert!(refusal.contains("{changedFiles}"), "{refusal}");
    let (full, _) = plan_for(None).expect("the whole suite has its own command");
    assert_eq!(full.command, "tool --all");
}

#[test]
fn manual_plan_whose_change_misses_the_inputs_runs_nothing() {
    let checks = rust_tests_shaped_checks();
    let resolved = inputs(&checks);
    let temp = TempDir::new().unwrap();
    let plan_for = |related: Option<&[GraphFileChange]>| {
        manual_check_plan(
            &checks,
            &resolved,
            None,
            "tree",
            "rust-tests",
            temp.path(),
            ChangeBasis::Unknown,
            related,
        )
    };
    let refusal = plan_for(Some(&[change("web/src/page.tsx")]))
        .expect_err("a change outside the inputs plans nothing");
    assert_eq!(refusal, not_applicable_to_change("rust-tests"));
    assert!(refusal.starts_with("no tests selected"), "{refusal}");
    assert!(refusal.contains("selection:\"full\""), "{refusal}");
    let (full, _) = plan_for(None).expect("an explicit full request still runs");
    assert_eq!(full.command, "bun run test:rust:full");
}

#[test]
fn manual_run_refuses_a_command_with_two_selectors() {
    let temp = TempDir::new().unwrap();
    let configured = check(
        "tool {targets} {changedFiles}",
        Some(&["src-tauri/**"]),
        CheckWhen::Review,
    );
    let checks = HashMap::from([("mixed".to_string(), configured)]);
    manual_check_plan(
        &checks,
        &inputs(&checks),
        None,
        "tree",
        "mixed",
        temp.path(),
        ChangeBasis::Unknown,
        None,
    )
    .expect_err("two selectors have no whole-suite form");
}

#[test]
fn manual_key_is_unchanged_for_placeholder_free_checks() {
    let entries = [(
        "src-tauri/os/cairn-core/src/lib.rs".to_string(),
        "blob".to_string(),
    )];
    let temp = TempDir::new().unwrap();
    for impact in [Some(&["src-tauri/**/*.rs"][..]), None] {
        let configured = check("cargo test", impact, CheckWhen::Review);
        let checks = HashMap::from([("rust".to_string(), configured.clone())]);
        let resolved = inputs(&checks);
        let (plan, key) = manual_check_plan(
            &checks,
            &resolved,
            Some(&entries),
            "tree",
            "rust",
            temp.path(),
            ChangeBasis::Unknown,
            None,
        )
        .expect("a placeholder-free check is runnable manually");
        assert_eq!(plan.command, "cargo test");
        assert_eq!(
            key,
            check_input_hash(
                &configured,
                resolved.for_check("rust"),
                Some(&entries),
                "tree",
                CheckChange::unknown("test")
            ),
            "impact {impact:?}"
        );
    }
}

#[test]
fn resolve_timeout_prefers_schema_then_default_then_cap() {
    let default_ms = DEFAULT_REVIEW_CHECK_TIMEOUT_MS;
    assert_eq!(resolve_check_timeout_ms(None, default_ms), default_ms);
    let mut c = check("run", None, CheckWhen::Review);
    assert_eq!(resolve_check_timeout_ms(Some(&c), default_ms), default_ms);
    c.timeout = Some(120);
    assert_eq!(resolve_check_timeout_ms(Some(&c), default_ms), 120_000);
    c.timeout = Some(10_000);
    assert_eq!(
        resolve_check_timeout_ms(Some(&c), default_ms),
        MAX_CHECK_TIMEOUT_MS
    );
}

const BUN_1_4_4: &str =
    "rustc=rustc 1.97.1 (8bab26f4f 2026-07-14)\nhost: x86_64-unknown-linux-gnu;bun=1.4.4";

fn runtime_plan(yaml: &str, expected: &str) -> CheckPlan {
    let checks = HashMap::from([("lane".into(), serde_yaml::from_str(yaml).unwrap())]);
    let inputs = ResolvedInputs::resolve(&checks, &HashMap::new(), &TreeSnapshot::empty());
    plan_checks(&checks, &inputs, &[], expected).pop().unwrap()
}

fn repo_checks() -> HashMap<String, CheckCommand> {
    let mut checks = HashMap::new();
    checks.insert(
        "frontend".to_string(),
        check(
            "bunx vitest related {changedFiles}",
            Some(&["src/**", "packages/ui/**"]),
            CheckWhen::Write,
        ),
    );
    checks.insert(
        "typecheck".to_string(),
        check(
            "bunx tsc --noEmit",
            Some(&["src/**", "packages/ui/**"]),
            CheckWhen::Write,
        ),
    );
    checks.insert(
        "rust".to_string(),
        check(
            "bun run test:rust",
            Some(&["src-tauri/**"]),
            CheckWhen::Review,
        ),
    );
    checks
}

#[test]
fn cross_linux_lint_reuse_ignores_the_rust_host_but_keys_bun_version() {
    let plan = runtime_plan(
        "command: bun run check:rust\nexecutor:\n  requiredToolchains: [bun, rust]\n",
        BUN_1_4_4,
    );
    let native = BUN_1_4_4;
    let cross = native.replace("x86_64-unknown-linux-gnu", "aarch64-apple-darwin");
    let measured = |toolchain: &str| {
        observed_verdict_environment_hash(&plan, Some("declared".into()), Some(toolchain))
    };
    assert_eq!(measured(native), measured(&cross));
    assert_ne!(
        measured(native),
        measured(&cross.replace("bun=1.4.4", "bun=1.3.14"))
    );
}

#[test]
fn main_health_full_tree_planning_uses_explicit_full_command() {
    let mut configured = check(
        "bun run test:rust {changedFiles}",
        Some(&["src-tauri/**"]),
        CheckWhen::Review,
    );
    configured.full_command = Some("bun run test:rust:full".to_string());
    let checks = HashMap::from([("rust-tests".to_string(), configured)]);
    let planned = CheckPlan {
        name: "rust-tests".to_string(),
        applies: true,
        workspace_inputs_reusable: true,
        compile_evidence: false,
        command: "bun run test:rust src-tauri/os/cairn-core/src/lib.rs".to_string(),
        scope: CheckScope::Partial,
        resource_class: CheckResourceClass::Shared,
        verdict_environment_names: Vec::new(),
        verdict_platforms: vec![crate::check_identity::gating_platform().to_string()],
        reuse_refusal: None,
        verdict_runtime: Vec::new(),
        verdict_executor_ids: None,
        config_error: None,
        memory_class: Default::default(),
        fixes: false,
    };

    let plans = resolve_full_tree_plans(vec![planned], &checks);
    assert_eq!(plans[0].command, "bun run test:rust:full");
    assert_eq!(plans[0].scope, CheckScope::Full);
    assert!(plans[0].config_error.is_none());
}

#[test]
fn gate_is_empty_for_a_doc_only_change() {
    let plans = applicable_write_checks(
        &repo_checks(),
        &inputs(&repo_checks()),
        &[change("docs/x.md")],
        "",
    );
    assert!(plans.is_empty(), "a doc-only commit triggers no checks");
}

#[test]
fn platform_scoped_checks_are_not_members_of_an_other_platform_batch() {
    let checks = HashMap::from([
        (
            "native".to_string(),
            serde_yaml::from_str::<CheckCommand>(
                "command: native\nverdictPlatforms: [macos, linux]\n",
            )
            .unwrap(),
        ),
        (
            "windows".to_string(),
            serde_yaml::from_str::<CheckCommand>("command: windows\nverdictPlatforms: [windows]\n")
                .unwrap(),
        ),
    ]);
    let plans = |platform| {
        let mut plans = plan_checks(&checks, &inputs(&checks), &[change("src/lib.rs")], "");
        retain_gating_platform_plans(&mut plans, &checks, platform);
        plans.into_iter().map(|plan| plan.name).collect::<Vec<_>>()
    };

    assert_eq!(plans("macos"), vec!["native"]);
    assert_eq!(plans("windows"), vec!["windows"]);
}
