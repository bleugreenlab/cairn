use super::*;

fn changed(path: &str) -> GraphFileChange {
    GraphFileChange {
        path: path.to_string(),
        previous_path: None,
        status: "modified".to_string(),
        additions: 1,
        deletions: 1,
    }
}

#[test]
fn base_bundle_selects_protocol_and_changed_rust_wire_paths() {
    let paths = executor_base_content_paths(
        &test_wire_policy(),
        &[
            changed("src-tauri/cairn-exec/src/main.rs"),
            changed("src-tauri/cairn-exec/Cargo.toml"),
            changed("src/unrelated.rs"),
        ],
    );
    assert!(paths.contains(EXECUTOR_PROTOCOL_SOURCE));
    assert!(paths.contains("src-tauri/cairn-exec/src/main.rs"));
    assert!(paths.contains("src-tauri/cairn-executor/src/main.rs"));
    assert!(!paths.contains("src-tauri/cairn-exec/Cargo.toml"));
    assert!(!paths.contains("src/unrelated.rs"));
}

#[test]
fn base_bundle_covers_the_source_of_a_rename_out_of_a_wire_path() {
    let paths = executor_base_content_paths(
        &test_wire_policy(),
        &[GraphFileChange {
            path: "src/elsewhere.rs".into(),
            previous_path: Some("src-tauri/cairn-exec/src/moved.rs".into()),
            status: "renamed".into(),
            ..changed("src/elsewhere.rs")
        }],
    );
    assert!(paths.contains("src-tauri/cairn-exec/src/moved.rs"));
    assert!(!paths.contains("src/elsewhere.rs"));
}

fn manual_process_env(check_name: &str, transport: Vec<(String, String)>) -> Vec<(String, String)> {
    let mut items = manual_check_wire(check_name, transport).items;
    assert_eq!(items.len(), 1);
    items.remove(0).process.env
}

#[test]
fn a_parked_check_never_ages_out_of_its_queue() {
    let wire = manual_check_wire("rust-tests", Vec::new());
    assert_eq!(wire.request.wait_horizon_unix_ms, u64::MAX);
}

fn manual_check_wire(
    check_name: &str,
    transport: Vec<(String, String)>,
) -> crate::execution::wire::CheckBatchWire {
    let check: CheckCommand = serde_json::from_value(serde_json::json!({
        "command": "bun run check:executor-protocol",
    }))
    .unwrap();
    let item = PlannedCheckBatchItem {
        explicit_executor_name: None,
        command: check.command.clone(),
        stream_id: "manual-stream".into(),
        ..manual_check_batch_item(
            check_name,
            "input",
            &check,
            &crate::execution::check_placement::resolve_check_placement(
                check_name,
                &check,
                None,
                |_| None,
            )
            .unwrap(),
            CheckResourceClass::Shared,
            cairn_fleet::check_declaration::MemoryClass::Heavy,
            0,
            InfraScopes::head_only("job", "commit"),
            transport,
        )
    };
    let request = PlannedCheckBatchRequest {
        project_caches: None,
        producer: crate::execution::checks::CheckProducer::new(
            crate::execution::checks::CheckConsumer::Write,
            "job",
        ),
        project_id: "project".into(),
        repository: "/repo".into(),
        store_dir: PathBuf::from("/store"),
        sealed_commit: "commit".into(),
        requesting_job_id: "job".into(),
        owner: cairn_common::executor_protocol::CellOwnerRef {
            project_id: "project".into(),
            project_key: None,
            issue_number: None,
            job_id: Some("job".into()),
            execution_seq: None,
            node_kind: Some("manual-check".into()),
        },
        priority: CellPriority::ReviewCheck,
        env: Vec::new(),
        items: vec![item],
        run_context: None,
        mutation_policy: MutationPolicy::PureVerdict,
        status_board: None,
        on_group_complete: None,
        seat: cairn_fleet::seat::CheckSeat::Ordinary,
        publication: None,
    };
    crate::execution::wire::build_check_batch_wire(
        &request,
        "request".into(),
        "attempt".into(),
        None,
        Vec::new(),
        Vec::new(),
    )
}

#[test]
fn manual_check_batch_ships_changed_files_and_base_content_to_its_cell() {
    let wire_path = "src-tauri/cairn-exec/src/main.rs";
    let bundle = format!("{{\"{EXECUTOR_PROTOCOL_SOURCE}\":\"base\"}}");
    let env = manual_process_env(
        EXECUTOR_PROTOCOL_CHECK,
        check_transport_env(&[changed(wire_path)], Some(bundle.clone())),
    );
    let value = |key: &str| {
        env.iter()
            .find(|(name, _)| name == key)
            .map(|(_, value)| value.clone())
    };
    assert_eq!(
        value("CAIRN_CHECK_CHANGED_FILES_CONTENT").as_deref(),
        Some(wire_path)
    );
    assert_eq!(value("CAIRN_CHECK_BASE_CONTENT_CONTENT"), Some(bundle));
}

#[test]
fn manual_check_with_an_empty_diff_still_ships_the_changed_file_list() {
    let env = manual_process_env("rust-lint", check_transport_env(&[], None));
    assert_eq!(
        env,
        vec![(
            "CAIRN_CHECK_CHANGED_FILES_CONTENT".to_string(),
            String::new()
        )],
        "only the changed-file list rides here, and it rides even when empty"
    );
}

#[test]
fn a_failed_prerequisite_step_is_a_red_that_is_never_reused() {
    let command = "bun run codex:pin:check";
    let output = "$ bun run scripts/ensure-sidecar.ts\n\
             Source sidecars missing for x86_64-unknown-linux-gnu — building them first\n\
             error[E0603]: function `unix_time_ms` is private\n\
             \x20   --> cairn-orch/src/executor_supervisor.rs:1483:31\n\
             error: could not compile `cairn-orch` due to 1 previous error\n\
             CAIRN_PREREQUISITE_EXIT: sidecar build exited 101 on fedora\n\
             Cause (verbatim):\n\
             error[E0603]: function `unix_time_ms` is private\n\
             error: script \"codex:pin:check\" exited with code 101";
    let classification =
        classify_check_failure(command, Some(101), false, false, None, output).unwrap();
    assert_eq!(classification.kind, CheckFailureKind::Prerequisite);
    let reuse = check_reuse_decision(command, Some(classification.kind), None);
    assert!(!reuse.reusable);
    let unmarked = output
        .lines()
        .take_while(|line| !line.starts_with("CAIRN_PREREQUISITE_EXIT"))
        .collect::<Vec<_>>()
        .join("\n");
    assert_eq!(
        classify_check_failure(command, Some(101), false, false, None, &unmarked),
        None
    );
    assert!(check_reuse_decision(command, None, None).reusable);
    assert_eq!(
        CheckFailureKind::from_stored(CheckFailureKind::Prerequisite.as_str()),
        Some(CheckFailureKind::Prerequisite)
    );
}

#[test]
fn only_a_clean_trees_lint_verdict_is_reusable() {
    for (parser, command) in [
        (
            crate::execution::check_parsers::ESLINT_PARSER,
            "bun run check:lint",
        ),
        (RUST_LINT_PARSER, "bun run check:rust"),
    ] {
        assert_only_a_clean_tree_is_reusable(parser, command);
    }
}

fn assert_only_a_clean_tree_is_reusable(parser: &str, command: &str) {
    let lint = |tree: Option<Vec<String>>| ParsedCheckResult {
        schema_version: 1,
        complete: true,
        selection: "unknown".to_string(),
        tests: Vec::new(),
        undeclared_skips: 0,
        parser: parser.to_string(),
        passed: 0,
        failed: 0,
        suite_failures: 0,
        skipped: 0,
        deferred: 0,
        failures: Vec::new(),
        report: None,
        phases: None,
        unverified: None,
        lint_findings: Some(crate::execution::check_parsers::LintFindings {
            tree,
            baseline: None,
        }),
        plan_audit: None,
        accounting: None,
        ingestion: None,
        target_triple: None,
        compile_diagnostics: Vec::new(),
    };
    assert!(
        check_reuse_decision(command, None, Some(&lint(Some(Vec::new())))).reusable,
        "{parser}"
    );
    let red_base = check_reuse_decision(
        command,
        None,
        Some(&lint(Some(vec![format!("{parser}|r|f|m")]))),
    );
    assert!(
        !red_base.reusable,
        "{parser}: a green over a red base is relative to it"
    );
    assert!(
        !check_reuse_decision(command, None, Some(&lint(None))).reusable,
        "{parser}: an unrecorded set cannot vouch for a clean tree"
    );
}
