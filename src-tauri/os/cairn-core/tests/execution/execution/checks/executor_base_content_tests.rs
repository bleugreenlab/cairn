use cairn_checks::check_identity::{EXECUTOR_PROTOCOL_CHECK, EXECUTOR_PROTOCOL_SOURCE};
use cairn_checks::run::batch::{PlannedCheckBatchItem, PlannedCheckBatchRequest};
use cairn_checks::run::content::check_transport;
use cairn_checks::run::snapshot::manual_check_batch_item;
use cairn_common::executor_protocol::MutationPolicy;
use cairn_common::wire_vocabulary::CellPriority;
use cairn_core::config::project_settings::CheckCommand;
use cairn_core::execution::cache::InfraScopes;
use cairn_core::execution::inputs::{ResolvedInputs, TreeSnapshot};
use cairn_core::execution::selection::plan_checks;
use cairn_core_base::jj::GraphFileChange;
use cairn_fleet::check_declaration::ContentTransport;
use std::collections::HashMap;
use std::path::PathBuf;

fn changed_file(path: &str) -> GraphFileChange {
    GraphFileChange {
        path: path.to_string(),
        previous_path: None,
        status: "modified".to_string(),
        additions: 1,
        deletions: 1,
    }
}

fn manual_process_env(check_name: &str, transport: ContentTransport) -> Vec<(String, String)> {
    let mut items = manual_check_wire(check_name, transport).items;
    assert_eq!(items.len(), 1);
    items.remove(0).process.env
}

#[test]
fn a_parked_check_never_ages_out_of_its_queue() {
    let wire = manual_check_wire("rust-tests", ContentTransport::default());
    assert_eq!(wire.request.wait_horizon_unix_ms, u64::MAX);
}

fn manual_check_wire(
    check_name: &str,
    transport: ContentTransport,
) -> cairn_checks::run::wire::CheckBatchWire {
    let command = if check_name == "rust-tests" {
        "bun run test:rust:full"
    } else {
        "bun run check:executor-protocol"
    };
    let check: CheckCommand = serde_json::from_value(serde_json::json!({
        "command": command,
        "verdictEnvironment": ["CHECK_MODE"],
    }))
    .unwrap();
    let checks = HashMap::from([(check_name.to_string(), check.clone())]);
    let inputs = ResolvedInputs::resolve(&checks, &HashMap::new(), &TreeSnapshot::empty());
    let plan = plan_checks(&checks, &inputs, &[], "toolchain")
        .pop()
        .unwrap();
    let item = PlannedCheckBatchItem {
        explicit_executor_name: None,
        command: check.command.clone(),
        stream_id: "manual-stream".into(),
        ..manual_check_batch_item(
            check_name,
            "input",
            &check,
            &cairn_core::execution::check_placement::resolve_check_placement(
                check_name,
                &check,
                None,
                |_| None,
            )
            .unwrap(),
            &plan,
            0,
            InfraScopes::head_only("job", "commit"),
            transport,
        )
    };
    let request = PlannedCheckBatchRequest {
        project_caches: None,
        producer: cairn_checks::run::batch::CheckProducer::new(
            cairn_checks::run::batch::CheckConsumer::Write,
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
        on_submitted: None,
        on_group_complete: None,
        seat: cairn_fleet::seat::CheckSeat::Ordinary,
        publication: None,
    };
    cairn_checks::run::wire::build_check_batch_wire(
        &request,
        "request".into(),
        "attempt".into(),
        None,
        Vec::new(),
        Vec::new(),
    )
}

#[test]
fn manual_check_batch_ships_configured_and_inferred_verdict_environment() {
    let explicit = manual_check_wire(EXECUTOR_PROTOCOL_CHECK, ContentTransport::default());
    assert_eq!(
        explicit.items[0].process.verdict_environment_names,
        ["CHECK_MODE"]
    );
    let rust = manual_check_wire("rust-tests", ContentTransport::default());
    let names = &rust.items[0].process.verdict_environment_names;
    assert!(names.iter().any(|name| name == "CHECK_MODE"));
    assert!(names.iter().any(|name| name == "CAIRN_JJ_TESTS_OPTIONAL"));
}

#[test]
fn manual_check_batch_ships_changed_files_and_base_content_to_its_cell() {
    let wire_path = "src-tauri/cairn-exec/src/main.rs";
    let bundle = format!("{{\"{EXECUTOR_PROTOCOL_SOURCE}\":\"base\"}}");
    let env = manual_process_env(
        EXECUTOR_PROTOCOL_CHECK,
        check_transport(&[changed_file(wire_path)], Some(bundle.clone())),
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
    let env = manual_process_env("rust-lint", check_transport(&[], None));
    assert_eq!(
        env,
        vec![(
            "CAIRN_CHECK_CHANGED_FILES_CONTENT".to_string(),
            String::new()
        )],
        "only the changed-file list rides here, and it rides even when empty"
    );
}
