use super::*;
use crate::testing::{batch_envelope, provenance_request};
use cairn_common::executor_protocol::{ExecutorSelector, ProcessBatchExecution};

#[test]
fn cargo_class_learning_tracks_single_invocations_and_heavy_targets() {
    use CellCommandClass::{CargoClippy, CargoTest};
    use SuiteLearning::{Ambiguous, Attributable, Representative};

    let heavy = CompileClosure::Reaches("cairn-core".into());
    for (command, class, closure, expected) in [
            (
                "cargo clippy -p cairn-core --all-targets",
                CargoClippy,
                Some(&heavy),
                Representative,
            ),
            (
                "cd src-tauri && cargo test -p cairn-core --test fleet -- one_test",
                CargoTest,
                Some(&heavy),
                Representative,
            ),
            ("cargo clippy --workspace", CargoClippy, None, Attributable),
            (
                "cargo clippy -p cairn-core",
                CargoClippy,
                Some(&heavy),
                Attributable,
            ),
            (
                "cargo clippy --workspace -- --all-targets",
                CargoClippy,
                None,
                Attributable,
            ),
            (
                "cargo test --workspace --all-targets",
                CargoTest,
                None,
                Representative,
            ),
            (
                "cargo test --workspace --exclude cairn-core",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "cargo test --workspace --doc",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "cargo test -p carrier --test smoke",
                CargoTest,
                Some(&heavy),
                Representative,
            ),
            (
                "cargo test -p leaf -p carrier --test smoke",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "cargo test -p leaf -p carrier --lib",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "cargo test -p leaf -p cairn-core --lib",
                CargoTest,
                Some(&heavy),
                Representative,
            ),
            (
                "cargo test --workspace --lib",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "bun run test:rust -p cairn-core --lib -E 'test(a) | test(b)'",
                CargoTest,
                Some(&heavy),
                Representative,
            ),
            (
                "cargo nextest run -p cairn-core",
                CargoTest,
                Some(&heavy),
                Representative,
            ),
            (
                r#"printf '%s\n' compiling > "$CAIRN_BATCH_PROGRESS"; bun run test:rust -p cairn-core"#,
                CargoTest,
                Some(&heavy),
                Representative,
            ),
            (
                "cd src-tauri && cargo test -p cairn-core --lib 2>&1 | grep -v Compiling | tail -80; exit ${PIPESTATUS[0]}",
                CargoTest,
                Some(&heavy),
                Representative,
            ),
            (
                "set -euo pipefail\ncargo test -p cairn-core 2>&1 | tail -80\n",
                CargoTest,
                Some(&heavy),
                Representative,
            ),
            (
                "cargo clippy --workspace --all-targets 2>&1 | tail; exit ${PIPESTATUS[0]}",
                CargoClippy,
                Some(&heavy),
                Representative,
            ),
            (
                "bun run test:rust -p cairn-core 2>&1 | tail -80",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "cargo test -p cairn-core 2>&1 | tail -80; exit ${PIPESTATUS[1]}",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "set -o pipefail && cargo test -p cairn-core | tail",
                CargoTest,
                Some(&heavy),
                Representative,
            ),
            (
                "set - -o pipefail; cargo test -p cairn-core | tail",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "set -o pipefail > /missing/log; cargo test -p cairn-core | tail",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "set -o pipefail < /missing/log\ncargo test -p cairn-core | tail",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "set -o pipefail | cat; cargo test -p cairn-core | tail -1",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "echo x | set -o pipefail; cargo test -p cairn-core | tail -1",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "grep -q x y && set -o pipefail; cargo test -p cairn-core | tail",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "grep -q x y || set -o pipefail; cargo test -p cairn-core | tail",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "set -- -o pipefail; cargo test -p cairn-core | tail",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "set pipefail; cargo test -p cairn-core | tail",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "set -o pipefail; set +o pipefail; cargo test -p cairn-core | tail",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "cargo test -p cairn-core; echo done",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "grep -q x y || cargo test -p cairn-core",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "RUSTFLAGS=-Copt-level=0 cargo test -p cairn-core",
                CargoTest,
                Some(&heavy),
                Attributable,
            ),
            (
                "bun run test:rust -p leaf 2>&1 | tail",
                CargoTest,
                Some(&CompileClosure::Narrow),
                Attributable,
            ),
            ("bun run test:rust", CargoTest, None, Attributable),
            ("bun run check:rust", CargoClippy, Some(&heavy), Attributable),
            (
                "bash build.sh; cargo test -p cairn-core",
                CargoTest,
                Some(&heavy),
                Ambiguous,
            ),
            (
                "cargo build -p cairn-core",
                CargoTest,
                Some(&heavy),
                Ambiguous,
            ),
            (
                "cargo test -p cairn-core & cargo test -p leaf",
                CargoTest,
                Some(&heavy),
                Ambiguous,
            ),
            (
                "cargo test -p leaf",
                CargoTest,
                Some(&CompileClosure::Narrow),
                Attributable,
            ),
            (
                "cargo clippy && cargo test",
                CargoClippy,
                Some(&heavy),
                Ambiguous,
            ),
            (
                "cargo clippy; cargo build",
                CargoClippy,
                Some(&heavy),
                Ambiguous,
            ),
            (
                "cargo clippy | tee output",
                CargoClippy,
                Some(&heavy),
                Attributable,
            ),
            (
                "cargo clippy $(printf -- --workspace)",
                CargoClippy,
                Some(&heavy),
                Ambiguous,
            ),
            (
                "cargo test -p cairn-core",
                CargoClippy,
                Some(&heavy),
                Ambiguous,
            ),
        ] {
            assert_eq!(
                SuiteLearning::for_shell(command, class, closure, &[]),
                expected,
                "{command}"
            );
            #[cfg(unix)]
            if expected == Representative {
                let checkout = tempfile::tempdir().unwrap();
                std::fs::create_dir(checkout.path().join("src-tauri")).unwrap();
                let output = std::process::Command::new("bash")
                    .args([
                        "-c",
                        r#"cargo() { return 101; }; bun() { return 101; }; eval "$1""#,
                        "bash",
                        command,
                    ])
                    .env("CAIRN_BATCH_PROGRESS", "/dev/null")
                    .current_dir(checkout.path())
                    .output()
                    .unwrap();
                assert_eq!(
                    output.status.code(),
                    Some(101),
                    "a failed compile must fail {command}"
                );
            }
        }

    let items = ["clippy", "test"].map(|verb| ProcessBatchItem {
        args: vec![verb.into(), "--workspace".into(), "--all-targets".into()],
        ..env_only_check_item(Vec::new())
    });
    for (item, class) in items.iter().zip([CargoClippy, CargoTest]) {
        assert_eq!(item.command_class(), class);
        assert_eq!(SuiteLearning::for_item(item, class, None), Representative);
        let metadata = SuiteLearning::for_item(item, class, None);
        let key = crate::resource_profiles::suite_key("cairn", None, class).unwrap();
        assert_eq!(metadata.suite(Some(&key)), Some(key.as_str()));
    }
}

#[test]
fn a_check_batch_carries_the_envelope_it_was_placed_on() {
    use cairn_common::executor_protocol::EdgeId;

    let envelope = batch_envelope(EdgeId::BatchSpawnFilesystemConfined);
    let mut request = provenance_request();
    request.executor = Some(ExecutorSelector {
        containment: Some(envelope.clone()),
        ..ExecutorSelector::default()
    });

    assert_eq!(
        check_batch_containment(&request),
        Some(envelope.clone()),
        "the envelope placement matched on is the one the batch carries"
    );
    let batch = check_process_batch(
        Vec::new(),
        Some("ctx".into()),
        check_batch_containment(&request),
        WRITE_CHECK_SILENCE_BOUND_MS,
    );
    assert_eq!(
        batch.containment,
        Some(envelope),
        "the check adapter must not drop a non-empty envelope"
    );
}

#[test]
fn a_check_batch_without_an_envelope_is_unchanged() {
    let mut request = provenance_request();
    request.executor = Some(ExecutorSelector {
        os: Some("macos".into()),
        ..ExecutorSelector::default()
    });
    assert_eq!(check_batch_containment(&request), None);

    let batch = check_process_batch(
        Vec::new(),
        Some("ctx".into()),
        check_batch_containment(&request),
        WRITE_CHECK_SILENCE_BOUND_MS,
    );
    assert_eq!(batch.containment, None);
}

#[test]
fn check_batches_materialize_content_environment() {
    let item = ProcessBatchItem {
        verdict_target: None,
        files: Vec::new(),
        stop_grace_ms: None,
        stated_admission: None,
        header: "protocol".into(),
        stream_id: "protocol".into(),
        execution: ProcessBatchExecution::Direct,
        program: "true".into(),
        args: Vec::new(),
        env: vec![
            (
                "CAIRN_CHECK_CHANGED_FILES_CONTENT".into(),
                "src/lib.rs".into(),
            ),
            (
                "CAIRN_CHECK_BASE_CONTENT_CONTENT".into(),
                "{\"src/lib.rs\":\"base\"}".into(),
            ),
            ("PRESERVED".into(), "yes".into()),
        ],
        stdin: None,
        timeout_ms: 1,
        command_resource_identity: None,
        verdict_environment_names: Vec::new(),
        silence_bound_ms: 0,
        sandbox_mode: None,
        environment: Default::default(),
    };

    let batch = check_process_batch(vec![item], None, None, WRITE_CHECK_SILENCE_BOUND_MS);
    assert_eq!(batch.files.len(), 2);
    assert_eq!(batch.files[0].env, "CAIRN_CHECK_CHANGED_FILES");
    assert_eq!(batch.files[0].contents, "src/lib.rs");
    assert_eq!(batch.files[1].env, "CAIRN_CHECK_BASE_CONTENT");
    assert_eq!(batch.files[1].contents, "{\"src/lib.rs\":\"base\"}");
    assert_eq!(
        batch.items[0].env,
        vec![
            ("PRESERVED".into(), "yes".into()),
            ("CARGO_INCREMENTAL".into(), "0".into()),
        ]
    );
}

fn env_only_check_item(env: Vec<(String, String)>) -> ProcessBatchItem {
    ProcessBatchItem {
        verdict_target: None,
        files: Vec::new(),
        stop_grace_ms: None,
        stated_admission: None,
        header: "compile".into(),
        stream_id: "compile".into(),
        execution: ProcessBatchExecution::Direct,
        program: "cargo".into(),
        args: vec!["check".into()],
        env,
        stdin: None,
        timeout_ms: 0,
        silence_bound_ms: 0,
        command_resource_identity: None,
        verdict_environment_names: Vec::new(),
        sandbox_mode: None,
        environment: Default::default(),
    }
}

#[test]
fn check_process_batch_defaults_cargo_incremental_off() {
    let batch = check_process_batch(
        vec![env_only_check_item(Vec::new())],
        None,
        None,
        WRITE_CHECK_SILENCE_BOUND_MS,
    );
    assert_eq!(
        batch.items[0].env,
        vec![("CARGO_INCREMENTAL".into(), "0".into())]
    );
}

#[test]
fn check_process_batch_preserves_an_explicit_cargo_incremental() {
    let batch = check_process_batch(
        vec![env_only_check_item(vec![(
            "CARGO_INCREMENTAL".into(),
            "1".into(),
        )])],
        None,
        None,
        REVIEW_CHECK_SILENCE_BOUND_MS,
    );
    assert_eq!(
        batch.items[0].env,
        vec![("CARGO_INCREMENTAL".into(), "1".into())]
    );
}

#[test]
fn check_batches_discard_declared_duration_kill_budgets() {
    let item = |header: &str, timeout_ms| ProcessBatchItem {
        verdict_target: None,
        files: Vec::new(),
        stop_grace_ms: None,
        stated_admission: None,
        header: header.into(),
        stream_id: header.into(),
        execution: ProcessBatchExecution::Direct,
        program: "true".into(),
        args: Vec::new(),
        env: Vec::new(),
        stdin: None,
        timeout_ms,
        silence_bound_ms: 0,
        command_resource_identity: None,
        verdict_environment_names: Vec::new(),
        sandbox_mode: None,
        environment: Default::default(),
    };

    let batch = check_process_batch(
        vec![item("learned", 180_000), item("unmeasured", 900_000)],
        None,
        None,
        REVIEW_CHECK_SILENCE_BOUND_MS,
    );

    assert!(
        batch.items.iter().all(|item| item.timeout_ms == 0),
        "configured and learned duration bounds both lose kill authority"
    );
    assert!(batch
        .items
        .iter()
        .all(|item| item.silence_bound_ms == REVIEW_CHECK_SILENCE_BOUND_MS));
}
