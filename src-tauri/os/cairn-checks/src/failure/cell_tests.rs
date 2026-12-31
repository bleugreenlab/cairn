use super::*;
use crate::cache::check_reuse_decision;
use crate::check_parsers::parse_check_output;

fn executor_unavailable_outcome() -> CellOutcome {
    CellOutcome::Unavailable {
        reason: cairn_common::executor_protocol::CellUnavailableReason::ExecutorUnavailable,
        diagnostic: "executor e-1 (generation 4): connection closed before returning a result"
            .into(),
    }
}

#[test]
fn lost_contact_is_said_only_of_a_machine_that_held_the_check() {
    let placed = cairn_fleet::execution_lifetime::CellAccount {
        placement: Some(cairn_fleet::execution_lifetime::CellPlacement {
            verdict_target: None,
            executor_id: "e-1".into(),
            generation: 4,
            name: "bglab-ub".into(),
            platform: None,
        }),
        ..cairn_fleet::execution_lifetime::CellAccount::default()
    };
    let CheckExecutionFailure::Substrate(failure) =
        check_result_from_cell_outcome(executor_unavailable_outcome(), &placed, || 0).unwrap_err()
    else {
        panic!("a lost link is a substrate failure");
    };
    assert_eq!(failure.shape(), SubstrateFailureShape::MachineUnreachable);
    assert_eq!(failure.placement().unwrap().executor_id, "e-1");

    let CheckExecutionFailure::Substrate(unplaced) = check_result_from_cell_outcome(
        executor_unavailable_outcome(),
        &cairn_fleet::execution_lifetime::CellAccount::default(),
        || 0,
    )
    .unwrap_err() else {
        panic!("an unplaced refusal is a substrate failure");
    };
    assert_eq!(unplaced.shape(), SubstrateFailureShape::NoReachableMachine);
    assert!(unplaced.placement().is_none());
}

#[test]
fn failure_kind_round_trips_through_its_string() {
    for kind in [
        CheckFailureKind::TimedOut,
        CheckFailureKind::SpawnError,
        CheckFailureKind::Killed,
        CheckFailureKind::Infrastructure,
        CheckFailureKind::Capacity,
        CheckFailureKind::RunnerError,
        CheckFailureKind::NotPlaceable,
        CheckFailureKind::ConfigUnreadable,
    ] {
        assert_eq!(CheckFailureKind::from_stored(kind.as_str()), Some(kind));
    }
    assert_eq!(CheckFailureKind::from_stored("nonsense"), None);
}

#[test]
fn only_capacity_shaped_substrate_failures_gain_the_rearmable_kind() {
    let capacity = SubstrateFailure::new(SubstrateFailureShape::Capacity, "busy");
    let dispatch = SubstrateFailure::new(SubstrateFailureShape::Dispatch, "broken");
    assert_eq!(
        substrate_failure_kind(&capacity),
        CheckFailureKind::Capacity
    );
    assert_eq!(
        substrate_failure_kind(&dispatch),
        CheckFailureKind::Infrastructure
    );
}

#[test]
fn launch_broker_mentions_are_not_launch_refusals() {
    let command = "bun run claude:pin:check";
    for output in [
        "launch broker EOF",
        "stdout mentions launch broker EOF\n\nstderr:\nlaunch broker EOF",
        "stderr:\nlaunch broker EOF\nworkload diagnostic",
        "stderr:\nquoted: launch broker EOF",
        "> stderr:\n> launch broker EOF",
        "test launch broker EOF ... ok",
        "test launch broker EOF ... FAILED",
    ] {
        for exit in [0, 1] {
            assert_eq!(
                classify_check_failure(command, Some(exit), false, false, None, output),
                None,
                "exit {exit}: {output}"
            );
        }
    }
    for exit in [0, 2] {
        assert_eq!(
            classify_check_failure(
                command,
                Some(exit),
                false,
                false,
                None,
                "stderr:\nlaunch broker EOF"
            ),
            None
        );
    }
}

#[test]
fn a_termination_signal_exit_is_a_killed_run_and_a_crash_is_not() {
    for (exit, signal) in [(143, "SIGTERM"), (137, "SIGKILL")] {
        let classified = classify_check_failure(
            "bun run test:rust:tiered",
            Some(exit),
            false,
            false,
            None,
            "   Compiling cairn-core v0.13.1\n",
        )
        .expect("a signal death is classified");
        assert_eq!(classified.kind, CheckFailureKind::Killed);
        assert!(classified.reason.contains(signal), "{}", classified.reason);
    }
    assert_eq!(
        classify_check_failure(
            "bun run test:rust:tiered",
            Some(139),
            false,
            false,
            None,
            ""
        ),
        None,
        "a segfault is the process's own outcome"
    );
}

const VITEST_COMMAND: &str = "bunx vitest related --reporter=default --reporter=json src/a.ts";

const ROWS_NAMED_AFTER_SIGNATURES: &str = concat!(
    " \x1b[32m✓\x1b[39m \x1b[30m\x1b[46m scripts \x1b[49m\x1b[39m scripts/lib/rust-process-outcome.test.ts\x1b[2m > \x1b[22mRust process outcomes\x1b[2m > \x1b[22mdoes not let Cargo's compile summary hide cache infrastructure failure: Failed to send data to or receive data from server: Connection reset by peer (os error 54)\x1b[32m 0\x1b[2mms\x1b[22m\x1b[39m\n",
    " ✓ scripts/lib/rust-process-outcome.test.ts > Rust process outcomes > does not let Cargo's compile summary hide cache infrastructure failure: failed client/server communication 0ms\n",
    " ✓ scripts/lib/rust-process-outcome.test.ts > Rust process outcomes > does not let Cargo's compile summary hide cache infrastructure failure: failed to fill whole buffer 0ms\n",
);

const FRONTEND_COMMAND: &str = "bun run test:frontend:scoped";

#[test]
fn the_store_and_the_cadence_share_one_host_ended_compile_predicate() {
    use super::host_ended_compile_specimens::*;
    let command = "bun run test:rust:full";
    let io = DISK_FULL_TAIL.replace("No space left on device", "Input/output error (os error 5)");
    let windows = DISK_FULL_TAIL.replace(
        "No space left on device",
        "There is not enough space on the disk. (os error 112)",
    );
    let build_script = "error: failed to run custom build command for `ring v0.17.8`\n\nCaused by:\n  process didn't exit successfully: `/target/debug/build/ring-1/build-script-build` (signal: 15, SIGTERM: termination signal)";
    let segv = KILLED_RMCP_TAIL.replace(
        "signal: 15, SIGTERM: termination signal",
        "signal: 11, SIGSEGV: invalid memory reference",
    );
    let beside_error = format!("{COMPILE_ERROR_TAIL}\n{DISK_FULL_TAIL}");
    for output in [
        KILLED_RMCP_TAIL,
        KILLED_CORE_TEST_TAIL,
        DISK_FULL_TAIL,
        &io,
        &windows,
        build_script,
        MIRROR_WRITE_DENIED_TAIL,
        COMPILE_ERROR_TAIL,
        &segv,
        &beside_error,
        "",
    ] {
        let ended = host_ended_compile(output);
        let classification = classify_check_failure(command, Some(101), false, false, None, output);
        assert_eq!(
            classification.as_ref().map(|c| c.kind),
            ended.as_ref().map(|_| CheckFailureKind::Infrastructure),
            "{output}"
        );
        let Some(ended) = ended else { continue };
        let stored = classified_output_excerpt(output, classification.as_ref(), None);
        if output == MIRROR_WRITE_DENIED_TAIL {
            assert!(stored.contains(MIRROR_WRITE_DENIED_EVIDENCE));
        }
        let reread = host_ended_compile(&stored).expect("the stored row still reads as host-ended");
        assert_eq!(
            (reread.by, reread.krate),
            (ended.by, ended.krate),
            "{stored}"
        );
    }
}

#[test]
fn credential_lookalikes_keep_their_classification() {
    use super::git_credential_fetch_specimens::*;
    use super::host_ended_compile_specimens::COMPILE_ERROR_TAIL;
    let command = "cargo test --workspace";
    let classify = |output: &str| {
        classify_check_failure(command, Some(101), false, false, None, output)
            .map(|classification| classification.kind)
    };
    assert_eq!(
        classify(
            "test git::fatal_could_not_read_username_for_https_github_com ... ok\n\
                 test git::reads_auth ... FAILED\n\
                 fatal: could not read Username for 'https://github.com': terminal prompts disabled"
        ),
        None,
        "a named failing test that prints git's line is the test's red"
    );
    assert_eq!(
        classify(
            "test fatal: could not read Username for 'https://github.com' ... ok\nerror: test failed"
        ),
        None,
        "a passing row that names git's line is blanked before the scan"
    );
    let rustc = format!(
        "error[E0308]: mismatched types\n    --> os/cairn-core/src/execution/checks.rs:6287:9\n     |\n6287 | {}\n     |         ^^^^^ expected `&str`, found `()`\nerror: could not compile `cairn-core` (lib test) due to 1 previous error",
        TM_230_TAIL.lines().nth(1).unwrap()
    );
    assert_eq!(
        classify(&rustc),
        None,
        "a rustc diagnostic quoting a fixture"
    );
    let clippy = "error: this could be simplified\n   --> src/git_credential.rs:12:5\n   |\n12 |     \"git@github.com: Permission denied (publickey).\\nfatal: Could not read from remote repository.\",\n13 |     \"  failed to authenticate when downloading repository\",\nerror: could not compile `cairn-common` (lib) due to 1 previous error";
    assert_eq!(
        classify_check_failure("bun run check:rust", Some(101), false, false, None, clippy)
            .map(|classification| classification.kind),
        None,
        "a clippy diagnostic quoting a fixture"
    );
    assert_eq!(
        classify(COMPILE_ERROR_TAIL),
        None,
        "a compile error is the tree's red"
    );
    assert_eq!(
        classify(&wrapped("")),
        None,
        "a revision missing with no auth line is a bad pin, the tree's red"
    );
}

#[test]
fn one_infrastructure_red_on_two_machines_signs_the_same() {
    use super::git_credential_fetch_specimens::TM_230_TAIL;
    use super::host_ended_compile_specimens::KILLED_RMCP_TAIL;
    for output in [TM_230_TAIL, KILLED_RMCP_TAIL] {
        let signature = |executor: &str| {
            let mut classification =
                classify_check_failure("cargo test", Some(101), false, false, None, output);
            attach_executor_provenance(&mut classification, Some(executor));
            let classification = classification.unwrap();
            assert!(classification.reason.ends_with(&format!("`{executor}`")));
            let (cause, evidence) = failure_cause_and_evidence(None, Some(&classification), output);
            crate::lane_breaker::failure_signature(
                classification.kind.as_str(),
                &cause,
                101,
                &evidence,
            )
        };
        assert_eq!(signature("bginf-sp1"), signature("bginf-sp2"), "{output}");
    }
    assert_eq!(
        without_executor_provenance("Cairn: ran on executor nodes"),
        "Cairn: ran on executor nodes"
    );
}

#[test]
fn the_classifier_and_the_github_probe_share_one_credential_matcher() {
    use super::git_credential_fetch_specimens::*;
    let command = "cargo build";
    let mut outputs = vec![
        TM_230_TAIL.to_string(),
        LIBGIT2_TAIL.to_string(),
        GITLAB_TAIL.to_string(),
        wrapped(""),
        "dev@bginf-sp1: Permission denied (publickey).".to_string(),
        String::new(),
    ];
    outputs.extend(AUTH_LINES.iter().map(|auth| wrapped(auth)));
    for output in &outputs {
        let matched = cairn_common::git_credential::credential_failure(output);
        let classification = classify_check_failure(command, Some(101), false, false, None, output);
        assert_eq!(
            classification.as_ref().map(|c| c.kind),
            matched.as_ref().map(|_| CheckFailureKind::Infrastructure),
            "{output}"
        );
        if let (Some(matched), Some(classification)) = (matched, classification) {
            assert_eq!(classification.evidence_line, Some(matched.line_index));
        }
    }
}

#[test]
fn classified_excerpt_keeps_early_evidence_and_final_tail_bounded() {
    let output = format!(
        "failed to fill whole buffer\n{}\nFINAL-MARKER",
        "noise\n".repeat(2000)
    );
    let classification =
        classify_check_failure("bun run check:web", Some(1), false, false, None, &output);
    let excerpt = classified_output_excerpt(&output, classification.as_ref(), None);
    assert!(excerpt.contains("failed to fill whole buffer"));
    assert!(excerpt.contains("FINAL-MARKER"));
    assert!(excerpt.chars().count() <= OUTPUT_TAIL_CHARS);
}

#[test]
fn failure_classifier_requires_positive_evidence_and_preserves_precedence() {
    let opaque = "bun run check:web";
    let warning = "sccache: warning: The server looks like it shut down unexpectedly";
    assert_eq!(
        classify_check_failure(opaque, Some(0), false, false, None, warning),
        None
    );
    assert_eq!(
        classify_check_failure(opaque, Some(254), false, false, None, "script exited 254"),
        None
    );

    let abnormal = "error: process didn't exit successfully: sccache rustc --crate-name bytes (exit status: 254)";
    assert_eq!(
        classify_check_failure(opaque, Some(254), false, false, None, abnormal)
            .map(|classification| classification.kind),
        Some(CheckFailureKind::Infrastructure)
    );
    let corruption = "sccache: error: memory map must have a non-zero length";
    let classification = classify_check_failure(opaque, Some(1), false, false, None, corruption)
        .expect("reviewed cache corruption must be classified");
    assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
    assert!(classification.cache_corruption);
    for signature in [
        "Failed to send data to or receive data from server",
        "failed client/server communication",
        "failed to fill whole buffer",
        "server looks like it shut down unexpectedly",
    ] {
        assert_eq!(
            classify_check_failure(opaque, Some(1), false, false, None, signature)
                .map(|classification| classification.kind),
            Some(CheckFailureKind::Infrastructure),
            "signature: {signature}"
        );
    }
    for near_miss in ["graph node: not found", "registry cargo: not found"] {
        assert_eq!(
            classify_check_failure(opaque, Some(1), false, false, None, near_miss),
            None,
            "near miss: {near_miss}"
        );
    }
    for signature in [
        "sccache: encountered fatal error: failed to create output file",
        "error: couldn't create a temp dir: Operation not permitted (os error 1) at path /Users/mitch/.cairn/build-slots/cairn/slot-542/src-tauri/target/debug/deps/.tmp123456",
        "Operation not permitted (os error 1) at /Users/dev/.cairn-exec/build-slots/cairn/slot-5/src-tauri/target/debug/deps/.tmp123456",
    ] {
        assert_eq!(
            classify_check_failure(opaque, Some(1), false, false, None, signature)
                .map(|classification| classification.kind),
            Some(CheckFailureKind::Infrastructure),
            "signature: {signature}"
        );
    }
    assert_eq!(
        classify_check_failure(
            opaque,
            Some(75),
            false,
            false,
            None,
            "CAIRN_INFRASTRUCTURE_EXIT: clippy exited 1 without a compiler diagnostic"
        )
        .map(|classification| classification.kind),
        Some(CheckFailureKind::Infrastructure)
    );
    for (marker, exit, expected) in [
        (
            "CAIRN_ENVIRONMENT_EXIT: clippy exited 101 on bglab-sp1\nCause (verbatim):\ncannot find -lglib-2.0",
            1,
            CheckFailureKind::Environment,
        ),
        (
            "CAIRN_UNCLASSIFIED_EXIT: clippy exited 1 on runner-a\nCause (verbatim):\nprocess exited without explanation",
            1,
            CheckFailureKind::Unclassified,
        ),
        (
            "CAIRN_SELECTION_EXIT: cargo nextest exited 4 on runner-a\nCause (verbatim):\nno tests matched",
            1,
            CheckFailureKind::Selection,
        ),
        (
            "CAIRN_PREREQUISITE_EXIT: cross-Linux verification exited 78 on macos\nCause (verbatim):\nsysroot digest mismatch",
            78,
            CheckFailureKind::Prerequisite,
        ),
        (
            "CAIRN_PREREQUISITE_EXIT: sidecar build exited 101 on fedora\nCause (verbatim):\nerror[E0603]: function `unix_time_ms` is private",
            101,
            CheckFailureKind::Prerequisite,
        ),
    ] {
        assert_eq!(
            classify_check_failure(opaque, Some(exit), false, false, None, marker)
                .map(|classification| classification.kind),
            Some(expected)
        );
    }
    let marker_in_cause = "CAIRN_UNCLASSIFIED_EXIT: clippy exited 1 on runner-a\nCause (verbatim):\nsource printed CAIRN_ENVIRONMENT_EXIT: but supplied no environment headline";
    let mut classification =
        classify_check_failure(opaque, Some(1), false, false, None, marker_in_cause);
    assert_eq!(
        classification
            .as_ref()
            .map(|classification| classification.kind),
        Some(CheckFailureKind::Unclassified),
        "verbatim stderr must not override the producer-owned headline"
    );
    attach_executor_provenance(&mut classification, Some("bglab-sp1"));
    assert!(
        classification
            .expect("marker classifies")
            .reason
            .contains("bglab-sp1"),
        "the consumer must attach canonical executor provenance"
    );

    let missing =
        "couldn't read target/debug/build/tree/out/generated.txt: No such file or directory";
    assert_eq!(
        classify_check_failure(opaque, Some(1), false, false, None, missing)
            .map(|classification| classification.kind),
        Some(CheckFailureKind::Infrastructure)
    );
    for signature in [
        "/usr/bin/env: 'node': No such file or directory",
        "sh: bun: command not found",
        "zsh: command not found: node",
        "'node' is not recognized as an internal or external command",
        "The term 'bun' is not recognized as the name of a cmdlet, function, script file, or operable program.",
    ] {
        assert_eq!(
            classify_check_failure(opaque, Some(1), false, false, None, signature)
                .map(|classification| classification.kind),
            Some(CheckFailureKind::Infrastructure),
            "signature: {signature}"
        );
    }
    assert_eq!(
        classify_check_failure(
            VITEST_COMMAND,
            Some(1),
            false,
            false,
            Some(&parsed("vitest", 2, 1)),
            warning
        ),
        None,
        "real assertion failures outrank incidental infrastructure text"
    );
    assert_eq!(
        classify_check_failure(
            VITEST_COMMAND,
            Some(1),
            false,
            false,
            Some(&parsed("vitest", 2, 1)),
            corruption
        ),
        None,
        "a named test failure outranks cache-corruption text in scrollback"
    );
}

#[test]
fn a_named_failing_test_is_an_ordinary_failure_without_a_structured_result() {
    let output = format!(
        "{ROWS_NAMED_AFTER_SIGNATURES}\n\
             \x20  FAIL  scripts/field-guide.test.ts > field guide > keeps generated outputs current and deterministic\n\
             \x20  FAIL  scripts/field-guide.test.ts > field guide > builds publish-clean pages while preserving source metadata\n\n\
             error: script \"test:frontend:scoped\" exited with code 1\n\nExit code: 1"
    );
    assert_eq!(
        classify_check_failure(FRONTEND_COMMAND, Some(1), false, false, None, &output),
        None
    );

    for row in [
        "(fail) api > rejects a stale token [0.20ms]",
        "        FAIL [   0.088s] (3/4) cairn-core execution::tests::breaks",
        "test execution::tests::breaks ... FAILED",
    ] {
        let output = format!("Failed to send data to or receive data from server\n{row}\n");
        assert_eq!(
            classify_check_failure("bun run check:web", Some(1), false, false, None, &output),
            None,
            "{row}"
        );
    }

    let output =
        "✗ clippy: 2 findings\nsccache: encountered fatal error: failed to create output file\n";
    let classification =
        classify_check_failure("bun run check:web", Some(1), false, false, None, output)
            .expect("positive infrastructure evidence");
    assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
    assert_eq!(classification.evidence_line, Some(1));
}

#[test]
fn a_passing_test_named_after_an_infrastructure_signature_is_not_evidence() {
    let output = format!(
        "{ROWS_NAMED_AFTER_SIGNATURES}\n Unhandled Errors \n\
             Vitest caught 1 unhandled error during the test run.\n\
             ReferenceError: window is not defined\n\
             error: script \"test:frontend:scoped\" exited with code 1\n\nExit code: 1"
    );
    let classification = classify_check_failure(
        FRONTEND_COMMAND,
        Some(1),
        false,
        false,
        Some(&parsed("vitest", 4210, 0)),
        &output,
    )
    .expect("an abnormal Vitest exit");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);
    assert_eq!(
        classify_check_failure(
            "bun run check:web",
            Some(1),
            false,
            false,
            None,
            ROWS_NAMED_AFTER_SIGNATURES
        ),
        None
    );
}

fn parsed(parser: &str, passed: usize, failed: usize) -> ParsedCheckResult {
    ParsedCheckResult {
        schema_version: 1,
        complete: false,
        selection: "unknown".to_string(),
        tests: vec![],
        undeclared_skips: 0,
        parser: parser.to_string(),
        passed,
        failed,
        skipped: 0,
        suite_failures: 0,
        phases: None,
        deferred: 0,
        report: None,
        failures: Vec::new(),
        unverified: None,
        lint_findings: None,
        target_triple: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: None,
    }
}

#[test]
fn launch_broker_refusal_is_infrastructure_and_never_reusable() {
    let command = "bun run claude:pin:check";
    let output = "stderr:\nlaunch broker EOF";
    for output in [
        output,
        "\n\nstderr:\nlaunch broker EOF\n",
        "stderr:\nlaunch broker EOF\n\n\nExit code: 1",
    ] {
        let classification =
            classify_check_failure(command, Some(1), false, false, None, output).unwrap();
        assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
        assert!(!check_reuse_decision(command, Some(classification.kind), None).reusable);
        assert_eq!(
            output.lines().nth(classification.evidence_line.unwrap()),
            Some("launch broker EOF")
        );
    }
}

#[test]
fn a_compile_the_host_ended_is_stored_as_infrastructure_naming_the_ending() {
    use super::host_ended_compile_specimens::*;
    let command = "bun run test:rust:full";
    let result = r#"{"schemaVersion":1,"parser":"nextest","complete":true,"selection":"full","undeclaredSkips":0,"tests":[]}"#;
    for (tail, ending, evidence) in [
        (
            KILLED_RMCP_TAIL,
            "a compiler process was killed by SIGTERM while compiling `rmcp`",
            "(signal: 15, SIGTERM",
        ),
        (
            KILLED_CORE_TEST_TAIL,
            "a compiler process was killed by SIGKILL while compiling `cairn-core`",
            "(signal: 9, SIGKILL",
        ),
        (
            DISK_FULL_TAIL,
            "the host's storage failed (No space left on device) while compiling `cairn-core`",
            "No space left on device",
        ),
    ] {
        let output = format!("{tail}\n{RESULT_ARTIFACT_JSON_MARKER}{result}");
        let parsed = parse_check_output(command, &output);
        for parsed in [None, parsed.as_ref()] {
            let classification =
                classify_check_failure(command, Some(101), false, false, parsed, &output)
                    .expect("a host-ended compile is classified");
            assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
            assert!(
                classification
                    .reason
                    .starts_with(&format!("Cairn: {ending};")),
                "{}",
                classification.reason
            );
            let line = output
                .lines()
                .nth(classification.evidence_line.expect("evidence is cited"))
                .unwrap();
            assert!(line.contains(evidence), "{line}");
            assert!(!check_reuse_decision(command, Some(classification.kind), parsed).reusable);
            assert_eq!(
                infra_repair_domain(None, Some(classification.kind)),
                InfraRepairDomain::Environment,
                "the death is charged to the machine, not the head"
            );
        }
    }

    let classify = |output: &str| {
        classify_check_failure(command, Some(101), false, false, None, output)
            .map(|classification| classification.kind)
    };
    assert_eq!(
        classify(COMPILE_ERROR_TAIL),
        None,
        "a compile error is the tree's red"
    );
    assert_eq!(
        classify(&format!("{COMPILE_ERROR_TAIL}\n{KILLED_RMCP_TAIL}")),
        None,
        "a compile error beside a killed compile is still the tree's"
    );
    assert_eq!(
        classify(&KILLED_RMCP_TAIL.replace(
            "signal: 15, SIGTERM: termination signal",
            "signal: 11, SIGSEGV: invalid memory reference"
        )),
        None,
        "a crash signal is the compiler's own outcome"
    );
    assert_eq!(
        classify(
            "error: test failed, to rerun pass `-p cairn-core --lib`\n\nCaused by:\n  process didn't exit successfully: `/target/debug/deps/cairn_core-0a1b` (signal: 9, SIGKILL: kill)"
        ),
        None,
        "a killed test binary is not a killed compile"
    );
}

#[test]
fn a_quoted_producer_marker_never_classifies_the_run() {
    let fixture = "CAIRN_PREREQUISITE_EXIT: sidecar build exited 101 on fedora\n\
             Cause (verbatim):\n\
             error[E0603]: function `unix_time_ms` is private";
    let passing_row = " ✓ scripts/lib/rust-process-outcome.test.ts > prerequisiteFailureReport > \
             CAIRN_PREREQUISITE_EXIT: sidecar build exited 1 on fedora 0ms\n\
             Cause (verbatim):";

    let output = format!(
        "{passing_row}\n{fixture}\n Unhandled Errors \n\
             ReferenceError: window is not defined\n\
             error: script \"test:frontend:scoped\" exited with code 1"
    );
    let classification = classify_check_failure(
        FRONTEND_COMMAND,
        Some(1),
        false,
        false,
        Some(&parsed("vitest", 4210, 0)),
        &output,
    )
    .expect("an abnormal Vitest exit");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);

    let command = "bun run codex:pin:check";
    let output =
        format!("{passing_row}\n{fixture}\nerror: script \"codex:pin:check\" exited with code 1");
    assert_eq!(
        classify_check_failure(command, Some(1), false, false, None, &output),
        None
    );
    assert!(check_reuse_decision(command, None, None).reusable);

    let quoted = "docs/checks.md: the step prints CAIRN_PREREQUISITE_EXIT: sidecar build exited 101 on fedora\n\
             Cause (verbatim):\n\
             error: script \"codex:pin:check\" exited with code 101";
    assert_eq!(
        classify_check_failure(command, Some(101), false, false, None, quoted),
        None
    );

    let real =
        format!("{passing_row}\n{fixture}\nerror: script \"codex:pin:check\" exited with code 101");
    let classification =
        classify_check_failure(command, Some(101), false, false, None, &real).unwrap();
    assert_eq!(classification.kind, CheckFailureKind::Prerequisite);
    assert_eq!(
        real.lines().nth(classification.evidence_line.unwrap()),
        Some("CAIRN_PREREQUISITE_EXIT: sidecar build exited 101 on fedora"),
        "the evidence is the line the step wrote, not the passing row"
    );
    assert!(!check_reuse_decision(command, Some(classification.kind), None).reusable);

    for (marker, exit) in [
        ("CAIRN_INFRASTRUCTURE_EXIT", 75),
        ("CAIRN_HANDOFF_FAILED_EXIT", 74),
    ] {
        let quoted = format!("note: a script exits {exit} after printing {marker}: its reason");
        assert_eq!(
            classify_check_failure(command, Some(exit), false, false, None, &quoted),
            None,
            "{marker} quoted mid-line"
        );
        let written = format!("{marker}: its reason");
        assert_eq!(
            classify_check_failure(command, Some(exit), false, false, None, &written)
                .map(|classification| classification.kind),
            Some(CheckFailureKind::Infrastructure),
            "{marker} as its script writes it"
        );
    }
}

#[test]
fn every_no_start_reason_keeps_its_own_condition_class() {
    use cairn_common::executor_protocol::{ExecutorSubstrateState, HostPressureCondition};
    let cases = [
        (
            deadline(Some(ExecutorSubstrateState::CapacityBusy), None),
            SubstrateFailureShape::Capacity,
        ),
        (
            deadline(Some(ExecutorSubstrateState::ConnectedStalled), None),
            SubstrateFailureShape::MachineUnreachable,
        ),
        (
            deadline(None, None),
            SubstrateFailureShape::MachineUnreachable,
        ),
        (
            deadline(
                None,
                Some(vec![HostPressureCondition::MemoryAvailable {
                    available_bytes: 1,
                    floor_bytes: 2,
                    owed_bytes: 0,
                    owing: Vec::new(),
                    total_bytes: None,
                    alone_beside: None,
                }]),
            ),
            SubstrateFailureShape::Capacity,
        ),
        (
            deadline(
                None,
                Some(vec![HostPressureCondition::DiskFree {
                    inodes: None,
                    free_bytes: 1,
                    floor_bytes: 2,
                }]),
            ),
            SubstrateFailureShape::Storage,
        ),
    ];
    for (reason, expected) in cases {
        assert_eq!(
            no_start(&reason),
            NoStart::Substrate(expected),
            "{reason:?}"
        );
    }
}

fn deadline(
    substrate: Option<cairn_common::executor_protocol::ExecutorSubstrateState>,
    pressure: Option<Vec<cairn_common::executor_protocol::HostPressureCondition>>,
) -> cairn_common::executor_protocol::CellUnavailableReason {
    cairn_common::executor_protocol::CellUnavailableReason::Deadline {
        host_pressure: pressure
            .map(|conditions| cairn_common::executor_protocol::HostPressureEvidence { conditions }),
        substrate: substrate.map(|state| {
            cairn_common::executor_protocol::ExecutorSubstrateEvidence::without_queue(state, 0, 0)
        }),
    }
}

#[test]
fn a_deadlines_retry_eligibility_matches_the_fleets_own_capacity_verdict() {
    use cairn_common::executor_protocol::{ExecutorSubstrateState, HostPressureCondition};
    use cairn_fleet::placement::{classify_unavailable, LinkRestoration};
    let specimens = [
        deadline(Some(ExecutorSubstrateState::CapacityBusy), None),
        deadline(Some(ExecutorSubstrateState::SupervisorRespawning), None),
        deadline(Some(ExecutorSubstrateState::SlotAdoption), None),
        deadline(Some(ExecutorSubstrateState::ConnectedStalled), None),
        deadline(Some(ExecutorSubstrateState::PermanentRefusal), None),
        deadline(Some(ExecutorSubstrateState::Draining), None),
        deadline(None, None),
        deadline(None, Some(Vec::new())),
        deadline(
            None,
            Some(vec![HostPressureCondition::MemoryAvailable {
                available_bytes: 1,
                floor_bytes: 2,
                owed_bytes: 0,
                owing: Vec::new(),
                total_bytes: None,
                alone_beside: None,
            }]),
        ),
        deadline(
            None,
            Some(vec![HostPressureCondition::DiskFree {
                inodes: None,
                free_bytes: 1,
                floor_bytes: 2,
            }]),
        ),
        deadline(
            Some(ExecutorSubstrateState::ConnectedStalled),
            Some(vec![HostPressureCondition::DiskFree {
                inodes: None,
                free_bytes: 1,
                floor_bytes: 2,
            }]),
        ),
    ];
    for reason in specimens {
        assert_eq!(
            no_start(&reason).is_transient(),
            classify_unavailable(&reason, LinkRestoration::NotRestoring).is_capacity(),
            "check composition and fleet placement must read {reason:?} the same way"
        );
    }
}

fn inline_diagnostic(failure: &SubstrateFailure) -> String {
    let message = failure.agent_message();
    let (explanation, inline) = message
        .split_once("\nFailing step:\n")
        .expect("message keeps the authored explanation before its diagnostic");
    assert!(
        explanation.starts_with(failure.shape().lead())
            && explanation.ends_with(SUBSTRATE_FAILURE_CONSEQUENCE),
        "the authored explanation still leads the failing step: {explanation}"
    );
    inline.to_string()
}

const ALL_SUBSTRATE_SHAPES: [SubstrateFailureShape; 18] = [
    SubstrateFailureShape::Dispatch,
    SubstrateFailureShape::Capacity,
    SubstrateFailureShape::MachineUnreachable,
    SubstrateFailureShape::NoReachableMachine,
    SubstrateFailureShape::Draining,
    SubstrateFailureShape::NoMachine,
    SubstrateFailureShape::Preparation,
    SubstrateFailureShape::EnvironmentRetired,
    SubstrateFailureShape::Result,
    SubstrateFailureShape::OutcomeUnknown,
    SubstrateFailureShape::Storage,
    SubstrateFailureShape::RunnerFault,
    SubstrateFailureShape::CommandStalled,
    SubstrateFailureShape::CommandPreempted,
    SubstrateFailureShape::CommandOomKilled,
    SubstrateFailureShape::BuildVolumeAbsent,
    SubstrateFailureShape::BuildVolumeLost,
    SubstrateFailureShape::MeasurementBlind,
];

#[test]
fn every_shape_round_trips_through_its_stored_token() {
    let mut seen = std::collections::HashSet::new();
    for shape in ALL_SUBSTRATE_SHAPES {
        assert!(seen.insert(shape.stored()), "{shape:?} shares a token");
        assert_eq!(
            SubstrateFailureShape::from_stored(shape.stored()),
            Some(shape)
        );
    }
    assert_eq!(
        SubstrateFailureShape::CommandPreempted.stored(),
        "command_preempted"
    );
    assert_eq!(
        SubstrateFailureShape::from_stored("CommandPreempted"),
        None,
        "the token is not the variant's Debug name"
    );
}

#[test]
fn every_shape_composes_inside_the_message_bound() {
    let log = "x".repeat(20_000);

    for shape in ALL_SUBSTRATE_SHAPES {
        match shape {
            SubstrateFailureShape::Dispatch
            | SubstrateFailureShape::Capacity
            | SubstrateFailureShape::MachineUnreachable
            | SubstrateFailureShape::NoReachableMachine
            | SubstrateFailureShape::Draining
            | SubstrateFailureShape::NoMachine
            | SubstrateFailureShape::Preparation
            | SubstrateFailureShape::EnvironmentRetired
            | SubstrateFailureShape::Result
            | SubstrateFailureShape::OutcomeUnknown
            | SubstrateFailureShape::Storage
            | SubstrateFailureShape::RunnerFault
            | SubstrateFailureShape::CommandStalled
            | SubstrateFailureShape::CommandPreempted
            | SubstrateFailureShape::CommandOomKilled
            | SubstrateFailureShape::BuildVolumeAbsent
            | SubstrateFailureShape::BuildVolumeLost
            | SubstrateFailureShape::MeasurementBlind => {}
        }

        let message = SubstrateFailure::new(shape, &log).agent_message();
        assert!(
            message.chars().count() <= SUBSTRATE_AGENT_MESSAGE_CHARS,
            "{shape:?} composes to {} chars, past the bound",
            message.chars().count()
        );
    }

    let wait = "CAIRN-3414's rust-tests ".repeat(200);
    let mut attributed = SubstrateFailure::new(SubstrateFailureShape::Capacity, &log);
    attributed.name_the_wait(&wait);
    let message = attributed.agent_message();

    assert!(
        message.chars().count() <= SUBSTRATE_AGENT_MESSAGE_CHARS,
        "an attributed capacity refusal composes to {} chars, past the bound",
        message.chars().count()
    );
    assert!(
        message.contains("CAIRN-3414's rust-tests"),
        "the attribution still identifies the wait: {message}"
    );
    assert!(
        message.contains(" characters omitted ") && message.contains('x'),
        "attribution never crowds the evidence out of the message: {message}"
    );
    assert_eq!(
        attributed.waited_on(),
        Some(wait.as_str()),
        "the operator's copy of the attribution is not abridged"
    );
}

#[test]
fn agent_diagnostic_is_unicode_safe_and_bounded_without_mutating_operator_detail() {
    let diagnostic = "é".repeat(SUBSTRATE_AGENT_MESSAGE_CHARS + 1);
    let failure = SubstrateFailure::new(SubstrateFailureShape::Preparation, &diagnostic);
    let inline = inline_diagnostic(&failure);

    let (head, rest) = inline
        .split_once("\n… ")
        .expect("an elided diagnostic names its gap");
    let (omitted, end) = rest
        .split_once(" …\n")
        .expect("the omission marker closes before the surviving tail");

    assert_eq!(head.chars().count(), INLINE_DIAGNOSTIC_HEAD_CHARS);
    assert!(head.chars().all(|character| character == 'é'));
    assert!(
        !end.is_empty() && end.chars().all(|character| character == 'é'),
        "the remainder of the budget is spent on the end of the diagnostic"
    );
    assert_eq!(
        omitted,
        format!(
            "{} characters omitted",
            diagnostic.chars().count() - head.chars().count() - end.chars().count()
        )
    );
    assert_eq!(failure.diagnostic(), diagnostic);
}

#[test]
fn an_overflowing_executor_log_keeps_the_lines_that_say_how_the_process_died() {
    let mut log = String::from(
        "the link to this machine was lost: the SSH session carrying the link exited after 1507s (exit status: 0)\n",
    );
    for stamp in 0..400 {
        log.push_str(&format!(
            "17:23:{:02} executor progress stamp {stamp}: cell running, {} MB available\n",
            stamp % 60,
            506 - stamp,
        ));
    }
    log.push_str("setsid: child 1442406 did not exit normally: Success\n");
    log.push_str("CAIRN_REMOTE_PROCESS_EXIT=9\n");

    let failure = SubstrateFailure::new(SubstrateFailureShape::MachineUnreachable, &log);
    let inline = inline_diagnostic(&failure);

    assert!(
        inline.starts_with("the link to this machine was lost: the SSH session carrying the link exited after 1507s (exit status: 0)"),
        "the head still identifies which failure this is: {inline}"
    );
    assert!(
        inline.contains("CAIRN_REMOTE_PROCESS_EXIT=9")
            && inline.contains("setsid: child 1442406 did not exit normally"),
        "the decisive final lines survive the bound: {inline}"
    );
}

#[test]
fn an_out_of_memory_stop_is_stored_as_its_shape_and_names_the_victim() {
    let stopped = stopped_command_failure(
        &cairn_common::executor_protocol::CommandStop::OomKilled {
            pid: 2_597_426,
            rss_bytes: Some(10_583_000_000),
            machine_total_bytes: Some(13_000_000_000),
            process_name: Some("rustc".into()),
            bound_bytes: None,
            victim_unidentified: false,
        },
        "error: could not compile `cairn-core`",
        serde_json::from_value(serde_json::json!({
            "executorId": "bgsrv-ub", "slotId": "slot", "cellEpoch": 1,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 2,
        }))
        .unwrap(),
        &cairn_fleet::execution_lifetime::CellAccount::default(),
    );
    let CheckExecutionFailure::Substrate(failure) = stopped else {
        panic!("an out-of-memory kill is a substrate failure");
    };
    assert_eq!(failure.shape(), SubstrateFailureShape::CommandOomKilled);
}

fn suite_failed(passed: usize, suites: usize) -> ParsedCheckResult {
    let mut result = parsed("vitest", passed, 0);
    result.suite_failures = suites;
    result.failures = (0..suites)
        .map(|i| crate::check_parsers::CheckFailure {
            name: format!("src/s{i}.test.tsx"),
            message: Some("Cannot find module './missing'".to_string()),
        })
        .collect();
    result
}

#[test]
fn runner_error_is_vitest_only_and_reports_progress() {
    let vitest = parsed("vitest", 12, 0);
    let classification = classify_check_failure(
        VITEST_COMMAND,
        Some(1),
        false,
        false,
        Some(&vitest),
        "report complete",
    )
    .expect("abnormal Vitest exit");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);
    assert_eq!(
        classify_check_failure(
            "bun run test:rust",
            Some(101),
            false,
            false,
            Some(&parsed("nextest", 0, 0)),
            "compile error"
        ),
        None
    );
}

#[test]
fn a_suite_that_failed_to_collect_is_an_ordinary_named_failure() {
    assert_eq!(
        classify_check_failure(
            VITEST_COMMAND,
            Some(1),
            false,
            false,
            Some(&suite_failed(881, 1)),
            "FAIL src/s0.test.tsx"
        ),
        None
    );
}

#[test]
fn an_error_escaping_a_test_file_is_named_as_such() {
    let output = concat!(
        "881 passed\n",
        "\x1b[90mstderr\x1b[2m | src/zz_leak.test.ts\x1b[2m > \x1b[22m\x1b[2mleaks a rejection past its end\n",
        "\x1b[22m\x1b[39mflushSync was called from inside a lifecycle method.\n",
        "\n",
        "\x1b[31m\u{23af}\u{23af}\u{23af}\u{23af}\u{23af}\u{23af}\x1b[39m\x1b[1m\x1b[41m Unhandled Errors \x1b[49m\x1b[22m\x1b[31m\u{23af}\u{23af}\u{23af}\u{23af}\u{23af}\u{23af}\x1b[39m\n",
        "\x1b[31m\x1b[1m\n",
        "Vitest caught 1 unhandled error during the test run.\n",
        "This might cause false positive tests. Resolve unhandled errors to make sure your tests are not affected.\x1b[22m\x1b[39m\n",
        "\n",
        "\x1b[31m\u{23af}\u{23af}\u{23af}\u{23af}\x1b[39m\x1b[1m\x1b[41m Unhandled Rejection \x1b[49m\x1b[22m\x1b[31m\u{23af}\u{23af}\u{23af}\u{23af}\u{23af}\x1b[39m\n",
        "\x1b[31m\x1b[1mError\x1b[22m: close resolved after teardown\x1b[39m\n",
        "\x1b[90m \x1b[2m\u{276f}\x1b[22m Timeout._onTimeout src/zz_leak.test.ts:\x1b[2m4:42\x1b[22m\x1b[39m\n",
        "\x1b[90m \x1b[2m\u{276f}\x1b[22m listOnTimeout node:internal/timers:\x1b[2m685:17\x1b[22m\x1b[39m\n",
        "\n",
        "\x1b[31mThis error originated in \"\x1b[1msrc/zz_leak.test.ts\x1b[22m\" test file.\x1b[39m\n",
    );
    let classification = classify_check_failure(
        VITEST_COMMAND,
        Some(1),
        false,
        false,
        Some(&parsed("vitest", 881, 0)),
        output,
    )
    .expect("unhandled errors fail the run");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);
    let excerpt = classified_output_excerpt(output, Some(&classification), None);
    let evidence = excerpt
        .split("\nEvidence:\n")
        .nth(1)
        .and_then(|rest| rest.split("\n\nFinal output:\n").next())
        .expect("the excerpt names its evidence");
    assert!(
        evidence.contains("close resolved after teardown")
            && evidence.contains("src/zz_leak.test.ts:"),
        "the evidence must carry the escaping error and its top frame: {excerpt}"
    );
    assert!(
        !evidence.contains("flushSync"),
        "stderr the run printed before the banner is not the error: {excerpt}"
    );
}

#[test]
fn a_shard_whose_report_never_arrived_is_a_runner_error_not_a_zero_failure_red() {
    let result = r#"{"schemaVersion":1,"parser":"vitest","complete":false,"selection":"full","tests":[{"id":"scripts/b.test.ts > leaks a rejection","status":"passed","attempts":1,"retried":false,"flaky":false}],"undeclaredSkips":0}"#;
    let output = format!(
        "{RESULT_ARTIFACT_JSON_MARKER}{result}\nstderr:\n\n\u{274c} frontend tests failed\n\n\
             \x20  no failing test was named \u{2014} a shard failed to collect, matched\n\
             \x20  no tests, or errored outside a test body. Rerun and read its output.\n\n\
             \x20  shard scripts 1/1 wrote no readable JSON report; its other tests have no result rows.\n\n\
             \x20  rerun: bun run test:frontend scripts/b.test.ts scripts/e.test.ts\n\n\
             error: script \"test:frontend:scoped\" exited with code 1\n\nExit code: 1"
    );
    let parsed = parse_check_output(FRONTEND_COMMAND, &output).expect("the runner's result");
    assert!(!parsed.complete);
    assert_eq!((parsed.failed, parsed.suite_failures), (0, 0));
    let classification = classify_check_failure(
        FRONTEND_COMMAND,
        Some(1),
        false,
        false,
        Some(&parsed),
        &output,
    )
    .expect("a red with nothing named is not an ordinary failure");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);
    assert!(classification.kind.is_infrastructure());
}

const SIGNATURE_IDS: [&str; 3] = [
    "scripts/lib/rust-process-outcome.test.ts > Rust process outcomes > does not let Cargo's compile summary hide cache infrastructure failure: Failed to send data to or receive data from server: Connection reset by peer (os error 54)",
    "scripts/lib/rust-process-outcome.test.ts > Rust process outcomes > does not let Cargo's compile summary hide cache infrastructure failure: failed client/server communication",
    "scripts/lib/rust-process-outcome.test.ts > Rust process outcomes > does not let Cargo's compile summary hide cache infrastructure failure: failed to fill whole buffer",
];

const COLLIDING_ID: &str =
    "src/lib/diffViewer.test.ts > diffViewer > preserves modified and zero-count hunk coordinates";

fn result_envelope(parser: &str, rows: &[(&str, &str)], complete: bool) -> String {
    let tests: Vec<serde_json::Value> = rows
        .iter()
        .map(|(id, status)| {
            serde_json::json!({
                "id": id, "status": status, "attempts": 1, "retried": false, "flaky": false
            })
        })
        .collect();
    let result = serde_json::json!({
        "schemaVersion": 1, "parser": parser, "complete": complete,
        "selection": "full", "tests": tests, "undeclaredSkips": 0
    });
    format!("{RESULT_ARTIFACT_JSON_MARKER}{result}")
}

fn passing_signature_rows() -> Vec<(&'static str, &'static str)> {
    SIGNATURE_IDS.iter().map(|id| (*id, "passed")).collect()
}

#[test]
fn a_structured_result_is_never_free_text_infrastructure_evidence() {
    let mut rows = passing_signature_rows();
    rows.extend([(COLLIDING_ID, "passed"), (COLLIDING_ID, "passed")]);
    let envelope = result_envelope("vitest", &rows, true);
    let tail = "error: script \"test:frontend:scoped\" exited with code 1\n\nExit code: 1";
    let output = format!(" JSON report written to /tmp/cairn-vitest-a/0.json\n{envelope}\n{tail}");
    let parsed = parse_check_output(FRONTEND_COMMAND, &output).expect("the runner's result");
    assert!(
        !parsed.complete,
        "a duplicate identity keeps the result incomplete"
    );
    assert_eq!(
        (parsed.passed, parsed.failed, parsed.suite_failures),
        (4, 0, 0)
    );
    let classification = classify_check_failure(
        FRONTEND_COMMAND,
        Some(1),
        false,
        false,
        Some(&parsed),
        &output,
    )
    .expect("a nonzero exit naming no failure is not an ordinary failure");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);
    assert_ne!(classification.evidence_line, Some(1));

    let truncated = {
        let end = envelope.find("failed to fill whole buffer").unwrap()
            + "failed to fill whole buffer".len();
        envelope[..end].to_string()
    };
    let unknown_schema = envelope.replace("\"schemaVersion\":1", "\"schemaVersion\":9");
    assert_ne!(unknown_schema, envelope);
    for envelope in [truncated, unknown_schema] {
        let output = format!("vitest run\n{envelope}\n{tail}");
        let parsed = parse_check_output(FRONTEND_COMMAND, &output);
        assert!(parsed.is_none(), "{envelope}");
        let classification =
            classify_check_failure(FRONTEND_COMMAND, Some(1), false, false, None, &output);
        assert!(
            classification.as_ref().is_none_or(|classification| {
                classification.kind != CheckFailureKind::Infrastructure
                    && classification.evidence_line != Some(1)
            }),
            "{classification:?}"
        );
    }

    let command = "cargo test --workspace";
    let envelope = result_envelope(
        "nextest",
        &[(
            "cairn-core execution::tests::a_rustc_ended_by (signal: 9, SIGKILL: kill)",
            "passed",
        )],
        false,
    );
    let output = format!("error: could not compile `cairn-core` (lib test)\n{envelope}");
    let parsed = parse_check_output(command, &output);
    assert_eq!(
        classify_check_failure(command, Some(101), false, false, parsed.as_ref(), &output),
        None
    );
}

#[test]
fn evidence_beside_a_structured_result_still_classifies() {
    let tail = "error: script \"test:frontend:scoped\" exited with code 1";

    let envelope = result_envelope("vitest", &passing_signature_rows(), false);
    let output = format!(
        "{envelope}\nsccache: caused by: Failed to send data to or receive data from server\n{tail}"
    );
    let parsed = parse_check_output(FRONTEND_COMMAND, &output).expect("the runner's result");
    let classification = classify_check_failure(
        FRONTEND_COMMAND,
        Some(1),
        false,
        false,
        Some(&parsed),
        &output,
    )
    .expect("a printed transport failure");
    assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
    assert_eq!(classification.evidence_line, Some(1));

    let output = format!("{envelope}\nCAIRN_INFRASTRUCTURE_EXIT: runner lost its cell\n{tail}");
    let classification = classify_check_failure(
        FRONTEND_COMMAND,
        Some(75),
        false,
        false,
        Some(&parsed),
        &output,
    )
    .expect("the script's own marker");
    assert_eq!(classification.kind, CheckFailureKind::Infrastructure);
    assert_eq!(classification.evidence_line, Some(1));

    let mut rows = passing_signature_rows();
    rows[2].1 = "failed";
    let envelope = result_envelope("vitest", &rows, true);
    let output = format!("{envelope}\n{tail}");
    let parsed = parse_check_output(FRONTEND_COMMAND, &output).expect("the runner's result");
    assert_eq!(parsed.failed, 1);
    assert_eq!(parsed.failures[0].name, SIGNATURE_IDS[2]);
    assert_eq!(
        classify_check_failure(
            FRONTEND_COMMAND,
            Some(1),
            false,
            false,
            Some(&parsed),
            &output
        ),
        None
    );
}

#[test]
fn vitest_exiting_without_a_report_is_named_a_runner_error() {
    let output = concat!(
        "failed to load config from /slot-176/vitest.config.ts\n",
        "Error [ERR_MODULE_NOT_FOUND]: Cannot find package 'vitest'\n",
        "Exit code: 1\n"
    );
    let classification =
        classify_check_failure(VITEST_COMMAND, Some(1), false, false, None, output)
            .expect("a Vitest run that produced no report");
    assert_eq!(classification.kind, CheckFailureKind::RunnerError);
}

fn runner_parse(parser: &str, passed: usize, failed: usize) -> ParsedCheckResult {
    ParsedCheckResult {
        schema_version: 1,
        complete: false,
        selection: "unknown".to_string(),
        tests: vec![],
        undeclared_skips: 0,
        parser: parser.to_string(),
        passed,
        failed,
        skipped: 0,
        suite_failures: 0,
        phases: None,
        deferred: 0,
        report: None,
        unverified: None,
        failures: (0..failed)
            .map(|i| crate::check_parsers::CheckFailure {
                name: format!("t{i}"),
                message: None,
            })
            .collect(),
        lint_findings: None,
        target_triple: None,
        compile_diagnostics: Vec::new(),
        plan_audit: None,
        accounting: None,
        ingestion: None,
    }
}

fn audit_block(
    state: &str,
    selection: &str,
    gating: usize,
) -> crate::check_parsers::ParsedPlanAudit {
    let rows: Vec<_> = (0..gating)
        .map(|index| {
            serde_json::json!({
                "id": format!("a.rs|wide-scan|events|{index}"), "status": "failed",
                "file": "a.rs", "rule": "wide-scan", "table": "events",
                "statement": index.to_string(), "lines": [1], "columns": [],
            })
        })
        .collect();
    serde_json::from_value(serde_json::json!({
        "state": state, "selection": selection, "explained": 3, "rows": rows,
    }))
    .unwrap()
}

#[test]
fn a_gating_audit_on_a_green_run_is_an_ordinary_named_failure() {
    use crate::check_parsers::PLAN_AUDIT_EXIT_CODE;
    let mut parse = runner_parse("nextest", 4800, 0);
    parse.plan_audit = Some(audit_block("evaluated", "full", 2));
    assert!(classify_check_failure(
        "bun run test:rust:full",
        Some(PLAN_AUDIT_EXIT_CODE),
        false,
        false,
        Some(&parse),
        "",
    )
    .is_none());
    assert!(parse.exit_is_plan_audits(Some(PLAN_AUDIT_EXIT_CODE)));
    assert!(!parse.exit_is_plan_audits(Some(101)));
}

#[test]
fn only_a_whole_suites_unjudged_audit_refuses_reuse() {
    let result = |state: &str, selection: &str| {
        let mut parse = runner_parse("nextest", 10, 0);
        parse.complete = true;
        parse.selection = selection.to_string();
        parse.plan_audit = Some(audit_block(state, selection, 0));
        parse
    };
    let reusable = |parse: &ParsedCheckResult| {
        check_reuse_decision("bun run test:rust:full", None, Some(parse)).reusable
    };
    assert!(!reusable(&result("not-evaluated", "full")));
    assert!(reusable(&result("not-evaluated", "filtered")));
    assert!(reusable(&result("evaluated", "full")));
}

#[test]
fn sandbox_denial_evidence_is_legible_without_overwriting_command_output() {
    let mut output = "1,412 tests passed".to_string();
    append_sandbox_denial_evidence(
        &mut output,
        &[cairn_common::executor_protocol::SandboxDenialEvidence {
            denial: cairn_common::executor_protocol::SandboxDenial::Path("/tmp/tool-cache".into()),
            operation: Some("file-write-create".into()),
            command: "bunx vitest run".into(),
            stream_id: "turn-checks:1".into(),
        }],
    );

    assert!(output.starts_with("1,412 tests passed"));
}

#[test]
fn lowercase_denial_in_lane_output_stays_an_ordinary_red() {
    let mut output = "--- FAIL: TestRuntimeLock\n    lock_test.go:12: open /run/user/1000/libpod/tmp/alive.lck: permission denied\nFAIL".to_string();
    append_sandbox_denial_evidence(
        &mut output,
        &[cairn_common::executor_protocol::SandboxDenialEvidence {
            denial: cairn_common::executor_protocol::SandboxDenial::Path(
                "/run/user/1000/libpod/tmp/alive.lck".into(),
            ),
            operation: None,
            command: "go test ./...".into(),
            stream_id: "merge-gate:1".into(),
        }],
    );
    assert_eq!(
        classify_check_failure("go test ./...", Some(1), false, false, None, &output),
        None
    );
}

#[test]
fn checkout_settlement_failure_is_not_a_check_verdict_in_either_wire_shape() {
    let account = cairn_fleet::execution_lifetime::CellAccount::default();
    let outcome = CellOutcome::Completed {
        request_id: "request".into(),
        attempt_id: "attempt".into(),
        exit_code: Some(0),
        output: "all tests passed".into(),
        timed_out: false,
        metadata: serde_json::from_value(serde_json::json!({
            "slotId": "slot", "cellEpoch": 1, "startedAtUnixMs": 2, "finishedAtUnixMs": 3,
            "checkoutSettlement": {"cleanupFailure": "index.lock exists"},
        }))
        .unwrap(),
        mutation_delta: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: Some(
            cairn_common::executor_protocol::TrackedModificationEvidence {
                paths: vec!["Cargo.lock".into()],
                files_changed: 1,
                lines_added: 1,
                lines_deleted: 0,
                index_restore_failure: None,
            },
        ),
        node_scratch: None,
    };
    let Err(CheckExecutionFailure::Substrate(failure)) =
        check_result_from_cell_outcome(outcome, &account, || 0)
    else {
        panic!("a zero exit with a dirty checkout must not become a check verdict");
    };
    assert_eq!(
        substrate_failure_kind(&failure),
        CheckFailureKind::Infrastructure
    );
    let diagnostic = failure.diagnostic();
    for evidence in [
        "exit code 0",
        "all tests passed",
        "Cargo.lock",
        "index.lock exists",
    ] {
        assert!(diagnostic.contains(evidence), "{diagnostic}");
    }
    assert!(
        !diagnostic.contains("changes were discarded"),
        "{diagnostic}"
    );

    let legacy = CellOutcome::FailedAfterExecution {
        request_id: "request".into(),
        attempt_id: "attempt".into(),
        diagnostic: "older executor could not restore the checkout".into(),
        started_at_unix_ms: Some(2),
    };
    let Err(CheckExecutionFailure::Substrate(failure)) =
        check_result_from_cell_outcome(legacy, &account, || 0)
    else {
        panic!("a legacy failure must not become a check verdict");
    };
    assert!(failure
        .diagnostic()
        .contains("older executor could not restore the checkout"));
    assert!(failure.provenance().is_none());
}

#[test]
fn tracked_modification_evidence_is_legible_without_overwriting_command_output() {
    let mut output = "cargo check failed with code 101".to_string();
    append_tracked_modification_evidence(
        &mut output,
        Some(
            &cairn_common::executor_protocol::TrackedModificationEvidence {
                paths: vec!["Cargo.lock".into(), "src/generated.rs".into()],
                files_changed: 2,
                lines_added: 4,
                lines_deleted: 1,
                index_restore_failure: None,
            },
        ),
        false,
    );

    assert!(output.starts_with("cargo check failed with code 101"));
}

#[test]
fn an_index_restore_failure_is_named_beside_the_discard() {
    let mut output = String::new();
    append_tracked_modification_evidence(
        &mut output,
        Some(
            &cairn_common::executor_protocol::TrackedModificationEvidence {
                paths: vec!["src/lib.rs".into()],
                files_changed: 1,
                lines_added: 1,
                lines_deleted: 0,
                index_restore_failure: Some(
                    "index restore failed: index.lock exists; 1 path(s) may still be staged".into(),
                ),
            },
        ),
        false,
    );

    assert!(output.contains("checkout cleanup was not verified"));
    assert!(output.ends_with("1 path(s) may still be staged"));
}

#[test]
fn a_rust_lint_red_with_named_sites_still_classifies_cache_corruption() {
    let result = r#"{"schemaVersion":1,"parser":"rust-lint","complete":true,"failures":[{"name":"src-tauri/src/lib.rs:3 E0786","message":"found invalid metadata files"}]}"#;
    let output = format!(
        "error[E0786]: found invalid metadata files for crate `serde`\n\
             = note: failed to mmap file: memory map must have a non-zero length\n\
             Exit code: 1\n{RESULT_ARTIFACT_JSON_MARKER}{result}"
    );
    let parsed = parse_check_output("bun run check:rust", &output).unwrap();
    assert_eq!(parsed.failed, 1);
    let classification = classify_check_failure(
        "bun run check:rust",
        Some(1),
        false,
        false,
        Some(&parsed),
        &output,
    )
    .expect("cache corruption is still classified");
    assert!(classification.cache_corruption);
}

#[test]
fn a_claimed_attempts_silence_keeps_whether_the_check_ran_unknown() {
    use cairn_common::executor_protocol::{
        CellUnavailableReason, ClaimedAttemptAccount as Account,
    };
    let cases = [(Some(Account::Held), Account::NotListed)];
    for (last_progress, final_account) in cases {
        let outcome = CellOutcome::Unavailable {
            reason: CellUnavailableReason::ClaimedAttemptSilent {
                executor_name: "bgsrv-ub".into(),
                quiet_ms: 600_000,
                last_progress,
                final_account,
            },
            diagnostic: "bgsrv-ub gave no account of request r attempt a for 10m00s".into(),
        };
        let CheckExecutionFailure::Substrate(failure) = check_result_from_cell_outcome(
            outcome,
            &cairn_fleet::execution_lifetime::CellAccount::default(),
            || 0,
        )
        .unwrap_err() else {
            panic!("silence is a substrate failure");
        };
        assert_eq!(
            failure.shape(),
            SubstrateFailureShape::OutcomeUnknown,
            "{last_progress:?} -> {final_account:?}"
        );
        let agent = failure.agent_message();
        assert!(agent.contains("bgsrv-ub gave no account"), "{agent}");
    }
}

#[test]
fn a_macos_row_records_the_lanes_attested_nested_seatbelt_state() {
    use cairn_common::executor_protocol::{
        NestedSandboxProbeContext, SandboxCapabilityEvidence, SandboxLauncherClass,
    };
    let floored = SandboxCapabilityEvidence {
        cairn_sandboxed_marker: false,
        nested_sandbox_write_available: false,
        nested_sandbox_write_detail: "nested Seatbelt in-bounds temp write refused (exit Some(71))"
            .into(),
        nested_sandbox_write_context: Some(NestedSandboxProbeContext {
            launcher: SandboxLauncherClass::Unconfined,
            credential_floor_sha256: Some("ab".repeat(32)),
            outer_profile_sha256: Some("cd".repeat(32)),
            fingerprint: Some("ef".repeat(32)),
            measured_at_unix_ms: 1,
        }),
        violation_recovery: None,
    };
    let meta = |platform: &str, sandbox: Option<SandboxCapabilityEvidence>| {
        cairn_common::executor_protocol::CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            load_context: None,
            executor_id: "local".to_string(),
            executor_device_id: "device".to_string(),
            executor_connection_generation: 1,
            cell_id: "slot".to_string(),
            cell_epoch: 1,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: None,
            peak_rss_bytes: None,
            cgroup_memory_peak_bytes: None,
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: None,
            measurement_quality: None,
            environment_fingerprint: "env".to_string(),
            verdict_platform: Some(platform.to_string()),
            verdict_arch: Some("aarch64".to_string()),
            verdict_environment_hash: None,
            sandbox,
            toolchain_fingerprint: None,
            containment: None,
            stop: None,
            cell_origin: None,
            checkout_commit: None,
            test_phase: None,
            build_job_processes: None,
            checkout_settlement: None,
        }
    };
    assert_eq!(
        nested_sandbox_lane(Some(&meta("macos", Some(floored.clone())))).as_deref(),
        Some(
            "unavailable (under the operator credential floor abababababab; launcher unconfined): nested Seatbelt in-bounds temp write refused (exit Some(71))"
        )
    );
    assert_eq!(
        nested_sandbox_lane(Some(&meta("linux", Some(floored.clone())))),
        None
    );
    let mut contextless = floored;
    contextless.nested_sandbox_write_context = None;
    assert_eq!(
        nested_sandbox_lane(Some(&meta("macos", Some(contextless)))),
        None
    );
    assert_eq!(nested_sandbox_lane(Some(&meta("macos", None))), None);
    assert_eq!(nested_sandbox_lane(None), None);
}

#[test]
fn a_lane_green_on_a_rerun_is_never_reused() {
    use crate::check_evidence::rerun_fixture;
    let parsed = crate::check_parsers::parse_check_output(
        "bun run test:rust",
        &rerun_fixture::lane_output(&rerun_fixture::artifact(2)),
    )
    .unwrap();
    assert!(parsed.complete);
    let decision = check_reuse_decision("bun run test:rust", None, Some(&parsed));
    assert!(!decision.reusable);
}

fn failed_results(
    indices: Vec<usize>,
    failure: SubstrateFailure,
) -> std::collections::HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>> {
    indices
        .into_iter()
        .map(|index| {
            (
                index,
                Err(CheckExecutionFailure::Substrate(failure.clone())),
            )
        })
        .collect()
}

fn capacity_outcome(
    indices: [usize; 2],
) -> std::collections::HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>> {
    failed_results(
        indices.to_vec(),
        SubstrateFailure::new(SubstrateFailureShape::Capacity, "no room"),
    )
}

fn retry(
    results: &std::collections::HashMap<usize, Result<CheckExecResult, CheckExecutionFailure>>,
) -> CapacityRetry {
    capacity_retry_decision(results.values(), std::time::Duration::from_secs(2))
}

#[test]
fn no_matching_executor_classifies_immutable_refusals() {
    use super::{infra_repair_domain, SubstrateFailureShape as Shape};
    use crate::cache::InfraRepairDomain as Domain;
    use cairn_common::executor_protocol::{
        CellUnavailableReason, DeclineReason, MachineMeasurement, MachineRole, PlacementRefusal,
        PlacementRejectionReason as Reason, PlacementWorkClass,
    };

    let structural = vec![
        Reason::Drained,
        Reason::SelectorMismatch {
            requested: "os windows".into(),
        },
        Reason::AbsenceExpired {
            absent_since_unix_ms: 1,
        },
        Reason::RoleExcluded {
            role: MachineRole::InferenceOnly,
            work_class: PlacementWorkClass::ReviewChecks,
            publication_leg: false,
        },
        Reason::BuildPrerequisitesMissing {
            project_id: "project".into(),
            script: "build-prerequisites".into(),
            detail: "MISSING helper".into(),
        },
    ];
    let classify = |reasons: Vec<Reason>| {
        let rejected = reasons
            .into_iter()
            .enumerate()
            .map(|(i, reason)| PlacementRefusal {
                drain_blockers: Vec::new(),
                executor_id: format!("machine-{i}"),
                executor_name: format!("machine-{i}"),
                reason,
                outside_target: false,
            })
            .collect();
        check_result_from_cell_outcome(
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::NoMatchingExecutor { rejected },
                diagnostic: "all machines refused".into(),
            },
            &cairn_fleet::execution_lifetime::CellAccount::default(),
            || 0,
        )
        .unwrap_err()
    };
    let CheckExecutionFailure::Substrate(failure) = classify(structural.clone()) else {
        panic!("expected substrate refusal");
    };
    assert_eq!(failure.shape(), Shape::NoMachine);
    assert_eq!(
        infra_repair_domain(Some(failure.shape()), None),
        Domain::Fleet
    );

    for reason in [
        Reason::TelemetryStale {
            measurement: MachineMeasurement::Cpu,
            age_ms: 108_276,
            stale_after_ms: 90_000,
        },
        Reason::TelemetryGap {
            measurement: MachineMeasurement::Cpu,
            gap: cairn_common::wire_vocabulary::MeasurementGap::NotSampled,
        },
        Reason::UpdatePending {
            returns_by_unix_ms: Some(123_000),
        },
        Reason::ProvisioningTurn {
            project_id: "project".into(),
            ahead_request_id: "earlier".into(),
            ahead_waiting_since_unix_ms: 1,
        },
        Reason::Declined {
            reason: DeclineReason::Pressure,
            detail: Some("CPU pressure".into()),
            declined_at_unix_ms: 1,
        },
        Reason::Reconnecting {
            returns_by_unix_ms: 123_000,
        },
    ] {
        let description = reason.describe();
        let mut reasons = structural.clone();
        reasons.push(reason);
        let CheckExecutionFailure::Substrate(failure) = classify(reasons) else {
            panic!("expected substrate refusal");
        };
        assert_eq!(failure.shape(), Shape::Capacity, "{description}");
        assert_eq!(
            infra_repair_domain(Some(failure.shape()), None),
            Domain::Head
        );
        assert_eq!(
            retry(&failed_results(vec![0], failure)),
            CapacityRetry::Surface,
            "a terminal placement refusal must not restart its bounded wait"
        );
    }
}

#[test]
fn a_preempted_check_is_a_named_non_verdict_presented_again() {
    use cairn_fleet::execution_lifetime::Preemption;
    use cairn_fleet::execution_lifetime::{CancelCause, CellAccount};
    let preemption = Preemption {
        deployment: "dsv4f-tp2".into(),
        model: "DeepSeek-V4-Flash".into(),
        executor: "bginf-sp1".into(),
        need_bytes: 100 << 30,
        free_bytes: 60 << 30,
        resident_bytes: 35 << 30,
    };
    let account = CellAccount {
        cancel_cause: Some(CancelCause::Preempted(std::sync::Arc::new(preemption))),
        ..CellAccount::default()
    };
    let cancelled = CellOutcome::Cancelled {
        request_id: "r".into(),
        attempt_id: "a".into(),
    };
    let Err(CheckExecutionFailure::Substrate(failure)) =
        check_result_from_cell_outcome(cancelled, &account, || 0)
    else {
        panic!("a preemption is a substrate non-verdict, not a cancellation");
    };
    assert_eq!(failure.shape(), SubstrateFailureShape::CommandPreempted);
    let kind = substrate_failure_kind(&failure);
    assert_eq!(kind, CheckFailureKind::Capacity);
    assert_eq!(
        infra_repair_domain(Some(failure.shape()), Some(kind)),
        InfraRepairDomain::Head
    );

    let stopped = stopped_command_failure(
        &cairn_common::executor_protocol::CommandStop::Cancelled,
        "",
        serde_json::from_value(serde_json::json!({
            "executorId": "e-1", "slotId": "slot", "cellEpoch": 1,
            "startedAtUnixMs": 1, "finishedAtUnixMs": 2,
        }))
        .unwrap(),
        &account,
    );
    let CheckExecutionFailure::Substrate(stopped) = stopped else {
        panic!("a stopped preempted command is the same non-verdict");
    };
    assert_eq!(stopped.shape(), SubstrateFailureShape::CommandPreempted);
    assert!(stopped.provenance().is_some(), "it names where it ran");

    let outcome = failed_results(vec![0, 1], failure);
    assert!(matches!(retry(&outcome), CapacityRetry::Again { .. }));
}

#[test]
fn capacity_is_represented_but_structural_failure_surfaces() {
    assert!(matches!(
        retry(&capacity_outcome([0, 1])),
        CapacityRetry::Again { .. }
    ));
    let structural = failed_results(
        vec![0],
        SubstrateFailure::new(SubstrateFailureShape::NoMachine, "no machine"),
    );
    assert_eq!(retry(&structural), CapacityRetry::Surface);
}

#[test]
fn all_retired_candidates_are_represented_for_fresh_placement() {
    let all_dirty = failed_results(
        vec![0, 1],
        SubstrateFailure::new(
            SubstrateFailureShape::EnvironmentRetired,
            "every selected slot was quarantined",
        ),
    );
    assert!(matches!(retry(&all_dirty), CapacityRetry::Again { .. }));
}

#[test]
fn a_completion_racing_slot_retirement_is_never_represented() {
    let mut outcome = failed_results(
        vec![0],
        SubstrateFailure::new(
            SubstrateFailureShape::EnvironmentRetired,
            "selected slot was quarantined",
        ),
    );
    outcome.insert(
        1,
        Ok(CheckExecResult {
            exit_code: Some(0),
            output: "ran once".into(),
            timed_out: false,
            duration_ms: Some(1),
            provenance: None,
            unapplied_changes: Vec::new(),
            publication: None,
        }),
    );
    assert_eq!(
        retry(&outcome),
        CapacityRetry::Surface,
        "re-presenting after any completion could execute the command twice"
    );
}

const KILLED_CORE_TEST_TAIL: &str = "   Compiling cairn-core v0.13.1 (/home/dev/.cairn-exec/build-slots/cairn/slot-212/src-tauri/os/cairn-core)\n\
        error: could not compile `cairn-core` (lib test)\n\
        \n\
        Caused by:\n\
        \x20 process didn't exit successfully: `/home/dev/.rustup/toolchains/1.97.1-x86_64-unknown-linux-gnu/bin/rustc --crate-name cairn_core --edition=2021 os/cairn-core/src/lib.rs --test --cfg 'feature=\"test-utils\"'` (signal: 9, SIGKILL: kill)\n\
        error: script \"test:rust\" exited with code 101";
