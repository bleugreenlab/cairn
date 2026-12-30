use super::*;
use crate::check_parsers::ParsedCheckResult;
use crate::failure::CheckFailureKind;

fn reusable_test_result() -> ParsedCheckResult {
    ParsedCheckResult {
        schema_version: 1,
        complete: true,
        selection: "full".to_string(),
        tests: vec![crate::check_parsers::CheckTestResult {
            id: "suite::passes".to_string(),
            status: "passed".to_string(),
            duration_ms: Some(1),
            attempts: 1,
            retried: false,
            flaky: false,
            failure_message: None,
            skip_reason: None,
            skip_declaration: None,
            skip_declaration_source: None,
            started_offset_ms: None,
        }],
        undeclared_skips: 0,
        parser: "nextest".to_string(),
        passed: 1,
        failed: 0,
        suite_failures: 0,
        phases: None,
        deferred: 0,
        report: None,
        skipped: 0,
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
fn strict_reuse_policy_accepts_only_complete_stable_test_green() {
    let result = reusable_test_result();
    assert!(check_reuse_decision("bun run test:rust", None, Some(&result)).reusable);

    let mut incomplete = result.clone();
    incomplete.complete = false;
    assert!(!check_reuse_decision("bun run test:rust", None, Some(&incomplete)).reusable);

    let mut empty = result.clone();
    empty.selection = "empty".to_string();
    empty.passed = 0;
    assert!(!check_reuse_decision("bun run test:rust", None, Some(&empty)).reusable);

    let mut retried = result.clone();
    retried.tests[0].attempts = 2;
    retried.tests[0].retried = true;
    assert!(!check_reuse_decision("bun run test:rust", None, Some(&retried)).reusable);

    let mut flaky = result.clone();
    flaky.tests[0].flaky = true;
    assert!(!check_reuse_decision("bun run test:rust", None, Some(&flaky)).reusable);

    let mut undeclared = result;
    undeclared.undeclared_skips = 1;
    assert!(!check_reuse_decision("bun run test:rust", None, Some(&undeclared)).reusable);
}

#[test]
fn complete_genuine_verdicts_reuse_but_infrastructure_never_does() {
    assert!(check_reuse_decision("bunx tsc --noEmit", None, None).reusable);
    assert!(
        !check_reuse_decision(
            "bunx tsc --noEmit",
            Some(CheckFailureKind::Infrastructure),
            None,
        )
        .reusable
    );
}

use crate::check_parsers::RUST_LINT_PARSER;
use crate::failure::classify_check_failure;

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
        (crate::check_parsers::ESLINT_PARSER, "bun run check:lint"),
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
        lint_findings: Some(crate::check_parsers::LintFindings {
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
