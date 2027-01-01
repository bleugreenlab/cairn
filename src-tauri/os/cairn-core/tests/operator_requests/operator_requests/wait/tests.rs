use cairn_common::requests::{
    FencedCommandExecutorReport, FencedCommandReport, RequestAttemptOutcome, RequestKind,
    RequestState,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::operator_requests::wait::testing::*;
use cairn_core::operator_requests::wait::*;
use cairn_core::runs::tool_use_correlation::Claim;
use cairn_core_base::storage::LocalDb;
use serde_json::{json, Value};
use std::time::Duration;

fn fenced(ran: bool, exit_code: Option<i32>, output: &str) -> Value {
    json!({"evidence": FencedCommandReport {
        ran,
        not_run_reason: None,
        exit_code,
        timed_out: false,
        duration_ms: Some(2_500),
        output: output.into(),
        output_bytes: Some(output.len() as u64),
        environment: None,
        sandbox: None,
        executor: Some(FencedCommandExecutorReport {
            executor_id: "exec-id".into(),
            device_id: "device".into(),
            name: "bbs".into(),
            executor_build_id: "build-7".into(),
            connection_generation: 3,
            hostname: None,
        }),
        cell_request_id: "cell".into(),
        cell_attempt_id: "cell-attempt".into(),
        detail: Some("scratch written back".into()),
        landed_commit: None,
        sealed_commit: None,
        base: None,
        sandbox_refusal: None,
        sandbox_denials: Vec::new(),
        stopped: None,
        teardown: None,
        started_at_ms: None,
        checkout_notes: Vec::new(),
    }, "builtCommit": null})
}

#[test]
fn a_rerun_reports_both_attempts_and_that_the_command_ran_twice() {
    let mut report = fenced(true, Some(0), "Filtering the log data\n2026-12-05 entry");
    report["evidence"]["environment"] = json!({"source":"login shell /bin/zsh","names":["PATH"]});
    report["evidence"]["sandbox"] = json!("operatorUnsandboxed");
    report["evidence"]["sandboxRefusal"] = json!({
        "sandbox": "credentialFloor", "exitCode": 64, "timedOut": false,
        "refusal": {"signature": "cannotRunWhileSandboxed", "line": "log: Cannot run while sandboxed"},
        "durationMs": 400, "output": "log: Cannot run while sandboxed\n", "outputBytes": 32,
        "cellAttemptId": "cell-attempt"
    });
    let done = with_attempt(
        request(RequestKind::FencedCommand, RequestState::Done),
        "a1",
        RequestAttemptOutcome::Done,
        report,
    );
    let text = render_outcome(&done);
    for said in [
        "the act ran and the command exited 0.",
        "Ran in: bash, login shell /bin/zsh; passed PATH, with no sandbox",
        "Ran twice. The first attempt, under the credential floor, exited 64 with `log: Cannot run while sandboxed` after 400 ms; Cairn ran the whole command again from the start with no sandbox, so anything before that point ran twice.",
        "First attempt's output:\n```text\nlog: Cannot run while sandboxed\n```",
    ] {
        assert!(text.contains(said), "{said}\n---\n{text}");
    }
    let first = text.find("First attempt's output").unwrap();
    let second = text.find("Filtering the log data").unwrap();
    assert!(first < second, "{text}");

    let mut floored = fenced(true, Some(2), "failed");
    floored["evidence"]["environment"] = json!({"source":"login shell /bin/zsh","names":[]});
    floored["evidence"]["sandbox"] = json!("credentialFloor");
    let text = render_outcome(&with_attempt(
        request(RequestKind::FencedCommand, RequestState::Done),
        "a1",
        RequestAttemptOutcome::Done,
        floored,
    ));
    assert!(
        text.contains("Ran in: bash, login shell /bin/zsh, under the credential floor"),
        "{text}"
    );
    assert!(!text.contains("Ran twice"), "{text}");
}

#[test]
fn a_non_zero_exit_is_an_act_that_ran_and_output_cannot_close_its_fence() {
    let failed = with_attempt(
        request(RequestKind::FencedCommand, RequestState::Done),
        "a1",
        RequestAttemptOutcome::Done,
        fenced(true, Some(101), "```\nerror[E0425]"),
    );
    let text = render_outcome(&failed);
    assert!(
        text.contains("the act ran and the command exited 101."),
        "{text}"
    );
    assert!(text.contains("````text\n```\nerror[E0425]\n````"), "{text}");
}

#[test]
fn a_ran_report_returns_exit_status_output_and_environment() {
    let mut report = fenced(true, Some(0), "Logged in\n\nstderr:\nwarn");
    report["evidence"]["environment"] =
        json!({"source":"login shell /bin/zsh","names":["GH_HOST","PATH","SHELL"]});
    report["evidence"]["sandboxDenials"] = json!([
        {"denial": {"scope": "path", "path": "/Users/op/.aws/credentials"},
         "operation": "file-read-data", "command": "aws", "streamId": "s:0"},
        {"denial": {"scope": "command"}, "command": "aws", "streamId": "s:0"}
    ]);
    let done = with_attempt(
        request(RequestKind::FencedCommand, RequestState::Done),
        "a1",
        RequestAttemptOutcome::Done,
        report,
    );
    let text = render_outcome(&done);
    assert!(
        text.contains("the act ran and the command exited 0."),
        "{text}"
    );
    assert!(text.contains("Output (stdout, then stderr"), "{text}");
    assert!(text.contains("Logged in\n\nstderr:\nwarn"), "{text}");
    let denied = text
        .find("Sandbox denied: file-read-data on /Users/op/.aws/credentials\nSandbox denied: access (no path recovered)\n")
        .unwrap_or_else(|| panic!("{text}"));
    assert!(denied < text.find("Output (stdout").unwrap(), "{text}");
    assert!(
        text.contains("Ran in: bash, login shell /bin/zsh; passed GH_HOST, PATH, SHELL"),
        "{text}"
    );
    assert!(!text.contains("continue:"), "{text}");
}

#[test]
fn a_failed_cleanup_shows_beside_the_exit_code_and_before_the_output() {
    let mut report = fenced(true, Some(0), "installed");
    report["evidence"]["checkoutNotes"] = json!([
        {"kind": "cleanupFailed", "text": "Checkout cleanup failed: device busy"}
    ]);
    let text = render_outcome(&with_attempt(
        request(RequestKind::FencedCommand, RequestState::Done),
        "a1",
        RequestAttemptOutcome::Done,
        report,
    ));
    let exited = text.find("the command exited 0.").unwrap();
    let note = text
        .find("\nCheckout cleanup failed: device busy\n")
        .unwrap();
    let output = text.find("installed").unwrap();
    assert!(exited < note && note < output, "{text}");
}

#[test]
fn a_large_output_pages_with_a_continue_footer() {
    let output: String = (0..20_000).map(|n| format!("line {n}\n")).collect();
    let large = with_attempt(
        request(RequestKind::FencedCommand, RequestState::Done),
        "a1",
        RequestAttemptOutcome::Done,
        fenced(true, Some(0), &output),
    );
    let text = render_outcome(&large);
    assert!(text.len() < OUTPUT_WINDOW_BYTES + 2_000, "{}", text.len());
    let offset: usize = text
        .split("continue: cairn://requests/r1?section=output&offset=")
        .nth(1)
        .and_then(|rest| rest.split(']').next())
        .and_then(|n| n.parse().ok())
        .unwrap_or_else(|| panic!("no continue footer: {}", &text[text.len() - 300..]));
    let next = output.lines().nth(offset).unwrap();
    assert!(!text.contains(&format!("\n{next}\n")), "{next} was shown");
    assert!(text.contains(&format!("\nline {}\n", offset - 1)));
    assert!(text.contains("line 19999"));
}

#[test]
fn a_timed_out_command_resumes_as_timed_out() {
    let mut report = fenced(true, None, "Command timed out after 1000ms\n\npartial");
    report["evidence"]["timedOut"] = json!(true);
    let timed_out = with_attempt(
        request(RequestKind::FencedCommand, RequestState::Done),
        "a1",
        RequestAttemptOutcome::Done,
        report,
    );
    let text = render_outcome(&timed_out);
    assert!(
        text.contains("the act ran and the command timed out."),
        "{text}"
    );
    assert!(text.contains("partial"), "{text}");
}

#[test]
fn a_pre_effect_failure_returns_its_reason_and_says_the_request_reopened() {
    let reopened = with_attempt(
        request(RequestKind::FencedCommand, RequestState::Open),
        "a1",
        RequestAttemptOutcome::Failed,
        json!({"phase":"before_dispatch","error":"the branch head moved"}),
    );
    let text = render_outcome(&reopened);
    assert!(
        text.contains("failed before it ran; nothing ran. Reason: the branch head moved"),
        "{text}"
    );
}

#[test]
fn an_inconclusive_attempt_says_its_effects_are_unknown_and_not_retried() {
    let lost = with_attempt(
        request(RequestKind::FencedCommand, RequestState::Failed),
        "a1",
        RequestAttemptOutcome::Inconclusive,
        json!({"phase":"dispatch","error":"link lost"}),
    );
    let text = render_outcome(&lost);
    assert!(
        text.contains("is inconclusive. Reason: link lost"),
        "{text}"
    );
}

#[test]
fn only_an_attempt_reported_after_filing_ends_the_wait() {
    let open = request(RequestKind::FencedCommand, RequestState::Open);
    assert!(!reached(&open, None, &[]));
    let reopened = with_attempt(
        open,
        "earlier",
        RequestAttemptOutcome::Failed,
        json!({"phase":"before_claim","error":"executor gone"}),
    );
    assert!(
        !reached(&reopened, None, &["earlier".into()]),
        "a joiner waits past an older failure"
    );
    assert!(
        reached(&reopened, None, &[]),
        "the filer of that attempt is answered by it"
    );
}

#[test]
fn wait_defaults_by_kind_is_stripped_and_a_non_boolean_is_refused_by_name() {
    let filing = |extra: Value| {
        let mut payload = json!({"kind":"rebuild","rationale":"r"});
        payload
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        payload
    };
    assert_eq!(wait_requested(&json!({"kind":"fenced_command"})), Ok(true));
    assert_eq!(wait_requested(&json!({"kind":"rebuild"})), Ok(false));
    assert_eq!(
        wait_requested(&json!({"kind":"fenced_command","wait":false})),
        Ok(false)
    );
    assert_eq!(
        wait_requested(&json!({"kind":"rebuild","wait":true})),
        Ok(true)
    );
    let parsed = split_filing(&filing(json!({"wait":true}))).unwrap();
    assert!(parsed.wait);
    assert_eq!(parsed.input.kind, RequestKind::Rebuild);
    let flat = split_filing(&json!({
        "kind":"fenced_command","command":"gh auth status","rationale":"r","timeout":5_000
    }))
    .unwrap();
    assert!(flat.wait);
    assert!(flat.adjustments.is_empty());
    assert_eq!(
        flat.input.target,
        Some(json!({"command":"gh auth status","timeout":5_000}))
    );
    assert!(split_filing(&filing(json!({"command":"ls"}))).is_err());
    for bad in [json!("yes"), json!(1), json!(null), json!({"until":"done"})] {
        let error = split_filing(&filing(json!({ "wait": bad }))).unwrap_err();
        assert!(error.contains("`wait`"), "{error}");
    }
    assert!(split_filing(&filing(json!({"wait":false,"status":"done"}))).is_err());
}

#[test]
fn the_hand_off_matcher_names_only_a_waiting_requests_append() {
    let call = |payload: Value| json!({"changes":[{"target":"cairn://requests","mode":"append","payload":payload}]});
    assert!(files_a_request(
        "mcp__cairn__write",
        &call(json!({"kind":"fenced_command"}))
    ));
    let mut agy_input = call(json!({"kind":"fenced_command"}));
    agy_input["toolSummary"] = json!("File the request and wait");
    let event = json!({"toolUses":[{
        "id":"agy-request", "name":"mcp__cairn__write", "input":agy_input
    }]})
    .to_string();
    assert_eq!(
        cairn_core::runs::tool_use_correlation::claim_from_events(
            &[event],
            &std::collections::HashSet::new(),
            files_a_request,
        ),
        Claim::One("agy-request".into())
    );
    assert!(!files_a_request(
        "mcp__cairn__write",
        &call(json!({"kind":"fenced_command","wait":false}))
    ));
    assert!(!files_a_request(
        "mcp__cairn__run",
        &call(json!({"kind":"fenced_command"}))
    ));
}

async fn seeded() -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(root.join("wait.db"))
        .await
        .unwrap();
    local
        .execute_script(
            "INSERT INTO request_cohorts(id,workspace_id,kind,state,created_at,updated_at)
             VALUES('wait-cohort','default','rebuild','open',1,1);
             INSERT INTO requests(id,workspace_id,kind,target_identity,cohort_id,state,created_at,updated_at)
             VALUES('wait-request','default','rebuild','install','wait-cohort','open',1,1);
             INSERT INTO request_cohort_members(cohort_id,request_id)
             VALUES('wait-cohort','wait-request');",
        )
        .await
        .unwrap();
    let search = std::sync::Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(root.join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        std::sync::Arc::new(cairn_core_base::db::DbState::new(
            std::sync::Arc::new(local),
            search,
        )),
        std::sync::Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.turn_end_tails.set_inline(true);
    orch.fleet.enter_test_admission();
    orch
}

async fn decline_and_deliver(orch: &Orchestrator) {
    orch.db
        .local
        .execute_script(
            "UPDATE requests SET state='declined',report_json='{\"decision\":\"declined\",\"reason\":\"not on a Friday\"}' WHERE id='wait-request';
             INSERT INTO request_outbox(id,request_id,kind,payload_json,created_at)
             VALUES('wait-changed','wait-request','changed','{}',1);",
        )
        .await
        .unwrap();
    cairn_core::operator_requests::delivery::drain_once(orch)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_held_call_returns_the_outcome_when_its_change_is_delivered() {
    let orch = seeded().await;
    let held = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            hold_inline(&orch, "wait-request", None, &[], Duration::from_secs(30)).await
        })
    };
    tokio::task::yield_now().await;
    decline_and_deliver(&orch).await;
    let settled = tokio::time::timeout(Duration::from_secs(10), held)
        .await
        .expect("the delivered change wakes the held call")
        .unwrap()
        .unwrap()
        .expect("an outcome inside the budget");
    assert!(render_outcome(&settled).contains("not on a Friday"));
}

#[tokio::test]
async fn inline_wait_reads_only_its_contributions_withdrawal_on_an_open_card() {
    let orch = seeded().await;
    orch.db.local.execute_script(
        "INSERT INTO request_requesters(id,request_id,origin_uri,run_id,principal_json,wake_destination,rationale,requirements_json,normalized_target_json,filing_key,active,created_at,withdrawal_json)
         VALUES
             ('withdrawn','wait-request','issue-a','run-a','{\"kind\":\"agent\",\"node\":\"cairn://p/cairn/1/1/builder\"}','home-a','a','{}','{}','a',0,1,'{\"withdrawer_uri\":\"cairn://p/cairn/t/t-parent\",\"reason\":\"obsolete\",\"at\":2}'),
             ('active','wait-request','issue-b','run-b','{\"kind\":\"agent\",\"node\":\"cairn://p/cairn/2/1/builder\"}','home-b','b','{}','{}','b',1,1,NULL);",
    ).await.unwrap();
    let outcome = hold_inline(
        &orch,
        "wait-request",
        Some("withdrawn"),
        &[],
        Duration::from_secs(1),
    )
    .await
    .unwrap()
    .expect("withdrawal answers without settling the card");
    assert_eq!(outcome.state, RequestState::Open);
    let answer = scrubbed_outcome(&outcome, Some("withdrawn"));
    assert!(answer.contains("cairn://p/cairn/t/t-parent"), "{answer}");
    assert!(answer.contains("obsolete"), "{answer}");
    assert!(!reached(&outcome, Some("active"), &[]));
    assert!(
        !reached(&outcome, None, &[]),
        "old parked rows retain card-level behavior"
    );
}

#[tokio::test]
async fn an_already_settled_request_returns_at_once_and_an_open_one_hands_off_at_the_budget() {
    let orch = seeded().await;
    let open = hold_inline(&orch, "wait-request", None, &[], Duration::from_millis(50))
        .await
        .unwrap();
    assert!(open.is_none(), "an open request outlives a short budget");
    decline_and_deliver(&orch).await;
    let settled = tokio::time::timeout(
        Duration::from_secs(1),
        hold_inline(&orch, "wait-request", None, &[], Duration::from_secs(30)),
    )
    .await
    .expect("a settled request needs no signal")
    .unwrap();
    assert_eq!(settled.unwrap().state, RequestState::Declined);
}
