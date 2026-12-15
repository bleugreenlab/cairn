//! A run request the filer's own `run` already runs is carried out through
//! that `run` and never filed (cairn/9530), end to end through the `write`
//! verb on a real test executor.

use crate::mcp_run_execution_fixtures::*;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::Fence;
use cairn_mcp::handlers::write::handle_write;
use serde_json::{json, Value};

/// The test executor's own reference: the filing names it, as an agent names
/// a machine.
const EXECUTOR: &str = "test-executor";

fn filing(cwd: &str, run_id: &str, payload: Value) -> McpCallbackRequest {
    McpCallbackRequest {
        tool: "write".to_string(),
        ..request(
            cwd,
            Some(run_id),
            json!({"changes": [{"target": "cairn://requests", "mode": "append", "payload": payload}]}),
        )
    }
}

async fn file(orch: &Orchestrator, cwd: &str, run_id: &str, payload: Value) -> String {
    handle_write(orch, &filing(cwd, run_id, payload)).await
}

async fn requests_filed(db: &cairn_core::internal::storage::LocalDb) -> i64 {
    count(db, "SELECT COUNT(*) FROM requests").await
}

/// Under fence `allow`, a waiting filing runs on the named executor through
/// `run`, answers with its output under one `Adjusted:` line, and files
/// nothing. A command that exits non-zero still ran: the item is applied and
/// the run's text carries its exit status.
#[tokio::test]
async fn a_fence_allow_filing_runs_through_run_and_files_nothing() {
    let run_id = "direct-run-allow";
    let (_temp, db, orch, cwd) = setup(run_id).await;
    let report = file(
        &orch,
        &cwd,
        run_id,
        json!({"kind":"fenced_command","command":"echo hi-from-direct-run","rationale":"probe","executor":EXECUTOR}),
    )
    .await;
    for said in [
        "Ran directly through `run` on",
        "nothing was filed",
        "Adjusted: `payload.kind` `fenced_command` (an operator request)",
        "executor:{name:",
        "your fence is `allow`",
        "hi-from-direct-run",
    ] {
        assert!(report.contains(said), "{said}: {report}");
    }
    assert_eq!(requests_filed(&db).await, 0, "{report}");

    // A cwd the checkout lacks fails its `cd` and runs nothing more, and the
    // item is still applied: the command ran.
    let report = file(
        &orch,
        &cwd,
        run_id,
        json!({"kind":"fenced_command","command":"echo unreachable","cwd":"no-such-dir","rationale":"probe","executor":EXECUTOR}),
    )
    .await;
    let parsed: Value = serde_json::from_str(&report).unwrap();
    assert_eq!(
        parsed["applied"].as_array().map(Vec::len),
        Some(1),
        "{report}"
    );
    assert!(report.contains("Exit code"), "{report}");
    assert!(!report.contains("\nunreachable"), "{report}");

    // A cwd that leaves the checkout is refused as filing refuses it.
    let report = file(
        &orch,
        &cwd,
        run_id,
        json!({"kind":"fenced_command","command":"pwd","cwd":"../x","rationale":"probe","executor":EXECUTOR}),
    )
    .await;
    assert!(
        report.contains("must be a directory inside the checkout"),
        "{report}"
    );
    assert_eq!(requests_filed(&db).await, 0, "{report}");
}

/// A filing that does not wait answers with the batch's handle at once; the
/// batch runs on detached, recorded with why, and its result arrives as a
/// notice. Nothing is filed and the call never parks.
#[tokio::test]
async fn wait_false_answers_with_the_batch_handle_at_once() {
    let run_id = "direct-run-nowait";
    let (_temp, db, orch, cwd) = setup(run_id).await;
    let report = file(
        &orch,
        &cwd,
        run_id,
        json!({"kind":"fenced_command","command":"echo later","rationale":"probe","executor":EXECUTOR,"wait":false}),
    )
    .await;
    assert!(report.contains("Ran directly through `run` on"), "{report}");
    assert!(
        report.contains("its run request was filed with wait:false"),
        "{report}"
    );
    let parsed: Value = serde_json::from_str(&report).unwrap();
    let data = &parsed["applied"][0]["data"];
    assert_eq!(data["ranBy"], "run", "{report}");
    assert_eq!(data["posture"], "fence_allow", "{report}");
    assert!(data["batch"].is_string(), "{report}");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM run_batch_detached WHERE reason = 'its run request was filed with wait:false'"
        )
        .await,
        1,
        "{report}"
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM agent_waits").await, 0);
    assert_eq!(requests_filed(&db).await, 0, "{report}");
}

/// Whether a filing reached the operator-request path: it was filed, or that
/// path refused it as unavailable here, either because the kind's consumer is
/// not registered on this orchestrator or because the executor's credential
/// floor is not measured refused. Only the filing path says either.
async fn reached_filing(db: &cairn_core::internal::storage::LocalDb, report: &str) -> bool {
    requests_filed(db).await == 1
        || report
            .to_lowercase()
            .contains("fenced_command is unavailable")
}

/// `sandbox: "none"` and a declared filing ask for what only the operator's
/// act gives, so even under fence `allow` they reach the filing path, as does
/// an ordinary command from a fenced run.
#[tokio::test]
async fn a_sandbox_none_declared_or_fenced_filing_is_filed_as_before() {
    let run_id = "direct-run-unsandboxed";
    let (_temp, db, orch, cwd) = setup(run_id).await;
    let report = file(
        &orch,
        &cwd,
        run_id,
        json!({"kind":"fenced_command","command":"echo hi","sandbox":"none","rationale":"probe","executor":EXECUTOR,"wait":false}),
    )
    .await;
    assert!(!report.contains("Ran directly"), "{report}");
    assert!(reached_filing(&db, &report).await, "{report}");

    // A declared filing is the operator's act by definition, so it reaches
    // the filing path too.
    let report = file(
        &orch,
        &cwd,
        run_id,
        json!({"kind":"fenced_command","declared":"bump","rationale":"probe","executor":EXECUTOR,"wait":false}),
    )
    .await;
    assert!(!report.contains("Ran directly"), "{report}");
    assert!(reached_filing(&db, &report).await, "{report}");

    let run_id = "direct-run-fenced";
    let (_temp, db, orch, cwd) = setup_with_agent(run_id, true, fenced_agent()).await;
    let report = file(
        &orch,
        &cwd,
        run_id,
        json!({"kind":"fenced_command","command":"echo hi","rationale":"probe","executor":EXECUTOR,"wait":false}),
    )
    .await;
    assert!(!report.contains("Ran directly"), "{report}");
    assert!(reached_filing(&db, &report).await, "{report}");
}

fn fenced_agent() -> cairn_core::models::AgentSnapshot {
    cairn_core::models::AgentSnapshot {
        fence: Some(Fence::Ask),
        ..agent_snapshot()
    }
}

/// Under fence `ask`, a check the project declares and a dev command the
/// operator accepted each run through `run`, named by their own posture, and
/// nothing is filed. A `cd` prefix the filing's `cwd` adds makes the same
/// command no longer the declared one, so it is filed instead.
#[tokio::test]
async fn a_declared_check_and_an_accepted_dev_command_run_under_a_fence() {
    let run_id = "direct-run-carveouts";
    let (temp, db, orch, cwd) = setup_with_agent(run_id, true, fenced_agent()).await;
    let repo = temp.path().join("project");
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    std::fs::write(
        repo.join(".cairn/config.yaml"),
        "terminalCommands:\n- name: Dev\n  command: echo dev-direct\nchecks:\n  probe:\n    command: echo check-direct\n    when: review\n",
    )
    .unwrap();
    git(&repo, &["add", ".cairn/config.yaml"]);
    git(
        &repo,
        &["commit", "-m", "declare a check and a dev command"],
    );
    let project_id = db
        .query_opt_text("SELECT id FROM projects LIMIT 1", ())
        .await
        .unwrap()
        .expect("the fixture's project");
    cairn_core::projects::library_trust::trust_for_test(&db, &project_id).await;
    cairn_config::settings::set_accepted_fence_command(
        &orch.config_dir,
        &project_id,
        "echo dev-direct",
        true,
    )
    .unwrap();

    for (command, posture, output) in [
        ("echo check-direct", "declared_check", "check-direct"),
        ("echo dev-direct", "accepted_dev_command", "dev-direct"),
    ] {
        let report = file(
            &orch,
            &cwd,
            run_id,
            json!({"kind":"fenced_command","command":command,"rationale":"probe","executor":EXECUTOR}),
        )
        .await;
        let parsed: Value = serde_json::from_str(&report).unwrap();
        assert_eq!(parsed["applied"][0]["data"]["posture"], posture, "{report}");
        assert!(report.contains(output), "{report}");
        assert_eq!(requests_filed(&db).await, 0, "{report}");
    }

    let report = file(
        &orch,
        &cwd,
        run_id,
        json!({"kind":"fenced_command","command":"echo check-direct","cwd":"sub","rationale":"probe","executor":EXECUTOR,"wait":false}),
    )
    .await;
    assert!(!report.contains("Ran directly"), "{report}");
    assert!(reached_filing(&db, &report).await, "{report}");
}

/// A waiting filing whose run outlives its call's window never parks the
/// write: it answers with the batch's handle, recorded with why, and no wait
/// is written.
#[tokio::test]
async fn a_waiting_run_past_its_window_detaches_and_never_parks() {
    let run_id = "direct-run-past-window";
    let (_temp, db, orch, cwd) = setup(run_id).await;
    // A short stated bound leaves the nested run no window to hold past.
    let request = McpCallbackRequest {
        answer_bound_ms: Some(6_000),
        ..filing(
            &cwd,
            run_id,
            json!({"kind":"fenced_command","command":"sleep 12; echo late","timeout":60_000,"rationale":"probe","executor":EXECUTOR}),
        )
    };
    let started = std::time::Instant::now();
    let report = handle_write(&orch, &request).await;
    assert!(
        started.elapsed() < std::time::Duration::from_secs(11),
        "answered after {:?}: {report}",
        started.elapsed()
    );
    assert!(report.contains("Ran directly through `run` on"), "{report}");
    assert!(
        report.contains("it runs inside a write's run request, which cannot suspend for it"),
        "{report}"
    );
    let parsed: Value = serde_json::from_str(&report).unwrap();
    assert!(
        parsed["applied"][0]["data"]["batch"].is_string(),
        "{report}"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM run_batch_detached WHERE reason = 'it runs inside a write''s run request, which cannot suspend for it'"
        )
        .await,
        1,
        "{report}"
    );
    assert_eq!(count(&db, "SELECT COUNT(*) FROM agent_waits").await, 0);
    assert_eq!(requests_filed(&db).await, 0, "{report}");
}
