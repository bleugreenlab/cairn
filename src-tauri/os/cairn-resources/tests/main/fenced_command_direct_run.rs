use crate::mcp_run_execution_fixtures::*;

use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::Fence;
use cairn_mcp::handlers::write::handle_write;
use serde_json::{json, Value};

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

async fn requests_filed(db: &cairn_core_base::storage::LocalDb) -> i64 {
    count(db, "SELECT COUNT(*) FROM requests").await
}

pub(crate) async fn await_declared_timeout(db: &cairn_core_base::storage::LocalDb, ms: i64) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while db
            .query_opt_i64(
                "SELECT 1 FROM run_batch_requests WHERE declared_timeout_ms = ?1 LIMIT 1",
                cairn_db::turso::params![ms],
            )
            .await
            .unwrap()
            .is_none()
        {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no run batch declared a timeout of {ms} ms"));
}

#[tokio::test]
async fn a_fence_allow_filing_runs_through_run_and_files_nothing() {
    let run_id = "direct-run-allow";
    let (_temp, db, orch, cwd) = setup(run_id).await;
    let report = file(
        &orch,
        &cwd,
        run_id,
        json!({"kind":"fenced_command","command":"echo hi-from-direct-run","rationale":"probe","executor":EXECUTOR,"timeout":"90s"}),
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
    assert!(!report.contains("Timeout:"), "{report}");
    await_declared_timeout(&db, 90_000).await;
    assert_eq!(requests_filed(&db).await, 0, "{report}");

    let report = file(
        &orch,
        &cwd,
        run_id,
        json!({"kind":"fenced_command","command":"echo unreachable","cwd":"no-such-dir","rationale":"probe","executor":EXECUTOR,"timeout":"15m"}),
    )
    .await;
    let parsed: Value = serde_json::from_str(&report).unwrap();
    assert_eq!(
        parsed["applied"].as_array().map(Vec::len),
        Some(1),
        "{report}"
    );
    assert!(report.contains("Exit code"), "{report}");
    await_declared_timeout(&db, 900_000).await;
    assert!(!report.contains("\nunreachable"), "{report}");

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

#[tokio::test]
async fn wait_false_answers_with_the_batch_handle_at_once() {
    let run_id = "direct-run-nowait";
    let (_temp, db, orch, cwd) = setup(run_id).await;
    let mut settlements = cairn_core::internal::runs::batches::detached::subscribe_settlements();
    let report = file(
        &orch,
        &cwd,
        run_id,
        json!({"kind":"fenced_command","command":"echo later","rationale":"probe","executor":EXECUTOR,"wait":false,"timeout":"15m"}),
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
    assert!(!report.contains("Timeout:"), "{report}");
    await_declared_timeout(&db, 900_000).await;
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

    let settled = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            if let Some(output) = db
                .query_text(
                    "SELECT output FROM run_batch_detached WHERE reason = 'its run request was filed with wait:false' AND settled_ms IS NOT NULL",
                    (),
                )
                .await
                .unwrap()
            {
                break output;
            }
            settlements.changed().await.unwrap();
        }
    })
    .await
    .expect("the detached fixture settles");
    assert!(settled.contains("later"), "{settled}");
    assert!(!settled.contains("Timeout:"), "{settled}");
}

async fn reached_filing(db: &cairn_core_base::storage::LocalDb, report: &str) -> bool {
    requests_filed(db).await == 1
        || report
            .to_lowercase()
            .contains("fenced_command is unavailable")
}

#[tokio::test]
async fn a_sandbox_none_declared_or_fenced_filing_is_filed_as_before() {
    let run_id = "direct-run-unsandboxed";
    let (_temp, db, orch, cwd) = setup(run_id).await;
    let report = file(
        &orch,
        &cwd,
        run_id,
        json!({"kind":"fenced_command","command":"echo hi","sandbox":"none","rationale":"probe","executor":EXECUTOR,"wait":false,"timeout":"900ms"}),
    )
    .await;
    assert!(!report.contains("Ran directly"), "{report}");
    assert!(reached_filing(&db, &report).await, "{report}");
    if requests_filed(&db).await == 1 {
        assert!(report.contains("Timeout: 0.9 s"), "{report}");
        assert!(report.contains("before it starts"), "{report}");
    }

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
        network: None,
        allowed_mcp_servers: None,
        ..agent_snapshot()
    }
}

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

#[tokio::test]
async fn a_waiting_run_past_its_window_detaches_and_never_parks() {
    let run_id = "direct-run-past-window";
    let (_temp, db, orch, cwd) = setup(run_id).await;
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
