//! Moved from cairn-core `execution/delegation/runtime/spawn.rs` (`unstarted_child_tests`).

use cairn_core::internal::execution::delegation::runtime::spawn::journal_replay_testing::*;
use cairn_core::internal::execution::delegation::runtime::spawn::unstarted_child_testing::*;
use cairn_core::internal::execution::delegation::runtime::spawn::*;
use cairn_core::internal::execution::delegation::SpawnTaskPacketsInput;
use cairn_core::internal::orchestrator::Orchestrator;
use std::time::Duration;

/// A sub-agent task delegates through the same pipeline its node does. The
/// grandchild is the TASK's child, starts on the branch the task works on,
/// and is addressed beneath the task by task path — the address the task is
/// handed, the grandchild's own `cairn:~`, and what resolves back to it.
#[tokio::test]
async fn a_task_delegates_a_grandchild_under_itself_on_its_branch() {
    let (orch, executor) = parent_fixture("nested-delegation.db").await;
    orch.db
        .local
        .execute_script(
            "UPDATE jobs SET branch='agent/prj-7-builder' WHERE id='j-parent';
             INSERT INTO jobs(id,execution_id,project_id,issue_id,parent_job_id,status,uri_segment,
                              node_name,agent_config_id,branch,created_at,updated_at)
               VALUES('j-task','e','p','i','j-parent','running','bound-final','bound-final',
                      'Explore','agent/prj-7-builder',2,2);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('session-task','j-task','codex','task-thread','open',1,2,2);
             INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('run-task','j-task','i','p','session-task','live','resume',2,2);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('TT1','session-task','run-task','j-task',1,'running','initial',2,2,2);
             UPDATE jobs SET current_session_id='session-task', current_turn_id='TT1'
              WHERE id='j-task';",
        )
        .await
        .unwrap();

    let outcome = spawn_task_packets_within(
        &orch,
        SpawnTaskPacketsInput {
            run_id: Some("run-task"),
            cwd: "/tmp",
            payloads: &[explore_payload("budgeted reminder")],
            parent_tool_use_id: Some("tool-write"),
            background: true,
        },
        Duration::from_millis(50),
    )
    .await;

    assert!(outcome.refused.is_empty(), "{:?}", outcome.refused);
    let [task] = outcome.spawned.as_slice() else {
        panic!("one grandchild: {:?}", outcome.spawned);
    };
    let nested = "cairn://p/prj/7/1/builder/task/bound-final/task/budgeted-reminder";
    assert_eq!(task.task_uri.as_deref(), Some(nested));
    assert_eq!(
        text(
            &orch,
            &format!(
                "SELECT parent_job_id || ' ' || branch FROM jobs WHERE id = '{}'",
                task.job_id
            )
        )
        .await
        .as_deref(),
        Some("j-task agent/prj-7-builder"),
        "the grandchild is the task's child, on the task's branch"
    );
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'"
        )
        .await,
        1,
        "the node gained no child of its own"
    );
    assert_eq!(*executor.started.lock().unwrap(), vec![task.job_id.clone()]);
    assert_eq!(
        cairn_core::jobs::queries::home_uri_for_job(&orch.db.local, &task.job_id)
            .await
            .unwrap()
            .as_deref(),
        Some(nested)
    );
    assert_eq!(
        cairn_core::jobs::queries::job_id_for_node_coordinate(
            &orch.db.local,
            "prj",
            7,
            1,
            "builder",
            Some("bound-final/task/budgeted-reminder"),
        )
        .await
        .unwrap(),
        Some(task.job_id.clone())
    );

    // From the task's own run, `cairn:~/tasks` is the task's collection (the
    // address once refused as malformed), and reading it lists the child.
    let request = cairn_core::internal::mcp::types::McpCallbackRequest {
        answer_bound_ms: None,
        cwd: String::new(),
        run_id: Some("run-task".to_string()),
        tool: "read".to_string(),
        payload: serde_json::json!({}),
        tool_use_id: None,
        thread_id: None,
        origin: None,
    };
    let collection =
        cairn_core::internal::resource_support::home::resolve_home_relative_resource_uri(
            &orch.db,
            &request,
            "cairn:~/tasks",
        )
        .await
        .unwrap();
    assert_eq!(
        collection,
        "cairn://p/prj/7/1/builder/task/bound-final/tasks"
    );
    let listing = cairn_resources::testing::read_cairn_resource(&orch, &request, &collection).await;
    assert!(
        listing.contains(&format!("{nested}/chat")),
        "the task's collection lists its child at the nested address: {listing}"
    );
}

#[tokio::test]
async fn blocking_write_envelope_preserves_journal_replay_without_spawning() {
    let (orch, db) = orch_with_db().await;
    seed_workflow_run(&db).await;
    let prompt = "replay through the write handler";
    let before = job_count(&db).await;
    for (ordinal, status, stored, expected) in [
        (
            0,
            cairn_core::workflow_journal::JournalStatus::Success,
            Some(r#"{"failures":[{"error":"artifact data, not a host failure"}]}"#),
            r#"{"failures":[{"error":"artifact data, not a host failure"}]}"#,
        ),
        (
            1,
            cairn_core::workflow_journal::JournalStatus::Failure,
            None,
            CALL_FAILED_SENTINEL,
        ),
    ] {
        cairn_core::workflow_journal::store_entry(
            &db,
            "wf-run",
            ordinal,
            &cairn_core::workflow_journal::hash_prompt(prompt),
            stored,
            status,
        )
        .await
        .unwrap();
        let request = cairn_core::internal::mcp::types::McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp/p".to_string(),
            run_id: Some("wf-run".to_string()),
            tool: "write".to_string(),
            tool_use_id: None,
            payload: serde_json::json!({
                "changes": [{
                    "target": "cairn://p/prj/7/1/flow/calls",
                    "mode": "append",
                    "payload": { "prompt": prompt, "background": true, "ordinal": ordinal }
                }]
            }),
            origin: None,
        };
        let result =
            cairn_core::internal::mcp::handlers::write::handle_write(&orch, &request).await;
        let report: serde_json::Value = serde_json::from_str(&result).unwrap();
        assert!(report.get("failures").is_none(), "{result}");
        let text = report["blocking"]["text"]
            .as_str()
            .expect("host blocking marker");
        let encoded = text
            .lines()
            .find_map(|line| line.strip_prefix(CALL_MEMO_RESULT_PREFIX))
            .expect("journal replay marker");
        assert_eq!(
            serde_json::from_str::<String>(encoded.trim()).unwrap(),
            expected
        );
        assert_eq!(job_count(&db).await, before, "a replay must not spawn");
    }
}

async fn write_tasks(
    orch: &Orchestrator,
    tool_use_id: &str,
    task: serde_json::Value,
) -> serde_json::Value {
    let request = cairn_core::internal::mcp::types::McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/tmp".to_string(),
        run_id: Some("run-parent".to_string()),
        tool: "write".to_string(),
        tool_use_id: Some(tool_use_id.to_string()),
        payload: serde_json::json!({
            "changes": [{
                "target": "cairn://p/prj/7/1/builder/tasks",
                "mode": "append",
                "payload": task
            }]
        }),
        origin: None,
    };
    let result = cairn_core::internal::mcp::handlers::write::handle_write(orch, &request).await;
    serde_json::Deserializer::from_str(&result)
        .into_iter::<serde_json::Value>()
        .next()
        .unwrap_or_else(|| panic!("no report: {result}"))
        .unwrap_or_else(|error| panic!("{error}: {result}"))
}

/// A background task whose child is created but not started is an applied
/// change carrying its URI and launch state; a redelivery of the same write
/// call replays that report and creates nothing.
#[tokio::test(flavor = "multi_thread")]
async fn background_spawn_report_lists_waiting_task_and_redelivery_replays_it() {
    let (orch, _executor) = parent_fixture("background-waiting-report.db").await;
    let task = serde_json::json!({
        "subagentType": "Explore",
        "description": "map the fleet",
        "prompt": "Trace how executors are placed.",
        "runInBackground": true
    });

    let report = write_tasks(&orch, "tool-bg", task.clone()).await;
    assert!(report.get("failures").is_none(), "{report}");
    let applied = &report["applied"][0];
    assert_eq!(applied["index"], 0, "{report}");
    assert_eq!(applied["kind"], "resource");
    assert_eq!(
        applied["data"]["launch"]["state"], "waiting_to_start",
        "{report}"
    );
    assert_eq!(applied["data"]["launch"]["stage"], "preparing", "{report}");
    let task_uri = applied["data"]["taskUri"]
        .as_str()
        .expect("task URI")
        .to_string();
    assert!(
        task_uri.starts_with("cairn://p/prj/7/1/builder/task/"),
        "{task_uri}"
    );
    let jobs = "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'";
    assert_eq!(count(&orch, jobs).await, 1);
    // The ledger row a parked parent's resumed tool result is completed
    // from, and a redelivery replays, names the task this call created.
    let ledger = text(
        &orch,
        "SELECT report FROM write_replay_ledger WHERE run_id = 'run-parent' AND tool_use_id = 'tool-bg'",
    )
    .await
    .expect("the write is recorded for replay");
    assert!(ledger.contains(&task_uri), "{ledger}");

    let replay = write_tasks(&orch, "tool-bg", task).await;
    assert!(replay.get("replayed").is_some(), "{replay}");
    assert_eq!(replay["applied"], report["applied"]);
    assert_eq!(count(&orch, jobs).await, 1, "a redelivery creates nothing");
}

/// A task append that creates no child is a failure of that append, not
/// blocking text, and leaves no packet or job behind.
#[tokio::test]
async fn a_task_append_that_creates_no_child_is_a_failure() {
    let (orch, _executor) = parent_fixture("append-no-child.db").await;
    let report = write_tasks(
        &orch,
        "tool-ghost",
        serde_json::json!({
            "subagentType": "Nonexistent",
            "description": "ghost",
            "prompt": "Do not spawn"
        }),
    )
    .await;
    assert_eq!(report["applied"], serde_json::json!([]), "{report}");
    assert!(report.get("blocking").is_none(), "{report}");
    assert_eq!(report["failures"][0]["index"], 0);
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM jobs WHERE parent_job_id = 'j-parent'"
        )
        .await,
        0
    );
    assert_eq!(
        count(
            &orch,
            "SELECT COUNT(*) FROM delegated_packets WHERE execution_id = 'e'"
        )
        .await,
        0
    );
}
