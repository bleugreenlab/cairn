use crate::common;
use crate::queued_direct_messages_fixtures::*;

use cairn_core::internal::messages::send::append_direct_message;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

async fn turn_count(db: &LocalDb, job_id: &str) -> i64 {
    let job_id = job_id.to_string();
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM turns WHERE job_id = ?1",
                    params![job_id.as_str()],
                )
                .await?;
            let row = rows.next().await?.expect("count row");
            row.i64(0)
        })
    })
    .await
    .unwrap()
}
#[tokio::test(flavor = "current_thread")]
async fn append_direct_message_queues_when_head_turn_is_running() {
    let (_temp, orch) = common::test_orchestrator().await;
    insert_dm_recipient(&orch.db.local, "proj", "running").await;

    let before_turns = turn_count(&orch.db.local, "job-1").await;

    let request = callback_request("write", None);

    let result = append_direct_message(
        &orch, &request, "proj", 42, 1, "builder", None, "ping", false,
    )
    .await
    .unwrap();

    assert!(
        result.starts_with("Sent direct message to builder"),
        "direct message should be accepted as a push, got: {result}"
    );

    assert_eq!(
        turn_count(&orch.db.local, "job-1").await,
        before_turns,
        "queue path must not create a successor turn"
    );

    latest_direct_to(&orch.db.local, "run-1")
        .await
        .expect("queued message should be inserted");
}
#[tokio::test(flavor = "current_thread")]
async fn append_direct_message_queues_when_head_turn_is_pending() {
    let (_temp, orch) = common::test_orchestrator().await;
    insert_dm_recipient(&orch.db.local, "pend", "pending").await;

    let request = callback_request("write", None);

    let result = append_direct_message(
        &orch, &request, "pend", 42, 1, "builder", None, "ping", false,
    )
    .await
    .unwrap();
    assert!(
        result.starts_with("Sent direct message to builder"),
        "{}",
        result
    );

    latest_direct_to(&orch.db.local, "run-1")
        .await
        .expect("queued message should be inserted");
}
async fn insert_node_and_subtask(db: &LocalDb, project_key: &str) {
    let project_key = project_key.to_string();
    db.write(|conn| {
        let project_key = project_key.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                 VALUES ('proj-1', 'default', 'Test Project', ?1, '/tmp/test-repo', 1, 1)",
                params![project_key.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
                 VALUES ('issue-1', 'proj-1', 42, 'test issue', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
                 VALUES ('job-builder', 'exec-1', 'builder', 'issue-1', 'proj-1', 'builder', 'builder', 'running', 'session-builder', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
                 VALUES ('job-review', 'exec-1', 'job-builder', 'issue-1', 'proj-1', 'review', 'review', 'running', 'session-review', 1, 1)",
                (),
            )
            .await?;
            for session in ["session-builder", "session-review"] {
                let owner = if session == "session-builder" { "job-builder" } else { "job-review" };
                conn.execute(
                    "INSERT INTO sessions (id, job_id, status, created_at, updated_at)
                     VALUES (?1, ?2, 'active', 1, 1)",
                    params![session, owner],
                )
                .await?;
            }
            for (run_id, job_id, session_id) in [
                ("run-builder", "job-builder", "session-builder"),
                ("run-review", "job-review", "session-review"),
            ] {
                conn.execute(
                    "INSERT INTO runs (id, project_id, job_id, issue_id, chat_id, status, session_id, created_at, updated_at, start_mode)
                     VALUES (?1, 'proj-1', ?2, 'issue-1', NULL, 'live', ?3, 1, 1, 'resume')",
                    params![run_id, job_id, session_id],
                )
                .await?;
            }
            for (turn_id, session_id, run_id, job_id) in [
                ("turn-builder", "session-builder", "run-builder", "job-builder"),
                ("turn-review", "session-review", "run-review", "job-review"),
            ] {
                conn.execute(
                    "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
                     VALUES (?1, ?2, ?3, ?4, 1, 'running', 1, 1)",
                    params![turn_id, session_id, run_id, job_id],
                )
                .await?;
            }
            conn.execute(
                "UPDATE jobs SET current_turn_id = 'turn-builder' WHERE id = 'job-builder'",
                (),
            )
            .await?;
            conn.execute(
                "UPDATE jobs SET current_turn_id = 'turn-review' WHERE id = 'job-review'",
                (),
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}
async fn insert_pending_targets(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('pending-project', 'default', 'Pending', 'pending', '/tmp/pending', 1, 1);
         INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
           VALUES ('pending-issue', 'pending-project', 42, 'pending issue', 1, 1);
         INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('pending-exec', 'recipe-default', 'pending-issue', 'pending-project', 'running', 1, 1);
         INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
           VALUES ('pending-builder', 'pending-exec', 'builder', 'pending-issue', 'pending-project', 'builder', 'builder', 'running', 1, 1);
         INSERT INTO jobs (id, execution_id, parent_job_id, issue_id, project_id, node_name, uri_segment, status, task_description, created_at, updated_at)
           VALUES ('pending-review', 'pending-exec', 'pending-builder', 'pending-issue', 'pending-project', 'review', 'review', 'pending', 'review it', 1, 1);
         INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
           VALUES ('pending-publisher', 'pending-exec', 'publisher', 'pending-issue', 'pending-project', 'publisher', 'publisher', 'pending', 1, 1);",
    )
    .await
    .unwrap();
}
async fn insert_starting_targets(db: &LocalDb) {
    insert_pending_targets(db).await;
    db.execute_script(
        "INSERT INTO jobs (id, execution_id, parent_job_id, parent_tool_use_id, issue_id, project_id, node_name, uri_segment, status, task_description, created_at, updated_at)
           VALUES ('pending-probe', 'pending-exec', 'pending-builder', 'tool-1', 'pending-issue', 'pending-project', 'probe', 'probe', 'pending', 'probe it', 1, 1);
         INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, created_at, updated_at)
           VALUES ('claimed-fresh', 'pending-exec', 'fresh', 'pending-issue', 'pending-project', 'fresh', 'fresh', 'running', 1, 1);",
    )
    .await
    .unwrap();
}
#[tokio::test(flavor = "current_thread")]
async fn delegated_task_reads_as_starting_and_claimed_node_as_preparing() {
    let (_temp, orch) = common::test_orchestrator().await;
    insert_starting_targets(&orch.db.local).await;

    append_direct_message(
        &orch,
        &callback_request("write", None),
        "pending",
        42,
        1,
        "builder",
        Some("probe"),
        "hello",
        false,
    )
    .await
    .expect_err("a task without a first run cannot receive a run-addressed direct message");
}
#[tokio::test(flavor = "current_thread")]
async fn message_to_pending_task_refuses_with_the_same_dispatch_condition() {
    let (_temp, orch) = common::test_orchestrator().await;
    insert_pending_targets(&orch.db.local).await;
    let request = callback_request("write", None);

    append_direct_message(
        &orch,
        &request,
        "pending",
        42,
        1,
        "builder",
        Some("review"),
        "please review",
        false,
    )
    .await
    .expect_err("a task without a first run cannot receive a run-addressed direct message");
}
#[tokio::test(flavor = "current_thread")]
async fn append_direct_message_resolves_subtask_addressed_as_node_slash_task() {
    let (_temp, orch) = common::test_orchestrator().await;
    insert_node_and_subtask(&orch.db.local, "proj").await;

    let request = callback_request("write", None);

    append_direct_message(
        &orch,
        &request,
        "proj",
        42,
        1,
        "builder",
        Some("review"),
        "please re-check",
        false,
    )
    .await
    .expect("sub-task DM by canonical URI must resolve");

    latest_direct_to(&orch.db.local, "run-review")
        .await
        .expect("sub-task DM should be inserted with recipient_run_id=run-review");
}
#[tokio::test(flavor = "current_thread")]
async fn append_direct_message_subtask_addressed_as_top_level_surfaces_canonical_uri() {
    let (_temp, orch) = common::test_orchestrator().await;
    insert_node_and_subtask(&orch.db.local, "proj").await;

    let request = callback_request("write", None);

    append_direct_message(
        &orch, &request, "proj", 42, 1, "review", None, "hello", false,
    )
    .await
    .expect_err("top-level lookup of a sub-task uri_segment must miss");
}
#[tokio::test(flavor = "current_thread")]
async fn append_direct_message_subtask_with_wrong_parent_names_parent_in_error() {
    let (_temp, orch) = common::test_orchestrator().await;
    insert_node_and_subtask(&orch.db.local, "proj").await;

    let request = callback_request("write", None);

    append_direct_message(
        &orch,
        &request,
        "proj",
        42,
        1,
        "planner",
        Some("review"),
        "hello",
        false,
    )
    .await
    .expect_err("sub-task under a non-existent parent must miss");
}
async fn latest_direct_sender(db: &LocalDb, recipient_run_id: &str) -> Option<String> {
    let recipient_run_id = recipient_run_id.to_string();
    db.read(|conn| {
        let recipient_run_id = recipient_run_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT sender_name FROM messages
                     WHERE channel_type = 'direct' AND id IN (SELECT message_id FROM message_recipients WHERE recipient_run_id = ?1)
                     ORDER BY created_at DESC, id DESC LIMIT 1",
                    params![recipient_run_id.as_str()],
                )
                .await?;
            rows.next().await?.map(|row| row.text(0)).transpose()
        })
    })
    .await
    .unwrap()
}
#[tokio::test(flavor = "current_thread")]
async fn sender_name_for_subtask_sender_is_canonical_task_uri() {
    let (_temp, orch) = common::test_orchestrator().await;
    insert_node_and_subtask(&orch.db.local, "proj").await;

    let request = callback_request("write", Some("run-review"));

    let result = append_direct_message(
        &orch, &request, "proj", 42, 1, "builder", None, "ack", false,
    )
    .await
    .expect("sub-task should be able to DM its sibling builder");
    assert!(
        result.starts_with("Sent direct message to builder"),
        "DM to a running recipient should be accepted as a push, got: {result}"
    );

    let sender_name = latest_direct_sender(&orch.db.local, "run-builder")
        .await
        .expect("DM should be inserted with sender_name set");
    assert_eq!(
        sender_name, "cairn://p/proj/42/1/builder/task/review",
        "sub-task sender_name must be the canonical /task/ URI, not the broken cairn://p/proj/42/1/review (which the reply-to hint would echo and fail to resolve)"
    );
}
#[tokio::test(flavor = "current_thread")]
async fn sender_name_for_top_level_sender_unchanged() {
    let (_temp, orch) = common::test_orchestrator().await;
    insert_node_and_subtask(&orch.db.local, "proj").await;

    let request = callback_request("write", Some("run-builder"));

    let _ = append_direct_message(
        &orch,
        &request,
        "proj",
        42,
        1,
        "builder",
        Some("review"),
        "ack back",
        false,
    )
    .await
    .expect("builder DM to review sub-task should resolve and queue");

    let sender_name = latest_direct_sender(&orch.db.local, "run-review")
        .await
        .expect("DM should be inserted with sender_name set");
    assert_eq!(
        sender_name, "cairn://p/proj/42/1/builder",
        "top-level sender_name shape must not regress"
    );
}
async fn insert_watching_coordinator(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
           VALUES ('parent-issue', 'proj-1', 41, 'parent issue', 1, 1);
         UPDATE issues SET parent_issue_id = 'parent-issue' WHERE id = 'issue-1';
         INSERT INTO jobs (id, project_id, issue_id, status, current_session_id, created_at, updated_at)
           VALUES ('coordinator', 'proj-1', 'parent-issue', 'running', 'session-c', 1, 1);",
    )
    .await
    .unwrap();
}
async fn catchup_count(db: &LocalDb, recipient: &str) -> i64 {
    let recipient = recipient.to_string();
    db.read(|conn| {
        let recipient = recipient.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT COUNT(*) FROM attention_pushes
                     WHERE recipient = ?1 AND key LIKE 'catchup:%'",
                    params![recipient.as_str()],
                )
                .await?;
            rows.next().await?.expect("count row").i64(0)
        })
    })
    .await
    .unwrap()
}
#[tokio::test(flavor = "current_thread")]
async fn only_operator_directs_leave_the_watcher_a_catchup() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    insert_node_and_subtask(&db, "proj").await;
    insert_watching_coordinator(&db).await;

    for _ in 0..3 {
        append_direct_message(
            &orch,
            &callback_request("write", Some("run-builder")),
            "proj",
            42,
            1,
            "builder",
            Some("review"),
            "builder to its task",
            false,
        )
        .await
        .expect("builder messages its sub-task");
        append_direct_message(
            &orch,
            &callback_request("write", Some("run-review")),
            "proj",
            42,
            1,
            "builder",
            None,
            "task to its builder",
            false,
        )
        .await
        .expect("sub-task messages its builder");
    }
    assert_eq!(
        catchup_count(&db, "coordinator").await,
        0,
        "agent traffic inside the child must not catch up its watcher"
    );

    let mut unverified = callback_request("write", None);
    unverified.origin = Some(cairn_common::protocol::DispatchOrigin::UnverifiedLocal);
    append_direct_message(
        &orch,
        &unverified,
        "proj",
        42,
        1,
        "builder",
        None,
        "a local process to builder",
        false,
    )
    .await
    .expect("an unverified local process may message the builder");
    assert_eq!(
        catchup_count(&db, "coordinator").await,
        0,
        "a run-less sender nothing verifies is not the operator intervening"
    );

    append_direct_message(
        &orch,
        &callback_request("write", None),
        "proj",
        42,
        1,
        "builder",
        None,
        "operator to builder",
        false,
    )
    .await
    .expect("operator messages the builder");
    assert_eq!(
        catchup_count(&db, "coordinator").await,
        1,
        "the operator's message to the child catches up its watcher once"
    );
    for job in ["job-builder", "job-review"] {
        assert_eq!(catchup_count(&db, job).await, 0, "{job} is on the child");
    }
}
#[tokio::test(flavor = "current_thread")]
async fn flush_pending_directs_on_idle_is_noop_without_pending() {
    let (_temp, orch) = common::test_orchestrator().await;
    insert_dm_recipient(&orch.db.local, "proj", "running").await;

    let before = turn_count(&orch.db.local, "job-1").await;
    cairn_core::messages::delivery::flush_pending_directs_on_idle(&orch, "run-1")
        .expect("empty flush should succeed");
    assert_eq!(
        turn_count(&orch.db.local, "job-1").await,
        before,
        "no pending directs/notices -> no resume -> no successor turn"
    );
}
