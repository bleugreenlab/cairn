//! An issue-channel message reaches the agent that acts on it (cairn/8627): the
//! one holding the issue's reviewable output, or its active agent, delivered
//! through the same path a node message takes, and the reply says who reads it.

use crate::common;
use crate::queued_direct_messages_fixtures::callback_request;
use cairn_core::internal::mcp::handlers::messages::append_channel_message;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::{LocalDb, RowExt};
use cairn_core::messages::queued::DeliveryUrgency;
use cairn_db::turso::params;

const ISSUE: &str =
    "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
       VALUES ('proj-1', 'default', 'Test Project', 'proj', '/tmp/test-repo', 1, 1);
     INSERT INTO issues (id, project_id, number, title, created_at, updated_at)
       VALUES ('issue-1', 'proj-1', 42, 'test issue', 1, 1);";

const EXECUTION: &str =
    "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
       VALUES ('exec-1', 'recipe-default', 'issue-1', 'proj-1', 'running', 1, 1);";

/// A top-level node of execution 1 that has run: its job, session, run, and a
/// head turn in `turn_state`, created at `at`.
async fn seed_node(db: &LocalDb, node: &str, job_status: &str, turn_state: &str, at: i64) {
    let job = format!("job-{node}");
    let session = format!("session-{node}");
    let run = format!("run-{node}");
    let turn = format!("turn-{node}");
    db.execute(
        "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, current_session_id, created_at, updated_at)
           VALUES (?1, 'exec-1', ?2, 'issue-1', 'proj-1', ?2, ?2, ?3, ?4, ?5, ?5)",
        params![job.as_str(), node, job_status, session.as_str(), at],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO sessions (id, job_id, status, created_at, updated_at)
           VALUES (?1, ?2, 'open', ?3, ?3)",
        params![session.as_str(), job.as_str(), at],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO runs (id, project_id, job_id, issue_id, chat_id, status, session_id, created_at, updated_at, start_mode)
           VALUES (?1, 'proj-1', ?2, 'issue-1', NULL, 'live', ?3, ?4, ?4, 'resume')",
        params![run.as_str(), job.as_str(), session.as_str(), at],
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
           VALUES (?1, ?2, ?3, ?4, 1, ?5, ?6, ?6)",
        params![
            turn.as_str(),
            session.as_str(),
            run.as_str(),
            job.as_str(),
            turn_state,
            at
        ],
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE jobs SET current_turn_id = ?1 WHERE id = ?2",
        params![turn.as_str(), job.as_str()],
    )
    .await
    .unwrap();
}

/// The node's output artifact: a `create-pr` (reviewable whether or not it is
/// confirmed) or a confirmed plan (no longer reviewable).
async fn seed_artifact(db: &LocalDb, node: &str, artifact_type: &str, confirmed: bool) {
    db.execute(
        "INSERT INTO artifacts (id, job_id, artifact_type, schema_version, data, version, output_name, confirmed, created_at, updated_at)
           VALUES (?1, ?2, ?3, 1, '{}', 1, ?3, ?4, 1, 1)",
        params![
            format!("artifact-{node}"),
            format!("job-{node}"),
            artifact_type,
            i64::from(confirmed)
        ],
    )
    .await
    .unwrap();
}

async fn send(orch: &Orchestrator, content: &str, urgency: DeliveryUrgency) -> String {
    append_channel_message(
        orch,
        &callback_request("write", None),
        "proj",
        Some(42),
        content,
        &[],
        urgency,
        false,
    )
    .await
    .expect("the issue-channel append applies")
}

/// The id of the issue-channel row holding `content`, and the jobs its direct
/// copy was addressed to.
async fn channel_row_and_copy(db: &LocalDb, content: &str) -> (String, Vec<String>) {
    let channel_id: String = db
        .query_one(
            "SELECT id FROM messages WHERE channel_type = 'issue' AND channel_id = 'proj/42' AND content = ?1",
            params![content],
            |row| row.text(0),
        )
        .await
        .expect("the message stays on the issue's channel");
    let copy_recipients = db
        .query_all(
            "SELECT recipient_job_id FROM message_recipients WHERE message_id = ?1 ORDER BY position",
            params![format!("issue-channel:{channel_id}")],
            |row| row.text(0),
        )
        .await
        .unwrap();
    (channel_id, copy_recipients)
}

async fn turn_count(db: &LocalDb, job_id: &str) -> i64 {
    db.query_one(
        "SELECT COUNT(*) FROM turns WHERE job_id = ?1",
        params![job_id],
        |row| row.i64(0),
    )
    .await
    .unwrap()
}

/// The cairn/8544 shape: the builder finished and its PR waits. A message to
/// the issue reaches it as a node message would, waking it.
///
/// This fixture's execution has no agent snapshot, so the wake reaches the
/// resume and is refused there rather than launching a process; the refusal is
/// asserted by name so a launchable fixture fails as that, not as a confusing
/// delivery assertion. Reaching the resume is the proof the builder was woken.
#[tokio::test(flavor = "current_thread")]
async fn a_message_to_an_issue_whose_builder_holds_an_open_pr_wakes_the_builder() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    db.execute_script(format!("{ISSUE}{EXECUTION}"))
        .await
        .unwrap();
    seed_node(&db, "builder", "complete", "complete", 1).await;
    seed_artifact(&db, "builder", "create-pr", true).await;

    let reply = send(&orch, "please rebase onto main", DeliveryUrgency::Steer).await;

    assert!(
        reply.contains(
            "Delivered to cairn://p/proj/42/1/builder, the agent that produced this issue's current reviewable output."
        ),
        "{reply}"
    );
    assert!(
        reply.contains("failed to resume job job-buil")
            && reply.contains("Execution has no snapshot")
            && reply.contains("the message stays queued"),
        "the wake must reach the builder's resume: {reply}"
    );
    let (_, copy) = channel_row_and_copy(&db, "please rebase onto main").await;
    assert_eq!(copy, vec!["job-builder".to_string()]);
}

#[tokio::test(flavor = "current_thread")]
async fn a_message_to_an_issue_whose_agent_is_mid_turn_is_queued_behind_the_turn() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    db.execute_script(format!("{ISSUE}{EXECUTION}"))
        .await
        .unwrap();
    seed_node(&db, "builder", "running", "running", 1).await;

    let reply = send(&orch, "also cover the CLI", DeliveryUrgency::Steer).await;

    assert!(
        reply.contains(
            "Delivered to cairn://p/proj/42/1/builder, this issue's active agent. Your message is queued. The recipient currently has an active turn"
        ),
        "{reply}"
    );
    assert_eq!(turn_count(&db, "job-builder").await, 1, "no successor turn");
    let (_, copy) = channel_row_and_copy(&db, "also cover the CLI").await;
    assert_eq!(copy, vec!["job-builder".to_string()]);
}

#[tokio::test(flavor = "current_thread")]
async fn a_message_to_an_issue_with_no_execution_says_no_agent_will_read_it() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    db.execute_script(ISSUE).await.unwrap();

    let reply = send(&orch, "context for whoever starts", DeliveryUrgency::Steer).await;

    assert!(
        reply.ends_with(
            "\nNo agent of this issue will read this: it has no execution. It is recorded on the issue's channel for the operator and for any later execution."
        ),
        "{reply}"
    );
    let (_, copy) = channel_row_and_copy(&db, "context for whoever starts").await;
    assert!(copy.is_empty(), "nobody was sent a copy");
}

#[tokio::test(flavor = "current_thread")]
async fn a_passive_message_to_an_issue_wakes_nobody_and_says_so() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    db.execute_script(format!("{ISSUE}{EXECUTION}"))
        .await
        .unwrap();
    seed_node(&db, "builder", "complete", "complete", 1).await;
    seed_artifact(&db, "builder", "create-pr", true).await;

    let reply = send(&orch, "fyi, no action", DeliveryUrgency::Passive).await;

    assert!(
        reply.contains(
            "Delivered to cairn://p/proj/42/1/builder, the agent that produced this issue's current reviewable output. It was sent passively and wakes nothing"
        ),
        "{reply}"
    );
    assert_eq!(turn_count(&db, "job-builder").await, 1, "nobody was woken");
}

/// A finished planner and a builder holding the PR: the message goes to the
/// builder alone, never fanned out to every node of the issue.
#[tokio::test(flavor = "current_thread")]
async fn only_the_node_holding_the_issues_reviewable_output_receives_it() {
    let (_temp, orch) = common::test_orchestrator().await;
    let db = orch.db.local.clone();
    db.execute_script(format!("{ISSUE}{EXECUTION}"))
        .await
        .unwrap();
    seed_node(&db, "planner", "complete", "complete", 1).await;
    seed_artifact(&db, "planner", "plan", true).await;
    seed_node(&db, "builder", "complete", "complete", 2).await;
    seed_artifact(&db, "builder", "create-pr", true).await;

    let reply = send(&orch, "the review found a gap", DeliveryUrgency::Steer).await;

    assert!(
        reply.contains("Delivered to cairn://p/proj/42/1/builder, "),
        "{reply}"
    );
    assert!(!reply.contains("planner"), "{reply}");
    let (_, copy) = channel_row_and_copy(&db, "the review found a gap").await;
    assert_eq!(copy, vec!["job-builder".to_string()]);
    assert_eq!(
        turn_count(&db, "job-planner").await,
        1,
        "the planner sleeps"
    );
}
