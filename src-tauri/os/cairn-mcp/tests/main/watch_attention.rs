use crate::repo::migrated_db;
use crate::runner::{create_project, orchestrator};
use crate::watch_attention_fixtures::{insert_issue, seed_open_pr, set_status};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use cairn_mcp::handlers::watch::handle_watch;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

const WATCH_URI: &str = "cairn://p/watch/1";

async fn set_attention(db: &LocalDb, issue_id: &str, attention: &str, updated_at: i64) {
    let issue_id = issue_id.to_string();
    let attention = attention.to_string();
    db.execute(
        "UPDATE issues SET attention = ?1, updated_at = ?2 WHERE id = ?3",
        params![attention.as_str(), updated_at, issue_id.as_str()],
    )
    .await
    .unwrap();
}

fn watch_request(issue_uri: &str, since: Option<i64>) -> McpCallbackRequest {
    let payload = match since {
        Some(s) => json!({ "issue_uri": issue_uri, "since": s }),
        None => json!({ "issue_uri": issue_uri }),
    };
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: None,
        tool: "watch".to_string(),
        payload,
        tool_use_id: None,
        origin: None,
    }
}

struct WatchFixture {
    _temp: TempDir,
    db: Arc<LocalDb>,
    project_id: String,
    issue_id: String,
    orch: Orchestrator,
}

async fn watch_fixture(attention: &str, updated_at: i64) -> WatchFixture {
    let (temp, db) = migrated_db().await;
    let db = Arc::new(db);
    let project_id = create_project(&db, "watch").await;
    let issue_id = insert_issue(&db, &project_id, 1, attention, updated_at).await;
    let orch = orchestrator(&temp, db.clone());
    WatchFixture {
        _temp: temp,
        db,
        project_id,
        issue_id,
        orch,
    }
}

fn spawn_watch(orch: &Orchestrator, since: i64) -> tokio::task::JoinHandle<String> {
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        handle_watch(&orch, &watch_request(WATCH_URI, Some(since))).await
    })
}

fn parse_watch_json(result: &str) -> Value {
    serde_json::from_str(result).unwrap()
}

async fn handle_watch_json(orch: &Orchestrator, since: Option<i64>) -> Value {
    let result = handle_watch(orch, &watch_request(WATCH_URI, since)).await;
    parse_watch_json(&result)
}

async fn await_watch_json(
    watcher: tokio::task::JoinHandle<String>,
    timeout_after: Duration,
    expect_message: &str,
) -> Value {
    let result = tokio::time::timeout(timeout_after, watcher)
        .await
        .expect(expect_message)
        .unwrap();
    parse_watch_json(&result)
}

#[tokio::test]
async fn watch_returns_immediately_when_already_actionable() {
    let fixture = watch_fixture("needs_approval", 100).await;

    let value = handle_watch_json(&fixture.orch, None).await;
    assert_eq!(value["status"], "actionable");
    assert_eq!(value["attention"], "needs_approval");
    assert_eq!(value["issue_uri"], "cairn://p/watch/1");
}

#[tokio::test]
async fn watch_does_not_return_for_state_at_or_before_cursor() {
    let fixture = watch_fixture("needs_input", 100).await;

    let blocked = tokio::time::timeout(
        Duration::from_millis(400),
        handle_watch(&fixture.orch, &watch_request(WATCH_URI, Some(100))),
    )
    .await;
    assert!(
        blocked.is_err(),
        "watch should block when state is not newer than cursor"
    );
}

#[tokio::test]
async fn watch_wakes_on_poke_without_polling() {
    let fixture = watch_fixture("none", 100).await;

    let watcher = spawn_watch(&fixture.orch, 100);

    tokio::time::sleep(Duration::from_millis(300)).await;

    set_attention(&fixture.db, &fixture.issue_id, "needs_input", 200).await;
    fixture.orch.wake_for_issue(&fixture.issue_id).await;

    let value = await_watch_json(
        watcher,
        Duration::from_secs(10),
        "watch should wake on the poke",
    )
    .await;
    assert_eq!(value["status"], "actionable");
    assert_eq!(value["attention"], "needs_input");
    assert_eq!(value["updated_at"], 200);
}

#[tokio::test]
async fn watch_returns_resolved_for_an_already_merged_issue() {
    let fixture = watch_fixture("none", 100).await;
    set_status(&fixture.db, &fixture.issue_id, "merged", 100).await;

    let value = handle_watch_json(&fixture.orch, Some(100)).await;
    assert_eq!(value["status"], "resolved");
    assert_eq!(value["issue_status"], "merged");
    assert_eq!(value["issue_uri"], "cairn://p/watch/1");
}

#[tokio::test]
async fn watch_wakes_resolved_when_an_issue_merges_mid_wait() {
    let fixture = watch_fixture("none", 100).await;

    let watcher = spawn_watch(&fixture.orch, 100);

    tokio::time::sleep(Duration::from_millis(300)).await;

    set_status(&fixture.db, &fixture.issue_id, "merged", 200).await;
    fixture.orch.wake_for_issue(&fixture.issue_id).await;

    let value = await_watch_json(
        watcher,
        Duration::from_secs(10),
        "watch should wake and resolve on the terminal poke",
    )
    .await;
    assert_eq!(value["status"], "resolved");
    assert_eq!(value["issue_status"], "merged");
    assert_eq!(value["updated_at"], 200);
}

#[tokio::test]
async fn watch_does_not_miss_a_poke_racing_the_catch_up_read() {
    // WHY: `watch` subscribes before its catch-up read, so a poke during that read is buffered rather than lost.
    let fixture = watch_fixture("none", 100).await;

    let watcher = spawn_watch(&fixture.orch, 100);

    set_attention(&fixture.db, &fixture.issue_id, "needs_input", 200).await;
    fixture.orch.wake_for_issue(&fixture.issue_id).await;

    let value = await_watch_json(
        watcher,
        Duration::from_secs(10),
        "watch must not stall when a poke races the catch-up read",
    )
    .await;
    assert_eq!(value["status"], "actionable");
    assert_eq!(value["attention"], "needs_input");
}

#[tokio::test]
async fn watch_returns_event_fact_in_response_json() {
    use cairn_core::internal::orchestrator::attention::ArtifactSummary;
    use cairn_core::internal::orchestrator::{AttentionEvent, AttentionFact};
    use cairn_core::models::{IssueAttention, IssueStatus};

    let fixture = watch_fixture("none", 100).await;

    let watcher = spawn_watch(&fixture.orch, 100);

    tokio::time::sleep(Duration::from_millis(300)).await;

    set_attention(&fixture.db, &fixture.issue_id, "needs_approval", 200).await;
    fixture.orch.emit_attention_event(AttentionEvent {
        issue_id: fixture.issue_id.clone(),
        issue_uri: "cairn://p/watch/1".to_string(),
        route_provenance: None,
        fact: AttentionFact::ArtifactWritten {
            detail_uri: "cairn://p/watch/1/1/builder/pr".to_string(),
            content: ArtifactSummary {
                output_name: "pr".to_string(),
                version: 1,
                confirmed: false,
                title: Some("Add typed events".to_string()),
                summary: Some("swap channel".to_string()),
                artifact_type: "pull_request".to_string(),
            },
        },
        attention: IssueAttention::NeedsApproval,
        status: IssueStatus::Active,
        updated_at: 200,
    });

    let value = await_watch_json(
        watcher,
        Duration::from_secs(5),
        "watch should return on typed event",
    )
    .await;
    assert_eq!(value["status"], "actionable");
    assert_eq!(value["attention"], "needs_approval");
    assert_eq!(value["detail_uri"], "cairn://p/watch/1/1/builder/pr");
    assert_eq!(value["fact"]["kind"], "artifact_written");
    assert_eq!(value["fact"]["content"]["title"], "Add typed events");
    assert_eq!(value["fact"]["content"]["version"], 1);
    assert_eq!(value["fact"]["content"]["confirmed"], false);
}

#[tokio::test]
async fn watch_returns_on_idle_with_work_event_with_none_attention() {
    use cairn_core::internal::orchestrator::{AttentionEvent, AttentionFact};
    use cairn_core::models::{IssueAttention, IssueStatus};

    let fixture = watch_fixture("none", 100).await;

    let watcher = spawn_watch(&fixture.orch, 100);
    tokio::time::sleep(Duration::from_millis(300)).await;

    fixture.orch.emit_attention_event(AttentionEvent {
        issue_id: fixture.issue_id.clone(),
        issue_uri: "cairn://p/watch/1".to_string(),
        route_provenance: None,
        fact: AttentionFact::AgentIdleWithWork {
            detail_uri: "cairn://p/watch/1/1/builder/pr".to_string(),
        },
        attention: IssueAttention::None,
        status: IssueStatus::Active,
        updated_at: 200,
    });

    let value = await_watch_json(
        watcher,
        Duration::from_secs(5),
        "watch should return on idle-with-work event",
    )
    .await;
    assert_eq!(value["status"], "actionable");
    assert_eq!(value["attention"], "none");
    assert_eq!(value["detail_uri"], "cairn://p/watch/1/1/builder/pr");
    assert_eq!(value["fact"]["kind"], "agent_idle_with_work");
}

#[tokio::test]
async fn watch_catch_up_returns_for_open_pr_with_none_attention() {
    let (temp, db) = migrated_db().await;
    let db = Arc::new(db);
    let project_id = create_project(&db, "watch").await;
    let issue_id = insert_issue(&db, &project_id, 1, "none", 100).await;
    seed_open_pr(&db, &project_id, &issue_id, 1, "builder", 250).await;
    let orch = orchestrator(&temp, db.clone());

    let value = handle_watch_json(&orch, Some(200)).await;
    assert_eq!(value["status"], "actionable");
    assert_eq!(value["attention"], "none");
    assert_eq!(value["detail_uri"], "cairn://p/watch/1/1/builder/pr");
    assert_eq!(value["fact"]["kind"], "agent_idle_with_work");
    assert_eq!(value["updated_at"], 250);
}

#[tokio::test]
async fn watch_catch_up_does_not_return_for_open_pr_at_or_before_cursor() {
    let (temp, db) = migrated_db().await;
    let db = Arc::new(db);
    let project_id = create_project(&db, "watch").await;
    let issue_id = insert_issue(&db, &project_id, 1, "none", 100).await;
    seed_open_pr(&db, &project_id, &issue_id, 1, "builder", 200).await;
    let orch = orchestrator(&temp, db.clone());

    let blocked = tokio::time::timeout(
        Duration::from_millis(400),
        handle_watch(&orch, &watch_request(WATCH_URI, Some(200))),
    )
    .await;
    assert!(
        blocked.is_err(),
        "watch must block when the open PR is not newer than the cursor"
    );
}

#[tokio::test]
async fn watch_live_open_pr_wake_carries_pr_updated_at_not_stale_issue_updated_at() {
    // WHY: the live open-PR wake carries mr.updated_at because a failed
    // post-create refresh leaves issue.updated_at unbumped.
    let fixture = watch_fixture("none", 100).await;

    let watcher = spawn_watch(&fixture.orch, 100);
    tokio::time::sleep(Duration::from_millis(300)).await;

    seed_open_pr(
        &fixture.db,
        &fixture.project_id,
        &fixture.issue_id,
        1,
        "builder",
        150,
    )
    .await;
    fixture.orch.wake_for_issue(&fixture.issue_id).await;

    let value = await_watch_json(
        watcher,
        Duration::from_secs(5),
        "watch must wake on the live open-PR emit despite a stale issue.updated_at",
    )
    .await;
    assert_eq!(value["status"], "actionable");
    assert_eq!(value["attention"], "none");
    assert_eq!(value["detail_uri"], "cairn://p/watch/1/1/builder/pr");
    assert_eq!(value["updated_at"], 150);
}
