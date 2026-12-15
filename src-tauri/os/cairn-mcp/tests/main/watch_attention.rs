//! Integration tests for the `watch` long-poll handler.
//!
//! Covers the current-state catch-up path and the no-poll wake: a `watch`
//! blocked on `attention_changed` returns when a recompute boundary pokes the
//! issue, without any polling.

use crate::repo::migrated_db;
use crate::runner::{create_project, orchestrator};
use crate::watch_attention_fixtures::{insert_issue, seed_open_pr, set_status};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::LocalDb;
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

    // since == updated_at: this attention was already seen, so the handler must
    // block rather than return. A short timeout proves it does not return early.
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

    // Block: not actionable yet (attention none), cursor at current updated_at.
    let watcher = spawn_watch(&fixture.orch, 100);

    // Let the watcher subscribe before the poke fires.
    tokio::time::sleep(Duration::from_millis(300)).await;

    // A recompute boundary flips attention and emits.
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
    // The reported bug: a merged issue has attention=none, so an attention-only
    // gate would block forever. Terminal status must short-circuit — even when
    // the cursor is at/after the merge's updated_at (a done issue never blocks).
    let fixture = watch_fixture("none", 100).await;
    set_status(&fixture.db, &fixture.issue_id, "merged", 100).await;

    let value = handle_watch_json(&fixture.orch, Some(100)).await;
    assert_eq!(value["status"], "resolved");
    assert_eq!(value["issue_status"], "merged");
    assert_eq!(value["issue_uri"], "cairn://p/watch/1");
}

#[tokio::test]
async fn watch_wakes_resolved_when_an_issue_merges_mid_wait() {
    // A watch blocked on a still-active issue must return `resolved` when the
    // issue merges and the resolve path pokes — not stall to budget expiry.
    let fixture = watch_fixture("none", 100).await;

    let watcher = spawn_watch(&fixture.orch, 100);

    tokio::time::sleep(Duration::from_millis(300)).await;

    // Terminal transition: status flips to merged and the resolve path emits.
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
    // Stresses the within-call window: the flip + poke fire with no settle delay,
    // racing the watcher's step-1 catch-up read. Because `watch` subscribes
    // before that read, an interim poke is buffered and still wakes the loop
    // (or the read itself observes the committed state) — never a budget stall.
    let fixture = watch_fixture("none", 100).await;

    let watcher = spawn_watch(&fixture.orch, 100);

    // No sleep: flip + emit immediately, contending with the catch-up read.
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

    // Let the watcher subscribe.
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Bump updated_at past the cursor so the event passes the cursor gate, and
    // emit a typed ArtifactWritten event. The watch handler should render the
    // fact block into the response JSON — no follow-up read.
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
    // A typed `AgentIdleWithWork` event whose `attention` is None must still
    // wake an in-flight `watch` when its `updated_at` is past the cursor — the
    // attention projection no longer gates the idle-with-work fact.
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
    // A watcher that starts after the PR opened (so the typed event was missed,
    // not buffered) must still return via the step-1 catch-up read: an open PR
    // updated after the cursor is actionable work even with attention `none`.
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
    // An open PR not newer than the cursor was already seen — the catch-up read
    // must block rather than re-return it, or the driver would spin.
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
    // Finding 1: when create_pr's refresh fails, issue.updated_at is NOT bumped
    // (only recompute bumps it, and recompute runs only on refresh success). The
    // live open-PR wake must still clear a watcher whose cursor equals
    // issue.updated_at — it does so by carrying the merge_request's updated_at,
    // which is strictly fresher. Model that: issue.updated_at = cursor = 100, PR
    // opens with mr.updated_at = 150, issue row left at 100 (no recompute).
    let fixture = watch_fixture("none", 100).await;

    let watcher = spawn_watch(&fixture.orch, 100);
    // Let the watcher clear step-1 (no PR yet) and enter the long-poll.
    tokio::time::sleep(Duration::from_millis(300)).await;

    // PR opens after the watcher is blocked; issue.updated_at left at 100 to
    // model a skipped/failed post-create recompute.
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
