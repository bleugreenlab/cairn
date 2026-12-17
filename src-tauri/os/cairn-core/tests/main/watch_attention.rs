//! Integration tests for the `watch` long-poll handler.
//!
//! Covers the current-state catch-up path and the no-poll wake: a `watch`
//! blocked on `attention_changed` returns when a recompute boundary pokes the
//! issue, without any polling.

use crate::common;
use crate::watch_attention_fixtures::{insert_issue, seed_open_pr, set_status};
use std::sync::Arc;
use std::time::Duration;

use crate::common::orchestrator;
use cairn_core::internal::orchestrator::{AttentionEvent, Orchestrator};
use cairn_core_base::storage::{DbError, LocalDb};
use cairn_db::turso::params;

async fn wake_for_issue_event(orch: &Orchestrator, issue_id: &str) -> AttentionEvent {
    let mut rx = orch.attention_changed.subscribe();
    orch.wake_for_issue(issue_id).await;
    tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("event must arrive")
        .expect("open")
}

// ---------------------------------------------------------------------------
// Typed-event tests — each fact site emits its own variant, dedupe collapses
// near-duplicate emits, and the watch handler renders the event content.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn distinct_facts_for_same_issue_each_pass_through_dedupe() {
    use cairn_core::internal::orchestrator::attention::ArtifactSummary;
    use cairn_core::internal::orchestrator::{AttentionEvent, AttentionFact};
    use cairn_core::models::{IssueAttention, IssueStatus};

    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project_id = common::create_project(&db, "watch").await;
    let issue_id = insert_issue(&db, &project_id, 1, "needs_approval", 100).await;
    let orch = orchestrator(&temp, db.clone());

    let mut rx = orch.attention_changed.subscribe();

    let artifact = AttentionEvent {
        issue_id: issue_id.clone(),
        issue_uri: "cairn://p/watch/1".to_string(),
        route_provenance: None,
        fact: AttentionFact::ArtifactWritten {
            detail_uri: "cairn://p/watch/1/1/builder/pr".to_string(),
            content: ArtifactSummary {
                output_name: "pr".to_string(),
                version: 1,
                confirmed: false,
                title: Some("Initial".to_string()),
                summary: None,
                artifact_type: "pull_request".to_string(),
            },
        },
        attention: IssueAttention::NeedsApproval,
        status: IssueStatus::Active,
        updated_at: 110,
    };
    let idle = AttentionEvent {
        issue_id: issue_id.clone(),
        issue_uri: "cairn://p/watch/1".to_string(),
        route_provenance: None,
        fact: AttentionFact::AgentIdleWithWork {
            detail_uri: "cairn://p/watch/1/1/builder/pr".to_string(),
        },
        attention: IssueAttention::NeedsApproval,
        status: IssueStatus::Active,
        updated_at: 111,
    };

    orch.emit_attention_event(artifact);
    orch.emit_attention_event(idle);

    let e1 = tokio::time::timeout(Duration::from_millis(500), rx.recv())
        .await
        .expect("first event")
        .expect("open");
    let e2 = tokio::time::timeout(Duration::from_millis(500), rx.recv())
        .await
        .expect("second event — distinct fact must not be deduped")
        .expect("open");
    assert!(matches!(e1.fact, AttentionFact::ArtifactWritten { .. }));
    assert!(matches!(e2.fact, AttentionFact::AgentIdleWithWork { .. }));
}

/// Seed a `(project, issue, execution, job, run)` chain so handler tests can
/// call `ask_questions` / `finalize_run` against a realistic state. Returns
/// `(issue_id, run_id, job_id, node_segment, exec_seq)`.
async fn seed_run_for_issue(
    db: &LocalDb,
    project_id: &str,
    issue_number: i64,
    initial_attention: &str,
) -> (String, String, String, String, i64) {
    let issue_id = insert_issue(db, project_id, issue_number, initial_attention, 100).await;
    let execution_id = format!("e-{}", &issue_id[..8]);
    let job_id = format!("j-{}", &issue_id[..8]);
    let run_id = format!("r-{}", &issue_id[..8]);
    let session_id = format!("s-{}", &issue_id[..8]);
    let exec_seq = 1i64;
    let node_segment = "planner".to_string();
    let project_id = project_id.to_string();
    let i = issue_id.clone();
    let e = execution_id.clone();
    let j = job_id.clone();
    let r = run_id.clone();
    let s = session_id.clone();
    let n = node_segment.clone();
    db.write(move |conn| {
        let p = project_id.clone();
        let i = i.clone();
        let e = e.clone();
        let j = j.clone();
        let r = r.clone();
        let s = s.clone();
        let n = n.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
                 VALUES (?1, 'default', ?2, ?3, 'running', 1, ?4)",
                params![e.as_str(), i.as_str(), p.as_str(), exec_seq],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, 'running', ?5, ?5, 1, 1)",
                params![j.as_str(), e.as_str(), i.as_str(), p.as_str(), n.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions (id, job_id, status, created_at, updated_at)
                 VALUES (?1, ?2, 'open', 1, 1)",
                params![s.as_str(), j.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO runs (id, job_id, issue_id, session_id, status, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, 'live', 1, 1)",
                params![r.as_str(), j.as_str(), i.as_str(), s.as_str()],
            )
            .await?;
            Ok::<_, DbError>(())
        })
    })
    .await
    .unwrap();
    (issue_id, run_id, job_id, node_segment, exec_seq)
}

#[tokio::test]
async fn wake_for_issue_emits_resolved_when_status_is_terminal() {
    // Driving the same emit logic that `emit_for_turn_end` runs from
    // `finalize_run`/`transition_to_warm_state`: when the issue is terminal
    // at the moment the agent goes idle, the broadcast carries `Resolved`.
    use cairn_core::internal::orchestrator::AttentionFact;

    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project_id = common::create_project(&db, "watch").await;
    let issue_id = insert_issue(&db, &project_id, 1, "none", 100).await;
    set_status(&db, &issue_id, "merged", 200).await;
    let orch = orchestrator(&temp, db.clone());

    let event = wake_for_issue_event(&orch, &issue_id).await;
    assert_eq!(event.issue_id, issue_id);
    assert!(matches!(
        event.fact,
        AttentionFact::Resolved { ref final_status, .. }
            if final_status.to_string() == "merged"
    ));
}

#[tokio::test]
async fn wake_for_issue_emits_idle_with_work_for_needs_approval() {
    // The case the recompute-sweep poke missed before this PR: the agent's
    // turn ended while the issue still needs the driver. `wake_for_issue`
    // (shared with `emit_for_turn_end`) emits `AgentIdleWithWork` so any
    // in-flight `watch` returns rather than stalling to budget.
    use cairn_core::internal::orchestrator::AttentionFact;

    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project_id = common::create_project(&db, "watch").await;
    let issue_id = insert_issue(&db, &project_id, 1, "needs_approval", 200).await;
    let orch = orchestrator(&temp, db.clone());

    let event = wake_for_issue_event(&orch, &issue_id).await;
    assert_eq!(event.issue_id, issue_id);
    assert!(matches!(
        event.fact,
        AttentionFact::AgentIdleWithWork { .. }
    ));
    assert_eq!(event.attention.to_string(), "needs_approval");
}

#[tokio::test]
async fn wake_for_issue_idle_with_work_points_at_pending_permission_segment() {
    // A `needs_authorization` idle fact must resolve its detail URI to the
    // answerable `.../permissions/perm-N` segment, not the bare issue URI, so a
    // handler can go straight to the decision patch with no enumeration read.
    use cairn_core::internal::orchestrator::AttentionFact;

    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project_id = common::create_project(&db, "watch").await;
    // seed_run_for_issue uses node_segment "planner", exec_seq 1.
    let (issue_id, run_id, job_id, node_segment, _seq) =
        seed_run_for_issue(&db, &project_id, 1, "needs_authorization").await;

    // One pending permission request on the node, stamped with its `perm-1`
    // segment — the shape `await_permission_decision` inserts.
    {
        let run_id = run_id.clone();
        let job_id = job_id.clone();
        db.write(move |conn| {
            let run_id = run_id.clone();
            let job_id = job_id.clone();
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, uri_segment)
                     VALUES ('perm-row-1', ?1, ?2, 'toolu-1', 'run', '{}', 'pending', 1, 'perm-1')",
                    params![run_id.as_str(), job_id.as_str()],
                )
                .await?;
                Ok::<_, DbError>(())
            })
        })
        .await
        .unwrap();
    }

    let orch = orchestrator(&temp, db.clone());
    let event = wake_for_issue_event(&orch, &issue_id).await;
    assert_eq!(event.attention.to_string(), "needs_authorization");
    match event.fact {
        AttentionFact::AgentIdleWithWork { detail_uri, .. } => {
            assert_eq!(
                detail_uri,
                format!("cairn://p/watch/1/1/{node_segment}/permissions/perm-1")
            );
        }
        other => panic!("expected AgentIdleWithWork, got {:?}", other),
    }
}

#[tokio::test]
async fn wake_for_issue_is_silent_when_no_actionable_state() {
    // attention=None, non-terminal: there is nothing for the watcher to do.
    // `wake_for_issue` must NOT broadcast, otherwise idle-but-progressing
    // recomputes would generate spurious wakes.
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project_id = common::create_project(&db, "watch").await;
    let issue_id = insert_issue(&db, &project_id, 1, "none", 100).await;
    let orch = orchestrator(&temp, db.clone());

    let mut rx = orch.attention_changed.subscribe();
    orch.wake_for_issue(&issue_id).await;

    let received = tokio::time::timeout(Duration::from_millis(300), rx.recv()).await;
    assert!(
        received.is_err(),
        "wake_for_issue must be silent for non-terminal, attention=None state"
    );
}

#[tokio::test]
async fn ask_questions_handler_emits_typed_question_event() {
    // End-to-end: drive the real MCP handler (`ask_questions` in `background`
    // mode so we don't have to satisfy the foreground yield/process state).
    // The handler stores the prompt, builds the typed event, and broadcasts.
    // A subscriber receives the full questions inline (no follow-up read).
    use cairn_core::internal::authorization::prompts::ask_questions;
    use cairn_core::internal::callback::types::{
        AskUserPayload, McpCallbackRequest, Question, QuestionOption,
    };
    use cairn_core::internal::orchestrator::AttentionFact;

    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project_id = common::create_project(&db, "watch").await;
    let (issue_id, run_id, _job_id, _node, _seq) =
        seed_run_for_issue(&db, &project_id, 1, "none").await;
    let orch = orchestrator(&temp, db.clone());

    let mut rx = orch.attention_changed.subscribe();

    let payload = AskUserPayload {
        questions: vec![Question {
            question: "Continue?".to_string(),
            header: Some("Confirm".to_string()),
            options: vec![
                QuestionOption {
                    label: "Yes".to_string(),
                    description: String::new(),
                    recommended: false,
                },
                QuestionOption {
                    label: "No".to_string(),
                    description: String::new(),
                    recommended: false,
                },
            ],
            multi_select: false,
            action: None,
        }],
    };
    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: Some(run_id.clone()),
        tool: "ask_user".to_string(),
        payload: serde_json::to_value(&payload).unwrap(),
        tool_use_id: Some("tool-1".to_string()),
        origin: None,
        callback_id: None,
    };

    // Background=true so the handler stores the prompt + emits the typed event
    // without yielding the parent turn (no process state to satisfy in tests).
    cairn_common::task::spawn(async move {
        ask_questions(&orch, &request, payload, true, None).await;
    });

    let event = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("typed Question event must arrive from ask_questions handler")
        .expect("open");
    assert_eq!(event.issue_id, issue_id);
    match event.fact {
        AttentionFact::Question {
            content,
            detail_uri,
            ..
        } => {
            assert_eq!(content.questions.len(), 1);
            assert_eq!(content.questions[0].question, "Continue?");
            assert_eq!(content.questions[0].options.len(), 2);
            assert!(detail_uri.contains("/planner/questions/q-"));
        }
        other => panic!("expected typed Question fact, got {:?}", other),
    }
}

#[tokio::test]
async fn wake_for_issue_emits_idle_with_work_for_open_pr_even_with_none_attention() {
    // The reported bug: a builder finished and opened a PR, but the issue's
    // attention is still `none` (GitHub state unknown). `wake_for_issue` must
    // still emit `AgentIdleWithWork` — pointing at the builder's `/pr` — so an
    // in-flight `watch` returns rather than stalling to budget.
    use cairn_core::internal::orchestrator::AttentionFact;

    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    let project_id = common::create_project(&db, "watch").await;
    let issue_id = insert_issue(&db, &project_id, 1, "none", 100).await;
    seed_open_pr(&db, &project_id, &issue_id, 1, "builder", 150).await;
    let orch = orchestrator(&temp, db.clone());

    let event = wake_for_issue_event(&orch, &issue_id).await;
    assert_eq!(event.issue_id, issue_id);
    assert_eq!(event.attention.to_string(), "none");
    // The event carries the merge_request's updated_at (150), not the stale
    // issue.updated_at (100) — so a watcher whose cursor equals issue.updated_at
    // still clears the gate (Finding 1).
    assert_eq!(event.updated_at, 150);
    match event.fact {
        AttentionFact::AgentIdleWithWork { detail_uri, .. } => {
            assert_eq!(detail_uri, "cairn://p/watch/1/1/builder/pr");
        }
        other => panic!("expected AgentIdleWithWork, got {:?}", other),
    }
}
