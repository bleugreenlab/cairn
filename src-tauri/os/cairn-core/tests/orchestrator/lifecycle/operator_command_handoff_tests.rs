use cairn_core::execution::operator_command_handoff::{
    settle_operator_command_handoff, CommandHandoff,
};
use cairn_core::internal::orchestrator::lifecycle::handoff_followup_tests::{
    complete_turn_without_ending, end_turn, fixture, on_blocking, steered_turn_ends, text, BUILDER,
    OPEN_RUN_REQUEST,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_db::turso::params;
use serde_json::{json, Value};

const HANDOFF: &str = "Run this in your terminal:\n```bash\necho hi\n```";

async fn end_turn_before_resource_delivery(orch: &Orchestrator) {
    orch.turn_end_tails.set_inline(true);
    orch.turn_end_tails.inject_failure("idle_flush", usize::MAX);
    end_turn(orch).await;
}

async fn assistant(orch: &Orchestrator, turn: &str, data: Value) {
    orch.db
        .local
        .execute(
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                            turn_id, created_at)
         SELECT ?3, 'run-b', 'session-b',
                (SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = 'run-b'),
                created_at + 1, 'assistant', ?2, ?1, created_at + 1
           FROM turns WHERE id = ?1",
            params![turn, data.to_string(), uuid::Uuid::now_v7().to_string()],
        )
        .await
        .unwrap();
}

async fn handoff(orch: &Orchestrator, turn: &str) {
    assistant(
        orch,
        turn,
        json!({"eventType":"assistant","content":HANDOFF,"isError":false}),
    )
    .await;
}

async fn settle(orch: &Orchestrator, turn: String) -> CommandHandoff {
    on_blocking(orch, move |orch| {
        settle_operator_command_handoff(orch, BUILDER, "run-b", &turn).unwrap()
    })
    .await
}

async fn assert_counts(orch: &Orchestrator, expected: &str) {
    for sql in [
        "SELECT CAST(count(*) AS TEXT) FROM messages m
          JOIN message_recipients r ON r.message_id = m.id
         WHERE r.recipient_job_id = 'j-builder'
           AND m.content LIKE 'Your last message asked the operator%'",
        "SELECT CAST(count(*) AS TEXT) FROM runner_events
          WHERE kind = 'operator_command_handoff_nudged'",
    ] {
        assert_eq!(text(orch, sql).await.as_deref(), Some(expected), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn operator_command_handoff_nudges_thread_once_per_episode() {
    let orch = fixture("operator-command-thread.db").await;
    orch.db
        .local
        .execute_script(
            "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES ('thread', 'p', 'roadmap', 'active', 'none', 1, 1);
         UPDATE jobs SET thread_id = 'thread', execution_id = NULL, issue_id = NULL,
                         recipe_node_id = NULL WHERE id = 'j-builder';
         UPDATE runs SET issue_id = NULL WHERE id = 'run-b';",
        )
        .await
        .unwrap();
    handoff(&orch, "turn-1").await;
    end_turn_before_resource_delivery(&orch).await;
    assert_counts(&orch, "1").await;
    assert_eq!(
        text(
            &orch,
            "SELECT json_extract(detail_json, '$.thread_id') FROM runner_events
          WHERE kind = 'operator_command_handoff_nudged'
            AND json_extract(detail_json, '$.job_id') = 'j-builder'
            AND json_extract(detail_json, '$.turn_id') = 'turn-1'"
        )
        .await
        .as_deref(),
        Some("thread")
    );
    assert!(matches!(
        settle(&orch, "turn-1".into()).await,
        CommandHandoff::NotApplicable
    ));

    let turn = steered_turn_ends(&orch, 2, false).await;
    handoff(&orch, &turn).await;
    assert!(matches!(
        settle(&orch, turn).await,
        CommandHandoff::NotApplicable
    ));
    assert_counts(&orch, "1").await;

    orch.db.local.execute_script(
        "UPDATE messages SET created_at = 15 WHERE id = 'reconcile:operator-command-nudge:j-builder:turn-1';
         INSERT INTO queued_messages(id, job_id, content, delivery, kind, created_at, delivered_at)
           VALUES ('operator-reply', 'j-builder', 'Try another approach', 'queue', 'operator', 25, 30);",
    ).await.unwrap();
    let turn = steered_turn_ends(&orch, 3, false).await;
    handoff(&orch, &turn).await;
    assert!(matches!(
        settle(&orch, turn.clone()).await,
        CommandHandoff::Nudged
    ));
    assert!(matches!(
        settle(&orch, turn).await,
        CommandHandoff::NotApplicable
    ));
    assert_counts(&orch, "2").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn operator_command_handoff_nudges_builder() {
    let orch = fixture("operator-command-builder.db").await;
    handoff(&orch, "turn-1").await;
    end_turn_before_resource_delivery(&orch).await;
    assert_counts(&orch, "1").await;
    assert_eq!(
        text(
            &orch,
            "SELECT json_extract(detail_json, '$.issue_id') FROM runner_events
          WHERE kind = 'operator_command_handoff_nudged'"
        )
        .await
        .as_deref(),
        Some("i")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn operator_command_handoff_ignores_filing_even_without_request_row() {
    for (index, name) in ["mcp__cairn__write", "cairn.write"].into_iter().enumerate() {
        let orch = fixture(&format!("operator-command-filed-{index}.db")).await;
        assistant(&orch, "turn-1", json!({
            "eventType":"assistant", "isError":false, "toolUses":[{"id":"write-call","name":name,"input":{
                "changes":[{"target":"cairn://requests","mode":"append",
                    "payload":{"kind":"fenced_command","command":"echo hi"}}]
            }}]
        })).await;
        handoff(&orch, "turn-1").await;
        complete_turn_without_ending(&orch).await;
        assert!(
            matches!(
                settle(&orch, "turn-1".into()).await,
                CommandHandoff::NotApplicable
            ),
            "{name}"
        );
        assert_counts(&orch, "0").await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn operator_command_handoff_ignores_delegated_stopped_and_self_waking_jobs() {
    for (index, sql) in [
        "UPDATE jobs SET parent_job_id = 'parent-job' WHERE id = 'j-builder'",
        "UPDATE turns SET end_reason = 'user_stop' WHERE id = 'turn-1'",
        "INSERT INTO agent_waits(id, job_id, run_id, session_id, predecessor_turn_id,
                                 tool_use_id, condition_json, state, created_at)
           VALUES ('wait', 'j-builder', 'run-b', 'session-b', 'turn-1', 'tu', '{}', 'pending', 11)",
        "INSERT INTO prompts(id, run_id, job_id, turn_id, questions, created_at)
           VALUES ('q', 'run-b', 'j-builder', 'turn-1', '[]', 11)",
        "INSERT INTO run_batch_detached(request_id, job_id, run_id, state, reason, created_ms)
           VALUES ('batch', 'j-builder', 'run-b', 'running', 'captured inline', 11000)",
        OPEN_RUN_REQUEST,
    ]
    .into_iter()
    .enumerate()
    {
        let orch = fixture(&format!("operator-command-ineligible-{index}.db")).await;
        orch.db.local.execute_script(sql).await.unwrap();
        handoff(&orch, "turn-1").await;
        complete_turn_without_ending(&orch).await;
        assert!(
            matches!(
                settle(&orch, "turn-1".into()).await,
                CommandHandoff::NotApplicable
            ),
            "{sql}"
        );
        assert_counts(&orch, "0").await;
    }
}
