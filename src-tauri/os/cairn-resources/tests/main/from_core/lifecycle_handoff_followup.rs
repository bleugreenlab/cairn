use cairn_core::internal::execution::handoff_followup::MissingHandoff;
use cairn_core::internal::orchestrator::lifecycle::finalize_run;
use cairn_core::internal::orchestrator::lifecycle::handoff_followup_tests::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::RunStatus;
use cairn_db::turso::params;
use std::time::Duration;

const NODE_URI: &str = "cairn://p/prj/2/1/builder";

async fn continued_turn(orch: &Orchestrator, after: &str) -> String {
    let started = std::time::Instant::now();
    let turn_id = loop {
        if let Some(head) = text(
            orch,
            &format!(
                "SELECT t.id FROM jobs j JOIN turns t ON t.id = j.current_turn_id
                  WHERE j.id = '{BUILDER}' AND t.id != '{after}'"
            ),
        )
        .await
        {
            break head;
        }
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "the builder was never resumed past {after}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    orch.db
        .local
        .execute(
            "UPDATE turns SET state = 'running', started_at = 20 WHERE id = ?1 AND state = 'pending'",
            params![turn_id.clone()],
        )
        .await
        .unwrap();
    orch.process_state.begin_turn("run-b", &turn_id);
    orch.process_state
        .set_current_turn_id("run-b", Some(&turn_id));
    turn_id
}

async fn steer_delivered_into(orch: &Orchestrator) -> Option<String> {
    text(
        orch,
        &format!(
            "SELECT e.turn_id FROM attention_pushes ap
               JOIN messages m ON ap.key = 'direct:' || m.id
               JOIN events e ON e.id = ap.delivered_event_id
              WHERE ap.recipient = '{BUILDER}' AND m.content LIKE '{STEER_PREFIX}%'"
        ),
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_ending_without_its_handoff_is_steered_once_then_surfaced_to_its_parent() {
    let orch = fixture("handoff-followup-surfaced.db").await;
    end_turn(&orch).await;

    let sent = steers(&orch).await;
    assert_eq!(sent.len(), 1, "exactly one steer: {sent:?}");
    assert!(sent[0].contains("`create-pr`"), "{}", sent[0]);
    assert!(sent[0].contains("`cairn:~/create-pr`"), "{}", sent[0]);
    assert!(
        sent[0].contains("nothing has been handed off"),
        "{}",
        sent[0]
    );
    assert_eq!(
        text(
            &orch,
            "SELECT handoff_followup_turn_id FROM jobs WHERE id = 'j-builder'"
        )
        .await
        .as_deref(),
        Some("turn-1"),
        "the steer is recorded against the turn whose end sent it"
    );
    assert!(
        parent_pushes(&orch).await.is_empty(),
        "the parent hears nothing yet"
    );

    let turn_2 = continued_turn(&orch, "turn-1").await;
    assert_eq!(
        steer_delivered_into(&orch).await.as_deref(),
        Some(turn_2.as_str()),
        "the steer is what the next turn carried"
    );
    end_turn(&orch).await;

    assert_eq!(steers(&orch).await.len(), 1, "never a second steer");
    assert_eq!(job_status(&orch).await, "blocked", "resumable, not failed");
    assert!(text(
        &orch,
        "SELECT CAST(handoff_unwritten_at AS TEXT) FROM jobs WHERE id = 'j-builder'"
    )
    .await
    .is_some());
    assert_eq!(
        parent_pushes(&orch).await,
        vec![format!("parent-job child-unhanded:{NODE_URI}")],
        "the coordinator driving the parent is told once"
    );
    let marked = cairn_core::internal::execution::missing_output::blocked_on_output(
        &orch.db.local,
        cairn_core::internal::execution::approvals::ApprovalScope::Jobs(vec![BUILDER.to_string()]),
    )
    .await
    .unwrap();
    assert!(marked[0].unhanded_since.is_some(), "{marked:?}");
    let body = cairn_core::internal::orchestrator::lifecycle::render_unhanded_push_body(
        &orch,
        "parent-job",
        NODE_URI,
    )
    .await
    .unwrap();
    assert!(body.contains("is idle without handoff"), "{body}");
    assert!(body.contains("`create-pr`"), "{body}");

    assert_eq!(settle_directly(&orch).await, MissingHandoff::NotOwed);
    on_blocking(&orch, |orch| {
        finalize_run(orch, "run-b", RunStatus::Exited);
        finalize_run(orch, "run-b", RunStatus::Exited);
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(steers(&orch).await.len(), 1);
    assert_eq!(parent_pushes(&orch).await.len(), 1);
    assert_eq!(
        text(
            &orch,
            "SELECT current_turn_id FROM jobs WHERE id = 'j-builder'"
        )
        .await
        .as_deref(),
        Some(turn_2.as_str()),
        "no automatic resume after the node was surfaced"
    );
}

async fn steer_then_mark(orch: &Orchestrator) -> String {
    end_turn(orch).await;
    assert_eq!(steers(orch).await.len(), 1, "exactly one steer");
    let turn_2 = continued_turn(orch, "turn-1").await;
    end_turn(orch).await;
    assert!(
        text(
            orch,
            "SELECT CAST(handoff_unwritten_at AS TEXT) FROM jobs WHERE id = 'j-builder'"
        )
        .await
        .is_some(),
        "marked idle without handoff"
    );
    assert_eq!(
        parent_pushes(orch).await,
        vec![format!("parent-job child-unhanded:{NODE_URI}")]
    );
    turn_2
}

#[tokio::test(flavor = "multi_thread")]
async fn a_spent_armed_wake_leaves_the_steer_then_mark_sequence_unchanged() {
    let orch = fixture("handoff-followup-spent-wake.db").await;
    arm_checks_wake(&orch, "active").await;
    set_wave(&orch, "completed").await;
    steer_then_mark(&orch).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_marked_idle_without_handoff_is_resumed_when_its_armed_wake_fires() {
    let orch = fixture("handoff-followup-marked-resumes.db").await;
    let turn_2 = steer_then_mark(&orch).await;
    arm_checks_wake(&orch, "active").await;

    assert_eq!(
        route_own_checks_settled(&orch).await,
        cairn_core::internal::orchestrator::wakes::WakeRouteAction::Delivered
    );
    let turn_3 = continued_turn(&orch, &turn_2).await;
    assert_ne!(turn_3, turn_2, "the fired wake started a turn");
    assert_eq!(
        text(
            &orch,
            "SELECT id FROM wake_subscriptions WHERE id = 'armed-checks'"
        )
        .await,
        None,
        "the one-shot is consumed by firing"
    );
}
