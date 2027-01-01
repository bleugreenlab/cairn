use cairn_core::execution::dead_air::{ESCALATE_BASE_SECS, OPERATOR_AFTER_SECS};
use cairn_core::execution::handoff_followup::MissingHandoff;
use cairn_core::internal::orchestrator::lifecycle::dead_air::sweep_dead_air_at;
use cairn_core::internal::orchestrator::lifecycle::handoff_followup_tests::{
    complete_turn_without_ending, fixture, job_status, on_blocking, parent_pushes, settle_directly,
    steers, text, BUILDER, OPEN_RUN_REQUEST,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::RowExt;
use cairn_db::turso::params;

const HOUR: i64 = 60 * 60;
const MARKED: i64 = 100;

async fn sweep(orch: &Orchestrator, now: i64) -> usize {
    on_blocking(orch, move |orch| sweep_dead_air_at(orch, now)).await
}

async fn rungs(orch: &Orchestrator) -> Vec<(String, i64, i64)> {
    orch.db
        .local
        .query_all(
            "SELECT json_extract(detail_json, '$.rung'), json_extract(detail_json, '$.k'),
                    json_extract(detail_json, '$.anchor')
               FROM runner_events WHERE kind = 'dead_air_rung' ORDER BY rowid",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?)),
        )
        .await
        .unwrap()
}

async fn operator_entries(orch: &Orchestrator) -> Vec<(String, i64)> {
    orch.db
        .local
        .query_all(
            "SELECT source_id, cause_open FROM operator_notifications
              WHERE kind = 'child_dead_air' ORDER BY at",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?)),
        )
        .await
        .unwrap()
}

async fn exec(orch: &Orchestrator, sql: &str) {
    orch.db.local.execute_script(sql).await.unwrap();
}

async fn seat(orch: &Orchestrator) {
    exec(
        orch,
        "INSERT INTO run_queue(execution_id, issue_id, rank, added_at, seat_place)
           VALUES ('e', 'i', 1, 1, 1)",
    )
    .await;
}

async fn marked_child(db_name: &str) -> Orchestrator {
    let orch = fixture(db_name).await;
    complete_turn_without_ending(&orch).await;
    exec(
        &orch,
        &format!(
            "UPDATE jobs SET handoff_unwritten_at = {MARKED}, handoff_unwritten_reason = 'quiet',
                             handoff_followup_turn_id = 'turn-1', handoff_followup_nudges = 1,
                             head_turn = 'idle'
              WHERE id = '{BUILDER}'"
        ),
    )
    .await;
    seat(&orch).await;
    orch
}

fn escalations(rungs: &[(String, i64, i64)]) -> Vec<i64> {
    rungs
        .iter()
        .filter(|(rung, _, _)| rung == "escalate")
        .map(|(_, k, _)| *k)
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn deferred_dead_air_is_steered_after_the_window_then_reported() {
    let orch = fixture("dead-air-deferred.db").await;
    exec(
        &orch,
        "INSERT INTO agent_waits(id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id,
                                 condition_json, state, created_at)
           VALUES ('wait', 'j-builder', 'run-b', 'session-b', 'turn-1', 'tu', '{}', 'pending', 11)",
    )
    .await;
    complete_turn_without_ending(&orch).await;
    assert_eq!(settle_directly(&orch).await, MissingHandoff::NotOwed);
    exec(
        &orch,
        "UPDATE agent_waits SET state = 'resolved' WHERE id = 'wait'",
    )
    .await;
    exec(
        &orch,
        "UPDATE jobs SET head_turn = 'idle' WHERE id = 'j-builder'",
    )
    .await;

    assert_eq!(sweep(&orch, 11 + 30).await, 0);
    assert!(steers(&orch).await.is_empty(), "inside the settle window");
    assert_eq!(sweep(&orch, 11 + 61).await, 1);
    assert_eq!(steers(&orch).await.len(), 1);
    assert_eq!(
        sweep(&orch, 11 + 120).await,
        0,
        "a replayed tick steers nothing"
    );
    assert_eq!(steers(&orch).await.len(), 1);
    let minted = text(
        &orch,
        "SELECT id FROM turns WHERE job_id = 'j-builder' AND id <> 'turn-1'",
    )
    .await
    .expect("the sweep woke the node");
    exec(
        &orch,
        &format!(
            "UPDATE turns SET state = 'complete', run_id = 'run-b', started_at = 20,
                              ended_at = 25, updated_at = 25
              WHERE id = '{minted}';
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                turn_id, created_at)
               VALUES ('carried', 'run-b', 'session-b', 200, 20, 'user', '{{}}', '{minted}', 20);
             UPDATE attention_pushes SET delivered_event_id = 'carried'
              WHERE recipient = '{BUILDER}' AND delivered_event_id IS NULL;
             UPDATE jobs SET current_turn_id = '{minted}' WHERE id = '{BUILDER}';"
        ),
    )
    .await;
    cairn_core::internal::orchestrator::lifecycle::handoff_followup_tests::recompute(&orch).await;
    exec(
        &orch,
        "UPDATE jobs SET head_turn = 'idle' WHERE id = 'j-builder'",
    )
    .await;
    assert_eq!(sweep(&orch, 25 + 61).await, 1);
    assert_eq!(parent_pushes(&orch).await.len(), 1);
    assert_eq!(steers(&orch).await.len(), 1, "no second steer");
    let body = cairn_core::internal::orchestrator::lifecycle::render_unhanded_push_body(
        &orch,
        "parent-job",
        "cairn://p/prj/2/1/builder",
    )
    .await
    .unwrap();
    for part in [
        "is idle without handoff",
        "It has been idle for",
        "`cairn://p/prj/2/1/builder/messages`",
        "action:\"defer\"",
        "action:\"stop\"",
        "mute its issue",
    ] {
        assert!(body.contains(part), "{part}: {body}");
    }
    let recorded: Vec<String> = rungs(&orch)
        .await
        .into_iter()
        .map(|(rung, _, _)| rung)
        .collect();
    assert_eq!(recorded, ["nudge", "parent"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_seated_marked_child_climbs_the_ladder_to_the_operator_once() {
    let orch = marked_child("dead-air-ladder.db").await;
    let mut fingerprints = std::collections::BTreeSet::new();
    for hours in 1..=9 {
        for minute in [0, 30] {
            let now = MARKED + hours * HOUR + minute * 60;
            sweep(&orch, now).await;
            sweep(&orch, now).await;
            fingerprints.extend(
                orch.db
                    .local
                    .query_all(
                        "SELECT fingerprint FROM attention_pushes
                          WHERE key LIKE 'child-unhanded:%' AND fingerprint IS NOT NULL",
                        (),
                        |row| row.text(0),
                    )
                    .await
                    .unwrap(),
            );
        }
    }
    let fingerprints: Vec<String> = fingerprints.into_iter().collect();
    let recorded = rungs(&orch).await;
    assert_eq!(escalations(&recorded), [0, 1, 2], "{recorded:?}");
    assert_eq!(
        recorded
            .iter()
            .filter(|(rung, _, _)| rung == "operator")
            .count(),
        1
    );
    assert_eq!(fingerprints.len(), 3, "{fingerprints:?}");
    assert!(fingerprints[0].ends_with(&format!("#esc0@{MARKED}")));
    assert_eq!(
        operator_entries(&orch).await,
        [(format!("{BUILDER}:{MARKED}"), 1)]
    );

    let told = text(
        &orch,
        "SELECT CAST(dead_air_operator_anchor AS TEXT) FROM jobs WHERE id = 'j-builder'",
    )
    .await
    .unwrap();
    assert_eq!(told, MARKED.to_string(), "the told silence is its anchor");

    exec(
        &orch,
        "UPDATE run_queue SET parked_at = 1 WHERE execution_id = 'e'",
    )
    .await;
    sweep(&orch, MARKED + 10 * HOUR).await;
    assert_eq!(
        operator_entries(&orch).await,
        [(format!("{BUILDER}:{MARKED}"), 0)]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unseated_marked_child_is_never_escalated() {
    let orch = marked_child("dead-air-unseated.db").await;
    exec(&orch, "DELETE FROM run_queue").await;
    for hours in 1..=24 {
        sweep(&orch, MARKED + hours * HOUR).await;
    }
    assert!(rungs(&orch).await.is_empty());
    assert!(operator_entries(&orch).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parent_message_restarts_the_ladder() {
    let orch = marked_child("dead-air-parent-message.db").await;
    sweep(&orch, MARKED + 2 * HOUR).await;
    let message_at = MARKED + 3 * HOUR;
    exec(
        &orch,
        &format!(
            "INSERT INTO runs(id, job_id, issue_id, project_id, session_id, status, start_mode,
                              created_at, updated_at)
               VALUES ('run-parent', 'parent-job', 'parent', 'p', 'parent-session', 'live', 'fresh',
                       3, 3);
             INSERT INTO messages(id, channel_type, sender_run_id, sender_name, content, created_at)
               VALUES ('nudge', 'direct', 'run-parent', 'coordinator', 'finish up', {message_at});
             INSERT INTO message_recipients(message_id, position, recipient_job_id, created_at)
               VALUES ('nudge', 0, '{BUILDER}', {message_at});"
        ),
    )
    .await;
    for hours in [4, 5, 6, 8, 9] {
        sweep(&orch, MARKED + hours * HOUR).await;
    }
    let recorded = rungs(&orch).await;
    let anchors: Vec<(i64, i64)> = recorded
        .iter()
        .filter(|(rung, _, _)| rung == "escalate")
        .map(|(_, k, anchor)| (*k, *anchor))
        .collect();
    assert_eq!(
        anchors,
        [(0, MARKED), (0, message_at), (1, message_at)],
        "the 4h reminder of the old silence never fired: {recorded:?}"
    );
    assert!(operator_entries(&orch).await.is_empty());
    sweep(&orch, message_at + OPERATOR_AFTER_SECS).await;
    assert_eq!(
        operator_entries(&orch).await,
        [(format!("{BUILDER}:{message_at}"), 1)]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_resumed_child_leaves_the_ladder_and_the_sweep_gives_the_message_time() {
    use cairn_core::internal::orchestrator::lifecycle::handoff_followup_tests::{
        message_builder, SENDER_RUNS,
    };
    const AT_REST: &str = "UPDATE turns SET state = 'complete', ended_at = 11, updated_at = 11
          WHERE job_id = 'j-builder' AND id <> 'turn-1';
         UPDATE jobs SET status = 'blocked', head_turn = 'idle' WHERE id = 'j-builder';";
    let orch = marked_child("dead-air-resumed.db").await;
    exec(&orch, SENDER_RUNS).await;
    sweep(&orch, MARKED + 8 * HOUR).await;
    let old = format!("{BUILDER}:{MARKED}");
    assert_eq!(operator_entries(&orch).await, [(old.clone(), 1)]);
    exec(
        &orch,
        "UPDATE jobs SET dead_air_deferred_until = 200 WHERE id = 'j-builder'",
    )
    .await;

    message_builder(&orch, Some("run-parent"), None).await;
    assert_eq!(operator_entries(&orch).await, [(old.clone(), 0)]);
    assert_eq!(
        text(
            &orch,
            "SELECT dead_air_deferred_until || ' ' || dead_air_escalations || ' '
                    || (dead_air_anchor_at IS NULL) FROM jobs WHERE id = 'j-builder'"
        )
        .await
        .as_deref(),
        Some("200 0 1"),
        "the defer stays and the clock is cleared"
    );

    exec(&orch, AT_REST).await;
    let sent = restarted_at(&orch).await;
    exec(
        &orch,
        &format!(
            "INSERT INTO messages(id, channel_type, sender_run_id, sender_name, content, created_at)
               VALUES ('aside', 'direct', 'run-parent', 'coordinator', 'fyi', {at});
             INSERT INTO message_recipients(message_id, position, recipient_job_id, wake, created_at)
               VALUES ('aside', 0, '{BUILDER}', 'passive', {at});",
            at = sent + 30
        ),
    )
    .await;
    sweep(&orch, sent + 59).await;
    assert!(steers(&orch).await.is_empty(), "the message gets its turn");
    sweep(&orch, sent + 61).await;
    assert_eq!(
        steers(&orch).await.len(),
        1,
        "a lost wake is still steered, and a passive message does not delay it"
    );

    exec(&orch, AT_REST).await;
    let again = sent + HOUR;
    exec(
        &orch,
        &format!(
            "UPDATE jobs SET handoff_unwritten_at = {again} WHERE id = 'j-builder';
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                created_at)
               VALUES ('told', 'run-b', 'session-b', 900, 1, 'user', '{{}}', 1);
             UPDATE attention_pushes SET delivered_event_id = 'told'
              WHERE recipient = 'parent-job' AND delivered_event_id IS NULL;
             INSERT INTO attention_pushes(id, recipient, content_ref, wake, boundary, key,
                                          created_at, fingerprint)
               SELECT 'second-mark', recipient, content_ref, wake, boundary, key, {again},
                      'turn-second'
                 FROM attention_pushes WHERE key LIKE 'child-unhanded:%' LIMIT 1;"
        ),
    )
    .await;
    sweep(&orch, again + OPERATOR_AFTER_SECS).await;
    sweep(&orch, again + OPERATOR_AFTER_SECS + 60).await;
    assert_eq!(
        operator_entries(&orch).await,
        [(old, 0), (format!("{BUILDER}:{again}"), 1)]
    );
    let reminder = text(
        &orch,
        "SELECT fingerprint FROM attention_pushes
          WHERE key LIKE 'child-unhanded:%' AND delivered_event_id IS NULL",
    )
    .await
    .unwrap();
    assert!(
        reminder.starts_with("turn-second#esc"),
        "the reminder names the turn of this mark: {reminder}"
    );
}

async fn push_first_reminder(orch: &Orchestrator) {
    orch.db
        .local
        .write(|conn| {
            Box::pin(async move {
                cairn_core::internal::orchestrator::lifecycle::child_unhanded::tell_watchers_again_conn(
                    conn,
                    "i",
                    "cairn://p/prj/2",
                    "cairn://p/prj/2/1/builder",
                    "turn-1",
                    0,
                    MARKED,
                )
                .await
            })
        })
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_decided_before_a_restart_is_dropped() {
    use cairn_core::internal::orchestrator::lifecycle::dead_air::sweep_dead_air_with_before_acting_for_test;
    use cairn_core::internal::orchestrator::lifecycle::handoff_followup_tests::{
        message_builder, SENDER_RUNS,
    };
    for already_reminded in [false, true] {
        let orch = marked_child(&format!("dead-air-in-flight-{already_reminded}.db")).await;
        exec(&orch, SENDER_RUNS).await;
        if already_reminded {
            sweep(&orch, MARKED + 2 * HOUR).await;
        }
        let before = (rungs(&orch).await, reminders(&orch).await);
        on_blocking(&orch, |orch| {
            let runtime = tokio::runtime::Handle::current();
            sweep_dead_air_with_before_acting_for_test(orch, MARKED + 4 * HOUR, &|| {
                runtime.block_on(message_builder(orch, Some("run-parent"), None));
            })
        })
        .await;
        assert_eq!(
            (rungs(&orch).await, reminders(&orch).await),
            before,
            "already reminded: {already_reminded}"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT dead_air_escalations || ' ' || (dead_air_anchor_at IS NULL) || ' '
                        || (handoff_unwritten_at IS NULL) FROM jobs WHERE id = 'j-builder'"
            )
            .await
            .as_deref(),
            Some("0 1 1")
        );
    }
}

async fn reminders(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT fingerprint FROM attention_pushes
              WHERE key LIKE 'child-unhanded:%' ORDER BY rowid",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

async fn restarted_at(orch: &Orchestrator) -> i64 {
    text(
        orch,
        "SELECT CAST(handoff_followup_restarted_at AS TEXT) FROM jobs WHERE id = 'j-builder'",
    )
    .await
    .expect("the episode restarted")
    .parse()
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn the_sweep_gives_a_queued_operator_message_time_too() {
    let orch = marked_child("dead-air-resumed-operator.db").await;
    on_blocking(&orch, |orch| {
        let operator = cairn_common::identity::PrincipalRef::Machine {
            device_id: "desk".into(),
        };
        cairn_core::messages::queued::enqueue_idempotent_attributed(
            &orch.db.local,
            BUILDER,
            "carry on",
            cairn_core::messages::queued::DeliveryUrgency::Queue,
            "go",
            &operator,
            None,
        )
        .unwrap();
    })
    .await;
    let sent = restarted_at(&orch).await;
    exec(&orch, "UPDATE queued_messages SET delivered_at = 1").await;
    sweep(&orch, sent + 59).await;
    assert!(steers(&orch).await.is_empty());
    sweep(&orch, sent + 61).await;
    assert_eq!(steers(&orch).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_defer_holds_the_clock_until_it_lapses() {
    let orch = marked_child("dead-air-defer.db").await;
    let until = MARKED + 6 * HOUR;
    orch.db
        .local
        .write(move |conn| {
            Box::pin(async move {
                cairn_core::execution::dead_air::defer_conn(conn, BUILDER, until, "parent").await
            })
        })
        .await
        .unwrap();
    for hours in 1..=6 {
        sweep(&orch, MARKED + hours * HOUR - 1).await;
    }
    assert!(rungs(&orch).await.is_empty());
    sweep(&orch, until + ESCALATE_BASE_SECS - 1).await;
    assert!(rungs(&orch).await.is_empty());
    sweep(&orch, until + ESCALATE_BASE_SECS).await;
    assert_eq!(
        rungs(&orch).await,
        [("escalate".to_string(), 0, until)],
        "the anchor is the defer's end"
    );
}

#[test]
fn a_defer_reads_durations_and_times_and_is_capped() {
    use cairn_core::execution::dead_air::{parse_defer_until, DEFER_MAX_SECS};
    assert_eq!(parse_defer_until("4h", 1000), Ok(1000 + 4 * HOUR));
    assert_eq!(parse_defer_until("30m", 1000), Ok(1000 + 1800));
    assert_eq!(
        parse_defer_until("30d", 1000),
        Ok(1000 + DEFER_MAX_SECS),
        "capped at 7 days"
    );
    assert_eq!(parse_defer_until("1970-01-01T01:00:00Z", 1000), Ok(3600));
    assert!(parse_defer_until("soon", 1000).is_err());
    assert!(parse_defer_until("0h", 1000).is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn hard_pauses_hold_the_clock() {
    let cases: [(&str, &str); 9] = [
        (
            "its own check wave in flight",
            "INSERT INTO turn_end_check_attempts(id, job_id, state, created_at, updated_at)
               VALUES ('wave', 'j-builder', 'submitted', 11000, 11000);
             UPDATE jobs SET turn_end_check_attempt_id = 'wave' WHERE id = 'j-builder';",
        ),
        (
            "its review sibling running",
            "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, status,
                              uri_segment, node_name, head_turn, created_at, updated_at)
               VALUES ('review-1', 'e', 'review', 'i', 'p', 'running', 'review-1', 'Review',
                       'running', 12, 12)",
        ),
        (
            "an open question",
            "INSERT INTO prompts(id, run_id, job_id, turn_id, questions, created_at)
               VALUES ('q', 'run-b', 'j-builder', 'turn-1', '[]', 11)",
        ),
        ("an open run request", OPEN_RUN_REQUEST),
        (
            "its issue muted by its parent",
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json,
                                            state, created_by, created_at, updated_at, one_shot)
               VALUES ('mute', 'parent-job', 'issue', 'cairn://p/prj/2', NULL, 'muted', 'agent',
                       12, 12, 0)",
        ),
        (
            "the operator's stop",
            "UPDATE turns SET end_reason = 'user_stop' WHERE id = 'turn-1'",
        ),
        (
            "a pending wait",
            "INSERT INTO agent_waits(id, job_id, run_id, session_id, predecessor_turn_id,
                                     tool_use_id, condition_json, state, created_at)
               VALUES ('wait', 'j-builder', 'run-b', 'session-b', 'turn-1', 'tu', '{}',
                       'pending', 11)",
        ),
        (
            "a parked detached batch",
            "INSERT INTO run_batch_detached (request_id, job_id, run_id, state, reason, created_ms)
               VALUES ('batch', 'j-builder', 'run-b', 'parked', 'waiting inline', 11000)",
        ),
        (
            "a parent's defer",
            "UPDATE jobs SET dead_air_deferred_until = 999999999 WHERE id = 'j-builder'",
        ),
    ];
    for (index, (case, sql)) in cases.into_iter().enumerate() {
        let orch = marked_child(&format!("dead-air-paused-{index}.db")).await;
        exec(&orch, sql).await;
        for hours in 1..=24 {
            sweep(&orch, MARKED + hours * HOUR).await;
        }
        assert!(rungs(&orch).await.is_empty(), "{case}");
        assert!(operator_entries(&orch).await.is_empty(), "{case}");
        assert!(parent_pushes(&orch).await.is_empty(), "{case}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_submitted_head_is_never_clocked() {
    let orch = marked_child("dead-air-submitted.db").await;
    exec(
        &orch,
        "UPDATE jobs SET submission_gate = 1, branch = 'agent/i' WHERE id = 'j-builder';
         INSERT INTO merge_requests (id, job_id, project_id, issue_id, source_branch, target_branch,
                                     title, status, github_pr_number, head_sha, opened_at, updated_at)
           VALUES ('mr', 'j-builder', 'p', 'i', 'agent/i', 'main', 'T', 'open', 7, 'h1', 11, 11);
         INSERT INTO todos(id, job_id, todo_id, content, status, position, created_at, updated_at)
           VALUES ('t1', 'j-builder', 't1', 'step', 'pending', 0, 50, 50),
                  ('t2', 'j-builder', 't2', 'step', 'in_progress', 1, 50, 50);",
    )
    .await;
    cairn_core::internal::orchestrator::lifecycle::handoff_followup_tests::submit_head(
        &orch,
        "pr-1",
        1,
        "h1h1h1h1h1h1h1",
    )
    .await;
    exec(
        &orch,
        &format!(
            "UPDATE jobs SET handoff_unwritten_at = {MARKED}, handoff_unwritten_reason = 'quiet',
                             status = 'idle', head_turn = 'idle'
              WHERE id = '{BUILDER}'"
        ),
    )
    .await;
    for hours in 1..=24 {
        sweep(&orch, MARKED + hours * HOUR).await;
    }
    assert!(rungs(&orch).await.is_empty());
    assert!(operator_entries(&orch).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_marked_child_is_not_escalated_while_its_merge_is_armed() {
    const ARMED: &str = "j-armed";
    let orch = cairn_core::internal::orchestrator::lifecycle::handoff_followup_tests::fixture_for(
        "dead-air-armed.db",
        ARMED,
    )
    .await;
    seat(&orch).await;
    exec(
        &orch,
        &format!(
            "UPDATE turns SET state = 'complete', ended_at = 11 WHERE id = 'turn-1';
             UPDATE jobs SET submission_gate = 1, branch = 'agent/i' WHERE id = '{ARMED}';
             INSERT INTO merge_requests (id, job_id, project_id, issue_id, source_branch,
                                         target_branch, title, status, github_pr_number, head_sha,
                                         opened_at, updated_at)
               VALUES ('mr', '{ARMED}', 'p', 'i', 'agent/i', 'main', 'T', 'open', 7,
                       'h1h1h1h1h1h1h1', 11, 11);"
        ),
    )
    .await;
    cairn_core::internal::orchestrator::lifecycle::handoff_followup_tests::submit_head_for(
        &orch,
        ARMED,
        "pr-1",
        1,
        "h1h1h1h1h1h1h1",
    )
    .await;
    exec(
        &orch,
        &format!(
            "UPDATE jobs SET handoff_unwritten_at = {MARKED}, handoff_unwritten_reason = 'quiet',
                             status = 'idle', head_turn = 'idle'
              WHERE id = '{ARMED}';
             INSERT INTO merge_intents (merge_request_id, intent_id, head_sha, actor_kind, surface,
                                        notification_destination, method)
               VALUES ('mr', 'intent', 'h1h1h1h1h1h1h1', 'operator-ui', 'operator-ui', '',
                       'squash');"
        ),
    )
    .await;
    cairn_core::internal::orchestrator::lifecycle::dead_air::rest_at_head_for_test(
        ARMED,
        "turn-1",
        "h2h2h2h2h2h2h2",
    );
    for hours in 1..=24 {
        sweep(&orch, MARKED + hours * HOUR).await;
    }
    assert!(rungs(&orch).await.is_empty());
    assert!(operator_entries(&orch).await.is_empty());
    assert!(parent_pushes(&orch).await.is_empty());

    exec(
        &orch,
        "UPDATE merge_intents SET state = 'settled', outcome = 'disarmed', settled_at = 12",
    )
    .await;
    sweep(&orch, MARKED + 24 * HOUR).await;
    assert!(!escalations(&rungs(&orch).await).is_empty());
    assert_eq!(parent_pushes(&orch).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lifted_pause_fires_once_at_the_highest_overdue_step() {
    let orch = marked_child("dead-air-lift.db").await;
    exec(
        &orch,
        "INSERT INTO agent_waits(id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id,
                                 condition_json, state, created_at)
           VALUES ('wait', 'j-builder', 'run-b', 'session-b', 'turn-1', 'tu', '{}', 'pending', 11)",
    )
    .await;
    sweep(&orch, MARKED + 20 * HOUR).await;
    assert!(rungs(&orch).await.is_empty());
    exec(
        &orch,
        "UPDATE agent_waits SET state = 'resolved' WHERE id = 'wait'",
    )
    .await;
    sweep(&orch, MARKED + 20 * HOUR).await;
    sweep(&orch, MARKED + 20 * HOUR + 30).await;
    let recorded = rungs(&orch).await;
    assert_eq!(escalations(&recorded), [3], "{recorded:?}");
    assert_eq!(
        recorded
            .iter()
            .filter(|(rung, _, _)| rung == "operator")
            .count(),
        1
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn open_work_after_the_handoff_is_owed() {
    const ARTIFACT: &str =
        "INSERT INTO artifacts(id, job_id, artifact_type, output_name, data, version, created_at,
                               updated_at)
           VALUES ('pr', 'j-builder', 'create-pr', 'create-pr', '{\"title\":\"t\",\"body\":\"b\"}',
                   1, 30, 30)";
    async fn open_work_steers(orch: &Orchestrator) -> Vec<String> {
        orch.db
            .local
            .query_all(
                "SELECT m.content FROM messages m
                   JOIN message_recipients rr ON rr.message_id = m.id
                  WHERE rr.recipient_job_id = 'j-builder' AND m.sender_name = 'system'
                    AND m.content LIKE 'You wrote `create-pr`%'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
    }
    let orch = fixture("dead-air-open-work.db").await;
    exec(&orch, ARTIFACT).await;
    exec(
        &orch,
        "INSERT INTO todos(id, job_id, todo_id, content, status, position, created_at, updated_at)
           VALUES ('t1', 'j-builder', 't1', 'follow-up', 'in_progress', 0, 40, 40),
                  ('t2', 'j-builder', 't2', 'stale', 'pending', 1, 5, 5)",
    )
    .await;
    complete_turn_without_ending(&orch).await;
    exec(
        &orch,
        "UPDATE jobs SET status = 'idle' WHERE id = 'j-builder'",
    )
    .await;
    assert_eq!(job_status(&orch).await, "idle");
    assert_eq!(settle_directly(&orch).await, MissingHandoff::Asked);
    let sent = open_work_steers(&orch).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(
        sent[0].contains("1 todo you updated is still open"),
        "{}",
        sent[0]
    );

    orch.db
        .local
        .write(|conn| {
            Box::pin(async move {
                cairn_core::execution::handoff_followup::artifact_written_conn(conn, BUILDER, 60)
                    .await
            })
        })
        .await
        .unwrap();
    assert_eq!(
        text(
            &orch,
            "SELECT handoff_followup_turn_id FROM jobs WHERE id = 'j-builder'"
        )
        .await,
        None
    );

    let orch = fixture("dead-air-stale-todos.db").await;
    exec(&orch, ARTIFACT).await;
    exec(
        &orch,
        "INSERT INTO todos(id, job_id, todo_id, content, status, position, created_at, updated_at)
           VALUES ('t2', 'j-builder', 't2', 'stale', 'pending', 0, 5, 5)",
    )
    .await;
    complete_turn_without_ending(&orch).await;
    exec(
        &orch,
        "UPDATE jobs SET status = 'idle' WHERE id = 'j-builder'",
    )
    .await;
    assert_eq!(settle_directly(&orch).await, MissingHandoff::NotOwed);
    assert!(open_work_steers(&orch).await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_operator_entry_names_the_idle_node() {
    let orch = marked_child("dead-air-entry.db").await;
    sweep(&orch, MARKED + 8 * HOUR).await;
    let row = orch
        .db
        .local
        .query_opt(
            "SELECT job_id, issue_id, at, json_extract(detail_json, '$.idle_s')
               FROM operator_notifications WHERE kind = 'child_dead_air'",
            params![],
            |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?, row.i64(3)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        row,
        Some((
            BUILDER.to_string(),
            "i".to_string(),
            MARKED,
            MARKED + 8 * HOUR - 11
        ))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reminder_pushed_but_never_claimed_is_claimed_next_tick() {
    let orch = marked_child("dead-air-unclaimed.db").await;
    push_first_reminder(&orch).await;
    let pushes = parent_pushes(&orch).await;
    assert_eq!(pushes.len(), 1);
    sweep(&orch, MARKED + 2 * HOUR).await;
    assert_eq!(parent_pushes(&orch).await, pushes, "no second push");
    assert_eq!(
        escalations(&rungs(&orch).await),
        [0],
        "the step is claimed and recorded"
    );
    assert_eq!(
        text(
            &orch,
            "SELECT CAST(dead_air_escalations AS TEXT) FROM jobs WHERE id = 'j-builder'"
        )
        .await
        .as_deref(),
        Some("1")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reanchored_silence_keeps_its_own_notice_when_the_old_one_closes() {
    let orch = marked_child("dead-air-reanchor-gap.db").await;
    sweep(&orch, MARKED + 8 * HOUR).await;
    assert_eq!(
        operator_entries(&orch).await,
        [(format!("{BUILDER}:{MARKED}"), 1)]
    );
    let message_at = MARKED + 9 * HOUR;
    exec(
        &orch,
        &format!(
            "INSERT INTO runs(id, job_id, issue_id, project_id, session_id, status, start_mode,
                              created_at, updated_at)
               VALUES ('run-parent', 'parent-job', 'parent', 'p', 'parent-session', 'live', 'fresh',
                       3, 3);
             INSERT INTO messages(id, channel_type, sender_run_id, sender_name, content, created_at)
               VALUES ('nudge', 'direct', 'run-parent', 'coordinator', 'finish up', {message_at});
             INSERT INTO message_recipients(message_id, position, recipient_job_id, created_at)
               VALUES ('nudge', 0, '{BUILDER}', {message_at});"
        ),
    )
    .await;
    sweep(&orch, message_at + 9 * HOUR).await;
    assert_eq!(
        operator_entries(&orch).await,
        [
            (format!("{BUILDER}:{MARKED}"), 0),
            (format!("{BUILDER}:{message_at}"), 1)
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_earlier_report_never_suppresses_a_later_silence() {
    let orch = marked_child("dead-air-stamp.db").await;
    let message_at = MARKED + 8 * HOUR + 60;
    exec(
        &orch,
        &format!(
            "UPDATE jobs SET dead_air_anchor_at = {MARKED}, dead_air_escalations = 3,
                             dead_air_operator_anchor = {MARKED}
              WHERE id = '{BUILDER}';
             INSERT INTO runs(id, job_id, issue_id, project_id, session_id, status, start_mode,
                              created_at, updated_at)
               VALUES ('run-parent', 'parent-job', 'parent', 'p', 'parent-session', 'live', 'fresh',
                       3, 3);
             INSERT INTO messages(id, channel_type, sender_run_id, sender_name, content, created_at)
               VALUES ('nudge', 'direct', 'run-parent', 'coordinator', 'finish up', {message_at});
             INSERT INTO message_recipients(message_id, position, recipient_job_id, created_at)
               VALUES ('nudge', 0, '{BUILDER}', {message_at});"
        ),
    )
    .await;
    sweep(&orch, message_at + 8 * HOUR).await;
    assert!(
        operator_entries(&orch)
            .await
            .contains(&(format!("{BUILDER}:{message_at}"), 1)),
        "{:?}",
        operator_entries(&orch).await
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wake_lost_after_the_claim_is_recovered_by_the_reconcile() {
    let orch = marked_child("dead-air-lost-wake.db").await;
    push_first_reminder(&orch).await;
    exec(
        &orch,
        &format!(
            "UPDATE jobs SET dead_air_anchor_at = {MARKED}, dead_air_escalations = 1
              WHERE id = '{BUILDER}';
             UPDATE jobs SET head_turn = 'idle' WHERE id = 'parent-job';"
        ),
    )
    .await;
    let woken = on_blocking(&orch, |orch| {
        cairn_core::internal::orchestrator::lifecycle::dead_air::reconcile_reminder_wakes(
            orch,
            &orch.db.local,
        )
    })
    .await;
    assert_eq!(woken, ["parent-job".to_string()]);

    exec(
        &orch,
        "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                            created_at)
           VALUES ('drained', 'run-b', 'session-b', 900, 1, 'user', '{}', 1);
         UPDATE attention_pushes SET delivered_event_id = 'drained'
          WHERE recipient = 'parent-job' AND delivered_event_id IS NULL;",
    )
    .await;
    let woken = on_blocking(&orch, |orch| {
        cairn_core::internal::orchestrator::lifecycle::dead_air::reconcile_reminder_wakes(
            orch,
            &orch.db.local,
        )
    })
    .await;
    assert!(woken.is_empty(), "{woken:?}");
}
