use cairn_core::execution::handoff_followup::{MissingHandoff, UnwrittenReason};
use cairn_core::internal::orchestrator::lifecycle::handoff_followup_tests::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_db::turso::params;

async fn fixture(db_name: &str) -> Orchestrator {
    let orch =
        cairn_core::internal::orchestrator::lifecycle::handoff_followup_tests::fixture(db_name)
            .await;
    orch.turn_end_tails.set_inline(true);
    orch
}

#[tokio::test(flavor = "multi_thread")]
async fn replaying_the_steered_turn_end_sends_nothing_more() {
    let orch = fixture("handoff-followup-replay.db").await;
    complete_turn_without_ending(&orch).await;
    assert_eq!(settle_directly(&orch).await, MissingHandoff::Asked);
    for _ in 0..2 {
        assert_eq!(settle_directly(&orch).await, MissingHandoff::AwaitingReply);
    }
    assert_eq!(steers(&orch).await.len(), 1);
    assert!(parent_pushes(&orch).await.is_empty());
}
#[tokio::test(flavor = "multi_thread")]
async fn a_node_that_wrote_its_handoff_is_untouched() {
    let orch = fixture("handoff-followup-written.db").await;
    orch.db
        .local
        .execute(
            "INSERT INTO artifacts(id,job_id,artifact_type,output_name,data,version,created_at,updated_at)
             VALUES('pr','j-builder','create-pr','create-pr','{\"title\":\"t\",\"body\":\"b\"}',1,30,30)",
            (),
        )
        .await
        .unwrap();
    end_turn(&orch).await;
    assert!(steers(&orch).await.is_empty());
    assert_eq!(
        text(
            &orch,
            "SELECT handoff_followup_turn_id FROM jobs WHERE id = 'j-builder'"
        )
        .await,
        None
    );
    assert_ne!(job_status(&orch).await, "blocked");
}
#[tokio::test(flavor = "multi_thread")]
async fn a_self_suspended_node_is_untouched() {
    let cases: [(&str, &str); 8] = [
        (
            "an inline-captured run batch still running, whose settlement queues its notice",
            "INSERT INTO run_batch_detached (request_id, job_id, run_id, state, reason, created_ms)
               VALUES ('batch', 'j-builder', 'run-b', 'running',
                       'its committing call is still waiting inline', 11000)",
        ),
        (
            "an inline-captured run batch still parked, whose call resumes inline",
            "INSERT INTO run_batch_detached (request_id, job_id, run_id, state, reason, created_ms)
               VALUES ('batch', 'j-builder', 'run-b', 'parked',
                       'its committing call is still waiting inline', 11000)",
        ),
        (
            "an unanswered question",
            "INSERT INTO prompts(id, run_id, job_id, turn_id, questions, created_at)
               VALUES ('q', 'run-b', 'j-builder', 'turn-1', '[]', 11)",
        ),
        (
            "a pending permission request",
            "INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, turn_id)
               VALUES ('perm', 'run-b', 'j-builder', 'tu', 'Bash', '{}', 'pending', 11, 'turn-1')",
        ),
        (
            "a pending wait",
            "INSERT INTO agent_waits(id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id, condition_json, state, created_at)
               VALUES ('wait', 'j-builder', 'run-b', 'session-b', 'turn-1', 'tu', '{}', 'pending', 11)",
        ),
        (
            "an undelivered queued message",
            "INSERT INTO queued_messages(id, job_id, content, delivery, created_at)
               VALUES ('qm', 'j-builder', 'one more thing', 'queue', 11)",
        ),
        (
            "a started sub-task",
            "INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, parent_job_id, created_at, updated_at)
               VALUES ('explore', 'e', 'i', 'p', 'running', 'explore', 'explore', 'j-builder', 11, 11);
             INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
               VALUES ('session-explore', 'explore', 'claude', 'open', 1, 11, 11);
             INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, started_at, updated_at)
               VALUES ('explore-turn', 'session-explore', 'explore', 1, 'running', 'initial', 11, 11, 11)",
        ),
        (
            "an open check request of its own, whose outcome wakes it",
            "INSERT INTO check_requests(id, project_id, suite, subject_job_id, consumer, requester_ref, requester_job_id,
                                        priority, state, accepted_at_ms, state_since_ms, updated_ms, cadence)
               VALUES ('cr', 'p', 'rust-tests', 'j-builder', 'requested', 'cairn://p/prj/2/1/builder', 'j-builder',
                       'review_check', 'queued', 11, 11, 11, 'requested')",
        ),
    ];
    for (index, (case, sql)) in cases.into_iter().enumerate() {
        let orch = fixture(&format!("handoff-followup-suspended-{index}.db")).await;
        orch.db.local.execute_script(sql).await.unwrap();
        complete_turn_without_ending(&orch).await;
        assert_eq!(job_status(&orch).await, "blocked", "{case}");
        assert_eq!(
            settle_directly(&orch).await,
            MissingHandoff::NotOwed,
            "{case}"
        );
        assert!(steers(&orch).await.is_empty(), "{case}");
    }

    let orch = fixture("handoff-followup-yielded.db").await;
    orch.db
        .local
        .execute(
            "UPDATE turns SET state = 'yielded', yield_reason = 'dependency_wait', ended_at = 11
              WHERE id = 'turn-1'",
            (),
        )
        .await
        .unwrap();
    on_blocking(&orch, |orch| {
        cairn_core::execution::advancement::recompute_job(orch, BUILDER).unwrap();
    })
    .await;
    assert_eq!(settle_directly(&orch).await, MissingHandoff::NotOwed);
    assert!(steers(&orch).await.is_empty());
}
#[tokio::test(flavor = "multi_thread")]
async fn independent_queue_ask_does_not_suspend_the_job() {
    use cairn_core_base::jobs::queries::{node_status_indicators, NodeStatusScope};

    let orch = fixture("handoff-followup-independent-queue-ask.db").await;
    let db = &orch.db.local;
    complete_turn_without_ending(&orch).await;
    for independent in [false, true] {
        let input = serde_json::json!({
            "kind": "authority_request",
            "queue_move_ask": independent,
        })
        .to_string();
        db.write(move |conn| {
            let input = input.clone();
            let id = if independent { "queue-ask" } else { "turn-wait" };
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at)
                     VALUES (?2, 'run-b', 'j-builder', ?2, 'write', ?1, 'pending', 11)",
                    params![input, id],
                )
                .await?;
                let _ = cairn_db::stored_status::notifications::permission_filed(
                    conn, id, Some(BUILDER), 11,
                )
                .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let nodes = node_status_indicators(db, NodeStatusScope::Execution("e"))
            .await
            .unwrap();
        let builder = nodes.iter().find(|node| node.job_id() == BUILDER).unwrap();
        assert_eq!(
            matches!(
                builder.activity(),
                cairn_core_base::jobs::queries::NodeActivity::AwaitingInput
            ),
            !independent
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT open_permissions FROM jobs WHERE id=?1",
                params![BUILDER]
            )
            .await
            .unwrap(),
            Some(i64::from(!independent))
        );
        if independent {
            assert_eq!(settle_directly(&orch).await, MissingHandoff::Asked);
            assert_eq!(steers(&orch).await.len(), 1);
        } else {
            assert_eq!(settle_directly(&orch).await, MissingHandoff::NotOwed);
            assert!(steers(&orch).await.is_empty());
            db.write(|conn| {
                Box::pin(async move {
                    let _ = cairn_db::stored_status::notifications::permission_closed(
                        conn,
                        "turn-wait",
                        12,
                    )
                    .await?;
                    conn.execute("DELETE FROM permission_requests WHERE id='turn-wait'", ())
                        .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        }
    }
}

#[test]
fn job_wait_readers_share_the_permission_predicate() {
    for (source, reader, predicate) in [
        (
            include_str!("../../../src/execution/handoff_followup.rs"),
            "static AWAITED_ARMS",
            "cairn_db::pending_permission_sql!()",
        ),
        (
            include_str!("../../../src/execution/operator_compact.rs"),
            "self.permissions.extend(",
            "cairn_db::pending_permission_card_sql!()",
        ),
        (
            include_str!("../../../src/authorization/permission.rs"),
            "async fn has_pending_permission_request",
            "cairn_db::pending_permission_sql!()",
        ),
        (
            include_str!("../../../../cairn-core-base/src/jobs/queries.rs"),
            "macro_rules! job_pending_permission_sql",
            "cairn_db::pending_permission_sql!()",
        ),
        (
            include_str!("../../../../cairn-core-base/src/jobs/queries.rs"),
            "pub fn live_agent_census_sql",
            "cairn_db::pending_permission_sql!()",
        ),
        (
            include_str!("../../../../cairn-core-base/src/jobs/queries.rs"),
            "const THREAD_STATUS_ROWS_SQL",
            "job_pending_permission_sql!()",
        ),
        (
            include_str!("../../../../cairn-core-base/src/jobs/queries.rs"),
            "const ISSUE_STATUS_JOB_ROWS_SQL",
            "job_pending_permission_sql!()",
        ),
        (
            include_str!("../../../src/companion_projection.rs"),
            "fn nodes_sql",
            "{JOB_PENDING_PERMISSION_SQL}",
        ),
        (
            include_str!("../../domains/notifications/oracle.rs"),
            "FROM permission_requests pr",
            "cairn_db::pending_permission_card_sql!()",
        ),
    ] {
        let (_, body) = source
            .split_once(reader)
            .unwrap_or_else(|| panic!("Missing {reader}"));
        let segment = body.split("\n}").next().unwrap();
        assert!(segment.contains(predicate), "{reader} must use {predicate}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_armed_wake_still_outstanding_leaves_the_node_alone() {
    const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
    let cases: [(&str, &str); 5] = [
        (
            "the settle wake a not_placed wait left it, on a check request still queued",
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot)
               VALUES ('w', 'j-builder', 'condition', 'cairn://p/prj/check-requests/7', '[\"checks_settled\"]', 'active', 'system', 11, 11, 1);
             INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, requester_job_id, priority, state, accepted_at_ms, state_since_ms, updated_ms, number)
               VALUES ('req', 'p', 'rust-tests', 'requested', 'cairn://p/prj/2/1/builder', 'j-builder', 'normal', 'queued', 11000, 11000, 11000, 7);",
        ),
        (
            "the settle wake a not_placed wait left it, on its own wave still in flight",
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot)
               VALUES ('w', 'j-builder', 'condition', 'cairn://p/prj/2/1/builder/checks', '[\"checks_settled\"]', 'active', 'system', 11, 11, 1);
             INSERT INTO turn_end_check_attempts(id, job_id, state, created_at, updated_at)
               VALUES ('wave', 'j-builder', 'claimed', 11000, 11000);
             UPDATE jobs SET turn_end_check_attempt_id = 'wave' WHERE id = 'j-builder';",
        ),
        (
            "its checks wake, with its wave still in flight",
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot)
               VALUES ('w', 'j-builder', 'condition', 'cairn://p/prj/2/1/builder/checks', '[\"checks_settled\"]', 'active', 'agent', 11, 11, 1);
             INSERT INTO turn_end_check_attempts(id, job_id, state, created_at, updated_at)
               VALUES ('wave', 'j-builder', 'submitted', 11000, 11000);
             UPDATE jobs SET turn_end_check_attempt_id = 'wave' WHERE id = 'j-builder';",
        ),
        (
            "its terminal's exit, with the terminal still running",
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot)
               VALUES ('w', 'j-builder', 'process', 'cairn://p/prj/2/1/builder/terminal/dev', '[\"terminal_exit\"]', 'active', 'agent', 11, 11, 1);
             INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug)
               VALUES ('t', 'j-builder', 'pty', 'bun dev', 'running', 11, 'dev');",
        ),
        (
            "a rebuild containing a commit, not yet fired",
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot)
               VALUES ('w', 'j-builder', 'fact', '{\"contains\":\"COMMIT\",\"fact\":\"runner_booted\",\"project\":\"prj\"}', '[\"runner_booted\"]', 'active', 'agent', 11, 11, 1);",
        ),
    ];
    for (index, (case, sql)) in cases.into_iter().enumerate() {
        let orch = fixture(&format!("handoff-followup-armed-{index}.db")).await;
        orch.db
            .local
            .execute_script(sql.replace("COMMIT", COMMIT))
            .await
            .unwrap();
        complete_turn_without_ending(&orch).await;
        assert_eq!(job_status(&orch).await, "blocked", "{case}");
        assert_eq!(
            settle_directly(&orch).await,
            MissingHandoff::NotOwed,
            "{case}"
        );
        assert!(steers(&orch).await.is_empty(), "{case}");
    }
}
#[tokio::test(flavor = "multi_thread")]
async fn an_armed_wake_that_cannot_fire_does_not_exempt_the_node() {
    const SUB: &str = "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot) VALUES";
    let cases: [(&str, String); 7] = [
        (
            "the settle wake a not_placed wait left it, on a check request since recorded",
            format!(
                "{SUB} ('w', 'j-builder', 'condition', 'cairn://p/prj/check-requests/7', '[\"checks_settled\"]', 'active', 'system', 11, 11, 1);
                 INSERT INTO check_requests(id, project_id, suite, consumer, requester_ref, requester_job_id, priority, state, accepted_at_ms, state_since_ms, updated_ms, number)
                   VALUES ('req', 'p', 'rust-tests', 'requested', 'cairn://p/prj/2/1/builder', 'j-builder', 'normal', 'recorded', 11000, 11000, 11000, 7);"
            ),
        ),
        (
            "only the system's peer and user rows",
            format!(
                "{SUB} ('peer', 'j-builder', 'peer', NULL, NULL, 'active', 'system', 5, 5, 0),
                       ('user', 'j-builder', 'user', NULL, NULL, 'active', 'system', 5, 5, 0);"
            ),
        ),
        (
            "its checks wake, with every lane settled",
            format!(
                "{SUB} ('w', 'j-builder', 'condition', 'cairn://p/prj/2/1/builder/checks', '[\"checks_settled\"]', 'active', 'agent', 11, 11, 1);
                 INSERT INTO turn_end_check_attempts(id, job_id, state, created_at, updated_at)
                   VALUES ('wave', 'j-builder', 'completed', 11000, 11000);
                 UPDATE jobs SET turn_end_check_attempt_id = 'wave' WHERE id = 'j-builder';"
            ),
        ),
        (
            "its checks wake muted, with its wave still in flight",
            format!(
                "{SUB} ('w', 'j-builder', 'condition', 'cairn://p/prj/2/1/builder/checks', '[\"checks_settled\"]', 'muted', 'agent', 11, 11, 1);
                 INSERT INTO turn_end_check_attempts(id, job_id, state, created_at, updated_at)
                   VALUES ('wave', 'j-builder', 'submitted', 11000, 11000);
                 UPDATE jobs SET turn_end_check_attempt_id = 'wave' WHERE id = 'j-builder';"
            ),
        ),
        (
            "its terminal's exit, with the terminal already exited",
            format!(
                "{SUB} ('w', 'j-builder', 'process', 'cairn://p/prj/2/1/builder/terminal/dev', '[\"terminal_exit\"]', 'active', 'agent', 11, 11, 1);
                 INSERT INTO job_terminals(id, job_id, session_id, command, status, exit_code, created_at, exited_at, slug)
                   VALUES ('t', 'j-builder', 'pty', 'bun dev', 'exited', 0, 11, 12, 'dev');"
            ),
        ),
        (
            "its terminal's exit, on a terminal that does not exist",
            format!(
                "{SUB} ('w', 'j-builder', 'process', 'cairn://p/prj/2/1/builder/terminal/gone', '[\"terminal_exit\"]', 'active', 'agent', 11, 11, 1);"
            ),
        ),
        (
            "a rebuild containing its own issue, which merges only after its handoff",
            format!(
                "{SUB} ('w', 'j-builder', 'fact', '{{\"contains\":\"cairn://p/prj/2\",\"fact\":\"runner_booted\",\"project\":\"prj\"}}', '[\"runner_booted\"]', 'active', 'agent', 11, 11, 1);"
            ),
        ),
    ];
    for (index, (case, sql)) in cases.into_iter().enumerate() {
        let orch = fixture(&format!("handoff-followup-spent-{index}.db")).await;
        orch.db.local.execute_script(&sql).await.unwrap();
        complete_turn_without_ending(&orch).await;
        assert_eq!(job_status(&orch).await, "blocked", "{case}");
        assert_eq!(
            settle_directly(&orch).await,
            MissingHandoff::Asked,
            "{case}"
        );
        assert_eq!(steers(&orch).await.len(), 1, "{case}");
    }
}

const WATCHED: &str = "cairn://p/prj/3";
const LIVE: &str = "UPDATE issues SET status = 'active' WHERE id = 'watched'";

async fn watch(
    orch: &Orchestrator,
    reference: Option<&str>,
    fact_kinds: Option<&str>,
    after: &str,
) {
    let db = &orch.db.local;
    db.execute_script(
        "DELETE FROM wake_subscriptions WHERE id IN ('w', 'm');
         DELETE FROM executions WHERE id = 'watched-exec';
         DELETE FROM issues WHERE id = 'watched';
         INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at)
           VALUES ('watched', 'p', 3, 'Watched', 'active', 'active', 'none', 2, 2);
         INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('watched-exec', 'r', 'watched', 'p', 'running', 2, 1);
         UPDATE jobs SET handoff_followup_turn_id = NULL, handoff_followup_nudges = 0,
                         handoff_followup_episode = handoff_followup_episode + 1
          WHERE id = 'j-builder';",
    )
    .await
    .unwrap();
    db.execute(
        "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state,
                                        created_by, created_at, updated_at, one_shot)
           VALUES ('w', ?1, 'issue', ?2, ?3, 'active', 'agent', 11, 11, 0)",
        params![BUILDER, reference, fact_kinds],
    )
    .await
    .unwrap();
    db.execute_script(after).await.unwrap();
}

async fn unwritten_at(orch: &Orchestrator) -> Option<String> {
    text(
        orch,
        "SELECT CAST(handoff_unwritten_at AS TEXT) FROM jobs WHERE id = 'j-builder'",
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_issue_wake_that_can_fire_leaves_the_node_alone() {
    let cases: [(&str, Option<&str>, &str); 7] = [
        ("every fact", None, LIVE),
        ("its resolution", Some(r#"["resolved"]"#), LIVE),
        ("its review", Some(r#"["review"]"#), LIVE),
        (
            "one real fact among unknown ones",
            Some(r#"["issue_resolution","resolved"]"#),
            LIVE,
        ),
        (
            "an execution held behind a gate",
            None,
            "UPDATE executions SET status = 'held' WHERE id = 'watched-exec'",
        ),
        (
            "a pending held execution",
            None,
            "UPDATE executions SET status = 'held', lifecycle = 'pending' WHERE id = 'watched-exec'",
        ),
        (
            "resolution muted, with the other facts still waking",
            None,
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot)
               VALUES ('m', 'j-builder', 'issue', 'cairn://p/prj/3', '[\"resolved\"]', 'muted', 'agent', 12, 12, 0)",
        ),
    ];
    let orch = fixture("handoff-followup-issue-armed.db").await;
    complete_turn_without_ending(&orch).await;
    for (case, fact_kinds, after) in cases {
        watch(&orch, Some(WATCHED), fact_kinds, after).await;
        assert_eq!(
            settle_directly(&orch).await,
            MissingHandoff::NotOwed,
            "{case}"
        );
        assert!(steers(&orch).await.is_empty(), "{case}");
        assert_eq!(unwritten_at(&orch).await, None, "{case}");
    }
    orch.db
        .local
        .execute_script("UPDATE issues SET status = 'merged', merged_at = 12 WHERE id = 'watched'")
        .await
        .unwrap();
    assert_eq!(
        settle_directly(&orch).await,
        MissingHandoff::Asked,
        "the handoff is owed again once the watched issue resolves"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_issue_wake_that_cannot_fire_is_steered_then_marked() {
    let cases: [(&str, Option<&str>, Option<&str>, &str); 17] = [
        ("its own issue", Some("cairn://p/prj/2"), None, LIVE),
        (
            "a merged issue",
            Some(WATCHED),
            None,
            "UPDATE issues SET status = 'merged', merged_at = 9 WHERE id = 'watched'",
        ),
        (
            "a closed issue",
            Some(WATCHED),
            None,
            "UPDATE issues SET status = 'closed', closed_at = 9 WHERE id = 'watched'",
        ),
        (
            "a done issue",
            Some(WATCHED),
            None,
            "UPDATE issues SET status = 'done', done_at = 9 WHERE id = 'watched'",
        ),
        (
            "a backlog issue nothing has started",
            Some(WATCHED),
            None,
            "DELETE FROM executions WHERE id = 'watched-exec'",
        ),
        (
            "an issue whose only execution was superseded",
            Some(WATCHED),
            None,
            "UPDATE executions SET lifecycle = 'superseded' WHERE id = 'watched-exec'",
        ),
        (
            "an issue whose execution failed",
            Some(WATCHED),
            None,
            "UPDATE executions SET status = 'failed' WHERE id = 'watched-exec'",
        ),
        (
            "a muted row",
            Some(WATCHED),
            None,
            "UPDATE wake_subscriptions SET state = 'muted' WHERE id = 'w'",
        ),
        (
            "a system row",
            Some(WATCHED),
            None,
            "UPDATE wake_subscriptions SET created_by = 'system' WHERE id = 'w'",
        ),
        ("no reference", None, None, LIVE),
        (
            "a node of the issue",
            Some("cairn://p/prj/3/1/builder"),
            None,
            LIVE,
        ),
        ("a wildcard", Some("cairn://p/prj/*"), None, LIVE),
        (
            "a spelling dispatch never matches",
            Some("cairn://p/prj/3?status"),
            None,
            LIVE,
        ),
        (
            "an issue that does not exist",
            Some("cairn://p/prj/99"),
            None,
            LIVE,
        ),
        (
            "a fact kind nothing sends",
            Some(WATCHED),
            Some(r#"["issue_resolution"]"#),
            LIVE,
        ),
        (
            "a fact that only rides along",
            Some(WATCHED),
            Some(r#"["message"]"#),
            LIVE,
        ),
        (
            "resolution, overridden by a more specific muted row",
            Some(WATCHED),
            Some(r#"["pr","resolved"]"#),
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json, state, created_by, created_at, updated_at, one_shot)
               VALUES ('m', 'j-builder', 'issue', 'cairn://p/prj/3', '[\"resolved\"]', 'muted', 'agent', 12, 12, 0)",
        ),
    ];
    let orch = fixture("handoff-followup-issue-spent.db").await;
    complete_turn_without_ending(&orch).await;
    for (index, (case, reference, fact_kinds, after)) in cases.into_iter().enumerate() {
        watch(&orch, reference, fact_kinds, after).await;
        assert_eq!(
            settle_directly(&orch).await,
            MissingHandoff::Asked,
            "{case}"
        );
        assert_eq!(steers(&orch).await.len(), index + 1, "{case}");
    }
    steered_turn_ends(&orch, 2, false).await;
    let settled = settle_directly(&orch).await;
    assert!(
        matches!(settled, MissingHandoff::Unhanded(_)),
        "{settled:?}"
    );
    assert!(unwritten_at(&orch).await.is_some());
}

fn denied_with_pending_successor(owed_at: i64) -> String {
    let responded_at = owed_at - 2;
    let yielded_at = owed_at - 902;
    format!("UPDATE turns SET state = 'yielded', yield_reason = 'permission', ended_at = {yielded_at}
      WHERE id = 'turn-1';
     INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input,
                                     status, created_at, responded_at, turn_id)
       VALUES ('perm', 'run-b', 'j-builder', 'tu', 'run', '{{}}', 'denied', 90, {responded_at}, 'turn-1');
     INSERT INTO turns(id, session_id, job_id, sequence, predecessor_id, state, start_reason,
                       created_at, updated_at)
       VALUES ('turn-2', 'session-b', 'j-builder', 2, 'turn-1', 'pending', 'permission_response',
               {owed_at}, {owed_at});
     UPDATE jobs SET current_turn_id = 'turn-2' WHERE id = 'j-builder';")
}

const OWED_AT: i64 = 1002;
const CHECKPOINT: i64 = OWED_AT + cairn_core::execution::handoff_followup::STRANDED_YIELD_SECS;

async fn stranded_at(
    orch: &Orchestrator,
    claimed: &[&str],
    now: i64,
) -> Vec<cairn_core::execution::handoff_followup::StrandedYield> {
    let claimed = claimed.iter().map(|job| job.to_string()).collect();
    cairn_core::execution::handoff_followup::stranded_yielded_heads(&orch.db.local, &claimed, now)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_yielded_head_nothing_continues_reads_stranded_once() {
    use cairn_core::execution::handoff_followup::{
        record_stranded_yields, StrandedYield, STRANDED_YIELD_EVENT,
    };
    // WHY: Keep the synthetic timestamp inside journal retention while crossing the stranded threshold without waiting.
    let checkpoint = chrono::Utc::now().timestamp();
    let owed_at = checkpoint - cairn_core::execution::handoff_followup::STRANDED_YIELD_SECS;
    let orch = fixture("stranded-yield-specimen.db").await;
    orch.db
        .local
        .execute_script(denied_with_pending_successor(owed_at))
        .await
        .unwrap();
    assert!(stranded_at(&orch, &[], checkpoint - 1).await.is_empty());
    let stranded = stranded_at(&orch, &[], checkpoint).await;
    let specimen = StrandedYield {
        job_id: BUILDER.into(),
        predecessor_turn_id: "turn-1".into(),
        yield_reason: "permission".into(),
        run_id: Some("run-b".into()),
        run_status: Some("live".into()),
        run_exit_reason: None,
        successor_turn_id: Some("turn-2".into()),
        owed_since: owed_at,
        undelivered: false,
    };
    assert_eq!(stranded, vec![specimen.clone()]);
    assert_eq!(specimen.exit_class(), "run_live");

    let db = &orch.db.local;
    let first = record_stranded_yields(db, "inc", stranded.clone(), checkpoint)
        .await
        .unwrap();
    assert_eq!(first, vec![specimen]);
    let second = record_stranded_yields(db, "inc", stranded, checkpoint)
        .await
        .unwrap();
    assert!(
        second.is_empty(),
        "the recorder returned {second:?} on replay"
    );

    let events = db
        .query_all(
            "SELECT json_extract(detail_json, '$.successor_turn_id'),
                    json_extract(detail_json, '$.stranded_for_s')
               FROM runner_events
              WHERE kind = ?1
                AND json_extract(detail_json, '$.predecessor_turn_id') = ?2",
            params![STRANDED_YIELD_EVENT, "turn-1"],
            |row| {
                use cairn_core_base::storage::RowExt;
                Ok((row.opt_text(0)?, row.opt_i64(1)?))
            },
        )
        .await
        .unwrap();
    assert_eq!(events, vec![(Some("turn-2".into()), Some(600))]);

    let orch = fixture("stranded-yield-no-successor.db").await;
    orch.db
        .local
        .execute_script(
            "UPDATE turns SET state = 'yielded', yield_reason = 'permission', ended_at = 100
              WHERE id = 'turn-1';
             INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name,
                                             tool_input, status, created_at, responded_at, turn_id)
               VALUES ('perm', 'run-b', 'j-builder', 'tu', 'run', '{}', 'denied', 90, 1000, 'turn-1');",
        )
        .await
        .unwrap();
    let stranded = stranded_at(&orch, &[], 1600).await;
    assert_eq!(
        stranded
            .iter()
            .map(|s| (s.owed_since, s.successor_turn_id.clone()))
            .collect::<Vec<_>>(),
        vec![(1000, None)]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stranded_head_is_found_in_every_unsettled_status_by_seeking() {
    use cairn_core::execution::handoff_followup::{
        LIVE_CHILD_CANDIDATES_SQL, LIVE_WATCHED_ISSUE_SQL, STRANDED_CANDIDATES_SQL,
    };
    let orch = fixture("stranded-yield-statuses.db").await;
    let db = &orch.db.local;
    db.execute_script(denied_with_pending_successor(OWED_AT))
        .await
        .unwrap();
    for (status, found) in [
        ("pending", 1),
        ("running", 1),
        ("blocked", 1),
        ("idle", 1),
        ("service", 1),
        ("complete", 0),
        ("failed", 0),
        ("cancelled", 0),
    ] {
        db.execute(
            "UPDATE jobs SET status = ?1 WHERE id = 'j-builder'",
            (status,),
        )
        .await
        .unwrap();
        assert_eq!(
            stranded_at(&orch, &[], CHECKPOINT).await.len(),
            found,
            "{status}"
        );
    }

    let plan = cairn_db::storage::query_plan(db, &STRANDED_CANDIDATES_SQL, vec![]).await;
    assert!(
        plan.contains("SEARCH j USING INDEX idx_jobs_status_execution (status=?)"),
        "{plan}"
    );
    assert!(!plan.contains("SCAN"), "{plan}");
    let plan =
        cairn_db::storage::query_plan(db, LIVE_CHILD_CANDIDATES_SQL, vec![BUILDER.into()]).await;
    assert!(
        plan.contains("idx_issues_parent_id (parent_issue_id=?)"),
        "{plan}"
    );
    assert!(!plan.contains("SCAN"), "{plan}");
    let plan = cairn_db::storage::query_plan(
        db,
        LIVE_WATCHED_ISSUE_SQL,
        vec!["parent".into(), BUILDER.into()],
    )
    .await;
    assert!(!plan.contains("SCAN"), "{plan}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_yielded_head_with_an_owner_is_not_stranded() {
    let cases: [(&str, &str, &[&str]); 8] = [
        (
            "a wait still pending on it",
            "INSERT INTO agent_waits(id, job_id, run_id, session_id, predecessor_turn_id, tool_use_id,
                                     condition_json, state, created_at)
               VALUES ('wait', 'j-builder', 'run-b', 'session-b', 'turn-1', 'tu2', '{}', 'pending', 1)",
            &[],
        ),
        (
            "a fresh permission card still pending",
            "INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input,
                                             status, created_at, turn_id)
               VALUES ('perm2', 'run-b', 'j-builder', 'tu2', 'run', '{}', 'pending', 1001, 'turn-1')",
            &[],
        ),
        (
            "an intentional hold",
            "INSERT INTO provider_limit_holds(id, job_id, run_id, turn_id, backend, boundary_source,
                                              state, created_at, updated_at, kind)
               VALUES ('hold', 'j-builder', 'run-b', 'turn-1', 'claude', 'queue', 'active', 1, 1,
                       'yield')",
            &[],
        ),
        (
            "the operator's stop",
            "UPDATE runs SET status = 'exited', exit_reason = 'user_stop' WHERE id = 'run-b'",
            &[],
        ),
        (
            "a provider continuation that started",
            "UPDATE turns SET state = 'running', run_id = 'run-b', started_at = 1003
              WHERE id = 'turn-2'",
            &[],
        ),
        ("a launch in flight", "SELECT 1", &[BUILDER]),
        (
            "a terminal job",
            "UPDATE jobs SET status = 'cancelled' WHERE id = 'j-builder'",
            &[],
        ),
        (
            "a turn the watchdog cut",
            "UPDATE jobs SET current_turn_id = 'turn-1' WHERE id = 'j-builder';
             DELETE FROM turns WHERE id = 'turn-2';
             UPDATE turns SET state = 'interrupted', yield_reason = NULL,
                              end_reason = 'watchdog_recovery'
              WHERE id = 'turn-1';",
            &[],
        ),
    ];
    for (index, (case, sql, claimed)) in cases.into_iter().enumerate() {
        let orch = fixture(&format!("stranded-yield-owned-{index}.db")).await;
        orch.db
            .local
            .execute_script(denied_with_pending_successor(OWED_AT))
            .await
            .unwrap();
        assert_eq!(stranded_at(&orch, &[], CHECKPOINT).await.len(), 1, "{case}");
        orch.db.local.execute_script(sql).await.unwrap();
        assert!(
            stranded_at(&orch, claimed, CHECKPOINT).await.is_empty(),
            "{case}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_undelivered_owed_result_does_not_excuse_a_stranded_head() {
    let orch = fixture("stranded-yield-undelivered.db").await;
    orch.db
        .local
        .execute_script(denied_with_pending_successor(OWED_AT))
        .await
        .unwrap();
    let now = chrono::Utc::now().timestamp();
    orch.db
        .local
        .execute(
            "INSERT INTO suppressed_wakes(id, subscription_id, job_id, source_kind, source_ref,
                                          fact_kind, occurrences, content, created_at, updated_at)
             VALUES ('owed', NULL, ?1, ?2, 'batch', ?3, 1, 'denied', ?4, ?4)",
            params![
                BUILDER,
                cairn_core::internal::orchestrator::wakes::SOURCE_KIND_RUN_BATCH,
                cairn_core::internal::orchestrator::wakes::FACT_KIND_MESSAGE,
                now
            ],
        )
        .await
        .unwrap();
    let stranded = stranded_at(&orch, &[], now.max(CHECKPOINT)).await;
    assert_eq!(stranded.len(), 1);
    assert!(stranded[0].undelivered);
}

const NODE_URI: &str = "cairn://p/prj/2/1/builder";

async fn settle_at(orch: &Orchestrator, head: Option<&'static str>) -> MissingHandoff {
    settle_for(orch, BUILDER, head).await
}

async fn settle_for(
    orch: &Orchestrator,
    builder: &'static str,
    head: Option<&'static str>,
) -> MissingHandoff {
    on_blocking(orch, move |orch| {
        cairn_core::execution::handoff_followup::settle_missing_handoff_at_head(
            orch, builder, "run-b", head,
        )
        .unwrap()
    })
    .await
}

async fn first_turn_cut(orch: &Orchestrator) {
    orch.db
        .local
        .execute(
            "UPDATE turns SET state = 'interrupted', end_reason = 'watchdog_recovery', ended_at = 11
              WHERE id = 'turn-1'",
            (),
        )
        .await
        .unwrap();
    recompute(orch).await;
}

async fn say(orch: &Orchestrator, turn: &str, words: &str) {
    let data = serde_json::json!({"eventType": "assistant", "content": words}).to_string();
    orch.db
        .local
        .execute(
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                turn_id, created_at)
             SELECT 'said-' || ?1, 'run-b', 'session-b',
                    (SELECT COALESCE(MAX(sequence), 0) + 1 FROM events WHERE run_id = 'run-b'),
                    created_at + 1, 'assistant', ?2, ?1, created_at + 1
               FROM turns WHERE id = ?1",
            params![turn.to_string(), data],
        )
        .await
        .unwrap();
}

async fn todos_in(orch: &Orchestrator, statuses: &[&str]) {
    for (index, status) in statuses.iter().enumerate() {
        orch.db
            .local
            .execute(
                "INSERT INTO todos(id, job_id, todo_id, content, status, position, created_at,
                                   updated_at)
                 VALUES (?1, ?2, ?1, 'step', ?3, ?4, 1, 1)",
                params![
                    format!("todo-{index}"),
                    BUILDER,
                    status.to_string(),
                    index as i64
                ],
            )
            .await
            .unwrap();
    }
}

async fn unhanded_reason(orch: &Orchestrator, settled: MissingHandoff) -> UnwrittenReason {
    let MissingHandoff::Unhanded(node) = settled else {
        panic!("expected the node to be marked, got {settled:?}");
    };
    assert_eq!(
        text(
            orch,
            "SELECT handoff_unwritten_reason FROM jobs WHERE id = 'j-builder'"
        )
        .await
        .as_deref(),
        Some(node.reason.as_str())
    );
    node.reason
}

async fn parent_body(orch: &Orchestrator) -> String {
    cairn_core::internal::orchestrator::lifecycle::render_unhanded_push_body(
        orch,
        "parent-job",
        NODE_URI,
    )
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_quiet_turn_after_the_reminder_tells_the_parent_with_its_last_words() {
    let orch = fixture("handoff-followup-quiet.db").await;
    complete_turn_without_ending(&orch).await;
    assert_eq!(settle_at(&orch, Some("h1")).await, MissingHandoff::Asked);
    let sent = steers(&orch).await;
    assert_eq!(sent.len(), 1, "{sent:?}");
    for call in ["`cairn:~/questions`", "`waitFor`", "`cairn:~/wakes`"] {
        assert!(sent[0].contains(call), "{call}: {}", sent[0]);
    }

    let turn = steered_turn_ends(&orch, 2, false).await;
    say(
        &orch,
        &turn,
        "The work is done. Being marked idle here is expected.",
    )
    .await;
    todos_in(&orch, &["pending", "in_progress", "completed"]).await;
    let settled = settle_at(&orch, Some("h1")).await;
    assert_eq!(
        unhanded_reason(&orch, settled).await,
        UnwrittenReason::Quiet
    );
    assert_eq!(steers(&orch).await.len(), 1, "no second steer");
    let body = parent_body(&orch).await;
    assert!(
        body.starts_with(&format!(
            "Child `{NODE_URI}` is idle without handoff: a turn ended without writing \
             `create-pr`"
        )),
        "{body}"
    );
    assert!(
        body.contains("Its last words: \"The work is done. Being marked idle here is expected.\"."),
        "{body}"
    );
    assert!(body.contains(" 2 of its todos are open."), "{body}");
    assert_eq!(settle_at(&orch, Some("h1")).await, MissingHandoff::NotOwed);

    orch.db
        .local
        .execute(
            "INSERT INTO artifacts(id,job_id,artifact_type,output_name,data,version,created_at,updated_at)
             VALUES('pr','j-builder','create-pr','create-pr','{\"title\":\"t\",\"body\":\"b\"}',1,90,90)",
            (),
        )
        .await
        .unwrap();
    recompute(&orch).await;
    assert_eq!(
        parent_body(&orch).await,
        format!(
            "Child `{NODE_URI}` was reported idle without handoff. It is no longer in that \
             state: it has written its handoff, started another turn, is waiting on something \
             that will wake it, or its issue has resolved. Nothing is owed here unless you want \
             to check what it did."
        )
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn commits_re_arm_the_reminder_up_to_the_cap() {
    let orch = fixture("handoff-followup-progress.db").await;
    complete_turn_without_ending(&orch).await;
    assert_eq!(settle_at(&orch, Some("h1")).await, MissingHandoff::Asked);
    for (n, head) in [(2, "h2"), (3, "h3"), (4, "h4")] {
        steered_turn_ends(&orch, n, false).await;
        assert_eq!(
            settle_at(&orch, Some(head)).await,
            MissingHandoff::Continued
        );
        assert_eq!(
            settle_at(&orch, Some(head)).await,
            MissingHandoff::AwaitingReply,
            "a replay of turn {n}'s end"
        );
    }
    let sent = steers(&orch).await;
    assert_eq!(sent.len(), 4, "{sent:?}");
    for (index, steer) in sent[1..].iter().enumerate() {
        assert!(steer.starts_with(CONTINUE_PREFIX), "{steer}");
        assert!(
            steer.contains(&format!("follow-up {} of 3", index + 1)),
            "{steer}"
        );
    }
    assert!(parent_pushes(&orch).await.is_empty());

    steered_turn_ends(&orch, 5, false).await;
    let settled = settle_at(&orch, Some("h5")).await;
    assert_eq!(
        unhanded_reason(&orch, settled).await,
        UnwrittenReason::ProgressCap
    );
    assert_eq!(steers(&orch).await.len(), 4);
    let body = parent_body(&orch).await;
    assert!(
        body.contains(
            "Cairn followed up 3 more times, each because a turn made commits or was cut off"
        ),
        "{body}"
    );
    assert_eq!(settle_at(&orch, Some("h5")).await, MissingHandoff::NotOwed);
}

#[tokio::test(flavor = "multi_thread")]
async fn open_todos_widen_the_budget_for_commits_but_not_for_cuts() {
    let orch = fixture("handoff-followup-progress-todos.db").await;
    todos_in(&orch, &["in_progress"]).await;
    complete_turn_without_ending(&orch).await;
    assert_eq!(settle_at(&orch, Some("h1")).await, MissingHandoff::Asked);
    let heads = ["h2", "h3", "h4", "h5", "h6", "h7", "h8", "h9"];
    for (n, head) in (2..).zip(heads) {
        steered_turn_ends(&orch, n, false).await;
        assert_eq!(
            settle_at(&orch, Some(head)).await,
            MissingHandoff::Continued
        );
    }
    steered_turn_ends(&orch, 10, false).await;
    let settled = settle_at(&orch, Some("h10")).await;
    assert_eq!(
        unhanded_reason(&orch, settled).await,
        UnwrittenReason::ProgressCap
    );

    let orch = fixture("handoff-followup-cut-todos.db").await;
    todos_in(&orch, &["in_progress"]).await;
    first_turn_cut(&orch).await;
    assert_eq!(settle_at(&orch, Some("h1")).await, MissingHandoff::Asked);
    for n in 2..=4 {
        steered_turn_ends(&orch, n, true).await;
        assert_eq!(
            settle_at(&orch, Some("h1")).await,
            MissingHandoff::Continued
        );
    }
    steered_turn_ends(&orch, 5, true).await;
    let settled = settle_at(&orch, Some("h1")).await;
    assert_eq!(unhanded_reason(&orch, settled).await, UnwrittenReason::Cut);
}

const AFTER_REAL_TURNS: i64 = 200_000_000;

async fn resumed_turn_ends(orch: &Orchestrator) {
    orch.db
        .local
        .execute_script(format!(
            "UPDATE turns SET state = 'complete', ended_at = created_at
              WHERE job_id = '{BUILDER}' AND state IN ('pending', 'running');
             UPDATE queued_messages SET delivered_at = 1 WHERE job_id = '{BUILDER}';"
        ))
        .await
        .unwrap();
    steered_turn_ends(orch, AFTER_REAL_TURNS, false).await;
}

async fn marked(orch: &Orchestrator) -> bool {
    text(
        orch,
        "SELECT CAST(handoff_unwritten_at AS TEXT) FROM jobs WHERE id = 'j-builder'",
    )
    .await
    .is_some()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_parent_message_to_a_marked_child_earns_it_one_new_reminder() {
    for reason in [UnwrittenReason::Quiet, UnwrittenReason::ProgressCap] {
        let orch = fixture(&format!("handoff-followup-resumed-{}.db", reason.as_str())).await;
        orch.db.local.execute_script(SENDER_RUNS).await.unwrap();
        complete_turn_without_ending(&orch).await;
        assert_eq!(settle_at(&orch, Some("h1")).await, MissingHandoff::Asked);
        let (mut n, mut head) = (2, "h1");
        if reason == UnwrittenReason::ProgressCap {
            for next in ["h2", "h3", "h4"] {
                steered_turn_ends(&orch, n, false).await;
                assert_eq!(
                    settle_at(&orch, Some(next)).await,
                    MissingHandoff::Continued
                );
                n += 1;
            }
            head = "h5";
        }
        steered_turn_ends(&orch, n, false).await;
        let settled = settle_at(&orch, Some(head)).await;
        assert_eq!(unhanded_reason(&orch, settled).await, reason);
        let before = steers(&orch).await.len();

        message_builder(&orch, Some("run-parent"), None).await;
        assert!(!marked(&orch).await, "{reason:?}");
        resumed_turn_ends(&orch).await;
        assert_eq!(settle_at(&orch, Some(head)).await, MissingHandoff::Asked);
        assert_eq!(steers(&orch).await.len(), before + 1, "{reason:?}");

        let quiet = steered_turn_ends(&orch, AFTER_REAL_TURNS + 1, false).await;
        let MissingHandoff::Unhanded(node) = settle_at(&orch, Some(head)).await else {
            panic!("{reason:?}: a resumed child that stays quiet is marked again");
        };
        assert_eq!(node.reason, UnwrittenReason::Quiet);
        on_blocking(&orch, move |orch| {
            cairn_core::internal::orchestrator::lifecycle::child_unhanded::tell_parent_unhanded(
                orch, BUILDER, &node,
            );
        })
        .await;
        assert_eq!(
            text(
                &orch,
                "SELECT fingerprint FROM attention_pushes WHERE key LIKE 'child-unhanded:%'"
            )
            .await,
            Some(quiet)
        );
        assert_eq!(steers(&orch).await.len(), before + 1, "{reason:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn only_a_waking_message_from_the_parent_or_operator_restarts_the_follow_up() {
    use cairn_common::protocol::DispatchOrigin;
    use cairn_core::messages::queued::{
        enqueue_idempotent, enqueue_idempotent_attributed, DeliveryUrgency,
    };
    const MARK: &str = "UPDATE jobs SET handoff_unwritten_at = 100 WHERE id = 'j-builder'";
    let operator = cairn_common::identity::PrincipalRef::Machine {
        device_id: "desk".into(),
    };
    let orch = fixture("handoff-followup-who-resumes.db").await;
    orch.db.local.execute_script(SENDER_RUNS).await.unwrap();
    complete_turn_without_ending(&orch).await;
    orch.db.local.execute(MARK, ()).await.unwrap();
    let queue = |id: &'static str, urgency: DeliveryUrgency, verified: bool| {
        let operator = operator.clone();
        on_blocking(&orch, move |orch| {
            let db = &orch.db.local;
            if verified {
                enqueue_idempotent_attributed(db, BUILDER, "go", urgency, id, &operator, None)
            } else {
                enqueue_idempotent(db, BUILDER, "go", urgency, id)
            }
            .unwrap();
        })
    };

    message_builder(&orch, Some("run-sibling"), None).await;
    assert!(marked(&orch).await, "a sibling");
    message_builder(&orch, None, None).await;
    assert!(marked(&orch).await, "a sender with no verified origin");
    queue("unverified", DeliveryUrgency::Queue, false).await;
    assert!(marked(&orch).await, "unverified queued input");
    queue("passive", DeliveryUrgency::Passive, true).await;
    assert!(marked(&orch).await, "a passive operator message");

    queue("waking", DeliveryUrgency::Queue, true).await;
    assert!(!marked(&orch).await, "a waking operator message");
    orch.db.local.execute(MARK, ()).await.unwrap();
    queue("waking", DeliveryUrgency::Queue, true).await;
    assert!(marked(&orch).await, "the same message replayed");
    message_builder(&orch, None, Some(DispatchOrigin::DesktopOperator)).await;
    assert!(!marked(&orch).await, "the operator through write");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_operator_continue_without_text_restarts_the_follow_up() {
    let orch = fixture("handoff-followup-continue.db").await;
    complete_turn_without_ending(&orch).await;
    orch.db
        .local
        .execute(
            "UPDATE jobs SET handoff_unwritten_at = 100 WHERE id = 'j-builder'",
            (),
        )
        .await
        .unwrap();
    let marked_at_input = watch_mark_at_first_input(&orch);
    on_blocking(&orch, |orch| {
        let operator = cairn_common::identity::PrincipalRef::Machine {
            device_id: "desk".into(),
        };
        cairn_core::execution::jobs::continue_job_or_enqueue_as_operator(
            orch, BUILDER, None, None, None, &operator,
        )
        .unwrap();
    })
    .await;
    assert_eq!(
        *marked_at_input.lock().unwrap(),
        Some(false),
        "the mark is gone before the turn's input is sent"
    );
    assert!(!marked(&orch).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn cuts_then_a_commit_share_the_budget_without_calling_cuts_commits() {
    let orch = fixture("handoff-followup-mixed.db").await;
    complete_turn_without_ending(&orch).await;
    assert_eq!(settle_at(&orch, Some("h1")).await, MissingHandoff::Asked);
    for n in 2..=4 {
        steered_turn_ends(&orch, n, true).await;
        assert_eq!(
            settle_at(&orch, Some("h1")).await,
            MissingHandoff::Continued
        );
    }
    steered_turn_ends(&orch, 5, false).await;
    let settled = settle_at(&orch, Some("h2")).await;
    assert_eq!(
        unhanded_reason(&orch, settled).await,
        UnwrittenReason::ProgressCap
    );
    let body = parent_body(&orch).await;
    assert!(!body.contains("each of those turns made commits"), "{body}");
    assert!(
        body.contains("the turn it was marked on made commits again"),
        "{body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_delayed_notice_describes_the_marked_turn_not_a_newer_one() {
    for reason in [
        UnwrittenReason::Quiet,
        UnwrittenReason::ProgressCap,
        UnwrittenReason::Cut,
    ] {
        let orch = fixture(&format!("handoff-followup-delayed-{}.db", reason.as_str())).await;
        let cut = reason == UnwrittenReason::Cut;
        if cut {
            first_turn_cut(&orch).await;
        } else {
            complete_turn_without_ending(&orch).await;
        }
        assert_eq!(settle_at(&orch, Some("h1")).await, MissingHandoff::Asked);
        let mut n = 2;
        if reason != UnwrittenReason::Quiet {
            for head in ["h2", "h3", "h4"] {
                steered_turn_ends(&orch, n, cut).await;
                let head = if cut { "h1" } else { head };
                assert_eq!(
                    settle_at(&orch, Some(head)).await,
                    MissingHandoff::Continued
                );
                n += 1;
            }
        }
        let marked = steered_turn_ends(&orch, n, cut).await;
        say(&orch, &marked, "Stopping here as the plan says.").await;
        let head = if reason == UnwrittenReason::ProgressCap {
            "h5"
        } else {
            "h1"
        };
        let MissingHandoff::Unhanded(node) = settle_at(&orch, Some(head)).await else {
            panic!("{reason:?}: expected the mark");
        };
        assert_eq!(node.reason, reason);
        on_blocking(&orch, move |orch| {
            cairn_core::internal::orchestrator::lifecycle::child_unhanded::tell_parent_unhanded(
                orch, BUILDER, &node,
            );
        })
        .await;
        assert_eq!(parent_pushes(&orch).await.len(), 1, "{reason:?}");

        let newer = steered_turn_ends(&orch, n + 1, false).await;
        say(
            &orch,
            &newer,
            "Something the parent has not been told about.",
        )
        .await;
        assert_eq!(settle_at(&orch, Some(head)).await, MissingHandoff::NotOwed);
        let body = parent_body(&orch).await;
        assert!(
            !body.contains("has not been told about"),
            "{reason:?}: {body}"
        );
        assert!(!body.contains("nothing continued it"), "{reason:?}: {body}");
        assert!(!body.contains("its latest turn"), "{reason:?}: {body}");
        assert!(
            body.contains("it has ended another turn since")
                || body.contains("It has ended another turn since"),
            "{reason:?}: {body}"
        );
        match reason {
            UnwrittenReason::Quiet => assert!(
                body.contains("That turn's last words: \"Stopping here as the plan says.\"."),
                "{body}"
            ),
            UnwrittenReason::ProgressCap => assert!(
                body.contains("the turn it was marked on made commits again"),
                "{body}"
            ),
            UnwrittenReason::Cut => assert!(
                body.contains("the turn it was marked on ended when the watchdog cut it"),
                "{body}"
            ),
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cut_turns_are_re_steered_then_reported_as_cuts() {
    let orch = fixture("handoff-followup-cut.db").await;
    first_turn_cut(&orch).await;
    assert_eq!(job_status(&orch).await, "blocked");
    assert_eq!(settle_at(&orch, None).await, MissingHandoff::Asked);
    let sent = steers(&orch).await;
    assert!(
        sent[0].starts_with("Your last turn was cut off by the watchdog"),
        "{sent:?}"
    );
    assert!(sent[0].contains("`cairn:~/create-pr`"), "{}", sent[0]);
    for n in 2..=4 {
        steered_turn_ends(&orch, n, true).await;
        assert_eq!(settle_at(&orch, None).await, MissingHandoff::Continued);
        assert_eq!(settle_at(&orch, None).await, MissingHandoff::AwaitingReply);
    }
    assert_eq!(steers(&orch).await.len(), 4);
    steered_turn_ends(&orch, 5, true).await;
    let settled = settle_at(&orch, None).await;
    assert_eq!(unhanded_reason(&orch, settled).await, UnwrittenReason::Cut);
    let body = parent_body(&orch).await;
    assert!(
        body.starts_with(&format!(
            "Child `{NODE_URI}` has not handed off `create-pr`: the watchdog cut its last"
        )),
        "{body}"
    );
    assert!(body.contains("and nothing continued it."), "{body}");
    assert!(
        body.contains("Cairn will not continue it on its own"),
        "{body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_node_steered_before_steers_were_counted_is_still_judged() {
    const UNCOUNTED: &str = "UPDATE jobs SET handoff_followup_nudges = 0,
                                            handoff_followup_head = NULL
                              WHERE id = 'j-builder'";
    let orch = fixture("handoff-followup-uncounted-quiet.db").await;
    complete_turn_without_ending(&orch).await;
    assert_eq!(settle_at(&orch, None).await, MissingHandoff::Asked);
    orch.db.local.execute(UNCOUNTED, ()).await.unwrap();
    steered_turn_ends(&orch, 2, false).await;
    let settled = settle_at(&orch, Some("h2")).await;
    assert_eq!(
        unhanded_reason(&orch, settled).await,
        UnwrittenReason::Quiet,
        "no head was recorded, so nothing reads as progress"
    );

    let orch = fixture("handoff-followup-uncounted-cut.db").await;
    complete_turn_without_ending(&orch).await;
    assert_eq!(settle_at(&orch, None).await, MissingHandoff::Asked);
    orch.db.local.execute(UNCOUNTED, ()).await.unwrap();
    steered_turn_ends(&orch, 2, true).await;
    assert_eq!(settle_at(&orch, None).await, MissingHandoff::Continued);
    assert_eq!(
        text(
            &orch,
            "SELECT CAST(handoff_followup_nudges AS TEXT) FROM jobs WHERE id = 'j-builder'"
        )
        .await
        .as_deref(),
        Some("2")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreadable_head_counts_as_no_progress() {
    let orch = fixture("handoff-followup-unreadable-head.db").await;
    complete_turn_without_ending(&orch).await;
    assert_eq!(settle_at(&orch, Some("h1")).await, MissingHandoff::Asked);
    steered_turn_ends(&orch, 2, false).await;
    let settled = settle_at(&orch, None).await;
    assert_eq!(
        unhanded_reason(&orch, settled).await,
        UnwrittenReason::Quiet
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_settled_detached_batch_hands_the_node_back_to_the_follow_up() {
    const BATCH: &str =
        "INSERT INTO run_batch_detached (request_id, job_id, run_id, state, reason, created_ms)
                           VALUES ('batch', 'j-builder', 'run-b', 'running', 'detached', 11000)";
    let orch = fixture("handoff-followup-batch-settles.db").await;
    orch.db.local.execute(BATCH, ()).await.unwrap();
    complete_turn_without_ending(&orch).await;
    assert_eq!(settle_at(&orch, None).await, MissingHandoff::NotOwed);
    assert!(
        cairn_core::runs::batches::detached::settle_and_deliver(
            &orch,
            &orch.db.local,
            "batch",
            "success",
            "done"
        )
        .await
    );
    assert!(
        text(
            &orch,
            &format!(
                "SELECT id FROM suppressed_wakes WHERE job_id = '{BUILDER}' AND source_kind = '{}'",
                cairn_core::internal::orchestrator::wakes::SOURCE_KIND_RUN_BATCH
            )
        )
        .await
        .is_some(),
        "settling the batch queued the notice that resumes the node"
    );
    assert_eq!(settle_at(&orch, None).await, MissingHandoff::NotOwed);

    let orch = fixture("handoff-followup-batch-settled.db").await;
    orch.db.local.execute(BATCH, ()).await.unwrap();
    orch.db
        .local
        .execute_script(format!(
            "UPDATE run_batch_detached SET state = 'settled', settled_ms = 11500;
             INSERT INTO suppressed_wakes(id, subscription_id, job_id, source_kind, source_ref,
                                          fact_kind, occurrences, content, created_at, updated_at,
                                          delivered_at)
               VALUES ('owed', NULL, '{BUILDER}', '{}', 'batch', 'message', 1, 'done', 11, 11, 11);",
            cairn_core::internal::orchestrator::wakes::SOURCE_KIND_RUN_BATCH
        ))
        .await
        .unwrap();
    complete_turn_without_ending(&orch).await;
    assert_eq!(settle_at(&orch, None).await, MissingHandoff::Asked);
}

async fn unsubmitted_steers(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            format!(
                "SELECT m.content FROM messages m
                   JOIN message_recipients rr ON rr.message_id = m.id
                  WHERE rr.recipient_job_id = '{BUILDER}' AND m.channel_type = 'direct'
                    AND m.sender_name = 'system'
                    AND m.content LIKE 'This turn ended without submitting%'"
            ),
            (),
            |row| {
                use cairn_core_base::storage::RowExt;
                row.text(0)
            },
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gated_builder_owes_its_handoff_by_head_not_by_artifact() {
    let orch = fixture("handoff-followup-gated.db").await;
    orch.db
        .local
        .execute(
            "UPDATE jobs SET submission_gate = 1, branch = 'agent/i' WHERE id = 'j-builder'",
            (),
        )
        .await
        .unwrap();
    end_turn(&orch).await;
    assert_eq!(settle_at(&orch, None).await, MissingHandoff::NotOwed);
    assert!(
        steers(&orch).await.is_empty(),
        "a gated job is never steered for a missing artifact"
    );
    orch.db
        .local
        .execute(
            "INSERT INTO merge_requests (id,job_id,project_id,issue_id,source_branch,target_branch,
                                         title,status,github_pr_number,head_sha,opened_at,updated_at)
               VALUES ('mr','j-builder','p','i','agent/i','main','T','open',7,'h1h1h1h1h1h1h1',11,11)",
            (),
        )
        .await
        .unwrap();
    submit_head(&orch, "pr-1", 1, "h1h1h1h1h1h1h1").await;

    assert_eq!(
        settle_at(&orch, Some("h1h1h1h1h1h1h1")).await,
        MissingHandoff::NotOwed,
        "a builder resting at its submitted head is not idle without handoff"
    );
    assert!(unsubmitted_steers(&orch).await.is_empty());

    assert_eq!(
        settle_at(&orch, Some("h2h2h2h2h2h2h2")).await,
        MissingHandoff::Asked
    );
    let asked = unsubmitted_steers(&orch).await;
    assert_eq!(asked.len(), 1, "{asked:?}");
    assert!(
        asked[0].contains("`h2h2h2h2h2h2`") && asked[0].contains("`h1h1h1h1h1h1` (generation 1)"),
        "the steer names the unsubmitted head and the submitted one: {}",
        asked[0]
    );
    assert_eq!(
        settle_at(&orch, Some("h2h2h2h2h2h2h2")).await,
        MissingHandoff::AwaitingReply,
        "a replay of the same turn end asks nothing more"
    );
    assert_eq!(unsubmitted_steers(&orch).await.len(), 1);

    orch.db
        .local
        .execute("DELETE FROM queued_messages WHERE job_id = 'j-builder'", ())
        .await
        .unwrap();
    submit_head(&orch, "pr-2", 2, "h2h2h2h2h2h2h2").await;
    assert_eq!(
        settle_at(&orch, Some("h3h3h3h3h3h3h3")).await,
        MissingHandoff::Asked,
        "the next unsubmitted head is asked afresh"
    );
    assert_eq!(unsubmitted_steers(&orch).await.len(), 2);
}

const SUBMITTED: &str = "h1h1h1h1h1h1h1";
const CARRIED: &str = "h2h2h2h2h2h2h2";

async fn submitted_builder(db_name: &str, builder: &'static str) -> Orchestrator {
    let orch = fixture_for(db_name, builder).await;
    orch.turn_end_tails.set_inline(true);
    orch.db
        .local
        .execute(
            "UPDATE jobs SET submission_gate = 1, branch = 'agent/i' WHERE id = ?1",
            params![builder],
        )
        .await
        .unwrap();
    end_turn(&orch).await;
    orch.db
        .local
        .execute(
            "INSERT INTO merge_requests (id,job_id,project_id,issue_id,source_branch,target_branch,
                                         title,status,github_pr_number,head_sha,opened_at,updated_at)
               VALUES ('mr',?1,'p','i','agent/i','main','T','open',7,?2,11,11)",
            params![builder, SUBMITTED],
        )
        .await
        .unwrap();
    submit_head_for(&orch, builder, "pr-1", 1, SUBMITTED).await;
    orch
}

fn intent(state: &str) -> String {
    format!(
        "INSERT INTO merge_intents (merge_request_id, intent_id, head_sha, actor_kind, surface,
                                    notification_destination, method, state)
           VALUES ('mr', 'intent', '{SUBMITTED}', 'operator-ui', 'operator-ui', '', 'squash',
                   '{state}')"
    )
}

fn batch_member(status: &str) -> String {
    format!(
        "INSERT INTO batch_merge_members (id, project_id, merge_request_id, job_id, head_sha,
                                          merge_method, actor_kind, surface,
                                          notification_destination, enrolled_at, batch_issue_id,
                                          status, updated_at)
           VALUES ('member', 'p', 'mr', 'j-builder', '{SUBMITTED}', 'squash', 'operator-ui',
                   'operator-ui', '', 11, 'batch', '{status}', 11)"
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn a_head_moved_by_a_merge_under_way_is_not_an_unsubmitted_handoff() {
    const DISARM: &str =
        "UPDATE merge_intents SET state = 'settled', outcome = 'disarmed', settled_at = 12";
    const EJECT: &str = "UPDATE batch_merge_members
           SET status = 'ejected', ejected_reason = 'red', outcome = 'ejected'";
    let cases = [
        ("armed", intent("armed"), DISARM),
        ("landing", intent("landing"), DISARM),
        ("batched", batch_member("batched"), EJECT),
        ("sealed", batch_member("sealed"), EJECT),
        (
            "unsettled-publication",
            r#"INSERT INTO merge_attempt_events
                   (event_id, attempt_id, sequence, project_id, merge_request_id, job_id, state,
                    target_ref, source_ref, policy_json, detail, created_at)
                 VALUES ('e1', 'a', 1, 'p', 'mr', 'j-builder', 'executing', 't', 's', '{}',
                         '{"publication":{}}', 11)"#
                .to_string(),
            "INSERT INTO merge_attempt_events
                   (event_id, attempt_id, sequence, project_id, merge_request_id, job_id, state,
                    target_ref, source_ref, policy_json, created_at)
                 VALUES ('e2', 'a', 2, 'p', 'mr', 'j-builder', 'failed', 't', 's', '{}', 12)",
        ),
        (
            "merged-then-reopened",
            "UPDATE merge_requests SET status = 'merged', merged_at = 12,
                    issue_resolution_generation =
                        (SELECT resolution_generation FROM issues WHERE id = 'i')"
                .to_string(),
            "UPDATE issues SET resolution_generation = resolution_generation + 1 WHERE id = 'i'",
        ),
    ];
    for (case, hold, release) in cases {
        let orch = submitted_builder(&format!("handoff-merge-{case}.db"), BUILDER).await;
        orch.db.local.execute_script(hold).await.unwrap();
        assert_eq!(
            settle_at(&orch, Some(CARRIED)).await,
            MissingHandoff::NotOwed,
            "{case}"
        );
        assert!(unsubmitted_steers(&orch).await.is_empty(), "{case}");
        assert!(parent_pushes(&orch).await.is_empty(), "{case}");

        orch.db.local.execute_script(release).await.unwrap();
        assert_eq!(
            settle_at(&orch, Some(CARRIED)).await,
            MissingHandoff::Asked,
            "{case} released"
        );
        assert_eq!(unsubmitted_steers(&orch).await.len(), 1, "{case} released");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_direct_landing_holds_the_followup_until_its_last_mark_drops() {
    use cairn_core_base::merge_requests::landing_journal::LandingMark;
    const LANDING: &str = "j-direct-landing";
    let orch = submitted_builder("handoff-direct-landing.db", LANDING).await;
    let landing = LandingMark::enter(LANDING);
    let refused_second_call = LandingMark::enter(LANDING);
    drop(refused_second_call);
    assert_eq!(
        settle_for(&orch, LANDING, Some(CARRIED)).await,
        MissingHandoff::NotOwed
    );
    drop(landing);
    assert_eq!(
        settle_for(&orch, LANDING, Some(CARRIED)).await,
        MissingHandoff::Asked
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_member_under_conflict_repair_still_owes_its_repaired_head() {
    let orch = submitted_builder("handoff-batch-rebasing.db", BUILDER).await;
    orch.db
        .local
        .execute_script(batch_member("rebasing"))
        .await
        .unwrap();
    assert_eq!(settle_at(&orch, Some(CARRIED)).await, MissingHandoff::Asked);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_open_run_request_leaves_the_node_alone() {
    let orch = fixture("handoff-followup-run-request.db").await;
    orch.db
        .local
        .execute_script(OPEN_RUN_REQUEST)
        .await
        .unwrap();
    complete_turn_without_ending(&orch).await;
    assert_eq!(job_status(&orch).await, "blocked");
    assert_eq!(settle_directly(&orch).await, MissingHandoff::NotOwed);
    assert!(steers(&orch).await.is_empty());
}

async fn gate_builder(orch: &Orchestrator) {
    orch.db
        .local
        .execute(
            "UPDATE jobs SET submission_gate = 1, branch = 'agent/i' WHERE id = 'j-builder'",
            (),
        )
        .await
        .unwrap();
}

// WHY: Model an authored hold as an unsequenced pending attempt with an unmet after gate.
async fn add_child_issue(orch: &Orchestrator, spawner: &str, status: &str) {
    let execution = if status == "held" {
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,lifecycle,started_at,seq)
           VALUES('gc-exec','r','gc','p','held','pending',11,NULL);
         INSERT INTO execution_gates(id,execution_id,seq,predicate_json,created_at)
           VALUES('gc-gate','gc-exec',0,'{}',11);"
            .to_string()
    } else {
        format!(
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('gc-exec','r','gc','p','{status}',11,1);"
        )
    };
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at,
                                parent_issue_id,parent_job_id)
               VALUES('gc','p',3,'Grandchild','active','active','none',11,11,'i','{spawner}');
             {execution}"
        ))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_gated_coordinator_awaiting_a_live_child_owes_no_submission() {
    for (index, status) in ["running", "held"].into_iter().enumerate() {
        let orch = fixture(&format!("handoff-followup-live-child-{index}.db")).await;
        gate_builder(&orch).await;
        add_child_issue(&orch, BUILDER, status).await;
        end_turn(&orch).await;
        assert_eq!(
            settle_at(&orch, Some("h1h1h1h1h1h1h1")).await,
            MissingHandoff::NotOwed,
            "a {status} child routed to the coordinator"
        );
        assert!(unsubmitted_steers(&orch).await.is_empty(), "{status}");

        orch.db
            .local
            .execute(
                "UPDATE issues SET status = 'merged', merged_at = 12 WHERE id = 'gc'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            settle_at(&orch, Some("h1h1h1h1h1h1h1")).await,
            MissingHandoff::Asked,
            "a resolved {status} child no longer exempts the head"
        );
        let asked = unsubmitted_steers(&orch).await;
        assert_eq!(asked.len(), 1, "{asked:?}");
        assert!(asked[0].contains("`h1h1h1h1h1h1`"), "{}", asked[0]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_live_child_routed_elsewhere_exempts_nothing() {
    let orch = fixture("handoff-followup-child-elsewhere.db").await;
    gate_builder(&orch).await;
    orch.db
        .local
        .execute_script(
            "INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,status,uri_segment,
                              current_session_id,created_at,updated_at,started_at)
               VALUES('other-root','e','other','i','p','running','other','other-session',6,6,6);
             INSERT INTO sessions(id,job_id,status,sequence,created_at,updated_at)
               VALUES('other-session','other-root','open',1,6,6);",
        )
        .await
        .unwrap();
    add_child_issue(&orch, "other-root", "running").await;
    end_turn(&orch).await;
    assert_eq!(
        settle_at(&orch, Some("h1h1h1h1h1h1h1")).await,
        MissingHandoff::Asked
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ungated_coordinator_awaiting_a_live_child_is_untouched() {
    let orch = fixture("handoff-followup-live-child-ungated.db").await;
    add_child_issue(&orch, BUILDER, "running").await;
    complete_turn_without_ending(&orch).await;
    assert_eq!(job_status(&orch).await, "blocked");
    assert_eq!(settle_directly(&orch).await, MissingHandoff::NotOwed);
    assert!(steers(&orch).await.is_empty());
}
