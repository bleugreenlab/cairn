#![cfg_attr(not(test), allow(unused_imports, dead_code))]
use super::transition_to_warm_state;
use super::warm_completion_tests::test_orchestrator;
use crate::agent_process::process::RunHandle;
use crate::execution::handoff_followup::{settle_missing_handoff, MissingHandoff, UnwrittenReason};
use crate::orchestrator::Orchestrator;
use cairn_db::turso::params;
use std::sync::{Arc, Mutex};
pub const STEER_PREFIX: &str = "This turn ended without writing";
/// The steer for a turn that committed since the last one.
pub const CONTINUE_PREFIX: &str = "You have committed since the last reminder";
/// The steer for a turn cut off mid-work.
pub const CUT_PREFIX: &str = "Your last turn was";
pub const BUILDER: &str = "j-builder";
pub fn snapshot_json() -> String {
    serde_json::json!({
        "recipe": {
            "id": "r", "name": "R", "description": null, "trigger": "manual",
            "nodes": [
                {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}},
                {"id": "create-pr", "nodeType": "artifact", "name": "Create PR", "position": {"x": 1.0, "y": 0.0},
                 "artifactConfig": {"name": "create-pr", "schema": {
                     "type": "object",
                     "properties": {"title": {"type": "string"}, "body": {"type": "string"}},
                     "required": ["title", "body"]
                 }}}
            ],
            "edges": [
                {"id": "ctx", "edgeType": "context", "sourceNodeId": "builder", "sourceHandle": "context-out",
                 "targetNodeId": "create-pr", "targetHandle": "in"}
            ]
        },
        "agents": {
            "Builder": {
                "id": "Builder", "name": "Builder", "description": "",
                "prompt": "Build the assigned change.", "tools": [],
                "disallowedTools": null, "skills": null
            }
        },
        "skills": {},
        "triggerContext": {"issueId": "i", "projectId": "p", "triggerType": "manual"},
        "delegatedPackets": [],
        "createdAt": 1
    })
    .to_string()
}
/// The builder mid-way through its first work turn, `turn-1` on `run-b`.
pub async fn fixture(db_name: &str) -> Orchestrator {
    let db = cairn_core_base::storage::migrated_test_db(db_name).await;
    db.execute_script(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','w','P','prj','/tmp/p',1,1);
         INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
           VALUES('parent','p',1,'Parent','active','active','none',1,1);
         INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at,parent_issue_id)
           VALUES('i','p',2,'Child','active','active','none',2,2,'parent');

         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
           VALUES('parent-exec','r','parent','p','running',1,1);
         INSERT INTO jobs(id,project_id,issue_id,execution_id,status,uri_segment,
                          current_session_id,created_at,updated_at,started_at)
           VALUES('parent-job','p','parent','parent-exec','running','coordinator',
                  'parent-session',3,3,3);
         INSERT INTO sessions(id,job_id,status,sequence,created_at,updated_at)
           VALUES('parent-session','parent-job','open',1,3,3);",
    )
    .await
    .unwrap();
    let snapshot = snapshot_json();
    db.execute(
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot)
         VALUES('e','r','i','p','running',4,1,?1)",
        params![snapshot],
    )
    .await
    .unwrap();
    db.execute_script(
        "INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,status,uri_segment,
                          node_name,agent_config_id,model,created_at,updated_at)
           VALUES('j-builder','e','builder','i','p','running','builder','Builder','Builder','opus',5,5);
         INSERT INTO jobs(id,execution_id,issue_id,project_id,status,uri_segment,node_name,
                          parent_job_id,created_at,updated_at)
           VALUES('review-job','e','i','p','pending','review','review','j-builder',5,5);
         INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
           VALUES('session-b','j-builder','claude','backend-b','open',1,5,5);
         INSERT INTO runs(id,job_id,issue_id,project_id,session_id,status,start_mode,created_at,updated_at)
           VALUES('run-b','j-builder','i','p','session-b','live','fresh',10,10);
         INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
           VALUES('turn-1','session-b','run-b','j-builder',1,'running','initial',10,10,10);
         UPDATE jobs SET started_at=10, current_turn_id='turn-1', current_session_id='session-b'
          WHERE id='j-builder';",
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db);
    std::fs::write(
        orch.config_dir.join("agents").join("builder.md"),
        "---\nname: Builder\ndescription: Builds\n---\n\nBuild the assigned change.\n",
    )
    .unwrap();
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
        ))),
        Some("session-b".into()),
        Some(BUILDER.to_string()),
    );
    handle.model = Some("opus".to_string());
    handle.backend = Some("claude".to_string());
    handle.begin_turn("turn-1");
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-b".to_string(), handle);
    orch.process_state
        .set_current_turn_id("run-b", Some("turn-1"));
    orch
}
pub async fn text(orch: &Orchestrator, sql: &str) -> Option<String> {
    orch.db
        .local
        .query_opt_text(sql.to_string(), ())
        .await
        .unwrap()
}
pub async fn on_blocking<T: Send + 'static>(
    orch: &Orchestrator,
    work: impl FnOnce(&Orchestrator) -> T + Send + 'static,
) -> T {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || work(&orch))
        .await
        .unwrap()
}
/// End the builder's turn cleanly, with no artifact, through the warm turn end.
pub async fn end_turn(orch: &Orchestrator) {
    on_blocking(orch, |orch| {
        assert!(transition_to_warm_state(orch, "run-b", None));
        orch.turn_end_tails.wait_idle();
    })
    .await;
}
pub async fn settle_directly(orch: &Orchestrator) -> MissingHandoff {
    on_blocking(orch, |orch| {
        settle_missing_handoff(orch, BUILDER, "run-b").unwrap()
    })
    .await
}
/// Every handoff steer addressed to the builder, by content, oldest first.
pub async fn steers(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            format!(
                "SELECT m.content FROM messages m
                   JOIN message_recipients rr ON rr.message_id = m.id
                  WHERE rr.recipient_job_id = '{BUILDER}' AND m.channel_type = 'direct'
                    AND m.sender_name = 'system'
                    AND (m.content LIKE '{STEER_PREFIX}%' OR m.content LIKE '{CONTINUE_PREFIX}%'
                         OR m.content LIKE '{CUT_PREFIX}%')
                  ORDER BY m.created_at, m.rowid"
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
pub async fn job_status(orch: &Orchestrator) -> String {
    text(orch, "SELECT status FROM jobs WHERE id = 'j-builder'")
        .await
        .unwrap()
}
pub async fn parent_pushes(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT recipient || ' ' || key FROM attention_pushes
              WHERE key LIKE 'child-unhanded:%' ORDER BY created_at",
            (),
            |row| {
                use cairn_core_base::storage::RowExt;
                row.text(0)
            },
        )
        .await
        .unwrap()
}
/// The builder's own `/checks`, as an agent subscribes to it.
pub const OWN_CHECKS: &str = "cairn://p/prj/2/1/builder/checks";
/// Arm the builder's settled-checks wake on its own node, in `state`, as the
/// agent arms it through `cairn:~/wakes`.
pub async fn arm_checks_wake(orch: &Orchestrator, state: &str) {
    orch.db
        .local
        .execute(
            "INSERT INTO wake_subscriptions(id, job_id, source_kind, source_ref, fact_kinds_json,
                                            state, created_by, created_at, updated_at, one_shot)
             VALUES ('armed-checks', ?1, 'condition', ?2, '[\"checks_settled\"]', ?3, 'agent',
                     11, 11, 1)",
            params![BUILDER, OWN_CHECKS, state],
        )
        .await
        .unwrap();
}
/// Point the builder at a turn-end wave in `state`.
pub async fn set_wave(orch: &Orchestrator, state: &str) {
    orch.db
        .local
        .execute(
            "INSERT INTO turn_end_check_attempts(id, job_id, state, created_at, updated_at)
             VALUES ('wave', ?1, ?2, 11000, 11000)",
            params![BUILDER, state],
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE jobs SET turn_end_check_attempt_id = 'wave' WHERE id = ?1",
            params![BUILDER],
        )
        .await
        .unwrap();
}
/// The builder's own lanes settle: the wake its armed subscription waits for.
pub async fn route_own_checks_settled(
    orch: &Orchestrator,
) -> crate::orchestrator::wakes::WakeRouteAction {
    use crate::execution::checks_settlement::{classify, ChecksSnapshot};
    let snapshot = ChecksSnapshot {
        settlement: classify(&[], crate::messages::delivery::HeadTurn::Idle, false),
        statuses: Vec::new(),
        terminal_reason: None,
        wave_state: None,
        retired: None,
        platform_gaps: Vec::new(),
    };
    crate::orchestrator::wakes::route_checks_settled(orch, "builder", OWN_CHECKS, &snapshot)
        .await
        .unwrap()
}
/// Replaying the turn end that sent the steer, before the node has taken
/// another turn, neither steers again nor surfaces the node.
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
/// Record turn 1 as completed and recompute the job, without the turn-end
/// hook, so a test can call the hook itself.
pub async fn complete_turn_without_ending(orch: &Orchestrator) {
    orch.db
        .local
        .execute(
            "UPDATE turns SET state = 'complete', ended_at = 11 WHERE id = 'turn-1'",
            (),
        )
        .await
        .unwrap();
    on_blocking(orch, |orch| {
        crate::execution::advancement::recompute_job(orch, BUILDER).unwrap();
    })
    .await;
}
/// A node that wrote its artifact handed off; nothing is owed.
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
/// A node waiting on something of its own is suspended, not stalled: each of
/// these wakes it by itself, so it is never steered. The never-started review
/// task present in every case does not count, which the first test proves by
/// being steered with it in place.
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

    // A turn that yielded on a wait or a held batch has not ended its work.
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
        crate::execution::advancement::recompute_job(orch, BUILDER).unwrap();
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
            include_str!("../../execution/handoff_followup.rs"),
            "static AWAITED_ARMS",
            "cairn_db::pending_permission_sql!()",
        ),
        (
            include_str!("../../execution/operator_compact.rs"),
            "self.permissions.extend(",
            "cairn_db::pending_permission_card_sql!()",
        ),
        (
            include_str!("../../authorization/permission.rs"),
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
            include_str!("../../../../cairn-mcp/src/channels/state_card.rs"),
            "pub async fn derive_agent_state",
            "{JOB_PENDING_PERMISSION_SQL}",
        ),
        (
            include_str!("../../companion_projection.rs"),
            "fn nodes_sql",
            "{JOB_PENDING_PERMISSION_SQL}",
        ),
        // The router lists cards, not suspended jobs.
        (
            include_str!("../../../../cairn-mcp/src/channels/router.rs"),
            "const PERMISSION_GATES_SQL",
            "cairn_db::pending_permission_card_sql!()",
        ),
        (
            include_str!("../../notifications/oracle.rs"),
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

/// A wake the agent armed itself, whose trigger is still to come, will resume
/// the node: its turn end owes nothing yet (the cairn/8274 shape, a builder
/// that subscribed to its own checks while its review wave ran).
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
/// A subscription that is merely present must not turn the follow-up off:
/// the system rows every node holds, a muted row, and a row whose trigger is
/// spent or can never come each leave the node owing its handoff.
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

/// The cairn/9072 rows: the builder's batch yielded on its own permission,
/// the permission was denied two seconds before its `permission_response`
/// successor was minted, and the successor never started while the run stayed live.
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
const CHECKPOINT: i64 = OWED_AT + crate::execution::handoff_followup::STRANDED_YIELD_SECS;

async fn stranded_at(
    orch: &Orchestrator,
    claimed: &[&str],
    now: i64,
) -> Vec<crate::execution::handoff_followup::StrandedYield> {
    let claimed = claimed.iter().map(|job| job.to_string()).collect();
    crate::execution::handoff_followup::stranded_yielded_heads(&orch.db.local, &claimed, now)
        .await
        .unwrap()
}

/// The specimen reads stranded at the ten-minute checkpoint and not a second
/// before, naming its predecessor, its never-started successor and its live
/// run; a yield with no successor minted at all reads the same way. Recording
/// it twice stores one event.
#[tokio::test(flavor = "multi_thread")]
async fn a_yielded_head_nothing_continues_reads_stranded_once() {
    use crate::execution::handoff_followup::{
        record_stranded_yields, StrandedYield, STRANDED_YIELD_EVENT,
    };
    // The fixture starts the journal's age retention. Keep this event inside
    // its retention window while testing the exact threshold without waiting.
    let checkpoint = chrono::Utc::now().timestamp();
    let owed_at = checkpoint - crate::execution::handoff_followup::STRANDED_YIELD_SECS;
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

/// A yielded head with an owner is not stranded: a live wait or permission,
/// an intentional hold, an operator stop, a started or launching continuation,
/// a terminal job. Nor is a turn the watchdog cut (cairn/9108), which did not
/// yield. Each case starts from the specimen, which reads stranded on its own.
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

/// An owed result still undelivered past the checkpoint is the symptom, not an
/// owner: the head still reads stranded, flagged as owing a delivery.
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
                crate::orchestrator::wakes::SOURCE_KIND_RUN_BATCH,
                crate::orchestrator::wakes::FACT_KIND_MESSAGE,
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

/// Settle the builder's turn end as if its branch head read `head`.
async fn settle_at(orch: &Orchestrator, head: Option<&'static str>) -> MissingHandoff {
    on_blocking(orch, move |orch| {
        crate::execution::handoff_followup::settle_missing_handoff_at_head(
            orch, BUILDER, "run-b", head,
        )
        .unwrap()
    })
    .await
}

pub async fn recompute(orch: &Orchestrator) {
    on_blocking(orch, |orch| {
        crate::execution::advancement::recompute_job(orch, BUILDER).unwrap();
    })
    .await;
}

/// The builder's first turn is cut by the watchdog, and its end recomputed.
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

/// Turn `turn-{n}` carries the pending steer and ends, cut by the watchdog
/// when `cut`, without the artifact. Returns its id.
pub async fn steered_turn_ends(orch: &Orchestrator, n: i64, cut: bool) -> String {
    let turn = format!("turn-{n}");
    let at = 10 * n;
    let (state, reason) = if cut {
        ("interrupted", "'watchdog_recovery'")
    } else {
        ("complete", "NULL")
    };
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason,
                               end_reason, created_at, started_at, ended_at, updated_at)
               VALUES ('{turn}', 'session-b', 'run-b', '{BUILDER}', {n}, '{state}', 'resume',
                       {reason}, {at}, {at}, {end}, {end});
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                turn_id, created_at)
               VALUES ('carried-{turn}', 'run-b', 'session-b', {seq}, {at}, 'user', '{{}}',
                       '{turn}', {at});
             UPDATE attention_pushes SET delivered_event_id = 'carried-{turn}'
              WHERE recipient = '{BUILDER}' AND delivered_event_id IS NULL;
             UPDATE jobs SET current_turn_id = '{turn}' WHERE id = '{BUILDER}';",
            end = at + 5,
            seq = n * 100,
        ))
        .await
        .unwrap();
    recompute(orch).await;
    turn
}

/// The builder says `words` on `turn`.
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
    super::render_unhanded_push_body(orch, "parent-job", NODE_URI)
        .await
        .unwrap()
}

/// A quiet first miss gets the reminder that says how to end a turn early
/// without being reported. A quiet turn after it marks the node `quiet`, and
/// the parent's notice quotes what the node last said and counts its open
/// todos. Once the node hands off, the notice says it is no longer idle.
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
             state: it has written its handoff, started another turn, or its issue has \
             resolved. Nothing is owed here unless you want to check what it did."
        )
    );
}

/// Each turn that moves the branch head is steered again, numbered, with no
/// parent told and each replay sending nothing; the turn after the cap tells
/// the parent it is committing without finishing.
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

/// Cuts and commits share one budget: three cut follow-ups with the head
/// unmoved, then a turn that moves it, is `progress_cap`, and the notice does
/// not claim the cut turns made commits.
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

/// A notice delivered after the child has ended another turn (with no
/// commits) quotes and diagnoses the turn the mark is about, in the past,
/// keeps that turn's recorded cut cause, says the child has turned since, and
/// never says nothing continued it.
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
            super::child_unhanded::tell_parent_unhanded(orch, BUILDER, &node);
        })
        .await;
        assert_eq!(parent_pushes(&orch).await.len(), 1, "{reason:?}");

        // Messaged, the child ends another turn, uncut and with no commits.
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

/// A cut first turn gets the cut's words, not the reminder; a cut turn after
/// it is steered again rather than reported; cuts past the cap tell the
/// parent in the words every cut surface uses.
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

/// A node steered before steers were counted (no count, no head, the steer
/// under its unnumbered key) still reads its steer as seen: a quiet turn marks
/// it, and a cut turn is steered again as the second steer.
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

/// A head that cannot be read is no progress, so the node is marked `quiet`
/// rather than steered again.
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

/// A detached batch's settlement queues the owed notice that resumes the node,
/// so the node stays left alone; once the batch has settled and its notice is
/// delivered, a quiet turn end is judged as any other.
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
        crate::runs::batches::detached::settle_and_deliver(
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
                crate::orchestrator::wakes::SOURCE_KIND_RUN_BATCH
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
            crate::orchestrator::wakes::SOURCE_KIND_RUN_BATCH
        ))
        .await
        .unwrap();
    complete_turn_without_ending(&orch).await;
    assert_eq!(settle_at(&orch, None).await, MissingHandoff::Asked);
}

/// Every gated steer addressed to the builder that names an unsubmitted head.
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

/// Record the builder's `create-pr` written at `head` as its submission.
pub async fn submit_head(orch: &Orchestrator, artifact: &str, version: i64, head: &'static str) {
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name,
                                    created_at, updated_at, written_at_commit)
               VALUES ('{artifact}','j-builder','create-pr',1,'{{\"title\":\"T\",\"body\":\"B\"}}',
                       {version},'create-pr',11,11,'{head}');"
        ))
        .await
        .unwrap();
    let submitted = orch
        .db
        .local
        .write(move |conn| {
            Box::pin(async move {
                crate::merge_requests::submission::submit_published_head_conn(
                    conn,
                    BUILDER,
                    head,
                    &Default::default(),
                    12,
                )
                .await
            })
        })
        .await
        .unwrap();
    assert!(submitted.recorded().is_some(), "{submitted:?}");
}

/// A published delivery builder resting at its submitted head owes no
/// handoff; once it commits past the submission, its clean turn end owes a
/// steer naming the unsubmitted head, a replay of that turn end asks nothing
/// more, and a new submission ends the episode so the next unsubmitted head is
/// asked afresh.
#[tokio::test(flavor = "multi_thread")]
async fn a_gated_builder_owes_its_handoff_by_head_not_by_artifact() {
    let orch = fixture("handoff-followup-gated.db").await;
    // Gated from the start, as a delivery job is from materialization: its
    // turn end owes nothing it cannot judge by head.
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

/// A run request the node filed and that is still open will wake it when it
/// settles: its turn end owes nothing yet.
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

/// A run request filed from the builder's run, still open.
pub const OPEN_RUN_REQUEST: &str =
    "INSERT INTO request_cohorts(id, workspace_id, kind, state, created_at, updated_at)
       VALUES ('cohort', 'w', 'rebuild', 'open', 11, 11);
     INSERT INTO requests(id, workspace_id, kind, target_identity, cohort_id, state, created_at,
                          updated_at)
       VALUES ('rq', 'w', 'rebuild', 'target', 'cohort', 'open', 11, 11);
     INSERT INTO request_requesters(id, request_id, origin_uri, run_id, principal_json,
                                    wake_destination, rationale, requirements_json,
                                    normalized_target_json, filing_key, active, created_at)
       VALUES ('rr', 'rq', 'cairn://p/prj/2/1/builder', 'run-b', '{}',
               'cairn://p/prj/2/1/builder', 'rebuild please', '{}', '{}', 'key', 1, 11);";

/// Gate the builder as a delivery job is from materialization.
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

/// File a child issue `gc` under the builder's issue, spawned by `spawner`,
/// with one execution in `status`. `held` is filed the way an authored hold is
/// filed as a new attempt: `pending`, unsequenced, with an unmet `after` gate.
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

/// A coordinator ends many clean turns while its children build. A live child
/// whose attention routes to it, running or held behind an `after` gate, is
/// what resumes it, so its unsubmitted head owes nothing; once the child
/// resolves, the same head is owed.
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

/// A live child of the same issue whose attention routes to another node
/// awaits nothing of this one.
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

/// An ungated coordinator is not steered for its missing artifact while a
/// child it spawned is still being worked.
#[tokio::test(flavor = "multi_thread")]
async fn an_ungated_coordinator_awaiting_a_live_child_is_untouched() {
    let orch = fixture("handoff-followup-live-child-ungated.db").await;
    add_child_issue(&orch, BUILDER, "running").await;
    complete_turn_without_ending(&orch).await;
    assert_eq!(job_status(&orch).await, "blocked");
    assert_eq!(settle_directly(&orch).await, MissingHandoff::NotOwed);
    assert!(steers(&orch).await.is_empty());
}
