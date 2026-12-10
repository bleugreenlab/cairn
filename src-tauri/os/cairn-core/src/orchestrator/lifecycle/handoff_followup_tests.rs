#![cfg_attr(not(test), allow(unused_imports, dead_code))]
use super::transition_to_warm_state;
use super::warm_completion_tests::test_orchestrator;
use crate::agent_process::process::RunHandle;
use crate::execution::handoff_followup::{settle_missing_handoff, MissingHandoff};
use crate::orchestrator::Orchestrator;
use cairn_db::turso::params;
use std::sync::{Arc, Mutex};
pub const STEER_PREFIX: &str = "This turn ended without writing";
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
    let db = crate::storage::migrated_test_db(db_name).await;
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
    })
    .await;
}
pub async fn settle_directly(orch: &Orchestrator) -> MissingHandoff {
    on_blocking(orch, |orch| {
        settle_missing_handoff(orch, BUILDER, "run-b").unwrap()
    })
    .await
}
/// Every system steer addressed to the builder, by content.
pub async fn steers(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            format!(
                "SELECT m.content FROM messages m
                   JOIN message_recipients rr ON rr.message_id = m.id
                  WHERE rr.recipient_job_id = '{BUILDER}' AND m.channel_type = 'direct'
                    AND m.sender_name = 'system' AND m.content LIKE '{STEER_PREFIX}%'"
            ),
            (),
            |row| {
                use crate::storage::RowExt;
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
                use crate::storage::RowExt;
                row.text(0)
            },
        )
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
async fn complete_turn_without_ending(orch: &Orchestrator) {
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
    let cases: [(&str, &str); 5] = [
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
