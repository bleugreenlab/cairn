#![cfg_attr(not(test), allow(unused_imports, dead_code))]
use super::transition_to_warm_state;
use super::warm_completion_tests::test_orchestrator;
use crate::agent_process::process::RunHandle;
use crate::execution::handoff_followup::{settle_missing_handoff, MissingHandoff};
use crate::orchestrator::Orchestrator;
use cairn_db::turso::params;
use std::sync::{Arc, Mutex};
pub const STEER_PREFIX: &str = "This turn ended without writing";
pub const CONTINUE_PREFIX: &str = "You have committed since the last reminder";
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
pub async fn fixture(db_name: &str) -> Orchestrator {
    fixture_for(db_name, BUILDER).await
}
// WHY: landing marks and resting heads are process-wide and keyed by job, so a test that writes one
// needs a builder no other test shares.
pub async fn fixture_for(db_name: &str, builder: &str) -> Orchestrator {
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
          WHERE id='j-builder';"
            .replace(BUILDER, builder),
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
        Some(builder.to_string()),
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
pub const OWN_CHECKS: &str = "cairn://p/prj/2/1/builder/checks";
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
pub async fn route_own_checks_settled(
    orch: &Orchestrator,
) -> crate::orchestrator::wakes::WakeRouteAction {
    use cairn_checks::status::settlement::{classify, ChecksSnapshot};
    let snapshot = ChecksSnapshot {
        settlement: classify(&[], cairn_checks::status::settlement::HeadTurn::Idle, false),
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

pub async fn recompute(orch: &Orchestrator) {
    on_blocking(orch, |orch| {
        crate::execution::advancement::recompute_job(orch, BUILDER).unwrap();
    })
    .await;
}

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

pub async fn submit_head(orch: &Orchestrator, artifact: &str, version: i64, head: &'static str) {
    submit_head_for(orch, BUILDER, artifact, version, head).await;
}

pub async fn submit_head_for(
    orch: &Orchestrator,
    builder: &'static str,
    artifact: &str,
    version: i64,
    head: &'static str,
) {
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name,
                                    created_at, updated_at, written_at_commit)
               VALUES ('{artifact}','{builder}','create-pr',1,'{{\"title\":\"T\",\"body\":\"B\"}}',
                       {version},'create-pr',11,11,'{head}');"
        ))
        .await
        .unwrap();
    let submitted = orch
        .db
        .local
        .write(move |conn| {
            Box::pin(async move {
                cairn_core_base::merge_requests::submission::submit_published_head_conn(
                    conn,
                    builder,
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

pub async fn message_builder(
    orch: &Orchestrator,
    run_id: Option<&str>,
    origin: Option<cairn_common::protocol::DispatchOrigin>,
) {
    let request = cairn_common::protocol::CallbackRequest {
        tool: "write".into(),
        run_id: run_id.map(str::to_string),
        origin,
        ..Default::default()
    };
    crate::messages::send::append_direct_message(
        orch, &request, "prj", 2, 1, "builder", None, "carry on", false,
    )
    .await
    .unwrap();
}

pub const SENDER_RUNS: &str =
    "INSERT INTO sessions(id, job_id, status, sequence, created_at, updated_at)
       VALUES ('session-r', 'review-job', 'open', 1, 3, 3);
     INSERT INTO runs(id, job_id, issue_id, project_id, session_id, status, start_mode, created_at,
                      updated_at)
       VALUES ('run-parent', 'parent-job', 'parent', 'p', 'parent-session', 'live', 'fresh', 3, 3),
              ('run-sibling', 'review-job', 'i', 'p', 'session-r', 'live', 'fresh', 3, 3);";

struct MarkAtFirstInput {
    db: Arc<cairn_core_base::storage::LocalDb>,
    seen: Arc<Mutex<Option<bool>>>,
}

impl std::io::Write for MarkAtFirstInput {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let mut seen = self.seen.lock().unwrap();
        if seen.is_none() {
            let db = self.db.clone();
            let marked = cairn_core_base::storage::run_db_blocking(move || async move {
                db.query_opt_i64(
                    "SELECT handoff_unwritten_at FROM jobs
                      WHERE id = 'j-builder' AND handoff_unwritten_at IS NOT NULL",
                    (),
                )
                .await
                .map_err(|error| error.to_string())
            })
            .unwrap();
            *seen = Some(marked.is_some());
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub fn watch_mark_at_first_input(orch: &Orchestrator) -> Arc<Mutex<Option<bool>>> {
    let seen = Arc::new(Mutex::new(None));
    let mut handle = RunHandle::new(
        Arc::new(Mutex::new(None)),
        Arc::new(Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(MarkAtFirstInput {
                db: orch.db.local.clone(),
                seen: seen.clone(),
            })),
        ))),
        Some("session-b".into()),
        Some(BUILDER.to_string()),
    );
    handle.model = Some("opus".to_string());
    handle.backend = Some("claude".to_string());
    orch.process_state
        .processes
        .lock()
        .unwrap()
        .register("run-b".to_string(), handle);
    orch.process_state.set_current_turn_id("run-b", None);
    seen
}
