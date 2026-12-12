//! Regression coverage for the worktree-fence suspend/resume path (CAIRN-2123).
//!
//! The bug: a fenced `run()` whose shell command the kernel sandbox blocks
//! raised a permission crossing, and if it was raised during the warm-reuse
//! `Busy`-without-turn window the `permission_requests` row was stored with
//! `turn_id = NULL`. On the durable-suspend (slow) path the answer handler then
//! read a NULL predecessor, skipped successor-turn creation, and the run parked
//! forever — allow and deny both no-ops.
//!
//! These tests pin the three independent fixes:
//!  1. `record_permission_response` recovers a NULL predecessor from the job's
//!     persisted `jobs.current_turn_id` (job-owned only), so the successor turn
//!     is created and the run can resume.
//!  2. The project-chat case (no owning job) keeps its NULL turn and is never
//!     force-resumed.
//!  3. A fence-driven self-suspend leaves the run's sibling inline commands
//!     alive, while an external stop still reaps them.

use crate::common;

use std::sync::{Arc, Mutex};

use crate::common::orchestrator;
use cairn_core::internal::mcp::handlers::permission::{
    await_permission_for_test, record_permission_response,
};
use cairn_core::internal::orchestrator::lifecycle::{stop_session, suspend_run_for_durable_wait};
use cairn_core::internal::services::testing::MockChildProcess;
use cairn_core::internal::services::ChildProcess;
use cairn_core::internal::storage::{LocalDb, RowExt};
use cairn_db::turso::params;

/// Options for the suspend/resume fixture.
struct Fixture {
    /// Whether the run is owned by a job (false models a project-chat run).
    job_owned: bool,
    /// Whether the owning job has a persisted `current_turn_id` to recover.
    job_has_current_turn: bool,
}

/// Insert project/issue/execution/job/session/run plus one terminal predecessor
/// turn and a single job-owned fence `permission_requests` row stored with
/// `turn_id = NULL` (the warm-reuse race signature).
async fn insert_fixture(db: &LocalDb, opts: &Fixture) {
    let project_id = common::create_project(db, "trs").await;
    let job_id_for_run: Option<&str> = if opts.job_owned { Some("job-1") } else { None };
    let job_has_current_turn = opts.job_has_current_turn;
    db.write(|conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
                 VALUES ('issue-1', ?1, 1, 'Fence resume test', 'active', 'needs_input', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
                 VALUES ('exec-1', 'recipe-1', 'issue-1', ?1, 'running', 1, 1, '{}', 'manual')",
                params![project_id.as_str()],
            )
            .await?;
            // jobs.current_turn_id references turns.id, so insert the job with a
            // NULL turn first and set it after the predecessor turn exists.
            conn.execute(
                "INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
                 VALUES ('job-1', 'exec-1', 'issue-1', ?1, 'builder', 'running', 'session-1', 'builder', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                 VALUES ('session-1', 'job-1', 'active', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO runs(id, project_id, issue_id, job_id, status, session_id, created_at, updated_at, start_mode)
                 VALUES ('run-1', ?1, 'issue-1', ?2, 'live', 'session-1', 1, 1, 'resume')",
                params![project_id.as_str(), job_id_for_run],
            )
            .await?;
            // The predecessor work turn, interrupted to a terminal state by the
            // durable suspend — exactly the state the recovered predecessor is in
            // by answer time.
            conn.execute(
                "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
                 VALUES ('turn-pred', 'session-1', 'run-1', 'job-1', 1, 'interrupted', 'user_message', 1, 1)",
                (),
            )
            .await?;
            // Now the turn exists, point the job at it (the persisted
            // jobs.current_turn_id the resume-time fallback recovers).
            if job_has_current_turn {
                conn.execute(
                    "UPDATE jobs SET current_turn_id = 'turn-pred' WHERE id = 'job-1'",
                    (),
                )
                .await?;
            }
            // The fence crossing, stored with turn_id = NULL (the bug signature).
            conn.execute(
                "INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, turn_id, uri_segment)
                 VALUES ('perm-row-1', 'run-1', ?1, 'toolu-perm', 'run', '{\"kind\":\"shell\",\"verb\":\"run\",\"descriptor\":\"x\",\"summary\":\"s\",\"request\":{\"cwd\":\"/wt\",\"tool\":\"run\",\"payload\":{},\"tool_use_id\":\"toolu-perm\"}}', 'pending', 1, NULL, 'perm-1')",
                params![job_id_for_run],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

/// Persist the answering run as a strict ancestor, not the requesting job itself.
async fn seed_answering_parent(db: &LocalDb) {
    let project_id = db
        .query_text("SELECT project_id FROM jobs WHERE id = 'job-1'", ())
        .await
        .unwrap()
        .unwrap();
    let snapshot: cairn_core::models::ExecutionSnapshot =
        serde_json::from_value(serde_json::json!({
            "recipe": {
                "id": "recipe-1",
                "name": "Resume test",
                "trigger": "manual",
                "nodes": [],
                "edges": []
            },
            "agents": {
                "parent-agent": {
                    "id": "parent-agent",
                    "name": "Parent",
                    "description": "",
                    "prompt": "",
                    "tools": [],
                    "models": [],
                    "fence": "ask"
                }
            },
            "skills": {},
            "triggerContext": {
                "projectId": project_id,
                "issueId": "issue-1",
                "triggerType": "manual"
            },
            "createdAt": 1
        }))
        .unwrap();
    db.execute(
        "UPDATE executions SET snapshot = ?1 WHERE id = 'exec-1'",
        (snapshot.to_json().unwrap(),),
    )
    .await
    .unwrap();
    db.execute_script(
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, uri_segment,
                           status, created_at, updated_at)
         SELECT 'job-parent', execution_id, issue_id, project_id, 'Parent', 'parent',
                'running', 1, 1 FROM jobs WHERE id = 'job-1';
         INSERT INTO sessions (id, job_id, backend, status, created_at, updated_at)
         VALUES ('session-parent', 'job-parent', 'codex', 'active', 1, 1);
         INSERT INTO runs (id, issue_id, project_id, job_id, session_id, status, created_at, updated_at)
         SELECT 'run-parent', issue_id, project_id, 'job-parent', 'session-parent', 'live', 1, 1
         FROM jobs WHERE id = 'job-parent';
         UPDATE jobs SET agent_config_id = 'parent-agent' WHERE id = 'job-parent';
         UPDATE jobs SET parent_job_id = 'job-parent' WHERE id = 'job-1';",
    )
    .await
    .unwrap();
}

/// An authenticated desktop operator's approval.
fn operator_approval() -> cairn_core::internal::mcp::handlers::permission::OperatorApproval {
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
        PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus,
        VerificationStrength,
    };
    use cairn_core::internal::mcp::handlers::permission::OperatorApproval;

    let actor = PrincipalRef::Machine {
        device_id: "test-device".to_string(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::Verified,
        None,
        None,
        None,
        Some(CredentialRef::new("desktop_operator_credential").unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
        1,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: "test-device".to_string(),
        },
        verification,
        1,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(actor.clone(), evidence, vec![], None).unwrap();
    OperatorApproval::authenticated(actor, appearance).unwrap()
}

fn parent_answer(
    project: &str,
    decision: cairn_core::internal::mcp::handlers::permission::PermissionDecision,
) -> cairn_core::internal::mcp::handlers::permission::PermissionAnswer {
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, PrincipalRef,
        VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
    };
    use cairn_core::internal::mcp::handlers::permission::{AnswerSurface, PermissionAnswer};

    let home = format!("cairn://p/{project}/1/1/parent");
    let actor = PrincipalRef::Agent {
        node: home.clone(),
        run_id: Some("run-parent".to_string()),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::NodeSession,
        VerificationStatus::Verified,
        None,
        None,
        Some("run-parent".to_string()),
        None,
        VerificationStrength::new("session-bound").unwrap(),
        1,
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::ResourcePatch,
        Address::Resource { node: home },
        verification,
        1,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(actor.clone(), evidence, vec![], None).unwrap();
    PermissionAnswer::from_surface(decision, AnswerSurface::ResourcePatch)
        .with_authenticated_appearance(actor, appearance)
        .unwrap()
}

/// The production permission suspension establishes the inner owner and retires
/// the correlated outer run-batch owner without manufacturing a continuation or
/// model-facing result. The eventual answer remains the sole continuation owner.
#[tokio::test(start_paused = true)]
async fn permission_suspension_atomically_takes_ownership_without_a_result() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_fixture(
        &db,
        &Fixture {
            job_owned: true,
            job_has_current_turn: true,
        },
    )
    .await;
    db.execute("DELETE FROM permission_requests", ())
        .await
        .unwrap();
    db.execute(
        "INSERT INTO agent_waits(
            id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,
            condition_json,state,created_at
         ) VALUES(
            'outer-wait','job-1','run-1','session-1','turn-pred','toolu-perm',
            '{\"kind\":\"run_batch\",\"request_id\":\"request-1\",\"commits\":false}',
            'pending',1
         )",
        (),
    )
    .await
    .unwrap();
    let orch = orchestrator(&temp, db.clone());

    assert_eq!(
        await_permission_for_test(
            &orch,
            "run-1",
            "toolu-perm",
            "run",
            &serde_json::json!({"command":"echo guarded"}),
        )
        .await,
        "suspended"
    );

    let (request_id, status) = db
        .query_one(
            "SELECT id,status FROM permission_requests WHERE run_id='run-1'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(status, "pending");

    let (state, resolution, resolved_at, successor, result_stored_at) = db
        .query_one(
            "SELECT state,resolution_json,resolved_at,successor_turn_id,result_stored_at
             FROM agent_waits WHERE id='outer-wait'",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.opt_i64(2)?,
                    row.opt_text(3)?,
                    row.opt_i64(4)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(state, "resolved");
    assert_eq!(
        resolution.as_deref(),
        Some(r#"{"outcome":"transferred_to_inner_wait"}"#)
    );
    assert!(resolved_at.is_some());
    assert!(successor.is_none());
    assert!(result_stored_at.is_none());
    let tool_results = db
        .query_one(
            "SELECT COUNT(*) FROM events WHERE event_type='tool_result'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(
        tool_results, 0,
        "suspension is control flow, not a tool result"
    );

    let resume =
        record_permission_response(&db, &request_id, "allowed", r#"{"behavior":"allow"}"#, 100)
            .await
            .unwrap();
    assert!(!resume.duplicate);
    assert_eq!(resume.predecessor_turn_id.as_deref(), Some("turn-pred"));
    assert!(resume.successor_turn_id().is_some());
}

#[tokio::test(start_paused = true)]
async fn permission_handoff_refuses_an_outer_resolver_and_rolls_back_insertion() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_fixture(
        &db,
        &Fixture {
            job_owned: true,
            job_has_current_turn: true,
        },
    )
    .await;
    db.execute("DELETE FROM permission_requests", ())
        .await
        .unwrap();
    db.execute(
        "INSERT INTO agent_waits(
            id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,
            condition_json,state,created_at
         ) VALUES(
            'outer-wait','job-1','run-1','session-1','turn-pred','toolu-perm',
            '{\"kind\":\"run_batch\",\"request_id\":\"request-1\",\"commits\":false}',
            'resolving',1
         )",
        (),
    )
    .await
    .unwrap();
    let orch = orchestrator(&temp, db.clone());

    assert_eq!(
        await_permission_for_test(
            &orch,
            "run-1",
            "toolu-perm",
            "run",
            &serde_json::json!({"command":"echo guarded"}),
        )
        .await,
        "unavailable"
    );
    let permission_count = db
        .query_one(
            "SELECT COUNT(*) FROM permission_requests WHERE run_id='run-1'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(
        permission_count, 0,
        "the permission insert must roll back when the outer resolver owns continuation"
    );
    let state = db
        .query_one(
            "SELECT state FROM agent_waits WHERE id='outer-wait'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(state, "resolving");
}

/// State of the turn whose predecessor is `predecessor`, if a successor exists.
async fn successor_turn_state(db: &LocalDb, predecessor: &str) -> Option<String> {
    let predecessor = predecessor.to_string();
    db.read(|conn| {
        let predecessor = predecessor.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT state FROM turns WHERE predecessor_id = ?1 LIMIT 1",
                    params![predecessor.as_str()],
                )
                .await?;
            rows.next().await?.map(|row| row.opt_text(0)).transpose()
        })
    })
    .await
    .unwrap()
    .flatten()
}

/// The core regression: a NULL-turn, job-owned fence request whose job has a
/// persisted `current_turn_id` recovers that turn as the predecessor and mints
/// its successor turn -- pending, because recording an answer never starts it.
/// Exactly one caller starts it afterwards: the inline waiter, or the slow-path
/// driver continuing the job into it (cairn/4936).
#[tokio::test]
async fn null_turn_request_recovers_predecessor_and_mints_pending_successor() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_fixture(
        &db,
        &Fixture {
            job_owned: true,
            job_has_current_turn: true,
        },
    )
    .await;
    let _orch = orchestrator(&temp, db.clone());

    let resume =
        record_permission_response(&db, "perm-row-1", "allowed", r#"{"behavior":"allow"}"#, 100)
            .await
            .unwrap();

    assert!(!resume.duplicate, "first answer must not be a duplicate");
    assert_eq!(
        resume.predecessor_turn_id.as_deref(),
        Some("turn-pred"),
        "NULL stored turn must be recovered from jobs.current_turn_id"
    );
    assert!(
        resume.successor_turn_id().is_some(),
        "a successor turn must be created so the run can resume"
    );
    assert_eq!(
        successor_turn_state(&db, "turn-pred").await.as_deref(),
        Some("pending"),
        "recording the answer mints the successor without starting it"
    );
}

/// A Codex approval never yields its turn: `request_codex_permission` stores the
/// still-running turn and polls the broadcast with no time limit. Answering it
/// must deliver the broadcast, mint no successor (the provider turn is still
/// open and the Codex poll owns it), and run no slow-path resume.
///
/// On `main` the answer failed before the broadcast: minting a successor of a
/// `running` predecessor errored, so every job-owned Codex approval hung.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn codex_answer_with_open_provider_turn_broadcasts_and_mints_nothing() {
    use cairn_core::internal::mcp::handlers::permission::{
        resolve_permission_request, PermissionAnswer, PermissionDecision,
    };

    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_fixture(
        &db,
        &Fixture {
            job_owned: true,
            job_has_current_turn: true,
        },
    )
    .await;
    db.execute(
        "UPDATE turns SET state = 'running' WHERE id = 'turn-pred'",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE permission_requests
         SET turn_id = 'turn-pred', tool_name = 'codex/commandExecution',
             tool_input = '{\"command\":\"ls\"}'
         WHERE id = 'perm-row-1'",
        (),
    )
    .await
    .unwrap();
    let (orch, responses) = common::orchestrator_with_permission_responses(&temp, db.clone());
    let mut responses = responses.subscribe();

    // A native Codex approval names no fence crossing, so it is the operator's
    // to answer; no ancestor may allow it.
    resolve_permission_request(
        &orch,
        "perm-row-1",
        PermissionAnswer::from_operator(PermissionDecision::Allow, operator_approval()),
    )
    .await
    .expect("a Codex approval with an open provider turn resolves");

    let (request_id, response) = responses
        .try_recv()
        .expect("the Codex poll's broadcast is delivered");
    assert_eq!(request_id, "perm-row-1");
    assert!(response.contains("accept"), "{response}");
    assert!(
        successor_turn_state(&db, "turn-pred").await.is_none(),
        "no successor is minted while the provider turn is open"
    );
    assert_eq!(
        db.query_text("SELECT state FROM turns WHERE id = 'turn-pred'", ())
            .await
            .unwrap()
            .as_deref(),
        Some("running"),
        "the Codex turn keeps running"
    );
    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'",
            (),
            |row| row.i64(0)
        )
        .await
        .unwrap(),
        0,
        "no slow-path resume ran"
    );
}

// ── Late answers (cairn/4936) ──────────────────────────────────────────────────────
//
// A permission answered after its inline budget minted its successor already
// `running`, then asked `continue_job_impl` to resume the job, which refused
// because the job had an active turn -- the one just minted. The warm process
// was never driven and the turn sat `running` with no events until an operator
// typed into the composer. These drive the real answer path against the state
// the durable suspend leaves behind.

/// A fence crossing of `kind` as `raise_fence` stores it. Allowing a
/// path-scoped one re-dispatches a `read` with an empty payload, which is
/// harmless here.
fn late_crossing_input(tool_use_id: &str, kind: &str) -> String {
    serde_json::json!({
        "kind": kind,
        "verb": "read",
        "descriptor": format!("/host/secret-{tool_use_id}"),
        "summary": format!("read of a sensitive host path ({tool_use_id})"),
        "request": {
            "cwd": "/wt",
            "run_id": "run-1",
            "tool": "read",
            "payload": {},
            "tool_use_id": tool_use_id
        },
    })
    .to_string()
}

/// The state a fence crossing leaves once its inline budget expired and the run
/// durably suspended: the predecessor turn `yielded` for the permission, each
/// request still pending against it, the session open, and the warm process
/// parked with no turn. `requests` are `(id, tool_use_id, uri_segment)`.
async fn seed_suspended_at_budget(db: &LocalDb, requests: &[(&str, &str, &str)]) {
    let project_id = common::create_project(db, "late").await;
    for sql in [
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
         VALUES ('issue-1', ?1, 1, 'late answer', 'active', 1, 1)",
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
         VALUES ('exec-1', 'recipe-default', 'issue-1', ?1, 'running', 1, 1)",
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, uri_segment,
                           status, created_at, updated_at)
         VALUES ('job-1', 'exec-1', 'issue-1', ?1, 'Builder', 'builder', 'running', 1, 1)",
        "INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at, start_mode)
         VALUES ('run-1', 'issue-1', ?1, 'job-1', 'live', 1, 1, 'resume')",
    ] {
        db.execute(sql, params![project_id.as_str()]).await.unwrap();
    }
    for sql in [
        "INSERT INTO sessions (id, job_id, status, backend_id, created_at, updated_at)
         VALUES ('session-1', 'job-1', 'open', 'handle-1', 1, 1)",
        "UPDATE runs SET session_id = 'session-1' WHERE id = 'run-1'",
        "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, yield_reason,
                            start_reason, created_at, updated_at)
         VALUES ('turn-pred', 'session-1', 'run-1', 'job-1', 1, 'yielded', 'permission',
                 'user_message', 1, 1)",
        "UPDATE jobs SET current_session_id = 'session-1', current_turn_id = 'turn-pred'
         WHERE id = 'job-1'",
    ] {
        db.execute(sql, ()).await.unwrap();
    }
    seed_answering_parent(db).await;
    for (id, tool_use_id, segment) in requests {
        db.execute(
            "INSERT INTO permission_requests (id, run_id, job_id, tool_use_id, tool_name, tool_input,
                                              status, created_at, turn_id, uri_segment)
             VALUES (?1, 'run-1', 'job-1', ?2, 'read', ?3, 'pending', 1, 'turn-pred', ?4)",
            params![
                *id,
                *tool_use_id,
                late_crossing_input(tool_use_id, "shell_path_crossing"),
                *segment
            ],
        )
        .await
        .unwrap();
    }
}

/// The orchestrator over a seeded database, with the job's warm process parked.
fn late_answer_host(
    temp: &tempfile::TempDir,
    db: Arc<LocalDb>,
) -> (
    cairn_core::internal::orchestrator::Orchestrator,
    Arc<Mutex<Vec<u8>>>,
) {
    let orch = orchestrator(temp, db);
    let delivered = common::register_recording_process(&orch, "run-1", "session-1");
    orch.process_state.transition_to_warm("run-1");
    (orch, delivered)
}

async fn answer_late(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    request_id: &str,
    decision: cairn_core::internal::mcp::handlers::permission::PermissionDecision,
    scope: cairn_core::internal::mcp::handlers::permission::PermissionScope,
) {
    use cairn_core::internal::mcp::handlers::permission::{
        resolve_permission_request, PermissionDecision,
    };
    if matches!(decision, PermissionDecision::Allow) {
        let tool_use_id = orch
            .db
            .local
            .query_text(
                "SELECT tool_use_id FROM permission_requests WHERE id = ?1",
                (request_id.to_string(),),
            )
            .await
            .unwrap()
            .unwrap();
        // The answering parent's own session holds the crossing it delegates.
        orch.containment_grants
            .grant_crossing("session-parent", &format!("/host/secret-{tool_use_id}"));
    }
    resolve_permission_request(
        orch,
        request_id,
        parent_answer("late", decision).with_containment_scope(scope),
    )
    .await
    .expect("a late answer resolves");
}

/// `(id, state, run_id, end_reason)` of every `permission_response` turn.
async fn permission_response_turns(
    db: &LocalDb,
) -> Vec<(String, String, Option<String>, Option<String>)> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, state, run_id, end_reason FROM turns
                     WHERE start_reason = 'permission_response' ORDER BY sequence",
                    (),
                )
                .await?;
            let mut turns = Vec::new();
            while let Some(row) = rows.next().await? {
                turns.push((
                    row.text(0)?,
                    row.text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                ));
            }
            Ok(turns)
        })
    })
    .await
    .unwrap()
}

async fn count(db: &LocalDb, sql: &'static str) -> i64 {
    db.query_one(sql, (), |row| row.i64(0)).await.unwrap()
}

/// The issue's ledger query: running turns with zero events that no live
/// process is serving. After any answer this must be empty.
async fn stranded_running_turns(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
) -> Vec<String> {
    let candidates = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT t.id, t.run_id FROM turns t WHERE t.state = 'running'
                         AND NOT EXISTS (SELECT 1 FROM events e WHERE e.turn_id = t.id)",
                        (),
                    )
                    .await?;
                let mut turns = Vec::new();
                while let Some(row) = rows.next().await? {
                    turns.push((row.text(0)?, row.opt_text(1)?));
                }
                Ok(turns)
            })
        })
        .await
        .unwrap();
    candidates
        .into_iter()
        .filter(|(turn_id, run_id)| {
            run_id.as_deref().is_none_or(|run_id| {
                orch.process_state.get_current_turn_id(run_id).as_deref() != Some(turn_id.as_str())
            })
        })
        .map(|(turn_id, _)| turn_id)
        .collect()
}

fn delivered_text(delivered: &Arc<Mutex<Vec<u8>>>) -> String {
    String::from_utf8_lossy(&delivered.lock().unwrap()).into_owned()
}

/// One late answer resumes the job: exactly one `permission_response` turn,
/// running on the warm run and served by its process, the synthetic result
/// stored, no visible user event, and the process actually prompted.
async fn assert_late_answer_resumes(
    decision: cairn_core::internal::mcp::handlers::permission::PermissionDecision,
    scope: cairn_core::internal::mcp::handlers::permission::PermissionScope,
) {
    let label = format!("{decision:?}/{scope:?}");
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_suspended_at_budget(&db, &[("perm-a", "toolu-a", "perm-1")]).await;
    let (orch, delivered) = late_answer_host(&temp, db.clone());

    answer_late(&orch, "perm-a", decision, scope).await;

    let successors = permission_response_turns(&db).await;
    assert_eq!(
        successors.len(),
        1,
        "{label}: exactly one permission_response turn: {successors:?}"
    );
    let (turn_id, state, run_id, _) = &successors[0];
    assert_eq!(state, "running", "{label}: the successor is started");
    assert_eq!(run_id.as_deref(), Some("run-1"), "{label}: on the warm run");
    assert_eq!(
        orch.process_state.get_current_turn_id("run-1").as_deref(),
        Some(turn_id.as_str()),
        "{label}: the warm process serves the successor"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
        )
        .await,
        1,
        "{label}: the synthetic tool_result is stored"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type IN ('user', 'user:continuation')"
        )
        .await,
        0,
        "{label}: suppress_user_event is honoured"
    );
    let prompt = delivered_text(&delivered);
    assert!(
        !prompt.trim().is_empty(),
        "{label}: the warm process was prompted"
    );
    assert!(
        stranded_running_turns(&orch, &db).await.is_empty(),
        "{label}: no running turn is left unserved"
    );
}

/// Acceptance 1: a fence permission denied after the inline budget resumes the
/// job. On `main` the successor sat `running` with zero events and the process
/// was never prompted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_fence_deny_once_resumes_the_job_into_its_successor() {
    use cairn_core::internal::mcp::handlers::permission::{PermissionDecision, PermissionScope};
    assert_late_answer_resumes(PermissionDecision::Deny, PermissionScope::Once).await;
}

/// cairn/5529: a parent thread denies its child's command escape with a
/// workaround. The child resumes once, its refusal names the parent and carries
/// the workaround, and the row records who denied it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parents_deny_with_a_message_resumes_the_child_once_with_the_workaround() {
    use cairn_core::internal::mcp::handlers::permission::{
        resolve_permission_request, PermissionDecision,
    };
    const PARENT: &str = "cairn://p/late/1/1/parent";
    const WORKAROUND: &str = "write it under $TMPDIR instead";
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_suspended_at_budget(&db, &[("perm-a", "toolu-a", "perm-1")]).await;
    db.execute(
        "UPDATE permission_requests SET tool_input = ?1 WHERE id = 'perm-a'",
        params![late_crossing_input("toolu-a", "shell_command_escape")],
    )
    .await
    .unwrap();
    let (orch, delivered) = late_answer_host(&temp, db.clone());

    let outcome = resolve_permission_request(
        &orch,
        "perm-a",
        parent_answer("late", PermissionDecision::Deny).with_note(WORKAROUND),
    )
    .await
    .expect("a parent may deny its child's escape");
    assert!(!outcome.duplicate && outcome.prior.is_none(), "{outcome:?}");

    let successors = permission_response_turns(&db).await;
    assert_eq!(successors.len(), 1, "one resume: {successors:?}");
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
        )
        .await,
        1,
        "one refusal reaches the child"
    );
    let prompt = delivered_text(&delivered);
    assert!(
        prompt.contains(WORKAROUND),
        "the refusal carries the workaround: {prompt}"
    );

    let (status, surface, actor, response) = db
        .query_one(
            "SELECT status, resolution_surface, resolution_actor, response
             FROM permission_requests WHERE id = 'perm-a'",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.opt_text(1)?,
                    row.opt_text(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await
        .unwrap();
    assert_eq!(status, "denied");
    assert_eq!(surface.as_deref(), Some("resource_patch"));
    assert_eq!(
        serde_json::from_str::<cairn_common::identity::PrincipalRef>(&actor.unwrap()).unwrap(),
        cairn_common::identity::PrincipalRef::Agent {
            node: PARENT.to_string(),
            run_id: Some("run-parent".to_string()),
        }
    );
    let response: serde_json::Value = serde_json::from_str(&response.unwrap()).unwrap();
    assert_eq!(response["message"], WORKAROUND);
    assert_eq!(response["deniedBy"], PARENT);
    assert!(
        stranded_running_turns(&orch, &db).await.is_empty(),
        "no running turn is left unserved"
    );
}

/// Acceptance 3, the specimen's shape: two permissions raised by one turn,
/// answered back to back. The first drives the successor; the second finds it
/// served and queues its result rather than minting or stranding a turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_late_answers_for_one_turn_share_one_successor_and_queue_the_second() {
    use cairn_core::internal::mcp::handlers::permission::{PermissionDecision, PermissionScope};
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_suspended_at_budget(
        &db,
        &[
            ("perm-a", "toolu-a", "perm-1"),
            ("perm-b", "toolu-b", "perm-2"),
        ],
    )
    .await;
    let (orch, delivered) = late_answer_host(&temp, db.clone());

    answer_late(
        &orch,
        "perm-a",
        PermissionDecision::Deny,
        PermissionScope::Once,
    )
    .await;
    answer_late(
        &orch,
        "perm-b",
        PermissionDecision::Deny,
        PermissionScope::Once,
    )
    .await;

    let successors = permission_response_turns(&db).await;
    assert_eq!(
        successors.len(),
        1,
        "one successor for one predecessor: {successors:?}"
    );
    assert_eq!(successors[0].1, "running");
    assert_eq!(
        orch.process_state.get_current_turn_id("run-1").as_deref(),
        Some(successors[0].0.as_str())
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM queued_messages WHERE id = 'perm-b'"
        )
        .await,
        1,
        "the second result is queued, keyed by its request"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM events WHERE event_type = 'tool_result'"
        )
        .await,
        2,
        "both answers land their synthetic results"
    );
    assert!(
        delivered_text(&delivered).contains("Denied by cairn://p/late/1/1/parent"),
        "the first answer drove the warm process"
    );
    assert!(
        stranded_running_turns(&orch, &db).await.is_empty(),
        "no running turn with zero events is left unserved after the batch"
    );
}

/// A sibling answer's launch delivered the successor, and then its process
/// stopped reading as serving it: `end_turn()` ran but finalize has not yet
/// written the turn `complete`, or the process is `Busy`. A second answer that
/// lands in that window must queue its result, never cancel a turn that ran.
async fn assert_second_answer_queues_after_sibling_delivered(
    window: &str,
    leave_serving: fn(&cairn_core::internal::orchestrator::Orchestrator),
) {
    use cairn_core::internal::mcp::handlers::permission::{PermissionDecision, PermissionScope};
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_suspended_at_budget(
        &db,
        &[
            ("perm-a", "toolu-a", "perm-1"),
            ("perm-b", "toolu-b", "perm-2"),
        ],
    )
    .await;
    let (orch, delivered) = late_answer_host(&temp, db.clone());

    answer_late(
        &orch,
        "perm-a",
        PermissionDecision::Deny,
        PermissionScope::Once,
    )
    .await;
    let successors = permission_response_turns(&db).await;
    assert_eq!(successors.len(), 1, "{window}: {successors:?}");
    assert_eq!(
        successors[0].1, "running",
        "{window}: the first answer drove it"
    );
    assert!(
        delivered_text(&delivered).contains("Denied by cairn://p/late/1/1/parent"),
        "{window}: the successor's prompt was delivered"
    );
    leave_serving(&orch);
    assert_eq!(
        orch.process_state.get_current_turn_id("run-1"),
        None,
        "{window}: the process no longer reads as serving the successor"
    );

    answer_late(
        &orch,
        "perm-b",
        PermissionDecision::Deny,
        PermissionScope::Once,
    )
    .await;

    let successors = permission_response_turns(&db).await;
    assert_eq!(
        successors.len(),
        1,
        "{window}: no second turn: {successors:?}"
    );
    assert_eq!(
        (successors[0].1.as_str(), successors[0].3.as_deref()),
        ("running", None),
        "{window}: the delivered successor is not cancelled"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM queued_messages WHERE id = 'perm-b'"
        )
        .await,
        1,
        "{window}: the second result is queued for the successor's next boundary"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM permission_requests WHERE resume_error IS NOT NULL"
        )
        .await,
        0,
        "{window}: neither answer records a refusal"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_answer_queues_rather_than_cancel_a_successor_its_sibling_delivered() {
    assert_second_answer_queues_after_sibling_delivered("turn ended, not yet finalized", |orch| {
        orch.process_state.end_turn("run-1");
    })
    .await;
    // `Busy` is entered only from `Idle`: the process ended the turn and is
    // being activated again before finalize wrote it `complete`.
    assert_second_answer_queues_after_sibling_delivered("process busy", |orch| {
        orch.process_state.end_turn("run-1");
        orch.process_state.transition_to_active("run-1");
    })
    .await;
}

/// A launch that starts the successor and then fails to deliver its prompt
/// (here, a warm process whose stdin is broken) settles the successor itself,
/// before releasing the job's launch lock: no lock holder ever sees a started
/// but undelivered `permission_response` turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_launch_that_starts_the_successor_and_fails_to_deliver_settles_it() {
    use cairn_core::internal::mcp::handlers::permission::{PermissionDecision, PermissionScope};
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_suspended_at_budget(&db, &[("perm-a", "toolu-a", "perm-1")]).await;
    let orch = orchestrator(&temp, db.clone());
    common::register_broken_process(&orch, "run-1", "session-1");
    orch.process_state.transition_to_warm("run-1");

    answer_late(
        &orch,
        "perm-a",
        PermissionDecision::Deny,
        PermissionScope::Once,
    )
    .await;

    let successors = permission_response_turns(&db).await;
    assert_eq!(successors.len(), 1, "{successors:?}");
    assert_eq!(
        (
            successors[0].1.as_str(),
            successors[0].2.as_deref(),
            successors[0].3.as_deref()
        ),
        (
            "cancelled",
            Some("run-1"),
            Some("permission_resume_refused")
        ),
        "the launch started the successor on the warm run, then unwound it"
    );
    assert_eq!(
        orch.process_state.get_current_turn_id("run-1"),
        None,
        "the process does not read as serving a turn it never received"
    );
    assert!(
        db.query_text(
            "SELECT resume_error FROM permission_requests WHERE id = 'perm-a'",
            ()
        )
        .await
        .unwrap()
        .is_some(),
        "the refusal is on the permission row"
    );
    assert_eq!(
        count(
            &db,
            "SELECT COUNT(*) FROM queued_messages WHERE id = 'perm-a'"
        )
        .await,
        0,
        "the refused result is not queued into a turn that will never run"
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM turns WHERE state = 'running'").await,
        0,
        "no turn is left running"
    );
}

/// Acceptance 4: when the job refuses to continue, the minted successor is
/// settled with a named end reason and the refusal is recorded on the
/// permission row, rather than a `running` turn nothing will ever drive.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_late_resume_settles_the_successor_and_records_why() {
    use cairn_core::internal::mcp::handlers::permission::{PermissionDecision, PermissionScope};
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed_suspended_at_budget(&db, &[("perm-a", "toolu-a", "perm-1")]).await;
    db.execute(
        "UPDATE sessions SET status = 'closed', terminal_reason = 'issue_closed' WHERE id = 'session-1'",
        (),
    )
    .await
    .unwrap();
    let (orch, delivered) = late_answer_host(&temp, db.clone());

    answer_late(
        &orch,
        "perm-a",
        PermissionDecision::Deny,
        PermissionScope::Once,
    )
    .await;

    assert_eq!(
        db.query_text(
            "SELECT status FROM permission_requests WHERE id = 'perm-a'",
            ()
        )
        .await
        .unwrap()
        .as_deref(),
        Some("denied"),
        "the answer itself stands"
    );
    let successors = permission_response_turns(&db).await;
    assert_eq!(successors.len(), 1, "{successors:?}");
    assert_eq!(successors[0].1, "cancelled");
    assert_eq!(
        successors[0].3.as_deref(),
        Some("permission_resume_refused")
    );
    let resume_error = db
        .query_text(
            "SELECT resume_error FROM permission_requests WHERE id = 'perm-a'",
            (),
        )
        .await
        .unwrap();
    assert!(
        resume_error
            .as_deref()
            .is_some_and(|reason| reason.contains("closed")),
        "the refusal is on the permission row: {resume_error:?}"
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM turns WHERE state = 'running'").await,
        0,
        "no turn is left running"
    );
    assert!(
        delivered_text(&delivered).trim().is_empty(),
        "nothing was prompted"
    );
}

/// A project-chat request (no owning job) legitimately has no turn: the NULL
/// stays NULL, no successor is fabricated, and the run is not force-resumed.
#[tokio::test]
async fn project_chat_null_turn_request_is_not_force_resumed() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_fixture(
        &db,
        &Fixture {
            job_owned: false,
            job_has_current_turn: true,
        },
    )
    .await;
    let _orch = orchestrator(&temp, db.clone());

    let resume =
        record_permission_response(&db, "perm-row-1", "allowed", r#"{"behavior":"allow"}"#, 100)
            .await
            .unwrap();

    assert!(
        resume.predecessor_turn_id.is_none(),
        "no owning job means no predecessor to recover"
    );
    assert!(
        resume.successor_turn_id().is_none(),
        "a job-less request must not fabricate a successor turn"
    );
    assert!(
        successor_turn_state(&db, "turn-pred").await.is_none(),
        "no successor turn must exist"
    );
}

/// A job-owned request whose job has no persisted `current_turn_id` has nothing
/// to recover: predecessor stays None and no successor is fabricated.
#[tokio::test]
async fn job_without_current_turn_recovers_nothing() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_fixture(
        &db,
        &Fixture {
            job_owned: true,
            job_has_current_turn: false,
        },
    )
    .await;
    let _orch = orchestrator(&temp, db.clone());

    let resume =
        record_permission_response(&db, "perm-row-1", "allowed", r#"{"behavior":"allow"}"#, 100)
            .await
            .unwrap();

    assert!(
        resume.predecessor_turn_id.is_none(),
        "no jobs.current_turn_id means nothing to recover"
    );
    assert!(resume.successor_turn_id().is_none());
}

fn mock_inline_child(id: u32) -> Arc<Mutex<Box<dyn ChildProcess>>> {
    Arc::new(Mutex::new(
        Box::new(MockChildProcess::with_stdout(id, Vec::new())) as Box<dyn ChildProcess>,
    ))
}

fn inline_count(orch: &cairn_core::internal::orchestrator::Orchestrator, run_id: &str) -> usize {
    orch.pty_state
        .inline_commands
        .lock()
        .unwrap()
        .get(run_id)
        .map(|m| m.len())
        .unwrap_or(0)
}

/// A fence-driven self-suspend must leave the run's still-executing sibling
/// inline commands alone, so a parallel `run()` batch can collect their outcomes
/// before returning the suspend marker. On `main` `suspend_run_for_durable_wait`
/// reaped them.
#[tokio::test]
async fn self_suspend_leaves_sibling_inline_commands_alive() {
    let (temp, db) = common::migrated_db().await;
    insert_fixture(
        &db,
        &Fixture {
            job_owned: true,
            job_has_current_turn: true,
        },
    )
    .await;
    let request_id = db
        .query_one(
            "SELECT id FROM permission_requests WHERE run_id='run-1'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let orch = orchestrator(&temp, Arc::new(db));

    orch.pty_state.register_inline_command(
        "run-1".to_string(),
        "cmd-a".to_string(),
        mock_inline_child(1),
    );
    orch.pty_state.register_inline_command(
        "run-1".to_string(),
        "cmd-b".to_string(),
        mock_inline_child(2),
    );
    assert_eq!(inline_count(&orch, "run-1"), 2);

    suspend_run_for_durable_wait(
        &orch,
        "run-1",
        "permission_wait_suspended",
        cairn_session::agent_process::process::GoalPauseOwner::UserInput { request_id },
    )
    .unwrap();

    assert_eq!(
        inline_count(&orch, "run-1"),
        2,
        "a self-suspend must not reap the run's inline sibling commands"
    );
}

/// An external stop (user Stop / cascade) still reaps the run's inline commands.
#[tokio::test]
async fn external_stop_still_reaps_inline_commands() {
    let (temp, db) = common::migrated_db().await;
    let orch = orchestrator(&temp, Arc::new(db));

    orch.pty_state.register_inline_command(
        "run-y".to_string(),
        "cmd-a".to_string(),
        mock_inline_child(1),
    );
    assert_eq!(inline_count(&orch, "run-y"), 1);

    stop_session(&orch, "run-y").unwrap();

    assert_eq!(
        inline_count(&orch, "run-y"),
        0,
        "an external stop must reap the run's inline commands"
    );
}

/// Acceptance 2: the same for every decision and scope.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_fence_answer_resumes_for_every_decision_and_scope() {
    use cairn_core::internal::mcp::handlers::permission::{PermissionDecision, PermissionScope};
    for (decision, scope) in [
        (PermissionDecision::Allow, PermissionScope::Once),
        (PermissionDecision::Allow, PermissionScope::Session),
    ] {
        assert_late_answer_resumes(decision, scope).await;
    }
}

// ── A routed batch's own fence crossing (cairn/9123) ───────────────────────────
//
// The cases above seed the state a suspension leaves behind. These drive it. A
// real `run` batch from an `ask`-fenced agent is placed on the test machine;
// once its item has run, the machine raises a sandbox denial for it through
// `Fleet::handle_runner_callback` with the batch's live context, as `cairn-exec`
// does after a denied attempt, and reports the item the way `cairn-exec`
// reports that callback's answer. The refusal is injected, so nothing is ever
// actually fenced: the command is a benign `echo` run with no confinement.
//
// The provider is an in-memory process recording every prompt written to it.
// The batch's call reaches `handle_run` with no tool-use id, as every
// MCP-hosted call does, and is bound through the turn's recorded `run` call.
//
// The clock runs for real until the permission exists, then is paused, so the
// relayed inline budget, the park grace and the answer are placed exactly.
// While paused, every wait drives its future against `yield_now` instead of
// sleeping: an idle runtime would let Tokio auto-advance through the 250 ms
// park grace while a database write is in flight.

const ROUTED_RUN: &str = "run-routed";
const ROUTED_JOB: &str = "job-run-routed";
const ROUTED_SESSION: &str = "session-routed";
const ROUTED_TURN: &str = "turn-routed";
const ROUTED_CALL: &str = "toolu-routed-run";
/// The item the machine reports refused. Its output token is not in its
/// command text, so a result carrying it is the command's output.
const GUARDED_COMMAND: &str = "printf 'GUARDED%s\\n' -OUTPUT";
const GUARDED_OUTPUT: &str = "GUARDED-OUTPUT";
/// A sibling in the same batch, which runs once and is never refused.
const SIBLING_COMMAND: &str = "printf 'SIBLING%s\\n' -RAN";
const SIBLING_OUTPUT: &str = "SIBLING-RAN";
const GUARDED_PATH: &str = "/outside/guarded-test-file";
const DENIAL_NOTE: &str = "write it under $TMPDIR instead";
/// `cairn-exec`'s body for an item whose fence callback answered `Suspended`.
const EXECUTOR_SUSPENDED_BODY: &str = "Execution suspended while awaiting a runner fence decision.";

fn routed_batch() -> serde_json::Value {
    serde_json::json!({
        "commands": [{ "command": GUARDED_COMMAND }, { "command": SIBLING_COMMAND }]
    })
}

struct RoutedCrossing {
    _temp: tempfile::TempDir,
    db: Arc<LocalDb>,
    orch: cairn_core::internal::orchestrator::Orchestrator,
    cwd: String,
    /// Every prompt written to the provider's stdin.
    delivered: Arc<Mutex<Vec<u8>>>,
    /// Opened when the machine may raise its denial.
    raise: tokio::sync::watch::Sender<bool>,
    /// The latest callback answer the runner gave.
    answered: tokio::sync::watch::Receiver<Option<String>>,
    /// Every batch the machine was granted, in order.
    grants: Arc<Mutex<Vec<common::ScriptedGrant>>>,
}

/// Report item `index` as `cairn-exec` reports this callback answer
/// (`execute_process_item_with_observer`). An approval reruns the item, which
/// for this command reproduces the outcome already in hand.
fn report_as_cairn_exec(
    mut outcome: cairn_common::executor_protocol::CellOutcome,
    index: usize,
    answer: &cairn_common::executor_protocol::RunnerCallbackResult,
) -> cairn_common::executor_protocol::CellOutcome {
    use cairn_common::executor_protocol::{
        CellOutcome, ProcessBatchItemOutcome, RunnerCallbackResult,
    };
    let CellOutcome::Completed { output, .. } = &mut outcome else {
        panic!("the batch did not complete: {outcome:?}");
    };
    let mut items: Vec<ProcessBatchItemOutcome> =
        serde_json::from_str(output).expect("a batch result carries its items");
    let item = &mut items[index];
    match answer {
        RunnerCallbackResult::Allowed => {}
        RunnerCallbackResult::Suspended => {
            item.body = EXECUTOR_SUSPENDED_BODY.into();
            item.succeeded = false;
            item.suspended = true;
            item.exit_code = None;
        }
        RunnerCallbackResult::Rejected { diagnostic }
        | RunnerCallbackResult::Failed { diagnostic } => {
            item.body = diagnostic.clone();
            item.succeeded = false;
            item.suspended = false;
            item.exit_code = None;
        }
        RunnerCallbackResult::Completed => {
            panic!("the runner answered a sandbox denial with Completed")
        }
    }
    *output = serde_json::to_string(&items).unwrap();
    outcome
}

/// An `ask`-fenced agent mid-turn on a warm recording process, whose turn
/// has recorded the `run` call. When `raises`, the machine raises a denial for
/// the guarded item of the first batch holding it, once `raise` opens.
async fn routed_crossing(raises: bool) -> RoutedCrossing {
    use cairn_common::executor_protocol::{
        CrossingAccess, CrossingRerun, RunnerCallback, SandboxDenial,
    };
    let mut agent = crate::mcp_run_execution_fixtures::agent_snapshot();
    agent.fence = Some(cairn_core::models::Fence::Ask);
    let (temp, db, orch, cwd) =
        crate::mcp_run_execution_fixtures::setup_with_agent(ROUTED_RUN, false, agent).await;
    let call = serde_json::json!({
        "toolUses": [{
            "id": ROUTED_CALL,
            "name": "mcp__cairn__run",
            "input": routed_batch(),
        }]
    })
    .to_string()
    .replace('\'', "''");
    db.execute_script(format!(
        "INSERT INTO sessions(id, job_id, status, backend_id, created_at, updated_at)
          VALUES ('{ROUTED_SESSION}','{ROUTED_JOB}','open','handle-1',1,1);
         UPDATE runs SET session_id = '{ROUTED_SESSION}' WHERE id = '{ROUTED_RUN}';
         INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
          VALUES ('{ROUTED_TURN}','{ROUTED_SESSION}','{ROUTED_RUN}','{ROUTED_JOB}',1,'running','initial',1,1);
         UPDATE jobs SET current_session_id = '{ROUTED_SESSION}', current_turn_id = '{ROUTED_TURN}'
          WHERE id = '{ROUTED_JOB}';
         INSERT INTO events(id, run_id, turn_id, sequence, timestamp, event_type, data, created_at)
          VALUES ('event-routed-call','{ROUTED_RUN}','{ROUTED_TURN}',0,1,'assistant','{call}',1);"
    ))
    .await
    .unwrap();
    let delivered =
        common::register_recording_process_for_job(&orch, ROUTED_RUN, ROUTED_SESSION, ROUTED_JOB);
    orch.process_state.begin_turn(ROUTED_RUN, ROUTED_TURN);

    let (raise, raise_rx) = tokio::sync::watch::channel(false);
    let (answer_tx, answered) = tokio::sync::watch::channel(None);
    let answer_tx = Arc::new(answer_tx);
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(raises));
    let grants = Arc::new(Mutex::new(Vec::new()));
    let (machine_orch, machine_cwd, machine_armed, machine_grants) =
        (orch.clone(), cwd.clone(), armed.clone(), grants.clone());
    common::attach_scripted_test_executor(
        &orch,
        Arc::new(move |grant: common::ScriptedGrant, outcome| {
            machine_grants.lock().unwrap().push(grant.clone());
            let guarded = grant
                .commands
                .iter()
                .position(|command| command.contains(GUARDED_COMMAND))
                .filter(|_| machine_armed.swap(false, std::sync::atomic::Ordering::SeqCst));
            let orch = machine_orch.clone();
            let cwd = machine_cwd.clone();
            let mut raise = raise_rx.clone();
            let answer_tx = answer_tx.clone();
            Box::pin(async move {
                let Some(index) = guarded else {
                    return outcome;
                };
                let stream_id = grant.stream_ids[index].clone();
                let _ = raise.wait_for(|open| *open).await;
                let answer = orch
                    .fleet
                    .handle_runner_callback(
                        &orch,
                        RunnerCallback::SandboxDenied {
                            runner_context_id: grant.runner_context_id,
                            stream_id: Some(stream_id),
                            command: GUARDED_COMMAND.into(),
                            cwd,
                            denial: SandboxDenial::Path(GUARDED_PATH.into()),
                            reported_denial: None,
                            rerun: Some(CrossingRerun::Widened {
                                access: CrossingAccess::Write,
                            }),
                        },
                    )
                    .await;
                let outcome = report_as_cairn_exec(outcome, index, &answer);
                answer_tx.send_replace(Some(format!("{answer:?}")));
                outcome
            })
        }),
    );
    RoutedCrossing {
        _temp: temp,
        db,
        orch,
        cwd,
        delivered,
        raise,
        answered,
        grants,
    }
}

impl RoutedCrossing {
    /// The batch's call, as the MCP transport delivers it.
    fn call(&self) -> tokio::task::JoinHandle<String> {
        let request =
            crate::mcp_run_execution_fixtures::request(&self.cwd, Some(ROUTED_RUN), routed_batch());
        self.dispatch(request)
    }

    fn dispatch(
        &self,
        request: cairn_core::internal::mcp::types::McpCallbackRequest,
    ) -> tokio::task::JoinHandle<String> {
        let orch = self.orch.clone();
        cairn_common::task::spawn(async move {
            cairn_core::internal::mcp::handlers::run::handle_run(&orch, &request).await
        })
    }

    async fn permissions(&self) -> Vec<(String, String, Option<String>)> {
        self.db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT id, status, tool_use_id FROM permission_requests
                             WHERE run_id = 'run-routed' ORDER BY created_at, rowid",
                            (),
                        )
                        .await?;
                    let mut permissions = Vec::new();
                    while let Some(row) = rows.next().await? {
                        permissions.push((row.text(0)?, row.text(1)?, row.opt_text(2)?));
                    }
                    Ok(permissions)
                })
            })
            .await
            .unwrap()
    }

    async fn permission(&self) -> Option<(String, String, Option<String>)> {
        self.permissions().await.into_iter().next()
    }

    /// The crossing's descriptor: the key a session grant is held under.
    async fn descriptor(&self) -> String {
        self.db
            .query_text(
                "SELECT json_extract(tool_input, '$.descriptor') FROM permission_requests
                 WHERE run_id = 'run-routed'",
                (),
            )
            .await
            .unwrap()
            .expect("the crossing names its descriptor")
    }

    /// `(status, response)` of the crossing's permission.
    async fn permission_response(&self) -> (String, Option<String>) {
        self.db
            .query_one(
                "SELECT status, response FROM permission_requests WHERE run_id = 'run-routed'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
    }

    /// `(state, resolution)` of the batch's outer wait, if it was held.
    async fn outer_wait(&self) -> Option<(String, Option<String>)> {
        self.db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT state, resolution_json FROM agent_waits
                             WHERE run_id = 'run-routed' AND tool_use_id = 'toolu-routed-run'",
                            (),
                        )
                        .await?;
                    rows.next()
                        .await?
                        .map(|row| Ok((row.text(0)?, row.opt_text(1)?)))
                        .transpose()
                })
            })
            .await
            .unwrap()
    }

    /// Every stored tool result for the batch's own call.
    async fn call_results(&self) -> Vec<String> {
        self.db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT data FROM events WHERE run_id = 'run-routed'
                             AND event_type = 'tool_result'
                             AND json_extract(data, '$.toolUseId') = 'toolu-routed-run'",
                            (),
                        )
                        .await?;
                    let mut results = Vec::new();
                    while let Some(row) = rows.next().await? {
                        results.push(row.text(0)?);
                    }
                    Ok(results)
                })
            })
            .await
            .unwrap()
    }

    /// `(id, state, start_reason, end_reason)` of every turn after the
    /// predecessor.
    async fn successors(&self) -> Vec<(String, String, String, Option<String>)> {
        self.db
            .read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT id, state, start_reason, end_reason FROM turns
                             WHERE job_id = 'job-run-routed' AND id != 'turn-routed'
                             ORDER BY sequence",
                            (),
                        )
                        .await?;
                    let mut turns = Vec::new();
                    while let Some(row) = rows.next().await? {
                        turns.push((row.text(0)?, row.text(1)?, row.text(2)?, row.opt_text(3)?));
                    }
                    Ok(turns)
                })
            })
            .await
            .unwrap()
    }

    /// Whether the job continued: the call has a result, a successor started,
    /// and the provider was prompted with `token`.
    async fn continued_with(&self, token: &str) -> bool {
        !self.call_results().await.is_empty()
            && self
                .successors()
                .await
                .iter()
                .any(|(_, state, _, _)| state != "pending" && state != "cancelled")
            && delivered_text(&self.delivered).contains(token)
    }

    /// The commands of every batch granted after the first.
    fn redispatched(&self) -> Vec<Vec<String>> {
        self.grants
            .lock()
            .unwrap()
            .iter()
            .skip(1)
            .map(|grant| grant.commands.clone())
            .collect()
    }

    /// The evidence a failed continuation assertion reports.
    async fn evidence(&self) -> String {
        format!(
            "results {:?}\nsuccessors {:?}\npermissions {:?}\nouter wait {:?}\n\
             redispatched {:?}\nprompt {:?}",
            self.call_results().await,
            self.successors().await,
            self.permissions().await,
            self.outer_wait().await,
            self.redispatched(),
            delivered_text(&self.delivered),
        )
    }
}

/// Wait in real time for `probe`, for at most `bound`.
async fn until_real<Fut: std::future::Future<Output = bool>>(
    bound: std::time::Duration,
    mut probe: impl FnMut() -> Fut,
) -> bool {
    let deadline = std::time::Instant::now() + bound;
    loop {
        if probe().await {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// Run `future` to completion on a paused clock without letting the clock
/// auto-advance: the runtime is never idle while it is polled.
async fn drive<T>(future: impl std::future::Future<Output = T>) -> T {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    tokio::pin!(future);
    loop {
        tokio::select! {
            biased;
            out = &mut future => return out,
            () = tokio::task::yield_now() => {}
        }
        assert!(
            std::time::Instant::now() < deadline,
            "a driven future did not finish"
        );
    }
}

/// Let the predecessor's park run: past the park grace on the paused clock.
async fn pass_park_grace() {
    tokio::time::advance(
        cairn_core::internal::orchestrator::lifecycle::SUSPEND_HANDOFF_GRACE
            + std::time::Duration::from_millis(1),
    )
    .await;
    for _ in 0..64 {
        drive(tokio::task::yield_now()).await;
    }
}

/// The operator's answer.
#[derive(Clone, Copy, Debug)]
enum Decision {
    Deny,
    AllowOnce,
    AllowSession,
}

impl Decision {
    fn answer(self) -> cairn_core::internal::mcp::handlers::permission::PermissionAnswer {
        use cairn_core::internal::mcp::handlers::permission::{
            PermissionAnswer, PermissionDecision, PermissionScope,
        };
        match self {
            Self::Deny => {
                PermissionAnswer::from_operator(PermissionDecision::Deny, operator_approval())
                    .with_note(DENIAL_NOTE)
            }
            Self::AllowOnce => {
                PermissionAnswer::from_operator(PermissionDecision::Allow, operator_approval())
                    .with_containment_scope(PermissionScope::Once)
            }
            Self::AllowSession => {
                PermissionAnswer::from_operator(PermissionDecision::Allow, operator_approval())
                    .with_containment_scope(PermissionScope::Session)
            }
        }
    }

    /// What the continued provider must be told.
    fn token(self) -> &'static str {
        match self {
            Self::Deny => DENIAL_NOTE,
            Self::AllowOnce | Self::AllowSession => GUARDED_OUTPUT,
        }
    }
}

/// Where the batch stands when the crossing is raised.
#[derive(Clone, Copy, Debug)]
enum Batch {
    /// Its call is still waiting inline.
    Unheld,
    /// Its call outlived its grace and is held by an outer wait.
    Held,
}

/// When the operator answers, relative to the relayed inline budget.
#[derive(Clone, Copy, Debug)]
enum Answered {
    /// After the budget, before the predecessor parks.
    DuringParkGrace,
    /// After the predecessor parked.
    AfterPark,
}

/// Hold the batch's call: let it outlive a one-millisecond grace so an outer
/// wait owns it, and return that reply.
async fn hold_the_call(crossing: &RoutedCrossing) -> String {
    std::env::set_var("CAIRN_RUN_GRACE_MS", "1");
    let call = crossing.call();
    let finished = until_real(std::time::Duration::from_secs(60), || {
        let finished = call.is_finished();
        async move { finished }
    })
    .await;
    std::env::remove_var("CAIRN_RUN_GRACE_MS");
    assert!(finished, "the held call never replied");
    let reply = crate::mcp_run_execution_fixtures::run_text(&call.await.unwrap());
    assert!(
        reply.contains(crate::mcp_run_execution_fixtures::DURABLE_SUSPEND),
        "the batch outlived its grace and was held: {reply}"
    );
    assert_eq!(
        crossing.outer_wait().await.map(|wait| wait.0).as_deref(),
        Some("pending"),
        "an outer wait holds the batch's call"
    );
    reply
}

/// Raise the crossing on `batch`, let its relayed inline budget expire on a
/// paused clock, and return once the batch has settled on the suspension.
async fn suspend_on_crossing(crossing: &RoutedCrossing, batch: Batch) {
    let call = match batch {
        Batch::Unheld => {
            crossing.raise.send_replace(true);
            Some(crossing.call())
        }
        Batch::Held => {
            hold_the_call(crossing).await;
            crossing.raise.send_replace(true);
            None
        }
    };
    assert!(
        until_real(std::time::Duration::from_secs(60), || async {
            crossing.permission().await.is_some()
        })
        .await,
        "the crossing raised no permission: {}",
        crossing.evidence().await
    );
    let (_, status, tool_use_id) = crossing.permission().await.unwrap();
    assert_eq!(status, "pending");
    assert_eq!(
        tool_use_id.as_deref(),
        Some(ROUTED_CALL),
        "the permission is raised against the batch's own call"
    );
    if call.is_none() {
        assert_eq!(
            crossing.outer_wait().await,
            Some((
                "resolved".to_string(),
                Some(r#"{"outcome":"transferred_to_inner_wait"}"#.to_string())
            )),
            "the permission took the call over from the outer wait"
        );
    }

    tokio::time::pause();
    tokio::time::advance(
        cairn_common::callback_contract::RELAYED_FENCE_WAIT_BUDGET
            + std::time::Duration::from_millis(1),
    )
    .await;
    let mut answered = crossing.answered.clone();
    drive(answered.wait_for(Option::is_some)).await.unwrap();
    assert_eq!(
        crossing.answered.borrow().as_deref(),
        Some("Suspended"),
        "the unanswered crossing hands the item back suspended"
    );
    if let Some(call) = call {
        let reply = drive(call).await.unwrap();
        assert!(
            !reply.contains(DENIAL_NOTE)
                && !reply.contains(EXECUTOR_SUSPENDED_BODY)
                && !reply.contains(SIBLING_OUTPUT),
            "the suspension is transport control, not a result: {reply}"
        );
    }
}

/// The batch suspended on its own crossing and the operator answered it.
/// The original call gets exactly one result and the job continues into one
/// started successor whose prompt carries it. An approval reruns only the
/// approved item; its sibling already ran.
async fn assert_routed_answer_continues(batch: Batch, answered: Answered, decision: Decision) {
    use cairn_core::internal::mcp::handlers::permission::resolve_permission_request;
    let label = format!("{batch:?}/{answered:?}/{decision:?}");
    let crossing = routed_crossing(true).await;
    suspend_on_crossing(&crossing, batch).await;
    if matches!(answered, Answered::AfterPark) {
        pass_park_grace().await;
    }
    assert!(
        crossing.call_results().await.is_empty(),
        "{label}: nothing has answered the call before the operator"
    );

    let (request_id, _, _) = crossing.permission().await.unwrap();
    let outcome = drive(resolve_permission_request(
        &crossing.orch,
        &request_id,
        decision.answer(),
    ))
    .await
    .expect("the operator's answer resolves");
    assert!(!outcome.duplicate, "{label}: {outcome:?}");
    if matches!(answered, Answered::DuringParkGrace) {
        pass_park_grace().await;
    }
    tokio::time::resume();

    let continued = until_real(std::time::Duration::from_secs(30), || {
        crossing.continued_with(decision.token())
    })
    .await;
    assert!(
        continued,
        "{label}: the answer must give the original call its result and start its \
         successor:\n{}",
        crossing.evidence().await
    );
    // Settle anything still in flight before counting.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let results = crossing.call_results().await;
    let evidence = crossing.evidence().await;
    assert_eq!(results.len(), 1, "{label}: one result:\n{evidence}");
    assert!(
        results[0].contains(decision.token()) && !results[0].contains(EXECUTOR_SUSPENDED_BODY),
        "{label}: the result is the answer's, never the suspension:\n{evidence}"
    );
    let started: Vec<_> = crossing
        .successors()
        .await
        .into_iter()
        .filter(|(_, state, _, _)| state != "pending" && state != "cancelled")
        .collect();
    assert_eq!(
        started.len(),
        1,
        "{label}: one started successor:\n{evidence}"
    );
    assert!(
        stranded_running_turns(&crossing.orch, &crossing.db)
            .await
            .is_empty(),
        "{label}: no running turn is left unserved:\n{evidence}"
    );
    let redispatched = crossing.redispatched();
    match decision {
        Decision::Deny => assert!(
            redispatched.is_empty(),
            "{label}: a denial dispatches nothing:\n{evidence}"
        ),
        Decision::AllowOnce | Decision::AllowSession => {
            assert_eq!(
                redispatched.len(),
                1,
                "{label}: an approval reruns once:\n{evidence}"
            );
            assert!(
                redispatched[0]
                    .iter()
                    .all(|command| !command.contains(SIBLING_COMMAND)),
                "{label}: the rerun repeats only the approved item, never its sibling:\n{evidence}"
            );
        }
    }
    let descriptor = crossing.descriptor().await;
    let grants = &crossing.orch.containment_grants;
    assert_eq!(
        grants.session_holds_crossing(ROUTED_SESSION, &descriptor),
        matches!(decision, Decision::AllowSession),
        "{label}: only a session approval leaves {descriptor} granted to the run's session"
    );
    assert!(
        !grants.session_holds_crossing("session-other", &descriptor),
        "{label}: no other session holds the grant"
    );
}

/// An inline denial is the batch's own result. The live provider adopts
/// the logical successor without a park or a separate continuation prompt.
#[tokio::test]
async fn a_routed_crossing_denied_inline_is_the_batchs_own_result() {
    use cairn_core::internal::mcp::handlers::permission::resolve_permission_request;
    let crossing = routed_crossing(true).await;
    crossing.raise.send_replace(true);
    let call = crossing.call();
    assert!(
        until_real(std::time::Duration::from_secs(60), || async {
            crossing.permission().await.is_some()
        })
        .await,
        "the crossing raised no permission: {}",
        crossing.evidence().await
    );
    let (request_id, _, tool_use_id) = crossing.permission().await.unwrap();
    assert_eq!(tool_use_id.as_deref(), Some(ROUTED_CALL));
    resolve_permission_request(&crossing.orch, &request_id, Decision::Deny.answer())
        .await
        .expect("the operator's denial resolves");

    let reply = crate::mcp_run_execution_fixtures::run_text(&call.await.unwrap());
    assert!(
        reply.contains(DENIAL_NOTE) && reply.contains(SIBLING_OUTPUT),
        "the denial answers the call inline beside its sibling's output: {reply}"
    );
    assert!(
        crossing
            .answered
            .borrow()
            .as_deref()
            .is_some_and(|answer| answer.starts_with("Rejected")),
        "{:?}",
        crossing.answered.borrow()
    );
    let successors = crossing.successors().await;
    let [(id, state, reason, end)] = successors.as_slice() else {
        panic!("expected one inline accounting successor: {successors:?}");
    };
    assert_eq!(state, "running");
    assert_eq!(reason, "permission_response");
    assert!(end.is_none());
    assert_eq!(
        crossing
            .orch
            .process_state
            .get_current_turn_id(ROUTED_RUN)
            .as_deref(),
        Some(id.as_str())
    );
    assert!(delivered_text(&crossing.delivered).is_empty());
    assert!(crossing.call_results().await.is_empty());
    assert!(crossing.redispatched().is_empty());
}

/// Control without any crossing: a held batch that finishes is delivered by
/// its outer wait, once, into one started successor.
#[tokio::test]
async fn a_held_routed_batch_without_a_crossing_is_delivered_once() {
    let crossing = routed_crossing(false).await;
    hold_the_call(&crossing).await;
    let continued = until_real(std::time::Duration::from_secs(60), || {
        crossing.continued_with(SIBLING_OUTPUT)
    })
    .await;
    assert!(
        continued,
        "the held batch's result must be delivered:\n{}",
        crossing.evidence().await
    );
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    let results = crossing.call_results().await;
    let evidence = crossing.evidence().await;
    assert_eq!(results.len(), 1, "{evidence}");
    assert!(
        results[0].contains(GUARDED_OUTPUT) && results[0].contains(SIBLING_OUTPUT),
        "{evidence}"
    );
    assert!(crossing.permissions().await.is_empty(), "{evidence}");
    assert!(crossing.redispatched().is_empty(), "{evidence}");
}

/// How the operator's Stop and answer meet inside the predecessor's park grace.
#[derive(Clone, Copy, Debug)]
enum StopRace {
    /// Stop, then a late denial.
    StopThenAnswer,
    /// An approval is accepted, then Stop.
    AnswerThenStop,
}

/// Advance the paused clock by `total` in small steps, driving between them.
async fn settle_paused(total: std::time::Duration) {
    let step = std::time::Duration::from_millis(50);
    let mut advanced = std::time::Duration::ZERO;
    while advanced < total {
        tokio::time::advance(step).await;
        advanced += step;
        for _ in 0..16 {
            drive(tokio::task::yield_now()).await;
        }
    }
}

/// The operator stops the asking run inside its predecessor's park grace.
/// Nothing resumes: no successor starts or is left pending, the provider is
/// not prompted, nothing is re-dispatched and no grant is left behind.
async fn assert_stop_racing_park_grace(race: StopRace) {
    use cairn_core::internal::mcp::handlers::permission::resolve_permission_request;
    use cairn_core::internal::orchestrator::lifecycle::{operator_stop_run, StopOrigin};
    let crossing = routed_crossing(true).await;
    suspend_on_crossing(&crossing, Batch::Unheld).await;
    let (request_id, _, _) = crossing.permission().await.unwrap();
    let stop = || {
        operator_stop_run(&crossing.orch, ROUTED_RUN, StopOrigin::StopButton)
            .expect("the operator's stop")
    };
    let decision = match race {
        StopRace::StopThenAnswer => Decision::Deny,
        StopRace::AnswerThenStop => Decision::AllowOnce,
    };
    if matches!(race, StopRace::StopThenAnswer) {
        stop();
    }
    let answer = drive(resolve_permission_request(
        &crossing.orch,
        &request_id,
        decision.answer(),
    ))
    .await;
    if matches!(race, StopRace::AnswerThenStop) {
        stop();
    }
    pass_park_grace().await;
    settle_paused(std::time::Duration::from_secs(2)).await;

    let evidence = format!("{race:?}: answer {answer:?}\n{}", crossing.evidence().await);
    let (status, response) = crossing.permission_response().await;
    match race {
        StopRace::StopThenAnswer => {
            assert_eq!(status, "withdrawn", "{evidence}");
            assert!(
                response
                    .as_deref()
                    .is_some_and(|response| response.contains(r#""cause":"operator_stop""#)),
                "the withdrawal names the operator's stop: {response:?}\n{evidence}"
            );
        }
        StopRace::AnswerThenStop => {
            assert!(answer.is_ok(), "the accepted answer stands:\n{evidence}");
            assert_eq!(status, "allowed", "{evidence}");
        }
    }
    for (id, state, _, end_reason) in crossing.successors().await {
        assert!(
            state == "cancelled" && end_reason.is_some(),
            "successor {id} must be settled with its reason, not started or left \
             pending:\n{evidence}"
        );
    }
    assert!(
        crossing.call_results().await.is_empty()
            && !delivered_text(&crossing.delivered).contains(decision.token()),
        "the stopped provider is not answered:\n{evidence}"
    );
    assert!(
        crossing.redispatched().is_empty(),
        "nothing is executed:\n{evidence}"
    );
    assert!(
        !crossing
            .orch
            .containment_grants
            .session_holds_crossing(ROUTED_SESSION, &crossing.descriptor().await),
        "no grant outlives the stop:\n{evidence}"
    );
}

#[tokio::test]
async fn a_stop_in_park_grace_withdraws_the_crossing_before_a_late_answer() {
    assert_stop_racing_park_grace(StopRace::StopThenAnswer).await;
}

#[tokio::test]
async fn a_stop_after_an_approval_in_park_grace_executes_and_starts_nothing() {
    assert_stop_racing_park_grace(StopRace::AnswerThenStop).await;
}

#[tokio::test]
async fn a_routed_crossing_approved_for_the_session_during_park_grace_reruns_only_its_item() {
    assert_routed_answer_continues(
        Batch::Unheld,
        Answered::DuringParkGrace,
        Decision::AllowSession,
    )
    .await;
}

#[tokio::test]
async fn a_routed_crossing_denied_during_park_grace_continues_the_original_call() {
    assert_routed_answer_continues(Batch::Unheld, Answered::DuringParkGrace, Decision::Deny).await;
}

#[tokio::test]
async fn a_routed_crossing_denied_after_the_park_continues_the_original_call() {
    assert_routed_answer_continues(Batch::Unheld, Answered::AfterPark, Decision::Deny).await;
}

#[tokio::test]
async fn a_held_routed_crossing_denied_during_park_grace_continues_the_original_call() {
    assert_routed_answer_continues(Batch::Held, Answered::DuringParkGrace, Decision::Deny).await;
}

#[tokio::test]
async fn a_held_routed_crossing_denied_after_the_park_continues_the_original_call() {
    assert_routed_answer_continues(Batch::Held, Answered::AfterPark, Decision::Deny).await;
}

#[tokio::test]
async fn a_routed_crossing_approved_once_during_park_grace_reruns_only_its_item() {
    assert_routed_answer_continues(
        Batch::Unheld,
        Answered::DuringParkGrace,
        Decision::AllowOnce,
    )
    .await;
}

#[tokio::test]
async fn a_held_routed_crossing_approved_once_after_the_park_reruns_only_its_item() {
    assert_routed_answer_continues(Batch::Held, Answered::AfterPark, Decision::AllowOnce).await;
}
