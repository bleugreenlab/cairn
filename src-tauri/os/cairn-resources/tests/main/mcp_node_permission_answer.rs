use crate::common;

use std::path::Path;
use std::sync::Arc;

use crate::common::orchestrator;
use cairn_core::internal::mcp::handlers::fence::{raise_fence, Crossing, FenceDecision};
use cairn_core::internal::mcp::handlers::write::handle_write;
use cairn_core::internal::mcp::types::McpCallbackRequest;
use cairn_core::internal::storage::{LocalDb, RowExt};
use cairn_core::models::{ExecutionSnapshot, Fence};
use cairn_db::turso::params;
use serde_json::json;

/// A fence-crossing `tool_input` an agent may answer. `descriptor` is the
/// session-grant key; `request` is the originating verb, embedded for resume, a
/// `read` so that re-dispatching it here is harmless.
fn crossing_tool_input() -> String {
    json!({
        "kind": "shell_path_crossing",
        "verb": "read",
        "descriptor": "/etc/hosts",
        "summary": "the sandbox refused a write to /etc/hosts",
        "request": {
            "cwd": "/wt",
            "run_id": "run-1",
            "tool": "read",
            "payload": { "path": "file:/etc/hosts" },
            "tool_use_id": "toolu-perm"
        }
    })
    .to_string()
}

/// Ask requires an existing exact session grant; it does not itself authorize
/// a parent to allow its child's crossing.
fn permission_snapshot(project_id: &str, issue_id: Option<&str>) -> String {
    let snapshot: ExecutionSnapshot = serde_json::from_value(json!({
        "recipe": {
            "id": "recipe-1",
            "name": "Permission answer test",
            "trigger": "manual",
            "nodes": [],
            "edges": []
        },
        "agents": {
            "permission-agent": {
                "id": "permission-agent",
                "name": "Permission test agent",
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
            "issueId": issue_id,
            "triggerType": "manual"
        },
        "createdAt": 1
    }))
    .unwrap();
    snapshot.to_json().unwrap()
}

/// Insert a node fixture with one pending fence permission request. The request
/// has no `turn_id`, so resolving it does not create a successor turn or resume
/// a (nonexistent) process — keeping the test to the resolution semantics.
async fn insert_permission_fixture(db: &LocalDb) {
    let project_id = common::create_project(db, "tpa").await;
    insert_builder_node(db, &project_id, Filing::default()).await;
}

/// How `issue-1` was filed: its parent edge and creating job, written in the
/// issue's own INSERT as a real filing writes them. The parent rows must
/// therefore exist first.
#[derive(Clone, Copy, Default)]
struct Filing {
    parent_issue: Option<&'static str>,
    parent_thread: Option<&'static str>,
    creator_job: Option<&'static str>,
}

fn sql_text(value: Option<&str>) -> String {
    value.map_or_else(|| "NULL".to_string(), |value| format!("'{value}'"))
}

/// `issue-1` as filed by `filing`, with its running `builder` node and one
/// pending crossing at `perm-1`.
async fn insert_builder_node(db: &LocalDb, project_id: &str, filing: Filing) {
    let project_id = project_id.to_string();
    let snapshot = permission_snapshot(&project_id, Some("issue-1"));
    let tool_input = crossing_tool_input();
    let insert_issue = format!(
        "INSERT INTO issues(id, project_id, number, title, status, attention, parent_issue_id, parent_thread_id, parent_job_id, created_at, updated_at)
         VALUES ('issue-1', ?1, 1, 'Permission answer test', 'active', 'needs_input', {}, {}, {}, 1, 1)",
        sql_text(filing.parent_issue),
        sql_text(filing.parent_thread),
        sql_text(filing.creator_job),
    );
    db.write(|conn| {
        let project_id = project_id.clone();
        let snapshot = snapshot.clone();
        let tool_input = tool_input.clone();
        let insert_issue = insert_issue.clone();
        Box::pin(async move {
            conn.execute(insert_issue.as_str(), params![project_id.as_str()])
                .await?;
            conn.execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
                 VALUES ('exec-1', 'recipe-1', 'issue-1', ?1, 'running', 1, 1, ?2, 'manual')",
                params![project_id.as_str(), snapshot.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, issue_id, project_id, agent_config_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
                 VALUES ('job-1', 'exec-1', 'issue-1', ?1, 'permission-agent', 'builder', 'running', 'session-1', 'builder', 1, 1)",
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
                 VALUES ('run-1', ?1, 'issue-1', 'job-1', 'live', 'session-1', 1, 1, 'resume')",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, uri_segment)
                 VALUES ('perm-row-1', 'run-1', 'job-1', 'toolu-perm', 'read', ?1, 'pending', 1, 'perm-1')",
                params![tool_input.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

/// The node fixture plus a sub-agent task `write-scripts` beneath `builder`,
/// whose own run holds a pending crossing at `perm-1` — the same segment the
/// node's request carries, so an answer that resolved the wrong owner would
/// show up as the node's request changing instead.
async fn insert_task_permission_fixture(db: &LocalDb) {
    insert_permission_fixture(db).await;
    let tool_input = crossing_tool_input();
    db.write(|conn| {
        let tool_input = tool_input.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO jobs(id, execution_id, issue_id, project_id, parent_job_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
                 SELECT 'job-task', 'exec-1', 'issue-1', project_id, 'job-1', 'Build', 'running', 'session-task', 'write-scripts', 2, 2
                 FROM jobs WHERE id = 'job-1'",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                 VALUES ('session-task', 'job-task', 'active', 2, 2)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO runs(id, project_id, issue_id, job_id, status, session_id, created_at, updated_at, start_mode)
                 SELECT 'run-task', project_id, 'issue-1', 'job-task', 'live', 'session-task', 2, 2, 'resume'
                 FROM jobs WHERE id = 'job-1'",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, uri_segment)
                 VALUES ('perm-row-task', 'run-task', 'job-task', 'toolu-task', 'read', ?1, 'pending', 2, 'perm-1')",
                params![tool_input.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

/// A thread `design` that has actually run (session job with no issue, the
/// reserved `thread` segment, no parent) with a task `probe` beneath its
/// session, whose run holds a pending crossing at `perm-1`.
async fn insert_thread_task_permission_fixture(db: &LocalDb) {
    let project_id = common::create_project(db, "tpt").await;
    let snapshot = permission_snapshot(&project_id, None);
    let tool_input = crossing_tool_input();
    db.write(|conn| {
        let project_id = project_id.clone();
        let snapshot = snapshot.clone();
        let tool_input = tool_input.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
                 VALUES ('thread-1', ?1, 'design', 'active', 'needs_input', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO executions(id, recipe_id, project_id, status, started_at, snapshot)
                 VALUES ('host-exec-1', 'host-thread-job-1', ?1, 'running', 1, ?2)",
                params![project_id.as_str(), snapshot.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, thread_id, project_id, agent_config_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
                 VALUES ('thread-job-1', 'host-exec-1', 'thread-1', ?1, 'permission-agent', 'Thread', 'running', 'thread-session-1', 'thread', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                 VALUES ('thread-session-1', 'thread-job-1', 'active', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at, start_mode)
                 VALUES ('run-t1', ?1, 'thread-job-1', 'live', 'thread-session-1', 1, 1, 'resume')",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, thread_id, project_id, parent_job_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
                 VALUES ('thread-task-job', 'host-exec-1', 'thread-1', ?1, 'thread-job-1', 'Explore', 'running', 'thread-task-session', 'probe', 2, 2)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                 VALUES ('thread-task-session', 'thread-task-job', 'active', 2, 2)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at, start_mode)
                 VALUES ('run-probe', ?1, 'thread-task-job', 'live', 'thread-task-session', 2, 2, 'resume')",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, uri_segment)
                 VALUES ('perm-row-thread-task', 'run-probe', 'thread-task-job', 'toolu-probe', 'read', ?1, 'pending', 2, 'perm-1')",
                params![tool_input.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

fn change_request(payload: serde_json::Value) -> McpCallbackRequest {
    change_request_as("run-1", payload)
}

fn change_request_as(run_id: &str, payload: serde_json::Value) -> McpCallbackRequest {
    McpCallbackRequest {
        callback_id: None,
        answer_bound_ms: None,
        thread_id: None,
        cwd: String::new(),
        run_id: Some(run_id.to_string()),
        tool: "write".to_string(),
        payload,
        tool_use_id: None,
        origin: None,
    }
}

async fn perm_status(db: &LocalDb) -> Option<String> {
    perm_status_of(db, "perm-row-1").await
}

async fn perm_status_of(db: &LocalDb, id: &str) -> Option<String> {
    let id = id.to_string();
    db.read(move |conn| {
        let id = id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT status FROM permission_requests WHERE id = ?1",
                    params![id.as_str()],
                )
                .await?;
            rows.next().await?.map(|row| row.opt_text(0)).transpose()
        })
    })
    .await
    .unwrap()
    .flatten()
}

async fn permission_request_count(db: &LocalDb) -> i64 {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query("SELECT COUNT(*) FROM permission_requests", ())
                .await?;
            Ok(rows
                .next()
                .await?
                .and_then(|row| row.i64(0).ok())
                .unwrap_or(0))
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn node_permission_patch_self_deny_is_refused() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_permission_fixture(&db).await;
    let orch = orchestrator(&temp, db.clone());

    let target = "cairn://p/tpa/1/1/builder/permissions/perm-1";
    handle_write(
        &orch,
        &change_request(json!({
            "changes": [{"target": target, "mode": "patch", "payload": {"decision": "deny"}}]
        })),
    )
    .await;
    assert_pending_without_resolution(&db, "perm-row-1").await;
    assert!(
        orch.containment_grants.is_empty(),
        "deny must not record a grant"
    );
}

/// A sub-agent task's job has a parent, so it is not addressable as a node: its
/// permission must resolve through the parent node AND the task. Answering by
/// the task segment alone failed with `node tpa/1/1/write-scripts not found`,
/// leaving the task's batch blocked on a prompt nobody could answer.
#[tokio::test]
async fn task_permission_patch_allow_resolves_the_tasks_request() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_task_permission_fixture(&db).await;
    let orch = orchestrator(&temp, db.clone());
    let mut read = change_request(json!({}));
    read.tool = "read".into();
    let uri = "cairn://p/tpa/1/1/builder/task/write-scripts/permissions/perm-1";
    let card = orch.resources().read_resource(&orch, &read, uri).await;
    assert!(card.contains("[answer permission]"), "{card}");
    assert!(
        !card.contains("Only the operator can allow this request."),
        "{card}"
    );

    // The answering builder's own session holds the crossing it delegates.
    orch.containment_grants
        .grant_crossing("session-1", "/etc/hosts");

    handle_write(
        &orch,
        &change_request(json!({
            "changes": [{
                "target": uri,
                "mode": "patch",
                "payload": {"decision": "allow", "scope": "session"}
            }]
        })),
    )
    .await;
    assert_eq!(
        perm_status_of(&db, "perm-row-task").await.as_deref(),
        Some("allowed")
    );
    assert_eq!(
        perm_status(&db).await.as_deref(),
        Some("pending"),
        "answering the task's perm-1 must not touch the parent node's perm-1"
    );
}

/// A thread-hosted task's permission URI normalizes onto the reserved
/// `(0, 0, thread)` coordinate; it resolves through the thread's session to the
/// task beneath it, exactly as an issue-hosted task resolves through its node.
#[tokio::test]
async fn thread_task_permission_patch_resolves_the_tasks_request() {
    for (decision, expected) in [("allow", "allowed"), ("deny", "denied")] {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        insert_thread_task_permission_fixture(&db).await;
        let orch = orchestrator(&temp, db.clone());
        orch.containment_grants
            .grant_crossing("thread-session-1", "/etc/hosts");

        handle_write(
            &orch,
            &change_request_as(
                "run-t1",
                json!({
                    "changes": [{
                        "target": "cairn://p/tpt/design/task/probe/permissions/perm-1",
                        "mode": "patch",
                        "payload": {"decision": decision}
                    }]
                }),
            ),
        )
        .await;
        assert_eq!(
            perm_status_of(&db, "perm-row-thread-task").await.as_deref(),
            Some(expected),
            "{decision}"
        );
        assert_eq!(
            thread_attention(&db).await.as_deref(),
            Some("none"),
            "{decision}: answering the thread's last pending request must clear its attention"
        );
    }
}

async fn thread_attention(db: &LocalDb) -> Option<String> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query("SELECT attention FROM threads WHERE id = 'thread-1'", ())
                .await?;
            rows.next().await?.map(|row| row.text(0)).transpose()
        })
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn case_colliding_project_keys_make_permission_identity_ambiguous() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_permission_fixture(&db).await;
    common::create_project(&db, "TPA").await;
    let orch = orchestrator(&temp, db.clone());

    handle_write(
        &orch,
        &change_request(json!({
            "changes": [{
                "target": "cairn://p/tpa/1/1/builder/permissions/perm-1",
                "mode": "patch",
                "payload": {"decision": "deny"}
            }]
        })),
    )
    .await;

    assert_eq!(
        perm_status(&db).await.as_deref(),
        Some("pending"),
        "an ambiguous project identity must not answer either project's permission"
    );
}

#[tokio::test]
async fn raise_fence_honors_policy_and_session_grant() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_permission_fixture(&db).await;
    let orch = orchestrator(&temp, db.clone());
    let filed = permission_request_count(&db).await;

    let request = McpCallbackRequest {
        answer_bound_ms: None,
        thread_id: None,
        cwd: "/wt".to_string(),
        run_id: Some("run-1".to_string()),
        tool: "read".to_string(),
        payload: json!({"path": "file:/outside"}),
        tool_use_id: Some("toolu-x".to_string()),
        origin: None,
        callback_id: None,
    };

    // Allow / Deny short-circuit without touching the DB.
    assert!(matches!(
        raise_fence(
            &orch,
            "run-1",
            Fence::Allow,
            &request,
            Crossing::read_denied(Path::new("/outside"))
        )
        .await,
        FenceDecision::Allow
    ));
    assert!(matches!(
        raise_fence(
            &orch,
            "run-1",
            Fence::Deny,
            &request,
            Crossing::read_denied(Path::new("/outside"))
        )
        .await,
        FenceDecision::Deny(_)
    ));

    // A grant the run's own session holds for the descriptor short-circuits
    // Ask to Allow with no permission_requests row inserted (no suspend).
    orch.containment_grants.grant_crossing(
        "session-1",
        &Crossing::read_denied(Path::new("/outside")).descriptor,
    );
    assert!(matches!(
        raise_fence(
            &orch,
            "run-1",
            Fence::Ask,
            &request,
            Crossing::read_denied(Path::new("/outside"))
        )
        .await,
        FenceDecision::Allow
    ));
    assert_eq!(
        permission_request_count(&db).await,
        filed,
        "a granted crossing must not insert a permission request"
    );
}

// ============================================================================
// Authority prompts are not agent-answerable
// ============================================================================

/// An authority `tool_input`, as `raise_authority` stores it: a normalized
/// scope, the concrete mutation, and the resultant configuration identity. It
/// carries no `descriptor`, which is what keeps it from ever parsing as a fence
/// crossing.
fn authority_tool_input() -> String {
    json!({
        "kind": "authority_request",
        "verb": "write",
        "authority": {
            "scope": {
                "place": {
                    "place": "tool",
                    "workspace_id": "default",
                    "kind": "mcp_server",
                    "canonical_name": "linear"
                },
                "action": "write"
            },
            "mutation": "create",
            "summary": "install workspace MCP server 'linear'",
            "facts": {
                "mcp_config": {
                    "algorithm": "sha256",
                    "encoding_version": 1,
                    "digest": "fixture-digest"
                }
            }
        },
        "reason": "workspace_tool_capability",
        "principal": {
            "node_uri": "cairn://p/tpa/1/1/builder",
            "run_id": "run-1",
            "agent_id": "build"
        },
        "audience": {"workspace_id": "default"},
        "request": {
            "cwd": "/wt",
            "run_id": "run-1",
            "tool": "write",
            "payload": {},
            "tool_use_id": "toolu-perm"
        }
    })
    .to_string()
}

async fn make_request_an_authority_prompt(db: &LocalDb) {
    let tool_input = authority_tool_input();
    db.write(|conn| {
        let tool_input = tool_input.clone();
        Box::pin(async move {
            conn.execute(
                "UPDATE permission_requests SET tool_input = ?1, tool_name = 'write' \
                 WHERE id = 'perm-row-1'",
                params![tool_input.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn grant_count(db: &LocalDb) -> i64 {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query("SELECT COUNT(*) FROM authority_grants", ())
                .await?;
            Ok(rows
                .next()
                .await?
                .and_then(|row| row.i64(0).ok())
                .unwrap_or(0))
        })
    })
    .await
    .unwrap()
}

/// Even a legitimate ancestor cannot mint authority grants at any lifetime.
/// The refusal must leave the prompt pending for the operator.
#[tokio::test]
async fn an_agent_cannot_approve_an_authority_prompt_at_any_lifetime() {
    for lifetime in ["once", "turn", "session", "standing"] {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        // Filed by the thread, so the thread is a legitimate ancestor and the
        // refusal is about authority issuance, not lineage.
        insert_filed_permission_fixture(&db, None, THREAD_FILED).await;
        make_request_an_authority_prompt(&db).await;
        let orch = orchestrator(&temp, db.clone());

        handle_write(
            &orch,
            &change_request_as(
                "run-other",
                permission_patch(
                    "cairn://p/tpa/1/1/builder/permissions/perm-1",
                    json!({"decision": "allow", "lifetime": lifetime}),
                ),
            ),
        )
        .await;

        assert_pending_without_resolution(&db, "perm-row-1").await;
        assert_eq!(
            grant_count(&db).await,
            0,
            "lifetime {lifetime}: no grant may be minted"
        );
    }
}

/// Self-denial is not authority to resolve a request: it remains pending for
/// an authenticated ancestor or the operator.
#[tokio::test]
async fn an_agent_cannot_resolve_its_own_authority_prompt_by_denying() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_permission_fixture(&db).await;
    make_request_an_authority_prompt(&db).await;
    let orch = orchestrator(&temp, db.clone());

    handle_write(
        &orch,
        &change_request(json!({
            "changes": [{
                "target": "cairn://p/tpa/1/1/builder/permissions/perm-1",
                "mode": "patch",
                "payload": {"decision": "deny"}
            }]
        })),
    )
    .await;

    assert_pending_without_resolution(&db, "perm-row-1").await;
    assert_eq!(grant_count(&db).await, 0);
}

fn permission_patch(target: &str, payload: serde_json::Value) -> serde_json::Value {
    json!({"changes": [{"target": target, "mode": "patch", "payload": payload}]})
}

async fn fixture_sql(db: &LocalDb, sql: &str) {
    let sql = sql.to_string();
    db.write(move |conn| {
        let sql = sql.clone();
        Box::pin(async move {
            for statement in sql.split(';').filter(|s| !s.trim().is_empty()) {
                conn.execute(statement, ()).await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();
}

async fn assert_pending_without_resolution(db: &LocalDb, request_id: &str) {
    assert_eq!(
        perm_status_of(db, request_id).await.as_deref(),
        Some("pending")
    );
    assert_eq!(
        db.query_opt_text(
            "SELECT CAST(COUNT(*) AS TEXT) FROM channel_ask_resolution WHERE action_ref = ?1",
            params![request_id],
        )
        .await
        .unwrap()
        .as_deref(),
        Some("0"),
        "a refused answer must not claim the ask-resolution gate",
    );
    assert_eq!(
        db.query_opt_text(
            "SELECT resolution_actor FROM permission_requests WHERE id = ?1",
            params![request_id],
        )
        .await
        .unwrap(),
        None,
        "a refused answer must not leave resolution attribution",
    );
}

async fn assert_resolution_actor(db: &LocalDb, request_id: &str, node: &str, run_id: &str) {
    let actor = db
        .query_opt_text(
            "SELECT resolution_actor FROM permission_requests WHERE id = ?1",
            params![request_id],
        )
        .await
        .unwrap()
        .expect("resolved permission must have an actor");
    let principal: cairn_common::identity::PrincipalRef = serde_json::from_str(&actor).unwrap();
    assert_eq!(
        principal,
        cairn_common::identity::PrincipalRef::Agent {
            node: node.to_string(),
            run_id: Some(run_id.to_string()),
        }
    );
    let winner = db
        .query_opt_text(
            "SELECT winner_actor FROM channel_ask_resolution WHERE action_ref = ?1",
            params![request_id],
        )
        .await
        .unwrap();
    assert_eq!(winner.as_deref(), Some(actor.as_str()));
}

/// A separate thread session in the same project does not inherit any authority
/// over the builder or its tasks.
async fn insert_unrelated_thread(db: &LocalDb) {
    let project_id = db
        .query_opt_text("SELECT project_id FROM issues WHERE id = 'issue-1'", ())
        .await
        .unwrap()
        .unwrap();
    insert_unrelated_thread_in(db, &project_id).await;
}

/// Thread `other` (home `cairn://p/tpa/other`) with its session job in its own
/// issue-less host execution, so it can exist before `issue-1` and be named as
/// `issue-1`'s filing parent. Its agent holds an `ask` fence.
async fn insert_unrelated_thread_in(db: &LocalDb, project_id: &str) {
    let project_id = project_id.to_string();
    let snapshot = permission_snapshot(&project_id, None);
    db.write(|conn| {
        let project_id = project_id.clone();
        let snapshot = snapshot.clone();
        Box::pin(async move {
            conn.execute(
                "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
                 VALUES ('other-thread', ?1, 'other', 'active', 'idle', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO executions(id, recipe_id, project_id, status, started_at, snapshot)
                 VALUES ('other-exec', 'host-other-job', ?1, 'running', 1, ?2)",
                params![project_id.as_str(), snapshot.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, project_id, thread_id, agent_config_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
                 VALUES ('other-job', 'other-exec', ?1, 'other-thread', 'permission-agent', 'Thread', 'running', 'other-session', 'thread', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                 VALUES ('other-session', 'other-job', 'active', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at, start_mode)
                 VALUES ('run-other', ?1, 'other-job', 'live', 'other-session', 1, 1, 'resume')",
                params![project_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

/// Issue `tpa/2` (`parent-issue`), routed under thread `other`, with a running
/// builder `parent-job` / `run-parent` (home `cairn://p/tpa/2/1/builder`).
/// `thread_filed` records, at INSERT, that the thread filed it.
async fn insert_parent_issue(db: &LocalDb, project_id: &str, thread_filed: bool) {
    let project_id = project_id.to_string();
    let snapshot = permission_snapshot(&project_id, Some("parent-issue"));
    let insert_issue = format!(
        "INSERT INTO issues(id, project_id, number, title, status, attention, parent_thread_id, parent_job_id, created_at, updated_at)
         VALUES ('parent-issue', ?1, 2, 'Routed parent', 'active', 'idle', 'other-thread', {}, 1, 1)",
        sql_text(thread_filed.then_some("other-job")),
    );
    db.write(|conn| {
        let project_id = project_id.clone();
        let snapshot = snapshot.clone();
        let insert_issue = insert_issue.clone();
        Box::pin(async move {
            conn.execute(insert_issue.as_str(), params![project_id.as_str()])
                .await?;
            conn.execute(
                "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
                 VALUES ('parent-exec', 'recipe-1', 'parent-issue', ?1, 'running', 1, 1, ?2, 'manual')",
                params![project_id.as_str(), snapshot.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO jobs(id, execution_id, issue_id, project_id, agent_config_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
                 VALUES ('parent-job', 'parent-exec', 'parent-issue', ?1, 'permission-agent', 'builder', 'running', 'parent-session', 'builder', 1, 1)",
                params![project_id.as_str()],
            )
            .await?;
            conn.execute(
                "INSERT INTO sessions(id, job_id, status, created_at, updated_at)
                 VALUES ('parent-session', 'parent-job', 'active', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "INSERT INTO runs(id, project_id, issue_id, job_id, status, session_id, created_at, updated_at, start_mode)
                 VALUES ('run-parent', ?1, 'parent-issue', 'parent-job', 'live', 'parent-session', 1, 1, 'resume')",
                params![project_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
}

/// Project `tpa` with thread `other` and, optionally, `parent-issue`, then
/// `issue-1` filed as `filing` says.
async fn insert_filed_permission_fixture(
    db: &LocalDb,
    with_parent_issue: Option<bool>,
    filing: Filing,
) {
    let project_id = common::create_project(db, "tpa").await;
    insert_unrelated_thread_in(db, &project_id).await;
    if let Some(thread_filed) = with_parent_issue {
        insert_parent_issue(db, &project_id, thread_filed).await;
    }
    insert_builder_node(db, &project_id, filing).await;
}

/// `issue-1` genuinely filed by thread `other`.
const THREAD_FILED: Filing = Filing {
    parent_issue: None,
    parent_thread: Some("other-thread"),
    creator_job: Some("other-job"),
};

/// Exercise the resource boundary at the point where a batch has already
/// suspended and released its inline waiter.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parent_thread_permission_patch_continues_a_parked_batch_with_its_denial() {
    const PARENT: &str = "cairn://p/tpa/other";
    const NOTE: &str = "Write it under $TMPDIR instead.";
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_filed_permission_fixture(&db, None, THREAD_FILED).await;
    fixture_sql(
        &db,
        r#"UPDATE sessions SET status = 'open', backend_id = 'handle-1' WHERE id = 'session-1';
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, yield_reason,
                            start_reason, created_at, updated_at)
         VALUES ('turn-pred', 'session-1', 'run-1', 'job-1', 1, 'yielded', 'permission',
                 'user_message', 1, 1);
         UPDATE jobs SET current_turn_id = 'turn-pred' WHERE id = 'job-1';
         UPDATE permission_requests SET turn_id = 'turn-pred', tool_name = 'run',
            tool_input = json_set(tool_input, '$.verb', 'run', '$.request.tool', 'run',
                                  '$.request.payload', json('{"commands":[{"command":"echo test"}]}'))
         WHERE id = 'perm-row-1'"#,
    )
    .await;
    let orch = orchestrator(&temp, db.clone());
    let delivered = common::register_recording_process(&orch, "run-1", "session-1");
    orch.process_state.transition_to_warm("run-1");

    let reply = handle_write(
        &orch,
        &change_request_as(
            "run-other",
            permission_patch(
                "cairn://p/tpa/1/1/builder/permissions/perm-1",
                json!({"decision": "deny", "message": NOTE}),
            ),
        ),
    )
    .await;
    assert_eq!(perm_status(&db).await.as_deref(), Some("denied"), "{reply}");
    assert_resolution_actor(&db, "perm-row-1", PARENT, "run-other").await;

    let response = db
        .query_one(
            "SELECT response FROM permission_requests WHERE id = 'perm-row-1'
             AND resolution_surface = 'resource_patch' AND resume_error IS NULL",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    let response: serde_json::Value = serde_json::from_str(&response).unwrap();
    assert_eq!(response["message"], NOTE);
    assert_eq!(response["deniedBy"], PARENT);

    let results = db
        .query_all(
            "SELECT turn_id, data FROM events WHERE run_id = 'run-1'
             AND event_type = 'tool_result' AND json_extract(data, '$.toolUseId') = 'toolu-perm'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(results.len(), 1, "{results:?}");
    assert_eq!(results[0].0, "turn-pred");
    let result: serde_json::Value = serde_json::from_str(&results[0].1).unwrap();
    assert_eq!(result["isError"], true);
    let content = result["toolResult"].as_str().unwrap();
    assert!(
        content.contains(NOTE) && content.contains(PARENT),
        "{content}"
    );

    let successors = db
        .query_all(
            "SELECT id, state, run_id FROM turns WHERE predecessor_id = 'turn-pred'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
        )
        .await
        .unwrap();
    assert_eq!(successors.len(), 1, "{successors:?}");
    let (turn, state, run) = &successors[0];
    assert_eq!(state, "running");
    assert_eq!(run, "run-1");
    assert_eq!(
        orch.process_state.get_current_turn_id("run-1").as_deref(),
        Some(turn.as_str())
    );
    let prompt = String::from_utf8_lossy(&delivered.lock().unwrap()).into_owned();
    assert!(prompt.contains(NOTE) && prompt.contains(PARENT), "{prompt}");
}

#[tokio::test]
async fn unrelated_thread_cannot_answer_even_with_forged_parent_payload_then_parent_can_deny() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_task_permission_fixture(&db).await;
    insert_unrelated_thread(&db).await;
    let orch = orchestrator(&temp, db.clone());
    let target = "cairn://p/tpa/1/1/builder/task/write-scripts/permissions/perm-1";
    // Even an already-held crossing grant cannot make an unrelated agent an ancestor.
    orch.containment_grants
        .grant_crossing("other-session", "/etc/hosts");
    for decision in ["deny", "allow"] {
        handle_write(
            &orch,
            &change_request_as(
                "run-other",
                permission_patch(target, json!({"decision": decision})),
            ),
        )
        .await;
        assert_pending_without_resolution(&db, "perm-row-task").await;
    }
    assert_eq!(
        db.query_one(
            "SELECT COUNT(*) FROM authorization_events WHERE request_uri = 'perm-row-task' AND reason = 'permission_answer_authority' AND outcome = 'forbidden'",
            (),
            |row| row.i64(0),
        ).await.unwrap(),
        2,
        "both validly shaped foreign answers must reach and be journaled by the shared guard",
    );
    for decision in ["deny", "allow"] {
        handle_write(&orch, &change_request_as("run-other", permission_patch(
            target,
            json!({
                "decision": decision,
                "actor": "cairn://p/tpa/1/1/builder",
                "run_id": "run-1",
                "parent_job_id": "job-1",
                "lineage": ["job-1"],
                "resolution_actor": {"kind": "agent", "node": "cairn://p/tpa/1/1/builder", "run_id": "run-1"}
            }),
        ))).await;
        assert_pending_without_resolution(&db, "perm-row-task").await;
    }

    handle_write(
        &orch,
        &change_request(permission_patch(target, json!({"decision": "deny"}))),
    )
    .await;
    assert_eq!(
        perm_status_of(&db, "perm-row-task").await.as_deref(),
        Some("denied")
    );
    assert_resolution_actor(&db, "perm-row-task", "cairn://p/tpa/1/1/builder", "run-1").await;
    assert_pending_without_resolution(&db, "perm-row-1").await;
}

#[tokio::test]
async fn sibling_cannot_resolve_another_tasks_permission() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_task_permission_fixture(&db).await;
    fixture_sql(&db, "
        INSERT INTO jobs(id, execution_id, issue_id, project_id, parent_job_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
        SELECT 'sibling-job', execution_id, issue_id, project_id, parent_job_id, 'Build', 'running', 'sibling-session', 'sibling', 2, 2 FROM jobs WHERE id = 'job-task';
        INSERT INTO sessions(id, job_id, status, created_at, updated_at) VALUES ('sibling-session', 'sibling-job', 'active', 2, 2);
        INSERT INTO runs(id, project_id, issue_id, job_id, status, session_id, created_at, updated_at, start_mode)
        SELECT 'run-sibling', project_id, issue_id, 'sibling-job', 'live', 'sibling-session', 2, 2, 'resume' FROM jobs WHERE id = 'job-task'
    ").await;
    let orch = orchestrator(&temp, db.clone());
    for decision in ["allow", "deny"] {
        handle_write(
            &orch,
            &change_request_as(
                "run-sibling",
                permission_patch(
                    "cairn://p/tpa/1/1/builder/task/write-scripts/permissions/perm-1",
                    json!({"decision": decision}),
                ),
            ),
        )
        .await;
        assert_pending_without_resolution(&db, "perm-row-task").await;
    }
}

#[tokio::test]
async fn ancestor_cannot_allow_a_crossing_outside_its_effective_grants() {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_task_permission_fixture(&db).await;
    let orch = orchestrator(&temp, db.clone());
    // A different descriptor is not authority for /etc/hosts.
    orch.containment_grants
        .grant_crossing("session-1", "/etc/resolv.conf");
    handle_write(
        &orch,
        &change_request(permission_patch(
            "cairn://p/tpa/1/1/builder/task/write-scripts/permissions/perm-1",
            json!({"decision": "allow", "scope": "session"}),
        )),
    )
    .await;
    assert_pending_without_resolution(&db, "perm-row-task").await;
    for session in ["session-1", "session-task"] {
        assert!(
            !orch
                .containment_grants
                .session_holds_crossing(session, "/etc/hosts"),
            "{session}"
        );
    }
}

/// Issue→issue and issue→thread edges confer answering authority as they
/// stand, whether or not the parent filed the child: the grandparent thread
/// answers across both edges with or without a recorded filer on either.
#[tokio::test]
async fn grandparent_thread_answers_through_the_parent_edges_as_they_stand() {
    for (child_filed, parent_filed) in [(false, false), (true, true)] {
        let case = format!("child_filed={child_filed} parent_filed={parent_filed}");
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        insert_filed_permission_fixture(
            &db,
            Some(parent_filed),
            Filing {
                parent_issue: Some("parent-issue"),
                parent_thread: None,
                creator_job: child_filed.then_some("parent-job"),
            },
        )
        .await;
        let orch = orchestrator(&temp, db.clone());
        let target = "cairn://p/tpa/1/1/builder/permissions/perm-1";
        handle_write(
            &orch,
            &change_request_as(
                "run-other",
                permission_patch(target, json!({"decision": "deny"})),
            ),
        )
        .await;
        assert_eq!(perm_status(&db).await.as_deref(), Some("denied"), "{case}");
        assert_resolution_actor(&db, "perm-row-1", "cairn://p/tpa/other", "run-other").await;
    }
}

/// `issue-1` filed by `parent-issue`'s builder, which thread `other` filed.
/// Thread `adopter` exists but has never filed anything.
async fn insert_issue_parent_lineage(db: &LocalDb) {
    insert_filed_permission_fixture(
        db,
        Some(true),
        Filing {
            parent_issue: Some("parent-issue"),
            parent_thread: None,
            creator_job: Some("parent-job"),
        },
    )
    .await;
    fixture_sql(db, "
        INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
        SELECT 'new-thread', project_id, 'adopter', 'active', 'idle', 1, 1 FROM jobs WHERE id = 'job-1';
        INSERT INTO executions(id, recipe_id, project_id, status, started_at, snapshot)
        SELECT 'new-exec', 'host-new-job', project_id, status, started_at, snapshot FROM executions WHERE id = 'other-exec';
        INSERT INTO jobs(id, execution_id, project_id, thread_id, agent_config_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
        SELECT 'new-job', 'new-exec', project_id, 'new-thread', 'permission-agent', 'Thread', 'running', 'new-session', 'thread', 1, 1 FROM jobs WHERE id = 'job-1';
        INSERT INTO sessions(id, job_id, status, created_at, updated_at)
        VALUES ('new-session', 'new-job', 'active', 1, 1);
        INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at, start_mode)
        SELECT 'run-new', project_id, 'new-job', 'live', 'new-session', 1, 1, 'resume' FROM jobs WHERE id = 'job-1';
        INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, uri_segment)
        SELECT 'perm-row-2', run_id, job_id, 'toolu-perm-2', tool_name, tool_input, 'pending', 1, 'perm-2' FROM permission_requests WHERE id = 'perm-row-1';
        INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, uri_segment)
        SELECT 'perm-row-3', run_id, job_id, 'toolu-perm-3', tool_name, tool_input, 'pending', 1, 'perm-3' FROM permission_requests WHERE id = 'perm-row-1'
    ").await;
}

async fn refusal_journal_count(db: &LocalDb, request_id: &str) -> i64 {
    db.query_one(
        "SELECT COUNT(*) FROM authorization_events WHERE request_uri = ?1 AND reason = 'permission_answer_authority' AND outcome = 'forbidden'",
        params![request_id],
        |row| row.i64(0),
    ).await.unwrap()
}

/// Reparenting through the real issue write moves answering authority with the
/// edge: the former parent and grandparent are refused, and the new parent
/// thread answers though it never filed the child.
#[tokio::test]
async fn reparenting_moves_answer_authority_to_the_new_parent() {
    for orphan_first in [false, true] {
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        insert_issue_parent_lineage(&db).await;
        let orch = orchestrator(&temp, db.clone());
        // Both former ancestors already hold the crossing grant. Their refusal
        // must therefore be about the active lineage, not missing effect grants.
        for session in ["parent-session", "other-session"] {
            orch.containment_grants
                .grant_crossing(session, "/etc/hosts");
        }
        // Positive controls: before the edge changes, the parent and
        // grandparent answer, so the refusals below are the move's doing.
        for (run_id, home, segment, row) in [
            (
                "run-parent",
                "cairn://p/tpa/2/1/builder",
                "perm-2",
                "perm-row-2",
            ),
            ("run-other", "cairn://p/tpa/other", "perm-3", "perm-row-3"),
        ] {
            handle_write(
                &orch,
                &change_request_as(
                    run_id,
                    permission_patch(
                        &format!("cairn://p/tpa/1/1/builder/permissions/{segment}"),
                        json!({"decision": "deny"}),
                    ),
                ),
            )
            .await;
            assert_resolution_actor(&db, row, home, run_id).await;
        }
        let target = "cairn://p/tpa/1/1/builder/permissions/perm-1";
        let parents = if orphan_first {
            vec![serde_json::Value::Null, json!("cairn://p/tpa/adopter")]
        } else {
            vec![json!("cairn://p/tpa/adopter")]
        };
        let mut refusals = 0;
        for parent in parents {
            let result = handle_write(
                &orch,
                &change_request_as(
                    "run-new",
                    permission_patch("cairn://p/tpa/1", json!({"parent": parent})),
                ),
            )
            .await;
            assert_eq!(
                db.query_opt_text(
                    "SELECT parent_issue_id FROM issues WHERE id = 'issue-1'",
                    ()
                )
                .await
                .unwrap(),
                None,
                "the real issue write must clear the former parent edge: {result}",
            );
            assert_eq!(
                db.query_opt_text(
                    "SELECT parent_thread_id FROM issues WHERE id = 'issue-1'",
                    ()
                )
                .await
                .unwrap(),
                parent.as_str().map(|_| "new-thread".to_string()),
                "the real issue write must persist the requested adoption: {result}",
            );
            assert_eq!(
                db.query_opt_text("SELECT parent_job_id FROM issues WHERE id = 'issue-1'", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some("parent-job"),
                "creator provenance deliberately survives reparenting",
            );
            for run_id in ["run-parent", "run-other"] {
                for decision in ["allow", "deny"] {
                    handle_write(
                        &orch,
                        &change_request_as(
                            run_id,
                            permission_patch(target, json!({"decision": decision})),
                        ),
                    )
                    .await;
                    assert_pending_without_resolution(&db, "perm-row-1").await;
                    refusals += 1;
                    assert_eq!(refusal_journal_count(&db, "perm-row-1").await, refusals);
                }
            }
        }
        // The adopting thread is the parent now, so it answers.
        handle_write(
            &orch,
            &change_request_as(
                "run-new",
                permission_patch(target, json!({"decision": "deny"})),
            ),
        )
        .await;
        assert_resolution_actor(&db, "perm-row-1", "cairn://p/tpa/adopter", "run-new").await;
    }
}

// ============================================================================
// Answering authority follows the parent edges as they stand
// ============================================================================

/// Every allow/deny from `run_id` is refused on lineage, journaled once each,
/// and leaves the request pending with no resolution claim. `refusals` is the
/// running journal count for `request_id`.
async fn assert_lineage_refuses_both(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
    run_id: &str,
    target: &str,
    request_id: &str,
    refusals: &mut i64,
    case: &str,
) {
    for decision in ["allow", "deny"] {
        handle_write(
            orch,
            &change_request_as(
                run_id,
                permission_patch(target, json!({"decision": decision})),
            ),
        )
        .await;
        assert_pending_without_resolution(db, request_id).await;
        *refusals += 1;
        assert_eq!(
            refusal_journal_count(db, request_id).await,
            *refusals,
            "{case}: {run_id} {decision} must be journaled"
        );
    }
}

async fn assert_answers(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
    adopter: Adopter,
    target: &str,
    request_id: &str,
    decision: &str,
    case: &str,
) {
    handle_write(
        orch,
        &change_request_as(
            adopter.run,
            permission_patch(target, json!({"decision": decision})),
        ),
    )
    .await;
    let expected = if decision == "allow" {
        "allowed"
    } else {
        "denied"
    };
    assert_eq!(
        perm_status_of(db, request_id).await.as_deref(),
        Some(expected),
        "{case}"
    );
    assert_resolution_actor(db, request_id, adopter.home, adopter.run).await;
}

/// An agent that can write a parent edge: an issue node (`tpa/2`) or a thread
/// (`tpa/other`), each holding the `/etc/hosts` crossing grant under an `ask`
/// fence so its refused allows prove lineage rather than missing effect grants.
#[derive(Clone, Copy)]
struct Adopter {
    label: &'static str,
    run: &'static str,
    job: &'static str,
    home: &'static str,
    parent_uri: &'static str,
    issue_parent: Option<&'static str>,
    thread_parent: Option<&'static str>,
}

const ISSUE_ADOPTER: Adopter = Adopter {
    label: "issue",
    run: "run-adopter",
    job: "adopter-job",
    home: "cairn://p/tpa/2/1/builder",
    parent_uri: "cairn://p/tpa/2",
    issue_parent: Some("adopter-issue"),
    thread_parent: None,
};

const THREAD_ADOPTER: Adopter = Adopter {
    label: "thread",
    run: "run-other",
    job: "other-job",
    home: "cairn://p/tpa/other",
    parent_uri: "cairn://p/tpa/other",
    issue_parent: None,
    thread_parent: Some("other-thread"),
};

/// The builder fixture (`tpa/1`, its pending `perm-1`), the unrelated thread,
/// and an unrelated issue `tpa/2` with its own running builder. Issues filed
/// through the real write path number from 10 so they never collide.
async fn seed_adopters(db: &LocalDb) {
    insert_permission_fixture(db).await;
    insert_unrelated_thread(db).await;
    fixture_sql(db, "
        UPDATE projects SET next_issue_number = 10 WHERE id = (SELECT project_id FROM issues WHERE id = 'issue-1');
        INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
        SELECT 'adopter-issue', project_id, 2, 'Unrelated adopter', 'active', 'idle', 1, 1 FROM issues WHERE id = 'issue-1';
        INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
        SELECT 'adopter-exec', recipe_id, 'adopter-issue', project_id, 'running', 1, 1, snapshot, 'manual' FROM executions WHERE id = 'exec-1';
        INSERT INTO jobs(id, execution_id, issue_id, project_id, agent_config_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
        SELECT 'adopter-job', 'adopter-exec', 'adopter-issue', project_id, 'permission-agent', 'builder', 'running', 'adopter-session', 'builder', 1, 1 FROM jobs WHERE id = 'job-1';
        INSERT INTO sessions(id, job_id, status, created_at, updated_at)
        VALUES ('adopter-session', 'adopter-job', 'active', 1, 1);
        INSERT INTO runs(id, project_id, issue_id, job_id, status, session_id, created_at, updated_at, start_mode)
        SELECT 'run-adopter', project_id, 'adopter-issue', 'adopter-job', 'live', 'adopter-session', 1, 1, 'resume' FROM jobs WHERE id = 'job-1'
    ").await;
}

/// Both adopters' sessions hold the crossing, so an adopter's refusal is about
/// its lineage, never a missing effect grant.
fn grant_hosts(orch: &cairn_core::internal::orchestrator::Orchestrator) {
    for session in ["adopter-session", "other-session"] {
        orch.containment_grants
            .grant_crossing(session, "/etc/hosts");
    }
}

async fn patch_parent(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    run_id: &str,
    number: i64,
    parent: serde_json::Value,
) -> String {
    handle_write(
        orch,
        &change_request_as(
            run_id,
            permission_patch(
                &format!("cairn://p/tpa/{number}"),
                json!({ "parent": parent }),
            ),
        ),
    )
    .await
}

/// The stored `(parent_issue_id, parent_thread_id, parent_job_id)` of an issue.
async fn parent_columns(
    db: &LocalDb,
    issue_id: &str,
) -> (Option<String>, Option<String>, Option<String>) {
    let mut columns = Vec::new();
    for column in ["parent_issue_id", "parent_thread_id", "parent_job_id"] {
        columns.push(
            db.query_opt_text(
                format!("SELECT {column} FROM issues WHERE id = ?1"),
                params![issue_id],
            )
            .await
            .unwrap(),
        );
    }
    let parent_job = columns.pop().unwrap();
    let thread = columns.pop().unwrap();
    let issue = columns.pop().unwrap();
    (issue, thread, parent_job)
}

fn current_edge(adopter: Adopter) -> (Option<String>, Option<String>) {
    (
        adopter.issue_parent.map(str::to_string),
        adopter.thread_parent.map(str::to_string),
    )
}

/// File a child through the real `issues` append as `run_id`, then give it a
/// running builder holding three pending crossings `perm-a`..`perm-c`.
/// Returns the child's `(id, number)`.
async fn file_child_with_pending_prompts(
    orch: &cairn_core::internal::orchestrator::Orchestrator,
    db: &LocalDb,
    run_id: &str,
    title: &str,
    parent: Option<&str>,
) -> (String, i64) {
    let mut payload = json!({ "title": title });
    if let Some(parent) = parent {
        payload["parent"] = json!(parent);
    }
    let result = handle_write(
        orch,
        &change_request_as(
            run_id,
            json!({"changes": [{"target": "cairn://p/tpa/issues", "mode": "append", "payload": payload}]}),
        ),
    )
    .await;
    assert!(result.contains("Filed tpa/"), "{result}");
    let id = db
        .query_opt_text("SELECT id FROM issues WHERE title = ?1", params![title])
        .await
        .unwrap()
        .expect("the filed child exists");
    let number = db
        .query_one(
            "SELECT number FROM issues WHERE id = ?1",
            params![id.as_str()],
            |row| row.i64(0),
        )
        .await
        .unwrap();
    let mut sql = format!("
        INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
        SELECT 'child-exec', recipe_id, '{id}', project_id, 'running', 1, 1, snapshot, 'manual' FROM executions WHERE id = 'exec-1';
        INSERT INTO jobs(id, execution_id, issue_id, project_id, agent_config_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
        SELECT 'child-job', 'child-exec', '{id}', project_id, 'permission-agent', 'builder', 'running', 'child-session', 'builder', 1, 1 FROM jobs WHERE id = 'job-1';
        INSERT INTO sessions(id, job_id, status, created_at, updated_at)
        VALUES ('child-session', 'child-job', 'active', 1, 1);
        INSERT INTO runs(id, project_id, issue_id, job_id, status, session_id, created_at, updated_at, start_mode)
        SELECT 'run-child', project_id, '{id}', 'child-job', 'live', 'child-session', 1, 1, 'resume' FROM jobs WHERE id = 'job-1'
    ");
    for segment in ["perm-a", "perm-b", "perm-c"] {
        sql.push_str(&format!(";
            INSERT INTO permission_requests(id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at, uri_segment)
            SELECT 'child-{segment}', 'run-child', 'child-job', 'toolu-{segment}', tool_name, tool_input, 'pending', 1, '{segment}' FROM permission_requests WHERE id = 'perm-row-1'
        "));
    }
    fixture_sql(db, &sql).await;
    (id, number)
}

/// An agent that adopts an issue is its parent, and answers its prompts like
/// one that filed it (an allow still only within a grant it holds).
#[tokio::test]
async fn adopting_an_issue_confers_answer_authority() {
    for adopter in [ISSUE_ADOPTER, THREAD_ADOPTER] {
        let case = format!("{} adopter", adopter.label);
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        seed_adopters(&db).await;
        let orch = orchestrator(&temp, db.clone());
        grant_hosts(&orch);

        let result = patch_parent(&orch, adopter.run, 1, json!(adopter.parent_uri)).await;
        let (issue, thread, _) = parent_columns(&db, "issue-1").await;
        assert_eq!(
            (issue, thread),
            current_edge(adopter),
            "{case}: the adoption must persist: {result}"
        );
        assert_answers(
            &orch,
            &db,
            adopter,
            "cairn://p/tpa/1/1/builder/permissions/perm-1",
            "perm-row-1",
            "allow",
            &case,
        )
        .await;
    }
}

/// On the real write path: a child A files is A's to answer, and naming the
/// current parent again changes nothing. Orphaned, its prompts go to the
/// operator alone; re-adopted, A answers again.
#[tokio::test]
async fn an_orphaned_child_answers_to_the_operator_until_readopted() {
    // The issue filer names its own issue; the thread filer relies on the
    // ordinary inferred parent a thread's filing gets.
    for (adopter, explicit_parent) in [
        (ISSUE_ADOPTER, Some(ISSUE_ADOPTER.parent_uri)),
        (THREAD_ADOPTER, None),
    ] {
        let case = format!("{} filer", adopter.label);
        let (temp, db) = common::migrated_db().await;
        let db = Arc::new(db);
        seed_adopters(&db).await;
        let orch = orchestrator(&temp, db.clone());
        grant_hosts(&orch);

        let (child, number) = file_child_with_pending_prompts(
            &orch,
            &db,
            adopter.run,
            "Genuine child",
            explicit_parent,
        )
        .await;
        let target =
            |segment: &str| format!("cairn://p/tpa/{number}/1/builder/permissions/{segment}");
        let filed = parent_columns(&db, &child).await;
        assert_eq!(
            filed,
            {
                let (issue, thread) = current_edge(adopter);
                (issue, thread, Some(adopter.job.to_string()))
            },
            "{case}: filing must store the edge and the authenticated creating job",
        );

        // Positive control: the filer answers its genuine child.
        assert_answers(
            &orch,
            &db,
            adopter,
            &target("perm-a"),
            "child-perm-a",
            "deny",
            &case,
        )
        .await;

        // Naming the current parent again is not a change.
        let result = patch_parent(&orch, adopter.run, number, json!(adopter.parent_uri)).await;
        assert_eq!(
            parent_columns(&db, &child).await,
            filed,
            "{case}: no-op patch: {result}"
        );
        assert_answers(
            &orch,
            &db,
            adopter,
            &target("perm-b"),
            "child-perm-b",
            "allow",
            &case,
        )
        .await;

        // Orphan: the edge is gone; creator provenance deliberately survives.
        let result = patch_parent(&orch, adopter.run, number, serde_json::Value::Null).await;
        assert_eq!(
            parent_columns(&db, &child).await,
            (None, None, Some(adopter.job.to_string())),
            "{case}: orphan: {result}"
        );
        let mut refusals = 0;
        assert_lineage_refuses_both(
            &orch,
            &db,
            adopter.run,
            &target("perm-c"),
            "child-perm-c",
            &mut refusals,
            &format!("{case} orphaned"),
        )
        .await;

        // Re-adoption restores the edge, and with it the authority.
        let result = patch_parent(&orch, adopter.run, number, json!(adopter.parent_uri)).await;
        assert_eq!(
            parent_columns(&db, &child).await,
            filed,
            "{case}: re-adopt: {result}"
        );
        assert_answers(
            &orch,
            &db,
            adopter,
            &target("perm-c"),
            "child-perm-c",
            "deny",
            &format!("{case} re-adopted"),
        )
        .await;
    }
}

/// An ancestor may delegate only a fence crossing. A tool prompt, whichever
/// form it arrives in, is the operator's: every agent holds exactly the three
/// Cairn verbs, so any tool a prompt names is outside the ancestor's grants.
async fn check_ancestor_cannot_allow_a_tool_prompt(mcp_prompt: bool) {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    insert_filed_permission_fixture(&db, None, THREAD_FILED).await;
    fixture_sql(
        &db,
        "UPDATE sessions SET backend = 'claude' WHERE id = 'other-session'",
    )
    .await;
    let input = if mcp_prompt {
            json!({"serverName": "cairn", "toolName": "run", "_meta": {"codex_approval_kind": "mcp_tool_call"}})
        } else {
            json!({"commands": [{"command": "echo permission-test"}]})
        }.to_string();
    db.write(move |conn| {
            let input = input.clone();
            Box::pin(async move {
                conn.execute("UPDATE permission_requests SET tool_name = 'mcp__cairn__run', tool_input = ?1 WHERE id = 'perm-row-1'", params![input]).await?;
                Ok(())
            })
        }).await.unwrap();
    let orch = orchestrator(&temp, db.clone());
    let uri = "cairn://p/tpa/1/1/builder/permissions/perm-1";
    let mut read = change_request_as("run-other", json!({}));
    read.tool = "read".into();
    let card = orch.resources().read_resource(&orch, &read, uri).await;
    assert!(
        card.contains("Only the operator can allow this request."),
        "{card}"
    );
    assert!(
        card.contains("deny it and include a reason or workaround"),
        "{card}"
    );
    assert!(card.contains("[deny permission]"), "{card}");
    assert!(!card.contains("allow requires"), "{card}");

    let result = handle_write(
        &orch,
        &change_request_as(
            "run-other",
            permission_patch(
                "cairn://p/tpa/1/1/builder/permissions/perm-1",
                json!({"decision": "allow", "scope": "session"}),
            ),
        ),
    )
    .await;
    assert!(
        result.contains("own effective grants"),
        "mcp={mcp_prompt}: {result}"
    );
    assert_pending_without_resolution(&db, "perm-row-1").await;
    assert_eq!(refusal_journal_count(&db, "perm-row-1").await, 1);
    let result = handle_write(
        &orch,
        &change_request_as(
            "run-other",
            permission_patch(
                uri,
                json!({"decision": "deny", "message": "Use run instead."}),
            ),
        ),
    )
    .await;
    assert_eq!(
        perm_status(&db).await.as_deref(),
        Some("denied"),
        "{result}"
    );
    let card = orch.resources().read_resource(&orch, &read, uri).await;
    assert!(
        !card.contains("Only the operator can allow this request."),
        "{card}"
    );
}

#[tokio::test]
async fn an_ancestor_cannot_allow_a_tool_from_a_legacy_prompt() {
    check_ancestor_cannot_allow_a_tool_prompt(false).await;
}

#[tokio::test]
async fn an_ancestor_cannot_allow_a_tool_from_an_mcp_prompt() {
    check_ancestor_cannot_allow_a_tool_prompt(true).await;
}
