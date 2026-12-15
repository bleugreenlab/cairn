//! Who may confirm a gated artifact, through the real `write` dispatcher.
//!
//! Issue `cfa/1` runs the bundled build recipe: its planner holds an
//! unconfirmed `plan`, the planner has a delegated task, and the builder is a
//! sibling node on the same issue. Around it sit thread `design` (the child's
//! filing parent in most cases), an unrelated thread `other`, and, for the
//! coordinator case, issue `cfa/2` whose coordinator node filed `cfa/1`.
//! Only the gate owner, through the parent edges as they stand however they
//! were made, or the operator may confirm, and never the chain that produced
//! the artifact; every refusal is journaled and leaves the gate pending.

use crate::common;

use std::collections::HashMap;
use std::sync::Arc;

use cairn_core::internal::execution::checkpoints::{confirm_gated_artifact, Confirmed, Confirmer};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::storage::{LocalDb, RowExt};
use cairn_core::models::{
    ExecutionSnapshot, RecipeFile, RecipeNodeType, RecipeSnapshot, TriggerContext, TriggerType,
};
use serde_json::json;

const PLAN_URI: &str = "cairn://p/cfa/1/1/planner/plan";

/// The bundled build recipe as `exec-1`'s snapshot, plus the imported
/// node id of each agent keyed by agent config.
fn build_snapshot() -> (String, HashMap<String, String>) {
    let file = RecipeFile::from_yaml(include_str!("../../../../packs/core/recipes/build.yaml"))
        .expect("build parses");
    let recipe = file.into_recipe(None, Some("p-cfa".to_string()));
    let agents = recipe
        .nodes
        .iter()
        .filter(|n| n.node_type == RecipeNodeType::Agent)
        .filter_map(|n| {
            let agent = n.agent_config.as_ref()?.agent_config_id.clone()?;
            Some((agent, n.id.clone()))
        })
        .collect::<HashMap<_, _>>();
    let snapshot = ExecutionSnapshot::new(
        RecipeSnapshot {
            id: recipe.id.clone(),
            name: recipe.name.clone(),
            description: recipe.description.clone(),
            trigger: recipe.trigger.clone(),
            nodes: recipe.nodes.clone(),
            edges: recipe.edges.clone(),
        },
        HashMap::new(),
        HashMap::new(),
        TriggerContext {
            issue_id: Some("i-1".to_string()),
            project_id: "p-cfa".to_string(),
            trigger_type: TriggerType::Manual,
            event_payload: None,
            initiated_via: None,
        },
    );
    (snapshot.to_json().unwrap(), agents)
}

/// How `cfa/1` was filed: its parent edge and creating job, written in the
/// issue's own INSERT as a real filing writes them.
#[derive(Clone, Copy)]
struct Filing {
    parent_issue: Option<&'static str>,
    parent_thread: Option<&'static str>,
    creator_job: Option<&'static str>,
}

/// Filed by thread `design`, its session job recorded as the filer.
const THREAD_FILED: Filing = Filing {
    parent_issue: None,
    parent_thread: Some("thread-design"),
    creator_job: Some("job-design"),
};

/// Filed by `cfa/2`'s coordinator node.
const COORDINATOR_FILED: Filing = Filing {
    parent_issue: Some("i-2"),
    parent_thread: None,
    creator_job: Some("job-coord"),
};

/// Under thread `design` with no recorded filer: a legacy child, or one adopted
/// rather than filed.
const THREAD_ADOPTED: Filing = Filing {
    parent_issue: None,
    parent_thread: Some("thread-design"),
    creator_job: None,
};

fn sql_text(value: Option<&str>) -> String {
    value.map_or_else(|| "NULL".to_string(), |value| format!("'{value}'"))
}

/// A thread with a live session job and run.
fn thread_sql(name: &str) -> String {
    format!(
        "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
           VALUES ('thread-{name}', 'p-cfa', '{name}', 'active', 'idle', 1, 1);
         INSERT INTO executions(id, recipe_id, project_id, status, started_at)
           VALUES ('host-{name}', 'host-job-{name}', 'p-cfa', 'running', 1);
         INSERT INTO jobs(id, execution_id, thread_id, project_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
           VALUES ('job-{name}', 'host-{name}', 'thread-{name}', 'p-cfa', 'Thread', 'running', 's-{name}', 'thread', 1, 1);
         INSERT INTO sessions(id, job_id, status, created_at, updated_at)
           VALUES ('s-{name}', 'job-{name}', 'active', 1, 1);
         INSERT INTO runs(id, project_id, job_id, status, session_id, created_at, updated_at, start_mode)
           VALUES ('run-{name}', 'p-cfa', 'job-{name}', 'live', 's-{name}', 1, 1, 'resume');"
    )
}

/// An issue-hosted job with a live session and run on `issue`/`exec`.
fn node_sql(
    job: &str,
    exec: &str,
    issue: &str,
    node: &str,
    segment: &str,
    parent: Option<&str>,
) -> String {
    format!(
        "INSERT INTO jobs(id, execution_id, recipe_node_id, issue_id, project_id, parent_job_id, node_name, status, current_session_id, uri_segment, created_at, updated_at)
           VALUES ('{job}', '{exec}', '{node}', '{issue}', 'p-cfa', {parent}, '{segment}', 'running', 's-{job}', '{segment}', 1, 1);
         INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
           VALUES ('s-{job}', '{job}', 'codex', 'open', 1, 1, 1);
         INSERT INTO runs(id, issue_id, project_id, job_id, status, session_id, created_at, updated_at, start_mode)
           VALUES ('run-{job}', '{issue}', 'p-cfa', '{job}', 'live', 's-{job}', 1, 1, 'resume');",
        parent = sql_text(parent),
    )
}

async fn seed(db: &LocalDb, filing: Filing) {
    let (snapshot, agents) = build_snapshot();
    let mut sql = String::from(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p-cfa', 'default', 'Confirm', 'cfa', '/tmp/cfa', 1, 1);",
    );
    sql.push_str(&thread_sql("design"));
    sql.push_str(&thread_sql("other"));
    // `cfa/2`, driven by its coordinator node, exists before `cfa/1` so it can
    // be named as `cfa/1`'s filing parent.
    sql.push_str(
        "INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
           VALUES ('i-2', 'p-cfa', 2, 'Mission', 'active', 'none', 1, 1);
         INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('exec-2', 'coordinator', 'i-2', 'p-cfa', 'running', 1, 1);",
    );
    sql.push_str(&node_sql(
        "job-coord",
        "exec-2",
        "i-2",
        "coordinator",
        "coordinator",
        None,
    ));
    sql.push_str(&format!(
        "INSERT INTO issues(id, project_id, number, title, status, attention, parent_issue_id, parent_thread_id, parent_job_id, created_at, updated_at)
           VALUES ('i-1', 'p-cfa', 1, 'Child', 'active', 'none', {}, {}, {}, 1, 1);",
        sql_text(filing.parent_issue),
        sql_text(filing.parent_thread),
        sql_text(filing.creator_job),
    ));
    sql.push_str(&format!(
        "INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot)
           VALUES ('exec-1', 'build', 'i-1', 'p-cfa', 'running', 1, 1, '{}');",
        snapshot.replace('\'', "''"),
    ));
    sql.push_str(&node_sql(
        "job-planner",
        "exec-1",
        "i-1",
        &agents["planner"],
        "planner",
        None,
    ));
    sql.push_str(&node_sql(
        "job-builder",
        "exec-1",
        "i-1",
        &agents["build"],
        "builder",
        None,
    ));
    sql.push_str(&node_sql(
        "job-task",
        "exec-1",
        "i-1",
        "task",
        "probe",
        Some("job-planner"),
    ));
    sql.push_str(
        "INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at)
           VALUES ('t-planner', 's-job-planner', 'job-planner', 1, 'complete', 'initial', 1, 2, 2);
         INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, created_at, updated_at, confirmed)
           VALUES ('artifact-plan', 'job-planner', 'plan', '{\"title\":\"Plan\",\"summary\":\"s\",\"content\":\"step one\"}', 1, 'plan', 3, 3, 0);",
    );
    db.execute_script(&sql).await.unwrap();
}

async fn fixture(filing: Filing) -> (tempfile::TempDir, Arc<LocalDb>, Orchestrator) {
    let (temp, db) = common::migrated_db().await;
    let db = Arc::new(db);
    seed(&db, filing).await;
    let orch = common::orchestrator(&temp, db.clone());
    (temp, db, orch)
}

async fn confirm_as(orch: &Orchestrator, run_id: Option<&str>) -> String {
    crate::callback_fixtures::change_resource_as_run(
        orch,
        json!([{"target": PLAN_URI, "mode": "patch", "payload": {"confirmed": true}}]),
        run_id,
    )
    .await
}

async fn plan_confirmed(db: &LocalDb) -> bool {
    db.query_one(
        "SELECT confirmed FROM artifacts WHERE id = 'artifact-plan'",
        (),
        |row| row.i64(0),
    )
    .await
    .unwrap()
        != 0
}

async fn refusals(db: &LocalDb) -> i64 {
    db.query_one(
        "SELECT COUNT(*) FROM authorization_events
          WHERE reason = 'artifact_confirmation_authority' AND outcome = 'forbidden'",
        (),
        |row| row.i64(0),
    )
    .await
    .unwrap()
}

/// `run_id`'s confirmation is refused naming `may_confirm`, journaled, and
/// leaves the plan unconfirmed.
async fn assert_refused(
    orch: &Orchestrator,
    db: &LocalDb,
    run_id: Option<&str>,
    may_confirm: &str,
) {
    let before = refusals(db).await;
    let result = confirm_as(orch, run_id).await;
    assert!(
        result.contains(&format!(
            "Only {may_confirm} may confirm this gated artifact"
        )),
        "{run_id:?}: {result}"
    );
    assert!(!plan_confirmed(db).await, "{run_id:?} confirmed the plan");
    assert_eq!(
        refusals(db).await,
        before + 1,
        "{run_id:?}'s refusal is journaled"
    );
}

/// `run_id` reads the plan and then confirms it.
async fn assert_confirms(orch: &Orchestrator, db: &LocalDb, run_id: &str) {
    read_plan_as(orch, run_id).await;
    let result = confirm_as(orch, Some(run_id)).await;
    assert!(result.contains("gate resolved"), "{run_id}: {result}");
    assert!(plan_confirmed(db).await, "{run_id}");
}

async fn read_plan_as(orch: &Orchestrator, run_id: &str) {
    let read = crate::callback_fixtures::read_resource_as_run(orch, PLAN_URI, Some(run_id)).await;
    assert!(read.contains("# Plan"), "{run_id}: {read}");
}

/// The planner writes plan version `version` with `content`.
async fn write_plan_version(db: &LocalDb, version: i64, content: &str) {
    db.execute(
        format!(
            "INSERT INTO artifacts(id, job_id, artifact_type, data, version, output_name, created_at, updated_at, confirmed)
               VALUES ('artifact-plan-v{version}', 'job-planner', 'plan', '{{\"title\":\"Plan\",\"summary\":\"s\",\"content\":\"{content}\"}}', {version}, 'plan', {at}, {at}, 0)",
            at = 3 + version,
        ),
        (),
    )
    .await
    .unwrap();
}

/// The plan version that is confirmed, if any.
async fn confirmed_version(db: &LocalDb) -> Option<i64> {
    db.query_one(
        "SELECT MAX(version) FROM artifacts WHERE job_id = 'job-planner' AND confirmed = 1",
        (),
        |row| row.opt_i64(0),
    )
    .await
    .unwrap()
}

async fn confirm_version_as(orch: &Orchestrator, run_id: &str, version: i64) -> String {
    crate::callback_fixtures::change_resource_as_run(
        orch,
        json!([{"target": PLAN_URI, "mode": "patch", "payload": {"confirmed": true, "version": version}}]),
        Some(run_id),
    )
    .await
}

/// `result` refused the confirmation, showing the diff from `from` to `to`
/// (`removed` and `added` being the content lines that differ) and saying how
/// to confirm `to`.
fn assert_shows_diff(result: &str, from: i64, to: i64, removed: &str, added: &str) {
    for needle in [
        format!("Here is what changed from v{from} to v{to}"),
        "```diff".to_string(),
        format!("--- v{from}"),
        format!("+++ v{to}"),
        format!("-{removed}"),
        format!("+{added}"),
        "Nothing was confirmed and the gate is still pending.".to_string(),
        format!("Send `confirmed:true` again to confirm v{to}."),
    ] {
        assert!(result.contains(&needle), "missing {needle:?}: {result}");
    }
    assert!(!result.contains("gate resolved"), "{result}");
}

/// A node reads v1, the producer writes v2, and the node's confirmation is
/// refused with the v1 to v2 diff. That reply counts as reading v2, so the
/// next confirmation applies and names v2.
#[tokio::test]
async fn a_confirmation_of_a_version_newer_than_the_one_read_shows_what_changed() {
    let (_temp, db, orch) = fixture(THREAD_FILED).await;
    read_plan_as(&orch, "run-design").await;
    write_plan_version(&db, 2, "step two").await;

    let refused = confirm_as(&orch, Some("run-design")).await;
    assert!(
        refused.contains("This artifact is now v2; you last read v1."),
        "{refused}"
    );
    assert_shows_diff(&refused, 1, 2, "step one", "step two");
    assert_eq!(confirmed_version(&db).await, None);

    let confirmed = confirm_as(&orch, Some("run-design")).await;
    assert!(
        confirmed.contains("Confirmed planner/plan v2; gate resolved"),
        "{confirmed}"
    );
    assert_eq!(confirmed_version(&db).await, Some(2));
}

#[tokio::test]
async fn a_confirmation_of_the_version_read_applies_at_once() {
    let (_temp, db, orch) = fixture(THREAD_FILED).await;
    write_plan_version(&db, 2, "step two").await;
    read_plan_as(&orch, "run-design").await;
    let confirmed = confirm_as(&orch, Some("run-design")).await;
    assert!(
        confirmed.contains("Confirmed planner/plan v2; gate resolved"),
        "{confirmed}"
    );
    assert_eq!(confirmed_version(&db).await, Some(2));
}

/// A named version wins over what was read: it confirms exactly that version
/// while it is current, and is refused with the diff when it is not.
#[tokio::test]
async fn a_named_version_confirms_only_while_it_is_current() {
    let (_temp, db, orch) = fixture(THREAD_FILED).await;
    write_plan_version(&db, 2, "step two").await;

    let refused = confirm_version_as(&orch, "run-design", 1).await;
    assert!(
        refused.contains("You named v1, but this artifact is now v2."),
        "{refused}"
    );
    assert_shows_diff(&refused, 1, 2, "step one", "step two");
    assert_eq!(confirmed_version(&db).await, None);

    let confirmed = confirm_version_as(&orch, "run-design", 2).await;
    assert!(
        confirmed.contains("Confirmed planner/plan v2; gate resolved"),
        "{confirmed}"
    );
    assert_eq!(confirmed_version(&db).await, Some(2));
}

/// A version written between the refusal and the next confirmation is
/// refused again, showing only what changed since the refusal showed.
#[tokio::test]
async fn a_version_written_after_the_diff_reply_is_refused_again() {
    let (_temp, db, orch) = fixture(THREAD_FILED).await;
    read_plan_as(&orch, "run-design").await;
    write_plan_version(&db, 2, "step two").await;
    let first = confirm_as(&orch, Some("run-design")).await;
    assert_shows_diff(&first, 1, 2, "step one", "step two");

    write_plan_version(&db, 3, "step three").await;
    let second = confirm_as(&orch, Some("run-design")).await;
    assert!(
        second.contains("This artifact is now v3; you last read v2."),
        "{second}"
    );
    assert_shows_diff(&second, 2, 3, "step two", "step three");
    assert_eq!(confirmed_version(&db).await, None);

    let confirmed = confirm_as(&orch, Some("run-design")).await;
    assert!(
        confirmed.contains("Confirmed planner/plan v3; gate resolved"),
        "{confirmed}"
    );
    assert_eq!(confirmed_version(&db).await, Some(3));
}

/// A confirmer that never read the artifact is shown the whole of it, and
/// confirms with its next `confirmed:true`.
#[tokio::test]
async fn a_blind_confirmation_is_shown_the_whole_artifact() {
    let (_temp, db, orch) = fixture(THREAD_FILED).await;
    let refused = confirm_as(&orch, Some("run-design")).await;
    for needle in [
        "This artifact is now v1, and you have not read it.",
        "Here is the whole of v1:",
        "# Plan",
        "step one",
        "Send `confirmed:true` again to confirm v1.",
    ] {
        assert!(refused.contains(needle), "missing {needle:?}: {refused}");
    }
    assert!(!plan_confirmed(&db).await);
    let confirmed = confirm_as(&orch, Some("run-design")).await;
    assert!(
        confirmed.contains("Confirmed planner/plan v1; gate resolved"),
        "{confirmed}"
    );
    assert!(plan_confirmed(&db).await);
}

const DESIGN_OR_OPERATOR: &str = "cairn://p/cfa/design (this issue's gate owner) or the operator";

#[tokio::test]
async fn the_producer_and_its_own_tasks_cannot_confirm_its_plan() {
    let (_temp, db, orch) = fixture(THREAD_FILED).await;
    assert_refused(&orch, &db, Some("run-job-planner"), DESIGN_OR_OPERATOR).await;
    assert_refused(&orch, &db, Some("run-job-task"), DESIGN_OR_OPERATOR).await;
    // Still pending and answerable: the real gate owner confirms it after.
    assert_confirms(&orch, &db, "run-design").await;
}

#[tokio::test]
async fn an_unrelated_thread_a_sibling_node_and_an_unrun_caller_cannot_confirm() {
    let (_temp, db, orch) = fixture(THREAD_FILED).await;
    assert_refused(&orch, &db, None, DESIGN_OR_OPERATOR).await;
    // Forging a confirmer in the payload changes nothing.
    let before = refusals(&db).await;
    let forged = crate::callback_fixtures::change_resource_as_run(
        &orch,
        json!([{"target": PLAN_URI, "mode": "patch", "payload": {
            "confirmed": true,
            "actor": "cairn://p/cfa/design",
            "run_id": "run-design",
        }}]),
        Some("run-other"),
    )
    .await;
    assert!(!plan_confirmed(&db).await);
    assert!(refusals(&db).await > before, "{forged}");
}

#[tokio::test]
async fn a_dry_run_reports_the_refusal_without_journaling_it() {
    let (_temp, db, orch) = fixture(THREAD_FILED).await;
    let preview = cairn_mcp::handlers::write::handle_write(
        &orch,
        &cairn_core::internal::callback::types::McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: String::new(),
            run_id: Some("run-job-planner".to_string()),
            tool: "write".to_string(),
            payload: json!({
                "changes": [{"target": PLAN_URI, "mode": "patch", "payload": {"confirmed": true}}],
                "preview": true,
            }),
            tool_use_id: None,
            origin: None,
            callback_id: None,
        },
    )
    .await;
    assert!(
        preview.contains(&format!("Only {DESIGN_OR_OPERATOR} may confirm")),
        "{preview}"
    );
    assert_eq!(refusals(&db).await, 0);
    assert!(!plan_confirmed(&db).await);
}

#[tokio::test]
async fn the_coordinator_node_that_filed_the_child_confirms_its_plan() {
    let (_temp, db, orch) = fixture(COORDINATOR_FILED).await;
    let coordinator_or_operator =
        "cairn://p/cfa/2/1/coordinator (this issue's gate owner) or the operator";
    assert_refused(&orch, &db, Some("run-design"), coordinator_or_operator).await;
    assert_confirms(&orch, &db, "run-job-coord").await;
}

/// How the edge was made does not matter: a thread that adopted the child, or
/// one it was routed to with no recorded filer, confirms like one that filed
/// it.
#[tokio::test]
async fn an_adopted_childs_parent_thread_confirms_its_plan() {
    let (_temp, db, orch) = fixture(THREAD_ADOPTED).await;
    assert_refused(&orch, &db, Some("run-other"), DESIGN_OR_OPERATOR).await;
    assert_confirms(&orch, &db, "run-design").await;
}

/// A child filed by one coordinator and reparented to a thread answers to its
/// new parent thread; the filer that no longer parents it is refused.
#[tokio::test]
async fn a_reparented_childs_new_parent_thread_confirms_its_plan() {
    let (_temp, db, orch) = fixture(COORDINATOR_FILED).await;
    db.execute(
        "UPDATE issues SET parent_issue_id = NULL, parent_thread_id = 'thread-other' WHERE id = 'i-1'",
        (),
    )
    .await
    .unwrap();
    let other_or_operator = "cairn://p/cfa/other (this issue's gate owner) or the operator";
    assert_refused(&orch, &db, Some("run-job-coord"), other_or_operator).await;
    assert_refused(&orch, &db, Some("run-design"), other_or_operator).await;
    assert_confirms(&orch, &db, "run-other").await;
}

#[tokio::test]
async fn with_no_parent_only_the_operator_confirms() {
    let (_temp, db, orch) = fixture(Filing {
        parent_issue: None,
        parent_thread: None,
        creator_job: None,
    })
    .await;
    assert_refused(&orch, &db, Some("run-design"), "the operator").await;
    assert_refused(&orch, &db, Some("run-job-builder"), "the operator").await;
    operator_confirms(&orch, &db).await;
}

/// The operator's confirmation, as the `approve_job` invoke makes it once
/// `has_operator_authority` has proven the caller.
async fn operator_confirms(orch: &Orchestrator, db: &LocalDb) {
    let before = refusals(db).await;
    let operator = Confirmer::Operator(cairn_common::identity::PrincipalRef::Machine {
        device_id: "desktop-device".to_string(),
    });
    confirm_gated_artifact(orch, "job-planner", &operator, None)
        .await
        .expect("the operator confirms any gate");
    assert!(plan_confirmed(db).await);
    assert_eq!(refusals(db).await, before);
    // Confirming a confirmed gate asks for what is already so: it succeeds,
    // writes nothing, and names when the gate was confirmed.
    let again = confirm_gated_artifact(orch, "job-planner", &operator, None).await;
    assert!(
        matches!(&again, Ok(Confirmed::Already { at }) if *at > 1_000_000_000),
        "{again:?}"
    );
    assert_eq!(refusals(db).await, before);
}
