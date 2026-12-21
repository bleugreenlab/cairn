use crate::common;

use std::collections::HashMap;
use std::sync::Arc;

use cairn_core::internal::execution::checkpoints::{confirm_gated_artifact, Confirmed, Confirmer};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::{
    ExecutionSnapshot, RecipeFile, RecipeNodeType, RecipeSnapshot, TriggerContext, TriggerType,
};
use cairn_core_base::storage::{LocalDb, RowExt};
use serde_json::json;

const PLAN_URI: &str = "cairn://p/cfa/1/1/planner/plan";

fn build_snapshot() -> (String, HashMap<String, String>) {
    let file = RecipeFile::from_yaml(include_str!(
        "../../../cairn-domain/tests/fixtures/legacy-recipes/build.yaml"
    ))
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

#[derive(Clone, Copy)]
struct Filing {
    parent_issue: Option<&'static str>,
    parent_thread: Option<&'static str>,
    creator_job: Option<&'static str>,
}

const THREAD_FILED: Filing = Filing {
    parent_issue: None,
    parent_thread: Some("thread-design"),
    creator_job: Some("job-design"),
};

const COORDINATOR_FILED: Filing = Filing {
    parent_issue: Some("i-2"),
    parent_thread: None,
    creator_job: Some("job-coord"),
};

const THREAD_ADOPTED: Filing = Filing {
    parent_issue: None,
    parent_thread: Some("thread-design"),
    creator_job: None,
};

fn sql_text(value: Option<&str>) -> String {
    value.map_or_else(|| "NULL".to_string(), |value| format!("'{value}'"))
}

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
    assert_confirms(&orch, &db, "run-design").await;
}

#[tokio::test]
async fn an_unrelated_thread_a_sibling_node_and_an_unrun_caller_cannot_confirm() {
    let (_temp, db, orch) = fixture(THREAD_FILED).await;
    assert_refused(&orch, &db, None, DESIGN_OR_OPERATOR).await;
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

#[tokio::test]
async fn an_adopted_childs_parent_thread_confirms_its_plan() {
    let (_temp, db, orch) = fixture(THREAD_ADOPTED).await;
    assert_refused(&orch, &db, Some("run-other"), DESIGN_OR_OPERATOR).await;
    assert_confirms(&orch, &db, "run-design").await;
}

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
    let again = confirm_gated_artifact(orch, "job-planner", &operator, None).await;
    assert!(
        matches!(&again, Ok(Confirmed::Already { at }) if *at > 1_000_000_000),
        "{again:?}"
    );
    assert_eq!(refusals(db).await, before);
}

#[tokio::test]
async fn a_reopened_gate_keeps_its_review_actions_after_pr_open() {
    let (_temp, db, orch) = fixture(THREAD_FILED).await;
    db.execute_script(
        r#"INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,status,opened_at,updated_at)
             VALUES ('mr','job-planner','p-cfa','i-1','PR','feature','main','open',1,1);
           UPDATE artifacts SET resumes_producer = 1 WHERE id = 'artifact-plan';
           INSERT INTO artifacts(id,job_id,artifact_type,data,version,output_name,confirmed,resumes_producer,created_at,updated_at)
             VALUES ('plan-v2','job-planner','plan','{"title":"Plan","content":"reopened plan"}',2,'plan',0,1,5,5);
           INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,state,created_at,kind)
             VALUES ('gate','job-planner','run-job-planner','s-job-planner','t-planner','call','{"output_name":"plan","version":2}','pending',5,'artifact_gate');"#,
    ).await.unwrap();
    for uri in [PLAN_URI, "cairn://p/cfa/1/1/planner/artifact"] {
        let read =
            crate::callback_fixtures::read_resource_as_run(&orch, uri, Some("run-design")).await;
        assert!(
            read.contains("reopened plan")
                && read.contains("Review: awaiting")
                && read.contains("(v2,"),
            "{read}"
        );
        assert!(read.contains("confirm") && read.contains("defer"), "{read}");
        assert!(!read.contains("## Pull Request"), "{read}");
    }
}

#[tokio::test]
async fn remote_plan_decisions_pin_confirmation_and_store_the_enrolled_appearance() {
    use cairn_common::identity::{
        Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
        PrincipalRef, ProofAlgorithm, VerificationMethod, VerificationRecord, VerificationStatus,
        VerificationStrength,
    };
    use cairn_core::internal::execution::{
        checkpoints::{confirm_gated_artifact_as, ConfirmTarget, Confirmer},
        gates::ask_conditions,
    };

    let (_temp, db, orch) = fixture(Filing {
        parent_issue: None,
        parent_thread: None,
        creator_job: None,
    })
    .await;
    let enrollment_id = "remote-device";
    let at = 1_800_000_000_000;
    let principal = PrincipalRef::Machine {
        device_id: "desktop-device".into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::EnrolledDeviceCredential,
        VerificationStatus::Verified,
        Some("cairn-remote-gui".into()),
        Some(enrollment_id.into()),
        Some("1".into()),
        Some(CredentialRef::new(format!("remote-client:{enrollment_id}")).unwrap()),
        VerificationStrength::new("device_holder_proof").unwrap(),
        at,
        vec![ProofAlgorithm::P256EcdsaSha256],
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::RemoteClient,
        Address::Device {
            enrollment_id: enrollment_id.into(),
        },
        verification,
        at,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
    let confirmer = Confirmer::RemoteOperator(Box::new(appearance.clone()));
    let job = "job-planner";

    for target in [
        ConfirmTarget::default(),
        ConfirmTarget {
            artifact_id: Some("stale-plan".into()),
            ..Default::default()
        },
    ] {
        assert!(confirm_gated_artifact_as(&orch, job, &confirmer, target)
            .await
            .is_err());
    }
    assert!(!plan_confirmed(&db).await);

    ask_conditions::defer_for_remote_operator(
        &orch,
        job,
        Some("plan"),
        Some(&serde_json::json!([{"fact": "clock", "notBefore": "2099-01-01T00:00:00Z"}])),
        &appearance,
    )
    .await
    .unwrap();
    assert!(!plan_confirmed(&db).await);
    confirm_gated_artifact_as(
        &orch,
        job,
        &confirmer,
        ConfirmTarget {
            artifact_id: Some("artifact-plan".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(plan_confirmed(&db).await);

    let events = cairn_db::storage::authority::list_events(&db, "default", 10)
        .await
        .unwrap();
    let decisions: Vec<_> = events
        .iter()
        .filter(|event| {
            matches!(
                event.reason.as_str(),
                "artifact_confirmed" | "artifact_deferred"
            )
        })
        .collect();
    assert_eq!(
        decisions
            .iter()
            .map(|event| event.reason.as_str())
            .collect::<Vec<_>>(),
        ["artifact_confirmed", "artifact_deferred"]
    );
    for decision in decisions {
        assert_eq!(decision.decision_actor.as_ref(), Some(&principal));
        assert_eq!(decision.appearance_snapshot.as_ref(), Some(&appearance));
        assert!(decision.summary.contains("artifact-plan"));
    }
}
