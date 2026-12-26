use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::notifications::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::RowExt;
use cairn_core_base::storage::{migrated_test_db, LocalDb, SearchIndex};
use cairn_db::stored_status::notifications as stored;
use cairn_db::turso::params;
use std::collections::HashMap;
use std::sync::Arc;

const SEED: &str = "
    INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
      VALUES ('p', 'default', 'P', 'prj', '/tmp/prj', 1, 1);
    INSERT INTO threads (id, project_id, name, status, attention, created_at, updated_at)
      VALUES ('t-design', 'p', 'design', 'active', 'none', 1, 1);
    INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
      VALUES ('i', 'p', 7, 'T', 'active', 1, 1);
    INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
      VALUES ('e', 'build', 'i', 'p', 'running', 1, 1);
    INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, current_session_id,
                      created_at, updated_at, uri_segment)
      VALUES ('j', 'e', 'i', 'p', 'Builder', 'running', 's', 1, 1, 'builder');
    INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
      VALUES ('s', 'j', 'claude', 'open', 1, 1, 1);
    INSERT INTO runs (id, job_id, project_id, issue_id, session_id, status, created_at, updated_at)
      VALUES ('r', 'j', 'p', 'i', 's', 'live', 1, 1);
    INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
      VALUES ('t1', 's', 'r', 'j', 1, 'running', 'initial', 1, 1);
    UPDATE jobs SET current_turn_id = 't1' WHERE id = 'j';";

fn test_orchestrator(db: Arc<LocalDb>) -> Orchestrator {
    test_orchestrator_with_services(db, TestServicesBuilder::new())
}

fn test_orchestrator_with_services(
    db: Arc<LocalDb>,
    services: TestServicesBuilder,
) -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let state = Arc::new(DbState::new(
        db,
        Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
    ));
    let orch = Orchestrator::builder(
        state,
        Arc::new(services.build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    orch
}

#[tokio::test]
async fn retired_agent_upgrade_defers_cleanup_and_keeps_notice_identity() {
    use cairn_config::library::{test_support, LibraryKind};

    let db = Arc::new(migrated_test_db("retired-agent-upgrade").await);
    let services = TestServicesBuilder::new().with_clock(cairn_core_base::services::RealClock);
    let orch = test_orchestrator_with_services(db.clone(), services);
    let home = &orch.config_dir;
    let checkout = home.join("project-checkout");
    let project_path = checkout.to_str().unwrap();
    db.execute(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES ('p', 'default', 'P', 'prj', ?1, 1, 1)",
        params![project_path],
    )
    .await
    .unwrap();

    let custom_agent =
        "---\nname: Custom agent\ndescription: Custom role\n---\n\nCustom instructions.";
    test_support::write_item(home, LibraryKind::Agent, "build", custom_agent);
    test_support::install_pack_lock(home, "local-pack", &[]);
    test_support::write_pack_item(
        home,
        "local-pack",
        LibraryKind::Agent,
        "executor",
        custom_agent,
    );
    std::fs::write(
        home.join("agent-pins.yaml"),
        "agents:
  build: {models: [large]}
  lead-builder: {models: [medium]}
  executor: {models: [medium]}
  plan: {models: [large]}
  report: {models: [small]}",
    )
    .unwrap();

    orch.migrate_role_model_pins().unwrap();
    let pins = cairn_config::agent_pins::load_pins(home);
    assert!(pins.agents.contains_key("report"));
    assert_eq!(
        pins.addons["team"].delegate_models,
        pins.agents["lead-builder"].models
    );
    let entries = list_operator_notifications(&orch, NotificationView::Open, None)
        .await
        .unwrap();
    let custom = entries
        .iter()
        .find(|entry| {
            entry.kind == NotificationKind::Notice && entry.summary.contains("custom agent")
        })
        .unwrap();
    assert_eq!(custom.project_id, "workspace");
    assert_eq!(custom.source_uri, "cairn://agents");
    dismiss_operator_notifications(
        &orch,
        &[Dismissal {
            project_id: custom.project_id.clone(),
            entry_key: custom.key.clone(),
        }],
    )
    .await
    .unwrap();

    std::fs::create_dir_all(checkout.join(".cairn/recipes")).unwrap();
    test_support::write_item(
        &checkout.join(".cairn"),
        LibraryKind::Agent,
        "plan",
        custom_agent,
    );
    cairn_config::library::trust::set(
        &checkout,
        "prj",
        cairn_config::library::ProjectTrust::Trusted,
    );
    for (id, reference) in [("plan-coord", "TaskPlanner"), ("alias-only", "Pr-Review")] {
        std::fs::write(
            checkout.join(".cairn/recipes").join(format!("{id}.yaml")),
            format!("cairnVersion: 1\nname: {id}\nexecution:\n  agent: {reference}\n"),
        )
        .unwrap();
    }
    test_support::install_pack_lock(home, "core", &[]);
    let stale =
        test_support::write_pack_item(home, "core", LibraryKind::Agent, "report", custom_agent);
    orch.migrate_role_model_pins().unwrap();
    assert!(cairn_config::agent_pins::load_pins(home)
        .agents
        .contains_key("report"));
    std::fs::remove_file(stale).unwrap();

    orch.migrate_role_model_pins().unwrap();
    orch.migrate_role_model_pins().unwrap();

    let pins = cairn_config::agent_pins::load_pins(home);
    for retained in ["build", "executor", "plan"] {
        assert!(pins.agents.contains_key(retained), "lost {retained}");
    }
    assert!(!pins.agents.contains_key("report"));
    assert!(!pins.agents.contains_key("lead-builder"));

    let workspace = list_operator_notifications(&orch, NotificationView::Open, Some("workspace"))
        .await
        .unwrap();
    assert!(!workspace.iter().any(|entry| entry.key == custom.key));
    assert!(workspace.iter().any(|entry| {
        entry.summary.contains("no direct replacement") && entry.summary.contains("report")
    }));
    let project = list_operator_notifications(&orch, NotificationView::Open, Some("p"))
        .await
        .unwrap();
    let recipes = project
        .iter()
        .find(|entry| entry.kind == NotificationKind::Notice)
        .unwrap();
    assert_eq!(recipes.source_uri, "cairn://p/prj/recipes");
    assert!(recipes.summary.contains("plan-coord") && recipes.summary.contains("addons"));
    assert!(!recipes.summary.contains("alias-only"));

    let all = list_operator_notifications(&orch, NotificationView::All, Some("workspace"))
        .await
        .unwrap();
    let dismissed = all.iter().find(|entry| entry.key == custom.key).unwrap();
    assert_eq!(dismissed.state, NotificationState::Dismissed);
    assert_eq!(dismissed.at, custom.at);
    cairn_config::library::trust::remove(&checkout);
}

async fn seeded(name: &str) -> (Arc<LocalDb>, Orchestrator) {
    let db = Arc::new(migrated_test_db(name).await);
    db.execute_script(SEED).await.unwrap();
    cairn_db::stored_status::jobs::seed_from_sources_for_test(&db)
        .await
        .unwrap();
    db.execute(
        "UPDATE turns SET created_at = ?1, updated_at = ?1 WHERE id = 't1'",
        (chrono::Utc::now().timestamp() - 5,),
    )
    .await
    .unwrap();
    let orch = test_orchestrator(db.clone());
    orch.process_state.set_current_turn_id("r", Some("t1"));
    (db, orch)
}

type Shown = (
    String,
    NotificationKind,
    NotificationState,
    Option<i64>,
    String,
    String,
    Option<NotificationAction>,
    bool,
);

fn shown(entries: Vec<OperatorNotification>) -> Vec<Shown> {
    let mut shown: Vec<Shown> = entries
        .into_iter()
        .map(|e| {
            (
                e.key,
                e.kind,
                e.state,
                e.state_at,
                e.summary,
                e.source_uri,
                e.action,
                e.stale,
            )
        })
        .collect();
    shown.sort_by(|a, b| a.0.cmp(&b.0));
    shown
}

async fn assert_stored_is_derived(db: &LocalDb, step: &str) {
    cairn_core_base::jobs::queries::sidebar_oracle::assert_thread_status_is_derived(db, "p", step)
        .await;
    cairn_core_base::jobs::queries::sidebar_oracle::assert_issue_status_is_derived(db, "p", step)
        .await;
    // WHY: Later issue writes move the oracle's updated_at proxy without changing the stored resolution time.
    db.execute(
        concat!(
            "UPDATE issues SET updated_at = COALESCE(merged_at, closed_at, done_at, updated_at)
          WHERE status IN (",
            cairn_db::resolved_issue_statuses_sql!(),
            ")"
        ),
        (),
    )
    .await
    .unwrap();
    let now = chrono::Utc::now().timestamp() + 1;
    let holds = HoldRegistry::default();
    let dismissals = HashMap::new();
    let read = read_project(db, db, &holds, "p", NotificationView::All, now, &dismissals)
        .await
        .unwrap();
    let derived = super::oracle::derive_snapshot(db, &holds, "p", now, &dismissals)
        .await
        .unwrap();
    let (read, derived) = (shown(read), shown(derived));
    if read != derived {
        let rows = db
            .query_all(
                "SELECT kind || ':' || source_id || ' open=' || cause_open || ' live=' || job_live
                        || ' cur=' || on_current_turn || ' bg=' || background
                        || ' resolved=' || COALESCE(resolved_at, '-')
                        || ' issue=' || COALESCE(issue_resolved_at, '-')
                   FROM operator_notifications",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        let issue = db
            .query_opt_text(
                "SELECT status || ' ' || COALESCE(merged_at, '-') || ' ' || updated_at FROM issues WHERE id = 'i'",
                (),
            )
            .await
            .unwrap();
        let differing: Vec<_> = read
            .iter()
            .map(Some)
            .chain(std::iter::repeat(None))
            .zip(derived.iter().map(Some).chain(std::iter::repeat(None)))
            .take(read.len().max(derived.len()))
            .filter(|(a, b)| a != b)
            .map(|(a, b)| format!("stored {a:?}\n derived {b:?}"))
            .collect();
        panic!(
            "after {step}:\n differing {differing:#?}\n stored  {read:#?}\n derived {derived:#?}\n rows {rows:#?}\n issue {issue:?}"
        );
    }
    let counters = db
        .query_all(
            concat!(
                "SELECT j.id, j.open_questions, j.open_permissions,
                    (SELECT COUNT(*) FROM prompts p WHERE p.turn_id = j.current_turn_id
                        AND p.response IS NULL AND p.withdrawn_at IS NULL),
                    (SELECT COUNT(*) FROM operator_notifications n
                      JOIN permission_requests pr ON pr.id=n.source_id
                      WHERE n.job_id = j.id AND n.kind = 'permission' AND n.cause_open = 1
                        AND ",
                cairn_db::permission_owns_wait_sql!(),
                "),
                    (SELECT COUNT(*) FROM permission_requests pr JOIN runs r ON r.id = pr.run_id
                      WHERE COALESCE(pr.job_id, r.job_id) = j.id AND ",
                cairn_db::pending_permission_sql!(),
                ")
               FROM jobs j"
            ),
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    [
                        row.i64(1)?,
                        row.i64(2)?,
                        row.i64(3)?,
                        row.i64(4)?,
                        row.i64(5)?,
                    ],
                ))
            },
        )
        .await
        .unwrap();
    for (job, [questions, permissions, prompts, permission_rows, requests]) in counters {
        assert!(questions >= 0 && permissions >= 0, "{job} after {step}");
        assert_eq!(
            questions, prompts,
            "{job} open_questions vs prompts after {step}"
        );
        assert_eq!(
            permissions, permission_rows,
            "{job} open_permissions after {step}"
        );
        assert_eq!(
            permissions, requests,
            "{job} open_permissions vs requests after {step}"
        );
    }
}

fn request() -> cairn_core::internal::callback::types::McpCallbackRequest {
    serde_json::from_value(serde_json::json!({
        "cwd": "/tmp/prj", "run_id": "r", "tool": "write", "payload": {}
    }))
    .unwrap()
}

fn payload(question: &str) -> cairn_core::internal::callback::types::AskUserPayload {
    serde_json::from_value(serde_json::json!({
        "questions": [{"question": question, "options": [], "multiSelect": false}]
    }))
    .unwrap()
}

async fn newest_prompt(db: &LocalDb, background: bool) -> String {
    db.query_opt_text(
        "SELECT id FROM prompts WHERE background = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
        (i64::from(background),),
    )
    .await
    .unwrap()
    .expect("the ask stored its prompt")
}

async fn ask_background(orch: &Orchestrator) -> String {
    let _ = cairn_core::authorization::prompts::ask_questions(
        orch,
        &request(),
        payload("Background?"),
        true,
        None,
    )
    .await;
    newest_prompt(&orch.db.local, true).await
}

async fn ask_blocking(orch: &Orchestrator) -> Option<String> {
    let before: i64 = orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM prompts WHERE background = 0",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    let _ = tokio::time::timeout(
        std::time::Duration::from_millis(1500),
        cairn_core::authorization::prompts::ask_questions(
            orch,
            &request(),
            payload("Blocking?"),
            false,
            Some("tool-use"),
        ),
    )
    .await;
    let after: i64 = orch
        .db
        .local
        .query_one(
            "SELECT COUNT(*) FROM prompts WHERE background = 0",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    if after > before {
        Some(newest_prompt(&orch.db.local, false).await)
    } else {
        None
    }
}

async fn answer(orch: &Orchestrator, prompt_id: &str) {
    let _ = cairn_core::authorization::prompts::answer_prompt_payload(
        orch,
        prompt_id,
        &serde_json::json!({"answer": "yes"}),
        cairn_core::turns::queries::ResolutionProvenance::new(
            cairn_common::identity::AppearanceTransport::ResourcePatch,
            Some("cairn://p/prj/7/1/reviewer".into()),
        ),
    )
    .await;
}

async fn withdraw(db: &LocalDb, prompt_id: &str) {
    let prompt_id = prompt_id.to_string();
    db.write(|conn| {
        let prompt_id = prompt_id.clone();
        Box::pin(async move {
            cairn_core::authorization::prompts::withdraw_prompt_conn_for_test(
                conn,
                &prompt_id,
                cairn_core_base::handoff::WithdrawalCause::OperatorStop,
                chrono::Utc::now().timestamp(),
                &cairn_core::internal::agent_process::process::AgentProcessState::default(),
            )
            .await
            .map(|(withdrew, _)| withdrew)
        })
    })
    .await
    .unwrap();
}

async fn job_status(
    db: &LocalDb,
    from: cairn_core::models::JobStatus,
    to: cairn_core::models::JobStatus,
) {
    db.write(|conn| {
        let (from, to) = (from.clone(), to.clone());
        Box::pin(async move {
            cairn_workflow::advancement::recompute::write_job_status(conn, "j", &from, &to).await
        })
    })
    .await
    .unwrap();
}

async fn write_artifact(db: &LocalDb) -> String {
    db.write(|conn| {
        Box::pin(async move {
            cairn_core::artifacts::writes::insert_next_artifact_version(
                conn, "j", "plan", "plan", "{}", false, None, None,
            )
            .await
            .map(|artifact| artifact.artifact_id)
        })
    })
    .await
    .unwrap()
}

async fn confirm_artifact(db: &LocalDb) {
    db.write(|conn| {
        Box::pin(async move {
            cairn_workflow::checkpoints::confirm_latest_artifact_conn(conn, "j", None)
                .await
                .map(|_| ())
        })
    })
    .await
    .unwrap();
}

async fn assert_reviews(db: &LocalDb, expected: Option<(&str, Option<Vec<ReviewWait>>)>) {
    let now = chrono::Utc::now().timestamp();
    let holds = HoldRegistry::default();
    let dismissals = HashMap::new();
    let oracle = super::oracle::derive_snapshot(db, &holds, "p", now, &dismissals)
        .await
        .unwrap();
    let reviews = |entries: Vec<OperatorNotification>| {
        entries
            .into_iter()
            .filter(|e| e.kind == NotificationKind::AwaitingReview)
            .collect::<Vec<_>>()
    };
    let oracle = reviews(oracle);
    for view in [NotificationView::Open, NotificationView::All] {
        let stored = reviews(
            read_project(db, db, &holds, "p", view, now, &dismissals)
                .await
                .unwrap(),
        );
        assert_eq!(stored, oracle);
        assert_eq!(
            stored.len(),
            usize::from(expected.is_some()),
            "{view:?}: {stored:#?}"
        );
        if let Some((key, waits)) = &expected {
            let row = &stored[0];
            assert_eq!(&row.key, key);
            assert_eq!(row.summary, "#7 T");
            assert_eq!(row.source_uri, "cairn://p/prj/7/1/builder/plan");
            assert_eq!(&row.deferred_until, waits);
        }
    }
}

fn assert_review_announced() {
    let announced = cairn_db::stored_status::take_delivered_on_this_thread();
    assert!(
        announced.contains(&(
            cairn_core::notifications::PROJECTION.to_string(),
            "p".to_string()
        )),
        "{announced:?}"
    );
}

#[tokio::test]
async fn review_visibility_and_deferral_follow_the_pending_version() {
    use cairn_core::execution::gates::ask_conditions::defer;
    use serde_json::json;

    let (db, orch) = seeded("stored-review.db").await;
    db.execute_script(
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
         VALUES ('i-parent', 'p', 8, 'Parent', 'active', 1, 1);
         INSERT INTO jobs (id, issue_id, project_id, node_name, status, current_session_id,
                           created_at, updated_at, uri_segment)
         VALUES ('j-parent', 'i-parent', 'p', 'Coordinator', 'running', 's-parent', 1, 1, 'coordinator');
         INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
         VALUES ('s-parent', 'j-parent', 'claude', 'open', 1, 1, 1);
         UPDATE issues SET parent_thread_id = 't-design' WHERE id = 'i';",
    )
    .await
    .unwrap();
    let _ = cairn_db::stored_status::take_delivered_on_this_thread();
    let v1 = write_artifact(&db).await;
    assert_review_announced();
    assert_reviews(&db, None).await;
    db.execute(
        "UPDATE issues SET parent_thread_id = NULL, parent_issue_id = 'i-parent' WHERE id = 'i'",
        (),
    )
    .await
    .unwrap();
    assert_reviews(&db, None).await;
    db.execute(
        "UPDATE jobs SET status = 'cancelled' WHERE id = 'j-parent'",
        (),
    )
    .await
    .unwrap();
    let key_v1 = format!("review:{v1}");
    assert_reviews(&db, Some((&key_v1, None))).await;

    let due = orch.services.clock.now() + 3_600;
    let iso = chrono::DateTime::from_timestamp(due, 0)
        .unwrap()
        .to_rfc3339();
    let clock = json!({"fact": "clock", "notBefore": iso});
    let merge =
        json!({"fact": "issue_resolution", "issue": "cairn://p/prj/8", "resolution": "merged"});
    let time = ReviewWait::Clock { at: due };
    let fact = ReviewWait::Fact {
        text: "prj/8 merges".to_owned(),
    };
    for (clauses, expected) in [
        (json!([clock]), vec![time.clone()]),
        (json!([merge]), vec![fact.clone()]),
        (json!([clock, merge]), vec![time, fact]),
    ] {
        let _ = cairn_db::stored_status::take_delivered_on_this_thread();
        defer(
            &orch,
            &db,
            "j",
            Some("plan"),
            Some(&clauses),
            Some("operator".to_owned()),
            false,
        )
        .await
        .unwrap();
        assert_review_announced();
        assert_reviews(&db, Some((&key_v1, Some(expected)))).await;
    }

    let _ = cairn_db::stored_status::take_delivered_on_this_thread();
    let v2 = write_artifact(&db).await;
    assert_review_announced();
    let key_v2 = format!("review:{v2}");
    assert_reviews(&db, Some((&key_v2, None))).await;

    let _ = cairn_db::stored_status::take_delivered_on_this_thread();
    defer(
        &orch,
        &db,
        "j",
        Some("plan"),
        Some(&json!([clock])),
        None,
        false,
    )
    .await
    .unwrap();
    assert_review_announced();
    let condition = db
        .query_opt_text(
            "SELECT id FROM ask_conditions WHERE ask_id = ?1 AND fired_at IS NULL",
            (v2,),
        )
        .await
        .unwrap()
        .unwrap();
    assert_reviews(
        &db,
        Some((&key_v2, Some(vec![ReviewWait::Clock { at: due }]))),
    )
    .await;
    let _ = cairn_db::stored_status::take_delivered_on_this_thread();
    gate_pass(&orch, due).await;
    assert_review_announced();
    let resurfaced_key = format!("{key_v2}:{condition}");
    assert_reviews(&db, Some((&resurfaced_key, None))).await;

    let _ = cairn_db::stored_status::take_delivered_on_this_thread();
    confirm_artifact(&db).await;
    assert_review_announced();
    assert_reviews(&db, None).await;
}

fn proposer() -> cairn_core::tenets::Proposer {
    cairn_core::tenets::Proposer {
        project_id: "p".into(),
        thread_id: "t-design".into(),
        principal: cairn_common::identity::PrincipalRef::Agent {
            node: "cairn://p/prj/design".into(),
            run_id: Some("run-1".into()),
        },
    }
}

async fn propose(orch: &Orchestrator, n: usize) -> i64 {
    cairn_core::tenets::propose(
        &orch.db.local,
        &*orch.services.emitter,
        chrono::Utc::now().timestamp(),
        &proposer(),
        cairn_core::tenets::Proposal {
            statement: format!("Tenet number {n} holds."),
            rationale: None,
            supersedes: Vec::new(),
            origin: cairn_core::tenets::TenetOrigin::Standing,
        },
    )
    .await
    .unwrap()
    .number
}

async fn withdraw_tenet(orch: &Orchestrator, number: i64) {
    let _ = cairn_core::tenets::withdraw(
        &orch.db.local,
        &*orch.services.emitter,
        chrono::Utc::now().timestamp(),
        "p",
        number,
        "t-design",
    )
    .await;
}

async fn file_permission(db: &LocalDb, id: &str) {
    file_permission_input(db, id, "{}").await;
}

async fn file_permission_input(db: &LocalDb, id: &str, input: &'static str) {
    let id = id.to_string();
    db.write(|conn| {
        let id = id.clone();
        Box::pin(async move {
            let now = chrono::Utc::now().timestamp();
            conn.execute(
                "INSERT INTO permission_requests (id, run_id, job_id, tool_use_id, tool_name,
                     tool_input, status, created_at)
                 VALUES (?1, 'r', 'j', ?1, 'Bash', ?3, 'pending', ?2)",
                (id.as_str(), now, input),
            )
            .await?;
            stored::permission_filed(conn, &id, Some("j"), now)
                .await
                .map(|_| ())
        })
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn an_independent_queue_card_is_in_both_notification_snapshots() {
    let (db, _) = seeded("notifications-independent-queue-card.db").await;
    file_permission_input(
        &db,
        "queue-card",
        r#"{"kind":"authority_request","queue_move_ask":true}"#,
    )
    .await;
    assert_stored_is_derived(&db, "independent queue card filed").await;
    assert_eq!(
        db.query_opt_i64("SELECT open_permissions FROM jobs WHERE id='j'", ())
            .await
            .unwrap(),
        Some(0)
    );
}

async fn answer_permission(orch: &Orchestrator, id: &str) {
    let _ = cairn_workflow::turns::record_permission_response(
        &orch.db.local,
        id,
        "approved",
        "{}",
        chrono::Utc::now().timestamp() as i32,
        &*orch.services.emitter,
    )
    .await;
}

async fn resolve_issue(orch: &Orchestrator) {
    cairn_core::issues::crud::resolve(
        &orch.db.local,
        &cairn_core_base::services::RealClock,
        "i",
        cairn_core::transitions::Resolution::Merged,
        "device",
    )
    .await
    .unwrap();
}

async fn unresolve_issue(orch: &Orchestrator) {
    cairn_core::issues::crud::unresolve(&orch.db.local, &cairn_core_base::services::RealClock, "i")
        .await
        .unwrap();
}

async fn next_turn(orch: &Orchestrator) -> String {
    let orch2 = orch.clone();
    let turn = tokio::task::spawn_blocking(move || {
        cairn_core::execution::jobs::create_followup_turn(
            &orch2,
            "s",
            "j",
            false,
            cairn_core::models::TurnStartReason::FollowUp,
        )
    })
    .await
    .unwrap()
    .unwrap();
    orch.process_state.set_current_turn_id("r", Some(&turn));
    turn
}

async fn cancel_turns(orch: &Orchestrator) {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::internal::orchestrator::lifecycle::cancel_open_input_and_live_turns_for_job(
            &orch, "j",
        )
    })
    .await
    .unwrap()
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_writer_family_stores_what_the_oracle_derives() {
    let (db, orch) = seeded("stored-table").await;
    assert_stored_is_derived(&db, "seed").await;

    let background = ask_background(&orch).await;
    assert_stored_is_derived(&db, "background ask").await;
    answer(&orch, &background).await;
    assert_stored_is_derived(&db, "background answer").await;

    let crash = {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core::internal::orchestrator::lifecycle::finalize_run(
                &orch,
                "r",
                cairn_core::models::RunStatus::Crashed,
            )
        })
    };
    crash.await.unwrap();
    assert!(
        open_failures(&db).await.is_empty(),
        "an owed crash is no entry"
    );
    assert_eq!(debt(&db, "t1").await.0, 0);
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    next_turn(&orch).await;
    assert_stored_is_derived(&db, "successor turn").await;

    if let Some(blocking) = ask_blocking(&orch).await {
        assert_stored_is_derived(&db, "blocking ask").await;
        job_status(
            &db,
            cairn_core::models::JobStatus::Running,
            cairn_core::models::JobStatus::Complete,
        )
        .await;
        assert_stored_is_derived(&db, "job ended").await;
        job_status(
            &db,
            cairn_core::models::JobStatus::Complete,
            cairn_core::models::JobStatus::Running,
        )
        .await;
        assert_stored_is_derived(&db, "job resumed").await;
        cancel_turns(&orch).await;
        assert_stored_is_derived(&db, "turns cancelled").await;
        withdraw(&db, &blocking).await;
        assert_stored_is_derived(&db, "withdraw after the stop").await;
    }

    let number = propose(&orch, 1).await;
    assert_stored_is_derived(&db, "tenet proposed").await;
    withdraw_tenet(&orch, number).await;
    assert_stored_is_derived(&db, "tenet withdrawn").await;

    write_artifact(&db).await;
    assert_stored_is_derived(&db, "artifact awaiting review").await;
    write_artifact(&db).await;
    assert_stored_is_derived(&db, "newer version replaces the review").await;
    confirm_artifact(&db).await;
    assert_stored_is_derived(&db, "artifact confirmed").await;

    file_permission(&db, "perm-1").await;
    assert_stored_is_derived(&db, "permission filed").await;
    answer_permission(&orch, "perm-1").await;
    assert_stored_is_derived(&db, "permission answered").await;

    write_artifact(&db).await;
    resolve_issue(&orch).await;
    assert_stored_is_derived(&db, "issue resolved").await;
    unresolve_issue(&orch).await;
    assert_stored_is_derived(&db, "issue reopened").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_open_view_skips_the_resolved_statements() {
    let (db, orch) = seeded("stored-view-statements").await;
    let withdrawn = propose(&orch, 1).await;
    withdraw_tenet(&orch, withdrawn).await;
    propose(&orch, 2).await;
    let now = chrono::Utc::now().timestamp() + 1;
    let (holds, dismissals) = (HoldRegistry::default(), HashMap::new());
    // WHY: Background work shares this statement counter and can only add reads.
    let mut read = Vec::new();
    for view in [NotificationView::Open, NotificationView::All] {
        let mut counted = Vec::new();
        let mut entries = Vec::new();
        for _ in 0..8 {
            let before = db.read_statement_count();
            entries = read_project(&db, &db, &holds, "p", view, now, &dismissals)
                .await
                .unwrap();
            counted.push(db.read_statement_count() - before);
        }
        read.push((counted.into_iter().min().unwrap(), entries));
    }
    let [(open_statements, open), (all_statements, all)] = <[_; 2]>::try_from(read).unwrap();
    assert_eq!(
        (open_statements, all_statements),
        (OPEN_VIEW_STATEMENTS, OPEN_VIEW_STATEMENTS + 2)
    );
    assert!(all.iter().any(|entry| !entry.is_open()), "{all:#?}");
    let since = now - RECENT_WINDOW_SECS;
    let open = select_view(&open, NotificationView::Open, since);
    assert!(!open.is_empty());
    assert_eq!(
        shown(open),
        shown(select_view(&all, NotificationView::Open, since))
    );
}

const OPEN_VIEW_STATEMENTS: usize = 6;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_random_sequence_of_writers_keeps_stored_equal_to_derived() {
    let (db, orch) = seeded("stored-random").await;
    let mut state: u64 = 0x7687;
    let mut next = move |bound: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % bound
    };
    let mut prompts: Vec<String> = Vec::new();
    let mut tenets: Vec<i64> = Vec::new();
    let mut ended = false;
    let mut resolved = false;
    let mut permissions = 0;
    for step in 0..200 {
        let pick = next(14);
        let label = match pick {
            0 => {
                prompts.push(ask_background(&orch).await);
                "ask (background)"
            }
            1 => {
                if let Some(id) = ask_blocking(&orch).await {
                    prompts.push(id);
                }
                "ask (blocking)"
            }
            2 | 3 if !prompts.is_empty() => {
                let id = prompts[next(prompts.len() as u64) as usize].clone();
                answer(&orch, &id).await;
                "answer, or answer again"
            }
            4 if !prompts.is_empty() => {
                let id = prompts[next(prompts.len() as u64) as usize].clone();
                withdraw(&db, &id).await;
                "withdraw, or withdraw after an answer"
            }
            5 => {
                cancel_turns(&orch).await;
                "cancel the job's live turns"
            }
            6 => {
                next_turn(&orch).await;
                "new turn, or the open head"
            }
            7 => {
                let (from, to) = if ended {
                    (
                        cairn_core::models::JobStatus::Complete,
                        cairn_core::models::JobStatus::Running,
                    )
                } else {
                    (
                        cairn_core::models::JobStatus::Running,
                        cairn_core::models::JobStatus::Complete,
                    )
                };
                job_status(&db, from, to).await;
                ended = !ended;
                "end or resume the job"
            }
            8 => {
                permissions += 1;
                file_permission(&db, &format!("perm-{permissions}")).await;
                "permission filed"
            }
            9 if permissions > 0 => {
                let id = format!("perm-{}", 1 + next(permissions));
                answer_permission(&orch, &id).await;
                "permission answered"
            }
            10 => {
                write_artifact(&db).await;
                "artifact written"
            }
            11 => {
                confirm_artifact(&db).await;
                "artifact confirmed"
            }
            12 => {
                if resolved {
                    unresolve_issue(&orch).await;
                } else {
                    resolve_issue(&orch).await;
                }
                resolved = !resolved;
                "issue resolved or reopened"
            }
            _ => {
                if tenets.is_empty() || next(2) == 0 {
                    tenets.push(propose(&orch, step).await);
                    "tenet proposed"
                } else {
                    let number = tenets.remove(0);
                    withdraw_tenet(&orch, number).await;
                    "tenet withdrawn"
                }
            }
        };
        assert_stored_is_derived(&db, &format!("step {step}: {label}")).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_random_sequence_on_a_thread_job_keeps_its_thread_row_derived() {
    let (db, orch) = seeded("stored-thread-random").await;
    db.execute_script("UPDATE jobs SET thread_id = 't-design' WHERE id = 'j'")
        .await
        .unwrap();
    let check = |step: String| {
        let db = db.clone();
        async move {
            cairn_core_base::jobs::queries::sidebar_oracle::assert_thread_status_is_derived(
                &db, "p", &step,
            )
            .await
        }
    };
    check("seed".into()).await;
    let mut state: u64 = 0x2b;
    let mut next = move |bound: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % bound
    };
    let mut prompts: Vec<String> = Vec::new();
    let mut permissions = 0;
    for step in 0..80 {
        let label = match next(8) {
            0 => {
                prompts.push(ask_background(&orch).await);
                "ask (background)"
            }
            1 => {
                if let Some(id) = ask_blocking(&orch).await {
                    prompts.push(id);
                }
                "ask (blocking)"
            }
            2 if !prompts.is_empty() => {
                let id = prompts[next(prompts.len() as u64) as usize].clone();
                answer(&orch, &id).await;
                "answer"
            }
            3 => {
                cancel_turns(&orch).await;
                "cancel the job's live turns"
            }
            4 => {
                next_turn(&orch).await;
                "new turn"
            }
            5 => {
                permissions += 1;
                file_permission(&db, &format!("perm-{permissions}")).await;
                "permission filed"
            }
            6 if permissions > 0 => {
                let id = format!("perm-{}", 1 + next(permissions));
                answer_permission(&orch, &id).await;
                "permission answered"
            }
            _ => {
                propose(&orch, step).await;
                "tenet proposed"
            }
        };
        check(format!("step {step}: {label}")).await;
        cairn_core_base::jobs::queries::sidebar_oracle::assert_issue_status_is_derived(
            &db,
            "p",
            &format!("thread walk step {step}: {label}"),
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn boot_clears_the_checks_glyph_an_attempt_left_by_a_dead_process_shows() {
    let (db, orch) = seeded("stored-boot-checks").await;
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "INSERT INTO turn_end_check_attempts (id, job_id, state, created_at, updated_at)
                 VALUES ('attempt', 'j', 'runtime_started', 1, 1)",
                (),
            )
            .await?;
            conn.execute(
                "UPDATE jobs SET turn_end_check_attempt_id = 'attempt' WHERE id = 'j'",
                (),
            )
            .await?;
            cairn_db::stored_status::jobs::set_turn_end_attempt_state(
                conn,
                "j",
                Some("runtime_started"),
            )
            .await
            .map(|_| ())
        })
    })
    .await
    .unwrap();
    let checks_running = |db: Arc<LocalDb>| async move {
        let rows = cairn_core_base::jobs::queries::issue_status_indicators(&db, "p")
            .await
            .unwrap();
        serde_json::to_value(&rows).unwrap()[0]["checksRunning"] == true
    };
    assert!(
        checks_running(db.clone()).await,
        "in flight before the restart"
    );
    cairn_core_base::jobs::queries::sidebar_oracle::assert_issue_status_is_derived(
        &db,
        "p",
        "in flight",
    )
    .await;

    cairn_core::execution::checks_turn_end::reconcile_turn_end_attempts_on_startup(&orch).await;

    assert!(!checks_running(db.clone()).await, "boot cleared it");
    cairn_core_base::jobs::queries::sidebar_oracle::assert_issue_status_is_derived(
        &db,
        "p",
        "after boot",
    )
    .await;
}

#[tokio::test]
async fn a_rolled_back_write_stores_and_announces_nothing() {
    let db = migrated_test_db("stored-rollback").await;
    db.execute_script(SEED).await.unwrap();
    let _ = cairn_db::stored_status::take_delivered_on_this_thread();
    let failed = db
        .write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO prompts (id, run_id, job_id, questions, created_at, turn_id, uri_segment, background)
                     VALUES ('p-rolled', 'r', 'j', '[]', 5, 't1', 'q-1', 0)",
                    (),
                )
                .await?;
                let _ = stored::question_asked(
                    conn,
                    &stored::Cause {
                        source_id: "p-rolled",
                        project_id: "p",
                        job_id: Some("j"),
                        turn_id: Some("t1"),
                        issue_id: Some("i"),
                        at: 5,
                    },
                    true,
                    false,
                )
                .await?;
                Err::<(), _>(cairn_core_base::storage::DbError::internal("the write fails after its setter"))
            })
        })
        .await;
    assert!(failed.is_err());
    let rows: i64 = db
        .query_one("SELECT COUNT(*) FROM operator_notifications", (), |row| {
            row.i64(0)
        })
        .await
        .unwrap();
    let counter: i64 = db
        .query_one(
            "SELECT open_questions FROM jobs WHERE id = 'j'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!((rows, counter), (0, 0));
    assert!(cairn_db::stored_status::take_delivered_on_this_thread().is_empty());
}

#[tokio::test]
async fn the_backfill_stores_what_the_oracle_derives_from_legacy_rows() {
    use cairn_db::storage::{MigrationRunner, TURSO_MIGRATIONS};
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("stored-backfill.turso.db"))
        .await
        .unwrap();
    let first = "operator_notifications";
    let before: Vec<_> = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != first)
        .copied()
        .collect();
    let rest: Vec<_> = TURSO_MIGRATIONS
        .iter()
        .skip_while(|migration| migration.name() != first)
        .copied()
        .collect();
    assert!(!rest.is_empty(), "the registry names {first}");
    MigrationRunner::new(before).run(&db).await.unwrap();
    let now = chrono::Utc::now().timestamp();
    db.execute_script(SEED).await.unwrap();
    db.execute_script(format!(
        "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, end_reason,
                            created_at, ended_at, updated_at)
           VALUES ('t2', 's', 'r', 'j', 2, 'interrupted', 'follow_up', 'crash', {n}, {n}, {n});
         UPDATE turns SET state = 'complete', ended_at = 2 WHERE id = 't1';
         UPDATE jobs SET current_turn_id = 't2' WHERE id = 'j';
         INSERT INTO prompts (id, run_id, job_id, questions, created_at, turn_id, uri_segment, background)
           VALUES ('q-open', 'r', 'j', '[{{\"question\":\"Open?\"}}]', {n}, 't2', 'q-1', 0),
                  ('q-old', 'r', 'j', '[{{\"question\":\"Old?\"}}]', {n}, 't1', 'q-2', 0),
                  ('q-bg', 'r', 'j', '[{{\"question\":\"Bg?\"}}]', {n}, 't1', 'q-3', 1);
         INSERT INTO prompts (id, run_id, job_id, questions, created_at, answered_at, response, turn_id, uri_segment, background)
           VALUES ('q-done', 'r', 'j', '[{{\"question\":\"Done?\"}}]', {n}, {n}, '[]', 't2', 'q-4', 0);
         INSERT INTO permission_requests (id, run_id, job_id, tool_use_id, tool_name, tool_input, status, created_at)
           VALUES ('perm-open', 'r', 'j', 'u1', 'Bash', '{{}}', 'pending', {n});
         INSERT INTO tenets (id, project_id, number, proposing_thread_id, statement, status, origin,
                             proposer_principal_json, created_at, updated_at)
           VALUES ('tn-1', 'p', 1, 't-design', 'Proposed.', 'proposed', 'standing', '{{}}', {n}, {n});
         INSERT INTO jobs (id, execution_id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
           VALUES ('j-pr', 'e', 'i', 'p', 'Shipper', 'running', 1, 1, 'shipper');
         INSERT INTO artifacts (id, job_id, artifact_type, data, version, output_name, confirmed, created_at, updated_at)
           VALUES ('a1', 'j', 'plan', '{{}}', 1, 'plan', 0, {n}, {n}),
                  ('a-pr', 'j-pr', 'pr', '{{}}', 1, 'create-pr', 0, {n}, {n});
         INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch,
                                     status, merge_method, checks_status, github_mergeable, opened_at, updated_at)
           VALUES ('mr', 'j-pr', 'p', 'i', 'Ship it', 'feature', 'main', 'open', 'rebase', 'passed',
                   'MERGEABLE', {n}, {n});",
        n = now
    ))
    .await
    .unwrap();
    let pr_migration = rest
        .iter()
        .copied()
        .find(|migration| migration.name() == "pr_ready_detail")
        .expect("the registry names pr_ready_detail");
    MigrationRunner::new(rest).run(&db).await.unwrap();
    assert_stored_is_derived(&db, "backfill").await;

    async fn details(db: &LocalDb) -> Vec<(String, String)> {
        db.query_all(
            "SELECT kind || ':' || source_id, detail_json FROM operator_notifications ORDER BY 1",
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap()
    }
    async fn pr_detail(db: &LocalDb) -> String {
        db.query_one(
            "SELECT detail_json FROM operator_notifications WHERE kind = 'pr_ready' AND source_id = 'mr'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
    }
    let backfilled = details(&db).await;
    db.execute_script(pr_migration.sql()).await.unwrap();
    assert_eq!(details(&db).await, backfilled, "a second run");
    let stored_json = pr_detail(&db).await;
    db.execute(
        "DELETE FROM operator_notifications WHERE kind = 'pr_ready'",
        (),
    )
    .await
    .unwrap();
    db.write(|conn| Box::pin(async move { stored::pr_row_opened(conn, "mr").await.map(|_| ()) }))
        .await
        .unwrap();
    let live_json = pr_detail(&db).await;
    let parse = |json: &str| serde_json::from_str::<stored::PrDetail>(json).unwrap();
    assert_eq!(parse(&stored_json), parse(&live_json));
    assert_eq!(stored_json, live_json);
    assert_eq!(parse(&stored_json).title, "Ship it");
}

async fn failures(db: &LocalDb) -> Vec<(String, NotificationState, String)> {
    read_project(
        db,
        db,
        &HoldRegistry::default(),
        "p",
        NotificationView::All,
        chrono::Utc::now().timestamp() + 1,
        &HashMap::new(),
    )
    .await
    .unwrap()
    .into_iter()
    .filter(|entry| entry.kind == NotificationKind::AgentFailed)
    .map(|entry| (entry.key, entry.state, entry.summary))
    .collect()
}

async fn open_failures(db: &LocalDb) -> Vec<(String, NotificationState, String)> {
    failures(db)
        .await
        .into_iter()
        .filter(|(_, state, _)| *state == NotificationState::Open)
        .collect()
}

async fn debt(db: &LocalDb, turn: &str) -> (i64, Option<i64>, String) {
    db.query_one(
        "SELECT cause_open, owed_until, detail_json FROM operator_notifications
          WHERE kind = 'agent_failed' AND source_id = ?1",
        (turn.to_string(),),
        |row| Ok((row.i64(0)?, row.opt_i64(1)?, row.text(2)?)),
    )
    .await
    .unwrap()
}

async fn crash_t1(orch: &Orchestrator) -> i64 {
    let writer = orch.clone();
    tokio::task::spawn_blocking(move || {
        cairn_core::internal::orchestrator::lifecycle::interrupt_turn(
            &writer,
            "t1",
            Some(cairn_core::models::TurnEndReason::Crash),
        )
    })
    .await
    .unwrap()
    .unwrap();
    orch.db
        .local
        .query_one("SELECT ended_at FROM turns WHERE id = 't1'", (), |row| {
            row.i64(0)
        })
        .await
        .unwrap()
}

async fn unowned_sweep(orch: &Orchestrator, now: i64) {
    let orch = orch.clone();
    tokio::task::spawn_blocking(move || {
        let db = orch.db.local.clone();
        cairn_core::internal::orchestrator::lifecycle::sweep_unowned_running_in(&orch, &db, now)
            .unwrap()
    })
    .await
    .unwrap();
}

async fn gate_pass(orch: &Orchestrator, now: i64) {
    cairn_core::execution::gates::sweep::sweep_at(orch, now)
        .await
        .unwrap();
}

async fn claim_retry(orch: &Orchestrator) -> String {
    let (orch, db) = (orch.clone(), orch.db.local.clone());
    tokio::task::spawn_blocking(move || {
        cairn_core::execution::jobs::claim_retry_successor_if_head_matches(
            &orch, db, "j", "s", "t1",
        )
    })
    .await
    .unwrap()
    .unwrap()
    .expect("the retry claims its successor")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_crash_the_sweep_recovers_never_shows_an_open_failure() {
    let (db, orch) = seeded("stored-owed-recovered").await;
    let ended = crash_t1(&orch).await;
    let deadline = ended + cairn_core::internal::orchestrator::lifecycle::UNOWNED_OWED_SECS;
    let (cause_open, owed_until, detail) = debt(&db, "t1").await;
    assert_eq!((cause_open, owed_until), (0, Some(deadline)));
    assert!(
        detail.contains("\"owed_by\":\"unowned_running\""),
        "{detail}"
    );
    assert!(failures(&db).await.is_empty(), "after the failure write");

    unowned_sweep(&orch, ended + 10).await;
    assert!(failures(&db).await.is_empty(), "inside the grace");
    gate_pass(&orch, deadline - 1).await;
    assert!(
        failures(&db).await.is_empty(),
        "a gate pass before the deadline"
    );

    claim_retry(&orch).await;
    let shown = failures(&db).await;
    assert_eq!(shown.len(), 1, "{shown:#?}");
    assert_eq!(shown[0].1, NotificationState::Resolved);
    assert_eq!(
        debt(&db, "t1").await.1,
        None,
        "the successor settled the debt"
    );
    gate_pass(&orch, deadline + 60).await;
    assert!(
        open_failures(&db).await.is_empty(),
        "a settled debt never lapses"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_spent_budget_at_the_failure_write_opens_at_once() {
    let (db, orch) = seeded("stored-owed-spent").await;
    db.execute_script(
        "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                            end_reason, created_at, ended_at, updated_at)
           VALUES ('t0b', 's', 'r', 'j', 101, 'interrupted', 'retry', 'provider_failure', 1, 1, 1),
                  ('t0c', 's', 'r', 'j', 102, 'interrupted', 'retry', 'provider_failure', 1, 1, 1);
         UPDATE turns SET predecessor_id = 't0b' WHERE id = 't0c';
         UPDATE turns SET start_reason = 'retry', predecessor_id = 't0c' WHERE id = 't1';",
    )
    .await
    .unwrap();
    crash_t1(&orch).await;
    assert_eq!(debt(&db, "t1").await.1, None, "nothing is owed");
    let open = open_failures(&db).await;
    assert_eq!(open.len(), 1, "{open:#?}");
    assert_eq!(open[0].0, "agent_failed:t1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_debt_nothing_settles_opens_at_its_deadline_and_is_announced() {
    let (db, orch) = seeded("stored-owed-lapsed").await;
    let ended = crash_t1(&orch).await;
    let deadline = ended + cairn_core::internal::orchestrator::lifecycle::UNOWNED_OWED_SECS;
    assert_eq!(
        cairn_core::execution::gates::sweep::next_gate_due_after(&orch, ended).await,
        Some(deadline),
        "the gate loop sleeps until the deadline"
    );

    db.execute("UPDATE runs SET status = 'crashed' WHERE id = 'r'", ())
        .await
        .unwrap();
    unowned_sweep(&orch, ended + 60).await;
    assert!(
        failures(&db).await.is_empty(),
        "the sweep leaves a dead provider"
    );
    gate_pass(&orch, deadline - 1).await;
    assert!(failures(&db).await.is_empty(), "before the deadline");

    let _ = cairn_db::stored_status::take_delivered_on_this_thread();
    gate_pass(&orch, deadline).await;
    let announced = cairn_db::stored_status::take_delivered_on_this_thread();
    assert!(
        announced.contains(&(
            cairn_core::notifications::PROJECTION.to_string(),
            "p".to_string()
        )),
        "{announced:?}"
    );
    let open = open_failures(&db).await;
    assert_eq!(open.len(), 1, "{open:#?}");
    assert_eq!(open[0].0, "agent_failed:t1");
    assert_eq!(debt(&db, "t1").await.1, None);
    assert_eq!(
        cairn_core::execution::gates::sweep::next_gate_due_after(&orch, deadline).await,
        None
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_launch_opens_until_the_jobs_next_turn() {
    let (db, _orch) = seeded("stored-launch-refused").await;
    let refuse = |reason: &'static str, at: i64| {
        let db = db.clone();
        async move {
            db.write(|conn| {
                Box::pin(async move { stored::launch_refused(conn, "j", reason, at).await })
            })
            .await
            .unwrap()
        }
    };
    let now = chrono::Utc::now().timestamp();
    let reason = "The Claude account selected for this execution is unavailable for opus.";
    assert!(refuse(reason, now).await.changed);
    assert!(
        !refuse(reason, now + 1).await.changed,
        "a repeat is a no-op"
    );
    let open = open_failures(&db).await;
    assert_eq!(open.len(), 1, "{open:#?}");
    assert_eq!(open[0].0, "agent_failed:launch_refused:j");
    assert!(
        open[0].2.ends_with(&format!("could not launch: {reason}")),
        "{}",
        open[0].2
    );

    db.execute_script(
        "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('t2', 's', 'r', 'j', 2, 'running', 'resume', 1, 1);",
    )
    .await
    .unwrap();
    let started = db
        .write(|conn| Box::pin(async move { stored::turn_started(conn, "j", "t2", now + 2).await }))
        .await
        .unwrap();
    assert!(started.changed);
    assert!(
        open_failures(&db).await.is_empty(),
        "the next turn resolves it"
    );

    assert!(
        refuse(reason, now + 3).await.changed,
        "a later refusal reopens it"
    );
    assert_eq!(open_failures(&db).await.len(), 1);
}

#[tokio::test]
async fn upgrade_reconciles_owned_question_history_without_changing_its_sources() {
    use cairn_db::storage::{MigrationRunner, TURSO_MIGRATIONS};

    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("owned-questions.turso.db"))
        .await
        .unwrap();
    let cut = TURSO_MIGRATIONS
        .iter()
        .position(|migration| migration.name() == "owned_question_wakes")
        .unwrap();
    MigrationRunner::new(TURSO_MIGRATIONS[..cut].to_vec())
        .run(&db)
        .await
        .unwrap();
    db.execute_script(SEED).await.unwrap();
    let now = chrono::Utc::now().timestamp();
    db.execute_script(format!(
        "UPDATE issues SET parent_thread_id='t-design' WHERE id='i';
         INSERT INTO jobs (id, project_id, thread_id, status, created_at, updated_at, uri_segment)
           VALUES ('thread-job','p','t-design','running',1,1,'thread');
         INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at)
           VALUES ('thread-run','thread-job','p','live',1,1);
         INSERT INTO prompts (id, run_id, job_id, questions, created_at, turn_id, uri_segment, background)
           VALUES ('pending','r','j','[]',{now},'t1','q-1',0),
                  ('resolved','r','j','[]',{now},'t1','q-2',0),
                  ('fallback','r','j','[]',{now},'t1','q-3',0),
                  ('unowned','thread-run','thread-job','[]',{now},NULL,'q-1',1);
         UPDATE prompts SET answered_at={now}, response='[]' WHERE id='resolved';
         INSERT INTO operator_notifications
           (kind,source_id,project_id,job_id,issue_id,turn_id,at,cause_open,on_current_turn,background,resolved_at)
           VALUES ('question','pending','p','j','i','t1',{now},1,1,0,NULL),
                  ('question','resolved','p','j','i','t1',{now},0,1,0,{now}),
                  ('question','fallback','p','j','i','t1',{now},1,1,0,NULL),
                  ('question','unowned','p','thread-job',NULL,NULL,{now},1,0,1,NULL);
         UPDATE jobs SET open_questions=2 WHERE id='j';
         INSERT INTO parent_wakes
           (kind,source_id,project_id,job_id,turn_id,parent_thread_id,child_thread_id,at,state,due_at,next_attempt_at)
           VALUES ('question','fallback','p','j','t1','t-design','legacy-child',{now},'fell_back',{now},{now});"
    )).await.unwrap();

    for _ in 0..2 {
        MigrationRunner::new(TURSO_MIGRATIONS[cut..].to_vec())
            .run(&db)
            .await
            .unwrap();
        assert_eq!(
            wake(&db, "question", "pending").await,
            Some(("owed".into(), 0))
        );
        assert_eq!(wake(&db, "question", "resolved").await, None);
        assert_eq!(
            wake(&db, "question", "fallback").await,
            Some(("fell_back".into(), 0))
        );
        assert_eq!(wake(&db, "question", "unowned").await, None);
        assert_eq!(operator_rows_for(&db, "j").await, 1);
        assert_eq!(operator_rows_for(&db, "thread-job").await, 1);
        assert_eq!(
            db.query_opt_text("SELECT response FROM prompts WHERE id='resolved'", ())
                .await
                .unwrap(),
            Some("[]".into())
        );
        assert_stored_is_derived(&db, "owned question upgrade").await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn owned_issue_questions_reach_the_parent_or_fall_back_if_unreachable() {
    use cairn_db::stored_status::parent_wakes::FALLBACK_AFTER_SECS;

    let (db, orch) = seeded("stored-owned-issue-question").await;
    db.execute(
        "UPDATE issues SET parent_thread_id='t-design' WHERE id='i'",
        (),
    )
    .await
    .unwrap();
    let delivered = ask_background(&orch).await;
    assert_eq!(
        wake(&db, "question", &delivered).await,
        Some(("delivered".into(), 0))
    );
    assert_eq!(operator_rows_for(&db, "j").await, 0);
    assert!(parent_messages(&db).await.iter().any(|message| {
        message.contains("Child issue node") && message.contains("/questions/")
    }));
    assert_stored_is_derived(&db, "owned delivery").await;

    db.execute("UPDATE threads SET status='closed' WHERE id='t-design'", ())
        .await
        .unwrap();
    let withdrawn = ask_background(&orch).await;
    assert_eq!(
        wake(&db, "question", &withdrawn).await,
        Some(("owed".into(), 1))
    );
    withdraw(&db, &withdrawn).await;
    assert_stored_is_derived(&db, "withdrawn owned question").await;
    let unreachable = ask_background(&orch).await;
    assert_eq!(
        wake(&db, "question", &unreachable).await,
        Some(("owed".into(), 1))
    );
    assert_eq!(operator_rows_for(&db, "j").await, 0);
    let late = chrono::Utc::now().timestamp() + FALLBACK_AFTER_SECS + 30;
    cairn_core::notifications::parent_wakes::deliver_due_in(&orch, &db, late).await;
    cairn_core::notifications::parent_wakes::deliver_due_in(&orch, &db, late + 1).await;
    assert_eq!(
        wake(&db, "question", &unreachable).await,
        Some(("fell_back".into(), 1))
    );
    assert_eq!(
        wake(&db, "question", &withdrawn).await,
        Some(("settled".into(), 1))
    );
    assert_eq!(operator_rows_for(&db, "j").await, 1);
    assert_stored_is_derived(&db, "owned fallback").await;
    answer(&orch, &unreachable).await;
    assert_stored_is_derived(&db, "closed owned fallback").await;

    db.execute_script(
        "INSERT INTO issues (id,project_id,number,title,status,created_at,updated_at)
           VALUES ('parent','p',8,'Parent','active',1,1);
         INSERT INTO jobs (id,project_id,issue_id,status,uri_segment,current_session_id,created_at,updated_at)
           VALUES ('owner','p','parent','running','owner','owner-session',1,1);
         INSERT INTO sessions (id,job_id,backend,status,sequence,created_at,updated_at)
           VALUES ('owner-session','owner','claude','open',1,1,1);
         INSERT INTO runs (id,job_id,project_id,issue_id,session_id,status,created_at,updated_at)
           VALUES ('owner-run','owner','p','parent','owner-session','live',1,1);
         INSERT INTO turns (id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
           VALUES ('owner-turn','owner-session','owner-run','owner',1,'running','initial',1,1);
         UPDATE jobs SET current_turn_id='owner-turn' WHERE id='owner';
         UPDATE executions SET seq=2 WHERE id='e';
         INSERT INTO jobs (id,project_id,parent_job_id,status,uri_segment,created_at,updated_at)
           VALUES ('nested','p','j','running','nested',1,1);
         INSERT INTO runs (id,job_id,project_id,status,created_at,updated_at)
           VALUES ('nested-run','nested','p','live',1,1);
         UPDATE issues SET parent_thread_id=NULL,parent_issue_id='parent' WHERE id='i';",
    )
    .await
    .unwrap();
    for (index, asked) in ["Parent issue asks?", "Parent job asks?"]
        .into_iter()
        .enumerate()
    {
        if index == 1 {
            db.execute(
                "UPDATE issues SET parent_issue_id=NULL,parent_job_id='owner' WHERE id='i'",
                (),
            )
            .await
            .unwrap();
        }
        let _ = cairn_core::authorization::prompts::ask_questions(
            &orch,
            &request_for("nested-run"),
            payload(asked),
            true,
            None,
        )
        .await;
        let prompt = newest_prompt(&db, true).await;
        assert_eq!(
            wake(&db, "question", &prompt).await,
            Some(("delivered".into(), 0))
        );
        assert_eq!(operator_rows_for(&db, "nested").await, 0);
        let messages = db
            .query_all(
                "SELECT m.content FROM messages m JOIN message_recipients r ON r.message_id=m.id
                  WHERE r.recipient_job_id='owner' AND m.content LIKE ?1",
                (format!("%{asked}%"),),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(messages.len(), 1, "{messages:?}");
        assert!(messages[0].contains("/7/2/builder/task/nested/questions/"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreachable_issue_parent_hands_the_original_launch_error_to_the_operator() {
    let (db, orch) = seeded("stored-issue-launch-fallback").await;
    db.execute_script(
        "UPDATE issues SET parent_thread_id='t-design' WHERE id='i';
         UPDATE threads SET status='closed' WHERE id='t-design';",
    )
    .await
    .unwrap();
    let now = chrono::Utc::now().timestamp();
    let reason = "the launch account is unavailable";
    let written = db
        .write(|conn| Box::pin(async move { stored::launch_refused(conn, "j", reason, now).await }))
        .await
        .unwrap();
    assert!(written.changed);
    cairn_core::notifications::parent_wakes::deliver_due_in(&orch, &db, now + 1).await;
    assert!(open_failures(&db).await.is_empty());
    cairn_core::notifications::parent_wakes::deliver_due_in(
        &orch,
        &db,
        now + cairn_db::stored_status::parent_wakes::FALLBACK_AFTER_SECS,
    )
    .await;
    let failures = open_failures(&db).await;
    assert_eq!(failures.len(), 1);
    assert!(failures[0].2.contains(reason), "{failures:?}");
    assert!(
        failures[0].2.ends_with("its parent could not be told"),
        "{failures:?}"
    );
}

async fn refuse_launch(db: &LocalDb, reason: &'static str, at: i64) {
    let _ = db
        .write(|conn| Box::pin(async move { stored::launch_refused(conn, "j", reason, at).await }))
        .await
        .unwrap();
}

async fn new_turn(db: &LocalDb, id: &'static str, sequence: i64, started_at: Option<i64>, at: i64) {
    db.execute(
        "INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason,
                            started_at, created_at, updated_at)
           VALUES (?1, 's', 'r', 'j', ?2, 'pending', 'follow_up', ?3, ?4, ?4)",
        (id, sequence, started_at, at),
    )
    .await
    .unwrap();
    let _ = db
        .write(move |conn| Box::pin(async move { stored::turn_started(conn, "j", id, at).await }))
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_that_keeps_failing_to_launch_tells_its_parent_once_per_streak() {
    let (db, orch) = seeded("stored-launch-streak").await;
    db.execute(
        "UPDATE issues SET parent_thread_id='t-design' WHERE id='i'",
        (),
    )
    .await
    .unwrap();
    let now = chrono::Utc::now().timestamp();
    let missing = "Missing Codex credentials";
    let expired = "Codex sign-in expired";

    refuse_launch(&db, missing, now).await;
    cairn_core::notifications::parent_wakes::deliver_due_in(&orch, &db, now + 1).await;
    new_turn(&db, "t2", 2, None, now + 2).await;
    refuse_launch(&db, missing, now + 3).await;
    cairn_core::notifications::parent_wakes::deliver_due_in(&orch, &db, now + 4).await;
    assert_eq!(
        told(&db, missing).await,
        1,
        "a retry that fails the same way is not news"
    );

    refuse_launch(&db, expired, now + 5).await;
    cairn_core::notifications::parent_wakes::deliver_due_in(&orch, &db, now + 6).await;
    assert_eq!(told(&db, expired).await, 1, "a new reason is told");

    new_turn(&db, "t3", 3, Some(now + 7), now + 7).await;
    refuse_launch(&db, expired, now + 8).await;
    cairn_core::notifications::parent_wakes::deliver_due_in(&orch, &db, now + 9).await;
    assert_eq!(
        told(&db, expired).await,
        2,
        "a launch that started ends the streak"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_muted_issue_or_node_quiets_its_launch_failure() {
    use cairn_core::messages::queued::DeliveryUrgency;
    let (db, _orch) = seeded("stored-launch-muted").await;
    let top = {
        db.execute(
            "UPDATE issues SET parent_thread_id='t-design' WHERE id='i'",
            (),
        )
        .await
        .unwrap();
        cairn_core::threads::ensure_thread_session(&db, "t-design")
            .await
            .unwrap()
    };
    let now = chrono::Utc::now().timestamp();
    refuse_launch(&db, "Missing Codex credentials", now).await;
    let due = db
        .write(move |conn| {
            Box::pin(async move {
                cairn_db::stored_status::parent_wakes::claim_due(conn, now + 1).await
            })
        })
        .await
        .unwrap();
    assert_eq!(due.len(), 1, "{due:#?}");
    let node = cairn_core::messages::delivery::node_uri_for_job(&db, "j")
        .await
        .unwrap();
    let urgency =
        || cairn_core::notifications::parent_wakes::launch_failure_urgency(&db, &due[0], &node);
    assert_eq!(urgency().await, DeliveryUrgency::Steer, "unmuted, it wakes");

    let mute = |id: &'static str, kind: &'static str, source: String| {
        let (db, top) = (db.clone(), top.clone());
        async move {
            db.execute(
                "INSERT INTO wake_subscriptions
                   (id, job_id, source_kind, source_ref, state, created_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, 'muted', 1, 1)",
                (id, top, kind, cairn_uri::canonicalize_uri_identity(&source)),
            )
            .await
            .unwrap();
        }
    };
    mute("issue", "issue", cairn_uri::build_issue_uri("prj", 7)).await;
    assert_eq!(urgency().await, DeliveryUrgency::Passive, "a muted issue");
    db.execute("DELETE FROM wake_subscriptions WHERE id = 'issue'", ())
        .await
        .unwrap();
    mute("peer", "peer", node.clone()).await;
    assert_eq!(urgency().await, DeliveryUrgency::Passive, "a muted node");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unknown_liveness_report_opens_with_its_cause() {
    let (db, orch) = seeded("stored-owed-unknown").await;
    let ended = crash_t1(&orch).await;
    assert!(failures(&db).await.is_empty());
    unowned_sweep(
        &orch,
        ended + cairn_core::internal::orchestrator::lifecycle::UNOWNED_OWED_SECS - 1,
    )
    .await;
    let open = open_failures(&db).await;
    assert_eq!(open.len(), 1, "{open:#?}");
    assert_eq!(open[0].0, "agent_failed:t1");
    assert!(
        open[0]
            .2
            .ends_with("crashed; whether its provider is alive is unknown"),
        "{}",
        open[0].2
    );
    assert_eq!(debt(&db, "t1").await.1, None);
}

async fn capacity_failure(db: &LocalDb) -> i64 {
    db.write(|conn| {
        Box::pin(async move {
            conn.execute(
                "UPDATE turns SET state = 'interrupted', end_reason = 'provider_failure',
                        ended_at = updated_at WHERE id = 't1'",
                (),
            )
            .await?;
            stored::turn_state_written(
                conn,
                "t1",
                stored::FailureOwner::AutomaticRetry(stored::OwedRecovery {
                    by: stored::RecoveryOwner::CapacityRetry,
                    within_secs: 60,
                }),
            )
            .await
            .map(|_| ())
        })
    })
    .await
    .unwrap();
    db.query_one("SELECT ended_at FROM turns WHERE id = 't1'", (), |row| {
        row.i64(0)
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_owed_retry_opens_no_failure_until_it_gives_up() {
    let (db, orch) = seeded("stored-owed-retry").await;
    let ended = capacity_failure(&db).await;
    let (_, owed_until, detail) = debt(&db, "t1").await;
    assert_eq!(owed_until, Some(ended + 60));
    assert!(
        detail.contains("\"owed_by\":\"capacity_retry\""),
        "{detail}"
    );
    assert!(
        failures(&db).await.is_empty(),
        "an owed failure is no entry"
    );

    let retry = claim_retry(&orch).await;
    assert!(
        open_failures(&db).await.is_empty(),
        "the claimed retry owes it still"
    );

    let abandoned = {
        let db = db.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core::execution::jobs::abandon_pending_retry_if_head_matches(db, "j", &retry)
        })
        .await
        .unwrap()
        .unwrap()
    };
    assert!(abandoned);
    let open = open_failures(&db).await;
    assert_eq!(open.len(), 1, "{open:#?}");
    assert_eq!(
        open[0].0, "agent_failed:t1",
        "the abandoned retry gives the failure to the operator"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unclaimed_capacity_retry_opens_only_at_its_deadline() {
    let (db, orch) = seeded("stored-owed-unclaimed").await;
    let ended = capacity_failure(&db).await;
    gate_pass(&orch, ended + 59).await;
    assert!(failures(&db).await.is_empty(), "before the deadline");
    gate_pass(&orch, ended + 60).await;
    let open = open_failures(&db).await;
    assert_eq!(open.len(), 1, "{open:#?}");
    assert_eq!(open[0].0, "agent_failed:t1");
}

async fn with_child(name: &str) -> (Arc<LocalDb>, Orchestrator, String) {
    let (db, orch) = seeded(name).await;
    let child = cairn_core::threads::crud::create_with_admission(
        &orch,
        &db,
        cairn_core::models::CreateThread {
            project_id: "p".into(),
            name: Some("latency".into()),
            jurisdiction: Some("Latency metrics".into()),
            definition: None,
            model: None,
            parent_thread_id: Some("t-design".into()),
        },
    )
    .await
    .unwrap();
    let session = cairn_core::threads::ensure_thread_session(&db, &child.id)
        .await
        .unwrap();
    (db, orch, session)
}

fn request_for(run: &str) -> cairn_core::internal::callback::types::McpCallbackRequest {
    serde_json::from_value(serde_json::json!({
        "cwd": "/tmp/prj", "run_id": run, "tool": "write", "payload": {}
    }))
    .unwrap()
}

async fn running_turn(db: &LocalDb, job: &str, turn: &str, sequence: i64) {
    let now = chrono::Utc::now().timestamp();
    db.execute_script(format!(
        "INSERT INTO sessions (id, job_id, backend, status, sequence, created_at, updated_at)
           VALUES ('s-{turn}', '{job}', 'claude', 'open', {sequence}, {now}, {now});
         INSERT INTO runs (id, job_id, project_id, session_id, status, created_at, updated_at)
           VALUES ('r-{turn}', '{job}', 'p', 's-{turn}', 'live', {now}, {now});
         INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, start_reason, created_at, updated_at)
           VALUES ('{turn}', 's-{turn}', 'r-{turn}', '{job}', 1, 'running', 'initial', {now}, {now});
         UPDATE jobs SET current_turn_id = '{turn}' WHERE id = '{job}';"
    ))
    .await
    .unwrap();
}

async fn fail(db: &LocalDb, turn: &str, owner: stored::FailureOwner) -> i64 {
    let turn = turn.to_string();
    let now = chrono::Utc::now().timestamp();
    let _ = db
        .write(move |conn| {
            let turn = turn.clone();
            Box::pin(async move {
                conn.execute(
                "UPDATE turns SET state = 'failed', ended_at = ?2, updated_at = ?2 WHERE id = ?1",
                cairn_db::turso::params![turn.as_str(), now],
            )
            .await?;
                stored::turn_state_written(conn, &turn, owner).await
            })
        })
        .await
        .unwrap();
    now
}

async fn parent_messages(db: &LocalDb) -> Vec<String> {
    db.query_all(
        "SELECT content FROM messages WHERE channel_id = 't-design' ORDER BY created_at, rowid",
        (),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

async fn told(db: &LocalDb, needle: &str) -> usize {
    parent_messages(db)
        .await
        .iter()
        .filter(|message| message.contains(needle))
        .count()
}

async fn wake(db: &LocalDb, kind: &str, source: &str) -> Option<(String, i64)> {
    db.query_all(
        "SELECT state, attempts FROM parent_wakes WHERE kind = ?1 AND source_id = ?2",
        (kind.to_string(), source.to_string()),
        |row| Ok((row.text(0)?, row.i64(1)?)),
    )
    .await
    .unwrap()
    .pop()
}

async fn operator_rows_for(db: &LocalDb, job: &str) -> i64 {
    db.query_one(
        "SELECT COUNT(*) FROM operator_notifications WHERE job_id = ?1",
        (job.to_string(),),
        |row| row.i64(0),
    )
    .await
    .unwrap()
}

async fn set_parent_status(db: &LocalDb, status: &str) {
    db.execute(
        "UPDATE threads SET status = ?1 WHERE id = 't-design'",
        (status.to_string(),),
    )
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_threads_failed_turn_wakes_its_parent_once_and_never_the_operator() {
    let (db, orch, child_job) = with_child("parent-wake-failure").await;
    let top = cairn_core::threads::ensure_thread_session(&db, "t-design")
        .await
        .unwrap();
    running_turn(&db, &top, "top1", 1).await;
    fail(&db, "top1", stored::FailureOwner::Operator).await;
    assert!(
        open_failures(&db)
            .await
            .iter()
            .any(|(key, ..)| key == "agent_failed:top1"),
        "the top-level thread's failure is the operator's"
    );
    assert_eq!(wake(&db, "agent_failed", "top1").await, None);

    running_turn(&db, &child_job, "ct1", 1).await;
    let ended = fail(&db, "ct1", stored::FailureOwner::Operator).await;
    cairn_core::notifications::parent_wakes::deliver_due(&orch, ended + 1).await;
    cairn_core::notifications::parent_wakes::deliver_due(&orch, ended + 2).await;
    let failed = "Child thread cairn://p/prj/design/latency: turn failed.";
    assert_eq!(
        told(&db, failed).await,
        1,
        "{:#?}",
        parent_messages(&db).await
    );
    assert_eq!(
        wake(&db, "agent_failed", "ct1").await,
        Some(("delivered".to_string(), 0))
    );

    let owed = stored::FailureOwner::AutomaticRetry(stored::OwedRecovery {
        by: stored::RecoveryOwner::UnownedRunning,
        within_secs: 60,
    });
    running_turn(&db, &child_job, "ct2", 2).await;
    let ended = fail(&db, "ct2", owed).await;
    cairn_core::notifications::parent_wakes::deliver_due(&orch, ended + 59).await;
    assert_eq!(
        told(&db, failed).await,
        1,
        "not before the recovery's deadline"
    );
    cairn_core::notifications::parent_wakes::deliver_due(&orch, ended + 60).await;
    assert_eq!(told(&db, failed).await, 2, "the recovery never came");

    running_turn(&db, &child_job, "ct3", 3).await;
    let ended = fail(&db, "ct3", owed).await;
    let successor = child_job.clone();
    let _ = db
        .write(move |conn| {
            let job = successor.clone();
            Box::pin(async move { stored::turn_created(conn, &job, ended + 1).await })
        })
        .await
        .unwrap();
    cairn_core::notifications::parent_wakes::deliver_due(&orch, ended + 61).await;
    assert_eq!(told(&db, failed).await, 2, "a successor settled it");
    assert_eq!(
        wake(&db, "agent_failed", "ct3").await,
        Some(("settled".to_string(), 0))
    );
    assert_eq!(operator_rows_for(&db, &child_job).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_question_from_a_childs_task_at_depth_one_or_two_wakes_the_parent_once() {
    let (db, orch, child_job) = with_child("parent-wake-questions").await;
    let child_id = db
        .query_opt_text(
            "SELECT thread_id FROM jobs WHERE id = ?1",
            (child_job.clone(),),
        )
        .await
        .unwrap()
        .unwrap();
    db.execute_script(format!(
        "INSERT INTO jobs (id, parent_job_id, thread_id, project_id, status, node_name, uri_segment, created_at, updated_at)
           VALUES ('probe', '{child_job}', '{child_id}', 'p', 'running', 'Explore', 'probe', 1, 1),
                  ('deeper', 'probe', '{child_id}', 'p', 'running', 'Explore', 'deeper', 1, 1);
         INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at)
           VALUES ('r-probe', 'probe', 'p', 'live', 1, 1), ('r-deeper', 'deeper', 'p', 'live', 1, 1);"
    ))
    .await
    .unwrap();
    for (run, asked) in [("r-probe", "Depth one?"), ("r-deeper", "Depth two?")] {
        let _ = cairn_core::authorization::prompts::ask_questions(
            &orch,
            &request_for(run),
            payload(asked),
            true,
            None,
        )
        .await;
        let prompt = db
            .query_opt_text(
                "SELECT id FROM prompts WHERE run_id = ?1",
                (run.to_string(),),
            )
            .await
            .unwrap()
            .expect("the ask stored its prompt");
        assert_eq!(
            wake(&db, "question", &prompt).await,
            Some(("delivered".to_string(), 0)),
            "{run}"
        );
        let messages = parent_messages(&db).await;
        let message = messages
            .iter()
            .find(|message| message.contains(asked))
            .unwrap_or_else(|| panic!("{run}: {messages:#?}"));
        assert!(
            message.starts_with("Child thread cairn://p/prj/design/latency asks you")
                && message.contains("cairn://p/prj/design/latency/task/")
                && message.contains("/questions/"),
            "{message}"
        );
    }
    assert!(told(&db, "Depth two?").await == 1 && told(&db, "Depth one?").await == 1);
    cairn_core::notifications::parent_wakes::deliver_due(
        &orch,
        chrono::Utc::now().timestamp() + 300,
    )
    .await;
    assert!(told(&db, "Depth two?").await == 1 && told(&db, "Depth one?").await == 1);
    for job in ["probe", "deeper"] {
        assert_eq!(operator_rows_for(&db, job).await, 0, "{job}");
    }
    assert_stored_is_derived(&db, "questions from a child's tasks").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parent_wake_is_retried_then_falls_back_to_the_operator() {
    use cairn_db::stored_status::parent_wakes::FALLBACK_AFTER_SECS;
    let (db, orch, child_job) = with_child("parent-wake-retry").await;
    db.execute_script(format!(
        "INSERT INTO runs (id, job_id, project_id, status, created_at, updated_at)
           VALUES ('r-child', '{child_job}', 'p', 'live', 1, 1);"
    ))
    .await
    .unwrap();
    let ask = |question: &'static str| {
        let orch = orch.clone();
        async move {
            let _ = cairn_core::authorization::prompts::ask_questions(
                &orch,
                &request_for("r-child"),
                payload(question),
                true,
                None,
            )
            .await;
            orch.db
                .local
                .query_opt_text(
                    "SELECT id FROM prompts WHERE questions LIKE ?1",
                    (format!("%{question}%"),),
                )
                .await
                .unwrap()
                .expect("the ask stored its prompt")
        }
    };

    set_parent_status(&db, "closed").await;
    let first = ask("Retry me?").await;
    assert_eq!(
        wake(&db, "question", &first).await,
        Some(("owed".to_string(), 1)),
        "the asking path's attempt failed and is owed"
    );
    set_parent_status(&db, "active").await;
    let now = chrono::Utc::now().timestamp();
    cairn_core::notifications::parent_wakes::deliver_due(&orch, now + 15).await;
    cairn_core::notifications::parent_wakes::deliver_due(&orch, now + 200).await;
    assert_eq!(told(&db, "Retry me?").await, 1);
    assert_eq!(
        wake(&db, "question", &first).await,
        Some(("delivered".to_string(), 1))
    );

    set_parent_status(&db, "closed").await;
    let second = ask("Nobody hears?").await;
    running_turn(&db, &child_job, "ct1", 1).await;
    let ended = fail(&db, "ct1", stored::FailureOwner::Operator).await;
    cairn_core::notifications::parent_wakes::deliver_due(&orch, ended + 1).await;
    assert!(failures(&db).await.is_empty(), "still owed to the parent");
    cairn_core::notifications::parent_wakes::deliver_due(&orch, ended + FALLBACK_AFTER_SECS + 30)
        .await;
    assert_eq!(told(&db, "Nobody hears?").await, 0);
    assert_eq!(
        wake(&db, "question", &second).await.map(|(state, _)| state),
        Some("fell_back".to_string())
    );
    let open = open_failures(&db).await;
    assert!(
        open.iter()
            .any(|(key, _, summary)| key == "agent_failed:ct1"
                && summary.contains("latency")
                && summary.contains("its parent thread could not be told")),
        "{open:#?}"
    );
    let entries = read_project(
        &db,
        &db,
        &HoldRegistry::default(),
        "p",
        NotificationView::Open,
        chrono::Utc::now().timestamp() + 1,
        &HashMap::new(),
    )
    .await
    .unwrap();
    assert!(
        entries
            .iter()
            .any(|entry| entry.kind == NotificationKind::Question
                && entry.key.contains(&second)
                && entry.source_uri.contains("design/latency")),
        "{entries:#?}"
    );
}

fn operator_principal() -> cairn_common::identity::PrincipalRef {
    cairn_common::identity::PrincipalRef::Human {
        issuer: "test".into(),
        subject: "operator".into(),
        organization: None,
    }
}

async fn composer_message(db: &Arc<LocalDb>, job: &str, id: &str, verified: bool) {
    let (db, job, id) = (db.clone(), job.to_string(), id.to_string());
    tokio::task::spawn_blocking(move || {
        let delivery = cairn_core::messages::queued::DeliveryUrgency::Queue;
        if verified {
            cairn_core::messages::queued::enqueue_idempotent_attributed(
                &db,
                &job,
                "Look at p99 instead.",
                delivery,
                &id,
                &operator_principal(),
                None,
            )
        } else {
            cairn_core::messages::queued::enqueue_idempotent(
                &db,
                &job,
                "Look at p99 instead.",
                delivery,
                &id,
            )
        }
    })
    .await
    .unwrap()
    .unwrap();
}

async fn pushes_to(db: &LocalDb, job: &str) -> Vec<String> {
    db.query_all(
        "SELECT content_ref || ' ' || wake FROM attention_pushes WHERE recipient = ?1",
        (job.to_string(),),
        |row| row.text(0),
    )
    .await
    .unwrap()
}

async fn sittings(db: &LocalDb) -> Vec<(String, String, String)> {
    db.query_all(
        "SELECT source_id, state, detail_json FROM parent_wakes
          WHERE kind = 'operator_message' ORDER BY at, source_id",
        (),
        |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
    )
    .await
    .unwrap()
}

fn count_of(detail: &str) -> i64 {
    cairn_db::stored_status::parent_wakes::Sitting::parse(detail)
        .unwrap()
        .count
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operator_messages_to_a_child_group_into_sittings_by_gap_and_length() {
    use cairn_db::stored_status::parent_wakes::{
        operator_messaged, SITTING_GAP_SECS, SITTING_MAX_SECS,
    };
    let (db, _orch, child_job) = with_child("operator-sittings").await;
    let send = |id: &'static str, at: i64| {
        let (db, job) = (db.clone(), child_job.clone());
        async move {
            let written = db
                .write(move |conn| {
                    let job = job.clone();
                    Box::pin(async move { operator_messaged(conn, &job, id, at).await })
                })
                .await
                .unwrap();
            assert!(written.changed, "every message changes its sitting");
        }
    };
    let start = 1_000_000;
    send("m1", start).await;
    send("m2", start + SITTING_GAP_SECS).await;
    send("m3", start + 2 * SITTING_GAP_SECS + 1).await;
    let found = sittings(&db).await;
    assert_eq!(
        found
            .iter()
            .map(|(id, _, detail)| (id.as_str(), count_of(detail)))
            .collect::<Vec<_>>(),
        vec![("m1", 2), ("m3", 1)],
        "a message within the gap of the last joins; one past it opens the next"
    );

    let long = start + 10 * SITTING_MAX_SECS;
    let ids = ["l0", "l1", "l2", "l3", "l4", "l5", "l6", "l7"];
    for (n, id) in ids.iter().enumerate() {
        send(id, long + n as i64 * (SITTING_GAP_SECS - 10)).await;
    }
    let found = sittings(&db).await;
    let long_ones: Vec<_> = found
        .iter()
        .filter(|(id, ..)| id.starts_with('l'))
        .map(|(id, _, detail)| (id.as_str(), count_of(detail)))
        .collect();
    assert_eq!(
        long_ones,
        vec![("l0", 7), ("l7", 1)],
        "a sitting runs at most an hour from its first message"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn operator_messages_to_a_child_reach_its_parent_as_one_passive_line() {
    use cairn_db::stored_status::parent_wakes::SITTING_GAP_SECS;
    let (db, orch, child_job) = with_child("operator-messages").await;
    let top = cairn_core::threads::ensure_thread_session(&db, "t-design")
        .await
        .unwrap();
    let child_id = db
        .query_opt_text(
            "SELECT id FROM threads WHERE parent_thread_id = 't-design'",
            (),
        )
        .await
        .unwrap()
        .unwrap();

    cairn_core_base::jobs::queries::mark_thread_viewed(
        &db,
        &child_id,
        0,
        chrono::Utc::now().timestamp(),
    )
    .await
    .unwrap();
    composer_message(&db, &child_job, "anyone", false).await;
    composer_message(&db, &top, "to-the-parent", true).await;
    assert!(
        sittings(&db).await.is_empty(),
        "viewing the child, an unverified message and the parent's own owe nothing"
    );

    let now = chrono::Utc::now().timestamp();
    composer_message(&db, &child_job, "op-1", true).await;
    composer_message(&db, &child_job, "op-2", true).await;
    let found = sittings(&db).await;
    assert_eq!(found.len(), 1, "{found:#?}");
    assert_eq!((found[0].0.as_str(), count_of(&found[0].2)), ("op-1", 2));

    cairn_core::notifications::parent_wakes::deliver_due(&orch, now + 1).await;
    let line = "The operator talked to your child thread cairn://p/prj/design/latency directly (2 messages";
    assert_eq!(told(&db, line).await, 0, "not while the sitting is open");
    cairn_core::notifications::parent_wakes::deliver_due(&orch, now + SITTING_GAP_SECS + 5).await;
    cairn_core::notifications::parent_wakes::deliver_due(&orch, now + SITTING_GAP_SECS + 10).await;
    assert_eq!(
        told(&db, line).await,
        1,
        "{:#?}",
        parent_messages(&db).await
    );
    assert!(
        parent_messages(&db)
            .await
            .iter()
            .any(|message| message.contains(line)
                && message
                    .contains("not in its transcript yet: read cairn://p/prj/design/latency/chat")),
        "an undelivered message is pointed at by the child's chat"
    );
    assert_eq!(
        pushes_to(&db, &top).await,
        Vec::<String>::new(),
        "the line wakes nothing"
    );
    assert_eq!(
        wake(&db, "operator_message", "op-1").await,
        Some(("delivered".to_string(), 0))
    );

    composer_message(&db, &child_job, "op-3", true).await;
    assert_eq!(
        sittings(&db).await.len(),
        2,
        "a message after the line is told opens the next sitting"
    );
    assert_eq!(operator_rows_for(&db, &child_job).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_operators_stop_or_close_of_a_child_wakes_its_parent_once() {
    use cairn_core::threads::crud::{update_with_lifecycle, ThreadEditor};
    let (db, orch, child_job) = with_child("operator-stop-close").await;
    let top = cairn_core::threads::ensure_thread_session(&db, "t-design")
        .await
        .unwrap();
    let child_id = db
        .query_opt_text(
            "SELECT id FROM threads WHERE parent_thread_id = 't-design'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    running_turn(&db, &top, "top1", 1).await;
    running_turn(&db, &child_job, "ct1", 1).await;
    for job in [&top, &child_job, &child_job] {
        let (orch, job) = (orch.clone(), job.to_string());
        tokio::task::spawn_blocking(move || {
            cairn_core::notifications::parent_wakes::operator_stopped_for_test(&orch, &job)
        })
        .await
        .unwrap();
    }
    assert_eq!(wake(&db, "operator_stop", "top1").await, None);
    let now = chrono::Utc::now().timestamp();
    cairn_core::notifications::parent_wakes::deliver_due(&orch, now + 1).await;
    cairn_core::notifications::parent_wakes::deliver_due(&orch, now + 2).await;
    let stopped = "The operator stopped your child thread cairn://p/prj/design/latency.";
    assert_eq!(
        told(&db, stopped).await,
        1,
        "{:#?}",
        parent_messages(&db).await
    );
    assert_eq!(
        pushes_to(&db, &top).await,
        vec!["cairn://p/prj/design wake".to_string()],
        "a stop wakes the parent"
    );

    let set = |status, editor| {
        let (orch, db, id) = (orch.clone(), db.clone(), child_id.clone());
        async move {
            update_with_lifecycle(
                &orch,
                &db,
                cairn_core::models::UpdateThread {
                    id,
                    name: None,
                    jurisdiction: None,
                    definition: None,
                    status: Some(status),
                    model: None,
                },
                editor,
            )
            .await
            .unwrap();
        }
    };
    let closed = "The operator closed your child thread cairn://p/prj/design/latency,";
    let deliver = || {
        let orch = orch.clone();
        async move {
            let now = chrono::Utc::now().timestamp();
            cairn_core::notifications::parent_wakes::deliver_due(&orch, now + 1).await;
            cairn_core::notifications::parent_wakes::deliver_due(&orch, now + 2).await;
        }
    };
    use cairn_core::models::ThreadStatus::{Active, Closed};
    set(Closed, ThreadEditor::Operator).await;
    deliver().await;
    assert_eq!(
        told(&db, closed).await,
        1,
        "{:#?}",
        parent_messages(&db).await
    );
    set(Active, ThreadEditor::Agent).await;
    set(Closed, ThreadEditor::Agent).await;
    deliver().await;
    assert_eq!(
        told(&db, closed).await,
        1,
        "an agent's close is its own to report"
    );
    set(Active, ThreadEditor::Agent).await;
    set(Closed, ThreadEditor::Operator).await;
    deliver().await;
    assert_eq!(
        told(&db, closed).await,
        2,
        "a close after a reopen is told again"
    );
    assert_eq!(operator_rows_for(&db, &child_job).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unwritable_ledger_never_refuses_the_operators_message_or_close() {
    let (db, orch, child_job) = with_child("operator-acts-unwritable").await;
    let child_id = db
        .query_opt_text(
            "SELECT id FROM threads WHERE parent_thread_id = 't-design'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    db.execute_batch("DROP TABLE parent_wakes").await.unwrap();

    composer_message(&db, &child_job, "op-unledgered", true).await;
    assert_eq!(
        db.query_opt_text(
            "SELECT job_id FROM queued_messages WHERE id = 'op-unledgered'",
            (),
        )
        .await
        .unwrap()
        .as_deref(),
        Some(child_job.as_str()),
        "the message is stored"
    );

    cairn_core::threads::crud::update_with_lifecycle(
        &orch,
        &db,
        cairn_core::models::UpdateThread {
            id: child_id.clone(),
            name: None,
            jurisdiction: None,
            definition: None,
            status: Some(cairn_core::models::ThreadStatus::Closed),
            model: None,
        },
        cairn_core::threads::crud::ThreadEditor::Operator,
    )
    .await
    .unwrap();
    assert_eq!(
        db.query_opt_text("SELECT status FROM threads WHERE id = ?1", (child_id,),)
            .await
            .unwrap()
            .as_deref(),
        Some("closed"),
        "the close stands"
    );
}

#[tokio::test]
async fn armed_merge_operator_outcome_is_a_durable_notice() {
    use cairn_core_base::merge_intents::{self, MergeIntentState, NewMergeIntent};

    let db = migrated_test_db("armed-merge-operator-notice").await;
    db.execute_script(SEED).await.unwrap();
    db.execute(
        "INSERT INTO merge_requests
            (id, job_id, project_id, issue_id, title, source_branch, target_branch,
             status, opened_at, updated_at, head_sha)
         VALUES ('pr', 'j', 'p', 'i', 'T', 'feature', 'main', 'open', 1, 1, 'submitted')",
        (),
    )
    .await
    .unwrap();
    let request = NewMergeIntent {
        id: "attempt".into(),
        merge_request_id: "pr".into(),
        head_sha: "submitted".into(),
        actor_kind: "operator-ui".into(),
        actor_identity: None,
        surface: "operator-ui".into(),
        notification_destination: String::new(),
        method: "squash".into(),
        precondition: None,
    };
    assert!(merge_intents::arm(&db, &request).await.unwrap());
    assert!(merge_intents::settle(
        &db,
        "pr",
        "attempt",
        MergeIntentState::Armed,
        "Merge cancelled."
    )
    .await
    .unwrap());
    let orch = test_orchestrator(Arc::new(db));
    let notices = list_operator_notifications(&orch, NotificationView::Open, None)
        .await
        .unwrap();
    let notice = notices
        .iter()
        .find(|entry| entry.key == "armed-merge:attempt")
        .unwrap();
    assert_eq!(notice.kind, NotificationKind::Notice);
    assert_eq!(notice.summary, "Armed PR merge: Merge cancelled.");
    assert_eq!(notice.source_uri, "cairn://p/prj/7/1/builder/create-pr");
}
