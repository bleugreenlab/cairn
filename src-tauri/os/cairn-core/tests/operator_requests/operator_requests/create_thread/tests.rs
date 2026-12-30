use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core::operator_requests::create_thread::testing::{
    accept, accept_newest, decline, drain, newest_open,
};
use cairn_core::operator_requests::create_thread::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::{CapturingEmitter, TestServicesBuilder};
use cairn_core_base::storage::RowExt;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::storage::requests as store;
use std::sync::Arc;

const CHARTER: &str = "Track p95 turn latency and drive it down.\n\n- report decisions to the parent\n- never page the operator\n";

async fn fixture() -> (Orchestrator, Arc<CapturingEmitter>) {
    let emitter = Arc::new(CapturingEmitter::new());
    let root = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(root.join("threads.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(
            TestServicesBuilder::new()
                .with_emitter(emitter.clone())
                .build(),
        ),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    for statement in [
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('workspace','W',1,1)",
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('project','workspace','P','project','/tmp/threads',1,1)",
            "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('thread','project','devops',1,1)",
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('issue','project',1,'Ask','active','thread',1,1)",
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('execution','recipe','issue','project','running',1,1)",
            "INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('job','execution','issue','project','Builder','running',1,1,'builder')",
            "INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at,uri_segment) VALUES('thread-job','project','thread','Thread','running',1,1,'thread')",
            "INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('run','project','issue','job','live',1,1,'resume')",
            "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('thread-run','project','thread-job','live',1,1,'resume')",
        ] {
            orch.db.local.execute(statement, ()).await.unwrap();
        }
    (orch, emitter)
}

fn callback(run: &str) -> CallbackRequest {
    CallbackRequest {
        run_id: Some(run.into()),
        ..Default::default()
    }
}

fn ask(name: &str, parent: Option<&str>, charter: &str) -> ThreadAsk {
    ThreadAsk {
        project_key: "project".into(),
        parent: parent.map(cairn_uri::ThreadHome::top),
        parent_id: None,
        name: name.into(),
        charter: charter.into(),
        definition: None,
        model: None,
        opening: None,
    }
}

async fn ask_for(
    orch: &Orchestrator,
    run: &str,
    ask: ThreadAsk,
) -> Result<FiledOperatorRequest, String> {
    let act = freeze(orch, &callback(run), ask).await?;
    file(orch, &callback(run), act).await
}

async fn count(orch: &Orchestrator, sql: &str) -> i64 {
    orch.db
        .local
        .query_opt(sql.to_string(), (), |row| row.i64(0))
        .await
        .unwrap()
        .unwrap()
}

async fn threads_named(orch: &Orchestrator, name: &str) -> i64 {
    count(
        orch,
        &format!("SELECT count(*) FROM threads WHERE name = '{name}'"),
    )
    .await
}

async fn stored(orch: &Orchestrator, id: &str) -> OperatorRequest {
    store::get_request(&orch.db.local, id)
        .await
        .unwrap()
        .unwrap()
}

async fn current_report(orch: &Orchestrator, request: &str, path: &str) -> Option<String> {
    orch.db
        .local
        .query_opt_text(
            "SELECT json_extract(a.report_json, ?2) FROM requests r
                 JOIN request_attempts a ON a.id = r.current_attempt WHERE r.id = ?1",
            (request.to_string(), path.to_string()),
        )
        .await
        .unwrap()
}

async fn restart(orch: Orchestrator) -> Orchestrator {
    let db = orch.db.clone();
    let config = orch.config_dir.clone();
    drop(orch);
    OrchestratorBuilder::new(
        db,
        Arc::new(TestServicesBuilder::new().build()),
        config,
        cairn_core::surface_testing::surface_ports(),
    )
    .build()
}

#[tokio::test]
async fn a_child_request_creates_nothing_until_accepted_then_exactly_the_thread() {
    let (orch, emitter) = fixture().await;
    let filed = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
        .await
        .unwrap();
    assert!(filed.created);
    assert_eq!(
            filed_reply(&filed.request.uri),
            format!(
                "The thread does not exist yet; request {} is with the operator, and the verdict will wake you.",
                filed.request.uri
            )
        );
    assert_eq!(filed.request.state, RequestState::Open);
    assert_eq!(threads_named(&orch, "latency").await, 0);
    assert_eq!(
        count(&orch, "SELECT count(*) FROM thread_address_aliases").await,
        0
    );
    assert_eq!(count(&orch, "SELECT count(*) FROM jobs").await, 2);
    assert!(emitter
        .events_named("db-change")
        .iter()
        .all(|event| event["table"] != "threads"));
    assert!(cairn_core_base::threads::address::resolve_thread_home(
        &orch.db.local,
        "project",
        &cairn_uri::ThreadHome::nested("devops", "latency"),
    )
    .await
    .unwrap()
    .is_none());
    let pending = pending_for(&orch, "cairn://p/project/t/devops")
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].1.charter, CHARTER);

    accept_newest(&orch).await;
    let (parent, jurisdiction): (Option<String>, Option<String>) = orch
        .db
        .local
        .query_opt(
            "SELECT parent_thread_id, jurisdiction FROM threads WHERE name = 'latency'",
            (),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(parent.as_deref(), Some("thread"));
    assert_eq!(jurisdiction.as_deref(), Some(CHARTER));
    let done = stored(&orch, &filed.request.id).await;
    assert_eq!(done.state, RequestState::Done);
    assert_eq!(
        current_report(&orch, &filed.request.id, "$.evidence.thread.uri")
            .await
            .as_deref(),
        Some("cairn://p/project/t/devops/latency")
    );
    let born = current_report(&orch, &filed.request.id, "$.evidence.thread.id")
        .await
        .unwrap();
    assert_eq!(
        count(
            &orch,
            &format!("SELECT count(*) FROM threads WHERE id = '{born}' AND name = 'latency'")
        )
        .await,
        1
    );
    let outcome = cairn_core::operator_requests::wait::render_outcome(&done);
    assert!(
        outcome.contains("the thread cairn://p/project/t/devops/latency now exists"),
        "{outcome}"
    );
    assert!(emitter
        .events_named("db-change")
        .iter()
        .any(|event| event["table"] == "threads" && event["action"] == "insert"));
    drain(&orch).await;
    assert_eq!(threads_named(&orch, "latency").await, 1);
    assert!(pending_for(&orch, "cairn://p/project/t/devops")
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_declined_request_creates_nothing_and_wakes_the_requester_with_the_reason() {
    let (orch, _) = fixture().await;
    let filed = ask_for(
        &orch,
        "thread-run",
        ask("surprises", None, "A ranked list."),
    )
    .await
    .unwrap();
    let request = stored(&orch, &filed.request.id).await;
    decline(&orch, &request, "Fold it into devops.\nOne list is enough.").await;
    drain(&orch).await;
    assert_eq!(threads_named(&orch, "surprises").await, 0);
    let declined = stored(&orch, &filed.request.id).await;
    assert_eq!(declined.state, RequestState::Declined);
    let outcome = cairn_core::operator_requests::wait::render_outcome(&declined);
    assert!(
        outcome.contains("no thread was created")
            && outcome.contains("Fold it into devops.\nOne list is enough."),
        "{outcome}"
    );
    assert_eq!(
            count(
                &orch,
                "SELECT count(*) FROM request_outbox WHERE kind = 'wake' AND destination = 'cairn://p/project/t/devops'"
            )
            .await,
            1
        );
}

#[tokio::test]
async fn one_live_request_holds_an_address_until_it_settles() {
    let (orch, _) = fixture().await;
    let first = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
        .await
        .unwrap();
    let again = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
        .await
        .unwrap();
    assert!(!again.created);
    assert_eq!(again.request.id, first.request.id);
    assert_eq!(again.request.requesters.len(), 1);
    let other = ask_for(
        &orch,
        "thread-run",
        ask("latency", Some("devops"), "Another charter"),
    )
    .await
    .unwrap_err();
    assert!(other.contains(&first.request.uri), "{other}");
    let elsewhere = ask_for(&orch, "run", ask("latency", Some("devops"), CHARTER))
        .await
        .unwrap_err();
    assert!(elsewhere.contains(&first.request.uri), "{elsewhere}");
    assert_eq!(
        count(
            &orch,
            "SELECT count(*) FROM requests WHERE kind = 'create_thread'"
        )
        .await,
        1
    );
    decline(&orch, &stored(&orch, &first.request.id).await, "Not now").await;
    let fresh = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
        .await
        .unwrap();
    assert_ne!(fresh.request.id, first.request.id);
}

#[tokio::test]
async fn an_intervening_thread_fails_the_acceptance_and_a_resolving_name_is_refused() {
    let (orch, _) = fixture().await;
    let filed = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
        .await
        .unwrap();
    accept(&orch, &newest_open(&orch).await).await.unwrap();
    cairn_core::threads::crud::create(
        &orch.db.local,
        cairn_core::models::CreateThread {
            project_id: "project".into(),
            name: Some("latency".into()),
            jurisdiction: Some("the operator's own".into()),
            definition: None,
            model: None,
            parent_thread_id: Some("thread".into()),
        },
    )
    .await
    .unwrap();
    drain(&orch).await;
    drain(&orch).await;
    assert_eq!(threads_named(&orch, "latency").await, 1);
    let jurisdiction = orch
        .db
        .local
        .query_opt_text(
            "SELECT jurisdiction FROM threads WHERE name = 'latency'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(jurisdiction.as_deref(), Some("the operator's own"));
    let settled = stored(&orch, &filed.request.id).await;
    assert_ne!(settled.state, RequestState::Done);
    assert!(current_report(&orch, &filed.request.id, "$.error")
        .await
        .is_some_and(|error| error.contains("already resolves")));
    let outcome = cairn_core::operator_requests::wait::render_outcome(&settled);
    assert!(
        outcome.contains("no thread was created") && outcome.contains("already resolves"),
        "{outcome}"
    );
    let refused = ask_for(&orch, "run", ask("latency", Some("devops"), CHARTER))
        .await
        .unwrap_err();
    assert!(
        refused.contains("already resolves") || refused.contains(&filed.request.uri),
        "{refused}"
    );
}

#[tokio::test]
async fn an_accepted_request_survives_a_restart_and_births_once() {
    let (orch, _) = fixture().await;
    ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
        .await
        .unwrap();
    accept(&orch, &newest_open(&orch).await).await.unwrap();
    let orch = restart(orch).await;
    drain(&orch).await;
    drain(&orch).await;
    let orch = restart(orch).await;
    drain(&orch).await;
    recover(&orch).await.unwrap();
    assert_eq!(threads_named(&orch, "latency").await, 1);
    assert_eq!(
        count(
            &orch,
            "SELECT count(*) FROM request_attempts WHERE state = 'done'"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn a_claimed_birth_interrupted_by_a_restart_is_finished_once_by_recovery() {
    let (orch, _) = fixture().await;
    let filed = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
        .await
        .unwrap();
    accept(&orch, &newest_open(&orch).await).await.unwrap();
    let attempt = stored(&orch, &filed.request.id).await.attempts[0].clone();
    store::claim_request(
        &orch.db.local,
        &attempt.authorization_event_id,
        &attempt.acceptance,
        "claim-before-crash",
        cairn_core::operator_requests::now(),
    )
    .await
    .unwrap();
    let orch = restart(orch).await;
    drain(&orch).await;
    assert_eq!(threads_named(&orch, "latency").await, 0);
    recover(&orch).await.unwrap();
    recover(&orch).await.unwrap();
    let orch = restart(orch).await;
    recover(&orch).await.unwrap();
    assert_eq!(threads_named(&orch, "latency").await, 1);
    let done = stored(&orch, &filed.request.id).await;
    assert_eq!(done.state, RequestState::Done);
    assert_eq!(done.attempts.len(), 1);
    assert_eq!(
            count(
                &orch,
                "SELECT count(*) FROM request_outbox WHERE kind = 'wake' AND destination = 'cairn://p/project/t/devops'"
            )
            .await,
            1
        );
}

#[tokio::test]
async fn a_claimed_birth_whose_address_was_taken_settles_with_its_reason() {
    let (orch, _) = fixture().await;
    let filed = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
        .await
        .unwrap();
    accept(&orch, &newest_open(&orch).await).await.unwrap();
    let attempt = stored(&orch, &filed.request.id).await.attempts[0].clone();
    store::claim_request(
        &orch.db.local,
        &attempt.authorization_event_id,
        &attempt.acceptance,
        "claim-before-crash",
        cairn_core::operator_requests::now(),
    )
    .await
    .unwrap();
    cairn_core::threads::crud::create(
        &orch.db.local,
        cairn_core::models::CreateThread {
            project_id: "project".into(),
            name: Some("latency".into()),
            jurisdiction: Some("the operator's own".into()),
            definition: None,
            model: None,
            parent_thread_id: Some("thread".into()),
        },
    )
    .await
    .unwrap();
    let orch = restart(orch).await;
    recover(&orch).await.unwrap();
    assert_eq!(threads_named(&orch, "latency").await, 1);
    assert!(current_report(&orch, &filed.request.id, "$.evidence.error")
        .await
        .is_some_and(|error| error.contains("already resolves")));
    assert_eq!(
        count(
            &orch,
            "SELECT count(*) FROM request_attempts WHERE state = 'acting'"
        )
        .await,
        0
    );
}

#[tokio::test]
async fn a_parent_renamed_after_validation_is_refused_inside_the_birth() {
    let (orch, _) = fixture().await;
    let filed = ask_for(&orch, "thread-run", ask("latency", Some("devops"), CHARTER))
        .await
        .unwrap();
    accept(&orch, &newest_open(&orch).await).await.unwrap();
    let attempt = stored(&orch, &filed.request.id).await.attempts[0].clone();
    store::claim_request(
        &orch.db.local,
        &attempt.authorization_event_id,
        &attempt.acceptance,
        "claim",
        cairn_core::operator_requests::now(),
    )
    .await
    .unwrap();
    let adapter = orch.operator_requests.consumer(KIND).unwrap();
    let context = cairn_core::operator_requests::recover_claimed_request(
        &orch,
        &attempt.authorization_event_id,
        &attempt.acceptance,
        adapter,
    )
    .await
    .unwrap();
    let act = accepted_act(context.acceptance()).unwrap();
    orch.db
        .local
        .execute(
            "UPDATE threads SET name = 'devops-renamed' WHERE id = 'thread'",
            (),
        )
        .await
        .unwrap();
    settle(&orch, &context, &act, Ok(())).await.unwrap();
    assert_eq!(threads_named(&orch, "latency").await, 0);
    assert!(current_report(&orch, &filed.request.id, "$.evidence.error")
        .await
        .is_some_and(|error| error.contains("renamed, moved or closed")));
    assert_ne!(
        stored(&orch, &filed.request.id).await.state,
        RequestState::Done
    );
}

#[tokio::test]
async fn a_request_whose_asking_thread_closed_cannot_be_accepted() {
    let (orch, _) = fixture().await;
    let filed = ask_for(
        &orch,
        "thread-run",
        ask("surprises", None, "A ranked list."),
    )
    .await
    .unwrap();
    let act = decode_act(filed.request.target.as_deref()).unwrap();
    assert_eq!(act.requester_thread_id.as_deref(), Some("thread"));
    orch.db
        .local
        .execute(
            "UPDATE threads SET status = 'closed' WHERE id = 'thread'",
            (),
        )
        .await
        .unwrap();
    assert!(accept(&orch, &stored(&orch, &filed.request.id).await)
        .await
        .is_err());
    drain(&orch).await;
    assert_eq!(threads_named(&orch, "surprises").await, 0);
}

#[tokio::test]
async fn freezing_refuses_an_authorized_parent_that_moved_meanwhile() {
    let (orch, _) = fixture().await;
    orch.db
        .local
        .execute(
            "UPDATE threads SET name = 'devops-renamed' WHERE id = 'thread'",
            (),
        )
        .await
        .unwrap();
    orch.db
            .local
            .execute(
                "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('usurper','project','devops',2,2)",
                (),
            )
            .await
            .unwrap();
    let mut stale = ask("latency", Some("devops"), CHARTER);
    stale.parent_id = Some("thread".into());
    let refused = freeze(&orch, &callback("thread-run"), stale)
        .await
        .unwrap_err();
    assert!(refused.contains("moved to devops-renamed"), "{refused}");
}

#[tokio::test]
async fn the_generic_filing_and_a_blank_or_oversized_charter_are_refused() {
    let (orch, _) = fixture().await;
    let generic = cairn_core::operator_requests::file(
        &orch,
        &callback("thread-run"),
        FileOperatorRequest {
            kind: RequestKind::CreateThread,
            act: None,
            draft: None,
            target: None,
            rationale: "a thread please".into(),
            waiting: vec![],
            requirements: Default::default(),
        },
    )
    .await
    .unwrap_err();
    assert!(generic.contains("threads collection"), "{generic}");
    for charter in ["  \n".to_string(), "x".repeat(MAX_CHARTER_BYTES + 1)] {
        assert!(ask_for(
            &orch,
            "thread-run",
            ask("latency", Some("devops"), &charter)
        )
        .await
        .is_err());
    }
    assert_eq!(count(&orch, "SELECT count(*) FROM requests").await, 0);
}
