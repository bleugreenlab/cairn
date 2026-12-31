use std::sync::Arc;

use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::*;
use cairn_core::internal::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_core::operator_requests::create_thread::testing::{accept, decline, drain, operator};
use cairn_core::operator_requests::project_preferences::*;
use cairn_core::operator_requests::wait::render_outcome;
use cairn_core_base::db::DbState;
use cairn_core_base::projects::preferences;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_core_base::text_edits::text_replacement::TextReplacement;
use cairn_db::storage::requests as store;

async fn fixture() -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(root.join("preferences.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let orch = OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        root,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    for statement in [
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('workspace','W',1,1)",
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('project','workspace','P','project','/tmp/preferences',1,1)",
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('thread','project','devops',1,1)",
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('rival','project','ui',1,1)",
        "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('issue','project',1,'Ask','active','thread',1,1)",
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('execution','recipe','issue','project','running',1,1)",
        "INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('job','execution','issue','project','Builder','running',1,1,'builder')",
        "INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at,uri_segment) VALUES('thread-job','project','thread','Thread','running',1,1,'thread')",
        "INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at,uri_segment) VALUES('rival-job','project','rival','Thread','running',1,1,'thread')",
        "INSERT INTO jobs(id,project_id,parent_job_id,node_name,status,created_at,updated_at,uri_segment) VALUES('task-job','project','thread-job','task','running',1,1,'survey')",
        "INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('run','project','issue','job','live',1,1,'resume')",
        "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('thread-run','project','thread-job','live',1,1,'resume')",
        "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('rival-run','project','rival-job','live',1,1,'resume')",
        "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('task-run','project','task-job','live',1,1,'resume')",
    ] {
        orch.db.local.execute(statement, ()).await.unwrap();
    }
    orch
}

fn callback(run: &str) -> CallbackRequest {
    CallbackRequest {
        run_id: Some(run.into()),
        ..Default::default()
    }
}

async fn propose(
    orch: &Orchestrator,
    run: &str,
    edit: Edit<'_>,
) -> Result<OperatorRequest, String> {
    let prepared = prepare(orch, &callback(run), "project", edit).await?;
    Ok(file(orch, prepared).await?.request)
}

async fn save(orch: &Orchestrator, revision: i64, body: &str) -> Result<(), String> {
    let (_, appearance) = operator();
    preferences::save(&orch.db.local, "project", revision, body, appearance, now())
        .await
        .map(|_| ())
        .map_err(|error| error.to_string())
}

fn now() -> i64 {
    cairn_core::operator_requests::now()
}

async fn stored(orch: &Orchestrator, id: &str) -> OperatorRequest {
    store::get_request(&orch.db.local, id)
        .await
        .unwrap()
        .unwrap()
}

async fn told(orch: &Orchestrator, request: &str, thread: &str) -> i64 {
    orch.db
        .local
        .query_opt(
            "SELECT count(*) FROM request_outbox
              WHERE request_id = ?1 AND destination = ?2
                AND (kind = 'wake' OR json_extract(payload_json, '$.phase') IN ('settled', 'withdrawn'))",
            (
                request.to_string(),
                cairn_uri::build_thread_uri("project", &cairn_uri::ThreadHome::top(thread)),
            ),
            |row| row.i64(0),
        )
        .await
        .unwrap()
        .unwrap()
}

fn decision(request: &OperatorRequest) -> &str {
    request.report.as_ref().unwrap()["decision"]
        .as_str()
        .unwrap()
}

#[tokio::test]
async fn a_proposal_saves_nothing_until_accepted_then_saves_and_tells_the_thread() {
    let orch = fixture().await;
    let request = propose(
        &orch,
        "thread-run",
        Edit::Append("- Ask before schema work.\n"),
    )
    .await
    .unwrap();
    assert_eq!(request.kind, RequestKind::ProjectPreferences);
    assert_eq!(request.state, RequestState::Open);
    let saved = read(&orch, "project").await.unwrap();
    assert_eq!((saved.body.as_str(), saved.revision), ("", 0));
    assert_eq!(told(&orch, &request.id, "devops").await, 0);

    accept(&orch, &request).await.unwrap();
    drain(&orch).await;
    drain(&orch).await;
    recover(&orch).await.unwrap();

    let saved = read(&orch, "project").await.unwrap();
    assert_eq!(
        (saved.body.as_str(), saved.revision),
        ("- Ask before schema work.", 1)
    );
    let done = stored(&orch, &request.id).await;
    assert_eq!(done.state, RequestState::Done);
    assert!(told(&orch, &request.id, "devops").await > 0);
    assert!(render_outcome(&done).contains("the project preferences are saved"));
}

#[tokio::test]
async fn a_declined_proposal_changes_nothing_and_tells_the_thread_why() {
    let orch = fixture().await;
    let request = propose(&orch, "thread-run", Edit::Replace("- Never ask."))
        .await
        .unwrap();
    decline(&orch, &request, "I want to be asked").await;
    assert_eq!(read(&orch, "project").await.unwrap().revision, 0);
    assert!(told(&orch, &request.id, "devops").await > 0);
    let outcome = render_outcome(&stored(&orch, &request.id).await);
    assert!(
        outcome.contains("unchanged") && outcome.contains("I want to be asked"),
        "{outcome}"
    );
}

#[tokio::test]
async fn only_a_threads_own_session_proposes() {
    let orch = fixture().await;
    for run in ["run", "task-run"] {
        let refused = propose(&orch, run, Edit::Append("- Something"))
            .await
            .unwrap_err();
        assert!(
            refused.contains("Only a thread proposes") && refused.contains("/t/devops"),
            "{run}: {refused}"
        );
    }
    let generic = cairn_core::operator_requests::file(
        &orch,
        &callback("thread-run"),
        FileOperatorRequest {
            kind: RequestKind::ProjectPreferences,
            act: None,
            draft: None,
            target: None,
            rationale: "please".into(),
            waiting: vec![],
            requirements: Default::default(),
        },
    )
    .await
    .unwrap_err();
    assert!(generic.contains("cairn:@/preferences"), "{generic}");
}

#[tokio::test]
async fn a_second_edit_builds_on_the_threads_open_proposal_and_replaces_its_card() {
    let orch = fixture().await;
    let first = propose(&orch, "thread-run", Edit::Append("- One"))
        .await
        .unwrap();
    let second = propose(&orch, "thread-run", Edit::Append("- Two"))
        .await
        .unwrap();
    let third = propose(
        &orch,
        "thread-run",
        Edit::Patch(TextReplacement {
            old: "One",
            new: "Uno",
            replace_all: false,
        }),
    )
    .await
    .unwrap();
    for replaced in [&first, &second] {
        let replaced = stored(&orch, &replaced.id).await;
        assert_eq!(replaced.state, RequestState::Withdrawn);
        assert_eq!(decision(&replaced), "replaced");
        assert_eq!(told(&orch, &replaced.id, "devops").await, 0);
    }
    let act = decode_act(third.target.as_deref()).unwrap();
    assert_eq!(act.body, "- Uno\n- Two");
    assert_eq!(act.from_body, "");
    let again = propose(&orch, "thread-run", Edit::Replace("- Uno\n- Two"))
        .await
        .unwrap_err();
    assert!(again.contains(&third.uri), "{again}");
}

#[tokio::test]
async fn the_cap_counts_utf8_bytes_and_never_truncates() {
    let orch = fixture().await;
    let full = "é".repeat(MAX_PROJECT_PREFERENCES_BYTES / 2);
    let over = format!("{full}x");
    let refused = propose(&orch, "thread-run", Edit::Replace(&over))
        .await
        .unwrap_err();
    assert!(
        refused.contains("4097 bytes") && refused.contains("4096 bytes"),
        "{refused}"
    );
    assert!(save(&orch, 0, &over).await.unwrap_err().contains("4097"));
    save(&orch, 0, &full).await.unwrap();
    assert_eq!(read(&orch, "project").await.unwrap().body, full);
    let raw = orch
        .db
        .local
        .execute("UPDATE projects SET preferences = preferences || 'x'", ())
        .await;
    assert!(raw.is_err(), "the column enforces the byte cap itself");
}

#[tokio::test]
async fn a_direct_save_closes_open_proposals_and_a_stale_save_is_refused() {
    let orch = fixture().await;
    let request = propose(&orch, "thread-run", Edit::Append("- From a thread"))
        .await
        .unwrap();
    save(&orch, 0, "- From the operator").await.unwrap();
    let stale = stored(&orch, &request.id).await;
    assert_eq!(stale.state, RequestState::Withdrawn);
    assert_eq!(decision(&stale), "stale");
    assert!(told(&orch, &request.id, "devops").await > 0);

    let refused = save(&orch, 0, "- An older editor").await.unwrap_err();
    assert!(refused.contains("changed since"), "{refused}");
    let saved = read(&orch, "project").await.unwrap();
    assert_eq!(
        (saved.body.as_str(), saved.revision),
        ("- From the operator", 1)
    );
}

#[tokio::test]
async fn accepting_one_threads_proposal_closes_anothers() {
    let orch = fixture().await;
    let ours = propose(&orch, "thread-run", Edit::Append("- Ours"))
        .await
        .unwrap();
    let theirs = propose(&orch, "rival-run", Edit::Append("- Theirs"))
        .await
        .unwrap();
    assert_eq!(open_proposals(&orch, "project").await.unwrap().len(), 2);
    accept(&orch, &ours).await.unwrap();
    drain(&orch).await;
    drain(&orch).await;
    assert_eq!(read(&orch, "project").await.unwrap().body, "- Ours");
    let theirs = stored(&orch, &theirs.id).await;
    assert_eq!(theirs.state, RequestState::Withdrawn);
    assert_eq!(decision(&theirs), "stale");
    assert!(told(&orch, &theirs.id, "ui").await > 0);
}

#[tokio::test]
async fn a_save_between_acceptance_and_dispatch_wins_and_closes_the_card() {
    let orch = fixture().await;
    let request = propose(&orch, "thread-run", Edit::Append("- Late"))
        .await
        .unwrap();
    accept(&orch, &request).await.unwrap();
    save(&orch, 0, "- Operator").await.unwrap();
    drain(&orch).await;
    drain(&orch).await;
    recover(&orch).await.unwrap();
    let saved = read(&orch, "project").await.unwrap();
    assert_eq!((saved.body.as_str(), saved.revision), ("- Operator", 1));
    let settled = stored(&orch, &request.id).await;
    assert_ne!(settled.state, RequestState::Done);
    assert_ne!(settled.state, RequestState::Open);
    assert!(open_proposals(&orch, "project").await.unwrap().is_empty());
}

#[tokio::test]
async fn a_save_between_preparing_and_filing_refuses_the_proposal() {
    let orch = fixture().await;
    let prepared = prepare(
        &orch,
        &callback("thread-run"),
        "project",
        Edit::Append("- Late"),
    )
    .await
    .unwrap();
    save(&orch, 0, "- Operator").await.unwrap();
    let refused = file(&orch, prepared).await.unwrap_err();
    assert!(
        refused.contains("changed while this proposal was prepared"),
        "{refused}"
    );
    assert!(open_proposals(&orch, "project").await.unwrap().is_empty());

    let again = propose(&orch, "thread-run", Edit::Append("- Late"))
        .await
        .unwrap();
    let act = decode_act(again.target.as_deref()).unwrap();
    assert_eq!(
        (act.from_revision, act.body.as_str()),
        (1, "- Operator\n- Late")
    );
}

#[tokio::test]
async fn an_overtaken_acceptance_stays_claimed_until_its_failure_and_closing_commit_together() {
    let orch = fixture().await;
    let request = propose(&orch, "thread-run", Edit::Append("- Late"))
        .await
        .unwrap();
    accept(&orch, &request).await.unwrap();
    save(&orch, 0, "- Operator").await.unwrap();
    orch.db
        .local
        .execute(
            "CREATE TRIGGER interrupt_closing BEFORE UPDATE OF withdrawal_json ON request_requesters
             BEGIN SELECT RAISE(ABORT,'interrupted while closing'); END",
            (),
        )
        .await
        .unwrap();
    drain(&orch).await;
    drain(&orch).await;
    assert_eq!(stored(&orch, &request.id).await.state, RequestState::Acting);
    let interrupted = recover(&orch).await.unwrap_err();
    assert!(
        interrupted.contains("interrupted while closing"),
        "{interrupted}"
    );
    assert_eq!(stored(&orch, &request.id).await.state, RequestState::Acting);

    orch.db
        .local
        .execute("DROP TRIGGER interrupt_closing", ())
        .await
        .unwrap();
    recover(&orch).await.unwrap();
    let closed = stored(&orch, &request.id).await;
    assert_eq!(closed.state, RequestState::Withdrawn);
    assert_eq!(decision(&closed), "stale");
    assert!(told(&orch, &request.id, "devops").await > 0);
    assert_eq!(read(&orch, "project").await.unwrap().body, "- Operator");
}
