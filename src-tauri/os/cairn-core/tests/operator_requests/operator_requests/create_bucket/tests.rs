use cairn_common::buckets::{RetentionPolicy, Sensitivity};
use cairn_common::identity::{AppearanceSnapshot, PrincipalRef, VerificationLevel};
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::*;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::orchestrator::OrchestratorBuilder;
use cairn_core::operator_requests::create_bucket::*;
use cairn_core::operator_requests::create_thread::testing::{accept, decline, drain};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::RowExt;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_db::storage::requests as store;
use std::sync::Arc;

async fn fixture() -> Orchestrator {
    let root = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(root.join("buckets.db"))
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
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('project','workspace','P','project','/tmp/buckets',1,1)",
            "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('thread','project','devops',1,1)",
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('issue','project',1,'Ask','active','thread',1,1)",
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('execution','recipe','issue','project','running',1,1)",
            "INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('job','execution','issue','project','Builder','running',1,1,'builder')",
            "INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at,uri_segment) VALUES('thread-job','project','thread','Thread','running',1,1,'thread')",
            "INSERT INTO jobs(id,project_id,parent_job_id,node_name,status,created_at,updated_at,uri_segment) VALUES('task-job','project','thread-job','task','running',1,1,'survey')",
            "INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('run','project','issue','job','live',1,1,'resume')",
            "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('thread-run','project','thread-job','live',1,1,'resume')",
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

fn ask(name: &str, max_bytes: u64) -> BucketAsk {
    BucketAsk {
        name: name.into(),
        max_bytes,
        retention: RetentionPolicy {
            superseded_blob_retention_days: 30,
        },
        sensitivity: Sensitivity::Confidential,
        lineage: Some("Nightly crawl of the docs site".into()),
    }
}

async fn count(orch: &Orchestrator, sql: &str) -> i64 {
    orch.db
        .local
        .query_opt(sql.to_string(), (), |row| row.i64(0))
        .await
        .unwrap()
        .unwrap()
}

async fn stored(orch: &Orchestrator, id: &str) -> OperatorRequest {
    store::get_request(&orch.db.local, id)
        .await
        .unwrap()
        .unwrap()
}

async fn accept_and_create(orch: &Orchestrator, id: &str) {
    accept(orch, &stored(orch, id).await).await.unwrap();
    drain(orch).await;
    drain(orch).await;
}

#[tokio::test]
async fn a_request_creates_nothing_until_accepted_then_exactly_the_bucket() {
    let orch = fixture().await;
    let filed = request_create(&orch, &callback("thread-run"), ask("crawl", 5 << 30))
        .await
        .unwrap();
    assert!(filed.created);
    assert_eq!(filed.request.kind, RequestKind::CreateBucket);
    assert_eq!(filed.request.state, RequestState::Open);
    assert_eq!(
        filed.request.kind.verification_floor(),
        VerificationLevel::OperatorCredential
    );
    assert_eq!(count(&orch, "SELECT count(*) FROM buckets").await, 0);
    let act = decode_act(filed.request.target.as_deref()).unwrap();
    assert_eq!(act.thread_id, "thread");
    assert_eq!(act.thread_home, "devops");
    let facts: CreateBucketFacts =
        serde_json::from_value(filed.request.facts.clone().unwrap().document["document"].clone())
            .unwrap();
    assert_eq!(facts.act, act);

    accept_and_create(&orch, &filed.request.id).await;
    let (id, approved, principal, appearance, retention, sensitivity, max_bytes) = orch
        .db
        .local
        .query_opt(
            "SELECT id, approved_request_id, created_by_principal_json, created_by_appearance_json,
                        retention_policy_json, sensitivity, max_bytes
                   FROM buckets WHERE thread_id = 'thread' AND name = 'crawl'",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.text(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.text(5)?,
                    row.i64(6)?,
                ))
            },
        )
        .await
        .unwrap()
        .unwrap();
    let done = stored(&orch, &filed.request.id).await;
    assert_eq!(done.state, RequestState::Done);
    assert_eq!(approved, filed.request.id);
    assert_eq!(id, done.attempts[0].id);
    let principal: PrincipalRef = serde_json::from_str(&principal).unwrap();
    let appearance: AppearanceSnapshot = serde_json::from_str(&appearance).unwrap();
    assert_eq!(principal, act.requester_principal);
    assert_eq!(appearance, act.requester_appearance);
    assert_eq!(retention, r#"{"supersededBlobRetentionDays":30}"#);
    assert_eq!(sensitivity, "confidential");
    assert_eq!(max_bytes, 5 << 30);
    let outcome = cairn_core::operator_requests::wait::render_outcome(&done);
    assert!(
        outcome.contains("the bucket crawl of thread devops now exists"),
        "{outcome}"
    );

    orch.db
        .local
        .execute("UPDATE threads SET name = 'ops' WHERE id = 'thread'", ())
        .await
        .unwrap();
    assert_eq!(
            count(
                &orch,
                "SELECT count(*) FROM buckets WHERE thread_id = 'thread' AND name = 'crawl' AND deleted_at IS NULL"
            )
            .await,
            1
        );
}

#[tokio::test]
async fn a_thread_task_asks_for_its_thread_and_an_issue_run_is_refused() {
    let orch = fixture().await;
    let filed = request_create(&orch, &callback("task-run"), ask("crawl", 1 << 30))
        .await
        .unwrap();
    let act = decode_act(filed.request.target.as_deref()).unwrap();
    assert_eq!(act.thread_id, "thread");

    let refused = request_create(&orch, &callback("run"), ask("other", 1 << 30))
        .await
        .unwrap_err();
    assert!(refused.contains("acts for no thread"), "{refused}");
    let generic = cairn_core::operator_requests::file(
        &orch,
        &callback("thread-run"),
        FileOperatorRequest {
            kind: RequestKind::CreateBucket,
            act: None,
            draft: None,
            target: None,
            rationale: "a bucket please".into(),
            waiting: vec![],
            requirements: Default::default(),
        },
    )
    .await
    .unwrap_err();
    assert!(generic.contains("request_create"), "{generic}");
    for invalid in [ask("Crawl", 1 << 30), ask("crawl", 0)] {
        assert!(request_create(&orch, &callback("thread-run"), invalid)
            .await
            .is_err());
    }
    assert_eq!(
        count(
            &orch,
            "SELECT count(*) FROM requests WHERE kind = 'create_bucket'"
        )
        .await,
        1
    );
}

#[tokio::test]
async fn one_open_request_holds_a_bucket_name_until_it_settles() {
    let orch = fixture().await;
    let first = request_create(&orch, &callback("thread-run"), ask("crawl", 1 << 30))
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    let again = request_create(&orch, &callback("thread-run"), ask("crawl", 1 << 30))
        .await
        .unwrap();
    assert!(!again.created);
    assert_eq!(again.request.id, first.request.id);
    let other = request_create(&orch, &callback("thread-run"), ask("crawl", 2 << 30))
        .await
        .unwrap_err();
    assert!(other.contains(&first.request.uri), "{other}");
    decline(&orch, &stored(&orch, &first.request.id).await, "Too big").await;
    drain(&orch).await;
    let declined = stored(&orch, &first.request.id).await;
    let outcome = cairn_core::operator_requests::wait::render_outcome(&declined);
    assert!(
        outcome.contains("no bucket was created") && outcome.contains("Too big"),
        "{outcome}"
    );
    assert_eq!(count(&orch, "SELECT count(*) FROM buckets").await, 0);
    let fresh = request_create(&orch, &callback("thread-run"), ask("crawl", 2 << 30))
        .await
        .unwrap();
    assert_ne!(fresh.request.id, first.request.id);
}

#[tokio::test]
async fn a_live_name_is_refused_by_the_service_and_the_index() {
    let orch = fixture().await;
    let filed = request_create(&orch, &callback("thread-run"), ask("crawl", 1 << 30))
        .await
        .unwrap();
    accept_and_create(&orch, &filed.request.id).await;
    let refused = request_create(&orch, &callback("thread-run"), ask("crawl", 1 << 30))
        .await
        .unwrap_err();
    assert!(
        refused.contains("already has a live bucket named crawl"),
        "{refused}"
    );
    let raw = |id: &str| {
        format!(
                "INSERT INTO buckets(id,project_id,thread_id,name,max_bytes,retention_policy_json,sensitivity,created_by_principal_json,created_by_appearance_json,approved_request_id,created_at)
                 VALUES('{id}','project','thread','crawl',1,'{{}}','internal','{{}}','{{}}','r',1)"
            )
    };
    let duplicate = orch.db.local.execute(raw("raw"), ()).await.unwrap_err();
    assert!(
        duplicate.to_string().contains("idx_buckets_live_name")
            || duplicate
                .to_string()
                .to_ascii_lowercase()
                .contains("unique"),
        "{duplicate}"
    );
    orch.db
            .local
            .execute(
                "UPDATE buckets SET deleted_at = 2, deleted_by_principal_json = '{}', deleted_by_appearance_json = '{}'",
                (),
            )
            .await
            .unwrap();
    orch.db.local.execute(raw("raw"), ()).await.unwrap();
}

#[tokio::test]
async fn a_name_taken_after_acceptance_settles_without_a_second_bucket() {
    let orch = fixture().await;
    let filed = request_create(&orch, &callback("thread-run"), ask("crawl", 1 << 30))
        .await
        .unwrap();
    accept(&orch, &stored(&orch, &filed.request.id).await)
        .await
        .unwrap();
    orch.db
            .local
            .execute(
                "INSERT INTO buckets(id,project_id,thread_id,name,max_bytes,retention_policy_json,sensitivity,created_by_principal_json,created_by_appearance_json,approved_request_id,created_at)
                 VALUES('operator','project','thread','crawl',1,'{}','internal','{}','{}','r',1)",
                (),
            )
            .await
            .unwrap();
    drain(&orch).await;
    drain(&orch).await;
    recover(&orch).await.unwrap();
    assert_eq!(count(&orch, "SELECT count(*) FROM buckets").await, 1);
    let settled = stored(&orch, &filed.request.id).await;
    assert_ne!(settled.state, RequestState::Done);
    let outcome = cairn_core::operator_requests::wait::render_outcome(&settled);
    assert!(
        outcome.contains("no bucket was created") && outcome.contains("already has a live bucket"),
        "{outcome}"
    );
}
