use cairn_core::internal::node_scratch::owner::testing::finish_thread_open;
use cairn_core::internal::node_scratch::owner::{
    advance_head, load, open_addressed, open_by_uri, open_for_owner, owner_for_job, thread_is_open,
    ScratchOwner,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

async fn db() -> (tempfile::TempDir, LocalDb) {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(temp.path().join("db.turso.db"))
        .await
        .unwrap();
    (temp, db)
}

async fn seed(db: &LocalDb) {
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'nsc', '/tmp/nsc', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i', 'p', 7, 'Issue', 'active', 'none', 1, 1);
             INSERT INTO executions(id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, triggered_by)
               VALUES ('e', 'r', 'i', 'p', 'running', 1, 1, '{}', 'manual');
             INSERT INTO jobs(id, execution_id, issue_id, project_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('planner', 'e', 'i', 'p', 'planner', 'running', 'planner', 1, 1),
                      ('builder', 'e', 'i', 'p', 'builder', 'running', 'builder', 1, 1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, parent_job_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('task', 'e', 'i', 'p', 'builder', 'review', 'running', 'review', 1, 1),
                      ('nested', 'e', 'i', 'p', 'task', 'deep', 'running', 'deep', 1, 1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t', 'p', 'document', 'active', 'none', 1, 1);
             INSERT INTO jobs(id, project_id, thread_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('session', 'p', 't', 'Thread', 'running', 'thread', 1, 1);
             INSERT INTO jobs(id, project_id, thread_id, parent_job_id, node_name, status, uri_segment, created_at, updated_at)
               VALUES ('thread-task', 'p', 't', 'session', 'Design', 'running', 'design', 1, 1);",
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn scratch_open_reclaims_only_after_the_thread_is_known_closed() {
    use cairn_core_base::db::DbState;
    use cairn_core_base::node_scratch::store;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{DbError, SearchIndex};
    use std::sync::Arc;

    let (temp, db) = db().await;
    seed(&db).await;
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(
            Arc::new(db),
            Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap()),
        )),
        Arc::new(TestServicesBuilder::new().build()),
        temp.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    let db = &orch.db.local;
    let owner = owner_for_job(db, "session").await.unwrap().unwrap();
    let scratch = open_addressed(&orch, db, &owner).await.unwrap();
    let repo = store::open(temp.path(), &scratch.project_id, &scratch.id).unwrap();
    let oid = store::write_blob(&repo, b"keep me").unwrap();

    let error = finish_thread_open(
        &orch,
        &owner,
        &scratch,
        Err(DbError::Row("owner status temporarily unavailable".into())),
    )
    .await
    .unwrap_err();
    assert!(error.contains("owner status temporarily unavailable"));
    assert_eq!(
        open_by_uri(db, &owner.uri).await.unwrap().unwrap().id,
        scratch.id
    );
    assert_eq!(
        repo.run(["cat-file", "blob", &oid], None).unwrap(),
        b"keep me"
    );

    db.execute("UPDATE threads SET status='closed' WHERE id='t'", ())
        .await
        .unwrap();
    let status = thread_is_open(db, "t").await;
    let refusal = finish_thread_open(&orch, &owner, &scratch, status)
        .await
        .unwrap_err();
    assert!(refusal.contains("closed with its owner"));
    assert!(open_by_uri(db, &owner.uri).await.unwrap().is_none());
    assert!(!repo.git_dir().exists());
}

#[tokio::test]
async fn tasks_resolve_to_their_node_and_nodes_stay_apart() {
    let (_temp, db) = db().await;
    seed(&db).await;
    let uri = |owner: Option<ScratchOwner>| owner.expect("an owner").uri;
    assert_eq!(
        uri(owner_for_job(&db, "builder").await.unwrap()),
        "cairn://p/nsc/7/1/builder"
    );
    assert_eq!(
        uri(owner_for_job(&db, "task").await.unwrap()),
        "cairn://p/nsc/7/1/builder",
        "a task shares its parent's scratch"
    );
    assert_eq!(
        uri(owner_for_job(&db, "nested").await.unwrap()),
        "cairn://p/nsc/7/1/builder",
        "a nested task resolves to the node, not to the task above it"
    );
    assert_eq!(
        uri(owner_for_job(&db, "planner").await.unwrap()),
        "cairn://p/nsc/7/1/planner",
        "planner and builder are separate nodes"
    );
    assert_eq!(
        uri(owner_for_job(&db, "session").await.unwrap()),
        "cairn://p/nsc/t/document"
    );
    let thread_task = owner_for_job(&db, "thread-task").await.unwrap().unwrap();
    assert_eq!(thread_task.uri, "cairn://p/nsc/t/document");
    assert_eq!(thread_task.thread_id.as_deref(), Some("t"));

    let builder = open_for_owner(&db, &owner_for_job(&db, "builder").await.unwrap().unwrap())
        .await
        .unwrap();
    let via_task = open_for_owner(&db, &owner_for_job(&db, "nested").await.unwrap().unwrap())
        .await
        .unwrap();
    let planner = open_for_owner(&db, &owner_for_job(&db, "planner").await.unwrap().unwrap())
        .await
        .unwrap();
    assert_eq!(builder.id, via_task.id);
    assert_ne!(builder.id, planner.id);
    assert_eq!(builder.issue_id.as_deref(), Some("i"));
}

#[tokio::test]
async fn the_head_advances_only_by_compare_and_swap() {
    let (_temp, db) = db().await;
    seed(&db).await;
    let owner = owner_for_job(&db, "builder").await.unwrap().unwrap();
    let scratch = open_for_owner(&db, &owner).await.unwrap();
    let first = "a".repeat(40);
    assert!(advance_head(&db, &scratch.id, None, &first, 10, 10, "m")
        .await
        .unwrap());
    assert!(
        !advance_head(&db, &scratch.id, None, &"b".repeat(40), 5, 5, "m")
            .await
            .unwrap(),
        "a writer that read a stale head must not win"
    );
    assert!(
        advance_head(&db, &scratch.id, Some(&first), &"c".repeat(40), 4, 3, "n")
            .await
            .unwrap()
    );
    let row = load(&db, &scratch.id).await.unwrap().unwrap();
    assert_eq!(row.head_commit, Some("c".repeat(40)));
    assert_eq!((row.head_bytes, row.written_bytes), (4, 13));
    assert_eq!(row.head_seq, 2, "every advance moves the sequence");
    assert_eq!(row.head_executor_id.as_deref(), Some("n"));
}
