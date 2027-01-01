use cairn_core::internal::orchestrator::wakes::{home_job_for_resource, names_home};

#[tokio::test]
async fn a_child_threads_address_is_its_own_home() {
    let db = cairn_core_base::storage::migrated_test_db("addressed-child.db").await;
    db.execute_batch(
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','Cairn','cairn','/tmp/cairn',1,1);
         INSERT INTO threads(id,project_id,name,status,created_at,updated_at) VALUES('t','p','execution','active',1,1);",
    )
    .await
    .unwrap();
    let child = cairn_core::threads::crud::create(
        &db,
        cairn_db::models::CreateThread {
            project_id: "p".into(),
            name: Some("latency".into()),
            jurisdiction: Some("Latency metrics".into()),
            definition: None,
            model: None,
            parent_thread_id: Some("t".into()),
        },
    )
    .await
    .unwrap();
    let parent_session = cairn_core::threads::ensure_thread_session(&db, "t")
        .await
        .unwrap();
    let child_session = cairn_core::threads::ensure_thread_session(&db, &child.id)
        .await
        .unwrap();
    let parse = |uri: &str| cairn_uri::parse_uri(uri).unwrap();
    for (uri, session) in [
        ("cairn://p/cairn/t/execution/latency", &child_session),
        ("cairn://p/cairn/t/execution", &parent_session),
    ] {
        assert!(names_home(&parse(uri)), "{uri}");
        assert_eq!(
            home_job_for_resource(&db, &parse(uri))
                .await
                .unwrap()
                .as_ref(),
            Some(session),
            "{uri}"
        );
    }
    assert!(names_home(&parse(
        "cairn://p/cairn/t/execution/latency/task/explore"
    )));
    assert!(!names_home(&parse(
        "cairn://p/cairn/t/execution/latency/db"
    )));
}
