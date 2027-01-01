use cairn_core::execution::delegation::is_spawner_lineage;
use cairn_core_base::storage::LocalDb;

async fn tree() -> LocalDb {
    let db = cairn_core_base::storage::migrated_test_db("task-stop-lineage.db").await;
    db.execute_script(
        r#"INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p1', 'default', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);
           INSERT INTO issues (id, project_id, number, title, description, status, progress, attention, priority, created_at, updated_at)
           VALUES ('i1', 'p1', 7, 'Parent issue', '', 'active', 'active', 'none', 0, 1, 1);
           INSERT INTO jobs (id, project_id, issue_id, status, node_name, uri_segment, created_at, updated_at)
           VALUES ('j-node', 'p1', 'i1', 'running', 'builder', 'builder', 1, 1),
                  ('j-other', 'p1', 'i1', 'running', 'planner', 'planner', 1, 1);
           INSERT INTO jobs (id, parent_job_id, project_id, issue_id, status, node_name, uri_segment, created_at, updated_at)
           VALUES ('j-task', 'j-node', 'p1', 'i1', 'running', 'probe', 'probe', 2, 2),
                  ('j-sibling', 'j-node', 'p1', 'i1', 'running', 'other', 'other', 2, 2),
                  ('j-sub', 'j-task', 'p1', 'i1', 'running', 'deeper', 'deeper', 3, 3);"#,
    )
    .await
    .unwrap();
    db
}

#[tokio::test]
async fn only_the_spawner_lineage_may_stop_a_task() {
    let db = tree().await;
    let node = "cairn://p/cairn/7/1/builder";
    let task = "cairn://p/cairn/7/1/builder/task/probe";
    assert!(is_spawner_lineage(&db, "j-node", node, "j-task")
        .await
        .unwrap());
    assert!(is_spawner_lineage(&db, "j-task", task, "j-sub")
        .await
        .unwrap());
    assert!(is_spawner_lineage(&db, "j-node", node, "j-sub")
        .await
        .unwrap());
    let refused = [
        ("j-task", task, "j-task"),
        (
            "j-sibling",
            "cairn://p/cairn/7/1/builder/task/other",
            "j-task",
        ),
        ("j-other", "cairn://p/cairn/7/1/planner", "j-task"),
        (
            "j-sub",
            "cairn://p/cairn/7/1/builder/task/probe/task/deeper",
            "j-task",
        ),
    ];
    for (actor, home, target) in refused {
        assert!(
            !is_spawner_lineage(&db, actor, home, target).await.unwrap(),
            "{actor} must not stop {target}"
        );
    }
    assert!(
        is_spawner_lineage(&db, "j-node", node, "j-missing")
            .await
            .is_err(),
        "a lookup that finds nothing fails closed"
    );
}
