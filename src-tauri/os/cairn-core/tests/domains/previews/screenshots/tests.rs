use cairn_core::previews::screenshots::list;
use cairn_core_base::storage::{LocalDb, MigrationRunner, TURSO_MIGRATIONS};

#[tokio::test]
async fn route_captures_carry_over_as_labelled_screenshots() {
    let dir = tempfile::tempdir().unwrap();
    let db = LocalDb::open(dir.path().join("carry-over.db"))
        .await
        .unwrap();
    let before = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != "preview_screenshots")
        .copied()
        .collect::<Vec<_>>();
    assert!(before.len() < TURSO_MIGRATIONS.len());
    MigrationRunner::new(before).run(&db).await.unwrap();
    for sql in [
        "INSERT OR IGNORE INTO workspaces (id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1)",
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p', 'w', 'P', 'prj', '/r', 1, 1)",
        "INSERT INTO preview_captures (id, run_id, project_id, branch, issue_id, commit_id, ui_tree_hash, route_index, route_path, route_label, image_uri, captured_at) VALUES ('second', 'r', 'p', 'b', NULL, 'c', 'h', 1, '/two', 'Two', 'cairn://p/prj/1/images/2', 5), ('first', 'r', 'p', 'b', NULL, 'c', 'h', 0, '/one', 'One', 'cairn://p/prj/1/images/1', 5)",
    ] {
        db.execute(sql, ()).await.unwrap();
    }

    MigrationRunner::new(TURSO_MIGRATIONS.to_vec())
        .run(&db)
        .await
        .unwrap();

    let carried = list(&db, "p", "b").await.unwrap();
    assert_eq!(
        carried
            .iter()
            .map(|row| (row.id.as_str(), row.label.as_str(), row.scene.as_deref()))
            .collect::<Vec<_>>(),
        [
            ("first", "One", Some("/one")),
            ("second", "Two", Some("/two"))
        ]
    );
    assert_eq!(carried[0].image_uri, "cairn://p/prj/1/images/1");
    assert_eq!(carried[0].commit_id.as_deref(), Some("c"));
}
