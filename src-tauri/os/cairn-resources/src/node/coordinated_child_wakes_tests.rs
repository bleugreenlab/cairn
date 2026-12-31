use super::read_node_wakes;
use cairn_core_base::storage::LocalDb;

async fn test_db() -> LocalDb {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("coordinated-child-wakes.db");
    std::mem::forget(temp);
    let db = LocalDb::open_migrated_for_test(path).await.unwrap();
    db
}

async fn seed(db: &LocalDb) {
    for sql in [
        "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1)",
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p','w','P','prj','/tmp/p',1,1)",
        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at) VALUES ('parent','p',1,'Parent','active',1,1)",
        "INSERT INTO issues (id, project_id, number, title, status, parent_issue_id, created_at, updated_at) VALUES ('child','p',2,'Child','active','parent',2,2)",
        "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq) VALUES ('e','recipe','parent','p','running',1,1)",
        "INSERT INTO jobs (id, execution_id, issue_id, project_id, status, current_session_id, uri_segment, node_name, created_at, updated_at) VALUES ('coord','e','parent','p','running','sess','coordinator','Coordinator',1,1)",
    ] {
        db.execute(sql, ()).await.unwrap();
    }
}

#[tokio::test]
async fn wakes_lists_the_children_a_coordinator_drives() {
    let db = test_db().await;
    seed(&db).await;

    let rendered = read_node_wakes(&db, "prj", 1, 1, "coordinator")
        .await
        .unwrap();

    assert!(
        rendered.contains("- `cairn://p/prj/2` active"),
        "the coordinated child must be named with its status: {rendered}"
    );
    assert!(
        rendered.contains("next coordinator execution"),
        "an issue-parent coordinator keeps the coordinator wording: {rendered}"
    );
    assert!(
        !rendered.contains("resolved children are not listed")
            && !rendered.contains("resolved child is not listed"),
        "no resolved children, no count line: {rendered}"
    );
}

#[tokio::test]
async fn wakes_lists_open_children_with_status_and_counts_resolved_ones() {
    let db = test_db().await;
    seed(&db).await;
    for (id, number, status) in [
        ("waiting-child", 3, "waiting"),
        ("merged-child", 4, "merged"),
        ("closed-child", 5, "closed"),
        ("done-child", 6, "done"),
    ] {
        db.execute(
            "INSERT INTO issues (id, project_id, number, title, status, parent_issue_id, created_at, updated_at) VALUES (?1,'p',?2,'Child',?3,'parent',2,2)",
            (id, number, status),
        )
        .await
        .unwrap();
    }

    let rendered = read_node_wakes(&db, "prj", 1, 1, "coordinator")
        .await
        .unwrap();

    assert!(
        rendered.contains("- `cairn://p/prj/2` active\n"),
        "{rendered}"
    );
    assert!(
        rendered.contains("- `cairn://p/prj/3` waiting\n"),
        "{rendered}"
    );
    for resolved in ["cairn://p/prj/4", "cairn://p/prj/5", "cairn://p/prj/6"] {
        assert!(
            !rendered.contains(resolved),
            "a resolved child gets no line: {rendered}"
        );
    }
    assert_eq!(
        rendered.matches("resolved children are not listed").count(),
        1,
        "{rendered}"
    );
    assert!(
        rendered.contains("3 resolved children are not listed; they no longer wake you. All of them: `cairn://p/prj/1`"),
        "{rendered}"
    );
    let mutations = rendered.find("## Mutations").unwrap();
    let children = rendered.find("## Coordinated child issues").unwrap();
    assert!(
        mutations < children,
        "the unbounded child list comes after the mutation grammar: {rendered}"
    );
}

#[tokio::test]
async fn wakes_prints_no_child_block_for_a_home_without_children() {
    let db = test_db().await;
    seed(&db).await;
    db.execute("DELETE FROM issues WHERE id = 'child'", ())
        .await
        .unwrap();

    let rendered = read_node_wakes(&db, "prj", 1, 1, "coordinator")
        .await
        .unwrap();

    assert!(
        !rendered.contains("## Coordinated child issues"),
        "{rendered}"
    );
}
