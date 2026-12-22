use super::{LocalDb, MigrationRunner, RowExt, TURSO_MIGRATIONS};

const NAME: &str = "tenet_retirement";

async fn strings(db: &LocalDb, sql: &str) -> Vec<String> {
    db.query_all(sql.to_string(), (), |row| row.text(0))
        .await
        .unwrap()
}

const ROWS: &str = "SELECT rowid || '|' || id || '|' || number || '|' || status || '|'
      || COALESCE(verdict, '-') || '|' || COALESCE(slug, '-') || '|' || COALESCE(rationale, '-')
      || '|' || revision || '|' || COALESCE(answered_revision, '-') || '|'
      || COALESCE(parent_tenet_id, '-') || '|' || is_root || '|' || COALESCE(placed_at, '-')
      || '|' || COALESCE(placed_by_thread_id, '-') || '|'
      || COALESCE(needs_subtree_review_at, '-') || '|'
      || COALESCE(subtree_review_cause_tenet_id, '-') || '|' || created_at || '|' || updated_at
   FROM tenets ORDER BY id";

const OBJECTS: &str = "SELECT name FROM sqlite_schema
    WHERE tbl_name = 'tenets' AND type IN ('index', 'trigger') AND sql IS NOT NULL
    ORDER BY name";

#[tokio::test]
async fn the_rebuild_keeps_every_tenet_and_admits_only_retired() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("tenet-retirement.db"))
        .await
        .unwrap();
    let before: Vec<_> = TURSO_MIGRATIONS
        .iter()
        .take_while(|migration| migration.name() != NAME)
        .copied()
        .collect();
    let migration = *TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == NAME)
        .unwrap();
    MigrationRunner::new(before).run(&db).await.unwrap();
    db.execute_script(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES('p', 'default', 'P', 'p', '/tmp/p', 1, 1);
         INSERT INTO threads(id, project_id, name, created_at, updated_at)
           VALUES('t', 'p', 'design', 1, 1);
         INSERT INTO tenets(rowid, id, project_id, number, proposing_thread_id, slug, statement,
             rationale, status, verdict, answered_at, origin, proposer_principal_json, created_at,
             updated_at, revision, answered_revision, is_root, placed_at, placed_by_thread_id)
           VALUES(7, 'root', 'p', 1, 't', 'a-slug', 'Root.', 'Why.', 'approved', 'yes', 5,
             'standing', '{}', 2, 3, 2, 1, 1, 4, 't');
         INSERT INTO tenets(rowid, id, project_id, number, proposing_thread_id, statement, status,
             verdict, origin, proposer_principal_json, created_at, updated_at, parent_tenet_id,
             placed_at, needs_subtree_review_at, subtree_review_cause_tenet_id)
           VALUES(9, 'child', 'p', 2, 't', 'Child.', 'approved', 'your_call', 'standing', '{}',
             2, 3, 'root', 4, 6, 'root');
         INSERT INTO tenets(id, project_id, number, proposing_thread_id, statement, status,
             verdict, origin, proposer_principal_json, created_at, updated_at)
           VALUES('proposed', 'p', 3, 't', 'S.', 'proposed', NULL, 'standing', '{}', 1, 1),
                 ('declined', 'p', 4, 't', 'S.', 'declined', 'no', 'standing', '{}', 1, 1),
                 ('withdrawn', 'p', 5, 't', 'S.', 'withdrawn', NULL, 'standing', '{}', 1, 1),
                 ('superseded', 'p', 6, 't', 'S.', 'superseded', 'yes', 'standing', '{}', 1, 1);
         INSERT INTO tenet_revisions(id, tenet_id, project_id, revision, statement, state, created_at)
           VALUES('root:r1', 'root', 'p', 1, 'Root.', 'current', 1);
         INSERT INTO tenet_supersessions(tenet_id, project_id, superseded_number)
           VALUES('root', 'p', 6);
         INSERT INTO tenet_governs(tenet_id, project_id, kind, target, position)
           VALUES('root', 'p', 'crate', 'cairn-db', 0);
         INSERT INTO tenet_boundaries(tenet_a_id, tenet_b_id, project_id, created_at)
           VALUES('child', 'root', 'p', 1);
         DELETE FROM search_outbox;",
    )
    .await
    .unwrap();
    let rows = strings(&db, ROWS).await;
    let objects = strings(&db, OBJECTS).await;
    assert_eq!(rows.len(), 6);
    assert_eq!(objects.len(), 11, "{objects:?}");

    MigrationRunner::new(vec![migration])
        .run(&db)
        .await
        .unwrap();

    assert_eq!(strings(&db, ROWS).await, rows);
    assert_eq!(strings(&db, OBJECTS).await, objects);
    assert!(
        strings(&db, "SELECT source_id FROM search_outbox")
            .await
            .is_empty(),
        "the copy queues no search work"
    );
    for table in [
        "tenet_revisions",
        "tenet_supersessions",
        "tenet_governs",
        "tenet_boundaries",
    ] {
        assert_eq!(
            strings(&db, &format!("SELECT project_id FROM {table}")).await,
            ["p"],
            "{table}"
        );
    }
    assert_eq!(
        db.query_one(
            "SELECT proposed_retire FROM tenet_revisions WHERE id = 'root:r1'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap(),
        0
    );

    db.execute(
        "UPDATE tenets SET status = 'retired' WHERE id = 'child'",
        (),
    )
    .await
    .unwrap();
    assert_eq!(
        strings(&db, "SELECT source_id FROM search_outbox").await,
        ["child"]
    );
    for refused in [
        "UPDATE tenets SET status = 'gone' WHERE id = 'root'",
        "UPDATE tenets SET status = 'retired' WHERE id = 'proposed'",
        "UPDATE tenets SET parent_tenet_id = 'nobody' WHERE id = 'child'",
        "INSERT INTO tenet_governs(tenet_id, project_id, kind, target, position)
           VALUES('nobody', 'p', 'crate', 'x', 0)",
    ] {
        assert!(db.execute(refused, ()).await.is_err(), "{refused}");
    }
}
