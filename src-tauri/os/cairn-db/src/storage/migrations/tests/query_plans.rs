use super::*;

#[tokio::test]
async fn event_vibe_revision_is_assigned_from_the_index_edge() {
    const NEWEST_REVISION: &str = "SELECT revision FROM event_vibes ORDER BY revision DESC LIMIT 1";

    let db = migrated_db().await.unwrap();
    let plan = explain_plan(&db, NEWEST_REVISION).await;

    assert!(
        plan.iter()
            .any(|step| step.contains("idx_event_vibes_revision")),
        "the revision edge must be reached through its index, got {plan:?}"
    );
    assert!(
        !plan.iter().any(|step| crate::storage::plan_has_sort(step)),
        "the index order must satisfy ORDER BY without a sort, got {plan:?}"
    );
}

#[tokio::test]
async fn the_artifact_embedding_walk_reads_only_its_covering_index() {
    const ARTIFACT_VERSIONS: &str =
        "SELECT id, job_id, COALESCE(output_name, artifact_type), version, created_at, rowid
       FROM artifacts INDEXED BY idx_artifacts_embedding_scan
      WHERE job_id IS NOT NULL";
    const INDEX: &str = "idx_artifacts_embedding_scan";
    const MIGRATION: &str = "index_artifacts_embedding_scan";

    async fn assert_index_only(db: &LocalDb, lineage: &str) {
        assert_eq!(
            explain_plan(db, ARTIFACT_VERSIONS).await,
            [format!("SCAN artifacts USING COVERING INDEX {INDEX}")],
            "{lineage}"
        );
        let program = db
            .query_all(format!("EXPLAIN {ARTIFACT_VERSIONS}"), (), |row| {
                Ok((row.text(1)?, row.text(7)?))
            })
            .await
            .unwrap();
        let opens: Vec<&str> = program
            .iter()
            .filter(|(opcode, _)| opcode == "OpenRead")
            .map(|(_, comment)| comment.as_str())
            .collect();
        assert!(
            opens.len() == 1 && opens[0].starts_with(&format!("index={INDEX}")),
            "{lineage}: only the covering index is opened: {program:#?}"
        );
        assert!(
            !program.iter().any(|(opcode, _)| matches!(
                opcode.as_str(),
                "DeferredSeek" | "SeekRowid" | "NotExists" | "SorterOpen"
            )),
            "{lineage}: no table seek and no sort: {program:#?}"
        );
        db.query_all(ARTIFACT_VERSIONS, (), |row| row.text(0))
            .await
            .unwrap();
    }

    let private = migrated_db().await.unwrap();
    assert_index_only(&private, "private").await;

    let lineage = "private";
    let migrations = TURSO_MIGRATIONS.to_vec();
    let temp = tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(temp.path().join("artifact-embedding-scan.turso.db"))
        .await
        .unwrap();
    let before = migrations
        .iter()
        .take_while(|migration| migration.name() != MIGRATION)
        .copied()
        .collect::<Vec<_>>();
    assert!(
        before.len() < migrations.len(),
        "{lineage} carries {MIGRATION}"
    );
    MigrationRunner::new(before).run(&db).await.unwrap();
    assert_eq!(index_sql(&db, INDEX).await, None, "{lineage}");
    MigrationRunner::new(migrations).run(&db).await.unwrap();
    assert_index_only(&db, &format!("{lineage} upgraded")).await;
}

#[tokio::test]
async fn deleting_events_with_final_streams_does_not_scan_streams() {
    async fn delete_program(db: &LocalDb) -> Vec<(String, String)> {
        db.query_all("EXPLAIN DELETE FROM events WHERE id = 'e'", (), |row| {
            Ok((row.text(1)?, row.text(7)?))
        })
        .await
        .unwrap()
    }
    fn scans_streams(program: &[(String, String)]) -> bool {
        program
            .iter()
            .any(|(opcode, comment)| opcode == "Rewind" && comment.contains("message_streams"))
    }

    let db = migrated_db().await.unwrap();
    let program = delete_program(&db).await;
    assert!(
        program.iter().any(|(opcode, comment)| opcode == "OpenRead"
            && comment.contains("index=idx_message_streams_final_event")),
        "the final_event_id SET NULL action must seek its index: {program:#?}"
    );
    assert!(
        !scans_streams(&program),
        "deleting an event must not scan message_streams: {program:#?}"
    );

    db.execute_script(
        "INSERT INTO runs(id, status, created_at, updated_at) VALUES ('r', 'running', 1, 1);
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data, created_at)
               VALUES ('e0', 'r', 's', 0, 1, 'assistant', '{}', 1),
                      ('e1', 'r', 's', 1, 1, 'assistant', '{}', 1),
                      ('e2', 'r', 's', 2, 1, 'assistant', '{}', 1);
             INSERT INTO message_streams(id, run_id, backend, sequence, status, final_event_id,
                                         created_at, updated_at)
               VALUES ('m0', 'r', 'b', 0, 'finalized', 'e0', 1, 1),
                      ('m1', 'r', 'b', 1, 'finalized', 'e1', 1, 1),
                      ('m2', 'r', 'b', 2, 'finalized', 'e2', 1, 1);
             DELETE FROM events WHERE id IN ('e1', 'e2');",
    )
    .await
    .unwrap();
    let nulled = db
        .query_one(
            "SELECT COUNT(*) FROM message_streams WHERE final_event_id IS NULL",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    let kept = db
        .query_one(
            "SELECT COUNT(*) FROM message_streams WHERE final_event_id IS NOT NULL",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(
        (nulled, kept),
        (2, 1),
        "deleted events' streams survive with final_event_id cleared; the rest are untouched"
    );

    db.execute("DROP INDEX idx_message_streams_final_event", ())
        .await
        .unwrap();
    let unindexed = delete_program(&db).await;
    assert!(
        scans_streams(&unindexed),
        "without its index the action must scan message_streams: {unindexed:#?}"
    );
}

async fn index_sql(db: &LocalDb, name: &str) -> Option<String> {
    let name = name.to_string();
    db.read(move |conn| {
        let name = name.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT sql FROM sqlite_master WHERE type='index' AND name=?1",
                    (name,),
                )
                .await?;
            Ok(match rows.next().await? {
                Some(row) => row.opt_text(0)?,
                None => None,
            })
        })
    })
    .await
    .unwrap()
}
