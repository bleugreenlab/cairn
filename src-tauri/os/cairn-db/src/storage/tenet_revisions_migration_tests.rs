//! The `tenet_revisions` migration (cairn/9373) gives every tenet its revision
//! 1 and folds each tenet's errata, oldest first, into the revisions after it,
//! leaving the newest as the text in force.

use super::{LocalDb, MigrationRunner, RowExt, TURSO_MIGRATIONS};

async fn migrate(db: &LocalDb) {
    let migration = *TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == "tenet_revisions")
        .unwrap();
    MigrationRunner::new(vec![migration]).run(db).await.unwrap();
}

#[tokio::test]
async fn errata_fold_into_revisions_in_order_and_every_tenet_gets_revision_1() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open(temp.path().join("tenet-revisions.db"))
        .await
        .unwrap();
    db.execute_batch(
        "CREATE TABLE projects(id TEXT PRIMARY KEY, key TEXT NOT NULL);
         CREATE TABLE threads(id TEXT PRIMARY KEY, project_id TEXT NOT NULL, name TEXT NOT NULL);
         CREATE TABLE tenets(id TEXT PRIMARY KEY, project_id TEXT NOT NULL,
             proposing_thread_id TEXT NOT NULL, statement TEXT NOT NULL, rationale TEXT,
             verdict TEXT, proposer_principal_json TEXT NOT NULL, created_at INTEGER NOT NULL);
         CREATE TABLE tenet_errata(id TEXT PRIMARY KEY, tenet_id TEXT NOT NULL,
             project_id TEXT NOT NULL, thread_id TEXT NOT NULL,
             author_principal_json TEXT NOT NULL, text TEXT NOT NULL, created_at INTEGER NOT NULL);
         CREATE INDEX tenet_errata_by_tenet ON tenet_errata(tenet_id, created_at);
         CREATE INDEX tenet_errata_by_project ON tenet_errata(project_id);
         CREATE INDEX tenet_errata_by_thread ON tenet_errata(thread_id);
         INSERT INTO projects VALUES ('p', 'prj');
         INSERT INTO threads VALUES ('t', 'p', 'design');
         INSERT INTO tenets VALUES ('a', 'p', 't', 'Plain.', NULL, NULL, '{}', 1);
         INSERT INTO tenets VALUES ('b', 'p', 't', 'Corrected.', 'Why.', 'yes', '{}', 2);
         INSERT INTO tenet_errata VALUES ('e2', 'b', 'p', 't', '{\"run\":2}', 'Second.', 1796083200);
         INSERT INTO tenet_errata VALUES ('e1', 'b', 'p', 't', '{\"run\":1}', 'First.', 1795996800);",
    )
    .await
    .unwrap();

    migrate(&db).await;

    let rows = db
        .query_all(
            "SELECT tenet_id, revision, state, statement, COALESCE(rationale, ''),
                    COALESCE(reason, ''), COALESCE(author_principal_json, '')
               FROM tenet_revisions ORDER BY tenet_id, revision",
            (),
            |row| {
                Ok((
                    row.text(0)?,
                    row.i64(1)?,
                    row.text(2)?,
                    row.text(3)?,
                    row.text(4)?,
                    row.text(5)?,
                    row.text(6)?,
                ))
            },
        )
        .await
        .unwrap();
    let first = "Why.\n\nErratum (2026-11-30, prj/design): First.";
    let second = format!("{first}\n\nErratum (2026-12-01, prj/design): Second.");
    let row = |tenet: &str, revision, state: &str, rationale: &str, reason: &str, author: &str| {
        let statement = if tenet == "a" { "Plain." } else { "Corrected." };
        (
            tenet.to_string(),
            revision,
            state.to_string(),
            statement.to_string(),
            rationale.to_string(),
            reason.to_string(),
            author.to_string(),
        )
    };
    assert_eq!(
        rows,
        vec![
            row("a", 1, "current", "", "", "{}"),
            row("b", 1, "past", "Why.", "", "{}"),
            row("b", 2, "past", first, "erratum", "{\"run\":1}"),
            row("b", 3, "current", &second, "erratum", "{\"run\":2}"),
        ]
    );
    let tenets = db
        .query_all(
            "SELECT id, revision, COALESCE(answered_revision, 0), COALESCE(rationale, '')
               FROM tenets ORDER BY id",
            (),
            |row| Ok((row.text(0)?, row.i64(1)?, row.i64(2)?, row.text(3)?)),
        )
        .await
        .unwrap();
    assert_eq!(
        tenets,
        vec![
            ("a".to_string(), 1, 0, String::new()),
            ("b".to_string(), 3, 1, second),
        ]
    );
    assert_eq!(
        db.query_all(
            "SELECT name FROM sqlite_schema WHERE name = 'tenet_errata'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap(),
        Vec::<String>::new()
    );
}
