use super::{migrated_test_db, LocalDb, MigrationRunner, RowExt, TURSO_MIGRATIONS};

const EVENTS_MAX: &str = "SELECT MAX(e.created_at) FROM events e
     WHERE e.session_id = ?1 AND e.parent_tool_use_id IS NULL
       AND (e.input_tokens IS NOT NULL OR e.output_tokens IS NOT NULL
         OR e.cache_read_tokens IS NOT NULL OR e.cache_create_tokens IS NOT NULL)";

async fn opt_time(db: &LocalDb, sql: &str, session: &str) -> Option<i64> {
    db.query_opt(sql, (session.to_string(),), |row| row.opt_i64(0))
        .await
        .unwrap()
        .flatten()
}

async fn recorded(db: &LocalDb, session: &str) -> Option<i64> {
    opt_time(
        db,
        "SELECT last_model_request_at FROM sessions WHERE id = ?1",
        session,
    )
    .await
}

#[tokio::test]
async fn open_sessions_are_backfilled_with_their_newest_model_request() {
    let temp = tempfile::tempdir().unwrap();
    let db = LocalDb::open(temp.path().join("last-model-request.db"))
        .await
        .unwrap();
    db.execute_batch(
        "CREATE TABLE sessions(id TEXT PRIMARY KEY, status TEXT NOT NULL);
         CREATE TABLE events(id TEXT PRIMARY KEY, session_id TEXT, parent_tool_use_id TEXT,
             created_at INTEGER NOT NULL, input_tokens INTEGER, output_tokens INTEGER,
             cache_read_tokens INTEGER, cache_create_tokens INTEGER);
         CREATE INDEX idx_events_session_id ON events(session_id);
         INSERT INTO sessions VALUES ('used', 'open'), ('silent', 'open'), ('closed', 'closed');
         INSERT INTO events VALUES
           ('u1', 'used', NULL, 10, 1, NULL, NULL, NULL),
           ('u2', 'used', NULL, 30, NULL, NULL, 0, NULL),
           ('u3', 'used', NULL, 20, NULL, 1, NULL, NULL),
           ('u4', 'used', 'tool', 40, 1, 1, 1, 1),
           ('u5', 'used', NULL, 50, NULL, NULL, NULL, NULL),
           ('s1', 'silent', 'tool', 10, 1, NULL, NULL, NULL),
           ('s2', 'silent', NULL, 20, NULL, NULL, NULL, NULL),
           ('c1', 'closed', NULL, 10, 1, NULL, NULL, NULL);",
    )
    .await
    .unwrap();
    let migration = *TURSO_MIGRATIONS
        .iter()
        .find(|migration| migration.name() == "session_last_model_request")
        .unwrap();
    MigrationRunner::new(vec![migration])
        .run(&db)
        .await
        .unwrap();

    assert_eq!(recorded(&db, "used").await, Some(30));
    assert_eq!(opt_time(&db, EVENTS_MAX, "used").await, Some(30));
    assert_eq!(recorded(&db, "silent").await, None);
    assert_eq!(recorded(&db, "closed").await, None);
}

#[tokio::test]
async fn every_event_insert_keeps_the_newest_model_request() {
    let db = migrated_test_db("last-model-request-trigger").await;
    db.execute_batch(&format!(
        "{}
         INSERT INTO jobs(id, project_id, status, created_at, updated_at)
           VALUES ('job', 'project', 'running', 1, 1);
         INSERT INTO sessions(id, job_id, backend, status, sequence, created_at, updated_at)
           VALUES ('s', 'job', 'claude', 'open', 1, 1, 1), ('other', 'job', 'claude', 'open', 2, 1, 1);
         INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
           VALUES ('r', 'job', 's', 'live', 1, 1);",
        super::TEST_PROJECT_SQL
    ))
    .await
    .unwrap();
    for (sequence, (at, parent, column, expected)) in [
        (10, "NULL", "thinking_tokens", None),
        (20, "'tool'", "input_tokens", None),
        (30, "NULL", "input_tokens", Some(30)),
        (40, "NULL", "output_tokens", Some(40)),
        (50, "NULL", "cache_read_tokens", Some(50)),
        (60, "NULL", "cache_create_tokens", Some(60)),
        (55, "NULL", "input_tokens", Some(60)),
        (70, "'tool'", "output_tokens", Some(60)),
        (80, "NULL", "thinking_tokens", Some(60)),
    ]
    .into_iter()
    .enumerate()
    {
        db.execute(
            &format!(
                "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                     created_at, parent_tool_use_id, {column})
                 VALUES ('e{sequence}', 'r', 's', {sequence}, {at}, 'assistant', '{{}}', {at}, {parent}, 0)"
            ),
            (),
        )
        .await
        .unwrap();
        assert_eq!(recorded(&db, "s").await, expected, "{column} at {at}");
        assert_eq!(opt_time(&db, EVENTS_MAX, "s").await, expected);
    }
    assert_eq!(recorded(&db, "other").await, None);
}
