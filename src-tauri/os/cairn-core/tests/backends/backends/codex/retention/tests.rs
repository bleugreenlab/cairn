use cairn_core::internal::backends::codex::retention::*;
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;

async fn session(db: &LocalDb, id: &str, thread: &str, updated: i64, closed: Option<i64>) {
    db.execute(
            "INSERT INTO sessions (id, chat_id, backend, status, created_at, updated_at, closed_at, backend_id)
             VALUES (?1, 'chat-1', 'codex', ?2, ?3, ?3, ?4, ?5)",
            params![
                id,
                if closed.is_some() { "closed" } else { "open" },
                updated,
                closed,
                thread
            ],
        )
        .await
        .unwrap();
}

async fn run(db: &LocalDb, id: &str, session: &str, status: &str, updated: i64) {
    db.execute(
        "INSERT INTO runs (id, chat_id, status, session_id, created_at, updated_at)
             VALUES (?1, 'chat-1', ?2, ?3, ?4, ?4)",
        params![id, status, session, updated],
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_thread_is_as_active_as_its_session_and_runs_and_a_live_run_is_now() {
    let db = cairn_core_base::storage::migrated_test_db("codex-retention-activity").await;
    let now = 1_800_000_000;
    session(&db, "s-closed", "thread-closed", 100, Some(200)).await;
    session(&db, "s-ran", "thread-ran", 100, None).await;
    run(&db, "r-ran", "s-ran", "exited", 500).await;
    session(&db, "s-live", "thread-live", 100, None).await;
    run(&db, "r-live-old", "s-live", "exited", 300).await;
    run(&db, "r-live", "s-live", "live", 400).await;
    db.execute(
        "INSERT INTO sessions (id, chat_id, backend, status, created_at, updated_at)
             VALUES ('s-unbound', 'chat-1', 'codex', 'open', 1, 1)",
        (),
    )
    .await
    .unwrap();

    let mut activity = thread_activity(&db, now).await.unwrap();
    activity.sort();
    assert_eq!(
        activity,
        [
            ("thread-closed".to_string(), 200),
            ("thread-live".to_string(), now),
            ("thread-ran".to_string(), 500),
        ]
    );
}
