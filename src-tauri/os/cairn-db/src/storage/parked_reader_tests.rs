use std::time::Duration;

use tempfile::tempdir;

use super::{run_db_blocking, LocalDb, RetryConfig, RowExt};

#[tokio::test]
async fn a_parked_reader_does_not_lock_out_an_exclusive_write() {
    const ROWS_THAT_YIELD_MID_COMMIT: i64 = 3000;
    let dir = tempdir().unwrap();
    let db = LocalDb::open_with_retry(
        dir.path().join("parked-reader.db"),
        RetryConfig {
            max_attempts: 1,
            busy_timeout: Duration::from_millis(200),
            ..RetryConfig::default()
        },
    )
    .await
    .unwrap();
    db.execute_batch(
        "CREATE TABLE seen(id INTEGER PRIMARY KEY);
         CREATE TABLE other(id INTEGER PRIMARY KEY);",
    )
    .await
    .unwrap();
    let exclusive_with_this_thread_blocked = |id: i64| {
        run_db_blocking(|| async {
            db.exclusive(move |conn| {
                Box::pin(
                    async move { Ok(conn.execute("INSERT INTO other VALUES (?1)", (id,)).await?) },
                )
            })
            .await
            .map_err(|error| error.to_string())
        })
    };

    let writer = db.connect().await.unwrap();
    writer.execute("BEGIN CONCURRENT", ()).await.unwrap();
    let rows = (0..ROWS_THAT_YIELD_MID_COMMIT)
        .map(|id| format!("({id})"))
        .collect::<Vec<_>>()
        .join(",");
    writer
        .execute(&format!("INSERT INTO seen VALUES {rows}"), ())
        .await
        .unwrap();
    let mut commit = Box::pin(writer.execute("COMMIT", ()));
    assert!(futures_util::poll!(commit.as_mut()).is_pending());

    let mut reader = Box::pin(db.query_all("SELECT id FROM seen", (), |row| row.i64(0)));
    for _ in 0..50 {
        assert!(futures_util::poll!(reader.as_mut()).is_pending());
    }

    let refused = exclusive_with_this_thread_blocked(1).unwrap_err();
    assert!(refused.contains("database is locked"), "{refused}");

    commit.await.unwrap();
    assert_eq!(exclusive_with_this_thread_blocked(2), Ok(1));
    assert_eq!(
        reader.await.unwrap().len() as i64,
        ROWS_THAT_YIELD_MID_COMMIT
    );
}
