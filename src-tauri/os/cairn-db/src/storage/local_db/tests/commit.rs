use std::sync::Arc;

use crate::storage::{DbError, RowExt};

use super::super::commit::may_commit;
use super::test_db;

#[test]
fn may_commit_classifies_committing_and_read_only_statements() {
    for sql in [
        "COMMIT",
        "END TRANSACTION;",
        "INSERT INTO fact_log (body) VALUES (?1) RETURNING id",
        "INSERT OR IGNORE INTO queue_placements (id) VALUES (?1)",
        "  -- comment\n  /* block */ INSERT INTO t VALUES (1)",
        "REPLACE INTO t VALUES (1)",
        "UPDATE t SET x = 1",
        "DELETE FROM t WHERE id = 1 RETURNING id",
        "WITH cte AS (SELECT 1) INSERT INTO t SELECT * FROM cte",
        "SELECT nextval('my_seq')",
        "SELECT SETVAL('__turso_internal_autoincrement_t', 10)",
        "CREATE TABLE t (id INTEGER PRIMARY KEY AUTOINCREMENT)",
        "PRAGMA wal_checkpoint(TRUNCATE)",
    ] {
        assert!(may_commit(sql), "expected may_commit=true for `{sql}`");
    }

    for sql in [
        "",
        "   -- only a comment",
        "SELECT id, name FROM issues WHERE id = ?1",
        "  /* hint */ SELECT COUNT(*) FROM fact_log",
        "VALUES (1, 2)",
        "BEGIN",
        "BEGIN CONCURRENT",
        "ROLLBACK",
        "SAVEPOINT sp1",
        "RELEASE sp1",
        "EXPLAIN QUERY PLAN INSERT INTO t VALUES (1)",
    ] {
        assert!(!may_commit(sql), "expected may_commit=false for `{sql}`");
    }
}

#[tokio::test]
async fn tracked_rows_watches_returning_writes_and_skips_plain_selects() {
    let db = test_db().await.unwrap();
    db.execute(
        "CREATE TABLE watched_auto (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL)",
        (),
    )
    .await
    .unwrap();

    let (select_watched, insert_watched, inserted_id) = db
        .write(|conn| {
            Box::pin(async move {
                let mut select_rows = conn.query("SELECT id FROM watched_auto", ()).await?;
                let select_watched = select_rows.watch.is_some();
                assert!(select_rows.next().await?.is_none());
                drop(select_rows);

                let mut insert_rows = conn
                    .query(
                        "INSERT INTO watched_auto (body) VALUES (?1) RETURNING id",
                        ["hello"],
                    )
                    .await?;
                let insert_watched = insert_rows.watch.is_some();
                let row = insert_rows.next().await?.expect("RETURNING id row");
                let id = row.i64(0)?;
                Ok((select_watched, insert_watched, id))
            })
        })
        .await
        .unwrap();

    assert!(!select_watched);
    assert!(insert_watched);
    assert_eq!(inserted_id, 1);
}

#[test]
fn concurrent_autoincrement_inserts_across_tables_complete_under_commit_watch() {
    let runtime = crate::storage::race_runtime();
    let db = Arc::new(runtime.block_on(test_db()).unwrap());
    runtime
        .block_on(db.execute_batch(
            "CREATE TABLE auto_a (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);
                 CREATE TABLE auto_b (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);
                 CREATE TABLE auto_c (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT NOT NULL);",
        ))
        .unwrap();

    let workers: Vec<_> = (0..6)
        .map(|worker| {
            let db = Arc::clone(&db);
            let handle = runtime.handle().clone();
            std::thread::spawn(move || {
                handle.block_on(async move {
                    for iter in 0..25 {
                        match worker % 3 {
                            0 => {
                                db.write(move |conn| {
                                    Box::pin(async move {
                                        conn.execute(
                                            "INSERT OR IGNORE INTO auto_a (body) VALUES (?1)",
                                            [format!("a-{worker}-{iter}")],
                                        )
                                        .await?;
                                        Ok(())
                                    })
                                })
                                .await
                                .unwrap();
                            }
                            1 => {
                                let id = db
                                    .write(move |conn| {
                                        Box::pin(async move {
                                            let mut rows = conn
                                                .query(
                                                    "INSERT INTO auto_b (body) VALUES (?1) RETURNING id",
                                                    [format!("b-{worker}-{iter}")],
                                                )
                                                .await?;
                                            let row = rows
                                                .next()
                                                .await?
                                                .expect("RETURNING id row");
                                            row.i64(0)
                                        })
                                    })
                                    .await
                                    .unwrap();
                                assert!(id > 0);
                            }
                            _ => {
                                db.execute(
                                    "INSERT INTO auto_c (body) VALUES (?1)",
                                    [format!("c-{worker}-{iter}")],
                                )
                                .await
                                .unwrap();
                            }
                        }
                    }
                });
            })
        })
        .collect();

    for worker in workers {
        worker.join().unwrap();
    }

    let counts: (i64, i64, i64) = runtime
        .block_on(async {
            let a = db
                .query_opt_i64("SELECT COUNT(*) FROM auto_a", ())
                .await?
                .unwrap();
            let b = db
                .query_opt_i64("SELECT COUNT(*) FROM auto_b", ())
                .await?
                .unwrap();
            let c = db
                .query_opt_i64("SELECT COUNT(*) FROM auto_c", ())
                .await?
                .unwrap();
            Ok::<_, DbError>((a, b, c))
        })
        .unwrap();
    assert_eq!(counts, (50, 50, 50));
}
