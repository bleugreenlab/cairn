use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tempfile::tempdir;
use tokio::time::{sleep, timeout};

use crate::storage::migration::MigrationRunner;
use crate::storage::{DbError, DbResult, RowExt};

use super::super::checkpoint::{FOLD_AT_LOG_BYTES, FOLD_AT_SCHEMA_STATEMENTS};
use super::super::write::MAX_SCHEMA_CHANGE_BUDGET;
use super::super::LocalDb;
use super::{query_i64, test_db, DRAIN_BUDGET, TEST_SCHEMA};

#[tokio::test]
async fn a_database_call_costs_its_caller_three_words() {
    const BUDGET: usize = 3 * std::mem::size_of::<usize>();
    let db = test_db().await.unwrap();
    let sql = String::from("PRAGMA user_version");
    let sizes = [
        ("connect", size_of_val(&db.connect())),
        (
            "read",
            size_of_val(&db.read(|_| Box::pin(async { Ok(()) }))),
        ),
        (
            "write",
            size_of_val(&db.write(|_| Box::pin(async { Ok(()) }))),
        ),
        (
            "exclusive",
            size_of_val(&db.exclusive(|_| Box::pin(async { Ok(()) }))),
        ),
        (
            "query_all",
            size_of_val(&db.query_all("SELECT 1", (), |row| row.i64(0))),
        ),
        (
            "query_opt",
            size_of_val(&db.query_opt("SELECT 1", (), |row| row.i64(0))),
        ),
        (
            "query_one",
            size_of_val(&db.query_one("SELECT 1", (), |row| row.i64(0))),
        ),
        ("query_text", size_of_val(&db.query_text("SELECT 'a'", ()))),
        (
            "query_opt_text",
            size_of_val(&db.query_opt_text("SELECT 'a'", ())),
        ),
        (
            "query_opt_i64",
            size_of_val(&db.query_opt_i64("SELECT 1", ())),
        ),
        ("execute", size_of_val(&db.execute("SELECT 1", ()))),
        (
            "execute_script",
            size_of_val(&db.execute_script("SELECT 1")),
        ),
        ("execute_batch", size_of_val(&db.execute_batch(&sql))),
        ("consume_query", size_of_val(&db.consume_query(&sql))),
    ];
    for (entry, size) in sizes {
        assert!(
            size <= BUDGET,
            "awaiting `{entry}` costs its caller {size} bytes, over {BUDGET}"
        );
    }
}

#[test]
fn racing_exclusive_read_then_write_never_waits_out_the_busy_timeout() {
    let runtime = crate::storage::race_runtime();
    for round in 0..10 {
        let db = runtime.block_on(test_db()).unwrap();
        runtime
            .block_on(db.execute("INSERT INTO counters(id, value) VALUES ('x', 0)", ()))
            .unwrap();
        let (rt, db) = (&runtime, &db);
        let results = crate::storage::race_on_threads([(); 2].map(|()| {
            move || {
                rt.block_on(db.exclusive(|conn| {
                    Box::pin(async move {
                        let mut rows = conn
                            .query("SELECT value FROM counters WHERE id = 'x'", ())
                            .await?;
                        let value: i64 = rows.next().await?.expect("seeded row").get(0)?;
                        drop(rows);
                        conn.execute("UPDATE counters SET value = ?1 WHERE id = 'x'", [value + 1])
                            .await?;
                        Ok(())
                    })
                }))
            }
        }));
        for result in results {
            result.unwrap();
        }
        let value = rt
            .block_on(query_i64(db, "SELECT value FROM counters WHERE id = 'x'"))
            .unwrap();
        assert_eq!(value, 2, "round {round}: an exclusive write was lost");
    }
}

#[tokio::test]
async fn query_helpers_map_rows_and_missing_rows() {
    let db = test_db().await.unwrap();
    db.execute(
        "INSERT INTO counters(id, value) VALUES (?1, ?2), (?3, ?4)",
        ("a", 1_i64, "b", 2_i64),
    )
    .await
    .unwrap();

    let values = db
        .query_all(
            "SELECT value FROM counters WHERE value > ?1 ORDER BY value ASC",
            (0_i64,),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(values, vec![1, 2]);

    let empty = db
        .query_all(
            "SELECT value FROM counters WHERE value > ?1",
            (10_i64,),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert!(empty.is_empty());

    let found = db
        .query_opt("SELECT value FROM counters WHERE id = ?1", ("a",), |row| {
            row.i64(0)
        })
        .await
        .unwrap();
    assert_eq!(found, Some(1));

    let missing = db
        .query_opt(
            "SELECT value FROM counters WHERE id = ?1",
            ("missing",),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(missing, None);

    let found_text = db
        .query_opt_text("SELECT id FROM counters WHERE id = ?1", ("a",))
        .await
        .unwrap();
    assert_eq!(found_text, Some("a".to_string()));

    let missing_text = db
        .query_opt_text("SELECT id FROM counters WHERE id = ?1", ("missing",))
        .await
        .unwrap();
    assert_eq!(missing_text, None);

    let found_integer = db
        .query_opt_i64("SELECT value FROM counters WHERE id = ?1", ("a",))
        .await
        .unwrap();
    assert_eq!(found_integer, Some(1));

    let missing_integer = db
        .query_opt_i64("SELECT value FROM counters WHERE id = ?1", ("missing",))
        .await
        .unwrap();
    assert_eq!(missing_integer, None);

    let required_text = db
        .query_text("SELECT id FROM counters WHERE id = ?1", ("a",))
        .await
        .unwrap();
    assert_eq!(required_text, Some("a".to_string()));

    let one = db
        .query_one("SELECT value FROM counters WHERE id = ?1", ("b",), |row| {
            row.i64(0)
        })
        .await
        .unwrap();
    assert_eq!(one, 2);

    let err = db
        .query_one(
            "SELECT value FROM counters WHERE id = ?1",
            ("missing",),
            |row| row.i64(0),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DbError::Row(message) if message == "query_one returned no rows"));
}

#[tokio::test]
async fn execute_script_runs_multiple_statements_in_write_transaction() {
    let db = test_db().await.unwrap();
    db.execute_script(
        "
            INSERT INTO counters(id, value) VALUES ('a', 1);
            INSERT INTO counters(id, value) VALUES ('b', 2);
            UPDATE counters SET value = value + 10 WHERE id = 'a';
            ",
    )
    .await
    .unwrap();

    assert_eq!(
        query_i64(&db, "SELECT SUM(value) FROM counters")
            .await
            .unwrap(),
        13
    );
}

#[tokio::test]
async fn execute_retries_conflicting_commits() {
    let db = Arc::new(test_db().await.unwrap());
    db.execute(
        "INSERT INTO counters(id, value) VALUES ('shared-exec', 0)",
        (),
    )
    .await
    .unwrap();

    let mut tasks = Vec::new();
    for _ in 0..16 {
        let db = db.clone();
        tasks.push(tokio::spawn(async move {
            db.execute(
                "UPDATE counters SET value = value + 1 WHERE id = 'shared-exec'",
                (),
            )
            .await
        }));
    }

    for task in tasks {
        assert_eq!(task.await.unwrap().unwrap(), 1);
    }
    assert_eq!(
        query_i64(&db, "SELECT value FROM counters WHERE id = 'shared-exec'")
            .await
            .unwrap(),
        16
    );
}

#[tokio::test]
async fn a_genuine_write_write_conflict_is_retryable() {
    let db = test_db().await.unwrap();
    db.execute("INSERT INTO counters(id, value) VALUES ('conflict', 0)", ())
        .await
        .unwrap();
    let first = db.connect().await.unwrap();
    let second = db.connect().await.unwrap();
    first.execute("BEGIN CONCURRENT", ()).await.unwrap();
    second.execute("BEGIN CONCURRENT", ()).await.unwrap();
    first
        .execute("UPDATE counters SET value = 1 WHERE id = 'conflict'", ())
        .await
        .unwrap();
    let lost: DbResult<()> = async {
        second
            .execute("UPDATE counters SET value = 2 WHERE id = 'conflict'", ())
            .await?;
        first.execute("COMMIT", ()).await?;
        second.execute("COMMIT", ()).await?;
        Ok(())
    }
    .await;
    let error = lost.expect_err("two concurrent transactions updated one row");
    assert!(error.is_retryable(), "{error:?}");
    let _ = second.execute("ROLLBACK", ()).await;
}

#[tokio::test]
async fn concurrent_writers_retry_after_a_schema_commit() {
    let db = test_db().await.unwrap();

    for (round, ddl) in [
        "CREATE TABLE runtime_a (id INTEGER PRIMARY KEY)",
        "CREATE TABLE runtime_b (id INTEGER PRIMARY KEY)",
        "CREATE TABLE runtime_c (id INTEGER PRIMARY KEY)",
    ]
    .into_iter()
    .enumerate()
    {
        for writer in 0..4 {
            db.execute(
                "INSERT INTO counters (id, value) VALUES (?1, 0)",
                [format!("writer-{round}-{writer}")],
            )
            .await
            .unwrap();
        }
        let ready = Arc::new(tokio::sync::Barrier::new(5));
        let committed = Arc::new(tokio::sync::Barrier::new(5));
        let writers = (0..4).map(|writer| {
            let mut first = true;
            let id = format!("writer-{round}-{writer}");
            let ready = ready.clone();
            let committed = committed.clone();
            db.write(move |conn| {
                let first = std::mem::take(&mut first);
                let id = id.clone();
                let ready = ready.clone();
                let committed = committed.clone();
                Box::pin(async move {
                    conn.execute("UPDATE counters SET value = value + 1 WHERE id = ?1", [id])
                        .await?;
                    if first {
                        ready.wait().await;
                        committed.wait().await;
                    }
                    Ok(!first)
                })
            })
        });
        let (results, ddl_result) = timeout(Duration::from_secs(5), async {
            tokio::join!(futures_util::future::join_all(writers), async {
                ready.wait().await;
                let result = db
                    .schema_change(
                        NonZeroUsize::MIN,
                        |conn| Box::pin(async move { Ok(conn.execute(ddl, ()).await?) }),
                        Duration::from_secs(2),
                    )
                    .await;
                sleep(Duration::from_millis(20)).await;
                committed.wait().await;
                result
            })
        })
        .await
        .expect("writers and DDL completed");
        ddl_result.unwrap();
        for result in results {
            assert!(result.unwrap(), "the schema commit forced a retry");
        }
    }
    assert_eq!(
        query_i64(&db, "SELECT count(*) FROM counters WHERE value = 1")
            .await
            .unwrap(),
        12
    );
}

#[tokio::test]
async fn schema_change_queues_on_its_handle_without_blocking_another_file() {
    let temp = tempdir().unwrap();
    let a = LocalDb::open(temp.path().join("a.db")).await.unwrap();
    let b = LocalDb::open(temp.path().join("b.db")).await.unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());

    let held = a.schema_change(
        NonZeroUsize::MIN,
        |conn| {
            let entered = entered.clone();
            let release = release.clone();
            Box::pin(async move {
                conn.execute("CREATE TABLE first (id INTEGER)", ()).await?;
                entered.notify_one();
                release.notified().await;
                Ok(())
            })
        },
        MAX_SCHEMA_CHANGE_BUDGET,
    );
    let check = async {
        entered.notified().await;
        let same_handle = a.schema_change(
            NonZeroUsize::MIN,
            |conn| {
                Box::pin(async move {
                    assert!(conn.prepare("SELECT id FROM first").await.is_ok());
                    conn.execute("CREATE TABLE second (id INTEGER)", ()).await?;
                    Ok(())
                })
            },
            MAX_SCHEMA_CHANGE_BUDGET,
        );
        tokio::pin!(same_handle);
        assert!(futures_util::poll!(&mut same_handle).is_pending());
        assert!(a.schema_change_lock.try_lock().is_err());

        b.schema_change(
            NonZeroUsize::MIN,
            |conn| {
                Box::pin(async move {
                    conn.execute("CREATE TABLE independent (id INTEGER)", ())
                        .await?;
                    Ok(())
                })
            },
            MAX_SCHEMA_CHANGE_BUDGET,
        )
        .await
        .unwrap();

        assert!(futures_util::poll!(&mut same_handle).is_pending());
        release.notify_one();
        same_handle.await.unwrap();
    };
    let (held, ()) = tokio::time::timeout(MAX_SCHEMA_CHANGE_BUDGET, async {
        tokio::join!(held, check)
    })
    .await
    .expect("schema changes should settle within the budget");
    held.unwrap();
}

#[tokio::test]
async fn schema_change_rolls_back_on_timeout_and_requests_a_fold_only_after_commit() {
    let temp = tempdir().unwrap();
    let db = LocalDb::open(temp.path().join("schema.db")).await.unwrap();
    let started = Arc::new(AtomicBool::new(false));
    let error = db
        .schema_change(
            NonZeroUsize::MIN,
            |conn| {
                let started = started.clone();
                Box::pin(async move {
                    conn.execute("CREATE TABLE rolled_back (id INTEGER)", ())
                        .await?;
                    started.store(true, Ordering::Relaxed);
                    std::future::pending::<DbResult<()>>().await
                })
            },
            Duration::from_millis(250),
        )
        .await
        .unwrap_err();
    assert!(started.load(Ordering::Relaxed));
    assert!(matches!(error, DbError::SchemaChangeBudgetExceeded));
    assert_eq!(
        query_i64(
            &db,
            "SELECT count(*) FROM sqlite_schema WHERE name = 'rolled_back'"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(db.unfolded_schema_statements.load(Ordering::Relaxed), 0);

    db.schema_change(
        NonZeroUsize::new(FOLD_AT_SCHEMA_STATEMENTS).unwrap(),
        |conn| {
            Box::pin(async move {
                for i in 0..FOLD_AT_SCHEMA_STATEMENTS {
                    conn.execute(&format!("CREATE TABLE runtime_{i} (id INTEGER)"), ())
                        .await?;
                }
                Ok(())
            })
        },
        MAX_SCHEMA_CHANGE_BUDGET,
    )
    .await
    .unwrap();
    assert!(db.schema_fold_requested());
    assert!(db.logical_log_bytes() < FOLD_AT_LOG_BYTES);
    let report = db
        .checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
        .await
        .unwrap();
    assert!(report.succeeded(), "{report}");
    assert!(!db.schema_fold_requested());
    assert_eq!(
        query_i64(
            &db,
            "SELECT count(*) FROM sqlite_schema WHERE name GLOB 'runtime_*'"
        )
        .await
        .unwrap(),
        FOLD_AT_SCHEMA_STATEMENTS as i64
    );
}

#[tokio::test]
async fn an_identity_update_conflicts_with_a_concurrent_update() {
    let db = test_db().await.unwrap();
    db.execute("INSERT INTO counters(id, value) VALUES ('identity', 0)", ())
        .await
        .unwrap();
    const IDENTITY: &str = "UPDATE counters SET value = value WHERE id = 'identity'";
    const REAL: &str = "UPDATE counters SET value = 1 WHERE id = 'identity'";
    for (first_sql, second_sql) in [(IDENTITY, REAL), (REAL, IDENTITY)] {
        let first = db.connect().await.unwrap();
        let second = db.connect().await.unwrap();
        first.execute("BEGIN CONCURRENT", ()).await.unwrap();
        second.execute("BEGIN CONCURRENT", ()).await.unwrap();
        assert_eq!(first.execute(first_sql, ()).await.unwrap(), 1);
        let lost: DbResult<()> = async {
            second.execute(second_sql, ()).await?;
            first.execute("COMMIT", ()).await?;
            second.execute("COMMIT", ()).await?;
            Ok(())
        }
        .await;
        let error = lost.expect_err(&format!(
            "`{first_sql}` and `{second_sql}` both committed on one row"
        ));
        assert!(error.is_retryable(), "{error:?}");
        let _ = second.execute("ROLLBACK", ()).await;
        let _ = first.execute("ROLLBACK", ()).await;
    }
}

#[tokio::test]
async fn long_reader_does_not_block_unrelated_writer() {
    let db = test_db().await.unwrap();
    let reader = db.connect().await.unwrap();
    reader.execute("BEGIN CONCURRENT", ()).await.unwrap();
    let mut rows = reader
        .query("SELECT COUNT(*) FROM counters", ())
        .await
        .unwrap();
    assert!(rows.next().await.unwrap().is_some());
    drop(rows);

    db.execute(
        "INSERT INTO unrelated_writes(id, value) VALUES ('writer-1', 'ok')",
        (),
    )
    .await
    .unwrap();

    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM unrelated_writes")
            .await
            .unwrap(),
        1
    );
    reader.execute("ROLLBACK", ()).await.unwrap();
}

#[tokio::test]
async fn two_local_db_instances_share_one_file_without_lost_updates() {
    let temp = tempdir().unwrap();
    let path = temp.path().join("shared-handles.turso.db");

    let db_a = LocalDb::open(&path).await.unwrap();
    MigrationRunner::new(TEST_SCHEMA.to_vec())
        .run(&db_a)
        .await
        .unwrap();
    db_a.execute("INSERT INTO counters(id, value) VALUES ('shared', 0)", ())
        .await
        .unwrap();

    let db_b = LocalDb::open(&path).await.unwrap();

    let db_a = Arc::new(db_a);
    let db_b = Arc::new(db_b);
    let per_handle = 25;
    let mut tasks = Vec::new();
    for handle in [db_a.clone(), db_b.clone()] {
        for _ in 0..per_handle {
            let handle = handle.clone();
            tasks.push(tokio::spawn(async move {
                handle
                    .write(|conn| {
                        Box::pin(async move {
                            let mut rows = conn
                                .query("SELECT value FROM counters WHERE id = 'shared'", ())
                                .await?;
                            let row = rows
                                .next()
                                .await?
                                .ok_or_else(|| DbError::Row("missing counter row".to_string()))?;
                            let value = row.i64(0)?;
                            conn.execute(
                                "UPDATE counters SET value = ?1 WHERE id = 'shared'",
                                (value + 1,),
                            )
                            .await?;
                            Ok(())
                        })
                    })
                    .await
            }));
        }
    }
    for task in tasks {
        task.await.unwrap().unwrap();
    }

    let total = query_i64(&db_b, "SELECT value FROM counters WHERE id = 'shared'")
        .await
        .unwrap();
    assert_eq!(
        total,
        (per_handle * 2) as i64,
        "updates lost across handles"
    );
}
