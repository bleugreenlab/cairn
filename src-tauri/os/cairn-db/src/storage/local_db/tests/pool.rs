use std::panic::Location;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tempfile::tempdir;

use crate::storage::{DbError, RowExt};

use super::super::checkpoint::report::DrainBudget;
use super::super::checkpoint::{AttemptBounds, CheckpointAttempt, CHECKPOINT_PAGE_CACHE_KIB};
use super::super::connection::TrackedConnection;
use super::super::holder::{Holder, HolderKind};
use super::super::pool::{MAX_IDLE_CONNECTIONS, PAGE_CACHE_KIB};
use super::super::LocalDb;
use super::{query_i64, test_db, ATTEMPTS_FOR_TESTS, DRAIN_BUDGET};

#[tokio::test]
async fn single_select_helpers_avoid_transaction_round_trip() {
    let db = test_db().await.unwrap();
    let before = db.read_transaction_count.load(Ordering::Relaxed);
    let value = db
        .query_one("SELECT 1", (), |row| row.i64(0))
        .await
        .unwrap();
    assert_eq!(value, 1);
    assert_eq!(
        db.read_transaction_count.load(Ordering::Relaxed),
        before,
        "single-statement helpers must not open an explicit read transaction"
    );

    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn.query("SELECT 1", ()).await?;
            rows.next().await?.unwrap().i64(0)
        })
    })
    .await
    .unwrap();
    assert_eq!(
        db.read_transaction_count.load(Ordering::Relaxed),
        before + 1,
        "multi-statement read API must retain explicit snapshot transactions"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn a_rolled_back_transaction_returns_a_clean_connection_to_the_pool() {
    let db = test_db().await.unwrap();
    let before = db.connections_created.load(Ordering::Relaxed);
    let hints = crate::admission_hint::sent_on_this_thread();

    let error = db
        .write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO counters(id, value) VALUES ('rolled-back', 1)",
                    (),
                )
                .await?;
                conn.on_commit(crate::admission_hint::evidence_changed);
                assert_eq!(crate::admission_hint::sent_on_this_thread(), hints);
                Err::<(), DbError>(DbError::internal("force rollback"))
            })
        })
        .await
        .unwrap_err();
    assert!(matches!(error, DbError::Internal(_)));
    assert_eq!(crate::admission_hint::sent_on_this_thread(), hints);

    db.execute("INSERT INTO counters(id, value) VALUES ('after', 1)", ())
        .await
        .unwrap();
    assert_eq!(
        db.connections_created.load(Ordering::Relaxed),
        before,
        "a cleanly rolled-back connection must be reused, not retired"
    );

    assert_eq!(crate::admission_hint::sent_on_this_thread(), hints);

    let mut attempts = 0;
    db.write(|conn| {
        attempts += 1;
        let attempt = attempts;
        Box::pin(async move {
            conn.on_commit(crate::admission_hint::evidence_changed);
            assert_eq!(crate::admission_hint::sent_on_this_thread(), hints);
            if attempt == 1 {
                return Err(DbError::Turso(turso::Error::Busy("retry".into())));
            }
            conn.execute("UPDATE counters SET value = 1 WHERE id = 'after'", ())
                .await?;
            Ok(())
        })
    })
    .await
    .unwrap();
    assert_eq!(attempts, 2);
    assert_eq!(crate::admission_hint::sent_on_this_thread(), hints + 1);

    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM counters WHERE id = 'rolled-back'"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM counters WHERE id = 'after'")
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn only_the_checkpoint_connection_carries_the_large_page_cache() {
    let db = test_db().await.unwrap();

    assert_eq!(
        query_i64(&db, "PRAGMA cache_size").await.unwrap(),
        -PAGE_CACHE_KIB,
        "a pooled connection must raise the cache ceiling above the engine default"
    );

    let direct = db.connect().await.unwrap();
    let mut rows = direct.query("PRAGMA cache_size", ()).await.unwrap();
    let value = rows.next().await.unwrap().unwrap().i64(0).unwrap();
    assert_eq!(
        value, -PAGE_CACHE_KIB,
        "a connection opened outside the pool must be configured too"
    );
    drop(rows);
    drop(direct);

    let seen = Arc::new(Mutex::new(None));
    let attempt: CheckpointAttempt = {
        let seen = seen.clone();
        Arc::new(move |conn| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            let value = runtime.block_on(async {
                let mut rows = conn.query("PRAGMA cache_size", ()).await?;
                rows.next().await?.unwrap().i64(0)
            })?;
            *seen.lock().unwrap() = Some(value);
            Ok(())
        })
    };
    db.checkpoint_bounded(
        1,
        Duration::ZERO,
        DRAIN_BUDGET,
        AttemptBounds::PRODUCTION,
        attempt,
    )
    .await
    .unwrap();
    assert_eq!(*seen.lock().unwrap(), Some(-CHECKPOINT_PAGE_CACHE_KIB));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_past_the_idle_cap_succeeds_and_leaves_only_the_cap_idle() {
    const READERS: usize = MAX_IDLE_CONNECTIONS + 8;
    const WRITERS: usize = 8;
    let db = Arc::new(test_db().await.unwrap());
    let all_open = Arc::new(tokio::sync::Barrier::new(READERS));

    let mut tasks = Vec::new();
    for _ in 0..READERS {
        let (db, all_open) = (db.clone(), all_open.clone());
        tasks.push(tokio::spawn(async move {
            db.read(move |conn| {
                let all_open = all_open.clone();
                Box::pin(async move {
                    all_open.wait().await;
                    let mut rows = conn.query("SELECT 1", ()).await?;
                    assert_eq!(rows.next().await?.unwrap().i64(0)?, 1);
                    Ok(())
                })
            })
            .await
        }));
    }
    for writer in 0..WRITERS {
        let db = db.clone();
        tasks.push(tokio::spawn(async move {
            db.execute(
                "INSERT INTO counters(id, value) VALUES (?1, 1)",
                (format!("burst-{writer}"),),
            )
            .await
            .map(|_| ())
        }));
    }
    for task in tasks {
        tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("a caller in the burst never finished")
            .unwrap()
            .unwrap();
    }

    assert_eq!(db.lock_idle().connections.len(), MAX_IDLE_CONNECTIONS);
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM counters WHERE id LIKE 'burst-%'")
            .await
            .unwrap(),
        WRITERS as i64
    );
}

#[tokio::test]
async fn a_successful_fold_retires_the_idle_pool_and_a_failed_one_keeps_it() {
    let db = test_db().await.unwrap();
    db.execute("INSERT INTO counters(id, value) VALUES ('before', 1)", ())
        .await
        .unwrap();
    let idle = db.lock_idle().connections.len();
    assert!(idle > 0);

    let failed = db
        .checkpoint_bounded(
            1,
            Duration::ZERO,
            DRAIN_BUDGET,
            AttemptBounds::PRODUCTION,
            Arc::new(|_conn| Err(DbError::internal("refused"))),
        )
        .await
        .unwrap();
    assert!(!failed.succeeded(), "{failed}");
    assert_eq!(failed.idle_retired, 0);
    assert_eq!(db.lock_idle().connections.len(), idle);

    let folded = db
        .checkpoint(ATTEMPTS_FOR_TESTS, Duration::ZERO, DRAIN_BUDGET)
        .await
        .unwrap();
    assert!(folded.succeeded(), "{folded}");
    assert_eq!(folded.idle_retired, idle);
    assert_eq!(db.lock_idle().connections.len(), 0);

    db.execute("INSERT INTO counters(id, value) VALUES ('after', 1)", ())
        .await
        .unwrap();
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM counters WHERE id IN ('before', 'after')"
        )
        .await
        .unwrap(),
        2
    );
}

async fn pooled_checkout(db: &LocalDb) -> TrackedConnection {
    let caller = Location::caller();
    db.checkout(caller, HolderKind::PooledRead, &Holder::new(caller, None))
        .await
        .unwrap()
}

#[tokio::test]
async fn a_connection_between_its_slot_and_the_pool_is_not_repooled_after_a_fold() {
    let db = test_db().await.unwrap();
    let returning = pooled_checkout(&db).await;
    let folds_at_checkout = returning.folds_at_checkout;
    let returning = returning.into_connection();
    assert_eq!(db.live_connections(), 0);

    let folded = db
        .checkpoint(ATTEMPTS_FOR_TESTS, Duration::ZERO, DRAIN_BUDGET)
        .await
        .unwrap();
    assert!(folded.succeeded() && folded.drain.drained, "{folded}");

    db.repool(returning, folds_at_checkout);
    assert_eq!(db.lock_idle().connections.len(), 0);

    let fresh = pooled_checkout(&db).await;
    db.release(fresh);
    assert_eq!(db.lock_idle().connections.len(), 1);
}

#[tokio::test]
async fn a_pooled_connection_that_outlasts_the_drain_is_not_repooled() {
    let db = test_db().await.unwrap();
    let held = pooled_checkout(&db).await;

    let folded = db
        .checkpoint(
            ATTEMPTS_FOR_TESTS,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(50)),
        )
        .await
        .unwrap();
    assert!(folded.succeeded() && !folded.drain.drained, "{folded}");

    db.release(held);
    assert_eq!(db.lock_idle().connections.len(), 0);
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test]
async fn a_connection_held_across_a_fold_reads_what_the_fold_wrote() {
    async fn value(conn: &TrackedConnection) -> i64 {
        let mut rows = conn
            .query("SELECT value FROM counters WHERE id = 'held'", ())
            .await
            .unwrap();
        let value = rows.next().await.unwrap().unwrap().i64(0).unwrap();
        assert!(rows.next().await.unwrap().is_none());
        value
    }

    let db = test_db().await.unwrap();
    db.execute("INSERT INTO counters(id, value) VALUES ('held', 1)", ())
        .await
        .unwrap();
    db.checkpoint(ATTEMPTS_FOR_TESTS, Duration::ZERO, DRAIN_BUDGET)
        .await
        .unwrap();
    let held = db.connect().await.unwrap();
    assert_eq!(value(&held).await, 1);

    db.execute("UPDATE counters SET value = 2 WHERE id = 'held'", ())
        .await
        .unwrap();
    let report = db
        .checkpoint(
            ATTEMPTS_FOR_TESTS,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(50)),
        )
        .await
        .unwrap();
    assert!(report.succeeded(), "{report}");
    assert_eq!(value(&held).await, 2);
}

#[tokio::test]
async fn only_test_and_scratch_databases_skip_fsync() {
    let dir = tempdir().unwrap();
    let production = LocalDb::open(dir.path().join("production.db"))
        .await
        .unwrap();
    assert_eq!(
        query_i64(&production, "PRAGMA synchronous").await.unwrap(),
        2
    );
    let direct = production.connect().await.unwrap();
    let mut rows = direct.query("PRAGMA synchronous", ()).await.unwrap();
    assert_eq!(rows.next().await.unwrap().unwrap().i64(0).unwrap(), 2);

    let test = LocalDb::open_migrated_for_test(dir.path().join("test.db"))
        .await
        .unwrap();
    assert_eq!(query_i64(&test, "PRAGMA synchronous").await.unwrap(), 0);
    let direct = test.connect().await.unwrap();
    let mut rows = direct.query("PRAGMA synchronous", ()).await.unwrap();
    assert_eq!(rows.next().await.unwrap().unwrap().i64(0).unwrap(), 0);

    let scratch = LocalDb::open_scratch(dir.path().join("scratch.db"))
        .await
        .unwrap();
    assert_eq!(query_i64(&scratch, "PRAGMA synchronous").await.unwrap(), 0);
    let direct = scratch.connect().await.unwrap();
    let mut rows = direct.query("PRAGMA synchronous", ()).await.unwrap();
    assert_eq!(rows.next().await.unwrap().unwrap().i64(0).unwrap(), 0);
}

#[tokio::test]
async fn a_completed_read_survives_a_failing_teardown_and_retires_its_connection() {
    let db = test_db().await.unwrap();
    db.execute("INSERT INTO counters(id, value) VALUES ('read', 5)", ())
        .await
        .unwrap();
    let before = db.connections_created.load(Ordering::Relaxed);

    let value = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query("SELECT value FROM counters WHERE id = 'read'", ())
                    .await?;
                let value = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::Row("missing value row".to_string()))?
                    .i64(0)?;
                drop(rows);
                conn.execute("ROLLBACK", ()).await?;
                Ok(value)
            })
        })
        .await
        .expect("a completed read must return its value even when teardown fails");
    assert_eq!(value, 5);

    db.execute("INSERT INTO counters(id, value) VALUES ('after', 1)", ())
        .await
        .unwrap();
    assert!(
        db.connections_created.load(Ordering::Relaxed) > before,
        "a connection whose teardown failed must be retired, not reused"
    );
}

#[tokio::test]
async fn foreign_key_enforcement_survives_connection_recycling() {
    let db = test_db().await.unwrap();
    db.execute("INSERT INTO counters(id, value) VALUES ('parent', 1)", ())
        .await
        .unwrap();

    for i in 0..10 {
        db.execute(
            "INSERT INTO counter_notes(id, counter_id) VALUES (?1, 'parent')",
            (format!("note-{i}"),),
        )
        .await
        .unwrap();
    }

    let error = db
        .execute(
            "INSERT INTO counter_notes(id, counter_id) VALUES ('orphan', 'missing')",
            (),
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().to_lowercase().contains("foreign key"),
        "expected a foreign-key violation on a recycled connection, got: {error}"
    );
    assert_eq!(query_i64(&db, "PRAGMA foreign_keys").await.unwrap(), 1);
}

#[tokio::test]
async fn pooled_write_helpers_refuse_to_set_foreign_keys() {
    let db = test_db().await.unwrap();
    for sql in [
        "PRAGMA foreign_keys = OFF",
        "pragma\n  FOREIGN_KEYS=0;",
        "PRAGMA main.foreign_keys = OFF",
        "PRAGMA foreign_keys(off)",
        "INSERT INTO counters(id, value) VALUES ('refused', 1); PRAGMA foreign_keys = ON;",
    ] {
        let refusals = [
            db.execute(sql, ()).await.map(drop).unwrap_err(),
            db.execute_script(sql).await.unwrap_err(),
            db.execute_batch(sql).await.unwrap_err(),
        ];
        for error in refusals {
            assert!(
                error.to_string().contains("LocalDb::connect()"),
                "{sql:?}: {error}"
            );
        }
    }
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM counters")
            .await
            .unwrap(),
        0,
        "a refused script runs none of its statements"
    );

    db.execute(
        "INSERT INTO counters(id, value) VALUES ('foreign_keys = OFF', 1)",
        (),
    )
    .await
    .unwrap();
    db.execute_batch("PRAGMA foreign_keys;").await.unwrap();
    assert_eq!(query_i64(&db, "PRAGMA foreign_keys").await.unwrap(), 1);
}
