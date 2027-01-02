#[cfg(target_os = "macos")]
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, Semaphore};
use tokio::time::{sleep, timeout};

use crate::storage::{DbError, RowExt};

use super::super::checkpoint::report::DrainBudget;
use super::super::checkpoint::{AttemptBounds, CheckpointAttempt, FOLD_AT_LOG_BYTES};
use super::super::holder::{HolderKind, MaintenanceRead};
use super::super::open::CHECKPOINT_THRESHOLD_DISABLED;
use super::super::LocalDb;
use super::{ad_hoc, query_i64, query_text, test_db, ATTEMPTS_FOR_TESTS, DRAIN_BUDGET};

#[tokio::test]
async fn disabling_auto_checkpoint_applies_to_every_connection() {
    let db = test_db().await.unwrap();

    let fresh = db.connect().await.unwrap();
    let mut rows = fresh
        .query("PRAGMA mvcc_checkpoint_threshold", ())
        .await
        .unwrap();
    let threshold = rows.next().await.unwrap().unwrap().i64(0).unwrap();

    assert_eq!(
        threshold, CHECKPOINT_THRESHOLD_DISABLED,
        "a connection opened after configure() must still see auto-checkpoint disabled; \
         if this reads back the engine default, the threshold has become per-connection \
         and every non-configuring connection is re-arming the commit-path checkpoint"
    );
}

const ENGINE_DEFAULT_CHECKPOINT_THRESHOLD: u64 = 4_120_000;

#[tokio::test]
async fn commits_past_the_engine_threshold_no_longer_checkpoint() {
    let db = test_db().await.unwrap();
    let payload = "x".repeat(64 * 1024);

    let mut written = 0;
    while db.logical_log_bytes() <= ENGINE_DEFAULT_CHECKPOINT_THRESHOLD {
        db.execute(
            "INSERT INTO unrelated_writes(id, value) VALUES (?1, ?2)",
            (format!("grow-{written}"), payload.clone()),
        )
        .await
        .unwrap();
        written += 1;
        assert!(
            written < 4_096,
            "wrote {written} rows without the logical log passing {ENGINE_DEFAULT_CHECKPOINT_THRESHOLD} bytes"
        );
    }

    let report = db
        .checkpoint(4, Duration::ZERO, DRAIN_BUDGET)
        .await
        .unwrap();
    assert!(report.succeeded(), "{report}");
    assert!(
        db.logical_log_bytes() < ENGINE_DEFAULT_CHECKPOINT_THRESHOLD,
        "an owned checkpoint must still fold a log the engine no longer touches"
    );
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM unrelated_writes")
            .await
            .unwrap(),
        i64::from(written)
    );
}

#[tokio::test]
async fn checkpoint_folds_the_log_and_reports_what_it_cost() {
    let db = test_db().await.unwrap();
    for i in 0..200 {
        db.execute(
            "INSERT INTO counters(id, value) VALUES (?1, ?2)",
            (format!("fold-{i}"), i64::from(i)),
        )
        .await
        .unwrap();
    }
    let before = db.logical_log_bytes();
    assert!(before > 0, "writes should have grown the logical log");

    let report = db
        .checkpoint(4, Duration::ZERO, DRAIN_BUDGET)
        .await
        .unwrap();

    assert!(
        report.succeeded(),
        "uncontended checkpoint failed: {report}"
    );
    assert_eq!(report.log_bytes_before, before);
    assert!(
        report.log_bytes_after < before,
        "checkpoint reported success without folding the log: {report}"
    );
    assert_eq!(
        db.logical_log_bytes(),
        report.log_bytes_after,
        "the report's after-size must be the size on disk"
    );

    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM counters WHERE id LIKE 'fold-%'")
            .await
            .unwrap(),
        200
    );
    assert_eq!(
        query_text(&db, "PRAGMA integrity_check").await.unwrap(),
        "ok"
    );
}

#[test]
fn a_drain_budget_grows_with_what_is_open_and_stays_inside_its_bounds() {
    let drain = DrainBudget {
        floor: Duration::from_millis(500),
        per_open: Duration::from_millis(50),
        ceiling: Duration::from_millis(2_500),
    };
    assert_eq!(drain.for_open(40), Duration::from_millis(2_500));
    assert_eq!(drain.for_open(usize::MAX), Duration::from_millis(2_500));

    let inverted = DrainBudget {
        floor: Duration::from_millis(500),
        per_open: Duration::from_millis(50),
        ceiling: Duration::from_millis(100),
    };
    assert_eq!(inverted.for_open(10), Duration::from_millis(500));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drain_that_scales_with_still_open_outlasts_ten_short_holders() {
    async fn hold_ten_for(db: &LocalDb, hold: Duration) -> tokio::task::JoinHandle<()> {
        let mut holders = Vec::new();
        for _ in 0..10 {
            let conn = db.connect().await.unwrap();
            conn.execute(db.concurrent_begin(), ()).await.unwrap();
            holders.push(conn);
        }
        tokio::spawn(async move {
            sleep(hold).await;
            for conn in holders.drain(..) {
                conn.execute("ROLLBACK", ()).await.unwrap();
            }
        })
    }

    let db = test_db().await.unwrap();
    db.execute("INSERT INTO counters(id, value) VALUES ('a', 1)", ())
        .await
        .unwrap();

    let releasing = hold_ten_for(&db, Duration::from_millis(800)).await;
    let fixed = db
        .checkpoint(
            1,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(500)),
        )
        .await
        .unwrap();
    releasing.await.unwrap();
    assert!(!fixed.drain.drained, "{fixed}");
    assert_eq!(fixed.drain.open_at_close, 10, "{fixed}");
    assert_eq!(fixed.drain.budget, Duration::from_millis(500), "{fixed}");
    assert_eq!(db.live_connections(), 0);

    let releasing = hold_ten_for(&db, Duration::from_millis(800)).await;
    let scaled = db
        .checkpoint(
            1,
            Duration::ZERO,
            DrainBudget {
                floor: Duration::from_millis(500),
                per_open: Duration::from_millis(100),
                ceiling: Duration::from_secs(3),
            },
        )
        .await
        .unwrap();
    releasing.await.unwrap();
    assert!(scaled.drain.drained, "{scaled}");
    assert_eq!(scaled.drain.open_at_close, 10, "{scaled}");
    assert_eq!(
        scaled.drain.budget,
        Duration::from_millis(1_500),
        "{scaled}"
    );
    assert!(scaled.succeeded(), "{scaled}");
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_checkpoint_wins_by_waiting_out_the_transactions_already_open() {
    let db = Arc::new(test_db().await.unwrap());
    for i in 0..200 {
        db.execute(
            "INSERT INTO counters(id, value) VALUES (?1, ?2)",
            (format!("gated-{i}"), i64::from(i)),
        )
        .await
        .unwrap();
    }

    let mut holders = Vec::new();
    for _ in 0..3 {
        let conn = db.connect().await.unwrap();
        conn.execute(db.concurrent_begin(), ()).await.unwrap();
        holders.push(conn);
    }
    assert_eq!(db.live_connections(), 3);

    let finishing = tokio::spawn(async move {
        sleep(Duration::from_millis(100)).await;
        for conn in holders.drain(..) {
            conn.execute("ROLLBACK", ()).await.unwrap();
        }
    });

    let arriving = {
        let db = db.clone();
        tokio::spawn(async move {
            sleep(Duration::from_millis(50)).await;
            db.query_one("SELECT COUNT(*) FROM counters", (), |row| row.i64(0))
                .await
                .unwrap()
        })
    };

    let report = db
        .checkpoint(ATTEMPTS_FOR_TESTS, Duration::ZERO, DRAIN_BUDGET)
        .await
        .unwrap();

    finishing.await.unwrap();
    let counted = tokio::time::timeout(Duration::from_secs(10), arriving)
        .await
        .expect("a caller that arrived while the gate was shut was never served")
        .unwrap();
    assert_eq!(counted, 200);

    assert!(report.drain.drained, "the gate did not empty: {report}");
    assert!(
        report.drain.waited >= Duration::from_millis(50),
        "the pass should have WAITED for the open transactions rather than \
         finding the database already quiet: {report}"
    );
    assert!(report.succeeded(), "{report}");
    assert_eq!(
        report.attempts, 1,
        "behind a drained gate the first attempt must win; retrying is no \
         longer how this finds a quiet instant: {report}"
    );
    assert!(
        report.log_bytes_after < report.log_bytes_before,
        "reported success without folding the log: {report}"
    );
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test]
async fn an_out_of_pool_read_transaction_is_visible_to_the_drain() {
    let db = test_db().await.unwrap();
    db.execute("INSERT INTO counters(id, value) VALUES ('a', 1)", ())
        .await
        .unwrap();

    let connect_line = line!() + 1;
    let reader = db.connect().await.unwrap();
    reader.execute(db.concurrent_begin(), ()).await.unwrap();
    let mut rows = reader
        .query("SELECT COUNT(*) FROM counters", ())
        .await
        .unwrap();
    rows.next().await.unwrap().unwrap();
    drop(rows);

    assert_eq!(
        db.live_connections(),
        1,
        "an out-of-pool read transaction must count toward the drain"
    );

    let report = db
        .checkpoint(
            1,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(50)),
        )
        .await
        .unwrap();

    assert!(
        !report.drain.drained,
        "the drain claimed to empty while a read transaction was open: {report}"
    );
    assert_eq!(report.drain.still_open, 1, "{report}");
    let caller = report
        .drain
        .oldest
        .as_ref()
        .expect("a drain that did not finish must name what it was waiting on")
        .caller;
    assert_eq!(
        (caller.file(), caller.line()),
        (file!(), connect_line),
        "the report must say WHERE the blocking transaction came from, or the \
         follow-up is another investigation instead of one log line"
    );
    assert!(!report.succeeded(), "{report}");

    reader.execute("ROLLBACK", ()).await.unwrap();
    drop(reader);
    assert_eq!(db.live_connections(), 0);
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM counters")
            .await
            .unwrap(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_drain_names_its_oldest_holder_and_an_ad_hoc_read_ends_the_streak() {
    let db = Arc::new(test_db().await.unwrap());
    db.set_fold_required_at_for_test(0);
    let budget = DrainBudget::fixed(Duration::from_millis(100));
    let wait_for_holder = |db: Arc<LocalDb>| async move {
        tokio::time::timeout(Duration::from_secs(10), async {
            while db.live_connections() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    };

    let release = Arc::new(Semaphore::new(0));
    let writer = {
        let (db, release) = (db.clone(), release.clone());
        tokio::spawn(async move {
            db.write(move |conn| {
                let release = release.clone();
                Box::pin(async move {
                    let mut rows = conn.query("SELECT COUNT(*) FROM counters", ()).await?;
                    rows.next().await?;
                    drop(rows);
                    release.acquire().await.unwrap().forget();
                    Ok(())
                })
            })
            .await
        })
    };
    wait_for_holder(db.clone()).await;
    let mut streaks = Vec::new();
    for _ in 0..2 {
        let report = db.checkpoint(1, Duration::ZERO, budget).await.unwrap();
        let oldest = report.drain.oldest.clone().expect("a holder");
        assert_eq!(oldest.kind, HolderKind::PooledWrite, "{report}");
        assert!(!oldest.ad_hoc, "{report}");
        assert!(report.required);
        assert!(
            report.to_string().contains("oldest_kind=pooled_write"),
            "{report}"
        );
        assert!(!report.to_string().contains("oldest_ad_hoc"), "{report}");
        streaks.push(report.fold_streak);
    }
    assert_eq!(streaks, vec![1, 2]);
    let failing = db.fold_health();
    assert_eq!(failing.holders.len(), 1);
    assert_eq!(failing.holders[0].count, 2);
    release.add_permits(1);
    writer.await.unwrap().unwrap();

    let release = Arc::new(Semaphore::new(0));
    let reader = {
        let (db, release) = (db.clone(), release.clone());
        tokio::spawn(async move {
            db.read_ad_hoc(ad_hoc(Duration::from_secs(60)), move |conn| {
                let release = release.clone();
                Box::pin(async move {
                    let mut rows = conn.query("SELECT COUNT(*) FROM counters", ()).await?;
                    rows.next().await?;
                    drop(rows);
                    release.acquire().await.unwrap().forget();
                    Ok(())
                })
            })
            .await
        })
    };
    wait_for_holder(db.clone()).await;
    let folded = db.checkpoint(1, Duration::ZERO, budget).await.unwrap();
    assert!(folded.succeeded(), "{folded}");
    assert_eq!(folded.drain.ad_hoc_interrupted, 1, "{folded}");
    assert_eq!(folded.fold_streak, 0);
    release.add_permits(1);
    reader.await.unwrap().unwrap();
    let health = db.fold_health();
    assert_eq!(health.success_seq, 1);
    assert!(health.holders.is_empty());
    assert_eq!(health.required_failures_total, 2);
}

#[tokio::test]
async fn a_checkpoint_does_not_drain_against_a_maintenance_read() {
    let db = test_db().await.unwrap();
    let sweep = db
        .connect_maintenance(MaintenanceRead::IntegritySweep)
        .await
        .unwrap();
    sweep.execute(db.concurrent_begin(), ()).await.unwrap();

    let report = db
        .checkpoint(
            3,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    assert_eq!(
        report.maintenance_read,
        Some(MaintenanceRead::IntegritySweep)
    );
    assert_eq!(report.attempts, 0, "{report}");
    assert_eq!(report.drain.waited, Duration::ZERO, "{report}");
    assert_eq!(report.drain.open_at_close, 0, "the gate never closed");
    assert!(!report.succeeded());
    assert!(!report.in_engine);

    let read = timeout(
        Duration::from_secs(2),
        db.query_one("SELECT 1", (), |row| row.i64(0)),
    )
    .await
    .expect("a pooled read must not wait on a gate the checkpoint never closed")
    .unwrap();
    assert_eq!(read, 1);

    sweep.execute("ROLLBACK", ()).await.unwrap();
    drop(sweep);
    let report = db
        .checkpoint(
            3,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_secs(5)),
        )
        .await
        .unwrap();
    assert_eq!(report.maintenance_read, None, "{report}");
    assert!(report.succeeded(), "{report}");
}

#[tokio::test]
async fn folds_wait_for_a_deferral_until_it_drops_expires_or_the_log_requires_one() {
    let db = test_db().await.unwrap();
    let fold = || async {
        db.execute_batch("CREATE TABLE IF NOT EXISTS deferred(id INTEGER PRIMARY KEY)")
            .await
            .unwrap();
        db.execute("INSERT INTO deferred DEFAULT VALUES", ())
            .await
            .unwrap();
        db.checkpoint(
            3,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_secs(5)),
        )
        .await
        .unwrap()
    };

    let first = db.defer_folds();
    let second = db.defer_folds();
    let report = fold().await;
    assert_eq!(
        report.maintenance_read,
        Some(MaintenanceRead::SnapshotSplit),
        "{report}"
    );
    assert_eq!(report.attempts, 0, "{report}");
    assert_eq!(report.fold_streak, 0, "a deferred fold is not a failure");
    drop(first);
    assert_eq!(
        fold().await.maintenance_read,
        Some(MaintenanceRead::SnapshotSplit),
        "the second deferral still holds"
    );

    db.set_fold_required_at_for_test(1);
    let report = fold().await;
    assert!(report.succeeded(), "a required fold overrides: {report}");
    db.set_fold_required_at_for_test(FOLD_AT_LOG_BYTES);
    assert!(!fold().await.succeeded());
    drop(second);
    let report = fold().await;
    assert!(report.succeeded(), "{report}");

    let expired = db.fold_deferrals.defer(Duration::ZERO);
    let report = fold().await;
    assert!(report.succeeded(), "past its cap: {report}");
    drop(expired);
}

#[tokio::test]
async fn a_deferral_taken_while_a_checkpoint_drains_still_turns_it_away() {
    let db = Arc::new(test_db().await.unwrap());
    let capture = db.connect().await.unwrap();
    capture.execute(db.concurrent_begin(), ()).await.unwrap();
    let pass = {
        let db = db.clone();
        cairn_common::task::spawn(async move {
            db.checkpoint(
                3,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_secs(30)),
            )
            .await
            .unwrap()
        })
    };
    timeout(Duration::from_secs(30), async {
        while db.gate.lock().closed_at.is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the pass closes the gate");
    let deferral = db.defer_folds();
    capture.execute("ROLLBACK", ()).await.unwrap();
    drop(capture);

    let report = pass.await.unwrap();
    assert!(report.drain.drained, "{report}");
    assert_eq!(report.attempts, 0, "the engine was entered: {report}");
    assert_eq!(
        report.maintenance_read,
        Some(MaintenanceRead::SnapshotSplit),
        "{report}"
    );
    drop(deferral);
}

#[tokio::test]
async fn waiting_on_deferrals_ends_at_the_last_drop_or_cap() {
    let db = test_db().await.unwrap();
    db.fold_deferrals_settled().await;
    let expired = db.fold_deferrals.defer(Duration::from_millis(1));
    db.fold_deferrals_settled().await;
    drop(expired);

    let (first, second) = (db.defer_folds(), db.defer_folds());
    let mut settled = std::pin::pin!(db.fold_deferrals_settled());
    assert!(futures_util::poll!(settled.as_mut()).is_pending());
    drop(second);
    assert!(futures_util::poll!(settled.as_mut()).is_pending());
    drop(first);
    timeout(Duration::from_secs(5), settled)
        .await
        .expect("the last drop ends the wait");
}

#[tokio::test]
async fn a_long_held_connection_costs_a_pass_and_nothing_else() {
    let db = Arc::new(test_db().await.unwrap());
    let held = db.connect().await.unwrap();
    held.execute(db.concurrent_begin(), ()).await.unwrap();

    let report = db
        .checkpoint(
            1,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(50)),
        )
        .await
        .unwrap();
    assert!(!report.drain.drained, "{report}");

    held.execute("INSERT INTO counters(id, value) VALUES ('migrated', 1)", ())
        .await
        .unwrap();
    held.execute("COMMIT", ()).await.unwrap();
    drop(held);

    assert_eq!(db.live_connections(), 0);
    let after = db
        .checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
        .await
        .unwrap();
    assert!(
        after.succeeded() && after.drain.drained,
        "the next pass should win once the long holder is gone: {after}"
    );
}

#[tokio::test]
async fn a_nested_call_completes_while_a_maintenance_pass_is_pending() {
    let db = Arc::new(test_db().await.unwrap());
    db.execute("INSERT INTO counters(id, value) VALUES ('nested', 5)", ())
        .await
        .unwrap();

    let checkpointing = {
        let db = db.clone();
        tokio::spawn(async move {
            sleep(Duration::from_millis(50)).await;
            db.checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(200)),
            )
            .await
            .unwrap()
        })
    };

    let inner = db.clone();
    // WHY: without this timeout a regression would hang the suite instead of failing it.
    let nested = tokio::time::timeout(
        Duration::from_secs(10),
        db.read(|conn| {
            let inner = inner.clone();
            Box::pin(async move {
                let mut rows = conn.query("SELECT value FROM counters", ()).await?;
                rows.next().await?;
                drop(rows);
                sleep(Duration::from_millis(150)).await;
                inner
                    .query_one(
                        "SELECT value FROM counters WHERE id = 'nested'",
                        (),
                        |row| row.i64(0),
                    )
                    .await
            })
        }),
    )
    .await
    .expect(
        "a nested database call deadlocked against a maintenance pass: the gate did not \
         reopen when its drain could not finish",
    )
    .unwrap();

    assert_eq!(nested, 5);
    let report = checkpointing.await.unwrap();
    assert!(
        !report.drain.drained,
        "this test is only meaningful if the pass actually failed to drain \
         behind the held connection: {report}"
    );
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test]
async fn every_transaction_ending_settles_the_gate() {
    let db = test_db().await.unwrap();

    let rolled_back = db
        .write(|conn| {
            Box::pin(async move {
                conn.execute("INSERT INTO counters(id, value) VALUES ('gone', 2)", ())
                    .await?;
                Err::<(), DbError>(DbError::internal("force rollback"))
            })
        })
        .await;
    assert!(rolled_back.is_err());
    assert_eq!(db.live_connections(), 0, "after a rolled-back write");

    let failed = db
        .query_all("SELECT nonexistent FROM counters", (), |row| row.i64(0))
        .await;
    assert!(failed.is_err());
    assert_eq!(
        db.live_connections(),
        0,
        "after a query that failed and whose connection was retired rather \
         than released"
    );
}

#[tokio::test]
async fn overlapping_checkpoints_are_serialized_before_the_gate() {
    let db = Arc::new(test_db().await.unwrap());
    let first_pass = db.checkpoint_lock.lock().await;

    let mut second_pass = {
        let db = db.clone();
        tokio::spawn(async move {
            db.checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
                .await
                .unwrap()
        })
    };

    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut second_pass)
            .await
            .is_err(),
        "an overlapping checkpoint entered while the first pass still held the permit"
    );

    let conn = tokio::time::timeout(Duration::from_secs(1), db.connect())
        .await
        .expect("a queued checkpoint closed the gate before acquiring its permit")
        .unwrap();
    drop(conn);

    drop(first_pass);
    let report = tokio::time::timeout(Duration::from_secs(10), second_pass)
        .await
        .expect("the queued checkpoint did not proceed after the first pass released")
        .unwrap();
    assert!(report.drain.drained, "{report}");
}

#[tokio::test]
async fn a_slow_checkpoint_keeps_the_gate_shut_until_it_returns() {
    let db = Arc::new(test_db().await.unwrap());
    let entered = Arc::new(Notify::new());
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Arc::new(Mutex::new(released));
    let slow: CheckpointAttempt = {
        let entered = entered.clone();
        Arc::new(move |_conn| {
            entered.notify_one();
            let _ = released.lock().unwrap().recv();
            Ok(())
        })
    };

    let checkpointing = {
        let db = db.clone();
        tokio::spawn(async move {
            db.checkpoint_bounded(
                3,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(50)),
                AttemptBounds {
                    slow_after: Duration::from_millis(100),
                    backstop: Duration::from_secs(5),
                },
                slow,
            )
            .await
            .unwrap()
        })
    };
    entered.notified().await;
    sleep(Duration::from_millis(50)).await;

    let mut caller = {
        let db = db.clone();
        tokio::spawn(async move {
            let result = db.query_one("SELECT 1", (), |row| row.i64(0)).await;
            (result, Instant::now())
        })
    };
    assert!(
        tokio::time::timeout(Duration::from_millis(350), &mut caller)
            .await
            .is_err(),
        "a caller was admitted while the fold was still running"
    );
    let released_at = Instant::now();
    release.send(()).unwrap();

    let (served, served_at) = tokio::time::timeout(Duration::from_secs(10), caller)
        .await
        .expect("the gate never reopened after the fold returned")
        .unwrap();
    assert_eq!(served.unwrap(), 1);
    assert!(served_at >= released_at);

    let report = checkpointing.await.unwrap();
    assert!(report.succeeded(), "{report}");
    assert!(report.slow, "{report}");
    assert_eq!(report.attempts, 1, "{report}");
    assert_eq!(db.live_connections(), 0);
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn the_checkpoint_thread_runs_at_user_initiated_qos() {
    extern "C" {
        fn qos_class_self() -> u32;
    }
    const QOS_CLASS_USER_INITIATED: u32 = 0x19;
    let db = test_db().await.unwrap();
    let observed = Arc::new(AtomicUsize::new(0));
    let reading: CheckpointAttempt = {
        let observed = observed.clone();
        Arc::new(move |_conn| {
            // SAFETY: reads the calling thread's own QoS class.
            let qos = unsafe { qos_class_self() };
            observed.store(qos as usize, Ordering::SeqCst);
            Ok(())
        })
    };
    let report = db
        .checkpoint_bounded(
            1,
            Duration::ZERO,
            DRAIN_BUDGET,
            AttemptBounds::PRODUCTION,
            reading,
        )
        .await
        .unwrap();
    assert!(report.succeeded(), "{report}");
    assert_eq!(
        observed.load(Ordering::SeqCst),
        QOS_CLASS_USER_INITIATED as usize
    );
}

#[tokio::test]
async fn a_busy_attempt_behind_a_nested_holder_still_reopens_promptly() {
    let db = Arc::new(test_db().await.unwrap());
    db.execute("INSERT INTO counters(id, value) VALUES ('nested', 7)", ())
        .await
        .unwrap();
    let holder = db.connect().await.unwrap();
    holder.execute(db.concurrent_begin(), ()).await.unwrap();
    let mut rows = holder
        .query("SELECT value FROM counters", ())
        .await
        .unwrap();
    rows.next().await.unwrap();
    drop(rows);

    let drain = Duration::from_millis(100);
    let checkpointing = {
        let db = db.clone();
        tokio::spawn(async move {
            db.checkpoint(3, Duration::from_millis(50), DrainBudget::fixed(drain))
                .await
                .unwrap()
        })
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while db.gate.lock().closed_at.is_none() {
        assert!(Instant::now() < deadline, "the pass never closed the gate");
        tokio::task::yield_now().await;
    }

    let nested = tokio::time::timeout(
        Duration::from_secs(10),
        db.query_one(
            "SELECT value FROM counters WHERE id = 'nested'",
            (),
            |row| row.i64(0),
        ),
    )
    .await
    .expect("a nested call never got past a pass that could not fold")
    .unwrap();
    assert_eq!(nested, 7);

    let report = checkpointing.await.unwrap();
    assert!(!report.drain.drained, "{report}");
    assert!(!report.slow, "{report}");
    holder.execute("ROLLBACK", ()).await.unwrap();
    drop(holder);
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test]
async fn the_gate_reopens_when_a_checkpoint_attempt_never_returns() {
    let db = Arc::new(test_db().await.unwrap());
    let entered = Arc::new(Notify::new());
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Arc::new(Mutex::new(released));
    let stuck: CheckpointAttempt = {
        let entered = entered.clone();
        Arc::new(move |_conn| {
            entered.notify_one();
            let _ = released.lock().unwrap().recv();
            Ok(())
        })
    };

    let checkpointing = {
        let db = db.clone();
        tokio::spawn(async move {
            db.checkpoint_bounded(
                3,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(50)),
                AttemptBounds {
                    slow_after: Duration::from_millis(100),
                    backstop: Duration::from_millis(300),
                },
                stuck,
            )
            .await
            .unwrap()
        })
    };
    entered.notified().await;
    let arrived = Instant::now();

    let served = tokio::time::timeout(
        Duration::from_secs(10),
        db.query_one("SELECT 1", (), |row| row.i64(0)),
    )
    .await
    .expect("the gate never reopened: a caller blocked behind a stuck checkpoint attempt")
    .unwrap();
    assert_eq!(served, 1);
    assert!(
        arrived.elapsed() >= Duration::from_millis(200),
        "the gate reopened before the backstop, at {:?}",
        arrived.elapsed()
    );

    let report = checkpointing.await.unwrap();
    assert_eq!(
        report.attempts, 1,
        "an abandoned attempt is not retried: {report}"
    );
    assert!(report.slow, "{report}");

    let refused = db
        .checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
        .await
        .unwrap();
    assert_eq!(refused.attempts, 0, "{refused}");
    assert_eq!(
        refused.drain.open_at_close, 0,
        "a pass behind a stuck attempt must not close the gate: {refused}"
    );
    assert!(!refused.succeeded(), "{refused}");

    release.send(()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while db.gate.checkpoint_in_engine.load(Ordering::SeqCst) {
        assert!(
            Instant::now() < deadline,
            "the released attempt never left the engine"
        );
        sleep(Duration::from_millis(10)).await;
    }
    let resumed = db
        .checkpoint(1, Duration::ZERO, DRAIN_BUDGET)
        .await
        .unwrap();
    assert!(resumed.succeeded(), "{resumed}");
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test]
async fn checkpoint_preserves_migrated_schema_after_delete_heavy_writes() {
    let db = crate::storage::migrated_test_db("checkpoint-delete-heavy.turso.db").await;
    let path = db.path().to_path_buf();

    for i in 0..60 {
        db.execute(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES (?1, ?2, 1, 1)",
            (format!("checkpoint-w{i}"), format!("checkpoint-name-{i}")),
        )
        .await
        .unwrap();
    }

    db.execute(
        "UPDATE workspaces SET updated_at = 2 WHERE id IN (
                SELECT id FROM workspaces WHERE id LIKE 'checkpoint-w%' ORDER BY id LIMIT 30
            )",
        (),
    )
    .await
    .unwrap();

    for i in (0..60).step_by(3) {
        db.execute(
            "DELETE FROM workspaces WHERE id = ?1",
            (format!("checkpoint-w{i}"),),
        )
        .await
        .unwrap();
    }

    db.consume_query("PRAGMA wal_checkpoint(TRUNCATE)")
        .await
        .unwrap();

    assert_eq!(
        query_text(&db, "PRAGMA integrity_check").await.unwrap(),
        "ok"
    );
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM workspaces WHERE id LIKE 'checkpoint-w%'"
        )
        .await
        .unwrap(),
        40
    );

    let reopened = LocalDb::open(path).await.unwrap();
    assert_eq!(
        query_text(&reopened, "PRAGMA integrity_check")
            .await
            .unwrap(),
        "ok"
    );
    assert_eq!(
        query_i64(
            &reopened,
            "SELECT COUNT(*) FROM workspaces WHERE id LIKE 'checkpoint-w%'"
        )
        .await
        .unwrap(),
        40
    );
}
