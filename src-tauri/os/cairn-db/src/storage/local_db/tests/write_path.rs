use std::future::Future;
use std::panic::Location;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, Semaphore};
use tokio::time::{sleep, timeout};

use super::super::checkpoint::report::DrainBudget;
use super::super::checkpoint::{AttemptBounds, CheckpointAttempt, FOLD_AT_LOG_BYTES};
use super::super::commit::watched_commit_parts;
use super::super::holder::HolderKind;
use super::super::write_path::{
    HeldPooledWrite, StuckReason, WedgeClause, WritePathSnapshot, PASS_WINDOW,
    WEDGED_FOLDS_BLOCKED, WRITE_PATH_WEDGED,
};
use super::{live_pooled_writes, parked_write, query_i64, test_db, until};

#[tokio::test]
async fn watched_commit_snapshot_clears_on_completion_and_cancellation() {
    let db = Arc::new(test_db().await.unwrap());
    let observed = db.clone();
    db.write(move |conn| {
        let db = observed.clone();
        Box::pin(async move {
            assert!(
                !db.write_path()
                    .oldest_pooled_write
                    .unwrap()
                    .in_watched_commit
            );
            let pending = watched_commit_parts(
                std::future::pending::<turso::Result<()>>(),
                &conn.slot.holder,
                &conn.slot.gate,
            );
            let mut pending = Box::pin(pending);
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(
                    pending.as_mut().poll(cx).is_pending()
                ))
                .await
            );
            assert!(
                db.write_path()
                    .oldest_pooled_write
                    .unwrap()
                    .in_watched_commit
            );
            drop(pending);
            assert!(
                !db.write_path()
                    .oldest_pooled_write
                    .unwrap()
                    .in_watched_commit
            );
            watched_commit_parts(async { Ok(()) }, &conn.slot.holder, &conn.slot.gate).await?;
            assert!(
                !db.write_path()
                    .oldest_pooled_write
                    .unwrap()
                    .in_watched_commit
            );
            Ok(())
        })
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_write_path_snapshot_counts_without_marking_anything_reported() {
    let db = Arc::new(test_db().await.unwrap().with_write_ceiling(2));
    assert_eq!(
        db.write_path(),
        WritePathSnapshot {
            oldest_pooled_write: None,
            pooled_write_ages_ms: Vec::new(),
            folds_blocked_since_oldest: 0,
            pooled_writes_held: 0,
            pooled_writes_waiting: 0,
            oldest_waiter_age: None,
            slots: 2,
            logical_log_bytes: db.logical_log_bytes(),
        }
    );
    let release = Arc::new(Semaphore::new(0));
    let first = parked_write(&db, &release, "w1");
    until("the first write holds", || live_pooled_writes(&db) == 1).await;
    sleep(Duration::from_millis(20)).await;
    let rest = ["w2", "w3"].map(|id| parked_write(&db, &release, id));
    until("two hold and one waits", || {
        live_pooled_writes(&db) == 2 && db.pooled_writes_waiting() == 1
    })
    .await;
    sleep(Duration::from_millis(20)).await;

    let snapshot = db.write_path();
    assert_eq!(snapshot.pooled_writes_held, 2);
    assert_eq!(snapshot.pooled_write_ages_ms.len(), 2);
    assert!(snapshot.pooled_write_ages_ms[0] >= snapshot.pooled_write_ages_ms[1]);
    assert_eq!(snapshot.pooled_writes_waiting, 1);
    assert_eq!(snapshot.slots, 2);
    let oldest = snapshot.oldest_pooled_write.clone().expect("a holder");
    assert!(oldest.caller.file().ends_with("tests.rs"));
    assert!(
        oldest.statement.contains("INSERT INTO counters"),
        "{oldest:?}"
    );
    assert!(oldest.age >= Duration::from_millis(40), "{oldest:?}");
    assert!(snapshot
        .oldest_waiter_age
        .is_some_and(|age| age >= Duration::from_millis(20)));
    assert!(oldest.age > snapshot.oldest_waiter_age.unwrap());
    assert_eq!(snapshot.stuck(), None);

    assert!(db
        .overdue_holders(Duration::ZERO, Duration::from_secs(600))
        .iter()
        .any(|holder| holder.kind == HolderKind::PooledWrite));
    assert_eq!(
        db.overdue_write_waiters(Duration::ZERO, Duration::from_secs(600))
            .len(),
        1
    );

    release.add_permits(3);
    first.await.unwrap().unwrap();
    for writer in rest {
        writer.await.unwrap().unwrap();
    }
    assert_eq!(db.write_path().pooled_writes_held, 0);
}

#[test]
fn the_write_path_is_stuck_only_past_its_bounds() {
    let holder = |secs: u64| HeldPooledWrite {
        caller: Location::caller(),
        statement: Arc::from("queue.rs:1493 INSERT"),
        age: Duration::from_secs(secs),
        in_watched_commit: false,
    };
    let snapshot = |held: Option<u64>, waited: Option<u64>| WritePathSnapshot {
        oldest_pooled_write: held.map(holder),
        pooled_write_ages_ms: held.map(|secs| vec![secs * 1000]).unwrap_or_default(),
        folds_blocked_since_oldest: 0,
        pooled_writes_held: 32,
        pooled_writes_waiting: usize::from(waited.is_some()) * 5,
        oldest_waiter_age: waited.map(Duration::from_secs),
        slots: 32,
        logical_log_bytes: 2 << 30,
    };
    assert_eq!(snapshot(Some(59), Some(29)).stuck(), None);
    assert_eq!(snapshot(None, None).stuck(), None);
    assert_eq!(
        snapshot(Some(60), Some(45)).stuck(),
        Some(StuckReason::HeldTooLong)
    );
    assert_eq!(
        snapshot(Some(10), Some(30)).stuck(),
        Some(StuckReason::SlotWaitTooLong)
    );
    let wedge_bound = WRITE_PATH_WEDGED.as_secs();
    assert!(snapshot(Some(wedge_bound), None).wedged());
    assert!(!snapshot(Some(wedge_bound - 1), Some(600)).wedged());
    let mut roomy = snapshot(Some(600), None);
    roomy.pooled_writes_held = 1;
    assert!(!roomy.wedged());
    roomy.pooled_writes_waiting = 1;
    assert_eq!(roomy.wedge_clause(), Some(WedgeClause::Waiters));
    roomy.pooled_writes_waiting = 0;
    roomy.folds_blocked_since_oldest = WEDGED_FOLDS_BLOCKED - 1;
    assert!(!roomy.wedged());
    roomy.folds_blocked_since_oldest = WEDGED_FOLDS_BLOCKED;
    assert_eq!(roomy.wedge_clause(), Some(WedgeClause::FoldsBlocked));
    let mut young = roomy.clone();
    young.oldest_pooled_write = Some(holder(wedge_bound - 1));
    assert!(!young.wedged(), "blocked folds with no old holder");
    assert_eq!(
        snapshot(Some(wedge_bound), None).wedge_clause(),
        Some(WedgeClause::SlotsFull)
    );
    let line = snapshot(Some(61), None).describe();
    assert!(
        line.contains("(queue.rs:1493 INSERT) held 61 s; 32 of 32 held, 0 waiting; log 2048 MiB"),
        "{line}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pooled_writes_past_the_ceiling_wait_for_a_slot_without_a_connection() {
    let db = Arc::new(test_db().await.unwrap().with_write_ceiling(2));
    let release = Arc::new(Semaphore::new(0));
    let writers = ["w1", "w2", "w3"].map(|id| parked_write(&db, &release, id));

    until("two writes hold and one waits", || {
        live_pooled_writes(&db) == 2 && db.pooled_writes_waiting() == 1
    })
    .await;
    sleep(Duration::from_millis(50)).await;
    assert_eq!(live_pooled_writes(&db), 2, "the ceiling was exceeded");
    let waiters = db.overdue_write_waiters(Duration::ZERO, Duration::from_secs(600));
    assert_eq!(waiters.len(), 1);
    assert!(waiters[0].caller.file().ends_with("tests.rs"));
    assert!(db
        .overdue_write_waiters(Duration::ZERO, Duration::from_secs(600))
        .is_empty());

    let report = db
        .checkpoint(
            1,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(50)),
        )
        .await
        .unwrap();
    assert_eq!(report.drain.open_at_close, 2, "{report}");

    release.add_permits(1);
    until("the waiter takes the freed slot", || {
        db.pooled_writes_waiting() == 0 && live_pooled_writes(&db) == 2
    })
    .await;
    release.add_permits(2);
    for writer in writers {
        writer.await.unwrap().unwrap();
    }
    assert_eq!(db.live_connections(), 0);
    assert_eq!(db.pooled_writes_waiting(), 0);
    assert_eq!(
        query_i64(&db, "SELECT COUNT(*) FROM counters WHERE id LIKE 'w%'")
            .await
            .unwrap(),
        3
    );
}

#[tokio::test]
async fn a_write_nested_in_a_pooled_write_completes_at_the_ceiling() {
    let db = Arc::new(test_db().await.unwrap().with_write_ceiling(1));
    let inner = db.clone();
    let outcome = timeout(
        Duration::from_secs(10),
        db.write(move |conn| {
            let inner = inner.clone();
            Box::pin(async move {
                conn.execute("INSERT INTO counters(id, value) VALUES ('outer', 1)", ())
                    .await?;
                inner
                    .execute("INSERT INTO counters(id, value) VALUES ('nested', 1)", ())
                    .await?;
                Ok(())
            })
        }),
    )
    .await;
    outcome
        .expect("a nested write deadlocked on the ceiling")
        .unwrap();
    assert_eq!(db.live_connections(), 0);
    assert_eq!(
        query_i64(
            &db,
            "SELECT COUNT(*) FROM counters WHERE id IN ('outer','nested')"
        )
        .await
        .unwrap(),
        2
    );
}

#[tokio::test]
async fn an_abandoned_write_wait_deregisters() {
    let db = Arc::new(test_db().await.unwrap().with_write_ceiling(1));
    let release = Arc::new(Semaphore::new(0));
    let holder = parked_write(&db, &release, "held");
    until("the slot is held", || live_pooled_writes(&db) == 1).await;
    let waiting = timeout(
        Duration::from_millis(50),
        db.execute("INSERT INTO counters(id, value) VALUES ('late', 1)", ()),
    )
    .await;
    assert!(waiting.is_err(), "the second write should have waited");
    assert_eq!(db.pooled_writes_waiting(), 0);
    release.add_permits(1);
    holder.await.unwrap().unwrap();
    db.execute("INSERT INTO counters(id, value) VALUES ('late', 1)", ())
        .await
        .unwrap();
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_required_fold_blocked_by_a_holder_is_counted_against_it() {
    let db = Arc::new(test_db().await.unwrap());
    db.set_fold_required_at_for_test(0);
    let release = Arc::new(Semaphore::new(0));
    for id in ["short-1", "short-2", "short-3"] {
        let short = parked_write(&db, &release, id);
        until("the short write holds", || live_pooled_writes(&db) == 1).await;
        let report = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(20)),
            )
            .await
            .unwrap();
        assert!(!report.drain.drained && !report.succeeded(), "{report}");
        assert_eq!(db.write_path().folds_blocked_since_oldest, 1);
        release.add_permits(1);
        short.await.unwrap().unwrap();
    }
    let holder = parked_write(&db, &release, "held");
    until("the write holds", || live_pooled_writes(&db) == 1).await;
    let aged = db.write_path_at_for_test(Instant::now() + WRITE_PATH_WEDGED * 2);
    assert_eq!(aged.folds_blocked_since_oldest, 0);
    assert!(!aged.wedged(), "{aged:?}");
    db.set_fold_required_at_for_test(FOLD_AT_LOG_BYTES);
    for _ in 0..WEDGED_FOLDS_BLOCKED {
        let report = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(20)),
            )
            .await
            .unwrap();
        assert!(
            !report.required && !report.drain.drained && !report.succeeded(),
            "{report}"
        );
    }
    let aged = db.write_path_at_for_test(Instant::now() + WRITE_PATH_WEDGED * 2);
    assert_eq!(aged.folds_blocked_since_oldest, 0);
    assert!(!aged.wedged(), "{aged:?}");
    db.set_fold_required_at_for_test(0);
    for pass in 1..=WEDGED_FOLDS_BLOCKED {
        let report = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(20)),
            )
            .await
            .unwrap();
        assert!(!report.drain.drained && !report.succeeded(), "{report}");
        assert_eq!(db.write_path().folds_blocked_since_oldest, pass);
    }
    let blocked = db.write_path_at_for_test(Instant::now() + WRITE_PATH_WEDGED * 2);
    assert_eq!(
        blocked.wedge_clause(),
        Some(WedgeClause::FoldsBlocked),
        "{blocked:?}"
    );
    release.add_permits(1);
    holder.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fold_parked_past_the_wedge_bound_never_reads_as_a_wedge() {
    let db = Arc::new(test_db().await.unwrap().with_write_ceiling(2));
    let entered = Arc::new(Notify::new());
    let (release, released) = std::sync::mpsc::channel::<()>();
    let released = Arc::new(Mutex::new(released));
    let parked: CheckpointAttempt = {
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
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(50)),
                AttemptBounds {
                    slow_after: Duration::from_secs(86_400),
                    backstop: Duration::from_secs(86_400),
                },
                parked,
            )
            .await
            .unwrap()
        })
    };
    entered.notified().await;

    let release_writes = Arc::new(Semaphore::new(0));
    let writers = ["w1", "w2", "w3"].map(|id| parked_write(&db, &release_writes, id));
    until(
        "both slots are taken at the gate and a third writer waits",
        || db.pooled_writes_waiting() == 1,
    )
    .await;
    let snapshot = db.write_path_at_for_test(Instant::now() + PASS_WINDOW + WRITE_PATH_WEDGED);
    assert_eq!(snapshot.pooled_writes_held, 0, "{snapshot:?}");
    assert_eq!(snapshot.pooled_writes_waiting, 1, "{snapshot:?}");
    assert!(snapshot.stuck().is_some(), "the waiter is still named");
    assert!(!snapshot.wedged(), "{snapshot:?}");

    release.send(()).unwrap();
    assert!(checkpointing.await.unwrap().succeeded());
    release_writes.add_permits(3);
    for writer in writers {
        writer.await.unwrap().unwrap();
    }
}
