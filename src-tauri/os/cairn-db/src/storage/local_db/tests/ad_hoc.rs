use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::sleep;

use crate::storage::{DbError, RowExt};

use super::super::checkpoint::report::{CheckpointReport, DrainBudget};
use super::super::holder::HolderKind;
use super::super::LocalDb;
use super::{
    ad_hoc, assert_checkpoint_wins, held_attempt, read_bound_exceeded, run_ad_hoc, spawn_staged,
    test_db, until, AD_HOC_REQUESTER, DRAIN_BUDGET, ENDLESS_THEN_QUICK, RUNAWAY_COUNT,
    TEST_READ_BOUND, UNREACHED,
};

#[tokio::test]
async fn a_dropped_read_future_releases_its_slot_and_its_transaction() {
    let db = test_db().await.unwrap();
    db.execute("INSERT INTO counters(id, value) VALUES ('a', 1)", ())
        .await
        .unwrap();
    {
        let read = db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn.query("SELECT COUNT(*) FROM counters", ()).await?;
                rows.next().await?;
                drop(rows);
                std::future::pending::<()>().await;
                Ok(())
            })
        });
        let mut read = std::pin::pin!(read);
        assert!(futures_util::poll!(read.as_mut()).is_pending());
        assert_eq!(db.live_connections(), 1);
    }
    assert_eq!(db.live_connections(), 0);
    assert_checkpoint_wins(&db).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupted_connection_is_not_returned_to_the_pool() {
    let db = test_db().await.unwrap().with_read_bound(TEST_READ_BOUND);
    db.query_one("SELECT 1", (), |row| row.i64(0))
        .await
        .unwrap();
    let before = db.connections_created.load(Ordering::Relaxed);

    let error = db.query_one(RUNAWAY_COUNT, (), |row| row.i64(0)).await;
    read_bound_exceeded(&error.unwrap_err());
    db.query_one("SELECT 1", (), |row| row.i64(0))
        .await
        .unwrap();

    assert_eq!(
        db.connections_created.load(Ordering::Relaxed),
        before + 1,
        "the interrupted connection must be retired, so the next checkout opens a fresh one"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fold_interrupts_a_long_ad_hoc_read_and_drains_inside_its_budget() {
    let db = Arc::new(test_db().await.unwrap());
    let attempts = Arc::new(AtomicUsize::new(0));
    let read = spawn_staged(
        &db,
        ad_hoc(Duration::from_secs(60)),
        &attempts,
        ENDLESS_THEN_QUICK,
    );
    until("the ad hoc read is running", || {
        attempts.load(Ordering::SeqCst) == 1 && db.live_connections() == 1
    })
    .await;

    let report = db
        .checkpoint(
            1,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(500)),
        )
        .await
        .unwrap();
    assert!(report.drain.drained, "{report}");
    assert_eq!(report.drain.ad_hoc_interrupted, 1, "{report}");
    assert!(report.error.is_none(), "{report}");
    assert!(
        report.drain.waited < Duration::from_millis(400),
        "the drain waited out the read instead of interrupting it: {report}"
    );
    assert!(
        report.to_string().contains("ad_hoc_interrupted=1"),
        "{report}"
    );
    read.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_interrupted_ad_hoc_read_retries_once_after_the_fold() {
    let db = Arc::new(test_db().await.unwrap());
    let attempts = Arc::new(AtomicUsize::new(0));
    let read = spawn_staged(
        &db,
        ad_hoc(Duration::from_secs(60)),
        &attempts,
        ENDLESS_THEN_QUICK,
    );
    until("the ad hoc read is running", || {
        attempts.load(Ordering::SeqCst) == 1 && db.live_connections() == 1
    })
    .await;
    assert_checkpoint_wins(&db).await;

    let done = read.await.unwrap().unwrap();
    let retried = done.retried.expect("the read should report its retry");
    assert!(retried.added > Duration::ZERO, "{retried:?}");
    assert!(retried.added >= retried.interrupted_after, "{retried:?}");
    assert!(done.elapsed >= retried.added, "{done:?}");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ad_hoc_read_interrupted_twice_says_so() {
    let db = Arc::new(test_db().await.unwrap());
    let pooled_before = db.lock_idle().connections.len();
    let attempts = Arc::new(AtomicUsize::new(0));
    let read = spawn_staged(
        &db,
        ad_hoc(Duration::from_secs(60)),
        &attempts,
        &[RUNAWAY_COUNT],
    );
    for attempt in 1..=2 {
        until("the ad hoc read is running", || {
            attempts.load(Ordering::SeqCst) == attempt && db.live_connections() == 1
        })
        .await;
        if attempt == 2 {
            assert!(db
                .checkpoint_opportunistic(1, Duration::ZERO, DRAIN_BUDGET)
                .await
                .is_none());
            db.set_fold_required_at_for_test(0);
            let report = db
                .checkpoint_opportunistic(1, Duration::ZERO, DRAIN_BUDGET)
                .await
                .expect("a required fold cannot yield to the retry")
                .unwrap();
            assert!(report.succeeded(), "{report}");
            assert_eq!(report.drain.ad_hoc_interrupted, 1);
        } else {
            assert_checkpoint_wins(&db).await;
        }
    }

    let error = read.await.unwrap().unwrap_err();
    let DbError::ReadInterruptedForMaintenance {
        attempts: made,
        still_closed_after,
        ..
    } = &error
    else {
        panic!("expected ReadInterruptedForMaintenance, got {error:?}");
    };
    assert_eq!(*made, 2);
    assert_eq!(*still_closed_after, None);
    assert!(
        error.to_string().contains("database maintenance"),
        "{error}"
    );
    assert_eq!(db.live_connections(), 0);
    assert!(
        db.lock_idle().connections.len() <= pooled_before,
        "an interrupted ad hoc connection was pooled"
    );
}

async fn hold_the_gate_shut(
    db: &Arc<LocalDb>,
) -> (
    tokio::task::JoinHandle<CheckpointReport>,
    std::sync::mpsc::Sender<()>,
) {
    let (attempt, entered, release) = held_attempt();
    let entered_signal = entered.notified();
    tokio::pin!(entered_signal);
    entered_signal.as_mut().enable();
    let fold = {
        let db = db.clone();
        tokio::spawn(async move {
            db.checkpoint_bounded(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(500)),
                UNREACHED,
                attempt,
            )
            .await
            .unwrap()
        })
    };
    entered_signal.await;
    (fold, release)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_waits_for_the_fold_outside_its_bound() {
    let db = Arc::new(test_db().await.unwrap());
    let bound = Duration::from_millis(500);
    let attempts = Arc::new(AtomicUsize::new(0));
    let read = spawn_staged(&db, ad_hoc(bound), &attempts, ENDLESS_THEN_QUICK);
    until("the ad hoc read is running", || {
        attempts.load(Ordering::SeqCst) == 1 && db.live_connections() == 1
    })
    .await;
    let (fold, release) = hold_the_gate_shut(&db).await;
    sleep(bound * 3).await;
    release.send(()).unwrap();

    let done = read.await.unwrap().unwrap();
    let retried = done.retried.expect("the read should report its retry");
    assert!(retried.added > bound, "{retried:?}");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    let report = fold.await.unwrap();
    assert_eq!(report.drain.ad_hoc_interrupted, 1, "{report}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_gives_up_when_the_gate_stays_shut() {
    let wait = Duration::from_millis(200);
    let db = Arc::new(test_db().await.unwrap().with_reopen_wait(wait));
    let attempts = Arc::new(AtomicUsize::new(0));
    let read = spawn_staged(
        &db,
        ad_hoc(Duration::from_secs(60)),
        &attempts,
        ENDLESS_THEN_QUICK,
    );
    until("the ad hoc read is running", || {
        attempts.load(Ordering::SeqCst) == 1 && db.live_connections() == 1
    })
    .await;
    let (fold, release) = hold_the_gate_shut(&db).await;

    let error = tokio::time::timeout(Duration::from_secs(10), read)
        .await
        .expect("the read waited past its reopen wait")
        .unwrap()
        .unwrap_err();
    let DbError::ReadInterruptedForMaintenance {
        attempts: made,
        still_closed_after,
        ..
    } = &error
    else {
        panic!("expected ReadInterruptedForMaintenance, got {error:?}");
    };
    assert_eq!(*made, 1);
    assert_eq!(*still_closed_after, Some(wait));
    assert!(error.to_string().contains("still closed"), "{error}");
    assert_eq!(db.live_connections(), 0);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    release.send(()).unwrap();
    fold.await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fold_never_interrupts_a_write_or_a_product_read() {
    let db = Arc::new(test_db().await.unwrap());
    let write_go = Arc::new(Notify::new());
    let read_go = Arc::new(Notify::new());
    let write = {
        let db = db.clone();
        let go = write_go.clone();
        tokio::spawn(async move {
            db.write(move |conn| {
                let go = go.clone();
                Box::pin(async move {
                    conn.execute("INSERT INTO counters(id, value) VALUES ('w', 1)", ())
                        .await?;
                    go.notified().await;
                    Ok(())
                })
            })
            .await
        })
    };
    let read = {
        let db = db.clone();
        let go = read_go.clone();
        tokio::spawn(async move {
            db.read(move |conn| {
                Box::pin(async move {
                    let mut rows = conn.query("SELECT COUNT(*) FROM counters", ()).await?;
                    rows.next().await?;
                    drop(rows);
                    go.notified().await;
                    Ok(())
                })
            })
            .await
        })
    };
    until("the write and the read are open", || {
        db.live_connections() == 2
    })
    .await;

    let report = db
        .checkpoint(
            1,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(200)),
        )
        .await
        .unwrap();
    assert!(!report.drain.drained, "{report}");
    assert_eq!(report.drain.still_open, 2, "{report}");
    assert_eq!(report.drain.ad_hoc_interrupted, 0, "{report}");

    write_go.notify_one();
    read_go.notify_one();
    write.await.unwrap().unwrap();
    read.await.unwrap().unwrap();
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fold_drops_an_ad_hoc_read_parked_with_its_snapshot_open() {
    let db = Arc::new(test_db().await.unwrap());
    let attempts = Arc::new(AtomicUsize::new(0));
    let read = {
        let db = db.clone();
        let attempts = attempts.clone();
        tokio::spawn(async move {
            db.read_ad_hoc(ad_hoc(Duration::from_secs(60)), move |conn| {
                let first = attempts.fetch_add(1, Ordering::SeqCst) == 0;
                Box::pin(async move {
                    let mut rows = conn.query("SELECT COUNT(*) FROM counters", ()).await?;
                    rows.next().await?;
                    drop(rows);
                    if first {
                        std::future::pending::<()>().await;
                    }
                    Ok(())
                })
            })
            .await
        })
    };
    until("the read is parked with its snapshot open", || {
        !db.overdue_holders(Duration::from_millis(50), Duration::ZERO)
            .is_empty()
    })
    .await;

    let report = db
        .checkpoint(
            1,
            Duration::ZERO,
            DrainBudget::fixed(Duration::from_millis(500)),
        )
        .await
        .unwrap();
    assert!(report.drain.drained, "{report}");
    assert_eq!(report.drain.ad_hoc_interrupted, 1, "{report}");
    assert!(report.error.is_none(), "{report}");

    let done = read.await.unwrap().unwrap();
    assert!(done.retried.is_some(), "{done:?}");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_marked_as_it_finishes_keeps_its_result_and_retires_its_connection() {
    let db = Arc::new(test_db().await.unwrap());
    db.query_one("SELECT 1", (), |row| row.i64(0))
        .await
        .unwrap();
    db.lock_idle().connections.truncate(1);
    let created_before = db.connections_created.load(Ordering::Relaxed);
    let attempts = Arc::new(AtomicUsize::new(0));
    let marked = Arc::new(AtomicBool::new(false));
    let done = {
        let (db, attempts, marked) = (db.clone(), attempts.clone(), marked.clone());
        let inner = db.clone();
        db.read_ad_hoc(ad_hoc(Duration::from_secs(60)), move |conn| {
            let first = attempts.fetch_add(1, Ordering::SeqCst) == 0;
            let (db, marked) = (inner.clone(), marked.clone());
            Box::pin(async move {
                let mut rows = conn.query("SELECT 1", ()).await?;
                rows.next().await?;
                drop(rows);
                if first {
                    for live in db.gate.lock().live.values() {
                        if live.holder.is_ad_hoc() && live.holder.mark_for_maintenance() {
                            marked.store(true, Ordering::SeqCst);
                        }
                    }
                }
                Ok(())
            })
        })
        .await
        .unwrap()
    };
    assert!(
        marked.load(Ordering::SeqCst),
        "the body did not mark its own read"
    );
    let idle = db.lock_idle().connections.len();
    let created = db.connections_created.load(Ordering::Relaxed) - created_before;
    match done.retried {
        None => {
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
            assert_eq!((idle, created), (0, 0), "the marked connection was pooled");
        }
        Some(_) => {
            assert_eq!(attempts.load(Ordering::SeqCst), 2);
            assert_eq!(
                (idle, created),
                (1, 1),
                "the retry must open a fresh connection, the marked one having been retired"
            );
        }
    }
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_finishing_as_the_gate_closes_never_leaves_an_interrupt_behind() {
    const ROUNDS: usize = 200;
    const SHORT_COUNT: &str = "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 \
                               FROM c LIMIT 5000) SELECT count(*) FROM c";
    let db = Arc::new(test_db().await.unwrap());
    let (mut marked, mut finished_anyway) = (0, 0);
    for _ in 0..ROUNDS {
        let pooled_before = db.lock_idle().connections.len();
        let read = spawn_staged(
            &db,
            ad_hoc(Duration::from_secs(60)),
            &Arc::default(),
            &[SHORT_COUNT],
        );
        let report = db
            .checkpoint(
                1,
                Duration::ZERO,
                DrainBudget::fixed(Duration::from_millis(500)),
            )
            .await
            .unwrap();
        let done = read.await.unwrap().unwrap();
        if report.drain.ad_hoc_interrupted == 1 {
            marked += 1;
            if done.retried.is_none() {
                finished_anyway += 1;
                assert!(
                    db.lock_idle().connections.len() <= pooled_before,
                    "a connection marked as the read finished was pooled"
                );
            }
        }
        assert_eq!(
            db.query_one(SHORT_COUNT, (), |row| row.i64(0))
                .await
                .unwrap(),
            5000
        );
    }
    eprintln!(
        "{ROUNDS} rounds: {marked} marked, {finished_anyway} finished on the first attempt anyway"
    );
    assert_eq!(db.live_connections(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ad_hoc_read_is_cut_at_its_own_bound_and_retired() {
    let db = test_db().await.unwrap();
    db.query_one("SELECT 1", (), |row| row.i64(0))
        .await
        .unwrap();
    let before = db.connections_created.load(Ordering::Relaxed);

    let error = run_ad_hoc(&db, ad_hoc(TEST_READ_BOUND), RUNAWAY_COUNT)
        .await
        .unwrap_err();
    let DbError::ReadBoundExceeded { bound, elapsed, .. } = &error else {
        panic!("expected ReadBoundExceeded, got {error:?}");
    };
    assert_eq!(*bound, TEST_READ_BOUND);
    assert!(*elapsed < Duration::from_secs(10), "{elapsed:?}");
    assert_eq!(db.live_connections(), 0);

    db.query_one("SELECT 1", (), |row| row.i64(0))
        .await
        .unwrap();
    assert_eq!(
        db.connections_created.load(Ordering::Relaxed),
        before + 1,
        "the interrupted ad hoc connection must be retired, not released"
    );
    run_ad_hoc(&db, ad_hoc(TEST_READ_BOUND), "SELECT 1")
        .await
        .unwrap();
    assert_checkpoint_wins(&db).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_ad_hoc_bound_cannot_widen_the_handles() {
    let db = test_db().await.unwrap().with_read_bound(TEST_READ_BOUND);
    let error = run_ad_hoc(&db, ad_hoc(Duration::from_secs(3600)), RUNAWAY_COUNT)
        .await
        .unwrap_err();
    let DbError::ReadBoundExceeded { bound, .. } = &error else {
        panic!("expected ReadBoundExceeded, got {error:?}");
    };
    assert_eq!(*bound, TEST_READ_BOUND);
}

#[tokio::test]
async fn the_gate_watch_names_an_ad_hoc_reads_requester() {
    let db = test_db().await.unwrap();
    let read = db.read_ad_hoc(ad_hoc(Duration::from_secs(60)), |conn| {
        Box::pin(async move {
            let mut rows = conn.query("SELECT COUNT(*) FROM counters", ()).await?;
            rows.next().await?;
            drop(rows);
            std::future::pending::<()>().await;
            Ok(())
        })
    });
    let mut read = std::pin::pin!(read);
    assert!(futures_util::poll!(read.as_mut()).is_pending());
    let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
    assert_eq!(held.len(), 1, "{held:?}");
    assert_eq!(held[0].kind, HolderKind::PooledRead);
    assert_eq!(held[0].on_behalf_of.as_deref(), Some(AD_HOC_REQUESTER));

    let conn = db.connect().await.unwrap();
    let held = db.overdue_holders(Duration::ZERO, Duration::ZERO);
    let connect = held
        .iter()
        .find(|holder| holder.kind == HolderKind::Connect)
        .unwrap();
    assert_eq!(connect.on_behalf_of, None);
    assert_eq!(connect.maintenance, None);
    drop(conn);
}
