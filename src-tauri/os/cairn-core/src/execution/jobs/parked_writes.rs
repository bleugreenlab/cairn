use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;
use std::sync::Arc;
use std::time::Duration;

// WHY: The runner-event writer drains startup writes and its first retention sweep before acknowledging a flush.
pub(crate) fn journal_startup_writes_landed(orch: &Orchestrator) {
    assert!(
        orch.fleet.runner_events().flush(Duration::from_secs(10)),
        "the runner-event journal answered no flush"
    );
}

pub(crate) async fn hold_the_only_write_slot(
    db: &Arc<LocalDb>,
) -> (Arc<tokio::sync::Semaphore>, tokio::task::JoinHandle<()>) {
    db.limit_pooled_writes_for_test(1);
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let held = Arc::new(tokio::sync::Semaphore::new(0));
    let holder = {
        let (db, release, held) = (db.clone(), release.clone(), held.clone());
        cairn_common::task::spawn(async move {
            db.write(move |_conn| {
                let (release, held) = (release.clone(), held.clone());
                Box::pin(async move {
                    held.add_permits(1);
                    release.acquire().await.expect("open").forget();
                    Ok(())
                })
            })
            .await
            .unwrap();
        })
    };
    // WHY: A background writer can occupy the sole slot first; wait for this transaction's own entry signal.
    held.acquire().await.expect("open").forget();
    (release, holder)
}

pub(crate) fn spawn_write(db: &Arc<LocalDb>, sql: &'static str) -> tokio::task::JoinHandle<()> {
    let db = db.clone();
    cairn_common::task::spawn(async move {
        db.execute(sql, ()).await.unwrap();
    })
}

pub(crate) fn spawned_writes_waiting(db: &LocalDb) -> usize {
    waiting_from(db, file!())
}

// WHY: The runner-event journal shares this pool, so database-wide waiter counts include unrelated traffic.
pub(crate) fn waiting_from(db: &LocalDb, file: &str) -> usize {
    db.overdue_write_waiters(Duration::ZERO, Duration::ZERO)
        .iter()
        .filter(|waiter| waiter.caller.file().ends_with(file))
        .count()
}

pub(crate) async fn until(what: &str, mut done: impl FnMut() -> bool) {
    for _ in 0..2_000 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("timed out waiting until {what}");
}
