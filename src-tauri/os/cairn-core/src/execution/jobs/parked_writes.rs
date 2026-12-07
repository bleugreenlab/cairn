//! Park a database's pooled writes so admission tests can hold a claim or a
//! renewal inside the database layer, the way an engine that parks its
//! statements does, and count what waits behind it.
//!
//! Counts here are attributed to call sites, never database-wide: the
//! orchestrator fixtures run background writers (runner-event journal,
//! sweeps, preloads) that can queue on the same pool at any moment.

use crate::storage::LocalDb;
use std::sync::Arc;
use std::time::Duration;

/// Limit `db` to one pooled write in flight and hold that slot with an
/// open write transaction until `release` gets a permit.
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
    // A background writer can hold a slot before this transaction does.
    // Only this transaction entering proves the slot we will release is held.
    held.acquire().await.expect("open").forget();
    (release, holder)
}

/// Issue `sql` as one pooled write from this file. No production code
/// writes from here, and the slot holder above is in flight rather than
/// waiting once it returns, so [`spawned_writes_waiting`] counts exactly
/// the writes spawned through this.
pub(crate) fn spawn_write(db: &Arc<LocalDb>, sql: &'static str) -> tokio::task::JoinHandle<()> {
    let db = db.clone();
    cairn_common::task::spawn(async move {
        db.execute(sql, ()).await.unwrap();
    })
}

/// Writes from [`spawn_write`] waiting for a slot.
pub(crate) fn spawned_writes_waiting(db: &LocalDb) -> usize {
    waiting_from(db, file!())
}

/// Pooled writes waiting for a slot whose call site is in `file`.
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
