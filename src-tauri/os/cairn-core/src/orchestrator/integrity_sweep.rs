//! When the weekly integrity sweep starts: once the cadence says it is due, and
//! only when the host has CPU headroom.
//!
//! `PRAGMA integrity_check` reads the whole file in one statement, at about
//! 65 MB/s (8 min 9 s over 31 GB at boot load on 2026-11-09). It cannot yield,
//! and nothing can fold the logical log behind the snapshot it holds, so its
//! cost scales with the file rather than with any work and the one lever on
//! what it costs everything else is when it runs. The startup gate's quiet
//! signal never arrives on a working runner, so on its own it would start the
//! sweep at the ten-minute deadline, in the middle of whatever the fleet is
//! doing. The sweep therefore also waits for measured CPU headroom
//! ([`crate::pressure::load_admission`], shared with the preview seed
//! refresh), looking again every [`SWEEP_CPU_CHECK`]. A postponement is never
//! a skip: it records nothing, so the sweep stays due until it runs.

use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use crate::fleet::Fleet;
use crate::pressure::load_admission::{host_cpu_admission, LoadAdmission, PostponedLine};
use cairn_core_base::storage::{
    integrity_sweep_due, integrity_sweep_since_last, run_integrity_sweep, DbResult,
    IntegritySweepOutcome, LocalDb,
};

/// How often a postponed sweep checks CPU headroom again.
pub(crate) const SWEEP_CPU_CHECK: Duration = Duration::from_secs(5 * 60);

/// Past this since the last sweep, a postponement line is a WARN: two
/// cadences without verification means the host has not cooled down for a
/// week, and that should be visible rather than silent.
const OVERDUE_AFTER: Duration = Duration::from_secs(14 * 24 * 60 * 60);

/// How one wait for the sweep ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SweepRun {
    /// The cadence did not call for a sweep; one row was read.
    NotDue,
    /// The process began shutting down while the sweep was postponed.
    ShutDown,
    Swept {
        outcome: IntegritySweepOutcome,
        /// Load checks that postponed it before it was admitted.
        postponed_checks: usize,
    },
}

/// Wait for CPU headroom, then sweep. The production entry point for both
/// startup schedules.
pub(crate) async fn run(db: &LocalDb, fleet: &Fleet, mut shutdown: watch::Receiver<bool>) {
    if let Err(error) = sweep_when_host_allows(
        db,
        &mut shutdown,
        || host_cpu_admission(fleet),
        SWEEP_CPU_CHECK,
    )
    .await
    {
        log::warn!("integrity sweep failed: {error}");
    }
}

/// The sweep's admission loop, over any async admission source and check interval.
///
/// Each check reads the cadence first, so a sweep that stopped being due
/// while it waited (another process swept the same database) ends the wait.
pub(crate) async fn sweep_when_host_allows<F: std::future::Future<Output = LoadAdmission>>(
    db: &LocalDb,
    shutdown: &mut watch::Receiver<bool>,
    mut sample: impl FnMut() -> F,
    check_every: Duration,
) -> DbResult<SweepRun> {
    let mut line = PostponedLine::default();
    let mut postponed_checks = 0usize;
    loop {
        if *shutdown.borrow() {
            return Ok(SweepRun::ShutDown);
        }
        if !integrity_sweep_due(db).await? {
            return Ok(SweepRun::NotDue);
        }
        let admission = tokio::select! {
            biased;
            _ = shutdown.changed() => return Ok(SweepRun::ShutDown),
            admission = sample() => admission,
        };
        let Some(reason) = admission.postponement() else {
            log::info!(
                "integrity sweep started: {admission}; after {postponed_checks} postponed checks"
            );
            break;
        };
        postponed_checks += 1;
        if line.due(Instant::now()) {
            log_postponed(db, postponed_checks == 1, &reason, check_every).await;
        }
        tokio::select! {
            _ = shutdown.changed() => return Ok(SweepRun::ShutDown),
            _ = tokio::time::sleep(check_every) => {}
        }
    }
    let outcome = run_integrity_sweep(db).await?;
    Ok(SweepRun::Swept {
        outcome,
        postponed_checks,
    })
}

async fn log_postponed(db: &LocalDb, first: bool, reason: &str, check_every: Duration) {
    let overdue = integrity_sweep_since_last(db)
        .await
        .ok()
        .flatten()
        .filter(|since| *since > OVERDUE_AFTER);
    match overdue {
        Some(since) => log::warn!(
            "integrity sweep {} days since its last run and still postponed: {reason}; checking \
             every {}s",
            since.as_secs() / (24 * 60 * 60),
            check_every.as_secs(),
        ),
        None if first => log::info!(
            "integrity sweep due; postponed: {reason}; checking every {}s",
            check_every.as_secs(),
        ),
        None => log::info!(
            "integrity sweep still postponed: {reason}; checking every {}s",
            check_every.as_secs(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    const HIGH: f64 = 0.95;
    const LOW: f64 = 0.25;

    async fn due_db() -> LocalDb {
        let db =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("sweep.db"))
                .await
                .unwrap();
        db.execute(
            "UPDATE integrity_sweep_state SET last_swept_at = NULL WHERE id = 1",
            (),
        )
        .await
        .unwrap();
        db
    }

    #[tokio::test]
    async fn a_loaded_host_postpones_the_sweep_until_it_cools() {
        let db = due_db().await;
        let (_tx, mut shutdown) = watch::channel(false);
        let mut script = VecDeque::from([HIGH, HIGH, LOW]);
        let run = sweep_when_host_allows(
            &db,
            &mut shutdown,
            || {
                std::future::ready(LoadAdmission::measured_for_test(
                    script.pop_front().expect("no CPU check after admission"),
                ))
            },
            Duration::from_millis(5),
        )
        .await
        .unwrap();
        assert_eq!(
            run,
            SweepRun::Swept {
                outcome: IntegritySweepOutcome::Clean,
                postponed_checks: 2
            }
        );
        assert!(script.is_empty());
        assert!(
            !integrity_sweep_due(&db).await.unwrap(),
            "the sweep is stamped"
        );
    }

    #[tokio::test]
    async fn a_sweep_that_is_not_due_reads_no_cpu() {
        let db = due_db().await;
        db.execute(
            "UPDATE integrity_sweep_state SET last_swept_at = unixepoch() WHERE id = 1",
            (),
        )
        .await
        .unwrap();
        let (_tx, mut shutdown) = watch::channel(false);
        let reads = AtomicUsize::new(0);
        let run = sweep_when_host_allows(
            &db,
            &mut shutdown,
            || {
                reads.fetch_add(1, Ordering::Relaxed);
                std::future::ready(LoadAdmission::measured_for_test(LOW))
            },
            Duration::from_millis(5),
        )
        .await
        .unwrap();
        assert_eq!(run, SweepRun::NotDue);
        assert_eq!(reads.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn shutdown_interrupts_an_in_flight_cpu_sample() {
        let db = due_db().await;
        let (tx, mut shutdown) = watch::channel(false);
        let run = sweep_when_host_allows(
            &db,
            &mut shutdown,
            || {
                tx.send(true).unwrap();
                std::future::pending()
            },
            Duration::from_secs(3600),
        );
        let result = tokio::time::timeout(Duration::from_secs(5), run)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result, SweepRun::ShutDown);
    }

    #[tokio::test]
    async fn shutdown_ends_a_postponement_promptly_and_records_nothing() {
        let db = due_db().await;
        let (tx, mut shutdown) = watch::channel(false);
        let wait = sweep_when_host_allows(
            &db,
            &mut shutdown,
            || std::future::ready(LoadAdmission::measured_for_test(HIGH)),
            Duration::from_secs(3600),
        );
        let mut wait = std::pin::pin!(wait);
        tokio::select! {
            _ = &mut wait => panic!("a loaded host must not admit the sweep"),
            _ = tokio::time::sleep(Duration::from_millis(200)) => {}
        }
        tx.send(true).unwrap();
        let run = tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("shutdown must end the wait")
            .unwrap();
        assert_eq!(run, SweepRun::ShutDown);
        assert_eq!(
            integrity_sweep_since_last(&db).await.unwrap(),
            None,
            "a postponement never stamps the sweep"
        );
        assert!(integrity_sweep_due(&db).await.unwrap());
    }
}
