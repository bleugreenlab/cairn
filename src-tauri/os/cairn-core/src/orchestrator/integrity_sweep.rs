use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use crate::fleet::Fleet;
use crate::pressure::load_admission::{host_cpu_admission, LoadAdmission, PostponedLine};
use cairn_core_base::storage::{
    integrity_sweep_due, integrity_sweep_since_last, run_integrity_sweep, DbResult,
    IntegritySweepOutcome, LocalDb,
};

pub(crate) const SWEEP_CPU_CHECK: Duration = Duration::from_secs(5 * 60);

const OVERDUE_AFTER: Duration = Duration::from_secs(14 * 24 * 60 * 60);

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum SweepRun {
    NotDue,
    ShutDown,
    Swept {
        outcome: IntegritySweepOutcome,
        postponed_checks: usize,
    },
}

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

#[doc(hidden)]
pub async fn sweep_when_host_allows<F: std::future::Future<Output = LoadAdmission>>(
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
