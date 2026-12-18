//! Folding the logical log by the shared rule.
//!
//! Every [`LocalDb`] disables the engine's own checkpoint, so a pass that
//! writes in bulk folds the log itself: between batches it checks the log's
//! size and folds once it passes the pass's threshold. A fold that cannot run
//! now is skipped and counted, never waited on, so the pass keeps moving and a
//! later check folds.

use std::time::{Duration, Instant};

use crate::storage::{CheckpointReport, DbResult, DrainBudget, LocalDb};

/// The folds a pass made, and the largest logical log it saw.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FoldTally {
    pub folds: usize,
    /// Folds that were due while an earlier attempt was still in the engine
    /// or a declared maintenance read was open.
    pub skipped: usize,
    pub failed: usize,
    pub max: Duration,
    pub log_peak_bytes: u64,
}

impl FoldTally {
    /// Note the log's size without folding.
    pub fn observe(&mut self, db: &LocalDb) -> u64 {
        let log_bytes = db.logical_log_bytes();
        self.log_peak_bytes = self.log_peak_bytes.max(log_bytes);
        log_bytes
    }
}

/// Fold the logical log if it is past `fold_at_log_bytes`, no earlier attempt
/// is still in the engine, and no declared maintenance read (the integrity
/// sweep) is open. While either is, the fold is skipped and counted rather
/// than waited on: the pass keeps moving and a later check folds.
pub async fn fold_if_due(db: &LocalDb, fold_at_log_bytes: u64, tally: &mut FoldTally, pass: &str) {
    if tally.observe(db) < fold_at_log_bytes {
        return;
    }
    if db.checkpoint_in_engine() || db.maintenance_read_open().is_some() {
        tally.skipped += 1;
        return;
    }
    let started = Instant::now();
    let outcome = db
        .checkpoint(3, Duration::from_millis(50), DrainBudget::PRODUCTION)
        .await;
    record_fold(tally, outcome, started.elapsed(), pass);
}

/// Count one checkpoint call. A report naming a maintenance read is a skip,
/// not a fold: the read registered after the pre-check above, or while this
/// call waited for the checkpoint lock, and the checkpoint did not drain.
fn record_fold(
    tally: &mut FoldTally,
    outcome: DbResult<CheckpointReport>,
    took: Duration,
    pass: &str,
) {
    if outcome
        .as_ref()
        .is_ok_and(|checkpoint| checkpoint.maintenance_read.is_some())
    {
        tally.skipped += 1;
        return;
    }
    tally.folds += 1;
    tally.max = tally.max.max(took);
    match outcome {
        Ok(checkpoint) if checkpoint.succeeded() => {}
        Ok(checkpoint) => {
            tally.failed += 1;
            log::debug!("{pass}: fold failed: {checkpoint}");
        }
        Err(error) => {
            tally.failed += 1;
            log::debug!("{pass}: fold failed: {error}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{DrainReport, MaintenanceRead};

    fn report(error: Option<&str>, maintenance_read: Option<MaintenanceRead>) -> CheckpointReport {
        CheckpointReport {
            attempts: usize::from(maintenance_read.is_none()),
            error: error.map(str::to_owned),
            log_bytes_before: 0,
            log_bytes_after: 0,
            duration: Duration::ZERO,
            drain: DrainReport {
                drained: maintenance_read.is_none(),
                open_at_close: 0,
                budget: Duration::ZERO,
                still_open: 0,
                oldest: None,
                waited: Duration::ZERO,
                ad_hoc_interrupted: 0,
            },
            slow: false,
            in_engine: false,
            maintenance_read,
            required: false,
            fold_streak: 0,
        }
    }

    /// A checkpoint that returns naming the integrity sweep, because the sweep
    /// registered after the pre-check, is counted as a skip rather than a
    /// failed fold.
    #[test]
    fn a_checkpoint_turned_away_by_a_maintenance_read_counts_as_a_skip() {
        let mut tally = FoldTally::default();
        record_fold(
            &mut tally,
            Ok(report(
                Some("integrity sweep open"),
                Some(MaintenanceRead::IntegritySweep),
            )),
            Duration::from_secs(1),
            "test",
        );
        assert_eq!(
            tally,
            FoldTally {
                skipped: 1,
                ..FoldTally::default()
            }
        );

        record_fold(
            &mut tally,
            Ok(report(None, None)),
            Duration::from_millis(5),
            "test",
        );
        record_fold(
            &mut tally,
            Ok(report(Some("busy"), None)),
            Duration::from_millis(7),
            "test",
        );
        assert_eq!((tally.folds, tally.failed, tally.skipped), (2, 1, 1));
        assert_eq!(tally.max, Duration::from_millis(7));
    }
}
