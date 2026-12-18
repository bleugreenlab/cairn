//! A watchdog recovery claim handed to the restart resume.
//!
//! A watchdog recovery claims its lease (`recovery_claimed`) before it
//! interrupts the turn the lease watches, and decides what follows the cut:
//! a successor turn, or a release that settles the job. A claim taken before
//! this runner booted belongs to a recovery that died with an earlier runner,
//! so nothing will make that decision. Boot reconciliation hands such a claim
//! over: it terminalizes the lease with [`RECOVERY_CLAIMANT_RESTARTED`] and no
//! successor, and the cut turn is then owed a resume exactly as a turn the
//! restart cut itself is.
//!
//! The handover is written in cairn-core
//! (`orchestrator::lifecycle::watchdog_recovery`). This module is the one
//! definition its readers share: the status projection in cairn-workflow, which
//! rests the job Pending or Idle on a handed-over cut, and the restart resume's
//! selection in cairn-core, which continues it.

/// The terminal reason of a lease whose recovery claim was handed to the
/// restart resume because its claimant's runner restarted.
pub const RECOVERY_CLAIMANT_RESTARTED: &str = "recovery_claimant_restarted";

/// SQL that is true when the turn aliased `turn` is a watchdog cut whose
/// recovery claim was handed to the restart resume: it ended
/// `interrupted`/`watchdog_recovery`, it is the latest turn on its run and
/// session, and a lease on that run and session is terminalized with
/// [`RECOVERY_CLAIMANT_RESTARTED`] and no successor.
///
/// Matched on the run and session, not on the turn the lease names: a Claude
/// or Antigravity lease names the Cairn turn, a Codex lease the provider's
/// own, which no `turns` row carries. A handed-over claim's runner is gone, so
/// the cut it handed over is the last turn its run ever had; an earlier cut on
/// the same run, which its recovery continued there, never matches. The
/// fragment is `0` or `1`, never NULL, so it can be read as a column as well
/// as tested.
pub fn handed_over_cut_sql(turn: &str) -> String {
    format!(
        "COALESCE(({turn}.state = 'interrupted' AND {turn}.end_reason = 'watchdog_recovery'
          AND NOT EXISTS (SELECT 1 FROM turns later
                           WHERE later.run_id = {turn}.run_id
                             AND later.session_id = {turn}.session_id
                             AND later.sequence > {turn}.sequence)
          AND EXISTS (SELECT 1 FROM codex_watchdog_leases handed
                       WHERE handed.run_id = {turn}.run_id
                         AND handed.session_id = {turn}.session_id
                         AND handed.state = 'terminalized'
                         AND handed.terminal_reason = '{RECOVERY_CLAIMANT_RESTARTED}'
                         AND handed.successor_run_id IS NULL)), 0)"
    )
}
