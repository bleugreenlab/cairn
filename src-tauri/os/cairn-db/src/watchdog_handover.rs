pub const RECOVERY_CLAIMANT_RESTARTED: &str = "recovery_claimant_restarted";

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
