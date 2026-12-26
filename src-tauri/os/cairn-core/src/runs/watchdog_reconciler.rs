use cairn_platform::stack::BoxFuture;

use crate::runs::watchdog_ledger::{list_open_watchdog_leases, WatchdogLease};
use cairn_core_base::storage::{DbResult, LocalDb};

pub const DEFAULT_HEARTBEAT_GRACE_SECS: i64 = 90;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileScope<'a> {
    Periodic,
    Startup { current_boot_id: &'a str },
}

impl WatchdogRecovery for crate::orchestrator::Orchestrator {
    fn recover<'a>(
        &'a self,
        lease: &'a WatchdogLease,
    ) -> BoxFuture<'a, Result<RecoveryOutcome, String>> {
        Box::pin(async move {
            use crate::orchestrator::lifecycle::{
                recover_provider_watchdog_at_deadline, ProviderWatchdogRecovery,
            };

            match recover_provider_watchdog_at_deadline(
                self,
                &lease.identity,
                chrono::Utc::now().timestamp(),
                Some(lease.phase_deadline_at),
            )? {
                ProviderWatchdogRecovery::LostClaim => Ok(RecoveryOutcome::LostClaim),
                ProviderWatchdogRecovery::PreservedUncertain { reason } => {
                    Ok(RecoveryOutcome::PreservedUncertain { reason })
                }
                ProviderWatchdogRecovery::Recovered { reason, successor } => {
                    Ok(RecoveryOutcome::Recovered { reason, successor })
                }
                ProviderWatchdogRecovery::Queued { reason, successor } => {
                    Ok(RecoveryOutcome::Queued { reason, successor })
                }
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecoveryOutcome {
    LostClaim,
    PreservedUncertain {
        reason: String,
    },
    Recovered {
        reason: String,
        successor: Option<(String, String)>,
    },
    Queued {
        reason: String,
        successor: (String, String),
    },
}

#[allow(clippy::double_must_use)]
pub trait WatchdogRecovery: Send + Sync {
    fn recover<'a>(
        &'a self,
        lease: &'a WatchdogLease,
    ) -> BoxFuture<'a, Result<RecoveryOutcome, String>>;
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileReport {
    pub inspected: usize,
    pub ambiguous_clock: usize,
    pub claimed: usize,
    pub lost_claim: usize,
    pub recovered: usize,
    pub recovery_failed: usize,
}

// WHY: Transport readiness can admit current-boot work before startup maintenance.
// Startup therefore excludes current-boot leases. A backward clock defers recovery
// until it catches up to the timestamps already recorded on the lease.
pub async fn reconcile_watchdog_leases(
    db: &LocalDb,
    scope: ReconcileScope<'_>,
    now: i64,
    heartbeat_grace_secs: i64,
    recovery: &dyn WatchdogRecovery,
) -> DbResult<ReconcileReport> {
    let leases = list_open_watchdog_leases(db).await?;
    let mut report = ReconcileReport::default();
    for lease in leases {
        if matches!(scope, ReconcileScope::Startup { current_boot_id } if lease.runner_boot_id == current_boot_id)
        {
            continue;
        }
        report.inspected += 1;

        let latest_observation = lease
            .armed_at
            .max(lease.updated_at)
            .max(lease.last_provider_progress_at)
            .max(lease.last_worker_heartbeat_at);
        if now < latest_observation {
            report.ambiguous_clock += 1;
            log::warn!(
                "watchdog reconciler: wall clock moved behind durable lease observations; deferring run {} generation {}",
                lease.identity.run_id,
                lease.identity.generation
            );
            continue;
        }
        if now < lease.phase_deadline_at
            || now.saturating_sub(lease.last_worker_heartbeat_at) <= heartbeat_grace_secs
        {
            continue;
        }

        match recovery.recover(&lease).await {
            Ok(RecoveryOutcome::LostClaim) => {
                report.lost_claim += 1;
                log::info!(
                    "watchdog reconciler: recovery claim lost for run {} generation {}",
                    lease.identity.run_id,
                    lease.identity.generation
                );
            }
            Ok(RecoveryOutcome::PreservedUncertain { reason }) => {
                report.claimed += 1;
                report.recovery_failed += 1;
                log::warn!(
                    "watchdog reconciler: recovery preserved uncertain provider turn for run {} generation {}: {}",
                    lease.identity.run_id,
                    lease.identity.generation,
                    reason
                );
            }
            Ok(RecoveryOutcome::Recovered { .. }) => {
                report.claimed += 1;
                report.recovered += 1;
            }
            Ok(RecoveryOutcome::Queued { .. }) => {
                // WHY: Ordinary successor admission, not the sweep, closes the durable claim.
                report.claimed += 1;
            }
            Err(error) => {
                log::error!(
                    "watchdog reconciler: recovery failed for run {} generation {}: {}",
                    lease.identity.run_id,
                    lease.identity.generation,
                    error
                );
                report.recovery_failed += 1;
            }
        }
    }
    Ok(report)
}
