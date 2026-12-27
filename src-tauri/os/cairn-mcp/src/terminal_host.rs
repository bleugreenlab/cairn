use cairn_common::executor_protocol::{
    PersistentCellState, ResidencyFailureKind, ResidencyFence, ResidencyHolder, ResidencyOperation,
    ResidencyResult, ResidentProcessStatus,
};
use cairn_core::execution::terminal_recovery_clock::{
    start_owner_recovery_clock, terminal_owner_recovery_duration,
    terminal_owner_recovery_window_elapsed,
};
use cairn_core::execution::terminal_slug::slugify;
use cairn_core::internal::fleet::ResidencyRoutesFleetExt as _;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::db::DbState;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_fleet::drain_projection::SnapshotReceipt;
use cairn_session::terminals::clear_unadvertised_exited_terminal_lease_bindings;
pub use cairn_session::terminals::{mark_terminal_recovering, TerminalRecovery};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PtyCommandSnapshot {
    busy: bool,
    exit_code: Option<i32>,
    duration_ms: Option<u64>,
}

pub(crate) fn emit_terminal_change(orch: &Orchestrator, action: &str) {
    let _ = orch.services.emitter.emit(
        "db-change",
        serde_json::json!({"table": "job_terminals", "action": action}),
    );
}

const RUNNER_RESTART_EXIT_REASON: &str =
    "the runner restarted and this terminal did not survive it";

pub async fn prepare_terminal_recovery(orch: &Orchestrator) -> Result<u64, String> {
    let sessions: HashSet<String> = orch
        .pty_state
        .sessions
        .lock()
        .map_err(|error| error.to_string())?
        .keys()
        .cloned()
        .collect();
    let updated = orch
        .db
        .local
        .write(|conn| {
            let sessions = sessions.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, session_id, residency_holder FROM job_terminals
                     WHERE status IN ('running', 'recovering')",
                        (),
                    )
                    .await?;
                let mut local_orphans = Vec::new();
                let mut resident_orphans = Vec::new();
                while let Some(row) = rows.next().await? {
                    let id = row.text(0)?;
                    if !sessions.contains(&row.text(1)?) {
                        if row.opt_text(2)?.is_some() {
                            resident_orphans.push(id);
                        } else {
                            local_orphans.push(id);
                        }
                    }
                }
                drop(rows);
                let mut updated = 0;
                let now = chrono::Utc::now().timestamp();
                for id in local_orphans {
                    updated += conn
                        .execute(
                            "UPDATE job_terminals
                     SET status = 'exited', exited_at = COALESCE(exited_at, ?2),
                         exit_reason = COALESCE(exit_reason, ?3)
                     WHERE id = ?1 AND status IN ('running', 'recovering')",
                            params![id.as_str(), now, RUNNER_RESTART_EXIT_REASON],
                        )
                        .await?;
                }
                for id in resident_orphans {
                    updated += conn.execute(
                    "UPDATE job_terminals SET status = 'recovering', lost_at = COALESCE(lost_at, ?2)
                     WHERE id = ?1 AND status = 'running'",
                    params![id.as_str(), now],
                ).await?;
                }
                Ok(updated)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if updated > 0 {
        emit_terminal_change(orch, "update");
    }
    crate::terminal::reconcile_exited_terminal_wakes(orch, None).await?;
    Ok(updated)
}

#[derive(Clone)]
struct RecoverableTerminal {
    id: String,
    session_id: String,
    status: String,
    residency_holder: String,
    incarnation_id: String,
    cell_epoch: u64,
    transition_started_at: Option<i64>,
    process_generation: u64,
}

async fn recoverable_terminals(db: &LocalDb) -> DbResult<Vec<RecoverableTerminal>> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, session_id, status, residency_holder, residency_incarnation_id, cell_epoch, exited_at,
                            process_generation
             FROM job_terminals
             WHERE status IN ('recovering', 'closing') AND residency_holder IS NOT NULL",
                    (),
                )
                .await?;
            let mut terminals = Vec::new();
            while let Some(row) = rows.next().await? {
                terminals.push(RecoverableTerminal {
                    id: row.text(0)?,
                    session_id: row.text(1)?,
                    status: row.text(2)?,
                    residency_holder: row.text(3)?,
                    incarnation_id: row.text(4)?,
                    cell_epoch: row.i64(5)? as u64,
                    transition_started_at: row.opt_i64(6)?,
                    process_generation: row.opt_i64(7)?.unwrap_or(0) as u64,
                });
            }
            Ok(terminals)
        })
    })
    .await
}

async fn delete_closing_terminal(db: &LocalDb, terminal: &RecoverableTerminal) -> DbResult<bool> {
    let terminal = terminal.clone();
    db.write(|conn| {
        let terminal = terminal.clone();
        Box::pin(async move {
            Ok(conn
                .execute(
                    "DELETE FROM job_terminals
             WHERE id = ?1 AND status = 'closing' AND residency_holder = ?2
               AND residency_incarnation_id = ?3 AND cell_epoch = ?4",
                    params![
                        terminal.id,
                        terminal.residency_holder,
                        terminal.incarnation_id,
                        terminal.cell_epoch as i64
                    ],
                )
                .await?
                > 0)
        })
    })
    .await
}

pub async fn reconcile_terminal_lifecycle(orch: &Orchestrator) -> Result<u64, String> {
    reconcile_terminal_lifecycle_with(orch, terminal_owner_recovery_window_elapsed()).await
}

fn owner_recovery_window_reason() -> String {
    format!(
        "lost: no executor re-advertised this terminal's environment within the {}-minute owner-recovery window after the runner restarted",
        terminal_owner_recovery_duration().as_secs() / 60
    )
}

pub(crate) async fn reconcile_terminal_lifecycle_with(
    orch: &Orchestrator,
    window_elapsed: bool,
) -> Result<u64, String> {
    cairn_core::execution::teardown::reconcile_resolved_resources(orch).await;
    let rows = recoverable_terminals(&orch.db.local)
        .await
        .map_err(|error| error.to_string())?;
    let snapshot = orch.fleet.snapshot();
    let mut changed = 0;
    let captures = orch
        .db
        .local
        .query_all(
            "SELECT DISTINCT t.session_id FROM job_terminals t
         JOIN execution_outputs o ON o.terminal_id=t.id
         WHERE t.status='exited' AND o.capture='capturing'",
            (),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    for session in captures {
        match crate::terminal::finalize_exited_terminal_capture(orch, &session).await {
            Ok(_) => changed += 1,
            Err(error) => log::warn!("Terminal capture cleanup pending for {session}: {error}"),
        }
    }
    for row in rows {
        let advertised = snapshot.cells.iter().find_map(|cell| {
            let residency = cell.residency.as_ref()?;
            (residency.holder.storage_key() == row.residency_holder
                && residency.incarnation_id == row.incarnation_id
                && cell.cell_epoch == row.cell_epoch)
                .then(|| {
                    (
                        ResidencyFence {
                            holder: residency.holder.clone(),
                            incarnation_id: row.incarnation_id.clone(),
                            cell_epoch: row.cell_epoch,
                        },
                        residency.last_heartbeat_unix_ms,
                    )
                })
        });
        let fence = advertised.as_ref().map(|(fence, _)| fence.clone());
        if row.status == "recovering" {
            if let Some((fence, last_heartbeat_unix_ms)) = advertised {
                lower_lost_at_to_heartbeat(&orch.db.local, &row.id, last_heartbeat_unix_ms)
                    .await
                    .map_err(|error| error.to_string())?;
                match crate::terminal::restart_residency_terminals(orch, fence, window_elapsed)
                    .await
                {
                    Ok(_) => changed += 1,
                    Err(error) => {
                        tracing::warn!(terminal_id = %row.id, %error, "terminal recovery retry failed")
                    }
                }
                continue;
            }
            let reason = if window_elapsed {
                Some(owner_recovery_window_reason())
            } else {
                superseded_fence_loss(orch, &row, &snapshot.cells)
                    .await
                    .map(|loss| loss.reason())
            };
            let Some(reason) = reason else {
                continue;
            };
            match crate::terminal::settle_recovering_terminal(orch, &row.id, &reason).await {
                Ok(true) => {
                    changed += 1;
                    tracing::info!(terminal_id = %row.id, %reason, "settled a recovering terminal as lost");
                }
                Ok(false) => {}
                Err(error) => {
                    tracing::warn!(terminal_id = %row.id, %error, "could not settle a recovering terminal")
                }
            }
        } else if let Some(_fence) = fence {
            match crate::terminal::release_terminal_by_session(orch, &row.session_id).await {
                Ok(()) => {
                    if delete_closing_terminal(&orch.db.local, &row)
                        .await
                        .map_err(|e| e.to_string())?
                    {
                        changed += 1;
                    }
                }
                Err(error) => {
                    tracing::warn!(terminal_id = %row.id, %error, "terminal close retry failed")
                }
            }
        } else if row.transition_started_at.is_some_and(|started| {
            chrono::Utc::now().timestamp().saturating_sub(started)
                >= terminal_owner_recovery_duration().as_secs() as i64
        }) && delete_closing_terminal(&orch.db.local, &row)
            .await
            .map_err(|e| e.to_string())?
        {
            changed += 1;
        }
    }
    if changed > 0 {
        emit_terminal_change(orch, "update");
        crate::terminal::reconcile_exited_terminal_wakes(orch, None).await?;
    }
    Ok(changed)
}

async fn lower_lost_at_to_heartbeat(
    db: &LocalDb,
    terminal_id: &str,
    last_heartbeat_unix_ms: u64,
) -> DbResult<()> {
    if last_heartbeat_unix_ms == 0 {
        return Ok(());
    }
    let heartbeat = (last_heartbeat_unix_ms / 1000) as i64;
    db.execute(
        "UPDATE job_terminals SET lost_at = ?2
         WHERE id = ?1 AND status = 'recovering' AND (lost_at IS NULL OR lost_at > ?2)",
        params![terminal_id.to_string(), heartbeat],
    )
    .await
    .map(|_| ())
}

async fn superseded_fence_loss(
    orch: &Orchestrator,
    row: &RecoverableTerminal,
    cells: &[PersistentCellState],
) -> Option<ProcessLoss> {
    let binding = ResidentTerminalBinding {
        id: row.id.clone(),
        session_id: row.session_id.clone(),
        holder: row.residency_holder.clone(),
        incarnation_id: row.incarnation_id.clone(),
        cell_epoch: row.cell_epoch,
        process_generation: row.process_generation,
    };
    let suspected = match judge_terminal_process(&binding, cells, true) {
        TerminalLiveness::Lost(
            loss @ (ProcessLoss::EpochAdvanced { .. } | ProcessLoss::EnvironmentReplaced { .. }),
        ) => loss,
        _ => return None,
    };
    let holder = ResidencyHolder::parse_storage_key(&row.residency_holder)?;
    let answer = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Renew {
                fence: ResidencyFence {
                    holder,
                    incarnation_id: row.incarnation_id.clone(),
                    cell_epoch: row.cell_epoch,
                },
            },
        )
        .await;
    match confirm_suspected_loss(&binding, &suspected, &answer)? {
        loss @ (ProcessLoss::EpochAdvanced { .. } | ProcessLoss::EnvironmentReplaced { .. }) => {
            Some(loss)
        }
        _ => None,
    }
}

pub fn schedule_terminal_lifecycle_recovery(orch: Orchestrator) {
    start_owner_recovery_clock();
    cairn_core::execution::resolution_cleanups::observe_job_residencies(&orch);
    cairn_core::internal::orchestrator::base_advance::observe_home_grants(&orch);
    cairn_common::task::spawn(async move {
        let mut liveness = ProcessLossWatch::default();
        loop {
            if let Err(error) = reconcile_terminal_lifecycle(&orch).await {
                tracing::warn!(%error, "terminal lifecycle reconciliation failed");
            }
            if let Err(error) = reconcile_running_terminal_liveness(&orch, &mut liveness).await {
                tracing::warn!(%error, "terminal liveness reconciliation failed");
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ProcessLoss {
    EpochAdvanced {
        executor: String,
        from: u64,
        to: u64,
    },
    EnvironmentReplaced {
        executor: String,
    },
    GenerationSuperseded {
        executor: String,
        from: u64,
        to: u64,
    },
    ProcessAbsent {
        executor: String,
    },
    EnvironmentRetired {
        executor: String,
        diagnostic: String,
    },
    ExitUndelivered {
        executor: String,
        exit_code: Option<i32>,
    },
    LeaseGone {
        executor: Option<String>,
    },
}

impl ProcessLoss {
    pub(crate) fn reason(&self) -> String {
        match self {
            Self::EpochAdvanced { executor, from, to } => format!(
                "process lost: executor {executor} restarted or re-leased this terminal's \
                 environment (cell epoch {from} became {to}), and no process survives that"
            ),
            Self::EnvironmentReplaced { executor } => format!(
                "process lost: this terminal's environment on executor {executor} was \
                 released and replaced"
            ),
            Self::GenerationSuperseded { executor, from, to } => format!(
                "process lost: executor {executor} replaced this terminal's process \
                 (generation {from} became {to})"
            ),
            Self::ProcessAbsent { executor } => {
                format!(
                    "process lost: executor {executor} no longer reports this terminal's process"
                )
            }
            Self::EnvironmentRetired {
                executor,
                diagnostic,
            } => format!(
                "process lost: executor {executor} retired this terminal's environment: \
                 {diagnostic}"
            ),
            Self::ExitUndelivered {
                executor,
                exit_code,
            } => {
                let code = exit_code
                    .map(|code| format!(" with exit code {code}"))
                    .unwrap_or_default();
                format!(
                    "process lost: executor {executor} reports this terminal's process ended{code}, \
                     but its exit never reached Cairn"
                )
            }
            Self::LeaseGone {
                executor: Some(executor),
            } => format!(
                "process lost: executor {executor} no longer holds this terminal's environment"
            ),
            Self::LeaseGone { executor: None } => {
                "process lost: no executor holds this terminal's environment any more".into()
            }
        }
    }

    pub(crate) fn exit_code(&self) -> Option<i32> {
        match self {
            Self::ExitUndelivered { exit_code, .. } => *exit_code,
            _ => None,
        }
    }

    fn executor(&self) -> Option<&str> {
        match self {
            Self::EpochAdvanced { executor, .. }
            | Self::EnvironmentReplaced { executor }
            | Self::GenerationSuperseded { executor, .. }
            | Self::ProcessAbsent { executor }
            | Self::EnvironmentRetired { executor, .. }
            | Self::ExitUndelivered { executor, .. } => Some(executor),
            Self::LeaseGone { executor } => executor.as_deref(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TerminalLiveness {
    Alive,
    Unknown,
    Lost(ProcessLoss),
}

#[derive(Debug, Clone)]
pub(crate) struct ResidentTerminalBinding {
    pub(crate) id: String,
    pub(crate) session_id: String,
    pub(crate) holder: String,
    pub(crate) incarnation_id: String,
    pub(crate) cell_epoch: u64,
    pub(crate) process_generation: u64,
}

fn cell_executor_name(cell: &PersistentCellState) -> String {
    cell.executor_display_name
        .clone()
        .unwrap_or_else(|| cell.executor_id.clone())
}

pub(crate) fn judge_terminal_process(
    terminal: &ResidentTerminalBinding,
    cells: &[PersistentCellState],
    holder_routed: bool,
) -> TerminalLiveness {
    let held: Vec<(&PersistentCellState, &str)> = cells
        .iter()
        .filter_map(|cell| {
            let residency = cell.residency.as_ref()?;
            (residency.holder.storage_key() == terminal.holder)
                .then_some((cell, residency.incarnation_id.as_str()))
        })
        .collect();

    if let Some((cell, _)) = held.iter().find(|(cell, incarnation)| {
        *incarnation == terminal.incarnation_id && cell.cell_epoch == terminal.cell_epoch
    }) {
        let executor = cell_executor_name(cell);
        let retired = |executor: String| {
            cell.residency
                .as_ref()
                .and_then(|residency| residency.retirement.clone())
                .map(|diagnostic| {
                    TerminalLiveness::Lost(ProcessLoss::EnvironmentRetired {
                        executor,
                        diagnostic,
                    })
                })
        };
        let Some(process) = cell.occupancy.processes.get(&terminal.session_id) else {
            return retired(executor.clone()).unwrap_or(TerminalLiveness::Lost(
                ProcessLoss::ProcessAbsent { executor },
            ));
        };
        if process.generation > terminal.process_generation {
            return TerminalLiveness::Lost(ProcessLoss::GenerationSuperseded {
                executor,
                from: terminal.process_generation,
                to: process.generation,
            });
        }
        if process.generation < terminal.process_generation {
            return TerminalLiveness::Unknown;
        }
        return match &process.status {
            ResidentProcessStatus::Starting | ResidentProcessStatus::Running { .. } => {
                retired(executor).unwrap_or(TerminalLiveness::Alive)
            }
            ResidentProcessStatus::Exited {
                executor_lost: true,
                ..
            } => retired(executor).unwrap_or(TerminalLiveness::Unknown),
            ResidentProcessStatus::Exited { exit_code, .. } => {
                TerminalLiveness::Lost(ProcessLoss::ExitUndelivered {
                    executor,
                    exit_code: *exit_code,
                })
            }
            ResidentProcessStatus::Stopped => {
                TerminalLiveness::Lost(ProcessLoss::ExitUndelivered {
                    executor,
                    exit_code: None,
                })
            }
        };
    }

    if let Some((cell, _)) = held.iter().find(|(cell, incarnation)| {
        *incarnation == terminal.incarnation_id && cell.cell_epoch > terminal.cell_epoch
    }) {
        return TerminalLiveness::Lost(ProcessLoss::EpochAdvanced {
            executor: cell_executor_name(cell),
            from: terminal.cell_epoch,
            to: cell.cell_epoch,
        });
    }

    if let Some((cell, _)) = held
        .iter()
        .find(|(_, incarnation)| *incarnation != terminal.incarnation_id)
    {
        return TerminalLiveness::Lost(ProcessLoss::EnvironmentReplaced {
            executor: cell_executor_name(cell),
        });
    }

    if held.is_empty() && !holder_routed {
        return TerminalLiveness::Lost(ProcessLoss::LeaseGone { executor: None });
    }
    TerminalLiveness::Unknown
}

pub(crate) fn confirm_suspected_loss(
    terminal: &ResidentTerminalBinding,
    suspected: &ProcessLoss,
    answer: &ResidencyResult,
) -> Option<ProcessLoss> {
    match answer {
        ResidencyResult::State { cell } => {
            // WHY: an executor's state answer omits its machine name, so the suspected one is
            // kept and the verdict still says where the process was.
            let mut cell = cell.clone();
            if cell.executor_display_name.is_none() && cell.executor_id.is_empty() {
                cell.executor_display_name = suspected.executor().map(ToOwned::to_owned);
            }
            match judge_terminal_process(terminal, std::slice::from_ref(&cell), true) {
                TerminalLiveness::Lost(loss) => Some(loss),
                TerminalLiveness::Alive | TerminalLiveness::Unknown => None,
            }
        }
        ResidencyResult::Failed {
            kind: ResidencyFailureKind::StaleEpoch,
            ..
        } => Some(match suspected {
            ProcessLoss::EpochAdvanced { .. } | ProcessLoss::EnvironmentReplaced { .. } => {
                suspected.clone()
            }
            other => ProcessLoss::EnvironmentReplaced {
                executor: other.executor().unwrap_or("unknown").to_string(),
            },
        }),
        ResidencyResult::Failed {
            kind: ResidencyFailureKind::NotFound,
            ..
        } => Some(match suspected {
            ProcessLoss::EnvironmentRetired { .. } => suspected.clone(),
            _ => ProcessLoss::LeaseGone {
                executor: suspected.executor().map(ToOwned::to_owned),
            },
        }),
        ResidencyResult::Failed {
            kind: ResidencyFailureKind::InvalidState,
            ..
        } if matches!(suspected, ProcessLoss::EnvironmentRetired { .. }) => Some(suspected.clone()),
        _ => None,
    }
}

#[derive(Debug, Default)]
pub(crate) struct ProcessLossWatch {
    unroutable_since: HashMap<String, HashMap<String, SnapshotReceipt>>,
}

impl ProcessLossWatch {
    const FRESH_SNAPSHOTS: u64 = 2;

    pub(crate) fn unroutable_loss_confirmed(
        &mut self,
        terminal_id: &str,
        receipts: &HashMap<String, SnapshotReceipt>,
    ) -> bool {
        let Some(baseline) = self.unroutable_since.get(terminal_id) else {
            self.unroutable_since
                .insert(terminal_id.to_string(), receipts.clone());
            return false;
        };
        !receipts.is_empty()
            && receipts.iter().all(|(executor, now)| {
                let delivered = match baseline.get(executor) {
                    Some(then) if then.generation == now.generation => {
                        now.received.saturating_sub(then.received)
                    }
                    _ => now.received,
                };
                delivered >= Self::FRESH_SNAPSHOTS
            })
    }

    pub(crate) fn clear(&mut self, terminal_id: &str) {
        self.unroutable_since.remove(terminal_id);
    }

    fn retain_running(&mut self, running: &HashSet<&str>) {
        self.unroutable_since
            .retain(|id, _| running.contains(id.as_str()));
    }
}

async fn running_resident_terminals(db: &LocalDb) -> DbResult<Vec<ResidentTerminalBinding>> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT id, session_id, residency_holder, residency_incarnation_id, cell_epoch,
                            process_generation
                     FROM job_terminals
                     WHERE status = 'running' AND residency_holder IS NOT NULL
                       AND residency_incarnation_id IS NOT NULL AND cell_epoch IS NOT NULL
                       AND process_generation IS NOT NULL",
                    (),
                )
                .await?;
            let mut terminals = Vec::new();
            while let Some(row) = rows.next().await? {
                terminals.push(ResidentTerminalBinding {
                    id: row.text(0)?,
                    session_id: row.text(1)?,
                    holder: row.text(2)?,
                    incarnation_id: row.text(3)?,
                    cell_epoch: row.i64(4)? as u64,
                    process_generation: row.i64(5)? as u64,
                });
            }
            Ok(terminals)
        })
    })
    .await
}

pub(crate) async fn reconcile_running_terminal_liveness(
    orch: &Orchestrator,
    watch: &mut ProcessLossWatch,
) -> Result<u64, String> {
    let terminals = running_resident_terminals(&orch.db.local)
        .await
        .map_err(|error| error.to_string())?;
    watch.retain_running(&terminals.iter().map(|t| t.id.as_str()).collect());
    if terminals.is_empty() {
        return Ok(0);
    }
    let cells = orch.fleet.snapshot().cells;
    let mut settled = 0;
    for terminal in terminals {
        let holder = ResidencyHolder::parse_storage_key(&terminal.holder);
        let holder_routed = holder
            .as_ref()
            .is_none_or(|holder| orch.fleet.residency_route_executor(holder).is_some());
        let confirmed = match judge_terminal_process(&terminal, &cells, holder_routed) {
            TerminalLiveness::Alive | TerminalLiveness::Unknown => {
                watch.clear(&terminal.id);
                None
            }
            TerminalLiveness::Lost(loss @ ProcessLoss::LeaseGone { executor: None }) => watch
                .unroutable_loss_confirmed(&terminal.id, &orch.fleet.snapshot_receipts())
                .then_some(loss),
            TerminalLiveness::Lost(suspected) => {
                watch.clear(&terminal.id);
                let Some(holder) = holder else {
                    continue;
                };
                let answer = orch
                    .fleet
                    .operate_residency(
                        orch.residency_ports().as_ref(),
                        ResidencyOperation::Renew {
                            fence: ResidencyFence {
                                holder,
                                incarnation_id: terminal.incarnation_id.clone(),
                                cell_epoch: terminal.cell_epoch,
                            },
                        },
                    )
                    .await;
                confirm_suspected_loss(&terminal, &suspected, &answer)
            }
        };
        let Some(loss) = confirmed else {
            continue;
        };
        let reason = loss.reason();
        match crate::terminal::settle_lost_terminal(
            orch,
            &terminal.session_id,
            loss.exit_code(),
            &reason,
        )
        .await
        {
            Ok(true) => {
                settled += 1;
                watch.clear(&terminal.id);
                tracing::warn!(terminal_id = %terminal.id, %reason, "settled a running terminal whose process is gone");
            }
            Ok(false) => {}
            Err(error) => {
                tracing::warn!(terminal_id = %terminal.id, %error, "could not settle a terminal whose process is gone");
            }
        }
    }
    Ok(settled)
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::storage::SearchIndex;

    async fn seeded_lease_db(name: &str) -> LocalDb {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        db.execute_script(
            "INSERT INTO job_terminals
                 (id, session_id, command, status, created_at, slug,
                  residency_holder, residency_incarnation_id, cell_epoch, process_generation)
             VALUES
                 ('exited', 's-exited', 'true', 'exited', 1, 'exited', 'lease-exited', 'inc-exited', 1, 4),
                 ('running', 's-running', 'true', 'running', 1, 'running', 'lease-running', 'inc-running', 2, 5);",
        )
        .await
        .unwrap();
        db
    }

    async fn active_terminal_db() -> DbState {
        let local =
            Arc::new(cairn_core_base::storage::migrated_test_db("terminal-host-active.db").await);
        local
            .execute_script(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
                 INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p', 'w', 'P', 'p', '/tmp', 1, 1);
                 INSERT INTO issues(id, project_id, number, title, status, progress, attention, created_at, updated_at) VALUES('i', 'p', 1, 'I', 'active', 'active', 'none', 1, 1);
                 INSERT INTO jobs(id, project_id, issue_id, status, current_session_id, created_at, updated_at) VALUES('j', 'p', 'i', 'running', 'job-session', 1, 1);
                 INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at) VALUES('t', 'p', 'thread-ux', 'active', 'none', 1, 1);
                 INSERT INTO jobs(id, project_id, thread_id, status, uri_segment, node_name, created_at, updated_at) VALUES('t-job', 'p', 't', 'idle', 'thread', 'Thread', 1, 1);
                 INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug) VALUES('thread-terminal', 't-job', 'thread-session', 'thread command', 'running', 10, 'thread-term');
                 INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug) VALUES('job-terminal', 'j', 'job-session', 'job command', 'running', 20, 'job');
                 INSERT INTO job_terminals(id, project_id, session_id, command, status, created_at, slug) VALUES('project-terminal', 'p', 'project-session', 'project command', 'running', 30, 'project');",
            )
            .await
            .unwrap();
        let index =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        DbState::new(local, index)
    }

    fn fixture_pty(id: &str, job_id: &str, generation: u64) -> LivePty {
        use cairn_core_base::services::{
            LeaseTerminalBinding, OutputRing, PtySession, RemoteTerminalChild,
        };
        use std::sync::Mutex;
        Arc::new(Mutex::new(PtySession {
            master: None,
            writer: None,
            child: Box::new(RemoteTerminalChild),
            lease: Some(LeaseTerminalBinding {
                fence: ResidencyFence {
                    holder: ResidencyHolder::Job {
                        job_id: job_id.into(),
                    },
                    incarnation_id: "fixture-incarnation".into(),
                    cell_epoch: 2,
                },
                process_key: id.into(),
                process_generation: generation,
            }),
            output_buffer: Some(Arc::new(Mutex::new(OutputRing::default()))),
            is_agent_spawned: true,
            last_output_at: None,
            command_state: None,
            output_watchers: None,
            output_log: None,
        }))
    }

    #[tokio::test]
    async fn enrolled_job_pty_reads_only_matching_live_job_leases_in_one_project() {
        let db = active_terminal_db().await;
        db.local.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES('other', 'w', 'Other', 'other', '/tmp/other', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES('other-job', 'other', 'running', 1, 1);
             INSERT INTO job_terminals(id, job_id, session_id, command, status, created_at, slug)
             VALUES('other-terminal', 'other-job', 'other-session', 'true', 'running', 1, 'other');
             UPDATE job_terminals SET residency_holder = 'job:' || job_id,
                    residency_incarnation_id = 'fixture-incarnation',
                    cell_epoch = 2, process_generation = 4 WHERE job_id IS NOT NULL;",
        ).await.unwrap();
        let pty = cairn_core_base::services::PtyState::default();
        pty.sessions.lock().unwrap().extend([
            ("job-session".into(), fixture_pty("job-session", "j", 4)),
            (
                "thread-session".into(),
                fixture_pty("thread-session", "t-job", 4),
            ),
            (
                "other-session".into(),
                fixture_pty("other-session", "other-job", 4),
            ),
            (
                "desktop-session".into(),
                fixture_pty("desktop-session", "j", 4),
            ),
            (
                "project-session".into(),
                fixture_pty("project-session", "j", 4),
            ),
        ]);

        let resolve = |ids: &[&str]| {
            let ids = ids.iter().map(|id| (*id).to_owned()).collect::<Vec<_>>();
            let db = &db.local;
            let pty = &pty;
            async move { job_pty_read_in(db, pty, &ids).await }
        };
        let read = resolve(&["job-session", "thread-session"]).await.unwrap();
        assert_eq!(read.project_id(), "p");
        assert_eq!(read.command_states().unwrap().len(), 2);
        for invalid in [
            &[][..],
            &["missing-session"][..],
            &["desktop-session"][..],
            &["project-session"][..],
            &["job-session", "other-session"][..],
        ] {
            assert!(resolve(invalid).await.is_err(), "{invalid:?}");
        }

        let pinned = resolve(&["job-session"]).await.unwrap();
        let original_buffer = pinned
            .single()
            .unwrap()
            .lock()
            .unwrap()
            .output_buffer
            .clone()
            .unwrap();
        original_buffer.lock().unwrap().push(b"original output");
        let replacement = fixture_pty("job-session", "j", 5);
        pty.sessions
            .lock()
            .unwrap()
            .insert("job-session".into(), replacement);
        assert!(resolve(&["job-session"]).await.is_err());
        assert_eq!(pinned.buffer().unwrap(), "original output");
    }

    #[test]
    fn enrolled_pty_buffer_and_tail_never_return_a_registered_fixture_secret() {
        use cairn_common::security::{
            registry, SecretCategory, SecretId, SecretMaterial, REDACTED,
        };
        const FIXTURE: &str = "Q7n3-PtyFixture-9A2pw5";
        let _guard = registry()
            .register(
                SecretId::new("enrolled-pty-fixture"),
                SecretCategory::CallbackCredential,
                "enrolled PTY fixture",
                SecretMaterial::from_string(FIXTURE.into()),
            )
            .unwrap();
        let session = fixture_pty("fixture", "j", 4);
        let output = session.lock().unwrap().output_buffer.clone().unwrap();
        let read = JobPtyRead {
            project_id: "p".into(),
            sessions: vec![("fixture".into(), session)],
        };

        output.lock().unwrap().push(b"before ");
        output.lock().unwrap().push(&FIXTURE.as_bytes()[..8]);
        let first = read.tail(None, None).unwrap();
        assert_eq!(first["data"], "before ");
        assert_eq!(first["cursor"], 7);

        output.lock().unwrap().push(&FIXTURE.as_bytes()[8..]);
        output.lock().unwrap().push(b" after");
        let expected = format!("before {REDACTED} after");
        assert_eq!(read.buffer().unwrap(), expected);
        let generation = first["generation"].as_str();
        for cursor in 7..(7 + FIXTURE.len() as u64) {
            let tail = read.tail(Some(cursor), generation).unwrap();
            assert_eq!(tail["data"], expected);
            assert_eq!(tail["reset"], true);
        }
    }

    #[tokio::test]
    async fn startup_cleanup_clears_only_exited_terminal_fences() {
        let db = seeded_lease_db("terminal-host-startup-cleanup.db").await;
        let advertised = HashSet::from([("lease-exited".to_string(), "inc-exited".to_string(), 1)]);
        assert_eq!(
            clear_unadvertised_exited_terminal_lease_bindings(&db, &advertised)
                .await
                .unwrap(),
            0
        );

        assert_eq!(
            clear_unadvertised_exited_terminal_lease_bindings(&db, &HashSet::new())
                .await
                .unwrap(),
            1
        );

        let exited: (String, Option<String>) = db
            .query_one(
                "SELECT status, residency_holder FROM job_terminals WHERE id = 'exited'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        let running: (String, Option<String>) = db
            .query_one(
                "SELECT status, residency_holder FROM job_terminals WHERE id = 'running'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(exited, ("exited".to_string(), None));
        assert_eq!(
            running,
            ("running".to_string(), Some("lease-running".to_string()))
        );
    }

    #[tokio::test]
    async fn fencing_into_recovery_stamps_the_moment_of_loss_once() {
        let db = Arc::new(seeded_lease_db("terminal-host-lost-at.db").await);
        let lost_at = |db: Arc<LocalDb>| async move {
            db.query_one(
                "SELECT lost_at FROM job_terminals WHERE id = 'running'",
                (),
                |row| row.opt_i64(0),
            )
            .await
            .unwrap()
        };
        assert_eq!(lost_at(db.clone()).await, None);
        mark_terminal_recovering(db.clone(), "s-running".into())
            .await
            .unwrap();
        let first = lost_at(db.clone()).await.expect("recovery stamps lost_at");
        db.execute(
            "UPDATE job_terminals SET lost_at = 5 WHERE id = 'running'",
            (),
        )
        .await
        .unwrap();
        mark_terminal_recovering(db.clone(), "s-running".into())
            .await
            .unwrap();
        assert_eq!(
            lost_at(db.clone()).await,
            Some(5),
            "a second delivery never moves it"
        );
        assert!(first > 5);

        lower_lost_at_to_heartbeat(&db, "running", 9_000)
            .await
            .unwrap();
        assert_eq!(lost_at(db.clone()).await, Some(5));
        lower_lost_at_to_heartbeat(&db, "running", 3_000)
            .await
            .unwrap();
        assert_eq!(lost_at(db.clone()).await, Some(3));
    }

    #[tokio::test]
    async fn an_executor_loss_fences_a_running_terminal_into_recovery() {
        let db = Arc::new(seeded_lease_db("terminal-host-mark-recovering.db").await);

        assert_eq!(
            mark_terminal_recovering(db.clone(), "s-running".into())
                .await
                .unwrap(),
            TerminalRecovery::Fenced
        );
        assert_eq!(
            mark_terminal_recovering(db.clone(), "s-running".into())
                .await
                .unwrap(),
            TerminalRecovery::AlreadyRecovering
        );
        assert_eq!(
            mark_terminal_recovering(db.clone(), "s-exited".into())
                .await
                .unwrap(),
            TerminalRecovery::NotRecoverable
        );
        assert_eq!(
            mark_terminal_recovering(db.clone(), "s-absent".into())
                .await
                .unwrap(),
            TerminalRecovery::NotRecoverable
        );

        let (status, holder): (String, Option<String>) = db
            .query_one(
                "SELECT status, residency_holder FROM job_terminals WHERE id = 'running'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(status, "recovering");
        assert_eq!(holder, Some("lease-running".to_string()));
    }

    #[tokio::test]
    async fn running_terminals_include_scope_creation_time_in_newest_first_order() {
        let db = active_terminal_db().await;

        let terminals = get_running_terminals(&db).await.unwrap();

        assert_eq!(terminals.len(), 3);
        assert_eq!(terminals[0].id, "project-terminal");
        assert_eq!(terminals[0].job_id, None);
        assert_eq!(terminals[0].created_at, 30);
        assert_eq!(terminals[1].id, "job-terminal");
        assert_eq!(terminals[1].job_id.as_deref(), Some("j"));
        assert_eq!(terminals[1].created_at, 20);
        assert_eq!(terminals[2].id, "thread-terminal");
        assert_eq!(terminals[2].created_at, 10);
    }

    #[tokio::test]
    async fn a_threads_running_terminal_is_listed_and_names_its_thread() {
        let db = active_terminal_db().await;

        let terminals = get_running_terminals(&db).await.unwrap();

        let thread = terminals
            .iter()
            .find(|terminal| terminal.id == "thread-terminal")
            .expect("a thread's running terminal belongs in the running listing");
        assert_eq!(thread.job_id.as_deref(), Some("t-job"));
        assert_eq!(thread.slug.as_deref(), Some("thread-term"));
        assert_eq!(thread.project_key, "p");
        assert_eq!(thread.project_id, "p");
        assert_eq!(thread.issue_id, None);
        assert_eq!(thread.issue_number, None);
        assert_eq!(thread.exec_seq, None);
        assert_eq!(thread.thread_name.as_deref(), Some("thread-ux"));

        let node = terminals
            .iter()
            .find(|terminal| terminal.id == "job-terminal")
            .expect("an issue node's terminal is still listed");
        assert_eq!(node.issue_number, Some(1));
        assert_eq!(node.thread_name, None);
    }

    #[tokio::test]
    async fn completed_producers_keep_pending_terminal_and_batch_cleanup_retryable() {
        use cairn_core::issues::status::SettlementOutcome;
        use cairn_core::transitions::Resolution;
        let root = tempfile::tempdir().unwrap();
        let db = cairn_core_base::storage::migrated_test_db("resource-settlement-retry.db").await;
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','',1,1);
             INSERT INTO issues(id,project_id,number,title,status,completed_at,created_at,updated_at)
               VALUES('i','p',1,'I','merged',100,1,100);
             INSERT INTO executions(id,recipe_id,project_id,issue_id,status,seq,started_at)
               VALUES('e','r','p','i','complete',1,1);
             INSERT INTO jobs(id,execution_id,project_id,issue_id,uri_segment,status,created_at,updated_at)
               VALUES('producer','e','p','i','builder','complete',1,1);
             INSERT INTO job_terminals(id,job_id,project_id,session_id,command,status,created_at,slug)
               VALUES('terminal','producer','p','session','sleep 100','running',1,'watch');
             INSERT INTO execution_outputs(id,terminal_id,job_id,project_id,slug,owner_uri,expiry_basis,created_at,updated_at)
               VALUES('output','terminal','producer','p','watch',
                      'cairn://p/p/1/1/builder/terminal/watch/output','resolution',1,1);
             INSERT INTO run_batch_detached(request_id,job_id,run_id,commits,holds_branch,state,reason,created_ms)
               VALUES('mutating','producer','run',1,1,'running','detached',1),
                     ('verdict-only','producer','run',0,0,'running','detached',1);
             CREATE TRIGGER retention_unavailable BEFORE UPDATE ON execution_outputs
               BEGIN SELECT RAISE(ABORT,'retention unavailable'); END;"
        ).await.unwrap();
        let search = std::sync::Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(root.path().join("search"))
                .unwrap(),
        );
        let orch = Orchestrator::builder(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(
                std::sync::Arc::new(db),
                search,
            )),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new().build(),
            ),
            root.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        orch.db
            .local
            .write(|conn| {
                Box::pin(async move {
                    cairn_core::execution::resolution_cleanups::record_issue(
                        conn,
                        "i",
                        Resolution::Merged,
                    )
                    .await
                })
            })
            .await
            .unwrap();
        let first = cairn_core::execution::teardown::settle_issue_resources(
            &orch,
            &orch.db.local,
            "i",
            Resolution::Merged,
        )
        .await;
        assert!(first.iter().any(|r| r
            .diagnostic
            .as_deref()
            .is_some_and(|d| d.contains("retention unavailable"))));
        for suffix in [
            "/terminal/watch",
            "/requests/mutating",
            "/requests/verdict-only",
        ] {
            let resource = first
                .iter()
                .find(|r| r.uri.ends_with(suffix))
                .expect(suffix);
            assert_eq!(resource.outcome, SettlementOutcome::CleanupPending);
        }
        let terminal = orch
            .db
            .local
            .query_one(
                "SELECT status,restart_policy,exit_reason FROM job_terminals WHERE id='terminal'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap();
        assert_eq!(
            terminal,
            (
                "running".into(),
                "never".into(),
                "issue resolved: merged".into()
            )
        );
        for request in ["mutating", "verdict-only"] {
            assert_eq!(
                orch.db
                    .local
                    .query_opt_text(
                        "SELECT state FROM run_batch_detached WHERE request_id=?1",
                        (request.to_string(),),
                    )
                    .await
                    .unwrap()
                    .as_deref(),
                Some("running"),
                "an absent executor is not death evidence for {request}"
            );
        }
        orch.db
            .local
            .execute_script("DROP TRIGGER retention_unavailable;")
            .await
            .unwrap();
        cairn_core::execution::teardown::reconcile_resolved_resources(&orch).await;
        let output = cairn_core_base::execution_outputs::load(&orch.db.local, "output")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(output.resolved_at, Some(100));
        assert_eq!(output.expires_at, Some(100 + 7 * 24 * 60 * 60));
        assert!(
            output.is_capturing(),
            "retry never fabricates an exit or output barrier"
        );
        orch.db
            .local
            .execute(
                "UPDATE job_terminals SET status='exited',exited_at=150 WHERE id='terminal'",
                (),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute_script(
                "CREATE TRIGGER capture_unavailable BEFORE UPDATE ON execution_outputs
             WHEN NEW.capture != OLD.capture
             BEGIN SELECT RAISE(ABORT,'capture unavailable'); END;",
            )
            .await
            .unwrap();
        let pending = cairn_core::execution::teardown::settle_issue_resources(
            &orch,
            &orch.db.local,
            "i",
            Resolution::Merged,
        )
        .await;
        let terminal = pending
            .iter()
            .find(|r| r.uri.ends_with("/terminal/watch"))
            .unwrap();
        assert_eq!(terminal.outcome, SettlementOutcome::CleanupPending);
        assert!(terminal
            .diagnostic
            .as_deref()
            .unwrap()
            .contains("capture unavailable"));
        assert!(
            cairn_core_base::execution_outputs::load(&orch.db.local, "output")
                .await
                .unwrap()
                .unwrap()
                .is_capturing()
        );
        orch.db
            .local
            .execute_script("DROP TRIGGER capture_unavailable;")
            .await
            .unwrap();
        orch.db.local.execute_script(
            "UPDATE issues SET status='active',resolution_generation=resolution_generation+1,
                 merged_at=NULL,completed_at=NULL WHERE id='i';
             INSERT INTO jobs(id,execution_id,project_id,issue_id,uri_segment,status,created_at,updated_at)
                 VALUES('fresh','e','p','i','fresh','pending',200,200);"
        ).await.unwrap();
        reconcile_terminal_lifecycle_with(&orch, false)
            .await
            .unwrap();
        assert_eq!(
            orch.db
                .local
                .query_opt_text("SELECT status FROM jobs WHERE id='fresh'", (),)
                .await
                .unwrap()
                .as_deref(),
            Some("pending"),
            "capture retry must not stop reopened work"
        );
        assert_eq!(
            orch.db
                .local
                .query_opt_text("SELECT status FROM issues WHERE id='i'", (),)
                .await
                .unwrap()
                .as_deref(),
            Some("active")
        );
        let capture = cairn_core_base::execution_outputs::load(&orch.db.local, "output")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            capture.capture, "incomplete",
            "a lost live capture must not become complete"
        );
        assert_eq!(capture.exit_code, None, "no synthetic exit code");
        assert_eq!(capture.exited_at, Some(150));
        crate::terminal::finalize_exited_terminal_capture(&orch, "session")
            .await
            .expect("capture finalization is idempotent");
        assert_eq!(
            cairn_core_base::execution_outputs::load(&orch.db.local, "output")
                .await
                .unwrap()
                .unwrap()
                .resolved_at,
            Some(100)
        );
    }
}

pub fn schedule_exited_terminal_lease_recovery(orch: Orchestrator) {
    let started = start_owner_recovery_clock();
    cairn_common::task::spawn(async move {
        let deadline = started + terminal_owner_recovery_duration();
        tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
        let advertised: HashSet<(String, String, u64)> = orch
            .fleet
            .snapshot()
            .cells
            .into_iter()
            .filter_map(|cell| {
                let residency = cell.residency.as_ref()?;
                Some((
                    residency.holder.storage_key(),
                    residency.incarnation_id.clone(),
                    cell.cell_epoch,
                ))
            })
            .collect();
        match clear_unadvertised_exited_terminal_lease_bindings(&orch.db.local, &advertised).await {
            Ok(count) if count > 0 => log::info!(
                "Cleared {count} terminal lease binding(s) after owner-recovery grace elapsed"
            ),
            Ok(_) => {}
            Err(error) => log::warn!("Could not clear terminal lease bindings: {error}"),
        }
    });
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct JobTerminal {
    id: String,
    job_id: Option<String>,
    project_id: Option<String>,
    run_id: Option<String>,
    session_id: String,
    command: String,
    title: Option<String>,
    description: Option<String>,
    status: String,
    exit_code: Option<i32>,
    created_at: i64,
    exited_at: Option<i64>,
    pub slug: Option<String>,
    residency_holder: Option<String>,
    residency_incarnation_id: Option<String>,
    cell_epoch: Option<u64>,
    process_generation: Option<u64>,
    lost_at: Option<i64>,
    restart_policy: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ActiveTerminal {
    id: String,
    session_id: String,
    command: String,
    job_id: Option<String>,
    issue_id: Option<String>,
    issue_number: Option<i32>,
    project_id: String,
    slug: Option<String>,
    node_name: Option<String>,
    exec_seq: Option<i32>,
    project_key: String,
    created_at: i64,
    thread_name: Option<String>,
}

fn terminal_from_row(row: &cairn_db::turso::Row) -> DbResult<JobTerminal> {
    Ok(JobTerminal {
        id: row.text(0)?,
        job_id: row.opt_text(1)?,
        project_id: row.opt_text(2)?,
        run_id: row.opt_text(3)?,
        session_id: row.text(4)?,
        command: row.text(5)?,
        title: row.opt_text(6)?,
        description: row.opt_text(7)?,
        status: row.text(8)?,
        exit_code: row.opt_i64(9)?.map(|value| value as i32),
        created_at: row.i64(10)?,
        exited_at: row.opt_i64(11)?,
        slug: row.opt_text(12)?,
        residency_holder: row.opt_text(13)?,
        residency_incarnation_id: row.opt_text(14)?,
        cell_epoch: row.opt_i64(15)?.map(|value| value as u64),
        process_generation: row.opt_i64(16)?.map(|value| value as u64),
        lost_at: row.opt_i64(17)?,
        restart_policy: row.text(18)?,
    })
}

const TERMINAL_SELECT: &str = "
    SELECT id, job_id, project_id, run_id, session_id, command, title,
           description, status, exit_code, created_at, exited_at, slug,
           residency_holder, residency_incarnation_id, cell_epoch, process_generation,
           lost_at, restart_policy
    FROM job_terminals
";

pub async fn create_pty(
    orch: &Orchestrator,
    cwd: String,
    cols: u16,
    rows: u16,
    shell: Option<String>,
) -> Result<String, String> {
    let slug = format!("scratch-{}", Uuid::new_v4());
    let resource = crate::terminal::terminal_resource_for_cwd(&orch.db.local, &cwd, slug).await?;
    crate::terminal::create_interactive_terminal_from_resource(
        orch,
        resource,
        None,
        "Terminal".to_string(),
        shell,
        cairn_common::executor_protocol::ResidentPtySize {
            rows,
            cols,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await
}

pub async fn write_pty(
    orch: &Orchestrator,
    session_id: String,
    data: String,
) -> Result<(), String> {
    crate::terminal::deliver_terminal_input(orch, &session_id, &data, false)
        .await
        .map(|_| ())
}

pub async fn resize_pty(
    orch: &Orchestrator,
    session_id: String,
    cols: u16,
    rows: u16,
) -> Result<(), String> {
    crate::terminal::resize_terminal_by_session(orch, &session_id, cols, rows).await
}

pub async fn close_pty(orch: &Orchestrator, session_id: String) -> Result<(), String> {
    crate::terminal::stop_terminal_by_session(orch, &session_id)
        .await
        .map(|_| ())
}

pub fn check_pty_session_exists(orch: &Orchestrator, session_id: String) -> Result<bool, String> {
    Ok(orch
        .pty_state
        .sessions
        .lock()
        .map_err(|e| e.to_string())?
        .contains_key(&session_id))
}

type LivePty = Arc<std::sync::Mutex<cairn_core_base::services::PtySession>>;

pub struct JobPtyRead {
    project_id: String,
    sessions: Vec<(String, LivePty)>,
}

impl JobPtyRead {
    pub fn project_id(&self) -> &str {
        &self.project_id
    }

    pub fn buffer(&self) -> Result<String, String> {
        read_pty_buffer(self.single()?)
    }

    pub fn tail(
        &self,
        cursor: Option<u64>,
        generation: Option<&str>,
    ) -> Result<serde_json::Value, String> {
        read_pty_tail(self.single()?, cursor, generation)
    }

    pub fn command_states(&self) -> Result<HashMap<String, PtyCommandSnapshot>, String> {
        self.sessions
            .iter()
            .map(|(id, session)| {
                let session = session.lock().map_err(|err| err.to_string())?;
                Ok((id.clone(), command_snapshot(&session)))
            })
            .collect()
    }

    fn single(&self) -> Result<&LivePty, String> {
        match self.sessions.as_slice() {
            [(_, session)] => Ok(session),
            _ => Err("Expected one job terminal".into()),
        }
    }
}

const JOB_PTY_SCOPE: &str = "Terminal is outside the available job project view";

pub async fn job_pty_read(orch: &Orchestrator, ids: &[String]) -> Result<JobPtyRead, String> {
    job_pty_read_in(&orch.db.local, &orch.pty_state, ids).await
}

async fn job_pty_read_in(
    db: &LocalDb,
    pty: &cairn_core_base::services::PtyState,
    ids: &[String],
) -> Result<JobPtyRead, String> {
    let refusal = || JOB_PTY_SCOPE.to_string();
    if ids.is_empty() {
        return Err(refusal());
    }
    let ids = ids.to_vec();
    let owners = db
        .read(|conn| {
            let ids = ids.clone();
            Box::pin(async move {
                let mut owners = Vec::with_capacity(ids.len());
                for id in ids {
                    let mut rows = conn
                        .query(
                            "SELECT j.project_id, t.residency_holder, t.residency_incarnation_id,
                            t.cell_epoch, t.process_generation
                     FROM job_terminals t JOIN jobs j ON j.id = t.job_id
                     WHERE t.session_id = ?1 AND t.project_id IS NULL AND t.status = 'running'",
                            (id.as_str(),),
                        )
                        .await?;
                    let Some(row) = rows.next().await? else {
                        return Ok(None);
                    };
                    let project = row.text(0)?;
                    let binding = match (
                        row.opt_text(1)?,
                        row.opt_text(2)?,
                        row.opt_i64(3)?,
                        row.opt_i64(4)?,
                    ) {
                        (Some(holder), Some(incarnation), Some(epoch), Some(generation)) => {
                            (holder, incarnation, epoch as u64, generation as u64)
                        }
                        _ => return Ok(None),
                    };
                    if rows.next().await?.is_some() {
                        return Ok(None);
                    }
                    owners.push((id, project, binding));
                }
                Ok(Some(owners))
            })
        })
        .await
        .map_err(|_| refusal())?
        .ok_or_else(refusal)?;

    let live = pty.sessions.lock().map_err(|_| refusal())?;
    let mut project_id = None;
    let mut sessions = Vec::with_capacity(ids.len());
    for (id, project, (holder, incarnation, epoch, generation)) in owners {
        if project_id
            .as_ref()
            .is_some_and(|previous| previous != &project)
        {
            return Err(refusal());
        }
        let session = live.get(&id).ok_or_else(refusal)?;
        let matches_lease = session
            .lock()
            .map_err(|_| refusal())?
            .lease
            .as_ref()
            .is_some_and(|lease| {
                lease.process_key == id
                    && lease.fence.holder.storage_key() == holder
                    && lease.fence.incarnation_id == incarnation
                    && lease.fence.cell_epoch == epoch
                    && lease.process_generation == generation
            });
        if !matches_lease {
            return Err(refusal());
        }
        project_id = Some(project);
        sessions.push((id, session.clone()));
    }
    Ok(JobPtyRead {
        project_id: project_id.ok_or_else(refusal)?,
        sessions,
    })
}

fn live_pty(orch: &Orchestrator, session_id: &str) -> Result<LivePty, String> {
    orch.pty_state
        .sessions
        .lock()
        .map_err(|e| e.to_string())?
        .get(session_id)
        .cloned()
        .ok_or_else(|| "Session not found".into())
}

fn read_pty_buffer(session: &LivePty) -> Result<String, String> {
    let session = session.lock().map_err(|e| e.to_string())?;
    let Some(buffer) = &session.output_buffer else {
        return Ok(String::new());
    };
    let buffer = buffer.lock().map_err(|e| e.to_string())?;
    let (bytes, _, _, _) = scrub_pty_output(&buffer);
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

pub fn get_pty_buffer(orch: &Orchestrator, session_id: String) -> Result<String, String> {
    read_pty_buffer(&live_pty(orch, &session_id)?)
}

fn scrub_pty_output(buffer: &cairn_core_base::services::OutputRing) -> (Vec<u8>, u64, u64, bool) {
    use cairn_common::security::{registry, StreamingScrubber};
    let raw = buffer.to_vec();
    let start = buffer.written() - raw.len() as u64;
    let snapshot = registry().snapshot();
    let mut scrubber = StreamingScrubber::with_snapshot(snapshot.clone());
    let mut bytes = scrubber.push(&raw);
    let end = buffer.written().saturating_sub(scrubber.pending() as u64);
    // WHY: The ring may have evicted the beginning of a secret. No registered match
    // that started before the retained data can extend beyond this boundary.
    let discard = if start > 0 {
        snapshot.max_needle_len().saturating_sub(1).min(bytes.len())
    } else {
        0
    };
    bytes.drain(..discard);
    (
        bytes,
        (start + discard as u64).min(end),
        end,
        !scrubber.detections().is_empty(),
    )
}

pub fn get_pty_tail(
    orch: &Orchestrator,
    session_id: &str,
    cursor: Option<u64>,
    generation: Option<&str>,
) -> Result<serde_json::Value, String> {
    read_pty_tail(&live_pty(orch, session_id)?, cursor, generation)
}

fn read_pty_tail(
    session: &LivePty,
    cursor: Option<u64>,
    generation: Option<&str>,
) -> Result<serde_json::Value, String> {
    let buffer = session
        .lock()
        .map_err(|error| error.to_string())?
        .output_buffer
        .clone()
        .ok_or("Session output unavailable")?;
    let buffer = buffer.lock().map_err(|error| error.to_string())?;
    let (bytes, start, end, redacted) = scrub_pty_output(&buffer);
    let reset = generation != Some(buffer.generation())
        || cursor.is_none_or(|cursor| !(start..=end).contains(&cursor))
        || (redacted && cursor != Some(end));
    let offset = if reset {
        start
    } else {
        cursor.unwrap_or(start)
    };
    let data = if reset {
        bytes.as_slice()
    } else if offset == end {
        &[]
    } else {
        &bytes[(offset - start) as usize..]
    };
    Ok(serde_json::json!({
        "offset": offset,
        "cursor": end,
        "generation": buffer.generation(),
        "reset": reset,
        "data": String::from_utf8_lossy(data),
    }))
}

fn command_snapshot(session: &cairn_core_base::services::PtySession) -> PtyCommandSnapshot {
    session
        .command_state
        .as_ref()
        .and_then(|state| state.lock().ok())
        .map_or_else(idle_command_snapshot, |state| PtyCommandSnapshot {
            busy: state.busy,
            exit_code: state.last_exit_code,
            duration_ms: state.last_duration_ms,
        })
}

fn idle_command_snapshot() -> PtyCommandSnapshot {
    PtyCommandSnapshot {
        busy: false,
        exit_code: None,
        duration_ms: None,
    }
}

pub fn get_pty_command_states(
    orch: &Orchestrator,
    session_ids: Vec<String>,
) -> Result<HashMap<String, PtyCommandSnapshot>, String> {
    let sessions = orch.pty_state.sessions.lock().map_err(|e| e.to_string())?;
    let mut states = HashMap::new();
    for session_id in session_ids {
        let snapshot = sessions
            .get(&session_id)
            .and_then(|session| session.lock().ok())
            .map(|session| command_snapshot(&session))
            .unwrap_or_else(idle_command_snapshot);
        states.insert(session_id, snapshot);
    }
    Ok(states)
}

async fn delete_terminal(db: Arc<LocalDb>, terminal_id: String) -> Result<(), String> {
    db.write(|conn| {
        let terminal_id = terminal_id.clone();
        Box::pin(async move {
            conn.execute(
                "DELETE FROM job_terminals WHERE id = ?1",
                params![terminal_id.as_str()],
            )
            .await?;
            Ok(())
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn load_terminal_by_session(
    db: Arc<LocalDb>,
    session_id: String,
) -> Result<JobTerminal, String> {
    db.read(|conn| {
        let session_id = session_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &format!("{TERMINAL_SELECT} WHERE session_id = ?1 LIMIT 1"),
                    params![session_id.as_str()],
                )
                .await?;
            rows.next()
                .await?
                .map(|row| terminal_from_row(&row))
                .transpose()?
                .ok_or_else(|| DbError::Row(format!("Terminal not found: {session_id}")))
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn load_job_terminals(db: Arc<LocalDb>, job_id: String) -> Result<Vec<JobTerminal>, String> {
    db.read(|conn| {
        let job_id = job_id.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    &format!("{TERMINAL_SELECT} WHERE job_id = ?1 ORDER BY created_at ASC"),
                    params![job_id.as_str()],
                )
                .await?;
            let mut terminals = Vec::new();
            while let Some(row) = rows.next().await? {
                terminals.push(terminal_from_row(&row)?);
            }
            Ok(terminals)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn slug_exists(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: Option<&str>,
    project_id: Option<&str>,
    slug: &str,
) -> DbResult<bool> {
    let mut rows = if let Some(job_id) = job_id {
        conn.query(
            "SELECT COUNT(*) FROM job_terminals WHERE job_id = ?1 AND slug = ?2",
            params![job_id, slug],
        )
        .await?
    } else if let Some(project_id) = project_id {
        conn.query("SELECT COUNT(*) FROM job_terminals WHERE project_id = ?1 AND job_id IS NULL AND slug = ?2", params![project_id, slug]).await?
    } else {
        return Ok(false);
    };
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row("missing slug count".to_string()))?;
    Ok(row.i64(0)? > 0)
}

async fn generate_slug_from_title(
    db: Arc<LocalDb>,
    job_id: Option<String>,
    project_id: Option<String>,
    title: String,
) -> Result<String, String> {
    let base_slug = slugify(&title);
    db.read(|conn| {
        let job_id = job_id.clone();
        let project_id = project_id.clone();
        let base_slug = base_slug.clone();
        Box::pin(async move {
            let mut counter = 1;
            let mut candidate = base_slug.clone();
            loop {
                if !slug_exists(conn, job_id.as_deref(), project_id.as_deref(), &candidate).await? {
                    return Ok(candidate);
                }
                counter += 1;
                candidate = format!("{base_slug}-{counter}");
            }
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn create_job_terminal(
    orch: &Orchestrator,
    job_id: String,
    title: String,
    initial_command: Option<String>,
) -> Result<JobTerminal, String> {
    let slug = generate_slug_from_title(
        orch.db.local.clone(),
        Some(job_id.clone()),
        None,
        title.clone(),
    )
    .await?;
    let resource =
        crate::terminal::terminal_resource_for_job(&orch.db.local, &job_id, slug).await?;
    let session_id = crate::terminal::create_interactive_terminal_from_resource(
        orch,
        resource,
        initial_command,
        title,
        None,
        cairn_common::executor_protocol::ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await?;
    load_terminal_by_session(orch.db.local.clone(), session_id).await
}

pub async fn get_job_terminals(db: &DbState, job_id: String) -> Result<Vec<JobTerminal>, String> {
    Ok(load_job_terminals(db.local.clone(), job_id)
        .await?
        .into_iter()
        .filter(|terminal| terminal.status == "running")
        .collect())
}

async fn terminal_close_session(
    db: Arc<LocalDb>,
    terminal_id: String,
) -> Result<Option<(String, String)>, String> {
    db.query_opt(
        "SELECT session_id, status FROM job_terminals WHERE id = ?1 LIMIT 1",
        params![terminal_id],
        |row| Ok((row.text(0)?, row.text(1)?)),
    )
    .await
    .map_err(|error| error.to_string())
}

pub async fn close_job_terminal(orch: &Orchestrator, terminal_id: String) -> Result<(), String> {
    let Some((session_id, status)) =
        terminal_close_session(orch.db.local.clone(), terminal_id.clone()).await?
    else {
        return Ok(());
    };
    if status == "exited" {
        crate::terminal::remove_exited_terminal(orch, &terminal_id).await?;
        return Ok(());
    }
    let transitioned = orch
        .db
        .local
        .write(|conn| {
            let terminal_id = terminal_id.clone();
            Box::pin(async move {
                Ok(conn
                    .execute(
                        "UPDATE job_terminals SET status = 'closing',
                             exited_at = COALESCE(exited_at, ?2)
                         WHERE id = ?1 AND status IN ('running', 'recovering')",
                        (terminal_id.as_str(), chrono::Utc::now().timestamp()),
                    )
                    .await?)
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    if transitioned > 0 {
        emit_terminal_change(orch, "update");
    }
    if crate::terminal::release_terminal_by_session(orch, &session_id)
        .await
        .is_ok()
    {
        delete_terminal(orch.db.local.clone(), terminal_id).await?;
        emit_terminal_change(orch, "delete");
    }
    Ok(())
}

pub async fn get_running_terminals(db: &DbState) -> Result<Vec<ActiveTerminal>, String> {
    db.local.read(|conn| Box::pin(async move {
        let mut all = Vec::new();
        let mut rows = conn.query("SELECT jt.id, jt.session_id, jt.command, jt.job_id, j.issue_id, i.number, COALESCE(i.project_id, j.project_id), jt.slug, j.node_name, e.seq, p.key, jt.created_at, t.name FROM job_terminals jt JOIN jobs j ON j.id = jt.job_id LEFT JOIN issues i ON i.id = j.issue_id LEFT JOIN jobs parent ON parent.id = j.parent_job_id LEFT JOIN threads t ON t.id = COALESCE(j.thread_id, parent.thread_id) JOIN projects p ON p.id = COALESCE(i.project_id, j.project_id) LEFT JOIN executions e ON e.id = j.execution_id WHERE jt.status = 'running' AND jt.job_id IS NOT NULL ORDER BY jt.created_at DESC", ()).await?;
        while let Some(row) = rows.next().await? {
            all.push((row.i64(11)?, ActiveTerminal { id: row.text(0)?, session_id: row.text(1)?, command: row.text(2)?, job_id: row.opt_text(3)?, issue_id: row.opt_text(4)?, issue_number: row.opt_i64(5)?.map(|v| v as i32), project_id: row.text(6)?, slug: row.opt_text(7)?, node_name: row.opt_text(8)?, exec_seq: row.opt_i64(9)?.map(|v| v as i32), project_key: row.text(10)?, created_at: row.i64(11)?, thread_name: row.opt_text(12)? }));
        }
        let mut rows = conn.query("SELECT jt.id, jt.session_id, jt.command, p.id, p.key, jt.slug, jt.created_at FROM job_terminals jt JOIN projects p ON p.id = jt.project_id WHERE jt.status = 'running' AND jt.project_id IS NOT NULL AND jt.job_id IS NULL ORDER BY jt.created_at DESC", ()).await?;
        while let Some(row) = rows.next().await? {
            all.push((row.i64(6)?, ActiveTerminal { id: row.text(0)?, session_id: row.text(1)?, command: row.text(2)?, job_id: None, issue_id: None, issue_number: None, project_id: row.text(3)?, slug: row.opt_text(5)?, node_name: None, exec_seq: None, project_key: row.text(4)?, created_at: row.i64(6)?, thread_name: None }));
        }
        all.sort_by_key(|(created_at, _)| std::cmp::Reverse(*created_at));
        Ok(all.into_iter().map(|(_, terminal)| terminal).collect())
    })).await.map_err(|error| error.to_string())
}

pub async fn create_project_terminal(
    orch: &Orchestrator,
    project_id: String,
    title: String,
    initial_command: Option<String>,
) -> Result<JobTerminal, String> {
    let slug = generate_slug_from_title(
        orch.db.local.clone(),
        None,
        Some(project_id.clone()),
        title.clone(),
    )
    .await?;
    let resource =
        crate::terminal::terminal_resource_for_project(&orch.db.local, &project_id, slug).await?;
    let session_id = crate::terminal::create_interactive_terminal_from_resource(
        orch,
        resource,
        initial_command,
        title,
        None,
        cairn_common::executor_protocol::ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await?;
    load_terminal_by_session(orch.db.local.clone(), session_id).await
}

pub async fn open_project_terminal(
    orch: &Orchestrator,
    project_id: String,
) -> Result<JobTerminal, String> {
    let sessions: HashSet<String> = orch
        .pty_state
        .sessions
        .lock()
        .map_err(|e| e.to_string())?
        .keys()
        .cloned()
        .collect();
    for terminal in
        load_running_project_terminals(orch.db.local.clone(), project_id.clone()).await?
    {
        if sessions.contains(&terminal.session_id) {
            return Ok(terminal);
        }
    }
    create_project_terminal(orch, project_id, "Terminal".to_string(), None).await
}

async fn load_running_project_terminals(
    db: Arc<LocalDb>,
    project_id: String,
) -> Result<Vec<JobTerminal>, String> {
    db.read(|conn| {
        let project_id = project_id.clone();
        Box::pin(async move {
            let mut rows = conn.query(&format!("{TERMINAL_SELECT} WHERE project_id = ?1 AND status = 'running' ORDER BY created_at DESC"), params![project_id.as_str()]).await?;
            let mut terminals = Vec::new();
            while let Some(row) = rows.next().await? { terminals.push(terminal_from_row(&row)?); }
            Ok(terminals)
        })
    }).await.map_err(|error| error.to_string())
}

pub async fn get_project_terminals(
    orch: &Orchestrator,
    project_id: String,
) -> Result<Vec<JobTerminal>, String> {
    let sessions: HashSet<String> = orch
        .pty_state
        .sessions
        .lock()
        .map_err(|e| e.to_string())?
        .keys()
        .cloned()
        .collect();
    Ok(
        load_running_project_terminals(orch.db.local.clone(), project_id)
            .await?
            .into_iter()
            .filter(|terminal| sessions.contains(&terminal.session_id))
            .collect(),
    )
}
