use cairn_common::executor_protocol::{
    ExecutorMessage, ExecutorSubstrateReport, FleetSnapshot, PersistentCellState,
    ResidencyFailureKind, ResidencyFence, ResidencyOperation, ResidencyPhase, ResidencyResult,
    ResidentProcessEvent, ResidentProcessEventKind, ResidentProcessSpec, ResidentProcessStatus,
    ResidentPtySize,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_db::turso::params;
use cairn_fleet::handle::{DispatchFleetExt as _, HealthFleetExt as _, ListenerFleetExt as _};
use cairn_fleet::Fleet;
use cairn_uri::CairnResource;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

use super::fixtures_tests::{fence_from_cell, test_terminal_slot};
use super::spawn::{spawn_terminal_session, TASK_SPAWN_FILE};
use super::target::TerminalResourceTarget;

#[derive(Clone, Copy)]
pub(super) enum FakeTerminalStart {
    ImmediateExit,
    StaysRunning,
    RecordRowAtStart,
    FailStart,
    DeleteBindingBeforeResponse,
    FailRefresh,
}

type FakeTerminalExecutor = (
    tokio::task::JoinHandle<()>,
    Arc<AtomicUsize>,
    Arc<Mutex<Vec<String>>>,
    Arc<Mutex<Option<ResidentProcessSpec>>>,
);

pub(super) fn attach_fake_terminal_executor(
    orch: &Orchestrator,
    fence: ResidencyFence,
    behavior: FakeTerminalStart,
) -> FakeTerminalExecutor {
    attach_fake_terminal_executor_with_cell(orch, test_terminal_slot(&fence), behavior)
}

pub(super) fn attach_fake_terminal_executor_with_cell(
    orch: &Orchestrator,
    cell: PersistentCellState,
    behavior: FakeTerminalStart,
) -> FakeTerminalExecutor {
    attach_fake_terminal_executor_signaling_stop(orch, cell, behavior, None)
}

pub(super) fn attach_fake_terminal_executor_signaling_stop(
    orch: &Orchestrator,
    mut cell: PersistentCellState,
    behavior: FakeTerminalStart,
    mut stop_seen: Option<tokio::sync::oneshot::Sender<Vec<u32>>>,
) -> FakeTerminalExecutor {
    let fence = fence_from_cell(&cell);
    let pool: Fleet = orch.fleet.clone();
    let db = orch.db.local.clone();
    let (sender, mut receiver) = mpsc::unbounded_channel();
    let connection_generation = pool.attach_executor(sender);
    assert!(pool.set_executor_snapshot(
        "colocated",
        connection_generation,
        FleetSnapshot {
            cells: vec![cell.clone()],
            ..Default::default()
        },
        ExecutorSubstrateReport::default(),
    ));
    let releases = Arc::new(AtomicUsize::new(0));
    let release_count = releases.clone();
    let ops = Arc::new(Mutex::new(Vec::<String>::new()));
    let ops_log = ops.clone();
    let start_process: Arc<Mutex<Option<ResidentProcessSpec>>> = Arc::new(Mutex::new(None));
    let start_process_log = start_process.clone();
    let process_template = cell.occupancy.processes.get("main").unwrap().clone();
    let task = cairn_common::task::spawn(async move {
        let mut tasks_before_exit = Vec::new();
        while let Some(message) = receiver.recv().await {
            let ExecutorMessage::ResidencyRequest {
                correlation_id,
                config: _,
                operation,
                granted_entry_id: _,
                object_routes: _,
            } = message
            else {
                continue;
            };
            ops_log.lock().unwrap().push(
                match &operation {
                    ResidencyOperation::Acquire { .. } => "Acquire",
                    ResidencyOperation::RefreshCheckout { .. } => "RefreshCheckout",
                    ResidencyOperation::StartProcess { .. } => "StartProcess",
                    ResidencyOperation::Release { .. } => "Release",
                    ResidencyOperation::StopProcess { .. } => "StopProcess",
                    _ => "Other",
                }
                .to_string(),
            );
            if let ResidencyOperation::StartProcess { process, .. } = &operation {
                *start_process_log.lock().unwrap() = Some(*process.clone());
            }
            let stopping = matches!(&operation, ResidencyOperation::StopProcess { .. });
            let result = match operation {
                ResidencyOperation::RefreshCheckout {
                    fence: requested, ..
                } if cell.residency.is_none() || requested != fence => ResidencyResult::Failed {
                    kind: ResidencyFailureKind::NotFound,
                    diagnostic: "residency not found for fence".into(),
                    cell_outcome: None,
                    contended: false,
                },
                ResidencyOperation::RefreshCheckout { .. }
                    if matches!(behavior, FakeTerminalStart::FailRefresh) =>
                {
                    ResidencyResult::Failed {
                        kind: ResidencyFailureKind::Cleanup,
                        diagnostic: "injected refresh failure".into(),
                        cell_outcome: None,
                        contended: false,
                    }
                }
                ResidencyOperation::StartProcess { process_key, .. } => match behavior {
                    FakeTerminalStart::FailStart | FakeTerminalStart::FailRefresh => {
                        ResidencyResult::Failed {
                            kind: ResidencyFailureKind::Process,
                            diagnostic: "injected start failure".into(),
                            cell_outcome: None,
                            contended: false,
                        }
                    }
                    FakeTerminalStart::RecordRowAtStart | FakeTerminalStart::StaysRunning => {
                        if matches!(behavior, FakeTerminalStart::RecordRowAtStart) {
                            let observed: Option<String> = db
                                .query_opt(
                                    "SELECT title FROM job_terminals WHERE session_id = ?1",
                                    params![process_key.clone()],
                                    |row| row.opt_text(0),
                                )
                                .await
                                .unwrap()
                                .flatten();
                            ops_log
                                .lock()
                                .unwrap()
                                .push(format!("row_title={observed:?}"));
                        }
                        let mut started_slot = cell.clone();
                        started_slot.occupancy.processes.remove("main");
                        let process = process_template.clone();
                        started_slot
                            .occupancy
                            .processes
                            .insert(process_key.clone(), process);
                        assert!(pool.set_executor_snapshot(
                            "colocated",
                            connection_generation,
                            FleetSnapshot {
                                cells: vec![started_slot.clone()],
                                ..Default::default()
                            },
                            ExecutorSubstrateReport::default(),
                        ));
                        ResidencyResult::State { cell: started_slot }
                    }
                    FakeTerminalStart::ImmediateExit => {
                        let mut started_slot = cell.clone();
                        started_slot.occupancy.processes.remove("main");
                        let process = process_template.clone();
                        started_slot
                            .occupancy
                            .processes
                            .insert(process_key.clone(), process);
                        assert!(pool.set_executor_snapshot(
                            "colocated",
                            connection_generation,
                            FleetSnapshot {
                                cells: vec![started_slot.clone()],
                                ..Default::default()
                            },
                            ExecutorSubstrateReport::default(),
                        ));
                        let event = ResidentProcessEvent {
                            holder: fence.holder.clone(),
                            incarnation_id: fence.incarnation_id.clone(),
                            cell_epoch: fence.cell_epoch,
                            process_key: process_key.clone(),
                            process_generation: 1,
                            event: ResidentProcessEventKind::State {
                                status: ResidentProcessStatus::Exited {
                                    exit_signal: None,
                                    finished_at_unix_ms: 2,
                                    exit_code: Some(0),
                                    restartable: true,
                                    executor_lost: false,
                                    evidence: None,
                                },
                            },
                        };
                        tasks_before_exit = cairn_common::task::snapshot(
                            &tokio::runtime::Handle::current(),
                            usize::MAX,
                        )
                        .top_sites
                        .into_iter()
                        .map(|site| (site.file, site.line))
                        .collect();
                        pool.handle_executor_message(
                            "colocated",
                            connection_generation,
                            ExecutorMessage::ResidentProcessEvent {
                                event: event.clone(),
                            },
                        );
                        pool.handle_executor_message(
                            "colocated",
                            connection_generation,
                            ExecutorMessage::ResidentProcessEvent { event },
                        );
                        ResidencyResult::State { cell: started_slot }
                    }
                    FakeTerminalStart::DeleteBindingBeforeResponse => {
                        db.execute("DELETE FROM job_terminals WHERE slug = ?1", params!["fast"])
                            .await
                            .unwrap();
                        let mut started_slot = cell.clone();
                        started_slot.occupancy.processes.remove("main");
                        let process = process_template.clone();
                        started_slot
                            .occupancy
                            .processes
                            .insert(process_key, process);
                        ResidencyResult::State { cell: started_slot }
                    }
                },
                ResidencyOperation::StopProcess {
                    fence: requested, ..
                } => {
                    assert_eq!(requested, fence);
                    cell.occupancy.processes.clear();
                    ResidencyResult::State { cell: cell.clone() }
                }
                ResidencyOperation::Release { fence: requested } => {
                    assert_eq!(requested, fence);
                    release_count.fetch_add(1, AtomicOrdering::SeqCst);
                    cell.residency = None;
                    cell.occupancy.processes.clear();
                    ResidencyResult::Released {
                        holder: fence.holder.clone(),
                        cell_epoch: fence.cell_epoch,
                    }
                }
                _ => ResidencyResult::State { cell: cell.clone() },
            };
            if let ResidencyResult::State { cell: updated } = &result {
                cell = updated.clone();
            }
            // WHY: the return value reports a changed snapshot, not acceptance.
            pool.set_executor_snapshot(
                "colocated",
                connection_generation,
                FleetSnapshot {
                    cells: vec![cell.clone()],
                    ..Default::default()
                },
                ExecutorSubstrateReport::default(),
            );
            let cleanup_sites = if stopping {
                cairn_common::task::snapshot(&tokio::runtime::Handle::current(), usize::MAX)
                    .top_sites
                    .into_iter()
                    .filter(|site| {
                        site.file == TASK_SPAWN_FILE
                            && !tasks_before_exit.contains(&(site.file, site.line))
                    })
                    .map(|site| site.line)
                    .collect()
            } else {
                Vec::new()
            };
            pool.handle_executor_message(
                "colocated",
                connection_generation,
                ExecutorMessage::ResidencyResponse {
                    correlation_id,
                    result,
                },
            );
            if stopping {
                if let Some(stop_seen) = stop_seen.take() {
                    let _ = stop_seen.send(cleanup_sites);
                }
            }
        }
    });
    (task, releases, ops, start_process)
}

pub(super) fn cell_holding(
    fence: &ResidencyFence,
    process_key: &str,
    epoch: u64,
    generation: u64,
    status: ResidentProcessStatus,
) -> PersistentCellState {
    let mut cell = test_terminal_slot(fence);
    cell.cell_epoch = epoch;
    cell.executor_id = "colocated".into();
    cell.executor_display_name = Some("bgsrv-ub".into());
    let mut process = cell
        .occupancy
        .processes
        .remove("main")
        .expect("terminal fixture process");
    process.generation = generation;
    process.status = status;
    cell.occupancy
        .processes
        .insert(process_key.to_string(), process);
    cell
}

pub(super) fn running_status() -> ResidentProcessStatus {
    ResidentProcessStatus::Running {
        started_at_unix_ms: 1,
        process_group_id: Some(4242),
        ownership: None,
    }
}

pub(super) fn pre_start_cell(fence: &ResidencyFence) -> PersistentCellState {
    let mut cell = test_terminal_slot(fence);
    cell.occupancy.processes.clear();
    cell
}

fn answer_fenced(cell: &mut PersistentCellState, operation: ResidencyOperation) -> ResidencyResult {
    let failed = |kind, diagnostic: &str| ResidencyResult::Failed {
        kind,
        diagnostic: diagnostic.into(),
        cell_outcome: None,
        contended: false,
    };
    let fence = match &operation {
        ResidencyOperation::StartProcess { fence, .. }
        | ResidencyOperation::Renew { fence }
        | ResidencyOperation::StopProcess { fence, .. }
        | ResidencyOperation::Release { fence } => fence.clone(),
        _ => return ResidencyResult::State { cell: cell.clone() },
    };
    let active = match cell
        .residency
        .as_ref()
        .filter(|residency| residency.holder == fence.holder)
    {
        None => return failed(ResidencyFailureKind::NotFound, "residency not found"),
        Some(residency)
            if cell.cell_epoch != fence.cell_epoch
                || residency.incarnation_id != fence.incarnation_id =>
        {
            return failed(ResidencyFailureKind::StaleEpoch, "stale residency fence");
        }
        Some(residency) => residency.phase == ResidencyPhase::Active,
    };
    match operation {
        ResidencyOperation::StartProcess { process_key, .. } => {
            let mut process = test_terminal_slot(&fence)
                .occupancy
                .processes
                .remove("main")
                .expect("terminal fixture process");
            process.status = running_status();
            cell.occupancy.processes.insert(process_key, process);
            if let Some(residency) = cell.residency.as_mut() {
                residency.state_revision += 1;
            }
        }
        ResidencyOperation::Renew { .. } if !active => {
            return failed(
                ResidencyFailureKind::InvalidState,
                "only an active residency may be renewed",
            );
        }
        _ => {}
    }
    ResidencyResult::State { cell: cell.clone() }
}

pub(super) struct StatefulExecutor {
    orch: Orchestrator,
    pub(super) generation: u64,
    pub(super) cell: Arc<Mutex<PersistentCellState>>,
    pub(super) task: tokio::task::JoinHandle<()>,
}

impl StatefulExecutor {
    pub(super) fn attach(orch: &Orchestrator, cell: PersistentCellState) -> Self {
        Self::attach_reporting(orch, cell, true)
    }

    pub(super) fn attach_predating_output_end(
        orch: &Orchestrator,
        cell: PersistentCellState,
    ) -> Self {
        Self::attach_reporting(orch, cell, false)
    }

    fn attach_reporting(orch: &Orchestrator, cell: PersistentCellState, ends_output: bool) -> Self {
        let pool: Fleet = orch.fleet.clone();
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let generation = if ends_output {
            pool.attach_executor_ending_output(sender)
        } else {
            pool.attach_executor(sender)
        };
        let cell = Arc::new(Mutex::new(cell));
        let state = cell.clone();
        let task = cairn_common::task::spawn(async move {
            while let Some(message) = receiver.recv().await {
                let ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    operation,
                    ..
                } = message
                else {
                    continue;
                };
                let result = answer_fenced(&mut state.lock().unwrap(), operation);
                pool.handle_executor_message(
                    "colocated",
                    generation,
                    ExecutorMessage::ResidencyResponse {
                        correlation_id,
                        result,
                    },
                );
            }
        });
        let executor = Self {
            orch: orch.clone(),
            generation,
            cell,
            task,
        };
        executor.post();
        executor
    }

    pub(super) fn post(&self) {
        let cell = self.cell.lock().unwrap().clone();
        self.orch.fleet.set_executor_snapshot(
            "colocated",
            self.generation,
            FleetSnapshot {
                cells: vec![cell],
                ..Default::default()
            },
            ExecutorSubstrateReport::default(),
        );
    }

    pub(super) fn mutate(&self, change: impl FnOnce(&mut PersistentCellState)) {
        change(&mut self.cell.lock().unwrap());
    }
}

impl Drop for StatefulExecutor {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) async fn spawn_node_terminal(
    orch: &Orchestrator,
    target: TerminalResourceTarget,
    command: &str,
) -> String {
    spawn_terminal_session(
        orch,
        CairnResource::NodeTerminal {
            project: "p".into(),
            number: 7,
            exec_seq: 2,
            node_id: "builder".into(),
            slug: target.slug.clone(),
        },
        target,
        command.into(),
        None,
        None,
        None,
        ResidentPtySize {
            rows: 24,
            cols: 80,
            pixel_width: 0,
            pixel_height: 0,
        },
    )
    .await
    .unwrap()
}

#[derive(Debug)]
pub(super) struct RecoveryState {
    pub(super) status: String,
    pub(super) session_id: String,
    pub(super) exit_reason: Option<String>,
    pub(super) residency_holder: Option<String>,
    pub(super) exited_at: Option<i64>,
    pub(super) lost_at: Option<i64>,
    pub(super) restart_policy: String,
}

pub(super) async fn recovery_state(db: &LocalDb, slug: &str) -> RecoveryState {
    db.query_one(
        "SELECT status, session_id, exit_reason, residency_holder, exited_at, lost_at, restart_policy
             FROM job_terminals WHERE job_id = 'j' AND slug = ?1",
        params![slug.to_string()],
        |row| {
            Ok(RecoveryState {
                status: row.text(0)?,
                session_id: row.text(1)?,
                exit_reason: row.opt_text(2)?,
                residency_holder: row.opt_text(3)?,
                exited_at: row.opt_i64(4)?,
                lost_at: row.opt_i64(5)?,
                restart_policy: row.text(6)?,
            })
        },
    )
    .await
    .unwrap()
}

pub(super) async fn restart_the_runner(orch: &Orchestrator) {
    orch.pty_state.sessions.lock().unwrap().clear();
    orch.pty_state.lifetime_handlers.lock().unwrap().clear();
    *orch.fleet.resident_relays() = Default::default();
    crate::terminal_host::prepare_terminal_recovery(orch)
        .await
        .unwrap();
}

pub(super) fn terminal_wait(
    orch: &Orchestrator,
    slug: &str,
    on: cairn_core::internal::runs::batches::types::TerminalWaitEvent,
    phrase: Option<&str>,
) -> tokio::task::JoinHandle<Result<String, String>> {
    cairn_common::task::spawn(crate::handlers::owned_wait::trigger(
        orch.clone(),
        orch.db.local.clone(),
        cairn_core::runs::durable_suspend::Record {
            id: format!("wait-{slug}-{on:?}"),
            job_id: "j".into(),
            run_id: "run-1".into(),
            session_id: "session-1".into(),
            turn_id: "turn-1".into(),
            tool_use_id: format!("tool-{on:?}"),
            condition: cairn_core::runs::durable_suspend::Condition::Terminal {
                uri: cairn_uri::build_node_terminal_uri("p", 7, 2, "builder", slug),
                slug: slug.into(),
                owner: None,
                on,
                phrase: phrase.map(ToOwned::to_owned),
            },
            deadline: None,
            created: chrono::Utc::now().timestamp_millis(),
        },
    ))
}

pub(super) async fn resolved_wait(
    wait: tokio::task::JoinHandle<Result<String, String>>,
) -> serde_json::Value {
    let resolved = tokio::time::timeout(std::time::Duration::from_secs(5), wait)
        .await
        .expect("the wait resolves once the terminal settles")
        .unwrap()
        .unwrap();
    serde_json::from_str(&resolved).unwrap()
}
