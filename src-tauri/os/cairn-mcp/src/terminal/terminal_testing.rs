use cairn_core::internal::fleet::{DispatchFleetExt, HealthFleetExt, ListenerFleetExt};
use cairn_core::internal::orchestrator::Orchestrator;
use std::sync::{Arc, Mutex};

pub fn terminal_cell(
    job: &str,
    repository: &str,
) -> cairn_common::executor_protocol::PersistentCellState {
    use cairn_common::executor_protocol::*;
    PersistentCellState {
        observed_head: None,
        size_bytes: 0,
        class_completions: Vec::new(),
        executor_id: String::new(),
        executor_display_name: None,
        project_id: "p".into(),
        cell_id: "cell".into(),
        path: "/cell".into(),
        workspace_name: "cell".into(),
        repository: repository.into(),
        checkout_kind: CellCheckoutKind::ExistingCheckout,
        git_common_dir: None,
        authority_path: "/cell/.authority".into(),
        lifecycle: PersistentCellLifecycle::Active,
        cell_epoch: 7,
        last_sealed_commit: Some("base".into()),
        last_distance: None,
        quarantine_reason: None,
        last_used_unix_ms: 1,
        last_affinity_key: None,
        preparation_fingerprint: None,
        residency: Some(CellResidency {
            dev_setup_memory_bytes: 0,
            shared_memory_acquisitions: Vec::new(),
            retirement: None,
            holder: ResidencyHolder::Job { job_id: job.into() },
            repository: RepositoryLocator::ExistingCheckout {
                project_id: "p".into(),
                repository_id: "p".into(),
                absolute_path: repository.into(),
            },
            owner_ref: None,
            selector: None,
            incarnation_id: "incarnation".into(),
            current_base_commit: "base".into(),
            phase: ResidencyPhase::Active,
            last_heartbeat_unix_ms: 1,
            reclaim_deadline_unix_ms: 0,
            death_policy: OwnerDeathPolicy {
                heartbeat_timeout_ms: 60_000,
                reclaim_grace_ms: 60_000,
            },
            footprint: ResidencyFootprint {
                memory_bytes: 1,
                disk_growth_bytes: 1,
            },
            state_revision: 1,
            events: Vec::new(),
        }),
        occupancy: CellOccupancy::default(),
        seeded_from: None,
    }
}
pub fn attach_answering_executor(
    orch: &Orchestrator,
    mut cell: cairn_common::executor_protocol::PersistentCellState,
    slug: &str,
) -> Arc<Mutex<Vec<String>>> {
    use cairn_common::executor_protocol::*;
    let fleet = orch.fleet.clone();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let generation = fleet.attach_executor(sender);
    assert!(fleet.set_executor_snapshot(
        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
        generation,
        FleetSnapshot {
            cells: vec![cell.clone()],
            ..Default::default()
        },
        ExecutorSubstrateReport::default(),
    ));
    let operations = Arc::new(Mutex::new(Vec::new()));
    let log = operations.clone();
    let slug = slug.to_string();
    cairn_common::task::spawn(async move {
        while let Some(message) = receiver.recv().await {
            let ExecutorMessage::ResidencyRequest {
                correlation_id,
                operation,
                ..
            } = message
            else {
                continue;
            };
            let stopped = match &operation {
                ResidencyOperation::StartProcess { process_key, .. } => {
                    log.lock()
                        .unwrap()
                        .push(format!("StartProcess:{process_key}"));
                    cell.occupancy.processes.insert(
                        process_key.clone(),
                        ResidentProcess {
                            recorded_descendants: Vec::new(),
                            generation: 1,
                            kind: ResidentProcessKind::Terminal { slug: slug.clone() },
                            spec: None,
                            status: ResidentProcessStatus::Starting,
                            reservation: None,
                            live_usage: None,
                            charge: None,
                        },
                    );
                    assert!(fleet.set_executor_snapshot(
                        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                        generation,
                        FleetSnapshot {
                            cells: vec![cell.clone()],
                            ..Default::default()
                        },
                        ExecutorSubstrateReport::default(),
                    ));
                    None
                }
                ResidencyOperation::StopProcess { fence, process_key } => {
                    log.lock()
                        .unwrap()
                        .push(format!("StopProcess:{process_key}"));
                    Some((fence.clone(), process_key.clone()))
                }
                other => {
                    let name = format!("{other:?}");
                    log.lock()
                        .unwrap()
                        .push(name.split([' ', '{']).next().unwrap_or_default().into());
                    None
                }
            };
            fleet.handle_executor_message(
                cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::ResidencyResponse {
                    correlation_id,
                    result: ResidencyResult::State { cell: cell.clone() },
                },
            );
            if let Some((fence, process_key)) = stopped {
                fleet.handle_executor_message(
                    cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                    generation,
                    ExecutorMessage::ResidentProcessEvent {
                        event: ResidentProcessEvent {
                            holder: fence.holder,
                            incarnation_id: fence.incarnation_id,
                            cell_epoch: fence.cell_epoch,
                            process_key,
                            process_generation: 1,
                            event: ResidentProcessEventKind::State {
                                status: ResidentProcessStatus::Exited {
                                    exit_signal: None,
                                    finished_at_unix_ms: 2,
                                    exit_code: Some(143),
                                    restartable: true,
                                    executor_lost: false,
                                    evidence: None,
                                },
                            },
                        },
                    },
                );
            }
        }
    });
    operations
}
