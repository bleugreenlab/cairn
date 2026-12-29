use cairn_common::executor_protocol::{ExecutorMessage, ResidencyRuntimeConfig};

use cairn_core_base::db::DbState;

use cairn_core::internal::fleet::{DispatchFleetExt, ListenerFleetExt};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use cairn_exec::blocking::offload;
use cairn_exec::{ExecutorRuntime, Fleet as ExecutorPool};

use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use tokio::sync::mpsc;

pub async fn attached_orchestrator() -> (Orchestrator, tempfile::TempDir) {
    let (orch, config, _link) = attached_orchestrator_with_link().await;
    (orch, config)
}
pub async fn attached_orchestrator_with_link() -> (Orchestrator, tempfile::TempDir, u64) {
    let (orch, config) = unattached_orchestrator().await;
    let link = attach_executor_runtime(&orch, config.path().join("executor-home")).await;
    (orch, config, link)
}
pub async fn unattached_orchestrator() -> (Orchestrator, tempfile::TempDir) {
    let config = tempfile::tempdir().unwrap();
    let db = LocalDb::open_migrated_for_test(config.path().join("cairn.turso.db"))
        .await
        .unwrap();
    let index = SearchIndex::open_or_create(config.path().join("search-index.db")).unwrap();
    let db_state = Arc::new(DbState::new(Arc::new(db), Arc::new(index)));
    let services = Arc::new(TestServicesBuilder::new().build());
    let orch = Orchestrator::builder(
        db_state,
        services,
        config.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    // WHY: an executor that attaches while admission is closed stays drained.
    orch.fleet.enter_test_admission();
    orch.turn_end_tails.set_inline(true);
    (orch, config)
}
pub async fn attach_executor_runtime(orch: &Orchestrator, home: PathBuf) -> u64 {
    const EXECUTOR_ID: &str = cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID;
    let fleet = orch.fleet.clone();
    let generation = Arc::new(AtomicU64::new(0));
    let (snapshot_fleet, snapshot_generation) = (fleet.clone(), generation.clone());
    let (event_fleet, event_generation) = (fleet.clone(), generation.clone());
    // WHY: without the kernel lineage the binary establishes at startup, every cell's cleanup is unknown.
    let established =
        offload(move || ExecutorRuntime::new(home).with_established_occupancy_lineage()).await;
    let runtime = established
        .with_snapshot_callback(move |_reason, snapshot, health| {
            snapshot_fleet.handle_executor_message(
                EXECUTOR_ID,
                snapshot_generation.load(Ordering::Acquire),
                ExecutorMessage::SnapshotUpdated { snapshot, health },
            );
        })
        .with_resident_process_event_callback(move |event| {
            let (fleet, generation) = (event_fleet.clone(), event_generation.clone());
            Box::pin(async move {
                fleet.handle_executor_message(
                    EXECUTOR_ID,
                    generation.load(Ordering::Acquire),
                    ExecutorMessage::ResidentProcessEvent { event },
                );
            })
        })
        // WHY: every placed service starts relayed, and an executor that serves no relay refuses it.
        .with_resident_relay(|_identity| cairn_exec::ResidentRelayLease {
            callback_url: "http://127.0.0.1:9/resident/test/api/mcp".into(),
            registration: Box::new(()),
        });
    let pool = ExecutorPool::new(runtime);
    let (sender, mut receiver) = mpsc::unbounded_channel();
    let attached = fleet.attach_executor_with_toolchains(sender, &["bun"]);
    generation.store(attached, Ordering::Release);
    let room_fleet = fleet.clone();
    pool.spawn_room_publisher(move |seq, room| {
        room_fleet.handle_executor_message(
            EXECUTOR_ID,
            attached,
            ExecutorMessage::Room { seq, room },
        );
        true
    });
    cairn_common::task::spawn(async move {
        while let Some(message) = receiver.recv().await {
            match message {
                ExecutorMessage::Offer { entry_id, summary } => {
                    let pool = pool.clone();
                    let answer = offload(move || pool.answer_offer(entry_id, &summary)).await;
                    for frame in answer.frames() {
                        fleet.handle_executor_message(EXECUTOR_ID, attached, frame);
                    }
                }
                ExecutorMessage::Lost { entry_id } => {
                    let pool = pool.clone();
                    offload(move || {
                        if let Some(id) = pool.release_claim(&entry_id) {
                            pool.release_request_identity(&id);
                        }
                    })
                    .await;
                }
                ExecutorMessage::Cancel { request_id, .. } => {
                    let pool = pool.clone();
                    offload(move || pool.cancel_request(&request_id)).await;
                }
                ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    config,
                    operation,
                    granted_entry_id,
                    object_routes: _,
                } => {
                    if let ResidencyRuntimeConfig::Install(config) = config {
                        let pool = pool.clone();
                        offload(move || pool.configure(config)).await;
                    }
                    let (pool, fleet) = (pool.clone(), fleet.clone());
                    cairn_common::task::spawn(async move {
                        let result = pool.operate_residency(operation, granted_entry_id).await;
                        fleet.handle_executor_message(
                            EXECUTOR_ID,
                            attached,
                            ExecutorMessage::ResidencyResponse {
                                correlation_id,
                                result,
                            },
                        );
                    });
                }
                ExecutorMessage::Shutdown { .. } => break,
                _ => {}
            }
        }
    });
    attached
}
