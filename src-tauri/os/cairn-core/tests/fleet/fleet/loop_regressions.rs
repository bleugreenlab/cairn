use std::sync::atomic::{AtomicUsize, Ordering};

use cairn_common::executor_protocol::{
    Allowance, AnnouncedRoom, CompileSlots, CpuPressure, DiskRoom, MachineMemory, MachineVolume,
    MemoryRoom,
};
use cairn_common::wire_vocabulary::Measurement;

use super::tests::targeted_request;
use super::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};

const GIB: u64 = 1 << 30;
const WINDOW: Duration = Duration::from_secs(10);
const SAMPLE_EVERY: Duration = Duration::from_millis(200);
const AT_MOST: usize = 2;

async fn orchestrator(dir: &std::path::Path) -> Arc<Orchestrator> {
    let local = LocalDb::open_migrated_for_test(dir.join("build-slots.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(dir.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        dir.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::unit_defaults(&orch);
    Arc::new(orch)
}

fn room(full: bool) -> AnnouncedRoom {
    AnnouncedRoom {
        slots: CompileSlots::of(8),
        compiling: u32::from(full),
        test_cores: 0,
        standing: Default::default(),
        cores: Allowance {
            limit: 8,
            committed: if full { 8 } else { 0 },
        },
        memory: Some(MemoryRoom {
            available_bytes: 48 * GIB,
            owed_bytes: 0,
            total_bytes: 64 * GIB,
        }),
        memory_budget: None,
        disk: Some(DiskRoom {
            free_bytes: 500 * GIB,
            watermark_bytes: 10 * GIB,
            reserved_bytes: 0,
            inodes: None,
        }),
        disk_budget: None,
        reclaimable_memory_bytes: 0,
        alone: None,
        cell_room: None,
        provisioning: Vec::new(),
        holds: Vec::new(),
        closures: Vec::new(),
        transient_work: None,
    }
}

fn sample(n: u64) -> MachineSample {
    let now = unix_time_ms();
    MachineSample {
        cpu: Measurement::measured(
            now,
            CpuPressure {
                utilization: 0.2 + (n % 7) as f64 * 0.01,
                user: 0.2,
                system: 0.0,
                logical_cores: 8,
                clusters: None,
            },
        ),
        memory: Measurement::measured(
            now,
            MachineMemory {
                total_bytes: 64 * GIB,
                available_bytes: 48 * GIB - (n % 5) * GIB / 8,
            },
        ),
        volume: Measurement::measured(
            now,
            MachineVolume {
                total_inodes: None,
                free_inodes: None,
                total_bytes: 1024 * GIB,
                free_bytes: 500 * GIB,
            },
        ),
        ..Default::default()
    }
}

async fn offers_over_the_window(
    room: AnnouncedRoom,
    reason: DeclineReason,
    detail: &'static str,
    request: CellRequest,
) -> (usize, u64) {
    let temp = tempfile::tempdir().unwrap();
    let orch = orchestrator(temp.path()).await;
    let fleet = orch.fleet.clone();
    let (sender, mut frames) = mpsc::unbounded_channel();
    let generation = fleet.attach_executor(sender);
    fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Room { seq: 1, room },
    );
    let offers = Arc::new(AtomicUsize::new(0));
    let machine = cairn_common::task::spawn({
        let fleet = fleet.clone();
        let offers = offers.clone();
        async move {
            while let Some(frame) = frames.recv().await {
                if let ExecutorMessage::Offer { entry_id, .. } = frame {
                    offers.fetch_add(1, Ordering::SeqCst);
                    fleet.handle_executor_message(
                        COLOCATED_EXECUTOR_ID,
                        generation,
                        ExecutorMessage::Decline {
                            entry_id,
                            reason,
                            detail: Some(detail.into()),
                            disk: None,
                        },
                    );
                }
            }
        }
    });
    let samples = cairn_common::task::spawn({
        let fleet = fleet.clone();
        async move {
            let mut tick = tokio::time::interval(SAMPLE_EVERY);
            let mut n = 0;
            loop {
                tick.tick().await;
                fleet.record_machine_sample(COLOCATED_EXECUTOR_ID, generation, sample(n));
                n += 1;
            }
        }
    });
    let waiting = cairn_common::task::spawn({
        let orch = orch.clone();
        async move { orch.fleet.submit(&*orch, request).await }
    });
    tokio::time::sleep(WINDOW).await;
    let offered = offers.load(Ordering::SeqCst);
    let reservations = fleet.placement_counters().totals().reservations;
    let ended = waiting.is_finished();
    for task in [machine, samples] {
        task.abort();
    }
    waiting.abort();
    assert!(
        !ended,
        "the request is still waiting at the end of the window"
    );
    (offered, reservations)
}

fn waiting_request(id: &str) -> CellRequest {
    let mut request = targeted_request("linux");
    request.request_id = id.into();
    request.executor = None;
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.resource_reservation.concurrency_units = 4;
    request.resource_reservation.memory_bytes = 4 * GIB;
    request.wait_horizon_unix_ms = unix_time_ms() + 10 * 60_000;
    request
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pressure_refusal_naming_no_condition_is_not_re_asked_on_every_sample() {
    let (offers, _) = offers_over_the_window(
        room(false),
        DeclineReason::Pressure,
        "frobnicator says no",
        waiting_request("loop-10-16-pressure"),
    )
    .await;
    assert!(
        (1..=AT_MOST).contains(&offers),
        "{offers} offers in {WINDOW:?} of samples every {SAMPLE_EVERY:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aged_request_refused_for_another_entrys_headroom_is_not_re_asked_on_every_sample() {
    let mut request = waiting_request("loop-11-15");
    request.waiting_since_unix_ms = unix_time_ms() - 20 * 60_000;
    let (offers, reservations) = offers_over_the_window(
        room(true),
        DeclineReason::Capacity,
        "holding headroom for entry X (waiting 22m)",
        request,
    )
    .await;
    assert!(
        (1..=AT_MOST).contains(&offers),
        "{offers} offers in {WINDOW:?} of samples every {SAMPLE_EVERY:?}"
    );
    assert!(
        reservations >= 1,
        "the aged request asked the full machine to hold room"
    );
}
