use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_common::executor_protocol::{
    Allowance, AnnouncedRoom, CellRequest, CompileSlots, ContainmentObservations, DiskRoom,
    EdgeDisposition, EdgeFingerprint, EdgeObservation, EffectClass, Fingerprint,
    FingerprintAlgorithm, MachineMemory, MemoryRoom, ObservedEffect, PositiveScope, ProbeVersion,
    RemotePlatform, CONTAINMENT_EDGE_DEFINITIONS,
};
use cairn_common::wire_vocabulary::{CellAdmissionKind, Measurement};
use cairn_fleet::placement_dispatch::JoinedDispatcher;
use cairn_fleet::preparation::ActivePlacementPolicy;
use cairn_fleet::reservation_plan::ReservationPlan;
use cairn_fleet::runtime::FleetRuntime;
use cairn_fleet::testing::{fleet_entry_at, spillable_request};
use cairn_fleet::{queue::NewEntry, unix_time_ms};

struct Counting;

static ALLOCATED: AtomicU64 = AtomicU64::new(0);
static LIVE: AtomicI64 = AtomicI64::new(0);

fn count(allocated: usize, freed: usize) {
    ALLOCATED.fetch_add(allocated as u64, Ordering::Relaxed);
    LIVE.fetch_add(allocated as i64 - freed as i64, Ordering::Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count(layout.size(), 0);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count(layout.size(), 0);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        count(0, layout.size());
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        count(new_size, layout.size());
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

const EXECUTORS: usize = 12;
const REQUESTS: usize = 500;
const GIB: u64 = 1 << 30;
const MIB: u64 = 1 << 20;

fn containment(executor: usize, now: u64) -> ContainmentObservations {
    let fingerprint = |inputs: &[_]| Fingerprint {
        algorithm: FingerprintAlgorithm::Sha256,
        digest: "0123456789abcdef".repeat(4),
        inputs: inputs.to_vec(),
    };
    ContainmentObservations {
        executor_build_id: format!("build-{executor}"),
        boot_generation: format!("boot-{executor}"),
        platform: Some(RemotePlatform::LinuxX86_64),
        current_fingerprints: CONTAINMENT_EDGE_DEFINITIONS
            .iter()
            .map(|edge| EdgeFingerprint {
                edge: edge.id,
                fingerprint: Some(fingerprint(edge.invalidation_inputs)),
            })
            .collect(),
        observations: CONTAINMENT_EDGE_DEFINITIONS
            .iter()
            .map(|edge| EdgeObservation {
                edge: edge.id,
                disposition: EdgeDisposition::Refused {
                    scope: PositiveScope {
                        executor_build_id: format!("build-{executor}"),
                        boot_generation: format!("boot-{executor}"),
                        platform: RemotePlatform::LinuxX86_64,
                        process_class: edge.key.process_class,
                        carrier: edge.key.carrier,
                        policy_mode: edge.key.policy_mode,
                        probe_version: ProbeVersion::V1,
                        claim_revision: edge.claim_revision,
                        invalidation_fingerprint: fingerprint(edge.invalidation_inputs),
                    },
                    observed: ObservedEffect {
                        effect: EffectClass::Read,
                        positive_control_passed: true,
                        detail: "the probe was refused as the sandbox profile requires".into(),
                    },
                },
                observed_at_unix_ms: now,
            })
            .collect(),
        signed_in_accounts: Vec::new(),
    }
}

fn full_room() -> AnnouncedRoom {
    AnnouncedRoom {
        slots: CompileSlots::of(8),
        compiling: 1,
        test_cores: 0,
        standing: Default::default(),
        cores: Allowance {
            limit: 8,
            committed: 8,
        },
        memory: Some(MemoryRoom {
            available_bytes: 60 * GIB,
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

fn waiting_request(n: usize) -> CellRequest {
    let mut request = spillable_request();
    request.request_id = format!("request-{n}");
    request.wait_horizon_unix_ms = unix_time_ms() + 60 * 60_000;
    request.resource_reservation.concurrency_units = 4;
    request.resource_reservation.memory_bytes = 4 * GIB;
    request
}

fn post_drains(fleet: &Arc<FleetRuntime<()>>, executors: usize, drained: impl Fn(usize) -> bool) {
    for n in 0..executors {
        let id = format!("executor-{n}");
        fleet.connections.lock().get_mut(&id).unwrap().drained = drained(n);
        fleet.refigure_after_facts(&id, |_| None);
    }
}

fn every_request_can_use_exactly(
    fleet: &FleetRuntime<()>,
    executors: &[String],
    usable: impl Fn(usize) -> bool,
) -> bool {
    let placing = fleet.lock_placing();
    placing.pending.len() == REQUESTS
        && placing.pending.keys().all(|entry_id| {
            placing.core.candidates(entry_id).is_some_and(|candidates| {
                executors
                    .iter()
                    .enumerate()
                    .all(|(n, id)| candidates.contains_key(id) == usable(n))
            })
        })
}

async fn cost_until(post: impl FnOnce(), committed: impl Fn() -> bool) -> (u64, Duration) {
    let (before, started) = (ALLOCATED.load(Ordering::Relaxed), Instant::now());
    post();
    while !committed() {
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "the posted facts never reached every waiting request"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    (
        ALLOCATED.load(Ordering::Relaxed) - before,
        started.elapsed(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refigure_burst_over_a_deep_queue_stays_cheap() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("refigure-cost.db").await);
    let fleet = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let now = unix_time_ms();
    for n in 0..EXECUTORS {
        let (id, mut entry) = fleet_entry_at(&format!("executor-{n}"), "linux", 0, &[], now);
        entry.advertisement.make_mut().capabilities.containment = Some(containment(n, now));
        Arc::make_mut(&mut entry.health).machine.memory = Measurement::measured(
            now,
            MachineMemory {
                total_bytes: 64 * GIB,
                available_bytes: 60 * GIB,
            },
        );
        entry.snapshots_received = 1;
        fleet.connections.lock().insert(id.clone(), entry);
        fleet.placement_room_posted(&id, 1, 1, full_room(), |_| None);
    }

    let policy = ActivePlacementPolicy::default_profile();
    let host = fleet.placement_join_scope(&policy, |_| None);
    let mut waiting = Vec::new();
    let (joining, joining_started) = (ALLOCATED.load(Ordering::Relaxed), Instant::now());
    let live = LIVE.load(Ordering::Relaxed);
    for n in 0..REQUESTS {
        let request = waiting_request(n);
        let plan = Arc::new(ReservationPlan::new(db.clone(), &request, None));
        let (entry_id, waiter) = fleet
            .queue
            .enqueue(
                NewEntry {
                    request: request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: cairn_fleet::seat::Seat::Ordinary,
                },
                now,
            )
            .expect("the request enqueues");
        let joined = JoinedDispatcher::new(&fleet, entry_id.clone());
        let deliveries = fleet
            .join_dispatcher(&entry_id, &request, Some(plan), &host)
            .await
            .expect("the request waits for room");
        waiting.push((joined, waiter, deliveries));
    }
    let joining_time = joining_started.elapsed();
    let joining = ALLOCATED.load(Ordering::Relaxed) - joining;
    let retained = (LIVE.load(Ordering::Relaxed) - live).max(0) as u64;
    assert_eq!(fleet.lock_placing().pending.len(), REQUESTS);
    let executors: Vec<String> = (0..EXECUTORS).map(|n| format!("executor-{n}")).collect();
    assert!(every_request_can_use_exactly(&fleet, &executors, |_| true));

    let (one, one_time) = cost_until(
        || post_drains(&fleet, 1, |_| true),
        || every_request_can_use_exactly(&fleet, &executors, |n| n != 0),
    )
    .await;
    let (burst, burst_time) = cost_until(
        || post_drains(&fleet, EXECUTORS, |n| n != 0),
        || every_request_can_use_exactly(&fleet, &executors, |n| n == 0),
    )
    .await;
    println!(
        "{EXECUTORS} executors x {REQUESTS} requests: joining {} MiB in {joining_time:?}; \
         retained {} MiB; one machine {} MiB in {one_time:?}; burst {} MiB in {burst_time:?}",
        joining / MIB,
        retained / MIB,
        one / MIB,
        burst / MIB,
    );
    for (what, bytes, limit_mib) in [
        ("joining the queue", joining, 500),
        ("waiting requests", retained, 100),
        ("one machine's new facts", one, 50),
        ("every machine's new facts", burst, 300),
    ] {
        assert!(
            bytes < limit_mib * MIB,
            "{what} took {} MiB, over the {limit_mib} MiB limit",
            bytes / MIB
        );
    }
    fleet.runner_stop.begin(unix_time_ms());
}
