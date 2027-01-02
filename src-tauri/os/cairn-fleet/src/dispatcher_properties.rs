use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant as StdInstant};

use cairn_common::executor_protocol::{
    Allowance, AnnouncedRoom, CellOutcome, CellRequest, CompileSlots, DeclineReason, DiskRoom,
    ExecutorMessage, ExecutorSelector, GitObjectFormat, GithubCredentialEvidence,
    GithubCredentialState, HostPressureCondition, MachineRole, MemoryRoom,
    NestedSandboxProbeContext, PlacementMobility, PlacementPolicyEvidence, PlacementWorkClass,
    ProjectCapability, ProjectPlacementRequirements, ProvisioningRoomHold, RepositoryLocator,
    RoomClosure, RoomScope, SandboxCapabilityEvidence, SandboxLauncherClass,
    EXECUTOR_PROGRESS_FRESHNESS_MS,
};
use cairn_common::executor_protocol::{
    HostMemoryDomain, SharedMemoryCommitment, SharedMemoryCommitments, SharedMemoryObservation,
};
use cairn_common::wire_vocabulary::{CellAdmissionKind, Measurement};
use tokio::sync::mpsc;

use super::*;
use crate::connection::ExecutorConnectionState;
use crate::host_memory;
use crate::placement_state::Delivery;
use crate::process_fit_tests::batch_item;
use crate::profile_reads;
use crate::reservation_plan::ReservationPlan;
use crate::resource_profiles::{self, narrow_identity};
use crate::runtime::FleetRuntime;
use crate::testing::{fleet_entry_at, measured_at, spillable_request, targeted_request};
use crate::{queue, unix_time_ms};
use cairn_common::executor_protocol::{
    CellCommandClass, CellExecutionMeta, CommandResourceIdentity, CpuPressure, MachineMemory,
    MachineSample, MachineVolume, ProcessBatch, ProcessBatchExecution, ProcessBatchItem,
    ProcessSandboxMode,
};
use std::collections::HashMap;

type SnapshotHook = futures_util::future::BoxFuture<'static, ()>;
type Fleet = FleetRuntime<SnapshotHook>;

fn take_snapshot_hook(fleet: &Arc<Fleet>) -> Option<SnapshotHook> {
    fleet.lock_placing().after_snapshot.take()
}

#[derive(Default)]
struct Host(std::sync::Mutex<Option<futures_util::future::BoxFuture<'static, ()>>>);

impl PlacementJoinHost for Host {
    fn ensure_placing_task(&self) {}
    fn cadence_lane(&self, _: &crate::RequestIdentity) -> Option<(String, String)> {
        None
    }
    fn after_snapshot(&self) -> Option<futures_util::future::BoxFuture<'static, ()>> {
        self.0.lock().unwrap().take()
    }
    fn refusal_policy(&self, request: &CellRequest) -> PlacementPolicyEvidence {
        crate::preparation::ActivePlacementPolicy::default_profile().evidence(request, false)
    }
    fn pipe_floor_refuses(&self, _: &CellRequest, _: u64) -> bool {
        false
    }
    fn seat_snapshot(&self, _: &crate::RequestIdentity) -> crate::coalescing::SeatSnapshot {
        crate::seat::Seat::Ordinary.into()
    }
    fn room_refused(&self, _: Vec<String>) {}
}

type Joined<'a> = crate::placement_dispatch::JoinedDispatcher<'a, SnapshotHook>;

const GIB: u64 = 1 << 30;

fn room(free_cores: u64, available_gib: u64) -> AnnouncedRoom {
    AnnouncedRoom {
        slots: CompileSlots::of(8),
        compiling: u32::from(free_cores < 8),
        test_cores: 0,
        standing: Default::default(),
        cores: Allowance {
            limit: 8,
            committed: 8 - free_cores,
        },
        memory: Some(MemoryRoom {
            available_bytes: available_gib * GIB,
            owed_bytes: 0,
            total_bytes: 1024 * GIB,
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

fn attach(
    fleet: &Fleet,
    id: &str,
    os: &str,
    edit: impl FnOnce(&mut ExecutorConnectionState),
) -> (u64, mpsc::UnboundedReceiver<ExecutorMessage>) {
    let now = unix_time_ms();
    let (id, mut entry) = fleet_entry_at(id, os, 0, &[], now);
    let (sender, receiver) = mpsc::unbounded_channel();
    entry.sender = sender;
    entry.snapshots_received = 1;
    edit(&mut entry);
    let generation = entry.generation;
    fleet.connections.lock().insert(id, entry);
    (generation, receiver)
}

fn announce(fleet: &Fleet, id: &str, room: AnnouncedRoom) {
    let (generation, seq) = {
        let connections = fleet.connections.lock();
        let entry = &connections[id];
        (
            entry.generation,
            entry.room.as_ref().map_or(0, |held| held.seq) + 1,
        )
    };
    assert!(!fleet.post_placement_room(id, generation, seq, room, |_| {}));
}

fn machine(
    fleet: &Fleet,
    id: &str,
    os: &str,
    edit: impl FnOnce(&mut ExecutorConnectionState),
    room_now: AnnouncedRoom,
) -> Arc<AtomicUsize> {
    let (_, frames) = attach(fleet, id, os, edit);
    announce(fleet, id, room_now);
    ignore_offers(frames)
}

fn ignore_offers(mut frames: mpsc::UnboundedReceiver<ExecutorMessage>) -> Arc<AtomicUsize> {
    let offers = Arc::new(AtomicUsize::new(0));
    cairn_common::task::spawn({
        let offers = offers.clone();
        async move {
            while let Some(frame) = frames.recv().await {
                if matches!(frame, ExecutorMessage::Offer { .. }) {
                    offers.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
    });
    offers
}

fn refusing(fleet: &Fleet, id: &str, os: &str, room_now: AnnouncedRoom) -> Arc<AtomicUsize> {
    machine(fleet, id, os, |_| {}, room_now)
}

fn new_entry(request: &CellRequest) -> queue::NewEntry {
    queue::NewEntry {
        request: request.clone(),
        admission_kind: CellAdmissionKind::Command,
        interactive: false,
        execution_residency: None,
        hosted_work: None,
        seat: crate::seat::Seat::Ordinary,
    }
}

#[allow(clippy::result_large_err)]
async fn lands(fleet: &Fleet, request: &CellRequest) -> Result<String, CellOutcome> {
    tokio::time::timeout(
        Duration::from_secs(30),
        place_through_dispatcher(fleet, request, None),
    )
    .await
    .expect("the dispatcher answers within the request's horizon")
    .map(|placement| placement.selected.executor_id)
}

fn work(fleet: &Fleet) -> crate::counters::PlacementCounts {
    fleet.placement_counters().totals()
}
async fn settled(fleet: &Fleet) {
    let deadline = StdInstant::now() + Duration::from_secs(60);
    let mut last = work(fleet);
    let mut still = 0;
    while still < 3 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let now = work(fleet);
        if now == last {
            still += 1;
        } else {
            still = 0;
            last = now;
        }
        assert!(StdInstant::now() < deadline, "the dispatcher never settled");
    }
}

fn movable(id: &str) -> CellRequest {
    let mut request = targeted_request("linux");
    request.executor = None;
    request.placement_mobility = PlacementMobility::SpillEligible;
    request.request_id = id.into();
    request.repository = RepositoryLocator::ManagedObjects {
        project_id: "p".into(),
        repository_id: "repo".into(),
        object_format: GitObjectFormat::Sha1,
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 60 * 60_000;
    request.resource_reservation.concurrency_units = 4;
    request.resource_reservation.memory_bytes = 4 * GIB;
    request
}
async fn join<'a>(
    fleet: &'a Fleet,
    request: &CellRequest,
    host: &impl PlacementJoinHost,
) -> (
    Joined<'a>,
    tokio::sync::oneshot::Receiver<CellOutcome>,
    Result<mpsc::UnboundedReceiver<crate::placement_state::Delivery>, CellOutcome>,
) {
    join_with_plan(fleet, request, None, host).await
}

async fn join_with_plan<'a>(
    fleet: &'a Fleet,
    request: &CellRequest,
    plan: Option<Arc<ReservationPlan>>,
    host: &impl PlacementJoinHost,
) -> (
    Joined<'a>,
    tokio::sync::oneshot::Receiver<CellOutcome>,
    Result<mpsc::UnboundedReceiver<crate::placement_state::Delivery>, CellOutcome>,
) {
    let (entry_id, _waiter) = fleet
        .queue
        .enqueue(new_entry(request), unix_time_ms())
        .expect("the request enqueues");

    let joined = Joined::new(fleet, entry_id.clone());
    let deliveries = fleet.join_dispatcher(&entry_id, request, plan, host).await;
    (joined, _waiter, deliveries)
}

async fn next_delivery(
    deliveries: &mut mpsc::UnboundedReceiver<crate::placement_state::Delivery>,
) -> crate::placement_state::Delivery {
    tokio::time::timeout(Duration::from_secs(10), deliveries.recv())
        .await
        .expect("the dispatcher tells the entry something within ten seconds")
        .expect("the entry's channel stays open")
}
fn candidates(fleet: &Fleet, entry_id: &str) -> Vec<String> {
    let mut machines: Vec<_> = fleet
        .lock_placing()
        .core
        .candidates(entry_id)
        .into_iter()
        .flat_map(|c| c.keys().cloned())
        .collect();
    machines.sort();
    machines
}

async fn candidacy(fleet: &Fleet, entry_id: &str, expected: &[&str]) {
    let deadline = StdInstant::now() + Duration::from_secs(5);
    loop {
        let now = candidates(fleet, entry_id);
        if now == expected {
            return;
        }
        assert!(
            StdInstant::now() < deadline,
            "{entry_id} is a candidate on {now:?}, not {expected:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_lands_only_on_a_role_that_takes_batches() {
    let roles = [
        ("publisher", MachineRole::PublishOnly),
        ("services", MachineRole::ServicesOnly),
        ("inference", MachineRole::InferenceOnly),
        ("explicit", MachineRole::ExplicitOnly),
        ("builds", MachineRole::BuildsOnly),
    ];
    for with_builds in [true, false] {
        let fleet = Fleet::default().open_admission_for_test();
        let mut offers = Vec::new();
        for (id, role) in roles {
            if role == MachineRole::BuildsOnly && !with_builds {
                continue;
            }
            let (_, frames) = attach(&fleet, id, "linux", |entry| {
                entry.machine_role = role;
            });
            let roomy = if role == MachineRole::BuildsOnly {
                20
            } else {
                400
            };
            announce(&fleet, id, room(8, roomy));
            offers.push(ignore_offers(frames));
        }
        let landed = lands(&fleet, &movable("agent-batch")).await;
        if with_builds {
            assert_eq!(landed.ok().as_deref(), Some("builds"));
        } else {
            assert!(
                matches!(landed, Err(CellOutcome::Unavailable { .. })),
                "{landed:?}"
            );
        }
        let mut named = movable("named-agent-batch");
        named.placement_work_class = PlacementWorkClass::AgentSessions;
        named.executor = Some(ExecutorSelector {
            name: Some("explicit".into()),
            ..Default::default()
        });
        named.explicit_executor_name = Some("explicit".into());
        assert_eq!(
            lands(&fleet, &named).await.ok().as_deref(),
            Some("explicit")
        );
        settled(&fleet).await;
        let offered: usize = offers.iter().map(|o| o.load(Ordering::SeqCst)).sum();
        assert_eq!(offered, 0, "assignment alone offers nothing to anyone");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_github_credential_floor_holds_against_more_room() {
    let fleet = Fleet::default().open_admission_for_test();
    let credential = |state| {
        move |entry: &mut ExecutorConnectionState| {
            entry
                .advertisement
                .make_mut()
                .capabilities
                .github_credential = Some(GithubCredentialEvidence {
                state,
                measured_at_unix_ms: unix_time_ms(),
                probed_repositories: Vec::new(),
                repositories: Vec::new(),
                accepts_requests: false,
            });
        }
    };
    machine(
        &fleet,
        "no-credential",
        "linux",
        credential(GithubCredentialState::Absent {
            reason: "no credential helper answers for https://github.com".into(),
        }),
        room(8, 400),
    );
    machine(
        &fleet,
        "credential",
        "linux",
        credential(GithubCredentialState::Available {
            account: Some("bleugreen".into()),
            verified_against: None,
            note: None,
        }),
        room(8, 20),
    );

    let landed = lands(&fleet, &movable("public")).await;
    assert_eq!(
        landed.ok().as_deref(),
        Some("no-credential"),
        "the counterfactual: the most room left wins"
    );
    let mut private = movable("private");
    *private.project_requirements = ProjectPlacementRequirements {
        capabilities: vec![ProjectCapability::GithubCredential],
        ..ProjectPlacementRequirements::default()
    };
    let landed = lands(&fleet, &private).await;
    assert_eq!(landed.ok().as_deref(), Some("credential"));
}

#[tokio::test]
async fn a_machine_is_judged_by_the_repositories_each_project_needs() {
    use cairn_common::executor_protocol::{
        GithubRepositoryAccess, GithubRepositoryEvidence, PlacementRejectionReason,
    };
    const PUBLIC: &str = "https://github.com/bleugreen/turso";
    const PRIVATE: &str = "https://github.com/bleugreen/tm-cards";
    let absent = || GithubCredentialState::Absent {
        reason: "no credential helper answers".into(),
    };
    let available = || GithubCredentialState::Available {
        account: None,
        verified_against: None,
        note: None,
    };
    let refused = || GithubRepositoryAccess::Refused {
        reason: "could not read Username".into(),
    };
    let unsettled = || GithubRepositoryAccess::Unsettled {
        reason: "timed out".into(),
    };
    for (case, state, learned, access, refuses) in [
        (
            "a public repository GitHub is refusing",
            absent(),
            Some(PUBLIC),
            Some(GithubRepositoryAccess::Public {
                note: Some("could not read Username".into()),
            }),
            false,
        ),
        (
            "a private one",
            absent(),
            Some(PRIVATE),
            Some(refused()),
            true,
        ),
        (
            "a token that covers other repositories",
            available(),
            Some(PRIVATE),
            Some(refused()),
            true,
        ),
        (
            "access without a helper",
            absent(),
            Some(PRIVATE),
            Some(GithubRepositoryAccess::Readable),
            false,
        ),
        (
            "nothing settled",
            absent(),
            Some(PRIVATE),
            Some(unsettled()),
            false,
        ),
        (
            "an executor that reports no repositories",
            absent(),
            Some(PRIVATE),
            None,
            true,
        ),
        ("no repository was named", absent(), None, None, true),
    ] {
        let (_, mut entry) = fleet_entry_at("m", "linux", 0, &[], unix_time_ms());
        entry
            .advertisement
            .make_mut()
            .capabilities
            .github_credential = Some(GithubCredentialEvidence {
            state,
            measured_at_unix_ms: 1,
            probed_repositories: Vec::new(),
            repositories: access
                .map(|access| GithubRepositoryEvidence {
                    repository: learned.unwrap().into(),
                    access,
                })
                .into_iter()
                .collect(),
            accepts_requests: false,
        });
        entry.learned_repositories =
            Arc::new([("p".to_string(), vec![learned.map(str::to_string)])].into());
        let mut request = movable("lane");
        request.project_id = "p".into();
        request.project_requirements.includes_learned = true;
        let verdict = |request: &CellRequest| {
            matches!(
                crate::connection::candidate_rejection(
                    &entry,
                    crate::eligibility::PlacementScope::of(request),
                    unix_time_ms()
                ),
                Some(PlacementRejectionReason::GithubCredentialMissing { .. })
            )
        };
        assert_eq!(verdict(&request), refuses, "{case}");
        request.project_requirements.includes_learned = false;
        assert!(!verdict(&request), "{case}: work preparation never stamped");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forgetting_a_requirement_reaches_work_already_waiting() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("learned-queued.db").await);
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    fleet.learned_requirements.attach(db).await.unwrap();
    fleet
        .learn_project_requirement(
            "p",
            ProjectCapability::GithubCredential,
            Some("https://github.com/bleugreen/turso".into()),
            "local",
            "observation",
        )
        .await;
    for (id, state) in [
        (
            "with",
            GithubCredentialState::Available {
                account: None,
                verified_against: None,
                note: None,
            },
        ),
        (
            "without",
            GithubCredentialState::Absent {
                reason: "no credential helper answers".into(),
            },
        ),
    ] {
        machine(
            &fleet,
            id,
            "linux",
            |entry| {
                entry
                    .advertisement
                    .make_mut()
                    .capabilities
                    .github_credential = Some(GithubCredentialEvidence {
                    state,
                    measured_at_unix_ms: unix_time_ms(),
                    probed_repositories: Vec::new(),
                    repositories: Vec::new(),
                    accepts_requests: false,
                });
            },
            room(0, 400),
        );
    }
    fleet.stamp_learned_repositories();
    let mut request = movable("waiting");
    request.project_id = "p".into();
    request.project_requirements.includes_learned = true;
    let (joined, _waiter, deliveries) = join(&fleet, &request, &Host::default()).await;
    let _deliveries = deliveries.unwrap();
    candidacy(&fleet, &joined.entry_id, &["with"]).await;
    fleet.forget_learned_requirement("p", None).await.unwrap();
    fleet.refigure_after_all_facts(take_snapshot_hook);
    candidacy(&fleet, &joined.entry_id, &["with", "without"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_project_setup_gate_holds_against_more_room() {
    let fleet = Fleet::default().open_admission_for_test();
    let toolchains = |names: &'static [&'static str]| {
        move |entry: &mut ExecutorConnectionState| {
            entry.advertisement.make_mut().capabilities.toolchains =
                names.iter().map(|name| name.to_string()).collect();
        }
    };
    machine(&fleet, "bare", "linux", toolchains(&[]), room(8, 400));
    machine(&fleet, "ready", "linux", toolchains(&["bun"]), room(8, 20));

    assert_eq!(
        lands(&fleet, &movable("no-setup")).await.ok().as_deref(),
        Some("bare"),
        "the counterfactual: the most room left wins"
    );
    let mut request = movable("bun-setup");
    *request.project_requirements = ProjectPlacementRequirements {
        setup_toolchains: vec!["bun".into()],
        ..ProjectPlacementRequirements::default()
    };
    assert_eq!(lands(&fleet, &request).await.ok().as_deref(), Some("ready"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pinned_request_ignores_a_roomier_machine() {
    let fleet = Fleet::default().open_admission_for_test();
    machine(&fleet, "pinned-home", "linux", |_| {}, room(4, 20));
    machine(&fleet, "roomy", "linux", |_| {}, room(8, 400));
    let mut request = movable("pinned");
    request.pinned_executor_id = Some("pinned-home".into());
    assert_eq!(
        lands(&fleet, &request).await.ok().as_deref(),
        Some("pinned-home")
    );
    assert_eq!(
        lands(&fleet, &movable("unpinned")).await.ok().as_deref(),
        Some("roomy"),
        "the counterfactual"
    );
}

fn nesting(capable: bool, floored: bool) -> SandboxCapabilityEvidence {
    let context = NestedSandboxProbeContext {
        launcher: SandboxLauncherClass::Unconfined,
        credential_floor_sha256: floored.then(|| "f1007f1007f1007".into()),
        outer_profile_sha256: floored.then(|| "outer".into()),
        fingerprint: Some("f".into()),
        measured_at_unix_ms: 1,
    };
    SandboxCapabilityEvidence {
        cairn_sandboxed_marker: false,
        nested_sandbox_write_available: capable,
        nested_sandbox_write_detail: if capable {
            "live probe succeeded".into()
        } else {
            "outer profile inherited: a confined process cannot apply a second profile".into()
        },
        nested_sandbox_write_context: Some(context),
        violation_recovery: None,
    }
}

fn with_sandbox(evidence: SandboxCapabilityEvidence) -> impl FnOnce(&mut ExecutorConnectionState) {
    move |entry| {
        entry.advertisement.make_mut().capabilities.sandbox = Some(evidence);
    }
}

fn nested_sandbox_lane(id: &str) -> CellRequest {
    let mut request = movable(id);
    request.executor = Some(ExecutorSelector {
        os: Some("macos".into()),
        requires_macos_nested_sandbox_write: true,
        ..ExecutorSelector::default()
    });
    request.wait_horizon_unix_ms = unix_time_ms() + 3_000;
    request
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_macos_refusal_names_the_excluded_mac_and_the_capability_it_lacks() {
    let fleet = Fleet::default().open_admission_for_test();
    machine(
        &fleet,
        "mac-without",
        "macos",
        with_sandbox(nesting(false, false)),
        room(8, 400),
    );
    machine(&fleet, "linux-box", "linux", |_| {}, room(8, 400));
    let Err(CellOutcome::Unavailable { diagnostic, .. }) =
        lands(&fleet, &nested_sandbox_lane("lane")).await
    else {
        panic!("no Mac can nest, so the lane is refused");
    };
    assert!(diagnostic.contains("mac-without"), "{diagnostic}");
    assert!(diagnostic.contains("nested Seatbelt write"), "{diagnostic}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lane_needing_nesting_prefers_a_capable_mac_to_a_floored_one() {
    let fleet = Fleet::default().open_admission_for_test();
    machine(
        &fleet,
        "mac-floored",
        "macos",
        with_sandbox(nesting(false, true)),
        room(8, 400),
    );
    machine(
        &fleet,
        "mac-capable",
        "macos",
        with_sandbox(nesting(true, false)),
        room(8, 20),
    );
    assert_eq!(
        lands(&fleet, &nested_sandbox_lane("lane"))
            .await
            .ok()
            .as_deref(),
        Some("mac-capable")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_room_frame_repeating_its_figures_offers_work_admit_turned_away() {
    let fleet = Fleet::default().open_admission_for_test();
    let (generation, frames) = attach(&fleet, "x", "linux", |_| {});
    fleet.dispatcher_attached("x", generation, placement_facts, |_| {});
    announce(&fleet, "x", room(0, 500));
    let mut request = movable("pinned-to-x");
    request.pinned_executor_id = Some("x".into());
    let (joined, _waiter, deliveries) = join(&fleet, &request, &Host::default()).await;
    let mut deliveries = match deliveries {
        Ok(deliveries) => deliveries,
        Err(outcome) => panic!("refused: {outcome:?}"),
    };
    candidacy(&fleet, &joined.entry_id, &["x"]).await;
    settled(&fleet).await;

    let clock = fleet.link_clock("x", generation).expect("x is attached");
    clock.stage(EXECUTOR_PROGRESS_FRESHNESS_MS + 1_000, 0);
    announce(&fleet, "x", room(8, 500));
    settled(&fleet).await;
    assert!(
        deliveries.try_recv().is_err(),
        "the stale link is turned away"
    );

    clock.stage(0, 0);
    announce(&fleet, "x", room(8, 500));
    match next_delivery(&mut deliveries).await {
        crate::placement_state::Delivery::Assigned(assignment) => {
            assert_eq!(assignment.executor_id, "x")
        }
        other => panic!("{other:?}"),
    }
    drop(frames);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn work_joining_while_its_machine_is_braked_or_provisioning_waits_for_it() {
    for condition in ["braked", "provisioning"] {
        let fleet = Fleet::default().open_admission_for_test();
        let request = movable(&format!("transient-{condition}"));
        let mut held = room(8, 500);
        if condition == "braked" {
            held.closures.push(RoomClosure {
                scope: RoomScope::NonInteractive,
                reason: DeclineReason::Pressure,
                detail: None,
                disk: None,
                conditions: vec![HostPressureCondition::CpuUtilization {
                    attribution: None,
                    utilization: 0.97,
                    entry_utilization: 0.9,
                    clear_utilization: 0.8,
                    state_since_unix_ms: unix_time_ms(),
                    measured_at_unix_ms: unix_time_ms(),
                }],
            });
        } else {
            held.provisioning.push(ProvisioningRoomHold {
                project_id: request.project_id.clone(),
                request_id: "another".into(),
                since_unix_ms: unix_time_ms(),
            });
        }
        refusing(&fleet, "m", "linux", held);
        let (_joined, _waiter, deliveries) = join(&fleet, &request, &Host::default()).await;
        let mut deliveries = match deliveries {
            Ok(deliveries) => deliveries,
            Err(outcome) => panic!("{condition}: refused at join: {outcome:?}"),
        };
        announce(&fleet, "m", room(8, 500));
        match next_delivery(&mut deliveries).await {
            crate::placement_state::Delivery::Assigned(assignment) => {
                assert_eq!(assignment.executor_id, "m", "{condition}")
            }
            other => panic!("{condition}: {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_machine_attached_while_an_entry_joins_becomes_its_candidate() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    refusing(&fleet, "a", "linux", room(0, 500));
    let host = Host(std::sync::Mutex::new(Some(Box::pin({
        let fleet = fleet.clone();
        async move {
            let (generation, frames) = attach(&fleet, "b", "linux", |_| {});
            assert!(!fleet.dispatcher_attached("b", generation, placement_facts, |_| {}));
            announce(&fleet, "b", room(0, 500));
            ignore_offers(frames);
        }
    }))));
    let request = movable("joins-during-attach");
    let (joined, _waiter, deliveries) = join(&fleet, &request, &host).await;
    assert!(deliveries.is_ok(), "parks");
    candidacy(&fleet, &joined.entry_id, &["a", "b"]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_re_driven_at_boot_before_any_machine_attaches_lands_when_one_does() {
    let fleet = Fleet::default().open_admission_for_test();
    fleet.declare_enrolled_remote("m", "m", "linux", "x86_64");
    let request = movable("re-driven-at-boot");
    let (joined, _waiter, deliveries) = join(&fleet, &request, &Host::default()).await;
    let mut deliveries = match deliveries {
        Ok(deliveries) => deliveries,
        Err(outcome) => panic!("refused at boot: {outcome:?}"),
    };
    let (generation, frames) = attach(&fleet, "m", "linux", |_| {});
    assert!(fleet.dispatcher_attached("m", generation, placement_facts, |_| {}));
    fleet
        .refigure(
            &Refigure::Changed(RefigureScope::machine("m")),
            |_| None,
            || None,
            |_| {},
        )
        .await;
    candidacy(&fleet, &joined.entry_id, &["m"]).await;
    announce(&fleet, "m", room(8, 500));
    match next_delivery(&mut deliveries).await {
        Delivery::Assigned(assignment) => {
            assert_eq!(assignment.executor_id, "m")
        }
        other => panic!("{other:?}"),
    }
    drop(frames);
}

#[allow(clippy::result_large_err)]
async fn place_through_dispatcher(
    pool: &Fleet,
    request: &CellRequest,
    plan: Option<Arc<ReservationPlan>>,
) -> Result<Placement, CellOutcome> {
    place_with_host(pool, request, plan, &Host::default()).await
}

#[allow(clippy::result_large_err)]
async fn place_with_host(
    pool: &Fleet,
    request: &CellRequest,
    plan: Option<Arc<ReservationPlan>>,
    host: &Host,
) -> Result<Placement, CellOutcome> {
    let (entry_id, _waiter) = pool
        .queue
        .enqueue(new_entry(request), unix_time_ms())
        .unwrap();
    let guard = Joined::new(pool, entry_id);
    pool.await_assignment(&guard.entry_id, request, plan.as_ref(), &mut None, host)
        .await
}

fn announce_posted_rooms(pool: &Fleet) {
    let rooms: Vec<_> = pool
        .connections
        .lock()
        .iter()
        .map(|(id, entry)| {
            let mut room = sized_room(512 * GIB, 64);
            if let Some(memory) = entry.health.machine.memory.value() {
                room.memory = Some(MemoryRoom {
                    total_bytes: memory.total_bytes,
                    available_bytes: memory.available_bytes,
                    owed_bytes: 0,
                });
            } else {
                room.memory.as_mut().unwrap().available_bytes = 512 * GIB;
            }
            (id.clone(), room)
        })
        .collect();
    for (id, room) in rooms {
        announce(pool, &id, room);
    }
}

async fn process_fit_fleet(
    db_name: &str,
    other_total: u64,
    other_drained: bool,
) -> (Arc<Fleet>, Arc<cairn_db::storage::LocalDb>, CellRequest) {
    const GIB: u64 = 1024 * 1024 * 1024;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db(db_name).await);
    let identity = CommandResourceIdentity {
        version: 1,
        key: "rust-tests:never-seen".into(),
        suite: Some("rust-tests".into()),
    };
    let pool = Arc::new(Fleet::default().open_admission_for_test());
    let now = unix_time_ms();
    let mut connections = HashMap::new();
    let mut measured_on = None;
    for (id, total) in [("bgsrv-ub", 13_000_000_000_u64), ("other", other_total)] {
        let (id, mut entry) = fleet_entry_at(id, "linux", 0, &[], now);
        entry
            .advertisement
            .make_mut()
            .capabilities
            .memory_budget_bytes = Some(total / 100 * 85);
        measured_at(&mut entry, 0.01, total - 3 * GIB, 500 * GIB, now);
        Arc::make_mut(&mut entry.health).machine.memory = Measurement::measured(
            now,
            MachineMemory {
                total_bytes: total,
                available_bytes: total - 3 * GIB,
            },
        );
        Arc::make_mut(&mut entry.health)
            .memory_record
            .standing_bytes = Some(2 * GIB);
        entry.drained = id == "other" && other_drained;
        measured_on.get_or_insert_with(|| {
            ReservationPlan::context_for(
                &entry.identity.device_id,
                &entry.identity.executor_id,
                &entry.advertisement.capabilities,
            )
        });
        connections.insert(id, entry);
    }
    *pool.connections.lock() = connections;
    let mut request = spillable_request();
    request.command_class = cairn_common::executor_protocol::CellCommandClass::CargoTest;
    let suite =
        resource_profiles::suite_key(&request.project_id, Some(&identity), request.command_class);
    resource_profiles::observe_suite(
        db.clone(),
        suite.as_deref(),
        CellCommandClass::CargoTest,
        &measured_on.unwrap(),
        &CellExecutionMeta {
            stop: None,
            peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                bytes: 10 * GIB,
                name: Some("rustc".into()),
            }),
            ..resource_profiles::oom_killed_for_test(GIB, None, 0, 1)
        },
        resource_profiles::CompletionKind::Succeeded,
        resource_profiles::MachineAdmission::default(),
        resource_profiles::CompletedSource::default(),
    )
    .await;
    request.command_resource_identity = Some(identity);
    (pool, db, request)
}

#[tokio::test]
async fn a_process_whose_only_fitting_machine_is_drained_waits_for_it() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let (pool, db, request) = process_fit_fleet("process-fit-drained.db", 125 * GIB, true).await;
    announce_posted_rooms(&pool);
    let plan = Arc::new(ReservationPlan::new(db, &request, None));
    let placing = cairn_common::task::spawn({
        let pool = pool.clone();
        async move { place_through_dispatcher(&pool, &request, Some(plan)).await }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    if placing.is_finished() {
        panic!(
            "a drained machine that fits is worth waiting for: {:?}",
            placing.await
        );
    }

    pool.connections.lock().get_mut("other").unwrap().drained = false;
    assert!(pool.machine_facts_posted("other", |_| {}));
    pool.refigure(
        &Refigure::Changed(RefigureScope::machine("other")),
        |_| None,
        || None,
        |_| {},
    )
    .await;
    let placement = tokio::time::timeout(Duration::from_secs(5), placing)
        .await
        .expect("placed once the drain lifts")
        .expect("the placing task ends")
        .expect("the undrained machine takes it");
    assert_eq!(placement.selected.executor_id, "other");
}

#[tokio::test]
async fn a_process_larger_than_a_machine_is_placed_elsewhere_or_refused() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let select = |pool: Arc<Fleet>, db, request: CellRequest| async move {
        announce_posted_rooms(&pool);
        let plan = Arc::new(ReservationPlan::new(db, &request, None));
        tokio::time::timeout(
            Duration::from_secs(2),
            place_through_dispatcher(&pool, &request, Some(plan)),
        )
        .await
    };

    let (pool, db, request) = process_fit_fleet("process-fit-elsewhere.db", 125 * GIB, false).await;
    let placement = select(pool, db, request)
        .await
        .expect("assigned at once")
        .expect("the large machine takes it");
    assert_eq!(placement.selected.executor_id, "other");

    let (pool, db, request) = process_fit_fleet("process-fit-nowhere.db", 14 * GIB, false).await;
    let refusal = select(pool, db, request)
        .await
        .expect("refused at once")
        .expect_err("no machine can give one process 12.5 GiB");
    let CellOutcome::Unavailable { diagnostic, .. } = refusal else {
        panic!("a refusal, got {refusal:?}");
    };
    assert!(
        diagnostic.contains("no attached machine can hold one process of this work"),
        "{diagnostic}"
    );
}

#[tokio::test]
async fn a_stated_floor_no_machine_admits_is_refused_at_once_naming_each_machine() {
    use cairn_common::executor_protocol::StatedAdmission;
    const GIB: u64 = 1024 * 1024 * 1024;
    let (pool, db, request) = process_fit_fleet("stated-floor-nowhere.db", 32 * GIB, false).await;
    announce_posted_rooms(&pool);
    let batch = ProcessBatch {
        bucket_projection: None,
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: false,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items: vec![ProcessBatchItem {
            stop_grace_ms: None,
            execution: ProcessBatchExecution::Direct,
            program: "uv".into(),
            args: vec!["run".into(), "-".into()],
            stdin: Some("build()".into()),
            stated_admission: Some(StatedAdmission {
                class: None,
                memory_bytes: Some(64 * GIB),
                exclusive: false,
            }),
            ..batch_item()
        }],
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let mut request = request;
    request.command_resource_identity = None;
    request.command_class = CellCommandClass::Other;
    let plan = Arc::new(ReservationPlan::new(db, &request, Some(&batch)));
    let refusal = tokio::time::timeout(
        Duration::from_secs(2),
        place_through_dispatcher(&pool, &request, Some(plan)),
    )
    .await
    .expect("refused at once, never left to wait")
    .expect_err("no machine admits a 64 GiB floor");
    let CellOutcome::Unavailable { diagnostic, .. } = refusal else {
        panic!("a refusal, got {refusal:?}");
    };
    assert!(
        diagnostic.starts_with(
            "no attached machine admits this work's stated memory floor, so nothing ran: "
        ) && diagnostic.ends_with(
            "Lower `admission.memory` to what the work needs, or name a machine that admits it with `executor`."
        ),
        "{diagnostic}"
    );
    for machine in ["bgsrv-ub", "other"] {
        assert!(diagnostic.contains(machine), "{machine}: {diagnostic}");
    }
    assert_eq!(
        diagnostic
            .matches("its caller stated a 64.0 GiB memory floor, and this machine admits at most")
            .count(),
        2,
        "{diagnostic}"
    );
}

#[tokio::test]
async fn a_narrow_lane_is_placed_where_the_heavy_suite_cannot_be() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let select = |pool: Arc<Fleet>, db, request: CellRequest| async move {
        announce_posted_rooms(&pool);
        let plan = Arc::new(ReservationPlan::new(db, &request, None));
        tokio::time::timeout(
            Duration::from_secs(2),
            place_through_dispatcher(&pool, &request, Some(plan)),
        )
        .await
    };
    let narrowed = |mut request: CellRequest| {
        request.command_resource_identity = request
            .command_resource_identity
            .as_ref()
            .map(narrow_identity);
        request
    };

    let (pool, db, request) = process_fit_fleet("narrow-heavy.db", 14 * GIB, false).await;
    select(pool, db, request)
        .await
        .expect("refused at once")
        .expect_err("the heavy suite fits no machine");

    let (pool, db, request) = process_fit_fleet("narrow-cold.db", 14 * GIB, false).await;
    if let Ok(Err(refusal)) = select(pool, db, narrowed(request)).await {
        panic!("a cold narrow lane is deferred on the class prior, not refused: {refusal:?}");
    }

    let (pool, db, request) = process_fit_fleet("narrow-measured.db", 14 * GIB, false).await;
    let request = narrowed(request);
    let context = {
        let connections = pool.connections.lock();
        let entry = connections.get("bgsrv-ub").unwrap();
        ReservationPlan::context_for(
            &entry.identity.device_id,
            &entry.identity.executor_id,
            &entry.advertisement.capabilities,
        )
    };
    resource_profiles::observe_suite(
        db.clone(),
        resource_profiles::suite_key(
            &request.project_id,
            request.command_resource_identity.as_ref(),
            request.command_class,
        )
        .as_deref(),
        CellCommandClass::CargoTest,
        &context,
        &CellExecutionMeta {
            stop: None,
            peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                bytes: 3 * GIB,
                name: Some("rustc".into()),
            }),
            ..resource_profiles::oom_killed_for_test(GIB, None, 0, 1)
        },
        resource_profiles::CompletionKind::Succeeded,
        resource_profiles::MachineAdmission::default(),
        resource_profiles::CompletedSource::default(),
    )
    .await;
    select(pool, db, request)
        .await
        .expect("assigned at once")
        .expect("a small machine holds the narrow lane");
}

fn sized_room(total_bytes: u64, free_cores: u64) -> cairn_common::executor_protocol::AnnouncedRoom {
    use cairn_common::executor_protocol::{
        Allowance, AnnouncedRoom, CompileSlots, DiskRoom, MemoryRoom,
    };
    const GIB: u64 = 1 << 30;
    AnnouncedRoom {
        slots: CompileSlots::of(64),
        compiling: u32::try_from((64 - free_cores).div_ceil(8)).unwrap(),
        test_cores: 0,
        standing: Default::default(),
        cores: Allowance {
            limit: 64,
            committed: 64 - free_cores,
        },
        memory: Some(MemoryRoom {
            available_bytes: total_bytes - 3 * GIB,
            owed_bytes: 0,
            total_bytes,
        }),
        memory_budget: None,
        disk: Some(DiskRoom {
            free_bytes: 10_000 * GIB,
            watermark_bytes: GIB,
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

#[tokio::test]
async fn joining_compile_refigures_when_residents_start_or_stop() {
    use cairn_common::executor_protocol::CompileSlots;
    const GIB: u64 = 1 << 30;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("join-resident-width.db").await);
    for (before, after) in [(0, 2), (2, 0)] {
        let pool = Arc::new(Fleet::default().open_admission_for_test());
        let now = unix_time_ms();
        let (id, mut machine) = fleet_entry_at("compile", "linux", 0, &[], now);
        machine.advertisement.make_mut().capabilities.logical_cores = 12;
        measured_at(&mut machine, 0.01, 120 * GIB, 500 * GIB, now);
        pool.connections.lock().insert(id, machine);
        let room = |standing| {
            let mut room = sized_room(128 * GIB, 64);
            room.slots = CompileSlots::net(12, standing);
            room.cores.limit = 12;
            room.cores.committed = u64::from(standing);
            room.standing.cores = standing;
            room
        };
        announce(&pool, "compile", room(before));
        let next = room(after);
        let host = Host(std::sync::Mutex::new(Some(Box::pin({
            let pool = pool.clone();
            async move { announce(&pool, "compile", next) }
        }))));
        let mut request = spillable_request();
        request.command_class = CellCommandClass::CargoCheck;
        request.wait_horizon_unix_ms = now + 30_000;
        let plan = Arc::new(ReservationPlan::new(db.clone(), &request, None));
        let placement = tokio::time::timeout(
            Duration::from_secs(5),
            place_with_host(&pool, &request, Some(plan), &host),
        )
        .await
        .expect("joins without waiting for another room")
        .expect("the current slot fits");
        assert_eq!(
            placement.reservation.unwrap().reservation.concurrency_units,
            12 - after,
            "resident cores changed from {before} to {after}"
        );
    }
}

async fn joined<'a>(
    pool: &'a Fleet,
    request: &CellRequest,
    plan: Arc<ReservationPlan>,
) -> (
    (Joined<'a>, tokio::sync::oneshot::Receiver<CellOutcome>),
    mpsc::UnboundedReceiver<Delivery>,
) {
    let (entry_id, waiter) = pool
        .queue
        .enqueue(new_entry(request), unix_time_ms())
        .unwrap();
    let guard = Joined::new(pool, entry_id);
    let deliveries = pool
        .join_dispatcher(&guard.entry_id, request, Some(plan), &Host::default())
        .await
        .unwrap_or_else(|outcome| panic!("waits rather than {outcome:?}"));
    ((guard, waiter), deliveries)
}

async fn assigned_within(deliveries: &mut mpsc::UnboundedReceiver<Delivery>) -> Option<String> {
    match tokio::time::timeout(Duration::from_millis(500), deliveries.recv()).await {
        Err(_) => None,
        Ok(Some(Delivery::Assigned(assignment))) => Some(assignment.executor_id),
        Ok(other) => panic!("an assignment or nothing, not {other:?}"),
    }
}

#[tokio::test]
async fn a_cold_compile_waits_for_a_busy_larger_machine_instead_of_taking_deferred_room() {
    const GIB: u64 = 1024 * 1024 * 1024;
    const SMALL: u64 = 12_992_276_070;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-prior-busy.db").await);
    let pool = Arc::new(Fleet::default().open_admission_for_test());
    let now = unix_time_ms();
    let mut connections = HashMap::new();
    let mut small = None;
    for (id, total) in [("bgsrv-ub", SMALL), ("bbs", 62 * GIB)] {
        let (id, mut entry) = fleet_entry_at(id, "linux", 0, &[], now);
        entry
            .advertisement
            .make_mut()
            .capabilities
            .memory_budget_bytes = Some(total / 100 * 85);
        measured_at(&mut entry, 0.01, total - 3 * GIB, 500 * GIB, now);
        Arc::make_mut(&mut entry.health).machine.memory = Measurement::measured(
            now,
            MachineMemory {
                total_bytes: total,
                available_bytes: total - 3 * GIB,
            },
        );
        Arc::make_mut(&mut entry.health)
            .memory_record
            .standing_bytes = Some(5 * GIB / 2);
        small.get_or_insert_with(|| {
            ReservationPlan::context_for(
                &entry.identity.device_id,
                &entry.identity.executor_id,
                &entry.advertisement.capabilities,
            )
        });
        connections.insert(id, entry);
    }
    *pool.connections.lock() = connections;
    let mut request = spillable_request();
    request.command_class = CellCommandClass::CargoCheck;
    request.wait_horizon_unix_ms = now + 600_000;
    resource_profiles::observe_suite(
        db.clone(),
        Some(&format!("{}/rust-tests", request.project_id)),
        CellCommandClass::CargoTest,
        &small.unwrap(),
        &CellExecutionMeta {
            stop: None,
            peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                bytes: 9_910_000_000,
                name: Some("rustc".into()),
            }),
            ..resource_profiles::oom_killed_for_test(GIB, None, 0, 1)
        },
        resource_profiles::CompletionKind::Failed,
        resource_profiles::MachineAdmission::default(),
        resource_profiles::CompletedSource::default(),
    )
    .await;
    request.command_resource_identity = Some(CommandResourceIdentity {
        version: 1,
        key: "workspace-compile:cold".into(),
        suite: Some("workspace-compile".into()),
    });
    announce(&pool, "bbs", sized_room(62 * GIB, 0));
    announce(&pool, "bgsrv-ub", sized_room(SMALL, 64));
    let (sender, mut journal) = mpsc::unbounded_channel();
    pool.queue.attach_journal(sender);
    let plan = Arc::new(ReservationPlan::new(db, &request, None));
    let ((joined, _waiter), mut deliveries) = joined(&pool, &request, plan).await;
    let charges = std::iter::from_fn(|| journal.try_recv().ok())
        .flatten()
        .map(|row| serde_json::from_str::<serde_json::Value>(&row.scoring_json).unwrap())
        .find_map(|scoring| scoring.get("memoryChargeBytesByExecutor").cloned())
        .expect("the committed pricing snapshot is journaled");
    {
        let placing = pool.lock_placing();
        let candidates = placing.core.candidates(&joined.entry_id).unwrap();
        let resolved = &placing.pending[&joined.entry_id].resolved;
        let charge = resolved["bbs"].rationale.class_prior.as_ref().unwrap();
        assert_eq!(charges["bbs"], charge.charged_bytes);
        for executor in ["bbs", "bgsrv-ub"] {
            assert_eq!(
                charges[executor],
                candidates[executor].need.budget_memory_bytes
            );
        }
    }
    assert_eq!(assigned_within(&mut deliveries).await, None);
    announce(&pool, "bbs", sized_room(62 * GIB, 64));
    assert_eq!(
        assigned_within(&mut deliveries).await.as_deref(),
        Some("bbs")
    );
}

#[tokio::test]
async fn a_clamped_peak_does_not_wait_for_a_busy_larger_machine() {
    const GIB: u64 = 1024 * 1024 * 1024;
    const UB_BUDGET: u64 = 11_042_782_208;
    for (case, other_budget, pinned) in [
        ("holdable elsewhere", 100 * GIB, false),
        ("nowhere larger", UB_BUDGET, false),
    ] {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db(&format!(
                "ceiling-{}.db",
                case.replace(' ', "-")
            ))
            .await,
        );
        let identity = CommandResourceIdentity {
            version: 1,
            key: "test:rust".into(),
            suite: None,
        };
        let pool = Arc::new(Fleet::default().open_admission_for_test());
        let now = unix_time_ms();
        let mut connections = HashMap::new();
        for (id, budget) in [("bgsrv-ub", UB_BUDGET), ("large", other_budget)] {
            let (id, mut entry) = fleet_entry_at(id, "linux", 0, &[], now);
            entry
                .advertisement
                .make_mut()
                .capabilities
                .memory_budget_bytes = Some(budget);
            measured_at(&mut entry, 0.01, 10 * GIB, 500 * GIB, now);
            resource_profiles::seed_memory_profile_for_test(
                db.clone(),
                &identity,
                &ReservationPlan::context_for(
                    &entry.identity.device_id,
                    &entry.identity.executor_id,
                    &entry.advertisement.capabilities,
                ),
                8 * GIB,
            )
            .await;
            connections.insert(id, entry);
        }
        *pool.connections.lock() = connections;
        let mut request = spillable_request();
        request.command_class = CellCommandClass::CargoTest;
        request.command_resource_identity = Some(identity);
        request.wait_horizon_unix_ms = now + 600_000;
        if pinned {
            request.pinned_executor_id = Some("bgsrv-ub".into());
        }
        announce(&pool, "large", sized_room(128 * GIB, 0));
        announce(&pool, "bgsrv-ub", sized_room(64 * GIB, 64));
        let plan = Arc::new(ReservationPlan::new(db, &request, None));
        let (_joined, mut deliveries) = joined(&pool, &request, plan).await;
        let first = assigned_within(&mut deliveries).await;
        assert_eq!(first.as_deref(), Some("bgsrv-ub"), "{case}");
    }
}

async fn killed_fleet(
    db_name: &str,
    ub_available: u64,
    co_resident_compile_jobs: u32,
) -> (Arc<Fleet>, Arc<cairn_db::storage::LocalDb>, CellRequest) {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db(db_name).await);
    let (pool, request) =
        killed_fleet_in(db.clone(), ub_available, co_resident_compile_jobs, true).await;
    (pool, db, request)
}

async fn killed_fleet_in(
    db: Arc<cairn_db::storage::LocalDb>,
    ub_available: u64,
    co_resident_compile_jobs: u32,
    record_kill: bool,
) -> (Arc<Fleet>, CellRequest) {
    const GIB: u64 = 1024 * 1024 * 1024;
    const UB_BUDGET: u64 = 11_042_782_208;
    const UB_TOTAL: u64 = 13_000_000_000;
    let identity = CommandResourceIdentity {
        version: 1,
        key: "test:rust".into(),
        suite: None,
    };
    let pool = Arc::new(Fleet::default().open_admission_for_test());
    let now = unix_time_ms();
    let mut connections = HashMap::new();
    for (id, budget, available) in [
        ("bgsrv-ub", UB_BUDGET, ub_available),
        ("fedora", 100 * GIB, 60 * GIB),
    ] {
        let (id, mut entry) = fleet_entry_at(id, "linux", 0, &[], now);
        entry
            .advertisement
            .make_mut()
            .capabilities
            .memory_budget_bytes = Some(budget);
        measured_at(&mut entry, 0.01, available, 500 * GIB, now);
        if id == "bgsrv-ub" {
            Arc::make_mut(&mut entry.health).machine.memory = Measurement::measured(
                now,
                cairn_common::executor_protocol::MachineMemory {
                    total_bytes: UB_TOTAL,
                    available_bytes: available,
                },
            );
        }
        connections.insert(id, entry);
    }
    let ub = &connections["bgsrv-ub"];
    if record_kill {
        resource_profiles::observe_memory_kill(
            db.clone(),
            Some(&identity),
            &ReservationPlan::context_for(
                &ub.identity.device_id,
                &ub.identity.executor_id,
                &ub.advertisement.capabilities,
            ),
            &resource_profiles::oom_killed_for_test(
                3_650_722_201,
                Some(UB_TOTAL),
                co_resident_compile_jobs,
                now,
            ),
        )
        .await;
    }
    *pool.connections.lock() = connections;
    let mut request = spillable_request();
    request.command_class = cairn_common::executor_protocol::CellCommandClass::CargoTest;
    request.command_resource_identity = Some(identity);
    request.repository = RepositoryLocator::ManagedObjects {
        project_id: "p".into(),
        repository_id: "repo".into(),
        object_format: GitObjectFormat::Sha1,
    };
    (pool, request)
}

async fn place_once(
    pool: &Fleet,
    db: Arc<cairn_db::storage::LocalDb>,
    request: &CellRequest,
) -> Placement {
    announce_posted_rooms(pool);
    let plan = Arc::new(ReservationPlan::new(db, request, None));
    tokio::time::timeout(
        Duration::from_secs(5),
        place_through_dispatcher(pool, request, Some(plan)),
    )
    .await
    .expect("assigned at once")
    .expect("a machine takes it")
}

#[tokio::test]
async fn a_command_killed_for_memory_is_not_placed_back_where_it_does_not_fit() {
    let available = 2_684_354_560;
    let (pool, db, request) = killed_fleet("oom-floor-placement.db", available, 1).await;
    let placement = place_once(&pool, db, &request).await;
    assert_eq!(placement.selected.executor_id, "fedora");
    assert!(
        placement
            .decision
            .rejected
            .iter()
            .any(|rejection| rejection.executor_id == "bgsrv-ub"),
        "the decision names the machine the command was killed on: {:?}",
        placement.decision.rejected
    );
}

#[tokio::test]
async fn a_runner_booting_onto_a_kill_ledger_retires_the_false_host_exclusion() {
    const GIB: u64 = 1 << 30;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("oom-boot.db");
    {
        let earlier = Arc::new(
            cairn_db::storage::LocalDb::open_migrated_for_test(path.clone())
                .await
                .unwrap(),
        );
        killed_fleet_in(earlier, 10 * GIB, 0, true).await;
    }
    let db = Arc::new(
        cairn_db::storage::LocalDb::open_migrated_for_test(path)
            .await
            .unwrap(),
    );
    let (pool, request) = killed_fleet_in(db.clone(), 10 * GIB, 0, false).await;
    pool.connections.lock().remove("fedora");
    let placement = place_once(&pool, db, &request).await;
    assert_eq!(placement.selected.executor_id, "bgsrv-ub");
    assert!(
        placement
            .reservation
            .as_ref()
            .unwrap()
            .reservation
            .memory_bytes
            >= 3_650_722_201
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_deadline_task_is_restarted_after_a_panic_and_deadlines_still_fire() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    refusing(&fleet, "m", "linux", room(0, 500));
    fleet.lock_placing().panic_at_deadline = true;
    let policy = crate::preparation::ActivePlacementPolicy::default_profile();
    let host = fleet.placement_join_scope(&policy, take_snapshot_hook);
    for n in 0..2 {
        let mut request = movable(&format!("short-{n}"));
        request.wait_horizon_unix_ms = unix_time_ms() + 300;
        let (_joined, _waiter, deliveries) = join(&fleet, &request, &host).await;
        let mut deliveries = deliveries.expect("parks");
        assert!(
            matches!(
                next_delivery(&mut deliveries).await,
                crate::placement_state::Delivery::Expired(_)
            ),
            "entry {n} expires at its horizon"
        );
    }
    fleet.runner_stop.begin(unix_time_ms());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_re_figure_from_an_older_snapshot_keeps_a_machine_attached_since() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("dispatcher-refigure-race.db").await);
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    let readings = |entry: &mut ExecutorConnectionState| {
        measured_at(entry, 0.2, 60 * GIB, 500 * GIB, unix_time_ms());
    };
    machine(&fleet, "a", "linux", readings, room(0, 500));
    let mut request = movable("learns-during-attach");
    request.command_class = CellCommandClass::CargoTest;
    request.command_resource_identity = Some(CommandResourceIdentity {
        version: 1,
        key: "test:race".into(),
        suite: None,
    });
    let plan = Arc::new(ReservationPlan::new(db.clone(), &request, None));
    let (entry_id, _waiter) = fleet
        .queue
        .enqueue(new_entry(&request), unix_time_ms())
        .expect("the request enqueues");
    let _joined = Joined::new(&fleet, entry_id.clone());
    let policy = crate::preparation::ActivePlacementPolicy::default_profile();
    let host = fleet.placement_join_scope(&policy, take_snapshot_hook);
    let deliveries = fleet
        .join_dispatcher(&entry_id, &request, Some(plan), &host)
        .await;
    assert!(deliveries.is_ok(), "parks");
    candidacy(&fleet, &entry_id, &["a"]).await;

    let attached = Arc::new(AtomicBool::new(false));
    fleet.lock_placing().after_snapshot = Some(Box::pin({
        let attached = attached.clone();
        let fleet = fleet.clone();
        let entry_id = entry_id.clone();
        async move {
            let (generation, frames) = attach(&fleet, "b", "linux", readings);
            fleet.placement_link_attached("b", generation, take_snapshot_hook);
            fleet.placement_room_posted("b", generation, 1, room(0, 500), take_snapshot_hook);
            ignore_offers(frames);
            candidacy(&fleet, &entry_id, &["a", "b"]).await;
            attached.store(true, Ordering::SeqCst);
        }
    }));
    let scope = profile_reads::identity_scope(&CommandResourceIdentity {
        version: 1,
        key: "test:race".into(),
        suite: None,
    });
    drop(profile_reads::Writing::teaching(&db, vec![scope]));
    let deadline = StdInstant::now() + Duration::from_secs(60);
    while !attached.load(Ordering::SeqCst) {
        assert!(
            StdInstant::now() < deadline,
            "timed out waiting for the attach inside the re-figure"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    settled(&fleet).await;
    assert_eq!(
        candidates(&fleet, &entry_id),
        ["a", "b"],
        "the older snapshot did not take b's candidacy away"
    );
    fleet.runner_stop.begin(unix_time_ms());
}

fn measured_refusing(
    fleet: &Arc<Fleet>,
    id: &str,
    current_room: AnnouncedRoom,
) -> Arc<AtomicUsize> {
    let (generation, frames) = attach_measured(fleet, id);
    announce_and_refigure(fleet, id, current_room);
    answer_offers(fleet, id, generation, frames, Arc::default()).0
}

fn compile(id: &str, identity: &str) -> CellRequest {
    let mut request = movable(id);
    request.command_class = CellCommandClass::CargoTest;
    request.command_resource_identity = Some(CommandResourceIdentity {
        version: 1,
        key: identity.into(),
        suite: None,
    });
    request
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = StdInstant::now() + Duration::from_secs(60);
    while !done() {
        assert!(StdInstant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for_a_machine(
    fleet: Arc<Fleet>,
    request: CellRequest,
    plan: Option<Arc<ReservationPlan>>,
) {
    let Ok((entry_id, _waiter)) = fleet.queue.enqueue(new_entry(&request), unix_time_ms()) else {
        return;
    };
    let _joined = Joined::new(&fleet, entry_id.clone());
    let policy = crate::preparation::ActivePlacementPolicy::default_profile();
    let host = fleet.placement_join_scope(&policy, take_snapshot_hook);
    let observer = fleet.placement_offer_scope(take_snapshot_hook);
    let mut deliveries = None;
    loop {
        let Ok(placement) = fleet
            .await_assignment(&entry_id, &request, plan.as_ref(), &mut deliveries, &host)
            .await
        else {
            return;
        };
        let mut decision = placement.decision;
        let mut attempt = request.clone();
        if let Some(resolved) = placement.reservation {
            attempt.resource_reservation = resolved.reservation;
            attempt.learned_estimate = resolved.learned_estimate;
        }
        attempt.resource_reservation.admission = placement.admission;
        match fleet
            .offer_once(
                crate::placement_dispatch::PlacementOffer {
                    entry_id: &entry_id,
                    request: &attempt,
                    selected: &placement.selected,
                    headroom: placement.headroom,
                    shared_charge_id: placement.shared_charge_id,
                },
                &mut decision,
                &observer,
            )
            .await
        {
            crate::placement_dispatch::OfferAnswer::Requeued => continue,
            _ => return,
        }
    }
}

#[tokio::test]
async fn a_detached_handoff_uses_another_peer_when_the_suggested_peer_loses_room() {
    detached_handoff_after_peer_loss(true).await;
}

#[tokio::test]
async fn a_waiting_detached_handoff_ends_when_all_peer_capacity_disappears() {
    detached_handoff_after_peer_loss(false).await;
}

async fn detached_handoff_after_peer_loss(other_peer: bool) {
    use cairn_common::executor_protocol::{CellUnavailableReason, PinBasis, PlacementMobility};

    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    let (_, _home_frames) = attach_measured(&fleet, "home");
    let (_, _peer_frames) = attach_measured(&fleet, "peer");
    let (_, _other_frames) = attach_measured(&fleet, "other");
    announce_and_refigure(&fleet, "home", room(0, 500));
    announce_and_refigure(&fleet, "peer", room(8, 500));
    announce_and_refigure(&fleet, "other", room(0, 500));

    let mut request = movable("warm-handoff");
    request.wait_horizon_unix_ms = unix_time_ms() + 5_000;
    request.pinned_executor_id = Some("home".into());
    request.pin_basis = Some(PinBasis::Warmth);
    let (warm, _waiter) = fleet
        .queue
        .enqueue(new_entry(&request), unix_time_ms())
        .unwrap();
    let joined = Joined::new(&fleet, warm.clone());
    let host = Host::default();
    let outcome = fleet
        .await_assignment(&warm, &request, None, &mut None, &host)
        .await
        .expect_err("the home is busy");
    assert!(matches!(
        outcome,
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::HomeCannotPlace { alternative_executor_id, .. },
            ..
        } if alternative_executor_id == "peer"
    ));
    fleet.queue.withdraw(
        &(request.request_id.clone(), request.attempt_id.clone()),
        "released".into(),
        unix_time_ms(),
    );
    drop(joined);
    assert!(fleet.lock_placing().core.contains(&warm));

    let mut competitor = movable("warm-handoff-competitor");
    competitor.pinned_executor_id = Some("peer".into());
    competitor.resource_reservation.concurrency_units = 8;
    let (competitor, _waiter, offers) = join(&fleet, &competitor, &host).await;
    assert!(matches!(
        offers.unwrap().try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    drop(competitor);

    announce_and_refigure(&fleet, "peer", room(0, 500));
    announce_and_refigure(&fleet, "home", room(8, 500));
    if other_peer {
        announce_and_refigure(&fleet, "other", room(8, 500));
    }
    request.attempt_id = "detached".into();
    request.pinned_executor_id = None;
    request.pin_basis = None;
    request.placement_mobility = PlacementMobility::SpillEligible;
    request.avoided_executor_ids.push("home".into());
    if other_peer {
        assert_eq!(lands(&fleet, &request).await.unwrap(), "other");
    } else {
        let (joined, _waiter, deliveries) = join(&fleet, &request, &host).await;
        let deliveries = deliveries.unwrap();
        for peer in ["peer", "other"] {
            let mut short = room(0, 500);
            short.cores.limit = 0;
            short.cores.committed = 0;
            announce_and_refigure(&fleet, peer, short);
        }
        let outcome = fleet
            .await_assignment(
                &joined.entry_id,
                &request,
                None,
                &mut Some(deliveries),
                &host,
            )
            .await
            .expect_err("the detached attempt has no peer left and must return to the caller");
        assert!(matches!(
            outcome,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::ExecutorUnavailable,
                ..
            }
        ));
    }
    let placing = fleet.lock_placing();
    assert!(!placing.core.contains(&warm));
    assert!(placing.warm_handoffs.is_empty());
}

fn models_on(fleet: &Fleet, id: &str, phase: &str, held_gib: u64) {
    let name = fleet.executor_public_name(id).unwrap();
    fleet.models.replace_residents(
        &mut fleet.connections.lock(),
        std::collections::HashMap::from([(
            name,
            vec![crate::testing::model_resident(phase, held_gib)],
        )]),
    );
}

fn lease_memory(fleet: &Fleet, id: &str) {
    let mut connections = fleet.connections.lock();
    let entry = connections.get_mut(id).unwrap();
    entry.capacity_reservation.memory_bytes = GIB;
    Arc::make_mut(&mut entry.health).admission.owed_memory_bytes = Some(0);
}

fn measured_batch(id: &str) -> CellRequest {
    let mut request = movable(id);
    request.resource_reservation.source =
        cairn_common::executor_protocol::ResourceReservationSource::Declared;
    request
}

#[tokio::test]
async fn a_warm_batch_leaves_a_home_whose_room_a_model_reserves() {
    for leased in [false, true] {
        warm_batch_leaves_a_reserving_home(leased).await;
    }
}

async fn warm_batch_leaves_a_reserving_home(leased: bool) {
    use cairn_common::executor_protocol::{CellUnavailableReason, PinBasis};

    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    let (_, _home_frames) = attach_measured(&fleet, "home");
    let (_, _peer_frames) = attach_measured(&fleet, "peer");
    if leased {
        lease_memory(&fleet, "home");
    }
    announce_and_refigure(&fleet, "home", room(8, 500));
    announce_and_refigure(&fleet, "peer", room(8, 500));
    let pinned = |id: &str, basis: PinBasis| {
        let mut request = measured_batch(id);
        request.pinned_executor_id = Some("home".into());
        request.pin_basis = Some(basis);
        request
    };

    models_on(&fleet, "home", "healthy", 58);
    assert_eq!(
        lands(&fleet, &pinned("beside-healthy", PinBasis::Warmth))
            .await
            .unwrap(),
        "home",
        "the counterfactual: a healthy model's memory is already out of the reading"
    );

    models_on(&fleet, "home", "reserving", 58);
    announce_and_refigure(&fleet, "home", room(8, 500));
    let mut request = pinned("beside-reserving", PinBasis::Warmth);
    let outcome = lands(&fleet, &request)
        .await
        .expect_err("2 GiB is left beside the model's 58");
    let CellOutcome::Unavailable {
        reason:
            CellUnavailableReason::HomeCannotPlace {
                alternative_executor_id,
                shortfall,
                ..
            },
        ..
    } = outcome
    else {
        panic!("the home releases it: {outcome:?}");
    };
    assert_eq!(alternative_executor_id, "peer");
    assert!(
        shortfall.describe().contains(if leased {
            "capacity lease"
        } else {
            "DeepSeek-V4-Flash"
        }),
        "{}",
        shortfall.describe()
    );

    request.attempt_id = "detached".into();
    request.pinned_executor_id = None;
    request.pin_basis = None;
    request.avoided_executor_ids.push("home".into());
    assert_eq!(lands(&fleet, &request).await.unwrap(), "peer");

    let bound = pinned(
        "bound",
        PinBasis::Bound {
            by: "terminal `dev` is running in this job's working tree".into(),
        },
    );
    assert_eq!(lands(&fleet, &bound).await.unwrap(), "home");
}

#[tokio::test]
async fn a_bound_assignment_is_not_offered_once_its_model_starts() {
    for leased in [false, true] {
        bound_assignment_meets_a_started_model(leased).await;
    }
}

async fn bound_assignment_meets_a_started_model(leased: bool) {
    use crate::placement_dispatch::{OfferSend, PlacementOffer};

    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    let (_, mut frames) = attach_measured(&fleet, "home");
    if leased {
        lease_memory(&fleet, "home");
    }
    announce_and_refigure(&fleet, "home", room(8, 500));
    models_on(&fleet, "home", "reserving", 58);
    let mut request = measured_batch("bound");
    request.pinned_executor_id = Some("home".into());
    request.pin_basis = Some(cairn_common::executor_protocol::PinBasis::Bound {
        by: "terminal `dev` is running in this job's working tree".into(),
    });
    let host = Host::default();
    let (joined, _waiter, deliveries) = join(&fleet, &request, &host).await;
    let mut deliveries = Some(deliveries.unwrap());
    let mut offers = || {
        std::iter::from_fn(|| frames.try_recv().ok())
            .filter(|frame| matches!(frame, ExecutorMessage::Offer { .. }))
            .count()
    };

    for (phase_at_send, offered) in [("starting", false), ("healthy", true)] {
        let placement = fleet
            .await_assignment(&joined.entry_id, &request, None, &mut deliveries, &host)
            .await
            .unwrap();
        assert_eq!(placement.selected.executor_id, "home");
        models_on(&fleet, "home", phase_at_send, 58);
        let mut attempt = request.clone();
        if let Some(resolved) = placement.reservation {
            attempt.resource_reservation = resolved.reservation;
        }
        let mut decision = placement.decision;
        let sent = fleet.send_placement_offer(
            PlacementOffer {
                entry_id: &joined.entry_id,
                request: &attempt,
                selected: &placement.selected,
                headroom: placement.headroom,
                shared_charge_id: placement.shared_charge_id,
            },
            &mut decision,
            |_| {},
        );
        assert_eq!(matches!(sent, OfferSend::Sent), offered, "{phase_at_send}");
        assert_eq!(offers(), usize::from(offered), "{phase_at_send}");
        if !offered {
            assert!(matches!(
                deliveries.as_mut().unwrap().try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ));
            assert!(fleet.lock_placing().core.is_waiting(&joined.entry_id));
            models_on(&fleet, "home", "healthy", 58);
            announce_and_refigure(&fleet, "home", room(8, 500));
        }
    }
}

#[tokio::test]
async fn a_warm_batch_with_no_peer_waits_for_the_model_and_runs_at_home() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    let (_, _home_frames) = attach_measured(&fleet, "home");
    announce_and_refigure(&fleet, "home", room(8, 500));
    models_on(&fleet, "home", "reserving", 58);
    let mut request = measured_batch("alone");
    request.pinned_executor_id = Some("home".into());
    request.pin_basis = Some(cairn_common::executor_protocol::PinBasis::Warmth);
    let (_joined, _waiter, deliveries) = join(&fleet, &request, &Host::default()).await;
    let mut deliveries = deliveries.unwrap();
    assert!(matches!(
        deliveries.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));

    models_on(&fleet, "home", "healthy", 58);
    announce_and_refigure(&fleet, "home", room(8, 500));
    assert!(matches!(
        next_delivery(&mut deliveries).await,
        crate::placement_state::Delivery::Assigned(assignment)
            if assignment.executor_id == "home"
    ));
}

#[tokio::test]
async fn a_detached_batch_returns_home_only_once_the_model_leaves_it_room() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    let (_, _home_frames) = attach_measured(&fleet, "home");
    let (_, _peer_frames) = attach_measured(&fleet, "peer");
    announce_and_refigure(&fleet, "home", room(8, 500));
    announce_and_refigure(&fleet, "peer", room(0, 500));

    for (phase, returns) in [("reserving", false), ("healthy", true)] {
        models_on(&fleet, "home", phase, 58);
        let mut request = measured_batch(phase);
        request.avoided_executor_ids.push("home".into());
        let home = fleet.watch_home_return(&request, "home");
        let (_joined, _waiter, deliveries) = join(&fleet, &request, &Host::default()).await;
        let delivery = deliveries.unwrap().try_recv();
        assert_eq!(
            matches!(
                delivery,
                Ok(crate::placement_state::Delivery::PeersExhausted)
            ),
            returns,
            "{phase}: {delivery:?}"
        );
        assert_eq!(home.requested(), returns, "{phase}");
    }
}

async fn released_with_a_competitor<'a>(
    fleet: &'a Arc<Fleet>,
    host: &Host,
) -> (
    String,
    CellRequest,
    Joined<'a>,
    mpsc::UnboundedReceiver<crate::placement_state::Delivery>,
) {
    use cairn_common::executor_protocol::{CellUnavailableReason, PinBasis};

    announce_and_refigure(fleet, "home", room(0, 500));
    announce_and_refigure(fleet, "peer", room(8, 500));
    let mut request = movable("warm-handoff");
    request.pinned_executor_id = Some("home".into());
    request.pin_basis = Some(PinBasis::Warmth);
    let (joined, _waiter, deliveries) = join(fleet, &request, host).await;
    let warm = joined.entry_id.clone();
    let outcome = fleet
        .await_assignment(&warm, &request, None, &mut Some(deliveries.unwrap()), host)
        .await
        .expect_err("the home is busy");
    assert!(matches!(
        outcome,
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::HomeCannotPlace { .. },
            ..
        }
    ));
    fleet.queue.withdraw(
        &(request.request_id.clone(), request.attempt_id.clone()),
        "released".into(),
        unix_time_ms(),
    );
    drop(joined);

    let mut competitor = movable("warm-handoff-competitor");
    competitor.pinned_executor_id = Some("peer".into());
    competitor.resource_reservation.concurrency_units = 8;
    let (competitor, _waiter, offers) = join(fleet, &competitor, host).await;
    let mut offers = offers.unwrap();
    assert!(matches!(
        offers.try_recv(),
        Err(mpsc::error::TryRecvError::Empty)
    ));
    let placing = fleet.lock_placing();
    assert!(placing.core.contains(&warm));
    assert_eq!(placing.warm_handoffs.get("warm-handoff"), Some(&warm));
    drop(placing);
    (warm, request, competitor, offers)
}

fn handoff_gave_its_room_up(
    fleet: &Fleet,
    warm: &str,
    offers: &mut mpsc::UnboundedReceiver<crate::placement_state::Delivery>,
) {
    let placing = fleet.lock_placing();
    assert!(!placing.core.contains(warm));
    assert!(!placing.pending.contains_key(warm));
    assert_ne!(
        placing
            .warm_handoffs
            .get("warm-handoff")
            .map(String::as_str),
        Some(warm)
    );
    drop(placing);
    assert!(matches!(
        offers.try_recv(),
        Ok(crate::placement_state::Delivery::Assigned(assignment))
            if assignment.executor_id == "peer"
    ));
}

#[tokio::test]
async fn a_retry_still_pinned_to_its_warm_home_withdraws_the_handoff_it_cannot_resume() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    let (_, _home_frames) = attach_measured(&fleet, "home");
    let (_, _peer_frames) = attach_measured(&fleet, "peer");
    let host = Host::default();
    let (warm, mut request, _competitor, mut offers) =
        released_with_a_competitor(&fleet, &host).await;
    request.attempt_id = "repinned".into();
    let (_retry, _waiter, deliveries) = join(&fleet, &request, &host).await;
    assert!(deliveries.is_ok());
    handoff_gave_its_room_up(&fleet, &warm, &mut offers);
    assert!(fleet.lock_placing().warm_handoffs.is_empty());
}

#[tokio::test]
async fn a_retry_refused_as_it_joins_withdraws_its_handoff() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    let (_, _home_frames) = attach_measured(&fleet, "home");
    let (_, _peer_frames) = attach_measured(&fleet, "peer");
    let host = Host::default();
    let (warm, mut request, _competitor, mut offers) =
        released_with_a_competitor(&fleet, &host).await;
    request.attempt_id = "too-large".into();
    request.pinned_executor_id = None;
    request.pin_basis = None;
    request.avoided_executor_ids.push("home".into());
    request.resource_reservation.memory_bytes = 1 << 50;
    let (_retry, _waiter, deliveries) = join(&fleet, &request, &host).await;
    assert!(deliveries.is_err(), "no machine can ever hold it");
    handoff_gave_its_room_up(&fleet, &warm, &mut offers);
    assert!(fleet.lock_placing().warm_handoffs.is_empty());
}

#[tokio::test]
async fn a_second_release_withdraws_the_handoff_it_displaces() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    let (_, _home_frames) = attach_measured(&fleet, "home");
    let (_, _peer_frames) = attach_measured(&fleet, "peer");
    let host = Host::default();
    let (warm, _request, _competitor, mut offers) = released_with_a_competitor(&fleet, &host).await;
    let mut second = movable("second-release");
    second.pinned_executor_id = Some("home".into());
    let (second, _waiter, deliveries) = join(&fleet, &second, &host).await;
    assert!(deliveries.is_ok());
    fleet.hold_warm_handoff("warm-handoff", &second.entry_id);
    handoff_gave_its_room_up(&fleet, &warm, &mut offers);
    assert_eq!(
        fleet.lock_placing().warm_handoffs.get("warm-handoff"),
        Some(&second.entry_id)
    );
}

#[tokio::test]
async fn a_burst_of_profile_writes_refigures_each_named_entry_once_and_no_other() {
    const EACH: usize = 3;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("dispatcher-refigure.db").await);
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    fleet.ensure_placing_task(take_snapshot_hook);
    measured_refusing(&fleet, "m", room(0, 500));
    let x = CommandResourceIdentity {
        version: 1,
        key: "test:x".into(),
        suite: None,
    };
    let mut waits = Vec::new();
    for (identity, n) in ["test:x", "test:y"]
        .into_iter()
        .flat_map(|identity| (0..EACH).map(move |n| (identity, n)))
    {
        let request = compile(&format!("{identity}-{n}"), identity);
        let plan = Arc::new(ReservationPlan::new(db.clone(), &request, None));
        waits.push(cairn_common::task::spawn(wait_for_a_machine(
            fleet.clone(),
            request,
            Some(plan),
        )));
    }
    until("every entry to join", || {
        work(&fleet).placement_passes >= 2 * EACH as u64
    })
    .await;
    settled(&fleet).await;

    let before = work(&fleet);
    let scope = profile_reads::identity_scope(&x);
    for _ in 0..50 {
        drop(profile_reads::Writing::teaching(&db, vec![scope.clone()]));
    }
    settled(&fleet).await;
    let burst = work(&fleet).since(before);
    assert_eq!(
        burst.needs_worked_out, EACH as u64,
        "one re-figure per X entry on its one machine, none for Y"
    );
    assert_eq!(
        (burst.placement_passes, burst.offers),
        (0, 0),
        "needs that came out the same are not handed to the dispatcher"
    );

    let context = {
        let connections = fleet.connections.lock();
        let entry = &connections["m"];
        ReservationPlan::context_for(
            &entry.identity.device_id,
            &entry.identity.executor_id,
            &entry.advertisement.capabilities,
        )
    };
    let before = work(&fleet);
    resource_profiles::record_completion_for_test(db.clone(), &x, &context, 6 * GIB).await;
    settled(&fleet).await;
    let finished = work(&fleet).since(before);
    assert_eq!(
        finished.needs_worked_out, EACH as u64,
        "X's entries, not Y's"
    );
    assert!(
        finished.placement_passes <= EACH as u64,
        "at most one set_candidates per X entry, each matching that entry only: {finished:?}"
    );
    for wait in waits {
        wait.abort();
    }
    fleet.runner_stop.begin(unix_time_ms());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_announcement_offers_what_its_room_fits_whatever_is_waiting() {
    for k in [1usize, 200] {
        let fleet = Arc::new(Fleet::default().open_admission_for_test());
        fleet.ensure_placing_task(take_snapshot_hook);
        let offers = measured_refusing(&fleet, "m", room(0, 500));
        let waits: Vec<_> = (0..k)
            .map(|n| {
                cairn_common::task::spawn(wait_for_a_machine(
                    fleet.clone(),
                    movable(&format!("bound-{k}-{n}")),
                    None,
                ))
            })
            .collect();
        until("every entry to join", || {
            work(&fleet).placement_passes >= k as u64
        })
        .await;
        settled(&fleet).await;
        assert_eq!(offers.load(Ordering::SeqCst), 0, "k = {k}");

        let generation = fleet.connections.lock()["m"].generation;
        let before = work(&fleet);
        fleet.placement_room_posted("m", generation, 2, room(0, 400), take_snapshot_hook);
        settled(&fleet).await;
        let full = work(&fleet).since(before);
        assert_eq!(
            (full.placement_passes, full.offers),
            (1, 0),
            "k = {k}: one walk, and a full room offers nothing"
        );

        fleet.placement_room_posted("m", generation, 3, room(4, 400), take_snapshot_hook);
        settled(&fleet).await;
        let fits = 1;
        assert_eq!(
            offers.load(Ordering::SeqCst),
            k.min(fits + 1),
            "k = {k}: what the room fits, and one more"
        );
        assert_eq!(work(&fleet).offers, k.min(fits + 1) as u64, "k = {k}");
        for wait in waits {
            wait.abort();
        }
        fleet.runner_stop.begin(unix_time_ms());
    }
}

fn attach_measured(fleet: &Fleet, id: &str) -> (u64, mpsc::UnboundedReceiver<ExecutorMessage>) {
    attach(fleet, id, "linux", |entry| {
        measured_at(entry, 0.2, 60 * GIB, 500 * GIB, unix_time_ms());
    })
}

fn announce_and_refigure(fleet: &Arc<Fleet>, id: &str, room: AnnouncedRoom) {
    let (generation, seq) = {
        let connections = fleet.connections.lock();
        let entry = &connections[id];
        (
            entry.generation,
            entry.room.as_ref().map_or(0, |held| held.seq) + 1,
        )
    };
    fleet.placement_room_posted(id, generation, seq, room, take_snapshot_hook);
}

fn ingress(fleet: &Arc<Fleet>, id: &str, generation: u64, message: ExecutorMessage) {
    fleet.handle_executor_message_with_host(
        &fleet.placement_ingress_scope(take_snapshot_hook, |_| {}, |_, _| {}),
        id,
        generation,
        message,
    );
}

const OFFER_ANSWER: Duration = Duration::from_millis(400);

fn answer_offers(
    fleet: &Arc<Fleet>,
    id: &str,
    generation: u64,
    mut frames: mpsc::UnboundedReceiver<ExecutorMessage>,
    claim: Arc<AtomicBool>,
) -> (Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let offers = Arc::new(AtomicUsize::new(0));
    let task = cairn_common::task::spawn({
        let fleet = fleet.clone();
        let id = id.to_string();
        let offers = offers.clone();
        async move {
            while let Some(frame) = frames.recv().await {
                let ExecutorMessage::Offer { entry_id, .. } = frame else {
                    continue;
                };
                offers.fetch_add(1, Ordering::SeqCst);
                let answer = if claim.load(Ordering::SeqCst) {
                    ExecutorMessage::Claim { entry_id }
                } else {
                    ExecutorMessage::Decline {
                        entry_id,
                        reason: DeclineReason::Pressure,
                        detail: Some("no room after all".into()),
                        disk: None,
                    }
                };
                ingress(&fleet, &id, generation, answer);
            }
        }
    });
    (offers, task)
}

fn sample(n: usize) -> MachineSample {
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
                available_bytes: 60 * GIB - (n % 5) as u64 * GIB / 8,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parked_entries_cost_nothing_while_their_machines_post() {
    const PARKED: usize = 200;
    const MACHINES: usize = 10;
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("dispatcher-property-1.db").await);
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    fleet.ensure_placing_task(take_snapshot_hook);
    let full = room(0, 500);
    let machines: Vec<(String, u64)> = (0..MACHINES)
        .map(|n| {
            let id = format!("posting-{n}");
            let (generation, frames) = attach_measured(&fleet, &id);
            announce_and_refigure(&fleet, &id, full.clone());
            answer_offers(&fleet, &id, generation, frames, Arc::default());
            (id, generation)
        })
        .collect();
    let waits: Vec<_> = (0..PARKED)
        .map(|n| {
            let request = compile(&format!("parked-{n}"), &format!("test:rust-{n}"));
            let plan = Arc::new(ReservationPlan::new(db.clone(), &request, None));
            cairn_common::task::spawn(wait_for_a_machine(fleet.clone(), request, Some(plan)))
        })
        .collect();
    until("every entry to join", || {
        work(&fleet).placement_passes >= PARKED as u64
    })
    .await;
    settled(&fleet).await;
    assert_eq!(work(&fleet).offers, 0, "no room fits a compile slot");

    let (before, statements) = (work(&fleet), db.read_statement_count());
    for n in 0..1_000 {
        let (id, generation) = &machines[n % MACHINES];
        fleet.record_machine_sample(id, *generation, sample(n), || {
            fleet.refigure_after_memory_facts(id, take_snapshot_hook)
        });
        if n % 10 == 0 {
            let (snapshot, beat) = {
                let connections = fleet.connections.lock();
                let entry = &connections[id];
                let mut advertisement = (*entry.advertisement).clone();
                advertisement.observed_at_unix_ms = unix_time_ms();
                (
                    ExecutorMessage::SnapshotUpdated {
                        snapshot: (*entry.snapshot).clone(),
                        health: (*entry.health).clone(),
                    },
                    ExecutorMessage::Heartbeat {
                        advertisement,
                        health: (*entry.health).clone(),
                        last_update: None,
                        machine: None,
                    },
                )
            };
            ingress(&fleet, id, *generation, snapshot);
            ingress(&fleet, id, *generation, beat);
            announce_and_refigure(&fleet, id, full.clone());
        }
    }
    settled(&fleet).await;
    let posted = work(&fleet).since(before);
    assert_eq!(posted.announcements, 100);
    assert_eq!(
        (
            posted.placement_passes,
            posted.fit_evaluations,
            posted.needs_worked_out,
            posted.offers,
        ),
        (0, 0, 0, 0),
        "passes, fit evaluations, needs worked out and offers while machines post"
    );
    assert_eq!(
        db.read_statement_count() - statements,
        0,
        "a parked entry reads nothing"
    );
    let ended = waits.iter().filter(|wait| wait.is_finished()).count();
    for wait in waits {
        wait.abort();
    }
    assert_eq!(ended, 0, "every entry is still waiting");
    fleet.runner_stop.begin(unix_time_ms());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_change_evaluates_only_the_entries_it_can_affect() {
    const PINNED: usize = 50;
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    fleet.ensure_placing_task(take_snapshot_hook);
    let (a_generation, a_frames) = attach_measured(&fleet, "a");
    announce_and_refigure(&fleet, "a", room(0, 400));
    let claim = Arc::new(AtomicBool::new(false));
    let (a_offers, _a) = answer_offers(&fleet, "a", a_generation, a_frames, claim.clone());
    let b_offers = refusing(&fleet, "b", "linux", room(0, 400));
    let mut waits = vec![cairn_common::task::spawn(wait_for_a_machine(
        fleet.clone(),
        movable("either"),
        None,
    ))];
    for n in 0..PINNED {
        let mut request = movable(&format!("pinned-{n}"));
        request.pinned_executor_id = Some("b".into());
        waits.push(cairn_common::task::spawn(wait_for_a_machine(
            fleet.clone(),
            request,
            None,
        )));
    }
    until("every entry to join", || {
        work(&fleet).placement_passes > PINNED as u64
    })
    .await;
    settled(&fleet).await;

    let before = work(&fleet);
    announce_and_refigure(&fleet, "a", room(0, 300));
    settled(&fleet).await;
    let walked = work(&fleet).since(before);
    assert_eq!(
        (walked.placement_passes, walked.fit_evaluations),
        (1, 1),
        "one walk of A, evaluating its one eligible entry"
    );

    let before = work(&fleet);
    announce_and_refigure(&fleet, "a", room(4, 300));
    settled(&fleet).await;
    let refused = work(&fleet).since(before);
    assert_eq!((refused.offers, refused.refusals), (1, 1));
    assert_eq!(
        (refused.placement_passes, refused.fit_evaluations),
        (3, 3),
        "A's walk (2 evaluations), the refused entry against B (1), and A's walk for the share given back (0)"
    );

    claim.store(true, Ordering::SeqCst);
    let before = work(&fleet);
    announce_and_refigure(&fleet, "a", room(4, 250));
    settled(&fleet).await;
    let claimed = work(&fleet).since(before);
    assert_eq!(claimed.offers, 1);
    assert_eq!(
        (claimed.placement_passes, claimed.fit_evaluations),
        (1, 2),
        "the walk that offered it; the claim evaluates nothing"
    );
    assert_eq!(a_offers.load(Ordering::SeqCst), 2);

    let before = work(&fleet);
    announce_and_refigure(&fleet, "b", room(0, 300));
    settled(&fleet).await;
    assert_eq!(
        work(&fleet).since(before).fit_evaluations,
        PINNED as u64,
        "the fifty pinned to B, and not the claimed entry"
    );
    assert_eq!(b_offers.load(Ordering::SeqCst), 0);
    for wait in waits {
        wait.abort();
    }
}

async fn silent_then_healthy(fleet: &Arc<Fleet>) -> (Arc<AtomicUsize>, Arc<AtomicUsize>, Duration) {
    let (silent, silent_frames) = attach_measured(fleet, "silent");
    fleet.placement_link_attached("silent", silent, take_snapshot_hook);
    let silent_offers = ignore_offers(silent_frames);
    let (healthy, healthy_frames) = attach_measured(fleet, "healthy");
    fleet.placement_link_attached("healthy", healthy, take_snapshot_hook);
    let (healthy_offers, _) = answer_offers(
        fleet,
        "healthy",
        healthy,
        healthy_frames,
        Arc::new(AtomicBool::new(true)),
    );
    announce_and_refigure(fleet, "silent", room(8, 500));

    let mut request = movable("service");
    request.wait_horizon_unix_ms =
        unix_time_ms() + crate::service_placement::ACQUIRE_WAIT.as_millis() as u64;
    let started = StdInstant::now();
    let waiting = cairn_common::task::spawn(wait_for_a_machine(fleet.clone(), request, None));
    until("the silent machine is offered the request", || {
        silent_offers.load(Ordering::SeqCst) == 1
    })
    .await;
    announce_and_refigure(fleet, "healthy", room(8, 500));
    tokio::time::timeout(crate::service_placement::ACQUIRE_WAIT, waiting)
        .await
        .expect("the request lands inside its service horizon")
        .unwrap();
    (silent_offers, healthy_offers, started.elapsed())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_offer_fails_over_inside_a_service_horizon() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    fleet.ensure_placing_task(take_snapshot_hook);
    fleet.shorten_offer_timings_for_test(OFFER_ANSWER, Duration::from_secs(60));
    let (silent_offers, healthy_offers, took) = silent_then_healthy(&fleet).await;
    assert_eq!(silent_offers.load(Ordering::SeqCst), 1);
    assert_eq!(
        healthy_offers.load(Ordering::SeqCst),
        1,
        "the healthy machine claimed it"
    );
    assert!(
        took < 2 * OFFER_ANSWER + Duration::from_secs(3),
        "failover took {took:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_machine_announcing_room_without_beating_is_not_offered_work() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    fleet.ensure_placing_task(take_snapshot_hook);
    let (wedged, wedged_frames) = attach(&fleet, "wedged", "linux", |entry| {
        entry
            .link_clock
            .stage_beats(EXECUTOR_PROGRESS_FRESHNESS_MS + 5_000, 0, 0);
    });
    fleet.placement_link_attached("wedged", wedged, take_snapshot_hook);
    let wedged_offers = ignore_offers(wedged_frames);
    let (healthy, healthy_frames) = attach_measured(&fleet, "healthy");
    fleet.placement_link_attached("healthy", healthy, take_snapshot_hook);
    let (healthy_offers, _) = answer_offers(
        &fleet,
        "healthy",
        healthy,
        healthy_frames,
        Arc::new(AtomicBool::new(true)),
    );
    for _ in 0..3 {
        announce_and_refigure(&fleet, "wedged", room(8, 500));
    }
    announce_and_refigure(&fleet, "healthy", room(4, 100));

    tokio::time::timeout(
        Duration::from_secs(30),
        wait_for_a_machine(fleet.clone(), movable("work"), None),
    )
    .await
    .expect("the request lands");
    announce_and_refigure(&fleet, "wedged", room(8, 500));
    settled(&fleet).await;
    assert_eq!(wedged_offers.load(Ordering::SeqCst), 0);
    assert_eq!(healthy_offers.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unanswered_offer_cools_the_machine_down_for_the_next_request() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    fleet.ensure_placing_task(take_snapshot_hook);
    let cooldown = Duration::from_secs(2);
    fleet.shorten_offer_timings_for_test(OFFER_ANSWER, cooldown);
    let (silent_offers, _, _) = silent_then_healthy(&fleet).await;
    let cooled_at = StdInstant::now();
    assert!(matches!(
        fleet.connections.lock()["silent"].offer_silence,
        Some(crate::eligibility::OfferSilence { strikes: 1, .. })
    ));

    announce_and_refigure(&fleet, "silent", room(8, 500));
    announce_and_refigure(&fleet, "healthy", room(4, 100));
    assert_eq!(
        lands(&fleet, &movable("next")).await.ok().as_deref(),
        Some("healthy")
    );
    assert_eq!(silent_offers.load(Ordering::SeqCst), 1);

    let waiting: Vec<_> = ["probe-a", "probe-b"]
        .map(|id| cairn_common::task::spawn(wait_for_a_machine(fleet.clone(), movable(id), None)))
        .into();
    until("the cooldown ends and one probe is offered", || {
        silent_offers.load(Ordering::SeqCst) == 2
    })
    .await;
    assert!(
        cooled_at.elapsed() + Duration::from_millis(100) >= cooldown,
        "offered before the cooldown ended"
    );
    until("the probe's silence is a second strike", || {
        matches!(
            fleet.connections.lock()["silent"].offer_silence,
            Some(crate::eligibility::OfferSilence { strikes: 2, .. })
        )
    })
    .await;
    settled(&fleet).await;
    assert_eq!(
        silent_offers.load(Ordering::SeqCst),
        2,
        "one probe, not one offer per waiting request"
    );
    for task in waiting {
        task.abort();
    }

    let generation = fleet.connections.lock()["silent"].generation;
    ingress(
        &fleet,
        "silent",
        generation,
        ExecutorMessage::Decline {
            entry_id: "some-other-entry".into(),
            reason: DeclineReason::Pressure,
            detail: None,
            disk: None,
        },
    );
    assert!(fleet.connections.lock()["silent"].offer_silence.is_none());
}

fn apply_placement_sample(
    fleet: &Arc<Fleet>,
    executor_id: &str,
    generation: u64,
    sample: MachineSample,
) -> bool {
    fleet.apply_machine_sample(executor_id, generation, sample, || {
        fleet.refigure_after_memory_facts(executor_id, take_snapshot_hook)
    })
}

const HOUR_MS: u64 = 60 * 60 * 1_000;

fn braked() -> AnnouncedRoom {
    let mut held = room(8, 500);
    held.closures.push(RoomClosure {
        scope: RoomScope::NonInteractive,
        reason: DeclineReason::Pressure,
        detail: None,
        disk: None,
        conditions: vec![HostPressureCondition::CpuUtilization {
            attribution: None,
            utilization: 0.97,
            entry_utilization: 0.9,
            clear_utilization: 0.8,
            state_since_unix_ms: unix_time_ms(),
            measured_at_unix_ms: unix_time_ms(),
        }],
    });
    held
}

fn shared_census(member: &str, boot_ms: u64) -> SharedMemoryObservation {
    let general = member == "general";
    SharedMemoryObservation {
        account_uid: Some(if general { 1000 } else { 1002 }),
        sequence: boot_ms / host_memory::PERIOD_MS + 1,
        start_boot_ms: boot_ms,
        end_boot_ms: boot_ms + 10,
        domain: HostMemoryDomain {
            version: 1,
            host_id_hash: "0".repeat(64),
            boot_id: "boot".into(),
            kind: "linux-host-memavailable".into(),
            incarnation: member.into(),
        },
        total_bytes: 128 * GIB,
        used_bytes: 110 * GIB,
        attributed_bytes: if general { 100 * GIB } else { 0 },
        daemon_bytes: 0,
        complete: true,
        basis: cairn_common::executor_protocol::SHARED_MEMORY_CGROUP_BASIS.into(),
        cgroup: Some(cairn_common::executor_protocol::SharedMemoryCgroup {
            device: 1,
            inode: if general { 1 } else { 2 },
            path: cairn_common::executor_protocol::SharedMemoryCgroup::service_path(if general {
                1000
            } else {
                1002
            }),
        }),
        transient: None,
        gap: None,
        preceding: Vec::new(),
    }
}

fn record_census(history: &Mutex<host_memory::History>, member: &str, boot_ms: u64, at: u64) {
    observe_census(&mut history.lock().unwrap(), member, boot_ms, at);
}

fn observe_census(history: &mut host_memory::History, member: &str, boot_ms: u64, at: u64) {
    let census = shared_census(member, boot_ms);
    history.observe_census(member, census.account_uid.unwrap(), &census, at);
}

fn census_hour(history: &Mutex<host_memory::History>, until_boot_ms: u64) {
    let mut history = history.lock().unwrap();
    let received_from = host_memory::elapsed_ms() - HOUR_MS;
    for boot_ms in (0..until_boot_ms).step_by(host_memory::PERIOD_MS as usize) {
        for member in ["general", "publisher"] {
            observe_census(&mut history, member, boot_ms, received_from + boot_ms);
        }
    }
}

async fn shared_host(
    fleet: &Arc<Fleet>,
    db_name: &str,
    history: &Arc<Mutex<host_memory::History>>,
) -> (Arc<cairn_db::storage::LocalDb>, CellRequest, u64) {
    history
        .lock()
        .unwrap()
        .configure(std::collections::BTreeMap::from([(
            "host".into(),
            vec!["general".into(), "publisher".into()],
        )]));
    let shared = history.clone();
    let (general, frames) = attach(fleet, "general", "linux", |entry| {
        measured_at(entry, 0.2, 60 * GIB, 500 * GIB, unix_time_ms());
        entry.host_memory_history = shared;
        entry.machine_role = MachineRole::ServicesOnly;
    });
    announce_and_refigure(fleet, "general", braked());
    answer_offers(fleet, "general", general, frames, Arc::default());
    let shared = history.clone();
    machine(
        fleet,
        "publisher",
        "linux",
        |entry| {
            measured_at(entry, 0.2, 60 * GIB, 500 * GIB, unix_time_ms());
            entry.host_memory_history = shared;
            let health = Arc::make_mut(&mut entry.health);
            health.machine.memory = Measurement::measured(
                unix_time_ms(),
                MachineMemory {
                    total_bytes: 128 * GIB,
                    available_bytes: 18 * GIB,
                },
            );
            health.memory_record.standing_bytes = Some(110 * GIB);
        },
        braked(),
    );
    measured_refusing(fleet, "refuge", braked());

    let db = Arc::new(cairn_core_base::storage::migrated_test_db(db_name).await);
    let identity = CommandResourceIdentity {
        version: 1,
        key: "rust-tests:publish-sized".into(),
        suite: Some("rust-tests".into()),
    };
    let mut request = compile("shared-standing", "unused");
    request.command_resource_identity = Some(identity.clone());
    let measured_on = {
        let connections = fleet.connections.lock();
        let refuge = &connections["refuge"];
        ReservationPlan::context_for(
            &refuge.identity.device_id,
            &refuge.identity.executor_id,
            &refuge.advertisement.capabilities,
        )
    };
    let peak_bytes = 23 * GIB + GIB / 5;
    let suite =
        resource_profiles::suite_key(&request.project_id, Some(&identity), request.command_class);
    resource_profiles::observe_suite(
        db.clone(),
        suite.as_deref(),
        CellCommandClass::CargoTest,
        &measured_on,
        &cairn_common::executor_protocol::CellExecutionMeta {
            stop: None,
            peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                bytes: peak_bytes,
                name: Some("rustc".into()),
            }),
            ..resource_profiles::oom_killed_for_test(peak_bytes, None, 0, 1)
        },
        resource_profiles::CompletionKind::Succeeded,
        resource_profiles::MachineAdmission::default(),
        resource_profiles::CompletedSource::default(),
    )
    .await;
    (db, request, general)
}

fn publisher_raw(fleet: &Fleet) -> (Option<u64>, Option<CompileSlots>) {
    let connections = fleet.connections.lock();
    let publisher = &connections["publisher"];
    (
        publisher.health.memory_record.standing_bytes,
        publisher.room.as_ref().map(|held| held.room.slots),
    )
}

fn still_queued(
    fleet: &Fleet,
    entry_id: &str,
    deliveries: &mut mpsc::UnboundedReceiver<crate::placement_state::Delivery>,
) {
    assert!(
        matches!(
            fleet.queue.state_of(entry_id),
            Some(queue::EntryState::Queued)
        ),
        "the same entry waits"
    );
    while let Ok(delivery) = deliveries.try_recv() {
        assert!(
            !matches!(delivery, crate::placement_state::Delivery::Assigned(_)),
            "every room is braked: {delivery:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_attribution_gap_falls_back_and_resumes_dispatcher_standing() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    fleet.ensure_placing_task(take_snapshot_hook);
    let history = fleet.host_memory_history.clone();
    let (db, request, general) =
        shared_host(&fleet, "dispatcher-shared-standing.db", &history).await;
    let plan = Arc::new(ReservationPlan::new(db, &request, None));
    let policy = crate::preparation::ActivePlacementPolicy::default_profile();
    let host = fleet.placement_join_scope(&policy, take_snapshot_hook);
    let (joined, _waiter, deliveries) = join_with_plan(&fleet, &request, Some(plan), &host).await;
    let mut deliveries = match deliveries {
        Ok(deliveries) => deliveries,
        Err(outcome) => panic!("the braked refuge can hold it, so it waits: {outcome:?}"),
    };
    let entry_id = joined.entry_id.clone();
    candidacy(&fleet, &entry_id, &["refuge"]).await;
    let raw = publisher_raw(&fleet);
    assert_eq!(raw.0, Some(110 * GIB));

    census_hour(&history, HOUR_MS);
    record_census(&history, "publisher", HOUR_MS, host_memory::elapsed_ms());
    assert_eq!(
        candidates(&fleet, &entry_id),
        ["refuge"],
        "a slot short of a warm hour"
    );

    assert!(apply_placement_sample(
        &fleet,
        "general",
        general,
        MachineSample {
            shared_memory: Some(shared_census("general", HOUR_MS)),
            ..Default::default()
        },
    ));
    candidacy(&fleet, &entry_id, &["publisher", "refuge"]).await;
    {
        let connections = fleet.connections.lock();
        assert_eq!(
            crate::connection::effective_standing_bytes(
                &connections["publisher"],
                host_memory::elapsed_ms()
            ),
            Some(10 * GIB)
        );
    }
    assert_eq!(publisher_raw(&fleet), raw, "raw standing and slots");
    still_queued(&fleet, &entry_id, &mut deliveries);

    let gap_at = HOUR_MS + host_memory::PERIOD_MS;
    let mut publisher_gap_slot = shared_census("publisher", gap_at);
    publisher_gap_slot.used_bytes = 30 * GIB;
    history.lock().unwrap().observe_census(
        "publisher",
        1002,
        &publisher_gap_slot,
        host_memory::elapsed_ms(),
    );
    let mut gap = shared_census("general", gap_at);
    gap.complete = false;
    gap.used_bytes = 30 * GIB;
    gap.attributed_bytes = 0;
    gap.transient =
        Some(cairn_common::executor_protocol::SharedMemoryTransient::AttributionBudgetExceeded);
    assert!(apply_placement_sample(
        &fleet,
        "general",
        general,
        MachineSample {
            shared_memory: Some(gap),
            ..Default::default()
        },
    ));
    candidacy(&fleet, &entry_id, &["refuge"]).await;
    assert_eq!(publisher_raw(&fleet), raw, "raw standing and slots");
    assert_eq!(
        crate::connection::entry_process_capacity(&fleet.connections.lock()["publisher"]),
        Some(18 * GIB),
    );
    still_queued(&fleet, &entry_id, &mut deliveries);

    let next = gap_at + host_memory::PERIOD_MS;
    record_census(&history, "publisher", next, host_memory::elapsed_ms());
    assert!(apply_placement_sample(
        &fleet,
        "general",
        general,
        MachineSample {
            shared_memory: Some(shared_census("general", next)),
            ..Default::default()
        },
    ));
    candidacy(&fleet, &entry_id, &["publisher", "refuge"]).await;
    let connections = fleet.connections.lock();
    assert_eq!(
        crate::connection::effective_standing_bytes(
            &connections["publisher"],
            host_memory::elapsed_ms()
        ),
        Some(30 * GIB),
    );
    assert_eq!(
        crate::connection::entry_process_capacity(&connections["publisher"]),
        Some(98 * GIB)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_figure_from_before_the_shared_hour_warmed_is_not_committed() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    fleet.ensure_placing_task(take_snapshot_hook);
    let history: Arc<Mutex<host_memory::History>> = Arc::default();
    let (db, request, _) = shared_host(&fleet, "dispatcher-shared-epoch.db", &history).await;
    let plan = Arc::new(ReservationPlan::new(db, &request, None));
    let policy = crate::preparation::ActivePlacementPolicy::default_profile();
    let host = fleet.placement_join_scope(&policy, take_snapshot_hook);
    let (joined, _waiter, deliveries) = join_with_plan(&fleet, &request, Some(plan), &host).await;
    assert!(deliveries.is_ok(), "parks on the refuge");
    let entry_id = joined.entry_id.clone();
    candidacy(&fleet, &entry_id, &["refuge"]).await;

    let warmed = Arc::new(AtomicBool::new(false));
    fleet.lock_placing().after_snapshot = Some(Box::pin({
        let history = history.clone();
        let warmed = warmed.clone();
        async move {
            census_hour(&history, HOUR_MS + host_memory::PERIOD_MS);
            warmed.store(true, Ordering::SeqCst);
        }
    }));
    fleet
        .connections
        .lock()
        .get_mut("publisher")
        .unwrap()
        .advertisement
        .make_mut()
        .capabilities
        .toolchains
        .push("bun".into());
    fleet.refigure_after_facts("publisher", take_snapshot_hook);
    until("the hour to warm inside the re-figure", || {
        warmed.load(Ordering::SeqCst)
    })
    .await;
    settled(&fleet).await;
    assert_eq!(
        candidates(&fleet, &entry_id),
        ["refuge"],
        "the figure's snapshot is of the cold hour"
    );

    fleet.refigure_after_facts("publisher", take_snapshot_hook);
    candidacy(&fleet, &entry_id, &["publisher", "refuge"]).await;
}

fn ledger_ready(fleet: &Fleet, id: &str, rows: Vec<SharedMemoryCommitment>) {
    let now = unix_time_ms();
    let mut connections = fleet.connections.lock();
    let entry = connections.get_mut(id).unwrap();
    entry.snapshots_received = 2;
    entry.last_progress_unix_ms = now;
    entry
        .live_usage
        .adopt(&Measurement::measured(now, Vec::new()));
    let health = Arc::make_mut(&mut entry.health);
    health.machine.process.resident_bytes = Measurement::measured(now, 1 << 20);
    health.host.shared_memory = Some(shared_census(id, HOUR_MS));
    let sequence = health
        .shared_memory_commitments
        .as_ref()
        .map_or(1, |inventory| inventory.sequence + 1);
    health.shared_memory_commitments = Some(SharedMemoryCommitments {
        settled_acquisitions: Vec::new(),
        settlement_tracking_enabled: true,
        adopted_keys: Vec::new(),
        settled_keys: Vec::new(),
        settlement_journal_id: None,
        settlement_sequence: 0,
        version: 1,
        incarnation: id.into(),
        sequence,
        observed_at_unix_ms: now,
        complete: true,
        gap: None,
        rows,
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_publication_waits_for_shared_room_then_is_assigned_once_the_sibling_releases_it() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    fleet.ensure_placing_task(take_snapshot_hook);
    let history = fleet.host_memory_history.clone();
    let (db, request, general) =
        shared_host(&fleet, "dispatcher-shared-release.db", &history).await;
    let plan = Arc::new(ReservationPlan::new(db, &request, None));
    let policy = crate::preparation::ActivePlacementPolicy::default_profile();
    let host = fleet.placement_join_scope(&policy, take_snapshot_hook);
    let (joined, _waiter, deliveries) = join_with_plan(&fleet, &request, Some(plan), &host).await;
    let mut deliveries = match deliveries {
        Ok(deliveries) => deliveries,
        Err(outcome) => panic!("the braked refuge can hold it, so it waits: {outcome:?}"),
    };
    let entry_id = joined.entry_id.clone();
    candidacy(&fleet, &entry_id, &["refuge"]).await;

    census_hour(&history, HOUR_MS);
    for member in ["general", "publisher"] {
        record_census(&history, member, HOUR_MS, host_memory::elapsed_ms());
    }
    ledger_ready(
        &fleet,
        "general",
        vec![SharedMemoryCommitment {
            acquisitions: Vec::new(),
            key: "physical-general-work".into(),
            entry_id: None,
            request_id: Some("work".into()),
            attempt_id: Some("attempt".into()),
            reservation_bytes: 100 * GIB,
            actual_bytes: Some(100 * GIB),
            actual_measured_at_unix_ms: Some(unix_time_ms()),
            kind: "running".into(),
            subject: Some(cairn_common::executor_protocol::LiveUsageSubject::Command {
                request_id: "work".into(),
                attempt_id: "attempt".into(),
            }),
        }],
    );
    ledger_ready(&fleet, "publisher", Vec::new());
    for member in ["general", "publisher"] {
        fleet.refigure_after_facts(member, take_snapshot_hook);
    }
    candidacy(&fleet, &entry_id, &["publisher", "refuge"]).await;

    announce_and_refigure(&fleet, "publisher", room(8, 500));
    settled(&fleet).await;
    assert!(
        deliveries.try_recv().is_err(),
        "general's 100 GiB leaves the shared host too little for the publication"
    );

    ledger_ready(&fleet, "general", Vec::new());
    ledger_ready(&fleet, "publisher", Vec::new());
    let released_at = HOUR_MS + host_memory::PERIOD_MS;
    let mut released = shared_census("general", released_at);
    released.used_bytes = 10 * GIB;
    released.attributed_bytes = 0;
    let mut publisher = shared_census("publisher", released_at);
    publisher.used_bytes = 10 * GIB;
    history.lock().unwrap().observe_census(
        "publisher",
        publisher.account_uid.unwrap(),
        &publisher,
        host_memory::elapsed_ms(),
    );
    assert!(apply_placement_sample(
        &fleet,
        "general",
        general,
        MachineSample {
            shared_memory: Some(released),
            live_usage: Measurement::measured(unix_time_ms(), Vec::new()),
            ..Default::default()
        },
    ));
    match next_delivery(&mut deliveries).await {
        crate::placement_state::Delivery::Assigned(assignment) => {
            assert_eq!(assignment.executor_id, "publisher")
        }
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn only_grouped_machine_samples_wake_placement() {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    fleet
        .configure_shared_memory_groups(std::collections::BTreeMap::from([(
            "host".into(),
            ["general".into(), "publisher".into()].into_iter().collect(),
        )]))
        .unwrap();
    fleet
        .host_memory_history
        .lock()
        .unwrap()
        .configure(std::collections::BTreeMap::from([(
            "host".into(),
            vec!["general".into(), "publisher".into()],
        )]));
    for id in ["solo", "general", "publisher"] {
        let (_, entry) = crate::testing::fleet_entry(id, "linux", 0, &[]);
        fleet.connections.lock().insert(id.into(), entry);
    }
    let request = crate::testing::provenance_request();
    let (deliveries, _) = mpsc::unbounded_channel();
    {
        let mut placing = fleet.lock_placing();
        placing.pending.insert(
            request.request_id.clone(),
            crate::placement_state::Pending {
                restart_dependent: false,
                restart: None,
                request: Arc::new(request),
                plan: None,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                resolved: HashMap::new(),
                stamp: None,
                excluded: Vec::new(),
                warm_home: None,
                deliveries,
            },
        );
        placing
            .admit_refused
            .extend(["solo", "general", "publisher"].map(str::to_owned));
    }

    assert!(apply_placement_sample(
        &fleet,
        "solo",
        1,
        MachineSample::default()
    ));
    assert!(fleet.lock_placing().admit_refused.contains("solo"));
    assert!(!fleet.lock_placing().facts.contains_key("solo"));

    assert!(apply_placement_sample(
        &fleet,
        "general",
        1,
        MachineSample::default()
    ));
    for id in ["general", "publisher"] {
        assert!(!fleet.lock_placing().admit_refused.contains(id), "{id}");
        assert!(fleet.lock_placing().facts.contains_key(id), "{id}");
    }
    assert!(fleet.lock_placing().admit_refused.contains("solo"));
}

#[tokio::test]
async fn an_unanswered_offer_horizon_names_the_machine_in_outcome_and_rejection() {
    use crate::placement_dispatch::{OfferAnswer, PlacementOfferObserver};
    use crate::preparation::ActivePlacementPolicy;
    use cairn_common::executor_protocol::{PlacementOutcome, PlacementRejectionReason};

    for admission_kind in [CellAdmissionKind::Command, CellAdmissionKind::Residency] {
        let pool = Arc::new(Fleet::default().open_admission_for_test());
        let (generation, _receiver) = attach_measured(&pool, "remote");
        announce_and_refigure(&pool, "remote", room(8, 500));
        let mut request = spillable_request();
        request.repository = RepositoryLocator::ScratchOnly {
            owner_id: request.project_id.clone(),
        };
        request.executor = Some(ExecutorSelector {
            name: Some("remote".into()),
            ..Default::default()
        });
        if admission_kind == CellAdmissionKind::Residency {
            request.attempt_id =
                cairn_common::executor_protocol::RESIDENCY_ACQUIRE_ATTEMPT_ID.into();
        }
        let now = unix_time_ms();
        request.wait_horizon_unix_ms = now;
        let (entry_id, _waiter) = pool
            .queue
            .enqueue(
                queue::NewEntry {
                    request: request.clone(),
                    admission_kind,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                now,
            )
            .unwrap();
        let name = pool.executor_public_name("remote").unwrap();
        assert!(pool
            .queue
            .offer(&entry_id, "remote", &name, generation, now));
        let observer = pool.placement_offer_scope(take_snapshot_hook);
        assert!(matches!(
            pool.await_offer_answer(
                &entry_id,
                now,
                |executor, generation, silence| {
                    observer.schedule_cooldown(executor, generation, silence)
                },
                |rooms| observer.room_refused(rooms),
            )
            .await,
            OfferAnswer::Expired
        ));
        let outcome = pool.refuse_at_horizon(
            &request,
            Some(&entry_id),
            vec![pool.unanswered_offer_rejection("remote", &entry_id, now)],
            || ActivePlacementPolicy::default_profile().evidence(&request, false),
        );
        let CellOutcome::Unavailable { diagnostic, .. } = outcome else {
            panic!("an unanswered offer must expire: {outcome:?}");
        };
        assert!(diagnostic.contains(&name), "{diagnostic}");
        assert!(
            diagnostic.contains("no answer had arrived when the horizon came"),
            "{diagnostic}"
        );
        assert!(
            !diagnostic.contains("never in line for its room"),
            "{diagnostic}"
        );
        let decisions = pool.recent_placements.lock().unwrap();
        let decision = decisions.back().unwrap();
        assert!(matches!(
            &decision.outcome,
            PlacementOutcome::Refused { diagnostic: recorded } if recorded == &diagnostic
        ));
        let rejection = decision
            .rejected
            .iter()
            .find(|row| row.executor_id == "remote")
            .unwrap();
        assert_eq!(rejection.executor_name, name);
        assert!(matches!(
            &rejection.reason,
            PlacementRejectionReason::WaitingForRoom { account }
                if account.contains("no answer had arrived when the horizon came")
                    && !account.contains("never in line for its room")
        ));
    }
}

#[tokio::test]
async fn a_starting_models_unmeasured_wait_keeps_its_account_at_expiry() {
    use crate::preparation::ActivePlacementPolicy;
    use cairn_common::executor_protocol::{
        PlacementRejectionReason, ResourceReservation, ResourceReservationSource,
    };
    use cairn_config::fleet::{PlacementStance, COLOCATED_EXECUTOR_ID};

    for path in [
        "queued delivery",
        "timeout after withdrawal",
        "timeout before withdrawal",
    ] {
        let pool = Arc::new(Fleet::default().open_admission_for_test());
        let _colocated = pool.attach_unreported_machine_for_test(COLOCATED_EXECUTOR_ID);
        let (_generation, _remote) = attach_measured(&pool, "remote");
        announce_and_refigure(&pool, "remote", room(8, 500));
        let remote_name = pool.executor_public_name("remote").unwrap();
        let mut request = spillable_request();
        request.repository = RepositoryLocator::ScratchOnly {
            owner_id: request.project_id.clone(),
        };
        request.resource_reservation = ResourceReservation {
            source: ResourceReservationSource::Unmeasured,
            ..ResourceReservation::default()
        };
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        let horizon = request.wait_horizon_unix_ms;
        let mut policy = ActivePlacementPolicy::default_profile();
        policy
            .profile
            .routes
            .insert(request.placement_work_class, PlacementStance::RemoteOnly);
        measured_at(
            pool.connections.lock().get_mut("remote").unwrap(),
            0.1,
            110 << 30,
            500 << 30,
            unix_time_ms(),
        );
        pool.models.replace_residents(
            &mut pool.connections.lock(),
            std::collections::HashMap::from([(
                remote_name.clone(),
                vec![crate::testing::model_resident("starting", 100)],
            )]),
        );
        let host = pool.placement_join_scope(&policy, take_snapshot_hook);
        let (entry, _waiter) = pool
            .queue
            .enqueue_with_horizon(
                queue::NewEntry {
                    request: request.clone(),
                    admission_kind: CellAdmissionKind::Command,
                    interactive: false,
                    execution_residency: None,
                    hosted_work: None,
                    seat: crate::seat::Seat::Ordinary,
                },
                unix_time_ms(),
                Some(crate::placement_record::WaitHorizon::DeclaredTimeout(3_600)),
                Vec::new(),
            )
            .unwrap();
        let mut receiver = pool
            .join_dispatcher(&entry, &request, None, &host)
            .await
            .expect("unmeasured work waits for the starting model");
        pool.expire_placing(horizon - 1, |rooms| pool.note_dispatch_room_refusals(rooms));
        assert!(matches!(
            receiver.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        let outcome = if path == "timeout before withdrawal" {
            let crate::placement_state::Delivery::Expired(rejected) =
                pool.assignment_timeout_delivery(&entry, &mut receiver)
            else {
                panic!("the model still holds the room");
            };
            pool.leave_dispatcher(&entry, |rooms| pool.note_dispatch_room_refusals(rooms));
            pool.refuse_at_horizon(&request, Some(&entry), rejected, || {
                policy.evidence(&request, false)
            })
        } else {
            pool.expire_placing(horizon, |rooms| pool.note_dispatch_room_refusals(rooms));
            if path == "timeout after withdrawal" {
                let crate::placement_state::Delivery::Expired(rejected) =
                    pool.assignment_timeout_delivery(&entry, &mut receiver)
                else {
                    panic!("the deadline delivered expiry");
                };
                pool.refuse_at_horizon(&request, Some(&entry), rejected, || {
                    policy.evidence(&request, false)
                })
            } else {
                pool.await_assignment(&entry, &request, None, &mut Some(receiver), &host)
                    .await
                    .expect_err("the queued expiry must not be discarded or rejoined")
            }
        };
        let CellOutcome::Unavailable { diagnostic, .. } = outcome else {
            panic!("{path}: {outcome:?}");
        };
        assert!(diagnostic.contains("3.6s"), "{path}: {diagnostic}");
        assert!(
            diagnostic.contains("timeout: 3600 ms"),
            "{path}: {diagnostic}"
        );
        let text = serde_json::to_string(&diagnostic).unwrap();
        assert!(
            text.contains("deepseek-ai/DeepSeek-V4-Flash"),
            "{path}: {text}"
        );
        assert!(
            !text.contains("never in line for its room"),
            "{path}: {text}"
        );
        let decisions = pool.recent_placements.lock().unwrap();
        let decision = decisions.back().expect("the expiry records its refusal");
        assert!(
            decision
                .rejected
                .iter()
                .any(|rejection| rejection.executor_id == "remote"
                    && rejection.executor_name == remote_name
                    && matches!(&rejection.reason,
                    PlacementRejectionReason::ModelResident {
                        model, phase, demand_unmeasured: true, ..
                    } if model == "deepseek-ai/DeepSeek-V4-Flash" && phase == "starting")),
            "{path}: {decision:?}"
        );
        pool.runner_stop.begin(unix_time_ms());
    }
}

#[test]
fn placement_facts_move_exactly_when_a_machines_placement_facts_do() {
    use crate::preparation::PreparationRefusal;
    use cairn_common::executor_protocol::{
        BuildVolumeReport, BuildVolumeState, ContainmentObservations, DrainBlocker,
        ExecutorDrainAdmissionEffect,
    };
    type Edit = fn(&mut ExecutorConnectionState);

    let refusal = |diagnostic: &str| PreparationRefusal {
        project_id: "p".into(),
        environment_identity: "environment".into(),
        setup_identity: "setup".into(),
        command: "bun install".into(),
        program: "bun".into(),
        diagnostic: diagnostic.into(),
        recorded_at_unix_ms: 1,
    };
    let (_, mut base) = fleet_entry_at("m", "linux", 0, &[], 1);
    measured_at(&mut base, 0.2, 60 * GIB, 500 * GIB, 1);
    base.preparation_refusals
        .insert("held".into(), refusal("first"));
    base.drain_blockers.push(DrainBlocker {
        refs: vec!["cairn://p/a/1".into()],
        owner: "operator".into(),
        reason: "maintenance".into(),
        generation: 1,
        incarnation: None,
        estimate: None,
        admission_effect: ExecutorDrainAdmissionEffect::RefuseAllNewAdmission,
    });
    base.model_residents
        .push(crate::testing::model_resident("loaded", 8));
    let facts = placement_facts(&base);

    let moves: [(&str, Edit); 22] = [
        ("capacity revision", |entry| entry.capacity_revision += 1),
        ("work policy", |entry| entry.work_policy = None),
        ("a replaced capability", |entry| {
            let mut next = (*entry.advertisement).clone();
            next.capabilities.toolchains.push("bun".into());
            entry.advertisement.replace(next);
        }),
        ("a replaced observation time", |entry| {
            let mut next = (*entry.advertisement).clone();
            next.capabilities.containment = Some(ContainmentObservations::default());
            entry.advertisement.replace(next);
        }),
        ("a capability edited in place", |entry| {
            entry.advertisement.make_mut().capabilities.logical_cores += 1;
        }),
        ("role", |entry| entry.machine_role = MachineRole::BuildsOnly),
        ("drained", |entry| entry.drained = !entry.drained),
        ("no drain blocker", |entry| entry.drain_blockers.clear()),
        ("blocker refs", |entry| entry.drain_blockers[0].refs.clear()),
        ("blocker owner", |entry| {
            entry.drain_blockers[0].owner = "agent".into()
        }),
        ("blocker reason", |entry| {
            entry.drain_blockers[0].reason = "update".into()
        }),
        ("blocker generation", |entry| {
            entry.drain_blockers[0].generation += 1
        }),
        ("blocker effect", |entry| {
            entry.drain_blockers[0].admission_effect =
                ExecutorDrainAdmissionEffect::RefuseNewEnvironments
        }),
        ("update hold", |entry| entry.update_hold = true),
        ("no resident", |entry| entry.model_residents.clear()),
        ("resident phase", |entry| {
            entry.model_residents[0].phase = "loading".into()
        }),
        ("resident bytes", |entry| {
            entry.model_residents[0].held_bytes = Some(GIB)
        }),
        ("resident pin", |entry| {
            entry.model_residents[0].pinned = !entry.model_residents[0].pinned
        }),
        ("total memory", |entry| {
            Arc::make_mut(&mut entry.health).machine.memory = Measurement::measured(
                1,
                MachineMemory {
                    total_bytes: 3 * GIB,
                    available_bytes: GIB,
                },
            )
        }),
        ("standing memory", |entry| {
            Arc::make_mut(&mut entry.health)
                .memory_record
                .standing_bytes = Some(7 * GIB)
        }),
        ("build volume", |entry| {
            Arc::make_mut(&mut entry.health).build_volume = Some(BuildVolumeReport {
                root: "/builds".into(),
                state: BuildVolumeState::Absent {
                    reason: "not mounted".into(),
                },
                since_unix_ms: 1,
                suspended_cells: Vec::new(),
                readopted_cells: 0,
            })
        }),
        ("closed link", |entry| {
            entry.sender = mpsc::unbounded_channel().0
        }),
    ];
    for (name, edit) in moves {
        let mut entry = base.clone();
        edit(&mut entry);
        assert_ne!(placement_facts(&entry), facts, "{name}");
    }

    let mut refused = base.clone();
    refused
        .preparation_refusals
        .insert("another".into(), refusal("first"));
    assert_ne!(placement_facts(&refused), facts, "a refusal for a new key");

    let mut learned = base.clone();
    learned.learned_repositories = Arc::new([("p".to_string(), vec![None])].into());
    assert_ne!(placement_facts(&learned), facts, "a learned repository");

    let mut beat = base.clone();
    let mut next = (*beat.advertisement).clone();
    next.observed_at_unix_ms += 30_000;
    next.current_load += 1;
    beat.advertisement.replace(next);
    assert_eq!(beat.advertisement.observed_at_unix_ms, 30_001);
    beat.preparation_refusals
        .insert("held".into(), refusal("second"));
    assert_eq!(
        placement_facts(&beat),
        facts,
        "a heartbeat with the same capabilities, and a held refusal's new diagnostic"
    );
}

fn post_standing(
    fleet: &Arc<Fleet>,
    id: &str,
    standing_bytes: u64,
    after_snapshot: SnapshotCallback<SnapshotHook>,
) {
    Arc::make_mut(&mut fleet.connections.lock().get_mut(id).unwrap().health)
        .memory_record
        .standing_bytes = Some(standing_bytes);
    fleet.refigure_after_facts(id, after_snapshot);
}

async fn parked_on_three_machines() -> Arc<Fleet> {
    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    for id in ["a", "b", "c"] {
        measured_refusing(&fleet, id, room(0, 500));
    }
    fleet
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn facts_posted_during_a_re_figure_share_one_following_pass() {
    static FIGURED: AtomicUsize = AtomicUsize::new(0);
    static HELD: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(0);
    fn hold_first(_: &Arc<Fleet>) -> Option<SnapshotHook> {
        (FIGURED.fetch_add(1, Ordering::SeqCst) == 0)
            .then(|| -> SnapshotHook { Box::pin(async { HELD.acquire().await.unwrap().forget() }) })
    }

    let fleet = parked_on_three_machines().await;
    let (_joined, _waiter, deliveries) = join(&fleet, &movable("burst"), &Host::default()).await;
    let _deliveries = deliveries.expect("parks");
    post_standing(&fleet, "a", GIB, hold_first);
    until("the first pass to hold", || {
        FIGURED.load(Ordering::SeqCst) == 1
    })
    .await;
    for n in 2..20 {
        for id in ["a", "b", "c"] {
            post_standing(&fleet, id, n * GIB, hold_first);
        }
    }
    {
        let queue = fleet.refigures();
        let machines = ["a", "b", "c"].map(String::from).into();
        assert!(queue.running);
        assert_eq!(
            queue.wanted.as_ref().map(|(scope, _)| scope),
            Some(&RefigureScope::machines(machines))
        );
    }
    assert_eq!(FIGURED.load(Ordering::SeqCst), 1, "one pass at a time");
    HELD.add_permits(1);
    until("the runner to go idle", || !fleet.refigures().running).await;
    assert_eq!(
        FIGURED.load(Ordering::SeqCst),
        2,
        "54 posts over three machines cost one more pass"
    );
    assert!(fleet.refigures().wanted.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn posting_every_machines_facts_takes_one_pass() {
    static FIGURED: AtomicUsize = AtomicUsize::new(0);
    fn counted(_: &Arc<Fleet>) -> Option<SnapshotHook> {
        FIGURED.fetch_add(1, Ordering::SeqCst);
        None
    }

    let fleet = parked_on_three_machines().await;
    let (_joined, _waiter, deliveries) = join(&fleet, &movable("all"), &Host::default()).await;
    let _deliveries = deliveries.expect("parks");
    fleet.refigure_after_all_facts(counted);
    until("the pass to finish", || !fleet.refigures().running).await;
    assert_eq!(FIGURED.load(Ordering::SeqCst), 1);
    fleet.refigure_after_all_facts(counted);
    assert!(!fleet.refigures().running, "unchanged facts start no pass");
}

#[tokio::test]
async fn a_lost_machine_re_figures_only_entries_that_compare_every_machine() {
    let fleet = parked_on_three_machines().await;
    let host = Host::default();
    let (plain, _plain_waiter, plain_deliveries) = join(&fleet, &movable("plain"), &host).await;
    let (compared, _waiter, deliveries) = join(&fleet, &movable("compared"), &host).await;
    let _deliveries = (plain_deliveries.expect("parks"), deliveries.expect("parks"));
    fleet
        .lock_placing()
        .pending
        .get_mut(&compared.entry_id)
        .unwrap()
        .restart_dependent = true;
    let work = |scope: RefigureScope| {
        fleet
            .snapshot_refigure_work(&Refigure::Changed(scope))
            .into_iter()
            .map(|(entry_id, .., every_machine)| (entry_id, every_machine))
            .collect::<HashMap<_, _>>()
    };
    assert_eq!(
        work(RefigureScope::dependents()),
        HashMap::from([(compared.entry_id.clone(), true)])
    );
    assert_eq!(
        work(RefigureScope::machine("a")),
        HashMap::from([
            (compared.entry_id.clone(), false),
            (plain.entry_id.clone(), false)
        ])
    );
    let mut both = RefigureScope::machine("a");
    both.merge(RefigureScope::dependents());
    assert_eq!(
        work(both),
        HashMap::from([
            (compared.entry_id.clone(), true),
            (plain.entry_id.clone(), false)
        ])
    );
}

fn attach_unpriced(fleet: &Arc<Fleet>, id: &str) -> u64 {
    let (generation, frames) = attach_measured(fleet, id);
    ignore_offers(frames);
    generation
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicked_re_figure_still_reaches_every_waiting_entry() {
    static FIGURED: AtomicUsize = AtomicUsize::new(0);
    fn panics_first(_: &Arc<Fleet>) -> Option<SnapshotHook> {
        assert!(
            FIGURED.fetch_add(1, Ordering::SeqCst) > 0,
            "injected into the first entry of the first pass"
        );
        None
    }

    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    measured_refusing(&fleet, "a", room(0, 500));
    let host = Host::default();
    let (one, _one_waiter, one_deliveries) = join(&fleet, &movable("one"), &host).await;
    let (two, _two_waiter, two_deliveries) = join(&fleet, &movable("two"), &host).await;
    let _deliveries = (
        one_deliveries.expect("parks"),
        two_deliveries.expect("parks"),
    );

    let generation = attach_unpriced(&fleet, "b");
    fleet.placement_link_attached("b", generation, panics_first);
    until("the first pass to end", || {
        FIGURED.load(Ordering::SeqCst) == 2 && fleet.refigures().active.is_none()
    })
    .await;
    assert_eq!(
        FIGURED.load(Ordering::SeqCst),
        2,
        "the entry after the panic is still figured"
    );
    let mut reached = [&one, &two].map(|joined| candidates(&fleet, &joined.entry_id).len());
    reached.sort();
    assert_eq!(reached, [1, 2], "only the panicked entry still lacks b");
    assert!(
        !fleet.machine_facts_posted("b", |_| {}),
        "an identical heartbeat would not ask again"
    );

    candidacy(&fleet, &one.entry_id, &["a", "b"]).await;
    candidacy(&fleet, &two.entry_id, &["a", "b"]).await;
    until("the runner to go idle", || !fleet.refigures().running).await;
    assert_eq!(FIGURED.load(Ordering::SeqCst), 4, "one retried pass");
    assert!(fleet.refigures().wanted.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_re_figure_is_run_again_without_another_change() {
    static FIGURED: AtomicUsize = AtomicUsize::new(0);
    fn first_never_finishes(_: &Arc<Fleet>) -> Option<SnapshotHook> {
        (FIGURED.fetch_add(1, Ordering::SeqCst) == 0)
            .then(|| -> SnapshotHook { Box::pin(std::future::pending()) })
    }

    let fleet = Arc::new(Fleet::default().open_admission_for_test());
    measured_refusing(&fleet, "a", room(0, 500));
    let (joined, _waiter, deliveries) = join(&fleet, &movable("cancelled"), &Host::default()).await;
    let _deliveries = deliveries.expect("parks");
    for id in ["b", "c"] {
        let generation = attach_unpriced(&fleet, id);
        assert!(fleet.dispatcher_attached(id, generation, placement_facts, |_| {}));
    }

    fleet
        .refigures()
        .want(RefigureScope::machine("b"), first_never_finishes);
    assert!(fleet.refigures().claim());
    let runner = RefigureRunner {
        fleet: fleet.clone(),
        finished: false,
    };
    let mut run = Box::pin(runner.run());
    assert!(futures_util::poll!(&mut run).is_pending());
    assert_eq!(FIGURED.load(Ordering::SeqCst), 1, "held inside its pass");
    fleet
        .refigures()
        .want(RefigureScope::machine("c"), first_never_finishes);
    drop(run);
    {
        let queue = fleet.refigures();
        assert!(!queue.running);
        assert_eq!(
            queue.wanted.as_ref().map(|(scope, _)| scope),
            Some(&RefigureScope::machines(
                ["b", "c"].map(String::from).into()
            )),
            "the active scope and the queued one are both still wanted"
        );
    }

    fleet.ensure_placing_task(take_snapshot_hook);
    candidacy(&fleet, &joined.entry_id, &["a", "b", "c"]).await;
    until("the runner to go idle", || !fleet.refigures().running).await;
    fleet.runner_stop.begin(unix_time_ms());
}
