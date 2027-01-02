use super::*;
use crate::dispatcher::{Candidate, Waiting};
use crate::dispatcher::{Dispatcher, Effects};
use crate::eligibility::{admission_kind, pipe_floor_work};
use crate::seat::Seat;
use cairn_common::executor_protocol::{
    Allowance, AloneHold, AloneReason, AloneRoom, CellCommandClass, ExecutorSelector, MemoryRoom,
    OwnerDeathPolicy, ResidencyAcquireRequest, ResidencyFootprint, ResidencyHolder,
    ResourceReservation,
};
use cairn_common::executor_protocol::{
    AnnouncedRoom, CellRequest, CompileSlots, Need, RepositoryLocator,
};
use cairn_common::pipe_health::PipeFloorWork;
use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};

const GIB: u64 = 1 << 30;
const MIB: u64 = 1 << 20;
const NOW: u64 = 1_000;
const SLOTS: CompileSlots = CompileSlots { slots: 4, width: 8 };

fn bbs() -> AnnouncedRoom {
    AnnouncedRoom {
        standing: Default::default(),
        slots: SLOTS,
        compiling: 1,
        test_cores: 0,
        cores: Allowance {
            limit: 32,
            committed: 10,
        },
        memory: Some(MemoryRoom {
            available_bytes: 31 * GIB,
            owed_bytes: 19 * GIB,
            total_bytes: 62 * GIB,
        }),
        memory_budget: None,
        disk: None,
        disk_budget: None,
        reclaimable_memory_bytes: 0,
        alone: Some(AloneRoom {
            hold: AloneHold {
                request_id: "slot-872".into(),
                reason: AloneReason::CallerStated,
            },
            charge_bytes: 31 * GIB,
        }),
        cell_room: None,
        provisioning: Vec::new(),
        holds: Vec::new(),
        closures: Vec::new(),
        transient_work: None,
    }
}

fn acquisition() -> CellRequest {
    crate::residency_store::residency_placement_request(&ResidencyAcquireRequest {
        dev_setup_memory_bytes: 0,
        dev_home_actor: None,
        explicit_executor_name: None,
        holder: ResidencyHolder::Job {
            job_id: "a00cc6c2".into(),
        },
        repository: RepositoryLocator::ManagedObjects {
            project_id: "p".into(),
            repository_id: "p".into(),
            object_format: cairn_common::executor_protocol::GitObjectFormat::Sha1,
        },
        executor: Some(ExecutorSelector {
            name: Some("bbs".into()),
            ..ExecutorSelector::default()
        }),
        owner_ref: None,
        selector: None,
        initial_base_commit: "abc".into(),
        footprint: ResidencyFootprint {
            memory_bytes: 64 * MIB,
            disk_growth_bytes: GIB,
        },
        death_policy: OwnerDeathPolicy {
            heartbeat_timeout_ms: 30_000,
            reclaim_grace_ms: 30_000,
        },
        priority: CellPriority::AgentInteractive,
        wait_horizon_unix_ms: NOW + 600_000,
        waiting_since_unix_ms: NOW,
    })
}

fn need_of(request: &CellRequest, kind: CellAdmissionKind) -> Need {
    Need::of(
        &request.resource_reservation,
        request.command_class,
        kind,
        true,
        pipe_floor_work(request),
        false,
        None,
        SLOTS,
    )
}

fn waiting(entry_id: &str, need: Need, priority: CellPriority, sequence: u64) -> Waiting {
    Waiting {
        entry_id: entry_id.into(),
        seat: Seat::Ordinary,
        priority,
        queued_at_unix_ms: NOW,
        sequence,
        horizon_unix_ms: NOW + 600_000,
        reserve_from_unix_ms: NOW + 600_000,
        pinned_interactive_compile: None,
        candidates: [(
            "bbs".to_string(),
            Candidate {
                need,
                os: String::new(),
                warm: false,
                preference: Default::default(),
                key: Default::default(),
                away: false,
                idle_fallback: Default::default(),
                hosted: None,
            },
        )]
        .into(),
        warm_home: None,
        may_spill: false,
    }
}

fn offered(effects: &Effects) -> Vec<&str> {
    effects
        .assigned
        .iter()
        .map(|assignment| assignment.entry_id.as_str())
        .collect()
}

#[test]
fn a_job_acquisition_named_onto_a_machine_is_offered_beside_a_lane_running_alone() {
    let mut yes = |_: &str, _: &str| true;
    let mut d = Dispatcher::default();
    d.attach("bbs", 1);
    d.set_room("bbs", 1, 1, bbs(), NOW, &mut yes);

    let other = Need::of(
        &ResourceReservation {
            concurrency_units: 1,
            memory_bytes: GIB,
            ..ResourceReservation::default()
        },
        CellCommandClass::Vitest,
        CellAdmissionKind::Command,
        false,
        PipeFloorWork::Process,
        false,
        None,
        SLOTS,
    );
    let placed = d.enqueue(
        waiting("other", other, CellPriority::ReviewCheck, 0),
        NOW,
        &mut yes,
    );
    assert_eq!(offered(&placed), ["other"], "other work keeps placing");

    let request = acquisition();
    assert_eq!(request.resource_reservation.concurrency_units, 0);
    assert_eq!(
        request.executor.as_ref().and_then(|s| s.name.as_deref()),
        Some("bbs")
    );

    let unclassified = need_of(&request, CellAdmissionKind::Command);
    assert!(unclassified.unclassified);
    let held = d.enqueue(
        waiting(
            "older",
            unclassified.clone(),
            CellPriority::AgentInteractive,
            1,
        ),
        NOW,
        &mut yes,
    );
    assert!(offered(&held).is_empty());
    match kept_off(&d, "older", "bbs", NOW) {
        Some(KeptOff::Short(words)) => {
            assert!(words.starts_with("its alone hold to clear"), "{words}")
        }
        _ => panic!("the parked list must name what holds it"),
    }
    let Some(Err(short)) = d.shortfall("older", "bbs", NOW) else {
        panic!("the lone lane holds it");
    };
    assert_eq!(
        room_short_reason(&short, &unclassified),
        None,
        "no memory inequality is recorded for a hold"
    );

    let need = need_of(&request, admission_kind(&request));
    assert!(!need.unclassified, "an acquisition runs no command");
    let joined = d.enqueue(
        waiting("acquire", need, CellPriority::AgentInteractive, 2),
        NOW,
        &mut yes,
    );
    assert_eq!(offered(&joined), ["acquire"], "offered at once");
    assert!(d.stranded(NOW).is_empty());
}
