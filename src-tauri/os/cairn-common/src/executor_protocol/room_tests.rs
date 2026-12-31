use super::*;
use crate::pipe_health::PipeFloorWork;

const GIB: u64 = 1 << 30;

#[test]
fn compile_slots_are_derived_from_the_concurrency_budget() {
    let slots = |units| {
        let CompileSlots { slots, width } = CompileSlots::of(units);
        (slots, width)
    };
    assert_eq!(slots(32), (4, 8));
    assert_eq!(slots(20), (2, 10));
    assert_eq!(slots(4), (1, 4));
    assert_eq!(slots(executor_cpu_budget(16, true)), (1, 14));
    assert_eq!(slots(0), (1, 1), "never zero");
    for units in 1..=256 {
        let CompileSlots { slots, width } = CompileSlots::of(units);
        assert!(slots * width <= units, "{units}");
        assert!(width >= COMPILE_SLOT_JOBS.min(units), "{units}");
    }
}

fn reservation(memory_bytes: u64) -> ResourceReservation {
    ResourceReservation {
        memory_bytes,
        disk_growth_bytes: GIB,
        concurrency_units: 32,
        source: ResourceReservationSource::Learned,
        ..ResourceReservation::default()
    }
}

fn need(memory_bytes: u64, class: CellCommandClass, interactive: bool) -> Need {
    Need::of(
        &reservation(memory_bytes),
        class,
        crate::wire_vocabulary::CellAdmissionKind::Command,
        interactive,
        PipeFloorWork::Process,
        true,
        None,
        CompileSlots::of(32),
    )
}

fn idle() -> AnnouncedRoom {
    AnnouncedRoom {
        standing: StandingRoom::default(),
        slots: CompileSlots::of(32),
        compiling: 0,
        test_cores: 0,
        cores: Allowance {
            limit: 32,
            committed: 0,
        },
        memory: Some(MemoryRoom {
            available_bytes: 120 * GIB,
            owed_bytes: 0,
            total_bytes: 125 * GIB,
        }),
        memory_budget: Some(Allowance {
            limit: 106 * GIB,
            committed: 0,
        }),
        disk: Some(DiskRoom {
            free_bytes: 500 * GIB,
            watermark_bytes: 50 * GIB,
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

#[test]
fn the_budget_is_charged_the_whole_measured_peak() {
    let mut measured = reservation(4 * GIB);
    measured.measured_peak_bytes = Some(30 * GIB);
    let need = Need::of(
        &measured,
        CellCommandClass::CargoTest,
        crate::wire_vocabulary::CellAdmissionKind::Command,
        false,
        PipeFloorWork::Process,
        true,
        None,
        CompileSlots::of(32),
    );
    assert_eq!(need.budget_memory_bytes, 30 * GIB);
    assert_eq!(need.memory_bytes, 30 * GIB);

    let mut room = idle();
    room.memory_budget = Some(Allowance {
        limit: 50 * GIB,
        committed: 0,
    });
    assert_eq!(fits(&room, &need), Ok(()));
    room.charge(&need);
    assert_eq!(room.memory_budget.unwrap().committed, 30 * GIB);
    room.cores.committed = 0;
    room.compiling = 0;
    assert!(matches!(fits(&room, &need), Err(RoomShort::Capacity)));

    let mut boundary = measured.clone();
    boundary.measured_peak_bytes = Some(20 * GIB);
    let at = Need::of(
        &boundary,
        CellCommandClass::CargoTest,
        crate::wire_vocabulary::CellAdmissionKind::Command,
        false,
        PipeFloorWork::Process,
        true,
        None,
        CompileSlots::of(32),
    );
    assert_eq!(fits(&room, &at), Ok(()));
    boundary.measured_peak_bytes = Some(20 * GIB + 1);
    let over = Need::of(
        &boundary,
        CellCommandClass::CargoTest,
        crate::wire_vocabulary::CellAdmissionKind::Command,
        false,
        PipeFloorWork::Process,
        true,
        None,
        CompileSlots::of(32),
    );
    assert!(matches!(fits(&room, &over), Err(RoomShort::Capacity)));

    let mut alone = idle();
    alone.memory_budget = Some(Allowance {
        limit: 25 * GIB,
        committed: 0,
    });
    assert!(matches!(fits(&alone, &need), Err(RoomShort::Capacity)));

    room.give_back(&need);
    assert_eq!(room.memory_budget.unwrap().committed, 0);
    assert_eq!(room.memory.unwrap().owed_bytes, 0);
}

fn idle_mac() -> AnnouncedRoom {
    AnnouncedRoom {
        slots: CompileSlots::of(12),
        cores: Allowance {
            limit: 12,
            committed: 0,
        },
        memory: Some(MemoryRoom {
            available_bytes: 18 * GIB,
            owed_bytes: 0,
            total_bytes: 24 * GIB,
        }),
        memory_budget: Some(Allowance {
            limit: 24 * GIB * 85 / 100,
            committed: 0,
        }),
        transient_work: Some(0),
        ..idle()
    }
}

fn charge(bytes: u64, admission: AdmissionMode) -> Need {
    let mut work = reservation(bytes);
    work.concurrency_units = 4;
    work.admission = admission;
    Need::of(
        &work,
        CellCommandClass::Other,
        crate::wire_vocabulary::CellAdmissionKind::Command,
        false,
        PipeFloorWork::Process,
        true,
        None,
        CompileSlots::of(12),
    )
}

const INCIDENT: u64 = 199 * GIB / 10;
const SECOND_RUN: u64 = 22 * GIB;

#[test]
fn an_idle_mac_admits_a_fallback_past_live_memory_and_the_soft_budget() {
    use AdmissionMode::{IdleMemoryFallback as Fallback, Ordinary};
    let mac = idle_mac();
    assert!(mac.idle_for_fallback());
    assert!(matches!(
        fits(&mac, &charge(INCIDENT, Ordinary)),
        Err(RoomShort::Memory(_))
    ));
    assert_eq!(fits(&mac, &charge(INCIDENT, Fallback)), Ok(()));
    assert!(fits(&mac, &charge(SECOND_RUN, Ordinary)).is_err());
    assert_eq!(fits(&mac, &charge(SECOND_RUN, Fallback)), Ok(()));
    let mut roomy = mac.clone();
    roomy.memory.as_mut().unwrap().available_bytes = 23 * GIB;
    assert_eq!(
        fits(&roomy, &charge(SECOND_RUN, Ordinary)),
        Err(RoomShort::Capacity)
    );
    assert_eq!(fits(&roomy, &charge(SECOND_RUN, Fallback)), Ok(()));
    assert_eq!(fits(&mac, &charge(4 * GIB, Fallback)), Ok(()));
    let mut shared = roomy.clone();
    shared.transient_work = Some(1);
    assert_eq!(fits(&shared, &charge(INCIDENT, Ordinary)), Ok(()));
    assert!(matches!(
        fits(&shared, &charge(INCIDENT, Fallback)),
        Err(RoomShort::Closed(_))
    ));
}

#[test]
#[allow(clippy::result_large_err)]
fn a_fallback_needs_an_idle_room_above_the_floor_and_every_other_gate() {
    let fallback = charge(INCIDENT, AdmissionMode::IdleMemoryFallback);
    let with = |need: &Need, edit: &dyn Fn(&mut AnnouncedRoom)| {
        let mut room = idle_mac();
        edit(&mut room);
        fits(&room, need)
    };
    let floor = |bytes: u64| {
        move |room: &mut AnnouncedRoom| room.memory.as_mut().unwrap().available_bytes = bytes
    };
    assert_eq!(
        with(&fallback, &floor(ADMISSION_MEMORY_FLOOR_BYTES)),
        Ok(())
    );
    assert!(with(&fallback, &floor(ADMISSION_MEMORY_FLOOR_BYTES - 1)).is_err());
    let over_budget = charge(SECOND_RUN, AdmissionMode::IdleMemoryFallback);
    assert!(with(&over_budget, &|room| room.memory = None).is_err());
    assert!(with(&fallback, &|room| room.transient_work = None).is_err());
    assert!(with(&fallback, &|room| room.transient_work = Some(1)).is_err());
    assert!(with(&fallback, &|room| room
        .memory
        .as_mut()
        .unwrap()
        .owed_bytes = 1)
    .is_err());
    assert!(with(&fallback, &|room| room.compiling = 1).is_err());
    assert!(with(&fallback, &|room| room.test_cores = 1).is_err());
    assert!(with(&fallback, &|room| room.cores.committed = 1).is_err());
    assert!(with(&fallback, &|room| room.provisioning.push(
        ProvisioningRoomHold {
            project_id: "p".into(),
            request_id: "r".into(),
            since_unix_ms: 0,
        }
    ))
    .is_err());
    let closure = RoomClosure {
        scope: RoomScope::Everything,
        reason: DeclineReason::Constraint,
        detail: Some("this executor is draining".into()),
        disk: None,
        conditions: Vec::new(),
    };
    assert!(matches!(
        with(&fallback, &|room| room.closures.push(closure.clone())),
        Err(RoomShort::Closed(_))
    ));
    assert!(matches!(
        with(&fallback, &|room| room.disk.as_mut().unwrap().free_bytes =
            50 * GIB),
        Err(RoomShort::Disk(_))
    ));
    assert_eq!(
        with(&fallback, &|room| room.disk_budget = Some(Allowance {
            limit: 0,
            committed: 0,
        })),
        Err(RoomShort::Capacity)
    );
    assert_eq!(
        with(&fallback, &|room| room.cores.limit = 2),
        Err(RoomShort::Capacity)
    );
}

#[test]
fn an_admitted_fallback_holds_its_machine_alone() {
    let fallback = charge(INCIDENT, AdmissionMode::IdleMemoryFallback);
    let mut charged = idle_mac();
    charged.charge(&fallback);
    let shell = Need::of(
        &reservation(0),
        CellCommandClass::Other,
        crate::wire_vocabulary::CellAdmissionKind::Command,
        true,
        PipeFloorWork::ShortCommand,
        false,
        None,
        CompileSlots::of(12),
    );
    for after in [idle_mac().admitting(&fallback), charged] {
        assert_eq!(after.memory.unwrap().free_bytes(), 0);
        assert_eq!(after.memory_budget.unwrap().committed, INCIDENT);
        assert_eq!(after.transient_work, Some(1));
        assert_eq!(
            after.alone.as_ref().map(|alone| alone.hold.reason),
            Some(AloneReason::IdleMemoryFallback)
        );
        assert!(fits(&after, &fallback).is_err(), "no second fallback");
        assert!(
            matches!(fits(&after, &shell), Err(RoomShort::Memory(_))),
            "not even an interactive shell"
        );
    }
    assert!(!idle_mac().drained().idle_for_fallback());
    assert!(!idle_mac().capacity().idle_for_fallback());
    let mut beside = idle_mac();
    beside.charge(&charge(GIB, AdmissionMode::Ordinary));
    let hold = charge(4 * GIB, AdmissionMode::Ordinary);
    beside.charge(&hold);
    beside.give_back(&hold);
    assert!(!beside.idle_for_fallback());
    let mut busy = idle_mac();
    busy.transient_work = Some(1);
    assert!(idle_mac().differs_materially(&busy));
    let mut busier = busy.clone();
    busier.transient_work = Some(2);
    assert!(!busier.differs_materially(&busy));
    let at_floor = |bytes: u64| {
        let mut room = idle_mac();
        room.memory.as_mut().unwrap().available_bytes = bytes;
        room
    };
    let below = at_floor(ADMISSION_MEMORY_FLOOR_BYTES - 1);
    let at = at_floor(ADMISSION_MEMORY_FLOOR_BYTES);
    assert!(!below.idle_for_fallback() && at.idle_for_fallback());
    assert!(at.differs_materially(&below));
    assert!(below.differs_materially(&at));
}

#[test]
fn standing_residency_survives_counterfactuals() {
    let mut room = idle();
    room.standing = StandingRoom {
        cores: 2,
        memory_bytes: 7 * GIB,
        disk_bytes: 3 * GIB,
    };
    room.slots = CompileSlots::net(32, room.standing.cores);
    room.cores.committed = 20;
    room.memory.as_mut().unwrap().available_bytes = 60 * GIB;
    room.memory.as_mut().unwrap().owed_bytes = 20 * GIB;
    room.reclaimable_memory_bytes = 10 * GIB;
    room.memory_budget.as_mut().unwrap().committed = 40 * GIB;
    room.disk.as_mut().unwrap().reserved_bytes = 15 * GIB;
    room.disk_budget = Some(Allowance {
        limit: 100 * GIB,
        committed: 15 * GIB,
    });
    let drained = room.drained();
    assert_eq!(drained.standing, room.standing);
    assert_eq!(drained.slots, room.slots);
    assert_eq!(drained.cores.committed, 2);
    assert_eq!(drained.memory.unwrap().available_bytes, 70 * GIB);
    assert_eq!(drained.memory.unwrap().owed_bytes, 0);
    assert_eq!(drained.memory_budget.unwrap().committed, 7 * GIB);
    assert_eq!(drained.disk.as_ref().unwrap().reserved_bytes, 3 * GIB);
    assert_eq!(drained.disk_budget.unwrap().committed, 3 * GIB);
    assert_eq!(drained.reclaimable_memory_bytes, 0);
    let capacity = room.capacity();
    assert_eq!(capacity.cores.committed, 2);
    assert_eq!(capacity.memory.unwrap().available_bytes, 118 * GIB);
    assert_eq!(capacity.memory_budget.unwrap().committed, 7 * GIB);
    assert_eq!(capacity.disk_budget.unwrap().committed, 3 * GIB);
    let mut changed = room.clone();
    changed.standing.memory_bytes += 1;
    assert!(changed.differs_materially(&room));
}

#[test]
fn net_slots_leave_residents_charged_even_when_exhausted() {
    let mut reservation = reservation(GIB);
    reservation.concurrency_units = 1;
    let gross = Need::of(
        &reservation,
        CellCommandClass::CargoTest,
        crate::wire_vocabulary::CellAdmissionKind::Command,
        false,
        PipeFloorWork::Process,
        false,
        None,
        CompileSlots::of(12),
    );
    let mut room = idle();
    room.cores = Allowance {
        limit: 12,
        committed: 2,
    };
    room.standing.cores = 2;
    room.slots = CompileSlots::net(12, 2);
    assert_eq!(
        room.slots,
        CompileSlots {
            slots: 1,
            width: 10
        }
    );
    assert_eq!(fits(&room, &gross), Err(RoomShort::Capacity));
    assert_eq!(fits(&room, &gross.with_slots(room.slots)), Ok(()));
    room.standing.cores = 12;
    room.cores.committed = 12;
    room.slots = CompileSlots::net(12, 12);
    assert_eq!(room.slots.width, 1);
    assert_eq!(
        fits(&room.drained(), &gross.with_slots(room.slots)),
        Err(RoomShort::Capacity)
    );
    assert_eq!(CompileSlots::net(12, 20), CompileSlots::of(0));
    let mut other = gross.clone();
    other.compile = false;
    assert_eq!(other.with_slots(CompileSlots::of(32)).cores, 1);
}

#[test]
fn test_phase_cores_do_not_consume_slots_but_memory_bounds_accumulation() {
    let reservation = ResourceReservation {
        concurrency_units: 10,
        memory_bytes: 7 * GIB,
        ..ResourceReservation::default()
    };
    let testing = lane_charge(
        &reservation,
        CellCommandClass::CargoTest,
        Some(LanePhase::Test {
            since_unix_ms: 1,
            tests: 100,
        }),
        Some(BuildJobs::new(10)),
        true,
    );
    let grouped = lane_charge(
        &reservation,
        CellCommandClass::CargoTest,
        Some(LanePhase::Test {
            since_unix_ms: 1,
            tests: 100,
        }),
        Some(BuildJobs::new(10)),
        false,
    );
    assert!(grouped.compile);
    assert!(!grouped.test);
    assert_eq!(grouped.cores, 10);
    assert!(!testing.compile);
    assert!(testing.test);
    assert_eq!(testing.cores, 1);
    assert_eq!(
        testing.memory_bytes,
        7 * GIB,
        "unmeasured test memory stays whole"
    );
    let mut room = idle();
    room.slots = CompileSlots::of(20);
    room.cores.limit = 20;
    room.memory = None;
    room.memory_budget.as_mut().unwrap().limit = 105 * GIB + GIB / 2;
    let compile = Need::of(
        &reservation,
        CellCommandClass::CargoTest,
        crate::wire_vocabulary::CellAdmissionKind::Command,
        false,
        PipeFloorWork::Process,
        true,
        None,
        room.slots,
    );
    for _ in 0..15 {
        assert_eq!(fits(&room, &compile), Ok(()));
        room.charge(&compile);
        room.compiling -= 1;
        room.cores.committed -= 9;
        room.test_cores += testing.cores;
    }
    assert_eq!(room.free_slots(), 2);
    assert_eq!(room.cores.committed, 15);
    assert_eq!(room.memory_budget.unwrap().committed, 105 * GIB);
    assert_eq!(fits(&room, &compile), Err(RoomShort::Capacity));

    room.memory_budget = None;
    room.memory = None;
    assert_eq!(
        fits(&room, &compile),
        Err(RoomShort::Capacity),
        "without either memory bound, ordinary test cores still bound accumulation",
    );
    room.memory = Some(MemoryRoom {
        available_bytes: 120 * GIB,
        owed_bytes: 105 * GIB,
        total_bytes: 125 * GIB,
    });
    assert_eq!(
        fits(&room, &compile),
        Ok(()),
        "a live reading is also a bound"
    );
    room.compiling = 3;
    room.cores.committed = 45;
    room.test_cores = 15;
    assert_eq!(room.free_slots(), 0);
    assert_eq!(fits(&room, &compile), Err(RoomShort::Capacity));
    assert_eq!(room.drained().compiling, 0);
    assert_eq!(room.drained().test_cores, 0);
}

#[test]
fn a_compile_needs_one_slot_and_its_whole_figure() {
    let mut slot_sized = reservation(30 * GIB);
    slot_sized.concurrency_units = 1;
    let compile = Need::of(
        &slot_sized,
        CellCommandClass::CargoTest,
        crate::wire_vocabulary::CellAdmissionKind::Command,
        false,
        PipeFloorWork::Process,
        true,
        None,
        CompileSlots::of(32),
    );
    assert_eq!(compile.cores, 8, "a compile asks at least one slot");
    assert_eq!(
        need(30 * GIB, CellCommandClass::CargoTest, false).cores,
        32,
        "a compile that declared the whole machine keeps it"
    );
    assert_eq!(compile.memory_bytes, 30 * GIB);
    let small = need(GIB, CellCommandClass::Other, false);
    assert_eq!(small.cores, 32, "other work asks what it asks");
    assert_eq!(
        small.memory_bytes, ADMISSION_MEMORY_FLOOR_BYTES,
        "every admission leaves the floor"
    );

    let mut room = idle();
    assert_eq!(fits(&room, &compile), Ok(()));
    room.cores.committed = 24;
    room.compiling = 3;
    assert_eq!(room.free_slots(), 1);
    assert_eq!(fits(&room, &compile), Ok(()));
    room.cores.committed = 32;
    room.compiling = 4;
    assert_eq!(room.free_slots(), 0);
    assert_eq!(fits(&room, &compile), Err(RoomShort::Capacity));

    let mut room = idle();
    room.memory = Some(MemoryRoom {
        available_bytes: 60 * GIB,
        owed_bytes: 31 * GIB,
        total_bytes: 125 * GIB,
    });
    assert!(matches!(
        fits(&room, &compile),
        Err(RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            floor_bytes,
            owed_bytes,
            ..
        })) if floor_bytes == 30 * GIB && owed_bytes == 31 * GIB
    ));
    room.memory = room.memory.map(|memory| MemoryRoom {
        owed_bytes: 30 * GIB,
        ..memory
    });
    assert_eq!(fits(&room, &compile), Ok(()));
    room.memory = None;
    assert_eq!(fits(&room, &compile), Ok(()));
}

#[test]
fn refusals_come_before_provisioning_disk_pressure_memory_and_capacity() {
    let compile = need(30 * GIB, CellCommandClass::CargoCheck, false);
    let mut room = idle();
    room.cores.committed = 32;
    room.memory = None;
    assert_eq!(fits(&room, &compile), Err(RoomShort::Capacity));

    let stall = HostPressureCondition::MemoryStall {
        full_avg10_millis: 300,
        entry_millis: 200,
        clear_millis: 100,
        stalled_since_unix_ms: 1,
        measured_at_unix_ms: 2,
    };
    room.closures.push(RoomClosure {
        scope: RoomScope::NonInteractive,
        reason: DeclineReason::Pressure,
        detail: None,
        disk: None,
        conditions: vec![stall.clone()],
    });
    assert_eq!(
        fits(&room, &compile),
        Err(RoomShort::Pressure(vec![stall.clone()]))
    );

    room.disk = room.disk.map(|disk| DiskRoom {
        free_bytes: 50 * GIB,
        ..disk
    });
    assert!(matches!(
        fits(&room, &compile),
        Err(RoomShort::Disk(HostPressureCondition::DiskFree { floor_bytes, .. }))
            if floor_bytes == 51 * GIB
    ));

    let provisioning = ProvisioningRoomHold {
        project_id: "p".into(),
        request_id: "r0".into(),
        since_unix_ms: 1,
    };
    room.provisioning.push(provisioning.clone());
    let provisions = Need {
        provisions: Some("p".into()),
        ..compile.clone()
    };
    assert_eq!(
        fits(&room, &provisions),
        Err(RoomShort::Provisioning(provisioning))
    );

    let drain = RoomClosure {
        scope: RoomScope::NonInteractive,
        reason: DeclineReason::Constraint,
        detail: Some("this executor is draining".into()),
        disk: None,
        conditions: Vec::new(),
    };
    room.closures.push(drain.clone());
    assert_eq!(fits(&room, &provisions), Err(RoomShort::Closed(drain)));
}

#[test]
fn interactive_work_is_held_only_by_what_covers_it() {
    let interactive = need(30 * GIB, CellCommandClass::Other, true);
    assert_eq!(interactive.cores, 32, "as many units as the machine has");
    assert_eq!(interactive.disk_bytes, 0, "a cell it has grows nothing");
    let mut room = idle();
    room.cores.committed = 32;
    room.memory = room.memory.map(|memory| MemoryRoom {
        owed_bytes: memory.available_bytes,
        ..memory
    });
    room.disk = room.disk.map(|disk| DiskRoom {
        free_bytes: 51 * GIB,
        reserved_bytes: 10 * GIB,
        ..disk
    });
    room.closures.push(RoomClosure {
        scope: RoomScope::NonInteractive,
        reason: DeclineReason::Constraint,
        detail: Some("this executor is draining".into()),
        disk: None,
        conditions: Vec::new(),
    });
    room.closures.push(RoomClosure {
        scope: RoomScope::NonInteractiveCompile,
        reason: DeclineReason::Pressure,
        detail: None,
        disk: None,
        conditions: vec![HostPressureCondition::TelemetryBlind {
            measurement: MachineMeasurement::Cpu,
            measured_at_unix_ms: 1,
            age_ms: 20_000,
            blind_after_ms: 15_000,
        }],
    });
    assert_eq!(fits(&room, &interactive), Ok(()));

    let volume = RoomClosure {
        scope: RoomScope::BuildVolume,
        reason: DeclineReason::BuildVolumeAbsent,
        detail: Some("absent".into()),
        disk: None,
        conditions: Vec::new(),
    };
    room.closures.push(volume.clone());
    assert_eq!(fits(&room, &interactive), Err(RoomShort::Closed(volume)));
}

#[test]
fn a_stated_floor_holds_through_the_test_phase() {
    let lane = |stated: Option<StatedReservation>| ResourceReservation {
        test_phase: Some(TestPhaseEvidence {
            peak_bytes: 4 * GIB,
            bytes_per_concurrent_test: GIB / 2,
        }),
        stated,
        ..reservation(20 * GIB)
    };
    let unstated = lane(None);
    let stepped = unstated.test_phase_charge_bytes(4).unwrap();
    assert!(stepped < 20 * GIB / 2, "{stepped}");
    let floored = lane(Some(StatedReservation {
        floor_bytes: Some(18 * GIB),
        exclusive: false,
    }));
    assert_eq!(floored.test_phase_charge_bytes(4), Some(18 * GIB));
    let (charged, _) = lane_memory_charge(
        &floored,
        Some(LanePhase::Test {
            since_unix_ms: 1,
            tests: 4,
        }),
        Some(BuildJobs::new(4).with_test_threads(&floored)),
    );
    assert!(charged >= 18 * GIB, "{charged}");
}

#[test]
fn stated_interactive_work_is_fitted_on_memory_and_exclusive_work_waits_for_alone() {
    let stated = |memory_bytes: u64, floor: Option<u64>, exclusive: bool| {
        Need::of(
            &ResourceReservation {
                stated: Some(StatedReservation {
                    floor_bytes: floor,
                    exclusive,
                }),
                ..reservation(memory_bytes)
            },
            CellCommandClass::Other,
            crate::wire_vocabulary::CellAdmissionKind::Command,
            true,
            PipeFloorWork::Process,
            true,
            None,
            CompileSlots::of(32),
        )
    };
    let with_available = |available: u64| {
        let mut room = idle();
        room.memory = Some(MemoryRoom {
            available_bytes: available,
            owed_bytes: 0,
            total_bytes: available,
        });
        room
    };
    let floored = stated(16 * GIB, Some(16 * GIB), false);
    assert!(floored.stated && floored.interactive && !floored.compile);
    assert!(matches!(
        fits(&with_available(8 * GIB), &floored),
        Err(RoomShort::Memory(_))
    ));
    assert_eq!(fits(&with_available(32 * GIB), &floored), Ok(()));
    let exclusive = stated(16 * GIB, None, true);
    assert!(exclusive.stated && exclusive.exclusive);
    assert!(fits(&with_available(8 * GIB), &exclusive).is_err());
    let plain = need(16 * GIB, CellCommandClass::Other, true);
    assert!(!plain.stated && !plain.exclusive);
    assert_eq!(fits(&with_available(8 * GIB), &plain), Ok(()));
    let mut alone = with_available(120 * GIB);
    alone.alone = Some(AloneRoom {
        hold: AloneHold {
            request_id: "r1".into(),
            reason: AloneReason::CallerStated,
        },
        charge_bytes: 20 * GIB,
    });
    let vitest = Need::of(
        &ResourceReservation {
            stated: Some(StatedReservation {
                floor_bytes: None,
                exclusive: true,
            }),
            ..reservation(GIB)
        },
        CellCommandClass::Vitest,
        crate::wire_vocabulary::CellAdmissionKind::Command,
        false,
        PipeFloorWork::Process,
        true,
        None,
        CompileSlots::of(32),
    );
    assert!(matches!(
        fits(&alone, &vitest),
        Err(RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            alone_beside: Some(_),
            ..
        }))
    ));
    assert!(fits(&alone, &need(GIB, CellCommandClass::CargoCheck, false)).is_err());
    assert!(fits(&alone, &need(GIB, CellCommandClass::Other, true)).is_err());
}

#[test]
fn an_interactive_compile_needs_the_room_a_compile_needs() {
    let compile = need(30 * GIB, CellCommandClass::CargoTest, true);
    assert!(compile.compile && compile.interactive);

    let mut short = idle();
    short.memory = Some(MemoryRoom {
        available_bytes: 27 * GIB,
        owed_bytes: 5 * GIB,
        total_bytes: 46 * GIB,
    });
    assert!(matches!(
        fits(&short, &compile),
        Err(RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            floor_bytes,
            alone_beside: None,
            ..
        })) if floor_bytes == 30 * GIB
    ));

    let mut alone = idle();
    alone.alone = Some(AloneRoom {
        hold: AloneHold {
            request_id: "r1".into(),
            reason: AloneReason::CommandSetsJobs,
        },
        charge_bytes: 20 * GIB,
    });
    assert!(matches!(
        fits(&alone, &compile),
        Err(RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            floor_bytes,
            alone_beside: Some(_),
            ..
        })) if floor_bytes == 50 * GIB
    ));

    let mut slotless = idle();
    slotless.compiling = slotless.slots.slots;
    assert_eq!(fits(&slotless, &compile), Err(RoomShort::Capacity));

    let mut budgeted = idle();
    budgeted.memory_budget = Some(Allowance {
        limit: 106 * GIB,
        committed: 80 * GIB,
    });
    assert_eq!(fits(&budgeted, &compile), Err(RoomShort::Capacity));

    let mut room = idle();
    room.disk = room.disk.map(|disk| DiskRoom {
        free_bytes: 51 * GIB,
        reserved_bytes: 10 * GIB,
        ..disk
    });
    room.closures.push(RoomClosure {
        scope: RoomScope::NonInteractive,
        reason: DeclineReason::Constraint,
        detail: Some("this executor is draining".into()),
        disk: None,
        conditions: Vec::new(),
    });
    room.closures.push(RoomClosure {
        scope: RoomScope::NonInteractiveCompile,
        reason: DeclineReason::Pressure,
        detail: None,
        disk: None,
        conditions: vec![HostPressureCondition::TelemetryBlind {
            measurement: MachineMeasurement::Cpu,
            measured_at_unix_ms: 1,
            age_ms: 20_000,
            blind_after_ms: 15_000,
        }],
    });
    assert_eq!(fits(&room, &compile), Ok(()));
    assert!(fits(&room, &need(30 * GIB, CellCommandClass::CargoTest, false)).is_err());
}

#[test]
fn unclassified_interactive_work_is_fitted_beside_a_compile() {
    let script = need(2 * GIB, CellCommandClass::Other, true);
    assert!(script.unclassified && !script.compile);
    let full = |compiling: u32| {
        let mut room = idle();
        room.compiling = compiling;
        room.cores.committed = 32;
        room.memory = Some(MemoryRoom {
            available_bytes: 40 * GIB,
            owed_bytes: 39 * GIB,
            total_bytes: 46 * GIB,
        });
        room
    };
    assert_eq!(fits(&full(0), &script), Ok(()), "no compile company");
    assert!(matches!(
        fits(&full(1), &script),
        Err(RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            alone_beside: None,
            ..
        }))
    ));
    assert_eq!(
        fits(&full(1), &need(2 * GIB, CellCommandClass::Vitest, true)),
        Ok(()),
        "classified work that compiles nothing keeps its exemption"
    );

    let mut roomy = full(1);
    roomy.memory = Some(MemoryRoom {
        available_bytes: 40 * GIB,
        owed_bytes: 30 * GIB,
        total_bytes: 46 * GIB,
    });
    assert_eq!(fits(&roomy, &script), Ok(()), "never held by capacity");
    roomy.alone = Some(AloneRoom {
        hold: AloneHold {
            request_id: "lane".into(),
            reason: AloneReason::CommandSetsJobs,
        },
        charge_bytes: 20 * GIB,
    });
    assert_eq!(
        fits(&roomy, &script),
        Ok(()),
        "interactive non-compile fits beside CommandSetsJobs when memory fits"
    );
    roomy.alone = Some(AloneRoom {
        hold: AloneHold {
            request_id: "lane".into(),
            reason: AloneReason::CallerStated,
        },
        charge_bytes: 20 * GIB,
    });
    assert!(matches!(
        fits(&roomy, &script),
        Err(RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            alone_beside: Some(_),
            ..
        }))
    ));
}

#[test]
fn an_interactive_compile_passes_a_hold_only_into_physical_room() {
    let compile = need(30 * GIB, CellCommandClass::CargoTest, true);
    let hold = need(100 * GIB, CellCommandClass::CargoTest, false);
    assert!(passes_protected_hold(
        compile.interactive,
        false,
        (9, "late"),
        (1, "aged")
    ));
    let mut room = idle();
    room.charge(&hold);
    assert!(matches!(
        fits_offer(&room, &compile, Precedence::Behind),
        Err(RoomShort::Memory(_))
    ));
    assert_eq!(
        fits_offer(&room, &compile, Precedence::Passes(&hold)),
        Ok(())
    );

    room.memory = room.memory.map(|memory| MemoryRoom {
        available_bytes: 25 * GIB,
        ..memory
    });
    assert!(matches!(
        fits_offer(&room, &compile, Precedence::Passes(&hold)),
        Err(RoomShort::Memory(_))
    ));
}

#[test]
fn a_lane_running_alone_holds_compiles_and_unclassified_work_only() {
    let mut room = idle();
    room.alone = Some(AloneRoom {
        hold: AloneHold {
            request_id: "r1".into(),
            reason: AloneReason::CommandSetsJobs,
        },
        charge_bytes: 20 * GIB,
    });
    assert!(matches!(
        fits(&room, &need(10 * GIB, CellCommandClass::CargoClippy, false)),
        Err(RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            floor_bytes,
            alone_beside: Some(_),
            ..
        })) if floor_bytes == 30 * GIB
    ));
    let mut vitest = need(10 * GIB, CellCommandClass::Vitest, false);
    vitest.cores = 1;
    assert_eq!(fits(&room, &vitest), Ok(()));
    let mut other = need(10 * GIB, CellCommandClass::Other, false);
    other.cores = 1;
    assert!(matches!(
        fits(&room, &other),
        Err(RoomShort::Memory(HostPressureCondition::MemoryAvailable {
            alone_beside: Some(_),
            ..
        }))
    ));
}

#[test]
fn interactive_other_respects_hold_scope_and_live_memory() {
    for (reason, shares) in [
        (AloneReason::CommandSetsJobs, true),
        (AloneReason::CallerStated, false),
        (AloneReason::IdleMemoryFallback, false),
    ] {
        let mut room = idle();
        room.cores.committed = room.cores.limit;
        room.compiling = room.slots.slots;
        room.alone = Some(AloneRoom {
            hold: AloneHold {
                request_id: "lane".into(),
                reason,
            },
            charge_bytes: 8 * GIB,
        });
        for stated in [false, true] {
            let request = Need {
                stated,
                ..need(GIB, CellCommandClass::Other, true)
            };
            let floor = request.memory_bytes;
            for free in [floor - 1, floor] {
                room.memory = Some(MemoryRoom {
                    available_bytes: 8 * GIB + free,
                    owed_bytes: 8 * GIB,
                    total_bytes: 32 * GIB,
                });
                assert_eq!(fits(&room, &request).is_ok(), shares && free == floor);
            }
            if shares {
                for blocked in [
                    Need {
                        interactive: false,
                        ..request.clone()
                    },
                    Need {
                        exclusive: true,
                        ..request.clone()
                    },
                    need(GIB, CellCommandClass::CargoClippy, true),
                ] {
                    assert!(matches!(
                        fits(&room, &blocked),
                        Err(RoomShort::Memory(HostPressureCondition::MemoryAvailable {
                            alone_beside: Some(_),
                            ..
                        }))
                    ));
                }
            }
        }
        if shares {
            let plain = need(GIB, CellCommandClass::Other, true);
            let floored = Need {
                stated: true,
                ..plain.clone()
            };
            room.memory_budget = Some(Allowance {
                limit: GIB,
                committed: GIB,
            });
            assert_eq!(fits(&room, &plain), Ok(()));
            assert_eq!(fits(&room, &floored), Err(RoomShort::Capacity));
            let capacity = room.capacity_short(&floored);
            assert!(capacity.memory_budget && !capacity.cores);
            room.memory = None;
            for budget in [room.memory_budget, None] {
                room.memory_budget = budget;
                for request in [&plain, &floored] {
                    assert!(matches!(fits(&room, request), Err(RoomShort::Closed(_))));
                }
            }
        }
    }
}

#[test]
fn a_memory_short_behind_a_lone_lane_never_prints_a_false_inequality() {
    let hold = AloneHold {
        request_id: "r1".into(),
        reason: AloneReason::CommandSetsJobs,
    };
    assert_eq!(
        describe_memory_short(63 * GIB, Some(64 * GIB), 0, &[], 2 * GIB, Some(&hold)),
        hold.describe()
    );
    assert_eq!(
        describe_memory_short(10 * GIB, None, 4 * GIB, &[], 8 * GIB, Some(&hold)),
        format!(
            "memory short: {}; owed 4.0 GiB + 8.0 GiB for this request > available 10.0 GiB",
            hold.describe()
        )
    );
}

#[test]
fn the_drained_room_is_capacity_with_every_running_job_ended() {
    let mut room = idle();
    room.cores.committed = 32;
    room.memory = Some(MemoryRoom {
        available_bytes: 10 * GIB,
        owed_bytes: 40 * GIB,
        total_bytes: 125 * GIB,
    });
    room.reclaimable_memory_bytes = 200 * GIB;
    let compile = need(30 * GIB, CellCommandClass::CargoTest, false);
    assert!(fits(&room, &compile).is_err());
    let drained = room.drained();
    assert_eq!(drained.memory.unwrap().available_bytes, 125 * GIB);
    assert_eq!(drained.cores.committed, 0);
    assert_eq!(fits(&drained, &compile), Ok(()));
}

#[test]
fn an_offer_ahead_of_the_protected_hold_is_judged_without_it() {
    let mut slot_sized = reservation(40 * GIB);
    slot_sized.concurrency_units = 2;
    let hold = Need::of(
        &slot_sized,
        CellCommandClass::CargoTest,
        crate::wire_vocabulary::CellAdmissionKind::Command,
        false,
        PipeFloorWork::Process,
        true,
        None,
        CompileSlots::of(32),
    );
    assert_eq!((hold.cores, hold.charged_cores), (8, 2));
    let mut room = idle();
    room.disk_budget = Some(Allowance {
        limit: 100 * GIB,
        committed: 3 * GIB,
    });
    let before = room.clone();
    room.charge(&hold);
    assert_eq!(room.cores.committed, 2);
    let mut given = room.clone();
    given.give_back(&hold);
    assert_eq!(given, before);

    let offer = need(50 * GIB, CellCommandClass::Other, false);
    assert!(fits_offer(&room, &offer, Precedence::Behind).is_err());
    assert_eq!(fits_offer(&room, &offer, Precedence::Passes(&hold)), Ok(()));

    assert!(passes_protected_hold(true, false, (9, "b"), (1, "a")));
    assert!(!passes_protected_hold(false, false, (1, "a"), (9, "b")));
    assert!(passes_protected_hold(false, true, (1, "b"), (1, "c")));
    assert!(!passes_protected_hold(false, true, (2, "a"), (1, "z")));
}

#[test]
fn only_a_material_change_is_news() {
    let room = idle();
    assert!(!room.differs_materially(&room.clone()));
    let mut moved = room.clone();
    moved.memory = moved.memory.map(|memory| MemoryRoom {
        available_bytes: memory.available_bytes - GIB,
        ..memory
    });
    assert!(
        !moved.differs_materially(&room),
        "1 GiB of 125 is under 2% of the machine"
    );
    moved.memory = moved.memory.map(|memory| MemoryRoom {
        available_bytes: memory.available_bytes - 2 * GIB,
        ..memory
    });
    assert!(moved.differs_materially(&room), "3 GiB is news");

    let mut claimed = room.clone();
    claimed.cores.committed = 8;
    assert!(claimed.differs_materially(&room), "a claim is news");

    let braked = |at| {
        let mut room = idle();
        room.closures.push(RoomClosure {
            scope: RoomScope::NonInteractive,
            reason: DeclineReason::Pressure,
            detail: None,
            disk: None,
            conditions: vec![HostPressureCondition::MemoryStall {
                full_avg10_millis: 300,
                entry_millis: 200,
                clear_millis: 100,
                stalled_since_unix_ms: 1,
                measured_at_unix_ms: at,
            }],
        });
        room
    };
    assert!(braked(1).differs_materially(&room));
    assert!(!braked(2).differs_materially(&braked(1)));
}
