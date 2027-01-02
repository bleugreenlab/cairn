use cairn_common::executor_protocol::{
    AnnouncedRoom, CellCommandClass, CompileSlots, ResourceReservation,
};
use cairn_common::pipe_health::PipeFloorWork;

use super::*;

fn standing_room(cores: u64, standing: u32) -> AnnouncedRoom {
    let mut held = room(cores, 64);
    held.standing.cores = standing;
    held.cores.committed = u64::from(standing);
    held.slots = CompileSlots::net(u32::try_from(cores).unwrap(), standing);
    held
}

#[test]
fn a_fresh_home_is_never_placed_where_standing_residents_fill_the_machine() {
    let mut d = Dispatcher::default();
    d.attach("local", 1);
    d.attach("remote", 1);
    d.set_room("local", 1, 1, standing_room(14, 14), 0, &mut yes());
    d.set_room("remote", 1, 1, room(8, 64), 0, &mut yes());
    let warm_local = |mut entry: Waiting| {
        entry.candidates.get_mut("local").unwrap().warm = true;
        entry
    };
    let placed = d.enqueue(
        warm_local(home(0, &["local", "remote"], &need(1, 0))),
        0,
        &mut yes(),
    );
    assert_eq!(assigned_to(&placed), [("e0", "remote")]);
    let control = d.enqueue(
        warm_local(waiting(1, &["local", "remote"], &need(0, 0))),
        0,
        &mut yes(),
    );
    assert_eq!(assigned_to(&control), [("e1", "local")]);
    assert!(d.stranded(0).is_empty());
}

#[test]
fn a_home_bound_to_a_full_machine_waits_holding_nothing_until_its_residents_leave() {
    let mut d = Dispatcher::default();
    d.attach("local", 1);
    d.set_room("local", 1, 1, standing_room(14, 14), 0, &mut yes());
    let mut entry = home(0, &["local"], &need(1, 0));
    entry.may_spill = false;
    entry.seat = STOOD;
    entry.reserve_from_unix_ms = 0;
    let effects = d.enqueue(entry, 0, &mut yes());
    assert!(effects.assigned.is_empty(), "{effects:?}");
    assert_eq!(
        d.reserved_on("e0"),
        None,
        "no room is held it can never use"
    );
    assert!(matches!(d.shortfall("e0", "local", 0), Some(Err(_))));
    assert!(d.stranded(0).is_empty());

    let effects = d.set_room("local", 1, 2, room(14, 64), 0, &mut yes());
    assert_eq!(offered(&effects), vec!["e0"]);
    assert!(!effects.assigned[0].reserve);
}

#[test]
fn a_home_no_machine_can_ever_host_is_offered_and_held_nowhere() {
    let mut d = Dispatcher::default();
    for machine in ["a", "b"] {
        d.attach(machine, 1);
        d.set_room(machine, 1, 1, standing_room(8, 8), 0, &mut yes());
    }
    let mut entry = home(0, &["a", "b"], &need(1, 0));
    entry.seat = STOOD;
    entry.reserve_from_unix_ms = 0;
    let effects = d.enqueue(entry, 0, &mut yes());
    assert!(effects.assigned.is_empty(), "{effects:?}");
    assert_eq!(d.reserved_on("e0"), None);
    assert!(d.stranded(0).is_empty());
}

#[test]
fn a_home_waits_out_a_machine_busy_only_with_running_work() {
    let mut d = Dispatcher::default();
    d.attach("local", 1);
    let mut busy = busy(14, 64);
    busy.cores.committed = 14;
    d.set_room("local", 1, 1, busy, 0, &mut yes());
    let placed = d.enqueue(home(0, &["local"], &need(1, 0)), 0, &mut yes());
    assert_eq!(assigned_to(&placed), [("e0", "local")]);

    let mut wide = home(1, &["local"], &need(1, 0));
    wide.candidates.get_mut("local").unwrap().need = need(4, 1);
    wide.seat = STOOD;
    wide.reserve_from_unix_ms = 0;
    let effects = d.enqueue(wide, 0, &mut yes());
    assert_eq!(d.reserved_on("e1"), Some("local"), "{effects:?}");
}

#[test]
fn a_home_skips_a_machine_with_free_units_that_cannot_fit_its_batch() {
    let mut d = Dispatcher::default();
    d.attach("narrow", 1);
    d.attach("wide", 1);
    let mut narrow = room(12, 64);
    narrow.standing.cores = 2;
    narrow.cores.committed = 2;
    d.set_room("narrow", 1, 1, narrow, 0, &mut yes());
    d.set_room("wide", 1, 1, room(32, 64), 0, &mut yes());
    let mut entry = home(0, &["narrow", "wide"], &need(11, 1));
    entry.candidates.get_mut("narrow").unwrap().warm = true;
    assert_eq!(
        assigned_to(&d.enqueue(entry, 0, &mut yes())),
        [("e0", "wide")]
    );
}

fn compile_home(
    id: usize,
    machines: &[(&str, CompileSlots)],
    hosted: &crate::candidate::HostedWork,
) -> Waiting {
    let names: Vec<&str> = machines.iter().map(|(name, _)| *name).collect();
    let mut entry = waiting(id, &names, &need(0, 0));
    for (name, slots) in machines {
        let assembled = crate::candidate::assemble_candidate(crate::candidate::CandidateInputs {
            reservation: &ResourceReservation {
                concurrency_units: 0,
                ..ResourceReservation::default()
            },
            command_class: CellCommandClass::Other,
            admission_kind: cairn_common::wire_vocabulary::CellAdmissionKind::Residency,
            interactive: false,
            work: PipeFloorWork::Process,
            needs_build_volume: true,
            provisions: None,
            slots: *slots,
            warm: false,
            key: HardKey::default(),
            away: false,
            idle_fallback: IdleFallback::Ineligible,
            executor_id: name,
            os: "",
            scratch_holder_executor_id: None,
            publication: false,
            work_class: cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
            machine_role: cairn_common::executor_protocol::MachineRole::General,
            hosted: Some(hosted),
        });
        entry.candidates.get_mut(*name).unwrap().hosted = assembled.hosted;
    }
    entry
}

#[test]
fn a_compile_batch_home_skips_a_machine_short_of_its_stated_floor() {
    let narrow_slots = CompileSlots::net(12, 2);
    let mut narrow = room(12, 64);
    narrow.standing.cores = 2;
    narrow.standing.memory_bytes = 32 * GIB;
    narrow.cores.committed = 2;
    narrow.slots = narrow_slots;
    let wide = room(12, 64);
    let machines = [("narrow", narrow_slots), ("wide", wide.slots)];
    let place = |hosted: &crate::candidate::HostedWork| {
        let mut d = Dispatcher::default();
        d.attach("narrow", 1);
        d.attach("wide", 1);
        d.set_room("narrow", 1, 1, narrow.clone(), 0, &mut yes());
        d.set_room("wide", 1, 1, wide.clone(), 0, &mut yes());
        let mut entry = compile_home(0, &machines, hosted);
        entry.candidates.get_mut("narrow").unwrap().warm = true;
        let hosted_there = entry.candidates["narrow"].hosted.clone().unwrap();
        let placed = d.enqueue(entry, 0, &mut yes());
        (
            hosted_there,
            assigned_to(&placed)
                .into_iter()
                .map(|(_, machine)| machine.to_string())
                .collect::<Vec<_>>(),
        )
    };
    let stated = cairn_common::executor_protocol::StatedAdmission {
        class: None,
        memory_bytes: Some(40 * GIB),
        exclusive: false,
    };
    let floored =
        crate::candidate::HostedWork::of_batch(CellCommandClass::CargoTest, Some(&stated));
    let (hosted, chosen) = place(&floored);
    assert!(hosted.compile && !hosted.interactive && hosted.stated);
    assert_eq!(
        hosted.cores, narrow_slots.width,
        "the machine's own slot width"
    );
    assert_eq!(hosted.memory_bytes, 40 * GIB, "the stated floor");
    assert_eq!(chosen, ["wide"]);

    let unstated = crate::candidate::HostedWork::of_batch(CellCommandClass::CargoTest, None);
    let (hosted, chosen) = place(&unstated);
    assert!(hosted.compile && !hosted.stated);
    assert_eq!(chosen, ["narrow"], "its net slot width fits its net units");
}

#[test]
fn a_resident_change_reprices_a_waiting_compile() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("mac", 1);
    let mut occupied = room(12, 32);
    occupied.cores.committed = 12;
    occupied.compiling = occupied.slots.slots;
    let mut compile = need(1, 1);
    compile.compile = true;
    compile = compile.with_slots(occupied.slots);
    dispatcher.set_room("mac", 1, 1, occupied, 0, &mut yes());
    assert!(dispatcher
        .enqueue(waiting(0, &["mac"], &compile), 0, &mut yes())
        .assigned
        .is_empty());

    let mut idle = room(12, 32);
    idle.standing.cores = 2;
    idle.cores.committed = 2;
    idle.slots = CompileSlots::net(12, 2);
    let effects = dispatcher.set_room("mac", 1, 2, idle, 0, &mut yes());
    assert_eq!(offered(&effects), vec!["e0"]);
    assert_eq!(dispatcher.candidates("e0").unwrap()["mac"].need.cores, 10);
    assert!(!effects.assigned[0].reserve);
}

#[test]
fn resident_growth_releases_a_hold_that_can_no_longer_fit() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("mac", 1);
    let mut occupied = room(12, 32);
    occupied.cores.committed = 12;
    dispatcher.set_room("mac", 1, 1, occupied, 0, &mut yes());
    let mut senior = waiting(0, &["mac"], &need(11, 1));
    senior.seat = STOOD;
    senior.reserve_from_unix_ms = 0;
    senior.reserve_from_unix_ms = 0;
    let held = dispatcher.enqueue(senior, 0, &mut yes());
    assert!(held.assigned[0].reserve);
    dispatcher.decline("e0", "mac", 1, 0, &mut yes());

    let mut idle = room(12, 32);
    idle.standing.cores = 2;
    idle.cores.committed = 2;
    idle.slots = CompileSlots::net(12, 2);
    let idle = also_holding(idle, 0, &need(11, 1));
    let effects = dispatcher.set_room("mac", 1, 2, idle, 0, &mut yes());
    assert_eq!(dispatcher.reserved_on("e0"), None);
    assert!(effects
        .released
        .iter()
        .any(|(id, machine, _)| id == "e0" && machine == "mac"));
    assert!(effects.assigned.is_empty());
    assert_eq!(
        offered(&dispatcher.enqueue(waiting(1, &["mac"], &need(1, 1)), 0, &mut yes())),
        vec!["e1"]
    );
}
