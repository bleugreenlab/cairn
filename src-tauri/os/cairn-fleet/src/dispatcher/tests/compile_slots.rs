use std::collections::HashMap;

use cairn_common::executor_protocol::{
    AnnouncedRoom, CellCommandClass, CompileSlots, MemoryRoom, Need, ResourceReservation,
    ResourceReservationSource,
};
use cairn_common::pipe_health::PipeFloorWork;
use cairn_common::wire_vocabulary::CellPriority;

use crate::seat::Seat;

use super::*;

#[test]
fn a_standalone_test_phase_releases_a_compile_slot_for_waiting_work() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("m", 1);
    let mut compiling = room(20, 64);
    compiling.cores.committed = 20;
    compiling.compiling = 2;
    assert_eq!(
        compiling.slots,
        CompileSlots {
            slots: 2,
            width: 10
        }
    );
    assert_eq!(compiling.free_slots(), 0);
    let compile = Need::of(
        &ResourceReservation {
            concurrency_units: 10,
            memory_bytes: GIB,
            ..ResourceReservation::default()
        },
        CellCommandClass::CargoTest,
        cairn_common::wire_vocabulary::CellAdmissionKind::Command,
        false,
        PipeFloorWork::Process,
        true,
        None,
        compiling.slots,
    );
    assert!(compile.compile);
    assert_eq!(compile.cores, 10);
    dispatcher.set_room("m", 1, 1, compiling.clone(), 0, &mut yes());
    assert!(dispatcher
        .enqueue(waiting(0, &["m"], &compile), 0, &mut yes())
        .assigned
        .is_empty());

    let mut testing = compiling;
    testing.cores.committed = 11;
    testing.compiling = 1;
    testing.test_cores = 1;
    assert_eq!(testing.free_slots(), 1);
    let effects = dispatcher.set_room("m", 1, 2, testing.clone(), 1, &mut yes());
    assert_eq!(offered(&effects), vec!["e0"]);
    assert!(!effects.assigned[0].reserve);
    assert_eq!(dispatcher.candidates("e0").unwrap()["m"].need.cores, 10);
    assert_eq!(dispatcher.room("m").unwrap().2.free_slots(), 0);

    dispatcher.claimed("e0", "m", 0, &mut yes());
    testing.charge(&compile);
    assert_eq!(testing.compiling, 2);
    assert_eq!(testing.cores.committed, 21);
    let effects = dispatcher.set_room("m", 1, 3, testing.clone(), 2, &mut yes());
    assert!(effects.assigned.is_empty());
    assert_eq!(dispatcher.room("m").unwrap().2, &testing);
    assert_eq!(dispatcher.room("m").unwrap().2.free_slots(), 0);
}

#[test]
fn an_interactive_compile_waits_for_memory_or_goes_where_it_is_free() {
    let compile = Need::of(
        &ResourceReservation {
            memory_bytes: 28 * GIB,
            disk_growth_bytes: GIB,
            concurrency_units: 8,
            source: ResourceReservationSource::Learned,
            ..ResourceReservation::default()
        },
        CellCommandClass::CargoTest,
        cairn_common::wire_vocabulary::CellAdmissionKind::Command,
        true,
        PipeFloorWork::Process,
        true,
        None,
        CompileSlots::of(32),
    );
    assert!(compile.compile && compile.interactive);
    let agent = |id: usize, machines: &[&str]| {
        let mut entry = waiting(id, machines, &compile);
        entry.priority = CellPriority::AgentInteractive;
        entry.reserve_from_unix_ms = entry.horizon_unix_ms;
        entry
    };
    let mut linting = room(32, 46);
    linting.compiling = 1;
    linting.cores.committed = 8;
    linting.memory = Some(MemoryRoom {
        available_bytes: 27 * GIB,
        owed_bytes: 5 * GIB,
        total_bytes: 46 * GIB,
    });

    let mut d = Dispatcher::default();
    for (id, announced) in [("bbs", linting.clone()), ("fedora", room(32, 125))] {
        d.attach(id, 1);
        d.set_room(id, 1, 1, announced, 0, &mut yes());
    }
    assert_eq!(
        assigned_to(&d.enqueue(agent(0, &["bbs", "fedora"]), 0, &mut yes())),
        [("e0", "fedora")]
    );

    let mut d = Dispatcher::default();
    d.attach("bbs", 1);
    d.set_room("bbs", 1, 1, linting, 0, &mut yes());
    assert!(d
        .enqueue(agent(1, &["bbs"]), 0, &mut yes())
        .assigned
        .is_empty());
    assert_eq!(d.reserved_on("e1"), None);
    let effects = d.set_room("bbs", 1, 2, room(32, 46), 1, &mut yes());
    assert_eq!(assigned_to(&effects), [("e1", "bbs")]);
    assert!(!effects.assigned[0].reserve);
}

#[test]
fn a_lane_larger_than_resident_net_capacity_never_holds_room() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("mac", 1);
    let mut idle = room(12, 32);
    idle.cores.committed = 2;
    idle.standing.cores = 2;
    idle.slots = CompileSlots::net(12, idle.standing.cores);
    dispatcher.set_room("mac", 1, 1, idle, 0, &mut yes());
    let mut impossible = waiting(0, &["mac"], &need(11, 1));
    impossible.seat = STOOD;
    impossible.reserve_from_unix_ms = 0;
    impossible.reserve_from_unix_ms = 0;
    let effects = dispatcher.enqueue(impossible, 0, &mut yes());
    assert!(
        effects.assigned.is_empty(),
        "impossible work must not reserve"
    );
    assert_eq!(dispatcher.reserved_on("e0"), None);
    let other = dispatcher.enqueue(waiting(1, &["mac"], &need(1, 1)), 0, &mut yes());
    assert_eq!(offered(&other), vec!["e1"]);
}

fn single_slot_busy() -> AnnouncedRoom {
    let mut occupied = busy(8, 64);
    occupied.compiling = 1;
    occupied
}

fn pinned_preview(now: u64, need: &Need) -> Waiting {
    let mut interactive = need.clone();
    interactive.interactive = true;
    let mut preview = waiting(9, &["m"], &interactive);
    preview.priority = CellPriority::AgentInteractive;
    preview.pinned_interactive_compile = Some("m".into());
    preview.may_spill = false;
    preview.queued_at_unix_ms = now;
    preview.reserve_from_unix_ms = preview.horizon_unix_ms;
    preview
}

#[test]
fn pinned_preview_takes_the_first_admissible_compile_vacancy() {
    let now = HOUR;
    let mut each = need(8, 16);
    each.compile = true;
    for (priority, seat) in [
        (CellPriority::ReviewCheck, Seat::Ordinary),
        (CellPriority::WriteCheck, Seat::Ordinary),
        (CellPriority::ReviewCheck, Seat::cadence(now + 100)),
        (CellPriority::ReviewCheck, Seat::cadence(now - 100)),
    ] {
        for exit in [None, Some(false), Some(true)] {
            let mut d = Dispatcher::default();
            d.attach("m", 1);
            d.set_room("m", 1, 1, single_slot_busy(), now, &mut yes());
            let mut check = waiting(0, &["m"], &each);
            check.priority = priority;
            check.seat = seat;
            check.reserve_from_unix_ms = now - 1;
            d.enqueue(check, now, &mut yes());
            d.decline("e0", "m", 1, now, &mut yes());
            d.set_room(
                "m",
                1,
                2,
                holding(single_slot_busy(), 0, &each),
                now,
                &mut yes(),
            );

            let mut preview = pinned_preview(now + 1, &each);
            if exit == Some(true) {
                preview.horizon_unix_ms = now + 2;
                preview.reserve_from_unix_ms = preview.horizon_unix_ms;
            }
            let joined = d.enqueue(preview, now + 1, &mut yes());
            assert_eq!(offered(&joined), ["e9"]);
            assert!(joined.assigned[0].reserve);
            assert_eq!(joined.assigned[0].authorized_from_unix_ms, Some(now + 1));
            d.decline("e9", "m", 2, now + 1, &mut yes());
            if let Some(expired) = exit {
                let effects = if expired {
                    let effects = d.deadline_reached(now + 2, &mut yes());
                    assert_eq!(effects.expired, ["e9"]);
                    effects
                } else {
                    d.withdraw("e9", now + 2, &mut yes())
                };
                for assignment in effects.assigned {
                    assert!(assignment.reserve);
                    d.decline(&assignment.entry_id, "m", 2, now + 2, &mut yes());
                }
            }
            let opened = d.set_room(
                "m",
                1,
                3,
                holding(room(8, 64), 0, &each),
                now + 3,
                &mut yes(),
            );
            let claims: Vec<_> = opened
                .assigned
                .iter()
                .filter(|a| !a.reserve)
                .map(|a| a.entry_id.as_str())
                .collect();
            assert_eq!(claims, [if exit.is_some() { "e0" } else { "e9" }]);
        }
    }
}

#[test]
fn only_a_hard_pin_on_a_single_slot_entitles_interactive_compile_headroom() {
    let now = HOUR;
    let mut each = need(8, 16);
    each.compile = true;
    for (pin, cores) in [("hard", 8), ("hard", 16), ("none", 8), ("warm", 8)] {
        let mut d = Dispatcher::default();
        d.attach("m", 1);
        let mut occupied = busy(cores, 64);
        occupied.compiling = occupied.slots.slots;
        d.set_room("m", 1, 1, occupied, now, &mut yes());
        let mut preview = pinned_preview(now, &each);
        if pin != "hard" {
            preview.pinned_interactive_compile = None;
            preview.may_spill = pin == "none";
            if pin == "warm" {
                preview.warm_home = Some("m".into());
            }
        }
        let local = preview.candidates["m"].clone();
        let joined = d.enqueue(preview, now, &mut yes());
        assert_eq!(
            joined.assigned.len(),
            usize::from(pin == "hard" && cores == 8)
        );
        assert!(joined.assigned.iter().all(|a| a.reserve));
        d.attach("peer", 1);
        assert!(d
            .set_room("peer", 1, 1, room(8, 64), now + 1, &mut yes())
            .assigned
            .is_empty());
        if pin == "none" {
            let widened = d.set_candidates(
                "e9",
                HashMap::from([("m".into(), local.clone()), ("peer".into(), local)]),
                now + 2,
                &mut yes(),
            );
            assert_eq!(assigned_to(&widened), [("e9", "peer")]);
            assert!(!widened.assigned[0].reserve);
        }
    }
}
