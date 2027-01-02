use cairn_common::executor_protocol::{fits, AnnouncedRoom};
use cairn_common::wire_vocabulary::CellPriority;
use rand::{Rng, SeedableRng};

use crate::seat::Seat;

use super::*;

fn on_os(mut w: Waiting, scarce: &str) -> Waiting {
    for (machine, candidate) in &mut w.candidates {
        candidate.os = if machine == "a" { scarce } else { "linux" }.to_string();
    }
    w
}

fn one_scarce_machine(rooms: [AnnouncedRoom; 3]) -> Dispatcher {
    let mut d = Dispatcher::default();
    for (machine, figures) in ["a", "b", "c"].into_iter().zip(rooms) {
        d.attach(machine, 1);
        d.set_room(machine, 1, 1, figures, 0, &mut yes());
    }
    d
}

#[test]
fn a_guest_gives_its_hold_to_work_that_can_only_run_there() {
    let each = need(8, 16);
    for scarce in ["macos", "windows"] {
        for (seat, gives_up) in [(Seat::Ordinary, true), (Seat::Deferred, false)] {
            let mut d = one_scarce_machine([busy(8, 64), busy(8, 64), busy(8, 64)]);
            let mut guest = on_os(waiting(0, &["a", "b", "c"], &each), scarce);
            guest.reserve_from_unix_ms = 0;
            let held = d.enqueue(guest, 10, &mut yes());
            assert_eq!(assigned_to(&held), [("e0", "a")]);
            d.decline("e0", "a", 1, 10, &mut yes());
            assert_eq!(d.reserved_on("e0"), Some("a"));

            let mut bound = on_os(waiting(1, &["a"], &each), scarce);
            bound.seat = seat;
            bound.reserve_from_unix_ms = 0;
            let joined = d.enqueue(bound, 20, &mut yes());
            if gives_up {
                assert_eq!(joined.released, [("e0".to_string(), "a".to_string(), 1)]);
                assert_eq!(d.reserved_on("e1"), Some("a"));
                assert_eq!(d.reserved_on("e0"), Some("b"));
            } else {
                assert_eq!(d.reserved_on("e0"), Some("a"), "a lower seat waits");
                assert_eq!(d.reserved_on("e1"), None);
            }
            assert!(d.stranded(20).is_empty());
        }
    }
}

#[test]
fn a_guest_holds_room_no_other_work_there_can_take() {
    let each = need(8, 16);
    let guest = || {
        let mut guest = on_os(waiting(0, &["a", "b", "c"], &each), "macos");
        guest.reserve_from_unix_ms = 0;
        guest
    };
    let mut bound = on_os(waiting(1, &["a"], &each), "macos");
    bound.reserve_from_unix_ms = 0;
    let full = || [busy(8, 64), busy(8, 64), busy(8, 64)];

    let mut elsewhere = one_scarce_machine(full());
    elsewhere.attach("d", 1);
    elsewhere.set_room("d", 1, 1, room(8, 64), 0, &mut yes());
    let mut either = bound.clone();
    let on_a = either.candidates["a"].clone();
    either.candidates.insert("d".into(), on_a);
    let offered_d = elsewhere.enqueue(either, 10, &mut yes());
    assert_eq!(assigned_to(&offered_d), [("e1", "d")]);
    let held = elsewhere.enqueue(guest(), 20, &mut yes());
    assert_eq!(assigned_to(&held), [("e0", "a")]);

    let mut refused = one_scarce_machine(full());
    refused.enqueue(bound, 10, &mut yes());
    refused.decline("e1", "a", 1, 10, &mut yes());
    refused.set_room("a", 1, 2, busy(8, 63), 20, &mut yes());
    assert_eq!(refused.reserved_on("e1"), None, "the machine kept no hold");
    let held = refused.enqueue(guest(), 30, &mut yes());
    assert_eq!(assigned_to(&held), [("e0", "a")]);
    refused.decline("e0", "a", 2, 30, &mut yes());
    assert!(refused.stranded(30).is_empty());

    let figures = holding(busy(8, 62), 0, &each);
    refused.set_room("a", 1, 3, figures, 40, &mut yes());
    assert_eq!(refused.reserved_on("e1"), Some("a"), "it can ask again");
    assert_eq!(refused.reserved_on("e0"), Some("b"));
}

#[test]
fn an_interactive_guest_cannot_pass_a_hold_but_uses_the_room_beside_it() {
    let each = need(8, 16);
    let mut compile = need(8, 16);
    compile.compile = true;
    compile.interactive = true;
    for (cores, scarce, takes) in [(8, "macos", false), (8, "linux", true), (16, "macos", true)] {
        let mut d = one_scarce_machine([busy(cores, 64), busy(8, 64), busy(8, 64)]);
        let mut bound = on_os(waiting(1, &["a"], &each), scarce);
        bound.reserve_from_unix_ms = 0;
        d.enqueue(bound, 10, &mut yes());
        d.decline("e1", "a", 1, 10, &mut yes());
        let mut guest = on_os(waiting(0, &["a", "b", "c"], &compile), scarce);
        guest.priority = CellPriority::AgentInteractive;
        d.enqueue(guest, 20, &mut yes());
        let mut full = holding(room(cores, 64), 1, &each);
        full.closures
            .push(cairn_common::executor_protocol::RoomClosure {
                scope: cairn_common::executor_protocol::RoomScope::NonInteractive,
                reason: cairn_common::executor_protocol::DeclineReason::Pressure,
                detail: None,
                disk: None,
                conditions: Vec::new(),
            });
        let opened = d.set_room("a", 1, 2, full, 30, &mut yes());
        assert_eq!(
            offered(&opened).contains(&"e0"),
            takes,
            "{cores} cores on {scarce}"
        );
    }
}

#[test]
fn freed_scarce_room_goes_to_the_work_that_can_only_run_there() {
    let each = need(8, 16);
    for (scarce, first) in [("macos", "e1"), ("windows", "e1"), ("linux", "e0")] {
        let mut d = one_scarce_machine([busy(8, 64), busy(8, 64), busy(8, 64)]);
        d.enqueue(
            on_os(waiting(0, &["a", "b", "c"], &each), scarce),
            10_000,
            &mut yes(),
        );
        d.enqueue(on_os(waiting(1, &["a"], &each), scarce), 10_000, &mut yes());
        let freed = d.set_room("a", 1, 2, room(8, 64), 20_000, &mut yes());
        assert_eq!(offered(&freed), [first], "{scarce}");
    }
    let mut d = one_scarce_machine([busy(8, 64), busy(8, 64), busy(8, 64)]);
    d.enqueue(
        on_os(waiting(0, &["a", "b", "c"], &each), "macos"),
        10_000,
        &mut yes(),
    );
    let freed = d.set_room("a", 1, 2, room(8, 64), 20_000, &mut yes());
    assert_eq!(offered(&freed), ["e0"], "idle scarce room is never wasted");
}

#[test]
fn work_that_can_run_somewhere_is_never_a_guest_everywhere() {
    let machines = ["a", "b", "c", "d", "e", "f"];
    let mut rng = rand::rngs::StdRng::seed_from_u64(11);
    let mut guests = 0;
    for case in 0..2_000 {
        let mut d = Dispatcher::default();
        for machine in machines {
            if rng.gen_bool(0.8) {
                d.attach(machine, 1);
                let figures = room(rng.gen_range(4..33), rng.gen_range(16..128));
                d.set_room(machine, 1, 1, figures, 0, &mut yes());
            }
        }
        let mut w = waiting(0, &machines, &need(4, 32));
        for candidate in w.candidates.values_mut() {
            *candidate = random_candidate(&mut rng, false, candidate.need.clone());
            candidate.os = ["linux", "macos", "windows"][rng.gen_range(0..3)].to_string();
        }
        let guest_on = d.guest_machines(&w);
        guests += guest_on.len();
        let hosting: Vec<&MachineId> = w
            .candidates
            .iter()
            .filter(|(id, candidate)| {
                !candidate.away
                    && d.room(id).is_some_and(|(_, figures, _)| {
                        fits(&figures.capacity(), &candidate.need).is_ok()
                    })
            })
            .map(|(id, _)| id)
            .collect();
        assert!(
            hosting.is_empty() || hosting.iter().any(|id| !guest_on.contains(*id)),
            "case {case}: a guest on every one of {hosting:?}"
        );
    }
    assert!(guests > 0);
}
