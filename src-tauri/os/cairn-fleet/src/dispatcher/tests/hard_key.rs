use super::*;

#[test]
fn parked_requests_take_fitting_room_instead_of_a_full_memory_preferred_machine() {
    let mut d = Dispatcher::default();
    for id in ["big", "small"] {
        d.attach(id, 1);
    }
    d.set_room("big", 1, 1, busy(32, 128), 0, &mut yes());
    d.set_room("small", 1, 1, busy(32, 64), 0, &mut yes());
    for id in 0..4 {
        let mut w = keyed(
            keyed(
                waiting(id, &["big", "small"], &need(8, 8)),
                "big",
                unmeasured(120),
            ),
            "small",
            unmeasured(12),
        );
        w.reserve_from_unix_ms = 0;
        if id == 3 {
            w.seat = STOOD;
        }
        let offered = d.enqueue(w, 0, &mut yes());
        for offer in offered.assigned {
            d.decline(
                &offer.entry_id,
                &offer.executor_id,
                offer.seq,
                0,
                &mut yes(),
            );
        }
    }
    for id in 0..4 {
        assert_eq!(d.reserved_on(&format!("e{id}")), Some("big"));
    }
    let held = (0..4).fold(busy(32, 120), |room, id| {
        also_holding(room, id, &need(8, 8))
    });
    d.set_room("big", 1, 2, held, 1, &mut yes());
    for id in 0..4 {
        assert_eq!(d.reserved_on(&format!("e{id}")), Some("big"));
    }
    let freed = d.set_room("small", 1, 2, room(32, 64), 1, &mut yes());
    assert_eq!(freed.assigned.len(), 4);
    assert_eq!(freed.assigned[0].entry_id, "e3");
    assert!(freed
        .assigned
        .iter()
        .all(|a| a.executor_id == "small" && !a.reserve));
    assert!(d.stranded(1).is_empty());
}

#[test]
fn a_clamped_machine_takes_fitting_room_while_the_better_machine_is_busy() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("big", 1);
    dispatcher.attach("small", 1);
    dispatcher.set_room("big", 1, 1, busy(32, 128), 0, &mut yes());
    let entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
    let joined = dispatcher.enqueue(entry, 0, &mut yes());
    let announced = dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
    assert_eq!(
        (assigned_to(&joined), assigned_to(&announced)),
        (vec![], vec![("e0", "small")]),
        "fitting room wins over full capacity"
    );
    assert!(dispatcher.stranded(0).is_empty());
    let freed = dispatcher.set_room("big", 1, 2, room(32, 128), 0, &mut yes());
    assert!(freed.assigned.is_empty());
}

#[test]
fn a_deferred_machine_waits_for_busy_capable_room_beyond_opening_grace() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("big", 1);
    dispatcher.attach("small", 1);
    dispatcher.set_room("big", 1, 1, busy(32, 128), 0, &mut yes());
    dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
    let entry = keyed(
        waiting(0, &["big", "small"], &need(8, 8)),
        "small",
        DEFERRED,
    );
    assert!(dispatcher.enqueue(entry, 0, &mut yes()).assigned.is_empty());
    assert!(dispatcher
        .deadline_reached(FIRST_ROOM_PREFERENCE_MS, &mut yes())
        .assigned
        .is_empty());
    assert_eq!(
        dispatcher.held_off_by("e0", "small", FIRST_ROOM_PREFERENCE_MS),
        Some("big")
    );
    assert!(dispatcher.stranded(FIRST_ROOM_PREFERENCE_MS).is_empty());
    let freed = dispatcher.set_room(
        "big",
        1,
        2,
        room(32, 128),
        FIRST_ROOM_PREFERENCE_MS + 1,
        &mut yes(),
    );
    assert_eq!(assigned_to(&freed), vec![("e0", "big")]);
}

#[test]
fn a_new_brake_releases_waiting_work_to_deferred_room_without_a_capacity_change() {
    use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};

    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("big", 1);
    dispatcher.attach("small", 1);
    let mut big = busy(32, 128);
    dispatcher.set_room("big", 1, 1, big.clone(), 0, &mut yes());
    dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
    let entry = keyed(
        waiting(0, &["big", "small"], &need(8, 8)),
        "small",
        DEFERRED,
    );
    assert!(dispatcher.enqueue(entry, 0, &mut yes()).assigned.is_empty());
    let now = FIRST_ROOM_PREFERENCE_MS + 1;
    assert_eq!(dispatcher.held_off_by("e0", "small", now), Some("big"));
    big.closures.push(RoomClosure {
        scope: RoomScope::NonInteractive,
        reason: DeclineReason::Pressure,
        detail: None,
        disk: None,
        conditions: Vec::new(),
    });
    let released = dispatcher.set_room("big", 1, 2, big, now, &mut yes());
    assert_eq!(assigned_to(&released), vec![("e0", "small")]);
    assert!(dispatcher.stranded(now).is_empty());
}

#[test]
fn deferred_room_is_a_fallback_when_the_capable_machine_is_absent() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("small", 1);
    dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
    let entry = keyed(
        waiting(0, &["big", "small"], &need(8, 8)),
        "small",
        DEFERRED,
    );
    assert_eq!(
        assigned_to(&dispatcher.enqueue(entry, 0, &mut yes())),
        vec![("e0", "small")]
    );
}

#[test]
fn warmth_does_not_cross_a_hard_key() {
    let mut dispatcher = Dispatcher::default();
    for machine in ["big", "small"] {
        dispatcher.attach(machine, 1);
        dispatcher.set_room(machine, 1, 1, room(32, 128), 0, &mut yes());
    }
    let mut entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
    entry.candidates.get_mut("small").unwrap().warm = true;
    let joined = dispatcher.enqueue(entry, 0, &mut yes());
    assert_eq!(assigned_to(&joined), vec![("e0", "big")]);
}

#[test]
fn a_held_off_entitled_entry_holds_room_on_the_better_machine() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("big", 1);
    dispatcher.attach("small", 1);
    dispatcher.set_room("big", 1, 1, busy(32, 128), 0, &mut yes());
    dispatcher.set_room("small", 1, 1, room(32, 128), 0, &mut yes());
    let mut entry = keyed(
        waiting(0, &["big", "small"], &need(24, 8)),
        "small",
        DEFERRED,
    );
    entry.seat = STOOD;
    entry.reserve_from_unix_ms = 0;
    let joined = dispatcher.enqueue(entry, 0, &mut yes());
    assert_eq!(assigned_to(&joined), vec![("e0", "big")]);
    assert!(joined.assigned[0].reserve);
    assert_eq!(dispatcher.reserved_on("e0"), Some("big"));
}

#[test]
fn a_refusing_better_machine_does_not_hold_off_fitting_room() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("big", 1);
    dispatcher.attach("small", 1);
    dispatcher.set_room("big", 1, 1, room(32, 128), 0, &mut yes());
    dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
    let entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
    let joined = dispatcher.enqueue(entry, 0, &mut yes());
    assert_eq!(assigned_to(&joined), vec![("e0", "big")]);
    let declined = dispatcher.decline("e0", "big", 1, 0, &mut yes());
    assert_eq!(assigned_to(&declined), vec![("e0", "small")]);
    assert!(!declined.assigned[0].reserve);
    assert!(dispatcher.stranded(0).is_empty());
}

#[test]
fn a_braked_better_machine_and_a_too_small_one_do_not_hold_off_fitting_room() {
    use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
    let mut braked = room(32, 128);
    braked.closures.push(RoomClosure {
        scope: RoomScope::NonInteractive,
        reason: DeclineReason::Pressure,
        detail: None,
        disk: None,
        conditions: Vec::new(),
    });
    for big in [braked, room(32, 16)] {
        for key in [CLAMPED, DEFERRED] {
            let mut dispatcher = Dispatcher::default();
            dispatcher.attach("big", 1);
            dispatcher.attach("small", 1);
            dispatcher.set_room("big", 1, 1, big.clone(), 0, &mut yes());
            dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
            let entry = keyed(waiting(0, &["big", "small"], &need(8, 40)), "small", key);
            let joined = dispatcher.enqueue(entry, 0, &mut yes());
            assert_eq!(assigned_to(&joined), vec![("e0", "small")], "{key:?}");
            assert!(dispatcher.stranded(0).is_empty());
        }
    }
}

#[test]
fn an_away_machine_never_holds_off_fitting_room() {
    for (key_big, key_small, held_off) in [
        (HardKey::default(), CLAMPED, false),
        (unmeasured(120), unmeasured(12), false),
    ] {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("big", 1);
        dispatcher.attach("small", 1);
        dispatcher.set_room("big", 1, 1, room(32, 128), 0, &mut yes());
        dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
        let mut entry = keyed(
            keyed(waiting(0, &["big", "small"], &need(8, 8)), "big", key_big),
            "small",
            key_small,
        );
        entry.candidates.get_mut("big").unwrap().away = true;
        let joined = dispatcher.enqueue(entry, 0, &mut yes());
        let expected = if held_off {
            vec![]
        } else {
            vec![("e0", "small")]
        };
        assert_eq!(assigned_to(&joined), expected, "held off: {held_off}");
        assert!(dispatcher.stranded(0).is_empty());
    }
}

#[test]
fn a_silent_better_machine_holds_off_disfavoured_work_only_for_the_opening_grace() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("big", 1);
    dispatcher.attach("small", 1);
    dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
    let clamped = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
    let compile = keyed(
        keyed(
            waiting(1, &["big", "small"], &need(8, 8)),
            "big",
            unmeasured(120),
        ),
        "small",
        unmeasured(12),
    );
    let mut joined = dispatcher.enqueue(clamped, 0, &mut yes());
    joined.absorb(dispatcher.enqueue(compile, 0, &mut yes()));
    let next = keyed(waiting(2, &["big", "small"], &need(8, 8)), "small", CLAMPED);
    joined.absorb(dispatcher.enqueue(next, 0, &mut yes()));
    assert_eq!(assigned_to(&joined), vec![("e1", "small"), ("e2", "small")]);
    assert!(dispatcher.stranded(0).is_empty());
    assert_eq!(
        dispatcher.first_room_wait("e0", "small", 1),
        Some((
            FIRST_ROOM_PREFERENCE_MS - 1,
            "memory capacity",
            FIRST_ROOM_PREFERENCE_MS
        ))
    );
    assert!(dispatcher
        .deadline_reached(FIRST_ROOM_PREFERENCE_MS - 1, &mut yes())
        .assigned
        .is_empty());
    let entitled = dispatcher.deadline_reached(FIRST_ROOM_PREFERENCE_MS, &mut yes());
    assert_eq!(assigned_to(&entitled), vec![("e0", "small")]);
}

#[test]
fn an_away_better_machine_does_not_delay_clamped_or_deferred_work() {
    for key in [CLAMPED, DEFERRED] {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("big", 1);
        dispatcher.attach("small", 1);
        dispatcher.set_room("big", 1, 1, room(32, 128), 0, &mut yes());
        dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
        let mut entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", key);
        entry.candidates.get_mut("big").unwrap().away = true;
        let joined = dispatcher.enqueue(entry, 0, &mut yes());
        assert_eq!(assigned_to(&joined), vec![("e0", "small")]);
        assert!(!joined.assigned[0].reserve);
        assert_eq!(dispatcher.held_off_by("e0", "small", 0), None);
        assert!(dispatcher.stranded(5 * HOUR).is_empty());
    }
}

#[test]
fn a_silent_better_machine_blocks_a_clamped_candidate_but_not_an_unclamped_one() {
    for reserve in [false, true] {
        let mut dispatcher = Dispatcher::default();
        dispatcher.attach("a", 1);
        let a = if reserve { busy(17, 84) } else { room(17, 84) };
        dispatcher.set_room("a", 1, 1, a, 0, &mut yes());
        let mut w = waiting(0, &["a"], &need(3, 31));
        w.seat = STOOD;
        w.reserve_from_unix_ms = 0;
        w.candidates.get_mut("a").unwrap().key = HardKey {
            unmeasured_capacity: Some(Some(48 * GIB)),
            clamped: true,
            ..HardKey::default()
        };
        dispatcher.enqueue(w.clone(), 0, &mut refuses("a"));
        assert!(dispatcher.turned_away_stands("e0", "a"));

        dispatcher.attach("d", 1);
        dispatcher.attach("b", 1);
        let b = if reserve { busy(21, 33) } else { room(21, 33) };
        dispatcher.set_room("b", 1, 1, b, 0, &mut yes());
        let mut candidates = w.candidates;
        let mut silent = candidates["a"].clone();
        silent.key.clamped = false;
        candidates.insert("d".to_string(), silent);
        let mut unclamped = candidates["d"].clone();
        unclamped.key.unmeasured_capacity = Some(Some(32 * GIB));
        candidates.insert("b".to_string(), unclamped);
        let effects = dispatcher.set_candidates("e0", candidates, 0, &mut refuses("a"));
        assert_eq!(assigned_to(&effects), vec![("e0", "b")]);
        assert_eq!(effects.assigned[0].reserve, reserve);
        assert!(dispatcher.stranded(0).is_empty());
    }
}
