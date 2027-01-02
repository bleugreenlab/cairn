use cairn_common::executor_protocol::AnnouncedRoom;

use super::*;

#[test]
fn an_entry_is_offered_into_its_own_hold() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("m", 1);
    let held = need(8, 40);
    dispatcher.enqueue(waiting(0, &["m"], &need(1, 30)), 0, &mut yes());
    dispatcher.enqueue(waiting(1, &["m"], &held), 0, &mut yes());
    let effects = dispatcher.set_room("m", 1, 1, holding(room(32, 64), 1, &held), 0, &mut yes());
    let assigned: Vec<_> = effects
        .assigned
        .iter()
        .map(|a| a.entry_id.as_str())
        .collect();
    assert_eq!(assigned, vec!["e1"], "24 GiB is left beside the hold");
    assert!(dispatcher.stranded(0).is_empty());
    let (_, announced, left) = dispatcher.room("m").unwrap();
    assert!(left.holds.is_empty(), "its claim consumes the hold");
    assert_eq!(left.memory, announced.memory);
}

#[test]
fn a_senior_entry_passes_a_junior_hold() {
    let now = 6 * HOUR;
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("m", 1);
    let mut busy = room(32, 64);
    busy.cores.committed = 32;
    dispatcher.set_room("m", 1, 1, busy, now, &mut yes());
    let each = need(8, 40);
    for id in [0, 5] {
        let effects = dispatcher.enqueue(waiting(id, &["m"], &each), now, &mut yes());
        assert!(
            effects.assigned[0].reserve && effects.assigned[0].authorized_from_unix_ms.is_some()
        );
        dispatcher.decline(&format!("e{id}"), "m", 1, now, &mut yes());
    }
    let both = also_holding(holding(room(32, 64), 5, &each), 0, &each);
    let effects = dispatcher.set_room("m", 1, 2, both, now, &mut yes());
    assert_eq!(effects.assigned.len(), 1);
    let offer = &effects.assigned[0];
    assert_eq!(offer.entry_id, "e0", "e0 has waited longer than e5");
    assert!(!offer.reserve && offer.authorized_from_unix_ms.is_some());
    assert!(dispatcher.stranded(now).is_empty());

    let mut early = Dispatcher::default();
    early.attach("m", 1);
    early.enqueue(waiting(5, &["m"], &each), 0, &mut yes());
    early.decline("e5", "m", 1, 0, &mut yes());
    early.enqueue(waiting(0, &["m"], &each), 0, &mut yes());
    let effects = early.set_room("m", 1, 1, holding(room(32, 64), 5, &each), 0, &mut yes());
    assert_eq!(effects, Effects::default());
    assert!(early.stranded(0).is_empty());
}

#[test]
fn an_entitled_entry_asks_for_headroom_when_a_brake_lifts() {
    use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("m", 1);
    let mut busy = room(32, 128);
    busy.cores.committed = 32;
    let mut braked = busy.clone();
    braked.closures.push(RoomClosure {
        scope: RoomScope::NonInteractive,
        reason: DeclineReason::Pressure,
        detail: None,
        disk: None,
        conditions: Vec::new(),
    });
    dispatcher.set_room("m", 1, 1, braked, 0, &mut yes());
    dispatcher.enqueue(waiting(0, &["m"], &need(8, 8)), 0, &mut yes());
    let effects = dispatcher.deadline_reached(5 * HOUR, &mut yes());
    assert_eq!(
        effects,
        Effects::default(),
        "the brake leaves no room to hold"
    );

    let effects = dispatcher.set_room("m", 1, 2, busy, 5 * HOUR, &mut yes());
    assert_eq!(offered(&effects), vec!["e0"]);
    assert!(effects.assigned[0].reserve, "{effects:?}");
    assert_eq!(dispatcher.reserved_on("e0"), Some("m"));
}

#[test]
fn headroom_goes_to_a_machine_holding_none_not_the_first_name() {
    let mut dispatcher = Dispatcher::default();
    for machine in ["bbs", "fedora"] {
        dispatcher.attach(machine, 1);
        let mut busy = room(32, 128);
        busy.cores.committed = 32;
        dispatcher.set_room(machine, 1, 1, busy, 0, &mut yes());
    }
    let mut first = waiting(0, &["bbs", "fedora"], &need(8, 16));
    first.seat = STOOD;
    first.reserve_from_unix_ms = 0;
    let mut second = waiting(1, &["bbs", "fedora"], &need(8, 16));
    second.seat = STOOD;
    second.reserve_from_unix_ms = 0;
    let a = dispatcher.enqueue(first, 0, &mut yes());
    assert_eq!(a.assigned[0].executor_id, "bbs");
    assert!(a.assigned[0].reserve);
    dispatcher.decline("e0", "bbs", 1, 0, &mut yes());
    let b = dispatcher.enqueue(second, 0, &mut yes());
    assert_eq!(b.assigned[0].executor_id, "fedora", "one hold per machine");
}

#[test]
fn a_horizon_expires_its_entry_and_an_entitlement_reserves() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("m", 1);
    let mut busy = room(32, 128);
    busy.cores.committed = 32;
    dispatcher.set_room("m", 1, 1, busy, 0, &mut yes());
    dispatcher.enqueue(waiting(0, &["m"], &need(8, 8)), 0, &mut yes());
    assert_eq!(dispatcher.next_deadline(), Some(FIRST_ROOM_PREFERENCE_MS));
    assert!(dispatcher
        .deadline_reached(FIRST_ROOM_PREFERENCE_MS, &mut yes())
        .assigned
        .is_empty());
    assert_eq!(dispatcher.next_deadline(), Some(5 * HOUR));
    let effects = dispatcher.deadline_reached(5 * HOUR, &mut yes());
    assert!(effects.assigned[0].reserve);
    dispatcher.decline("e0", "m", 1, 5 * HOUR, &mut yes());
    let effects = dispatcher.deadline_reached(10 * HOUR, &mut yes());
    assert_eq!(effects.expired, vec!["e0".to_string()]);
    assert_eq!(effects.released.len(), 1);
    assert!(!dispatcher.entries.contains_key("e0"));
}

#[test]
fn a_hold_the_room_after_its_refusal_lacks_is_asked_for_elsewhere() {
    let now = 6 * HOUR;
    let each = need(8, 8);
    let mut d = Dispatcher::default();
    for machine in ["m", "n"] {
        d.attach(machine, 1);
        d.set_room(machine, 1, 1, busy(32, 64), now, &mut yes());
    }
    let joined = d.enqueue(waiting(0, &["m", "n"], &each), now, &mut yes());
    assert_eq!(assigned_to(&joined), vec![("e0", "m")]);
    assert!(joined.assigned[0].reserve);
    d.decline("e0", "m", 1, now, &mut yes());
    assert_eq!(d.reserved_on("e0"), Some("m"));
    let lacking = d.set_room("m", 1, 2, busy(32, 60), now, &mut yes());
    assert_eq!(assigned_to(&lacking), vec![("e0", "n")]);
    assert!(lacking.assigned[0].reserve);
    assert_eq!(d.reserved_on("e0"), Some("n"));
    assert!(d.stranded(now).is_empty());

    let mut alone = Dispatcher::default();
    alone.attach("m", 1);
    alone.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
    alone.enqueue(waiting(0, &["m"], &each), now, &mut yes());
    alone.decline("e0", "m", 1, now, &mut yes());
    let lacking = alone.set_room("m", 1, 2, busy(32, 60), now, &mut yes());
    assert_eq!(
        lacking,
        Effects::default(),
        "not asked again under the figures that lack the hold"
    );
    assert_eq!(alone.reserved_on("e0"), None);
    assert_eq!(alone.hold_lost("e0", "m"), Some(2));
    assert!(alone.stranded(now).is_empty());
    let repeated = alone.set_room("m", 1, 3, busy(32, 60), now, &mut yes());
    assert_eq!(repeated, Effects::default());
    let moved = alone.set_room("m", 1, 4, busy(32, 56), now, &mut yes());
    assert_eq!(assigned_to(&moved), vec![("e0", "m")]);
    assert!(moved.assigned[0].reserve);
}

#[test]
fn a_confirmed_hold_that_disappears_is_lost() {
    let now = 6 * HOUR;
    let each = need(8, 8);
    let mut d = Dispatcher::default();
    d.attach("m", 1);
    d.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
    d.enqueue(waiting(0, &["m", "n"], &each), now, &mut yes());
    d.decline("e0", "m", 1, now, &mut yes());
    let held = d.set_room("m", 1, 2, holding(busy(32, 64), 0, &each), now, &mut yes());
    assert_eq!(held, Effects::default());
    assert_eq!(d.reserved_on("e0"), Some("m"));
    d.attach("n", 1);
    let other = d.set_room("n", 1, 1, busy(32, 64), now, &mut yes());
    assert_eq!(other, Effects::default(), "the hold on m stands");
    assert!(d.stranded(now).is_empty());

    let dropped = d.set_room("m", 1, 3, holding(busy(32, 64), 0, &each), now, &mut yes());
    assert_eq!(dropped, Effects::default(), "a repeated frame keeps it");
    let dropped = d.set_room("m", 1, 4, busy(32, 64), now, &mut yes());
    assert_eq!(assigned_to(&dropped), vec![("e0", "n")]);
    assert!(dropped.assigned[0].reserve);
    assert!(dropped.released.is_empty(), "m already lacks the hold");
    assert!(d.stranded(now).is_empty());
}

#[test]
fn a_hold_lost_under_a_brake_is_not_asked_again_until_it_lifts() {
    use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
    let braked = |mut room: AnnouncedRoom| {
        room.closures.push(RoomClosure {
            scope: RoomScope::NonInteractive,
            reason: DeclineReason::Pressure,
            detail: None,
            disk: None,
            conditions: Vec::new(),
        });
        room
    };
    let now = 6 * HOUR;
    let each = need(8, 8);
    let mut d = Dispatcher::default();
    d.attach("m", 1);
    d.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
    d.enqueue(waiting(0, &["m"], &each), now, &mut yes());
    d.decline("e0", "m", 1, now, &mut yes());
    d.set_room("m", 1, 2, holding(busy(32, 64), 0, &each), now, &mut yes());
    assert_eq!(d.reserved_on("e0"), Some("m"));
    for (seq, memory) in [(3, 64), (4, 64), (5, 60), (6, 56)] {
        let effects = d.set_room("m", 1, seq, braked(busy(32, memory)), now, &mut yes());
        assert_eq!(effects, Effects::default(), "room #{seq}");
        assert_eq!(d.reserved_on("e0"), None, "room #{seq}");
        assert!(d.stranded(now).is_empty(), "room #{seq}");
    }
    let lifted = d.set_room("m", 1, 7, busy(32, 56), now, &mut yes());
    assert_eq!(assigned_to(&lifted), vec![("e0", "m")]);
    assert!(lifted.assigned[0].reserve);
}

#[test]
fn a_restored_hold_admits_the_aged_entry_ahead_of_a_junior() {
    let now = 6 * HOUR;
    let aged = need(8, 40);
    let mut d = Dispatcher::default();
    d.attach("m", 1);
    d.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
    d.enqueue(waiting(0, &["m"], &aged), now, &mut yes());
    d.decline("e0", "m", 1, now, &mut yes());
    d.set_room("m", 1, 2, holding(busy(32, 64), 0, &aged), now, &mut yes());
    assert_eq!(d.reserved_on("e0"), Some("m"));

    let dropped = d.set_room("m", 1, 3, busy(32, 64), now, &mut yes());
    assert_eq!(dropped, Effects::default());
    assert_eq!(d.reserved_on("e0"), None);
    let asked = d.set_room("m", 1, 4, busy(32, 60), now, &mut yes());
    assert_eq!(assigned_to(&asked), vec![("e0", "m")]);
    assert!(asked.assigned[0].reserve);
    d.decline("e0", "m", 4, now, &mut yes());
    d.set_room("m", 1, 5, holding(busy(32, 60), 0, &aged), now, &mut yes());
    assert_eq!(d.reserved_on("e0"), Some("m"));

    let mut junior = waiting(5, &["m"], &need(8, 30));
    junior.reserve_from_unix_ms = 9 * HOUR;
    assert_eq!(d.enqueue(junior, now, &mut yes()), Effects::default());
    let freed = d.set_room("m", 1, 6, holding(room(32, 64), 0, &aged), now, &mut yes());
    assert_eq!(assigned_to(&freed), vec![("e0", "m")]);
    assert!(!freed.assigned[0].reserve && freed.assigned[0].authorized_from_unix_ms.is_some());
    assert!(d.stranded(now).is_empty());
}

#[test]
fn a_room_carrying_an_unrecorded_hold_adopts_it() {
    let now = 6 * HOUR;
    let each = need(8, 8);
    let mut d = Dispatcher::default();
    d.attach("m", 1);
    d.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
    d.enqueue(waiting(0, &["m"], &each), now, &mut yes());
    d.decline("e0", "m", 1, now, &mut yes());
    d.set_room("m", 1, 2, busy(32, 60), now, &mut yes());
    assert_eq!(d.reserved_on("e0"), None);

    let carried = d.set_room("m", 1, 3, holding(busy(32, 60), 0, &each), now, &mut yes());
    assert_eq!(carried, Effects::default(), "no second ask");
    assert_eq!(d.reserved_on("e0"), Some("m"));
    assert_eq!(d.hold_lost("e0", "m"), None);
    assert!(d.stranded(now).is_empty());
}

#[test]
fn an_entitled_entry_kept_off_a_hold_by_the_opening_grace_asks_when_it_ends() {
    let mut d = Dispatcher::default();
    d.attach("better", 1);
    d.attach("demoted", 1);
    d.set_room("demoted", 1, 1, busy(32, 64), 0, &mut yes());
    let mut entry = waiting(0, &["better", "demoted"], &need(8, 8));
    entry.seat = STOOD;
    entry.reserve_from_unix_ms = 0;
    entry
        .candidates
        .get_mut("demoted")
        .unwrap()
        .preference
        .restart_demoted = true;
    let joined = d.enqueue(entry, 0, &mut yes());
    assert_eq!(
        joined,
        Effects::default(),
        "the silent better machine keeps it off"
    );
    let ended = d.deadline_reached(FIRST_ROOM_PREFERENCE_MS, &mut yes());
    assert_eq!(assigned_to(&ended), vec![("e0", "demoted")]);
    assert!(ended.assigned[0].reserve);
    assert!(d.stranded(FIRST_ROOM_PREFERENCE_MS).is_empty());
}

#[test]
fn an_unheard_reserve_offer_or_a_new_process_holds_no_room() {
    let now = 6 * HOUR;
    let each = need(8, 8);
    let mut d = Dispatcher::default();
    d.attach("m", 1);
    d.set_room("m", 1, 1, busy(32, 64), now, &mut yes());
    let joined = d.enqueue(waiting(0, &["m"], &each), now, &mut yes());
    assert!(joined.assigned[0].reserve);
    let again = d.requeue("e0", now, &mut yes());
    assert_eq!(assigned_to(&again), vec![("e0", "m")]);
    assert!(again.assigned[0].reserve);

    d.decline("e0", "m", 1, now, &mut yes());
    d.set_room("m", 1, 2, holding(busy(32, 64), 0, &each), now, &mut yes());
    assert_eq!(d.reserved_on("e0"), Some("m"));
    assert_eq!(d.attach_link("m", 2, now, &mut yes()), Effects::default());
    assert_eq!(d.reserved_on("e0"), None);
    let announced = d.set_room("m", 2, 1, busy(32, 64), now, &mut yes());
    assert_eq!(assigned_to(&announced), vec![("e0", "m")]);
    assert!(announced.assigned[0].reserve);
    assert_eq!(announced.assigned[0].generation, 2);
}
