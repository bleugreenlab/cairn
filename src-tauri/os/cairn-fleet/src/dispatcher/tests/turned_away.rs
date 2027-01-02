use super::*;

#[test]
fn a_better_machine_admit_turns_away_does_not_delay_fitting_work() {
    for (key_big, key_small, may_spill) in [
        (unmeasured(120), unmeasured(12), true),
        (HardKey::default(), CLAMPED, true),
        (HardKey::default(), DEFERRED, true),
        (HardKey::default(), CLAMPED, false),
    ] {
        let case = format!("{key_small:?}, may spill: {may_spill}");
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
        entry.may_spill = may_spill;
        let joined = dispatcher.enqueue(entry, 0, &mut refuses("big"));
        assert_eq!(assigned_to(&joined), vec![("e0", "small")], "{case}");
        assert!(dispatcher.stranded(0).is_empty(), "{case}");
    }
}

#[test]
fn a_newly_announced_better_machine_admit_turns_away_goes_to_the_next_at_once() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("big", 1);
    dispatcher.attach("small", 1);
    dispatcher.set_room("small", 1, 1, room(32, 64), 0, &mut yes());
    let entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
    assert_eq!(dispatcher.enqueue(entry, 0, &mut yes()), Effects::default());
    let freed = dispatcher.set_room("big", 1, 2, room(32, 128), 0, &mut refuses("big"));
    assert_eq!(assigned_to(&freed), vec![("e0", "small")]);
    assert!(dispatcher.stranded(0).is_empty());
}

#[test]
fn a_hold_behind_a_better_machine_admit_still_turns_away_is_kept() {
    let now = 6 * HOUR;
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("big", 1);
    dispatcher.attach("small", 1);
    dispatcher.set_room("big", 1, 1, busy(32, 128), now, &mut yes());
    dispatcher.set_room("small", 1, 1, busy(32, 64), now, &mut yes());
    let entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
    let joined = dispatcher.enqueue(entry, now, &mut refuses("big"));
    assert_eq!(assigned_to(&joined), vec![("e0", "small")]);
    assert!(joined.assigned[0].reserve);
    let declined = dispatcher.decline("e0", "small", 1, now, &mut refuses("big"));
    assert_eq!(declined, Effects::default());
    assert_eq!(dispatcher.reserved_on("e0"), Some("small"));

    let beat = dispatcher.rewalk("big", now, &mut refuses("big"));
    assert_eq!(beat, Effects::default(), "the beat leaves the hold");
    assert_eq!(dispatcher.reserved_on("e0"), Some("small"));
    let figures = dispatcher.set_room("big", 1, 2, busy(32, 120), now, &mut refuses("big"));
    assert_eq!(figures, Effects::default(), "new figures leave the hold");
    assert_eq!(dispatcher.reserved_on("e0"), Some("small"));
    assert!(dispatcher.stranded(now).is_empty());

    let admitted = dispatcher.rewalk("big", now, &mut yes());
    assert_eq!(
        admitted.released,
        vec![("e0".to_string(), "small".to_string(), 1)]
    );
    assert_eq!(assigned_to(&admitted), vec![("e0", "big")]);
    assert!(admitted.assigned[0].reserve);
    assert!(dispatcher.stranded(now).is_empty());
}

#[test]
fn a_hold_is_kept_from_a_newly_able_better_machine_admit_turns_away() {
    let now = 6 * HOUR;
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("big", 1);
    dispatcher.attach("small", 1);
    dispatcher.set_room("big", 1, 1, busy(32, 4), now, &mut yes());
    dispatcher.set_room("small", 1, 1, busy(32, 64), now, &mut yes());
    let entry = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
    let joined = dispatcher.enqueue(entry, now, &mut yes());
    assert_eq!(assigned_to(&joined), vec![("e0", "small")]);
    assert!(joined.assigned[0].reserve);
    dispatcher.decline("e0", "small", 1, now, &mut yes());
    assert_eq!(dispatcher.reserved_on("e0"), Some("small"));

    let grown = dispatcher.set_room("big", 1, 2, busy(32, 128), now, &mut refuses("big"));
    assert_eq!(grown, Effects::default(), "the hold stays on small");
    assert_eq!(dispatcher.reserved_on("e0"), Some("small"));
    assert!(dispatcher.turned_away_stands("e0", "big"));
    assert!(dispatcher.stranded(now).is_empty());
}

#[test]
fn an_entry_a_turned_away_machine_kept_off_a_fitting_room_is_placed_there() {
    let now = 6 * HOUR;
    let mut dispatcher = Dispatcher::default();
    for machine in ["big", "small", "mid"] {
        dispatcher.attach(machine, 1);
    }
    dispatcher.set_room("big", 1, 1, busy(32, 128), now, &mut yes());
    dispatcher.set_room("small", 1, 1, busy(32, 64), now, &mut yes());
    dispatcher.set_room("mid", 1, 1, room(32, 64), now, &mut yes());
    let all = keyed(
        keyed(
            waiting(0, &["big", "small", "mid"], &need(8, 8)),
            "small",
            CLAMPED,
        ),
        "mid",
        CLAMPED,
    );
    let mut first = all.clone();
    first.candidates.retain(|machine, _| machine == "small");
    let joined = dispatcher.enqueue(first, now, &mut yes());
    assert_eq!(assigned_to(&joined), vec![("e0", "small")]);
    dispatcher.decline("e0", "small", 1, now, &mut yes());
    assert_eq!(dispatcher.reserved_on("e0"), Some("small"));

    let moved = dispatcher.set_candidates("e0", all.candidates, now, &mut refuses("big"));
    assert_eq!(assigned_to(&moved), vec![("e0", "mid")]);
    assert!(!moved.assigned[0].reserve);
    assert_eq!(
        moved.released,
        vec![("e0".to_string(), "small".to_string(), 1)]
    );
    assert!(dispatcher.stranded(now).is_empty());
}

#[test]
fn a_machine_an_entry_may_no_longer_run_on_forgets_turning_it_away() {
    let now = 6 * HOUR;
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("big", 1);
    dispatcher.attach("small", 1);
    dispatcher.set_room("big", 1, 1, busy(32, 128), now, &mut yes());
    dispatcher.set_room("small", 1, 1, busy(32, 64), now, &mut yes());
    let both = keyed(waiting(0, &["big", "small"], &need(8, 8)), "small", CLAMPED);
    let mut small_only = both.candidates.clone();
    small_only.remove("big");
    let joined = dispatcher.enqueue(both.clone(), now, &mut refuses("big"));
    assert_eq!(assigned_to(&joined), vec![("e0", "small")]);
    dispatcher.decline("e0", "small", 1, now, &mut refuses("big"));
    assert!(dispatcher.turned_away_stands("e0", "big"));

    dispatcher.set_candidates("e0", small_only, now, &mut yes());
    let back = dispatcher.set_candidates("e0", both.candidates, now, &mut yes());
    assert_eq!(assigned_to(&back), vec![("e0", "big")]);
    assert!(back.assigned[0].reserve);
    assert_eq!(
        back.released,
        vec![("e0".to_string(), "small".to_string(), 1)]
    );
    assert!(dispatcher.stranded(now).is_empty());
}

#[test]
fn a_decline_after_the_offer_already_ended_changes_nothing() {
    let mut dispatcher = Dispatcher::default();
    dispatcher.attach("m", 1);
    dispatcher.attach("n", 1);
    dispatcher.set_room("m", 1, 1, room(32, 64), 0, &mut yes());
    dispatcher.set_room("n", 1, 1, room(16, 64), 0, &mut yes());
    let joined = dispatcher.enqueue(waiting(0, &["m", "n"], &need(8, 8)), 0, &mut yes());
    assert_eq!(assigned_to(&joined), vec![("e0", "m")]);
    let declined = dispatcher.decline("e0", "m", 1, 0, &mut yes());
    assert_eq!(assigned_to(&declined), vec![("e0", "n")]);
    let (_, _, left) = dispatcher.room("n").unwrap();
    let left = left.clone();

    let timed_out = dispatcher.decline("e0", "m", 1, 0, &mut yes());
    assert_eq!(timed_out, Effects::default(), "offered to n once");
    assert_eq!(dispatcher.offered_on("n"), vec!["e0".to_string()]);
    assert_eq!(
        dispatcher.room("n").unwrap().2,
        &left,
        "n's share stays taken"
    );
    assert!(dispatcher.refusal_stands("e0", "m"));
    assert!(dispatcher.stranded(0).is_empty());

    let mut alone = Dispatcher::default();
    alone.attach("m", 1);
    alone.set_room("m", 1, 1, room(32, 64), 0, &mut yes());
    alone.enqueue(waiting(0, &["m"], &need(8, 8)), 0, &mut yes());
    assert_eq!(
        alone.decline("e0", "m", 1, 0, &mut yes()),
        Effects::default()
    );
    assert_eq!(
        alone.decline("e0", "m", 1, 0, &mut yes()),
        Effects::default()
    );
    assert!(alone.refusal_stands("e0", "m"));
    assert!(alone.stranded(0).is_empty());
}
