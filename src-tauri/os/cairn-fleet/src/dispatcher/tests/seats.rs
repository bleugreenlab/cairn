use crate::seat::Seat;

use super::*;

const MINUTE: u64 = 60_000;

#[test]
fn a_fresh_cadence_lane_yields_room_to_a_waiting_review_check() {
    let now = HOUR;
    let each = need(16, 40);
    let fresh = || {
        let mut cadence = waiting(0, &["a"], &each);
        cadence.seat = Seat::cadence(now + 5 * MINUTE);
        cadence.reserve_from_unix_ms = now + 5 * MINUTE;
        cadence
    };

    let mut d = Dispatcher::default();
    d.attach("a", 1);
    d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
    assert_eq!(d.enqueue(fresh(), now, &mut yes()), Effects::default());
    assert_eq!(
        d.enqueue(waiting(1, &["a"], &each), now, &mut yes()),
        Effects::default()
    );
    let freed = d.set_room("a", 1, 2, room(32, 64), now, &mut yes());
    assert_eq!(offered(&freed), ["e1"], "the review goes first");
    assert!(d.stranded(now).is_empty());

    let mut d = Dispatcher::default();
    d.attach("a", 1);
    d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
    assert_eq!(d.enqueue(fresh(), now, &mut yes()), Effects::default());
    let mut review = waiting(1, &["a"], &each);
    review.reserve_from_unix_ms = now;
    let joined = d.enqueue(review, now, &mut yes());
    assert_eq!(assigned_to(&joined), [("e1", "a")]);
    assert!(joined.assigned[0].reserve);
    d.decline("e1", "a", 1, now, &mut yes());
    assert_eq!(d.reserved_on("e1"), Some("a"));
    assert_eq!(d.reserved_on("e0"), None);
    assert!(!d.entitled_waiting().contains_key("e0"));
    d.deadline_reached(now + FIRST_ROOM_PREFERENCE_MS, &mut yes());
    assert_eq!(d.next_deadline(), Some(now + 5 * MINUTE));
    assert!(d.stranded(now + FIRST_ROOM_PREFERENCE_MS).is_empty());
}

#[test]
fn a_cadence_lane_past_its_ceiling_stands_ahead_of_new_review_checks() {
    let now = HOUR;
    let ceiling = now + 5 * MINUTE;
    let each = need(16, 40);
    let mut d = Dispatcher::default();
    d.attach("a", 1);
    d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
    let mut older = waiting(2, &["a"], &each);
    older.queued_at_unix_ms = 0;
    d.enqueue(older, now, &mut yes());
    let mut cadence = waiting(0, &["a"], &each);
    cadence.seat = Seat::cadence(ceiling);
    cadence.reserve_from_unix_ms = ceiling;
    assert_eq!(d.enqueue(cadence, now, &mut yes()), Effects::default());
    d.enqueue(waiting(1, &["a"], &each), now, &mut yes());

    let promoted = d.deadline_reached(ceiling, &mut yes());
    assert_eq!(assigned_to(&promoted), [("e0", "a")]);
    assert!(promoted.assigned[0].reserve);
    d.decline("e0", "a", 1, ceiling, &mut yes());
    let freed = d.set_room(
        "a",
        1,
        2,
        holding(room(32, 64), 0, &each),
        ceiling,
        &mut yes(),
    );
    assert_eq!(offered(&freed), ["e0"]);
    assert!(d.stranded(ceiling).is_empty());

    let mut d = Dispatcher::default();
    d.attach("a", 1);
    d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
    let mut older = waiting(2, &["a"], &each);
    older.queued_at_unix_ms = 0;
    d.enqueue(older, now, &mut yes());
    let mut stood = waiting(0, &["a"], &each);
    stood.seat = Seat::cadence(now);
    stood.reserve_from_unix_ms = now;
    let joined = d.enqueue(stood, now, &mut yes());
    assert_eq!(assigned_to(&joined), [("e0", "a")], "it holds room at once");
    assert!(joined.assigned[0].reserve);
    d.decline("e0", "a", 1, now, &mut yes());
    let freed = d.set_room("a", 1, 2, holding(room(32, 64), 0, &each), now, &mut yes());
    assert_eq!(offered(&freed), ["e0"]);
    assert!(d.stranded(now).is_empty());
}

#[test]
fn a_manual_request_waits_behind_review_even_after_aging() {
    let now = 60_000;
    let each = need(16, 40);
    let mut manual = waiting(0, &["a"], &each);
    manual.seat = Seat::Deferred;
    manual.queued_at_unix_ms = 0;
    let mut review = waiting(1, &["a"], &each);
    review.queued_at_unix_ms = 20_000;
    let (manual_rank, review_rank) = (manual.rank(now), review.rank(now));
    assert_eq!(manual_rank.1 .0, review_rank.1 .0, "aged to one priority");
    assert!(manual_rank.1 > review_rank.1, "the executor's order");
    assert!(manual_rank < review_rank, "the seat's");

    for lifted in [false, true] {
        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
        d.enqueue(manual.clone(), now, &mut yes());
        d.enqueue(review.clone(), now, &mut yes());
        if lifted {
            d.set_seat("e0", Seat::Ordinary, now, &mut yes());
        }
        let freed = d.set_room("a", 1, 2, room(32, 64), now, &mut yes());
        assert_eq!(offered(&freed), [if lifted { "e0" } else { "e1" }]);
        assert!(d.stranded(now).is_empty());
    }
}

#[test]
fn a_manual_request_admits_at_once_when_nothing_higher_waits() {
    let now = HOUR;
    let mut d = Dispatcher::default();
    d.attach("a", 1);
    d.set_room("a", 1, 1, room(32, 64), now, &mut yes());
    let mut manual = waiting(0, &["a"], &need(16, 40));
    manual.seat = Seat::Deferred;
    assert_eq!(
        assigned_to(&d.enqueue(manual, now, &mut yes())),
        [("e0", "a")]
    );

    let mut d = Dispatcher::default();
    d.attach("a", 1);
    d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
    d.enqueue(waiting(1, &["a"], &need(16, 40)), now, &mut yes());
    let mut small = waiting(0, &["a"], &need(4, 8));
    small.seat = Seat::Deferred;
    d.enqueue(small, now, &mut yes());
    let mut partly = room(32, 64);
    partly.cores.committed = 24;
    let freed = d.set_room("a", 1, 2, partly, now, &mut yes());
    assert_eq!(offered(&freed), ["e0"]);
    assert!(d.stranded(now).is_empty());
}

#[test]
fn a_manual_hold_gives_way_to_a_review_check() {
    let now = 6 * HOUR;
    let each = need(16, 40);
    let manual = || {
        let mut manual = waiting(0, &["a", "b"], &each);
        manual.seat = Seat::Deferred;
        manual
    };
    let mut d = Dispatcher::default();
    d.attach("a", 1);
    d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
    let mut alone = manual();
    alone.candidates.remove("b");
    let joined = d.enqueue(alone, now, &mut yes());
    assert_eq!(assigned_to(&joined), [("e0", "a")]);
    assert!(joined.assigned[0].reserve);
    d.decline("e0", "a", 1, now, &mut yes());
    assert_eq!(d.reserved_on("e0"), Some("a"));
    let review = d.enqueue(waiting(1, &["a"], &each), now, &mut yes());
    assert_eq!(review.released, [("e0".to_string(), "a".to_string(), 1)]);
    assert_eq!(assigned_to(&review), [("e1", "a")]);
    assert_eq!(d.reserved_on("e0"), None);
    d.decline("e1", "a", 1, now, &mut yes());
    assert!(d.stranded(now).is_empty());

    let mut d = Dispatcher::default();
    for machine in ["a", "b"] {
        d.attach(machine, 1);
        d.set_room(machine, 1, 1, busy(32, 64), now, &mut yes());
    }
    let mut review = waiting(1, &["a"], &each);
    review.reserve_from_unix_ms = now;
    d.enqueue(review, now, &mut yes());
    d.decline("e1", "a", 1, now, &mut yes());
    let joined = d.enqueue(manual(), now, &mut yes());
    assert_eq!(assigned_to(&joined), [("e0", "b")], "never on a");
    d.decline("e0", "b", 1, now, &mut yes());
    assert!(d.stranded(now).is_empty());
}

#[test]
fn a_promoted_request_can_hold_and_runs_in_executor_order_with_review() {
    let now = 6 * HOUR;
    let big = need(16, 40);
    let mut exploratory = waiting(0, &["a"], &need(4, 8));
    exploratory.seat = Seat::Deferred;
    let promoted = waiting(1, &["a"], &big);
    let mut d = Dispatcher::default();
    d.attach("a", 1);
    d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
    assert!(d.enqueue(exploratory.clone(), now, &mut yes()).assigned[0].reserve);
    d.decline("e0", "a", 1, now, &mut yes());

    let effects = d.enqueue(promoted.clone(), now, &mut yes());
    assert_eq!(effects.released, [("e0".into(), "a".into(), 1)]);
    assert_eq!(assigned_to(&effects), [("e1", "a")]);
    assert!(effects.assigned[0].reserve);
    d.decline("e1", "a", 1, now, &mut yes());
    let mut small_room = room(32, 64);
    small_room.cores.committed = 24;
    let partial = d.set_room("a", 1, 2, small_room, now, &mut yes());
    assert_eq!(offered(&partial), ["e0"]);

    for review_is_older in [false, true] {
        let now = HOUR;
        let mut d = Dispatcher::default();
        d.attach("a", 1);
        d.set_room("a", 1, 1, busy(32, 64), now, &mut yes());
        d.enqueue(exploratory.clone(), now, &mut yes());
        d.enqueue(promoted.clone(), now, &mut yes());
        let mut review = waiting(2, &["a"], &big);
        if review_is_older {
            review.queued_at_unix_ms = 0;
        }
        d.enqueue(review, now, &mut yes());
        let freed = d.set_room("a", 1, 2, room(32, 64), now, &mut yes());
        assert_eq!(
            offered(&freed).first(),
            Some(&if review_is_older { "e2" } else { "e1" })
        );
    }
}
