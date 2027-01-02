use crate::seat::Seat;

use super::*;

fn check_preference(favoured: Preference, disfavoured: Preference) {
    let entry = || {
        let mut w = waiting(0, &["favoured", "other"], &need(2, 2));
        w.seat = STOOD;
        w.reserve_from_unix_ms = 0;
        w.reserve_from_unix_ms = 0;
        w.candidates.get_mut("favoured").unwrap().preference = favoured;
        let other = w.candidates.get_mut("other").unwrap();
        other.preference = disfavoured;
        other.warm = true;
        w
    };
    let mut d = Dispatcher::default();
    for id in ["favoured", "other"] {
        d.attach(id, 1);
        d.set_room(id, 1, 1, room(8, 8), 0, &mut yes());
    }
    assert_eq!(
        assigned_to(&d.enqueue(entry(), 0, &mut yes())),
        [("e0", "favoured")]
    );
    assert!(d.stranded(0).is_empty());

    let mut d = Dispatcher::default();
    for id in ["favoured", "other"] {
        d.attach(id, 1);
        d.set_room(id, 1, 1, room(8, 8), 0, &mut yes());
    }
    d.enqueue(entry(), 0, &mut |_, _| false);
    assert!(d.stranded(0).is_empty());
    assert_eq!(
        assigned_to(&d.rewalk("other", 1, &mut yes())),
        [("e0", "favoured")]
    );
    assert!(d.stranded(1).is_empty());

    let mut d = Dispatcher::default();
    d.attach("favoured", 1);
    d.attach("other", 1);
    assert!(d.enqueue(entry(), 0, &mut yes()).assigned.is_empty());
    assert!(d
        .set_room("other", 1, 1, room(8, 8), 0, &mut yes())
        .assigned
        .is_empty());
    assert!(d.stranded(0).is_empty());
    assert_eq!(
        d.first_room_wait("e0", "other", 0)
            .map(|(remaining, _, _)| remaining),
        Some(FIRST_ROOM_PREFERENCE_MS)
    );
    assert_eq!(
        assigned_to(&d.set_room("favoured", 1, 1, room(8, 8), 1, &mut yes())),
        [("e0", "favoured")]
    );
    assert!(d.stranded(1).is_empty());

    for eligible in [false, true] {
        let mut d = Dispatcher::default();
        d.attach("other", 1);
        d.set_room("other", 1, 1, room(8, 8), 0, &mut yes());
        let mut w = entry();
        if !eligible {
            w.candidates.remove("favoured");
        }
        assert_eq!(assigned_to(&d.enqueue(w, 0, &mut yes())), [("e0", "other")]);
        assert!(d.stranded(0).is_empty());
    }

    let mut d = Dispatcher::default();
    d.attach("favoured", 1);
    d.attach("other", 1);
    d.set_room("other", 1, 1, room(8, 8), 0, &mut yes());
    assert!(d.enqueue(entry(), 0, &mut yes()).assigned.is_empty());
    assert_eq!(
        assigned_to(&d.deadline_reached(FIRST_ROOM_PREFERENCE_MS, &mut yes())),
        [("e0", "other")]
    );
    assert!(d.stranded(FIRST_ROOM_PREFERENCE_MS).is_empty());

    let mut d = Dispatcher::default();
    d.attach("favoured", 1);
    d.attach("other", 1);
    d.set_room("other", 1, 1, room(8, 8), 0, &mut yes());
    assert!(d.enqueue(entry(), 0, &mut yes()).assigned.is_empty());
    assert_eq!(
        assigned_to(&d.detach("favoured", 1, 1, &mut yes())),
        [("e0", "other")]
    );
    assert!(d.stranded(1).is_empty());

    let mut d = Dispatcher::default();
    d.attach("favoured", 1);
    d.attach("other", 1);
    d.enqueue(entry(), 0, &mut yes());
    d.set_room("other", 1, 1, room(8, 8), 0, &mut yes());
    assert_eq!(
        assigned_to(&d.set_room("favoured", 1, 1, room(1, 1), 1, &mut yes())),
        [("e0", "other")]
    );
    assert!(d.stranded(1).is_empty());

    let mut d = Dispatcher::default();
    d.attach("favoured", 1);
    d.attach("other", 1);
    d.set_room("favoured", 1, 1, busy(8, 8), 0, &mut yes());
    let mut unentitled = entry();
    unentitled.seat = Seat::Ordinary;
    unentitled.reserve_from_unix_ms = 5 * HOUR;
    assert!(d.enqueue(unentitled, 0, &mut yes()).assigned.is_empty());
    assert_eq!(
        assigned_to(&d.set_room("other", 1, 1, room(8, 8), 1, &mut yes())),
        [("e0", "other")]
    );
    assert!(d.stranded(1).is_empty());
}

#[test]
fn restart_exposure_outranks_even_a_warm_colocated_machine() {
    check_preference(
        Preference::default(),
        Preference {
            restart_demoted: true,
            role_affinity: false,
            scratch_holder: false,
        },
    );
    check_preference(
        Preference::default(),
        Preference {
            restart_demoted: true,
            role_affinity: true,
            scratch_holder: false,
        },
    );
}

#[test]
fn scratch_holder_is_preferred_but_a_full_holder_does_not_pin() {
    check_preference(
        Preference {
            scratch_holder: true,
            ..Preference::default()
        },
        Preference::default(),
    );
}

#[test]
fn publication_legs_prefer_the_publisher_without_pinning() {
    check_preference(
        Preference {
            restart_demoted: false,
            role_affinity: true,
            scratch_holder: false,
        },
        Preference::default(),
    );
}
