use cairn_common::executor_protocol::{AnnouncedRoom, CellCommandClass};

use super::*;

fn released_to(effects: &Effects) -> Vec<(&str, &str)> {
    effects
        .unpinned
        .iter()
        .map(|u| (u.entry_id.as_str(), u.executor_id.as_str()))
        .collect()
}

fn homes(a: AnnouncedRoom, b: AnnouncedRoom) -> Dispatcher {
    let mut d = Dispatcher::default();
    for (id, room) in [("a", a), ("b", b)] {
        d.attach(id, 1);
        d.set_room(id, 1, 1, room, 0, &mut yes());
    }
    d
}

#[test]
fn a_warm_home_that_cannot_take_the_entry_releases_it_to_one_that_can() {
    let mut d = homes(room(8, 4), room(8, 64));
    let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 40), "a"), 0, &mut yes());
    assert!(effects.assigned.is_empty(), "{effects:?}");
    assert_eq!(released_to(&effects), [("e0", "b")]);
    assert!(!effects.unpinned[0].home_clamped);
    assert!(effects.unpinned[0].home_need.is_some());
    assert!(d.contains("e0"));
    assert!(d.stranded(0).is_empty());

    let mut d = homes(room(8, 64), room(32, 256));
    let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 40), "a"), 0, &mut yes());
    assert_eq!(assigned_to(&effects), [("e0", "a")]);
    assert!(effects.unpinned.is_empty());

    let mut d = homes(room(8, 4), room(8, 4));
    let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 40), "a"), 0, &mut yes());
    assert!(effects.assigned.is_empty() && effects.unpinned.is_empty());
    assert!(d.contains("e0"));
    assert!(d.stranded(0).is_empty());
}

#[test]
fn a_warm_home_too_small_for_the_measured_demand_releases_to_one_that_holds_it_whole() {
    let mut d = homes(room(8, 64), room(8, 64));
    let entry = keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", CLAMPED);
    let effects = d.enqueue(entry, 0, &mut yes());
    assert_eq!(released_to(&effects), [("e0", "b")]);
    assert!(effects.unpinned[0].home_clamped);

    let mut d = homes(room(8, 64), room(8, 64));
    let entry = keyed(
        keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", CLAMPED),
        "b",
        CLAMPED,
    );
    assert_eq!(assigned_to(&d.enqueue(entry, 0, &mut yes())), [("e0", "a")]);
}

#[test]
fn a_deferred_warm_home_releases_to_an_undeferred_peer_unless_deferral_is_everywhere() {
    let mut d = homes(room(8, 64), room(8, 64));
    let entry = keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", DEFERRED);
    let effects = d.enqueue(entry, 0, &mut yes());
    assert!(effects.assigned.is_empty(), "{effects:?}");
    assert_eq!(released_to(&effects), [("e0", "b")]);
    assert!(effects.unpinned[0].home_deferred);
    assert!(!effects.unpinned[0].home_clamped);

    let mut d = homes(room(8, 64), room(8, 64));
    let entry = keyed(
        keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", DEFERRED),
        "b",
        CLAMPED,
    );
    assert_eq!(assigned_to(&d.enqueue(entry, 0, &mut yes())), [("e0", "a")]);

    let mut d = homes(room(8, 64), room(8, 64));
    let entry = keyed(
        keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", DEFERRED),
        "b",
        DEFERRED,
    );
    let effects = d.enqueue(entry, 0, &mut yes());
    assert_eq!(assigned_to(&effects), [("e0", "a")]);
    assert!(effects.unpinned.is_empty());
}

#[test]
fn a_turned_away_safer_peer_leaves_the_warm_home_ahead_of_equally_deferred_ones() {
    let mut d = Dispatcher::default();
    for (id, room) in [("a", room(8, 64)), ("b", room(8, 64)), ("c", room(8, 128))] {
        d.attach(id, 1);
        d.set_room(id, 1, 1, room, 0, &mut yes());
    }
    let entry = keyed(
        keyed(warm(0, &["a", "b", "c"], &need(1, 8), "a"), "a", DEFERRED),
        "c",
        DEFERRED,
    );
    let effects = d.enqueue(entry, 0, &mut refuses("b"));
    assert_eq!(assigned_to(&effects), [("e0", "a")], "{effects:?}");
    assert!(effects.unpinned.is_empty());
}

#[test]
fn a_release_names_the_home_deferred_or_clamped_only_when_the_target_is_not() {
    let released = |home: HardKey, peer: HardKey| {
        let mut d = homes(room(8, 64), room(8, 64));
        let entry = keyed(
            keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", home),
            "b",
            peer,
        );
        let effects = d.enqueue(entry, 0, &mut refuses("a"));
        assert_eq!(released_to(&effects), [("e0", "b")]);
        let unpinned = &effects.unpinned[0];
        (unpinned.home_deferred, unpinned.home_clamped)
    };
    let both = HardKey {
        deferred: true,
        clamped: true,
        ..HardKey::default()
    };
    assert_eq!(released(DEFERRED, DEFERRED), (false, false));
    assert_eq!(released(CLAMPED, CLAMPED), (false, false));
    assert_eq!(released(both, CLAMPED), (true, false));
    assert_eq!(released(both, HardKey::default()), (true, true));
}

#[test]
fn a_clamped_warm_home_keeps_its_entry_over_a_deferred_peer() {
    let mut d = homes(room(8, 64), room(8, 64));
    let entry = keyed(
        keyed(warm(0, &["a", "b"], &need(1, 8), "a"), "a", CLAMPED),
        "b",
        DEFERRED,
    );
    let effects = d.enqueue(entry, 0, &mut yes());
    assert_eq!(assigned_to(&effects), [("e0", "a")]);
    assert!(effects.unpinned.is_empty());
}

#[test]
fn one_opening_supports_only_one_warmth_handoff_even_across_room_refresh() {
    let mut d = homes(room(1, 4), room(1, 4));
    let demand = need(1, 40);
    for id in 0..2 {
        d.enqueue(warm(id, &["a", "b"], &demand, "a"), 0, &mut yes());
    }
    let effects = d.set_room("b", 1, 2, room(1, 64), 1, &mut yes());
    assert_eq!(released_to(&effects), [("e0", "b")]);
    let refresh = d.set_room("b", 1, 3, room(1, 65), 2, &mut yes());
    assert!(refresh.unpinned.is_empty());
    let expired = d.deadline_reached(1 + WARM_HANDOFF_MS, &mut yes());
    assert_eq!(expired.expired, ["e0"]);
    assert_eq!(released_to(&expired), [("e1", "b")]);
}

#[test]
fn unsafe_warm_home_competes_for_peer_headroom_before_it_opens() {
    for deferred in [false, true] {
        let home = if deferred { room(1, 64) } else { room(1, 4) };
        let mut d = homes(home, busy(1, 64));
        let demand = need(1, 40);
        let mut batch = warm(0, &["a", "b"], &demand, "a");
        if deferred {
            batch = keyed(batch, "a", DEFERRED);
        }
        batch.reserve_from_unix_ms = 1;
        assert!(d.enqueue(batch, 0, &mut yes()).unpinned.is_empty());
        let release = d.deadline_reached(1, &mut yes());
        assert_eq!(released_to(&release), [("e0", "b")]);
        let mut newcomer = waiting(1, &["b"], &demand);
        newcomer.reserve_from_unix_ms = 1;
        assert!(d.enqueue(newcomer, 2, &mut yes()).assigned.is_empty());
        let detached = waiting(2, &["b"], &demand);
        let next = d.resume_warm_handoff("e0", detached, 3, &mut yes());
        assert_eq!(assigned_to(&next).first(), Some(&("e2", "b")));
        assert!(next.assigned.iter().all(|assignment| assignment.reserve));
        assert_eq!(d.entries["e2"].waiting.sequence, 0);
        assert!(!d.contains("e0"));
    }
}

#[test]
fn a_clamped_peer_cannot_pull_work_from_a_busy_unclamped_home() {
    use crate::placement_facts::{candidate_hard_key, HardKeyInputs};
    use crate::process_evidence::{ProcessDemand, ProcessEvidence};
    use cairn_common::executor_protocol::ProcessDemandBasis;

    let evidence = ProcessEvidence {
        demand: Some(ProcessDemand {
            peak_bytes: 37 * GIB,
            name: Some("rustc".into()),
            suite: Some("class:cargoTest".into()),
            measured_on: None,
            kills_here: None,
            basis: ProcessDemandBasis::ClassPrior {
                platform: None,
                compiles: Some("cairn-core".into()),
            },
        }),
        ..Default::default()
    };
    let key = |total, budget, os| {
        candidate_hard_key(
            Some(&evidence),
            HardKeyInputs {
                total_bytes: Some(total * GIB),
                standing_bytes: Some(4 * GIB),
                memory_budget_bytes: Some(budget * GIB),
                bound_bytes: None,
                context: os,
                kernel_kills: crate::connection::kernel_kills_for_memory(os),
                memory_fit_demand_bytes: Some(41 * GIB),
                memory_fit_floor_bytes: None,
            },
        )
    };
    let mac = key(24_u64, 18_u64, "macos");
    let home = key(128_u64, 100_u64, "linux");
    assert_eq!((home, mac), (HardKey::default(), CLAMPED));
    let mut d = homes(busy(8, 128), room(8, 24));
    let mut batch = keyed(warm(0, &["a", "b"], &need(1, 41), "a"), "a", home);
    batch = keyed(batch, "b", mac);
    batch.candidates.get_mut("b").unwrap().need = need(1, 15);
    batch.reserve_from_unix_ms = 0;
    let effects = d.enqueue(batch, 0, &mut yes());
    assert!(effects.unpinned.is_empty());
    assert_eq!(assigned_to(&effects), [("e0", "a")]);
    assert!(effects.assigned[0].reserve);
}

#[test]
fn a_waiting_warm_entry_is_released_when_another_machine_frees_or_joins() {
    let mut d = homes(room(8, 4), room(8, 4));
    d.enqueue(warm(0, &["a", "b"], &need(1, 40), "a"), 0, &mut yes());
    let effects = d.set_room("b", 1, 2, room(8, 64), 1, &mut yes());
    assert!(effects.assigned.is_empty(), "{effects:?}");
    assert_eq!(released_to(&effects), [("e0", "b")]);
    assert!(d.stranded(1).is_empty());

    let mut d = homes(room(8, 4), room(8, 4));
    let entry = warm(0, &["a", "b"], &need(1, 40), "a");
    let joined = warm(0, &["a", "b", "c"], &need(1, 40), "a").candidates;
    d.enqueue(entry, 0, &mut yes());
    d.attach("c", 1);
    assert!(released_to(&d.set_room("c", 1, 1, room(8, 64), 1, &mut yes())).is_empty());
    let effects = d.set_candidates("e0", joined, 2, &mut yes());
    assert_eq!(released_to(&effects), [("e0", "c")]);
    assert!(d.stranded(2).is_empty());
}

#[test]
fn a_warm_home_that_is_away_braked_turned_away_or_gone_releases_the_entry() {
    use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
    let mut d = homes(room(8, 64), room(8, 64));
    let mut entry = warm(0, &["a", "b"], &need(1, 8), "a");
    entry.candidates.get_mut("a").unwrap().away = true;
    assert_eq!(released_to(&d.enqueue(entry, 0, &mut yes())), [("e0", "b")]);

    let mut braked = room(8, 64);
    braked.closures.push(RoomClosure {
        scope: RoomScope::Everything,
        reason: DeclineReason::Pressure,
        detail: None,
        disk: None,
        conditions: Vec::new(),
    });
    let mut d = homes(braked, room(8, 64));
    let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 8), "a"), 0, &mut yes());
    assert_eq!(released_to(&effects), [("e0", "b")]);

    let mut d = homes(room(8, 64), room(8, 64));
    let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 8), "a"), 0, &mut refuses("a"));
    assert_eq!(released_to(&effects), [("e0", "b")]);

    let mut d = Dispatcher::default();
    d.attach("b", 1);
    d.set_room("b", 1, 1, room(8, 64), 0, &mut yes());
    let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 8), "a"), 0, &mut yes());
    assert_eq!(released_to(&effects), [("e0", "b")]);
}

#[test]
fn a_warm_home_that_has_not_spoken_releases_the_entry_on_the_first_pass() {
    let mut d = Dispatcher::default();
    d.attach("a", 1);
    d.attach("b", 1);
    d.set_room("b", 1, 1, room(8, 64), 0, &mut yes());
    let effects = d.enqueue(warm(0, &["a", "b"], &need(1, 8), "a"), 0, &mut yes());
    assert!(effects.assigned.is_empty(), "{effects:?}");
    assert_eq!(released_to(&effects), [("e0", "b")]);
    assert!(d.stranded(0).is_empty());
}

#[test]
fn a_busy_warm_home_releases_compile_and_other_work_at_once() {
    for class in [CellCommandClass::Other, CellCommandClass::CargoTest] {
        let mut need = need(1, 8);
        need.compile = class.is_compile_class();
        let mut d = homes(busy(8, 64), room(8, 64));
        let effects = d.enqueue(warm(0, &["a", "b"], &need, "a"), 0, &mut yes());
        assert!(effects.assigned.is_empty(), "{class:?}: {effects:?}");
        assert_eq!(released_to(&effects), [("e0", "b")], "{class:?}");

        let mut d = homes(room(8, 64), room(8, 64));
        let effects = d.enqueue(warm(0, &["a", "b"], &need, "a"), 0, &mut yes());
        assert_eq!(assigned_to(&effects), [("e0", "a")], "{class:?}");
    }
}

#[test]
fn unmeasured_capacity_does_not_prevent_release_to_a_fitting_peer() {
    let mut d = homes(busy(8, 128), room(8, 105));
    let entry = warm(0, &["a", "b"], &need(1, 8), "a");
    let entry = keyed(keyed(entry, "a", unmeasured(120)), "b", unmeasured(100));
    assert_eq!(released_to(&d.enqueue(entry, 0, &mut yes())), [("e0", "b")]);
}

#[test]
fn a_warm_entry_can_hold_room_on_its_home_when_safety_is_equal() {
    let mut d = homes(busy(8, 64), busy(8, 64));
    let mut entry = warm(0, &["a", "b"], &need(1, 8), "b");
    entry.reserve_from_unix_ms = 0;
    let effects = d.enqueue(entry, 0, &mut yes());
    assert_eq!(assigned_to(&effects), [("e0", "b")]);
    assert!(effects.assigned[0].reserve);
    assert!(effects.unpinned.is_empty());
}
