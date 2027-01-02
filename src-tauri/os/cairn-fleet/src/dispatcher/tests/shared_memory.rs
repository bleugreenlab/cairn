use std::collections::BTreeSet;

use cairn_common::executor_protocol::RoomShort;

use super::*;

fn grouped_dispatcher() -> Dispatcher {
    let mut d = Dispatcher::default();
    d.shared_memory
        .configure(std::collections::BTreeMap::from([(
            "host".into(),
            BTreeSet::from(["a".into(), "b".into()]),
        )]))
        .unwrap();
    d.shared_memory.recover("host");
    d.shared_memory.refresh(
        "host",
        shared_room::SharedBudget {
            ceiling_bytes: 64 * GIB,
            unmatched_owned_bytes: 0,
            sampled_owned_floor_bytes: 0,
            valid_until_unix_ms: HOUR,
        },
    );
    for id in ["a", "b"] {
        d.attach(id, 1);
        d.set_room(id, 1, 1, room(32, 128), 0, &mut yes());
    }
    d
}

#[test]
fn shared_sibling_offers_keep_debt_through_claim_new_room_and_disconnect() {
    for (first, second) in [("a", "b"), ("b", "a")] {
        let mut d = grouped_dispatcher();
        let offered = d.enqueue(waiting(0, &[first], &need(1, 40)), 0, &mut yes());
        let debt = offered.assigned[0].shared_charge_id.unwrap();
        assert!(d
            .enqueue(waiting(1, &[second], &need(1, 40)), 0, &mut yes())
            .assigned
            .is_empty());
        let short = d.shortfall("e1", second, 0).unwrap().unwrap_err();
        assert!(matches!(short, RoomShort::Closed(closure)
            if closure.detail.as_deref().is_some_and(|text| text.contains("shared-host group host"))));
        d.claimed("e0", first, 0, &mut yes());
        assert!(d
            .set_room(first, 1, 2, room(32, 127), 1, &mut yes())
            .assigned
            .is_empty());
        d.detach(first, 1, 2, &mut yes());
        assert!(d.rewalk(second, 2, &mut yes()).assigned.is_empty());
        assert!(d.shared_memory.resolve(debt));
        assert_eq!(offered_ids(&d.rewalk(second, 3, &mut yes())), ["e1"]);
    }
}

fn offered_ids(effects: &Effects) -> Vec<&str> {
    effects
        .assigned
        .iter()
        .map(|a| a.entry_id.as_str())
        .collect()
}

#[test]
fn shared_requeue_and_cancel_keep_uncertain_offer_until_matching_end() {
    let mut d = grouped_dispatcher();
    let first = d.enqueue(waiting(0, &["a"], &need(1, 40)), 0, &mut yes());
    let debt = first.assigned[0].shared_charge_id.unwrap();
    assert!(d.requeue("e0", 1, &mut yes()).assigned.is_empty());
    assert!(d.withdraw("e0", 2, &mut yes()).assigned.is_empty());
    assert!(d
        .enqueue(waiting(1, &["b"], &need(1, 40)), 2, &mut yes())
        .assigned
        .is_empty());
    assert!(d.shared_memory.obligations().any(|o| o.id == debt));
    d.shared_memory.resolve(debt);
    assert_eq!(offered_ids(&d.rewalk("b", 3, &mut yes())), ["e1"]);
}

#[test]
fn shared_budget_does_not_propagate_sibling_compile_closures() {
    use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
    for braked in ["a", "b"] {
        let mut d = grouped_dispatcher();
        let mut closed = room(32, 128);
        closed.closures.push(RoomClosure {
            scope: RoomScope::NonInteractiveCompile,
            reason: DeclineReason::Pressure,
            detail: None,
            disk: None,
            conditions: Vec::new(),
        });
        d.set_room(braked, 1, 2, closed, 0, &mut yes());
        let mut compile = need(1, 8);
        compile.compile = true;
        let assigned = d.enqueue(waiting(0, &["b"], &compile), 0, &mut yes());
        assert_eq!(assigned.assigned.is_empty(), braked == "b");
    }
}
