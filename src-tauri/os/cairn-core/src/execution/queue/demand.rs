//! Derived facts' reorder: the one place the settle pass changes the order
//! of waiting entries by fact rather than by hand or by value.
//!
//! Demand counts distinct other threads whose held work waits on an issue;
//! support is the exact sum of its endorsers' shares. Both are recorded on
//! every known entry, including seated and parked ones. Only movable slots are reordered:
//! entries that are known, were not seated before this pass, are not parked
//! and are not pinned. Those entries are stable-sorted by demand then exact
//! support, both descending,
//! back into the same slots; every other index keeps its entry. Seated work is
//! never displaced and the fleet cap never bypassed, and because the pass
//! decides after this step, a seat freed this pass goes to the highest (demand, support)
//! waiting entry.

use std::collections::{HashMap, HashSet};

use super::{ExecutionFact, StoredRow};

/// What one facts step did to the list.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DemandStep {
    /// A stored fact or a position changed, so the list must be stored.
    pub changed: bool,
    /// The entries whose slots the step was free to reorder.
    pub movable: HashSet<String>,
    /// The entries that held a seat before this pass ([`previously_seated`]).
    pub seated_before: HashSet<String>,
}

/// Protect committed incumbents, including a rerun that inherits a seated
/// sibling's slot. Deciding on the changed rows would protect the work that
/// slid up into a vacancy before demand had a chance to order it.
pub fn previously_seated(
    before: &[StoredRow],
    rows: &[StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    known: &HashSet<String>,
    inherited: &HashMap<String, String>,
    cap: usize,
) -> HashSet<String> {
    let mut legacy_places = 0;
    let mut seated: HashSet<String> = before
        .iter()
        .filter(|row| {
            if row.parked {
                return false;
            }
            if row.seat_place >= 0 {
                return row.seat_place > 0;
            }
            if legacy_places < cap
                && (facts.contains_key(&row.execution_id) || known.contains(&row.execution_id))
            {
                legacy_places += 1;
                return true;
            }
            false
        })
        .map(|row| row.execution_id.clone())
        .collect();
    for (rerun, sibling) in inherited {
        if seated.contains(sibling) {
            seated.insert(rerun.clone());
        }
    }
    let listed: HashSet<&str> = rows.iter().map(|row| row.execution_id.as_str()).collect();
    seated.retain(|id| listed.contains(id.as_str()));
    seated
}

/// Record each live entry's demand and exact support (absent means zero),
/// then stable-sort movable slots by (demand, support), descending. `rows` are this pass's
/// rows after membership; `before` the stored rows it started from; `pins`
/// the entries an explicit move protects.
#[allow(clippy::too_many_arguments)]
pub fn plan_facts(
    rows: &mut [StoredRow],
    before: &[StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    known: &HashSet<String>,
    inherited: &HashMap<String, String>,
    pins: &HashSet<String>,
    demand: &HashMap<String, u32>,
    endorsement: &HashMap<
        String,
        (
            crate::execution::placement::endorsement::Support,
            Vec<String>,
        ),
    >,
    cap: usize,
) -> DemandStep {
    let mut step = DemandStep::default();
    // An entry no open database can read keeps its last recorded facts.
    for row in rows.iter_mut() {
        if facts.contains_key(&row.execution_id) {
            let count = demand.get(&row.execution_id).copied().unwrap_or(0);
            let (support, endorsed_by) = endorsement
                .get(&row.execution_id)
                .cloned()
                .unwrap_or_default();
            if row.support != support || row.endorsed_by != endorsed_by {
                row.support = support;
                row.endorsed_by = endorsed_by;
                step.changed = true;
            }
            if row.demand != count {
                row.demand = count;
                step.changed = true;
            }
        }
    }
    let seated = previously_seated(before, rows, facts, known, inherited, cap);
    let slots: Vec<usize> = rows
        .iter()
        .enumerate()
        .filter(|(_, row)| {
            !row.parked
                && facts.contains_key(&row.execution_id)
                && !seated.contains(&row.execution_id)
                && !pins.contains(&row.execution_id)
        })
        .map(|(at, _)| at)
        .collect();
    let mut movers: Vec<StoredRow> = slots.iter().map(|&at| rows[at].clone()).collect();
    movers.sort_by_key(|row| {
        (
            std::cmp::Reverse(row.demand),
            std::cmp::Reverse(row.support.clone()),
        )
    });
    for (&at, mut row) in slots.iter().zip(movers) {
        step.movable.insert(row.execution_id.clone());
        if rows[at].execution_id != row.execution_id {
            step.changed = true;
        }
        row.rank = rows[at].rank;
        rows[at] = row;
    }
    step.seated_before = seated;
    step
}

#[cfg(test)]
mod tests {
    use super::super::testing::{facts, known};
    use super::super::{plan_membership, Activity::Wanting};
    use super::*;

    fn rows(ids: &[&str]) -> Vec<StoredRow> {
        ids.iter()
            .enumerate()
            .map(|(at, id)| StoredRow {
                execution_id: (*id).into(),
                issue_id: format!("issue-{id}"),
                rank: at as i64 + 1,
                parked: false,
                seat_place: -1,
                move_intent: false,
                admitted_at: None,
                external_wait: None,
                observed_group: None,
                demand: 0,
                support: Default::default(),
                endorsed_by: Vec::new(),
            })
            .collect()
    }

    fn order(rows: &[StoredRow]) -> Vec<&str> {
        rows.iter().map(|row| row.execution_id.as_str()).collect()
    }

    fn counts(spec: &[(&str, u32)]) -> HashMap<String, u32> {
        spec.iter().map(|(id, n)| ((*id).to_string(), *n)).collect()
    }

    fn live(ids: &[&str]) -> HashMap<String, ExecutionFact> {
        let spec: Vec<(&str, Option<&str>, _)> =
            ids.iter().map(|id| (*id, Some("t"), Wanting)).collect();
        facts(&spec)
    }

    struct Run {
        rows: Vec<StoredRow>,
        step: DemandStep,
    }

    fn run(list: &[&str], demand: &[(&str, u32)], pins: &[&str], cap: usize) -> Run {
        let before = rows(list);
        let facts = live(list);
        let mut rows = before.clone();
        let pins = pins.iter().map(|id| (*id).to_string()).collect();
        let step = plan_facts(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &pins,
            &counts(demand),
            &HashMap::new(),
            cap,
        );
        Run { rows, step }
    }

    #[test]
    fn a_demanded_entry_passes_undemanded_waiting_entries_but_no_seat() {
        // Two seats: s1 and s2 keep theirs; d passes a and b.
        let out = run(&["s1", "s2", "a", "b", "d"], &[("d", 1)], &[], 2);
        assert_eq!(order(&out.rows), ["s1", "s2", "d", "a", "b"]);
        assert_eq!(
            out.rows.iter().map(|row| row.rank).collect::<Vec<_>>(),
            [1, 2, 3, 4, 5]
        );
        assert!(out.step.changed);
        assert!(!out.step.movable.contains("s1"));
    }

    #[test]
    fn seated_and_parked_entries_carry_their_count_without_moving() {
        let before = {
            let mut rows = rows(&["seated", "a", "parked"]);
            rows[2].parked = true;
            rows
        };
        let facts = live(&["seated", "a", "parked"]);
        let mut rows = before.clone();
        let step = plan_facts(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &HashSet::new(),
            &counts(&[("seated", 1), ("parked", 2)]),
            &HashMap::new(),
            1,
        );
        assert_eq!(order(&rows), ["seated", "a", "parked"]);
        assert_eq!(
            rows.iter().map(|row| row.demand).collect::<Vec<_>>(),
            [1, 0, 2]
        );
        assert!(step.changed, "a count alone is a change to store");
    }

    #[test]
    fn equal_demand_keeps_the_existing_order() {
        let out = run(
            &["x", "d1", "y", "d2", "z"],
            &[("d1", 1), ("d2", 1)],
            &[],
            0,
        );
        assert_eq!(order(&out.rows), ["d1", "d2", "x", "y", "z"]);
        let out = run(&["a", "b", "c"], &[], &[], 0);
        assert_eq!(order(&out.rows), ["a", "b", "c"]);
        assert!(!out.step.changed);
    }

    #[test]
    fn more_threads_go_first() {
        let out = run(&["one", "two", "none"], &[("one", 1), ("two", 2)], &[], 0);
        assert_eq!(order(&out.rows), ["two", "one", "none"]);
    }

    #[test]
    fn a_pinned_entry_keeps_its_index_and_a_pinned_demanded_entry_stays_low() {
        let out = run(
            &["a", "pin", "b", "low", "d"],
            &[("d", 1), ("low", 1)],
            &["pin", "low"],
            0,
        );
        assert_eq!(order(&out.rows), ["d", "pin", "a", "low", "b"]);
    }

    #[test]
    fn an_entry_that_loses_demand_lands_at_the_head_of_the_zero_band() {
        let mut before = rows(&["was", "a", "b", "still"]);
        before[0].demand = 1;
        before[3].demand = 1;
        let facts = live(&["was", "a", "b", "still"]);
        let mut rows = before.clone();
        plan_facts(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &HashSet::new(),
            &counts(&[("still", 1)]),
            &HashMap::new(),
            0,
        );
        assert_eq!(order(&rows), ["still", "was", "a", "b"]);
    }

    /// Cap 30: rank 10 finishes, undemanded A waits at cap+1 and demanded B
    /// at cap+2. B takes the freed seat 30 in the same pass, and no entry that
    /// was seated moves.
    #[test]
    fn the_freed_seat_goes_to_demand_not_to_whoever_slid_up() {
        let mut ids: Vec<String> = (1..=30).map(|n| format!("s{n}")).collect();
        ids.extend(["a".to_string(), "b".to_string()]);
        let list: Vec<&str> = ids.iter().map(String::as_str).collect();
        let before = rows(&list);
        let mut facts = live(&list);
        facts.remove("s10");
        let known: HashSet<String> = list.iter().map(|id| (*id).to_string()).collect();
        let mut rows = plan_membership(before.clone(), &facts, &known).rows;
        assert_eq!(rows.len(), 31);
        plan_facts(
            &mut rows,
            &before,
            &facts,
            &known,
            &HashMap::new(),
            &HashSet::new(),
            &counts(&[("b", 1)]),
            &HashMap::new(),
            30,
        );
        let state = super::super::decide(&rows, &facts, 30);
        assert!(state.runs("b"), "b takes seat 30");
        assert!(!state.runs("a"));
        assert_eq!(order(&rows)[29], "b");
        let seated: Vec<&str> = order(&rows)[..29].to_vec();
        let expected: Vec<&str> = list[..30]
            .iter()
            .copied()
            .filter(|id| *id != "s10")
            .collect();
        assert_eq!(seated, expected, "no seated entry moved");
    }

    #[test]
    fn two_demanded_entries_and_one_freed_seat_seat_the_higher() {
        let before = rows(&["done", "a", "low", "high"]);
        let mut facts = live(&["done", "a", "low", "high"]);
        facts.remove("done");
        let known: HashSet<String> = ["done", "a", "low", "high"]
            .iter()
            .map(|id| (*id).to_string())
            .collect();
        let mut rows = plan_membership(before.clone(), &facts, &known).rows;
        plan_facts(
            &mut rows,
            &before,
            &facts,
            &known,
            &HashMap::new(),
            &HashSet::new(),
            &counts(&[("low", 1), ("high", 2)]),
            &HashMap::new(),
            1,
        );
        assert!(super::super::decide(&rows, &facts, 1).runs("high"));
    }

    #[test]
    fn an_inherited_rerun_of_a_seated_entry_stays_seated() {
        // `old` holds the one seat; its rerun `new` joins behind it and
        // inherits that place, so demanded `a` does not pass it.
        let before = rows(&["old", "a"]);
        let mut facts = live(&["old", "a"]);
        let mut rerun = facts["a"].clone();
        rerun.issue_id = "issue-old".into();
        rerun.since = 9;
        facts.insert("new".into(), rerun);
        let known: HashSet<String> = ["old", "a", "new"]
            .iter()
            .map(|id| (*id).to_string())
            .collect();
        let membership = plan_membership(before.clone(), &facts, &known);
        assert_eq!(
            membership.inherited.get("new").map(String::as_str),
            Some("old")
        );
        let mut rows = membership.rows;
        let step = plan_facts(
            &mut rows,
            &before,
            &facts,
            &known,
            &membership.inherited,
            &HashSet::new(),
            &counts(&[("a", 1)]),
            &HashMap::new(),
            1,
        );
        assert!(!step.movable.contains("new"));
        assert_eq!(order(&rows), ["old", "new", "a"]);
    }
    fn supported(
        spec: &[(&str, &str)],
    ) -> HashMap<
        String,
        (
            crate::execution::placement::endorsement::Support,
            Vec<String>,
        ),
    > {
        spec.iter()
            .map(|(id, support)| {
                (
                    (*id).into(),
                    (support.parse().unwrap(), vec!["endorser".into()]),
                )
            })
            .collect()
    }

    #[test]
    fn support_breaks_only_equal_demand_ties_stably_across_and_within_owners() {
        let before = rows(&["seat", "a1", "b1", "a2", "b2", "d"]);
        let mut facts = live(&["seat", "a1", "b1", "a2", "b2", "d"]);
        facts.get_mut("b1").unwrap().thread_id = Some("other".into());
        facts.get_mut("b2").unwrap().thread_id = Some("other".into());
        let mut rows = before.clone();
        plan_facts(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &HashSet::new(),
            &counts(&[("d", 1)]),
            &supported(&[("a2", "5/1"), ("b2", "5/1"), ("seat", "9/1")]),
            1,
        );
        assert_eq!(order(&rows), ["seat", "d", "a2", "b2", "a1", "b1"]);
        assert_eq!(
            rows[0].support.to_string(),
            "9/1",
            "seats carry the current fact"
        );
        let before = rows.clone();
        // Losing support retains the prior pairwise order at the head of the new band.
        plan_facts(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &HashSet::new(),
            &counts(&[("d", 1)]),
            &supported(&[("b2", "5/1")]),
            1,
        );
        assert_eq!(order(&rows), ["seat", "d", "b2", "a2", "a1", "b1"]);
    }

    #[test]
    fn support_respects_pins_parks_unknowns_and_previous_seats_and_takes_a_freed_seat() {
        let mut before = rows(&["seat", "a", "pin", "unknown", "park", "b"]);
        before[4].parked = true;
        let mut facts = live(&["seat", "a", "pin", "park", "b"]);
        let mut rows = before.clone();
        let all = known(&facts);
        plan_facts(
            &mut rows,
            &before,
            &facts,
            &all,
            &HashMap::new(),
            &HashSet::from(["pin".into()]),
            &HashMap::new(),
            &supported(&[("b", "1/1"), ("park", "4/1")]),
            1,
        );
        assert_eq!(order(&rows), ["seat", "b", "pin", "unknown", "park", "a"]);
        assert_eq!(rows[4].support.to_string(), "4/1");
        let mut ids: Vec<String> = (1..=30).map(|n| format!("s{n}")).collect();
        ids.extend(["a".into(), "b".into()]);
        let list: Vec<&str> = ids.iter().map(String::as_str).collect();
        let before = self::rows(&list);
        facts = live(&list);
        facts.remove("s10");
        let all = list.iter().map(|id| (*id).to_string()).collect();
        let mut next = plan_membership(before.clone(), &facts, &all).rows;
        let step = plan_facts(
            &mut next,
            &before,
            &facts,
            &all,
            &HashMap::new(),
            &HashSet::new(),
            &HashMap::new(),
            &supported(&[("b", "1/1")]),
            30,
        );
        assert!(super::super::decide(&next, &facts, 30).runs("b"));
        assert!(!super::super::decide(&next, &facts, 30).runs("a"));
        assert_eq!(step.seated_before.len(), 29);
        assert_eq!(order(&next)[29], "b");
    }
}
