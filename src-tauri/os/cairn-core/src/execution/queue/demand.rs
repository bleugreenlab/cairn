//! Derived demand's reorder: the one place the settle pass changes the order
//! of waiting entries by fact rather than by hand or by value.
//!
//! An entry's demand is the number of distinct other threads whose held work
//! waits on its issue (read by [`crate::execution::placement::demand`]). It is
//! recorded on every known entry, seated and parked ones included, so a
//! reader always sees who is waiting. Only movable slots are reordered:
//! entries that are known, were not seated before this pass, are not parked
//! and are not pinned. Those entries are stable-sorted by demand, descending,
//! back into the same slots; every other index keeps its entry. Seated work is
//! never displaced and the fleet cap never bypassed, and because the pass
//! decides after this step, a seat freed this pass goes to the highest-demand
//! waiting entry.

use std::collections::{HashMap, HashSet};

use super::{ExecutionFact, StoredRow};

/// What one demand step did to the list.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DemandStep {
    /// A count or a position changed, so the list must be stored.
    pub changed: bool,
    /// The entries whose slots the step was free to reorder.
    pub movable: HashSet<String>,
    /// The entries that held a seat before this pass ([`previously_seated`]).
    pub seated_before: HashSet<String>,
}

/// The entries that held a seat before this pass: the first `cap` unparked
/// rows of the stored list (`before`, read before membership changed) that an
/// open database knows, that are still listed, plus any rerun that inherits a
/// seated sibling's place. Never `decide` on this pass's rows: once a finished
/// entry has left, that would count the waiting entry that slid up into its
/// seat as already seated, and the freed seat would go by position instead of
/// by demand.
pub fn previously_seated(
    before: &[StoredRow],
    rows: &[StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    known: &HashSet<String>,
    inherited: &HashMap<String, String>,
    cap: usize,
) -> HashSet<String> {
    let mut seated: HashSet<String> = before
        .iter()
        .filter(|row| {
            !row.parked
                && (facts.contains_key(&row.execution_id) || known.contains(&row.execution_id))
        })
        .take(cap)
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

/// Record each live entry's demand (`demand`, absent meaning zero) and
/// stable-sort the movable slots by it, descending. `rows` are this pass's
/// rows after membership; `before` the stored rows it started from; `pins`
/// the entries an explicit move protects.
#[allow(clippy::too_many_arguments)]
pub fn plan_demand(
    rows: &mut [StoredRow],
    before: &[StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    known: &HashSet<String>,
    inherited: &HashMap<String, String>,
    pins: &HashSet<String>,
    demand: &HashMap<String, u32>,
    cap: usize,
) -> DemandStep {
    let mut step = DemandStep::default();
    // An entry no open database can read keeps the count it last had.
    for row in rows.iter_mut() {
        if facts.contains_key(&row.execution_id) {
            let count = demand.get(&row.execution_id).copied().unwrap_or(0);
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
    movers.sort_by_key(|row| std::cmp::Reverse(row.demand));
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
                demand: 0,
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
        let step = plan_demand(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &pins,
            &counts(demand),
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
        let step = plan_demand(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &HashSet::new(),
            &counts(&[("seated", 1), ("parked", 2)]),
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
        plan_demand(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &HashSet::new(),
            &counts(&[("still", 1)]),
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
        plan_demand(
            &mut rows,
            &before,
            &facts,
            &known,
            &HashMap::new(),
            &HashSet::new(),
            &counts(&[("b", 1)]),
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
        plan_demand(
            &mut rows,
            &before,
            &facts,
            &known,
            &HashMap::new(),
            &HashSet::new(),
            &counts(&[("low", 1), ("high", 2)]),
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
        let step = plan_demand(
            &mut rows,
            &before,
            &facts,
            &known,
            &membership.inherited,
            &HashSet::new(),
            &counts(&[("a", 1)]),
            1,
        );
        assert!(!step.movable.contains("new"));
        assert_eq!(order(&rows), ["old", "new", "a"]);
    }
}
