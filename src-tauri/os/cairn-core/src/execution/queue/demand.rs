use std::collections::{HashMap, HashSet};

use super::{ExecutionFact, StoredRow};
use crate::execution::placement::endorsement::Support;
use crate::execution::placement::head_of_line::HeadOfLine;

#[derive(Debug, Default, Clone)]
pub struct DerivedFacts {
    pub demand: HashMap<String, u32>,
    pub endorsement: HashMap<String, (Support, Vec<String>)>,
    pub head: HashMap<String, HeadOfLine>,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct DemandStep {
    pub changed: bool,
    pub movable: HashSet<String>,
    pub seated_before: HashSet<String>,
}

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

#[allow(clippy::too_many_arguments)]
pub fn plan_facts(
    rows: &mut [StoredRow],
    before: &[StoredRow],
    facts: &HashMap<String, ExecutionFact>,
    known: &HashSet<String>,
    inherited: &HashMap<String, String>,
    pins: &HashSet<String>,
    derived: &DerivedFacts,
    cap: usize,
) -> DemandStep {
    let mut step = DemandStep::default();
    for row in rows.iter_mut() {
        if facts.contains_key(&row.execution_id) {
            let count = derived.demand.get(&row.execution_id).copied().unwrap_or(0);
            let (support, endorsed_by) = derived
                .endorsement
                .get(&row.execution_id)
                .cloned()
                .unwrap_or_default();
            let head = derived.head.get(&row.execution_id).cloned();
            if row.head_of_line != head {
                row.head_of_line = head;
                step.changed = true;
            }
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
    movers.sort_by_key(|row| std::cmp::Reverse(row.fact_tier()));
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
