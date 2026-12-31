use cairn_core::execution::placement::endorsement::Support;
use cairn_core::execution::placement::head_of_line::HeadOfLine;
use cairn_core::execution::queue::demand::*;
use cairn_core::execution::queue::{ExecutionFact, StoredRow};
use std::collections::{HashMap, HashSet};

mod tests {
    use super::*;
    use cairn_core::execution::queue::testing::{facts, known};
    use cairn_core::execution::queue::{plan_membership, Activity::Wanting};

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
                head_of_line: None,
            })
            .collect()
    }

    fn derived(
        demand: HashMap<String, u32>,
        endorsement: HashMap<String, (Support, Vec<String>)>,
    ) -> DerivedFacts {
        DerivedFacts {
            demand,
            endorsement,
            head: HashMap::new(),
        }
    }

    fn break_fix(n: u32) -> HeadOfLine {
        use cairn_core::execution::placement::head_of_line::{BreakClass, FixLink};
        HeadOfLine::MainBreakFix {
            incident: format!("cairn/{n}"),
            class: BreakClass::CompileBreak,
            lane: "rust-tests:linux".into(),
            link: FixLink::IncidentIssue,
        }
    }

    fn heads(spec: &[(&str, HeadOfLine)]) -> HashMap<String, HeadOfLine> {
        spec.iter()
            .map(|(id, head)| ((*id).to_string(), head.clone()))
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
            &derived(counts(demand), HashMap::new()),
            cap,
        );
        Run { rows, step }
    }

    #[test]
    fn a_demanded_entry_passes_undemanded_waiting_entries_but_no_seat() {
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
            &derived(counts(&[("seated", 1), ("parked", 2)]), HashMap::new()),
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
            &derived(counts(&[("still", 1)]), HashMap::new()),
            0,
        );
        assert_eq!(order(&rows), ["still", "was", "a", "b"]);
    }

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
            &derived(counts(&[("b", 1)]), HashMap::new()),
            30,
        );
        let state = cairn_core::execution::queue::decide(&rows, &facts, 30);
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
            &derived(counts(&[("low", 1), ("high", 2)]), HashMap::new()),
            1,
        );
        assert!(cairn_core::execution::queue::decide(&rows, &facts, 1).runs("high"));
    }

    #[test]
    fn an_inherited_rerun_of_a_seated_entry_stays_seated() {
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
            &derived(counts(&[("a", 1)]), HashMap::new()),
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
            cairn_core::execution::placement::endorsement::Support,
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
            &derived(
                counts(&[("d", 1)]),
                supported(&[("a2", "5/1"), ("b2", "5/1"), ("seat", "9/1")]),
            ),
            1,
        );
        assert_eq!(order(&rows), ["seat", "d", "a2", "b2", "a1", "b1"]);
        assert_eq!(
            rows[0].support.to_string(),
            "9/1",
            "seats carry the current fact"
        );
        let before = rows.clone();
        plan_facts(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &HashSet::new(),
            &derived(counts(&[("d", 1)]), supported(&[("b2", "5/1")])),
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
            &derived(HashMap::new(), supported(&[("b", "1/1"), ("park", "4/1")])),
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
            &derived(HashMap::new(), supported(&[("b", "1/1")])),
            30,
        );
        assert!(cairn_core::execution::queue::decide(&next, &facts, 30).runs("b"));
        assert!(!cairn_core::execution::queue::decide(&next, &facts, 30).runs("a"));
        assert_eq!(step.seated_before.len(), 29);
        assert_eq!(order(&next)[29], "b");
    }

    #[test]
    fn a_head_entry_passes_demand_and_support_but_no_seat_or_pin() {
        let list = ["s1", "a", "pin", "b", "h"];
        let before = rows(&list);
        let facts = live(&list);
        let mut rows = before.clone();
        let mut derived = derived(counts(&[("a", 2)]), supported(&[("b", "1/1")]));
        derived.head = heads(&[("h", break_fix(9544))]);
        let step = plan_facts(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &HashSet::from(["pin".to_string()]),
            &derived,
            1,
        );
        assert_eq!(order(&rows), ["s1", "h", "pin", "a", "b"]);
        assert_eq!(rows[1].head_of_line, Some(break_fix(9544)));
        assert!(step.changed);
    }

    #[test]
    fn the_freed_seat_goes_to_the_head_entry_before_demand() {
        let mut ids: Vec<String> = (1..=30).map(|n| format!("s{n}")).collect();
        ids.extend(["d".to_string(), "h".to_string()]);
        let list: Vec<&str> = ids.iter().map(String::as_str).collect();
        let before = rows(&list);
        let mut facts = live(&list);
        facts.remove("s10");
        let known: HashSet<String> = list.iter().map(|id| (*id).to_string()).collect();
        let mut rows = plan_membership(before.clone(), &facts, &known).rows;
        let mut derived = derived(counts(&[("d", 1)]), HashMap::new());
        derived.head = heads(&[("h", break_fix(3))]);
        plan_facts(
            &mut rows,
            &before,
            &facts,
            &known,
            &HashMap::new(),
            &HashSet::new(),
            &derived,
            30,
        );
        let state = cairn_core::execution::queue::decide(&rows, &facts, 30);
        assert!(state.runs("h"), "h takes seat 30");
        assert!(!state.runs("d"));
        assert_eq!(order(&rows)[29..], ["h", "d"]);
        let expected: Vec<&str> = list[..30]
            .iter()
            .copied()
            .filter(|id| *id != "s10")
            .collect();
        assert_eq!(order(&rows)[..29], expected, "no seated entry moved");
    }

    #[test]
    fn the_head_band_breaks_ties_on_demand_then_keeps_order() {
        let list = ["x", "q", "m", "m2", "q2"];
        let before = rows(&list);
        let facts = live(&list);
        let mut rows = before.clone();
        let mut derived = derived(counts(&[("m", 1)]), HashMap::new());
        derived.head = heads(&[
            ("q", break_fix(3)),
            ("m", break_fix(1)),
            ("m2", break_fix(2)),
            ("q2", break_fix(3)),
        ]);
        plan_facts(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &HashSet::new(),
            &derived,
            0,
        );
        assert_eq!(order(&rows), ["m", "q", "m2", "q2", "x"]);
    }

    #[test]
    fn a_batch_remediation_follows_main_break_fixes_and_leads_everything_else() {
        let list = ["seat", "demanded", "batch", "fix"];
        let before = rows(&list);
        let facts = live(&list);
        let mut rows = before.clone();
        let mut derived = derived(counts(&[("demanded", 9), ("batch", 1)]), HashMap::new());
        let remediation = HeadOfLine::BatchRemediation {
            batch: "cairn/7".into(),
        };
        derived.head = heads(&[("batch", remediation.clone()), ("fix", break_fix(9))]);
        plan_facts(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &HashSet::new(),
            &derived,
            1,
        );
        assert_eq!(order(&rows), ["seat", "fix", "batch", "demanded"]);
        assert_eq!(
            HeadOfLine::first([remediation.clone(), break_fix(9)]),
            Some(break_fix(9))
        );
        assert_eq!(
            HeadOfLine::decode(&HeadOfLine::encode(Some(&remediation))),
            Some(remediation)
        );
    }

    #[test]
    fn an_entry_that_loses_its_head_fact_lands_at_the_head_of_its_band() {
        let mut before = rows(&["was", "a", "d", "b"]);
        before[0].head_of_line = Some(break_fix(9544));
        before[2].demand = 1;
        let facts = live(&["was", "a", "d", "b"]);
        let mut rows = before.clone();
        let step = plan_facts(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &HashSet::new(),
            &derived(counts(&[("d", 1)]), HashMap::new()),
            0,
        );
        assert_eq!(order(&rows), ["d", "was", "a", "b"]);
        assert_eq!(rows[1].head_of_line, None);
        assert!(step.changed);
    }

    #[test]
    fn parked_unknown_and_pinned_head_entries_keep_their_slots() {
        let mut before = rows(&["a", "pin", "unknown", "park", "b"]);
        before[2].head_of_line = Some(break_fix(3));
        before[3].parked = true;
        let facts = live(&["a", "pin", "park", "b"]);
        let mut rows = before.clone();
        let mut derived = derived(HashMap::new(), HashMap::new());
        derived.head = heads(&[("pin", break_fix(1)), ("park", break_fix(2))]);
        plan_facts(
            &mut rows,
            &before,
            &facts,
            &known(&facts),
            &HashMap::new(),
            &HashSet::from(["pin".to_string()]),
            &derived,
            0,
        );
        assert_eq!(order(&rows), ["a", "pin", "unknown", "park", "b"]);
        assert_eq!(rows[1].head_of_line, Some(break_fix(1)));
        assert_eq!(rows[2].head_of_line, Some(break_fix(3)));
        assert_eq!(rows[3].head_of_line, Some(break_fix(2)));
    }
}
