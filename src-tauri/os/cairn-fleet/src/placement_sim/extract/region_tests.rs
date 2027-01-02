use super::super::corpus::*;
use super::regions::{
    burst_windows, seeded_machine, split_bounds, split_windows, waiting_intervals,
};
use super::rows::{Historical, Row};
use serde_json::json;

fn history(id: &str, states: &[(&str, u64)], end: u64) -> Historical {
    let claim = states
        .iter()
        .rev()
        .find(|(state, _)| *state == "claimed")
        .map(|(_, at)| *at);
    let observed = states
        .iter()
        .find(|(state, _)| *state == "completed")
        .and_then(|(_, at)| claim.map(|start| at - start));
    let rows = states
        .iter()
        .enumerate()
        .map(|(sequence, (state, at))| Row {
            event: format!("{id}-{sequence}"),
            entry: id.into(),
            request: id.into(),
            project: "p".into(),
            state: (*state).into(),
            machine: Some("m01".into()),
            generation: 1,
            decline: None,
            constraints: String::new(),
            scoring: String::new(),
            horizon: 10_000_000,
            at: *at,
            sequence: sequence as u64,
            source_order: sequence as u64,
            attempt: id.into(),
        })
        .collect();
    let arrival:Arrival=serde_json::from_value(json!({
        "id":id,"at_ms":states[0].1,"queued_at_unix_ms":states[0].1,"request_origin":"no_join","waiting_since_ms":states[0].1,"horizon_ms":10000000,"reserve_from_ms":900000,"sequence":0,
        "priority":"reviewCheck","work_class":"reviewChecks","command_class":"cargoTest","admission_kind":"command","mobility":"spillEligible",
        "reservation":{"memoryBytes":1,"diskGrowthBytes":0,"concurrencyUnits":1},"learned_estimate":null,"process_evidence_by_machine":{},"requestedSelection":null,"hard_key_facts_by_machine":{},"standing":false,
        "project":"h:0000000000000000","repository":"h:0000000000000000","affinity":null,"selector":null,
        "pinned_machine":null,"home_machine":null,"required_peer_features":[],"verdict_platforms":[],
        "historical_machine":"m01","observed_duration_ms":observed,"historical_warm":false,"withdrawal_ms":null,"flags":[]
    })).unwrap();
    Historical {
        known_arrival: true,
        arrival,
        queued: states[0].1,
        claim,
        end,
        rows,
    }
}
#[test]
fn identity_and_temporal_edges_close_before_filter_or_split() {
    let linked = history(
        "linked",
        &[
            ("queued", 0),
            ("claimed", 1000),
            ("queued", 2_000_000),
            ("claimed", 2_040_000),
            ("completed", 2_050_000),
        ],
        2_050_000,
    );
    let inside = history(
        "inside",
        &[
            ("queued", 1_000_000),
            ("claimed", 1_001_000),
            ("completed", 1_002_000),
        ],
        1_002_000,
    );
    let later = history(
        "later",
        &[
            ("queued", 6_000_000),
            ("claimed", 6_040_000),
            ("completed", 6_050_000),
        ],
        6_050_000,
    );
    let regions = burst_windows(&[linked, inside, later]);
    assert_eq!(regions, vec![(0, 2_040_000), (6_000_000, 6_040_000)]);
    let (tuning, heldout) = split_windows(&regions).unwrap();
    assert_eq!(tuning.len(), 1);
    assert_eq!(heldout.len(), 1);
    let short_waits = history(
        "short",
        &[
            ("queued", 0),
            ("claimed", 1),
            ("queued", 2_000_000),
            ("claimed", 2_000_001),
            ("completed", 2_000_002),
        ],
        2_000_002,
    );
    assert!(waiting_intervals(&short_waits)
        .iter()
        .all(|(start, end)| end - start < 30_000));
}
#[test]
fn censored_known_arrival_extends_backward_instead_of_dropping_occupancy() {
    let censored = history("censored", &[("queued", 0), ("claimed", 1)], 5_000_000);
    let later = history(
        "later",
        &[
            ("queued", 1_000_000),
            ("claimed", 1_040_000),
            ("completed", 1_050_000),
        ],
        1_050_000,
    );
    assert_eq!(burst_windows(&[censored, later]), vec![(0, 1_040_000)]);
    let exclusions = Exclusions {
        retained_arrivals: 89,
        excluded_arrivals: 11,
        ..Default::default()
    };
    assert!(exclusions.require_freeze_coverage().is_err());
    let exclusions = Exclusions {
        retained_arrivals: 90,
        excluded_arrivals: 10,
        ..Default::default()
    };
    assert!(exclusions.require_freeze_coverage().is_ok());
}
const HOUR: u64 = PURGE_GAP_MS;
fn initial_only(end: u64) -> Historical {
    let mut resident = history("resident", &[("claimed", 1), ("completed", end)], end);
    resident.known_arrival = false;
    resident
}
fn waiting_region(id: &str, queued: u64) -> Historical {
    history(
        id,
        &[
            ("queued", queued),
            ("claimed", queued + 35_000),
            ("completed", queued + 40_000),
        ],
        queued + 40_000,
    )
}
#[test]
fn an_initial_only_resident_pushes_the_cut_past_its_end_or_refuses() {
    let resident = initial_only(4 * HOUR);
    let first = waiting_region("first", HOUR);
    let second = waiting_region("second", 3 * HOUR);
    assert_eq!(seeded_machine(&resident, HOUR), Some("m01"));
    assert_eq!(seeded_machine(&resident, 3 * HOUR), Some("m01"));
    let pair = [resident, first, second];
    let kept = burst_windows(&pair);
    assert_eq!(
        kept,
        vec![(HOUR, HOUR + 35_000), (3 * HOUR, 3 * HOUR + 35_000)]
    );
    assert_eq!(
        split_bounds(&pair, &kept),
        vec![(HOUR, 4 * HOUR), (3 * HOUR, 4 * HOUR)]
    );
    assert!(split_windows(&split_bounds(&pair, &kept))
        .unwrap_err()
        .contains("no one-hour purge gap"));
    for (third_start, legal) in [(5 * HOUR, true), (5 * HOUR - 1, false)] {
        let [resident, first, second] = pair.each_ref().map(history_clone);
        let third = waiting_region("third", third_start);
        let all = [resident, first, second, third];
        let kept = burst_windows(&all);
        let bounded = split_bounds(&all, &kept);
        match split_windows(&bounded) {
            Ok((tuning, heldout)) => {
                assert!(legal);
                assert_eq!(tuning.len(), 2);
                assert_eq!(bounded[1], (3 * HOUR, 4 * HOUR));
                assert_eq!(heldout, vec![(third_start, third_start + 40_000)]);
                assert_eq!(seeded_machine(&all[0], third_start), None);
            }
            Err(error) => {
                assert!(!legal);
                assert!(error.contains("no one-hour purge gap"));
            }
        }
    }
}
fn history_clone(h: &Historical) -> Historical {
    Historical {
        known_arrival: h.known_arrival,
        arrival: h.arrival.clone(),
        queued: h.queued,
        claim: h.claim,
        end: h.end,
        rows: h.rows.clone(),
    }
}
#[test]
fn an_unknown_end_resident_neither_seeds_nor_bounds() {
    let mut unknown = history("unknown", &[("claimed", 1)], 10 * HOUR);
    unknown.known_arrival = false;
    assert_eq!(unknown.arrival.observed_duration_ms, None);
    assert_eq!(seeded_machine(&unknown, HOUR), None);
    let region = waiting_region("region", HOUR);
    let both = [unknown, region];
    let kept = burst_windows(&both);
    assert_eq!(split_bounds(&both, &kept), vec![(HOUR, HOUR + 40_000)]);
}
