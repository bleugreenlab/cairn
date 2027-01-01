use super::settlement::*;
use super::*;

fn lane(name: &str, state: NodeCheckState) -> NodeCheckStatus {
    NodeCheckStatus {
        observation_id: None,
        citation: None,
        job_id: "job".to_string(),
        request_id: None,
        pin_bump_suite: None,
        name: name.to_string(),
        state,
        policy: "advisory".to_string(),
        when: "review".to_string(),
        cached: None,
        duration_ms: None,
        ran_at: None,
        passed: None,
        failed: None,
        skipped: None,
        deferred: None,
        parser: None,
        complete: None,
        selection: None,
        suite_failures: None,
        failure_names: Vec::new(),
        output_tail: None,
        failure_kind: None,
        suppressed_after: None,
        executor: None,
        notice: None,
        lint_findings: None,
        declared_unverified: None,
        unverified_reason: None,
        progress: None,
        base_attribution: None,
        failures_account_for_red: false,
        evidence: None,
        plan_audit_note: None,
    }
}

fn moving(settlement: &Settlement) -> &Moving {
    match settlement {
        Settlement::Moving(moving) => moving,
        Settlement::Settled { verdictless } => {
            panic!("expected a moving node, got settled with verdictless {verdictless:?}")
        }
    }
}

#[test]
fn a_running_lane_is_never_settled() {
    let statuses = [
        lane("migrations", NodeCheckState::Passed),
        lane("rust-fmt", NodeCheckState::Passed),
        lane("rust-lint", NodeCheckState::Running),
        lane("rust-tests", NodeCheckState::Running),
    ];
    let settlement = classify(&statuses, HeadTurn::Idle, true);
    assert_eq!(
        moving(&settlement).running,
        vec!["rust-lint".to_string(), "rust-tests".to_string()]
    );
}

#[test]
fn a_node_mid_turn_is_not_settled_even_when_every_lane_is_green() {
    let statuses = [
        lane("rust-tests", NodeCheckState::Passed),
        lane("typecheck", NodeCheckState::Passed),
    ];
    for turn in [HeadTurn::Live, HeadTurn::SelfSuspended] {
        let settlement = classify(&statuses, turn, false);
        assert!(
            moving(&settlement)
                .reason
                .contains("has not finished its turn"),
            "{turn:?} must read as unfinished work, got {settlement:?}"
        );
    }
    assert!(classify(&statuses, HeadTurn::Idle, false).is_settled());
}

#[test]
fn a_wave_in_flight_holds_pending_lanes_open() {
    let statuses = [lane("rust-tests", NodeCheckState::Pending)];
    let settlement = classify(&statuses, HeadTurn::Idle, true);
    assert_eq!(moving(&settlement).awaiting, vec!["rust-tests".to_string()]);
    assert!(
        moving(&settlement).only_awaiting_placement(),
        "an idle node whose only owed lanes are unstarted waits on placement alone"
    );
}

#[test]
fn only_unstarted_lanes_on_an_idle_node_read_as_awaiting_placement() {
    let executing = [
        lane("rust-tests", NodeCheckState::Running),
        lane("rust-lint", NodeCheckState::Pending),
    ];
    assert!(!moving(&classify(&executing, HeadTurn::Idle, true)).only_awaiting_placement());
    let pending = [lane("rust-tests", NodeCheckState::Pending)];
    assert!(!moving(&classify(&pending, HeadTurn::Live, true)).only_awaiting_placement());
}

#[test]
fn a_suite_that_has_returned_settles_while_the_rest_of_its_wave_runs() {
    let whole_node = [
        lane("rust-lint", NodeCheckState::Running),
        lane("rust-tests", NodeCheckState::Passed),
    ];
    assert!(
        !classify(&whole_node, HeadTurn::Idle, true).is_settled(),
        "the node as a whole is still moving"
    );

    let narrowed = [lane("rust-tests", NodeCheckState::Passed)];
    assert_eq!(
        classify(&narrowed, HeadTurn::Idle, true),
        Settlement::Settled {
            verdictless: Vec::new()
        },
        "a suite with a verdict must not be parked on unrelated lanes of its wave"
    );

    let not_yet = [lane("rust-tests", NodeCheckState::Pending)];
    assert!(!classify(&not_yet, HeadTurn::Idle, true).is_settled());
}

#[test]
fn a_lane_nothing_will_run_settles_as_verdictless() {
    let statuses = [
        lane("rust-tests", NodeCheckState::Passed),
        lane("rust-lint", NodeCheckState::Pending),
    ];
    assert_eq!(
        classify(&statuses, HeadTurn::Idle, false),
        Settlement::Settled {
            verdictless: vec!["rust-lint".to_string()]
        }
    );
}

fn snapshot(statuses: Vec<NodeCheckStatus>, turn: HeadTurn, in_flight: bool) -> ChecksSnapshot {
    let settlement = classify(&statuses, turn, in_flight);
    ChecksSnapshot {
        statuses,
        settlement,
        terminal_reason: None,
        wave_state: None,
        retired: None,
        platform_gaps: Vec::new(),
    }
}

#[test]
fn an_unverified_lane_line_says_unverified_once() {
    let mut lint = lane("rust-lint", NodeCheckState::Unverified);
    lint.unverified_reason = Some("no baseline for main tree abc".to_string());
    let plain = lane("rust-tests", NodeCheckState::Unverified);
    let snap = snapshot(vec![lint, plain], HeadTurn::Idle, false);
    let line = |status: &NodeCheckStatus| snap.lane_line(status, format_status_annotation(status));
    assert_eq!(
        line(&snap.statuses[0]),
        "- rust-lint: unverified \u{2014} no baseline for main tree abc"
    );
    assert_eq!(line(&snap.statuses[1]), "- rust-tests: unverified");
}

#[test]
fn an_attributed_lane_names_the_row_it_was_compared_against() {
    use crate::base_attribution::partition;
    use crate::base_attribution::tests::{failures, main_row};
    use crate::cadence_rows::BaseMatch;
    let base = "887889f3c6440000";
    let row = main_row(base, &[("a", "failed")]);
    let mut linux = lane("rust-tests", NodeCheckState::Failed);
    linux.base_attribution = Some(partition(
        base,
        "linux",
        "rust-tests",
        &failures(&["a"]),
        Ok(Some((&row, BaseMatch::Commit))),
    ));
    let mut macos = lane("frontend-tests", NodeCheckState::Failed);
    macos.base_attribution = Some(partition(
        base,
        "macos",
        "frontend-tests",
        &failures(&["a"]),
        Ok(None),
    ));
    let lines = snapshot(vec![linux, macos], HeadTurn::Idle, false)
        .lane_account(None)
        .lines;
    for expected in [
        "; against main `887889f3c644` on linux \
         (cairn://p/cairn/check-observations/e884003b): 1 red at base on linux",
        "; against base `887889f3c644` on macos, no qualifying row: 1 unknown at base \
         (no complete run at base on macos)",
    ] {
        assert!(
            lines.iter().any(|line| line.ends_with(expected)),
            "{expected}: {lines:?}"
        );
    }
}

#[test]
fn a_settled_verdictless_review_lane_owes_a_wave() {
    assert!(owes_a_review_wave(&snapshot(
        vec![
            lane("rust-tests", NodeCheckState::Passed),
            lane("rust-lint", NodeCheckState::Pending),
        ],
        HeadTurn::Idle,
        false,
    )));
}

#[test]
fn no_wave_is_owed_when_one_could_not_change_the_answer() {
    let mut write_lane = lane("rust-fmt", NodeCheckState::Pending);
    write_lane.when = "write".to_string();
    let cases = [
        snapshot(
            vec![lane("rust-tests", NodeCheckState::Failed)],
            HeadTurn::Idle,
            false,
        ),
        snapshot(
            vec![lane("rust-tests", NodeCheckState::Passed), write_lane],
            HeadTurn::Idle,
            false,
        ),
        snapshot(
            vec![lane("rust-tests", NodeCheckState::Pending)],
            HeadTurn::Idle,
            true,
        ),
        snapshot(
            vec![lane("rust-tests", NodeCheckState::Pending)],
            HeadTurn::Live,
            false,
        ),
    ];
    for case in &cases {
        assert!(!owes_a_review_wave(case), "{:?}", case.settlement);
    }

    let mut retired = snapshot(
        vec![lane("rust-tests", NodeCheckState::Pending)],
        HeadTurn::Idle,
        false,
    );
    retired.retired = Some(Retirement {
        outcome: "merged".to_string(),
        head: Some("abc".to_string()),
    });
    assert!(!owes_a_review_wave(&retired));
}

#[test]
fn a_node_retired_with_no_lanes_on_record_is_incomplete_not_passed() {
    let mut snapshot = snapshot(Vec::new(), HeadTurn::Idle, false);
    assert_eq!(snapshot.verdict(), "passed");
    snapshot.retired = Some(Retirement {
        outcome: "merged".to_string(),
        head: None,
    });
    assert_eq!(snapshot.verdict(), "incomplete");
}

#[test]
fn a_not_applicable_lane_settles_without_counting_as_verdictless() {
    let statuses = [
        lane("rust-tests", NodeCheckState::Passed),
        lane("frontend-tests", NodeCheckState::NotApplicable),
    ];
    assert_eq!(
        classify(&statuses, HeadTurn::Idle, false),
        Settlement::Settled {
            verdictless: Vec::new()
        }
    );
}

#[test]
fn verdict_separates_incomplete_from_passed_and_failed() {
    let snapshot = |statuses: Vec<NodeCheckStatus>| {
        let settlement = classify(&statuses, HeadTurn::Idle, false);
        ChecksSnapshot {
            statuses,
            settlement,
            terminal_reason: None,
            wave_state: None,
            retired: None,
            platform_gaps: Vec::new(),
        }
    };
    assert_eq!(
        snapshot(vec![lane("a", NodeCheckState::Passed)]).verdict(),
        "passed"
    );
    assert_eq!(
        snapshot(vec![
            lane("a", NodeCheckState::Passed),
            lane("b", NodeCheckState::Failed)
        ])
        .verdict(),
        "failed"
    );
    assert_eq!(
        snapshot(vec![
            lane("a", NodeCheckState::Passed),
            lane("b", NodeCheckState::Pending)
        ])
        .verdict(),
        "incomplete"
    );
    assert_eq!(
        snapshot(vec![
            lane("a", NodeCheckState::Failed),
            lane("b", NodeCheckState::Pending)
        ])
        .verdict(),
        "failed"
    );
    assert_eq!(
        snapshot(vec![lane("a", NodeCheckState::NotApplicable)]).verdict(),
        "not_applicable"
    );
    assert_eq!(
        snapshot(vec![
            lane("a", NodeCheckState::Passed),
            lane("b", NodeCheckState::NotApplicable)
        ])
        .verdict(),
        "passed"
    );
    assert_eq!(
        snapshot(vec![lane("landing-compile", NodeCheckState::Unsupported)]).verdict(),
        "not_applicable"
    );
    assert_eq!(
        snapshot(vec![
            lane("a", NodeCheckState::Passed),
            lane("landing-compile", NodeCheckState::Unsupported)
        ])
        .verdict(),
        "passed"
    );
}

fn submission_lane(
    when: &str,
    state: NodeCheckState,
    progress: Option<LaneProgress>,
    notice: Option<&str>,
) -> NodeCheckStatus {
    NodeCheckStatus {
        when: when.to_string(),
        progress,
        notice: notice.map(str::to_string),
        ..lane("heavy", state)
    }
}

#[test]
fn an_open_submission_lane_holds_settlement_and_is_never_not_applicable() {
    for when in ["handoff", "batch"] {
        for (state, progress, counted, unplaced) in [
            (
                NodeCheckState::Pending,
                LaneProgress::Queued { behind: None },
                "1 passed, 1 no verdict",
                true,
            ),
            (
                NodeCheckState::Running,
                LaneProgress::Running {
                    since_unix_ms: None,
                },
                "1 passed, 1 running",
                false,
            ),
        ] {
            let open = submission_lane(when, state, Some(progress), Some("its lane is open"));
            let snap = snapshot(
                vec![lane("api", NodeCheckState::Passed), open],
                HeadTurn::Idle,
                false,
            );
            assert_eq!(
                moving(&snap.settlement).only_awaiting_placement(),
                unplaced,
                "{when} {state:?}"
            );
            assert!(snap.has_open_requested_lanes());
            assert_eq!(snap.verdict(), "moving", "{when} {state:?}");
            assert_eq!(snap.tally(), counted, "{when} {state:?}");
            let lines = snap.lane_account(None).lines.join("\n");
            assert!(lines.contains("its lane is open"), "{lines}");
            assert!(!lines.contains("not applicable"), "{lines}");
        }
    }
}

#[test]
fn a_submission_lane_that_ended_without_a_verdict_is_incomplete_and_nothing_still_owes_it() {
    for when in ["handoff", "batch"] {
        let ended = || {
            submission_lane(
                when,
                NodeCheckState::Pending,
                None,
                Some("lost, no verdict: the machine went away"),
            )
        };
        for in_flight in [false, true] {
            let snap = snapshot(
                vec![lane("api", NodeCheckState::Passed), ended()],
                HeadTurn::Idle,
                in_flight,
            );
            assert_eq!(
                snap.settlement,
                Settlement::Settled {
                    verdictless: vec!["heavy".to_string()]
                },
                "no wave runs a {when} lane, in flight or not"
            );
            assert_eq!(snap.verdict(), "incomplete");
            assert_eq!(snap.tally(), "1 passed, 1 no verdict");
            assert!(snap.no_wave_owes_a_verdict());
            assert!(!owes_a_review_wave(&snap));
            let lines = snap.lane_account(None).lines.join("\n");
            assert!(lines.contains("the machine went away"), "{lines}");
            assert!(!lines.contains("not applicable"), "{lines}");
        }

        let mixed = snapshot(
            vec![lane("api", NodeCheckState::Pending), ended()],
            HeadTurn::Idle,
            false,
        );
        assert_eq!(mixed.wave_verdictless(), vec!["api".to_string()]);
        assert!(!mixed.no_wave_owes_a_verdict());
    }
}

#[test]
fn an_unfiled_or_excluded_submission_lane_still_settles_as_not_applicable() {
    for when in ["handoff", "batch"] {
        for notice in [None, Some("runs at handoff")] {
            let snap = snapshot(
                vec![
                    lane("api", NodeCheckState::Passed),
                    submission_lane(when, NodeCheckState::NotApplicable, None, notice),
                ],
                HeadTurn::Idle,
                false,
            );
            assert_eq!(snap.verdict(), "passed");
            assert_eq!(snap.tally(), "1 passed, 1 not applicable");
            let lines = snap.lane_account(None).lines;
            assert!(
                lines
                    .iter()
                    .any(|line| line.starts_with("- heavy [not applicable]")),
                "{lines:?}"
            );
        }
    }
}
