use super::*;

const PARKED_AT: u64 = 1_792_403_280_000;
const HELD_BY_THE_BRAKE: &str = "declined by local (host pressure: cpu 97%)";

fn status_entry(state: &str) -> CheckStatusEntry {
    CheckStatusEntry {
        index: 0,
        name: "rust-fmt".into(),
        state: state.into(),
        annotation: None,
        cached: false,
        since_unix_ms: None,
    }
}

#[test]
fn lane_clocks_measure_each_lanes_queue_and_run() {
    let entry = |index, name: &str, state: &str, since, cached| CheckStatusEntry {
        index,
        name: name.into(),
        state: state.into(),
        annotation: None,
        cached,
        since_unix_ms: Some(since),
    };
    let mut dispatched = WaveProgress::default();
    dispatched.phases.dispatch_started_unix_ms = Some(1_000);
    let phase = CheckPhaseStatus::default();
    let started = wave_progress(
        &dispatched,
        &[
            entry(0, "slow", "running", 1_500, false),
            entry(1, "fast", "running", 1_200, false),
            entry(2, "reused", "passed", 1_000, true),
        ],
        &phase,
    );
    let one_answered = wave_progress(
        &started,
        &[
            entry(0, "slow", "running", 1_500, false),
            entry(1, "fast", "passed", 1_300, false),
            entry(2, "reused", "passed", 1_000, true),
        ],
        &phase,
    );

    assert_eq!(
        one_answered.phases.lane_timings(6_000),
        vec![
            LaneTiming {
                name: "fast",
                queue_ms: 200,
                exec_ms: 100,
            },
            LaneTiming {
                name: "slow",
                queue_ms: 500,
                exec_ms: 4_500,
            },
        ],
        "a lane still running is measured to now; a cached lane never ran"
    );
    assert!(one_answered.phases.admitted_unix_ms.is_some());
    assert_eq!(one_answered.phases.dispatch_started_unix_ms, Some(1_000));
}

#[test]
fn wave_progress_reads_the_stage_from_the_board() {
    let start = WaveProgress::default();
    let queued = wave_progress(
        &start,
        &[status_entry("pending")],
        &CheckPhaseStatus {
            since_unix_ms: Some(PARKED_AT),
            held_by: Some(HELD_BY_THE_BRAKE.into()),
            ..check_phase_status(
                Some("queued"),
                Some("queued"),
                Some(format!(
                    "a long forecast; parked since 09:48:00Z; {HELD_BY_THE_BRAKE}"
                )),
            )
        },
    );
    let undeclined = wave_progress(
        &start,
        &[status_entry("pending")],
        &check_phase_status(Some("queued"), Some("queued"), Some("the forecast".into())),
    );
    assert_eq!(undeclined.reason.as_deref(), Some("the forecast"));

    for phase in ["provisioning", "dispatching"] {
        let preparing = wave_progress(
            &start,
            &[status_entry("pending")],
            &check_phase_status(Some(phase), None, Some("resolving build slot".into())),
        );
        assert_eq!(preparing.stage, WaveStage::Preparing, "{phase}");
        assert_eq!(preparing.reason.as_deref(), Some("resolving build slot"));
    }

    let claimed = wave_progress(
        &queued,
        &[status_entry("pending")],
        &CheckPhaseStatus {
            executor: Some("bgsrv-mac".into()),
            since_unix_ms: Some(PARKED_AT + 9_000),
            ..check_phase_status(Some("running"), Some("running checks"), None)
        },
    );
    let started_unclaimed = wave_progress(
        &queued,
        &[status_entry("running")],
        &CheckPhaseStatus::default(),
    );
    assert_eq!(started_unclaimed.stage, WaveStage::Running);
    assert_eq!(started_unclaimed.executor, None);
    assert!(started_unclaimed.admitted);

    let reverifying = wave_progress(
        &claimed,
        &[status_entry("pending")],
        &check_phase_status(
            Some("provisioning"),
            None,
            Some("resolving build slot".into()),
        ),
    );
    let requeued = wave_progress(
        &reverifying,
        &[status_entry("pending")],
        &check_phase_status(Some("queued"), Some("queued"), None),
    );
    assert!(requeued.admitted);
}

#[test]
fn lane_status_board_keeps_each_requests_runner_and_recording_its_own() {
    let board = CheckStatusBoard::for_review_wave(
        ["linux-run", "mac-run", "waiting"].map(str::to_owned),
        |_| {},
    );
    let linux = board.for_lane(0);
    let mac = board.for_lane(1);
    board.for_lane(2);
    linux.show_phase(CheckPhaseStatus {
        phase: Some("running".into()),
        executor: Some("linux-box".into()),
        since_unix_ms: Some(100),
        ..Default::default()
    });
    mac.show_phase(CheckPhaseStatus {
        phase: Some("running".into()),
        executor: Some("mac-box".into()),
        since_unix_ms: Some(200),
        ..Default::default()
    });
    linux.transition(0, "running", None);
    mac.transition(1, "running", None);
    assert_eq!(
        grouped_lane_progress(&board, "waiting", None),
        Some(LaneProgress::Queued { behind: None }),
        "a lane of its own is never queued behind a sibling"
    );
    assert_eq!(board.executor(), None, "two requests on two machines");
    assert_eq!(linux.executor().as_deref(), Some("linux-box"));
    let since = board.snapshot()[0].since_unix_ms;
    linux.transition(0, "running", None);
    assert_eq!(board.snapshot()[0].since_unix_ms, since);
    assert_eq!(board.lane_phase("linux-run").since_unix_ms, Some(100));

    board.transition(0, "passed", None);
    assert_eq!(board.lane_phase("linux-run"), CheckPhaseStatus::default());
    assert_eq!(board.snapshot()[1].state, "running");
    assert_eq!(
        board.lane_phase("mac-run").executor.as_deref(),
        Some("mac-box")
    );
}

#[test]
fn a_queued_lane_renders_its_own_requests_hold_cause() {
    let board = CheckStatusBoard::for_review_wave(["busy", "held"].map(str::to_owned), |_| {});
    let busy = board.for_lane(0);
    let held = board.for_lane(1);
    busy.show_phase(CheckPhaseStatus {
        phase: Some("running".into()),
        executor: Some("busy-box".into()),
        ..Default::default()
    });
    busy.transition(0, "running", None);
    held.show_phase(CheckPhaseStatus {
        phase: Some("queued".into()),
        label: Some("waiting for macOS capacity".into()),
        diagnostic: Some("mac-box declined: memory pressure".into()),
        since_unix_ms: Some(7),
        ..Default::default()
    });
    let progress = grouped_lane_progress(&board, "held", None).unwrap();
    assert_eq!(
        progress,
        LaneProgress::Dispatching {
            dispatch_phase: "queued".into(),
            label: Some("waiting for macOS capacity".into()),
            diagnostic: Some("mac-box declined: memory pressure".into()),
            since_unix_ms: Some(7),
        }
    );
    assert_eq!(board.lane_phase("held").executor, None);
    let json = serde_json::to_value(progress).unwrap();
    assert_eq!(json["phase"], "dispatching");
    assert_eq!(json["dispatchPhase"], "queued");
    assert_eq!(json["sinceUnixMs"], 7);
}
