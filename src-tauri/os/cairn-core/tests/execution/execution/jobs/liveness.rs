use cairn_core::execution::jobs::liveness::{liveness, Liveness, ProcessReading, WorkObserver};

#[test]
fn a_process_outranks_a_run_row_and_a_live_row_alone_is_unknown() {
    let warm = ProcessReading::Warm { run_id: "r".into() };
    assert_eq!(
        liveness(&warm, Some(5)),
        Liveness::Alive { run_id: "r".into() }
    );
}

#[test]
fn a_launch_is_in_flight_while_claimed_or_admitted() {
    let observer = WorkObserver::launching(["claimed"]).with_admitted_runs(["queued-run"]);
    assert!(observer.launch_in_flight("claimed", &[]));
    assert!(observer.launch_in_flight("other", &[None, Some("queued-run")]));
    assert!(!observer.launch_in_flight("other", &[Some("old-run")]));
}

#[test]
fn a_turnless_job_is_placed_only_while_something_owns_its_way_to_a_launch() {
    let observer = WorkObserver::nothing().with_advancing_since_boot(["advancing"], 100);
    let placed = |status, claimed_at, launch_ended, execution, unstarted, began_at| {
        observer.placed_for_launch(
            status,
            claimed_at,
            launch_ended,
            execution,
            unstarted,
            began_at,
        )
    };
    assert!(placed("pending", None, false, "advancing", false, Some(1)));
    assert!(
        placed("pending", None, false, "idle", true, Some(150)),
        "started this boot, its first advance carried by this process"
    );
    assert!(
        !placed("pending", None, false, "idle", true, Some(50)),
        "started before this boot and never advanced"
    );
    assert!(
        !placed("pending", None, false, "idle", false, Some(150)),
        "a pending node behind predecessors that ran"
    );
    assert!(placed("running", Some(150), false, "idle", false, None));
    assert!(
        !placed("running", None, false, "advancing", true, Some(150)),
        "a claim with no recorded time is no evidence of a launch"
    );
    assert!(
        !placed("running", Some(50), false, "advancing", true, Some(150)),
        "a claim a predecessor host made never launches"
    );
    assert!(
        !placed("running", Some(150), true, "idle", true, Some(150)),
        "a launch that ended without a turn"
    );
    assert!(!placed(
        "blocked",
        None,
        false,
        "advancing",
        true,
        Some(150)
    ));
}
