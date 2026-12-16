use super::*;

#[test]
fn every_outbox_kind_round_trips_and_landing_follow_ups_are_phased() {
    for kind in OutboxKind::ALL {
        assert_eq!(OutboxKind::parse(kind.as_str()), Some(kind));
    }
    assert_eq!(
        OutboxKind::ConfirmedEjection.as_str(),
        store::CONFIRMED_EJECTION
    );
    assert_eq!(OutboxKind::AbortBatch.as_str(), store::ABORT_BATCH);
    let phase = |kind: OutboxKind| kind.phase();
    assert!(phase(OutboxKind::Promote) < phase(OutboxKind::FollowBaseAdvance));
    assert!(phase(OutboxKind::FollowBaseAdvance) < phase(OutboxKind::AcceptedReceipt));
    assert_eq!(
        phase(OutboxKind::AcceptedReceipt),
        phase(OutboxKind::RiskOutcome)
    );
    assert_eq!(phase(OutboxKind::Notice), None);
}

#[test]
fn infrastructure_backoff_doubles_from_thirty_seconds_to_half_an_hour() {
    assert_eq!(infrastructure_backoff_ms(1), 30_000);
    assert_eq!(infrastructure_backoff_ms(2), 60_000);
    assert_eq!(infrastructure_backoff_ms(6), 960_000);
    assert_eq!(infrastructure_backoff_ms(7), 1_800_000);
    assert_eq!(infrastructure_backoff_ms(40), 1_800_000);
    assert_eq!(redelivery_ms(0), 10_000);
    assert_eq!(redelivery_ms(30), 3_600_000);
}

#[test]
fn a_zero_context_diff_yields_paths_and_new_side_hunks() {
    let diff = parse_diff(
        "diff --git a/src/a.rs b/src/a.rs\n\
         --- a/src/a.rs\n\
         +++ b/src/a.rs\n\
         @@ -3 +3,2 @@ fn f() {\n\
         -x\n+y\n+z\n\
         diff --git a/gone.rs b/gone.rs\n\
         --- a/gone.rs\n\
         +++ /dev/null\n\
         @@ -1,2 +0,0 @@\n",
    );
    assert_eq!(
        diff.paths.iter().map(String::as_str).collect::<Vec<_>>(),
        ["gone.rs", "src/a.rs"]
    );
    assert_eq!(
        diff.hunks,
        vec![Hunk {
            path: "src/a.rs".into(),
            start: 3,
            end: 4
        }]
    );
}

#[test]
fn a_failure_names_its_platform_lane_or_the_shared_one() {
    use crate::config::project_settings::MergeQueueLaneRole;
    let lane = |platform: Option<&str>| super::super::scope::ScopedLane {
        suite: "rust-tests".into(),
        role: MergeQueueLaneRole::Heavy,
        selection: None,
        platform: platform.map(str::to_string),
    };
    let named = LaneRef {
        suite: "rust-tests".into(),
        platform: "windows".into(),
    };
    assert!(lane_matches(&lane(None), &named));
    assert!(lane_matches(&lane(Some("windows")), &named));
    assert!(!lane_matches(&lane(Some("macos")), &named));
}
