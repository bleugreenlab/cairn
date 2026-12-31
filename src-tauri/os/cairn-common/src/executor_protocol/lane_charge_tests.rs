use super::*;

const GIB: u64 = 1 << 30;

fn lane() -> ResourceReservation {
    ResourceReservation {
        measured_peak_bytes: Some(31 * GIB),
        cargo_worker_demand_bytes: None,
        test_phase: Some(TestPhaseEvidence {
            peak_bytes: 4 * GIB,
            bytes_per_concurrent_test: GIB / 2,
        }),
        ..ResourceReservation::default()
    }
}

#[test]
fn a_lane_is_charged_by_the_phase_its_output_showed() {
    let testing = Some(LanePhase::Test {
        since_unix_ms: 0,
        tests: 1_000,
    });
    let eight = Some(BuildJobs::new(8));
    assert_eq!(
        lane_memory_charge(&lane(), Some(LanePhase::Compile), eight),
        (31 * GIB, Some(ChargedPhase::Compile))
    );
    assert_eq!(
        lane_memory_charge(&lane(), testing, eight),
        (5 * GIB, Some(ChargedPhase::Test { since_unix_ms: 0 }))
    );
    assert_eq!(
        lane_memory_charge(&lane(), testing, Some(BuildJobs::new(16))).0,
        10 * GIB
    );
    assert_eq!(
        lane_memory_charge(&lane(), testing, None).0,
        31 * GIB,
        "unknown threads are the tests themselves, capped at the whole charge"
    );
    let unmeasured = ResourceReservation {
        test_phase: None,
        ..lane()
    };
    assert_eq!(
        lane_memory_charge(&unmeasured, testing, eight),
        (
            31 * GIB,
            Some(ChargedPhase::TestUnmeasured { since_unix_ms: 0 })
        )
    );
    assert_eq!(lane_memory_charge(&lane(), None, eight), (31 * GIB, None));
}

fn sp1_lane() -> ResourceReservation {
    ResourceReservation {
        memory_bytes: 31 * GIB,
        source: ResourceReservationSource::Learned,
        test_phase: Some(TestPhaseEvidence {
            peak_bytes: 38 * GIB / 10,
            bytes_per_concurrent_test: 217 << 20,
        }),
        ..ResourceReservation::default()
    }
}

#[test]
fn tests_run_as_wide_as_the_compile_charge_holds_not_as_the_build_jobs() {
    let lane = sp1_lane();
    let narrow = BuildJobs {
        jobs: 1,
        ..BuildJobs::new(5)
    }
    .with_test_threads(&lane);
    assert_eq!((narrow.jobs, narrow.test_threads()), (1, 5));
    assert_eq!(narrow.shared_by(2).js_test_workers, Some(2));
    let legacy: BuildJobs = serde_json::from_str(r#"{"jobs":2,"cpuWidth":4}"#).unwrap();
    assert_eq!(legacy.js_test_workers, None);
    assert_eq!(
        serde_json::from_str::<BuildJobs>(&serde_json::to_string(&narrow).unwrap()).unwrap(),
        narrow
    );

    let unmeasured = ResourceReservation {
        test_phase: None,
        ..lane.clone()
    };
    let tied = BuildJobs { jobs: 1, ..narrow }.with_test_threads(&unmeasured);
    assert_eq!(tied.test_threads(), 1);

    let heavy = ResourceReservation {
        test_phase: Some(TestPhaseEvidence {
            peak_bytes: GIB,
            bytes_per_concurrent_test: 9 * GIB,
        }),
        ..lane.clone()
    };
    let held = BuildJobs { jobs: 1, ..narrow }.with_test_threads(&heavy);
    let compile = heavy.memory_charge_bytes();
    let threads = held.test_threads();
    let phase = heavy.test_phase.unwrap();
    assert!(threads < 5, "{threads}");
    assert!(phase.bytes_at(threads) <= compile);
    assert!(phase.bytes_at(threads + 1) > compile);

    let testing = Some(LanePhase::Test {
        since_unix_ms: 1,
        tests: 6_720,
    });
    let (charge, _) = lane_memory_charge(&lane, testing, Some(narrow));
    assert_eq!(charge, lane.test_phase_charge_bytes(5).unwrap());
    assert!(charge <= lane_memory_charge(&lane, Some(LanePhase::Compile), Some(narrow)).0);

    let older: BuildJobs =
        serde_json::from_value(serde_json::json!({ "jobs": 3, "cpuWidth": 8 })).unwrap();
    assert_eq!(older.test_threads(), 3);
    let wire: BuildJobs = serde_json::from_value(serde_json::to_value(narrow).unwrap()).unwrap();
    assert_eq!(wire, narrow);
}
