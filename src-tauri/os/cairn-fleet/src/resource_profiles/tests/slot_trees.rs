use super::*;

#[tokio::test]
async fn a_suites_tree_is_learned_at_its_slot_width() {
    use cairn_common::executor_protocol::{BuildJobs, ExecutionAllocation, NoCapReason};
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("slot-evidence.db").await);
    let suite = suite_key(
        "cairn",
        Some(&identity("rust-tests-w")),
        CellCommandClass::CargoTest,
    );
    let spark = context("bginf-sp1:bginf-sp1");
    let run = |jobs: u32, tree: u64, warmth: ExecutionWarmth| CellExecutionMeta {
        peak_rss_bytes: Some(tree),
        warmth: Some(warmth),
        allocation: Some(
            ExecutionAllocation::uncapped(jobs, NoCapReason::CapNotImplemented, None, 1)
                .with_build_jobs(BuildJobs::new(jobs)),
        ),
        ..completed(27 * GIB, 1)
    };
    let observe = |meta: CellExecutionMeta| {
        let db = db.clone();
        let suite = suite.clone();
        let spark = spark.clone();
        async move {
            observe_suite(
                db,
                suite.as_deref(),
                CellCommandClass::CargoTest,
                &spark,
                &meta,
                CompletionKind::Succeeded,
                MachineAdmission::default(),
                CompletedSource::default(),
            )
            .await;
        }
    };
    let learned = |machine: &str, width| {
        let db = db.clone();
        let suite = suite.clone();
        let context = context(machine);
        async move {
            resolve_process_demand(
                db,
                None,
                suite.as_deref(),
                CellCommandClass::CargoTest,
                None,
                &context,
            )
            .await
            .slot_tree_for(width)
        }
    };
    let slot = |jobs, tree_bytes| Some(SlotTree { jobs, tree_bytes });
    let warm = ExecutionWarmth::PreparedWarmSlot;
    observe(run(10, 20 * GIB, warm)).await;
    assert_eq!(
        learned("bginf-sp1:bginf-sp1", 10).await,
        None,
        "a warm run is never a width's first figure"
    );
    observe(run(10, 40 * GIB, ExecutionWarmth::Cold)).await;
    assert_eq!(learned("bginf-sp1:bginf-sp1", 10).await, slot(10, 40 * GIB));
    observe(run(10, 8 * GIB, warm)).await;
    assert_eq!(
        learned("bginf-sp1:bginf-sp1", 10).await,
        slot(10, 40 * GIB - 32 * GIB / 32),
        "a lighter run lowers it a thirty-second of the gap"
    );
    observe(run(10, 45 * GIB, warm)).await;
    assert_eq!(learned("bginf-sp1:bginf-sp1", 10).await, slot(10, 45 * GIB));
    observe(run(20, 30 * GIB, warm)).await;
    assert_eq!(
        learned("bginf-sp1:bginf-sp1", 10).await,
        slot(10, 45 * GIB),
        "a warm run at another width teaches nothing"
    );
    observe(run(20, 547 * GIB / 10, ExecutionWarmth::Cold)).await;
    assert_eq!(
        learned("bginf-sp1:bginf-sp1", 20).await,
        slot(20, 547 * GIB / 10)
    );
    assert_eq!(learned("bginf-sp1:bginf-sp1", 10).await, slot(10, 45 * GIB));
    assert_eq!(learned("fedora:fedora", 20).await, None);
}

#[test]
fn a_run_whose_caller_stated_its_admission_teaches_no_slot() {
    use cairn_common::executor_protocol::{
        BuildJobs, ExecutionAllocation, NoCapReason, StatedAdmission,
    };
    let stated = CellExecutionMeta {
        peak_rss_bytes: Some(15 * GIB),
        warmth: Some(ExecutionWarmth::Cold),
        allocation: Some(
            ExecutionAllocation::uncapped(20, NoCapReason::CapNotImplemented, None, 1)
                .with_build_jobs(BuildJobs {
                    caller_stated: Some(StatedAdmission {
                        class: Some(CellCommandClass::ReleaseBuild),
                        memory_bytes: Some(18 * GIB),
                        exclusive: true,
                    }),
                    ..BuildJobs::new(20)
                }),
        ),
        ..completed(15 * GIB, 1)
    };
    assert_eq!(slot_sample(&stated), None);
}

#[tokio::test]
async fn a_run_that_set_its_own_jobs_teaches_no_slot() {
    use cairn_common::executor_protocol::{BuildJobs, ExecutionAllocation, JobsSetBy, NoCapReason};
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("pinned-jobs.db").await);
    let suite = suite_key(
        "cairn",
        Some(&identity("rust-tests-p")),
        CellCommandClass::CargoTest,
    );
    let spark = context("bginf-sp1:bginf-sp1");
    let pinned = CellExecutionMeta {
        peak_rss_bytes: Some(28 * GIB),
        warmth: Some(ExecutionWarmth::Cold),
        allocation: Some(
            ExecutionAllocation::uncapped(20, NoCapReason::CapNotImplemented, None, 1)
                .with_build_jobs(BuildJobs {
                    command_sets_jobs: Some(JobsSetBy::Environment),
                    ..BuildJobs::new(20)
                }),
        ),
        ..completed(27 * GIB, 1)
    };
    assert_eq!(slot_sample(&pinned), None);
    observe_suite(
        db.clone(),
        suite.as_deref(),
        CellCommandClass::CargoTest,
        &spark,
        &pinned,
        CompletionKind::Succeeded,
        MachineAdmission::default(),
        CompletedSource::default(),
    )
    .await;
    let evidence = resolve_process_demand(
        db,
        None,
        suite.as_deref(),
        CellCommandClass::CargoTest,
        None,
        &spark,
    )
    .await;
    assert_eq!(evidence.slot_tree_for(20), None);
}

#[test]
fn a_compile_is_priced_once_at_its_slot_width() {
    let spark = context("bginf-sp1:bginf-sp1");
    let class_prior = ResourceReservation {
        memory_bytes: 2 * GIB,
        ..ResourceReservation::default()
    };
    let budget = 100 * GIB;
    let resolved = |tree_bytes| ResolvedResourceProfile {
        reservation: ResourceReservation {
            memory_bytes: 73 * GIB,
            measured_peak_bytes: Some(73 * GIB),
            cargo_worker_demand_bytes: None,
            source: ResourceReservationSource::Learned,
            ..ResourceReservation::default()
        },
        learned_estimate: None,
        rationale: profile_rationale(
            None,
            &spark,
            &class_prior,
            None,
            Some(ReservationFallback::FleetPrior),
        ),
        duration: unmeasured_duration(
            CellCommandClass::CargoTest,
            &spark,
            None,
            ExecutionWarmth::default(),
            DurationFallback::NoCommandIdentity,
        ),
        memory_fit: MemoryFit::Unknown,
        memory_fit_demand_bytes: None,
        memory_fit_floor_bytes: None,
        process_evidence: ProcessEvidence {
            slot_tree: Some(SlotTree {
                jobs: 10,
                tree_bytes,
            }),
            ..ProcessEvidence::default()
        },
    };
    for tree in [40 * GIB, 90 * GIB] {
        for floor in [None, Some(45 * GIB), Some(120 * GIB)] {
            let prepare = || {
                let mut profile = resolved(tree);
                profile.rationale.memory_kill = floor.map(|victim_resident_bytes| MemoryKill {
                    victim_resident_bytes,
                    killed_at_unix_ms: 1,
                    alone_on_machine_bytes: None,
                    event: None,
                });
                profile
            };
            let need = |reservation: &ResourceReservation| {
                cairn_common::executor_protocol::Need::of(
                    reservation,
                    CellCommandClass::CargoTest,
                    cairn_common::wire_vocabulary::CellAdmissionKind::Command,
                    false,
                    cairn_common::pipe_health::PipeFloorWork::Process,
                    true,
                    None,
                    cairn_common::executor_protocol::CompileSlots {
                        slots: 1,
                        width: 10,
                    },
                )
            };
            let mut baseline = prepare();
            baseline.charge_measured_peak(Some(budget), 10);
            let expected = serde_json::to_vec(&baseline.reservation).unwrap();
            let expected_need = need(&baseline.reservation);
            for label in [
                MemoryFit::Unknown,
                MemoryFit::of(Some(GIB), Some(budget)),
                MemoryFit::of(Some(200 * GIB), Some(budget)),
            ] {
                let mut profile = prepare();
                profile.memory_fit = label;
                let _ = profile.memory_fit.ceiling();
                profile.charge_measured_peak(Some(budget), 10);
                let _ = profile.memory_fit.ceiling();
                assert_eq!(
                    serde_json::to_vec(&profile.reservation).unwrap(),
                    expected,
                    "tree={tree}, floor={floor:?}, label={label:?}",
                );
                assert_eq!(need(&profile.reservation), expected_need);
            }
        }
    }
    let mut priced = resolved(40 * GIB);
    priced.charge_measured_peak(Some(budget), 10);
    assert_eq!(priced.reservation.memory_charge_bytes(), 40 * GIB);
    assert_eq!(
        priced.reservation.source,
        ResourceReservationSource::Learned
    );
    assert_eq!(
        priced.rationale.slot_price,
        Some(SlotPrice {
            jobs: 10,
            tree_bytes: 40 * GIB
        })
    );
    assert_eq!(priced.memory_fit, MemoryFit::Holds);
    let mut again = priced.clone();
    again.charge_measured_peak(Some(budget), 10);
    assert_eq!(again.reservation, priced.reservation);

    let mut stale = resolved(40 * GIB);
    stale.charge_measured_peak(Some(budget), 8);
    assert_eq!(
        stale.reservation.memory_charge_bytes(),
        73 * GIB,
        "a tree from another width is not this machine's figure now"
    );
    assert_eq!(stale.rationale.slot_price, None);

    let mut narrower = resolved(90 * GIB);
    narrower.process_evidence.slot_trees.insert(8, 45 * GIB);
    narrower.charge_measured_peak(Some(60 * GIB), 8);
    assert_eq!(narrower.reservation.memory_charge_bytes(), 45 * GIB);
    assert_eq!(narrower.memory_fit, MemoryFit::Holds);

    let mut retry = resolved(20 * GIB);
    let small_bound = 10 * GIB + 3 * GIB / 4;
    retry.process_evidence.representative_suite_process = Some(ProcessSample {
        name: "rustc".into(),
        bytes: 8 * GIB,
        observed_at_unix_ms: 2,
    });
    retry.charge_measured_peak(Some(small_bound), 1);
    assert!(retry.reservation.memory_charge_bytes() > small_bound);
    let mut declared = retry.clone();
    declared.reservation.source = ResourceReservationSource::Declared;
    declared.charge_narrow_remeasurement(Some(small_bound), 1, 8, 0);
    assert!(declared.reservation.memory_charge_bytes() > small_bound);
    let mut no_proof = retry.clone();
    no_proof.process_evidence.slot_tree = None;
    no_proof.charge_narrow_remeasurement(Some(small_bound), 1, 8, 0);
    assert!(no_proof.reservation.memory_charge_bytes() > small_bound);
    let mut floor = retry.clone();
    floor.charge_narrow_remeasurement(Some(small_bound), 1, 8, small_bound + 1);
    assert!(floor.reservation.memory_charge_bytes() > small_bound);
    retry.charge_narrow_remeasurement(Some(small_bound), 1, 8, 0);
    assert_eq!(
        retry.reservation.memory_charge_bytes(),
        with_headroom(8 * GIB)
    );
    assert_eq!(
        retry.reservation.source,
        ResourceReservationSource::Unmeasured
    );
    assert_eq!(retry.reservation.measured_peak_bytes, None);
    assert_eq!(retry.memory_fit, MemoryFit::Unknown);

    let mut killed = resolved(40 * GIB);
    killed.rationale.memory_kill = Some(MemoryKill {
        victim_resident_bytes: 45 * GIB,
        killed_at_unix_ms: 1,
        alone_on_machine_bytes: None,
        event: None,
    });
    killed.charge_measured_peak(Some(budget), 10);
    assert_eq!(killed.reservation.memory_bytes, 45 * GIB);
    assert_eq!(
        killed.reservation.source,
        ResourceReservationSource::Unmeasured
    );

    let mut whole = resolved(90 * GIB);
    whole.charge_measured_peak(Some(budget), 10);
    assert_eq!(whole.reservation.memory_bytes, 90 * GIB);
    assert_eq!(whole.reservation.memory_charge_bytes(), 90 * GIB);
    assert!(matches!(whole.memory_fit, MemoryFit::Exceeds(_)));

    let mut killed_large = resolved(40 * GIB);
    killed_large.rationale.memory_kill = Some(MemoryKill {
        victim_resident_bytes: 95 * GIB,
        killed_at_unix_ms: 1,
        alone_on_machine_bytes: None,
        event: None,
    });
    killed_large.charge_measured_peak(Some(budget), 10);
    assert_eq!(killed_large.reservation.memory_bytes, 95 * GIB);
}

#[test]
fn a_stated_reservation_is_charged_its_measured_process() {
    let spark = context("bginf-sp1:bginf-sp1");
    let stated = ResourceReservation {
        memory_bytes: 4 * GIB,
        source: ResourceReservationSource::Declared,
        ..ResourceReservation::default()
    };
    let resolved = |basis, test_phase| ResolvedResourceProfile {
        reservation: stated.clone(),
        learned_estimate: None,
        rationale: declared_rationale(&spark, stated.clone()),
        duration: unmeasured_duration(
            CellCommandClass::CargoTest,
            &spark,
            None,
            ExecutionWarmth::default(),
            DurationFallback::NoCommandIdentity,
        ),
        memory_fit: MemoryFit::Unknown,
        memory_fit_demand_bytes: None,
        memory_fit_floor_bytes: None,
        process_evidence: ProcessEvidence {
            demand: Some(ProcessDemand {
                peak_bytes: 23 * GIB,
                name: Some("rustc".into()),
                suite: None,
                measured_on: Some("refuge:refuge".into()),
                kills_here: None,
                basis,
            }),
            slot_tree: Some(SlotTree {
                jobs: 10,
                tree_bytes: 30 * GIB,
            }),
            test_phase,
            ..ProcessEvidence::default()
        },
    };
    let phase = TestPhaseEvidence {
        peak_bytes: GIB,
        bytes_per_concurrent_test: GIB / 8,
    };
    let mut measured = resolved(ProcessDemandBasis::ThisPlatform, Some(phase));
    measured.stamp_measured_peak(Some(100 * GIB), 10);
    assert_eq!(measured.reservation.memory_bytes, 4 * GIB);
    assert_eq!(
        measured.reservation.source,
        ResourceReservationSource::Declared
    );
    assert_eq!(measured.reservation.test_phase, None);
    assert_eq!(measured.rationale.slot_price, None);
    assert_eq!(measured.reservation.memory_charge_bytes(), 30 * GIB);

    let mut prior = resolved(
        ProcessDemandBasis::ClassPrior {
            platform: None,
            compiles: None,
        },
        None,
    );
    prior.stamp_measured_peak(Some(100 * GIB), 8);
    assert_eq!(prior.reservation.measured_peak_bytes, None);

    let mut higher = resolved(ProcessDemandBasis::ThisPlatform, None);
    higher.reservation.measured_peak_bytes = Some(80 * GIB);
    higher.stamp_measured_peak(Some(100 * GIB), 10);
    assert_eq!(higher.reservation.measured_peak_bytes, Some(80 * GIB));
}
