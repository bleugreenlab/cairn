use super::*;

#[tokio::test]
async fn a_near_machine_total_memory_peak_is_quarantined_with_a_labeled_prior() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let db = Arc::new(
        cairn_core_base::storage::migrated_test_db("resource-profile-memory-quarantine.db").await,
    );
    let identity = CommandResourceIdentity {
        version: 1,
        key: "check:rust".into(),
        suite: None,
    };
    let context = ProfileContext {
        executor_class: "device:executor".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        toolchain_fingerprint: "rust".into(),
    };
    for finished in 1..=MIN_CONFIDENT_SAMPLES {
        update_profile(
            db.clone(),
            &identity,
            &context,
            finished,
            Some(99 * GIB),
            Some(GIB),
            Some(1_000),
        )
        .await
        .unwrap();
    }
    let prior = ResourceReservation {
        stated: None,
        memory_bytes: 2 * GIB,
        disk_growth_bytes: 4 * GIB,
        concurrency_units: 1,
        source: ResourceReservationSource::Unmeasured,
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    };
    let resolved = resolve_reservation(
        db,
        Some(&identity),
        &context,
        prior.clone(),
        Some(100 * GIB),
        test_duration_context(),
    )
    .await;

    assert_eq!(resolved.reservation.memory_bytes, prior.memory_bytes);
    assert_eq!(
        resolved.rationale.fallback,
        Some(ReservationFallback::MemoryObservationQuarantined)
    );
    assert_eq!(resolved.rationale.upper_peak_rss_bytes, Some(99 * GIB));
}

const SPECIMEN_CAP: u64 = 8_282_086_656;

async fn ceiling_for_local_peak(name: &str, samples: u64, peak: u64) -> ResolvedResourceProfile {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
    let identity = CommandResourceIdentity {
        version: 1,
        key: "test:rust".into(),
        suite: None,
    };
    let context = ProfileContext {
        executor_class: "bgsrv-ub:bgsrv-ub".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        toolchain_fingerprint: "rust".into(),
    };
    for finished in 1..=samples {
        update_profile(
            db.clone(),
            &identity,
            &context,
            finished,
            Some(peak),
            Some(GIB),
            Some(1_000),
        )
        .await
        .unwrap();
    }
    resolve_reservation(
        db,
        Some(&identity),
        &context,
        cold_start_prior(
            CellCommandClass::CargoTest,
            &crate::reservation_plan::PricingFacts::from(&capabilities()),
        ),
        Some(SPECIMEN_BUDGET),
        test_duration_context(),
    )
    .await
}

#[tokio::test]
async fn a_measured_demand_above_the_cap_is_stated_and_charged_whole() {
    let peak = 8 * GIB;
    let resolved = ceiling_for_local_peak(
        "resource-profile-ceiling-measured.db",
        MIN_CONFIDENT_SAMPLES,
        peak,
    )
    .await;
    assert_eq!(resolved.reservation.memory_bytes, with_headroom(peak));
    assert!(resolved.reservation.memory_bytes > SPECIMEN_CAP);
    assert_eq!(
        resolved.memory_fit,
        MemoryFit::Exceeds(MemoryCeiling {
            estimate_bytes: with_headroom(peak),
            ceiling_bytes: SPECIMEN_CAP,
            killed_here: None,
        })
    );

    let near = 8 * GIB + GIB / 2;
    let resolved = ceiling_for_local_peak(
        "resource-profile-ceiling-near-budget.db",
        MIN_CONFIDENT_SAMPLES,
        near,
    )
    .await;
    assert_eq!(resolved.reservation.memory_bytes, SPECIMEN_BUDGET);
    assert_eq!(resolved.reservation.memory_charge_bytes(), SPECIMEN_BUDGET);
}

#[tokio::test]
async fn a_number_the_prior_set_is_not_a_ceiling() {
    let unmeasured = ceiling_for_local_peak("resource-profile-ceiling-prior.db", 0, GIB).await;
    assert_eq!(
        unmeasured.rationale.fallback,
        Some(ReservationFallback::NoProfileRecorded)
    );
    assert_eq!(unmeasured.memory_fit, MemoryFit::Unknown);

    let thin_and_small =
        ceiling_for_local_peak("resource-profile-ceiling-thin.db", 1, 512 * 1024 * 1024).await;
    assert_eq!(
        thin_and_small.reservation.memory_bytes,
        cold_start_prior(
            CellCommandClass::CargoTest,
            &crate::reservation_plan::PricingFacts::from(&capabilities())
        )
        .memory_bytes
    );
    assert_eq!(
        thin_and_small.memory_fit,
        MemoryFit::Holds,
        "a measured peak under the cap is evidence the machine can hold it"
    );
}

#[tokio::test]
async fn a_borrowed_tree_peak_prices_the_work_and_never_decides_its_fit() {
    let db = Arc::new(
        cairn_core_base::storage::migrated_test_db("resource-profile-ceiling-borrowed.db").await,
    );
    let identity = CommandResourceIdentity {
        version: 1,
        key: "test:rust".into(),
        suite: None,
    };
    let context = |executor_class: &str| ProfileContext {
        executor_class: executor_class.into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        toolchain_fingerprint: "rust".into(),
    };
    for elsewhere in ["bbs:bbs", "fedora:fedora"] {
        for finished in 1..=MIN_CONFIDENT_SAMPLES {
            update_profile(
                db.clone(),
                &identity,
                &context(elsewhere),
                finished,
                Some(8 * GIB),
                Some(GIB),
                Some(1_000),
            )
            .await
            .unwrap();
        }
    }
    let resolved = resolve_reservation(
        db,
        Some(&identity),
        &context("bgsrv-ub:bgsrv-ub"),
        cold_start_prior(
            CellCommandClass::CargoTest,
            &crate::reservation_plan::PricingFacts::from(&capabilities()),
        ),
        Some(SPECIMEN_BUDGET),
        test_duration_context(),
    )
    .await;
    assert_eq!(resolved.reservation.memory_bytes, SPECIMEN_CAP);
    assert_eq!(resolved.memory_fit, MemoryFit::Unknown);
    assert_eq!(
        resolved.reservation.measured_peak_bytes, None,
        "a borrowed tree peak is another machine's width, not a measured peak here"
    );
}

fn process_demand(peak_bytes: u64, basis: ProcessDemandBasis) -> ProcessEvidence {
    ProcessEvidence {
        demand: Some(ProcessDemand {
            peak_bytes,
            name: Some("rustc".into()),
            suite: None,
            measured_on: None,
            kills_here: None,
            basis,
        }),
        ..ProcessEvidence::default()
    }
}

#[test]
fn the_measured_peak_is_the_larger_measurement_and_never_a_prior() {
    let here = process_demand(9 * GIB, ProcessDemandBasis::ThisPlatform);
    assert_eq!(
        measured_peak_bytes(Some(4 * GIB), &here, None),
        Some(with_headroom(9 * GIB))
    );
    assert_eq!(
        measured_peak_bytes(Some(20 * GIB), &here, None),
        Some(20 * GIB)
    );
    assert_eq!(
        measured_peak_bytes(None, &here, None),
        Some(with_headroom(9 * GIB)),
        "a quarantined or borrowed tree peak leaves the largest process standing"
    );
    let elsewhere = process_demand(
        9 * GIB,
        ProcessDemandBasis::OtherPlatform {
            platform: "aarch64".into(),
        },
    );
    assert_eq!(
        measured_peak_bytes(None, &elsewhere, None),
        Some(with_headroom(9 * GIB))
    );
    let prior = process_demand(
        9 * GIB,
        ProcessDemandBasis::ClassPrior {
            platform: None,
            compiles: None,
        },
    );
    assert_eq!(measured_peak_bytes(None, &prior, None), None);
    assert_eq!(
        measured_peak_bytes(None, &ProcessEvidence::default(), None),
        None
    );
}

#[test]
fn headroom_stops_at_the_budget_and_the_measurement_never_does() {
    let budget = 10 * GIB;
    assert_eq!(
        charged_measurement(7 * GIB, Some(budget)),
        with_headroom(7 * GIB),
        "8.75 GiB is above the 7.5 GiB share and under the budget: charged as measured"
    );
    assert!(charged_measurement(7 * GIB, Some(budget)) > memory_reservation_cap(budget));
    assert_eq!(charged_measurement(9 * GIB, Some(budget)), budget);
    assert_eq!(charged_measurement(budget, Some(budget)), budget);
    assert_eq!(
        charged_measurement(budget + 1, Some(budget)),
        with_headroom(budget + 1),
        "a measurement past the budget keeps its headroom"
    );
    assert_eq!(charged_measurement(9 * GIB, None), with_headroom(9 * GIB));
}

#[tokio::test]
async fn a_stamped_peak_is_charged_whole() {
    let mut resolved = ceiling_for_local_peak(
        "resource-profile-stamped-peak-cap.db",
        MIN_CONFIDENT_SAMPLES,
        GIB,
    )
    .await;
    let borrowed = process_demand(
        30 * GIB,
        ProcessDemandBasis::OtherPlatform {
            platform: "linux".into(),
        },
    );
    resolved.process_evidence = borrowed.clone();
    resolved.reservation.measured_peak_bytes = None;
    let mut unsized_machine = resolved.clone();
    resolved.charge_measured_peak(Some(SPECIMEN_BUDGET), 8);
    assert_eq!(
        resolved.reservation.measured_peak_bytes,
        Some(with_headroom(30 * GIB))
    );
    assert!(resolved.reservation.memory_charge_bytes() > SPECIMEN_BUDGET);
    unsized_machine.charge_measured_peak(None, 8);
    assert_eq!(
        unsized_machine.reservation.measured_peak_bytes,
        measured_peak_bytes(None, &borrowed, None)
    );
}

#[tokio::test]
async fn a_quarantined_machine_is_not_judged_by_the_fleets_tree_total() {
    let db = Arc::new(
        cairn_core_base::storage::migrated_test_db("resource-profile-quarantined-borrows.db").await,
    );
    let identity = CommandResourceIdentity {
        version: 1,
        key: "test:rust".into(),
        suite: None,
    };
    let context = |executor_class: &str| ProfileContext {
        executor_class: executor_class.into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        toolchain_fingerprint: "rust".into(),
    };
    for (executor_class, peak) in [
        ("bbs:bbs", 22 * GIB),
        ("fedora:fedora", 22 * GIB),
        ("bgsrv-ub:bgsrv-ub", SPECIMEN_BUDGET),
    ] {
        for finished in 1..=MIN_CONFIDENT_SAMPLES {
            update_profile(
                db.clone(),
                &identity,
                &context(executor_class),
                finished,
                Some(peak),
                Some(GIB),
                Some(1_000),
            )
            .await
            .unwrap();
        }
    }
    let resolved = resolve_reservation(
        db,
        Some(&identity),
        &context("bgsrv-ub:bgsrv-ub"),
        cold_start_prior(
            CellCommandClass::CargoTest,
            &crate::reservation_plan::PricingFacts::from(&capabilities()),
        ),
        Some(SPECIMEN_BUDGET),
        test_duration_context(),
    )
    .await;
    assert_eq!(
        resolved.rationale.fallback,
        Some(ReservationFallback::MemoryObservationQuarantined),
        "its own peak is still not a demand"
    );
    assert_eq!(resolved.memory_fit, MemoryFit::Unknown);
}
