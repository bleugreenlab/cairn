use super::*;

#[test]
fn a_prior_never_exceeds_what_the_machine_has() {
    let small = ExecutorCapabilities {
        memory_budget_bytes: Some(256 * 1024 * 1024),
        disk_budget_bytes: Some(512 * 1024 * 1024),
        ..capabilities()
    };
    let prior = cold_start_prior(
        CellCommandClass::CargoTest,
        &crate::reservation_plan::PricingFacts::from(&small),
    );
    assert_eq!(prior.memory_bytes, 192 * 1024 * 1024);
    assert_eq!(prior.disk_growth_bytes, 512 * 1024 * 1024);
}

#[tokio::test]
async fn a_cold_start_names_which_kind_of_nothing_it_found() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("resource-profile-rationale.db").await);
    let context = ProfileContext {
        executor_class: "device:executor".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        toolchain_fingerprint: "rust".into(),
    };
    let prior = cold_start_prior(
        CellCommandClass::CargoClippy,
        &crate::reservation_plan::PricingFacts::from(&capabilities()),
    );

    let anonymous = resolve_reservation(
        db.clone(),
        None,
        &context,
        prior.clone(),
        None,
        test_duration_context(),
    )
    .await;
    assert_eq!(
        anonymous.rationale.fallback,
        Some(ReservationFallback::NoCommandIdentity)
    );
    assert_eq!(anonymous.reservation, prior);

    let identity = CommandResourceIdentity {
        version: 1,
        key: "check:rust".into(),
        suite: None,
    };
    let unseen = resolve_reservation(
        db.clone(),
        Some(&identity),
        &context,
        prior.clone(),
        None,
        test_duration_context(),
    )
    .await;
    assert_eq!(
        unseen.rationale.fallback,
        Some(ReservationFallback::NoProfileRecorded)
    );
    assert_eq!(unseen.rationale.profile_key.as_deref(), Some("check:rust"));

    update_profile(
        db.clone(),
        &identity,
        &context,
        10,
        Some(100),
        Some(200),
        Some(30),
    )
    .await
    .unwrap();
    let thin = resolve_reservation(
        db,
        Some(&identity),
        &context,
        prior.clone(),
        None,
        test_duration_context(),
    )
    .await;
    assert_eq!(
        thin.rationale.fallback,
        Some(ReservationFallback::BelowConfidenceFloor),
        "one observation cannot displace the prior, and the record says why"
    );
    assert_eq!(thin.rationale.sample_count, 1);
    assert_eq!(thin.reservation.memory_bytes, prior.memory_bytes);
}

#[tokio::test]
async fn a_profile_learned_on_one_platform_does_not_answer_for_another() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("resource-profile-context.db").await);
    let identity = CommandResourceIdentity {
        version: 1,
        key: "check:rust".into(),
        suite: None,
    };
    let linux = ProfileContext {
        executor_class: "device:executor".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        toolchain_fingerprint: "rust".into(),
    };
    let macos = ProfileContext {
        os: "macos".into(),
        arch: "aarch64".into(),
        ..linux.clone()
    };
    for _ in 0..6 {
        update_profile(
            db.clone(),
            &identity,
            &linux,
            10,
            Some(100),
            Some(200),
            Some(30),
        )
        .await
        .unwrap();
    }
    assert!(load_profile(db.clone(), &identity, &linux)
        .await
        .unwrap()
        .is_some());
    assert!(
        load_profile(db, &identity, &macos).await.unwrap().is_none(),
        "an arm64 macOS host has learned nothing from an x86 Linux run"
    );
}

#[test]
fn no_amount_of_evidence_can_make_concurrency_a_learned_number() {
    for concurrency_units in [1, 16] {
        let prior = ResourceReservation {
            stated: None,
            memory_bytes: 100,
            disk_growth_bytes: 200,
            concurrency_units,
            source: ResourceReservationSource::Unmeasured,
            measured_peak_bytes: None,
            cargo_worker_demand_bytes: None,
            test_phase: None,
            admission: Default::default(),
        };
        for sample_count in [1, MIN_CONFIDENT_SAMPLES] {
            let reservation = reservation_for_profile(
                &ResourceProfile {
                    sample_count,
                    upper_peak_rss_bytes: Some(10_000),
                    upper_disk_delta_bytes: Some(20_000),
                    upper_duration_ms: Some(480_000),
                    memory_kill: None,
                },
                prior.clone(),
                None,
                false,
            );
            assert_eq!(
                reservation.concurrency_units, concurrency_units,
                "{sample_count} observations must not restate the caller's lane demand"
            );
        }
    }
}

#[test]
fn a_thin_profile_uses_raw_high_water_without_headroom() {
    let prior = ResourceReservation {
        stated: None,
        memory_bytes: 100,
        disk_growth_bytes: 200,
        concurrency_units: 1,
        source: ResourceReservationSource::Unmeasured,
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    };
    for sample_count in 0..MIN_CONFIDENT_SAMPLES {
        let smaller = reservation_for_profile(
            &ResourceProfile {
                sample_count,
                upper_peak_rss_bytes: Some(1),
                upper_disk_delta_bytes: Some(2),
                upper_duration_ms: Some(3),
                memory_kill: None,
            },
            prior.clone(),
            None,
            false,
        );
        assert_eq!(smaller.memory_bytes, prior.memory_bytes);
        assert_eq!(smaller.disk_growth_bytes, prior.disk_growth_bytes);

        let larger = reservation_for_profile(
            &ResourceProfile {
                sample_count,
                upper_peak_rss_bytes: Some(1_000),
                upper_disk_delta_bytes: Some(2_000),
                upper_duration_ms: Some(3),
                memory_kill: None,
            },
            prior.clone(),
            None,
            false,
        );
        assert_eq!(larger.memory_bytes, 1_000);
        assert_eq!(larger.disk_growth_bytes, 2_000);
    }
}

#[test]
fn confident_profile_has_explicit_headroom() {
    let reservation = reservation_for_profile(
        &ResourceProfile {
            sample_count: 5,
            upper_peak_rss_bytes: Some(100),
            upper_disk_delta_bytes: Some(200),
            upper_duration_ms: Some(300),
            memory_kill: None,
        },
        ResourceReservation::default(),
        None,
        false,
    );
    assert_eq!(reservation.disk_growth_bytes, 250);
}

fn class_prior() -> ResourceReservation {
    ResourceReservation {
        stated: None,
        memory_bytes: 2 * GIB,
        disk_growth_bytes: 4 * GIB,
        concurrency_units: 1,
        source: ResourceReservationSource::Unmeasured,
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    }
}

#[test]
fn a_fleet_prior_takes_the_median_of_other_machines_high_water_marks() {
    let evidence = FleetEvidence {
        peaks: vec![11 * GIB, 13 * GIB, 15 * GIB, 15 * GIB, 64 * GIB],
        disks: vec![4 * GIB, 8 * GIB, 12 * GIB],
    };
    let borrowed = fleet_prior(&evidence, &class_prior(), Some(103 * GIB))
        .expect("three machines past the confidence floor is evidence");
    assert_eq!(borrowed.disk_growth_bytes, with_headroom(8 * GIB));
    assert_eq!(borrowed.concurrency_units, class_prior().concurrency_units);
}

#[test]
fn a_fleet_prior_never_lowers_the_class_floor() {
    let evidence = FleetEvidence {
        peaks: vec![100 * 1024 * 1024, 120 * 1024 * 1024],
        disks: Vec::new(),
    };
    assert_eq!(fleet_prior(&evidence, &class_prior(), None), None);
}

#[test]
fn a_borrowed_peak_that_would_consume_this_machine_is_refused() {
    let evidence = FleetEvidence {
        peaks: vec![60 * GIB],
        disks: Vec::new(),
    };
    let roomy = fleet_prior(&evidence, &class_prior(), Some(103 * GIB))
        .expect("a machine with room for it can hold this prior");
    assert_eq!(roomy.memory_bytes, with_headroom(60 * GIB));
    assert_eq!(
        fleet_prior(&evidence, &class_prior(), Some(64 * GIB)),
        None,
        "a prior that would take nine tenths of the host is not this host's prior"
    );
}

#[tokio::test]
async fn a_cold_machine_borrows_the_fleets_evidence_without_calling_it_measured() {
    let db = Arc::new(
        cairn_core_base::storage::migrated_test_db("resource-profile-fleet-prior.db").await,
    );
    let identity = CommandResourceIdentity {
        version: 1,
        key: "test:rust".into(),
        suite: None,
    };
    let context = |executor_class: &str, os: &str, arch: &str| ProfileContext {
        executor_class: executor_class.into(),
        os: os.into(),
        arch: arch.into(),
        toolchain_fingerprint: "rust".into(),
    };
    let sp1 = context("sp1:sp1", "linux", "aarch64");
    for (elsewhere, peak) in [
        (context("local:colocated", "macos", "aarch64"), 11 * GIB),
        (context("bbs:bbs", "linux", "x86_64"), 15 * GIB),
        (context("fedora:fedora", "linux", "x86_64"), 13 * GIB),
    ] {
        for _ in 0..MIN_CONFIDENT_SAMPLES {
            update_profile(
                db.clone(),
                &identity,
                &elsewhere,
                10,
                Some(peak),
                Some(4 * GIB),
                Some(300_000),
            )
            .await
            .unwrap();
        }
    }

    let prior = cold_start_prior(
        CellCommandClass::CargoTest,
        &crate::reservation_plan::PricingFacts::from(&capabilities()),
    );
    let resolved = resolve_reservation(
        db,
        Some(&identity),
        &sp1,
        prior.clone(),
        Some(103 * GIB),
        test_duration_context(),
    )
    .await;

    assert_eq!(
        resolved.rationale.fallback,
        Some(ReservationFallback::FleetPrior),
        "the record has to name where a number this large came from"
    );
    assert_eq!(
        resolved.reservation.memory_bytes,
        with_headroom(13 * GIB),
        "the median of what three other machines measured, with the usual headroom"
    );
    assert_eq!(
        resolved.reservation.source,
        ResourceReservationSource::Unmeasured,
        "another machine's history is not this machine's measurement"
    );
    assert!(
        resolved.learned_estimate.is_none(),
        "nothing was learned here, and the record must not imply otherwise"
    );
    assert!(
        !resolved.duration.is_learned(),
        "memory demand travels between machines; speed does not, and this \
             machine still has no idea how fast it runs this command"
    );
}

#[test]
fn a_prior_that_holds_the_number_is_not_reported_as_measured() {
    let prior = ResourceReservation {
        stated: None,
        memory_bytes: 1_000,
        disk_growth_bytes: 200,
        concurrency_units: 1,
        source: ResourceReservationSource::Unmeasured,
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    };
    let profile = |upper_peak_rss_bytes| ResourceProfile {
        sample_count: 50,
        upper_peak_rss_bytes,
        upper_disk_delta_bytes: Some(20),
        upper_duration_ms: Some(30),
        memory_kill: None,
    };

    let thin = reservation_for_profile(
        &ResourceProfile {
            sample_count: 1,
            ..profile(Some(10))
        },
        prior.clone(),
        None,
        false,
    );
    assert_eq!(thin.memory_bytes, prior.memory_bytes);
    assert_eq!(
        thin.source,
        ResourceReservationSource::Unmeasured,
        "one observation smaller than the prior did not set this number"
    );

    let quarantined = reservation_for_profile(&profile(Some(10_000)), prior.clone(), None, true);
    assert_eq!(
        quarantined.source,
        ResourceReservationSource::Unmeasured,
        "a quarantined peak leaves the prior standing, and a prior is not evidence"
    );

    let measured = reservation_for_profile(&profile(Some(10_000)), prior, None, false);
    assert_eq!(measured.source, ResourceReservationSource::Learned);
}

#[test]
fn concurrent_observations_increment_without_lost_updates() {
    let runtime = cairn_core_base::storage::race_runtime();
    let db = Arc::new(runtime.block_on(cairn_core_base::storage::migrated_test_db(
        "resource-profile-concurrency.db",
    )));
    let context = ProfileContext {
        executor_class: "device:executor".into(),
        os: "test-os".into(),
        arch: "test-arch".into(),
        toolchain_fingerprint: "toolchain".into(),
    };
    let metadata = CellExecutionMeta {
        executor_protocol_version: None,
        commands_exited_at_unix_ms: None,
        warmth: None,
        load_context: None,
        executor_id: "executor".into(),
        executor_device_id: "device".into(),
        executor_connection_generation: 1,
        cell_id: "slot".into(),
        cell_epoch: 1,
        started_at_unix_ms: 1,
        finished_at_unix_ms: 2,
        duration_ms: Some(10),
        peak_rss_bytes: Some(100),
        cgroup_memory_peak_bytes: None,
        peak_physical_footprint_bytes: None,
        peak_process: None,
        cpu: None,
        allocation: None,
        disk_delta_bytes: Some(20),
        measurement_quality: None,
        environment_fingerprint: String::new(),
        verdict_platform: None,
        verdict_arch: None,
        verdict_environment_hash: None,
        sandbox: None,
        toolchain_fingerprint: None,
        containment: None,
        stop: None,
        cell_origin: None,
        checkout_commit: None,
        test_phase: None,
        build_job_processes: None,
        checkout_settlement: None,
    };
    for round in 0..20 {
        let identity = CommandResourceIdentity {
            version: 1,
            key: format!("identity-{round}"),
            suite: None,
        };
        let (rt, db, identity, context, metadata) = (&runtime, &db, &identity, &context, &metadata);
        for observed in cairn_core_base::storage::race_on_threads((0..2).map(|_| {
            move || {
                rt.block_on(update_profile(
                    db.clone(),
                    identity,
                    context,
                    metadata.finished_at_unix_ms,
                    metadata.peak_rss_bytes,
                    metadata.disk_delta_bytes,
                    metadata.duration_ms,
                ))
            }
        })) {
            observed.unwrap();
        }
        let profile = runtime
            .block_on(load_profile(db.clone(), identity, context))
            .unwrap()
            .unwrap();
        assert_eq!(profile.sample_count, 2, "round {round}");
        assert_eq!(profile.upper_peak_rss_bytes, Some(100));
    }
}

#[tokio::test]
async fn unavailable_disk_still_learns_duration_and_memory() {
    let db = Arc::new(
        cairn_core_base::storage::migrated_test_db("resource-profile-unavailable-disk.db").await,
    );
    let identity = CommandResourceIdentity {
        version: 1,
        key: "check-resource".into(),
        suite: None,
    };
    let context = ProfileContext {
        executor_class: "device:executor".into(),
        os: "test-os".into(),
        arch: "test-arch".into(),
        toolchain_fingerprint: "toolchain".into(),
    };
    let metadata = CellExecutionMeta {
        executor_protocol_version: None,
        commands_exited_at_unix_ms: None,
        warmth: None,
        load_context: None,
        executor_id: "executor".into(),
        executor_device_id: "device".into(),
        executor_connection_generation: 1,
        cell_id: "slot".into(),
        cell_epoch: 1,
        started_at_unix_ms: 1,
        finished_at_unix_ms: 11,
        duration_ms: Some(10),
        peak_rss_bytes: Some(100),
        cgroup_memory_peak_bytes: None,
        peak_physical_footprint_bytes: None,
        peak_process: None,
        cpu: None,
        allocation: None,
        disk_delta_bytes: None,
        measurement_quality: Some(ExecutionMeasurementQuality {
            duration: MeasurementQuality::Authoritative,
            memory: MeasurementQuality::Sampled,
            disk: MeasurementQuality::Unavailable,
            memory_platform: Some("test".into()),
            disk_boundary: "unavailable".into(),
        }),
        environment_fingerprint: String::new(),
        verdict_platform: None,
        verdict_arch: None,
        verdict_environment_hash: None,
        sandbox: None,
        toolchain_fingerprint: None,
        containment: None,
        stop: None,
        cell_origin: None,
        checkout_commit: None,
        test_phase: None,
        build_job_processes: None,
        checkout_settlement: None,
    };

    observe_completed(
        db.clone(),
        Some(&identity),
        CellCommandClass::CargoTest,
        &context,
        &metadata,
        CompletionKind::Succeeded,
        CompletedSource::default(),
    )
    .await;
    observe_completed(
        db.clone(),
        Some(&identity),
        CellCommandClass::CargoTest,
        &context,
        &metadata,
        CompletionKind::Succeeded,
        CompletedSource::default(),
    )
    .await;
    let profile = load_profile(db.clone(), &identity, &context)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(profile.sample_count, 2);
    assert_eq!(profile.upper_duration_ms, Some(10));
    assert_eq!(profile.upper_peak_rss_bytes, Some(100));
    assert_eq!(profile.upper_disk_delta_bytes, None);

    let resolved = resolve_reservation(
        db,
        Some(&identity),
        &context,
        ResourceReservation {
            stated: None,
            memory_bytes: 1_000,
            disk_growth_bytes: 2_000,
            concurrency_units: 1,
            source: ResourceReservationSource::Unmeasured,
            measured_peak_bytes: None,
            cargo_worker_demand_bytes: None,
            test_phase: None,
            admission: Default::default(),
        },
        None,
        test_duration_context(),
    )
    .await;
    assert_eq!(resolved.reservation.disk_growth_bytes, 2_000);
    let estimate = resolved.learned_estimate.unwrap();
    assert_eq!(estimate.upper_duration_ms, Some(10));
    assert_eq!(estimate.upper_disk_growth_bytes, None);
}
