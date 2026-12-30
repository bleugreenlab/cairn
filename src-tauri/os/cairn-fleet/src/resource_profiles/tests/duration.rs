use super::*;

#[tokio::test]
async fn warm_and_cold_observations_of_one_command_never_mix() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-warmth.db").await);
    let identity = duration_identity();
    let context = duration_context();

    for finished in 1..=3 {
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &completion(Some(ExecutionWarmth::Cold), finished, 300_000),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &completion(Some(ExecutionWarmth::PreparedWarmSlot), finished, 20_000),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }

    let cold = resolve_duration(
        db.clone(),
        Some(&identity),
        &context,
        ExecutionWarmth::Cold,
        CellCommandClass::CargoTest,
        10,
    )
    .await;
    let warm = resolve_duration(
        db.clone(),
        Some(&identity),
        &context,
        ExecutionWarmth::PreparedWarmSlot,
        CellCommandClass::CargoTest,
        10,
    )
    .await;
    assert_eq!(cold.predicted_ms, 300_000);
    assert_eq!(warm.predicted_ms, 20_000);
    assert!(cold.is_learned() && warm.is_learned());
    assert_eq!(cold.warmth, ExecutionWarmth::Cold);
    assert_eq!(warm.warmth, ExecutionWarmth::PreparedWarmSlot);

    let profile = load_profile(db, &identity, &context)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(profile.sample_count, 6);
}

#[tokio::test]
async fn a_run_that_set_its_own_jobs_teaches_no_speed() {
    use cairn_common::executor_protocol::{BuildJobs, ExecutionAllocation, JobsSetBy, NoCapReason};
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-own-jobs.db").await);
    let identity = duration_identity();
    let context = duration_context();
    for (finished, set_by) in [
        (1, JobsSetBy::Environment),
        (2, JobsSetBy::Flag),
        (3, JobsSetBy::Environment),
    ] {
        let marked = CellExecutionMeta {
            allocation: Some(
                ExecutionAllocation::uncapped(14, NoCapReason::CapNotImplemented, None, 1)
                    .with_build_jobs(BuildJobs {
                        command_sets_jobs: Some(set_by),
                        ..BuildJobs::new(14)
                    }),
            ),
            ..completion(Some(ExecutionWarmth::Cold), finished, 900_000)
        };
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &marked,
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }
    let speed = resolve_duration(
        db.clone(),
        Some(&identity),
        &context,
        ExecutionWarmth::Cold,
        CellCommandClass::CargoTest,
        10,
    )
    .await;
    assert!(!speed.is_learned(), "{speed:?}");
    let profile = load_profile(db.clone(), &identity, &context)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(profile.sample_count, 3);
    assert_eq!(profile.upper_duration_ms, Some(900_000));

    let vitest = CommandResourceIdentity {
        version: 1,
        key: "vitest".into(),
        suite: None,
    };
    for finished in 1..=3 {
        let beside = CellExecutionMeta {
            allocation: Some(
                ExecutionAllocation::uncapped(14, NoCapReason::CapNotImplemented, None, 1)
                    .with_build_jobs(BuildJobs {
                        command_sets_jobs: Some(JobsSetBy::Flag),
                        ..BuildJobs::new(14)
                    }),
            ),
            ..completion(Some(ExecutionWarmth::Cold), finished, 40_000)
        };
        observe_completed(
            db.clone(),
            Some(&vitest),
            CellCommandClass::Vitest,
            &context,
            &beside,
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }
    let speed = resolve_duration(
        db,
        Some(&vitest),
        &context,
        ExecutionWarmth::Cold,
        CellCommandClass::Vitest,
        10,
    )
    .await;
    assert!(speed.is_learned(), "{speed:?}");
    assert_eq!(speed.predicted_ms, 40_000);
}

#[tokio::test]
async fn a_duration_learned_in_one_context_does_not_answer_for_another() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-context.db").await);
    let identity = duration_identity();
    let here = duration_context();
    for finished in 1..=3 {
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &here,
            &completion(Some(ExecutionWarmth::Cold), finished, 50_000),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }

    for elsewhere in [
        ProfileContext {
            os: "macos".into(),
            ..here.clone()
        },
        ProfileContext {
            arch: "aarch64".into(),
            ..here.clone()
        },
        ProfileContext {
            toolchain_fingerprint: "rust,node".into(),
            ..here.clone()
        },
        ProfileContext {
            executor_class: "other-device:executor".into(),
            ..here.clone()
        },
    ] {
        let estimate = resolve_duration(
            db.clone(),
            Some(&identity),
            &elsewhere,
            ExecutionWarmth::Cold,
            CellCommandClass::CargoTest,
            10,
        )
        .await;
        assert_eq!(
            estimate.source,
            DurationEvidence::Unmeasured,
            "{elsewhere:?} inherited a prediction it never earned"
        );
        assert_eq!(estimate.fallback, Some(DurationFallback::NoProfileRecorded));
    }
}

#[tokio::test]
async fn one_extreme_observation_never_becomes_the_prediction() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-outlier.db").await);
    let identity = duration_identity();
    let context = duration_context();
    let predict = |db: Arc<LocalDb>, identity: CommandResourceIdentity, context: ProfileContext| async move {
        resolve_duration(
            db,
            Some(&identity),
            &context,
            ExecutionWarmth::Cold,
            CellCommandClass::CargoTest,
            100,
        )
        .await
    };

    for finished in 1..=2 {
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &completion(Some(ExecutionWarmth::Cold), finished, 60_000),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }
    observe_completed(
        db.clone(),
        Some(&identity),
        CellCommandClass::CargoTest,
        &context,
        &completion(Some(ExecutionWarmth::Cold), 3, 2_400_000),
        CompletionKind::Succeeded,
        CompletedSource::default(),
    )
    .await;
    let with_outlier = predict(db.clone(), identity.clone(), context.clone()).await;
    assert_eq!(
        with_outlier.predicted_ms, 60_000,
        "the median holds the line at the two representative runs"
    );

    for finished in 4..=(4 + DURATION_SAMPLE_WINDOW as u64) {
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &completion(Some(ExecutionWarmth::Cold), finished, 55_000),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }
    let displaced = predict(db.clone(), identity.clone(), context.clone()).await;
    assert_eq!(displaced.predicted_ms, 55_000);
    assert!(
        displaced.sample_count > DURATION_SAMPLE_WINDOW as u64,
        "the window is bounded; the history behind it is not"
    );
    let stored = load_duration_profile(db, &identity, &context, ExecutionWarmth::Cold)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.recent_ms.len(), DURATION_SAMPLE_WINDOW);
    assert!(
        !stored.recent_ms.contains(&2_400_000),
        "the outlier aged out by sample count, not by clock"
    );
}

#[tokio::test]
async fn every_absent_duration_is_a_named_prior() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-absences.db").await);
    let identity = duration_identity();
    let context = duration_context();

    let anonymous = resolve_duration(
        db.clone(),
        None,
        &context,
        ExecutionWarmth::Cold,
        CellCommandClass::CargoTest,
        10,
    )
    .await;
    assert_eq!(
        anonymous.fallback,
        Some(DurationFallback::NoCommandIdentity)
    );
    assert_eq!(
        anonymous.predicted_ms,
        duration_prior(CellCommandClass::CargoTest)
    );
    assert_eq!(anonymous.sample_count, 0);

    let unseen = resolve_duration(
        db.clone(),
        Some(&identity),
        &context,
        ExecutionWarmth::Cold,
        CellCommandClass::Typecheck,
        10,
    )
    .await;
    assert_eq!(unseen.fallback, Some(DurationFallback::NoProfileRecorded));
    assert_eq!(
        unseen.predicted_ms,
        duration_prior(CellCommandClass::Typecheck),
        "the prior is a class prior, so it differs by class and not by machine"
    );

    for finished in 1..=(MIN_CONFIDENT_DURATION_SAMPLES - 1) {
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &completion(Some(ExecutionWarmth::Cold), finished, 1_000),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }
    let thin = resolve_duration(
        db.clone(),
        Some(&identity),
        &context,
        ExecutionWarmth::Cold,
        CellCommandClass::CargoTest,
        10,
    )
    .await;
    assert_eq!(thin.fallback, Some(DurationFallback::BelowConfidenceFloor));
    assert_eq!(thin.source, DurationEvidence::Unmeasured);
    assert_ne!(
        thin.predicted_ms, 1_000,
        "under the floor a median cannot reject an outlier, so it is not consulted"
    );

    observe_completed(
        db.clone(),
        Some(&identity),
        CellCommandClass::CargoTest,
        &context,
        &completion(
            Some(ExecutionWarmth::Cold),
            MIN_CONFIDENT_DURATION_SAMPLES,
            1_000,
        ),
        CompletionKind::Succeeded,
        CompletedSource::default(),
    )
    .await;
    let learned = resolve_duration(
        db.clone(),
        Some(&identity),
        &context,
        ExecutionWarmth::Cold,
        CellCommandClass::CargoTest,
        10,
    )
    .await;
    assert_eq!(learned.source, DurationEvidence::Learned);
    assert_eq!(learned.predicted_ms, 1_000);

    let stale = resolve_duration(
        db,
        Some(&identity),
        &context,
        ExecutionWarmth::Cold,
        CellCommandClass::CargoTest,
        MIN_CONFIDENT_DURATION_SAMPLES + DURATION_PROFILE_STALE_AFTER_MS + 1,
    )
    .await;
    assert_eq!(stale.fallback, Some(DurationFallback::ProfileTooOld));
    assert_eq!(stale.source, DurationEvidence::Unmeasured);
}

#[tokio::test]
async fn an_execution_without_a_warmth_claim_teaches_the_predictor_nothing() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-unclaimed.db").await);
    let identity = duration_identity();
    let context = duration_context();
    for finished in 1..=5 {
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &completion(None, finished, 42_000),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }

    assert_eq!(
        load_profile(db.clone(), &identity, &context)
            .await
            .unwrap()
            .unwrap()
            .sample_count,
        5
    );
    for warmth in [
        ExecutionWarmth::Cold,
        ExecutionWarmth::RepositoryOnly,
        ExecutionWarmth::PreparedWarmSlot,
    ] {
        assert!(
            load_duration_profile(db.clone(), &identity, &context, warmth)
                .await
                .unwrap()
                .is_none(),
            "an unattributable duration must not land in any warmth's profile"
        );
    }
}

#[test]
fn an_undecodable_window_is_empty_rather_than_instantaneous() {
    assert!(decode_window("not json").is_empty());
}

#[tokio::test]
async fn contention_curve_falls_back_from_machine_to_global_to_labeled_prior() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("contention-fallback.db").await);
    let load = ExecutionLoadContext {
        co_resident_compile_jobs: 2,
        co_resident_light_jobs: 0,
        cpu_utilization_millis: Some(700),
        io_pressure_full_millis: None,
        memory_pressure_full_millis: None,
        host_stall_stale: false,
    };
    let target = duration_context();
    assert_eq!(
        resolve_contention(db.clone(), &target, &load, 10)
            .await
            .source,
        ContentionEvidence::Prior
    );

    let other = ProfileContext {
        executor_class: "other:executor".into(),
        ..target.clone()
    };
    for finished in 1..=MIN_CONTENTION_SAMPLES as u64 {
        record_contention(db.clone(), &other, &load, finished, 1_500)
            .await
            .unwrap();
    }
    let global = resolve_contention(db.clone(), &target, &load, 10).await;
    assert_eq!(
        (global.source, global.multiplier_millis),
        (ContentionEvidence::Global, 1_500)
    );

    for finished in 4..=(3 + MIN_CONTENTION_SAMPLES as u64) {
        record_contention(db.clone(), &target, &load, finished, 1_900)
            .await
            .unwrap();
    }
    let machine = resolve_contention(db, &target, &load, 10).await;
    assert_eq!(
        (machine.source, machine.multiplier_millis),
        (ContentionEvidence::Machine, 1_900)
    );
}

fn under_stall(
    mut meta: CellExecutionMeta,
    co_resident_compile_jobs: u32,
    io_pressure_full_millis: Option<u32>,
) -> CellExecutionMeta {
    meta.load_context = Some(ExecutionLoadContext {
        co_resident_compile_jobs,
        io_pressure_full_millis,
        ..ExecutionLoadContext::default()
    });
    meta
}

#[tokio::test]
async fn a_stalled_run_teaches_the_speed_the_machine_has_unstalled() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-destalled.db").await);
    let identity = duration_identity();
    let warmth = ExecutionWarmth::PreparedWarmSlot;
    let measuring = duration_context();
    let unmeasuring = ProfileContext {
        executor_class: "mac-device:mac".into(),
        os: "macos".into(),
        ..duration_context()
    };
    for finished in 1..=3 {
        for (context, stall) in [(&measuring, Some(230)), (&unmeasuring, None)] {
            observe_completed(
                db.clone(),
                Some(&identity),
                CellCommandClass::CargoTest,
                context,
                &under_stall(completion(Some(warmth), finished, 10_000), 0, stall),
                CompletionKind::Succeeded,
                CompletedSource::default(),
            )
            .await;
        }
    }
    let stalled = resolve_duration(
        db.clone(),
        Some(&identity),
        &measuring,
        warmth,
        CellCommandClass::CargoTest,
        10,
    )
    .await;
    let unmeasured = resolve_duration(
        db.clone(),
        Some(&identity),
        &unmeasuring,
        warmth,
        CellCommandClass::CargoTest,
        10,
    )
    .await;
    assert!(stalled.is_learned() && unmeasured.is_learned());
    assert_eq!(stalled.predicted_ms, 7_700);
    assert_eq!(unmeasured.predicted_ms, 10_000);
    assert_eq!(
        stalled.predicted_ms + stall_penalty_ms(stalled.predicted_ms, 230),
        10_000,
        "priced at the stall it was learned under, it is the run it was"
    );
    let profile = load_profile(db.clone(), &identity, &measuring)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        profile.upper_duration_ms,
        Some(10_000),
        "the reservation covers the run as it came, stall included"
    );

    observe_completed(
        db.clone(),
        Some(&identity),
        CellCommandClass::CargoTest,
        &measuring,
        &under_stall(completion(Some(warmth), 4, 20_000), 2, Some(230)),
        CompletionKind::Succeeded,
        CompletedSource::default(),
    )
    .await;
    let load = ExecutionLoadContext {
        co_resident_compile_jobs: 2,
        ..ExecutionLoadContext::default()
    };
    let machine = load_contention_profile(db, &measuring.executor_class, &load)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(machine.recent_multiplier_millis, vec![2_000]);
}

#[tokio::test]
async fn a_run_begun_on_a_stale_stall_reading_teaches_no_speed() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-stale-stall.db").await);
    let identity = duration_identity();
    let context = duration_context();
    let warmth = ExecutionWarmth::PreparedWarmSlot;
    for finished in 1..=3 {
        let mut meta = completion(Some(warmth), finished, 10_000);
        meta.load_context = Some(ExecutionLoadContext {
            host_stall_stale: true,
            ..ExecutionLoadContext::default()
        });
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &meta,
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }
    assert!(
        load_duration_profile(db.clone(), &identity, &context, warmth)
            .await
            .unwrap()
            .is_none()
    );
    assert!(load_contention_profile(
        db.clone(),
        &context.executor_class,
        &ExecutionLoadContext::default()
    )
    .await
    .unwrap()
    .is_none());
    let profile = load_profile(db, &identity, &context)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(profile.sample_count, 3);
}

#[tokio::test]
async fn a_runs_expectation_is_its_learned_speed_priced_for_its_start() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-expectation.db").await);
    let identity = duration_identity();
    let context = duration_context();
    let warmth = ExecutionWarmth::PreparedWarmSlot;
    let starting = |load: ExecutionLoadContext| {
        let mut meta = completion(Some(warmth), 10, 1);
        meta.started_at_unix_ms = 10;
        meta.load_context = Some(load);
        meta
    };
    let alone = ExecutionLoadContext::default();
    assert_eq!(
        learned_expectation(db.clone(), &identity, &context, &starting(alone.clone())).await,
        None,
        "nothing learned yet"
    );
    for finished in 1..=3 {
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &completion(Some(warmth), finished, 30_000),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }
    assert_eq!(
        learned_expectation(db.clone(), &identity, &context, &starting(alone)).await,
        Some(30_000)
    );
    let beside_two_compiles = ExecutionLoadContext {
        co_resident_compile_jobs: 2,
        ..ExecutionLoadContext::default()
    };
    let prior = contention_prior(&beside_two_compiles).multiplier_millis;
    assert_eq!(
        learned_expectation(
            db.clone(),
            &identity,
            &context,
            &starting(beside_two_compiles)
        )
        .await,
        Some(30_000 * u64::from(prior) / 1_000),
        "priced by the slowdown placement prices that load with"
    );
    let mut unclaimed = starting(ExecutionLoadContext::default());
    unclaimed.warmth = None;
    assert_eq!(
        learned_expectation(db, &identity, &context, &unclaimed).await,
        None
    );
}
