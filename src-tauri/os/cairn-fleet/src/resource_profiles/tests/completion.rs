use super::*;

const MARKER: &str = "CAIRN_CHECK_RESULT_JSON=";

fn no_op_output() -> String {
    format!(
        "ℹ️  none of the 3 changed file(s) belong to a cargo crate — nothing to run.\n{MARKER}{}",
        r#"{"schemaVersion":1,"parser":"nextest","complete":true,"selection":"empty","tests":[],"undeclaredSkips":0}"#
    )
}

fn full_run_output() -> String {
    format!(
        "Summary [ 400.000s] 3227 tests run: 3227 passed\n{MARKER}{}",
        r#"{"schemaVersion":1,"parser":"nextest","complete":true,"selection":"full","tests":[],"undeclaredSkips":0}"#
    )
}

fn loaded(meta: CellExecutionMeta) -> CellExecutionMeta {
    CellExecutionMeta {
        load_context: Some(ExecutionLoadContext {
            co_resident_compile_jobs: 2,
            co_resident_light_jobs: 0,
            cpu_utilization_millis: None,
            io_pressure_full_millis: None,
            memory_pressure_full_millis: None,
            host_stall_stale: false,
        }),
        ..meta
    }
}

#[test]
fn a_completion_is_classified_by_its_exit_first_and_its_declared_selection_second() {
    let filtered = full_run_output().replace("\"full\"", "\"filtered\"");
    let cases = [
        (true, "ok".to_string(), CompletionKind::Succeeded),
        (true, no_op_output(), CompletionKind::SelectedNothing),
        (true, full_run_output(), CompletionKind::Succeeded),
        (true, filtered, CompletionKind::Succeeded),
        (false, no_op_output(), CompletionKind::Failed),
        (
            true,
            format!("{MARKER}{{\"schemaVersion\":1,\"selection\":"),
            CompletionKind::Succeeded,
        ),
        (
            true,
            "ℹ️  nothing to run.".to_string(),
            CompletionKind::Succeeded,
        ),
    ];
    for (succeeded, output, expected) in cases {
        assert_eq!(
            CompletionKind::classify(succeeded, &output),
            expected,
            "succeeded={succeeded} output={output:?}"
        );
    }
}

#[tokio::test]
async fn a_failed_completion_never_teaches_the_predictor() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-failed.db").await);
    let identity = duration_identity();
    let context = duration_context();
    let warmth = ExecutionWarmth::PreparedWarmSlot;
    for finished in 1..=3 {
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &completion(Some(warmth), finished, 400_000),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }
    let before = load_duration_profile(db.clone(), &identity, &context, warmth)
        .await
        .unwrap()
        .unwrap();

    for finished in 4..=8 {
        let mut failed = completion(Some(warmth), finished, 4_000);
        failed.peak_rss_bytes = Some(500);
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &failed,
            CompletionKind::Failed,
            CompletedSource::default(),
        )
        .await;
    }

    assert_eq!(
        load_duration_profile(db.clone(), &identity, &context, warmth)
            .await
            .unwrap()
            .unwrap(),
        before,
        "a failure must not enter the duration window"
    );
    let predicted = resolve_duration(
        db.clone(),
        Some(&identity),
        &context,
        warmth,
        CellCommandClass::CargoTest,
        10,
    )
    .await;
    assert_eq!(predicted.predicted_ms, 400_000);
    let profile = load_profile(db, &identity, &context)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(profile.sample_count, 8, "memory was learned from every run");
    assert_eq!(profile.upper_peak_rss_bytes, Some(500));
    assert_eq!(
        profile.upper_duration_ms,
        Some(400_000),
        "the duration high-water mark does not decay toward a failure"
    );
}

#[tokio::test]
async fn a_lane_that_selected_nothing_teaches_nothing() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("duration-no-op.db").await);
    let identity = duration_identity();
    let context = duration_context();
    let warmth = ExecutionWarmth::PreparedWarmSlot;
    let idle = ExecutionLoadContext::default();
    for finished in 1..=3 {
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &completion(Some(warmth), finished, 400_000),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }
    let snapshot = |db: Arc<LocalDb>| {
        let identity = identity.clone();
        let context = context.clone();
        let idle = idle.clone();
        async move {
            (
                load_duration_profile(db.clone(), &identity, &context, warmth)
                    .await
                    .unwrap(),
                load_profile(db.clone(), &identity, &context).await.unwrap(),
                load_contention_profile(db.clone(), &context.executor_class, &idle)
                    .await
                    .unwrap(),
                load_contention_profile(db, "*", &idle).await.unwrap(),
            )
        }
    };
    let before = snapshot(db.clone()).await;
    assert!(before.0.is_some() && before.1.is_some() && before.2.is_some());

    for finished in 4..=13 {
        let mut no_op = completion(Some(warmth), finished, 250);
        no_op.peak_rss_bytes = Some(1);
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &no_op,
            CompletionKind::SelectedNothing,
            CompletedSource::default(),
        )
        .await;
    }

    assert_eq!(snapshot(db).await, before);
}

#[tokio::test]
async fn a_failed_run_under_load_records_no_contention_sample() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("contention-failed.db").await);
    let identity = duration_identity();
    let context = duration_context();
    let warmth = ExecutionWarmth::PreparedWarmSlot;
    for finished in 1..=3 {
        observe_completed(
            db.clone(),
            Some(&identity),
            CellCommandClass::CargoTest,
            &context,
            &completion(Some(warmth), finished, 400_000),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }
    let under_load = loaded(completion(Some(warmth), 4, 4_000));
    let load = under_load.load_context.clone().unwrap();
    observe_completed(
        db.clone(),
        Some(&identity),
        CellCommandClass::CargoTest,
        &context,
        &under_load,
        CompletionKind::Failed,
        CompletedSource::default(),
    )
    .await;
    for key in [context.executor_class.as_str(), "*"] {
        assert!(
            load_contention_profile(db.clone(), key, &load)
                .await
                .unwrap()
                .is_none(),
            "{key}: a failure under load is not a slowdown sample"
        );
    }

    observe_completed(
        db.clone(),
        Some(&identity),
        CellCommandClass::CargoTest,
        &context,
        &loaded(completion(Some(warmth), 5, 800_000)),
        CompletionKind::Succeeded,
        CompletedSource::default(),
    )
    .await;
    let machine = load_contention_profile(db, &context.executor_class, &load)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(machine.recent_multiplier_millis, vec![2_000]);
}
