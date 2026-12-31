use super::*;

#[tokio::test]
async fn only_a_rust_compile_is_held_to_the_job_floor_to_lower_a_peak() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-class-floor.db").await);
    let fedora = context("fedora:fedora");
    let fixed = 105 << 20;
    let cold = |peak, census, at| CellExecutionMeta {
        warmth: Some(ExecutionWarmth::Cold),
        build_job_processes: census,
        ..completed(peak, at)
    };
    let fragment = Some(BuildJobProcesses {
        processes: BuildJobProcesses::TYPICAL_FROM_PROCESSES - 1,
        largest_bytes: fixed.max(BuildJobProcesses::FLOOR_BYTES),
        typical_bytes: BuildJobProcesses::FLOOR_BYTES,
    });
    for (class, check, census, settles_at) in [
        (CellCommandClass::Other, "rust-fmt", None, fixed),
        (
            CellCommandClass::CargoTest,
            "rust-tests",
            fragment,
            20 * GIB,
        ),
    ] {
        let id = CommandResourceIdentity {
            version: 1,
            key: format!("{check}-floor"),
            suite: Some(check.into()),
        };
        let source = |at| dated(DAY_MS + at);
        learn_as(
            &db,
            &fedora,
            &id,
            class,
            &cold(20 * GIB, census, 1),
            source(0),
        )
        .await;
        for at in 2..2 + u64::from(PEAK_SUPERSEDED_AFTER) {
            learn_as(
                &db,
                &fedora,
                &id,
                class,
                &cold(fixed, census, at),
                source(at),
            )
            .await;
        }
        let suite = suite_key("cairn", Some(&id), class);
        for (rows, identity, suite) in [
            ("identity", Some(&id), None),
            ("suite", None, suite.as_deref()),
        ] {
            let judged = resolve_process_demand(db.clone(), identity, suite, class, None, &fedora)
                .await
                .demand
                .unwrap()
                .peak_bytes;
            assert_eq!(judged, settles_at, "{check}'s {rows} rows");
        }
    }
}

#[tokio::test]
async fn a_suite_whose_largest_process_fell_is_judged_on_the_new_figure() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-superseded.db").await);
    let (fedora, bbs, ub) = (
        context("fedora:fedora"),
        context("bbs:bbs"),
        context("bgsrv-ub:bgsrv-ub"),
    );
    let id = identity("rust-tests-whole");
    let big = 103 * GIB / 10;
    learn(
        &db,
        &ub,
        &id,
        &completed(10 * GIB, 1),
        CompletedSource::default(),
    )
    .await;
    learn(&db, &fedora, &id, &from_nothing(big, 2), dated(DAY_MS)).await;
    assert_eq!(judged_on(&db, &ub, &id).await, big);

    for at in 3..3 + u64::from(PEAK_SUPERSEDED_AFTER) {
        learn(
            &db,
            &bbs,
            &id,
            &from_nothing(4 * GIB, at),
            dated(DAY_MS / 2),
        )
        .await;
    }
    assert_eq!(judged_on(&db, &ub, &id).await, big);

    let after_split = [9 * GIB / 2, 24 * GIB / 5, 21 * GIB / 5, 23 * GIB / 5];
    for (n, peak) in after_split.into_iter().enumerate() {
        let machine = if n % 2 == 0 { &fedora } else { &bbs };
        let at = 10 + n as u64;
        learn(
            &db,
            machine,
            &id,
            &from_nothing(peak, at),
            dated(2 * DAY_MS + at),
        )
        .await;
    }
    learn(
        &db,
        &bbs,
        &id,
        &completed(49 * GIB / 10, 20),
        dated(2 * DAY_MS + 20),
    )
    .await;
    assert_eq!(
        judged_on(&db, &ub, &id).await,
        big,
        "one run short of the streak, the old figure stands"
    );
    learn(
        &db,
        &fedora,
        &id,
        &from_nothing(22 * GIB / 5, 21),
        dated(2 * DAY_MS + 21),
    )
    .await;
    assert_eq!(judged_on(&db, &ub, &id).await, 49 * GIB / 10);
    assert_eq!(judged_on(&db, &fedora, &id).await, 49 * GIB / 10);

    let spark = ProfileContext {
        arch: "aarch64".into(),
        ..context("bginf-sp1:bginf-sp1")
    };
    learn(&db, &spark, &id, &from_nothing(big, 30), dated(DAY_MS)).await;
    assert_eq!(judged_on(&db, &spark, &id).await, big);
    assert_eq!(judged_on(&db, &ub, &id).await, 49 * GIB / 10);
}

#[tokio::test]
async fn a_raise_starts_the_streak_over_from_its_source() {
    let db = Arc::new(
        cairn_core_base::storage::migrated_test_db("process-peak-raise-restarts.db").await,
    );
    let fedora = context("fedora:fedora");
    let id = identity("rust-tests-raise");
    learn(&db, &fedora, &id, &from_nothing(10 * GIB, 1), dated(DAY_MS)).await;
    for at in 2..2 + u64::from(PEAK_SUPERSEDED_AFTER - 1) {
        learn(
            &db,
            &fedora,
            &id,
            &from_nothing(4 * GIB, at),
            dated(2 * DAY_MS),
        )
        .await;
    }
    learn(
        &db,
        &fedora,
        &id,
        &from_nothing(11 * GIB, 10),
        dated(3 * DAY_MS),
    )
    .await;
    learn(
        &db,
        &fedora,
        &id,
        &from_nothing(4 * GIB, 11),
        dated(2 * DAY_MS),
    )
    .await;
    assert_eq!(
        judged_on(&db, &fedora, &id).await,
        11 * GIB,
        "the streak before the raise is gone, and older source than the raise's counts for nothing"
    );
    for at in 12..12 + u64::from(PEAK_SUPERSEDED_AFTER - 1) {
        learn(
            &db,
            &fedora,
            &id,
            &from_nothing(4 * GIB, at),
            dated(4 * DAY_MS),
        )
        .await;
    }
    assert_eq!(judged_on(&db, &fedora, &id).await, 11 * GIB);
    learn(
        &db,
        &fedora,
        &id,
        &from_nothing(4 * GIB, 20),
        dated(4 * DAY_MS),
    )
    .await;
    assert_eq!(judged_on(&db, &fedora, &id).await, 4 * GIB);
}

async fn killed_on(
    db: &Arc<LocalDb>,
    machine: &ProfileContext,
    id: &CommandResourceIdentity,
    victim: u64,
    at: u64,
    source: CompletedSource,
) {
    let mut meta = oom_killed_for_test(victim, Some(15 * GIB), 0, at);
    if let Some(CommandStop::OomKilled { process_name, .. }) = meta.stop.as_mut() {
        *process_name = Some("rustc".into());
    }
    let suite = suite_key("cairn", Some(id), CellCommandClass::CargoTest);
    observe_memory_kill(db.clone(), Some(id), machine, &meta).await;
    observe_suite(
        db.clone(),
        suite.as_deref(),
        CellCommandClass::CargoTest,
        machine,
        &meta,
        CompletionKind::Failed,
        MachineAdmission::default(),
        source,
    )
    .await;
    observe_completed(
        db.clone(),
        Some(id),
        CellCommandClass::CargoTest,
        machine,
        &meta,
        CompletionKind::Failed,
        source,
    )
    .await;
}

async fn kill_floor_on(
    db: &Arc<LocalDb>,
    machine: &ProfileContext,
    id: &CommandResourceIdentity,
) -> Option<u64> {
    load_profile(db.clone(), id, machine)
        .await
        .unwrap()
        .and_then(|profile| profile.memory_kill)
        .map(|kill| kill_floor(&kill))
}

#[tokio::test]
async fn a_kill_is_retired_by_clean_runs_built_from_nothing_on_other_machines() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("kill-retired.db").await);
    let (ub3, ub2, fedora, bbs) = (
        context("bgsrv-ub3-device:bgsrv-ub3"),
        context("bgsrv-ub2-device:bgsrv-ub2"),
        context("fedora-device:fedora"),
        context("bbs-device:bbs"),
    );
    let id = identity("agy-pin");
    let victim = 955 * GIB / 100;
    killed_on(&db, &ub3, &id, victim, 1, dated(DAY_MS)).await;
    assert_eq!(judged_on(&db, &ub2, &id).await, victim);
    assert_eq!(kill_floor_on(&db, &ub3, &id).await, Some(victim));

    let clean = [2 * GIB, 21 * GIB / 10, 2 * GIB, 19 * GIB / 10, 2 * GIB];
    for (n, peak) in clean.into_iter().enumerate() {
        assert_eq!(
            judged_on(&db, &ub2, &id).await,
            victim,
            "{n} clean runs leave the kill in force"
        );
        let machine = if n % 2 == 0 { &fedora } else { &bbs };
        let at = 10 + n as u64;
        learn(
            &db,
            machine,
            &id,
            &from_nothing(peak, at),
            dated(2 * DAY_MS + at),
        )
        .await;
    }
    assert_eq!(
        judged_on(&db, &ub2, &id).await,
        21 * GIB / 10,
        "the clean runs' figure is the demand"
    );
    assert_eq!(
        kill_floor_on(&db, &ub3, &id).await,
        None,
        "the victim's floor on the machine that was killed is retired too"
    );

    killed_on(&db, &ub3, &id, 7 * GIB, 30, dated(3 * DAY_MS)).await;
    assert_eq!(
        judged_on(&db, &ub2, &id).await,
        7 * GIB,
        "a kill after the clean runs is in force at once"
    );
    assert_eq!(kill_floor_on(&db, &ub3, &id).await, Some(7 * GIB));
}

#[tokio::test]
async fn clean_runs_before_a_kill_never_retire_it() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("kill-restarts-streak.db").await);
    let (ub3, fedora) = (
        context("bgsrv-ub3-device:bgsrv-ub3"),
        context("fedora-device:fedora"),
    );
    let id = identity("claude-contract");
    let clean = |at: u64, tree_at: u64| {
        let (db, fedora, id) = (db.clone(), fedora.clone(), id.clone());
        async move {
            learn(
                &db,
                &fedora,
                &id,
                &from_nothing(2 * GIB, at),
                dated(tree_at),
            )
            .await
        }
    };
    killed_on(&db, &ub3, &id, 8 * GIB, 1, dated(DAY_MS)).await;
    for at in 10..13 {
        clean(at, 2 * DAY_MS + at).await;
    }
    killed_on(&db, &ub3, &id, 9 * GIB, 20, dated(3 * DAY_MS)).await;
    assert_eq!(judged_on(&db, &fedora, &id).await, 9 * GIB);
    for at in 21..21 + u64::from(PEAK_SUPERSEDED_AFTER - 1) {
        clean(at, 3 * DAY_MS + at).await;
    }
    assert_eq!(
        judged_on(&db, &fedora, &id).await,
        9 * GIB,
        "one run short of a streak since the kill, it stands"
    );
    assert_eq!(kill_floor_on(&db, &ub3, &id).await, Some(9 * GIB));
    clean(30, 3 * DAY_MS + 30).await;
    assert_eq!(judged_on(&db, &fedora, &id).await, 2 * GIB);
    assert_eq!(kill_floor_on(&db, &ub3, &id).await, None);
}

#[tokio::test]
async fn heavy_cargo_class_peaks_follow_recent_representative_compiles() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-class-suite.db").await);
    for class in [CellCommandClass::CargoTest, CellCommandClass::CargoClippy] {
        let heavy = suite_key("cairn", None, class).unwrap();
        let narrow = narrow_class_suite_key("cairn", class);
        let observe = |key: &str, machine: &str, meta: CellExecutionMeta, source| {
            let (db, key, machine) = (db.clone(), key.to_owned(), context(machine));
            async move {
                observe_suite(
                    db,
                    Some(&key),
                    class,
                    &machine,
                    &meta,
                    CompletionKind::Succeeded,
                    MachineAdmission::default(),
                    source,
                )
                .await
            }
        };
        let on = |meta, source| observe(&heavy, "fedora:fedora", meta, source);
        let class_figure = || {
            let (db, key) = (db.clone(), heavy.clone());
            async move {
                let demand = resolve_process_demand(
                    db,
                    None,
                    Some(&key),
                    class,
                    None,
                    &context("fedora:fedora"),
                )
                .await
                .demand
                .unwrap();
                assert!(demand.basis.is_class_prior());
                demand.peak_bytes
            }
        };

        on(from_nothing(30 * GIB, 1), dated(1)).await;
        on(from_nothing(29 * GIB, DAY_MS), representative(2)).await;
        for i in 0..u64::from(PEAK_AGED_AFTER_COMPILES) {
            let at = 2 * DAY_MS + i * DAY_MS;
            on(from_nothing(GIB, at), dated(3)).await;
            on(warm_no_op(GIB, at + 1), representative(3)).await;
            on(from_nothing(GIB, at + 2), representative(1)).await;
            observe(
                &narrow,
                "fedora:fedora",
                from_nothing(GIB, at + 3),
                representative(3),
            )
            .await;
        }
        assert_eq!(class_figure().await, 30 * GIB);

        let at = 13 * DAY_MS;
        on(from_nothing(4 * GIB, at), representative(4)).await;
        on(from_nothing(3 * GIB, at + 1), representative(4)).await;
        observe(
            &heavy,
            "second:second",
            from_nothing(3 * GIB, at + DAY_MS),
            representative(4),
        )
        .await;
        on(from_nothing(2 * GIB, at + 2 * DAY_MS), representative(4)).await;
        assert_eq!(class_figure().await, 30 * GIB);
        on(
            from_nothing(2 * GIB, at + 2 * DAY_MS + 1),
            representative(4),
        )
        .await;
        assert_eq!(class_figure().await, 4 * GIB);

        let at = 17 * DAY_MS;
        on(from_nothing(3 * GIB, at), representative(5)).await;
        for i in 1..u64::from(PEAK_AGED_AFTER_COMPILES) {
            on(warm_compile(2 * GIB, at + i), representative(5)).await;
        }
        assert_eq!(
            class_figure().await,
            4 * GIB,
            "ten compiles still need a spread"
        );
        on(warm_compile(2 * GIB, at + 3 * DAY_MS), representative(5)).await;
        assert_eq!(class_figure().await, 3 * GIB);
    }
}

#[tokio::test]
async fn the_test_commands_agents_run_retire_a_stale_class_peak() {
    use crate::check_declaration::{CompileClosure, SuiteLearning};

    let db = Arc::new(cairn_core_base::storage::migrated_test_db("class-peak-commands.db").await);
    let class = CellCommandClass::CargoTest;
    let key = suite_key("cairn", None, class).unwrap();
    let fedora = context("fedora:fedora");
    let heavy = CompileClosure::Reaches("cairn-core".into());
    let ran = |command: &'static str, meta: CellExecutionMeta, tree| {
        let (db, key, fedora) = (db.clone(), key.clone(), fedora.clone());
        let learning = SuiteLearning::for_shell(command, class, Some(&heavy), &[]);
        async move {
            observe_suite(
                db,
                learning.suite(Some(&key)),
                class,
                &fedora,
                &meta,
                CompletionKind::Succeeded,
                MachineAdmission::default(),
                CompletedSource {
                    representative_class_compile: learning == SuiteLearning::Representative,
                    ..dated(tree)
                },
            )
            .await
        }
    };
    let figure = || {
        let (db, key, fedora) = (db.clone(), key.clone(), fedora.clone());
        async move {
            resolve_process_demand(db, None, Some(&key), class, None, &fedora)
                .await
                .demand
                .unwrap()
                .peak_bytes
        }
    };

    ran("cargo test --workspace", from_nothing(33 * GIB, 1), 1).await;
    for at in 2..12 {
        for command in [
            "bun run test:rust -p cairn-core 2>&1 | tail -80",
            "set -o pipefail | cat; cargo test -p cairn-core | tail -1",
            "set - -o pipefail; cargo test -p cairn-core | tail",
            "set -o pipefail > /missing/log; cargo test -p cairn-core | tail",
            "cargo test -p cairn-core && cargo clippy -p cairn-core",
        ] {
            ran(command, from_nothing(GIB, at), 2).await;
        }
    }
    assert_eq!(
        figure().await,
        33 * GIB,
        "a hidden exit status or a mixed compile never lowers the class"
    );

    for (at, command) in [
        "bun run test:rust -p cairn-core --lib",
        "cargo nextest run -p cairn-core",
        "cd src-tauri && cargo test -p cairn-core --lib 2>&1 | tail -80; exit ${PIPESTATUS[0]}",
        "printf 'compiling\\n' > \"$CAIRN_BATCH_PROGRESS\"; bun run test:rust -p cairn-orch --lib",
    ]
    .into_iter()
    .enumerate()
    {
        ran(command, from_nothing(11 * GIB, 20 + at as u64), 2).await;
        assert_eq!(figure().await, 33 * GIB, "{command}");
    }
    ran(
        "bun run test:rust -p cairn-core --test domains",
        from_nothing(12 * GIB, 30),
        2,
    )
    .await;
    assert_eq!(figure().await, 12 * GIB);

    ran(
        "bun run test:rust -p cairn-core 2>&1 | tail -80",
        warm_compile(16 * GIB, 31),
        2,
    )
    .await;
    assert_eq!(figure().await, 16 * GIB, "a new high counts at once");
}

#[tokio::test]
async fn below_standing_class_kills_preserve_age_and_bound_the_replacement() {
    for (kill, clean, expected) in [(4, 21, 21), (10, 2, 10), (33, 21, 33)] {
        let db = Arc::new(
            cairn_core_base::storage::migrated_test_db("class-kill-supersession.db").await,
        );
        let observe = |machine: &'static str, meta, kind, tree| {
            let db = db.clone();
            async move {
                observe_suite(
                    db,
                    Some("cairn/class:cargoTest"),
                    CellCommandClass::CargoTest,
                    &context(machine),
                    &meta,
                    kind,
                    MachineAdmission::default(),
                    representative(tree),
                )
                .await
            }
        };
        let evidence = |machine: &'static str| {
            let db = db.clone();
            async move {
                db.write(move |conn| {
                    Box::pin(async move {
                        let mut rows = conn
                            .query(
                                "SELECT upper_process_peak_bytes, peak_tree_committed_at_unix_ms,
                                            lower_process_peak_bytes, lower_compile_buckets_json
                                     FROM suite_memory_evidence
                                     WHERE suite_key='cairn/class:cargoTest' AND executor_class=?1",
                                params![machine],
                            )
                            .await?;
                        let row = rows.next().await?.unwrap();
                        Ok((
                            row.get::<i64>(0)?,
                            row.get::<Option<i64>>(1)?,
                            row.get::<Option<i64>>(2)?,
                            row.get::<Option<String>>(3)?,
                        ))
                    })
                })
                .await
                .unwrap()
            }
        };
        let fedora = "fedora:fedora";
        let small = "bgsrv-ub3:bgsrv-ub3";
        let ok = CompletionKind::Succeeded;
        observe(fedora, from_nothing(33 * GIB, 1), ok, 1).await;
        observe(fedora, from_nothing(clean * GIB, 2), ok, 2).await;
        for at in 3..=u64::from(PEAK_AGED_AFTER_COMPILES) {
            observe(fedora, warm_compile(clean * GIB, at), ok, 2).await;
        }
        let before = evidence(fedora).await;
        assert_eq!(
            (before.0, before.1, before.2),
            (33 * GIB as i64, Some(1), None)
        );
        let buckets: ClassCompileBuckets =
            serde_json::from_str(before.3.as_deref().unwrap()).unwrap();
        let bucket = buckets.values().next().unwrap();
        assert_eq!(
            (bucket.cold, bucket.compiled, bucket.bytes),
            (1, 9, clean * GIB)
        );
        observe(
            small,
            oom_killed_for_test(kill * GIB, Some(64 * GIB), 0, DAY_MS),
            CompletionKind::Failed,
            4,
        )
        .await;
        if kill < 33 {
            assert_eq!(evidence(fedora).await, before);
            assert_eq!(
                evidence(small).await,
                ((kill * GIB) as i64, None, Some((kill * GIB) as i64), None)
            );
        } else {
            assert_eq!(
                evidence(fedora).await,
                (33 * GIB as i64, Some(1), None, None)
            );
            assert_eq!(
                evidence(small).await,
                (33 * GIB as i64, Some(4), None, None)
            );
        }
        observe(fedora, warm_compile(clean * GIB, 3 * DAY_MS + 2), ok, 3).await;
        assert_eq!(evidence(fedora).await.0, (expected * GIB) as i64);
        if kill < 33 {
            assert_eq!(evidence(fedora).await.1, Some(4));
        }
    }
}

#[tokio::test]
async fn a_kill_without_a_size_starts_a_class_suites_age_over() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-unsized-kill.db").await);
    let fedora = context("fedora:fedora");
    let class = suite_key("cairn", None, CellCommandClass::CargoClippy);
    let observe = |meta: CellExecutionMeta, kind, source| {
        let (db, fedora, class) = (db.clone(), fedora.clone(), class.clone());
        async move {
            observe_suite(
                db,
                class.as_deref(),
                CellCommandClass::CargoClippy,
                &fedora,
                &meta,
                kind,
                MachineAdmission::default(),
                source,
            )
            .await
        }
    };
    let ok = CompletionKind::Succeeded;
    observe(from_nothing(10 * GIB, 1), ok, dated(DAY_MS)).await;
    observe(from_nothing(3 * GIB, 2), ok, representative(2 * DAY_MS)).await;
    for at in 3..=u64::from(PEAK_AGED_AFTER_COMPILES) {
        observe(warm_compile(3 * GIB, at), ok, representative(2 * DAY_MS)).await;
    }
    let mut killed = oom_killed_for_test(GIB, Some(15 * GIB), 0, 3 * DAY_MS);
    if let Some(CommandStop::OomKilled { rss_bytes, .. }) = killed.stop.as_mut() {
        *rss_bytes = None;
    }
    assert_eq!(killed.peak_process, None);
    observe(killed, CompletionKind::Failed, CompletedSource::default()).await;
    observe(
        warm_compile(3 * GIB, 4 * DAY_MS),
        ok,
        representative(3 * DAY_MS),
    )
    .await;
    let demand = resolve_process_demand(
        db.clone(),
        None,
        class.as_deref(),
        CellCommandClass::CargoClippy,
        None,
        &fedora,
    )
    .await
    .demand
    .unwrap();
    assert_eq!(
        demand.peak_bytes,
        10 * GIB,
        "the qualifying cohort began before the kill, so it cannot lower the figure"
    );
}

async fn figures(
    db: &Arc<LocalDb>,
    machine: &ProfileContext,
    id: &CommandResourceIdentity,
) -> [u64; 2] {
    let suite = suite_key("cairn", Some(id), CellCommandClass::CargoTest);
    let mut figures = [0; 2];
    for (slot, (identity, suite)) in [(Some(id), None), (None, suite.as_deref())]
        .into_iter()
        .enumerate()
    {
        figures[slot] = resolve_process_demand(
            db.clone(),
            identity,
            suite,
            CellCommandClass::CargoTest,
            None,
            machine,
        )
        .await
        .demand
        .unwrap()
        .peak_bytes;
    }
    figures
}

#[tokio::test]
async fn a_sustained_reduction_lowers_a_figure_by_age_and_a_warm_no_op_never_does() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-aged.db").await);
    let fedora = context("fedora:fedora");
    let base = 10 * DAY_MS;
    let n = u64::from(PEAK_AGED_AFTER_COMPILES);
    let span = 6 * DAY_MS / (n - 1);
    type Run = fn(u64, u64) -> CellExecutionMeta;
    let warm_runs: [(&str, Run, u64); 2] = [
        ("rust-tests-aged", warm_compile, 22 * GIB),
        ("rust-tests-no-op", warm_no_op, 30 * GIB),
    ];
    for (check, warm, settles_at) in warm_runs {
        let id = CommandResourceIdentity {
            version: 1,
            key: check.into(),
            suite: Some(check.into()),
        };
        learn(&db, &fedora, &id, &from_nothing(30 * GIB, 1), dated(DAY_MS)).await;
        learn(
            &db,
            &fedora,
            &id,
            &from_nothing(20 * GIB, base),
            dated(base),
        )
        .await;
        for k in 1..n {
            let at = base + k * span;
            learn(&db, &fedora, &id, &warm((20 + k % 3) * GIB, at), dated(at)).await;
        }
        assert_eq!(
            figures(&db, &fedora, &id).await,
            [30 * GIB; 2],
            "{check}: inside a week the figure stands"
        );
        let at = base + 8 * DAY_MS;
        learn(&db, &fedora, &id, &warm(20 * GIB, at), dated(at)).await;
        assert_eq!(figures(&db, &fedora, &id).await, [settles_at; 2], "{check}");
    }
}

#[tokio::test]
async fn a_kill_inside_the_week_starts_the_age_over() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-aged-kill.db").await);
    let (fedora, ub3) = (
        context("fedora-device:fedora"),
        context("bgsrv-ub3-device:bgsrv-ub3"),
    );
    let id = identity("rust-tests-aged-kill");
    let base = 10 * DAY_MS;
    let compile = |day: u64, cold: bool| {
        let (db, fedora, id) = (db.clone(), fedora.clone(), id.clone());
        async move {
            let at = base + day * DAY_MS;
            let peak = (20 + day % 3) * GIB;
            let meta = if cold {
                from_nothing(peak, at)
            } else {
                warm_compile(peak, at)
            };
            learn(&db, &fedora, &id, &meta, dated(at)).await;
        }
    };
    learn(&db, &fedora, &id, &from_nothing(30 * GIB, 1), dated(DAY_MS)).await;
    compile(0, true).await;
    for day in 1..=5 {
        compile(day, false).await;
    }
    let killed_at = base + 5 * DAY_MS + DAY_MS / 2;
    killed_on(&db, &ub3, &id, 31 * GIB, killed_at, dated(killed_at)).await;
    for day in 6..=9 {
        compile(day, false).await;
    }
    assert_eq!(
        judged_on(&db, &fedora, &id).await,
        31 * GIB,
        "the above-standing kill started the age over"
    );
    assert_eq!(kill_floor_on(&db, &ub3, &id).await, Some(31 * GIB));
    compile(10, true).await;
    for day in 11..=15 {
        compile(day, false).await;
    }
    assert_eq!(judged_on(&db, &fedora, &id).await, 22 * GIB);
    assert_eq!(
        kill_floor_on(&db, &ub3, &id).await,
        None,
        "an aged supersession retires the victim"
    );
}

#[tokio::test]
async fn a_retired_suite_yields_the_class_prior_to_fresh_suites() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("class-prior-fresh.db").await);
    let fedora = context("fedora:fedora");
    let observe = |suite: &'static str, peak: u64, at: u64| {
        let (db, fedora) = (db.clone(), fedora.clone());
        async move {
            observe_suite(
                db,
                Some(suite),
                CellCommandClass::CargoTest,
                &fedora,
                &completed(peak, at),
                CompletionKind::Succeeded,
                MachineAdmission::default(),
                CompletedSource::default(),
            )
            .await;
        }
    };
    let priors = || {
        let (db, fedora) = (db.clone(), fedora.clone());
        async move {
            let mut priors = Vec::new();
            for (command, class, suite) in [
                (
                    "cargo check -p cairn-core",
                    CellCommandClass::CargoCheck,
                    None,
                ),
                (
                    "cargo test -p cairn-common",
                    CellCommandClass::CargoTest,
                    Some(narrow_class_suite_key("cairn", CellCommandClass::CargoTest)),
                ),
            ] {
                let identity = ad_hoc_identity("cairn", command, class).unwrap();
                let suite = suite.or_else(|| suite_key("cairn", Some(&identity), class));
                let demand = resolve_process_demand(
                    db.clone(),
                    Some(&identity),
                    suite.as_deref(),
                    class,
                    None,
                    &fedora,
                )
                .await
                .demand
                .expect("a compile is priced on something");
                assert_eq!(
                    demand.basis,
                    ProcessDemandBasis::ClassPrior {
                        platform: None,
                        compiles: None
                    }
                );
                priors.push((demand.peak_bytes, demand.suite.unwrap_or_default()));
            }
            priors
        }
    };
    let prior = |peak: u64, suite: &str| (peak, suite.to_string());
    observe("cairn/source-scans", 30 * GIB, 1).await;
    observe("cairn/source-scans:narrow", 8 * GIB, 1).await;
    observe("cairn/uri-wasm", GIB / 2, 3).await;
    observe("cairn/uri-wasm:narrow", GIB / 2, 3).await;
    assert_eq!(
        priors().await,
        [
            prior(30 * GIB, "source-scans"),
            prior(8 * GIB, "source-scans:narrow")
        ],
        "only old evidence: its largest, not its freshest"
    );
    for suite in ["cairn/uri-wasm", "cairn/uri-wasm:narrow"] {
        observe_suite(
            db.clone(),
            Some(suite),
            CellCommandClass::CargoTest,
            &fedora,
            &CellExecutionMeta {
                peak_process: None,
                test_phase: Some(TestPhaseMeasurement {
                    entered_at_unix_ms: 8 * DAY_MS,
                    peak_bytes: GIB / 4,
                    concurrent_tests: 1,
                }),
                ..completed(GIB / 2, 8 * DAY_MS)
            },
            CompletionKind::Succeeded,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
    }
    assert_eq!(
        priors().await,
        [
            prior(30 * GIB, "source-scans"),
            prior(8 * GIB, "source-scans:narrow")
        ],
        "a completion that sampled no process refreshes nothing"
    );

    observe("cairn/rust-tests", 20 * GIB, 8 * DAY_MS).await;
    observe("cairn/rust-tests:narrow", 5 * GIB, 8 * DAY_MS).await;
    assert_eq!(
        priors().await,
        [
            prior(20 * GIB, "rust-tests"),
            prior(5 * GIB, "rust-tests:narrow")
        ],
        "a week past the retired suites, the fresh ones price"
    );

    observe("cairn/source-scans", 30 * GIB, 2 * DAY_MS).await;
    observe("cairn/source-scans:narrow", 8 * GIB, 2 * DAY_MS).await;
    assert_eq!(
        priors().await,
        [
            prior(30 * GIB, "source-scans"),
            prior(8 * GIB, "source-scans:narrow")
        ],
        "inside the week, the larger figure still prices"
    );
}
