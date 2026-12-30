use super::*;

#[tokio::test]
async fn kills_are_counted_per_machine_total() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-kills.db").await);
    let ub = context("bgsrv-ub-device:bgsrv-ub");
    let id = identity("rust-tests-a");
    let suite = suite_key("cairn", Some(&id), CellCommandClass::CargoTest);
    let total = 13_000_000_000;
    let kill = |victim, total, at| {
        let mut meta = oom_killed_for_test(victim, Some(total), 0, at);
        if let Some(CommandStop::OomKilled { process_name, .. }) = &mut meta.stop {
            *process_name = Some("rustc".into());
        }
        meta
    };
    for at in [1, 2] {
        observe_suite(
            db.clone(),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            &ub,
            &kill(3 * GIB, total, at),
            CompletionKind::Failed,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
    }
    let demand = resolve_process_demand(
        db.clone(),
        Some(&id),
        suite.as_deref(),
        CellCommandClass::CargoTest,
        None,
        &ub,
    )
    .await
    .demand
    .unwrap();
    let counted = |demand: &ProcessDemand| {
        demand
            .kills_here
            .as_ref()
            .map(|kills| (kills.alone, kills.machine_total_bytes))
    };
    assert_eq!(counted(&demand), Some((2, total)));
    assert_eq!(demand.peak_bytes, 3 * GIB);
    observe_suite(
        db.clone(),
        suite.as_deref(),
        CellCommandClass::CargoTest,
        &ub,
        &kill(GIB, 2 * total, 3),
        CompletionKind::Failed,
        MachineAdmission::default(),
        CompletedSource::default(),
    )
    .await;
    let demand = resolve_process_demand(
        db,
        Some(&id),
        suite.as_deref(),
        CellCommandClass::CargoTest,
        None,
        &ub,
    )
    .await
    .demand
    .unwrap();
    assert_eq!(counted(&demand), Some((1, 2 * total)));
    assert_eq!(demand.peak_bytes, 3 * GIB, "the largest victim stands");
}

fn rustc_killed(victim: u64, total: u64, co_resident: u32, at: u64) -> CellExecutionMeta {
    let mut meta = oom_killed_for_test(victim, Some(total), co_resident, at);
    if let Some(CommandStop::OomKilled { process_name, .. }) = &mut meta.stop {
        *process_name = Some("rustc".into());
    }
    meta
}

async fn kills_on(db: Arc<LocalDb>, suite: &str, context: &ProfileContext) -> Option<SuiteKills> {
    resolve_process_demand(
        db,
        None,
        Some(suite),
        CellCommandClass::CargoTest,
        None,
        context,
    )
    .await
    .demand
    .and_then(|demand| demand.kills_here)
}

#[tokio::test]
async fn crowded_kills_are_kept_apart_and_a_clean_run_clears_every_kill() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("suite-kills-crowded.db").await);
    let sp1 = context("bginf-sp1-device:bginf-sp1");
    let suite = "cairn/rust-tests";
    let total = 130_663_231_488;
    let observe = |meta: CellExecutionMeta, kind, memory_brake| {
        let db = db.clone();
        let sp1 = sp1.clone();
        async move {
            observe_suite(
                db,
                Some(suite),
                CellCommandClass::CargoTest,
                &sp1,
                &meta,
                kind,
                MachineAdmission {
                    memory_brake,
                    batch_siblings: 0,
                },
                CompletedSource::default(),
            )
            .await
        }
    };
    let representative = |at| CellExecutionMeta {
        build_job_processes: Some(BuildJobProcesses {
            processes: 8,
            largest_bytes: GIB,
            typical_bytes: GIB / 2,
        }),
        ..completed(GIB, at)
    };
    observe(representative(5), CompletionKind::Succeeded, true).await;
    observe(rustc_killed(GIB, total, 0, 4), CompletionKind::Failed, true).await;
    assert_eq!(
        kills_on(db.clone(), suite, &sp1).await,
        None,
        "a clean-first watermark suppresses old kill policy"
    );
    for (co_resident, at) in [(18, 10), (6, 20)] {
        observe(
            rustc_killed(20 * GIB, total, co_resident, at),
            CompletionKind::Failed,
            false,
        )
        .await;
    }
    observe(completed(GIB, 25), CompletionKind::Succeeded, true).await;
    assert!(
        kills_on(db.clone(), suite, &sp1).await.is_some(),
        "a warm success without census does not release policy"
    );
    observe(
        rustc_killed(19 * GIB, total, 0, 30),
        CompletionKind::Failed,
        true,
    )
    .await;
    let kills = kills_on(db.clone(), suite, &sp1).await.expect("kills here");
    assert_eq!(kills.alone, 1, "only the alone kill counts");
    assert_eq!(kills.memory_brake, Some(true));
    assert_eq!(
        kills.crowded,
        Some(CrowdedKills {
            count: 2,
            most_co_resident: Some(18),
            memory_brake: false,
            last_killed_at_unix_ms: 20,
        })
    );

    observe(
        CellExecutionMeta {
            stop: None,
            build_job_processes: Some(BuildJobProcesses {
                processes: 8,
                largest_bytes: 21 * GIB,
                typical_bytes: GIB,
            }),
            peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                bytes: 21 * GIB,
                name: Some("rustc".into()),
            }),
            ..oom_killed_for_test(GIB, None, 0, 40)
        },
        CompletionKind::Succeeded,
        true,
    )
    .await;
    assert_eq!(kills_on(db.clone(), suite, &sp1).await, None);
    observe(
        rustc_killed(20 * GIB, total, 0, 35),
        CompletionKind::Failed,
        true,
    )
    .await;
    assert_eq!(
        kills_on(db.clone(), suite, &sp1).await,
        None,
        "late kill cannot resurrect a released generation"
    );
    let peak = resolve_process_demand(
        db,
        None,
        Some(suite),
        CellCommandClass::CargoTest,
        None,
        &sp1,
    )
    .await
    .demand
    .map(|demand| demand.peak_bytes);
    assert_eq!(
        peak,
        Some(21 * GIB),
        "the peak is rise-only; only the kills clear"
    );
}

#[tokio::test]
async fn clean_release_requires_a_census_only_for_compile_classes() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("suite-clean-classes.db").await);
    let host = context("device:executor");
    for class in [CellCommandClass::CargoCheck, CellCommandClass::Vitest] {
        let suite = format!("cairn/{}", class.as_str());
        let observe = |meta: CellExecutionMeta, kind| {
            let db = db.clone();
            let host = host.clone();
            let suite = suite.clone();
            async move {
                observe_suite(
                    db,
                    Some(&suite),
                    class,
                    &host,
                    &meta,
                    kind,
                    MachineAdmission::default(),
                    CompletedSource::default(),
                )
                .await;
            }
        };
        let mut clean = completed(GIB, 5);
        clean.peak_process = None;
        observe(clean.clone(), CompletionKind::Succeeded).await;
        observe(rustc_killed(GIB, 16 * GIB, 0, 4), CompletionKind::Failed).await;
        assert_eq!(
            kills_on(db.clone(), &suite, &host).await.is_some(),
            class.is_compile_class(),
        );
        observe(rustc_killed(GIB, 16 * GIB, 0, 10), CompletionKind::Failed).await;
        clean.finished_at_unix_ms = 20;
        observe(clean.clone(), CompletionKind::SelectedNothing).await;
        assert!(kills_on(db.clone(), &suite, &host).await.is_some());
        observe(clean.clone(), CompletionKind::Succeeded).await;
        assert_eq!(
            kills_on(db.clone(), &suite, &host).await.is_some(),
            class.is_compile_class(),
        );
        clean.finished_at_unix_ms = 30;
        clean.build_job_processes = Some(BuildJobProcesses {
            processes: 8,
            largest_bytes: GIB,
            typical_bytes: GIB / 2,
        });
        observe(clean, CompletionKind::Succeeded).await;
        assert!(kills_on(db.clone(), &suite, &host).await.is_none());
    }
}

#[tokio::test]
async fn a_kill_beside_batch_siblings_is_crowded() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("suite-kills-siblings.db").await);
    let ub = context("bgsrv-ub-device:bgsrv-ub");
    observe_suite(
        db.clone(),
        Some("cairn/rust-tests"),
        CellCommandClass::CargoTest,
        &ub,
        &rustc_killed(3 * GIB, 13_000_000_000, 0, 1),
        CompletionKind::Failed,
        MachineAdmission {
            memory_brake: true,
            batch_siblings: 2,
        },
        CompletedSource::default(),
    )
    .await;
    let kills = kills_on(db, "cairn/rust-tests", &ub).await.unwrap();
    assert_eq!(kills.alone, 0);
    assert_eq!(kills.crowded.unwrap().most_co_resident, Some(2));
}

#[tokio::test]
async fn alone_kills_count_only_under_the_brake_state_they_happened_in() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("suite-kills-brake.db").await);
    let ub = context("bgsrv-ub-device:bgsrv-ub");
    let total = 13_000_000_000;
    for (memory_brake, at) in [(false, 1), (false, 2), (true, 3)] {
        observe_suite(
            db.clone(),
            Some("cairn/rust-tests"),
            CellCommandClass::CargoTest,
            &ub,
            &rustc_killed(3 * GIB, total, 0, at),
            CompletionKind::Failed,
            MachineAdmission {
                memory_brake,
                batch_siblings: 0,
            },
            CompletedSource::default(),
        )
        .await;
    }
    let kills = kills_on(db.clone(), "cairn/rust-tests", &ub).await.unwrap();
    assert_eq!((kills.alone, kills.memory_brake), (1, Some(true)));

    drop(Writing::of(&db));
    db.execute(
            "INSERT INTO suite_memory_evidence (suite_key, executor_class, os, arch, oom_kill_count, oom_machine_total_bytes, updated_at_unix_ms)
             VALUES ('cairn/class:cargoTest', ?1, ?2, ?3, 3, ?4, 1)",
            (
                ub.executor_class.clone(),
                ub.os.clone(),
                ub.arch.clone(),
                total as i64,
            ),
        )
        .await
        .unwrap();
    let legacy = kills_on(db, "cairn/class:cargoTest", &ub).await.unwrap();
    assert_eq!((legacy.alone, legacy.memory_brake), (3, None));
}

#[tokio::test]
async fn solo_ooms_keep_their_own_regime_and_survive_as_audit_evidence_after_recovery() {
    use cairn_common::executor_protocol::{BuildJobs, ExecutionAllocation, NoCapReason};

    let db = Arc::new(cairn_core_base::storage::migrated_test_db("suite-oom-regimes.db").await);
    let host = context("machine-device:machine");
    let suite = "cairn/rust-tests";
    let at_width = |mut metadata: CellExecutionMeta, jobs| {
        metadata.allocation = Some(
            ExecutionAllocation::uncapped(jobs, NoCapReason::CapNotImplemented, None, 1)
                .with_build_jobs(BuildJobs::new(jobs)),
        );
        metadata
    };
    let kill = |at, jobs, victim, bound, co_resident| {
        let mut metadata = at_width(rustc_killed(victim, 16 * GIB, co_resident, at), jobs);
        metadata.peak_rss_bytes = Some(10 * GIB + GIB / 2);
        metadata.peak_process = completed(8 * GIB, at).peak_process;
        if let Some(CommandStop::OomKilled { bound_bytes, .. }) = &mut metadata.stop {
            *bound_bytes = bound;
        }
        metadata
    };
    let observe = |metadata, kind, budget| {
        let db = db.clone();
        let host = host.clone();
        async move {
            observe_suite_with_budget(
                db,
                Some(suite),
                CellCommandClass::CargoTest,
                &host,
                &metadata,
                kind,
                MachineAdmission::default(),
                CompletedSource::default(),
                budget,
            )
            .await
        }
    };
    let resolve = || {
        resolve_process_demand(
            db.clone(),
            None,
            Some(suite),
            CellCommandClass::CargoTest,
            None,
            &host,
        )
    };
    let cap = 10 * GIB + 3 * GIB / 4;
    let first = kill(10, 2, 8 * GIB, Some(cap), 0);
    observe(first.clone(), CompletionKind::Failed, Some(12 * GIB)).await;
    observe(first, CompletionKind::Failed, Some(12 * GIB)).await;
    observe(
        kill(20, 2, 4 * GIB, Some(cap), 0),
        CompletionKind::Failed,
        Some(12 * GIB),
    )
    .await;
    observe(
        kill(30, 3, 3 * GIB, Some(12 * GIB), 0),
        CompletionKind::Failed,
        None,
    )
    .await;
    observe(
        kill(40, 2, 6 * GIB, Some(cap), 1),
        CompletionKind::Failed,
        None,
    )
    .await;
    observe(kill(50, 2, 6 * GIB, None, 0), CompletionKind::Failed, None).await;

    let evidence = resolve().await;
    let matching = evidence
        .matching_solo_oom(2, Some(16 * GIB), Some(cap), Some(12 * GIB), false)
        .unwrap();
    assert_eq!(matching.count, 2);
    assert_eq!(matching.killed_at_unix_ms, 20);
    assert_eq!(matching.victim_bytes, Some(4 * GIB));
    assert_eq!(matching.tree_bytes, Some(10 * GIB + GIB / 2));
    assert_eq!(matching.bound_bytes, Some(cap));
    assert_eq!(matching.process.unwrap().bytes, 8 * GIB);
    assert_eq!(
        evidence
            .matching_solo_oom(3, Some(16 * GIB), Some(12 * GIB), None, false)
            .unwrap()
            .count,
        1
    );
    assert!(evidence
        .matching_solo_oom(1, Some(16 * GIB), Some(cap), Some(12 * GIB), false)
        .is_none());
    assert!(evidence
        .matching_solo_oom(2, Some(16 * GIB), Some(cap + 1), Some(12 * GIB), false)
        .is_none());
    assert!(evidence
        .matching_solo_oom(2, Some(16 * GIB), Some(cap), Some(12 * GIB), true)
        .is_none());
    assert!(evidence
        .matching_solo_oom(2, Some(16 * GIB), None, Some(12 * GIB), false)
        .is_none());
    assert!(evidence
        .matching_solo_oom(2, Some(17 * GIB), Some(cap), Some(12 * GIB), false)
        .is_none());
    assert!(evidence
        .matching_solo_oom(2, Some(16 * GIB), Some(cap), Some(13 * GIB), false)
        .is_none());

    let mut clean = at_width(completed(4 * GIB, 25), 2);
    clean.build_job_processes = Some(BuildJobProcesses {
        processes: 8,
        largest_bytes: 4 * GIB,
        typical_bytes: 2 * GIB,
    });
    let peer = context("peer-device:peer");
    observe_suite_with_budget(
        db.clone(),
        Some(suite),
        CellCommandClass::CargoTest,
        &peer,
        &clean,
        CompletionKind::Succeeded,
        MachineAdmission::default(),
        CompletedSource::default(),
        Some(16 * GIB),
    )
    .await;
    assert!(resolve()
        .await
        .matching_solo_oom(2, Some(16 * GIB), Some(cap), Some(12 * GIB), false)
        .is_none());
    assert!(resolve()
        .await
        .matching_solo_oom(3, Some(16 * GIB), Some(12 * GIB), None, false)
        .is_some());

    clean.finished_at_unix_ms = 35;
    observe(clean, CompletionKind::Succeeded, Some(cap)).await;
    observe(
        kill(34, 2, 7 * GIB, Some(cap), 0),
        CompletionKind::Failed,
        None,
    )
    .await;
    assert!(resolve().await.solo_ooms.is_empty());

    observe(
        kill(60, 2, 7 * GIB, Some(cap), 0),
        CompletionKind::Failed,
        Some(12 * GIB),
    )
    .await;
    assert!(resolve()
        .await
        .matching_solo_oom(2, Some(16 * GIB), Some(cap), Some(12 * GIB), false)
        .is_some());
    forget_kills_on(&db, "machine").await.unwrap();
    observe(
        kill(61, 2, 7 * GIB, Some(cap), 0),
        CompletionKind::Failed,
        None,
    )
    .await;
    assert!(resolve().await.solo_ooms.is_empty());
    let audited = db
        .query_all(
            "SELECT killed_at_unix_ms FROM memory_kill_events WHERE scope_key=?1
               AND solo_oom_json IS NOT NULL ORDER BY killed_at_unix_ms",
            (suite,),
            |row| Ok(row.get::<i64>(0)?),
        )
        .await
        .unwrap();
    assert_eq!(audited, vec![10, 20, 30, 34, 60, 61]);
}

#[tokio::test]
async fn repaired_forgets_the_machines_kills_and_only_its() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("suite-kills-repaired.db").await);
    let sp1 = context("bginf-sp1-device:bginf-sp1");
    let sp2 = context("bginf-sp2-device:bginf-sp2");
    for machine in [&sp1, &sp2] {
        for at in [1, 2] {
            observe_suite(
                db.clone(),
                Some("cairn/rust-tests"),
                CellCommandClass::CargoTest,
                machine,
                &rustc_killed(3 * GIB, 130_000_000_000, 0, at),
                CompletionKind::Failed,
                MachineAdmission::default(),
                CompletedSource::default(),
            )
            .await;
        }
    }
    assert_eq!(forget_kills_on(&db, "bginf-sp1").await.unwrap(), 1);
    assert_eq!(kills_on(db.clone(), "cairn/rust-tests", &sp1).await, None);
    assert_eq!(
        kills_on(db, "cairn/rust-tests", &sp2)
            .await
            .map(|kills| kills.alone),
        Some(2)
    );
}
