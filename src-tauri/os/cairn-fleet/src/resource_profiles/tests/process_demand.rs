use super::*;

#[tokio::test]
async fn unreadable_memory_queries_preserve_independent_evidence() {
    let db =
        Arc::new(cairn_core_base::storage::migrated_test_db("unreadable-memory-queries.db").await);
    let here = context("device:executor");
    let id = identity("unreadable");
    let prior = ResourceReservation {
        memory_bytes: 2 * GIB,
        ..ResourceReservation::default()
    };
    let duration = DurationContext {
        class: CellCommandClass::CargoTest,
        warmth: ExecutionWarmth::Cold,
        now_unix_ms: 10,
    };
    let empty = resolve_process_demand(
        db.clone(),
        Some(&id),
        Some("cairn/rust-tests"),
        CellCommandClass::CargoTest,
        None,
        &here,
    )
    .await;
    assert!(empty.unreadable_memory.is_empty());
    assert!(empty.unmeasured_compile);

    observe_completed(
        db.clone(),
        Some(&id),
        CellCommandClass::CargoTest,
        &here,
        &completed(8 * GIB, 1),
        CompletionKind::Succeeded,
        CompletedSource::default(),
    )
    .await;
    record_memory_kill(
        db.clone(),
        &id,
        &here,
        MemoryKill {
            victim_resident_bytes: 9 * GIB,
            killed_at_unix_ms: 2,
            alone_on_machine_bytes: None,
            event: None,
        },
    )
    .await
    .unwrap();
    observe_suite(
        db.clone(),
        Some("cairn/rust-tests"),
        CellCommandClass::CargoTest,
        &here,
        &completed(12 * GIB, 1),
        CompletionKind::Succeeded,
        MachineAdmission::default(),
        CompletedSource::default(),
    )
    .await;

    for (table, column, query) in [
        (
            "command_resource_profiles",
            "process_peak_name",
            "identity_process_peak",
        ),
        ("suite_memory_evidence", "slot_trees_json", "suite_evidence"),
        (
            "suite_memory_evidence",
            "upper_process_peak_bytes",
            "class_prior",
        ),
        (
            "command_resource_profiles",
            "upper_disk_delta_bytes",
            "fleet_prior",
        ),
    ] {
        let sql = format!("ALTER TABLE {table} RENAME COLUMN {column} TO unavailable_column");
        drop(Writing::of(&db));
        db.write(move |conn| {
            let sql = sql.clone();
            Box::pin(async move {
                conn.execute(&sql, ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let failures = if query == "fleet_prior" {
            let resolved = resolve_reservation(
                db.clone(),
                Some(&id),
                &here,
                prior.clone(),
                Some(64 * GIB),
                duration,
            )
            .await;
            assert_eq!(resolved.reservation.memory_bytes, prior.memory_bytes);
            assert_eq!(
                resolved.reservation.source,
                ResourceReservationSource::Unmeasured
            );
            resolved.rationale.unreadable_memory
        } else {
            let (identity, suite) = if query == "class_prior" {
                (None, "cold/rust-tests")
            } else {
                (Some(&id), "cairn/rust-tests")
            };
            let evidence = resolve_process_demand(
                db.clone(),
                identity,
                Some(suite),
                CellCommandClass::CargoTest,
                None,
                &here,
            )
            .await;
            if query == "identity_process_peak" {
                assert_eq!(evidence.demand.as_ref().unwrap().peak_bytes, 12 * GIB);
            } else if query == "suite_evidence" {
                assert_eq!(evidence.demand.as_ref().unwrap().peak_bytes, 9 * GIB);
                assert_eq!(
                    evidence.slot_tree_for(1),
                    None,
                    "an unreadable slot tree prices nothing"
                );
                let resolved = resolve_reservation(
                    db.clone(),
                    Some(&id),
                    &here,
                    prior.clone(),
                    Some(64 * GIB),
                    duration,
                )
                .await;
                assert!(
                    resolved.reservation.memory_bytes >= 9 * GIB,
                    "successful kill floor remains"
                );
                assert!(resolved.rationale.memory_kill.is_some());
                assert!(
                    resolved.rationale.unreadable_memory.is_empty(),
                    "missing slot columns do not fail fleet tree/disk reads"
                );
            } else {
                assert!(evidence.unmeasured_compile);
                assert!(evidence.demand.is_none());
            }
            evidence.unreadable_memory
        };
        let failure = failures
            .iter()
            .find(|failure| failure.query == query)
            .unwrap_or_else(|| panic!("{query} was hidden: {failures:?}"));
        assert_eq!(failure.error_class, "schema");
        assert!(failure.error.contains(column), "{failure:?}");
        let sql = format!("ALTER TABLE {table} RENAME COLUMN unavailable_column TO {column}");
        drop(Writing::of(&db));
        db.write(move |conn| {
            let sql = sql.clone();
            Box::pin(async move {
                conn.execute(&sql, ()).await?;
                Ok(())
            })
        })
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn ad_hoc_test_tail_does_not_price_other_commands() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("ad-hoc-test-tail.db").await);
    let here = context("fedora:fedora");
    let class = CellCommandClass::CargoTest;
    let narrow = narrow_class_suite_key("cairn", class);
    let command = ad_hoc_identity("cairn", "bun run test:rust -p cairn-common", class).unwrap();
    let other = ad_hoc_identity("cairn", "bun run test:rust -p cairn-config", class).unwrap();
    let meta = CellExecutionMeta {
        test_phase: Some(TestPhaseMeasurement {
            entered_at_unix_ms: 1,
            peak_bytes: GIB,
            concurrent_tests: 1,
        }),
        ..completed(6 * GIB, 2)
    };
    observe_completed(
        db.clone(),
        Some(&command),
        class,
        &here,
        &meta,
        CompletionKind::Succeeded,
        CompletedSource::default(),
    )
    .await;
    for (identity, executor, expected) in [
        (&command, here, Some(GIB)),
        (&command, context("bbs:bbs"), None),
        (&other, context("fedora:fedora"), None),
    ] {
        let evidence = resolve_process_demand(
            db.clone(),
            Some(identity),
            Some(&narrow),
            class,
            None,
            &executor,
        )
        .await;
        use cairn_common::executor_protocol::{lane_memory_charge, LanePhase};

        let mut resolved = resolve_reservation(
            db.clone(),
            Some(identity),
            &executor,
            ResourceReservation {
                memory_bytes: 6 * GIB,
                ..ResourceReservation::default()
            },
            None,
            DurationContext {
                class,
                warmth: ExecutionWarmth::Cold,
                now_unix_ms: meta.finished_at_unix_ms,
            },
        )
        .await;
        resolved.process_evidence = evidence;
        resolved.charge_measured_peak(None, 2);
        let reservation = resolved.reservation;
        assert_eq!(
            reservation.test_phase.map(|phase| phase.peak_bytes),
            expected
        );
        let whole = reservation.memory_charge_bytes();
        let charge = |phase| lane_memory_charge(&reservation, phase, None).0;
        assert_eq!(charge(None), whole);
        let tail = charge(Some(LanePhase::Test {
            since_unix_ms: 1,
            tests: 1,
        }));
        assert_eq!(tail < whole, expected.is_some());
        assert_eq!(charge(Some(LanePhase::Compile)), whole);
    }
}

#[tokio::test]
async fn the_largest_process_is_learned_and_only_rises() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-rises.db").await);
    let fedora = context("fedora:fedora");
    let id = identity("rust-tests-a");
    let suite = suite_key("cairn", Some(&id), CellCommandClass::CargoTest);
    for (peak, at, test_peak, concurrent_tests) in
        [(10 * GIB, 1, 4 * GIB, 8), (4 * GIB, 2, 3 * GIB, 2)]
    {
        let meta = CellExecutionMeta {
            test_phase: Some(TestPhaseMeasurement {
                entered_at_unix_ms: at,
                peak_bytes: test_peak,
                concurrent_tests,
            }),
            ..completed(peak, at)
        };
        observe_suite(
            db.clone(),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            &fedora,
            &meta,
            CompletionKind::Succeeded,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
        observe_completed(
            db.clone(),
            Some(&id),
            CellCommandClass::CargoTest,
            &fedora,
            &meta,
            CompletionKind::Succeeded,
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
        &fedora,
    )
    .await
    .demand
    .unwrap();
    assert_eq!(demand.peak_bytes, 10 * GIB);
    assert_eq!(demand.name.as_deref(), Some("rustc"));
    assert_eq!(demand.measured_on.as_deref(), Some("fedora:fedora"));
    let test_phase = |machine: &str| {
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
            .test_phase
        }
    };
    assert_eq!(
        test_phase("fedora:fedora").await,
        Some(TestPhaseEvidence {
            peak_bytes: 4 * GIB,
            bytes_per_concurrent_test: 3 * GIB / 2,
        })
    );
    assert_eq!(
        test_phase("bbs:bbs").await,
        None,
        "a test phase measured on fedora does not speak for another machine"
    );
}

#[tokio::test]
async fn a_never_seen_identity_inherits_its_suites_process() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-suite.db").await);
    let fedora = context("fedora:fedora");
    let seen = identity("rust-tests-a");
    let suite = suite_key("cairn", Some(&seen), CellCommandClass::CargoTest);
    observe_suite(
        db.clone(),
        suite.as_deref(),
        CellCommandClass::CargoTest,
        &fedora,
        &completed(10 * GIB, 1),
        CompletionKind::Succeeded,
        MachineAdmission::default(),
        CompletedSource::default(),
    )
    .await;
    let unseen = identity("rust-tests-b");
    let demand = resolve_process_demand(
        db.clone(),
        Some(&unseen),
        suite.as_deref(),
        CellCommandClass::CargoTest,
        None,
        &context("bgsrv-ub-device:bgsrv-ub"),
    )
    .await
    .demand
    .unwrap();
    assert_eq!(demand.peak_bytes, 10 * GIB);
    assert_eq!(demand.basis, ProcessDemandBasis::ThisPlatform);
    let mac = ProfileContext {
        os: "macos".into(),
        arch: "aarch64".into(),
        ..fedora
    };
    let borrowed = resolve_process_demand(
        db,
        Some(&unseen),
        suite.as_deref(),
        CellCommandClass::CargoTest,
        None,
        &mac,
    )
    .await
    .demand
    .expect("another platform's compiler stands in");
    assert_eq!(borrowed.peak_bytes, 10 * GIB);
    assert_eq!(
        borrowed.basis,
        ProcessDemandBasis::OtherPlatform {
            platform: "linux x86_64".into()
        }
    );
}

#[tokio::test]
async fn an_unmeasured_platform_borrows_then_falls_to_the_class_prior() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-borrow.db").await);
    let ub = context("bgsrv-ub-device:bgsrv-ub");
    let spark = ProfileContext {
        arch: "aarch64".into(),
        ..context("bginf-sp1-device:bginf-sp1")
    };
    let compile = CommandResourceIdentity {
        suite: Some("workspace-compile".into()),
        ..identity("workspace-compile-a")
    };
    let compile_suite = suite_key("cairn", Some(&compile), CellCommandClass::CargoCheck);
    let resolve = |identity: CommandResourceIdentity, class| {
        let db = db.clone();
        let suite = suite_key("cairn", Some(&identity), class);
        let ub = ub.clone();
        async move {
            resolve_process_demand(db, Some(&identity), suite.as_deref(), class, None, &ub).await
        }
    };

    let nothing = resolve(compile.clone(), CellCommandClass::CargoCheck).await;
    assert_eq!(nothing.demand, None);
    assert!(
        nothing.unmeasured_compile,
        "a Rust compile measured nowhere"
    );
    let vitest = CommandResourceIdentity {
        suite: None,
        ..identity("vitest")
    };
    assert!(
        !resolve(vitest.clone(), CellCommandClass::Vitest)
            .await
            .unmeasured_compile,
        "only a Rust compile is owed a prior"
    );

    observe_suite(
        db.clone(),
        Some("cairn/rust-tests"),
        CellCommandClass::CargoTest,
        &ub,
        &completed(9 * GIB, 1),
        CompletionKind::Succeeded,
        MachineAdmission::default(),
        CompletedSource::default(),
    )
    .await;
    let prior = resolve(compile.clone(), CellCommandClass::CargoCheck)
        .await
        .demand
        .expect("the class prior");
    assert_eq!(prior.peak_bytes, 9 * GIB);
    assert_eq!(prior.suite.as_deref(), Some("rust-tests"));
    assert_eq!(
        prior.basis,
        ProcessDemandBasis::ClassPrior {
            platform: None,
            compiles: None
        }
    );
    assert_eq!(
        resolve(vitest, CellCommandClass::Vitest).await.demand,
        None,
        "a class prior is for Rust compiles"
    );

    for (id, peak) in [(&compile, 12 * GIB)] {
        observe_completed(
            db.clone(),
            Some(id),
            CellCommandClass::CargoTest,
            &spark,
            &completed(peak, 2),
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
    }
    observe_suite(
        db.clone(),
        compile_suite.as_deref(),
        CellCommandClass::CargoTest,
        &spark,
        &completed(10 * GIB, 2),
        CompletionKind::Succeeded,
        MachineAdmission::default(),
        CompletedSource::default(),
    )
    .await;
    let borrowed = resolve(compile.clone(), CellCommandClass::CargoCheck)
        .await
        .demand
        .expect("borrowed from aarch64");
    assert_eq!(borrowed.peak_bytes, 12 * GIB, "the largest on any platform");
    assert_eq!(
        borrowed.measured_on.as_deref(),
        Some("bginf-sp1-device:bginf-sp1")
    );
    assert_eq!(
        borrowed.basis,
        ProcessDemandBasis::OtherPlatform {
            platform: "aarch64".into()
        }
    );

    observe_suite(
        db.clone(),
        compile_suite.as_deref(),
        CellCommandClass::CargoTest,
        &context("bbs-device:bbs"),
        &completed(8 * GIB, 3),
        CompletionKind::Succeeded,
        MachineAdmission::default(),
        CompletedSource::default(),
    )
    .await;
    let here = resolve(compile, CellCommandClass::CargoCheck)
        .await
        .demand
        .unwrap();
    assert_eq!(here.peak_bytes, 8 * GIB);
    assert_eq!(here.basis, ProcessDemandBasis::ThisPlatform);
}

#[tokio::test]
async fn a_class_suite_stands_in_only_for_an_unmeasured_identity() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-class.db").await);
    let fedora = context("fedora:fedora");
    let class = suite_key("cairn", None, CellCommandClass::CargoTest);
    assert_eq!(suite_key("cairn", None, CellCommandClass::Other), None);
    observe_suite(
        db.clone(),
        class.as_deref(),
        CellCommandClass::CargoTest,
        &fedora,
        &completed(10 * GIB, 1),
        CompletionKind::Failed,
        MachineAdmission::default(),
        CompletedSource::default(),
    )
    .await;
    let stand_in = resolve_process_demand(
        db.clone(),
        None,
        class.as_deref(),
        CellCommandClass::CargoTest,
        None,
        &fedora,
    )
    .await
    .demand
    .expect("an unmeasured command's class speaks for it");
    assert_eq!(stand_in.peak_bytes, 10 * GIB);
    assert_eq!(
        stand_in.basis,
        ProcessDemandBasis::ClassPrior {
            platform: None,
            compiles: None
        },
        "a class's peak is not a measurement of this command"
    );
    let windows = ProfileContext {
        os: "windows".into(),
        ..context("bgsrv-win-device:bgsrv-win")
    };
    let borrowed = resolve_process_demand(
        db.clone(),
        None,
        class.as_deref(),
        CellCommandClass::CargoTest,
        None,
        &windows,
    )
    .await
    .demand
    .expect("another platform's class peak stands in");
    assert_eq!(
        borrowed.basis,
        ProcessDemandBasis::ClassPrior {
            platform: Some("linux x86_64".into()),
            compiles: None,
        }
    );
    let small = CommandResourceIdentity {
        suite: None,
        ..identity("cargo-test-p-small")
    };
    observe_completed(
        db.clone(),
        Some(&small),
        CellCommandClass::CargoTest,
        &fedora,
        &completed(GIB, 2),
        CompletionKind::Succeeded,
        CompletedSource::default(),
    )
    .await;
    assert_eq!(
        resolve_process_demand(
            db,
            Some(&small),
            class.as_deref(),
            CellCommandClass::CargoTest,
            None,
            &fedora,
        )
        .await
        .demand
        .map(|demand| demand.peak_bytes),
        Some(GIB)
    );
}

#[tokio::test]
async fn an_unmeasured_narrow_compile_stands_on_narrow_compiles() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-narrow.db").await);
    let fedora = context("fedora:fedora");
    let class = CellCommandClass::CargoTest;
    let heavy_suite = suite_key("cairn", None, class).unwrap();
    let narrow_suite = narrow_class_suite_key("cairn", class);
    assert_eq!(narrow_suite, "cairn/class:cargoTest:narrow");
    let observe = |suite: String, peak: u64| {
        let (db, fedora) = (db.clone(), fedora.clone());
        async move {
            observe_suite(
                db,
                Some(&suite),
                class,
                &fedora,
                &completed(peak, 1),
                CompletionKind::Succeeded,
                MachineAdmission::default(),
                CompletedSource::default(),
            )
            .await;
        }
    };
    let resolve = |command: &str, suite: String| {
        let (db, fedora) = (db.clone(), fedora.clone());
        let identity = ad_hoc_identity("cairn", command, class).unwrap();
        async move {
            let demand =
                resolve_process_demand(db, Some(&identity), Some(&suite), class, None, &fedora)
                    .await
                    .demand
                    .expect("a compile is priced on something");
            (demand.peak_bytes, demand.suite, demand.basis)
        }
    };
    let prior = ProcessDemandBasis::ClassPrior {
        platform: None,
        compiles: None,
    };
    observe(heavy_suite.clone(), 30 * GIB).await;

    assert_eq!(
        resolve("cargo test -p cairn-common", narrow_suite.clone()).await,
        (30 * GIB, Some("class:cargoTest".into()), prior.clone())
    );

    observe("cairn/rust-tests:narrow".into(), 5 * GIB).await;
    assert_eq!(
        resolve(
            "bun run test:rust -p cairn-config --test x",
            narrow_suite.clone()
        )
        .await,
        (5 * GIB, Some("rust-tests:narrow".into()), prior.clone())
    );
    assert_eq!(
        resolve("cargo build -p cairn-common", narrow_suite.clone()).await,
        (5 * GIB, Some("rust-tests:narrow".into()), prior.clone())
    );
    assert_ne!(
        ad_hoc_identity("cairn", "cargo build -p cairn-common", class),
        ad_hoc_identity(
            "cairn",
            "cargo build -p cairn-common && bun run build",
            class
        )
    );
    assert_eq!(
        resolve("cargo test -p cairn-core", heavy_suite.clone())
            .await
            .0,
        30 * GIB
    );

    for command in [
        "cd src-tauri && cargo test -p cairn-common",
        "CARGO_BUILD_JOBS=4 bun run test:rust -p cairn-config -E 'test(foo)'",
    ] {
        assert_eq!(resolve(command, narrow_suite.clone()).await.0, 5 * GIB);
    }
    assert_eq!(
        resolve("cargo test --workspace", heavy_suite.clone())
            .await
            .0,
        30 * GIB
    );

    observe(narrow_suite.clone(), 6 * GIB).await;
    assert_eq!(
        resolve("cargo test -p cairn-common", narrow_suite.clone())
            .await
            .0,
        6 * GIB
    );

    observe_completed(
        db.clone(),
        Some(&ad_hoc_identity("cairn", "cargo test -p cairn-common", class).unwrap()),
        CellCommandClass::CargoTest,
        &fedora,
        &completed(GIB, 2),
        CompletionKind::Succeeded,
        CompletedSource::default(),
    )
    .await;
    assert_eq!(
        resolve("cargo test -p cairn-common", narrow_suite).await,
        (GIB, None, ProcessDemandBasis::ThisPlatform)
    );
}

#[tokio::test]
async fn a_command_measured_on_linux_speaks_for_itself_on_windows() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-ad-hoc.db").await);
    let fedora = context("fedora:fedora");
    let windows = ProfileContext {
        os: "windows".into(),
        ..context("bgsrv-win-device:bgsrv-win")
    };
    let class = suite_key("cairn", None, CellCommandClass::CargoTest);
    observe_suite(
        db.clone(),
        class.as_deref(),
        CellCommandClass::CargoTest,
        &windows,
        &completed(30 * GIB, 1),
        CompletionKind::Succeeded,
        MachineAdmission::default(),
        CompletedSource::default(),
    )
    .await;
    let small = ad_hoc_identity(
        "cairn",
        "cargo test -p cairn-codec --lib",
        CellCommandClass::CargoTest,
    )
    .unwrap();
    let suite = suite_key("cairn", Some(&small), CellCommandClass::CargoTest);
    assert_eq!(suite, class, "an ad-hoc identity's suite is its class");
    observe_completed(
        db.clone(),
        Some(&small),
        CellCommandClass::CargoTest,
        &fedora,
        &completed(2 * GIB / 5, 2),
        CompletionKind::Succeeded,
        CompletedSource::default(),
    )
    .await;
    let demand = resolve_process_demand(
        db,
        Some(&small),
        suite.as_deref(),
        CellCommandClass::CargoTest,
        None,
        &windows,
    )
    .await
    .demand
    .expect("measured on Linux");
    assert_eq!(demand.peak_bytes, 2 * GIB / 5);
    assert_eq!(
        demand.basis,
        ProcessDemandBasis::OtherPlatform {
            platform: "linux x86_64".into()
        }
    );
}

#[tokio::test]
#[allow(clippy::single_element_loop)]
async fn an_unnamed_peak_is_unattributed_never_a_single_process() {
    let db = Arc::new(cairn_core_base::storage::migrated_test_db("process-peak-unnamed.db").await);
    let peak = 16_751_935_488;
    let unnamed = CellExecutionMeta {
        peak_process: Some(PeakProcess {
            bytes: peak,
            name: None,
        }),
        ..completed(peak, 1)
    };
    for host in [context("fedora:fedora")] {
        let id = identity("rust-tests-whole");
        let suite = suite_key("cairn", Some(&id), CellCommandClass::CargoTest);
        observe_suite(
            db.clone(),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            &host,
            &unnamed,
            CompletionKind::Succeeded,
            MachineAdmission::default(),
            CompletedSource::default(),
        )
        .await;
        observe_completed(
            db.clone(),
            Some(&id),
            CellCommandClass::CargoTest,
            &host,
            &unnamed,
            CompletionKind::Succeeded,
            CompletedSource::default(),
        )
        .await;
        let evidence = resolve_process_demand(
            db.clone(),
            Some(&id),
            suite.as_deref(),
            CellCommandClass::CargoTest,
            None,
            &host,
        )
        .await;
        assert_eq!(evidence.demand, None, "{}: no single process", host.os);
        let tree = evidence.unattributed.expect("the tree's peak is kept");
        assert_eq!(tree.peak_bytes, peak);
        assert_eq!(
            tree.measured_on.as_deref(),
            Some(host.executor_class.as_str())
        );
    }
}
