use super::*;

fn reading(bytes: u64, tree_at: Option<u64>, built_from_nothing: bool) -> PeakReading {
    PeakReading {
        bytes,
        name: Some("rustc".into()),
        tree_committed_at_unix_ms: tree_at,
        built_from_nothing,
        compiled: built_from_nothing,
        representative_class_compile: false,
        finished_at_unix_ms: 0,
        killed: false,
    }
}

fn whole(bytes: u64, finished: u64, built_from_nothing: bool, compiled: bool) -> PeakReading {
    PeakReading {
        bytes,
        name: Some("rustc".into()),
        tree_committed_at_unix_ms: Some(DAY_MS + finished),
        built_from_nothing,
        compiled,
        representative_class_compile: false,
        finished_at_unix_ms: finished,
        killed: false,
    }
}

fn standing_at_30() -> PlatformPeak {
    PlatformPeak {
        standing: Some(30 * GIB),
        standing_tree_at: Some(DAY_MS),
        ..PlatformPeak::default()
    }
}

fn last_step(readings: impl IntoIterator<Item = PeakReading>, streak: bool) -> PeakStep {
    let mut held = standing_at_30();
    let mut step = PeakStep::Unrelated;
    for reading in readings {
        step = held.step(&reading, PeakPolicy::Legacy { streak });
        match step {
            PeakStep::Lower { counts, compiled } => held.fold(PlatformPeak {
                from_nothing: u32::from(counts),
                compiled: u32::from(compiled),
                since: compiled.then_some(reading.finished_at_unix_ms),
                lower: Some((reading.bytes, reading.name.clone())),
                lower_tree_at: reading.tree_committed_at_unix_ms,
                ..PlatformPeak::default()
            }),
            PeakStep::Superseded { .. } => break,
            _ => {}
        }
    }
    step
}

#[test]
fn a_figure_ages_out_after_a_week_of_whole_compiles_with_one_from_nothing() {
    let base = 10 * DAY_MS;
    let n = u64::from(PEAK_AGED_AFTER_COMPILES);
    let span = 8 * DAY_MS / (n - 1);
    let readings = || {
        [
            whole(22 * GIB, base, false, true),
            whole(20 * GIB, base + span, true, true),
        ]
        .into_iter()
        .chain((2..n).map(move |k| whole(18 * GIB, base + k * span, false, true)))
    };
    for streak in [true, false] {
        assert_eq!(
            last_step(readings(), streak),
            PeakStep::Superseded {
                bytes: 22 * GIB,
                name: Some("rustc".into()),
                tree_at: DAY_MS + base + (n - 1) * span,
                by: Supersession::Aged,
            },
            "streak applies: {streak}"
        );
    }
}

#[test]
fn aging_needs_a_week_ten_whole_compiles_and_one_from_nothing() {
    let base = 10 * DAY_MS;
    let n = u64::from(PEAK_AGED_AFTER_COMPILES);
    let over = |days: u64, from_nothing_at: Option<u64>| {
        (0..n).map(move |k| {
            whole(
                20 * GIB,
                base + k * days * DAY_MS / (n - 1),
                Some(k) == from_nothing_at,
                true,
            )
        })
    };
    assert!(matches!(
        last_step(over(8, Some(0)), false),
        PeakStep::Superseded { .. }
    ));
    assert!(
        matches!(last_step(over(6, Some(0)), false), PeakStep::Lower { .. }),
        "ten whole compiles inside a week age nothing"
    );
    assert!(
        matches!(last_step(over(8, None), false), PeakStep::Lower { .. }),
        "a week of warm compiles with none built from nothing ages nothing"
    );
    assert!(
        matches!(
            last_step(over(8, None).take(n as usize - 1), false),
            PeakStep::Lower { .. }
        ),
        "nine whole compiles age nothing"
    );
    let no_ops = (0..200u64).map(|k| {
        let cold = k % 50 == 0;
        whole(20 * GIB, base + k * 30 * DAY_MS / 199, cold, cold)
    });
    assert!(
        matches!(last_step(no_ops, false), PeakStep::Lower { .. }),
        "a month of warm no-ops beside a few runs built from nothing ages nothing"
    );

    let no_op = |finished| whole(20 * GIB, finished, false, false);
    let early = over(1, Some(0)).chain([no_op(base + 8 * DAY_MS)]);
    assert!(
        matches!(last_step(early, false), PeakStep::Lower { .. }),
        "ten whole compiles in a day, then a no-op a week later"
    );
    let late = [no_op(base)]
        .into_iter()
        .chain(over(1, Some(0)).map(|reading| PeakReading {
            finished_at_unix_ms: reading.finished_at_unix_ms + 8 * DAY_MS,
            ..reading
        }));
    assert!(
        matches!(last_step(late, false), PeakStep::Lower { .. }),
        "a no-op, then ten whole compiles in a day a week later"
    );
}

#[test]
fn a_peak_is_superseded_only_by_enough_runs_built_from_nothing_on_newer_source() {
    let held = PlatformPeak {
        standing: Some(10 * GIB),
        standing_tree_at: Some(DAY_MS),
        ..PlatformPeak::default()
    };
    assert_eq!(
        held.step(
            &reading(4 * GIB, None, true),
            PeakPolicy::Legacy { streak: true }
        ),
        PeakStep::Unrelated,
        "an undated run says nothing about newer source"
    );
    assert_eq!(
        held.step(
            &reading(4 * GIB, Some(DAY_MS), true),
            PeakPolicy::Legacy { streak: true }
        ),
        PeakStep::Unrelated,
        "the figure's own source is not newer than itself"
    );
    let almost = PlatformPeak {
        from_nothing: PEAK_SUPERSEDED_AFTER - 1,
        lower: Some((5 * GIB, Some("rustc".into()))),
        lower_tree_at: Some(3 * DAY_MS),
        ..held.clone()
    };
    let undated = PlatformPeak {
        standing_tree_at: None,
        ..almost
    };
    assert!(matches!(
        undated.step(
            &reading(4 * GIB, Some(1), true),
            PeakPolicy::Legacy { streak: true }
        ),
        PeakStep::Superseded { .. }
    ));
}

#[test]
fn only_a_whole_compile_on_a_fresh_cell_is_built_from_nothing() {
    use cairn_common::executor_protocol::CellOrigin;
    let cold = from_nothing(4 * GIB, 1);
    let built_as = |class, meta: &CellExecutionMeta, kind, source| {
        PeakSource::of(meta, class, kind, source).built_from_nothing
    };
    let built = |meta: &CellExecutionMeta, kind, source| {
        built_as(CellCommandClass::CargoTest, meta, kind, source)
    };
    assert!(built(&cold, CompletionKind::Succeeded, dated(1)));
    assert!(
        !built(
            &cold,
            CompletionKind::Succeeded,
            CompletedSource {
                began_on_the_cell: false,
                ..dated(1)
            }
        ),
        "a later batch item began on what the first built"
    );
    assert!(
        !built(&cold, CompletionKind::Failed, dated(1)),
        "a failure before its tests may have stopped short of the largest unit"
    );
    let tested = CellExecutionMeta {
        test_phase: Some(TestPhaseMeasurement {
            entered_at_unix_ms: 1,
            peak_bytes: GIB,
            concurrent_tests: 1,
        }),
        ..cold.clone()
    };
    assert!(
        built(&tested, CompletionKind::Failed, dated(1)),
        "a lane whose tests failed compiled everything first"
    );
    let warm = CellExecutionMeta {
        warmth: Some(ExecutionWarmth::PreparedWarmSlot),
        ..cold.clone()
    };
    assert!(!built(&warm, CompletionKind::Succeeded, dated(1)));
    let cloned = CellExecutionMeta {
        cell_origin: Some(CellOrigin {
            cell_id: "slot-7".into(),
            provenance: CellProvenance::Seeded {
                seed: CellSeed::Clone {
                    source_cell_id: "slot-3".into(),
                    source_holder: None,
                    source_commit: "abc".into(),
                    distance: None,
                    cloned_at_unix_ms: 0,
                    clone_ms: 0,
                },
            },
            warmth: Some(ExecutionWarmth::Cold),
            class_age_ms: None,
        }),
        ..cold.clone()
    };
    assert!(
        !built(&cloned, CompletionKind::Succeeded, dated(1)),
        "a clone carries its sibling's build products"
    );
    let fragment = CellExecutionMeta {
        build_job_processes: Some(BuildJobProcesses {
            processes: 3,
            largest_bytes: GIB,
            typical_bytes: GIB,
        }),
        ..cold.clone()
    };
    assert!(!built(&fragment, CompletionKind::Succeeded, dated(1)));

    let censusless = CellExecutionMeta {
        build_job_processes: None,
        ..cold
    };
    for class in [
        CellCommandClass::CargoCheck,
        CellCommandClass::CargoTest,
        CellCommandClass::CargoClippy,
        CellCommandClass::ReleaseBuild,
    ] {
        for meta in [&fragment, &censusless] {
            assert!(
                !built_as(class, meta, CompletionKind::Succeeded, dated(1)),
                "{class:?} is held to the job floor"
            );
        }
    }
    for class in [
        CellCommandClass::Other,
        CellCommandClass::Build,
        CellCommandClass::Typecheck,
        CellCommandClass::Vitest,
    ] {
        for meta in [&fragment, &censusless] {
            assert!(
                built_as(class, meta, CompletionKind::Succeeded, dated(1)),
                "{class:?} is not held to the job floor"
            );
        }
        assert!(
            !built_as(class, &warm, CompletionKind::Succeeded, dated(1)),
            "{class:?} must still be cold"
        );
        assert!(
            !built_as(class, &cloned, CompletionKind::Succeeded, dated(1)),
            "{class:?} must still be uncloned"
        );
        assert!(
            !built_as(class, &censusless, CompletionKind::Failed, dated(1)),
            "{class:?} must still run to its end"
        );
    }
}

#[test]
fn standing_timestamp_comes_from_rows_at_the_platform_peak() {
    let row = |bytes, tree_at| PlatformPeak {
        standing: Some(bytes),
        standing_tree_at: Some(tree_at),
        ..PlatformPeak::default()
    };
    for rows in [[row(4, 30), row(33, 10)], [row(33, 10), row(4, 30)]] {
        let mut held = PlatformPeak::default();
        for row in rows {
            held.fold(row);
        }
        assert_eq!((held.standing, held.standing_tree_at), (Some(33), Some(10)));
        held.fold(row(33, 20));
        assert_eq!(held.standing_tree_at, Some(20));
    }
}

#[test]
fn a_kill_at_or_above_standing_is_raised() {
    let held = standing_at_30();
    for bytes in [30 * GIB, 31 * GIB] {
        let mut reading = whole(bytes, 2, true, true);
        reading.killed = true;
        assert_eq!(
            held.step(&reading, PeakPolicy::Legacy { streak: false }),
            PeakStep::Raised
        );
        assert_eq!(
            PlatformPeak::default().step(&reading, PeakPolicy::Legacy { streak: false }),
            PeakStep::Raised
        );
    }
}
