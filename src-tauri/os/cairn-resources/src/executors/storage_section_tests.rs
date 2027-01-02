use super::machine::render_executor;
use super::storage::holdings::render_node_storage;
use super::tests::inspection;
use cairn_common::executor_protocol::{
    DiskAccounting, DiskCategoryAccounting, DiskHealthStatus, DiskPathUsage,
    ExternalCacheBreakdown, MachineVolume, OccupiedTreeSkip, QuarantineTargetStrip, SkippedEntry,
    SkippedEntryOperation, SkippedEntryReason, StoragePressureBand, StoragePressureOutcome,
    StoragePressureReport,
};
use cairn_common::wire_vocabulary::Measurement;

const GIB: u64 = 1024 * 1024 * 1024;

fn tight_local() -> cairn_common::executor_protocol::ExecutorInspection {
    let mut executor = inspection("local", true);
    let at = executor.captured_at_unix_ms;
    executor.health.disk.status = DiskHealthStatus::Tight;
    executor.health.disk.watermark_bytes = 2 * GIB;
    executor.health.disk.critical_free_bytes = 16 * GIB;
    executor.health.disk.pressure_free_bytes = 64 * GIB;
    executor.health.machine.volume = Measurement::measured(
        at,
        MachineVolume {
            total_inodes: None,
            free_inodes: None,
            total_bytes: 1_800 * GIB,
            free_bytes: 54 * GIB,
        },
    );
    executor.health.machine.disk_accounting = Measurement::measured(
        at.saturating_sub(120_000),
        DiskAccounting {
            used_bytes: 346 * GIB,
            categories: DiskCategoryAccounting {
                retired_homes_bytes: 0,
                managed_objects_bytes: 0,
                live_cells_bytes: 24 * GIB,
                warm_caches_bytes: 0,
                external_managed_caches_bytes: 93 * GIB,
                quarantines_bytes: 104 * GIB,
                discards_bytes: 0,
                temporary_other_bytes: 125 * GIB,
                node_scratch_bytes: 0,
                execution_output_bytes: 0,
                former_build_root_bytes: 0,
                external_caches: ExternalCacheBreakdown::default(),
            },
            other_top: vec![DiskPathUsage {
                path: "cairn.db".into(),
                bytes: 16 * GIB,
            }],
            ..DiskAccounting::default()
        },
    );
    executor
}

#[test]
fn node_storage_names_each_node_and_never_reads_unmeasured_as_zero() {
    use cairn_common::executor_protocol::NodeStorageUsage;
    const GIB: u64 = 1 << 30;
    const HOUR: u64 = 60 * 60 * 1000;
    let captured = 100 * HOUR;
    let nodes = vec![
        NodeStorageUsage {
            scratch_id: "a".into(),
            owner_uri: "cairn://p/cairn/7909/1/builder".into(),
            scratch_bytes: Some(2 * GIB),
            cache_bytes: Some(40 * GIB),
            dirty: true,
            holds: 1,
            close_requested_at_unix_ms: Some(captured - 30 * HOUR),
        },
        NodeStorageUsage {
            scratch_id: "b".into(),
            ..NodeStorageUsage::default()
        },
    ];
    let mut out = String::new();
    render_node_storage(&mut out, " on the build volume", Some(&nodes), captured);
    assert!(
            out.contains("- Node storage on the build volume (logical bytes): 2 nodes · scratch 2.0 GiB · node caches 40.0 GiB · 1 not yet measured"),
            "{out}"
        );
    assert!(
            out.contains("cairn://p/cairn/7909/1/builder: scratch 2.0 GiB · cache 40.0 GiB · scratch holds writes not yet sent to the runner · held by 1 live process · node closed"),
            "{out}"
        );
    assert!(
        out.contains("past its 24 h cleanup target and still retried"),
        "{out}"
    );
    assert!(
        out.contains(
            "scratch b (owner not recorded): scratch not yet measured · cache not yet measured"
        ),
        "{out}"
    );
    let mut silent = String::new();
    render_node_storage(&mut silent, "", None, captured);
    assert!(silent.is_empty(), "an older executor reports no nodes");
}

#[test]
#[allow(clippy::redundant_closure_call)]
fn storage_names_inodes_and_a_full_host_temp_filesystem() {
    use cairn_common::executor_protocol::{DiskHealthStatus, HostTempVolume};
    const TABLE: u64 = 1_048_576;
    let mut executor = tight_local();
    let captured = executor.captured_at_unix_ms;
    let volume = |free_inodes: Option<u64>| {
        Measurement::measured(
            captured,
            MachineVolume {
                total_bytes: 1_800 * GIB,
                free_bytes: 540 * GIB,
                total_inodes: free_inodes.map(|_| TABLE),
                free_inodes,
            },
        )
    };
    executor.health.machine.volume = volume(Some(0));
    executor.health.disk.status = DiskHealthStatus::Full;
    executor.health.machine.host_temp = Some(Measurement::measured(
        captured,
        HostTempVolume {
            path: "/tmp".into(),
            filesystem: Some("tmpfs".into()),
            total_bytes: 63 * GIB,
            free_bytes: 60 * GIB,
            total_inodes: Some(TABLE),
            free_inodes: Some(0),
        },
    ));
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains("- Host temp: /tmp (tmpfs 63.0 GiB) is out of inodes: 0 free of 1,048,576. Its holders are unattributed: fenced Cairn work can write here beside the host's other users."),
            "{rendered}"
        );
    assert!(!rendered.contains("other tenants"), "{rendered}");
}

#[test]
fn storage_guard_lines_name_floor_latch_and_freshness_without_inventing_zero() {
    use cairn_common::executor_protocol::{GuardAdmission, GuardedVolume, StorageGuardReport};
    let mut executor = tight_local();
    let captured = executor.captured_at_unix_ms;
    assert!(render_executor(&executor).contains("- Storage guard: not reported by this executor\n"));
    executor.health.machine.storage_guard = Some(StorageGuardReport {
        write_coverage: Vec::new(),
        observed_at_unix_ms: captured - 1_000,
        registrations: 2,
        sample_period_ms: 1_000,
        freshness_ms: 5_000,
        inventory_age_ms: Some(400),
        inventory_error: None,
        quiet_resident_episodes: Vec::new(),
        volumes: vec![
            GuardedVolume {
                volume: Some("dev:64769".into()),
                roots: vec!["/tmp".into()],
                admission: GuardAdmission::Closed,
                total_bytes: Some(63 * GIB),
                free_bytes: Some(5 * GIB),
                threshold_bytes: Some(6 * GIB),
                resume_bytes: Some(7 * GIB),
                reserved_bytes: 2 * GIB,
                sample_age_ms: Some(1_000),
                sample_gap_ms: Some(1_300),
                scheduling_delay_ms: Some(300),
                ..GuardedVolume::default()
            },
            GuardedVolume {
                roots: vec!["/mnt/stuck".into()],
                error: Some("capacity worker disconnected".into()),
                ..GuardedVolume::default()
            },
        ],
    });
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains("- Storage guard: 2 registrations, sampling every 1.0 s; a reading older than 5.0 s holds admission\n")
                && rendered.contains("  - /tmp: admission CLOSED; 5.0 GiB free of 63.0 GiB, floor 6.0 GiB (reopens at 7.0 GiB), 2.0 GiB reserved; sampled 2s ago, gap 1.3 s, 300 ms late\n")
                && rendered.contains("  - /mnt/stuck: admission held: no fresh sample; free space not sampled; never sampled; last probe failed: capacity worker disconnected\n"),
            "{rendered}"
        );
}

#[test]
fn the_storage_section_names_thresholds_categories_and_what_is_not_cairns() {
    let rendered = render_executor(&tight_local());
    assert!(
        rendered.contains(
            "Cairn holds 346.0 GiB (logical bytes, accounting 2m ago): live cells 24.0 GiB"
        ) && rendered.contains("external caches 93.0 GiB")
            && rendered.contains("quarantines 104.0 GiB")
            && rendered.contains("other 125.0 GiB (cairn.db 16.0 GiB)"),
        "{rendered}"
    );
}

#[test]
fn unreclaimable_holdings_and_a_former_build_root_are_named() {
    use cairn_common::executor_protocol::{UnreclaimableHolding, UnreclaimableReason};
    let mut executor = tight_local();
    let at = executor.captured_at_unix_ms;
    let mut accounting = executor
        .health
        .machine
        .disk_accounting
        .value()
        .unwrap()
        .clone();
    accounting.categories.former_build_root_bytes = 252 * GIB;
    accounting.unreclaimable = vec![
        UnreclaimableHolding {
            path: "jj-stores".into(),
            bytes: 129 * GIB,
            newest_modified_unix_ms: Some(at - 5 * 60_000),
            reason: UnreclaimableReason::Undecided,
            owner: Some("performance".into()),
            issue: Some("cairn://p/cairn/6757".into()),
        },
        UnreclaimableHolding {
            path: "mystery".into(),
            bytes: 2 * GIB,
            newest_modified_unix_ms: None,
            reason: UnreclaimableReason::Unclaimed,
            owner: None,
            issue: None,
        },
    ];
    accounting.unreclaimable_truncated = 1;
    executor.health.machine.disk_accounting = Measurement::measured(at, accounting);
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "- Unreclaimable holdings: 3 (131.0 GiB; no retention rule reaches these bytes)\n\
                 \x20 - `jj-stores`: 129.0 GiB, last written 5m ago, undecided, owner performance, rule owed by cairn://p/cairn/6757\n\
                 \x20 - `mystery`: 2.0 GiB, last written unknown, unclaimed\n\
                 \x20 - and 1 more not listed\n"
            ),
            "{rendered}"
        );
}

#[test]
fn each_former_build_root_is_named_with_where_its_retirement_stands() {
    use cairn_common::executor_protocol::{
        FormerBuildRootBytes, FormerBuildRootReport, FormerBuildRootState,
    };
    let mut executor = tight_local();
    let at = executor.captured_at_unix_ms;
    let mut accounting = executor
        .health
        .machine
        .disk_accounting
        .value()
        .unwrap()
        .clone();
    accounting.categories.former_build_root_bytes = 12 * GIB;
    executor.health.machine.disk_accounting = Measurement::measured(at, accounting);
    executor.health.machine.former_build_roots = vec![
        FormerBuildRootReport {
            root: "/Users/m/.cairn".into(),
            home: true,
            state: FormerBuildRootState::Held,
            first_retired_at_unix_ms: at - 10 * 60_000,
            last_pass_at_unix_ms: Some(at - 5 * 60_000),
            measured_at_unix_ms: Some(at - 5 * 60_000),
            measurement_complete: true,
            bytes: FormerBuildRootBytes {
                quarantines_bytes: 3 * GIB,
                ..FormerBuildRootBytes::default()
            },
            held_until_unix_ms: Some(at + 3 * 86_400_000),
            detail: None,
            reclaimed_bytes: 250 * GIB,
        },
        FormerBuildRootReport {
            root: "/Volumes/Old".into(),
            home: false,
            state: FormerBuildRootState::Unavailable,
            first_retired_at_unix_ms: at - 60_000,
            last_pass_at_unix_ms: Some(at - 60_000),
            measured_at_unix_ms: None,
            measurement_complete: false,
            bytes: FormerBuildRootBytes::default(),
            held_until_unix_ms: None,
            detail: Some("/Volumes/Old is not reachable".into()),
            reclaimed_bytes: 0,
        },
    ];
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "- Former build root /Volumes/Old: not yet measured; unavailable; nothing under it is touched until it is reachable as itself (/Volumes/Old is not reachable). Reclaimed"
            ),
            "{rendered}"
        );
}

#[test]
fn a_restarted_executor_shows_the_last_walks_names_as_restored() {
    use cairn_common::executor_protocol::{
        RestoredHoldings, UnreclaimableHolding, UnreclaimableReason,
    };
    let mut executor = tight_local();
    let at = executor.captured_at_unix_ms;
    executor.health.machine.disk_accounting = Measurement::default();
    executor.health.machine.restored_holdings = Some(RestoredHoldings {
        measured_at_unix_ms: at - 10 * 60_000,
        other_top: vec![DiskPathUsage {
            path: "jj-stores".into(),
            bytes: 129 * GIB,
        }],
        unreclaimable: vec![UnreclaimableHolding {
            path: "jj-stores".into(),
            bytes: 129 * GIB,
            newest_modified_unix_ms: None,
            reason: UnreclaimableReason::Undecided,
            owner: Some("performance".into()),
            issue: Some("cairn://p/cairn/6757".into()),
        }],
        former_build_root_bytes: 0,
        quarantines_bytes: 0,
    });
    let rendered = render_executor(&executor);
    assert!(
        rendered.contains(
            "- As of the last walk (restored), 10m ago: largest other jj-stores 129.0 GiB\n"
        ),
        "{rendered}"
    );
    executor
        .health
        .machine
        .restored_holdings
        .as_mut()
        .unwrap()
        .quarantines_bytes = 3 * GIB;
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "- As of the last walk (restored), 10m ago: quarantines 3.0 GiB; largest other jj-stores 129.0 GiB\n"
            ),
            "{rendered}"
        );
}

#[test]
fn the_storage_section_names_the_build_root_present_absent_and_pending() {
    use cairn_common::executor_protocol::{
        BuildVolumeReport, BuildVolumeState, SuspendedCellReport,
    };
    use cairn_common::wire_vocabulary::Measurement;
    const TIB: u64 = 1024 * GIB;
    let mut executor = tight_local();
    let at = executor.captured_at_unix_ms;
    executor.health.build_volume = Some(BuildVolumeReport {
        root: "/Volumes/Builds/cairn".into(),
        state: BuildVolumeState::Present {
            mount_point: Some("/Volumes/Builds".into()),
        },
        since_unix_ms: at,
        suspended_cells: Vec::new(),
        readopted_cells: 2,
    });
    executor.health.machine.build_volume = Some(Measurement::measured(
        at,
        MachineVolume {
            total_inodes: None,
            free_inodes: None,
            total_bytes: 36 * TIB / 10,
            free_bytes: 32 * TIB / 10,
        },
    ));
    let present = render_executor(&executor);
    #[allow(clippy::single_element_loop)]
        for expected in [
            "- Build root: /Volumes/Builds/cairn — present on volume /Volumes/Builds: 3.2 TiB free of 3.6 TiB",
        ] {
            assert!(present.contains(expected), "{expected}\n{present}");
        }

    executor.health.build_volume = Some(BuildVolumeReport {
        root: "/Volumes/Builds/cairn".into(),
        state: BuildVolumeState::Absent {
            reason: "the build volume is not mounted (marker not found)".into(),
        },
        since_unix_ms: at,
        suspended_cells: (0..7)
            .map(|index| SuspendedCellReport {
                project_id: "p".into(),
                cell_id: format!("slot-{index}"),
                holder: String::new(),
            })
            .collect(),
        readopted_cells: 0,
    });
    executor.health.machine.build_volume = None;
    let absent = render_executor(&executor);
    assert!(
            absent.contains("the build volume is not mounted (marker not found); this machine accepts no work that needs a cell until it returns; 7 cells suspended"),
            "{absent}"
        );

    assert_eq!(
            super::storage::render_pending_build_root(
                Some(std::path::Path::new("/Volumes/Builds/cairn")),
                None
            ),
            "- Build root change pending: configured /Volumes/Builds/cairn, in effect the home until the runner restarts\n"
        );
    assert_eq!(
        super::storage::render_pending_build_root(
            Some(std::path::Path::new("/Volumes/Builds/cairn")),
            Some("/Volumes/Builds/cairn")
        ),
        ""
    );
}

#[test]
fn partial_accounting_suppresses_the_not_cairns_inference() {
    let mut executor = tight_local();
    let at = executor.captured_at_unix_ms;
    let mut accounting = executor
        .health
        .machine
        .disk_accounting
        .value()
        .unwrap()
        .clone();
    accounting.skipped = vec![SkippedEntry {
        path: "build-slots/p/slot-3".into(),
        operation: SkippedEntryOperation::ReadMetadata,
        reason: SkippedEntryReason::PermissionDenied,
    }];
    executor.health.machine.disk_accounting = Measurement::measured(at, accounting);
    let rendered = render_executor(&executor);
    assert!(
        rendered.contains(
            "- Accounting skipped:\n  - `build-slots/p/slot-3` (ReadMetadata, PermissionDenied)\n"
        ),
        "{rendered}"
    );
}

#[test]
fn each_retired_executor_home_is_named_with_its_bytes_and_state() {
    use cairn_common::executor_protocol::{RetiredHomeAccounting, RetiredHomeState};
    let mut executor = tight_local();
    let at = executor.captured_at_unix_ms;
    let mut accounting = executor
        .health
        .machine
        .disk_accounting
        .value()
        .unwrap()
        .clone();
    let home = |path: &str, bytes: u64, state| RetiredHomeAccounting {
        path: path.into(),
        bytes,
        retired_at_unix_ms: at,
        state,
    };
    accounting.categories.retired_homes_bytes = 225 * GIB;
    accounting.retired_homes = vec![
        home(
            "/home/bleu/.cairn-executor",
            224 * GIB,
            RetiredHomeState::Reclaiming,
        ),
        home(
            "/home/bleu/.cairn-b",
            3 * GIB,
            RetiredHomeState::Held {
                pids: vec![1, 2, 3],
                unknown: false,
                detail: None,
            },
        ),
        home(
            "/home/bleu/.cairn",
            GIB,
            RetiredHomeState::RetainedRunnerState {
                bytes_freed: 37 * GIB,
                at_unix_ms: at,
            },
        ),
        home(
            "/Users/dev/.cairn-executor",
            0,
            RetiredHomeState::Reclaimed {
                bytes_freed: 193 * GIB,
                at_unix_ms: at,
            },
        ),
        home(
            "/srv/odd",
            GIB,
            RetiredHomeState::Refused {
                reason: "it is a symbolic link".into(),
            },
        ),
    ];
    executor.health.machine.disk_accounting = Measurement::measured(at, accounting);
    let rendered = render_executor(&executor);
    for expected in [
        "- Retired executor home /home/bleu/.cairn-executor (retired ",
        "1.0 GiB, left alone: it is a symbolic link",
    ] {
        assert!(
            rendered.contains(expected),
            "missing {expected:?} in {rendered}"
        );
    }
}

#[test]
fn volume_discards_name_their_owner_last_pass_resume_point_and_refusal() {
    use cairn_common::executor_protocol::{
        VolumeDiscardOwner, VolumeDiscardPass, VolumeDiscardProgress, VolumeDiscardRefusal,
        VolumeDiscardRefusalKind, VolumeDiscardReport, VolumeDiscardVolume,
    };
    const HOUR: u64 = 60 * 60 * 1_000;
    let mut executor = tight_local();
    let at = 1_800_000_000_000;
    executor.captured_at_unix_ms = at;
    executor.health.disk.volume_discards = Some(VolumeDiscardReport {
            owner: VolumeDiscardOwner::Executor,
            volumes: vec![
                VolumeDiscardVolume {
                    path: "/home/bleu/.cairn-exec".into(),
                    in_progress: None,
                    last_pass: Some(VolumeDiscardPass {
                        started_at_unix_ms: at - 3 * HOUR,
                        finished_at_unix_ms: at - 2 * HOUR,
                        total_bytes: 3_400 * GIB,
                        trimmed_bytes: 3_000 * GIB,
                        busy_ms: 480_000,
                    }),
                    refusal: None,
                    next_due_unix_ms: Some(at + 166 * HOUR),
                },
                VolumeDiscardVolume {
                    path: "/cairn-data".into(),
                    in_progress: Some(VolumeDiscardProgress {
                        started_at_unix_ms: at - HOUR,
                        next_offset_bytes: 64 * GIB,
                        total_bytes: 1_024 * GIB,
                        trimmed_bytes: 60 * GIB,
                        busy_ms: 30_000,
                    }),
                    last_pass: None,
                    refusal: Some(VolumeDiscardRefusal {
                        kind: VolumeDiscardRefusalKind::NotPermitted,
                        detail: "Fix, as root: `sudo scripts/setup-self-hosted-runner-linux.sh --executor-user bleu`".into(),
                        at_unix_ms: at - 60_000,
                        retry_after_unix_ms: at + 23 * HOUR,
                    }),
                    next_due_unix_ms: Some(at + 23 * HOUR),
                },
            ],
        });
    let rendered = render_executor(&executor);
    #[allow(clippy::single_element_loop)]
        for expected in [
            "  - `/cairn-data`: no pass has reached the end yet; pass started 1h ago at 64.0 GiB of 1.0 TiB, 60.0 GiB discarded so far, resuming at the next idle window; NOT PERMITTED 1m ago: Fix, as root: `sudo scripts/setup-self-hosted-runner-linux.sh --executor-user bleu` (asks again at the next attach or in 23h)\n",
        ] {
            assert!(
                rendered.contains(expected),
                "missing {expected:?} in {rendered}"
            );
        }
}

#[test]
fn external_caches_are_the_lever_left_only_when_no_cell_in_use_holds_space() {
    use cairn_common::executor_protocol::{StorageWithheld, StorageWithheldReason};
    let mut executor = tight_local();
    let at = executor.captured_at_unix_ms;
    let withheld = |reason, bytes, unmeasured| StorageWithheld {
        reason,
        bytes,
        count: 1,
        unmeasured,
    };
    let caches = withheld(StorageWithheldReason::CachesOwnerRetained, 3 * GIB, false);
    let cell = |bytes, unmeasured| withheld(StorageWithheldReason::LeasedCells, bytes, unmeasured);
    let mut render = |withheld: Vec<StorageWithheld>| {
        executor.health.disk.pressure = Some(StoragePressureReport {
            cause: Default::default(),
            at_unix_ms: at - 60_000,
            band: StoragePressureBand::Pressure,
            target_bytes: 10 * GIB,
            free_bytes_before: 38 * GIB,
            free_bytes_after: 38 * GIB,
            reclaimed_by_rung: Vec::new(),
            outcome: StoragePressureOutcome::Unrelieved,
            rearm_below_free_bytes: Some(30 * GIB),
            held_bytes: withheld.iter().map(|held| held.bytes).sum(),
            withheld,
            occupied_skips: Vec::new(),
        });
        render_executor(&executor)
    };

    let idle = render(vec![caches]);
    assert!(
        idle.contains("- Next action: 3.0 GiB in external caches"),
        "{idle}"
    );
    assert!(idle.contains("is the lever left"), "{idle}");

    let measured = render(vec![cell(163 * GIB, false), caches]);
    assert!(!measured.contains("is the lever left"), "{measured}");
    for expected in [
        "- Not reclaimed: 163.0 GiB in 1 cell in use",
        "- Next action: the operator can trim 3.0 GiB in external caches",
        "another pass early if enough of the space in cells in use goes idle",
        "when enough of the space in cells in use goes idle",
    ] {
        assert!(
            measured.contains(expected),
            "missing {expected:?}:\n{measured}"
        );
    }

    let small = render(vec![cell(GIB, false), caches]);
    assert!(
        small.contains("- Next action: the operator can trim 3.0 GiB"),
        "a cell too small to re-arm the pass is not worth waiting for:\n{small}"
    );

    let unmeasured = render(vec![cell(0, true)]);
    assert!(
        unmeasured.contains("- Not reclaimed: at least 0 B in 1 cell in use"),
        "{unmeasured}"
    );
    assert!(
        !unmeasured.contains("the operator can trim"),
        "{unmeasured}"
    );
}

#[test]
fn occupancy_skips_name_their_rule_and_strips_name_what_they_did_not_consult() {
    use cairn_common::executor_protocol::{OccupancyLineageReport, OccupancyRule, WithheldProcess};
    let mut executor = tight_local();
    let at = executor.captured_at_unix_ms;
    let skip = |rule, pid: Option<u32>, process: Option<&str>| OccupiedTreeSkip {
        path: "build-slots/cairn/slot-1.quarantine-1".into(),
        pid,
        unknown: !matches!(
            rule,
            OccupancyRule::Cwd | OccupancyRule::Executable | OccupancyRule::OpenFile
        ),
        rule: Some(rule),
        process: process.map(Into::into),
        executable: None,
        held_path: None,
        container: None,
    };
    let skips = vec![
            (
                OccupiedTreeSkip {
                    held_path: Some("target/debug/deps/libcairn.rlib".into()),
                    ..skip(OccupancyRule::OpenFile, Some(4411), Some("cargo"))
                },
                "occupied by pid 4411 (cargo): open file target/debug/deps/libcairn.rlib; released when it closes or exits",
            ),
            (
                OccupiedTreeSkip {
                    executable: Some("/usr/bin/sudo".into()),
                    container: Some("coalition 19563".into()),
                    ..skip(OccupancyRule::WithheldInLineage, Some(4414), Some("sudo"))
                },
                "occupancy unknown: pid 4414 (sudo, /usr/bin/sudo) withholds its descriptors and runs in the executor's own coalition 19563; released when it exits",
            ),
        ];
    executor.health.disk.pressure = Some(StoragePressureReport {
        cause: Default::default(),
        at_unix_ms: at - 60_000,
        band: StoragePressureBand::Pressure,
        target_bytes: 10 * GIB,
        free_bytes_before: 58 * GIB,
        free_bytes_after: 58 * GIB,
        reclaimed_by_rung: Vec::new(),
        outcome: StoragePressureOutcome::Unrelieved,
        rearm_below_free_bytes: None,
        held_bytes: 0,
        withheld: Vec::new(),
        occupied_skips: skips.iter().map(|(skip, _)| skip.clone()).collect(),
    });
    let login = |pid| WithheldProcess {
        pid,
        name: Some("login".into()),
        executable: Some("/usr/bin/login".into()),
        container: "coalition 803".into(),
    };
    executor.health.disk.quarantine_targets_stripped = vec![QuarantineTargetStrip {
        path: "build-slots/cairn/slot-1268.quarantine-1".into(),
        bytes: 22 * GIB,
        at_unix_ms: at - 60_000,
        withheld_outside_lineage: vec![login(20461), login(6751)],
        withheld_outside_lineage_truncated: 0,
    }];
    executor.health.disk.occupancy_lineage = Some(OccupancyLineageReport {
        current: Some("coalition 19563".into()),
        containers: vec!["coalition 4759".into(), "coalition 19563".into()],
        unknown: None,
    });

    let rendered = render_executor(&executor);
    for (_, line) in &skips {
        assert!(
            rendered.contains(&format!("`build-slots/cairn/slot-1.quarantine-1` {line}")),
            "missing {line:?}:\n{rendered}"
        );
    }
    assert!(
            rendered.contains(
                "`build-slots/cairn/slot-1268.quarantine-1` 22.0 GiB 1m ago; not consulted: pid 20461 login (/usr/bin/login, coalition 803), pid 6751 login (/usr/bin/login, coalition 803), withheld by the kernel, and outside the executor's lineage or in another cell's command cgroup"
            ),
            "{rendered}"
        );
    assert!(
        rendered.contains(
            "- Occupancy lineage: coalition 19563; earlier launches this boot: coalition 4759"
        ),
        "{rendered}"
    );

    executor.health.disk.occupancy_lineage = Some(OccupancyLineageReport {
        unknown: Some("coalition info: Operation not permitted".into()),
        ..OccupancyLineageReport::default()
    });
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "- Occupancy lineage: unknown (coalition info: Operation not permitted); any process whose holdings the kernel withholds makes a quarantine's occupancy unknown"
            ),
            "{rendered}"
        );
}
