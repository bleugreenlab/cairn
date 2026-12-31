use super::*;

const BASE_COMMIT: &str = "70a193f86e1ae4fdf1cdaa21fbd99767765bb01e";
const SEALED_COMMIT: &str = "66f3d9e875a1c4f0a1b2c3d4e5f60718293a4b5c";
const DEV_INSTANCE_COMMIT: &str = "2255c68e6b01afcca30d6cd21c646fba4d9ee0ef";

fn dev_instance_cell(
    cell_id: &str,
    selector: &str,
    owner_ref: Option<CellOwnerRef>,
    template: &PersistentCellState,
) -> PersistentCellState {
    let mut processes = std::collections::BTreeMap::new();
    processes.insert(
        "dev-instance".to_string(),
        sample_resident_process(ResidentProcessKind::DevInstance {
            source_terminal_session_id: None,
        }),
    );
    PersistentCellState {
        cell_id: cell_id.into(),
        residency: Some(CellResidency {
            dev_setup_memory_bytes: 0,
            shared_memory_acquisitions: Vec::new(),
            retirement: None,
            holder: ResidencyHolder::DevInstance {
                instance_id: format!("project:{selector}"),
            },
            owner_ref,
            selector: Some(selector.into()),
            events: Vec::new(),
            ..template
                .residency
                .clone()
                .expect("template holds a residency")
        }),
        occupancy: CellOccupancy {
            command: None,
            command_ownership: None,
            draining: None,
            processes,
            clone_source: None,
        },
        ..template.clone()
    }
}

fn service_cell(cell_id: &str, template: &PersistentCellState) -> PersistentCellState {
    let mut processes = std::collections::BTreeMap::new();
    processes.insert(
        "imsg-watch".to_string(),
        sample_resident_process(ResidentProcessKind::Service {
            name: "iMessage channel".into(),
            role: "watch".into(),
        }),
    );
    PersistentCellState {
        cell_id: cell_id.into(),
        residency: Some(CellResidency {
            dev_setup_memory_bytes: 0,
            shared_memory_acquisitions: Vec::new(),
            retirement: None,
            holder: ResidencyHolder::Service {
                service_id: "channel-imessage".into(),
            },
            repository: RepositoryLocator::ScratchOnly {
                owner_id: "channel-imessage".into(),
            },
            owner_ref: None,
            selector: None,
            events: Vec::new(),
            ..template
                .residency
                .clone()
                .expect("template holds a residency")
        }),
        occupancy: CellOccupancy {
            command: None,
            command_ownership: None,
            draining: None,
            processes,
            clone_source: None,
        },
        ..template.clone()
    }
}

fn fully_populated_health_snapshot() -> SubstrateHealthSnapshot {
    let reservation = ResourceReservation {
        stated: None,
        memory_bytes: 32,
        disk_growth_bytes: 64,
        concurrency_units: 1,
        source: ResourceReservationSource::Learned,
        measured_peak_bytes: None,
        cargo_worker_demand_bytes: None,
        test_phase: None,
        admission: Default::default(),
    };
    let learned_estimate = LearnedResourceEstimate {
        sample_count: 5,
        upper_duration_ms: Some(1),
        upper_peak_rss_bytes: Some(2),
        upper_disk_growth_bytes: Some(3),
    };
    let owner = CellOwnerRef {
        project_id: "project".into(),
        project_key: Some("CAIRN".into()),
        issue_number: Some(3195),
        job_id: Some("job".into()),
        execution_seq: Some(1),
        node_kind: Some("builder".into()),
    };
    let substrate_state = ExecutorSubstrateEvidence {
        state: ExecutorSubstrateState::ExecutionRunning,
        since_unix_ms: 1,
        last_progress_unix_ms: 2,
        diagnostic: Some("running".into()),
        queue_depth: Some(1),
        queue_position: Some(0),
        active_cell_count: Some(1),
        oldest_running_started_at_unix_ms: Some(3),
    };
    let bounded = BoundedDurationSummary {
        sample_count: 1,
        p50_ms: Some(0),
        p95_ms: Some(1),
        max_ms: Some(2),
    };
    let inventory = CellInventoryHealth {
        authority: InventoryAuthorityState::Authoritative,
        checked_out_count: 2,
        held_count: 1,
        idle_count: 1,
        idle_retention_budget_per_project: 16,
        idle_retention_budget_total: 16,
        idle_retention_pressured: false,
        excess_idle_count: 0,
        transient_occupancy: 1,
        resident_occupancy: 2,
        active_transient_reservation: reservation.clone(),
        active_resident_reservation: reservation.clone(),
        retirement_in_progress: false,
        sweep_status: StorageSweepStatus::Completed,
        last_reclaimed_cell_id: Some("slot-1".into()),
        last_reclaimed_at_unix_ms: Some(4),
        last_reclaimed_bytes: Some(5),
    };
    let host = HostHealth {
        native_dev_host_eligible: Some(false),
        executor_unit_memory: None,
        shared_memory: None,
        pressure: Some(HostPressureEvidence {
            conditions: vec![
                HostPressureCondition::MemoryAvailable {
                    available_bytes: 1,
                    floor_bytes: 2,
                    owed_bytes: 3,
                    alone_beside: None,
                    owing: vec![OwingWork {
                        subject: LiveUsageSubject::Command {
                            request_id: "request-1".into(),
                            attempt_id: "attempt-1".into(),
                        },
                        cell_id: "slot-1".into(),
                        command: Some("cargo check".into()),
                        charge_bytes: 4,
                        resident_bytes: Some(1),
                        phase: None,
                    }],
                    total_bytes: Some(8),
                },
                HostPressureCondition::MemoryStall {
                    full_avg10_millis: 230,
                    entry_millis: 100,
                    clear_millis: 20,
                    stalled_since_unix_ms: 3,
                    measured_at_unix_ms: 4,
                },
                HostPressureCondition::DiskFree {
                    inodes: None,
                    free_bytes: 3,
                    floor_bytes: 4,
                },
                HostPressureCondition::ResidentOccupancy {
                    process_count: 2,
                    reservation: reservation.clone(),
                },
            ],
        }),
        cpu_admission: StallInstrumentHealth {
            state: StallInstrumentState::Pressured,
            reading: Some(0.94),
            state_since_unix_ms: Some(3),
            measured_at_unix_ms: Some(4),
        },
        cpu_lowered_wait: StallInstrumentHealth {
            state: StallInstrumentState::Accepting,
            reading: Some(0.12),
            state_since_unix_ms: Some(3),
            measured_at_unix_ms: Some(4),
        },
        lowered_cpu: Measurement::measured(
            4,
            LoweredCpu {
                window_ms: 5_000,
                cpu_ms: 10_000,
                runnable_ms: 11_400,
                performance_cpu_ms: Some(6_000),
                trees: 2,
            },
        ),
        memory_admission: StallInstrumentHealth {
            state: StallInstrumentState::Pressured,
            reading: Some(0.23),
            state_since_unix_ms: Some(3),
            measured_at_unix_ms: Some(4),
        },
        disk_write_arms: DiskWriteArms {
            stall: StallInstrumentHealth {
                state: StallInstrumentState::Pressured,
                reading: Some(0.102),
                state_since_unix_ms: Some(3),
                measured_at_unix_ms: Some(4),
            },
            latency: StallInstrumentHealth {
                state: StallInstrumentState::Accepting,
                reading: Some(12.0),
                state_since_unix_ms: Some(1),
                measured_at_unix_ms: Some(4),
            },
            last_pressured_unix_ms: Some(3),
        },
        logical_cores: Some(10),
        pipe_health: Some({
            let mut evidence = crate::pipe_health::PipeHealth::new(true);
            evidence.observe(Measurement::measured(
                7,
                crate::pipe_health::PipeCapacity {
                    accepted_bytes: 512,
                    at_least: false,
                },
            ));
            evidence
        }),
        tokio_worker_count: Some(4),
        tokio_alive_tasks: Some(12),
        tokio_global_queue_depth: Some(0),
        inference_engines: Measurement::measured(
            6,
            vec![EngineMemoryReading {
                name: "cairn-inkling-r0".into(),
                root_pid: Some(28_993),
                root_start: Some("Tue Dec 1 10:44:27 2026".into()),
                members: 1,
                bytes: Some(17_003_132_344),
                peak_bytes: Some(25_555_000_000),
                source: EngineMemorySource::DarwinPhysFootprintTree,
                state: EngineMemoryState::Complete,
                live_usage: None,
            }],
        ),
        engine_live_usage: Some(Measurement::measured(
            6,
            vec![EngineRankUsage {
                name: "cairn-inkling-r0".into(),
                root_pid: Some(28_993),
                root_start: Some("1796456263:120000".into()),
                container_id: None,
                members: 1,
                membership_complete: true,
                inside_executor_unit: None,
                usage: EngineLiveUsage {
                    measured_at_unix_ms: 6,
                    cpu: Some(EngineCpuWindow {
                        window_cpu_ms: 7_500,
                        window_ms: 5_000,
                        window_start_unix_ms: 1,
                        window_end_unix_ms: 6,
                    }),
                    unified_footprint_bytes: Some(17_003_132_344),
                    ..EngineLiveUsage::default()
                },
            }],
        )),
        io_pressure: Measurement::measured(
            5,
            IoPressure {
                full_avg10_millis: 235,
                full_avg60_millis: 190,
                slowest_device: Some(DeviceWriteLatency {
                    device: "nvme1n1".into(),
                    mean_write_ms: Some(4_200),
                    writes: 10,
                    in_flight: 4,
                    window_ms: 15_000,
                }),
                build_device: Some(DeviceLoad {
                    device: "nvme0n1".into(),
                    busy_permille: 820,
                    write_bytes_per_sec: 56_000_000,
                    mean_write_ms: Some(150),
                    stalled: false,
                    in_flight: 12,
                    window_ms: 5_000,
                }),
            },
        ),
        memory_pressure: Measurement::measured(
            5,
            MemoryPressure {
                full_avg10_millis: 850,
                full_avg60_millis: 925,
            },
        ),
        gpus: Measurement::measured(
            6,
            vec![
                GpuDevice {
                    index: 0,
                    vendor: GpuVendor::Nvidia,
                    model: "NVIDIA GeForce RTX 4090".into(),
                    uuid: Some("GPU-ab12".into()),
                    cores: None,
                    memory: MeasurementReading::Measured {
                        value: GpuMemory::Discrete {
                            used_bytes: 1,
                            total_bytes: 2,
                        },
                    },
                    utilization_millis: MeasurementReading::Measured { value: 870 },
                },
                GpuDevice {
                    index: 0,
                    vendor: GpuVendor::Apple,
                    model: "Apple M4 Pro".into(),
                    uuid: None,
                    cores: Some(16),
                    memory: MeasurementReading::Measured {
                        value: GpuMemory::Unified {
                            gpu_allocated_bytes: MeasurementReading::Measured { value: 3 },
                            source: UnifiedAllocationSource::AppleDriverInUse,
                            pool: MeasurementReading::Measured {
                                value: UnifiedPool::CgroupLimited { limit_bytes: 4 },
                            },
                            apertures: None,
                            wired_limit_bytes: None,
                        },
                    },
                    utilization_millis: MeasurementReading::Unavailable {
                        reason: MeasurementGap::SamplingFailed,
                        detail: Some("no Device Utilization %".into()),
                    },
                },
                GpuDevice {
                    index: 0,
                    vendor: GpuVendor::Amd,
                    model: "AMD Radeon 8060S Graphics".into(),
                    uuid: None,
                    cores: None,
                    memory: MeasurementReading::Measured {
                        value: GpuMemory::Unified {
                            gpu_allocated_bytes: MeasurementReading::Measured { value: 5 },
                            source: UnifiedAllocationSource::AmdgpuGtt,
                            pool: MeasurementReading::Measured {
                                value: UnifiedPool::HostMemory,
                            },
                            wired_limit_bytes: None,
                            apertures: Some(GpuApertures {
                                carve_out: MeasurementReading::Measured {
                                    value: GpuCarveOut {
                                        used_bytes: 6,
                                        total_bytes: 7,
                                    },
                                },
                                mappable_limit_bytes: MeasurementReading::Measured { value: 8 },
                            }),
                        },
                    },
                    utilization_millis: MeasurementReading::Measured { value: 0 },
                },
            ],
        ),
        interconnects: Measurement::measured(
            7,
            vec![
                Interconnect {
                    kind: InterconnectKind::Roce,
                    device: "rocep1s0f1".into(),
                    port: 1,
                    active: true,
                    rate_gbps: 200,
                    netdev: Some("enp1s0f1np1".into()),
                    addresses: vec!["10.0.1.1/24".into()],
                },
                Interconnect {
                    kind: InterconnectKind::InfiniBand,
                    device: "mlx5_0".into(),
                    port: 1,
                    active: false,
                    rate_gbps: 100,
                    netdev: None,
                    addresses: Vec::new(),
                },
            ],
        ),
    };
    let machine = MachineTelemetry {
        outside_cpu: Measurement::default(),
        host_temp: None,
        storage_guard: None,
        build_volume: None,
        build_disk_accounting: None,
        restored_holdings: None,
        former_build_roots: Vec::new(),
        cpu: Measurement::measured(
            40,
            CpuPressure {
                utilization: 1.5,
                user: 1.125,
                system: 0.375,
                logical_cores: 10,
                clusters: None,
            },
        ),
        memory: Measurement::measured(
            41,
            MachineMemory {
                total_bytes: 64,
                available_bytes: 6,
            },
        ),
        volume: Measurement::measured(
            42,
            MachineVolume {
                total_inodes: None,
                free_inodes: None,
                total_bytes: 100,
                free_bytes: 50,
            },
        ),
        disk_accounting: Measurement::measured(
            9,
            DiskAccounting {
                used_bytes: 30,
                categories: DiskCategoryAccounting {
                    retired_homes_bytes: 0,
                    managed_objects_bytes: 1,
                    live_cells_bytes: 2,
                    warm_caches_bytes: 3,
                    external_managed_caches_bytes: 7,
                    quarantines_bytes: 4,
                    discards_bytes: 0,
                    temporary_other_bytes: 5,
                    node_scratch_bytes: 0,
                    execution_output_bytes: 0,
                    former_build_root_bytes: 0,
                    external_caches: ExternalCacheBreakdown::default(),
                },
                skipped: vec![SkippedEntry {
                    path: "build-slots/slot-3".into(),
                    operation: SkippedEntryOperation::ReadMetadata,
                    reason: SkippedEntryReason::PermissionDenied,
                }],
                skipped_truncated: 0,
                vanished_entries: 6,
                retired_homes: vec![RetiredHomeAccounting {
                    path: "/home/bleu/.cairn-executor".into(),
                    bytes: 224 * 1024 * 1024 * 1024,
                    retired_at_unix_ms: 1_791_000_000_000,
                    state: RetiredHomeState::Held {
                        pids: vec![47471],
                        unknown: false,
                        detail: Some("held by cairn_core-0123".into()),
                    },
                }],
                other_top: vec![DiskPathUsage {
                    path: "scratch".into(),
                    bytes: 5,
                }],
                unreclaimable: Vec::new(),
                unreclaimable_truncated: 0,
                nodes: None,
            },
        ),
        process: ProcessTelemetry {
            resident_bytes: Measurement::measured(43, 7),
            physical_footprint_bytes: Measurement::unavailable(
                43,
                MeasurementGap::UnsupportedPlatform,
            ),
            virtual_bytes: Measurement::measured(43, 4_096),
            allocator: Measurement::measured(
                43,
                AllocatorState {
                    in_use_bytes: 1_024,
                    free_retained_bytes: 2_048,
                    arena_bytes: 3_072,
                    mmapped_bytes: 512,
                    mmap_chunk_count: 1,
                },
            ),
            retained: ExecutorRetainedState {
                measured_at_unix_ms: 43,
                cells: RetainedOwner {
                    entries: 2,
                    estimated_bytes: 512,
                    peak_entries: 9,
                    peak_estimated_bytes: 4_096,
                },
                ..ExecutorRetainedState::default()
            },
        },
    };
    let disk = DiskHealth {
        budget_bytes: Some(80),
        status: DiskHealthStatus::Pressured,
        sweep_status: StorageSweepStatus::InFlight,
        sweep_generation: 2,
        cleanup_blocked: true,
        cleanup_last_error: Some("blocked".into()),
        cleanup_failing_path: Some("/path".into()),
        cleanup_skipped_entries: Some(2),
        cleanup_skipped: vec![SkippedEntry {
            path: "build-slots/p/slot-3.quarantine-1".into(),
            operation: SkippedEntryOperation::Remove,
            reason: SkippedEntryReason::PermissionDenied,
        }],
        cleanup_skipped_truncated: 1,
        reclamation: None,
        accounting_cadence: None,
        volume_discards: None,
        cell_target_budget: None,
        watermark_bytes: 2,
        critical_free_bytes: 16,
        pressure_free_bytes: 64,
        pressure_line_fraction_permille: Some(100),
        critical_line_fraction_permille: None,
        lane_disk_floor: None,
        device: Some(VolumeDevice {
            name: "nvme0n1".into(),
            model: Some("CT4000P3PSSD8".into()),
            rotational: Some(false),
            transport: VolumeTransport::Nvme,
        }),
        pressure: Some(StoragePressureReport {
            at_unix_ms: 9,
            band: StoragePressureBand::Critical,
            cause: StoragePressureCause::WriteSaturation {
                device: VolumeDevice {
                    name: "nvme0n1".into(),
                    model: Some("CT4000P3PSSD8".into()),
                    rotational: Some(false),
                    transport: VolumeTransport::Nvme,
                },
                arm: DiskWriteArm::Stall,
                busy_permille: Some(820),
                write_bytes_per_sec: Some(56_000_000),
                mean_write_ms: Some(150),
                full_avg60_millis: Some(295),
            },
            target_bytes: 100,
            free_bytes_before: 1,
            free_bytes_after: 5,
            reclaimed_by_rung: vec![StorageRungReclaim {
                rung: StorageReclaimRung::QuarantineTargets,
                bytes: 4,
                count: 1,
            }],
            outcome: StoragePressureOutcome::Unrelieved,
            rearm_below_free_bytes: Some(1),
            held_bytes: 3,
            withheld: vec![StorageWithheld {
                reason: StorageWithheldReason::FencedCells,
                bytes: 3,
                count: 1,
                unmeasured: false,
            }],
            occupied_skips: vec![OccupiedTreeSkip {
                path: "build-slots/p/slot-4.quarantine-2".into(),
                pid: Some(1653),
                unknown: true,
                rule: Some(OccupancyRule::WithheldInLineage),
                process: Some("sudo".into()),
                executable: Some("/usr/bin/sudo".into()),
                held_path: Some("target/a".into()),
                container: Some("coalition 19563".into()),
            }],
        }),
        quarantine_targets_stripped: vec![QuarantineTargetStrip {
            path: "build-slots/p/slot-3.quarantine-1".into(),
            bytes: 4,
            at_unix_ms: 9,
            withheld_outside_lineage: vec![WithheldProcess {
                pid: 20461,
                name: Some("login".into()),
                executable: Some("/usr/bin/login".into()),
                container: "coalition 803".into(),
            }],
            withheld_outside_lineage_truncated: 1,
        }],
        occupancy_lineage: Some(OccupancyLineageReport {
            current: Some("coalition 19563".into()),
            containers: vec!["coalition 19563".into()],
            unknown: Some("never both, but every key is exercised".into()),
        }),
    };
    let command = ActiveCellRequest {
        executor_id: "executor-a".into(),
        request_id: "request".into(),
        attempt_id: "attempt".into(),
        command: "bun run check".into(),
        command_class: CellCommandClass::Typecheck,
        owner: Some(owner.clone()),
        priority: CellPriority::WriteCheck,
        requesting_job_id: Some("job".into()),
        affinity_key: Some("affinity".into()),
        queued_at_unix_ms: 10,
        started_at_unix_ms: Some(11),
        stage: Some(CellExecutionStage::Running),
        resource_reservation: reservation.clone(),
        learned_estimate: Some(learned_estimate.clone()),
        subscriber_count: 1,
    };
    let residency = CellResidency {
        dev_setup_memory_bytes: 0,
        shared_memory_acquisitions: Vec::new(),
        retirement: None,
        holder: ResidencyHolder::Job {
            job_id: "job".into(),
        },
        repository: RepositoryLocator::ManagedObjects {
            project_id: "project".into(),
            repository_id: "repository".into(),
            object_format: GitObjectFormat::Sha1,
        },
        owner_ref: Some(owner.clone()),
        selector: Some("feature/branch".into()),
        incarnation_id: "incarnation".into(),
        current_base_commit: BASE_COMMIT.into(),
        phase: ResidencyPhase::Active,
        last_heartbeat_unix_ms: 12,
        reclaim_deadline_unix_ms: 13,
        death_policy: OwnerDeathPolicy {
            heartbeat_timeout_ms: 30_000,
            reclaim_grace_ms: 10_000,
        },
        footprint: ResidencyFootprint {
            memory_bytes: 14,
            disk_growth_bytes: 15,
        },
        state_revision: 3,
        events: vec![
            ResidencyEvent {
                revision: 1,
                occurred_at_unix_ms: 16,
                event: ResidencyEventKind::ProcessStarting {
                    process_key: "tests".into(),
                    generation: 1,
                },
            },
            ResidencyEvent {
                revision: 2,
                occurred_at_unix_ms: 17,
                event: ResidencyEventKind::ProcessExited {
                    process_key: "tests".into(),
                    generation: 1,
                    restartable: true,
                    executor_lost: true,
                },
            },
            ResidencyEvent {
                revision: 3,
                occurred_at_unix_ms: 18,
                event: ResidencyEventKind::CheckoutRefreshed {
                    base_commit: BASE_COMMIT.into(),
                },
            },
        ],
    };
    let mut processes = std::collections::BTreeMap::new();
    processes.insert(
        "session".to_string(),
        sample_resident_process(ResidentProcessKind::Terminal {
            slug: "tests".into(),
        }),
    );
    processes.insert(
        "analysis".to_string(),
        ResidentProcess {
            status: ResidentProcessStatus::Exited {
                exit_signal: None,
                finished_at_unix_ms: 19,
                exit_code: Some(1),
                restartable: true,
                executor_lost: true,
                evidence: None,
            },
            ..sample_resident_process(ResidentProcessKind::Repl {
                slug: "analysis".into(),
            })
        },
    );
    processes.insert(
        "dev".to_string(),
        sample_resident_process(ResidentProcessKind::DevInstance {
            source_terminal_session_id: Some("session".into()),
        }),
    );
    processes.insert(
        "workflow".to_string(),
        sample_resident_process(ResidentProcessKind::WorkflowRuntime {
            workflow: "release".into(),
        }),
    );
    let cell = PersistentCellState {
        observed_head: Some(ObservedCellHead {
            commit: Some("847f2d1d00000000000000000000000000000000".into()),
            resolvable: false,
            observed_at_unix_ms: 1_700_000_000_000,
            failure: Some("verify cell HEAD commit: fatal: Needed a single revision".into()),
        }),
        size_bytes: 4_294_967_296,
        class_completions: Vec::new(),
        executor_id: "executor-a".into(),
        executor_display_name: Some("Executor A".into()),
        project_id: "project".into(),
        cell_id: "slot-1".into(),
        path: "/cell".into(),
        workspace_name: "workspace".into(),
        repository: "/repo".into(),
        checkout_kind: CellCheckoutKind::DetachedGitWorktree,
        git_common_dir: Some("/repo/.git".into()),
        authority_path: "/authority".into(),
        lifecycle: PersistentCellLifecycle::Active,
        cell_epoch: 9,
        last_sealed_commit: Some(SEALED_COMMIT.into()),
        last_distance: None,
        quarantine_reason: None,
        last_used_unix_ms: 20,
        last_affinity_key: Some("affinity".into()),
        preparation_fingerprint: Some("fingerprint".into()),
        residency: Some(residency),
        occupancy: CellOccupancy {
            command: Some(command.clone()),
            command_ownership: None,
            draining: None,
            processes,
            clone_source: None,
        },
        seeded_from: None,
    };
    let branched = dev_instance_cell(
        "slot-2",
        "agent/CAIRN-3232-builder-1",
        Some(CellOwnerRef {
            issue_number: Some(3232),
            ..owner.clone()
        }),
        &cell,
    );
    let detached = dev_instance_cell("slot-3", DEV_INSTANCE_COMMIT, None, &cell);
    let service = service_cell("slot-4", &cell);
    SubstrateHealthSnapshot {
        drain_initialization_error: None,
        schema_version: SUBSTRATE_HEALTH_SCHEMA_VERSION,
        captured_at_unix_ms: 42,
        publishers: Vec::new(),
        enrolled_remotes: vec![
            EnrolledRemote {
                reach_history: None,
                drain_state: Default::default(),
                executor_id: "bglab-mac".into(),
                name: "bglab-mac".into(),
                os: "macos".into(),
                arch: "aarch64".into(),
                link: RemoteLinkState::BootstrapFailed {
                    cause: "no aarch64-apple-darwin cairn-cmd artifact published".into(),
                },
                last_attempt: Some(
                    RemoteAttachAttempt::bootstrap_failure(
                        1_785_124_850_000,
                        "no aarch64-apple-darwin cairn-cmd artifact published for executor protocol v28",
                    )
                    .with_artifact_fault(Some(RemoteArtifactFault::Unpublished)),
                ),
                last_seen_unix_ms: Some(1_785_117_770_000),
                retired: Vec::new(),
                connection_timeline: Vec::new(),
                drained: false,
                role: Default::default(),
                stranded: None,
                unreturned_update: None,
                absence_since_unix_ms: None,
                update_returns_by_unix_ms: None, lease: None,
            },
            EnrolledRemote {
                reach_history: None,
                drain_state: Default::default(),
                executor_id: "bglab-ub".into(),
                name: "bglab-ub".into(),
                os: "linux".into(),
                arch: "x86_64".into(),
                link: RemoteLinkState::Absent {
                    last_beat_unix_ms: Some(1_785_114_170_000),
                    last_reason: "the link went away; the machine reconnects on its own".into(),
                },
                last_attempt: Some(RemoteAttachAttempt::bootstrap_failure(
                    1_785_124_925_000,
                    "ssh: connect to host bglab-ub port 22: No route to host",
                )),
                last_seen_unix_ms: Some(1_785_114_170_000),
                retired: Vec::new(),
                connection_timeline: Vec::new(),
                drained: true,
                role: Default::default(),
                stranded: None,
                unreturned_update: None,
                absence_since_unix_ms: None,
                update_returns_by_unix_ms: None, lease: None,
            },
            EnrolledRemote {
                reach_history: None,
                drain_state: Default::default(),
                executor_id: "bglab-win".into(),
                name: "bglab-win".into(),
                os: "windows".into(),
                arch: "x86_64".into(),
                link: RemoteLinkState::NeverConnected {
                    since_bootstrap_unix_ms: 1_785_124_925_000,
                },
                last_attempt: None,
                last_seen_unix_ms: None,
                retired: Vec::new(),
                connection_timeline: Vec::new(),
                drained: false,
                role: Default::default(),
                stranded: None,
                unreturned_update: None,
                absence_since_unix_ms: None,
                update_returns_by_unix_ms: None, lease: None,
            },
        ],
        compile_cache: Some(CompileCacheHealth {
            service: "sccache".into(),
            state: CompileCacheState::Healthy,
            generation: 3,
            restart_count: 2,
            consecutive_failures: 0,
            next_attempt_unix_ms: None,
            state_changed_at_unix_ms: 1_785_124_970_000,
            stats: Measurement::measured(
                1_785_124_975_000,
                CompileCacheStats {
                    compile_requests: 4_812,
                    cache_hits: 4_101,
                    cache_misses: 502,
                    non_cacheable: 209,
                    cache_errors: 0,
                    compiles_executed: 502,
                    compilations: 502,
                    compile_failures: 0,
                    cache_size_bytes: Some(12_884_901_888),
                    max_cache_size_bytes: Some(53_687_091_200),
                },
            ),
            condition: None,
        }),
        status: SubstrateHealthStatus::Degraded,
        warming_up: false,
        reasons: vec![
            SubstrateHealthReason::NoExecutors,
            SubstrateHealthReason::DiskAccountingPartial {
                executor_id: "executor-a".into(),
                skipped_entries: 2,
                skipped: vec![SkippedEntry {
                    path: "build-slots/slot-3".into(),
                    operation: SkippedEntryOperation::ReadMetadata,
                    reason: SkippedEntryReason::PermissionDenied,
                }],
            },
            SubstrateHealthReason::MeasurementUnavailable {
                executor_id: "executor-a".into(),
                measurement: MachineMeasurement::ProcessPhysicalFootprint,
                reason: MeasurementGap::UnsupportedPlatform,
            },
            SubstrateHealthReason::StaleTelemetry {
                executor_id: "executor-a".into(),
                age_ms: 120_000,
            },
        ],
        executors: vec![ExecutorHealthSnapshot {
            drain_state: Default::default(),
            build_volume: None,
            model_residents: Vec::new(),
            publish_kinds: Vec::new(),
            effective_publish_isolation: None,
            identity: sample_advertisement().identity,
            public_name: "local".into(),
            colocated: true,
            status: ExecutorHealthStatus::Online,
            heartbeat_age_ms: 21,
            liveness_age_ms: Some(38),
            telemetry_stale: false,
            advertisement: ExecutorAdvertisement {
                liveness_observed_at_unix_ms: Some(39),
                ..sample_advertisement()
            },
            admission: AdmissionHealth {
                headroom_reservations: Vec::new(),
                concurrency_capacity: Some(8),
                interactive_reserve: 0,
                memory_capacity_bytes: Some(22),
                disk_growth_capacity_bytes: Some(23),
                active_reservation: reservation.clone(),
                owed_memory_bytes: Some(28),
                owing: Vec::new(),
                queued_reservation_bytes: 24,
                accepted_count: 25,
                rejected_count: 26,
                timed_out_count: 27,
            },
            queues: vec![QueueClassHealth {
                priority: CellPriority::AgentInteractive,
                depth: 1,
                oldest_age_ms: Some(28),
                waits: bounded.clone(),
            }],
            host,
            disk,
            machine,
            inventory: inventory.clone(),
            connection_generation: 2,
            applied_policy: ExecutorRuntimePolicy::default(),
            drain_mode: true,
            role: Default::default(),
            resident_processes: ResidentProcessHealth::default(),
            command_processes: CommandProcessHealth::default(),
            evicted_cells: Vec::new(),
            unadopted_cells: Vec::new(),
            busy_declined_cells: Vec::new(),
            repository_faults: Vec::new(),
            removed_cairn_refs: Vec::new(),
            quarantines: None,
            build_skew: Some(BuildSkew {
                runner_build_id: "runner".into(),
                executor_build_id: "executor".into(),
            }),
            stopped_commands: Vec::new(),
            memory_record: MemoryRecord::default(),
        }],
        occupancy: CellLifecycleCensus {
            total: 1,
            running: 1,
            ..CellLifecycleCensus::default()
        },
        inventory,
        fleet: FleetSnapshot {
            finishing_requests: Vec::new(),
            preparing_requests: Vec::new(),
            unacknowledged_results: Vec::new(),
            pre_start_attempts: Vec::new(),
            cells: vec![cell, branched, detached, service],
            queued_requests: vec![QueuedCellRequest {
                command_resource_identity: None,
                admission_kind: CellAdmissionKind::Residency,
                executor_id: "executor-a".into(),
                request_id: "queued".into(),
                attempt_id: "attempt".into(),
                project_id: "project".into(),
                command: "bun run test".into(),
                command_class: CellCommandClass::Vitest,
                owner: Some(owner.clone()),
                priority: CellPriority::ReviewCheck,
                effective_priority: Some(CellPriority::AgentInteractive),
                requesting_job_id: Some("job".into()),
                affinity_key: Some("affinity".into()),
                queued_at_unix_ms: 29,
                resource_reservation: reservation.clone(),
                learned_estimate: Some(learned_estimate.clone()),
                subscriber_count: 1,
                substrate_hold: Some(substrate_state.clone()),
                placement: None,
            }],
            executing_requests: vec![ExecutingCellRequest {
                command_resource_identity: None,
                executor_id: "executor-a".into(),
                cell_id: "slot-1".into(),
                request_id: "request".into(),
                attempt_id: "attempt".into(),
                owner: Some(owner.clone()),
                command_class: CellCommandClass::Typecheck,
                command: "bun run check".into(),
                started_at_unix_ms: 30,
                process_ids: vec![1234],
                priority: Some(CellPriority::WriteCheck),
                subscriber_count: 1,
                resource_reservation: reservation.clone(),
                learned_estimate: Some(learned_estimate.clone()),
                live_usage: None,
                build_jobs: None,
                adopted: None,
                memory_phase: None,
            standalone: false,
            }],
            in_flight_residency_operations: HashMap::new(),
            recent_completions: vec![CellCompletion {
                executor_id: "executor-a".into(),
                request_id: "request".into(),
                attempt_id: "attempt".into(),
                owner: Some(owner),
                command_class: CellCommandClass::CargoClippy,
                command: "bun run check:rust".into(),
                priority: CellPriority::ReviewCheck,
                queued_at_unix_ms: 31,
                started_at_unix_ms: Some(32),
                finished_at_unix_ms: 33,
                duration_ms: 1,
                verdict: CellCompletionVerdict::Succeeded,
                failure_output_tail: None,
                transcript_event_uri: None,
                resource_reservation: Some(reservation.clone()),
                learned_estimate: Some(learned_estimate),
                actuals: Some(CellExecutionMeta {
                    executor_protocol_version: None,
                    commands_exited_at_unix_ms: None,
                    warmth: None,
                    load_context: None,
                    executor_id: "executor-a".into(),
                    executor_device_id: "device".into(),
                    executor_connection_generation: 2,
                    cell_id: "slot-1".into(),
                    cell_epoch: 9,
                    started_at_unix_ms: 32,
                    finished_at_unix_ms: 33,
                    duration_ms: Some(1),
                    peak_rss_bytes: Some(34),
                    cgroup_memory_peak_bytes: None,
                    peak_physical_footprint_bytes: Some(35),
                    peak_process: None,
                    cpu: Some(CpuTime::sampled(37)),
                    allocation: Some(ExecutionAllocation::uncapped(
                        2,
                        NoCapReason::PlatformHasNoCap,
                        Some(CpuTime::sampled(37)),
                        1,
                    )),
                    disk_delta_bytes: Some(36),
                    measurement_quality: Some(ExecutionMeasurementQuality {
                        duration: MeasurementQuality::Authoritative,
                        memory: MeasurementQuality::Sampled,
                        disk: MeasurementQuality::Approximate,
                        memory_platform: Some("macos".into()),
                        disk_boundary: "cell".into(),
                    }),
                    environment_fingerprint: String::new(),
                    verdict_platform: None,
                    verdict_arch: None,
                    toolchain_fingerprint: None,
                    verdict_environment_hash: None,
                    sandbox: None,
                    containment: None,
                    stop: None,
                    cell_origin: None,
                    checkout_commit: None,
                    test_phase: None,
                    build_job_processes: None,
                    checkout_settlement: None,
                }),
                cached: false,
                subscriber_count: 1,
                served_at_unix_ms: 37,
                result_evicted: None,
            }],
            granted_attempts: vec![GrantedAttempt {
                request_id: "executing".into(),
                attempt_id: "attempt".into(),
            }],
            resident_occupancy: Some(ResidentOccupancyEvidence {
                process_count: 4,
                reservation: reservation.clone(),
            }),
            substrate_state: Some(substrate_state),
            provisioning_holds: Vec::new(),
            orphaned_provisioning_releases: 0,
            cell_transitions: Vec::new(),
        },
        store_locks: vec![StoreLockHealth {
            store: "/tmp/store".into(),
            waiter_count: 1,
            waits: bounded,
            holds: BoundedDurationSummary::default(),
        }],
    }
}

fn serialized_key_paths(value: &serde_json::Value, path: &str, out: &mut Vec<String>) {
    match value {
        serde_json::Value::Object(fields) => {
            let data_keyed = path.ends_with("/processes");
            for (key, child) in fields {
                if !data_keyed {
                    out.push(format!("{path}/{key}"));
                }
                serialized_key_paths(child, &format!("{path}/{key}"), out);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                serialized_key_paths(item, &format!("{path}[]"), out);
            }
        }
        _ => {}
    }
}

#[test]
fn ui_facing_snapshot_serializes_only_camel_case_keys() {
    let snapshot = fully_populated_health_snapshot();
    let value = serde_json::to_value(&snapshot).unwrap();
    let mut paths = Vec::new();
    serialized_key_paths(&value, "", &mut paths);

    let snake: Vec<&String> = paths
        .iter()
        .filter(|path| path.rsplit('/').next().is_some_and(|key| key.contains('_')))
        .collect();
    assert!(
        snake.is_empty(),
        "these snapshot keys reach the desktop UI in snake_case, where nothing reads them. \
         Add `rename_all_fields = \"camelCase\"` to the enum that owns each: {snake:#?}"
    );

    for expected in [
        "/buildSlots/slots[]/occupancy/processes/session/status/startedAtUnixMs",
        "/buildSlots/slots[]/occupancy/processes/analysis/status/finishedAtUnixMs",
        "/buildSlots/slots[]/occupancy/processes/session/spec/cwdRoot",
        "/buildSlots/slots[]/residency/repository/objectFormat",
        "/buildSlots/slots[]/residency/events[]/event/processKey",
        "/executors[]/host/pressure/conditions[]/memoryAvailable/availableBytes",
        "/executors[]/host/pressure/conditions[]/residentOccupancy/processCount",
        "/executors[]/livenessAgeMs",
        "/executors[]/telemetryStale",
        "/executors[]/advertisement/livenessObservedAtUnixMs",
        "/executors[]/machine/cpu/measuredAtUnixMs",
        "/executors[]/machine/memory/reading/value/availableBytes",
        "/executors[]/machine/diskAccounting/reading/value/skipped[]/path",
        "/executors[]/machine/process/physicalFootprintBytes/reading/reason",
        "/reasons[]/diskAccountingPartial/skippedEntries",
        "/reasons[]/diskAccountingPartial/skipped[]/operation",
        "/reasons[]/measurementUnavailable/measurement",
        "/reasons[]/staleTelemetry/ageMs",
    ] {
        assert!(
            paths.iter().any(|path| path == expected),
            "the fixture no longer serializes {expected}, so this test has stopped \
             covering the subtree it names"
        );
    }

    assert_eq!(
        serde_json::from_value::<SubstrateHealthSnapshot>(value).unwrap(),
        snapshot
    );
}

#[test]
fn running_panel_fixture_is_the_wire_serializers_own_output() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/substrate-health-snapshot.json");
    let rendered = format!(
        "{}\n",
        serde_json::to_string_pretty(&fully_populated_health_snapshot()).unwrap()
    );
    if std::env::var_os("UPDATE_FIXTURES").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &rendered).unwrap();
    }
    let checked_in = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        checked_in,
        rendered,
        "{} no longer matches what this serializer emits. Regenerate it with \
         `UPDATE_FIXTURES=1 cargo test -p cairn-common running_panel_fixture` and \
         rerun the desktop tests that read it.",
        path.display()
    );
}

#[test]
fn a_service_process_predating_the_identity_contract_still_decodes() {
    let persisted = serde_json::json!({
        "generation": 1,
        "kind": { "kind": "service", "service": "channel-imessage" },
        "status": { "status": "running", "startedAtUnixMs": 1_785_124_970_255_u64 }
    });
    let decoded = serde_json::from_value::<ResidentProcess>(persisted)
        .expect("a service cell that cannot decode is a service cell adoption orphans");
    assert_eq!(
        decoded.kind,
        ResidentProcessKind::Service {
            name: String::new(),
            role: String::new(),
        },
        "the lease id must not arrive as the words a person reads"
    );
    assert!(decoded.is_live());
}

// WHY: A state file written before the rename must still decode, or adoption skips the cell
// and its process groups are never killed.
#[test]
fn persisted_cell_state_predating_camel_case_fields_still_decodes() {
    let persisted = serde_json::json!({
        "executorId": "colocated",
        "projectId": "project",
        "slotId": "slot-1",
        "path": "/cell",
        "repository": "/repo",
        "lifecycle": "idle",
        "cellEpoch": 9,
        "lastSealedCommit": null,
        "lastUsedUnixMs": 20,
        "residency": {
            "holder": { "kind": "job", "jobId": "job-1" },
            "repository": {
                "kind": "colocatedPath",
                "project_id": "project",
                "repository_id": "repository",
                "absolute_path": "/repo"
            },
            "currentBaseCommit": "commit",
            "phase": "awaitingReclaim",
            "lastHeartbeatUnixMs": 12,
            "reclaimDeadlineUnixMs": 13,
            "deathPolicy": { "heartbeatTimeoutMs": 30000, "reclaimGraceMs": 10000 },
            "footprint": { "memoryBytes": 14, "diskGrowthBytes": 15 },
            "stateRevision": 3,
            "events": [{
                "revision": 1,
                "occurredAtUnixMs": 16,
                "event": { "kind": "processExited", "process_key": "main", "generation": 1,
                           "restartable": true, "executor_lost": true }
            }]
        },
        "occupancy": {
            "processes": {
                "main": {
                    "generation": 1,
                    "kind": { "kind": "terminal", "slug": "tests" },
                    "status": {
                        "status": "running",
                        "started_at_unix_ms": 1785124970255_u64,
                        "process_group_id": 21586
                    }
                }
            }
        }
    });
    let state: PersistentCellState =
        serde_json::from_value(persisted).expect("a pre-rename state file must still decode");

    let residency = state.residency.expect("residency");
    assert_eq!(
        residency.repository,
        RepositoryLocator::ColocatedPath {
            project_id: "project".into(),
            repository_id: "repository".into(),
            absolute_path: "/repo".into(),
        }
    );
    assert_eq!(
        residency.events[0].event,
        ResidencyEventKind::ProcessExited {
            process_key: "main".into(),
            generation: 1,
            restartable: true,
            executor_lost: true,
        }
    );
    assert_eq!(
        state.occupancy.processes["main"].status,
        ResidentProcessStatus::Running {
            started_at_unix_ms: 1_785_124_970_255,
            process_group_id: Some(21_586),
            ownership: None,
        }
    );
}

#[test]
fn compile_cache_reports_measured_and_unavailable_statistics_distinctly() {
    let measured = CompileCacheHealth {
        service: "sccache".into(),
        state: CompileCacheState::Healthy,
        generation: 2,
        restart_count: 1,
        consecutive_failures: 0,
        next_attempt_unix_ms: None,
        state_changed_at_unix_ms: 1_000,
        stats: Measurement::measured(
            2_000,
            CompileCacheStats {
                compile_requests: 10,
                cache_hits: 6,
                cache_misses: 2,
                non_cacheable: 2,
                cache_errors: 0,
                compiles_executed: 2,
                compilations: 2,
                compile_failures: 0,
                cache_size_bytes: Some(1_024),
                max_cache_size_bytes: Some(2_048),
            },
        ),
        condition: None,
    };
    let dead = CompileCacheHealth {
        state: CompileCacheState::RecoveryFailed,
        consecutive_failures: 7,
        next_attempt_unix_ms: Some(9_000),
        stats: Measurement::unavailable_with(
            2_000,
            MeasurementGap::NotSampled,
            "the compile cache is down",
        ),
        condition: Some("sccache port conflict".into()),
        ..measured.clone()
    };
    let value = serde_json::to_value(&dead).unwrap();
    assert_eq!(value["state"], "recoveryFailed");
    assert_eq!(value["stats"]["reading"]["kind"], "unavailable");
    assert_eq!(value["stats"]["reading"]["reason"], "notSampled");
    assert!(value["stats"]["reading"]["value"].is_null());
    assert_eq!(value["nextAttemptUnixMs"], 9_000);
    assert_eq!(
        serde_json::from_value::<CompileCacheHealth>(value).unwrap(),
        dead
    );

    assert_eq!(CompileCacheStats::default().hit_rate(), None);
    assert_eq!(
        CompileCacheStats {
            cache_hits: 3,
            cache_misses: 1,
            ..CompileCacheStats::default()
        }
        .hit_rate(),
        Some(0.75)
    );
}

#[test]
fn compile_cache_change_detection_ignores_a_restated_identical_sample() {
    let base = CompileCacheHealth {
        service: "sccache".into(),
        state: CompileCacheState::Healthy,
        generation: 1,
        restart_count: 0,
        consecutive_failures: 0,
        next_attempt_unix_ms: None,
        state_changed_at_unix_ms: 1_000,
        stats: Measurement::measured(2_000, CompileCacheStats::default()),
        condition: None,
    };
    let restated = CompileCacheHealth {
        stats: Measurement::measured(9_999, CompileCacheStats::default()),
        ..base.clone()
    };
    assert!(!base.materially_differs(&restated));

    for changed in [
        CompileCacheHealth {
            state: CompileCacheState::Degraded,
            ..base.clone()
        },
        CompileCacheHealth {
            generation: 2,
            ..base.clone()
        },
        CompileCacheHealth {
            stats: Measurement::measured(
                2_000,
                CompileCacheStats {
                    cache_hits: 1,
                    ..CompileCacheStats::default()
                },
            ),
            ..base.clone()
        },
        CompileCacheHealth {
            stats: Measurement::unavailable(2_000, MeasurementGap::NotSampled),
            ..base.clone()
        },
    ] {
        assert!(
            base.materially_differs(&changed),
            "a changed sample must invalidate: {changed:?}"
        );
    }
}

#[test]
fn substrate_health_round_trip_preserves_contract_and_nulls() {
    let snapshot = SubstrateHealthSnapshot {
        drain_initialization_error: None,
        schema_version: SUBSTRATE_HEALTH_SCHEMA_VERSION,
        captured_at_unix_ms: 42,
        compile_cache: None,
        publishers: Vec::new(),
        enrolled_remotes: vec![EnrolledRemote {
            reach_history: None,
            drain_state: Default::default(),
            executor_id: "bglab-win".into(),
            name: "bglab-win".into(),
            os: "windows".into(),
            arch: "x86_64".into(),
            link: RemoteLinkState::NeverConnected {
                since_bootstrap_unix_ms: 1_785_124_925_000,
            },
            last_attempt: None,
            last_seen_unix_ms: None,
            retired: Vec::new(),
            connection_timeline: Vec::new(),
            drained: false,
            role: Default::default(),
            stranded: None,
            unreturned_update: None,
            absence_since_unix_ms: None,
            update_returns_by_unix_ms: None,
            lease: None,
        }],
        status: SubstrateHealthStatus::Degraded,
        warming_up: false,
        reasons: vec![
            SubstrateHealthReason::MeasurementUnavailable {
                executor_id: "executor-1".into(),
                measurement: MachineMeasurement::Cpu,
                reason: MeasurementGap::UnsupportedPlatform,
            },
            SubstrateHealthReason::DiskAccountingPartial {
                executor_id: "executor-1".into(),
                skipped_entries: 2,
                skipped: vec![SkippedEntry {
                    path: "warm-caches/repo-a".into(),
                    operation: SkippedEntryOperation::ReadDirectory,
                    reason: SkippedEntryReason::PermissionDenied,
                }],
            },
        ],
        executors: vec![],
        occupancy: CellLifecycleCensus::default(),
        inventory: CellInventoryHealth::default(),
        fleet: FleetSnapshot::default(),
        store_locks: vec![StoreLockHealth {
            store: "/tmp/store".into(),
            waiter_count: 0,
            waits: BoundedDurationSummary {
                sample_count: 1,
                p50_ms: Some(0),
                p95_ms: Some(0),
                max_ms: Some(0),
            },
            holds: BoundedDurationSummary::default(),
        }],
    };
    let value = serde_json::to_value(&snapshot).unwrap();
    assert_eq!(value["schemaVersion"], SUBSTRATE_HEALTH_SCHEMA_VERSION);
    assert_eq!(value["capturedAtUnixMs"], 42);
    assert_eq!(value["status"], "degraded");
    assert_eq!(
        value["reasons"][0]["measurementUnavailable"]["measurement"],
        "cpu"
    );
    assert_eq!(
        value["reasons"][0]["measurementUnavailable"]["reason"],
        "unsupportedPlatform"
    );
    assert_eq!(
        value["reasons"][1]["diskAccountingPartial"]["executorId"],
        "executor-1"
    );
    assert_eq!(
        value["reasons"][1]["diskAccountingPartial"]["skippedEntries"],
        2
    );
    assert_eq!(
        value["reasons"][1]["diskAccountingPartial"]["skipped"][0]["path"],
        "warm-caches/repo-a"
    );
    assert_eq!(value["storeLocks"][0]["waits"]["p50Ms"], 0);
    assert!(value["storeLocks"][0]["holds"]["p50Ms"].is_null());
    assert_eq!(
        serde_json::from_value::<SubstrateHealthSnapshot>(value).unwrap(),
        snapshot
    );
}
