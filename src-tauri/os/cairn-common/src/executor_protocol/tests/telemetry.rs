use super::*;

#[test]
fn a_measured_zero_a_gap_and_a_partial_scan_are_four_distinct_wire_states() {
    let zero = Measurement::measured(
        700,
        MachineVolume {
            total_inodes: None,
            free_inodes: None,
            total_bytes: 10,
            free_bytes: 0,
        },
    );
    let zero_value = serde_json::to_value(&zero).unwrap();
    assert_eq!(zero_value["reading"]["value"]["freeBytes"], 0);
    assert_eq!(zero.value().unwrap().free_bytes, 0);
    assert_eq!(zero.gap(), None);

    let failed = Measurement::<MachineMemory>::unavailable_with(
        900,
        MeasurementGap::SamplingFailed,
        "GlobalMemoryStatusEx returned 0",
    );
    let failed_value = serde_json::to_value(&failed).unwrap();
    assert_eq!(failed_value["reading"]["reason"], "samplingFailed");
    assert_eq!(failed.age_ms(1_000), 100);
    assert_eq!(failed.gap(), Some(MeasurementGap::SamplingFailed));

    let partial = DiskAccounting {
        used_bytes: 12,
        categories: DiskCategoryAccounting::default(),
        skipped: vec![SkippedEntry {
            path: "build-slots/slot-3".into(),
            operation: SkippedEntryOperation::ReadMetadata,
            reason: SkippedEntryReason::PermissionDenied,
        }],
        skipped_truncated: 4,
        vanished_entries: 0,
        retired_homes: Vec::new(),
        other_top: Vec::new(),
        unreclaimable: Vec::new(),
        unreclaimable_truncated: 0,
        nodes: None,
    };
    assert!(partial.is_partial());
    assert_eq!(partial.skipped_count(), 5);
    assert!(!DiskAccounting::default().is_partial());
    let churned = DiskAccounting {
        vanished_entries: 1_000,
        ..DiskAccounting::default()
    };
    assert!(!churned.is_partial());
    assert_eq!(churned.skipped_count(), 0);
}

#[test]
fn former_build_roots_are_additive_and_tolerate_a_newer_state() {
    let telemetry = serde_json::to_value(MachineTelemetry::default()).unwrap();
    assert!(telemetry.get("formerBuildRoots").is_none());
    let telemetry: MachineTelemetry = serde_json::from_value(telemetry).unwrap();
    assert!(telemetry.former_build_roots.is_empty());

    let report: FormerBuildRootReport = serde_json::from_value(serde_json::json!({
        "root": "/Volumes/Old",
        "state": "somethingNewer",
        "firstRetiredAtUnixMs": 1
    }))
    .unwrap();
    assert_eq!(report.state, FormerBuildRootState::Unknown);
    assert_eq!(report.measured_at_unix_ms, None);
    assert!(!report.measurement_complete);
    assert_eq!(report.bytes.total(), 0);
    let round_trip = FormerBuildRootReport {
        state: FormerBuildRootState::Held,
        held_until_unix_ms: Some(9),
        ..report
    };
    let value = serde_json::to_value(&round_trip).unwrap();
    assert_eq!(value["state"], "held");
    assert_eq!(value["heldUntilUnixMs"], 9);
    assert_eq!(
        serde_json::from_value::<FormerBuildRootReport>(value).unwrap(),
        round_trip
    );
}

#[test]
fn an_older_peers_accounting_names_no_unreclaimable_holding() {
    let older: DiskAccounting = serde_json::from_value(serde_json::json!({
        "usedBytes": 3,
        "categories": {
            "managedObjectsBytes": 0,
            "liveSlotsBytes": 3,
            "warmCachesBytes": 0,
            "quarantinesBytes": 0,
            "temporaryOtherBytes": 0
        }
    }))
    .unwrap();
    assert!(older.unreclaimable.is_empty());
    assert_eq!(older.unreclaimable_truncated, 0);
    assert_eq!(older.categories.former_build_root_bytes, 0);
    let telemetry = serde_json::to_value(MachineTelemetry::default()).unwrap();
    assert!(telemetry.get("restoredHoldings").is_none());
    let telemetry: MachineTelemetry = serde_json::from_value(telemetry).unwrap();
    assert_eq!(telemetry.restored_holdings, None);

    let holding = UnreclaimableHolding {
        path: "inference/sources".into(),
        bytes: 14,
        newest_modified_unix_ms: Some(9),
        reason: UnreclaimableReason::Undecided,
        owner: Some("models".into()),
        issue: Some("cairn://p/cairn/8359".into()),
    };
    let wire = serde_json::to_value(&holding).unwrap();
    assert_eq!(wire["reason"], "undecided");
    assert_eq!(wire["newestModifiedUnixMs"], 9);
    assert_eq!(
        serde_json::from_value::<UnreclaimableHolding>(wire).unwrap(),
        holding
    );
}

#[test]
fn reclamation_health_round_trips_and_an_older_peer_reads_as_unreported() {
    let legacy = serde_json::json!({
        "budgetBytes": null,
        "status": "ok",
        "sweepStatus": "completed",
        "sweepGeneration": 3,
        "cleanupBlocked": false,
        "cleanupLastError": null,
        "cleanupFailingPath": null,
        "cleanupSkippedEntries": null
    });
    let decoded: DiskHealth = serde_json::from_value(legacy).unwrap();
    assert!(
        decoded.reclamation.is_none(),
        "a peer that cannot speak about reclamation must not be heard saying it is fine"
    );
    assert!(decoded.accounting_cadence.is_none());

    let health = DiskHealth {
        status: DiskHealthStatus::Ok,
        reclamation: Some(StorageReclamationHealth {
            outstanding: 2,
            alarms: vec![StorageReclamationAlarm {
                path: "/cairn/build-slots/acme/slot-3.quarantine-1750000000000".into(),
                first_permanent_unix_ms: 100_000,
                attempts: 7,
                bytes: 19_327_352_832,
                last_error: "Permission denied (os error 13)".into(),
                survivors: "target/debug/build".into(),
                verification: StorageAlarmVerification::RestoredUnverified,
            }],
        }),
        accounting_cadence: Some(StorageAccountingCadence {
            last_pass_duration_ms: Some(120_000),
            last_drift_bytes: Some(0),
            interval_ms: Some(6_000_000),
            next_due_unix_ms: Some(1_700_000_000_000),
            consecutive_failures: 0,
        }),
        ..DiskHealth::default()
    };
    let value = serde_json::to_value(&health).unwrap();
    assert_eq!(value["reclamation"]["outstanding"], 2);
    let alarm = &value["reclamation"]["alarms"][0];
    assert_eq!(alarm["firstPermanentUnixMs"], 100_000);
    assert_eq!(alarm["lastError"], "Permission denied (os error 13)");
    assert_eq!(alarm["verification"], "restoredUnverified");
    assert_eq!(
        value["accountingCadence"]["nextDueUnixMs"],
        1_700_000_000_000_u64
    );
    assert_eq!(value["accountingCadence"]["lastDriftBytes"], 0);
    assert_eq!(serde_json::from_value::<DiskHealth>(value).unwrap(), health);

    let clean = DiskHealth {
        reclamation: Some(StorageReclamationHealth::default()),
        ..DiskHealth::default()
    };
    assert!(!clean.reclamation.as_ref().unwrap().is_outstanding());
}

#[test]
fn volume_discards_round_trip_and_an_older_peer_reports_none() {
    let legacy = serde_json::json!({
        "budgetBytes": null,
        "status": "ok",
        "sweepStatus": "completed",
        "sweepGeneration": 3,
        "cleanupBlocked": false,
        "cleanupLastError": null,
        "cleanupFailingPath": null,
        "cleanupSkippedEntries": null
    });
    let decoded: DiskHealth = serde_json::from_value(legacy).unwrap();
    assert!(decoded.volume_discards.is_none());
    assert!(serde_json::to_value(&decoded)
        .unwrap()
        .get("volumeDiscards")
        .is_none());

    let health = DiskHealth {
        volume_discards: Some(VolumeDiscardReport {
            owner: VolumeDiscardOwner::Executor,
            volumes: vec![VolumeDiscardVolume {
                path: "/home/bleu/.cairn-exec".into(),
                in_progress: Some(VolumeDiscardProgress {
                    started_at_unix_ms: 1_000,
                    next_offset_bytes: 64 << 30,
                    total_bytes: 3_700_000_000_000,
                    trimmed_bytes: 60 << 30,
                    busy_ms: 9_000,
                }),
                last_pass: None,
                refusal: Some(VolumeDiscardRefusal {
                    kind: VolumeDiscardRefusalKind::NotPermitted,
                    detail: "sudo: a password is required".into(),
                    at_unix_ms: 2_000,
                    retry_after_unix_ms: 3_000,
                }),
                next_due_unix_ms: Some(3_000),
            }],
        }),
        ..DiskHealth::default()
    };
    let value = serde_json::to_value(&health).unwrap();
    let volume = &value["volumeDiscards"]["volumes"][0];
    assert_eq!(value["volumeDiscards"]["owner"], "executor");
    assert_eq!(volume["inProgress"]["nextOffsetBytes"], 64_u64 << 30);
    assert_eq!(volume["refusal"]["kind"], "notPermitted");
    assert!(volume.get("lastPass").is_none());
    assert_eq!(serde_json::from_value::<DiskHealth>(value).unwrap(), health);
}

#[test]
fn a_report_without_machine_telemetry_decodes_as_unsampled_not_zero() {
    let mut value = serde_json::to_value(ExecutorSubstrateReport::default()).unwrap();
    value.as_object_mut().unwrap().remove("machine");
    let report: ExecutorSubstrateReport = serde_json::from_value(value).unwrap();
    assert_eq!(report.machine.memory.value(), None);
    assert_eq!(report.machine.oldest_measured_age_ms(1_000), None);
}

#[test]
fn diagnostic_gaps_are_visible_but_are_not_placement_gaps() {
    let windows_shaped = MachineTelemetry {
        outside_cpu: Measurement::default(),
        host_temp: None,
        storage_guard: None,
        build_volume: None,
        build_disk_accounting: None,
        restored_holdings: None,
        former_build_roots: Vec::new(),
        cpu: Measurement::measured(
            1,
            CpuPressure {
                utilization: 0.4,
                user: 0.3,
                system: 0.1,
                logical_cores: 16,
                clusters: None,
            },
        ),
        memory: Measurement::measured(
            1,
            MachineMemory {
                total_bytes: 64,
                available_bytes: 40,
            },
        ),
        volume: Measurement::measured(
            1,
            MachineVolume {
                total_inodes: None,
                free_inodes: None,
                total_bytes: 900,
                free_bytes: 400,
            },
        ),
        disk_accounting: Measurement::measured(1, DiskAccounting::default()),
        process: ProcessTelemetry {
            resident_bytes: Measurement::measured(1, 17),
            physical_footprint_bytes: Measurement::unavailable(
                1,
                MeasurementGap::UnsupportedPlatform,
            ),
            virtual_bytes: Measurement::unavailable(1, MeasurementGap::UnsupportedPlatform),
            allocator: Measurement::unavailable(1, MeasurementGap::UnsupportedPlatform),
            retained: ExecutorRetainedState::default(),
        },
    };
    assert_eq!(
        windows_shaped.gaps(),
        vec![
            (
                MachineMeasurement::ProcessPhysicalFootprint,
                MeasurementGap::UnsupportedPlatform
            ),
            (
                MachineMeasurement::ProcessVirtual,
                MeasurementGap::UnsupportedPlatform
            ),
            (
                MachineMeasurement::ProcessAllocator,
                MeasurementGap::UnsupportedPlatform
            )
        ],
        "the gaps are real and the panel still shows them"
    );
    assert_eq!(
        windows_shaped.placement_gaps(),
        vec![],
        "but the daemon's own size cannot make a healthy machine look unknown"
    );

    let blind = MachineTelemetry {
        host_temp: None,
        volume: Measurement::unavailable(2, MeasurementGap::SamplingFailed),
        ..windows_shaped
    };
    assert_eq!(
        blind.placement_gaps(),
        vec![(MachineMeasurement::Volume, MeasurementGap::SamplingFailed)]
    );
}

#[test]
fn telemetry_age_reads_the_oldest_value_and_ignores_gaps() {
    let telemetry = MachineTelemetry {
        host_temp: None,
        cpu: Measurement::measured(
            9_000,
            CpuPressure {
                utilization: 0.25,
                user: 0.1875,
                system: 0.0625,
                logical_cores: 8,
                clusters: None,
            },
        ),
        memory: Measurement::measured(
            4_000,
            MachineMemory {
                total_bytes: 16,
                available_bytes: 8,
            },
        ),
        volume: Measurement::unavailable(9_900, MeasurementGap::SamplingFailed),
        ..MachineTelemetry::default()
    };
    assert_eq!(telemetry.oldest_measured_age_ms(10_000), Some(6_000));
}

#[test]
fn a_legacy_class_list_decodes_as_undated_completions() {
    let legacy = serde_json::json!({
        "projectId": "p",
        "slotId": "slot-7",
        "path": "/tmp/slot-7",
        "repository": "/tmp/repo",
        "lifecycle": "idle",
        "cellEpoch": 3,
        "lastSealedCommit": "abc",
        "lastUsedUnixMs": 4,
        "warmCommandClasses": ["cargoTest", "vitest", "cargoTest"]
    });
    let mut state: PersistentCellState = serde_json::from_value(legacy).unwrap();
    assert!(state.is_warm_for(CellCommandClass::CargoTest));
    assert!(state.is_warm_for(CellCommandClass::Vitest));
    assert!(!state.is_warm_for(CellCommandClass::CargoClippy));
    assert_eq!(
        state.last_completed(CellCommandClass::CargoTest),
        Some(&ClassCompletion {
            class: CellCommandClass::CargoTest,
            commit: None,
            finished_at_unix_ms: 0,
        })
    );
    assert_eq!(state.class_completions.len(), 2, "one entry per class");

    state.record_completion(CellCommandClass::CargoTest, Some("def".into()), 9);
    assert_eq!(state.class_completions.len(), 2);
    let value = serde_json::to_value(&state).unwrap();
    assert!(value.get("warmCommandClasses").is_none());
    assert_eq!(
        value["classCompletions"][0],
        serde_json::json!({"class": "cargoTest", "commit": "def", "finishedAtUnixMs": 9})
    );
    let round: PersistentCellState = serde_json::from_value(value).unwrap();
    assert_eq!(round, state);
}

#[test]
fn a_legacy_occupant_cell_carries_neither_residency_nor_occupancy() {
    let legacy = serde_json::json!({
        "projectId": "p",
        "slotId": "slot-7",
        "path": "/tmp/slot-7",
        "workspaceName": "slot-7",
        "repository": "/tmp/repo",
        "materializationKind": "jujutsuWorkspace",
        "lifecycle": "active",
        "cellEpoch": 3,
        "lastSealedCommit": null,
        "lastUsedUnixMs": 4,
        "occupant": {
            "kind": "lifetime",
            "state": { "declaration": { "leaseId": "job:job-1" } }
        }
    });
    let state: PersistentCellState = serde_json::from_value(legacy).unwrap();
    assert_eq!(state.cell_id, "slot-7");
    assert_eq!(state.residency, None);
    assert!(state.occupancy.is_empty());

    let value = serde_json::to_value(state).unwrap();
    assert_eq!(value["slotId"], "slot-7");
    assert_eq!(value["materializationKind"], "jujutsuWorkspace");
    assert!(value.get("occupant").is_none());
    assert!(value.get("occupancy").is_none());
    assert!(value.get("cellId").is_none());
    assert!(value.get("checkoutKind").is_none());
}

#[test]
fn cell_transitions_round_trip_and_a_newer_kind_decodes_as_unknown() {
    let fleet = FleetSnapshot {
        cell_transitions: vec![CellTransitionInFlight {
            project_id: "p".into(),
            cell_id: "slot-1".into(),
            kind: CellTransitionKind::Seed,
            since_unix_ms: 7,
        }],
        ..FleetSnapshot::default()
    };
    let value = serde_json::to_value(&fleet).unwrap();
    assert_eq!(value["cellTransitions"][0]["kind"], "seed");
    assert_eq!(value["cellTransitions"][0]["cellId"], "slot-1");
    assert_eq!(
        serde_json::from_value::<FleetSnapshot>(value).unwrap(),
        fleet
    );
    assert!(serde_json::to_value(FleetSnapshot::default())
        .unwrap()
        .get("cellTransitions")
        .is_none());
    assert_eq!(
        serde_json::from_value::<CellTransitionKind>(serde_json::json!("compaction")).unwrap(),
        CellTransitionKind::Unknown
    );
}

#[test]
fn renamed_checkout_variants_preserve_wire_tags() {
    assert_eq!(
        serde_json::to_value(CellExecutionStage::CheckingOut).unwrap(),
        "materializing"
    );
    assert_eq!(
        serde_json::to_value(StorageFailureStage::ProvisioningCheckout).unwrap(),
        "provisioningMaterialization"
    );
    let operation = ResidencyOperation::RefreshCheckout {
        fence: ResidencyFence {
            holder: sample_holder(),
            incarnation_id: "incarnation".into(),
            cell_epoch: 1,
        },
        base_commit: "base".into(),
        require_clean: false,
        hold_for_terminal_command: false,
    };
    assert_eq!(
        serde_json::to_value(operation).unwrap()["operation"],
        "refreshMaterialization"
    );
}

#[test]
fn runtime_policy_orders_watermark_critical_and_pressure_lines() {
    let valid = ExecutorRuntimePolicy::default();
    assert!(ExecutorRuntimePolicy {
        storage_critical_free_bytes: valid.idle_retention_pressure_free_bytes,
        ..valid.clone()
    }
    .validate()
    .is_err());
    assert!(ExecutorRuntimePolicy {
        storage_critical_free_bytes: valid.free_disk_watermark_bytes,
        ..valid.clone()
    }
    .validate()
    .is_err());

    let mut written_before = serde_json::to_value(&valid).unwrap();
    written_before
        .as_object_mut()
        .unwrap()
        .remove("storageCriticalFreeBytes");
    let loaded: ExecutorRuntimePolicy = serde_json::from_value(written_before).unwrap();
    assert_eq!(
        loaded.storage_critical_free_bytes,
        STORAGE_CRITICAL_FREE_BYTES
    );
    assert!(loaded.validate().is_ok());
}

#[test]
fn tight_verdict_and_disk_refusal_round_trip_and_default() {
    assert_eq!(
        serde_json::to_value(DiskHealthStatus::Tight).unwrap(),
        "tight"
    );
    let decline = DiskDecline {
        free_bytes: 1,
        floor_bytes: 2,
        outlook: DiskReliefOutlook::Unrelieved { held_bytes: 3 },
    };
    let value = serde_json::to_value(decline).unwrap();
    assert_eq!(value["outlook"]["state"], "unrelieved");
    assert_eq!(value["outlook"]["heldBytes"], 3);
    assert_eq!(
        serde_json::from_value::<DiskDecline>(value).unwrap(),
        decline
    );

    let older: DiskHealth = serde_json::from_value(serde_json::json!({
        "budgetBytes": null,
        "status": "ok",
        "sweepStatus": "completed",
        "sweepGeneration": 1,
        "cleanupBlocked": false,
        "cleanupLastError": null,
        "cleanupFailingPath": null,
        "cleanupSkippedEntries": null
    }))
    .unwrap();
    assert_eq!(older.watermark_bytes, 0);
    assert_eq!(older.pressure, None);
    assert!(older.quarantine_targets_stripped.is_empty());
}

#[test]
fn runtime_policy_validation_rejects_zero_without_weakening_optional_budgets() {
    let valid = ExecutorRuntimePolicy::default();
    assert!(valid.validate().is_ok());
    assert!(ExecutorRuntimePolicy {
        concurrency_units: 0,
        ..valid.clone()
    }
    .validate()
    .is_err());
    assert!(ExecutorRuntimePolicy {
        idle_retention_floor_per_project: 0,
        ..valid.clone()
    }
    .validate()
    .is_err());
    assert!(
        ExecutorRuntimePolicy {
            idle_retention_floor_per_project: 4,
            idle_retention_ceiling_per_project: 2,
            ..valid.clone()
        }
        .validate()
        .is_err(),
        "a ceiling under the floor would evict below the guaranteed warm cell"
    );
    assert!(ExecutorRuntimePolicy {
        idle_retention_pressure_free_bytes: 0,
        ..valid.clone()
    }
    .validate()
    .is_err());
    assert!(ExecutorRuntimePolicy {
        maximum_queue_depth: 0,
        ..valid.clone()
    }
    .validate()
    .is_err());
    assert!(ExecutorRuntimePolicy {
        free_disk_watermark_bytes: 0,
        ..valid.clone()
    }
    .validate()
    .is_err());
    assert!(ExecutorRuntimePolicy {
        memory_budget_bytes: Some(0),
        ..valid.clone()
    }
    .validate()
    .is_err());
    assert!(ExecutorRuntimePolicy {
        disk_growth_budget_bytes: Some(0),
        ..valid
    }
    .validate()
    .is_err());
}

#[test]
fn stall_policy_defaults_validate_and_a_policy_without_them_decodes() {
    let cpu = StallInstrumentPolicy::CPU_DEFAULT;
    let memory = StallInstrumentPolicy::MEMORY_DEFAULT;

    let mut legacy = serde_json::to_value(ExecutorRuntimePolicy::default()).unwrap();
    for field in [
        "cpuAdmission",
        "memoryAdmission",
        "diskWriteStall",
        "diskWriteLatency",
        "pressureFreeFractionPermille",
        "criticalFreeFractionPermille",
    ] {
        legacy.as_object_mut().unwrap().remove(field);
    }
    let decoded: ExecutorRuntimePolicy = serde_json::from_value(legacy).unwrap();
    assert_eq!(decoded.cpu_admission, cpu);
    assert_eq!(decoded.memory_admission, memory);
    assert_eq!(
        decoded.disk_write_stall,
        StallInstrumentPolicy::DISK_WRITE_STALL_DEFAULT
    );
    assert_eq!(
        decoded.disk_write_latency,
        StallInstrumentPolicy::DISK_WRITE_LATENCY_DEFAULT
    );
    assert_eq!(decoded.pressure_free_fraction_permille, 100);
    assert_eq!(decoded.critical_free_fraction_permille, 20);
}

#[test]
fn the_pressure_line_is_a_fraction_of_a_large_volume_and_a_floor_on_a_small_one() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let policy = ExecutorRuntimePolicy::default();
    let fedora = 3_686 * GIB;
    let (pressure, critical) = policy.storage_lines(fedora);
    assert_eq!(pressure, fedora / 10);
    assert_eq!(critical, fedora / 50);

    let small = 256 * GIB;
    assert_eq!(
        policy.storage_lines(small),
        (
            IDLE_RETENTION_PRESSURE_FREE_BYTES,
            STORAGE_CRITICAL_FREE_BYTES
        )
    );

    let absolute = ExecutorRuntimePolicy {
        pressure_free_fraction_permille: 0,
        critical_free_fraction_permille: 0,
        ..policy
    };
    assert!(absolute.validate().is_ok());
    assert_eq!(
        absolute.storage_lines(fedora),
        (
            IDLE_RETENTION_PRESSURE_FREE_BYTES,
            STORAGE_CRITICAL_FREE_BYTES
        )
    );

    let inverted = ExecutorRuntimePolicy {
        critical_free_fraction_permille: 100,
        ..ExecutorRuntimePolicy::default()
    };
    assert!(inverted.validate().is_err());
}

#[test]
fn the_disk_write_verdict_combines_its_arms() {
    let at = |state, since, measured| StallInstrumentHealth {
        state,
        reading: Some(0.1),
        state_since_unix_ms: Some(since),
        measured_at_unix_ms: Some(measured),
    };
    let unknown = StallInstrumentHealth::default();
    assert_eq!(
        combine_arms(&unknown, &unknown).state,
        StallInstrumentState::Unknown
    );
    let accepting = at(StallInstrumentState::Accepting, 10, 50);
    let pressured = at(StallInstrumentState::Pressured, 20, 40);
    let combined = combine_arms(&accepting, &pressured);
    assert_eq!(combined.state, StallInstrumentState::Pressured);
    assert_eq!(combined.state_since_unix_ms, Some(20));
    assert_eq!(
        combined.measured_at_unix_ms,
        Some(40),
        "a pressured verdict is as fresh as its pressured arm, never the healthy one"
    );
    let combined = combine_arms(&accepting, &unknown);
    assert_eq!(combined.state, StallInstrumentState::Accepting);
    assert_eq!(combined.measured_at_unix_ms, Some(50));

    let mut arms = DiskWriteArms {
        stall: at(StallInstrumentState::Pressured, 20, 40),
        latency: at(StallInstrumentState::Pressured, 20, 45),
        last_pressured_unix_ms: None,
    };
    assert_eq!(arms.pressured_arm(), Some(DiskWriteArm::Latency));
    arms.latency.measured_at_unix_ms = Some(40);
    assert_eq!(arms.pressured_arm(), Some(DiskWriteArm::Stall));
    arms.stall.state = StallInstrumentState::Accepting;
    assert_eq!(arms.pressured_arm(), Some(DiskWriteArm::Latency));
    arms.latency.state = StallInstrumentState::Accepting;
    assert_eq!(arms.pressured_arm(), None);
    assert!(StallInstrument::DiskWrite.holds_class(CellCommandClass::CargoTest));
    assert!(!StallInstrument::DiskWrite.holds_class(CellCommandClass::Vitest));
    assert!(StallInstrument::Memory.holds_class(CellCommandClass::Vitest));
}

fn arm_at(state: StallInstrumentState, reading: f64, measured: u64) -> StallInstrumentHealth {
    StallInstrumentHealth {
        state,
        reading: Some(reading),
        state_since_unix_ms: Some(measured.saturating_sub(20_000)),
        measured_at_unix_ms: Some(measured),
    }
}

#[test]
fn the_cpu_verdict_combines_its_arms() {
    let now = 1_000_000;
    let mut host = HostHealth {
        cpu_admission: arm_at(StallInstrumentState::Accepting, 0.45, now - 2_000),
        cpu_lowered_wait: arm_at(StallInstrumentState::Pressured, 0.86, now - 2_000),
        ..HostHealth::default()
    };
    let verdict = host.stall(StallInstrument::Cpu);
    assert_eq!(verdict.state, StallInstrumentState::Pressured);
    assert_eq!(verdict.reading, Some(0.45), "the utilisation arm's figure");
    assert!(verdict.holds(now));
    assert_eq!(host.cpu_arms().pressured_arm(), Some(CpuArm::LoweredWait));
    host.cpu_admission.state = StallInstrumentState::Pressured;
    assert_eq!(
        host.cpu_arms().pressured_arm(),
        Some(CpuArm::Utilization),
        "utilisation wins a tie"
    );
    host.cpu_lowered_wait.measured_at_unix_ms = Some(now - 1_000);
    assert_eq!(host.cpu_arms().pressured_arm(), Some(CpuArm::LoweredWait));

    let unlowered = HostHealth {
        cpu_admission: arm_at(StallInstrumentState::Accepting, 0.45, now - 2_000),
        ..HostHealth::default()
    };
    assert_eq!(
        unlowered.stall(StallInstrument::Cpu),
        unlowered.cpu_admission
    );
    assert!(unlowered.stall_blindness(now).is_empty());
}

#[test]
fn the_cpu_arms_go_blind_by_their_own_rule() {
    let now = 1_000_000;
    let stale = now - MACHINE_SAMPLE_BLIND_AFTER_MS - 1;
    let host = HostHealth {
        cpu_admission: arm_at(StallInstrumentState::Accepting, 0.45, now - 2_000),
        cpu_lowered_wait: arm_at(StallInstrumentState::Pressured, 0.86, stale),
        ..HostHealth::default()
    };
    assert!(matches!(
        host.cpu_arms().blindness(now),
        Some(StallBlindness::InstrumentFault {
            instrument: StallInstrument::Cpu,
            sampler_age_ms: 2_000,
            ..
        })
    ));
    assert!(!host.stall(StallInstrument::Cpu).holds(now));
    assert_eq!(host.sampler_blind_instrument(now), None);
    assert_eq!(host.cpu_arms().holding_arm(now), None);

    for stale_state in [
        StallInstrumentState::Accepting,
        StallInstrumentState::Pressured,
    ] {
        let saturated = HostHealth {
            cpu_admission: arm_at(StallInstrumentState::Pressured, 0.95, now - 2_000),
            cpu_lowered_wait: arm_at(stale_state, 0.86, stale),
            ..HostHealth::default()
        };
        assert!(matches!(
            saturated.cpu_arms().blindness(now),
            Some(StallBlindness::InstrumentFault { .. })
        ));
        assert_eq!(
            saturated.cpu_arms().holding_arm(now),
            Some(CpuArm::Utilization),
            "{stale_state:?}"
        );
        assert!(saturated.stall(StallInstrument::Cpu).holds(now));
    }

    let sampler_blind = HostHealth {
        cpu_admission: arm_at(StallInstrumentState::Accepting, 0.45, stale),
        cpu_lowered_wait: arm_at(StallInstrumentState::Accepting, 0.1, now - 2_000),
        ..HostHealth::default()
    };
    assert_eq!(
        sampler_blind.sampler_blind_instrument(now),
        Some((StallInstrument::Cpu, MACHINE_SAMPLE_BLIND_AFTER_MS + 1))
    );
}

#[test]
fn lowered_cpu_reads_waiting_as_runnable_less_cpu() {
    let unstarved = LoweredCpu {
        window_ms: 5_000,
        cpu_ms: 5_000,
        runnable_ms: 5_000,
        performance_cpu_ms: Some(5_000),
        trees: 1,
    };
    assert_eq!(unstarved.wait_share(), Some(0.0));
    assert_eq!(unstarved.waiting_threads(), Some(0.0));
    let starved = LoweredCpu {
        window_ms: 5_000,
        cpu_ms: 15_100,
        runnable_ms: 89_300,
        performance_cpu_ms: Some(5_285),
        trees: 4,
    };
    let share = starved.wait_share().unwrap();
    assert!((share - 0.831).abs() < 0.001, "{share}");
    assert!((starved.running_cores().unwrap() - 3.02).abs() < 1e-9);
    assert!((starved.performance_share().unwrap() - 0.35).abs() < 1e-9);
    let trickle = LoweredCpu {
        window_ms: 5_000,
        cpu_ms: 100,
        runnable_ms: 1_000,
        performance_cpu_ms: None,
        trees: 1,
    };
    assert_eq!(trickle.wait_share(), Some(0.0));
    assert_eq!(
        LoweredCpu::default().wait_share(),
        Some(0.0),
        "no lowered tree is a measured zero"
    );
    assert_eq!(
        LoweredCpu {
            trees: 1,
            ..LoweredCpu::default()
        }
        .wait_share(),
        None,
        "a tree's empty window is no reading"
    );
}

#[test]
fn cpu_pressure_keeps_the_legacy_cluster_wire_shape() {
    let mut wire = serde_json::json!({
        "utilization": 0.5, "user": 0.375, "system": 0.125, "logicalCores": 36,
        "clusters": {
            "efficiency": {"logicalCpus": 24, "utilization": 0.25},
            "performance": {"logicalCpus": 12, "utilization": 1.0}
        }
    });
    let pressure: CpuPressure = serde_json::from_value(wire.clone()).unwrap();
    let tiers = pressure.clusters.unwrap();
    assert_eq!(
        (tiers.lower.logical_cpus, tiers.highest.logical_cpus),
        (24, 12)
    );
    assert_eq!(
        (tiers.lower.utilization, tiers.highest.utilization),
        (0.25, 1.0)
    );
    assert_eq!(serde_json::to_value(pressure).unwrap(), wire);

    wire.as_object_mut().unwrap().remove("clusters");
    let aggregate: CpuPressure = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(aggregate.clusters, None);
    assert_eq!(serde_json::to_value(aggregate).unwrap(), wire);
}

#[test]
fn the_lowered_wait_hold_says_what_waits_and_what_is_idle() {
    let lowered = LoweredCpu {
        window_ms: 5_000,
        cpu_ms: 15_000,
        runnable_ms: 107_000,
        performance_cpu_ms: Some(5_400),
        trees: 4,
    };
    let cpu = CpuPressure {
        utilization: 0.45,
        user: 0.4,
        system: 0.05,
        logical_cores: 16,
        clusters: Some(CpuClusters {
            lower: CpuCluster {
                logical_cpus: 4,
                utilization: 1.0,
            },
            highest: CpuCluster {
                logical_cpus: 12,
                utilization: 0.27,
            },
        }),
    };
    let hold = LoweredWaitHold::of(
        lowered.wait_share().unwrap(),
        Some(&lowered),
        Some(&cpu),
        StallInstrumentPolicy::CPU_LOWERED_WAIT_DEFAULT,
    );
    let evidence = AdmissionHoldEvidence::Pressure {
        cpu_pressured: true,
        cpu_lowered_wait: Some(hold),
        memory_stalled: false,
        disk_write_stalled: false,
        disk_write_device: None,
        disk_write_arm: None,
        available_memory_bytes: None,
        owed_memory_bytes: 0,
        memory_floor_bytes: 0,
    };
    let round_trip: AdmissionHoldEvidence =
        serde_json::from_value(serde_json::to_value(&evidence).unwrap()).unwrap();
    assert_eq!(round_trip, evidence);
}

#[test]
fn the_cpu_arms_and_lowered_reading_are_adopted_by_their_own_stamps() {
    let mut report = ExecutorSubstrateReport::default();
    report.host.cpu_admission = arm_at(StallInstrumentState::Accepting, 0.4, 10_000);
    report.host.cpu_lowered_wait = arm_at(StallInstrumentState::Pressured, 0.8, 30_000);
    let mut sample = MachineSample::of_report(&report);
    sample.cpu_admission = arm_at(StallInstrumentState::Accepting, 0.5, 20_000);
    sample.cpu_lowered_wait = arm_at(StallInstrumentState::Accepting, 0.1, 25_000);
    sample.lowered_cpu = Measurement::measured(20_000, LoweredCpu::default());
    assert!(report.adopt_newer_readings(&sample));
    assert_eq!(report.host.cpu_admission, sample.cpu_admission);
    assert_eq!(
        report.host.cpu_lowered_wait.measured_at_unix_ms,
        Some(30_000),
        "an older arm never displaces a newer one"
    );
    assert_eq!(report.host.lowered_cpu, sample.lowered_cpu);
    assert!(!report.adopt_newer_readings(&sample), "nothing newer twice");
}

#[test]
fn stall_instrument_policy_rejects_invalid_bars_and_windows() {
    for (instrument, valid) in [
        (
            StallGauge::Cpu(CpuArm::Utilization),
            StallInstrumentPolicy::CPU_DEFAULT,
        ),
        (
            StallGauge::Cpu(CpuArm::LoweredWait),
            StallInstrumentPolicy::CPU_LOWERED_WAIT_DEFAULT,
        ),
        (StallGauge::Memory, StallInstrumentPolicy::MEMORY_DEFAULT),
        (
            StallGauge::DiskWrite(DiskWriteArm::Stall),
            StallInstrumentPolicy::DISK_WRITE_STALL_DEFAULT,
        ),
        (
            StallGauge::DiskWrite(DiskWriteArm::Latency),
            StallInstrumentPolicy::DISK_WRITE_LATENCY_DEFAULT,
        ),
    ] {
        assert!(valid.validate(instrument).is_ok(), "{instrument:?}");
        let out_of_range = if instrument.reads_milliseconds() {
            -1.0
        } else {
            1.01
        };
        for invalid in [
            StallInstrumentPolicy {
                entry: f64::NAN,
                ..valid
            },
            StallInstrumentPolicy {
                entry: out_of_range,
                ..valid
            },
            StallInstrumentPolicy {
                clear: -0.01,
                ..valid
            },
            StallInstrumentPolicy {
                clear: valid.entry,
                ..valid
            },
            StallInstrumentPolicy {
                entry_window_ms: 0,
                ..valid
            },
            StallInstrumentPolicy {
                clear_window_ms: 0,
                ..valid
            },
        ] {
            invalid.validate(instrument).unwrap_err();
        }
        let mut policy = ExecutorRuntimePolicy::default();
        match instrument {
            StallGauge::Cpu(CpuArm::Utilization) => {
                policy.cpu_admission.clear = policy.cpu_admission.entry
            }
            StallGauge::Cpu(CpuArm::LoweredWait) => {
                policy.cpu_lowered_wait.clear = policy.cpu_lowered_wait.entry
            }
            StallGauge::Memory => policy.memory_admission.clear = policy.memory_admission.entry,
            StallGauge::DiskWrite(DiskWriteArm::Stall) => {
                policy.disk_write_stall.clear = policy.disk_write_stall.entry
            }
            StallGauge::DiskWrite(DiskWriteArm::Latency) => {
                policy.disk_write_latency.clear = policy.disk_write_latency.entry
            }
        }
        assert!(policy.validate().is_err());
    }
}

#[test]
fn stall_instrument_blindness_and_freshness_derive_from_the_reading_age() {
    let never = StallInstrumentHealth::default();
    assert_eq!(never.blind_age_ms(1_000_000), None);
    assert!(!never.fresh(1_000_000));
    let pressured = StallInstrumentHealth {
        state: StallInstrumentState::Pressured,
        reading: Some(0.2),
        state_since_unix_ms: Some(0),
        measured_at_unix_ms: Some(10_000),
    };
    let at_bound = 10_000 + MACHINE_SAMPLE_BLIND_AFTER_MS;
    assert!(pressured.holds(at_bound));
    assert_eq!(pressured.blind_age_ms(at_bound), None);
    assert!(!pressured.holds(at_bound + 1));
    assert_eq!(
        pressured.blind_age_ms(at_bound + 1),
        Some(MACHINE_SAMPLE_BLIND_AFTER_MS + 1)
    );
}

#[test]
fn stall_blindness_is_the_samplers_only_when_cpu_is_blind_too() {
    let now = 100_000;
    let at = |measured_at| StallInstrumentHealth {
        state: StallInstrumentState::Pressured,
        reading: Some(0.5),
        state_since_unix_ms: Some(0),
        measured_at_unix_ms: Some(measured_at),
    };
    let stale = now - MACHINE_SAMPLE_BLIND_AFTER_MS - 1;
    let mut host = HostHealth {
        cpu_admission: StallInstrumentHealth {
            state: StallInstrumentState::Accepting,
            ..at(now - 2_000)
        },
        disk_write_arms: DiskWriteArms {
            stall: at(stale),
            latency: at(stale),
            last_pressured_unix_ms: None,
        },
        ..HostHealth::default()
    };
    assert_eq!(
        host.stall_blindness(now),
        [StallBlindness::InstrumentFault {
            instrument: StallInstrument::DiskWrite,
            age_ms: MACHINE_SAMPLE_BLIND_AFTER_MS + 1,
            sampler_age_ms: 2_000,
        }]
    );
    assert_eq!(host.sampler_blind_instrument(now), None);
    assert!(
        !host.stall(StallInstrument::DiskWrite).holds(now),
        "a faulted pressured verdict holds nothing"
    );

    host.cpu_admission.measured_at_unix_ms = Some(stale);
    let blindness = host.stall_blindness(now);
    assert_eq!(blindness.len(), 2);
    assert!(blindness.iter().all(|blindness| blindness.holds()));
    assert_eq!(
        host.sampler_blind_instrument(now),
        Some((StallInstrument::Cpu, MACHINE_SAMPLE_BLIND_AFTER_MS + 1))
    );

    host.cpu_admission = StallInstrumentHealth::default();
    assert_eq!(
        host.sampler_blind_instrument(now),
        Some((
            StallInstrument::DiskWrite,
            MACHINE_SAMPLE_BLIND_AFTER_MS + 1
        ))
    );
}

#[test]
fn a_sample_freshens_each_disk_write_arm_by_its_own_stamp() {
    let arm = |state, measured_at| StallInstrumentHealth {
        state,
        reading: Some(0.01),
        state_since_unix_ms: Some(1),
        measured_at_unix_ms: Some(measured_at),
    };
    let mut report = ExecutorSubstrateReport::default();
    report.host.disk_write_arms = DiskWriteArms {
        stall: arm(StallInstrumentState::Accepting, 10_000),
        latency: arm(StallInstrumentState::Accepting, 30_000),
        last_pressured_unix_ms: Some(5),
    };
    let mut sample = MachineSample::of_report(&report);
    sample.disk_write_arms = DiskWriteArms {
        stall: arm(StallInstrumentState::Pressured, 25_000),
        latency: arm(StallInstrumentState::Accepting, 20_000),
        last_pressured_unix_ms: Some(25_000),
    };
    assert!(report.adopt_newer_readings(&sample));
    let arms = &report.host.disk_write_arms;
    assert_eq!(
        arms.stall, sample.disk_write_arms.stall,
        "the newer arm is taken"
    );
    assert_eq!(
        arms.latency.measured_at_unix_ms,
        Some(30_000),
        "an older arm never displaces a newer one"
    );
    assert_eq!(arms.last_pressured_unix_ms, Some(25_000));
    assert_eq!(
        report.host.stall(StallInstrument::DiskWrite).state,
        StallInstrumentState::Pressured
    );
    assert!(!report.adopt_newer_readings(&sample), "nothing newer twice");
}

#[test]
fn cpu_attribution_names_measured_consumers_only_while_fresh_and_commands_are_small() {
    let now = 100_000;
    let cpu = Measurement::measured(
        now,
        CpuPressure {
            utilization: 1.0,
            user: 0.53,
            system: 0.47,
            logical_cores: 16,
            clusters: None,
        },
    );
    let mut outside = Measurement::measured(
        now,
        OutsideCpu {
            window_ms: 5_000,
            command_cores: 0.3,
            command_accounting_complete: true,
            cairn_cores: 1.1,
            total_cores: 5.7,
            top: vec![OutsideCpuProcess {
                command: "node".into(),
                pid: 4812,
                nice: Some(0),
                cores: 3.1,
                runner_child: true,
                ..OutsideCpuProcess::default()
            }],
            ..OutsideCpu::default()
        },
    );
    describe_cpu_attribution(&cpu, &outside, now).unwrap();
    let captured = CpuUtilizationAttribution::of(&cpu, &outside, now).unwrap();
    assert!(captured
        .describe(now + MACHINE_READING_STALE_AFTER_MS + 1)
        .is_none());
    assert!(
        describe_cpu_attribution(&cpu, &outside, now + MACHINE_READING_STALE_AFTER_MS).is_some()
    );
    outside.measured_at_unix_ms = now - MACHINE_READING_STALE_AFTER_MS - 1;
    assert!(describe_cpu_attribution(&cpu, &outside, now).is_none());
    outside.measured_at_unix_ms = now - 5_001;
    assert!(describe_cpu_attribution(&cpu, &outside, now).is_none());
    outside.measured_at_unix_ms = now;
    if let MeasurementReading::Measured { value } = &mut outside.reading {
        value.command_accounting_complete = false;
    }
    assert!(describe_cpu_attribution(&cpu, &outside, now).is_none());
    if let MeasurementReading::Measured { value } = &mut outside.reading {
        value.command_accounting_complete = true;
        value.command_cores = 8.0;
    }
    assert!(describe_cpu_attribution(&cpu, &outside, now).is_none());
    let unreadable = Measurement::unavailable(now, MeasurementGap::SamplingFailed);
    assert!(describe_cpu_attribution(&cpu, &unreadable, now).is_none());
    let old_condition = serde_json::json!({"cpuUtilization": {
        "utilization": 0.94, "entryUtilization": 0.90, "clearUtilization": 0.75,
        "stateSinceUnixMs": 1_000, "measuredAtUnixMs": 2_000
    }});
    assert!(matches!(
        serde_json::from_value::<HostPressureCondition>(old_condition).unwrap(),
        HostPressureCondition::CpuUtilization {
            attribution: None,
            ..
        }
    ));
}

#[test]
fn target_capacity_checks_lanes_without_overflow() {
    let mut capacity = CellTargetCapacity {
        target_share_bytes: u64::MAX,
        outside_bytes: 0,
        concurrent_lanes: 2,
    };
    assert!(!capacity.lanes_fit(u64::MAX));
    assert!(capacity.lanes_fit(u64::MAX / 2));
    capacity.concurrent_lanes = 0;
    assert!(capacity.lanes_fit(u64::MAX));
}

#[test]
fn cell_target_budget_round_trips_and_older_health_reports_no_budget() {
    let mut health = DiskHealth::default();
    assert!(serde_json::to_value(&health)
        .unwrap()
        .get("cellTargetBudget")
        .is_none());
    let older: DiskHealth = serde_json::from_value(serde_json::to_value(&health).unwrap()).unwrap();
    assert_eq!(older.cell_target_budget, None);
    health.cell_target_budget = Some(CellTargetBudgetReport {
        capacity: None,
        budget_bytes: 180,
        floor_bytes: 96,
        cells: 10,
        usages: vec![CellTargetUsage {
            project_id: "p".into(),
            cell_id: "slot-1".into(),
            target_bytes: 180,
            incremental_bytes: 32,
            incremental_universes: 5,
            at_unix_ms: 10,
        }],
        trims: vec![CellTargetTrim {
            project_id: "p".into(),
            cell_id: "slot-1".into(),
            removed_bytes: 126,
            stale_sessions_collected: 3,
            incremental_universes_collected: 2,
            at_unix_ms: 9,
            rung: Some("incremental".into()),
            incremental_bytes_removed: Some(100),
            staged_bytes: Some(130),
            last_incremental_loss: Some(CellTargetIncrementalLoss {
                at_unix_ms: 9,
                rung: "incremental".into(),
                bytes: 100,
            }),
        }],
    });
    let round_trip: DiskHealth =
        serde_json::from_value(serde_json::to_value(&health).unwrap()).unwrap();
    assert_eq!(round_trip.cell_target_budget, health.cell_target_budget);
    let mut value = serde_json::to_value(health.cell_target_budget.unwrap()).unwrap();
    value.as_object_mut().unwrap().remove("capacity");
    let older: CellTargetBudgetReport = serde_json::from_value(value).unwrap();
    assert_eq!(older.capacity, None);
    let capacity = CellTargetCapacity {
        target_share_bytes: 192,
        outside_bytes: 100,
        concurrent_lanes: 2,
    };
    let value = serde_json::to_value(&capacity).unwrap();
    assert_eq!(value["targetShareBytes"], 192);
    assert_eq!(
        serde_json::from_value::<CellTargetCapacity>(value).unwrap(),
        capacity
    );
}

#[test]
fn cell_target_trim_evidence_is_additive_and_camel_case() {
    let legacy = serde_json::json!({
        "projectId": "p", "cellId": "slot-1", "removedBytes": 3, "atUnixMs": 10
    });
    let mut trim: CellTargetTrim = serde_json::from_value(legacy.clone()).unwrap();
    assert_eq!(trim.rung, None);
    assert_eq!(trim.incremental_bytes_removed, None);
    assert_eq!(trim.staged_bytes, None);
    assert_eq!(trim.last_incremental_loss, None);
    let old_value = serde_json::to_value(&trim).unwrap();
    assert!(old_value.get("incrementalBytesRemoved").is_none());
    trim.rung = Some("wholeTarget".into());
    trim.incremental_bytes_removed = Some(7);
    trim.staged_bytes = Some(12);
    trim.last_incremental_loss = Some(CellTargetIncrementalLoss {
        at_unix_ms: 9,
        rung: "incremental".into(),
        bytes: 7,
    });
    let value = serde_json::to_value(&trim).unwrap();
    assert_eq!(value["incrementalBytesRemoved"], 7);
    assert_eq!(value["stagedBytes"], 12);
    assert_eq!(value["lastIncrementalLoss"]["atUnixMs"], 9);
    assert_eq!(value["lastIncrementalLoss"]["rung"], "incremental");
    assert_eq!(value["lastIncrementalLoss"]["bytes"], 7);
    assert!(value.get("last_incremental_loss").is_none());
    assert_eq!(
        serde_json::from_value::<CellTargetTrim>(value.clone()).unwrap(),
        trim
    );
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct OlderTrim {
        project_id: String,
        cell_id: String,
        removed_bytes: u64,
        at_unix_ms: u64,
    }
    let older: OlderTrim = serde_json::from_value(value).unwrap();
    assert_eq!(older.project_id, "p");
    assert_eq!(older.cell_id, "slot-1");
    assert_eq!(older.removed_bytes, 3);
    assert_eq!(older.at_unix_ms, 10);
}

#[test]
fn legacy_health_defaults_new_operator_fields() {
    let mut value = serde_json::to_value(ExecutorSubstrateReport::default()).unwrap();
    value.as_object_mut().unwrap().remove("appliedPolicy");
    value.as_object_mut().unwrap().remove("drainMode");
    let report: ExecutorSubstrateReport = serde_json::from_value(value).unwrap();
    assert_eq!(report.applied_policy, ExecutorRuntimePolicy::default());
    assert!(!report.drain_mode);

    let mut host_value = serde_json::to_value(HostHealth::default()).unwrap();
    host_value.as_object_mut().unwrap().remove("cpuAdmission");
    let host: HostHealth = serde_json::from_value(host_value).unwrap();
    assert_eq!(host.cpu_admission, StallInstrumentHealth::default());

    let mut older = serde_json::to_value(HostHealth {
        cpu_admission: StallInstrumentHealth {
            state: StallInstrumentState::Accepting,
            reading: Some(0.4),
            state_since_unix_ms: Some(1),
            measured_at_unix_ms: Some(5),
        },
        ..HostHealth::default()
    })
    .unwrap();
    older.as_object_mut().unwrap().remove("memoryAdmission");
    let host: HostHealth = serde_json::from_value(older).unwrap();
    assert_eq!(host.cpu_admission.state, StallInstrumentState::Accepting);
    assert_eq!(host.memory_admission, StallInstrumentHealth::default());
    assert_eq!(host.sampler_blind_instrument(5), None);
}
