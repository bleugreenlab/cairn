use super::*;

#[test]
fn memory_kill_legacy_decode_preserves_unknown_event_and_atomic_bound() {
    let legacy = serde_json::json!({
        "victimResidentBytes": 17_495_982_080_u64,
        "killedAtUnixMs": 10,
        "aloneOnMachineBytes": 66_482_995_200_u64
    });
    let mut kill: MemoryKill = serde_json::from_value(legacy).unwrap();
    assert_eq!(kill.event, None);
    assert!(!serde_json::to_value(kill)
        .unwrap()
        .as_object()
        .unwrap()
        .contains_key("event"));
    kill.event = Some(MemoryKillEvent {
        pid: Some(237152),
        victim_resident_bytes: Some(8_000_000_000),
        killed_at_unix_ms: 20,
        bound_bytes: Some(49_660_559_360),
        cause: MemoryKillCause::ExecutorCgroup,
    });
    let encoded = serde_json::to_value(kill).unwrap();
    let decoded: MemoryKill = serde_json::from_value(encoded.clone()).unwrap();
    assert_eq!(decoded, kill);
    assert_eq!(decoded.victim_resident_bytes, 17_495_982_080);
    assert_eq!(encoded["event"]["victimResidentBytes"], 8_000_000_000_u64);
}

#[test]
fn memory_diagnostic_bounds_and_absent_report_envelope() {
    let mut attach = MemoryDiagnosticAttach {
        run_id: "run-1".into(),
        anchor: crate::process_identity::ProcessAnchor {
            pid: 42,
            start_token: "10:20".into(),
        },
        duration_ms: 60_000,
    };
    assert!(attach.validate().is_ok());
    for invalid in [0, 60_001, u64::MAX] {
        attach.duration_ms = invalid;
        assert!(attach.validate().is_err());
    }
    attach.duration_ms = 1;
    assert!(attach.validate().is_ok());
    attach.anchor.pid = 0;
    assert!(attach.validate().is_err());
    attach.anchor.pid = 42;
    attach.anchor.start_token.clear();
    assert!(attach.validate().is_err());

    let absent = serde_json::to_value(ExecutorSubstrateReport::default()).unwrap();
    assert!(!absent.as_object().unwrap().contains_key("memoryDiagnostic"));
    let decoded: ExecutorSubstrateReport = serde_json::from_value(absent.clone()).unwrap();
    assert!(decoded.memory_diagnostic.is_none());
    assert_eq!(serde_json::to_value(decoded).unwrap(), absent);
}

#[test]
fn no_matching_executor_preserves_typed_refusal_reasons() {
    let reason = CellUnavailableReason::NoMatchingExecutor {
        rejected: vec![
            PlacementRefusal {
                drain_blockers: Vec::new(),
                executor_id: "builder".into(),
                executor_name: "builder".into(),
                reason: PlacementRejectionReason::TelemetryStale {
                    measurement: MachineMeasurement::Cpu,
                    age_ms: 100_000,
                    stale_after_ms: 90_000,
                },
                outside_target: false,
            },
            PlacementRefusal {
                drain_blockers: Vec::new(),
                executor_id: "drained".into(),
                executor_name: "drained".into(),
                reason: PlacementRejectionReason::Drained,
                outside_target: false,
            },
        ],
    };
    let value = serde_json::to_value(&reason).unwrap();
    assert_eq!(
        serde_json::from_value::<CellUnavailableReason>(value).unwrap(),
        reason
    );
}

#[test]
fn a_legacy_unit_no_matching_executor_outcome_still_decodes() {
    let stored = r#"{"status":"unavailable","reason":"noMatchingExecutor","diagnostic":"no executor advertises toolchain matlab"}"#;
    let CellOutcome::Unavailable { reason, diagnostic } =
        serde_json::from_str::<CellOutcome>(stored).unwrap()
    else {
        panic!("a stored unavailable outcome decodes as one");
    };
    assert_eq!(
        reason,
        CellUnavailableReason::NoMatchingExecutor {
            rejected: Vec::new()
        }
    );
    assert_eq!(diagnostic, "no executor advertises toolchain matlab");

    let current = CellUnavailableReason::NoMatchingExecutor {
        rejected: Vec::new(),
    };
    assert_eq!(
        serde_json::to_value(&current).unwrap(),
        serde_json::json!({"noMatchingExecutor": {"rejected": []}}),
        "new outcomes are written in the typed form only"
    );
    for (encoded, expected) in [
        (r#""provisioning""#, CellUnavailableReason::Provisioning),
        (
            r#"{"buildVolumeAbsent":{"path":"/cells"}}"#,
            CellUnavailableReason::BuildVolumeAbsent {
                path: "/cells".into(),
            },
        ),
        (
            r#"{"noMatchingExecutor":{}}"#,
            CellUnavailableReason::NoMatchingExecutor {
                rejected: Vec::new(),
            },
        ),
    ] {
        assert_eq!(
            serde_json::from_str::<CellUnavailableReason>(encoded).unwrap(),
            expected
        );
    }
    assert!(serde_json::from_str::<CellUnavailableReason>(r#""nonsense""#).is_err());
}

#[test]
fn memory_diagnostic_evidence_and_controls_round_trip_without_changing_absence() {
    let attach = MemoryDiagnosticAttach {
        run_id: "registered".into(),
        anchor: crate::process_identity::ProcessAnchor {
            pid: 42,
            start_token: "10:20".into(),
        },
        duration_ms: 60_000,
    };
    let evidence = MemoryDiagnosticEvidence {
        run_id: attach.run_id.clone(),
        anchor: attach.anchor.clone(),
        expires_at_unix_ms: 61_000,
        cached: None,
    };
    let report = ExecutorSubstrateReport {
        memory_diagnostic: Some(evidence.clone()),
        ..Default::default()
    };
    let decoded: ExecutorSubstrateReport =
        serde_json::from_value(serde_json::to_value(report).unwrap()).unwrap();
    assert_eq!(decoded.memory_diagnostic, Some(evidence));
    for message in [
        ExecutorMessage::MemoryDiagnosticRequest {
            correlation_id: "comparison".into(),
            expected_generation: 7,
            attach: Some(attach),
        },
        ExecutorMessage::MemoryDiagnosticRequest {
            correlation_id: "detach".into(),
            expected_generation: 7,
            attach: None,
        },
        ExecutorMessage::MemoryDiagnosticResponse {
            correlation_id: "comparison".into(),
            result: Ok(()),
        },
    ] {
        let wire = serde_json::to_value(message).unwrap();
        let decoded: ExecutorMessage = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), wire);
    }
}

#[test]
fn release_build_is_counted_as_compile_work_and_named_by_adoption_or_publish_leg() {
    assert_eq!(
        CellCommandClass::classify("bun run tauri build --bundles app --config {\"bundle\":{}}"),
        CellCommandClass::Other
    );
    assert_eq!(
        CellCommandClass::classify(
            "bun scripts/publish-leg.ts build --target x86_64-unknown-linux-gnu --publication p --out o"
        ),
        CellCommandClass::ReleaseBuild
    );
    for other_leg in ["manifest", "verify"] {
        assert_eq!(
            CellCommandClass::classify(&format!(
                "bun scripts/publish-leg.ts {other_leg} --target t --publication p --out o"
            )),
            CellCommandClass::Other
        );
    }
    assert_eq!(
        serde_json::to_value(CellCommandClass::ReleaseBuild).unwrap(),
        serde_json::json!(CellCommandClass::ReleaseBuild.as_str())
    );
}

#[test]
fn process_tree_adoption_frames_and_the_adopted_field_round_trip() {
    let adoption = ProcessTreeAdoption {
        key: "rebuild:attempt".into(),
        attempt_id: "attempt".into(),
        leader_pid: 42,
        label: "computer.cairn.rebuild".into(),
        command: "bun run tauri build".into(),
        command_class: CellCommandClass::ReleaseBuild,
        started_at_unix_ms: 7,
        resource_reservation: ResourceReservation {
            concurrency_units: 0,
            ..ResourceReservation::default()
        },
        command_resource_identity: None,
    };
    let measured = AdoptedTreeMeasurement {
        started_at_unix_ms: 7,
        finished_at_unix_ms: 9,
        duration_ms: 2,
        peak_rss_bytes: Some(1 << 30),
        peak_process: None,
        measurement_quality: ExecutionMeasurementQuality {
            duration: MeasurementQuality::Sampled,
            memory: MeasurementQuality::Sampled,
            disk: MeasurementQuality::Unavailable,
            memory_platform: None,
            disk_boundary: "none".into(),
        },
    };
    for message in [
        ExecutorMessage::ProcessTreeAdoptionRequest {
            correlation_id: "adopt".into(),
            expected_generation: 3,
            change: ProcessTreeAdoptionChange::Adopt {
                adoption: Box::new(adoption.clone()),
            },
        },
        ExecutorMessage::ProcessTreeAdoptionRequest {
            correlation_id: "release".into(),
            expected_generation: 3,
            change: ProcessTreeAdoptionChange::Release {
                key: adoption.key.clone(),
            },
        },
        ExecutorMessage::ProcessTreeAdoptionResponse {
            correlation_id: "adopt".into(),
            result: Ok(ProcessTreeAdoptionOutcome::Adopted {
                leader_start: "1:2".into(),
            }),
        },
        ExecutorMessage::ProcessTreeAdoptionResponse {
            correlation_id: "release".into(),
            result: Ok(ProcessTreeAdoptionOutcome::Released {
                measured: Some(measured),
            }),
        },
        ExecutorMessage::ProcessTreeAdoptionResponse {
            correlation_id: "refused".into(),
            result: Err("no live process 42".into()),
        },
    ] {
        let wire = serde_json::to_value(&message).unwrap();
        let decoded: ExecutorMessage = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(decoded, message);
    }
    let executing = ExecutingCellRequest {
        executor_id: String::new(),
        cell_id: String::new(),
        request_id: adoption.key.clone(),
        attempt_id: adoption.attempt_id.clone(),
        owner: None,
        command_class: CellCommandClass::ReleaseBuild,
        command: adoption.command.clone(),
        started_at_unix_ms: 7,
        process_ids: vec![42],
        priority: None,
        subscriber_count: 1,
        resource_reservation: adoption.resource_reservation.clone(),
        learned_estimate: None,
        command_resource_identity: None,
        live_usage: None,
        build_jobs: None,
        adopted: Some(AdoptedTree {
            label: adoption.label.clone(),
            leader_pid: 42,
        }),
        memory_phase: None,
        standalone: false,
    };
    let wire = serde_json::to_value(&executing).unwrap();
    assert_eq!(wire["adopted"]["leaderPid"], 42);
    assert_eq!(wire["commandClass"], "releaseBuild");
    let decoded: ExecutingCellRequest = serde_json::from_value(wire).unwrap();
    assert_eq!(decoded, executing);
}

#[test]
fn only_fresh_work_outside_an_existing_checkout_provisions() {
    let managed = RepositoryLocator::ManagedObjects {
        project_id: "p".into(),
        repository_id: "r".into(),
        object_format: GitObjectFormat::Sha1,
    };
    let colocated = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "r".into(),
        absolute_path: "/repo".into(),
    };
    let checkout = RepositoryLocator::ExistingCheckout {
        project_id: "p".into(),
        repository_id: "r".into(),
        absolute_path: "/checkout".into(),
    };
    let scratch = RepositoryLocator::ScratchOnly {
        owner_id: "o".into(),
    };
    for repository in [&managed, &colocated, &checkout, &scratch] {
        assert!(
            !admission_provisions(repository, true),
            "resident work provisions nothing: {repository:?}"
        );
    }
    assert!(admission_provisions(&managed, false));
    assert!(!admission_provisions(&checkout, false));
}

// WHY: build.rs derives the version from executor_protocol.rs's Version headings, so removing or
// renaming one can lower it.
#[test]
fn the_derived_protocol_version_is_the_ledgers_and_never_below_the_cutover() {
    const CUTOVER: u32 = 157;
    const SOURCE: &str = include_str!("../../executor_protocol.rs");
    const { assert!(EXECUTOR_PROTOCOL_VERSION >= CUTOVER) };
    assert_eq!(
        crate::executor_protocol_ledger::derive_version(
            SOURCE,
            crate::executor_protocol_ledger::ANCHOR
        ),
        Ok(u64::from(EXECUTOR_PROTOCOL_VERSION))
    );
    assert!(crate::executor_protocol_ledger::block_headings(
        SOURCE,
        crate::executor_protocol_ledger::ANCHOR
    )
    .unwrap()
    .iter()
    .any(|heading| heading.version
        == crate::executor_protocol_ledger::HeadingVersion::Bound(u64::from(CUTOVER))));
}

#[test]
fn five_state_slot_distance_round_trips_with_its_target() {
    let mut slot: SlotState = serde_json::from_value(serde_json::json!({
        "slotId": "slot-1", "projectId": "project", "headCommit": "head",
        "lastUsedUnixMs": 7, "lifecycle": "idle"
    }))
    .unwrap();
    assert_eq!(slot.last_distance, None);
    slot.last_distance = Some(crate::cache_distance::MeasuredDistance {
        target_commit: "different-target".into(),
        distance: crate::cache_distance::CacheDistance {
            files: 1,
            ..Default::default()
        },
        measured_at_unix_ms: 9,
    });
    let value = serde_json::to_value(&slot).unwrap();
    assert_eq!(value["lastDistance"]["targetCommit"], "different-target");
    assert_eq!(value["lastDistance"]["distance"]["files"], 1);
    assert_eq!(value["lastDistance"]["measuredAtUnixMs"], 9);
    assert_eq!(serde_json::from_value::<SlotState>(value).unwrap(), slot);
}

fn sample_executor_artifact(bytes: &[u8]) -> ExecutorArtifact {
    ExecutorArtifact {
        target: "aarch64-apple-darwin".into(),
        url: "https://runner.invalid/api/executor/artifact/aarch64-apple-darwin".into(),
        sha256: hex::encode(Sha256::digest(bytes)),
        size: bytes.len() as u64,
        distribution_id: "release-v92".into(),
    }
}

#[test]
fn executor_artifact_verification_names_declared_and_observed_size_and_digest() {
    let mut wrong_size = sample_executor_artifact(b"binary");
    wrong_size.size += 1;
    verify_bytes(b"binary", &wrong_size).unwrap_err();

    let mut wrong_digest = sample_executor_artifact(b"binary");
    wrong_digest.sha256 = "0".repeat(64);
    verify_bytes(b"binary", &wrong_digest).unwrap_err();
}

#[test]
fn update_fields_are_optional_for_pre_v92_messages() {
    let hello = ExecutorMessage::Hello {
        box_setup: None,
        reach_report: None,
        protocol_version: 91,
        advertisement: sample_advertisement(),
        warm_roots: WarmRootInventory::default(),
        enrollment: ExecutorEnrollmentIdentity::Colocated {
            supervision_nonce: String::new(),
        },
        executor_build_id: None,
        last_update: None,
    };
    let hello_value = serde_json::to_value(hello).unwrap();
    assert!(hello_value.get("last_update").is_none());
    assert!(hello_value.get("reach_report").is_none());
    let hello: ExecutorMessage = serde_json::from_value(hello_value).unwrap();
    assert!(matches!(
        hello,
        ExecutorMessage::Hello {
            reach_report: None,
            last_update: None,
            ..
        }
    ));

    let incompatible: ExecutorMessage = serde_json::from_value(serde_json::json!({
        "type": "protocolIncompatible",
        "expected": 92,
        "received": 91
    }))
    .unwrap();
    assert!(matches!(
        incompatible,
        ExecutorMessage::ProtocolIncompatible {
            manifest_url: None,
            ..
        }
    ));
}

#[test]
fn executor_inspection_carries_the_last_update_in_camel_case() {
    let report = sample_update_report();
    let value = serde_json::to_value(&report).unwrap();
    assert_eq!(
        value.get("toDistributionId"),
        Some(&serde_json::json!("release-v92"))
    );
    assert_eq!(value.get("toBuild"), Some(&serde_json::json!("new-build")));
    assert!(value.get("to_distribution_id").is_none());
    assert_eq!(
        serde_json::from_value::<UpdateReport>(value).unwrap(),
        report
    );
}

#[test]
fn link_stall_remediation_stays_above_progress_freshness() {
    const { assert!(EXECUTOR_LINK_STALL_REMEDIATION_MS > EXECUTOR_PROGRESS_FRESHNESS_MS) };
}

#[test]
fn executor_config_defaults_omitted_population_fields() {
    let config: ExecutorConfig = serde_json::from_value(serde_json::json!({
        "projectId": "p",
        "projectKey": "P",
        "defaultTimeoutSeconds": 30,
        "setupCommands": []
    }))
    .unwrap();
    assert!(config.populate.is_empty());
    assert!(config.population_source_root.is_none());
}

#[test]
fn cpu_time_sums_across_parts_and_keeps_the_weakest_quality() {
    assert_eq!(CpuTime::total([]), None);
    let mixed = CpuTime::total([CpuTime::authoritative(400), CpuTime::sampled(600)]).unwrap();
    assert_eq!(mixed.cpu_ms(), 1_000);
    assert_eq!(mixed.quality(), MeasurementQuality::Sampled);
    let kernel = CpuTime::total([CpuTime::authoritative(1), CpuTime::authoritative(2)]);
    assert_eq!(kernel, Some(CpuTime::authoritative(3)));
    assert_eq!(
        CpuTime::sampled(3_000).delivered_units_millis(1_000),
        Some(3_000)
    );
    assert_eq!(CpuTime::sampled(3_000).delivered_units_millis(0), None);
    let unmeasured = serde_json::json!({"cpuMs": 5, "quality": "unavailable"});
    assert!(serde_json::from_value::<CpuTime>(unmeasured).is_err());
}

#[test]
fn an_uncapped_label_claims_measurement_only_with_a_reading() {
    let reason = NoCapReason::PlatformHasNoCap;
    let measured = ExecutionAllocation::uncapped(2, reason, Some(CpuTime::sampled(5_000)), 1_000);
    assert_eq!(
        measured.enforcement,
        AllocationEnforcement::Measured { reason }
    );
    assert_eq!(measured.delivered_units_millis, Some(5_000));
    let unread = measured.reobserved(None, None, None, 1_000);
    assert_eq!(
        unread.enforcement,
        AllocationEnforcement::Advisory { reason }
    );
    assert_eq!(unread.granted_units, 2);
    assert_eq!(unread.delivered_units_millis, None);
}

#[test]
fn an_item_completion_report_carries_only_provisional_progress() {
    let report = RunnerCallback::ProcessItemCompleted {
        runner_context_id: "context".into(),
        stream_id: "turn-checks:job:check-0".into(),
        succeeded: true,
        exit_code: Some(0),
        timed_out: false,
        duration_ms: 1,
    };
    let mut wire = serde_json::to_value(&report).unwrap();
    assert!(wire.get("result").is_none());
    wire["result"] = serde_json::json!({"outcome": {"succeeded": true}});
    assert_eq!(
        serde_json::from_value::<RunnerCallback>(wire).unwrap(),
        report
    );
}

#[test]
fn batch_output_frame_preserves_legacy_process_event_shape() {
    let legacy = serde_json::json!({
        "kind": "processEvent",
        "runner_context_id": "context",
        "stream_id": "tool:0",
        "payload": "text",
    });
    let callback: RunnerCallback = serde_json::from_value(legacy.clone()).unwrap();
    assert!(matches!(
        &callback,
        RunnerCallback::ProcessEvent { frame: None, .. }
    ));
    assert_eq!(serde_json::to_value(callback).unwrap(), legacy);

    let mut current = legacy.clone();
    current["frame"] = serde_json::json!({
        "pipe": "stderr",
        "invocation": uuid::Uuid::nil(),
        "sequence": 1,
        "eof": true,
    });
    #[derive(Debug, Deserialize)]
    #[serde(tag = "kind", rename_all = "camelCase")]
    enum LegacyCallback {
        ProcessEvent {
            runner_context_id: String,
            stream_id: String,
            payload: String,
        },
    }
    let LegacyCallback::ProcessEvent {
        runner_context_id,
        stream_id,
        payload,
    } = serde_json::from_value(current.clone()).unwrap();
    assert_eq!(
        (
            runner_context_id.as_str(),
            stream_id.as_str(),
            payload.as_str()
        ),
        ("context", "tool:0", "text")
    );
    let current: RunnerCallback = serde_json::from_value(current).unwrap();
    assert!(matches!(
        current,
        RunnerCallback::ProcessEvent {
            frame: Some(BatchOutputFrame {
                pipe: BatchOutputPipe::Stderr,
                eof: Some(true),
                ..
            }),
            ..
        }
    ));
}

#[test]
fn a_census_counts_the_processes_that_did_a_jobs_work() {
    const MIB: u64 = 1 << 20;
    assert_eq!(
        BuildJobProcesses::from_peaks(vec![10 * MIB, 64 * MIB]),
        None
    );
    let few = BuildJobProcesses::from_peaks(vec![200 * MIB, 3_000 * MIB, 900 * MIB]).unwrap();
    assert_eq!(
        few,
        BuildJobProcesses {
            processes: 3,
            largest_bytes: 3_000 * MIB,
            typical_bytes: 900 * MIB,
        }
    );
    assert!(!few.speaks_for_a_typical_job());
    let batch = BuildJobProcesses::combine(
        Some(few),
        BuildJobProcesses::from_peaks(vec![1_200 * MIB; 6]),
    )
    .unwrap();
    assert_eq!(
        (batch.processes, batch.largest_bytes, batch.typical_bytes),
        (9, 3_000 * MIB, 1_200 * MIB)
    );
    assert_eq!(BuildJobProcesses::combine(None, Some(few)), Some(few));
}

#[test]
fn build_jobs_are_the_compile_slot_and_split_among_parallel_items() {
    let slot = BuildJobs::new(8);
    assert_eq!((slot.jobs, slot.cpu_width), (8, 8));
    let shared = slot.shared_by(2);
    assert_eq!((shared.cpu_width, shared.jobs), (4, 4));
    assert_eq!(slot.shared_by(16).jobs, 1, "never zero");

    let older: BuildJobs = serde_json::from_value(serde_json::json!({
        "jobs": 3,
        "cpuWidth": 8,
        "narrowed": { "admittedJobs": 5, "floorJobs": 3 },
        "memory": { "jobs": 3, "availableBytes": 1, "measuredAtUnixMs": 1, "perJobReserveBytes": 1 }
    }))
    .unwrap();
    assert_eq!((older.jobs, older.cpu_width), (3, 8));

    let wire: BuildJobs = serde_json::from_value(serde_json::to_value(slot).unwrap()).unwrap();
    assert_eq!(wire, slot);
    let command = ExecutionAllocation::uncapped(8, NoCapReason::CapNotImplemented, None, 1)
        .with_build_jobs(slot);
    assert_eq!(
        command.reobserved(None, None, None, 1).build_jobs,
        Some(slot)
    );
    assert_eq!(
        command
            .reobserved(Some(4), Some(shared), None, 1)
            .build_jobs,
        Some(shared)
    );
}

#[test]
fn the_uninstall_directive_is_additive_on_the_revoked_refusal() {
    let older_runner: ExecutorMessage = serde_json::from_value(serde_json::json!({
        "type": "enrollmentRejected",
        "reason": "revoked",
        "diagnostic": "revoked",
    }))
    .unwrap();
    assert_eq!(
        older_runner,
        ExecutorMessage::EnrollmentRejected {
            reason: EnrollmentRejectionReason::Revoked,
            diagnostic: "revoked".into(),
            uninstall: false,
        }
    );

    let plain = serde_json::to_value(&older_runner).unwrap();
    assert!(plain.get("uninstall").is_none(), "{plain}");

    let directed = serde_json::to_value(ExecutorMessage::EnrollmentRejected {
        reason: EnrollmentRejectionReason::Revoked,
        diagnostic: "removed".into(),
        uninstall: true,
    })
    .unwrap();
    assert_eq!(directed["uninstall"], true);

    let mut from_the_future = directed.clone();
    from_the_future["someLaterKey"] = serde_json::json!({"nested": true});
    assert!(matches!(
        serde_json::from_value::<ExecutorMessage>(from_the_future).unwrap(),
        ExecutorMessage::EnrollmentRejected {
            reason: EnrollmentRejectionReason::Revoked,
            uninstall: true,
            ..
        }
    ));
}

#[test]
fn batch_item_metadata_carries_the_items_own_cpu_and_width() {
    let mut command: CellExecutionMeta = serde_json::from_value(serde_json::json!({
        "slotId": "slot", "cellEpoch": 1, "startedAtUnixMs": 10,
        "finishedAtUnixMs": 5_010, "durationMs": 5_000, "peakRssBytes": 900,
    }))
    .unwrap();
    command.cpu = Some(CpuTime::sampled(9_000));
    command.allocation = Some(ExecutionAllocation::uncapped(
        2,
        NoCapReason::PlatformHasNoCap,
        command.cpu,
        5_000,
    ));
    let item: ProcessBatchItemOutcome = serde_json::from_value(serde_json::json!({
        "header": "h", "body": "", "succeeded": true, "suspended": false,
        "startedAtUnixMs": 20, "finishedAtUnixMs": 2_020, "durationMs": 2_000,
        "peakRssBytes": 300, "cpu": {"cpuMs": 5_000, "quality": "sampled"},
    }))
    .unwrap();
    let narrowed = command.for_batch_item(&item);
    assert_eq!(narrowed.duration_ms, Some(2_000));
    assert_eq!(narrowed.peak_rss_bytes, Some(300));
    assert_eq!(narrowed.cpu, Some(CpuTime::sampled(5_000)));
    let allocation = narrowed.allocation.unwrap();
    assert_eq!(allocation.granted_units, 2);
    assert_eq!(allocation.delivered_units_millis, Some(2_500));
    let mut shared = item.clone();
    shared.granted_units = Some(1);
    let shared = command.for_batch_item(&shared).allocation.unwrap();
    assert_eq!(shared.granted_units, 1);
}

// WHY: Serialized as a typed value rather than through serde_json::Value, whose key order
// depends on whether the preserve_order feature is enabled.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireVocabularyFrames {
    hello: ExecutorMessage,
    heartbeat: ExecutorMessage,
    cell_request: CellRequest,
    queued_cell_request: QueuedCellRequest,
    start_process: ResidencyOperation,
    executor_bound_lines: Vec<String>,
    env_names: Vec<String>,
    runtime_asset_limits: Vec<usize>,
}

fn wire_vocabulary_frames() -> WireVocabularyFrames {
    let bounds = ServiceBounds {
        memory_max_bytes: Some(12 << 30),
        swap_max_bytes: Some(0),
        tasks_max: Some(18_714),
        watchdog_secs: Some(180),
        host_memory_bytes: Some(16 << 30),
    };
    let mut advertisement = sample_advertisement();
    advertisement.capabilities.service_bounds = Some(bounds);
    let hello = ExecutorMessage::Hello {
        box_setup: None,
        reach_report: None,
        protocol_version: 171,
        advertisement: advertisement.clone(),
        warm_roots: WarmRootInventory::default(),
        enrollment: ExecutorEnrollmentIdentity::Colocated {
            supervision_nonce: "nonce".into(),
        },
        executor_build_id: None,
        last_update: None,
    };
    let heartbeat = ExecutorMessage::Heartbeat {
        advertisement,
        health: ExecutorSubstrateReport::default(),
        last_update: None,
        machine: Some(MachineSample {
            memory: Measurement::measured(
                8,
                MachineMemory {
                    total_bytes: 16,
                    available_bytes: 4,
                },
            ),
            volume: Measurement::unavailable_with(9, MeasurementGap::PermissionDenied, "EACCES"),
            build_volume: Some(Measurement::unavailable(
                9,
                MeasurementGap::BuildVolumeAbsent,
            )),
            ..MachineSample::default()
        }),
    };
    let queued_cell_request = QueuedCellRequest {
        admission_kind: CellAdmissionKind::Residency,
        executor_id: "e".into(),
        request_id: "r".into(),
        attempt_id: "a".into(),
        project_id: "p".into(),
        command: "true".into(),
        command_class: CellCommandClass::Other,
        owner: None,
        priority: CellPriority::WriteCheck,
        effective_priority: Some(CellPriority::AgentInteractive),
        requesting_job_id: Some("j".into()),
        affinity_key: None,
        command_resource_identity: None,
        queued_at_unix_ms: 3,
        resource_reservation: ResourceReservation::default(),
        learned_estimate: None,
        subscriber_count: 1,
        substrate_hold: None,
        placement: None,
    };
    let kind = ResidentProcessKind::DevInstance {
        source_terminal_session_id: None,
    };
    let mut process = sample_resident_process(kind.clone()).spec.unwrap();
    process.relay = Some(ResidentRelayGrant {
        relay_id: ResidentRelayId("relay-1".into()),
    });
    process.runtime_packages = vec![ResidentRuntimeAsset {
        path: "@cairn/sdk/package.json".into(),
        data: b"{}".to_vec(),
    }];
    let start_process = ResidencyOperation::StartProcess {
        fence: ResidencyFence {
            holder: sample_holder(),
            incarnation_id: "incarnation".into(),
            cell_epoch: 3,
        },
        process_key: "dev".into(),
        kind,
        process: Box::new(process),
        reservation: None,
    };
    WireVocabularyFrames {
        hello,
        heartbeat,
        cell_request: sample_request(),
        queued_cell_request,
        start_process,
        executor_bound_lines: vec![
            describe_executor_bound("linux", Some(&bounds)),
            describe_executor_bound("linux", None),
            describe_executor_bound("macos", None),
            describe_executor_bound("windows", Some(&ServiceBounds::default())),
        ],
        env_names: [
            EXECUTOR_RUNNER_URL_ENV,
            EXECUTOR_AUTH_TOKEN_ENV,
            EXECUTOR_CAIRN_HOME_ENV,
            EXECUTOR_ID_ENV,
            EXECUTOR_DEVICE_ID_ENV,
            EXECUTOR_DISPLAY_NAME_ENV,
            EXECUTOR_PROJECTS_ENV,
            EXECUTOR_ENROLLMENT_TOKEN_ENV,
            EXECUTOR_RUNNER_DEVICE_ID_ENV,
            EXECUTOR_SUPERVISION_NONCE_ENV,
        ]
        .map(String::from)
        .to_vec(),
        runtime_asset_limits: vec![
            MAX_RESIDENT_RUNTIME_ASSET_BYTES,
            MAX_RESIDENT_RUNTIME_ASSETS_BYTES,
            MAX_RESIDENT_RUNTIME_ASSETS,
        ],
    }
}

#[test]
fn class_prior_without_proof_keeps_its_wire_bytes() {
    let bytes = br#"{"kind":"classPrior"}"#;
    let basis = ProcessDemandBasis::ClassPrior {
        platform: None,
        compiles: None,
    };
    assert_eq!(serde_json::to_vec(&basis).unwrap(), bytes);
    assert_eq!(
        serde_json::from_slice::<ProcessDemandBasis>(bytes).unwrap(),
        basis
    );

    let proved = ProcessDemandBasis::ClassPrior {
        platform: Some("linux x86_64".into()),
        compiles: Some("cairn-core".into()),
    };
    let encoded = serde_json::to_vec(&proved).unwrap();
    assert_eq!(
        serde_json::from_slice::<ProcessDemandBasis>(&encoded).unwrap(),
        proved
    );
}

#[test]
fn moved_vocabulary_frames_are_byte_identical() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/executor-wire-vocabulary-frames.json");
    let rendered = format!(
        "{}\n",
        serde_json::to_string_pretty(&wire_vocabulary_frames()).unwrap()
    );
    if std::env::var_os("UPDATE_FIXTURES").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, &rendered).unwrap();
    }
    let checked_in = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        checked_in,
        rendered,
        "{} no longer matches what this serializer emits: a moved wire item \
         changed shape.",
        path.display()
    );
    let decoded: WireVocabularyFrames = serde_json::from_str(&checked_in).unwrap();
    assert_eq!(
        format!("{}\n", serde_json::to_string_pretty(&decoded).unwrap()),
        checked_in
    );
}
