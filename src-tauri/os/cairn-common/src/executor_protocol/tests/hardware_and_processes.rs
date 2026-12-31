use super::*;

#[test]
fn engine_memory_round_trips_and_is_not_sampled_from_an_older_executor() {
    let engines = Measurement::measured(
        7,
        vec![
            EngineMemoryReading {
                name: "cairn-verify-inkling-r0".into(),
                root_pid: Some(28993),
                root_start: Some("Tue Dec 1 10:44:27 2026".into()),
                members: 1,
                bytes: Some(17_003_132_344),
                peak_bytes: Some(25_555_000_000),
                source: EngineMemorySource::DarwinPhysFootprintTree,
                state: EngineMemoryState::Complete,
                live_usage: None,
            },
            EngineMemoryReading {
                name: "cairn-other-r0".into(),
                root_pid: Some(5),
                root_start: None,
                members: 2,
                bytes: None,
                peak_bytes: None,
                source: EngineMemorySource::DarwinPhysFootprintTree,
                state: EngineMemoryState::Partial {
                    unreadable: 1,
                    lower_bound_bytes: 9,
                },
                live_usage: None,
            },
        ],
    );
    let host = HostHealth {
        inference_engines: engines.clone(),
        ..HostHealth::default()
    };
    let value = serde_json::to_value(&host).unwrap();
    let first = &value["inferenceEngines"]["reading"]["value"][0];
    assert_eq!(first["state"]["kind"], "complete");
    assert_eq!(first["source"], "darwinPhysFootprintTree");
    assert_eq!(
        value["inferenceEngines"]["reading"]["value"][1]["state"]["lowerBoundBytes"],
        9
    );
    let decoded: HostHealth = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(decoded.inference_engines, engines);
    assert_eq!(
        decoded.inference_engines.value().unwrap()[0].complete_bytes(),
        Some(17_003_132_344)
    );
    assert_eq!(
        decoded.inference_engines.value().unwrap()[1].complete_bytes(),
        None
    );

    let mut older = value;
    assert!(older
        .as_object_mut()
        .unwrap()
        .remove("inferenceEngines")
        .is_some());
    let host: HostHealth = serde_json::from_value(older).unwrap();
    assert_eq!(
        host.inference_engines.gap(),
        Some(MeasurementGap::NotSampled)
    );
    let mut sample = serde_json::to_value(MachineSample::default()).unwrap();
    assert!(sample
        .as_object_mut()
        .unwrap()
        .remove("inferenceEngines")
        .is_some());
    let sample: MachineSample = serde_json::from_value(sample).unwrap();
    assert_eq!(
        sample.inference_engines.gap(),
        Some(MeasurementGap::NotSampled)
    );
}

fn linux_rank_usage() -> EngineRankUsage {
    EngineRankUsage {
        name: "cairn-papr-embed-r0".into(),
        root_pid: Some(1_628_779),
        root_start: Some("88123".into()),
        container_id: Some("91debc861b2a".into()),
        members: 3,
        membership_complete: true,
        inside_executor_unit: None,
        usage: EngineLiveUsage {
            measured_at_unix_ms: 9,
            quality: EngineUsageQuality::Sampled,
            cpu: None,
            resident_bytes: Some(2_811_834_368),
            unified_footprint_bytes: None,
            gpu_memory_bytes: Some(30_715 << 20),
            gpu_utilization_millis: None,
            gpu_processes: Some(vec![EngineGpuProcess {
                device_uuid: "GPU-gb10".into(),
                pid: 1_630_291,
                start: Some("88200".into()),
                memory_bytes: Some(30_715 << 20),
                utilization: None,
            }]),
            gaps: vec![
                EngineUsageGap {
                    metric: EngineUsageMetric::Cpu,
                    reason: MeasurementGap::NotSampled,
                    detail: Some("first sample: a baseline".into()),
                },
                EngineUsageGap {
                    metric: EngineUsageMetric::GpuUtilization,
                    reason: MeasurementGap::UnsupportedPlatform,
                    detail: None,
                },
            ],
        },
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PriorEngineMemoryReading {
    name: String,
    bytes: Option<u64>,
    #[allow(dead_code)]
    source: EngineMemorySource,
    state: EngineMemoryState,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PriorHostHealth {
    #[serde(default)]
    inference_engines: Measurement<Vec<PriorEngineMemoryReading>>,
}

#[test]
fn engine_live_usage_is_additive_for_prior_readers_and_absent_from_prior_writers() {
    let mut darwin = linux_rank_usage().usage;
    darwin.gpu_memory_bytes = None;
    darwin.gpu_processes = None;
    darwin.resident_bytes = Some(1 << 30);
    darwin.unified_footprint_bytes = Some(17_003_132_344);
    let host = HostHealth {
        inference_engines: Measurement::measured(
            9,
            vec![EngineMemoryReading {
                name: "cairn-inkling-r0".into(),
                root_pid: Some(28_993),
                root_start: Some("Tue Dec 1 10:44:27 2026".into()),
                members: 1,
                bytes: Some(17_003_132_344),
                peak_bytes: None,
                source: EngineMemorySource::DarwinPhysFootprintTree,
                state: EngineMemoryState::Complete,
                live_usage: Some(darwin),
            }],
        ),
        engine_live_usage: Some(Measurement::measured(9, vec![linux_rank_usage()])),
        ..HostHealth::default()
    };
    let value = serde_json::to_value(&host).unwrap();
    assert_eq!(
        value["engineLiveUsage"]["reading"]["value"][0]["usage"]["gpuMemoryBytes"],
        30_715_u64 << 20
    );

    let prior: PriorHostHealth = serde_json::from_value(value.clone()).unwrap();
    let engines = prior.inference_engines.value().unwrap();
    assert_eq!(engines[0].name, "cairn-inkling-r0");
    assert_eq!(engines[0].bytes, Some(17_003_132_344));
    assert_eq!(engines[0].state, EngineMemoryState::Complete);
    let prior_sample: MachineSample = serde_json::from_value(
        serde_json::to_value(MachineSample {
            engine_live_usage: host.engine_live_usage.clone(),
            ..MachineSample::default()
        })
        .unwrap(),
    )
    .unwrap();
    assert_eq!(prior_sample.engine_live_usage, host.engine_live_usage);

    let decoded: HostHealth = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(decoded.engine_live_usage, host.engine_live_usage);
    assert_eq!(decoded.inference_engines, host.inference_engines);

    let mut older = value;
    older.as_object_mut().unwrap().remove("engineLiveUsage");
    older["inferenceEngines"]["reading"]["value"][0]
        .as_object_mut()
        .unwrap()
        .remove("liveUsage");
    let decoded: HostHealth = serde_json::from_value(older).unwrap();
    assert_eq!(decoded.engine_live_usage, None);
    assert_eq!(
        decoded.inference_engines.value().unwrap()[0].live_usage,
        None
    );
    assert_eq!(
        decoded.inference_engines.value().unwrap()[0].complete_bytes(),
        Some(17_003_132_344)
    );
}

#[test]
fn a_newer_sample_replaces_engine_live_usage_and_an_absent_one_keeps_it() {
    let mut report = ExecutorSubstrateReport::default();
    let first = Measurement::measured(9, vec![linux_rank_usage()]);
    assert!(report.adopt_newer_readings(&MachineSample {
        engine_live_usage: Some(first.clone()),
        ..MachineSample::default()
    }));
    assert_eq!(report.host.engine_live_usage, Some(first.clone()));
    report.adopt_newer_readings(&MachineSample::default());
    assert_eq!(report.host.engine_live_usage, Some(first.clone()));
    let mut stale = first.clone();
    stale.measured_at_unix_ms = 3;
    report.adopt_newer_readings(&MachineSample {
        engine_live_usage: Some(stale),
        ..MachineSample::default()
    });
    assert_eq!(report.host.engine_live_usage, Some(first));
}

#[test]
fn an_unknown_usage_metric_or_quality_decodes_rather_than_failing() {
    let gap: EngineUsageGap = serde_json::from_value(serde_json::json!({
        "metric": "powerDraw",
        "reason": "samplingFailed"
    }))
    .unwrap();
    assert_eq!(gap.metric, EngineUsageMetric::Unknown);
    let usage: EngineLiveUsage =
        serde_json::from_value(serde_json::json!({"measuredAtUnixMs": 1, "quality": "exact"}))
            .unwrap();
    assert_eq!(usage.quality, EngineUsageQuality::Unknown);
    let window = EngineCpuWindow {
        window_cpu_ms: 9_000,
        window_ms: 5_000,
        window_start_unix_ms: 0,
        window_end_unix_ms: 5_000,
    };
    assert_eq!(window.core_millis(), Some(1_800));
    assert_eq!(
        EngineCpuWindow {
            window_ms: 0,
            ..window
        }
        .core_millis(),
        None
    );
}

#[test]
fn host_health_without_gpus_decodes_as_not_sampled_rather_than_no_gpus() {
    let mut host_value = serde_json::to_value(HostHealth::default()).unwrap();
    assert!(host_value.as_object_mut().unwrap().remove("gpus").is_some());
    let host: HostHealth = serde_json::from_value(host_value).unwrap();
    assert_eq!(host.gpus.gap(), Some(MeasurementGap::NotSampled));
    assert_eq!(host.gpus.measured_at_unix_ms, 0);
}

#[test]
fn gpu_devices_round_trip_discrete_and_unified_with_per_field_gaps() {
    let gpus = Measurement::measured(
        1_791_000_000_000,
        vec![
            GpuDevice {
                index: 0,
                vendor: GpuVendor::Nvidia,
                model: "NVIDIA GeForce RTX 4090".into(),
                uuid: Some("GPU-ab12".into()),
                cores: None,
                memory: MeasurementReading::Measured {
                    value: GpuMemory::Discrete {
                        used_bytes: 19_541_000_000,
                        total_bytes: 25_757_220_864,
                    },
                },
                utilization_millis: MeasurementReading::Measured { value: 870 },
            },
            GpuDevice {
                index: 0,
                vendor: GpuVendor::Nvidia,
                model: "NVIDIA GB10".into(),
                uuid: Some("GPU-cd34".into()),
                cores: None,
                memory: MeasurementReading::Measured {
                    value: GpuMemory::Unified {
                        gpu_allocated_bytes: MeasurementReading::Unavailable {
                            reason: MeasurementGap::SamplingFailed,
                            detail: Some("process 7 memory unavailable".into()),
                        },
                        source: UnifiedAllocationSource::NvmlComputeProcesses,
                        pool: MeasurementReading::Measured {
                            value: UnifiedPool::HostMemory,
                        },
                        apertures: None,
                        wired_limit_bytes: None,
                    },
                },
                utilization_millis: MeasurementReading::Measured { value: 350 },
            },
            GpuDevice {
                index: 0,
                vendor: GpuVendor::Amd,
                model: "AMD Radeon 8060S Graphics".into(),
                uuid: None,
                cores: None,
                memory: MeasurementReading::Measured {
                    value: GpuMemory::Unified {
                        gpu_allocated_bytes: MeasurementReading::Measured {
                            value: 11_485_171_712,
                        },
                        source: UnifiedAllocationSource::AmdgpuGtt,
                        pool: MeasurementReading::Measured {
                            value: UnifiedPool::HostMemory,
                        },
                        wired_limit_bytes: None,
                        apertures: Some(GpuApertures {
                            carve_out: MeasurementReading::Measured {
                                value: GpuCarveOut {
                                    used_bytes: 286_277_632,
                                    total_bytes: 536_870_912,
                                },
                            },
                            mappable_limit_bytes: MeasurementReading::Measured {
                                value: 137_438_953_472,
                            },
                        }),
                    },
                },
                utilization_millis: MeasurementReading::Measured { value: 0 },
            },
        ],
    );
    let host = HostHealth {
        gpus: gpus.clone(),
        ..HostHealth::default()
    };
    let value = serde_json::to_value(&host).unwrap();
    let unified = &value["gpus"]["reading"]["value"][1]["memory"]["value"];
    assert_eq!(unified["source"], "nvmlComputeProcesses");
    let decoded: HostHealth = serde_json::from_value(value).unwrap();
    assert_eq!(decoded.gpus, gpus);
}

#[test]
fn a_unified_device_from_an_older_executor_decodes_as_none() {
    let memory: GpuMemory = serde_json::from_value(serde_json::json!({
        "kind": "unified",
        "gpuAllocatedBytes": { "kind": "measured", "value": 3 },
        "source": "appleDriverInUse",
        "pool": { "kind": "measured", "value": { "kind": "hostMemory" } },
        "wiredLimit": { "kind": "measured", "value": { "kind": "osDefault" } },
    }))
    .unwrap();
    assert!(matches!(
        memory,
        GpuMemory::Unified {
            apertures: None,
            wired_limit_bytes: None,
            ..
        }
    ));
}

#[test]
fn model_gpus_are_the_discrete_devices_when_a_machine_has_any() {
    let device = |vendor, model: &str, memory| GpuDevice {
        index: 0,
        vendor,
        model: model.into(),
        uuid: None,
        cores: None,
        memory,
        utilization_millis: MeasurementReading::Measured { value: 0 },
    };
    let card = device(
        GpuVendor::Nvidia,
        "NVIDIA GeForce RTX 4090",
        MeasurementReading::Measured {
            value: GpuMemory::Discrete {
                used_bytes: 1,
                total_bytes: 2,
            },
        },
    );
    let integrated = device(
        GpuVendor::Amd,
        "AMD Radeon 610M",
        MeasurementReading::Measured {
            value: GpuMemory::Unified {
                gpu_allocated_bytes: MeasurementReading::Measured { value: 3 },
                source: UnifiedAllocationSource::AmdgpuGtt,
                pool: MeasurementReading::Measured {
                    value: UnifiedPool::HostMemory,
                },
                apertures: None,
                wired_limit_bytes: None,
            },
        },
    );
    let unread = device(
        GpuVendor::Amd,
        "AMD GPU 0x1234 rev 0x00",
        MeasurementReading::Unavailable {
            reason: MeasurementGap::UnsupportedPlatform,
            detail: None,
        },
    );
    let bbs = [integrated.clone(), card.clone(), unread.clone()];
    assert_eq!(model_gpus(&bbs), vec![&card]);
    let halo = [integrated.clone(), unread.clone()];
    assert_eq!(model_gpus(&halo), vec![&integrated, &unread]);
    assert!(model_gpus(&[]).is_empty());
}

#[test]
fn pipe_evidence_is_additive_and_adopted_by_its_latest_attempt() {
    use crate::pipe_health::{PipeCapacity, PipeHealth};
    let older: MachineSample = serde_json::from_value(serde_json::json!({
        "cpu": Measurement::<CpuPressure>::default(),
        "memory": Measurement::<MachineMemory>::default(),
        "volume": Measurement::<MachineVolume>::default(),
    }))
    .unwrap();
    assert_eq!(older.pipe_health, None);

    let evidence_at = |at: u64, bytes: u64| {
        let mut evidence = PipeHealth::new(true);
        evidence.observe(Measurement::measured(
            at,
            PipeCapacity {
                accepted_bytes: bytes,
                at_least: false,
            },
        ));
        evidence
    };
    let mut report = ExecutorSubstrateReport::default();
    let sample = MachineSample {
        pipe_health: Some(evidence_at(10, 512)),
        ..MachineSample::default()
    };
    let json = serde_json::to_value(&sample).unwrap();
    assert_eq!(
        serde_json::from_value::<MachineSample>(json).unwrap(),
        sample
    );
    assert!(report.adopt_newer_readings(&sample));
    assert_eq!(report.host.pipe_health, sample.pipe_health);
    let stale = MachineSample {
        pipe_health: Some(evidence_at(5, 65_536)),
        ..MachineSample::default()
    };
    report.adopt_newer_readings(&stale);
    assert_eq!(
        report.host.pipe_health, sample.pipe_health,
        "older evidence never displaces newer"
    );
    assert_eq!(
        MachineSample::of_report(&report).pipe_health,
        sample.pipe_health
    );
}

#[test]
fn lifetime_pipe_runtime_shape_round_trips_with_stream_tags() {
    let process = ResidentProcessSpec {
        secret_env: Default::default(),
        preview: None,
        stdout_framing: ResidentStreamFraming::Bytes,
        runtime_packages: Vec::new(),
        program: "bun".into(),
        args: vec!["main.ts".into()],
        launch_command: None,
        cwd: "package".into(),
        cwd_root: ResidentProcessCwdRoot::ResidencyScratch,
        env: Vec::new(),
        sandbox_mode: ProcessSandboxMode::Confined,
        sandbox_policy: None,
        runtime_assets: vec![ResidentRuntimeAsset {
            path: "package/main.ts".into(),
            data: b"console.log('ok')".to_vec(),
        }],
        io: ResidentProcessIoMode::Pipe,
        node_scratch: None,
        relay: None,
    };
    let value = serde_json::to_value(&process).unwrap();
    assert_eq!(value["io"]["mode"], "pipe");
    assert_eq!(
        serde_json::from_value::<ResidentProcessSpec>(value).unwrap(),
        process
    );
    assert_eq!(
        serde_json::to_value(ResidencyHolder::Workflow {
            run_id: "run".into()
        })
        .unwrap(),
        serde_json::json!({ "kind": "workflow", "runId": "run" })
    );
    let output = ResidentProcessEventKind::Output {
        sequence: 7,
        stream: ResidentProcessStream::Stderr,
        data: b"diagnostic".to_vec(),
    };
    let output_value = serde_json::to_value(output).unwrap();
    assert_eq!(output_value["event"], "output");
    assert_eq!(output_value["stream"], "stderr");
}

#[test]
fn legacy_cell_execution_meta_decodes_without_execution_facts() {
    let meta: CellExecutionMeta = serde_json::from_value(serde_json::json!({
        "slotId": "cell-1",
        "cellEpoch": 2,
        "startedAtUnixMs": 3,
        "finishedAtUnixMs": 4
    }))
    .unwrap();

    assert_eq!(meta.cell_id, "cell-1");
    assert_eq!(meta.verdict_platform, None);
    assert_eq!(meta.verdict_arch, None);
    assert_eq!(meta.toolchain_fingerprint, None);
    assert_eq!(meta.verdict_environment_hash, None);
}

#[test]
fn command_batch_ownership_round_trips_physical_and_parent_identity() {
    let ownership = CommandBatchOwnership {
        executor_id: "executor-1".into(),
        cell_id: "cell-1".into(),
        request_id: "request-1".into(),
        attempt_id: "lease-attempt-1".into(),
        batch_launch_nonce: "batch-nonce".into(),
        launched_at_unix_ms: 10,
        items: vec![CommandItemOwnership {
            item_index: 2,
            stream_id: "stderr".into(),
            attempts: vec![CommandAttemptOwnership {
                attempt_index: 1,
                state: CommandAttemptLaunchState::Running,
                launch_nonce: "attempt-nonce".into(),
                launched_at_unix_ms: 11,
                identity_error: None,
                processes: vec![CommandPhysicalProcessIdentity {
                    pid: 42,
                    process_group_id: Some(42),
                    session_id: Some(7),
                    start_token: "kernel-start".into(),
                    launch_nonce: "attempt-nonce".into(),
                    observed_at_unix_ms: 12,
                    parent: CommandProcessParentEvidence::Descendant {
                        parent_pid: 41,
                        parent_start_token: "parent-start".into(),
                    },
                }],
            }],
        }],
        per_call_owner: Some("page-calls-p".into()),
        first_spawned_at_unix_ms: Some(13),
    };
    let value = serde_json::to_value(&ownership).unwrap();
    assert_eq!(value["perCallOwner"], "page-calls-p");
    assert_eq!(value["items"][0]["attempts"][0]["state"], "running");
    assert_eq!(
        value["items"][0]["attempts"][0]["processes"][0]["parent"]["kind"],
        "descendant"
    );
    assert_eq!(
        serde_json::from_value::<CommandBatchOwnership>(value).unwrap(),
        ownership
    );
}

#[test]
fn legacy_command_occupancy_decodes_as_unverified_without_signal_authority() {
    let occupancy: CellOccupancy = serde_json::from_value(serde_json::json!({
        "command": {
            "requestId": "request-1",
            "attemptId": "attempt-1",
            "command": "cargo test",
            "commandClass": "cargoTest",
            "priority": "reviewCheck",
            "requestingJobId": null,
            "queuedAtUnixMs": 0,
            "startedAtUnixMs": 1
        }
    }))
    .unwrap();
    assert!(occupancy.command.is_some());
    assert_eq!(occupancy.command_ownership, None);
    assert!(!occupancy.is_empty());
}

#[test]
fn legacy_health_defaults_command_process_health_separately() {
    let mut value = serde_json::to_value(ExecutorSubstrateReport::default()).unwrap();
    value.as_object_mut().unwrap().remove("commandProcesses");
    let report: ExecutorSubstrateReport = serde_json::from_value(value).unwrap();
    assert_eq!(report.command_processes, CommandProcessHealth::default());
}

#[test]
fn orphan_census_defaults_roundtrips_and_bounds_diagnostics() {
    let health: CommandProcessHealth = serde_json::from_value(serde_json::json!({
        "trackedLiveCount": 1, "reapedStaleCount": 0, "unverifiedCount": 0
    }))
    .unwrap();
    assert_eq!(health.orphan_census, None);
    assert_eq!(health.decisions, None);
    assert!(serde_json::to_value(&health)
        .unwrap()
        .get("decisions")
        .is_none());
    assert!(serde_json::to_value(&health)
        .unwrap()
        .get("orphanCensus")
        .is_none());
    let entry = CellOrphanProcess {
        command: "é".repeat(CELL_ORPHAN_CENSUS_TEXT_LIMIT),
        reason: "x".repeat(CELL_ORPHAN_CENSUS_TEXT_LIMIT + 20),
        ..Default::default()
    };
    let report =
        CellOrphanCensusReport::bounded(1234, 3, vec![entry; CELL_ORPHAN_CENSUS_ENTRY_LIMIT + 1]);
    assert_eq!(report.unresolved_count, CELL_ORPHAN_CENSUS_ENTRY_LIMIT + 1);
    assert_eq!(report.unresolved.len(), CELL_ORPHAN_CENSUS_ENTRY_LIMIT);
    assert_eq!(
        report.unresolved[0].command.len(),
        CELL_ORPHAN_CENSUS_TEXT_LIMIT
    );
    assert_eq!(
        report.unresolved[0].reason.len(),
        CELL_ORPHAN_CENSUS_TEXT_LIMIT
    );
    let mut health = health;
    health.orphan_census = Some(report);
    health.decisions = Some(std::collections::BTreeMap::from([(
        ProcessDecisionRule::NoRecordedLaunch,
        ProcessDecisionCounts {
            certified: 0,
            unknown: 1,
            held: u64::MAX,
        },
    )]));
    let value = serde_json::to_value(&health).unwrap();
    assert_eq!(value["decisions"]["noRecordedLaunch"]["unknown"], 1);
    assert_eq!(value["decisions"]["noRecordedLaunch"]["held"], u64::MAX);
    assert_eq!(value["orphanCensus"]["observedAtUnixMs"], 1234);
    assert_eq!(
        serde_json::from_value::<CommandProcessHealth>(value).unwrap(),
        health
    );
    let empty = CellOrphanCensusReport::bounded(5678, 0, Vec::new());
    let decoded: CellOrphanCensusReport =
        serde_json::from_value(serde_json::to_value(empty).unwrap()).unwrap();
    assert!(decoded.error.is_none());
    assert_eq!(decoded.unresolved_count, 0);
}
