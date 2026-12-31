use super::*;

#[test]
fn an_offer_names_its_execution_residency_and_an_older_offer_decodes_without_one() {
    let request = sample_request();
    let fresh = OfferSummary {
        shared_memory_grant_id: None,
        affinity_key: None,
        headroom: None,
        request_id: request.request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        project_id: request.project_id.clone(),
        repository: request.repository.clone(),
        base_commit: request.base_commit.clone(),
        reservation: request.resource_reservation.clone(),
        admission_kind: CellAdmissionKind::Command,
        interactive: true,
        priority: request.priority,
        waiting_since_unix_ms: request.waiting_since_unix_ms,
        wait_horizon_unix_ms: request.wait_horizon_unix_ms,
        predicted_cost_ms: None,
        execution_residency: None,
        command_class: CellCommandClass::Other,
    };
    let json = serde_json::to_value(&fresh).unwrap();
    assert!(json.get("headroom").is_none());
    let authorized = OfferSummary {
        headroom: Some(HeadroomAuthorization {
            reserve_from_unix_ms: 42,
            forecast_ms: Some(500),
        }),
        ..fresh.clone()
    };
    let mut with_headroom = serde_json::to_value(&authorized).unwrap();
    assert_eq!(with_headroom["headroom"]["reserveFromUnixMs"], 42);
    assert_eq!(
        serde_json::from_value::<OfferSummary>(with_headroom.clone()).unwrap(),
        authorized
    );
    with_headroom.as_object_mut().unwrap().remove("headroom");
    assert_eq!(
        serde_json::from_value::<OfferSummary>(with_headroom).unwrap(),
        fresh
    );
    let mut old_health = serde_json::to_value(AdmissionHealth::default()).unwrap();
    old_health
        .as_object_mut()
        .unwrap()
        .remove("headroomReservations");
    assert!(serde_json::from_value::<AdmissionHealth>(old_health)
        .unwrap()
        .headroom_reservations
        .is_empty());
    assert!(json.get("executionResidency").is_none());
    assert_eq!(serde_json::from_value::<OfferSummary>(json).unwrap(), fresh);

    let resident = OfferSummary {
        execution_residency: Some(ResidencyFence {
            holder: sample_holder(),
            incarnation_id: "incarnation".into(),
            cell_epoch: 9,
        }),
        ..fresh.clone()
    };
    let json = serde_json::to_value(&resident).unwrap();
    assert_eq!(json["executionResidency"]["cellEpoch"], 9);
    assert_eq!(
        serde_json::from_value::<OfferSummary>(json.clone()).unwrap(),
        resident
    );

    let mut previous = json;
    previous
        .as_object_mut()
        .unwrap()
        .remove("executionResidency");
    assert_eq!(
        serde_json::from_value::<OfferSummary>(previous).unwrap(),
        fresh
    );
}

#[test]
fn request_and_delta_round_trip_and_cancellation_is_separate() {
    let outcome = sample_outcome();
    let json = serde_json::to_value(&outcome).unwrap();
    assert_eq!(
        json.get("mutation_delta"),
        Some(&serde_json::json!({
            "baseCommit": "b",
            "deltaCommit": "d"
        }))
    );
}

#[test]
fn machine_role_round_trips_its_spellings_and_defaults_to_general() {
    for (role, spelling) in [
        (MachineRole::BuildsOnly, "buildsOnly"),
        (MachineRole::ExplicitOnly, "explicitOnly"),
        (MachineRole::General, "general"),
        (MachineRole::InferenceOnly, "inferenceOnly"),
        (MachineRole::PublishOnly, "publishOnly"),
        (MachineRole::ServicesOnly, "servicesOnly"),
    ] {
        assert_eq!(
            serde_json::to_value(role).unwrap(),
            serde_json::json!(spelling)
        );
        assert_eq!(
            serde_json::from_value::<MachineRole>(serde_json::json!(spelling)).unwrap(),
            role
        );
        assert_eq!(role.as_str(), spelling);
        assert_eq!(MachineRole::parse(spelling), Ok(role));
    }
    assert_eq!(MachineRole::default(), MachineRole::General);
    MachineRole::parse("inference-only").unwrap_err();
}

#[test]
fn publish_isolation_evidence_is_defaulted_and_its_shape_is_pinned() {
    let mut capabilities = serde_json::to_value(sample_advertisement().capabilities).unwrap();
    assert!(capabilities.get("publishIsolation").is_none());
    capabilities
        .as_object_mut()
        .unwrap()
        .remove("publishIsolation");
    let decoded: ExecutorCapabilities = serde_json::from_value(capabilities).unwrap();
    assert_eq!(decoded.publish_isolation, None);
    for (verdict, json) in [
        (
            PublishIsolationVerdict::Pass,
            serde_json::json!({"kind": "pass"}),
        ),
        (
            PublishIsolationVerdict::Fail {
                reason: "home open".into(),
            },
            serde_json::json!({"kind": "fail", "reason": "home open"}),
        ),
        (
            PublishIsolationVerdict::Unmeasured {
                reason: "probe pending".into(),
            },
            serde_json::json!({"kind": "unmeasured", "reason": "probe pending"}),
        ),
    ] {
        let evidence = PublishIsolationEvidence {
            verdict,
            measured_at_unix_ms: 7,
            windows_owner_gap: None,
            lines: vec!["verdict: fedora PASS: x".into()],
        };
        let golden = serde_json::json!({
            "verdict": json,
            "measuredAtUnixMs": 7,
            "lines": ["verdict: fedora PASS: x"],
        });
        assert_eq!(serde_json::to_value(&evidence).unwrap(), golden);
        assert_eq!(
            serde_json::from_value::<PublishIsolationEvidence>(golden).unwrap(),
            evidence
        );
    }
}

#[test]
fn a_request_without_a_stated_mobility_decodes_as_immobile() {
    let mut value = serde_json::to_value(sample_request()).unwrap();
    value
        .as_object_mut()
        .unwrap()
        .remove("placementMobility")
        .unwrap();
    let decoded: CellRequest = serde_json::from_value(value).unwrap();
    assert_eq!(
        decoded.placement_mobility,
        PlacementMobility::PinnedOrColocated
    );
    assert!(!decoded.placement_mobility.may_spill());
}

#[test]
fn placement_work_class_round_trips_and_defaults_conservatively() {
    let mut request = sample_request();
    request.placement_work_class = PlacementWorkClass::ReviewChecks;
    let mut value = serde_json::to_value(request).unwrap();
    value.as_object_mut().unwrap().remove("placementWorkClass");
    assert_eq!(
        serde_json::from_value::<CellRequest>(value)
            .unwrap()
            .placement_work_class,
        PlacementWorkClass::AgentSessions
    );
}

#[test]
fn a_placement_decision_round_trips_with_its_evidence() {
    let decision = PlacementDecision {
        request_id: "r".into(),
        attempt_id: "a".into(),
        decided_at_unix_ms: 1_700_000_000_000,
        mobility: PlacementMobility::SpillEligible,
        selector: None,
        pinned_executor_id: None,
        pin_warmth: false,
        unpinned_winner: None,
        binding: Vec::new(),
        binding_elided: 0,
        policy: None,
        outcome: PlacementOutcome::Selected(Box::new(PlacementSelection {
            cache_distance: None,
            prediction: None,
            memory_ceiling: None,
            process_fit_waived: None,
            nested_sandbox_waived: None,
            restart_exposure: None,
            process_demand: None,
            executor_name: "bglab-ub".into(),
            executor_id: "executor-7b21ce".into(),
            colocated: false,
            reason: PlacementReason::PredictedEarliestVerdict,
            tie_break: Some(PlacementTieBreak {
                candidates: vec!["bglab-ub".into(), "bbs".into()],
                deciding_reason:
                    "least recently selected among candidates equal on every earlier placement key"
                        .into(),
            }),
            readings: PlacementReadings {
                cpu: Measurement::measured(
                    10,
                    CpuPressure {
                        utilization: 0.03,
                        user: 0.02,
                        system: 0.01,
                        logical_cores: 16,
                        clusters: None,
                    },
                ),
                memory: Measurement::measured(
                    11,
                    MachineMemory {
                        total_bytes: 64,
                        available_bytes: 48,
                    },
                ),
                volume: Measurement::unavailable(12, MeasurementGap::SamplingFailed),
            },
            reservation: ResourceReservation {
                stated: None,
                memory_bytes: 2_048,
                disk_growth_bytes: 4_096,
                concurrency_units: 1,
                source: ResourceReservationSource::Learned,
                measured_peak_bytes: None,
                cargo_worker_demand_bytes: None,
                test_phase: None,
                admission: Default::default(),
            },
            reservation_rationale: ReservationRationale {
                stated_admission: None,
                declared_concurrency_units: Some(1),
                profile_key: Some("check:rust".into()),
                profile_context: "device:executor on linux/x86_64".into(),
                sample_count: 7,
                upper_peak_rss_bytes: Some(1_600),
                upper_disk_growth_bytes: Some(3_200),
                upper_duration_ms: Some(90_000),
                prior: ResourceReservation::default(),
                headroom_percent: 25,
                fallback: None,
                memory_kill: None,
                slot_price: None,
                class_prior: None,
                unreadable_memory: Vec::new(),
            },
            sync_cost: PlacementSyncCost::Known { bytes: 12_345 },
            object_transfer: None,
            observation_reuse: ObservationReuse::UntrustedRemoteEnvironment,
        })),
        rejected: vec![PlacementRejection {
            unreadable_memory: Vec::new(),
            drain_blockers: Vec::new(),
            prediction: None,
            executor_name: "local".into(),
            executor_id: "colocated".into(),
            reason: PlacementRejectionReason::TelemetryStale {
                measurement: MachineMeasurement::Cpu,
                age_ms: 120_000,
                stale_after_ms: 90_000,
            },
        }],
    };
    let encoded = serde_json::to_string(&decision).unwrap();
    let wire: serde_json::Value = serde_json::from_str(&encoded).unwrap();
    assert_eq!(
        wire.pointer("/outcome/tieBreak"),
        Some(&serde_json::json!({
            "candidates": ["bglab-ub", "bbs"],
            "decidingReason":
                "least recently selected among candidates equal on every earlier placement key"
        }))
    );
    assert_eq!(
        wire.pointer("/unpinnedWinner"),
        None,
        "older runner records omit additive shadow evidence"
    );
    let decoded: PlacementDecision = serde_json::from_str(&encoded).unwrap();
    assert_eq!(decoded, decision);
    assert!(decoded.mentions_executor("executor-7b21ce"));
    assert!(
        decoded.mentions_executor("colocated"),
        "a machine that was passed over still reads its own reason off this record"
    );
    assert!(!decoded.mentions_executor("bglab-win"));
    assert!(!ObservationReuse::UntrustedRemoteEnvironment.is_reusable());
}

#[test]
fn cross_verdict_wire_fields_are_additive() {
    let mut batch: ProcessBatch = serde_json::from_value(serde_json::json!({
        "sequential": true,
        "stopOnError": true,
        "sandboxMode": "confined",
        "items": [{"header":"lint","streamId":"lint","program":"bun","timeoutMs":1000}]
    }))
    .unwrap();
    assert!(batch.items[0].verdict_target.is_none());
    assert!(serde_json::to_value(&batch).unwrap()["items"][0]
        .get("verdictTarget")
        .is_none());

    let target = VerdictTarget {
        triple: "aarch64-unknown-linux-gnu".into(),
        sysroot_digest: "sha256-fixture".into(),
    };
    let mut request = sample_request();
    let native = serde_json::to_value(&request).unwrap();
    assert!(native.get("crossVerdictTargets").is_none());
    assert!(serde_json::from_value::<CellRequest>(native)
        .unwrap()
        .cross_verdict_targets
        .is_empty());
    request.cross_verdict_targets.push(CrossVerdictTarget {
        host_os: "macos".into(),
        triple: target.triple.clone(),
        sysroot_digest: target.sysroot_digest.clone(),
    });
    let decoded: CellRequest =
        serde_json::from_value(serde_json::to_value(&request).unwrap()).unwrap();
    assert_eq!(decoded.cross_verdict_targets, request.cross_verdict_targets);
    let mut caps = sample_advertisement().capabilities;
    let native = serde_json::to_value(&caps).unwrap();
    assert!(native.get("crossLinuxTargets").is_none());
    assert!(serde_json::from_value::<ExecutorCapabilities>(native)
        .unwrap()
        .cross_linux_targets
        .is_empty());
    caps.cross_linux_targets.push(target.clone());
    let decoded: ExecutorCapabilities =
        serde_json::from_value(serde_json::to_value(&caps).unwrap()).unwrap();
    assert_eq!(decoded.cross_linux_targets, caps.cross_linux_targets);

    batch.items[0].verdict_target = Some(target.clone());
    let decoded: ProcessBatch =
        serde_json::from_value(serde_json::to_value(&batch).unwrap()).unwrap();
    assert_eq!(decoded.items[0].verdict_target, Some(target));
}

#[test]
fn an_advertisement_carries_no_warm_roots() {
    let change = serde_json::to_value(WarmRootChange::Delta {
        base_revision: 1,
        added: vec![sample_warm_roots(&["c"])],
        removed: Vec::new(),
    })
    .unwrap();
    assert_eq!(change["kind"], "delta");
    assert_eq!(change["baseRevision"], 1);
}

#[test]
fn transfer_coordinate_is_bound_to_the_exact_execution_and_generation() {
    let request = sample_request();
    let coordinate = ObjectTransferCoordinate {
        repository: request.repository.identity(),
        request_id: request.request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        executor_id: "executor".into(),
        connection_generation: 7,
    };
    assert!(coordinate.matches_execution(&request, "executor", 7));

    let mut another_attempt = request.clone();
    another_attempt.attempt_id = "another-attempt".into();
    assert!(!coordinate.matches_execution(&another_attempt, "executor", 7));
    assert!(!coordinate.matches_execution(&request, "another-executor", 7));
    assert!(!coordinate.matches_execution(&request, "executor", 8));

    let mut another_repository = request;
    another_repository.repository = RepositoryLocator::ManagedObjects {
        project_id: "p".into(),
        repository_id: "another-repository".into(),
        object_format: GitObjectFormat::Sha1,
    };
    assert!(!coordinate.matches_execution(&another_repository, "executor", 7));
}

#[test]
fn omitted_subscriber_counts_default_to_one() {
    let active: ActiveCellRequest = serde_json::from_value(serde_json::json!({
        "requestId": "r",
        "attemptId": "a",
        "command": "true",
        "priority": "reviewCheck",
        "requestingJobId": null,
        "queuedAtUnixMs": 1,
        "startedAtUnixMs": null
    }))
    .unwrap();
    assert_eq!(active.subscriber_count, 1);

    let queued: QueuedCellRequest = serde_json::from_value(serde_json::json!({
        "requestId": "r",
        "attemptId": "a",
        "projectId": "p",
        "command": "true",
        "priority": "reviewCheck",
        "requestingJobId": null,
        "queuedAtUnixMs": 1
    }))
    .unwrap();
    assert_eq!(queued.subscriber_count, 1);
}

#[test]
fn a_label_normalizes_to_one_canonical_public_name() {
    for (label, expected) in [
        ("BGLab UB", Some("bglab-ub")),
        ("  Dell & Workstation  ", Some("dell-workstation")),
        ("192.168.1.18", Some("192-168-1-18")),
        ("---", None),
    ] {
        assert_eq!(
            cairn_uri::normalize_executor_name(label).as_deref(),
            expected,
            "label {label:?}"
        );
    }
    for label in ["BGLab UB", "192.168.1.18"] {
        let once = cairn_uri::normalize_executor_name(label).unwrap();
        assert_eq!(
            cairn_uri::normalize_executor_name(&once),
            Some(once.clone())
        );
    }
    assert!(executor_names_match("BGLab UB", "bglab-ub"));
    assert!(!executor_names_match("bglab-ub", "bglab-mac"));
    assert!(!executor_names_match("---", "***"));
}

#[test]
fn a_selector_states_one_machine_or_one_platform_and_never_nothing() {
    assert!(ExecutorSelector::default().validate().is_err());
    assert!(ExecutorSelector {
        name: Some("bglab-ub".into()),
        os: Some("linux".into()),
        ..ExecutorSelector::default()
    }
    .validate()
    .unwrap_err()
    .contains("never both"));
    assert!(ExecutorSelector {
        name: Some("---".into()),
        ..ExecutorSelector::default()
    }
    .validate()
    .is_err());
    for valid in [
        ExecutorSelector {
            name: Some("bglab-ub".into()),
            ..ExecutorSelector::default()
        },
        ExecutorSelector {
            os: Some("linux".into()),
            ..ExecutorSelector::default()
        },
        ExecutorSelector {
            required_toolchains: vec!["rust".into()],
            ..ExecutorSelector::default()
        },
    ] {
        assert!(valid.validate().is_ok(), "{valid:?}");
    }
}

#[test]
fn a_placement_pin_keeps_only_where_and_never_swaps_it() {
    let capabilities = ExecutorSelector {
        required_toolchains: vec!["rust".into()],
        requires_macos_nested_sandbox_write: true,
        containment: Some(WorkloadEnvelope::page_call()),
        page_call_programs: vec!["bun".into()],
        ..ExecutorSelector::default()
    };
    assert_eq!(
        ExecutorSelector {
            os: Some("linux".into()),
            ..capabilities.clone()
        }
        .placement_pin(),
        Some(ExecutorSelector {
            os: Some("linux".into()),
            ..ExecutorSelector::default()
        })
    );
    assert_eq!(
        ExecutorSelector {
            name: Some("fedora".into()),
            ..capabilities.clone()
        }
        .placement_pin(),
        Some(ExecutorSelector {
            name: Some("fedora".into()),
            ..ExecutorSelector::default()
        })
    );
    assert_eq!(capabilities.placement_pin(), None);
}

#[test]
fn a_placement_pin_refuses_each_capability_on_its_own() {
    let linux = || ExecutorSelector {
        os: Some("linux".into()),
        ..ExecutorSelector::default()
    };
    let mut valid: Vec<ExecutorSelector> = EXECUTOR_PLATFORMS
        .iter()
        .map(|os| ExecutorSelector {
            os: Some((*os).into()),
            ..ExecutorSelector::default()
        })
        .collect();
    valid.push(ExecutorSelector {
        name: Some("fedora".into()),
        ..ExecutorSelector::default()
    });
    for pin in valid {
        assert!(pin.validate_placement_pin().is_ok(), "{pin:?}");
    }
    for capability in [
        ExecutorSelector {
            required_toolchains: vec!["rust".into()],
            ..linux()
        },
        ExecutorSelector {
            requires_macos_nested_sandbox_write: true,
            ..linux()
        },
        ExecutorSelector {
            containment: Some(WorkloadEnvelope::page_call()),
            ..linux()
        },
        ExecutorSelector {
            page_call_programs: vec!["bun".into()],
            ..linux()
        },
    ] {
        capability.validate_placement_pin().unwrap_err();
    }
    let unknown = ExecutorSelector {
        os: Some("plan9".into()),
        ..ExecutorSelector::default()
    };
    unknown.validate_placement_pin().unwrap_err();
    let no_edge = ExecutorSelector {
        containment: Some(WorkloadEnvelope {
            process_class: ProcessClass::BatchSpawn,
            edges: Vec::new(),
        }),
        ..ExecutorSelector::default()
    };
    no_edge.validate().unwrap_err();
}

fn npm_probe(detected: bool, detail: &str, measured_at: Option<u64>) -> ToolchainProbe {
    ToolchainProbe {
        toolchain: "npm".into(),
        command: "npm --version".into(),
        detected,
        resolved_path: Some("/home/dev/.cairn-exec/bin/npm".into()),
        detail: detail.into(),
        measured_at_unix_ms: measured_at,
        ..ToolchainProbe::default()
    }
}

fn timed_out(at_unix_ms: u64) -> ToolchainProbe {
    let cause = "did not finish within 30s and was killed";
    ToolchainProbe {
        not_measured: Some(ToolchainProbeUnmeasured {
            at_unix_ms,
            cause: cause.into(),
        }),
        ..npm_probe(false, cause, None)
    }
}

#[test]
fn a_probe_that_measured_nothing_never_replaces_a_verdict() {
    let verified = npm_probe(true, "10.9.2 (manifest)", Some(1_000));
    let held = ToolchainProbe::supersede(Some(&verified), timed_out(2_000));
    assert_eq!(held.state(), ToolchainProbeState::Verified);
    assert_eq!(held.detail, "10.9.2 (manifest)");
    assert_eq!(held.measured_at_unix_ms, Some(1_000));
    assert_eq!(held.not_measured.as_ref().unwrap().at_unix_ms, 2_000);
    let detection = ToolchainDetection {
        account: "dev".into(),
        home: "/home/dev".into(),
        probes: vec![held.clone()],
    };
    assert_eq!(detection.advertised(), vec!["npm".to_string()]);

    let still = ToolchainProbe::supersede(Some(&held), timed_out(3_000));
    assert_eq!(still.state(), ToolchainProbeState::Verified);
    assert_eq!(still.not_measured.unwrap().at_unix_ms, 3_000);

    let absent = npm_probe(
        false,
        "could not run: No such file or directory",
        Some(4_000),
    );
    let replaced = ToolchainProbe::supersede(Some(&held), absent.clone());
    assert_eq!(replaced, absent);
    assert_eq!(replaced.state(), ToolchainProbeState::Absent);

    let never = ToolchainProbe::supersede(None, timed_out(5_000));
    assert_eq!(never.state(), ToolchainProbeState::NotMeasured);
    assert_eq!(
        ToolchainProbe::supersede(Some(&never), timed_out(6_000))
            .not_measured
            .unwrap()
            .at_unix_ms,
        6_000
    );
    let recovered = npm_probe(true, "10.9.2 (manifest)", Some(7_000));
    assert_eq!(
        ToolchainProbe::supersede(Some(&never), recovered.clone()),
        recovered
    );
}

#[test]
fn the_third_state_is_additive_on_the_wire() {
    let legacy: ToolchainProbe = serde_json::from_value(serde_json::json!({
        "toolchain": "npm",
        "command": "npm --version",
        "detected": false,
        "detail": "did not finish within 30s and was killed"
    }))
    .unwrap();
    assert_eq!(legacy.state(), ToolchainProbeState::Absent);
    let encoded = serde_json::to_value(npm_probe(true, "10.9.2", None)).unwrap();
    assert!(encoded.get("notMeasured").is_none(), "{encoded}");
    assert!(encoded.get("measuredAtUnixMs").is_none(), "{encoded}");
    let held = ToolchainProbe::supersede(Some(&npm_probe(true, "10.9.2", Some(1))), timed_out(2));
    let round_tripped: ToolchainProbe =
        serde_json::from_value(serde_json::to_value(&held).unwrap()).unwrap();
    assert_eq!(round_tripped, held);
}

#[test]
fn an_unadvertised_toolchain_is_described_in_its_probe_state() {
    let mut capabilities: ExecutorCapabilities = serde_json::from_value(serde_json::json!({
        "os": "linux",
        "arch": "x86_64",
        "logicalCores": 1,
        "toolchains": ["bun"]
    }))
    .unwrap();
    assert_eq!(capabilities.unadvertised_toolchain("bun"), None);
    assert_eq!(
        capabilities.unadvertised_toolchain("npm"),
        Some(UnadvertisedToolchain::Unreported)
    );
    assert_eq!(UnadvertisedToolchain::Unreported.describe("npm"), None);
    capabilities.toolchain_detection = Some(ToolchainDetection {
        account: "dev".into(),
        home: "/home/dev".into(),
        probes: vec![timed_out(0)],
    });
    let gap = capabilities.unadvertised_toolchain("npm").unwrap();
    assert!(matches!(gap, UnadvertisedToolchain::NotMeasured(_)));
    gap.describe("npm").unwrap();
}

#[test]
fn capabilities_without_probe_evidence_still_decode() {
    let older = serde_json::json!({
        "os": "windows",
        "arch": "x86_64",
        "logicalCores": 4,
        "toolchains": [],
        "projectsServed": [],
    });
    let decoded: ExecutorCapabilities = serde_json::from_value(older).unwrap();
    assert_eq!(decoded.toolchain_detection, None);
    assert_eq!(decoded.sandbox, None);

    let probed = ExecutorCapabilities {
        sandbox: None,
        toolchain_detection: Some(ToolchainDetection {
            account: "mitch".into(),
            home: "C:\\Users\\mitch".into(),
            probes: Vec::new(),
        }),
        ..decoded
    };
    let round_tripped: ExecutorCapabilities =
        serde_json::from_str(&serde_json::to_string(&probed).unwrap()).unwrap();
    assert_eq!(round_tripped, probed);
}

#[test]
fn capabilities_without_a_prerequisite_verdict_still_decode() {
    let older = serde_json::json!({
        "os": "linux",
        "arch": "aarch64",
        "logicalCores": 20,
        "toolchains": ["rust", "bun"],
        "projectsServed": [],
    });
    let decoded: ExecutorCapabilities = serde_json::from_value(older).unwrap();
    assert_eq!(decoded.build_prerequisites, None);

    let refused = ExecutorCapabilities {
        build_prerequisites: Some(BuildPrerequisiteCheck {
            script: "scripts/setup-self-hosted-runner-linux.sh --check".into(),
            status: BuildPrerequisiteStatus::Missing,
            detail:
                "Missing Linux self-hosted runner prerequisites on bglab-sp1: libwebkit2gtk-4.1-dev"
                    .into(),
        }),
        ..decoded
    };
    let encoded = serde_json::to_string(&refused).unwrap();
    assert!(encoded.contains("\"buildPrerequisites\""), "{encoded}");
    assert!(encoded.contains("\"missing\""), "{encoded}");
    let round_tripped: ExecutorCapabilities = serde_json::from_str(&encoded).unwrap();
    assert_eq!(round_tripped, refused);
}

#[test]
fn the_selector_wire_shape_admits_only_the_public_vocabulary() {
    let selector = ExecutorSelector {
        name: Some("bglab-ub".into()),
        required_toolchains: vec!["rust".into()],
        requires_macos_nested_sandbox_write: true,
        ..ExecutorSelector::default()
    };
    assert_eq!(
        serde_json::to_value(&selector).unwrap(),
        serde_json::json!({
            "name": "bglab-ub",
            "requiredToolchains": ["rust"],
            "requiresMacosNestedSandboxWrite": true
        })
    );
}

#[test]
fn qualified_platforms_are_exactly_the_published_ones() {
    use crate::wire_vocabulary::{EXECUTOR_ARCHES, QUALIFIED_PLATFORMS};
    for os in EXECUTOR_PLATFORMS {
        for arch in EXECUTOR_ARCHES {
            assert_eq!(
                QUALIFIED_PLATFORMS.contains(&format!("{os}/{arch}").as_str()),
                RemotePlatform::from_os_arch(os, arch).is_some(),
                "{os}/{arch}"
            );
        }
    }
}

#[test]
fn a_selector_architecture_is_validated_and_canonical() {
    let read = |value: serde_json::Value| {
        let selector: ExecutorSelector = serde_json::from_value(value).unwrap();
        selector.validate().map(|()| selector)
    };
    let both = read(serde_json::json!({"os": "linux", "arch": "amd64"})).unwrap();
    assert_eq!(both.arch.as_deref(), Some("x86_64"));
    assert_eq!(both.describe(), "os linux/x86_64");
    assert!(both.admits_platform("linux", "x86_64"));
    assert!(!both.admits_platform("linux", "aarch64"));
    assert_eq!(both.placement_pin().as_ref(), Some(&both));
    both.validate_placement_pin().unwrap();
    let alone = read(serde_json::json!({"arch": "arm64"})).unwrap();
    assert!(!alone.is_empty());
    assert_eq!(alone.describe(), "arch aarch64");
    assert!(alone.admits_platform("macos", "aarch64"));
    assert!(!alone.admits_platform("linux", "x86_64"));
    for (refused, said) in [
        (
            serde_json::json!({"name": "fedora", "arch": "x86_64"}),
            "name or arch",
        ),
        (serde_json::json!({"arch": ""}), "x86_64, aarch64"),
        (serde_json::json!({"arch": "riscv64"}), "x86_64, aarch64"),
        (
            serde_json::json!({"os": "macos", "arch": "x86_64"}),
            "macos/aarch64",
        ),
        (serde_json::json!({"os": "linux/x86_64"}), "arch:\"x86_64\""),
    ] {
        let error = read(refused.clone()).unwrap_err();
        assert!(error.contains(said), "{refused}: {error}");
    }
}

#[test]
fn no_request_carries_a_selector_architecture_to_an_executor() {
    let bare = ExecutorSelector {
        os: Some("linux".into()),
        required_toolchains: vec!["rust".into()],
        ..ExecutorSelector::default()
    };
    let qualified = ExecutorSelector {
        arch: Some("x86_64".into()),
        ..bare.clone()
    };
    let cell = |selector: &ExecutorSelector| {
        serde_json::to_string(&CellRequest {
            executor: Some(selector.clone()),
            ..sample_request()
        })
        .unwrap()
    };
    let acquisition = |selector: &ExecutorSelector| {
        serde_json::to_string(&ResidencyOperation::Acquire {
            request: Box::new(ResidencyAcquireRequest {
                executor: Some(selector.clone()),
                ..sample_acquire_request()
            }),
        })
        .unwrap()
    };
    assert!(cell(&bare).contains(r#""executor":{"os":"linux","requiredToolchains":["rust"]}"#));
    assert_eq!(cell(&qualified), cell(&bare));
    assert_eq!(acquisition(&qualified), acquisition(&bare));
    assert_eq!(
        serde_json::to_value(&qualified).unwrap()["arch"],
        "x86_64",
        "the runner's own record keeps it"
    );
}

// WHY: constraints must not become an alias for the placement selector. Unknown keys are
// ignored, so a peer still sending it silently loses its placement; the protocol version, not
// decoding, keeps such a peer out.
#[test]
fn the_retired_placement_key_is_not_decoded_as_a_selector() {
    let mut value = serde_json::to_value(sample_request()).unwrap();
    let object = value.as_object_mut().unwrap();
    let selector = object.remove("executor").unwrap();
    object.insert("constraints".into(), selector);
    assert_eq!(
        serde_json::from_value::<CellRequest>(value)
            .unwrap()
            .executor,
        None
    );
}
