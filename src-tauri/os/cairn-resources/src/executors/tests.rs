use cairn_common::abnormal_exit::AbnormalExit;
use cairn_common::executor_protocol::{
    BuildPrerequisiteStatus, EnrolledRemote, ExecutorHealthStatus, ExecutorInspection, GpuDevice,
    GpuMemory, Interconnect, MachineRole, PlacementDecision, PlacementOutcome,
    PlacementRejectionReason, ReachCandidateOutcome, ReachCandidateReport, ReachHistory,
    ReachReportSource, RemoteArtifactFault, RemoteConnectionPhase, RemoteConnectionTransition,
    RemoteLinkState, StallInstrument, StallInstrumentHealth, StallInstrumentState, UnadoptedStage,
    UnifiedAllocationSource, UnifiedPool, UpdateReport, UpdateState, MACHINE_SAMPLE_BLIND_AFTER_MS,
};
use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};

use super::brakes::outside_cpu_text;
use super::cells::{render_cell_head, slot_project_name};
use super::drain::render_drain_initialization;
use super::fences::{linux_fence_summary, withheld_login_line};
use super::fleet::{
    render_executors, render_fleet, render_held_lanes, render_host_publisher, unknown_executor,
};
use super::kills::{recorded_suite_kills, render_oom_kills, OOM_KILLS_SHOWN_MS};
use super::machine::render_executor;
use super::placement::{render_placement, render_placement_detail, render_placements};
use super::placement_journal::read_placement;
use super::remote::{enrolled_link_summary, render_attach_log, render_enrolled_remote};
use super::runner::render_runner_events;
use super::supervision::link_summary;
use cairn_common::wire_vocabulary::MeasurementGap;

use cairn_common::executor_protocol::{
    BuildPrerequisiteCheck, CpuPressure, EvictedCellReport, MachineMemory, MachineVolume,
    RemoteAttachAttempt, ResidentOccupancyEvidence, ResourceReservation, ToolchainDetection,
    ToolchainProbe,
};

pub(crate) use cairn_fleet::testing::executors::inspection;
use cairn_fleet::testing::executors::CAPTURED_AT;

fn runner_event(
    id: &str,
    kind: &str,
    at: u64,
    executor_id: Option<&str>,
    generation: Option<u64>,
    cause: Option<&str>,
) -> cairn_fleet::runner_events::StoredRunnerEvent {
    cairn_fleet::runner_events::StoredRunnerEvent {
        id: id.into(),
        kind: kind.into(),
        occurred_at_ms: at,
        executor_id: executor_id.map(Into::into),
        generation,
        cause: cause.map(Into::into),
        detail: serde_json::json!({}),
    }
}

fn attached_journal() -> cairn_fleet::runner_events::JournalState {
    cairn_fleet::runner_events::JournalState {
        attached: true,
        ..Default::default()
    }
}

fn executor_name(id: &str) -> String {
    match id {
        "colocated" => "local".into(),
        "fedora-id" => "fedora".into(),
        other => other.into(),
    }
}

#[test]
fn runner_events_name_machines_generations_and_the_lanes_each_end_took() {
    let mut gap = runner_event("gap", "journal_gap", 400_000, None, None, None);
    gap.detail = serde_json::json!({"reason": "pruned_age", "count": 12});
    let window = cairn_fleet::runner_events::RunnerEventsWindow {
            since_ms: CAPTURED_AT.saturating_sub(3_600_000),
            recent: vec![
                runner_event(
                    "detach",
                    "executor_detached",
                    CAPTURED_AT - 1_000,
                    Some("fedora-id"),
                    Some(5),
                    Some("read executor message failed: Connection reset by peer"),
                ),
                runner_event(
                    "reset",
                    "executor_link_reset",
                    CAPTURED_AT - 2_000,
                    Some("colocated"),
                    Some(2),
                    Some(
                        "heartbeats kept arriving but the facts they carry were last measured 1009658ms ago",
                    ),
                ),
                runner_event(
                    "stall",
                    "runtime_stall",
                    CAPTURED_AT - 3_000,
                    None,
                    None,
                    Some("Runner Tokio runtime stall detected"),
                ),
            ],
            counts: vec![
                ("executor_detached".into(), 1),
                ("executor_link_reset".into(), 1),
                ("executor_protocol_incompatible".into(), 9),
                ("runtime_stall".into(), 1),
            ],
            protocol_refusals: vec![cairn_fleet::runner_events::ProtocolRefusals {
                expected: 151,
                received: 150,
                machines: 4,
            }],
            lanes_lost: [("detach".to_string(), 3), ("reset".to_string(), 1)].into(),
            oldest_retained_ms: Some(300_000),
            last_gap: Some(gap),
        };
    let rendered = render_runner_events(
        &Ok(window),
        &attached_journal(),
        executor_name,
        CAPTURED_AT,
        None,
    );
    assert!(rendered.contains("executor_detached fedora gen 5: read executor message failed: Connection reset by peer; 3 check lanes ended on this generation"), "{rendered}");
    assert!(
        rendered.contains("last gap pruned_age, 12 rows, "),
        "{rendered}"
    );
}

#[test]
fn a_quiet_hour_still_says_what_clears_the_table() {
    let window = cairn_fleet::runner_events::RunnerEventsWindow {
        since_ms: CAPTURED_AT.saturating_sub(3_600_000),
        ..Default::default()
    };
    let journal = cairn_fleet::runner_events::JournalState {
        attached: true,
        dropped: 7,
        last_error: Some("runner event journal write failed: disk full".into()),
    };
    let rendered = render_runner_events(&Ok(window), &journal, executor_name, CAPTURED_AT, None);
    assert!(
        rendered.contains("Journal writer: runner event journal write failed: disk full."),
        "{rendered}"
    );
}

#[test]
fn an_unreadable_journal_renders_as_unavailable() {
    let rendered = render_runner_events(
        &Err("no such table: runner_events".into()),
        &attached_journal(),
        executor_name,
        CAPTURED_AT,
        Some("database writes stuck: pooled write held 61 s"),
    );
    assert!(rendered
        .starts_with("\n## Runner events (last hour)\n\nRunner degraded: database writes stuck:"));
    assert!(rendered.contains(
        "Unavailable: could not read the runner event journal (no such table: runner_events)."
    ));
}

pub(super) fn cached_slot() -> cairn_common::executor_protocol::PersistentCellState {
    serde_json::from_value(serde_json::json!({
        "executorId": "executor-private-uuid", "projectId": "project-private-uuid",
        "slotId": "slot-1", "path": "/private/machine/build-slots/CAIRN/slot-1",
        "repository": "/private/repository", "authorityPath": "/private/authority",
        "lifecycle": "idle", "cellEpoch": 2, "lastSealedCommit": "abcdef1234567890",
        "lastUsedUnixMs": CAPTURED_AT - 120_000, "sizeBytes": 2048,
        "occupancy": {}
    }))
    .unwrap()
}

#[test]
fn a_fenced_per_call_cell_is_named_by_its_owner() {
    use cairn_common::executor_protocol::{
        CommandAttemptOwnership, CommandBatchOwnership, CommandItemOwnership,
        CommandPhysicalProcessIdentity, CommandProcessParentEvidence, DrainingCommandOwnership,
    };
    let mut executor = inspection("local", true);
    let mut fenced = cached_slot();
    fenced.authority_path = "/private/machine/build-slots/CAIRN/.authority/slot-1".into();
    fenced.occupancy.draining = Some(DrainingCommandOwnership {
        cell_epoch: 3,
        released_at_unix_ms: CAPTURED_AT - 300_000,
        ownership: CommandBatchOwnership {
            request_id: "request-7".into(),
            attempt_id: "attempt-7".into(),
            per_call_owner: Some("page-calls-cairn".into()),
            items: vec![CommandItemOwnership {
                attempts: vec![CommandAttemptOwnership {
                    processes: vec![CommandPhysicalProcessIdentity {
                        pid: 4242,
                        process_group_id: Some(4242),
                        session_id: None,
                        start_token: "token".into(),
                        launch_nonce: "nonce".into(),
                        observed_at_unix_ms: 1,
                        parent: CommandProcessParentEvidence::Leader,
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        },
    });
    executor.occupancy.cells = vec![fenced];
    let rendered = render_executor(&executor);
    let directory = format!(
        "tmp/{}/{}",
        cairn_common::executor_paths::cell_scratch_dir(std::path::Path::new(
            "/private/machine/build-slots/CAIRN/.authority/slot-1"
        ))
        .unwrap()
        .file_name()
        .unwrap()
        .to_string_lossy(),
        cairn_common::executor_paths::per_call_dir_name("request-7", "attempt-7")
    );
    assert!(
            rendered.contains(&format!(
                "- `page-calls-cairn`: slot-1 (project CAIRN), request request-7, released 5m ago; its tree did not fully end: pids 4242 recorded alive. The cell takes no work until they are gone; `{directory}` goes with them"
            )),
            "{rendered}"
        );
    assert!(!rendered.contains("/private/"), "{rendered}");
}

#[test]
fn a_quarantine_line_is_shown_only_while_the_cell_is_quarantined() {
    use cairn_common::executor_protocol::PersistentCellLifecycle;
    let reason = "cell slot-1 still has 1 process(es) alive from a prior epoch: [302625]";
    let mut quarantined = cached_slot();
    quarantined.lifecycle = PersistentCellLifecycle::Quarantined;
    quarantined.quarantine_reason = Some(reason.into());
    let mut returned = cached_slot();
    returned.cell_id = "slot-2".into();
    returned.lifecycle = PersistentCellLifecycle::Active;
    returned.quarantine_reason = Some(reason.replace("slot-1", "slot-2"));

    let mut executor = inspection("local", true);
    executor.occupancy.cells = vec![quarantined, returned];
    let rendered = render_executor(&executor);

    assert!(
        rendered.contains(&format!("  - Quarantine: {reason}")),
        "{rendered}"
    );
    assert!(
        !rendered.contains("cell slot-2 still has"),
        "a cell back in service still shows its old quarantine: {rendered}"
    );
}

#[test]
fn pool_slot_head_is_what_the_checkout_resolves_not_what_the_cell_recorded() {
    use cairn_common::executor_protocol::ObservedCellHead;
    let observed = |commit: &str, resolvable: bool, failure: Option<&str>| {
        let mut cell = cached_slot();
        cell.observed_head = Some(ObservedCellHead {
            commit: Some(commit.into()),
            resolvable,
            observed_at_unix_ms: CAPTURED_AT,
            failure: failure.map(str::to_string),
        });
        cell
    };

    assert_eq!(
        render_cell_head(&observed("847f2d1d00000000", true, None)),
        "847f2d1d (recorded abcdef12)"
    );
    assert_eq!(
        render_cell_head(&observed(
            "847f2d1d00000000",
            false,
            Some("verify cell HEAD commit: fatal: Needed a single revision\n"),
        )),
        "847f2d1d UNRESOLVABLE: verify cell HEAD commit: fatal: Needed a single revision"
    );
}

#[test]
fn pool_slot_rendering_shows_project_head_lifecycle_size_age_and_distance_without_private_identity()
{
    let mut executor = inspection("local", true);
    executor.occupancy.cells = vec![cached_slot()];
    let rendered = render_executor(&executor);
    assert!(rendered.contains("slot-1: project CAIRN, head abcdef12 (recorded), idle, ~2.0 KiB estimate, last used 2m ago; last distance: unmeasured"), "{rendered}");
    for private in [
        "project-private-uuid",
        "executor-private-uuid",
        "device-9f3c1a",
        "executor-7b21ce",
        "/private/",
        "abcdef1234567890",
    ] {
        assert!(!rendered.contains(private), "leaked {private}: {rendered}");
    }
}

#[test]
fn slot_project_name_handles_windows_paths_and_never_falls_back_to_private_project_id() {
    let mut cell = cached_slot();
    assert_eq!(slot_project_name(&cell), "CAIRN");
    cell.occupancy.command = Some(
        serde_json::from_value(serde_json::json!({
            "requestId": "r", "attemptId": "a", "command": "true",
            "priority": "reviewCheck", "queuedAtUnixMs": 1,
            "owner": { "projectId": "private-project-uuid", "projectKey": "OWNER" }
        }))
        .unwrap(),
    );
    assert_eq!(
        slot_project_name(&cell),
        "OWNER",
        "owner metadata precedes the path"
    );
    cell.occupancy
        .command
        .as_mut()
        .unwrap()
        .owner
        .as_mut()
        .unwrap()
        .project_key = None;
    assert_eq!(
        slot_project_name(&cell),
        "CAIRN",
        "absent owner key falls back to the public path key"
    );
    cell.path = r"C:\private\build-slots\PROJECT\slot-1".into();
    assert_eq!(slot_project_name(&cell), "PROJECT");
    for path in [
        "/private/opaque-slot",
        "/private/build-slots/.authority/slot-1",
    ] {
        cell.path = path.into();
        assert_eq!(slot_project_name(&cell), "name unavailable");
    }
}

#[test]
fn a_failed_resident_update_names_the_transition_age_and_exact_cause() {
    let mut executor = inspection("bglab-ub", false);
    executor.last_update = Some(UpdateReport {
        state: UpdateState::Failed,
        from_build: "build-old".into(),
        to_distribution_id: "executor-protocol-v92-linux-x86-64".into(),
        to_build: "build-new".into(),
        cause: Some("digest mismatch: expected abc, observed def".into()),
        at_unix_ms: CAPTURED_AT - 120_000,
    });
    let rendered = render_executor(&executor);
    assert!(
        rendered.contains("Update failure: digest mismatch: expected abc, observed def"),
        "{rendered}"
    );
}

#[test]
fn the_linux_fence_summary_names_what_the_kernel_enforces() {
    use cairn_common::executor_protocol::{
        ContainmentObservations, EdgeDisposition, EdgeId, EdgeObservation, ObservedEffect,
    };
    let observations = |disposition| ContainmentObservations {
        signed_in_accounts: Vec::new(),
        executor_build_id: "build".into(),
        boot_generation: "boot".into(),
        platform: None,
        current_fingerprints: Vec::new(),
        observations: vec![EdgeObservation {
            edge: EdgeId::BatchSpawnHostSocketConfined,
            disposition,
            observed_at_unix_ms: 0,
        }],
    };
    let ambient = linux_fence_summary(&observations(EdgeDisposition::Ambient {
            observed: ObservedEffect {
                effect: cairn_common::executor_protocol::EffectClass::Invoke,
                positive_control_passed: true,
                detail: "kernel Landlock ABI 7 < 9: pathname sockets served from outside the fence are reachable".into(),
            },
            scope: None,
        }));
    assert!(
            ambient.starts_with(
                "- Fence: writes only; NOT socket-fenced; host sockets reachable (kernel Landlock ABI 7 < 9"
            ),
            "{ambient}"
        );
    let unmeasured = linux_fence_summary(&observations(EdgeDisposition::Unmeasured {
        reason: "no probe".into(),
    }));
    assert!(
        unmeasured.contains("host sockets unmeasured (no probe)"),
        "{unmeasured}"
    );
    assert!(
        unmeasured.contains("Credential files from fenced runs: not reported"),
        "{unmeasured}"
    );

    let mut readable = observations(EdgeDisposition::Unmeasured {
        reason: "no probe".into(),
    });
    readable.observations.push(EdgeObservation {
        edge: EdgeId::FencedCredentialRead,
        disposition: EdgeDisposition::Ambient {
            observed: ObservedEffect {
                effect: cairn_common::executor_protocol::EffectClass::Read,
                positive_control_passed: true,
                detail: "a fenced spawn read ~/.ssh".into(),
            },
            scope: None,
        },
        observed_at_unix_ms: 0,
    });
    let readable = linux_fence_summary(&readable);
    assert!(
        readable.contains("READABLE (a fenced spawn read ~/.ssh)"),
        "{readable}"
    );
}

#[test]
fn a_machine_that_cannot_fence_is_not_described_as_fencing_writes() {
    use cairn_common::executor_protocol::{
        ContainmentObservations, EdgeDisposition, EdgeId, EdgeObservation,
    };
    let mut executor = inspection("bgcar", false);
    let capabilities = &mut executor.health.advertisement.capabilities;
    assert_eq!(capabilities.os, "linux");
    capabilities.containment = Some(ContainmentObservations {
            signed_in_accounts: Vec::new(),
            executor_build_id: "build".into(),
            boot_generation: "boot".into(),
            platform: None,
            current_fingerprints: Vec::new(),
            observations: vec![EdgeObservation {
                edge: EdgeId::BatchSpawnHostSocketConfined,
                disposition: EdgeDisposition::Unmeasured {
                    reason: "spawn the host-socket probe: this machine can't run fenced processes: its kernel has no Landlock (ABI none)".into(),
                },
                observed_at_unix_ms: 0,
            }],
        });
    capabilities.fence_unavailable = Some("its kernel has no Landlock (ABI none)".into());
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "- Fence: none; this machine can't run fenced batches (its kernel has no Landlock (ABI none))"
            ),
            "{rendered}"
        );
    assert!(!rendered.contains("- Fence: writes"), "{rendered}");
}

#[test]
fn the_login_line_says_refused_only_while_the_refusal_is_current() {
    use cairn_common::executor_protocol::{
        ContainmentObservations, EdgeDisposition, EdgeFingerprint, EdgeId, EdgeObservation,
        EffectClass, Fingerprint, FingerprintAlgorithm, ObservedEffect, PositiveScope,
        ProbeVersion, RemotePlatform,
    };
    let edge = EdgeId::OperatorLoginReachable;
    let definition = edge.definition();
    let fingerprint = |digest: &str| Fingerprint {
        algorithm: FingerprintAlgorithm::Sha256,
        digest: digest.into(),
        inputs: definition.invalidation_inputs.to_vec(),
    };
    let matrix = |current: &str| ContainmentObservations {
        signed_in_accounts: Vec::new(),
        executor_build_id: "b".into(),
        boot_generation: "g".into(),
        platform: Some(RemotePlatform::DarwinArm64),
        current_fingerprints: vec![EdgeFingerprint {
            edge,
            fingerprint: Some(fingerprint(current)),
        }],
        observations: vec![EdgeObservation {
            edge,
            disposition: EdgeDisposition::Refused {
                scope: PositiveScope {
                    executor_build_id: "b".into(),
                    boot_generation: "g".into(),
                    platform: RemotePlatform::DarwinArm64,
                    process_class: definition.key.process_class,
                    carrier: definition.key.carrier,
                    policy_mode: definition.key.policy_mode,
                    probe_version: ProbeVersion::V1,
                    claim_revision: definition.claim_revision,
                    invalidation_fingerprint: fingerprint("probed"),
                },
                observed: ObservedEffect {
                    effect: EffectClass::Read,
                    positive_control_passed: true,
                    detail: "reached none".into(),
                },
            },
            observed_at_unix_ms: 0,
        }],
    };
    let mut executor = inspection("studio", false);
    let capabilities = &mut executor.health.advertisement.capabilities;
    capabilities.containment = Some(matrix("probed"));
    assert_eq!(
        withheld_login_line(capabilities),
        "- Operator GitHub login from fenced runs: refused\n"
    );
    capabilities.containment = Some(matrix("a login reappeared"));
    let stale = withheld_login_line(capabilities);
    assert!(
        stale.starts_with("- Operator GitHub login from fenced runs: not current:")
            && !stale.contains(": refused\n"),
        "{stale}"
    );
}

#[test]
fn a_containment_row_whose_fingerprint_moved_is_marked_stale() {
    use super::projection::{executor_json, ExecutorEntry};
    let edge_current = |executor: &ExecutorInspection| {
        let json: serde_json::Value =
            serde_json::from_str(&executor_json(ExecutorEntry::attached(executor), 0))
                .expect("projection is JSON");
        json["executor"]["containment"]["edges"][0]["current"].clone()
    };
    use cairn_common::executor_protocol::{
        ContainmentObservations, EdgeDisposition, EdgeFingerprint, EdgeId, EdgeObservation,
        EffectClass, Fingerprint, FingerprintAlgorithm, ObservedEffect, PositiveScope,
        ProbeVersion, RemotePlatform,
    };
    let edge = EdgeId::OperatorCredentialRead;
    let definition = edge.definition();
    let fingerprint = |digest: &str| Fingerprint {
        algorithm: FingerprintAlgorithm::Sha256,
        digest: digest.into(),
        inputs: definition.invalidation_inputs.to_vec(),
    };
    let matrix = |current: &str| ContainmentObservations {
        signed_in_accounts: Vec::new(),
        executor_build_id: "b".into(),
        boot_generation: "g".into(),
        platform: Some(RemotePlatform::DarwinArm64),
        current_fingerprints: vec![EdgeFingerprint {
            edge,
            fingerprint: Some(fingerprint(current)),
        }],
        observations: vec![EdgeObservation {
            edge,
            disposition: EdgeDisposition::Refused {
                scope: PositiveScope {
                    executor_build_id: "b".into(),
                    boot_generation: "g".into(),
                    platform: RemotePlatform::DarwinArm64,
                    process_class: definition.key.process_class,
                    carrier: definition.key.carrier,
                    policy_mode: definition.key.policy_mode,
                    probe_version: ProbeVersion::V1,
                    claim_revision: definition.claim_revision,
                    invalidation_fingerprint: fingerprint("probed"),
                },
                observed: ObservedEffect {
                    effect: EffectClass::Read,
                    positive_control_passed: true,
                    detail: "refused the credential".into(),
                },
            },
            observed_at_unix_ms: 10_000_000 - 37 * 60_000,
        }],
    };
    let mut executor = inspection("studio", false);
    executor.health.advertisement.observed_at_unix_ms = 10_000_000;

    executor.health.advertisement.capabilities.containment = Some(matrix("probed"));
    let rendered = render_executor(&executor);
    assert!(
        rendered.contains(
            "  - OperatorCredentialRead: Refused — refused the credential (measured 37m ago)\n"
        ),
        "{rendered}"
    );
    assert_eq!(edge_current(&executor), true);

    executor.health.advertisement.capabilities.containment = Some(matrix("a volume mounted"));
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "  - OperatorCredentialRead: Refused — refused the credential (measured 37m ago) [STALE: a declared invalidation input changed since the probe 37m ago; it satisfies no envelope until the executor re-probes]\n"
            ),
            "{rendered}"
        );
    assert_eq!(edge_current(&executor), false);
}

#[test]
fn the_machine_page_shows_the_check_lane_nested_seatbelt_answer() {
    use cairn_common::executor_protocol::{
        NestedSandboxProbeContext, SandboxCapabilityEvidence, SandboxLauncherClass,
    };
    let mut executor = inspection("local", true);
    executor.health.advertisement.capabilities.os = "macos".into();
    executor.health.advertisement.observed_at_unix_ms = 1_000_000;

    let mut evidence = SandboxCapabilityEvidence {
        cairn_sandboxed_marker: false,
        nested_sandbox_write_available: true,
        nested_sandbox_write_detail:
            "an in-bounds temp write succeeded under a nested Seatbelt profile".into(),
        nested_sandbox_write_context: None,
        violation_recovery: None,
    };

    let machine_secret_only = "outer profile inherited: a confined process cannot apply a second profile (check-lane commands carry the non-relaxable operator credential floor, which also covers privileged rebuild state; this machine holds the machine secret mcp_auth_secret in /Users/dev/.cairn); nested Seatbelt in-bounds temp write refused (exit Some(71))";
    evidence.nested_sandbox_write_available = false;
    evidence.nested_sandbox_write_detail = machine_secret_only.into();
    evidence.nested_sandbox_write_context = Some(NestedSandboxProbeContext {
        launcher: SandboxLauncherClass::Unconfined,
        credential_floor_sha256: Some("ab".repeat(32)),
        outer_profile_sha256: Some("cd".repeat(32)),
        fingerprint: Some("ef".repeat(32)),
        measured_at_unix_ms: 1_000_000 - 116_000,
    });
    executor.health.advertisement.capabilities.sandbox = Some(evidence.clone());
    let rendered = render_executor(&executor);
    assert!(
        rendered.contains(&format!(
            "- Nested Seatbelt (check lanes): UNAVAILABLE — {machine_secret_only}\n"
        )),
        "{rendered}"
    );
}

#[test]
fn the_macos_fence_line_separates_denials_from_recovery() {
    use cairn_common::executor_protocol::{
        ContainmentObservations, EdgeDisposition, EdgeId, EdgeObservation, EffectClass,
        Fingerprint, FingerprintAlgorithm, ObservedEffect, PositiveScope, ProbeVersion,
        RemotePlatform, SandboxCapabilityEvidence, ViolationRecoveryEvidence,
        ViolationRecoveryOutcome, ViolationStreamAccess,
    };
    let mut executor = inspection("bgsrv-mac", false);
    let capabilities = &mut executor.health.advertisement.capabilities;
    capabilities.os = "macos".into();
    executor.health.advertisement.observed_at_unix_ms = 1_000_000;

    let definition = EdgeId::BatchSpawnFilesystemConfined.definition();
    let disposition = EdgeDisposition::Refused {
        scope: PositiveScope {
            executor_build_id: "b".into(),
            boot_generation: "g".into(),
            platform: RemotePlatform::DarwinArm64,
            process_class: definition.key.process_class,
            carrier: definition.key.carrier,
            policy_mode: definition.key.policy_mode,
            probe_version: ProbeVersion::V1,
            claim_revision: definition.claim_revision,
            invalidation_fingerprint: Fingerprint {
                algorithm: FingerprintAlgorithm::Sha256,
                digest: "digest".into(),
                inputs: definition.invalidation_inputs.to_vec(),
            },
        },
        observed: ObservedEffect {
            effect: EffectClass::Write,
            positive_control_passed: true,
            detail: "a write into the home directory was refused".into(),
        },
    };
    let denials = "denials fire";
    let capabilities = &mut executor.health.advertisement.capabilities;
    capabilities.containment = Some(ContainmentObservations {
        signed_in_accounts: Vec::new(),
        executor_build_id: "b".into(),
        boot_generation: "g".into(),
        platform: None,
        current_fingerprints: Vec::new(),
        observations: vec![EdgeObservation {
            edge: EdgeId::BatchSpawnFilesystemConfined,
            disposition,
            observed_at_unix_ms: 0,
        }],
    });
    let evidence = SandboxCapabilityEvidence {
        cairn_sandboxed_marker: false,
        nested_sandbox_write_available: true,
        nested_sandbox_write_detail: "ok".into(),
        nested_sandbox_write_context: None,
        violation_recovery: Some(ViolationRecoveryEvidence {
            access: ViolationStreamAccess::SudoRule,
            outcome: ViolationRecoveryOutcome::Unmeasured {
                reason: "sudo rule absent: this executor account is not in admin".into(),
            },
            measured_at_unix_ms: 1_000_000 - 30_000,
            live_watchers: None,
        }),
    };
    capabilities.sandbox = Some(evidence.clone());
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(&format!(
                "- Fence: {denials}; recovery unmeasured: sudo rule absent: this executor account is not in admin (measured 34s ago)\n"
            )),
            "{rendered}"
        );
}

fn probed_and_absent() -> ToolchainDetection {
    ToolchainDetection {
        account: "mitch".into(),
        home: "C:\\Users\\mitch".into(),
        probes: vec![ToolchainProbe {
            toolchain: "rust".into(),
            command: "cargo --version".into(),
            detected: false,
            resolved_path: None,
            detail: "could not run: program not found".into(),
            build_sha256: None,
            ..Default::default()
        }],
    }
}

fn probed_and_present() -> ToolchainDetection {
    ToolchainDetection {
        account: "mitch".into(),
        home: "C:\\Users\\mitch".into(),
        probes: vec![ToolchainProbe {
            toolchain: "rust".into(),
            command: "cargo --version".into(),
            detected: true,
            resolved_path: Some("C:\\Users\\mitch\\.cargo\\bin\\cargo.exe".into()),
            detail: "cargo 1.97.1 (c980f4866 2026-06-30)".into(),
            build_sha256: None,
            ..Default::default()
        }],
    }
}

fn cli_probe(detected: bool, detail: &str) -> ToolchainDetection {
    ToolchainDetection {
        account: "dev".into(),
        home: "/home/dev".into(),
        probes: vec![ToolchainProbe {
            toolchain: "cairn-cli".into(),
            command: "cairn --version".into(),
            detected,
            resolved_path: Some("/home/dev/.cairn-exec/bin/cairn".into()),
            detail: detail.into(),
            build_sha256: Some("7704f2fdbef1b931".into()),
            ..Default::default()
        }],
    }
}

#[test]
fn the_cli_build_is_rendered_beside_the_executor_build() {
    let stale = render_executor(&with_toolchains(
            "fedora",
            Vec::new(),
            Some(cli_probe(
                false,
                "reports `cairn-cmd 0.12.34` as build 7704f2fdbef1b931, but the runner selected CLI build 58a011d42952966c",
            )),
        ));
    assert!(
            stale.contains(
                "- CLI build: 7704f2fdbef1b931 at /home/dev/.cairn-exec/bin/cairn — NOT the runner's selected CLI, so `cairn-cli` is not advertised: reports `cairn-cmd 0.12.34` as build 7704f2fdbef1b931, but the runner selected CLI build 58a011d42952966c\n"
            ),
            "{stale}"
        );
}

fn with_toolchains(
    name: &str,
    toolchains: Vec<String>,
    detection: Option<ToolchainDetection>,
) -> ExecutorInspection {
    let mut executor = inspection(name, false);
    let capabilities = &mut executor.health.advertisement.capabilities;
    capabilities.toolchains = toolchains;
    capabilities.toolchain_detection = detection;
    executor
}

#[test]
fn a_machine_advertising_nothing_names_the_account_and_the_failure() {
    let rendered = render_executors(
        &[with_toolchains(
            "bglab-win",
            Vec::new(),
            Some(probed_and_absent()),
        )],
        &[],
        &[],
        None,
        CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(
            rendered.contains(
                "- Toolchains: none advertised (as account mitch — rust: `cargo --version` could not run: program not found)"
            ),
            "{rendered}"
        );
}

#[test]
fn the_machine_page_records_the_probe_behind_a_detected_toolchain() {
    let rendered = render_executor(&with_toolchains(
        "bglab-win",
        vec!["rust".into()],
        Some(probed_and_present()),
    ));
    assert!(
            rendered.contains(
                "  - rust: verified — `cargo --version` at C:\\Users\\mitch\\.cargo\\bin\\cargo.exe — cargo 1.97.1 (c980f4866 2026-06-30)"
            ),
            "{rendered}"
        );
}

#[test]
fn rust_default_without_rustup_or_old_evidence_is_unmeasured() {
    use cairn_common::executor_protocol::{RustDefaultProbe, ToolchainProbeUnmeasured};
    let mut executor = with_toolchains("windows", vec!["rust".into()], Some(probed_and_present()));
    executor
        .health
        .advertisement
        .capabilities
        .toolchain_detection
        .as_mut()
        .unwrap()
        .probes[0]
        .rust_default = Some(RustDefaultProbe {
        not_measured: Some(ToolchainProbeUnmeasured {
            at_unix_ms: CAPTURED_AT,
            cause: "rustup is not on PATH".into(),
        }),
        ..Default::default()
    });
    let standalone = render_executor(&executor);
    assert!(
        standalone.contains("rust default: unmeasured — rustup is not on PATH"),
        "{standalone}"
    );
}

fn npm_probe(
    detected: bool,
    detail: &str,
    measured_at: Option<u64>,
    timed_out_at: Option<u64>,
) -> ToolchainProbe {
    ToolchainProbe {
        toolchain: "npm".into(),
        command: "npm --version".into(),
        detected,
        resolved_path: Some("/home/dev/.cairn-exec/bin/npm".into()),
        detail: detail.into(),
        measured_at_unix_ms: measured_at,
        not_measured: timed_out_at.map(|at_unix_ms| {
            cairn_common::executor_protocol::ToolchainProbeUnmeasured {
                at_unix_ms,
                cause: "did not finish within 30s and was killed".into(),
            }
        }),
        ..Default::default()
    }
}

fn npm_machine(probe: ToolchainProbe) -> ExecutorInspection {
    let advertised = if probe.detected {
        vec!["npm".to_string()]
    } else {
        Vec::new()
    };
    with_toolchains(
        "bginf-sp1",
        advertised,
        Some(ToolchainDetection {
            account: "dev".into(),
            home: "/home/dev".into(),
            probes: vec![probe],
        }),
    )
}

#[test]
fn the_machine_page_renders_three_toolchain_states() {
    let held = npm_machine(npm_probe(
        true,
        "10.9.2 (manifest)",
        Some(CAPTURED_AT - 900_000),
        Some(CAPTURED_AT - 600_000),
    ));
    let page = render_executor(&held);
    assert!(
            page.contains("  - npm: verified — `npm --version` at /home/dev/.cairn-exec/bin/npm — 10.9.2 (manifest), measured 15m ago; the latest probe, 10m ago, measured nothing (did not finish within 30s and was killed), so the verified verdict stands\n"),
            "{page}"
        );
}

#[test]
fn a_program_that_resolves_and_then_fails_reports_both_facts() {
    let detection = ToolchainDetection {
        account: "mitch".into(),
        home: "C:\\Users\\mitch".into(),
        probes: vec![ToolchainProbe {
            toolchain: "rust".into(),
            command: "cargo --version".into(),
            detected: false,
            resolved_path: Some("C:\\Users\\other\\.cargo\\bin\\cargo.exe".into()),
            detail: "exited 1: error: rustup could not choose a version of cargo to run".into(),
            build_sha256: None,
            ..Default::default()
        }],
    };
    let rendered = render_executor(&with_toolchains("bglab-win", Vec::new(), Some(detection)));
    assert!(
        rendered.contains("C:\\Users\\other\\.cargo\\bin\\cargo.exe"),
        "{rendered}"
    );
    assert!(
        rendered.contains("rustup could not choose a version of cargo to run"),
        "{rendered}"
    );
}

fn with_prerequisites(name: &str, check: Option<BuildPrerequisiteCheck>) -> ExecutorInspection {
    let mut executor = inspection(name, false);
    executor
        .health
        .advertisement
        .capabilities
        .build_prerequisites = check;
    executor
}

fn missing_webkit() -> BuildPrerequisiteCheck {
    BuildPrerequisiteCheck {
            script: "scripts/setup-self-hosted-runner-linux.sh --check".into(),
            status: BuildPrerequisiteStatus::Missing,
            detail: "Missing Linux self-hosted runner prerequisites on bglab-sp1: libwebkit2gtk-4.1-dev libayatana-appindicator3-dev\nProvision bglab-sp1 once with: sudo scripts/setup-self-hosted-runner-linux.sh".into(),
        }
}

#[test]
fn a_machine_that_cannot_build_says_so_beside_the_toolchain_it_advertises() {
    let rendered = render_executors(
        &[with_prerequisites("bglab-sp1", Some(missing_webkit()))],
        &[],
        &[],
        None,
        CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(
            rendered.contains("- Build prerequisites: MISSING — Missing Linux self-hosted runner prerequisites on bglab-sp1: libwebkit2gtk-4.1-dev libayatana-appindicator3-dev — Provision bglab-sp1 once with: sudo scripts/setup-self-hosted-runner-linux.sh\n"),
            "{rendered}"
        );
}

#[test]
fn a_windows_publishers_effective_cross_check_does_not_replace_its_local_report() {
    use cairn_common::executor_protocol::{
        EffectivePublishIsolation, PublishIsolationEvidence, PublishIsolationVerdict,
    };
    let mut executor = inspection("cairn-publish-win", false);
    executor.health.role = MachineRole::PublishOnly;
    executor.health.advertisement.capabilities.publish_isolation = Some(PublishIsolationEvidence {
        verdict: PublishIsolationVerdict::Unmeasured {
            reason: "pid 17 owner unreadable".into(),
        },
        measured_at_unix_ms: CAPTURED_AT,
        windows_owner_gap: None,
        lines: vec!["verdict: host UNMEASURED: pid 17 owner unreadable".into()],
    });
    executor.health.effective_publish_isolation =
        Some(EffectivePublishIsolation::WindowsCrossCheckPass);
    let pass = render_executor(&executor);
    assert!(
        pass.contains("PASS (same-host cross-check; local probe UNMEASURED)"),
        "{pass}"
    );
    assert!(
        pass.contains("verdict: host UNMEASURED: pid 17 owner unreadable"),
        "{pass}"
    );
    executor.health.effective_publish_isolation = Some(EffectivePublishIsolation::Refused(
        "pid 17 has no claimant".into(),
    ));
    assert!(render_executor(&executor)
        .contains("UNMEASURED (local probe); refused: pid 17 has no claimant"));
}

#[test]
fn a_publisher_page_names_its_isolation_verdict_and_where_the_secret_is_guarded() {
    use cairn_common::executor_protocol::{PublishIsolationEvidence, PublishIsolationVerdict};
    const NOW: u64 = 10_000_000_000;
    let publisher = |verdict: Option<PublishIsolationVerdict>, age_ms: u64| {
        let mut executor = inspection("cairn-publish", false);
        executor.captured_at_unix_ms = NOW;
        executor.health.role = MachineRole::PublishOnly;
        executor.health.advertisement.capabilities.publish_isolation =
            verdict.map(|verdict| PublishIsolationEvidence {
                verdict,
                measured_at_unix_ms: NOW - age_ms,
                windows_owner_gap: None,
                lines: vec![
                    "sudo: fedora user cairn-publish uid 1002: cannot escalate".into(),
                    "verdict: fedora PASS: publisher uid 1002".into(),
                ],
            });
        render_executor(&executor)
    };
    let pass = publisher(Some(PublishIsolationVerdict::Pass), 4 * 60_000);
    assert!(pass.contains("  - verdict: fedora PASS: publisher uid 1002\n"));
    let fail = publisher(
        Some(PublishIsolationVerdict::Fail {
            reason: "home /home/cairn-publish is open".into(),
        }),
        60_000,
    );
    assert!(fail.contains("- Publish isolation: FAIL: home /home/cairn-publish is open"));
    assert!(
        pass.contains("- Publishes: executor, toolPin\n"),
        "a publisher enrolled without kinds publishes the default set"
    );
    let mut desktop = inspection("cairn-release", false);
    desktop.health.role = MachineRole::PublishOnly;
    desktop.health.publish_kinds =
        vec![cairn_common::executor_protocol::PublicationKind::DesktopRelease];
    assert!(render_executor(&desktop).contains("- Publishes: desktopRelease\n"));
    assert!(!render_executor(&inspection("dev", false)).contains("- Publishes:"));
}

#[test]
fn each_machine_says_whether_it_can_authenticate_to_github() {
    use cairn_common::executor_protocol::{GithubCredentialEvidence, GithubCredentialState};
    let tm_cards = "https://github.com/bleugreen/tm-cards";
    let measured = |name: &str, state: Option<GithubCredentialState>| {
        let mut executor = inspection(name, false);
        executor.captured_at_unix_ms = CAPTURED_AT;
        executor.health.advertisement.capabilities.github_credential =
            state.map(|state| GithubCredentialEvidence {
                state,
                measured_at_unix_ms: CAPTURED_AT - 12 * 60_000,
                probed_repositories: vec![tm_cards.into()],
                repositories: Vec::new(),
                accepts_requests: false,
            });
        executor
    };
    let ub = measured(
        "bgsrv-ub",
        Some(GithubCredentialState::Available {
            account: Some("bleugreen".into()),
            verified_against: Some(tm_cards.into()),
            note: None,
        }),
    );
    let sp1 = measured(
            "bginf-sp1",
            Some(GithubCredentialState::Absent {
                reason: "no credential helper answers for https://github.com: fatal: could not read Username for 'https://github.com': terminal prompts disabled".into(),
            }),
        );
    let mac = measured(
        "bgsrv-mac",
        Some(GithubCredentialState::Unmeasured {
            reason: "git not found".into(),
        }),
    );
    let old = measured("fedora", None);
    let listed = render_executors(
        &[ub.clone(), sp1.clone(), mac, old],
        &[],
        &[],
        None,
        CAPTURED_AT,
        false,
        &Default::default(),
    );
    #[allow(clippy::single_element_loop)]
        for line in [
            "- GitHub: no credential (no credential helper answers for https://github.com: fatal: could not read Username for 'https://github.com': terminal prompts disabled, 12m ago)\n".to_string(),
        ] {
            assert!(listed.contains(&line), "{line}\n{listed}");
        }
    let page = render_executor(&sp1);
    assert!(
        page.contains(&format!("  - Probed against: {tm_cards}\n")),
        "{page}"
    );
    let mut each = sp1;
    each.health
        .advertisement
        .capabilities
        .github_credential
        .as_mut()
        .unwrap()
        .repositories = vec![cairn_common::executor_protocol::GithubRepositoryEvidence {
        repository: tm_cards.into(),
        access: cairn_common::executor_protocol::GithubRepositoryAccess::Refused {
            reason: "no access".into(),
        },
    }];
    let page = render_executor(&each);
    assert!(
        page.contains(&format!(
            "  - {tm_cards}: not readable by this account (no access)\n"
        )),
        "{page}"
    );
}

#[test]
fn a_machine_placement_will_not_use_for_a_project_says_so() {
    let mut executor = with_prerequisites("bgsrv-ub2", Some(missing_webkit()));
    executor.project_eligibility = vec![
        cairn_common::executor_protocol::ProjectEligibility {
            project_id: "cairn".into(),
            refusals: vec![
                PlacementRejectionReason::PreparationToolchainMissing {
                    project_id: "cairn".into(),
                    missing: vec!["bun".into()],
                    advertised: Vec::new(),
                    evidence: Vec::new(),
                },
                PlacementRejectionReason::BuildPrerequisitesMissing {
                    project_id: "cairn".into(),
                    script: "scripts/setup-self-hosted-runner-linux.sh".into(),
                    detail: missing_webkit().detail,
                },
            ],
            unapplied_refusals: Vec::new(),
        },
        cairn_common::executor_protocol::ProjectEligibility {
            project_id: "other".into(),
            refusals: Vec::new(),
            unapplied_refusals: Vec::new(),
        },
    ];
    let listed = render_executors(
        std::slice::from_ref(&executor),
        &[],
        &[],
        None,
        CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(
            listed.contains(
                "- Not eligible for cairn: setup needs bun; Rust work, agents' execution environments included (build prerequisites MISSING)\n"
            ),
            "{listed}"
        );
    assert!(!listed.contains("Not eligible for other"), "{listed}");

    let page = render_executor(&executor);
    assert!(page.contains("Provision bglab-sp1 once with"), "{page}");
}

#[test]
fn a_setup_refusal_placement_does_not_apply_reads_as_recorded_not_applied() {
    let mut executor = with_prerequisites("bgsrv-ub2", None);
    executor.project_eligibility = vec![cairn_common::executor_protocol::ProjectEligibility {
        project_id: "cairn".into(),
        refusals: Vec::new(),
        unapplied_refusals: vec![PlacementRejectionReason::PreparationRefused {
            project_id: "cairn".into(),
            command: "bun install".into(),
            program: "bun".into(),
            recorded_at_unix_ms: CAPTURED_AT - 600_000,
        }],
    }];
    let page = render_executor(&executor);
    assert!(
            page.contains(
                "  - cairn: setup refusal recorded 10m ago for an earlier setup, not applied: `bun install` failed because `bun` was not on this machine's PATH, but this runner cannot match that setup to the one cairn runs now, so placement still sends cairn's work here. If the fault remains, the next preparation refuses again and records it against the current setup\n"
            ),
            "{page}"
        );
}

#[test]
fn the_machine_page_reproduces_the_scripts_own_diagnostic() {
    let rendered = render_executor(&with_prerequisites("bglab-sp1", Some(missing_webkit())));
    assert!(
            rendered.contains("- Build prerequisites: MISSING — `scripts/setup-self-hosted-runner-linux.sh --check`, as of this machine's last attach\n"),
            "{rendered}"
        );
    assert!(
            rendered.contains("  - Missing Linux self-hosted runner prerequisites on bglab-sp1: libwebkit2gtk-4.1-dev libayatana-appindicator3-dev\n"),
            "{rendered}"
        );
    assert!(
        rendered.contains(
            "  - Provision bglab-sp1 once with: sudo scripts/setup-self-hosted-runner-linux.sh\n"
        ),
        "{rendered}"
    );
}

#[test]
fn a_machine_that_was_never_asked_reads_as_neither_equipped_nor_missing() {
    let unchecked = BuildPrerequisiteCheck {
        script: "scripts/setup-self-hosted-runner-windows.ps1 -Check".into(),
        status: BuildPrerequisiteStatus::Unchecked,
        detail: "could not run pwsh: program not found".into(),
    };
    let listed = render_executors(
        &[with_prerequisites("bglab-win", Some(unchecked.clone()))],
        &[],
        &[],
        None,
        CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(
        listed.contains(
            "- Build prerequisites: not checked — could not run pwsh: program not found\n"
        ),
        "{listed}"
    );
}

fn measured(executor: &mut ExecutorInspection) {
    executor.health.machine.cpu = Measurement::measured(
        CAPTURED_AT - 2_000,
        CpuPressure {
            utilization: 0.42,
            user: 0.30,
            system: 0.12,
            logical_cores: 16,
            clusters: None,
        },
    );
    executor.health.machine.memory = Measurement::measured(
        CAPTURED_AT - 2_000,
        MachineMemory {
            total_bytes: 64 * 1024 * 1024 * 1024,
            available_bytes: 8 * 1024 * 1024 * 1024,
        },
    );
    executor.health.machine.volume = Measurement::measured(
        CAPTURED_AT - 2_000,
        MachineVolume {
            total_inodes: None,
            free_inodes: None,
            total_bytes: 2 * 1024 * 1024 * 1024 * 1024,
            free_bytes: 512 * 1024 * 1024 * 1024,
        },
    );
}

#[test]
fn the_write_brake_headline_and_arms_render_one_state() {
    let mut executor = inspection("arms", false);
    let now = executor.captured_at_unix_ms;
    let stale = now - MACHINE_SAMPLE_BLIND_AFTER_MS - 1;
    let reading = |state, value, measured_at| StallInstrumentHealth {
        state,
        reading: Some(value),
        state_since_unix_ms: Some(now - 200_000),
        measured_at_unix_ms: Some(measured_at),
    };
    let host = &mut executor.health.host;
    host.cpu_admission = reading(StallInstrumentState::Accepting, 0.1, now - 1_000);
    host.disk_write_arms.stall = reading(StallInstrumentState::Accepting, 0.0, now - 2_000);
    host.disk_write_arms.latency = reading(StallInstrumentState::Accepting, 3.0, now - 2_000);

    executor.health.host.cpu_admission.measured_at_unix_ms = Some(stale);

    executor.health.host.disk_write_arms.stall =
        reading(StallInstrumentState::Accepting, 0.0, now - 20_000);
    executor.health.host.disk_write_arms.latency =
        reading(StallInstrumentState::Accepting, 3.0, now - 1_000);
    for cpu in [StallInstrumentHealth::default(), {
        let mut blind = executor.health.host.cpu_admission.clone();
        blind.measured_at_unix_ms = Some(stale);
        blind
    }] {
        executor.health.host.cpu_admission = cpu;
        assert_eq!(
            executor
                .health
                .host
                .sampler_blind_instrument(now)
                .map(|(instrument, _)| instrument)
                .filter(|instrument| *instrument == StallInstrument::DiskWrite),
            None,
            "placement holds nothing on the write instrument here"
        );
    }
}

#[test]
fn the_collection_lists_every_machine_by_the_name_placement_accepts() {
    let rendered = render_executors(
        &[inspection("bglab-ub", false), inspection("local", true)],
        &[],
        &[],
        None,
        CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(rendered.contains("## bglab-ub"), "{rendered}");
    assert!(rendered.contains("## local"), "{rendered}");
}

#[test]
fn held_lanes_are_listed_by_name_and_quiet_when_there_are_none() {
    let rendered = render_held_lanes(&Ok(vec![
        cairn_core::internal::execution::lane_breaker::HeldLane {
            project: "cairn".to_string(),
            check_name: "frontend-tests".to_string(),
            job_id: Some("e5d80163-aaaa".to_string()),
            sentence: "tripped after 3 identical infrastructure failures (sig 1a2b3c: \"x\")"
                .to_string(),
        },
    ]));
    assert!(
        rendered.contains("- cairn / frontend-tests (job e5d80163): tripped after 3"),
        "{rendered}"
    );
}

#[test]
fn a_runner_that_aborted_itself_reports_it_after_the_restart() {
    let exit = AbnormalExit {
            at_unix_ms: CAPTURED_AT - 90_000,
            pid: 74402,
            reason: "the transport liveness watchdog aborted the runner after 16 consecutive failed loopback probes over 62s (the listener was bound but its accept queue never drained)".to_string(),
        };
    let rendered = render_executors(
        &[],
        &[],
        &[],
        Some(&exit),
        CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(
        rendered.contains("transport liveness watchdog"),
        "{rendered}"
    );
    assert!(rendered.contains("74402"), "{rendered}");
}

const REMOTE_CAPTURED_AT: u64 = 10_000_000;

fn enrolled(name: &str, link: RemoteLinkState) -> EnrolledRemote {
    EnrolledRemote {
        drain_state: Default::default(),
        executor_id: name.into(),
        name: name.into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        link,
        last_attempt: Some(RemoteAttachAttempt::bootstrap_failure(
            REMOTE_CAPTURED_AT - 120_000,
            "ssh unreachable (ssh: connect to host bglab-ub port 22: No route to host)",
        )),
        last_seen_unix_ms: Some(REMOTE_CAPTURED_AT - 7_200_000),
        reach_history: None,
        retired: Vec::new(),
        connection_timeline: Vec::new(),
        drained: false,
        role: Default::default(),
        stranded: None,
        unreturned_update: None,
        absence_since_unix_ms: None,
        update_returns_by_unix_ms: None,
        lease: None,
    }
}

fn updating_specimen(
    unreturned_update: Option<cairn_common::executor_protocol::UnreturnedUpdate>,
) -> EnrolledRemote {
    EnrolledRemote {
        last_attempt: None,
        unreturned_update,
        ..enrolled(
            "bgsrv-win",
            RemoteLinkState::Absent {
                last_beat_unix_ms: Some(REMOTE_CAPTURED_AT - 7_200_000),
                last_reason:
                    "the executor closed this link: executor updating to build content-v2:3ee6fabd"
                        .into(),
            },
        )
    }
}

fn unreturned(
    restart: Option<cairn_common::executor_protocol::UpdateRestart>,
) -> cairn_common::executor_protocol::UnreturnedUpdate {
    cairn_common::executor_protocol::UnreturnedUpdate {
        build_id: "content-v2:3ee6fabd".into(),
        directed_at_unix_ms: REMOTE_CAPTURED_AT - 7_200_000,
        concluded_at_unix_ms: REMOTE_CAPTURED_AT - 5_700_000,
        restart,
    }
}

#[test]
fn an_unreturned_update_reads_as_did_not_return_not_as_updating() {
    let remote = updating_specimen(Some(unreturned(None)));
    let sentence = "did not return from the self-update to content-v2:3ee6fabd directed at 1970-01-01 00:46 UTC; last seen 2h ago";

    let fleet = render_executors(
        &[],
        std::slice::from_ref(&remote),
        &[],
        None,
        REMOTE_CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(fleet.contains(&format!("- Link: {sentence}\n")), "{fleet}");
    assert!(!fleet.contains("executor updating to build"), "{fleet}");
}

#[test]
fn the_restart_attempt_and_its_outcome_are_on_the_page() {
    let remote = updating_specimen(Some(unreturned(Some(
        cairn_common::executor_protocol::UpdateRestart {
            attempted_at_unix_ms: REMOTE_CAPTURED_AT - 5_640_000,
            outcome: Some(
                "ssh could not reach it, so its daemon was not restarted: ssh unreachable".into(),
            ),
        },
    ))));
    let page = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
    assert!(
            page.contains("; restart attempted at 1970-01-01 01:12 UTC: ssh could not reach it, so its daemon was not restarted: ssh unreachable\n"),
            "{page}"
        );
}

#[test]
fn a_machine_with_no_unreturned_update_renders_its_link_as_before() {
    let remote = updating_specimen(None);
    let page = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
    assert!(
            page.contains("- Status: absent — the executor closed this link: executor updating to build content-v2:3ee6fabd\n"),
            "{page}"
        );
}

#[test]
fn a_generation_without_a_retained_reading_claims_no_size() {
    let mut remote = enrolled(
        "bglab-ub",
        RemoteLinkState::Absent {
            last_beat_unix_ms: None,
            last_reason: String::new(),
        },
    );
    remote.connection_timeline = vec![RemoteConnectionTransition {
        occurred_at_unix_ms: REMOTE_CAPTURED_AT - 3_600_000,
        phase: RemoteConnectionPhase::RemoteProcessExited,
        generation: Some(4),
        reason: Some("the remote executor exited".into()),
        remote_process_exit_status: Some(9),
        last_stderr: None,
        memory_at_generation_end: None,
    }];

    let rendered = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
    assert!(rendered.contains("remote executor exited"), "{rendered}");
    assert!(rendered.contains("remote process exit 9"), "{rendered}");
    assert!(
        !rendered.contains("memory at generation end"),
        "a reading that was never retained must not render as one that \
             was: {rendered}"
    );
    assert!(!rendered.contains("resident 0 B"), "{rendered}");
}

#[test]
fn a_machine_page_states_its_role_and_its_attachment_attached_or_not() {
    let mut executor = inspection("sp1", false);
    let general = render_executor(&executor);
    assert!(
        general.contains("- Attachment: enrolled (attached over the executor protocol)\n"),
        "{general}"
    );
    assert!(
        general.contains("- Role: general (accepts every batch class)\n"),
        "{general}"
    );
    executor.health.role = MachineRole::ExplicitOnly;
    let reserved = render_executor(&executor);
    assert!(
        reserved.contains("- Role: explicit only (accepts only work that names this machine)\n"),
        "{reserved}"
    );
    let listed = render_executors(
        std::slice::from_ref(&executor),
        &[],
        &[],
        None,
        CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(listed.contains("- Role: explicit only"), "{listed}");

    let mut remote = enrolled(
        "sp2",
        RemoteLinkState::Absent {
            last_beat_unix_ms: Some(REMOTE_CAPTURED_AT - 60_000),
            last_reason: String::new(),
        },
    );
    remote.role = MachineRole::ExplicitOnly;
    let detached = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
    assert!(detached.contains("- Attachment: enrolled"), "{detached}");
    assert!(
        detached.contains("- Role: explicit only (accepts only work that names this machine)"),
        "{detached}"
    );
    let overview = render_executors(
        &[],
        &[remote],
        &[],
        None,
        REMOTE_CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(overview.contains("- Role: explicit only"), "{overview}");
}

#[test]
fn the_fleet_listing_carries_a_role_census_once_any_machine_has_a_role() {
    let local = inspection("local", true);
    let mut ub2 = inspection("bgsrv-ub2", false);
    let general_only = render_executors(
        &[local.clone(), ub2.clone()],
        &[],
        &[],
        None,
        CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(!general_only.contains("Roles:"), "{general_only}");

    ub2.health.role = MachineRole::ServicesOnly;
    let mut sp1 = enrolled(
        "sp1",
        RemoteLinkState::Absent {
            last_beat_unix_ms: None,
            last_reason: String::new(),
        },
    );
    sp1.role = MachineRole::InferenceOnly;
    let listed = render_executors(
        &[local, ub2],
        &[sp1],
        &[],
        None,
        CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(
        listed.contains("Roles: inference only: sp1 · services only: bgsrv-ub2 · general: local\n"),
        "{listed}"
    );
}

#[test]
fn a_co_hosted_publisher_is_a_line_on_its_hosts_row_not_a_machine() {
    use cairn_common::executor_protocol::{PublishIsolationEvidence, PublishIsolationVerdict};
    let mut fedora = inspection("fedora", false);
    fedora.health.identity.executor_id = "fedora".into();
    let mut publisher = inspection("cairn-publish", false);
    publisher.health.identity.executor_id = "cairn-publish".into();
    publisher.health.role = MachineRole::PublishOnly;
    let hosts =
        std::collections::HashMap::from([("cairn-publish".to_string(), "fedora".to_string())]);
    let listing = |attached: &[ExecutorInspection], enrolled: &[EnrolledRemote]| {
        let publishers = cairn_fleet::publishers::fleet_publishers(
            attached.iter().map(|executor| &executor.health),
            enrolled,
            &hosts,
            CAPTURED_AT,
        );
        render_fleet(
            attached,
            enrolled,
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
            &publishers,
        )
    };
    let not_a_machine = |listed: &str| {
        assert!(
            listed.contains("1 executor attached to this runner."),
            "{listed}"
        );
        assert!(!listed.contains("## cairn-publish"), "{listed}");
        assert!(!listed.contains("### cairn-publish"), "{listed}");
        assert!(!listed.contains("Roles:"), "{listed}");
        assert!(!listed.contains("Enrolled, not attached"), "{listed}");
    };

    let unmeasured = listing(&[fedora.clone(), publisher.clone()], &[]);
    not_a_machine(&unmeasured);
    assert!(
            unmeasured.contains("## fedora\n")
                && unmeasured.contains("- Publisher: not ready — isolation unmeasured: executor not started as a publisher (cairn-publish, under its own account on this machine; read cairn://executors/cairn-publish)\n"),
            "{unmeasured}"
        );

    publisher
        .health
        .advertisement
        .capabilities
        .publish_isolation = Some(PublishIsolationEvidence {
        verdict: PublishIsolationVerdict::Pass,
        measured_at_unix_ms: CAPTURED_AT,
        windows_owner_gap: None,
        lines: Vec::new(),
    });
    let ready = listing(&[fedora.clone(), publisher], &[]);
    not_a_machine(&ready);
    assert!(
        ready.contains("- Publisher: ready (cairn-publish, under its own account"),
        "{ready}"
    );

    let mut detached = enrolled(
        "cairn-publish",
        RemoteLinkState::Absent {
            last_beat_unix_ms: None,
            last_reason: String::new(),
        },
    );
    detached.role = MachineRole::PublishOnly;
    let absent = listing(&[fedora], &[detached]);
    not_a_machine(&absent);
    assert!(
        absent.contains("- Publisher: not ready — not attached (cairn-publish"),
        "{absent}"
    );
}

#[test]
fn two_publishers_on_one_host_are_two_lines_on_its_row() {
    let mut fedora = inspection("fedora", false);
    fedora.health.identity.executor_id = "fedora".into();
    let publisher = |id: &str| {
        let mut publisher = inspection(id, false);
        publisher.health.identity.executor_id = id.into();
        publisher.health.role = MachineRole::PublishOnly;
        publisher
    };
    let attached = [
        fedora,
        publisher("cairn-release"),
        publisher("cairn-publish"),
    ];
    let hosts = std::collections::HashMap::from([
        ("cairn-publish".to_string(), "fedora".to_string()),
        ("cairn-release".to_string(), "fedora".to_string()),
    ]);
    let publishers = cairn_fleet::publishers::fleet_publishers(
        attached.iter().map(|executor| &executor.health),
        &[],
        &hosts,
        CAPTURED_AT,
    );
    let listed = render_fleet(
        &attached,
        &[],
        &[],
        None,
        CAPTURED_AT,
        false,
        &Default::default(),
        &publishers,
    );
    assert!(
        listed.contains("1 executor attached to this runner."),
        "{listed}"
    );
    assert_eq!(listed.matches("## fedora\n").count(), 1, "{listed}");
    for name in ["cairn-publish", "cairn-release"] {
        assert!(!listed.contains(&format!("## {name}")), "{listed}");
    }
    let publish_line = listed.find("- Publisher: not ready — isolation unmeasured: executor not started as a publisher (cairn-publish,");
    let release_line = listed.find("- Publisher: not ready — isolation unmeasured: executor not started as a publisher (cairn-release,");
    assert!(
        matches!((publish_line, release_line), (Some(a), Some(b)) if a < b),
        "{listed}"
    );

    let page = render_host_publisher("fedora", &publishers);
    assert!(page.starts_with("\n## Publishers\n\n"), "{page}");
    assert_eq!(page.matches("## Publisher").count(), 1, "{page}");
    assert!(
        page.contains("(cairn-publish; read cairn://executors/cairn-publish)\n- Publisher: "),
        "{page}"
    );
    assert!(
        page.contains("(cairn-release; read cairn://executors/cairn-release)\n"),
        "{page}"
    );

    let one = render_host_publisher("fedora", &publishers[..1]);
    assert!(one.starts_with("\n## Publisher\n\n- Publisher: "), "{one}");
    assert!(render_host_publisher("elsewhere", &publishers).is_empty());
}

#[test]
fn publishers_of_one_machine_without_an_ordinary_executor_are_listed_together() {
    let mut local = inspection("local", true);
    local.health.identity.executor_id = "local".into();
    let publisher = |id: &str| {
        let mut publisher = inspection(id, false);
        publisher.health.identity.executor_id = id.into();
        publisher.health.role = MachineRole::PublishOnly;
        publisher
    };
    let attached = [
        local,
        publisher("cairn-release"),
        publisher("cairn-publish"),
    ];
    let hosts = std::collections::HashMap::from([(
        "cairn-release".to_string(),
        "cairn-publish".to_string(),
    )]);
    let publishers = cairn_fleet::publishers::fleet_publishers(
        attached.iter().map(|executor| &executor.health),
        &[],
        &hosts,
        CAPTURED_AT,
    );
    let listed = render_fleet(
        &attached,
        &[],
        &[],
        None,
        CAPTURED_AT,
        false,
        &Default::default(),
        &publishers,
    );
    assert!(
        listed.contains("1 executor attached to this runner."),
        "{listed}"
    );
    for name in ["cairn-publish", "cairn-release"] {
        assert!(!listed.contains(&format!("## {name}")), "{listed}");
    }
    assert!(
            listed.contains("- cairn-publish: publisher not ready — isolation unmeasured: executor not started as a publisher; read cairn://executors/cairn-publish\n  - cairn-release, on the same machine: publisher not ready"),
            "{listed}"
        );
    assert_eq!(listed.matches("- cairn-release").count(), 1, "{listed}");
}

#[test]
fn a_silent_services_only_machine_reads_as_an_incident_not_sleep() {
    let mut remote = enrolled(
        "pi1",
        RemoteLinkState::Absent {
            last_beat_unix_ms: Some(REMOTE_CAPTURED_AT - 60_000),
            last_reason: String::new(),
        },
    );
    let ordinary = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
    assert!(ordinary.contains("powered off, asleep"), "{ordinary}");
    remote.role = MachineRole::ServicesOnly;
    let incident = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
    assert!(
            incident.contains("pi1 runs services only and is expected to be always on; its link has been silent since "),
            "{incident}"
        );
    assert!(
            incident.contains("That is an incident, not sleep: residents not pinned to it fall back to other machines until it returns."),
            "{incident}"
        );
    assert!(!incident.contains("asleep"), "{incident}");

    let mut attached = inspection("pi1", false);
    attached.health.status = ExecutorHealthStatus::Stale;
    attached.health.heartbeat_age_ms = 180_000;
    attached.health.role = MachineRole::ServicesOnly;
    assert_eq!(
            link_summary(&attached),
            "stale — no heartbeat for 3m; pi1 runs services only and is expected to be always on, so that is an incident, not sleep: residents not pinned to it fall back to other machines until it returns"
        );
}

#[test]
fn a_detached_machine_states_the_drain_it_is_under() {
    let mut remote = enrolled(
        "bglab-sp1",
        RemoteLinkState::Absent {
            last_beat_unix_ms: None,
            last_reason: String::new(),
        },
    );
    assert!(
        !render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None,).contains("Draining"),
        "a machine under no drain says nothing about one"
    );
    remote.drained = true;
    remote.drain_state.effective_refusal = true;
    let rendered = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
    assert!(rendered.contains("Draining: yes"), "{rendered}");
    assert!(
        rendered.contains("new admission refused by the runner"),
        "the drain has to say what it will do, not just that it exists: {rendered}"
    );
}

fn enrolled_after(name: &str, link: RemoteLinkState, account: &str) -> EnrolledRemote {
    let mut remote = enrolled(name, link);
    remote.last_attempt = Some(RemoteAttachAttempt::bootstrap_failure(
        REMOTE_CAPTURED_AT - 120_000,
        account,
    ));
    remote
}

fn lost_link_specimen(held_for_ms: u64) -> EnrolledRemote {
    let account = "the SSH session carrying the link exited after 433s (exit status: 255); composing bootstrap PATH\nprobe 7: toolchain present\nfatal: Not a valid commit name";
    let mut remote = enrolled(
        "bglab-mac",
        RemoteLinkState::Absent {
            last_beat_unix_ms: Some(REMOTE_CAPTURED_AT - 120_000),
            last_reason: "the link went away".to_string(),
        },
    );
    remote.last_attempt = Some(RemoteAttachAttempt::link_lost(
        REMOTE_CAPTURED_AT - 120_000,
        account,
        held_for_ms,
    ));
    remote
}

#[test]
fn lost_link_summary_is_bounded_and_full_log_remains_reachable() {
    let remote = lost_link_specimen(433_000);
    let overview = render_executors(
        &[],
        std::slice::from_ref(&remote),
        &[],
        None,
        REMOTE_CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(!overview.contains("probe 7"), "{overview}");
    let log = render_attach_log(&remote, REMOTE_CAPTURED_AT);
    assert!(log.contains("probe 7"), "{log}");
    assert!(log.contains("fatal: Not a valid commit name"), "{log}");
}

#[test]
fn an_attach_log_states_what_retiring_the_legacy_executor_did() {
    let mut remote = enrolled_after(
        "bbs",
        RemoteLinkState::NeverConnected {
            since_bootstrap_unix_ms: REMOTE_CAPTURED_AT - 60_000,
        },
        "installed; not dialled in",
    );
    remote.retired = vec![
            "supervisor cairn-runner.service (pid 812) running /usr/bin/cairn-executor: stopped and removed".into(),
            "home /home/bleu/.cairn-executor: generation released".into(),
        ];
    let log = render_attach_log(&remote, REMOTE_CAPTURED_AT);
    assert!(
        log.contains("  - home /home/bleu/.cairn-executor: generation released\n"),
        "{log}"
    );
}

#[test]
fn an_enrolled_machine_that_is_not_attached_is_still_listed() {
    let rendered = render_executors(
        &[inspection("local", true)],
        &[enrolled(
            "bglab-ub",
            RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: String::new(),
            },
        )],
        &[],
        None,
        REMOTE_CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(rendered.contains("### bglab-ub"), "{rendered}");

    let remote = enrolled(
        "bglab-ub",
        RemoteLinkState::Absent {
            last_beat_unix_ms: None,
            last_reason: String::new(),
        },
    );
    let incident = "machine-absence-evidence";
    let incidents =
        std::collections::HashMap::from([(remote.executor_id.clone(), incident.to_string())]);
    let collection = render_executors(
        &[],
        std::slice::from_ref(&remote),
        &[],
        None,
        REMOTE_CAPTURED_AT,
        false,
        &incidents,
    );
    let page = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, Some(incident));
    for rendered in [&collection, &page] {
        assert!(rendered.contains(incident), "{rendered}");
        assert!(
            !rendered.contains(&enrolled_link_summary(&remote, REMOTE_CAPTURED_AT)),
            "{rendered}"
        );
    }
}

#[test]
fn every_machine_unattached_is_not_rendered_as_an_empty_fleet() {
    let rendered = render_executors(
        &[],
        &[
            enrolled(
                "bglab-mac",
                RemoteLinkState::BootstrapFailed {
                    cause: String::new(),
                },
            ),
            enrolled(
                "bglab-ub",
                RemoteLinkState::Absent {
                    last_beat_unix_ms: None,
                    last_reason: String::new(),
                },
            ),
        ],
        &[],
        None,
        REMOTE_CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(rendered.contains("### bglab-ub"), "{rendered}");
}

#[test]
fn a_stranded_machine_is_named_and_counted_rather_than_read_as_absent() {
    let stranded = |name: &str, target: &str| {
        let mut remote = enrolled(
            name,
            RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: "this runner has not seen it since starting".into(),
            },
        );
        remote.last_attempt = None;
        remote.last_seen_unix_ms = None;
        remote.stranded = Some(cairn_common::executor_protocol::StrandedExecutor {
            target: target.into(),
            expected_protocol: 159,
            received_protocol: 157,
            newest_held_protocol: Some(157),
            reason:
                "no x86_64-unknown-linux-gnu executor artifact published for executor protocol v159"
                    .into(),
            refused_since_unix_ms: REMOTE_CAPTURED_AT - 3_600_000,
            last_refused_unix_ms: REMOTE_CAPTURED_AT - 30_000,
            refusals: 12,
        });
        remote
    };
    let fleet = [
        stranded("bbs", "x86_64-unknown-linux-gnu"),
        stranded("bginf-sp1", "aarch64-unknown-linux-gnu"),
        stranded("fedora", "x86_64-unknown-linux-gnu"),
        enrolled(
            "bglab-win",
            RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: String::new(),
            },
        ),
    ];
    let rendered = render_executors(
        &[],
        &fleet,
        &[],
        None,
        REMOTE_CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert!(
        rendered.contains(
            "no executor for protocol 159 on aarch64-unknown-linux-gnu, x86_64-unknown-linux-gnu"
        ),
        "each target is named once: {rendered}"
    );

    let page = render_enrolled_remote(&fleet[2], REMOTE_CAPTURED_AT, None);
    assert!(
        page.contains("- Why no artifact: no x86_64-unknown-linux-gnu executor artifact published"),
        "{page}"
    );
}

#[test]
fn the_two_down_states_are_told_apart_in_words() {
    let absent = render_enrolled_remote(
        &enrolled(
            "bglab-ub",
            RemoteLinkState::Absent {
                last_beat_unix_ms: Some(REMOTE_CAPTURED_AT - 7_200_000),
                last_reason: "the link went away; the machine reconnects on its own".to_string(),
            },
        ),
        REMOTE_CAPTURED_AT,
        None,
    );
    assert!(absent.contains("absent — the link went away"), "{absent}");

    let mut refused = enrolled(
        "bglab-mac",
        RemoteLinkState::BootstrapFailed {
            cause: "ssh authentication refused (root@host: Permission denied (publickey).)"
                .to_string(),
        },
    );
    refused.last_attempt = Some(RemoteAttachAttempt::bootstrap_failure(
        REMOTE_CAPTURED_AT - 120_000,
        "ssh authentication refused (root@host: Permission denied (publickey).)",
    ));
    let failed = render_enrolled_remote(&refused, REMOTE_CAPTURED_AT, None);
    assert!(failed.contains("Permission denied (publickey)"), "{failed}");
}

#[test]
fn an_expected_artifact_publish_wait_uses_the_calm_register() {
    let account = "no aarch64-apple-darwin cairn-cmd artifact published for executor protocol v48";
    let mut waiting = enrolled(
        "bglab-mac",
        RemoteLinkState::BootstrapFailed {
            cause: String::new(),
        },
    );
    waiting.last_attempt = Some(
        RemoteAttachAttempt::bootstrap_failure(REMOTE_CAPTURED_AT - 120_000, account)
            .with_artifact_fault(Some(RemoteArtifactFault::Unpublished)),
    );
    let rendered = render_enrolled_remote(&waiting, REMOTE_CAPTURED_AT, None);

    assert!(
        rendered.contains(&format!("Status: {account}")),
        "{rendered}"
    );
}

#[test]
fn a_runner_held_bootstrap_names_the_runner_and_never_the_machine() {
    let mut remote = enrolled(
        "bglab-ub",
        RemoteLinkState::BootstrapHeld {
            precondition: cairn_common::executor_protocol::RunnerPrecondition::ListenerNotServing {
                reason: "bind 0.0.0.0:3846: address in use".into(),
            },
        },
    );
    remote.last_attempt = None;
    let rendered = render_enrolled_remote(&remote, REMOTE_CAPTURED_AT, None);
    assert!(rendered.contains("address in use"), "{rendered}");
}

#[test]
fn outside_cpu_names_cannot_add_page_lines_or_unbounded_arguments() {
    assert_eq!(outside_cpu_text("node\n\r\t`spoof`"), "node   'spoof'");
    assert_eq!(outside_cpu_text(&"x".repeat(500)).len(), 200);
}

#[test]
fn outside_cpu_page_names_consumers_runner_and_kernel_gap() {
    use cairn_common::executor_protocol::{OutsideCpu, OutsideCpuProcess};
    let mut executor = inspection("local", false);
    measured(&mut executor);
    executor.health.host.cpu_admission = StallInstrumentHealth {
        state: StallInstrumentState::Pressured,
        reading: Some(0.42),
        state_since_unix_ms: Some(CAPTURED_AT - 60_000),
        measured_at_unix_ms: Some(CAPTURED_AT - 2_000),
    };
    executor.health.machine.outside_cpu = Measurement::measured(
        CAPTURED_AT - 2_000,
        OutsideCpu {
            window_ms: 5_000,
            total_cores: 4.0,
            user_cores: 3.0,
            system_cores: 1.0,
            cairn_cores: 0.3,
            command_cores: 0.1,
            command_accounting_complete: true,
            runner_pid: Some(10),
            runner_processes: 2,
            runner_cores: 3.0,
            unreadable_processes: 1,
            enumeration_incomplete: false,
            top: vec![
                OutsideCpuProcess {
                    command: "codex".into(),
                    argv: Some("codex app-server".into()),
                    pid: 42,
                    parent_pid: 10,
                    nice: Some(5),
                    qos: Some("background".into()),
                    cores: 3.0,
                    user_cores: 2.0,
                    system_cores: 1.0,
                    runner_child: true,
                    ..Default::default()
                },
                OutsideCpuProcess {
                    command: "stranger".into(),
                    scheduling_class: Some("below-normal".into()),
                    pid: 43,
                    parent_pid: 1,
                    nice: Some(0),
                    cores: 1.0,
                    user_cores: 1.0,
                    detail_unreadable: vec!["argv: permission denied".into()],
                    ..Default::default()
                },
            ],
        },
    );
    let rendered = render_executor(&executor);
    assert!(
        rendered.contains("`codex` (pid 42, parent 10, nice 5, QoS background): 3.0 cores"),
        "{rendered}"
    );
    assert!(
        rendered.contains("; runner descendant; argv `codex app-server`"),
        "{rendered}"
    );
    assert!(
        rendered.contains("unreadable: argv: permission denied"),
        "{rendered}"
    );
    assert!(rendered.contains("scheduling below-normal"), "{rendered}");
    assert!(rendered.find("`codex` (pid").unwrap() < rendered.find("`stranger` (pid").unwrap());
    let brake = rendered
        .lines()
        .find(|line| line.contains("CPU brake:"))
        .unwrap();
    assert!(brake.contains("pid 42"), "{brake}");
    executor.health.machine.outside_cpu = Measurement {
        measured_at_unix_ms: CAPTURED_AT,
        reading: MeasurementReading::Unavailable {
            reason: MeasurementGap::PermissionDenied,
            detail: Some("process snapshot refused".into()),
        },
    };
    let rendered = render_executor(&executor);
    assert!(rendered.contains("CPU outside Cairn's accounting: unreadable: permission denied (process snapshot refused)"), "{rendered}");
}

#[test]
fn an_unavailable_reading_renders_its_named_gap_and_never_a_zero() {
    let mut executor = inspection("bglab-ub", false);
    executor.health.machine.cpu = Measurement {
        measured_at_unix_ms: CAPTURED_AT,
        reading: MeasurementReading::Unavailable {
            reason: MeasurementGap::UnsupportedPlatform,
            detail: None,
        },
    };
    executor.health.machine.memory = Measurement {
        measured_at_unix_ms: CAPTURED_AT,
        reading: MeasurementReading::Unavailable {
            reason: MeasurementGap::SamplingFailed,
            detail: Some("sysinfo refresh returned no rows".into()),
        },
    };
    let rendered = render_executor(&executor);
    assert!(
        rendered
            .contains("Memory: unavailable: sampling failed (sysinfo refresh returned no rows)"),
        "{rendered}"
    );
}

#[test]
fn the_last_refresh_pass_renders_its_slow_phases_and_their_pool_state_waits() {
    use cairn_common::executor_protocol::{
        LivenessRefreshPhase, LivenessRefreshPhaseTiming, LivenessRefreshTimings,
    };
    let mut executor = inspection("bbs", false);
    let timing = |phase, elapsed_ms, pool_state_wait_ms| LivenessRefreshPhaseTiming {
        phase,
        elapsed_ms,
        pool_state_wait_ms,
    };
    executor.health.advertisement.last_refresh = Some(LivenessRefreshTimings {
        pass_started_unix_ms: CAPTURED_AT - 100_000,
        pass_ms: 88_192,
        phases: vec![
            timing(LivenessRefreshPhase::ExpireResidencies, 30_001, None),
            timing(LivenessRefreshPhase::EvictIdleManifests, 2, None),
            timing(LivenessRefreshPhase::Snapshot, 40, Some(38)),
            timing(LivenessRefreshPhase::SubstrateReport, 58_190, Some(58_100)),
            timing(LivenessRefreshPhase::WarmRoots, 1, None),
        ],
        runtime_blocking: vec![cairn_common::executor_protocol::RuntimeBlockingSite {
            what: "take pool state".into(),
            location: "cairn-exec/src/lib.rs:14789:32".into(),
            count: 3,
        }],
    });
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "- Blocking work on runtime threads: take pool state at cairn-exec/src/lib.rs:14789:32 ×3\n"
            ),
            "{rendered}"
        );
}

fn reach_specimen() -> ReachHistory {
    use cairn_common::executor_protocol::{ReachReport, RecordedReachReport};
    ReachHistory {
        latest: RecordedReachReport {
            received_at_unix_ms: CAPTURED_AT - 60_000,
            source: ReachReportSource::Attach,
            report: ReachReport {
                candidates: vec![
                    ReachCandidateReport {
                        endpoint: "wss://10.10.10.51:3846/api/executor".into(),
                        resolved_addresses: vec!["10.10.10.51:3846".into()],
                        outcome: ReachCandidateOutcome::Connected,
                        latency_ms: Some(1),
                        bound_ms: Some(10_000),
                        won: true,
                        pinned: true,
                        detail: String::new(),
                    },
                    ReachCandidateReport {
                        endpoint: "wss://bbl.tigon-trout.ts.net:3846/api/executor".into(),
                        resolved_addresses: vec!["100.75.184.96:3846".into()],
                        outcome: ReachCandidateOutcome::TimedOut,
                        latency_ms: Some(10_000),
                        bound_ms: Some(10_000),
                        won: false,
                        pinned: false,
                        detail: String::new(),
                    },
                ],
            },
            legacy_bootstrap_verdicts: Vec::new(),
        },
        answered_endpoints: vec!["wss://10.10.10.51:3846/api/executor".into()],
    }
}

#[test]
fn reach_renders_the_winner_and_failed_alternative_beside_the_path() {
    let mut executor = inspection("bginf-sp2", false);
    executor.reach_history = Some(reach_specimen());
    let rendered = render_executor(&executor);
    assert!(
        rendered.contains("10.10.10.51:3846 = 10.10.10.51:3846 (direct, connected, 1 ms, won)"),
        "{rendered}"
    );
    assert!(rendered.contains("bbl.tigon-trout.ts.net:3846 = 100.75.184.96:3846 (tailnet, connection or handshake did not complete within 10 s"), "{rendered}");
}

#[test]
fn a_remote_link_names_its_path() {
    use cairn_common::executor_protocol::ExecutorLinkPath;
    let mut executor = inspection("bbs", false);
    executor.link_path = Some(ExecutorLinkPath {
        executor: "100.99.188.99:51234".parse().unwrap(),
        runner: "100.75.184.96:3846".parse().unwrap(),
    });
    assert!(
        render_executor(&executor)
            .contains("- Path: tailnet (100.99.188.99 → 100.75.184.96:3846)\n"),
        "{}",
        render_executor(&executor)
    );
}

fn gpu(
    model: &str,
    uuid: Option<&str>,
    cores: Option<u32>,
    memory: GpuMemory,
    utilization_millis: MeasurementReading<u32>,
) -> GpuDevice {
    use cairn_common::executor_protocol::GpuVendor;
    GpuDevice {
        index: 0,
        vendor: if model.starts_with("Apple") {
            GpuVendor::Apple
        } else if model.starts_with("AMD") {
            GpuVendor::Amd
        } else {
            GpuVendor::Nvidia
        },
        model: model.into(),
        uuid: uuid.map(Into::into),
        cores,
        memory: MeasurementReading::Measured { value: memory },
        utilization_millis,
    }
}

fn host_pool() -> MeasurementReading<UnifiedPool> {
    MeasurementReading::Measured {
        value: UnifiedPool::HostMemory,
    }
}

fn gb10_with_pool(pool: MeasurementReading<UnifiedPool>) -> GpuDevice {
    gpu(
        "NVIDIA GB10",
        Some("GPU-cd34"),
        None,
        GpuMemory::Unified {
            gpu_allocated_bytes: MeasurementReading::Measured {
                value: 107_632_132_096,
            },
            source: UnifiedAllocationSource::NvmlComputeProcesses,
            pool,
            apertures: None,
            wired_limit_bytes: None,
        },
        MeasurementReading::Measured { value: 350 },
    )
}

fn gb10() -> GpuDevice {
    gb10_with_pool(host_pool())
}

fn roce(device: &str, active: bool, netdev: Option<&str>, addresses: &[&str]) -> Interconnect {
    Interconnect {
        kind: cairn_common::executor_protocol::InterconnectKind::Roce,
        device: device.into(),
        port: 1,
        active,
        rate_gbps: 200,
        netdev: netdev.map(Into::into),
        addresses: addresses
            .iter()
            .map(|address| address.to_string())
            .collect(),
    }
}

fn spark_inspection(name: &str, host: u8) -> ExecutorInspection {
    let mut executor = inspection(name, false);
    measured(&mut executor);
    executor.health.host.gpus = Measurement::measured(CAPTURED_AT - 2_000, vec![gb10()]);
    executor.health.host.interconnects = Measurement::measured(
        CAPTURED_AT - 2_000,
        vec![
            roce(
                "rocep1s0f0",
                true,
                Some("enp1s0f0np0"),
                &[&format!("10.0.3.{host}/24")],
            ),
            roce(
                "rocep1s0f1",
                true,
                Some("enp1s0f1np1"),
                &[&format!("10.0.1.{host}/24")],
            ),
        ],
    );
    executor
}

#[test]
fn interconnects_render_each_port_or_the_gap() {
    let mut executor = spark_inspection("bginf-sp1", 1);
    executor.health.host.interconnects = Measurement::measured(
        CAPTURED_AT - 2_000,
        vec![
            roce("rocep1s0f1", true, Some("enp1s0f1np1"), &["10.0.1.1/24"]),
            roce("roceP2p1s0f0", false, Some("enP2p1s0f0np0"), &[]),
            roce("mlx5_0", true, None, &[]),
        ],
    );
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "## Interconnects\n\
                 - rocep1s0f1 port 1 (RoCE): active, 200 Gb/s, enp1s0f1np1 10.0.1.1/24 (measured 2s ago)\n\
                 - roceP2p1s0f0 port 1 (RoCE): down, 200 Gb/s, enP2p1s0f0np0, no IPv4 address (measured 2s ago)\n\
                 - mlx5_0 port 1 (RoCE): active, 200 Gb/s, no network interface (measured 2s ago)\n"
            ),
            "{rendered}"
        );
}

#[test]
fn a_node_profile_never_reads_as_protection_agent_commands_do_not_have() {
    use cairn_common::node_profile::{CommandIdentity, Measured, NodeStatus};

    let mut executor = inspection("halo", false);
    assert!(render_executor(&executor).contains("- Host profile: shared"));

    let mut node = NodeStatus {
        profile: Some(
            serde_json::from_value(serde_json::json!({
                "version": 1,
                "executor": {"account": "dev", "uid": 1000, "gid": 1000},
                "command": {"account": "cairn-cmd", "uid": 971, "gid": 970},
                "checkoutGroup": {"name": "cairn-checkout", "gid": 969}
            }))
            .unwrap(),
        ),
        profile_error: None,
        command_identity: CommandIdentity::Provisioned,
        commands_read_executor_credential: Measured::Yes,
        reflink: cairn_common::cow::CowSupport::Unsupported {
            filesystem: "ext4".into(),
            reason: "no reflink".into(),
        },
        report: Some(
            serde_json::from_value(serde_json::json!({
                "version": 1, "bootId": "now", "measuredAtUnixMs": 1,
                "egress": {"state": "enforced", "detail": "relay reached"},
                "privileges": [{"account": "dev", "sudo": "yes"}],
                "localSshReach": [
                    {"key": "old", "account": "root"},
                    {"key": "hop", "account": "cairn-publish", "holder": "cairn-cmd"}
                ]
            }))
            .unwrap(),
        ),
        report_error: None,
    };
    executor.health.advertisement.capabilities.node = Some(Box::new(node.clone()));
    let rendered = render_executor(&executor);
    for line in [
        "- Host profile: dedicated\n",
        "command account: cairn-cmd (UID 971), provisioned but NOT active",
        "Commands can read the executor's credential: yes\n",
        "reflink: unavailable (ext4)\n",
        "egress: fenced (relay reached); ordinary agent commands do not use this account yet",
        "dev: sudo yes; admin groups none\n",
        "  - SSH key old can log in to root on this machine\n",
        "  - cairn-cmd's SSH key hop can log in to cairn-publish on this machine\n",
    ] {
        assert!(rendered.contains(line), "{line:?} missing from {rendered}");
    }

    assert!(!rendered.contains("Resource isolation"), "{rendered}");
    node.profile.as_mut().unwrap().resource_isolation =
        Some(cairn_common::node_profile::ResourceIsolation {
            control_memory_min_bytes: 1 << 30,
            control_memory_low_bytes: 2 << 30,
            work_memory_high_bytes: 8 << 30,
            work_memory_max_bytes: 10 << 30,
            work_allowed_cpus: Some("2-5,8".into()),
            gpu_memory_reserve_gib: 3,
            work_tasks_max: 4096,
        });
    node.report
        .as_mut()
        .unwrap()
        .settings
        .push(cairn_common::node_profile::HostSetting {
            name: "cairn-work.slice MemoryMax".into(),
            applied: Measured::No,
            detail: "live limit is max".into(),
        });
    executor.health.advertisement.capabilities.node = Some(Box::new(node.clone()));
    let rendered = render_executor(&executor);
    for line in [
            "Resource isolation (configured):",
            "cairn-control.slice: MemoryMin 1.0 GiB, MemoryLow 2.0 GiB",
            "cairn-work.slice: MemoryHigh 8.0 GiB, MemoryMax 10.0 GiB, AllowedCPUs 2-5,8, TasksMax 4096; GPU memory reservation 3 GiB",
            "Host settings (root probe):\n    - cairn-work.slice MemoryMax: no (live limit is max)",
        ] {
            assert!(rendered.contains(line), "{line:?} missing from {rendered}");
        }

    node.command_identity = CommandIdentity::Active;
    node.commands_read_executor_credential = Measured::No;
    node.report = None;
    node.report_error = Some("the report is from an earlier boot".into());
    executor.health.advertisement.capabilities.node = Some(Box::new(node));
    let rendered = render_executor(&executor);
    assert!(rendered.contains("(UID 971), active\n"), "{rendered}");
    assert!(
        rendered.contains("unmeasured (the report is from an earlier boot)"),
        "{rendered}"
    );
    assert!(!rendered.contains("fenced ("), "{rendered}");
    assert!(
        rendered.contains("Resource isolation (configured):"),
        "{rendered}"
    );
    assert!(
        !rendered.contains("Host settings (root probe):"),
        "{rendered}"
    );
}

#[test]
fn gpus_render_discrete_and_unified_memory_per_device() {
    let mut executor = inspection("bbs", false);
    measured(&mut executor);
    executor.health.host.gpus = Measurement::measured(
        CAPTURED_AT - 2_000,
        vec![gpu(
            "Apple M4 Pro",
            None,
            Some(16),
            GpuMemory::Unified {
                gpu_allocated_bytes: MeasurementReading::Measured { value: 172_130_304 },
                source: UnifiedAllocationSource::AppleDriverInUse,
                pool: host_pool(),
                apertures: None,
                wired_limit_bytes: None,
            },
            MeasurementReading::Unavailable {
                reason: MeasurementGap::SamplingFailed,
                detail: Some("PerformanceStatistics has no \"Device Utilization %\"".into()),
            },
        )],
    );
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "- GPU 0 Apple M4 Pro (16 cores): unified memory, one pool with system memory: 8.0 GiB available of 64.0 GiB, the Memory reading above, not a second number; GPU driver in use 164.2 MiB; utilisation unavailable: sampling failed (PerformanceStatistics has no \"Device Utilization %\") (measured 2s ago)\n"
            ),
            "{rendered}"
        );
}

#[test]
fn a_cgroup_limited_executor_does_not_present_its_limit_as_the_gpu_pool() {
    let mut executor = inspection("spark", false);
    let limit_bytes = 32 * 1024 * 1024 * 1024;
    executor.health.machine.memory = Measurement::measured(
        CAPTURED_AT - 2_000,
        MachineMemory {
            total_bytes: limit_bytes,
            available_bytes: 4 * 1024 * 1024 * 1024,
        },
    );
    executor.health.host.gpus = Measurement::measured(
        CAPTURED_AT - 2_000,
        vec![gb10_with_pool(MeasurementReading::Measured {
            value: UnifiedPool::CgroupLimited { limit_bytes },
        })],
    );
    executor.health.host.gpus = Measurement::measured(
        CAPTURED_AT - 2_000,
        vec![gb10_with_pool(MeasurementReading::Unavailable {
            reason: MeasurementGap::SamplingFailed,
            detail: Some("the system memory probe returned no reading".into()),
        })],
    );
    assert!(
            render_executor(&executor).contains(
                "one pool with system memory: pool unavailable: sampling failed (the system memory probe returned no reading); GPU-allocated"
            ),
            "{}",
            render_executor(&executor)
        );
}

#[test]
fn gpu_gaps_render_unmeasured_and_an_empty_list_renders_as_none_found() {
    let mut executor = inspection("bgsrv-ub", false);
    executor.health.host.gpus = Measurement::unavailable_with(
        CAPTURED_AT - 1_000,
        MeasurementGap::UnsupportedPlatform,
        "NVML not loadable: libnvidia-ml.so.1: cannot open shared object file",
    );
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "## GPU\n- UNMEASURED: this platform has no reading (NVML not loadable: libnvidia-ml.so.1: cannot open shared object file)\n"
            ),
            "{rendered}"
        );
}

#[test]
fn neither_representation_leaks_an_opaque_identity() {
    let mut executor = inspection("bglab-ub", false);
    measured(&mut executor);
    executor.occupancy.resident_occupancy = Some(ResidentOccupancyEvidence {
        process_count: 2,
        reservation: ResourceReservation::default(),
    });
    for rendered in [
        render_executor(&executor),
        render_executors(
            std::slice::from_ref(&executor),
            &[],
            &[],
            None,
            CAPTURED_AT,
            false,
            &Default::default(),
        ),
    ] {
        assert!(!rendered.contains("executor-7b21ce"), "{rendered}");
        assert!(!rendered.contains("device-9f3c1a"), "{rendered}");
        assert!(!rendered.contains("/Users/"), "{rendered}");
        assert!(!rendered.contains("credential"), "{rendered}");
    }
    assert!(render_executor(&executor).contains("Resident processes: 2"));
}

#[test]
fn an_evicted_environment_names_its_holder_and_the_reason() {
    let mut executor = inspection("bglab-mac", false);
    executor.health.evicted_cells = vec![EvictedCellReport {
        project_id: "cairn".into(),
        cell_id: "slot-42".into(),
        holder: "job:wedged".into(),
        reason:
            "checkout stands on commit fc46de87, which this machine's object store cannot supply"
                .into(),
        evicted_at_unix_ms: CAPTURED_AT - 60_000,
        retirement_failed: false,
    }];
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "- slot-42 (job:wedged, 1m ago): checkout stands on commit fc46de87, which this machine's object store cannot supply"
            ),
            "{rendered}"
        );
}

#[test]
fn an_unadopted_cell_names_its_slot_holder_and_error() {
    use cairn_common::executor_protocol::UnadoptedCellReport;
    let mut executor = inspection("bgsrv-win", false);
    executor.health.unadopted_cells = vec![
        UnadoptedCellReport {
            stage: UnadoptedStage::Adoption,
            project_id: "cairn".into(),
            cell_id: Some("slot-1".into()),
            path: r"C:\cairn\build-slots\cairn\.authority\slot-1".into(),
            holder: "job:held".into(),
            lock_holder: Some("pid 4242 (this executor)".into()),
            error: "quarantine cell slot-1's authority: Access is denied. (os error 5)".into(),
            recorded_at_unix_ms: CAPTURED_AT - 60_000,
        },
        UnadoptedCellReport {
            stage: UnadoptedStage::Migration,
            project_id: "other".into(),
            cell_id: None,
            path: "/cairn/build-slots/OTHER".into(),
            holder: String::new(),
            lock_holder: None,
            error: "ambiguous project cell inventory".into(),
            recorded_at_unix_ms: CAPTURED_AT - 60_000,
        },
        UnadoptedCellReport {
            stage: UnadoptedStage::Inventory,
            project_id: String::new(),
            cell_id: None,
            path: "/cairn/build-slots".into(),
            holder: String::new(),
            lock_holder: None,
            error: "list the cell inventory /cairn/build-slots: Permission denied (os error 13)"
                .into(),
            recorded_at_unix_ms: CAPTURED_AT - 60_000,
        },
    ];
    executor.health.unadopted_cells.push(UnadoptedCellReport {
        stage: UnadoptedStage::Unknown,
        project_id: "cairn".into(),
        cell_id: None,
        path: "/cairn/build-slots/LATER".into(),
        holder: String::new(),
        lock_holder: None,
        error: "a stage from a newer executor".into(),
        recorded_at_unix_ms: CAPTURED_AT - 60_000,
    });
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains(
                "- /cairn/build-slots/LATER (not adopted; stage unknown to this runner) (cairn, 1m ago): a stage from a newer executor"
            ),
            "{rendered}"
        );
    assert!(
            rendered.contains(
                "- cell inventory /cairn/build-slots (cannot be listed; no project's cells are adopted until it can be) (1m ago): list the cell inventory /cairn/build-slots: Permission denied (os error 13)"
            ),
            "{rendered}"
        );
    assert!(
            rendered.contains(
                "- slot-1 (cairn, job:held, lock held last by pid 4242 (this executor), 1m ago): quarantine cell slot-1's authority: Access is denied. (os error 5)"
            ),
            "{rendered}"
        );
    assert!(
            rendered.contains(
                "- project root /cairn/build-slots/OTHER (not migrated; its cells are adopted where they stand, and no new cell is provisioned for the project until it migrates) (other, 1m ago): ambiguous project cell inventory"
            ),
            "{rendered}"
        );
}

#[test]
fn quarantines_render_by_cause_and_a_repository_fault_as_the_machines() {
    use cairn_common::executor_protocol::{
        QuarantineCauseReport, QuarantineCensus, RepositoryFaultReport,
    };
    let mut executor = inspection("bbs", false);
    executor.captured_at_unix_ms = 10 * 3_600_000;
    let at = executor.captured_at_unix_ms;
    let reason =
        "switch idle pool slot: fatal: bad object refs/cairn/rescued/slot-100/1792385741831";
    executor.health.quarantines = Some(QuarantineCensus {
        counted_at_unix_ms: at - 120_000,
        records: 300,
        trees: 298,
        causes: vec![QuarantineCauseReport {
            cause: "switch idle pool slot: fatal: bad object refs/cairn/rescued/slot-…/…".into(),
            count: 288,
            newest_at_unix_ms: at - 3_600_000,
            newest_cell_id: "slot-595".into(),
            newest_project_id: "cairn".into(),
            newest_reason: reason.into(),
        }],
    });
    executor.health.repository_faults = vec![RepositoryFaultReport {
            repository: "/home/bleu/.cairn-exec/managed-objects/e2e0/repository.git".into(),
            fault: "shared repository is faulty: 1 refs name objects it does not hold (refs/heads/foreign -> 0001)".into(),
            cell_id: Some("slot-601".into()),
            observed_at_unix_ms: at - 60_000,
        }];
    let rendered = render_executor(&executor);
    for expected in [
            "- 288 × switch idle pool slot: fatal: bad object refs/cairn/rescued/slot-…/…: newest 1h ago (slot-595)",
            "refs/heads/foreign",
        ] {
            assert!(
                rendered.contains(expected),
                "missing {expected:?}:\n{rendered}"
            );
        }

    executor.health.removed_cairn_refs =
        vec![cairn_common::executor_protocol::RemovedCairnRefReport {
            repository: "/home/dev/.cairn-exec/managed-objects/e2e0/repository.git".into(),
            reference: "refs/cairn/rescued/slot-14/1795165158818".into(),
            defect: "holds no object id (an empty file)".into(),
            cell_id: Some("slot-168".into()),
            removed_at_unix_ms: at - 600_000,
        }];
    let rendered = render_executor(&executor);
    #[allow(clippy::single_element_loop)]
        for expected in [
            "- `refs/cairn/rescued/slot-14/1795165158818` in `/home/dev/.cairn-exec/managed-objects/e2e0/repository.git`: holds no object id (an empty file) (met by a claim on slot-168, 10m ago)",
        ] {
            assert!(
                rendered.contains(expected),
                "missing {expected:?}:\n{rendered}"
            );
        }

    let mut report = serde_json::to_value(&executor.health).unwrap();
    let object = report.as_object_mut().unwrap();
    object.remove("quarantines");
    object.remove("repositoryFaults");
    let decoded: cairn_common::executor_protocol::ExecutorHealthSnapshot =
        serde_json::from_value(report).unwrap();
    assert!(decoded.quarantines.is_none() && decoded.repository_faults.is_empty());
}

#[test]
fn a_slot_declined_at_claim_names_its_lock_and_stays_in_the_pool() {
    let mut executor = inspection("bglab-mac", false);
    executor.health.busy_declined_cells =
        vec![cairn_common::executor_protocol::BusyDeclinedCellReport {
            project_id: "cairn".into(),
            cell_id: "slot-42".into(),
            consecutive_declines: 5,
            first_declined_at_unix_ms: CAPTURED_AT - 240_000,
            last_declined_at_unix_ms: CAPTURED_AT - 10_000,
            lock_path: Some("/r/.git/worktrees/slot-42/index.lock".into()),
            lock_age_ms: Some(252_000),
            holder: Some("812 git".into()),
            diagnostic:
                "claim found live Git lock /r/.git/worktrees/slot-42/index.lock (held by 812 git)"
                    .into(),
        }];
    let rendered = render_executor(&executor);
    let line = rendered
        .lines()
        .find(|line| line.starts_with("- slot-42 (cairn)"))
        .unwrap_or_else(|| panic!("{rendered}"));
    assert!(
        line.contains("Git lock /r/.git/worktrees/slot-42/index.lock"),
        "{line}"
    );
    assert!(line.contains("held by 812 git"), "{line}");

    let declined = &mut executor.health.busy_declined_cells[0];
    declined.holder = None;

    let declined = &mut executor.health.busy_declined_cells[0];
    declined.lock_path = None;
    declined.lock_age_ms = None;
    declined.diagnostic =
        "switch idle pool slot: The lock for the packed-ref file could not be obtained".into();
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains("the first 4m ago; switch idle pool slot: The lock for the packed-ref file could not be obtained."),
            "{rendered}"
        );
}

#[test]
fn a_report_without_declined_slots_decodes_to_none() {
    let mut report =
        serde_json::to_value(cairn_common::executor_protocol::ExecutorSubstrateReport::default())
            .unwrap();
    assert!(
        report.get("busyDeclinedCells").is_none(),
        "an empty list is not sent"
    );
    report.as_object_mut().unwrap().remove("busyDeclinedCells");
    let decoded: cairn_common::executor_protocol::ExecutorSubstrateReport =
        serde_json::from_value(report).unwrap();
    assert!(decoded.busy_declined_cells.is_empty());
}

#[test]
fn a_stopped_command_names_its_cause_and_its_survivors() {
    let mut executor = inspection("bglab-mac", false);
    executor.health.stopped_commands =
        vec![cairn_common::executor_protocol::StoppedCommandReport {
            request_id: "req-1".into(),
            header: "rust-tests".into(),
            cause: cairn_common::executor_protocol::CommandStop::Silent {
                quiet_ms: 900_000,
                last_output_unix_ms: None,
                cpu_ms_in_window: Some(40),
                storage_io_bytes_in_window: Some(3 << 20),
                tree: vec![cairn_common::executor_protocol::StoppedProcess {
                    pid: 4133,
                    state: Some("D".into()),
                    wchan: Some("folio_wait_bit_common".into()),
                    cpu_ms: Some(2_100),
                    storage_io_bytes: Some(340 << 20),
                    command: Some("rust-lld -flavor gnu".into()),
                }],
            },
            stopped_at_unix_ms: CAPTURED_AT - 120_000,
            signalled_groups: vec![4120, 4133],
            surviving_pids: vec![4133],
        }];
    let rendered = render_executor(&executor);
    assert!(
            rendered.contains("(1 waiting on storage): pid 4133 D in folio_wait_bit_common `rust-lld -flavor gnu` (2100ms CPU, 340 MiB storage I/O)"),
            "{rendered}"
        );
    assert!(rendered.contains("STILL RUNNING: pids 4133"), "{rendered}");
}

#[test]
fn an_out_of_memory_kill_is_a_line_on_the_page() {
    use cairn_common::executor_protocol::{LiveUsageSubject, MemoryRecord, OomKillReport};
    let record = MemoryRecord {
        standing_bytes: Some(2_900_000_000),
        standing_window_ms: 3_600_000,
        oom_kills: vec![OomKillReport {
            victim_unidentified: false,
            killed_at_unix_ms: CAPTURED_AT - 120_000,
            pid: 2_597_426,
            process_name: Some("rustc".into()),
            footprint_bytes: Some(10_583_000_000),
            owner: Some(LiveUsageSubject::Resident {
                cell_id: "slot-126".into(),
                process_key: "diagnostic-tests".into(),
                generation: 1,
            }),
            project_id: None,
            command_class: None,
        }],
        unattributed_kills: 2,
        cgroup_oom_kills: Some(3),
        machine_oom_kills: Some(46),
        attribution: Some("oom_score".into()),
    };
    let rendered = render_oom_kills(&record, CAPTURED_AT, &[], None);
    assert!(
        rendered.contains(
            "- 2m ago: rustc (pid 2597426) at 9.9 GiB, resident diagnostic-tests in slot-126"
        ),
        "{rendered}"
    );
    let old = MemoryRecord {
        oom_kills: vec![OomKillReport {
            killed_at_unix_ms: 0,
            ..record.oom_kills[0].clone()
        }],
        ..record
    };
    assert!(
        !render_oom_kills(&old, CAPTURED_AT + OOM_KILLS_SHOWN_MS, &[], None).contains("rustc"),
        "a kill older than a day is counted, not listed"
    );
}

#[tokio::test]
async fn the_kill_section_tallies_seven_days_of_suite_kill_records_by_cause() {
    use cairn_common::executor_protocol::MemoryRecord;
    const HOUR: u64 = 60 * 60 * 1_000;
    const NOW: u64 = 30 * 24 * HOUR;
    let db = cairn_core_base::storage::migrated_test_db("executors_recorded_kills.db").await;
    let executor = inspection("bbs", false);
    let here = cairn_fleet::health_snapshot::evidence_context(&executor);
    let unit = r#"{"pid":7,"victimResidentBytes":17500000000,"killedAtUnixMs":1,"boundBytes":49660000000,"cause":"executorCgroup"}"#;
    let unknown = r#"{"pid":8,"victimResidentBytes":null,"killedAtUnixMs":2,"boundBytes":null,"cause":"unknown"}"#;
    let other_class = "other-device:other-executor".to_string();
    let rows: [(&str, &str, &String, &String, u64, &str); 8] = [
        ("suite", "rust-tests", &here[0], &here[3], NOW - HOUR, unit),
        (
            "suite",
            "rust-tests",
            &here[0],
            &here[3],
            NOW - 2 * HOUR,
            unknown,
        ),
        (
            "suite",
            "workspace-compile",
            &here[0],
            &here[3],
            NOW - 72 * HOUR,
            "not json",
        ),
        (
            "suite",
            "rust-tests",
            &here[0],
            &here[3],
            NOW - 8 * 24 * HOUR,
            unit,
        ),
        (
            "suite",
            "rust-tests",
            &other_class,
            &here[3],
            NOW - HOUR,
            unit,
        ),
        (
            "suite",
            "rust-tests",
            &here[0],
            &"rust".to_string(),
            NOW - HOUR,
            unit,
        ),
        (
            "command",
            "1:check:rust",
            &here[0],
            &here[3],
            NOW - HOUR,
            unit,
        ),
        ("suite", "rust-tests", &here[0], &here[3], NOW + 1, unit),
    ];
    for (scope_kind, scope_key, class, toolchains, at, json) in rows {
        db.execute(
                format!(
                    "INSERT INTO memory_kill_events (scope_kind, scope_key, executor_class, os, arch, toolchain_fingerprint, killed_at_unix_ms, event_json)
                     VALUES ('{scope_kind}', ?1, ?2, 'linux', 'x86_64', ?3, ?4, ?5)"
                ),
                (
                    scope_key.to_string(),
                    class.clone(),
                    toolchains.clone(),
                    at as i64,
                    json.to_string(),
                ),
            )
            .await
            .unwrap();
    }
    let recorded = recorded_suite_kills(&db, &executor, NOW).await;
    let tallies = recorded.as_ref().unwrap();
    assert_eq!(
        tallies
            .iter()
            .map(|tally| (tally.suite.as_str(), tally.records))
            .collect::<Vec<_>>(),
        [("rust-tests", 2), ("workspace-compile", 1)]
    );

    let failed = render_oom_kills(
        &MemoryRecord::default(),
        NOW,
        &[],
        Some(&Err("no such table".into())),
    );
    assert!(
        failed.contains("in the last 7 days: unreadable (no such table)\n"),
        "a failed read is a gap, never a zero: {failed}"
    );
}

#[test]
fn orphan_census_names_unmeasured_empty_failed_and_unresolved_passes() {
    use cairn_common::executor_protocol::{CellOrphanCensusReport, CellOrphanProcess};
    let mut executor = inspection("local", true);
    executor.health.command_processes.resident_settlement =
        Some(cairn_common::executor_protocol::ResidentSettlementHealth {
            held_count: 3,
            settling_count: 1,
            settling: vec![cairn_common::executor_protocol::ResidentSettlementEntry {
                pid: 77,
                slot: "slot-4".into(),
                process_key: "dev".into(),
                age_ms: 12_000,
                parked: true,
                callback_blocked_ms: Some(11_000),
                failure: None,
            }],
        });
    let settling = render_executor(&executor);
    #[allow(clippy::single_element_loop)]
    for detail in
        ["PID 77 `dev` in slot-4: parked (supervisor ended first); persistence callback blocked"]
    {
        assert!(settling.contains(detail), "{detail}: {settling}");
    }
    executor.health.command_processes.decisions = Some(std::collections::BTreeMap::from([(
        cairn_common::executor_protocol::ProcessDecisionRule::TreeSurvivor,
        cairn_common::executor_protocol::ProcessDecisionCounts {
            certified: 2,
            unknown: 3,
            held: 4,
        },
    )]));
    let mut report = CellOrphanCensusReport::bounded(1234, 2, Vec::new());
    executor.health.command_processes.orphan_census = Some(report.clone());
    report.error = Some("enumeration denied".into());
    executor.health.command_processes.orphan_census = Some(report);
    assert!(render_executor(&executor).contains("incomplete/failed: enumeration denied"));
    let entry = CellOrphanProcess {
        pid: 42,
        start_token: "kernel-123".into(),
        command: "cairn-orch run".into(),
        executable: Some("/bin/cairn-orch".into()),
        slot: "slot-149".into(),
        path: "/cells/slot-149.discard".into(),
        age_ms: Some(9000),
        reason: "start identity unverifiable".into(),
    };
    let mut report = CellOrphanCensusReport::bounded(2345, 0, vec![entry.clone()]);
    report.unresolved_count = 40;
    executor.health.command_processes.orphan_census = Some(report);
    let unresolved = render_executor(&executor);
    for detail in [
        "PID 42: cairn-orch run",
        "executable /bin/cairn-orch",
        "slot slot-149 (/cells/slot-149.discard)",
        "start token kernel-123",
        "why: start identity unverifiable",
    ] {
        assert!(unresolved.contains(detail), "{detail}: {unresolved}");
    }
}

#[test]
fn a_placement_record_names_the_machine_the_evidence_and_the_passed_over() {
    let mut executor = inspection("bglab-ub", false);
    executor.recent_placements = vec![sample_placement("check-cadence-7", "bglab-ub")];
    placement_record_assertions(executor);
}

fn owned_drain_view_fixture() -> cairn_common::executor_protocol::ExecutorDrainState {
    let attributed = |owner, reason: &str, generation| {
        serde_json::json!({
            "owner": owner, "reason": reason, "generation": generation,
            "provenance": {"kind":"attributed", "imposed_by":{"kind":"human","issuer":"local","subject":"operator","organization":null}, "imposed_at_unix_ms":1000}
        })
    };
    let records = vec![
        attributed(
            serde_json::json!({"kind":"operator"}),
            "no reason supplied",
            2,
        ),
        attributed(
            serde_json::json!({"kind":"thread","thread_id":"execution"}),
            "capacity investigation",
            3,
        ),
        attributed(
            serde_json::json!({"kind":"runtime","context":{"kind":"self_update","operationId":"op1","turnId":"turn1","runnerBootId":"boot1","admissionEffect":"refuse_new_environments"}}),
            "updating",
            4,
        ),
        serde_json::json!({"owner":{"kind":"legacy"},"reason":"imposed before ownership was recorded","generation":1,"provenance":{"kind":"legacy_unknown"}}),
    ];
    for record in &records {
        let config: cairn_config::drain::DrainRecord =
            serde_json::from_value(record.clone()).unwrap();
        let view: cairn_common::executor_protocol::ExecutorDrainRecord =
            serde_json::from_value(serde_json::to_value(config).unwrap()).unwrap();
        assert_eq!(serde_json::to_value(view).unwrap(), *record);
    }
    serde_json::from_value(serde_json::json!({
            "drainKey":"stable-executor","machineRevision":4,
            "records":records,"effectiveRefusal":true,
            "blockers":[{"owner":"runtime:self_update","reason":"updating","refs":["cairn://p/cairn/6226"],"generation":4,"incarnation":"boot1","estimate":"unknown"}],
            "removalFences":[{"owner":"removal","reason":"checking occupancy","generation":7,"incarnation":"fence1"}]
        })).unwrap()
}

#[test]
fn owned_drains_render_attached_and_detached_without_invented_legacy_attribution() {
    let mut executor = inspection("renamed-attached", false);
    executor.drain_state = owned_drain_view_fixture();
    executor.health.identity.executor_id = "stable-executor".into();
    executor.health.drain_mode = false;
    let mut remote = enrolled(
        "renamed-detached",
        RemoteLinkState::Absent {
            last_beat_unix_ms: None,
            last_reason: String::new(),
        },
    );
    remote.executor_id = "stable-executor".into();
    remote.drain_state = executor.drain_state.clone();
    let collection = render_executors(
        std::slice::from_ref(&executor),
        std::slice::from_ref(&remote),
        &[],
        None,
        CAPTURED_AT,
        false,
        &Default::default(),
    );
    assert_eq!(collection.matches("reason: no reason supplied").count(), 2);
    for rendered in [
        render_executor(&executor),
        render_enrolled_remote(&remote, CAPTURED_AT, None),
    ] {
        let line = rendered
            .lines()
            .find(|line| line.starts_with("- Draining:"))
            .unwrap();
        assert!(
            line.contains("updating") && line.contains("cairn://p/cairn/6226"),
            "{line}"
        );
    }

    for rendered in [
        render_executor(&executor),
        render_enrolled_remote(&remote, CAPTURED_AT, None),
        collection,
    ] {
        assert!(!rendered.contains("stable-executor"), "{rendered}");
        assert!(
            rendered.contains("Drain owner: operator; reason: no reason supplied; generation: 2"),
            "{rendered}"
        );
        assert!(
            rendered.contains("Drain owner: thread execution"),
            "{rendered}"
        );
        assert!(rendered.contains("boot1"), "{rendered}");
        assert!(rendered.contains("Removal fence: removal; reason: checking occupancy; generation: 7; incarnation: fence1"), "{rendered}");
        let legacy = rendered
            .lines()
            .find(|line| line.contains("Drain owner: legacy"))
            .unwrap();
        assert!(!legacy.contains("1000"), "{legacy}");
    }
}

#[test]
fn owned_drain_initialization_failure_is_visible_even_with_an_empty_fleet() {
    let mut rendered =
        render_executors(&[], &[], &[], None, CAPTURED_AT, false, &Default::default());
    rendered.push_str(&render_drain_initialization(Some(
        "unsupported drain schema",
    )));
    assert!(rendered.contains("unsupported drain schema"));
}

#[test]
fn owned_drain_blockers_survive_placement_diagnostic_rendering() {
    let mut decision = sample_placement("batch-owned-drain", "bglab-ub");
    decision.rejected[0].reason = PlacementRejectionReason::Drained;
    decision.rejected[0].drain_blockers = owned_drain_view_fixture().blockers;
    decision.rejected[0].unreadable_memory.push(
        cairn_common::executor_protocol::MemoryEvidenceFailure {
            query: "suite_evidence".into(),
            error_class: "schema".into(),
            error: "no such column: job_census_samples".into(),
        },
    );
    let mut out = String::new();
    render_placement_detail(&mut out, &decision, &[]);
    assert!(out.contains("runtime:self_update"), "{out}");
    assert!(
            out.contains("reason: updating (refs: cairn://p/cairn/6226); generation: 4; incarnation: boot1; estimate: unknown"),
            "{out}"
        );
    assert!(
        out.contains("memory evidence unreadable: suite_evidence (schema:"),
        "{out}"
    );
}

fn sample_placement(request_id: &str, executor_name: &str) -> PlacementDecision {
    use cairn_common::executor_protocol::{
        CpuPressure, MachineMeasurement, MachineMemory, MachineVolume, ObservationReuse,
        PlacementMobility, PlacementReadings, PlacementReason, PlacementRejection,
        PlacementRejectionReason, PlacementSelection, PlacementSyncCost, ReservationRationale,
        ResourceReservation, ResourceReservationSource,
    };
    PlacementDecision {
        request_id: request_id.into(),
        attempt_id: "a".into(),
        decided_at_unix_ms: CAPTURED_AT,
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
            executor_name: executor_name.into(),
            executor_id: "executor-7b21ce".into(),
            colocated: false,
            reason: PlacementReason::PredictedEarliestVerdict,
            tie_break: None,
            readings: PlacementReadings {
                cpu: Measurement::measured(
                    CAPTURED_AT - 2_000,
                    CpuPressure {
                        utilization: 0.03,
                        user: 0.02,
                        system: 0.01,
                        logical_cores: 16,
                        clusters: None,
                    },
                ),
                memory: Measurement::measured(
                    CAPTURED_AT - 2_000,
                    MachineMemory {
                        total_bytes: 64 * 1024 * 1024 * 1024,
                        available_bytes: 48 * 1024 * 1024 * 1024,
                    },
                ),
                volume: Measurement::measured(
                    CAPTURED_AT - 2_000,
                    MachineVolume {
                        total_inodes: None,
                        free_inodes: None,
                        total_bytes: 1024 * 1024 * 1024 * 1024,
                        free_bytes: 900 * 1024 * 1024 * 1024,
                    },
                ),
            },
            reservation: ResourceReservation {
                stated: None,
                memory_bytes: 2 * 1024 * 1024 * 1024,
                disk_growth_bytes: 4 * 1024 * 1024 * 1024,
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
                profile_context: "device:executor on linux/x86_64 with toolchains [rust]".into(),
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
            reason: PlacementRejectionReason::TelemetryGap {
                measurement: MachineMeasurement::Volume,
                gap: MeasurementGap::SamplingFailed,
            },
        }],
    }
}

fn placement_record_assertions(executor: ExecutorInspection) {
    let status = render_executor(&executor);
    assert!(!status.contains("check-cadence-7"), "{status}");

    let listed = render_placements(&executor);
    assert!(listed.contains("check-cadence-7"), "{listed}");

    let rendered = render_placement(&executor, "check-cadence-7", None);
    assert!(rendered.contains("check-cadence-7"), "{rendered}");
}

#[tokio::test]
async fn a_placement_past_the_recent_window_is_read_from_the_journal() {
    let db = cairn_core_base::storage::migrated_test_db("executors_journaled_placement.db").await;
    let executor = inspection("bglab-ub", false);
    let mut ours = sample_placement("req-old", "bglab-ub");
    ours.attempt_id = "attempt-1".into();
    let mut elsewhere = sample_placement("req-old", "bglab-mac");
    elsewhere.attempt_id = "attempt-2".into();
    if let PlacementOutcome::Selected(selection) = &mut elsewhere.outcome {
        selection.executor_id = "executor-other".into();
    }
    let decision = |decision: &PlacementDecision| {
        serde_json::json!({ "placementDecision": decision }).to_string()
    };
    let mut historical = serde_json::json!({ "placementDecision": ours });
    historical["placementDecision"]["policy"] = serde_json::json!({
        "profileName": "default",
        "workClass": "mergeQueue",
        "stance": "any",
        "maxPreferenceDelaySeconds": 0,
        "changedEarliestWinner": false,
        "constrainedByMobility": false
    });
    historical["placementDecision"]["rejected"][0]["reason"] = serde_json::json!({"kind": "roleExcluded", "role": "publishOnly", "workClass": "mergeQueue"});
    let rows = [
        (
            "entry-1",
            3_i64,
            CAPTURED_AT - 600_000,
            historical.to_string(),
        ),
        ("entry-2", 4, CAPTURED_AT - 60_000, decision(&elsewhere)),
        (
            "entry-2",
            5,
            CAPTURED_AT - 30_000,
            "{\"affinityKey\":\"k\"}".to_string(),
        ),
        (
            "entry-2",
            6,
            CAPTURED_AT - 10_000,
            "{\"placementDecision\":{}}".to_string(),
        ),
    ];
    for (entry, sequence, created_at, scoring) in rows {
        db.execute(
                "INSERT INTO execution_queue(
                     event_id, entry_id, sequence, runner_incarnation, request_id, attempt_id,
                     project_id, state, constraints_json, scoring_json, horizon_unix_ms, created_at)
                 VALUES (?1, ?2, ?3, 'runner', 'req-old', 'attempt', 'p', 'queued', '{}', ?4, 0, ?5)",
                (
                    format!("{entry}:{sequence}"),
                    entry,
                    sequence,
                    scoring,
                    created_at as i64,
                ),
            )
            .await
            .unwrap();
    }

    let rendered = read_placement(&db, &executor, "req-old", None).await;
    assert!(
        rendered.contains("read from entry `entry-1` sequence 3, recorded 10m ago"),
        "{rendered}"
    );
    assert!(
        rendered.contains("Attempt `attempt-1` of request `req-old`"),
        "the decision that named this machine, not the newer one: {rendered}"
    );
    assert!(
        rendered.contains("Passed over local: publishes only; this request is mergeQueue"),
        "{rendered}"
    );
    assert!(
        !rendered.contains("this request is reviewChecks"),
        "{rendered}"
    );
}

#[test]
fn an_unknown_name_is_refused_with_the_names_that_exist() {
    let executors = [inspection("bglab-ub", false), inspection("local", true)];
    let refusal = unknown_executor("bglab-win", &executors, &[]);
    assert!(refusal.contains("bglab-ub, local"), "{refusal}");
}

#[test]
fn a_refusal_names_the_enrolled_machines_too() {
    let refusal = unknown_executor(
        "typo",
        &[inspection("local", true)],
        &[enrolled(
            "bglab-ub",
            RemoteLinkState::Absent {
                last_beat_unix_ms: None,
                last_reason: String::new(),
            },
        )],
    );
    assert!(
        refusal.contains("Enrolled but not attached: bglab-ub"),
        "{refusal}"
    );
}

fn self_updating(phase: cairn_common::executor_protocol::SelfUpdatePhase) -> ExecutorInspection {
    let mut executor = inspection("bbs", false);
    executor.executor_build_id = Some("build-0759".into());
    executor.self_update = Some(cairn_common::executor_protocol::SelfUpdateStatus {
        target: "x86_64-unknown-linux-gnu".into(),
        runner_build_id: Some("build-1329".into()),
        phase,
    });
    executor
}

#[test]
fn the_page_names_the_served_build_and_the_rollout_state() {
    use cairn_common::executor_protocol::SelfUpdatePhase;

    let pending = self_updating(SelfUpdatePhase::Draining {
        in_flight: 3,
        since_unix_ms: CAPTURED_AT - 90_000,
        holds: vec![cairn_common::executor_protocol::DrainHold {
            label: "`bun run test:rust:tiered` for cairn/5456".into(),
            expected_done_unix_ms: Some(CAPTURED_AT + 9 * 60_000),
            deadline_unix_ms: CAPTURED_AT + 19 * 60_000,
            progressing: None,
        }],
        cycles: vec!["service `iMessage channel`".into()],
        waits_for_turn: false,
        updating: None,
        residents: Vec::new(),
        restart_expected_unix_ms: None,
    });
    let rendered = render_executor(&pending);
    assert!(
            rendered.contains(
                "- Self-update: draining for update: 3 in flight, the longest `bun run test:rust:tiered` for cairn/5456, ~9.0m left; new work goes elsewhere (since 1m ago); the restart cycles service `iMessage channel`\n"
            ),
            "{rendered}"
        );

    let rendered = render_executor(&self_updating(SelfUpdatePhase::Halted {
        cause: "bgsrv-mac's update to build-1329 failed: rollback deadline".into(),
    }));
    assert!(
        rendered.contains("- Self-update: update halted for build-1329: bgsrv-mac's update"),
        "{rendered}"
    );
}

#[test]
fn the_page_names_residents_their_bound_and_settlement_wait() {
    use cairn_common::executor_protocol::{
        describe_clock, ResidentHold, ResidentNotice, SelfUpdatePhase,
    };
    let ends = CAPTURED_AT + 5 * 60_000;
    let lab = |notice| ResidentHold {
        label: "terminal `lab` of cairn/6613".into(),
        ends_at_unix_ms: ends,
        notice,
    };
    let told = ResidentNotice::Told {
        at_unix_ms: CAPTURED_AT - 60_000,
    };

    let alone = render_executor(&self_updating(SelfUpdatePhase::Draining {
        in_flight: 0,
        since_unix_ms: CAPTURED_AT - 60_000,
        holds: Vec::new(),
        cycles: Vec::new(),
        waits_for_turn: true,
        updating: None,
        residents: vec![lab(told)],
        restart_expected_unix_ms: Some(ends),
    }));
    assert!(
            alone.contains(&format!(
                "- Self-update: draining for update: only residents remain (terminal `lab` of cairn/6613 ends with the restart, no earlier than {} (owner told at {})); restarts by {} (new work refused since 1m ago)\n",
                describe_clock(ends),
                describe_clock(CAPTURED_AT - 60_000),
                describe_clock(ends),
            )),
            "{alone}"
        );

    let since = CAPTURED_AT - 3 * 60_000;
    let blockers = vec![
        "request a/attempt-1".to_string(),
        "`cargo test` for cairn/6093".to_string(),
    ];
    let waiting = render_executor(&self_updating(SelfUpdatePhase::WaitingForSettlement {
        blockers: blockers.clone(),
        since_unix_ms: since,
        unsuccessful_drains: 2,
        refused_ms: 3_600_000,
    }));
    for label in blockers {
        assert!(waiting.contains(&label), "{waiting}");
    }
}
