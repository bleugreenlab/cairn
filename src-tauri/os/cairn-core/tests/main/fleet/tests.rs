use super::open_test_fleet;
use cairn_common::executor_protocol::{
    CellCommandClass, CellOutcome, CellRequest, CellResidency, CellUnavailableReason,
    ClaimedAttemptAccount, CommandResourceIdentity, DeclineReason, ExecutorAdvertisement,
    ExecutorMessage, ExecutorSelector, ExecutorSubstrateEvidence, ExecutorSubstrateReport,
    ExecutorSubstrateState, FleetSnapshot, GitObjectFormat, MachineMemory, MutationPolicy,
    ObjectTransferCoordinate, PersistentCellState, PlacementMobility, PlacementOutcome,
    PlacementRejectionReason, ProcessBatch, ProcessBatchExecution, ProcessBatchItem,
    ProcessSandboxMode, ProjectPlacementRequirements, PublishIsolationEvidence,
    PublishIsolationVerdict, RemoteConnectionPhase, RepositoryLocator, ResidencyAcquireRequest,
    ResidencyFailureKind, ResidencyFence, ResidencyHolder, ResidencyOperation, ResidencyResult,
    ResidencyRuntimeConfig, ResidentProcessEvent, ResidentProcessEventKind, ResourceReservation,
    RunnerCallback, RunnerCallbackResult, ScratchSyncEstimate, EXECUTOR_PROGRESS_FRESHNESS_MS,
    LOCAL_EXECUTOR_NAME, RESIDENCY_ACQUIRE_ATTEMPT_ID,
};
use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority, Measurement};
use cairn_config::fleet::{
    FleetConfig, MachineRole, RemoteExecutorConfig, RemotePlatform, COLOCATED_EXECUTOR_ID,
};
use cairn_core::internal::fleet::serialize_process_batch;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::runs::batches::types::{ResolvedRunBatch, RunSpec};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt, SearchIndex};
use cairn_fleet::callback_sink::{
    BatchLink, RunnerCallbackContext, RunnerContextEntry, RunnerContextExecutorBinding,
};
use cairn_fleet::check_declaration::PureVerdictBatchItem;
use cairn_fleet::coalescing::CancelOutcome;
use cairn_fleet::coalescing::CoalescedCellOutcome;
use cairn_fleet::connection::{candidate_rejection, selected_executor, ExecutorConnectionState};
use cairn_fleet::eligibility::{
    PlacementScope, ENVIRONMENT_LEASE_GRACE_MS, PROJECT_CONFIG_REFUSAL,
};
use cairn_fleet::enrollment::{ExecutorDisconnectOrigin, ExecutorHello};
use cairn_fleet::execution_lifetime::{
    residency_core_failure, CancelCause, ExecutedRequest, PendingLifetimeResult, PlacementStop,
};
use cairn_fleet::handle::{
    ColocatedFleetExt, CoreFleetExt, CoreFleetInternal2, DispatchFleetExt, DispatchFleetInternal,
    DrainProjectionFleetExt, HealthFleetExt, HealthFleetExt2, ListenerFleetExt,
    QueueTestingFleetExt, ResidencyRoutesFleetExt, ResidencyRoutesFleetInternal,
    ResidencyRoutesFleetInternal2, TestingFleetExt,
};
use cairn_fleet::management;
use cairn_fleet::placement_facts::judge_process_evidence;
use cairn_fleet::placement_state::{
    CheckCandidateStatus, CheckDispatchDecline, CheckDispatchPhase, CheckPlacementAccount,
    CheckPlacementCandidate, PinnedPlacement,
};
use cairn_fleet::preparation::batch_runs_javascript;
use cairn_fleet::purpose::PurposeGate;
use cairn_fleet::residency_store::{
    residency_placement_request, EvictionCause, HomePrices, PredictedJobHome, ResidencyRoute,
};
use cairn_fleet::resource_profiles::narrow_identity;
use cairn_fleet::testing::{
    advertising, announced, authorize, claim_entry, colocated_link_with_executing_leader,
    completed_for, dev_instance_request, enqueue_owned_entry, executing_fixture, fleet_entry_at,
    fleet_residency, fleet_residency_request, insert_bound_relay_context, live_checkout,
    materialization_read_cell, prerequisites, project_needs, provenance_request, result_identity,
    spillable_request, targeted_request, SETUP,
};
use cairn_fleet::Fleet;
use cairn_fleet::{
    host_memory, output_guard, placement, purpose, queue, resident_relay, resource_profiles,
    unix_time_ms, RequestIdentity,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

mod workspace_source;

const NOW: u64 = 1_000_000_000;
const GIB: u64 = 1024 * 1024 * 1024;
const NO_LANDLOCK: &str = "its kernel has no Landlock (ABI none)";

async fn test_orchestrator(config_dir: &Path) -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(config_dir.join("build-slots.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    orch.fleet.publish_drain_projection(&FleetConfig::default());
    orch
}

#[test]
fn a_carried_call_admission_is_the_emitted_batch_statement() {
    use cairn_common::executor_protocol::StatedAdmission;
    const GIB: u64 = 1 << 30;
    let floor = |gib: u64| {
        Some(StatedAdmission {
            memory_bytes: Some(gib * GIB),
            ..StatedAdmission::default()
        })
    };
    let emitted =
        |items: Vec<Option<StatedAdmission>>, call: Option<StatedAdmission>, sequential: bool| {
            let mut admissions = items;
            StatedAdmission::carry_call(call, admissions.iter_mut(), sequential);
            let resolved = admissions
                .into_iter()
                .enumerate()
                .map(|(index, admission)| {
                    (
                        format!("item {index}"),
                        Ok(RunSpec::Shell {
                            admission,
                            command: "true".to_string(),
                            timeout: None,
                            args: Vec::new(),
                        }),
                    )
                })
                .collect();
            serialize_process_batch(
                ResolvedRunBatch {
                    runs_unfenced: false,
                    bucket_projection: None,
                    scoped_tools: Vec::new(),
                    output_owners: Vec::new(),
                    grant_widening: None,
                    request: Default::default(),
                    run_context: None,
                    resolved,
                    tool_use_id: "tool-use".to_string(),
                    stop_on_error: true,
                    originally_sequential: sequential,
                    execution_residency: None,
                    node_scratch: None,
                },
                &[],
                "runner-context".to_string(),
                ProcessSandboxMode::Confined,
                None,
                None,
            )
            .expect("the batch serializes")
            .stated_admission()
            .and_then(|stated| stated.memory_bytes)
        };
    assert_eq!(emitted(vec![None, None], floor(8), false), Some(8 * GIB));
    assert_eq!(
        emitted(vec![floor(2), floor(3)], None, false),
        Some(5 * GIB)
    );
    assert_eq!(
        emitted(vec![floor(2), floor(3)], floor(4), false),
        Some(5 * GIB)
    );
    assert_eq!(
        emitted(vec![floor(2), floor(3)], floor(8), false),
        Some(8 * GIB)
    );
    assert_eq!(
        emitted(vec![floor(2), floor(3)], floor(4), true),
        Some(4 * GIB)
    );
}

#[test]
fn a_placed_shell_batch_preserves_procedure_arguments() {
    let batch = serialize_process_batch(
        ResolvedRunBatch {
            runs_unfenced: false,
            bucket_projection: None,
            scoped_tools: Vec::new(),
            output_owners: Vec::new(),
            grant_widening: None,
            request: Default::default(),
            run_context: None,
            resolved: vec![(
                "procedure".to_string(),
                Ok(RunSpec::Shell {
                    admission: None,
                    command: "printf '%s' \"$@\"".to_string(),
                    timeout: None,
                    args: vec!["first".to_string(), "two words".to_string()],
                }),
            )],
            tool_use_id: "tool-use".to_string(),
            stop_on_error: true,
            originally_sequential: true,
            execution_residency: None,
            node_scratch: None,
        },
        &[],
        "runner-context".to_string(),
        ProcessSandboxMode::Unconfined,
        None,
        None,
    )
    .unwrap();

    assert_eq!(
        batch.items[0].args,
        ["printf '%s' \"$@\"", "first", "two words"]
    );
}

#[test]
fn the_sdk_travels_with_javascript_batches_by_either_route() {
    let item = |execution, program: &str, args: Vec<&str>| ProcessBatchItem {
        verdict_target: None,
        files: Vec::new(),
        stop_grace_ms: None,
        stated_admission: None,
        header: "item".into(),
        stream_id: "item".into(),
        execution,
        program: program.into(),
        args: args.into_iter().map(String::from).collect(),
        env: Vec::new(),
        stdin: None,
        timeout_ms: 1_000,
        command_resource_identity: None,
        verdict_environment_names: Vec::new(),
        silence_bound_ms: 0,
        sandbox_mode: None,
        environment: Default::default(),
    };

    assert!(batch_runs_javascript(&[item(
        ProcessBatchExecution::Direct,
        "bun",
        vec!["-e", "import {read} from '@cairn/sdk'"]
    )]));
    assert!(batch_runs_javascript(&[item(
        ProcessBatchExecution::NativeShell,
        "",
        vec!["bun run scripts/report.ts"]
    )]));
    assert!(batch_runs_javascript(&[item(
        ProcessBatchExecution::NativeShell,
        "",
        vec!["bunx --bun vite build"]
    )]));
    assert!(!batch_runs_javascript(&[
        item(
            ProcessBatchExecution::Direct,
            "python3",
            vec!["-c", "print(1)"]
        ),
        item(
            ProcessBatchExecution::NativeShell,
            "",
            vec!["cargo test --workspace"]
        ),
    ]));
    assert!(batch_runs_javascript(&[item(
        ProcessBatchExecution::Direct,
        "sh",
        vec!["-c", "launcher", "cairn-skill-script", "x.ts", "1", "bun"]
    )]));
    assert!(!batch_runs_javascript(&[item(
        ProcessBatchExecution::Direct,
        "nodemon",
        Vec::new()
    )]));
}

#[test]
fn a_result_names_the_admission_to_state_or_correct() {
    use cairn_common::executor_protocol::{
        BuildJobs, CellExecutionMeta, ExecutionAllocation, NoCapReason, PeakProcess,
    };
    let reservation = ResourceReservation {
        memory_bytes: 2 * GIB,
        ..ResourceReservation::default()
    };
    let base: CellExecutionMeta = serde_json::from_value(serde_json::json!({
        "slotId": "slot", "cellEpoch": 1, "startedAtUnixMs": 1, "finishedAtUnixMs": 2
    }))
    .unwrap();
    let meta = |peak: u64, rustc: bool, waited_ms: Option<u64>| CellExecutionMeta {
        peak_rss_bytes: Some(peak),
        peak_process: rustc.then(|| PeakProcess {
            bytes: peak / 2,
            name: Some("rustc".into()),
        }),
        allocation: Some(
            ExecutionAllocation::uncapped(8, NoCapReason::CapNotImplemented, None, 1)
                .with_build_jobs(BuildJobs {
                    alone_waited_ms: waited_ms,
                    ..BuildJobs::new(8)
                }),
        ),
        ..base.clone()
    };
    let note = |admission: Option<&cairn_fleet::resource_profiles::StatedBatchAdmission>,
                class: CellCommandClass,
                peak: u64,
                rustc: bool,
                waited: Option<u64>| {
        cairn_fleet::resource_profiles::admission_feedback(
            admission,
            class,
            &reservation,
            &meta(peak, rustc, waited),
            "bbs",
            0,
        )
    };
    let under = note(
        None,
        CellCommandClass::Other,
        15 * GIB + GIB / 2,
        true,
        None,
    )
    .expect("named");
    assert!(
        under.contains("15.5 GiB peak but ran under a 2.0 GiB reservation")
            && under.contains("admission: {class: \"releaseBuild\", memory: \"18GiB\"}"),
        "{under}"
    );
    let plain = note(None, CellCommandClass::Other, 9 * GIB, false, None).expect("named");
    assert!(plain.contains("admission: {memory: \"11GiB\"}"), "{plain}");
    assert_eq!(
        note(None, CellCommandClass::Other, 7 * GIB, false, None),
        None
    );
    assert_eq!(
        note(None, CellCommandClass::Other, 3 * GIB, false, None),
        None
    );
    assert_eq!(
        note(None, CellCommandClass::CargoTest, 15 * GIB, true, None),
        None
    );

    let stated = cairn_fleet::resource_profiles::StatedBatchAdmission {
        floor_bytes: Some(64 * GIB),
        exclusive: true,
        stated_class: None,
        classified: CellCommandClass::Other,
        items: vec![0],
    };
    let over = note(
        Some(&stated),
        CellCommandClass::Other,
        4 * GIB,
        false,
        Some(192_000),
    )
    .expect("named");
    assert!(
        over.contains("Waited 3 m 12 s for bbs to be alone")
            && over.contains("stated memory floor of 64.0 GiB is more than four times the 4.0 GiB"),
        "{over}"
    );
    assert_eq!(
        note(
            Some(&stated),
            CellCommandClass::Other,
            17 * GIB,
            false,
            None
        ),
        None,
        "within four times"
    );
}

fn resolved_process_batch(
    timeouts: Vec<Option<u32>>,
    sequential: bool,
    stop_on_error: bool,
) -> ResolvedRunBatch {
    ResolvedRunBatch {
        runs_unfenced: false,
        bucket_projection: None,
        scoped_tools: Vec::new(),
        output_owners: Vec::new(),
        grant_widening: None,
        execution_residency: None,
        request: cairn_common::protocol::CallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp".into(),
            run_id: None,
            tool: "run".into(),
            payload: serde_json::Value::Null,
            tool_use_id: None,
            origin: None,
            callback_id: None,
        },
        run_context: None,
        resolved: timeouts
            .into_iter()
            .enumerate()
            .map(|(index, timeout)| {
                (
                    format!("command-{index}"),
                    Ok(RunSpec::Shell {
                        admission: None,
                        command: "true".into(),
                        timeout,
                        args: Vec::new(),
                    }),
                )
            })
            .collect(),
        tool_use_id: "tool-use".into(),
        stop_on_error,
        originally_sequential: sequential,
        node_scratch: None,
    }
}

#[test]
fn an_offer_cooldown_passes_over_movable_work_but_not_pinned_work() {
    let (pool, generation, _, _, _, _, _executor) = colocated_link_with_executing_leader(0);
    pool.link_clock(COLOCATED_EXECUTOR_ID, generation)
        .unwrap()
        .stage(0, 0);
    let now = unix_time_ms();
    pool.lock_connections()
        .get_mut(COLOCATED_EXECUTOR_ID)
        .unwrap()
        .offer_silence = Some(cairn_fleet::eligibility::OfferSilence::after(
        None, now, 10_000, 60_000,
    ));
    let movable = spillable_request();
    let mut pinned = spillable_request();
    pinned.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());

    let connections = pool.lock_connections();
    let entry = connections.get(COLOCATED_EXECUTOR_ID).unwrap();
    let rejection = candidate_rejection(entry, PlacementScope::of(&movable), now);
    assert!(
        matches!(
            rejection,
            Some(PlacementRejectionReason::OfferUnanswered { strikes: 1, .. })
        ),
        "{rejection:?}"
    );
    let rejection = rejection.unwrap().describe();
    assert!(
        rejection.starts_with("did not answer an offer within 10s at ")
            && rejection.ends_with("(strike 1)"),
        "{rejection}"
    );
    assert_eq!(
        candidate_rejection(entry, PlacementScope::of(&pinned), now),
        None
    );
    assert_eq!(
        candidate_rejection(entry, PlacementScope::of(&movable), now + 60_000),
        None,
        "the cooldown ends on its own"
    );
}

fn darwin_remote_config() -> RemoteExecutorConfig {
    RemoteExecutorConfig {
        setup_id: None,
        host: Some("bglab-mac.local".into()),
        ssh_user: Some("dev".into()),
        platform: RemotePlatform::DarwinArm64,
        binary_path: Some("/Users/dev/.local/bin/cairn-executor".into()),
        cairn_home: Some("/Users/dev/.cairn-executor".into()),
        executor_id: "bglab-mac".into(),
        device_id: "bglab-mac-device".into(),
        display_name: "bglab-mac".into(),
        project_ids: vec![],
        bootstrapped_at_unix_ms: None,
        legacy_retired_at_unix_ms: None,
        legacy_tunnel_port: None,
        extra_ssh_args: vec![],
    }
}

#[test]
fn a_run_batch_hands_the_catalog_its_cargo_item_and_keeps_its_label_for_display() {
    let resolved = vec![
        (
            "Warm up".to_string(),
            Ok(RunSpec::Shell {
                admission: None,
                command: "cat <<'EOF'\ncargo clippy\nEOF".into(),
                timeout: None,
                args: Vec::new(),
            }),
        ),
        (
            "Run exec tests".to_string(),
            Ok(RunSpec::Shell {
                admission: None,
                command: "cargo test -p cairn-exec".into(),
                timeout: None,
                args: Vec::new(),
            }),
        ),
    ];
    let (command, command_class) =
        cairn_core::runs::batches::types::build_slot_command_parts(&resolved);
    let mut run_batch = resolved_process_batch(Vec::new(), true, true);
    run_batch.resolved = resolved;
    let batch = serialize_process_batch(
        run_batch,
        &[],
        "runner-context".into(),
        ProcessSandboxMode::Confined,
        None,
        None,
    )
    .unwrap();
    let mut request = provenance_request();
    request.command = command;
    request.command_class = command_class;

    assert_eq!(
        request.command_class,
        cairn_common::executor_protocol::CellCommandClass::CargoTest
    );
    let launch = cairn_exec::dependency_catalog_launch(&request, Some(&batch))
        .expect("the batch's Cargo item is offered to the catalog");
    assert_eq!(launch.command, "cargo test -p cairn-exec");
    assert_eq!(
        cairn_exec::dependency_catalog_launch(&request, None)
            .map(|launch| launch.command.into_owned()),
        None,
        "the label alone runs no Cargo, so it is nothing to classify"
    );
}

#[test]
fn process_batch_serialization_preserves_millisecond_timeouts_and_flags() {
    let ceiling = cairn_common::run_contract::RUN_BATCH_CEILING_MS;
    let batch = serialize_process_batch(
        resolved_process_batch(
            vec![Some(3_000), None, Some(3_600_000), Some(u32::MAX)],
            true,
            false,
        ),
        &[(
            "CAIRN_WORKTREE_BRANCH".into(),
            "agent/cairn-2929-builder-0".into(),
        )],
        "runner-context".into(),
        ProcessSandboxMode::Confined,
        None,
        None,
    )
    .unwrap();

    assert_eq!(batch.items[0].timeout_ms, 3_000);
    assert_eq!(batch.items[1].timeout_ms, u64::from(ceiling));
    assert_eq!(batch.items[2].timeout_ms, 3_600_000);
    assert_eq!(batch.items[3].timeout_ms, u64::from(ceiling));
    assert_eq!(
        batch.items[0].env,
        [(
            "CAIRN_WORKTREE_BRANCH".into(),
            "agent/cairn-2929-builder-0".into()
        )]
    );
    assert_eq!(batch.items[0].execution, ProcessBatchExecution::NativeShell);
    assert!(batch.items[0].program.is_empty());
    assert_eq!(batch.items[0].args, ["true"]);
    assert!(batch.sequential);
    assert!(!batch.stop_on_error);
}

fn fleet_entry(
    id: &str,
    os: &str,
    load: usize,
    warm: &[&str],
) -> (String, ExecutorConnectionState) {
    fleet_entry_at(id, os, load, warm, NOW)
}

fn measured_at(
    entry: &mut ExecutorConnectionState,
    cpu_utilization: f64,
    available_memory_bytes: u64,
    free_volume_bytes: u64,
    measured_at_unix_ms: u64,
) {
    Arc::make_mut(&mut entry.health).machine = cairn_common::executor_protocol::MachineTelemetry {
        host_temp: None,
        cpu: Measurement::measured(
            measured_at_unix_ms,
            cairn_common::executor_protocol::CpuPressure {
                utilization: cpu_utilization,
                user: cpu_utilization,
                system: 0.0,
                logical_cores: 8,
                clusters: None,
            },
        ),
        memory: Measurement::measured(
            measured_at_unix_ms,
            cairn_common::executor_protocol::MachineMemory {
                total_bytes: 64 * 1024 * 1024 * 1024,
                available_bytes: available_memory_bytes,
            },
        ),
        volume: Measurement::measured(
            measured_at_unix_ms,
            cairn_common::executor_protocol::MachineVolume {
                total_inodes: None,
                free_inodes: None,
                total_bytes: 1024 * 1024 * 1024 * 1024,
                free_bytes: free_volume_bytes,
            },
        ),
        ..Default::default()
    };
}

#[test]
fn a_batch_naming_another_machine_than_its_environment_runs_there_or_nowhere() {
    let now = unix_time_ms();
    let connections: HashMap<String, ExecutorConnectionState> = [
        fleet_entry_at("bginf-halo", "linux", 0, &[], now),
        fleet_entry_at("fedora", "linux", 0, &[], now),
    ]
    .into_iter()
    .collect();
    let mut request = targeted_request("linux");
    request.repository = RepositoryLocator::ManagedObjects {
        project_id: "p".into(),
        repository_id: "repo".into(),
        object_format: GitObjectFormat::Sha1,
    };
    request.placement_mobility = PlacementMobility::SpillEligible;
    request.executor = Some(ExecutorSelector {
        name: Some("fedora".into()),
        ..ExecutorSelector::default()
    });
    let usable = |request: &CellRequest| -> Vec<String> {
        let mut usable: Vec<String> = connections
            .values()
            .filter(|entry| candidate_rejection(entry, PlacementScope::of(request), now).is_none())
            .map(|entry| entry.identity.executor_id.clone())
            .collect();
        usable.sort();
        usable
    };

    assert_eq!(usable(&request), vec!["fedora".to_string()]);
    assert!(matches!(
        candidate_rejection(
            &connections["bginf-halo"],
            PlacementScope::of(&request),
            now
        ),
        Some(PlacementRejectionReason::SelectorMismatch { .. })
    ));

    request.pinned_executor_id = Some("bginf-halo".into());
    assert!(
        usable(&request).is_empty(),
        "a pin never overrides the selector"
    );
    assert!(matches!(
        candidate_rejection(
            &connections["bginf-halo"],
            PlacementScope::of(&request),
            now
        ),
        Some(PlacementRejectionReason::SelectorMismatch { .. })
    ));
}

#[test]
fn fleet_configuration_keeps_public_names_unique_and_reserves_local() {
    let remote = |id: &str, display: &str| {
        let mut config = darwin_remote_config();
        config.executor_id = id.into();
        config.device_id = format!("{id}-device");
        config.display_name = display.into();
        (id.to_string(), config)
    };

    let mut config = FleetConfig {
        remote_executors: BTreeMap::from([remote("one", "BGLab UB"), remote("two", "bglab-ub")]),
        ..FleetConfig::default()
    };
    config.validate().unwrap_err();

    config.remote_executors = BTreeMap::from([remote("one", "local")]);
    assert!(config
        .validate()
        .unwrap_err()
        .contains("reserved name local"));

    config.remote_executors = BTreeMap::from([remote("one", "---")]);
    assert!(config.validate().unwrap_err().contains("no public name"));

    config.remote_executors =
        BTreeMap::from([remote("one", "BGLab UB"), remote("two", "bglab-mac")]);
    assert!(config.validate().is_ok());
}

#[test]
fn arch_agrees_with_what_an_attached_executor_advertises() {
    for platform in [
        RemotePlatform::LinuxX86_64,
        RemotePlatform::LinuxArm64,
        RemotePlatform::WindowsX86_64,
        RemotePlatform::DarwinArm64,
    ] {
        assert!(
            platform.target().starts_with(platform.arch()),
            "{platform:?} reports arch {} but targets {}",
            platform.arch(),
            platform.target()
        );
    }

    let host = if cfg!(all(target_os = "macos", target_arch = "aarch64")) {
        Some(RemotePlatform::DarwinArm64)
    } else if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        Some(RemotePlatform::LinuxX86_64)
    } else if cfg!(all(target_os = "linux", target_arch = "aarch64")) {
        Some(RemotePlatform::LinuxArm64)
    } else if cfg!(all(target_os = "windows", target_arch = "x86_64")) {
        Some(RemotePlatform::WindowsX86_64)
    } else {
        None
    };
    if let Some(host) = host {
        assert_eq!(std::env::consts::ARCH, host.arch());
        assert_eq!(std::env::consts::OS, host.os());
    }
}

#[test]
fn linux_arm64_paths_validate_by_the_posix_absolute_rule() {
    let config = RemoteExecutorConfig {
        platform: RemotePlatform::LinuxArm64,
        binary_path: Some("/home/dev/.local/bin/cairn-executor".into()),
        cairn_home: Some("/home/dev/.cairn-executor".into()),
        ..darwin_remote_config()
    };
    config.validate().unwrap();

    let windows_shaped = RemoteExecutorConfig {
        binary_path: Some(r"C:\cairn\cairn-executor".into()),
        ..config.clone()
    };
    assert!(windows_shaped.validate().is_err());

    // WHY: `packages/ui/src/api/fleet.ts` mirrors this wire spelling.
    let encoded = serde_json::to_value(&config).unwrap();
    assert_eq!(encoded["platform"], serde_json::json!("linux-arm64"));
    assert_eq!(
        serde_json::from_value::<RemoteExecutorConfig>(encoded).unwrap(),
        config
    );
}

#[test]
fn darwin_paths_validate_by_the_posix_absolute_rule() {
    darwin_remote_config().validate().unwrap();
    let relative = RemoteExecutorConfig {
        binary_path: Some(".local/bin/cairn-executor".into()),
        ..darwin_remote_config()
    };
    assert!(relative
        .validate()
        .unwrap_err()
        .contains("binaryPath must be an absolute path"));
    let windows_shaped = RemoteExecutorConfig {
        binary_path: Some(r"C:\cairn\cairn-executor".into()),
        ..darwin_remote_config()
    };
    assert!(windows_shaped.validate().is_err());
}

#[test]
fn platform_round_trips_as_kebab_case_and_defaults_to_linux_when_absent() {
    let encoded = serde_json::to_value(darwin_remote_config()).unwrap();
    assert_eq!(encoded["platform"], serde_json::json!("darwin-arm64"));
    assert_eq!(
        serde_json::from_value::<RemoteExecutorConfig>(encoded).unwrap(),
        darwin_remote_config()
    );

    let mut legacy = serde_json::to_value(darwin_remote_config()).unwrap();
    legacy.as_object_mut().unwrap().remove("platform");
    assert_eq!(
        serde_json::from_value::<RemoteExecutorConfig>(legacy)
            .unwrap()
            .platform,
        RemotePlatform::LinuxX86_64
    );
}

async fn residency_queue_scenario(future: impl std::future::Future<Output = ()>) {
    tokio::time::timeout(Duration::from_secs(20), future)
        .await
        .expect("residency queue scenario exceeded its bounded wait");
}

async fn residency_queue_frame(
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> ExecutorMessage {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match receiver.recv().await {
                Some(ExecutorMessage::DrainModeRequest { .. }) => continue,
                Some(frame) => return frame,
                None => panic!("executor channel closed before expected residency frame"),
            }
        }
    })
    .await
    .expect("runner did not send the expected residency frame")
}

fn residency_queue_attach(
    pool: &Fleet,
    id: &str,
) -> (u64, mpsc::UnboundedReceiver<ExecutorMessage>) {
    residency_queue_attach_on(pool, id, "linux")
}

fn residency_queue_attach_on(
    pool: &Fleet,
    id: &str,
    os: &str,
) -> (u64, mpsc::UnboundedReceiver<ExecutorMessage>) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let (_, advertised) = fleet_entry(id, os, 0, &[]);
    let generation = pool
        .attach_advertised_executor(
            ExecutorHello::simulated(advertised.advertisement.into_inner()),
            sender,
            id == COLOCATED_EXECUTOR_ID,
        )
        .unwrap();
    measured_at(
        pool.lock_connections().get_mut(id).unwrap(),
        0.0,
        32 * 1024 * 1024 * 1024,
        512 * 1024 * 1024 * 1024,
        unix_time_ms(),
    );
    pool.announce_room_for_test(id, generation);
    (generation, receiver)
}

fn residency_queue_request(job: &str) -> ResidencyAcquireRequest {
    let mut request = fleet_residency_request(ResidencyHolder::Job { job_id: job.into() });
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: "p".into(),
    };
    request.waiting_since_unix_ms = unix_time_ms();
    request.wait_horizon_unix_ms = unix_time_ms() + 10_000;
    request.executor = Some(ExecutorSelector {
        name: Some("remote".into()),
        ..Default::default()
    });
    request
}

fn residency_queue_reply(
    pool: &Fleet,
    executor: &str,
    generation: u64,
    correlation_id: String,
    request: &ResidencyAcquireRequest,
) {
    let mut cell = materialization_read_cell("queue-cell", "queue-job");
    cell.executor_id = executor.into();
    let residency = cell.residency.as_mut().unwrap();
    residency.holder = request.holder.clone();
    residency.repository = request.repository.clone();
    pool.handle_executor_message(
        executor,
        generation,
        ExecutorMessage::ResidencyResponse {
            correlation_id,
            result: ResidencyResult::State { cell },
        },
    );
}

async fn residency_queue_offer(receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>) -> String {
    match residency_queue_frame(receiver).await {
        ExecutorMessage::Offer { entry_id, summary } => {
            assert_eq!(summary.admission_kind, CellAdmissionKind::Residency);
            assert_eq!(summary.attempt_id, RESIDENCY_ACQUIRE_ATTEMPT_ID);
            entry_id
        }
        other => panic!("fresh acquisition must offer before granting: {other:?}"),
    }
}

async fn residency_queue_grant(
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    entry: Option<&str>,
) -> (String, ResidencyAcquireRequest) {
    match residency_queue_frame(receiver).await {
        ExecutorMessage::ResidencyRequest {
            correlation_id,
            granted_entry_id,
            config: ResidencyRuntimeConfig::Install(_),
            operation: ResidencyOperation::Acquire { request },
            object_routes: _,
        } => {
            assert_eq!(granted_entry_id.as_deref(), entry);
            (correlation_id, *request)
        }
        other => panic!("expected acquisition with exact grant/config, got {other:?}"),
    }
}

async fn residency_queue_claimed(
    pool: &Fleet,
    executor: &str,
    generation: u64,
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> (String, ResidencyAcquireRequest) {
    let entry = residency_queue_offer(receiver).await;
    pool.handle_executor_message(
        executor,
        generation,
        ExecutorMessage::Claim {
            entry_id: entry.clone(),
        },
    );
    residency_queue_grant(receiver, Some(&entry)).await
}

async fn residency_queue_accepts(
    pool: &Fleet,
    executor: &str,
    generation: u64,
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) {
    let (correlation, granted) =
        residency_queue_claimed(pool, executor, generation, receiver).await;
    residency_queue_reply(pool, executor, generation, correlation, &granted);
}

async fn residency_queue_refuses(
    pool: &Fleet,
    executor: &str,
    generation: u64,
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    kind: ResidencyFailureKind,
    refusal: &str,
) {
    let (correlation, _) = residency_queue_claimed(pool, executor, generation, receiver).await;
    pool.handle_executor_message(
        executor,
        generation,
        ExecutorMessage::ResidencyResponse {
            correlation_id: correlation,
            result: residency_core_failure(kind, refusal, None),
        },
    );
}

fn assert_never_offered(receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>, machine: &str) {
    while let Ok(frame) = receiver.try_recv() {
        assert!(
            !matches!(
                frame,
                ExecutorMessage::Offer { .. } | ExecutorMessage::ResidencyRequest { .. }
            ),
            "{machine} must not be offered this acquisition: {frame:?}"
        );
    }
}

fn residency_queue_untargeted(job: &str) -> ResidencyAcquireRequest {
    let mut request = residency_queue_request(job);
    request.executor = None;
    request
}

fn on_platform(os: &str) -> ExecutorSelector {
    ExecutorSelector {
        os: Some(os.into()),
        ..Default::default()
    }
}

fn announce_standing_full_room(pool: &Fleet, id: &str, generation: u64) {
    let (seq, mut room) = {
        let connections = pool.lock_connections();
        let held = connections[id].room.as_ref().expect("room announced");
        (held.seq, held.room.clone())
    };
    let budget = u32::try_from(room.cores.limit).unwrap();
    room.standing.cores = budget;
    room.cores.committed = u64::from(budget);
    room.slots = cairn_common::executor_protocol::CompileSlots::net(budget, budget);
    pool.record_room(id, generation, seq + 1, room);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_home_no_announced_machine_can_host_is_refused_at_once() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (full_generation, mut full) = residency_queue_attach(&orch.fleet, "a-full");
        announce_standing_full_room(&orch.fleet, "a-full", full_generation);
        let mut request = residency_queue_untargeted("thread");
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        let started = std::time::Instant::now();
        let refused = orch
            .fleet
            .operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone()),
                },
            )
            .await;
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "refused at join, not at its horizon"
        );
        assert!(
            matches!(refused, ResidencyResult::Failed { .. }),
            "{refused:?}"
        );
        assert!(
            format!("{refused:?}")
                .contains("can never fit any announced machine while standing residents remain"),
            "{refused:?}"
        );
        assert_never_offered(&mut full, "a machine that can never host it");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_drained_home_is_acquired_again_past_a_machine_its_residents_fill() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (home_generation, mut home) = residency_queue_attach(&orch.fleet, "m-home");
        let request = residency_queue_untargeted("thread");
        let acquire = || {
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone()),
                },
            )
        };
        let (placed, ()) = tokio::join!(
            acquire(),
            residency_queue_accepts(&orch.fleet, "m-home", home_generation, &mut home)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "{placed:?}"
        );
        orch.fleet
            .lock_connections()
            .get_mut("m-home")
            .unwrap()
            .drained = true;
        let (full_generation, mut full) = residency_queue_attach(&orch.fleet, "a-full");
        announce_standing_full_room(&orch.fleet, "a-full", full_generation);
        let (remote_generation, mut remote) = residency_queue_attach(&orch.fleet, "z-remote");
        orch.fleet.announce_room_with_memory_for_test(
            "z-remote",
            remote_generation,
            Some((64 * GIB, 64 * GIB)),
        );
        let (placed, ()) = tokio::join!(
            acquire(),
            residency_queue_accepts(&orch.fleet, "z-remote", remote_generation, &mut remote)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "{placed:?}"
        );
        assert_never_offered(&mut full, "the machine its standing residents fill");
        assert_eq!(
            orch.fleet.residency_route_executor(&request.holder),
            Some("z-remote".to_string())
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_home_named_to_a_full_machine_waits_there_and_is_refused_saying_why() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (full_generation, mut full) = residency_queue_attach(&orch.fleet, "a-full");
        announce_standing_full_room(&orch.fleet, "a-full", full_generation);
        let (_, mut remote) = residency_queue_attach(&orch.fleet, "z-remote");
        let mut request = residency_queue_request("thread");
        request.executor = Some(ExecutorSelector {
            name: Some("a-full".into()),
            ..Default::default()
        });
        request.wait_horizon_unix_ms = unix_time_ms() + 1_500;
        let (refused, parked) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone()),
                },
            ),
            async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                orch.fleet.parked_against("a-full")
            }
        );
        let waits_for = parked
            .iter()
            .find_map(|parked| parked.waits_for.clone())
            .expect("the home is parked against the full machine");
        assert!(
            waits_for.starts_with("1 unit(s), 0 of ")
                && waits_for.ends_with("can never fit here while standing residents remain"),
            "{waits_for}"
        );
        let ResidencyResult::Failed { cell_outcome, .. } = &refused else {
            panic!("the full machine never takes the home: {refused:?}");
        };
        let Some(CellOutcome::Unavailable { diagnostic, .. }) = cell_outcome.as_deref() else {
            panic!("the refusal carries the placement account: {refused:?}");
        };
        assert!(
            diagnostic.contains("can never fit here while standing residents remain"),
            "{diagnostic}"
        );
        assert_never_offered(&mut full, "the full machine");
        assert_never_offered(&mut remote, "a machine the selector refuses");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_platform_selector_never_acquires_a_home_on_another_platform() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut windows) = residency_queue_attach_on(&orch.fleet, "a-windows", "windows");
        let (_, mut linux) = residency_queue_attach_on(&orch.fleet, "b-linux", "linux");
        let (mac_generation, mut mac) = residency_queue_attach_on(&orch.fleet, "z-macos", "macos");
        let mut request = residency_queue_request("thread");
        request.executor = Some(on_platform("macos"));
        let (placed, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_accepts(&orch.fleet, "z-macos", mac_generation, &mut mac)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "the Mac takes the home: {placed:?}"
        );
        assert_never_offered(&mut windows, "the readier Windows machine");
        assert_never_offered(&mut linux, "the readier Linux machine");
        assert_eq!(
            orch.fleet.residency_route_executor(&request.holder),
            Some("z-macos".to_string())
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_selector_no_machine_satisfies_is_refused_by_name_and_acquires_nothing() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut windows) = residency_queue_attach_on(&orch.fleet, "a-windows", "windows");
        let mut request = residency_queue_request("thread");
        request.executor = Some(on_platform("macos"));
        let refused = orch
            .fleet
            .operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone()),
                },
            )
            .await;
        let ResidencyResult::Failed {
            kind, cell_outcome, ..
        } = &refused
        else {
            panic!("nothing can satisfy the selector: {refused:?}");
        };
        let Some(CellOutcome::Unavailable { diagnostic, .. }) = cell_outcome.as_deref() else {
            panic!("the refusal carries the placement sentence: {refused:?}");
        };
        assert!(
            diagnostic.contains("macos"),
            "the refusal names the selector: {diagnostic}"
        );
        assert_eq!(
            placement::classify_residency_failure(
                kind,
                cell_outcome.as_deref(),
                placement::LinkRestoration::NotRestoring
            ),
            placement::PlacementVerdict::Structural,
            "no amount of waiting changes this answer"
        );
        assert_never_offered(&mut windows, "a machine the selector refuses");
        assert!(
            orch.fleet.residency_routes.lock().unwrap().is_empty(),
            "nothing was acquired"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_first_grant_continues_to_the_next_machine_in_the_same_call() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (broken_generation, mut broken) = residency_queue_attach(&orch.fleet, "a-broken");
        let (healthy_generation, mut healthy) = residency_queue_attach(&orch.fleet, "b-healthy");
        let request = residency_queue_untargeted("thread");
        let (placed, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            async {
                residency_queue_refuses(
                    &orch.fleet,
                    "a-broken",
                    broken_generation,
                    &mut broken,
                    ResidencyFailureKind::Persistence,
                    "provision residency checkout: Access is denied",
                )
                .await;
                residency_queue_accepts(&orch.fleet, "b-healthy", healthy_generation, &mut healthy)
                    .await;
            }
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "the same call lands on the next machine: {placed:?}"
        );
        assert_eq!(
            orch.fleet.withdrawn_home_executors(&request.holder),
            vec!["a-broken".to_string()]
        );
        let routes = orch.fleet.residency_routes.lock().unwrap();
        let holders: Vec<_> = routes
            .values()
            .map(|route| route.executor_id.as_str())
            .collect();
        assert_eq!(
            holders,
            vec!["b-healthy"],
            "one home, on the machine that built it"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn every_machine_refusing_names_every_refusal_promptly() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (first_generation, mut first) = residency_queue_attach(&orch.fleet, "a-first");
        let (second_generation, mut second) = residency_queue_attach(&orch.fleet, "b-second");
        let mut request = residency_queue_untargeted("thread");
        request.wait_horizon_unix_ms = unix_time_ms() + 3_600_000;
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            async {
                residency_queue_refuses(
                    &orch.fleet,
                    "a-first",
                    first_generation,
                    &mut first,
                    ResidencyFailureKind::Persistence,
                    "first machine's storage",
                )
                .await;
                residency_queue_refuses(
                    &orch.fleet,
                    "b-second",
                    second_generation,
                    &mut second,
                    ResidencyFailureKind::Cleanup,
                    "second machine's storage",
                )
                .await;
            }
        );
        let ResidencyResult::Failed {
            kind, diagnostic, ..
        } = &refused
        else {
            panic!("no machine remains: {refused:?}");
        };
        assert_eq!(
            *kind,
            ResidencyFailureKind::Cleanup,
            "keeps the last answer's kind, so classification is unchanged"
        );
        for named in [
            "a-first",
            "first machine's storage",
            "b-second",
            "second machine's storage",
        ] {
            assert!(diagnostic.contains(named), "names {named}: {diagnostic}");
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_refusal_that_does_not_withdraw_ends_the_acquisition() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut first) = residency_queue_attach(&orch.fleet, "a-first");
        let (_, mut second) = residency_queue_attach(&orch.fleet, "b-second");
        let request = residency_queue_untargeted("thread");
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_refuses(
                &orch.fleet,
                "a-first",
                generation,
                &mut first,
                ResidencyFailureKind::InvalidDeclaration,
                "the declaration itself is wrong",
            )
        );
        assert!(
            matches!(
                &refused,
                ResidencyResult::Failed {
                    kind: ResidencyFailureKind::InvalidDeclaration,
                    ..
                }
            ),
            "{refused:?}"
        );
        assert_never_offered(&mut second, "the next machine");
        assert!(orch
            .fleet
            .withdrawn_home_executors(&request.holder)
            .is_empty());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_named_selector_is_refused_without_withdrawing_the_machine() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let (_, mut other) = residency_queue_attach(&orch.fleet, "other");
        let request = residency_queue_request("thread");
        let refusal = "provision residency checkout: Access is denied";
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_refuses(
                &orch.fleet,
                "remote",
                generation,
                &mut remote,
                ResidencyFailureKind::Persistence,
                refusal,
            )
        );
        let ResidencyResult::Failed { diagnostic, .. } = &refused else {
            panic!("the machine it named refused: {refused:?}");
        };
        let machine = orch.fleet.executor_name_for_text("remote");
        assert_eq!(
            diagnostic,
            &format!("{machine} refused to provision this job's execution environment: {refusal}"),
            "its own refusal, with nothing withdrawn"
        );
        assert_never_offered(&mut other, "a machine the selector did not name");
        assert!(
            orch.fleet
                .withdrawn_home_executors(&request.holder)
                .is_empty(),
            "one answer must not refuse the caller's own choice for the withdrawal window"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_selector_with_one_matching_machine_asks_it_again_after_a_refusal() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut linux) = residency_queue_attach_on(&orch.fleet, "a-linux", "linux");
        let (generation, mut mac) = residency_queue_attach_on(&orch.fleet, "z-mac", "macos");
        let mut request = residency_queue_request("thread");
        request.executor = Some(on_platform("macos"));
        let refusal = "provision residency checkout: Access is denied";
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_refuses(
                &orch.fleet,
                "z-mac",
                generation,
                &mut mac,
                ResidencyFailureKind::Persistence,
                refusal,
            )
        );
        let ResidencyResult::Failed { diagnostic, .. } = &refused else {
            panic!("the only matching machine refused: {refused:?}");
        };
        let machine = orch.fleet.executor_name_for_text("z-mac");
        assert!(
            diagnostic.contains(&machine) && diagnostic.contains(refusal),
            "names the machine and its words: {diagnostic}"
        );
        assert!(orch
            .fleet
            .withdrawn_home_executors(&request.holder)
            .is_empty());

        let (placed, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_accepts(&orch.fleet, "z-mac", generation, &mut mac)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "the next acquisition asks the machine again: {placed:?}"
        );
        assert_never_offered(&mut linux, "a machine the selector refuses");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_selector_that_runs_out_of_machines_names_both_and_keeps_the_last_askable() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (first_generation, mut first) =
            residency_queue_attach_on(&orch.fleet, "a-mac", "macos");
        let (second_generation, mut second) =
            residency_queue_attach_on(&orch.fleet, "b-mac", "macos");
        let mut request = residency_queue_request("thread");
        request.executor = Some(on_platform("macos"));
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            async {
                residency_queue_refuses(
                    &orch.fleet,
                    "a-mac",
                    first_generation,
                    &mut first,
                    ResidencyFailureKind::Persistence,
                    "first machine's storage",
                )
                .await;
                residency_queue_refuses(
                    &orch.fleet,
                    "b-mac",
                    second_generation,
                    &mut second,
                    ResidencyFailureKind::Persistence,
                    "second machine's storage",
                )
                .await;
            }
        );
        let ResidencyResult::Failed { diagnostic, .. } = &refused else {
            panic!("no matching machine remains: {refused:?}");
        };
        for named in [
            orch.fleet.executor_name_for_text("a-mac"),
            "first machine's storage".to_string(),
            orch.fleet.executor_name_for_text("b-mac"),
            "second machine's storage".to_string(),
        ] {
            assert!(diagnostic.contains(&named), "names {named}: {diagnostic}");
        }
        assert_eq!(
            orch.fleet.withdrawn_home_executors(&request.holder),
            vec!["a-mac".to_string()],
            "the machine that had a successor is withdrawn; the last one is not"
        );

        let (placed, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            residency_queue_accepts(&orch.fleet, "b-mac", second_generation, &mut second)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "{placed:?}"
        );
        assert_never_offered(&mut first, "the machine still withdrawn");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_standing_withdrawal_never_bars_a_machine_the_caller_names() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut only) = residency_queue_attach(&orch.fleet, "only");
        let untargeted = residency_queue_untargeted("thread");
        let (refused, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(untargeted.clone())
                }
            ),
            residency_queue_refuses(
                &orch.fleet,
                "only",
                generation,
                &mut only,
                ResidencyFailureKind::Persistence,
                "provision residency checkout: Access is denied",
            )
        );
        assert!(
            matches!(refused, ResidencyResult::Failed { .. }),
            "{refused:?}"
        );
        assert_eq!(
            orch.fleet.withdrawn_home_executors(&untargeted.holder),
            vec!["only".to_string()],
            "an untargeted request is free to go elsewhere, so it is withdrawn"
        );

        let mut named = untargeted.clone();
        named.executor = Some(ExecutorSelector {
            name: Some("only".into()),
            ..Default::default()
        });
        let (placed, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(named.clone())
                }
            ),
            residency_queue_accepts(&orch.fleet, "only", generation, &mut only)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "the machine the caller named is asked: {placed:?}"
        );
    })
    .await;
}

fn cannot_fence(pool: &Fleet, id: &str, role: MachineRole) {
    let mut connections = pool.lock_connections();
    let entry = connections.get_mut(id).unwrap();
    entry.machine_role = role;
    entry
        .advertisement
        .make_mut()
        .capabilities
        .fence_unavailable = Some(NO_LANDLOCK.into());
}

fn service_acquisition(service_id: &str) -> ResidencyAcquireRequest {
    let mut request = residency_queue_untargeted("unused");
    request.holder = ResidencyHolder::Service {
        service_id: service_id.into(),
    };
    request
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_service_passes_over_a_services_only_machine_that_cannot_fence() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut services) = residency_queue_attach(&orch.fleet, "a-services");
        let (general_generation, mut general) = residency_queue_attach(&orch.fleet, "b-general");
        cannot_fence(&orch.fleet, "a-services", MachineRole::ServicesOnly);
        let (_, mut reserved) = residency_queue_attach(&orch.fleet, "a-reserved");
        orch.fleet
            .lock_connections()
            .get_mut("a-reserved")
            .unwrap()
            .machine_role = MachineRole::ExplicitOnly;
        let request = service_acquisition("thread:p:t-1:bugs");

        let placement = HomePrices {
            fenced_spawn: true,
            hosted_work: None,
            ..HomePrices::default()
        }
        .placement(&request);
        {
            let connections = orch.fleet.lock_connections();
            let now = unix_time_ms();
            assert_eq!(
                candidate_rejection(
                    &connections["a-services"],
                    PlacementScope::of(&placement),
                    now
                ),
                Some(PlacementRejectionReason::FenceUnavailable {
                    reason: NO_LANDLOCK.into()
                })
            );
            assert_eq!(
                candidate_rejection(
                    &connections["b-general"],
                    PlacementScope::of(&placement),
                    now
                ),
                None
            );
        }

        let (placed, ()) = tokio::join!(
            cairn_fleet::residency::acquire_service_residency(
                &orch.fleet,
                orch.residency_ports().as_ref(),
                request.clone(),
                true,
                false
            ),
            residency_queue_accepts(&orch.fleet, "b-general", general_generation, &mut general)
        );
        assert!(placed.is_ok(), "{:?}", placed.err().map(|r| r.diagnostic));
        assert_eq!(
            orch.fleet
                .residency_route_executor(&request.holder)
                .as_deref(),
            Some("b-general")
        );
        assert_never_offered(&mut services, "the services-only machine that cannot fence");
        assert_never_offered(&mut reserved, "the explicit-only machine");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_workflow_or_repl_lands_on_a_machine_that_can_fence_it_or_is_refused() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut unfenceable) = residency_queue_attach(&orch.fleet, "a-bare");
        cannot_fence(&orch.fleet, "a-bare", MachineRole::General);
        let mut workflow = residency_queue_untargeted("unused");
        workflow.holder = ResidencyHolder::Workflow {
            run_id: "workflow-run".into(),
        };
        let mut named = residency_queue_untargeted("repl-job");
        named.executor = Some(cairn_common::executor_protocol::ExecutorSelector {
            name: Some("a-bare".into()),
            ..Default::default()
        });
        let refused = cairn_fleet::residency::acquire(&orch, named, true)
            .await
            .expect_err("the named machine can't fence it");
        for says in ["Landlock", "cairn://settings/unfencedExecutors"] {
            assert!(refused.diagnostic.contains(says), "{}", refused.diagnostic);
        }

        let (generation, mut fencing) = residency_queue_attach(&orch.fleet, "b-fences");
        let (placed, ()) = tokio::join!(
            cairn_fleet::residency::acquire(&orch, workflow.clone(), true),
            residency_queue_accepts(&orch.fleet, "b-fences", generation, &mut fencing)
        );
        assert!(placed.is_ok(), "{:?}", placed.err().map(|r| r.diagnostic));
        assert_eq!(
            orch.fleet
                .residency_route_executor(&workflow.holder)
                .as_deref(),
            Some("b-fences")
        );
        assert_never_offered(&mut unfenceable, "the machine that cannot fence");
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fenced_service_no_machine_can_fence_is_refused_naming_landlock() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut services) = residency_queue_attach(&orch.fleet, "a-services");
        cannot_fence(&orch.fleet, "a-services", MachineRole::ServicesOnly);
        let (_, mut colocated) = residency_queue_attach(&orch.fleet, COLOCATED_EXECUTOR_ID);
        cannot_fence(&orch.fleet, COLOCATED_EXECUTOR_ID, MachineRole::General);
        let request = service_acquisition("thread:p:t-1:bugs");

        let refused = cairn_fleet::residency::acquire_service_residency(
            &orch.fleet,
            orch.residency_ports().as_ref(),
            request.clone(),
            true,
            false,
        )
        .await
        .expect_err("no machine can fence it");
        assert!(
            refused.diagnostic.contains("Landlock"),
            "{}",
            refused.diagnostic
        );
        assert_never_offered(&mut services, "a services-only machine that cannot fence");
        assert_never_offered(&mut colocated, "the runner's machine, which cannot fence");
        assert!(orch.fleet.residency_routes.lock().unwrap().is_empty());
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_home_on_a_machine_that_cannot_fence_is_rebuilt_where_one_can() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (home_generation, mut home) = residency_queue_attach(&orch.fleet, "a-home");
        let request = service_acquisition("thread:p:t-1:bugs");
        let (placed, ()) = tokio::join!(
            cairn_fleet::residency::acquire_service_residency(&orch.fleet, orch.residency_ports().as_ref(), request.clone(), false, false),
            residency_queue_accepts(&orch.fleet, "a-home", home_generation, &mut home)
        );
        assert!(placed.is_ok());
        cannot_fence(&orch.fleet, "a-home", MachineRole::General);
        let (general_generation, mut general) = residency_queue_attach(&orch.fleet, "b-general");
        let holder = request.holder.clone();
        assert_eq!(orch.fleet.home_refusing_resident(&holder, false), None);
        assert!(orch
            .fleet
            .home_refusing_resident(&holder, true)
            .is_some_and(|reason| reason.contains("Landlock")));

        let (placed, ()) = tokio::join!(
            cairn_fleet::residency::acquire_service_residency(&orch.fleet, orch.residency_ports().as_ref(), request.clone(), true, false),
            residency_queue_accepts(&orch.fleet, "b-general", general_generation, &mut general)
        );
        assert!(placed.is_ok(), "{:?}", placed.err().map(|r| r.diagnostic));
        assert_eq!(
            orch.fleet.residency_route_executor(&holder).as_deref(),
            Some("b-general")
        );
        let eviction = orch
            .fleet
            .take_environment_eviction(&holder)
            .expect("the move is recorded");
        assert_eq!(eviction.executor, "a-home");
        assert!(
            matches!(&eviction.cause, EvictionCause::CannotFence { detail } if detail == NO_LANDLOCK),
            "{:?}",
            eviction.cause
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_service_acquisition_leaves_its_drained_home() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (home_generation, mut home) = residency_queue_attach(&orch.fleet, "a-home");
        let request = service_acquisition("thread:p:t-1:bugs");
        let (placed, ()) = tokio::join!(
            cairn_fleet::residency::acquire_service_residency(
                &orch.fleet,
                orch.residency_ports().as_ref(),
                request.clone(),
                true,
                false
            ),
            residency_queue_accepts(&orch.fleet, "a-home", home_generation, &mut home)
        );
        assert!(placed.is_ok());
        orch.fleet
            .lock_connections()
            .get_mut("a-home")
            .unwrap()
            .drained = true;
        let (general_generation, mut general) = residency_queue_attach(&orch.fleet, "b-general");
        assert!(
            orch.fleet
                .home_refusing_resident(&request.holder, false)
                .is_some(),
            "a drained home will not start the service, fenced or not"
        );
        let (placed, ()) = tokio::join!(
            cairn_fleet::residency::acquire_service_residency(
                &orch.fleet,
                orch.residency_ports().as_ref(),
                request.clone(),
                true,
                false
            ),
            residency_queue_accepts(&orch.fleet, "b-general", general_generation, &mut general)
        );
        assert!(placed.is_ok(), "{:?}", placed.err().map(|r| r.diagnostic));
        assert_eq!(
            orch.fleet
                .residency_route_executor(&request.holder)
                .as_deref(),
            Some("b-general")
        );
        assert_eq!(
            orch.fleet.home_refusing_resident(&request.holder, true),
            None,
            "its new home starts it"
        );
    })
    .await;
}

fn debt_key() -> cairn_fleet::purpose::PurposeKey {
    cairn_fleet::purpose::PurposeKey::main_cadence("project", "rust-tests", "linux")
}

fn unconfirmed_debt_on(
    fleet: &Fleet,
    id: &str,
    executor_id: &str,
    generation: u64,
    at: u64,
) -> RequestIdentity {
    let item: RequestIdentity = (id.into(), format!("{id}-attempt"));
    let mut registry = fleet.purposes.lock().unwrap();
    registry.admit(debt_key(), item.clone(), at);
    registry.dispatched(&item, executor_id, generation, at);
    registry.end_unconfirmed(&item, purpose::UnconfirmedReason::LeaderVanished, at);
    item
}

#[tokio::test]
async fn revoking_a_detached_machines_enrollment_settles_its_debts() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    unconfirmed_debt_on(&orch.fleet, "held", "detached-remote", 2, 10);
    unconfirmed_debt_on(&orch.fleet, "elsewhere", "other-remote", 1, 20);

    management::enrollment_revoked(&orch, "detached-remote", "device-1");

    let left = orch.fleet.purpose_debts();
    assert_eq!(left.len(), 1, "{left:?}");
    assert_eq!(
        left[0].placement.as_ref().unwrap().executor_id,
        "other-remote",
        "revoking one machine settles only its debts"
    );
}

#[tokio::test]
async fn a_link_gap_detaches_a_batch_relay_and_its_reannouncement_rebinds_it() {
    let dir = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(dir.path()).await;
    let pool = &orch.fleet;
    insert_bound_relay_context(pool);

    pool.relay_link_closed("executor-1", 7);
    assert!(pool.holds_runner_context("context"));
    for generation in [7, 8] {
        let refused = authorize(pool, generation).unwrap_err();
        assert!(
            refused.starts_with("relay detached by a link loss at ")
                && refused.ends_with("; the executor has not reattached"),
            "{refused}"
        );
    }
    assert_eq!(
        pool.handle_runner_callback(
            &orch,
            RunnerCallback::ProcessEvent {
                runner_context_id: "context".into(),
                stream_id: "tool-1:0".into(),
                payload: "still running".into(),
                frame: None,
            },
        )
        .await,
        RunnerCallbackResult::Completed,
        "a detached batch's output is still taken"
    );

    pool.reattach_relays(
        "executor-1",
        8,
        &[announced("context", "request-1", "attempt-1")],
    );
    assert!(authorize(pool, 8).is_ok());
    assert!(
        authorize(pool, 7).is_err(),
        "the old link is not the batch's"
    );

    pool.relay_link_closed("executor-1", 7);
    assert!(authorize(pool, 8).is_ok());

    pool.settle_runner_contexts_for_request("request-1", "attempt-1");
    let refused = authorize(pool, 8).unwrap_err();
    assert!(
        refused.starts_with("the batch that held this relay settled at "),
        "{refused}"
    );
}

#[tokio::test]
async fn disconnected_lifetime_lease_is_unavailable_not_not_found() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::RefreshCheckout {
                fence: ResidencyFence {
                    holder: ResidencyHolder::Job {
                        job_id: "retained-on-disconnected-executor".into(),
                    },
                    incarnation_id: "incarnation".into(),
                    cell_epoch: 1,
                },
                base_commit: "new-head".into(),
                require_clean: false,
                hold_for_terminal_command: false,
            },
        )
        .await;

    assert!(matches!(
        result,
        ResidencyResult::Failed {
            kind: ResidencyFailureKind::Unavailable,
            ..
        }
    ));
}

#[tokio::test]
async fn acquiring_one_environment_never_gates_another() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let wedged = ResidencyHolder::Job {
        job_id: "wedged".into(),
    };
    let request = residency_placement_request(&fleet_residency_request(wedged));
    let (_, held) = orch
        .fleet
        .queue
        .enqueue(
            queue::NewEntry {
                request,
                admission_kind: CellAdmissionKind::Residency,
                interactive: true,
                execution_residency: None,
                hosted_work: None,
                seat: cairn_fleet::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .unwrap();

    let unrelated = fleet_residency_request(ResidencyHolder::Job {
        job_id: "unrelated".into(),
    });
    let answered = tokio::time::timeout(
        Duration::from_secs(5),
        orch.fleet.operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Acquire {
                request: Box::new(unrelated),
            },
        ),
    )
    .await
    .expect("an unrelated environment's acquisition must not wait behind a wedged one");
    assert!(matches!(answered, ResidencyResult::Failed { .. }));
    drop(held);
}

#[tokio::test]
async fn executor_restart_configures_a_cell_in_the_submission_that_consumes_it() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (first_sender, first_executor) = mpsc::unbounded_channel();
    let first_generation = orch.fleet.attach_executor(first_sender);
    drop(first_executor);

    let (replacement_sender, mut replacement_executor) = mpsc::unbounded_channel();
    let replacement_generation = orch.fleet.attach_announced_executor(replacement_sender);
    assert!(replacement_generation > first_generation);

    let answering_fleet = orch.fleet.clone();
    let answer = cairn_common::task::spawn(async move {
        let (config, request) = loop {
            match replacement_executor.recv().await {
                Some(ExecutorMessage::DrainModeRequest { .. }) => continue,
                Some(ExecutorMessage::Offer { entry_id, .. }) => {
                    answering_fleet.handle_executor_message(
                        COLOCATED_EXECUTOR_ID,
                        replacement_generation,
                        ExecutorMessage::Claim { entry_id },
                    );
                    continue;
                }
                Some(ExecutorMessage::Granted {
                    config,
                    request,
                    batch: None,
                    ..
                }) => break (config, request),
                other => {
                    panic!("a cell must carry runtime config in its grant, got {other:?}")
                }
            }
        };
        assert_eq!(config.project_id, request.project_id);
        answering_fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            replacement_generation,
            ExecutorMessage::Result {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                outcome: CellOutcome::Cancelled {
                    request_id: request.request_id,
                    attempt_id: request.attempt_id,
                },
            },
        );
    });

    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    let result = orch.fleet.submit(&orch, request).await;
    answer.await.unwrap();
    assert!(matches!(result, CellOutcome::Cancelled { .. }));
}

#[test]
fn interrupted_dev_readmission_preserves_the_established_route() {
    let pool = open_test_fleet();
    pool.lock_connections().extend([
        answering_fleet_entry("first", "macos", 0, &[]),
        answering_fleet_entry("second", "macos", 0, &[]),
    ]);
    let mut request = dev_instance_request("lease");
    let established = ResidencyRoute {
        holder: request.holder.clone(),
        repository: request.repository.clone(),
        executor_id: "first".into(),
        pending: false,
    };
    pool.update_residency_routes(|routes| {
        routes.insert(
            (
                established.executor_id.clone(),
                established.holder.storage_key(),
            ),
            established.clone(),
        );
    })
    .unwrap();

    let pending = ResidencyRoute {
        pending: true,
        ..established
    };
    pool.reserve_pending_residency_route(pending.clone())
        .unwrap();
    pool.clear_pending_residency_route(&pending);

    assert_eq!(
        pool.resolve_residency_acquire_route(&mut request)
            .unwrap()
            .unwrap()
            .executor_id,
        "first"
    );
    request.dev_home_actor = Some(cairn_common::dev_instance_home::LaunchActor::Operator);
    request.explicit_executor_name = Some("second".into());
    assert!(matches!(
        pool.resolve_residency_acquire_route(&mut request),
        Err(ResidencyResult::Failed {
            kind: ResidencyFailureKind::ConflictingDeclaration,
            ..
        })
    ));
}

fn answering_fleet_entry(
    id: &str,
    os: &str,
    load: usize,
    warm: &[&str],
) -> (String, ExecutorConnectionState) {
    fleet_entry_at(id, os, load, warm, unix_time_ms())
}

#[tokio::test]
async fn an_unnamed_placement_waits_only_for_the_first_colocated_attach() {
    let pool = open_test_fleet();
    assert!(
        !pool
            .wait_for_first_colocated_attach(std::time::Duration::from_millis(20))
            .await
    );

    let waiting = {
        let pool = pool.clone();
        cairn_common::task::spawn(async move {
            pool.wait_for_first_colocated_attach(std::time::Duration::from_secs(60))
                .await
        })
    };
    tokio::task::yield_now().await;
    let (sender, _inbox) = mpsc::unbounded_channel();
    let link = pool.attach_executor_with_toolchains(sender, &["bun"]);
    assert!(waiting.await.unwrap());

    assert!(pool.disconnect_advertised_executor(COLOCATED_EXECUTOR_ID, link));
    assert!(
        pool.wait_for_first_colocated_attach(std::time::Duration::ZERO)
            .await,
        "a later absence is placement's to route around"
    );
}

fn pool_with_a_silent_home(
    quiet_ms: u64,
) -> (
    Fleet,
    ResidencyAcquireRequest,
    mpsc::UnboundedReceiver<ExecutorMessage>,
) {
    let pool = open_test_fleet();
    pool.declare_enrolled_remote("bbs", "bbs", "linux", "x86_64");
    let (sender, inbox) = mpsc::unbounded_channel();
    let (id, mut entry) = fleet_entry("bbs", "linux", 0, &[]);
    entry.sender = sender;
    entry.last_progress_unix_ms = unix_time_ms().saturating_sub(quiet_ms);
    let mut cell = materialization_read_cell("bbs-home", "silent");
    cell.occupancy.processes.insert(
        "terminal:dev".into(),
        cairn_common::executor_protocol::ResidentProcess {
            recorded_descendants: Vec::new(),
            generation: 1,
            kind: cairn_common::executor_protocol::ResidentProcessKind::Terminal {
                slug: "dev".into(),
            },
            spec: None,
            status: cairn_common::executor_protocol::ResidentProcessStatus::Starting,
            reservation: None,
            live_usage: None,
            charge: None,
        },
    );
    Arc::make_mut(&mut entry.snapshot).cells = vec![cell];
    pool.lock_connections().insert(id, entry);
    pool.lock_connections()
        .extend([answering_fleet_entry("second", "linux", 0, &[])]);
    let request = fleet_residency_request(ResidencyHolder::Job {
        job_id: "silent".into(),
    });
    pool.residency_routes.lock().unwrap().insert(
        ("bbs".into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: "bbs".into(),
            pending: false,
        },
    );
    (pool, request, inbox)
}

#[test]
fn a_silent_home_still_in_the_connection_table_is_evicted_after_the_lease_grace() {
    let (pool, mut request, mut inbox) =
        pool_with_a_silent_home(ENVIRONMENT_LEASE_GRACE_MS + 1_000);

    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(pool.residency_routes.lock().unwrap().is_empty());
    let eviction = pool
        .take_environment_eviction(&request.holder)
        .expect("the loss is reported");
    assert_eq!(eviction.executor, "bbs");
    assert!(matches!(
        eviction.cause,
        EvictionCause::Silent { generation: 1, silent_ms } if silent_ms > ENVIRONMENT_LEASE_GRACE_MS
    ));
    assert_eq!(eviction.lost_processes, vec!["terminal `dev`".to_string()]);

    let timeline = pool.enrolled_remotes.lock().unwrap()["bbs"]
        .connection_timeline
        .clone();
    let evicted = timeline
        .iter()
        .find(|transition| transition.phase == RemoteConnectionPhase::EnvironmentEvicted)
        .expect("the executors page records the eviction");
    assert_eq!(evicted.generation, Some(1));
    evicted.reason.as_deref().unwrap();

    assert!(matches!(
        inbox.try_recv(),
        Ok(ExecutorMessage::ResidencyRequest {
            operation: ResidencyOperation::Release { .. },
            ..
        })
    ));
}

#[test]
fn a_silent_home_within_the_grace_is_held_and_says_when_it_will_be_rebuilt() {
    let (pool, mut request, _inbox) =
        pool_with_a_silent_home(EXECUTOR_PROGRESS_FRESHNESS_MS + 17_000);

    let refusal = pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap_err();
    let ResidencyResult::Failed {
        kind,
        diagnostic,
        cell_outcome,
        ..
    } = &refusal
    else {
        panic!("a home inside its grace refuses with a classified failure");
    };
    assert_eq!(*kind, ResidencyFailureKind::Admission);
    assert!(
        diagnostic.contains("(bbs) is connected but has not answered for 1m32s"),
        "{diagnostic}"
    );
    assert!(placement::classify_residency_failure(
        kind,
        cell_outcome.as_deref(),
        pool.residency_link_restoration(&request.holder)
    )
    .is_capacity());
    assert_eq!(pool.residency_routes.lock().unwrap().len(), 1);
    assert!(pool.take_environment_eviction(&request.holder).is_none());
}

#[test]
fn a_silent_route_beside_a_live_one_yields_to_the_live_one() {
    let (pool, mut request, _inbox) =
        pool_with_a_silent_home(EXECUTOR_PROGRESS_FRESHNESS_MS + 1_000);
    pool.residency_routes.lock().unwrap().insert(
        ("second".into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: "second".into(),
            pending: false,
        },
    );

    let selected = pool
        .resolve_residency_acquire_route(&mut request)
        .expect("no conflicting declaration")
        .expect("the answering machine holds the environment");
    assert_eq!(selected.executor_id, "second");
    let routes = pool.residency_routes.lock().unwrap();
    assert_eq!(routes.len(), 1);
    assert_eq!(routes.values().next().unwrap().executor_id, "second");
}

#[test]
fn a_returning_executor_releases_an_environment_that_moved_while_it_was_away() {
    let pool = open_test_fleet();
    pool.lock_connections()
        .insert("second".into(), fleet_entry("second", "linux", 0, &[]).1);
    let holder = ResidencyHolder::Job {
        job_id: "moved".into(),
    };
    pool.residency_routes.lock().unwrap().insert(
        ("second".into(), holder.storage_key()),
        ResidencyRoute {
            holder: holder.clone(),
            repository: fleet_residency_request(holder.clone()).repository,
            executor_id: "second".into(),
            pending: false,
        },
    );

    let (returning, mut inbox) = mpsc::unbounded_channel();
    let (id, mut entry) = fleet_entry("first", "linux", 0, &[]);
    entry.sender = returning;
    let generation = entry.generation;
    pool.lock_connections().insert(id, entry);
    assert!(pool.set_executor_snapshot(
        "first",
        generation,
        FleetSnapshot {
            cells: vec![materialization_read_cell("leftover-cell", "moved")],
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
    ));

    let routes = pool.residency_routes.lock().unwrap();
    assert_eq!(routes.len(), 1);
    assert_eq!(routes.values().next().unwrap().executor_id, "second");
    drop(routes);
    assert!(matches!(
        inbox.try_recv(),
        Ok(ExecutorMessage::ResidencyRequest {
            operation: ResidencyOperation::Release { .. },
            ..
        })
    ));
}

fn pool_with_home_on_an_absent_remote() -> (Fleet, ResidencyHolder) {
    let pool = open_test_fleet();
    let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]);
    local.colocated = true;
    pool.lock_connections().insert(local_id, local);
    pool.declare_enrolled_remote("bglab-mac", "bglab-mac", "macos", "aarch64");
    let holder = ResidencyHolder::Job {
        job_id: "reconnecting".into(),
    };
    pool.residency_routes.lock().unwrap().insert(
        ("bglab-mac".into(), holder.storage_key()),
        ResidencyRoute {
            holder: holder.clone(),
            repository: fleet_residency_request(holder.clone()).repository,
            executor_id: "bglab-mac".into(),
            pending: false,
        },
    );
    (pool, holder)
}

#[test]
fn an_absent_home_is_predicted_where_its_route_says_not_on_the_colocated_machine() {
    let (pool, holder) = pool_with_home_on_an_absent_remote();
    assert_eq!(
        pool.predicted_job_home(&holder),
        Some(PredictedJobHome {
            executor_id: "bglab-mac".into(),
            recorded: true,
        })
    );
    let named = |name: &str| ExecutorSelector {
        name: Some(name.into()),
        ..ExecutorSelector::default()
    };
    assert_eq!(
        pool.recorded_executor_satisfies_selector("bglab-mac", &named("local")),
        Some(false),
        "a verdict batch for local detaches instead of waiting on bglab-mac"
    );
    assert_eq!(
        pool.recorded_executor_satisfies_selector("bglab-mac", &named("bglab-mac")),
        Some(true),
        "a batch naming the terminal's own machine stays home"
    );
    let toolchains = ExecutorSelector {
        required_toolchains: vec!["rust".into()],
        ..ExecutorSelector::default()
    };
    assert_eq!(
        pool.recorded_executor_satisfies_selector("bglab-mac", &toolchains),
        None,
        "what only a live advertisement can say is unknown, not a mismatch"
    );
}

#[test]
fn with_no_route_the_prediction_is_an_unrecorded_colocated_guess() {
    let pool = open_test_fleet();
    let (local_id, mut local) = fleet_entry(COLOCATED_EXECUTOR_ID, "macos", 0, &[]);
    local.colocated = true;
    pool.lock_connections().insert(local_id, local);
    let holder = ResidencyHolder::Job {
        job_id: "fresh".into(),
    };
    assert_eq!(
        pool.predicted_job_home(&holder),
        Some(PredictedJobHome {
            executor_id: COLOCATED_EXECUTOR_ID.into(),
            recorded: false,
        })
    );
}

#[test]
fn duplicate_fleet_lifetime_snapshots_fail_closed() {
    let pool = open_test_fleet();
    pool.lock_connections().extend([
        answering_fleet_entry("first", "linux", 0, &[]),
        answering_fleet_entry("second", "linux", 0, &[]),
    ]);
    let mut request = dev_instance_request("lease");
    let mut routes = pool.residency_routes.lock().unwrap();
    for executor_id in ["first", "second"] {
        routes.insert(
            (executor_id.into(), "lease".into()),
            ResidencyRoute {
                holder: request.holder.clone(),
                repository: request.repository.clone(),
                executor_id: executor_id.into(),
                pending: false,
            },
        );
    }
    drop(routes);
    assert!(matches!(
        pool.resolve_residency_acquire_route(&mut request),
        Err(ResidencyResult::Failed {
            kind: ResidencyFailureKind::ConflictingDeclaration,
            ..
        })
    ));
}

async fn residency_grant_on_remote(
    orch: &Orchestrator,
    remote: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    generation: u64,
    job: &str,
) -> PersistentCellState {
    let request = residency_queue_request(job);
    let (result, ()) = tokio::join!(
        orch.fleet.operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Acquire {
                request: Box::new(request.clone())
            }
        ),
        async {
            let entry = residency_queue_offer(remote).await;
            orch.fleet.handle_executor_message(
                "remote",
                generation,
                ExecutorMessage::Claim {
                    entry_id: entry.clone(),
                },
            );
            let (correlation, granted) = residency_queue_grant(remote, Some(&entry)).await;
            residency_queue_reply(&orch.fleet, "remote", generation, correlation, &granted);
        }
    );
    let ResidencyResult::State { cell } = result else {
        panic!("the acquisition is granted: {result:?}");
    };
    cell
}

fn residency_fence_of(cell: &PersistentCellState) -> ResidencyFence {
    let residency = cell.residency.as_ref().unwrap();
    ResidencyFence {
        holder: residency.holder.clone(),
        incarnation_id: residency.incarnation_id.clone(),
        cell_epoch: cell.cell_epoch,
    }
}

async fn residency_stop_routed_to(
    orch: &Orchestrator,
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
    executor: &str,
    generation: u64,
    cell: &PersistentCellState,
) -> ResidencyResult {
    let fence = residency_fence_of(cell);
    let (result, ()) = tokio::join!(
        orch.fleet.operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::StopProcess {
                fence: fence.clone(),
                process_key: "svc".into(),
            }
        ),
        async {
            let correlation_id = match residency_queue_frame(receiver).await {
                ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    operation: ResidencyOperation::StopProcess { fence: sent, .. },
                    ..
                } => {
                    assert_eq!(sent, fence);
                    correlation_id
                }
                other => panic!("the stop goes out on {executor}'s link: {other:?}"),
            };
            orch.fleet.handle_executor_message(
                executor,
                generation,
                ExecutorMessage::ResidencyResponse {
                    correlation_id,
                    result: ResidencyResult::State { cell: cell.clone() },
                },
            );
        }
    );
    result
}

#[tokio::test]
async fn a_snapshot_older_than_the_grant_keeps_the_grants_route() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let cell = residency_grant_on_remote(&orch, &mut remote, generation, "stale").await;
        let key = (
            "remote".to_string(),
            cell.residency.as_ref().unwrap().holder.storage_key(),
        );
        orch.fleet.handle_executor_message(
            "remote",
            generation,
            ExecutorMessage::SnapshotUpdated {
                snapshot: FleetSnapshot::default(),
                health: ExecutorSubstrateReport::default(),
            },
        );
        assert!(orch
            .fleet
            .residency_routes
            .lock()
            .unwrap()
            .contains_key(&key));
        assert!(orch.fleet.granted_cells.lock().unwrap().contains_key(&key));
        let result =
            residency_stop_routed_to(&orch, &mut remote, "remote", generation, &cell).await;
        assert!(
            matches!(result, ResidencyResult::State { .. }),
            "{result:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn a_route_recorded_only_by_a_report_routes_to_its_executor() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let mut cell = materialization_read_cell("reported-cell", "reported");
        cell.executor_id = "remote".into();
        orch.fleet.handle_executor_message(
            "remote",
            generation,
            ExecutorMessage::SnapshotUpdated {
                snapshot: FleetSnapshot {
                    cells: vec![cell.clone()],
                    ..FleetSnapshot::default()
                },
                health: ExecutorSubstrateReport::default(),
            },
        );
        assert!(orch.fleet.granted_cells.lock().unwrap().is_empty());
        let result =
            residency_stop_routed_to(&orch, &mut remote, "remote", generation, &cell).await;
        assert!(
            matches!(result, ResidencyResult::State { .. }),
            "{result:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn residency_reattachment_to_a_released_environment_is_placed_through_the_queue() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let request = residency_queue_request("released");
        let (first, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(request.clone())
                }
            ),
            async {
                let entry = residency_queue_offer(&mut remote).await;
                orch.fleet.handle_executor_message(
                    "remote",
                    generation,
                    ExecutorMessage::Claim {
                        entry_id: entry.clone(),
                    },
                );
                let (correlation, granted) =
                    residency_queue_grant(&mut remote, Some(&entry)).await;
                residency_queue_reply(&orch.fleet, "remote", generation, correlation, &granted);
            }
        );
        assert!(matches!(first, ResidencyResult::State { .. }), "{first:?}");
        assert_eq!(orch.fleet.residency_routes.lock().unwrap().len(), 1);

        let mut again = request.clone();
        again.waiting_since_unix_ms = unix_time_ms();
        again.wait_horizon_unix_ms = unix_time_ms() + 10_000;
        let (second, ()) = tokio::join!(
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::Acquire {
                    request: Box::new(again.clone())
                }
            ),
            async {
                let (correlation, reattach) = residency_queue_grant(&mut remote, None).await;
                assert_eq!(reattach.holder, request.holder);
                orch.fleet.handle_executor_message(
                    "remote",
                    generation,
                    ExecutorMessage::ResidencyResponse {
                        correlation_id: correlation,
                        result: residency_core_failure(
                            ResidencyFailureKind::NotFound,
                            "residency acquisition cannot converge; the runner must place this acquisition through the execution queue",
                            None,
                        ),
                    },
                );
                let entry = residency_queue_offer(&mut remote).await;
                assert!(
                    orch.fleet.residency_routes.lock().unwrap().is_empty(),
                    "the route to the released environment is forgotten"
                );
                orch.fleet.handle_executor_message(
                    "remote",
                    generation,
                    ExecutorMessage::Claim {
                        entry_id: entry.clone(),
                    },
                );
                let (correlation, granted) =
                    residency_queue_grant(&mut remote, Some(&entry)).await;
                residency_queue_reply(&orch.fleet, "remote", generation, correlation, &granted);
            }
        );
        assert!(matches!(second, ResidencyResult::State { .. }), "{second:?}");
        assert_eq!(orch.fleet.residency_routes.lock().unwrap().len(), 1);
        assert_eq!(orch.fleet.queue.len(), 0);
    })
    .await;
}

fn record(pool: &Fleet, id: &str) -> bool {
    pool.record_preparation_refusal(id, "p", SETUP, "bun install", "bun", "bun: not found")
}

fn home_route(pool: &Fleet, id: &str, request: &ResidencyAcquireRequest) {
    pool.residency_routes.lock().unwrap().insert(
        (id.to_string(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: request.repository.clone(),
            executor_id: id.to_string(),
            pending: false,
        },
    );
}

#[test]
fn a_home_that_cannot_prepare_its_project_is_rebuilt_elsewhere() {
    for predictive in [false, true] {
        let pool = open_test_fleet();
        let (id, mut entry) = answering_fleet_entry("bgsrv-ub2", "linux", 0, &[]);
        advertising(&mut entry, if predictive { &[] } else { &["bun"] });
        pool.lock_connections().insert(id.clone(), entry);
        pool.known_project_requirements
            .lock()
            .unwrap()
            .insert("p".into(), project_needs(&["bun"], &[]));
        if !predictive {
            assert!(record(&pool, &id));
        }
        let mut request = fleet_residency_request(ResidencyHolder::Job {
            job_id: "general".into(),
        });
        home_route(&pool, &id, &request);

        assert!(pool
            .resolve_residency_acquire_route(&mut request)
            .unwrap()
            .is_none());
        assert!(pool.residency_routes.lock().unwrap().is_empty());
        let eviction = pool
            .take_environment_eviction(&request.holder)
            .expect("the eviction is reported");
        let EvictionCause::CannotPrepareProject { project_id, detail } = eviction.cause else {
            panic!("{eviction:?}");
        };
        assert_eq!(project_id, "p");
        assert!(
            detail.contains(if predictive {
                "requires bun"
            } else {
                "`bun` is not on"
            }),
            "{detail}"
        );
    }
}

#[test]
fn a_branch_owned_failure_a_live_checkout_or_an_unknown_setup_keeps_its_home() {
    for case in ["bad-branch", "live", "unknown-setup"] {
        let pool = open_test_fleet();
        let (id, mut entry) = answering_fleet_entry("bglab-mac", "linux", 0, &[]);
        advertising(
            &mut entry,
            if case == "bad-branch" { &["bun"] } else { &[] },
        );
        pool.lock_connections().insert(id.clone(), entry);
        if case != "unknown-setup" {
            pool.known_project_requirements
                .lock()
                .unwrap()
                .insert("p".into(), project_needs(&["bun"], &[]));
        }
        match case {
            "bad-branch" => {
                pool.note_preparation_refusal(
                    CellOutcome::Unavailable {
                        reason: CellUnavailableReason::Preparation,
                        diagnostic: "cell preparation command failed: ./scripts/setup.sh\n/bin/sh: 1: ./scripts/setup.sh: not found".into(),
                    },
                    &id,
                    "p",
                    SETUP,
                    true,
                );
            }
            _ => assert!(record(&pool, &id)),
        }
        let mut request = fleet_residency_request(ResidencyHolder::Job {
            job_id: "good-branch".into(),
        });
        if case == "live" {
            request.repository = live_checkout();
        }
        home_route(&pool, &id, &request);
        assert_eq!(
            pool.resolve_residency_acquire_route(&mut request)
                .unwrap()
                .map(|selected| selected.executor_id),
            Some(id.clone()),
            "{case}"
        );
        assert_eq!(pool.residency_routes.lock().unwrap().len(), 1, "{case}");
        assert!(
            pool.take_environment_eviction(&request.holder).is_none(),
            "{case}"
        );
    }
}

fn pool_with_a_drained_home(
    live: Option<cairn_common::executor_protocol::ResidentProcessKind>,
    another_machine: bool,
) -> (
    Fleet,
    ResidencyAcquireRequest,
    mpsc::UnboundedReceiver<ExecutorMessage>,
) {
    let pool = open_test_fleet();
    let (sender, inbox) = mpsc::unbounded_channel();
    let (id, mut entry) = answering_fleet_entry("fedora", "linux", 0, &[]);
    entry.sender = sender;
    entry.drained = true;
    let mut cell = materialization_read_cell("fedora-home", "cadence");
    if let Some(kind) = live {
        cell.occupancy.processes.insert(
            "live".into(),
            cairn_common::executor_protocol::ResidentProcess {
                recorded_descendants: Vec::new(),
                generation: 1,
                kind,
                spec: None,
                status: cairn_common::executor_protocol::ResidentProcessStatus::Starting,
                reservation: None,
                live_usage: None,
                charge: None,
            },
        );
    }
    Arc::make_mut(&mut entry.snapshot).cells = vec![cell];
    pool.lock_connections().insert(id.clone(), entry);
    if another_machine {
        pool.lock_connections()
            .extend([answering_fleet_entry("bbs", "linux", 0, &[])]);
    }
    let request = fleet_residency_request(ResidencyHolder::Job {
        job_id: "cadence".into(),
    });
    home_route(&pool, &id, &request);
    (pool, request, inbox)
}

#[test]
fn an_idle_environment_on_a_drained_machine_is_released_and_acquired_elsewhere() {
    let (pool, mut request, mut inbox) = pool_with_a_drained_home(None, true);

    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(pool.residency_routes.lock().unwrap().is_empty());
    assert!(matches!(
        inbox.try_recv(),
        Ok(ExecutorMessage::ResidencyRequest {
            operation: ResidencyOperation::Release { .. },
            ..
        })
    ));
    let eviction = pool
        .take_environment_eviction(&request.holder)
        .expect("the move is reported");
    assert_eq!(eviction.executor, "fedora");
    assert_eq!(eviction.cause, EvictionCause::Drained);
    assert!(eviction.lost_processes.is_empty());

    let placement = residency_placement_request(&request);
    let now = unix_time_ms();
    let connections = pool.lock_connections();
    assert_eq!(
        candidate_rejection(&connections["fedora"], PlacementScope::of(&placement), now),
        Some(PlacementRejectionReason::Drained)
    );
    assert_eq!(
        candidate_rejection(&connections["bbs"], PlacementScope::of(&placement), now),
        None
    );
    drop(connections);
    assert!(pool.drained_home_holding(&request.holder).is_none());
}

#[test]
fn a_batch_does_not_bind_a_drained_home_or_restore_its_released_route() {
    for draining in [false, true] {
        let (pool, mut request, mut inbox) = pool_with_a_drained_home(None, true);
        let (generation, mut snapshot, health) = {
            let mut connections = pool.lock_connections();
            let entry = connections.get_mut("fedora").unwrap();
            let occupancy = &mut Arc::make_mut(&mut entry.snapshot).cells[0].occupancy;
            if draining {
                occupancy.draining = Some(Default::default());
            } else {
                occupancy.command = Some(cairn_common::executor_protocol::ActiveCellRequest {
                    executor_id: "fedora".into(),
                    request_id: "running".into(),
                    attempt_id: "attempt".into(),
                    command: "build".into(),
                    command_class: Default::default(),
                    owner: None,
                    priority: CellPriority::AgentInteractive,
                    requesting_job_id: None,
                    affinity_key: None,
                    queued_at_unix_ms: 1,
                    started_at_unix_ms: Some(2),
                    stage: None,
                    resource_reservation: Default::default(),
                    learned_estimate: None,
                    subscriber_count: 1,
                });
            }
            (
                entry.generation,
                (*entry.snapshot).clone(),
                (*entry.health).clone(),
            )
        };
        assert!(pool
            .resolve_residency_acquire_route(&mut request)
            .unwrap()
            .is_none());
        assert!(matches!(
            inbox.try_recv(),
            Ok(ExecutorMessage::ResidencyRequest {
                operation: ResidencyOperation::Release { .. },
                ..
            })
        ));
        assert!(
            inbox.try_recv().is_err(),
            "no command or process is cancelled"
        );
        pool.set_executor_snapshot("fedora", generation, snapshot.clone(), health.clone());
        assert!(pool.residency_routes.lock().unwrap().is_empty());
        home_route(&pool, "bbs", &request);
        pool.set_executor_snapshot("fedora", generation, snapshot.clone(), health.clone());
        assert_eq!(
            pool.resolve_residency_acquire_route(&mut request)
                .unwrap()
                .unwrap()
                .executor_id,
            "bbs"
        );
        assert_eq!(pool.residency_routes.lock().unwrap().len(), 1);
        assert!(
            inbox.try_recv().is_err(),
            "no repeated release while the batch finishes"
        );
        snapshot.cells.clear();
        pool.set_executor_snapshot("fedora", generation, snapshot, health);
        assert!(pool.releasing_residencies.lock().unwrap().is_empty());
    }
}

#[test]
fn a_named_drained_home_is_not_withdrawn() {
    let (pool, mut request, mut inbox) = pool_with_a_drained_home(None, true);
    request.executor = Some(ExecutorSelector {
        name: Some("fedora".into()),
        ..Default::default()
    });
    assert_eq!(
        pool.resolve_residency_acquire_route(&mut request)
            .unwrap()
            .unwrap()
            .executor_id,
        "fedora"
    );
    assert!(inbox.try_recv().is_err());
}

#[test]
fn a_live_process_keeps_its_environment_on_a_drained_machine_and_says_so() {
    use cairn_common::executor_protocol::ResidentProcessKind;
    for kind in [
        ResidentProcessKind::Terminal { slug: "dev".into() },
        ResidentProcessKind::Repl {
            slug: "python".into(),
        },
    ] {
        let (pool, mut request, mut inbox) = pool_with_a_drained_home(Some(kind), true);

        assert_eq!(
            pool.resolve_residency_acquire_route(&mut request)
                .unwrap()
                .map(|selected| selected.executor_id),
            Some("fedora".to_string())
        );
        assert_eq!(pool.residency_routes.lock().unwrap().len(), 1);
        assert!(inbox.try_recv().is_err(), "nothing is released");
        assert!(pool.take_environment_eviction(&request.holder).is_none());

        pool.drained_home_holding(&request.holder)
            .expect("the batch is told it is on a drained machine");
        let mut pinned = residency_placement_request(&request);
        pinned.pinned_executor_id = Some("fedora".into());
        assert_eq!(
            candidate_rejection(
                &pool.lock_connections()["fedora"],
                PlacementScope::of(&pinned),
                unix_time_ms()
            ),
            Some(PlacementRejectionReason::Drained)
        );
    }
}

#[test]
fn an_environment_nothing_else_can_take_stays_on_a_drained_machine() {
    for case in ["alone", "live-checkout"] {
        let (pool, mut request, mut inbox) = pool_with_a_drained_home(None, case != "alone");
        if case == "live-checkout" {
            request.repository = live_checkout();
            pool.residency_routes.lock().unwrap().clear();
            home_route(&pool, "fedora", &request);
        }
        assert_eq!(
            pool.resolve_residency_acquire_route(&mut request)
                .unwrap()
                .map(|selected| selected.executor_id),
            Some("fedora".to_string()),
            "{case}"
        );
        assert!(inbox.try_recv().is_err(), "{case}");
        assert!(
            pool.take_environment_eviction(&request.holder).is_none(),
            "{case}"
        );
    }
}

#[tokio::test]
async fn residency_queue_duplicate_horizon_names_live_entry_and_state() {
    residency_queue_scenario(async {
            let temp = tempfile::tempdir().unwrap();
            let orch = test_orchestrator(temp.path()).await;
            let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
            let request = residency_queue_request("horizon");
            let (winner, ()) = tokio::join!(
                orch.fleet.operate_residency(orch.residency_ports().as_ref(), ResidencyOperation::Acquire { request: Box::new(request.clone()) }),
                async {
                    let entry = residency_queue_offer(&mut remote).await;
                    let mut duplicate = request.clone();
                    duplicate.wait_horizon_unix_ms = unix_time_ms() + 30;
                    let result = orch.fleet.operate_residency(orch.residency_ports().as_ref(), ResidencyOperation::Acquire { request: Box::new(duplicate) }).await;
                    assert!(matches!(result, ResidencyResult::Failed { ref diagnostic, .. } if diagnostic.contains(&entry) && diagnostic.contains("Offered") && diagnostic.contains("wait horizon")), "{result:?}");
                    assert_eq!(orch.fleet.queue.len(), 1, "duplicate expiry must not remove winner");
                    orch.fleet.handle_executor_message("remote", generation, ExecutorMessage::Claim { entry_id: entry.clone() });
                    let (correlation, granted) = residency_queue_grant(&mut remote, Some(&entry)).await;
                    residency_queue_reply(&orch.fleet, "remote", generation, correlation, &granted);
                }
            );
            assert!(matches!(winner, ResidencyResult::State { .. }), "{winner:?}");
        }).await;
}

#[tokio::test]
async fn a_grant_on_a_retired_link_is_refused_naming_the_routing_case() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let cell = residency_grant_on_remote(&orch, &mut remote, generation, "retired").await;
        let key = (
            "remote".to_string(),
            cell.residency.as_ref().unwrap().holder.storage_key(),
        );
        assert!(orch.fleet.disconnect_advertised_executor_with_origin(
            "remote",
            generation,
            ExecutorDisconnectOrigin::RunnerInitiated
        ));
        residency_stop_refusal(&orch, &cell).await;

        let (next_generation, _next) = residency_queue_attach(&orch.fleet, "remote");
        assert_ne!(next_generation, generation);
        assert_eq!(
            residency_stop_refusal(&orch, &cell).await,
            "remote's latest report no longer carries this execution environment"
        );
        orch.fleet.handle_executor_message(
            "remote",
            next_generation,
            ExecutorMessage::SnapshotUpdated {
                snapshot: FleetSnapshot::default(),
                health: ExecutorSubstrateReport::default(),
            },
        );
        assert!(!orch.fleet.granted_cells.lock().unwrap().contains_key(&key));
        assert!(!orch
            .fleet
            .residency_routes
            .lock()
            .unwrap()
            .contains_key(&key));
        assert_eq!(
            residency_stop_refusal(&orch, &cell).await,
            "no executor holds a route to this execution environment"
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_home_lands_off_platform_when_nothing_else_can_take_it() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut only) =
            residency_queue_attach_on(&orch.fleet, "only", another_platform());
        let request = residency_queue_untargeted("thread");
        let prices = HomePrices {
            home_affinity: Some(orch.fleet.thread_home_affinity(&request.holder)),
            scratch_sync: None,
            fenced_spawn: false,
            hosted_work: None,
        };
        let (placed, ()) = tokio::join!(
            orch.fleet.acquire_priced_home(
                orch.residency_ports().as_ref(),
                request.clone(),
                prices
            ),
            residency_queue_accepts(&orch.fleet, "only", generation, &mut only)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "priced, not pinned: {placed:?}"
        );
        assert_eq!(
            orch.fleet.residency_route_executor(&request.holder),
            Some("only".to_string())
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_thread_home_prefers_the_runners_platform_over_a_fresh_machine() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (_, mut fresh) = residency_queue_attach_on(&orch.fleet, "a-fresh", another_platform());
        let (runner_generation, mut runner) =
            residency_queue_attach_on(&orch.fleet, "b-runners", std::env::consts::OS);
        let request = residency_queue_untargeted("thread");
        let prices = HomePrices {
            home_affinity: Some(orch.fleet.thread_home_affinity(&request.holder)),
            scratch_sync: None,
            fenced_spawn: false,
            hosted_work: None,
        };
        let (placed, ()) = tokio::join!(
            orch.fleet.acquire_priced_home(
                orch.residency_ports().as_ref(),
                request.clone(),
                prices
            ),
            residency_queue_accepts(&orch.fleet, "b-runners", runner_generation, &mut runner)
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "{placed:?}"
        );
        assert_never_offered(&mut fresh, "the machine that just attached");
        assert_eq!(
            orch.fleet
                .thread_home_affinity(&request.holder)
                .previous_executor_id,
            Some("b-runners".to_string()),
            "the machine that answered is the thread's previous home from here on"
        );
    })
    .await;
}

fn another_platform() -> &'static str {
    match std::env::consts::OS {
        "linux" => "macos",
        _ => "linux",
    }
}

async fn residency_stop_refusal(orch: &Orchestrator, cell: &PersistentCellState) -> String {
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::StopProcess {
                fence: residency_fence_of(cell),
                process_key: "svc".into(),
            },
        )
        .await;
    match result {
        ResidencyResult::Failed {
            kind: ResidencyFailureKind::Unavailable,
            diagnostic,
            ..
        } => diagnostic,
        other => panic!("an unroutable operation is refused Unavailable: {other:?}"),
    }
}

#[test]
fn a_job_residency_is_observed_when_it_appears_not_on_every_report() {
    let fleet = open_test_fleet();
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let record = seen.clone();
    fleet.subscribe_job_residency_observed(move |job| record.lock().unwrap().push(job));
    let jobs = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect::<HashSet<_>>();
    fleet.note_reported_job_residencies("a", jobs(&["j1"]));
    fleet.note_reported_job_residencies("a", jobs(&["j1"]));
    fleet.note_reported_job_residencies("a", jobs(&["j1", "j2"]));
    fleet.note_reported_job_residencies("b", jobs(&["j1"]));
    fleet.note_reported_job_residencies("a", jobs(&[]));
    fleet.note_reported_job_residencies("a", jobs(&["j2"]));
    assert_eq!(
        *seen.lock().unwrap(),
        ["j1", "j2", "j1", "j2"],
        "once per appearance on an executor: not per heartbeat, again after it went away"
    );
}

const TEST_CLAIMED_SILENCE_MS: u64 = 300;

#[tokio::test]
async fn retiring_offered_work_before_its_grant_ends_it_and_tells_the_machine() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let request = provenance_request();
    let old: RequestIdentity = (request.request_id.clone(), request.attempt_id.clone());
    let newer: RequestIdentity = ("successor".into(), "successor-attempt".into());
    orch.fleet
        .purposes
        .lock()
        .unwrap()
        .admit(debt_key(), old.clone(), 10);
    let (_generation, submitting, mut machine, offered) = offered_and_held(&orch).await;

    let admission = orch
        .fleet
        .purposes
        .lock()
        .unwrap()
        .admit(debt_key(), newer.clone(), 20);
    assert!(matches!(admission, purpose::Admission::Replaced { .. }));
    orch.fleet.retire_item(&old, CancelCause::Superseded);

    let executed = tokio::time::timeout(Duration::from_secs(5), submitting)
        .await
        .expect("retired work the runner holds ends without any machine's help")
        .unwrap();
    assert!(
        matches!(executed.outcome, CellOutcome::Cancelled { .. }),
        "{:?}",
        executed.outcome
    );
    assert!(executed.abandoned_grant.is_none(), "nothing was granted");
    loop {
        match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
            Ok(Some(ExecutorMessage::Lost { entry_id })) => {
                assert_eq!(entry_id, offered);
                break;
            }
            Ok(Some(_)) => continue,
            other => panic!("the machine holding the offer was never told: {other:?}"),
        }
    }
    assert_eq!(orch.fleet.queue.len(), 0);

    orch.fleet
        .settle_leader_purpose(&old, executed.abandoned_grant);
    let gate = tokio::time::timeout(
        Duration::from_secs(5),
        orch.fleet.await_purpose_quiescent(&debt_key(), &newer),
    )
    .await
    .expect("the successor is not held for a death that already happened");
    assert!(matches!(gate, PurposeGate::Clear));
}

#[tokio::test]
async fn cancelling_unclaimed_work_parked_on_an_update_prevents_later_placement() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (sender, mut machine) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    orch.fleet
        .set_update_hold_for_test(COLOCATED_EXECUTOR_ID, true);
    let request = provenance_request();
    let identity = (request.request_id.clone(), request.attempt_id.clone());
    let submitting = scratch_submission_with_stop(&orch, None, false, None).await;
    let entry_id = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(entry) = orch
                .fleet
                .queue
                .with_entry_by_identity(&identity, |entry| entry.id.clone())
            {
                break entry;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the pinned batch is queued");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !std::iter::from_fn(|| machine.try_recv().ok())
            .any(|frame| matches!(frame, ExecutorMessage::Offer { .. })),
        "the pinned batch parks on the update without an offer"
    );
    assert!(orch
        .fleet
        .claimed_executor_of(&request.request_id)
        .is_none());
    assert_eq!(
        orch.fleet.cancel_request(&request.request_id),
        CancelOutcome::Stopping
    );
    let executed = tokio::time::timeout(Duration::from_secs(5), submitting)
        .await
        .expect("an unclaimed cancellation needs no machine confirmation")
        .unwrap();
    assert!(matches!(executed.outcome, CellOutcome::Cancelled { .. }));
    assert!(executed.account.placement.is_none());
    assert!(executed.grant_without_result.is_none());
    assert_eq!(orch.fleet.queue.len(), 0);

    orch.fleet
        .set_update_hold_for_test(COLOCATED_EXECUTOR_ID, false);
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id },
    );
    while let Ok(frame) = machine.try_recv() {
        assert!(
            !matches!(
                frame,
                ExecutorMessage::Offer { .. } | ExecutorMessage::Granted { .. }
            ),
            "cancelled work was dispatched after capacity returned: {frame:?}"
        );
    }
    assert_eq!(orch.fleet.queue.len(), 0);
}

#[tokio::test]
async fn a_request_arriving_under_a_standing_brake_is_journaled_against_it() {
    use cairn_common::executor_protocol::{DeclineReason, RoomClosure, RoomScope};
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    let (sender, _machine) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let held = orch
        .fleet
        .lock_connections()
        .get(COLOCATED_EXECUTOR_ID)
        .and_then(|entry| entry.room.clone())
        .expect("the machine announced a room");
    let mut braked = held.room.clone();
    braked.closures.push(RoomClosure {
        scope: RoomScope::Everything,
        reason: DeclineReason::Pressure,
        detail: Some("measured CPU 94% is over its brake".into()),
        disk: None,
        conditions: Vec::new(),
    });
    orch.fleet
        .record_room(COLOCATED_EXECUTOR_ID, generation, held.seq + 1, braked);

    let request = provenance_request();
    let submitting = scratch_submission_with_stop(&orch, None, true, None).await;
    let row = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            while let Ok(batch) = journal.try_recv() {
                if let Some(row) = batch.into_iter().find(|row| {
                    row.request_id == request.request_id
                        && row.decline_reason.as_deref() == Some("pressure")
                }) {
                    return row;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the standing brake is journaled against the arriving request");
    assert_eq!(row.executor_id.as_deref(), Some(COLOCATED_EXECUTOR_ID));
    let parked = orch.fleet.parked_against(COLOCATED_EXECUTOR_ID);
    assert_eq!(parked.len(), 1);
    assert_eq!(parked[0].request_id, request.request_id);
    assert_eq!(parked[0].holds.len(), 1);

    orch.fleet.cancel_request(&request.request_id);
    let _ = tokio::time::timeout(Duration::from_secs(5), submitting).await;
}

#[tokio::test]
async fn a_batch_stop_before_grant_withdraws_but_after_grant_waits_for_the_machine() {
    for grant_first in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let orch = Arc::new(test_orchestrator(temp.path()).await);
        let granted_homes = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
        let record = granted_homes.clone();
        orch.fleet.subscribe_home_granted(move |job, request| {
            record.lock().unwrap().push((job.into(), request.into()));
        });
        let (sender, mut machine) = mpsc::unbounded_channel();
        let generation = orch.fleet.attach_announced_executor(sender);
        let stop = Arc::new(PlacementStop::default());
        let submitting =
            scratch_submission_with_stop(&orch, Some(stop.clone()), true, Some("home-grant-job"))
                .await;
        let offered = loop {
            match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
                Ok(Some(ExecutorMessage::Offer { entry_id, .. })) => break entry_id,
                Ok(Some(_)) => {}
                other => panic!("expected offer, got {other:?}"),
            }
        };
        orch.fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Claim { entry_id: offered },
        );
        if grant_first {
            loop {
                match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
                    Ok(Some(ExecutorMessage::Granted { .. })) => break,
                    Ok(Some(_)) => {}
                    other => panic!("expected grant, got {other:?}"),
                }
            }
        }
        // WHY: no yield between Claim and stop in the pre-grant case, so the
        // grant gate is exercised even when a claim is already ready.
        stop.stop();
        let request = provenance_request();
        assert_eq!(
            orch.fleet.cancel_request(&request.request_id),
            CancelOutcome::Stopping
        );
        if grant_first {
            loop {
                match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
                    Ok(Some(ExecutorMessage::Cancel { .. })) => break,
                    Ok(Some(_)) => {}
                    other => panic!("expected machine cancel, got {other:?}"),
                }
            }
            assert!(
                !submitting.is_finished(),
                "sending Cancel is not a terminal report"
            );
            assert_eq!(orch.fleet.queue.len(), 1);
            orch.fleet.handle_executor_message(
                COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::Result {
                    request_id: request.request_id.clone(),
                    attempt_id: request.attempt_id.clone(),
                    outcome: CellOutcome::Cancelled {
                        request_id: request.request_id.clone(),
                        attempt_id: request.attempt_id.clone(),
                    },
                },
            );
        }
        let executed = tokio::time::timeout(Duration::from_secs(5), submitting)
            .await
            .expect("the cancellation settles")
            .unwrap();
        assert!(matches!(executed.outcome, CellOutcome::Cancelled { .. }));
        assert_eq!(executed.account.placement.is_some(), grant_first);
        assert!(executed.grant_without_result.is_none());
        assert_eq!(orch.fleet.queue.len(), 0);
        let expected: Vec<(String, String)> = if grant_first {
            vec![("home-grant-job".into(), request.request_id.clone())]
        } else {
            Vec::new()
        };
        assert_eq!(*granted_homes.lock().unwrap(), expected);
        if !grant_first {
            while let Ok(frame) = machine.try_recv() {
                assert!(
                    !matches!(frame, ExecutorMessage::Granted { .. }),
                    "{frame:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn work_retired_before_it_is_queued_never_enters_the_queue() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let request = provenance_request();
    let old: RequestIdentity = (request.request_id.clone(), request.attempt_id.clone());
    orch.fleet
        .purposes
        .lock()
        .unwrap()
        .admit(debt_key(), old.clone(), 10);
    orch.fleet.retire_item(&old, CancelCause::Superseded);

    let executed = tokio::time::timeout(Duration::from_secs(5), scratch_submission(&orch).await)
        .await
        .expect("work retired before queueing ends at once")
        .unwrap();
    assert!(
        matches!(executed.outcome, CellOutcome::Cancelled { .. }),
        "{:?}",
        executed.outcome
    );
    assert_eq!(orch.fleet.queue.len(), 0);
    assert!(!orch.fleet.cancelled_leaders.lock().unwrap().contains(&old));
}

#[tokio::test]
async fn a_grant_the_runner_gave_up_on_leaves_its_question_owed() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let request = provenance_request();
    let item: RequestIdentity = (request.request_id.clone(), request.attempt_id.clone());
    orch.fleet
        .purposes
        .lock()
        .unwrap()
        .admit(debt_key(), item.clone(), 10);
    let (generation, submitting, _machine) = granted_and_held(&orch).await;

    let executed = settled(submitting).await;
    assert!(
        executed.abandoned_grant.is_some(),
        "the silence watchdog ended the wait, not the machine"
    );
    orch.fleet
        .settle_leader_purpose(&item, executed.abandoned_grant);
    let debts = orch.fleet.purpose_debts();
    assert_eq!(debts.len(), 1);
    assert_eq!(
        debts[0].placement.as_ref().map(|p| p.executor_id.as_str()),
        Some(COLOCATED_EXECUTOR_ID)
    );
    assert!(
        matches!(
            &debts[0].confirmation,
            purpose::Confirmation::Unconfirmed {
                reason: purpose::UnconfirmedReason::GrantAbandoned { .. },
                ..
            }
        ),
        "{:?}",
        debts[0].confirmation
    );

    for _ in 0..2 {
        orch.fleet.apply_executor_snapshot(
            COLOCATED_EXECUTOR_ID,
            generation,
            FleetSnapshot::default(),
            ExecutorSubstrateReport::default(),
        );
    }
    assert!(
        orch.fleet.purpose_owes(&debt_key()),
        "a report from the grant's own connection can cross the grant in flight"
    );

    let mut ended = FleetSnapshot::default();
    ended
        .recent_completions
        .push(cairn_fleet::testing::completion_of(&item));
    orch.fleet.apply_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        ended,
        ExecutorSubstrateReport::default(),
    );
    assert!(!orch.fleet.purpose_owes(&debt_key()));
}

#[tokio::test]
async fn a_run_batch_item_report_marks_the_item_running_on_its_live_control() {
    use cairn_core::runs::batches::detached::{self, BatchProgress};
    let dir = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(dir.path()).await;
    let request_id = uuid::Uuid::new_v4().to_string();
    let live = detached::LiveBatch::claim_for_test(&request_id);
    let _claimed = orch.fleet.claim_job_command_for_test(&request_id, "job", 1);
    orch.fleet.runner_contexts.lock().unwrap().insert(
        "run-batch-context".into(),
        RunnerContextEntry::new(
            "run-batch-context",
            &format!("{request_id}:attempt-1"),
            RunnerCallbackContext {
                request: None,
                run_context: None,
                check_status_board: None,
                run_batch_request_id: Some(request_id.clone()),
                live_checkout: false,
                executor_binding: None,
                output: output_guard::RelayedOutput::shared(),
            },
        ),
    );
    orch.fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::ProcessItemStarted {
                runner_context_id: "run-batch-context".into(),
                stream_id: "tool-1:0".into(),
            },
        )
        .await;
    assert!(
        matches!(
            detached::live_progress(&orch, &request_id),
            Some(BatchProgress::Running {
                index: 0,
                total: 1,
                ..
            })
        ),
        "{:?}",
        detached::live_progress(&orch, &request_id)
    );
    orch.fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::ProcessItemStarted {
                runner_context_id: "run-batch-context".into(),
                stream_id: "tool-1:2".into(),
            },
        )
        .await;
    assert!(matches!(
        detached::live_progress(&orch, &request_id),
        Some(BatchProgress::Parallel { running: 2, .. })
    ));
    orch.fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::ProcessItemCompleted {
                runner_context_id: "run-batch-context".into(),
                stream_id: "tool-1:0".into(),
                succeeded: true,
                exit_code: Some(0),
                timed_out: false,
                duration_ms: 1_000,
            },
        )
        .await;
    assert!(matches!(
        detached::live_progress(&orch, &request_id),
        Some(BatchProgress::Running { index: 2, .. })
    ));
    orch.fleet
        .handle_runner_callback(
            &orch,
            RunnerCallback::ProcessItemCompleted {
                runner_context_id: "run-batch-context".into(),
                stream_id: "tool-1:2".into(),
                succeeded: true,
                exit_code: Some(0),
                timed_out: false,
                duration_ms: 1_000,
            },
        )
        .await;
    assert!(matches!(
        detached::live_progress(&orch, &request_id),
        Some(BatchProgress::Placed { .. })
    ));
    live.begin_settling_for_test();
    assert_eq!(
        detached::live_progress(&orch, &request_id),
        Some(BatchProgress::Settling)
    );
    drop(live);
    assert_eq!(detached::live_progress(&orch, &request_id), None);
}

#[tokio::test]
async fn executor_batch_capture_accepts_only_the_granted_link_and_registered_item() {
    use cairn_common::executor_protocol::{BatchOutputFrame, BatchOutputPipe};
    use cairn_core_base::execution_outputs;

    let dir = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(dir.path()).await;
    let pool = &orch.fleet;
    orch.db
        .local
        .execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
           VALUES('p','default','P','p','',1,1);
         INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('i','p',1,'I','merged',1,1);
         INSERT INTO jobs(id,project_id,issue_id,status,created_at,updated_at)
           VALUES('job','p','i','complete',1,1);",
        )
        .await
        .unwrap();
    let owner = cairn_uri::OutputOwner::NodeCallItem {
        project: "p".into(),
        number: 1,
        exec_seq: 1,
        node_id: "builder".into(),
        call: 12,
        item: 4,
    };
    let registration = execution_outputs::BatchCapture::prepare(
        &cairn_core_base::execution_outputs::CaptureRoots::configured(&orch.config_dir),
        &owner,
        "request-1",
        "p",
        "job",
    );
    orch.db
        .local
        .write(move |conn| {
            let registration = registration.clone();
            Box::pin(async move {
                cairn_core::execution::resolution_cleanups::register_output_capture(
                    conn,
                    &registration,
                )
                .await
            })
        })
        .await
        .unwrap();
    insert_bound_relay_context(pool);
    let capture = output_guard::BatchCapture::shared(
        "request-1",
        "attempt-1".into(),
        "tool-1",
        &[Some(owner.clone())],
    )
    .unwrap();
    pool.runner_contexts.lock().unwrap()["context"]
        .context
        .output
        .lock()
        .unwrap()
        .capture = Some(capture.clone());
    {
        let mut capture = capture.lock().await;
        capture.prepare_grant(&orch).await;
        capture.granted = true;
    }
    let frame =
        |stream_id: &str, pipe, sequence, eof, payload: &str| RunnerCallback::ProcessEvent {
            runner_context_id: "context".into(),
            stream_id: stream_id.into(),
            payload: payload.into(),
            frame: Some(BatchOutputFrame {
                pipe,
                invocation: uuid::Uuid::nil(),
                sequence,
                eof,
            }),
        };
    for (generation, stream_id, pipe, sequence, eof, payload) in [
        (
            8,
            "tool-1:0",
            BatchOutputPipe::Stdout,
            1,
            None,
            "wrong generation\n",
        ),
        (
            7,
            "another:0",
            BatchOutputPipe::Stdout,
            1,
            None,
            "wrong stream\n",
        ),
        (7, "tool-1:0", BatchOutputPipe::Stdout, 1, None, "stdout\n"),
        (
            7,
            "tool-1:0",
            BatchOutputPipe::Stdout,
            1,
            None,
            "duplicate\n",
        ),
        (
            7,
            "tool-1:0",
            BatchOutputPipe::Stderr,
            1,
            Some(true),
            "stderr\n",
        ),
        (
            7,
            "tool-1:0",
            BatchOutputPipe::Stdout,
            2,
            Some(true),
            "final\n",
        ),
    ] {
        pool.handle_link_process_output(
            &orch,
            "executor-1",
            generation,
            frame(stream_id, pipe, sequence, eof, payload),
        )
        .await;
    }
    let snapshot = execution_outputs::read_owner(orch.output_access(), &owner, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.capture, "capturing");
    assert_eq!(snapshot.bytes, b"stdout\nstderr\nfinal\n");

    let mut request = targeted_request("linux");
    request.request_id = "request-1".into();
    request.attempt_id = "attempt-1".into();
    let mut outcome = completed_for(&request, "executor-1", 7);
    if let CellOutcome::Completed { output, .. } = &mut outcome {
        *output = r#"[{"exitCode":0}]"#.into();
    }
    capture.lock().await.drain(&orch, &outcome).await;
    let sealed = execution_outputs::read_owner(orch.output_access(), &owner, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sealed.capture, "complete");
    assert_eq!(sealed.exit_code, Some(0));
    assert_eq!(sealed.bytes, snapshot.bytes);
}

#[tokio::test]
async fn upload_authority_follows_a_claim_carried_across_a_link_bounce() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (granted_on, _first_link) = residency_queue_attach(&orch.fleet, "remote");
    let attempt = |request_id: &str| {
        let mut request = provenance_request();
        request.request_id = request_id.into();
        request
    };
    let coordinate = |request: &CellRequest, generation: u64| ObjectTransferCoordinate {
        repository: request.repository.identity(),
        request_id: request.request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        executor_id: "remote".into(),
        connection_generation: generation,
    };
    let (live, cancelling, cancelled, unclaimed) = (
        attempt("live"),
        attempt("cancelling"),
        attempt("cancelled"),
        attempt("unclaimed"),
    );
    let _waiters: Vec<_> = [&live, &cancelling, &cancelled]
        .into_iter()
        .map(|request| {
            let key = (request.request_id.clone(), request.attempt_id.clone());
            claim_entry(&orch.fleet, &key, "remote", granted_on, None)
        })
        .collect();
    for request in [&live, &cancelling, &cancelled, &unclaimed] {
        orch.object_plane
            .authorize_request(request, "remote", granted_on);
    }
    let cancel =
        "cancelled by cairn://p/cairn/8686/1/builder at 00:58 UTC; its commit was discarded";
    for request_id in ["cancelling", "cancelled"] {
        orch.object_plane
            .note_request_refusal(request_id, "attempt", "remote", granted_on, cancel);
    }
    orch.object_plane
        .revoke_request("cancelled", "attempt", "remote", granted_on);

    assert!(orch
        .fleet
        .disconnect_advertised_executor("remote", granted_on));
    let (finished_on, _second_link) = residency_queue_attach(&orch.fleet, "remote");
    assert_ne!(finished_on, granted_on);

    let upload = coordinate(&live, finished_on);
    assert!(
        !orch.object_plane.authorizes(&upload, &live.base_commit),
        "authority stays with the grant's generation until something carries it"
    );
    assert!(
        orch.authorizes_object_transfer(&upload, &live.base_commit),
        "the batch publishes on the link its claim was carried to"
    );
    orch.object_plane
        .revoke_request("live", "attempt", "remote", granted_on);
    assert!(
        orch.authorizes_object_transfer(&upload, &live.base_commit),
        "settlement of the old generation cannot revoke the reattached one"
    );
    orch.object_plane
        .revoke_request("live", "attempt", "remote", finished_on);
    assert!(!orch.authorizes_object_transfer(&upload, &live.base_commit));

    let racing = coordinate(&cancelling, finished_on);
    assert!(orch.authorizes_object_transfer(&racing, &cancelling.base_commit));
    orch.object_plane
        .revoke_request("cancelling", "attempt", "remote", finished_on);
    assert!(!orch.authorizes_object_transfer(&racing, &cancelling.base_commit));
    assert_eq!(orch.object_plane.request_refusal_reason(&racing), cancel);

    let retired = coordinate(&cancelled, finished_on);
    assert!(!orch.authorizes_object_transfer(&retired, &cancelled.base_commit));
    assert_eq!(orch.object_plane.request_refusal_reason(&retired), cancel);

    let stranded = coordinate(&unclaimed, finished_on);
    assert!(!orch.authorizes_object_transfer(&stranded, &unclaimed.base_commit));
    let reason = orch.object_plane.request_refusal_reason(&stranded);
    assert!(
        reason.contains(&format!("reattached as generation {finished_on}"))
            && reason.contains(&format!("stayed with generation {granted_on}")),
        "{reason}"
    );
}

fn cache_batch_item(env: Vec<(String, String)>) -> ProcessBatchItem {
    ProcessBatchItem {
        verdict_target: None,
        files: Vec::new(),
        stop_grace_ms: None,
        stated_admission: None,
        header: "item".into(),
        stream_id: "stream:0".into(),
        execution: ProcessBatchExecution::NativeShell,
        program: String::new(),
        args: vec!["cargo build".into()],
        env,
        stdin: None,
        timeout_ms: 1_000,
        command_resource_identity: None,
        verdict_environment_names: Vec::new(),
        silence_bound_ms: 0,
        sandbox_mode: None,
        environment: Default::default(),
    }
}

#[test]
#[allow(clippy::single_element_loop)]
fn residency_acquisition_phases_are_request_scoped_progress() {
    let pool = open_test_fleet();
    let (tx, _rx) = mpsc::unbounded_channel();
    let generation = pool.attach_executor(tx);
    let request_id = "residency-acquire:job";

    for state in [ExecutorSubstrateState::SlotAdoption] {
        let evidence =
            ExecutorSubstrateEvidence::without_queue(state, unix_time_ms(), unix_time_ms());
        assert!(pool.set_executor_snapshot(
            COLOCATED_EXECUTOR_ID,
            generation,
            FleetSnapshot {
                in_flight_residency_operations: HashMap::from([(
                    request_id.into(),
                    evidence.clone(),
                )]),
                ..FleetSnapshot::default()
            },
            ExecutorSubstrateReport::default(),
        ));
        assert_eq!(
            pool.request_substrate_hold(
                COLOCATED_EXECUTOR_ID,
                generation,
                request_id,
                RESIDENCY_ACQUIRE_ATTEMPT_ID,
            ),
            Some(evidence),
        );
    }
}

#[test]
fn executor_level_hold_is_level_readable_for_late_and_concurrent_waiters() {
    let pool = open_test_fleet();
    let (tx, _rx) = mpsc::unbounded_channel();
    let generation = pool.attach_executor(tx);
    let since = unix_time_ms().saturating_sub(10_000);
    let last_progress = since + 5_000;
    let reported = ExecutorSubstrateEvidence::without_queue(
        ExecutorSubstrateState::InitialStorageSweep,
        since,
        last_progress,
    );
    assert!(pool.set_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        FleetSnapshot {
            substrate_state: Some(reported.clone()),
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
    ));

    assert_eq!(
        pool.request_substrate_hold(COLOCATED_EXECUTOR_ID, generation, "late-first", "attempt"),
        Some(reported.clone())
    );
    assert_eq!(
        pool.request_substrate_hold(COLOCATED_EXECUTOR_ID, generation, "late-second", "attempt"),
        Some(reported)
    );
}

#[tokio::test]
async fn malformed_live_setup_config_prevents_executor_submission() {
    let temp = tempfile::tempdir().unwrap();
    let repository = temp.path().join("repo");
    std::fs::create_dir_all(repository.join(".cairn")).unwrap();
    std::fs::write(
        repository.join(".cairn/config.yaml"),
        "setupCommands: [unterminated",
    )
    .unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) \
                 VALUES ('p', 'default', 'Project', 'p', '{}', 1, 1);",
            repository.to_string_lossy()
        ))
        .await
        .unwrap();

    let pool = open_test_fleet();
    let (sender, mut executor) = mpsc::unbounded_channel();
    pool.attach_executor(sender);
    let request = CellRequest {
        cross_verdict_targets: Vec::new(),
        request_id: "malformed-setup".into(),
        attempt_id: "attempt".into(),
        project_id: "p".into(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: repository.to_string_lossy().into_owned(),
        },
        base_commit: "base".into(),
        command: "touch command-ran".into(),
        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
        placement_work_class: cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
        owner: None,
        cwd: String::new(),
        env: Vec::new(),
        priority: CellPriority::ReviewCheck,
        wait_horizon_unix_ms: unix_time_ms() + 5_000,
        waiting_since_unix_ms: 0,
        timeout_ms: 1_000,
        mutation_policy: MutationPolicy::PureVerdict,
        requesting_job_id: None,
        affinity_key: None,
        executor: None,
        pinned_executor_id: None,
        placement_mobility: Default::default(),
        verdict_platforms: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        sealed_workspace_check: None,
        command_resource_identity: None,
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        explicit_executor_name: None,
        resident_executor_id: None,
        home_affinity: None,
        publication: None,
        project_caches: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
    };

    let outcome = pool.submit_execution(&*orch, request, None).await;
    assert!(matches!(
        outcome,
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::Preparation,
            ref diagnostic,
        } if diagnostic.starts_with(PROJECT_CONFIG_REFUSAL)
            && diagnostic.contains("failed to parse project config")
    ));
    assert!(matches!(
        executor.try_recv(),
        Ok(ExecutorMessage::DrainModeRequest { enabled: false, .. })
    ));
    assert!(
        executor.try_recv().is_err(),
        "a request refused during preparation must never reach an executor"
    );
    assert!(!repository.join("command-ran").exists());
}

fn attach_telemetry_test_executor(
    fleet: &Fleet,
    enrolled_name: &str,
) -> (u64, ExecutorAdvertisement) {
    fleet.declare_enrolled_remote("fedora", enrolled_name, "linux", "x86_64");
    let (_, entry) = fleet_entry("fedora", "linux", 0, &[]);
    let mut advertisement = entry.advertisement.into_inner();
    advertisement.identity.device_id = "fedora-device".into();
    let generation = fleet
        .attach_advertised_executor(
            ExecutorHello::simulated(advertisement.clone()),
            entry.sender,
            false,
        )
        .unwrap();
    (generation, advertisement)
}

#[test]
fn publisher_changes_moves_on_attach_and_on_a_new_isolation_verdict_only() {
    use cairn_common::executor_protocol::BuildPrerequisiteStatus;
    let fleet = open_test_fleet();
    let mut changes = fleet.publisher_changes();
    let (generation, mut advertisement) = attach_telemetry_test_executor(&fleet, "fedora");
    assert!(changes.has_changed().unwrap(), "attach moves it");
    changes.mark_unchanged();

    advertisement.observed_at_unix_ms += 30_000;
    advertisement.capabilities.publish_isolation = Some(PublishIsolationEvidence {
        verdict: PublishIsolationVerdict::Pass,
        measured_at_unix_ms: advertisement.observed_at_unix_ms,
        windows_owner_gap: None,
        lines: Vec::new(),
    });
    assert!(fleet.handle_executor_message(
        "fedora",
        generation,
        ExecutorMessage::AdvertisementUpdated {
            advertisement: advertisement.clone(),
        },
    ));
    assert!(changes.has_changed().unwrap(), "a new verdict moves it");
    changes.mark_unchanged();

    advertisement.observed_at_unix_ms += 30_000;
    advertisement.capabilities.build_prerequisites =
        Some(prerequisites(BuildPrerequisiteStatus::Missing));
    assert!(fleet.handle_executor_message(
        "fedora",
        generation,
        ExecutorMessage::AdvertisementUpdated { advertisement },
    ));
    assert!(
        !changes.has_changed().unwrap(),
        "an advertisement with the same verdict does not"
    );
}

#[tokio::test]
async fn a_terminal_running_across_a_runner_restart_teaches_its_kills_and_refuses_the_next() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    orch.db.local.execute(
        "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES ('p', 'default', 'Project', 'p', ?1, 1, 1)",
        [temp.path().to_string_lossy().into_owned()],
    ).await.unwrap();
    let command = "bun run test:rust -p cairn-core";
    let spec = |launch: Option<&str>| -> cairn_common::executor_protocol::ResidentProcessSpec {
        serde_json::from_value(serde_json::json!({
            "program": "/bin/sh",
            "launchCommand": launch,
        }))
        .unwrap()
    };
    let (id, mut entry) = answering_fleet_entry("bgsrv-ub", "linux", 0, &[]);
    entry
        .advertisement
        .make_mut()
        .capabilities
        .memory_budget_bytes = Some(11_042_782_208);
    {
        let health = Arc::make_mut(&mut entry.health);
        health.machine.memory = Measurement::measured(
            unix_time_ms(),
            MachineMemory {
                total_bytes: 13_000_000_000,
                available_bytes: 9 * GIB,
            },
        );
        health.memory_record.standing_bytes = Some(GIB);
        let killed_at = unix_time_ms();
        health.memory_record.oom_kills = [11, 12]
            .into_iter()
            .map(|pid| cairn_common::executor_protocol::OomKillReport {
                victim_unidentified: false,
                killed_at_unix_ms: killed_at,
                pid,
                process_name: Some("rustc".into()),
                footprint_bytes: Some(3 * GIB),
                owner: Some(
                    cairn_common::executor_protocol::LiveUsageSubject::Resident {
                        cell_id: "released-home".into(),
                        process_key: "terminal:tests".into(),
                        generation: 1,
                    },
                ),
                project_id: Some("p".into()),
                command_class: Some(cairn_common::executor_protocol::CellCommandClass::classify(
                    command,
                )),
            })
            .collect();
    }
    let (sender, mut executor) = mpsc::unbounded_channel();
    entry.sender = sender;
    let generation = entry.generation;
    let selected = selected_executor(&entry);
    let context = selected.profile_context();
    let mut cell = materialization_read_cell("ub-home", "builder");
    cell.executor_id = "bgsrv-ub".into();
    let residency = cell.residency.clone().unwrap();
    Arc::make_mut(&mut entry.snapshot).cells = vec![cell.clone()];
    orch.fleet.lock_connections().insert(id, entry);
    orch.fleet.residency_routes.lock().unwrap().insert(
        ("bgsrv-ub".into(), residency.holder.storage_key()),
        ResidencyRoute {
            holder: residency.holder.clone(),
            repository: residency.repository.clone(),
            executor_id: "bgsrv-ub".into(),
            pending: false,
        },
    );
    let start = |key: &str, launch: Option<&str>| ResidencyOperation::StartProcess {
        fence: ResidencyFence {
            holder: residency.holder.clone(),
            incarnation_id: residency.incarnation_id.clone(),
            cell_epoch: cell.cell_epoch,
        },
        process_key: key.into(),
        kind: cairn_common::executor_protocol::ResidentProcessKind::Terminal { slug: key.into() },
        reservation: None,
        process: Box::new(spec(launch)),
    };
    let fleet = orch.fleet.clone();
    let answered = cell.clone();
    let machine = cairn_common::task::spawn(async move {
        for expected in ["terminal:again", "terminal:third", "terminal:shell"] {
            let Some(ExecutorMessage::ResidencyRequest {
                correlation_id,
                operation: ResidencyOperation::StartProcess { process_key, .. },
                ..
            }) = next_work_frame(&mut executor).await
            else {
                panic!("a fitting terminal reaches the executor");
            };
            assert_eq!(process_key, expected);
            fleet.handle_executor_message(
                "bgsrv-ub",
                generation,
                ExecutorMessage::ResidencyResponse {
                    correlation_id,
                    result: ResidencyResult::State {
                        cell: answered.clone(),
                    },
                },
            );
        }
    });
    for key in ["terminal:again", "terminal:third"] {
        let result = tokio::time::timeout(
            Duration::from_secs(10),
            orch.fleet
                .operate_residency(orch.residency_ports().as_ref(), start(key, Some(command))),
        )
        .await
        .expect("the start settles");
        assert!(
            matches!(result, ResidencyResult::State { .. }),
            "{result:?}"
        );
    }
    let suite = resource_profiles::suite_key(
        "p",
        None,
        cairn_common::executor_protocol::CellCommandClass::classify(command),
    )
    .unwrap();
    let evidence = resource_profiles::resolve_process_demand(
        orch.db.local.clone(),
        None,
        Some(&suite),
        cairn_common::executor_protocol::CellCommandClass::classify(command),
        None,
        &context,
    )
    .await;
    let demand = evidence.demand.expect("the killed rustc is learned");
    assert_eq!(demand.peak_bytes, 3 * GIB);
    assert_eq!(demand.name.as_deref(), Some("rustc"));
    let kills = demand.kills_here.unwrap();
    assert_eq!(kills.alone, 0);
    let crowded = kills.crowded.unwrap();
    assert_eq!(crowded.count, 2);
    assert_eq!(crowded.most_co_resident, None);
    let counted = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT SUM(oom_crowded_kill_count) FROM suite_memory_evidence",
                        (),
                    )
                    .await?;
                Ok(rows
                    .next()
                    .await?
                    .map(|row| row.get::<i64>(0))
                    .transpose()?)
            })
        })
        .await
        .unwrap();
    assert_eq!(
        counted,
        Some(2),
        "two kills in one millisecond are two kills, once"
    );
    {
        let mut connections = orch.fleet.lock_connections();
        let health = Arc::make_mut(&mut connections.get_mut("bgsrv-ub").unwrap().health);
        let mut oversized = health.memory_record.oom_kills[0].clone();
        oversized.pid = 13;
        oversized.footprint_bytes = Some(12 * GIB);
        health.memory_record.oom_kills.push(oversized);
    }
    let refused = format!(
        "{:?}",
        orch.fleet
            .operate_residency(
                orch.residency_ports().as_ref(),
                start("terminal:oversized", Some(command))
            )
            .await
    );
    assert!(
        refused.contains("cannot run this terminal's command"),
        "{refused}"
    );
    assert!(
        !refused.contains("while it ran alone"),
        "size, not unknown load, refuses: {refused}"
    );
    let shell = tokio::time::timeout(
        Duration::from_secs(10),
        orch.fleet.operate_residency(
            orch.residency_ports().as_ref(),
            start("terminal:shell", None),
        ),
    )
    .await
    .expect("the shell start settles");
    assert!(
        matches!(shell, ResidencyResult::State { .. }),
        "an interactive shell is not judged: {shell:?}"
    );
    machine.await.unwrap();
}

#[tokio::test]
async fn executor_restart_reconfigures_a_reacquired_live_residency() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let repository_path = temp.path().join("repository");
    std::fs::create_dir_all(&repository_path).unwrap();
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) \
                 VALUES ('p', 'default', 'Project', 'p', '{}', 1, 1);",
            repository_path.to_string_lossy()
        ))
        .await
        .unwrap();
    let holder = ResidencyHolder::Job {
        job_id: "survives-restart".into(),
    };
    let repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "p".into(),
        absolute_path: repository_path.to_string_lossy().into_owned(),
    };
    let stale_incoming_repository = RepositoryLocator::ExistingCheckout {
        project_id: "p".into(),
        repository_id: "p".into(),
        absolute_path: "/stale/caller/coordinate".into(),
    };
    assert_eq!(repository.identity(), stale_incoming_repository.identity());

    let (first_sender, first_executor) = mpsc::unbounded_channel();
    let first_generation = orch.fleet.attach_executor(first_sender);
    orch.fleet.residency_routes.lock().unwrap().insert(
        (COLOCATED_EXECUTOR_ID.into(), holder.storage_key()),
        ResidencyRoute {
            holder: holder.clone(),
            repository: repository.clone(),
            executor_id: COLOCATED_EXECUTOR_ID.into(),
            pending: false,
        },
    );
    drop(first_executor);

    let (replacement_sender, mut replacement_executor) = mpsc::unbounded_channel();
    let replacement_generation = orch.fleet.attach_executor(replacement_sender);
    assert!(replacement_generation > first_generation);

    let mut cell = materialization_read_cell("resident-cell", "survives-restart");
    cell.project_id = "p".into();
    cell.residency.as_mut().unwrap().repository = repository.clone();
    assert!(orch.fleet.set_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        replacement_generation,
        FleetSnapshot {
            cells: vec![cell.clone()],
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
    ));
    let answering_fleet = orch.fleet.clone();
    let answer = cairn_common::task::spawn(async move {
        let (correlation_id, config) = loop {
            match replacement_executor.recv().await {
                Some(ExecutorMessage::DrainModeRequest { .. }) => continue,
                Some(ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    config: ResidencyRuntimeConfig::Install(config),
                    operation: ResidencyOperation::Acquire { .. },
                    granted_entry_id: None,
                    object_routes: _,
                }) => break (correlation_id, config),
                other => panic!(
                    "a restarted executor must receive config atomically with re-acquire, got {other:?}"
                ),
            }
        };
        assert_eq!(config.project_id, "p");
        assert_eq!(config.project_key, "p");
        answering_fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            replacement_generation,
            ExecutorMessage::ResidencyResponse {
                correlation_id,
                result: ResidencyResult::State { cell },
            },
        );
    });

    let mut request = fleet_residency_request(holder);
    request.repository = stale_incoming_repository;
    request.wait_horizon_unix_ms = unix_time_ms().saturating_add(5_000);
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Acquire {
                request: Box::new(request),
            },
        )
        .await;
    answer.await.unwrap();
    assert!(matches!(result, ResidencyResult::State { .. }));
}

#[tokio::test]
async fn a_drain_between_claim_and_grant_releases_the_unstarted_machine_reservation() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (sender, mut remote) = mpsc::unbounded_channel();
    let (_, advertised) = fleet_entry("remote", "macos", 0, &[]);
    let generation = orch
        .fleet
        .attach_advertised_executor(
            ExecutorHello::simulated(advertised.advertisement.into_inner()),
            sender,
            false,
        )
        .unwrap();
    orch.fleet.announce_room_for_test("remote", generation);
    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.pinned_executor_id = Some("remote".into());
    let submitting = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            orch.fleet.submit_execution(&*orch, request, None).await
        })
    };
    let (offered, summary) = loop {
        match tokio::time::timeout(Duration::from_secs(30), remote.recv()).await {
            Ok(Some(ExecutorMessage::DrainModeRequest { .. })) => continue,
            Ok(Some(ExecutorMessage::Offer { entry_id, summary })) => break (entry_id, summary),
            other => panic!("expected an offer before the drain, got {other:?}"),
        }
    };
    let (_machine_home, machine) = claiming_machine();
    machine_claims(&machine, &offered, &summary).await;
    orch.fleet.handle_executor_message(
        "remote",
        generation,
        ExecutorMessage::Claim {
            entry_id: offered.clone(),
        },
    );
    // WHY: this current-thread test does not yield between accepting Claim
    // and publication, so the resumed dispatch must meet the new fence.
    let fence =
        orch.fleet
            .fence_admission_owned("remote", "removal".into(), "claim-race fence".into());
    let outcome = tokio::time::timeout(Duration::from_secs(30), submitting)
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(outcome, CellOutcome::Unavailable { ref diagnostic, .. }
        if diagnostic.contains("claim-race fence") && !diagnostic.contains("connection closed")),
        "{outcome:?}"
    );
    let mut lost = 0;
    while let Ok(frame) = remote.try_recv() {
        match frame {
            frame @ ExecutorMessage::DrainModeRequest { .. } => {
                machine_hears(&machine, frame).await
            }
            frame @ ExecutorMessage::Lost { .. } => {
                assert!(
                    matches!(&frame, ExecutorMessage::Lost { entry_id } if entry_id == &offered)
                );
                lost += 1;
                machine_hears(&machine, frame).await;
            }
            other => panic!("a vetoed claim receives no grant or cancel, got {other:?}"),
        }
    }
    assert_eq!(lost, 1);
    assert!(orch
        .fleet
        .queue
        .with_entry_by_identity(
            &(summary.request_id.clone(), summary.attempt_id.clone()),
            |_| (),
        )
        .is_none());
    assert!(orch.fleet.lift_admission_fence(&fence));
    match remote.try_recv() {
        Ok(frame @ ExecutorMessage::DrainModeRequest { enabled: false, .. }) => {
            machine_hears(&machine, frame).await
        }
        other => panic!("the executor receives the committed admission clear, got {other:?}"),
    }
    assert!(
        remote.try_recv().is_err(),
        "no duplicate Lost follows the clear"
    );
    assert_machine_released(&machine, &summary).await;
}

fn claiming_machine() -> (tempfile::TempDir, cairn_exec::Fleet) {
    let home = tempfile::tempdir().unwrap();
    let machine =
        cairn_exec::Fleet::new(cairn_exec::ExecutorRuntime::new(home.path().join("home")));
    (home, machine)
}

async fn machine_claims(
    machine: &cairn_exec::Fleet,
    entry_id: &str,
    summary: &cairn_common::executor_protocol::OfferSummary,
) {
    let (machine, entry_id, summary) = (machine.clone(), entry_id.to_owned(), summary.clone());
    cairn_exec::blocking::offload(move || {
        machine
            .try_claim(&entry_id, &summary)
            .expect("an idle machine claims the offer");
        assert!(machine.bind_request_identity(&summary.request_id));
    })
    .await;
}

async fn machine_hears(machine: &cairn_exec::Fleet, frame: ExecutorMessage) {
    let machine = machine.clone();
    cairn_exec::blocking::offload(move || match frame {
        ExecutorMessage::DrainModeRequest { enabled, .. } => {
            machine.set_drain_mode(enabled);
        }
        ExecutorMessage::Lost { entry_id } => {
            if let Some(request_id) = machine.release_claim(&entry_id) {
                machine.release_request_identity(&request_id);
            }
        }
        ExecutorMessage::Cancel { request_id, .. } => {
            machine.cancel_request(&request_id);
        }
        other => panic!("not a withdrawal: {other:?}"),
    })
    .await;
}

async fn granted_and_held(
    orch: &Arc<Orchestrator>,
) -> (
    u64,
    tokio::task::JoinHandle<ExecutedRequest>,
    mpsc::UnboundedReceiver<ExecutorMessage>,
) {
    let (generation, submitting, mut machine, offered) = offered_and_held(orch).await;
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id: offered },
    );
    loop {
        match tokio::time::timeout(Duration::from_secs(30), machine.recv()).await {
            Ok(Some(ExecutorMessage::Granted { .. })) => break,
            Ok(Some(_)) => continue,
            other => panic!("the claimed work was never granted: {other:?}"),
        }
    }
    (generation, submitting, machine)
}

async fn offered_and_held(
    orch: &Arc<Orchestrator>,
) -> (
    u64,
    tokio::task::JoinHandle<ExecutedRequest>,
    mpsc::UnboundedReceiver<ExecutorMessage>,
    String,
) {
    let (sender, mut machine) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    orch.fleet.claimed_attempt_silence.0.store(
        TEST_CLAIMED_SILENCE_MS,
        std::sync::atomic::Ordering::Relaxed,
    );

    let submitting = scratch_submission(orch).await;
    let offered = loop {
        match tokio::time::timeout(Duration::from_secs(30), machine.recv()).await {
            Ok(Some(ExecutorMessage::Offer { entry_id, .. })) => break entry_id,
            Ok(Some(_)) => continue,
            other => panic!("the runner never offered the work: {other:?}"),
        }
    };
    (generation, submitting, machine, offered)
}

async fn scratch_submission(orch: &Arc<Orchestrator>) -> tokio::task::JoinHandle<ExecutedRequest> {
    scratch_submission_with_stop(orch, None, true, None).await
}

async fn scratch_submission_with_stop(
    orch: &Arc<Orchestrator>,
    stop: Option<Arc<PlacementStop>>,
    resident_home: bool,
    home_job: Option<&str>,
) -> tokio::task::JoinHandle<ExecutedRequest> {
    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    if resident_home {
        request.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
    } else {
        request.executor = Some(ExecutorSelector {
            name: Some(LOCAL_EXECUTOR_NAME.into()),
            ..ExecutorSelector::default()
        });
        assert!(matches!(
            candidate_rejection(
                &orch.fleet.lock_connections()[COLOCATED_EXECUTOR_ID],
                PlacementScope::of(&request),
                unix_time_ms(),
            ),
            Some(PlacementRejectionReason::UpdatePending { .. })
        ));
    }
    let batch = ProcessBatch {
        bucket_projection: None,
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items: vec![cache_batch_item(Vec::new())],
        runner_context_id: None,
        execution_residency: home_job.map(|job_id| ResidencyFence {
            holder: ResidencyHolder::Job {
                job_id: job_id.into(),
            },
            incarnation_id: "home-grant".into(),
            cell_epoch: 1,
        }),
        containment: None,
        node_scratch: None,
    };
    let prepared = orch
        .fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .expect("a scratch request prepares");
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        orch.fleet
            .execute_prepared_accounted(
                &*orch,
                request,
                Some(batch),
                prepared,
                stop.as_deref(),
                None,
            )
            .await
    })
}

async fn claimed_operator_cell(
    orch: &Arc<Orchestrator>,
    record: Option<cairn_fleet::execution_lifetime::GrantRecord>,
) -> (
    tokio::task::JoinHandle<ExecutedRequest>,
    mpsc::UnboundedReceiver<ExecutorMessage>,
) {
    let (sender, mut machine) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let mut request = provenance_request();
    request.request_id = "fenced_command:attempt".into();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.pinned_executor_id = Some(COLOCATED_EXECUTOR_ID.into());
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    if let Some(record) = record {
        orch.fleet.note_operator_grant_record(
            &(request.request_id.clone(), request.attempt_id.clone()),
            record,
        );
    }
    let batch = ProcessBatch {
        bucket_projection: None,
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items: vec![cache_batch_item(Vec::new())],
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let prepared = orch
        .fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .expect("a scratch request prepares");
    let submitting = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            orch.fleet
                .execute_prepared_accounted(&*orch, request, Some(batch), prepared, None, None)
                .await
        })
    };
    let offered = loop {
        match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
            Ok(Some(ExecutorMessage::Offer { entry_id, .. })) => break entry_id,
            Ok(Some(_)) => {}
            other => panic!("expected offer, got {other:?}"),
        }
    };
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id: offered },
    );
    (submitting, machine)
}

async fn acting_attempt(orch: &Orchestrator, attempt: &str, claim: &str) {
    for statement in [
        "INSERT INTO request_cohorts(id,workspace_id,coalescing_key,kind,state,created_at,updated_at) VALUES('cohort','workspace','key','lift_drain','acting',1,1)".to_string(),
        "INSERT INTO authorization_events(id,scope_key,place_kind,action,scope_json,mutation,summary,outcome,reason,principal_json,audience_json,workspace_id,decided_at) VALUES('event','s','p','a','{}','update','s','direct','r','{}','{}','workspace',1)".to_string(),
        format!("INSERT INTO request_attempts(id,cohort_id,authorization_event_id,acceptance_json,state,claim_id,updated_at) VALUES('{attempt}','cohort','event','{{}}','acting','{claim}',1)"),
    ] {
        orch.db.local.execute(statement.as_str(), ()).await.unwrap();
    }
}

async fn granted_at(orch: &Orchestrator, attempt: &str) -> Option<i64> {
    orch.db
        .local
        .query_opt(
            "SELECT granted_at FROM request_attempts WHERE id=?1",
            (attempt.to_string(),),
            |row| row.opt_i64(0),
        )
        .await
        .unwrap()
        .flatten()
}

fn record_before_send(attempt: &str, claim: &str) -> cairn_fleet::execution_lifetime::GrantRecord {
    cairn_fleet::execution_lifetime::GrantRecord::RecordBeforeSend(
        cairn_fleet::execution_lifetime::GrantMarker {
            attempt_id: attempt.into(),
            claim_id: claim.into(),
        },
    )
}

async fn until_withdrawn(machine: &mut mpsc::UnboundedReceiver<ExecutorMessage>) {
    loop {
        match tokio::time::timeout(Duration::from_secs(15), machine.recv()).await {
            Ok(Some(ExecutorMessage::Lost { .. })) => return,
            Ok(Some(ExecutorMessage::Granted { .. })) => panic!("granted with no grant record"),
            Ok(Some(_)) => {}
            other => panic!("expected the claim withdrawn, got {other:?}"),
        }
    }
}

fn no_grant_sent(machine: &mut mpsc::UnboundedReceiver<ExecutorMessage>) {
    while let Ok(frame) = machine.try_recv() {
        assert!(
            !matches!(frame, ExecutorMessage::Granted { .. }),
            "granted with no grant record"
        );
    }
}

#[tokio::test]
async fn a_grant_record_that_cannot_be_written_sends_no_grant() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    acting_attempt(&orch, "att", "claim").await;
    let (submitting, mut machine) =
        claimed_operator_cell(&orch, Some(record_before_send("att", "another-claim"))).await;
    until_withdrawn(&mut machine).await;
    let executed = settled(submitting).await;
    assert!(
        matches!(&executed.outcome, CellOutcome::Unavailable { diagnostic, .. } if diagnostic.contains("could not be recorded")),
        "{:?}",
        executed.outcome
    );
    no_grant_sent(&mut machine);
    assert_eq!(granted_at(&orch, "att").await, None);
}

#[tokio::test]
async fn a_grant_record_write_past_its_budget_releases_the_machine_then_takes_the_record_back() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    acting_attempt(&orch, "att", "claim").await;
    let gate = orch.fleet.hold_grant_marks_for_test();
    let (submitting, mut machine) =
        claimed_operator_cell(&orch, Some(record_before_send("att", "claim"))).await;
    until_withdrawn(&mut machine).await;
    assert_eq!(granted_at(&orch, "att").await, None);
    gate.add_permits(1);
    let executed = settled(submitting).await;
    assert!(
        matches!(&executed.outcome, CellOutcome::Unavailable { diagnostic, .. } if diagnostic.contains("exceeded")),
        "{:?}",
        executed.outcome
    );
    no_grant_sent(&mut machine);
    assert_eq!(granted_at(&orch, "att").await, None);
}

#[tokio::test]
async fn a_fenced_command_cell_with_no_grant_record_policy_is_refused() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (submitting, mut machine) = claimed_operator_cell(&orch, None).await;
    until_withdrawn(&mut machine).await;
    let executed = settled(submitting).await;
    assert!(
        matches!(&executed.outcome, CellOutcome::Unavailable { diagnostic, .. } if diagnostic.contains("no grant-record policy")),
        "{:?}",
        executed.outcome
    );
    no_grant_sent(&mut machine);
}

async fn settled(submitting: tokio::task::JoinHandle<ExecutedRequest>) -> ExecutedRequest {
    tokio::time::timeout(Duration::from_secs(30), submitting)
        .await
        .expect("the silence bound ends the wait")
        .unwrap()
}

fn journal_rows(orch: &Orchestrator) -> mpsc::UnboundedReceiver<queue::QueueJournalBatch> {
    let (sender, receiver) = mpsc::unbounded_channel();
    orch.fleet.queue.attach_journal(sender);
    receiver
}

fn terminal_row(
    journal: &mut mpsc::UnboundedReceiver<queue::QueueJournalBatch>,
    request_id: &str,
) -> queue::QueueJournalRow {
    let mut rows = Vec::new();
    while let Ok(batch) = journal.try_recv() {
        rows.extend(batch);
    }
    rows.into_iter()
        .rfind(|row| {
            row.request_id == request_id
                && matches!(row.state.as_str(), "completed" | "cancelled" | "expired")
        })
        .unwrap_or_else(|| panic!("no terminal row journaled for {request_id}"))
}

#[tokio::test]
async fn dropping_the_caller_of_a_running_request_cancels_it_and_says_why() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    let (generation, submitting, mut machine) = granted_and_held(&orch).await;
    let request = provenance_request();

    submitting.abort();
    match submitting.await {
        Err(error) => assert!(error.is_cancelled()),
        Ok(executed) => panic!(
            "the caller was dropped, not answered: {:?}",
            executed.outcome
        ),
    }

    let cancelled = loop {
        match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
            Ok(Some(ExecutorMessage::Cancel { request_id, .. })) => break request_id,
            Ok(Some(_)) => continue,
            other => panic!("the machine running the work was never told: {other:?}"),
        }
    };
    assert_eq!(cancelled, request.request_id);
    assert_eq!(orch.fleet.queue.len(), 0, "nothing is left for a restart");
    let row = terminal_row(&mut journal, &request.request_id);
    assert_eq!(row.state, "cancelled");
    row.detail.expect("a withdrawal names its cause");

    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome: CellOutcome::Cancelled {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
            },
        },
    );
    assert_eq!(orch.fleet.queue.len(), 0);
}

#[tokio::test]
async fn runner_shutdown_withdraws_an_offered_request_naming_the_stop() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    let (_generation, submitting, _machine, _offered) = offered_and_held(&orch).await;

    orch.fleet.begin_runner_shutdown();
    let executed = settled(submitting).await;

    match &executed.outcome {
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::RunnerStopping { .. },
            diagnostic,
        } => assert!(
            diagnostic.contains("began shutting down")
                && diagnostic.contains("waiting to be placed"),
            "{diagnostic}"
        ),
        other => panic!("the stop is what this request is told: {other:?}"),
    }
    assert!(
        executed.grant_without_result.is_none(),
        "nothing was granted"
    );
    assert_eq!(orch.fleet.queue.len(), 0);
    let row = terminal_row(&mut journal, &provenance_request().request_id);
    assert_eq!(row.state, "cancelled");
}

#[tokio::test]
async fn runner_shutdown_ends_a_running_request_with_the_stop() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    let (_generation, submitting, _machine) = granted_and_held(&orch).await;

    orch.fleet.begin_runner_shutdown();
    let executed = settled(submitting).await;

    assert!(
        matches!(
            executed.outcome,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::RunnerStopping { .. },
                ..
            }
        ),
        "{:?}",
        executed.outcome
    );
    assert!(
        executed.grant_without_result.is_some(),
        "the batch was handed to a machine, so the run envelope may not say nothing ran"
    );
    terminal_row(&mut journal, &provenance_request().request_id);
}

#[tokio::test]
async fn a_stop_during_the_grant_wait_keeps_the_grant_and_cancels_the_work() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    let (_generation, submitting, mut machine) = granted_and_held(&orch).await;

    orch.fleet.runner_stop.begin(unix_time_ms());
    let executed = settled(submitting).await;

    assert!(
        matches!(
            executed.outcome,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::RunnerStopping { .. },
                ..
            }
        ),
        "{:?}",
        executed.outcome
    );
    let grant = executed
        .grant_without_result
        .expect("the grant's account survives the stop");
    assert_eq!(
        grant.executor_name,
        orch.fleet.executor_name_for_text(COLOCATED_EXECUTOR_ID)
    );
    let cancelled = loop {
        match tokio::time::timeout(Duration::from_secs(5), machine.recv()).await {
            Ok(Some(ExecutorMessage::Cancel { request_id, .. })) => break request_id,
            Ok(Some(_)) => continue,
            other => panic!("the machine was never told to stop: {other:?}"),
        }
    };
    assert_eq!(cancelled, provenance_request().request_id);
    terminal_row(&mut journal, &provenance_request().request_id)
        .detail
        .unwrap_or_default();
}

#[tokio::test]
async fn a_result_accepted_before_the_stop_is_not_replaced_by_it() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (generation, submitting, _machine) = granted_and_held(&orch).await;
    let request = provenance_request();

    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome: completed_for(&request, COLOCATED_EXECUTOR_ID, generation),
        },
    );
    orch.fleet.runner_stop.begin(unix_time_ms());
    let executed = settled(submitting).await;

    assert!(
        matches!(executed.outcome, CellOutcome::Completed { .. }),
        "{:?}",
        executed.outcome
    );
    assert!(executed.grant_without_result.is_none());
    assert_eq!(orch.fleet.queue.len(), 0);
}

#[tokio::test]
async fn a_request_after_the_stop_is_refused_without_being_queued() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    orch.fleet.begin_runner_shutdown();

    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    let prepared = orch
        .fleet
        .prepare_execution(orch.residency_ports().as_ref(), &mut request)
        .await
        .expect("a scratch request prepares");
    let executed = orch
        .fleet
        .execute_prepared_accounted(&*orch, request, None, prepared, None, None)
        .await;

    assert!(matches!(
        executed.outcome,
        CellOutcome::Unavailable {
            reason: CellUnavailableReason::RunnerStopping { .. },
            ..
        }
    ));
    assert_eq!(orch.fleet.queue.len(), 0);
    assert!(journal.try_recv().is_err(), "nothing was ever queued");
}

fn silent_accounts(
    outcome: &CellOutcome,
) -> Option<(Option<ClaimedAttemptAccount>, ClaimedAttemptAccount)> {
    match outcome {
        CellOutcome::Unavailable {
            reason:
                CellUnavailableReason::ClaimedAttemptSilent {
                    last_progress,
                    final_account,
                    ..
                },
            ..
        } => Some((*last_progress, *final_account)),
        _ => None,
    }
}

fn granted_snapshot(request: &CellRequest, executing: bool) -> FleetSnapshot {
    let mut snapshot = FleetSnapshot {
        granted_attempts: vec![cairn_common::executor_protocol::GrantedAttempt {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
        }],
        ..FleetSnapshot::default()
    };
    if executing {
        let mut running = executing_fixture(&request.request_id);
        running.attempt_id = request.attempt_id.clone();
        snapshot.executing_requests = vec![running];
    }
    snapshot
}

#[tokio::test]
async fn a_grant_the_machine_never_answers_is_reported_as_unanswered() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let mut journal = journal_rows(&orch);
    let (_generation, submitting, _machine) = granted_and_held(&orch).await;
    let executed = settled(submitting).await;

    assert_eq!(
        silent_accounts(&executed.outcome),
        Some((None, ClaimedAttemptAccount::NotListed)),
        "a connected machine that never listed the grant: {:?}",
        executed.outcome
    );
    terminal_row(&mut journal, &provenance_request().request_id)
        .detail
        .unwrap_or_default();
    let grant = executed
        .grant_without_result
        .expect("a grant the machine never answered is reported as one");
    assert_eq!(
        grant.executor_name,
        orch.fleet.executor_name_for_text(COLOCATED_EXECUTOR_ID)
    );
    assert_eq!(grant.connection_drops, Some(0));
}

#[tokio::test]
async fn a_claimed_attempt_its_machine_keeps_accounting_for_is_never_ended_by_time() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (generation, submitting, _machine) = granted_and_held(&orch).await;
    let request = provenance_request();
    let pause = Duration::from_millis(TEST_CLAIMED_SILENCE_MS * 3);

    assert!(orch.fleet.set_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        granted_snapshot(&request, false),
        ExecutorSubstrateReport::default(),
    ));
    tokio::time::sleep(pause).await;
    assert!(
        !submitting.is_finished(),
        "a held attempt (preparing its cell, between items) is progress"
    );
    orch.fleet.set_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        granted_snapshot(&request, true),
        ExecutorSubstrateReport::default(),
    );
    tokio::time::sleep(pause).await;
    assert!(
        !submitting.is_finished(),
        "an executing attempt is progress, however long it runs"
    );

    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome: CellOutcome::Cancelled {
                request_id: request.request_id,
                attempt_id: request.attempt_id,
            },
        },
    );
    let executed = settled(submitting).await;
    assert!(
        matches!(executed.outcome, CellOutcome::Cancelled { .. }),
        "the machine's own answer ends the wait: {:?}",
        executed.outcome
    );
    assert!(executed.grant_without_result.is_none());
}

#[tokio::test]
async fn a_link_that_drops_and_stays_down_is_counted_as_one_drop() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (generation, submitting, _machine) = granted_and_held(&orch).await;
    assert!(orch
        .fleet
        .disconnect_advertised_executor(COLOCATED_EXECUTOR_ID, generation));
    let executed = settled(submitting).await;

    assert_eq!(
        silent_accounts(&executed.outcome).map(|(_, now)| now),
        Some(ClaimedAttemptAccount::LinkDown),
        "{:?}",
        executed.outcome
    );
    let grant = executed
        .grant_without_result
        .unwrap_or_else(|| panic!("no grant account: {:?}", executed.outcome));
    assert_eq!(grant.connection_drops, Some(1), "{:?}", executed.outcome);
}

#[tokio::test]
async fn an_executor_refusal_after_a_grant_still_carries_the_grant() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (generation, submitting, _machine) = granted_and_held(&orch).await;
    let request = provenance_request();
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id,
            attempt_id: request.attempt_id,
            outcome: CellOutcome::Unavailable {
                reason: CellUnavailableReason::Spawn,
                diagnostic: "cache checkpoint callback: runner refused".into(),
            },
        },
    );
    let executed = settled(submitting).await;

    assert!(
        matches!(
            executed.outcome,
            CellOutcome::Unavailable {
                reason: CellUnavailableReason::Spawn,
                ..
            }
        ),
        "{:?}",
        executed.outcome
    );
    assert!(
        executed.grant_without_result.is_some(),
        "a refusal after a grant does not prove nothing ran"
    );
}

async fn assert_machine_released(
    machine: &cairn_exec::Fleet,
    summary: &cairn_common::executor_protocol::OfferSummary,
) {
    let (machine, summary) = (machine.clone(), summary.clone());
    cairn_exec::blocking::offload(move || {
        assert!(
            machine.bind_request_identity(&summary.request_id),
            "the withdrawn claim's request identity is released"
        );
        machine.release_request_identity(&summary.request_id);
        let mut next = summary.clone();
        next.request_id = format!("{}-next", summary.request_id);
        machine
            .try_claim("next-entry", &next)
            .expect("the next offer for the same project claims without reconnecting");
    })
    .await;
}

async fn next_work_frame(
    receiver: &mut mpsc::UnboundedReceiver<ExecutorMessage>,
) -> Option<ExecutorMessage> {
    loop {
        match receiver.recv().await {
            Some(
                ExecutorMessage::DrainModeRequest { .. } | ExecutorMessage::WaitingRequests { .. },
            ) => continue,
            other => return other,
        }
    }
}

#[tokio::test]
async fn an_identity_free_batch_teaches_each_items_suite_and_counts_its_kills() {
    use cairn_common::executor_protocol::ProcessBatchItemOutcome;
    const GIB: u64 = 1 << 30;
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let commands = [
        "bun run test:frontend",
        "cargo test -p cairn-core",
        "cargo test -p cairn-db",
    ];
    let items = commands
        .iter()
        .enumerate()
        .map(|(index, command)| ProcessBatchItem {
            stop_grace_ms: None,
            header: command.to_string(),
            stream_id: format!("stream:{index}"),
            args: vec![command.to_string()],
            ..cache_batch_item(Vec::new())
        })
        .collect::<Vec<_>>();
    let fleet = orch.fleet.clone();
    let machine = cairn_common::task::spawn(async move {
        let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("the batch is offered");
        };
        fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Claim { entry_id },
        );
        let Some(ExecutorMessage::Granted { request, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("granted");
        };
        let item = |header: &str,
                    peak: u64,
                    stop: Option<cairn_common::executor_protocol::CommandStop>| {
            ProcessBatchItemOutcome {
                teardown: None,
                header: header.into(),
                body: "output".into(),
                succeeded: stop.is_none(),
                suspended: false,
                images: Vec::new(),
                exit_code: Some(if stop.is_none() { 0 } else { 101 }),
                timed_out: false,
                started_at_unix_ms: 1,
                finished_at_unix_ms: 2,
                duration_ms: 1,
                peak_rss_bytes: Some(peak),
                cgroup_memory_peak_bytes: None,
                peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                    bytes: peak,
                    name: None,
                }),
                cpu: None,
                granted_units: None,
                disk_delta_bytes: None,
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                environment_fingerprint: String::new(),
                verdict_platform: None,
                verdict_arch: None,
                toolchain_fingerprint: None,
                verdict_environment_hash: None,
                stop,
                build_jobs: None,
                unrecorded_cache_checkpoint: None,
                profile_refusal: None,
                withheld_login_provider: None,
                build_job_processes: None,
                operator_environment: None,
            }
        };
        let killed = |pid| {
            Some(cairn_common::executor_protocol::CommandStop::OomKilled {
                pid,
                rss_bytes: Some(3 * GIB),
                machine_total_bytes: Some(13_000_000_000),
                process_name: Some("rustc".into()),
                bound_bytes: None,
                victim_unidentified: false,
            })
        };
        let outcomes = vec![
            item("vitest", GIB, None),
            item("cargo-core", 2 * GIB, killed(7)),
            item("cargo-db", 2 * GIB, killed(8)),
        ];
        let mut outcome = completed_for(&request, COLOCATED_EXECUTOR_ID, generation);
        if let CellOutcome::Completed { output, .. } = &mut outcome {
            *output = serde_json::to_string(&outcomes).unwrap();
        }
        fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Result {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                outcome,
            },
        );
    });
    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.command_resource_identity = None;
    let project_id = request.project_id.clone();
    let batch = ProcessBatch {
        bucket_projection: None,
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: false,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items,
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        orch.fleet.submit_execution(&orch, request, Some(batch)),
    )
    .await
    .expect("the batch settles");
    machine.await.unwrap();
    assert!(
        matches!(outcome, CellOutcome::Completed { .. }),
        "{outcome:?}"
    );
    let db = orch.db.local.clone();
    let rows = db
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT suite_key, upper_process_peak_bytes, oom_kill_count, oom_crowded_kill_count FROM suite_memory_evidence ORDER BY suite_key",
                        (),
                    )
                    .await?;
                let mut found = Vec::new();
                while let Some(row) = rows.next().await? {
                    found.push((
                        row.get::<String>(0)?,
                        row.get::<i64>(1)? as u64,
                        row.get::<i64>(2)?,
                        row.get::<i64>(3)?,
                    ));
                }
                Ok(found)
            })
        })
        .await
        .unwrap();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(rows[0].0.ends_with("/class:cargoTest"), "{rows:?}");
    assert_eq!(
        (rows[0].1, rows[0].2, rows[0].3),
        (3 * GIB, 0, 2),
        "two unknown-load kills teach the victim peak, never solo kills"
    );
    assert!(rows[1].0.ends_with("/class:vitest"), "{rows:?}");
    assert_eq!((rows[1].1, rows[1].2, rows[1].3), (GIB, 0, 0));
    let context = {
        let connections = orch.fleet.lock_connections();
        selected_executor(connections.get(COLOCATED_EXECUTOR_ID).unwrap()).profile_context()
    };
    let cargo_test = cairn_common::executor_protocol::CellCommandClass::CargoTest;
    for package in ["cairn-core", "cairn-db"] {
        let identity = resource_profiles::ad_hoc_identity(
            &project_id,
            &format!("cargo test -p {package} -- some::filter"),
            cargo_test,
        )
        .unwrap();
        let own = resource_profiles::resolve_process_demand(
            db.clone(),
            Some(&identity),
            Some(&rows[0].0),
            cargo_test,
            None,
            &context,
        )
        .await
        .demand
        .unwrap_or_else(|| panic!("{package} learned its own kill"));
        assert_eq!(
            (own.peak_bytes, own.suite.as_deref(), own.basis.clone()),
            (
                3 * GIB,
                None,
                cairn_common::executor_protocol::ProcessDemandBasis::ThisPlatform
            ),
            "{package} speaks for itself, not for the item before it"
        );
    }
    let evidence = resource_profiles::resolve_process_demand(
        db,
        None,
        Some(&rows[0].0),
        cargo_test,
        None,
        &context,
    )
    .await;
    assert_eq!(
        judge_process_evidence(
            &evidence,
            13_000_000_000,
            Some(GIB),
            Some(11_042_782_208),
            None,
            &context.executor_class,
            true,
        ),
        None,
        "unknown-load kills below capacity never refuse a Linux machine"
    );
    let demand = evidence.demand.expect("the killed rustc is learned");
    assert_eq!(demand.peak_bytes, 3 * GIB);
    assert_eq!(demand.name.as_deref(), Some("rustc"));
    let kills = demand.kills_here.expect("the machine's kills are retained");
    assert_eq!(kills.alone, 0);
    assert_eq!(kills.crowded.unwrap().count, 2);
}

#[tokio::test]
async fn a_check_item_teaches_the_memory_class_its_runner_declared() {
    use cairn_common::executor_protocol::ProcessBatchItemOutcome;
    const GIB: u64 = 1 << 30;
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let heavy = CommandResourceIdentity {
        version: 1,
        key: "rust-tests-key".into(),
        suite: Some("rust-tests".into()),
    };
    let items = [narrow_identity(&heavy), heavy.clone()]
        .into_iter()
        .enumerate()
        .map(|(index, identity)| ProcessBatchItem {
            stop_grace_ms: None,
            header: format!("rust-tests-{index}"),
            stream_id: format!("stream:{index}"),
            args: vec!["bun run test:rust src-tauri/os/cairn-common/src/paths.rs".into()],
            command_resource_identity: Some(identity),
            ..cache_batch_item(Vec::new())
        })
        .collect::<Vec<_>>();
    let fleet = orch.fleet.clone();
    let machine = cairn_common::task::spawn(async move {
        let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("the batch is offered");
        };
        fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Claim { entry_id },
        );
        let Some(ExecutorMessage::Granted { request, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("granted");
        };
        let item = |header: &str, class: &str, peak: u64| {
            ProcessBatchItemOutcome {
            teardown: None,
            header: header.into(),
            body: format!(
                "{}{{\"schemaVersion\":1,\"parser\":\"nextest\",\"selection\":\"filtered\",\"memoryClass\":\"{class}\"}}",
                cairn_fleet::check_declaration::RESULT_ARTIFACT_JSON_MARKER
            ),
            succeeded: true,
            suspended: false,
            images: Vec::new(),
            exit_code: Some(0),
            timed_out: false,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: 1,
            peak_rss_bytes: Some(peak),
            cgroup_memory_peak_bytes: None,
            peak_process: Some(cairn_common::executor_protocol::PeakProcess {
                bytes: peak,
                name: Some("rustc".into()),
            }),
            cpu: None,
            granted_units: None,
            disk_delta_bytes: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            toolchain_fingerprint: None,
            verdict_environment_hash: None,
            stop: None,
            build_jobs: None,
            unrecorded_cache_checkpoint: None,
            profile_refusal: None,
            withheld_login_provider: None,
            build_job_processes: None,
            operator_environment: None,
        }
        };
        let outcomes = vec![
            item("rust-tests-0", "heavy", 17 * GIB),
            item("rust-tests-1", "narrow", 3 * GIB),
        ];
        let mut outcome = completed_for(&request, COLOCATED_EXECUTOR_ID, generation);
        if let CellOutcome::Completed { output, .. } = &mut outcome {
            *output = serde_json::to_string(&outcomes).unwrap();
        }
        fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Result {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                outcome,
            },
        );
    });
    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.command_resource_identity = None;
    let batch = ProcessBatch {
        bucket_projection: None,
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: false,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items,
        runner_context_id: None,
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };
    let outcome = tokio::time::timeout(
        Duration::from_secs(10),
        orch.fleet.submit_execution(&orch, request, Some(batch)),
    )
    .await
    .expect("the batch settles");
    machine.await.unwrap();
    assert!(
        matches!(outcome, CellOutcome::Completed { .. }),
        "{outcome:?}"
    );
    let rows = orch
        .db
        .local
        .read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT suite_key, upper_process_peak_bytes FROM suite_memory_evidence ORDER BY suite_key",
                        (),
                    )
                    .await?;
                let mut found = Vec::new();
                while let Some(row) = rows.next().await? {
                    found.push((row.get::<String>(0)?, row.get::<i64>(1)? as u64));
                }
                Ok(found)
            })
        })
        .await
        .unwrap();
    assert_eq!(rows.len(), 2, "{rows:?}");
    assert!(rows[0].0.ends_with("/rust-tests"), "{rows:?}");
    assert_eq!(
        rows[0].1,
        17 * GIB,
        "the widened lane raised the heavy suite"
    );
    assert!(rows[1].0.ends_with("/rust-tests:narrow"), "{rows:?}");
    assert_eq!(
        rows[1].1,
        3 * GIB,
        "the narrow suite holds only the narrow lane"
    );
}

fn held_by(pid: u32) -> cairn_common::executor_protocol::ColocatedGenerationHold {
    cairn_common::executor_protocol::ColocatedGenerationHold {
        holder_pid: Some(pid),
        holder_acquired_at_unix_ms: Some(unix_time_ms() - 21_419_135),
        observed_since_unix_ms: unix_time_ms(),
        reason: cairn_common::executor_protocol::GenerationHoldReason::Unidentified,
    }
}

#[tokio::test]
async fn a_held_generation_refuses_local_placement_with_its_holder() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    orch.fleet.declare_colocated_generation_held(held_by(12184));
    let mut request = provenance_request();
    request.request_id = "held".into();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    let started = std::time::Instant::now();
    let outcome = orch.fleet.submit(&orch, request).await;

    let CellOutcome::Unavailable { diagnostic, .. } = outcome else {
        panic!("a held generation refuses: {outcome:?}");
    };
    assert!(diagnostic.contains("pid 12184"), "{diagnostic}");
    assert!(
        started.elapsed() < std::time::Duration::from_secs(10),
        "the request was parked rather than refused"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn scratch_holder_acquisition_prefers_room_without_overriding_a_declared_selector() {
    residency_queue_scenario(async {
        for (full, declared) in [(false, false), (true, false), (false, true)] {
            let temp = tempfile::tempdir().unwrap();
            let orch = test_orchestrator(temp.path()).await;
            let (other_generation, mut other) = residency_queue_attach(&orch.fleet, "a-other");
            let (holder_generation, mut holder) = residency_queue_attach(&orch.fleet, "z-holder");
            if full {
                let held = orch.fleet.lock_connections()["z-holder"]
                    .room
                    .clone()
                    .unwrap();
                let mut room = held.room.clone();
                let disk = room.disk.as_mut().unwrap();
                disk.free_bytes = disk.watermark_bytes;
                orch.fleet
                    .record_room("z-holder", holder_generation, held.seq + 1, room);
            }
            let mut request = residency_queue_untargeted("job");
            request.footprint.disk_growth_bytes = 1 << 30;
            if declared {
                request.executor = Some(ExecutorSelector {
                    name: Some(orch.fleet.executor_public_name("a-other").unwrap()),
                    ..Default::default()
                });
            }
            let prices = HomePrices {
                home_affinity: None,
                scratch_sync: Some(ScratchSyncEstimate {
                    holder_executor_id: Some("z-holder".into()),
                    ..Default::default()
                }),
                fenced_spawn: false,
                hosted_work: None,
            };
            let expected = if full || declared {
                "a-other"
            } else {
                "z-holder"
            };
            let (placed, ()) = tokio::join!(
                orch.fleet.acquire_priced_home(
                    orch.residency_ports().as_ref(),
                    request.clone(),
                    prices
                ),
                async {
                    if expected == "z-holder" {
                        residency_queue_accepts(
                            &orch.fleet,
                            expected,
                            holder_generation,
                            &mut holder,
                        )
                        .await;
                    } else {
                        residency_queue_accepts(
                            &orch.fleet,
                            expected,
                            other_generation,
                            &mut other,
                        )
                        .await;
                    }
                }
            );
            assert!(
                matches!(placed, ResidencyResult::State { .. }),
                "{placed:?}"
            );
            assert_eq!(
                orch.fleet
                    .residency_route_executor(&request.holder)
                    .as_deref(),
                Some(expected)
            );
            if expected == "z-holder" {
                assert_never_offered(&mut other, "holder has room");
            } else {
                assert_never_offered(&mut holder, "full or not selected holder");
            }
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scratch_affinity_guess_never_pins_a_home() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (next_generation, mut next) = residency_queue_attach(&orch.fleet, "a-next");
        let (guessed_generation, mut guessed) = residency_queue_attach(&orch.fleet, "z-guessed");
        let request = residency_queue_untargeted("thread");
        let prices = HomePrices {
            home_affinity: None,
            scratch_sync: Some(ScratchSyncEstimate {
                holder_executor_id: Some("z-guessed".into()),
                per_executor_ms: std::collections::BTreeMap::from([("z-guessed".to_string(), 0)]),
                uncovered_ms: 60_000,
            }),
            fenced_spawn: false,
            hosted_work: None,
        };
        let (placed, ()) = tokio::join!(
            orch.fleet.acquire_priced_home(
                orch.residency_ports().as_ref(),
                request.clone(),
                prices
            ),
            async {
                residency_queue_refuses(
                    &orch.fleet,
                    "z-guessed",
                    guessed_generation,
                    &mut guessed,
                    ResidencyFailureKind::Persistence,
                    "provision residency checkout: Access is denied",
                )
                .await;
                residency_queue_accepts(&orch.fleet, "a-next", next_generation, &mut next).await;
            }
        );
        assert!(
            matches!(placed, ResidencyResult::State { .. }),
            "{placed:?}"
        );
        assert_eq!(
            orch.fleet.withdrawn_home_executors(&request.holder),
            vec!["z-guessed".to_string()]
        );
        assert_eq!(
            orch.fleet.residency_route_executor(&request.holder),
            Some("a-next".to_string())
        );
    })
    .await;
}

#[tokio::test]
async fn an_acquisition_judges_its_home_by_the_current_canonical_setup() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let repository_path = temp.path().join("repository");
    std::fs::create_dir_all(&repository_path).unwrap();
    orch.db
        .local
        .execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) \
                 VALUES ('p', 'default', 'Project', 'p', '{}', 1, 1);",
            repository_path.to_string_lossy()
        ))
        .await
        .unwrap();
    let holder = ResidencyHolder::Job {
        job_id: "setup-changed".into(),
    };
    let repository = RepositoryLocator::ColocatedPath {
        project_id: "p".into(),
        repository_id: "p".into(),
        absolute_path: repository_path.to_string_lossy().into_owned(),
    };
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_executor(sender);
    orch.fleet.residency_routes.lock().unwrap().insert(
        (COLOCATED_EXECUTOR_ID.into(), holder.storage_key()),
        ResidencyRoute {
            holder: holder.clone(),
            repository: repository.clone(),
            executor_id: COLOCATED_EXECUTOR_ID.into(),
            pending: false,
        },
    );
    let mut cell = materialization_read_cell("resident-cell", "setup-changed");
    cell.project_id = "p".into();
    cell.residency.as_mut().unwrap().repository = repository.clone();
    assert!(orch.fleet.set_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        FleetSnapshot {
            cells: vec![cell.clone()],
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
    ));
    orch.fleet
        .known_project_requirements
        .lock()
        .unwrap()
        .insert(
            "p".into(),
            ProjectPlacementRequirements {
                setup_identity: "old-setup".into(),
                ..ProjectPlacementRequirements::default()
            },
        );
    assert!(orch.fleet.record_preparation_refusal(
        COLOCATED_EXECUTOR_ID,
        "p",
        "old-setup",
        "bun install",
        "bun",
        "bun: not found"
    ));

    let answering_fleet = orch.fleet.clone();
    let answer = cairn_common::task::spawn(async move {
        let correlation_id = loop {
            match executor.recv().await {
                Some(ExecutorMessage::DrainModeRequest { .. }) => continue,
                Some(ExecutorMessage::ResidencyRequest {
                    correlation_id,
                    operation: ResidencyOperation::Acquire { .. },
                    ..
                }) => break correlation_id,
                other => panic!("the existing home must be reattached, got {other:?}"),
            }
        };
        answering_fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::ResidencyResponse {
                correlation_id,
                result: ResidencyResult::State { cell },
            },
        );
    });
    let mut request = fleet_residency_request(holder.clone());
    request.repository = repository;
    request.wait_horizon_unix_ms = unix_time_ms().saturating_add(5_000);
    let result = orch
        .fleet
        .operate_residency(
            orch.residency_ports().as_ref(),
            ResidencyOperation::Acquire {
                request: Box::new(request),
            },
        )
        .await;
    answer.await.unwrap();
    assert!(
        matches!(result, ResidencyResult::State { .. }),
        "{result:?}"
    );
    assert!(orch.fleet.take_environment_eviction(&holder).is_none());
    assert!(orch.fleet.lock_connections()[COLOCATED_EXECUTOR_ID]
        .preparation_refusals
        .is_empty());
}

#[tokio::test]
async fn a_claim_the_runner_never_grants_leaves_no_object_authority_behind() {
    let temp = tempfile::tempdir().unwrap();
    let orch = Arc::new(test_orchestrator(temp.path()).await);
    let (sender, mut remote) = mpsc::unbounded_channel();
    let (_, advertised) = fleet_entry("remote", "macos", 0, &[]);
    let generation = orch
        .fleet
        .attach_advertised_executor(
            ExecutorHello::simulated(advertised.advertisement.into_inner()),
            sender,
            false,
        )
        .expect("attach an enrolled machine");
    orch.fleet.announce_room_for_test("remote", generation);

    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.pinned_executor_id = Some("remote".into());
    let batch = ProcessBatch {
        bucket_projection: None,
        grant_widening: None,
        preview: None,
        files: Vec::new(),
        runtime_packages: Vec::new(),
        sequential: true,
        stop_on_error: true,
        sandbox_mode: ProcessSandboxMode::Unconfined,
        timeout_bases: Vec::new(),
        items: vec![cache_batch_item(Vec::new())],
        runner_context_id: Some("a context the runner does not hold".into()),
        execution_residency: None,
        containment: None,
        node_scratch: None,
    };

    let submitting = {
        let orch = orch.clone();
        cairn_common::task::spawn(async move {
            orch.fleet
                .submit_execution(&*orch, request, Some(batch))
                .await
        })
    };
    let (offered, summary) = loop {
        match tokio::time::timeout(std::time::Duration::from_secs(30), remote.recv()).await {
            Ok(Some(ExecutorMessage::DrainModeRequest { .. })) => continue,
            Ok(Some(ExecutorMessage::Offer { entry_id, summary })) => break (entry_id, summary),
            Err(_) => {
                let outcome = submitting.await.unwrap();
                panic!(
                    "the runner never offered this work to the one machine attached: {outcome:?}"
                )
            }
            other => panic!("the chosen machine hears an offer first, got {other:?}"),
        }
    };
    let (_machine_home, machine) = claiming_machine();
    machine_claims(&machine, &offered, &summary).await;
    orch.fleet.handle_executor_message(
        "remote",
        generation,
        ExecutorMessage::Claim {
            entry_id: offered.clone(),
        },
    );
    let outcome = submitting.await.unwrap();

    assert!(
        matches!(
            outcome,
            CellOutcome::Unavailable { ref diagnostic, .. }
                if diagnostic.contains("unknown runner callback context")
        ),
        "the dispatch fails after the claim, got {outcome:?}"
    );
    match remote.try_recv() {
        Ok(frame @ ExecutorMessage::Lost { .. }) => {
            assert!(matches!(&frame, ExecutorMessage::Lost { entry_id } if *entry_id == offered));
            machine_hears(&machine, frame).await;
        }
        other => panic!("an abandoned claim is withdrawn with Lost, got {other:?}"),
    }
    assert!(
        remote.try_recv().is_err(),
        "a machine whose claim the runner could not dispatch never receives a grant"
    );
    assert_machine_released(&machine, &summary).await;
    assert!(
        !orch.object_plane.authorizes(
            &ObjectTransferCoordinate {
                repository: RepositoryLocator::ScratchOnly {
                    owner_id: "p".into(),
                }
                .identity(),
                request_id: "provenance".into(),
                attempt_id: "attempt".into(),
                executor_id: "remote".into(),
                connection_generation: generation,
            },
            "base",
        ),
        "a machine that never received a grant holds no authority over that request's objects"
    );
}

#[tokio::test]
async fn tightening_a_thread_ends_the_open_service_a_restart_left_on_a_machine_that_returns_later()
{
    use cairn_common::executor_protocol::{
        ResidentProcess, ResidentProcessKind, ResidentProcessStatus,
    };
    use cairn_fleet::project_services::network::hold_to_thread_network;
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let survivor = |service_id: &str, keys: &[&str]| {
            let mut cell = materialization_read_cell(service_id, "unused");
            cell.executor_id = "remote".into();
            cell.residency.as_mut().unwrap().holder = ResidencyHolder::Service {
                service_id: service_id.into(),
            };
            for key in keys {
                cell.occupancy.processes.insert(
                    key.to_string(),
                    ResidentProcess {
                        recorded_descendants: Vec::new(),
                        generation: 1,
                        kind: ResidentProcessKind::Service {
                            name: "bugs".into(),
                            role: "project service".into(),
                        },
                        spec: None,
                        status: ResidentProcessStatus::Running {
                            started_at_unix_ms: 1,
                            process_group_id: None,
                            ownership: None,
                        },
                        reservation: None,
                        live_usage: None,
                        charge: None,
                    },
                );
            }
            cell
        };
        let cells = [
            survivor("thread:p:t-1:bugs", &["svc-3", "svc-relay-4"]),
            survivor("thread:p:t-2:bugs", &["svc-5"]),
        ];
        orch.fleet
            .update_residency_routes(|routes| {
                for cell in &cells {
                    let residency = cell.residency.as_ref().unwrap();
                    routes.insert(
                        ("remote".into(), residency.holder.storage_key()),
                        ResidencyRoute {
                            holder: residency.holder.clone(),
                            repository: residency.repository.clone(),
                            executor_id: "remote".into(),
                            pending: false,
                        },
                    );
                }
            })
            .unwrap();

        hold_to_thread_network(&orch, "t-1").await;
        let routes = orch.fleet.residency_routes.lock().unwrap().clone();
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        Arc::make_mut(
            &mut orch
                .fleet
                .lock_connections()
                .get_mut("remote")
                .unwrap()
                .snapshot,
        )
        .cells
        .extend(cells.clone());
        orch.fleet
            .update_residency_routes(|known| *known = routes)
            .unwrap();

        let ExecutorMessage::ResidencyRequest {
            correlation_id,
            operation: ResidencyOperation::StopProcess { fence, process_key },
            ..
        } = residency_queue_frame(&mut remote).await
        else {
            panic!("the returned machine is told to stop the open process");
        };
        assert_eq!(fence, residency_fence_of(&cells[0]));
        assert_eq!(process_key, "svc-3");
        orch.fleet.handle_executor_message(
            "remote",
            generation,
            ExecutorMessage::ResidencyResponse {
                correlation_id,
                result: ResidencyResult::State {
                    cell: survivor("thread:p:t-1:bugs", &["svc-relay-4"]),
                },
            },
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    if let Some(ExecutorMessage::ResidencyRequest { operation, .. }) =
                        remote.recv().await
                    {
                        return operation;
                    }
                }
            })
            .await
            .is_err(),
            "a confined process and another thread's process are left alone"
        );
    })
    .await;
}

#[tokio::test]
async fn an_operation_right_after_its_grant_routes_to_the_granting_link() {
    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach(&orch.fleet, "remote");
        let cell = residency_grant_on_remote(&orch, &mut remote, generation, "granted").await;
        let holder = cell.residency.as_ref().unwrap().holder.clone();
        assert!(
            orch.fleet.lock_connections()["remote"]
                .snapshot
                .cells
                .is_empty(),
            "no snapshot carries the granted cell"
        );
        assert_eq!(
            orch.fleet.residency_fence(&holder),
            Some(residency_fence_of(&cell))
        );
        let result =
            residency_stop_routed_to(&orch, &mut remote, "remote", generation, &cell).await;
        assert!(
            matches!(result, ResidencyResult::State { .. }),
            "{result:?}"
        );
    })
    .await;
}

#[tokio::test]
async fn oversized_launch_callers_refuse_without_disturbing_existing_state() {
    use cairn_common::executor_protocol::{
        AdmissionRejectionReason, ResidentProcessKind, ResidentProcessSpec, ResidentProcessStream,
        ResidentStreamFraming, LINK_FRAME_BYTE_LIMIT,
    };

    residency_queue_scenario(async {
        let temp = tempfile::tempdir().unwrap();
        let orch = test_orchestrator(temp.path()).await;
        let (generation, mut remote) = residency_queue_attach_on(&orch.fleet, "remote", "macos");
        let cell = residency_grant_on_remote(&orch, &mut remote, generation, "existing").await;
        let routes = orch.fleet.residency_routes.lock().unwrap().clone();
        let (pending_tx, mut pending_rx) = oneshot::channel();
        orch.fleet.pending_residency.lock().unwrap().insert(
            "unrelated".into(),
            PendingLifetimeResult {
                executor_id: "remote".into(),
                generation,
                waiter: pending_tx,
                granted_entry_id: None,
            },
        );
        let holder_key = cell.residency.as_ref().unwrap().holder.storage_key();
        orch.fleet
            .resident_output
            .lock()
            .unwrap()
            .declare_stdout_framing(
                "remote",
                &holder_key,
                "existing",
                ResidentStreamFraming::Lines,
            );
        orch.object_plane
            .scratch
            .authorize("remote", generation, "existing-scratch");
        let holder = &cell.residency.as_ref().unwrap().holder;
        let existing_relay = orch.fleet.resident_relays().register(
            "remote",
            holder,
            "existing",
            resident_relay::RegisteredAuthority::Job {
                job_id: "existing".into(),
            },
        );
        orch.fleet
            .resident_relays()
            .bind(&existing_relay.grant.relay_id, "remote", generation)
            .unwrap();
        let refused_relay = orch.fleet.resident_relays().register(
            "remote",
            holder,
            "oversized",
            resident_relay::RegisteredAuthority::Job {
                job_id: "existing".into(),
            },
        );
        let mut process: ResidentProcessSpec = serde_json::from_value(serde_json::json!({
            "program": "/bin/sh",
            "args": ["x".repeat(LINK_FRAME_BYTE_LIMIT)],
            "stdoutFraming": "lines",
        }))
        .unwrap();
        process.relay = Some(refused_relay.grant.clone());
        process.node_scratch = Some(cairn_common::executor_protocol::NodeScratchGrant {
            require_exact_head: false,
            holder_address: None,
            accepted_snapshot: None,
            scratch_id: "refused-scratch".into(),
            owner_uri: "cairn://p/p/1/1/builder".into(),
            head_commit: None,
            manifest_digest: None,
            head_seq: 0,
            ceiling_bytes: 1024,
        });
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            orch.fleet.operate_residency(
                orch.residency_ports().as_ref(),
                ResidencyOperation::StartProcess {
                    fence: residency_fence_of(&cell),
                    process_key: "oversized".into(),
                    kind: ResidentProcessKind::Terminal {
                        slug: "oversized".into(),
                    },
                    reservation: None,
                    process: Box::new(process),
                },
            ),
        )
        .await
        .expect("an oversized start refuses without waiting for the executor");
        assert!(
            matches!(result, ResidencyResult::Failed {
            kind: ResidencyFailureKind::InvalidDeclaration, ref diagnostic, ..
        } if diagnostic.contains("frame")),
            "{result:?}"
        );
        while let Ok(frame) = remote.try_recv() {
            assert!(
                matches!(frame, ExecutorMessage::DrainModeRequest { .. }),
                "an oversized resident start must not reach the executor: {frame:?}"
            );
        }
        assert_eq!(orch.fleet.queue.len(), 0);
        assert_eq!(*orch.fleet.residency_routes.lock().unwrap(), routes);
        assert_eq!(orch.fleet.pending_residency.lock().unwrap().len(), 1);
        assert!(matches!(
            pending_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        {
            use cairn_core::security::{registry, SecretCategory, SecretId, SecretMaterial};
            let _secret = registry()
                .register(
                    SecretId::new("launch-refusal-framing"),
                    SecretCategory::BatchCapability,
                    "unit test",
                    SecretMaterial::from_bytes(b"\nQ7m2Zx9-launch-framing"),
                )
                .unwrap();
            let frame = b"{\"ok\":true}\n";
            let mut output = orch.fleet.resident_output.lock().unwrap();
            assert_eq!(
                output.settle_resident_bytes(
                    "remote",
                    &holder_key,
                    "oversized",
                    1,
                    ResidentProcessStream::Stdout,
                    frame
                ),
                &frame[..frame.len() - 1],
                "a refused start must not install line framing"
            );
            assert_eq!(
                output.settle_resident_bytes(
                    "remote",
                    &holder_key,
                    "existing",
                    1,
                    ResidentProcessStream::Stdout,
                    frame
                ),
                frame,
                "the unrelated line-framed start stays line-framed"
            );
        }

        let mut request = provenance_request();
        request.repository = RepositoryLocator::ScratchOnly {
            owner_id: "p".into(),
        };
        request.pinned_executor_id = Some("remote".into());
        let coordinate = ObjectTransferCoordinate {
            repository: request.repository.identity(),
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            executor_id: "remote".into(),
            connection_generation: generation,
        };
        let batch = ProcessBatch {
            bucket_projection: None,
            grant_widening: None,
            preview: None,
            files: Vec::new(),
            runtime_packages: Vec::new(),
            sequential: true,
            stop_on_error: true,
            sandbox_mode: ProcessSandboxMode::Unconfined,
            timeout_bases: Vec::new(),
            items: vec![ProcessBatchItem {
                stop_grace_ms: None,
                stdin: Some("x".repeat(LINK_FRAME_BYTE_LIMIT)),
                ..cache_batch_item(Vec::new())
            }],
            runner_context_id: None,
            execution_residency: None,
            containment: None,
            node_scratch: None,
        };
        let (outcome, ()) = tokio::join!(
            orch.fleet.submit_execution(&orch, request, Some(batch)),
            async {
                let offered = match residency_queue_frame(&mut remote).await {
                    ExecutorMessage::Offer { entry_id, .. } => entry_id,
                    other => panic!("expected batch offer, got {other:?}"),
                };
                orch.fleet.handle_executor_message(
                    "remote",
                    generation,
                    ExecutorMessage::Claim {
                        entry_id: offered.clone(),
                    },
                );
                assert!(matches!(residency_queue_frame(&mut remote).await,
                    ExecutorMessage::Lost { entry_id } if entry_id == offered));
            }
        );
        assert!(
            matches!(outcome, CellOutcome::Unavailable {
            reason: CellUnavailableReason::AdmissionRejected {
                reason: AdmissionRejectionReason::RequestTooLarge,
            }, ref diagnostic,
        } if diagnostic.contains("frame")),
            "{outcome:?}"
        );
        assert!(
            remote.try_recv().is_err(),
            "no launch grant follows an oversized batch claim"
        );
        assert_eq!(
            orch.fleet.queue.len(),
            0,
            "the refused batch leaves no queue claim"
        );
        assert!(!orch.object_plane.authorizes(&coordinate, "base"));
        assert_eq!(*orch.fleet.residency_routes.lock().unwrap(), routes);
        assert_eq!(orch.fleet.pending_residency.lock().unwrap().len(), 1);
        assert!(matches!(
            pending_rx.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        assert!(orch.fleet.runner_contexts.lock().unwrap().is_empty());
        assert_eq!(orch.fleet.resident_relays().len(), 2);
        assert!(orch
            .fleet
            .resident_relays()
            .is_live(&existing_relay.grant.relay_id));
        assert!(
            !orch
                .fleet
                .resident_relays()
                .is_live(&refused_relay.grant.relay_id),
            "preflight must not bind the refused start's relay"
        );
        assert!(orch
            .object_plane
            .scratch
            .authorizes("remote", generation, "existing-scratch"));
        assert!(!orch
            .object_plane
            .scratch
            .authorizes("remote", generation, "refused-scratch"));
    })
    .await;
}

#[test]
fn shared_memory_names_unsupported_platforms_without_an_observation() {
    let fleet = open_test_fleet();
    fleet.hydrate_host_memory_groups(std::collections::BTreeMap::from([(
        "host".into(),
        cairn_config::fleet::HostMemoryGroup {
            member_executor_ids: vec!["general".into(), "sibling".into()],
            this_runner_is_admission_authority: true,
        },
    )]));
    for platform in ["macos", "windows", "linux"] {
        let (_, sibling) = fleet_entry("sibling", platform, 0, &[]);
        let now = host_memory::elapsed_ms();
        fleet.observe_shared_memory(&sibling, now);
        let projection = fleet
            .host_memory_history
            .lock()
            .unwrap()
            .projection("general", now)
            .unwrap();
        let reason = projection.fallback_reason.unwrap();
        if platform == "linux" {
            assert!(reason.contains("legacy or unavailable"), "{reason}");
        } else {
            assert!(
                reason.contains(&format!("sibling uses {platform}")),
                "{reason}"
            );
            assert!(reason.contains("Linux-only"), "{reason}");
        }
    }
}

const RESIDENT_SECRET: &str = "resident-Qa9Zm2Xp7Lr4";

#[test]
fn a_queued_request_is_accounted_for_by_request_id_with_the_room_it_was_refused_under() {
    let pool = open_test_fleet();
    let key = ("78a872da".to_string(), "attempt".to_string());
    let entry = enqueue_owned_entry(&pool, &key);
    let refusal = "memory short: owed 6.5 GiB + 2.0 GiB for this request > available 6.4 GiB";
    assert!(pool.queue.offer(&entry, "bgsrv-ub", "bgsrv-ub", 3, 2_000));
    pool.queue.decline(
        &entry,
        "bgsrv-ub",
        3,
        DeclineReason::Pressure,
        Some(refusal.into()),
        None,
        2_500,
    );
    pool.queue.note_decline_room(&entry, "bgsrv-ub", 41);
    let Some(CheckDispatchPhase::Placing { declines, .. }) =
        pool.queued_request_account("78a872da")
    else {
        panic!("a queued request is accounted for");
    };
    assert_eq!(declines.len(), 1);
    assert_eq!(declines[0].executor_name, "bgsrv-ub");
    assert_eq!(declines[0].detail.as_deref(), Some(refusal));
    assert_eq!(declines[0].room_seq, Some(41));
    assert_eq!(pool.queued_request_account("unknown"), None);
    assert!(pool.queue.offer(&entry, "fedora", "fedora", 4, 3_000));
    assert_eq!(
        pool.queue.claim(&entry, "fedora", 4, 3_100),
        queue::ClaimVerdict::Granted
    );
    assert_eq!(
        pool.queued_request_account("78a872da"),
        None,
        "a claimed request is no longer queued"
    );
}

#[test]
fn every_candidate_status_is_told_in_the_account_and_on_its_machine_page() {
    use cairn_common::executor_protocol::PlacementRejectionReason;
    let statuses = vec![
        CheckCandidateStatus::Offered,
        CheckCandidateStatus::Declined(CheckDispatchDecline {
            executor_name: "machine1x".into(),
            reason: DeclineReason::Capacity,
            detail: None,
            at_unix_ms: 1,
            room_seq: Some(2),
        }),
        CheckCandidateStatus::OfferUndelivered { room_seq: 3 },
        CheckCandidateStatus::NoRoomFits {
            needs: "10 unit(s), 9 of 14 free".into(),
            never_fits: false,
            room_seq: 4,
            since_unix_ms: 5,
        },
        CheckCandidateStatus::RefusedTwice { room_seq: 6 },
        CheckCandidateStatus::HoldingRoom {
            room_seq: 7,
            hold: None,
        },
        CheckCandidateStatus::HoldLost { room_seq: 8 },
        CheckCandidateStatus::RoomNotAnnounced {
            attached_at_unix_ms: None,
        },
        CheckCandidateStatus::LinkStale { since_unix_ms: 9 },
        CheckCandidateStatus::Away {
            reason: PlacementRejectionReason::Drained,
            sentence: "drained, refusing new work".into(),
        },
        CheckCandidateStatus::Fits { room_seq: 10 },
        CheckCandidateStatus::WaitsFor {
            executor_name: "preferred".into(),
            room_seq: 11,
            first_room: None,
        },
        CheckCandidateStatus::NotOffered(PlacementRejectionReason::CadenceTurn {
            check: "macos-tests".into(),
            platform: "macos".into(),
            ahead_request_id: "ahead".into(),
            ahead_waiting_since_unix_ms: 12,
        }),
    ];
    for status in &statuses {
        match status {
            CheckCandidateStatus::Offered
            | CheckCandidateStatus::Declined(_)
            | CheckCandidateStatus::OfferUndelivered { .. }
            | CheckCandidateStatus::NoRoomFits { .. }
            | CheckCandidateStatus::RefusedTwice { .. }
            | CheckCandidateStatus::HoldingRoom { .. }
            | CheckCandidateStatus::HoldLost { .. }
            | CheckCandidateStatus::RoomNotAnnounced { .. }
            | CheckCandidateStatus::LinkStale { .. }
            | CheckCandidateStatus::Away { .. }
            | CheckCandidateStatus::Fits { .. }
            | CheckCandidateStatus::WaitsFor { .. }
            | CheckCandidateStatus::NotOffered(_) => {}
        }
    }
    let account = CheckPlacementAccount {
        request_id: "r".into(),
        attempt_id: "a".into(),
        machines: statuses
            .into_iter()
            .enumerate()
            .map(|(i, status)| CheckPlacementCandidate {
                unreadable_memory: Vec::new(),
                executor_name: format!("machine{i}x"),
                status,
                superseded: None,
            })
            .collect(),
        pinned: Some(PinnedPlacement {
            executor_name: "home".into(),
            passed_over: vec!["kept-off".into()],
            binding: None,
            warmth: false,
        }),
    };
    let held =
        cairn_fleet::placement_account::describe_queued_hold(&[], Some(&account), None).unwrap();
    let names = account
        .machines
        .iter()
        .map(|machine| machine.executor_name.clone())
        .chain(["kept-off".to_string()]);
    for name in names {
        assert!(held.contains(&name), "{name} in {held}");
        let standing = cairn_fleet::placement_account::describe_machine_standing(&account, &name)
            .unwrap_or_else(|| panic!("{name} has a standing"));
        assert!(!standing.is_empty(), "{name}");
    }
    assert!(
        held.contains("in line: behind main's cadence lane for macos-tests on macos"),
        "{held}"
    );
    assert_eq!(
        cairn_fleet::placement_account::describe_machine_standing(&account, "nowhere"),
        None
    );
}

#[test]
fn empty_first_snapshot_reconciles_stale_persisted_route_without_public_change() {
    let temp = tempfile::tempdir().unwrap();
    let route_path = temp.path().join("lifetime-routes.json");
    let pool = Fleet::with_residency_route_path(route_path.clone());
    let executor_id = "snapshot".to_string();
    let request = dev_instance_request("stale-lease");
    pool.update_residency_routes(|known| {
        known.insert(
            (executor_id.clone(), request.holder.storage_key()),
            ResidencyRoute {
                holder: request.holder.clone(),
                repository: request.repository.clone(),
                executor_id: executor_id.clone(),
                pending: false,
            },
        );
    })
    .unwrap();

    let (_, connection) = fleet_entry(&executor_id, "macos", 0, &[]);
    let generation = pool
        .attach_advertised_executor(
            ExecutorHello::simulated(connection.advertisement.into_inner()),
            connection.sender,
            false,
        )
        .expect("attach");
    assert!(!pool.set_executor_snapshot(
        &executor_id,
        generation,
        FleetSnapshot::default(),
        ExecutorSubstrateReport::default(),
    ));
    assert!(pool.residency_routes.lock().unwrap().is_empty());

    drop(pool);
    assert!(Fleet::with_residency_route_path(route_path)
        .residency_routes
        .lock()
        .unwrap()
        .is_empty());
}

#[test]
fn lifetime_route_authority_recovers_after_transient_persistence_failure() {
    let temp = tempfile::tempdir().unwrap();
    let blocked_parent = temp.path().join("blocked");
    std::fs::write(&blocked_parent, "not a directory").unwrap();
    let route_path = blocked_parent.join("lifetime-routes.json");
    let pool = Fleet::with_residency_route_path(route_path.clone());
    let route = ResidencyRoute {
        holder: ResidencyHolder::DevInstance {
            instance_id: "launcher".into(),
        },
        repository: dev_instance_request("launcher").repository,
        executor_id: "first".into(),
        pending: true,
    };

    pool.reserve_pending_residency_route(route).unwrap_err();
    let mut request = dev_instance_request("new-instance");
    assert!(matches!(
        pool.resolve_residency_acquire_route(&mut request),
        Err(ResidencyResult::Failed {
            kind: ResidencyFailureKind::Persistence,
            ..
        })
    ));

    std::fs::remove_file(&blocked_parent).unwrap();
    std::fs::create_dir(&blocked_parent).unwrap();

    assert!(pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .is_none());
    assert!(route_path.is_file());
    assert!(pool.residency_route_store_error.lock().unwrap().is_none());
}

#[test]
fn fleet_lifetime_retry_routes_to_original_executor() {
    let pool = open_test_fleet();
    let first = answering_fleet_entry("first", "linux", 10, &[]);
    let second = answering_fleet_entry("second", "linux", 0, &[]);
    pool.lock_connections().extend([first, second]);
    let mut request = dev_instance_request("launcher");
    let persisted_repository = RepositoryLocator::ManagedObjects {
        project_id: "p".into(),
        repository_id: "repo".into(),
        object_format: GitObjectFormat::Sha1,
    };
    pool.residency_routes.lock().unwrap().insert(
        ("first".into(), request.holder.storage_key()),
        ResidencyRoute {
            holder: request.holder.clone(),
            repository: persisted_repository.clone(),
            executor_id: "first".into(),
            pending: false,
        },
    );
    let selected = pool
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .unwrap();
    assert_eq!(selected.executor_id, "first");
    assert_eq!(request.repository, persisted_repository);
}

#[test]
fn a_restarted_runner_acquires_a_service_where_its_persisted_route_says() {
    let temp = tempfile::tempdir().unwrap();
    let route_path = temp.path().join("routes.json");
    let request = fleet_residency_request(ResidencyHolder::Service {
        service_id: "thread:p:t-1:bugs".into(),
    });
    Fleet::with_residency_route_path(route_path.clone())
        .update_residency_routes(|routes| {
            routes.insert(
                ("pi1".into(), request.holder.storage_key()),
                ResidencyRoute {
                    holder: request.holder.clone(),
                    repository: request.repository.clone(),
                    executor_id: "pi1".into(),
                    pending: false,
                },
            );
        })
        .unwrap();

    let restarted = Fleet::with_residency_route_path(route_path);
    restarted.lock_connections().extend([
        answering_fleet_entry("pi1", "linux", 3, &[]),
        answering_fleet_entry(COLOCATED_EXECUTOR_ID, "linux", 0, &[]),
    ]);
    let mut request = request;
    let selected = restarted
        .resolve_residency_acquire_route(&mut request)
        .unwrap()
        .expect("a live route settles the placement");
    assert_eq!(selected.executor_id, "pi1");
}

fn register_resident_secret(id: &str) -> cairn_core::security::SecretGuard<'static> {
    use cairn_core::security::{registry, SecretCategory, SecretId, SecretMaterial};
    registry()
        .register(
            SecretId::new(id),
            SecretCategory::CallbackCredential,
            "unit test",
            SecretMaterial::from_string(RESIDENT_SECRET.to_string()),
        )
        .expect("registerable")
}

fn subscribed_events(pool: &Fleet) -> Arc<Mutex<Vec<ResidentProcessEvent>>> {
    let received = Arc::new(Mutex::new(Vec::new()));
    let captured = received.clone();
    pool.subscribe_resident_process_events(move |event| {
        captured.lock().unwrap().push(event);
    })
    .detach();
    received
}

fn resident_output_text(events: &[ResidentProcessEvent]) -> String {
    events
        .iter()
        .filter_map(|event| match &event.event {
            ResidentProcessEventKind::Output { data, .. } => {
                Some(String::from_utf8_lossy(data).into_owned())
            }
            _ => None,
        })
        .collect()
}

#[test]
fn a_credential_split_across_two_resident_events_is_caught() {
    let _guard = register_resident_secret("resident-split");
    for at in 1..RESIDENT_SECRET.len() {
        let pool = open_test_fleet();
        let (executor_tx, _executor_rx) = mpsc::unbounded_channel();
        let generation = pool.attach_executor(executor_tx);
        let received = subscribed_events(&pool);
        let residency = fleet_residency(
            ResidencyHolder::Service {
                service_id: "channel-imessage".into(),
            },
            None,
        );
        let output = |data: &[u8]| ResidentProcessEvent {
            holder: residency.holder.clone(),
            incarnation_id: residency.incarnation_id.clone(),
            cell_epoch: 7,
            process_key: "main".into(),
            process_generation: 2,
            event: ResidentProcessEventKind::Output {
                sequence: 1,
                stream: cairn_common::executor_protocol::ResidentProcessStream::Stdout,
                data: data.to_vec(),
            },
        };
        let full = format!("env: {RESIDENT_SECRET}\n");
        let (left, right) = full.split_at(at);
        for chunk in [left, right] {
            pool.handle_executor_message(
                COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::ResidentProcessEvent {
                    event: output(chunk.as_bytes()),
                },
            );
        }
        // WHY: the scrubber registry is process-wide, so other tests in this
        // binary shift how much is withheld mid-stream; only the total after
        // the exit is independent of what ran beside it.
        pool.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::ResidentProcessEvent {
                event: exited(&residency),
            },
        );
        let seen = resident_output_text(&received.lock().unwrap());
        assert!(
            !seen.contains(RESIDENT_SECRET),
            "leaked at split {at}: {seen}"
        );
        assert_eq!(seen, "env: [REDACTED]\n", "split {at}");
    }
}

fn exited(residency: &CellResidency) -> ResidentProcessEvent {
    ResidentProcessEvent {
        holder: residency.holder.clone(),
        incarnation_id: residency.incarnation_id.clone(),
        cell_epoch: 7,
        process_key: "main".into(),
        process_generation: 2,
        event: ResidentProcessEventKind::State {
            status: cairn_common::executor_protocol::ResidentProcessStatus::Exited {
                exit_signal: None,
                finished_at_unix_ms: 42,
                exit_code: Some(0),
                restartable: false,
                executor_lost: false,
                evidence: None,
            },
        },
    }
}

#[test]
fn a_resident_exit_releases_the_withheld_tail_before_the_exit_itself() {
    let _guard = register_resident_secret("resident-exit");
    let pool = open_test_fleet();
    let (executor_tx, _executor_rx) = mpsc::unbounded_channel();
    let generation = pool.attach_executor(executor_tx);
    let received = subscribed_events(&pool);
    let residency = fleet_residency(
        ResidencyHolder::Service {
            service_id: "channel-imessage".into(),
        },
        None,
    );
    let event = |kind| ResidentProcessEvent {
        holder: residency.holder.clone(),
        incarnation_id: residency.incarnation_id.clone(),
        cell_epoch: 7,
        process_key: "main".into(),
        process_generation: 2,
        event: kind,
    };
    // WHY: a proper prefix of the registered credential is withheld whatever
    // else this binary registered into the process-wide registry.
    let head = &RESIDENT_SECRET[..8];
    pool.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::ResidentProcessEvent {
            event: event(ResidentProcessEventKind::Output {
                sequence: 1,
                stream: cairn_common::executor_protocol::ResidentProcessStream::Stdout,
                data: format!("done {head}").into_bytes(),
            }),
        },
    );
    assert_eq!(
        resident_output_text(&received.lock().unwrap()),
        "done ",
        "the unsettled tail must wait"
    );
    pool.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::ResidentProcessEvent {
            event: event(ResidentProcessEventKind::State {
                status: cairn_common::executor_protocol::ResidentProcessStatus::Exited {
                    exit_signal: None,
                    finished_at_unix_ms: 42,
                    exit_code: Some(0),
                    restartable: false,
                    executor_lost: false,
                    evidence: None,
                },
            }),
        },
    );
    let seen = received.lock().unwrap();
    assert_eq!(
        resident_output_text(&seen),
        format!("done {head}"),
        "the exit owes the stream its tail"
    );
    let last = seen.last().expect("an event");
    assert!(
        matches!(last.event, ResidentProcessEventKind::State { .. }),
        "the tail must arrive before the exit, not after it"
    );
}

#[test]
fn revoking_a_runner_context_unregisters_its_capability() {
    use cairn_core::security::registry;

    let capability = "runner-context-capability-3824";
    let label = "request-3824:attempt-3824";
    let registered = |present: bool| {
        let prefix = format!("batch-capability:{label}:");
        assert_eq!(
            registry()
                .metadata()
                .iter()
                .any(|entry| entry.id.as_str().starts_with(&prefix)),
            present
        );
    };
    let pool = open_test_fleet();
    pool.runner_contexts.lock().unwrap().insert(
        capability.into(),
        RunnerContextEntry::new(
            capability,
            label,
            RunnerCallbackContext {
                request: None,
                run_context: None,
                check_status_board: None,
                run_batch_request_id: None,
                live_checkout: false,
                executor_binding: Some(RunnerContextExecutorBinding {
                    executor_id: "executor-3824".into(),
                    link: BatchLink::Bound(1),
                    request_id: "request-3824".into(),
                    attempt_id: "attempt-3824".into(),
                }),
                output: output_guard::RelayedOutput::shared(),
            },
        ),
    );
    registered(true);
    let mut sanitizer = cairn_core::security::Sanitizer::exact();
    assert_eq!(sanitizer.text(capability), "[REDACTED]");

    pool.settle_runner_contexts_for_request("request-3824", "attempt-3824");
    registered(false);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_execution_outlives_the_runtime_of_the_wave_that_opened_it() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let check = |request_id: &str| {
        let mut request = provenance_request();
        request.request_id = request_id.into();
        request.repository = RepositoryLocator::ScratchOnly {
            owner_id: request.project_id.clone(),
        };
        request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
        let item = PureVerdictBatchItem {
            manual_request_id: None,
            result_identity: result_identity(),
            process: cache_batch_item(Vec::new()),
        };
        (request, item)
    };

    let (cancel_wave, wave_cancelled) = oneshot::channel::<()>();
    let wave_orch = orch.clone();
    let (request, item) = check("wave");
    let wave = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            tokio::select! {
                _ = wave_orch
                    .fleet
                    .submit_pure_verdict_check(&wave_orch, request, item, None, None, cairn_fleet::seat::CheckSeat::Ordinary) => {
                    panic!("the wave is cancelled before its check settles")
                }
                _ = wave_cancelled => {}
            }
        });
    });
    let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await else {
        panic!("the wave's check is offered");
    };

    let follower_orch = orch.clone();
    let (request, item) = check("follower");
    let follower = cairn_common::task::spawn(async move {
        follower_orch
            .fleet
            .submit_pure_verdict_check(
                &follower_orch,
                request,
                item,
                None,
                None,
                cairn_fleet::seat::CheckSeat::Ordinary,
            )
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while !orch
            .fleet
            .in_flight
            .lock()
            .unwrap()
            .by_key
            .values()
            .any(|execution| execution.subscribers.len() == 2)
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the follower joins the wave's execution");

    cancel_wave.send(()).unwrap();
    tokio::task::spawn_blocking(move || wave.join())
        .await
        .unwrap()
        .expect("the wave's thread ends cleanly");

    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id },
    );
    let granted = tokio::time::timeout(Duration::from_secs(10), next_work_frame(&mut executor))
        .await
        .ok()
        .flatten();
    let Some(ExecutorMessage::Granted { request, .. }) = granted else {
        panic!("the shared check is still granted after the wave is gone; got {granted:?}");
    };
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome: passed_check_batch(&request, generation),
        },
    );

    let delivered = tokio::time::timeout(Duration::from_secs(10), follower)
        .await
        .expect("the follower is answered")
        .unwrap();
    assert!(
        matches!(
            &delivered,
            Ok(CoalescedCellOutcome {
                outcome: CellOutcome::Completed {
                    exit_code: Some(0),
                    ..
                },
                ..
            })
        ),
        "the follower receives the machine's answer, not a vanished leader: {:?}",
        delivered.as_ref().map(|delivered| &delivered.outcome)
    );
}

fn passed_check_batch(request: &CellRequest, generation: u64) -> CellOutcome {
    use cairn_common::executor_protocol::ProcessBatchItemOutcome;
    let mut outcome = completed_for(request, COLOCATED_EXECUTOR_ID, generation);
    if let CellOutcome::Completed { output, .. } = &mut outcome {
        *output = serde_json::to_string(&[ProcessBatchItemOutcome {
            teardown: None,
            header: "item".into(),
            body: "ok".into(),
            succeeded: true,
            suspended: false,
            images: Vec::new(),
            exit_code: Some(0),
            timed_out: false,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: 1,
            peak_rss_bytes: None,
            cgroup_memory_peak_bytes: None,
            peak_process: None,
            cpu: None,
            granted_units: None,
            disk_delta_bytes: None,
            sandbox_denials: Vec::new(),
            tracked_modifications: None,
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            toolchain_fingerprint: None,
            verdict_environment_hash: None,
            stop: None,
            build_jobs: None,
            unrecorded_cache_checkpoint: None,
            profile_refusal: None,
            withheld_login_provider: None,
            build_job_processes: None,
            operator_environment: None,
        }])
        .unwrap();
    }
    outcome
}

#[tokio::test]
async fn cross_verdict_stamp_on_grant_preserves_physical_placement() {
    use cairn_common::executor_protocol::{CrossVerdictTarget, VerdictTarget};
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let target = VerdictTarget {
        triple: "aarch64-unknown-linux-gnu".into(),
        sysroot_digest: "matching-digest".into(),
    };
    {
        let mut connections = orch.fleet.lock_connections();
        let local = connections.get_mut(COLOCATED_EXECUTOR_ID).unwrap();
        let caps = &mut local.advertisement.make_mut().capabilities;
        caps.os = "macos".into();
        caps.cross_linux_targets = vec![target.clone()];
    }
    let mut request = provenance_request();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    request.verdict_platforms = vec!["linux".into()];
    request.cross_verdict_targets = vec![CrossVerdictTarget {
        host_os: "macos".into(),
        triple: target.triple.clone(),
        sysroot_digest: target.sysroot_digest.clone(),
    }];
    let check = cairn_common::task::spawn({
        let orch = orch.clone();
        async move {
            orch.fleet
                .submit_pure_verdict_check(
                    &orch,
                    request,
                    PureVerdictBatchItem {
                        manual_request_id: None,
                        result_identity: result_identity(),
                        process: cache_batch_item(Vec::new()),
                    },
                    None,
                    None,
                    cairn_fleet::seat::CheckSeat::Ordinary,
                )
                .await
        }
    });
    let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await else {
        panic!("expected a cross offer");
    };
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Claim { entry_id },
    );
    let Some(ExecutorMessage::Granted {
        request,
        batch: Some(batch),
        ..
    }) = next_work_frame(&mut executor).await
    else {
        panic!("expected a cross grant");
    };
    assert_eq!(batch.items[0].verdict_target.as_ref(), Some(&target));
    orch.fleet.handle_executor_message(
        COLOCATED_EXECUTOR_ID,
        generation,
        ExecutorMessage::Result {
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            outcome: CellOutcome::Cancelled {
                request_id: request.request_id,
                attempt_id: request.attempt_id,
            },
        },
    );
    let delivery = tokio::time::timeout(Duration::from_secs(10), check)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let placement = delivery.account.placement.unwrap();
    assert_eq!(placement.platform.unwrap().os, "macos");
    assert_eq!(placement.verdict_target, Some(target));
}

#[tokio::test]
async fn a_horizon_that_arrives_during_a_re_offer_records_the_refusal_it_returns() {
    let temp = tempfile::tempdir().unwrap();
    let orch = test_orchestrator(temp.path()).await;
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let detail = "project p is provisioning for request holder, 1s ago";
    let fleet = orch.fleet.clone();
    let machine = cairn_common::task::spawn(async move {
        let Some(ExecutorMessage::Offer { entry_id, .. }) = next_work_frame(&mut executor).await
        else {
            panic!("the request is offered");
        };
        fleet.handle_executor_message(
            COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Decline {
                entry_id,
                reason: DeclineReason::ProjectProvisioning,
                detail: Some(detail.into()),
                disk: None,
            },
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        fleet.announce_room_with_memory_for_test(
            COLOCATED_EXECUTOR_ID,
            generation,
            Some((256 << 30, 512 << 30)),
        );
        assert!(matches!(
            next_work_frame(&mut executor).await,
            Some(ExecutorMessage::Offer { .. })
        ));
        while next_work_frame(&mut executor).await.is_some() {}
    });
    let mut request = provenance_request();
    request.request_id = "reoffer-expired".into();
    request.repository = RepositoryLocator::ScratchOnly {
        owner_id: request.project_id.clone(),
    };
    request.wait_horizon_unix_ms = unix_time_ms() + 2_500;
    let outcome = orch.fleet.submit(&orch, request).await;
    machine.abort();

    let CellOutcome::Unavailable { diagnostic, .. } = outcome else {
        panic!("a request whose horizon passed is refused: {outcome:?}");
    };
    let newest = orch
        .fleet
        .recent_placements
        .lock()
        .unwrap()
        .iter()
        .rev()
        .find(|decision| decision.request_id == "reoffer-expired")
        .cloned()
        .expect("the request has placement decisions");
    let PlacementOutcome::Refused {
        diagnostic: recorded,
    } = &newest.outcome
    else {
        panic!("the newest decision is the refusal: {newest:?}");
    };
    assert_eq!(recorded, &diagnostic);
    assert!(
        newest.rejected.iter().any(|rejection| matches!(
            &rejection.reason,
            PlacementRejectionReason::Declined { detail: Some(said), .. } if said == detail
        )),
        "{newest:?}"
    );
    assert!(
        !newest.binding.is_empty(),
        "the refusal carries its binding chain"
    );
}
