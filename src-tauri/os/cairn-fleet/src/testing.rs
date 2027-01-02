pub mod executors;

use crate::{
    coalescing::{CoalescedDelivery, CoalescedSubscriber, CoalescingKey, PlacementDemand},
    queue,
    runtime::FleetRuntime,
    RequestIdentity,
};
use cairn_common::executor_protocol::SandboxCapabilityEvidence;
use cairn_common::executor_protocol::{CellExecutionMeta, CellOutcome, CommandResourceIdentity};
use cairn_common::executor_protocol::{
    CellRequest, ExecutorSelector, MutationPolicy, RepositoryLocator,
};
use cairn_common::wire_vocabulary::{CellAdmissionKind, CellPriority};
use cairn_domain::CheckResultIdentity;
use tokio::sync::oneshot;

use crate::connection::ExecutorConnectionState;
use crate::{load, unix_time_ms, warm_roots};
use cairn_common::executor_protocol::{
    CellOccupancy, CellResidency, ExecutorAdvertisement, ExecutorCapabilities, ExecutorIdentity,
    ExecutorSubstrateReport, GitObjectFormat, MachineRole, PublicationKind,
    ResidencyAcquireRequest, ResidencyHolder, WarmRepositoryRoots, WarmRootInventory,
};
use cairn_config::fleet::COLOCATED_EXECUTOR_ID;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::mpsc;

pub fn targeted_request(os: &str) -> CellRequest {
    CellRequest {
        cross_verdict_targets: Vec::new(),
        request_id: "r".into(),
        attempt_id: "a".into(),
        project_id: "p".into(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        },
        base_commit: "base".into(),
        command: "true".into(),
        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
        placement_work_class: cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
        owner: None,
        cwd: String::new(),
        env: Vec::new(),
        priority: CellPriority::ReviewCheck,
        wait_horizon_unix_ms: unix_time_ms() + 1_000,
        waiting_since_unix_ms: 0,
        timeout_ms: 1_000,
        mutation_policy: MutationPolicy::PureVerdict,
        requesting_job_id: None,
        affinity_key: None,
        executor: Some(ExecutorSelector {
            os: Some(os.into()),
            ..ExecutorSelector::default()
        }),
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
    }
}

pub fn fleet_entry_at(
    id: &str,
    os: &str,
    load: usize,
    warm: &[&str],
    observed_at_unix_ms: u64,
) -> (String, ExecutorConnectionState) {
    let (sender, receiver) = mpsc::unbounded_channel();
    std::mem::forget(receiver);
    let identity = ExecutorIdentity {
        device_id: format!("device-{id}"),
        executor_id: id.into(),
        display_name: id.into(),
    };
    let mut entry = ExecutorConnectionState {
        host_memory_history: Arc::default(),
        drained: false,
        drain_blockers: Vec::new(),
        drain_state: Default::default(),
        lease: None,
        work_policy: None,
        capacity_reservation: Default::default(),
        capacity_revision: 0,
        update_hold: false,
        machine_role: MachineRole::General,
        publish_kinds: PublicationKind::PUBLISHER_DEFAULT.to_vec(),
        model_residents: Vec::new(),
        identity: identity.clone(),
        windows_sample_received_at: None,
        windows_probe_received_at: None,
        windows_probe_watermark: 0,
        windows_sample_boot_id: None,
        windows_sample_watermark: 0,
        advertisement: crate::connection::HeldAdvertisement::new(ExecutorAdvertisement {
            identity,
            capabilities: ExecutorCapabilities {
                cross_linux_targets: Vec::new(),
                os: os.into(),
                arch: "x86_64".into(),
                logical_cores: 8,
                concurrency_capacity: None,
                toolchains: vec!["rust".into()],
                projects_served: vec!["p".into()],
                disk_budget_bytes: None,
                memory_budget_bytes: None,
                sandbox: None,
                toolchain_detection: None,
                build_prerequisites: None,
                containment: None,
                page_call_programs: None,
                github_credential: None,
                publish_isolation: None,
                windows_isolation: None,
                machine_services: Vec::new(),
                credential_floor_service_residents: false,
                resident_output_end: false,
                terminal_command_hold: false,
                service_recovery: false,
                service_bounds: None,
                command_cgroups: None,
                fence_unavailable: None,
                isolated_bucket_projections: false,
                memory_limited_cargo_jobs: false,
                external_program_residents: false,
                node: None,
            },
            current_load: load,
            observed_at_unix_ms,
            liveness_observed_at_unix_ms: None,
            facts_stale_refresh_blocked: None,
            last_refresh: None,
            node_scratches: Vec::new(),
        }),
        warm_roots: Arc::new(warm_roots::WarmRootSet::from_inventory(WarmRootInventory {
            revision: 1,
            repositories: vec![test_warm_roots("repo", warm)],
        })),
        warm_roots_resync_requested: false,
        object_link: Arc::default(),
        generation: 1,
        sender,
        snapshot: Arc::default(),
        posted_account: None,
        snapshots_received: 0,
        dev_inventory_sweep_claimed: false,
        witnessed_grants: HashSet::new(),
        last_progress_unix_ms: observed_at_unix_ms,
        health: Arc::new(ExecutorSubstrateReport {
            applied_policy: cairn_common::executor_protocol::ExecutorRuntimePolicy {
                maximum_queue_depth: 64,
                ..Default::default()
            },
            ..Default::default()
        }),
        publishes_machine_samples: false,
        live_usage: load::LiveUsageIndex::default(),
        batch_progress: Default::default(),
        executor_build_id: None,
        last_update: None,
        peer_protocol: cairn_common::executor_protocol::PeerProtocol::CURRENT,
        colocated: id == COLOCATED_EXECUTOR_ID,
        preparation_refusals: HashMap::new(),
        learned_repositories: Arc::default(),
        link_clock: Arc::default(),
        offer_silence: None,
        offer_answers: 0,
        offer_probe: None,
        link_path: None,
        room: None,
    };
    entry.assume_work_policy_applied_for_test();
    (id.into(), entry)
}

pub fn fleet_residency_request(holder: ResidencyHolder) -> ResidencyAcquireRequest {
    ResidencyAcquireRequest {
        dev_setup_memory_bytes: 0,
        dev_home_actor: None,
        explicit_executor_name: None,
        holder,
        executor: None,
        owner_ref: None,
        selector: None,
        repository: RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "repo".into(),
            absolute_path: "/repo".into(),
        },
        initial_base_commit: "base".into(),
        footprint: cairn_common::executor_protocol::ResidencyFootprint::default(),
        death_policy: cairn_common::executor_protocol::OwnerDeathPolicy {
            heartbeat_timeout_ms: 30_000,
            reclaim_grace_ms: 10_000,
        },
        priority: CellPriority::AgentInteractive,
        wait_horizon_unix_ms: 1,
        waiting_since_unix_ms: 0,
    }
}

pub fn fleet_residency(
    holder: ResidencyHolder,
    owner_ref: Option<cairn_common::executor_protocol::CellOwnerRef>,
) -> CellResidency {
    let request = fleet_residency_request(holder.clone());
    CellResidency {
        dev_setup_memory_bytes: 0,
        shared_memory_acquisitions: Vec::new(),
        retirement: None,
        holder,
        repository: request.repository,
        owner_ref,
        selector: None,
        incarnation_id: "incarnation".into(),
        current_base_commit: "base".into(),
        phase: cairn_common::executor_protocol::ResidencyPhase::Active,
        last_heartbeat_unix_ms: 1,
        reclaim_deadline_unix_ms: 0,
        death_policy: request.death_policy,
        footprint: request.footprint,
        state_revision: 1,
        events: Vec::new(),
    }
}

pub fn materialization_read_cell(
    cell_id: &str,
    job_id: &str,
) -> cairn_common::executor_protocol::PersistentCellState {
    let residency = fleet_residency(
        ResidencyHolder::Job {
            job_id: job_id.into(),
        },
        Some(cairn_common::executor_protocol::CellOwnerRef {
            project_id: "p".into(),
            project_key: Some("cairn".into()),
            issue_number: Some(1),
            job_id: Some(job_id.into()),
            execution_seq: Some(1),
            node_kind: Some("builder".into()),
        }),
    );
    cairn_common::executor_protocol::PersistentCellState {
        observed_head: None,
        size_bytes: 0,
        class_completions: Vec::new(),
        executor_id: String::new(),
        executor_display_name: None,
        project_id: "p".into(),
        cell_id: cell_id.into(),
        path: format!("/cells/{cell_id}"),
        workspace_name: cell_id.into(),
        repository: "repo".into(),
        checkout_kind: Default::default(),
        git_common_dir: None,
        authority_path: format!("/authority/{cell_id}"),
        lifecycle: cairn_common::executor_protocol::PersistentCellLifecycle::Active,
        cell_epoch: 7,
        last_sealed_commit: Some("base".into()),
        last_distance: None,
        quarantine_reason: None,
        last_used_unix_ms: 1,
        last_affinity_key: None,
        preparation_fingerprint: Some("generation".into()),
        residency: Some(CellResidency {
            incarnation_id: format!("incarnation-{cell_id}"),
            ..residency
        }),
        occupancy: CellOccupancy::default(),
        seeded_from: None,
    }
}

pub fn test_warm_roots(repository_id: &str, commits: &[&str]) -> WarmRepositoryRoots {
    WarmRepositoryRoots {
        repository: RepositoryLocator::ManagedObjects {
            project_id: "p".into(),
            repository_id: repository_id.into(),
            object_format: GitObjectFormat::Sha1,
        }
        .identity(),
        commits: commits.iter().map(|commit| commit.to_string()).collect(),
    }
}

pub fn dev_instance_request(instance_id: &str) -> ResidencyAcquireRequest {
    fleet_residency_request(ResidencyHolder::DevInstance {
        instance_id: instance_id.into(),
    })
}

pub(crate) const NOW: u64 = 1_000_000_000;

#[cfg(test)]
pub(crate) fn fleet_entry(
    id: &str,
    os: &str,
    load: usize,
    warm: &[&str],
) -> (String, ExecutorConnectionState) {
    fleet_entry_at(id, os, load, warm, NOW)
}

#[cfg(test)]
pub(crate) fn model_resident(
    phase: &str,
    held_gib: u64,
) -> cairn_common::executor_protocol::MachineModelResident {
    cairn_common::executor_protocol::MachineModelResident {
        model: "deepseek-ai/DeepSeek-V4-Flash".into(),
        deployment: "dsv4f-tp2".into(),
        phase: phase.into(),
        held_bytes: Some(held_gib << 30),
        unified: true,
        pinned: false,
        leased: false,
        evictable_at_unix_ms: None,
        engine_names: vec!["cairn-dsv4f-tp2-r0".into()],
        live_usage: None,
    }
}

#[cfg(test)]
pub(crate) fn measured(
    entry: &mut ExecutorConnectionState,
    cpu_utilization: f64,
    available_memory_bytes: u64,
    free_volume_bytes: u64,
) {
    measured_at(
        entry,
        cpu_utilization,
        available_memory_bytes,
        free_volume_bytes,
        NOW,
    );
}

#[cfg(test)]
pub(crate) fn measured_at(
    entry: &mut ExecutorConnectionState,
    cpu_utilization: f64,
    available_memory_bytes: u64,
    free_volume_bytes: u64,
    measured_at_unix_ms: u64,
) {
    Arc::make_mut(&mut entry.health).machine = cairn_common::executor_protocol::MachineTelemetry {
        host_temp: None,
        cpu: cairn_common::wire_vocabulary::Measurement::measured(
            measured_at_unix_ms,
            cairn_common::executor_protocol::CpuPressure {
                utilization: cpu_utilization,
                user: cpu_utilization,
                system: 0.0,
                logical_cores: 8,
                clusters: None,
            },
        ),
        memory: cairn_common::wire_vocabulary::Measurement::measured(
            measured_at_unix_ms,
            cairn_common::executor_protocol::MachineMemory {
                total_bytes: 64 * 1024 * 1024 * 1024,
                available_bytes: available_memory_bytes,
            },
        ),
        volume: cairn_common::wire_vocabulary::Measurement::measured(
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

impl<H> crate::runtime::FleetRuntime<H> {
    pub fn attach_unreported_machine_for_test(
        &self,
        id: &str,
    ) -> mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage> {
        let (id, mut connection) = fleet_entry_at(id, "linux", 0, &[], 1_000_000_000);
        let (sender, receiver) = mpsc::unbounded_channel();
        connection.sender = sender;
        connection.snapshots_received = 0;
        self.connections.lock().insert(id, connection);
        receiver
    }
}

pub fn executing_fixture(
    request_id: &str,
) -> cairn_common::executor_protocol::ExecutingCellRequest {
    use cairn_common::executor_protocol::ExecutingCellRequest;
    ExecutingCellRequest {
        executor_id: COLOCATED_EXECUTOR_ID.into(),
        cell_id: "cell".into(),
        request_id: request_id.into(),
        attempt_id: "attempt".into(),
        owner: None,
        command_class: Default::default(),
        command: "bun run test:rust".into(),
        started_at_unix_ms: unix_time_ms(),
        process_ids: vec![4242],
        priority: Some(CellPriority::ReviewCheck),
        subscriber_count: 1,
        resource_reservation: Default::default(),
        command_resource_identity: None,
        learned_estimate: None,
        live_usage: None,
        build_jobs: None,
        adopted: None,
        memory_phase: None,
        standalone: false,
    }
}

pub fn executing(
    command: &str,
    upper_duration_ms: u64,
) -> cairn_common::executor_protocol::ExecutingCellRequest {
    use cairn_common::executor_protocol::{ExecutingCellRequest, ResourceReservation};
    ExecutingCellRequest {
        executor_id: String::new(),
        cell_id: "cell".into(),
        request_id: command.into(),
        attempt_id: "attempt".into(),
        owner: None,
        command_class: cairn_common::executor_protocol::CellCommandClass::CargoTest,
        command: command.into(),
        started_at_unix_ms: 1_000_000_000,
        process_ids: Vec::new(),
        priority: None,
        subscriber_count: 1,
        resource_reservation: ResourceReservation::default(),
        command_resource_identity: None,
        learned_estimate: Some(cairn_common::executor_protocol::LearnedResourceEstimate {
            sample_count: 20,
            upper_duration_ms: Some(upper_duration_ms),
            upper_peak_rss_bytes: None,
            upper_disk_growth_bytes: None,
        }),
        live_usage: None,
        build_jobs: None,
        adopted: None,
        memory_phase: None,
        standalone: false,
    }
}

use crate::candidate_survey::survey_candidates;
use crate::connection::{executor_public_name, selected_executor, SelectedExecutor};
use crate::placement_facts::unresolved_rationale;
use cairn_common::executor_protocol::{
    ObservationReuse, PlacementMobility, PlacementReason, PlacementRejection,
    PlacementRejectionReason, PlacementSelection, PlacementSyncCost,
};
use cairn_common::wire_vocabulary::Measurement;

#[derive(Debug)]
pub struct PlacementDraft {
    pub selected: Option<(SelectedExecutor, PlacementSelection)>,
    pub rejected: Vec<PlacementRejection>,
}

pub fn place(
    connections: &HashMap<String, ExecutorConnectionState>,
    request: &CellRequest,
) -> Result<PlacementDraft, String> {
    let survey =
        survey_candidates(connections, &[], request, NOW).map_err(|failure| failure.diagnostic)?;
    let selected = match survey.usable.as_slice() {
        [only] => Some((selected_executor(only), sole_selection(only, request))),
        _ => None,
    };
    Ok(PlacementDraft {
        selected,
        rejected: survey.rejected,
    })
}

fn sole_selection(entry: &ExecutorConnectionState, request: &CellRequest) -> PlacementSelection {
    PlacementSelection {
        executor_name: executor_public_name(entry),
        executor_id: entry.identity.executor_id.clone(),
        colocated: entry.colocated,
        reason: PlacementReason::OnlyCandidate,
        tie_break: None,
        readings: crate::eligibility::placement_readings(&entry.health.machine),
        reservation: request.resource_reservation.clone(),
        reservation_rationale: unresolved_rationale(&request.resource_reservation),
        sync_cost: PlacementSyncCost::Unknown,
        object_transfer: None,
        observation_reuse: if entry.colocated {
            ObservationReuse::Colocated
        } else {
            ObservationReuse::UntrustedRemoteEnvironment
        },
        prediction: None,
        memory_ceiling: None,
        process_fit_waived: None,
        nested_sandbox_waived: None,
        restart_exposure: None,
        process_demand: None,
        cache_distance: None,
    }
}

pub fn choose_executor(
    connections: &HashMap<String, ExecutorConnectionState>,
    request: &CellRequest,
) -> Result<Option<SelectedExecutor>, String> {
    Ok(place(connections, request)?
        .selected
        .map(|(selected, _)| selected))
}

pub fn chosen(draft: &PlacementDraft) -> &PlacementSelection {
    &draft.selected.as_ref().expect("a machine was chosen").1
}

pub fn rejection_for<'a>(
    draft: &'a PlacementDraft,
    executor_id: &str,
) -> &'a PlacementRejectionReason {
    &draft
        .rejected
        .iter()
        .find(|rejection| rejection.executor_id == executor_id)
        .unwrap_or_else(|| panic!("{executor_id} was evaluated"))
        .reason
}

pub fn spillable_request() -> CellRequest {
    let mut request = targeted_request("linux");
    request.executor = None;
    request.placement_mobility = PlacementMobility::SpillEligible;
    request
}

pub fn pipes_reading(entry: &mut ExecutorConnectionState, at_unix_ms: u64, accepted_bytes: u64) {
    let health = Arc::make_mut(&mut entry.health);
    let evidence = health
        .host
        .pipe_health
        .get_or_insert_with(|| cairn_common::pipe_health::PipeHealth::new(true));
    evidence.observe(Measurement::measured(
        at_unix_ms,
        cairn_common::pipe_health::PipeCapacity {
            accepted_bytes,
            at_least: false,
        },
    ));
}

pub fn runtime_update_hold_fixture(entry: &mut ExecutorConnectionState, enabled: bool) {
    published_drains_fixture(entry, enabled, false);
}

pub fn published_drains_fixture(entry: &mut ExecutorConnectionState, update: bool, operator: bool) {
    use cairn_config::drain::{AdmissionEffect, RuntimeDrainContext, RuntimeDrainKind};
    let mut config = cairn_config::fleet::FleetConfig::default();
    let principal = cairn_common::identity::PrincipalRef::Human {
        issuer: "test".into(),
        subject: "runtime-fixture".into(),
        organization: None,
    };
    if operator {
        config
            .drains
            .impose_operator(
                &entry.identity.executor_id,
                &principal,
                "maintenance",
                &[],
                1,
            )
            .unwrap();
    }
    if update {
        config
            .drains
            .impose_runtime(
                &entry.identity.executor_id,
                RuntimeDrainContext {
                    kind: RuntimeDrainKind::SelfUpdate,
                    operation_id: "update".into(),
                    turn_id: "turn".into(),
                    runner_boot_id: "boot".into(),
                    admission_effect: AdmissionEffect::RefuseNewEnvironments,
                },
                &principal,
                "executor update",
                &[],
                2,
            )
            .unwrap();
    }
    use crate::drain_projection::{CommittedDrains, DrainProjection};
    let mut projection = DrainProjection::default();
    projection.install(CommittedDrains::prepare(&config), &config.drains);
    entry.drain_state = projection.view(&entry.identity.executor_id);
    entry.drain_blockers = projection.blockers(&entry.identity.executor_id);
    entry.drained = !entry.drain_blockers.is_empty();
    entry.update_hold = update;
}

use cairn_common::executor_protocol::ProjectPlacementRequirements;

pub fn advertising(entry: &mut ExecutorConnectionState, toolchains: &[&str]) {
    entry.advertisement.make_mut().capabilities.toolchains = toolchains
        .iter()
        .map(|toolchain| toolchain.to_string())
        .collect();
}

pub fn project_needs(setup_toolchains: &[&str], scripts: &[&str]) -> ProjectPlacementRequirements {
    ProjectPlacementRequirements {
        setup_toolchains: setup_toolchains.iter().map(|t| t.to_string()).collect(),
        prerequisite_scripts: scripts.iter().map(|s| s.to_string()).collect(),
        setup_identity: SETUP.into(),
        capabilities: Vec::new(),
        includes_learned: false,
    }
}

pub fn live_checkout() -> RepositoryLocator {
    RepositoryLocator::ExistingCheckout {
        project_id: "p".into(),
        repository_id: "repo".into(),
        absolute_path: "/repo".into(),
    }
}

pub fn prerequisites(
    status: cairn_common::executor_protocol::BuildPrerequisiteStatus,
) -> cairn_common::executor_protocol::BuildPrerequisiteCheck {
    cairn_common::executor_protocol::BuildPrerequisiteCheck {
        script: format!("{LINUX_PREREQUISITES} --check"),
        status,
        detail: "Missing Linux self-hosted runner prerequisites on bbs: cmake libclang-dev\nProvision bbs once with: sudo scripts/setup-self-hosted-runner-linux.sh".into(),
    }
}

pub const LINUX_PREREQUISITES: &str = "scripts/setup-self-hosted-runner-linux.sh";

pub const SETUP: &str = "setup-bun-install";

pub fn capable_and_floored_evidence() -> (SandboxCapabilityEvidence, SandboxCapabilityEvidence) {
    let context = cairn_common::executor_protocol::NestedSandboxProbeContext {
        launcher: cairn_common::executor_protocol::SandboxLauncherClass::Unconfined,
        credential_floor_sha256: None,
        outer_profile_sha256: None,
        fingerprint: Some("f".into()),
        measured_at_unix_ms: 1,
    };
    let capable = SandboxCapabilityEvidence {
        cairn_sandboxed_marker: false,
        nested_sandbox_write_available: true,
        nested_sandbox_write_detail: "live probe succeeded".into(),
        nested_sandbox_write_context: Some(context.clone()),
        violation_recovery: None,
    };
    let floored = SandboxCapabilityEvidence {
        nested_sandbox_write_available: false,
        nested_sandbox_write_detail:
            "outer profile inherited: a confined process cannot apply a second profile".into(),
        nested_sandbox_write_context: Some(
            cairn_common::executor_protocol::NestedSandboxProbeContext {
                credential_floor_sha256: Some("f1007f1007f1007".into()),
                outer_profile_sha256: Some("outer".into()),
                ..context
            },
        ),
        ..capable.clone()
    };
    (capable, floored)
}

pub fn set_sandbox(
    connections: &mut HashMap<String, ExecutorConnectionState>,
    executor_id: &str,
    evidence: Option<SandboxCapabilityEvidence>,
) {
    connections
        .get_mut(executor_id)
        .unwrap()
        .advertisement
        .make_mut()
        .capabilities
        .sandbox = evidence;
}

use crate::callback_sink::{
    BatchLink, RunnerCallbackContext, RunnerContextEntry, RunnerContextExecutorBinding,
};

pub(crate) fn relay_request(run_id: Option<&str>) -> cairn_common::protocol::CallbackRequest {
    cairn_common::protocol::CallbackRequest {
        cwd: "/tmp/worktree".into(),
        run_id: run_id.map(str::to_string),
        tool: "read".into(),
        payload: serde_json::json!({"paths": ["cairn:~/todos"]}),
        ..Default::default()
    }
}

pub fn insert_bound_relay_context(pool: &crate::runtime::FleetRuntime<impl Sized>) {
    pool.runner_contexts.lock().unwrap().insert(
        "context".into(),
        RunnerContextEntry::new(
            "context",
            "request-1:attempt-1",
            RunnerCallbackContext {
                request: Some(relay_request(Some("run-1"))),
                run_context: None,
                check_status_board: None,
                run_batch_request_id: None,
                live_checkout: false,
                executor_binding: Some(RunnerContextExecutorBinding {
                    executor_id: "executor-1".into(),
                    link: BatchLink::Bound(7),
                    request_id: "request-1".into(),
                    attempt_id: "attempt-1".into(),
                }),
                output: crate::output_guard::RelayedOutput::shared(),
            },
        ),
    );
}

pub fn announced(
    runner_context_id: &str,
    request_id: &str,
    attempt_id: &str,
) -> cairn_common::executor_protocol::RelayIdentity {
    cairn_common::executor_protocol::RelayIdentity::Batch {
        runner_context_id: runner_context_id.into(),
        request_id: request_id.into(),
        attempt_id: attempt_id.into(),
    }
}

pub fn authorize(
    pool: &crate::runtime::FleetRuntime<impl Sized>,
    generation: u64,
) -> Result<(), String> {
    pool.authorize_mcp_relay(
        "executor-1",
        generation,
        "context",
        &mut relay_request(Some("run-1")),
    )
}

pub fn provenance_request() -> CellRequest {
    CellRequest {
        cross_verdict_targets: Vec::new(),
        request_id: "provenance".into(),
        attempt_id: "attempt".into(),
        project_id: "p".into(),
        repository: RepositoryLocator::ColocatedPath {
            project_id: "p".into(),
            repository_id: "p".into(),
            absolute_path: "/repo".into(),
        },
        base_commit: "base".into(),
        command: "cargo test --workspace".into(),
        command_class: cairn_common::executor_protocol::CellCommandClass::CargoTest,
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
        command_resource_identity: Some(CommandResourceIdentity {
            version: cairn_common::executor_protocol::COMMAND_RESOURCE_IDENTITY_VERSION,
            key: "check:rust".into(),
            suite: None,
        }),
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
    }
}

pub fn claim_entry<H>(
    pool: &FleetRuntime<H>,
    key: &RequestIdentity,
    executor_id: &str,
    generation: u64,
    requesting_job_id: Option<&str>,
) -> oneshot::Receiver<CellOutcome> {
    let (entry_id, receiver) = enqueue_entry(pool, key, requesting_job_id);
    claim_queued_entry(pool, &entry_id, executor_id, generation);
    receiver
}

pub fn claim_queued_entry<H>(
    pool: &FleetRuntime<H>,
    entry_id: &str,
    executor_id: &str,
    generation: u64,
) {
    assert!(
        pool.queue.offer(
            entry_id,
            executor_id,
            executor_id,
            generation,
            unix_time_ms()
        ),
        "a freshly queued entry can be offered"
    );
    assert_eq!(
        pool.queue
            .claim(entry_id, executor_id, generation, unix_time_ms()),
        queue::ClaimVerdict::Granted,
        "the machine the entry was offered to can claim it"
    );
}

pub fn enqueue_entry<H>(
    pool: &FleetRuntime<H>,
    key: &RequestIdentity,
    requesting_job_id: Option<&str>,
) -> (String, oneshot::Receiver<CellOutcome>) {
    let mut request = provenance_request();
    request.request_id.clone_from(&key.0);
    request.attempt_id.clone_from(&key.1);
    request.requesting_job_id = requesting_job_id.map(str::to_string);
    enqueue_request(pool, request)
}

pub fn enqueue_request<H>(
    pool: &FleetRuntime<H>,
    mut request: CellRequest,
) -> (String, oneshot::Receiver<CellOutcome>) {
    request.wait_horizon_unix_ms = unix_time_ms() + 60_000;
    pool.queue
        .enqueue(
            queue::NewEntry {
                request,
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: crate::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .expect("a fresh request identity enqueues")
}

pub fn enqueue_owned_entry<H>(pool: &FleetRuntime<H>, key: &RequestIdentity) -> String {
    let mut request = provenance_request();
    request.request_id.clone_from(&key.0);
    request.attempt_id.clone_from(&key.1);
    request.owner = Some(cairn_common::executor_protocol::CellOwnerRef {
        project_id: "p".into(),
        project_key: Some("cairn".into()),
        issue_number: Some(5178),
        job_id: None,
        execution_seq: None,
        node_kind: Some("builder".into()),
    });
    request.waiting_since_unix_ms = 1_000;
    pool.queue
        .enqueue(
            queue::NewEntry {
                request,
                admission_kind: CellAdmissionKind::Command,
                interactive: false,
                execution_residency: None,
                hosted_work: None,
                seat: crate::seat::Seat::Ordinary,
            },
            unix_time_ms(),
        )
        .expect("a fresh request identity enqueues")
        .0
}

pub fn result_identity() -> CheckResultIdentity {
    CheckResultIdentity::new("project", "check", "input")
}

pub fn register_coalesced<H>(
    pool: &FleetRuntime<H>,
    leader: &RequestIdentity,
    subscribers: Vec<(RequestIdentity, oneshot::Sender<CoalescedDelivery<H>>, &str)>,
) -> CoalescingKey {
    let key = CoalescingKey::new(result_identity(), leader.clone());
    let mut registry = pool.in_flight.lock().unwrap();
    let mut waiting = HashMap::new();
    for (identity, waiter, job) in subscribers {
        registry
            .subscriber_keys
            .insert(identity.clone(), key.clone());
        waiting.insert(
            identity,
            CoalescedSubscriber {
                check_seat: None,
                manual_request_id: None,
                waiter,
                priority: CellPriority::ReviewCheck,
                requesting_job_id: Some(job.into()),
                seat: crate::seat::Seat::Ordinary,
            },
        );
    }
    registry.open(key.clone(), PlacementDemand::default(), waiting);
    drop(registry);
    pool.coalesced_leaders
        .lock()
        .unwrap()
        .insert(leader.clone());
    key
}

pub fn completed_for(request: &CellRequest, executor_id: &str, generation: u64) -> CellOutcome {
    CellOutcome::Completed {
        request_id: request.request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        exit_code: Some(0),
        output: format!("ran {}", request.request_id),
        timed_out: false,
        metadata: CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            load_context: None,
            executor_id: executor_id.into(),
            executor_device_id: "device".into(),
            executor_connection_generation: generation,
            cell_id: "cell".into(),
            cell_epoch: 1,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: None,
            peak_rss_bytes: None,
            cgroup_memory_peak_bytes: None,
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: None,
            measurement_quality: None,
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            sandbox: None,
            toolchain_fingerprint: None,
            containment: None,
            stop: None,
            cell_origin: None,
            checkout_commit: None,
            test_phase: None,
            build_job_processes: None,
            checkout_settlement: None,
        },
        mutation_delta: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    }
}

pub fn completion_of(
    item: &crate::RequestIdentity,
) -> cairn_common::executor_protocol::CellCompletion {
    cairn_common::executor_protocol::CellCompletion {
        executor_id: String::new(),
        request_id: item.0.clone(),
        attempt_id: item.1.clone(),
        owner: None,
        command_class: cairn_common::executor_protocol::CellCommandClass::classify("true"),
        command: "true".into(),
        priority: cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
        queued_at_unix_ms: 0,
        started_at_unix_ms: None,
        finished_at_unix_ms: 0,
        duration_ms: 0,
        verdict: cairn_common::executor_protocol::CellCompletionVerdict::Cancelled,
        failure_output_tail: None,
        transcript_event_uri: None,
        resource_reservation: None,
        learned_estimate: None,
        actuals: None,
        cached: false,
        subscriber_count: 1,
        served_at_unix_ms: 0,
        result_evicted: None,
    }
}

#[cfg(test)]
pub(crate) fn batch_envelope(
    edge: cairn_common::executor_protocol::EdgeId,
) -> cairn_common::executor_protocol::WorkloadEnvelope {
    use cairn_common::executor_protocol::{EdgeRequirement, MaximumDisposition, WorkloadEnvelope};
    WorkloadEnvelope {
        process_class: edge.definition().key.process_class,
        edges: vec![EdgeRequirement {
            edge,
            maximum_disposition: MaximumDisposition::Refused,
        }],
    }
}

pub type ColocatedLeaderLink = (
    crate::Fleet,
    u64,
    CoalescingKey,
    RequestIdentity,
    oneshot::Receiver<CellOutcome>,
    Vec<(RequestIdentity, oneshot::Receiver<CoalescedDelivery<()>>)>,
    mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage>,
);

pub fn colocated_link_with_executing_leader(followers: usize) -> ColocatedLeaderLink {
    use cairn_common::executor_protocol::{ExecutingCellRequest, FleetSnapshot};
    let pool = Arc::new(FleetRuntime::<()>::default().open_admission_for_test());
    let (sender, executor) = mpsc::unbounded_channel();
    let generation = pool
        .attach_advertised_executor_observed(
            crate::enrollment::ExecutorHello::colocated(Vec::new()),
            sender,
            true,
            |_| {},
            |_| {},
        )
        .unwrap();
    let leader: RequestIdentity = ("leader-request".into(), "leader-attempt".into());
    let result_identity = CoalescingKey::new(result_identity(), leader.clone());

    let leader_rx = claim_entry(
        &pool,
        &leader,
        COLOCATED_EXECUTOR_ID,
        generation,
        Some("job"),
    );

    let mut subscribers = HashMap::new();
    let mut follower_waiters = Vec::new();
    for index in 0..followers {
        let identity: RequestIdentity = (
            format!("follower-request-{index}"),
            "follower-attempt".into(),
        );
        let (tx, rx) = oneshot::channel();
        subscribers.insert(
            identity.clone(),
            CoalescedSubscriber {
                check_seat: None,
                manual_request_id: None,
                waiter: tx,
                priority: CellPriority::ReviewCheck,
                requesting_job_id: None,
                seat: crate::seat::Seat::Ordinary,
            },
        );
        follower_waiters.push((identity, rx));
    }
    {
        let mut registry = pool.in_flight.lock().unwrap();
        registry.open(
            result_identity.clone(),
            PlacementDemand::default(),
            subscribers,
        );
    }
    pool.coalesced_leaders
        .lock()
        .unwrap()
        .insert(leader.clone());

    assert!(pool.store_executor_snapshot(
        COLOCATED_EXECUTOR_ID,
        generation,
        FleetSnapshot {
            executing_requests: vec![ExecutingCellRequest {
                command_resource_identity: None,
                executor_id: COLOCATED_EXECUTOR_ID.into(),
                cell_id: "cell-1".into(),
                request_id: leader.0.clone(),
                attempt_id: leader.1.clone(),
                owner: None,
                command_class: Default::default(),
                command: "bun run test".into(),
                started_at_unix_ms: unix_time_ms().saturating_sub(600_000),
                process_ids: vec![4242],
                priority: Some(CellPriority::ReviewCheck),
                subscriber_count: followers,
                resource_reservation: Default::default(),
                learned_estimate: None,
                live_usage: None,
                build_jobs: None,
                adopted: None,
                memory_phase: None,
                standalone: false,
            }],
            ..FleetSnapshot::default()
        },
        ExecutorSubstrateReport::default(),
        true,
        || {},
    ));

    (
        pool,
        generation,
        result_identity,
        leader,
        leader_rx,
        follower_waiters,
        executor,
    )
}
