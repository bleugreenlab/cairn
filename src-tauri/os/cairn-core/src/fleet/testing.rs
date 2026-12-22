use super::*;
use cairn_common::executor_protocol::{
    CellOccupancy, GitObjectFormat, WarmRepositoryRoots, WarmRootInventory,
};

pub(super) fn runtime_update_hold_fixture(entry: &mut ExecutorConnectionState, enabled: bool) {
    published_drains_fixture(entry, enabled, false);
}

/// What the published projection leaves on a machine: the self-update
/// rollout's runtime record and, optionally, an operator drain beside it.
pub(super) fn published_drains_fixture(
    entry: &mut ExecutorConnectionState,
    update: bool,
    operator: bool,
) {
    use cairn_config::drain::{AdmissionEffect, RuntimeDrainContext, RuntimeDrainKind};
    let fleet = Fleet::default();
    let mut config = FleetConfig::default();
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
    fleet.publish_drain_projection(&config);
    let projection = fleet.drain_projection.lock().unwrap();
    entry.drain_state = projection.view(&entry.identity.executor_id);
    entry.drain_blockers = projection.blockers(&entry.identity.executor_id);
    entry.drained = !entry.drain_blockers.is_empty();
    entry.update_hold = update;
}

pub(super) fn fleet_entry_at(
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
    (
        id.into(),
        ExecutorConnectionState {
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
            advertisement: Arc::new(ExecutorAdvertisement {
                identity,
                capabilities: ExecutorCapabilities {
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
                    fence_unavailable: None,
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
            peer_protocol: cairn_common::executor_protocol::PeerProtocol::accept(211).unwrap(),
            colocated: id == COLOCATED_EXECUTOR_ID,
            preparation_refusals: HashMap::new(),
            link_clock: Arc::default(),
            offer_silence: None,
            offer_answers: 0,
            offer_probe: None,
            link_path: None,
            room: None,
        },
    )
}

pub(super) fn fleet_residency_request(holder: ResidencyHolder) -> ResidencyAcquireRequest {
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

pub(super) fn fleet_residency(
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

pub(super) fn materialization_read_cell(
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
        sticky_until_unix_ms: None,
    }
}

/// The managed-object repository every `fleet_entry` serves, under
/// `repository_id`, holding `commits` as warm roots.
pub(super) fn test_warm_roots(repository_id: &str, commits: &[&str]) -> WarmRepositoryRoots {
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

impl Fleet {
    pub fn set_update_hold_for_test(&self, executor_id: &str, enabled: bool) {
        runtime_update_hold_fixture(
            self.lock_connections()
                .get_mut(executor_id)
                .expect("attached executor"),
            enabled,
        );
        self.connection_ready.notify_waiters();
    }

    /// Record that job `job_id`'s home, holding `repository`, is routed to
    /// `executor_id`, whether or not that machine is attached: what the
    /// runner holds for a home whose machine has since gone away.
    pub fn route_job_home_for_test(
        &self,
        executor_id: &str,
        job_id: &str,
        repository: RepositoryLocator,
    ) {
        let holder = cairn_common::executor_protocol::ResidencyHolder::Job {
            job_id: job_id.into(),
        };
        let route = cairn_fleet::residency_store::ResidencyRoute {
            holder: holder.clone(),
            repository,
            executor_id: executor_id.into(),
            pending: false,
        };
        self.residency_routes
            .lock()
            .unwrap()
            .insert((executor_id.to_string(), holder.storage_key()), route);
    }

    /// A job's home as a machine reports it once acquired, under
    /// `incarnation_id`, for tests that script a machine's residency answers.
    pub fn job_home_cell_for_test(
        executor_id: &str,
        job_id: &str,
        incarnation_id: &str,
    ) -> cairn_common::executor_protocol::PersistentCellState {
        let mut cell = materialization_read_cell("job-home", job_id);
        cell.executor_id = executor_id.into();
        cell.residency.as_mut().unwrap().incarnation_id = incarnation_id.into();
        cell
    }

    /// Begin this runner's orderly stop while run batch `request_id` is
    /// granted as `attempt_id` to the attached machine `executor_id`, as the
    /// batch's dispatch guard meets it, and answer whether the stop left the
    /// batch running for the next runner.
    pub fn stop_with_run_batch_granted_for_test(
        &self,
        request_id: &str,
        attempt_id: &str,
        executor_id: &str,
    ) -> bool {
        self.runner_stop.begin(unix_time_ms());
        let generation = self.link_generation(executor_id).unwrap_or(1);
        self.run_batch_shutdown(
            &(request_id.to_owned(), attempt_id.to_owned()),
            executor_id,
            generation,
        )
    }

    pub fn attach_reported_machine_for_test(
        &self,
        id: &str,
        granted: &[(&str, &str)],
    ) -> mpsc::UnboundedReceiver<ExecutorMessage> {
        self.attach_reported_project_machine_for_test(id, "p", granted)
    }

    /// [`Self::attach_reported_machine_for_test`] for a machine joining while
    /// work waits: the dispatcher hears of the link as a real attach tells
    /// it, so waiting entries are worked out again for the new machine.
    pub fn attach_joining_machine_for_test(
        &self,
        id: &str,
    ) -> mpsc::UnboundedReceiver<ExecutorMessage> {
        let receiver = self.attach_reported_project_machine_for_test(id, "p", &[]);
        let generation = self.link_generation(id).expect("just attached");
        self.dispatcher_attached(id, generation);
        self.announce_room_for_test(id, generation);
        receiver
    }

    pub(crate) fn attach_reported_project_machine_for_test(
        &self,
        id: &str,
        project: &str,
        granted: &[(&str, &str)],
    ) -> mpsc::UnboundedReceiver<ExecutorMessage> {
        let (id, mut connection) = fleet_entry_at(id, "linux", 0, &[], unix_time_ms());
        Arc::make_mut(&mut connection.advertisement)
            .capabilities
            .projects_served = vec![project.into()];
        let (sender, receiver) = mpsc::unbounded_channel();
        connection.sender = sender;
        connection.snapshots_received = 1;
        Arc::make_mut(&mut connection.snapshot).granted_attempts = granted
            .iter()
            .map(
                |(request_id, attempt_id)| cairn_common::executor_protocol::GrantedAttempt {
                    request_id: (*request_id).into(),
                    attempt_id: (*attempt_id).into(),
                },
            )
            .collect();
        let generation = connection.generation;
        self.lock_connections().insert(id.clone(), connection);
        // A real executor announces its room as it attaches (cairn/7303).
        self.announce_room_for_test(&id, generation);
        receiver
    }
}

impl Fleet {
    #[cfg(test)]
    pub(crate) fn set_test_filing_floor(
        &self,
        id: &str,
        peer: cairn_common::executor_protocol::PeerProtocol,
    ) {
        use cairn_common::executor_protocol::*;
        let mut links = self.lock_connections();
        let link = links.get_mut(id).unwrap();
        link.peer_protocol = peer;
        let caps = &mut Arc::make_mut(&mut link.advertisement).capabilities;
        let edge = EdgeId::OperatorCredentialRead;
        let definition = edge.definition();
        let fingerprint = Fingerprint {
            algorithm: FingerprintAlgorithm::Sha256,
            digest: "f".repeat(64),
            inputs: definition.invalidation_inputs.to_vec(),
        };
        caps.os = "macos".into();
        caps.containment = Some(ContainmentObservations {
            signed_in_accounts: vec![],
            executor_build_id: "test".into(),
            boot_generation: "test".into(),
            platform: Some(RemotePlatform::DarwinArm64),
            current_fingerprints: vec![EdgeFingerprint {
                edge,
                fingerprint: Some(fingerprint.clone()),
            }],
            observations: vec![EdgeObservation {
                edge,
                disposition: EdgeDisposition::Refused {
                    scope: PositiveScope {
                        executor_build_id: "test".into(),
                        boot_generation: "test".into(),
                        platform: RemotePlatform::DarwinArm64,
                        process_class: definition.key.process_class,
                        carrier: definition.key.carrier,
                        policy_mode: definition.key.policy_mode,
                        probe_version: ProbeVersion::V1,
                        claim_revision: definition.claim_revision,
                        invalidation_fingerprint: fingerprint,
                    },
                    observed: ObservedEffect {
                        effect: EffectClass::Read,
                        positive_control_passed: true,
                        detail: "refused".into(),
                    },
                },
                observed_at_unix_ms: unix_time_ms(),
            }],
        });
    }
}
