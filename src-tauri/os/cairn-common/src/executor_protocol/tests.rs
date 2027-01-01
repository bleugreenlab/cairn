use super::*;
use crate::wire_vocabulary::{
    describe_executor_bound, EXECUTOR_AUTH_TOKEN_ENV, EXECUTOR_CAIRN_HOME_ENV,
    EXECUTOR_DEVICE_ID_ENV, EXECUTOR_DISPLAY_NAME_ENV, EXECUTOR_ENROLLMENT_TOKEN_ENV,
    EXECUTOR_ID_ENV, EXECUTOR_PROJECTS_ENV, EXECUTOR_RUNNER_DEVICE_ID_ENV, EXECUTOR_RUNNER_URL_ENV,
    EXECUTOR_SUPERVISION_NONCE_ENV, MAX_RESIDENT_RUNTIME_ASSETS, MAX_RESIDENT_RUNTIME_ASSETS_BYTES,
    MAX_RESIDENT_RUNTIME_ASSET_BYTES,
};

mod containment;
mod hardware_and_processes;
mod health_snapshot;
mod message_catalogue;
mod placement;
mod residency;
mod retained_state;
mod telemetry;
mod wire_compat;

fn sample_update_report() -> UpdateReport {
    UpdateReport {
        state: UpdateState::Succeeded,
        from_build: "old-build".into(),
        to_distribution_id: "release-v92".into(),
        to_build: "new-build".into(),
        cause: None,
        at_unix_ms: 42,
    }
}

fn sample_request() -> CellRequest {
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
        base_commit: "b".into(),
        command: "true".into(),
        command_class: CellCommandClass::Other,
        placement_work_class: PlacementWorkClass::ReviewChecks,
        owner: None,
        cwd: String::new(),
        env: Vec::new(),
        priority: CellPriority::ReviewCheck,
        wait_horizon_unix_ms: 1,
        waiting_since_unix_ms: 7,
        timeout_ms: 2,
        mutation_policy: MutationPolicy::AllowDelta,
        requesting_job_id: Some("j".into()),
        affinity_key: Some("affinity".into()),
        executor: Some(ExecutorSelector {
            os: Some("linux".into()),
            required_toolchains: vec!["rust".into()],
            ..ExecutorSelector::default()
        }),
        placement_mobility: PlacementMobility::SpillEligible,
        verdict_platforms: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        sealed_workspace_check: None,
        pinned_executor_id: None,
        command_resource_identity: Some(CommandResourceIdentity {
            version: COMMAND_RESOURCE_IDENTITY_VERSION,
            key: "check-result-key".into(),
            suite: None,
        }),
        resource_reservation: ResourceReservation {
            stated: None,
            memory_bytes: 10,
            disk_growth_bytes: 20,
            concurrency_units: 1,
            source: ResourceReservationSource::Unmeasured,
            measured_peak_bytes: None,
            cargo_worker_demand_bytes: None,
            test_phase: None,
            admission: Default::default(),
        },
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

fn sample_holder() -> ResidencyHolder {
    ResidencyHolder::DevInstance {
        instance_id: "launcher".into(),
    }
}

fn sample_acquire_request() -> ResidencyAcquireRequest {
    ResidencyAcquireRequest {
        dev_setup_memory_bytes: 0,
        dev_home_actor: None,
        explicit_executor_name: None,
        holder: sample_holder(),
        repository: sample_request().repository,
        executor: Some(ExecutorSelector {
            name: Some("executor-a".into()),
            ..ExecutorSelector::default()
        }),
        owner_ref: Some(CellOwnerRef {
            project_id: "project".into(),
            project_key: Some("CAIRN".into()),
            issue_number: Some(2873),
            job_id: Some("job".into()),
            execution_seq: Some(1),
            node_kind: Some("builder".into()),
        }),
        selector: Some("feature/branch".into()),
        initial_base_commit: "b".into(),
        footprint: ResidencyFootprint {
            memory_bytes: 10,
            disk_growth_bytes: 20,
        },
        death_policy: OwnerDeathPolicy {
            heartbeat_timeout_ms: 30_000,
            reclaim_grace_ms: 10_000,
        },
        priority: CellPriority::AgentInteractive,
        wait_horizon_unix_ms: 10,
        waiting_since_unix_ms: 4,
    }
}

fn sample_advertisement() -> ExecutorAdvertisement {
    ExecutorAdvertisement {
        identity: ExecutorIdentity {
            device_id: "d".into(),
            executor_id: "e".into(),
            display_name: "Executor".into(),
        },
        capabilities: ExecutorCapabilities {
            cross_linux_targets: Vec::new(),
            os: "linux".into(),
            arch: "x86_64".into(),
            logical_cores: 8,
            concurrency_capacity: None,
            toolchains: vec!["rust".into()],
            projects_served: vec!["p".into()],
            disk_budget_bytes: Some(10),
            memory_budget_bytes: None,
            sandbox: None,
            containment: None,
            toolchain_detection: None,
            build_prerequisites: None,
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
        current_load: 1,
        observed_at_unix_ms: 4,
        liveness_observed_at_unix_ms: None,
        facts_stale_refresh_blocked: None,
        last_refresh: None,
        node_scratches: Vec::new(),
    }
}

fn sample_warm_roots(commits: &[&str]) -> WarmRepositoryRoots {
    WarmRepositoryRoots {
        repository: RepositoryIdentity {
            project_id: "p".into(),
            repository_id: "repo".into(),
            object_format: GitObjectFormat::Sha1,
        },
        commits: commits.iter().map(|commit| commit.to_string()).collect(),
    }
}

fn sample_resident_process(kind: ResidentProcessKind) -> ResidentProcess {
    ResidentProcess {
        recorded_descendants: Vec::new(),
        generation: 4,
        kind,
        spec: Some(ResidentProcessSpec {
            secret_env: Default::default(),
            preview: None,
            stdout_framing: ResidentStreamFraming::Bytes,
            runtime_packages: Vec::new(),
            program: "bun".into(),
            args: vec!["run".into(), "dev".into()],
            launch_command: None,
            cwd: "/cell".into(),
            cwd_root: ResidentProcessCwdRoot::ResidencyScratch,
            env: vec![("CAIRN_HOME".into(), "/home".into())],
            sandbox_mode: ProcessSandboxMode::ReadOnlyCheckout,
            sandbox_policy: Some(ResidentSandboxPolicy {
                relay_only: false,
                grant_widening: None,
                worktree: "/cell".into(),
                writable_extra: vec!["/tmp".into()],
                deny_read: vec!["/secrets".into()],
                writable_regex: vec!["^/cell/target".into()],
                worktree_writable: true,
            }),
            runtime_assets: vec![ResidentRuntimeAsset {
                path: "asset".into(),
                data: vec![1],
            }],
            io: ResidentProcessIoMode::Pty {
                size: ResidentPtySize {
                    rows: 40,
                    cols: 120,
                    pixel_width: 0,
                    pixel_height: 0,
                },
            },
            node_scratch: None,
            relay: None,
        }),
        status: ResidentProcessStatus::Running {
            started_at_unix_ms: 1_785_185_750_222,
            process_group_id: Some(62_961),
            ownership: None,
        },
        reservation: Some(ResourceReservation {
            stated: None,
            memory_bytes: 1024,
            disk_growth_bytes: 2048,
            concurrency_units: 0,
            source: ResourceReservationSource::Declared,
            measured_peak_bytes: None,
            cargo_worker_demand_bytes: None,
            test_phase: None,
            admission: Default::default(),
        }),
        live_usage: None,
        charge: None,
    }
}

fn sample_outcome() -> CellOutcome {
    CellOutcome::Completed {
        request_id: "r".into(),
        attempt_id: "a".into(),
        exit_code: Some(1),
        output: "failed".into(),
        timed_out: false,
        metadata: CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            load_context: None,
            executor_id: "e".into(),
            executor_device_id: "d".into(),
            executor_connection_generation: 1,
            cell_id: "s".into(),
            cell_epoch: 2,
            started_at_unix_ms: 3,
            finished_at_unix_ms: 4,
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
        },
        mutation_delta: Some(Box::new(MutationDelta {
            base_commit: "b".into(),
            delta_commit: "d".into(),
            upload_receipt: None,
        })),
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    }
}
