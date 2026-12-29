#[cfg(any(test, feature = "test-utils"))]
#[cfg_attr(not(test), allow(dead_code))]
pub mod testing {
    use cairn_common::executor_protocol::*;

    pub const CAPTURED_AT: u64 = 1_000_000;

    #[doc(hidden)]
    pub fn attached_machine(
        name: &str,
        colocated: bool,
    ) -> cairn_fleet::connection::AttachedMachine {
        let inspection = inspection(name, colocated);
        cairn_fleet::connection::AttachedMachine {
            name: inspection.name,
            identity: inspection.health.identity,
            colocated: inspection.colocated,
            generation: inspection.health.connection_generation,
            executor_build_id: inspection.executor_build_id,
            status: inspection.health.status,
            advertisement: std::sync::Arc::new(inspection.health.advertisement),
        }
    }

    pub fn inspection(name: &str, colocated: bool) -> ExecutorInspection {
        let identity = ExecutorIdentity {
            device_id: "device-9f3c1a".into(),
            executor_id: "executor-7b21ce".into(),
            display_name: name.into(),
        };
        ExecutorInspection {
            shared_host_memory: None,
            drain_state: Default::default(),
            name: name.into(),
            link_path: None,
            reach_history: None,
            recent_placements: Vec::new(),
            colocated,
            health: ExecutorHealthSnapshot {
                drain_state: Default::default(),
                build_volume: None,
                model_residents: Vec::new(),
                publish_kinds: Vec::new(),
                effective_publish_isolation: None,
                identity: identity.clone(),
                public_name: name.into(),
                colocated,
                status: ExecutorHealthStatus::Online,
                heartbeat_age_ms: 4_000,
                liveness_age_ms: Some(5_000),
                telemetry_stale: false,
                advertisement: ExecutorAdvertisement {
                    identity,
                    capabilities: ExecutorCapabilities {
                        cross_linux_targets: Vec::new(),
                        os: "linux".into(),
                        arch: "x86_64".into(),
                        logical_cores: 16,
                        concurrency_capacity: None,
                        toolchains: vec!["rust".into(), "bun".into()],
                        projects_served: Vec::new(),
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
                    current_load: 0,
                    observed_at_unix_ms: CAPTURED_AT - 4_000,
                    liveness_observed_at_unix_ms: Some(CAPTURED_AT - 5_000),
                    facts_stale_refresh_blocked: None,
                    last_refresh: None,
                    node_scratches: Vec::new(),
                },
                admission: ExecutorSubstrateReport::default().admission,
                queues: Vec::new(),
                host: ExecutorSubstrateReport::default().host,
                disk: ExecutorSubstrateReport::default().disk,
                machine: ExecutorSubstrateReport::default().machine,
                inventory: ExecutorSubstrateReport::default().inventory,
                connection_generation: 3,
                applied_policy: ExecutorSubstrateReport::default().applied_policy,
                drain_mode: false,
                role: Default::default(),
                resident_processes: Default::default(),
                command_processes: Default::default(),
                evicted_cells: Vec::new(),
                unadopted_cells: Vec::new(),
                busy_declined_cells: Vec::new(),
                repository_faults: Vec::new(),
                removed_cairn_refs: Vec::new(),
                quarantines: None,
                build_skew: None,
                stopped_commands: Vec::new(),
                memory_record: Default::default(),
            },
            executor_build_id: Some("build-abc".into()),
            protocol_version: None,
            last_update: None,
            self_update: None,
            occupancy: FleetSnapshot::default(),
            live_usage_gap: None,
            slots: Vec::new(),
            captured_at_unix_ms: CAPTURED_AT,
            connection_timeline: Vec::new(),
            project_eligibility: Vec::new(),
            room: None,
            object_mirror: None,
            offer_cooldown: None,
        }
    }
}
