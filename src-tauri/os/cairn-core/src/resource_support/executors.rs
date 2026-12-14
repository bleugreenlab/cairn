//! Executor drain-hold wording.

/// How much longer a draining machine's update waits on one piece of work.
///
/// Work past its bound that its own stall stop still sees progressing has no
/// remaining wait to name: it holds the turn for as long as it keeps moving.
pub fn hold_remaining(
    hold: &cairn_common::executor_protocol::DrainHold,
    captured_at_unix_ms: u64,
) -> String {
    let progressing = hold.progressing == Some(true);
    if progressing && captured_at_unix_ms >= hold.deadline_unix_ms {
        return match hold.expected_done_unix_ms {
            Some(done) => format!(
                "{} past its learned duration and still progressing",
                duration_ms(captured_at_unix_ms.saturating_sub(done))
            ),
            None => "past its fixed hold and still progressing".to_string(),
        };
    }
    let bound = duration_ms(hold.deadline_unix_ms.saturating_sub(captured_at_unix_ms));
    let longer = if progressing {
        ", or for as long as it keeps progressing"
    } else {
        ""
    };
    match hold.expected_done_unix_ms {
        Some(done) if done > captured_at_unix_ms => {
            format!("~{} left", duration_ms(done - captured_at_unix_ms))
        }
        Some(_) => format!("past its expected finish, waited on up to {bound} more{longer}"),
        None => format!("no expected finish, waited on up to {bound} more{longer}"),
    }
}

/// Milliseconds an operator can read at a glance, without losing the unit.
pub fn duration_ms(value: u64) -> String {
    if value < 1_000 {
        return format!("{value}ms");
    }
    let seconds = value as f64 / 1_000.0;
    if seconds < 90.0 {
        return format!("{seconds:.1}s");
    }
    format!("{:.1}m", seconds / 60.0)
}

/// An executor as an inspection reports it, for the executor tests in core and
/// in cairn-resources' renderer.
#[cfg(any(test, feature = "test-utils"))]
#[cfg_attr(not(test), allow(dead_code))]
pub mod testing {
    use cairn_common::executor_protocol::*;

    /// When the fixture's inspection was captured, in Unix milliseconds.
    pub const CAPTURED_AT: u64 = 1_000_000;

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
                        machine_services: Vec::new(),
                        credential_floor_service_residents: false,
                        resident_output_end: false,
                        terminal_command_hold: false,
                        service_bounds: None,
                        fence_unavailable: None,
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
