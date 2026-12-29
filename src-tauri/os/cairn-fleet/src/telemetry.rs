use std::sync::Mutex;

use cairn_common::executor_protocol::{ExecutorHealthStatus, ExecutorInspection, MachineTelemetry};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ExecutorTelemetryRow {
    pub name: String,
    pub platform: String,
    pub online: bool,
    pub running: usize,
    pub queued: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_percent: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_percent: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct FleetTelemetryFrame {
    pub ts: u64,
    pub executors: Vec<ExecutorTelemetryRow>,
}

fn percent(share: f64) -> f64 {
    (share.clamp(0.0, 1.0) * 1_000.0).round() / 10.0
}

impl ExecutorTelemetryRow {
    pub fn new(
        name: String,
        platform: &str,
        status: &ExecutorHealthStatus,
        running: usize,
        queued: usize,
        machine: &MachineTelemetry,
    ) -> Self {
        Self {
            name,
            platform: platform.to_string(),
            online: matches!(status, ExecutorHealthStatus::Online),
            running,
            queued,
            cpu_percent: machine.cpu.value().map(|cpu| percent(cpu.utilization)),
            mem_percent: machine.memory.value().and_then(|memory| {
                (memory.total_bytes > 0)
                    .then(|| percent(memory.used_bytes() as f64 / memory.total_bytes as f64))
            }),
        }
    }
}

impl FleetTelemetryFrame {
    pub fn from_inspections(inspections: &[ExecutorInspection], ts: u64) -> Self {
        Self {
            ts,
            executors: inspections
                .iter()
                .map(|executor| {
                    ExecutorTelemetryRow::new(
                        executor.name.clone(),
                        &executor.health.advertisement.capabilities.os,
                        &executor.health.status,
                        executor.occupancy.executing_requests.len(),
                        executor.occupancy.queued_requests.len(),
                        &executor.health.machine,
                    )
                })
                .collect(),
        }
    }
}

pub const TELEMETRY_INTERVAL_MS: u64 = 5_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TelemetryEmit {
    Now,
    After { delay_ms: u64 },
    Skip,
}

pub struct TelemetryCadence {
    interval_ms: u64,
    state: Mutex<CadenceState>,
}

#[derive(Default)]
struct CadenceState {
    last_sent_unix_ms: Option<u64>,
    trailing_scheduled: bool,
}

impl Default for TelemetryCadence {
    fn default() -> Self {
        Self::new(TELEMETRY_INTERVAL_MS)
    }
}

impl TelemetryCadence {
    pub fn new(interval_ms: u64) -> Self {
        Self {
            interval_ms,
            state: Mutex::new(CadenceState::default()),
        }
    }

    pub fn admit(&self, now_unix_ms: u64) -> TelemetryEmit {
        let mut state = self.state.lock().unwrap();
        if state.trailing_scheduled {
            return TelemetryEmit::Skip;
        }
        let elapsed = state
            .last_sent_unix_ms
            .map(|last| now_unix_ms.saturating_sub(last));
        match elapsed {
            Some(elapsed) if elapsed < self.interval_ms => {
                state.trailing_scheduled = true;
                TelemetryEmit::After {
                    delay_ms: self.interval_ms - elapsed,
                }
            }
            _ => {
                state.last_sent_unix_ms = Some(now_unix_ms);
                TelemetryEmit::Now
            }
        }
    }

    // WHY: the cadence reopens before capture, so a change landing mid-capture
    // schedules its own frame instead of being skipped into a stale one.
    pub fn capture_trailing<T>(&self, now_unix_ms: u64, capture: impl FnOnce() -> T) -> T {
        {
            let mut state = self.state.lock().unwrap();
            state.last_sent_unix_ms = Some(now_unix_ms);
            state.trailing_scheduled = false;
        }
        capture()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::{
        CpuPressure, ExecutorAdvertisement, ExecutorCapabilities, ExecutorHealthSnapshot,
        ExecutorIdentity, ExecutorSubstrateReport, FleetSnapshot, MachineMemory, MachineTelemetry,
    };
    use cairn_common::wire_vocabulary::{Measurement, MeasurementGap};

    fn inspection(name: &str, machine: MachineTelemetry) -> ExecutorInspection {
        let identity = ExecutorIdentity {
            executor_id: name.to_string(),
            device_id: format!("{name}-device"),
            display_name: name.to_string(),
        };
        let report = ExecutorSubstrateReport::default();
        ExecutorInspection {
            shared_host_memory: None,
            reach_history: None,
            drain_state: Default::default(),
            name: name.to_string(),
            link_path: None,
            recent_placements: Vec::new(),
            colocated: false,
            health: ExecutorHealthSnapshot {
                drain_state: Default::default(),
                build_volume: None,
                model_residents: Vec::new(),
                publish_kinds: Vec::new(),
                effective_publish_isolation: None,
                identity: identity.clone(),
                public_name: name.to_string(),
                colocated: false,
                status: ExecutorHealthStatus::Online,
                heartbeat_age_ms: 0,
                liveness_age_ms: None,
                telemetry_stale: false,
                advertisement: ExecutorAdvertisement {
                    identity,
                    capabilities: ExecutorCapabilities {
                        cross_linux_targets: Vec::new(),
                        os: "macos".into(),
                        arch: "aarch64".into(),
                        logical_cores: 8,
                        concurrency_capacity: None,
                        toolchains: Vec::new(),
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
                    observed_at_unix_ms: 0,
                    liveness_observed_at_unix_ms: None,
                    facts_stale_refresh_blocked: None,
                    last_refresh: None,
                    node_scratches: Vec::new(),
                },
                admission: report.admission,
                queues: Vec::new(),
                host: report.host,
                disk: report.disk,
                machine,
                inventory: report.inventory,
                connection_generation: 1,
                applied_policy: report.applied_policy,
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
            executor_build_id: None,
            protocol_version: None,
            last_update: None,
            self_update: None,
            occupancy: FleetSnapshot::default(),
            live_usage_gap: None,
            slots: Vec::new(),
            captured_at_unix_ms: 0,
            connection_timeline: Vec::new(),
            project_eligibility: Vec::new(),
            room: None,
            object_mirror: None,
            offer_cooldown: None,
        }
    }

    #[test]
    fn unmeasured_readings_are_absent_rather_than_zero() {
        let machine = MachineTelemetry {
            host_temp: None,
            cpu: Measurement::unavailable(0, MeasurementGap::UnsupportedPlatform),
            memory: Measurement::unavailable(0, MeasurementGap::NotSampled),
            ..Default::default()
        };
        let frame = FleetTelemetryFrame::from_inspections(&[inspection("quiet", machine)], 42);
        let row = &frame.executors[0];
        assert_eq!(row.cpu_percent, None);
        assert_eq!(row.mem_percent, None);

        let wire = serde_json::to_value(&frame).unwrap();
        let executor = &wire["executors"][0];
        assert!(executor.get("cpuPercent").is_none());
        assert!(executor.get("memPercent").is_none());
        assert_eq!(executor["name"], "quiet");
        assert_eq!(executor["platform"], "macos");
        assert_eq!(executor["online"], true);
        assert_eq!(wire["ts"], 42);
    }

    #[test]
    fn measured_readings_become_whole_tenth_percentages() {
        let machine = MachineTelemetry {
            host_temp: None,
            cpu: Measurement::measured(
                10,
                CpuPressure {
                    utilization: 0.4567,
                    user: 0.3,
                    system: 0.1567,
                    logical_cores: 8,
                    clusters: None,
                },
            ),
            memory: Measurement::measured(
                10,
                MachineMemory {
                    total_bytes: 1_000,
                    available_bytes: 250,
                },
            ),
            ..Default::default()
        };
        let frame = FleetTelemetryFrame::from_inspections(&[inspection("busy", machine)], 1);
        let row = &frame.executors[0];
        assert_eq!(row.cpu_percent, Some(45.7));
        assert_eq!(row.mem_percent, Some(75.0));
    }

    #[test]
    fn zero_total_memory_is_a_gap_rather_than_a_ratio() {
        let machine = MachineTelemetry {
            host_temp: None,
            memory: Measurement::measured(
                10,
                MachineMemory {
                    total_bytes: 0,
                    available_bytes: 0,
                },
            ),
            ..Default::default()
        };
        let frame = FleetTelemetryFrame::from_inspections(&[inspection("odd", machine)], 1);
        assert_eq!(frame.executors[0].mem_percent, None);
    }

    #[test]
    fn a_change_inside_the_window_is_deferred_not_dropped() {
        let cadence = TelemetryCadence::new(5_000);
        assert_eq!(cadence.admit(1_000), TelemetryEmit::Now);
        assert_eq!(
            cadence.admit(2_000),
            TelemetryEmit::After { delay_ms: 4_000 }
        );
        assert_eq!(cadence.admit(2_100), TelemetryEmit::Skip);
        assert_eq!(cadence.admit(3_000), TelemetryEmit::Skip);

        cadence.capture_trailing(6_000, || ());
        assert_eq!(
            cadence.admit(6_100),
            TelemetryEmit::After { delay_ms: 4_900 }
        );
    }

    #[test]
    fn a_change_arriving_while_the_trailing_frame_is_captured_schedules_another() {
        let cadence = TelemetryCadence::new(5_000);
        assert_eq!(cadence.admit(1_000), TelemetryEmit::Now);
        assert_eq!(
            cadence.admit(2_000),
            TelemetryEmit::After { delay_ms: 4_000 }
        );

        let admitted_during_capture = cadence.capture_trailing(6_000, || cadence.admit(6_000));

        assert_eq!(
            admitted_during_capture,
            TelemetryEmit::After { delay_ms: 5_000 },
            "a change concurrent with the capture must schedule its own frame, \
             not be deferred to the frame already being taken without it"
        );
    }

    #[test]
    fn a_change_after_the_window_emits_immediately() {
        let cadence = TelemetryCadence::new(5_000);
        assert_eq!(cadence.admit(1_000), TelemetryEmit::Now);
        assert_eq!(cadence.admit(6_000), TelemetryEmit::Now);
    }
}
