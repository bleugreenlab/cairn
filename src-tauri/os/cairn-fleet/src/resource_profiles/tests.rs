mod command_kills;
mod completion;
mod duration;
mod identity;
mod memory_fit;
mod peak_history;
mod peak_steps;
mod process_demand;
mod reservation;
mod slot_trees;
mod suite_kills;

use super::charge::{charged_measurement, kill_floor, measured_peak_bytes, with_headroom};
use super::duration::{
    decode_window, load_contention_profile, load_duration_profile, record_contention,
    MIN_CONTENTION_SAMPLES,
};
use super::identity::heavy_identity;
use super::observation::record_memory_kill;
use super::process_peak::{
    ClassCompileBuckets, PeakPolicy, PeakReading, PeakSource, PeakStep, PlatformPeak, Supersession,
    PEAK_AGED_AFTER_COMPILES,
};
use super::reservation::{
    fleet_prior, load_profile, profile_rationale, reservation_for_profile, ResourceProfile,
    MIN_CONFIDENT_SAMPLES,
};
use super::testing::update_profile;
use super::*;
use crate::check_declaration::MemoryClass;
use crate::placement_facts::MemoryFit;
use crate::process_evidence::ProcessSample;
use crate::profile_reads::Writing;
use cairn_common::executor_protocol::{
    BuildJobProcesses, CellCommandClass, CellExecutionMeta, CellProvenance, CellSeed,
    CommandResourceIdentity, CommandStop, ContentionEvidence, CrowdedKills, DurationEvidence,
    DurationFallback, ExecutionLoadContext, ExecutionMeasurementQuality, ExecutionWarmth,
    ExecutorCapabilities, MeasurementQuality, MemoryCeiling, MemoryKill, MemoryKillCause,
    MemoryKillEvent, PeakProcess, ProcessDemandBasis, ReservationFallback, ResourceReservation,
    ResourceReservationSource, SlotPrice, TestPhaseEvidence, TestPhaseMeasurement,
    DURATION_PROFILE_STALE_AFTER_MS, DURATION_SAMPLE_WINDOW, MIN_CONFIDENT_DURATION_SAMPLES,
};
use cairn_core_base::storage::LocalDb;
use cairn_db::turso::params;
use std::sync::Arc;

const GIB: u64 = 1 << 30;

fn context(executor_class: &str) -> ProfileContext {
    ProfileContext {
        executor_class: executor_class.into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        toolchain_fingerprint: "rust".into(),
    }
}

fn identity(key: &str) -> CommandResourceIdentity {
    CommandResourceIdentity {
        version: 1,
        key: key.into(),
        suite: Some("rust-tests".into()),
    }
}

fn completed(peak: u64, finished_at_unix_ms: u64) -> CellExecutionMeta {
    CellExecutionMeta {
        stop: None,
        peak_process: Some(PeakProcess {
            bytes: peak,
            name: Some("rustc".into()),
        }),
        ..oom_killed_for_test(GIB, None, 0, finished_at_unix_ms)
    }
}

const DAY_MS: u64 = 86_400_000;

fn from_nothing(peak: u64, at: u64) -> CellExecutionMeta {
    CellExecutionMeta {
        warmth: Some(ExecutionWarmth::Cold),
        build_job_processes: Some(BuildJobProcesses {
            processes: 40,
            largest_bytes: peak,
            typical_bytes: GIB,
        }),
        ..completed(peak, at)
    }
}

fn warm_compile(peak: u64, at: u64) -> CellExecutionMeta {
    CellExecutionMeta {
        warmth: Some(ExecutionWarmth::PreparedWarmSlot),
        ..from_nothing(peak, at)
    }
}

fn warm_no_op(peak: u64, at: u64) -> CellExecutionMeta {
    CellExecutionMeta {
        build_job_processes: Some(BuildJobProcesses {
            processes: BuildJobProcesses::TYPICAL_FROM_PROCESSES - 1,
            largest_bytes: peak,
            typical_bytes: GIB,
        }),
        ..warm_compile(peak, at)
    }
}

fn representative(committed_at_unix_ms: u64) -> CompletedSource {
    CompletedSource {
        representative_class_compile: true,
        ..dated(committed_at_unix_ms)
    }
}

fn dated(committed_at_unix_ms: u64) -> CompletedSource {
    CompletedSource {
        committed_at_unix_ms: Some(committed_at_unix_ms),
        began_on_the_cell: true,
        representative_class_compile: false,
    }
}

async fn learn(
    db: &Arc<LocalDb>,
    machine: &ProfileContext,
    id: &CommandResourceIdentity,
    meta: &CellExecutionMeta,
    source: CompletedSource,
) {
    learn_as(db, machine, id, CellCommandClass::CargoTest, meta, source).await;
}

async fn learn_as(
    db: &Arc<LocalDb>,
    machine: &ProfileContext,
    id: &CommandResourceIdentity,
    class: CellCommandClass,
    meta: &CellExecutionMeta,
    source: CompletedSource,
) {
    let suite = suite_key("cairn", Some(id), class);
    observe_suite(
        db.clone(),
        suite.as_deref(),
        class,
        machine,
        meta,
        CompletionKind::Succeeded,
        MachineAdmission::default(),
        source,
    )
    .await;
    observe_completed(
        db.clone(),
        Some(id),
        class,
        machine,
        meta,
        CompletionKind::Succeeded,
        source,
    )
    .await;
}

async fn judged_on(
    db: &Arc<LocalDb>,
    machine: &ProfileContext,
    id: &CommandResourceIdentity,
) -> u64 {
    let suite = suite_key("cairn", Some(id), CellCommandClass::CargoTest);
    resolve_process_demand(
        db.clone(),
        Some(id),
        suite.as_deref(),
        CellCommandClass::CargoTest,
        None,
        machine,
    )
    .await
    .demand
    .unwrap()
    .peak_bytes
}

fn test_duration_context() -> DurationContext {
    DurationContext {
        class: CellCommandClass::Other,
        warmth: ExecutionWarmth::Cold,
        now_unix_ms: 0,
    }
}

fn capabilities() -> ExecutorCapabilities {
    ExecutorCapabilities {
        cross_linux_targets: Vec::new(),
        os: "linux".into(),
        arch: "x86_64".into(),
        logical_cores: 8,
        concurrency_capacity: None,
        toolchains: vec!["rust".into()],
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
    }
}

const SPECIMEN_BUDGET: u64 = 11_042_782_208;

fn duration_context() -> ProfileContext {
    ProfileContext {
        executor_class: "device:executor".into(),
        os: "linux".into(),
        arch: "x86_64".into(),
        toolchain_fingerprint: "rust".into(),
    }
}

fn duration_identity() -> CommandResourceIdentity {
    CommandResourceIdentity {
        version: 1,
        key: "check:rust".into(),
        suite: None,
    }
}

fn completion(
    warmth: Option<ExecutionWarmth>,
    finished: u64,
    duration_ms: u64,
) -> CellExecutionMeta {
    CellExecutionMeta {
        executor_protocol_version: None,
        commands_exited_at_unix_ms: None,
        warmth,
        load_context: Some(ExecutionLoadContext::default()),
        environment_fingerprint: String::new(),
        executor_id: "executor".into(),
        executor_device_id: "device".into(),
        executor_connection_generation: 1,
        cell_id: "slot".into(),
        cell_epoch: 1,
        started_at_unix_ms: finished.saturating_sub(duration_ms),
        finished_at_unix_ms: finished,
        duration_ms: Some(duration_ms),
        peak_rss_bytes: Some(100),
        cgroup_memory_peak_bytes: None,
        peak_physical_footprint_bytes: None,
        peak_process: None,
        cpu: None,
        allocation: None,
        disk_delta_bytes: Some(20),
        measurement_quality: Some(ExecutionMeasurementQuality {
            duration: MeasurementQuality::Authoritative,
            memory: MeasurementQuality::Sampled,
            disk: MeasurementQuality::Sampled,
            memory_platform: Some("test".into()),
            disk_boundary: "cell".into(),
        }),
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
    }
}
