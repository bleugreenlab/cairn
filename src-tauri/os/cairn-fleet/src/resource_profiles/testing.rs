use super::observation::{update_profile_with, PEAK_DECAY_DIVISOR};
use super::process_peak::PeakSource;
use super::reservation::MIN_CONFIDENT_SAMPLES;
use super::ProfileContext;
use cairn_common::executor_protocol::{
    CellExecutionMeta, CommandResourceIdentity, CommandStop, ExecutionLoadContext, ExecutionWarmth,
    MeasurementQuality,
};
use cairn_core_base::storage::LocalDb;
use std::sync::Arc;

pub async fn seed_memory_profile_for_test(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    peak_rss_bytes: u64,
) {
    for finished in 1..=MIN_CONFIDENT_SAMPLES {
        update_profile(
            db.clone(),
            identity,
            context,
            finished,
            Some(peak_rss_bytes),
            Some(1024 * 1024),
            Some(1_000),
        )
        .await
        .unwrap();
    }
}

pub async fn record_completion_for_test(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    peak_rss_bytes: u64,
) {
    update_profile(
        db,
        identity,
        context,
        1,
        Some(peak_rss_bytes),
        Some(1024 * 1024),
        Some(1_000),
    )
    .await
    .unwrap();
}

pub fn oom_killed_for_test(
    victim_resident_bytes: u64,
    machine_total_bytes: Option<u64>,
    co_resident_compile_jobs: u32,
    finished_at_unix_ms: u64,
) -> CellExecutionMeta {
    CellExecutionMeta {
        executor_protocol_version: None,
        commands_exited_at_unix_ms: None,
        warmth: Some(ExecutionWarmth::PreparedWarmSlot),
        load_context: Some(ExecutionLoadContext {
            co_resident_compile_jobs,
            ..ExecutionLoadContext::default()
        }),
        environment_fingerprint: String::new(),
        executor_id: "executor".into(),
        executor_device_id: "device".into(),
        executor_connection_generation: 1,
        cell_id: "slot".into(),
        cell_epoch: 1,
        started_at_unix_ms: finished_at_unix_ms.saturating_sub(1_263_640),
        finished_at_unix_ms,
        duration_ms: Some(1_263_640),
        peak_rss_bytes: Some(victim_resident_bytes),
        cgroup_memory_peak_bytes: None,
        peak_physical_footprint_bytes: None,
        peak_process: None,
        cpu: None,
        allocation: None,
        disk_delta_bytes: None,
        measurement_quality: Some(
            cairn_common::executor_protocol::ExecutionMeasurementQuality {
                duration: MeasurementQuality::Authoritative,
                memory: MeasurementQuality::Sampled,
                disk: MeasurementQuality::Unavailable,
                memory_platform: Some("linux".into()),
                disk_boundary: "cell".into(),
            },
        ),
        verdict_platform: None,
        verdict_arch: None,
        verdict_environment_hash: None,
        sandbox: None,
        toolchain_fingerprint: None,
        containment: None,
        stop: Some(CommandStop::OomKilled {
            pid: 1_940_747,
            rss_bytes: Some(victim_resident_bytes),
            machine_total_bytes,
            process_name: None,
            bound_bytes: None,
            victim_unidentified: false,
        }),
        cell_origin: None,
        checkout_commit: None,
        test_phase: None,
        build_job_processes: None,
        checkout_settlement: None,
    }
}

pub(super) async fn update_profile(
    db: Arc<LocalDb>,
    identity: &CommandResourceIdentity,
    context: &ProfileContext,
    finished: u64,
    memory: Option<u64>,
    disk: Option<u64>,
    duration: Option<u64>,
) -> Result<(), String> {
    update_profile_with(
        db,
        identity,
        context,
        finished,
        memory,
        disk,
        duration,
        false,
        PEAK_DECAY_DIVISOR,
        None,
        PeakSource::default(),
    )
    .await
}
