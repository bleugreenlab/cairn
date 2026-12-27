use super::*;
use cairn_common::executor_protocol::CpuTime;

fn item(
    header: &str,
    started: u64,
    duration_ms: u64,
    cpu_ms: Option<u64>,
) -> ProcessBatchItemOutcome {
    ProcessBatchItemOutcome {
        teardown: None,
        header: header.into(),
        body: "out".into(),
        succeeded: true,
        suspended: false,
        images: Vec::new(),
        exit_code: Some(0),
        timed_out: false,
        started_at_unix_ms: started,
        finished_at_unix_ms: started + duration_ms,
        duration_ms,
        peak_rss_bytes: None,
        cgroup_memory_peak_bytes: None,
        peak_process: None,
        cpu: cpu_ms.map(CpuTime::sampled),
        granted_units: None,
        build_jobs: None,
        disk_delta_bytes: None,
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        environment_fingerprint: String::new(),
        verdict_platform: None,
        verdict_arch: None,
        toolchain_fingerprint: None,
        verdict_environment_hash: None,
        stop: None,
        unrecorded_cache_checkpoint: None,
        profile_refusal: None,
        withheld_login_provider: None,
        build_job_processes: None,
        operator_environment: None,
    }
}

fn saturated_host() -> ExecutionLoadContext {
    ExecutionLoadContext {
        co_resident_compile_jobs: 3,
        co_resident_light_jobs: 14,
        cpu_utilization_millis: Some(1_000),
        ..ExecutionLoadContext::default()
    }
}

fn pace(lowered: bool, expected_ms: Vec<Option<u64>>) -> BatchPace {
    BatchPace {
        lowered,
        expected_ms,
    }
}

#[test]
fn a_batch_at_normal_speed_shows_durations_and_no_clause() {
    let (outcomes, took) = time_batch(
        vec![
            item("cargo check", 0, 95_000, Some(180_000)),
            item("bun run typecheck", 0, 33_000, Some(21_000)),
        ],
        Some(&pace(true, vec![Some(90_000), Some(31_000)])),
        Some(95_400),
        Some(&saturated_host()),
    );
    assert_eq!(outcomes[0].header, "cargo check [1m35s]");
    assert_eq!(took, "Took 1m35s.");
}
