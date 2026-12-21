use super::types::ItemOutcome;
use cairn_common::executor_protocol::{ExecutionLoadContext, ProcessBatchItemOutcome};
use cairn_fleet::compact_duration;
use cairn_fleet::execution_lifetime::BatchPace;

const SLOW_FACTOR: u64 = 4;
const SLOW_MIN_EXCESS_MS: u64 = 60_000;
const SATURATED_CPU_MILLIS: u32 = 900;
const STALLING_FULL_MILLIS: u32 = 100;

pub(crate) fn time_batch(
    items: Vec<ProcessBatchItemOutcome>,
    pace: Option<&BatchPace>,
    batch_duration_ms: Option<u64>,
    load: Option<&ExecutionLoadContext>,
) -> (Vec<ItemOutcome>, String) {
    let lowered = pace.is_some_and(|pace| pace.lowered);
    let labels: Vec<String> = items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let expected_ms = pace.and_then(|pace| pace.expected_ms.get(index).copied().flatten());
            item_label(
                item.duration_ms,
                item.cpu.map(|cpu| cpu.cpu_ms()),
                expected_ms,
                load,
                lowered,
            )
        })
        .collect();
    let took = match labels.as_slice() {
        [only] => only.clone(),
        _ => elapsed(batch_duration_ms.unwrap_or_else(|| span_ms(&items))),
    };
    let labelled = items.len() > 1;
    let outcomes = items
        .into_iter()
        .zip(labels)
        .map(|(item, label)| {
            let mut outcome = ItemOutcome::from(item);
            // WHY: parsers split results on whole `=== … ===` lines, so the
            // label rides inside the header as a read's `[lines …]` does.
            if labelled {
                outcome.header = format!("{} [{label}]", outcome.header);
            }
            outcome
        })
        .collect();
    (outcomes, format!("Took {took}."))
}

fn span_ms(items: &[ProcessBatchItemOutcome]) -> u64 {
    let started = items.iter().map(|item| item.started_at_unix_ms).min();
    let finished = items.iter().map(|item| item.finished_at_unix_ms).max();
    match (started, finished) {
        (Some(started), Some(finished)) => finished.saturating_sub(started),
        _ => 0,
    }
}

fn item_label(
    duration_ms: u64,
    cpu_ms: Option<u64>,
    expected_ms: Option<u64>,
    load: Option<&ExecutionLoadContext>,
    lowered: bool,
) -> String {
    let took = elapsed(duration_ms);
    match expected_ms.filter(|&expected| ran_far_past(duration_ms, expected)) {
        Some(expected) => format!(
            "{took}, {}x the {} this machine had learned to expect: {}",
            duration_ms / expected,
            elapsed(expected),
            why_slow(duration_ms, cpu_ms, load, lowered)
        ),
        None => took,
    }
}

fn ran_far_past(duration_ms: u64, expected_ms: u64) -> bool {
    expected_ms > 0
        && duration_ms >= expected_ms.saturating_mul(SLOW_FACTOR)
        && duration_ms - expected_ms >= SLOW_MIN_EXCESS_MS
}

fn why_slow(
    duration_ms: u64,
    cpu_ms: Option<u64>,
    load: Option<&ExecutionLoadContext>,
    lowered: bool,
) -> String {
    let stalling = |share: Option<u32>| share.filter(|&share| share >= STALLING_FULL_MILLIS);
    if let Some(share) = load.and_then(|load| stalling(load.memory_pressure_full_millis)) {
        return format!(
            "memory was stalling the host ({}% of the time fully stalled as it began)",
            percent(share)
        );
    }
    if let Some(share) = load.and_then(|load| stalling(load.io_pressure_full_millis)) {
        return format!(
            "storage I/O was stalling the host ({}% of the time fully stalled as it began)",
            percent(share)
        );
    }
    let utilization = load.and_then(|load| load.cpu_utilization_millis);
    let beside = load.map_or(0, |load| {
        load.co_resident_compile_jobs
            .saturating_add(load.co_resident_light_jobs)
    });
    let host = [
        utilization.map(|share| format!("{}% busy as it began", percent(share))),
        (beside > 0).then(|| match beside {
            1 => "1 other command beside it".to_string(),
            count => format!("{count} other commands beside it"),
        }),
    ]
    .into_iter()
    .flatten()
    .collect::<Vec<_>>()
    .join(", ");
    let seen = cpu_ms.map(|cpu| {
        format!(
            "its processes were seen using {} of CPU in {}",
            elapsed(cpu),
            elapsed(duration_ms)
        )
    });
    let saturated = utilization.is_some_and(|share| share >= SATURATED_CPU_MILLIS);
    let mut causes = Vec::new();
    if saturated {
        causes.push(format!("the host's CPU was saturated ({host})"));
    }
    if lowered {
        causes
            .push("it ran at lowered priority behind the host's default-priority work".to_string());
    }
    if causes.is_empty() {
        let shown: Vec<String> = [
            (!host.is_empty()).then(|| format!("the host was {host}")),
            seen,
        ]
        .into_iter()
        .flatten()
        .collect();
        return match shown.is_empty() {
            true => "no host reading from its start explains it".to_string(),
            false => format!(
                "no host reading from its start explains it ({})",
                shown.join("; ")
            ),
        };
    }
    causes.extend(seen);
    and_list(causes)
}

fn and_list(mut parts: Vec<String>) -> String {
    match parts.len() {
        0 => String::new(),
        1 => parts.remove(0),
        2 => format!("{} and {}", parts[0], parts[1]),
        _ => {
            let last = parts.pop().unwrap_or_default();
            format!("{}, and {last}", parts.join(", "))
        }
    }
}

fn percent(millis: u32) -> u32 {
    millis / 10
}

fn elapsed(ms: u64) -> String {
    match ms {
        0..=999 => format!("{ms}ms"),
        _ => compact_duration(ms),
    }
}

#[cfg(test)]
mod tests {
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
}
