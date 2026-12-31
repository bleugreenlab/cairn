pub mod alloc;
pub mod load_admission;
pub mod process_tree;
pub mod runtime_metrics;

pub use alloc::{AllocSnapshot, CountingAllocator};

use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::json;

use cairn_procmem::resources::{self, ResourceReading};
use process_tree::ProcessRow;
use runtime_metrics::RuntimeSnapshot;

// WHY: Ten seconds balances slow-moving daemon pressure signals against the cost of spawning `ps`.
const SAMPLE_INTERVAL: Duration = Duration::from_secs(10);

const TOP_PROCESS_LIMIT: usize = 8;

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ProfiledProcess {
    pid: u32,
    parent_pid: u32,
    cpu_percent: f64,
    rss_mb: f64,
    command: String,
}

struct SampleData {
    resources: ResourceReading,
    alloc: AllocSnapshot,
    runtime: RuntimeSnapshot,
    tasks: cairn_common::task::Snapshot,
    ps_rows: Result<Vec<ProcessRow>, String>,
}

#[derive(Debug, Default, Clone, Copy)]
struct DerivedDeltas {
    interval_secs: Option<f64>,
    self_cpu_percent: Option<f64>,
    allocated_since_bytes: Option<u64>,
    worker_busy_ratio: Option<f64>,
}

#[derive(Clone, Copy)]
struct PrevSample {
    at: Instant,
    resources: ResourceReading,
    alloc: AllocSnapshot,
    runtime: RuntimeSnapshot,
}

pub fn spawn_backend_sampler(source_tag: &'static str) {
    cairn_common::task::spawn(async move { run_sampler(source_tag).await });
}

async fn run_sampler(source_tag: &'static str) {
    let handle = tokio::runtime::Handle::current();
    let root_pid = std::process::id();
    let mut interval = tokio::time::interval(SAMPLE_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut prev: Option<PrevSample> = None;

    loop {
        interval.tick().await;

        if !tracing::event_enabled!(target: "profiler", tracing::Level::INFO) {
            prev = None;
            continue;
        }

        let started = Instant::now();
        let resources = resources::read_process_resources();
        let alloc = AllocSnapshot::read();
        let runtime = RuntimeSnapshot::read(&handle.metrics());
        let ps_rows = process_tree::sample_ps_rows();

        let derived = prev
            .as_ref()
            .map(|p| {
                let elapsed = started.saturating_duration_since(p.at);
                let elapsed_nanos = elapsed.as_nanos();
                DerivedDeltas {
                    interval_secs: Some(elapsed.as_secs_f64()),
                    self_cpu_percent: resources.cpu_percent_since(&p.resources, elapsed_nanos),
                    allocated_since_bytes: Some(alloc.allocated_since(&p.alloc)),
                    worker_busy_ratio: runtime.busy_ratio_since(&p.runtime, elapsed_nanos),
                }
            })
            .unwrap_or_default();

        let data = SampleData {
            resources,
            alloc,
            runtime,
            tasks: cairn_common::task::snapshot(&handle, 12),
            ps_rows,
        };
        emit(build_event(
            source_tag,
            root_pid,
            &data,
            &derived,
            started.elapsed(),
        ));

        prev = Some(PrevSample {
            at: started,
            resources,
            alloc,
            runtime,
        });
    }
}

fn build_event(
    source_tag: &str,
    root_pid: u32,
    data: &SampleData,
    derived: &DerivedDeltas,
    work_elapsed: Duration,
) -> serde_json::Value {
    let mut meta = serde_json::Map::new();
    meta.insert("daemon".into(), json!(source_tag));
    meta.insert("rootPid".into(), json!(root_pid));
    if let Some(secs) = derived.interval_secs {
        meta.insert("intervalSec".into(), json!(round_2(secs)));
    }

    if let Some(footprint) = data.resources.phys_footprint_bytes {
        meta.insert("physFootprintMb".into(), json!(bytes_to_mb(footprint)));
    }
    meta.insert("rssMb".into(), json!(bytes_to_mb(data.resources.rss_bytes)));

    meta.insert(
        "cpuTimeSec".into(),
        json!(round_2(data.resources.cpu_time_nanos as f64 / 1e9)),
    );
    if let Some(percent) = derived.self_cpu_percent {
        meta.insert("selfCpuPercent".into(), json!(round_2(percent)));
    }
    if let Some(energy) = data.resources.energy_nanojoules {
        meta.insert(
            "energyMillijoules".into(),
            json!(round_2(energy as f64 / 1e6)),
        );
    }

    meta.insert(
        "allocTotalMb".into(),
        json!(bytes_to_mb(data.alloc.total_allocated_bytes)),
    );
    meta.insert(
        "allocLiveMb".into(),
        json!(bytes_to_mb(data.alloc.live_bytes())),
    );
    meta.insert("allocCount".into(), json!(data.alloc.alloc_count));
    if let Some(since) = derived.allocated_since_bytes {
        meta.insert("allocatedSinceMb".into(), json!(bytes_to_mb(since)));
    }

    meta.insert("tokioWorkers".into(), json!(data.runtime.num_workers));
    meta.insert(
        "tokioAliveTasks".into(),
        json!(data.runtime.num_alive_tasks),
    );
    meta.insert(
        "tokioGlobalQueueDepth".into(),
        json!(data.runtime.global_queue_depth),
    );
    if let Some(ratio) = derived.worker_busy_ratio {
        meta.insert("tokioWorkerBusyRatio".into(), json!(round_2(ratio)));
    }

    meta.insert("tokioCountedTasks".into(), json!(data.tasks.total_live));
    meta.insert("tokioTopSpawnSites".into(), json!(data.tasks.top_sites));
    meta.insert(
        "tokioCountedRemainder".into(),
        json!(data.tasks.remainder_live),
    );
    meta.insert(
        "tokioCountedCoverageDenominator".into(),
        json!(data.tasks.runtime_alive_tasks),
    );

    match &data.ps_rows {
        Ok(rows) => {
            let tree = process_tree::select_process_tree(rows, root_pid);
            let tree_cpu_percent: f64 = tree.iter().map(|row| row.cpu_percent).sum();
            let tree_rss_mb: f64 = tree.iter().map(|row| row.rss_kb as f64 / 1024.0).sum();
            meta.insert("processCount".into(), json!(tree.len()));
            meta.insert("treeCpuPercent".into(), json!(round_2(tree_cpu_percent)));
            meta.insert("treeRssMb".into(), json!(round_2(tree_rss_mb)));

            let mut top = tree;
            top.sort_by(|a, b| {
                b.cpu_percent
                    .partial_cmp(&a.cpu_percent)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            let top_processes: Vec<ProfiledProcess> = top
                .into_iter()
                .take(TOP_PROCESS_LIMIT)
                .map(|row| ProfiledProcess {
                    pid: row.pid,
                    parent_pid: row.ppid,
                    cpu_percent: round_2(row.cpu_percent),
                    rss_mb: round_2(row.rss_kb as f64 / 1024.0),
                    command: process_tree::shorten_command(&row.command),
                })
                .collect();
            meta.insert("topProcesses".into(), json!(top_processes));
        }
        Err(error) => {
            meta.insert("psError".into(), json!(error));
            meta.insert("topProcesses".into(), json!([] as [ProfiledProcess; 0]));
        }
    }

    json!({
        "v": 1,
        "ts": chrono::Utc::now().to_rfc3339(),
        "source": "backend",
        "kind": "backend-pressure",
        "name": "resource-sampler",
        "durationMs": round_2(work_elapsed.as_secs_f64() * 1000.0),
        "status": "ok",
        "meta": meta,
    })
}

fn emit(event: serde_json::Value) {
    tracing::info!(target: "profiler", "{}", event);
}

fn bytes_to_mb(bytes: u64) -> f64 {
    round_2(bytes as f64 / 1_048_576.0)
}

fn round_2(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_with(ps_rows: Result<Vec<ProcessRow>, String>) -> SampleData {
        SampleData {
            resources: ResourceReading {
                phys_footprint_bytes: Some(200 * 1_048_576),
                rss_bytes: 150 * 1_048_576,
                cpu_time_nanos: 5_000_000_000,
                energy_nanojoules: None,
            },
            alloc: AllocSnapshot {
                total_allocated_bytes: 900 * 1_048_576,
                total_deallocated_bytes: 400 * 1_048_576,
                alloc_count: 12_345,
            },
            runtime: RuntimeSnapshot {
                num_workers: 8,
                num_alive_tasks: 42,
                global_queue_depth: 3,
                total_worker_busy_nanos: Some(10_000),
            },
            tasks: cairn_common::task::Snapshot {
                total_live: 30,
                top_sites: vec![cairn_common::task::SiteSnapshot {
                    file: "worker.rs",
                    line: 10,
                    column: 5,
                    live: 25,
                }],
                remainder_live: 5,
                runtime_alive_tasks: 42,
            },
            ps_rows,
        }
    }

    fn row(pid: u32, ppid: u32, cpu: f64, rss_kb: u64, command: &str) -> ProcessRow {
        ProcessRow {
            pid,
            ppid,
            cpu_percent: cpu,
            rss_kb,
            command: command.into(),
        }
    }

    #[test]
    fn build_event_has_stable_envelope_and_meta() {
        let data = sample_with(Ok(vec![
            row(100, 1, 3.0, 50_000, "/usr/bin/cairn-runner"),
            row(200, 100, 9.0, 80_000, "/usr/local/bin/claude"),
        ]));
        let derived = DerivedDeltas {
            interval_secs: Some(10.0),
            self_cpu_percent: Some(12.5),
            allocated_since_bytes: Some(20 * 1_048_576),
            worker_busy_ratio: Some(0.25),
        };
        let event = build_event(
            "cairn-runner",
            100,
            &data,
            &derived,
            Duration::from_millis(4),
        );

        assert_eq!(event["source"], "backend");
        assert_eq!(event["kind"], "backend-pressure");
        let meta = &event["meta"];
        assert_eq!(meta["daemon"], "cairn-runner");
        assert_eq!(meta["rootPid"], 100);
        assert_eq!(meta["physFootprintMb"], 200.0);
        assert_eq!(meta["rssMb"], 150.0);
        assert_eq!(meta["selfCpuPercent"], 12.5);
        assert_eq!(meta["allocLiveMb"], 500.0);
        assert_eq!(meta["tokioAliveTasks"], 42);
        assert_eq!(meta["processCount"], 2);
    }

    #[test]
    fn build_event_reports_ps_error_with_empty_tree() {
        let data = sample_with(Err("failed to run ps: not found".into()));
        let event = build_event(
            "cairn-server",
            1,
            &data,
            &DerivedDeltas::default(),
            Duration::ZERO,
        );
        let meta = &event["meta"];
        assert!(meta.get("processCount").is_none());
        assert!(meta.get("selfCpuPercent").is_none());
    }
}
