//! Measured CPU headroom for integrity sweeps and preview seed refreshes.
//! The standalone census evaluates the same cases in `load_admission_cases.json`.

use std::{fmt, future::Future, pin::Pin, time::Duration};

use cairn_common::executor_protocol::{
    CpuClusters, ExecutorSubstrateReport, StallGauge, StallInstrumentHealth, StallInstrumentPolicy,
    MACHINE_READING_STALE_AFTER_MS,
};
use tokio::time::Instant;

use crate::fleet::{unix_time_ms, Fleet};

const SATURATION: f64 = StallInstrumentPolicy::CPU_DEFAULT.entry;
const PROBE_BOUND: Duration = Duration::from_secs(2);

pub(crate) type AdmissionFuture = Pin<Box<dyn Future<Output = LoadAdmission> + Send>>;

#[derive(Clone, Copy, Debug)]
struct CpuReading {
    utilization: f64,
    clusters: Option<CpuClusters>,
}

impl CpuReading {
    fn new(utilization: f64, clusters: Option<CpuClusters>) -> Option<Self> {
        fraction(utilization).then(|| Self {
            utilization,
            clusters: clusters.filter(|clusters| {
                [clusters.efficiency, clusters.performance]
                    .into_iter()
                    .all(|cluster| cluster.logical_cpus > 0 && fraction(cluster.utilization))
            }),
        })
    }
}

fn fraction(value: f64) -> bool {
    (0.0..=1.0).contains(&value)
}

#[derive(Clone, Copy, Debug)]
struct Brake {
    gauge: StallGauge,
    value: Option<f64>,
    entry: f64,
    clear: f64,
}

impl Brake {
    fn new(
        gauge: StallGauge,
        health: &StallInstrumentHealth,
        policy: StallInstrumentPolicy,
    ) -> Self {
        Self {
            gauge,
            value: health.reading.filter(|value| fraction(*value)),
            entry: policy.entry,
            clear: policy.clear,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Reason {
    Admit,
    Unsupported,
    Unavailable,
    Aggregate,
    Performance,
    CpuHold,
    MemoryHold,
}

#[derive(Debug)]
pub(crate) struct LoadAdmission {
    reading: Option<CpuReading>,
    brake: Option<Brake>,
    reason: Reason,
}

impl LoadAdmission {
    fn evaluate(
        reading: Option<CpuReading>,
        unsupported: bool,
        cpu_hold: Option<Brake>,
        memory_hold: Option<Brake>,
    ) -> Self {
        let reason = if cpu_hold.is_some() {
            Reason::CpuHold
        } else if memory_hold.is_some() {
            Reason::MemoryHold
        } else if unsupported {
            Reason::Unsupported
        } else {
            match reading {
                None => Reason::Unavailable,
                Some(cpu) if cpu.utilization >= SATURATION => Reason::Aggregate,
                Some(cpu)
                    if cpu
                        .clusters
                        .is_some_and(|c| c.performance.utilization >= SATURATION) =>
                {
                    Reason::Performance
                }
                Some(_) => Reason::Admit,
            }
        };
        Self {
            reading,
            brake: cpu_hold.or(memory_hold),
            reason,
        }
    }

    pub(crate) fn postponement(&self) -> Option<String> {
        (!matches!(self.reason, Reason::Admit | Reason::Unsupported)).then(|| self.to_string())
    }

    #[cfg(test)]
    pub(crate) fn measured_for_test(utilization: f64) -> Self {
        Self::evaluate(CpuReading::new(utilization, None), false, None, None)
    }
}

impl fmt::Display for LoadAdmission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(cpu) = self.reading {
            write!(f, "CPU aggregate {:.1}%", cpu.utilization * 100.0)?;
            if let Some(c) = cpu.clusters {
                write!(
                    f,
                    ", E {:.1}% ({} logical CPUs), P {:.1}% ({} logical CPUs)",
                    c.efficiency.utilization * 100.0,
                    c.efficiency.logical_cpus,
                    c.performance.utilization * 100.0,
                    c.performance.logical_cpus,
                )?;
            }
        } else {
            write!(f, "CPU utilization unavailable")?;
        }
        write!(
            f,
            " (maintenance bars: aggregate and P when measured {:.0}%)",
            SATURATION * 100.0
        )?;
        match self.reason {
            Reason::Unsupported => write!(f, "; native CPU sampling unsupported"),
            Reason::Aggregate => write!(f, "; aggregate saturated"),
            Reason::Performance => write!(f, "; performance cluster saturated"),
            Reason::CpuHold | Reason::MemoryHold => {
                if let Some(brake) = self.brake {
                    write!(f, "; executor {} brake holding", brake.gauge.label())?;
                    if let Some(value) = brake.value {
                        write!(f, " at {:.1}%", value * 100.0)?;
                    }
                    write!(
                        f,
                        " (entry {:.1}%, clear {:.1}%)",
                        brake.entry * 100.0,
                        brake.clear * 100.0
                    )?;
                }
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

fn telemetry_reading(health: &ExecutorSubstrateReport, now: u64) -> Option<CpuReading> {
    let cpu = &health.machine.cpu;
    let age = now.checked_sub(cpu.measured_at_unix_ms)?;
    let measured = cpu
        .value()
        .filter(|_| age <= MACHINE_READING_STALE_AFTER_MS)?;
    let clusters = measured.clusters.filter(|c| {
        c.efficiency
            .logical_cpus
            .checked_add(c.performance.logical_cpus)
            == Some(measured.logical_cores)
    });
    let reading = CpuReading::new(measured.utilization, clusters)?;
    // An executor may publish an aggregate when its cluster map is unavailable.
    // On Apple Silicon, ask the direct probe rather than assuming P headroom.
    if cfg!(all(target_os = "macos", target_arch = "aarch64")) && reading.clusters.is_none() {
        return None;
    }
    Some(reading)
}

fn brake_evidence(health: &ExecutorSubstrateReport, now: u64) -> (Option<Brake>, Option<Brake>) {
    let arms = health.host.cpu_arms();
    let policy = &health.applied_policy;
    let cpu = arms.holding_arm(now).map(|arm| {
        let gauge = StallGauge::Cpu(arm);
        Brake::new(gauge, arms.arm(arm), policy.stall_policy(gauge))
    });
    let memory = health.host.memory_admission.holds(now).then(|| {
        let gauge = StallGauge::Memory;
        Brake::new(
            gauge,
            &health.host.memory_admission,
            policy.stall_policy(gauge),
        )
    });
    (cpu, memory)
}

pub(crate) async fn host_cpu_admission(fleet: &Fleet) -> LoadAdmission {
    sample_admission(fleet, cairn_platform::cpu::probe_cpu_pressure()).await
}

async fn sample_admission(
    fleet: &Fleet,
    probe: impl Future<Output = Result<Option<(f64, Option<CpuClusters>)>, String>>,
) -> LoadAdmission {
    let health = fleet.colocated_maintenance_health();
    let now = unix_time_ms();
    if let Some(reading) = health
        .as_deref()
        .and_then(|health| telemetry_reading(health, now))
    {
        let (cpu, memory) = health
            .as_deref()
            .map_or((None, None), |health| brake_evidence(health, now));
        return LoadAdmission::evaluate(Some(reading), false, cpu, memory);
    }

    let (reading, unsupported) = match tokio::time::timeout(PROBE_BOUND, probe).await {
        Ok(Ok(Some((utilization, clusters)))) => (CpuReading::new(utilization, clusters), false),
        Ok(Ok(None)) => (None, true),
        Ok(Err(_)) | Err(_) => (None, false),
    };
    // Reading freshness and holding freshness are independent. Re-read the
    // current connection so a hold that arrived during the probe also counts.
    let (cpu, memory) = fleet
        .colocated_maintenance_health()
        .as_deref()
        .map_or((None, None), |health| {
            brake_evidence(health, unix_time_ms())
        });
    LoadAdmission::evaluate(reading, unsupported, cpu, memory)
}

/// How often a postponement that persists says so again.
const POSTPONED_LINE_EVERY: Duration = Duration::from_secs(60 * 60);

/// When a postponement is worth a log line: the first, then once an hour.
#[derive(Debug, Default)]
pub(crate) struct PostponedLine {
    last: Option<Instant>,
}

impl PostponedLine {
    pub(crate) fn due(&mut self, now: Instant) -> bool {
        if self
            .last
            .is_some_and(|at| now.saturating_duration_since(at) < POSTPONED_LINE_EVERY)
        {
            return false;
        }
        self.last = Some(now);
        true
    }

    /// Forget the last line, so the next postponement is reported at once.
    pub(crate) fn reset(&mut self) {
        self.last = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::executor_protocol::{CpuCluster, CpuPressure, StallInstrumentState};
    use cairn_common::wire_vocabulary::Measurement;
    use serde_json::Value;

    #[test]
    fn the_shared_case_table_holds() {
        let cases: Vec<Value> =
            serde_json::from_str(include_str!("load_admission_cases.json")).unwrap();
        for case in cases {
            let utilization = case["utilization"]
                .as_f64()
                .or_else(|| case["utilization"].as_str()?.parse().ok());
            let clusters = &case["clusters"];
            let cluster = |kind: &str| -> Option<CpuCluster> {
                Some(CpuCluster {
                    utilization: clusters[format!("{kind}Utilization")].as_f64()?,
                    logical_cpus: clusters[format!("{kind}LogicalCpus")].as_u64()? as usize,
                })
            };
            let clusters = cluster("efficiency").zip(cluster("performance")).map(
                |(efficiency, performance)| CpuClusters {
                    efficiency,
                    performance,
                },
            );
            let brake = |key: &str, gauge| -> Option<Brake> {
                Some(Brake {
                    gauge,
                    value: case[key]["value"].as_f64(),
                    entry: case[key]["bar"].as_f64()?,
                    clear: 0.0,
                })
            };
            let admission = LoadAdmission::evaluate(
                utilization.and_then(|u| CpuReading::new(u, clusters)),
                case["unsupported"].as_bool().unwrap_or(false),
                brake(
                    "cpuHold",
                    StallGauge::Cpu(cairn_common::executor_protocol::CpuArm::Utilization),
                ),
                brake("memoryHold", StallGauge::Memory),
            );
            let reason = match admission.reason {
                Reason::Admit => "admit",
                Reason::Unsupported => "cpu_unsupported",
                Reason::Unavailable => "cpu_unavailable",
                Reason::Aggregate => "cpu_aggregate",
                Reason::Performance => "cpu_performance",
                Reason::CpuHold => "cpu_hold",
                Reason::MemoryHold => "memory_hold",
            };
            assert_eq!(reason, case["reason"].as_str().unwrap(), "{}", case["why"]);
        }
    }

    #[tokio::test]
    async fn stale_or_missing_local_cpu_probes_but_fresh_holds_survive_fallback() {
        let fleet = Fleet::default();
        let now = unix_time_ms();
        let stale = now - MACHINE_READING_STALE_AFTER_MS - 1;
        let mut health = ExecutorSubstrateReport::default();
        let clusters = CpuClusters {
            efficiency: CpuCluster {
                logical_cpus: 4,
                utilization: 1.0,
            },
            performance: CpuCluster {
                logical_cpus: 12,
                utilization: 0.3,
            },
        };
        let reading = CpuPressure {
            utilization: 0.475,
            user: 0.475,
            system: 0.0,
            logical_cores: 16,
            clusters: Some(clusters),
        };
        health.machine.cpu = Measurement::measured(now, reading);
        assert_eq!(telemetry_reading(&health, now).unwrap().utilization, 0.475);
        health.machine.cpu = Measurement::measured(stale, reading);
        assert!(telemetry_reading(&health, now).is_none());

        let holding = |at, value| StallInstrumentHealth {
            state: StallInstrumentState::Pressured,
            reading: Some(value),
            measured_at_unix_ms: Some(at),
            ..Default::default()
        };
        health.host.cpu_admission = holding(stale, 0.99);
        health.host.cpu_lowered_wait = holding(now, 0.23);
        health.host.memory_admission = holding(now, 0.07);
        health.applied_policy.cpu_lowered_wait.entry = 0.3;
        let (cpu, memory) = brake_evidence(&health, now);
        let refused = LoadAdmission::evaluate(None, false, cpu, memory);
        let reason = refused.postponement().unwrap();
        assert!(reason.contains("CPU utilization unavailable"), "{reason}");
        assert!(
            reason.contains("CPU lowered-work wait brake holding at 23.0% (entry 30.0%"),
            "{reason}"
        );
        assert!(matches!(
            brake_evidence(&health, now + MACHINE_READING_STALE_AFTER_MS + 1),
            (None, None)
        ));

        let measured = sample_admission(&fleet, async { Ok(Some((0.3, None))) }).await;
        assert_eq!(measured.reason, Reason::Admit);
        let failure = sample_admission(&fleet, async { Err("no ticks".into()) }).await;
        assert_eq!(failure.reason, Reason::Unavailable);
        let unsupported = sample_admission(&fleet, async { Ok(None) }).await;
        assert_eq!(unsupported.reason, Reason::Unsupported);
    }
}
