use cairn_common::executor_protocol::{
    ExecutorInspection, GpuDevice, GpuMemory, HostHealth, Interconnect, MachineMemory,
    UnifiedAllocationSource, UnifiedPool, MACHINE_READING_STALE_AFTER_MS,
};
use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};
use cairn_fleet::pools::{derive_pools, FAST_LINK_FLOOR_GBPS};

use super::text::{age, bytes};

pub(super) fn render_gpus(
    gpus: &Measurement<Vec<GpuDevice>>,
    memory: &Measurement<MachineMemory>,
    captured_at_unix_ms: u64,
) -> String {
    let mut out = String::from("## GPU\n");
    let devices = match &gpus.reading {
        MeasurementReading::Unavailable { reason, detail } => {
            out.push_str(&format!("- UNMEASURED: {}", reason.describe()));
            if let Some(detail) = detail {
                out.push_str(&format!(" ({detail})"));
            }
            out.push_str("\n\n");
            return out;
        }
        MeasurementReading::Measured { value } => value,
    };
    let reading_age_ms = gpus.age_ms(captured_at_unix_ms);
    let duration = |ms: u64| age(ms).trim_end_matches(" ago").to_string();
    if reading_age_ms > MACHINE_READING_STALE_AFTER_MS {
        out.push_str(&format!(
            "- STALE: last reading {} ago, past the {} sampler bound; these are history, and \
             anything that acts on GPU headroom must treat them as unmeasured\n",
            duration(reading_age_ms),
            duration(MACHINE_READING_STALE_AFTER_MS),
        ));
    }
    let measured = format!("(measured {})", age(reading_age_ms));
    if devices.is_empty() {
        out.push_str(&format!(
            "- No GPU devices: the reader works and found none {measured}\n\n"
        ));
        return out;
    }
    for device in devices {
        let identity = match (&device.uuid, device.cores) {
            (Some(uuid), Some(cores)) => format!(" ({uuid}, {cores} cores)"),
            (Some(uuid), None) => format!(" ({uuid})"),
            (None, Some(cores)) => format!(" ({cores} cores)"),
            (None, None) => String::new(),
        };
        out.push_str(&format!(
            "- GPU {} {}{identity}: {}; {} {measured}\n",
            device.index,
            device.model,
            render_gpu_memory(&device.memory, memory),
            gpu_field("utilisation", &device.utilization_millis, |millis| {
                format!("utilisation {:.0}%", f64::from(*millis) / 10.0)
            }),
        ));
    }
    out.push('\n');
    out
}

pub(super) fn render_interconnects(
    ports: &Measurement<Vec<Interconnect>>,
    captured_at_unix_ms: u64,
) -> String {
    let mut out = String::from("## Interconnects\n");
    let listed = match &ports.reading {
        MeasurementReading::Unavailable { reason, detail } => {
            out.push_str(&format!("- UNMEASURED: {}", reason.describe()));
            if let Some(detail) = detail {
                out.push_str(&format!(" ({detail})"));
            }
            out.push_str("\n\n");
            return out;
        }
        MeasurementReading::Measured { value } => value,
    };
    let measured = format!("(measured {})", age(ports.age_ms(captured_at_unix_ms)));
    if listed.is_empty() {
        out.push_str(&format!(
            "- No InfiniBand or RoCE ports: the reader works and found none {measured}\n\n"
        ));
        return out;
    }
    for port in listed {
        let carries = match (&port.netdev, port.addresses.as_slice()) {
            (None, _) => "no network interface".to_string(),
            (Some(netdev), []) => format!("{netdev}, no IPv4 address"),
            (Some(netdev), addresses) => format!("{netdev} {}", addresses.join(", ")),
        };
        out.push_str(&format!(
            "- {} port {} ({}): {}, {} Gb/s, {carries} {measured}\n",
            port.device,
            port.port,
            port.kind.label(),
            if port.active { "active" } else { "down" },
            port.rate_gbps,
        ));
    }
    out.push('\n');
    out
}

pub(super) fn render_model_pools(executors: &[&ExecutorInspection]) -> String {
    let pools = derive_pools(
        executors
            .iter()
            .map(|executor| (executor.name.as_str(), &executor.health.host)),
    );
    if pools.is_empty() {
        return String::new();
    }
    let mut out = format!(
        "## Model pools\n\nThe machines one model can be split across. Every machine reporting a GPU is in exactly one; two are joined when both report an active RDMA port of at least {FAST_LINK_FLOOR_GBPS} Gb/s on an IPv4 subnet they share. Derived from the machines' own reports, never configured.\n\n"
    );
    for pool in &pools {
        match pool.rate_gbps {
            Some(rate) => {
                let members: Vec<String> = pool
                    .members
                    .iter()
                    .map(|member| match member.link_address {
                        Some(address) => format!("{} at {address}", member.machine),
                        None => member.machine.clone(),
                    })
                    .collect();
                out.push_str(&format!(
                    "- {}: linked at {rate} Gb/s; {}\n",
                    pool.key,
                    members.join(", ")
                ));
            }
            None => {
                let why = executors
                    .iter()
                    .find(|executor| pool.members.iter().any(|m| m.machine == executor.name))
                    .map(|executor| standing_alone_because(&executor.health.host))
                    .unwrap_or_default();
                out.push_str(&format!("- {}: one machine; {why}\n", pool.key));
            }
        }
    }
    out.push('\n');
    out
}

fn standing_alone_because(host: &HostHealth) -> String {
    match &host.interconnects.reading {
        MeasurementReading::Unavailable { reason, .. } => {
            format!("its RDMA ports are unmeasured: {}", reason.describe())
        }
        MeasurementReading::Measured { value }
            if !value
                .iter()
                .any(|port| port.active && port.rate_gbps >= FAST_LINK_FLOOR_GBPS) =>
        {
            format!("it reports no active RDMA port of {FAST_LINK_FLOOR_GBPS} Gb/s or more")
        }
        MeasurementReading::Measured { .. } => {
            "no other GPU machine reports a fast port on a subnet it shares".to_string()
        }
    }
}

fn render_gpu_memory(
    reading: &MeasurementReading<GpuMemory>,
    system_memory: &Measurement<MachineMemory>,
) -> String {
    gpu_field("memory", reading, |memory| match memory {
        GpuMemory::Discrete {
            used_bytes,
            total_bytes,
        } => format!(
            "discrete memory {} used of {}, not part of system memory",
            bytes(*used_bytes),
            bytes(*total_bytes)
        ),
        GpuMemory::Unified {
            gpu_allocated_bytes,
            source,
            pool,
            apertures,
            wired_limit_bytes,
        } => {
            // WHY: The Memory reading is quoted as the pool only where the executor says it
            // measures the host. Under a cgroup limit it is the limit, which bounds the executor's
            // processes but not the GPU's allocations.
            let pool = match pool {
                MeasurementReading::Measured {
                    value: UnifiedPool::HostMemory,
                } => match system_memory.value() {
                    Some(pool) => format!(
                        "{} available of {}, the Memory reading above, not a second number",
                        bytes(pool.available_bytes),
                        bytes(pool.total_bytes)
                    ),
                    None => "the Memory reading above is unavailable, so the pool's size is too"
                        .to_string(),
                },
                MeasurementReading::Measured {
                    value: UnifiedPool::CgroupLimited { limit_bytes },
                } => format!(
                    "pool UNMEASURED: the Memory reading above is this executor's cgroup limit of {}, which bounds its own processes but not the GPU's allocations",
                    bytes(*limit_bytes)
                ),
                MeasurementReading::Unavailable { reason, detail } => match detail {
                    Some(detail) => format!("pool unavailable: {} ({detail})", reason.describe()),
                    None => format!("pool unavailable: {}", reason.describe()),
                },
            };
            let allocated = match source {
                UnifiedAllocationSource::NvmlComputeProcesses => {
                    gpu_field("GPU-allocated", gpu_allocated_bytes, |allocated| {
                        format!("GPU-allocated {} by compute processes", bytes(*allocated))
                    })
                }
                UnifiedAllocationSource::AppleDriverInUse => {
                    gpu_field("GPU driver in use", gpu_allocated_bytes, |allocated| {
                        format!("GPU driver in use {}", bytes(*allocated))
                    })
                }
                UnifiedAllocationSource::AmdgpuGtt => gpu_field(
                    "GPU-mapped system memory",
                    gpu_allocated_bytes,
                    |allocated| format!("GPU-mapped system memory (GTT) {}", bytes(*allocated)),
                ),
            };
            // WHY: `rocm-smi` and the firmware print both of these as the GPU's memory, so each is named
            // for what it is: neither is room a model can be fitted into.
            let apertures = apertures.as_ref().map_or(String::new(), |apertures| {
                format!(
                    "; {}; {}",
                    gpu_field("carve-out", &apertures.carve_out, |carve_out| format!(
                        "dedicated carve-out {} used of {}, reserved from RAM outside the pool and not a model budget",
                        bytes(carve_out.used_bytes),
                        bytes(carve_out.total_bytes)
                    )),
                    gpu_field("GTT limit", &apertures.mappable_limit_bytes, |limit| format!(
                        "GTT limit {}, the most system memory the driver lets the GPU map, not memory it has",
                        bytes(*limit)
                    )),
                )
            });
            let wired_limit = wired_limit_bytes.as_ref().map_or(String::new(), |reading| {
                format!(
                    "; {}",
                    gpu_field("Metal wired limit", reading, |limit| format!(
                        "Metal wired limit {} (recommendedMaxWorkingSetSize), the most of the pool the GPU may hold",
                        bytes(*limit)
                    ))
                )
            });
            format!(
                "unified memory, one pool with system memory: {pool}; {allocated}{apertures}{wired_limit}"
            )
        }
    })
}

fn gpu_field<T>(
    label: &str,
    reading: &MeasurementReading<T>,
    render: impl Fn(&T) -> String,
) -> String {
    match reading {
        MeasurementReading::Measured { value } => render(value),
        MeasurementReading::Unavailable { reason, detail } => match detail {
            Some(detail) => format!("{label} unavailable: {} ({detail})", reason.describe()),
            None => format!("{label} unavailable: {}", reason.describe()),
        },
    }
}
