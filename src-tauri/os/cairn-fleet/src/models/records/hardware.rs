use cairn_common::executor_protocol::{
    model_gpus, ExecutorHealthSnapshot, GpuDevice, GpuMemory, GpuVendor, MachineMemory,
};
use cairn_common::wire_vocabulary::MeasurementReading;
use cairn_inference::fit::{Arch, HwMemory, MachineHw};
use cairn_inference::{AcceleratorFamily, MachineName};
use serde::{Deserialize, Serialize};

#[doc(hidden)]
pub const GIB: u64 = 1 << 30;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StatedHardware {
    pub family: AcceleratorFamily,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gpu: Option<String>,
    pub memory_gib: f64,
    pub unified: bool,
    pub arch: String,
}

impl StatedHardware {
    #[doc(hidden)]
    pub fn machine(&self, name: &MachineName) -> Result<MachineHw, String> {
        Ok(MachineHw {
            name: name.clone(),
            family: self.family,
            gpu: self.gpu.clone().unwrap_or_default(),
            memory: {
                let bytes = (self.memory_gib * GIB as f64) as u64;
                if self.unified {
                    HwMemory::Unified { total: bytes }
                } else {
                    HwMemory::Discrete { vram: bytes }
                }
            },
            arch: Arch::parse(&self.arch)
                .ok_or_else(|| format!("architecture {} is not aarch64 or x86_64", self.arch))?,
            wired_limit: None,
        })
    }
}

pub fn reported_hardware(
    name: &MachineName,
    snapshot: &ExecutorHealthSnapshot,
) -> Result<MachineHw, String> {
    hardware_from(
        name,
        &snapshot.advertisement.capabilities.arch,
        &snapshot.host.gpus.reading,
        &snapshot.machine.memory.reading,
    )
}

#[doc(hidden)]
pub fn hardware_from(
    name: &MachineName,
    arch: &str,
    gpus: &MeasurementReading<Vec<GpuDevice>>,
    memory: &MeasurementReading<MachineMemory>,
) -> Result<MachineHw, String> {
    let arch = Arch::parse(arch).ok_or_else(|| {
        format!("{name} reports architecture {arch}, which is not aarch64 or x86_64")
    })?;
    let state = |why: String| {
        format!(
            "{name}'s accelerator is unknown: {why}; attach {name}'s executor where it can read its GPU (NVML for NVIDIA, amdgpu for AMD) so it reports one, then try again"
        )
    };
    let devices = match gpus {
        MeasurementReading::Measured { value } => value,
        MeasurementReading::Unavailable { detail, .. } => {
            return Err(state(match detail {
                Some(detail) => format!("it has not reported its GPUs ({detail})"),
                None => "it has not reported its GPUs".into(),
            }))
        }
    };
    let gpus = model_gpus(devices);
    let Some(device) = gpus.first() else {
        return Err(state("it reports no GPU it can read".into()));
    };
    let family = match device.vendor {
        GpuVendor::Nvidia => AcceleratorFamily::Nvidia,
        GpuVendor::Apple => AcceleratorFamily::Apple,
        GpuVendor::Amd => AcceleratorFamily::Amd,
    };
    let memory = match &device.memory {
        MeasurementReading::Measured {
            value: GpuMemory::Discrete { .. },
        } => HwMemory::Discrete {
            vram: gpus
                .iter()
                .filter_map(|gpu| match &gpu.memory {
                    MeasurementReading::Measured {
                        value: GpuMemory::Discrete { total_bytes, .. },
                    } => Some(*total_bytes),
                    _ => None,
                })
                .sum(),
        },
        MeasurementReading::Measured {
            value: GpuMemory::Unified { .. },
        } => match memory {
            MeasurementReading::Measured { value } => HwMemory::Unified {
                total: value.total_bytes,
            },
            MeasurementReading::Unavailable { .. } => {
                return Err(format!("{name} has not reported its memory"))
            }
        },
        MeasurementReading::Unavailable { .. } => {
            return Err(format!("{name} has not reported its GPU's memory"))
        }
    };
    let wired_limit = match &device.memory {
        MeasurementReading::Measured {
            value:
                GpuMemory::Unified {
                    wired_limit_bytes: Some(MeasurementReading::Measured { value }),
                    ..
                },
        } => Some(*value),
        _ => None,
    };
    Ok(MachineHw {
        name: name.clone(),
        family,
        gpu: device.model.clone(),
        memory,
        arch,
        wired_limit,
    })
}
