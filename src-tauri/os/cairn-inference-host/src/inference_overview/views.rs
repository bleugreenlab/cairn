use cairn_common::executor_protocol::{
    model_gpus, EngineMemoryReading, ExecutorHealthSnapshot, GpuMemory, GpuVendor, StartProgress,
    StartStep,
};
use cairn_common::wire_vocabulary::{Measurement, MeasurementReading};
use cairn_inference::metrics::EngineSummary;
use cairn_inference::AcceleratorFamily;
use cairn_models::types::catalog::Modality;
use serde::Serialize;

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InferenceOverview {
    pub pools: Vec<InferencePool>,
    pub models: Vec<InferenceModel>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InferencePool {
    pub id: String,
    pub machines: Vec<InferenceMachine>,
    pub link: Option<InferenceLink>,
    pub memory: Option<PoolMemory>,
    pub running: Vec<RunningModel>,
    pub warm: Option<String>,
    pub loadable: Vec<LoadableModel>,
    pub unload_idle: UnloadIdle,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InferenceMachine {
    pub name: String,
    pub gpu: Option<String>,
    pub memory_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InferenceLink {
    pub machines: [String; 2],
    pub bytes_per_sec: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolMemory {
    pub total_bytes: u64,
    pub model_bytes: u64,
    pub other_bytes: u64,
    pub free_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum RunningState {
    Ready,
    Loading,
    Stopping,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunningModel {
    pub deployment: String,
    pub model: String,
    pub profile: String,
    pub state: RunningState,
    pub pinned: bool,
    pub loading: Option<Loading>,
    pub failed: Option<String>,
    pub rates: Option<Rates>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Loading {
    pub elapsed_ms: u64,
    pub expected_ms: Option<u64>,
    pub waiting: u32,
    pub step: Option<StartStep>,
    pub download: Option<DownloadProgress>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadProgress {
    pub bytes: u64,
    pub total: Option<u64>,
}

impl DownloadProgress {
    pub(crate) fn of(progress: &StartProgress) -> Self {
        Self {
            bytes: progress.weights.done + progress.weights.cached,
            total: progress.weights.total,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Rates {
    pub requests_per_min: Option<f64>,
    pub tokens_per_sec: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LoadableModel {
    pub model: String,
    pub profile: Option<String>,
    pub size_bytes: Option<u64>,
    pub blocked: Option<String>,
    pub verifies: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnloadIdle {
    pub secs: u64,
    pub auto: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InferenceModel {
    pub name: String,
    pub maker: Option<String>,
    pub facts: ModelFacts,
    pub profiles: Vec<ModelProfile>,
    pub blocked: Option<String>,
    pub generations: Vec<crate::inference_generate::GenerationView>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelFacts {
    pub inputs: Vec<Modality>,
    pub outputs: Vec<Modality>,
    pub parameters: Option<u64>,
    pub context_tokens: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelProfile {
    pub id: String,
    pub quantization: Option<String>,
    pub engine: String,
    pub machines: u32,
    pub origin: String,
    pub provenance: Option<ProfileProvenance>,
    pub in_use: bool,
    pub verifiable: bool,
    pub edited: bool,
    pub regenerable: bool,
    pub behind_pin: Option<cairn_inference::engine_pins::PinLag>,
    pub reverify: Option<crate::inference_reverify::ReverifyOffer>,
    pub fit: Vec<ProfileFit>,
    pub loadable: Vec<ProfileLoadable>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ProfileLoadable {
    pub pool: String,
    pub blocked: Option<String>,
    pub verifies: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProfileProvenance {
    pub run: Option<String>,
    pub starting_template: Option<String>,
    pub sources: Vec<cairn_inference::CitedSource>,
    pub answers: Vec<cairn_inference::OperatorAnswer>,
}

pub(super) fn provenance(origin: &cairn_inference::ProfileOrigin) -> Option<ProfileProvenance> {
    match origin {
        cairn_inference::ProfileOrigin::Generated {
            run,
            starting_template,
            sources,
            answers,
            ..
        } => Some(ProfileProvenance {
            run: run.clone(),
            starting_template: starting_template.clone(),
            sources: sources.clone(),
            answers: answers.clone(),
        }),
        _ => None,
    }
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProfileFit {
    pub pool: String,
    pub fits: bool,
    pub memory_bytes: Option<u64>,
    pub peak_bytes: Option<u64>,
    pub load_ms: Option<u64>,
    pub decode_tokens_per_sec: Option<f64>,
    pub first_token_ms: Option<u64>,
    pub verified_at: Option<i64>,
    pub failed: Option<String>,
    pub verifying: bool,
    pub predicted: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunningDetail {
    pub deployment: String,
    pub model: String,
    pub metrics: Option<EngineSummary>,
    pub config: RunningConfig,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RunningConfig {
    pub profile: String,
    pub engine: String,
    pub runs: Option<String>,
    pub context_tokens: Option<u64>,
    pub kv_cache_tokens: Option<u64>,
    pub machines: Vec<String>,
    pub port: u16,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TryAnswer {
    pub text: String,
    pub tokens_per_sec: Option<f64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[doc(hidden)]
pub struct MachineFacts {
    pub gpu: Option<String>,
    pub family: Option<AcceleratorFamily>,
    pub memory: Option<(u64, u64)>,
    pub gpu_allocated_bytes: Option<u64>,
    pub engines: Measurement<Vec<EngineMemoryReading>>,
}

impl MachineFacts {
    pub(crate) fn of(snapshot: &ExecutorHealthSnapshot) -> Self {
        let devices = model_gpus(match &snapshot.host.gpus.reading {
            MeasurementReading::Measured { value } => value.as_slice(),
            MeasurementReading::Unavailable { .. } => &[],
        });
        let gpu = devices.first().map(|first| match devices.len() {
            1 => first.model.clone(),
            n => format!("{n}× {}", first.model),
        });
        let family = devices.first().map(|first| match first.vendor {
            GpuVendor::Nvidia => AcceleratorFamily::Nvidia,
            GpuVendor::Apple => AcceleratorFamily::Apple,
            GpuVendor::Amd => AcceleratorFamily::Amd,
        });
        let mut discrete: Option<(u64, u64)> = None;
        for device in devices {
            if let MeasurementReading::Measured {
                value:
                    GpuMemory::Discrete {
                        used_bytes,
                        total_bytes,
                    },
            } = &device.memory
            {
                let (used, total) = discrete.get_or_insert((0, 0));
                *used += used_bytes;
                *total += total_bytes;
            }
        }
        let memory = match discrete {
            Some((used, total)) => Some((total, total.saturating_sub(used))),
            None => match &snapshot.machine.memory.reading {
                MeasurementReading::Measured { value } => {
                    Some((value.total_bytes, value.available_bytes))
                }
                MeasurementReading::Unavailable { .. } => None,
            },
        };
        Self {
            gpu,
            family,
            memory,
            gpu_allocated_bytes: cairn_fleet::model_room::gpu_allocated_bytes(&snapshot.host),
            engines: snapshot.host.inference_engines.clone(),
        }
    }
}
