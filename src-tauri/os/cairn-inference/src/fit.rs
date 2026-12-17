//! The arithmetic and starting points a profile-generating agent works with
//! (tenet 1364).
//!
//! There is one way Cairn generates a profile: an ordinary issue agent
//! gathers the model's facts and the machines' hardware, researches how
//! the model is best run there, asks the operator,
//! writes a profile and has verification measure it. Nothing here chooses a
//! profile. What it offers the agent, through `cairn://inference/fit` and
//! `cairn://inference/templates`, is:
//!
//! - [`fit`]: whether weights of a size fit a pool, on how many machines, and
//!   with how much context. A prediction; verification decides. The size is
//!   what the engine keeps resident ([`crate::hf::WeightSource::resident_bytes`]):
//!   lookup tables it maps from disk (oMLX's Engram tables) need disk, not
//!   memory, and are reported beside the fit rather than in it. Each of `k`
//!   machines carries `weights / k × 1.05` plus a reserve for activations, in
//!   the memory an engine may use there: 0.90 of a discrete card's VRAM, 0.85
//!   of a unified machine's memory, or on Apple silicon what Metal lets its GPU
//!   wire, its `recommendedMaxWorkingSetSize` as the executor reports it
//!   ([`MachineHw::wired_limit`]). macOS's default share grows with the
//!   memory installed, so an Apple machine that reports no figure is refused,
//!   never given a guessed share. That is a bound, never a claim: an engine that
//!   sizes itself (llama.cpp, MLX) needs only its weights, KV cache and the
//!   reserve, on unified memory as anywhere (tenet 1363). More than one machine needs a linked
//!   pool, and `k` must divide the attention heads. The context is the
//!   model's, clamped to what the memory left over holds in KV cache when the
//!   model's KV geometry is known, and floored to a multiple of 1024; below
//!   8192 nothing fits. With the geometry unknown nothing is clamped here, and
//!   verification clamps to the cache the engine measures.
//! - The templates (`templates.yaml`, each running the engine
//!   [`crate::engine_pins`] pins for it): engines known to work, each an image
//!   pinned by digest or, where no container reaches the GPU (Apple), a
//!   native artifact pinned by hash, with the server it runs, the hardware it
//!   serves and the weight formats it reads, and [`starting_profile`], one of them made into
//!   a whole profile for a weight source on a pool, which the agent may take
//!   as it is or change. A template serves a pool only on the pool's
//!   accelerator ([`PoolHw::accelerator`], read from its machines' hardware
//!   and never assumed) and its machines' CPU ([`Template::serves`]).

use std::collections::BTreeMap;
use std::sync::OnceLock;

use cairn_models_types::catalog::Modality;
use serde::{Deserialize, Serialize};

use crate::engine_pins::EnginePins;
use crate::hf::{AuxiliaryFile, WeightFormat, WeightSource};
use crate::machine::MachineName;
use crate::model::Model;
use crate::profile::{
    Accelerator, AcceleratorFamily, AcceleratorRuntime, Artifact, Container, Engine, HostOptions,
    InferenceProfile, Interconnect, MemoryPerMachine, ModelRef, Mount, MountSource, Native,
    ProfileOrigin, Requirements, Server, SystemRamBytes, VramBytes, WeightFile,
};

const GIB: u64 = 1 << 30;
/// What an engine needs beyond its weights and KV cache: activations, CUDA
/// graphs, the runtime itself.
pub const RESERVE_BYTES: u64 = 2 * GIB;
pub const DISCRETE_USABLE: f64 = 0.90;
pub const UNIFIED_USABLE: f64 = 0.85;
pub const WEIGHT_OVERHEAD: f64 = 1.05;
pub const MIN_CONTEXT: u64 = 8_192;

/// A template as `templates.yaml` writes it: everything but which release of
/// its engine it runs, which [`crate::engine_pins`] fills in. A container
/// template has a `command`; a native one has `args`, what its pinned
/// program is given.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct TemplateBase {
    pub id: String,
    pub server: Server,
    pub family: AcceleratorFamily,
    pub runtime: AcceleratorRuntime,
    #[serde(default)]
    pub arch: Option<Arch>,
    pub formats: Vec<WeightFormat>,
    #[serde(default)]
    pub command: Option<Vec<String>>,
    #[serde(default)]
    pub args: Option<Vec<String>>,
    #[serde(default)]
    pub notes: Option<String>,
}

/// `templates.yaml`, compiled in. Each template is a container's (with a
/// `command`) or a native engine's (with `args`), never both.
pub(crate) fn base_templates() -> &'static [TemplateBase] {
    static BASES: OnceLock<Vec<TemplateBase>> = OnceLock::new();
    BASES.get_or_init(|| {
        let bases: Vec<TemplateBase> =
            serde_yaml::from_str(include_str!("templates.yaml")).expect("templates.yaml parses");
        for base in &bases {
            assert!(
                base.command.is_some() != base.args.is_some(),
                "template {} has exactly one of command (a container's) and args (a native engine's)",
                base.id
            );
        }
        bases
    })
}

/// One engine known to work: a starting point, not a rule. A template as
/// offered is its `templates.yaml` entry with the engine its pin names
/// ([`crate::engine_pins::EnginePins::templates`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Template {
    pub id: String,
    pub server: Server,
    pub family: AcceleratorFamily,
    pub runtime: AcceleratorRuntime,
    /// `None` serves either CPU architecture.
    #[serde(default)]
    pub arch: Option<Arch>,
    /// A container template's image, pinned by digest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub image: Option<String>,
    /// A native template's artifact, which `command`'s first word is the
    /// program of.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact: Option<Artifact>,
    pub formats: Vec<WeightFormat>,
    pub command: Vec<String>,
    /// What the research behind the template found worth knowing when running
    /// it: the GPUs its image is built for, known issues and their workarounds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<String>,
}

impl Template {
    /// Whether this template's image runs on every machine of `pool`, or why
    /// not: the pool's accelerator must be the template's family, and every
    /// machine's CPU the template's architecture when it names one.
    pub fn serves(&self, pool: &PoolHw) -> Result<(), String> {
        let family = pool.accelerator()?;
        if self.family != family {
            return Err(format!(
                "template {} runs on {} ({}), and the pool's accelerator is {}",
                self.id,
                self.family.as_str(),
                self.runtime.as_str(),
                family.as_str()
            ));
        }
        if let Some(arch) = self.arch {
            if let Some(machine) = pool.machines.iter().find(|m| m.arch != arch) {
                return Err(format!(
                    "template {}'s image is built for {} only, and {} is {}",
                    self.id,
                    arch.as_str(),
                    machine.name,
                    machine.arch.as_str()
                ));
            }
        }
        Ok(())
    }

    /// Whether this template's server reads weights of `format`, or why not.
    pub fn reads(&self, format: WeightFormat) -> Result<(), String> {
        if self.formats.contains(&format) {
            return Ok(());
        }
        Err(format!(
            "template {} reads {} weights, and the source is {}",
            self.id,
            self.formats
                .iter()
                .map(|format| format.as_str())
                .collect::<Vec<_>>()
                .join(" or "),
            format.as_str()
        ))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Arch {
    Aarch64,
    X86_64,
}

impl Arch {
    /// An executor's `arch` (`aarch64`, `arm64`, `x86_64`, `amd64`).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "aarch64" | "arm64" => Some(Self::Aarch64),
            "x86_64" | "amd64" => Some(Self::X86_64),
            _ => None,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Aarch64 => "aarch64",
            Self::X86_64 => "x86_64",
        }
    }
}

/// The `templates` that serve `pool`, or why the pool's accelerator cannot
/// choose any.
pub fn templates_for<'t>(
    templates: &'t [Template],
    pool: &PoolHw,
) -> Result<Vec<&'t Template>, String> {
    pool.accelerator()?;
    Ok(templates
        .iter()
        .filter(|template| template.serves(pool).is_ok())
        .collect())
}

/// One machine's hardware.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MachineHw {
    pub name: MachineName,
    pub family: AcceleratorFamily,
    /// The GPU's marketing name (`NVIDIA GB10`, `NVIDIA GeForce RTX 4090`).
    pub gpu: String,
    pub memory: HwMemory,
    pub arch: Arch,
    /// On Apple silicon, what Metal lets the GPU wire of the machine's memory
    /// (`recommendedMaxWorkingSetSize`), as the executor read it: macOS's
    /// default share, or the ceiling the operator set with
    /// `iogpu.wired_limit_mb`. A load past it fails rather than pages.
    /// `None` from an executor that predates the reading, a hardware
    /// statement, and every other family.
    pub wired_limit: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HwMemory {
    /// The machine's memory is the GPU's.
    Unified {
        total: u64,
    },
    Discrete {
        vram: u64,
    },
}

impl MachineHw {
    /// What an engine may take on this machine, or why that is unknown. On
    /// Apple silicon it is the wired limit, never more than the machine's
    /// memory (a sysctl above the RAM installed does not add any), and with
    /// no limit reported it is unknown: macOS's default is no one fraction,
    /// and a guessed one overstates a small Mac, whose load then fails.
    pub fn usable_bytes(&self) -> Result<u64, String> {
        match self.family {
            AcceleratorFamily::Apple => match self.wired_limit {
                Some(limit) => Ok(limit.min(self.memory_bytes())),
                None => Err(format!(
                    "{name} reports no Metal working set (recommendedMaxWorkingSetSize), so how much of its memory its GPU may wire is unknown and the fit does not guess it; update {name}'s executor so it reports one, then try again",
                    name = self.name
                )),
            },
            _ => Ok((self.memory_bytes() as f64 * self.usable_fraction()?) as u64),
        }
    }

    /// The GPU's memory: the machine's on a unified machine, the card's VRAM
    /// on a discrete one.
    pub fn memory_bytes(&self) -> u64 {
        match self.memory {
            HwMemory::Unified { total } => total,
            HwMemory::Discrete { vram } => vram,
        }
    }

    /// The share of [`Self::memory_bytes`] an engine may take, or why it is
    /// unknown ([`Self::usable_bytes`]).
    pub fn usable_fraction(&self) -> Result<f64, String> {
        match (self.family, self.memory) {
            (AcceleratorFamily::Apple, _) => {
                let usable = self.usable_bytes()?;
                Ok(match self.memory_bytes() {
                    0 => 0.0,
                    memory => usable as f64 / memory as f64,
                })
            }
            (_, HwMemory::Unified { .. }) => Ok(UNIFIED_USABLE),
            (_, HwMemory::Discrete { .. }) => Ok(DISCRETE_USABLE),
        }
    }

    /// NVIDIA Blackwell, which FP4 kernels need.
    pub fn blackwell(&self) -> bool {
        let gpu = self.gpu.to_ascii_uppercase();
        [
            "GB10",
            "GB20",
            "B200",
            "B100",
            "RTX 50",
            "BLACKWELL",
            "THOR",
        ]
        .iter()
        .any(|mark| gpu.contains(mark))
    }
}

/// A pool's machines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PoolHw {
    pub machines: Vec<MachineHw>,
    /// Whether its machines are joined by a link fast enough to split a model
    /// across them.
    pub linked: bool,
}

impl PoolHw {
    /// The accelerator family every machine of the pool has, which decides the
    /// engine images that can serve it. Each machine's family comes from its
    /// hardware read or the operator's statement of it; a machine whose
    /// accelerator is unknown never becomes a [`MachineHw`]. Refused, naming
    /// each machine's, when they differ.
    pub fn accelerator(&self) -> Result<AcceleratorFamily, String> {
        let Some(first) = self.machines.first() else {
            return Err("the pool has no machines, so its accelerator is unknown".into());
        };
        if self.machines.iter().all(|m| m.family == first.family) {
            return Ok(first.family);
        }
        Err(format!(
            "the pool's machines have different accelerators ({}), and one engine image serves one",
            self.machines
                .iter()
                .map(|m| format!("{}: {}", m.name, m.family.as_str()))
                .collect::<Vec<_>>()
                .join(", ")
        ))
    }
}

/// What [`fit`] predicts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Predicted {
    pub machines: u32,
    /// The resident weights the fit was asked about.
    pub weight_bytes: u64,
    /// Each machine's share: weights, overhead and reserve.
    pub per_machine_bytes: u64,
    pub context: u64,
    /// The KV cache the memory left over holds, when the geometry is known.
    pub kv_tokens: Option<u64>,
}

/// A profile id from what distinguishes it: `<model>-<quant>-<server>-x<k>`,
/// with the runtime after the server for an engine that runs natively
/// (`-llamacpp-metal-`), since the same server and weights also run in a
/// container.
pub fn profile_id(
    model: &str,
    quantization: Option<&str>,
    server: Server,
    native: Option<AcceleratorRuntime>,
    machines: u32,
) -> String {
    let name = model.rsplit('/').next().unwrap_or(model);
    let mut id = name.to_ascii_lowercase();
    if let Some(quant) = quantization {
        id.push('-');
        id.push_str(&quant.to_ascii_lowercase());
    }
    let server = match server {
        Server::Vllm => "vllm",
        Server::LlamaCpp => "llamacpp",
        Server::MlxLm => "mlxlm",
        Server::Omlx => "omlx",
    };
    id.push('-');
    id.push_str(server);
    if let Some(runtime) = native {
        id.push('-');
        id.push_str(runtime.as_str());
    }
    id.push_str(&format!("-x{machines}"));
    id
}

/// A checkpoint dtype as a quantization label (`bfloat16` is `bf16`).
pub fn dtype_label(dtype: &str) -> String {
    match dtype {
        "bfloat16" => "bf16".into(),
        "float16" => "fp16".into(),
        "float32" => "fp32".into(),
        other => other.to_string(),
    }
}

/// Bits per weight a quantization label stands for, roughly; higher is more
/// precise.
pub fn precision(label: &str) -> u32 {
    let label = label.to_ascii_lowercase();
    if label.starts_with("f32") || label == "fp32" {
        32
    } else if ["bf16", "fp16", "f16"].contains(&label.as_str()) {
        16
    } else if let Some(bits) = label
        .strip_suffix("bit")
        .and_then(|bits| bits.parse::<u32>().ok())
    {
        // MLX's affine quantizations (`4bit`, `8bit`).
        bits
    } else if label == "fp8" || label == "mxfp8" || label.starts_with("q8") {
        8
    } else if label.starts_with("q6") {
        6
    } else if label.starts_with("q5") {
        5
    } else if label == "nvfp4"
        || label == "awq"
        || label == "gptq"
        || label.starts_with("q4")
        || label.starts_with("mxfp4")
    {
        4
    } else {
        3
    }
}

/// Bytes of KV cache one token takes on one machine of `k`.
fn kv_bytes_per_token(model: &Model, k: u32) -> Option<u64> {
    let elements = model.facts.kv_elements_per_token()?;
    // Latent attention keeps one vector per layer that every rank holds;
    // grouped-query attention shards its KV heads across tensor-parallel
    // ranks, as far as there are heads to shard.
    let shards = if model.facts.kv_lora_rank.is_some() {
        1
    } else {
        u64::from(k.min(model.facts.kv_heads.unwrap_or(1).max(1)))
    };
    Some((elements * 2).div_ceil(shards))
}

fn floor_1024(tokens: u64) -> u64 {
    tokens / 1024 * 1024
}

fn gib(bytes: u64) -> f64 {
    bytes as f64 / GIB as f64
}

/// The machine count, per-machine share and context for `weight_bytes` of
/// `model`'s weights kept resident on `pool`, or why they do not fit.
pub fn fit(model: &Model, weight_bytes: u64, pool: &PoolHw) -> Result<Predicted, String> {
    pool.accelerator()?;
    let usable = pool
        .machines
        .iter()
        .map(MachineHw::usable_bytes)
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .min()
        .unwrap_or(0);
    let max_k = if pool.linked {
        pool.machines.len().max(1) as u32
    } else {
        1
    };
    let heads = model.facts.attention_heads;
    let share =
        |k: u32| (weight_bytes as f64 / f64::from(k) * WEIGHT_OVERHEAD) as u64 + RESERVE_BYTES;
    let k = (1..=max_k)
        .filter(|k| heads.is_none_or(|heads| heads % k == 0))
        .find(|k| share(*k) <= usable)
        .ok_or_else(|| {
            format!(
                "its resident weights ({:.1} GiB) need {:.1} GiB a machine even across {max_k}, and each machine has {:.1} GiB to give",
                gib(weight_bytes),
                gib(share(max_k)),
                gib(usable)
            )
        })?;
    let per_machine = share(k);
    let left = usable.saturating_sub(per_machine);
    let kv_tokens = kv_bytes_per_token(model, k).map(|per_token| left / per_token.max(1));
    let trained = model.facts.context.unwrap_or(MIN_CONTEXT);
    let context = floor_1024(match kv_tokens {
        Some(tokens) => trained.min(tokens),
        None => trained,
    });
    if context < MIN_CONTEXT {
        return Err(format!(
            "across {k} machine(s) only {context} tokens of KV cache fit beside the weights; {MIN_CONTEXT} is the least worth serving"
        ));
    }
    Ok(Predicted {
        machines: k,
        weight_bytes,
        per_machine_bytes: per_machine,
        context,
        kv_tokens,
    })
}

fn embeds(model: &Model) -> bool {
    model
        .facts
        .verbs
        .as_ref()
        .is_some_and(|verbs| verbs.contains(&cairn_models_types::catalog::VerbKind::Embed))
}

/// `template` made into a whole profile for `source` on `pool` as `fit`
/// predicted it. On llama.cpp a `projector` is pinned beside the weights and
/// passed as `--mmproj`; without one the profile takes text alone, so it
/// never claims an image input it cannot serve. mlx_lm.server takes text
/// alone; oMLX keeps the model's own inputs. Every shard of a split source is pinned and `-m` names the first,
/// which llama.cpp loads the rest beside. A native template makes a native
/// profile, which reads the pinned files from the machine's own Hugging Face
/// cache (`{cache}`); a container template mounts them. Refused only where
/// the machine's usable memory is unknown ([`MachineHw::usable_bytes`]).
pub fn starting_profile(
    template: &Template,
    source: &WeightSource,
    model: &Model,
    pool: &PoolHw,
    predicted: &Predicted,
    projector: Option<&AuxiliaryFile>,
) -> Result<InferenceProfile, String> {
    let k = predicted.machines;
    let machine = &pool.machines[0];
    let mut command = template.command.clone();
    let embed = embeds(model);
    let mount_to = match (&template.artifact, template.server) {
        (Some(_), _) => "{cache}",
        (None, Server::Vllm) => "/root/.cache/huggingface",
        (None, _) => "/models",
    };
    let mut weights: Vec<WeightFile> = source
        .files
        .iter()
        .map(|file| WeightFile {
            repo: source.repo.clone(),
            revision: source.revision.clone(),
            path: file.path.clone(),
            sha256: file.sha256.clone(),
            size: Some(file.size),
        })
        .collect();
    let projector = projector.filter(|_| template.server == Server::LlamaCpp);
    match template.server {
        Server::Vllm => {
            command.extend([
                "--max-model-len".into(),
                predicted.context.to_string(),
                "--gpu-memory-utilization".into(),
                format!("{:.2}", machine.usable_fraction()?),
            ]);
            if embed {
                command.extend(["--runner".into(), "pooling".into()]);
            }
            if k > 1 {
                command.extend(["--tensor-parallel-size".into(), k.to_string()]);
            }
        }
        Server::LlamaCpp => {
            command.extend(["-c".into(), predicted.context.to_string()]);
            if embed {
                command.extend(["--embeddings".into(), "--pooling".into(), "last".into()]);
            }
            if let Some(projector) = projector {
                let file = WeightFile {
                    repo: projector.repo.clone(),
                    revision: projector.revision.clone(),
                    path: projector.file.path.clone(),
                    sha256: projector.file.sha256.clone(),
                    size: Some(projector.file.size),
                };
                command.extend([
                    "--mmproj".into(),
                    crate::render::cached_weight_path(mount_to, &file),
                ]);
                weights.push(file);
            }
        }
        // MLX sizes its KV cache by each request and takes no context limit.
        Server::MlxLm | Server::Omlx => {}
    }
    let need = match template.server {
        // vLLM takes its whole memory share up front.
        Server::Vllm => machine.usable_bytes()?,
        Server::LlamaCpp | Server::MlxLm | Server::Omlx => {
            predicted.per_machine_bytes
                + projector.map_or(0, |p| p.file.size)
                + kv_bytes_per_token(model, k).map_or(0, |per_token| per_token * predicted.context)
        }
    };
    let memory = match machine.memory {
        HwMemory::Unified { .. } => MemoryPerMachine::Unified {
            system: SystemRamBytes(need),
        },
        HwMemory::Discrete { .. } => MemoryPerMachine::Discrete {
            vram: VramBytes(need),
            host: SystemRamBytes(0),
        },
    };
    let mut modalities = model.facts.modalities.clone();
    let text_only = match template.server {
        Server::LlamaCpp => projector.is_none(),
        Server::MlxLm => true,
        Server::Vllm | Server::Omlx => false,
    };
    if text_only {
        if let Some(modalities) = modalities.as_mut() {
            modalities.input.retain(|m| *m == Modality::Text);
        }
    }
    let engine = match &template.artifact {
        Some(artifact) => {
            let mut words = command.into_iter();
            Engine::Native(Native {
                server: template.server,
                artifact: artifact.clone(),
                program: words.next().unwrap_or_default(),
                args: words.collect(),
                env: BTreeMap::new(),
                context: None,
                disk_cache_bytes: None,
            })
        }
        None => container_engine(template, command, k, mount_to),
    };
    Ok(InferenceProfile {
        decide_wire: None,
        decide_measured_by: None,
        decide_supports_segments: None,
        decide_supports_images: None,
        decide_supports_post_context_adapters: None,
        id: profile_id(
            &model.name,
            Some(&source.quantization),
            template.server,
            template.artifact.as_ref().map(|_| template.runtime),
            k,
        )
        .into(),
        source: Default::default(),
        model: ModelRef {
            name: model.name.clone(),
            weights,
            config_files: match template.server {
                Server::Vllm | Server::MlxLm | Server::Omlx => source.config_files.clone(),
                Server::LlamaCpp => Vec::new(),
            },
        },
        // oMLX names a model by one folder, so it serves the repository's
        // own name without its owner.
        served_name: match template.server {
            Server::Omlx => model
                .name
                .rsplit('/')
                .next()
                .unwrap_or(&model.name)
                .to_string(),
            Server::Vllm | Server::LlamaCpp | Server::MlxLm => model.name.clone(),
        },
        upstream_id: None,
        verbs: model.facts.verbs.clone(),
        modalities,
        quantization: Some(source.quantization.clone()),
        origin: ProfileOrigin::Generated {
            run: None,
            model_revision: model.revision.clone().unwrap_or_default(),
            starting_template: Some(template.id.clone()),
            sources: Vec::new(),
            answers: Vec::new(),
        },
        engine,
        requirements: Requirements {
            machines: k,
            accelerator: Some(Accelerator {
                family: template.family,
                runtime: template.runtime,
            }),
            interconnect: (k > 1).then_some(Interconnect::Rdma),
            memory: Some(memory),
        },
        notes: template.notes.clone(),
    })
}

/// A container template's engine running `command`, with the rendezvous of a
/// profile spanning `k` machines.
fn container_engine(template: &Template, command: Vec<String>, k: u32, mount_to: &str) -> Engine {
    let (entrypoint, args, ranks) = if k > 1 {
        let quoted: Vec<String> = command
            .iter()
            .map(|word| format!("'{}'", word.replace('\'', r"'\''")))
            .collect();
        let script = format!(
            "exec {} --nnodes {{machines}} --node-rank \"$NODE_RANK\" --master-addr {{head.link}} --distributed-executor-backend mp ${{HEADLESS:+--headless}}",
            quoted.join(" ")
        );
        let ranks = (0..k)
            .map(|rank| {
                let mut env = BTreeMap::from([
                    ("NODE_RANK".to_string(), rank.to_string()),
                    ("VLLM_HOST_IP".to_string(), "{self.link}".to_string()),
                ]);
                if rank > 0 {
                    env.insert("HEADLESS".into(), "1".into());
                }
                env
            })
            .collect();
        (
            Some(vec!["bash".to_string(), "-c".to_string()]),
            vec![script],
            ranks,
        )
    } else {
        (Some(Vec::new()), command, Vec::new())
    };
    Engine::Container(Container {
        image: template.image.clone().unwrap_or_default(),
        server: template.server,
        entrypoint,
        args,
        env: BTreeMap::new(),
        mounts: vec![Mount {
            from: MountSource::HfCache,
            to: mount_to.into(),
            read_only: true,
        }],
        host: HostOptions {
            ipc_host: true,
            network_host: true,
            shm_size: None,
            gpus: true,
            devices: Vec::new(),
            ulimits: BTreeMap::new(),
        },
        files: None,
        ranks,
    })
}

/// The share of a device's memory vLLM before 0.34 pre-allocates when the
/// profile sets no `--gpu-memory-utilization`.
pub const VLLM_SHARE_BEFORE_EXTENSIBLE_KV: f64 = 0.90;
/// vLLM 0.34 and later's default share with its extensible KV cache, which
/// it turns on by default on CUDA and ROCm and sizes from measured memory:
/// the whole device.
pub const VLLM_SHARE_EXTENSIBLE_KV: f64 = 1.0;
/// vLLM 0.34 and later's default share with the extensible KV cache turned
/// off (`--no-enable-extensible-kv-cache`).
pub const VLLM_SHARE_FIXED_KV: f64 = 0.92;
/// The first vLLM release (major, minor) whose default share is decided by
/// its extensible KV cache.
const VLLM_EXTENSIBLE_KV_SINCE: (u32, u32) = (0, 34);

/// A vLLM release's major and minor from its version (`0.34.0`,
/// `0.33.0-rocm100`, `0.34.0rc1`).
fn vllm_release(version: &str) -> Option<(u32, u32)> {
    let (major, rest) = version.split_once('.')?;
    let minor = &rest[..rest
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(rest.len())];
    Some((major.parse().ok()?, minor.parse().ok()?))
}

/// The vLLM release an image tag names: vLLM's own `v<version>` tags. NGC's
/// (`26.05.post1-py3`) number NVIDIA's releases, not vLLM's, so name none.
fn tagged_vllm_release(tag: &str) -> Option<(u32, u32)> {
    vllm_release(tag.strip_prefix('v')?)
}

/// An image reference's tag, if it carries one.
fn image_tag(image: &str) -> Option<&str> {
    let name = image.split_once('@').map_or(image, |(name, _)| name);
    let (_, tag) = name.rsplit_once(':')?;
    (!tag.contains('/')).then_some(tag)
}

/// The vLLM release a profile runs, as far as it shows: a container image's
/// own tag, else the tag of the engine pin whose image it is; a native
/// engine's artifact version; a vLLM image named by tag in a command's start
/// line or description.
fn vllm_release_of(
    profile: &InferenceProfile,
    words: &[&str],
    description: Option<&str>,
    pins: &EnginePins,
) -> Option<(u32, u32)> {
    match &profile.engine {
        Engine::Container(container) => image_tag(&container.image)
            .and_then(tagged_vllm_release)
            .or_else(|| {
                pins.templates()
                    .iter()
                    .filter(|template| template.server == Server::Vllm)
                    .filter(|template| template.image.as_deref() == Some(&container.image))
                    .find_map(|template| pins.pin(&template.id)?.tag.as_deref())
                    .and_then(tagged_vllm_release)
            }),
        Engine::Native(native) => {
            let version = &native.artifact.version;
            vllm_release(version.strip_prefix('v').unwrap_or(version))
        }
        Engine::Command { .. } => words
            .iter()
            .copied()
            .chain(description.into_iter().flat_map(words_of))
            .filter(|word| word.to_ascii_lowercase().contains("vllm"))
            .find_map(|word| image_tag(word).and_then(tagged_vllm_release)),
    }
}

/// The share vLLM pre-allocates when the profile sets none, and whose default
/// it is. An unknown release is taken to be 0.34 or later: its whole-device
/// default over-predicts an older one's, the safe side for placement.
fn vllm_default_share(release: Option<(u32, u32)>, words: &[&str]) -> (f64, String) {
    let fixed_kv = words.contains(&"--no-enable-extensible-kv-cache");
    match release {
        Some((major, minor)) if (major, minor) < VLLM_EXTENSIBLE_KV_SINCE => (
            VLLM_SHARE_BEFORE_EXTENSIBLE_KV,
            format!("vLLM {major}.{minor}'s default"),
        ),
        Some((major, minor)) if fixed_kv => (
            VLLM_SHARE_FIXED_KV,
            format!("vLLM {major}.{minor}'s default with its extensible KV cache turned off (`--no-enable-extensible-kv-cache`)"),
        ),
        Some((major, minor)) => (
            VLLM_SHARE_EXTENSIBLE_KV,
            format!("vLLM {major}.{minor}'s default with its extensible KV cache"),
        ),
        None if fixed_kv => (
            VLLM_SHARE_FIXED_KV,
            "the default of vLLM 0.34 and later (the only releases taking `--no-enable-extensible-kv-cache`) with its extensible KV cache turned off".into(),
        ),
        None => (
            VLLM_SHARE_EXTENSIBLE_KV,
            "the default of vLLM 0.34 and later, assumed because the profile does not show which vLLM release it runs (before 0.34 the default was 0.90)".into(),
        ),
    }
}

/// A memory need predicted, per machine, for a profile that states none, from
/// what it runs. Placement reserves a stated need or a measured load in
/// preference to this; it exists so no profile reaches placement without one.
#[derive(Debug, Clone, PartialEq)]
pub enum PredictedNeed {
    /// The engine pre-allocates this share of each machine's memory whatever
    /// it loads (vLLM's `--gpu-memory-utilization`, SGLang's
    /// `--mem-fraction-static`).
    Share {
        engine: &'static str,
        flag: &'static str,
        fraction: f64,
        /// Whose default the share is, when the profile sets none of its own.
        defaulted: Option<String>,
    },
    /// Each machine's split of the weights times [`WEIGHT_OVERHEAD`], the KV
    /// cache its context takes where the model's geometry is known, and
    /// [`RESERVE_BYTES`].
    Sized {
        bytes: u64,
        weight_bytes: u64,
        /// Where the weights' size came from.
        weights_from: String,
        machines: u32,
        /// The context's tokens and the KV cache they take on one machine.
        kv: Option<(u64, u64)>,
    },
}

impl PredictedNeed {
    /// The need on one machine with `total` bytes of the memory the engine
    /// lives in (system memory on a unified machine, VRAM on a discrete card).
    /// A share of a machine that has not reported its memory is unknown.
    pub fn bytes_on(&self, total: Option<u64>) -> Option<u64> {
        match self {
            Self::Share { fraction, .. } => total.map(|total| (total as f64 * fraction) as u64),
            Self::Sized { bytes, .. } => Some(*bytes),
        }
    }

    /// How it was predicted, in a clause.
    pub fn describe(&self) -> String {
        match self {
            Self::Share {
                engine,
                flag,
                fraction,
                defaulted: Some(whose),
            } => format!(
                "{engine} pre-allocates {fraction:.2} of each machine's memory, {whose} (the profile sets no `{flag}`)"
            ),
            Self::Share {
                engine,
                flag,
                fraction,
                defaulted: None,
            } => format!(
                "{engine} pre-allocates {fraction:.2} of each machine's memory (`{flag} {fraction}`)"
            ),
            Self::Sized {
                weight_bytes,
                weights_from,
                machines,
                kv,
                ..
            } => {
                let across = if *machines > 1 {
                    format!(" split across {machines} machines")
                } else {
                    String::new()
                };
                let kv = match kv {
                    Some((tokens, bytes)) => {
                        format!(
                            ", {} of KV cache for {tokens} tokens",
                            crate::control::gib(*bytes)
                        )
                    }
                    None => String::new(),
                };
                format!(
                    "{} of weights ({weights_from}){across} × {WEIGHT_OVERHEAD}{kv}, and a {} reserve",
                    crate::control::gib(*weight_bytes),
                    crate::control::gib(RESERVE_BYTES)
                )
            }
        }
    }
}

/// The engine a profile runs, as far as the profile shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Runs {
    Vllm,
    LlamaCpp,
    /// mlx-lm's or oMLX's server, which take no context limit.
    Mlx,
    Sglang,
    Unknown,
}

/// The engine a run of words names, if any does.
fn named_engine<'a>(words: impl IntoIterator<Item = &'a str>) -> Option<Runs> {
    words.into_iter().find_map(|word| {
        let word = word.to_ascii_lowercase();
        if word.contains("sglang") {
            Some(Runs::Sglang)
        } else if word.contains("vllm") {
            Some(Runs::Vllm)
        } else if ["llama-server", "llama.cpp", "llama-cpp"]
            .iter()
            .any(|name| word.contains(name))
        {
            Some(Runs::LlamaCpp)
        } else {
            None
        }
    })
}

/// Shell-ish words: whitespace-split with surrounding quotes and separators
/// dropped. Enough to find an engine's flags in a start line or an argument.
fn words_of(text: &str) -> impl Iterator<Item = &str> {
    text.split_whitespace()
        .map(|word| word.trim_matches(|c| matches!(c, '\'' | '"' | ';' | ',' | '(' | ')')))
        .filter(|word| !word.is_empty())
}

/// The last value of any of `names` that parses, as `--flag value` or
/// `--flag=value`: the last one given is the one an engine takes, and a value
/// that does not parse (`bash -c '...'` is no context size) is not one.
fn flag<T: std::str::FromStr>(words: &[&str], names: &[&str]) -> Option<T> {
    let mut found = None;
    for (i, word) in words.iter().enumerate() {
        for name in names {
            let value = if word == name {
                words.get(i + 1).copied()
            } else {
                word.strip_prefix(name)
                    .and_then(|rest| rest.strip_prefix('='))
            };
            if let Some(parsed) = value.and_then(|value| value.parse().ok()) {
                found = Some(parsed);
            }
        }
    }
    found
}

/// The words of what a profile runs (a container's entrypoint, arguments and
/// environment, a native engine's program, arguments and environment, a
/// command's start line) and the free text describing it, if any.
fn engine_words(profile: &InferenceProfile) -> (Vec<&str>, Option<&str>) {
    match &profile.engine {
        Engine::Container(container) => (
            container
                .entrypoint
                .iter()
                .flatten()
                .chain(&container.args)
                .chain(container.env.values())
                .flat_map(|text| words_of(text))
                .collect(),
            None,
        ),
        Engine::Native(native) => (
            std::iter::once(&native.program)
                .chain(&native.args)
                .chain(native.env.values())
                .flat_map(|text| words_of(text))
                .collect(),
            None,
        ),
        Engine::Command {
            start, description, ..
        } => (words_of(start).collect(), description.as_deref()),
    }
}

/// The size of a profile's weights and where it came from: its listed weight
/// files when every one states its size, else its model's parameter count at
/// the profile's quantization (or the model's, or its checkpoint dtype). A
/// quantization label this crate does not know is read as 16 bits, so an
/// unknown never shrinks the need.
fn weight_size(profile: &InferenceProfile, model: Option<&Model>) -> Option<(u64, String)> {
    let listed = &profile.model.weights;
    if !listed.is_empty() && listed.iter().all(|file| file.size.is_some()) {
        let bytes = listed.iter().filter_map(|file| file.size).sum();
        return Some((bytes, "its listed weight files".into()));
    }
    let facts = &model?.facts;
    let parameters = facts.parameters?;
    let label = profile
        .quantization
        .clone()
        .or_else(|| facts.quantization.clone())
        .or_else(|| facts.dtype.as_deref().map(dtype_label))?;
    let lower = label.to_ascii_lowercase();
    let bits = match precision(&lower) {
        3 if !(lower.starts_with('q') || lower.starts_with("iq")) => 16,
        bits => bits,
    };
    Some((
        parameters * u64::from(bits) / 8,
        format!("{:.1}B parameters at {label}", parameters as f64 / 1e9),
    ))
}

/// Predict what `profile` needs on each of its machines from what it runs, for
/// a profile that states no memory. `model` is its model's record, whose facts
/// size the weights when the profile lists no sizes and give the KV geometry.
///
/// vLLM pre-allocates `--gpu-memory-utilization` of each machine's memory
/// whatever the weights. Its default depends on the release the profile runs
/// (`pins` name the release of an image the profile shows only by digest):
/// 0.90 before 0.34; from 0.34, 1.0 with the extensible KV cache and 0.92
/// with it turned off; an unknown release is taken as 0.34 or later. SGLang its
/// `--mem-fraction-static` when set. Otherwise, llama.cpp and anything
/// unrecognised take their weights split across the machines times
/// [`WEIGHT_OVERHEAD`], plus [`RESERVE_BYTES`]; llama.cpp adds the KV cache for
/// its `-c` context (the total its `--parallel` slots share), or the model's
/// trained context when it sets none, and MLX, which takes no context limit,
/// the model's trained context. The engine is a container's or native
/// engine's server, else one its start line or arguments name, else one its
/// description names.
///
/// Refused, naming what is missing, when the profile shows neither a share
/// nor a size for its weights.
pub fn predict_need(
    profile: &InferenceProfile,
    model: Option<&Model>,
    pins: &EnginePins,
) -> Result<PredictedNeed, String> {
    let (words, description) = engine_words(profile);
    let runs = match profile.engine.server() {
        Some(Server::Vllm) => Runs::Vllm,
        Some(Server::LlamaCpp) => Runs::LlamaCpp,
        Some(Server::MlxLm | Server::Omlx) => Runs::Mlx,
        None => named_engine(words.iter().copied())
            .or_else(|| description.and_then(|text| named_engine(words_of(text))))
            .unwrap_or(Runs::Unknown),
    };
    let share = |names: &[&str]| flag::<f64>(&words, names).filter(|f| *f > 0.0 && *f <= 1.0);
    match runs {
        Runs::Vllm => {
            let (fraction, defaulted) = match share(&["--gpu-memory-utilization"]) {
                Some(stated) => (stated, None),
                None => {
                    let release = vllm_release_of(profile, &words, description, pins);
                    let (fraction, whose) = vllm_default_share(release, &words);
                    (fraction, Some(whose))
                }
            };
            return Ok(PredictedNeed::Share {
                engine: "vLLM",
                flag: "--gpu-memory-utilization",
                fraction,
                defaulted,
            });
        }
        Runs::Sglang => {
            if let Some(fraction) = share(&["--mem-fraction-static"]) {
                return Ok(PredictedNeed::Share {
                    engine: "SGLang",
                    flag: "--mem-fraction-static",
                    fraction,
                    defaulted: None,
                });
            }
        }
        Runs::LlamaCpp | Runs::Mlx | Runs::Unknown => {}
    }
    let Some((weight_bytes, weights_from)) = weight_size(profile, model) else {
        return Err(
            "its profile states no memory, its engine takes no share of memory the profile shows, and no size for its weights is known (it lists no weight sizes and its model has no parameter count): add `requirements.memory` or verify it on an idle pool"
                .into(),
        );
    };
    let machines = profile.requirements.machines.max(1);
    let kv = match (runs, model) {
        (Runs::LlamaCpp | Runs::Mlx, Some(model)) => flag::<u64>(&words, &["-c", "--ctx-size"])
            .filter(|tokens| *tokens > 0)
            .or(model.facts.context)
            .zip(kv_bytes_per_token(model, machines))
            .map(|(tokens, per_token)| (tokens, tokens * per_token)),
        _ => None,
    };
    let bytes = (weight_bytes as f64 / f64::from(machines) * WEIGHT_OVERHEAD) as u64
        + kv.map_or(0, |(_, bytes)| bytes)
        + RESERVE_BYTES;
    Ok(PredictedNeed::Sized {
        bytes,
        weight_bytes,
        weights_from,
        machines,
        kv,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hf::{self, classify, HfRepo, RepoFiles};

    macro_rules! repo {
        ($slug:literal) => {
            hf::parse(
                include_str!(concat!("../tests/fixtures/hf/", $slug, ".api.json")),
                Some(include_str!(concat!(
                    "../tests/fixtures/hf/",
                    $slug,
                    ".config.json"
                ))),
            )
            .unwrap()
        };
        ($slug:literal, no_config) => {
            hf::parse(
                include_str!(concat!("../tests/fixtures/hf/", $slug, ".api.json")),
                None,
            )
            .unwrap()
        };
    }

    use crate::engine_pins::EnginePins;

    fn model_of(repo: &HfRepo) -> Model {
        Model {
            name: repo.repo.clone(),
            source: Default::default(),
            revision: Some(repo.revision.clone()),
            facts: repo.facts.clone(),
            read_at: None,
        }
    }

    fn files(model: &Model, repos: &[HfRepo]) -> RepoFiles {
        classify(repos, model.facts.dtype.as_deref())
    }

    fn template(id: &str) -> &'static Template {
        EnginePins::embedded().template(id).unwrap()
    }

    fn spark(name: &str) -> MachineHw {
        MachineHw {
            name: name.into(),
            family: AcceleratorFamily::Nvidia,
            gpu: "NVIDIA GB10".into(),
            memory: HwMemory::Unified { total: 128 * GIB },
            arch: Arch::Aarch64,
            wired_limit: None,
        }
    }

    fn sparks() -> PoolHw {
        PoolHw {
            machines: vec![spark("bginf-sp1"), spark("bginf-sp2")],
            linked: true,
        }
    }

    fn bbs() -> PoolHw {
        PoolHw {
            machines: vec![MachineHw {
                name: "bbs".into(),
                family: AcceleratorFamily::Nvidia,
                gpu: "NVIDIA GeForce RTX 4090".into(),
                memory: HwMemory::Discrete { vram: 24 * GIB },
                arch: Arch::X86_64,
                wired_limit: None,
            }],
            linked: false,
        }
    }

    fn halo() -> PoolHw {
        PoolHw {
            machines: vec![MachineHw {
                name: "fedora".into(),
                family: AcceleratorFamily::Amd,
                gpu: "AMD Radeon 8060S".into(),
                memory: HwMemory::Unified { total: 128 * GIB },
                arch: Arch::X86_64,
                wired_limit: None,
            }],
            linked: false,
        }
    }

    fn args(profile: &InferenceProfile) -> &[String] {
        profile.engine.args()
    }

    /// A Mac Studio: an M5 Ultra's 256 GiB, of which Metal lets the GPU wire
    /// 222.7 GiB at macOS's default (iolaSay, 2026-11-11).
    fn studio() -> PoolHw {
        PoolHw {
            machines: vec![MachineHw {
                name: "studio".into(),
                family: AcceleratorFamily::Apple,
                gpu: "Apple M5 Ultra".into(),
                memory: HwMemory::Unified { total: 256 * GIB },
                arch: Arch::Aarch64,
                wired_limit: Some(2227 * GIB / 10),
            }],
            linked: false,
        }
    }

    /// bgsrv-mac: an M4 Pro's 24 GiB, of which Metal recommends
    /// 19,069,665,280 bytes (0.74) with `iogpu.wired_limit_mb` at 0 on macOS
    /// 26.6, read through its executor on 11-30.
    fn mini(wired_limit: Option<u64>) -> PoolHw {
        PoolHw {
            machines: vec![MachineHw {
                name: "bgsrv-mac".into(),
                family: AcceleratorFamily::Apple,
                gpu: "Apple M4 Pro".into(),
                memory: HwMemory::Unified { total: 24 * GIB },
                arch: Arch::Aarch64,
                wired_limit,
            }],
            linked: false,
        }
    }

    /// 16 GiB of weights need 18.8 GiB with overhead and the reserve: under
    /// the 20.2 GiB a fixed 0.84 would have claimed of 24 GiB, over the
    /// 17.8 GiB Metal actually lets the M4 Pro wire.
    #[test]
    fn an_apple_fit_is_bounded_by_the_working_set_metal_reports() {
        let model = Model::named("m");
        let pool = mini(Some(19_069_665_280));
        assert_eq!(pool.machines[0].usable_bytes(), Ok(19_069_665_280));
        let why = fit(&model, 16 * GIB, &pool).unwrap_err();
        assert!(why.contains("17.8 GiB to give"), "{why}");
        let predicted = fit(&model, 14 * GIB, &pool).unwrap();
        assert_eq!(predicted.machines, 1);
        assert!(predicted.per_machine_bytes <= 19_069_665_280);
    }

    /// An executor that predates the reading says nothing of the working set,
    /// and the fit refuses rather than taking a share that overstates a small
    /// Mac.
    #[test]
    fn an_apple_machine_without_a_working_set_is_refused_not_guessed() {
        let why = fit(&Model::named("m"), GIB, &mini(None)).unwrap_err();
        assert!(
            why.starts_with("bgsrv-mac reports no Metal working set")
                && why.contains("update bgsrv-mac's executor"),
            "{why}"
        );
        assert_eq!(mini(None).machines[0].usable_fraction(), Err(why));
    }

    #[test]
    fn an_apple_pool_is_served_natively_within_metal_s_working_set() {
        // oMLX first: on Apple silicon it is the engine unless it cannot
        // serve the model (tenet 1480).
        assert_eq!(
            ids(&studio()),
            vec!["omlx-metal", "llamacpp-metal", "mlxlm-metal"]
        );
        assert_eq!(
            template("llamacpp-cuda").serves(&studio()).unwrap_err(),
            "template llamacpp-cuda runs on nvidia (cuda), and the pool's accelerator is apple"
        );
        assert_eq!(
            template("vllm-ngc").reads(WeightFormat::Mlx).unwrap_err(),
            "template vllm-ngc reads safetensors weights, and the source is mlx"
        );
        template("mlxlm-metal").reads(WeightFormat::Mlx).unwrap();
    }

    /// Tenet 1363 on unified memory: the embedder's need is what it loads,
    /// a few GiB of a 256 GiB machine, never a share of it.
    #[test]
    fn the_embedder_on_a_mac_is_native_llama_cpp_needing_only_what_it_loads() {
        let own = repo!("Qwen--Qwen3-Embedding-4B");
        let gguf = repo!("Qwen--Qwen3-Embedding-4B-GGUF", no_config);
        let model = model_of(&own);
        let files = files(&model, &[own, gguf]);
        let q8 = files.source("Qwen/Qwen3-Embedding-4B-GGUF@q8_0").unwrap();
        let predicted = fit(&model, q8.bytes(), &studio()).unwrap();
        assert_eq!(predicted.machines, 1);
        let metal = template("llamacpp-metal");
        metal.reads(q8.format).unwrap();
        let profile = starting_profile(metal, q8, &model, &studio(), &predicted, None).unwrap();
        assert_eq!(profile.problems(), vec![]);
        let Some(MemoryPerMachine::Unified { system }) = profile.requirements.memory else {
            panic!("{:?}", profile.requirements.memory)
        };
        assert!(system.0 < 16 * GIB, "{} bytes", system.0);
        assert_eq!(
            predict_need(
                &unstated(profile.clone()),
                Some(&model),
                EnginePins::embedded()
            )
            .unwrap()
            .bytes_on(Some(256 * GIB)),
            Some(system.0),
            "the need placement predicts is the one generation states"
        );

        let deployment = crate::deployment::Deployment {
            id: "embed".into(),
            source: Default::default(),
            profile: profile.id.clone(),
            machines: vec!["studio".into()],
            head: "studio".into(),
            api_port: 8090,
            api_path: "/v1".into(),
            health_path: "/v1/models".into(),
            standby: false,
        };
        let start = crate::render::render(
            &profile,
            &deployment,
            &[crate::render::MachineAt {
                name: "studio".into(),
                address: None,
                listen: Some("10.20.20.60".into()),
                link: None,
            }],
        )
        .unwrap()
        .start;
        assert!(start.contains(&format!(
            "\"$art\"/'{}' '-m' \"$hf\"'/hub/models--Qwen--Qwen3-Embedding-4B-GGUF/snapshots/",
            metal.command[0]
        )));
        assert!(start.contains(metal.artifact.as_ref().unwrap().sha256.as_str()));
    }

    #[test]
    fn qwen36_on_a_mac_runs_mlx_s_4bit_as_text_in_text_out() {
        let base = repo!("Qwen--Qwen3.6-35B-A3B");
        let mlx = repo!("mlx-community--Qwen3.6-35B-A3B-4bit");
        let model = model_of(&base);
        let files = files(&model, &[mlx]);
        let source = files
            .source("mlx-community/Qwen3.6-35B-A3B-4bit@4bit")
            .unwrap();
        assert_eq!(source.format, WeightFormat::Mlx);
        let predicted = fit(&model, source.bytes(), &studio()).unwrap();
        let profile = starting_profile(
            template("mlxlm-metal"),
            source,
            &model,
            &studio(),
            &predicted,
            None,
        )
        .unwrap();
        assert_eq!(profile.problems(), vec![]);
        assert_eq!(profile.quantization.as_deref(), Some("4bit"));
        assert!(
            !profile.model.config_files.is_empty(),
            "MLX reads its config and tokenizer beside the weights"
        );
        assert_eq!(
            profile.modalities.unwrap().input,
            vec![Modality::Text],
            "mlx_lm.server takes no images"
        );
        let PredictedNeed::Sized {
            kv: Some((tokens, _)),
            ..
        } = predict_need(
            &unstated(
                starting_profile(
                    template("mlxlm-metal"),
                    source,
                    &model,
                    &studio(),
                    &predicted,
                    None,
                )
                .unwrap(),
            ),
            Some(&model),
            EnginePins::embedded(),
        )
        .unwrap()
        else {
            panic!("an MLX profile is sized");
        };
        assert_eq!(Some(tokens), model.facts.context, "its trained context");
    }

    /// Also the Engram split: a shard holding only lookup tables, as the first
    /// two of every DeepSeek V4.1 oQ build do, is mapped from disk and left
    /// out of the fit, yet still pinned for oMLX to read.
    #[test]
    fn an_omlx_starting_profile_serves_the_repository_s_own_name() {
        let base = repo!("Qwen--Qwen3.6-35B-A3B");
        let mut mlx = repo!("mlx-community--Qwen3.6-35B-A3B-4bit");
        mlx.lookup_tables = hf::lookup_table_shards(
            r#"{"weight_map": {
                "language_model.layers.1.engram.embed.weight": "model-00001-of-00004.safetensors",
                "language_model.layers.1.engram.embed.scales": "model-00001-of-00004.safetensors",
                "language_model.layers.14.engram.embed.weight": "model-00002-of-00004.safetensors",
                "language_model.layers.14.mlp.gate.weight": "model-00002-of-00004.safetensors"
            }}"#,
        )
        .unwrap();
        assert_eq!(
            mlx.lookup_tables.iter().collect::<Vec<_>>(),
            ["model-00001-of-00004.safetensors"],
            "a shard mixing a table with layer weights stays resident"
        );
        let model = model_of(&base);
        let files = files(&model, &[mlx]);
        let source = files
            .source("mlx-community/Qwen3.6-35B-A3B-4bit@4bit")
            .unwrap();
        assert_eq!(source.mapped_bytes(), 5_288_196_018);
        assert_eq!(source.resident_bytes(), source.bytes() - 5_288_196_018);
        let predicted = fit(&model, source.resident_bytes(), &studio()).unwrap();
        // DeepSeek V4.1 Flash oQ2e-mtp at 411a8514: 291.8 GiB on disk of which
        // 114.4 GiB is Engram, refused whole and fitting resident, beside the
        // ~178 GiB oMLX was measured holding.
        let (whole, engram) = (313_268_000_000_u64, 122_884_000_000_u64);
        fit(&model, whole, &studio()).unwrap_err();
        let deepseek = fit(&model, whole - engram, &studio()).unwrap();
        assert!(deepseek.per_machine_bytes < 189 * GIB, "{deepseek:?}");
        let profile = starting_profile(
            template("omlx-metal"),
            source,
            &model,
            &studio(),
            &predicted,
            None,
        )
        .unwrap();
        assert_eq!(profile.problems(), vec![]);
        assert_eq!(profile.served_name, "Qwen3.6-35B-A3B");
        assert!(!profile.model.config_files.is_empty());
        assert_eq!(profile.model.weights.len(), 4, "the mapped shard is pinned");
    }

    #[test]
    fn a_native_projector_is_read_from_the_machine_s_own_cache() {
        let base = repo!("Qwen--Qwen3.6-35B-A3B");
        let gguf = repo!("ggml-org--Qwen3.6-35B-A3B-GGUF", no_config);
        let model = model_of(&base);
        let files = files(&model, &[gguf]);
        let q8 = files
            .sources
            .iter()
            .find(|source| source.quantization == "q8_0")
            .unwrap();
        let predicted = fit(&model, q8.bytes(), &studio()).unwrap();
        let profile = starting_profile(
            template("llamacpp-metal"),
            q8,
            &model,
            &studio(),
            &predicted,
            files.projector_for(q8),
        )
        .unwrap();
        assert_eq!(profile.problems(), vec![]);
        let mmproj = args(&profile)
            .windows(2)
            .find(|w| w[0] == "--mmproj")
            .map(|w| w[1].clone())
            .unwrap();
        assert!(
            mmproj.starts_with("{cache}/hub/models--ggml-org--Qwen3.6-35B-A3B-GGUF/snapshots/"),
            "{mmproj}"
        );
    }

    /// oMLX serves images and embeddings on Apple, so no Apple template's
    /// notes may hand either to llama.cpp, and oMLX's own notes say it
    /// serves them.
    #[test]
    fn no_apple_template_note_gives_images_or_embeddings_to_llama_cpp() {
        let apple: Vec<&Template> = EnginePins::embedded()
            .templates()
            .iter()
            .filter(|t| t.family == AcceleratorFamily::Apple)
            .collect();
        assert_eq!(apple.len(), 3);
        for template in &apple {
            let notes = template.notes.as_deref().unwrap_or_default();
            for sentence in notes.split(". ") {
                let sentence = sentence.to_lowercase();
                assert!(
                    !(sentence.contains("llama.cpp")
                        && (sentence.contains("image") || sentence.contains("embedding"))),
                    "{}'s notes give images or embeddings to llama.cpp: {sentence}",
                    template.id
                );
            }
            assert!(notes.contains("tenet 1480"), "{}: {notes}", template.id);
        }
        let omlx = template("omlx-metal").notes.as_deref().unwrap();
        for serves in [
            "image input",
            "/v1/embeddings",
            "/v1/rerank",
            "/v1/systemone",
        ] {
            assert!(omlx.contains(serves), "oMLX's notes omit {serves}");
        }
    }

    fn ids(pool: &PoolHw) -> Vec<&'static str> {
        templates_for(EnginePins::embedded().templates(), pool)
            .unwrap()
            .iter()
            .map(|t| t.id.as_str())
            .collect()
    }

    #[test]
    fn a_pool_is_served_only_by_templates_for_its_accelerator_and_cpu() {
        assert_eq!(
            ids(&halo()),
            vec!["llamacpp-vulkan", "llamacpp-rocm", "vllm-rocm"]
        );
        assert_eq!(ids(&bbs()), vec!["vllm-openai", "llamacpp-cuda"]);
        assert_eq!(
            ids(&sparks()),
            vec!["vllm-ngc", "llamacpp-cuda"],
            "the x86_64 images are not offered to aarch64 machines"
        );

        let why = template("llamacpp-cuda").serves(&halo()).unwrap_err();
        assert_eq!(
            why,
            "template llamacpp-cuda runs on nvidia (cuda), and the pool's accelerator is amd"
        );
        let why = template("vllm-openai").serves(&sparks()).unwrap_err();
        assert_eq!(
            why,
            "template vllm-openai's image is built for x86_64 only, and bginf-sp1 is aarch64"
        );
    }

    #[test]
    fn a_pool_without_one_known_accelerator_is_refused_naming_why() {
        let mixed = PoolHw {
            machines: vec![spark("bginf-sp1"), halo().machines[0].clone()],
            linked: true,
        };
        let why = mixed.accelerator().unwrap_err();
        assert_eq!(
            templates_for(EnginePins::embedded().templates(), &mixed).unwrap_err(),
            why
        );
        assert_eq!(template("llamacpp-rocm").serves(&mixed).unwrap_err(), why);
        assert_eq!(fit(&Model::named("m"), GIB, &mixed).unwrap_err(), why);

        let empty = PoolHw {
            machines: vec![],
            linked: false,
        };
        assert!(empty
            .accelerator()
            .unwrap_err()
            .contains("its accelerator is unknown"));
    }

    /// The live case: the embedder bginf-halo serves today by hand, generated
    /// from the ROCm template and rendered as its head would run it.
    #[test]
    fn the_embedder_on_halo_starts_with_rocm_s_devices_and_no_nvidia_flags() {
        let own = repo!("Qwen--Qwen3-Embedding-4B");
        let gguf = repo!("Qwen--Qwen3-Embedding-4B-GGUF", no_config);
        let model = model_of(&own);
        let files = files(&model, &[own, gguf]);
        let q8 = files.source("Qwen/Qwen3-Embedding-4B-GGUF@q8_0").unwrap();
        let predicted = fit(&model, q8.bytes(), &halo()).unwrap();
        let rocm = template("llamacpp-rocm");
        rocm.serves(&halo()).unwrap();
        let profile = starting_profile(rocm, q8, &model, &halo(), &predicted, None).unwrap();
        assert_eq!(profile.problems(), vec![]);
        assert!(
            matches!(
                profile.requirements.memory,
                Some(MemoryPerMachine::Unified { system }) if system.0 > predicted.weight_bytes
            ),
            "the same arithmetic as CUDA, typed unified: {:?}",
            profile.requirements.memory
        );

        let deployment = crate::deployment::Deployment {
            id: "embed".into(),
            source: Default::default(),
            profile: profile.id.clone(),
            machines: vec!["fedora".into()],
            head: "fedora".into(),
            api_port: 8090,
            api_path: "/v1".into(),
            health_path: "/health".into(),
            standby: false,
        };
        let start = crate::render::render(
            &profile,
            &deployment,
            &[crate::render::MachineAt {
                name: "fedora".into(),
                address: None,
                listen: Some("10.20.20.43".into()),
                link: None,
            }],
        )
        .unwrap()
        .start;
        assert!(
            start.contains("--device /dev/dri --device /dev/kfd --security-opt seccomp=unconfined"),
            "{start}"
        );
        assert!(start
            .contains("if [ \"$rt\" = docker ]; then gpu=(--group-add video); else gpu=(); fi"));
        assert!(start.contains("--group-add keep-groups"), "podman's own");
        assert!(!start.contains("--gpus") && !start.contains("nvidia.com"));
        assert!(start.contains(&format!("'{}'", rocm.image.as_deref().unwrap())));
        assert!(
            start.contains("'--host' '10.20.20.43'")
                && start.contains("'http://10.20.20.43:8090/health'"),
            "it listens, and is polled, on its machine's address: {start}"
        );
        assert!(!start.contains(crate::render::EVERY_INTERFACE));
    }

    /// Every template's server listens on `{host}`, the machine's own
    /// address, and none on every interface.
    #[test]
    fn every_template_listens_on_its_machine_s_address() {
        for base in base_templates() {
            let words = base.command.as_ref().or(base.args.as_ref()).unwrap();
            let host = words.iter().position(|word| word == "--host");
            assert_eq!(
                host.and_then(|at| words.get(at + 1)).map(String::as_str),
                Some("{host}"),
                "template {}: {words:?}",
                base.id
            );
            assert!(
                !words
                    .iter()
                    .any(|word| word.contains(crate::render::EVERY_INTERFACE)),
                "template {}: {words:?}",
                base.id
            );
        }
    }

    #[test]
    fn deepseek_spans_both_sparks_and_does_not_fit_a_4090() {
        let repo = repo!("deepseek-ai--DeepSeek-V4-Flash-Vision-Exp");
        let model = model_of(&repo);
        let files = files(&model, &[repo]);
        let source = &files.sources[0];
        assert_eq!(source.quantization, "fp8");

        let predicted = fit(&model, source.bytes(), &sparks()).unwrap();
        assert_eq!(predicted.machines, 2);
        assert_eq!(predicted.kv_tokens, None, "compressed attention");
        assert_eq!(predicted.context, 1_048_576, "verification clamps it");

        let profile = starting_profile(
            template("vllm-ngc"),
            source,
            &model,
            &sparks(),
            &predicted,
            None,
        )
        .unwrap();
        assert_eq!(profile.problems(), vec![]);
        let Engine::Container(container) = &profile.engine else {
            unreachable!()
        };
        assert_eq!(container.ranks.len(), 2);
        assert!(container.args[0].contains("--node-rank \"$NODE_RANK\" --master-addr {head.link}"));
        assert_eq!(profile.requirements.interconnect, Some(Interconnect::Rdma));
        assert!(matches!(
            profile.requirements.memory,
            Some(MemoryPerMachine::Unified { .. })
        ));

        fit(&model, source.bytes(), &bbs()).unwrap_err();
    }

    #[test]
    fn the_embedder_fits_bbs_halo_and_a_spark() {
        let own = repo!("Qwen--Qwen3-Embedding-4B");
        let gguf = repo!("Qwen--Qwen3-Embedding-4B-GGUF", no_config);
        let model = model_of(&own);
        let files = files(&model, &[own, gguf]);

        let bf16 = files.source("Qwen/Qwen3-Embedding-4B@bf16").unwrap();
        fit(&model, bf16.bytes(), &bbs()).unwrap();

        let q8 = files.source("Qwen/Qwen3-Embedding-4B-GGUF@q8_0").unwrap();
        let predicted = fit(&model, q8.bytes(), &halo()).unwrap();
        assert_eq!(predicted.context, 40_960);
        let llama = starting_profile(
            template("llamacpp-vulkan"),
            q8,
            &model,
            &halo(),
            &predicted,
            None,
        )
        .unwrap();
        assert_eq!(llama.problems(), vec![]);
        assert_eq!(
            llama.origin,
            ProfileOrigin::Generated {
                run: None,
                model_revision: model.revision.clone().unwrap(),
                starting_template: Some("llamacpp-vulkan".into()),
                sources: vec![],
                answers: vec![],
            }
        );

        let one_spark = PoolHw {
            machines: vec![spark("bginf-sp1")],
            linked: false,
        };
        assert_eq!(fit(&model, bf16.bytes(), &one_spark).unwrap().machines, 1);
    }

    #[test]
    fn the_qwen36_gguf_is_sized_by_its_real_weights_and_wires_its_projector() {
        let base = repo!("Qwen--Qwen3.6-35B-A3B");
        let gguf = repo!("ggml-org--Qwen3.6-35B-A3B-GGUF", no_config);
        let model = model_of(&base);
        let files = files(&model, &[gguf]);
        let bf16 = files.source("ggml-org/Qwen3.6-35B-A3B-GGUF@bf16").unwrap();
        let q4 = files
            .source("ggml-org/Qwen3.6-35B-A3B-GGUF@q4_k_m")
            .unwrap();

        for source in [bf16, q4] {
            fit(&model, source.bytes(), &bbs()).unwrap_err();
        }

        let one_spark = PoolHw {
            machines: vec![spark("bginf-sp1")],
            linked: false,
        };
        let predicted = fit(&model, bf16.bytes(), &one_spark).unwrap();
        assert_eq!(predicted.weight_bytes, 69_376_637_248);
        let projector = files
            .projectors
            .iter()
            .find(|p| p.quantization.as_deref() == Some("bf16"));
        let with = starting_profile(
            template("llamacpp-cuda"),
            bf16,
            &model,
            &one_spark,
            &predicted,
            projector,
        )
        .unwrap();
        assert_eq!(with.problems(), vec![]);
        assert_eq!(with.model.weights.len(), 2);
        assert_eq!(with.model.weights[0].path, "Qwen3.6-35B-A3B-BF16.gguf");
        let mmproj = args(&with)
            .windows(2)
            .find(|w| w[0] == "--mmproj")
            .map(|w| w[1].clone())
            .unwrap();
        assert!(
            mmproj.starts_with("/models/hub/models--ggml-org--Qwen3.6-35B-A3B-GGUF/snapshots/")
                && mmproj.ends_with("/mmproj-Qwen3.6-35B-A3B-BF16.gguf"),
            "{mmproj}"
        );
        assert_eq!(with.modalities, model.facts.modalities);

        let without = starting_profile(
            template("llamacpp-cuda"),
            bf16,
            &model,
            &one_spark,
            &predicted,
            None,
        )
        .unwrap();
        assert_eq!(
            without.modalities.unwrap().input,
            vec![Modality::Text],
            "no projector, no image input"
        );
    }

    #[test]
    fn the_context_is_clamped_to_the_kv_cache_left_over() {
        let own = repo!("Qwen--Qwen3-Embedding-4B");
        let mut model = model_of(&own);
        model.facts.context = Some(10_000_000);
        let bytes = files(&model, &[own]).sources[0].bytes();
        let card = |gib_of_vram: u64| PoolHw {
            machines: vec![MachineHw {
                memory: HwMemory::Discrete {
                    vram: gib_of_vram * GIB,
                },
                ..bbs().machines[0].clone()
            }],
            linked: false,
        };
        let predicted = fit(&model, bytes, &card(16)).unwrap();
        let kv = predicted.kv_tokens.unwrap();
        assert!(
            predicted.context <= kv && kv - predicted.context < 1024,
            "{predicted:?}"
        );
        assert_eq!(predicted.context % 1024, 0);

        fit(&model, bytes, &card(11)).unwrap_err();
    }

    /// A generated profile with its stated memory taken away.
    fn unstated(mut profile: InferenceProfile) -> InferenceProfile {
        profile.requirements.memory = None;
        profile
    }

    fn command(start: &str, description: Option<&str>) -> InferenceProfile {
        let mut profile = crate::fixture::command_profile("hand-written", 1);
        profile.engine = Engine::Command {
            start: start.into(),
            stop: None,
            description: description.map(str::to_string),
        };
        profile
    }

    #[test]
    fn vllm_needs_its_memory_share_of_each_machine_as_generation_states_it() {
        let repo = repo!("deepseek-ai--DeepSeek-V4-Flash-Vision-Exp");
        let model = model_of(&repo);
        let files = files(&model, &[repo]);
        let source = &files.sources[0];
        let predicted = fit(&model, source.bytes(), &sparks()).unwrap();
        let profile = starting_profile(
            template("vllm-ngc"),
            source,
            &model,
            &sparks(),
            &predicted,
            None,
        )
        .unwrap();
        let stated = match profile.requirements.memory {
            Some(MemoryPerMachine::Unified { system }) => system.0,
            ref other => panic!("{other:?}"),
        };
        let need = predict_need(
            &unstated(profile.clone()),
            Some(&model),
            EnginePins::embedded(),
        )
        .unwrap();
        let PredictedNeed::Share {
            engine,
            flag,
            fraction,
            defaulted,
        } = &need
        else {
            panic!("{need:?}");
        };
        assert_eq!(
            (*engine, *flag, defaulted),
            ("vLLM", "--gpu-memory-utilization", &None)
        );
        assert_eq!(
            format!("{fraction:.2}"),
            format!("{:.2}", sparks().machines[0].usable_fraction().unwrap())
        );
        assert_eq!(
            need.bytes_on(Some(128 * GIB)),
            Some(stated),
            "the same share generation states"
        );
        assert_eq!(need.bytes_on(None), None, "a share of nothing reported");

        // Without the flag, vLLM's default is its release's: read from the
        // image's tag, else the tag of the pin whose image it is.
        let mut file = crate::engine_pins::EnginePinFile::from(EnginePins::embedded().clone());
        let pinned = format!("docker.io/vllm/vllm-openai@sha256:{}", "a".repeat(64));
        let openai = file.engines.get_mut("vllm-openai").unwrap();
        openai.image = Some(pinned.clone());
        openai.tag = Some("v0.32.0".into());
        let pins = EnginePins::try_from(file).unwrap();
        let defaulted = |image: &str, extra: &[&str]| {
            let mut profile = unstated(profile.clone());
            let Engine::Container(container) = &mut profile.engine else {
                panic!("a container");
            };
            container.image = image.into();
            container.entrypoint = Some(Vec::new());
            container.args = ["vllm", "serve", "{model}"]
                .iter()
                .chain(extra)
                .map(|word| word.to_string())
                .collect();
            let need = predict_need(&profile, Some(&model), &pins).unwrap();
            let PredictedNeed::Share {
                fraction,
                defaulted: Some(_),
                ..
            } = need
            else {
                panic!("{need:?}");
            };
            (fraction, need.describe())
        };
        let (fraction, why) = defaulted("docker.io/vllm/vllm-openai:v0.34.0", &[]);
        assert_eq!(fraction, 1.0, "{why}");
        assert!(why.contains("vLLM 0.34's default"), "{why}");
        let (fraction, why) = defaulted(
            &format!(
                "docker.io/vllm/vllm-openai:v0.34.1@sha256:{}",
                "b".repeat(64)
            ),
            &["--no-enable-extensible-kv-cache"],
        );
        assert_eq!(fraction, 0.92, "{why}");
        assert_eq!(defaulted(&pinned, &[]).0, 0.90, "v0.32.0, by its pin");
        assert_eq!(
            defaulted("docker.io/vllm/vllm-openai-rocm:v0.33.0-rocm100", &[]).0,
            0.90
        );
        // NGC's `26.05.post1-py3` is NVIDIA's release, not vLLM's.
        let (fraction, why) = defaulted(template("vllm-ngc").image.as_deref().unwrap(), &[]);
        assert_eq!(fraction, 1.0, "{why}");
        assert!(why.contains("does not show which vLLM release"), "{why}");
    }

    #[test]
    fn llama_cpp_needs_its_weights_with_overhead_its_kv_and_the_reserve() {
        let own = repo!("Qwen--Qwen3-Embedding-4B");
        let gguf = repo!("Qwen--Qwen3-Embedding-4B-GGUF", no_config);
        let model = model_of(&own);
        let files = files(&model, &[own, gguf]);
        let q8 = files.source("Qwen/Qwen3-Embedding-4B-GGUF@q8_0").unwrap();
        let predicted = fit(&model, q8.bytes(), &bbs()).unwrap();
        let profile = starting_profile(
            template("llamacpp-cuda"),
            q8,
            &model,
            &bbs(),
            &predicted,
            None,
        )
        .unwrap();
        let stated = profile.requirements.memory;
        let PredictedNeed::Sized {
            bytes,
            weight_bytes,
            kv: Some((tokens, kv_bytes)),
            ..
        } = predict_need(&unstated(profile), Some(&model), EnginePins::embedded()).unwrap()
        else {
            panic!("a llama.cpp profile is sized");
        };
        assert_eq!(weight_bytes, predicted.weight_bytes);
        assert_eq!(tokens, predicted.context, "its -c");
        assert_eq!(
            bytes,
            (weight_bytes as f64 * WEIGHT_OVERHEAD) as u64 + kv_bytes + RESERVE_BYTES
        );
        assert_eq!(
            stated,
            Some(MemoryPerMachine::Discrete {
                vram: VramBytes(bytes),
                host: SystemRamBytes(0)
            }),
            "the same arithmetic generation states"
        );
    }

    /// `qwen3-embed-4b` as adopted from bginf: a raw start line running the
    /// llama.cpp image, no weight sizes, its model registered.
    #[test]
    fn a_command_is_read_for_its_engine_and_sized_from_its_model_s_parameters() {
        let own = repo!("Qwen--Qwen3-Embedding-4B");
        let model = model_of(&own);
        let mut profile = command(
            "M=/home/dev/models/qwen3-embedding-4b; podman run -d --name bginf-embed -v $M:/models:ro ghcr.io/ggml-org/llama.cpp@sha256:afdc -m /models/Qwen3-Embedding-4B-Q8_0.gguf --embedding --pooling last -c 32768 -b 8192 --parallel 4 -ngl 99",
            Some("llama.cpp server-vulkan, 4 slots x 8k ctx"),
        );
        profile.quantization = Some("q8_0".into());
        let PredictedNeed::Sized {
            bytes,
            weight_bytes,
            weights_from,
            kv: Some((tokens, kv_bytes)),
            ..
        } = predict_need(&profile, Some(&model), EnginePins::embedded()).unwrap()
        else {
            panic!("sized from its parameters");
        };
        let parameters = model.facts.parameters.unwrap();
        assert_eq!(weight_bytes, parameters, "8 bits a parameter");
        assert_eq!(weights_from, "4.0B parameters at q8_0");
        assert_eq!(tokens, 32_768, "the context its four slots share");
        assert_eq!(kv_bytes, 32_768 * kv_bytes_per_token(&model, 1).unwrap());
        assert_eq!(
            bytes,
            (weight_bytes as f64 * WEIGHT_OVERHEAD) as u64 + kv_bytes + RESERVE_BYTES
        );

        // `bash -c '...'` is no context size: the model's trained one is.
        let wrapped = command("bash -c 'llama-server -m /models/x.gguf'", None);
        let PredictedNeed::Sized { kv, .. } = predict_need(
            &InferenceProfile {
                quantization: Some("q8_0".into()),
                ..wrapped
            },
            Some(&model),
            EnginePins::embedded(),
        )
        .unwrap() else {
            panic!("sized");
        };
        assert_eq!(kv.map(|(tokens, _)| tokens), model.facts.context);
    }

    /// `qwen36-fast` and `dsv4f-tp2` as adopted: a script whose engine only
    /// the description names, so vLLM's default share is the need, and with
    /// its release unknown (NGC's tag numbers NVIDIA's), 0.34's whole device.
    #[test]
    fn an_opaque_script_described_as_vllm_needs_vllm_s_default_share() {
        let pins = EnginePins::embedded();
        let default_of =
            |profile: &InferenceProfile| match predict_need(profile, None, pins).unwrap() {
                PredictedNeed::Share {
                    engine: "vLLM",
                    flag: "--gpu-memory-utilization",
                    fraction,
                    defaulted: Some(_),
                } => fraction,
                other => panic!("{other:?}"),
            };
        let profile = command(
            "cd /home/dev && ./serve-qwen36.sh",
            Some("vllm (nvcr.io/nvidia/vllm:26.05.post1-py3, marlin moe, 128k ctx, util 0.45)"),
        );
        assert_eq!(default_of(&profile), VLLM_SHARE_EXTENSIBLE_KV);
        // A start line naming vLLM's image by its release tag.
        let tagged = command(
            "podman run -d docker.io/vllm/vllm-openai:v0.32.0 --model x",
            None,
        );
        assert_eq!(default_of(&tagged), VLLM_SHARE_BEFORE_EXTENSIBLE_KV);

        let sglang = command(
            "python -m sglang.launch_server --mem-fraction-static=0.7",
            None,
        );
        assert_eq!(
            predict_need(&sglang, None, pins)
                .unwrap()
                .bytes_on(Some(100 * GIB)),
            Some(70 * GIB)
        );
    }

    #[test]
    fn a_profile_showing_neither_a_share_nor_a_weight_size_is_refused_naming_why() {
        let pins = EnginePins::embedded();
        predict_need(&command("./start.sh", None), None, pins).unwrap_err();
        // A model with no parameter count sizes nothing either.
        assert!(
            predict_need(&command("./start.sh", None), Some(&Model::named("m")), pins).is_err()
        );
    }
}
