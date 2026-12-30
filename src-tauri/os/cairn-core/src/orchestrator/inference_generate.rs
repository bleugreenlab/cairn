use std::collections::BTreeMap;

use cairn_common::executor_protocol::{
    model_gpus, ExecutorHealthSnapshot, GpuDevice, GpuMemory, GpuVendor, MachineMemory,
};
use cairn_common::wire_vocabulary::MeasurementReading;
use cairn_inference::fit::{self, Arch, HwMemory, MachineHw, PoolHw, Predicted};
use cairn_inference::hf::{self, RepoFiles};
use cairn_inference::{
    AcceleratorFamily, Addresses, CitedSource, Engine, InferenceProfile, InferenceProfileId,
    Inventory, MachineName, Model, Network, OperatorAnswer, ProfileOrigin, RecordSource,
};
use cairn_models::types::catalog::Modality;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::inference::{load_inventory, Authoring, Removals};
use super::inference_models::{weight_sources, Hub};
use super::Orchestrator;
use cairn_fleet::pools::Pool;

pub mod scope;
use cairn_core_base::storage::{LocalDb, RowExt};

#[doc(hidden)]
pub mod answers;
pub use answers::stamp_operator_answers;
pub use answers::Answerer;

pub mod profile;
pub use profile::{current_draft, open_draft_owner, Draft};

pub mod promotion;

#[doc(hidden)]
pub mod replacement;
#[doc(hidden)]
pub mod settlement;
pub mod summary;
pub mod trial;

pub const RUNNING: &str = "running";

pub fn executor_snapshots(orch: &Orchestrator) -> BTreeMap<String, ExecutorHealthSnapshot> {
    orch.fleet
        .executor_health(cairn_fleet::unix_time_ms())
        .into_iter()
        .map(|snapshot| (snapshot.public_name.clone(), snapshot))
        .collect()
}

pub fn detected_pool(orch: &Orchestrator, key: &str) -> Result<Pool, String> {
    orch.fleet
        .detected_pools()
        .into_iter()
        .find(|pool| pool.key.0 == key)
        .ok_or_else(|| {
            format!("there is no pool {key} now; cairn://inference/pools lists the pools placement detects")
        })
}

pub fn pool_key(machines: &str) -> String {
    let mut names: Vec<&str> = machines
        .split('+')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .collect();
    names.sort_unstable();
    names.dedup();
    names.join("+")
}

pub(crate) fn resolve_pool(orch: &Orchestrator, pool: &str) -> Result<Pool, String> {
    detected_pool(orch, &pool_key(pool))
}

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

pub fn pool_hardware(
    pool: &Pool,
    snapshots: &BTreeMap<String, ExecutorHealthSnapshot>,
    stated: &BTreeMap<String, StatedHardware>,
) -> Result<PoolHw, String> {
    let mut machines = Vec::new();
    let mut problems = Vec::new();
    for member in &pool.members {
        let name = MachineName::from(member.machine.as_str());
        let machine = match stated.get(member.machine.as_str()) {
            Some(stated) => stated.machine(&name),
            None => match snapshots.get(member.machine.as_str()) {
                Some(snapshot) => reported_hardware(&name, snapshot),
                None => Err(format!(
                    "{} is not attached, so its hardware is unknown; attach its executor so it reports its GPU, then try again",
                    member.machine
                )),
            },
        };
        match machine {
            Ok(machine) => machines.push(machine),
            Err(why) => problems.push(why),
        }
    }
    if !problems.is_empty() {
        return Err(problems.join("; "));
    }
    Ok(PoolHw {
        linked: pool.members.len() > 1 && pool.members.iter().all(|m| m.link_address.is_some()),
        machines,
    })
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineFacts {
    pub name: String,
    pub family: AcceleratorFamily,
    pub gpu: String,
    pub memory: &'static str,
    pub memory_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usable_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usable_unknown: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub wired_limit_bytes: Option<u64>,
    pub arch: Arch,
    pub blackwell: bool,
    pub stated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub link_address: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolFacts {
    pub pool: String,
    pub linked: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub link_gbps: Option<u32>,
    pub machines: Vec<MachineFacts>,
}

pub fn pool_facts(
    pool: &Pool,
    hardware: &PoolHw,
    inventory: &Inventory,
    network: &Network,
    stated: &BTreeMap<String, StatedHardware>,
) -> PoolFacts {
    let addresses = Addresses::new(inventory, network);
    PoolFacts {
        pool: pool.key.0.clone(),
        linked: hardware.linked,
        link_gbps: pool.rate_gbps,
        machines: hardware
            .machines
            .iter()
            .map(|machine| {
                let member = pool
                    .members
                    .iter()
                    .find(|member| member.machine == machine.name.as_str());
                MachineFacts {
                    name: machine.name.to_string(),
                    family: machine.family,
                    gpu: machine.gpu.clone(),
                    memory: match machine.memory {
                        HwMemory::Unified { .. } => "unified",
                        HwMemory::Discrete { .. } => "discrete",
                    },
                    memory_bytes: machine.memory_bytes(),
                    usable_bytes: machine.usable_bytes().ok(),
                    usable_unknown: machine.usable_bytes().err(),
                    wired_limit_bytes: machine.wired_limit,
                    arch: machine.arch,
                    blackwell: machine.blackwell(),
                    stated: stated.contains_key(machine.name.as_str()),
                    address: addresses
                        .from_orch(&machine.name)
                        .map(|address| address.to_string()),
                    link_address: member
                        .and_then(|member| member.link_address)
                        .map(|address| address.to_string()),
                }
            })
            .collect(),
    }
}

pub fn hardware_of(
    orch: &Orchestrator,
    pool: &str,
    stated: &BTreeMap<String, StatedHardware>,
) -> Result<(Pool, PoolHw), String> {
    let detected = resolve_pool(orch, pool)?;
    let hardware = pool_hardware(&detected, &executor_snapshots(orch), stated)?;
    Ok((detected, hardware))
}

pub async fn model_files(hub: &dyn Hub, model: &Model) -> Result<(RepoFiles, Vec<String>), String> {
    let (repos, skipped) = weight_sources(hub, model).await?;
    Ok((hf::classify(&repos, model.facts.dtype.as_deref()), skipped))
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct FitAnswer {
    pub source: String,
    pub quantization: String,
    pub resident_bytes: u64,
    #[serde(skip_serializing_if = "is_zero")]
    pub mapped_bytes: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub predicted: Option<Predicted>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub why: Option<String>,
}

pub fn fit_sources(
    model: &Model,
    files: &RepoFiles,
    source: Option<&str>,
    hardware: &PoolHw,
) -> Result<Vec<FitAnswer>, String> {
    let sources: Vec<&hf::WeightSource> = match source {
        Some(key) => vec![files
            .source(key)
            .ok_or_else(|| unknown_source(files, key))?],
        None => files.sources.iter().collect(),
    };
    Ok(sources
        .into_iter()
        .map(|source| {
            let fits = fit::fit(model, source.resident_bytes(), hardware);
            FitAnswer {
                source: source.key.clone(),
                quantization: source.quantization.clone(),
                resident_bytes: source.resident_bytes(),
                mapped_bytes: source.mapped_bytes(),
                why: fits.as_ref().err().cloned(),
                predicted: fits.ok(),
            }
        })
        .collect())
}

pub fn fit_on(
    orch: &Orchestrator,
    model: &Model,
    files: &RepoFiles,
    pool: &str,
    source: Option<&str>,
    stated: &BTreeMap<String, StatedHardware>,
) -> Result<(Pool, PoolHw, Vec<FitAnswer>), String> {
    let (detected, hardware) = hardware_of(orch, pool, stated)?;
    let fits = fit_sources(model, files, source, &hardware)?;
    Ok((detected, hardware, fits))
}

fn is_zero(bytes: &u64) -> bool {
    *bytes == 0
}

fn unknown_source(files: &RepoFiles, key: &str) -> String {
    format!(
        "the model has no weight source {key}; its sources are {}",
        files
            .sources
            .iter()
            .map(|source| source.key.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    )
}

fn needs_projector(model: &Model) -> bool {
    model.facts.modalities.as_ref().is_some_and(|modalities| {
        modalities
            .input
            .iter()
            .any(|m| matches!(m, Modality::Image | Modality::Audio))
    })
}

pub fn starting_profile(
    template: &str,
    model: &Model,
    files: &RepoFiles,
    source: &str,
    projector: Option<&str>,
    hardware: &PoolHw,
) -> Result<InferenceProfile, String> {
    let pins = super::inference_pins::current();
    let templates = pins.templates();
    let template = templates.iter().find(|t| t.id == template).ok_or_else(|| {
        format!(
            "there is no template {template}; the templates are {}",
            templates
                .iter()
                .map(|t| t.id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )
    })?;
    template.serves(hardware).map_err(|why| {
        match fit::templates_for(templates, hardware).map(|serving| {
            serving
                .iter()
                .map(|t| t.id.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        }) {
            Ok(serving) if !serving.is_empty() => {
                format!("{why}; the templates that serve this pool are {serving}")
            }
            Ok(_) => format!("{why}; no shipped template serves this pool"),
            Err(_) => why,
        }
    })?;
    let source = files
        .source(source)
        .ok_or_else(|| unknown_source(files, source))?;
    template.reads(source.format)?;
    let embeds = model
        .facts
        .verbs
        .as_ref()
        .is_some_and(|verbs| verbs.contains(&cairn_models::types::catalog::VerbKind::Embed));
    if template.server == cairn_inference::Server::MlxLm && embeds {
        return Err(format!(
            "{} embeds, and mlx_lm.server serves no embeddings; on Apple an embedding model runs on oMLX (omlx-metal)",
            model.name
        ));
    }
    let predicted = fit::fit(model, source.resident_bytes(), hardware)?;
    if template.artifact.is_some() && predicted.machines > 1 {
        return Err(format!(
            "{}'s weights need {} machines, and template {} runs natively on one",
            source.key, predicted.machines, template.id
        ));
    }
    let projector = match projector {
        Some(path) => Some(
            files
                .projectors
                .iter()
                .find(|p| p.file.path == path)
                .ok_or_else(|| format!("the model has no projector {path}"))?,
        ),
        None if needs_projector(model) => files.projector_for(source),
        None => None,
    };
    fit::starting_profile(template, source, model, hardware, &predicted, projector)
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationRow {
    pub id: String,
    pub project_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub issue_id: Option<String>,
    pub job_id: String,
    pub mode: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    pub attempts: i64,
    pub draft_revision: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub draft_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verification_id: Option<String>,
    pub cleanup_pending: bool,
    pub node_uri: String,
    pub model: String,
    pub pool: String,
    pub state: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub draft_profile: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub draft_written_at: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_artifact_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_revision: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_surface_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_verification_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub profile_confirmed_at: Option<i64>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub hardware: BTreeMap<String, StatedHardware>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub outcome: Option<Value>,
    pub started_at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<i64>,
}

impl GenerationRow {
    pub fn is_open(&self) -> bool {
        self.state == RUNNING
    }
}

const COLUMNS: &str = "id, project_id, issue_id, job_id, node_uri, model, pool, state, \
     draft_profile, hardware_json, outcome_json, started_at, finished_at, draft_written_at, \
     profile_artifact_id, mode, execution_id, attempts, draft_revision, draft_digest, \
     profile_revision, profile_surface_digest, profile_verification_id, verification_id, \
     cleanup_pending, profile_confirmed_at";

fn generation_of(row: &cairn_db::turso::Row) -> cairn_core_base::storage::DbResult<GenerationRow> {
    Ok(GenerationRow {
        id: row.text(0)?,
        project_id: row.text(1)?,
        issue_id: row.opt_text(2)?,
        job_id: row.text(3)?,
        node_uri: cairn_uri::canonical_home(&row.text(4)?),
        model: row.text(5)?,
        pool: row.text(6)?,
        state: row.text(7)?,
        draft_profile: row.opt_text(8)?,
        hardware: row
            .opt_text(9)?
            .and_then(|json| serde_json::from_str(&json).ok())
            .unwrap_or_default(),
        outcome: row
            .opt_text(10)?
            .and_then(|json| serde_json::from_str(&json).ok()),
        started_at: row.i64(11)?,
        finished_at: row.opt_i64(12)?,
        draft_written_at: row.opt_i64(13)?,
        profile_artifact_id: row.opt_text(14)?,
        mode: row.text(15)?,
        execution_id: row.opt_text(16)?,
        attempts: row.i64(17)?,
        draft_revision: row.i64(18)?,
        draft_digest: row.opt_text(19)?,
        profile_revision: row.opt_i64(20)?,
        profile_surface_digest: row.opt_text(21)?,
        profile_verification_id: row.opt_text(22)?,
        verification_id: row.opt_text(23)?,
        cleanup_pending: row.i64(24)? != 0,
        profile_confirmed_at: row.opt_i64(25)?,
    })
}

#[doc(hidden)]
pub async fn select_generations(
    db: &LocalDb,
    clause: &'static str,
    arg: Option<String>,
) -> Result<Vec<GenerationRow>, String> {
    db.read(move |conn| {
        let arg = arg.clone();
        Box::pin(async move {
            let sql = format!("SELECT {COLUMNS} FROM inference_generations {clause}");
            let mut rows = match arg {
                Some(arg) => conn.query(&sql, (arg.as_str(),)).await?,
                None => conn.query(&sql, ()).await?,
            };
            let mut out = Vec::new();
            while let Some(row) = rows.next().await? {
                out.push(generation_of(&row)?);
            }
            Ok(out)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

pub async fn list_generations(db: &LocalDb) -> Result<Vec<GenerationRow>, String> {
    select_generations(db, "ORDER BY started_at DESC, id DESC", None).await
}

pub async fn get_generation(db: &LocalDb, id: &str) -> Result<Option<GenerationRow>, String> {
    Ok(
        select_generations(db, "WHERE id = ?1", Some(id.to_string()))
            .await?
            .pop(),
    )
}

pub async fn open_generation_for_job(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<GenerationRow>, String> {
    Ok(select_generations(
        db,
        "WHERE job_id = ?1 AND state = 'running'",
        Some(job_id.to_string()),
    )
    .await?
    .pop())
}

pub async fn insert_generation(db: &LocalDb, row: &GenerationRow) -> Result<(), String> {
    let row = row.clone();
    db.write(move |conn| {
        let row = row.clone();
        Box::pin(async move { insert_generation_in(conn, &row).await })
    })
    .await
    .map_err(|error| error.to_string())
}

pub(crate) async fn insert_generation_in(
    conn: &cairn_core_base::storage::TrackedConnection,
    row: &GenerationRow,
) -> cairn_core_base::storage::DbResult<()> {
    let hardware = serde_json::to_string(&row.hardware)
        .map_err(|error| cairn_core_base::storage::DbError::Row(error.to_string()))?;
    let outcome = row.outcome.as_ref().map(Value::to_string);
    conn.execute(
        &format!(
            "INSERT INTO inference_generations ({COLUMNS}) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21, ?22, ?23, ?24, ?25, ?26)"
        ),
        cairn_db::turso::params![
            row.id.as_str(),
            row.project_id.as_str(),
            row.issue_id.as_deref(),
            row.job_id.as_str(),
            row.node_uri.as_str(),
            row.model.as_str(),
            row.pool.as_str(),
            row.state.as_str(),
            row.draft_profile.as_deref(),
            hardware.as_str(),
            outcome.as_deref(),
            row.started_at,
            row.finished_at,
            row.draft_written_at,
            row.profile_artifact_id.as_deref(),
            row.mode.as_str(),
            row.execution_id.as_deref(),
            row.attempts,
            row.draft_revision,
            row.draft_digest.as_deref(),
            row.profile_revision,
            row.profile_surface_digest.as_deref(),
            row.profile_verification_id.as_deref(),
            row.verification_id.as_deref(),
            i64::from(row.cleanup_pending),
            row.profile_confirmed_at
        ],
    )
    .await?;
    Ok(())
}

pub fn runnable_surface(profile: &InferenceProfile) -> Option<Value> {
    let container = match &profile.engine {
        Engine::Container(container) => container,
        Engine::Native(native) => {
            let mut surface = serde_json::json!({
                "schema": 2,
                "engine": "native",
                "weights": profile.model.weights,
                "configFiles": profile.model.config_files,
                "server": native.server,
                "accelerator": profile.requirements.accelerator,
                "artifact": native.artifact,
                "program": native.program,
                "args": native.args,
                "env": native.env,
            });
            if let Some(context) = native.context {
                surface["context"] = serde_json::json!(context);
            }
            if let Some(draft) = &profile.model.draft {
                surface["draft"] = serde_json::json!(draft);
            }
            return Some(surface);
        }
        Engine::Command { .. } => return None,
    };
    Some(serde_json::json!({
        "schema": 2,
        "weights": profile.model.weights,
        "configFiles": profile.model.config_files,
        "server": container.server,
        "accelerator": profile.requirements.accelerator,
        "image": container.image,
        "entrypoint": container.entrypoint,
        "args": container.args,
        "env": container.env,
        "mounts": container.mounts,
        "host": container.host,
        "files": container.files,
        "ranks": container.ranks,
    }))
}

pub fn surface_digest(surface: &Value) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(surface.to_string().as_bytes()))
}

pub fn preflight(
    inventory: &Inventory,
    network: &Network,
    model: &str,
    pool: &Pool,
    hardware: Result<PoolHw, String>,
) -> Result<PoolHw, String> {
    if !inventory.models.contains_key(model) {
        return Err(format!(
            "model {model} is not registered; append it to cairn://inference/models first"
        ));
    }
    let hardware = hardware?;
    let machines: Vec<MachineName> = pool.machines().map(MachineName::from).collect();
    if let Some(problem) = machines
        .first()
        .and_then(|head| Addresses::new(inventory, network).unreachable(head, &machines))
    {
        return Err(format!(
            "no profile generated for pool {} could be verified: {problem}",
            pool.key
        ));
    }
    Ok(hardware)
}

#[doc(hidden)]
pub mod launch;
pub(crate) use launch::admit_launch;

#[doc(hidden)]
pub mod lifecycle;
pub use launch::{
    issue_uri, launch, reconcile_starting, LaunchedGeneration, LAUNCH_FAILED, RECIPE, STARTING,
};
pub use lifecycle::{
    after_job_ended, after_operator_stop, ended_here, finalize_generation, issue_resolved,
    verification_settled, withdraw_questions, RETIRED_WORKFLOW,
};
pub use lifecycle::{
    cancel, reconcile_generations_on_startup, reconcile_on_startup, record_outcome, CANCELLED,
    FAILED, VERIFIED,
};

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GeneratedWrite {
    profile: Value,
    #[serde(default)]
    sources: Vec<CitedSource>,
    #[serde(default)]
    answers: Vec<OperatorAnswer>,
    #[serde(default)]
    starting_template: Option<String>,
    #[serde(default)]
    rationale: Option<String>,
}

pub async fn write_generated(
    db: &LocalDb,
    caller_home: &str,
    caller_job: &str,
    payload: &Value,
) -> Result<(String, Value), String> {
    let held = super::inference::INVENTORY.lock().await;
    let mut generation = open_generation_for_job(db, caller_job)
        .await?
        .ok_or("only the agent of an open profile generation writes a generated profile; start one from Settings > Inference")?;
    if generation.mode != "agent"
        || generation.node_uri != caller_home
        || generation.execution_id.is_none()
    {
        return Err("only the generation's exact bound node writes its draft".into());
    }
    if let Some(draft) = &generation.draft_profile {
        if super::inference_verify::load_verifications(db)
            .await?
            .iter()
            .any(|row| row.profile == *draft && row.outcome == "running")
        {
            return Err(
                "the draft is held by verification; wait for it to settle before replacing it"
                    .into(),
            );
        }
    }
    let id = generation.id.clone();
    let counted = db
        .write(move |conn| {
            let id = id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "UPDATE inference_generations SET attempts = attempts + 1
                 WHERE id = ?1 AND state = 'running' RETURNING attempts",
                        (id.as_str(),),
                    )
                    .await?;
                rows.next().await?.map(|row| row.i64(0)).transpose()
            })
        })
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("generation {} has ended", generation.id))?;
    generation.attempts = counted;
    write_generated_held(db, caller_home, &generation, payload, &held).await
}

async fn write_generated_held(
    db: &LocalDb,
    caller_home: &str,
    generation: &GenerationRow,
    payload: &Value,
    held: &tokio::sync::MutexGuard<'_, ()>,
) -> Result<(String, Value), String> {
    let write: GeneratedWrite = serde_json::from_value(payload.clone()).map_err(|error| {
        format!(
            "generated is {{profile, sources?, answers?, startingTemplate?, rationale?}}: {error}"
        )
    })?;
    let rationale = summary::rationale(write.rationale.as_deref())?;
    let written: Value = match &write.profile {
        Value::String(yaml) => serde_yaml::from_str(yaml).map_err(|e| e.to_string()),
        other => Ok(other.clone()),
    }
    .map_err(|error| format!("generated.profile is not a profile: {error}"))?;
    if let Some(to) = writable_cache_mount(&written) {
        return Err(format!(
            "a generated profile mounts the Hugging Face cache read-only, and Cairn gives it only the pinned repositories' directories; drop readOnly: false from the mount at {to}"
        ));
    }
    let mut profile: InferenceProfile = serde_json::from_value(written)
        .map_err(|error| format!("generated.profile is not a profile: {error}"))?;
    if profile.model.name != generation.model {
        return Err(format!(
            "this generation is for {}; the profile serves {}",
            generation.model, profile.model.name
        ));
    }
    if profile.requirements.memory.is_none() {
        return Err("a generated profile states requirements.memory from the fit tool".into());
    }
    match &profile.engine {
        Engine::Container(container) => {
            if !container.host.devices.is_empty() {
                return Err(format!(
                    "a generated profile passes no host devices beyond the GPUs ({}); one that needs them is the operator's to write in its editor",
                    container.host.devices.join(", ")
                ));
            }
            if let Some(files) = &container.files {
                return Err(format!(
                    "a generated profile checks out no source repository ({}); one that needs it is the operator's to write in its editor",
                    files.url
                ));
            }
            if container.server == cairn_inference::Server::Vllm
                && container
                    .mounts
                    .iter()
                    .any(|mount| mount.from == cairn_inference::MountSource::HfCache)
                && profile.model.config_files.is_empty()
            {
                return Err("a generated vLLM profile pins its repository's configuration, tokenizer and chat-template files (model.configFiles), as its starting profile does: its container reaches only the pinned files, read-only".into());
            }
        }
        Engine::Native(native) => {
            if native.server.is_mlx() && profile.model.config_files.is_empty() {
                return Err("a generated MLX profile pins its repository's configuration, tokenizer and chat-template files (model.configFiles), as its starting profile does: MLX loads the snapshot directory they are in".into());
            }
        }
        Engine::Command { .. } => {
            return Err(format!(
                "a generated profile runs a digest-pinned container or a hash-pinned native artifact; a {} engine is the operator's to write at cairn://inference",
                profile.engine.kind()
            ))
        }
    }
    let inventory = load_inventory(db).await?;
    let model = inventory
        .models
        .get(&generation.model)
        .ok_or_else(|| format!("model {} is no longer registered", generation.model))?;
    let target = replacement::load(db, &generation.id).await?;
    if let Some(target) = &target {
        if profile.id.as_str() != target.profile_id {
            return Err(format!(
                "this generation replaces profile {}; every candidate must use that exact id",
                target.profile_id
            ));
        }
    }
    let previous = generation.draft_profile.as_deref();
    let replaces_target = previous.is_none() && target.is_some();
    if inventory.profiles.contains_key(&profile.id)
        && previous != Some(profile.id.as_str())
        && !replaces_target
    {
        return Err(format!(
            "profile {} exists already and is not this generation's draft; give the profile another id",
            profile.id
        ));
    }
    profile.source = RecordSource::Cairn;
    profile.origin = ProfileOrigin::Generated {
        run: Some(caller_home.to_string()),
        model_revision: model.revision.clone().unwrap_or_default(),
        starting_template: write.starting_template,
        sources: write.sources,
        answers: write.answers,
    };
    let mut remove = Removals::default();
    if let Some(previous) =
        previous.or_else(|| target.as_ref().map(|target| target.profile_id.as_str()))
    {
        let previous = InferenceProfileId::from(previous);
        if inventory.profiles.contains_key(&previous) {
            remove.deployments = inventory
                .deployments
                .values()
                .filter(|deployment| deployment.profile == previous)
                .map(|deployment| deployment.id.clone())
                .collect();
            if previous != profile.id {
                remove.profiles.push(previous);
            }
        }
    }
    let mut records = Inventory::default();
    records.insert_profile(profile.clone());
    let (changes, wrote) = super::inference::prepare_inventory_write_for_generation(
        db,
        &inventory,
        &Authoring::Patch {
            upsert: Some(records.to_yaml()),
            remove,
        },
        held,
        Some(&generation.id),
    )
    .await?;
    let surface = runnable_surface(&profile).unwrap_or(Value::Null);
    let digest = surface_digest(&surface);
    let full_digest = super::inference_verify::digest(&profile);
    let revision = generation.draft_revision + 1;
    let at = super::inference::now_ms();
    let (generation_id, profile_id, old_revision, attempts) = (
        generation.id.clone(),
        profile.id.to_string(),
        generation.draft_revision,
        generation.attempts,
    );
    let surface_hash = digest.clone();
    db.write(move |conn| {
        let (generation_id, profile_id, full_digest, surface_hash, changes, rationale) = (
            generation_id.clone(), profile_id.clone(), full_digest.clone(), surface_hash.clone(), changes.clone(), rationale.clone(),
        );
        Box::pin(async move {
            let replaces_target = replacement::validate_in(conn, &generation_id, &profile_id).await?;
            let changed = conn.execute(
                "UPDATE inference_generations SET draft_profile = ?2, draft_written_at = ?3,
                 draft_revision = ?4, draft_digest = ?5, profile_artifact_id = NULL,
                 profile_revision = NULL, profile_surface_digest = NULL,
                 profile_verification_id = NULL, profile_confirmed_at = NULL,
                 verification_id = NULL, cleanup_pending = 0
                 WHERE id = ?1 AND state = 'running' AND draft_revision = ?6 AND attempts = ?7",
                cairn_db::turso::params![
                    generation_id.as_str(), profile_id.as_str(), at, revision,
                    full_digest.as_str(), old_revision, attempts,
                ],
            ).await?;
            if changed != 1 {
                return Err(cairn_core_base::storage::DbError::Row("generation changed while writing its draft".into()));
            }
            conn.execute(
                "UPDATE inference_generated_profiles SET active = 0
                 WHERE generation_id = ?1 AND profile_id != ?2",
                (generation_id.as_str(), profile_id.as_str()),
            ).await?;
            let mut owners = conn.query(
                "SELECT generation_id, active FROM inference_generated_profiles WHERE profile_id = ?1",
                (profile_id.as_str(),),
            ).await?;
            let owner = owners.next().await?.map(|row| {
                Ok::<_, cairn_core_base::storage::DbError>((row.text(0)?, row.i64(1)? != 0))
            }).transpose()?;
            drop(owners);
            if let Some((old_generation, active)) = owner.filter(|(owner, _)| owner != &generation_id && !replaces_target) {
                let mut states = conn.query(
                    "SELECT state FROM inference_generations WHERE id = ?1",
                    (old_generation.as_str(),),
                ).await?;
                let terminal = states.next().await?.map(|row| row.text(0)).transpose()?
                    .is_some_and(|state| state != RUNNING && state != STARTING);
                drop(states);
                let mut profiles = conn.query(
                    "SELECT id FROM inference_profiles WHERE id = ?1",
                    (profile_id.as_str(),),
                ).await?;
                let present = profiles.next().await?.is_some();
                drop(profiles);
                let mut claims = conn.query(
                    "SELECT id FROM inference_verifications WHERE profile_id = ?1 AND outcome = 'running' LIMIT 1",
                    (profile_id.as_str(),),
                ).await?;
                let running = claims.next().await?.is_some();
                drop(claims);
                if active || !terminal || present || running {
                    return Err(cairn_core_base::storage::DbError::Row("profile belongs to another generation".into()));
                }
            }
            let owned = conn.execute(
                "INSERT INTO inference_generated_profiles
                 (profile_id, generation_id, revision, profile_digest, surface_digest, promoted_verification_id, active)
                 VALUES (?1, ?2, ?3, ?4, ?5, NULL, 1)
                 ON CONFLICT(profile_id) DO UPDATE SET generation_id = excluded.generation_id,
                 revision = excluded.revision, profile_digest = excluded.profile_digest,
                 surface_digest = excluded.surface_digest, promoted_verification_id = NULL, active = 1",
                cairn_db::turso::params![
                    profile_id, generation_id.as_str(), revision, full_digest, surface_hash,
                ],
            ).await?;
            if owned != 1 {
                return Err(cairn_core_base::storage::DbError::Row("profile belongs to another generation".into()));
            }
            summary::record_rationale_in(conn, &generation_id, revision, rationale.as_deref(), at).await?;
            super::inference::save_rows_in(conn, changes, at, Some(&generation_id)).await
        })
    }).await.map_err(|error| error.to_string())?;
    Ok((
        format!(
            "Wrote profile {id} as generation {generation}'s draft. Verify it now: patch cairn://inference/profiles/{id} {{verify:{{pool:\"{pool}\"}}}}. Once it passes, write cairn:~/profile {{}} and Cairn renders the profile for the operator to confirm.\n{wrote}",
            id = profile.id,
            generation = generation.id,
            pool = generation.pool,
        ),
        serde_json::json!({
            "profile": profile.id.as_str(),
            "generation": generation.id,
            "revision": revision,
            "attempt": generation.attempts,
            "surface": surface,
            "surfaceDigest": digest,
        }),
    ))
}

fn writable_cache_mount(profile: &Value) -> Option<String> {
    profile
        .pointer("/engine/mounts")?
        .as_array()?
        .iter()
        .find(|mount| {
            mount.pointer("/from/kind").and_then(Value::as_str) == Some("hfCache")
                && mount.get("readOnly").and_then(Value::as_bool) == Some(false)
        })
        .map(|mount| {
            mount
                .get("to")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_string()
        })
}

#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationView {
    #[serde(flatten)]
    pub row: GenerationRow,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub issue_uri: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub surface: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub surface_digest: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub draft_summary: Option<summary::DraftSummary>,
}

pub async fn generation_views(orch: &Orchestrator) -> Result<Vec<GenerationView>, String> {
    let mut views = Vec::new();
    for row in list_generations(&orch.db.local).await? {
        views.push(generation_view(orch, row).await);
    }
    Ok(views)
}

pub async fn generation_view(orch: &Orchestrator, row: GenerationRow) -> GenerationView {
    let issue_uri = launch::issue_uri(orch, &row).await;
    let surface = owned_draft_surface(&orch.db.local, &row)
        .await
        .ok()
        .flatten();
    let draft_summary = match &surface {
        Some(_) => summary::stored(&orch.db.local, &row).await,
        None => None,
    };
    GenerationView {
        status: row.state.clone(),
        row,
        issue_uri,
        surface_digest: surface.as_ref().map(surface_digest),
        surface,
        draft_summary,
    }
}

#[doc(hidden)]
pub async fn owned_draft_surface(
    db: &LocalDb,
    generation: &GenerationRow,
) -> Result<Option<Value>, String> {
    let Some(draft) = generation.draft_profile.as_deref() else {
        return Ok(None);
    };
    let _held = super::inference::INVENTORY.lock().await;
    let owner = db
        .query_opt(
            "SELECT generation_id FROM inference_generated_profiles WHERE profile_id = ?1",
            (draft.to_string(),),
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())?;
    if owner.as_deref() != Some(generation.id.as_str()) {
        return Ok(None);
    }
    Ok(load_inventory(db)
        .await?
        .profiles
        .get(&InferenceProfileId::from(draft))
        .and_then(runnable_surface))
}
