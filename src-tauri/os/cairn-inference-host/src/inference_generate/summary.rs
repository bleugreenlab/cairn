use cairn_core::internal::orchestrator::inference_records::GenerationRow;
use cairn_db::turso::params;
use cairn_inference::{
    CitedSource, Engine, InferenceProfile, InferenceProfileId, Inventory, MemoryPerMachine,
    ProfileOrigin,
};
use serde::{Deserialize, Serialize};

use super::PoolFacts;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

pub const RATIONALE_MAX: usize = 300;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineFacts {
    pub kind: String,
    pub server: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    pub pinned: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WeightRepo {
    pub repo: String,
    pub revision: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineMemory {
    pub name: String,
    pub total_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usable_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryFacts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub per_machine_bytes: Option<u64>,
    pub machines_needed: u32,
    pub machines: Vec<MachineMemory>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_total_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DraftSummary {
    pub engine: EngineFacts,
    pub weights: Vec<WeightRepo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantization: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download_bytes: Option<u64>,
    pub memory: MemoryFacts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declared_context: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rationale: Option<String>,
    pub sources: Vec<CitedSource>,
    pub unknown: Vec<String>,
}

pub fn rationale(said: Option<&str>) -> Result<Option<String>, String> {
    let Some(said) = said.map(str::trim).filter(|said| !said.is_empty()) else {
        return Ok(None);
    };
    if said.contains('\n') {
        return Err("generated.rationale is one line".into());
    }
    if said.chars().count() > RATIONALE_MAX {
        return Err(format!(
            "generated.rationale is one line of at most {RATIONALE_MAX} characters"
        ));
    }
    Ok(Some(said.to_string()))
}

fn server_name(server: impl Serialize) -> String {
    serde_json::to_value(server)
        .ok()
        .and_then(|value| value.as_str().map(str::to_string))
        .unwrap_or_else(|| "unknown".to_string())
}

pub fn derive(
    profile: &InferenceProfile,
    rationale: Option<String>,
    pool: Result<&PoolFacts, &str>,
) -> DraftSummary {
    let mut unknown = Vec::new();
    let engine = match &profile.engine {
        Engine::Container(container) => EngineFacts {
            kind: "container".into(),
            server: server_name(container.server),
            version: None,
            pinned: container.image.clone(),
        },
        Engine::Native(native) => EngineFacts {
            kind: "native".into(),
            server: server_name(native.server),
            version: Some(native.artifact.version.clone()),
            pinned: native.artifact.url.clone(),
        },
        Engine::Command { .. } => EngineFacts {
            kind: "command".into(),
            server: "unknown".into(),
            version: None,
            pinned: String::new(),
        },
    };
    let mut weights: Vec<WeightRepo> = Vec::new();
    for file in profile.model.pinned_weights() {
        let repo = WeightRepo {
            repo: file.repo.clone(),
            revision: file.revision.clone(),
        };
        if !weights.contains(&repo) {
            weights.push(repo);
        }
    }
    let sizes: Vec<Option<u64>> = profile
        .model
        .pinned_weights()
        .map(|file| file.size)
        .collect();
    let download_bytes = if sizes.is_empty() {
        unknown.push("download size: the draft pins no weight files".to_string());
        None
    } else if sizes.iter().all(Option::is_some) {
        Some(sizes.iter().flatten().sum())
    } else {
        let missing = sizes.iter().filter(|size| size.is_none()).count();
        unknown.push(format!(
            "download size: {missing} of the {} pinned weight files has no recorded size",
            sizes.len()
        ));
        None
    };
    let (kind, per_machine_bytes) = match profile.requirements.memory {
        Some(MemoryPerMachine::Unified { system }) => (Some("unified".to_string()), Some(system.0)),
        Some(MemoryPerMachine::Discrete { vram, .. }) => {
            (Some("discrete".to_string()), Some(vram.0))
        }
        None => {
            unknown.push("memory needed: the draft declares none".to_string());
            (None, None)
        }
    };
    let (machines, pool_total_bytes) = match pool {
        Ok(pool) => {
            let machines: Vec<MachineMemory> = pool
                .machines
                .iter()
                .map(|machine| MachineMemory {
                    name: machine.name.clone(),
                    total_bytes: machine.memory_bytes,
                    usable_bytes: machine.usable_bytes,
                })
                .collect();
            let total = machines.iter().map(|m| m.total_bytes).sum();
            (machines, Some(total))
        }
        Err(why) => {
            unknown.push(format!("the pool's memory: {why}"));
            (Vec::new(), None)
        }
    };
    let declared_context = cairn_inference::verify::context_of(profile);
    if declared_context.is_none() {
        unknown.push("context: the profile's arguments declare none".to_string());
    }
    let sources = match &profile.origin {
        ProfileOrigin::Generated { sources, .. } => sources.clone(),
        _ => Vec::new(),
    };
    DraftSummary {
        engine,
        weights,
        quantization: profile.quantization.clone(),
        download_bytes,
        memory: MemoryFacts {
            kind,
            per_machine_bytes,
            machines_needed: profile.requirements.machines,
            machines,
            pool_total_bytes,
        },
        declared_context,
        rationale,
        sources,
        unknown,
    }
}

fn gib(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / (1u64 << 30) as f64)
}

pub fn render(summary: &DraftSummary) -> String {
    let mut lines = vec!["In brief (Cairn's reading of the profile as written):".to_string()];
    let engine = &summary.engine;
    lines.push(format!(
        "- engine: {} {}{}",
        engine.kind,
        engine.server,
        engine
            .version
            .as_deref()
            .map(|version| format!(" {version}"))
            .unwrap_or_default()
    ));
    if !summary.weights.is_empty() {
        lines.push(format!(
            "- weights: {}{}",
            summary
                .weights
                .iter()
                .map(|w| w.repo.clone())
                .collect::<Vec<_>>()
                .join(", "),
            summary
                .quantization
                .as_deref()
                .map(|q| format!(", quantization {q}"))
                .unwrap_or_default()
        ));
    }
    lines.push(match summary.download_bytes {
        Some(bytes) => format!(
            "- download: {} planned, the pinned weight files' recorded sizes",
            gib(bytes)
        ),
        None => "- download: unknown".to_string(),
    });
    let memory = &summary.memory;
    let have = if memory.machines.is_empty() {
        "the pool's memory is unknown".to_string()
    } else {
        let each = memory
            .machines
            .iter()
            .map(|m| match m.usable_bytes {
                Some(usable) => {
                    format!("{} {} ({} usable)", m.name, gib(m.total_bytes), gib(usable))
                }
                None => format!("{} {}", m.name, gib(m.total_bytes)),
            })
            .collect::<Vec<_>>()
            .join(", ");
        match memory.pool_total_bytes {
            Some(total) if memory.machines.len() > 1 => format!("{each}; {} in all", gib(total)),
            _ => each,
        }
    };
    lines.push(match memory.per_machine_bytes {
        Some(need) => format!(
            "- memory: {} {} on each of {} machine(s), the profile's estimate; the pool has {have}",
            gib(need),
            memory.kind.as_deref().unwrap_or(""),
            memory.machines_needed
        ),
        None => format!("- memory: unknown; the pool has {have}"),
    });
    lines.push(match summary.declared_context {
        Some(tokens) => format!("- context: {tokens} tokens as the profile's arguments declare it"),
        None => "- context: not declared".to_string(),
    });
    if let Some(rationale) = &summary.rationale {
        lines.push(format!("- the agent's reason, in its words: {rationale}"));
    }
    if !summary.sources.is_empty() {
        lines.push(format!(
            "- sources it cited: {}",
            summary
                .sources
                .iter()
                .map(|s| if s.title.is_empty() {
                    s.url.clone()
                } else {
                    format!("{} ({})", s.title, s.url)
                })
                .collect::<Vec<_>>()
                .join("; ")
        ));
    }
    lines.join("\n")
}

#[doc(hidden)]
pub async fn record_rationale_in(
    conn: &cairn_core_base::storage::TrackedConnection,
    generation: &str,
    revision: i64,
    rationale: Option<&str>,
    at: i64,
) -> cairn_core_base::storage::DbResult<()> {
    conn.execute(
        "INSERT INTO inference_draft_summaries (generation_id, revision, rationale, created_at)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (generation_id, revision) DO NOTHING",
        params![generation, revision, rationale, at],
    )
    .await?;
    Ok(())
}

async fn stored_row(
    db: &LocalDb,
    generation: &str,
    revision: i64,
) -> Result<Option<(Option<String>, Option<DraftSummary>)>, String> {
    db.query_opt(
        "SELECT rationale, summary_json FROM inference_draft_summaries
          WHERE generation_id = ?1 AND revision = ?2",
        params![generation, revision],
        |row| {
            Ok((
                row.opt_text(0)?,
                row.opt_text(1)?
                    .and_then(|json| serde_json::from_str(&json).ok()),
            ))
        },
    )
    .await
    .map_err(|error| format!("inference_draft_summaries: {error}"))
}

pub async fn stored(db: &LocalDb, generation: &GenerationRow) -> Option<DraftSummary> {
    stored_row(db, &generation.id, generation.draft_revision)
        .await
        .ok()
        .flatten()
        .and_then(|(_, summary)| summary)
}

pub async fn snapshot(
    orch: &Orchestrator,
    generation: &GenerationRow,
    inventory: &Inventory,
) -> Result<Option<DraftSummary>, String> {
    let db = &orch.db.local;
    let Some(draft) = generation.draft_profile.as_deref() else {
        return Ok(None);
    };
    let revision = generation.draft_revision;
    let row = stored_row(db, &generation.id, revision).await?;
    if let Some((_, Some(summary))) = &row {
        return Ok(Some(summary.clone()));
    }
    let Some(profile) = inventory.profiles.get(&InferenceProfileId::from(draft)) else {
        return Ok(None);
    };
    let rationale = row.and_then(|(rationale, _)| rationale);
    let pool = super::hardware_of(orch, &generation.pool, &generation.hardware).map(
        |(detected, hardware)| {
            super::pool_facts(
                &detected,
                &hardware,
                inventory,
                &orch.fleet.network(),
                &generation.hardware,
            )
        },
    );
    let summary = derive(
        profile,
        rationale.clone(),
        pool.as_ref().map_err(String::as_str),
    );
    let json = serde_json::to_string(&summary).map_err(|error| error.to_string())?;
    db.execute(
        "INSERT INTO inference_draft_summaries
           (generation_id, revision, rationale, summary_json, created_at)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (generation_id, revision) DO UPDATE
            SET summary_json = COALESCE(inference_draft_summaries.summary_json, excluded.summary_json)",
        params![
            generation.id.as_str(),
            revision,
            rationale,
            json,
            cairn_core::internal::orchestrator::inference::now_ms()
        ],
    )
    .await
    .map_err(|error| format!("inference_draft_summaries: {error}"))?;
    Ok(stored_row(db, &generation.id, revision)
        .await?
        .and_then(|(_, summary)| summary)
        .or(Some(summary)))
}
