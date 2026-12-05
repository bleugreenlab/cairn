//! The plain summary an approval shows beside a draft's runnable surface.
//!
//! The surface and its sha256 are what the operator approves; nothing here
//! changes that. The summary says, in a few lines, what that surface amounts
//! to: the engine and its pinned version, the weights' repositories and
//! quantization, how much a first start downloads, the memory it needs
//! against what each of the pool's machines has, the context the profile
//! declares, and the generating agent's own one-line reason with the sources
//! it cited.
//!
//! Every fact is derived by Cairn from the draft as written, its provenance
//! and the pool's hardware, and says what kind of fact it is: the download is
//! the pinned files' recorded sizes (a plan, not transfer progress), the
//! memory is the profile's declared estimate, the context is what its
//! arguments declare (this approval neither verifies nor enforces it), and the
//! agent's reason is its words, not a checked fact. What is not known is named
//! as unknown, never guessed.
//!
//! A summary is snapshotted once per draft revision
//! (`inference_draft_summaries`), the first time it is needed, so a later
//! change to the pool or the registry cannot change what an approval of that
//! revision showed.

use cairn_db::turso::params;
use cairn_inference::{
    CitedSource, Engine, InferenceProfile, InferenceProfileId, Inventory, MemoryPerMachine,
    ProfileOrigin,
};
use serde::{Deserialize, Serialize};

use super::{GenerationRow, PoolFacts};
use crate::orchestrator::Orchestrator;
use crate::storage::{LocalDb, RowExt};

/// The longest one-line reason a draft carries.
pub const RATIONALE_MAX: usize = 300;

/// The engine a draft runs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EngineFacts {
    /// `container` or `native`.
    pub kind: String,
    pub server: String,
    /// A native artifact's pinned release; a container is pinned by digest.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// The digest-pinned image, or the native artifact's URL.
    pub pinned: String,
}

/// One weight repository at the revision it is pinned to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WeightRepo {
    pub repo: String,
    pub revision: String,
}

/// One machine's memory as the pool's hardware reported it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MachineMemory {
    pub name: String,
    pub total_bytes: u64,
    /// What an engine may take of it, where known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usable_bytes: Option<u64>,
}

/// The memory a draft needs against the pool's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MemoryFacts {
    /// `unified` or `discrete`, as the profile declares it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// What each machine of its gang needs: the profile's declared estimate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub per_machine_bytes: Option<u64>,
    /// How many machines one deployment occupies.
    pub machines_needed: u32,
    /// The pool's machines, each with its own total.
    pub machines: Vec<MachineMemory>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_total_bytes: Option<u64>,
}

/// What an approval shows beside the surface it approves.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalSummary {
    pub engine: EngineFacts,
    pub weights: Vec<WeightRepo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quantization: Option<String>,
    /// What a first start downloads, planned from the pinned files' recorded
    /// sizes; not observed transfer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub download_bytes: Option<u64>,
    pub memory: MemoryFacts,
    /// The context the profile's arguments declare; not verified or enforced
    /// by approving it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub declared_context: Option<u64>,
    /// The generating agent's one-line reason, in its own words.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rationale: Option<String>,
    pub sources: Vec<CitedSource>,
    /// The facts that could not be known, each saying why.
    pub unknown: Vec<String>,
}

/// A generating agent's one-line reason, as a draft carries it: one line, at
/// most [`RATIONALE_MAX`] characters; empty is none.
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

/// The summary of `profile`, with the generating agent's `rationale`, on the
/// pool `pool` describes, or with its hardware unknown because of
/// `pool_unknown`.
pub fn derive(
    profile: &InferenceProfile,
    rationale: Option<String>,
    pool: Result<&PoolFacts, &str>,
) -> ApprovalSummary {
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
    for file in &profile.model.weights {
        let repo = WeightRepo {
            repo: file.repo.clone(),
            revision: file.revision.clone(),
        };
        if !weights.contains(&repo) {
            weights.push(repo);
        }
    }
    let sizes: Vec<Option<u64>> = profile.model.weights.iter().map(|file| file.size).collect();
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
    ApprovalSummary {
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

/// The plain summary as the approval question shows it, without execution pins.
pub fn render(summary: &ApprovalSummary) -> String {
    let mut lines = vec!["In brief (Cairn's reading of the draft as written):".to_string()];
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
            "- download: {} planned, the pinned weight files' recorded sizes (nothing is downloaded until it is verified)",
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
        Some(tokens) => format!(
            "- context: {tokens} tokens as the profile's arguments declare it (approving does not verify it)"
        ),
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

/// Record the agent's reason for `generation`'s draft `revision`, inside the
/// transaction that writes the draft.
pub(crate) async fn record_rationale_in(
    conn: &crate::storage::TrackedConnection,
    generation: &str,
    revision: i64,
    rationale: Option<&str>,
    at: i64,
) -> crate::storage::DbResult<()> {
    conn.execute(
        "INSERT INTO inference_draft_summaries (generation_id, revision, rationale, created_at)
         VALUES (?1, ?2, ?3, ?4)
         ON CONFLICT (generation_id, revision) DO NOTHING",
        params![generation, revision, rationale, at],
    )
    .await?;
    Ok(())
}

/// The stored row of `generation`'s draft `revision`: its reason and its
/// snapshotted summary, if any.
async fn stored_row(
    db: &LocalDb,
    generation: &str,
    revision: i64,
) -> Result<Option<(Option<String>, Option<ApprovalSummary>)>, String> {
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

/// The summary snapshotted for `generation`'s current draft revision, if one
/// has been.
pub async fn stored(db: &LocalDb, generation: &GenerationRow) -> Option<ApprovalSummary> {
    stored_row(db, &generation.id, generation.draft_revision)
        .await
        .ok()
        .flatten()
        .and_then(|(_, summary)| summary)
}

/// The summary of `generation`'s current draft revision: the snapshot, or
/// derived now from the draft in `inventory` and the pool's hardware and
/// snapshotted, so every later read shows the same.
pub(crate) async fn snapshot(
    orch: &Orchestrator,
    generation: &GenerationRow,
    inventory: &Inventory,
) -> Result<Option<ApprovalSummary>, String> {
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
            crate::orchestrator::inference::now_ms()
        ],
    )
    .await
    .map_err(|error| format!("inference_draft_summaries: {error}"))?;
    // Whichever snapshot landed first is the one every read shows.
    Ok(stored_row(db, &generation.id, revision)
        .await?
        .and_then(|(_, summary)| summary)
        .or(Some(summary)))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use cairn_inference::fit::Arch;
    use cairn_inference::{AcceleratorFamily, Inventory};

    use super::super::{insert_generation, MachineFacts, RUNNING};
    use super::*;
    use crate::db::DbState;
    use crate::orchestrator::inference::{load_inventory, write_inventory, Authoring};
    use crate::services::testing::TestServicesBuilder;
    use crate::storage::SearchIndex;

    const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn profile(sizes: &str, origin: &str) -> InferenceProfile {
        serde_yaml::from_str(&format!(
            r#"
id: d
model:
  name: org/Model
  weights:
    - {{repo: org/Model-GGUF, revision: abc, path: a.gguf, sha256: {SHA}{sizes}}}
    - {{repo: org/Model-GGUF, revision: abc, path: b.gguf, sha256: {SHA}{sizes}}}
servedName: org/Model
quantization: q8_0
engine: {{kind: container, image: "ghcr.io/ggml-org/llama.cpp@sha256:{SHA}", server: llamaCpp, args: [-m, "{{weights}}", -c, "131072"]}}
requirements:
  machines: 1
  memory: {{kind: discrete, vram: 8589934592, host: 0}}
{origin}
"#
        ))
        .unwrap()
    }

    fn machine(name: &str, gib: u64) -> MachineFacts {
        MachineFacts {
            name: name.into(),
            family: AcceleratorFamily::Nvidia,
            gpu: "GPU".into(),
            memory: "discrete",
            memory_bytes: gib << 30,
            usable_bytes: Some((gib << 30) * 9 / 10),
            usable_unknown: None,
            wired_limit_bytes: None,
            arch: Arch::X86_64,
            blackwell: false,
            stated: false,
            address: None,
            link_address: None,
        }
    }

    #[test]
    fn a_summary_says_what_each_fact_is_and_names_what_is_unknown() {
        let origin = "origin: {kind: generated, run: cairn://p/x/1/1/profiler, modelRevision: abc, sources: [{url: https://example.com/guide, title: Guide}]}";
        let pool = PoolFacts {
            pool: "sp1+sp2".into(),
            linked: true,
            link_gbps: None,
            machines: vec![machine("sp1", 24), machine("sp2", 24)],
        };
        let summary = derive(
            &profile(", size: 1073741824", origin),
            Some("llama.cpp serves this GGUF on CUDA with room for 128k".into()),
            Ok(&pool),
        );
        assert_eq!(summary.engine.kind, "container");
        assert_eq!(summary.engine.server, "llamaCpp");
        assert!(summary.engine.pinned.contains("@sha256:"));
        assert_eq!(
            summary.weights,
            vec![WeightRepo {
                repo: "org/Model-GGUF".into(),
                revision: "abc".into()
            }]
        );
        assert_eq!(summary.download_bytes, Some(2 << 30));
        assert_eq!(summary.memory.per_machine_bytes, Some(8 << 30));
        assert_eq!(summary.memory.pool_total_bytes, Some(48 << 30));
        assert_eq!(summary.memory.machines.len(), 2);
        assert_eq!(summary.declared_context, Some(131_072));
        assert_eq!(summary.sources.len(), 1);
        assert!(summary.unknown.is_empty(), "{:?}", summary.unknown);
        let text = render(&summary);
        assert!(!text.contains("sha256"));
        assert!(!text.contains(&summary.engine.pinned));
        assert!(!text.contains("@abc"));
        let mut pinned = summary.clone();
        pinned.weights[0].revision = "a".repeat(40);
        assert!(!render(&pinned).contains(&pinned.weights[0].revision));
        for said in [
            "2.0 GiB planned, the pinned weight files' recorded sizes",
            "8.0 GiB discrete on each of 1 machine(s), the profile's estimate",
            "sp1 24.0 GiB (21.6 GiB usable), sp2 24.0 GiB (21.6 GiB usable); 48.0 GiB in all",
            "131072 tokens as the profile's arguments declare it (approving does not verify it)",
            "the agent's reason, in its words: llama.cpp serves this GGUF",
            "Guide (https://example.com/guide)",
        ] {
            assert!(text.contains(said), "{said} in {text}");
        }

        let unknown = derive(&profile("", ""), None, Err("sp9 is not attached"));
        assert_eq!(unknown.download_bytes, None);
        assert_eq!(unknown.memory.pool_total_bytes, None);
        assert!(unknown
            .unknown
            .iter()
            .any(|u| u.starts_with("download size")));
        assert!(unknown
            .unknown
            .iter()
            .any(|u| u.contains("sp9 is not attached")));
        let text = render(&unknown);
        assert!(text.contains("- download: unknown"), "{text}");
        assert!(text.contains("the pool's memory is unknown"), "{text}");
        assert!(!text.contains("reason"), "no reason is invented: {text}");
    }

    #[test]
    fn a_rationale_is_one_short_line_or_none() {
        assert_eq!(rationale(None).unwrap(), None);
        assert_eq!(rationale(Some("  ")).unwrap(), None);
        assert_eq!(rationale(Some(" why ")).unwrap().as_deref(), Some("why"));
        assert!(rationale(Some("two\nlines")).is_err());
        assert!(rationale(Some(&"x".repeat(RATIONALE_MAX + 1))).is_err());
    }

    #[tokio::test]
    async fn a_revisions_summary_is_snapshotted_once_and_later_changes_do_not_rewrite_it() {
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            Arc::new(crate::storage::migrated_test_db("inference-summary-snapshot").await),
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        let orch = Orchestrator::builder(state, Arc::new(TestServicesBuilder::new().build()), root)
            .build();
        let db = &orch.db.local;
        let mut inventory = Inventory::from_yaml("models:\n  - {name: org/Model}\n").unwrap();
        inventory.insert_profile(profile(", size: 1073741824", ""));
        write_inventory(db, &Authoring::Replace(inventory.to_yaml()))
            .await
            .unwrap();
        let generation = GenerationRow {
            id: "g".into(),
            project_id: "p".into(),
            issue_id: None,
            job_id: "job".into(),
            mode: "agent".into(),
            execution_id: None,
            attempts: 1,
            draft_revision: 1,
            draft_digest: None,
            approval_prompt_id: None,
            approval_run_id: None,
            approval_revision: None,
            verification_id: None,
            cleanup_pending: false,
            node_uri: String::new(),
            model: "org/Model".into(),
            pool: "nowhere".into(),
            state: RUNNING.into(),
            draft_profile: Some("d".into()),
            draft_written_at: None,
            approved_surface: None,
            hardware: BTreeMap::new(),
            outcome: None,
            started_at: 0,
            finished_at: None,
        };
        insert_generation(db, &generation).await.unwrap();
        db.write(|conn| {
            Box::pin(
                async move { record_rationale_in(conn, "g", 1, Some("the agent's line"), 1).await },
            )
        })
        .await
        .unwrap();
        assert_eq!(stored(db, &generation).await, None);
        let first = snapshot(&orch, &generation, &load_inventory(db).await.unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.rationale.as_deref(), Some("the agent's line"));
        assert_eq!(first.download_bytes, Some(2 << 30));
        // The same profile id rewritten with other weights: the approval of
        // revision 1 still shows what it showed.
        let mut inventory = Inventory::from_yaml("models:\n  - {name: org/Model}\n").unwrap();
        inventory.insert_profile(profile(", size: 5", ""));
        write_inventory(db, &Authoring::Replace(inventory.to_yaml()))
            .await
            .unwrap();
        let again = snapshot(&orch, &generation, &load_inventory(db).await.unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(again, first);
        assert_eq!(stored(db, &generation).await, Some(first));
    }
}
