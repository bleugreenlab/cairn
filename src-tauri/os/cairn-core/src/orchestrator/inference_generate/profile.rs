//! The profile a generation ends in, which the operator confirms.
//!
//! A generation's agent drafts a profile and verifies it; the draft runs on
//! the pool's machines only through that verification, which is the trial.
//! Once the trial passes, the agent writes `cairn:~/profile {}` and Cairn
//! renders the artifact itself ([`render_for_write`]): Cairn's reading of the
//! draft as written and a table of what the trial measured, in plain
//! markdown with no hashes, digests, JSON or `cairn://inference` addresses
//! (tenet 1479). The agent supplies nothing but the request.
//!
//! The stored artifact is bound to exactly what it shows: the generation's
//! draft revision, its runnable surface and the passing verification
//! ([`bind`]). Any new draft clears that binding. Confirming the artifact
//! ([`before_confirm`]) checks the binding still holds, records the
//! confirmation, promotes the draft and ends the generation verified; a
//! binding the draft has moved past is refused, and its agent writes a fresh
//! profile.

use std::collections::BTreeMap;

use cairn_db::turso::params;
use cairn_inference::{DeploymentId, InferenceProfileId, Inventory};
use serde_json::{json, Value};

use super::summary::{self, DraftSummary};
use super::{runnable_surface, select_generations, surface_digest, GenerationRow, VERIFIED};
use crate::execution::checkpoints::ConfirmError;
use crate::orchestrator::inference::load_inventory;
use crate::orchestrator::inference_control::{load_history, LoadRow};
use crate::orchestrator::inference_verify::{load_verification, VerificationRow};
use crate::orchestrator::inference_wording::{bytes, duration};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

/// The artifact a generation's agent writes once its trial passes.
pub const PROFILE_ARTIFACT: &str = super::launch::PROFILE_ARTIFACT;

/// The refusal of a profile write that carries anything.
pub const SEND_EMPTY: &str = "Cairn writes the profile from your verified draft; send {}";

/// The refusal of a confirmation the draft has moved past.
pub const STALE: &str =
    "The draft changed after this profile was shown; its agent writes a fresh one";

/// Every profile write (render, store, bind) and every confirmation (check,
/// save, artifact flip) takes this in turn. Without it a write rendered while
/// the generation was open could store a newer version after a confirmation
/// saved the profile, leaving the saved profile's gate naming a version that
/// can never be confirmed. With it, a write that waits behind a confirmation
/// finds the generation ended and stores nothing, and a confirmation that
/// waits behind a write sees it bound.
static PROFILE_TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Take the profile turn; hold it across the whole write or confirmation.
pub async fn profile_turn() -> tokio::sync::MutexGuard<'static, ()> {
    PROFILE_TURN.lock().await
}

/// The newest version of `job_id`'s profile artifact, in its owning database.
async fn latest_profile_artifact(owning: &LocalDb, job_id: &str) -> Result<Option<String>, String> {
    owning
        .query_opt(
            "SELECT id FROM artifacts WHERE job_id = ?1 AND output_name = ?2
              ORDER BY version DESC LIMIT 1",
            params![job_id, PROFILE_ARTIFACT],
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())
}

/// A generation's current draft and the runnable surface it would run.
#[derive(Debug, Clone, PartialEq)]
pub struct Draft {
    pub profile: String,
    pub pool: String,
    pub revision: i64,
    pub surface: Value,
    pub digest: String,
    /// Cairn's reading of the draft, snapshotted for this revision;
    /// explanation only, never part of what is verified or saved.
    pub summary: Option<DraftSummary>,
}

/// `generation`'s draft as the inventory holds it now.
pub fn current_draft(generation: &GenerationRow, inventory: &Inventory) -> Result<Draft, String> {
    let profile = generation
        .draft_profile
        .as_deref()
        .ok_or_else(|| format!("generation {} has no draft", generation.id))?;
    let surface = inventory
        .profiles
        .get(&InferenceProfileId::from(profile))
        .and_then(runnable_surface)
        .ok_or_else(|| {
            format!(
                "the draft {profile} is no longer a container or native profile in the inventory"
            )
        })?;
    let digest = surface_digest(&surface);
    Ok(Draft {
        profile: profile.to_string(),
        pool: generation.pool.clone(),
        revision: generation.draft_revision,
        surface,
        digest,
        summary: None,
    })
}

/// The open generation whose current draft `profile` is, if any. Only that
/// generation's own agent verifies it.
pub async fn open_draft_owner(
    db: &LocalDb,
    profile: &str,
) -> Result<Option<GenerationRow>, String> {
    Ok(select_generations(
        db,
        "WHERE draft_profile = ?1 AND state = 'running'",
        Some(profile.to_string()),
    )
    .await?
    .into_iter()
    .next())
}

/// The newest generation `job_id`'s agent runs, open or ended.
async fn generation_of_job(db: &LocalDb, job_id: &str) -> Result<Option<GenerationRow>, String> {
    Ok(select_generations(
        db,
        "WHERE job_id = ?1 ORDER BY started_at DESC, id DESC",
        Some(job_id.to_string()),
    )
    .await?
    .into_iter()
    .next())
}

/// What a rendered profile shows, to bind once it is stored.
#[derive(Debug, Clone, PartialEq)]
pub struct PendingBinding {
    pub generation: String,
    pub revision: i64,
    /// The whole draft's digest, as its verification ran it.
    pub draft_digest: String,
    pub verification: String,
    pub surface_digest: String,
}

/// The profile artifact `job_id`'s agent asked for with `payload`, rendered
/// by Cairn from its generation's passing trial, and what to bind it to. `None`
/// when `job_id` runs no generation, so the write is an ordinary one.
pub async fn render_for_write(
    orch: &Orchestrator,
    job_id: &str,
    payload: &Value,
) -> Result<Option<(Value, PendingBinding)>, String> {
    let db = &orch.db.local;
    let Some(generation) = generation_of_job(db, job_id).await? else {
        return Ok(None);
    };
    if payload.as_object().is_none_or(|object| !object.is_empty()) {
        return Err(SEND_EMPTY.into());
    }
    if !generation.is_open() {
        return Err(format!(
            "generation {} has ended {}; there is no profile left to write",
            generation.id, generation.state
        ));
    }
    let unverified = || {
        format!(
            "generation {}'s draft has no passing verification; verify it with patch cairn://inference/profiles/<draft> {{verify:{{pool:\"{}\"}}}}, and once it passes write cairn:~/profile {{}}",
            generation.id, generation.pool
        )
    };
    let verification_id = generation.verification_id.clone().ok_or_else(unverified)?;
    let verification = load_verification(db, &verification_id)
        .await?
        .ok_or_else(unverified)?;
    if verification.outcome != "passed" {
        return Err(format!(
            "verification {verification_id} of the draft is {}, not passed; write cairn:~/profile {{}} once it passes",
            verification.outcome
        ));
    }
    let inventory = load_inventory(db).await?;
    let draft = current_draft(&generation, &inventory)?;
    let draft_digest = generation.draft_digest.clone().unwrap_or_default();
    if verification.profile != draft.profile
        || verification.generation_id.as_deref() != Some(generation.id.as_str())
        || verification.profile_digest != draft_digest
    {
        return Err(format!(
            "verification {verification_id} did not run the draft as it stands; verify the current draft, and once it passes write cairn:~/profile {{}}"
        ));
    }
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let latest = latest_profile_artifact(&owning, job_id).await?;
    if latest.is_some()
        && latest == generation.profile_artifact_id
        && generation.profile_revision == Some(generation.draft_revision)
        && generation.profile_verification_id.as_deref() == Some(verification_id.as_str())
    {
        return Err(
            "your profile of this trial is already written and waits for the operator to confirm it; end your turn"
                .into(),
        );
    }
    let summary = summary::snapshot(orch, &generation, &inventory).await?;
    let loads = load_history(db).await?;
    let measured = verification
        .measured_load(loads.get(&DeploymentId::from(verification.deployment.as_str())));
    let rendered = render(&generation, &verification, measured, summary.as_ref());
    Ok(Some((
        rendered,
        PendingBinding {
            generation: generation.id.clone(),
            revision: draft.revision,
            draft_digest,
            verification: verification_id,
            surface_digest: draft.digest,
        },
    )))
}

/// The profile artifact: `{title, summary, content}`.
pub fn render(
    generation: &GenerationRow,
    verification: &VerificationRow,
    measured: Option<&LoadRow>,
    summary: Option<&DraftSummary>,
) -> Value {
    json!({
        "title": format!("Run {} on {}", generation.model, generation.pool),
        "summary": one_line(generation, verification),
        "content": render_content(verification, measured, summary),
    })
}

fn one_line(generation: &GenerationRow, verification: &VerificationRow) -> String {
    let mut said = vec![format!("Verified on {}", generation.pool)];
    if let Some(ms) = verification.timing.as_ref().and_then(|t| t.engine_load_ms) {
        said.push(format!("loads in {}", duration(ms)));
    }
    if let Some(tps) = verification.decode_tps {
        said.push(format!("decodes at {tps:.1} tok/s"));
    } else if let Some(tps) = verification.embed_tps {
        said.push(format!("embeds at {tps:.1} tok/s"));
    } else if let Some(ms) = verification.decide_ms {
        said.push(format!("decides in {ms} ms"));
    }
    format!("{}. Confirm to save it.", said.join(", "))
}

fn gib(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / (1u64 << 30) as f64)
}

/// Words of `text` that read as a commit or digest (seven or more hex
/// digits) dropped: an engine reports its version with its build's commit.
fn plain(text: &str) -> String {
    text.split_whitespace()
        .filter(|word| {
            let bare = word.trim_matches(|c: char| !c.is_ascii_alphanumeric());
            !(bare.len() >= 7
                && bare.chars().all(|c| c.is_ascii_hexdigit())
                && bare.chars().any(|c| c.is_ascii_digit()))
                && !bare.to_ascii_lowercase().starts_with("sha")
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Per-machine memory against what the pool's machines have.
fn memory_cell(per_machine: &BTreeMap<String, u64>, summary: Option<&DraftSummary>) -> String {
    per_machine
        .iter()
        .map(|(name, held)| {
            let machine = summary.and_then(|s| s.memory.machines.iter().find(|m| m.name == *name));
            match machine {
                Some(m) => match m.usable_bytes {
                    Some(usable) => format!(
                        "{name}: {} of {} usable ({} total)",
                        gib(*held),
                        gib(usable),
                        gib(m.total_bytes)
                    ),
                    None => format!("{name}: {} of {} total", gib(*held), gib(m.total_bytes)),
                },
                None => format!("{name}: {}", gib(*held)),
            }
        })
        .collect::<Vec<_>>()
        .join("; ")
}

/// What the profile shows: Cairn's reading of the draft, what the trial
/// measured and what it checked.
pub fn render_content(
    verification: &VerificationRow,
    measured: Option<&LoadRow>,
    summary: Option<&DraftSummary>,
) -> String {
    let mut out = String::new();
    if let Some(summary) = summary {
        out.push_str(&summary::render(summary));
        out.push_str("\n\n");
    }
    out.push_str("## What the trial measured\n\n| Measure | Result |\n| --- | --- |\n");
    let mut row = |measure: &str, result: String| {
        out.push_str(&format!("| {measure} | {} |\n", result.replace('|', "/")));
    };
    let timing = verification.timing.as_ref();
    row(
        "Engine load",
        match (
            timing.and_then(|t| t.engine_load_ms),
            timing,
            verification.load_ms,
        ) {
            (Some(ms), _, _) => format!(
                "{}, start to healthy with the weights already on the machines",
                duration(ms)
            ),
            (None, None, Some(ms)) => format!(
                "{} from start to healthy, not split from the download",
                duration(ms.max(0) as u64)
            ),
            _ => "not measured".into(),
        },
    );
    row(
        "One-time download",
        match timing {
            Some(t) if t.weights.transferred > 0 || t.download_ms > 0 => format!(
                "{} in {}, the weights' first download onto the machines, not part of a load",
                bytes(t.weights.transferred),
                duration(t.download_ms)
            ),
            Some(t) if t.weights.cached > 0 => format!(
                "none; {} were already on the machines",
                bytes(t.weights.cached)
            ),
            Some(_) => "none".into(),
            None => "not measured apart from the load".into(),
        },
    );
    row(
        "Memory once settled",
        verification
            .footprint
            .as_ref()
            .filter(|held| !held.is_empty())
            .map_or_else(|| "not measured".into(), |held| memory_cell(held, summary)),
    );
    row(
        "Peak memory while loading",
        measured
            .and_then(LoadRow::peak_evidence)
            .filter(|peak| !peak.is_empty())
            .map_or_else(
                || "not measured from the engine itself".into(),
                |peak| memory_cell(peak, summary),
            ),
    );
    row(
        "Context",
        verification.context_tokens.map_or_else(
            || "not measured".into(),
            |tokens| format!("{tokens} tokens"),
        ),
    );
    if let Some(tokens) = verification.kv_tokens {
        row("KV cache", format!("{tokens} tokens"));
    }
    if let Some(ms) = verification.ttft_ms {
        row("Time to first token", format!("{ms} ms"));
    }
    if let Some(tps) = verification.decode_tps {
        row("Decode", format!("{tps:.1} tok/s"));
    }
    if let Some(tps) = verification.prefill_tps {
        row("Prefill", format!("{tps:.1} tok/s"));
    }
    if let Some(tps) = verification.embed_tps {
        row("Embedding", format!("{tps:.1} tok/s"));
    }
    if let Some(ms) = verification.decide_ms {
        row("Decision", format!("{ms} ms for a whole decision"));
    }
    if let Some(version) = verification
        .engine_version
        .as_deref()
        .map(plain)
        .filter(|version| !version.is_empty())
    {
        row("Engine version", version);
    }
    out.push_str("\n## Checked and passed\n\n");
    let mut checked = vec![format!(
        "It started on {} and reported healthy.",
        verification.machines.join(" and ")
    )];
    if verification.ttft_ms.is_some() || verification.decode_tps.is_some() {
        checked.push("It answered a generation request.".into());
    }
    if verification.embed_tps.is_some() {
        checked.push("It answered an embedding request.".into());
    }
    if verification.decide_ms.is_some() {
        checked.push("It answered a decision request.".into());
    }
    if let (Some(context), Some(kv)) = (verification.context_tokens, verification.kv_tokens) {
        checked.push(format!(
            "Its context of {context} tokens is enforced, and its KV cache holds {kv} tokens."
        ));
    }
    match verification.footprint_source.as_deref() {
        Some("engine_tree") => {
            checked.push("Its memory was read from the engine's own processes.".into())
        }
        Some(_) => checked.push("Its memory was read from the machines' GPU readings.".into()),
        None => {}
    }
    checked
        .push("It ran exactly this profile as written: confirming saves what was verified.".into());
    for line in checked {
        out.push_str(&format!("- {line}\n"));
    }
    out
}

/// Bind generation `binding.generation` to the profile artifact `artifact_id`
/// just stored from `binding`, if the draft and its pass still stand.
pub async fn bind(
    orch: &Orchestrator,
    binding: &PendingBinding,
    artifact_id: &str,
) -> Result<(), String> {
    let changed = orch
        .db
        .local
        .execute(
            "UPDATE inference_generations SET profile_artifact_id = ?2, profile_revision = ?3,
                    profile_surface_digest = ?4, profile_verification_id = ?5,
                    profile_confirmed_at = NULL
              WHERE id = ?1 AND state = 'running' AND draft_revision = ?3
                AND draft_digest = ?6 AND verification_id = ?5",
            params![
                binding.generation.as_str(),
                artifact_id,
                binding.revision,
                binding.surface_digest.as_str(),
                binding.verification.as_str(),
                binding.draft_digest.as_str()
            ],
        )
        .await
        .map_err(|error| format!("write inference_generations: {error}"))?;
    if changed == 0 {
        return Err(
            "the draft changed while its profile was written, so this profile cannot be confirmed; verify the current draft and write cairn:~/profile {} again"
                .into(),
        );
    }
    super::lifecycle::announce(orch);
    Ok(())
}

/// What confirming a generation's profile did.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SavedProfile {
    /// The artifact version confirmed: exactly the one the binding names.
    pub artifact_id: String,
    /// The generation this confirmation ended, to announce once the
    /// artifact is confirmed.
    pub ended: Option<GenerationRow>,
}

/// Before `job_id`'s gated artifact is confirmed: when its agent runs a
/// generation, save the profile it shows. The binding must still name the
/// latest profile artifact, the current draft revision and surface, and its
/// passing verification; otherwise the confirmation is refused with
/// [`STALE`]. Then the confirmation is recorded, the draft promoted and the
/// generation ended verified. Repeating it once saved changes nothing.
/// `None` when `job_id` runs no generation. Runs inside the profile turn
/// (`checkpoints::confirm_artifact`), so no profile write lands beside it.
pub(crate) async fn before_confirm(
    orch: &Orchestrator,
    owning: &LocalDb,
    job_id: &str,
) -> Result<Option<SavedProfile>, ConfirmError> {
    let db = &orch.db.local;
    let failed = |error: String| ConfirmError::Failed(error);
    let Some(generation) = generation_of_job(db, job_id).await.map_err(failed)? else {
        return Ok(None);
    };
    let latest = latest_profile_artifact(owning, job_id)
        .await
        .map_err(failed)?;
    let stale = || ConfirmError::Superseded(STALE.to_string());
    let Some(artifact_id) = generation.profile_artifact_id.clone() else {
        if generation.is_open() {
            return Err(stale());
        }
        return Err(ConfirmError::Superseded(format!(
            "Generation {} ended {}, so there is no profile to confirm",
            generation.id, generation.state
        )));
    };
    if latest.as_deref() != Some(artifact_id.as_str()) {
        return Err(stale());
    }
    if generation.state == VERIFIED && generation.profile_confirmed_at.is_some() {
        // A confirmation that saved the profile but stopped before its
        // artifact was flipped: finish it, announcing the ending again.
        return Ok(Some(SavedProfile {
            artifact_id,
            ended: Some(generation),
        }));
    }
    if !generation.is_open() {
        return Err(ConfirmError::Superseded(format!(
            "Generation {} ended {}, so there is no profile to confirm",
            generation.id, generation.state
        )));
    }
    let inventory = load_inventory(db).await.map_err(failed)?;
    let surface = current_draft(&generation, &inventory).map(|draft| draft.digest);
    let verification = match generation.verification_id.as_deref() {
        Some(id) => load_verification(db, id).await.map_err(failed)?,
        None => None,
    };
    let holds = generation.profile_revision == Some(generation.draft_revision)
        && generation.profile_verification_id.is_some()
        && generation.profile_verification_id == generation.verification_id
        && surface.as_ref().ok() == generation.profile_surface_digest.as_ref()
        && verification.as_ref().is_some_and(|row| {
            row.outcome == "passed"
                && Some(row.profile.as_str()) == generation.draft_profile.as_deref()
                && Some(&row.profile_digest) == generation.draft_digest.as_ref()
        });
    if !holds {
        return Err(stale());
    }
    let now = crate::orchestrator::inference::now_ms();
    let confirmed = db
        .execute(
            "UPDATE inference_generations SET profile_confirmed_at = COALESCE(profile_confirmed_at, ?2)
              WHERE id = ?1 AND state = 'running' AND profile_artifact_id = ?3
                AND profile_revision = draft_revision AND profile_verification_id = verification_id
                AND draft_revision = ?4",
            params![
                generation.id.as_str(),
                now,
                artifact_id.as_str(),
                generation.draft_revision
            ],
        )
        .await
        .map_err(|error| failed(format!("write inference_generations: {error}")))?;
    if confirmed == 0 {
        return Err(stale());
    }
    match super::lifecycle::finalize(db, &generation.id, VERIFIED, None).await {
        Ok((row, ended)) => Ok(Some(SavedProfile {
            artifact_id,
            ended: ended.then_some(row),
        })),
        Err(error) => {
            // Nothing was saved, so the confirmation does not stand either.
            let _ = db
                .execute(
                    "UPDATE inference_generations SET profile_confirmed_at = NULL
                      WHERE id = ?1 AND state = 'running'",
                    params![generation.id.as_str()],
                )
                .await;
            Err(failed(format!("the profile could not be saved: {error}")))
        }
    }
}

/// After the confirmed artifact is stored: announce the generation it ended.
pub(crate) async fn after_confirm(orch: &Orchestrator, saved: &SavedProfile) {
    if let Some(row) = &saved.ended {
        super::lifecycle::ended_here(orch, row).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::orchestrator::inference_control::FootprintSource;
    use cairn_common::executor_protocol::{StartTiming, WeightTotals};

    const GIB: u64 = 1 << 30;

    fn verification() -> VerificationRow {
        VerificationRow {
            id: "v1".into(),
            profile: "qwen3-embed".into(),
            profile_digest: "0123456789abcdef0123456789abcdef".into(),
            pool: "bbs".into(),
            deployment: "verify-qwen3-embed-bbs".into(),
            machines: vec!["bbs".into()],
            requested_by: "cairn://p/prj/7/1/profiler".into(),
            started_at: 10,
            finished_at: Some(20),
            outcome: "passed".into(),
            stage: "done".into(),
            reason: None,
            load_ms: Some(240_000),
            footprint: Some([("bbs".to_string(), 18 * GIB)].into()),
            footprint_source: Some("engine_tree".into()),
            timing: Some(StartTiming {
                total_ms: 240_000,
                download_ms: 180_000,
                prepare_ms: 18_000,
                engine_load_ms: Some(42_000),
                steps: Vec::new(),
                weights: WeightTotals {
                    transferred: 16_800_000_000,
                    cached: 0,
                    total: Some(16_800_000_000),
                    files_fetched: 4,
                    files_cached: 0,
                    by_source: Vec::new(),
                    reused: Vec::new(),
                },
            }),
            context_tokens: Some(32_768),
            endpoint_max_tokens: Some(32_768),
            kv_tokens: Some(120_000),
            ttft_ms: Some(180),
            decode_tps: Some(85.24),
            prefill_tps: Some(1520.0),
            embed_tps: None,
            decide_ms: None,
            engine_version: Some("b4567 (0a1b2c3d4e)".into()),
            generation_id: Some("g1".into()),
            run_id: None,
            created_deployment: true,
            cause: None,
        }
    }

    fn load() -> LoadRow {
        LoadRow {
            profile: "qwen3-embed".into(),
            requested_at: 11,
            sent_at: Some(12),
            finished_at: 15,
            healthy: true,
            load_ms: Some(240_000),
            reason: None,
            footprint: Some([("bbs".to_string(), 18 * GIB)].into()),
            peak: Some([("bbs".to_string(), 21 * GIB)].into()),
            footprint_source: Some(FootprintSource::EngineTree),
            timing: None,
        }
    }

    fn draft_summary() -> DraftSummary {
        serde_json::from_value(json!({
            "engine": {"kind": "container", "server": "llamaCpp", "pinned": "ghcr.io/ggml-org/llama.cpp@sha256:0123456789abcdef"},
            "weights": [{"repo": "Qwen/Qwen3-Embedding-4B-GGUF", "revision": "0123456789abcdef0123"}],
            "quantization": "Q8_0",
            "downloadBytes": 16_800_000_000u64,
            "memory": {
                "kind": "discrete",
                "perMachineBytes": 20 * GIB,
                "machinesNeeded": 1,
                "machines": [{"name": "bbs", "totalBytes": 24 * GIB, "usableBytes": 22 * GIB}],
            },
            "sources": [],
            "unknown": [],
        }))
        .unwrap()
    }

    /// The profile the operator confirms shows the trial's numbers in plain
    /// markdown, and never a hash, digest, JSON or an inference address.
    #[test]
    fn the_profile_shows_what_the_trial_measured_and_nothing_machine_shaped() {
        let summary = draft_summary();
        let content = render_content(&verification(), Some(&load()), Some(&summary));
        for measured in [
            "| Engine load | 42s, start to healthy with the weights already on the machines |",
            "| One-time download | 16.8 GB in 3m 0s, the weights' first download onto the machines, not part of a load |",
            "| Memory once settled | bbs: 18.0 GiB of 22.0 GiB usable (24.0 GiB total) |",
            "| Peak memory while loading | bbs: 21.0 GiB of 22.0 GiB usable (24.0 GiB total) |",
            "| Context | 32768 tokens |",
            "| KV cache | 120000 tokens |",
            "| Time to first token | 180 ms |",
            "| Decode | 85.2 tok/s |",
            "| Prefill | 1520.0 tok/s |",
            "| Engine version | b4567 |",
            "## Checked and passed",
            "- It started on bbs and reported healthy.",
            "- Its memory was read from the engine's own processes.",
        ] {
            assert!(content.contains(measured), "{measured} missing from:\n{content}");
        }
        let lower = content.to_ascii_lowercase();
        for forbidden in [
            "sha",
            "digest",
            "{",
            "```",
            "cairn://inference",
            "0123456789abcdef",
            "0a1b2c3d4e",
        ] {
            assert!(!lower.contains(forbidden), "{forbidden} in:\n{content}");
        }
    }

    /// A trial that measured little says what it did not measure rather
    /// than leaving a row out or inventing it.
    #[test]
    fn an_unmeasured_figure_says_so() {
        let mut bare = verification();
        bare.timing = None;
        bare.load_ms = Some(61_000);
        bare.footprint = None;
        bare.context_tokens = None;
        bare.kv_tokens = None;
        bare.decode_tps = None;
        bare.prefill_tps = None;
        bare.ttft_ms = None;
        bare.embed_tps = Some(900.0);
        bare.footprint_source = None;
        let content = render_content(&bare, None, None);
        for said in [
            "| Engine load | 1m 1s from start to healthy, not split from the download |",
            "| One-time download | not measured apart from the load |",
            "| Memory once settled | not measured |",
            "| Peak memory while loading | not measured from the engine itself |",
            "| Context | not measured |",
            "| Embedding | 900.0 tok/s |",
            "- It answered an embedding request.",
        ] {
            assert!(content.contains(said), "{said} missing from:\n{content}");
        }
        assert!(!content.contains("Decode"), "{content}");
    }

    /// The profile write and its confirmation end to end: the write
    /// handler's own steps in its order, and the operator's confirmation
    /// through the confirmation door.
    mod saving {
        use std::collections::BTreeMap;
        use std::sync::Arc;
        use std::time::Duration;

        use super::super::*;
        use crate::artifacts::writes::store_artifact;
        use crate::execution::checkpoints::{confirm_gated_artifact, Confirmed, Confirmer};
        use crate::orchestrator::inference_generate::launch::AGENT_MODE;
        use crate::orchestrator::inference_generate::promotion::load_owned;
        use crate::orchestrator::inference_generate::{
            get_generation, insert_generation, write_generated, RUNNING,
        };
        use crate::orchestrator::inference_models::tests::FakeHub;
        use crate::orchestrator::inference_models::{register, HUGGING_FACE};
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{migrated_test_db, SearchIndex};

        const HOME: &str = "cairn://p/prj/7/1/generator";
        const SHA: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        const ARGS: &str = r#"-m, "{weights}""#;
        const ARGS_2: &str = r#"-m, "{weights}", -c, "4096""#;

        fn profile_yaml(args: &str) -> String {
            format!(
                r#"
id: a
model:
  name: Qwen/Qwen3-Embedding-4B
  weights:
    - {{repo: Qwen/Qwen3-Embedding-4B-GGUF, revision: abc, path: Qwen3-Embedding-4B-Q8_0.gguf, sha256: {SHA}}}
servedName: Qwen/Qwen3-Embedding-4B
engine: {{kind: container, image: "ghcr.io/ggml-org/llama.cpp@sha256:{SHA}", server: llamaCpp, args: [{args}]}}
requirements:
  machines: 1
  memory: {{kind: discrete, vram: 8000000000, host: 0}}
"#
            )
        }

        async fn draft(db: &LocalDb, args: &str) {
            write_generated(db, HOME, "j1", &json!({ "profile": profile_yaml(args) }))
                .await
                .unwrap();
        }

        /// Job j1 on issue 7 runs generation g1, its draft `a` written once.
        async fn seeded(name: &str) -> Orchestrator {
            let root = tempfile::tempdir().unwrap().keep();
            let state = Arc::new(DbState::new(
                Arc::new(migrated_test_db(name).await),
                Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
            ));
            let orch = Orchestrator::builder(
                state,
                Arc::new(TestServicesBuilder::new().build()),
                root,
                crate::surface_testing::surface_ports(),
            )
            .build();
            let db = &orch.db.local;
            db.execute_script(
                "INSERT INTO workspaces (id, name, created_at, updated_at) VALUES ('w','W',1,1);
                 INSERT INTO projects (id, workspace_id, name, key, repo_path, created_at, updated_at)
                   VALUES ('p','w','P','prj','/tmp/p',1,1);
                 INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                   VALUES ('i','p',7,'Generate profile','active',1,1);
                 INSERT INTO jobs (id, issue_id, project_id, node_name, status, created_at, updated_at, uri_segment)
                   VALUES ('j1','i','p','Generator','running',1,1,'generator');
                 INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
                   VALUES ('r1','i','p','j1','live',1,1);",
            )
            .await
            .unwrap();
            let mut hub = FakeHub::fixtures();
            hub.bodies.insert(
                format!("{HUGGING_FACE}/api/models?filter=base_model:quantized:Qwen/Qwen3-Embedding-4B&limit=100"),
                "[]".into(),
            );
            register(db, &hub, "Qwen/Qwen3-Embedding-4B", None)
                .await
                .unwrap();
            insert_generation(
                db,
                &GenerationRow {
                    id: "g1".into(),
                    project_id: "p".into(),
                    issue_id: Some("i".into()),
                    job_id: "j1".into(),
                    mode: AGENT_MODE.into(),
                    execution_id: Some("e-g1".into()),
                    attempts: 0,
                    draft_revision: 0,
                    draft_digest: None,
                    verification_id: None,
                    cleanup_pending: false,
                    node_uri: HOME.into(),
                    model: "Qwen/Qwen3-Embedding-4B".into(),
                    pool: "bbs".into(),
                    state: RUNNING.into(),
                    draft_profile: None,
                    draft_written_at: None,
                    profile_artifact_id: None,
                    profile_revision: None,
                    profile_surface_digest: None,
                    profile_verification_id: None,
                    profile_confirmed_at: None,
                    hardware: BTreeMap::new(),
                    outcome: None,
                    started_at: 1,
                    finished_at: None,
                },
            )
            .await
            .unwrap();
            draft(db, ARGS).await;
            orch
        }

        /// Verification `id` of g1's draft as it stands now passes.
        async fn pass(db: &LocalDb, id: &str) {
            let generation = g1(db).await;
            db.execute(
                "INSERT INTO inference_verifications
                   (id, profile_id, profile_digest, pool_id, deployment_id, machines_json,
                    requested_by, started_at, finished_at, outcome, stage, generation_id)
                 VALUES (?1, 'a', ?2, 'bbs', ?3, '[\"bbs\"]', ?4, 1, 2, 'passed', 'done', 'g1')",
                params![
                    id,
                    generation.draft_digest.unwrap(),
                    format!("verify-{id}"),
                    HOME
                ],
            )
            .await
            .unwrap();
            db.execute(
                "UPDATE inference_generations SET verification_id = ?1 WHERE id = 'g1'",
                params![id],
            )
            .await
            .unwrap();
        }

        async fn g1(db: &LocalDb) -> GenerationRow {
            get_generation(db, "g1").await.unwrap().unwrap()
        }

        /// The verification that promoted the draft, if one did.
        async fn promoted(db: &LocalDb) -> Option<String> {
            load_owned(db).await.unwrap().remove("a").unwrap().promoted
        }

        /// j1's profile versions, oldest first: `(id, confirmed)`.
        async fn versions(db: &LocalDb) -> Vec<(String, bool)> {
            db.query_all(
                "SELECT id, confirmed FROM artifacts WHERE job_id = 'j1' AND output_name = 'profile'
                  ORDER BY version",
                (),
                |row| Ok((row.text(0)?, row.i64(1)? != 0)),
            )
            .await
            .unwrap()
        }

        /// What `write cairn:~/profile {}` does after its write turn is
        /// taken: render from the pass, store the version, bind it.
        async fn write_in_turn(orch: &Orchestrator) -> Result<String, String> {
            let (rendered, binding) = render_for_write(orch, "j1", &json!({}))
                .await?
                .expect("j1 runs a generation");
            let stored = store_artifact(
                orch,
                "j1",
                PROFILE_ARTIFACT,
                PROFILE_ARTIFACT,
                rendered.to_string(),
                false,
                false,
                None,
            )
            .await?;
            bind(orch, &binding, &stored.artifact_id).await?;
            Ok(stored.artifact_id)
        }

        async fn write(orch: &Orchestrator) -> Result<String, String> {
            let _turn = profile_turn().await;
            write_in_turn(orch).await
        }

        fn operator() -> Confirmer {
            Confirmer::Operator(cairn_common::identity::PrincipalRef::Human {
                issuer: "test".into(),
                subject: "operator".into(),
                organization: None,
            })
        }

        async fn confirm(orch: &Orchestrator) -> Result<Confirmed, ConfirmError> {
            confirm_gated_artifact(orch, "j1", &operator(), None).await
        }

        /// The operator's confirmation saves exactly the version the pass
        /// rendered: that artifact confirmed, the draft promoted by that
        /// pass and the generation verified. Nothing is written before the
        /// pass, twice for one pass, or after the save.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn confirming_saves_exactly_the_profile_the_pass_rendered() {
            let orch = seeded("profile-confirm-saves").await;
            let db = orch.db.local.clone();

            let refusal = write(&orch).await.unwrap_err();
            assert!(refusal.contains("no passing verification"), "{refusal}");
            let refusal = {
                let _turn = profile_turn().await;
                render_for_write(&orch, "j1", &json!({"content": "mine"}))
                    .await
                    .unwrap_err()
            };
            assert_eq!(refusal, SEND_EMPTY);
            assert!(versions(&db).await.is_empty());

            pass(&db, "v1").await;
            let v1 = write(&orch).await.unwrap();
            let bound = g1(&db).await;
            assert_eq!(bound.profile_artifact_id.as_deref(), Some(v1.as_str()));
            assert_eq!(bound.profile_verification_id.as_deref(), Some("v1"));
            assert_eq!(bound.profile_revision, Some(bound.draft_revision));
            assert!(bound.is_open() && bound.profile_confirmed_at.is_none());

            let refusal = write(&orch).await.unwrap_err();
            assert!(refusal.contains("already written"), "{refusal}");
            assert_eq!(versions(&db).await, vec![(v1.clone(), false)]);

            assert!(matches!(
                confirm(&orch).await.unwrap(),
                Confirmed::Now { .. }
            ));
            assert_eq!(versions(&db).await, vec![(v1.clone(), true)]);
            let saved = g1(&db).await;
            assert_eq!(saved.state, VERIFIED);
            assert!(saved.profile_confirmed_at.is_some());
            assert_eq!(saved.profile_artifact_id.as_deref(), Some(v1.as_str()));
            assert_eq!(promoted(&db).await.as_deref(), Some("v1"));

            let refusal = write(&orch).await.unwrap_err();
            assert!(refusal.contains("has ended"), "{refusal}");
            assert_eq!(versions(&db).await, vec![(v1, true)]);
        }

        /// A profile the draft has moved past is refused with its artifact
        /// unconfirmed and nothing saved; the revised draft's pass renders a
        /// second version, and confirming that one saves it.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_stale_profile_is_refused_and_the_revision_s_profile_saves() {
            let orch = seeded("profile-confirm-stale").await;
            let db = orch.db.local.clone();
            pass(&db, "v1").await;
            let v1 = write(&orch).await.unwrap();

            // The binding no longer matches the runnable surface.
            db.execute(
                "UPDATE inference_generations SET profile_surface_digest = 'elsewhere' WHERE id = 'g1'",
                (),
            )
            .await
            .unwrap();
            assert_eq!(
                confirm(&orch).await.unwrap_err(),
                ConfirmError::Superseded(STALE.into())
            );
            assert_eq!(versions(&db).await, vec![(v1.clone(), false)]);
            assert!(g1(&db).await.is_open());
            assert_eq!(promoted(&db).await, None);

            // A new draft revision clears the binding.
            draft(&db, ARGS_2).await;
            assert!(confirm(&orch).await.is_err());
            assert_eq!(versions(&db).await, vec![(v1.clone(), false)]);
            let revised = g1(&db).await;
            assert!(revised.is_open() && revised.profile_artifact_id.is_none());
            assert_eq!(promoted(&db).await, None);
            let refusal = write(&orch).await.unwrap_err();
            assert!(refusal.contains("no passing verification"), "{refusal}");

            pass(&db, "v2").await;
            let v2 = write(&orch).await.unwrap();
            assert!(matches!(
                confirm(&orch).await.unwrap(),
                Confirmed::Now { .. }
            ));
            assert_eq!(versions(&db).await, vec![(v1, false), (v2.clone(), true)]);
            let saved = g1(&db).await;
            assert_eq!(saved.state, VERIFIED);
            assert_eq!(saved.profile_artifact_id.as_deref(), Some(v2.as_str()));
            assert_eq!(promoted(&db).await.as_deref(), Some("v2"));
        }

        /// A write that stops after storing its version but before binding
        /// it leaves nothing confirmable; its agent's rewrite renders afresh.
        /// A confirmation that arrives while that rewrite holds the write
        /// turn waits for it, then saves the rewritten version.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_confirmation_waits_for_the_write_in_progress_and_saves_what_it_bound() {
            let orch = seeded("profile-confirm-race").await;
            let db = orch.db.local.clone();
            pass(&db, "v1").await;
            let v1 = write(&orch).await.unwrap();
            let stray = store_artifact(
                &orch,
                "j1",
                PROFILE_ARTIFACT,
                PROFILE_ARTIFACT,
                "{}".into(),
                false,
                false,
                None,
            )
            .await
            .unwrap()
            .artifact_id;
            assert_eq!(
                confirm(&orch).await.unwrap_err(),
                ConfirmError::Superseded(STALE.into()),
                "the bound version is no longer the latest"
            );
            assert_eq!(
                versions(&db).await,
                vec![(v1.clone(), false), (stray.clone(), false)]
            );
            assert!(g1(&db).await.is_open());

            let turn = profile_turn().await;
            let (rendered, binding) = render_for_write(&orch, "j1", &json!({}))
                .await
                .unwrap()
                .unwrap();
            let confirming = cairn_common::task::spawn({
                let orch = orch.clone();
                async move { confirm(&orch).await }
            });
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(!confirming.is_finished(), "the confirmation waits its turn");
            assert!(g1(&db).await.is_open());
            let v3 = store_artifact(
                &orch,
                "j1",
                PROFILE_ARTIFACT,
                PROFILE_ARTIFACT,
                rendered.to_string(),
                false,
                false,
                None,
            )
            .await
            .unwrap()
            .artifact_id;
            bind(&orch, &binding, &v3).await.unwrap();
            drop(turn);

            assert!(matches!(
                confirming.await.unwrap().unwrap(),
                Confirmed::Now { .. }
            ));
            assert_eq!(
                versions(&db).await,
                vec![(v1, false), (stray, false), (v3.clone(), true)]
            );
            let saved = g1(&db).await;
            assert_eq!(saved.state, VERIFIED);
            assert_eq!(saved.profile_artifact_id.as_deref(), Some(v3.as_str()));
            assert_eq!(promoted(&db).await.as_deref(), Some("v1"));
        }

        /// A write that queues behind a confirmation finds the generation
        /// ended and stores nothing.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_write_queued_behind_a_confirmation_stores_nothing() {
            let orch = seeded("profile-write-queued").await;
            let db = orch.db.local.clone();
            pass(&db, "v1").await;
            let v1 = write(&orch).await.unwrap();

            // Both wait on the turn, the confirmation first; the turn is fair.
            let turn = profile_turn().await;
            let confirming = cairn_common::task::spawn({
                let orch = orch.clone();
                async move { confirm(&orch).await }
            });
            tokio::time::sleep(Duration::from_millis(100)).await;
            let writing = cairn_common::task::spawn({
                let orch = orch.clone();
                async move { write(&orch).await }
            });
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert!(!confirming.is_finished() && !writing.is_finished());
            drop(turn);

            assert!(matches!(
                confirming.await.unwrap().unwrap(),
                Confirmed::Now { .. }
            ));
            let refusal = writing.await.unwrap().unwrap_err();
            assert!(refusal.contains("has ended"), "{refusal}");
            assert_eq!(versions(&db).await, vec![(v1, true)]);
            assert_eq!(g1(&db).await.state, VERIFIED);
        }

        /// A confirmation that saved the profile but stopped before flipping
        /// its artifact completes when retried.
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn a_retried_confirmation_finishes_what_a_crash_left() {
            let orch = seeded("profile-confirm-retry").await;
            let db = orch.db.local.clone();
            pass(&db, "v1").await;
            let v1 = write(&orch).await.unwrap();

            let saved = {
                let _turn = profile_turn().await;
                before_confirm(&orch, &db, "j1").await.unwrap().unwrap()
            };
            assert_eq!(saved.artifact_id, v1);
            assert_eq!(g1(&db).await.state, VERIFIED);
            assert_eq!(versions(&db).await, vec![(v1.clone(), false)]);

            assert!(matches!(
                confirm(&orch).await.unwrap(),
                Confirmed::Now { .. }
            ));
            assert_eq!(versions(&db).await, vec![(v1.clone(), true)]);
            assert_eq!(promoted(&db).await.as_deref(), Some("v1"));

            // Confirming again changes nothing.
            confirm(&orch).await.unwrap();
            assert_eq!(versions(&db).await, vec![(v1, true)]);
            assert_eq!(g1(&db).await.state, VERIFIED);
        }
    }
}
