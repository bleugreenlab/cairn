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

pub const PROFILE_ARTIFACT: &str = super::launch::PROFILE_ARTIFACT;

pub const SEND_EMPTY: &str = "Cairn writes the profile from your verified draft; send {}";

pub const STALE: &str =
    "The draft changed after this profile was shown; its agent writes a fresh one";

static PROFILE_TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

pub async fn profile_turn() -> tokio::sync::MutexGuard<'static, ()> {
    PROFILE_TURN.lock().await
}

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

#[derive(Debug, Clone, PartialEq)]
pub struct Draft {
    pub profile: String,
    pub pool: String,
    pub revision: i64,
    pub surface: Value,
    pub digest: String,
    pub summary: Option<DraftSummary>,
}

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

#[derive(Debug, Clone, PartialEq)]
pub struct PendingBinding {
    pub generation: String,
    pub revision: i64,
    pub draft_digest: String,
    pub verification: String,
    pub surface_digest: String,
}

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

#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub struct SavedProfile {
    pub artifact_id: String,
    pub ended: Option<GenerationRow>,
}

#[doc(hidden)]
pub async fn before_confirm(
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

pub(crate) async fn after_confirm(orch: &Orchestrator, saved: &SavedProfile) {
    if let Some(row) = &saved.ended {
        super::lifecycle::ended_here(orch, row).await;
    }
}
