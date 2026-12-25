use cairn_db::turso::params;

use super::{get_generation, lifecycle, GenerationRow};
use crate::orchestrator::inference_verify::{
    load_verification, load_verifications, VerificationRow,
};
use crate::orchestrator::inference_wording::startup_phrase;
use crate::orchestrator::wakes::{
    LateToolResult, NOTICE_DELIVERY_HORIZON_SECS, SOURCE_KIND_INFERENCE_VERIFICATION,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

#[doc(hidden)]
pub const WRITE_PROFILE: &str = "Passed. Write `cairn:~/profile {}` as the only item of its write; Cairn renders it from this verification for the operator to confirm. Then end your turn.";

#[doc(hidden)]
pub const REDRAFT: &str = "The profile caused this failure. Change what caused it and submit a revised draft; this revision cannot be verified again. If further drafts would only be guesses, end the generation `gaveUp`.";

pub(crate) fn notice_id(verification: &str) -> String {
    format!("inference-verification:{verification}")
}

pub(crate) async fn settle(orch: &Orchestrator, verification: &str) {
    settle_one(orch, verification).await;
    orch.notifier.emit_change("inference_runs");
    crate::orchestrator::inference_run::spawn_reconcile(orch);
}

async fn settle_one(orch: &Orchestrator, verification: &str) {
    match lifecycle::settle_verification(&orch.db.local, verification).await {
        Ok(settled) => {
            if settled.promoted.is_some() {
                lifecycle::announce(orch);
            }
        }
        Err(error) => {
            log::warn!("inference: verification {verification} could not be settled: {error}")
        }
    }
    if let Err(error) = deliver(orch, verification).await {
        log::warn!(
            "inference: verification {verification}'s result could not be delivered: {error}"
        );
    }
}

pub(crate) async fn replay(orch: &Orchestrator) {
    let rows = match load_verifications(&orch.db.local).await {
        Ok(rows) => rows,
        Err(error) => {
            log::warn!("inference: owed verification results could not be read: {error}");
            return;
        }
    };
    let horizon = (chrono::Utc::now().timestamp() - NOTICE_DELIVERY_HORIZON_SECS) * 1_000;
    for row in rows.into_iter().filter(|row| owed(row, horizon)) {
        settle_one(orch, &row.id).await;
    }
    orch.notifier.emit_change("inference_runs");
    crate::orchestrator::inference_run::spawn_reconcile(orch);
}

fn owed(row: &VerificationRow, horizon_ms: i64) -> bool {
    row.generation_id.is_some()
        && row.outcome != "running"
        && row.finished_at.is_some_and(|at| at > horizon_ms)
}

async fn deliver(orch: &Orchestrator, verification: &str) -> Result<(), String> {
    let Some(row) = load_verification(&orch.db.local, verification).await? else {
        return Ok(());
    };
    if row.outcome == "running" {
        return Ok(());
    }
    let Some(generation_id) = row.generation_id.as_deref() else {
        return Ok(());
    };
    let Some(generation) = get_generation(&orch.db.local, generation_id).await? else {
        return Ok(());
    };
    if generation.job_id.is_empty() {
        return Ok(());
    }
    if row.outcome == crate::orchestrator::inference_verify::CANCELLED && !generation.is_open() {
        return Ok(());
    }
    let run = crate::orchestrator::inference_run::run_of_verification(&orch.db.local, &row).await?;
    let content = notice(&row, &generation, run);
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, &generation.job_id)
        .await
        .map_err(|error| error.to_string())?;
    if queue(&owning, &generation.job_id, &row.id, &content, &row.outcome).await? {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "suppressed_wakes", "action": "insert"}),
        );
        wake(orch, &generation.job_id).await;
    }
    Ok(())
}

pub(crate) async fn queue(
    owning: &LocalDb,
    job_id: &str,
    verification: &str,
    content: &str,
    outcome: &str,
) -> Result<bool, String> {
    let (id, job_id, verification, content) = (
        notice_id(verification),
        job_id.to_string(),
        verification.to_string(),
        content.to_string(),
    );
    let result = LateToolResult {
        detail_uri: Some(format!("cairn://inference/verifications/{verification}")),
        tool_use_id: None,
        summary: format!("inference verification {outcome}"),
        is_error: outcome != "passed",
    };
    let now = chrono::Utc::now().timestamp();
    owning
        .write(move |conn| {
            let (id, job_id, verification, content, result) = (
                id.clone(),
                job_id.clone(),
                verification.clone(),
                content.clone(),
                result.clone(),
            );
            Box::pin(async move {
                crate::messages::side_channel::queue_owed_notice_with_result(
                    conn,
                    &id,
                    &job_id,
                    SOURCE_KIND_INFERENCE_VERIFICATION,
                    &verification,
                    &content,
                    now,
                    Some(&result),
                )
                .await?;
                let mut rows = conn
                    .query(
                        "SELECT delivered_at IS NULL FROM suppressed_wakes WHERE id = ?1",
                        params![id.as_str()],
                    )
                    .await?;
                Ok(match rows.next().await? {
                    Some(row) => row.get::<i64>(0)? != 0,
                    None => false,
                })
            })
        })
        .await
        .map_err(|error| error.to_string())
}

async fn wake(orch: &Orchestrator, job_id: &str) {
    let (owned, job) = (orch.clone(), job_id.to_string());
    let nudged = tokio::task::spawn_blocking(move || {
        crate::messages::delivery::nudge_job_for_urgency(
            &owned,
            &job,
            crate::messages::queued::DeliveryUrgency::Queue,
        )
    })
    .await;
    match nudged {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => log::warn!(
            "inference: could not wake job {job_id} for its verification result: {error}"
        ),
        Err(error) => {
            log::warn!("inference: waking job {job_id} for its verification result failed: {error}")
        }
    }
}

fn gib(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / (1u64 << 30) as f64)
}

#[doc(hidden)]
pub fn notice(row: &VerificationRow, generation: &GenerationRow, run: Option<i64>) -> String {
    let mut out = format!(
        "Cairn: verification {id} of draft profile {profile} on pool {pool} {outcome}{reason}.\n- verification: cairn://inference/verifications/{id}",
        id = row.id,
        profile = row.profile,
        pool = row.pool,
        outcome = row.outcome,
        reason = row
            .reason
            .as_deref()
            .map(|reason| format!(": {reason}"))
            .unwrap_or_default(),
    );
    let mut measured = Vec::new();
    if let Some(ms) = row.load_ms {
        measured.push(startup_phrase(ms.max(0) as u64, row.timing.as_ref()));
    }
    if let Some(footprint) = &row.footprint {
        let per_machine = footprint
            .iter()
            .map(|(machine, bytes)| format!("{machine} {}", gib(*bytes)))
            .collect::<Vec<_>>()
            .join(", ");
        measured.push(format!("memory as the executor reported it: {per_machine}"));
    }
    if let Some(context) = row.context_tokens {
        measured.push(format!("context the engine reported: {context} tokens"));
    }
    if let Some(kv) = row.kv_tokens {
        measured.push(format!("KV cache: {kv} tokens"));
    }
    if let Some(ttft) = row.ttft_ms {
        measured.push(format!("time to first token {ttft} ms"));
    }
    if let Some(decode) = row.decode_tps {
        measured.push(format!("decode {decode:.1} tokens/s"));
    }
    if let Some(prefill) = row.prefill_tps {
        measured.push(format!("prefill {prefill:.1} tokens/s"));
    }
    if let Some(embed) = row.embed_tps {
        measured.push(format!("embedding {embed:.1} tokens/s"));
    }
    if let Some(decide) = row.decide_ms {
        measured.push(format!("decision latency {decide} ms"));
    }
    if let Some(version) = &row.engine_version {
        measured.push(format!("engine version {version}"));
    }
    if !measured.is_empty() {
        out.push_str(&format!("\n- recorded: {}", measured.join("; ")));
    }
    let state = if generation.is_open() {
        "open".to_string()
    } else {
        let why = generation
            .outcome
            .as_ref()
            .and_then(|outcome| outcome.get("why"))
            .and_then(serde_json::Value::as_str)
            .map(|why| format!(": {why}"))
            .unwrap_or_default();
        format!("ended {}{why}", generation.state)
    };
    out.push_str(&format!(
        "\n- generation: cairn://inference/generations/{} is {state}",
        generation.id
    ));
    if let Some(run) = run {
        out.push_str(&format!("\n- run: cairn://inference/runs/{run}"));
    }
    if generation.is_open() {
        out.push('\n');
        if row.outcome == "passed" {
            out.push_str(WRITE_PROFILE);
        } else if row.infrastructure_failure() {
            out.push_str(&reverify(&row.profile, &row.pool));
        } else {
            out.push_str(REDRAFT);
        }
    }
    out
}

#[doc(hidden)]
pub fn reverify(profile: &str, pool: &str) -> String {
    format!(
        "Cairn's side caused this failure, not your profile: the draft was not judged. Do not edit it. Verify the same draft again: patch cairn://inference/profiles/{profile} {{verify:{{pool:\"{pool}\"}}}}, then end your turn."
    )
}
