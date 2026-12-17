//! The orchestrator's settlement of a verification: the one place a stored
//! verification outcome becomes observable.
//!
//! [`lifecycle::settle_verification`] is the database's half: it promotes a
//! pass whose profile the operator already confirmed and retries pending
//! draft removals, and it is idempotent. Settling ends no generation, pass or
//! fail: a pass's notice tells the agent to write the profile the operator
//! confirms, a failure the profile caused tells it to write a revised draft,
//! and a failure the infrastructure caused tells it to verify the same draft
//! again. [`settle`] runs it and then does what only the orchestrator can:
//! tells Settings and refreshes what the model catalog offers, delivers the
//! result to the generation's bound agent, and moves runs on. Normal completion,
//! an early failure, boot recovery and startup replay all come through here,
//! so none of them can promote a profile the catalog never hears about, or
//! end a verification its agent is never told of.
//!
//! The agent's result is a notice in its own words, Cairn's sentence about the
//! verification, never a message from anyone: a `suppressed_wakes` row keyed
//! by the verification (`inference-verification:<id>`), written once however
//! often settlement repeats, then a nudge. A crash between the two leaves the
//! row undelivered, and [`replay`] nudges it again at startup; a crash before
//! the row leaves it missing, and [`replay`] writes it. Every settled
//! verification of a generation's draft is reported, pass or fail.

use cairn_db::turso::params;

use super::{get_generation, lifecycle, GenerationRow};
use crate::orchestrator::inference_verify::{
    load_verification, load_verifications, VerificationRow,
};
use crate::orchestrator::inference_wording::startup_phrase;
use crate::orchestrator::wakes::{
    FACT_KIND_MESSAGE, NOTICE_DELIVERY_HORIZON_SECS, SOURCE_KIND_INFERENCE_VERIFICATION,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::LocalDb;

/// What a pass of an open generation's draft tells its agent to do next.
pub(crate) const WRITE_PROFILE: &str = "Passed. Write `cairn:~/profile {}` as the only item of its write; Cairn renders it from this verification for the operator to confirm. Then end your turn.";

/// What a failure the profile caused tells its agent to do next.
pub(crate) const REDRAFT: &str = "The profile caused this failure. Change what caused it and submit a revised draft; this revision cannot be verified again. If further drafts would only be guesses, end the generation `gaveUp`.";

/// The notice row verification `id`'s result is queued under.
pub(crate) fn notice_id(verification: &str) -> String {
    format!("inference-verification:{verification}")
}

/// Settle verification `verification` once its outcome is stored. Logs rather
/// than raises: the outcome stands either way, and startup settles again.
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

/// Deliver every settlement still owed: each verification of a generation's
/// draft that ended within the notice horizon is settled again (settling
/// repeats nothing) and its result queued if it never was, and every result
/// still undelivered is nudged.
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

/// Queue verification `verification`'s result for its generation's bound
/// agent unless it already is, and wake the agent while it is undelivered.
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
    // Cancelled because its generation ended: the agent was stopped or gave
    // up, and has nothing to do with the news but be woken by it.
    if row.outcome == crate::orchestrator::inference_verify::CANCELLED && !generation.is_open() {
        return Ok(());
    }
    let run = crate::orchestrator::inference_run::run_of_verification(&orch.db.local, &row).await?;
    let content = notice(&row, &generation, run);
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, &generation.job_id)
        .await
        .map_err(|error| error.to_string())?;
    if queue(&owning, &generation.job_id, &row.id, &content).await? {
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "suppressed_wakes", "action": "insert"}),
        );
        wake(orch, &generation.job_id).await;
    }
    Ok(())
}

/// Write the result's notice row once; whether it is still undelivered.
pub(crate) async fn queue(
    owning: &LocalDb,
    job_id: &str,
    verification: &str,
    content: &str,
) -> Result<bool, String> {
    let (id, job_id, verification, content) = (
        notice_id(verification),
        job_id.to_string(),
        verification.to_string(),
        content.to_string(),
    );
    let detail = format!("cairn://inference/verifications/{verification}");
    let now = chrono::Utc::now().timestamp();
    owning
        .write(move |conn| {
            let (id, job_id, verification, content, detail) = (
                id.clone(),
                job_id.clone(),
                verification.clone(),
                content.clone(),
                detail.clone(),
            );
            Box::pin(async move {
                conn.execute(
                    "INSERT OR IGNORE INTO suppressed_wakes
                       (id, subscription_id, job_id, source_kind, source_ref, fact_kind,
                        occurrences, latest_detail_uri, content, created_at, updated_at, delivered_at)
                     VALUES (?1, NULL, ?2, ?3, ?4, ?5, 1, ?6, ?7, ?8, ?8, NULL)",
                    params![
                        id.as_str(),
                        job_id.as_str(),
                        SOURCE_KIND_INFERENCE_VERIFICATION,
                        verification.as_str(),
                        FACT_KIND_MESSAGE,
                        detail.as_str(),
                        content.as_str(),
                        now
                    ],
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

/// Wake `job_id` for its owed result, if it is idle; a job busy with a turn
/// takes it at its next tool boundary.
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

/// Cairn's sentence about how verification `row` of `generation`'s draft
/// ended, what it recorded, and where the generation and its run now stand.
/// Measurements are named for what they are: the engine load is the load time,
/// and a first start's weight download is a separate, one-time figure.
pub(crate) fn notice(
    row: &VerificationRow,
    generation: &GenerationRow,
    run: Option<i64>,
) -> String {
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

/// What a failure the infrastructure caused tells its agent to do next: the
/// draft was not judged, so the same draft is verified again as it stands.
pub(crate) fn reverify(profile: &str, pool: &str) -> String {
    format!(
        "Cairn's side caused this failure, not your profile: the draft was not judged. Do not edit it. Verify the same draft again: patch cairn://inference/profiles/{profile} {{verify:{{pool:\"{pool}\"}}}}, then end your turn."
    )
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use cairn_inference::control::FailureCause;

    use super::*;

    fn generation(state: &str, attempts: i64) -> GenerationRow {
        GenerationRow {
            id: "g".into(),
            project_id: "p".into(),
            issue_id: None,
            job_id: "job".into(),
            mode: "agent".into(),
            execution_id: None,
            attempts,
            draft_revision: attempts,
            draft_digest: None,
            verification_id: Some("v".into()),
            cleanup_pending: false,
            node_uri: "cairn://p/x/1/1/profiler".into(),
            model: "org/Model".into(),
            pool: "box".into(),
            state: state.into(),
            draft_profile: Some("d".into()),
            draft_written_at: None,
            profile_artifact_id: None,
            profile_revision: None,
            profile_surface_digest: None,
            profile_verification_id: None,
            profile_confirmed_at: None,
            hardware: BTreeMap::new(),
            outcome: None,
            started_at: 0,
            finished_at: None,
        }
    }

    fn verification(outcome: &str, reason: Option<&str>) -> VerificationRow {
        VerificationRow {
            id: "v".into(),
            profile: "d".into(),
            profile_digest: String::new(),
            pool: "box".into(),
            deployment: "d-box".into(),
            machines: vec!["box".into()],
            requested_by: "agent".into(),
            started_at: 0,
            finished_at: Some(1),
            outcome: outcome.into(),
            stage: "done".into(),
            reason: reason.map(str::to_string),
            load_ms: Some(524_000),
            footprint: Some(BTreeMap::from([("box".to_string(), 16u64 << 30)])),
            footprint_source: None,
            timing: None,
            context_tokens: Some(131_072),
            endpoint_max_tokens: None,
            kv_tokens: None,
            ttft_ms: Some(210),
            decode_tps: Some(41.5),
            prefill_tps: None,
            embed_tps: None,
            decide_ms: None,
            engine_version: None,
            generation_id: Some("g".into()),
            run_id: Some(3),
            created_deployment: true,
            cause: None,
        }
    }

    #[test]
    fn a_pass_tells_its_agent_what_it_recorded_where_the_generation_stands_and_to_write_its_profile(
    ) {
        let said = notice(
            &verification("passed", None),
            &generation("running", 1),
            Some(3),
        );
        assert!(
            said.starts_with("Cairn: verification v of draft profile d on pool box passed."),
            "{said}"
        );
        assert!(said.contains("cairn://inference/verifications/v"), "{said}");
        assert!(
            said.contains("8m 44s from start to healthy, not split into weight download and engine load, so not a load time"),
            "an unsplit start is never passed off as a load time: {said}"
        );
        assert!(
            said.contains("memory as the executor reported it: box 16.0 GiB"),
            "{said}"
        );
        assert!(
            said.contains("context the engine reported: 131072 tokens"),
            "{said}"
        );
        assert!(
            said.contains("cairn://inference/generations/g is open\n"),
            "a pass ends nothing: {said}"
        );
        assert!(!said.contains(" of 3"), "no submission budget: {said}");
        assert!(said.contains("- run: cairn://inference/runs/3"), "{said}");
        assert!(said.ends_with(WRITE_PROFILE), "{said}");
        assert!(
            !notice(
                &verification("failed", Some("oom")),
                &generation("running", 1),
                None
            )
            .contains("cairn:~/profile"),
            "only a pass asks for the profile"
        );
    }

    #[test]
    fn a_split_start_reports_engine_load_as_the_load_time_and_the_download_apart() {
        let mut row = verification("passed", None);
        row.load_ms = Some(162_000);
        row.timing = Some(cairn_common::executor_protocol::StartTiming {
            total_ms: 162_000,
            download_ms: 140_000,
            prepare_ms: 9_000,
            engine_load_ms: Some(13_000),
            weights: cairn_common::executor_protocol::WeightTotals {
                transferred: 5_136_696_107,
                ..Default::default()
            },
            ..Default::default()
        });
        let said = notice(&row, &generation("verified", 1), None);
        assert!(
            said.contains("engine load 13s (the load time: start to healthy with the weights already on the machines)"),
            "{said}"
        );
        assert!(
            said.contains("weight download 5.1 GB in 2m 20s, one-time: a first download onto the machines, not part of a load"),
            "{said}"
        );
        assert!(
            said.contains("2m 42s from start to healthy in all"),
            "{said}"
        );
        assert!(!said.contains("load 162s"), "{said}");
    }

    #[test]
    fn a_profile_failure_asks_for_a_revised_draft_whatever_the_count() {
        let mut row = verification("failed", Some("out of memory"));
        row.cause = Some(FailureCause::Profile);
        let said = notice(&row, &generation("running", 5), None);
        assert!(
            said.contains("on pool box failed: out of memory."),
            "{said}"
        );
        assert!(said.contains("is open\n"), "{said}");
        assert!(said.ends_with(REDRAFT), "{said}");
        assert!(!said.contains("- run:"), "{said}");
        let mut unclassified = verification("failed", Some("engine exited"));
        unclassified.cause = None;
        assert!(
            notice(&unclassified, &generation("running", 1), None).ends_with(REDRAFT),
            "a failure recorded before causes were reads as the profile's"
        );
    }

    #[test]
    fn an_infrastructure_failure_asks_to_verify_the_same_draft_again() {
        for outcome in ["failed", "cancelled"] {
            let mut row = verification(outcome, Some("orch restarted"));
            row.cause = Some(FailureCause::Infrastructure);
            let said = notice(&row, &generation("running", 1), None);
            assert!(said.ends_with(&reverify("d", "box")), "{said}");
            assert!(said.contains("Do not edit it"), "{said}");
            assert!(!said.contains(REDRAFT), "{said}");
        }
    }
}
