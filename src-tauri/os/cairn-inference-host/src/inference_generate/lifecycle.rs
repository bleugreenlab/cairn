use cairn_core::internal::orchestrator::inference_records::{
    digest, get_generation, list_generations, load_owned, load_verifications, select_generations,
    surface_of, GenerationRow, RUNNING, STARTING, VERIFIED,
};
use cairn_db::turso::params;
use cairn_inference::{DeploymentId, InferenceProfileId};
use serde_json::{json, Value};

use super::launch::{reconcile_starting, settle_starting, AGENT_MODE, LAUNCH_FAILED};
use super::promotion::{self};
use cairn_core::internal::orchestrator::inference::{
    load_inventory, now_ms, write_inventory_held, Authoring, Removals, INVENTORY,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};

pub const FAILED: &str = "failed";
pub const CANCELLED: &str = "cancelled";

const OUTCOMES: &[&str] = &["cannotRun", "gaveUp"];

const TERMINAL: &[&str] = &[
    VERIFIED,
    "cannotRun",
    "gaveUp",
    FAILED,
    CANCELLED,
    LAUNCH_FAILED,
];

#[doc(hidden)]
pub const UPGRADE_REASON: &str = "Cairn was upgraded, and profile generation no longer runs \
     as a workflow, so the workflow running this generation was stopped and not restarted";

fn is_open(state: &str) -> bool {
    state == RUNNING || state == STARTING
}

async fn proven(db: &LocalDb, generation: &GenerationRow) -> Result<Option<String>, String> {
    let Some(draft) = generation.draft_profile.as_deref() else {
        return Ok(None);
    };
    let Some(owned) = load_owned(db).await?.remove(draft) else {
        return Ok(None);
    };
    let Some(verification) = owned.promoted.clone() else {
        return Ok(None);
    };
    if owned.generation != generation.id {
        return Ok(None);
    }
    match generation.verification_id.as_deref() {
        Some(claimed) => {
            if claimed != verification
                || owned.revision != generation.draft_revision
                || generation.draft_digest.as_deref() != Some(owned.profile_digest.as_str())
            {
                return Ok(None);
            }
        }
        None if generation.mode == AGENT_MODE => return Ok(None),
        None => {}
    }
    let Some(row) = load_verifications(db)
        .await?
        .into_iter()
        .find(|row| row.id == verification)
    else {
        return Ok(None);
    };
    if row.outcome != "passed"
        || row.profile != draft
        || row.pool != generation.pool
        || row.profile_digest != owned.profile_digest
    {
        return Ok(None);
    }
    let inventory = load_inventory(db).await?;
    let Some(profile) = inventory.profiles.get(&InferenceProfileId::from(draft)) else {
        return Ok(None);
    };
    Ok(
        (digest(profile) == owned.profile_digest && surface_of(profile) == owned.surface_digest)
            .then_some(verification),
    )
}

pub async fn finalize_generation(
    db: &LocalDb,
    id: &str,
    requested: &str,
    outcome: Option<&Value>,
) -> Result<GenerationRow, String> {
    finalize(db, id, requested, outcome)
        .await
        .map(|(row, _)| row)
}

pub(crate) async fn finalize(
    db: &LocalDb,
    id: &str,
    requested: &str,
    outcome: Option<&Value>,
) -> Result<(GenerationRow, bool), String> {
    if !TERMINAL.contains(&requested) {
        return Err(format!(
            "a generation ends {}, not {requested}",
            TERMINAL.join(", ")
        ));
    }
    let missing = || format!("there is no generation {id}");
    let before = get_generation(db, id).await?.ok_or_else(missing)?;
    if is_open(&before.state) {
        // WHY: Promotion acquires INVENTORY itself; retry it before taking the lock.
        if let Some(verification) = before.verification_id.as_deref() {
            promotion::settle(db, verification).await?;
        }
    }
    let held = INVENTORY.lock().await;
    let generation = get_generation(db, id).await?.ok_or_else(missing)?;
    if !is_open(&generation.state) {
        let row = remove_left_draft(db, generation, &held).await?;
        return Ok((row, false));
    }
    let kept = proven(db, &generation).await?;
    if requested == VERIFIED && kept.is_none() {
        return Err(format!(
            "generation {id} has no verification pass of its current draft{} on pool {}; verification decides",
            generation
                .draft_profile
                .as_deref()
                .map(|draft| format!(" {draft}"))
                .unwrap_or_default(),
            generation.pool
        ));
    }
    let now = now_ms();
    let id_owned = id.to_string();
    let ended = match &kept {
        Some(verification) => {
            let startup = load_verifications(db)
                .await?
                .into_iter()
                .find(|row| row.id == *verification)
                .and_then(|row| row.timing);
            let mut recorded = match outcome.cloned() {
                Some(Value::Object(map)) => Value::Object(map),
                Some(other) => json!({ "detail": other }),
                None => json!({}),
            };
            recorded["outcome"] = json!(VERIFIED);
            recorded["verification"] = json!(verification);
            if let Some(startup) = startup {
                recorded["startup"] =
                    serde_json::to_value(startup).expect("start timings serialize");
            }
            if requested != VERIFIED {
                recorded["endedAs"] = json!(requested);
            }
            let recorded = recorded.to_string();
            db.write(move |conn| {
                let (id, recorded) = (id_owned.clone(), recorded.clone());
                Box::pin(async move {
                    let changed = conn
                        .execute(
                            "UPDATE inference_generations SET state = ?2, outcome_json = ?3, finished_at = ?4
                              WHERE id = ?1 AND state IN (?5, ?6)",
                            params![id.as_str(), VERIFIED, recorded.as_str(), now, RUNNING, STARTING],
                        )
                        .await?;
                    Ok(changed > 0)
                })
            })
            .await
        }
        None => {
            let recorded = outcome
                .cloned()
                .unwrap_or_else(|| json!({ "outcome": requested }))
                .to_string();
            let state = requested.to_string();
            db.write(move |conn| {
                let (id, recorded, state) = (id_owned.clone(), recorded.clone(), state.clone());
                Box::pin(async move {
                    let changed = conn
                        .execute(
                            "UPDATE inference_generations SET state = ?2, outcome_json = ?3, finished_at = ?4,
                                    profile_artifact_id = NULL, profile_revision = NULL,
                                    profile_surface_digest = NULL, profile_verification_id = NULL,
                                    profile_confirmed_at = NULL,
                                    cleanup_pending = (draft_profile IS NOT NULL)
                              WHERE id = ?1 AND state IN (?5, ?6)",
                            params![id.as_str(), state.as_str(), recorded.as_str(), now, RUNNING, STARTING],
                        )
                        .await?;
                    if changed > 0 {
                        conn.execute(
                            "UPDATE inference_generated_profiles SET active = 0 WHERE generation_id = ?1",
                            params![id.as_str()],
                        )
                        .await?;
                    }
                    Ok(changed > 0)
                })
            })
            .await
        }
    }
    .map_err(|error| error.to_string())?;
    let row = get_generation(db, id).await?.ok_or_else(missing)?;
    let row = remove_left_draft(db, row, &held).await?;
    Ok((row, ended))
}

async fn remove_left_draft(
    db: &LocalDb,
    generation: GenerationRow,
    held: &tokio::sync::MutexGuard<'_, ()>,
) -> Result<GenerationRow, String> {
    let Some(draft) = generation.draft_profile.clone() else {
        return Ok(generation);
    };
    if is_open(&generation.state) || generation.state == VERIFIED {
        return Ok(generation);
    }
    if proven(db, &generation).await?.is_some() {
        return Ok(generation);
    }
    let inventory = load_inventory(db).await?;
    let profile = InferenceProfileId::from(draft.as_str());
    let owner = load_owned(db)
        .await?
        .remove(&draft)
        .map(|owned| owned.generation);
    match owner.as_deref() {
        Some(owner) if owner != generation.id => {
            log::info!(
                "inference: generation {}'s draft {draft} now belongs to generation {owner}; \
                 forgetting the old pointer without removing it",
                generation.id
            );
            return forget_draft(db, &generation.id, &draft).await;
        }
        None if inventory.profiles.contains_key(&profile) => {
            log::warn!(
                "inference: generation {}'s draft {draft} has no ownership record, so it is \
                 not removed until one names this generation",
                generation.id
            );
            return mark_pending(db, &generation.id, &draft).await;
        }
        _ => {}
    }
    if inventory.profiles.contains_key(&profile) {
        let deployments: Vec<DeploymentId> = inventory
            .deployments
            .values()
            .filter(|deployment| deployment.profile == profile)
            .map(|deployment| deployment.id.clone())
            .collect();
        let removal = Authoring::Patch {
            upsert: None,
            remove: Removals {
                profiles: vec![profile],
                deployments,
                ..Removals::default()
            },
        };
        if let Err(why) = write_inventory_held(db, &removal, held).await {
            log::info!(
                "inference: generation {}'s draft {draft} stays until it can be removed: {why}",
                generation.id
            );
            return mark_pending(db, &generation.id, &draft).await;
        }
    }
    forget_draft(db, &generation.id, &draft).await
}

async fn mark_pending(db: &LocalDb, id: &str, draft: &str) -> Result<GenerationRow, String> {
    db.execute(
        "UPDATE inference_generations SET cleanup_pending = 1 WHERE id = ?1 AND draft_profile = ?2",
        params![id, draft],
    )
    .await
    .map_err(|error| error.to_string())?;
    get_generation(db, id)
        .await?
        .ok_or_else(|| format!("there is no generation {id}"))
}

async fn forget_draft(db: &LocalDb, id: &str, draft: &str) -> Result<GenerationRow, String> {
    db.execute(
        "UPDATE inference_generations SET draft_profile = NULL, cleanup_pending = 0
          WHERE id = ?1 AND draft_profile = ?2",
        params![id, draft],
    )
    .await
    .map_err(|error| error.to_string())?;
    get_generation(db, id)
        .await?
        .ok_or_else(|| format!("there is no generation {id}"))
}

#[doc(hidden)]
pub async fn retry_cleanup(db: &LocalDb) -> Result<usize, String> {
    let left = select_generations(
        db,
        "WHERE draft_profile IS NOT NULL AND state NOT IN ('running', 'starting', 'verified')",
        None,
    )
    .await?;
    let mut pending = 0;
    for generation in left {
        let held = INVENTORY.lock().await;
        let id = generation.id.clone();
        match remove_left_draft(db, generation, &held).await {
            Ok(row) if !row.cleanup_pending => {}
            Ok(_) => pending += 1,
            Err(error) => {
                log::warn!("inference: generation {id}'s draft could not be removed: {error}");
                pending += 1;
            }
        }
    }
    Ok(pending)
}

pub async fn verification_settled(db: &LocalDb, verification: &str) {
    if let Err(error) = settle_verification(db, verification).await {
        log::warn!("inference: verification {verification} could not be settled: {error}");
    }
}

#[derive(Debug, Default)]
pub(crate) struct Settlement {
    pub promoted: Option<String>,
}

pub(crate) async fn settle_verification(
    db: &LocalDb,
    verification: &str,
) -> Result<Settlement, String> {
    let settled = Settlement {
        promoted: promotion::settle(db, verification).await?,
    };
    retry_cleanup(db).await?;
    Ok(settled)
}

pub(crate) async fn end(
    orch: &Orchestrator,
    id: &str,
    requested: &str,
    outcome: Option<&Value>,
) -> Result<GenerationRow, String> {
    let (row, ended) = finalize(&orch.db.local, id, requested, outcome).await?;
    if ended {
        ended_here(orch, &row).await;
    }
    Ok(row)
}

pub async fn ended_here(orch: &Orchestrator, row: &GenerationRow) {
    if row.state != VERIFIED {
        if let Some(verification) = row.verification_id.as_deref() {
            let reason = format!("its generation {} ended {}", row.id, row.state);
            if let Err(error) =
                crate::inference_verify::cancel_if_running(orch, verification, &reason).await
            {
                log::warn!(
                    "inference: cancelling generation {}'s verification {verification} failed: {error}",
                    row.id
                );
            }
        }
    }
    if !row.job_id.is_empty() {
        withdraw_questions(orch, &row.job_id).await;
    }
    super::trial::settle(orch).await;
    announce(orch);
    crate::inference_run::spawn_reconcile(orch);
}

pub(crate) fn announce(orch: &Orchestrator) {
    orch.notifier.emit_change("inference_generations");
    cairn_core::internal::orchestrator::inference_catalog::invalidate(orch);
}

pub async fn record_outcome(
    db: &LocalDb,
    caller_job: &str,
    id: &str,
    outcome: &Value,
) -> Result<(String, GenerationRow), String> {
    let generation = get_generation(db, id)
        .await?
        .ok_or_else(|| format!("there is no generation {id}"))?;
    if generation.job_id.is_empty() || generation.job_id != caller_job {
        return Err("only the generation's own agent reports its outcome".into());
    }
    if !generation.is_open() {
        return Err(format!(
            "generation {id} has already ended {}",
            generation.state
        ));
    }
    let said = outcome.get("outcome").and_then(Value::as_str);
    if said == Some(VERIFIED) {
        return Err(
            "outcome.outcome is cannotRun or gaveUp, never verified: confirming your profile saves it. Once verification passes, write cairn:~/profile {} for the operator to confirm".into(),
        );
    }
    let state = said
        .filter(|state| OUTCOMES.contains(state))
        .ok_or_else(|| format!("outcome.outcome is one of {}", OUTCOMES.join(", ")))?;
    let (ended, now) = finalize(db, id, state, Some(outcome)).await?;
    if !now {
        return Err(format!(
            "generation {id} ended {} while this was recorded",
            ended.state
        ));
    }
    Ok((summary(&generation, &ended), ended))
}

fn summary(before: &GenerationRow, ended: &GenerationRow) -> String {
    let id = &ended.id;
    if ended.state == VERIFIED {
        return format!(
            "Generation {id} verified profile {}, which is kept.",
            ended.draft_profile.as_deref().unwrap_or_default()
        );
    }
    let mut said = format!("Generation {id} ended {}.", ended.state);
    match (before.draft_profile.as_deref(), &ended.draft_profile) {
        (Some(draft), None) => said.push_str(&format!(" Removed its draft profile {draft}.")),
        (_, Some(draft)) => said.push_str(&format!(
            " Its draft profile {draft} is removed once the verification holding it ends."
        )),
        (None, None) => {}
    }
    said
}

pub async fn cancel(orch: &Orchestrator, id: &str) -> Result<String, String> {
    let generation = get_generation(&orch.db.local, id)
        .await?
        .ok_or_else(|| format!("there is no generation {id}"))?;
    if !is_open(&generation.state) {
        return Err(format!(
            "generation {id} has already ended {}",
            generation.state
        ));
    }
    if !generation.job_id.is_empty() {
        if generation.mode == AGENT_MODE {
            let (stopper, job_id) = (orch.clone(), generation.job_id.clone());
            let stopped = tokio::task::spawn_blocking(move || {
                cairn_core::internal::orchestrator::lifecycle::operator_stop_job(
                    &stopper,
                    &job_id,
                    cairn_core::internal::orchestrator::lifecycle::StopOrigin::Cairn,
                )
            })
            .await
            .map_err(|error| error.to_string())?;
            if let Err(error) = stopped {
                log::warn!("inference: stopping generation {id}'s agent failed: {error}");
            }
        } else if let Err(error) =
            cairn_core::internal::orchestrator::lifecycle::stop_workflow(orch, &generation.job_id)
                .await
        {
            log::warn!("inference: stopping generation {id}'s workflow failed: {error}");
        }
    }
    let outcome = json!({ "outcome": CANCELLED, "why": "the operator cancelled it" });
    let ended = end(orch, id, CANCELLED, Some(&outcome)).await?;
    Ok(format!(
        "Cancelled generation {id}. {}",
        summary(&generation, &ended)
    ))
}

async fn job_status(orch: &Orchestrator, job_id: &str) -> Result<Option<String>, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    db.query_opt(
        "SELECT status FROM jobs WHERE id = ?1",
        params![job_id],
        |row| row.text(0),
    )
    .await
    .map_err(|error| error.to_string())
}

fn is_terminal_job(status: &str) -> bool {
    matches!(status, "complete" | "failed" | "cancelled")
}

async fn open_for_job(orch: &Orchestrator, job_id: &str) -> Result<Option<GenerationRow>, String> {
    if job_id.is_empty() {
        return Ok(None);
    }
    cairn_core::internal::orchestrator::inference_records::open_generation_for_job(
        &orch.db.local,
        job_id,
    )
    .await
}

async fn starting_for_job(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Option<GenerationRow>, String> {
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let execution = db
        .query_opt(
            "SELECT execution_id FROM jobs WHERE id = ?1",
            params![job_id],
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| error.to_string())?
        .flatten();
    let Some(execution) = execution else {
        return Ok(None);
    };
    Ok(select_generations(
        &orch.db.local,
        "WHERE execution_id = ?1 AND state = 'starting'",
        Some(execution),
    )
    .await?
    .pop())
}

async fn settle_unbound(orch: &Orchestrator, job_id: &str) -> Result<(), String> {
    if job_id.is_empty() {
        return Ok(());
    }
    let Some(generation) = starting_for_job(orch, job_id).await? else {
        return Ok(());
    };
    if settle_starting(orch, &generation).await? {
        announce(orch);
    }
    Ok(())
}

#[doc(hidden)]
pub async fn job_ended(orch: &Orchestrator, job_id: &str) -> Result<(), String> {
    let Some(generation) = open_for_job(orch, job_id).await? else {
        return settle_unbound(orch, job_id).await;
    };
    let Some(status) = job_status(orch, job_id)
        .await?
        .filter(|status| is_terminal_job(status))
    else {
        return Ok(());
    };
    let outcome = json!({
        "outcome": FAILED,
        "why": format!("its agent's job ended {status} without reporting an outcome"),
    });
    end(orch, &generation.id, FAILED, Some(&outcome)).await?;
    Ok(())
}

#[doc(hidden)]
pub async fn operator_stopped(orch: &Orchestrator, job_id: &str) -> Result<(), String> {
    let Some(generation) = open_for_job(orch, job_id).await? else {
        return settle_unbound(orch, job_id).await;
    };
    let outcome = json!({
        "outcome": CANCELLED,
        "why": "the operator stopped its agent. The conversation stays open to messages; start a new generation from Settings > Inference to generate again",
    });
    end(orch, &generation.id, CANCELLED, Some(&outcome)).await?;
    Ok(())
}

pub async fn issue_resolved(orch: &Orchestrator, issue_id: &str) -> Result<(), String> {
    let open = select_generations(
        &orch.db.local,
        "WHERE issue_id = ?1 AND state IN ('running', 'starting')",
        Some(issue_id.to_string()),
    )
    .await?;
    for generation in open {
        let outcome = json!({ "outcome": CANCELLED, "why": "its issue was resolved" });
        end(orch, &generation.id, CANCELLED, Some(&outcome)).await?;
    }
    Ok(())
}

fn spawn_hook<F, Fut>(orch: &Orchestrator, job_id: &str, what: &'static str, hook: F)
where
    F: FnOnce(Orchestrator, String) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<(), String>> + Send + 'static,
{
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        log::warn!("inference: no runtime to settle job {job_id}'s generation after {what}");
        return;
    };
    let (orch, job_id) = (orch.clone(), job_id.to_string());
    cairn_common::task::spawn_on(&handle, async move {
        let id = job_id.clone();
        if let Err(error) = hook(orch, job_id).await {
            log::warn!("inference: settling job {id}'s generation after {what} failed: {error}");
        }
    });
}

pub fn after_job_ended(orch: &Orchestrator, job_id: &str) {
    spawn_hook(orch, job_id, "its job ended", |orch, job_id| async move {
        job_ended(&orch, &job_id).await
    });
}

pub fn after_operator_stop(orch: &Orchestrator, job_id: &str) {
    spawn_hook(
        orch,
        job_id,
        "an operator stop",
        |orch, job_id| async move { operator_stopped(&orch, &job_id).await },
    );
}

pub async fn withdraw_questions(orch: &Orchestrator, job_id: &str) {
    let Ok(db) = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id).await else {
        return;
    };
    let job_id = job_id.to_string();
    let now = chrono::Utc::now().timestamp();
    let process_state = orch.process_state.clone();
    let result = db
        .write(move |conn| {
            let job_id = job_id.clone();
            let process_state = process_state.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT p.id FROM prompts p JOIN runs r ON p.run_id = r.id \
                         WHERE r.job_id = ?1 AND p.response IS NULL AND p.withdrawn_at IS NULL",
                        (job_id.as_str(),),
                    )
                    .await?;
                let mut ids = Vec::new();
                while let Some(row) = rows.next().await? {
                    ids.push(row.text(0)?);
                }
                drop(rows);
                let mut forwards = cairn_core::authorization::prompts::MootedForwards::default();
                for id in &ids {
                    let (_, mooted) = cairn_core::authorization::prompts::withdraw_prompt_conn(
                        conn,
                        id,
                        cairn_core_base::handoff::WithdrawalCause::OperatorStop,
                        now,
                        &process_state,
                    )
                    .await?;
                    forwards.extend(mooted);
                }
                Ok((ids, forwards))
            })
        })
        .await;
    match result {
        Ok((ids, forwards)) => {
            forwards.deliver(orch, &db).await;
            for id in ids {
                let change =
                    cairn_core::internal::notify::prompt_db_change_for_id(&db, &id, "update").await;
                let _ = orch.services.emitter.emit("db-change", change);
            }
        }
        Err(error) => {
            log::warn!("inference: withdrawing an ended generation's questions failed: {error}")
        }
    }
}

pub async fn reconcile_on_startup(orch: &Orchestrator) -> Result<(), String> {
    let db = &orch.db.local;
    let mut failures = Vec::new();
    if let Err(error) = promotion::reconcile(db).await {
        failures.push(format!("settling unpromoted passes: {error}"));
    }
    match list_generations(db).await {
        Ok(generations) => {
            for generation in generations {
                if generation.mode == AGENT_MODE {
                    continue;
                }
                let retired = if is_open(&generation.state) {
                    retire_legacy(orch, &generation).await
                } else {
                    annotate_retired(orch, &generation).await
                };
                if let Err(error) = retired {
                    failures.push(format!("retiring generation {}: {error}", generation.id));
                }
            }
        }
        Err(error) => failures.push(format!("listing generations: {error}")),
    }
    if let Err(error) = reconcile_starting(orch).await {
        failures.push(format!("settling starting generations: {error}"));
    }
    match select_generations(
        db,
        "WHERE mode = ?1 AND state = 'running' AND job_id != ''",
        Some(AGENT_MODE.to_string()),
    )
    .await
    {
        Ok(bound) => {
            for generation in bound {
                if let Err(error) = end_if_job_gone(orch, &generation).await {
                    failures.push(format!("ending generation {}: {error}", generation.id));
                }
                if let Err(error) = retire_profileless(orch, &generation).await {
                    failures.push(format!("retiring generation {}: {error}", generation.id));
                }
            }
        }
        Err(error) => failures.push(format!("listing bound generations: {error}")),
    }
    if let Err(error) = retry_cleanup(db).await {
        failures.push(format!("retrying draft removals: {error}"));
    }
    announce(orch);
    if failures.is_empty() {
        Ok(())
    } else {
        Err(failures.join("; "))
    }
}

async fn end_if_job_gone(orch: &Orchestrator, generation: &GenerationRow) -> Result<(), String> {
    let why = match job_status(orch, &generation.job_id).await?.as_deref() {
        None => "its agent's job no longer exists".to_string(),
        Some(status) if is_terminal_job(status) => {
            format!("its agent's job ended {status} without reporting an outcome")
        }
        Some(_) => return Ok(()),
    };
    let outcome = json!({ "outcome": FAILED, "why": why });
    end(orch, &generation.id, FAILED, Some(&outcome)).await?;
    Ok(())
}

pub(crate) const PROFILELESS_REASON: &str =
    "profile generation now ends in a profile you confirm; regenerate to continue";

async fn retire_profileless(orch: &Orchestrator, generation: &GenerationRow) -> Result<(), String> {
    let Some(execution_id) = generation.execution_id.as_deref() else {
        return Ok(());
    };
    if !is_open(
        &get_generation(&orch.db.local, &generation.id)
            .await?
            .map_or_else(String::new, |row| row.state),
    ) {
        return Ok(());
    }
    let owning = cairn_core_base::routing::owning_db_for_project(&orch.db, &generation.project_id)
        .await
        .map_err(|error| error.to_string())?;
    if super::launch::ends_in_profile(&owning, execution_id).await != Some(false) {
        return Ok(());
    }
    let outcome = json!({ "outcome": CANCELLED, "why": PROFILELESS_REASON });
    let (row, ended) = finalize(&orch.db.local, &generation.id, CANCELLED, Some(&outcome)).await?;
    if !ended {
        return Ok(());
    }
    ended_here(orch, &row).await;
    let (stopper, job_id) = (orch.clone(), generation.job_id.clone());
    let stopped = tokio::task::spawn_blocking(move || {
        cairn_core::internal::orchestrator::lifecycle::operator_stop_job(
            &stopper,
            &job_id,
            cairn_core::internal::orchestrator::lifecycle::StopOrigin::Cairn,
        )
    })
    .await
    .map_err(|error| error.to_string())?;
    if let Err(error) = stopped {
        log::warn!(
            "inference: stopping generation {}'s agent failed: {error}",
            generation.id
        );
    }
    if let Some(issue_id) = generation.issue_id.as_deref() {
        let note = cairn_core_base::issues::comments::create(
            &owning,
            &*orch.services.clock,
            cairn_core::models::CreateComment {
                issue_id: issue_id.to_string(),
                content: format!(
                    "Cairn was upgraded, and {PROFILELESS_REASON}. Generation `{id}` was \
                     cancelled and its unconfirmed draft removed. To generate a profile for \
                     `{model}` on pool `{pool}`, start a new generation from Settings > Inference.",
                    id = generation.id,
                    model = generation.model,
                    pool = generation.pool,
                ),
                source: cairn_core::models::CommentSource::Agent,
            },
        )
        .await;
        if let Err(error) = note {
            log::warn!(
                "inference: generation {}'s issue could not be told it was retired: {error}",
                generation.id
            );
        }
        orch.notifier.emit_change("comments");
    }
    Ok(())
}

pub async fn reconcile_generations_on_startup(orch: &Orchestrator) {
    if let Err(error) = reconcile_on_startup(orch).await {
        log::warn!("inference: reconciling generations at startup failed: {error}");
    }
}

async fn retire_legacy(orch: &Orchestrator, generation: &GenerationRow) -> Result<(), String> {
    if !generation.job_id.is_empty() {
        fence_workflow(orch, &generation.job_id).await?;
        withdraw_questions(orch, &generation.job_id).await;
    }
    let outcome = json!({ "outcome": FAILED, "why": UPGRADE_REASON, "upgrade": true });
    let ended = finalize_generation(&orch.db.local, &generation.id, FAILED, Some(&outcome)).await?;
    annotate_retired(orch, &ended).await
}

async fn fence_workflow(orch: &Orchestrator, job_id: &str) -> Result<(), String> {
    orch.db
        .local
        .execute(
            "DELETE FROM workflow_run WHERE job_id = ?1",
            params![job_id],
        )
        .await
        .map_err(|error| error.to_string())?;
    let owning = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
        .await
        .map_err(|error| error.to_string())?;
    let job_id = job_id.to_string();
    let now = chrono::Utc::now().timestamp();
    owning
        .write(move |conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                conn.execute(
                    "UPDATE turns SET state = 'interrupted', ended_at = ?1, updated_at = ?1
                      WHERE job_id = ?2 AND state = 'running'",
                    params![now, job_id.as_str()],
                )
                .await?;
                conn.on_commit(cairn_db::admission_hint::evidence_changed);
                let mut rows = conn
                    .query(
                        "UPDATE turns SET state = 'failed', ended_at = ?1, updated_at = ?1
                          WHERE job_id = ?2 AND state = 'pending' RETURNING id",
                        params![now, job_id.as_str()],
                    )
                    .await?;
                let mut failed = Vec::new();
                while let Some(row) = rows.next().await? {
                    failed.push(row.text(0)?);
                }
                drop(rows);
                for turn_id in &failed {
                    use cairn_db::stored_status::notifications as stored;
                    let _ =
                        stored::turn_state_written(conn, turn_id, stored::FailureOwner::Operator)
                            .await?;
                }
                conn.on_commit(cairn_db::admission_hint::evidence_changed);
                conn.execute(
                    "UPDATE runs SET status = 'exited', exit_reason = 'inference_generation_retired',
                            exited_at = ?1, updated_at = ?1
                      WHERE job_id = ?2 AND status NOT IN ('exited', 'failed', 'complete', 'completed')",
                    params![now, job_id.as_str()],
                )
                .await?;
                let ended = conn
                    .execute(
                        "UPDATE jobs SET status = 'failed', updated_at = ?1
                          WHERE id = ?2 AND status NOT IN ('complete', 'failed', 'cancelled')",
                        params![now, job_id.as_str()],
                    )
                    .await?;
                if ended > 0 {
                    let _ = cairn_db::stored_status::notifications::job_status_written(
                        conn, &job_id, "failed",
                    )
                    .await?;
                }
                let _ = cairn_db::stored_status::jobs::set_no_turn_running(conn, &job_id, now)
                    .await?;
                Ok(())
            })
        })
        .await
        .map_err(|error| error.to_string())
}

async fn annotate_retired(orch: &Orchestrator, generation: &GenerationRow) -> Result<(), String> {
    let Some(outcome) = generation.outcome.as_ref() else {
        return Ok(());
    };
    if outcome.get("upgrade") != Some(&json!(true)) || outcome.get("annotated").is_some() {
        return Ok(());
    }
    let mut annotated = outcome.clone();
    annotated["annotated"] = json!(true);
    if let Some(issue_id) = generation.issue_id.as_deref() {
        let owning = cairn_core_base::issues::queries::owning_db_for_issue(&orch.db, issue_id)
            .await
            .map_err(|error| error.to_string())?;
        let exists = owning
            .query_opt(
                "SELECT 1 FROM issues WHERE id = ?1",
                params![issue_id],
                |row| row.i64(0),
            )
            .await
            .map_err(|error| error.to_string())?
            .is_some();
        if exists {
            post_retirement_note(orch, &owning, issue_id, generation).await?;
        } else {
            log::info!(
                "inference: retired generation {}'s issue {issue_id} no longer exists; no note is owed",
                generation.id
            );
            annotated["issueMissing"] = json!(true);
        }
    }
    orch.db
        .local
        .execute(
            "UPDATE inference_generations SET outcome_json = ?2 WHERE id = ?1",
            params![generation.id.as_str(), annotated.to_string()],
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

async fn post_retirement_note(
    orch: &Orchestrator,
    owning: &LocalDb,
    issue_id: &str,
    generation: &GenerationRow,
) -> Result<(), String> {
    let kept = match (
        generation.state.as_str(),
        generation.draft_profile.as_deref(),
    ) {
        (VERIFIED, Some(draft)) => {
            format!(" Its draft profile `{draft}` had already passed verification, so it is kept.")
        }
        _ => " Its unverified draft, if it wrote one, was removed.".to_string(),
    };
    let content = format!(
        "{UPGRADE_REASON} (generation `{id}`).{kept} To generate a profile for `{model}` on \
         pool `{pool}`, start a new generation from Settings > Inference: it runs as an \
         ordinary issue whose agent you can watch and message.",
        id = generation.id,
        model = generation.model,
        pool = generation.pool,
    );
    cairn_core_base::issues::comments::create(
        owning,
        &*orch.services.clock,
        cairn_core::models::CreateComment {
            issue_id: issue_id.to_string(),
            content,
            source: cairn_core::models::CommentSource::Agent,
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    Ok(())
}
