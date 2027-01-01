use std::collections::BTreeSet;
use std::sync::Arc;
use std::thread;

use cairn_models::wire::ProviderRefusal;

use super::*;
use crate::agent_process::process::ProcessTurnOwner;
use crate::execution::model_selection::SelectionRecord;
use crate::models::{TurnEndReason, TurnState};
use crate::orchestrator::lifecycle::ProcessAfterTurn;

const PROVIDER_REFUSAL_FAILOVER_OWED_SECS: i64 = 120;
const PROVIDER_REFUSAL_EXIT_REASON: &str = "provider_refusal";
const MAX_REFUSAL_CHAIN_HOPS: usize = 32;

pub(crate) fn is_eligible_for_refusal_failover(job: &DbJob) -> bool {
    if is_workflow_agent_config(job.agent_config_id.as_deref()) {
        return false;
    }
    if job.parent_job_id.is_some() {
        return true;
    }
    if job.thread_id.is_some() {
        return false;
    }
    job.issue_id.is_some() || job.execution_id.is_some()
}

pub fn refused_providers_for_turn_chain(
    db: &Arc<LocalDb>,
    head_turn_id: &str,
    current_provider: &str,
) -> Result<BTreeSet<String>, String> {
    let mut refused = BTreeSet::new();
    let normalized = current_provider.trim().to_ascii_lowercase();
    if !normalized.is_empty() {
        refused.insert(normalized);
    }
    let start_id = head_turn_id.to_string();
    let chain = run_db({
        let db = db.clone();
        async move {
            db.read(|conn| {
                let start_id = start_id.clone();
                Box::pin(async move {
                    let mut providers = Vec::new();
                    let mut turn_id = Some(start_id);
                    for _ in 0..MAX_REFUSAL_CHAIN_HOPS {
                        let Some(id) = turn_id else {
                            break;
                        };
                        let mut rows = conn
                            .query(
                                "SELECT t.start_reason, t.predecessor_id, s.backend
                                   FROM turns t
                                   LEFT JOIN sessions s ON s.id = t.session_id
                                  WHERE t.id = ?1",
                                (id.as_str(),),
                            )
                            .await?;
                        let Some(row) = rows.next().await? else {
                            break;
                        };
                        let start_reason = row.text(0)?;
                        let predecessor_id = row.opt_text(1)?;
                        if let Some(backend) = row.opt_text(2)? {
                            let backend = backend.trim().to_ascii_lowercase();
                            if !backend.is_empty() {
                                providers.push(backend);
                            }
                        }
                        if start_reason != TurnStartReason::Retry.to_string() {
                            break;
                        }
                        turn_id = predecessor_id;
                    }
                    Ok::<_, DbError>(providers)
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    refused.extend(chain);
    Ok(refused)
}

pub(crate) fn refusal_failover_notice(
    refused_provider: &str,
    refused_model: &str,
    refusal: &ProviderRefusal,
    target_provider: &str,
    target_model: &str,
) -> String {
    format!(
        "Provider refusal on {refused_provider} ({refused_model}): {}. Rolling over to {target_provider}/{target_model} with a transcript digest.",
        refusal.kind.summary()
    )
}

pub(crate) fn refusal_continuation_note(
    refused_provider: &str,
    refusal: &ProviderRefusal,
) -> String {
    format!(
        "The previous provider ({refused_provider}) refused this turn ({}). Its response was cut off. A step in it with no recorded result may or may not have taken effect, so check before repeating it. Complete the interrupted request now, continuing from the conversation digest above without repeating tool calls that have already completed.",
        refusal.kind.summary()
    )
}

pub struct RefusalFailoverPlan {
    pub job: DbJob,
    pub session_id: String,
    pub cairn_turn_id: String,
    pub excluded_providers: BTreeSet<String>,
    pub next_selection: SelectionRecord,
}

pub struct PreparedRefusalFailover {
    pub plan: RefusalFailoverPlan,
    pub retry_turn_id: String,
    pub continuation_note: String,
    target_label: String,
}

fn load_failover_target(
    run_db_ref: &Arc<LocalDb>,
    run_id: &str,
    cairn_turn_id: &str,
) -> Result<Option<(DbJob, String)>, String> {
    let job_and_session = run_db({
        let db = run_db_ref.clone();
        let run_id = run_id.to_string();
        let cairn_turn_id = cairn_turn_id.to_string();
        async move {
            db.read(|conn| {
                let run_id = run_id.clone();
                let cairn_turn_id = cairn_turn_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT j.id, j.current_session_id, j.current_turn_id
                               FROM runs r
                               JOIN jobs j ON j.id = r.job_id
                              WHERE r.id = ?1
                              LIMIT 1",
                            (run_id.as_str(),),
                        )
                        .await?;
                    let Some(row) = rows.next().await? else {
                        return Ok(None);
                    };
                    let job_id = row.text(0)?;
                    let session_id = row.opt_text(1)?;
                    let head_turn_id = row.opt_text(2)?;
                    if head_turn_id.as_deref() != Some(cairn_turn_id.as_str()) {
                        return Ok(None);
                    }
                    let Some(session_id) = session_id else {
                        return Ok(None);
                    };
                    let job = load_job_conn(conn, &job_id).await?;
                    Ok(job.map(|job| (job, session_id)))
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    Ok(job_and_session)
}

pub fn plan_provider_refusal_failover(
    orch: &Orchestrator,
    run_db_ref: &Arc<LocalDb>,
    run_id: &str,
    refused_provider: &str,
    cairn_turn_id: &str,
) -> Result<Option<RefusalFailoverPlan>, String> {
    let Some((job, session_id)) = load_failover_target(run_db_ref, run_id, cairn_turn_id)? else {
        return Ok(None);
    };
    if !is_eligible_for_refusal_failover(&job) {
        return Ok(None);
    }
    let excluded_providers =
        refused_providers_for_turn_chain(run_db_ref, cairn_turn_id, refused_provider)?;
    let Some(next_selection) =
        node_selection::reselect_for_provider_refusal(orch, run_db_ref, &job, &excluded_providers)?
    else {
        return Ok(None);
    };
    Ok(Some(RefusalFailoverPlan {
        job,
        session_id,
        cairn_turn_id: cairn_turn_id.to_string(),
        excluded_providers,
        next_selection,
    }))
}

fn give_up_refusal_failover(db: &Arc<LocalDb>, turn_id: &str) {
    let given_up = run_db({
        let db = db.clone();
        let turn_id = turn_id.to_string();
        async move {
            db.write(|conn| {
                let turn_id = turn_id.clone();
                Box::pin(async move {
                    cairn_db::stored_status::notifications::failure_given_up(conn, &turn_id).await
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    });
    if let Err(error) = given_up {
        log::warn!(
            "Failed to hand an unlaunched provider-refusal failover to the operator: {error}"
        );
    }
}

pub struct FailoverAbandon<'a> {
    pub job_id: &'a str,
    pub delegated: bool,
    pub run_id: &'a str,
    pub session_id: Option<&'a str>,
    pub failed_turn_id: &'a str,
    pub retry_turn_id: Option<&'a str>,
    pub error_message: &'a str,
}

fn cancel_unlaunched_refusal_retry(db: &Arc<LocalDb>, job_id: &str, retry_turn_id: &str) {
    let result = run_db({
        let db = db.clone();
        let job_id = job_id.to_string();
        let retry_turn_id = retry_turn_id.to_string();
        async move {
            db.write(move |conn| {
                let job_id = job_id.clone();
                let retry_turn_id = retry_turn_id.clone();
                Box::pin(async move {
                    let now = chrono::Utc::now().timestamp() as i32;
                    let changed = conn
                        .execute(
                            "UPDATE turns
                                SET state = 'cancelled',
                                    end_reason = 'launch_refused',
                                    ended_at = ?1,
                                    updated_at = ?1,
                                    failure_reason = COALESCE(failure_reason, 'provider-refusal failover did not launch')
                              WHERE id = ?2
                                AND job_id = ?3
                                AND state IN ('pending', 'running')
                                AND start_reason = 'retry'",
                            cairn_db::turso::params![now, retry_turn_id.as_str(), job_id.as_str()],
                        )
                        .await?;
                    if changed > 0 {
                        let _ = cairn_db::stored_status::notifications::turn_state_written(
                            conn,
                            &retry_turn_id,
                            cairn_db::stored_status::notifications::FailureOwner::Operator,
                        )
                        .await?;
                        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                            conn,
                            &retry_turn_id,
                            cairn_db::stored_status::jobs::HeadTurn::Idle,
                            i64::from(now),
                        )
                        .await?;
                    }
                    Ok::<_, DbError>(changed)
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    });
    if let Err(error) = result {
        log::warn!(
            "Failed to cancel unlaunched provider-refusal retry turn {}: {}",
            retry_turn_id,
            error
        );
    }
}

pub fn abandon_refusal_failover(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    abandon: FailoverAbandon<'_>,
) {
    if let Some(retry_turn_id) = abandon.retry_turn_id {
        cancel_unlaunched_refusal_retry(db, abandon.job_id, retry_turn_id);
    }
    give_up_refusal_failover(db, abandon.failed_turn_id);
    crate::orchestrator::session::insert_error_event(
        orch,
        abandon.run_id,
        abandon.session_id,
        abandon.error_message,
    );
    if abandon.delegated {
        crate::orchestrator::lifecycle::finalize_run(
            orch,
            abandon.run_id,
            crate::models::RunStatus::Crashed,
        );
    }
    let _ = crate::execution::advancement::recompute_job(orch, abandon.job_id);
    if abandon.delegated {
        let _ = crate::execution::advancement::reduce_delegated_child_job(orch, abandon.job_id);
        let _ = crate::execution::delegation::resume_suspended_parent_after_task_completion(
            orch,
            abandon.job_id,
        );
    }
}

pub enum PrepareOutcome {
    NotEligible,
    SettledWithoutLaunch,
    Ready(Box<PreparedRefusalFailover>),
}

#[derive(Clone, Copy)]
pub struct RefusedTurn<'a> {
    pub run_id: &'a str,
    pub session_id: Option<&'a str>,
    pub provider: &'a str,
    pub owner: &'a ProcessTurnOwner,
    pub refusal: &'a ProviderRefusal,
    pub process: ProcessAfterTurn,
}

pub fn prepare_provider_refusal_failover(
    orch: &Orchestrator,
    run_db_ref: &Arc<LocalDb>,
    refused: RefusedTurn<'_>,
) -> PrepareOutcome {
    let RefusedTurn {
        run_id,
        session_id,
        provider: refused_provider,
        owner,
        refusal,
        process,
    } = refused;
    if owner.run_id() != run_id || !orch.process_state.is_turn_owner_current(owner) {
        return PrepareOutcome::NotEligible;
    }
    let plan = match plan_provider_refusal_failover(
        orch,
        run_db_ref,
        run_id,
        refused_provider,
        owner.turn_id(),
    ) {
        Ok(Some(plan)) => plan,
        Ok(None) => return PrepareOutcome::NotEligible,
        Err(error) => {
            log::warn!(
                "Unable to plan cross-provider refusal failover for run {}: {}",
                run_id,
                error
            );
            return PrepareOutcome::NotEligible;
        }
    };

    let failure_owner = crate::orchestrator::lifecycle::FailureOwner::AutomaticRetry(
        cairn_db::stored_status::notifications::OwedRecovery {
            by: cairn_db::stored_status::notifications::RecoveryOwner::ProviderRefusalFailover,
            within_secs: PROVIDER_REFUSAL_FAILOVER_OWED_SECS,
        },
    );
    match process {
        ProcessAfterTurn::Stopped => {
            use crate::orchestrator::lifecycle::{stop_process_then_fail_turn, StoppedTurn};
            match stop_process_then_fail_turn(
                orch,
                owner,
                TurnEndReason::ProviderFailure,
                failure_owner,
                PROVIDER_REFUSAL_EXIT_REASON,
            ) {
                StoppedTurn::Failed => {}
                StoppedTurn::KeptByProcess => return PrepareOutcome::NotEligible,
                StoppedTurn::RunCrashed => return PrepareOutcome::SettledWithoutLaunch,
            }
        }
        ProcessAfterTurn::Kept => {
            if !crate::orchestrator::lifecycle::release_owned_completion(
                orch,
                owner.process_identity(),
                Some(owner),
                Some((TurnState::Failed, Some(TurnEndReason::ProviderFailure))),
                failure_owner,
            ) {
                return PrepareOutcome::NotEligible;
            }
        }
    }
    let _ = orch.services.emitter.emit(
        "run-turn-completed",
        serde_json::json!({"run_id": run_id, "is_warm": orch.process_state.is_warm(run_id)}),
    );

    let delegated = plan.job.parent_job_id.is_some();
    let retry_turn_id = match claim_retry_successor_if_head_matches(
        orch,
        run_db_ref.clone(),
        &plan.job.id,
        &plan.session_id,
        &plan.cairn_turn_id,
    ) {
        Ok(Some(turn_id)) => turn_id,
        Ok(None) => return PrepareOutcome::SettledWithoutLaunch,
        Err(error) => {
            log::warn!(
                "Failed to claim provider-refusal failover successor for run {}: {}",
                run_id,
                error
            );
            abandon_refusal_failover(
                orch,
                run_db_ref,
                FailoverAbandon {
                    job_id: &plan.job.id,
                    delegated,
                    run_id,
                    session_id,
                    failed_turn_id: &plan.cairn_turn_id,
                    retry_turn_id: None,
                    error_message: &refusal.message,
                },
            );
            return PrepareOutcome::SettledWithoutLaunch;
        }
    };

    if let Err(error) =
        node_selection::store_job_model_selection(run_db_ref, &plan.job.id, &plan.next_selection)
    {
        log::warn!(
            "Failed to persist cross-provider refusal selection for job {}: {}",
            plan.job.id,
            error
        );
        abandon_refusal_failover(
            orch,
            run_db_ref,
            FailoverAbandon {
                job_id: &plan.job.id,
                delegated,
                run_id,
                session_id,
                failed_turn_id: &plan.cairn_turn_id,
                retry_turn_id: Some(&retry_turn_id),
                error_message: &refusal.message,
            },
        );
        return PrepareOutcome::SettledWithoutLaunch;
    }

    let from_model = plan.job.model.as_deref().unwrap_or(refused_provider);
    let to_provider = plan.next_selection.chosen.backend.as_str();
    let to_model = plan.next_selection.chosen.model.as_str();
    let notice =
        refusal_failover_notice(refused_provider, from_model, refusal, to_provider, to_model);
    let excluded_list: Vec<&str> = plan.excluded_providers.iter().map(String::as_str).collect();
    if let Err(error) = crate::messages::transcript::insert_system_message_sync(
        orch,
        run_id,
        session_id,
        Some(&plan.cairn_turn_id),
        &notice,
        serde_json::json!({
            "kind": "provider_refusal_failover",
            "refusedProvider": refused_provider,
            "refusedModel": from_model,
            "refusalKind": refusal.kind.as_str(),
            "refusalReason": refusal.message,
            "targetProvider": to_provider,
            "targetModel": to_model,
            "excludedProviders": excluded_list,
        }),
    ) {
        log::warn!(
            "Failed to persist provider-refusal failover notice for run {}: {}",
            run_id,
            error
        );
    }

    let continuation_note = refusal_continuation_note(refused_provider, refusal);
    let target_label = format!("{to_provider}/{to_model}");
    PrepareOutcome::Ready(Box::new(PreparedRefusalFailover {
        plan,
        retry_turn_id,
        continuation_note,
        target_label,
    }))
}

pub fn handle_provider_refusal(
    orch: &Orchestrator,
    run_db_ref: &Arc<LocalDb>,
    refused: RefusedTurn<'_>,
) -> bool {
    let RefusedTurn {
        run_id,
        session_id,
        refusal,
        ..
    } = refused;
    let prepared = match prepare_provider_refusal_failover(orch, run_db_ref, refused) {
        PrepareOutcome::NotEligible => return false,
        PrepareOutcome::SettledWithoutLaunch => return true,
        PrepareOutcome::Ready(prepared) => prepared,
    };

    let orch_for_thread = orch.clone();
    let failover_db = run_db_ref.clone();
    let job_id = prepared.plan.job.id.clone();
    let failed_turn_id = prepared.plan.cairn_turn_id.clone();
    let delegated = prepared.plan.job.parent_job_id.is_some();
    let run_id_owned = run_id.to_string();
    let session_id_owned = session_id.map(str::to_string);
    let target_label = prepared.target_label;
    let target_label_for_spawn_err = target_label.clone();
    let original_refusal = refusal.message.clone();
    let continuation_note = prepared.continuation_note;
    let retry_turn_id = prepared.retry_turn_id;
    let retry_for_thread = retry_turn_id.clone();
    let job_for_thread = job_id.clone();
    let failed_turn_for_thread = failed_turn_id.clone();

    if let Err(error) = thread::Builder::new()
        .name("provider-refusal-failover".to_string())
        .spawn(move || {
            if let Err(error) = continue_provider_refusal_failover(
                &orch_for_thread,
                &job_for_thread,
                &retry_for_thread,
                &continuation_note,
            ) {
                log::warn!(
                    "Provider-refusal failover for job {} to {} did not launch: {}",
                    job_for_thread,
                    target_label,
                    error
                );
                if super::continuation_is_held(&failover_db, &job_for_thread, &retry_for_thread) {
                    return;
                }
                let error_message = format!(
                    "{original_refusal}\n\nCross-provider rollover to {target_label} failed to launch: {error}"
                );
                abandon_refusal_failover(
                    &orch_for_thread,
                    &failover_db,
                    FailoverAbandon {
                        job_id: &job_for_thread,
                        delegated,
                        run_id: &run_id_owned,
                        session_id: session_id_owned.as_deref(),
                        failed_turn_id: &failed_turn_for_thread,
                        retry_turn_id: Some(&retry_for_thread),
                        error_message: &error_message,
                    },
                );
            }
        })
    {
        log::warn!(
            "Failed to spawn provider-refusal failover thread for job {}: {}",
            job_id,
            error
        );
        let error_message = format!(
            "{}\n\nCross-provider rollover to {target_label_for_spawn_err} failed to start: {error}",
            refusal.message
        );
        abandon_refusal_failover(
            orch,
            run_db_ref,
            FailoverAbandon {
                job_id: &job_id,
                delegated,
                run_id,
                session_id,
                failed_turn_id: &failed_turn_id,
                retry_turn_id: Some(&retry_turn_id),
                error_message: &error_message,
            },
        );
    }

    true
}
