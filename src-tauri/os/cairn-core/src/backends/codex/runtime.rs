use super::permissions::{
    decline_codex_native_file_change, handle_codex_approval_request,
    handle_codex_mcp_server_elicitation_request,
};
use super::CodexBackend;
use crate::agent_process::completion::{SessionTurnCompletion, SessionTurnOutcome};
use crate::models::ContextTokenState;
use crate::orchestrator::lifecycle::{apply_codex_turn_completion, CodexTurnContext};
use crate::orchestrator::session::insert_error_event;
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt};
use cairn_models::codex::app_server::AppServerClient;
use cairn_models::codex::token_requests::{standing_refusal_notice, token_request_reply};
use cairn_models::codex::tokens::CodexAuthState;
use cairn_session::agent_process::completion::TurnFailureDisposition;
use serde_json::Value;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

pub(super) use cairn_session::backends::codex::runtime::*;
#[doc(hidden)]
pub fn goal_job_id_for_run(db: &Arc<LocalDb>, run_id: &str) -> Result<Option<String>, String> {
    let run = cairn_core_base::storage::run_db_blocking({
        let db = db.clone();
        let run_id = run_id.to_string();
        move || async move {
            db.read(|conn| {
                Box::pin(async move {
                    let mut rows = conn
                        .query("SELECT job_id FROM runs WHERE id = ?1", (run_id.as_str(),))
                        .await?;
                    rows.next().await?.map(|row| row.opt_text(0)).transpose()
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    run.ok_or_else(|| "native Codex turn has no Cairn run".to_string())
}

#[doc(hidden)]
pub fn admit_native_goal_turn(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    run_id: &str,
    session_id: Option<&str>,
    provider_turn_id: &str,
    identity: &crate::agent_process::process::ProcessIdentity,
) -> Result<Option<GoalTurnAdmission>, String> {
    admit_native_goal_turn_for(
        orch,
        db,
        run_id,
        session_id,
        provider_turn_id,
        identity,
        ProviderTurnStart::Announced,
    )
}

fn cairn_turn_is_running(db: &Arc<LocalDb>, turn_id: &str) -> bool {
    let db = db.clone();
    let turn_id = turn_id.to_string();
    cairn_core_base::storage::run_db_blocking(move || async move {
        db.query_opt_text("SELECT state FROM turns WHERE id = ?1", (turn_id,))
            .await
            .map_err(|error| error.to_string())
    })
    .map_or(true, |state| state.as_deref() == Some("running"))
}

#[doc(hidden)]
pub fn admit_native_goal_turn_for(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    run_id: &str,
    session_id: Option<&str>,
    provider_turn_id: &str,
    identity: &crate::agent_process::process::ProcessIdentity,
    start: ProviderTurnStart<'_>,
) -> Result<Option<GoalTurnAdmission>, String> {
    const DELIVERED_TURN_OVER: GoalTurnAdmission = GoalTurnAdmission::Ignored {
        reason: IgnoredStart::DeliveredTurnOver,
    };
    let delivered = match start {
        ProviderTurnStart::Delivered(owner) => Some(owner),
        _ => None,
    };
    let delivered_turn_is_over =
        || delivered.is_some_and(|owner| !cairn_turn_is_running(db, owner.turn_id()));
    if delivered_turn_is_over() {
        return Ok(Some(DELIVERED_TURN_OVER));
    }
    if identity.run_id() != run_id || !orch.process_state.is_process_identity_current(identity) {
        // WHY: shutdown settles the turn before it removes the process, so a process gone since the check above may mean the turn is over.
        if delivered_turn_is_over() {
            return Ok(Some(DELIVERED_TURN_OVER));
        }
        return Err("Codex reader no longer owns its process registration".to_string());
    }
    let session_id =
        session_id.ok_or_else(|| "native Codex goal turn has no Cairn session".to_string())?;
    let Some(job_id) = goal_job_id_for_run(db, run_id)? else {
        return Ok(None);
    };
    // WHY: The turn-end tail itself takes launch authority, so wait outside that lock. A delivered turn never becomes a successor, so it reads no job status.
    if delivered.is_none()
        && crate::execution::jobs::goal_admission_reads_job_status(
            db.clone(),
            &job_id,
            orch.process_state.get_current_turn_id(run_id).as_deref(),
            provider_turn_id,
        )?
    {
        if let Some(wait) = orch.turn_end_tails.wait_for_job(&job_id) {
            crate::orchestrator::lifecycle::emit_turn_end_step(
                "goal_admission_waited_on_tail",
                run_id,
                Some(&job_id),
                None,
                if wait.settled { "settled" } else { "unsettled" },
                wait.waited.as_micros(),
            );
            if !wait.settled {
                return Err(format!(
                    "Codex goal turn on job {job_id}: its predecessor's turn-end tail stopped short, so the job's status may not be current"
                ));
            }
        }
    }
    let launch_lock = orch.job_launch_lock(&job_id);
    let _launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if delivered_turn_is_over() {
        return Ok(Some(DELIVERED_TURN_OVER));
    }
    if !orch.process_state.is_process_identity_current(identity) {
        return Err("Codex reader lost its process registration before admission".to_string());
    }
    if matches!(start, ProviderTurnStart::Unattached(owner) if !orch.process_state.is_turn_owner_current(owner))
    {
        return Ok(Some(GoalTurnAdmission::Ignored {
            reason: IgnoredStart::CairnTurnSettled,
        }));
    }
    let current = orch.process_state.get_current_turn_id(run_id);
    let held_by_another = |turn: Option<&str>| {
        delivered
            .zip(turn)
            .is_some_and(|(owner, turn)| owner.turn_id() != turn)
    };
    if held_by_another(current.as_deref()) {
        return Ok(Some(DELIVERED_TURN_OVER));
    }
    // WHY: A queued provider goal start can arrive after a warm delivery already took ownership.
    let delivered = match crate::backends::stdin::delivery_receipt(&orch.process_state, run_id) {
        Some(cairn_models::interface::rewind::DeliveryReceipt::Codex { turn_id, .. }) => {
            Some(turn_id)
        }
        _ => None,
    };
    if let (Some(current_turn), Some(delivered)) = (current.as_deref(), delivered.as_deref()) {
        if crate::execution::jobs::goal_start_superseded_by_delivery(
            db.clone(),
            current_turn,
            delivered,
            provider_turn_id,
        )? {
            return Ok(Some(GoalTurnAdmission::Deferred {
                predecessor_turn_id: current_turn.to_string(),
                fence: GoalTurnFence::Superseded,
            }));
        }
    }
    // WHY: a turn whose failure is not written yet still reads as running, so a successor beside it
    // would be a conflict. The provider's turn is attached to it instead, which needs no such write.
    let loss = crate::runs::durable_suspend::unrecorded_loss_of_run(orch, run_id);
    let mut loss = loss.as_ref().map(|loss| loss.hold());
    let lost_turn = loss.as_ref().and_then(|loss| loss.owed_turn());
    if current.is_none() && held_by_another(lost_turn.as_deref()) {
        return Ok(Some(DELIVERED_TURN_OVER));
    }
    #[cfg(any(test, feature = "test-utils"))]
    crate::orchestrator::lifecycle::test_hooks::reach(
        &orch.db.local,
        crate::orchestrator::lifecycle::test_hooks::Seam::BeforeCodexTurnAdmits,
    );
    let admission = crate::execution::jobs::admit_codex_turn(
        orch,
        db.clone(),
        run_id,
        session_id,
        &job_id,
        provider_turn_id,
        current.as_deref().or(lost_turn.as_deref()),
        matches!(
            start,
            ProviderTurnStart::Opening | ProviderTurnStart::Delivered(_)
        ),
    )?;
    if let crate::execution::jobs::CodexGoalTurnAdmission::Admitted(turn_id) = &admission {
        let state = cairn_core_base::storage::run_db_blocking({
            let db = db.clone();
            let turn_id = turn_id.clone();
            move || async move {
                db.query_opt_text("SELECT state FROM turns WHERE id=?1", (turn_id,))
                    .await
                    .map_err(|error| error.to_string())
            }
        })?
        .ok_or_else(|| format!("admitted Codex turn {turn_id} disappeared before attachment"))?
        .parse::<crate::models::TurnState>()?;
        if state.is_terminal() {
            return Ok(Some(GoalTurnAdmission::Ignored {
                reason: IgnoredStart::CairnTurnSettled,
            }));
        }
        if current.as_deref() != Some(turn_id.as_str())
            && orch
                .process_state
                .begin_turn_if_identity(identity, turn_id)
                .is_none()
        {
            return Err("native Codex goal turn lost its warm process".to_string());
        }
        if let Some(loss) = loss
            .as_mut()
            .filter(|_| lost_turn.as_deref() == Some(turn_id.as_str()))
        {
            loss.adopt();
        }
    } else if matches!(
        admission,
        crate::execution::jobs::CodexGoalTurnAdmission::Deferred { .. }
    ) {
        crate::backends::stdin::defer_codex_goal_turn(
            &orch.process_state,
            run_id,
            provider_turn_id,
            crate::agent_process::process::PauseIntent::Reassert,
        )?;
    }

    Ok(Some(match admission {
        crate::execution::jobs::CodexGoalTurnAdmission::Admitted(turn_id) => {
            let owner = orch
                .process_state
                .capture_turn_owner_for_identity(identity)
                .filter(|owner| owner.turn_id() == turn_id)
                .ok_or_else(|| "native Codex goal turn lost its admitted owner".to_string())?;
            GoalTurnAdmission::Admitted { owner }
        }
        crate::execution::jobs::CodexGoalTurnAdmission::Deferred {
            predecessor_turn_id,
            fence,
        } => GoalTurnAdmission::Deferred {
            predecessor_turn_id,
            fence,
        },
        crate::execution::jobs::CodexGoalTurnAdmission::RunEnding => GoalTurnAdmission::Ignored {
            reason: IgnoredStart::RunEnding,
        },
        crate::execution::jobs::CodexGoalTurnAdmission::DeliveredTurnOver => DELIVERED_TURN_OVER,
    }))
}

#[doc(hidden)]
pub fn capacity_retry_target(
    db: &Arc<LocalDb>,
    owner: &crate::agent_process::process::ProcessTurnOwner,
) -> Result<Option<CapacityRetryTarget>, String> {
    let run_id = owner.run_id();
    let cairn_turn_id = owner.turn_id().to_string();
    cairn_core_base::storage::run_db_blocking({
        let db = db.clone();
        let run_id = run_id.to_string();
        let cairn_turn_id = cairn_turn_id.clone();
        move || async move {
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
                                AND COALESCE(j.agent_config_id, '') != 'workflow'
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
                    Ok(session_id.map(|session_id| CapacityRetryTarget {
                        job_id,
                        session_id,
                        cairn_turn_id,
                    }))
                })
            })
            .await
            .map_err(|error| error.to_string())
        }
    })
}

#[doc(hidden)]
pub fn handle_selected_model_capacity_failure(
    orch: &Orchestrator,
    run_db: &Arc<LocalDb>,
    run_id: &str,
    session_id: Option<&str>,
    owner: &crate::agent_process::process::ProcessTurnOwner,
) -> bool {
    if owner.run_id() != run_id || !orch.process_state.is_turn_owner_current(owner) {
        return false;
    }
    let target = match capacity_retry_target(run_db, owner) {
        Ok(Some(target)) => target,
        Ok(None) => return false,
        Err(error) => {
            log::warn!(
                "Unable to prepare Codex capacity retry for run {}: {}",
                run_id,
                error
            );
            return false;
        }
    };
    let completed_retries = match crate::execution::jobs::consecutive_retry_turn_count(
        run_db.clone(),
        &target.cairn_turn_id,
    ) {
        Ok(count) => count,
        Err(error) => {
            log::warn!(
                "Unable to count Codex capacity retries for run {}: {}",
                run_id,
                error
            );
            return false;
        }
    };
    let next_attempt = completed_retries + 1;
    if next_attempt > CAPACITY_RETRY_DELAYS.len() as u32 {
        match hold_at_capacity(orch, run_db, run_id, &target, owner) {
            CapacityHoldOutcome::Armed => return true,
            CapacityHoldOutcome::StaleOwner => return false,
            CapacityHoldOutcome::Unarmed => {}
        }
        if !settle_capacity_failed_turn(orch, run_db, run_id, "turn_failed", owner) {
            return false;
        }
        insert_error_event(
            orch,
            run_id,
            session_id,
            "The selected Codex model remained at capacity after three automatic retries. You can continue this job manually to try again.",
        );
        return true;
    }

    if !settle_capacity_failed_turn(orch, run_db, run_id, "capacity_retry", owner) {
        return false;
    }
    let retry_turn_id = match crate::execution::jobs::claim_retry_successor_if_head_matches(
        orch,
        run_db.clone(),
        &target.job_id,
        &target.session_id,
        &target.cairn_turn_id,
    ) {
        Ok(Some(turn_id)) => turn_id,
        Ok(None) => return true,
        Err(error) => {
            log::warn!(
                "Failed to claim Codex capacity retry successor for run {}: {}",
                run_id,
                error
            );
            give_up_capacity_retry(run_db, &target.cairn_turn_id);
            return true;
        }
    };
    let delay = CAPACITY_RETRY_DELAYS[(next_attempt - 1) as usize];
    let delay_seconds = delay.as_secs();
    let status = format!(
        "Codex is at capacity. Retrying in {} seconds ({}/3).",
        delay_seconds, next_attempt
    );
    if let Err(error) = crate::messages::transcript::insert_system_message_sync(
        orch,
        run_id,
        session_id,
        Some(&target.cairn_turn_id),
        &status,
        serde_json::json!({
            "provider": "codex",
            "kind": "selected_model_capacity_retry",
            "attempt": next_attempt,
            "maxAttempts": CAPACITY_RETRY_DELAYS.len(),
            "delaySeconds": delay_seconds,
        }),
    ) {
        log::warn!(
            "Failed to persist Codex capacity retry status for run {}: {}",
            run_id,
            error
        );
    }

    let orch = orch.clone();
    let retry_db = run_db.clone();
    let job_id = target.job_id;
    let retry_job_id = job_id.clone();
    let retry_turn_for_thread = retry_turn_id.clone();
    if let Err(error) = thread::Builder::new()
        .name(format!("codex-capacity-retry-{next_attempt}"))
        .spawn(move || {
            thread::sleep(delay);
            if let Err(error) = crate::execution::jobs::continue_automatic_retry(
                &orch,
                &retry_job_id,
                &retry_turn_for_thread,
            ) {
                log::warn!(
                    "Codex capacity retry for job {} did not launch: {}",
                    retry_job_id,
                    error
                );
                if crate::execution::jobs::continuation_is_held(
                    &retry_db,
                    &retry_job_id,
                    &retry_turn_for_thread,
                ) {
                    return;
                }
                if let Err(cleanup_error) =
                    crate::execution::jobs::abandon_pending_retry_if_head_matches(
                        retry_db,
                        &retry_job_id,
                        &retry_turn_for_thread,
                    )
                {
                    log::warn!(
                        "Failed to release unstarted Codex retry turn {}: {}",
                        retry_turn_for_thread,
                        cleanup_error
                    );
                }
            }
        })
    {
        log::warn!(
            "Failed to schedule Codex capacity retry for job {}: {}",
            job_id,
            error
        );
        if let Err(cleanup_error) = crate::execution::jobs::abandon_pending_retry_if_head_matches(
            run_db.clone(),
            &job_id,
            &retry_turn_id,
        ) {
            log::warn!(
                "Failed to release unscheduled Codex retry turn {}: {}",
                retry_turn_id,
                cleanup_error
            );
        }
    }
    true
}

#[derive(Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum CapacityHoldOutcome {
    StaleOwner,
    Unarmed,
    Armed,
}

#[doc(hidden)]
pub fn hold_at_capacity(
    orch: &Orchestrator,
    run_db: &Arc<LocalDb>,
    run_id: &str,
    target: &CapacityRetryTarget,
    owner: &crate::agent_process::process::ProcessTurnOwner,
) -> CapacityHoldOutcome {
    let launch_lock = orch.job_launch_lock(&target.job_id);
    let launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if !orch.process_state.is_turn_owner_current(owner) {
        return CapacityHoldOutcome::StaleOwner;
    }
    let refusal = cairn_models::types::supply::CapacityRefusal {
        subject: "the selected Codex model".to_string(),
        reason: "The selected Codex model remained at capacity after three automatic retries"
            .to_string(),
        retry_at: None,
        retry_account: None,
    };
    let observation = cairn_attention::wakes::provider_limits::ProviderLimitObservation {
        job_id: target.job_id.clone(),
        run_id: run_id.to_string(),
        turn_id: target.cairn_turn_id.clone(),
        backend: super::CODEX_BACKEND_NAME.to_string(),
        account_id: orch.process_state.get_account_id(run_id),
        retry_not_before: refusal.retry_at,
        boundary_source: "unknown".to_string(),
        observed_text: Some(refusal.reason.clone()),
        resume_gate: None,
        boundary_account_id: None,
        now: chrono::Utc::now().timestamp(),
    };
    let armed = cairn_core_base::storage::run_db_blocking({
        let db = run_db.clone();
        move || async move {
            crate::orchestrator::wakes::yield_and_arm_provider_limit_hold(&db, observation).await
        }
    });
    if let Err(error) = armed {
        log::warn!("Could not hold run {run_id} at Codex capacity: {error}");
        return CapacityHoldOutcome::Unarmed;
    }
    let warmed = orch.process_state.transition_to_warm_if_owned(owner);
    drop(launch_guard);
    if !warmed {
        log::warn!("Capacity hold for run {run_id} armed without releasing its accepted occupancy");
        return CapacityHoldOutcome::Armed;
    }
    if let Err(error) = crate::execution::advancement::recompute_job(orch, &target.job_id) {
        log::error!(
            "Failed to recompute capacity-held job {}: {error}",
            target.job_id
        );
    }
    crate::backends::codex::emit_codex_run_turn_completed(&orch.services.emitter, run_id);
    CapacityHoldOutcome::Armed
}

fn give_up_capacity_retry(run_db: &Arc<LocalDb>, turn_id: &str) {
    let turn_id = turn_id.to_string();
    let given_up = cairn_core_base::storage::run_db_blocking({
        let db = run_db.clone();
        move || async move {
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
        log::warn!("Failed to hand an unretried Codex capacity failure to the operator: {error}");
    }
}

#[doc(hidden)]
pub fn settle_capacity_failed_turn(
    orch: &Orchestrator,
    run_db: &Arc<LocalDb>,
    run_id: &str,
    reason: &str,
    owner: &crate::agent_process::process::ProcessTurnOwner,
) -> bool {
    let exhausted = reason == "turn_failed";
    let delegated = crate::backends::is_task_spawned_run(super::CODEX_BACKEND_NAME, run_db, run_id);
    if exhausted && delegated {
        return crate::orchestrator::lifecycle::finalize_owned_completion(
            orch,
            owner.process_identity(),
            Some(owner),
            crate::models::RunStatus::Crashed,
            Some(reason),
            None,
            || {},
        );
    }
    let failure_owner = if exhausted {
        crate::orchestrator::lifecycle::FailureOwner::Operator
    } else {
        crate::orchestrator::lifecycle::FailureOwner::AutomaticRetry(
            cairn_db::stored_status::notifications::OwedRecovery {
                by: cairn_db::stored_status::notifications::RecoveryOwner::CapacityRetry,
                within_secs: CAPACITY_RETRY_OWED_SECS,
            },
        )
    };
    if crate::orchestrator::lifecycle::release_owned_completion(
        orch,
        owner.process_identity(),
        Some(owner),
        Some((
            crate::models::TurnState::Interrupted,
            Some(crate::models::TurnEndReason::ProviderFailure),
        )),
        failure_owner,
    ) {
        crate::backends::codex::emit_codex_run_turn_completed(&orch.services.emitter, run_id);
        if exhausted {
            if let Err(error) =
                crate::messages::delivery::flush_pending_directs_on_idle(orch, run_id)
            {
                log::warn!("capacity-exhausted queued delivery flush failed: {error}");
            }
        }
        return true;
    }
    false
}

#[doc(hidden)]
pub struct CapacityRetryTarget {
    job_id: String,
    session_id: String,
    cairn_turn_id: String,
}

const CAPACITY_RETRY_DELAYS: [Duration; 3] = [
    Duration::from_secs(2),
    Duration::from_secs(8),
    Duration::from_secs(30),
];

const CAPACITY_RETRY_OWED_SECS: i64 =
    2 * CAPACITY_RETRY_DELAYS[CAPACITY_RETRY_DELAYS.len() - 1].as_secs() as i64;
impl CodexBackend {
    #[doc(hidden)]
    pub fn session_runtime(
        orch: &Orchestrator,
        run_id: &str,
        session_id: Option<String>,
        run_db: Arc<LocalDb>,
        client: Arc<AppServerClient>,
        oauth_state: Option<Arc<Mutex<CodexAuthState>>>,
        cleanup: Option<Arc<super::pool::PooledAttachment>>,
    ) -> CodexRuntime {
        codex_runtime(
            super::super::transcript_host::SessionTranscriptHost {
                orch: orch.clone(),
                emitter: orch.services.emitter.clone(),
                run_id: run_id.to_string(),
                session_id,
                run_db,
            },
            Some(client),
            oauth_state,
            cleanup,
        )
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[allow(clippy::too_many_arguments)]
    pub fn reader_thread_app_server(
        orch: &Orchestrator,
        emitter: &Arc<dyn cairn_core_base::services::EventEmitter>,
        run_id: &str,
        session_id: Option<String>,
        notifications: crossbeam_channel::Receiver<Value>,
        client: Arc<AppServerClient>,
        current_turn_id: Arc<Mutex<Option<String>>>,
        oauth_state: Option<Arc<Mutex<CodexAuthState>>>,
        backend_key: String,
        run_db: Arc<LocalDb>,
        cleanup: Option<Arc<super::pool::PooledAttachment>>,
    ) {
        let ephemeral = cleanup
            .as_ref()
            .is_some_and(|attachment| attachment.kind() == super::pool::AttachmentKind::OneShot);
        let host = Self::session_runtime(
            orch,
            run_id,
            session_id.clone(),
            run_db.clone(),
            client,
            oauth_state,
            cleanup,
        );
        let Some(identity) = orch.process_state.capture_process_identity(run_id) else {
            host.host.reader_closed();
            return;
        };
        CodexRuntime::reader_thread_app_server(
            &host,
            emitter,
            run_id,
            session_id,
            notifications,
            current_turn_id,
            backend_key,
            run_db,
            ephemeral,
            identity,
        );
    }
}
pub(super) fn codex_runtime(
    session: super::super::transcript_host::SessionTranscriptHost,
    client: Option<Arc<AppServerClient>>,
    oauth_state: Option<Arc<Mutex<CodexAuthState>>>,
    cleanup: Option<Arc<super::pool::PooledAttachment>>,
) -> CodexRuntime {
    CodexRuntime {
        process_state: session.orch.process_state.clone(),
        boot_id: session.orch.boot_at.to_string(),
        host: Arc::new(CodexReaderHost {
            session,
            client,
            oauth_state,
            cleanup: Mutex::new(cleanup),
        }),
    }
}
const UNSUPPORTED_REQUEST: &str = "Unsupported request";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[doc(hidden)]
pub enum ServerRequestRoute {
    Approval {
        kind: &'static str,
        command_execution: bool,
    },
    DeclineNativeFileChange,
    McpElicitation,
    Unsupported(&'static str),
}

#[doc(hidden)]
pub fn route_server_request(method: &str) -> ServerRequestRoute {
    let approval = |kind, command_execution| ServerRequestRoute::Approval {
        kind,
        command_execution,
    };
    match method {
        "item/commandExecution/requestApproval" => approval("codex/command_execution", true),
        "item/fileChange/requestApproval" => ServerRequestRoute::DeclineNativeFileChange,
        "item/fileRead/requestApproval" => approval("codex/file_read", false),
        "item/mcpToolCall/requestApproval" => approval("codex/mcp_tool_call", false),
        "item/permissions/requestApproval" => approval("codex/permissions", false),
        "mcpServer/elicitation/request" => ServerRequestRoute::McpElicitation,
        "item/tool/call" => ServerRequestRoute::Unsupported("Dynamic tool calls are not supported"),
        "item/tool/requestUserInput" | "tool/requestUserInput" => {
            ServerRequestRoute::Unsupported("Interactive prompts are not supported")
        }
        _ => ServerRequestRoute::Unsupported(UNSUPPORTED_REQUEST),
    }
}

pub(super) fn record_account_usage(
    orch: &Orchestrator,
    oauth_state: Option<&Arc<Mutex<CodexAuthState>>>,
    snapshot: cairn_models::types::usage::ProviderUsageSnapshot,
) {
    let account_id = oauth_state
        .and_then(|state| state.lock().ok())
        .map(|guard| guard.cairn_account_id().to_string());
    let Some(account_id) = account_id else {
        orch.store_provider_account_usage_snapshot(None, snapshot);
        return;
    };
    if let Err(error) = orch.record_codex_account_usage(&account_id, snapshot) {
        log::warn!("Failed to record Codex account usage: {error}");
    }
}

#[doc(hidden)]
pub struct CodexReaderHost {
    #[doc(hidden)]
    pub session: super::super::transcript_host::SessionTranscriptHost,
    #[doc(hidden)]
    pub client: Option<Arc<AppServerClient>>,
    #[doc(hidden)]
    pub oauth_state: Option<Arc<Mutex<CodexAuthState>>>,
    #[doc(hidden)]
    pub cleanup: Mutex<Option<Arc<super::pool::PooledAttachment>>>,
}
impl CodexReaderHost {
    fn owns_boundary(
        &self,
        identity: &crate::agent_process::process::ProcessIdentity,
        owner: Option<&crate::agent_process::process::ProcessTurnOwner>,
    ) -> bool {
        identity.run_id() == self.session.run_id
            && self
                .session
                .orch
                .process_state
                .owns_process_turn(identity, owner)
    }
    fn standing_token_refusal(&self) -> Option<String> {
        if self.oauth_state.is_some() {
            return standing_refusal_notice(self.oauth_state.as_ref());
        }
        let cleanup = self.cleanup.lock().ok()?;
        cleanup.as_ref()?.standing_token_refusal()
    }
}
impl CodexHost for CodexReaderHost {
    fn transcripts(&self) -> &dyn cairn_session::transcripts::TranscriptHost {
        &self.session
    }
    fn error(&self, message: &str) {
        insert_error_event(
            &self.session.orch,
            &self.session.run_id,
            self.session.session_id.as_deref(),
            message,
        );
    }
    fn server_request(
        &self,
        method: Option<&str>,
        msg: &Value,
        id_value: &Value,
    ) -> Result<(), String> {
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| "Codex reader has no transport".to_string())?;
        let orch = &self.session.orch;
        let run_db = self.session.run_db.clone();
        let run_id = self.session.run_id.as_str();
        let Some(method) = method else {
            return Ok(());
        };
        let params = || msg.get("params").cloned().unwrap_or(Value::Null);
        match route_server_request(method) {
            ServerRequestRoute::Approval {
                kind,
                command_execution,
            } => handle_codex_approval_request(
                orch,
                &run_db,
                run_id,
                kind,
                params(),
                client.as_ref(),
                id_value,
                command_execution,
            ),
            ServerRequestRoute::DeclineNativeFileChange => {
                decline_codex_native_file_change(client.as_ref(), id_value)
            }
            ServerRequestRoute::McpElicitation => handle_codex_mcp_server_elicitation_request(
                orch,
                &run_db,
                run_id,
                params(),
                client.as_ref(),
                id_value,
            ),
            ServerRequestRoute::Unsupported(reason) => {
                if reason == UNSUPPORTED_REQUEST {
                    log::warn!("Unhandled Codex server request: {}", method);
                } else {
                    log::debug!("Codex sent {method}: declining");
                }
                client.respond_error(id_value, -32601, reason)
            }
        }
    }
    fn refresh_tokens(&self, id_value: &Value) -> Result<(), String> {
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| "Codex reader has no transport".to_string())?;
        let orch = &self.session.orch;
        client.reply(
            id_value,
            token_request_reply(
                orch,
                orch.subscriptions(),
                self.oauth_state.as_ref(),
                crate::credentials::CredentialAccess::PromptAllowed,
            ),
        )
    }
    fn capture_output(&self, value: Value) {
        let orch = &self.session.orch;
        let run_id = self.session.run_id.as_str();
        let orch_capture = orch.clone();
        let run_id_capture = run_id.to_string();
        if let Err(e) =
            crate::backends::run_state::run_backend_db(super::CODEX_BACKEND_NAME, async move {
                crate::artifacts::writes::capture_call_structured_output(
                    &orch_capture,
                    &run_id_capture,
                    value,
                )
                .await
            })
        {
            log::warn!(
                "Failed to capture Codex structured output for run {}: {}",
                run_id,
                e
            );
        }
    }
    fn account_usage(&self, snapshot: cairn_models::types::usage::ProviderUsageSnapshot) {
        record_account_usage(&self.session.orch, self.oauth_state.as_ref(), snapshot);
    }
    fn context_snapshot(&self, snapshot: ContextTokenState) {
        self.session.orch.store_context_token_snapshot(snapshot);
    }
    fn admit_goal_turn(
        &self,
        turn_id: &str,
        identity: &crate::agent_process::process::ProcessIdentity,
        start: ProviderTurnStart<'_>,
    ) -> Result<Option<GoalTurnAdmission>, String> {
        admit_native_goal_turn_for(
            &self.session.orch,
            &self.session.run_db,
            &self.session.run_id,
            self.session.session_id.as_deref(),
            turn_id,
            identity,
            start,
        )
    }
    fn still_unattached(&self, owner: &crate::agent_process::process::ProcessTurnOwner) -> bool {
        crate::orchestrator::lifecycle::codex_turn_still_unattached(
            &self.session.orch,
            &self.session.run_db,
            owner,
        )
    }
    fn interrupt(
        &self,
        identity: &crate::agent_process::process::ProcessIdentity,
        owner: Option<&crate::agent_process::process::ProcessTurnOwner>,
    ) -> Result<(), String> {
        let job_id = goal_job_id_for_run(&self.session.run_db, &self.session.run_id)?;
        let launch_lock = job_id
            .as_deref()
            .map(|id| self.session.orch.job_launch_lock(id));
        let _guard = launch_lock
            .as_ref()
            .map(|lock| lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
        if !self.owns_boundary(identity, owner) {
            return Err("Codex terminal boundary no longer owns its process turn".to_string());
        }
        crate::backends::stdin::send_interrupt(
            &self.session.orch.process_state,
            &self.session.run_id,
            crate::agent_process::process::PauseIntent::Stake(
                crate::agent_process::process::GoalPause::Interrupted,
            ),
            cairn_models::interface::session::InterruptCause::ArtifactHandoff,
        )
    }
    fn take_interrupt_cause(
        &self,
        provider_turn_id: &str,
    ) -> Option<cairn_models::interface::session::InterruptCause> {
        self.client
            .as_ref()
            .and_then(|client| client.take_interrupt_cause(provider_turn_id))
    }
    fn artifact_handoff(
        &self,
        identity: &crate::agent_process::process::ProcessIdentity,
        owner: Option<&crate::agent_process::process::ProcessTurnOwner>,
    ) -> bool {
        if identity.run_id() == self.session.run_id
            && self
                .session
                .orch
                .process_state
                .is_process_identity_current(identity)
            && owner.is_none_or(|owner| {
                owner.process_identity() == identity
                    && self.session.orch.process_state.is_turn_owner_current(owner)
            })
            && crate::orchestrator::lifecycle::finish_resolution_response(
                &self.session.orch,
                &self.session.run_id,
            )
        {
            return true;
        }
        crate::orchestrator::lifecycle::transition_owned_completion_to_warm(
            &self.session.orch,
            identity,
            owner,
            Some((
                crate::models::TurnState::Complete,
                Some(crate::models::TurnEndReason::ArtifactHandoff),
            )),
        )
    }
    fn handoff_refused(
        &self,
        identity: &crate::agent_process::process::ProcessIdentity,
        owner: Option<&crate::agent_process::process::ProcessTurnOwner>,
        evidence: &str,
    ) -> RefusedHandoff {
        let orch = &self.session.orch;
        if self.owns_boundary(identity, owner) {
            self.error(evidence);
            let ended = goal_job_id_for_run(&self.session.run_db, &self.session.run_id).and_then(
                |job_id| {
                    crate::orchestrator::lifecycle::end_session_after_refused_handoff(
                        orch,
                        identity,
                        owner,
                        job_id.as_deref(),
                        |error| {
                            self.error(&format!(
                                "Cairn could not record the end of this session after its refused handoff and keeps retrying: {error}"
                            ));
                        },
                    )
                },
            );
            let unfinished = match ended {
                Ok(crate::orchestrator::lifecycle::EndedHandoff::ProviderUnconfirmed) => {
                    Some(format!(
                        "Codex did not confirm within {} seconds that this session's thread stopped. The job settled from its artifact. Until the thread is released or its server exits, its goal can still use tokens.",
                        crate::orchestrator::lifecycle::HANDOFF_RELEASE_WAIT.as_secs()
                    ))
                }
                Ok(_) => None,
                Err(error) => Some(format!(
                    "Codex session could not be ended after its refused handoff: {error}"
                )),
            };
            if let Some(unfinished) = unfinished {
                log::error!("{unfinished} (run {})", self.session.run_id);
                self.error(&unfinished);
            }
        }
        if orch.process_state.is_process_identity_current(identity) {
            RefusedHandoff::ProcessRemains
        } else {
            RefusedHandoff::ProcessGone
        }
    }
    fn watchdog_arm_failed(
        &self,
        registration: &crate::agent_process::process::ProcessIdentity,
        evidence: &str,
    ) -> Result<(), String> {
        crate::orchestrator::lifecycle::end_unwatched_codex_run(
            &self.session.orch,
            &self.session.run_db,
            registration,
            evidence,
        )
        .map(drop)
    }
    fn recover_watchdog(
        &self,
        identity: &crate::runs::watchdog_ledger::WatchdogIdentity,
        now: i64,
    ) -> Result<(), String> {
        crate::orchestrator::lifecycle::recover_provider_watchdog(&self.session.orch, identity, now)
            .map(|_| ())
    }
    fn capacity_failure(
        &self,
        owner: Option<&crate::agent_process::process::ProcessTurnOwner>,
    ) -> bool {
        let Some(owner) = owner else {
            return false;
        };
        handle_selected_model_capacity_failure(
            &self.session.orch,
            &self.session.run_db,
            &self.session.run_id,
            self.session.session_id.as_deref(),
            owner,
        )
    }
    fn provider_refusal(
        &self,
        owner: Option<&crate::agent_process::process::ProcessTurnOwner>,
        refusal: &cairn_models::wire::ProviderRefusal,
    ) -> bool {
        let Some(owner) = owner else {
            return false;
        };
        crate::execution::jobs::handle_provider_refusal(
            &self.session.orch,
            &self.session.run_db,
            crate::execution::jobs::RefusedTurn {
                run_id: &self.session.run_id,
                session_id: self.session.session_id.as_deref(),
                provider: super::CODEX_BACKEND_NAME,
                owner,
                refusal,
                process: crate::orchestrator::lifecycle::ProcessAfterTurn::Kept,
            },
        )
    }
    fn complete(&self, completion: SessionTurnCompletion, mut context: CodexTurnContext) {
        if !context.accounting_only
            && context.process_identity.run_id() == self.session.run_id
            && self
                .session
                .orch
                .process_state
                .is_process_identity_current(&context.process_identity)
            && context.owner.as_ref().is_none_or(|owner| {
                owner.process_identity() == &context.process_identity
                    && !owner.accounting_only()
                    && self.session.orch.process_state.is_turn_owner_current(owner)
            })
            && crate::orchestrator::lifecycle::finish_resolution_response(
                &self.session.orch,
                &self.session.run_id,
            )
        {
            context.accounting_only = true;
        }
        let failed = !context.accounting_only
            && matches!(completion.outcome, SessionTurnOutcome::Failed { .. })
            && context.failure_disposition != TurnFailureDisposition::AlreadyHandled
            && context.owner.as_ref().map_or_else(
                || {
                    self.session
                        .orch
                        .process_state
                        .is_process_identity_current(&context.process_identity)
                },
                |owner| self.session.orch.process_state.is_turn_owner_current(owner),
            );
        context.fatal_cause = if failed {
            let refusal = self.standing_token_refusal();
            if let Some(notice) = refusal.as_deref() {
                self.error(notice);
            }
            refusal.or(context.fatal_cause)
        } else {
            None
        };
        apply_codex_turn_completion(
            &self.session.orch,
            &self.session.run_db,
            &self.session.emitter,
            &self.session.run_id,
            self.session.session_id.as_deref(),
            completion,
            context,
        );
    }

    fn reader_closed(&self) {
        if let Some(cleanup) = self.cleanup.lock().unwrap().take() {
            cleanup.release();
        }
    }
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    use crate::agent_process::process::RunHandle;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;

    use serde_json::json;

    pub fn scripted_test_orchestrator(db: Arc<LocalDb>) -> Orchestrator {
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            db,
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        OrchestratorBuilder::new(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    pub async fn persistent_codex_turn(name: &str, job_sql: &str) -> (Arc<LocalDb>, Orchestrator) {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,node_name,created_at,updated_at) VALUES('pj','p','running','parent',1,1);
             INSERT INTO jobs(id,project_id,status,node_name,created_at,updated_at) VALUES('j','p','running','planner',1,1);
             {job_sql}
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at) VALUES('s','j','codex','native-thread','open',1,1,1);
             INSERT INTO runs(id,project_id,job_id,status,session_id,created_at,updated_at) VALUES('r','p','j','live','s',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at) VALUES('t','s','r','j',1,'running','prompt_response',1,1,1);
             UPDATE jobs SET current_turn_id='t',current_session_id='s' WHERE id='j';"
        ))
        .await
        .unwrap();
        let orch = scripted_test_orchestrator(db.clone());
        let mut handle = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(
                cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
            ))),
            Some("s".into()),
            Some("j".into()),
        );
        handle.facts = Some(cairn_models::interface::session::SessionFacts {
            provider: "codex".into(),
            backend_session_id: Some("native-thread".into()),
            account_id: None,
            host: cairn_models::interface::LOCAL_HOST.into(),
            model: None,
        });
        handle.begin_turn("t");
        orch.process_state
            .processes
            .lock()
            .unwrap()
            .register("r".into(), handle);
        orch.process_state.set_current_turn_id("r", Some("t"));
        (db, orch)
    }

    pub fn read_notifications(orch: &Orchestrator, db: &Arc<LocalDb>, notifications: Vec<Value>) {
        let (tx, rx) = crossbeam_channel::unbounded();
        for notification in notifications {
            tx.send(notification).unwrap();
        }
        drop(tx);
        CodexBackend::reader_thread_app_server(
            orch,
            &orch.services.emitter,
            "r",
            Some("s".into()),
            rx,
            Arc::new(AppServerClient::for_test_scripted(
                vec![],
                Arc::new(Mutex::new(Vec::new())),
            )),
            Arc::new(Mutex::new(Some("p1".into()))),
            None,
            "codex".into(),
            db.clone(),
            None,
        );
    }

    pub async fn text(db: &LocalDb, sql: &str) -> Option<String> {
        db.query_opt_text(sql, ()).await.unwrap()
    }

    pub fn provider_error(message: &str) -> Value {
        json!({"method": "error", "params": {
            "turnId": "p1",
            "error": {"message": message},
            "willRetry": false,
        }})
    }
}
