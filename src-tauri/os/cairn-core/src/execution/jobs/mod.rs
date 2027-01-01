pub use cairn_workflow::effects::types::WakeCause;

use crate::agent_process::stream::TranscriptEvent;
use crate::config::{agents as config_agents, ConfigResult};
use crate::db_records::{db_job_from_row, DbJob, DbRecipeNode, JOB_COLUMNS};
use crate::execution::step_behavior::resolve_node_behavior;
use crate::models::{
    AgentConfig, AgentSnapshot, ExecutionSnapshot, Job, JobStatus, Model, OutputSchema,
    OutputSchemaInfo, Run, RunStatus, Session, SessionStatus, TurnStartReason, TurnState,
};
use crate::orchestrator::Orchestrator;
use crate::transcripts::stream_store::{insert_event, insert_event_stamping_pushes, EventInsert};
use cairn_common::ids;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

mod admission_renewal;
pub(crate) use admission_renewal::AdmissionRenewal;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod branch_posture;
#[cfg(not(any(test, feature = "test-utils")))]
mod branch_posture;
pub(crate) use branch_posture::{branch_posture, unstarted_node_refusal};
#[doc(hidden)]
pub mod calls;
mod child_tasks;
pub mod config_loading;
pub(crate) use config_loading::load_job_prompt_pins;
mod goal_intent;
mod held;
pub(crate) use held::resume_held_continuation;
mod inputs;
pub mod launch_context;
pub mod lifecycle;
pub mod liveness;
#[doc(hidden)]
pub mod node_selection;
pub(crate) use node_selection::pinned;
#[doc(hidden)]
pub use node_selection::probe_launch;
pub mod ordinary_admission;
#[doc(hidden)]
pub use ordinary_admission::promote_private_lane;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use ordinary_admission::start_leased_for_test;
pub mod persistence;
pub mod private_lane;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod refusal_failover;
#[cfg(not(any(test, feature = "test-utils")))]
mod refusal_failover;
pub(crate) use refusal_failover::{handle_provider_refusal, RefusedTurn};
#[doc(hidden)]
pub mod replacement;
#[doc(hidden)]
pub mod rollover;
pub use private_lane::{
    boot_ramp_active, call_lane_budgets, describe_call_lane, describe_job_launch, describe_lane,
    describe_shortfall, private_lane_budgets, private_lane_budgets_from,
    promote_private_lanes_blocking, spawn_produced_first_output, spawn_reports_first_output,
    withdraw_orphaned_ordinary_admissions, CallLaneBudget, PrivateLaneLedger, BOOT_RAMP_HORIZON,
};
pub(super) fn promote_private_queue_after_reseat(orch: &crate::orchestrator::Orchestrator) {
    private_lane::promote_private_lanes(orch);
}

#[cfg(any(test, feature = "test-utils"))]
pub fn promote_private_lanes_for_test(orch: &Orchestrator) {
    // WHY: A background trigger may already own the lane; wait for its folded pass to cover this trigger too.
    private_lane::promote_private_lanes_blocking(orch);
    orch.private_lanes.wait_for_passes();
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod parked_writes;

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use persistence::prepare_session_for_test;
mod slash_commands;
#[doc(hidden)]
pub mod snapshots;
pub mod speech;
pub mod stale_plan;
mod status;
#[doc(hidden)]
pub mod turns;
pub mod workflow;

pub(crate) use calls::{
    heal_settled_call_admissions, on_call_run_finalized, prepare_call_run,
    prepared_call_provider_metadata, promote_call_lanes, start_call_run,
};
pub(crate) use ordinary_admission::{
    occupant_is_stale, recover_on_startup as recover_ordinary_admissions_on_startup,
};

pub use calls::restart_call;

pub(crate) use calls::fail_orphaned_calls_on_startup;
pub use child_tasks::{create_child_task, create_child_task_attributed};
#[doc(hidden)]
pub use goal_intent::goal_intent_for_job;
pub(crate) use goal_intent::{goal_intent_for_run, record_goal_intent_attributed};
pub use goal_intent::{
    job_goal_state, set_job_goal_intent, set_job_goal_intent_attributed, GoalDisplay, GoalIntent,
    JobGoalState,
};
pub use inputs::find_downstream_artifact_schema_conn;
pub(crate) use inputs::find_downstream_artifact_schema_with_snapshot_conn;
pub use inputs::is_delivery_node_conn;
pub use inputs::is_long_running_node_conn;
pub(crate) use inputs::node_ships_a_pr_conn;
pub use inputs::resolve_ctx_self_schemas_conn;
pub(crate) use inputs::resolve_ctx_self_schemas_with_snapshot;
pub(crate) use inputs::resolve_instruction_prompt_conn;
pub(crate) use lifecycle::{
    continue_automatic_retry, continue_job_launch_locked_for_operator_compact,
    continue_job_launch_locked_for_recovery, continue_job_launch_locked_for_set_aside,
    OperatorBoundary, RecoveryContinuation,
};

#[doc(hidden)]
pub use lifecycle::current_session_refuses_turns;
#[doc(hidden)]
pub use lifecycle::GoalReactivation;
pub use lifecycle::{
    compose_launch_inputs, continue_job_impl, continue_job_or_enqueue,
    continue_job_or_enqueue_as_operator, continue_job_or_enqueue_as_remote, on_job_complete_impl,
    prepare_job, preview_job_digest, resume_job_from_digest, DigestPreview, MessageCustody,
    ResumeContext,
};
#[cfg(any(test, feature = "test-utils"))]
pub use lifecycle::{
    continue_job_or_enqueue_with_before_resume_for_test, in_flight_launch_for_test,
    reconcile_stale_active_turn_for_continue_for_test,
};
pub(crate) use lifecycle::{
    continue_provider_refusal_failover, recover_unresolvable_session_from_digest,
    resume_job_from_digest_attributed, warn_native_thread_compaction, GoalReconciliation,
    JobRunnable,
};
#[cfg(any(test, feature = "test-utils"))]
pub use lifecycle::{select_job_coordinate, CoordinateRequest, ParentCoordinate};
pub use persistence::live_run_for_job;
pub use persistence::load_job_conn;
pub(crate) use slash_commands::resolve_skill_slash_command;
#[cfg(feature = "test-utils")]
pub use snapshots::deliver_queued_messages_for_test;
pub(crate) use snapshots::queued_transcript_event;
#[cfg(test)]
pub(crate) use snapshots::{store_seed_event_with_turn, store_user_event_with_turn};
pub use speech::ResumeMessage;
#[doc(hidden)]
pub use turns::{admit_codex_goal_turn, CodexGoalTurnAdmission};
pub(crate) use turns::{
    admit_codex_turn, goal_admission_reads_job_status, goal_start_superseded_by_delivery,
};

pub(crate) use snapshots::{
    ensure_host_agent_snapshot, install_prepared_host_conn, prepare_thread_host,
    seat_job_selection, PreparedHost, SnapshotFreshness,
};

pub(crate) use snapshots::store_blocking_write_result_with_resolution;
pub use snapshots::{ensure_job_agent_snapshot, run_is_read_only};
pub use snapshots::{store_tool_result_event_with_resolution, store_tool_result_event_with_turn};

#[cfg(any(test, feature = "test-utils"))]
pub use snapshots::store_continuation_event_with_turn;
pub use snapshots::store_launch_event_with_turn;
pub(crate) use workflow::delete_workflow_run_row;
pub use workflow::is_workflow_agent_config;
pub use workflow::is_workflow_job;
pub(crate) use workflow::mark_workflow_unfenced;
pub(crate) use workflow::prepare_workflow_run;
pub(crate) use workflow::redispatch_crashed_workflows;
pub(crate) use workflow::start_workflow_run;
pub(crate) use workflow::CreateWorkflowRunInput;

pub use workflow::restart_workflow;

pub use workflow::{launch_standalone_workflow, LaunchedWorkflow};

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub use turns::create_followup_turn;
#[doc(hidden)]
pub use turns::start_turn;
pub(crate) use turns::TURN_AWAITS_LAUNCH_SQL;
#[doc(hidden)]
pub use turns::{abandon_pending_retry_if_head_matches, claim_retry_successor_if_head_matches};
pub(crate) use turns::{
    claim_retry_turn_start, consecutive_retry_turn_count, consecutive_retry_turn_count_conn,
};

use config_loading::*;
use inputs::*;
use persistence::*;
use snapshots::*;
use status::*;
use turns::*;

use crate::runs::queries::{run_from_row, RUN_COLUMNS};

pub const RESERVATION_HELD_EXIT_REASON: &str = "reservation_held";

#[doc(hidden)]
pub fn hold_start_for_reservation(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job_id: &str,
    execution_id: &str,
    reserved: crate::orchestrator::ReservedElsewhere,
) -> Result<(), String> {
    let now = chrono::Utc::now().timestamp();
    let reason = reserved.to_string();
    let run_id = run_db({
        let db = owning_db.clone();
        let (job_id, reason) = (job_id.to_string(), reason.clone());
        async move {
            db.write(move |conn| {
                let (job_id, reason) = (job_id.clone(), reason.clone());
                Box::pin(async move {
                    let run_id = ids::mint_child(&job_id);
                    conn.execute(
                        "INSERT INTO runs (id, job_id, status, error_message, exit_reason, exited_at, created_at, updated_at, start_mode)
                         VALUES (?1, ?2, 'crashed', ?3, ?4, ?5, ?5, ?5, 'fresh')",
                        params![run_id.as_str(), job_id.as_str(), reason.as_str(), RESERVATION_HELD_EXIT_REASON, now],
                    )
                    .await?;
                    conn.execute(
                        "UPDATE jobs SET status = 'pending', updated_at = ?2
                         WHERE id = ?1 AND status IN ('pending', 'running')",
                        params![job_id.as_str(), now],
                    )
                    .await?;
                    Ok(run_id)
                })
            })
            .await
            .map_err(|error: DbError| error.to_string())
        }
    })?;
    let outbox_entry_id = run_db({
        let db = orch.db.local.clone();
        let execution_id = execution_id.to_string();
        async move {
            crate::effects::outbox::insert_pending_with_payload_async(
                &db,
                "advance_dag",
                &execution_id,
                "{}",
            )
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    log::info!(
        "[prepare_job] job {job_id}: held on run {run_id} until {} of {} {} released: {reason}",
        reserved.names.join(", "),
        reserved.store.display(),
        if reserved.names.len() == 1 {
            "is"
        } else {
            "are"
        },
    );
    if let Err(error) = crate::execution::advancement::recompute_job(orch, job_id) {
        log::warn!("[prepare_job] job {job_id}: re-deriving the held job failed: {error}");
    }
    let waker = orch.clone();
    let (job, execution) = (job_id.to_string(), execution_id.to_string());
    orch.spawn_detached(async move {
        waker
            .reservations_released(&reserved.store, &reserved.names)
            .await;
        log::info!("[prepare_job] job {job}: the reservation that held it is released; advancing {execution}");
        match &waker.effect_tx {
            Some(tx) => {
                let _ = tx.send(crate::effects::types::WorkflowEffect::AdvanceDag {
                    execution_id: execution,
                    outbox_entry_id: Some(outbox_entry_id),
                });
            }
            None => log::warn!(
                "[prepare_job] job {job}: no effect loop to advance {execution}; the outbox \
                 entry {outbox_entry_id} replays at the next start"
            ),
        }
    });
    let (run_change, job_change) = run_db({
        let db = owning_db.clone();
        let job_id = job_id.to_string();
        async move {
            Ok::<_, String>((
                crate::notify::run_db_change_for_id(&db, &run_id, "update").await,
                crate::notify::job_db_change_for_id(&db, &job_id, "update").await,
            ))
        }
    })?;
    let _ = orch.services.emitter.emit("db-change", run_change);
    let _ = orch.services.emitter.emit("db-change", job_change);
    Ok(())
}

pub(crate) fn hold_refused_launch(
    owning_db: &Arc<LocalDb>,
    job_id: &str,
    kind: cairn_attention::wakes::provider_limits::HoldKind,
    run_id: Option<&str>,
    turn_id: Option<&str>,
    refusal: &cairn_models::types::supply::CapacityRefusal,
    resume_json: Option<&str>,
) -> Result<(), String> {
    hold_unread_launch(
        owning_db,
        job_id,
        kind,
        run_id,
        turn_id,
        refusal,
        resume_json,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn hold_unread_launch(
    owning_db: &Arc<LocalDb>,
    job_id: &str,
    kind: cairn_attention::wakes::provider_limits::HoldKind,
    run_id: Option<&str>,
    turn_id: Option<&str>,
    refusal: &cairn_models::types::supply::CapacityRefusal,
    resume_json: Option<&str>,
    login_account: Option<&str>,
) -> Result<(), String> {
    let subject =
        cairn_attention::wakes::provider_limits::integration_update_model_ref(&refusal.subject)
            .or_else(|| {
                cairn_attention::wakes::provider_limits::sign_in_wait_model_ref(&refusal.subject)
            })
            .unwrap_or(&refusal.subject);
    let backend = subject
        .split_once('/')
        .filter(|_| !subject.starts_with('['))
        .map_or(crate::backends::CLAUDE_FAMILY_BACKEND, |(backend, _)| {
            backend
        })
        .to_string();
    let refused = cairn_attention::wakes::provider_limits::SupplyRefusal {
        job_id: job_id.to_string(),
        kind,
        backend,
        run_id: run_id.map(str::to_string),
        turn_id: turn_id.map(str::to_string),
        refusal: refusal.clone(),
        now: chrono::Utc::now().timestamp(),
    };
    let db = owning_db.clone();
    let resume_json = resume_json.map(str::to_string);
    let login_account = login_account.map(str::to_string);
    let hold = run_db(async move {
        cairn_attention::wakes::provider_limits::arm_refused_launch(
            &db,
            refused,
            resume_json,
            login_account,
        )
        .await
    })?;
    log::info!(
        "[supply] job {job_id}: {} hold {} armed, retry at {:?}: {}",
        hold.kind.as_str(),
        hold.id,
        hold.retry_not_before,
        refusal.reason
    );
    Ok(())
}

pub(crate) fn continuation_is_held(owning_db: &Arc<LocalDb>, job_id: &str, turn_id: &str) -> bool {
    let (db, job, turn) = (owning_db.clone(), job_id.to_string(), turn_id.to_string());
    run_db(async move {
        cairn_attention::wakes::provider_limits::saved_continuation(
            &db,
            &job,
            &turn,
            chrono::Utc::now().timestamp(),
        )
        .await
    })
    .unwrap_or_else(|error| {
        log::warn!("could not read whether a hold took job {job_id}'s continuation: {error}");
        false
    })
}

pub async fn mark_job_start_failed(
    orch: &Orchestrator,
    owning_db: &LocalDb,
    job_id: &str,
    error: &str,
    preparation_failed: bool,
) {
    match crate::orchestrator::wakes::settle_supply_held_start(orch, owning_db, job_id, error).await
    {
        Ok(true) => return,
        Ok(false) => {}
        Err(hold_error) => {
            log::warn!(
                "Could not read job {job_id}'s supply hold before failing its start: {hold_error}"
            );
        }
    }
    let exit_reason = if preparation_failed {
        "job_preparation_failed"
    } else {
        "session_start_failed"
    };
    let job_id_owned = job_id.to_string();
    let latest_run_id: Option<String> = owning_db
        .read(|conn| {
            let job_id = job_id_owned.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        concat!(
                            "SELECT r.id FROM runs r WHERE r.job_id = ?1 AND NOT ",
                            cairn_db::primer_run_sql!("r"),
                            " ORDER BY r.created_at DESC LIMIT 1"
                        ),
                        (job_id.as_str(),),
                    )
                    .await?;
                rows.next().await?.map(|row| row.text(0)).transpose()
            })
        })
        .await
        .ok()
        .flatten();

    let latest_run_id = match latest_run_id {
        Some(run_id) => Some(run_id),
        None => {
            let run_id = ids::mint_child(job_id);
            let now = chrono::Utc::now().timestamp();
            let inserted = owning_db
                .write(|conn| {
                    let run_id = run_id.clone();
                    let job_id = job_id.to_string();
                    let error = error.to_string();
                    Box::pin(async move {
                        conn.execute(
                            "INSERT INTO runs (id, job_id, status, error_message, exit_reason, created_at, updated_at, start_mode)
                             VALUES (?1, ?2, 'crashed', ?3, ?4, ?5, ?5, 'fresh')",
                            params![run_id.as_str(), job_id.as_str(), error.as_str(), exit_reason, now],
                        )
                        .await?;
                        Ok(())
                    })
                })
                .await;
            match inserted {
                Ok(()) => Some(run_id),
                Err(insert_error) => {
                    log::error!(
                        "Failed to persist preparation error for job {job_id}: {insert_error}"
                    );
                    None
                }
            }
        }
    };

    if let Some(run_id) = latest_run_id.clone() {
        let _ = crate::transitions::transition_run(
            owning_db,
            &run_id,
            RunStatus::Crashed,
            &*orch.services.emitter,
        )
        .await;
        let error_owned = error.to_string();
        let _ = owning_db
            .write(|conn| {
                let run_id = run_id.clone();
                let error_owned = error_owned.clone();
                Box::pin(async move {
                    conn.execute(
                        "UPDATE runs SET error_message = ?1, exit_reason = ?2 WHERE id = ?3",
                        params![error_owned, exit_reason, run_id],
                    )
                    .await?;
                    Ok(())
                })
            })
            .await;
    }

    if let Err(e) = crate::execution::advancement::mark_job_failed(orch, job_id, error) {
        log::error!("Failed to transition job {} to failed: {}", job_id, e);
    }

    match cairn_core_base::jobs::queries::get_job(owning_db, job_id).await {
        Ok(job) => {
            let _ = orch
                .services
                .emitter
                .emit("db-change", crate::notify::job_db_change(&job, "update"));
        }
        Err(e) => {
            log::warn!("Failed to reload job {} for db-change: {}", job_id, e);
            let change = crate::notify::job_db_change_for_id(owning_db, job_id, "update").await;
            let _ = orch.services.emitter.emit("db-change", change);
        }
    }

    wake_waiters_of_settled_job(orch, job_id, latest_run_id.as_deref());
}

// WHY: The resume gate can launch the parent, so it must not re-enter admission from a promoted start failure.
pub(crate) fn wake_waiters_of_settled_job(orch: &Orchestrator, job_id: &str, run_id: Option<&str>) {
    if let Some(run_id) = run_id {
        let _ = orch.run_completions.send(run_id.to_string());
    }
    let orch = orch.clone();
    let job_id = job_id.to_string();
    let thread_job_id = job_id.clone();
    let spawned = std::thread::Builder::new()
        .name("settled-job-wake".to_string())
        .spawn(move || {
            if let Err(error) =
                crate::execution::delegation::resume_suspended_parent_after_task_completion(
                    &orch,
                    &thread_job_id,
                )
            {
                log::warn!(
                    "Failed to wake the parent of job {thread_job_id} after it settled: {error}"
                );
            }
        });
    if let Err(error) = spawned {
        log::error!("Could not wake the parent of job {job_id} after it settled: {error}");
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateChildTaskInput {
    pub parent_job_id: String,
    pub description: String,
    pub prompt: String,
    pub subagent_type: String,
    #[serde(default)]
    pub models: Option<Vec<cairn_config::allotment::AllotmentEntry>>,
}

// WHY: Only the readiness-gated jobs funnel may reach this handoff, or a spawn could race startup recovery.
#[allow(clippy::too_many_arguments)]
fn start_ordinary_session(
    orch: &Orchestrator,
    run_id: &str,
    prompt: &str,
    session_start: crate::backends::SessionStart,
    job_model: Option<Model>,
    agent_config: Option<&AgentConfig>,
    artifact_schema_info: Option<&OutputSchemaInfo>,
    execution_id: Option<&str>,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    opening_author: cairn_models::interface::session::InputAuthor,
    launch_branch: Option<&cairn_core_base::storage::PreparedLaunchBranch>,
    prepared_turn: crate::backends::PreparedTurnReceiver,
    credential_access: crate::credentials::CredentialAccess,
    login_account: Option<String>,
) -> Result<(), String> {
    crate::orchestrator::session::start_agent_session(
        orch,
        run_id,
        prompt,
        session_start,
        job_model,
        Some(prepared_turn),
        agent_config,
        artifact_schema_info,
        false,
        false,
        execution_id,
        identity_override,
        opening_author,
        launch_branch,
        credential_access,
        login_account,
    )
}

pub fn start_prepared_job_session(
    orch: &Orchestrator,
    mut prepared: PreparedJob,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
) -> Result<bool, String> {
    let (run_id, turn_id) = (prepared.run_id.clone(), prepared.turn_id.clone());
    let admitted = match prepared.execution_id.as_deref() {
        Some(execution_id) => {
            let backend = ordinary_admission::backend_key_for(&prepared);
            run_db_borrowed(orch.inference().admit_launch(
                orch,
                execution_id,
                &prepared.job_id,
                &backend,
            ))
            .map(|_| ())
        }
        None => Ok(()),
    };
    admitted
        .and_then(|()| ordinary_admission::enqueue_or_start(orch, &mut prepared, identity_override))
        .inspect_err(|_| {
            ordinary_admission::return_undelivered_attention(
                orch,
                &run_id,
                &turn_id,
                crate::orchestrator::attention_push::TurnDelivery::Unknown,
            )
        })
}

fn start_ordinary_session_now(
    orch: &Orchestrator,
    prepared: &PreparedJob,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    prepared_turn: crate::backends::PreparedTurnReceiver,
) -> Result<(), String> {
    start_ordinary_session(
        orch,
        &prepared.run_id,
        &prepared.prompt,
        prepared.session_start.clone(),
        prepared.job_model.clone(),
        prepared.agent_config.as_ref(),
        prepared.artifact_schema_info.as_ref(),
        prepared.execution_id.as_deref(),
        identity_override,
        lifecycle::prepared_launch_author(
            prepared.initial_input_is_operator,
            prepared.resume_json.as_deref(),
        ),
        prepared.launch_branch.as_ref(),
        prepared_turn,
        prepared.credential_access,
        prepared.login_account.clone(),
    )
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateChildTaskResult {
    pub job_id: String,
    run_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launch_adjustment: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CallBranchPolicy {
    #[default]
    Inherit,
    None,
}

#[doc(hidden)]
pub struct CreateCallRunInput {
    pub parent_job_id: String,
    pub execution_id: Option<String>,
    pub subagent_type: String,
    pub description: String,
    pub prompt: String,
    pub models: Option<Vec<cairn_config::allotment::AllotmentEntry>>,
    pub output_contract: crate::models::DelegatedOutputContract,
    pub branch_policy: CallBranchPolicy,
    pub label: Option<String>,
    pub phase: Option<String>,
    pub parent_tool_use_id: Option<String>,
    pub task_index: Option<i32>,
    pub workflow_journal_link: Option<crate::workflow_journal::CallLink>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct PreparedCallRun {
    pub job_id: String,
    pub run_id: String,
    pub session_id: String,
    pub agent_config: AgentConfig,
    pub selected_model: Option<Model>,
    pub prompt: String,
    pub output_schema: OutputSchemaInfo,
    pub execution_id: Option<String>,
}

pub struct PreparedJob {
    pub launch_branch: Option<cairn_core_base::storage::PreparedLaunchBranch>,
    pub resume_json: Option<String>,
    pub initial_input_is_operator: bool,
    pub credential_access: crate::credentials::CredentialAccess,
    pub login_account: Option<String>,
    pub job_id: String,
    pub project_id: String,
    pub run_id: String,
    pub session_id: String,
    pub session_start: crate::backends::SessionStart,
    pub prompt: String,
    pub job_model: Option<Model>,
    pub agent_config: Option<AgentConfig>,
    pub artifact_schema_info: Option<OutputSchemaInfo>,
    pub execution_id: Option<String>,
    pub turn_id: String,
    pub start_reason: TurnStartReason,
    pub origin: cairn_core_base::storage::LaunchOrigin,
    // WHY: Keep this claim through process registration so a concurrent resume cannot launch a second process on the session.
    pub launch_claim: Option<crate::orchestrator::JobLaunchClaim>,
}

pub enum JobPreparation {
    Prepared(Box<PreparedJob>),
    AlreadyLaunching { run_id: String },
    HeldForReservation { reason: String },
    HeldForSeat,
    Withdrawn { reason: String },
}

fn run_start_mode(session_start: &crate::backends::SessionStart) -> &'static str {
    match session_start {
        crate::backends::SessionStart::New { .. } => "fresh",
        crate::backends::SessionStart::Resume { .. } => "resume",
        crate::backends::SessionStart::Rewind { .. } => "rewind",
        crate::backends::SessionStart::Fork { .. } => "fork",
        crate::backends::SessionStart::Snapshot { .. } => "snapshot",
    }
}

fn resolve_continue_session_start(
    session: &crate::models::Session,
) -> Result<crate::backends::SessionStart, String> {
    if let Some(backend_id) = session.backend_id.clone() {
        return Ok(crate::backends::SessionStart::Resume {
            session_id: session.id.clone(),
            backend_id,
        });
    }

    Err(format!(
        "Session {} has no confirmed backend resume handle; cannot continue an unstarted or failed startup",
        &session.id[..session.id.len().min(8)]
    ))
}

#[doc(hidden)]
pub fn run_db<T, Fut>(future: Fut) -> Result<T, String>
where
    T: Send + 'static,
    Fut: Future<Output = Result<T, String>> + Send + 'static,
{
    cairn_core_base::storage::run_db_blocking(move || future)
}

fn run_db_borrowed<T>(future: impl Future<Output = Result<T, String>> + Send) -> Result<T, String>
where
    T: Send,
{
    cairn_core_base::storage::run_db_blocking(move || future)
}

fn db_error(context: &str, error: DbError) -> String {
    format!("{context}: {error}")
}
