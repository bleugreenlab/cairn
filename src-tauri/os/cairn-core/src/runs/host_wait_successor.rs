use crate::agent_process::process::{GoalPauseOwner, ProcessTurnOwner};
use crate::execution::jobs::GoalReactivation;
use crate::models::{TurnEndReason, TurnStartReason, TurnState};
use crate::orchestrator::Orchestrator;
use cairn_common::ids;
use cairn_core_base::storage::{DbError, DbResult, LocalDb, RowExt};
use cairn_db::turso::params;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostWaitKind {
    Permission,
    Question,
}

impl HostWaitKind {
    #[doc(hidden)]
    pub fn start_reason(self) -> TurnStartReason {
        match self {
            HostWaitKind::Permission => TurnStartReason::PermissionResponse,
            HostWaitKind::Question => TurnStartReason::PromptResponse,
        }
    }

    #[doc(hidden)]
    pub fn end_reason(self) -> TurnEndReason {
        match self {
            HostWaitKind::Permission => TurnEndReason::PermissionResumeRefused,
            HostWaitKind::Question => TurnEndReason::QuestionResumeRefused,
        }
    }

    fn label(self) -> &'static str {
        match self {
            HostWaitKind::Permission => "permission",
            HostWaitKind::Question => "question",
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum HostWaitSuccessor {
    ProviderTurnOpen,
    Unowned,
    JobBusy {
        active_turn_id: String,
    },
    ForeignSuccessor {
        turn_id: String,
    },
    Successor {
        turn_id: String,
        inserted: bool,
        state: TurnState,
    },
}

impl HostWaitSuccessor {
    pub(crate) fn resumes_job(&self) -> bool {
        matches!(
            self,
            HostWaitSuccessor::Successor { .. }
                | HostWaitSuccessor::JobBusy { .. }
                | HostWaitSuccessor::ForeignSuccessor { .. }
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostWaitContinuation {
    Driven,
    Held,
    Queued,
    AtNextToolBoundary,
    AfterCurrentWait,
    Refused { reason: String },
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct HostWaitAnswer {
    pub(crate) kind: HostWaitKind,
    pub(crate) id: String,
    pub(crate) suppress_user_event: bool,
    pub(crate) answers_open_tool_call: bool,
    pub(crate) queued_content: Option<String>,
    pub(crate) resolution: Option<crate::turns::queries::ResolutionProvenance>,
}

impl HostWaitAnswer {
    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn permission_for_test(request_id: &str) -> Self {
        Self::permission(request_id)
    }

    pub(crate) fn permission(request_id: &str) -> Self {
        Self {
            kind: HostWaitKind::Permission,
            id: request_id.to_string(),
            suppress_user_event: true,
            answers_open_tool_call: true,
            queued_content: None,
            resolution: None,
        }
    }
}

#[derive(Debug)]
pub struct SuccessorTurnUpdate {
    pub turn_id: String,
    pub(crate) inserted: bool,
    pub(crate) started: bool,
}

pub(crate) async fn emit_successor_turn_events(
    db: &LocalDb,
    emitter: &dyn cairn_core_base::services::EventEmitter,
    update: &SuccessorTurnUpdate,
) {
    if update.inserted {
        let change = crate::notify::turn_db_change_for_id(db, &update.turn_id, "insert").await;
        let _ = emitter.emit("db-change", change);
    }
    if update.started {
        let change = crate::notify::turn_db_change_for_id(db, &update.turn_id, "update").await;
        let _ = emitter.emit("db-change", change);
    }
}

#[doc(hidden)]
pub async fn ensure_host_wait_successor_conn(
    conn: &cairn_db::storage::TrackedConnection,
    run_id: &str,
    predecessor_turn_id: &str,
    kind: HostWaitKind,
) -> DbResult<HostWaitSuccessor> {
    let Some((job_id, session_id)) = run_turn_context(conn, run_id).await? else {
        return Ok(HostWaitSuccessor::Unowned);
    };
    let own_start_reason = kind.start_reason().to_string();

    let existing = {
        let mut rows = conn
            .query(
                "SELECT id, start_reason, state FROM turns WHERE predecessor_id = ?1 \
                 ORDER BY sequence ASC LIMIT 1",
                params![predecessor_turn_id],
            )
            .await?;
        match rows.next().await? {
            Some(row) => Some((row.text(0)?, row.text(1)?, row.text(2)?)),
            None => None,
        }
    };
    if let Some((turn_id, start_reason, state)) = existing {
        if start_reason != own_start_reason {
            return Ok(HostWaitSuccessor::ForeignSuccessor { turn_id });
        }
        let state: TurnState = state.parse().map_err(DbError::Row)?;
        return Ok(HostWaitSuccessor::Successor {
            turn_id,
            inserted: false,
            state,
        });
    }

    let (predecessor_state, predecessor_start_reason) = {
        let mut rows = conn
            .query(
                "SELECT state, start_reason FROM turns WHERE id = ?1 LIMIT 1",
                params![predecessor_turn_id],
            )
            .await?;
        match rows.next().await? {
            Some(row) => (
                row.text(0)?.parse::<TurnState>().map_err(DbError::Row)?,
                row.text(1)?,
            ),
            None => return Ok(HostWaitSuccessor::Unowned),
        }
    };
    // WHY: A wait raised by re-dispatch belongs to the pending successor, not to the warm process's retired turn.
    if predecessor_state == TurnState::Pending && predecessor_start_reason == own_start_reason {
        return Ok(HostWaitSuccessor::Successor {
            turn_id: predecessor_turn_id.to_string(),
            inserted: false,
            state: TurnState::Pending,
        });
    }
    if !predecessor_state.is_terminal() {
        return Ok(HostWaitSuccessor::ProviderTurnOpen);
    }

    let active_turn_id = {
        let mut rows = conn
            .query(
                "SELECT id FROM turns WHERE job_id = ?1 AND state IN ('pending', 'running') \
                 ORDER BY created_at DESC, sequence DESC LIMIT 1",
                params![job_id.as_str()],
            )
            .await?;
        match rows.next().await? {
            Some(row) => Some(row.text(0)?),
            None => None,
        }
    };
    if let Some(active_turn_id) = active_turn_id {
        return Ok(HostWaitSuccessor::JobBusy { active_turn_id });
    }

    let minted = ensure_successor_turn(
        conn,
        &session_id,
        &job_id,
        predecessor_turn_id,
        kind.start_reason(),
    )
    .await?;
    Ok(HostWaitSuccessor::Successor {
        turn_id: minted.turn_id,
        inserted: minted.inserted,
        state: TurnState::Pending,
    })
}

async fn start_host_wait_successor(
    db: &LocalDb,
    run_id: &str,
    predecessor_turn_id: &str,
    kind: HostWaitKind,
) -> DbResult<Option<SuccessorTurnUpdate>> {
    let run_id = run_id.to_string();
    let predecessor_turn_id = predecessor_turn_id.to_string();
    db.write(|conn| {
        let run_id = run_id.clone();
        let predecessor_turn_id = predecessor_turn_id.clone();
        Box::pin(async move {
            match ensure_host_wait_successor_conn(conn, &run_id, &predecessor_turn_id, kind).await?
            {
                HostWaitSuccessor::Successor {
                    turn_id, inserted, ..
                } => {
                    let started = start_turn_for_run(conn, &turn_id, &run_id).await?;
                    Ok(Some(SuccessorTurnUpdate {
                        turn_id,
                        inserted,
                        started,
                    }))
                }
                _ => Ok(None),
            }
        })
    })
    .await
}

#[doc(hidden)]
pub async fn start_inline_host_wait_successor(
    orch: &Orchestrator,
    db: &std::sync::Arc<LocalDb>,
    run_id: &str,
    predecessor_turn_id: &str,
    owner: Option<&ProcessTurnOwner>,
    kind: HostWaitKind,
) -> Result<(), String> {
    let blocking_orch = orch.clone();
    let blocking_db = db.clone();
    let run_id = run_id.to_string();
    let predecessor_turn_id = predecessor_turn_id.to_string();
    let owner = owner.cloned();
    let (update, outcome) = tokio::task::spawn_blocking(move || {
        let result = start_inline_host_wait_successor_locked(
            &blocking_orch,
            &blocking_db,
            &run_id,
            &predecessor_turn_id,
            owner.as_ref(),
            kind,
        )?;
        if result.0.is_some() && result.1.is_err() {
            // WHY: Projection can notify or launch work and must run outside launch authority.
            let job_id = cairn_core_base::storage::run_db_blocking(|| async {
                blocking_db
                    .query_opt(
                        "SELECT job_id FROM runs WHERE id = ?1",
                        params![run_id.as_str()],
                        |row| row.opt_text(0),
                    )
                    .await
                    .map_err(|error| error.to_string())
            })?
            .flatten();
            if let Some(job_id) = job_id {
                if let Err(error) =
                    crate::execution::advancement::recompute_job(&blocking_orch, &job_id)
                {
                    log::warn!("Failed to recompute job after refused inline handoff: {error}");
                }
            }
        }
        Ok::<_, String>(result)
    })
    .await
    .map_err(|error| format!("Inline host-wait handoff task failed: {error}"))??;
    if let Some(update) = update {
        emit_successor_turn_events(db, &*orch.services.emitter, &update).await;
    }
    outcome
}

fn start_inline_host_wait_successor_locked(
    orch: &Orchestrator,
    db: &LocalDb,
    run_id: &str,
    predecessor_turn_id: &str,
    owner: Option<&ProcessTurnOwner>,
    kind: HostWaitKind,
) -> Result<(Option<SuccessorTurnUpdate>, Result<(), String>), String> {
    let job_id = cairn_core_base::storage::run_db_blocking(|| async {
        db.query_opt(
            "SELECT job_id FROM runs WHERE id = ?1",
            params![run_id],
            |row| row.opt_text(0),
        )
        .await
        .map_err(|error| error.to_string())
    })?
    .flatten()
    .ok_or_else(|| format!("Run {run_id} has no owning job"))?;
    let launch_lock = orch.job_launch_lock(&job_id);
    let _guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    // WHY: The outer resume owns the pending turn's start; a re-dispatched wait only returns its answer.
    if is_pending_host_wait_successor(db, predecessor_turn_id)? {
        return Ok((None, Ok(())));
    }
    let valid = owner.is_some_and(|owner| {
        owner.run_id() == run_id
            && owner.turn_id() == predecessor_turn_id
            && !owner.accounting_only()
            && orch.process_state.is_turn_owner_current(owner)
            && !orch.is_turn_terminal_claimed(predecessor_turn_id)
    });
    if !valid {
        let update = cancel_inline_pending_successor(orch, db, &job_id, predecessor_turn_id, kind)?;
        return Ok((
            update,
            Err(format!(
                "Inline {} answer lost its predecessor process ownership",
                kind.label()
            )),
        ));
    }
    let update = match cairn_core_base::storage::run_db_blocking(|| async {
        start_host_wait_successor(db, run_id, predecessor_turn_id, kind)
            .await
            .map_err(|error| error.to_string())
    }) {
        Ok(update) => update,
        Err(error) => {
            let update =
                cancel_inline_pending_successor(orch, db, &job_id, predecessor_turn_id, kind)?;
            return Ok((update, Err(error.to_string())));
        }
    };
    let Some(update) = update else {
        return Ok((None, Ok(())));
    };
    if update.started
        && orch
            .process_state
            .rotate_turn_if_owned(owner.unwrap(), &update.turn_id)
            .is_some()
    {
        return Ok((Some(update), Ok(())));
    }
    if update.started {
        cairn_core_base::storage::run_db_blocking(|| async {
            let (end_reason, turn_id, run_id) = (
                kind.end_reason().to_string(),
                update.turn_id.clone(),
                run_id.to_string(),
            );
            db.write(move |conn| {
                let (end_reason, turn_id, run_id) =
                    (end_reason.clone(), turn_id.clone(), run_id.clone());
                Box::pin(async move {
                    let cancelled = conn
                        .execute(
                            "UPDATE turns SET state = 'cancelled', end_reason = ?1, ended_at = ?2, updated_at = ?2 \
                             WHERE id = ?3 AND run_id = ?4 AND state = 'running'",
                            params![end_reason.as_str(), chrono::Utc::now().timestamp(),
                                turn_id.as_str(), run_id.as_str()],
                        )
                        .await?;
                    if cancelled > 0 {
                        cancelled_turn_written(conn, &turn_id).await?;
                    }
                    let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                        conn,
                        &turn_id,
                        cairn_db::stored_status::jobs::HeadTurn::Idle,
                        chrono::Utc::now().timestamp(),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .map_err(|error| error.to_string())
        })?;
    }
    Ok((
        Some(update),
        Err(format!(
            "Inline {} successor could not acquire its predecessor process ownership",
            kind.label()
        )),
    ))
}

fn is_pending_host_wait_successor(db: &LocalDb, turn_id: &str) -> Result<bool, String> {
    let start_reason = cairn_core_base::storage::run_db_blocking(|| async {
        db.query_opt(
            "SELECT start_reason FROM turns WHERE id = ?1 AND state = 'pending'",
            params![turn_id],
            |row| row.text(0),
        )
        .await
        .map_err(|error| error.to_string())
    })?;
    Ok(start_reason.is_some_and(|reason| {
        [HostWaitKind::Permission, HostWaitKind::Question]
            .iter()
            .any(|kind| reason == kind.start_reason().to_string())
    }))
}

fn cancel_inline_pending_successor(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    predecessor_turn_id: &str,
    kind: HostWaitKind,
) -> Result<Option<SuccessorTurnUpdate>, String> {
    if orch.claimed_launch_run(job_id).is_some() {
        return Ok(None);
    }
    cairn_core_base::storage::run_db_blocking(|| async {
        let turn_id = db.query_opt(
            "SELECT id FROM turns WHERE predecessor_id = ?1 AND start_reason = ?2 AND state = 'pending' \
             AND NOT EXISTS (SELECT 1 FROM runs WHERE job_id = ?3 AND status = 'starting')",
            params![predecessor_turn_id, kind.start_reason().to_string(), job_id],
            |row| row.text(0),
        ).await.map_err(|error| error.to_string())?;
        let Some(turn_id) = turn_id else {
            return Ok(None);
        };
        let (end_reason, cancelled) = (kind.end_reason().to_string(), turn_id.clone());
        let changed = db
            .write(move |conn| {
                let (end_reason, turn_id) = (end_reason.clone(), cancelled.clone());
                Box::pin(async move {
                    let changed = conn
                        .execute(
                            "UPDATE turns SET state = 'cancelled', end_reason = ?1, ended_at = ?2, updated_at = ?2 \
                             WHERE id = ?3 AND state = 'pending'",
                            params![end_reason.as_str(), chrono::Utc::now().timestamp(), turn_id.as_str()],
                        )
                        .await?;
                    if changed > 0 {
                        cancelled_turn_written(conn, &turn_id).await?;
                        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                            conn,
                            &turn_id,
                            cairn_db::stored_status::jobs::HeadTurn::Idle,
                            chrono::Utc::now().timestamp(),
                        )
                        .await?;
                    }
                    Ok(changed)
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        Ok((changed > 0).then_some(SuccessorTurnUpdate {
            turn_id,
            inserted: false,
            started: true,
        }))
    })
}

#[doc(hidden)]
pub async fn continue_into_host_wait_successor(
    orch: &Orchestrator,
    owning_db: &LocalDb,
    wait: &HostWaitAnswer,
    job_id: &str,
    successor_turn_id: &str,
    content: &str,
) -> HostWaitContinuation {
    let label = wait.kind.label();
    let id = wait.id.as_str();
    let context = crate::execution::jobs::ResumeContext {
        suppress_user_event: wait.suppress_user_event,
        goal_reactivation: Some(GoalReactivation::OwnedConditionResolved(
            GoalPauseOwner::UserInput {
                request_id: id.to_string(),
            },
        )),
        preclaimed_successor_turn_id: Some(successor_turn_id.to_string()),
        answers_open_tool_call: wait.answers_open_tool_call,
        unwind_preclaimed_start_as: Some(wait.kind.end_reason()),
        ..Default::default()
    };
    let end_reason = wait.kind.end_reason().to_string();
    let mut launched = false;
    let refusal = match load_successor_turn(owning_db, successor_turn_id).await {
        Ok(Some((TurnState::Pending, _))) => {
            launched = true;
            match crate::execution::jobs::continue_job_impl(
                crate::execution::jobs::WakeCause::Addressed,
                orch,
                job_id,
                Some(crate::execution::jobs::ResumeMessage::cairn(content)),
                None,
                Some(context),
            ) {
                Ok(_) => return HostWaitContinuation::Driven,
                Err(reason) => {
                    #[cfg(any(test, feature = "test-utils"))]
                    testing::after_refused_launch(id).await;
                    match cairn_attention::wakes::provider_limits::saved_continuation(
                        owning_db,
                        job_id,
                        successor_turn_id,
                        orch.services.clock.now(),
                    )
                    .await
                    {
                        Ok(true) => {
                            let change = crate::notify::turn_db_change_for_id(
                                owning_db,
                                successor_turn_id,
                                "update",
                            )
                            .await;
                            let _ = orch.services.emitter.emit("db-change", change);
                            log::info!(
                                "{label} {id}: answered, and its continuation waits in a hold: {reason}"
                            );
                            return HostWaitContinuation::Held;
                        }
                        Ok(false) => {}
                        Err(error) => log::warn!(
                            "{label} {id}: could not read whether a hold took its continuation: {error}"
                        ),
                    }
                    reason
                }
            }
        }
        Ok(Some((state, _))) => format!("successor turn {successor_turn_id} is already {state}"),
        Ok(None) => format!("successor turn {successor_turn_id} not found"),
        Err(error) => format!("could not read successor turn {successor_turn_id}: {error}"),
    };

    let settled = match settle_undriven_successor_locked(
        orch,
        owning_db,
        job_id,
        successor_turn_id,
        &end_reason,
        None,
    ) {
        Ok(settled) => settled,
        Err(error) => {
            log::warn!(
                "{label} {id}: could not classify successor {successor_turn_id} \
                 after a refused resume ({refusal}): {error}; queueing the result"
            );
            false
        }
    };
    if settled {
        let change =
            crate::notify::turn_db_change_for_id(owning_db, successor_turn_id, "update").await;
        let _ = orch.services.emitter.emit("db-change", change);
    }
    let unwound = !settled
        && launched
        && matches!(
            load_successor_turn(owning_db, successor_turn_id).await,
            Ok(Some((TurnState::Cancelled, Some(reason)))) if reason == end_reason
        );
    if settled || unwound {
        record_resume_error(orch, owning_db, wait.kind, id, &refusal).await;
        log::warn!(
            "{label} {id}: answered, but the job could not continue into \
             successor {successor_turn_id} ({refusal}); settled it as {end_reason}"
        );
        return HostWaitContinuation::Refused { reason: refusal };
    }

    let queued = wait.queued_content.as_deref().unwrap_or(content);
    let result = if wait.kind == HostWaitKind::Question {
        crate::authorization::prompts::queue_question_resolution(
            orch,
            owning_db,
            job_id,
            id,
            queued,
            wait.resolution.as_ref(),
        )
        .await
    } else {
        crate::execution::jobs::continue_job_or_enqueue(orch, job_id, Some(queued), None, Some(id))
            .map(|_| ())
    };
    match result {
        Ok(_) => {
            log::info!(
                "{label} {id}: successor {successor_turn_id} is owned by another \
                 launch ({refusal}); queued the result for its next boundary"
            );
            HostWaitContinuation::Queued
        }
        Err(error) => {
            let reason = format!("{refusal}; queueing the result also failed: {error}");
            record_resume_error(orch, owning_db, wait.kind, id, &reason).await;
            log::warn!("{label} {id}: answered, but the result was not delivered: {reason}");
            HostWaitContinuation::Refused { reason }
        }
    }
}

async fn load_successor_turn(
    db: &LocalDb,
    turn_id: &str,
) -> DbResult<Option<(TurnState, Option<String>)>> {
    db.query_opt(
        "SELECT state, end_reason FROM turns WHERE id = ?1",
        params![turn_id],
        |row| {
            let state = row.text(0)?.parse::<TurnState>().map_err(DbError::Row)?;
            Ok((state, row.opt_text(1)?))
        },
    )
    .await
}

pub(crate) async fn settle_failed_host_wait_driver(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    turn_id: &str,
    kind: HostWaitKind,
) {
    match settle_undriven_successor_locked(
        orch,
        db,
        job_id,
        turn_id,
        &kind.end_reason().to_string(),
        None,
    ) {
        Ok(true) => {
            let change = crate::notify::turn_db_change_for_id(db, turn_id, "update").await;
            let _ = orch.services.emitter.emit("db-change", change);
        }
        Ok(false) => {}
        Err(error) => log::warn!(
            "Failed to settle undriven {} successor {turn_id}: {error}",
            kind.label()
        ),
    }
}

pub(crate) async fn settle_failed_permission_group(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
    turn_id: &str,
    request_ids: &[String],
    reason: &str,
) -> Result<bool, String> {
    let settled = settle_undriven_successor_locked(
        orch,
        db,
        job_id,
        turn_id,
        &HostWaitKind::Permission.end_reason().to_string(),
        Some((request_ids, reason)),
    )?;
    if settled {
        let change = crate::notify::turn_db_change_for_id(db, turn_id, "update").await;
        let _ = orch.services.emitter.emit("db-change", change);
        for id in request_ids {
            let change = crate::notify::permission_request_db_change_for_id(db, id, "update").await;
            let _ = orch.services.emitter.emit("db-change", change);
        }
    }
    Ok(settled)
}

fn settle_undriven_successor_locked(
    orch: &Orchestrator,
    owning_db: &LocalDb,
    job_id: &str,
    turn_id: &str,
    end_reason: &str,
    refusals: Option<(&[String], &str)>,
) -> Result<bool, String> {
    let refusals: Option<(Vec<String>, String)> =
        refusals.map(|(ids, reason)| (ids.to_vec(), reason.to_string()));
    let launch_lock = orch.job_launch_lock(job_id);
    let _launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if orch.claimed_launch_run(job_id).is_some() {
        return Ok(false);
    }
    cairn_core_base::storage::run_db_blocking(|| async {
        let Some((TurnState::Pending, _)) = load_successor_turn(owning_db, turn_id)
            .await
            .map_err(|error| error.to_string())?
        else {
            return Ok(false);
        };
        let starting_runs = owning_db
            .query_one(
                "SELECT COUNT(*) FROM runs WHERE job_id = ?1 AND status = 'starting'",
                params![job_id],
                |row| row.i64(0),
            )
            .await
            .map_err(|error| error.to_string())?;
        if starting_runs > 0 {
            return Ok(false);
        }
        let now = chrono::Utc::now().timestamp();
        let (reason, settled_turn) = (end_reason.to_string(), turn_id.to_string());
        let settled = owning_db
            .write(move |conn| {
                let (reason, turn_id) = (reason.clone(), settled_turn.clone());
                let refusals = refusals.clone();
                Box::pin(async move {
                    let settled = conn
                        .execute(
                            "UPDATE turns SET state = 'cancelled', end_reason = ?1, ended_at = ?2, \
                             updated_at = ?2 WHERE id = ?3 AND state = 'pending'",
                            params![reason.as_str(), now, turn_id.as_str()],
                        )
                        .await?;
                    if settled > 0 {
                        if let Some((ids, refusal)) = refusals.as_ref() {
                            for id in ids {
                                conn.execute(
                                    "UPDATE permission_requests SET resume_error = ?2 WHERE id = ?1",
                                    params![id.as_str(), refusal.as_str()],
                                )
                                .await?;
                            }
                        }
                        cancelled_turn_written(conn, &turn_id).await?;
                        let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                            conn,
                            &turn_id,
                            cairn_db::stored_status::jobs::HeadTurn::Idle,
                            now,
                        )
                        .await?;
                    }
                    Ok(settled)
                })
            })
            .await
            .map_err(|error| error.to_string())?;
        if settled > 0 {
            cairn_db::admission_hint::evidence_changed();
        }
        Ok(settled > 0)
    })
}

async fn cancelled_turn_written(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
) -> DbResult<()> {
    use cairn_db::stored_status::notifications as stored;
    let _ = stored::turn_state_written(conn, turn_id, stored::FailureOwner::Operator).await?;
    Ok(())
}

#[doc(hidden)]
pub async fn record_resume_error(
    orch: &Orchestrator,
    owning_db: &LocalDb,
    kind: HostWaitKind,
    id: &str,
    reason: &str,
) {
    let sql = match kind {
        HostWaitKind::Permission => {
            "UPDATE permission_requests SET resume_error = ?2 WHERE id = ?1"
        }
        HostWaitKind::Question => "UPDATE prompts SET resume_error = ?2 WHERE id = ?1",
    };
    if let Err(error) = owning_db.execute(sql, params![id, reason]).await {
        log::warn!(
            "{} {id}: could not record resume refusal: {error}",
            kind.label()
        );
    }
    let change = match kind {
        HostWaitKind::Permission => {
            crate::notify::permission_request_db_change_for_id(owning_db, id, "update").await
        }
        HostWaitKind::Question => {
            crate::notify::prompt_db_change_for_id(owning_db, id, "update").await
        }
    };
    let _ = orch.services.emitter.emit("db-change", change);
}

pub(crate) async fn clear_resume_error(
    orch: &Orchestrator,
    owning_db: &LocalDb,
    id: &str,
) -> Result<(), String> {
    let mut changes = Vec::new();
    for (kind, sql) in [
        (
            HostWaitKind::Permission,
            "UPDATE permission_requests SET resume_error = NULL WHERE id = ?1 AND resume_error IS NOT NULL",
        ),
        (
            HostWaitKind::Question,
            "UPDATE prompts SET resume_error = NULL WHERE id = ?1 AND resume_error IS NOT NULL",
        ),
    ] {
        let cleared = owning_db
            .execute(sql, params![id])
            .await
            .map_err(|error| error.to_string())?;
        if cleared > 0 {
            changes.push(match kind {
                HostWaitKind::Permission => {
                    crate::notify::permission_request_db_change_for_id(owning_db, id, "update")
                        .await
                }
                HostWaitKind::Question => {
                    crate::notify::prompt_db_change_for_id(owning_db, id, "update").await
                }
            });
        }
    }
    for change in changes {
        let _ = orch.services.emitter.emit("db-change", change);
    }
    Ok(())
}

pub(crate) async fn run_turn_context(
    conn: &cairn_db::storage::TrackedConnection,
    run_id: &str,
) -> DbResult<Option<(String, String)>> {
    let mut rows = conn
        .query(
            "SELECT job_id, session_id FROM runs WHERE id = ?1 LIMIT 1",
            params![run_id],
        )
        .await?;
    rows.next()
        .await?
        .map(|row| {
            let job_id = row.opt_text(0)?;
            let session_id = row.opt_text(1)?;
            Ok(job_id.zip(session_id))
        })
        .transpose()
        .map(|value| value.flatten())
}

pub(crate) async fn ensure_successor_turn(
    conn: &cairn_db::storage::TrackedConnection,
    session_id: &str,
    job_id: &str,
    predecessor_turn_id: &str,
    start_reason: TurnStartReason,
) -> DbResult<SuccessorTurnUpdate> {
    let mut rows = conn
        .query(
            "
            SELECT id
            FROM turns
            WHERE predecessor_id = ?1
            ORDER BY sequence ASC
            LIMIT 1
            ",
            params![predecessor_turn_id],
        )
        .await?;
    if let Some(row) = rows.next().await? {
        return Ok(SuccessorTurnUpdate {
            turn_id: row.text(0)?,
            inserted: false,
            started: false,
        });
    }

    let predecessor_state = select_turn_state(conn, predecessor_turn_id).await?;
    if !predecessor_state.is_terminal() {
        return Err(DbError::Row(format!(
            "Predecessor turn {} is in non-terminal state {:?}",
            predecessor_turn_id, predecessor_state
        )));
    }

    let active_turn_count = count_active_job_turns(conn, job_id).await?;
    if active_turn_count > 0 {
        return Err(DbError::Row(format!(
            "Job {} already has an active turn (pending or running)",
            job_id
        )));
    }

    let sequence = next_turn_sequence(conn, session_id).await?;
    let turn_id = ids::mint_child(job_id);
    let start_reason = start_reason.to_string();
    let now = chrono::Utc::now().timestamp() as i32;

    conn.execute(
        "
        INSERT INTO turns (
            id, session_id, run_id, job_id, sequence,
            predecessor_id, state, yield_reason, start_reason,
            created_at, started_at, ended_at, updated_at
        )
        VALUES (?1, ?2, NULL, ?3, ?4, ?5, 'pending', NULL, ?6,
                ?7, NULL, NULL, ?7)
        ",
        params![
            turn_id.as_str(),
            session_id,
            job_id,
            sequence,
            predecessor_turn_id,
            start_reason.as_str(),
            now
        ],
    )
    .await?;
    conn.execute(
        "UPDATE jobs SET current_turn_id = ?1 WHERE id = ?2",
        params![turn_id.as_str(), job_id],
    )
    .await?;
    let _ = cairn_db::stored_status::notifications::turn_started(
        conn,
        job_id,
        &turn_id,
        i64::from(now),
    )
    .await?;
    let _ = cairn_db::stored_status::jobs::set_head_turn(
        conn,
        job_id,
        cairn_db::stored_status::jobs::HeadTurn::Running,
        i64::from(now),
    )
    .await?;

    Ok(SuccessorTurnUpdate {
        turn_id,
        inserted: true,
        started: false,
    })
}

async fn select_turn_state(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
) -> DbResult<TurnState> {
    let mut rows = conn
        .query(
            "SELECT state FROM turns WHERE id = ?1 LIMIT 1",
            params![turn_id],
        )
        .await?;
    let state = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row(format!("Predecessor turn not found: {}", turn_id)))?
        .text(0)?;
    state.parse().map_err(DbError::Row)
}

async fn count_active_job_turns(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> DbResult<i64> {
    let mut rows = conn
        .query(
            "
            SELECT COUNT(*)
            FROM turns
            WHERE job_id = ?1
              AND state IN ('pending', 'running')
            ",
            params![job_id],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row("missing active turn count".to_string()))?;
    row.i64(0)
}

async fn next_turn_sequence(
    conn: &cairn_db::storage::TrackedConnection,
    session_id: &str,
) -> DbResult<i64> {
    let mut rows = conn
        .query(
            "SELECT MAX(sequence) FROM turns WHERE session_id = ?1",
            params![session_id],
        )
        .await?;
    let row = rows
        .next()
        .await?
        .ok_or_else(|| DbError::Row("missing turn sequence".to_string()))?;
    Ok(row.opt_i64(0)?.unwrap_or(0) + 1)
}

async fn start_turn_for_run(
    conn: &cairn_db::storage::TrackedConnection,
    turn_id: &str,
    run_id: &str,
) -> DbResult<bool> {
    let mut rows = conn
        .query(
            "SELECT state FROM turns WHERE id = ?1 LIMIT 1",
            params![turn_id],
        )
        .await?;
    let Some(row) = rows.next().await? else {
        return Err(DbError::Row(format!("Turn not found: {}", turn_id)));
    };
    let state: TurnState = row.text(0)?.parse().map_err(DbError::Row)?;
    drop(rows);
    if state != TurnState::Pending {
        return Ok(false);
    }
    let run = cairn_core_base::storage::query_opt_text_conn(
        conn,
        "SELECT status FROM runs WHERE id = ?1",
        (run_id,),
    )
    .await?;
    match cairn_workflow_core::turn::start_on(&state, run.as_deref()) {
        Ok(()) => {}
        Err(cairn_workflow_core::turn::RUN_SETTLED) => return Ok(false),
        Err(reason) => {
            return Err(DbError::internal(format!(
                "turn {turn_id} cannot start on run {run_id}: {reason}"
            )));
        }
    }

    let now = chrono::Utc::now().timestamp() as i32;
    conn.execute(
        "
        UPDATE turns
        SET state = 'running',
            run_id = ?1,
            started_at = ?2,
            updated_at = ?2
        WHERE id = ?3
        ",
        params![run_id, now, turn_id],
    )
    .await?;
    let _ = cairn_db::stored_status::jobs::set_head_turn_at(
        conn,
        turn_id,
        cairn_db::stored_status::jobs::HeadTurn::Running,
        i64::from(now),
    )
    .await?;
    Ok(true)
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod testing {
    use tokio::sync::oneshot::{channel, Receiver, Sender};

    type Barrier = (Sender<()>, Receiver<()>);
    static REFUSED_LAUNCHES: std::sync::LazyLock<
        std::sync::Mutex<std::collections::HashMap<String, Barrier>>,
    > = std::sync::LazyLock::new(Default::default);

    pub(super) async fn after_refused_launch(request_id: &str) {
        let barrier = REFUSED_LAUNCHES.lock().unwrap().remove(request_id);
        if let Some((entered, release)) = barrier {
            let _ = entered.send(());
            release.await.expect("race fixture must release its answer");
        }
    }

    #[doc(hidden)]
    pub fn hold_refused_launch(request_id: &str) -> (Receiver<()>, Sender<()>) {
        let (entered_tx, entered_rx) = channel();
        let (release_tx, release_rx) = channel();
        assert!(REFUSED_LAUNCHES
            .lock()
            .unwrap()
            .insert(request_id.to_string(), (entered_tx, release_rx))
            .is_none());
        (entered_rx, release_tx)
    }
}
