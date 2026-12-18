#![cfg_attr(not(test), allow(unused_imports, dead_code))]
use super::*;

use crate::resource_support::values::VerbatimTurns;
use crate::sessions::queries::RotationReason;
use crate::threads::compaction::CompactionTrigger;
use crate::threads::ThreadCompaction;
use cairn_models::continuation::{
    decide_continue_action, prefix_cache_reading, price_cold_rebuild, prompt_cache_horizon_secs,
    reseed_step, window_pressure_reached, CacheDecision, ColdCause, ColdRebuild, ContinueAction,
    PrefixCacheState, PrefixReading, ReseedStep, ResumeBackend,
};

/// Log target for the continuation's cache-reading diagnostics.
pub(crate) const CONTINUATION_LOG_TARGET: &str = "cairn::continuation";

// ============================================================================
// on_job_complete_impl
// ============================================================================

#[derive(Debug)]
pub enum PushJobCoordinate {
    Node {
        project: String,
        number: i32,
        exec_seq: i32,
        node: String,
    },
    Task {
        project: String,
        number: i32,
        exec_seq: i32,
        node: String,
        task: String,
    },
}

/// Deliver an already-prepared turn to a process that became warm after the
/// cold launch decision. The caller owns the job launch lock and the durable
/// turn/event; this is the same occupancy-before-stdin continuation boundary as
/// ordinary warm reuse, without allocating another run, turn, or launch claim.
pub(super) fn deliver_prepared_warm_continuation(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    run_id: &str,
    launch: &cairn_core_base::storage::PreparedOrdinaryLaunch,
    project_id: &str,
) -> Result<(), String> {
    let turn_id = launch.turn_id.as_str();
    let identity = orch
        .process_state
        .capture_process_identity(run_id)
        .ok_or_else(|| format!("process {run_id} disappeared before prepared turn attachment"))?;
    let mut pending_launch_turn =
        PendingLaunchTurnGuard::for_turn(orch, owning_db.clone(), turn_id);
    pending_launch_turn.run_id = Some(super::start_prepared_turn_and_publish(
        orch,
        turn_id,
        &launch.run_id,
        &identity,
    )?);
    let project_key = run_db({
        let db = owning_db.clone();
        let project_id = project_id.to_string();
        async move {
            db.query_opt_text("SELECT key FROM projects WHERE id = ?1", (project_id,))
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| "resume project authority is unavailable".to_string())
        }
    })?;
    let image_project_id = project_id.to_string();
    let prompt = launch.prompt.clone();
    let resolved = cairn_core_base::storage::run_db_blocking(move || async move {
        crate::agent_process::stdin::resolve_stable_images(
            &orch.db,
            &image_project_id,
            &project_key,
            prompt,
        )
        .await
    })?;
    resolved.record_note(orch, run_id, Some(&launch.session_id), Some(turn_id));
    let author = prepared_launch_author(launch.origin, launch.resume_json.as_deref());
    pending_launch_turn.check_delivery(
        &launch.session_id,
        author,
        crate::backends::stdin::send_user_message(
            &orch.process_state,
            run_id,
            &resolved.content,
            &launch.session_id,
            None,
            author,
        ),
    )?;
    crate::backends::rewind_checkpoint::bind_delivered_turn(
        owning_db,
        run_id,
        Some(turn_id),
        crate::backends::stdin::delivery_receipt(&orch.process_state, run_id),
    );
    pending_launch_turn.adopted();
    super::stale_plan::confirm_delivered(orch, turn_id, run_id);
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GoalReactivation {
    Operator {
        kind: &'static str,
        id: Option<String>,
    },
    OwnedConditionResolved(crate::agent_process::process::GoalPauseOwner),
}

/// Evidence from the authoritative jobs row. Only unowned pauses can use it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JobRunnable {
    Attested,
    Unknown,
}

/// What the authoritative jobs row says about the provider goal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GoalReconciliation {
    Active,
    Paused(crate::agent_process::process::JobPauseState),
    Blocked,
    Complete,
}

impl GoalReactivation {
    pub(crate) fn operator_message(id: &str) -> Self {
        Self::Operator {
            kind: "operator_message",
            id: Some(id.to_string()),
        }
    }

    fn explicit_resume(id: Option<&str>) -> Self {
        Self::Operator {
            kind: "explicit_resume",
            id: id.map(str::to_string),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SessionBoundary {
    kind: &'static str,
    from_backend: Option<String>,
    to_backend: Option<String>,
    model: Option<String>,
    seed_bytes: Option<usize>,
    /// Why this continuation cost what it did, when a prompt-cache reading was
    /// part of choosing it. `None` on the ordinary warm continuation, which
    /// keeps that payload byte-identical to what it has always been.
    cache: Option<CacheDecision>,
    /// Who asked for this boundary, when it was not the system's own decision.
    /// Absent everywhere but an operator Compact, so every other payload stays
    /// byte-identical.
    initiated_by: Option<&'static str>,
    /// Why a replacement happened, when its kind alone does not say. `None`
    /// keeps every other boundary's payload byte-identical.
    reason: Option<String>,
}

/// The boundary reason for a session replaced because its first provider
/// launch never confirmed.
const UNCONFIRMED_FIRST_LAUNCH_BOUNDARY_REASON: &str = "unconfirmed_first_launch";

/// The boundary reason for a session rebuilt automatically because the backend
/// could not resolve its native resume handle. Without it the rebuild reads
/// exactly like an operator's **resume from digest**, and the user watches a
/// digest-seeded turn appear with no account of why.
const SESSION_UNRESOLVABLE_BOUNDARY_REASON: &str = "session_unresolvable";

/// The boundary reason for a successor that was to fork a closed Claude
/// session whose native transcript is gone, and was rebuilt from its digest
/// instead.
const CLAUDE_TRANSCRIPT_MISSING_BOUNDARY_REASON: &str = "transcript_missing";

impl SessionBoundary {
    fn provider_change(from: String, to: String, model: Option<&str>, seed_bytes: usize) -> Self {
        Self {
            kind: "provider_change",
            from_backend: Some(from),
            to_backend: Some(to),
            model: model.map(str::to_string),
            seed_bytes: Some(seed_bytes),
            cache: None,
            initiated_by: None,
            reason: None,
        }
    }

    pub fn digest_reseed(backend: String, seed_bytes: usize) -> Self {
        Self {
            kind: "digest_reseed",
            from_backend: Some(backend.clone()),
            to_backend: Some(backend),
            model: None,
            seed_bytes: Some(seed_bytes),
            cache: None,
            initiated_by: None,
            reason: None,
        }
    }

    /// Mark a boundary the operator asked for, as distinct from one a
    /// continuation decided on.
    fn initiated_by_operator(mut self) -> Self {
        self.initiated_by = Some("operator");
        self
    }

    pub fn native_resume(model: Option<&str>, backend: Option<&str>) -> Self {
        Self {
            kind: "native_resume_new_process",
            from_backend: backend.map(str::to_string),
            to_backend: backend.map(str::to_string),
            model: model.map(str::to_string),
            seed_bytes: None,
            cache: None,
            initiated_by: None,
            reason: None,
        }
    }

    fn fresh(model: Option<&str>, backend: Option<&str>) -> Self {
        Self {
            kind: "fresh",
            from_backend: None,
            to_backend: backend.map(str::to_string),
            model: model.map(str::to_string),
            seed_bytes: None,
            cache: None,
            initiated_by: None,
            reason: None,
        }
    }

    /// Attach the cache reading that chose this continuation. Taken as an
    /// `Option` so the caller threads one variable through both the rebuild and
    /// the native-resume construction sites, which is what keeps the label and
    /// the detail from being set by different branches.
    pub fn with_cache(mut self, cache: Option<CacheDecision>) -> Self {
        self.cache = cache;
        self
    }

    pub(crate) fn with_reason(mut self, reason: impl Into<String>) -> Self {
        self.reason = Some(reason.into());
        self
    }

    pub fn raw(&self) -> serde_json::Value {
        let mut raw = serde_json::json!({
            "kind": self.kind,
            "fromBackend": self.from_backend,
            "toBackend": self.to_backend,
            "model": self.model,
            "seedBytes": self.seed_bytes,
        });
        if let (Some(initiated_by), Some(object)) = (self.initiated_by, raw.as_object_mut()) {
            object.insert("initiatedBy".to_string(), initiated_by.into());
        }
        if let (Some(reason), Some(object)) = (self.reason.as_deref(), raw.as_object_mut()) {
            object.insert("reason".to_string(), reason.into());
        }
        if let (Some(cache), Some(object)) = (self.cache, raw.as_object_mut()) {
            object.insert("decision".to_string(), cache.decision.into());
            object.insert("cacheState".to_string(), cache.cache_state.into());
            if let Some(skipped) = cache.reseed_skipped {
                object.insert("reseedSkipped".to_string(), skipped.into());
            }
            if let Some(bytes) = cache.prefix_bytes {
                object.insert("prefixBytes".to_string(), bytes.into());
            }
            if let Some(bytes) = cache.candidate_seed_bytes {
                object.insert("candidateSeedBytes".to_string(), bytes.into());
            }
            if let Some(threshold) = cache.threshold {
                object.insert("savingsThreshold".to_string(), threshold.into());
            }
            if let Some(cause) = cache.cold_cause {
                object.insert("coldCause".to_string(), cause.as_str().into());
            }
        }
        raw
    }
}

fn adopt_successor_turn(
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    turn_id: &str,
    session_id: &str,
) -> Result<(), String> {
    let turn_id = turn_id.to_string();
    let session_id = session_id.to_string();
    run_db(async move {
        let changed = db
            .execute(
                "UPDATE turns
                    SET session_id = ?1,
                        sequence = (SELECT COALESCE(MAX(sequence), 0) + 1 FROM turns WHERE session_id = ?1),
                        updated_at = ?2
                  WHERE id = ?3 AND state = 'pending'",
                cairn_db::turso::params![
                    session_id.clone(),
                    chrono::Utc::now().timestamp(),
                    turn_id.clone()
                ],
            )
            .await
            .map_err(|error| error.to_string())?;
        if changed == 1 {
            return Ok(());
        }
        let state = db
            .query_opt_text("SELECT state FROM turns WHERE id = ?1", (turn_id.clone(),))
            .await
            .map_err(|error| error.to_string())?
            .unwrap_or_else(|| "missing".to_string());
        Err(format!(
            "successor turn {turn_id} could not be adopted into session {session_id}: it was {state} before launch (the previous run may have exited while session rotation was in progress)"
        ))
    })
}

fn emit_resume_step(
    event_name: &'static str,
    started: std::time::Instant,
    resume_id: &str,
    job_id: &str,
) {
    let mut event = crate::resume_timing::ResumeTimingEvent::new(event_name);
    event.step_us = Some(started.elapsed().as_micros());
    event.resume_id = Some(resume_id);
    event.job_id = Some(job_id);
    event.emit();
}

/// Restores early queue claims when launch preparation fails before their
/// canonical user events are stored. Successfully persisted rows are removed
/// one by one so a partial event-storage failure never duplicates them.
struct ClaimedMessagesLaunchGuard<'a> {
    orch: &'a Orchestrator,
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    pending_ids: Vec<String>,
}

impl ClaimedMessagesLaunchGuard<'_> {
    fn persisted(&mut self, id: &str) {
        self.pending_ids.retain(|pending| pending != id);
    }
}

impl Drop for ClaimedMessagesLaunchGuard<'_> {
    fn drop(&mut self) {
        if self.pending_ids.is_empty() {
            return;
        }
        if let Err(error) = crate::messages::queued::restore_claimed(&self.db, &self.pending_ids) {
            log::error!("failed to restore queued operator messages after launch failure: {error}");
        } else {
            log::warn!(
                "launch failed after queued operator messages were claimed; restored {} pending messages",
                self.pending_ids.len()
            );
        }
        let _ = self.orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "queued_messages", "action": "update"}),
        );
    }
}

/// Owns a newly-created successor until it is attached to a run. Any `?` in
/// launch preparation therefore terminalizes the pending head instead of
/// leaving the job permanently unsendable.
pub struct PendingLaunchTurnGuard<'a> {
    orch: &'a Orchestrator,
    db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    turn_id: Option<String>,
    run_id: Option<crate::agent_process::process::ProcessTurnOwner>,
    inserted_run_id: Option<String>,
    /// Set once this launch has written the job `running`. A launch refused
    /// after that point must not leave the job resting on a status only the
    /// launch asserted, so the drop re-derives it.
    wrote_running_job_id: Option<String>,
    /// A preclaimed successor this launch started, and the end reason its caller
    /// named for it (`ResumeContext::unwind_preclaimed_start_as`). A launch that
    /// fails before delivering it settles it `cancelled` here, while the job's
    /// launch lock is still held.
    unwind_preclaimed: Option<(String, String)>,
    refusal: Option<CommittedRefusal>,
    launch_guard: Option<std::sync::MutexGuard<'a, ()>>,
}

struct CommittedRefusal {
    run_id: String,
    session_id: String,
    turn_id: String,
}

impl<'a> PendingLaunchTurnGuard<'a> {
    pub(super) fn for_turn(orch: &'a Orchestrator, db: Arc<LocalDb>, turn_id: &str) -> Self {
        Self {
            orch,
            db,
            turn_id: Some(turn_id.to_string()),
            run_id: None,
            inserted_run_id: None,
            wrote_running_job_id: None,
            unwind_preclaimed: None,
            refusal: None,
            launch_guard: None,
        }
    }

    #[cfg(test)]
    fn started(&mut self, run_id: &str) {
        if let Some(turn_id) = self.turn_id.as_deref() {
            self.run_id = self.orch.process_state.capture_turn_owner(run_id, turn_id);
        }
    }

    /// The occupancy a launch put on the process for a preclaimed successor
    /// (owned-wait or permission) is the guard's to undo if the launch then
    /// fails: a process that never received its prompt must not read as serving
    /// the turn. The turn itself stays the caller's, unless the caller named an
    /// end reason to unwind it with; then the guard settles it too, so no lock
    /// holder ever observes a started-but-undelivered preclaimed turn.
    fn arm_preclaimed_unwind(
        &mut self,
        turn_id: &str,
        unwind_as: Option<&crate::models::TurnEndReason>,
    ) {
        self.unwind_preclaimed = unwind_as.map(|reason| (turn_id.to_string(), reason.to_string()));
    }

    fn inserted_run(&mut self, run_id: &str) {
        self.inserted_run_id = Some(run_id.to_string());
    }

    fn wrote_running(&mut self, job_id: &str) {
        self.wrote_running_job_id = Some(job_id.to_string());
    }

    fn emit_turn_change(&self, turn_id: &str) {
        let change = run_db({
            let db = self.db.clone();
            let turn_id = turn_id.to_string();
            async move {
                Ok::<_, String>(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await)
            }
        });
        if let Ok(change) = change {
            let _ = self.orch.services.emitter.emit("db-change", change);
        }
    }

    fn check_delivery<T>(
        &mut self,
        session_id: &str,
        author: cairn_models::interface::session::InputAuthor,
        result: Result<T, crate::backends::stdin::InputDeliveryError>,
    ) -> Result<T, String> {
        use crate::backends::stdin::InputDeliveryError;
        use cairn_models::interface::session::InputAuthor;

        if let (InputAuthor::Operator, Err(InputDeliveryError::Refused(reason))) = (author, &result)
        {
            self.record_refusal(session_id, reason);
        }
        result.map_err(String::from)
    }

    fn record_refusal(&mut self, session_id: &str, reason: &str) {
        // A preclaimed successor remains its caller's to settle. Only fail a
        // turn this launch owns, on the process registration it attached.
        let (Some(turn_id), Some(owner)) = (self.turn_id.as_deref(), self.run_id.as_ref()) else {
            return;
        };
        if turn_id != owner.turn_id() || !self.orch.process_state.is_turn_owner_current(owner) {
            return;
        }
        let run_id = owner.run_id().to_string();
        let event = crate::orchestrator::session::turn_error_event(
            &run_id,
            Some(session_id),
            Some(turn_id.to_string()),
            reason,
        );
        let result = run_db({
            let db = self.db.clone();
            let reason = reason.to_string();
            async move {
                db.write(move |conn| {
                    let event = event.clone();
                    let reason = reason.clone();
                    Box::pin(async move {
                        super::ordinary_admission::fail_launch_turn(
                            conn,
                            &event,
                            &reason,
                            false,
                            chrono::Utc::now().timestamp(),
                        )
                        .await
                    })
                })
                .await
                .map_err(|error| error.to_string())
            }
        });
        match result {
            Ok(true) => {
                self.refusal = self.turn_id.take().map(|turn_id| CommittedRefusal {
                    run_id,
                    session_id: session_id.to_string(),
                    turn_id,
                });
                self.unwind_preclaimed = None;
                cairn_db::admission_hint::evidence_changed();
            }
            Ok(false) => {}
            Err(error) => {
                log::error!("could not record delivery refusal for turn {turn_id}: {error}")
            }
        }
        // Leave the process owner armed so Drop restores its warm occupancy.
    }

    pub(super) fn adopted(&mut self) {
        self.turn_id = None;
        self.run_id = None;
        self.inserted_run_id = None;
        self.wrote_running_job_id = None;
        self.unwind_preclaimed = None;
    }
}

impl Drop for PendingLaunchTurnGuard<'_> {
    fn drop(&mut self) {
        let turn_id = self.turn_id.take();
        if let Some(owner) = self.run_id.take() {
            self.orch.process_state.transition_to_warm_if_owned(&owner);
        }
        let now = chrono::Utc::now().timestamp();
        let mut changed_turns = Vec::new();
        if let Some((turn_id, end_reason)) = self.unwind_preclaimed.take() {
            let result = run_db({
                let db = self.db.clone();
                let turn_id = turn_id.clone();
                async move {
                    db.write(move |conn| {
                        let (turn_id, end_reason) = (turn_id.clone(), end_reason.clone());
                        Box::pin(async move {
                            let changed = conn.execute(
                                "UPDATE turns SET state = 'cancelled', end_reason = ?1, ended_at = ?2, updated_at = ?2,
                                        failure_reason = COALESCE(failure_reason, 'its launch failed after the turn was claimed')
                                  WHERE id = ?3 AND state = 'running'",
                                cairn_db::turso::params![end_reason.as_str(), now, turn_id.as_str()],
                            )
                            .await?;
                            if changed > 0 {
                                use cairn_db::stored_status::notifications as stored;
                                let _ = stored::turn_state_written(conn, &turn_id, stored::FailureOwner::Operator).await?;
                                let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                                    conn,
                                    &turn_id,
                                    cairn_db::stored_status::jobs::HeadTurn::Idle,
                                    now,
                                )
                                .await?;
                            }
                            Ok(changed)
                        })
                    })
                    .await
                    .map_err(|error| error.to_string())
                }
            });
            if result.as_ref().is_ok_and(|changed| *changed > 0) {
                cairn_db::admission_hint::evidence_changed();
            }
            if let Err(error) = result {
                log::error!(
                    "failed to settle preclaimed successor {turn_id} after launch failure: {error}"
                );
            }
            changed_turns.push(turn_id);
        }
        if let Some(turn_id) = turn_id {
            let result = run_db({
                let db = self.db.clone();
                let turn_id = turn_id.clone();
                async move {
                    db.write(move |conn| {
                        let turn_id = turn_id.clone();
                        Box::pin(async move {
                            // A pending turn that owns the job's correction (an
                            // installed replacement's successor or a recovery
                            // turn, current or behind a reserved edit) keeps
                            // that obligation: a failed launch unbinds it and
                            // leaves it pending for the next launch, boot or
                            // fence lift, by the same rule admission withdrawal
                            // uses. Anything else, a stale correction included,
                            // is cancelled.
                            // A running turn is settled below exactly as
                            // before; only a pending one is judged. A failed
                            // ownership read (a correction chain past its
                            // bound) rolls this write back: the turn is
                            // neither called a correction nor cancelled.
                            use cairn_db::storage::message_replacements as journal;
                            let mut rows = conn
                                .query(
                                    "SELECT 1 FROM turns WHERE id = ?1 AND state = 'pending'",
                                    cairn_db::turso::params![turn_id.as_str()],
                                )
                                .await?;
                            let pending = rows.next().await?.is_some();
                            drop(rows);
                            if pending
                                && matches!(
                                    journal::correction_ownership_conn(conn, &turn_id).await?,
                                    journal::CorrectionOwnership::Current
                                        | journal::CorrectionOwnership::Blocked
                                )
                            {
                                conn.execute(
                                    "UPDATE turns SET run_id = NULL, updated_at = ?1 WHERE id = ?2 AND state = 'pending'",
                                    cairn_db::turso::params![now, turn_id.as_str()],
                                )
                                .await?;
                                return Ok(0);
                            }
                            let changed = conn.execute(
                                "UPDATE turns SET state = 'cancelled', end_reason = 'launch_refused', ended_at = ?1, updated_at = ?1,
                                        failure_reason = COALESCE(failure_reason, 'its launch failed before the turn started')
                                  WHERE id = ?2 AND state IN ('pending', 'running')",
                                cairn_db::turso::params![now, turn_id.as_str()],
                            )
                            .await?;
                            if changed > 0 {
                                use cairn_db::stored_status::notifications as stored;
                                let _ = stored::turn_state_written(conn, &turn_id, stored::FailureOwner::Operator).await?;
                                let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                                    conn,
                                    &turn_id,
                                    cairn_db::stored_status::jobs::HeadTurn::Idle,
                                    now,
                                )
                                .await?;
                            }
                            Ok(changed)
                        })
                    })
                    .await
                    .map_err(|error| error.to_string())
                }
            });
            if result.as_ref().is_ok_and(|changed| *changed > 0) {
                cairn_db::admission_hint::evidence_changed();
            }
            if let Err(error) = result {
                log::error!("failed to cancel pending successor after launch failure: {error}");
            }
            changed_turns.push(turn_id);
        }
        // Durable rollback precedes unlock; publication and finalization may
        // synchronously launch a successor or acquire launch authority themselves.
        drop(self.launch_guard.take());
        if let Some(refusal) = self.refusal.take() {
            crate::orchestrator::session::publish_turn_error_event(
                self.orch,
                &refusal.run_id,
                Some(&refusal.session_id),
            );
            self.emit_turn_change(&refusal.turn_id);
        }
        for turn_id in changed_turns {
            self.emit_turn_change(&turn_id);
        }
        if let Some(run_id) = self.inserted_run_id.take() {
            crate::orchestrator::lifecycle::release_and_stop_process(self.orch, &run_id);
            if let Err(error) = crate::orchestrator::lifecycle::set_exit_reason(
                self.orch,
                &run_id,
                crate::orchestrator::lifecycle::LAUNCH_ATTACH_FAILED_EXIT_REASON,
            ) {
                log::error!("failed to record launch attachment failure for run {run_id}: {error}");
            }
            crate::orchestrator::lifecycle::finalize_run(
                self.orch,
                &run_id,
                crate::models::RunStatus::Crashed,
            );
        }
        if let Some(job_id) = self.wrote_running_job_id.take() {
            if let Err(error) = crate::execution::advancement::recompute_job(self.orch, &job_id) {
                log::error!("failed to re-derive job {job_id} after a refused launch: {error}");
            }
        }
    }
}

/// The operator-facing refusal for a session that can never take another turn,
/// or `None` when it can.
///
/// A closed or failed session is not something the caller can retry past, so
/// the message names what WOULD work instead of reporting an internal session
/// state: an operator who reached this while trying to intervene on a merged
/// issue got only "Session cf7a2f00 is Closed and cannot be continued", which
/// told them nothing they could act on (CAIRN-3253).
///
/// The one closed session that can still take a turn is the legacy
/// already-terminal reconciliation, which a launch replaces with a fresh session.
///
/// Reopening a merged or closed issue is enough on its own: the reopen moves
/// each job it lifts onto a fresh successor session (`issues::crud::unresolve`).
fn closed_session_refusal(session: &Session) -> Option<String> {
    match session.status {
        SessionStatus::Open => None,
        SessionStatus::Closed
            if session.terminal_reason.as_deref()
                == Some(crate::orchestrator::lifecycle::ALREADY_TERMINAL_RECONCILED_REASON) =>
        {
            None
        }
        SessionStatus::Closed => Some(match session.terminal_reason.as_deref() {
            Some("issue_merged") => "This node's issue has been merged, which stopped its work and closed its session, so it cannot take another turn. To pick the work back up, reopen the issue (set its status to backlog).".to_string(),
            Some("issue_closed") => "This node's issue has been closed, which stopped its work and closed its session, so it cannot take another turn. To pick the work back up, reopen the issue (set its status to backlog).".to_string(),
            Some("node_removed") => "This node was removed from its execution, which closed its session, so it cannot take another turn. Add the node back to the execution to run it again.".to_string(),
            Some("job_cancelled") => CANCELLED_JOB_REFUSAL.to_string(),
            _ => "This node's session has been closed, so it cannot take another turn. Start a new execution on the issue to carry the work forward.".to_string(),
        }),
        SessionStatus::Failed => Some("This node's session ended in a failure, so it cannot take another turn. Start a new execution on the issue to carry the work forward.".to_string()),
    }
}

/// The refusal for a cancelled job, whose cancel no resolution explains.
const CANCELLED_JOB_REFUSAL: &str = "This node's work was cancelled, so it cannot take another turn. To carry the work forward, start it again: a new execution on its issue, or, for a sub-agent task, a new task from the agent that delegated it.";

/// The launch funnel's operator-facing text for a [`DeliveryRefusal`].
///
/// The predicate's own descriptions are for logs; what the operator reads is
/// what would work instead, so a closed session answers with its reason's
/// next step (CAIRN-3253) and each other refusal with its own.
///
/// [`DeliveryRefusal`]: crate::messages::delivery::DeliveryRefusal
fn launch_refusal(
    owning_db: &Arc<cairn_core_base::storage::LocalDb>,
    job_id: &str,
    session_id: &str,
    refusal: crate::messages::delivery::DeliveryRefusal,
) -> String {
    use crate::messages::delivery::DeliveryRefusal;
    const CLOSED_SESSION: &str = "This node's session has been closed, so it cannot take another turn. Start a new execution on the issue to carry the work forward.";
    match refusal {
        DeliveryRefusal::WorkflowRuntime => format!(
            "Workflow job {job_id} is a script, not an agent, so it takes no turns: a stopped or failed workflow is re-dispatched by Restart, not resumed."
        ),
        DeliveryRefusal::DormantThread => crate::threads::dormant_thread_refusal(),
        DeliveryRefusal::Superseded => crate::execution::canonical::job_refusal(owning_db, job_id)
            .unwrap_or_else(|| {
                "This node's execution no longer owns its issue's attempt, so it cannot take another turn."
                    .to_string()
            }),
        DeliveryRefusal::SessionRefusesTurns => {
            match run_db(load_session_optional(
                owning_db.clone(),
                session_id.to_string(),
            )) {
                Ok(Some(session)) => closed_session_refusal(&session)
                    .unwrap_or_else(|| CLOSED_SESSION.to_string()),
                _ => CLOSED_SESSION.to_string(),
            }
        }
        DeliveryRefusal::Cancelled => CANCELLED_JOB_REFUSAL.to_string(),
    }
}

/// Whether a job's current session refuses every further turn. Read without
/// side effects so a delivery path can decline to nudge a job no launch could
/// serve. A read failure answers `false`: the launch funnel refuses on its own.
pub(crate) async fn current_session_refuses_turns(
    db: &cairn_core_base::storage::LocalDb,
    job_id: &str,
) -> bool {
    let session_id = match db
        .query_opt_text(
            "SELECT current_session_id FROM jobs WHERE id = ?1",
            (job_id.to_string(),),
        )
        .await
    {
        Ok(Some(session_id)) => session_id,
        _ => return false,
    };
    let session = db
        .read(|conn| {
            let session_id = session_id.clone();
            Box::pin(async move { super::persistence::load_session_conn(conn, &session_id).await })
        })
        .await;
    matches!(session, Ok(Some(session)) if closed_session_refusal(&session).is_some())
}

pub fn push_job_coordinate(content_ref: &str) -> Option<PushJobCoordinate> {
    use cairn_uri::CairnResource;
    match cairn_uri::parse_uri(content_ref)? {
        CairnResource::Node {
            project,
            number,
            exec_seq,
            node_id,
        }
        | CairnResource::NodeChat {
            project,
            number,
            exec_seq,
            node_id,
        }
        | CairnResource::NodeChatRaw {
            project,
            number,
            exec_seq,
            node_id,
        }
        | CairnResource::NodeArtifact {
            project,
            number,
            exec_seq,
            node_id,
            ..
        }
        | CairnResource::NodeDiff {
            project,
            number,
            exec_seq,
            node_id,
        }
        | CairnResource::NodeTasks {
            project,
            number,
            exec_seq,
            node_id,
            task_name: None,
        }
        | CairnResource::NodeCalls {
            project,
            number,
            exec_seq,
            node_id,
        }
        | CairnResource::NodeWakes {
            project,
            number,
            exec_seq,
            node_id,
        }
        | CairnResource::NodeChecks {
            project,
            number,
            exec_seq,
            node_id,
        }
        | CairnResource::NodeQuestions {
            project,
            number,
            exec_seq,
            node_id,
        }
        | CairnResource::NodeQuestion {
            project,
            number,
            exec_seq,
            node_id,
            ..
        }
        | CairnResource::NodePermissions {
            project,
            number,
            exec_seq,
            node_id,
        }
        | CairnResource::NodePermission {
            project,
            number,
            exec_seq,
            node_id,
            ..
        }
        | CairnResource::NodeMessages {
            project,
            number,
            exec_seq,
            node_id,
        }
        | CairnResource::NodeProgress {
            project,
            number,
            exec_seq,
            node_id,
        }
        | CairnResource::NodeSymbols {
            project,
            number,
            exec_seq,
            node_id,
            ..
        } => Some(PushJobCoordinate::Node {
            project,
            number,
            exec_seq,
            node: node_id,
        }),
        CairnResource::Task {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        }
        | CairnResource::TaskChat {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        }
        | CairnResource::TaskChatRaw {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        }
        | CairnResource::TaskArtifact {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            ..
        }
        | CairnResource::TaskChecks {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        }
        | CairnResource::TaskPermissions {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        }
        | CairnResource::TaskPermission {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            ..
        }
        | CairnResource::TaskQuestions {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        }
        | CairnResource::TaskQuestion {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
            ..
        }
        | CairnResource::TaskMessages {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        }
        | CairnResource::NodeTasks {
            project,
            number,
            exec_seq,
            node_id,
            task_name: Some(task_name),
        } => Some(PushJobCoordinate::Task {
            project,
            number,
            exec_seq,
            node: node_id,
            task: task_name,
        }),
        CairnResource::JobTodos {
            project,
            number,
            exec_seq,
            node_id,
            task_name,
        } => Some(match task_name {
            Some(task) => PushJobCoordinate::Task {
                project,
                number,
                exec_seq,
                node: node_id,
                task,
            },
            None => PushJobCoordinate::Node {
                project,
                number,
                exec_seq,
                node: node_id,
            },
        }),
        _ => None,
    }
}

async fn push_job_coordinate_exists(
    db: &LocalDb,
    coordinate: PushJobCoordinate,
) -> Result<bool, String> {
    db.read(|conn| {
        Box::pin(async move {
            let exists = match coordinate {
                PushJobCoordinate::Node {
                    project,
                    number,
                    exec_seq,
                    node,
                } => {
                    let mut rows = conn
                        .query(
                            "SELECT EXISTS(
                           SELECT 1 FROM jobs j
                           JOIN projects p ON p.id = j.project_id
                           JOIN issues i ON i.id = j.issue_id
                           JOIN executions e ON e.id = j.execution_id
                           WHERE p.key = ?1 AND i.number = ?2 AND e.seq = ?3
                             AND j.uri_segment = ?4
                             AND (j.parent_job_id IS NULL OR j.agent_config_id = 'workflow')
                         )",
                            params![project, number as i64, exec_seq as i64, node],
                        )
                        .await?;
                    rows.next()
                        .await?
                        .is_some_and(|row| row.i64(0).unwrap_or(0) != 0)
                }
                PushJobCoordinate::Task {
                    project,
                    number,
                    exec_seq,
                    node,
                    task,
                } => {
                    let job_id = cairn_core_base::jobs::queries::job_id_for_node_coordinate_conn(
                        conn,
                        &project,
                        number,
                        exec_seq,
                        &node,
                        Some(&task),
                    )
                    .await?;
                    match job_id {
                        None => false,
                        Some(job_id) => {
                            let mut rows = conn
                                .query(
                                    "SELECT EXISTS(
                                       SELECT 1 FROM jobs
                                       WHERE id = ?1 AND agent_config_id != 'workflow'
                                     )",
                                    params![job_id],
                                )
                                .await?;
                            rows.next()
                                .await?
                                .is_some_and(|row| row.i64(0).unwrap_or(0) != 0)
                        }
                    }
                }
            };
            Ok(exists)
        })
    })
    .await
    .map_err(|error| error.to_string())
}

async fn retain_resolvable_pushes(
    db: &LocalDb,
    recipient: &str,
    pushes: Vec<crate::orchestrator::attention_push::Push>,
) -> Vec<crate::orchestrator::attention_push::Push> {
    use futures_util::{stream, StreamExt};

    let mut retained = Vec::with_capacity(pushes.len());
    let mut probed = stream::iter(pushes.into_iter().enumerate())
        .map(|(index, push)| async move {
            let exists = match push_job_coordinate(&push.content_ref) {
                Some(coordinate) => push_job_coordinate_exists(db, coordinate).await,
                None => Ok(true),
            };
            (index, push, exists)
        })
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await;
    probed.sort_by_key(|(index, _, _)| *index);

    for (_, push, exists) in probed {
        match exists {
            Ok(true) => retained.push(push),
            Ok(false) => {
                match crate::orchestrator::attention_push::delete_pending_by_id(db, &push.id).await {
                    Ok(()) => log::warn!(
                        "dropping unresolved attention push: recipient={} id={} key={} content_ref={}",
                        recipient,
                        push.id,
                        push.key,
                        push.content_ref
                    ),
                    Err(error) => {
                        log::warn!(
                            "failed to delete unresolved attention push {}; delivering fail-open: {}",
                            push.id,
                            error
                        );
                        retained.push(push);
                    }
                }
            }
            Err(error) => {
                log::warn!(
                    "attention push coordinate probe failed for {} ({}); delivering fail-open: {}",
                    push.id,
                    push.content_ref,
                    error
                );
                retained.push(push);
            }
        }
    }
    retained
}

/// The pending attention pushes a resume of `job_id` delivers, and the prompt
/// block they render to. Pushes are addressed to the job, never to a run, so a
/// push raised against a run that has since crashed or rotated rides along on
/// whichever run resumes the job next.
///
/// Rendering stays independent of full resource reads: every push carries its
/// canonical URI and a compact summary, and only bounded, targeted database
/// details are resolved for direct messages, catch-up, and terminal outcomes.
///
/// Errs only when the queue cannot be read, so the launch fails before any
/// push is stamped rather than presenting itself as a resume with no pushes.
/// A render that panics never drops a push: each falls back to its bare
/// canonical address.
pub async fn drain_resume_pushes(
    orch: &Orchestrator,
    db: &LocalDb,
    job_id: &str,
) -> Result<
    (
        Vec<crate::orchestrator::attention_push::Push>,
        Option<String>,
        Vec<cairn_attention::delivery::RenderedPush>,
    ),
    String,
> {
    use futures_util::FutureExt as _;
    let pushes = crate::orchestrator::attention_push::list_pending_live(db, job_id)
        .await
        .map_err(|error| format!("failed to read attention pushes for job {job_id}: {error}"))?;
    let pushes = retain_resolvable_pushes(db, job_id, pushes).await;
    let host = crate::attention_host::runtime(orch);
    let rendered = std::panic::AssertUnwindSafe(
        cairn_attention::delivery::render_pushes_resolved_items(&host, &pushes),
    )
    .catch_unwind()
    .await;
    let items = match rendered {
        Ok(items) => items,
        Err(payload) => {
            let reason = payload
                .downcast_ref::<&str>()
                .map(|reason| (*reason).to_string())
                .or_else(|| payload.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| "non-string panic".to_string());
            log::warn!(
                "attention push render fell back to bare addresses for job {job_id} ({}): {reason}",
                pushes
                    .iter()
                    .map(|push| push.key.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            pushes
                .iter()
                .map(|push| cairn_attention::push::render_push(push).into())
                .collect()
        }
    };
    let prompt =
        (!items.is_empty()).then(|| cairn_attention::delivery::join_rendered_pushes(&items));
    Ok((pushes, prompt, items))
}

/// Called when a job finishes. Advances the execution DAG if applicable.
///
/// Only advances for jobs that are part of a recipe DAG (have both `execution_id`
/// and `recipe_node_id`). Rows missing either field are not runnable DAG jobs and
/// are ignored here.
pub async fn on_job_complete_impl(orch: &Orchestrator, job_id: &str) -> Result<Vec<Job>, String> {
    // Tear down any external MCP gateway connections this job opened
    // (cairn://mcp/... family). Connections are pooled per job id, so closing
    // here releases the per-session server processes (e.g. Playwright browsers).
    if let Some(gateway) = orch.mcp_gateway() {
        gateway.close_session(job_id).await;
    }

    let job_id = job_id.to_string();
    let db = cairn_core_base::routing::owning_db_for_job(&orch.db, &job_id)
        .await
        .map_err(|e| e.to_string())?;
    let (execution_id, recipe_node_id): (Option<String>, Option<String>) = run_db(async move {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT execution_id, recipe_node_id FROM jobs WHERE id = ?1",
                        (job_id.as_str(),),
                    )
                    .await?;
                let row = rows
                    .next()
                    .await?
                    .ok_or_else(|| DbError::Row("job not found".to_string()))?;
                Ok((row.opt_text(0)?, row.opt_text(1)?))
            })
        })
        .await
        .map_err(|e| db_error("Job not found", e))
    })?
    .clone();
    match execution_id {
        Some(exec_id) if recipe_node_id.is_some() => {
            crate::execution::advancement::advance_execution_with_actions(orch, &exec_id).await
        }
        _ => Ok(vec![]), // Not a runnable DAG job, so there is no DAG to advance.
    }
}

// ============================================================================
// prepare_job
// ============================================================================

/// Where a job that inherits its parent's branch starts, resolved live-first and
/// never failing.
///
/// The store is the authority: the parent's bookmark is what the branch
/// currently means, and it is the only rung of this ladder that is a coordinate
/// rather than a memory of one.
///
/// Below it sits the parent's recorded `jobs.base_commit`. That row is
/// bookkeeping, not a coordinate (CAIRN-3224), and the standing operator ruling
/// forbids failing a spawn over substrate state — so it stays as a fallback, but
/// only when the store can still produce the commit it names. An unverified
/// recorded commit is the worse failure of the two: minting a job at a commit
/// the store cannot resolve does not fail here, it fails later inside
/// materialization, far from the row that caused it.
///
/// The floor is the job's own base branch, resolved live. `resolve_base_rev`
/// always yields something — down to jj's root commit on an unborn repository —
/// so a parent whose branch has vanished entirely degrades to a real coordinate
/// instead of refusing to start.
pub fn inherited_head<F>(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    branch: &str,
    recorded_base: Option<&str>,
    base_ref: &str,
    git_rev_parse: F,
) -> String
where
    F: Fn(&str) -> Option<String>,
{
    if let Some(live) = cairn_core_base::jj::bookmark_commit(jj, store, branch) {
        return live;
    }
    if let Some(recorded) = recorded_base {
        if cairn_core_base::jj::revset_resolves(jj, store, recorded) {
            log::warn!(
                "[prepare_job] inherited branch {branch} does not resolve in the store; starting \
                 from the parent's recorded base {recorded}, which the store can still produce"
            );
            return recorded.to_string();
        }
        log::warn!(
            "[prepare_job] inherited branch {branch} does not resolve in the store, and the \
             parent's recorded base {recorded} does not resolve either; falling back to \
             {base_ref}"
        );
    } else {
        log::warn!(
            "[prepare_job] inherited branch {branch} does not resolve in the store and the parent \
             has no recorded base; falling back to {base_ref}"
        );
    }
    cairn_core_base::jj::resolve_base_rev(jj, store, base_ref, git_rev_parse)
}

/// The parent's durable coordinate, as an inheriting child needs to see it.
pub struct ParentCoordinate {
    /// The branch the child continues. Its absence preserves a deliberately
    /// branchless parent's base coordinate.
    pub branch: Option<String>,
    /// The parent's archival `jobs.base_commit`, the verified fallback rung of
    /// [`inherited_head`] — never the primary coordinate.
    pub recorded_base: Option<String>,
}

/// The job facts coordinate selection reads, without the rest of the row.
pub struct CoordinateRequest<'a> {
    pub job_id: &'a str,
    pub parent_job_id: Option<&'a str>,
    /// A branch already recorded on the row, honored instead of minting a fresh
    /// name. With a `recorded_base` beside it, a previous preparation of this
    /// same job wrote both: the job is restarting on a branch it already owns.
    pub existing_branch: Option<&'a str>,
    /// The job's own `jobs.base_commit`. A restart keeps it: base-advance moves
    /// it as it rebases the branch, so the live base tip is not this job's base.
    pub recorded_base: Option<&'a str>,
    /// The job's own base branch, the floor every non-inheriting job starts from.
    pub base_ref: &'a str,
    /// The committed head a fresh mint starts at INSTEAD of the base branch,
    /// resolved by [`crate::execution::continuity`] when an earlier execution of
    /// the same issue left reachable commits. `None` mints at the base, which is
    /// what a first execution and every branchless mode always do.
    pub adopt_head: Option<&'a str>,
}

/// Select the durable coordinate a job starts from, one outcome per branch mode.
///
/// `inherit` is the only mode that reads another job. A branch-bearing child
/// continues its parent's branch at its **live head**. When the parent is
/// deliberately branchless, the child preserves that mode and starts from the
/// live base ref recorded on its own row by the delegation edge.
///
/// Two grades of inheritance, and the difference is what happens when the store
/// cannot produce that head. Plain `inherit` degrades through
/// [`inherited_head`]'s ladder, which always yields a coordinate. With
/// `requires_parent_head` it refuses instead: nothing below the parent's live
/// bookmark is the parent's work, so a child seeded from a recorded base or from
/// the base branch is doing confidently wrong work rather than degraded work.
/// Delegated tasks take the strict grade (CAIRN-3309). Both refusals — no
/// lineage, and a branch the store cannot resolve — name the child, the parent,
/// and what is missing, so a broken edge is legible without opening this file.
///
/// `isolate` mints a child branch; `none` stays on the base coordinate with no
/// branch of its own. Both resolve base live, and neither consults a parent.
///
/// A job that already owns its branch (a branch and a base on its row) is a
/// restart of itself, not a mint: it continues on that branch wherever the
/// bookmark now sits, with its recorded base unchanged. If the store cannot
/// resolve that bookmark the restart refuses rather than re-creating it at the
/// base, which would silently replace the job's committed work with an empty
/// branch of the same name (the cairn/4897 shape).
///
/// A mint is created at `request.adopt_head` when one is given and at the base
/// otherwise. That is the whole of adoption at this layer: which prior head is
/// the latest, whether carrying it is safe, and what the successor is told about
/// it all belong to [`crate::execution::continuity`], which resolves the answer
/// before this is called. The recorded base stays the base either way — see the
/// note at the mint itself.
///
/// The DB-shaped work is passed in: `load_parent` fetches the parent's
/// coordinate, and `mint_name` derives a fresh branch name (it is only called
/// when a mint actually needs one). That keeps the whole decision testable
/// against a real jj store without an orchestrator.
pub fn select_job_coordinate<P, M, F>(
    behavior: &crate::execution::step_behavior::StepBehavior,
    request: CoordinateRequest<'_>,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    load_parent: P,
    mint_name: M,
    git_rev_parse: F,
) -> Result<(Option<String>, Option<String>), String>
where
    P: FnOnce(&str) -> Result<ParentCoordinate, String>,
    M: FnOnce() -> Result<String, String>,
    F: Fn(&str) -> Option<String>,
{
    if behavior.inherits_branch {
        let job_id = request.job_id;
        let parent_job_id = request.parent_job_id.ok_or_else(|| {
            format!(
                "Job {job_id} inherits its parent's branch but has no parent_job_id: \
                 the delegation edge that created it never recorded lineage"
            )
        })?;
        let parent = load_parent(parent_job_id)?;
        let Some(branch) = parent.branch else {
            let base =
                cairn_core_base::jj::resolve_base_rev(jj, store, request.base_ref, git_rev_parse);
            cairn_core_base::jj::require_clean_tree(jj, store, &base, "Starting an inherited job")?;
            return Ok((None, Some(base)));
        };
        if behavior.requires_parent_head {
            let head =
                cairn_core_base::jj::bookmark_commit(jj, store, &branch).ok_or_else(|| {
                    format!(
                    "Job {job_id} cannot start: the branch {branch} it inherits from parent job \
                     {parent_job_id} does not resolve in the store, so its logical head cannot \
                     be seeded. Starting from the base branch would run this job against code \
                     its parent has already moved past."
                )
                })?;
            cairn_core_base::jj::require_clean_tree(
                jj,
                store,
                &branch,
                "Starting an inherited job",
            )?;
            return Ok((Some(branch), Some(head)));
        }
        let head = inherited_head(
            jj,
            store,
            &branch,
            parent.recorded_base.as_deref(),
            request.base_ref,
            git_rev_parse,
        );
        cairn_core_base::jj::require_clean_tree(
            jj,
            store,
            &head,
            &format!("Starting a job on inherited branch `{branch}`"),
        )?;
        return Ok((Some(branch), Some(head)));
    }

    let base = cairn_core_base::jj::resolve_base_rev(jj, store, request.base_ref, git_rev_parse);
    if !behavior.mints_branch {
        cairn_core_base::jj::require_clean_tree(jj, store, &base, "Starting a branchless job")?;
        return Ok((None, Some(base)));
    }

    if let (Some(branch), Some(recorded_base)) = (request.existing_branch, request.recorded_base) {
        let job_id = request.job_id;
        if cairn_core_base::jj::bookmark_commit(jj, store, branch).is_none() {
            return Err(format!(
                "Job {job_id} cannot restart: the branch {branch} this job owns does not \
                 resolve in the store, so its committed work cannot be found. Creating it \
                 again at the base would replace that work with an empty branch of the \
                 same name."
            ));
        }
        cairn_core_base::jj::require_clean_tree(jj, store, branch, "Restarting a job")?;
        return Ok((Some(branch.to_string()), Some(recorded_base.to_string())));
    }

    let branch = match request.existing_branch {
        Some(branch) => branch.to_string(),
        None => mint_name()?,
    };
    // Where the new bookmark is CREATED, which is the base unless a prior
    // execution of this issue left committed work to carry forward. The guard
    // below is for a name this preparation is about to create: one already in
    // the store at another commit belongs to something else.
    let mint_point = request.adopt_head.unwrap_or(base.as_str());
    cairn_core_base::jj::require_clean_tree(
        jj,
        store,
        mint_point,
        &format!("Starting new branch `{branch}`"),
    )?;
    match cairn_core_base::jj::bookmark_commit(jj, store, &branch) {
        Some(existing) if existing != mint_point => {
            return Err(format!(
                "Branch {branch} already exists at a different commit"
            ));
        }
        Some(_) => {}
        None => cairn_core_base::jj::create_bookmark_at(jj, store, &branch, mint_point)?,
    }
    // The recorded base stays the BASE even when the mint point is ahead of it.
    // `jobs.base_commit` is the coordinate the job's change is measured against
    // — its diff, its PR, its pack anchor — and adopted commits are part of the
    // change this job ships, not part of the ground it ships onto. Recording the
    // adopted head here instead would hide the inherited work from every one of
    // those surfaces and anchor the job on a commit no default branch reaches.
    Ok((Some(branch), Some(base)))
}

/// Ask [`crate::execution::continuity`] what this branch-minting job should do
/// about committed work earlier executions of the same issue left behind.
///
/// The three halves of the answer live in three places on purpose: the database
/// knows which prior jobs minted branches, the store knows where those branches
/// actually are now, and the policy — which head is the latest, what counts as
/// superseded, when there is no single answer — is pure and testable without
/// either. This function is only the seam that joins them.
pub fn resolve_continuation<F>(
    orch: &Orchestrator,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    job: &DbJob,
    base_ref: &str,
    git_rev_parse: F,
) -> Result<crate::execution::continuity::Continuation, String>
where
    F: Fn(&str) -> Option<String>,
{
    use crate::execution::continuity::{self, Continuation};

    let (Some(issue_id), Some(execution_id)) =
        (job.issue_id.as_deref(), job.execution_id.as_deref())
    else {
        // A project-level run belongs to no issue, so there is no series of
        // executions for it to be the successor in.
        return Ok(Continuation::NotApplicable);
    };

    let owning_db = run_db({
        let dbs = orch.db.clone();
        let job_id = job.id.clone();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?
    .clone();

    // A round of an upstream contribution starts where the operator's adopt
    // act put it, or not at all; prior branches are not consulted.
    let contribution = run_db({
        let db = owning_db.clone();
        let execution_id = execution_id.to_string();
        async move {
            crate::execution::contribution_branch::execution_contribution(&db, &execution_id).await
        }
    })?;
    if let Some(contribution) = contribution {
        let adopted = run_db({
            let db = owning_db.clone();
            let execution_id = execution_id.to_string();
            async move {
                crate::execution::contribution_branch::adopted_tip(
                    &db,
                    &execution_id,
                    &contribution,
                )
                .await
                .map(|adopted| (adopted, contribution.display()))
            }
        })?;
        return Ok(match adopted {
            (Some(adopted), _) => Continuation::Contribution { adopted },
            (None, pr) => Continuation::AwaitingAdoption { pr },
        });
    }

    // The mode is read BEFORE anything is short-circuited. A caller that named a
    // coordinate asked a question, and the only honest answers are the head it
    // asked for or a refusal that says why not — minting ordinary work at the
    // base and saying nothing is neither.
    let mode = run_db(load_execution_continuity(
        owning_db.clone(),
        execution_id.to_string(),
    ))?;
    let candidates = run_db({
        let db = owning_db.clone();
        let issue_id = issue_id.to_string();
        let execution_id = execution_id.to_string();
        let mode = mode.clone();
        async move {
            let mut candidates =
                continuity::prior_branch_bearing_jobs(&db, &issue_id, &execution_id)
                    .await
                    .map_err(|e| db_error("Failed to enumerate prior executions", e))?;
            if let crate::models::Continuity::From(coordinate) = &mode {
                if let Some(source) =
                    continuity::explicit_cross_issue_job(&db, &issue_id, coordinate)
                        .await
                        .map_err(|e| db_error("Failed to resolve explicit continuity source", e))?
                {
                    candidates.push(source);
                }
            }
            Ok(candidates)
        }
    })?;
    // Only an UNASKED question may be answered without consulting the store.
    // Every other mode with nothing enumerated still resolves to `Fresh` inside
    // `decide`; this path exists so a first execution does not pay for a base
    // resolution it has no use for.
    if candidates.is_empty() && !matches!(mode, crate::models::Continuity::From(_)) {
        return Ok(Continuation::Fresh { prior: Vec::new() });
    }

    let base = cairn_core_base::jj::resolve_base_rev(jj, store, base_ref, git_rev_parse);
    let prior = continuity::resolve_heads(jj, store, candidates);
    let continuation = continuity::decide(&mode, &base, prior, |tip, dest| {
        cairn_core_base::jj::revset_descends_from(jj, store, tip, dest)
    });
    log::info!(
        "[continuity] job {} (issue {issue_id}, execution {execution_id}) resolved {mode}: {}",
        job.id,
        match &continuation {
            Continuation::Adopt { adopted, .. } =>
                format!("adopting {} from {}", adopted.head, adopted.branch),
            Continuation::Fresh { prior } =>
                format!("nothing to carry ({} prior branches)", prior.len()),
            Continuation::Declined { prior } => format!("declining {} prior branches", prior.len()),
            Continuation::Undecided { candidates } =>
                format!("refusing: {} unrelated heads", candidates.len()),
            Continuation::Unresolved { coordinate, .. } =>
                format!("refusing: `{coordinate}` names nothing adoptable"),
            Continuation::Contribution { adopted } =>
                format!("adopting {}'s fork tip {}", adopted.pr, adopted.tip),
            Continuation::AwaitingAdoption { pr } =>
                format!("refusing: {pr} is awaiting the operator's adopt acceptance"),
            Continuation::NotApplicable => "not applicable".to_string(),
        }
    );
    Ok(continuation)
}

/// Where a job's work lives in the shared project store, as job preparation
/// resolved it, and what continuity decided about earlier executions' work.
pub struct StoreCoordinate {
    pub(crate) branch: Option<String>,
    pub(crate) base_commit: Option<String>,
    pub(crate) continuation: crate::execution::continuity::Continuation,
}

/// Why job preparation could not resolve a store coordinate.
#[derive(Debug)]
pub enum CoordinateRefusal {
    /// The store-wide step could move a branch another operation reserves for
    /// publication. Not a verdict on the job: it is held, and started again
    /// once those reservations are released.
    Reserved(crate::orchestrator::ReservedElsewhere),
    Failed(String),
}

impl From<String> for CoordinateRefusal {
    fn from(error: String) -> Self {
        Self::Failed(error)
    }
}

impl std::fmt::Display for CoordinateRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reserved(reserved) => reserved.fmt(f),
            Self::Failed(error) => f.write_str(error),
        }
    }
}

/// Everything job preparation does to the shared project store (the import
/// that syncs it with the project's git, the continuity read, and the branch
/// mint) as one critical section under the per-store lock.
///
/// The import spares every branch another operation reserves for publication
/// (see [`Orchestrator::admit_store_import`]), so a retirement or landing of an
/// unrelated branch never holds up a mint. Only creating a store that does not
/// exist yet is refused while one is reserved, as [`CoordinateRefusal::Reserved`].
///
/// The lock is what keeps the mint from being silently undone. A store writer
/// that fails partway (a base-advance rebase that conflicts, a merge fold, a
/// seal) rolls back by restoring the store's local view to the operation it
/// snapshotted, which rewinds every local bookmark at once. That restore is an
/// exact undo only when every local-view write since the snapshot was the lock
/// holder's own (see [`cairn_core_base::jj::restore_operation`]). A mint made beside such
/// a writer is erased by its rollback, and the job then runs against a branch
/// that no longer exists: on cairn/4897 the builder's branch was created while
/// a conflicting sibling rebase held the lock, the rebase rolled back, and every
/// read, write, and command the session made afterwards failed to resolve it.
#[allow(clippy::too_many_arguments)]
pub fn prepare_store_coordinate<F, P, M>(
    orch: &Orchestrator,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    repo_path: &Path,
    job: &DbJob,
    behavior: &crate::execution::step_behavior::StepBehavior,
    git_rev_parse: F,
    load_parent: P,
    mint_name: M,
) -> Result<StoreCoordinate, CoordinateRefusal>
where
    F: Fn(&str) -> Option<String> + Clone,
    P: FnOnce(&str) -> Result<ParentCoordinate, String>,
    M: FnOnce() -> Result<String, String>,
{
    // Routed before the store lock: the journal the import is bracketed against.
    let db = run_db_borrowed(async {
        cairn_core_base::routing::owning_db_for_project(&orch.db, &job.project_id)
            .await
            .map_err(|error| error.to_string())
    })?;
    let store_guard = run_db_borrowed(async {
        Ok(orch
            .acquire_jj_store_lock(
                store,
                crate::orchestrator::StoreLockClass::Foreground,
                crate::orchestrator::branch_preparation_operation(&job.id),
            )
            .await)
    })?;
    let preserved = refuse_fenced_import(orch, store, "Preparing this job's branch")?;
    if let Some(branch) = job.branch.as_deref() {
        refuse_fenced_coordinate(orch, store, branch)?;
    }
    let journal = db.clone();
    // The import preserves reserved names; the mint and continuity read below
    // use the same scope, and never name a reserved branch of their own.
    let reserved = orch
        .admit_store_import(&store_guard, None)
        .map_err(CoordinateRefusal::Reserved)?;
    let scoped = jj
        .preserving_import_bookmarks(preserved)
        .preserving_import_bookmarks(reserved);
    let (import_jj, import_store, import_repo) =
        (scoped.clone(), store.to_path_buf(), repo_path.to_path_buf());
    let (store_guard, ()) = run_db_borrowed(orch.bracket_admitted_store_mutation(
        store_guard,
        db,
        &job.project_id,
        move || cairn_core_base::jj::ensure_project_store(&import_jj, &import_store, &import_repo),
    ))?;
    let jj = &scoped;

    // Every bookmark this preparation may create is admitted first, under the
    // same guard: a name the acceptance journal still owes (a deleted branch
    // re-created) is refused rather than inheriting its rows.
    let admit_new = |name: &str| -> Result<(), String> {
        if behavior.mints_branch && cairn_core_base::jj::bookmark_commit(jj, store, name).is_none()
        {
            run_db_borrowed(async {
                store_guard
                    .branch_create_permit(&journal, &job.project_id, name)
                    .await
                    .map(|_| ())
                    .map_err(String::from)
            })?;
        }
        Ok(())
    };
    if let Some(existing) = job.branch.as_deref() {
        admit_new(existing)?;
    }
    let mint_name = move || -> Result<String, String> {
        let name = mint_name()?;
        admit_new(&name)?;
        Ok(name)
    };
    let mut mint_name = Some(mint_name);

    let base_ref = job.base_branch.as_deref().unwrap_or("HEAD");
    // A read-only upstream base is accepted only for a contribution's job, and
    // only once the upstream poll has imported it: it never falls back.
    let upstream_base =
        run_db_borrowed(crate::execution::contribution_branch::admit_upstream_base(
            &journal,
            Some(job.id.as_str()),
            base_ref,
        ))?;
    if let Some(upstream) = &upstream_base {
        if cairn_core_base::jj::remote_bookmark_target(
            store,
            cairn_core_base::jj::READ_ONLY_REMOTE,
            upstream.branch(),
        )?
        .is_none()
        {
            return Err(format!(
                "`{base_ref}` is not in the store yet: upstream tracking has not imported \
                 upstream's `{}`. Nothing was minted; the job starts once the upstream poll \
                 has fetched it.",
                upstream.branch()
            )
            .into());
        }
    }
    refuse_fenced_coordinate(orch, store, base_ref)?;

    // Only a job about to MINT a branch has a continuity question: an inheriting
    // child already continues a live branch, and a job that carries a branch on
    // its row is a restart of itself rather than a successor.
    let continuation = if behavior.mints_branch && job.branch.is_none() {
        resolve_continuation(orch, jj, store, job, base_ref, git_rev_parse.clone())?
    } else {
        crate::execution::continuity::Continuation::NotApplicable
    };
    if let Some(refusal) = continuation.refusal() {
        return Err(refusal.into());
    }
    if let crate::execution::continuity::Continuation::Adopt { adopted, .. } = &continuation {
        refuse_fenced_coordinate(orch, store, &adopted.branch)?;
    }

    // A contribution round's bookmark is minted here, at the adopted tip,
    // and the coordinate below then finds it in place.
    let contribution_branch = match &continuation {
        crate::execution::continuity::Continuation::Contribution { adopted } => {
            let mint = mint_name
                .take()
                .ok_or_else(|| "the branch name was already minted".to_string())?;
            let branch = mint()?;
            refuse_fenced_coordinate(orch, store, &branch)?;
            mint_contribution_branch(jj, store, &branch, adopted)?;
            Some(branch)
        }
        _ => None,
    };

    let (branch, base_commit) = select_job_coordinate(
        behavior,
        CoordinateRequest {
            job_id: &job.id,
            parent_job_id: job.parent_job_id.as_deref(),
            existing_branch: contribution_branch.as_deref().or(job.branch.as_deref()),
            recorded_base: job.base_commit.as_deref(),
            base_ref,
            adopt_head: continuation.adopt_head(),
        },
        jj,
        store,
        |parent_id| {
            let parent = load_parent(parent_id)?;
            if let Some(branch) = parent.branch.as_deref() {
                refuse_fenced_coordinate(orch, store, branch)?;
            }
            Ok(parent)
        },
        || {
            let mint = mint_name
                .take()
                .ok_or_else(|| "the branch name was already minted".to_string())?;
            let branch = mint()?;
            refuse_fenced_coordinate(orch, store, &branch)?;
            Ok(branch)
        },
        git_rev_parse,
    )?;
    if let Some(branch) = branch.as_deref() {
        refuse_fenced_coordinate(orch, store, branch)?;
    }
    // Tenet 1436: the adopt acceptance is the operator's act that sets this
    // new bookmark to merge catch-up mode, recorded in its audit trail.
    if let (
        crate::execution::continuity::Continuation::Contribution { adopted },
        Some(branch),
        Some(upstream),
    ) = (
        &continuation,
        contribution_branch.as_deref(),
        &upstream_base,
    ) {
        let reviewed_through = cairn_core_base::jj::remote_bookmark_target(
            store,
            cairn_core_base::jj::READ_ONLY_REMOTE,
            upstream.branch(),
        )?
        .ok_or_else(|| format!("`{base_ref}` left the store during preparation"))?;
        run_db_borrowed(crate::execution::contribution_branch::set_merge_mode(
            &journal,
            &job.project_id,
            store,
            branch,
            &job.id,
            adopted,
            &reviewed_through,
        ))?;
    }
    Ok(StoreCoordinate {
        branch,
        base_commit,
        continuation,
    })
}

/// Mint a contribution round's bookmark at the adopted fork tip. A tip the
/// store already holds (a round continuing the head Cairn last pushed) is an
/// ordinary bookmark create; one it has never seen is imported from the adopt
/// act's observation ref, which is deleted either way. The caller holds the
/// store lock.
fn mint_contribution_branch(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    branch: &str,
    adopted: &crate::execution::contribution_branch::AdoptedTip,
) -> Result<(), String> {
    if cairn_core_base::jj::revset_commit(jj, store, &adopted.tip).is_some() {
        let created = cairn_core_base::jj::create_bookmark_at(jj, store, branch, &adopted.tip);
        if let Err(error) =
            cairn_core_base::jj::delete_contribution_observation(store, &adopted.contribution_id)
        {
            log::warn!(
                "contribution observation for {} not deleted: {error}",
                adopted.pr
            );
        }
        return created;
    }
    cairn_core_base::jj::import_agent_ref_at(
        jj,
        store,
        branch,
        &adopted.tip,
        &adopted.contribution_id,
    )
}

/// Sync the shared store with the project's git under the per-store lock, for a
/// synchronous caller that needs nothing else from the store held.
///
/// The import writes local bookmarks for every local git ref that appeared or
/// moved. Unlocked, an import made inside another writer's rollback window is
/// rewound by that rollback, and the export that follows the restore then
/// deletes or rewinds the very git refs the import had just brought in.
///
/// `db` is project `project_id`'s owning database, whose acceptance journal the
/// import is bracketed against (see [`Orchestrator::bracket_store_mutation`]).
pub fn import_project_store_locked(
    orch: &Orchestrator,
    db: &std::sync::Arc<cairn_core_base::storage::LocalDb>,
    project_id: &str,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    repo_path: &Path,
    operation: &str,
) -> Result<(), String> {
    let store_guard = run_db_borrowed(async {
        Ok(orch
            .acquire_jj_store_lock(
                store,
                crate::orchestrator::StoreLockClass::Foreground,
                format!("project store import: {operation}"),
            )
            .await)
    })?;
    let preserved = refuse_fenced_import(
        orch,
        store,
        &format!("Importing the project store ({operation})"),
    )?;
    let reserved = orch.admit_store_import(&store_guard, None)?;
    let (import_jj, import_store, import_repo) = (
        jj.preserving_import_bookmarks(preserved)
            .preserving_import_bookmarks(reserved),
        store.to_path_buf(),
        repo_path.to_path_buf(),
    );
    run_db_borrowed(orch.bracket_admitted_store_mutation(
        store_guard,
        db.clone(),
        project_id,
        move || cairn_core_base::jj::ensure_project_store(&import_jj, &import_store, &import_repo),
    ))
    .map(|(_guard, ())| ())
}

fn refuse_fenced_coordinate(orch: &Orchestrator, store: &Path, branch: &str) -> Result<(), String> {
    run_db_borrowed(async {
        crate::orchestrator::branch_recovery::refuse_coordinate_if_fenced(
            orch,
            store,
            &[branch],
            "Preparing this job's branch",
        )
        .await
    })
}

/// Admit a store import, preserving every branch fence's recorded inputs.
fn refuse_fenced_import(
    orch: &Orchestrator,
    store: &Path,
    action: &str,
) -> Result<Vec<String>, String> {
    run_db_borrowed(async {
        crate::orchestrator::branch_recovery::preserved_import_bookmarks(orch, store, &[], action)
            .await
    })
}

/// The run that already owns `job_id`'s launch: its latest run is non-terminal and
/// the job has an active turn, so a second initial turn could only be refused. A
/// live run alone is not enough, because a warm process stays `live` with no
/// active turn between turns, and a start against it still owes one.
fn run_owning_launch(db: &Arc<LocalDb>, job_id: &str) -> Result<Option<String>, String> {
    let live_run = run_db({
        let db = db.clone();
        let job_id = job_id.to_string();
        async move { super::live_run_for_job(&db, &job_id).await }
    })?;
    let Some(run_id) = live_run else {
        return Ok(None);
    };
    Ok(load_active_turn_for_continue(db.clone(), job_id.to_string())?.map(|_| run_id))
}

/// Prepare a job for execution: resolve its durable branch coordinate, create the
/// run record and scratch residence, and store the initial user event. Returns a
/// [`PreparedJob`] with everything the host layer needs to
/// call `start_agent_session`, or says another launch already owns the job.
///
/// The job status must already be set to `"running"` by the caller before this is
/// invoked (Tauri does this synchronously so the UI sees the change immediately).
pub fn prepare_job(orch: &Orchestrator, job_id: &str) -> Result<JobPreparation, String> {
    // The cold-start funnel inserts a run exactly the way the resume funnel does,
    // so it takes the same per-job launch lock (CAIRN-3283). The transport's
    // compare-and-set on `jobs.status` admits only starts of a job not yet running;
    // advancement dispatches a job already running, so a duplicate can arrive here
    // past it. This lock and the recheck below keep a cold start from interleaving
    // with a second start or a concurrent resume of the same job.
    let launch_lock = orch.job_launch_lock(job_id);
    let _launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    log::info!("[prepare_job] resolving owner for job {job_id}");
    // Resolve the job's owning database ONCE (fail-closed) and thread it through
    // every run/session/turn/event write below: a team job's rows live wholly in
    // its synced replica, so prepare must read and write there, not the private DB.
    let owning_db = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?
    .clone();
    // A start can pass the transport's duplicate check while the launch it
    // duplicates is still preparing, then wait here for this lock. Preparing again
    // would be refused at the initial turn, and that refusal reads as a failed
    // start, which fails the job and the launch that won.
    if let Some(run_id) = run_owning_launch(&owning_db, job_id)? {
        return Ok(JobPreparation::AlreadyLaunching { run_id });
    }
    // ---- Load job -------------------------------------------------------
    let job = run_db(load_job(
        owning_db.clone(),
        job_id.to_string(),
        "Job not found",
    ))?;
    // ---- Load project info ----------------------------------------------
    let (repo_path, project_key) = run_db(load_project_repo_and_key(
        orch.db.clone(),
        job.project_id.clone(),
    ))?;

    // ---- Execution seq (for job-activated event) ------------------------
    let exec_seq = match &job.execution_id {
        Some(exec_id) => run_db(load_execution_seq(owning_db.clone(), exec_id.clone()))?,
        None => None,
    };
    // ---- Display ID (issue number or sequential run counter) ------------
    let display_id = run_db(load_display_id(
        owning_db.clone(),
        job.project_id.clone(),
        job.issue_id.clone(),
    ))?;

    // ---- Determine node behavior ----------------------------------------
    let node_id = job
        .recipe_node_id
        .as_ref()
        .ok_or("Job has no recipe_node_id; standalone jobs are no longer runnable")?;
    let execution_id = job
        .execution_id
        .as_ref()
        .ok_or("Job has recipe node but no execution_id")?;

    let all_nodes = run_db(load_nodes_from_execution(
        owning_db.clone(),
        execution_id.clone(),
    ))?;
    let node_map: HashMap<&str, &DbRecipeNode> =
        all_nodes.iter().map(|n| (n.id.as_str(), n)).collect();

    let node = node_map
        .get(node_id.as_str())
        .ok_or_else(|| format!("Recipe node not found: {}", node_id))?;

    if node.node_type == "action" {
        return Err("Action nodes execute inline during DAG advancement".to_string());
    }
    if node.node_type == "checkpoint" {
        return Err("Checkpoint nodes wait for approval, not session start".to_string());
    }

    let behavior = resolve_node_behavior(node);
    let (mints_branch, inherits_branch, step_name): (bool, bool, String) = (
        behavior.mints_branch,
        behavior.inherits_branch,
        node.name.clone(),
    );
    log::info!(
        "[prepare_job] job {job_id}: behavior mints_branch={mints_branch} inherits_branch={inherits_branch} step={step_name}"
    );

    // ---- Virtual branch preparation -------------------------------------
    // Agent jobs own only durable store coordinates. No directory is allocated
    // here: the backend process resides in the job scratch directory and command
    // execution obtains disposable executor projections separately.
    // A child of an issue parent is cut from the parent's integration branch,
    // which can advance on origin without Cairn (a sibling's pull request merged
    // in GitHub's UI). Take that advance before the mint, so the child does not
    // start from a tip origin has moved past; when it cannot be taken, the
    // child's opening prompt says so.
    let base_note = match job.base_branch.as_deref() {
        Some(base) if mints_branch && job.branch.is_none() && !base.is_empty() => {
            crate::orchestrator::base_branch_sync::bring_base_current_for_mint(
                orch,
                &job.project_id,
                base,
            )
        }
        _ => None,
    };

    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, Path::new(&repo_path));
    let git_rev_parse = |revision: &str| {
        orch.services
            .git
            .rev_parse(Path::new(&repo_path), vec![revision.to_string()])
            .ok()
            .filter(|sha| !sha.is_empty())
    };

    let prepared = prepare_store_coordinate(
        orch,
        &jj,
        &store,
        Path::new(&repo_path),
        &job,
        &behavior,
        git_rev_parse,
        |parent_job_id| {
            let parent = run_db(load_job(
                owning_db.clone(),
                parent_job_id.to_string(),
                "Parent job not found",
            ))?;
            Ok(ParentCoordinate {
                branch: parent.branch,
                recorded_base: parent.base_commit,
            })
        },
        || {
            let seq = run_db(count_existing_branched_jobs(
                owning_db.clone(),
                job.issue_id.clone(),
                job.execution_id.clone(),
            ))?;
            let safe_step_name: String = step_name
                .to_lowercase()
                .chars()
                .map(|c| if c.is_alphanumeric() { c } else { '-' })
                .collect::<String>()
                .trim_matches('-')
                .to_string();
            Ok(format!(
                "agent/{project_key}-{display_id}-{safe_step_name}-{seq}"
            ))
        },
    );
    let StoreCoordinate {
        branch,
        base_commit,
        continuation,
    } = match prepared {
        Ok(coordinate) => coordinate,
        Err(CoordinateRefusal::Reserved(reserved)) => {
            let reason = reserved.to_string();
            super::hold_start_for_reservation(orch, &owning_db, job_id, execution_id, reserved)?;
            return Ok(JobPreparation::HeldForReservation { reason });
        }
        Err(CoordinateRefusal::Failed(error)) => return Err(error),
    };

    // The archival base can move on a carry and can sit behind adopted work.
    // Log the prepared head before any agent runs so replay attribution has an
    // immutable first-launch coordinate, including across resumed sessions.
    let agent_start_commit = match branch.as_deref() {
        Some(branch) => match cairn_core_base::jj::bookmark_commit_checked(&jj, &store, branch) {
            Ok(commit) => commit,
            Err(error) => {
                log::warn!("[prepare_job] job {job_id}: start coordinate unavailable: {error}");
                None
            }
        },
        None => base_commit.clone(),
    };

    // A branch's plan comparison starts at its live fork point with the base,
    // which a restart or adopted work leaves behind the archival base commit.
    // The bookmark exists by now, minted or not; a branchless job sits on its
    // base.
    let plan_base = match branch.as_deref() {
        Some(branch) => Some(run_db_borrowed(super::stale_plan::live_fork_point(
            &owning_db, job_id, &store, branch,
        ))),
        None => base_commit.clone().map(Ok),
    };
    run_db(update_job_coordinate(
        owning_db.clone(),
        job_id.to_string(),
        branch.clone(),
        base_commit,
        chrono::Utc::now().timestamp() as i32,
    ))?;
    let launch_branch = match (branch.as_deref(), agent_start_commit.as_deref()) {
        (Some(branch), Some(head)) => run_db_borrowed(async {
            Ok(crate::orchestrator::session::capture_launch_branch(
                orch,
                &owning_db,
                &job.project_id,
                Path::new(&repo_path),
                job_id,
                branch,
                Some(head),
            )
            .await)
        })
        .ok()
        .flatten(),
        _ => None,
    };

    let _ = orch.services.emitter.emit(
        "job-activated",
        serde_json::json!({
            "jobId": job_id,
            "issueId": job.issue_id,
            "nodeName": job.node_name,
            "execSeq": exec_seq,
        }),
    );

    // ---- Model ----------------------------------------------------------
    // Chosen now, at the node's own launch, and stored before the session is
    // prepared so the session opens on the chosen provider. A launch nothing
    // can serve now holds; its refusal still returns, and the seam that would
    // fail the start records it on the hold instead.
    if let Err(refusal) = node_selection::select_job_model(orch, &owning_db, &job) {
        if let crate::execution::model_selection::SelectionRefusal::NoSupply(capacity) = &refusal {
            super::hold_refused_launch(
                &owning_db,
                job_id,
                crate::orchestrator::wakes::HoldKind::Launch,
                None,
                None,
                capacity,
                None,
            )?;
        }
        return Err(refusal.into());
    }

    // ---- Reload job with its durable branch coordinate and model --------
    let mut job = run_db(load_job(
        owning_db.clone(),
        job_id.to_string(),
        "Job not found after branch preparation",
    ))?;

    // ---- Agent config ---------------------------------------------------
    let agent_config = super::config_loading::load_launch_agent_config(orch, &mut job)?;
    log::info!("[prepare_job] job {job_id}: loaded agent config");

    // ---- Create session + run record --------------------------------------
    let run_id = ids::mint_child(job_id);
    let now = chrono::Utc::now().timestamp() as i32;
    let status_str = RunStatus::Starting.to_string();

    // Ensure a Session record exists for this job and derive the first-start mode.
    let had_current_session = job.current_session_id.is_some();
    log::info!("[prepare_job] job {job_id}: preparing session");
    let (session_id, session_start, _) = run_db(prepare_session(
        owning_db.clone(),
        job_id.to_string(),
        job.clone(),
        agent_config
            .as_ref()
            .and_then(|agent| agent.selection.clone()),
        now,
    ))?;
    log::info!("[prepare_job] job {job_id}: session {session_id} prepared");
    let (session_start, reseed_boundary, reseed_outcome) =
        first_launch_fork_fallback(orch, &owning_db, &job, session_start)?;
    let run_start_mode = run_start_mode(&session_start).to_string();
    if !had_current_session {
        // `prepare_session` backfills jobs.current_session_id for older/sessionless
        // jobs. The returned `start_job` value and earlier worktree invalidations
        // can both predate that write, so emit an explicit jobs change to refresh
        // chat chrome such as ContextUsage as soon as the session is known.
        let _ = orch.services.emitter.emit(
            "db-change",
            crate::notify::job_db_change_ids(
                "update",
                &job.id,
                job.issue_id.as_deref(),
                job.thread_id.as_deref(),
                job.execution_id.as_deref(),
                job.parent_job_id.as_deref(),
                job.parent_tool_use_id.as_deref(),
                &job.project_id,
            ),
        );
    }

    log::info!("[prepare_job] job {job_id}: inserting run {run_id}");
    let existing_active_count = run_db(insert_run(
        owning_db.clone(),
        RunInsert {
            run_id: run_id.clone(),
            issue_id: job.issue_id.clone(),
            project_id: Some(job.project_id.clone()),
            job_id: Some(job_id.to_string()),
            status: status_str.clone(),
            session_id: Some(session_id.clone()),
            started_at: None,
            created_at: now,
            updated_at: now,
            start_mode: Some(run_start_mode.clone()),
            warn_existing_active: true,
        },
    ))?;

    // Admission passes from the launch lock to the claim here, while the lock is
    // still held: from now until the transport registers the spawned process,
    // this job has a run and a turn but no serving process — the exact shape a
    // resume reads as idle (CAIRN-3283).
    let launch_claim = orch.claim_job_launch(job_id, &run_id);

    log::info!("[prepare_job] job {job_id}: run {run_id} inserted");
    if existing_active_count > 0 {
        log::warn!(
            "[prepare_job] Job {} already has {} active runs",
            job_id,
            existing_active_count
        );
    }

    let _ = orch.services.emitter.emit(
        "db-change",
        crate::notify::run_db_change_ids(
            "insert",
            &run_id,
            Some(job_id),
            job.issue_id.as_deref(),
            Some(&job.project_id),
        ),
    );

    // ---- Create initial turn ------------------------------------------------
    // A launch that claims a job a host restart interrupted owes the agent the
    // restart notice, whichever launcher won the job. Read it before the new
    // turn becomes the job's latest.
    let restart_note = restart_resume_note(&owning_db, job_id);
    let turn_id = ids::mint_child(job_id);
    create_initial_turn(orch, &turn_id, &session_id, job_id)?;

    // ---- Resolve inputs + build prompt ----------------------------------
    let (mut prompt, artifact_schema_info, plan_notice_base) =
        run_db_borrowed(compose_launch_inputs(
            owning_db.clone(),
            job_id.to_string(),
            plan_base.map(|start| (store.as_path(), start)),
        ))?;
    if let Some(base) = plan_notice_base {
        let _ = run_db_borrowed(async {
            super::stale_plan::record_pending_notice(&owning_db, &turn_id, &base).await;
            Ok(())
        });
    }
    // Provenance rides in the opening prompt rather than a side channel: it is
    // the one piece of context a successor must not be able to miss, and this is
    // the event a rebuilt or compacted session re-reads.
    for note in [continuation.briefing(), base_note, restart_note]
        .into_iter()
        .flatten()
    {
        if !prompt.is_empty() {
            prompt.push_str("\n\n");
        }
        prompt.push_str(&note);
    }
    let prompt = prompt;

    // Provision the process residence independently of repository coordinates.
    // Session startup resolves the canonical home URI and registers the readable
    // scratch name; this early ensure guarantees a writable residence exists as
    // soon as preparation completes.
    crate::scratch::ensure_job_scratch_dir(job_id, None);

    let job_model = job.model.as_ref().map(Model::new);

    // ---- Store the launch prompt ----------------------------------------
    // A fork whose transcript is gone opens on its seed: the boundary and the
    // seed event come first, and the launch event keeps the composed prompt
    // alone so the seed is not stored twice.
    record_reseed_markers(
        orch,
        &run_id,
        &session_id,
        &turn_id,
        now,
        reseed_boundary.as_ref(),
        reseed_outcome.as_ref(),
    )?;
    // Under the namespaced `user:launch` type, not `user`: this prompt is
    // composed from the issue's resolved inputs, so a watching parent must never
    // be shown its own issue description as something a person said (CAIRN-3408).
    store_launch_event_with_turn(orch, &run_id, &session_id, &prompt, now, Some(&turn_id))?;
    let prompt = apply_reseed_seed(prompt, reseed_outcome.as_ref());
    if let Some(commit) = agent_start_commit.as_deref() {
        log::info!("[prepare_job] job {job_id}: agent_start_commit={commit} run_id={run_id}");
    }

    // ---- Emit system message for job start ------------------------------
    crate::messages::system::emit_job_event(
        orch,
        job_id,
        Some(&run_id),
        crate::messages::system::JobEvent::Started,
    );

    Ok(JobPreparation::Prepared(Box::new(PreparedJob {
        launch_branch,
        resume_json: None,
        job_id: job_id.to_string(),
        project_id: job.project_id,
        run_id,
        session_id,
        session_start,
        prompt,
        job_model,
        agent_config,
        artifact_schema_info,
        execution_id: job.execution_id,
        turn_id,
        start_reason: TurnStartReason::Initial,
        // A cold start is background work unless the operator's own start
        // command marks it otherwise (the transport's `start_job` handler).
        origin: cairn_core_base::storage::LaunchOrigin::Background,
        launch_claim: Some(launch_claim),
    })))
}

/// A job's launch prompt as composed from its resolved inputs, recording which
/// version of each upstream artifact it embeds or references.
///
/// The record is what lets a revision written after launch reach the job as a
/// diff against exactly the version it holds (`execution::artifact_revisions`).
/// Failing to write it costs only that later notice, never the launch.
///
/// The third value is the base a completed plan comparison measured against,
/// for the caller to record as pending on the launch's turn; it becomes the
/// job's freshness checkpoint only when that turn reaches a process.
pub async fn compose_launch_inputs(
    db: Arc<LocalDb>,
    job_id: String,
    plan_coordinate: Option<(&Path, Result<String, String>)>,
) -> Result<
    (
        String,
        Option<crate::models::OutputSchemaInfo>,
        Option<String>,
    ),
    String,
> {
    let job = load_job(db.clone(), job_id.clone(), "Job not found").await?;
    let ships_pr = super::stale_plan::ships_pr(&db, &job).await;
    let (inputs, schema) = resolve_inputs_and_schema(db.clone(), job).await?;
    let plan_error = ships_pr.as_ref().err().cloned();
    let plan_coordinate = plan_coordinate.filter(|_| ships_pr.unwrap_or(false));
    if let Err(error) =
        crate::execution::artifact_revisions::record_launch_inputs(&db, &job_id, &inputs).await
    {
        log::warn!("[prepare_job] job {job_id}: {error}");
    }
    let (mut prompt, compared) = super::stale_plan::format_launch_inputs(
        &db,
        &inputs,
        plan_coordinate
            .as_ref()
            .map(|(store, start)| (*store, start)),
    )
    .await;
    let notice_base = match plan_coordinate {
        Some((_, Ok(start))) if compared => Some(start),
        _ => None,
    };
    if let Some(error) = plan_error {
        prompt.push_str(&format!("\n\nPlan freshness could not be checked: {error}. Re-read the plan's named files before relying on it."));
    }
    Ok((prompt, schema, notice_base))
}

// ============================================================================
// continue_job_or_enqueue
// ============================================================================

/// User-facing continue: enqueue instead of resuming when a turn is already
/// active, so a stale composer send never 500s and never drops the message.
///
/// The chat composer decides send-vs-queue from a cached head-turn read; when a
/// turn goes active just after that read was taken, a plain Enter still routes to
/// the `continue_job` command (this path) rather than the queue. Left unguarded,
/// that reaches [`continue_job_impl`] with a `running`/`pending` head turn, trips
/// the active-turn guard, and returns an error the composer surfaces as a 500 —
/// dropping the typed text (CAIRN-2657).
///
/// Mirroring the direct-message guard ([`crate::messages::delivery::head_turn_active`]),
/// a message-bearing send against an active turn lands in the queue
/// ([`crate::messages::queued::Delivery::Queue`], delivered at turn end) instead.
/// The existing turn-end / flush-on-idle machinery already claims and delivers
/// `queue` rows, so no new delivery code is needed. Guarding here — the
/// authoritative layer — protects every caller of the command, not just the
/// composer. Internal Rust callers (prompt/permission answers, wakes, delegation
/// resume, advancement) keep calling [`continue_job_impl`] directly: they run at
/// genuine turn boundaries where no turn is active and must not be silently
/// converted into queued messages.
const FORCED_DIGEST_RESUME_TRIGGER: &str = "Continue from the conversation digest above.";

#[derive(Debug, Clone)]
enum ContinuationIntent {
    Normal,
    /// Rotate onto a digest-seeded session. `reason` names the cause on the
    /// `digest_reseed` boundary when the system, not the operator, asked.
    ForceDigestReseed {
        reason: Option<String>,
    },
    /// An operator's cold Compact. Everything live in the old session has
    /// already been torn down under the launch lock this continuation runs
    /// under; the forced reseed rotates with reason `operator_compact` and
    /// writes its boundary inside the rotation's own transaction.
    OperatorCompact(Option<OperatorBoundary>),
}

/// Where an operator Compact's `digest_reseed` boundary is written: the old
/// session's last run, at the turn the Compact cancelled.
#[derive(Debug, Clone)]
pub struct OperatorBoundary {
    pub(crate) run_id: String,
    pub(crate) turn_id: Option<String>,
}

/// Rotate the job onto a fresh session seeded from its digest and launch it,
/// for an operator Compact that has already torn the old session down.
///
/// The caller holds this job's launch lock and passes the guard in, so no
/// racing resume can reach the old session between the teardown and this
/// launch. Queued messages and attention pushes are claimed by this launch
/// like any other, so whatever the operator sent while the session was stuck
/// lands in the new session's first turn.
pub(crate) fn continue_job_launch_locked_for_operator_compact<'a>(
    orch: &Orchestrator,
    job_id: &str,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
    boundary: Option<OperatorBoundary>,
    launch_guard: std::sync::MutexGuard<'a, ()>,
    held_resume_json: Option<String>,
) -> Result<Run, String> {
    let held = held_resume_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<HeldContinuation>(json).ok());
    let suppress_user_event = held
        .as_ref()
        .filter(|held| held.message.is_some())
        .is_none_or(|held| held.suppress_user_event);
    let (trigger, cites) = held
        .and_then(|held| {
            let text = held.message?;
            let cites = held.message_cites.unwrap_or_else(|| text.clone());
            Some((text, cites))
        })
        .unwrap_or_else(|| (FORCED_DIGEST_RESUME_TRIGGER.to_string(), String::new()));
    continue_job_launch_locked(
        WakeCause::Operator,
        orch,
        job_id,
        Some(ResumeMessage {
            text: &trigger,
            cites: &cites,
        }),
        identity_override,
        Some(ResumeContext {
            suppress_user_event,
            suppress_self_suspend_note: true,
            supersede_pending_retry: true,
            ..Default::default()
        }),
        ContinuationIntent::OperatorCompact(boundary),
        ResumeTrace {
            id: &ids::mint_child(job_id),
            started: std::time::Instant::now(),
        },
        Some(launch_guard),
    )
    .map(|launch| launch.run)
}

/// The `digest_reseed` boundary reason of a replacement's cold successor.
pub(crate) const REPLACEMENT_BOUNDARY_REASON: &str =
    cairn_db::storage::message_replacements::REPLACEMENT_BOUNDARY_REASON;
/// Why an ordinary launch rebuilt cold after a replacement that never installed.
const REPLACEMENT_ABANDONED_BOUNDARY_REASON: &str = "message_replacement_abandoned";
const REPLACEMENT_FENCE_REFUSAL: &str =
    "A message replacement is in progress for this job; its input is delivered once it settles.";

/// Launch an installed message replacement's pending turn while its caller
/// holds this job's launch lock. The funnel derives the delivery, the run and
/// the session start from the installed operation, exactly as any later launch
/// of that turn (a held resume, boot recovery) does.
pub(crate) fn continue_job_launch_locked_for_replacement<'a>(
    orch: &Orchestrator,
    job_id: &str,
    launch_guard: std::sync::MutexGuard<'a, ()>,
) -> Result<Run, String> {
    continue_job_launch_locked(
        WakeCause::Operator,
        orch,
        job_id,
        None,
        None,
        Some(ResumeContext {
            suppress_self_suspend_note: true,
            ..Default::default()
        }),
        ContinuationIntent::Normal,
        ResumeTrace {
            id: &ids::mint_child(job_id),
            started: std::time::Instant::now(),
        },
        Some(launch_guard),
    )
    .map(|launch| launch.run)
}

/// The framed seed a cold replacement successor starts from: active history
/// strictly before the cut, in the same thread or node shape and framing a
/// forced reseed uses. Pure; fails rather than seeding from the tip.
pub(crate) fn compose_replacement_reseed(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job_id: &str,
    predecessor: &Session,
    event_id: &str,
    item_ordinal: i64,
    cut_at: i64,
) -> Result<String, String> {
    compose_replacement_seed_at(
        orch,
        owning_db,
        job_id,
        predecessor,
        crate::resource_support::values::ReplacementBoundary::Before {
            event_id: event_id.to_string(),
            item_ordinal,
            cut_at,
        },
    )
}

/// The replacement-safe seed of `job_id` ending at `boundary`, framed for the
/// session it starts from `predecessor`.
pub(crate) fn compose_replacement_seed_at(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job_id: &str,
    predecessor: &Session,
    boundary: crate::resource_support::values::ReplacementBoundary,
) -> Result<String, String> {
    let job = run_db(load_job(
        owning_db.clone(),
        job_id.to_string(),
        "Job not found for replacement seed",
    ))?;
    let thread = thread_compaction_capability(owning_db, job_id).is_enabled();
    let policy = seed_policy_for_job(orch, owning_db, &job);
    let cut = crate::resource_support::values::ReplacementCut { boundary, thread };
    let now = orch.services.clock.now();
    let body = {
        let db = owning_db.clone();
        let orch = orch.clone();
        run_db(async move {
            let observer = crate::execution::jobs::liveness::WorkObserver::read(&orch).await?;
            orch.resources()
                .compose_replacement_seed(&db, &job, &cut, now, policy, &observer)
                .await
        })?
    };
    if !thread {
        return Ok(build_reseed_seed_content(&body, None));
    }
    let idle_secs = run_db(load_last_event_time_for_session(
        owning_db.clone(),
        predecessor.id.clone(),
    ))
    .ok()
    .flatten()
    .map(|last_event_at| now.saturating_sub(last_event_at));
    Ok(build_thread_seed_content(&body, idle_secs, None))
}

pub fn resume_job_from_digest(
    orch: &Orchestrator,
    job_id: &str,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
) -> Result<Run, String> {
    force_digest_reseed(WakeCause::Operator, orch, job_id, identity_override, None)
}

/// The automatic recovery for a resume whose native session handle the backend
/// could not resolve: the same forced reseed as [`resume_job_from_digest`],
/// with a boundary that says why the conversation was rebuilt.
pub(crate) fn recover_unresolvable_session_from_digest(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Run, String> {
    force_digest_reseed(
        WakeCause::System,
        orch,
        job_id,
        None,
        Some(SESSION_UNRESOLVABLE_BOUNDARY_REASON),
    )
}

fn force_digest_reseed(
    cause: WakeCause,
    orch: &Orchestrator,
    job_id: &str,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
    reason: Option<&'static str>,
) -> Result<Run, String> {
    let owning_db = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    if crate::messages::delivery::head_turn_active_sync(&owning_db, job_id) {
        return Err(
            "Resume from digest is available only after the current turn finishes.".to_string(),
        );
    }

    continue_job_impl_with_intent(
        cause,
        orch,
        job_id,
        Some(ResumeMessage::cairn(FORCED_DIGEST_RESUME_TRIGGER)),
        identity_override,
        Some(ResumeContext {
            suppress_user_event: true,
            suppress_self_suspend_note: true,
            supersede_pending_retry: true,
            ..Default::default()
        }),
        ContinuationIntent::ForceDigestReseed {
            reason: reason.map(str::to_string),
        },
    )
}

/// Cairn's approximate-token convention: ~4 characters per token, the same ratio
/// the frontend's `estimateTokens` (`src/components/chat/tokenEstimate.ts`) uses,
/// so a size read in the UI is on the scale the rest of Cairn reports. The two
/// count characters slightly differently — Unicode scalar values here, UTF-16
/// code units there — which is immaterial at this precision.
///
/// No real tokenizer belongs at this boundary: the seed goes to whichever
/// provider the rebuilt session runs on, and each tokenizes it differently.
const SEED_CHARS_PER_TOKEN: usize = 4;

/// The size of the seed a forced digest resume would create right now.
///
/// The measured boundary is the seed *event*: the framing header plus the
/// composed body, which is exactly the string rotation delivers and stores. Two
/// things are deliberately outside it. The fixed continuation trigger appended at
/// delivery is its own event and a constant handful of tokens, so counting it
/// would add noise without changing a judgement. The agent's system prompt and
/// tool definitions are outside it because no reseed changes them: this number is
/// the projected size of the compacted seed, not the resumed session's context
/// occupancy.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DigestPreview {
    /// Estimated tokens in that seed content, at [`SEED_CHARS_PER_TOKEN`].
    pub estimated_tokens: i64,
    /// What a Compact pressed now would tear down first. All zero means the
    /// idle reseed; anything else is the cold path, and the confirmation names
    /// exactly these counts because they come from the same read the action
    /// makes.
    pub live_work: crate::execution::operator_compact::LiveWorkCounts,
}

impl DigestPreview {
    /// Measure one composed seed. Reachable across the crate so the seed
    /// composers' own test fixtures can assert on the number the menu shows,
    /// rather than on a second calculation that resembles it.
    pub(crate) fn of(seed_content: &str) -> Self {
        Self {
            estimated_tokens: seed_content.chars().count().div_ceil(SEED_CHARS_PER_TOKEN) as i64,
            live_work: Default::default(),
        }
    }
}

/// Compose — but never apply — the seed [`resume_job_from_digest`] would deliver,
/// and measure it.
///
/// Read-only in the strong sense: it runs the same [`compose_forced_reseed`] the
/// action runs and then throws the seed away, so the size an operator reads in
/// the tab menu cannot describe anything other than what pressing the action
/// would create. Both paths are previewable — a thread's compacted seed and an
/// ordinary node's budgeted seed — because composition is read-only on both.
pub fn preview_job_digest(orch: &Orchestrator, job_id: &str) -> Result<DigestPreview, String> {
    let owning_db = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let job = run_db(load_job(
        owning_db.clone(),
        job_id.to_string(),
        "Job not found",
    ))?;
    let session_id = job
        .current_session_id
        .clone()
        .ok_or_else(|| "This job has no agent session to preview a digest for.".to_string())?;
    let session = run_db(load_session_optional(owning_db.clone(), session_id))?
        .ok_or_else(|| "This job's current session could not be loaded.".to_string())?;

    let mut preview =
        DigestPreview::of(compose_forced_reseed(orch, &owning_db, &job, &session)?.framed());
    preview.live_work =
        crate::execution::operator_compact::live_work_for_job(orch, job_id)?.counts();
    Ok(preview)
}

pub fn continue_job_or_enqueue(
    orch: &Orchestrator,
    job_id: &str,
    message: Option<&str>,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
    request_id: Option<&str>,
) -> Result<Option<Run>, String> {
    continue_job_or_enqueue_inner(
        orch,
        job_id,
        message,
        identity_override,
        request_id,
        None,
        || {},
    )
}

pub fn continue_job_or_enqueue_as_operator(
    orch: &Orchestrator,
    job_id: &str,
    message: Option<&str>,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
    request_id: Option<&str>,
    operator: &cairn_common::identity::PrincipalRef,
) -> Result<Option<Run>, String> {
    continue_job_or_enqueue_inner(
        orch,
        job_id,
        message,
        identity_override,
        request_id,
        Some(operator),
        || {},
    )
}

pub fn enqueue_continuation_message(
    db: &LocalDb,
    job_id: &str,
    content: &str,
    request_id: Option<&str>,
) -> Result<crate::messages::queued::QueuedMessage, String> {
    match request_id {
        Some(request_id) => crate::messages::queued::enqueue_idempotent(
            db,
            job_id,
            content,
            crate::messages::queued::Delivery::Queue,
            request_id,
        ),
        None => crate::messages::queued::enqueue(
            db,
            job_id,
            content,
            crate::messages::queued::Delivery::Queue,
        ),
    }
}

fn continue_job_or_enqueue_inner(
    orch: &Orchestrator,
    job_id: &str,
    message: Option<&str>,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
    request_id: Option<&str>,
    operator: Option<&cairn_common::identity::PrincipalRef>,
    before_resume: impl FnOnce(),
) -> Result<Option<Run>, String> {
    // Only a message-bearing send can be queued; a bare continue has nothing to
    // enqueue, so it falls straight through to the resume (and its guard).
    if let Some(text) = message.filter(|m| !m.trim().is_empty()) {
        // Message-bearing continues are compatibility ingress only. Persist first
        // and hand launch work to a background nudge, matching the canonical
        // enqueue command's acknowledgement boundary.
        let owning_db = run_db({
            let dbs = orch.db.clone();
            let job_id = job_id.to_string();
            async move {
                cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                    .await
                    .map_err(|e| e.to_string())
            }
        })?;
        match operator {
            Some(actor) => {
                let request_id = request_id
                    .map(str::to_owned)
                    .unwrap_or_else(|| ids::mint_child(job_id));
                crate::messages::queued::enqueue_idempotent_attributed(
                    &owning_db,
                    job_id,
                    text,
                    crate::messages::queued::Delivery::Queue,
                    &request_id,
                    actor,
                    None,
                )?;
            }
            None => {
                enqueue_continuation_message(&owning_db, job_id, text, request_id)?;
            }
        }
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "queued_messages", "action": "update"}),
        );
        before_resume();

        // The durable row is the acknowledgement, so nothing after it may report
        // failure: the message is already accepted and the nudge below delivers
        // it. The job's latest run rides along for callers keyed on runs, and a
        // session that has never taken a turn — a freshly minted thread session —
        // has none.
        let latest = crate::runs::queries::list_runs_for_job(owning_db, job_id)
            .map(|runs| runs.into_iter().next())
            .unwrap_or_else(|error| {
                log::warn!("queued continuation for job {job_id}: listing runs failed: {error}");
                None
            });
        let orch = orch.clone();
        let job_id = job_id.to_string();
        std::thread::spawn(move || {
            if let Err(error) = crate::messages::delivery::nudge_job_for_urgency(
                &orch,
                &job_id,
                crate::messages::queued::Delivery::Queue,
            ) {
                log::warn!("queued continuation nudge for job {job_id} failed: {error}");
            }
        });
        return Ok(latest);
    }
    continue_job_impl(
        if operator.is_some() {
            WakeCause::Operator
        } else {
            WakeCause::Addressed
        },
        orch,
        job_id,
        message.map(ResumeMessage::authored),
        identity_override,
        Some(ResumeContext {
            supersede_pending_retry: true,
            goal_reactivation: Some(GoalReactivation::explicit_resume(request_id)),
            ..Default::default()
        }),
    )
    .map(Some)
}

#[cfg(any(test, feature = "test-utils"))]
pub fn continue_job_or_enqueue_with_before_resume_for_test(
    orch: &Orchestrator,
    job_id: &str,
    message: Option<&str>,
    request_id: &str,
    before_resume: impl FnOnce(),
) -> Result<Option<Run>, String> {
    continue_job_or_enqueue_inner(
        orch,
        job_id,
        message,
        None,
        Some(request_id),
        None,
        before_resume,
    )
}

// ============================================================================
// continue_job_impl
// ============================================================================

/// Context for resuming a job after a durable suspend on the slow (>45s) path.
///
/// Its presence tells [`continue_job_impl`] not to store the resume message as a
/// visible user event: the result is already rendered in place as the
/// originating `write` call's synthetic tool_result. The message is still
/// forwarded to the agent so the model sees it in context.
#[derive(Debug, Clone, Default)]
pub struct ResumeContext {
    pub resolving_hold_id: Option<String>,
    /// When true, skip storing the resume message as a `user` transcript event.
    pub suppress_user_event: bool,
    /// Suppress the self-suspend framing note when the hidden trigger belongs to
    /// another typed lifecycle action, such as manual digest resume.
    pub suppress_self_suspend_note: bool,
    /// Consume this already-claimed pending retry turn instead of creating a
    /// follow-up. Used only by best-effort automatic backend retries.
    pub preclaimed_retry_turn_id: Option<String>,
    /// User-facing continuation may take over an unstarted automatic retry.
    /// Reclassifying that pending head as a follow-up resets the retry budget
    /// and makes the sleeping timer's retry-head check fail.
    pub supersede_pending_retry: bool,
    /// Typed operator attention that may reactivate a paused goal. Passive
    /// bookkeeping resumes leave this absent.
    pub goal_reactivation: Option<GoalReactivation>,
    /// Deliver without reconciling the native goal, leaving it as it stands.
    /// Set by watchdog recovery, whose successor must be the job's only
    /// continuation: lifting a paused goal would set it active on a Codex
    /// thread that is idle before this turn starts (or again, if the turn is
    /// short, right after), and Codex then starts a goal turn of its own. A
    /// paused goal stays as it was before the cut, and the warm park has
    /// already applied the operator's goal intent.
    pub leave_goal_untouched: bool,
    /// Reuse this pre-created, still-pending successor turn (an owned-wait
    /// resolution's `WaitResolved` turn, or a late permission answer's
    /// `permission_response` turn) instead of allocating a follow-up. It is
    /// started on the resumed run here — exactly once. Distinct from
    /// `preclaimed_retry_turn_id`, which carries automatic-retry claim semantics.
    pub preclaimed_successor_turn_id: Option<String>,
    /// If this launch starts `preclaimed_successor_turn_id` and then fails to
    /// deliver its prompt, settle that turn `cancelled` with this end reason
    /// before the job's launch lock is released, rather than leaving it
    /// `running` for the caller. Under the lock, a `running` preclaimed
    /// successor then always means some launch delivered it.
    pub unwind_preclaimed_start_as: Option<crate::models::TurnEndReason>,
    /// The resume delivers a result into a tool call the native conversation is
    /// still waiting on (a durable-suspend resolution, a permission answer). Only
    /// that conversation can receive it, so such a resume never rotates onto a
    /// rebuilt session. A provider-limit resolution delivers nothing and leaves
    /// this false.
    pub answers_open_tool_call: bool,
    /// Set only by the boot restart pass: the interrupted head turn it
    /// compare-and-set under the job's launch lock. It alone may recover a
    /// message replacement whose correction no model is known to have
    /// answered. A held restart carries it as a hint: the launch honours it
    /// only while that turn is still the job's head, and revalidates the chain.
    pub restart_target_turn_id: Option<String>,
    /// The thread message the immediate message is, when a launch carries it
    /// without a push (a thread's opening, on a job that has never run). Its
    /// `user` event records the message's operator-input delivery.
    pub carried_thread_message_id: Option<String>,
    /// Launch only while this turn is still the job's head, checked under the
    /// job's launch lock: a turn end's flush speaks for the turn that ended,
    /// and a successor admitted since owns the job's continuation. Refused
    /// with [`HEAD_MOVED_REFUSAL`]. Not carried by a queue hold.
    pub expected_head_turn_id: Option<String>,
}

/// The refusal of a launch whose [`ResumeContext::expected_head_turn_id`] is no
/// longer the job's head.
pub(crate) const HEAD_MOVED_REFUSAL: &str =
    "the job's head turn moved past the turn this continuation was for";

/// `1` when a turn newer than `?2` heads job `?1`, else `0`: the head is a
/// different turn created after it. A head pointer that still names an older
/// turn has not been taken by a successor.
pub(crate) const NEWER_HEAD_SQL: &str = "SELECT COALESCE((
       SELECT h.id != t.id
              AND (h.created_at > t.created_at
                   OR (h.created_at = t.created_at AND h.sequence > t.sequence))
         FROM jobs j
         JOIN turns h ON h.id = j.current_turn_id
         JOIN turns t ON t.id = ?2
        WHERE j.id = ?1), 0)";

/// Persist refused continuation inputs and their cause, never credentials or
/// operator identity. Queue and attention deliveries remain in their canonical queues.
#[derive(Serialize, Deserialize)]
pub(crate) struct HeldContinuation {
    cause: WakeCause,
    operator_goal: Option<(String, Option<String>)>,
    message: Option<String>,
    /// The part of `message` someone wrote, when it is not all of it. Absent
    /// on a hold written before the two were kept apart, whose message was
    /// treated as authored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    message_cites: Option<String>,
    suppress_user_event: bool,
    suppress_self_suspend_note: bool,
    preclaimed_retry_turn_id: Option<String>,
    preclaimed_successor_turn_id: Option<String>,
    answers_open_tool_call: bool,
    goal_owner: Option<(String, String)>,
    force_digest_reseed: bool,
    reseed_reason: Option<String>,
    supersede_pending_retry: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    restart_target_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    carried_thread_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    leave_goal_untouched: bool,
}
impl HeldContinuation {
    fn capture(
        message: Option<ResumeMessage<'_>>,
        context: Option<&ResumeContext>,
        intent: &ContinuationIntent,
        cause: WakeCause,
    ) -> Self {
        let c = context.cloned().unwrap_or_default();
        let operator_goal = match &c.goal_reactivation {
            Some(GoalReactivation::Operator { kind, id }) => {
                Some(((*kind).to_string(), id.clone()))
            }
            _ => None,
        };
        let goal_owner = match c.goal_reactivation {
            Some(GoalReactivation::OwnedConditionResolved(owner)) => {
                Some((owner.kind().into(), owner.id().into()))
            }
            _ => None,
        };
        Self {
            cause,
            operator_goal,
            message: message.map(|message| message.text.to_string()),
            message_cites: message
                .filter(|message| message.cites != message.text)
                .map(|message| message.cites.to_string()),
            suppress_user_event: c.suppress_user_event,
            suppress_self_suspend_note: c.suppress_self_suspend_note,
            preclaimed_retry_turn_id: c.preclaimed_retry_turn_id,
            preclaimed_successor_turn_id: c.preclaimed_successor_turn_id,
            answers_open_tool_call: c.answers_open_tool_call,
            goal_owner,
            supersede_pending_retry: c.supersede_pending_retry,
            force_digest_reseed: matches!(intent, ContinuationIntent::ForceDigestReseed { .. }),
            reseed_reason: match intent {
                ContinuationIntent::ForceDigestReseed { reason } => reason.clone(),
                _ => None,
            },
            restart_target_turn_id: c.restart_target_turn_id,
            carried_thread_message_id: c.carried_thread_message_id,
            leave_goal_untouched: c.leave_goal_untouched,
        }
    }

    /// The immediate message a prepared launch's held continuation carries.
    fn message_of(resume_json: Option<&str>) -> Option<String> {
        serde_json::from_str::<Self>(resume_json?).ok()?.message
    }
}

pub(crate) fn resume_held_continuation(
    orch: &Orchestrator,
    job_id: &str,
    subject: &str,
    hold_id: &str,
    cause: WakeCause,
) -> Result<Run, String> {
    let held: HeldContinuation =
        serde_json::from_str(subject).map_err(|e| format!("invalid held continuation: {e}"))?;
    use crate::agent_process::process::GoalPauseOwner;
    let operator_goal = held
        .operator_goal
        .map(|(kind, id)| {
            let kind = match kind.as_str() {
                "operator_message" => "operator_message",
                "explicit_resume" => "explicit_resume",
                _ => return Err("held goal reactivation has an unknown kind".to_string()),
            };
            Ok(GoalReactivation::Operator { kind, id })
        })
        .transpose()?;
    let goal_reactivation = held
        .goal_owner
        .and_then(|(kind, id)| match kind.as_str() {
            "durable_wait" => Some(GoalPauseOwner::DurableWait { wait_id: id }),
            "dependency_wait" => Some(GoalPauseOwner::DependencyWait { parked_turn_id: id }),
            "user_input" => Some(GoalPauseOwner::UserInput { request_id: id }),
            _ => None,
        })
        .map(GoalReactivation::OwnedConditionResolved)
        .or(operator_goal);
    let intent = if held.force_digest_reseed {
        ContinuationIntent::ForceDigestReseed {
            reason: held.reseed_reason,
        }
    } else {
        ContinuationIntent::Normal
    };
    continue_job_impl_with_intent(
        if cause.is_addressed() {
            cause
        } else {
            held.cause
        },
        orch,
        job_id,
        held.message.as_deref().map(|text| ResumeMessage {
            text,
            cites: held.message_cites.as_deref().unwrap_or(text),
        }),
        None,
        Some(ResumeContext {
            resolving_hold_id: Some(hold_id.to_string()),
            supersede_pending_retry: held.supersede_pending_retry,
            suppress_user_event: held.suppress_user_event,
            suppress_self_suspend_note: held.suppress_self_suspend_note,
            preclaimed_retry_turn_id: held.preclaimed_retry_turn_id,
            preclaimed_successor_turn_id: held.preclaimed_successor_turn_id,
            answers_open_tool_call: held.answers_open_tool_call,
            goal_reactivation,
            restart_target_turn_id: held.restart_target_turn_id,
            carried_thread_message_id: held.carried_thread_message_id,
            leave_goal_untouched: held.leave_goal_untouched,
            ..Default::default()
        }),
        intent,
    )
}

/// Validate a pre-created successor turn (owned-wait `WaitResolved` or
/// `permission_response`) before `continue_job_impl`
/// reuses it: it must belong to this job and the resolved session and still be
/// pending (its start happens here). Rejecting a mismatch keeps a stale or
/// foreign turn from being driven as this run's successor (CAIRN-2970).
fn validate_preclaimed_successor(
    db: Arc<LocalDb>,
    job_id: &str,
    session_id: &str,
    turn_id: &str,
) -> Result<(), String> {
    let info = run_db({
        let db = db.clone();
        let turn_id = turn_id.to_string();
        async move {
            db.read(|conn| {
                let turn_id = turn_id.clone();
                Box::pin(async move {
                    let mut rows = conn
                        .query(
                            "SELECT job_id, session_id, state FROM turns WHERE id = ?1 LIMIT 1",
                            (turn_id.as_str(),),
                        )
                        .await?;
                    match rows.next().await? {
                        Some(row) => Ok(Some((row.opt_text(0)?, row.text(1)?, row.text(2)?))),
                        None => Ok(None),
                    }
                })
            })
            .await
            .map_err(|e| e.to_string())
        }
    })?;
    let Some((turn_job, turn_session, state)) = info else {
        return Err(format!("preclaimed successor turn {turn_id} not found"));
    };
    if turn_job.as_deref() != Some(job_id) {
        return Err(format!(
            "preclaimed successor turn {turn_id} belongs to a different job"
        ));
    }
    if turn_session != session_id {
        return Err(format!(
            "preclaimed successor turn {turn_id} belongs to session {turn_session}, not {session_id}"
        ));
    }
    let state: TurnState = state
        .parse()
        .map_err(|e| format!("preclaimed successor turn {turn_id} has invalid state: {e}"))?;
    if state != TurnState::Pending {
        return Err(format!(
            "preclaimed successor turn {turn_id} is {state}, not pending"
        ));
    }
    Ok(())
}

pub(crate) fn continue_automatic_retry(
    orch: &Orchestrator,
    job_id: &str,
    retry_turn_id: &str,
) -> Result<Run, String> {
    continue_job_impl(
        crate::execution::jobs::WakeCause::System,
        orch,
        job_id,
        None,
        None,
        Some(ResumeContext {
            suppress_user_event: true,
            suppress_self_suspend_note: false,
            resolving_hold_id: None,
            preclaimed_retry_turn_id: Some(retry_turn_id.to_string()),
            supersede_pending_retry: false,
            goal_reactivation: None,
            preclaimed_successor_turn_id: None,
            unwind_preclaimed_start_as: None,
            answers_open_tool_call: false,
            restart_target_turn_id: None,
            carried_thread_message_id: None,
            leave_goal_untouched: false,
            expected_head_turn_id: None,
        }),
    )
}

/// Continue an existing job with an optional follow-up message.
///
/// Reuses a warm process if one exists for the job's session, otherwise starts
/// a new Claude process with `--resume`.
pub fn continue_job_impl(
    cause: WakeCause,
    orch: &Orchestrator,
    job_id: &str,
    message: Option<ResumeMessage<'_>>,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
    prompt_resume: Option<ResumeContext>,
) -> Result<Run, String> {
    continue_job_impl_with_intent(
        cause,
        orch,
        job_id,
        message,
        identity_override,
        prompt_resume,
        ContinuationIntent::Normal,
    )
}

/// The launch funnel for an existing job, and the one place a resume is
/// admitted (CAIRN-3283).
///
/// Deciding a job is idle, inserting its run, allocating its turn, spawning the
/// backend process and registering that process are five separate steps with no
/// mutual exclusion between them. Two wake facts routed concurrently for one job
/// each evaluated the idle check before either had created a turn, so both fell
/// through, both inserted a run, both drove the same turn row, and both spawned a
/// process against the same session — two independent agent contexts racing every
/// side effect of one turn. The per-job launch lock makes that whole section
/// atomic; the recheck under it is what makes the serialization correct, since a
/// caller that blocked and then acquired must attach to the launch it waited on
/// rather than mint a second one.
///
/// Nothing is lost by attaching: [`continue_job_impl`] claims ALL of a job's
/// pending side-channel notices, queued messages and attention pushes, so the
/// launch already in flight carries the waiting caller's content too — and
/// anything persisted after that claim is swept by the turn-end flush.
fn continue_job_impl_with_intent(
    cause: WakeCause,
    orch: &Orchestrator,
    job_id: &str,
    message: Option<ResumeMessage<'_>>,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
    prompt_resume: Option<ResumeContext>,
    continuation_intent: ContinuationIntent,
) -> Result<Run, String> {
    let resume_started = std::time::Instant::now();
    let resume_id = ids::mint_child(job_id);
    // A closed thread takes no new turns, and this is the boundary that decides
    // what a turn is. Everything else dormancy gates — a prompt, a wake, a queued
    // push — exists to reach this function, and the desktop's resume controls
    // reach it WITHOUT them: they hold the session job id and resume it directly, so a gate
    // anywhere upstream would leave the app's own send path ungated and make the
    // read-only composer the enforcement rather than the courtesy it should be.
    // Taken before the launch lock so a refused resume touches nothing.
    let owning_db = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    if crate::threads::is_dormant_thread_session_sync(&owning_db, job_id) {
        return Err(crate::threads::dormant_thread_refusal());
    }
    let launch_wait_started = std::time::Instant::now();
    let launch_lock = orch.job_launch_lock(job_id);
    // A poisoned lock means some earlier launch panicked. What it guards is
    // durable rows that the recheck below re-reads from scratch, so recover the
    // guard rather than refusing this job every resume from here on.
    let _launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut event = crate::resume_timing::ResumeTimingEvent::new("launch_lock_acquired")
        .elapsed(launch_wait_started);
    event.resume_id = Some(&resume_id);
    event.job_id = Some(job_id);
    event.emit();

    if let Some(expected) = prompt_resume
        .as_ref()
        .and_then(|context| context.expected_head_turn_id.clone())
    {
        let newer = run_db({
            let db = owning_db.clone();
            let job_id = job_id.to_string();
            async move {
                db.query_opt_i64(NEWER_HEAD_SQL, (job_id, expected))
                    .await
                    .map_err(|e| e.to_string())
            }
        })?;
        if newer == Some(1) {
            return Err(HEAD_MOVED_REFUSAL.to_string());
        }
    }

    // A pre-created retry or owned-wait successor turn is the caller's own
    // claimed turn (pending, validated below), not somebody else's launch.
    let owns_preclaimed_turn = prompt_resume.as_ref().is_some_and(|context| {
        context.preclaimed_retry_turn_id.is_some() || context.preclaimed_successor_turn_id.is_some()
    });
    if !owns_preclaimed_turn {
        if let Some(in_flight) = in_flight_launch(orch, job_id)? {
            // A resume carrying in-memory content has nowhere durable to leave
            // it, so refuse loudly instead of silently dropping the text. Every
            // such caller runs at a genuine turn boundary, where this branch
            // cannot fire unless something raced it.
            if message.is_some() {
                return Err(format!(
                    "Job {} is already running a turn (run {}); this resume was refused rather than started as a second concurrent session.",
                    &job_id[..job_id.len().min(8)],
                    &in_flight.id[..in_flight.id.len().min(8)]
                ));
            }
            log::info!(
                "Job {} already has a launch in flight (run {}); attaching to it instead of starting a second",
                &job_id[..job_id.len().min(8)],
                &in_flight.id[..in_flight.id.len().min(8)]
            );
            return Ok(in_flight);
        }
    }

    continue_job_launch_locked(
        cause,
        orch,
        job_id,
        message,
        identity_override,
        prompt_resume,
        continuation_intent,
        ResumeTrace {
            id: &resume_id,
            started: resume_started,
        },
        Some(_launch_guard),
    )
    .map(|launch| launch.run)
}

/// The launch already in flight for this job, if there is one. Called only under
/// the per-job launch lock, before this resume has mutated anything.
///
/// A launch is in flight in either of two ways.
///
/// An admitted cold start holds a [`JobLaunchClaim`](crate::orchestrator::JobLaunchClaim)
/// from `prepare_job` until its process registers. Nothing observable is serving
/// a turn during that interval — that is the whole reason the claim exists — so
/// it is checked first, before any turn state.
///
/// Otherwise both halves must agree: the job's head turn is `running` in the
/// database AND the run driving it has a live in-process handle serving exactly
/// that turn. Requiring both is deliberate.
///
/// - A `pending` head turn is not in flight: it is a pre-created retry or
///   owned-wait successor whose owner is the caller.
/// - An active turn whose run has no live handle is not in flight either — that
///   is the stale turn [`reconcile_stale_active_turn_for_continue`] recovers, and
///   the incident's own job read as idle to both nudges precisely because a run
///   had sat in `starting` for two hours with no process behind it. Treating that
///   as in flight would convert a rare transient race into a permanently wedged
///   node.
fn in_flight_launch(orch: &Orchestrator, job_id: &str) -> Result<Option<Run>, String> {
    let owning_db = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;

    // A cold start that has been admitted but whose process has not registered
    // yet owns this job's launch, even though nothing observable is serving a
    // turn for it. Checked before the turn state because that interval is
    // precisely where the turn state cannot tell the two apart.
    if let Some(run_id) = orch.claimed_launch_run(job_id) {
        return run_db(load_run(
            owning_db,
            run_id,
            "Run not found for claimed launch",
        ))
        .map(Some);
    }

    let Some(active) = load_active_turn_for_continue(owning_db.clone(), job_id.to_string())? else {
        return Ok(None);
    };
    if active.state != TurnState::Running {
        return Ok(None);
    }
    let Some(run_id) = active.run_id else {
        return Ok(None);
    };
    if orch.process_state.get_current_turn_id(&run_id).as_deref() != Some(active.turn_id.as_str()) {
        return Ok(None);
    }
    run_db(load_run(
        owning_db,
        run_id,
        "Run not found for in-flight turn",
    ))
    .map(Some)
}

/// Test seam for the launch recheck: the predicate is what makes serialization
/// correct, and its two failure modes (attaching to nothing, or refusing a
/// resume forever) are opposite and both severe.
#[cfg(any(test, feature = "test-utils"))]
pub fn in_flight_launch_for_test(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Option<String>, String> {
    in_flight_launch(orch, job_id).map(|run| run.map(|run| run.id))
}

/// Launch a recovery continuation while its caller holds this job's launch lock.
///
/// This deliberately skips the public funnel's second lock acquisition, and with
/// it the funnel's dormant-thread gate, so a caller that can reach a thread
/// session checks dormancy itself. Each caller performs its own exact-head
/// compare-and-set under the same guard immediately before entering here: the
/// provider watchdog (claim epoch and head turn) and the boot resume of jobs a
/// host restart interrupted (head turn, status, and launch claim).
pub(crate) fn continue_job_launch_locked_for_recovery<'a>(
    orch: &Orchestrator,
    job_id: &str,
    prompt_resume: Option<ResumeContext>,
    launch_guard: std::sync::MutexGuard<'a, ()>,
) -> Result<RecoveryContinuation, String> {
    let ContinuationLaunch {
        run,
        turn_id,
        started,
    } = continue_job_launch_locked(
        WakeCause::System,
        orch,
        job_id,
        None,
        None,
        prompt_resume,
        ContinuationIntent::Normal,
        ResumeTrace {
            id: &ids::mint_child(job_id),
            started: std::time::Instant::now(),
        },
        Some(launch_guard),
    )?;
    Ok(if started {
        RecoveryContinuation::Started { run, turn_id }
    } else {
        RecoveryContinuation::Queued { run, turn_id }
    })
}

/// Continue a job whose parked task wait a steered message set aside, while
/// its caller holds this job's launch lock. The caller released the wait and
/// answered its spawning calls under the same guard, so no other launch can
/// start the successor without that answer or the goal's release. A released
/// task wait is never a dormant thread's, which the caller checks before it
/// takes the lock.
pub(crate) fn continue_job_launch_locked_for_set_aside<'a>(
    orch: &Orchestrator,
    job_id: &str,
    message: &str,
    prompt_resume: ResumeContext,
    launch_guard: std::sync::MutexGuard<'a, ()>,
) -> Result<Run, String> {
    continue_job_launch_locked(
        WakeCause::Addressed,
        orch,
        job_id,
        Some(ResumeMessage::cairn(message)),
        None,
        Some(prompt_resume),
        ContinuationIntent::Normal,
        ResumeTrace {
            id: &ids::mint_child(job_id),
            started: std::time::Instant::now(),
        },
        Some(launch_guard),
    )
    .map(|launch| launch.run)
}

#[derive(Debug)]
pub(crate) enum RecoveryContinuation {
    Started { run: Run, turn_id: String },
    Queued { run: Run, turn_id: String },
}

struct ContinuationLaunch {
    run: Run,
    turn_id: String,
    /// `false` while durable admission still holds the launch queued.
    started: bool,
}

/// One resume's timing identity: the id every `ResumeTimingEvent` on this path
/// is stamped with, and the instant they all measure their elapsed time from.
/// They are two halves of one fact and are never used apart, so they travel as
/// one parameter.
#[derive(Clone, Copy)]
struct ResumeTrace<'a> {
    id: &'a str,
    started: std::time::Instant,
}

pub(crate) async fn explicit_continue_gate(
    db: &LocalDb,
    job_id: &str,
) -> Result<Option<&'static str>, String> {
    let ended = db
        .query_opt(
            "SELECT t.end_reason, r.exit_reason
             FROM jobs j JOIN turns t ON t.id = j.current_turn_id
             LEFT JOIN runs r ON r.id = t.run_id WHERE j.id = ?1",
            (job_id.to_owned(),),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await
        .map_err(|error| error.to_string())?
        .and_then(|(turn_reason, run_reason)| {
            let held = turn_reason
                .as_deref()
                .and_then(|reason| reason.parse::<crate::models::TurnEndReason>().ok())
                .filter(crate::models::TurnEndReason::awaits_explicit_continue);
            match held {
                Some(crate::models::TurnEndReason::ProviderRetryTerminal) => {
                    Some("Codex retries ended")
                }
                Some(crate::models::TurnEndReason::ProviderDepletedToolInFlight) => Some(
                    "a tool call may already have run when the provider limit cut the turn",
                ),
                Some(_) => Some("its Codex session was interrupted and waits for Continue"),
                None => match run_reason.as_deref() {
                    Some(reason)
                        if crate::orchestrator::lifecycle::is_codex_retry_terminal_reason(
                            reason,
                        ) =>
                    {
                        Some("Codex retries ended")
                    }
                    Some(
                        crate::orchestrator::lifecycle::CODEX_POOLED_RESUME_FAILED_EXIT_REASON
                        | crate::orchestrator::lifecycle::CODEX_POOLED_INTERRUPT_UNCONFIRMED_EXIT_REASON,
                    ) => Some("its Codex session was interrupted and waits for Continue"),
                    _ => None,
                },
            }
        });
    if ended.is_some() {
        return Ok(ended);
    }
    let gated_hold = db
        .query_opt_i64(
            format!(
                "SELECT 1 FROM jobs j
                 JOIN provider_limit_holds supply_hold ON supply_hold.job_id = j.id
                 WHERE j.id = ?1 AND supply_hold.resume_gate IS NOT NULL
                   AND ((supply_hold.state = 'active' AND supply_hold.kind = 'yield'
                         AND supply_hold.turn_id = j.current_turn_id)
                        OR ({}))
                 LIMIT 1",
                cairn_db::supply_hold_owns_job_sql!()
            ),
            (job_id.to_owned(),),
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(gated_hold.map(|_| "its provider-limit hold waits for the operator's Continue"))
}

#[allow(clippy::too_many_arguments)]
fn continue_job_launch_locked(
    cause: WakeCause,
    orch: &Orchestrator,
    job_id: &str,
    message: Option<ResumeMessage<'_>>,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
    prompt_resume: Option<ResumeContext>,
    continuation_intent: ContinuationIntent,
    trace: ResumeTrace<'_>,
    mut launch_guard: Option<std::sync::MutexGuard<'_, ()>>,
) -> Result<ContinuationLaunch, String> {
    // A message replacement is stopping, rewinding or installing this job's
    // head. Whatever asked for this launch stays where it is (a queued message
    // in its queue) and is delivered once the replacement settles.
    if crate::messages::replacement::launch_fenced(job_id) {
        return Err(REPLACEMENT_FENCE_REFUSAL.to_string());
    }
    let owning_db_for_intent = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    if !cause.releases_explicit_continue() {
        if let Some(why) = run_db_borrowed(explicit_continue_gate(&owning_db_for_intent, job_id))? {
            return Err(format!(
                "{why}; this job requires an explicit continuation."
            ));
        }
    }
    // An addressed continuation supersedes the hold, not the input it was
    // carrying. Queued pushes stay in their queues; only inline held input is
    // combined here, under this job's launch mutex. A release racing it blocks
    // on that mutex and then finds the head turn moved, so it stands down.
    let addressed_hold = if cause.is_addressed() {
        run_db_borrowed(async {
            let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
                .await
                .map_err(|e| e.to_string())?;
            crate::orchestrator::wakes::active_supply_hold(&db, job_id).await
        })?
    } else {
        None
    };
    let old_input = if matches!(continuation_intent, ContinuationIntent::OperatorCompact(_)) {
        None
    } else {
        addressed_hold
            .as_ref()
            .and_then(|hold| hold.resume_json.as_deref())
            .and_then(|json| serde_json::from_str::<HeldContinuation>(json).ok())
    };
    let merged_message = old_input.as_ref().and_then(|held| {
        let text = held.message.as_deref()?;
        let old = ResumeMessage {
            text,
            cites: held.message_cites.as_deref().unwrap_or(text),
        };
        Some(match message {
            Some(new) => join_resume_messages(old, new),
            None => (old.text.to_string(), old.cites.to_string()),
        })
    });
    let message = merged_message
        .as_ref()
        .map(|(text, cites)| ResumeMessage { text, cites })
        .or(message);
    // An addressed continuation that supersedes a held restart inherits its
    // restart hint, revalidated like the hold's own resume would be.
    let prompt_resume = match old_input
        .as_ref()
        .and_then(|held| held.restart_target_turn_id.clone())
    {
        Some(target) => {
            let mut context = prompt_resume.unwrap_or_default();
            context.restart_target_turn_id.get_or_insert(target);
            Some(context)
        }
        None => prompt_resume,
    };
    let continuation_intent = if matches!(continuation_intent, ContinuationIntent::Normal) {
        match old_input.as_ref().filter(|held| held.force_digest_reseed) {
            Some(held) => ContinuationIntent::ForceDigestReseed {
                reason: held.reseed_reason.clone(),
            },
            None => continuation_intent,
        }
    } else {
        continuation_intent
    };
    // A replacement that never installed may have rewound the provider
    // conversation. The old history is still active, so the next ordinary
    // launch rebuilds its context from it rather than resuming that state.
    let unsafe_reseed = matches!(continuation_intent, ContinuationIntent::Normal)
        && super::replacement::provider_continuation_unsafe(&owning_db_for_intent, job_id)?;
    let continuation_intent = if unsafe_reseed {
        ContinuationIntent::ForceDigestReseed {
            reason: Some(REPLACEMENT_ABANDONED_BOUNDARY_REASON.to_string()),
        }
    } else {
        continuation_intent
    };
    let hold_id = prompt_resume
        .as_ref()
        .and_then(|c| c.resolving_hold_id.clone());
    if let Some(hold_id) = &hold_id {
        let matches=run_db_borrowed(async {
            let db=cairn_core_base::routing::owning_db_for_job(&orch.db,job_id).await.map_err(|e|e.to_string())?;
            let successor=prompt_resume.as_ref().and_then(|c|c.preclaimed_successor_turn_id.clone());
            db.query_opt_i64("SELECT 1 FROM provider_limit_holds h JOIN jobs j ON j.id=h.job_id WHERE h.id=?1 AND h.state='resolved' AND h.kind='resume' AND (j.current_turn_id=h.turn_id OR (j.current_turn_id=?2 AND EXISTS (SELECT 1 FROM turns t WHERE t.id=?2 AND t.job_id=j.id AND t.predecessor_id=h.turn_id AND t.state='pending')))",(hold_id.clone(),successor)).await.map_err(|e|e.to_string())
        })?.is_some();
        if !matches {
            return Err("This held continuation was superseded by a newer turn.".into());
        }
    }
    let result = continue_job_launch_locked_inner(
        cause,
        orch,
        job_id,
        message,
        identity_override,
        prompt_resume,
        continuation_intent,
        trace,
        &mut launch_guard,
    );
    if unsafe_reseed && result.is_ok() {
        if let Err(error) =
            super::replacement::clear_provider_continuation_unsafe(&owning_db_for_intent, job_id)
        {
            // Left set, the next launch reseeds once more: safe, only slower.
            log::warn!("could not clear the unsafe provider continuation of {job_id}: {error}");
        }
    }
    if let Err(ref failure) = result {
        let fallback = orch.job_launch_lock(job_id);
        let _fallback_guard = if launch_guard.is_none() {
            Some(fallback.lock().unwrap_or_else(|p| p.into_inner()))
        } else {
            None
        };
        if let Some(hold_id) = hold_id {
            if let Err(error) = run_db_borrowed(async {
                let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
                    .await
                    .map_err(|e| e.to_string())?;
                crate::orchestrator::wakes::restore_resume_hold_after_launch_failure(
                    orch,
                    &db,
                    &hold_id,
                    orch.services.clock.now(),
                    failure,
                )
                .await
            }) {
                log::error!("Could not restore held continuation {hold_id}: {error}");
            }
        }
    }
    if result.is_ok() {
        if let Some(hold) = addressed_hold {
            if let Err(error) = run_db_borrowed(async {
                let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
                    .await
                    .map_err(|e| e.to_string())?;
                let now = orch.services.clock.now();
                db.write(move |conn| {
                    let hold = hold.clone();
                    Box::pin(async move {
                        let retired = conn.execute(
                            "UPDATE provider_limit_holds SET state='superseded',updated_at=?1 WHERE id=?2 AND state='active' AND turn_id IS ?3 AND resume_json IS ?4",
                            cairn_db::turso::params![now, hold.id.as_str(), hold.turn_id.as_deref(), hold.resume_json.as_deref()],
                        )
                        .await?;
                        if retired > 0 {
                            let _ = cairn_db::stored_status::jobs::set_hold_standing(
                                conn,
                                &hold.job_id,
                                cairn_db::stored_status::jobs::HoldStanding::None,
                            )
                            .await?;
                        }
                        Ok(())
                    })
                })
                .await
                .map_err(|e| e.to_string())?;
                Ok(())
            }) {
                log::error!("Could not retire addressed hold after handoff: {error}");
            }
        }
    }
    result
}

#[allow(clippy::too_many_arguments)]
fn continue_job_launch_locked_inner(
    cause: WakeCause,
    orch: &Orchestrator,
    job_id: &str,
    message: Option<ResumeMessage<'_>>,
    identity_override: Option<cairn_core_base::identity::UserIdentity>,
    prompt_resume: Option<ResumeContext>,
    continuation_intent: ContinuationIntent,
    trace: ResumeTrace<'_>,
    launch_guard: &mut Option<std::sync::MutexGuard<'_, ()>>,
) -> Result<ContinuationLaunch, String> {
    let ResumeTrace {
        id: resume_id,
        started: resume_started,
    } = trace;
    // Resolve the job's owning database ONCE (fail-closed): a team job resumes
    // against its synced replica, never the private DB.
    let owning_db = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let mut event = crate::resume_timing::ResumeTimingEvent::new("owning_database_resolved")
        .elapsed(resume_started);
    event.resume_id = Some(resume_id);
    event.job_id = Some(job_id);
    event.emit();

    // A recipe node's session exists from its creation, but its branch only
    // from its start (`prepare_job`). A turn opened here for a node that never
    // started would run on its base branch and commit there (cairn/7323).
    // Refused before any delivery is claimed, so what is queued stays queued.
    if let Some(refusal) = run_db_borrowed(super::unstarted_node_refusal(&owning_db, job_id))? {
        return Err(refusal);
    }

    // Refuse before claiming deliveries; the hold carries the exact continuation.
    // Whatever woke the job, a turn the run queue would not seat never starts.
    if let Some(reason) = run_db_borrowed(crate::orchestrator::wakes::queue_job_refusal(
        orch, &owning_db, job_id,
    ))? {
        let subject = serde_json::to_string(&HeldContinuation::capture(
            message,
            prompt_resume.as_ref(),
            &continuation_intent,
            cause,
        ))
        .map_err(|error| error.to_string())?;
        run_db_borrowed(crate::orchestrator::wakes::arm_queue_hold(
            &owning_db,
            job_id,
            crate::orchestrator::wakes::HoldKind::Resume,
            Some(subject),
            orch.services.clock.now(),
        ))?;
        return Err(reason);
    }
    // A continuation admitted only on a paced grant is judged on its pinned
    // account here, still before any delivery is claimed. Refused, it waits
    // as a queue hold like any unseated continuation; admitted, it skips the
    // inline warm delivery below for durable admission, whose fences stamp
    // the exact grant at the final claim.
    let paced_continuation =
        match run_db_borrowed(crate::execution::pacing::fence_continuation(orch, job_id)) {
            Ok(paced) => paced,
            Err(reason) => {
                let subject = serde_json::to_string(&HeldContinuation::capture(
                    message,
                    prompt_resume.as_ref(),
                    &continuation_intent,
                    cause,
                ))
                .map_err(|error| error.to_string())?;
                run_db_borrowed(crate::orchestrator::wakes::arm_queue_hold(
                    &owning_db,
                    job_id,
                    crate::orchestrator::wakes::HoldKind::Resume,
                    Some(subject),
                    orch.services.clock.now(),
                ))?;
                return Err(reason);
            }
        };

    // Claim operator-authored follow-ups before session preparation. Delivery is
    // the durable claim itself; provider/session setup must not hold the UI's
    // acknowledgement behind its database and process-startup work.
    let queued_messages = match crate::messages::queued::claim_all_for_job(&owning_db, job_id) {
        Ok(messages) => messages,
        Err(error) => {
            log::warn!(
                "failed to claim queued messages for resume prompt on job {}: {}",
                &job_id[..job_id.len().min(8)],
                error
            );
            Vec::new()
        }
    };
    let mut event = crate::resume_timing::ResumeTimingEvent::new("resume_queue_claimed")
        .elapsed(resume_started);
    event.resume_id = Some(resume_id);
    event.job_id = Some(job_id);
    event.count = Some(queued_messages.len());
    event.bytes = Some(
        queued_messages
            .iter()
            .map(|message| message.content.len())
            .sum(),
    );
    event.emit();
    let has_queued = !queued_messages.is_empty();
    let has_operator_queued = queued_messages
        .iter()
        .any(|message| message.is_operator_message());
    let mut claimed_messages = ClaimedMessagesLaunchGuard {
        orch,
        db: owning_db.clone(),
        pending_ids: queued_messages
            .iter()
            .map(|message| message.id.clone())
            .collect(),
    };

    // ---- Load job -------------------------------------------------------
    let (mut job, project_id, issue_id, project_path) = run_db(load_job_context(
        owning_db.clone(),
        orch.db.clone(),
        job_id.to_string(),
    ))?;
    let preclaimed_retry_turn_id = prompt_resume
        .as_ref()
        .and_then(|context| context.preclaimed_retry_turn_id.clone());
    let preclaimed_successor_turn_id = prompt_resume
        .as_ref()
        .and_then(|context| context.preclaimed_successor_turn_id.clone());
    // An owned-wait resolution pre-creates its `WaitResolved` successor turn and
    // hands it here to reuse; that changes reconcile, reseed, and turn-selection
    // below (CAIRN-2970).
    let resuming_owned_wait = preclaimed_successor_turn_id.is_some();
    let answers_open_tool_call = prompt_resume
        .as_ref()
        .is_some_and(|context| context.answers_open_tool_call);
    if let Some(retry_turn_id) = preclaimed_retry_turn_id.as_deref() {
        // A recipe node or delegated agent retries on its own warm conversation
        // like any other job; a workflow's run is one-shot and never retried.
        if super::is_workflow_agent_config(job.agent_config_id.as_deref())
            || !pending_retry_head_matches(owning_db.clone(), job_id, retry_turn_id)?
        {
            return Err("automatic retry was superseded or is ineligible".to_string());
        }
    }

    // CAIRN-4665, enforcement point 1: a superseded execution takes no turns.
    //
    // Placed here because EVERY resume funnels through this function — the idle
    // flush, the urgency nudge, parent wakes, permission and question answers,
    // durable-suspend resolution, delegation completion, DAG actions, and watchdog recovery (which reaches it through
    // `continue_job_launch_locked_for_recovery`). Provider session recovery and
    // native goal continuation both terminate in that watchdog path, so they are
    // covered here rather than needing their own guard.
    //
    // Unlike the device guard immediately above, this one FAILS CLOSED: a read
    // error refuses rather than admits. A missed refusal is the incident; a
    // spurious refusal is a legible error an operator can act on.
    if let Some(refusal) = crate::execution::canonical::job_refusal(&owning_db, job_id) {
        log::warn!(
            "canonical_fence: refused resume of job {} — its execution no longer owns the issue",
            &job_id[..job_id.len().min(8)]
        );
        return Err(refusal);
    }

    let session_id_at_launch = job.current_session_id.clone();
    let current_session_id = session_id_at_launch.as_ref().ok_or_else(|| {
        if job.status == "blocked" {
            "This job has no agent session to resume. A command checkpoint is resolved by confirming it (an override that continues the workflow).".to_string()
        } else {
            "Job has no current session to resume".to_string()
        }
    })?;
    // A job that cannot take a turn refuses here, before the follow-up turn and
    // the `running` transition below are written. Refusing after them left a
    // post-resolution push (a turn-end check verdict, a base-advance failure)
    // writing a merged issue's builder back to Running over a cancelled turn
    // that nothing re-derived. The question is the one the idle flush and the
    // pending list ask, so the funnel cannot launch what they decline; a read
    // failure refuses, as the canonical gate above does.
    let refusal = run_db({
        let db = owning_db.clone();
        let job_id = job_id.to_string();
        async move { crate::messages::delivery::delivery_refusal(&db, &job_id).await }
    })
    .map_err(|error| {
        format!(
            "Cannot determine whether this node can take another turn, so the resume is refused: {error}"
        )
    })?;
    if let Some(refusal) = refusal {
        return Err(launch_refusal(
            &owning_db,
            job_id,
            current_session_id,
            refusal,
        ));
    }

    let mut event = crate::resume_timing::ResumeTimingEvent::new("resume_session_selected")
        .elapsed(resume_started);
    event.resume_id = Some(resume_id);
    event.job_id = Some(job_id);
    event.session_id = Some(current_session_id);
    event.emit();

    // Publish the successor before any expensive or fallible session preparation.
    // Owned-wait and retry resumes already carry their own pending turn; every
    // ordinary resume creates the same canonical follow-up here instead of near
    // process spawn, so head-turn liveness is continuous across turnover.
    let supersede_pending_retry = prompt_resume
        .as_ref()
        .is_some_and(|context| context.supersede_pending_retry);
    // Capture identity before publishing our successor. Metadata and settlement
    // text only frame the prompt and can be fetched after reserving the slot.
    let step_started = std::time::Instant::now();
    // The canonical head is the only turn a restart hint may name. When a
    // restart asks to resume one, a failed read refuses the launch rather
    // than continuing it ordinarily over a correction it may owe.
    let restart_head = match restart_head_turn(&owning_db, job_id) {
        Ok(head) => head,
        Err(error)
            if prompt_resume
                .as_ref()
                .is_some_and(|context| context.restart_target_turn_id.is_some()) =>
        {
            return Err(format!(
                "Cannot read the job's head turn to authorize its restart: {error}"
            ));
        }
        Err(error) => {
            log::warn!("Could not capture restart notice target: {error}");
            None
        }
    };
    emit_resume_step(
        "resume_step_restart_target",
        step_started,
        resume_id,
        job_id,
    );
    let reservation_started = std::time::Instant::now();
    let step_started = std::time::Instant::now();
    // A correction-recovery head whose correction is no longer current owns
    // nothing: settle it so this launch continues from a fresh turn.
    super::replacement::settle_stale_recovery_head(&owning_db, job_id)?;
    // The boot restart pass may owe a correction its interrupted chain never
    // got answered. Its target is a hint, honoured only while it is still the
    // head this launch captured under the lock; the follow-up then owns the
    // correction from its first row.
    let restart_target = prompt_resume
        .as_ref()
        .and_then(|context| context.restart_target_turn_id.as_deref())
        .filter(|target| restart_head.as_ref().map(|head| head.id.as_str()) == Some(*target));
    let followup_reason = match restart_target {
        Some(target) if super::replacement::owed_by_restart(&owning_db, job_id, target)? => {
            TurnStartReason::CorrectionRecovery
        }
        _ => TurnStartReason::FollowUp,
    };
    let precreated_turn_id =
        if preclaimed_successor_turn_id.is_none() && preclaimed_retry_turn_id.is_none() {
            Some(create_followup_turn(
                orch,
                current_session_id,
                job_id,
                supersede_pending_retry,
                followup_reason,
            )?)
        } else {
            None
        };
    emit_resume_step("resume_step_followup_turn", step_started, resume_id, job_id);
    // An installed message replacement's pending turn carries its own delivery:
    // whichever launch takes the turn delivers the corrected message, on the
    // run installation pre-allocated, with the continuation it prepared. A
    // pending correction-recovery turn delivers its correction the same way.
    let replacement = match precreated_turn_id
        .as_deref()
        .or(preclaimed_successor_turn_id.as_deref())
    {
        Some(turn_id) => super::replacement::launch_for_turn(orch, &owning_db, turn_id)?,
        None => None,
    };
    let recovered_replacement = replacement.as_ref().is_some_and(|launch| launch.recovered);
    // Read under the launch lock before a session is chosen. The seed composed
    // from it rechecks the revision it names against the history it reads.
    let unproven_context = if replacement.is_none() {
        super::replacement::unproven_replacement_context(&owning_db, job_id)?
    } else {
        None
    };
    // The rebuild rotates the session, which a launch already held in admission
    // forbids. Refused here, before this launch owns the pending head it may
    // have reused: that turn is the held launch's, and must survive.
    if unproven_context.is_some() {
        let awaiting = run_db({
            let db = owning_db.clone();
            let local = orch.db.local.clone();
            let session_id = current_session_id.to_string();
            async move {
                let awaiting =
                    cairn_core_base::storage::awaiting_launch_run_for_session(&db, &session_id)
                        .await
                        .map_err(|error| error.to_string())?;
                if awaiting.is_some() || Arc::ptr_eq(&db, &local) {
                    return Ok::<_, String>(awaiting);
                }
                cairn_core_base::storage::awaiting_launch_run_for_session(&local, &session_id)
                    .await
                    .map_err(|error| error.to_string())
            }
        })?;
        if let Some(run_id) = awaiting {
            return Err(format!(
                "This corrected conversation's rebuilt launch is already queued as run {run_id}."
            ));
        }
    }
    // The caller's own input keeps its own transcript event; only the
    // correction, already stored at installation, is never stored again.
    let own_message = message;
    // The correction is the operator's own rewritten message.
    let combined_message = replacement.as_ref().map(|launch| {
        let correction = ResumeMessage::authored(&launch.message);
        match message {
            Some(other) => join_resume_messages(correction, other),
            None => (launch.message.clone(), launch.message.clone()),
        }
    });
    let message = combined_message
        .as_ref()
        .map(|(text, cites)| ResumeMessage { text, cites })
        .or(message);
    let mut replacement_continuation = replacement
        .as_ref()
        .map(|launch| launch.continuation.clone());
    let mut pending_launch_turn = PendingLaunchTurnGuard {
        orch,
        db: owning_db.clone(),
        turn_id: precreated_turn_id.clone(),
        run_id: None,
        inserted_run_id: None,
        wrote_running_job_id: None,
        unwind_preclaimed: None,
        refusal: None,
        launch_guard: launch_guard.take(),
    };

    // ---- Transition job to Running if in terminal state -------------------
    // Any resume makes the agent active, so the job is Running. The confirm
    // affordance is decoupled from run state (it keys off the unconfirmed
    // artifact), so a Running follow-up does not hide it (CAIRN-1576).
    let job_runnable = if job.status == "running" {
        JobRunnable::Attested
    } else {
        let step_started = std::time::Instant::now();
        let runnable = match transition_job_to_running(orch, job_id) {
            Ok(()) => {
                pending_launch_turn.wrote_running(job_id);
                JobRunnable::Attested
            }
            // Not a refusal: a job that cannot take a turn (a cancelled one
            // among them) was refused above by `delivery_refusal`, the one
            // answer to that question. What reaches here is a transient write
            // failure, which the launch survives and the projection repairs.
            Err(e) => {
                log::warn!("Failed to transition job {} to running: {}", job_id, e);
                JobRunnable::Unknown
            }
        };
        emit_resume_step("resume_step_job_running", step_started, resume_id, job_id);
        runnable
    };
    emit_resume_step(
        "resume_step_reservation",
        reservation_started,
        resume_id,
        job_id,
    );
    let step_started = std::time::Instant::now();
    // A recovered correction starts a conversation that never saw the
    // interrupted turn, so the restart note has nothing to tell it.
    let restart_note = if recovered_replacement {
        None
    } else {
        restart_resume_note_for_turn(
            &owning_db,
            job_id,
            restart_note_turn_id(&owning_db, job_id, restart_head.as_ref()),
        )
    };
    emit_resume_step("resume_step_restart_note", step_started, resume_id, job_id);

    // ---- Host agent snapshot ---------------------------------------------
    // A run's fence and sandbox policy resolve through job → execution →
    // snapshot → the job's own agent, so a job whose agent appears in no
    // snapshot cannot be granted anything. This is the one funnel a turn can
    // start from, which makes guaranteeing the snapshot here both the invariant
    // (nothing can start a turn around it) and the backfill (a thread that
    // predates this repairs itself on its next turn, with no migration). It must
    // precede `load_agent_config` so the turn runs on what the ensure just
    // wrote.
    //
    // This refuses the resume rather than logging and continuing. Launching
    // anyway would not be graceful degradation: `load_agent_config` falls back to
    // the live config files and would happily start the turn, which then refuses
    // every `run` batch with the unresolvable-fence error this exists to make
    // impossible — the failure moved out of the launch, where it is legible, and
    // into the agent's tool calls, where it is not. The ensure only fails when it
    // could not establish the invariant; a snapshot that already exists is
    // returned without consulting the agent files at all.
    // ---- Model ----------------------------------------------------------
    // A job outside any recipe node (a thread's session job) that has not
    // chosen a model chooses at its first launch, before the host snapshot
    // derives its selection from `jobs.model`. A recipe node chose at its
    // cold start.
    if job.recipe_node_id.is_none() {
        node_selection::select_job_model(orch, &owning_db, &job)?;
    }
    if job.model.is_none() {
        job.model = run_db(load_job(
            owning_db.clone(),
            job_id.to_string(),
            "Job not found after selection",
        ))?
        .model;
    }

    let step_started = std::time::Instant::now();
    job.execution_id = run_db_borrowed(ensure_host_agent_snapshot(
        orch,
        &job,
        SnapshotFreshness::for_job(&job),
    ))?;
    emit_resume_step(
        "resume_step_agent_snapshot",
        step_started,
        resume_id,
        job_id,
    );

    let step_started = std::time::Instant::now();
    let agent_config = super::config_loading::load_launch_agent_config(orch, &mut job)?;
    emit_resume_step("resume_step_agent_config", step_started, resume_id, job_id);
    crate::scratch::ensure_job_scratch_dir(job_id, None);

    let now = chrono::Utc::now().timestamp() as i32;

    // Desired backend for this turn, asked of the one resolution the spawn below
    // asks — `jobs.model` first, the agent's selection only where it names that
    // same model. Used to detect a model change that crosses providers so the
    // session can rotate. Resolving it any other way here would let the rotation
    // and the process disagree about which provider this turn runs on.
    //
    // This IS resolve-early, keyed to the durable fact: `jobs.model` is what the
    // job launched with, while the agent config is re-resolved against current
    // settings every turn. Preferring the config's selection let a workspace's
    // model settings move an ongoing session onto another provider without any
    // model edit (CAIRN-3798).
    let desired_backend = crate::backends::effective_backend_name(
        agent_config.as_ref().and_then(|ac| ac.selection.as_ref()),
        job.model.as_deref(),
    );

    // ---- Session identity check -----------------------------------------
    // Load Session and derive explicit continue semantics. When the requested
    // model now implies a different backend than the session was started on, the
    // prior backend's resume handle is invalid on the new backend, so rotate to a
    // fresh session on the new backend rather than resuming with a wrong handle.
    // This runs before the warm/cold split, so it covers cold continues too.
    // Cold-resume reseed decision (CAIRN-2534) is produced in the plain-resume
    // arm below and threaded into prompt assembly + seed-event storage.
    let mut reseed_outcome: Option<ReseedOutcome> = None;
    let mut resumes_provider_change = false;
    // Set when this launch starts the exact run a held Claude rewind was opened
    // for: the backend decides at the actual start whether it adopts that
    // process or falls back, and records the boundary and any seed itself.
    let mut held_start = false;
    // Set when the rotation itself committed this continuation's boundary.
    let mut boundary_in_rotation = false;
    // Set when the rotation itself moved the launching turn onto its successor.
    let mut turn_adopted_in_rotation = false;
    let (forced_reseed, operator_compact, reseed_reason) = match &continuation_intent {
        ContinuationIntent::Normal => (false, None, None),
        ContinuationIntent::ForceDigestReseed { reason } => (true, None, reason.as_deref()),
        ContinuationIntent::OperatorCompact(boundary) => (true, Some(boundary.clone()), None),
    };
    let step_started = std::time::Instant::now();
    let mut session_boundary: Option<SessionBoundary> = None;
    // A cold prefix that was priced and kept: recorded on whichever boundary the
    // continuation ends up producing.
    let mut cache_decision: Option<CacheDecision> = None;
    let (session_id, session_start, run_start_mode) = match run_db(load_session_optional(
        owning_db.clone(),
        current_session_id.clone(),
    ))? {
        // A correction no launch is known to have reached the model with: the
        // conversation of this session may hold it unanswered (and Claude has
        // claimed its id), so it is never resumed. Rotate onto a successor and
        // start fresh from the safe prefix recorded while reserved, which ends
        // before the corrected message; the message itself rides once as input.
        Some(session) if recovered_replacement && session.status == SessionStatus::Open => {
            let Some(continuation) = replacement_continuation.take() else {
                unreachable!("a recovered replacement carries its continuation");
            };
            let (_, seed) = continuation.launch_start(&session.id, false);
            let seed = seed.ok_or("a recovered replacement has no recorded safe prefix")?;
            let recovery_turn = precreated_turn_id
                .as_deref()
                .ok_or("a recovered replacement has no recovery turn")?;
            let new_id = rotate_job_onto_successor_adopting(
                orch,
                &owning_db,
                &job,
                &session,
                Rotation {
                    reason: RotationReason::MessageReplacement,
                    target_backend: None,
                    boundary: None,
                },
                seed.len(),
                Some(recovery_turn),
            )?;
            turn_adopted_in_rotation = true;
            session_boundary = Some(
                SessionBoundary::digest_reseed(session.backend.clone(), seed.len())
                    .with_reason(REPLACEMENT_BOUNDARY_REASON),
            );
            reseed_outcome = Some(ReseedOutcome {
                new_session_id: new_id.clone(),
                seed_content: seed,
            });
            let session_start = crate::backends::SessionStart::New {
                session_id: new_id.clone(),
            };
            let run_start_mode = run_start_mode(&session_start).to_string();
            (new_id, session_start, run_start_mode)
        }
        // The successor an installed replacement minted, before its first
        // provider start confirmed a handle: start it as prepared.
        Some(session)
            if replacement_continuation.is_some()
                && session.status == SessionStatus::Open
                && session.backend_id.is_none() =>
        {
            let Some(continuation) = replacement_continuation.take() else {
                unreachable!("guarded by is_some");
            };
            // A held Claude rewind is shaped as its fallback here; the backend
            // adopts the held process instead if it is still there when the
            // start actually runs.
            let prepared_run = replacement
                .as_ref()
                .and_then(|launch| launch.run_id.as_deref());
            held_start = match &continuation {
                super::replacement::ReplacementContinuation::Held { run_id, .. } => {
                    prepared_run == Some(run_id.as_str())
                }
                // The Codex backend claims the one native start, or falls
                // back to the recorded seed, and records which.
                super::replacement::ReplacementContinuation::Native { .. } => {
                    prepared_run.is_some()
                }
                super::replacement::ReplacementContinuation::Cold { .. } => false,
            };
            let (session_start, seed) = continuation.launch_start(&session.id, held_start);
            if let Some(seed) = seed {
                session_boundary = Some(
                    SessionBoundary::digest_reseed(session.backend.clone(), seed.len())
                        .with_reason(REPLACEMENT_BOUNDARY_REASON),
                );
                reseed_outcome = Some(ReseedOutcome {
                    new_session_id: session.id.clone(),
                    seed_content: seed,
                });
            }
            let run_start_mode = run_start_mode(&session_start).to_string();
            (session.id.clone(), session_start, run_start_mode)
        }
        // This session's context was built for the job's newest correction and
        // no model is known to have received it (its start may have died with
        // the host), so resuming it could continue a conversation holding
        // neither the safe prefix nor the correction. Rebuild from one complete
        // read of active history, which carries both and what followed; the
        // caller's own input stays the only trigger. Any failure fails the
        // launch rather than resuming. A forced digest reseed takes this same
        // rebuild: the generic seed reads live thread state, not this history.
        // An operator compaction commits its own boundary, which this rebuild
        // cannot honour, so it is refused until a model has answered here.
        Some(session)
            if replacement.is_none()
                && operator_compact.is_some()
                && session.status == SessionStatus::Open
                && unproven_context
                    .as_ref()
                    .is_some_and(|context| context.session_id == session.id) =>
        {
            return Err(super::replacement::UNPROVEN_COMPACT_REFUSAL.to_string());
        }
        Some(session)
            if replacement.is_none()
                && operator_compact.is_none()
                && session.status == SessionStatus::Open
                && unproven_context
                    .as_ref()
                    .is_some_and(|context| context.session_id == session.id) =>
        {
            let revision = unproven_context
                .as_ref()
                .map_or(0, |context| context.revision);
            let seed = compose_replacement_seed_at(
                orch,
                &owning_db,
                job_id,
                &session,
                crate::resource_support::values::ReplacementBoundary::ActiveTip { revision },
            )?;
            let launching_turn = precreated_turn_id
                .as_deref()
                .or(preclaimed_successor_turn_id.as_deref())
                .or(preclaimed_retry_turn_id.as_deref())
                .ok_or("a rebuilt replacement context has no launching turn")?;
            let new_id = rotate_job_onto_successor_adopting(
                orch,
                &owning_db,
                &job,
                &session,
                Rotation {
                    reason: RotationReason::MessageReplacement,
                    target_backend: None,
                    boundary: None,
                },
                seed.len(),
                Some(launching_turn),
            )?;
            turn_adopted_in_rotation = true;
            session_boundary = Some(
                SessionBoundary::digest_reseed(session.backend.clone(), seed.len())
                    .with_reason(REPLACEMENT_BOUNDARY_REASON),
            );
            reseed_outcome = Some(ReseedOutcome {
                new_session_id: new_id.clone(),
                seed_content: seed,
            });
            let session_start = crate::backends::SessionStart::New {
                session_id: new_id.clone(),
            };
            let run_start_mode = run_start_mode(&session_start).to_string();
            (new_id, session_start, run_start_mode)
        }
        Some(session) => match session.status {
            SessionStatus::Open => {
                if forced_reseed {
                    // The one operator-authorized replacement. Digest construction
                    // and rotation must both succeed; on failure the old session
                    // remains usable and nothing was discarded.
                    let (reason, rotation_boundary) = match operator_compact.as_ref() {
                        Some(boundary) => (RotationReason::OperatorCompact, boundary.as_ref()),
                        None => (RotationReason::Reseed, None),
                    };
                    let outcome = force_session_reseed(
                        orch,
                        &owning_db,
                        &job,
                        &session,
                        desired_backend.as_deref(),
                        reason,
                        rotation_boundary,
                    )?;
                    let session_start = crate::backends::SessionStart::New {
                        session_id: outcome.new_session_id.clone(),
                    };
                    let run_start_mode = run_start_mode(&session_start).to_string();
                    let new_id = outcome.new_session_id.clone();
                    if operator_compact.is_some() {
                        // Committed with the session close, or not at all.
                        boundary_in_rotation = true;
                    } else {
                        let boundary = SessionBoundary::digest_reseed(
                            session.backend.clone(),
                            outcome.seed_content.len(),
                        );
                        session_boundary = Some(match reseed_reason {
                            Some(reason) => boundary.with_reason(reason),
                            None => boundary,
                        });
                    }
                    reseed_outcome = Some(outcome);
                    (new_id, session_start, run_start_mode)
                } else {
                    // Cache economics are asked only of a cold process restart.
                    // A warm process holding the session is passed `Warm`
                    // regardless of the clock: rotating one means tearing down a
                    // live provider process mid-conversation, a much larger blast
                    // radius than this decision earns. It also means the freshness
                    // query runs only where it can change something.
                    //
                    // The process-lifetime sweep stops idle processes past the
                    // cache horizon. Their next delivery takes this cold path
                    // and can rebuild instead of paying full-prefix creation.
                    //
                    // A warm process on a different account than this launch will
                    // authenticate as is no exception: it is restarted on the new
                    // account below, and that restart is a cold launch.
                    let launch_account = launch_account_for_continuation(
                        orch,
                        &owning_db,
                        &job,
                        &project_id,
                        &session,
                        identity_override.is_some(),
                    );
                    let warm_process_serves_launch = orch
                        .process_state
                        .find_process_by_session(&session.id)
                        .is_some_and(|run| {
                            match (
                                orch.process_state.get_account_id(&run),
                                launch_account.as_deref(),
                            ) {
                                (Some(process), Some(launch)) => process == launch,
                                _ => true,
                            }
                        });
                    let prefix_reading = if warm_process_serves_launch {
                        PrefixReading {
                            state: PrefixCacheState::Warm,
                            cold_cause: None,
                        }
                    } else {
                        // The lookup prices the continuation and must never gate
                        // it: a failure reads the way an absent request does.
                        let last = match run_db(load_last_provider_request_for_session(
                            owning_db.clone(),
                            session.id.clone(),
                        )) {
                            Ok(last) => last,
                            Err(error) => {
                                log::warn!(
                                    target: CONTINUATION_LOG_TARGET,
                                    "Could not read the last provider request of session {}; \
                                     continuing without a cache reading: {error}",
                                    &session.id[..session.id.len().min(8)]
                                );
                                None
                            }
                        };
                        prefix_cache_reading(
                            ResumeBackend::from_key(&session.backend),
                            last.as_ref().map(|last| last.at),
                            last.as_ref().and_then(|last| last.account_id.as_deref()),
                            launch_account.as_deref(),
                            orch.services.clock.now(),
                        )
                    };
                    let prefix_cache = prefix_reading.state;
                    let unconfirmed_spawned_launch =
                        session_has_unconfirmed_spawned_launch(&owning_db, &session);
                    match decide_continue_action(
                        &session.backend,
                        session.backend_id.as_deref(),
                        desired_backend.as_deref(),
                        prefix_cache,
                        unconfirmed_spawned_launch,
                    ) {
                        ContinueAction::RotateToBackend(want) => {
                            log::info!(
                                "Backend change {} -> {} for job {}; rotating with transcript seed",
                                session.backend,
                                want,
                                job_id
                            );
                            let from_backend = session.backend.clone();
                            let outcome = force_session_reseed(
                                orch,
                                &owning_db,
                                &job,
                                &session,
                                Some(&want),
                                RotationReason::BackendChange,
                                None,
                            )?;
                            let session_start = crate::backends::SessionStart::New {
                                session_id: outcome.new_session_id.clone(),
                            };
                            let run_start_mode = run_start_mode(&session_start).to_string();
                            let new_id = outcome.new_session_id.clone();
                            session_boundary = Some(SessionBoundary::provider_change(
                                from_backend,
                                want,
                                job.model.as_deref(),
                                outcome.seed_content.len(),
                            ));
                            reseed_outcome = Some(outcome);
                            (new_id, session_start, run_start_mode)
                        }
                        ContinueAction::RotateUnconfirmedStart => {
                            // The provider already holds a conversation under this
                            // id from a launch that was rejected before confirming
                            // it, so a retry under the same id is refused. Rotate
                            // to a fresh id; the turn this continuation carries is
                            // adopted onto the successor below, exactly as a
                            // provider-change rotation's is.
                            log::info!(
                                "Session {} launched its provider but never confirmed it; rotating job {} onto a fresh session",
                                &session.id[..session.id.len().min(8)],
                                job_id
                            );
                            let rotation = rotate_unconfirmed_start(
                                orch,
                                &owning_db,
                                &job,
                                &session,
                                desired_backend.as_deref(),
                            )?;
                            let new_id = rotation.new_session_id;
                            let session_start = crate::backends::SessionStart::New {
                                session_id: new_id.clone(),
                            };
                            let run_start_mode = run_start_mode(&session_start).to_string();
                            session_boundary = Some(
                                SessionBoundary::digest_reseed(
                                    session.backend.clone(),
                                    rotation.seed.as_ref().map_or(0, String::len),
                                )
                                .with_reason(UNCONFIRMED_FIRST_LAUNCH_BOUNDARY_REASON),
                            );
                            reseed_outcome = rotation.seed.map(|seed_content| ReseedOutcome {
                                new_session_id: new_id.clone(),
                                seed_content,
                            });
                            (new_id, session_start, run_start_mode)
                        }
                        ContinueAction::RetryStart => {
                            // A handle-less open session is a provisional startup that
                            // never reached the backend handshake. Retry the fresh start
                            // under the same Cairn session identity so its transcript and
                            // pending turn remain attached rather than rotating again.
                            let mut session_start = crate::backends::SessionStart::New {
                                session_id: session.id.clone(),
                            };
                            if let Some(parent_id) = session.parent_session_id.as_deref() {
                                let db = owning_db.clone();
                                let parent_id = parent_id.to_string();
                                if let Ok(parent) = run_db(async move {
                                    crate::sessions::queries::get(db.as_ref(), &parent_id).await
                                }) {
                                    // A reopen's successor forks the conversation the
                                    // resolution closed, so the node resumes with its
                                    // context; with no native handle to fork, it is
                                    // seeded from the closed session instead.
                                    let continues_closed_work =
                                        crate::sessions::queries::continues_closed_work(&parent);
                                    let fork_source = parent
                                        .backend_id
                                        .clone()
                                        .filter(|_| continues_closed_work)
                                        .filter(|_| parent.backend == session.backend);
                                    let transcript_missing =
                                        fork_source.as_deref().is_some_and(|source| {
                                            !fork_source_present(orch, &parent, source)
                                        });
                                    if transcript_missing {
                                        warn_fork_transcript_missing(&parent, &session.id);
                                    }
                                    let fork_source = fork_source.filter(|_| !transcript_missing);
                                    // A provider change seeds its successor here, at its
                                    // first launch. An operator Compact seeds its own
                                    // launch, and lands here only if that launch failed
                                    // after the rotation committed; recomposing is what
                                    // keeps the successor from starting with no context.
                                    if let Some(source_backend_id) = fork_source {
                                        session_start = crate::backends::SessionStart::Fork {
                                            session_id: session.id.clone(),
                                            source_backend_id,
                                        };
                                    } else if continues_closed_work
                                        || matches!(
                                            parent.terminal_reason.as_deref(),
                                            Some("provider_change" | "operator_compact")
                                        )
                                    {
                                        // A parent with no rows (a thread pinned to
                                        // another provider before its first turn)
                                        // carries nothing: the successor starts fresh.
                                        let outcome = compose_successor_seed(
                                            orch,
                                            &owning_db,
                                            &job,
                                            &parent,
                                            &session.id,
                                        )?;
                                        if let Some(outcome) = outcome {
                                            if continues_closed_work {
                                                // No rotation wrote this seam's marker:
                                                // the reopen's rotation carries none.
                                                session_boundary = Some(closed_work_boundary(
                                                    session.backend.clone(),
                                                    &outcome,
                                                    transcript_missing,
                                                ));
                                            } else {
                                                resumes_provider_change = true;
                                            }
                                            reseed_outcome = Some(outcome);
                                        }
                                    }
                                }
                            }
                            let run_start_mode = run_start_mode(&session_start).to_string();
                            (session.id.clone(), session_start, run_start_mode)
                        }
                        ContinueAction::Resume => {
                            // Native backend resume of the open session (e.g. a Codex
                            // session carrying its stored thread id) while its prefix
                            // is still cache-readable. Reseed is bypassed so a reply
                            // never restarts at the system prompt (CAIRN-2598), and
                            // at a tenth the price there is nothing to weigh it
                            // against. A cold prefix takes `MaybeReseed` instead, to
                            // be priced rather than rebuilt.
                            let session_start = resolve_continue_session_start(&session)?;
                            let run_start_mode = run_start_mode(&session_start).to_string();
                            (session.id.clone(), session_start, run_start_mode)
                        }
                        ContinueAction::MaybeReseed => {
                            // Rebuild-eligible open session. It rebuilds only if the
                            // provider's own accounting says its window is running
                            // out; otherwise this is a native resume of the same
                            // conversation, however long it has been waiting. Any
                            // failure in the attempt falls open to native resume with
                            // session state untouched.
                            //
                            // A resume that answers an open tool call is the
                            // exception: the result it carries can only be
                            // delivered into the native conversation that issued
                            // the call, so it never rotates. Any other owned-wait
                            // successor is adopted onto a rebuilt session below.
                            let now_secs = orch.services.clock.now();
                            let reseed = if answers_open_tool_call {
                                ReseedDecision::NativeResume(None)
                            } else {
                                attempt_session_reseed(
                                    orch,
                                    &owning_db,
                                    &job,
                                    &session,
                                    now_secs,
                                    desired_backend.as_deref(),
                                    prefix_reading,
                                )
                            };
                            match reseed {
                                ReseedDecision::Rebuilt(outcome, decision) => {
                                    let session_start = crate::backends::SessionStart::New {
                                        session_id: outcome.new_session_id.clone(),
                                    };
                                    let run_start_mode = run_start_mode(&session_start).to_string();
                                    let new_id = outcome.new_session_id.clone();
                                    reseed_outcome = Some(outcome);
                                    session_boundary =
                                        Some(
                                            SessionBoundary::digest_reseed(
                                                session.backend.clone(),
                                                reseed_outcome
                                                    .as_ref()
                                                    .map_or(0, |value| value.seed_content.len()),
                                            )
                                            .with_cache(decision.map(|decision| {
                                                decision.with_cold_cause(prefix_reading.cold_cause)
                                            })),
                                        );
                                    (new_id, session_start, run_start_mode)
                                }
                                ReseedDecision::NativeResume(decision) => {
                                    // The boundary itself is built below, once the
                                    // process decision is known. Carrying the
                                    // reading forward rather than the conclusion is
                                    // what keeps its label and its detail set by
                                    // this same branch.
                                    cache_decision = decision.map(|decision| {
                                        decision.with_cold_cause(prefix_reading.cold_cause)
                                    });
                                    let session_start = resolve_continue_session_start(&session)?;
                                    let run_start_mode = run_start_mode(&session_start).to_string();
                                    (session.id.clone(), session_start, run_start_mode)
                                }
                            }
                        }
                    }
                }
            }
            // A closed or failed session cannot take another turn. Normally
            // refused before anything was written (see `closed_session_refusal`
            // above); this arm covers a session closed in between.
            SessionStatus::Closed => {
                // Legacy data only. Watchdog reconciliation used to close a
                // session whose turn it found already terminal, which replaced a
                // native conversation for bookkeeping; it no longer closes
                // anything, so no session minted after CAIRN-4618 can reach this
                // arm. Installs still carry rows that did, and they must still be
                // able to take a turn.
                if session.terminal_reason.as_deref()
                    == Some(crate::orchestrator::lifecycle::ALREADY_TERMINAL_RECONCILED_REASON)
                {
                    let new_session = run_db({
                        let db = owning_db.clone();
                        let session = session.clone();
                        let job_id = job_id.to_string();
                        let emitter = orch.services.emitter.clone();
                        let recovery_backend = desired_backend
                            .clone()
                            .unwrap_or_else(|| crate::backends::CLAUDE_FAMILY_BACKEND.to_string());
                        async move {
                            crate::sessions::queries::rotate_job_session_with_backend(
                                db.as_ref(),
                                &session,
                                &job_id,
                                &recovery_backend,
                                RotationReason::RecoveryReplacement,
                                None,
                                emitter.as_ref(),
                            )
                            .await
                        }
                    })?;
                    let session_start = crate::backends::SessionStart::New {
                        session_id: new_session.id.clone(),
                    };
                    let run_start_mode = run_start_mode(&session_start).to_string();
                    (new_session.id, session_start, run_start_mode)
                } else {
                    return Err(closed_session_refusal(&session).unwrap_or_default());
                }
            }
            SessionStatus::Failed => {
                return Err(closed_session_refusal(&session).unwrap_or_default());
            }
        },
        None => {
            // No Session record found — legacy data (e.g. old Codex thread_id).
            // Use session_id directly; it may itself be a resume handle.
            log::info!(
                "No Session record for {}, using as-is (legacy)",
                &current_session_id[..current_session_id.len().min(8)]
            );
            (
                current_session_id.clone(),
                crate::backends::SessionStart::Resume {
                    session_id: current_session_id.clone(),
                    backend_id: current_session_id.clone(),
                },
                "resume".to_string(),
            )
        }
    };
    if session_id.as_str() != current_session_id.as_str() && !turn_adopted_in_rotation {
        let turn_id = precreated_turn_id
            .as_deref()
            .or(preclaimed_successor_turn_id.as_deref())
            .or(preclaimed_retry_turn_id.as_deref())
            .ok_or_else(|| "session rotated without an adoptable successor turn".to_string())?;
        adopt_successor_turn(owning_db.clone(), turn_id, &session_id)?;
    }
    emit_resume_step(
        "resume_step_session_loaded",
        step_started,
        resume_id,
        job_id,
    );

    // ---- Find or create run ---------------------------------------------
    // A delayed retry is best-effort. Recheck its durable claim immediately
    // before allocating or waking a run so a superseding action wins cleanly.
    if let Some(retry_turn_id) = preclaimed_retry_turn_id.as_deref() {
        if !pending_retry_head_matches(owning_db.clone(), job_id, retry_turn_id)? {
            return Err("automatic retry was superseded before run launch".to_string());
        }
    }
    // A run row this host holds no process for is not a launch in flight; it is
    // a predecessor that never reached a terminal status, and left alone it
    // keeps answering `latest_run_for_job` (and therefore the whole delivery
    // ladder) on behalf of a process that does not exist (CAIRN-3291). Reap it
    // here, where the reaper's precondition is already met: the launch lock is
    // held, and this precedes the warm-reuse decision below, so every row is
    // still carrying whatever process it had when this resume arrived.
    let step_started = std::time::Instant::now();
    crate::runs::reap::reap_stale_runs_for_job(orch, &owning_db, job_id);
    emit_resume_step("resume_step_reap_runs", step_started, resume_id, job_id);
    // Reconcile a reusable process against the job's requested model *before*
    // deciding to reuse it. `jobs.model` is the source of truth: a model change
    // restarts the process (cold resume with the new model) so the persisted
    // model wins. Cross-backend changes were already handled by rotation above,
    // so any process found here is on the correct backend.
    //
    // The durable session pin is reconciled the same way: provider credentials
    // are frozen into a process at spawn, so a pin that moved (an explicit
    // continuation after depletion) restarts an idle process cold on the new
    // account rather than reusing the spent one.
    let desired_account_id = cairn_core_base::storage::run_db_blocking({
        let db = owning_db.clone();
        let session_id = session_id.clone();
        move || async move { crate::sessions::queries::get(&db, &session_id).await }
    })?
    .account_id;
    let mut restarted_for_model_change = false;
    let found_process = match orch.process_state.find_process_by_session(&session_id) {
        // A process outliving its run row means the registry and the rows have
        // drifted: reusing it would start this turn on a closed run, which
        // nothing can stop or settle. Ending it and launching a fresh run keeps
        // them in step. Exited -> Live is not a legal run transition, so the
        // row is never reopened.
        Some(found_run_id) if run_row_is_closed(&owning_db, &found_run_id)? => {
            log::error!(
                "Process for session {} is still registered under closed run {}; stopping it and launching a new run for job {}",
                &session_id[..session_id.len().min(8)],
                &found_run_id[..found_run_id.len().min(8)],
                &job_id[..job_id.len().min(8)]
            );
            // A failed release leaves the process, and its admission claim,
            // alive and possibly still serving: a replacement beside it would
            // be two processes on one session. Refuse until teardown succeeds.
            if !crate::orchestrator::lifecycle::release_and_stop_process(orch, &found_run_id) {
                return Err(format!(
                    "{CLOSED_RUN_PROCESS_NOT_STOPPED}: run {found_run_id} for job {job_id}; the lifetime sweep will retry"
                ));
            }
            None
        }
        found => found,
    };
    let existing_run_id = match found_process {
        Some(found_run_id) => {
            let account_decision = ensure_reused_process_account(
                &orch.process_state,
                &found_run_id,
                desired_account_id.as_deref(),
            )?;
            let decision = match account_decision {
                ReuseDecision::Restart => ReuseDecision::Restart,
                ReuseDecision::Reuse => ensure_reused_process_model(
                    &orch.process_state,
                    &found_run_id,
                    job.model.as_deref(),
                )?,
            };
            match decision {
                ReuseDecision::Reuse => Some(found_run_id),
                ReuseDecision::Restart => {
                    log::info!(
                        "{} changed for session {}; evicting warm process {} and restarting",
                        if account_decision == ReuseDecision::Restart {
                            "Provider account"
                        } else {
                            "Model"
                        },
                        &session_id[..session_id.len().min(8)],
                        &found_run_id[..found_run_id.len().min(8)]
                    );
                    restarted_for_model_change = true;
                    // A model change ends this retained process lifetime. Release
                    // its generation-fenced provider claim before removing the
                    // handle that carries the only in-memory copy.
                    crate::orchestrator::lifecycle::release_and_stop_process(orch, &found_run_id);
                    None
                }
            }
        }
        None => None,
    };
    // A continuation admitted only on a paced grant is never written straight
    // into a warm process: durable admission fences it at the pin and again at
    // promotion, which hands the same warm process its prompt.
    let existing_run_id = existing_run_id.filter(|_| !paced_continuation);
    // An owned-wait successor or an automatic retry's turn IS the intended
    // (pending) active turn; reconcile would cancel it, and the predecessor it
    // follows already ended, so nothing else is stale.
    if existing_run_id.is_none()
        && precreated_turn_id.is_none()
        && !resuming_owned_wait
        && preclaimed_retry_turn_id.is_none()
    {
        let _ = reconcile_stale_active_turn_for_continue(orch, job_id, &session_id)?;
    }
    let (run_id, is_process_reuse) = if let Some(existing_id) = existing_run_id {
        log::info!(
            "Found existing process for session {}, reusing run {}",
            &session_id[..session_id.len().min(8)],
            &existing_id[..existing_id.len().min(8)]
        );
        (existing_id, true)
    } else if let Some(adopted) = replacement
        .as_ref()
        .and_then(|launch| launch.run_id.clone())
    {
        // Installation pre-allocated this run and wrote the corrected event on
        // it; adopting it keeps that event on the run that delivers it.
        pending_launch_turn.inserted_run(&adopted);
        (adopted, false)
    } else {
        let new_run_id = ids::mint_child(job_id);
        let status_str = RunStatus::Starting.to_string();
        let step_started = std::time::Instant::now();
        run_db(insert_run(
            owning_db.clone(),
            RunInsert {
                run_id: new_run_id.clone(),
                issue_id: issue_id.clone(),
                project_id: Some(project_id.clone()),
                job_id: Some(job_id.to_string()),
                status: status_str.clone(),
                session_id: Some(session_id.clone()),
                started_at: None,
                created_at: now,
                updated_at: now,
                start_mode: Some(run_start_mode.clone()),
                // Advisory only, and logged on the prepare path already: under
                // the per-job launch lock a pre-existing active run for this job
                // should now be impossible, so say so if one ever appears.
                warn_existing_active: true,
            },
        ))?;
        pending_launch_turn.inserted_run(&new_run_id);
        emit_resume_step("resume_step_run_inserted", step_started, resume_id, job_id);
        let _ = orch.services.emitter.emit(
            "db-change",
            crate::notify::run_db_change_ids(
                "insert",
                &new_run_id,
                Some(job_id),
                issue_id.as_deref(),
                Some(&project_id),
            ),
        );
        (new_run_id, false)
    };
    let reused_process_identity = is_process_reuse
        .then(|| orch.process_state.capture_process_identity(&run_id))
        .flatten();
    if session_boundary.is_none()
        && !is_process_reuse
        && !resumes_provider_change
        && !boundary_in_rotation
        && !held_start
    {
        session_boundary = Some(
            match &session_start {
                crate::backends::SessionStart::Resume { .. }
                | crate::backends::SessionStart::Rewind { .. }
                | crate::backends::SessionStart::Fork { .. } => {
                    SessionBoundary::native_resume(job.model.as_deref(), desired_backend.as_deref())
                }
                crate::backends::SessionStart::New { .. } => {
                    SessionBoundary::fresh(job.model.as_deref(), desired_backend.as_deref())
                }
            }
            .with_cache(cache_decision),
        );
    }
    let mut process_decision =
        crate::resume_timing::ResumeTimingEvent::new("resume_process_decision");
    process_decision.resume_id = Some(resume_id);
    process_decision.job_id = Some(job_id);
    process_decision.run_id = Some(&run_id);
    process_decision.session_id = Some(&session_id);
    process_decision.mode = Some(if is_process_reuse {
        "reuse"
    } else if restarted_for_model_change {
        "restart_model_change"
    } else {
        "cold_spawn"
    });
    process_decision.emit();

    // ---- Create successor turn for follow-up ----------------------------
    let turn_id = if let Some(successor_id) = preclaimed_successor_turn_id.as_deref() {
        // Reuse the pre-created owned-wait successor instead of allocating a
        // follow-up; it is started (pending -> running on this run) below like any
        // other pending successor.
        validate_preclaimed_successor(owning_db.clone(), job_id, &session_id, successor_id)?;
        successor_id.to_string()
    } else if let Some(retry_turn_id) = preclaimed_retry_turn_id {
        if !pending_retry_head_matches(owning_db.clone(), job_id, &retry_turn_id)? {
            return Err("automatic retry was superseded before launch".to_string());
        }
        retry_turn_id
    } else if let Some(turn_id) = precreated_turn_id.as_deref() {
        turn_id.to_string()
    } else {
        let step_started = std::time::Instant::now();
        let turn_id = create_followup_turn(
            orch,
            &session_id,
            job_id,
            supersede_pending_retry,
            TurnStartReason::FollowUp,
        )?;
        let mut event = crate::resume_timing::ResumeTimingEvent::new("resume_step_turn_created");
        event.step_us = Some(step_started.elapsed().as_micros());
        event.resume_id = Some(resume_id);
        event.job_id = Some(job_id);
        event.turn_id = Some(&turn_id);
        event.emit();
        turn_id
    };
    let retry_turn_prestarted = prompt_resume
        .as_ref()
        .is_some_and(|context| context.preclaimed_retry_turn_id.is_some());
    if retry_turn_prestarted {
        if !claim_retry_turn_start(orch, &turn_id, &run_id)? {
            return Err("automatic retry was superseded before turn reservation".to_string());
        }
        pending_launch_turn.turn_id = Some(turn_id.clone());
    }

    // ---- Artifact schema ------------------------------------------------
    let step_started = std::time::Instant::now();
    let artifact_schema_info = run_db(find_job_downstream_artifact_schema(
        owning_db.clone(),
        job.clone(),
    ))?;
    emit_resume_step(
        "resume_step_artifact_schema",
        step_started,
        resume_id,
        job_id,
    );

    // When there is no explicit resume message but the user queued follow-ups,
    // the queued content *is* the user's prompt — don't lead with the generic
    // "Continue where you left off." placeholder (and don't store it as a "You"
    // event; each queued message is stored as its own event below).
    // CAIRN-1881: drain this job's pending attention pushes. Both rousing
    // (`wake`/`interrupt`) and `passive` ride-along pushes deliver on a resume
    // that is already happening; each is lazy-resolved so a push whose referent
    // already resolved is skipped. They are stamped delivered atomically with
    // their carrying event, persisted below once the prompt is assembled. A
    // queue that cannot be read fails the launch here, before anything is
    // stamped, so the pushes stay pending; it is never read as "no pushes",
    // which would open the turn on the contentless continuation.
    let (drained_pushes, push_prompt, push_items) = {
        let db = owning_db.clone();
        cairn_core_base::storage::run_db_blocking(move || async move {
            drain_resume_pushes(orch, &db, job_id).await
        })
        .map_err(|error| format!("could not read pending attention for this resume: {error}"))?
    };
    let has_pushes = !drained_pushes.is_empty();
    let mut event =
        crate::resume_timing::ResumeTimingEvent::new("resume_pushes_ready").elapsed(resume_started);
    event.resume_id = Some(resume_id);
    event.job_id = Some(job_id);
    event.session_id = Some(&session_id);
    event.count = Some(drained_pushes.len());
    event.bytes = push_prompt.as_ref().map(String::len);
    event.emit();
    // Persist the same compact content the agent received alongside the wake-card
    // payload. The detail modal retains the summary and canonical resource links.
    let push_summary =
        if has_pushes {
            Some(
            cairn_core_base::storage::run_db_blocking({
                let db = owning_db.clone();
                let pushes = drained_pushes.clone();
                let resolved = push_prompt.clone().unwrap_or_default();
                move || async move {
                    crate::orchestrator::attention_push::push_event_content_json_with_resolutions(
                        &db, &pushes, &resolved,
                    ).await.map_err(|error| error.to_string())
                }
            }).unwrap_or_else(|error| {
                log::warn!("Failed to resolve resume push receipts: {}", error);
                crate::orchestrator::attention_push::push_event_content_json(
                    &drained_pushes, push_prompt.as_deref().unwrap_or_default(),
                )
            }),
            )
        } else {
            None
        };
    let side_channel_notices =
        match crate::messages::side_channel::claim_pending_side_channel_for_job(&owning_db, job_id)
        {
            Ok(notices) => notices,
            Err(error) => {
                log::warn!(
                    "failed to claim side-channel notices for resume prompt on job {}: {}",
                    &job_id[..job_id.len().min(8)],
                    error
                );
                Vec::new()
            }
        };
    // A detached run batch's result is content of its own: a resume that
    // carries one is not the contentless restart the synthetic prompt names.
    let carries_batch_result = side_channel_notices
        .iter()
        .any(|notice| notice.origin.is_owed_result());
    let trigger = resolve_resume_trigger(message, has_queued || carries_batch_result, has_pushes);
    let base_prompt = resolve_skill_slash_command(orch, &trigger.message, &job.project_id)?;
    if !side_channel_notices.is_empty() {
        crate::messages::transcript::insert_side_channel_events_sync(
            orch,
            &run_id,
            Some(&session_id),
            Some(&turn_id),
            &side_channel_notices,
        )?;
    }
    let queued_block = if has_queued {
        Some(
            queued_messages
                .iter()
                .map(|m| {
                    if m.is_operator_message() {
                        m.content.clone()
                    } else {
                        m.render()
                    }
                })
                .collect::<Vec<_>>()
                .join("\n\n"),
        )
    } else {
        None
    };
    let side_channel_block = if side_channel_notices.is_empty() {
        None
    } else {
        Some(crate::messages::transcript::render_side_channel_prompt_block(&side_channel_notices))
    };
    // A durable self-suspend resume injects the awaited result as the suspended
    // tool call's synthetic `tool_result` (this is exactly when
    // `suppress_user_event` is set). From the agent's side that call looks
    // interrupted mid-execution and then returns fine, which is disconcerting;
    // lead the forwarded prompt with a short note that names the pause as
    // deliberate. The note rides only in the live prompt, never a stored event,
    // so it frames this turn without cluttering the transcript.
    // A replacement's corrected `user` event was written when it installed;
    // input the caller brought alongside it still gets its own event below.
    let suppress_user_event = (replacement.is_some() && own_message.is_none())
        || prompt_resume
            .as_ref()
            .map(|ctx| ctx.suppress_user_event)
            .unwrap_or(false);
    let suppress_self_suspend_note = prompt_resume
        .as_ref()
        .is_some_and(|ctx| ctx.suppress_self_suspend_note);
    let artifact_handoff_note = artifact_handoff_resume_note(owning_db.clone(), job_id)?;
    let plan_note = run_db_borrowed(async {
        Ok(super::stale_plan::resume_notice(
            orch,
            owning_db.clone(),
            &job,
            project_path.as_deref(),
            &turn_id,
        )
        .await)
    })
    .unwrap_or(None);
    let resume_notes: Vec<String> = [
        (suppress_user_event && !suppress_self_suspend_note)
            .then(|| RESUME_AFTER_SELF_SUSPEND_NOTE.to_string()),
        artifact_handoff_note,
        plan_note,
        restart_note,
    ]
    .into_iter()
    .flatten()
    .collect();
    let resume_note = (!resume_notes.is_empty()).then(|| resume_notes.join("\n\n"));
    // What the operator's own words cite, resolved once and placed right after
    // them.
    let operator_text = authored_resume_text(&queued_messages, &trigger);
    let operator_references =
        if cairn_common::references::cited_resource_uris(&operator_text).is_empty() {
            None
        } else {
            cairn_core_base::storage::run_db_blocking(|| async {
                Ok::<_, String>(
                    orch.resources()
                        .references_block(orch, &operator_text)
                        .await,
                )
            })
            .unwrap_or_default()
        };
    let base_prompt = match operator_references {
        Some(block) if base_prompt.is_empty() => block,
        Some(block) => format!("{base_prompt}\n\n{block}"),
        None => base_prompt,
    };
    // A replacement's corrected message was authored before anything queued
    // behind it, so it leads them; otherwise queued notes precede the trigger.
    let prompt = match (replacement.is_some(), queued_block) {
        (true, Some(queued)) => assemble_resume_prompt(
            resume_note.as_deref(),
            Some(base_prompt),
            &queued,
            side_channel_block,
            push_prompt.as_deref(),
        ),
        (_, queued_block) => assemble_resume_prompt(
            resume_note.as_deref(),
            queued_block,
            &base_prompt,
            side_channel_block,
            push_prompt.as_deref(),
        ),
    };
    // Reseed: the seed (header + prior-session digest) leads the reconstructed
    // context; the normal trigger tail follows. The seed is also stored as a
    // collapsible `user:seed` event below, while the trigger keeps its own
    // verbatim user event (CAIRN-2534).
    let prompt = apply_reseed_seed(prompt, reseed_outcome.as_ref());
    // This is the single outer turn-boundary stamp. Apply it after every producer,
    // including cold-resume reseeding, so all resumed input opens with the clock.
    let previous_turn_end = previous_turn_end_for_resume(owning_db.clone(), &turn_id)?;
    let prompt = prepend_resume_stamp(
        prompt,
        crate::clock::host(),
        chrono::Utc::now(),
        previous_turn_end,
    );
    let mut event =
        crate::resume_timing::ResumeTimingEvent::new("resume_prompt_ready").elapsed(resume_started);
    event.resume_id = Some(resume_id);
    event.job_id = Some(job_id);
    event.session_id = Some(&session_id);
    event.turn_id = Some(&turn_id);
    event.bytes = Some(prompt.len());
    event.emit();

    let job_model = job.model.as_ref().map(Model::new);

    // ---- Store user event -----------------------------------------------
    // Store the user's message so the UI displays what was actually sent.
    //
    // Slow-path prompt resumes skip this: the answer is already rendered as the
    // originating Question call's synthetic tool_result, so a separate "You"
    // block would duplicate it. The message is still forwarded to the agent
    // below for the model's context.
    //
    // `suppress_user_event` was resolved above (it also gates the resume note);
    // reuse it here.
    // Skip the default "You" event when the user supplied no explicit message and
    // the content is carried entirely by queued follow-ups (stored individually
    // below) — storing the empty placeholder would render a blank You block. A
    // resume with no operator content at all still stores its event, but as the
    // `user:continuation` marker rather than a "You" block.
    // CAIRN-1881: persist the carrying event for the drained pushes and stamp each
    // delivered by it, atomically (same transaction as the event INSERT). The
    // pushes already ride in the resume prompt above, so they are delivered
    // regardless of `suppress_user_event`; recovery redelivers only pushes whose
    // carrying event never durably landed.
    // Reseed: store the seed (header + digest) as a collapsible `user:seed`
    // event ahead of every other event in this turn, so the transcript renders a
    // divider followed by the verbatim trigger message rather than a giant seed
    // bubble, and future digests collapse the seed to one line (CAIRN-2534).
    // The boundary takes the same `now` as the run, seed and opening input:
    // chronological readers order by `(created_at, rowid)`, and a fresh clock
    // read here could sort the divider after the events it opens.
    record_reseed_markers(
        orch,
        &run_id,
        &session_id,
        &turn_id,
        now,
        session_boundary.as_ref(),
        reseed_outcome.as_ref(),
    )?;
    // Armed the moment the stamp lands, disarmed once a process holds the prompt
    // it stamped for; see `UndeliveredPushes`.
    let mut stamped_pushes = UndeliveredPushes {
        db: owning_db.clone(),
        carrying_event_id: None,
    };
    if let Some(text) = &push_summary {
        let receipts: Vec<crate::orchestrator::attention_push::PushReceipt> =
            drained_pushes.iter().map(Into::into).collect();
        stamped_pushes.carrying_event_id = Some(
            crate::execution::jobs::snapshots::store_attention_push_event(
                orch,
                &run_id,
                &session_id,
                crate::execution::jobs::snapshots::AttentionDelivery {
                    content: text,
                    items: &crate::messages::transcript::push_delivery_items(
                        &drained_pushes,
                        &push_items,
                    ),
                },
                &receipts,
                now,
                Some(&turn_id),
            )?,
        );
    }
    // Queued follow-ups — including passive "quiet" notes that rode along without
    // waking the agent — were authored before the immediate resume message, so
    // they render first, matching the prompt order assembled above. Each shows as
    // its own "You" block and drops out of the pending strip.
    if has_queued {
        for queued in &queued_messages {
            snapshots::store_queued_event_with_turn(
                orch,
                &run_id,
                &session_id,
                queued,
                now,
                Some(&turn_id),
            )?;
            let mut event =
                crate::resume_timing::ResumeTimingEvent::new("queued_message_persisted");
            event.resume_id = Some(resume_id);
            event.queued_message_id = Some(&queued.id);
            event.job_id = Some(job_id);
            event.run_id = Some(&run_id);
            event.session_id = Some(&session_id);
            event.turn_id = Some(&turn_id);
            event.bytes = Some(queued.content.len());
            event.emit();
            claimed_messages.persisted(&queued.id);
        }
        let _ = orch.services.emitter.emit(
            "db-change",
            serde_json::json!({"table": "queued_messages", "action": "update"}),
        );
    }
    let store_default_user_event = !suppress_user_event && !trigger.message.is_empty();
    if store_default_user_event {
        let display_message = match (replacement.is_some(), own_message) {
            (true, Some(own)) => own.text.to_string(),
            _ => trigger.message.clone(),
        };
        // A synthesized continuation is stored under its own namespaced type so
        // no surface can render it as something the operator said (CAIRN-3175).
        let carried_thread_message = prompt_resume
            .as_ref()
            .and_then(|context| context.carried_thread_message_id.as_deref())
            .filter(|_| !trigger.synthetic && replacement.is_none());
        if let Some(message_id) = carried_thread_message {
            snapshots::store_thread_input_event_with_turn(
                orch,
                &run_id,
                &session_id,
                &display_message,
                now,
                Some(&turn_id),
                message_id,
            )?;
        } else {
            let store = if trigger.synthetic {
                store_continuation_event_with_turn
            } else {
                store_user_event_with_turn
            };
            store(
                orch,
                &run_id,
                &session_id,
                &display_message,
                now,
                Some(&turn_id),
            )?;
        }
        if !trigger.synthetic {
            let mut event = crate::resume_timing::ResumeTimingEvent::new("user_message_persisted")
                .elapsed(resume_started);
            event.resume_id = Some(resume_id);
            event.job_id = Some(job_id);
            event.run_id = Some(&run_id);
            event.session_id = Some(&session_id);
            event.turn_id = Some(&turn_id);
            event.emit();
        }
    }

    // ---- Warm process or new session ------------------------------------
    let started = if is_process_reuse {
        // Establish the turn FULLY before waking the agent (CAIRN-2123). A warm
        // agent commonly fires a tool call the instant it resumes; if the wake
        // (`send_user_message`) preceded turn establishment, that call could
        // land in the `Busy`-without-turn window and capture a NULL turn for any
        // worktree-fence crossing it raised — durably parking the run with no
        // way to resume it. Ordering occupancy (`transition_to_active` then
        // `ServingTurn` via `begin_turn`) and the persisted DB turn
        // (`start_turn` writes `jobs.current_turn_id`) ahead of the wake closes
        // that window: a tool call produced on resume always observes
        // `ServingTurn(turn)`, never `Busy`.
        if let Some(successor_id) = preclaimed_successor_turn_id.as_deref() {
            pending_launch_turn.arm_preclaimed_unwind(
                successor_id,
                prompt_resume
                    .as_ref()
                    .and_then(|context| context.unwind_preclaimed_start_as.as_ref()),
            );
        }

        let process_identity = reused_process_identity
            .as_ref()
            .ok_or_else(|| format!("warm process {run_id} disappeared before turn attachment"))?;
        if retry_turn_prestarted {
            super::turns::anchor_review_turn(orch, &owning_db, &turn_id)?;
        } else {
            start_turn(orch, &turn_id, &run_id)?;
        }
        pending_launch_turn.run_id = Some(
            orch.process_state
                .begin_turn_if_identity(process_identity, &turn_id)
                .ok_or_else(|| {
                    format!(
                        "warm process {run_id} disappeared or was replaced during turn attachment"
                    )
                })?,
        );

        // Run stays Live — no durable status change for warm reuse.
        let warm_prompt_started = std::time::Instant::now();
        let message_text = prompt.clone();
        let image_project_id = project_id.clone();
        let image_project_key = run_db({
            let db = owning_db.clone();
            let project_id = project_id.clone();
            async move {
                db.query_opt_text("SELECT key FROM projects WHERE id = ?1", (project_id,))
                    .await
                    .map_err(|error| error.to_string())?
                    .ok_or_else(|| "resume project authority is unavailable".to_string())
            }
        })?;
        let resolved = cairn_core_base::storage::run_db_blocking(move || async move {
            crate::agent_process::stdin::resolve_stable_images(
                &orch.db,
                &image_project_id,
                &image_project_key,
                message_text,
            )
            .await
        })?;
        resolved.record_note(orch, &run_id, Some(&session_id), Some(&turn_id));
        let message_content = resolved.content;
        let mut prompt_event = crate::resume_timing::ResumeTimingEvent::new("warm_prompt_resolved");
        prompt_event.step_us = Some(warm_prompt_started.elapsed().as_micros());
        prompt_event.resume_id = Some(resume_id);
        prompt_event.job_id = Some(job_id);
        prompt_event.run_id = Some(&run_id);
        prompt_event.session_id = Some(&session_id);
        prompt_event.turn_id = Some(&turn_id);
        prompt_event.bytes = Some(message_content.text.len());
        prompt_event.emit();
        let stdin_started = std::time::Instant::now();
        // The message reaches the agent exactly as written, whatever the goal's
        // state: it runs its own turn either way. Whether the goal continues
        // past that turn is the operator's intent, which no delivery changes.
        // A pause the delivery may lift is lifted only once the message's turn
        // has started: Codex starts a goal turn when a goal turns active on an
        // idle thread, and that turn would take the message as a steer.
        let reactivation = prompt_resume
            .as_ref()
            .and_then(|context| context.goal_reactivation.clone())
            .or_else(|| {
                drained_pushes.iter().find_map(|push| {
                    crate::orchestrator::attention_push::operator_message_id_from_key(&push.key)
                        .map(GoalReactivation::operator_message)
                })
            });
        let goal_intent = super::goal_intent_for_job(orch, job_id)?;
        let leave_goal_untouched = prompt_resume
            .as_ref()
            .is_some_and(|context| context.leave_goal_untouched);
        let author = continuation_author(
            continuation_origin(has_operator_queued, prompt_resume.as_ref(), &drained_pushes),
            (!trigger.synthetic).then_some(trigger.message.as_str()),
        );
        if leave_goal_untouched {
            let delivered = crate::backends::stdin::send_user_message(
                &orch.process_state,
                &run_id,
                &message_content,
                &session_id,
                None,
                author,
            );
            pending_launch_turn.check_delivery(&session_id, author, delivered)?;
        } else {
            // The message is live in Codex once this returns, so recording
            // what happened to the goal must not fail the launch: unwinding
            // would cancel a turn the provider already accepted.
            let delivered = crate::backends::stdin::send_user_message_reactivating_goal(
                &orch.process_state,
                &run_id,
                &message_content,
                &session_id,
                author,
                reactivation.as_ref(),
                job_runnable,
                goal_intent,
            );
            let recorded =
                match pending_launch_turn.check_delivery(&session_id, author, delivered)? {
                    crate::backends::stdin::GoalReactivationResult::Lifted { kind, id } => {
                        crate::messages::transcript::insert_goal_reactivated_sync(
                            orch,
                            &run_id,
                            &session_id,
                            &turn_id,
                            kind,
                            id.as_deref().unwrap_or(resume_id),
                        )
                    }
                    crate::backends::stdin::GoalReactivationResult::StillPaused { cause } => {
                        match reactivation.as_ref() {
                            Some(trigger) => {
                                crate::messages::transcript::insert_goal_release_refused_sync(
                                    orch,
                                    &run_id,
                                    &session_id,
                                    &turn_id,
                                    trigger,
                                    &cause,
                                )
                            }
                            None => Ok(()),
                        }
                    }
                    crate::backends::stdin::GoalReactivationResult::Active
                    | crate::backends::stdin::GoalReactivationResult::ActivationFailed => Ok(()),
                };
            if let Err(error) = recorded {
                tracing::warn!(
                    %error,
                    run_id = %run_id,
                    turn_id = %turn_id,
                    "could not record the delivered turn's goal outcome"
                );
            }
        }
        crate::backends::rewind_checkpoint::bind_delivered_turn(
            &owning_db,
            &run_id,
            Some(&turn_id),
            crate::backends::stdin::delivery_receipt(&orch.process_state, &run_id),
        );
        pending_launch_turn.adopted();
        let mut stdin_event = crate::resume_timing::ResumeTimingEvent::new("warm_stdin_written");
        stdin_event.step_us = Some(stdin_started.elapsed().as_micros());
        stdin_event.resume_id = Some(resume_id);
        stdin_event.job_id = Some(job_id);
        stdin_event.run_id = Some(&run_id);
        stdin_event.session_id = Some(&session_id);
        stdin_event.turn_id = Some(&turn_id);
        stdin_event.bytes = Some(message_content.text.len());
        stdin_event.emit();
        // The warm agent now holds the prompt these pushes rode in on.
        stamped_pushes.delivered();
        super::stale_plan::confirm_delivered(orch, &turn_id, &run_id);
        true
    } else {
        // Durable admission is now the launch owner. It may remain queued, and
        // promotion reacquires this same lock before its final state recheck.
        drop(pending_launch_turn.launch_guard.take());
        let started = super::start_prepared_job_session(
            orch,
            PreparedJob {
                launch_branch: None,
                resume_json: {
                    let mut held = HeldContinuation::capture(
                        message,
                        prompt_resume.as_ref(),
                        &continuation_intent,
                        cause,
                    );
                    held.preclaimed_retry_turn_id = None;
                    held.preclaimed_successor_turn_id = None;
                    Some(serde_json::to_string(&held).map_err(|e| e.to_string())?)
                },
                job_id: job_id.to_string(),
                project_id: project_id.clone(),
                run_id: run_id.clone(),
                session_id: session_id.clone(),
                session_start,
                prompt,
                job_model,
                agent_config,
                artifact_schema_info,
                execution_id: job.execution_id.clone(),
                turn_id: turn_id.clone(),
                start_reason: TurnStartReason::FollowUp,
                origin: continuation_origin(
                    has_operator_queued,
                    prompt_resume.as_ref(),
                    &drained_pushes,
                ),
                launch_claim: None,
            },
            identity_override,
        )?;
        // Durable admission now owns the exact prompt and turn, including the
        // attention delivery stamped for it. Returning while queued must not
        // roll any of them back: the stamp keeps a concurrent resume from
        // draining the same pushes twice, and promotion establishes the turn
        // once the process exists. This guard hands its delivery to admission,
        // which returns it at every exit that ends the launch without a process
        // (`ordinary_admission::return_undelivered_attention`).
        stamped_pushes.delivered();
        pending_launch_turn.adopted();
        started
    };

    // ---- Return run -----------------------------------------------------
    let run = run_db(load_run(
        owning_db.clone(),
        run_id.clone(),
        "Run not found after creation",
    ))?;
    Ok(ContinuationLaunch {
        run,
        turn_id,
        started,
    })
}

/// An attention delivery written by a launch that has not yet reached a process,
/// reverted if it never does.
///
/// The carrying event and its stamps have to precede the spawn — the pushes ride
/// in the prompt the spawn carries — so every launch opens a window in which a
/// delivery is durably recorded and no agent has received it. Held across that
/// window, this guard closes it: dropped still armed, by any `?` between the
/// stamp and the spawn, it reverts the delivery so the next resume redelivers.
/// Without it a refused launch spends the wake silently, and the node that was
/// owed it simply never wakes.
///
/// A guard rather than an error branch because the window is long and every step
/// in it can fail; `Drop` covers each one without asking a future edit to
/// remember.
///
/// A cold launch disarms it once durable admission holds the launch, because the
/// window outlives this call there. From then on admission owns the delivery and
/// returns it by turn at every exit that ends the launch without a process
/// (`ordinary_admission::return_undelivered_attention`).
struct UndeliveredPushes {
    db: Arc<LocalDb>,
    carrying_event_id: Option<String>,
}

impl UndeliveredPushes {
    /// A process now holds the prompt this delivery was written for.
    fn delivered(&mut self) {
        self.carrying_event_id = None;
    }
}

impl Drop for UndeliveredPushes {
    fn drop(&mut self) {
        let Some(event_id) = self.carrying_event_id.take() else {
            return;
        };
        let db = self.db.clone();
        match cairn_core_base::storage::run_db_blocking(move || async move {
            crate::orchestrator::attention_push::revert_delivery(&db, &event_id)
                .await
                .map_err(|error| error.to_string())
        }) {
            Ok(restored) => log::warn!(
                "launch failed after recording an attention delivery; reverted it and returned {restored} push(es) to the pending queue for redelivery"
            ),
            // Nothing else will clear these rows, so say plainly that a wake was
            // lost rather than leaving it to be inferred from silence.
            Err(error) => log::error!(
                "launch failed after recording an attention delivery, and reverting it failed ({error}); those wakes will not be redelivered"
            ),
        }
    }
}

/// Told to an agent whose last turn a host restart cut off mid-flight. The
/// restart killed the process between a tool call and its result, so the agent
/// cannot know from its transcript whether that call took effect.
pub(crate) const HOST_RESTART_RESUME_NOTE: &str = "Cairn restarted while your previous turn was in progress, and that turn was interrupted. Any tool call that was in flight when it stopped has an unknown outcome: it may or may not have taken effect. Any 'the user doesn't want to proceed' or 'interrupted by user' text in that call came from the restart, not from the user. Check the worktree, and whatever your last calls touched, before re-running anything. Then continue your work.";

/// Told to an agent whose last turn lost its agent process while tool calls
/// were in flight, above the list of what each of those calls did.
pub(crate) const PROCESS_LOST_RESUME_NOTE: &str = "The agent process serving your previous turn ended while some of its tool calls were in flight, so their results never reached you. Cairn has answered each of them below with what is known about its effect, and that list is authoritative: do not re-send a call it says took effect. Then continue your work.";

/// Told to an agent whose last turn ended while some of its own calls were
/// still open, above the list of what became of each.
pub(crate) const TURN_ENDED_RESUME_NOTE: &str = "Your previous turn ended while some of its tool calls were still open, so their results never reached you. Cairn has answered each of them below. A wait or batch it kept reports to you as a notice when it finishes, so do not issue it again.";

/// Told to an agent whose queued turn a host restart cancelled before it
/// started, whether the turn was runless (`orphaned_pending`) or bound to a
/// stale run that never began it (`host_restart` with no `started_at`). Nothing
/// from that turn ran, so there is no outcome to doubt.
pub(crate) const ORPHANED_PENDING_RESUME_NOTE: &str = "Cairn restarted before your queued turn started, so nothing from it ran. Continue from where you were.";

/// The restart notice owed to the next launch of `job_id`, read from the end
/// reason of the job's latest work turn, and from whether that turn ever started. A turn a refused launch cancelled never
/// ran, so it does not hide the restart that preceded it: an agent whose boot resume was refused still learns about the
/// restart on whichever launch next reaches it. Callers read this before
/// minting the launch's own turn.
///
/// A turn the restart cut off mid-flight also names each call the restart
/// settlement answered, with the settlement's own text: this prompt is the one
/// channel that reaches the model on a native resume. A turn with none keeps the
/// generic note, which does not claim nothing was in flight, because the
/// transcript may never have recorded a call the process had dispatched.
///
/// The note frames a prompt and never gates one, so a failed read is logged and
/// reads as no note.
fn restart_resume_note(owning_db: &Arc<LocalDb>, job_id: &str) -> Option<String> {
    let head = restart_head_turn(owning_db, job_id).unwrap_or_else(|error| {
        log::warn!("Could not capture restart notice target: {error}");
        None
    });
    restart_resume_note_for_turn(
        owning_db,
        job_id,
        restart_note_turn_id(owning_db, job_id, head.as_ref()),
    )
}

/// The job's canonical head turn (its own head pointer), the authority a
/// restart hint is checked against. Never inferred from turn timestamps or
/// session-local sequences, which tie across a session rotation.
fn restart_head_turn(
    owning_db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<Option<crate::models::Turn>, String> {
    let db = owning_db.clone();
    let job_id = job_id.to_string();
    run_db(async move {
        cairn_core_base::jobs::queries::get_head_turn_for_job(&db, &job_id)
            .await
            .map_err(|error| error.to_string())
    })
}

/// How many launches refused before they ran the restart notice looks past.
const RESTART_NOTE_REFUSED_LINKS: usize = 16;

/// The turn a restart notice describes: `head`, or, while that is a launch
/// the funnel refused before it ran, its explicit predecessor, at most
/// [`RESTART_NOTE_REFUSED_LINKS`] back. It only frames the prompt and never
/// authorizes anything, so a failed read or a longer chain omits the note.
fn restart_note_turn_id(
    owning_db: &Arc<LocalDb>,
    job_id: &str,
    head: Option<&crate::models::Turn>,
) -> Option<String> {
    let refused = |reason: &Option<String>| reason.as_deref() == Some("launch_refused");
    let head = head?;
    if !refused(&head.end_reason.as_ref().map(ToString::to_string)) {
        return Some(head.id.clone());
    }
    let mut predecessor = head.predecessor_id.clone();
    for _ in 0..RESTART_NOTE_REFUSED_LINKS {
        let turn_id = predecessor?;
        let db = owning_db.clone();
        let (job, turn) = (job_id.to_string(), turn_id.clone());
        let row = run_db(async move {
            db.query_opt(
                "SELECT end_reason, predecessor_id FROM turns WHERE id = ?1 AND job_id = ?2",
                (turn, job),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .map_err(|error| error.to_string())
        });
        match row {
            Ok(Some((reason, _))) if !refused(&reason) => return Some(turn_id),
            Ok(Some((_, next))) => predecessor = next,
            Ok(None) => return None,
            Err(error) => {
                log::warn!("Could not read the turn a restart notice describes: {error}");
                return None;
            }
        }
    }
    None
}

fn restart_resume_note_for_turn(
    owning_db: &Arc<LocalDb>,
    job_id: &str,
    turn_id: Option<String>,
) -> Option<String> {
    let turn_id = turn_id?;
    let db = owning_db.clone();
    let job_id_owned = job_id.to_string();
    let latest = run_db(async move {
        db.query_opt(
            "SELECT COALESCE(end_reason, ''), started_at IS NOT NULL, id, run_id FROM turns
              WHERE job_id = ?1 AND id = ?2",
            (job_id_owned, turn_id),
            |row| {
                Ok((
                    row.text(0)?,
                    row.i64(1)? != 0,
                    row.text(2)?,
                    row.opt_text(3)?,
                ))
            },
        )
        .await
        .map_err(|error| error.to_string())
    });
    let host_restart = crate::models::TurnEndReason::HostRestart.to_string();
    let orphaned = crate::models::TurnEndReason::OrphanedPending.to_string();
    let calls_note = |run_id: String, turn_id: String, reasons: &'static [&'static str]| {
        let db = owning_db.clone();
        run_db(async move {
            crate::orchestrator::lifecycle::lost_calls_note(&db, &run_id, &turn_id, reasons)
                .await
                .map_err(|error| error.to_string())
        })
        .unwrap_or_else(|error| {
            log::warn!("Could not read the calls a settlement answered: {error}");
            None
        })
    };
    match latest {
        Ok(Some((reason, true, turn_id, run_id))) if reason == host_restart => {
            let calls = run_id.and_then(|run_id| {
                calls_note(
                    run_id,
                    turn_id,
                    &[crate::orchestrator::lifecycle::HOST_RESTART_REASON],
                )
            });
            Some(match calls {
                Some(calls) => format!("{HOST_RESTART_RESUME_NOTE}\n\n{calls}"),
                None => HOST_RESTART_RESUME_NOTE.to_string(),
            })
        }
        Ok(Some((reason, _, _, _))) if reason == host_restart || reason == orphaned => {
            Some(ORPHANED_PENDING_RESUME_NOTE.to_string())
        }
        Ok(Some((reason, true, turn_id, Some(run_id)))) => {
            use crate::orchestrator::lifecycle::{
                PROCESS_LOST_REASON, USER_STOP_AFTER_WRITE_EFFECT_REASON, USER_STOP_REASON,
            };
            // Stop may have answered some or all calls before a process-loss
            // claim won the turn. Native resume still needs those answers.
            // An ordinary warm Stop is not evidence that the process ended.
            let reasons: &'static [&'static str] = if reason == "user_stop" {
                &[PROCESS_LOST_REASON]
            } else {
                &[
                    PROCESS_LOST_REASON,
                    USER_STOP_REASON,
                    USER_STOP_AFTER_WRITE_EFFECT_REASON,
                ]
            };
            calls_note(run_id.clone(), turn_id.clone(), reasons)
                .map(|calls| format!("{PROCESS_LOST_RESUME_NOTE}\n\n{calls}"))
                .or_else(|| {
                    calls_note(
                        run_id,
                        turn_id,
                        &[crate::orchestrator::lifecycle::TURN_ENDED_REASON],
                    )
                    .map(|calls| format!("{TURN_ENDED_RESUME_NOTE}\n\n{calls}"))
                })
        }
        Ok(_) => None,
        Err(error) => {
            log::warn!(
                "Could not read the latest turn of job {} for a restart notice: {error}",
                &job_id[..job_id.len().min(8)]
            );
            None
        }
    }
}

fn artifact_handoff_resume_note(
    owning_db: Arc<LocalDb>,
    job_id: &str,
) -> Result<Option<String>, String> {
    let job_id = job_id.to_string();
    run_db(async move {
        owning_db
            .query_opt(
                "SELECT a.output_name, a.artifact_type, a.version, a.confirmed
                   FROM jobs j
                   JOIN turns t ON t.id = j.current_turn_id
                   JOIN artifacts a ON a.job_id = j.id
                  WHERE j.id = ?1 AND t.end_reason = 'artifact_handoff'
                  ORDER BY a.created_at DESC, a.rowid DESC
                  LIMIT 1",
                (job_id,),
                |row| {
                    Ok((
                        row.opt_text(0)?,
                        row.text(1)?,
                        row.i64(2)? as i32,
                        row.i64(3)? != 0,
                    ))
                },
            )
            .await
            .map_err(|error| format!("Failed to resolve artifact handoff resume note: {error}"))
            .map(|artifact| {
                artifact.map(|(output_name, artifact_type, version, confirmed)| {
                    let name = output_name.unwrap_or(artifact_type);
                    let state = if confirmed {
                        "applied successfully"
                    } else {
                        "applied successfully and is awaiting user confirmation"
                    };
                    format!(
                        "Resuming after an artifact handoff. Your previous turn ended because you wrote your terminal output artifact (cairn:~/{name}, version {version}) — the write was {state} and the session paused for review. Any interruption notice in the prior transcript was Cairn ending the turn at that boundary, not a user abort. The message that resumes you follows."
                    )
                })
            })
    })
}

/// A message handed to a resume: the text the agent reads, and the part of it
/// someone wrote (the operator, a person, or a peer agent), whose citations
/// the resume's references block resolves. Cairn's own reports (a permission
/// answer, a wait's result, a task's completion) cite addresses as pointers
/// and contribute nothing to resolve. The caller that builds the message names
/// which it is; it is never read back from the text.
#[derive(Debug, Clone, Copy)]
pub struct ResumeMessage<'a> {
    text: &'a str,
    cites: &'a str,
}

impl<'a> ResumeMessage<'a> {
    pub fn authored(text: &'a str) -> Self {
        Self { text, cites: text }
    }

    pub fn cairn(text: &'a str) -> Self {
        Self { text, cites: "" }
    }
}

/// Two messages joined into one resume, as owned `(text, cites)`: the texts
/// read in order, and each keeps only its own authored part for resolution.
fn join_resume_messages(first: ResumeMessage<'_>, second: ResumeMessage<'_>) -> (String, String) {
    let cites = [first.cites, second.cites]
        .into_iter()
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    (format!("{}\n\n{}", first.text, second.text), cites)
}

/// The immediate message a resume leads with, and whether Cairn wrote it.
pub struct ResumeTrigger {
    /// Text that becomes the resume prompt's immediate message. Empty when the
    /// content is carried entirely by queued follow-ups or attention pushes,
    /// which are assembled (and stored) as their own blocks.
    message: String,
    /// True when no operator content reached this resume at all, so `message` is
    /// [`SYNTHETIC_CONTINUATION_PROMPT`] — Cairn's own text. Every attribution
    /// decision downstream keys off this flag.
    synthetic: bool,
    /// The part of `message` someone wrote; empty for Cairn's own text.
    cites: String,
}

/// Who a continuation launch serves, read from the typed records of what it
/// carries, never from delivery urgency (a peer may send `interrupt`, and an
/// operator's Enter is `queue`). It serves an operator when it claimed a
/// operator-kind `queued_messages` row (question resolutions carry their own
/// authorship and never count as operator chat), when its resume context carries an operator goal
/// reactivation (an explicit resume), or when it drained a direct push keyed
/// with the operator-message marker (an operator's thread message, routed as a
/// `WakeSource::User` wake). Peer messages, wakes, owned-wait resolutions,
/// retries and watchdog recovery are background work.
fn continuation_origin(
    claimed_queued_messages: bool,
    prompt_resume: Option<&ResumeContext>,
    drained_pushes: &[crate::orchestrator::attention_push::Push],
) -> cairn_core_base::storage::LaunchOrigin {
    let operator = claimed_queued_messages
        || prompt_resume.is_some_and(|context| {
            matches!(
                context.goal_reactivation,
                Some(GoalReactivation::Operator { .. })
            )
        })
        || drained_pushes.iter().any(|push| {
            crate::orchestrator::attention_push::operator_message_id_from_key(&push.key).is_some()
        });
    if operator {
        cairn_core_base::storage::LaunchOrigin::Operator
    } else {
        cairn_core_base::storage::LaunchOrigin::Background
    }
}

/// Whose words a continuation's prompt speaks for. The prompt goes to the
/// session as one message even when it mixes the operator's text with peer
/// messages and Cairn's notices: the Claude CLI runs every stdin line as a
/// turn of its own, so splitting it by author would split the turn. It is the
/// operator's when the continuation serves the operator, by its origin or by
/// an immediate operator message, and Cairn's otherwise, so a resume woken
/// only by peers, notices or pushes never reaches the model as the operator.
fn continuation_author(
    origin: cairn_core_base::storage::LaunchOrigin,
    operator_message: Option<&str>,
) -> cairn_models::interface::session::InputAuthor {
    use cairn_models::interface::session::InputAuthor;
    if origin == cairn_core_base::storage::LaunchOrigin::Operator
        || operator_message.is_some_and(|message| !message.trim().is_empty())
    {
        InputAuthor::Operator
    } else {
        InputAuthor::Cairn
    }
}

/// Whose words a prepared launch's prompt speaks for, whichever process ends
/// up taking it: a cold one through `open_turn`, or a warm one that overtook
/// the queued launch. A continuation keeps the answer [`continuation_author`]
/// gives a warm resume, read back from the continuation it holds, so a cold
/// start woken only by peers or notices is not delivered as the operator. A
/// launch holding no continuation is an initial start, whose prompt is the
/// work it was given.
pub(super) fn prepared_launch_author(
    origin: cairn_core_base::storage::LaunchOrigin,
    resume_json: Option<&str>,
) -> cairn_models::interface::session::InputAuthor {
    match resume_json {
        None => cairn_models::interface::session::InputAuthor::Operator,
        Some(_) => {
            continuation_author(origin, HeldContinuation::message_of(resume_json).as_deref())
        }
    }
}

#[cfg(test)]
mod continuation_author_tests {
    use super::{continuation_author, HeldContinuation};
    use cairn_core_base::storage::LaunchOrigin;
    use cairn_models::interface::session::InputAuthor;

    #[test]
    fn a_continuation_speaks_for_the_operator_only_when_it_serves_one() {
        assert_eq!(
            continuation_author(LaunchOrigin::Operator, None),
            InputAuthor::Operator
        );
        assert_eq!(
            continuation_author(LaunchOrigin::Background, Some("please rebase")),
            InputAuthor::Operator
        );
        assert_eq!(
            continuation_author(LaunchOrigin::Background, Some("  ")),
            InputAuthor::Cairn
        );
        assert_eq!(
            continuation_author(LaunchOrigin::Background, None),
            InputAuthor::Cairn
        );
    }

    #[test]
    fn a_prepared_launch_keeps_its_held_operator_message() {
        assert_eq!(
            HeldContinuation::message_of(Some(
                r#"{"cause":"addressed","operator_goal":null,"message":"rebase now","suppress_user_event":false,"suppress_self_suspend_note":false,"preclaimed_retry_turn_id":null,"preclaimed_successor_turn_id":null,"answers_open_tool_call":false,"goal_owner":null,"force_digest_reseed":false,"reseed_reason":null,"supersede_pending_retry":false}"#
            ))
            .as_deref(),
            Some("rebase now")
        );
        assert_eq!(HeldContinuation::message_of(None), None);
        assert_eq!(HeldContinuation::message_of(Some("not json")), None);
    }
}

/// Decide what a resume leads with, given the caller's message and whether the
/// claims for this wake swept up queued follow-ups or attention pushes.
///
/// A blank message is no message: it reaches this seam only from a caller with
/// nothing to say, and treating it as operator content would store an empty
/// "You" block.
/// The words a resume's references block resolves: the operator's queued notes
/// and an authored immediate message. Cairn's own notices and its synthesized
/// continuation cite addresses as pointers, not as material to quote, so they
/// are left out.
fn authored_resume_text(
    queued: &[crate::messages::queued::QueuedMessage],
    trigger: &ResumeTrigger,
) -> String {
    queued
        .iter()
        .filter(|queued| queued.is_operator_message())
        .map(|queued| queued.content.as_str())
        .chain((!trigger.cites.is_empty()).then_some(trigger.cites.as_str()))
        .collect::<Vec<_>>()
        .join("\n\n")
}

pub fn resolve_resume_trigger(
    message: Option<ResumeMessage<'_>>,
    has_queued: bool,
    has_pushes: bool,
) -> ResumeTrigger {
    match message.filter(|message| !message.text.trim().is_empty()) {
        Some(message) => ResumeTrigger {
            message: message.text.to_string(),
            synthetic: false,
            cites: message.cites.to_string(),
        },
        None if has_queued || has_pushes => ResumeTrigger {
            message: String::new(),
            synthetic: false,
            cites: String::new(),
        },
        None => ResumeTrigger {
            message: SYNTHETIC_CONTINUATION_PROMPT.to_string(),
            synthetic: true,
            cites: String::new(),
        },
    }
}

/// Prompt for a resume that carries no operator content at all.
///
/// Cairn resumes a job on its own for reasons the operator never authored — an
/// automatic retry, a flush that found nothing pending, a suspension whose
/// result arrives without a message. The wake still needs prompt text, so Cairn
/// writes it. The previous text ("Continue where you left off.") read as a terse
/// operator instruction, and agents obeyed it as one, planning around a
/// directive nobody gave (CAIRN-3175). This text names itself as substrate
/// instead: it says what happened, denies operator intent explicitly, and gives
/// the safe default for a turn that was already finished.
///
/// Sibling to [`RESUME_AFTER_SELF_SUSPEND_NOTE`], which corrects the adjacent
/// misattribution (CAIRN-3162): that note rebuts a *suspension* the CLI rendered
/// as a user rejection, while this text is the *prompt* for a resume nobody
/// asked for. A self-suspend resume with no message carries both.
pub const SYNTHETIC_CONTINUATION_PROMPT: &str = "Automatic resume: Cairn restarted this turn after the previous one ended without completing. No message accompanies it — nobody asked you to continue, and there is no new instruction here. Pick your own work back up from where it stopped; if it was already finished, close the turn with a short status rather than starting something new.";

/// Short note that leads the forwarded prompt on a durable self-suspend resume.
///
/// On the slow (>45s) path the awaited result is delivered as the suspended tool
/// call's synthetic `tool_result`, so to the resumed agent that call looks
/// interrupted mid-execution and then returns — a deliberate pause that reads
/// like a glitch. Naming it as an intentional suspend up front removes that
/// tension (CAIRN-2173).
const RESUME_AFTER_SELF_SUSPEND_NOTE: &str = "Resuming after an intentional self-suspend. Your run paused itself to wait on work it had already started — delegated work (a sub-agent task or a user question), an explicit wait, or one or more long-running command batches — and resumed now that the work finished. Cairn, not the user, parked those tool calls on purpose. If the CLI described any of them as rejected or interrupted by the user, that wording was a transport artifact; the real results follow, labeled by call when there is more than one.";

fn prepend_resume_stamp(
    prompt: String,
    clock: &crate::clock::HostClock,
    now: chrono::DateTime<chrono::Utc>,
    previous_turn_end: Option<i64>,
) -> String {
    format!(
        "{}\n\n{}",
        clock.resume_prefix(now, previous_turn_end),
        prompt
    )
}

pub fn previous_turn_end_for_resume(
    db: Arc<LocalDb>,
    turn_id: &str,
) -> Result<Option<i64>, String> {
    let turn_id = turn_id.to_string();
    run_db(async move {
        db.read(|conn| {
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT predecessor.ended_at
                           FROM turns current
                           LEFT JOIN turns predecessor ON predecessor.id = current.predecessor_id
                          WHERE current.id = ?1
                          LIMIT 1",
                        (turn_id.as_str(),),
                    )
                    .await?;
                match rows.next().await? {
                    Some(row) => row.opt_i64(0),
                    None => Ok(None),
                }
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
}

/// Assemble a resume prompt so notes that accumulated before this wake lead and
/// the immediate resume message follows them.
///
/// A `resume_note` (the self-suspend frame) leads everything when present.
/// Queued user follow-ups — including `passive` "quiet" notes that rode along
/// without waking the agent — were authored before the message that triggers
/// this resume, so they precede `base_prompt`. A quiet note "A" sent before a
/// waking message "B" is therefore delivered as "A\n\nB", matching the order the
/// user sent them rather than reversing it. Side-channel notices and resolved
/// attention pushes keep their established position after the immediate
/// message. Falls back to the generic continue placeholder when every part is
/// empty.
pub fn assemble_resume_prompt(
    resume_note: Option<&str>,
    queued_block: Option<String>,
    base_prompt: &str,
    side_channel_block: Option<String>,
    push_prompt: Option<&str>,
) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(note) = resume_note {
        if !note.is_empty() {
            parts.push(note.to_string());
        }
    }
    if let Some(q) = queued_block {
        if !q.is_empty() {
            parts.push(q);
        }
    }
    if !base_prompt.is_empty() {
        parts.push(base_prompt.to_string());
    }
    if let Some(s) = side_channel_block {
        if !s.is_empty() {
            parts.push(s);
        }
    }
    if let Some(p) = push_prompt {
        if !p.is_empty() {
            parts.push(p.to_string());
        }
    }
    if parts.is_empty() {
        SYNTHETIC_CONTINUATION_PROMPT.to_string()
    } else {
        parts.join("\n\n")
    }
}

// ============================================================================
// Session replacement
// ============================================================================
//
// The policy itself — which continuations may replace a conversation, and how a
// cold prefix is priced — is `cairn_models::continuation`, whose module doc states
// it. What lives here is Cairn's orchestration around it: composing seeds from
// stored transcripts, rotating sessions, and recording the boundary.

/// Header that leads a compacted THREAD seed, framing the three sections that
/// follow. A thread is never finished, so the framing points at what keeps it
/// cheap rather than apologizing for a reconstruction: the intent and journal
/// are the only part of this context nothing can regenerate.
pub const THREAD_SEED_HEADER: &str = "This thread's session was rebuilt so it stays cheap to run indefinitely. Below: your intent and journal, the tenets you proposed, a table of contents for history that has been compacted away, and the most recent turns verbatim. Every compacted chapter names what it was and where to read it in full — read one only when it bears on what you are doing now, because re-reading costs more than it saves unless the range is genuinely load-bearing. Re-read any file whose content still matters. Keep `cairn:~/db/intent/1` current and journal what you decide, learn and watch in `cairn:~/db/journal`: they are the only things here that cannot be rebuilt from the transcript.";

/// Header that leads a non-thread node's seed, framing the three sections that
/// follow.
const RESEED_SEED_HEADER: &str = "Your underlying agent session was rebuilt, so your prior context is reconstructed below rather than carried whole: pointers to your working documents, a table of contents of earlier turns with the address that reads each in full, and your most recent turns verbatim (tool-result bodies elided). Re-read your working documents (todos/plan/board) for the current plan state before acting, re-read any file whose content still matters, and read an earlier range only when it bears on what you are doing now.";

/// What a cold native resume makes the provider recreate, in bytes.
///
/// The one denominator both rebuild paths price against, so "what does native
/// resume send" has a single answer rather than two that can drift. `Ok(None)`
/// when the job's transcript was read and holds nothing to measure; `Err` when
/// it could not be read. Either keeps the caller on native resume rather than
/// rebuilding against a number it does not have, but only the second is a
/// failure worth reporting.
fn verbatim_prefix_bytes(
    resources: &Arc<dyn crate::resource_support::port::ResourcePort>,
    owning_db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<Option<i64>, String> {
    run_db({
        let resources = resources.clone();
        let db = owning_db.clone();
        let job_id = job_id.to_string();
        async move { resources.reseed_verbatim_baseline_bytes(&db, &job_id).await }
    })
}

/// Why an automatic rebuild happened. Rendered by [`rebuild_cause_line`] under
/// the seed's header, so the rebuilt agent learns the rule from the instance of
/// it that just happened to it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum RebuildCause {
    /// No model request for `idle_secs`, which passed the provider's prompt-cache
    /// horizon, and resuming would have re-sent `prefix_bytes` uncached.
    Idle {
        idle_secs: Option<i64>,
        horizon_secs: Option<i64>,
        prefix_bytes: i64,
    },
    /// The launch authenticates as a different account than the last request
    /// ran on, so the prefix is uncached whatever the clock says.
    AccountChanged { prefix_bytes: i64 },
    /// The last request filled `used` of `window` tokens, at or past
    /// `threshold` of it.
    Window {
        used: i64,
        window: i64,
        threshold: f64,
    },
}

fn kib(bytes: i64) -> String {
    format!("{} KiB", ((bytes + 512) / 1024).max(1))
}

fn approx_tokens(tokens: i64) -> String {
    if tokens < 1000 {
        tokens.to_string()
    } else {
        format!("{}k", (tokens + 500) / 1000)
    }
}

/// The one line naming why THIS rebuild happened, what it replaced, and which
/// turns came through verbatim. `seed` is the seed as framed without this line;
/// the line itself is a rounding error against the sizes it reports.
fn rebuild_cause_line(cause: RebuildCause, seed: &str, verbatim: &VerbatimTurns) -> String {
    let resent = |prefix_bytes: i64| {
        format!(
            "resuming would have re-sent the whole {} conversation uncached; this seed is {}",
            kib(prefix_bytes),
            kib(seed.len() as i64)
        )
    };
    let why = match cause {
        RebuildCause::Idle {
            idle_secs,
            horizon_secs,
            prefix_bytes,
        } => {
            let horizon = horizon_secs.map_or(String::new(), |secs| {
                format!("{} ", crate::clock::format_elapsed(secs))
            });
            let idle = match idle_secs {
                Some(secs) => format!(
                    "no model request for {}",
                    crate::clock::format_elapsed(secs)
                ),
                None => "no model request".to_string(),
            };
            format!(
                "{idle}, past the provider's {horizon}prompt-cache horizon, so {}",
                resent(prefix_bytes)
            )
        }
        RebuildCause::AccountChanged { prefix_bytes } => format!(
            "this launch runs on a different provider account than the last request, and \
             the prompt cache does not cross accounts, so {}",
            resent(prefix_bytes)
        ),
        RebuildCause::Window {
            used,
            window,
            threshold,
        } => format!(
            "the last request filled {}% of the {}-token context window, past the {:.0}% \
             rebuild threshold, so the {}-token conversation was replaced by this seed of \
             about {} tokens",
            used * 100 / window.max(1),
            approx_tokens(window),
            threshold * 100.0,
            approx_tokens(used),
            approx_tokens(crate::resource_support::values::seed_tokens(seed) as i64),
        ),
    };
    let kept = if verbatim.total > 0 && verbatim.kept.len() == verbatim.total {
        format!("all {} turns", verbatim.total)
    } else {
        format!(
            "{}; earlier turns are summarized with addresses that read them in full",
            verbatim.describe()
        )
    };
    format!("Why this rebuild: {why}. Verbatim below: {kept}.")
}

#[cfg(test)]
mod rebuild_cause_tests {
    use super::{rebuild_cause_line, RebuildCause};
    use crate::resource_support::values::{seed_tokens, VerbatimTurns};

    #[test]
    fn an_idle_rebuild_names_the_horizon_the_sizes_and_the_verbatim_turns() {
        let seed = "x".repeat(38 * 1024);
        let line = rebuild_cause_line(
            RebuildCause::Idle {
                idle_secs: Some(2 * 3600 + 14 * 60),
                horizon_secs: Some(3600),
                prefix_bytes: 412 * 1024,
            },
            &seed,
            &VerbatimTurns {
                kept: vec![39, 40, 41],
                total: 42,
            },
        );
        assert_eq!(
            line,
            "Why this rebuild: no model request for 2h 14m, past the provider's 1h \
             prompt-cache horizon, so resuming would have re-sent the whole 412 KiB \
             conversation uncached; this seed is 38 KiB. Verbatim below: turns 40–42 of 42; \
             earlier turns are summarized with addresses that read them in full."
        );
    }

    #[test]
    fn a_window_rebuild_names_the_occupancy_the_threshold_and_the_verbatim_turns() {
        let seed = "a short seed";
        let line = rebuild_cause_line(
            RebuildCause::Window {
                used: 164_000,
                window: 200_000,
                threshold: 0.8,
            },
            seed,
            &VerbatimTurns {
                kept: vec![11, 40, 41],
                total: 42,
            },
        );
        assert_eq!(
            line,
            format!(
                "Why this rebuild: the last request filled 82% of the 200k-token context \
                 window, past the 80% rebuild threshold, so the 164k-token conversation was \
                 replaced by this seed of about {} tokens. Verbatim below: turns 12, 41–42 of \
                 42; earlier turns are summarized with addresses that read them in full.",
                seed_tokens(seed)
            )
        );
    }
}

/// What an automatic rebuild of a cold prefix names as its cause. The idle time
/// is measured from the last model request, the same reading the horizon is
/// measured from, so the line never reports less idle than the horizon it
/// claims was passed.
fn cold_rebuild_cause(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    session: &Session,
    cold_cause: Option<ColdCause>,
    prefix_bytes: i64,
) -> RebuildCause {
    if cold_cause == Some(ColdCause::AccountChanged) {
        return RebuildCause::AccountChanged { prefix_bytes };
    }
    let idle_secs = run_db(load_last_provider_request_for_session(
        owning_db.clone(),
        session.id.clone(),
    ))
    .ok()
    .flatten()
    .map(|last| orch.services.clock.now().saturating_sub(last.at));
    RebuildCause::Idle {
        idle_secs,
        horizon_secs: prompt_cache_horizon_secs(ResumeBackend::from_key(&session.backend)),
        prefix_bytes,
    }
}

/// The seed content delivered and stored on a non-thread reseed: the header,
/// the cause line when an automatic rebuild names one, then the composed body.
/// The trigger is appended separately at delivery and stored as its own
/// verbatim `user` event.
pub fn build_reseed_seed_content(composed: &str, cause_line: Option<&str>) -> String {
    match cause_line {
        Some(line) => format!("{RESEED_SEED_HEADER}\n\n{line}\n\n{composed}"),
        None => format!("{RESEED_SEED_HEADER}\n\n{composed}"),
    }
}

/// The seed content delivered and stored when a thread compacts. Same shape as
/// [`build_reseed_seed_content`] — header then body, trigger appended later —
/// so a compacted thread seed remains an ordinary `user:seed` everywhere
/// downstream.
fn build_thread_seed_content(
    composed: &str,
    idle_secs: Option<i64>,
    cause_line: Option<&str>,
) -> String {
    let mut framed = format!("{THREAD_SEED_HEADER}\n\n");
    if let Some(line) = cause_line {
        framed.push_str(line);
        framed.push_str("\n\n");
    }
    // A rebuilt session has no felt continuity with the one before it: every
    // relative reference in the turns below ("just now", "still running") was
    // written against a clock the resumed agent cannot see. Naming the gap once,
    // at the top, is what lets it read them correctly.
    if let Some(seconds) = idle_secs.filter(|seconds| *seconds >= 60) {
        framed.push_str(&format!(
            "Your last turn ended {} ago; everything below was written before that.\n\n",
            crate::clock::format_elapsed(seconds)
        ));
    }
    framed.push_str(composed);
    framed
}

/// Prepend the reseed seed to the trigger prompt when this resume reseeded;
/// identity otherwise. Keeps the seed-before-trigger ordering in one place.
pub fn apply_reseed_seed(prompt: String, reseed: Option<&ReseedOutcome>) -> String {
    match reseed {
        Some(outcome) => format!("{}\n\n{}", outcome.seed_content, prompt),
        None => prompt,
    }
}

/// A successful automatic rebuild: the fresh session that was rotated in, and
/// the seed (header + composed body) to deliver and store.
pub struct ReseedOutcome {
    pub new_session_id: String,
    pub seed_content: String,
}

/// How a continuation resolved, and what reading chose it.
///
/// The refusal is decided deep inside the attempt while the `native_resume`
/// boundary is built far outside it, so declining has to carry its reason back
/// rather than collapsing to a bare `None`. That is what keeps the boundary's
/// label and its detail set by the same branch that chose the operation.
/// What was read about this continuation before anything was composed.
///
/// The three travel together because they are one snapshot of the same moment:
/// how full the window is, how long the session has been quiet, and whether the
/// provider still holds its prefix. Passing them as one value is what keeps the
/// thread and digest attempts deciding from the same reading rather than each
/// taking its own.
#[derive(Debug, Clone, Copy)]
struct ContinuationReadings {
    /// The provider's own accounting of the last request, `(used, window)`.
    occupancy: Option<(i64, i64)>,
    /// How long since this session's last event of any kind. Cosmetic: it tells
    /// a rebuilt agent how much clock its verbatim turns were written before,
    /// and reaches no decision.
    idle_secs: Option<i64>,
    /// Whether the provider still holds this session's prefix.
    prefix_cache: PrefixCacheState,
    /// Why the prefix reads cold, when it does; named in the rebuilt seed.
    cold_cause: Option<ColdCause>,
}

pub enum ReseedDecision {
    /// A fresh session was rotated in; the caller spawns it and stores the seed.
    /// `Some` names a rebuild that cache economics chose; `None` is a
    /// window-pressure rebuild, which the clock had no part in and whose
    /// boundary payload stays exactly what it has always been.
    Rebuilt(ReseedOutcome, Option<CacheDecision>),
    /// The conversation continues natively. `Some` names a cold prefix that was
    /// priced and kept; `None` is the ordinary warm continuation, which records
    /// nothing new.
    NativeResume(Option<CacheDecision>),
}

/// Attempt the two automatic rebuilds an open session can undergo: the model's
/// window is running out and something has to be given up (CAIRN-2534,
/// CAIRN-4618), or the provider's prompt cache went cold and the bounded seed
/// costs materially less than recreating the whole prefix (CAIRN-4757).
///
/// Fails open in every direction. A composition error, a missing measurement, or
/// a failed rotation all return [`ReseedDecision::NativeResume`] with session
/// state exactly as a native resume would have left it, because rotation is the
/// last and only persisted mutation.
///
/// How long the session has been idle still reaches no viability decision. It
/// enters here twice, and both are economic or cosmetic: `prefix_cache` prices
/// the continuation, and `idle_secs` tells a rebuilt agent how much clock its
/// verbatim turns were written before.
///
/// The digest is rendered from the prior history *before* any rotation or new
/// event, so it can never contain itself.
/// The account this continuation's launch will authenticate as, resolved before
/// the cache reading so the reading prices the launch that actually happens.
///
/// Admission resolves the same identity later and would repin there; doing it
/// here first means admission finds an available pin and returns early, so
/// selection still runs once. A healthy pinned session is untouched: the
/// resolution returns at its pin without writing or selecting anything.
/// Resolution failure is logged and leaves the stored pin as the answer;
/// admission keeps its own refusal.
fn launch_account_for_continuation(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    project_id: &str,
    session: &Session,
    identity_overridden: bool,
) -> Option<String> {
    let provider =
        crate::credentials::RoutedProvider::for_backend(&session.backend.to_ascii_lowercase());
    let (Some(provider), false) = (provider, identity_overridden) else {
        return session.account_id.clone();
    };
    let resolved = crate::orchestrator::session::snapshot_account_override_for_job(orch, &job.id)
        .and_then(|snapshot_account| {
            crate::orchestrator::session::resolve_routed_session_identity(
                orch,
                provider,
                &session.id,
                Some(project_id),
                job.model.as_deref(),
                snapshot_account.as_deref(),
            )
            .map_err(String::from)
        });
    if let Err(error) = resolved {
        log::warn!(
            "Could not resolve the launch account of session {} before pricing its continuation: {error}",
            &session.id[..session.id.len().min(8)]
        );
        return session.account_id.clone();
    }
    let db = owning_db.clone();
    let session_id = session.id.clone();
    run_db(async move {
        crate::sessions::queries::get(&db, &session_id)
            .await
            .map_err(|error| error.to_string())
    })
    .map(|session| session.account_id)
    .unwrap_or_else(|_| session.account_id.clone())
}

pub fn attempt_session_reseed(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    now: i64,
    target_backend: Option<&str>,
    prefix: PrefixReading,
) -> ReseedDecision {
    let prefix_cache = prefix.state;
    let occupancy = session_occupancy(orch, &session.id);
    let readings = ContinuationReadings {
        occupancy,
        idle_secs: run_db(load_last_event_time_for_session(
            owning_db.clone(),
            session.id.clone(),
        ))
        .ok()
        .flatten()
        .map(|last_event_at| now.saturating_sub(last_event_at)),
        prefix_cache,
        cold_cause: prefix.cold_cause,
    };

    // A thread is never finished, so it does not reseed from its whole
    // transcript: it compacts, folding what its children settled into chapters.
    if thread_compaction_capability(owning_db, &job.id).is_enabled() {
        return attempt_thread_compaction(orch, owning_db, job, session, readings, target_backend);
    }

    // One threshold answers one question — what fraction of a window a session
    // may occupy before it gives something up — so an ordinary node reads the
    // same setting a thread does rather than carrying a second knob that would
    // drift from it.
    let threshold = orch.get_settings().thread_compact_threshold;
    match reseed_step(occupancy, threshold, prefix_cache) {
        ReseedStep::Resume => return ReseedDecision::NativeResume(None),
        ReseedStep::PriceColdRebuild => {}
        ReseedStep::RebuildForWindow => {
            // `reseed_step` rebuilds for the window only on a reading, so a
            // rebuild always has one to report.
            let (used, window) = occupancy.unwrap_or_default();
            let composed = match compose_forced_reseed(orch, owning_db, job, session) {
                Ok(composed) => composed.with_cause(RebuildCause::Window {
                    used,
                    window,
                    threshold,
                }),
                Err(error) => {
                    log::warn!(
                        "Window-pressure seed composition failed for job {}; resuming natively: {error}",
                        &job.id[..job.id.len().min(8)]
                    );
                    return ReseedDecision::NativeResume(None);
                }
            };

            // A successor that opens at or above the trigger rotates again on its
            // first call, and so does its successor, forever. Rotating would only
            // spend the conversation to buy the next rotation, so it is refused
            // here, loudly. The seed budget makes this unreachable at default
            // settings; this is what keeps a budget too large for its window from
            // looping.
            let seed_tokens =
                crate::resource_support::values::seed_tokens(composed.framed()) as i64;
            if window_pressure_reached(Some((seed_tokens, window)), threshold) {
                refuse_window_rotation(
                    orch,
                    owning_db,
                    job,
                    session,
                    seed_tokens,
                    (used, window),
                    threshold,
                );
                return ReseedDecision::NativeResume(None);
            }

            let outcome = match apply_composed_reseed(
                orch,
                owning_db,
                job,
                session,
                composed,
                Rotation {
                    reason: RotationReason::Reseed,
                    target_backend,
                    boundary: None,
                },
            ) {
                Ok(outcome) => outcome,
                Err(error) => {
                    log::warn!(
                        "Window-pressure reseed failed for job {}; resuming natively: {error}",
                        &job.id[..job.id.len().min(8)]
                    );
                    return ReseedDecision::NativeResume(None);
                }
            };
            log::info!(
                "Window-pressure reseed for job {}: rotated session {} -> {} \
                 ({used}/{window} tokens, seed {seed_tokens} tokens)",
                &job.id[..job.id.len().min(8)],
                &session.id[..session.id.len().min(8)],
                &outcome.new_session_id[..outcome.new_session_id.len().min(8)],
            );
            // Window pressure, not economics: no cache reading participated, so the
            // boundary records none.
            return ReseedDecision::Rebuilt(outcome, None);
        }
    }

    // Past the horizon the two continuations differ only in what they send, so
    // both sides are measured before either is chosen. The baseline is what
    // native resume makes the provider recreate; the seed is what the rebuild
    // would send instead — the budgeted seed, framed, the very string rotation
    // delivers below. Composing at all costs a transcript read, which is why
    // nothing above this line pays for it.
    let prefix_bytes = match verbatim_prefix_bytes(orch.resources(), owning_db, &job.id) {
        Ok(Some(bytes)) => bytes,
        Ok(None) => return ReseedDecision::NativeResume(None),
        Err(error) => {
            log::warn!(
                "Cold-cache baseline read failed for job {}; resuming natively: {error}",
                &job.id[..job.id.len().min(8)]
            );
            return ReseedDecision::NativeResume(None);
        }
    };

    let cause = cold_rebuild_cause(orch, owning_db, session, prefix.cold_cause, prefix_bytes);
    let framed = match compose_forced_reseed(orch, owning_db, job, session) {
        Ok(composed) => composed.with_cause(cause).framed().to_string(),
        Err(error) => {
            log::warn!(
                "Cold-cache seed composition failed for job {}; resuming natively: {error}",
                &job.id[..job.id.len().min(8)]
            );
            return ReseedDecision::NativeResume(None);
        }
    };
    let seed_bytes = framed.len() as i64;

    let decision = match price_cold_rebuild(seed_bytes, prefix_bytes) {
        ColdRebuild::Pays(decision) => decision,
        ColdRebuild::Declined(decision) => {
            log::info!(
                "Cold prefix for job {} kept its native conversation: a rebuild would send \
             {seed_bytes} bytes against {prefix_bytes} ({})",
                &job.id[..job.id.len().min(8)],
                decision.reseed_skipped.unwrap_or("declined"),
            );
            return ReseedDecision::NativeResume(Some(decision));
        }
    };

    match rotate_with_seed(
        orch,
        owning_db,
        job,
        session,
        framed,
        Rotation {
            reason: RotationReason::CacheExpiry,
            target_backend,
            boundary: None,
        },
    ) {
        Ok(outcome) => {
            log::info!(
                "Cold-cache reseed for job {}: rotated session {} -> {} \
                 ({prefix_bytes} bytes -> {seed_bytes} bytes)",
                &job.id[..job.id.len().min(8)],
                &session.id[..session.id.len().min(8)],
                &outcome.new_session_id[..outcome.new_session_id.len().min(8)],
            );
            ReseedDecision::Rebuilt(outcome, Some(decision))
        }
        Err(error) => {
            log::warn!(
                "Cold-cache reseed failed for job {}; resuming natively: {error}",
                &job.id[..job.id.len().min(8)]
            );
            ReseedDecision::NativeResume(None)
        }
    }
}

/// Record, in the log and on the session's transcript, a window-pressure
/// rotation refused because its seed would not relieve the pressure.
fn refuse_window_rotation(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    seed_tokens: i64,
    (used, window): (i64, i64),
    threshold: f64,
) {
    log::warn!(
        "Refused a window-pressure rotation for job {} (session {}): its seed measures \
         {seed_tokens} tokens, at or above {threshold} of the {window}-token window \
         ({used} used), so the successor would rotate again on its first call. \
         The seed budget (seed_budget_tokens) is too large for this window.",
        &job.id[..job.id.len().min(8)],
        &session.id[..session.id.len().min(8)],
    );
    let content = format!(
        "This session was not rebuilt for window pressure. Its rebuilt seed would measure \
         {seed_tokens} tokens, at or above {:.0}% of the {window}-token window, so the new \
         session would start full and rotate again on its first call. It continues on its \
         existing conversation. The seed budget (`seed_budget_tokens`) is too large for \
         this model's window.",
        threshold * 100.0
    );
    let raw = serde_json::json!({
        "kind": "window_rotation_refused",
        "seedTokens": seed_tokens,
        "windowTokens": window,
        "usedTokens": used,
        "threshold": threshold,
    });
    let Some(run_id) = latest_run_for_session(owning_db, &session.id) else {
        log::warn!(
            "Session {} has no run to record its refused window rotation on",
            &session.id[..session.id.len().min(8)]
        );
        return;
    };
    if let Err(error) = crate::messages::transcript::insert_system_message_sync(
        orch,
        &run_id,
        Some(&session.id),
        None,
        &content,
        raw,
    ) {
        log::warn!(
            "Could not record the refused window rotation on session {}: {error}",
            &session.id[..session.id.len().min(8)]
        );
    }
}

fn latest_run_for_session(owning_db: &Arc<LocalDb>, session_id: &str) -> Option<String> {
    let db = owning_db.clone();
    let session_id = session_id.to_string();
    run_db(async move {
        db.query_opt_text(
            "SELECT id FROM runs WHERE session_id = ?1 ORDER BY created_at DESC LIMIT 1",
            (session_id,),
        )
        .await
        .map_err(|error| error.to_string())
    })
    .ok()
    .flatten()
}

/// A forced reseed's seed, composed but not yet applied.
///
/// This is the whole read-only half of [`force_session_reseed`]: everything up to
/// the rotation that makes it durable. It exists as its own value so the size an
/// operator is shown before pressing the action and the seed the action actually
/// delivers are measurements of one construction, not two that can drift apart.
enum ComposedReseed {
    /// A thread compacts. The composition also carries the accounting its
    /// generation record needs, so applying it costs no second composition.
    Thread {
        seed: Box<crate::resource_support::values::ThreadSeed>,
        idle_secs: Option<i64>,
        framed: String,
    },
    /// Any other node reseeds from its budgeted node seed.
    Node {
        seed: crate::resource_support::values::NodeSeed,
        framed: String,
    },
}

impl ComposedReseed {
    /// The seed content exactly as rotation would deliver and store it: framing
    /// header first, then the composed body.
    fn framed(&self) -> &str {
        match self {
            ComposedReseed::Thread { framed, .. } | ComposedReseed::Node { framed, .. } => framed,
        }
    }

    /// The same seed reframed with the line naming why an automatic rebuild
    /// happened, so what is priced and delivered is what the agent reads.
    fn with_cause(self, cause: RebuildCause) -> Self {
        match self {
            ComposedReseed::Thread {
                seed,
                idle_secs,
                framed,
            } => {
                let line = rebuild_cause_line(cause, &framed, &seed.verbatim);
                let framed = build_thread_seed_content(&seed.content, idle_secs, Some(&line));
                ComposedReseed::Thread {
                    seed,
                    idle_secs,
                    framed,
                }
            }
            ComposedReseed::Node { seed, framed } => {
                let line = rebuild_cause_line(cause, &framed, &seed.verbatim);
                let framed = build_reseed_seed_content(&seed.content, Some(&line));
                ComposedReseed::Node { seed, framed }
            }
        }
    }
}

/// Why a forced reseed could not be composed.
enum ComposeRefusal {
    /// An ordinary node with no transcript to digest. Distinct from a failure:
    /// there is nothing to carry, rather than something that could not be read.
    NoTranscript,
    Failed(String),
}

impl std::fmt::Display for ComposeRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ComposeRefusal::NoTranscript => f.write_str(
                "Cannot resume from digest because this job has no resumable transcript.",
            ),
            ComposeRefusal::Failed(error) => f.write_str(error),
        }
    }
}

impl From<ComposeRefusal> for String {
    fn from(refusal: ComposeRefusal) -> Self {
        refusal.to_string()
    }
}

/// Whether a fork of `parent` can replay `source_backend_id`. False only for
/// a Claude parent whose native transcript is in none of Cairn's Claude stores
/// (transcript retention removed it, or it never reached disk); every other
/// backend forks as before.
fn fork_source_present(orch: &Orchestrator, parent: &Session, source_backend_id: &str) -> bool {
    if parent.backend != crate::backends::CLAUDE_FAMILY_BACKEND {
        return true;
    }
    let stores = cairn_common::claude_stores::claude_transcript_stores(
        orch.credential_store_handle().config_dir(),
    );
    crate::backends::claude_transcript::transcript_present(&stores, source_backend_id)
}

fn warn_fork_transcript_missing(parent: &Session, successor_id: &str) {
    log::warn!(
        "Claude transcript for session {} is missing; reseeding {successor_id} from its digest instead of forking",
        parent.id
    );
}

/// The seed `successor_id` starts from in place of `parent`'s native
/// conversation, or `None` when the job has no history to carry and the
/// successor starts fresh.
fn compose_successor_seed(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    parent: &Session,
    successor_id: &str,
) -> Result<Option<ReseedOutcome>, String> {
    match compose_forced_reseed(orch, owning_db, job, parent) {
        Ok(composed) => Ok(Some(ReseedOutcome {
            new_session_id: successor_id.to_string(),
            seed_content: composed.framed().to_string(),
        })),
        Err(ComposeRefusal::NoTranscript) => Ok(None),
        Err(refusal) => Err(refusal.into()),
    }
}

/// The `digest_reseed` boundary of a successor of closed work that starts on a
/// seed instead of a fork, naming the missing transcript when that is why.
fn closed_work_boundary(
    backend: String,
    outcome: &ReseedOutcome,
    transcript_missing: bool,
) -> SessionBoundary {
    let boundary = SessionBoundary::digest_reseed(backend, outcome.seed_content.len());
    if transcript_missing {
        boundary.with_reason(CLAUDE_TRANSCRIPT_MISSING_BOUNDARY_REASON)
    } else {
        boundary
    }
}

/// Write a launch's session boundary, then its seed as a collapsible
/// `user:seed` event, both at the launch's `now` and ahead of its opening
/// input: chronological readers order by `(created_at, rowid)`, so the divider
/// and the seed sort before the events they open.
fn record_reseed_markers(
    orch: &Orchestrator,
    run_id: &str,
    session_id: &str,
    turn_id: &str,
    now: i32,
    boundary: Option<&SessionBoundary>,
    outcome: Option<&ReseedOutcome>,
) -> Result<(), String> {
    if let Some(boundary) = boundary {
        crate::messages::transcript::insert_session_boundary_sync(
            orch,
            run_id,
            Some(session_id),
            Some(turn_id),
            now,
            boundary.raw(),
        )?;
    }
    if let Some(outcome) = outcome {
        store_seed_event_with_turn(
            orch,
            run_id,
            session_id,
            &outcome.seed_content,
            now,
            Some(turn_id),
        )?;
    }
    Ok(())
}

/// A first launch prepared to fork, checked against the disk outside the
/// preparing transaction: a Claude source whose transcript is gone starts the
/// session fresh on a digest seed instead, with the boundary that says why.
/// Every other start is returned as it was.
fn first_launch_fork_fallback(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session_start: crate::backends::SessionStart,
) -> Result<
    (
        crate::backends::SessionStart,
        Option<SessionBoundary>,
        Option<ReseedOutcome>,
    ),
    String,
> {
    let crate::backends::SessionStart::Fork {
        session_id,
        source_backend_id,
    } = &session_start
    else {
        return Ok((session_start, None, None));
    };
    let session = {
        let db = owning_db.clone();
        let id = session_id.clone();
        run_db(async move { crate::sessions::queries::get(db.as_ref(), &id).await })?
    };
    let Some(parent_id) = session.parent_session_id.clone() else {
        return Ok((session_start, None, None));
    };
    let parent = {
        let db = owning_db.clone();
        run_db(async move { crate::sessions::queries::get(db.as_ref(), &parent_id).await })?
    };
    if fork_source_present(orch, &parent, source_backend_id) {
        return Ok((session_start, None, None));
    }
    warn_fork_transcript_missing(&parent, &session.id);
    let outcome = compose_successor_seed(orch, owning_db, job, &parent, &session.id)?;
    let boundary = outcome
        .as_ref()
        .map(|outcome| closed_work_boundary(session.backend.clone(), outcome, true));
    Ok((
        crate::backends::SessionStart::New {
            session_id: session.id,
        },
        boundary,
        outcome,
    ))
}

/// Compose the seed a forced digest resume would deliver, without mutating
/// anything. Fails rather than returning a partial seed, exactly as the automatic
/// reseed paths do.
fn compose_forced_reseed(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
) -> Result<ComposedReseed, ComposeRefusal> {
    // An operator forcing a digest resume on a thread gets the thread's own seed
    // shape; there is only one way to reconstruct a thread's context.
    if thread_compaction_capability(owning_db, &job.id).is_enabled() {
        // A thread that has never run (pinned to another provider before its
        // first turn) has nothing to carry, exactly as an ordinary node with no
        // rows: it rotates without a seed rather than refusing its first turn.
        let seed = compose_thread_seed_blocking(orch, owning_db, job).map_err(|error| {
            thread_seed_refusal(error, job_event_rows_exist(owning_db, &job.id))
        })?;
        let idle_secs = run_db(load_last_event_time_for_session(
            owning_db.clone(),
            session.id.clone(),
        ))
        .ok()
        .flatten()
        .map(|last_event_at| orch.services.clock.now().saturating_sub(last_event_at));
        let framed = build_thread_seed_content(&seed.content, idle_secs, None);
        return Ok(ComposedReseed::Thread {
            seed: Box::new(seed),
            idle_secs,
            framed,
        });
    }

    // The same budget a thread seed is held to: one budget answers how large a
    // rebuilt session may start, whatever kind of node it is.
    let budget = seed_policy_for_job(orch, owning_db, job).budget_tokens;
    let composed = {
        let db = owning_db.clone();
        let job = job.clone();
        let resources = orch.resources().clone();
        run_db(async move { resources.compose_node_seed(&db, &job, budget).await })
            .map_err(ComposeRefusal::Failed)?
    };
    let Some(seed) = composed.filter(|seed| !seed.content.trim().is_empty()) else {
        // A read error already refused above, but an empty digest is still not
        // evidence of an empty history: the loader skips run rows whose id does
        // not parse, and rows can render to nothing. Only a direct count of the
        // job's event rows can say there is nothing to carry; anything else
        // fails closed.
        return Err(empty_digest_refusal(job_event_rows_exist(
            owning_db, &job.id,
        )));
    };
    Ok(ComposedReseed::Node {
        framed: build_reseed_seed_content(&seed.content, None),
        seed,
    })
}

/// What a thread seed that could not be composed means, given a direct read of
/// whether the job has any event rows: none is an empty history, and anything
/// else keeps the composition's own error.
fn thread_seed_refusal(error: String, event_rows_exist: Result<bool, String>) -> ComposeRefusal {
    match event_rows_exist {
        Ok(false) => ComposeRefusal::NoTranscript,
        _ => ComposeRefusal::Failed(error),
    }
}

/// What an empty digest rendering means, given a direct read of whether the job
/// has any event rows at all. Only a successful read that found none is an
/// empty history; rows the renderer could not turn into content, or a read that
/// failed, are a failure to compose.
fn empty_digest_refusal(event_rows_exist: Result<bool, String>) -> ComposeRefusal {
    match event_rows_exist {
        Ok(false) => ComposeRefusal::NoTranscript,
        Ok(true) => ComposeRefusal::Failed(
            "Cannot resume from digest: this job's transcript rows could not be rendered."
                .to_string(),
        ),
        Err(error) => ComposeRefusal::Failed(format!(
            "Cannot resume from digest: could not read this job's transcript: {error}"
        )),
    }
}

/// Whether any of the job's runs carries an event row, read so a failure is an
/// error rather than an empty answer. An archived run's rows are in its history
/// pack, not the hot table, so it counts as having a transcript: an archived
/// job is never read as an empty history.
fn job_event_rows_exist(owning_db: &Arc<LocalDb>, job_id: &str) -> Result<bool, String> {
    let db = owning_db.clone();
    let job_id = job_id.to_string();
    let archived = cairn_core_base::storage::events::history::archived_run_sql(&db, "r.id");
    run_db(async move {
        db.query_opt_i64(
            format!(
                "SELECT 1 WHERE EXISTS (SELECT 1 FROM events e JOIN runs r ON r.id = e.run_id
                                         WHERE r.job_id = ?1)
                         OR EXISTS (SELECT 1 FROM runs r WHERE r.job_id = ?1 AND {archived})"
            ),
            (job_id,),
        )
        .await
        .map(|row| row.is_some())
        .map_err(|error| error.to_string())
    })
}

pub fn force_session_reseed(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    target_backend: Option<&str>,
    reason: RotationReason,
    boundary: Option<&OperatorBoundary>,
) -> Result<ReseedOutcome, String> {
    let rotation = Rotation {
        reason,
        target_backend,
        boundary,
    };
    // Construct the complete seed before any process or session mutation.
    let composed = compose_forced_reseed(orch, owning_db, job, session)?;
    apply_composed_reseed(orch, owning_db, job, session, composed, rotation)
}

/// Apply an already-composed forced reseed: compact a thread, or rotate an
/// ordinary node onto its node seed.
fn apply_composed_reseed(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    composed: ComposedReseed,
    rotation: Rotation<'_>,
) -> Result<ReseedOutcome, String> {
    // A thread's compaction generation records why it was rebuilt. Every
    // forced reseed but an unconfirmed start is recorded as the operator's.
    let trigger = match rotation.reason {
        RotationReason::UnconfirmedStart => CompactionTrigger::UnconfirmedStart,
        _ => CompactionTrigger::Manual,
    };
    match composed {
        ComposedReseed::Thread { seed, framed, .. } => apply_thread_compaction(
            orch,
            owning_db,
            job,
            session,
            DecidedCompaction {
                seed: *seed,
                framed,
                trigger,
                occupancy: None,
                prefix_bytes: None,
            },
            rotation,
        ),
        ComposedReseed::Node { framed, .. } => {
            rotate_with_seed(orch, owning_db, job, session, framed, rotation)
        }
    }
}

/// Stop the live process and rotate to a fresh session carrying `seed_content`.
///
/// The one mutating half of every reseed, thread or not. Rotation is the last
/// and only persisted step, so any failure before it leaves session state
/// exactly as a native resume would have.
///
/// An operator Compact's `boundary` is written by the rotation transaction
/// itself, measured from the seed it is about to deliver.
fn rotate_with_seed(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    seed_content: String,
    rotation: Rotation<'_>,
) -> Result<ReseedOutcome, String> {
    let new_session_id =
        rotate_job_onto_successor(orch, owning_db, job, session, rotation, seed_content.len())?;
    Ok(ReseedOutcome {
        new_session_id,
        seed_content,
    })
}

/// A successor for a session whose first launch never confirmed, and the seed
/// it starts from when there was anything to compose.
struct UnconfirmedStartRotation {
    new_session_id: String,
    seed: Option<String>,
}

/// Replace a session whose provider was launched under its id but never
/// confirmed it. A thread gets its thread seed and any other node its node seed,
/// as a forced reseed would. A node with no transcript rotates without a seed:
/// the provider holds no conversation worth carrying, and the successor's fresh
/// launch assembles its first prompt exactly as a retry would have, under a new
/// id. Any other composition failure is returned with session state untouched.
fn rotate_unconfirmed_start(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    target_backend: Option<&str>,
) -> Result<UnconfirmedStartRotation, String> {
    let rotation = Rotation {
        reason: RotationReason::UnconfirmedStart,
        target_backend,
        boundary: None,
    };
    match compose_forced_reseed(orch, owning_db, job, session) {
        Ok(composed) => {
            let outcome = apply_composed_reseed(
                orch,
                owning_db,
                job,
                session,
                composed,
                rotation,
            )?;
            Ok(UnconfirmedStartRotation {
                new_session_id: outcome.new_session_id,
                seed: Some(outcome.seed_content),
            })
        }
        Err(ComposeRefusal::NoTranscript) => Ok(UnconfirmedStartRotation {
            new_session_id: rotate_job_onto_successor(
                orch,
                owning_db,
                job,
                session,
                rotation,
                0,
            )?,
            seed: None,
        }),
        Err(ComposeRefusal::Failed(error)) => Err(format!(
            "Could not compose a seed to replace session {}, whose first launch never confirmed: {error}",
            session.id
        )),
    }
}

/// Whether `session` carries the unconfirmed-launch mark on a backend whose
/// fresh start claims Cairn's session id. A read failure reads as unmarked,
/// which keeps today's same-id retry.
fn session_has_unconfirmed_spawned_launch(owning_db: &Arc<LocalDb>, session: &Session) -> bool {
    if session.backend_id.is_some()
        || !crate::backends::backend_for_name(Some(&session.backend))
            .fresh_start_claims_session_id()
    {
        return false;
    }
    let db = owning_db.clone();
    let session_id = session.id.clone();
    run_db(async move {
        crate::sessions::queries::session_has_unconfirmed_spawned_launch(&db, &session_id)
            .await
            .map_err(|error| error.to_string())
    })
    .unwrap_or_else(|error| {
        log::warn!(
            "Could not read the launch history of session {}; retrying its start: {error}",
            session.id
        );
        false
    })
}

/// Stop the session's live process, if any, and rotate the job onto a fresh
/// successor session. Returns the successor's id.
///
/// Every rotation cause enters here, carried by one [`Rotation`]. An operator
/// Compact's boundary is written by the rotation transaction itself, as a
/// `digest_reseed` of `seed_bytes`, the seed the successor is about to receive.
fn rotate_job_onto_successor(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    rotation: Rotation<'_>,
    seed_bytes: usize,
) -> Result<String, String> {
    rotate_job_onto_successor_adopting(orch, owning_db, job, session, rotation, seed_bytes, None)
}

/// [`rotate_job_onto_successor`], moving the job's pending head turn
/// `adopt_pending_turn` onto the successor in the rotation's own transaction.
fn rotate_job_onto_successor_adopting(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    rotation: Rotation<'_>,
    seed_bytes: usize,
    adopt_pending_turn: Option<&str>,
) -> Result<String, String> {
    // The caller holds the job launch lock through rotation. Admission owns a
    // prepared launch after its in-memory claim drops, until registration.
    if let Some(run_id) = orch.claimed_launch_run(&job.id) {
        let on_session = run_db({
            let db = owning_db.clone();
            let session_id = session.id.clone();
            async move {
                db.query_opt(
                    "SELECT session_id=?2 FROM runs WHERE id=?1",
                    (run_id, session_id),
                    |row| Ok(row.i64(0)? != 0),
                )
                .await
                .map_err(|error| error.to_string())
            }
        })?;
        if on_session != Some(false) {
            return Err("Cannot rotate session while its launch is claimed".into());
        }
    }
    let awaiting = run_db({
        let db = owning_db.clone();
        let local = orch.db.local.clone();
        let session_id = session.id.clone();
        async move {
            let awaiting =
                cairn_core_base::storage::awaiting_launch_run_for_session(&db, &session_id)
                    .await
                    .map_err(|error| error.to_string())?;
            if awaiting.is_some() || Arc::ptr_eq(&db, &local) {
                return Ok::<_, String>(awaiting);
            }
            // Team runs live in their replica, but prepared launch packets and
            // the admission ledger are runner-local.
            cairn_core_base::storage::awaiting_launch_run_for_session(&local, &session_id)
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    if let Some(run_id) = awaiting {
        return Err(format!(
            "Cannot rotate session while run {run_id} awaits launch"
        ));
    }
    let Rotation {
        reason,
        target_backend,
        boundary,
    } = rotation;
    let boundary_commit = boundary.map(|anchor| crate::sessions::queries::BoundaryCommit {
        run_id: anchor.run_id.clone(),
        turn_id: anchor.turn_id.clone(),
        payload: SessionBoundary::digest_reseed(session.backend.clone(), seed_bytes)
            .initiated_by_operator()
            .raw(),
    });
    let commit = (boundary_commit.is_some() || adopt_pending_turn.is_some()).then(|| {
        crate::sessions::queries::RotationCommit {
            model: None,
            boundary: boundary_commit,
            adopt_pending_turn: adopt_pending_turn.map(str::to_string),
        }
    });
    if let Some(old_run) = orch.process_state.find_process_by_session(&session.id) {
        // Rotation ends the old physical process even though the logical job
        // continues. Release its provider-runtime claim before dropping the
        // retained handle, then let the successor acquire its own generation.
        if !crate::orchestrator::lifecycle::release_and_stop_process(orch, &old_run) {
            return Err(format!(
                "Cannot rotate session: failed to release process {old_run}"
            ));
        }
    }

    let new_session = run_db({
        let db = owning_db.clone();
        let session = session.clone();
        let job_id = job.id.clone();
        let emitter = orch.services.emitter.clone();
        // The successor inherits the source backend unless a switch was actually
        // requested — the same rule `rotate_session` applies. Defaulting to
        // Claude instead would move a Codex session onto Claude whenever the
        // caller had no desired backend to name (nothing to compare against),
        // which is reachable now that a cold Codex prefix can rebuild.
        let target_backend = target_backend.unwrap_or(&session.backend).to_string();
        async move {
            crate::sessions::queries::rotate_job_session_with_backend(
                db.as_ref(),
                &session,
                &job_id,
                &target_backend,
                reason,
                commit,
                emitter.as_ref(),
            )
            .await
            .map_err(|error| format!("Failed to rotate session onto a successor: {error}"))
        }
    })?;

    Ok(new_session.id)
}

/// How a reseed rotates its session: why, onto which backend, and, for an
/// operator Compact, the boundary the rotation transaction itself writes.
#[derive(Clone, Copy)]
struct Rotation<'a> {
    reason: RotationReason,
    /// `None` keeps the source session's backend.
    target_backend: Option<&'a str>,
    boundary: Option<&'a OperatorBoundary>,
}

/// Whether this job's session compacts as a thread. One resolution point, in
/// `crate::threads`; a failure to resolve reads as "not a thread", which keeps
/// the ordinary path.
pub fn thread_compaction_capability(owning_db: &Arc<LocalDb>, job_id: &str) -> ThreadCompaction {
    let db = owning_db.clone();
    let job_id = job_id.to_string();
    run_db(async move {
        Ok::<_, String>(crate::threads::compaction_capability_for_job(&db, &job_id).await)
    })
    .unwrap_or(ThreadCompaction::Disabled)
}

/// Warn that a provider compacted a thread's session on its own, and answer
/// the warning, or `None` for a job that does not compact as a thread.
///
/// A thread carries its history forward through its own rebuild, which fires
/// at `thread_compact_threshold` of the window. A provider compaction that
/// lands first replaces the conversation with the provider's generic summary,
/// and the thread's arc is never carried forward. Nothing is rebuilt after the
/// fact; this warning is how a CLI change that moves the provider's compaction
/// below Cairn's threshold gets noticed.
pub(crate) fn warn_native_thread_compaction(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job_id: &str,
    session_id: Option<&str>,
    trigger: Option<&str>,
    pre_tokens: Option<i64>,
) -> Option<String> {
    if !thread_compaction_capability(owning_db, job_id).is_enabled() {
        return None;
    }
    let reading = session_id.and_then(|session_id| session_occupancy(orch, session_id));
    let window = reading.map(|(_, window)| window);
    let occupancy = match (pre_tokens.or(reading.map(|(used, _)| used)), window) {
        (Some(used), Some(window)) if window > 0 => {
            format!("{used} of {window} tokens ({}%)", used * 100 / window)
        }
        (Some(used), _) => format!("{used} tokens of an unknown window"),
        (None, _) => "an unreported occupancy".to_string(),
    };
    let warning = format!(
        "Thread job {} was compacted by its provider ({} trigger) at {occupancy}, before \
         Cairn's thread rebuild at {:.0}% of the window: the provider's summary replaced the \
         conversation and the thread's arc was not carried forward",
        &job_id[..job_id.len().min(8)],
        trigger.unwrap_or("unreported"),
        orch.get_settings().thread_compact_threshold * 100.0,
    );
    log::warn!("{warning}");
    Some(warning)
}

/// The session's live context occupancy, as the provider last reported it.
///
/// `None` — no snapshot yet, an unrecognized model, a backend catalog without a
/// window — leaves a warm session alone rather than guessing at a number this
/// lossy a decision turns on.
pub fn session_occupancy(orch: &Orchestrator, session_id: &str) -> Option<(i64, i64)> {
    let orch = orch.clone();
    let session_id = session_id.to_string();
    let state =
        run_db(async move { Ok::<_, String>(orch.get_context_token_state(&session_id).await) })
            .ok()
            .flatten()?;
    Some((state.used_tokens, state.context_window?))
}

fn compose_thread_seed_blocking(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
) -> Result<crate::resource_support::values::ThreadSeed, String> {
    let db = owning_db.clone();
    let job_id = job.id.clone();
    let now = orch.services.clock.now();
    let policy = seed_policy_for_job(orch, owning_db, job);
    let orch = orch.clone();
    let owner = crate::execution::placement::projection::Owner {
        project_id: job.project_id.clone(),
        thread_id: job.thread_id.clone(),
    };
    run_db(async move {
        if let Err(error) =
            crate::execution::placement::passive::publish_summary_for_owner(&orch, &owner).await
        {
            log::warn!("queue placement summary deferred during seed rebuild: {error}");
        }
        let observer = crate::execution::jobs::liveness::WorkObserver::read(&orch).await?;
        orch.resources()
            .compose_thread_seed_with_policy(&db, &job_id, now, policy, &observer)
            .await
    })
}

/// The seed policy `job`'s rebuilt session is composed under: its agent
/// snapshot's override where it carries one, the workspace setting otherwise.
fn seed_policy_for_job(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
) -> crate::resource_support::values::SeedPolicy {
    let settings = orch.get_settings();
    let snapshot_policy = match (job.execution_id.clone(), job.agent_config_id.clone()) {
        (Some(execution_id), Some(agent_config_id)) => run_db({
            let db = owning_db.clone();
            async move {
                Ok::<_, String>(
                    super::snapshots::load_thread_seed_policy(db, execution_id, agent_config_id)
                        .await,
                )
            }
        })
        .ok()
        .flatten(),
        _ => None,
    };
    crate::resource_support::values::SeedPolicy {
        budget_tokens: snapshot_policy
            .and_then(|(budget, _)| (budget > 0).then_some(budget))
            .unwrap_or(settings.seed_budget_tokens)
            .max(1) as usize,
        inline_eras: snapshot_policy
            .and_then(|(_, eras)| (eras >= 0).then_some(eras))
            .unwrap_or(settings.seed_eras)
            .max(0) as usize,
    }
}

/// Compose a thread's seed, decide whether this continuation compacts, and apply
/// it if so.
///
/// Composition is read-only and happens only once a reading has already decided
/// a rebuild is on the table — the window is running out, or the prefix has gone
/// cold. On the overwhelmingly common continuation both readings say no and this
/// costs one cached lookup, where it used to compose an entire thread seed on
/// every wake and throw it away.
///
/// The two triggers are guarded differently, because they are different
/// obligations. Capacity has to give something up whatever it costs, so it asks
/// only that the compaction replace *something*. Expiry has a choice, so it must
/// show the saving before it spends the thread's continuity on one.
fn attempt_thread_compaction(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    readings: ContinuationReadings,
    target_backend: Option<&str>,
) -> ReseedDecision {
    let ContinuationReadings {
        occupancy,
        idle_secs,
        prefix_cache,
        cold_cause,
    } = readings;
    let threshold = orch.get_settings().thread_compact_threshold;
    let capacity = window_pressure_reached(occupancy, threshold);
    let cold = prefix_cache == PrefixCacheState::Cold;
    if !capacity && !cold {
        return ReseedDecision::NativeResume(None);
    }

    let seed = match compose_thread_seed_blocking(orch, owning_db, job) {
        Ok(seed) => seed,
        Err(error) => {
            // Fail open, exactly as the ordinary reseed attempt does: the old
            // session and its current pointer stay usable.
            log::warn!(
                "Thread seed composition failed for job {}; resuming natively: {error}",
                &job.id[..job.id.len().min(8)]
            );
            return ReseedDecision::NativeResume(None);
        }
    };

    let uncaused = build_thread_seed_content(&seed.content, idle_secs, None);
    // A rotation that replaces nothing folds no history and spends the thread's
    // continuity for it, so it is worse than doing nothing whatever triggered it.
    // A continuity guard, not an economic one: no saving buys past it.
    if seed.source_bytes == 0 {
        return ReseedDecision::NativeResume(if capacity {
            None
        } else {
            Some(CacheDecision::refused_nothing_to_fold(prefix_cache))
        });
    }

    // Capacity carries no cache decision: the clock had no part in choosing it,
    // so its boundary payload stays exactly what it has always been.
    let (trigger, rotation_reason, cache_decision, prefix_bytes, framed) = if capacity {
        // `capacity` holds only on a reading.
        let (used, window) = occupancy.unwrap_or_default();
        let cause = RebuildCause::Window {
            used,
            window,
            threshold,
        };
        let line = rebuild_cause_line(cause, &uncaused, &seed.verbatim);
        (
            CompactionTrigger::Capacity,
            RotationReason::Compaction,
            None,
            None,
            build_thread_seed_content(&seed.content, idle_secs, Some(&line)),
        )
    } else {
        // The denominator is what native resume actually re-sends, measured the
        // same way the digest path measures it. Deliberately NOT derived from
        // `source_bytes`: that field is the dropped turns rendered through the
        // seed's OWN digest projection, which already elides tool-result bodies,
        // so pricing against it would compare a seed with a seed and hide most
        // of what a compaction actually saves.
        let prefix_bytes = match verbatim_prefix_bytes(orch.resources(), owning_db, &job.id) {
            Ok(Some(bytes)) => bytes,
            Ok(None) => return ReseedDecision::NativeResume(None),
            Err(error) => {
                log::warn!(
                    "Cold-cache baseline read failed for thread {}; resuming natively: {error}",
                    &job.id[..job.id.len().min(8)]
                );
                return ReseedDecision::NativeResume(None);
            }
        };
        let cause = cold_rebuild_cause(orch, owning_db, session, cold_cause, prefix_bytes);
        let line = rebuild_cause_line(cause, &uncaused, &seed.verbatim);
        let framed = build_thread_seed_content(&seed.content, idle_secs, Some(&line));
        let seed_bytes = framed.len() as i64;
        let decision = match price_cold_rebuild(seed_bytes, prefix_bytes) {
            ColdRebuild::Pays(decision) => decision,
            ColdRebuild::Declined(decision) => {
                log::info!(
                    "Cold prefix for thread {} kept its native conversation: a compaction would \
                 send {seed_bytes} bytes against {prefix_bytes} ({})",
                    &job.id[..job.id.len().min(8)],
                    decision.reseed_skipped.unwrap_or("declined"),
                );
                return ReseedDecision::NativeResume(Some(decision));
            }
        };
        (
            CompactionTrigger::Expiry,
            RotationReason::CacheExpiry,
            Some(decision),
            Some(prefix_bytes),
            framed,
        )
    };

    let decided = DecidedCompaction {
        seed,
        framed,
        trigger,
        occupancy,
        prefix_bytes,
    };
    match apply_thread_compaction(
        orch,
        owning_db,
        job,
        session,
        decided,
        Rotation {
            reason: rotation_reason,
            target_backend,
            boundary: None,
        },
    ) {
        Ok(outcome) => ReseedDecision::Rebuilt(outcome, cache_decision),
        Err(error) => {
            log::warn!(
                "Thread compaction failed for job {}; resuming natively: {error}",
                &job.id[..job.id.len().min(8)]
            );
            ReseedDecision::NativeResume(None)
        }
    }
}

/// A compaction that has been decided on: what to send, why, and the reading
/// that caused it. Travelling together is what keeps them consistent — the bytes
/// the generation records are the bytes rotation delivers, and the occupancy the
/// log reports is the occupancy the decision turned on.
struct DecidedCompaction {
    seed: crate::resource_support::values::ThreadSeed,
    /// The seed exactly as it will be delivered, header and bridge line applied.
    framed: String,
    trigger: CompactionTrigger,
    occupancy: Option<(i64, i64)>,
    /// What native resume would have re-sent, when the trigger measured it.
    prefix_bytes: Option<i64>,
}

/// Persist the generation, then rotate.
///
/// Order matters: the marks a seed folded into chapters are consumed in the same
/// transaction that records the chapters, before any session moves, because the
/// seed must be on record by the time it can reach an agent. The generation
/// records the session it was composed from, and rotation is what makes it
/// applied — so a rotation that fails leaves it pending, its marks still
/// eligible and its chapters still unclaimed, and the next continuation decides
/// exactly as it would have if this attempt had never happened.
fn apply_thread_compaction(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    decided: DecidedCompaction,
    rotation: Rotation<'_>,
) -> Result<ReseedOutcome, String> {
    let DecidedCompaction {
        seed,
        framed,
        trigger,
        occupancy,
        prefix_bytes,
    } = decided;
    let seed_bytes = framed.len() as i64;
    let first_minted_seq = seed.eras_through_seq.unwrap_or(0) + 1;
    let minted_count = seed.minted_eras.len();
    let applied = crate::threads::compaction::AppliedCompaction {
        trigger,
        source_session_id: seed.source_session_id,
        entries: seed.entries,
        seed_bytes,
        source_bytes: seed.source_bytes,
        candidate_bytes: seed.candidate_bytes,
        compacted_through_block: seed.compacted_through_block,
        recency_start_block: seed.recency_start_block,
        consumed_child_issue_ids: seed.consumed_child_issue_ids,
        minted_eras: seed.minted_eras,
        record_bytes: seed.record_bytes,
        record_sections: seed.record_sections,
        prefix_bytes,
        eras_through_seq: seed.eras_through_seq,
        history_revision: seed.history_revision,
    };
    let now = orch.services.clock.now();
    run_db({
        let db = owning_db.clone();
        let job_id = job.id.clone();
        async move {
            crate::threads::compaction::persist_generation(&db, &job_id, &applied, now)
                .await
                .map_err(|error| format!("Failed to persist a thread compaction: {error}"))
        }
    })?;
    for offset in 0..minted_count {
        orch.enqueue_thread_era_summary(&job.id, (first_minted_seq + offset as i64) as i32);
    }

    let outcome = rotate_with_seed(orch, owning_db, job, session, framed, rotation)?;

    // Occupancy rides in the log line because it is what the warm decision turns
    // on; the byte counts describe what the rebuild did, never why it happened.
    let occupancy = match occupancy {
        Some((used, window)) if window > 0 => {
            format!("{used}/{window} tokens ({}%)", used * 100 / window)
        }
        _ => "occupancy unread".to_string(),
    };
    log::info!(
        "Thread compaction ({}) for job {}: {} chapters, {} bytes -> {} bytes, \
         framed seed {} bytes, {}, session {} -> {}",
        trigger.as_db(),
        &job.id[..job.id.len().min(8)],
        seed.new_entries,
        seed.source_bytes,
        seed.candidate_bytes,
        seed_bytes,
        occupancy,
        &session.id[..session.id.len().min(8)],
        &outcome.new_session_id[..outcome.new_session_id.len().min(8)],
    );

    Ok(outcome)
}

/// Outcome of reconciling a reusable process against the job's requested model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReuseDecision {
    /// The live process already matches (or can serve) the requested model — reuse it.
    Reuse,
    /// The live process cannot serve the requested model and must be restarted.
    Restart,
}

/// Reconcile a reusable process against the session's durable account pin.
///
/// The refusal a continuation returns when the process left under a closed run
/// could not be stopped.
pub(crate) const CLOSED_RUN_PROCESS_NOT_STOPPED: &str =
    "a process is still registered under a closed run and could not be stopped";

/// Whether the run row a registered process is held under has already closed
/// (`exited` or `crashed`). A missing row is not evidence of closure.
fn run_row_is_closed(db: &Arc<LocalDb>, run_id: &str) -> Result<bool, String> {
    let status = run_db({
        let db = db.clone();
        let run_id = run_id.to_string();
        async move {
            db.query_opt_text("SELECT status FROM runs WHERE id = ?1", (run_id,))
                .await
                .map_err(|error| error.to_string())
        }
    })?;
    Ok(matches!(status.as_deref(), Some("exited" | "crashed")))
}

/// A process's provider credentials are immutable after spawn, so a moved pin
/// can only be honoured by a cold restart, and only an idle child may be
/// evicted for one.
pub fn ensure_reused_process_account(
    process_state: &crate::agent_process::process::AgentProcessState,
    run_id: &str,
    desired_account: Option<&str>,
) -> Result<ReuseDecision, String> {
    if process_state.get_account_id(run_id).as_deref() == desired_account {
        return Ok(ReuseDecision::Reuse);
    }
    match process_state.get_occupancy(run_id) {
        Some(crate::agent_process::process::RunOccupancy::Idle) | None => {
            Ok(ReuseDecision::Restart)
        }
        Some(other) => Err(format!(
            "Cannot change provider account for run {}: process is busy ({:?})",
            &run_id[..run_id.len().min(8)],
            other
        )),
    }
}

/// Reconcile a reusable warm/active process against the job's requested model.
///
/// `jobs.model` and the model recorded on the live process (`RunHandle.model`,
/// set at startup) are the source of truth. By the time this runs, any
/// cross-backend change has already been handled by session rotation in
/// `continue_job_impl`, so a process found for the current session is guaranteed
/// to be on the right backend — only the model can differ here.
///
/// A model change resolves to `Restart` rather than an in-place `set_model`. A
/// live switch is not trusted: for Claude the accept/reject arrives later as an
/// async control response, so reusing the process immediately would risk running
/// the next turn on a stale model and recording a model the process never
/// confirmed. Restart (cold resume of the same session with the new model) is
/// deterministic. If a restart would be required but the process is not idle,
/// returns an error rather than killing an active or host-blocked turn.
pub fn ensure_reused_process_model(
    process_state: &crate::agent_process::process::AgentProcessState,
    run_id: &str,
    desired_model: Option<&str>,
) -> Result<ReuseDecision, String> {
    // No requested model → nothing to reconcile; reuse as-is.
    let Some(desired) = desired_model else {
        return Ok(ReuseDecision::Reuse);
    };

    // Already serving the requested model → reuse.
    if process_state.get_model(run_id).as_deref() == Some(desired) {
        return Ok(ReuseDecision::Reuse);
    }

    // Model diverged → restart deterministically, but refuse to tear down a
    // process that is mid-turn or host-blocked.
    match process_state.get_occupancy(run_id) {
        Some(crate::agent_process::process::RunOccupancy::Idle) | None => {
            log::info!(
                "Model changed to {} for run {}; restarting to apply it",
                desired,
                &run_id[..run_id.len().min(8)]
            );
            Ok(ReuseDecision::Restart)
        }
        Some(other) => Err(format!(
            "Cannot change model to {} for run {}: process is busy ({:?})",
            desired,
            &run_id[..run_id.len().min(8)],
            other
        )),
    }
}

struct ActiveTurnForContinue {
    turn_id: String,
    state: TurnState,
    run_id: Option<String>,
}

fn load_active_turn_for_continue(
    db: Arc<LocalDb>,
    job_id: String,
) -> Result<Option<ActiveTurnForContinue>, String> {
    run_db(async move {
        db.read(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                let mut rows = conn
                    .query(
                        "SELECT id, state, run_id
                         FROM turns
                         WHERE job_id = ?1
                           AND state IN ('pending', 'running')
                         ORDER BY created_at DESC, sequence DESC
                         LIMIT 1",
                        (job_id.as_str(),),
                    )
                    .await?;
                rows.next()
                    .await?
                    .map(|row| {
                        let state = row.text(1)?.parse().map_err(db_internal)?;
                        Ok(ActiveTurnForContinue {
                            turn_id: row.text(0)?,
                            state,
                            run_id: row.opt_text(2)?,
                        })
                    })
                    .transpose()
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

fn mark_stale_active_turn_for_continue(
    db: Arc<LocalDb>,
    active: ActiveTurnForContinue,
) -> Result<(), String> {
    run_db(async move {
        db.write(|conn| {
            let turn_id = active.turn_id.clone();
            let state = active.state.clone();
            let run_id = active.run_id.clone();
            Box::pin(async move {
                let now = chrono::Utc::now().timestamp();
                let target_state = match &state {
                    TurnState::Running => TurnState::Interrupted,
                    TurnState::Pending => TurnState::Cancelled,
                    _ => return Ok(()),
                };

                conn.execute(
                    "UPDATE turns
                     SET state = ?1,
                         ended_at = ?2,
                         updated_at = ?2
                     WHERE id = ?3
                       AND state = ?4",
                    params![
                        target_state.to_string(),
                        now,
                        turn_id.as_str(),
                        state.to_string()
                    ],
                )
                .await?;
                {
                    use cairn_db::stored_status::notifications as stored;
                    let _ =
                        stored::turn_state_written(conn, &turn_id, stored::FailureOwner::Operator)
                            .await?;
                }
                let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                    conn,
                    &turn_id,
                    cairn_db::stored_status::jobs::HeadTurn::Idle,
                    now,
                )
                .await?;
                conn.on_commit(cairn_db::admission_hint::evidence_changed);

                if let Some(run_id) = run_id.as_deref() {
                    conn.execute(
                        "UPDATE runs
                         SET status = 'crashed',
                             exit_reason = 'stale_continue_recovery',
                             exited_at = ?1,
                             updated_at = ?1
                         WHERE id = ?2
                           AND status IN ('starting', 'live', 'running', 'idle')",
                        params![now, run_id],
                    )
                    .await?;
                }

                Ok(())
            })
        })
        .await
        .map_err(|e| e.to_string())
    })
}

fn reconcile_stale_active_turn_for_continue(
    orch: &Orchestrator,
    job_id: &str,
    session_id: &str,
) -> Result<bool, String> {
    if orch
        .process_state
        .find_process_by_session(session_id)
        .is_some()
    {
        return Ok(false);
    }

    let owning_db = run_db({
        let dbs = orch.db.clone();
        let job_id = job_id.to_string();
        async move {
            cairn_core_base::routing::owning_db_for_job(&dbs, &job_id)
                .await
                .map_err(|e| e.to_string())
        }
    })?;
    let Some(active) = load_active_turn_for_continue(owning_db.clone(), job_id.to_string())? else {
        return Ok(false);
    };

    if active
        .run_id
        .as_deref()
        .and_then(|run_id| orch.process_state.get_current_turn_id(run_id))
        .is_some()
    {
        return Ok(false);
    }

    let turn_id = active.turn_id.clone();
    let run_id = active.run_id.clone();
    let state = active.state.clone();
    mark_stale_active_turn_for_continue(owning_db.clone(), active)?;
    log::warn!(
        "Recovered stale {} turn {} for job {} before continue",
        state,
        turn_id,
        job_id
    );
    let turn_change = run_db({
        let db = owning_db.clone();
        let turn_id = turn_id.clone();
        async move { Ok(crate::notify::turn_db_change_for_id(&db, &turn_id, "update").await) }
    })?;
    let _ = orch.services.emitter.emit("db-change", turn_change);
    if let Some(run_id) = run_id.as_deref() {
        let run_change = run_db({
            let db = owning_db.clone();
            let run_id = run_id.to_string();
            async move { Ok(crate::notify::run_db_change_for_id(&db, &run_id, "update").await) }
        })?;
        let _ = orch.services.emitter.emit("db-change", run_change);
    }
    Ok(true)
}

#[cfg(any(test, feature = "test-utils"))]
pub fn reconcile_stale_active_turn_for_continue_for_test(
    orch: &Orchestrator,
    job_id: &str,
    session_id: &str,
) -> Result<bool, String> {
    reconcile_stale_active_turn_for_continue(orch, job_id, session_id)
}

/// Fixtures this module's tests share with the resource-surface tests in cairn-resources.
#[cfg(any(test, feature = "test-utils"))]
#[cfg_attr(not(test), allow(unused_imports, dead_code))]
pub mod testing {

    use crate::agent_process::process::RunHandle;
    use cairn_core_base::db::DbState;

    use crate::orchestrator::Orchestrator;
    use cairn_core_base::services::testing::TestServicesBuilder;

    use cairn_core_base::storage::migrated_test_db;
    use cairn_core_base::storage::SearchIndex;
    use cairn_db::turso::params;
    use cairn_models::continuation::{prefix_cache_state, PrefixCacheState, ResumeBackend};

    use std::sync::{Arc, Mutex};

    pub fn test_orchestrator(db: cairn_core_base::storage::LocalDb) -> Orchestrator {
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            Arc::new(db),
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        Orchestrator::builder(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            root,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    /// Registers a process for each launch and serves its turn, so a cold
    /// continuation completes its admission without a real provider. Like the
    /// Claude backend, it writes the launch's opening line through a
    /// `ClaudeControl`, here into the stdin it holds.
    #[derive(Default)]
    pub struct RegisteringBackend(pub Arc<Mutex<Vec<u8>>>);

    impl crate::backends::AgentBackend for RegisteringBackend {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(
            &self,
        ) -> Result<Vec<cairn_models::types::catalog::DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &crate::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
        fn start_session(
            &self,
            config: crate::backends::SessionConfig,
            orch: &Orchestrator,
            _admitted: crate::backends::Admitted,
        ) -> Result<(), String> {
            use cairn_models::interface::session::SessionControl as _;
            let session_id = config.session_start.session_id().to_string();
            orch.process_state
                .register_process(
                    config.run_id.clone(),
                    RunHandle::test_handle(Some(&session_id), Some("j")),
                )
                .map_err(|error| error.to_string())?;
            cairn_models::session::claude::ClaudeControl::new(Box::new(CapturedStdin(
                self.0.clone(),
            )))
            .open_turn(&config.message_content, config.opening_author)
        }
    }

    #[cfg(test)]
    pub(crate) struct RefusingControl {
        pub open_error: &'static str,
        pub next_send_error: Option<&'static str>,
        pub delivered: Arc<Mutex<Vec<String>>>,
        pub receipt_reads: Arc<std::sync::atomic::AtomicUsize>,
    }

    #[cfg(test)]
    impl cairn_models::interface::session::SessionControl for RefusingControl {
        fn open_turn(
            &mut self,
            _: &crate::agent_process::stdin::MessageContent,
            author: cairn_models::interface::session::InputAuthor,
        ) -> Result<(), String> {
            assert_eq!(
                author,
                cairn_models::interface::session::InputAuthor::Operator
            );
            Err(self.open_error.into())
        }

        fn send(
            &mut self,
            input: &cairn_models::interface::session::SessionInput<'_>,
        ) -> Result<(), String> {
            assert_eq!(
                input.author,
                cairn_models::interface::session::InputAuthor::Operator
            );
            if let Some(reason) = self.next_send_error.take() {
                return Err(reason.into());
            }
            self.delivered
                .lock()
                .unwrap()
                .push(input.content.text.clone());
            Ok(())
        }

        fn interrupt(
            &mut self,
            _: cairn_models::interface::session::InterruptCause,
        ) -> Result<cairn_models::interface::session::InterruptDisposition, String> {
            panic!("refusal must not interrupt the control")
        }

        fn set_model(&mut self, _: &str) -> Result<(), String> {
            Ok(())
        }
        fn set_permission_mode(&mut self, _: &str) -> Result<(), String> {
            Ok(())
        }

        fn delivery_receipt(&self) -> Option<cairn_models::interface::rewind::DeliveryReceipt> {
            self.receipt_reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            None
        }

        fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
            self
        }
    }

    /// Assert the reason appears once on exactly the turn and run that refused
    /// it, rather than on an unbound event or a successor.
    #[cfg(test)]
    pub(crate) async fn assert_exact_delivery_refusal(
        orch: &Orchestrator,
        run_id: &str,
        turn_id: &str,
        reason: &str,
    ) {
        let db = &orch.db.local;
        assert_eq!(
            db.query_opt_text(
                "SELECT failure_reason FROM turns WHERE id=?1 AND run_id=?2 AND state='failed'",
                (turn_id.to_string(), run_id.to_string()),
            )
            .await
            .unwrap()
            .as_deref(),
            Some(reason),
        );
        let events = db
            .query_all(
                "SELECT turn_id, json_extract(data, '$.raw.error') FROM events
             WHERE run_id=?1 AND event_type='system:error'",
                (run_id.to_string(),),
                |row| {
                    use cairn_core_base::storage::RowExt as _;
                    Ok((row.opt_text(0)?, row.text(1)?))
                },
            )
            .await
            .unwrap();
        assert_eq!(
            events,
            vec![(Some(turn_id.to_string()), reason.to_string())]
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE turn_id=?1 AND event_type='result:success'",
                (turn_id.to_string(),),
            )
            .await
            .unwrap(),
            Some(0),
        );
    }

    /// A Claude job whose last turn completed and whose process is gone, so its
    /// next continuation launches cold through ordinary admission.
    pub async fn idle_cold_job(name: &str) -> Orchestrator {
        let orch = test_orchestrator(migrated_test_db(name).await);
        orch.db.local.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
               VALUES('j','p','i','running','builder','builder','sess-a','opus',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('sess-a','j','claude',NULL,'open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,started_at,start_mode,created_at,updated_at)
               VALUES('run-0','j','sess-a','exited',2,'fresh',1,3);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
               VALUES('turn-0','sess-a','run-0','j',1,'complete','initial',1,3,3);
             INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,parent_tool_use_id,created_at)
               VALUES('e-0','run-0','sess-a','turn-0',1,2,'user','{\"content\":\"start the work\"}',NULL,2);",
        )
        .await
        .unwrap();
        orch
    }

    /// A direct message to `j` from `sender_run_id` (`None` is a human), with
    /// the push its delivery creates.
    pub async fn direct_message(orch: &Orchestrator, id: &str, sender_run_id: Option<&str>) {
        orch.db
            .local
            .execute(
                "INSERT INTO messages(id,channel_type,channel_id,sender_run_id,sender_name,content,created_at) VALUES(?1,'direct',NULL,?2,'sender','please look',2)",
                params![id, sender_run_id],
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO message_recipients(message_id,position,recipient_job_id,recipient_run_id,created_at) VALUES(?1,0,'j','run-0',2)",
                params![id],
            )
            .await
            .unwrap();
        let operator_trigger = sender_run_id.is_none().then_some(id);
        let (orch, id, operator_trigger) = (
            orch.clone(),
            id.to_string(),
            operator_trigger.map(str::to_string),
        );
        tokio::task::spawn_blocking(move || {
            crate::messages::delivery::enqueue_direct_push_with_operator_trigger(
                &orch,
                "j",
                &id,
                crate::messages::queued::Delivery::Queue,
                operator_trigger.as_deref(),
            )
        })
        .await
        .unwrap()
        .unwrap();
    }

    /// Resume `j` cold and return its admission row's priority and the origin
    /// its prepared launch recorded.
    pub async fn continue_cold(
        orch: &Orchestrator,
        message: Option<&'static str>,
        resume: Option<super::ResumeContext>,
    ) -> (i64, String) {
        use cairn_core_base::storage::RowExt as _;
        let _backend =
            crate::orchestrator::session::install_orchestrator_test_session_backend(orch, || {
                Box::new(RegisteringBackend::default())
            });
        let launcher = orch.clone();
        tokio::task::spawn_blocking(move || {
            super::continue_job_impl(
                crate::execution::jobs::WakeCause::Addressed,
                &launcher,
                "j",
                message.map(super::ResumeMessage::authored),
                None,
                resume,
            )
        })
        .await
        .unwrap()
        .expect("the continuation is admitted");
        orch.db
            .local
            .query_opt(
                "SELECT r.priority, p.origin FROM runtime_admission_requests r JOIN prepared_ordinary_launches p USING(request_id) WHERE p.job_id='j' ORDER BY r.enqueue_seq DESC LIMIT 1",
                (),
                |row| Ok((row.i64(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
            .expect("a cold continuation enqueues an admission row")
    }

    /// Records every byte a test process's stdin receives.
    #[derive(Clone)]
    pub struct CapturedStdin(pub Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for CapturedStdin {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// The admission row of the job's newest prepared launch, once it has left
    /// the queue: its state and failure detail.
    pub async fn settled_admission(orch: &Orchestrator) -> (String, Option<String>) {
        use cairn_core_base::storage::RowExt as _;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            let row = orch
                .db
                .local
                .query_opt(
                    "SELECT r.state, r.failure_detail FROM runtime_admission_requests r JOIN prepared_ordinary_launches p USING(request_id) WHERE p.job_id='j' ORDER BY r.enqueue_seq DESC LIMIT 1",
                    (),
                    |row| Ok((row.text(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap()
                .expect("a cold continuation enqueues an admission row");
            if !["queued", "leased", "starting"].contains(&row.0.as_str()) {
                return row;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the launch never left admission: {row:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// A node with exactly one provider request on record, at `t = 0`. Later
    /// events are added by each test to say what does and does not refresh the
    /// prompt-cache horizon measured from it.
    pub async fn node_with_a_provider_request(
        name: &str,
    ) -> (Orchestrator, Arc<cairn_core_base::storage::LocalDb>) {
        let orch = test_orchestrator(migrated_test_db(name).await);
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id, project_id, status, node_name, uri_segment,
                              current_session_id, model, created_at, updated_at)
               VALUES('j','p','blocked','builder','builder','s1','opus',1,1);
             INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
               VALUES('s1','j','claude','native-thread-1','open',1,1,1);
             INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES('r1','j','s1','live',1,1);
             INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                parent_tool_use_id, created_at, input_tokens, output_tokens)
               VALUES('e-request','r1','s1',1,0,'assistant','{\"content\":\"working\"}',NULL,0,1200,300);",
        )
        .await
        .unwrap();
        (orch, db)
    }

    pub async fn node_with_a_rebuildable_prefix(
        name: &str,
    ) -> (Orchestrator, Arc<cairn_core_base::storage::LocalDb>) {
        let (orch, db) = node_with_a_provider_request(name).await;
        // Eight results past `COLD_RESEED_MIN_PREFIX_BYTES` together, so a cold
        // rebuild is priced on its ratio rather than refused on size.
        let body = "tool output line that a resumed conversation would re-send\n".repeat(480);
        let data = serde_json::json!({ "toolResult": body, "toolName": "run" }).to_string();
        for index in 0..8i64 {
            db.execute(
                "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                    parent_tool_use_id, created_at)
                 VALUES(?1, 'r1', 's1', ?2, 0, 'tool_result', ?3, NULL, 0)",
                params![format!("e-tool-{index}"), index + 10, data.clone()],
            )
            .await
            .unwrap();
        }
        (orch, db)
    }

    /// The prefix cache state this node's session is in at `now`, read the way
    /// the continuation path reads it — through the freshness query, not a value
    /// the test made up.
    pub async fn cache_state_at(
        db: &Arc<cairn_core_base::storage::LocalDb>,
        now: i64,
    ) -> PrefixCacheState {
        prefix_cache_state(
            ResumeBackend::from_key("claude"),
            super::load_last_provider_request_for_session(db.clone(), "s1".to_string())
                .await
                .unwrap()
                .map(|last| last.at),
            now,
        )
    }

    /// A job held at a provider limit and failed over: the session is now pinned
    /// to `acct-b`, while its last provider request, seconds ago, ran on
    /// `acct-a`. The held turn issued a tool call whose result is on record; a
    /// `heavy` transcript carries enough tool output for a digest to pay.
    pub async fn failed_over_node(
        name: &str,
        heavy: bool,
    ) -> (Orchestrator, Arc<cairn_core_base::storage::LocalDb>) {
        let orch = test_orchestrator(migrated_test_db(name).await);
        let db = orch.db.local.clone();
        let now = orch.services.clock.now();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
               VALUES('j','p','i','running','builder','builder','s1','opus',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,account_id,status,sequence,created_at,updated_at)
               VALUES('s1','j','claude','native-thread-1','acct-b','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,account_id,status,start_mode,created_at,updated_at)
               VALUES('r1','j','s1','acct-a','exited','resume',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,yield_reason,start_reason,created_at,updated_at)
               VALUES('held','s1','r1','j',1,'yielded','provider_limit','initial',1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
               VALUES('successor','s1','j',2,'held','pending','wait_resolved',1,1);
             UPDATE jobs SET current_turn_id='successor' WHERE id='j';",
        )
        .await
        .unwrap();
        let at = now - 5;
        let call = serde_json::json!({
            "content": "Reading the failing check first.",
            "toolUses": [{"id": "tu-held", "name": "run", "input": {"command": "bun run check:held-turn-marker"}}],
        });
        let body = if heavy {
            // On its own past `COLD_RESEED_MIN_PREFIX_BYTES`, so the rebuild is
            // priced on its ratio rather than refused on size.
            "held-turn tool output a resumed conversation would re-send\n".repeat(3_000)
        } else {
            "held-turn tool output\n".to_string()
        } + "Exit code: 0";
        let result =
            serde_json::json!({"toolResult": body, "toolName": "run", "toolUseId": "tu-held"});
        let rows = [
            (
                "e-user",
                "user",
                serde_json::json!({"content": "fix the failing check"}),
                None,
            ),
            ("e-call", "assistant", call, Some(1200)),
            ("e-result", "tool_result", result.clone(), None),
        ];
        for (sequence, (id, kind, data, tokens)) in rows.into_iter().enumerate() {
            db.execute(
                "INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data,
                                    parent_tool_use_id, created_at, input_tokens, output_tokens)
                 VALUES(?1, 'r1', 's1', 'held', ?2, ?3, ?4, ?5, NULL, ?3, ?6, ?6)",
                params![id, sequence as i64, at, kind, data.to_string(), tokens],
            )
            .await
            .unwrap();
        }
        if heavy {
            for index in 0..8i64 {
                db.execute(
                    "INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data,
                                        parent_tool_use_id, created_at)
                     VALUES(?1, 'r1', 's1', 'held', ?2, ?3, 'tool_result', ?4, NULL, ?3)",
                    params![format!("e-bulk-{index}"), index + 10, at, result.to_string()],
                )
                .await
                .unwrap();
            }
        }
        (orch, db)
    }

    pub fn hold_resolution(answers_open_tool_call: bool) -> super::ResumeContext {
        super::ResumeContext {
            preclaimed_successor_turn_id: Some("successor".to_string()),
            suppress_user_event: true,
            suppress_self_suspend_note: true,
            answers_open_tool_call,
            ..Default::default()
        }
    }

    pub async fn session_boundaries(
        db: &cairn_core_base::storage::LocalDb,
    ) -> Vec<serde_json::Value> {
        db.query_all(
            "SELECT data FROM events WHERE event_type = 'system:session_boundary' ORDER BY created_at, sequence",
            (),
            |row| cairn_core_base::storage::RowExt::text(row, 0),
        )
        .await
        .unwrap()
        .into_iter()
        .map(|data| serde_json::from_str::<serde_json::Value>(&data).unwrap()["raw"].clone())
        .collect()
    }

    pub async fn current_session(db: &cairn_core_base::storage::LocalDb) -> String {
        db.query_opt_text("SELECT current_session_id FROM jobs WHERE id = 'j'", ())
            .await
            .unwrap()
            .unwrap()
    }

    pub fn prepared(preparation: super::super::JobPreparation) -> Box<super::super::PreparedJob> {
        match preparation {
            super::super::JobPreparation::Prepared(prepared) => prepared,
            super::super::JobPreparation::AlreadyLaunching { run_id } => {
                panic!("expected a prepared launch; run {run_id} already owns it")
            }
            super::super::JobPreparation::HeldForReservation { reason } => {
                panic!("expected a prepared launch; it was held: {reason}")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    pub use super::testing::*;
    use super::{authored_resume_text, join_resume_messages, ResumeMessage};

    /// A Claude fork replays its source's record, so it is chosen only while
    /// that record is in one of Cairn's stores; a Codex parent keeps forking
    /// whatever the Claude stores hold, and a refused fork's boundary says why.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_claude_fork_needs_its_transcript_on_disk() {
        const SOURCE: &str = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
        let orch = test_orchestrator(
            cairn_core_base::storage::migrated_test_db("fork-source-present").await,
        );
        let db = orch.db.local.clone();
        for (id, backend) in [("claude-parent", "claude"), ("codex-parent", "codex")] {
            db.execute(
                "INSERT INTO sessions(id,chat_id,backend,status,terminal_reason,sequence,created_at,updated_at,closed_at,backend_id)
                 VALUES(?1,'c',?2,'closed','issue_merged',1,1,1,1,?3)",
                cairn_db::turso::params![id, backend, SOURCE],
            )
            .await
            .unwrap();
        }
        let claude = crate::sessions::queries::get(&db, "claude-parent")
            .await
            .unwrap();
        let codex = crate::sessions::queries::get(&db, "codex-parent")
            .await
            .unwrap();

        assert!(!super::fork_source_present(&orch, &claude, SOURCE));
        assert!(super::fork_source_present(&orch, &codex, SOURCE));

        let root = orch.credential_store_handle().config_dir().to_path_buf();
        assert!(!root.as_os_str().is_empty());
        let project = cairn_common::claude_stores::claude_transcript_stores(&root)[0].join("-work");
        std::fs::create_dir_all(&project).unwrap();
        std::fs::write(project.join(format!("{SOURCE}.jsonl")), "{}\n").unwrap();
        assert!(super::fork_source_present(&orch, &claude, SOURCE));

        let outcome = super::ReseedOutcome {
            new_session_id: "successor".into(),
            seed_content: "seed".into(),
        };
        let missing = super::closed_work_boundary("claude".into(), &outcome, true).raw();
        assert_eq!(missing["kind"], "digest_reseed");
        assert_eq!(missing["reason"], "transcript_missing");
        let plain = super::closed_work_boundary("claude".into(), &outcome, false).raw();
        assert!(plain.get("reason").is_none());
    }
    #[test]
    fn held_context_preserves_forced_recovery_and_retry_supersession() {
        let context = super::ResumeContext {
            supersede_pending_retry: true,
            carried_thread_message_id: Some("opening".into()),
            ..Default::default()
        };
        let intent = super::ContinuationIntent::ForceDigestReseed {
            reason: Some("session_unresolvable".into()),
        };
        // A thread opening's message survives the hold; a person nobody
        // verified brings no operator goal, and a hold without one stays the
        // payload it always was.
        let unattributed = serde_json::to_value(super::HeldContinuation::capture(
            Some(ResumeMessage::authored("hello")),
            Some(&super::ResumeContext::default()),
            &super::ContinuationIntent::Normal,
            super::WakeCause::System,
        ))
        .unwrap();
        assert!(unattributed.get("carried_thread_message_id").is_none());
        let held = super::HeldContinuation::capture(
            Some(ResumeMessage::cairn("reseed")),
            Some(&context),
            &intent,
            super::WakeCause::System,
        );
        let decoded: super::HeldContinuation =
            serde_json::from_str(&serde_json::to_string(&held).unwrap()).unwrap();
        assert_eq!(decoded.message_cites.as_deref(), Some(""));
        // A hold joining Cairn's notice with authored words keeps, across its
        // serialization, only the authored part to resolve.
        let (text, cites) = join_resume_messages(
            ResumeMessage::cairn("Denied by cairn://p/prj/1/1/parent: a write"),
            ResumeMessage::authored("compare with cairn://p/prj/3"),
        );
        let mixed: super::HeldContinuation = serde_json::from_str(
            &serde_json::to_string(&super::HeldContinuation::capture(
                Some(ResumeMessage {
                    text: &text,
                    cites: &cites,
                }),
                None,
                &super::ContinuationIntent::Normal,
                super::WakeCause::System,
            ))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(mixed.message.as_deref(), Some(text.as_str()));
        assert_eq!(
            mixed.message_cites.as_deref(),
            Some("compare with cairn://p/prj/3")
        );
        assert!(decoded.force_digest_reseed);
        assert!(decoded.supersede_pending_retry);
        assert_eq!(
            decoded.reseed_reason.as_deref(),
            Some("session_unresolvable")
        );
        assert_eq!(decoded.message.as_deref(), Some("reseed"));
        assert_eq!(
            decoded.carried_thread_message_id.as_deref(),
            Some("opening")
        );
        assert!(decoded.operator_goal.is_none());
    }
    use super::{
        apply_reseed_seed, assemble_resume_prompt, build_reseed_seed_content,
        ensure_reused_process_account, ensure_reused_process_model, previous_turn_end_for_resume,
        push_job_coordinate, resolve_resume_trigger, PendingLaunchTurnGuard, PushJobCoordinate,
        ReseedOutcome, ReuseDecision, SessionBoundary, SYNTHETIC_CONTINUATION_PROMPT,
    };
    use crate::agent_process::process::{AgentProcessState, RunHandle, RunOccupancy};
    use crate::orchestrator::Orchestrator;
    use crate::sessions::queries::RotationReason;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::migrated_test_db;
    use cairn_core_base::storage::SearchIndex;
    use cairn_db::turso::params;
    use cairn_models::continuation::{decide_continue_action, ContinueAction, PrefixCacheState};
    use std::sync::{Arc, Mutex};
    #[test]
    fn process_loss_resume_prompt_includes_stop_answers_but_warm_stop_does_not() {
        use crate::orchestrator::lifecycle::{
            PROCESS_LOST_REASON, USER_STOP_AFTER_WRITE_EFFECT_REASON, USER_STOP_REASON,
        };
        let db = super::run_db(async {
            let db = Arc::new(migrated_test_db("mixed-loss-resume-note").await);
            db.execute_script(
                "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
                 INSERT INTO jobs(id,project_id,status,current_session_id,created_at,updated_at) VALUES('j','p','idle','s',1,1);
                 INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('s','j','codex','open',1,1,1);
                 INSERT INTO runs(id,job_id,project_id,session_id,status,created_at,updated_at) VALUES('r','j','p','s','exited',1,2);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,end_reason,started_at,ended_at,created_at,updated_at)
                 VALUES('t','s','r','j',1,'interrupted','initial','provider_failure',1,2,1,2);"
            ).await.map_err(|e| e.to_string())?;
            Ok::<_, String>(db)
        }).unwrap();
        // These are the durable answers left by the settlement-mutex orderings.
        // Exercise the launch consumer, not just the lower-level list renderer.
        for (end_reason, read_reason, expect_note) in [
            ("provider_failure", PROCESS_LOST_REASON, true),
            ("provider_failure", USER_STOP_REASON, true),
            ("user_stop", USER_STOP_REASON, false),
            ("user_stop", PROCESS_LOST_REASON, true),
        ] {
            let setup_db = db.clone();
            super::run_db(async move {
                setup_db.execute("UPDATE turns SET end_reason=?1 WHERE id='t'", (end_reason,))
                    .await.map_err(|e| e.to_string())?;
                setup_db.execute("DELETE FROM events WHERE run_id='r'", ())
                    .await.map_err(|e| e.to_string())?;
                let events = [
                    ("assistant", serde_json::json!({
                        "eventType":"assistant", "isError":false,
                        "toolUses":[
                            {"id":"run-call","name":"run","input":{"commands":[{"command":"echo run-marker"}]}},
                            {"id":"read-call","name":"read","input":{"paths":["file:read-marker"]}},
                            {"id":"write-call","name":"write","input":{"changes":[{"target":"file:write-marker"}]}}
                        ]
                    })),
                    ("tool_result", serde_json::json!({
                        "eventType":"tool_result", "isError":true, "toolUseId":"run-call",
                        "toolName":"run", "toolResult":"Run interrupted by user stop.",
                        "raw":{"synthetic":true,"reason":USER_STOP_REASON}
                    })),
                    ("tool_result", serde_json::json!({
                        "eventType":"tool_result", "isError":true, "toolUseId":"read-call",
                        "toolName":"read", "toolResult":"Read answer-marker.",
                        "raw":{"synthetic":true,"reason":read_reason}
                    })),
                    ("tool_result", serde_json::json!({
                        "eventType":"tool_result", "isError":false, "toolUseId":"write-call",
                        "toolName":"write", "toolResult":"Applied write-marker; do not retry.",
                        "raw":{"synthetic":true,"reason":USER_STOP_AFTER_WRITE_EFFECT_REASON}
                    })),
                ];
                for (index, (kind, data)) in events.into_iter().enumerate() {
                    setup_db.execute(
                        "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
                         VALUES(?1,'r','s','t',?2,1,?3,?4,1)",
                        params![format!("event-{index}"), index as i64 + 1, kind, data.to_string()],
                    ).await.map_err(|e| e.to_string())?;
                }
                Ok::<_, String>(())
            }).unwrap();
            let head = super::restart_head_turn(&db, "j").unwrap();
            let target = super::restart_note_turn_id(&db, "j", head.as_ref());
            assert_eq!(target.as_deref(), Some("t"));
            let setup_db = db.clone();
            super::run_db(async move {
                setup_db.execute_script(
                    "INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,updated_at)
                     VALUES('successor','s','j',2,'pending','followup',3,3);
                     UPDATE jobs SET current_turn_id='successor' WHERE id='j';"
                ).await.map_err(|e| e.to_string())?;
                Ok::<_, String>(())
            }).unwrap();
            assert!(super::restart_resume_note(&db, "j").is_none());
            let note = super::restart_resume_note_for_turn(&db, "j", target);
            let setup_db = db.clone();
            super::run_db(async move {
                setup_db
                    .execute_script(
                        "UPDATE jobs SET current_turn_id='t' WHERE id='j';
                     DELETE FROM turns WHERE id='successor';",
                    )
                    .await
                    .map_err(|e| e.to_string())?;
                Ok::<_, String>(())
            })
            .unwrap();
            assert_eq!(note.is_some(), expect_note, "{end_reason}/{read_reason}");
            let prompt = assemble_resume_prompt(note.as_deref(), None, "Continue now.", None, None);
            if expect_note {
                assert!(prompt.starts_with(super::PROCESS_LOST_RESUME_NOTE));
                assert!(prompt.contains("file:read-marker"));
                assert!(prompt.contains("Read answer-marker."));
                if end_reason != "user_stop" {
                    for text in [
                        "run-marker",
                        "Run interrupted by user stop.",
                        "write-marker",
                        "Applied write-marker; do not retry.",
                    ] {
                        assert!(prompt.contains(text), "missing {text}: {prompt}");
                    }
                } else {
                    assert!(!prompt.contains("run-marker"));
                    assert!(!prompt.contains("write-marker"));
                }
                assert!(prompt.ends_with("Continue now."));
            } else {
                assert_eq!(prompt, "Continue now.");
            }
        }
    }
    #[test]
    fn session_boundary_payloads_use_the_transcript_contract() {
        let boundaries = [
            SessionBoundary::provider_change("codex".into(), "claude".into(), Some("fable"), 100),
            SessionBoundary::digest_reseed("claude".into(), 200),
            SessionBoundary::native_resume(Some("opus"), Some("claude")),
            SessionBoundary::fresh(Some("gpt-5.6-sol"), Some("codex")),
        ];
        let kinds: Vec<_> = boundaries
            .iter()
            .map(|boundary| boundary.raw()["kind"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            kinds,
            [
                "provider_change",
                "digest_reseed",
                "native_resume_new_process",
                "fresh",
            ]
        );
        assert_eq!(boundaries[0].raw()["model"], "fable");
        assert_eq!(boundaries[1].raw()["seedBytes"], 200);
        // A reason is written only where one was given, so every existing
        // boundary payload stays byte-identical.
        for boundary in &boundaries {
            assert!(boundary.raw().get("reason").is_none());
        }
    }
    #[tokio::test(flavor = "current_thread")]
    async fn precreated_successor_is_live_during_prologue_and_cancelled_on_launch_failure() {
        let orch = test_orchestrator(migrated_test_db("precreated-successor-rollback").await);
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,current_session_id,created_at,updated_at)
               VALUES('j','p','running','s',1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('s','j','claude','open',1,1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
               VALUES('predecessor','s','j',1,'complete','initial',1,2,2);
             UPDATE jobs SET current_turn_id='predecessor' WHERE id='j';",
        )
        .await
        .unwrap();

        let successor = super::create_followup_turn(
            &orch,
            "s",
            "j",
            false,
            crate::models::TurnStartReason::FollowUp,
        )
        .unwrap();
        assert!(crate::messages::delivery::head_turn_active_sync(&db, "j"));
        let head = crate::turns::queries::get_head_turn(&db, "j")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head.id, successor);
        assert_eq!(head.state, crate::models::TurnState::Pending);

        orch.process_state
            .register_process(
                "r".to_string(),
                RunHandle::test_handle(Some("s"), Some("j")),
            )
            .unwrap();
        orch.process_state.transition_to_active("r");
        orch.process_state.begin_turn("r", &successor);
        {
            let mut guard = PendingLaunchTurnGuard {
                orch: &orch,
                db: db.clone(),
                turn_id: Some(successor.clone()),
                run_id: None,
                inserted_run_id: None,
                wrote_running_job_id: None,
                unwind_preclaimed: None,
                refusal: None,
                launch_guard: None,
            };
            guard.started("r");
        }
        assert_eq!(
            orch.process_state.get_occupancy("r"),
            Some(RunOccupancy::Idle),
            "a failed launch must return the process to warm occupancy"
        );
        let head = crate::turns::queries::get_head_turn(&db, "j")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(head.id, successor);
        assert_eq!(head.state, crate::models::TurnState::Cancelled);
        assert!(!crate::messages::delivery::head_turn_active_sync(&db, "j"));
    }
    /// The cairn/4710/4742/4908 leak: a push arriving seconds after a merge
    /// nudged a `complete` builder whose session the merge had closed. The launch
    /// refused, but only after writing a follow-up turn and `running`. Refused
    /// now, it writes nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_closed_session_refuses_before_writing_a_turn_or_running() {
        let orch = test_orchestrator(migrated_test_db("closed-session-refusal").await);
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,merged_at,created_at,updated_at) VALUES('i','p',1,'I','merged','merged','none',1,1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,current_session_id,created_at,updated_at) VALUES('j','p','i','complete','s',1,1);
             INSERT INTO sessions(id,job_id,backend,status,terminal_reason,sequence,created_at,updated_at) VALUES('s','j','claude','closed','issue_merged',1,1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at) VALUES('t','s','j',1,'complete','initial',1,2,2);",
        )
        .await
        .unwrap();

        super::continue_job_impl(
            crate::execution::jobs::WakeCause::Addressed,
            &orch,
            "j",
            None,
            None,
            None,
        )
        .expect_err("a closed session takes no turn");

        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM turns WHERE job_id = 'j'", ())
                .await
                .unwrap(),
            Some(1),
            "no follow-up turn is written for a refused launch"
        );
        assert_eq!(
            db.query_opt_text("SELECT status FROM jobs WHERE id = 'j'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("complete"),
            "a refused launch never writes the job running"
        );
    }
    /// A cancelled job seeded with the shape older builds left behind: its
    /// current session still `open`, with `session_status`/`terminal_reason`
    /// overriding that when given.
    async fn cancelled_job(
        file: &str,
        session_status: &str,
        terminal_reason: Option<&str>,
    ) -> (Orchestrator, Arc<cairn_core_base::storage::LocalDb>) {
        let orch = test_orchestrator(migrated_test_db(file).await);
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,merged_at,created_at,updated_at) VALUES('i','p',1,'I','merged','merged','none',1,1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,current_session_id,created_at,updated_at) VALUES('j','p','i','cancelled','s',1,1);
             INSERT INTO turns(id,session_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at) VALUES('t','s','j',1,'interrupted','initial',1,2,2);",
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO sessions(id,job_id,backend,status,terminal_reason,sequence,created_at,updated_at)
             VALUES('s','j','claude',?1,?2,1,1,1)",
            params![session_status, terminal_reason],
        )
        .await
        .unwrap();
        (orch, db)
    }
    /// The funnel's Running write refuses Cancelled to Running, but a failed
    /// write there is only logged, so a cancelled job holding an open session
    /// used to launch anyway. The shared predicate refuses it first, and nothing
    /// is written.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_job_with_an_open_session_is_refused_before_any_write() {
        let (orch, db) = cancelled_job("cancelled-open-session-refusal", "open", None).await;

        super::continue_job_impl(
            crate::execution::jobs::WakeCause::Addressed,
            &orch,
            "j",
            Some(super::ResumeMessage::authored("carry on")),
            None,
            None,
        )
        .expect_err("a cancelled job takes no turn");

        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM turns WHERE job_id = 'j'", ())
                .await
                .unwrap(),
            Some(1),
            "no follow-up turn is written for a refused launch"
        );
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM runs WHERE job_id = 'j'", ())
                .await
                .unwrap(),
            Some(0),
            "no run is launched"
        );
        assert_eq!(
            db.query_opt_text("SELECT status FROM jobs WHERE id = 'j'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("cancelled"),
            "the job stays cancelled"
        );
    }
    /// An empty digest rendering is not an empty history. Only a successful read
    /// that found no event rows may rotate a session without a seed.
    #[test]
    fn a_thread_with_no_rows_rotates_without_a_seed() {
        assert!(matches!(
            super::thread_seed_refusal("no transcript".into(), Ok(false)),
            super::ComposeRefusal::NoTranscript
        ));
        assert!(matches!(
            super::thread_seed_refusal("unreadable".into(), Ok(true)),
            super::ComposeRefusal::Failed(error) if error == "unreadable"
        ));
        assert!(matches!(
            super::thread_seed_refusal("unreadable".into(), Err("db".into())),
            super::ComposeRefusal::Failed(_)
        ));
    }
    #[test]
    fn only_a_proven_empty_history_rotates_without_a_seed() {
        assert!(matches!(
            super::empty_digest_refusal(Ok(false)),
            super::ComposeRefusal::NoTranscript
        ));
        assert!(matches!(
            super::empty_digest_refusal(Ok(true)),
            super::ComposeRefusal::Failed(_)
        ));
        assert!(matches!(
            super::empty_digest_refusal(Err("database is locked".to_string())),
            super::ComposeRefusal::Failed(_)
        ));
    }
    /// Archiving drains a job's hot events into its history pack. The job still
    /// has a transcript, so an empty digest of it must read as a failure to
    /// render, never as an empty history that rotates without a seed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_archived_job_is_never_read_as_an_empty_history() {
        use cairn_core_base::storage::history_pack::testing::{
            archive_for_test, publish_for_test, resolve_fixture_issue, seed_fixture_execution,
        };

        let db =
            Arc::new(cairn_core_base::storage::migrated_test_db("digest-archived-history").await);
        seed_fixture_execution(&db, "digest-archived-history").await;
        resolve_fixture_issue(&db, 1).await;
        publish_for_test(&db, "exec-1").await;
        let exists = |job: &'static str| {
            let db = db.clone();
            async move {
                tokio::task::spawn_blocking(move || super::job_event_rows_exist(&db, job))
                    .await
                    .unwrap()
            }
        };
        assert_eq!(exists("job-1").await, Ok(true));
        assert_eq!(exists("no-such-job").await, Ok(false));

        archive_for_test(&db).await;
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM events", ())
                .await
                .unwrap(),
            Some(0),
            "the real evictor drained the job's events"
        );
        assert_eq!(exists("job-1").await, Ok(true));
        assert_eq!(exists("no-such-job").await, Ok(false));
    }
    /// An operator's composer send to an idle session is admitted ahead of
    /// background work, and its prepared launch says why.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_operator_message_to_an_idle_cold_session_enqueues_urgent() {
        let orch = idle_cold_job("origin-operator-composer").await;
        super::enqueue_continuation_message(&orch.db.local, "j", "please look", None).unwrap();
        assert_eq!(
            continue_cold(&orch, None, None).await,
            (1, "operator".to_string())
        );
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_agent_to_agent_message_enqueues_ordinary() {
        let orch = idle_cold_job("origin-peer-message").await;
        direct_message(&orch, "m-peer", Some("peer-run")).await;
        assert_eq!(
            continue_cold(&orch, None, None).await,
            (0, "background".to_string())
        );
    }
    /// A resume whose pushes cannot be rendered still delivers them, each as
    /// its canonical address, and never opens on the contentless continuation.
    /// This test binary's resource port panics on any call, so the direct
    /// message's references block panics mid-render.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_push_that_cannot_render_is_delivered_as_its_address() {
        use cairn_core_base::storage::RowExt as _;
        let orch = idle_cold_job("push-render-fallback").await;
        direct_message(&orch, "m-peer", Some("peer-run")).await;
        let content_ref = orch
            .db
            .local
            .query_text(
                "SELECT content_ref FROM attention_pushes WHERE recipient='j' AND key='direct:m-peer'",
                (),
            )
            .await
            .unwrap()
            .expect("the direct message queued its push");

        continue_cold(&orch, None, None).await;

        let (turn_id, prompt) = orch
            .db
            .local
            .query_opt(
                "SELECT turn_id, prompt FROM prepared_ordinary_launches WHERE job_id='j'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
            .expect("the continuation prepared its launch");
        assert!(
            prompt.contains(&format!("Attention update (wake): {content_ref}")),
            "{prompt}"
        );
        assert!(!prompt.contains(SYNTHETIC_CONTINUATION_PROMPT), "{prompt}");
        let continuations = orch
            .db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE turn_id=?1 AND event_type='user:continuation'",
                params![turn_id.clone()],
            )
            .await
            .unwrap();
        assert_eq!(continuations, Some(0));
        let carrying_turn = orch
            .db
            .local
            .query_text(
                "SELECT e.turn_id FROM attention_pushes p JOIN events e ON e.id=p.delivered_event_id
                  WHERE p.key='direct:m-peer' AND e.event_type='attention:briefing'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            carrying_turn,
            Some(turn_id),
            "the push is stamped to this turn"
        );
    }
    /// The turn-end idle flush owns a rousing push left pending on an idle job:
    /// it resumes the job, and the new turn carries and stamps the push.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_idle_flush_resumes_a_job_with_a_pending_rousing_push() {
        use cairn_core_base::storage::RowExt as _;
        let orch = idle_cold_job("idle-flush-redelivers").await;
        direct_message(&orch, "m-peer", Some("peer-run")).await;
        let _backend =
            crate::orchestrator::session::install_orchestrator_test_session_backend(&orch, || {
                Box::new(RegisteringBackend::default())
            });
        let flusher = orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::messages::delivery::flush_pending_directs_on_idle(&flusher, "run-0")
        })
        .await
        .unwrap()
        .expect("the flush resumes the idle job");

        let (turn_id, prompt) = orch
            .db
            .local
            .query_opt(
                "SELECT turn_id, prompt FROM prepared_ordinary_launches WHERE job_id='j'",
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
            .expect("the flush prepared a successor launch");
        assert_ne!(turn_id, "turn-0");
        assert!(prompt.contains("Attention update (wake): "), "{prompt}");
        let carrying_turn = orch
            .db
            .local
            .query_text(
                "SELECT e.turn_id FROM attention_pushes p JOIN events e ON e.id=p.delivered_event_id
                  WHERE p.key='direct:m-peer' AND e.event_type='attention:briefing'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(carrying_turn, Some(turn_id));
    }
    /// The same ownership on the warm path: an idle job whose process is still
    /// alive is resumed in that process, and the push reaches its stdin.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_idle_flush_delivers_a_pending_rousing_push_to_the_warm_process() {
        let orch = test_orchestrator(migrated_test_db("idle-flush-warm").await);
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,node_name,uri_segment,current_session_id,model,created_at,updated_at)
               VALUES('j','p','running','builder','builder','s1','opus',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('s1','j','claude','native-thread-1','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,started_at,created_at,updated_at)
               VALUES('run-0','j','s1','live',1,1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,ended_at,updated_at)
               VALUES('t0','s1','run-0','j',1,'complete','initial',1,1,2,2);
             UPDATE jobs SET current_turn_id='t0' WHERE id='j';",
        )
        .await
        .unwrap();
        let stdin = Arc::new(Mutex::new(Vec::new()));
        {
            let mut processes = orch.process_state.processes.lock().unwrap();
            let mut handle = RunHandle::new(
                Arc::new(Mutex::new(None)),
                Arc::new(Mutex::new(Some(
                    cairn_models::session::claude::ClaudeControl::boxed(Box::new(CapturedStdin(
                        stdin.clone(),
                    ))),
                ))),
                Some("s1".to_string()),
                Some("j".to_string()),
            );
            handle.transition_to_warm();
            handle.model = Some("opus".to_string());
            handle.backend = Some("claude".to_string());
            processes.register("run-0".to_string(), handle);
        }
        direct_message(&orch, "m-peer", Some("peer-run")).await;
        let content_ref = db
            .query_text(
                "SELECT content_ref FROM attention_pushes WHERE key='direct:m-peer'",
                (),
            )
            .await
            .unwrap()
            .expect("the direct message queued its push");

        let flusher = orch.clone();
        tokio::task::spawn_blocking(move || {
            crate::messages::delivery::flush_pending_directs_on_idle(&flusher, "run-0")
        })
        .await
        .unwrap()
        .expect("the flush resumes the idle job");

        let successor = orch
            .process_state
            .get_current_turn_id("run-0")
            .expect("the flush resumed the warm run");
        assert_ne!(successor, "t0");
        assert_eq!(
            orch.process_state.get_occupancy("run-0"),
            Some(RunOccupancy::ServingTurn(successor.clone()))
        );
        let written = String::from_utf8(stdin.lock().unwrap().clone()).unwrap();
        assert!(
            written.contains(&format!("Attention update (wake): {content_ref}")),
            "{written}"
        );
        // This job has no issue, so its briefing carries no operator-visible
        // item and the carrying event is the internal `attention:delivery`
        // (`push_event_type`); either way it is the event that carried the push.
        let carrying_turn = db
            .query_text(
                "SELECT e.turn_id FROM attention_pushes p JOIN events e ON e.id=p.delivered_event_id
                  WHERE p.key='direct:m-peer'
                    AND e.event_type IN ('attention:briefing','attention:delivery')",
                (),
            )
            .await
            .unwrap();
        assert_eq!(carrying_turn, Some(successor));
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn operator_delivery_refusal_leaves_the_warm_process_ready_for_the_next_message() {
        use std::sync::atomic::Ordering;

        for (leave_goal_untouched, reason) in [
            (true, "ordinary warm send refused this prompt"),
            (false, "goal-handled warm send refused this prompt"),
        ] {
            let orch =
                idle_cold_job(&format!("warm-delivery-refusal-{leave_goal_untouched}")).await;
            let db = &orch.db.local;
            db.execute_script(
                "UPDATE runs SET status='live' WHERE id='run-0';
                 UPDATE sessions SET backend_id='native-0' WHERE id='sess-a';
                 UPDATE jobs SET current_turn_id='turn-0' WHERE id='j';",
            )
            .await
            .unwrap();
            let delivered = Arc::new(Mutex::new(Vec::new()));
            let receipt_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let mut handle = RunHandle::new(
                Arc::new(Mutex::new(None)),
                Arc::new(Mutex::new(Some(Box::new(RefusingControl {
                    open_error: "unexpected cold open",
                    next_send_error: Some(reason),
                    delivered: delivered.clone(),
                    receipt_reads: receipt_reads.clone(),
                })))),
                Some("sess-a".to_string()),
                Some("j".to_string()),
            );
            handle.transition_to_warm();
            handle.model = Some("opus".to_string());
            handle.backend = Some("claude".to_string());
            orch.process_state
                .register_process("run-0".into(), handle)
                .unwrap();
            let identity = orch
                .process_state
                .capture_process_identity("run-0")
                .unwrap();

            let attempt = |message: &'static str| {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || {
                    super::continue_job_impl(
                        super::WakeCause::Addressed,
                        &orch,
                        "j",
                        Some(ResumeMessage::authored(message)),
                        None,
                        Some(super::ResumeContext {
                            leave_goal_untouched,
                            goal_reactivation: Some(super::GoalReactivation::explicit_resume(None)),
                            ..Default::default()
                        }),
                    )
                })
            };
            assert_eq!(attempt("refuse this").await.unwrap().unwrap_err(), reason);
            let refused = db
                .query_opt_text(
                    "SELECT turn_id FROM events WHERE run_id='run-0' AND event_type='user'
                 AND json_extract(data, '$.content')='refuse this'",
                    (),
                )
                .await
                .unwrap()
                .expect("the operator prompt has an exact turn");
            assert_exact_delivery_refusal(&orch, "run-0", &refused, reason).await;
            assert_eq!(receipt_reads.load(Ordering::SeqCst), 0);
            assert!(delivered.lock().unwrap().is_empty());
            assert_eq!(
                orch.process_state.get_occupancy("run-0"),
                Some(RunOccupancy::Idle)
            );
            assert_eq!(
                db.query_opt_text("SELECT head_turn FROM jobs WHERE id='j'", ())
                    .await
                    .unwrap()
                    .as_deref(),
                Some("idle"),
            );

            let run = attempt("try again").await.unwrap().unwrap();
            assert_eq!(run.id, "run-0");
            assert_eq!(
                orch.process_state.capture_process_identity("run-0"),
                Some(identity)
            );
            assert_eq!(receipt_reads.load(Ordering::SeqCst), 1);
            assert!(delivered.lock().unwrap()[0].contains("try again"));
            assert_exact_delivery_refusal(&orch, "run-0", &refused, reason).await;
        }
    }

    /// A resume that cannot read its pending pushes fails before stamping
    /// anything, rather than opening on the contentless continuation.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_resume_that_cannot_read_its_pushes_is_refused() {
        let orch = idle_cold_job("push-read-failure").await;
        orch.db
            .local
            .execute_script("DROP TABLE attention_pushes;")
            .await
            .unwrap();
        let _backend =
            crate::orchestrator::session::install_orchestrator_test_session_backend(&orch, || {
                Box::new(RegisteringBackend::default())
            });
        let launcher = orch.clone();
        let error = tokio::task::spawn_blocking(move || {
            super::continue_job_impl(
                crate::execution::jobs::WakeCause::Addressed,
                &launcher,
                "j",
                None,
                None,
                None,
            )
        })
        .await
        .unwrap()
        .expect_err("a resume that cannot read its queue does not launch");
        assert!(
            error.contains("could not read pending attention"),
            "{error}"
        );
        let refused = orch
            .db
            .local
            .query_opt_i64(
                "SELECT COUNT(*) FROM turns WHERE job_id='j' AND state='cancelled' AND end_reason='launch_refused'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(refused, Some(1));
        let stored = orch
            .db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM events WHERE turn_id <> 'turn-0'", ())
            .await
            .unwrap();
        assert_eq!(stored, Some(0), "no continuation or carrying event");
    }
    /// A machinery resume (an owned-wait resolution, a delegation result) carries
    /// its text in memory. Carrying a message does not make it the operator's.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_machinery_resume_carrying_a_message_enqueues_ordinary() {
        let orch = idle_cold_job("origin-machinery-resume").await;
        assert_eq!(
            continue_cold(
                &orch,
                Some("the wait resolved"),
                Some(super::ResumeContext {
                    suppress_user_event: true,
                    ..Default::default()
                }),
            )
            .await,
            (0, "background".to_string())
        );
    }
    /// cairn/5050: an automatic retry reserves its turn `running` before it
    /// launches, so an operator message arriving meanwhile queues as steering
    /// instead of launching the same turn again. A retry whose process is gone
    /// launches cold through admission, which must start the turn the retry
    /// reserved rather than withdraw it as no longer launchable.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cold_automatic_retry_starts_the_turn_it_reserved() {
        use cairn_core_base::storage::RowExt as _;
        let orch = idle_cold_job("cold-automatic-retry").await;
        orch.db
            .local
            .execute("UPDATE turns SET state='interrupted' WHERE id='turn-0'", ())
            .await
            .unwrap();
        let claimer = orch.clone();
        let retry = tokio::task::spawn_blocking(move || {
            crate::execution::jobs::claim_retry_successor_if_head_matches(
                &claimer,
                claimer.db.local.clone(),
                "j",
                "sess-a",
                "turn-0",
            )
        })
        .await
        .unwrap()
        .unwrap()
        .expect("an interrupted head takes a retry");
        let _backend =
            crate::orchestrator::session::install_orchestrator_test_session_backend(&orch, || {
                Box::new(RegisteringBackend::default())
            });

        let launcher = orch.clone();
        let retry_for_launch = retry.clone();
        let run = tokio::task::spawn_blocking(move || {
            super::continue_automatic_retry(&launcher, "j", &retry_for_launch)
        })
        .await
        .unwrap()
        .expect("the retry is admitted");

        let (state, detail) = settled_admission(&orch).await;
        assert_eq!(
            (state.as_str(), detail.as_deref()),
            ("active", None),
            "admission starts the retry's process"
        );
        assert_eq!(orch.process_state.has_process(&run.id), Some(true));
        assert_eq!(
            orch.db
                .local
                .query_opt(
                    "SELECT state || ':' || run_id FROM turns WHERE id=?1",
                    (retry.clone(),),
                    |row| row.text(0),
                )
                .await
                .unwrap(),
            Some(format!("running:{}", run.id)),
            "the reserved turn runs on the run that launched it"
        );
        assert_eq!(
            orch.process_state.get_occupancy(&run.id),
            Some(RunOccupancy::ServingTurn(retry))
        );
    }
    #[tokio::test(flavor = "current_thread")]
    async fn launch_rollback_cannot_clear_a_successor_or_replacement_process() {
        let orch = test_orchestrator(migrated_test_db("launch-rollback-owner").await);
        for replacement in [false, true] {
            orch.process_state.stop_and_remove("r");
            orch.process_state
                .register_process("r".into(), RunHandle::test_handle(Some("s"), Some("j")))
                .unwrap();
            orch.process_state.begin_turn("r", "old");
            let owner = orch.process_state.capture_turn_owner("r", "old").unwrap();
            let guard = PendingLaunchTurnGuard {
                orch: &orch,
                db: orch.db.local.clone(),
                turn_id: None,
                run_id: Some(owner),
                inserted_run_id: None,
                wrote_running_job_id: None,
                unwind_preclaimed: None,
                refusal: None,
                launch_guard: None,
            };
            if replacement {
                orch.process_state.stop_and_remove("r");
                orch.process_state
                    .register_process("r".into(), RunHandle::test_handle(Some("s"), Some("j")))
                    .unwrap();
            }
            orch.process_state.begin_turn("r", "new");
            drop(guard);
            assert_eq!(
                orch.process_state.get_current_turn_id("r").as_deref(),
                Some("new")
            );
        }
    }
    #[tokio::test(flavor = "current_thread")]
    async fn adopted_launch_keeps_precreated_successor_serving() {
        let orch = test_orchestrator(migrated_test_db("adopted-launch-occupancy").await);
        let db = orch.db.local.clone();
        orch.process_state
            .register_process(
                "r".to_string(),
                RunHandle::test_handle(Some("s"), Some("j")),
            )
            .unwrap();
        orch.process_state.transition_to_active("r");
        orch.process_state.begin_turn("r", "successor");

        {
            let mut guard = PendingLaunchTurnGuard {
                orch: &orch,
                db,
                turn_id: Some("successor".to_string()),
                run_id: None,
                inserted_run_id: None,
                wrote_running_job_id: None,
                unwind_preclaimed: None,
                refusal: None,
                launch_guard: None,
            };
            guard.started("r");
            guard.adopted();
        }

        assert_eq!(
            orch.process_state.get_occupancy("r"),
            Some(RunOccupancy::ServingTurn("successor".to_string())),
            "adopting the launch must disarm rollback for the active run"
        );
        assert_eq!(
            orch.process_state.get_current_turn_id("r").as_deref(),
            Some("successor"),
            "the provider's turn-start notification must still see the launch turn"
        );
    }
    #[tokio::test(flavor = "current_thread")]
    async fn exiting_old_run_does_not_fail_rotation_successor() {
        let orch = test_orchestrator(migrated_test_db("rotation-finalize-successor").await);
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id,project_id,status,current_session_id,created_at,updated_at) VALUES('j','p','running','s1',1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('s1','j','claude','open',1,1,1),('s2','j','claude','open',2,2,2);
             INSERT INTO runs(id,job_id,project_id,session_id,status,created_at,updated_at) VALUES('r1','j','p','s1','running',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,ended_at,updated_at) VALUES('t1','s1','r1','j',1,'yielded','initial',1,1,1,1);
             UPDATE jobs SET current_turn_id='t1' WHERE id='j';",
        ).await.unwrap();
        // The head turn is terminal because that is the only shape a followup can
        // be created from: a non-terminal head is refused by `create_turn_conn`,
        // so a `running` t1 here would abort the test before it reached the
        // rotation it exists to check.
        let successor = super::create_followup_turn(
            &orch,
            "s1",
            "j",
            false,
            crate::models::TurnStartReason::FollowUp,
        )
        .unwrap();
        crate::orchestrator::lifecycle::finalize_run(&orch, "r1", crate::models::RunStatus::Exited);
        assert_eq!(
            db.query_opt_text("SELECT state FROM turns WHERE id=?1", (successor.clone(),))
                .await
                .unwrap()
                .as_deref(),
            Some("pending")
        );
        super::adopt_successor_turn(db.clone(), &successor, "s2").unwrap();
        db.execute("INSERT INTO runs(id,job_id,project_id,session_id,status,created_at,updated_at) VALUES('r2','j','p','s2','starting',2,2)", ()).await.unwrap();
        super::start_turn(&orch, &successor, "r2").unwrap();
        assert_eq!(
            db.query_opt_text(
                "SELECT state || ':' || run_id || ':' || session_id FROM turns WHERE id=?1",
                (successor.clone(),)
            )
            .await
            .unwrap()
            .as_deref(),
            Some("running:r2:s2")
        );
    }
    #[tokio::test(flavor = "current_thread")]
    async fn clean_exit_still_fails_pending_turn_owned_by_run() {
        let orch = test_orchestrator(migrated_test_db("owned-pending-finalize").await);
        let db = orch.db.local.clone();
        db.execute_script("INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1); INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1); INSERT INTO jobs(id,project_id,status,current_session_id,created_at,updated_at) VALUES('j','p','running','s',1,1); INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('s','j','claude','open',1,1,1); INSERT INTO runs(id,job_id,project_id,session_id,status,created_at,updated_at) VALUES('r','j','p','s','running',1,1); INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t','s','r','j',1,'pending','initial',1,1); UPDATE jobs SET current_turn_id='t' WHERE id='j';").await.unwrap();
        crate::orchestrator::lifecycle::finalize_run(&orch, "r", crate::models::RunStatus::Exited);
        assert_eq!(
            db.query_opt_text("SELECT state FROM turns WHERE id='t'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("failed")
        );
    }
    #[tokio::test(flavor = "current_thread")]
    async fn launch_guard_crashes_inserted_run_when_start_cannot_attach_turn() {
        let orch = test_orchestrator(migrated_test_db("unattached-run-cleanup").await);
        let db = orch.db.local.clone();
        db.execute_script("INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1); INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','p','/tmp/p',1,1); INSERT INTO jobs(id,project_id,status,created_at,updated_at) VALUES('j','p','running',1,1); INSERT INTO runs(id,job_id,project_id,status,created_at,updated_at) VALUES('r','j','p','starting',1,1);").await.unwrap();
        orch.process_state
            .register_process("r".to_string(), RunHandle::test_handle(None, Some("j")))
            .unwrap();
        assert_eq!(orch.process_state.has_process("r"), Some(true));
        {
            let mut guard = PendingLaunchTurnGuard {
                orch: &orch,
                db: db.clone(),
                turn_id: None,
                run_id: None,
                inserted_run_id: None,
                wrote_running_job_id: None,
                unwind_preclaimed: None,
                refusal: None,
                launch_guard: None,
            };
            guard.inserted_run("r");
        }
        assert_eq!(orch.process_state.has_process("r"), Some(false));
        assert_eq!(
            db.query_opt_text(
                "SELECT status || ':' || exit_reason || ':' || (exited_at IS NOT NULL) FROM runs WHERE id='r'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("crashed:launch_attach_failed:1")
        );
    }
    #[test]
    fn wake_coordinate_parser_distinguishes_nested_tasks() {
        match push_job_coordinate("cairn://p/cairn/42/2/builder/task/review-rust/checks") {
            Some(PushJobCoordinate::Task {
                project,
                number,
                exec_seq,
                node,
                task,
            }) => {
                assert_eq!(
                    (
                        project.as_str(),
                        number,
                        exec_seq,
                        node.as_str(),
                        task.as_str()
                    ),
                    ("cairn", 42, 2, "builder", "review-rust")
                );
            }
            other => panic!("expected task coordinate, got {other:?}"),
        }
        assert!(push_job_coordinate("cairn://p/cairn/42").is_none());
        assert!(push_job_coordinate("not-a-cairn-uri").is_none());
    }
    #[tokio::test(flavor = "current_thread")]
    async fn resume_elapsed_uses_stored_predecessor_turn_end() {
        let db = Arc::new(migrated_test_db("resume-clock-predecessor").await);
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at)
               VALUES('j','p','running','s',1,1);
             INSERT INTO sessions(id, job_id, backend, status, created_at, updated_at)
               VALUES('s','j','codex','open',1,1);
             INSERT INTO turns(id, session_id, job_id, sequence, state, start_reason, created_at, ended_at, updated_at)
               VALUES('previous','s','j',1,'completed','initial',1,1000,1000);
             INSERT INTO turns(id, session_id, job_id, sequence, predecessor_id, state, start_reason, created_at, updated_at)
               VALUES('current','s','j',2,'previous','running','follow_up',1100,1100);",
        )
        .await
        .unwrap();

        assert_eq!(
            previous_turn_end_for_resume(db, "current").unwrap(),
            Some(1000)
        );
    }
    /// Mixed provenance at the seam where it actually mixes (CAIRN-4608): the
    /// operator's own queued text and a passive child catch-up reach one prompt,
    /// and each keeps its own. The queued block IS the operator speaking to this
    /// node, carried verbatim with no attribution sentence wrapped around it; the
    /// push block carries the attribution the catch-up digest resolved for the
    /// child it is about. Separate sections, in that order, neither inside the
    /// other — which is what keeps a thread from reading a child's `^` as its own
    /// unanswered message.
    #[test]
    fn queued_operator_text_and_a_child_catchup_keep_their_own_provenance() {
        let child_block =
            "Attention update (passive): cairn://p/cairn/4602/1/builder/chat?offset=1\n\n\
             Passive child context — not addressed to you. The operator sent 1 message to \
             cairn://p/cairn/4602/1/builder, a child you watch; you have not caught up on them:\n  \
             • 2026-08-25 17:04 EDT — ^";
        let operator_text = "stop and re-read the issue";

        let prompt = assemble_resume_prompt(
            None,
            Some(operator_text.to_string()),
            "",
            None,
            Some(child_block),
        );

        assert_eq!(prompt, format!("{operator_text}\n\n{child_block}"));
        let child_at = prompt
            .find("Passive child context")
            .expect("the child block is carried");
        assert!(
            !prompt[..child_at].contains("not addressed to you"),
            "the operator's own words carry no child attribution: {prompt}"
        );
    }
    #[test]
    fn queued_only_resume_has_no_placeholder() {
        let prompt = assemble_resume_prompt(None, Some("A".to_string()), "", None, None);
        assert_eq!(prompt, "A");
    }
    #[test]
    fn empty_resume_falls_back_to_the_synthetic_continuation() {
        // Second construction site: every part came back empty, so the assembled
        // prompt is Cairn's own continuation text rather than a bare directive.
        let prompt = assemble_resume_prompt(None, None, "", None, None);
        assert_eq!(prompt, SYNTHETIC_CONTINUATION_PROMPT);
    }
    #[test]
    fn resume_without_operator_content_is_synthetic() {
        // First construction site: no message, no queued follow-up, no attention
        // push — Cairn is waking the job on its own.
        let trigger = resolve_resume_trigger(None, false, false);
        assert!(trigger.synthetic);
        assert_eq!(trigger.message, SYNTHETIC_CONTINUATION_PROMPT);
    }
    #[test]
    fn blank_operator_message_is_no_message() {
        // A whitespace-only message carries no operator intent, so it resolves to
        // the synthetic continuation instead of an empty "You" block.
        let trigger = resolve_resume_trigger(Some(ResumeMessage::authored("   \n")), false, false);
        assert!(trigger.synthetic);
        assert_eq!(trigger.message, SYNTHETIC_CONTINUATION_PROMPT);
    }
    #[test]
    fn operator_message_resume_keeps_its_attribution() {
        let trigger =
            resolve_resume_trigger(Some(ResumeMessage::authored("ship the fix")), false, false);
        assert!(!trigger.synthetic);
        assert_eq!(trigger.message, "ship the fix");
        assert_eq!(trigger.cites, "ship the fix");
    }
    /// The notices the resource-surface census found resolved as if the
    /// operator wrote them, each as its producer words it. A denial quotes its
    /// denier's note inside Cairn's report; that note is not resolved either.
    #[test]
    fn only_authored_words_feed_the_references_block() {
        use cairn_common::references::cited_resource_uris;
        let denial = crate::authorization::permission::denial_text(
            "read of a sensitive host path",
            r#"{"deniedBy":"cairn://p/prj/1/1/parent","message":"use cairn://p/prj/2 instead"}"#,
        );
        let notices = [
            denial.as_str(),
            r#"{"artifact":"cairn://p/prj/1/1/builder/proposal","note":"Your gate owner confirmed v1 of cairn://p/prj/1/1/builder/proposal.","outcome":"confirmed","version":1}"#,
            "## Task 1: Explore\n\nTask 'Explore' ended without returning a result. Read it at cairn://p/prj/7/1/builder/task/j-c1.",
            "[Run request not started] cairn://requests/9 on local: no machine has taken it",
        ];
        for notice in notices {
            let trigger = resolve_resume_trigger(Some(ResumeMessage::cairn(notice)), false, false);
            assert!(
                cited_resource_uris(&authored_resume_text(&[], &trigger)).is_empty(),
                "Cairn's notice fed the references block: {notice}"
            );
        }
        let authored = resolve_resume_trigger(
            Some(ResumeMessage::authored("compare with cairn://p/prj/3")),
            false,
            false,
        );
        assert_eq!(
            cited_resource_uris(&authored_resume_text(&[], &authored)),
            vec!["cairn://p/prj/3".to_string()]
        );
    }
    /// A held notice joined with an operator's message, or a correction joined
    /// with a notice, reads as one message and resolves only the authored part.
    #[test]
    fn a_joined_resume_resolves_only_its_authored_part() {
        use cairn_common::references::cited_resource_uris;
        for (first, second) in [
            (
                ResumeMessage::cairn("Denied by cairn://p/prj/1/1/parent: a write"),
                ResumeMessage::authored("compare with cairn://p/prj/3"),
            ),
            (
                ResumeMessage::authored("compare with cairn://p/prj/3"),
                ResumeMessage::cairn("[Run request not started] cairn://requests/9"),
            ),
        ] {
            let (text, cites) = join_resume_messages(first, second);
            let trigger = resolve_resume_trigger(
                Some(ResumeMessage {
                    text: &text,
                    cites: &cites,
                }),
                false,
                false,
            );
            assert_eq!(trigger.message, text);
            assert_eq!(
                cited_resource_uris(&authored_resume_text(&[], &trigger)),
                vec!["cairn://p/prj/3".to_string()],
                "{text}"
            );
        }
    }
    #[test]
    fn a_cairn_notice_keeps_its_origin_and_a_synthetic_continuation_is_cairns() {
        let notice = resolve_resume_trigger(
            Some(ResumeMessage::cairn(
                "Denied by cairn://p/x/1/1/parent: a write",
            )),
            false,
            false,
        );
        assert!(!notice.synthetic);
        assert!(notice.cites.is_empty());
        assert!(resolve_resume_trigger(None, false, false).cites.is_empty());
    }
    #[test]
    fn queued_or_pushed_content_leaves_the_trigger_empty() {
        // Queued follow-ups and attention pushes are assembled and stored as their
        // own blocks, so the trigger contributes nothing — and is not synthetic
        // either, because real content did reach this resume.
        for (has_queued, has_pushes) in [(true, false), (false, true)] {
            let trigger = resolve_resume_trigger(None, has_queued, has_pushes);
            assert!(trigger.message.is_empty());
            assert!(!trigger.synthetic);
        }
    }
    #[test]
    fn self_suspend_note_leads_the_resume_prompt() {
        // On a durable self-suspend resume the note frames the whole turn, so it
        // leads even queued notes — the agent reads "this pause was deliberate"
        // before the awaited result that follows.
        let prompt = assemble_resume_prompt(
            Some("NOTE"),
            Some("A".to_string()),
            "B",
            Some("side".to_string()),
            Some("push"),
        );
        assert_eq!(prompt, "NOTE\n\nA\n\nB\n\nside\n\npush");
    }
    #[test]
    fn absent_self_suspend_note_is_omitted() {
        // A normal (non-suspended) resume passes no note and is unchanged.
        let prompt = assemble_resume_prompt(None, None, "B", None, None);
        assert_eq!(prompt, "B");
    }
    /// Seed a standing node holding one open Claude session on a native thread,
    /// with a warm process bound to it so a continuation reuses that process
    /// instead of spawning a provider the test environment has no account for.
    /// Reuse is the ordinary warm path and the one a standing thread takes.
    async fn standing_node(name: &str) -> (Orchestrator, Arc<cairn_core_base::storage::LocalDb>) {
        let orch = test_orchestrator(migrated_test_db(name).await);
        let db = orch.db.local.clone();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p','w','P','p','/tmp/p',1,1);
             INSERT INTO jobs(id, project_id, status, node_name, uri_segment,
                              current_session_id, model, created_at, updated_at)
               VALUES('j','p','blocked','builder','builder','s1','opus',1,1);
             INSERT INTO sessions(id, job_id, backend, backend_id, status, sequence, created_at, updated_at)
               VALUES('s1','j','claude','native-thread-1','open',1,1,1);
             INSERT INTO runs(id, job_id, session_id, status, created_at, updated_at)
               VALUES('r1','j','s1','live',1,1);",
        )
        .await
        .unwrap();
        {
            let mut processes = orch.process_state.processes.lock().unwrap();
            let mut handle = RunHandle::new(
                Arc::new(Mutex::new(None)),
                Arc::new(Mutex::new(Some(
                    cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
                ))),
                Some("s1".to_string()),
                Some("j".to_string()),
            );
            handle.transition_to_warm();
            handle.model = Some("opus".to_string());
            handle.backend = Some("claude".to_string());
            processes.register("r1".to_string(), handle);
        }
        (orch, db)
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queue_displacement_keeps_the_call_result_and_resumes_the_warm_session() {
        use crate::orchestrator::lifecycle::park_queue_boundary;
        let (orch, db) = standing_node("queue-displacement-boundary").await;
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('ex','recipe-default','i','p','running',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('t','s1','r1','j',1,'running','initial',1,1,1);
             UPDATE jobs SET issue_id='i',execution_id='ex',status='running',current_turn_id='t' WHERE id='j';",
        ).await.unwrap();
        assert!(orch.process_state.begin_turn("r1", "t"));
        let call = serde_json::json!({
            "eventType": "assistant", "isError": false,
            "toolUses": [{"id":"call","name":"mcp__cairn__run","input":{"commands":[{"command":"build"}]}}]
        });
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES('call-event','r1','s1','t',1,1,'assistant',?1,1)", (call.to_string(),),
        ).await.unwrap();
        crate::execution::queue::testing::seed_stored_status(&db).await;
        crate::execution::queue::settle(&orch).await.unwrap();
        crate::execution::queue::tests::assert_a_claim_spares(&orch, "ex", "before displacement")
            .await;
        crate::execution::queue::set_parked(&orch, "ex", true)
            .await
            .unwrap();
        crate::orchestrator::lifecycle::displace_execution(&orch, "ex")
            .await
            .unwrap();
        assert_eq!(park_queue_boundary(&orch, "r1", "j").unwrap(), Some(false));
        assert_eq!(
            orch.process_state.get_occupancy("r1"),
            Some(RunOccupancy::ServingTurn("t".into()))
        );
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM events WHERE event_type='tool_result'",
                ()
            )
            .await
            .unwrap(),
            Some(0)
        );
        crate::execution::queue::set_parked(&orch, "ex", false)
            .await
            .unwrap();
        crate::execution::queue::tests::assert_a_claim_spares(
            &orch,
            "ex",
            "after reseat with a stale displacement hold",
        )
        .await;
        assert_eq!(
            park_queue_boundary(&orch, "r1", "j").unwrap(),
            None,
            "the tool boundary cannot park a reseated turn using its stale hold"
        );
        crate::execution::queue::set_parked(&orch, "ex", true)
            .await
            .unwrap();
        // The real call completes; displacement must not replace it with Stop.
        let result = serde_json::json!({
            "eventType":"tool_result", "isError":false, "toolUseId":"call", "toolResult":"build succeeded"
        });
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES('result-event','r1','s1','t',2,2,'tool_result',?1,2)", (result.to_string(),),
        ).await.unwrap();
        assert_eq!(park_queue_boundary(&orch, "r1", "j").unwrap(), Some(true));
        assert_eq!(
            orch.process_state.get_occupancy("r1"),
            Some(RunOccupancy::Idle)
        );
        assert_eq!(
            db.query_opt_text("SELECT state FROM turns WHERE id='t'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("yielded")
        );
        assert_eq!(park_queue_boundary(&orch, "r1", "j").unwrap(), None);
        crate::execution::queue::set_parked(&orch, "ex", false)
            .await
            .unwrap();
        let successor = orch
            .process_state
            .get_current_turn_id("r1")
            .expect("the queue resumed the warm run");
        assert_ne!(successor, "t");
        assert_eq!(
            orch.process_state.get_occupancy("r1"),
            Some(RunOccupancy::ServingTurn(successor))
        );
        assert_eq!(session_state(&db).await.1.as_deref(), Some("s1"));
        assert_eq!(
            db.query_opt_text(
                "SELECT json_extract(data,'$.toolResult') FROM events WHERE id='result-event'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("build succeeded")
        );
    }
    /// cairn/7804: with the one seat taken, moving another entry above the
    /// line seats it and displaces the running entry it pushes below. The
    /// displaced turn's batch in flight completes and keeps its result, the
    /// turn then stops on `Queued`, and once the seat frees (the entry above
    /// it resolves) the displaced entry resumes on its warm session with no
    /// one acting on it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_move_above_the_full_line_displaces_the_lowest_and_it_resumes_unaided() {
        use crate::orchestrator::lifecycle::park_queue_boundary;
        let (orch, db) = standing_node("queue-move-displacement").await;
        orch.update_settings(crate::models::UpdateSettings {
            max_concurrent_executions: Some(1),
            ..Default::default()
        })
        .unwrap();
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',1,'I','active',1,1), ('i2','p',2,'Moved','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('ex','recipe-default','i','p','running',1,1),
                     ('moved','recipe-default','i2','p','running',2,1);
             INSERT INTO jobs(id,execution_id,issue_id,project_id,status,created_at,updated_at)
               VALUES('j-moved','moved','i2','p','running',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('t','s1','r1','j',1,'running','initial',1,1,1);
             UPDATE jobs SET issue_id='i',execution_id='ex',status='running',current_turn_id='t' WHERE id='j';",
        )
        .await
        .unwrap();
        crate::execution::queue::tests::seed_stored_status(&db).await;
        assert!(orch.process_state.begin_turn("r1", "t"));
        let call = serde_json::json!({
            "eventType": "assistant", "isError": false,
            "toolUses": [{"id":"call","name":"mcp__cairn__run","input":{"commands":[{"command":"build"}]}}]
        });
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES('call-event','r1','s1','t',1,1,'assistant',?1,1)", (call.to_string(),),
        ).await.unwrap();
        let before = crate::execution::queue::settle(&orch).await.unwrap();
        assert!(before.runs("ex") && !before.runs("moved"));

        let after = crate::execution::queue::move_to(&orch, "moved", 1)
            .await
            .unwrap();
        assert!(after.runs("moved"), "the moved entry takes the seat");
        assert!(!after.runs("ex"), "the entry it pushes below is displaced");
        assert_eq!(
            db.query_opt_text(
                "SELECT job_id FROM provider_limit_holds
                  WHERE state='active' AND kind='yield' AND boundary_source='queue'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("j")
        );
        // The batch already started runs to completion first.
        assert_eq!(park_queue_boundary(&orch, "r1", "j").unwrap(), Some(false));
        let result = serde_json::json!({
            "eventType":"tool_result", "isError":false, "toolUseId":"call", "toolResult":"build succeeded"
        });
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES('result-event','r1','s1','t',2,2,'tool_result',?1,2)", (result.to_string(),),
        ).await.unwrap();
        assert_eq!(park_queue_boundary(&orch, "r1", "j").unwrap(), Some(true));
        assert_eq!(
            db.query_opt_text("SELECT state FROM turns WHERE id='t'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("yielded")
        );
        let held = crate::execution::queue::settle(&orch).await.unwrap();
        assert_eq!(held.item("ex").unwrap().queued_label(), "Queued 1");

        // The entry above it resolves: its seat frees, and the displaced entry
        // resumes by itself on the next settle.
        db.execute_script("UPDATE issues SET merged_at=3 WHERE id='i2';")
            .await
            .unwrap();
        let freed = crate::execution::queue::settle(&orch).await.unwrap();
        assert!(freed.runs("ex"));
        let successor = orch
            .process_state
            .get_current_turn_id("r1")
            .expect("the queue resumed the warm run");
        assert_ne!(successor, "t");
        assert_eq!(
            orch.process_state.get_occupancy("r1"),
            Some(RunOccupancy::ServingTurn(successor))
        );
    }

    /// Two seats. The warm standing node `j` (execution `ex`, ranked first)
    /// finished its turn and waits on review of its open pull request; `busy`
    /// runs a turn; `moved` has a launch in flight and no seat yet.
    async fn mixed_line(name: &str) -> (Orchestrator, Arc<cairn_core_base::storage::LocalDb>) {
        let (orch, db) = standing_node(name).await;
        orch.update_settings(crate::models::UpdateSettings {
            max_concurrent_executions: Some(2),
            ..Default::default()
        })
        .unwrap();
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',1,'Waiter','active',1,1), ('i-busy','p',2,'Busy','active',1,1),
                     ('i2','p',3,'Moved','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('ex','recipe-default','i','p','running',1,1),
                     ('busy','recipe-default','i-busy','p','running',2,1),
                     ('moved','recipe-default','i2','p','running',3,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,ended_at,updated_at)
               VALUES('t0','s1','r1','j',1,'complete','initial',1,2,2);
             UPDATE jobs SET issue_id='i',execution_id='ex',current_turn_id='t0' WHERE id='j';
             INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,status,opened_at,updated_at)
               VALUES('mr','j','p','i','Waiter','agent/waiter','main','open',2,2);
             INSERT INTO jobs(id,execution_id,issue_id,project_id,status,created_at,updated_at)
               VALUES('j-busy','busy','i-busy','p','running',1,1),
                     ('j-moved','moved','i2','p','running',1,1);
             INSERT INTO sessions(id,job_id,backend,backend_id,status,sequence,created_at,updated_at)
               VALUES('s-busy','j-busy','claude','native-busy','open',1,1,1);
             INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
               VALUES('r-busy','j-busy','s-busy','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('t-busy','s-busy','r-busy','j-busy',1,'running','initial',1,1);
             UPDATE jobs SET current_turn_id='t-busy' WHERE id='j-busy';",
        )
        .await
        .unwrap();
        crate::execution::queue::tests::seed_stored_status(&db).await;
        let line = crate::execution::queue::settle(&orch).await.unwrap();
        assert!(line.runs("ex") && line.runs("busy") && !line.runs("moved"));
        assert_eq!(line.item("ex").unwrap().external_wait, Some("review"));
        (orch, db)
    }

    async fn count(db: &cairn_core_base::storage::LocalDb, sql: &str) -> i64 {
        db.query_opt_i64(sql, ()).await.unwrap().unwrap_or(0)
    }

    /// What unseating `j` must leave alone: no hold of any kind, no stop
    /// evidence, its session open and current, its warm process as it was.
    async fn assert_untouched(
        orch: &Orchestrator,
        db: &cairn_core_base::storage::LocalDb,
        warm: Option<RunOccupancy>,
        step: &str,
    ) {
        assert_eq!(
            count(
                db,
                "SELECT COUNT(*) FROM provider_limit_holds WHERE job_id='j'"
            )
            .await,
            0,
            "no hold on the waiter {step}"
        );
        assert_eq!(
            count(db, "SELECT COUNT(*) FROM queue_turn_stops").await,
            0,
            "no stop {step}"
        );
        assert_eq!(
            db.query_opt_text("SELECT status FROM sessions WHERE id='s1'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("open"),
            "session open {step}"
        );
        assert_eq!(session_state(db).await.1.as_deref(), Some("s1"), "{step}");
        assert_eq!(orch.process_state.get_occupancy("r1"), warm, "{step}");
    }

    /// The mixed counterpart of the move above: on a full line holding a
    /// waiter, the move takes the waiter's seat and stops nothing (no yield
    /// hold, no stop, no session closure). When the reviewer's reply wakes
    /// it, the queue refuses the wake into the backlog without undoing the
    /// move; at the next vacancy it resumes on its warm session.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_move_into_a_mixed_line_unseats_the_waiter_unstopped_and_it_resumes_warm_once_woken()
    {
        let (orch, db) = mixed_line("queue-mixed-move").await;
        let warm = orch.process_state.get_occupancy("r1");
        assert!(
            !matches!(warm, Some(RunOccupancy::ServingTurn(_)) | None),
            "{warm:?}"
        );

        let after = crate::execution::queue::move_to(&orch, "moved", 1)
            .await
            .unwrap();
        assert!(after.runs("moved"), "the moved entry takes a seat");
        assert!(after.runs("busy"), "running work keeps its seat");
        assert!(!after.runs("ex"), "the waiter gives up its seat");
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM queue_seat_losses WHERE execution_id='ex'"
            )
            .await,
            1
        );
        assert_untouched(&orch, &db, warm.clone(), "after the move").await;
        crate::execution::queue::settle(&orch).await.unwrap();
        assert_untouched(&orch, &db, warm.clone(), "after a repeated settle").await;

        // The reviewer replies: the wake asks the queue and is held.
        let woken = tokio::task::spawn_blocking({
            let orch = orch.clone();
            move || {
                super::continue_job_impl(
                    crate::execution::jobs::WakeCause::System,
                    &orch,
                    "j",
                    Some(super::ResumeMessage::cairn("Review: one change requested.")),
                    None,
                    None,
                )
            }
        })
        .await
        .unwrap();
        let refusal = woken.expect_err("an unseated waiter's wake is refused by the queue");
        assert!(refusal.starts_with("Queued"), "{refusal}");
        assert_eq!(
            db.query_opt_text(
                "SELECT kind FROM provider_limit_holds
                  WHERE job_id='j' AND state='active' AND boundary_source='queue'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("resume")
        );
        let backlog = crate::execution::queue::settle(&orch).await.unwrap();
        assert!(
            backlog.runs("moved") && backlog.runs("busy") && !backlog.runs("ex"),
            "the wake cannot undo the move"
        );
        assert_eq!(backlog.item("ex").unwrap().in_line(), Some(1));
        assert_eq!(orch.process_state.get_occupancy("r1"), warm);
        assert_eq!(count(&db, "SELECT COUNT(*) FROM queue_turn_stops").await, 0);

        // A seat frees: the held wake resumes on the warm session.
        db.execute_script("UPDATE issues SET merged_at=3 WHERE id='i2';")
            .await
            .unwrap();
        let freed = crate::execution::queue::settle(&orch).await.unwrap();
        assert!(freed.runs("ex"));
        let successor = orch
            .process_state
            .get_current_turn_id("r1")
            .expect("the queue resumed the warm run");
        assert_ne!(successor, "t0");
        assert_eq!(
            orch.process_state.get_occupancy("r1"),
            Some(RunOccupancy::ServingTurn(successor))
        );
        assert_eq!(session_state(&db).await.1.as_deref(), Some("s1"));
    }

    /// A lowered cap cuts the waiter before running work, though the waiter
    /// ranks above it, and unseating the waiter stops nothing.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cap_cut_unseats_the_waiter_before_running_work() {
        let (orch, db) = mixed_line("queue-mixed-cap-cut").await;
        let warm = orch.process_state.get_occupancy("r1");
        orch.update_settings(crate::models::UpdateSettings {
            max_concurrent_executions: Some(1),
            ..Default::default()
        })
        .unwrap();
        let narrow = crate::execution::queue::settle(&orch).await.unwrap();
        assert!(narrow.runs("busy"), "running work keeps the one seat");
        assert!(!narrow.runs("ex"), "the waiter is cut first");
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM provider_limit_holds WHERE kind='yield'"
            )
            .await,
            0,
            "nothing is displaced"
        );
        assert_untouched(&orch, &db, warm, "after the cap cut").await;
    }

    /// The operator-turn race: the queue arms a displacement on a running turn,
    /// then the operator's message reaches it before its tool boundary. The
    /// boundary must not stop a turn the operator is now addressing, whether
    /// the message is still pending or already delivered into the turn.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_operator_message_after_the_displacement_is_armed_spares_the_turn() {
        use crate::orchestrator::lifecycle::park_queue_boundary;
        let (orch, db) = standing_node("queue-operator-race").await;
        orch.update_settings(crate::models::UpdateSettings {
            max_concurrent_executions: Some(1),
            ..Default::default()
        })
        .unwrap();
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
               VALUES('i','p',1,'I','active',1,1), ('i2','p',2,'Moved','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('ex','recipe-default','i','p','running',1,1),
                     ('moved','recipe-default','i2','p','running',2,1);
             INSERT INTO jobs(id,execution_id,issue_id,project_id,status,created_at,updated_at)
               VALUES('j-moved','moved','i2','p','running',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at)
               VALUES('t','s1','r1','j',1,'running','initial',1,1,1);
             UPDATE jobs SET issue_id='i',execution_id='ex',status='running',current_turn_id='t' WHERE id='j';",
        )
        .await
        .unwrap();
        crate::execution::queue::tests::seed_stored_status(&db).await;
        assert!(orch.process_state.begin_turn("r1", "t"));
        let call = serde_json::json!({
            "eventType": "assistant", "isError": false,
            "toolUses": [{"id":"call","name":"mcp__cairn__run","input":{"commands":[{"command":"build"}]}}]
        });
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES('call-event','r1','s1','t',1,1,'assistant',?1,1)", (call.to_string(),),
        ).await.unwrap();
        assert!(crate::execution::queue::settle(&orch)
            .await
            .unwrap()
            .runs("ex"));
        let after = crate::execution::queue::move_to(&orch, "moved", 1)
            .await
            .unwrap();
        assert!(after.runs("moved") && !after.runs("ex"));
        assert_eq!(
            count(
                &db,
                "SELECT COUNT(*) FROM provider_limit_holds
                  WHERE job_id='j' AND state='active' AND kind='yield' AND boundary_source='queue'"
            )
            .await,
            1,
            "the displacement is armed"
        );

        // The operator writes to the agent while its batch is still running.
        db.execute_script(
            "INSERT INTO queued_messages(id,job_id,content,delivery,created_at,kind)
               VALUES('m','j','keep going','queue',2,'operator');",
        )
        .await
        .unwrap();
        let result = serde_json::json!({
            "eventType":"tool_result", "isError":false, "toolUseId":"call", "toolResult":"build succeeded"
        });
        db.execute(
            "INSERT INTO events(id,run_id,session_id,turn_id,sequence,timestamp,event_type,data,created_at)
             VALUES('result-event','r1','s1','t',2,2,'tool_result',?1,2)", (result.to_string(),),
        ).await.unwrap();
        let spared = |step: &'static str| {
            let (orch, db) = (orch.clone(), db.clone());
            async move {
                assert_eq!(
                    park_queue_boundary(&orch, "r1", "j").unwrap(),
                    None,
                    "the boundary does not stop the operator's turn {step}"
                );
                assert_eq!(
                    db.query_opt_text("SELECT state FROM turns WHERE id='t'", ())
                        .await
                        .unwrap()
                        .as_deref(),
                    Some("running"),
                    "{step}"
                );
                assert_eq!(
                    orch.process_state.get_occupancy("r1"),
                    Some(RunOccupancy::ServingTurn("t".into())),
                    "{step}"
                );
                assert_eq!(
                    count(&db, "SELECT COUNT(*) FROM queue_turn_stops").await,
                    0,
                    "{step}"
                );
                assert_eq!(
                    count(
                        &db,
                        "SELECT COUNT(*) FROM events WHERE event_type='system' AND turn_id='t'"
                    )
                    .await,
                    0,
                    "no queue notice {step}"
                );
            }
        };
        spared("while the message is pending").await;
        // Delivered into the running turn (a steer), it still addresses it.
        db.execute_script("UPDATE queued_messages SET delivered_at=3 WHERE id='m';")
            .await
            .unwrap();
        spared("once the message is delivered into the turn").await;
    }
    /// Acceptance 3. A busy node is not a node talking to its provider. None of
    /// this reached the API, so none of it may extend the horizon.
    #[tokio::test(flavor = "current_thread")]
    async fn a_tool_result_does_not_refresh_the_cache_horizon() {
        let (_orch, db) = node_with_a_provider_request("cache-horizon-local-activity").await;
        // Fifty-nine minutes in: a tool comes back, a system message lands, an
        // attention notification arrives. Every token column is NULL because
        // nothing here was a sampling request.
        db.execute_script(
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                                cache_create_tokens, output_tokens)
               VALUES('e-tool','r1','s1',2,3540,'tool_result','{}',NULL,3540,NULL,NULL,NULL,NULL),
                     ('e-system','r1','s1',3,3540,'system','{}',NULL,3540,NULL,NULL,NULL,NULL),
                     ('e-attn','r1','s1',4,3540,'system:attention','{}',NULL,3540,NULL,NULL,NULL,NULL);",
        )
        .await
        .unwrap();

        assert_eq!(cache_state_at(&db, 3_540).await, PrefixCacheState::Warm);
        assert_eq!(
            cache_state_at(&db, 3_660).await,
            PrefixCacheState::Cold,
            "local activity extended a horizon only the provider can refresh"
        );
    }
    /// Acceptance 4. A request that the provider itself reported usage for — here
    /// a cache read, the cheap outcome the horizon exists to protect — moves the
    /// horizon forward.
    #[tokio::test(flavor = "current_thread")]
    async fn a_provider_request_recording_a_cache_read_refreshes_the_horizon() {
        let (_orch, db) = node_with_a_provider_request("cache-horizon-cache-read").await;
        db.execute_script(
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                                cache_create_tokens, output_tokens)
               VALUES('e-read','r1','s1',2,3540,'assistant','{}',NULL,3540,40,182000,NULL,300);",
        )
        .await
        .unwrap();

        assert_eq!(
            cache_state_at(&db, 3_660).await,
            PrefixCacheState::Warm,
            "a request the provider served from cache did not refresh the horizon"
        );
        // And it is the new request the horizon now runs from, not the old one.
        assert_eq!(
            cache_state_at(&db, 3_540 + 3_600).await,
            PrefixCacheState::Cold
        );
    }
    /// A sub-agent's requests run against their own prefix, so they refresh their
    /// own cache and not the parent conversation's.
    #[tokio::test(flavor = "current_thread")]
    async fn a_subagent_request_does_not_refresh_the_parent_prefix() {
        let (_orch, db) = node_with_a_provider_request("cache-horizon-subagent").await;
        db.execute_script(
            "INSERT INTO events(id, run_id, session_id, sequence, timestamp, event_type, data,
                                parent_tool_use_id, created_at, input_tokens, cache_read_tokens,
                                cache_create_tokens, output_tokens)
               VALUES('e-child','r1','s1',2,3540,'assistant','{}','tool-1',3540,900,0,4000,200);",
        )
        .await
        .unwrap();

        assert_eq!(
            cache_state_at(&db, 3_660).await,
            PrefixCacheState::Cold,
            "a sub-agent's own prefix was mistaken for the parent's"
        );
    }
    /// What the node's session looks like after something ran: how many there
    /// are, and the id and native thread of the one the job is on.
    async fn session_state(
        db: &cairn_core_base::storage::LocalDb,
    ) -> (i64, Option<String>, Option<String>) {
        use cairn_core_base::storage::RowExt;
        db.query_opt(
            "SELECT (SELECT COUNT(*) FROM sessions WHERE job_id = 'j'),
                    j.current_session_id, s.backend_id
             FROM jobs j LEFT JOIN sessions s ON s.id = j.current_session_id
             WHERE j.id = 'j'",
            (),
            |row| Ok((row.i64(0)?, row.opt_text(1)?, row.opt_text(2)?)),
        )
        .await
        .unwrap()
        .unwrap()
    }
    /// An ordinary reply, driven all the way through the real launch path rather
    /// than through the rotation decision alone, so a rotation anywhere in
    /// `continue_job_impl` would show up here (CAIRN-4618).
    ///
    /// The reply is enqueued and nudged here rather than sent through
    /// `continue_job_or_enqueue`, because that ingress acknowledges at the
    /// enqueue boundary and hands the launch to a background nudge thread. Going
    /// through it would leave this test asserting against a launch that has not
    /// happened yet — every assertion below would pass vacuously. The nudge is
    /// the same one that thread runs, so the path under test is unchanged.
    #[tokio::test(flavor = "current_thread")]
    async fn an_ordinary_continuation_launch_leaves_the_session_alone() {
        let (orch, db) = standing_node("standing-node-reply").await;
        let before = session_state(&db).await;

        crate::messages::queued::enqueue(
            &db,
            "j",
            "carry on",
            crate::messages::queued::Delivery::Queue,
        )
        .unwrap();
        crate::messages::delivery::nudge_job_for_urgency(
            &orch,
            "j",
            crate::messages::queued::Delivery::Queue,
        )
        .unwrap();

        assert_eq!(session_state(&db).await, before);
        let launch_turn = orch
            .process_state
            .get_current_turn_id("r1")
            .expect("the resumed process keeps its launch turn");
        assert_eq!(
            orch.process_state.get_occupancy("r1"),
            Some(RunOccupancy::ServingTurn(launch_turn.clone())),
            "continue_job_impl must return with the resumed run active"
        );

        let request = crate::callback::types::McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: "/tmp/p".to_string(),
            run_id: Some("r1".to_string()),
            tool: "ask_user".to_string(),
            payload: serde_json::Value::Null,
            tool_use_id: Some("question-call".to_string()),
            origin: None,
            callback_id: None,
        };
        let payload = crate::callback::types::AskUserPayload {
            questions: vec![crate::callback::types::Question {
                question: "Continue?".to_string(),
                header: None,
                options: vec![],
                multi_select: false,
                action: None,
            }],
        };
        crate::authorization::prompts::ask_questions(
            &orch,
            &request,
            payload,
            true,
            Some("question-call"),
        )
        .await;

        assert_eq!(
            db.query_opt_text(
                "SELECT turn_id FROM prompts WHERE run_id='r1' AND answered_at IS NULL",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some(launch_turn.as_str()),
            "a question from the resumed run must bind to its launch turn"
        );
        let pending = crate::runs::queries::get_pending_prompt_for_job(db.clone(), "j")
            .unwrap()
            .expect("the pending question is discoverable through the job's current turn");
        assert_eq!(
            Some(pending.id.as_str()),
            db.query_opt_text(
                "SELECT id FROM prompts WHERE run_id='r1' AND turn_id=?1 AND answered_at IS NULL",
                (launch_turn.clone(),),
            )
            .await
            .unwrap()
            .as_deref(),
            "the prompt reached through the job's current turn is the one bound to the launch turn"
        );
        assert_eq!(
            pending.run_id, "r1",
            "the question reached this way belongs to the resumed run, because a prompt \
             carries its run rather than its turn"
        );
    }

    /// A provider compaction on a thread's session bypassed the thread's arc,
    /// and says so naming the job and how full the window was; on an ordinary
    /// node it is the provider doing its job, and says nothing.
    #[tokio::test(flavor = "current_thread")]
    async fn a_provider_compaction_warns_only_on_a_thread() {
        let (orch, db) = node_with_a_provider_request("native-thread-compaction").await;
        orch.store_context_token_snapshot(crate::models::ContextTokenState {
            run_id: "r1".to_string(),
            session_id: Some("s1".to_string()),
            backend: "claude".to_string(),
            model: Some("opus".to_string()),
            used_tokens: 390_000,
            context_window: Some(1_000_000),
            auto_compact_limit: None,
            reasoning_tokens: None,
            last_output_tokens: None,
            captured_at: 1,
            estimate: false,
        });
        let warn = || {
            super::warn_native_thread_compaction(
                &orch,
                &db,
                "j",
                Some("s1"),
                Some("auto"),
                Some(400_000),
            )
        };
        assert_eq!(
            warn(),
            None,
            "an ordinary node's compaction is not a bypass"
        );

        db.execute_script(
            "INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES('t','p','general','active','none',1,1);
             UPDATE jobs SET thread_id = 't' WHERE id = 'j';",
        )
        .await
        .unwrap();
        let warning = warn().expect("a thread's provider compaction warns");
        assert!(warning.contains("Thread job j "), "{warning}");
        assert!(warning.contains("(auto trigger)"), "{warning}");
        assert!(
            warning.contains("400000 of 1000000 tokens (40%)"),
            "{warning}"
        );
        assert!(warning.contains("arc was not carried forward"), "{warning}");
    }

    /// A passive wake: no user message, the suppressed-event shape the wake path
    /// uses. This drives `continue_job_launch_locked_for_recovery`, which is not a
    /// test-only door — it is the exact entry point a watchdog successor and the
    /// stranded-jobs sweep launch through. So this is also the end-to-end proof
    /// that a recovery successor lands on the session it was recovering rather
    /// than a replacement, which is what `needs_fresh_session` used to guarantee
    /// it would not (CAIRN-4618).
    ///
    /// A passive wake on a warm process writes no event for its turn, so the
    /// launch has to report the turn it opened. The positive witness below is that
    /// it did, and that the warm process is serving exactly that turn; without it
    /// the session assertions would also pass for a wake that never landed.
    #[tokio::test(flavor = "current_thread")]
    async fn a_passive_wake_launch_leaves_the_session_alone() {
        use super::{continue_job_launch_locked_for_recovery, RecoveryContinuation, ResumeContext};

        let (orch, db) = standing_node("standing-node-wake").await;
        let before = session_state(&db).await;
        let launch_lock = orch.job_launch_lock("j");
        let launch_guard = launch_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let launch = continue_job_launch_locked_for_recovery(
            &orch,
            "j",
            Some(ResumeContext {
                suppress_user_event: true,
                suppress_self_suspend_note: true,
                ..ResumeContext::default()
            }),
            launch_guard,
        )
        .unwrap();

        assert_eq!(session_state(&db).await, before);
        assert_eq!(before.1.as_deref(), Some("s1"));
        assert_eq!(before.2.as_deref(), Some("native-thread-1"));
        let RecoveryContinuation::Started { run, turn_id } = launch else {
            panic!("a wake on a warm process starts there, got {launch:?}");
        };
        assert_eq!(run.id, "r1", "the wake lands on the warm process's run");
        assert_eq!(
            orch.process_state.get_occupancy("r1"),
            Some(RunOccupancy::ServingTurn(turn_id)),
            "the warm process must be serving the turn the launch reported"
        );
    }
    #[tokio::test(flavor = "current_thread")]
    async fn rotation_refuses_a_claimed_launch_before_changing_the_session() {
        let (orch, db) = node_with_a_provider_request("rotation-claimed-launch").await;
        let job = super::load_job(db.clone(), "j".into(), "rotation claim test")
            .await
            .unwrap();
        let session = crate::sessions::queries::get(&db, "s1").await.unwrap();
        let launch_lock = orch.job_launch_lock("j");
        let claim = orch.claim_job_launch("j", "r1");
        {
            let _guard = launch_lock.lock().unwrap();
            super::rotate_job_onto_successor(
                &orch,
                &db,
                &job,
                &session,
                super::Rotation {
                    reason: RotationReason::CacheExpiry,
                    target_backend: None,
                    boundary: None,
                },
                0,
            )
            .unwrap_err()
        };
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM sessions WHERE job_id='j'", ())
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            crate::sessions::queries::get(&db, "s1")
                .await
                .unwrap()
                .status,
            crate::models::SessionStatus::Open
        );
        drop(claim);
        let rotation = {
            let _guard = launch_lock.lock().unwrap();
            super::rotate_job_onto_successor(
                &orch,
                &db,
                &job,
                &session,
                super::Rotation {
                    reason: RotationReason::CacheExpiry,
                    target_backend: None,
                    boundary: None,
                },
                0,
            )
        };
        assert!(
            rotation.is_ok(),
            "rotation can proceed after the preparation claim ends"
        );
    }
    #[tokio::test(flavor = "current_thread")]
    async fn rotation_refuses_a_team_launch_from_the_runner_local_ledger() {
        let (_replica_orch, replica) = node_with_a_provider_request("rotation-team-replica").await;
        replica
            .exclusive(|conn| {
                Box::pin(async move {
                    conn.execute("DROP TABLE runtime_admission_requests", ())
                        .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        let orch = test_orchestrator(migrated_test_db("rotation-team-runner-local").await);
        orch.db.local.execute_script(
            "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_generation,created_at,updated_at)
               VALUES('team-request','team:team','lane','ordinary:team-run','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,1,'queued',0,1,1);
             INSERT INTO prepared_ordinary_launches(request_id,job_id,run_id,session_id,turn_id,execution_id,prompt,reason,session_start_json,model,agent_config_json,runtime_capability_json,created_at)
               VALUES('team-request','j','team-run','s1','turn','e','prompt','resume','{}','','null','{}',1);",
        ).await.unwrap();
        assert!(orch
            .db
            .local
            .query_opt_text("SELECT id FROM runs WHERE id='team-run'", ())
            .await
            .unwrap()
            .is_none());
        let job = super::load_job(replica.clone(), "j".into(), "team rotation test")
            .await
            .unwrap();
        let session = crate::sessions::queries::get(&replica, "s1").await.unwrap();
        let launch_lock = orch.job_launch_lock("j");
        {
            let _guard = launch_lock.lock().unwrap();
            super::rotate_job_onto_successor(
                &orch,
                &replica,
                &job,
                &session,
                super::Rotation {
                    reason: RotationReason::CacheExpiry,
                    target_backend: None,
                    boundary: None,
                },
                0,
            )
            .unwrap_err()
        };
        assert_eq!(
            crate::sessions::queries::get(&replica, "s1")
                .await
                .unwrap()
                .status,
            crate::models::SessionStatus::Open
        );
        assert_eq!(
            replica
                .query_opt_i64("SELECT COUNT(*) FROM sessions WHERE job_id='j'", ())
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            replica
                .query_opt_text("SELECT current_session_id FROM jobs WHERE id='j'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("s1")
        );
    }
    #[tokio::test(flavor = "current_thread")]
    async fn rotation_release_failure_keeps_the_process_session_and_successor_unchanged() {
        let (orch, db) = standing_node("rotation-release-failure").await;
        db.execute_script(
            "INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,created_at,updated_at)
               VALUES('req','private-runtime','lane','ordinary:r1','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,1,'active','owner',1,1,1);",
        ).await.unwrap();
        let handle = orch
            .process_state
            .processes
            .lock()
            .unwrap()
            .remove("r1")
            .unwrap();
        orch.process_state.prepare_admission_claim(
            "r1".into(),
            crate::agent_process::process::ProcessAdmissionClaim {
                request_id: "req".into(),
                workspace_key: "private-runtime".into(),
                launch_key: "ordinary:r1".into(),
                owner: "owner".into(),
                generation: 1,
            },
        );
        orch.process_state
            .register_process("r1".into(), handle)
            .unwrap();
        db.exclusive(|conn| Box::pin(async move {
            conn.execute(
                "CREATE TRIGGER fail_rotation_release BEFORE UPDATE OF state ON runtime_admission_requests
                 WHEN NEW.state='released' BEGIN SELECT RAISE(ABORT, 'injected release failure'); END;", (),
            ).await?;
            Ok(())
        })).await.unwrap();
        let job = super::load_job(db.clone(), "j".into(), "release failure test")
            .await
            .unwrap();
        let session = crate::sessions::queries::get(&db, "s1").await.unwrap();
        let launch_lock = orch.job_launch_lock("j");
        {
            let _guard = launch_lock.lock().unwrap();
            super::rotate_job_onto_successor(
                &orch,
                &db,
                &job,
                &session,
                super::Rotation {
                    reason: RotationReason::CacheExpiry,
                    target_backend: None,
                    boundary: None,
                },
                0,
            )
            .unwrap_err()
        };
        assert!(orch.process_state.is_warm("r1"));
        assert!(orch.process_state.admission_claim("r1").is_some());
        assert_eq!(
            db.query_opt_text(
                "SELECT state FROM runtime_admission_requests WHERE request_id='req'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("active")
        );
        assert_eq!(
            crate::sessions::queries::get(&db, "s1")
                .await
                .unwrap()
                .status,
            crate::models::SessionStatus::Open
        );
        assert_eq!(
            db.query_opt_i64("SELECT COUNT(*) FROM sessions WHERE job_id='j'", ())
                .await
                .unwrap(),
            Some(1)
        );
        assert_eq!(
            db.query_opt_text("SELECT current_session_id FROM jobs WHERE id='j'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("s1")
        );

        db.exclusive(|conn| {
            Box::pin(async move {
                conn.execute("DROP TRIGGER fail_rotation_release", ())
                    .await?;
                Ok(())
            })
        })
        .await
        .unwrap();
        let successor = {
            let _guard = launch_lock.lock().unwrap();
            super::rotate_job_onto_successor(
                &orch,
                &db,
                &job,
                &session,
                super::Rotation {
                    reason: RotationReason::CacheExpiry,
                    target_backend: None,
                    boundary: None,
                },
                0,
            )
            .unwrap()
        };
        assert_ne!(successor, "s1");
        assert!(!orch.process_state.has_process("r1").unwrap_or(false));
        assert_eq!(
            db.query_opt_text(
                "SELECT state FROM runtime_admission_requests WHERE request_id='req'",
                ()
            )
            .await
            .unwrap()
            .as_deref(),
            Some("released")
        );
    }
    /// A durable-suspend or permission answer is delivered into the tool call
    /// the native conversation is waiting on, so it never rotates.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn answering_an_open_tool_call_never_reseeds() {
        let (orch, db) = failed_over_node("answer-keeps-native", true).await;
        super::continue_job_impl(
            crate::execution::jobs::WakeCause::Addressed,
            &orch,
            "j",
            None,
            None,
            Some(hold_resolution(true)),
        )
        .expect("the answer launches");

        assert_eq!(current_session(&db).await, "s1");
        for boundary in session_boundaries(&db).await {
            assert_ne!(boundary["kind"], "digest_reseed", "{boundary}");
        }
    }
    /// Acceptance 6. The last-request lookup prices the launch and may never
    /// gate it: with the lookup failing, the continuation launches on today's
    /// reading and says why in the log.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_last_request_lookup_still_launches_and_warns() {
        crate::log_capture::capture_log(super::CONTINUATION_LOG_TARGET);
        let (orch, db) = failed_over_node("failed-last-request", true).await;
        // The lookup attributes the request through its run's account; one that
        // is not text cannot be decoded, so the lookup fails while the schema
        // the launch's own event writes need stays whole.
        db.execute("UPDATE runs SET account_id = X'00' WHERE id = 'r1'", ())
            .await
            .unwrap();
        super::continue_job_impl(
            crate::execution::jobs::WakeCause::Addressed,
            &orch,
            "j",
            None,
            None,
            Some(hold_resolution(false)),
        )
        .expect("a failed lookup never refuses the launch");

        assert_eq!(current_session(&db).await, "s1", "unknown is not cold");
    }
    /// The pin the cache reading compares against is the one the launch will
    /// use: an unavailable pin is repinned before the reading, and a healthy pin
    /// is left exactly as it is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_launch_account_is_resolved_before_the_cache_reading() {
        let (orch, db) = failed_over_node("launch-account-preresolved", false).await;
        let orch = {
            use cairn_core_base::identity::CredentialStoreExt;
            let store = crate::credentials::CredentialStore::from_user_identity(
                &cairn_core_base::identity::UserIdentity {
                    user_id: "u".to_string(),
                    email: "u@example.com".to_string(),
                    name: "U".to_string(),
                    claude_auth: None,
                    codex_auth: None,
                    github_token: None,
                },
            );
            Orchestrator::builder(
                orch.db.clone(),
                orch.services.clone(),
                orch.config_dir.clone(),
                crate::surface_testing::surface_ports(),
            )
            .credential_store(Some(store))
            .build()
        };
        let [refused, replacement] = ["Work Max", "Personal Max"].map(|label| {
            orch.add_account(
                crate::credentials::ApiProvider::Anthropic,
                label.to_string(),
                crate::credentials::ProviderAuth::ClaudeProfile { oauth: None },
                None,
            )
            .unwrap()
            .id
        });
        db.execute(
            "UPDATE runs SET account_id = ?1 WHERE id = 'r1'",
            params![refused.clone()],
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE sessions SET account_id = ?1 WHERE id = 's1'",
            params![refused.clone()],
        )
        .await
        .unwrap();
        let job = super::load_job(db.clone(), "j".to_string(), "launch account")
            .await
            .unwrap();
        let session = || async { crate::sessions::queries::get(&db, "s1").await.unwrap() };

        // A healthy pin: resolution returns at the pin and writes nothing.
        let before = session().await;
        assert_eq!(
            super::launch_account_for_continuation(&orch, &db, &job, "p", &before, false)
                .as_deref(),
            Some(refused.as_str())
        );
        let after = session().await;
        assert_eq!(after.account_id, before.account_id);
        assert_eq!(
            after.updated_at, before.updated_at,
            "a healthy pin was rewritten"
        );

        // The refused account is blocked: the launch moves to the replacement
        // before the reading, and the reading sees the move.
        orch.record_account_health(
            &refused,
            Vec::new(),
            Some(crate::credentials::AccountBlock::Declared(i64::MAX)),
        )
        .unwrap();
        let launch = super::launch_account_for_continuation(&orch, &db, &job, "p", &after, false);
        assert_eq!(launch.as_deref(), Some(replacement.as_str()));
        assert_eq!(
            session().await.account_id.as_deref(),
            Some(replacement.as_str())
        );
    }
    #[test]
    fn reseed_seed_orders_header_digest_then_trigger() {
        // The seed content is HEADER + digest; applying it to the trigger yields
        // HEADER + digest + trigger, in that order (CAIRN-2534).
        let seed_content = build_reseed_seed_content("DIGEST_BODY", None);
        assert!(seed_content.contains("DIGEST_BODY"));

        let outcome = ReseedOutcome {
            new_session_id: "sess-new".to_string(),
            seed_content: seed_content.clone(),
        };
        let delivered = apply_reseed_seed("TRIGGER".to_string(), Some(&outcome));
        assert_eq!(delivered, format!("{seed_content}\n\nTRIGGER"));
    }
    /// Register a warm process with a recorded model and backend. The stdin is an
    /// in-memory writer so a live `send_set_model` (Claude) succeeds in tests.
    fn register_run(
        state: &AgentProcessState,
        run_id: &str,
        model: Option<&str>,
        backend: Option<&str>,
        account_id: Option<&str>,
    ) {
        let mut processes = state.processes.lock().unwrap();
        let child = Arc::new(Mutex::new(None));
        let stdin = Arc::new(Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(Vec::<u8>::new())),
        )));
        let mut handle = RunHandle::new(child, stdin, Some(format!("sess-{run_id}")), None);
        handle.transition_to_warm();
        handle.model = model.map(|m| m.to_string());
        handle.backend = backend.map(|b| b.to_string());
        handle.account_id = account_id.map(str::to_string);
        processes.register(run_id.to_string(), handle);
    }
    #[test]
    fn matching_provider_account_reuses_warm_process() {
        let state = AgentProcessState::default();
        register_run(&state, "run-account", Some("opus"), None, Some("account-a"));
        assert_eq!(
            ensure_reused_process_account(&state, "run-account", Some("account-a")).unwrap(),
            ReuseDecision::Reuse
        );
    }
    #[test]
    fn changed_provider_account_restarts_only_when_idle() {
        let state = AgentProcessState::default();
        register_run(&state, "run-account", Some("opus"), None, Some("account-a"));
        assert_eq!(
            ensure_reused_process_account(&state, "run-account", Some("account-b")).unwrap(),
            ReuseDecision::Restart
        );
        state.begin_turn("run-account", "turn-1");
        ensure_reused_process_account(&state, "run-account", Some("account-b")).unwrap_err();
    }
    #[test]
    fn a_move_back_off_codex_rotates_too() {
        // The other direction of the same change, which used to be invisible.
        // `backend_for_model` answers None for every Claude model, so a caller
        // that passed the inference straight through supplied None here — read as
        // "nothing to compare" — and a Codex session with a native handle then
        // took the Resume arm below, handing a Codex thread id to the Claude CLI
        // the spawn actually starts. Spelling the model's provider is what makes
        // the check symmetric.
        assert_eq!(
            decide_continue_action(
                "codex",
                Some("thread-existing"),
                Some(crate::backends::resolved_backend_for_model("fable")),
                PrefixCacheState::Warm,
                false
            ),
            ContinueAction::RotateToBackend("claude".to_string())
        );
    }
    /// CAIRN-3798, at the boundary that produced it. An ongoing thread carries
    /// its model on `jobs.model`; the Thread agent's own default has since
    /// resolved to a Codex model. Resuming must leave the Claude session exactly
    /// where it is — the persisted model was never edited, and rotating it onto
    /// Codex both destroyed the conversation and handed Codex a model it rejects
    /// (HTTP 400 for `fable` on a ChatGPT account).
    #[test]
    fn an_agent_default_does_not_rotate_an_untouched_thread() {
        let thread_agent_default =
            crate::models::ModelSelection::new("codex", crate::models::Model::new("gpt-5.6-sol"));
        let desired =
            crate::backends::effective_backend_name(Some(&thread_agent_default), Some("fable"));
        assert_eq!(desired.as_deref(), Some("claude"));
    }
    /// The other half of the same rule: a model the operator actually chose in
    /// the thread's model menu still moves the session onto its provider. What
    /// changed is who may name the provider, not whether a switch takes effect.
    #[test]
    fn an_operator_model_switch_still_rotates() {
        let thread_agent_default =
            crate::models::ModelSelection::new("claude", crate::models::Model::new("fable"));
        let desired = crate::backends::effective_backend_name(
            Some(&thread_agent_default),
            Some("gpt-5.6-sol"),
        );
        assert_eq!(desired.as_deref(), Some("codex"));
    }
    #[test]
    fn matching_model_reuses_without_set_model() {
        let state = AgentProcessState::default();
        register_run(&state, "run-1", Some("opus"), None, None);
        let decision = ensure_reused_process_model(&state, "run-1", Some("opus")).unwrap();
        assert_eq!(decision, ReuseDecision::Reuse);
    }
    fn assert_agy_model_reuses(selected: &str, effort: Option<&str>) {
        let state = AgentProcessState::default();
        let (resolved, _) =
            cairn_models::session::agy::launch::resolve_acp_model(Some(selected), effort).unwrap();
        let mut process = RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(None)),
            Some("sess-agy".to_string()),
            None,
        );
        process.transition_to_warm();
        crate::backends::agy::register_launched_process(
            &state,
            "run-agy",
            process,
            Some(selected),
            cairn_models::interface::session::SessionFacts {
                provider: "agy".to_string(),
                backend_session_id: Some("conversation-agy".to_string()),
                account_id: None,
                host: "test".to_string(),
                model: Some(resolved.clone()),
            },
        )
        .unwrap();
        assert_eq!(
            ensure_reused_process_model(&state, "run-agy", Some(selected)).unwrap(),
            ReuseDecision::Reuse
        );
        assert_eq!(state.get_model("run-agy").as_deref(), Some(selected));
        assert_eq!(state.reported_model_and_window("run-agy").0, Some(resolved));
    }
    #[test]
    fn agy_legacy_suffixed_model_reuses() {
        assert_agy_model_reuses("gemini-4-neon-high", None);
    }
    #[test]
    fn agy_base_model_with_effort_reuses() {
        assert_agy_model_reuses("gemini-4-neon", Some("high"));
    }
    #[test]
    fn no_desired_model_reuses() {
        let state = AgentProcessState::default();
        register_run(&state, "run-1", Some("opus"), None, None);
        let decision = ensure_reused_process_model(&state, "run-1", None).unwrap();
        assert_eq!(decision, ReuseDecision::Reuse);
    }
    #[test]
    fn changed_model_requests_restart_when_idle() {
        let state = AgentProcessState::default();
        register_run(&state, "run-1", Some("sonnet"), None, None);
        let decision = ensure_reused_process_model(&state, "run-1", Some("opus")).unwrap();
        assert_eq!(decision, ReuseDecision::Restart);
        // No unconfirmed in-place switch: tracked model is left unchanged; the
        // fresh process records the new model at startup.
        assert_eq!(state.get_model("run-1"), Some("sonnet".to_string()));
    }
    #[test]
    fn changed_model_errors_when_busy() {
        let state = AgentProcessState::default();
        register_run(&state, "run-1", Some("opus"), None, None);
        // Mid-turn: a restart would kill active work → error instead.
        state.begin_turn("run-1", "turn-1");
        ensure_reused_process_model(&state, "run-1", Some("sonnet")).unwrap_err();
    }
    use super::inherited_head;
    use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
    use cairn_core_base::jj::{create_bookmark_at, ensure_project_store, JjEnv};
    use std::path::PathBuf;
    use tempfile::TempDir;
    /// A store holding two real commits on `main`, with the tempdirs that keep
    /// it alive.
    struct InheritFixture {
        _home: TempDir,
        _project: TempDir,
        jj: JjEnv,
        store: PathBuf,
        first: String,
        second: String,
    }
    /// `None` when jj is not resolvable on this machine, matching the skip
    /// convention the rest of the real-store suites use.
    fn inherit_fixture() -> Option<InheritFixture> {
        let bin = jj_bin()?;
        let home = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        init_project(project.path());
        let first = git_stdout(project.path(), &["rev-parse", "HEAD"]);
        std::fs::write(project.path().join("second.rs"), "second\n").unwrap();
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-q", "-m", "second"]);
        let second = git_stdout(project.path(), &["rev-parse", "HEAD"]);

        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let store = home.path().join("jj-stores").join("proj");
        ensure_project_store(&jj, &store, project.path()).unwrap();
        Some(InheritFixture {
            _home: home,
            _project: project,
            jj,
            store,
            first,
            second,
        })
    }
    /// A commit id that is well-formed and absent from the store — the shape a
    /// recorded row takes after its commit is abandoned or was never fetched.
    const ABSENT_COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
    /// Rung one: the store is the authority. A resolvable recorded base does not
    /// get a say while the branch itself still resolves.
    #[test]
    #[serial_test::serial(jj)]
    fn the_live_bookmark_outranks_a_resolvable_recorded_base() {
        let Some(fx) = inherit_fixture() else {
            eprintln!("skipping the_live_bookmark_outranks_a_resolvable_recorded_base: no jj");
            return;
        };
        create_bookmark_at(&fx.jj, &fx.store, "agent/parent", &fx.first).unwrap();

        let head = inherited_head(
            &fx.jj,
            &fx.store,
            "agent/parent",
            Some(&fx.second),
            "main",
            |_| None,
        );

        assert_eq!(
            head, fx.first,
            "the branch's own bookmark is where the branch is; the recorded row is not"
        );
    }
    /// Rung two: the recorded base is used, but only once the branch is gone AND
    /// the store can still produce the commit it names.
    #[test]
    #[serial_test::serial(jj)]
    fn a_resolvable_recorded_base_is_used_once_the_bookmark_is_gone() {
        let Some(fx) = inherit_fixture() else {
            eprintln!(
                "skipping a_resolvable_recorded_base_is_used_once_the_bookmark_is_gone: no jj"
            );
            return;
        };

        let head = inherited_head(
            &fx.jj,
            &fx.store,
            "agent/never-created",
            Some(&fx.first),
            "main",
            |_| None,
        );

        assert_eq!(
            head, fx.first,
            "a recorded commit the store can still produce is a legitimate degraded start"
        );
    }
    /// Rung three, and the whole point of the rung: a recorded commit the store
    /// cannot resolve is refused, not carried forward. This is the case that
    /// used to mint a job at a coordinate materialization would later fail on.
    #[test]
    #[serial_test::serial(jj)]
    fn an_unresolvable_recorded_base_is_refused_for_the_live_base_branch() {
        let Some(fx) = inherit_fixture() else {
            eprintln!("skipping an_unresolvable_recorded_base_is_refused: no jj");
            return;
        };
        let base_tip = fx.second.clone();

        let head = inherited_head(
            &fx.jj,
            &fx.store,
            "agent/never-created",
            Some(ABSENT_COMMIT),
            "main",
            |revision| (revision == "main").then(|| base_tip.clone()),
        );

        assert_eq!(
            head, fx.second,
            "the floor is the job's own base branch, resolved live"
        );
    }
    /// The same floor carries a job whose parent recorded nothing at all — the
    /// state every sub-agent task, call, and workflow child is in when its
    /// parent's row was never written.
    #[test]
    #[serial_test::serial(jj)]
    fn an_absent_recorded_base_falls_through_to_the_live_base_branch() {
        let Some(fx) = inherit_fixture() else {
            eprintln!("skipping an_absent_recorded_base_falls_through: no jj");
            return;
        };
        let base_tip = fx.second.clone();

        let head = inherited_head(
            &fx.jj,
            &fx.store,
            "agent/never-created",
            None,
            "main",
            |revision| (revision == "main").then(|| base_tip.clone()),
        );

        assert_eq!(head, fx.second);
    }
    use super::{select_job_coordinate, CoordinateRequest, ParentCoordinate};
    use crate::execution::step_behavior::StepBehavior;
    /// Plain inheritance: degrades through the ladder when the parent's branch
    /// cannot be resolved. The strict grade the delegation edge uses is pinned
    /// beside the node that emits it.
    fn inherits() -> StepBehavior {
        StepBehavior {
            mints_branch: false,
            inherits_branch: true,
            requires_parent_head: false,
        }
    }
    fn child_request(parent_job_id: Option<&str>) -> CoordinateRequest<'_> {
        CoordinateRequest {
            adopt_head: None,
            job_id: "child-job",
            parent_job_id,
            existing_branch: None,
            recorded_base: None,
            base_ref: "main",
        }
    }
    #[test]
    #[serial_test::serial(jj)]
    fn startup_refuses_scaffolded_continuity_inheritance_and_restart() {
        let fx = inherit_fixture().expect("real jj required for startup conflict regression");
        std::fs::write(
            fx._project.path().join("JJ-CONFLICT-README"),
            "legacy scaffolding\n",
        )
        .unwrap();
        git(fx._project.path(), &["add", "-A"]);
        git(
            fx._project.path(),
            &["commit", "-q", "-m", "legacy scaffolded tip"],
        );
        let flagged = git_stdout(fx._project.path(), &["rev-parse", "HEAD"]);
        ensure_project_store(&fx.jj, &fx.store, fx._project.path()).unwrap();
        create_bookmark_at(&fx.jj, &fx.store, "agent/broken", &flagged).unwrap();
        assert!(
            !cairn_core_base::jj::branch_has_conflict(&fx.jj, &fx.store, "agent/broken").unwrap(),
            "the tree check must catch scaffolding even without a native conflict flag"
        );

        let minted = "agent/successor";
        let error = select_job_coordinate(
            &mints(),
            CoordinateRequest {
                job_id: "successor",
                parent_job_id: None,
                existing_branch: None,
                recorded_base: None,
                base_ref: "main",
                adopt_head: Some(&flagged),
            },
            &fx.jj,
            &fx.store,
            |_| unreachable!(),
            || Ok(minted.to_string()),
            |_| None,
        )
        .unwrap_err();
        assert!(
            error.contains(&flagged) && error.contains("scaffolding"),
            "{error}"
        );
        assert!(cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, minted).is_none());

        for strict in [false, true] {
            let mut behavior = inherits();
            behavior.requires_parent_head = strict;
            let error = select_job_coordinate(
                &behavior,
                child_request(Some("parent")),
                &fx.jj,
                &fx.store,
                |_| {
                    Ok(ParentCoordinate {
                        branch: Some("agent/broken".to_string()),
                        recorded_base: Some(fx.first.clone()),
                    })
                },
                || unreachable!(),
                |_| None,
            )
            .unwrap_err();
            assert!(
                error.contains(&flagged) && error.contains("agent/broken"),
                "{error}"
            );
        }
        let error = select_job_coordinate(
            &mints(),
            CoordinateRequest {
                job_id: "restart",
                parent_job_id: None,
                existing_branch: Some("agent/broken"),
                recorded_base: Some(&fx.first),
                base_ref: "main",
                adopt_head: None,
            },
            &fx.jj,
            &fx.store,
            |_| unreachable!(),
            || unreachable!(),
            |_| None,
        )
        .unwrap_err();
        assert!(
            error.contains(&flagged) && error.contains("Restarting"),
            "{error}"
        );
    }
    /// A branchless mode is not "no opinion": it puts the job on its base
    /// branch. That is right for a node authored that way and wrong for a
    /// delegated task, which is the substance of CAIRN-3309.
    #[test]
    #[serial_test::serial(jj)]
    fn a_branchless_mode_stays_on_the_base_branch() {
        let Some(fx) = inherit_fixture() else {
            eprintln!("skipping a_branchless_mode_stays_on_the_base_branch: no jj");
            return;
        };
        create_bookmark_at(&fx.jj, &fx.store, "agent/parent", &fx.first).unwrap();
        let base_tip = fx.second.clone();

        let (branch, base_commit) = select_job_coordinate(
            &StepBehavior {
                mints_branch: false,
                inherits_branch: false,
                requires_parent_head: false,
            },
            child_request(Some("parent-job")),
            &fx.jj,
            &fx.store,
            |_| unreachable!("a branchless job never reads its parent's coordinate"),
            || unreachable!("a branchless job mints nothing"),
            move |revision| (revision == "main").then(|| base_tip.clone()),
        )
        .unwrap();

        assert_eq!(branch, None, "the job owns no branch");
        assert_eq!(
            base_commit.as_deref(),
            Some(fx.second.as_str()),
            "it starts at its base branch, regardless of where any parent's branch sits"
        );
    }
    /// A branchless parent is a real authored coordinate, not broken lineage.
    /// Its child remains branchless and resolves the parent's inherited base ref
    /// live rather than minting a writable branch.
    #[test]
    #[serial_test::serial(jj)]
    fn a_branchless_parent_preserves_the_base_coordinate() {
        let Some(fx) = inherit_fixture() else {
            eprintln!("skipping a_branchless_parent_preserves_the_base_coordinate: no jj");
            return;
        };
        let base_tip = fx.second.clone();

        let (branch, base_commit) = select_job_coordinate(
            &inherits(),
            child_request(Some("parent-job")),
            &fx.jj,
            &fx.store,
            |_| {
                Ok(ParentCoordinate {
                    branch: None,
                    recorded_base: Some(fx.first.clone()),
                })
            },
            || unreachable!("an inheriting job mints nothing"),
            move |revision| (revision == "main").then(|| base_tip.clone()),
        )
        .expect("a branchless parent delegates from its live base ref");

        assert_eq!(branch, None);
        assert_eq!(base_commit.as_deref(), Some(fx.second.as_str()));
    }
    /// The same refusal one step earlier: a job that inherits but was never
    /// re-parented has no edge to follow at all.
    #[test]
    #[serial_test::serial(jj)]
    fn missing_lineage_refuses_the_spawn() {
        let Some(fx) = inherit_fixture() else {
            eprintln!("skipping missing_lineage_refuses_the_spawn: no jj");
            return;
        };

        select_job_coordinate(
            &inherits(),
            child_request(None),
            &fx.jj,
            &fx.store,
            |_| unreachable!("there is no parent to load"),
            || unreachable!("an inheriting job mints nothing"),
            |_| None,
        )
        .expect_err("an inheriting job with no parent_job_id must not fall through to base");
    }
    // ---- Continuity across executions -----------------------------------
    //
    /// A real project with a claimed job about to prepare for the first time, as
    /// advancement dispatches it: already `running`, with no run yet.
    async fn job_about_to_prepare(name: &str) -> Option<(TempDir, Orchestrator)> {
        jj_bin()?;
        let project = TempDir::new().unwrap();
        init_project(project.path());
        let repo = project.path().to_string_lossy().replace('\'', "''");
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "review", "name": "Review", "trigger": "manual",
                "nodes": [{"id":"a","name":"Review","nodeType":"agent","position":{"x":0,"y":0}}],
                "edges": []
            },
            "agents":{}, "skills":{}, "tools":{},
            "triggerContext":{"projectId":"p","issueId":"i","triggerType":"manual"},
            "createdAt":0
        })
        .to_string()
        .replace('\'', "''");
        let db = migrated_test_db(name).await;
        db.execute_script(format!(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','default','P','p','{repo}',1,1);
             INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at) VALUES('i','p',1,'I','active',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq,snapshot) VALUES('e','review','i','p','running',1,1,'{snapshot}');
             INSERT INTO jobs(id,execution_id,recipe_node_id,project_id,issue_id,status,uri_segment,node_name,created_at,updated_at) VALUES('j','e','a','p','i','running','a','Review',1,1);"
        ))
        .await
        .unwrap();
        let config_dir = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            Arc::new(db),
            Arc::new(SearchIndex::open_or_create(config_dir.join("search.db")).unwrap()),
        ));
        let mut services = TestServicesBuilder::new().build();
        services.git = Arc::new(cairn_core_base::services::RealGitClient);
        Some((
            project,
            Orchestrator::builder(
                state,
                Arc::new(services),
                config_dir,
                crate::surface_testing::surface_ports(),
            )
            .build(),
        ))
    }
    /// A second start that waited on the launch lock behind the first's
    /// preparation finds that launch and does nothing. Preparing again would be
    /// refused at the initial turn, and failing that start fails the winner.
    ///
    /// The winner is Build's builder under a confirmed plan the base moved
    /// under, so the same real store also proves the plan-freshness seed: the
    /// launch names the planned file the base changed and not the one it left
    /// alone; an unmoved base, a version older than the written-commit column,
    /// and a failed lookup each say so without the warning. Re-entry measures
    /// to the live fork point of the branch with its base, never the builder's
    /// own head or the archival `jobs.base_commit`. Evidence repeats until the
    /// turn carrying it reaches a process, and then not again for that base.
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn a_duplicate_start_behind_a_prepared_launch_leaves_it_alone() {
        let Some((project, orch)) = job_about_to_prepare("prepare-duplicate-start").await else {
            return;
        };
        let db = orch.db.local.clone();
        let (written, moved) = builder_under_a_plan_the_base_moved_under(&project, &db).await;

        let winner = prepared(super::prepare_job(&orch, "j").unwrap());
        match super::prepare_job(&orch, "j").unwrap() {
            super::super::JobPreparation::AlreadyLaunching { run_id } => {
                assert_eq!(run_id, winner.run_id);
            }
            super::super::JobPreparation::Prepared(prepared) => {
                panic!("a second launch was prepared as run {}", prepared.run_id)
            }
            super::super::JobPreparation::HeldForReservation { reason } => {
                panic!("a duplicate start was held: {reason}")
            }
        }

        for (sql, expected) in [
            ("SELECT COUNT(*) FROM runs WHERE job_id='j'", 1),
            (
                "SELECT COUNT(*) FROM turns WHERE job_id='j' AND state='pending'",
                1,
            ),
            ("SELECT COUNT(*) FROM turns WHERE job_id='j'", 1),
            (
                "SELECT COUNT(*) FROM events WHERE event_type='system:error'",
                0,
            ),
        ] {
            assert_eq!(
                db.query_opt_i64(sql, ()).await.unwrap(),
                Some(expected),
                "{sql}"
            );
        }
        assert_eq!(
            db.query_opt_text("SELECT status FROM jobs WHERE id='j'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("running")
        );

        // ---- Plan freshness, on the same store ----
        const WARNING: &str = "The base moved";
        let short = |commit: &str| commit[..12].to_string();
        // The freshness line(s) name commits; the embedded plan body names none.
        let line_naming = |text: &str, commit: &str| -> String {
            text.lines()
                .find(|line| line.contains(&short(commit)))
                .unwrap_or_else(|| panic!("no line names {commit}: {text}"))
                .to_string()
        };
        assert_eq!(
            db.query_opt_text("SELECT base_commit FROM jobs WHERE id='j'", ())
                .await
                .unwrap()
                .as_deref(),
            Some(moved.as_str()),
            "the premise: the builder starts at the moved base"
        );
        let prompt = &winner.prompt;
        assert!(
            prompt.contains("Edit `b.rs`"),
            "the plan is embedded: {prompt}"
        );
        let notice = &prompt[prompt.find(WARNING).expect("the base-moved warning")..];
        assert!(notice.contains("`a.rs`"), "{notice}");
        assert!(notice.contains("cairn/42 change A"), "{notice}");
        assert!(
            !notice.contains("b.rs"),
            "the unchanged planned file: {notice}"
        );
        let winner_turn = winner.turn_id.clone();
        drop(winner);
        let checked = || {
            let db = db.clone();
            async move {
                db.query_opt_text("SELECT plan_checked_base_commit FROM jobs WHERE id='j'", ())
                    .await
                    .unwrap()
            }
        };
        let pending = |turn: String| {
            let db = db.clone();
            async move {
                db.query_opt_text(
                    "SELECT plan_notice_base_commit FROM turns WHERE id=?1",
                    params![turn],
                )
                .await
                .unwrap()
            }
        };
        assert_eq!(
            pending(winner_turn.clone()).await.as_deref(),
            Some(moved.as_str()),
            "the launch turn carries the base its notice measured against"
        );
        assert_eq!(
            checked().await,
            None,
            "composing a launch is not delivering it"
        );

        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, project.path());
        let compose = |start: String| {
            let (db, store) = (db.clone(), store.clone());
            async move {
                super::compose_launch_inputs(
                    db,
                    "j".to_string(),
                    Some((store.as_path(), Ok(start))),
                )
                .await
                .expect("launch inputs compose")
                .0
            }
        };
        let set_written = |commit: Option<String>| {
            let db = db.clone();
            async move {
                db.execute(
                    "UPDATE artifacts SET written_at_commit = ?1 WHERE id = 'a-plan'",
                    params![commit],
                )
                .await
                .unwrap();
            }
        };

        // An unmoved base: one line naming the written commit, no warning.
        let unmoved = compose(written.clone()).await;
        let line = line_naming(&unmoved, &written);
        assert!(line.contains("none") && !line.contains("a.rs"), "{line}");

        // A version stored before the column: a ceiling counted from the
        // planner's recorded base, never presented as the written commit.
        set_written(None).await;
        let unrecorded = compose(moved.clone()).await;
        line_naming(&unrecorded, &written);

        // A failed lookup is a visible diagnostic and the launch still prepares.
        set_written(Some(ABSENT_COMMIT.to_string())).await;
        db.execute_script(
            "UPDATE runs SET status='live' WHERE job_id='j';
             UPDATE turns SET state='complete' WHERE job_id='j';",
        )
        .await
        .unwrap();
        let relaunch = prepared(
            super::prepare_job(&orch, "j")
                .expect("a failed freshness lookup never fails preparation"),
        );
        let prompt = &relaunch.prompt;
        assert!(prompt.contains("Edit `a.rs`"), "{prompt}");
        let (relaunch_turn, relaunch_run) = (relaunch.turn_id.clone(), relaunch.run_id.clone());
        drop(relaunch);
        assert_eq!(
            pending(relaunch_turn.clone()).await,
            None,
            "a failed comparison is never pending delivery"
        );
        assert_eq!(checked().await, None);

        // Re-entry: the plan was written at the base the builder carries and
        // the builder's own commit edits `a.rs`. Its own work is not the base
        // moving, though a range ending at its head would say it was.
        set_written(Some(moved.clone())).await;
        const OWN_BRANCH: &str = "agent/p-1-builder-own";
        git(project.path(), &["checkout", "-q", "-b", OWN_BRANCH]);
        std::fs::write(project.path().join("a.rs"), "the builder's edit\n").unwrap();
        git(
            project.path(),
            &["commit", "-q", "-am", "the builder's own edit"],
        );
        let own_head = git_stdout(project.path(), &["rev-parse", "HEAD"]);
        git(project.path(), &["checkout", "-q", "main"]);
        import_project_store_locked(&orch, &db, "p", &jj, &store, project.path(), "test import")
            .unwrap();
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&jj, &store, OWN_BRANCH).as_deref(),
            Some(own_head.as_str()),
        );
        // The archival base is left stale at `written`: re-entry must not
        // resolve against it.
        db.execute(
            "UPDATE jobs SET branch = ?1, base_commit = ?2 WHERE id = 'j'",
            params![OWN_BRANCH, written.as_str()],
        )
        .await
        .unwrap();
        let head_ended = compose(own_head).await;
        assert!(
            head_ended.contains(WARNING) && head_ended.contains("`a.rs`"),
            "the discriminator: a head-ended range blames the base: {head_ended}"
        );
        let set_checked = |commit: Option<String>| {
            let db = db.clone();
            async move {
                db.execute(
                    "UPDATE jobs SET plan_checked_base_commit = ?1 WHERE id = 'j'",
                    params![commit],
                )
                .await
                .unwrap();
            }
        };
        let (orch_ref, repository) = (&orch, project.path());
        let resume = |turn: String| {
            let db = db.clone();
            async move {
                let job = load_job(db.clone(), "j".to_string(), "Job not found")
                    .await
                    .unwrap();
                super::super::stale_plan::resume_notice(orch_ref, db, &job, Some(repository), &turn)
                    .await
            }
        };
        // The launch's notice never reached a process: the next continuation
        // on the same base repeats it, and so does one after that until a
        // turn carrying it is taken by a process.
        set_checked(None).await;
        for turn in [winner_turn.clone(), relaunch_turn.clone()] {
            resume(turn.clone())
                .await
                .expect("undelivered evidence is repeated");
            assert_eq!(pending(turn).await.as_deref(), Some(moved.as_str()));
            assert_eq!(checked().await, None, "composition does not deliver");
        }
        // A warm process that overtook the relaunch binds and publishes its
        // turn, then the send fails: publication is not receipt, so the
        // evidence stays pending and the next continuation repeats it.
        let session = db
            .query_opt_text(
                "SELECT session_id FROM runs WHERE id=?1",
                params![relaunch_run.as_str()],
            )
            .await
            .unwrap()
            .unwrap_or_default();
        let overtaken = cairn_core_base::storage::PreparedOrdinaryLaunch {
            launch_branch: None,
            resume_json: None,
            request_id: "req-overtaken".into(),
            job_id: "j".into(),
            run_id: relaunch_run.clone(),
            session_id: session.clone(),
            turn_id: relaunch_turn.clone(),
            execution_id: "e".into(),
            prompt: "the relaunch prompt".into(),
            reason: crate::models::TurnStartReason::FollowUp,
            session_start: cairn_core_base::storage::PreparedSessionStart::New {
                session_id: session,
            },
            model: String::new(),
            agent_config: serde_json::Value::Null,
            output_schema: None,
            runtime_capability: serde_json::from_value(serde_json::json!({"class":"dedicated_process","lane":"lane","host_requirement":{"requirement":"resident_on","host_kind":"runner"},"claim":{"resident_process_units":1,"server_instance_key":null,"logical_stream_units":1,"estimated_memory_bytes":null},"supports_warm_reuse":true})).unwrap(),
            provider_account_id: None,
            identity_override: None,
            origin: cairn_core_base::storage::LaunchOrigin::Background,
            created_at: 1,
        };
        assert!(
            super::deliver_prepared_warm_continuation(&orch, &db, &relaunch_run, &overtaken, "p")
                .is_err(),
            "no process holds the run, so the warm send fails"
        );
        assert_eq!(checked().await, None, "a failed send delivers nothing");
        assert!(resume(winner_turn.clone()).await.is_some());
        // Receipt: the call each handoff seam makes once its backend took the
        // prompt (a cold session start or a warm send).
        super::super::stale_plan::confirm_delivered(&orch, &relaunch_turn, &relaunch_run);
        assert_eq!(checked().await.as_deref(), Some(moved.as_str()));
        assert_eq!(
            resume(winner_turn.clone()).await,
            None,
            "a delivered base is not repeated"
        );

        // The builder was last told at `written`, and the base change to
        // `a.rs` has since been carried onto its branch. The archival base
        // still says `written`; only the live fork point finds the change.
        set_written(Some(written.clone())).await;
        set_checked(Some(written.clone())).await;
        let note = resume(winner_turn.clone())
            .await
            .expect("a newly carried base gets its freshness evidence");
        assert!(note.contains("`a.rs`"), "{note}");
        assert!(note.contains("cairn/42 change A"), "{note}");
        assert!(!note.contains("the builder's own edit"), "{note}");
        assert!(!note.contains("b.rs"), "{note}");
        assert_eq!(checked().await.as_deref(), Some(written.as_str()));
        super::super::stale_plan::confirm_delivered_on(&db, &winner_turn)
            .await
            .unwrap();
        assert_eq!(checked().await.as_deref(), Some(moved.as_str()));
        assert_eq!(
            resume(winner_turn).await,
            None,
            "the next continuation after delivery hears nothing"
        );
    }
    /// Make the fixture's job Build's builder, fed by a completed planner
    /// whose confirmed plan v1 names `a.rs` and `b.rs` and was written at
    /// `written`; `main` then advances to `moved` by changing `a.rs` only.
    /// Returns `(written, moved)`.
    async fn builder_under_a_plan_the_base_moved_under(
        project: &TempDir,
        db: &Arc<cairn_core_base::storage::LocalDb>,
    ) -> (String, String) {
        std::fs::write(project.path().join("a.rs"), "a\n").unwrap();
        std::fs::write(project.path().join("b.rs"), "b\n").unwrap();
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-q", "-m", "plan base"]);
        let written = git_stdout(project.path(), &["rev-parse", "HEAD"]);
        std::fs::write(project.path().join("a.rs"), "a moved\n").unwrap();
        git(
            project.path(),
            &["commit", "-q", "-am", "cairn/42 change A"],
        );
        let moved = git_stdout(project.path(), &["rev-parse", "HEAD"]);

        let recipe = crate::models::RecipeFile::from_yaml(include_str!(
            "../../../../../packs/core/recipes/build.yaml"
        ))
        .unwrap()
        .into_recipe(None, Some("p".to_string()));
        let agent_node = |agent: &str| {
            recipe
                .nodes
                .iter()
                .find(|node| {
                    node.agent_config
                        .as_ref()
                        .and_then(|config| config.agent_config_id.as_deref())
                        == Some(agent)
                })
                .unwrap()
                .id
                .clone()
        };
        let (planner, builder) = (agent_node("planner"), agent_node("build"));
        let snapshot = crate::models::ExecutionSnapshot::new(
            crate::models::RecipeSnapshot {
                id: recipe.id.clone(),
                name: recipe.name.clone(),
                description: recipe.description.clone(),
                trigger: recipe.trigger.clone(),
                nodes: recipe.nodes.clone(),
                edges: recipe.edges.clone(),
            },
            Default::default(),
            Default::default(),
            crate::models::TriggerContext {
                issue_id: Some("i".to_string()),
                project_id: "p".to_string(),
                trigger_type: crate::models::TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        )
        .to_json()
        .unwrap();
        let plan = serde_json::json!({
            "title": "Plan",
            "content": "1. Edit `a.rs`.\n2. Edit `b.rs`.",
        })
        .to_string();
        db.execute(
            "UPDATE executions SET snapshot = ?1 WHERE id = 'e'",
            params![snapshot.as_str()],
        )
        .await
        .unwrap();
        db.execute(
            "UPDATE jobs SET recipe_node_id = ?1, uri_segment = 'builder' WHERE id = 'j'",
            params![builder.as_str()],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO jobs (id, execution_id, recipe_node_id, project_id, issue_id, status, uri_segment, node_name, base_commit, created_at, updated_at)
             VALUES ('jp', 'e', ?1, 'p', 'i', 'complete', 'planner', 'Planner', ?2, 1, 1)",
            params![planner.as_str(), written.as_str()],
        )
        .await
        .unwrap();
        db.execute(
            "INSERT INTO artifacts (id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at, written_at_commit)
             VALUES ('a-plan', 'jp', 'plan', 1, ?1, 1, 'plan', 1, 1, ?2)",
            params![plan.as_str(), written.as_str()],
        )
        .await
        .unwrap();
        (written, moved)
    }
    /// A warm process keeps its run `live` with no turn active. That run does not
    /// own a launch, so a start against it still prepares one, and admission
    /// decides later whether the warm process serves it.
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn a_start_against_a_warm_run_still_prepares_a_launch() {
        let Some((_project, orch)) = job_about_to_prepare("prepare-warm-run").await else {
            return;
        };
        let db = orch.db.local.clone();
        let first = prepared(super::prepare_job(&orch, "j").unwrap());
        let warm_run = first.run_id.clone();
        drop(first);
        db.execute_script(
            "UPDATE runs SET status='live' WHERE job_id='j';
             UPDATE turns SET state='complete' WHERE job_id='j';",
        )
        .await
        .unwrap();

        let second = prepared(super::prepare_job(&orch, "j").unwrap());

        assert_ne!(second.run_id, warm_run);
        assert_eq!(
            db.query_opt_i64(
                "SELECT COUNT(*) FROM turns WHERE job_id='j' AND state='pending'",
                ()
            )
            .await
            .unwrap(),
            Some(1)
        );
    }
    /// cairn/5387 replayed. A builder owns a branch ahead of its base; a resume
    /// finds no provider account and is refused before any process receives it,
    /// leaving a `launch_refused` turn and a run that never attached. The node
    /// must rest where it was, so advancement claims nothing and the cold-start
    /// funnel is never entered; and if anything re-dispatches it anyway, the
    /// restart continues on its own branch rather than failing on it.
    #[tokio::test(flavor = "multi_thread")]
    #[serial_test::serial(jj)]
    async fn a_refused_resume_holds_the_node_and_leaves_its_branch_untouched() {
        let Some((project, orch)) = job_about_to_prepare("refused-resume-replay").await else {
            return;
        };
        let db = orch.db.local.clone();
        drop(prepared(super::prepare_job(&orch, "j").unwrap()));
        let base = db
            .query_opt_text("SELECT base_commit FROM jobs WHERE id='j'", ())
            .await
            .unwrap()
            .expect("the first launch records the base");

        // The job's own work: a branch it owns, committed ahead of the base.
        const OWN_BRANCH: &str = "agent/p-1-review-6";
        git(project.path(), &["checkout", "-q", "-b", OWN_BRANCH]);
        std::fs::write(project.path().join("work.rs"), "pub fn work() {}\n").unwrap();
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-q", "-m", "the job's work"]);
        let own_head = git_stdout(project.path(), &["rev-parse", "HEAD"]);
        git(project.path(), &["checkout", "-q", "main"]);
        db.execute(
            "UPDATE jobs SET branch = ?1 WHERE id = 'j'",
            params![OWN_BRANCH],
        )
        .await
        .unwrap();

        // The turn it ran to the end, as the job rests before the resume.
        db.execute_script(
            "UPDATE turns SET state='complete', ended_at=2 WHERE job_id='j';
             UPDATE runs SET status='crashed' WHERE job_id='j';",
        )
        .await
        .unwrap();
        crate::execution::advancement::recompute_job(&orch, "j").unwrap();
        let resting = db
            .query_opt_text("SELECT status FROM jobs WHERE id='j'", ())
            .await
            .unwrap()
            .unwrap();
        assert_ne!(
            resting, "pending",
            "the fixture's premise is a node at rest"
        );

        // What the refused resume leaves behind, then the re-derivation its
        // launch guard runs.
        db.execute_script(
            "INSERT INTO runs (id, project_id, job_id, status, session_id, exit_reason, created_at, updated_at, start_mode)
             SELECT 'refused-run', 'p', 'j', 'crashed', current_session_id, 'launch_attach_failed', 3, 3, 'resume'
               FROM jobs WHERE id = 'j';
             INSERT INTO turns (id, session_id, job_id, sequence, state, start_reason, end_reason, created_at, ended_at, updated_at)
             SELECT 'refused-turn', current_session_id, 'j', 2, 'cancelled', 'follow_up', 'launch_refused', 3, 3, 3
               FROM jobs WHERE id = 'j';",
        )
        .await
        .unwrap();
        crate::execution::advancement::recompute_job(&orch, "j").unwrap();

        assert_eq!(
            db.query_opt_text("SELECT status FROM jobs WHERE id='j'", ())
                .await
                .unwrap()
                .as_deref(),
            Some(resting.as_str()),
            "a launch nothing received is not work: the node rests where it was"
        );
        let claimed = crate::execution::advancement::advance_execution_with_actions(&orch, "e")
            .await
            .unwrap();
        assert!(
            claimed.is_empty(),
            "advancement must not claim the node, which would cold-start it: {claimed:?}"
        );

        // A re-dispatch from elsewhere (an owner sweep, an operator start) is a
        // restart of a job that owns its branch, not a mint onto a stale name.
        drop(prepared(super::prepare_job(&orch, "j").expect(
            "a restart on the job's own branch ahead of its base prepares",
        )));
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, project.path());
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&jj, &store, OWN_BRANCH).as_deref(),
            Some(own_head.as_str()),
            "the branch's committed work is where it was"
        );
        assert_eq!(
            db.query_opt_text("SELECT branch FROM jobs WHERE id='j'", ())
                .await
                .unwrap()
                .as_deref(),
            Some(OWN_BRANCH)
        );
        assert_eq!(
            db.query_opt_text("SELECT base_commit FROM jobs WHERE id='j'", ())
                .await
                .unwrap(),
            Some(base),
            "and the job is still measured against the base it recorded"
        );
    }
    use super::super::persistence::load_job;
    use super::import_project_store_locked;
    use super::prepare_store_coordinate;
    use super::resolve_continuation;
    use crate::db_records::DbJob;
    use crate::execution::continuity::Continuation;
    use crate::models::Continuity;
    /// A project whose `main` holds two commits and whose
    /// `agent/proj-1-builder-0` holds one more — the shape execution 1's death
    /// left behind — with the store that can see both.
    struct SuccessorFixture {
        _home: TempDir,
        project: TempDir,
        jj: JjEnv,
        store: PathBuf,
        base: String,
        dead_head: String,
    }
    const DEAD_BRANCH: &str = "agent/proj-1-builder-0";
    /// A file that exists ONLY in execution 1's commit, so "did the successor
    /// inherit it" is answered by the tree rather than by a commit id alone.
    const UNIQUE_FILE: &str = "packed_refs.rs";
    fn successor_fixture() -> Option<SuccessorFixture> {
        let bin = jj_bin()?;
        let home = TempDir::new().unwrap();
        let project = TempDir::new().unwrap();
        init_project(project.path());
        std::fs::write(project.path().join("second.rs"), "second\n").unwrap();
        git(project.path(), &["add", "-A"]);
        git(project.path(), &["commit", "-q", "-m", "second"]);
        let base = git_stdout(project.path(), &["rev-parse", "HEAD"]);

        // Execution 1's work: committed, compiling, and reachable.
        git(project.path(), &["checkout", "-q", "-b", DEAD_BRANCH]);
        std::fs::write(
            project.path().join(UNIQUE_FILE),
            "pub fn with_packed_refs_patience() {}\n",
        )
        .unwrap();
        git(project.path(), &["add", "-A"]);
        git(
            project.path(),
            &["commit", "-q", "-m", "shared packed-refs patience"],
        );
        let dead_head = git_stdout(project.path(), &["rev-parse", "HEAD"]);
        git(project.path(), &["checkout", "-q", "main"]);

        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let store = home.path().join("jj-stores").join("proj");
        ensure_project_store(&jj, &store, project.path()).unwrap();
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&jj, &store, DEAD_BRANCH).as_deref(),
            Some(dead_head.as_str()),
            "the fixture's premise is that the dead execution's branch is reachable"
        );
        Some(SuccessorFixture {
            _home: home,
            project,
            jj,
            store,
            base,
            dead_head,
        })
    }
    /// Seed the two executions. Execution 1's job is `failed` with its branch on
    /// the row; its session is deliberately left `open` with a NULL terminal
    /// reason, exactly as cairn/4602's was, so nothing here can quietly come to
    /// depend on a tidy death. Execution 2's job is the successor about to
    /// prepare. Returns its loaded row.
    async fn seed_successor(
        orch: &Orchestrator,
        repo_path: &str,
        continuity: Continuity,
        rejected: bool,
    ) -> DbJob {
        let snapshot = {
            let mut snapshot = crate::models::ExecutionSnapshot::new(
                crate::models::RecipeSnapshot {
                    id: "build".to_string(),
                    name: "Build".to_string(),
                    description: None,
                    trigger: crate::models::RecipeTrigger::Manual,
                    nodes: vec![],
                    edges: vec![],
                },
                Default::default(),
                Default::default(),
                crate::models::TriggerContext {
                    issue_id: Some("issue-1".to_string()),
                    project_id: "proj-1".to_string(),
                    trigger_type: crate::models::TriggerType::Manual,
                    event_payload: None,
                    initiated_via: None,
                },
            );
            snapshot.continuity = continuity;
            snapshot.to_json().unwrap()
        };
        let repo_path = repo_path.to_string();
        orch.db
            .local
            .write(move |conn| {
                let repo_path = repo_path.clone();
                let snapshot = snapshot.clone();
                Box::pin(async move {
                    conn.execute(
                        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                         VALUES ('proj-1','default','Proj','proj',?1,'main',1,1)",
                        params![repo_path.as_str()],
                    ).await?;
                    conn.execute(
                        "INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
                         VALUES ('issue-1','proj-1',4602,'Retry me','active',1,1)",
                        (),
                    ).await?;
                    for (exec, seq) in [("exec-1", 1), ("exec-2", 2)] {
                        conn.execute(
                            // Prior attempts are `superseded`: an issue has at
                            // most one canonical execution, and these fixtures
                            // model a dead attempt whose successor is being
                            // prepared (CAIRN-4665).
                            "INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq, snapshot, lifecycle)
                             VALUES (?1,'build','issue-1','proj-1',?2,1,?3,?4,'superseded')",
                            params![
                                exec,
                                if seq == 1 { "failed" } else { "running" },
                                seq,
                                snapshot.as_str()
                            ],
                        ).await?;
                    }
                    conn.execute(
                        "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, branch, created_at, updated_at)
                         VALUES ('job-dead','exec-1','builder-node','issue-1','proj-1','Builder','builder','failed',?1,1,1)",
                        params![DEAD_BRANCH],
                    ).await?;
                    conn.execute(
                        "INSERT INTO sessions (id, job_id, status, terminal_reason, sequence, created_at, updated_at)
                         VALUES ('sess-dead','job-dead','open',NULL,1,1,1)",
                        (),
                    ).await?;
                    conn.execute(
                        "INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, node_name, uri_segment, status, base_branch, created_at, updated_at)
                         VALUES ('job-next','exec-2','builder-node','issue-1','proj-1','Builder','builder','pending','main',1,1)",
                        (),
                    ).await?;
                    if rejected {
                        conn.execute(
                            "INSERT INTO merge_requests (id, job_id, project_id, issue_id, title, source_branch, target_branch, status, opened_at, updated_at)
                             VALUES ('mr-1','job-dead','proj-1','issue-1','PR',?1,'main','closed',1,1)",
                            params![DEAD_BRANCH],
                        ).await?;
                    }
                    Ok(())
                })
            })
            .await
            .unwrap();

        load_job(
            orch.db.local.clone(),
            "job-next".to_string(),
            "successor job not found",
        )
        .await
        .unwrap()
    }
    fn mints() -> StepBehavior {
        StepBehavior {
            mints_branch: true,
            inherits_branch: false,
            requires_parent_head: false,
        }
    }
    /// The acceptance case. Execution 1 committed a unique change and died
    /// before publishing an artifact; execution 2's branch must open with that
    /// commit in its history rather than at the issue's base.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_successor_inherits_the_dead_executions_committed_head() {
        let Some(fx) = successor_fixture() else {
            eprintln!("skipping a_successor_inherits_the_dead_executions_committed_head: no jj");
            return;
        };
        let repo = fx.project.path().to_string_lossy().to_string();
        let orch = test_orchestrator(migrated_test_db("continuity-adopt.db").await);
        let job = seed_successor(&orch, &repo, Continuity::Auto, false).await;

        let base = fx.base.clone();
        let rev_parse = move |revision: &str| (revision == "main").then(|| base.clone());
        let continuation =
            resolve_continuation(&orch, &fx.jj, &fx.store, &job, "main", rev_parse.clone())
                .unwrap();

        assert_eq!(
            continuation.adopt_head(),
            Some(fx.dead_head.as_str()),
            "the successor carries execution 1's committed head: {continuation:?}"
        );
        assert!(
            continuation.refusal().is_none(),
            "a single head needs no decision"
        );
        continuation.briefing().expect("the successor is told");

        let (branch, base_commit) = select_job_coordinate(
            &mints(),
            CoordinateRequest {
                job_id: "job-next",
                parent_job_id: None,
                existing_branch: None,
                recorded_base: None,
                base_ref: "main",
                adopt_head: continuation.adopt_head(),
            },
            &fx.jj,
            &fx.store,
            |_| unreachable!("a minting job reads no parent"),
            || Ok("agent/proj-4602-builder-1".to_string()),
            rev_parse,
        )
        .unwrap();

        let minted = branch.expect("the successor still mints its own branch");
        assert_ne!(
            minted, DEAD_BRANCH,
            "the dead execution's branch is left as evidence"
        );
        let head = cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &minted).unwrap();
        assert_eq!(
            head, fx.dead_head,
            "the successor's initial HEAD is execution 1's committed head"
        );
        assert!(
            cairn_core_base::jj::revset_descends_from(&fx.jj, &fx.store, &head, &fx.base),
            "and it still descends from the issue's base"
        );
        assert_eq!(
            base_commit.as_deref(),
            Some(fx.base.as_str()),
            "the recorded base stays the BASE: inherited commits are part of the change this \
             job ships, so its diff and PR must still measure against main"
        );
    }
    /// A job restarting on the branch it already owns (cairn/5387: a builder 928
    /// commits ahead of its base, re-dispatched after a refused resume) keeps that
    /// branch where it is and keeps its recorded base. The fresh-mint collision
    /// guard is not asked: the bookmark being ahead of the base is the job's own
    /// work, not a stale name.
    #[test]
    #[serial_test::serial(jj)]
    fn a_restart_keeps_its_own_branch_ahead_of_the_base() {
        let Some(fx) = successor_fixture() else {
            eprintln!("skipping a_restart_keeps_its_own_branch_ahead_of_the_base: no jj");
            return;
        };
        let base = fx.base.clone();
        let (branch, base_commit) = select_job_coordinate(
            &mints(),
            CoordinateRequest {
                job_id: "job-dead",
                parent_job_id: None,
                existing_branch: Some(DEAD_BRANCH),
                recorded_base: Some(fx.base.as_str()),
                base_ref: "main",
                adopt_head: None,
            },
            &fx.jj,
            &fx.store,
            |_| unreachable!("a minting job reads no parent"),
            || unreachable!("a restart mints no name"),
            move |revision| (revision == "main").then(|| base.clone()),
        )
        .expect("a restart on the job's own branch is not a collision");

        assert_eq!(branch.as_deref(), Some(DEAD_BRANCH));
        assert_eq!(base_commit.as_deref(), Some(fx.base.as_str()));
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, DEAD_BRANCH).as_deref(),
            Some(fx.dead_head.as_str()),
            "the restart leaves the branch's committed work where it was"
        );
    }
    /// The recorded base is the job's, not the live tip: base-advance moved it
    /// with the branch, and a restart that overwrote it with the base branch's
    /// current tip would measure the job's diff against code it never rebased on.
    #[test]
    #[serial_test::serial(jj)]
    fn a_restart_keeps_its_recorded_base_when_the_base_branch_moved() {
        let Some(fx) = successor_fixture() else {
            eprintln!("skipping a_restart_keeps_its_recorded_base: no jj");
            return;
        };
        let (_, base_commit) = select_job_coordinate(
            &mints(),
            CoordinateRequest {
                job_id: "job-dead",
                parent_job_id: None,
                existing_branch: Some(DEAD_BRANCH),
                recorded_base: Some("recorded-base"),
                base_ref: "main",
                adopt_head: None,
            },
            &fx.jj,
            &fx.store,
            |_| unreachable!(),
            || unreachable!(),
            |revision| (revision == "main").then(|| "moved-main-tip".to_string()),
        )
        .unwrap();

        assert_eq!(base_commit.as_deref(), Some("recorded-base"));
    }
    /// A restart whose branch the store cannot resolve refuses by name. Before,
    /// it fell through to the mint and re-created the bookmark at the base: the
    /// job resumed on an empty branch wearing its old name.
    #[test]
    #[serial_test::serial(jj)]
    fn a_restart_whose_branch_does_not_resolve_refuses() {
        let Some(fx) = successor_fixture() else {
            eprintln!("skipping a_restart_whose_branch_does_not_resolve_refuses: no jj");
            return;
        };
        let base = fx.base.clone();
        select_job_coordinate(
            &mints(),
            CoordinateRequest {
                job_id: "job-lost",
                parent_job_id: None,
                existing_branch: Some("agent/proj-1-builder-gone"),
                recorded_base: Some(fx.base.as_str()),
                base_ref: "main",
                adopt_head: None,
            },
            &fx.jj,
            &fx.store,
            |_| unreachable!(),
            || unreachable!(),
            move |revision| (revision == "main").then(|| base.clone()),
        )
        .expect_err("a lost branch must not be re-minted at the base");

        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, "agent/proj-1-builder-gone"),
            None,
            "nothing was created under the lost name"
        );
    }
    /// The fresh-mint guard still holds: a name this preparation is about to
    /// create that already sits at another commit belongs to something else.
    #[test]
    #[serial_test::serial(jj)]
    fn a_fresh_mint_onto_a_name_at_another_commit_still_refuses() {
        let Some(fx) = successor_fixture() else {
            eprintln!("skipping a_fresh_mint_onto_a_name_at_another_commit: no jj");
            return;
        };
        let base = fx.base.clone();
        select_job_coordinate(
            &mints(),
            CoordinateRequest {
                job_id: "job-next",
                parent_job_id: None,
                existing_branch: None,
                recorded_base: None,
                base_ref: "main",
                adopt_head: None,
            },
            &fx.jj,
            &fx.store,
            |_| unreachable!(),
            || Ok(DEAD_BRANCH.to_string()),
            move |revision| (revision == "main").then(|| base.clone()),
        )
        .expect_err("a freshly minted name colliding with other work refuses");
    }
    /// The intentional start-over. `clean` mints at the base, and the successor
    /// is told the prior work exists and was deliberately not carried — so
    /// "start clean" never means "start uninformed".
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_clean_successor_starts_at_base_and_is_told_what_it_left() {
        let Some(fx) = successor_fixture() else {
            eprintln!("skipping a_clean_successor_starts_at_base: no jj");
            return;
        };
        let repo = fx.project.path().to_string_lossy().to_string();
        let orch = test_orchestrator(migrated_test_db("continuity-clean.db").await);
        let job = seed_successor(&orch, &repo, Continuity::Clean, false).await;

        let base = fx.base.clone();
        let rev_parse = move |revision: &str| (revision == "main").then(|| base.clone());
        let continuation =
            resolve_continuation(&orch, &fx.jj, &fx.store, &job, "main", rev_parse.clone())
                .unwrap();

        assert!(matches!(continuation, Continuation::Declined { .. }));
        assert_eq!(continuation.adopt_head(), None);
        let briefing = continuation
            .briefing()
            .expect("declining is still announced");
        assert!(briefing.contains(DEAD_BRANCH), "{briefing}");

        let (branch, _) = select_job_coordinate(
            &mints(),
            CoordinateRequest {
                job_id: "job-next",
                parent_job_id: None,
                existing_branch: None,
                recorded_base: None,
                base_ref: "main",
                adopt_head: continuation.adopt_head(),
            },
            &fx.jj,
            &fx.store,
            |_| unreachable!(),
            || Ok("agent/proj-4602-builder-1".to_string()),
            rev_parse,
        )
        .unwrap();

        let head =
            cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, &branch.unwrap()).unwrap();
        assert_eq!(head, fx.base, "a clean successor starts at the base branch");
        assert!(
            !cairn_core_base::jj::revset_descends_from(&fx.jj, &fx.store, &head, &fx.dead_head),
            "and does not contain the superseded work"
        );
    }
    /// A coordinate that names nothing refuses even when NOTHING was
    /// enumerated — the case an "is the candidate list empty?" fast path used to
    /// swallow before the mode was ever read, minting ordinary work at the base
    /// while the caller's exact adoption request went unanswered. A refusal here
    /// is what keeps the two possible outcomes to "the head you named" and "why
    /// not".
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn an_explicit_coordinate_refuses_when_nothing_was_enumerated() {
        let Some(fx) = successor_fixture() else {
            eprintln!("skipping an_explicit_coordinate_refuses_when_nothing_was_enumerated: no jj");
            return;
        };
        let repo = fx.project.path().to_string_lossy().to_string();
        let orch = test_orchestrator(migrated_test_db("continuity-empty-from.db").await);
        let job = seed_successor(
            &orch,
            &repo,
            Continuity::From("agent/never-existed".to_string()),
            false,
        )
        .await;
        // Execution 1 minted nothing, so there is no candidate to match. Its
        // session references the job, so that goes first.
        orch.db
            .local
            .execute_script(
                "DELETE FROM sessions WHERE job_id = 'job-dead';
                 DELETE FROM jobs WHERE id = 'job-dead';",
            )
            .await
            .unwrap();

        let base = fx.base.clone();
        let continuation = resolve_continuation(&orch, &fx.jj, &fx.store, &job, "main", move |r| {
            (r == "main").then(|| base.clone())
        })
        .unwrap();

        assert_eq!(continuation.adopt_head(), None);
        continuation
            .refusal()
            .expect("an unanswerable coordinate must not mint at the base in silence");
    }
    /// Work a reviewer closed is superseded, not retried. The successor starts
    /// at the base without anyone having to say so, and is still told the branch
    /// exists and why it was skipped.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn rejected_work_is_not_reinstated_by_a_retry() {
        let Some(fx) = successor_fixture() else {
            eprintln!("skipping rejected_work_is_not_reinstated_by_a_retry: no jj");
            return;
        };
        let repo = fx.project.path().to_string_lossy().to_string();
        let orch = test_orchestrator(migrated_test_db("continuity-rejected.db").await);
        let job = seed_successor(&orch, &repo, Continuity::Auto, true).await;

        let base = fx.base.clone();
        let continuation = resolve_continuation(&orch, &fx.jj, &fx.store, &job, "main", move |r| {
            (r == "main").then(|| base.clone())
        })
        .unwrap();

        assert_eq!(continuation.adopt_head(), None);
        continuation
            .briefing()
            .expect("a rejected branch is still named");
    }
    /// The ladder has no failing rung. With the branch gone, nothing recorded,
    /// an unresolvable base ref, and a git that answers nothing, it still yields
    /// a coordinate — jj's always-present root commit. Refusing to start over
    /// substrate state is what the operator ruling forbids.
    #[test]
    #[serial_test::serial(jj)]
    fn the_ladder_yields_a_coordinate_even_when_every_rung_is_unresolvable() {
        let Some(fx) = inherit_fixture() else {
            eprintln!("skipping the_ladder_yields_a_coordinate_even_when_every_rung_fails: no jj");
            return;
        };

        let head = inherited_head(
            &fx.jj,
            &fx.store,
            "agent/never-created",
            Some(ABSENT_COMMIT),
            "no-such-base-branch",
            |_| None,
        );

        assert_eq!(
            head, "root()",
            "the ladder degrades to jj's root commit rather than failing the spawn"
        );
    }
    /// A branch reserved for publication elsewhere in the store holds up
    /// neither a bulk import nor a mint off main: both spare it. On the
    /// 11-09 specimen (cairn/6681) the retirement of a merged branch failed
    /// three unrelated builders at this import. The reserved branch stays
    /// exactly where the reservation found it while Git moves underneath, and
    /// the first import after the release observes the move.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn an_import_and_a_mint_spare_a_branch_reserved_for_publication() {
        let Some(fx) = successor_fixture() else {
            return;
        };
        let orch = test_orchestrator(migrated_test_db("reserved-import.db").await);
        let repo = fx.project.path().to_string_lossy().to_string();
        let job = seed_successor(&orch, &repo, Continuity::Clean, false).await;
        let reservation = orch
            .reserve_branches(
                &fx.store,
                &[DEAD_BRANCH],
                "retire a resolved issue's branch",
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap();

        git(fx.project.path(), &["checkout", "-q", DEAD_BRANCH]);
        std::fs::write(
            fx.project.path().join("remote-change.txt"),
            "new owner content\n",
        )
        .unwrap();
        git(fx.project.path(), &["add", "-A"]);
        git(
            fx.project.path(),
            &["commit", "-q", "-m", "external commit awaiting import"],
        );
        let incoming = git_stdout(fx.project.path(), &["rev-parse", "HEAD"]);
        git(fx.project.path(), &["checkout", "-q", "main"]);
        const ARRIVED: &str = "feature/arrived-during-reservation";
        const MINTED: &str = "agent/unrelated-mint";
        git(fx.project.path(), &["branch", ARRIVED, &incoming]);

        let import = |operation: &str| {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        import_project_store_locked(
                            &orch,
                            &orch.db.local,
                            "fixture-project",
                            &fx.jj,
                            &fx.store,
                            fx.project.path(),
                            operation,
                        )
                    })
                    .join()
                    .unwrap()
            })
        };
        import("while reserved").expect("an import spares a reserved branch");
        assert_eq!(
            cairn_vcs::resolve_coordinate(&fx.store, ARRIVED)
                .await
                .unwrap(),
            incoming,
            "everything else imports"
        );
        let base = fx.base.clone();
        let prepared = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    prepare_store_coordinate(
                        &orch,
                        &fx.jj,
                        &fx.store,
                        fx.project.path(),
                        &job,
                        &mints(),
                        |revision| (revision == "main").then(|| base.clone()),
                        |_| unreachable!("a minting job reads no parent"),
                        || Ok(MINTED.to_string()),
                    )
                })
                .join()
                .unwrap()
        })
        .expect("a mint off main is not held up by an unrelated reservation");
        assert_eq!(prepared.branch.as_deref(), Some(MINTED));
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, MINTED).as_deref(),
            Some(fx.base.as_str())
        );
        assert_eq!(
            cairn_vcs::resolve_coordinate(&fx.store, DEAD_BRANCH)
                .await
                .unwrap(),
            fx.dead_head,
            "the reservation protects the literal source, not only its export",
        );
        assert_eq!(
            git_stdout(
                fx.project.path(),
                &["rev-parse", &format!("refs/heads/{DEAD_BRANCH}")]
            ),
            incoming,
            "sparing must not erase the external commit waiting in Git",
        );

        drop(reservation);
        import("after the release").unwrap();
        assert_eq!(
            cairn_vcs::resolve_coordinate(&fx.store, DEAD_BRANCH)
                .await
                .unwrap(),
            incoming
        );
    }
    /// Creating a store is blind (`jj git init` imports every ref unscoped),
    /// so it is still refused while a branch of that store is reserved, typed
    /// so job preparation holds rather than fails, and goes ahead once the
    /// reservation is released.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn creating_a_store_is_refused_while_one_of_its_branches_is_reserved() {
        let Some(fx) = successor_fixture() else {
            return;
        };
        let orch = test_orchestrator(migrated_test_db("reserved-store-init.db").await);
        let repo = fx.project.path().to_string_lossy().to_string();
        let job = seed_successor(&orch, &repo, Continuity::Clean, false).await;
        let fresh = fx.store.parent().unwrap().join("fresh");
        const MINTED: &str = "agent/first-mint";
        let reservation = orch
            .reserve_branches(
                &fresh,
                &[DEAD_BRANCH],
                "landing paused before remote publication",
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap();
        let base = fx.base.clone();
        let prepare = || {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        prepare_store_coordinate(
                            &orch,
                            &fx.jj,
                            &fresh,
                            fx.project.path(),
                            &job,
                            &mints(),
                            |revision| (revision == "main").then(|| base.clone()),
                            |_| unreachable!("a minting job reads no parent"),
                            || Ok(MINTED.to_string()),
                        )
                    })
                    .join()
                    .unwrap()
            })
        };
        match prepare() {
            Err(super::CoordinateRefusal::Reserved(reserved)) => {
                assert_eq!(reserved.names, vec![DEAD_BRANCH.to_string()]);
                assert!(
                    reserved.to_string().contains("landing paused"),
                    "{reserved}"
                );
            }
            Err(super::CoordinateRefusal::Failed(error)) => panic!("refused untyped: {error}"),
            Ok(_) => panic!("a store was created while one of its branches is reserved"),
        }
        assert!(
            !cairn_core_base::jj::is_jj_dir(&fresh),
            "nothing was created"
        );

        drop(reservation);
        let prepared = prepare().expect("the store is created once the reservation is released");
        assert_eq!(prepared.branch.as_deref(), Some(MINTED));
    }
    /// A start refused for a reservation is held, never failed: the job goes
    /// back to `pending` with the refusal on its held run (which no projection
    /// reads as failure), the execution's advance is durably owed, and it is
    /// delivered exactly when the reservation is released.
    #[tokio::test]
    async fn a_start_refused_for_a_reservation_is_held_and_advanced_on_release() {
        let (effects, mut advanced) = tokio::sync::mpsc::unbounded_channel();
        let root = tempfile::tempdir().unwrap().keep();
        let state = Arc::new(DbState::new(
            Arc::new(migrated_test_db("reservation-hold.db").await),
            Arc::new(SearchIndex::open_or_create(root.join("search.db")).unwrap()),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            root.clone(),
            crate::surface_testing::surface_ports(),
        )
        .effect_tx(Some(effects))
        .build();
        seed_successor(&orch, "/unused", Continuity::Clean, false).await;
        orch.db
            .local
            .execute(
                "UPDATE jobs SET status = 'running' WHERE id = 'job-next'",
                (),
            )
            .await
            .unwrap();
        let store = root.join("store");
        let reservation = orch
            .reserve_branches(
                &store,
                &["agent/retiring"],
                "retire a resolved issue's branch",
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap();
        let reserved = {
            let guard = orch
                .acquire_jj_store_lock(
                    &store,
                    crate::orchestrator::StoreLockClass::Foreground,
                    "admission (test)",
                )
                .await;
            orch.reserved_elsewhere(&guard, None).unwrap_err()
        };
        let reason = reserved.to_string();
        let owning = orch.db.local.clone();
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    super::super::hold_start_for_reservation(
                        &orch, &owning, "job-next", "exec-2", reserved,
                    )
                })
                .join()
                .unwrap()
        })
        .unwrap();

        let db = &orch.db.local;
        assert_eq!(
            db.query_opt_text("SELECT status FROM jobs WHERE id = 'job-next'", ())
                .await
                .unwrap()
                .as_deref(),
            Some("pending"),
            "held, not failed"
        );
        let (exit_reason, error) = db
            .query_opt(
                "SELECT exit_reason, error_message FROM runs WHERE job_id = 'job-next'
                 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                (),
                |row| {
                    use cairn_core_base::storage::RowExt;
                    Ok((row.text(0)?, row.text(1)?))
                },
            )
            .await
            .unwrap()
            .expect("the hold records its run");
        assert_eq!(exit_reason, super::super::RESERVATION_HELD_EXIT_REASON);
        assert_eq!(error, reason, "the node keeps the refusal's text");
        let owed = db
            .query_opt_text(
                "SELECT id FROM effect_outbox WHERE kind = 'advance_dag' AND dedupe_key = 'exec-2' AND state = 'pending'",
                (),
            )
            .await
            .unwrap()
            .expect("the advance is owed durably, for a restart to replay");
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), advanced.recv())
                .await
                .is_err(),
            "nothing advances while the reservation is held"
        );

        drop(reservation);
        match tokio::time::timeout(std::time::Duration::from_secs(10), advanced.recv())
            .await
            .expect("the release advances the execution")
            .unwrap()
        {
            crate::effects::types::WorkflowEffect::AdvanceDag {
                execution_id,
                outbox_entry_id,
                ..
            } => {
                assert_eq!(execution_id, "exec-2");
                assert_eq!(outbox_entry_id.as_deref(), Some(owed.as_str()));
            }
            other => panic!("unexpected effect {other:?}"),
        }
    }
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn unrelated_preparation_preserves_a_fenced_branch_after_git_changes() {
        use crate::orchestrator::branch_recovery;
        let fx = successor_fixture().expect("real jj required");
        let orch = test_orchestrator(migrated_test_db("prepare-fenced-import.db").await);
        let mut job = seed_successor(
            &orch,
            &fx.project.path().to_string_lossy(),
            Continuity::Clean,
            false,
        )
        .await;
        let target = cairn_vcs::read_local_bookmark_view(&fx.store)
            .unwrap()
            .bookmarks[DEAD_BRANCH]
            .clone();
        branch_recovery::record_recoveries(
            &orch.db.local,
            "proj-1",
            &fx.store,
            Some(DEAD_BRANCH),
            branch_recovery::BUDGET_AUTOMATIC,
            "fixture",
            vec![cairn_core_base::jj::RecoveryCoordinates {
                scope: cairn_core_base::jj::RecoveryScope::Branch,
                phase: cairn_core_base::jj::RollbackFailurePhase::ExportUnverified,
                pre_op: None,
                pre_view: None,
                pre_git: None,
                failed_view: None,
                bookmarks: vec![cairn_core_base::jj::BookmarkRecovery {
                    bookmark: DEAD_BRANCH.to_string(),
                    pre: target.clone(),
                    failed: target,
                    pre_git: Some(fx.dead_head.clone()),
                }],
                survivors: vec![],
                evidence: vec!["fixture branch fence".into()],
            }],
        )
        .await
        .unwrap();
        job.branch = Some("agent/unrelated".into());
        job.base_commit = Some(fx.base.clone());
        cairn_core_base::jj::create_bookmark_at(&fx.jj, &fx.store, "agent/unrelated", &fx.base)
            .unwrap();
        let prepare = |job: &DbJob| {
            prepare_store_coordinate(
                &orch,
                &fx.jj,
                &fx.store,
                fx.project.path(),
                job,
                &mints(),
                |_| Some(fx.base.clone()),
                |_| unreachable!(),
                || unreachable!(),
            )
            .map_err(|refusal| refusal.to_string())
        };
        for deleted in [false, true] {
            if deleted {
                git(
                    fx.project.path(),
                    &["update-ref", "-d", &format!("refs/heads/{DEAD_BRANCH}")],
                );
            } else {
                git(
                    fx.project.path(),
                    &["update-ref", &format!("refs/heads/{DEAD_BRANCH}"), &fx.base],
                );
            }
            let prepared = prepare(&job).expect("unrelated preparation must succeed");
            assert_eq!(prepared.branch.as_deref(), Some("agent/unrelated"));
            assert_eq!(
                cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, DEAD_BRANCH).as_deref(),
                Some(fx.dead_head.as_str())
            );
        }
        job.branch = None;
        job.base_branch = Some("main".into());
        job.parent_job_id = Some("job-dead".into());
        let inherited = prepare_store_coordinate(
            &orch,
            &fx.jj,
            &fx.store,
            fx.project.path(),
            &job,
            &inherits(),
            |_| Some(fx.base.clone()),
            |_| {
                Ok(ParentCoordinate {
                    branch: Some(DEAD_BRANCH.into()),
                    recorded_base: Some(fx.base.clone()),
                })
            },
            || unreachable!(),
        )
        .map_err(|refusal| refusal.to_string());
        assert!(inherited
            .err()
            .expect("fenced inheritance must refuse")
            .contains("fenced"));
        job.parent_job_id = None;
        for mode in [Continuity::Auto, Continuity::From(DEAD_BRANCH.into())] {
            let snapshot = orch
                .db
                .local
                .query_opt_text("SELECT snapshot FROM executions WHERE id = 'exec-2'", ())
                .await
                .unwrap()
                .unwrap();
            let mut snapshot: serde_json::Value = serde_json::from_str(&snapshot).unwrap();
            snapshot["continuity"] = serde_json::to_value(mode).unwrap();
            orch.db
                .local
                .execute(
                    "UPDATE executions SET snapshot = ?1",
                    params![serde_json::to_string(&snapshot).unwrap()],
                )
                .await
                .unwrap();
            assert!(prepare(&job)
                .err()
                .expect("fenced continuity must refuse before minting")
                .contains("fenced"));
        }
        job.base_branch = Some(DEAD_BRANCH.into());
        assert!(prepare(&job)
            .err()
            .expect("a fenced base must refuse before minting")
            .contains("fenced"));
        job.base_branch = Some("main".into());
        job.branch = Some(DEAD_BRANCH.into());
        assert!(prepare(&job)
            .err()
            .expect("fenced preparation must refuse")
            .contains("fenced"));
        job.branch = Some("agent/unrelated".into());
        orch.db
            .local
            .execute("UPDATE jj_branch_recoveries SET scope = 'store'", ())
            .await
            .unwrap();
        assert!(prepare(&job)
            .err()
            .expect("fenced preparation must refuse")
            .contains("store scope"));
        orch.db
            .local
            .execute(
                "ALTER TABLE jj_branch_recoveries RENAME TO unreadable_recoveries",
                (),
            )
            .await
            .unwrap();
        assert!(prepare(&job)
            .err()
            .expect("unreadable fences must refuse")
            .contains("could not be read"));
    }
    /// A mint that arrives while another writer holds the store lock waits for
    /// that writer to finish, including its rollback, so the branch it creates
    /// survives. Before the fix the mint ran inside the window and the restore
    /// removed it.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn a_mint_during_a_locked_writers_rollback_survives_the_rollback() {
        let Some(fx) = successor_fixture() else {
            eprintln!("skipping a_mint_during_a_locked_writers_rollback: no jj");
            return;
        };
        let repo = fx.project.path().to_string_lossy().to_string();
        let orch = test_orchestrator(migrated_test_db("mint-under-rollback.db").await);
        let job = seed_successor(&orch, &repo, Continuity::Clean, false).await;
        const MINTED: &str = "agent/proj-4602-builder-1";
        const SIBLING: &str = "agent/proj-9-builder-0";

        // The sibling reconcile: lock, snapshot, a local-view write of its own.
        let reconcile = orch
            .acquire_jj_store_lock(
                &fx.store,
                crate::orchestrator::StoreLockClass::Foreground,
                "sibling reconcile (test)",
            )
            .await;
        let snapshot = cairn_core_base::jj::operation_id(&fx.jj, &fx.store).unwrap();
        cairn_core_base::jj::create_bookmark_at(&fx.jj, &fx.store, SIBLING, &fx.base).unwrap();

        let base = fx.base.clone();
        let rev_parse = move |revision: &str| (revision == "main").then(|| base.clone());
        let prepared = std::thread::scope(|scope| {
            let preparing = scope.spawn(|| {
                prepare_store_coordinate(
                    &orch,
                    &fx.jj,
                    &fx.store,
                    fx.project.path(),
                    &job,
                    &mints(),
                    rev_parse,
                    |_| unreachable!("a minting job reads no parent"),
                    || Ok(MINTED.to_string()),
                )
            });

            // Give the preparation every chance to run ahead of the lock.
            std::thread::sleep(std::time::Duration::from_millis(500));
            assert_eq!(
                cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, MINTED),
                None,
                "the mint must wait for the writer holding the store lock"
            );

            // The rebase conflicted: roll back to the snapshot, then release.
            cairn_core_base::jj::restore_operation(&fx.jj, &fx.store, &snapshot).unwrap();
            assert_eq!(
                cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, SIBLING),
                None,
                "the rollback undid the writer's own change"
            );
            drop(reconcile);

            preparing.join().expect("preparation thread panicked")
        })
        .expect("preparation succeeds once the lock is released");

        assert_eq!(prepared.branch.as_deref(), Some(MINTED));
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, MINTED).as_deref(),
            Some(fx.base.as_str()),
            "the job's branch exists after the rollback, at the base it was minted from"
        );
    }
    /// The same race for a bare import. A git ref that appears in the project
    /// while a locked writer is mid-transaction is imported only after that
    /// writer's rollback, so the rollback's re-export cannot delete it from git.
    /// Unlocked, the import landed inside the window, the restore rewound the
    /// bookmark it created, and the export then removed the git ref itself.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn an_import_during_a_locked_writers_rollback_keeps_the_imported_ref() {
        let Some(fx) = successor_fixture() else {
            eprintln!("skipping an_import_during_a_locked_writers_rollback: no jj");
            return;
        };
        let orch = test_orchestrator(migrated_test_db("import-under-rollback.db").await);
        const ARRIVED: &str = "feature/arrived-mid-rollback";

        let reconcile = orch
            .acquire_jj_store_lock(
                &fx.store,
                crate::orchestrator::StoreLockClass::Foreground,
                "sibling reconcile (test)",
            )
            .await;
        let snapshot = cairn_core_base::jj::operation_id(&fx.jj, &fx.store).unwrap();
        // A ref reaches the project's git while the writer holds the lock.
        git(fx.project.path(), &["branch", ARRIVED, &fx.base]);

        let imported = std::thread::scope(|scope| {
            let importing = scope.spawn(|| {
                import_project_store_locked(
                    &orch,
                    &orch.db.local,
                    "fixture-project",
                    &fx.jj,
                    &fx.store,
                    fx.project.path(),
                    "test import",
                )
            });
            std::thread::sleep(std::time::Duration::from_millis(500));
            assert_eq!(
                cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, ARRIVED),
                None,
                "the import must wait for the writer holding the store lock"
            );
            cairn_core_base::jj::restore_operation(&fx.jj, &fx.store, &snapshot).unwrap();
            drop(reconcile);
            importing.join().expect("import thread panicked")
        });
        imported.expect("the import succeeds once the lock is released");

        assert_eq!(
            git_stdout(
                fx.project.path(),
                &["rev-parse", &format!("refs/heads/{ARRIVED}")]
            ),
            fx.base,
            "the rollback's export must not have deleted the ref from git"
        );
        assert_eq!(
            cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, ARRIVED).as_deref(),
            Some(fx.base.as_str()),
            "the store holds the imported ref after the rollback"
        );
    }
}
