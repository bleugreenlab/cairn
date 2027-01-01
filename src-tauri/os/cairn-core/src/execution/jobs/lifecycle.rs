use super::speech::{ResumeMessage, Speaker, SpokenPrompt};
use super::*;

use crate::sessions::queries::RotationReason;
use crate::threads::ThreadCompaction;
use cairn_core_base::resource_support::values::VerbatimTurns;
use cairn_core_base::threads::compaction::CompactionTrigger;
use cairn_models::continuation::{
    decide_continue_action, prefix_cache_reading, price_cold_rebuild, prompt_cache_horizon_secs,
    reseed_step, window_pressure_reached, CacheDecision, ColdCause, ColdRebuild, ContinueAction,
    PrefixCacheState, PrefixReading, ReseedStep, ResumeBackend,
};

#[doc(hidden)]
pub const CONTINUATION_LOG_TARGET: &str = "cairn::continuation";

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

fn lost_input<T>(
    delivered: &Result<T, crate::backends::stdin::InputDeliveryError>,
) -> Option<(crate::runs::durable_suspend::LostInput, String)> {
    use crate::backends::stdin::InputDeliveryError;
    use crate::runs::durable_suspend::LostInput;
    match delivered {
        Err(InputDeliveryError::BeforeSend(reason)) => Some((LostInput::NotSent, reason.clone())),
        Err(InputDeliveryError::Refused(reason)) => Some((LostInput::Refused, reason.clone())),
        Err(InputDeliveryError::Unconfirmed(reason)) => {
            Some((LostInput::Unconfirmed, reason.clone()))
        }
        Ok(_) => None,
    }
}

pub(super) fn results_to_keep(
    orch: &Orchestrator,
    db: &LocalDb,
    turn_id: &str,
    reason: &str,
    lost: crate::runs::durable_suspend::LostInput,
) -> crate::runs::durable_suspend::KeptResults {
    cairn_core_base::storage::run_db_blocking(|| async {
        Ok::<_, String>(
            crate::runs::durable_suspend::results_of_failed_turn(orch, db, turn_id, reason, lost)
                .await,
        )
    })
    .unwrap_or_else(|error| {
        log::error!("could not read what turn {turn_id} carried: {error}");
        crate::runs::durable_suspend::KeptResults::unread(turn_id, reason, lost)
    })
}

#[cfg(not(any(test, feature = "test-utils")))]
const UNCONFIRMED_TURN_WAIT: std::time::Duration = std::time::Duration::from_secs(5);
#[cfg(any(test, feature = "test-utils"))]
const UNCONFIRMED_TURN_WAIT: std::time::Duration = std::time::Duration::from_millis(500);

#[cfg(not(any(test, feature = "test-utils")))]
const UNCONFIRMED_TURN_RECHECK: std::time::Duration = std::time::Duration::from_secs(30);
#[cfg(any(test, feature = "test-utils"))]
const UNCONFIRMED_TURN_RECHECK: std::time::Duration = std::time::Duration::from_millis(200);

const UNCONFIRMED_TURN_POLL: std::time::Duration = std::time::Duration::from_millis(100);

const STOPPED_BEFORE_SEND: &str = "stopped by the operator before the message was sent";

fn unconfirmed_run_of_job(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<Option<String>, String> {
    Ok(process_run_of_job(orch, db, job_id)?
        .filter(|run_id| orch.process_state.input_unconfirmed(run_id)))
}

fn process_run_of_job(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<Option<String>, String> {
    let session = run_db({
        let (db, job_id) = (db.clone(), job_id.to_string());
        async move {
            db.query_opt_text(
                "SELECT current_session_id FROM jobs WHERE id = ?1",
                (job_id,),
            )
            .await
            .map_err(|error| error.to_string())
        }
    })?;
    Ok(session.and_then(|session| orch.process_state.find_process_by_session(&session)))
}

// WHY: agy still streams for a stopped prompt until it answers it, and the chat orders rows by when
// they were stored. Waiting before the queue claim keeps the message undelivered if Cairn exits.
fn await_prior_agy_prompt(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<Option<crate::backends::stdin::PriorAgyPrompt>, String> {
    let Some(mut prior) = process_run_of_job(orch, db, job_id)?.and_then(|run_id| {
        crate::backends::stdin::PriorAgyPrompt::of(&orch.process_state, &run_id)
    }) else {
        return Ok(None);
    };
    #[cfg(any(test, feature = "test-utils"))]
    crate::orchestrator::lifecycle::test_hooks::reach(
        &orch.db.local,
        crate::orchestrator::lifecycle::test_hooks::Seam::BeforePriorPromptWait,
    );
    prior.wait(&orch.process_state);
    Ok(Some(prior))
}

// WHY: Codex announces a turn before it answers this question, so a turn it reports is about to be
// admitted, and admission needs the launch lock this caller must not hold yet.
fn await_unconfirmed_turn(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
) -> Result<(), String> {
    let Some(run_id) = unconfirmed_run_of_job(orch, db, job_id)? else {
        return Ok(());
    };
    let deadline = std::time::Instant::now() + UNCONFIRMED_TURN_WAIT;
    while std::time::Instant::now() < deadline
        && orch.process_state.get_occupancy(&run_id)
            == Some(crate::agent_process::process::RunOccupancy::Idle)
        && crate::backends::stdin::serves_a_turn(&orch.process_state, &run_id, deadline)
            .unwrap_or(false)
    {
        std::thread::sleep(UNCONFIRMED_TURN_POLL);
    }
    Ok(())
}

// WHY: the unconfirmed prompt may be running and may already have used tools, so only the
// provider's word or a dead connection says it is over. Silence never does.
fn unconfirmed_turn_is_over(orch: &Orchestrator, run_id: &str) -> Result<(), String> {
    let deadline = std::time::Instant::now() + UNCONFIRMED_TURN_WAIT;
    match crate::backends::stdin::serves_a_turn(&orch.process_state, run_id, deadline) {
        Ok(false) => Ok(()),
        Ok(true) => Err(format!(
            "Resume deferred: run {run_id} is still working on a turn whose delivery was not confirmed"
        )),
        Err(error) => {
            let dead = match orch.process_state.pooled_attachment(run_id) {
                Some(attachment) => attachment.server().is_lost(),
                None => crate::backends::stdin::connection_failed(&orch.process_state, run_id),
            };
            if dead {
                return Ok(());
            }
            Err(format!(
                "Resume deferred: Codex has not said whether run {run_id}'s unconfirmed prompt is still running: {error}"
            ))
        }
    }
}

fn defer_behind_unconfirmed_turn(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
) -> Result<(), String> {
    unconfirmed_turn_is_over(orch, run_id)
        .inspect_err(|_| nudge_when_unconfirmed_turn_is_over(orch, job_id, run_id))
}

pub(super) fn replace_unconfirmed_process(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
) -> Result<(), String> {
    defer_behind_unconfirmed_turn(orch, job_id, run_id)?;
    retire_process_before_resume(orch, job_id, run_id)
}

// WHY: a turn Cairn never adopted has no turn end of its own to deliver what waited behind it.
fn nudge_when_unconfirmed_turn_is_over(orch: &Orchestrator, job_id: &str, run_id: &str) {
    if !orch.process_state.watch_unconfirmed_input(run_id, true) {
        return;
    }
    let (watcher, job, run) = (orch.clone(), job_id.to_string(), run_id.to_string());
    let spawned = std::thread::Builder::new()
        .name("unconfirmed-turn-watch".to_string())
        .spawn(move || loop {
            std::thread::sleep(UNCONFIRMED_TURN_RECHECK);
            if !watcher.process_state.input_unconfirmed(&run) {
                return;
            }
            if unconfirmed_turn_is_over(&watcher, &run).is_err() {
                continue;
            }
            use crate::messages::delivery::NudgeOutcome;
            match crate::messages::delivery::nudge_job_for_urgency(
                &watcher,
                &job,
                crate::messages::queued::DeliveryUrgency::Queue,
            ) {
                Ok(NudgeOutcome::Declined(_)) => {}
                Ok(_) => {
                    watcher.process_state.watch_unconfirmed_input(&run, false);
                    return;
                }
                Err(error) => log::warn!(
                    "job {job} was not resumed after its unconfirmed turn ended: {error}"
                ),
            }
        });
    if let Err(error) = spawned {
        orch.process_state.watch_unconfirmed_input(run_id, false);
        log::error!("could not watch run {run_id}'s unconfirmed turn: {error}");
    }
}

// WHY: The caller holds launch authority; attach the prepared turn before waking the process.
#[doc(hidden)]
pub fn deliver_prepared_warm_continuation(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    run_id: &str,
    launch: &cairn_core_base::storage::PreparedOrdinaryLaunch,
    project_id: &str,
) -> Result<(), String> {
    let turn_id = launch.turn_id.as_str();
    let mut pending_launch_turn =
        PendingLaunchTurnGuard::for_turn(orch, owning_db.clone(), turn_id);
    let mut pending_delivery = PendingContinuationDelivery {
        db: owning_db.clone(),
        turn_id: Some(turn_id.to_string()),
        unstamped_notice_ids: Vec::new(),
        delivery: crate::orchestrator::attention_push::TurnDelivery::NeverSent,
    };
    let identity = orch
        .process_state
        .capture_process_identity(run_id)
        .ok_or_else(|| format!("process {run_id} disappeared before prepared turn attachment"))?;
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
    let author = prepared_launch_author(
        launch.initial_input_is_operator,
        launch.resume_json.as_deref(),
    );
    let delivered = crate::backends::stdin::send_user_message(
        &orch.process_state,
        run_id,
        &resolved.content,
        &launch.session_id,
        None,
        author,
    );
    pending_delivery.observe_warm_send(&delivered, false);
    let kept = lost_input(&delivered)
        .map(|(lost, reason)| results_to_keep(orch, owning_db, turn_id, &reason, lost))
        .map(crate::runs::durable_suspend::KeptResults::returning_claims);
    pending_launch_turn.check_delivery(
        &launch.session_id,
        prepared_launch_reports_refusal(launch.origin, launch.resume_json.as_deref()),
        delivered,
        kept,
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum JobRunnable {
    Attested,
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[doc(hidden)]
pub enum GoalReconciliation {
    Active,
    Paused(crate::agent_process::process::JobPauseState),
    Blocked,
    Complete,
}

impl GoalReactivation {
    #[doc(hidden)]
    pub fn operator_message(id: &str) -> Self {
        Self::Operator {
            kind: "operator_message",
            id: Some(id.to_string()),
        }
    }

    #[doc(hidden)]
    pub fn explicit_resume(id: Option<&str>) -> Self {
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
    cache: Option<CacheDecision>,
    initiated_by: Option<&'static str>,
    reason: Option<String>,
}

const UNCONFIRMED_FIRST_LAUNCH_BOUNDARY_REASON: &str = "unconfirmed_first_launch";

const SESSION_UNRESOLVABLE_BOUNDARY_REASON: &str = "session_unresolvable";

const PROVIDER_REFUSAL_BOUNDARY_REASON: &str = "provider_refusal";

const TRANSCRIPT_MISSING_BOUNDARY_REASON: &str = "transcript_missing";
const AGY_ACCOUNT_CHANGED_BOUNDARY_REASON: &str = "Antigravity account changed";

pub const SYSTEM_PROMPT_CHANGED_BOUNDARY_REASON: &str = "system_prompt_changed";

impl SessionBoundary {
    #[doc(hidden)]
    pub fn provider_change(
        from: String,
        to: String,
        model: Option<&str>,
        seed_bytes: usize,
    ) -> Self {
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

    #[doc(hidden)]
    pub fn fresh(model: Option<&str>, backend: Option<&str>) -> Self {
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

#[doc(hidden)]
pub fn adopt_successor_turn(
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

#[doc(hidden)]
pub struct PreclaimedUnwind {
    turn_id: String,
    to: UnwoundStart,
}

enum UnwoundStart {
    EndedAs(String),
    Pending { refusal: Option<String> },
}

pub struct PendingLaunchTurnGuard<'a> {
    pub orch: &'a Orchestrator,
    pub db: std::sync::Arc<cairn_core_base::storage::LocalDb>,
    pub turn_id: Option<String>,
    pub run_id: Option<crate::agent_process::process::ProcessTurnOwner>,
    pub inserted_run_id: Option<String>,
    pub wrote_running_job_id: Option<String>,
    #[doc(hidden)]
    pub unwind_preclaimed: Option<PreclaimedUnwind>,
    pub refusal: Option<CommittedRefusal>,
    #[doc(hidden)]
    pub kept: Option<crate::runs::durable_suspend::KeptResults>,
    #[doc(hidden)]
    pub unattached_run_id: Option<String>,
    pub launch_guard: Option<std::sync::MutexGuard<'a, ()>>,
}

#[doc(hidden)]
pub struct CommittedRefusal {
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
            kept: None,
            unattached_run_id: None,
            launch_guard: None,
        }
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn started(&mut self, run_id: &str) {
        if let Some(turn_id) = self.turn_id.as_deref() {
            self.run_id = self.orch.process_state.capture_turn_owner(run_id, turn_id);
        }
    }

    fn arm_preclaimed_unwind(&mut self, turn_id: &str, context: Option<&ResumeContext>) {
        self.unwind_preclaimed = context
            .and_then(|context| match &context.unwind_preclaimed_start_as {
                Some(reason) => Some(UnwoundStart::EndedAs(reason.to_string())),
                None => context
                    .answers_durable_wait
                    .then_some(UnwoundStart::Pending { refusal: None }),
            })
            .map(|to| PreclaimedUnwind {
                turn_id: turn_id.to_string(),
                to,
            });
    }

    #[doc(hidden)]
    pub fn inserted_run(&mut self, run_id: &str) {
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

    pub(super) fn check_delivery<T>(
        &mut self,
        session_id: &str,
        reports_refusal: bool,
        result: Result<T, crate::backends::stdin::InputDeliveryError>,
        kept: Option<crate::runs::durable_suspend::KeptResults>,
    ) -> Result<T, String> {
        use crate::backends::stdin::InputDeliveryError;

        let reports_refusal = reports_refusal || kept.as_ref().is_some_and(|kept| kept.owed());
        let mut recorded = false;
        if let (
            Err(InputDeliveryError::Refused(reason)),
            Some(PreclaimedUnwind {
                to: UnwoundStart::Pending { refusal },
                ..
            }),
        ) = (&result, &mut self.unwind_preclaimed)
        {
            *refusal = Some(reason.clone());
        } else if let (
            true,
            Err(InputDeliveryError::Refused(reason) | InputDeliveryError::Unconfirmed(reason)),
        ) = (reports_refusal, &result)
        {
            let reason = match &result {
                Err(InputDeliveryError::Unconfirmed(_)) => {
                    format!("delivery unconfirmed, and not sent again: {reason}")
                }
                _ => reason.clone(),
            };
            recorded = self.record_refusal(session_id, &reason, kept.as_ref());
        }
        if !recorded {
            self.kept = kept;
        }
        result.map_err(String::from)
    }

    fn record_refusal(
        &mut self,
        session_id: &str,
        reason: &str,
        kept: Option<&crate::runs::durable_suspend::KeptResults>,
    ) -> bool {
        let Some(turn_id) = self.turn_id.as_deref() else {
            return false;
        };
        let run_id = match (&self.run_id, &self.unattached_run_id) {
            (Some(owner), _)
                if turn_id == owner.turn_id()
                    && self.orch.process_state.is_turn_owner_current(owner) =>
            {
                owner.run_id().to_string()
            }
            (None, Some(run_id)) => run_id.clone(),
            _ => return false,
        };
        let event = crate::orchestrator::session::turn_error_event(
            &run_id,
            Some(session_id),
            Some(turn_id.to_string()),
            reason,
        );
        let result = run_db({
            let db = self.db.clone();
            let reason = reason.to_string();
            let kept = kept.cloned();
            let event = event.clone();
            async move {
                db.write(move |conn| {
                    let event = event.clone();
                    let reason = reason.clone();
                    let kept = kept.clone();
                    Box::pin(async move {
                        crate::runs::durable_suspend::fail_turn_keeping_results_conn(
                            conn,
                            &event,
                            &reason,
                            super::ordinary_admission::FailedLaunch::Warm,
                            kept.as_ref(),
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
                true
            }
            Ok(false) => false,
            Err(error) => {
                log::error!("could not record delivery refusal for turn {turn_id}: {error}");
                self.lose_turn_later(run_id, turn_id.to_string(), reason.to_string(), kept);
                self.turn_id = None;
                self.unwind_preclaimed = None;
                true
            }
        }
    }

    fn lose_turn_later(
        &self,
        run_id: String,
        turn_id: String,
        reason: String,
        kept: Option<&crate::runs::durable_suspend::KeptResults>,
    ) {
        use crate::runs::durable_suspend::{record_loss_later, KeptResults, LostInput, LostTurn};
        let (lost, returns_claims) =
            kept.map_or((LostInput::Unconfirmed, false), KeptResults::cause);
        record_loss_later(
            self.orch,
            LostTurn {
                run_id,
                turn_id,
                reason,
                launch: super::ordinary_admission::FailedLaunch::Warm,
                lost,
                returns_claims,
            },
        );
    }

    #[doc(hidden)]
    pub fn adopted(&mut self) {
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
        let owner = self.run_id.take();
        if let Some(owner) = &owner {
            self.orch.process_state.transition_to_warm_if_owned(owner);
        }
        let bound_run = owner.map(|owner| owner.run_id().to_string());
        let now = chrono::Utc::now().timestamp();
        let mut changed_turns = Vec::new();
        if let Some(PreclaimedUnwind { turn_id, to }) = self.unwind_preclaimed.take() {
            use cairn_db::stored_status::jobs::HeadTurn;
            let (end_reason, refusal) = match to {
                UnwoundStart::EndedAs(reason) => (Some(reason), None),
                UnwoundStart::Pending { refusal } => (None, refusal),
            };
            let returns_to_pending = end_reason.is_none();
            let unsent = refusal.clone();
            let result = run_db({
                let db = self.db.clone();
                let turn_id = turn_id.clone();
                async move {
                    db.write(move |conn| {
                        let (turn_id, end_reason, refusal) =
                            (turn_id.clone(), end_reason.clone(), refusal.clone());
                        Box::pin(async move {
                            let (changed, head) = match end_reason {
                                Some(end_reason) => (conn.execute(
                                    "UPDATE turns SET state = 'cancelled', end_reason = ?1, ended_at = ?2, updated_at = ?2,
                                            failure_reason = COALESCE(failure_reason, 'its launch failed after the turn was claimed')
                                      WHERE id = ?3 AND state = 'running'",
                                    cairn_db::turso::params![end_reason.as_str(), now, turn_id.as_str()],
                                )
                                .await?, HeadTurn::Idle),
                                None => (conn.execute(
                                    "UPDATE turns SET state = 'pending', run_id = NULL, started_at = NULL, updated_at = ?2,
                                            failure_reason = ?1
                                      WHERE id = ?3 AND state = 'running'",
                                    cairn_db::turso::params![refusal.as_deref(), now, turn_id.as_str()],
                                )
                                .await?, HeadTurn::Running),
                            };
                            if changed > 0 && head == HeadTurn::Running {
                                // WHY: the same turn is sent again, so what it carried has to be back first.
                                crate::orchestrator::attention_push::revert_turn_deliveries_conn(
                                    conn,
                                    &turn_id,
                                    crate::orchestrator::attention_push::TurnDelivery::NeverSent,
                                )
                                .await?;
                            }
                            if changed > 0 {
                                use cairn_db::stored_status::notifications as stored;
                                let _ = stored::turn_state_written(conn, &turn_id, stored::FailureOwner::Operator).await?;
                                let _ = cairn_db::stored_status::jobs::set_head_turn_at(
                                    conn,
                                    &turn_id,
                                    head,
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
                if let (true, Some(run_id)) = (returns_to_pending, bound_run.clone()) {
                    use crate::runs::durable_suspend::{record_loss_later, LostInput, LostTurn};
                    record_loss_later(
                        self.orch,
                        LostTurn {
                            run_id,
                            turn_id: turn_id.clone(),
                            lost: if unsent.is_some() {
                                LostInput::Refused
                            } else {
                                LostInput::NotSent
                            },
                            reason: unsent.unwrap_or_else(|| {
                                "its launch failed after the turn was claimed".to_string()
                            }),
                            launch: super::ordinary_admission::FailedLaunch::Warm,
                            returns_claims: true,
                        },
                    );
                }
            }
            changed_turns.push(turn_id);
        }
        let kept = self.kept.take();
        if let (None, Some(kept)) = (&turn_id, &kept) {
            if let Err(error) = kept.keep(&self.db) {
                log::error!("could not keep the results of a turn that failed: {error}");
            }
        }
        if let Some(turn_id) = turn_id {
            let result = run_db({
                let db = self.db.clone();
                let turn_id = turn_id.clone();
                let kept = kept.clone();
                async move {
                    db.write(move |conn| {
                        let (turn_id, kept) = (turn_id.clone(), kept.clone());
                        Box::pin(async move {
                            use cairn_db::storage::message_replacements as journal;
                            if let Some(kept) = kept {
                                kept.keep_conn(conn).await?;
                            }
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
                if let (Some(kept), Some(run_id)) = (&kept, bound_run) {
                    self.lose_turn_later(
                        run_id,
                        turn_id.clone(),
                        "its launch failed before the turn started".to_string(),
                        Some(kept),
                    );
                }
            }
            changed_turns.push(turn_id);
        }
        // WHY: Publication can reacquire launch authority; finish durable rollback before unlocking.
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

fn closed_session_refusal(session: &Session) -> Option<String> {
    match session.status {
        SessionStatus::Open => None,
        SessionStatus::Closed
            if session.terminal_reason.as_deref()
                == Some(cairn_domain::ALREADY_TERMINAL_RECONCILED_REASON) =>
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

const CANCELLED_JOB_REFUSAL: &str = "This node's work was cancelled, so it cannot take another turn. To carry the work forward, start it again: a new execution on its issue, or, for a sub-agent task, a new task from the agent that delegated it.";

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
        DeliveryRefusal::BranchCarrier => format!(
            "Job {job_id} only carries a pull request's branch and has no agent, so it takes no turns."
        ),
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

#[doc(hidden)]
pub async fn current_session_refuses_turns(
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
        | CairnResource::NodeImpact {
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
        | CairnResource::NodeAgentCalls {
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

pub async fn on_job_complete_impl(orch: &Orchestrator, job_id: &str) -> Result<Vec<Job>, String> {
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
        _ => Ok(vec![]),
    }
}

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

pub struct ParentCoordinate {
    pub branch: Option<String>,
    pub recorded_base: Option<String>,
}

pub struct CoordinateRequest<'a> {
    pub job_id: &'a str,
    pub parent_job_id: Option<&'a str>,
    pub existing_branch: Option<&'a str>,
    pub recorded_base: Option<&'a str>,
    pub base_ref: &'a str,
    pub adopt_head: Option<&'a str>,
}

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
    Ok((Some(branch), Some(base)))
}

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

pub struct StoreCoordinate {
    pub branch: Option<String>,
    pub(crate) base_commit: Option<String>,
    pub(crate) continuation: crate::execution::continuity::Continuation,
}

#[derive(Debug)]
pub enum CoordinateRefusal {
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

// WHY: Store rollback restores all local bookmarks and would erase a concurrent mint.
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
    let default = run_db_borrowed(
        crate::orchestrator::base_advance::load_project_default_branch(
            &db,
            &orch.config_dir,
            &job.project_id,
        ),
    )?;
    let (s, r) = (store.to_path_buf(), repo_path.to_path_buf());
    let recorded_default = default.clone();
    let jj_preserved = jj.preserving_import_bookmarks(preserved);
    let reserved = orch
        .admit_store_import(&store_guard, None)
        .map_err(CoordinateRefusal::Reserved)?;
    let scoped = jj_preserved.preserving_import_bookmarks(reserved);
    let j = scoped.clone();
    let (store_guard, ()) = run_db_borrowed(orch.bracket_admitted_store_mutation(
        store_guard,
        db,
        &job.project_id,
        move || {
            use cairn_core_base::jj as vcs;
            vcs::ensure_project_store_with_default(&j, &s, &r, default.as_deref())?;
            if let Some(d) = default {
                vcs::reconcile_tracked_bookmark(&j, &s, &d)?;
            }
            Ok(())
        },
    ))?;
    if let Some(branch) = recorded_default.as_deref() {
        run_db_borrowed(async {
            crate::projects::crud::reconcile_recorded_default_branch(
                orch,
                &journal,
                &job.project_id,
                branch,
                &store_guard,
            )
            .await;
            Ok(())
        })?;
    }
    let jj = &scoped;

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
    let stacked = match &upstream_base {
        Some(_)
            if behavior.mints_branch
                && !behavior.inherits_branch
                && job.branch.is_none()
                && continuation.adopt_head().is_none() =>
        {
            run_db_borrowed(crate::execution::contribution_branch::job_anchor(
                &journal, &job.id,
            ))?
        }
        _ => None,
    };
    if let Some(stack) = &stacked {
        if cairn_core_base::jj::revset_commit(jj, store, &stack.head).is_none() {
            return Err(format!(
                "This cut is stacked on {}'s head {}, which is not in the store. Nothing was \
                 minted.",
                stack.display(),
                stack.head.get(..12).unwrap_or(&stack.head)
            )
            .into());
        }
    }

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
            adopt_head: continuation
                .adopt_head()
                .or(stacked.as_ref().map(|stack| stack.head.as_str())),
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
    let base_commit = match stacked {
        Some(stack) => Some(stack.head),
        None => base_commit,
    };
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
    let default = run_db_borrowed(
        crate::orchestrator::base_advance::load_project_default_branch(
            db,
            &orch.config_dir,
            project_id,
        ),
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
        move || {
            cairn_core_base::jj::ensure_project_store_with_default(
                &import_jj,
                &import_store,
                &import_repo,
                default.as_deref(),
            )
        },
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

fn launch_withdrawn(
    db: &Arc<LocalDb>,
    job: &DbJob,
    context: &super::launch_context::LaunchContext,
) -> Result<Option<String>, String> {
    if !context.begin_preparing() {
        return Ok(Some("it was stopped before it launched".into()));
    }
    // WHY: a sweep can return a restarted job to its earlier settled status while it opens, so only
    // a cancellation says the launch is unwanted.
    if job.status.parse() == Ok(JobStatus::Cancelled) {
        return Ok(Some("it was cancelled".into()));
    }
    let fence = run_db_borrowed(async {
        crate::execution::canonical::fence_for_job(db, &job.id)
            .await
            .map_err(|error| error.to_string())
    })?;
    Ok(match fence {
        crate::execution::canonical::Fence::Superseded(fact) => Some(fact.refusal()),
        _ => None,
    })
}

pub fn prepare_job(
    orch: &Orchestrator,
    job_id: &str,
    context: &super::launch_context::LaunchContext,
) -> Result<JobPreparation, String> {
    let launch_lock = orch.job_launch_lock(job_id);
    let _launch_guard = launch_lock
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    log::info!("[prepare_job] resolving owner for job {job_id}");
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
    if let Some(run_id) = run_owning_launch(&owning_db, job_id)? {
        return Ok(JobPreparation::AlreadyLaunching { run_id });
    }
    let job = run_db(load_job(
        owning_db.clone(),
        job_id.to_string(),
        "Job not found",
    ))?;
    if let Some(reason) = launch_withdrawn(&owning_db, &job, context)? {
        return Ok(JobPreparation::Withdrawn { reason });
    }
    if let Some(error) = orch
        .startup_readiness
        .workspace_store_failure(&job.project_id)
    {
        return Err(error.to_string());
    }
    let (repo_path, project_key) = run_db(load_project_repo_and_key(
        orch.db.clone(),
        job.project_id.clone(),
    ))?;

    let exec_seq = match &job.execution_id {
        Some(exec_id) => run_db(load_execution_seq(owning_db.clone(), exec_id.clone()))?,
        None => None,
    };
    let display_id = run_db(load_display_id(
        owning_db.clone(),
        job.project_id.clone(),
        job.issue_id.clone(),
    ))?;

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

    let selected_before = orch.job_selection(job_id)?.is_some();
    if let Err(refusal) = node_selection::select_job_model(orch, &owning_db, &job) {
        if let crate::execution::model_selection::SelectionRefusal::NoSupply(capacity) = &refusal {
            if granted_without_seat(orch, execution_id)?
                && held_unless_admitted(orch, &owning_db, execution_id, job_id, None, || Ok(()))?
            {
                return Ok(JobPreparation::HeldForSeat);
            }
            super::hold_refused_launch(
                &owning_db,
                job_id,
                cairn_attention::wakes::provider_limits::HoldKind::Launch,
                None,
                None,
                capacity,
                None,
            )?;
        }
        return Err(refusal.into());
    }

    let mut job = run_db(load_job(
        owning_db.clone(),
        job_id.to_string(),
        "Job not found after branch preparation",
    ))?;

    let agent_config = super::config_loading::load_launch_agent_config(orch, &mut job)?;
    log::info!("[prepare_job] job {job_id}: loaded agent config");

    let run_id = ids::mint_child(job_id);
    let now = chrono::Utc::now().timestamp() as i32;
    let status_str = RunStatus::Starting.to_string();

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
    let unseated = UnseatedStart {
        execution_id,
        job: &job,
        session_id: &session_id,
        backend: crate::backends::effective_backend_name(
            agent_config
                .as_ref()
                .and_then(|agent| agent.selection.as_ref()),
            job.model.as_deref(),
        )
        .unwrap_or_else(|| crate::backends::CLAUDE_FAMILY_BACKEND.to_string()),
        selected_before,
    };
    if unseated.held_for_seat(orch, &owning_db)? {
        return Ok(JobPreparation::HeldForSeat);
    }
    let (session_start, reseed_boundary, mut reseed_outcome) =
        first_launch_fork_fallback(orch, &owning_db, &job, session_start)?;
    let run_start_mode = run_start_mode(&session_start).to_string();
    if !had_current_session {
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
    let inserted = run_db(insert_launch_run(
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
        context.verdict(),
    ))?;
    let Some(existing_active_count) = inserted else {
        return Ok(JobPreparation::Withdrawn {
            reason: "its work was resolved while it was being prepared".into(),
        });
    };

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

    let restart_note = restart_resume_note(&owning_db, job_id);
    let turn_id = ids::mint_child(job_id);
    create_initial_turn(orch, &turn_id, &session_id, job_id)?;

    let LaunchInputs {
        mut prompt,
        schema: artifact_schema_info,
        plan_notice_base,
        initial_input_is_operator,
        issue_text,
    } = run_db_borrowed(compose_launch_inputs(
        owning_db.clone(),
        job_id.to_string(),
        plan_base.map(|start| (store.as_path(), start)),
    ))?;
    let lookups = context.lookups_for(issue_text.as_ref());
    if let Some(base) = plan_notice_base {
        let _ = run_db_borrowed(async {
            super::stale_plan::record_pending_notice(&owning_db, &turn_id, &base).await;
            Ok(())
        });
    }
    for note in [
        lookups.as_ref().and_then(|lookups| lookups.section()),
        continuation.briefing(),
        base_note,
        restart_note,
    ]
    .into_iter()
    .flatten()
    {
        if !prompt.is_empty() {
            prompt.push_str("\n\n");
        }
        prompt.push_str(&note);
    }
    let prompt = prompt;

    crate::scratch::ensure_job_scratch_dir(job_id, None);

    let job_model = job.model.as_ref().map(Model::new);
    let login_account = run_db_borrowed(
        cairn_attention::wakes::provider_limits::launch_login_account(&owning_db, job_id),
    )?;

    record_reseed_markers(
        orch,
        &owning_db,
        &job,
        OpeningTurn {
            run_id: &run_id,
            session_id: &session_id,
            turn_id: &turn_id,
            now,
        },
        reseed_boundary.as_ref(),
        &mut reseed_outcome,
    )?;
    store_launch_event_with_turn(
        orch,
        &run_id,
        &session_id,
        &prompt,
        now,
        Some(&turn_id),
        initial_input_is_operator,
    )?;
    if let Some(lookups) = &lookups {
        run_db_borrowed(async {
            lookups.record_opened(&owning_db, &run_id).await;
            Ok(())
        })?;
    }
    let prompt = apply_reseed_seed(prompt, reseed_outcome.as_ref());
    // WHY: the last step that can fail, because it marks the notes delivered and an error after it
    // would spend them on an agent that never ran.
    let (prompt, initial_input_is_operator) = open_launch_on_pending_pushes(
        orch,
        &owning_db,
        job_id,
        &OpeningTurn {
            run_id: &run_id,
            session_id: &session_id,
            turn_id: &turn_id,
            now,
        },
        prompt,
        initial_input_is_operator,
    )?;
    if let Some(commit) = agent_start_commit.as_deref() {
        log::info!("[prepare_job] job {job_id}: agent_start_commit={commit} run_id={run_id}");
    }

    crate::messages::system::emit_job_event(
        orch,
        job_id,
        Some(&run_id),
        crate::messages::system::JobEvent::Started,
    );

    Ok(JobPreparation::Prepared(Box::new(PreparedJob {
        launch_branch,
        resume_json: None,
        initial_input_is_operator,
        credential_access: crate::credentials::CredentialAccess::PromptAllowed,
        login_account,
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
        origin: cairn_core_base::storage::LaunchOrigin::Background,
        launch_claim: Some(launch_claim),
    })))
}

fn granted_without_seat(orch: &Orchestrator, execution_id: &str) -> Result<bool, String> {
    run_db_borrowed(crate::execution::pacing::granted_without_seat(
        orch,
        execution_id,
    ))
}

fn held_unless_admitted(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    execution_id: &str,
    job_id: &str,
    account: Option<&str>,
    on_refusal: impl FnOnce() -> Result<(), String>,
) -> Result<bool, String> {
    let judged =
        run_db_borrowed(async {
            Ok(crate::execution::queue::paced_delivery_fence(
                orch,
                execution_id,
                job_id,
                None,
                account,
            )
            .await)
        })?;
    let Err(reason) = judged else {
        return Ok(false);
    };
    log::info!("[prepare_job] job {job_id} waits for a seat: {reason}");
    on_refusal()?;
    run_db_borrowed(async {
        cairn_attention::wakes::provider_limits::arm_queue_hold(
            owning_db,
            job_id,
            cairn_attention::wakes::provider_limits::HoldKind::Launch,
            None,
            orch.services.clock.now(),
        )
        .await
    })?;
    crate::execution::advancement::recompute_job(orch, job_id)?;
    let change = run_db_borrowed(async {
        Ok(crate::notify::job_db_change_for_id(owning_db, job_id, "update").await)
    })?;
    let _ = orch.services.emitter.emit("db-change", change);
    Ok(true)
}

struct UnseatedStart<'a> {
    execution_id: &'a str,
    job: &'a DbJob,
    session_id: &'a str,
    backend: String,
    selected_before: bool,
}

impl UnseatedStart<'_> {
    fn session_account(&self, orch: &Orchestrator) -> Result<Option<String>, String> {
        run_db({
            let db = orch.db.local.clone();
            let session_id = self.session_id.to_string();
            async move {
                crate::sessions::queries::get(&db, &session_id)
                    .await
                    .map(|session| session.account_id)
                    .map_err(|error| error.to_string())
            }
        })
    }

    fn held_for_seat(&self, orch: &Orchestrator, owning_db: &Arc<LocalDb>) -> Result<bool, String> {
        if !granted_without_seat(orch, self.execution_id)? {
            return Ok(false);
        }
        let pinned_before = self.session_account(orch)?;
        let mut named = false;
        let mut routed = true;
        if let Some(provider) = crate::credentials::RoutedProvider::for_backend(&self.backend) {
            let project_id = Some(self.job.project_id.as_str());
            let snapshot_account = crate::orchestrator::session::snapshot_account_override_for_job(
                orch,
                &self.job.id,
            )?;
            named = crate::orchestrator::session::AccountPolicy::resolve(
                orch,
                provider,
                project_id,
                snapshot_account.as_deref(),
            )
            .explicit_id()
            .is_some();
            if let Err(refusal) = crate::orchestrator::session::resolve_routed_session_identity(
                orch,
                provider,
                self.session_id,
                project_id,
                self.job.model.as_deref(),
                snapshot_account.as_deref(),
            ) {
                log::info!(
                    "[prepare_job] job {}: no account to pace on: {refusal}",
                    self.job.id
                );
                routed = false;
            }
        }
        let account = if routed {
            self.session_account(orch)?
        } else {
            None
        };
        held_unless_admitted(
            orch,
            owning_db,
            self.execution_id,
            &self.job.id,
            account.as_deref(),
            || {
                if pinned_before.is_some() || named {
                    return Ok(());
                }
                self.release_account(orch, account.as_deref())
            },
        )
    }

    // WHY: the seat can come many hours later, when another account may have become
    // the better choice for a session that has never run.
    fn release_account(&self, orch: &Orchestrator, account: Option<&str>) -> Result<(), String> {
        if let Some(account) = account {
            let released = run_db({
                let db = orch.db.local.clone();
                let (session_id, account) = (self.session_id.to_string(), account.to_string());
                async move {
                    crate::sessions::queries::clear_unused_account_id(&db, &session_id, &account)
                        .await
                }
            })?;
            if !released {
                return Ok(());
            }
        }
        if self.selected_before {
            return Ok(());
        }
        if let Some(mut record) = orch.job_selection(&self.job.id)? {
            record.account = None;
            orch.store_job_selection(&self.job.id, &record)?;
        }
        Ok(())
    }
}

pub struct LaunchInputs {
    pub prompt: String,
    pub schema: Option<crate::models::OutputSchemaInfo>,
    pub plan_notice_base: Option<String>,
    pub initial_input_is_operator: bool,
    pub issue_text: Option<super::launch_context::IssueText>,
}

pub async fn compose_launch_inputs(
    db: Arc<LocalDb>,
    job_id: String,
    plan_coordinate: Option<(&Path, Result<String, String>)>,
) -> Result<LaunchInputs, String> {
    let job = load_job(db.clone(), job_id.clone(), "Job not found").await?;
    let ships_pr = super::stale_plan::ships_pr(&db, &job).await;
    let (inputs, schema, opening_issue_authorship) =
        cairn_workflow::inputs::resolve_opening_inputs_and_schema(db.clone(), job).await?;
    let initial_input_is_operator = opening_issue_authorship.is_some_and(|authorship| {
        cairn_core_base::issues::authorship::decode_issue_authorship(
            Some(authorship.principal_json),
            Some(authorship.appearance_json),
        )
        .ok()
        .flatten()
        .is_some_and(|authorship| authorship.is_verified_operator())
    });
    let plan_error = ships_pr.as_ref().err().cloned();
    let plan_coordinate = plan_coordinate.filter(|_| ships_pr.unwrap_or(false));
    if let Err(error) =
        crate::execution::artifact_revisions::record_launch_inputs(&db, &job_id, &inputs).await
    {
        log::warn!("[prepare_job] job {job_id}: {error}");
    }
    let (mut prompt, compared, rendered_inputs) = super::stale_plan::format_launch_inputs(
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
    Ok(LaunchInputs {
        prompt,
        schema,
        plan_notice_base: notice_base,
        initial_input_is_operator: initial_input_is_operator && rendered_inputs == 1,
        issue_text: super::launch_context::IssueText::of_inputs(&inputs),
    })
}

const FORCED_DIGEST_RESUME_TRIGGER: &str = "Continue from the conversation digest above.";

#[derive(Debug, Clone)]
#[doc(hidden)]
pub enum ContinuationIntent {
    Normal,
    ForceDigestReseed { reason: Option<String> },
    OperatorCompact(Option<OperatorBoundary>),
}

#[derive(Debug, Clone)]
pub struct OperatorBoundary {
    pub(crate) run_id: String,
    pub(crate) turn_id: Option<String>,
}

pub(crate) fn continue_job_launch_locked_for_operator_compact<'a>(
    orch: &Orchestrator,
    job_id: &str,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    boundary: Option<OperatorBoundary>,
    launch_guard: std::sync::MutexGuard<'a, ()>,
    held_resume_json: Option<String>,
) -> Result<Run, String> {
    let held = held_resume_json
        .as_deref()
        .and_then(|json| serde_json::from_str::<HeldContinuation>(json).ok());
    let suppress_user_event = held
        .as_ref()
        .filter(|held| held.resume_message().is_some())
        .is_none_or(|held| held.suppress_user_event);
    let reporter_uri = held.as_ref().and_then(|held| held.reporter_uri.clone());
    let message = held
        .and_then(|held| held.resume_message())
        .unwrap_or_else(|| ResumeMessage::cairn(FORCED_DIGEST_RESUME_TRIGGER));
    continue_job_launch_locked(
        WakeCause::Operator,
        orch,
        job_id,
        Some(message),
        identity_override,
        Some(ResumeContext {
            suppress_user_event,
            reporter_uri,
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

pub(crate) const REPLACEMENT_BOUNDARY_REASON: &str =
    cairn_db::storage::message_replacements::REPLACEMENT_BOUNDARY_REASON;
const REPLACEMENT_ABANDONED_BOUNDARY_REASON: &str = "message_replacement_abandoned";
const REPLACEMENT_FENCE_REFUSAL: &str =
    "A message replacement is in progress for this job; its input is delivered once it settles.";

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
        cairn_core_base::resource_support::values::ReplacementBoundary::Before {
            event_id: event_id.to_string(),
            item_ordinal,
            cut_at,
        },
    )
}

pub(crate) fn compose_replacement_seed_at(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job_id: &str,
    predecessor: &Session,
    boundary: cairn_core_base::resource_support::values::ReplacementBoundary,
) -> Result<String, String> {
    let job = run_db(load_job(
        owning_db.clone(),
        job_id.to_string(),
        "Job not found for replacement seed",
    ))?;
    let thread = thread_compaction_capability(owning_db, job_id).is_enabled();
    let policy = seed_policy_for_job(orch, owning_db, &job);
    let cut = cairn_core_base::resource_support::values::ReplacementCut { boundary, thread };
    let now = orch.services.clock.now();
    let body = {
        let db = owning_db.clone();
        let orch = orch.clone();
        run_db(async move {
            let observer = crate::execution::jobs::liveness::WorkObserver::read(&orch).await?;
            orch.resources()
                .compose_replacement_seed(&orch, &db, &job, &cut, now, policy, &observer)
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
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
) -> Result<Run, String> {
    resume_job_from_digest_attributed(orch, job_id, identity_override, None)
}

pub(crate) fn resume_job_from_digest_attributed(
    orch: &Orchestrator,
    job_id: &str,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    remote: Option<&cairn_db::remote_lifecycle::RemoteActor>,
) -> Result<Run, String> {
    force_digest_reseed(
        WakeCause::Operator,
        orch,
        job_id,
        identity_override,
        None,
        remote,
    )
}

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
        None,
    )
}

fn force_digest_reseed(
    cause: WakeCause,
    orch: &Orchestrator,
    job_id: &str,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    reason: Option<&'static str>,
    remote: Option<&cairn_db::remote_lifecycle::RemoteActor>,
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
            remote_action: remote.map(|actor| ("resume_job_from_digest", actor.clone())),
            ..Default::default()
        }),
        ContinuationIntent::ForceDigestReseed {
            reason: reason.map(str::to_string),
        },
    )
}

const SEED_CHARS_PER_TOKEN: usize = 4;

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DigestPreview {
    pub estimated_tokens: i64,
    pub live_work: crate::execution::operator_compact::LiveWorkCounts,
}

impl DigestPreview {
    pub(crate) fn of(seed_content: &str) -> Self {
        Self {
            estimated_tokens: seed_content.chars().count().div_ceil(SEED_CHARS_PER_TOKEN) as i64,
            live_work: Default::default(),
        }
    }
}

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
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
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
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    request_id: Option<&str>,
    operator: &cairn_common::identity::PrincipalRef,
) -> Result<Option<Run>, String> {
    continue_job_or_enqueue_inner(
        orch,
        job_id,
        message,
        identity_override,
        request_id,
        Some((operator, None)),
        || {},
    )
}

pub fn continue_job_or_enqueue_as_remote(
    orch: &Orchestrator,
    job_id: &str,
    message: Option<&str>,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    remote: &cairn_db::remote_lifecycle::RemoteActor,
) -> Result<Option<Run>, String> {
    continue_job_or_enqueue_inner(
        orch,
        job_id,
        message,
        identity_override,
        None,
        Some((remote.appearance.principal(), Some(remote))),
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
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    request_id: Option<&str>,
    operator: Option<(
        &cairn_common::identity::PrincipalRef,
        Option<&cairn_db::remote_lifecycle::RemoteActor>,
    )>,
    before_resume: impl FnOnce(),
) -> Result<Option<Run>, String> {
    if let Some(text) = message.filter(|m| !m.trim().is_empty()) {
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
            Some((actor, remote)) => {
                let request_id = request_id
                    .map(str::to_owned)
                    .unwrap_or_else(|| ids::mint_child(job_id));
                crate::messages::queued::enqueue_with_operator_provenance(
                    &owning_db,
                    job_id,
                    text,
                    crate::messages::queued::Delivery::Queue,
                    &request_id,
                    (actor, remote),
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
        message.map(ResumeMessage::cairn),
        identity_override,
        Some(ResumeContext {
            supersede_pending_retry: true,
            goal_reactivation: Some(GoalReactivation::explicit_resume(request_id)),
            remote_action: operator
                .and_then(|(_, remote)| remote)
                .map(|remote| ("continue_job", remote.clone())),
            ..Default::default()
        }),
    )
    .map(Some)
}

fn restart_handoff_followup(db: Arc<LocalDb>, job_id: &str) -> Result<(), String> {
    let job_id = job_id.to_string();
    run_db(async move {
        let now = chrono::Utc::now().timestamp();
        db.write(|conn| {
            let job_id = job_id.clone();
            Box::pin(async move {
                crate::execution::handoff_followup::restart_marked_episode_conn(conn, &job_id, now)
                    .await
            })
        })
        .await
        .map_err(|error| error.to_string())
    })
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

#[derive(Debug, Clone, Default)]
pub struct MessageCustody(Arc<std::sync::atomic::AtomicBool>);

impl MessageCustody {
    fn take(&self) {
        self.0.store(true, std::sync::atomic::Ordering::Release);
    }

    pub fn is_taken(&self) -> bool {
        self.0.load(std::sync::atomic::Ordering::Acquire)
    }
}

#[derive(Debug, Clone, Default)]
pub struct ResumeContext {
    pub resolving_hold_id: Option<String>,
    pub suppress_user_event: bool,
    pub suppress_self_suspend_note: bool,
    pub preclaimed_retry_turn_id: Option<String>,
    pub supersede_pending_retry: bool,
    pub goal_reactivation: Option<GoalReactivation>,
    pub leave_goal_untouched: bool,
    pub preclaimed_successor_turn_id: Option<String>,
    pub unwind_preclaimed_start_as: Option<crate::models::TurnEndReason>,
    pub answers_durable_wait: bool,
    pub answers_open_tool_call: bool,
    pub restart_target_turn_id: Option<String>,
    pub carried_thread_message_id: Option<String>,
    pub reporter_uri: Option<String>,
    pub expected_head_turn_id: Option<String>,
    pub remote_action: Option<(&'static str, cairn_db::remote_lifecycle::RemoteActor)>,
    pub message_custody: MessageCustody,
    pub delivers_queued: bool,
    // WHY: a hold's own delivery says NoPrompt here even for input a person wrote, because nobody
    // is at the machine when it runs. Unset is a caller that is not a hold's delivery.
    pub credential_access: Option<crate::credentials::CredentialAccess>,
    pub login_account: Option<String>,
}

impl ResumeContext {
    fn credential_access(context: Option<&Self>) -> crate::credentials::CredentialAccess {
        context
            .and_then(|context| context.credential_access)
            .unwrap_or(crate::credentials::CredentialAccess::PromptAllowed)
    }
}

#[doc(hidden)]
pub const HEAD_MOVED_REFUSAL: &str =
    "the job's head turn moved past the turn this continuation was for";

pub(crate) const NEWER_HEAD_SQL: &str = "SELECT COALESCE((
       SELECT h.id != t.id
              AND (h.created_at > t.created_at
                   OR (h.created_at = t.created_at AND h.sequence > t.sequence))
         FROM jobs j
         JOIN turns h ON h.id = j.current_turn_id
         JOIN turns t ON t.id = ?2
        WHERE j.id = ?1), 0)";

#[derive(Serialize, Deserialize)]
#[doc(hidden)]
pub struct HeldContinuation {
    cause: WakeCause,
    pub operator_goal: Option<(String, Option<String>)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    spoken: Option<ResumeMessage<'static>>,
    // WHY: persisted holds and queued launches from earlier builds carry their text here.
    #[serde(default, skip_serializing)]
    message: Option<String>,
    #[serde(default, skip_serializing)]
    message_cites: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub opens_as_operator: bool,
    suppress_user_event: bool,
    suppress_self_suspend_note: bool,
    preclaimed_retry_turn_id: Option<String>,
    preclaimed_successor_turn_id: Option<String>,
    answers_open_tool_call: bool,
    goal_owner: Option<(String, String)>,
    pub force_digest_reseed: bool,
    pub reseed_reason: Option<String>,
    pub supersede_pending_retry: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    restart_target_turn_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub carried_thread_message_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reporter_uri: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    leave_goal_untouched: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub delivers_queued: bool,
}
impl HeldContinuation {
    #[doc(hidden)]
    pub fn capture(
        message: Option<&ResumeMessage<'_>>,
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
            spoken: message.map(|message| message.clone().into_owned()),
            message: None,
            message_cites: None,
            opens_as_operator: false,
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
            reporter_uri: c.reporter_uri,
            leave_goal_untouched: c.leave_goal_untouched,
            delivers_queued: c.delivers_queued && message.is_none(),
        }
    }

    #[doc(hidden)]
    pub fn resume_message(&self) -> Option<ResumeMessage<'static>> {
        self.spoken.clone().or_else(|| {
            self.message
                .as_deref()
                .map(|text| ResumeMessage::unattributed(text, self.message_cites.as_deref()))
        })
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
    let message = held.resume_message();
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
        message,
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
            reporter_uri: held.reporter_uri,
            leave_goal_untouched: held.leave_goal_untouched,
            delivers_queued: held.delivers_queued,
            credential_access: Some(crate::credentials::CredentialAccess::NoPrompt),
            ..Default::default()
        }),
        intent,
    )
}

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

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn continue_provider_refusal_failover_for_test(
    orch: &Orchestrator,
    job_id: &str,
    retry_turn_id: &str,
    continuation_note: &str,
) -> Result<Run, String> {
    continue_provider_refusal_failover(orch, job_id, retry_turn_id, continuation_note)
}

pub(crate) fn continue_provider_refusal_failover(
    orch: &Orchestrator,
    job_id: &str,
    retry_turn_id: &str,
    continuation_note: &str,
) -> Result<Run, String> {
    continue_job_impl_with_intent(
        crate::execution::jobs::WakeCause::System,
        orch,
        job_id,
        Some(ResumeMessage::cairn(continuation_note)),
        None,
        Some(ResumeContext {
            suppress_user_event: true,
            suppress_self_suspend_note: true,
            preclaimed_retry_turn_id: Some(retry_turn_id.to_string()),
            ..Default::default()
        }),
        ContinuationIntent::ForceDigestReseed {
            reason: Some(PROVIDER_REFUSAL_BOUNDARY_REASON.to_string()),
        },
    )
}

#[doc(hidden)]
pub fn continue_automatic_retry(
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
            preclaimed_retry_turn_id: Some(retry_turn_id.to_string()),
            ..Default::default()
        }),
    )
}

pub fn continue_job_impl(
    cause: WakeCause,
    orch: &Orchestrator,
    job_id: &str,
    message: Option<ResumeMessage<'_>>,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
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

fn continue_job_impl_with_intent(
    cause: WakeCause,
    orch: &Orchestrator,
    job_id: &str,
    message: Option<ResumeMessage<'_>>,
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    prompt_resume: Option<ResumeContext>,
    continuation_intent: ContinuationIntent,
) -> Result<Run, String> {
    let resume_started = std::time::Instant::now();
    let resume_id = ids::mint_child(job_id);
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
    await_unconfirmed_turn(orch, &owning_db, job_id)?;
    let launch_wait_started = std::time::Instant::now();
    let launch_lock = orch.job_launch_lock(job_id);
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

    let owns_preclaimed_turn = prompt_resume.as_ref().is_some_and(|context| {
        context.preclaimed_retry_turn_id.is_some() || context.preclaimed_successor_turn_id.is_some()
    });
    if !owns_preclaimed_turn {
        if let Some(active) = load_active_turn_for_continue(owning_db.clone(), job_id.to_owned())? {
            if active.state == TurnState::Pending {
                if let Some(run_id) = active.run_id {
                    if let Some(reason) =
                        super::ordinary_admission::prepared_launch_wait(orch, &run_id)?
                    {
                        if message.is_some()
                            || !matches!(continuation_intent, ContinuationIntent::Normal)
                        {
                            return Err(reason);
                        }
                        if cause.releases_explicit_continue() {
                            super::ordinary_admission::continue_parked_pool_launch(orch, &run_id)?;
                        }
                        return run_db(load_run(
                            owning_db,
                            run_id,
                            "Run not found for held launch",
                        ));
                    }
                }
            }
        }
        if let Some(in_flight) = in_flight_launch(orch, job_id)? {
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
    // WHY: a turn created and then refused counts against the job's launch retries, so defer first.
    if let Some(run_id) = unconfirmed_run_of_job(orch, &owning_db, job_id)? {
        defer_behind_unconfirmed_turn(orch, job_id, &run_id)?;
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

#[cfg(any(test, feature = "test-utils"))]
pub fn in_flight_launch_for_test(
    orch: &Orchestrator,
    job_id: &str,
) -> Result<Option<String>, String> {
    in_flight_launch(orch, job_id).map(|run| run.map(|run| run.id))
}

#[doc(hidden)]
pub fn continue_job_launch_locked_for_recovery<'a>(
    orch: &Orchestrator,
    job_id: &str,
    prompt_resume: Option<ResumeContext>,
    launch_guard: std::sync::MutexGuard<'a, ()>,
) -> Result<RecoveryContinuation, String> {
    continue_job_launch_locked_as(WakeCause::System, orch, job_id, prompt_resume, launch_guard)
}

pub(crate) fn continue_job_launch_locked_as<'a>(
    cause: WakeCause,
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
        cause,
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
#[doc(hidden)]
pub enum RecoveryContinuation {
    Started { run: Run, turn_id: String },
    Queued { run: Run, turn_id: String },
}

struct ContinuationLaunch {
    run: Run,
    turn_id: String,
    started: bool,
}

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
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    prompt_resume: Option<ResumeContext>,
    continuation_intent: ContinuationIntent,
    trace: ResumeTrace<'_>,
    mut launch_guard: Option<std::sync::MutexGuard<'_, ()>>,
) -> Result<ContinuationLaunch, String> {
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
    let addressed_hold = if cause.is_addressed() {
        run_db_borrowed(async {
            let db = cairn_core_base::routing::owning_db_for_job(&orch.db, job_id)
                .await
                .map_err(|e| e.to_string())?;
            cairn_attention::wakes::provider_limits::active_supply_hold(&db, job_id).await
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
    let held_message = old_input
        .as_ref()
        .and_then(HeldContinuation::resume_message);
    let reporter_uri = match (&held_message, &message) {
        (Some(_), Some(_)) => None,
        (Some(_), None) => old_input
            .as_ref()
            .and_then(|held| held.reporter_uri.clone()),
        (None, _) => prompt_resume
            .as_ref()
            .and_then(|context| context.reporter_uri.clone()),
    };
    let message = match (held_message, message) {
        (Some(held), Some(new)) => Some(held.then(new)),
        (held, new) => held.or(new),
    };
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
    let prompt_resume = match (prompt_resume, reporter_uri) {
        (None, None) => None,
        (context, reporter_uri) => Some(ResumeContext {
            reporter_uri,
            ..context.unwrap_or_default()
        }),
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
    let unsafe_reseed = matches!(continuation_intent, ContinuationIntent::Normal)
        && super::replacement::provider_continuation_unsafe(&owning_db_for_intent, job_id)?;
    let continuation_intent = if unsafe_reseed {
        ContinuationIntent::ForceDigestReseed {
            reason: Some(REPLACEMENT_ABANDONED_BOUNDARY_REASON.to_string()),
        }
    } else {
        continuation_intent
    };
    let prompt_resume = prompt_resume.map(|context| ResumeContext {
        delivers_queued: context.delivers_queued
            && old_input.as_ref().is_none_or(|held| held.delivers_queued),
        ..context
    });
    let hold_id = prompt_resume
        .as_ref()
        .and_then(|c| c.resolving_hold_id.clone());
    let login_account = match prompt_resume
        .as_ref()
        .and_then(|context| context.login_account.clone())
    {
        Some(account) => Some(account),
        None => run_db_borrowed(
            cairn_attention::wakes::provider_limits::continued_login_account(
                &owning_db_for_intent,
                job_id,
                hold_id.as_deref(),
            ),
        )?,
    };
    let prompt_resume = match login_account {
        Some(account) => Some(ResumeContext {
            login_account: Some(account),
            ..prompt_resume.unwrap_or_default()
        }),
        None => prompt_resume,
    };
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
                cairn_attention::wakes::provider_limits::restore_resume_hold_after_launch_failure(
                    std::sync::Arc::new(crate::attention_host::CoreRecipients),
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
    identity_override: Option<cairn_core_base::identity::RuntimeIdentity>,
    prompt_resume: Option<ResumeContext>,
    continuation_intent: ContinuationIntent,
    trace: ResumeTrace<'_>,
    launch_guard: &mut Option<std::sync::MutexGuard<'_, ()>>,
) -> Result<ContinuationLaunch, String> {
    let ResumeTrace {
        id: resume_id,
        started: resume_started,
    } = trace;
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

    if let Some(refusal) = run_db_borrowed(super::unstarted_node_refusal(&owning_db, job_id))? {
        return Err(refusal);
    }
    let message_custody = prompt_resume
        .as_ref()
        .map(|context| context.message_custody.clone())
        .unwrap_or_default();

    if let Some((action, actor)) = prompt_resume
        .as_ref()
        .and_then(|context| context.remote_action.as_ref())
    {
        actor.record(&owning_db, job_id, action)?;
    }

    if let Some(reason) = run_db_borrowed(crate::orchestrator::wakes::queue_job_refusal(
        orch, &owning_db, job_id,
    ))? {
        let subject = serde_json::to_string(&HeldContinuation::capture(
            message.as_ref(),
            prompt_resume.as_ref(),
            &continuation_intent,
            cause,
        ))
        .map_err(|error| error.to_string())?;
        run_db_borrowed(cairn_attention::wakes::provider_limits::arm_queue_hold(
            &owning_db,
            job_id,
            cairn_attention::wakes::provider_limits::HoldKind::Resume,
            Some(subject),
            orch.services.clock.now(),
        ))?;
        message_custody.take();
        return Err(reason);
    }
    let paced_continuation =
        match run_db_borrowed(crate::execution::pacing::fence_continuation(orch, job_id)) {
            Ok(paced) => paced,
            Err(reason) => {
                log::info!("Continuation of job {job_id} waits for a seat: {reason}");
                let subject = serde_json::to_string(&HeldContinuation::capture(
                    message.as_ref(),
                    prompt_resume.as_ref(),
                    &continuation_intent,
                    cause,
                ))
                .map_err(|error| error.to_string())?;
                run_db_borrowed(cairn_attention::wakes::provider_limits::arm_queue_hold(
                    &owning_db,
                    job_id,
                    cairn_attention::wakes::provider_limits::HoldKind::Resume,
                    Some(subject),
                    orch.services.clock.now(),
                ))?;
                message_custody.take();
                return Err(cairn_attention::wakes::provider_limits::QUEUED.to_string());
            }
        };

    let prior_prompt = await_prior_agy_prompt(orch, &owning_db, job_id)?;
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
    let resuming_owned_wait = preclaimed_successor_turn_id.is_some();
    let answers_open_tool_call = prompt_resume
        .as_ref()
        .is_some_and(|context| context.answers_open_tool_call);
    if let Some(retry_turn_id) = preclaimed_retry_turn_id.as_deref() {
        if super::is_workflow_agent_config(job.agent_config_id.as_deref())
            || !pending_retry_head_matches(owning_db.clone(), job_id, retry_turn_id)?
        {
            return Err("automatic retry was superseded or is ineligible".to_string());
        }
    }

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

    let supersede_pending_retry = prompt_resume
        .as_ref()
        .is_some_and(|context| context.supersede_pending_retry);
    let step_started = std::time::Instant::now();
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
    super::replacement::settle_stale_recovery_head(&owning_db, job_id)?;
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
    let replacement = match precreated_turn_id
        .as_deref()
        .or(preclaimed_successor_turn_id.as_deref())
    {
        Some(turn_id) => super::replacement::launch_for_turn(orch, &owning_db, turn_id)?,
        None => None,
    };
    let recovered_replacement = replacement.as_ref().is_some_and(|launch| launch.recovered);
    let unproven_context = if replacement.is_none() {
        super::replacement::unproven_replacement_context(&owning_db, job_id)?
    } else {
        None
    };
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
    let own_message = message.clone();
    let message = match (replacement.as_ref(), message) {
        (Some(launch), Some(other)) => Some(launch.message.clone().then(other)),
        (Some(launch), None) => Some(launch.message.clone()),
        (None, message) => message,
    };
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
        kept: None,
        unattached_run_id: None,
        launch_guard: launch_guard.take(),
    };

    let job_runnable = if job.status == "running" {
        JobRunnable::Attested
    } else {
        let step_started = std::time::Instant::now();
        let runnable = match transition_job_to_running(orch, job_id) {
            Ok(()) => {
                pending_launch_turn.wrote_running(job_id);
                JobRunnable::Attested
            }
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

    if job.recipe_node_id.is_none() {
        if let Err(refusal) = node_selection::select_job_model(orch, &owning_db, &job) {
            if let (
                crate::execution::model_selection::SelectionRefusal::NoSupply(capacity),
                Some(turn),
            ) = (&refusal, precreated_turn_id.as_deref())
            {
                if cairn_attention::wakes::provider_limits::integration_update_model_ref(
                    &capacity.subject,
                )
                .or_else(|| {
                    cairn_attention::wakes::provider_limits::sign_in_wait_model_ref(
                        &capacity.subject,
                    )
                })
                .is_some()
                {
                    let held = HeldContinuation::capture(
                        own_message.as_ref(),
                        prompt_resume.as_ref(),
                        &continuation_intent,
                        cause,
                    );
                    let json = serde_json::to_string(&held).map_err(|e| e.to_string())?;
                    super::hold_refused_launch(
                        &owning_db,
                        job_id,
                        cairn_attention::wakes::provider_limits::HoldKind::Resume,
                        None,
                        Some(turn),
                        capacity,
                        Some(&json),
                    )?;
                    message_custody.take();
                    pending_launch_turn.turn_id = None;
                    pending_launch_turn.wrote_running_job_id = None;
                }
            }
            return Err(refusal.into());
        }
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
    // WHY: Launch config can fall back to live files, but run admission needs the durable agent snapshot.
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

    let desired_backend = crate::backends::effective_backend_name(
        agent_config.as_ref().and_then(|ac| ac.selection.as_ref()),
        job.model.as_deref(),
    );

    let mut reseed_outcome: Option<ReseedOutcome> = None;
    let mut resumes_provider_change = false;
    let mut held_start = false;
    let mut boundary_in_rotation = false;
    let mut turn_adopted_in_rotation = false;
    let (forced_reseed, operator_compact, reseed_reason) = match &continuation_intent {
        ContinuationIntent::Normal => (false, None, None),
        ContinuationIntent::ForceDigestReseed { reason } => (true, None, reason.as_deref()),
        ContinuationIntent::OperatorCompact(boundary) => (true, Some(boundary.clone()), None),
    };
    let step_started = std::time::Instant::now();
    let mut session_boundary: Option<SessionBoundary> = None;
    let mut cache_decision: Option<CacheDecision> = None;
    let source_session = run_db(load_session_optional(
        owning_db.clone(),
        current_session_id.clone(),
    ))?;
    let mut agy_conversation_missing = false;
    let agy_successor = match source_session.as_ref() {
        Some(session)
            if session.backend == "agy"
                && session.status == SessionStatus::Open
                && desired_backend
                    .as_deref()
                    .is_none_or(|backend| backend == "agy")
                && replacement.is_none()
                && !forced_reseed
                && !answers_open_tool_call
                && identity_override.is_none() =>
        {
            let source = session.account_id.as_deref();
            let unopened_or_warm = source.is_none()
                && (session.backend_id.is_none()
                    || orch
                        .process_state
                        .find_process_by_session(&session.id)
                        .is_some());
            if unopened_or_warm {
                None
            } else {
                let source_refused = if let (Some(source), Some(turn)) =
                    (source, preclaimed_successor_turn_id.as_deref())
                {
                    run_db_borrowed(crate::orchestrator::wakes::agy_successor_source_refused(
                        orch,
                        &owning_db,
                        turn,
                        Some(&project_id),
                        job.model.as_deref(),
                        source,
                        i64::from(now),
                    ))?
                } else {
                    false
                };
                use crate::orchestrator::session::{agy_residence, AgyConversation, AgyResidence};
                let lives_here = run_db_borrowed(crate::backends::agy::agy_conversation_is_here(
                    orch,
                    &owning_db,
                    &session.id,
                    session.backend_id.as_deref(),
                    source,
                ))?;
                agy_conversation_missing = !lives_here;
                let sign_in_wait = orch.provider_metadata().is_err().then(|| {
                    cairn_attention::wakes::provider_limits::sign_in_wait(
                        "agy",
                        job.model.as_deref(),
                    )
                });
                let residence = if sign_in_wait.is_some() {
                    AgyResidence::Wait
                } else {
                    agy_residence(
                        orch,
                        job_id,
                        Some(&project_id),
                        job.model.as_deref(),
                        AgyConversation {
                            account: source,
                            refused: source_refused,
                            lives_here,
                        },
                        i64::from(now),
                    )?
                };
                match residence {
                    AgyResidence::Resume => None,
                    AgyResidence::Replace(account) => Some(account),
                    AgyResidence::Wait => {
                        let refusal = sign_in_wait.unwrap_or_else(|| {
                            cairn_models::types::supply::CapacityRefusal {
                                subject: format!(
                                    "agy/{}",
                                    job.model.as_deref().unwrap_or("the requested model")
                                ),
                                reason: if agy_conversation_missing {
                                    "Antigravity has no copy of this conversation on this machine. Cairn will continue it from its own history as soon as a signed-in Antigravity account can serve it."
                                } else {
                                    "The Antigravity conversation cannot resume on an available account yet."
                                }
                                .into(),
                                retry_at: None,
                                retry_account: None,
                            }
                        });
                        if let Some(turn) = precreated_turn_id.as_deref() {
                            let held = HeldContinuation::capture(
                                message.as_ref(),
                                prompt_resume.as_ref(),
                                &continuation_intent,
                                cause,
                            );
                            let json = serde_json::to_string(&held).map_err(|e| e.to_string())?;
                            super::hold_refused_launch(
                                &owning_db,
                                job_id,
                                cairn_attention::wakes::provider_limits::HoldKind::Resume,
                                None,
                                Some(turn),
                                &refusal,
                                Some(&json),
                            )?;
                            message_custody.take();
                            pending_launch_turn.turn_id = None;
                            pending_launch_turn.wrote_running_job_id = None;
                        }
                        return Err(refusal.reason);
                    }
                }
            }
        }
        _ => None,
    };
    let (session_id, session_start, run_start_mode) = match source_session {
        Some(session) if agy_successor.is_some() => {
            let seed = match compose_forced_reseed(orch, &owning_db, &job, &session) {
                Ok(composed) => composed.framed().to_string(),
                Err(ComposeRefusal::NoTranscript)
                    if session.backend_id.is_none() || agy_conversation_missing =>
                {
                    run_db_borrowed(compose_launch_inputs(
                        owning_db.clone(),
                        job_id.to_string(),
                        None,
                    ))?
                    .prompt
                }
                Err(error) => return Err(error.into()),
            };
            let launching_turn = precreated_turn_id
                .as_deref()
                .or(preclaimed_successor_turn_id.as_deref())
                .or(preclaimed_retry_turn_id.as_deref())
                .ok_or("Antigravity account rollover has no launching turn")?;
            let new_id = rotate_job_onto_pinned_successor(
                orch,
                &owning_db,
                &job,
                &session,
                Rotation {
                    reason: RotationReason::Reseed,
                    target_backend: None,
                    boundary: None,
                },
                seed.len(),
                Some(launching_turn),
                agy_successor,
            )?;
            turn_adopted_in_rotation = true;
            session_boundary = Some(
                SessionBoundary::digest_reseed(session.backend.clone(), seed.len()).with_reason(
                    if agy_conversation_missing {
                        TRANSCRIPT_MISSING_BOUNDARY_REASON
                    } else {
                        AGY_ACCOUNT_CHANGED_BOUNDARY_REASON
                    },
                ),
            );
            reseed_outcome = Some(ReseedOutcome {
                new_session_id: new_id.clone(),
                seed_content: seed,
                handoff: None,
            });
            let start = crate::backends::SessionStart::New {
                session_id: new_id.clone(),
            };
            let mode = run_start_mode(&start).to_string();
            (new_id, start, mode)
        }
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
                handoff: None,
            });
            let session_start = crate::backends::SessionStart::New {
                session_id: new_id.clone(),
            };
            let run_start_mode = run_start_mode(&session_start).to_string();
            (new_id, session_start, run_start_mode)
        }
        Some(session)
            if replacement_continuation.is_some()
                && session.status == SessionStatus::Open
                && session.backend_id.is_none() =>
        {
            let Some(continuation) = replacement_continuation.take() else {
                unreachable!("guarded by is_some");
            };
            let prepared_run = replacement
                .as_ref()
                .and_then(|launch| launch.run_id.as_deref());
            held_start = match &continuation {
                super::replacement::ReplacementContinuation::Held { run_id, .. } => {
                    prepared_run == Some(run_id.as_str())
                }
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
                    handoff: None,
                });
            }
            let run_start_mode = run_start_mode(&session_start).to_string();
            (session.id.clone(), session_start, run_start_mode)
        }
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
                cairn_core_base::resource_support::values::ReplacementBoundary::ActiveTip {
                    revision,
                },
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
                handoff: None,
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
                    let switching_backend = desired_backend
                        .as_deref()
                        .filter(|want| !want.eq_ignore_ascii_case(&session.backend));
                    let (reason, rotation_boundary) = match operator_compact.as_ref() {
                        Some(boundary) => (RotationReason::OperatorCompact, boundary.as_ref()),
                        None if switching_backend.is_some() => {
                            (RotationReason::BackendChange, None)
                        }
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
                        boundary_in_rotation = true;
                    } else {
                        let boundary = match switching_backend {
                            Some(to_backend) => SessionBoundary::provider_change(
                                session.backend.clone(),
                                to_backend.to_string(),
                                job.model.as_deref(),
                                outcome.seed_content.len(),
                            ),
                            None => SessionBoundary::digest_reseed(
                                session.backend.clone(),
                                outcome.seed_content.len(),
                            ),
                        };
                        session_boundary = Some(match reseed_reason {
                            Some(reason) => boundary.with_reason(reason),
                            None => boundary,
                        });
                    }
                    reseed_outcome = Some(outcome);
                    (new_id, session_start, run_start_mode)
                } else {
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
                                "Backend change {} -> {} for job {}; rotating onto a fresh session",
                                session.backend,
                                want,
                                job_id
                            );
                            let rotation = rotate_seeding_any_transcript(
                                orch,
                                &owning_db,
                                &job,
                                &session,
                                Rotation {
                                    reason: RotationReason::BackendChange,
                                    target_backend: Some(&want),
                                    boundary: None,
                                },
                            )?;
                            let new_id = rotation.new_session_id.clone();
                            let session_start = crate::backends::SessionStart::New {
                                session_id: new_id.clone(),
                            };
                            let run_start_mode = run_start_mode(&session_start).to_string();
                            session_boundary = Some(SessionBoundary::provider_change(
                                session.backend.clone(),
                                want,
                                job.model.as_deref(),
                                rotation.seed_bytes(),
                            ));
                            reseed_outcome = rotation.seed;
                            (new_id, session_start, run_start_mode)
                        }
                        ContinueAction::RotateUnconfirmedStart => {
                            log::info!(
                                "Session {} launched its provider but never confirmed it; rotating job {} onto a fresh session",
                                &session.id[..session.id.len().min(8)],
                                job_id
                            );
                            let rotation = rotate_seeding_any_transcript(
                                orch,
                                &owning_db,
                                &job,
                                &session,
                                Rotation {
                                    reason: RotationReason::UnconfirmedStart,
                                    target_backend: desired_backend.as_deref(),
                                    boundary: None,
                                },
                            )
                            .map_err(|error| {
                                format!(
                                    "Could not replace session {}, whose first launch never confirmed: {error}",
                                    session.id
                                )
                            })?;
                            let new_id = rotation.new_session_id.clone();
                            let session_start = crate::backends::SessionStart::New {
                                session_id: new_id.clone(),
                            };
                            let run_start_mode = run_start_mode(&session_start).to_string();
                            session_boundary = Some(
                                SessionBoundary::digest_reseed(
                                    session.backend.clone(),
                                    rotation.seed_bytes(),
                                )
                                .with_reason(UNCONFIRMED_FIRST_LAUNCH_BOUNDARY_REASON),
                            );
                            reseed_outcome = rotation.seed;
                            (new_id, session_start, run_start_mode)
                        }
                        ContinueAction::RetryStart => {
                            let mut session_start = run_db(
                                crate::execution::primer::primed_start(
                                    owning_db.clone(),
                                    session.id.clone(),
                                    session.backend.clone(),
                                ),
                            )?
                            .unwrap_or_else(|| crate::backends::SessionStart::New {
                                session_id: session.id.clone(),
                            });
                            if let Some(parent_id) = session.parent_session_id.as_deref() {
                                let db = owning_db.clone();
                                let parent_id = parent_id.to_string();
                                if let Ok(parent) = run_db(async move {
                                    crate::sessions::queries::get(db.as_ref(), &parent_id).await
                                }) {
                                    let continues_closed_work =
                                        crate::sessions::queries::continues_closed_work(&parent);
                                    let fork_source = parent
                                        .backend_id
                                        .clone()
                                        .filter(|_| continues_closed_work)
                                        .filter(|_| parent.backend == session.backend);
                                    let source_state = fork_source.as_deref().map_or(
                                        ForkSource::Present,
                                        |source| {
                                            fork_source_state(
                                                orch, &owning_db, &job, &parent, source,
                                            )
                                        },
                                    );
                                    if source_state != ForkSource::Present {
                                        warn_fork_source_unusable(&parent, &session.id);
                                    }
                                    let fork_source =
                                        fork_source.filter(|_| source_state == ForkSource::Present);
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
                                        let outcome = compose_successor_seed(
                                            orch,
                                            &owning_db,
                                            &job,
                                            &parent,
                                            &session.id,
                                        )?;
                                        if let Some(outcome) = outcome {
                                            if continues_closed_work {
                                                session_boundary = Some(closed_work_boundary(
                                                    session.backend.clone(),
                                                    &outcome,
                                                    source_state,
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
                            let session_start = resolve_continue_session_start(&session)?;
                            let run_start_mode = run_start_mode(&session_start).to_string();
                            (session.id.clone(), session_start, run_start_mode)
                        }
                        ContinueAction::MaybeReseed => {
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
                                ReseedDecision::PromptRefreshed(outcome) => {
                                    let session_start = crate::backends::SessionStart::New {
                                        session_id: outcome.new_session_id.clone(),
                                    };
                                    let run_start_mode = run_start_mode(&session_start).to_string();
                                    session_boundary = Some(
                                        SessionBoundary::digest_reseed(
                                            session.backend.clone(),
                                            outcome.seed_content.len(),
                                        )
                                        .with_reason(SYSTEM_PROMPT_CHANGED_BOUNDARY_REASON),
                                    );
                                    let new_id = outcome.new_session_id.clone();
                                    reseed_outcome = Some(outcome);
                                    (new_id, session_start, run_start_mode)
                                }
                                ReseedDecision::NativeResume(decision) => {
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
            SessionStatus::Closed => {
                if session.terminal_reason.as_deref()
                    == Some(cairn_domain::ALREADY_TERMINAL_RECONCILED_REASON)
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

    if let Some(retry_turn_id) = preclaimed_retry_turn_id.as_deref() {
        if !pending_retry_head_matches(owning_db.clone(), job_id, retry_turn_id)? {
            return Err("automatic retry was superseded before run launch".to_string());
        }
    }
    let step_started = std::time::Instant::now();
    crate::runs::reap::reap_stale_runs_for_job(
        orch,
        &owning_db,
        job_id,
        preclaimed_successor_turn_id
            .as_deref()
            .or(preclaimed_retry_turn_id.as_deref()),
    );
    emit_resume_step("resume_step_reap_runs", step_started, resume_id, job_id);
    let launch_session = cairn_core_base::storage::run_db_blocking({
        let db = owning_db.clone();
        let session_id = session_id.clone();
        move || async move { crate::sessions::queries::get(&db, &session_id).await }
    })?;
    let desired_account_id = launch_session.account_id;
    let mut restarted_for_model_change = false;
    let found_process = match orch.process_state.find_process_by_session(&session_id) {
        Some(found_run_id) if run_row_is_closed(&owning_db, &found_run_id)? => {
            log::error!(
                "Process for session {} is still registered under closed run {}; stopping it and launching a new run for job {}",
                &session_id[..session_id.len().min(8)],
                &found_run_id[..found_run_id.len().min(8)],
                &job_id[..job_id.len().min(8)]
            );
            retire_process_before_resume(orch, job_id, &found_run_id)?;
            None
        }
        Some(found_run_id)
            if !crate::backends::backend_for_name(Some(&launch_session.backend))
                .supports_warm_processes() =>
        {
            return Err(format!(
                "Resume deferred: single-turn run {found_run_id} for job {job_id} is still open"
            ));
        }
        Some(found_run_id) if orch.process_state.is_retiring(&found_run_id) => {
            retire_process_before_resume(orch, job_id, &found_run_id)?;
            None
        }
        Some(found_run_id) if orch.process_state.input_unconfirmed(&found_run_id) => {
            replace_unconfirmed_process(orch, job_id, &found_run_id)?;
            None
        }
        found => found,
    };
    let existing_run_id = match found_process {
        Some(found_run_id)
            if launch_session.backend == "agy"
                && desired_account_id.as_deref().is_some_and(|id| {
                    orch.resolve_available_routed_account(
                        crate::credentials::RoutedProvider::Agy,
                        Some(&project_id),
                        id,
                        job.model.as_deref(),
                    )
                    .is_none()
                }) =>
        {
            retire_process_before_resume(orch, job_id, &found_run_id)?;
            None
        }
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
                    retire_process_before_resume(orch, job_id, &found_run_id)?;
                    None
                }
            }
        }
        None => None,
    };
    let existing_run_id = existing_run_id.filter(|_| !paced_continuation);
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
                | crate::backends::SessionStart::Fork { .. }
                | crate::backends::SessionStart::Snapshot { .. } => {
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

    let turn_id = if let Some(successor_id) = preclaimed_successor_turn_id.as_deref() {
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

    let opening_pushes = OpeningPushes::drain(orch, &owning_db, job_id)
        .map_err(|error| format!("could not read pending attention for this resume: {error}"))?;
    let drained_pushes = &opening_pushes.pushes;
    let has_pushes = !drained_pushes.is_empty();
    let mut event =
        crate::resume_timing::ResumeTimingEvent::new("resume_pushes_ready").elapsed(resume_started);
    event.resume_id = Some(resume_id);
    event.job_id = Some(job_id);
    event.session_id = Some(&session_id);
    event.count = Some(drained_pushes.len());
    event.bytes = opening_pushes.prompt.as_ref().map(String::len);
    event.emit();
    let mut pending_delivery = PendingContinuationDelivery {
        db: owning_db.clone(),
        turn_id: Some(turn_id.clone()),
        unstamped_notice_ids: Vec::new(),
        delivery: crate::orchestrator::attention_push::TurnDelivery::NeverSent,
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
    let carries_batch_result = side_channel_notices
        .iter()
        .any(|notice| notice.origin.is_owed_result());
    let trigger = resolve_resume_trigger(
        message.as_ref(),
        has_queued || carries_batch_result,
        has_pushes,
    );
    let mut spoken_trigger = SpokenPrompt::default();
    for part in trigger.message.parts() {
        match part.speaker {
            Speaker::Cairn => {
                spoken_trigger.relayed(&part.text);
                continue;
            }
            Speaker::Framing => {
                spoken_trigger.framing(&part.text);
                continue;
            }
            Speaker::Operator | Speaker::Peer => {}
        }
        let resolved = resolve_skill_slash_command(orch, &part.text, &job.project_id)?;
        if let Some(skills) = resolved.strip_suffix(part.text.as_ref()) {
            spoken_trigger.framing(skills.trim_end());
        }
        match part.speaker {
            Speaker::Operator => spoken_trigger.operator(&part.text),
            _ => spoken_trigger.relayed(&part.text),
        }
    }
    if !side_channel_notices.is_empty() {
        pending_delivery.unstamped_notice_ids = side_channel_notices
            .iter()
            .map(|notice| notice.id.clone())
            .collect();
        crate::messages::transcript::insert_side_channel_events_sync(
            orch,
            &run_id,
            Some(&session_id),
            Some(&turn_id),
            &side_channel_notices,
        )?;
        pending_delivery.unstamped_notice_ids.clear();
    }
    let mut spoken_queue = SpokenPrompt::default();
    for queued in &queued_messages {
        if queued.speaks_for_operator() {
            spoken_queue.operator(&queued.content);
        } else {
            spoken_queue.relayed(&queued.render());
        }
    }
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
    if let Some(block) = operator_references {
        spoken_trigger.framing(&block);
    }
    let mut spoken = SpokenPrompt::default();
    if let Some(note) = &resume_note {
        spoken.relayed(note);
    }
    if replacement.is_some() {
        spoken.append(spoken_trigger);
        spoken.append(spoken_queue);
    } else {
        spoken.append(spoken_queue);
        spoken.append(spoken_trigger);
    }
    for notice in &side_channel_notices {
        spoken.relayed(&notice.render());
    }
    speak_pushes(&mut spoken, drained_pushes, &opening_pushes.items);
    if spoken.is_empty() {
        spoken.relayed(SYNTHETIC_CONTINUATION_PROMPT);
    }
    if reseed_outcome.is_none() {
        reseed_outcome = root_opening(orch, &owning_db, &job).map(|seed_content| ReseedOutcome {
            new_session_id: session_id.clone(),
            seed_content,
            handoff: None,
        });
    }
    // WHY: before the prompt takes the seed, because storing can replace it. A fresh timestamp could
    // sort the boundary after its opening events in (created_at, rowid) order.
    record_reseed_markers(
        orch,
        &owning_db,
        &job,
        OpeningTurn {
            run_id: &run_id,
            session_id: &session_id,
            turn_id: &turn_id,
            now,
        },
        session_boundary.as_ref(),
        &mut reseed_outcome,
    )?;
    if let Some(outcome) = &reseed_outcome {
        let mut seeded = SpokenPrompt::default();
        seeded.relayed(&outcome.seed_content);
        seeded.append(spoken);
        spoken = seeded;
    }

    let job_model = job.model.as_ref().map(Model::new);

    opening_pushes.store(
        orch,
        &owning_db,
        &OpeningTurn {
            run_id: &run_id,
            session_id: &session_id,
            turn_id: &turn_id,
            now,
        },
    )?;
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
    let store_default_user_event = !suppress_user_event && !trigger.message.is_blank();
    if store_default_user_event {
        let displayed = own_message
            .as_ref()
            .filter(|_| replacement.is_some())
            .unwrap_or(&trigger.message);
        let parts: Vec<_> = displayed
            .parts()
            .filter(|part| part.speaker != Speaker::Framing)
            .collect();
        let newest = parts.len().saturating_sub(1);
        for (position, part) in parts.into_iter().enumerate() {
            // WHY: a carried id names the message this resume was called with, which a join puts last.
            let context = prompt_resume
                .as_ref()
                .filter(|_| position == newest && !trigger.synthetic && replacement.is_none());
            store_resume_part(
                orch,
                (&run_id, &session_id, &turn_id),
                part,
                trigger.synthetic,
                context,
                now,
            )?;
        }
        message_custody.take();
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

    // WHY: rendered after the turn's events are stored, because a cut text cites the event that
    // holds it whole.
    cut_to_turn_ceiling(&mut spoken, &owning_db, &run_id, &turn_id);
    let (prompt, author) = spoken.render();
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

    if cause == WakeCause::Operator {
        restart_handoff_followup(owning_db.clone(), job_id)?;
    }

    let started = if is_process_reuse {
        // WHY: A tool called immediately after stdin needs a durable turn to park and resume.
        if let Some(successor_id) = preclaimed_successor_turn_id.as_deref() {
            pending_launch_turn.arm_preclaimed_unwind(successor_id, prompt_resume.as_ref());
        }

        let process_identity = reused_process_identity
            .as_ref()
            .ok_or_else(|| format!("warm process {run_id} disappeared before turn attachment"))?;
        if retry_turn_prestarted {
            super::turns::anchor_review_turn(orch, &owning_db, &turn_id)?;
        } else {
            start_turn(orch, &turn_id, &run_id)?;
        }
        let prior_prompt = prior_prompt.filter(|prior| prior.run_id() == run_id);
        let output_still_owed = prior_prompt
            .as_ref()
            .is_some_and(|prior| prior.expired(&orch.process_state));
        if output_still_owed {
            pending_launch_turn.unattached_run_id = Some(run_id.clone());
        } else {
            pending_launch_turn.run_id = Some(
                orch.process_state
                    .begin_turn_if_identity(process_identity, &turn_id)
                    .ok_or_else(|| {
                        format!(
                        "warm process {run_id} disappeared or was replaced during turn attachment"
                    )
                    })?,
            );
        }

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
        // WHY: Reactivating an idle Codex goal first can start a goal turn and turn the message into a steer.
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
        let reports_refusal = reports_delivery_refusal(
            continuation_origin(has_operator_queued, prompt_resume.as_ref(), drained_pushes),
            (!trigger.synthetic).then_some(&trigger.message),
        );
        if prior_prompt
            .as_ref()
            .is_some_and(|prior| prior.stopped_since(&orch.process_state))
        {
            pending_delivery.turn_id = None;
            pending_launch_turn.kept = Some(results_to_keep(
                orch,
                &owning_db,
                &turn_id,
                STOPPED_BEFORE_SEND,
                crate::runs::durable_suspend::LostInput::Refused,
            ));
            crate::orchestrator::lifecycle::stop_unsent_turn(orch, &turn_id)?;
            pending_launch_turn.unwind_preclaimed = None;
            pending_launch_turn.turn_id = None;
            return Err(STOPPED_BEFORE_SEND.to_string());
        }
        let delivered = if output_still_owed {
            Err(crate::backends::stdin::InputDeliveryError::Refused(
                cairn_models::session::agy::CANCEL_UNANSWERED.to_string(),
            ))
        } else if leave_goal_untouched {
            crate::backends::stdin::send_user_message(
                &orch.process_state,
                &run_id,
                &message_content,
                &session_id,
                None,
                author,
            )
            .map(|()| crate::backends::stdin::GoalReactivationResult::Active)
        } else {
            crate::backends::stdin::send_user_message_reactivating_goal(
                &orch.process_state,
                &run_id,
                &message_content,
                &session_id,
                author,
                reactivation.as_ref(),
                job_runnable,
                goal_intent,
            )
        };
        use crate::runs::durable_suspend::LostInput;
        let answers_durable_wait = prompt_resume
            .as_ref()
            .is_some_and(|context| context.answers_durable_wait);
        pending_delivery.observe_warm_send(&delivered, answers_durable_wait);
        let mut kept = None;
        match lost_input(&delivered) {
            Some((LostInput::Unconfirmed, reason)) if answers_durable_wait => {
                pending_launch_turn.unwind_preclaimed = None;
                pending_launch_turn.turn_id = Some(turn_id.clone());
                let kept =
                    results_to_keep(orch, &owning_db, &turn_id, &reason, LostInput::Unconfirmed);
                let _ =
                    pending_launch_turn.check_delivery(&session_id, true, delivered, Some(kept));
                let run = run_db(load_run(
                    owning_db.clone(),
                    run_id.clone(),
                    "Run not found after an unconfirmed delivery",
                ))?;
                return Ok(ContinuationLaunch {
                    run,
                    turn_id,
                    started: false,
                });
            }
            Some((lost, reason)) if !answers_durable_wait => {
                kept = Some(results_to_keep(orch, &owning_db, &turn_id, &reason, lost));
            }
            _ => {}
        }
        {
            let recorded = match pending_launch_turn.check_delivery(
                &session_id,
                reports_refusal,
                delivered,
                kept,
            )? {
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
        pending_delivery.turn_id = None;
        super::stale_plan::confirm_delivered(orch, &turn_id, &run_id);
        true
    } else {
        drop(pending_launch_turn.launch_guard.take());
        pending_delivery.delivery = crate::orchestrator::attention_push::TurnDelivery::Unknown;
        let started = super::start_prepared_job_session(
            orch,
            PreparedJob {
                initial_input_is_operator: false,
                credential_access: ResumeContext::credential_access(prompt_resume.as_ref()),
                login_account: prompt_resume
                    .as_ref()
                    .and_then(|context| context.login_account.clone()),
                launch_branch: None,
                resume_json: {
                    let mut held = HeldContinuation::capture(
                        message.as_ref(),
                        prompt_resume.as_ref(),
                        &continuation_intent,
                        cause,
                    );
                    held.preclaimed_retry_turn_id = None;
                    held.preclaimed_successor_turn_id = None;
                    held.opens_as_operator =
                        author == cairn_models::interface::session::InputAuthor::Operator;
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
                    drained_pushes,
                ),
                launch_claim: None,
            },
            identity_override,
        )?;
        pending_delivery.turn_id = None;
        pending_launch_turn.adopted();
        started
    };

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

struct PendingContinuationDelivery {
    db: Arc<LocalDb>,
    turn_id: Option<String>,
    unstamped_notice_ids: Vec<String>,
    delivery: crate::orchestrator::attention_push::TurnDelivery,
}

impl PendingContinuationDelivery {
    fn observe_warm_send<T>(
        &mut self,
        result: &Result<T, crate::backends::stdin::InputDeliveryError>,
        retries_refusal: bool,
    ) {
        use crate::backends::stdin::InputDeliveryError;
        let returned = match result {
            Err(InputDeliveryError::BeforeSend(_)) => true,
            Err(InputDeliveryError::Refused(_)) => retries_refusal,
            _ => false,
        };
        if !returned {
            self.turn_id = None;
        }
    }
}

impl Drop for PendingContinuationDelivery {
    fn drop(&mut self) {
        let Some(turn_id) = self.turn_id.take() else {
            return;
        };
        let db = self.db.clone();
        let delivery = self.delivery;
        let unstamped_notice_ids = std::mem::take(&mut self.unstamped_notice_ids);
        let result = cairn_core_base::storage::run_db_blocking(move || async move {
            db.write(|conn| {
                let turn_id = turn_id.clone();
                let ids = unstamped_notice_ids.clone();
                Box::pin(async move {
                    use crate::orchestrator::attention_push;
                    for id in ids {
                        attention_push::return_side_channel_claim_conn(conn, &turn_id, &id).await?;
                    }
                    attention_push::revert_turn_deliveries_conn(conn, &turn_id, delivery).await
                })
            })
            .await
            .map_err(|error| error.to_string())
        });
        if let Err(error) = result {
            log::error!("could not return undelivered continuation input: {error}");
        }
    }
}

pub(crate) const HOST_RESTART_RESUME_NOTE: &str = "Cairn restarted while your previous turn was in progress, and that turn was interrupted. Any tool call that was in flight when it stopped has an unknown outcome: it may or may not have taken effect. Any 'the user doesn't want to proceed' or 'interrupted by user' text in that call came from the restart, not from the user. Check the worktree, and whatever your last calls touched, before re-running anything. Then continue your work.";

#[doc(hidden)]
pub const PROCESS_LOST_RESUME_NOTE: &str = "The agent process serving your previous turn ended while some of its tool calls were in flight, so their results never reached you. Cairn has answered each of them below with what is known about its effect, and that list is authoritative: do not re-send a call it says took effect. Then continue your work.";

pub(crate) const TURN_ENDED_RESUME_NOTE: &str = "Your previous turn ended while some of its tool calls were still open, so their results never reached you. Cairn has answered each of them below. A wait or batch it kept reports to you as a notice when it finishes, so do not issue it again.";

pub(crate) const ORPHANED_PENDING_RESUME_NOTE: &str = "Cairn restarted before your queued turn started, so nothing from it ran. Continue from where you were.";

#[doc(hidden)]
pub fn restart_resume_note(owning_db: &Arc<LocalDb>, job_id: &str) -> Option<String> {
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

#[doc(hidden)]
pub fn restart_head_turn(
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

const RESTART_NOTE_REFUSED_LINKS: usize = 16;

#[doc(hidden)]
pub fn restart_note_turn_id(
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

#[doc(hidden)]
pub fn restart_resume_note_for_turn(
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
                Some(calls) => format!("{HOST_RESTART_RESUME_NOTE}\n\n{}", calls.text()),
                None => HOST_RESTART_RESUME_NOTE.to_string(),
            })
        }
        Ok(Some((reason, _, _, _))) if reason == host_restart || reason == orphaned => {
            Some(ORPHANED_PENDING_RESUME_NOTE.to_string())
        }
        Ok(Some((reason, true, turn_id, Some(run_id)))) => {
            use crate::orchestrator::lifecycle::{
                LostCalls, PROCESS_LOST_REASON, TURN_ENDED_REASON,
                USER_STOP_AFTER_WRITE_EFFECT_REASON, USER_STOP_REASON,
            };
            let reasons: &'static [&'static str] = if reason == "user_stop" {
                &[PROCESS_LOST_REASON]
            } else {
                &[
                    PROCESS_LOST_REASON,
                    USER_STOP_REASON,
                    USER_STOP_AFTER_WRITE_EFFECT_REASON,
                ]
            };
            let mut unreadable = None;
            for (reasons, lead) in [
                (reasons, PROCESS_LOST_RESUME_NOTE),
                (&[TURN_ENDED_REASON], TURN_ENDED_RESUME_NOTE),
            ] {
                match calls_note(run_id.clone(), turn_id.clone(), reasons) {
                    Some(LostCalls::Listed(calls)) => return Some(format!("{lead}\n\n{calls}")),
                    Some(LostCalls::Unreadable) => {
                        unreadable = Some(LostCalls::Unreadable.text().to_string());
                    }
                    None => {}
                }
            }
            unreadable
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

pub struct ResumeTrigger {
    pub message: ResumeMessage<'static>,
    pub synthetic: bool,
}

struct OpeningPushes {
    pushes: Vec<crate::orchestrator::attention_push::Push>,
    prompt: Option<String>,
    items: Vec<cairn_attention::delivery::RenderedPush>,
}

impl OpeningPushes {
    fn drain(orch: &Orchestrator, db: &Arc<LocalDb>, job_id: &str) -> Result<Self, String> {
        let db = db.clone();
        let (pushes, prompt, items) =
            cairn_core_base::storage::run_db_blocking(move || async move {
                drain_resume_pushes(orch, &db, job_id).await
            })?;
        Ok(Self {
            pushes,
            prompt,
            items,
        })
    }

    fn store(
        &self,
        orch: &Orchestrator,
        db: &Arc<LocalDb>,
        turn: &OpeningTurn<'_>,
    ) -> Result<(), String> {
        use crate::orchestrator::attention_push;
        if self.pushes.is_empty() {
            return Ok(());
        }
        let resolved = self.prompt.as_deref().unwrap_or_default();
        let content = cairn_core_base::storage::run_db_blocking({
            let (db, pushes, resolved) = (db.clone(), self.pushes.clone(), resolved.to_string());
            move || async move {
                attention_push::push_event_content_json_with_resolutions(&db, &pushes, &resolved)
                    .await
                    .map_err(|error| error.to_string())
            }
        })
        .unwrap_or_else(|error| {
            log::warn!("Failed to resolve opening push receipts: {error}");
            attention_push::push_event_content_json(&self.pushes, resolved)
        });
        let receipts: Vec<attention_push::PushReceipt> =
            self.pushes.iter().map(Into::into).collect();
        snapshots::store_attention_push_event(
            orch,
            turn.run_id,
            turn.session_id,
            snapshots::AttentionDelivery {
                content: &content,
                items: &crate::messages::transcript::push_delivery_items(&self.pushes, &self.items),
            },
            &receipts,
            turn.now,
            Some(turn.turn_id),
        )
        .map(|_| ())
    }
}

fn cut_to_turn_ceiling(spoken: &mut SpokenPrompt, db: &Arc<LocalDb>, run_id: &str, turn_id: &str) {
    spoken.cut_to(cairn_common::delivery::TURN_INPUT_BYTE_CEILING, |text| {
        cairn_core_base::storage::run_db_blocking(|| async {
            Ok::<_, String>(
                crate::messages::transcript::address_of_turn_text(db, run_id, turn_id, text).await,
            )
        })
        .ok()
        .flatten()
        .unwrap_or_else(|| cairn_common::delivery::TRANSCRIPT_ADDRESS.to_string())
    });
}

fn open_launch_on_pending_pushes(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job_id: &str,
    turn: &OpeningTurn<'_>,
    prompt: String,
    prompt_is_operator: bool,
) -> Result<(String, bool), String> {
    let opening = match OpeningPushes::drain(orch, db, job_id) {
        Ok(opening) if !opening.pushes.is_empty() => opening,
        Ok(_) => return Ok((prompt, prompt_is_operator)),
        Err(error) => {
            log::warn!(
                "job {job_id} launches without its pending notes, which stay pending: {error}"
            );
            return Ok((prompt, prompt_is_operator));
        }
    };
    opening.store(orch, db, turn)?;
    let mut notes = SpokenPrompt::default();
    speak_pushes(&mut notes, &opening.pushes, &opening.items);
    cut_to_turn_ceiling(&mut notes, db, turn.run_id, turn.turn_id);
    let mut spoken = SpokenPrompt::default();
    if prompt_is_operator {
        spoken.operator(&prompt);
    } else {
        spoken.relayed(&prompt);
    }
    spoken.append(notes);
    let (prompt, author) = spoken.render();
    Ok((
        prompt,
        author == cairn_models::interface::session::InputAuthor::Operator,
    ))
}

fn speak_pushes(
    spoken: &mut SpokenPrompt,
    pushes: &[crate::orchestrator::attention_push::Push],
    items: &[cairn_attention::delivery::RenderedPush],
) {
    for (push, item) in pushes.iter().zip(items) {
        let operator = crate::orchestrator::attention_push::operator_message_id_from_key(&push.key);
        match item
            .operator_content()
            .filter(|(id, _)| Some(*id) == operator)
        {
            Some((_, words)) => spoken.operator_within(item.content(), words),
            None => spoken.relayed(item.content()),
        }
    }
}

fn store_resume_part(
    orch: &Orchestrator,
    (run_id, session_id, turn_id): (&str, &str, &str),
    part: &super::speech::SpokenPart<'_>,
    synthetic: bool,
    context: Option<&ResumeContext>,
    now: i32,
) -> Result<(), String> {
    let turn_id = Some(turn_id);
    let text = part.text.as_ref();
    if synthetic {
        return store_continuation_event_with_turn(orch, run_id, session_id, text, now, turn_id);
    }
    if let Some(uri) = context.and_then(|context| context.reporter_uri.as_deref()) {
        return snapshots::store_reporter_event_with_turn(
            orch, run_id, session_id, text, now, turn_id, uri,
        );
    }
    let carried = context.and_then(|context| context.carried_thread_message_id.as_deref());
    match (part.speaker, carried) {
        (Speaker::Operator, Some(message_id)) => snapshots::store_thread_input_event_with_turn(
            orch, run_id, session_id, text, now, turn_id, message_id,
        ),
        (Speaker::Operator, None) => {
            store_user_event_with_turn(orch, run_id, session_id, text, now, turn_id)
        }
        (speaker, carried) => snapshots::store_relayed_event_with_turn(
            orch, run_id, session_id, text, now, turn_id, speaker, carried,
        ),
    }
}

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

// WHY: a refused delivery is written to the transcript when a person or a message was waiting on
// it, whoever wrote the words; the turn's author says nothing about that.
fn reports_delivery_refusal(
    origin: cairn_core_base::storage::LaunchOrigin,
    message: Option<&ResumeMessage<'_>>,
) -> bool {
    origin == cairn_core_base::storage::LaunchOrigin::Operator
        || message.is_some_and(|message| !message.is_blank())
}

#[doc(hidden)]
pub fn prepared_launch_reports_refusal(
    origin: cairn_core_base::storage::LaunchOrigin,
    resume_json: Option<&str>,
) -> bool {
    let Some(json) = resume_json else {
        return true;
    };
    let message = serde_json::from_str::<HeldContinuation>(json)
        .ok()
        .and_then(|held| held.resume_message());
    reports_delivery_refusal(origin, message.as_ref())
}

#[doc(hidden)]
pub fn prepared_launch_author(
    initial_input_is_operator: bool,
    resume_json: Option<&str>,
) -> cairn_models::interface::session::InputAuthor {
    use cairn_models::interface::session::InputAuthor;
    let Some(json) = resume_json else {
        return if initial_input_is_operator {
            InputAuthor::Operator
        } else {
            InputAuthor::Cairn
        };
    };
    match serde_json::from_str::<HeldContinuation>(json) {
        Ok(held) if held.opens_as_operator => InputAuthor::Operator,
        _ => InputAuthor::Cairn,
    }
}

#[doc(hidden)]
pub fn authored_resume_text(
    queued: &[crate::messages::queued::QueuedMessage],
    trigger: &ResumeTrigger,
) -> String {
    let cites = trigger.message.cites();
    queued
        .iter()
        .filter(|queued| queued.speaks_for_operator())
        .map(|queued| queued.content.as_str())
        .chain((!cites.is_empty()).then_some(cites.as_str()))
        .collect::<Vec<_>>()
        .join("\n\n")
}

pub fn resolve_resume_trigger(
    message: Option<&ResumeMessage<'_>>,
    has_queued: bool,
    has_pushes: bool,
) -> ResumeTrigger {
    match message.filter(|message| !message.is_blank()) {
        Some(message) => ResumeTrigger {
            message: message.clone().into_owned(),
            synthetic: false,
        },
        None if has_queued || has_pushes => ResumeTrigger {
            message: ResumeMessage::cairn(""),
            synthetic: false,
        },
        None => ResumeTrigger {
            message: ResumeMessage::cairn(SYNTHETIC_CONTINUATION_PROMPT),
            synthetic: true,
        },
    }
}

pub const SYNTHETIC_CONTINUATION_PROMPT: &str = "Automatic resume: Cairn restarted this turn after the previous one ended without completing. No message accompanies it — nobody asked you to continue, and there is no new instruction here. Pick your own work back up from where it stopped; if it was already finished, close the turn with a short status rather than starting something new.";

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

pub const THREAD_SEED_HEADER: &str = "This thread's session was rebuilt so it stays cheap to run indefinitely. Below: your intent and journal, the tenets you proposed, a table of contents for history that has been compacted away, and the most recent turns verbatim. Every compacted chapter names what it was and where to read it in full — read one only when it bears on what you are doing now, because re-reading costs more than it saves unless the range is genuinely load-bearing. Re-read any file whose content still matters. Keep `cairn:~/db/intent/1` current and journal what you decide, learn and watch in `cairn:~/db/journal`: they are the only things here that cannot be rebuilt from the transcript.";

const RESEED_SEED_HEADER: &str = "Your underlying agent session was rebuilt, so your prior context is reconstructed below rather than carried whole: pointers to your working documents, a table of contents of earlier turns with the address that reads each in full, and your most recent turns verbatim (tool-result bodies elided). Re-read your working documents (todos/plan/board) for the current plan state before acting, re-read any file whose content still matters, and read an earlier range only when it bears on what you are doing now.";

pub(super) fn verbatim_prefix_bytes(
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

#[derive(Debug, Clone, Copy, PartialEq)]
#[doc(hidden)]
pub enum RebuildCause {
    Idle {
        idle_secs: Option<i64>,
        horizon_secs: Option<i64>,
        prefix_bytes: i64,
    },
    AccountChanged {
        prefix_bytes: i64,
    },
    Window {
        used: i64,
        window: i64,
        threshold: f64,
    },
    HandoffReady {
        used: i64,
        window: i64,
    },
    PromptChanged,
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

#[doc(hidden)]
pub fn rebuild_cause_line(cause: RebuildCause, seed: &str, verbatim: &VerbatimTurns) -> String {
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
            approx_tokens(cairn_core_base::resource_support::values::seed_tokens(seed) as i64),
        ),
        RebuildCause::HandoffReady { used, window } => format!(
            "the last request filled {}% of the {}-token context window and a handoff was ready, \
             so the {}-token conversation was replaced by this seed of about {} tokens",
            used * 100 / window.max(1),
            approx_tokens(window),
            approx_tokens(used),
            approx_tokens(cairn_core_base::resource_support::values::seed_tokens(seed) as i64),
        ),
        RebuildCause::PromptChanged => {
            "your instructions changed after this conversation opened, and Antigravity keeps the \
             instructions a conversation opened with, so resuming would have run on the old ones; \
             your system prompt is now current"
                .to_string()
        }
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

pub fn build_reseed_seed_content(composed: &str, cause_line: Option<&str>) -> String {
    match cause_line {
        Some(line) => format!("{RESEED_SEED_HEADER}\n\n{line}\n\n{composed}"),
        None => format!("{RESEED_SEED_HEADER}\n\n{composed}"),
    }
}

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
    if let Some(seconds) = idle_secs.filter(|seconds| *seconds >= 60) {
        framed.push_str(&format!(
            "Your last turn ended {} ago; everything below was written before that.\n\n",
            crate::clock::format_elapsed(seconds)
        ));
    }
    framed.push_str(composed);
    framed
}

pub fn apply_reseed_seed(prompt: String, reseed: Option<&ReseedOutcome>) -> String {
    match reseed {
        Some(outcome) => format!("{}\n\n{}", outcome.seed_content, prompt),
        None => prompt,
    }
}

pub struct ReseedOutcome {
    pub new_session_id: String,
    pub seed_content: String,
    pub handoff: Option<String>,
}

#[derive(Debug, Clone, Copy)]
struct ContinuationReadings {
    occupancy: Option<(i64, i64)>,
    idle_secs: Option<i64>,
    prefix_cache: PrefixCacheState,
    cold_cause: Option<ColdCause>,
}

pub enum ReseedDecision {
    Rebuilt(ReseedOutcome, Option<CacheDecision>),
    PromptRefreshed(ReseedOutcome),
    NativeResume(Option<CacheDecision>),
}

#[doc(hidden)]
pub fn launch_account_for_continuation(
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

    if thread_compaction_capability(owning_db, &job.id).is_enabled() {
        if let Some(outcome) =
            attempt_agy_prompt_refresh(orch, owning_db, job, session, readings, target_backend)
        {
            return ReseedDecision::PromptRefreshed(outcome);
        }
        return attempt_thread_compaction(orch, owning_db, job, session, readings, target_backend);
    }

    let threshold = orch.get_settings().thread_compact_threshold;
    let step = reseed_step(occupancy, threshold, prefix_cache);
    let cuts_over_early = step == ReseedStep::Resume
        && super::rollover::cutover_ready(owning_db, &job.id, &session.id);
    match step {
        ReseedStep::Resume if !cuts_over_early => return ReseedDecision::NativeResume(None),
        ReseedStep::PriceColdRebuild => {}
        ReseedStep::Resume | ReseedStep::RebuildForWindow => {
            let (used, window) = occupancy.unwrap_or_default();
            let cause = if cuts_over_early {
                RebuildCause::HandoffReady { used, window }
            } else {
                RebuildCause::Window {
                    used,
                    window,
                    threshold,
                }
            };
            let composed = match compose_forced_reseed(orch, owning_db, job, session) {
                Ok(composed) => composed.with_cause(cause),
                Err(error) => {
                    log::warn!(
                        "Window-pressure seed composition failed for job {}; resuming natively: {error}",
                        &job.id[..job.id.len().min(8)]
                    );
                    return ReseedDecision::NativeResume(None);
                }
            };

            let seed_tokens =
                cairn_core_base::resource_support::values::seed_tokens(composed.framed()) as i64;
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
            return ReseedDecision::Rebuilt(outcome, None);
        }
    }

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
    let composed = match compose_forced_reseed(orch, owning_db, job, session) {
        Ok(composed) => composed.with_cause(cause),
        Err(error) => {
            log::warn!(
                "Cold-cache seed composition failed for job {}; resuming natively: {error}",
                &job.id[..job.id.len().min(8)]
            );
            return ReseedDecision::NativeResume(None);
        }
    };
    let seed_bytes = composed.framed().len() as i64;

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
        composed.framed().to_string(),
        composed.handoff(),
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

fn attempt_agy_prompt_refresh(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    readings: ContinuationReadings,
    target_backend: Option<&str>,
) -> Option<ReseedOutcome> {
    if job.parent_job_id.is_some()
        || ResumeBackend::from_key(&session.backend) != ResumeBackend::Agy
        || readings.prefix_cache != PrefixCacheState::Cold
        || window_pressure_reached(
            readings.occupancy,
            orch.get_settings().thread_compact_threshold,
        )
    {
        return None;
    }
    let short = &job.id[..job.id.len().min(8)];
    match stable_prompt_changed(orch, owning_db, job, session) {
        Ok(true) => {}
        Ok(false) => return None,
        Err(error) => {
            log::warn!(
                "Could not compare the system prompt of thread {short} with its opening one; \
                 continuing without a prompt refresh: {error}"
            );
            return None;
        }
    }
    let rebuilt = compose_forced_reseed(orch, owning_db, job, session)
        .map_err(String::from)
        .and_then(|composed| {
            apply_composed_reseed(
                orch,
                owning_db,
                job,
                session,
                composed.with_cause(RebuildCause::PromptChanged),
                Rotation {
                    reason: RotationReason::Reseed,
                    target_backend,
                    boundary: None,
                },
            )
        });
    match rebuilt {
        Ok(outcome) => {
            log::info!(
                "System prompt changed for cold agy thread {short}: rotated session {} -> {}",
                &session.id[..session.id.len().min(8)],
                &outcome.new_session_id[..outcome.new_session_id.len().min(8)],
            );
            Some(outcome)
        }
        Err(error) => {
            log::warn!("Prompt refresh failed for agy thread {short}: {error}");
            None
        }
    }
}

fn stable_prompt_changed(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
) -> Result<bool, String> {
    let Some(recorded) = opening_prompt_event(owning_db, &session.id)? else {
        return Ok(false);
    };
    let opening = crate::orchestrator::session::recorded_prompt_segments(&recorded)
        .ok_or("the opening prompt is not recorded exactly")?;
    Ok(current_thread_prompt(orch, owning_db, job, session)?.stable_part_differs(&opening))
}

fn current_thread_prompt(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
) -> Result<crate::orchestrator::session::CurrentPrompt, String> {
    let run_id =
        latest_run_for_session(owning_db, &session.id).ok_or("the session has no recorded run")?;
    let mut job = job.clone();
    let agent_config = super::config_loading::load_launch_agent_config(orch, &mut job)?;
    let output_schema = run_db(find_job_downstream_artifact_schema(
        owning_db.clone(),
        job.clone(),
    ))?;
    crate::orchestrator::session::current_prompt(
        orch,
        &run_id,
        agent_config.as_ref(),
        output_schema.as_ref(),
        job.execution_id.as_deref(),
    )
}

// WHY: `sequence` restarts with every run, so only creation order finds the first prompt.
fn opening_prompt_event(
    owning_db: &Arc<LocalDb>,
    session_id: &str,
) -> Result<Option<String>, String> {
    let db = owning_db.clone();
    let session_id = session_id.to_string();
    run_db(async move {
        db.query_opt_text(
            "SELECT data FROM events
              WHERE session_id = ?1 AND event_type = 'system:prompt'
              ORDER BY created_at, rowid LIMIT 1",
            (session_id,),
        )
        .await
        .map_err(|error| error.to_string())
    })
}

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

enum ComposedReseed {
    Thread {
        seed: Box<cairn_core_base::resource_support::values::ThreadSeed>,
        idle_secs: Option<i64>,
        framed: String,
    },
    Node {
        seed: cairn_core_base::resource_support::values::NodeSeed,
        framed: String,
    },
}

impl ComposedReseed {
    fn framed(&self) -> &str {
        match self {
            ComposedReseed::Thread { framed, .. } | ComposedReseed::Node { framed, .. } => framed,
        }
    }

    fn handoff(&self) -> Option<String> {
        match self {
            ComposedReseed::Thread { .. } => None,
            ComposedReseed::Node { seed, .. } => seed.handoff.clone(),
        }
    }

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

#[doc(hidden)]
pub enum ComposeRefusal {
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

#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForkSource {
    Present,
    Missing,
    AccountChanged,
}

#[doc(hidden)]
pub fn fork_source_state(
    orch: &Orchestrator,
    db: &Arc<LocalDb>,
    job: &DbJob,
    parent: &Session,
    source_backend_id: &str,
) -> ForkSource {
    if parent.backend == crate::backends::agy::AGY_BACKEND_KEY {
        use crate::orchestrator::session::{agy_residence, AgyConversation, AgyResidence};
        let lives_here = run_db_borrowed(crate::backends::agy::agy_conversation_is_here(
            orch,
            db,
            &parent.id,
            Some(source_backend_id),
            parent.account_id.as_deref(),
        ))
        .unwrap_or(false);
        let residence = agy_residence(
            orch,
            &job.id,
            Some(&job.project_id),
            job.model.as_deref(),
            AgyConversation {
                account: parent.account_id.as_deref(),
                refused: false,
                lives_here,
            },
            chrono::Utc::now().timestamp(),
        )
        .unwrap_or_else(|error| {
            log::warn!(
                "Could not place Antigravity session {} before forking it: {error}",
                parent.id
            );
            AgyResidence::Wait
        });
        return match residence {
            _ if !lives_here => ForkSource::Missing,
            AgyResidence::Resume => ForkSource::Present,
            AgyResidence::Wait | AgyResidence::Replace(_) => ForkSource::AccountChanged,
        };
    }
    if parent.backend != crate::backends::CLAUDE_FAMILY_BACKEND {
        return ForkSource::Present;
    }
    let stores = cairn_common::claude_stores::claude_transcript_stores(
        orch.credential_store_handle().config_dir(),
    );
    if crate::backends::claude_transcript::transcript_present(&stores, source_backend_id) {
        ForkSource::Present
    } else {
        ForkSource::Missing
    }
}

fn warn_fork_source_unusable(parent: &Session, successor_id: &str) {
    log::warn!(
        "The {} conversation of session {} cannot be forked here; reseeding {successor_id} from its digest instead",
        parent.backend,
        parent.id
    );
}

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
            handoff: composed.handoff(),
        })),
        Err(ComposeRefusal::NoTranscript) => Ok(None),
        Err(refusal) => Err(refusal.into()),
    }
}

#[doc(hidden)]
pub fn closed_work_boundary(
    backend: String,
    outcome: &ReseedOutcome,
    source: ForkSource,
) -> SessionBoundary {
    let boundary = SessionBoundary::digest_reseed(backend, outcome.seed_content.len());
    match source {
        ForkSource::Present => boundary,
        ForkSource::Missing => boundary.with_reason(TRANSCRIPT_MISSING_BOUNDARY_REASON),
        ForkSource::AccountChanged => boundary.with_reason(AGY_ACCOUNT_CHANGED_BOUNDARY_REASON),
    }
}

#[doc(hidden)]
#[derive(Clone, Copy)]
pub struct OpeningTurn<'a> {
    pub run_id: &'a str,
    pub session_id: &'a str,
    pub turn_id: &'a str,
    pub now: i32,
}

fn record_reseed_markers(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    opening: OpeningTurn<'_>,
    boundary: Option<&SessionBoundary>,
    outcome: &mut Option<ReseedOutcome>,
) -> Result<(), String> {
    if let Some(boundary) = boundary {
        crate::messages::transcript::insert_session_boundary_sync(
            orch,
            opening.run_id,
            Some(opening.session_id),
            Some(opening.turn_id),
            opening.now,
            boundary.raw(),
        )?;
    }
    if let Some(seed) = outcome.take() {
        *outcome = store_seed(orch, owning_db, job, opening, seed)?;
    }
    Ok(())
}

const SEED_ATTEMPTS: usize = 3;

// WHY: the session was already replaced, and a launch refused here can retry with no seed at all,
// so a handoff withdrawn since the seed was composed is dropped and the seed composed again.
#[doc(hidden)]
pub fn store_seed(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    opening: OpeningTurn<'_>,
    seed: ReseedOutcome,
) -> Result<Option<ReseedOutcome>, String> {
    let mut composed = Some(seed);
    for _ in 0..SEED_ATTEMPTS {
        let Some(seed) = composed else {
            return Ok(None);
        };
        if store_seed_event_with_turn(
            orch,
            opening.run_id,
            opening.session_id,
            &seed.seed_content,
            seed.handoff.as_deref(),
            opening.now,
            Some(opening.turn_id),
        )? {
            return Ok(Some(seed));
        }
        log::warn!(
            "The handoff chosen for session {} was withdrawn; composing its seed again",
            opening.session_id
        );
        let predecessor = run_db({
            let (db, session_id) = (owning_db.clone(), opening.session_id.to_string());
            async move {
                let session = crate::sessions::queries::get(&db, &session_id).await?;
                let predecessor = session
                    .parent_session_id
                    .ok_or("a reseeded session has no predecessor")?;
                crate::sessions::queries::get(&db, &predecessor).await
            }
        })?;
        composed = compose_successor_seed(orch, owning_db, job, &predecessor, opening.session_id)?;
    }
    Err(format!(
        "the seed of session {} was withdrawn {SEED_ATTEMPTS} times while being stored",
        opening.session_id
    ))
}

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
    let source = fork_source_state(orch, owning_db, job, &parent, source_backend_id);
    if source == ForkSource::Present {
        return Ok((session_start, None, None));
    }
    warn_fork_source_unusable(&parent, &session.id);
    let outcome = compose_successor_seed(orch, owning_db, job, &parent, &session.id)?;
    let boundary = outcome
        .as_ref()
        .map(|outcome| closed_work_boundary(session.backend.clone(), outcome, source));
    Ok((
        crate::backends::SessionStart::New {
            session_id: session.id,
        },
        boundary,
        outcome,
    ))
}

fn compose_forced_reseed(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
) -> Result<ComposedReseed, ComposeRefusal> {
    if job.parent_job_id.is_none() && thread_compaction_capability(owning_db, &job.id).is_enabled()
    {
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

    let budget = seed_policy_for_job(orch, owning_db, job).budget_tokens;
    let composed = {
        let db = owning_db.clone();
        let (job, source) = (job.clone(), session.id.clone());
        let resources = orch.resources().clone();
        run_db(async move {
            resources
                .compose_node_seed(&db, &job, &source, budget)
                .await
        })
        .map_err(ComposeRefusal::Failed)?
    };
    let Some(seed) = composed.filter(|seed| !seed.content.trim().is_empty()) else {
        return Err(empty_digest_refusal(job_event_rows_exist(
            owning_db, &job.id,
        )));
    };
    Ok(ComposedReseed::Node {
        framed: build_reseed_seed_content(&seed.content, None),
        seed,
    })
}

#[doc(hidden)]
pub fn thread_seed_refusal(
    error: String,
    event_rows_exist: Result<bool, String>,
) -> ComposeRefusal {
    match event_rows_exist {
        Ok(false) => ComposeRefusal::NoTranscript,
        _ => ComposeRefusal::Failed(error),
    }
}

#[doc(hidden)]
pub fn empty_digest_refusal(event_rows_exist: Result<bool, String>) -> ComposeRefusal {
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

#[doc(hidden)]
pub fn job_event_rows_exist(owning_db: &Arc<LocalDb>, job_id: &str) -> Result<bool, String> {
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
    let composed = compose_forced_reseed(orch, owning_db, job, session)?;
    apply_composed_reseed(orch, owning_db, job, session, composed, rotation)
}

fn apply_composed_reseed(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    composed: ComposedReseed,
    rotation: Rotation<'_>,
) -> Result<ReseedOutcome, String> {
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
        ComposedReseed::Node { framed, seed } => rotate_with_seed(
            orch,
            owning_db,
            job,
            session,
            framed,
            seed.handoff,
            rotation,
        ),
    }
}

fn rotate_with_seed(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    seed_content: String,
    handoff: Option<String>,
    rotation: Rotation<'_>,
) -> Result<ReseedOutcome, String> {
    let new_session_id =
        rotate_job_onto_successor(orch, owning_db, job, session, rotation, seed_content.len())?;
    Ok(ReseedOutcome {
        new_session_id,
        seed_content,
        handoff,
    })
}

struct OptionallySeededRotation {
    new_session_id: String,
    seed: Option<ReseedOutcome>,
}

impl OptionallySeededRotation {
    fn seed_bytes(&self) -> usize {
        self.seed
            .as_ref()
            .map_or(0, |outcome| outcome.seed_content.len())
    }
}

fn rotate_seeding_any_transcript(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    rotation: Rotation<'_>,
) -> Result<OptionallySeededRotation, String> {
    match compose_forced_reseed(orch, owning_db, job, session) {
        Ok(composed) => {
            let outcome = apply_composed_reseed(orch, owning_db, job, session, composed, rotation)?;
            Ok(OptionallySeededRotation {
                new_session_id: outcome.new_session_id.clone(),
                seed: Some(outcome),
            })
        }
        Err(ComposeRefusal::NoTranscript) if session.backend_id.is_none() => {
            Ok(OptionallySeededRotation {
                new_session_id: rotate_job_onto_successor(
                    orch, owning_db, job, session, rotation, 0,
                )?,
                seed: None,
            })
        }
        Err(refusal) => Err(refusal.into()),
    }
}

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

#[doc(hidden)]
pub fn rotate_job_onto_successor(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    rotation: Rotation<'_>,
    seed_bytes: usize,
) -> Result<String, String> {
    rotate_job_onto_successor_adopting(orch, owning_db, job, session, rotation, seed_bytes, None)
}

fn rotate_job_onto_successor_adopting(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    rotation: Rotation<'_>,
    seed_bytes: usize,
    adopt_pending_turn: Option<&str>,
) -> Result<String, String> {
    rotate_job_onto_pinned_successor(
        orch,
        owning_db,
        job,
        session,
        rotation,
        seed_bytes,
        adopt_pending_turn,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
fn rotate_job_onto_pinned_successor(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
    session: &Session,
    rotation: Rotation<'_>,
    seed_bytes: usize,
    adopt_pending_turn: Option<&str>,
    successor_account: Option<String>,
) -> Result<String, String> {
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
    let commit =
        (boundary_commit.is_some() || adopt_pending_turn.is_some() || successor_account.is_some())
            .then(|| crate::sessions::queries::RotationCommit {
                model: None,
                successor_account,
                boundary: boundary_commit,
                adopt_pending_turn: adopt_pending_turn.map(str::to_string),
            });
    if let Some(old_run) = orch.process_state.find_process_by_session(&session.id) {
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

#[derive(Clone, Copy)]
#[doc(hidden)]
pub struct Rotation<'a> {
    pub reason: RotationReason,
    pub target_backend: Option<&'a str>,
    pub boundary: Option<&'a OperatorBoundary>,
}

pub fn thread_compaction_capability(owning_db: &Arc<LocalDb>, job_id: &str) -> ThreadCompaction {
    let db = owning_db.clone();
    let job_id = job_id.to_string();
    run_db(async move {
        Ok::<_, String>(crate::threads::compaction_capability_for_job(&db, &job_id).await)
    })
    .unwrap_or(ThreadCompaction::Disabled)
}

#[doc(hidden)]
pub fn warn_native_thread_compaction(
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

pub fn session_occupancy(orch: &Orchestrator, session_id: &str) -> Option<(i64, i64)> {
    let orch = orch.clone();
    let session_id = session_id.to_string();
    let state =
        run_db(async move { Ok::<_, String>(orch.get_context_token_state(&session_id).await) })
            .ok()
            .flatten()?;
    Some((state.used_tokens, state.context_window?))
}

// WHY: a thread seed is composed from a transcript, so a root thread that has never run would
// start with neither its carried-over digest nor its briefing.
fn root_opening(orch: &Orchestrator, owning_db: &Arc<LocalDb>, job: &DbJob) -> Option<String> {
    if job.thread_id.is_none() || job.parent_job_id.is_some() {
        return None;
    }
    let opening = node_selection::has_run_on_a_provider(owning_db, &job.id).and_then(|ran| {
        if ran {
            return Ok(None);
        }
        let (orch, db, job_id) = (orch.clone(), owning_db.clone(), job.id.clone());
        let now = orch.services.clock.now();
        run_db(async move {
            orch.resources()
                .compose_root_opening(&db, &job_id, now)
                .await
        })
    });
    opening.unwrap_or_else(|error| {
        log::warn!(
            "Thread job {} starts without its opening briefing: {error}",
            job.id
        );
        None
    })
}

fn compose_thread_seed_blocking(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
) -> Result<cairn_core_base::resource_support::values::ThreadSeed, String> {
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
            .compose_thread_seed_with_policy(&orch, &db, &job_id, now, policy, &observer)
            .await
    })
}

fn seed_policy_for_job(
    orch: &Orchestrator,
    owning_db: &Arc<LocalDb>,
    job: &DbJob,
) -> cairn_core_base::resource_support::values::SeedPolicy {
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
    cairn_core_base::resource_support::values::SeedPolicy {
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
            log::warn!(
                "Thread seed composition failed for job {}; resuming natively: {error}",
                &job.id[..job.id.len().min(8)]
            );
            return ReseedDecision::NativeResume(None);
        }
    };

    let uncaused = build_thread_seed_content(&seed.content, idle_secs, None);
    if seed.source_bytes == 0 {
        return ReseedDecision::NativeResume(if capacity {
            None
        } else {
            Some(CacheDecision::refused_nothing_to_fold(prefix_cache))
        });
    }

    let (trigger, rotation_reason, cache_decision, prefix_bytes, framed) = if capacity {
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

struct DecidedCompaction {
    seed: cairn_core_base::resource_support::values::ThreadSeed,
    framed: String,
    trigger: CompactionTrigger,
    occupancy: Option<(i64, i64)>,
    prefix_bytes: Option<i64>,
}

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
    let applied = cairn_core_base::threads::compaction::AppliedCompaction {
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
            cairn_core_base::threads::compaction::persist_generation(&db, &job_id, &applied, now)
                .await
                .map_err(|error| format!("Failed to persist a thread compaction: {error}"))
        }
    })?;
    for offset in 0..minted_count {
        orch.enqueue_thread_era_summary(&job.id, (first_minted_seq + offset as i64) as i32);
    }

    let outcome = rotate_with_seed(orch, owning_db, job, session, framed, None, rotation)?;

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReuseDecision {
    Reuse,
    Restart,
}

fn retire_process_before_resume(
    orch: &Orchestrator,
    job_id: &str,
    run_id: &str,
) -> Result<(), String> {
    if crate::orchestrator::lifecycle::release_and_stop_process(orch, run_id)
        || orch.process_state.has_process(run_id) == Some(false)
    {
        return Ok(());
    }
    Err(format!(
        "Resume deferred: run {run_id} for job {job_id} is still registered and could not be stopped"
    ))
}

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

pub fn ensure_reused_process_model(
    process_state: &crate::agent_process::process::AgentProcessState,
    run_id: &str,
    desired_model: Option<&str>,
) -> Result<ReuseDecision, String> {
    let Some(desired) = desired_model else {
        return Ok(ReuseDecision::Reuse);
    };

    if process_state.get_model(run_id).as_deref() == Some(desired) {
        return Ok(ReuseDecision::Reuse);
    }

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
        .provider_test_keys()
        .build()
    }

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
            .map_err(String::from)
        }
    }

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
                message.map(super::ResumeMessage::operator),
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

    pub fn stable_prompt_changed(
        orch: &Orchestrator,
        db: &Arc<cairn_core_base::storage::LocalDb>,
        job: &super::DbJob,
        session: &super::Session,
    ) -> Result<bool, String> {
        super::stable_prompt_changed(orch, db, job, session)
    }

    pub fn record_prompt(
        orch: &Orchestrator,
        db: &Arc<cairn_core_base::storage::LocalDb>,
        job: &super::DbJob,
        session: &super::Session,
        tail: &str,
    ) {
        let mut segments = super::current_thread_prompt(orch, db, job, session)
            .unwrap()
            .segments;
        segments.last_mut().unwrap().text = tail.to_string();
        crate::orchestrator::session::persist_system_prompt_event(
            orch,
            "r1",
            Some(&session.id),
            &session.backend,
            &segments,
        );
    }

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
            super::super::JobPreparation::Withdrawn { reason } => {
                panic!("expected a prepared launch; it was withdrawn: {reason}")
            }
            super::super::JobPreparation::HeldForReservation { reason } => {
                panic!("expected a prepared launch; it was held: {reason}")
            }
            super::super::JobPreparation::HeldForSeat => {
                panic!("expected a prepared launch; it waits for a seat")
            }
        }
    }
}
