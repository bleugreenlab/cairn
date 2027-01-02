use super::host::CodexRuntime;
use super::progress::{CodexTurnProgressWatchdog, CodexTurnWatchdogPhase};
use crate::agent_process::process::ProcessTurnOwner;
use crate::runs::watchdog_ledger::{
    renew_watchdog_retry, WatchdogRetryCategory, WatchdogRetryRenewal,
};
use cairn_db::storage::LocalDb;
use serde_json::Value;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

pub(super) const CODEX_TURN_NO_PROGRESS_TIMEOUT: Duration = Duration::from_secs(5 * 60);
pub(super) const CODEX_POST_TOOL_SILENCE_TIMEOUT: Duration = Duration::from_secs(120);
pub(super) const CODEX_TURN_WATCHDOG_POLL: Duration = Duration::from_secs(1);
pub(super) const CODEX_TURN_WATCHDOG_HEARTBEAT: Duration = Duration::from_secs(15);
const _: () = assert!(
    CODEX_POST_TOOL_SILENCE_TIMEOUT.as_secs() as i64
        >= crate::runs::watchdog_ledger::WATCHDOG_SHORTEST_PHASE_SECS
        && CODEX_TURN_NO_PROGRESS_TIMEOUT.as_secs() as i64
            >= crate::runs::watchdog_ledger::WATCHDOG_SHORTEST_PHASE_SECS
        && CODEX_TURN_WATCHDOG_POLL.as_secs() <= 1
);

pub(super) fn watchdog_db<T>(
    db: Arc<LocalDb>,
    operation: impl std::future::Future<Output = cairn_db::storage::DbResult<T>> + Send + 'static,
) -> Result<T, String>
where
    T: Send + 'static,
{
    let _ = db;
    cairn_db::storage::run_db_blocking(
        move || async move { operation.await.map_err(|e| e.to_string()) },
    )
}

pub(super) fn watchdog_lifecycle(
    db: Arc<LocalDb>,
    identity: crate::runs::watchdog_ledger::WatchdogIdentity,
    kind: crate::runs::watchdog_ledger::WatchdogLifecycleKind,
    phase: Option<CodexTurnWatchdogPhase>,
    reason: Option<String>,
    details: Option<Value>,
) -> Result<(), String> {
    let event = crate::runs::watchdog_ledger::NewWatchdogLifecycle {
        id: Uuid::new_v4().to_string(),
        identity,
        kind,
        phase: phase.map(Into::into),
        reason,
        details,
        successor_run_id: None,
        successor_turn_id: None,
        created_at: chrono::Utc::now().timestamp(),
    };
    watchdog_db(db.clone(), async move {
        crate::runs::watchdog_ledger::append_watchdog_lifecycle(&db, event).await
    })
}

fn disarm_codex_lease(
    db: &Arc<LocalDb>,
    identity: crate::runs::watchdog_ledger::WatchdogIdentity,
    reason: &str,
) {
    let now = chrono::Utc::now().timestamp();
    let id = identity.clone();
    let ledger = db.clone();
    let durable_reason = reason.to_string();
    match watchdog_db(ledger.clone(), async move {
        crate::runs::watchdog_ledger::disarm_watchdog(&ledger, &id, &durable_reason, now).await
    }) {
        Ok(true) => {
            if let Err(error) = watchdog_lifecycle(
                db.clone(),
                identity.clone(),
                crate::runs::watchdog_ledger::WatchdogLifecycleKind::Disarmed,
                None,
                Some(reason.to_string()),
                None,
            ) {
                log::error!(
                    "Failed to persist Codex watchdog disarm lifecycle for {:?}: {}",
                    identity,
                    error
                );
            }
        }
        Ok(false) => log::warn!(
            "Codex watchdog disarm ({reason}) found no live lease for {:?}; recovery or another disarm already holds it",
            identity
        ),
        Err(error) => log::error!(
            "Failed to durably disarm Codex watchdog for {:?}: {}",
            identity,
            error
        ),
    }
}

pub(super) struct CodexLeaseSettler {
    pub(super) state: Arc<Mutex<CodexTurnProgressWatchdog>>,
    pub(super) identity: Arc<Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>>,
    pub(super) db: Arc<LocalDb>,
}

impl CodexLeaseSettler {
    pub(super) fn install(
        &self,
        identity: crate::runs::watchdog_ledger::WatchdogIdentity,
        cairn_turn_id: Option<&str>,
    ) {
        let clock = self.state.lock();
        let provider_turn_id = identity.provider_turn_id.clone();
        let run_id = identity.run_id.clone();
        let Ok(mut guard) = clock else {
            log::error!("Codex watchdog state poisoned after durably arming run {run_id}");
            if let Ok(mut slot) = self.identity.lock() {
                *slot = Some(identity);
            }
            return;
        };
        if cairn_turn_id.is_some_and(|turn| guard.settled_cairn_turns.contains(turn)) {
            disarm_codex_lease(&self.db, identity, "turn_settled");
            return;
        }
        if let Ok(mut slot) = self.identity.lock() {
            *slot = Some(identity);
        }
        guard.start_turn(&provider_turn_id, Instant::now());
        guard.cairn_turn_id = cairn_turn_id.map(str::to_string);
    }
}

fn settle_witness(
    settler: &Arc<CodexLeaseSettler>,
) -> std::sync::Weak<dyn crate::agent_process::host_calls::TurnSettleWitness> {
    Arc::downgrade(settler) as _
}

impl crate::agent_process::host_calls::TurnSettleWitness for CodexLeaseSettler {
    fn turn_settled(&self, cairn_turn_id: &str, reason: &str) {
        let Ok(mut clock) = self.state.lock() else {
            return;
        };
        clock.settled_cairn_turns.insert(cairn_turn_id.to_string());
        if clock.cairn_turn_id.as_deref() != Some(cairn_turn_id) {
            return;
        }
        let settled = self.identity.lock().ok().and_then(|mut slot| {
            slot.as_ref()
                .is_some_and(|identity| {
                    clock.active_turn_id.as_deref() == Some(identity.provider_turn_id.as_str())
                })
                .then(|| slot.take())
                .flatten()
        });
        clock.clear_turn();
        if let Some(identity) = settled {
            disarm_codex_lease(&self.db, identity, reason);
        }
        drop(clock);
    }
}

pub(super) struct OwnedCodexWatchdog {
    pub(super) state: Arc<Mutex<CodexTurnProgressWatchdog>>,
    host_call_witness: std::sync::Weak<dyn crate::agent_process::host_calls::HostCallWitness>,
    settler: Arc<CodexLeaseSettler>,
    process_state: Arc<crate::agent_process::process::AgentProcessState>,
    pub(super) identity: Arc<Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>>,
    cancel: mpsc::Sender<()>,
    join: Option<thread::JoinHandle<()>>,
    pub(super) db: Arc<LocalDb>,
    run_id: String,
    session_id: Option<String>,
    runner_boot_id: String,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum WatchdogArmError {
    MissingSession,
    OwnershipConflict,
    Database(String),
}

impl std::fmt::Display for WatchdogArmError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingSession => write!(formatter, "the run has no session id"),
            Self::OwnershipConflict => {
                write!(formatter, "an active lease already owns this provider turn")
            }
            Self::Database(error) => {
                write!(formatter, "the watchdog database write failed: {error}")
            }
        }
    }
}

pub(super) fn checked_watchdog_arm(outcome: Result<bool, String>) -> Result<(), WatchdogArmError> {
    match outcome {
        Ok(true) => Ok(()),
        Ok(false) => Err(WatchdogArmError::OwnershipConflict),
        Err(error) => Err(WatchdogArmError::Database(error)),
    }
}

pub(super) fn required_watchdog_session(
    session_id: Option<String>,
) -> Result<String, WatchdogArmError> {
    session_id.ok_or(WatchdogArmError::MissingSession)
}

impl OwnedCodexWatchdog {
    pub fn spawn(
        host: &CodexRuntime,
        db: Arc<LocalDb>,
        run_id: &str,
        session_id: Option<String>,
    ) -> Self {
        let state = Arc::new(Mutex::new(CodexTurnProgressWatchdog::new(
            CODEX_TURN_NO_PROGRESS_TIMEOUT,
            CODEX_POST_TOOL_SILENCE_TIMEOUT,
        )));
        let host_call_witness: std::sync::Weak<
            dyn crate::agent_process::host_calls::HostCallWitness,
        > = Arc::downgrade(&state) as _;
        host.process_state
            .host_calls
            .register(run_id, host_call_witness.clone());
        let identity = Arc::new(Mutex::new(
            None::<crate::runs::watchdog_ledger::WatchdogIdentity>,
        ));
        let settler = Arc::new(CodexLeaseSettler {
            state: state.clone(),
            identity: identity.clone(),
            db: db.clone(),
        });
        host.process_state
            .turn_settles
            .register(run_id, settle_witness(&settler));
        let (cancel, cancelled) = mpsc::channel();
        let worker_state = state.clone();
        let worker_identity = identity.clone();
        let worker_db = db.clone();
        let worker_host = host.clone();
        let worker_run_id = run_id.to_string();
        let worker_name = format!("codex-turn-watchdog-{}", &run_id[..run_id.len().min(8)]);
        let join = thread::Builder::new().name(worker_name).spawn(move || {
            let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
                let mut worker = WatchdogWorker::default();
                loop {
                    match cancelled.recv_timeout(CODEX_TURN_WATCHDOG_POLL) {
                        Ok(()) | Err(RecvTimeoutError::Disconnected) => return true,
                        Err(RecvTimeoutError::Timeout) => {}
                    }
                    let tick = worker.tick(&worker_state, &worker_identity, &worker_db, |identity, now| {
                        if let Err(error) = worker_host.host.recover_watchdog(identity, now) {
                            log::error!("Codex watchdog recovery failed for {:?}: {}", identity, error);
                        }
                    });
                    if tick == WorkerTick::StatePoisoned {
                        log::error!("Codex watchdog state poisoned for run {}; worker exiting for durable reconciliation", worker_run_id);
                        return false;
                    }
                }
            }));
            if !matches!(outcome, Ok(true)) {
                let kind = if outcome.is_err() { crate::runs::watchdog_ledger::WatchdogLifecycleKind::WorkerPanicked } else { crate::runs::watchdog_ledger::WatchdogLifecycleKind::WorkerExitedUnexpectedly };
                if let Some(id) = worker_identity.lock().ok().and_then(|guard| guard.clone()) {
                    if let Err(error) = watchdog_lifecycle(worker_db.clone(), id.clone(), kind, None, Some("owned watchdog worker exited before disarm".into()), None) {
                        log::error!("Failed to diagnose Codex watchdog worker exit for {:?}: {}", id, error);
                    }
                }
            }
        }).expect("spawn owned Codex turn watchdog");
        Self {
            state,
            host_call_witness,
            settler,
            process_state: host.process_state.clone(),
            identity,
            cancel,
            join: Some(join),
            db,
            run_id: run_id.to_string(),
            session_id,
            runner_boot_id: host.boot_id.clone(),
        }
    }

    pub fn arm(&self, turn_id: &str, cairn_turn_id: Option<&str>) -> Result<(), WatchdogArmError> {
        let session_id = required_watchdog_session(self.session_id.clone())?;
        self.disarm("provider_turn_replaced");
        let identity = crate::runs::watchdog_ledger::WatchdogIdentity {
            run_id: self.run_id.clone(),
            session_id,
            provider_turn_id: turn_id.to_string(),
            generation: Uuid::new_v4().to_string(),
        };
        let now = chrono::Utc::now().timestamp();
        let lease = crate::runs::watchdog_ledger::NewWatchdogLease {
            identity: identity.clone(),
            runner_boot_id: self.runner_boot_id.clone(),
            phase: crate::runs::watchdog_ledger::WatchdogPhase::ProviderProgress,
            phase_deadline_at: now + CODEX_TURN_NO_PROGRESS_TIMEOUT.as_secs() as i64,
            now,
        };
        let arm_db = self.db.clone();
        checked_watchdog_arm(watchdog_db(arm_db.clone(), async move {
            crate::runs::watchdog_ledger::arm_watchdog(&arm_db, lease, Uuid::new_v4().to_string())
                .await
        }))?;
        self.settler.install(identity, cairn_turn_id);
        Ok(())
    }

    pub(super) fn announce_retry(
        &self,
        provider_turn_id: &str,
        owner: &ProcessTurnOwner,
        ingress_sequence: i64,
        category: WatchdogRetryCategory,
        received: (Instant, i64),
    ) -> Result<Option<(String, i64)>, String> {
        let mut state = self.state.lock().map_err(|e| e.to_string())?;
        if state.active_turn_id.as_deref() != Some(provider_turn_id)
            || owner.run_id() != self.run_id
            || owner.accounting_only()
            || !self.process_state.is_turn_owner_current(owner)
        {
            return Ok(None);
        }
        let Some(identity) = self
            .identity
            .lock()
            .map_err(|e| e.to_string())?
            .clone()
            .filter(|id| id.provider_turn_id == provider_turn_id)
        else {
            return Ok(None);
        };
        let (now, wall_now) = received;
        let episode = state.next_retry(now, wall_now);
        let phase = if state.outstanding_tool_ids.is_empty() {
            CodexTurnWatchdogPhase::ProviderProgress
        } else {
            CodexTurnWatchdogPhase::ToolOutstanding
        };
        let retry = WatchdogRetryRenewal {
            category,
            ingress_sequence,
            received_at: wall_now,
            deadline_at: episode.wall_deadline,
            cap_at: episode.wall_cap,
            phase: phase.into(),
        };
        let db = self.db.clone();
        let event_id = format!("codex-retry:{}:{ingress_sequence}", identity.generation);
        let cairn_turn_id = owner.turn_id().to_owned();
        if !watchdog_db(db.clone(), async move {
            renew_watchdog_retry(&db, &identity, &cairn_turn_id, retry).await
        })? {
            return Ok(None);
        }
        state.apply_retry(episode, phase, now);
        Ok(Some((event_id, retry.deadline_at)))
    }

    pub fn disarm_turn(&self, provider_turn_id: Option<&str>, reason: &str) {
        let identity = self.identity.lock().ok().and_then(|guard| guard.clone());
        if provider_turn_id.is_some_and(|turn_id| {
            identity.as_ref().map(|id| id.provider_turn_id.as_str()) != Some(turn_id)
        }) {
            return;
        }
        if let Some(identity) = identity {
            disarm_codex_lease(&self.db, identity, reason);
        }
        if let Ok(mut guard) = self.state.lock() {
            guard.clear_turn();
        }
        if let Ok(mut guard) = self.identity.lock() {
            *guard = None;
        }
    }

    pub fn disarm(&self, reason: &str) {
        self.disarm_turn(None, reason);
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum WorkerTick {
    Continue,
    StatePoisoned,
}

pub(super) struct WatchdogWorker {
    last_phase: Option<CodexTurnWatchdogPhase>,
    last_persisted_progress: u64,
    progress_writer: crate::runs::watchdog_ledger::WatchdogProgressWriter,
    last_heartbeat: Instant,
    expired_generation: Option<String>,
}

impl Default for WatchdogWorker {
    fn default() -> Self {
        Self {
            last_phase: None,
            last_persisted_progress: 0,
            progress_writer: Default::default(),
            last_heartbeat: Instant::now(),
            expired_generation: None,
        }
    }
}

impl WatchdogWorker {
    pub(super) fn tick(
        &mut self,
        state: &Mutex<CodexTurnProgressWatchdog>,
        identity: &Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>,
        db: &Arc<LocalDb>,
        recover: impl FnOnce(&crate::runs::watchdog_ledger::WatchdogIdentity, i64),
    ) -> WorkerTick {
        // WHY: recovery runs outside this lock because it may wait on the reader.
        let clock = state;
        let Ok(mut state) = clock.lock() else {
            return WorkerTick::StatePoisoned;
        };
        let now = Instant::now();
        let wall_now = chrono::Utc::now().timestamp();
        let phase = state.active_turn_id.as_ref().map(|_| state.phase);
        let deadline = state.deadline_at(now, wall_now);
        let progress = state.progress_sequence;
        let Some(current_identity) = identity.lock().ok().and_then(|guard| guard.clone()) else {
            return WorkerTick::Continue;
        };
        if self.expired_generation.as_deref() == Some(current_identity.generation.as_str()) {
            return WorkerTick::Continue;
        }
        if state.active_turn_id.as_deref() != Some(current_identity.provider_turn_id.as_str()) {
            return WorkerTick::Continue;
        }
        let refresh_ordinary = state.retry.is_none() && !state.retry_ended;
        if let (Some(phase), Some(deadline)) = (phase, deadline) {
            if state.retry.is_some() {
                if self.last_phase != Some(phase) || self.last_persisted_progress != progress {
                    let phase_db = db.clone();
                    let id = current_identity.clone();
                    if let Ok(true) = watchdog_db(phase_db.clone(), async move {
                        crate::runs::watchdog_ledger::update_watchdog_retry_phase(
                            &phase_db,
                            &id,
                            phase.into(),
                            deadline,
                        )
                        .await
                    }) {
                        self.last_phase = Some(phase);
                        self.last_persisted_progress = progress;
                    }
                }
            } else if state.retry_ended {
                let phase_db = db.clone();
                let id = current_identity.clone();
                match watchdog_db(phase_db.clone(), async move {
                    crate::runs::watchdog_ledger::end_watchdog_retry(
                        &phase_db,
                        &id,
                        phase.into(),
                        deadline,
                        wall_now,
                    )
                    .await
                }) {
                    Ok(true) => {
                        state.retry_ended = false;
                        self.last_persisted_progress = progress;
                        self.last_phase = Some(phase);
                    }
                    Ok(false) => return WorkerTick::Continue,
                    Err(error) => {
                        log::error!("Failed to persist end of Codex retry wait: {error}");
                        return WorkerTick::Continue;
                    }
                }
            }
        }
        drop(state);
        if let Some((phase, deadline)) = phase.zip(deadline).filter(|(phase, _)| {
            refresh_ordinary
                && (self.last_phase != Some(*phase) || self.last_persisted_progress != progress)
        }) {
            let id = current_identity.clone();
            let phase_db = db.clone();
            let refreshed = self.progress_writer.refresh(
                &current_identity,
                phase.into(),
                deadline,
                wall_now,
                || {
                    watchdog_db(phase_db.clone(), async move {
                        crate::runs::watchdog_ledger::refresh_watchdog_progress(
                            &phase_db,
                            &id,
                            phase.into(),
                            deadline,
                            wall_now,
                            wall_now,
                        )
                        .await
                    })
                },
            );
            match refreshed {
                None => {}
                Some(Ok(true)) => {
                    let phase_changed = self.last_phase.is_some() && self.last_phase != Some(phase);
                    self.last_persisted_progress = progress;
                    if phase_changed {
                        if let Err(error) = watchdog_lifecycle(
                            db.clone(),
                            current_identity.clone(),
                            crate::runs::watchdog_ledger::WatchdogLifecycleKind::PhaseTransition,
                            Some(phase),
                            None,
                            None,
                        ) {
                            log::error!(
                                "Failed to persist Codex watchdog phase lifecycle for {:?}: {}",
                                current_identity,
                                error
                            );
                        }
                    }
                }
                Some(Ok(false)) => {}
                Some(Err(error)) => log::error!(
                    "Failed to persist Codex watchdog phase for {:?}: {}",
                    current_identity,
                    error
                ),
            }
            self.last_phase = Some(phase);
        }
        if self.last_heartbeat.elapsed() >= CODEX_TURN_WATCHDOG_HEARTBEAT {
            let id = current_identity.clone();
            let heartbeat_db = db.clone();
            match watchdog_db(heartbeat_db.clone(), async move {
                crate::runs::watchdog_ledger::heartbeat_watchdog(&heartbeat_db, &id, wall_now).await
            }) {
                Ok(true) => {}
                Ok(false) => log::error!(
                    "Codex watchdog heartbeat lost active lease for {:?}",
                    current_identity
                ),
                Err(error) => log::error!(
                    "Failed to persist Codex watchdog heartbeat for {:?}: {}",
                    current_identity,
                    error
                ),
            }
            self.last_heartbeat = Instant::now();
        }
        let Ok(mut state) = clock.lock() else {
            return WorkerTick::StatePoisoned;
        };
        if state.progress_sequence != progress
            || state.active_turn_id.as_deref() != Some(current_identity.provider_turn_id.as_str())
            || !identity
                .lock()
                .ok()
                .is_some_and(|id| id.as_ref() == Some(&current_identity))
        {
            return WorkerTick::Continue;
        }
        let now = Instant::now();
        let wall_now = chrono::Utc::now().timestamp();
        if let Some(expiry) = state.expired(now) {
            let retry_deadline = state.retry.map(|retry| retry.wall_deadline);
            let id = current_identity.clone();
            let expiry_db = db.clone();
            match watchdog_db(expiry_db.clone(), async move {
                crate::runs::watchdog_ledger::expire_watchdog_at_deadline(
                    &expiry_db,
                    &id,
                    wall_now,
                    retry_deadline,
                )
                .await
            }) {
                Ok(true) => {
                    self.expired_generation = Some(current_identity.generation.clone());
                    drop(state);
                    if let Err(error) = watchdog_lifecycle(
                        db.clone(),
                        current_identity.clone(),
                        crate::runs::watchdog_ledger::WatchdogLifecycleKind::Expired,
                        Some(expiry.phase),
                        Some(if retry_deadline.is_some() {
                            "announced provider retry deadline elapsed".into()
                        } else {
                            format!("no provider progress for {:?}", expiry.elapsed)
                        }),
                        Some(expiry.details()),
                    ) {
                        log::error!(
                            "Failed to persist Codex watchdog expiry lifecycle for {:?}: {}",
                            current_identity,
                            error
                        );
                    }
                    recover(&current_identity, wall_now);
                }
                Ok(false) => {
                    self.expired_generation = Some(current_identity.generation.clone());
                    log::debug!(
                        "Codex watchdog expiry lost active lease for {:?}",
                        current_identity
                    );
                }
                Err(error) => {
                    state.fired = false;
                    log::error!(
                        "Failed to persist Codex watchdog expiry for {:?}: {}",
                        current_identity,
                        error
                    );
                }
            }
        }
        WorkerTick::Continue
    }
}

impl Drop for OwnedCodexWatchdog {
    fn drop(&mut self) {
        self.process_state
            .host_calls
            .unregister(&self.run_id, &self.host_call_witness);
        self.process_state
            .turn_settles
            .unregister(&self.run_id, &settle_witness(&self.settler));
        self.disarm("reader_shutdown");
        let _ = self.cancel.send(());
        if let Some(join) = self.join.take() {
            if join.join().is_err() {
                log::error!(
                    "Codex watchdog join observed a panic for run {}",
                    self.run_id
                );
            }
        }
    }
}
