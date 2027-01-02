use super::runtime::{ClaudeRuntime, CLAUDE_BACKEND_NAME};
use crate::agent_process::process::{AgentProcessState, RunOccupancy};
use crate::backends::run_state::run_backend_db;
use cairn_db::storage::LocalDb;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

pub(super) const CLAUDE_TURN_NO_PROGRESS_TIMEOUT: Duration = Duration::from_secs(5 * 60);
pub(super) const CLAUDE_TURN_WATCHDOG_POLL: Duration = Duration::from_secs(1);
pub(super) const CLAUDE_TURN_WATCHDOG_HEARTBEAT: Duration = Duration::from_secs(30);

pub(super) fn replace_claude_watchdog_lease(
    db: Arc<LocalDb>,
    slot: &Arc<Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>>,
    run_id: &str,
    session_id: &str,
    turn_id: &str,
    runner_boot_id: &str,
) -> Result<(), String> {
    let replacement =
        arm_claude_watchdog_lease(db.clone(), run_id, session_id, turn_id, runner_boot_id)?;
    let previous = slot
        .lock()
        .map_err(|_| "Claude watchdog identity lock was poisoned".to_string())?
        .replace(replacement);
    if let Some(previous) = previous {
        disarm_claude_watchdog_lease(db, &previous, "provider_turn_replaced");
    }

    Ok(())
}

pub(super) fn settle_claude_watchdog_turn(
    db: Arc<LocalDb>,
    progress_watchdog: &Arc<Mutex<ClaudeTurnProgressWatchdog>>,
    durable_watchdog: &Arc<Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>>,
    turn_id: &str,
    reason: &str,
) {
    let Ok(mut clock) = progress_watchdog.lock() else {
        return;
    };
    clock.settle(turn_id, Instant::now());
    let settled = durable_watchdog.lock().ok().and_then(|mut slot| {
        slot.as_ref()
            .is_some_and(|identity| identity.provider_turn_id == turn_id)
            .then(|| slot.take())
            .flatten()
    });
    if let Some(identity) = settled {
        disarm_claude_watchdog_lease(db, &identity, reason);
    }
    drop(clock);
}

pub(super) struct ClaudeLeaseSettler {
    pub(super) db: Arc<LocalDb>,
    pub(super) clock: Arc<Mutex<ClaudeTurnProgressWatchdog>>,
    pub(super) slot: Arc<Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>>,
}

impl crate::agent_process::host_calls::TurnSettleWitness for ClaudeLeaseSettler {
    fn turn_settled(&self, cairn_turn_id: &str, reason: &str) {
        settle_claude_watchdog_turn(
            self.db.clone(),
            &self.clock,
            &self.slot,
            cairn_turn_id,
            reason,
        );
    }
}

pub(super) struct ClaudeSettleRegistration {
    process_state: Arc<AgentProcessState>,
    run_id: String,
    settler: Arc<ClaudeLeaseSettler>,
}

impl ClaudeSettleRegistration {
    pub(super) fn register(
        process_state: Arc<AgentProcessState>,
        run_id: &str,
        settler: ClaudeLeaseSettler,
    ) -> Self {
        let settler = Arc::new(settler);
        process_state
            .turn_settles
            .register(run_id, Arc::downgrade(&settler) as _);
        Self {
            process_state,
            run_id: run_id.to_string(),
            settler,
        }
    }
}

impl Drop for ClaudeSettleRegistration {
    fn drop(&mut self) {
        let witness: std::sync::Weak<dyn crate::agent_process::host_calls::TurnSettleWitness> =
            Arc::downgrade(&self.settler) as _;
        self.process_state
            .turn_settles
            .unregister(&self.run_id, &witness);
    }
}

pub(super) struct ClaudeWatchdogProcess<'a> {
    pub run_id: &'a str,
    pub session_id: Option<&'a str>,
    pub boot_id: &'a str,
}

pub(crate) fn served_turn(occupancy: Option<&RunOccupancy>) -> Option<&str> {
    match occupancy {
        Some(RunOccupancy::ServingTurn(turn_id)) => Some(turn_id),
        _ => None,
    }
}

pub(crate) fn lease_misses_turn(
    slot: &Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>,
    turn_id: Option<&str>,
) -> bool {
    slot.lock()
        .map(|slot| slot.as_ref().map(|lease| lease.provider_turn_id.as_str()) != turn_id)
        .unwrap_or(true)
}

#[derive(Debug, PartialEq)]
pub(super) enum ClaudeWatchdogPoll {
    Quiet,
    Expired(crate::runs::watchdog_ledger::WatchdogIdentity),
    Unleased(String),
}

pub(super) fn poll_claude_watchdog(
    clock: &mut ClaudeTurnProgressWatchdog,
    occupancy: Option<&RunOccupancy>,
    now: Instant,
    db: &Arc<LocalDb>,
    slot: &Arc<Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>>,
    process: ClaudeWatchdogProcess<'_>,
) -> ClaudeWatchdogPoll {
    let released = clock.release_unserved(occupancy, now);
    clock.release_lease(released, slot, |identity, reason| {
        disarm_claude_watchdog_lease(db.clone(), identity, reason)
    });
    if released.is_some() {
        return ClaudeWatchdogPoll::Quiet;
    }
    let current_turn = served_turn(occupancy);
    let turn_changed = clock.observe_turn(current_turn, now);
    let durable_missing = lease_misses_turn(slot, current_turn);
    let settled = current_turn.is_some_and(|turn_id| clock.is_settled(turn_id));
    if (turn_changed || durable_missing) && !settled {
        if let (Some(session_id), Some(turn_id)) = (process.session_id, current_turn) {
            if let Err(error) = replace_claude_watchdog_lease(
                db.clone(),
                slot,
                process.run_id,
                session_id,
                turn_id,
                process.boot_id,
            ) {
                log::error!(
                    "Failed to durably arm Claude watchdog for run {}: {error}",
                    process.run_id
                );
            }
        }
    }
    let Some(turn_id) = clock.expired(now) else {
        return ClaudeWatchdogPoll::Quiet;
    };
    match slot.lock().ok().and_then(|slot| slot.clone()) {
        Some(identity) if identity.provider_turn_id == turn_id => {
            ClaudeWatchdogPoll::Expired(identity)
        }
        None => ClaudeWatchdogPoll::Unleased(turn_id),
        Some(other) => {
            log::error!(
                "Claude watchdog for run {} expired turn {turn_id} while the lease names turn {}; leaving it",
                process.run_id,
                other.provider_turn_id
            );
            ClaudeWatchdogPoll::Quiet
        }
    }
}

pub(super) fn expire_claude_watchdog_lease(
    db: Arc<LocalDb>,
    identity: &crate::runs::watchdog_ledger::WatchdogIdentity,
    now: i64,
) -> Result<bool, String> {
    let expired_identity = identity.clone();
    let expired_db = db.clone();
    let expired = run_backend_db(CLAUDE_BACKEND_NAME, async move {
        crate::runs::watchdog_ledger::expire_watchdog(&expired_db, &expired_identity, now)
            .await
            .map_err(|error| error.to_string())
    })?;
    if expired {
        record_claude_watchdog_lifecycle(
            db,
            identity,
            crate::runs::watchdog_ledger::WatchdogLifecycleKind::Expired,
            None,
            "no_provider_progress",
        );
    }
    Ok(expired)
}

pub(super) fn heartbeat_claude_watchdog_lease(
    db: Arc<LocalDb>,
    identity: &crate::runs::watchdog_ledger::WatchdogIdentity,
) {
    let identity = identity.clone();
    let now = chrono::Utc::now().timestamp();
    if let Err(error) = run_backend_db(CLAUDE_BACKEND_NAME, async move {
        crate::runs::watchdog_ledger::heartbeat_watchdog(&db, &identity, now)
            .await
            .map_err(|error| error.to_string())
    }) {
        log::error!("Failed to heartbeat durable Claude watchdog: {error}");
    }
}

pub fn disarm_claude_watchdog_lease(
    db: Arc<LocalDb>,
    identity: &crate::runs::watchdog_ledger::WatchdogIdentity,
    reason: &str,
) -> bool {
    let disarmed_identity = identity.clone();
    let durable_reason = reason.to_string();
    let now = chrono::Utc::now().timestamp();
    match run_backend_db(CLAUDE_BACKEND_NAME, {
        let db = db.clone();
        async move {
            crate::runs::watchdog_ledger::disarm_watchdog(
                &db,
                &disarmed_identity,
                &durable_reason,
                now,
            )
            .await
            .map_err(|error| error.to_string())
        }
    }) {
        Ok(true) => {
            record_claude_watchdog_lifecycle(
                db,
                identity,
                crate::runs::watchdog_ledger::WatchdogLifecycleKind::Disarmed,
                None,
                reason,
            );
            true
        }
        Ok(false) => true,
        Err(error) => {
            log::error!("Failed to durably disarm Claude watchdog: {error}");
            false
        }
    }
}

pub fn record_claude_watchdog_lifecycle(
    db: Arc<LocalDb>,
    identity: &crate::runs::watchdog_ledger::WatchdogIdentity,
    kind: crate::runs::watchdog_ledger::WatchdogLifecycleKind,
    phase: Option<crate::runs::watchdog_ledger::WatchdogPhase>,
    reason: &str,
) {
    let event = crate::runs::watchdog_ledger::NewWatchdogLifecycle {
        id: Uuid::new_v4().to_string(),
        identity: identity.clone(),
        kind,
        phase,
        reason: Some(reason.to_string()),
        details: Some(serde_json::json!({ "provider": "claude" })),
        successor_run_id: None,
        successor_turn_id: None,
        created_at: chrono::Utc::now().timestamp(),
    };
    if let Err(error) = run_backend_db(CLAUDE_BACKEND_NAME, async move {
        crate::runs::watchdog_ledger::append_watchdog_lifecycle(&db, event)
            .await
            .map_err(|error| error.to_string())
    }) {
        log::error!("Failed to persist Claude watchdog lifecycle: {error}");
    }
}

pub fn arm_claude_watchdog_lease(
    db: Arc<LocalDb>,
    run_id: &str,
    session_id: &str,
    turn_id: &str,
    runner_boot_id: &str,
) -> Result<crate::runs::watchdog_ledger::WatchdogIdentity, String> {
    use crate::runs::watchdog_ledger::{
        arm_watchdog, NewWatchdogLease, WatchdogIdentity, WatchdogPhase,
    };
    let identity = WatchdogIdentity {
        run_id: run_id.to_string(),
        session_id: session_id.to_string(),
        provider_turn_id: turn_id.to_string(),
        generation: Uuid::new_v4().to_string(),
    };
    let now = chrono::Utc::now().timestamp();
    let armed = identity.clone();
    let runner_boot_id = runner_boot_id.to_string();
    run_backend_db(CLAUDE_BACKEND_NAME, async move {
        arm_watchdog(
            &db,
            NewWatchdogLease {
                identity: armed,
                runner_boot_id,
                phase: WatchdogPhase::ProviderProgress,
                phase_deadline_at: now + CLAUDE_TURN_NO_PROGRESS_TIMEOUT.as_secs() as i64,
                now,
            },
            Uuid::new_v4().to_string(),
        )
        .await
        .map_err(|error| error.to_string())
    })?
    .then_some(identity)
    .ok_or_else(|| "Claude watchdog lease was not armed".to_string())
}

const _: () = assert!(
    CLAUDE_TURN_NO_PROGRESS_TIMEOUT.as_secs() as i64
        >= crate::runs::watchdog_ledger::WATCHDOG_SHORTEST_PHASE_SECS
);

pub fn update_claude_watchdog_lease(
    db: Arc<LocalDb>,
    identity: &crate::runs::watchdog_ledger::WatchdogIdentity,
    phase: crate::runs::watchdog_ledger::WatchdogPhase,
) {
    refresh_claude_watchdog_lease(db, &mut Default::default(), identity, phase);
}

pub(super) fn refresh_claude_watchdog_lease(
    db: Arc<LocalDb>,
    writer: &mut crate::runs::watchdog_ledger::WatchdogProgressWriter,
    identity: &crate::runs::watchdog_ledger::WatchdogIdentity,
    phase: crate::runs::watchdog_ledger::WatchdogPhase,
) {
    use crate::runs::watchdog_ledger::refresh_watchdog_progress;
    let now = chrono::Utc::now().timestamp();
    let deadline = now + CLAUDE_TURN_NO_PROGRESS_TIMEOUT.as_secs() as i64;
    let refreshed = writer.refresh(identity, phase, deadline, now, || {
        let identity = identity.clone();
        run_backend_db(CLAUDE_BACKEND_NAME, async move {
            refresh_watchdog_progress(&db, &identity, phase, deadline, now, now)
                .await
                .map_err(|error| error.to_string())
        })
    });
    if let Some(Err(error)) = refreshed {
        log::error!("Failed to update durable Claude watchdog lease: {error}");
    }
}

pub(super) fn claude_lease_phase_after_delta(
    phase: crate::runs::watchdog_ledger::WatchdogPhase,
) -> crate::runs::watchdog_ledger::WatchdogPhase {
    use crate::runs::watchdog_ledger::WatchdogPhase;
    match phase {
        WatchdogPhase::PostToolContinuation => WatchdogPhase::ProviderProgress,
        phase => phase,
    }
}

pub(super) fn claude_lease_phase_after_event(
    tools_pending: bool,
) -> crate::runs::watchdog_ledger::WatchdogPhase {
    use crate::runs::watchdog_ledger::WatchdogPhase;
    if tools_pending {
        WatchdogPhase::ToolOutstanding
    } else {
        WatchdogPhase::PostToolContinuation
    }
}

#[derive(Debug)]
pub(crate) struct ClaudeTurnProgressWatchdog {
    pub(super) active_turn_id: Option<String>,
    last_forward_progress_at: Instant,
    timeout: Duration,
    pub(super) pending_tool_count: usize,
    fired: bool,
    // WHY: the host's marker and a pre-settlement poll can both arrive after settlement.
    settled_turns: HashSet<String>,
    release_owed: Option<(String, &'static str)>,
}

impl ClaudeTurnProgressWatchdog {
    pub fn new(timeout: Duration) -> Self {
        Self {
            active_turn_id: None,
            last_forward_progress_at: Instant::now(),
            timeout,
            pending_tool_count: 0,
            fired: false,
            settled_turns: HashSet::new(),
            release_owed: None,
        }
    }

    pub fn settle(&mut self, turn_id: &str, now: Instant) {
        self.settled_turns.insert(turn_id.to_owned());
        if self.active_turn_id.as_deref() == Some(turn_id) {
            self.observe_turn(None, now);
        }
    }

    pub fn is_settled(&self, turn_id: &str) -> bool {
        self.settled_turns.contains(turn_id)
    }

    pub fn observe_turn(&mut self, turn_id: Option<&str>, now: Instant) -> bool {
        if turn_id.is_some_and(|id| self.is_settled(id)) {
            return false;
        }
        if self.active_turn_id.as_deref() != turn_id {
            self.active_turn_id = turn_id.map(str::to_owned);
            self.last_forward_progress_at = now;
            self.pending_tool_count = 0;
            self.fired = false;
            return true;
        }
        false
    }

    // WHY: a yielded turn can be served again under the same id, so it is held, never settled.
    pub fn release_unserved(
        &mut self,
        occupancy: Option<&RunOccupancy>,
        now: Instant,
    ) -> Option<&'static str> {
        match occupancy? {
            RunOccupancy::AwaitingHost { turn_id } => {
                self.observe_turn(Some(turn_id), now);
                self.record_forward_progress(now);
                self.fired = false;
                Some("turn_yielded")
            }
            RunOccupancy::Idle => {
                self.observe_turn(None, now);
                Some("turn_released")
            }
            RunOccupancy::Busy | RunOccupancy::ServingTurn(_) => None,
        }
    }

    // WHY: a disarm that failed to write leaves the row active, and an active row refuses the
    // next arm of the same turn, so the generation stays held and owed until it is closed.
    pub fn release_lease(
        &mut self,
        released: Option<&'static str>,
        slot: &Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>,
        disarm: impl FnOnce(&crate::runs::watchdog_ledger::WatchdogIdentity, &str) -> bool,
    ) {
        let held = slot.lock().ok().and_then(|slot| slot.clone());
        let owed = self.release_owed.take();
        let Some(held) = held else {
            return;
        };
        let Some(reason) = owed
            .filter(|(generation, _)| *generation == held.generation)
            .map(|(_, reason)| reason)
            .or(released)
        else {
            return;
        };
        if !disarm(&held, reason) {
            self.release_owed = Some((held.generation, reason));
            return;
        }
        if let Ok(mut slot) = slot.lock() {
            if slot.as_ref() == Some(&held) {
                *slot = None;
            }
        }
    }

    pub fn record_forward_progress(&mut self, now: Instant) {
        if self.active_turn_id.is_some() {
            self.last_forward_progress_at = now;
        }
    }

    pub fn set_pending_tool_count(&mut self, count: usize) {
        self.pending_tool_count = count;
    }

    pub fn expired(&mut self, now: Instant) -> Option<String> {
        if self.fired || self.pending_tool_count > 0 {
            return None;
        }
        let turn_id = self.active_turn_id.as_ref()?;
        if now.duration_since(self.last_forward_progress_at) < self.timeout {
            return None;
        }
        self.fired = true;
        Some(turn_id.clone())
    }
}

pub(super) fn spawn_claude_watchdog_worker(
    host: ClaudeRuntime,
    run_id: String,
    session_id: Option<String>,
    watchdog_run_db: Arc<LocalDb>,
    watchdog: Arc<Mutex<ClaudeTurnProgressWatchdog>>,
    durable_watchdog: Arc<Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>>,
    alive: Arc<AtomicBool>,
) {
    thread::spawn(move || {
        let mut last_durable_heartbeat = Instant::now();
        while alive.load(Ordering::Acquire) {
            thread::sleep(CLAUDE_TURN_WATCHDOG_POLL);
            if !alive.load(Ordering::Acquire) {
                break;
            }
            if last_durable_heartbeat.elapsed() >= CLAUDE_TURN_WATCHDOG_HEARTBEAT {
                if let Some(identity) = durable_watchdog.lock().ok().and_then(|guard| guard.clone())
                {
                    heartbeat_claude_watchdog_lease(watchdog_run_db.clone(), &identity);
                }
                last_durable_heartbeat = Instant::now();
            }
            let poll = watchdog.lock().ok().map(|mut guard| {
                // WHY: read under the clock lock so a stale idle cannot release the
                // lease the reader just armed for a successor.
                let occupancy = host.process_state.get_occupancy(&run_id);
                poll_claude_watchdog(
                    &mut guard,
                    occupancy.as_ref(),
                    Instant::now(),
                    &watchdog_run_db,
                    &durable_watchdog,
                    ClaudeWatchdogProcess {
                        run_id: &run_id,
                        session_id: session_id.as_deref(),
                        boot_id: &host.boot_id,
                    },
                )
            });
            let identity = match poll {
                None | Some(ClaudeWatchdogPoll::Quiet) => continue,
                Some(ClaudeWatchdogPoll::Unleased(turn_id)) => {
                    log::error!(
                        "Claude turn {turn_id} for run {} made no forward progress for {:?} and holds no durable watchdog lease",
                        &run_id[..run_id.len().min(8)],
                        CLAUDE_TURN_NO_PROGRESS_TIMEOUT
                    );
                    host.host.error("Cairn could not recover the silent Claude turn because its durable watchdog lease was unavailable.");
                    continue;
                }
                Some(ClaudeWatchdogPoll::Expired(identity)) => identity,
            };
            let turn_id = identity.provider_turn_id.clone();
            let wall_now = chrono::Utc::now().timestamp();
            match expire_claude_watchdog_lease(watchdog_run_db.clone(), &identity, wall_now) {
                Ok(true) => {
                    log::error!(
                        "Claude turn {turn_id} for run {} made no forward progress for {:?}; aborting silent provider process",
                        &run_id[..run_id.len().min(8)],
                        CLAUDE_TURN_NO_PROGRESS_TIMEOUT
                    );
                    host.host.error(&format!(
                        "Claude produced no provider progress for {} seconds after the turn started. Cairn detected the wedged process and is attempting recovery.",
                        CLAUDE_TURN_NO_PROGRESS_TIMEOUT.as_secs()
                    ));
                    if let Err(error) = host.host.recover_watchdog(&identity, wall_now) {
                        log::error!(
                            "Durable Claude watchdog recovery failed for turn {turn_id}: {error}"
                        );
                    }
                }
                Ok(false) => log::info!(
                    "Claude watchdog expiry for turn {turn_id} found its lease no longer live"
                ),
                Err(error) => log::error!(
                    "Failed to persist Claude watchdog expiry for turn {turn_id}: {error}"
                ),
            }
        }
    });
}
