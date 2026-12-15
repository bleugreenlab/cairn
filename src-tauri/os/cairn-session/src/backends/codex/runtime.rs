use crate::agent_process::process::{AgentProcessState, ProcessIdentity, ProcessTurnOwner};
use cairn_models::types::usage::ProviderUsageSnapshot;

/// Host admission of a provider-initiated turn, after the host reconciles its job.
pub enum GoalTurnAdmission {
    Admitted {
        owner: ProcessTurnOwner,
    },
    Ignored,
    Deferred {
        predecessor_turn_id: String,
        fence: GoalTurnFence,
    },
}

/// Why a provider-started goal turn is fenced instead of admitted as the job's
/// continuation. A fenced turn gets no Cairn turn: the host reasserts the goal
/// pause and interrupts exactly that provider turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GoalTurnFence {
    /// A durable wait owns the predecessor; its resolution starts the successor.
    DurableWait,
    /// The predecessor ended in an operator Stop.
    UserStop,
    /// The predecessor ended by handing off the terminal artifact.
    ArtifactHandoff,
    /// Cairn has explicitly started a newer provider turn for the running
    /// Cairn turn and has not yet bound its start: this start was queued
    /// before that delivery, and the provider has already left it. Nothing is
    /// paused or interrupted, since either would reach the delivered turn.
    Superseded,
    /// The job has ended (complete, failed or cancelled), so nothing may
    /// continue it. An idle or blocked job is not fenced: a delegated task
    /// that waits on its own child goes idle between turns, and its goal
    /// continuation is what carries it forward.
    JobEnded,
}

impl GoalTurnFence {
    pub fn describe(self) -> &'static str {
        match self {
            Self::DurableWait => "behind a durable wait on",
            Self::UserStop => "after an operator stop of",
            Self::ArtifactHandoff => "after the artifact handoff that ended",
            Self::Superseded => "superseded by an explicitly delivered turn of",
            Self::JobEnded => "on a job that has ended, after",
        }
    }
}

pub trait CodexHost: Send + Sync {
    fn transcripts(&self) -> &dyn crate::transcripts::TranscriptHost;
    fn error(&self, message: &str);
    fn server_request(
        &self,
        method: Option<&str>,
        message: &Value,
        id: &Value,
    ) -> Result<(), String>;
    /// Answer the server's request for fresh ChatGPT tokens. Spends a refresh
    /// token, so it stays with the host.
    fn refresh_tokens(&self, id: &Value) -> Result<(), String>;
    fn capture_output(&self, output: Value);
    fn account_usage(&self, snapshot: ProviderUsageSnapshot);
    fn context_snapshot(&self, snapshot: ContextTokenState);
    fn admit_goal_turn(
        &self,
        provider_turn_id: &str,
        registration: &ProcessIdentity,
    ) -> Result<Option<GoalTurnAdmission>, String>;
    /// Interrupt the turn at its terminal tool's boundary, as a handoff.
    fn interrupt(
        &self,
        identity: &ProcessIdentity,
        owner: Option<&ProcessTurnOwner>,
    ) -> Result<(), String>;
    /// Why Cairn interrupted `provider_turn_id`, consuming the record; `None`
    /// when it never asked. Called once per terminal notification.
    fn take_interrupt_cause(&self, provider_turn_id: &str) -> Option<InterruptCause>;
    fn artifact_handoff(
        &self,
        identity: &ProcessIdentity,
        owner: Option<&ProcessTurnOwner>,
    ) -> bool;
    /// Terminalize the run whose provider turn could not enter Cairn's
    /// ownership. `evidence` says why, already reported through [`Self::error`];
    /// the host keeps it as the run's failure cause.
    fn watchdog_arm_failed(&self, evidence: &str) -> Result<(), String>;

    fn recover_watchdog(
        &self,
        identity: &crate::runs::watchdog_ledger::WatchdogIdentity,
        now: i64,
    ) -> Result<(), String>;
    fn capacity_failure(&self, owner: Option<&ProcessTurnOwner>) -> bool;
    fn complete(&self, completion: SessionTurnCompletion, context: CodexTurnContext);

    fn reader_closed(&self);
}

#[derive(Clone)]
pub struct CodexRuntime {
    pub process_state: Arc<AgentProcessState>,
    pub boot_id: String,
    pub host: Arc<dyn CodexHost>,
}

/// Answer `message` through `host` if it is a server request: the token
/// refresh from the session's login, anything else through the host's request
/// handling. Says whether it was one.
///
/// A session's own server answers its thread-less requests here from its
/// router as they arrive, even while a thread is still opening; its reader
/// answers the rest (a turn's approvals) here too, in stream order behind the
/// items they concern.
fn answer_server_request(host: &dyn CodexHost, message: &Value) -> bool {
    match Notification::parse(message) {
        Notification::AuthTokensRefreshRequest { id } => {
            if let Err(e) = host.refresh_tokens(id) {
                log::warn!("Failed to answer Codex token refresh request: {}", e);
            }
            true
        }
        Notification::ServerRequest { id, method } => {
            if let Err(e) = host.server_request(Some(method), message, id) {
                log::warn!("Failed to answer Codex request {:?}: {}", method, e);
            }
            true
        }
        _ => false,
    }
}

impl CodexRuntime {
    /// Route a session's own app-server for it from now on, before its thread
    /// opens: each thread-less server request (the token refresh) is answered
    /// through this host as it arrives, and every other message reaches the
    /// returned channel, in order, for the session's reader.
    pub fn own_server(
        &self,
        client: Arc<AppServerClient>,
    ) -> (Arc<ThreadRouter>, crossbeam_channel::Receiver<Value>) {
        let host = self.host.clone();
        ThreadRouter::start_owned(client, move |_, message| {
            if answer_server_request(host.as_ref(), message) {
                Scoped::Answered
            } else {
                Scoped::Passed
            }
        })
    }
}
use super::events::{
    build_codex_compaction_event, emit_codex_command_complete, emit_codex_command_output_delta,
    finalize_agent_message, finalize_streaming, handle_agent_message_delta, handle_reasoning_delta,
    store_event, store_event_for_turn, terminal_tool_called_for_run,
};
use super::json_string;
use super::protocol::StreamingState;
use crate::agent_process::completion::{CodexTurnContext, TurnFailureDisposition};
use crate::agent_process::completion::{
    ProviderInterruption, SessionLifetime, SessionTurnCompletion, SessionTurnOutcome,
};
use crate::agent_process::stream::TokenCounts;
use crate::agent_process::stream::{ToolUseInfo, TranscriptEvent};
use crate::runs::watchdog_ledger::{
    renew_watchdog_retry, WatchdogRetryCategory, WatchdogRetryRenewal, CODEX_RETRY_CAP_SECS,
    CODEX_RETRY_WAIT_SECS,
};
use cairn_db::storage::LocalDb;
use cairn_domain::ContextTokenState;
use cairn_models::codex::app_server::AppServerClient;
use cairn_models::codex::thread_router::{Scoped, ThreadRouter};
use cairn_models::interface::session::InterruptCause;
use cairn_models::usage::codex_rate_limits::codex_rate_limit_snapshot_from_value;
use cairn_models::wire::claude_stream::Usage;
use cairn_models::wire::codex_app_server::{
    context_usage, extract_command_execution, is_selected_model_capacity_error,
    normalize_capacity_error, notification_turn_id, summarize_command_result,
    summarize_file_change_result, summarize_mcp_tool_call, CodexErrorInfo,
    CodexTurnUsageAccumulator, Notification, ProviderTurnStatus,
};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

/// Normalize provider status without deciding the Cairn run or workflow state.
/// An interrupted turn carries `interruption`, who stopped it; any other
/// outcome drops it.
pub(crate) fn codex_turn_completion(
    status: ProviderTurnStatus<'_>,
    usage: Option<Usage>,
    ephemeral: bool,
    interruption: ProviderInterruption,
) -> SessionTurnCompletion {
    SessionTurnCompletion {
        outcome: match status {
            ProviderTurnStatus::Completed => SessionTurnOutcome::Completed,
            ProviderTurnStatus::Interrupted => SessionTurnOutcome::Interrupted(interruption),
            ProviderTurnStatus::Other(status) => SessionTurnOutcome::Failed {
                status: status.to_string(),
            },
        },
        usage: TokenCounts::from_optional_usage(usage.as_ref()),
        session_lifetime: if ephemeral {
            SessionLifetime::OneShot
        } else {
            SessionLifetime::Persistent
        },
    }
}

pub(crate) const CODEX_TURN_NO_PROGRESS_TIMEOUT: Duration = Duration::from_secs(5 * 60);
pub(crate) const CODEX_POST_TOOL_SILENCE_TIMEOUT: Duration = Duration::from_secs(120);
pub(crate) const CODEX_TURN_WATCHDOG_POLL: Duration = Duration::from_secs(1);
pub(crate) const CODEX_TURN_WATCHDOG_HEARTBEAT: Duration = Duration::from_secs(15);
// The ledger's progress coalescing is derived from the shortest phase deadline.
const _: () = assert!(
    CODEX_POST_TOOL_SILENCE_TIMEOUT.as_secs() as i64
        >= crate::runs::watchdog_ledger::WATCHDOG_SHORTEST_PHASE_SECS
        && CODEX_TURN_NO_PROGRESS_TIMEOUT.as_secs() as i64
            >= crate::runs::watchdog_ledger::WATCHDOG_SHORTEST_PHASE_SECS
        && CODEX_TURN_WATCHDOG_POLL.as_secs() <= 1
);

pub(crate) fn is_deferred_goal_turn(
    deferred: &HashSet<String>,
    provider_turn_id: Option<&str>,
) -> bool {
    provider_turn_id.is_some_and(|turn_id| deferred.contains(turn_id))
}

pub(crate) fn claim_deferred_goal_turn(
    deferred: &mut HashSet<String>,
    provider_turn_id: &str,
) -> bool {
    deferred.insert(provider_turn_id.to_string())
}

pub(crate) fn consume_deferred_goal_terminal(
    deferred: &mut HashSet<String>,
    provider_turn_id: Option<&str>,
) -> bool {
    provider_turn_id.is_some_and(|turn_id| deferred.remove(turn_id))
}

impl From<CodexTurnWatchdogPhase> for crate::runs::watchdog_ledger::WatchdogPhase {
    fn from(phase: CodexTurnWatchdogPhase) -> Self {
        match phase {
            CodexTurnWatchdogPhase::ProviderProgress => Self::ProviderProgress,
            CodexTurnWatchdogPhase::ToolOutstanding => Self::ToolOutstanding,
            CodexTurnWatchdogPhase::PostToolContinuation => Self::PostToolContinuation,
        }
    }
}

pub(crate) fn watchdog_db<T>(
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

pub(crate) fn watchdog_lifecycle(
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

/// Disarm `identity`'s lease if it is still live, and record why. A lease that
/// is no longer live (recovery claimed it, or another disarm won) is left to
/// whoever took it, but a disarm that loses is worth a trace.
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

/// An owned watchdog's clock and lease slot, as the run's witness of the turns
/// Cairn settles. The clock remembers which Cairn turn its provider turn was
/// bound to when the lease was armed, and arming swaps the lease under the
/// clock lock, so a settlement decided under that lock names exactly one
/// lease: the one armed for the turn Cairn settled.
pub(crate) struct CodexLeaseSettler {
    state: Arc<Mutex<CodexTurnProgressWatchdog>>,
    identity: Arc<Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>>,
    db: Arc<LocalDb>,
}

impl CodexLeaseSettler {
    /// Start watching the provider turn a durably armed `identity` names, bound
    /// to `cairn_turn_id`. The lease and the turn it guards change together
    /// under the clock lock, which is where a settlement decides what it
    /// disarms. The reader captures the owner before it arms, so Cairn may
    /// already have settled that turn (an operator stop on another thread):
    /// such a lease is disarmed here instead of watched.
    fn install(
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
        // Remembered for a lease the reader has yet to install for this turn.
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

pub(crate) struct OwnedCodexWatchdog {
    state: Arc<Mutex<CodexTurnProgressWatchdog>>,
    /// `state`, as the run's witness of calls the gateway serves for it.
    host_call_witness: std::sync::Weak<dyn crate::agent_process::host_calls::HostCallWitness>,
    /// Kept alive here; the run's turn-settle registry holds it weakly.
    settler: Arc<CodexLeaseSettler>,
    process_state: Arc<crate::agent_process::process::AgentProcessState>,
    identity: Arc<Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>>,
    cancel: mpsc::Sender<()>,
    join: Option<thread::JoinHandle<()>>,
    db: Arc<LocalDb>,
    run_id: String,
    session_id: Option<String>,
    runner_boot_id: String,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum WatchdogArmError {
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

pub(crate) fn checked_watchdog_arm(outcome: Result<bool, String>) -> Result<(), WatchdogArmError> {
    match outcome {
        Ok(true) => Ok(()),
        Ok(false) => Err(WatchdogArmError::OwnershipConflict),
        Err(error) => Err(WatchdogArmError::Database(error)),
    }
}

pub(crate) fn required_watchdog_session(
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
        // A call a functions.exec cell makes reaches the gateway with no item
        // event, so the gateway itself tells this watchdog it is serving one.
        let host_call_witness: std::sync::Weak<
            dyn crate::agent_process::host_calls::HostCallWitness,
        > = Arc::downgrade(&state) as _;
        host.process_state
            .host_calls
            .register(run_id, host_call_witness.clone());
        let identity = Arc::new(Mutex::new(
            None::<crate::runs::watchdog_ledger::WatchdogIdentity>,
        ));
        // Cairn can settle a turn the provider keeps open (a terminal artifact
        // ends the Cairn turn at a tool boundary), so the host tells this
        // watchdog itself rather than waiting for the reader to notice.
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

    /// Arm a lease for provider turn `turn_id`, bound to Cairn turn
    /// `cairn_turn_id` when the provider turn has one, so Cairn settling that
    /// turn disarms it.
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

    fn announce_retry(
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

/// What one poll of an owned watchdog's worker leaves the thread to do.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum WorkerTick {
    Continue,
    /// The in-memory watchdog is unreadable; the thread exits and durable
    /// reconciliation takes over the lease.
    StatePoisoned,
}

/// What an owned watchdog's worker thread carries from one poll to the next.
pub(crate) struct WatchdogWorker {
    last_phase: Option<CodexTurnWatchdogPhase>,
    last_persisted_progress: u64,
    progress_writer: crate::runs::watchdog_ledger::WatchdogProgressWriter,
    last_heartbeat: Instant,
    /// The lease generation this worker already expired. Its recovery owns
    /// that lease from then on, and the worker carries on with the next turn
    /// armed on the run: recovery often keeps the process (a post-tool
    /// interrupt, an uncertain outcome), so a worker that stopped at its first
    /// expiry would leave every later turn on the run armed but untended.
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
    /// Persist the watched turn's phase and deadline when they move (coalesced
    /// by the ledger's [`WatchdogProgressWriter`]), heartbeat the lease, and
    /// on expiry hand it to `recover`. A coalesced refresh leaves the progress
    /// unpersisted, so later polls retry it and the final deadline of a turn
    /// that stopped progressing lands within one write interval.
    ///
    /// [`WatchdogProgressWriter`]: crate::runs::watchdog_ledger::WatchdogProgressWriter
    pub(crate) fn tick(
        &mut self,
        state: &Mutex<CodexTurnProgressWatchdog>,
        identity: &Mutex<Option<crate::runs::watchdog_ledger::WatchdogIdentity>>,
        db: &Arc<LocalDb>,
        recover: impl FnOnce(&crate::runs::watchdog_ledger::WatchdogIdentity, i64),
    ) -> WorkerTick {
        // Keep the snapshot and its durable write ordered with reader renewals.
        // Recovery itself runs outside this lock: it may wait on the reader.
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
        // A retry can renew while the coalesced refresh is in flight. Its
        // durable retry marker fences the ordinary write.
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

#[derive(Debug, Default, Clone)]
pub(crate) struct ProviderTurnFailureState {
    capacity_message: Option<String>,
    terminalized: bool,
}

/// The provider turn a notification belongs to: the id it names, else the turn
/// this reader last saw start.
pub fn provider_turn_id(
    msg: &Value,
    current_turn_id: &Arc<Mutex<Option<String>>>,
) -> Option<String> {
    turn_id_or_cached(notification_turn_id(msg), current_turn_id)
}

fn turn_id_or_cached(
    notification_turn_id: Option<&str>,
    current_turn_id: &Arc<Mutex<Option<String>>>,
) -> Option<String> {
    notification_turn_id
        .map(str::to_string)
        .or_else(|| current_turn_id.lock().ok().and_then(|guard| guard.clone()))
}

/// Whether a terminal notification names a provider turn other than the one
/// this reader is serving. Such a notification arrives late, after Cairn
/// settled that turn some other way (a recovery, an interrupt) and the run went
/// on to a newer turn, so it may neither end the newer turn nor give the run
/// its cause. A notification naming no turn belongs to the current one.
pub(crate) fn names_a_superseded_turn(
    notification_turn_id: Option<&str>,
    current_turn_id: &Arc<Mutex<Option<String>>>,
) -> bool {
    let Some(named) = notification_turn_id else {
        return false;
    };
    current_turn_id
        .lock()
        .ok()
        .and_then(|guard| guard.clone())
        .is_some_and(|current| current != named)
}

pub(crate) fn clear_provider_turn_if_current(
    completed_turn_id: Option<&str>,
    current_turn_id: &Arc<Mutex<Option<String>>>,
    progress_watchdog: &Arc<Mutex<CodexTurnProgressWatchdog>>,
) {
    if !clear_cached_provider_turn_if_current(completed_turn_id, current_turn_id) {
        return;
    }

    let Some(completed_turn_id) = completed_turn_id else {
        return;
    };
    if let Ok(mut watchdog) = progress_watchdog.lock() {
        if watchdog.active_turn_id.as_deref() == Some(completed_turn_id) {
            watchdog.clear_turn();
        }
    }
}

pub fn clear_cached_provider_turn_if_current(
    completed_turn_id: Option<&str>,
    current_turn_id: &Arc<Mutex<Option<String>>>,
) -> bool {
    let Some(completed_turn_id) = completed_turn_id else {
        return false;
    };
    let Ok(mut guard) = current_turn_id.lock() else {
        return false;
    };
    if guard.as_deref() != Some(completed_turn_id) {
        return false;
    }
    *guard = None;
    true
}

/// The context-gauge snapshot for a token-usage notification. Occupancy comes
/// from the wire crate's reading of `tokenUsage.last`, never `total`. Records
/// a valid reported window so delivery sizing does not depend on the catalog.
pub(crate) fn codex_context_tokens_from_notification(
    process_state: &AgentProcessState,
    params: &Value,
    run_id: &str,
    session_id: Option<String>,
    backend: String,
    model: Option<String>,
    captured_at: i64,
) -> Option<ContextTokenState> {
    let context = context_usage(params)?;
    if let Some(window) = context.context_window.filter(|window| *window > 0) {
        process_state.set_reported_context_window(run_id, window);
    }
    Some(ContextTokenState {
        run_id: run_id.to_string(),
        session_id,
        backend,
        model,
        used_tokens: context.used_tokens,
        context_window: context.context_window,
        // Codex only streams the effective modelContextWindow. Its separate
        // auto-compact threshold is not on the notification, so leave this for
        // a future Codex-protocol surface rather than guessing.
        auto_compact_limit: None,
        reasoning_tokens: Some(context.reasoning_tokens),
        last_output_tokens: Some(context.last_output_tokens),
        captured_at,
        estimate: false,
    })
}

pub(crate) fn codex_tool_result_event(
    session_id: Option<String>,
    tool_use_id: Option<String>,
    tool_result: String,
    is_error: bool,
    raw: Option<Value>,
) -> TranscriptEvent {
    TranscriptEvent {
        event_type: "tool_result".to_string(),
        session_id,
        parent_tool_use_id: None,
        content: None,
        thinking: None,
        tool_name: None,
        tool_input: None,
        tool_uses: None,
        tool_use_id,
        tool_result: Some(tool_result),
        is_error,
        thinking_ms: None,
        queued_message_id: None,
        raw,
    }
}

/// A tool call this reader saw start and has not yet seen complete, with the
/// provider turn and Cairn turn it started in. A code-mode cell's call can
/// outlive its turn, so its completion may arrive after both have moved on.
struct OpenToolCall {
    provider_turn: Option<String>,
    cairn_turn: Option<String>,
}

fn is_tool_item(item: &Value) -> bool {
    matches!(
        item.get("type").and_then(Value::as_str),
        Some("commandExecution" | "fileChange" | "mcpToolCall")
    )
}

/// Remember the tool call `id` that `msg` started, bound to the turns it
/// started in. Says whether the call is new.
fn track_tool_call(
    open: &mut HashMap<String, OpenToolCall>,
    owners: &CodexReaderOwners,
    msg: &Value,
    id: &str,
) -> bool {
    if open.contains_key(id) {
        return false;
    }
    let provider_turn = notification_turn_id(msg);
    // Captured now: the provider turn's binding is consumed at its end.
    let cairn_turn = owners
        .peek(provider_turn)
        .flatten()
        .map(|owner| owner.turn_id().to_string());
    open.insert(
        id.to_string(),
        OpenToolCall {
            provider_turn: provider_turn.map(str::to_string),
            cairn_turn,
        },
    );
    true
}

/// Record a completed tool item's result and close its call. `late_turn` is
/// `Some` for a completion that arrived after its provider turn stopped being
/// the live one: it is stored on the Cairn turn the call started in (`None`
/// inside for an untracked turn) instead of the current one. Returns the
/// call's id.
#[allow(clippy::too_many_arguments)]
fn record_tool_completion(
    host: &CodexRuntime,
    emitter: &Arc<dyn cairn_platform::services::emitter::EventEmitter>,
    run_id: &str,
    session_id: Option<&str>,
    item: &Value,
    tool_output_chars: &mut HashMap<String, i32>,
    open_tool_calls: &mut HashMap<String, OpenToolCall>,
    late_turn: Option<Option<&str>>,
) -> Option<String> {
    let tool_use_id = json_string(item.pointer("/id"));
    let (result_text, is_error, raw) = match item.get("type").and_then(Value::as_str) {
        Some("commandExecution") => {
            let (text, is_error) = summarize_command_result(item);
            if let Some(id) = tool_use_id.as_deref() {
                let output_chars = tool_output_chars.remove(id);
                emit_codex_command_complete(emitter, run_id, id, output_chars);
            }
            (text, is_error, None)
        }
        Some("fileChange") => {
            let (text, is_error) = summarize_file_change_result(item);
            (text, is_error, None)
        }
        _ => summarize_mcp_tool_call(item),
    };
    let event = codex_tool_result_event(
        session_id.map(str::to_string),
        tool_use_id.clone(),
        result_text,
        is_error,
        raw,
    );
    match late_turn {
        None => store_event(host, run_id, session_id, &event),
        Some(turn) => store_event_for_turn(host, run_id, session_id, &event, turn),
    }
    if let Some(id) = tool_use_id.as_deref() {
        open_tool_calls.remove(id);
    }
    tool_use_id
}

pub(crate) fn codex_compaction_event_from_completed_item(msg: &Value) -> Option<TranscriptEvent> {
    let Notification::ItemCompleted { item, .. } = Notification::parse(msg) else {
        return None;
    };
    if item.get("type").and_then(|v| v.as_str()) != Some("contextCompaction") {
        return None;
    }
    Some(build_codex_compaction_event(item.clone()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CodexTurnWatchdogPhase {
    ProviderProgress,
    ToolOutstanding,
    PostToolContinuation,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct CodexTurnWatchdogExpiry {
    turn_id: String,
    phase: CodexTurnWatchdogPhase,
    elapsed: Duration,
    /// The last thing the provider said before going quiet, and how long
    /// before the expiry it said it.
    last_notification: Option<(Cow<'static, str>, Duration)>,
    reasoning_items_since_tool: u32,
}

impl CodexTurnWatchdogExpiry {
    /// What the expiry's lifecycle row records, so every expiry explains
    /// itself: which phase, how long, and what was last heard.
    fn details(&self) -> Value {
        serde_json::json!({
            "provider_turn_id": self.turn_id,
            "elapsed_ms": self.elapsed.as_millis() as u64,
            "last_notification": self.last_notification.as_ref().map(|(label, _)| label),
            "last_notification_age_ms": self
                .last_notification
                .as_ref()
                .map(|(_, age)| age.as_millis() as u64),
            "reasoning_items_since_tool": self.reasoning_items_since_tool,
        })
    }
}

/// A stable label for a notification, for the watchdog's record of the last
/// thing the provider said. Items carry their type, and a method this reader
/// does not model carries its method name, so an expiry after one can say
/// what arrived.
pub(crate) fn notification_label(notification: &Notification<'_>) -> Cow<'static, str> {
    fn item_label(prefix_started: bool, item: &Value) -> &'static str {
        let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
        match (prefix_started, item_type) {
            (true, "reasoning") => "item/started:reasoning",
            (true, "agentMessage") => "item/started:agentMessage",
            (true, "commandExecution") => "item/started:commandExecution",
            (true, "fileChange") => "item/started:fileChange",
            (true, "mcpToolCall") => "item/started:mcpToolCall",
            (true, "contextCompaction") => "item/started:contextCompaction",
            (true, _) => "item/started:other",
            (false, "reasoning") => "item/completed:reasoning",
            (false, "agentMessage") => "item/completed:agentMessage",
            (false, "commandExecution") => "item/completed:commandExecution",
            (false, "fileChange") => "item/completed:fileChange",
            (false, "mcpToolCall") => "item/completed:mcpToolCall",
            (false, "contextCompaction") => "item/completed:contextCompaction",
            (false, _) => "item/completed:other",
        }
    }
    let label = match notification {
        Notification::Unknown {
            method: Some(method),
        } => return Cow::Owned(format!("unknown:{method}")),
        Notification::ServerRequest { .. } => "server_request",
        Notification::AuthTokensRefreshRequest { .. } => "auth_tokens_refresh",
        Notification::TurnStarted { .. } => "turn/started",
        Notification::AgentMessageDelta { .. } => "item/agentMessage/delta",
        Notification::ReasoningDelta { .. } => "item/reasoning/delta",
        Notification::ItemStarted { item } => item_label(true, item),
        Notification::ItemCompleted { item, .. } => item_label(false, item),
        Notification::TurnCompleted { .. } => "turn/completed",
        Notification::TurnAborted { .. } => "turn/aborted",
        Notification::Error { .. } => "error",
        Notification::TokenUsageUpdated { .. } => "thread/tokenUsage/updated",
        Notification::RateLimitsUpdated { .. } => "account/rateLimits/updated",
        Notification::CommandOutputDelta { .. } => "item/commandExecution/outputDelta",
        Notification::Ignored { .. } => "ignored",
        Notification::Unknown { method: None } => "unknown",
    };
    Cow::Borrowed(label)
}

#[derive(Debug, Clone, Copy)]
struct CodexRetryEpisode {
    cap: Instant,
    deadline: Instant,
    wall_cap: i64,
    wall_deadline: i64,
}

#[derive(Debug)]
pub(crate) struct CodexTurnProgressWatchdog {
    retry: Option<CodexRetryEpisode>,
    retry_ended: bool,
    active_turn_id: Option<String>,
    /// The Cairn turn the active provider turn was bound to when its lease
    /// was armed.
    cairn_turn_id: Option<String>,
    /// Cairn turns the host has settled on this run; no lease is installed
    /// for one of them afterwards.
    settled_cairn_turns: HashSet<String>,
    last_forward_progress_at: Instant,
    general_timeout: Duration,
    post_tool_timeout: Duration,
    phase: CodexTurnWatchdogPhase,
    outstanding_tool_ids: HashSet<String>,
    fired: bool,
    progress_sequence: u64,
    /// The last notification the reader saw, whatever it was, and when.
    last_notification: Option<(Cow<'static, str>, Instant)>,
    /// Reasoning items the provider started since the last tool boundary.
    reasoning_items_since_tool: u32,
}

impl CodexTurnProgressWatchdog {
    pub fn new(general_timeout: Duration, post_tool_timeout: Duration) -> Self {
        Self {
            retry: None,
            retry_ended: false,
            active_turn_id: None,
            cairn_turn_id: None,
            settled_cairn_turns: HashSet::new(),
            last_forward_progress_at: Instant::now(),
            general_timeout,
            post_tool_timeout,
            phase: CodexTurnWatchdogPhase::ProviderProgress,
            outstanding_tool_ids: HashSet::new(),
            fired: false,
            progress_sequence: 0,
            last_notification: None,
            reasoning_items_since_tool: 0,
        }
    }

    pub fn start_turn(&mut self, turn_id: &str, now: Instant) {
        self.retry = None;
        self.retry_ended = false;
        self.active_turn_id = Some(turn_id.to_string());
        self.cairn_turn_id = None;
        self.last_forward_progress_at = now;
        self.phase = CodexTurnWatchdogPhase::ProviderProgress;
        self.outstanding_tool_ids.clear();
        self.fired = false;
        self.progress_sequence = self.progress_sequence.wrapping_add(1);
        self.reasoning_items_since_tool = 0;
    }

    /// Note the last notification heard, for the expiry's diagnostics. It is
    /// not progress: only what [`Self::record_forward_progress`] counts is.
    pub fn observe_notification(&mut self, label: impl Into<Cow<'static, str>>, now: Instant) {
        self.last_notification = Some((label.into(), now));
    }

    /// The provider started or finished a reasoning item. A reasoning model
    /// thinks between a tool result and its next action, and with reasoning
    /// summaries off these item boundaries are all it shows of that thinking,
    /// so they are forward progress: a visibly reasoning turn is judged by the
    /// general timeout, not the post-tool one.
    pub fn record_reasoning_item(&mut self, started: bool, now: Instant) {
        if started && self.active_turn_id.is_some() {
            self.reasoning_items_since_tool = self.reasoning_items_since_tool.saturating_add(1);
        }
        self.record_forward_progress(now);
    }

    /// The provider started a context compaction. Codex compacts after a
    /// turn's tools finish and before its follow-up request, sending nothing
    /// until the compaction completes, which can take minutes. A running
    /// compaction is progress, judged by the general timeout rather than the
    /// post-tool one.
    pub fn record_compaction_started(&mut self, now: Instant) {
        self.record_forward_progress(now);
    }

    pub fn clear_turn(&mut self) {
        self.retry = None;
        self.retry_ended = false;
        self.active_turn_id = None;
        self.cairn_turn_id = None;
        self.phase = CodexTurnWatchdogPhase::ProviderProgress;
        self.outstanding_tool_ids.clear();
        self.fired = false;
    }

    fn next_retry(&self, now: Instant, wall_now: i64) -> CodexRetryEpisode {
        let (cap, wall_cap) = self.retry.map_or_else(
            || {
                (
                    now + Duration::from_secs(CODEX_RETRY_CAP_SECS),
                    wall_now + CODEX_RETRY_CAP_SECS as i64,
                )
            },
            |retry| (retry.cap, retry.wall_cap),
        );
        CodexRetryEpisode {
            cap,
            deadline: cap.min(now + Duration::from_secs(CODEX_RETRY_WAIT_SECS)),
            wall_cap,
            wall_deadline: wall_cap.min(wall_now + CODEX_RETRY_WAIT_SECS as i64),
        }
    }

    fn apply_retry(
        &mut self,
        episode: CodexRetryEpisode,
        phase: CodexTurnWatchdogPhase,
        now: Instant,
    ) {
        self.retry = Some(episode);
        self.retry_ended = false;
        self.phase = phase;
        self.last_forward_progress_at = now;
        self.progress_sequence = self.progress_sequence.wrapping_add(1);
    }

    pub fn record_forward_progress(&mut self, now: Instant) {
        if self.active_turn_id.is_some() {
            self.retry_ended |= self.retry.take().is_some();
            self.last_forward_progress_at = now;
            self.progress_sequence = self.progress_sequence.wrapping_add(1);
            if self.outstanding_tool_ids.is_empty() {
                self.phase = CodexTurnWatchdogPhase::ProviderProgress;
            }
        }
    }

    pub fn start_tool(&mut self, tool_id: String, now: Instant) {
        if self.active_turn_id.is_some() {
            self.outstanding_tool_ids.insert(tool_id);
            self.phase = CodexTurnWatchdogPhase::ToolOutstanding;
            self.last_forward_progress_at = now;
            self.progress_sequence = self.progress_sequence.wrapping_add(1);
        }
    }

    pub fn complete_tool(&mut self, tool_id: Option<&str>, now: Instant) -> bool {
        let matched = tool_id.is_some_and(|id| self.outstanding_tool_ids.remove(id));
        if self.outstanding_tool_ids.is_empty() {
            self.phase = if self.retry.is_some() {
                CodexTurnWatchdogPhase::ProviderProgress
            } else {
                CodexTurnWatchdogPhase::PostToolContinuation
            };
            self.last_forward_progress_at = now;
            self.progress_sequence = self.progress_sequence.wrapping_add(1);
            self.reasoning_items_since_tool = 0;
        }
        matched
    }

    /// The gateway began serving a call for this run that no provider item
    /// announced. It holds the turn in `ToolOutstanding` like any tool, and
    /// returns the turn it was taken under; with no active turn it is ignored,
    /// so a call never arms a cleared turn.
    pub fn start_host_call(&mut self, call_id: &str, now: Instant) -> Option<String> {
        let turn_id = self.active_turn_id.clone()?;
        self.start_tool(call_id.to_string(), now);
        Some(turn_id)
    }

    /// The gateway answered a call it began under `turn_id`. Completes the
    /// tool only while that turn is still the active one and still holds the
    /// call, so a late answer cannot move a successor turn's phase.
    pub fn complete_host_call(&mut self, call_id: &str, turn_id: &str, now: Instant) -> bool {
        if self.active_turn_id.as_deref() != Some(turn_id)
            || !self.outstanding_tool_ids.contains(call_id)
        {
            return false;
        }
        self.complete_tool(Some(call_id), now)
    }

    pub fn deadline_at(&self, now: Instant, wall_now: i64) -> Option<i64> {
        self.active_turn_id.as_ref()?;
        if let Some(retry) = self.retry {
            return Some(retry.wall_deadline);
        }
        let timeout = match self.phase {
            CodexTurnWatchdogPhase::ProviderProgress => self.general_timeout,
            CodexTurnWatchdogPhase::PostToolContinuation => self.post_tool_timeout,
            CodexTurnWatchdogPhase::ToolOutstanding => self.general_timeout,
        };
        let elapsed = now.duration_since(self.last_forward_progress_at);
        Some(wall_now.saturating_add(timeout.saturating_sub(elapsed).as_secs() as i64))
    }

    pub fn expired(&mut self, now: Instant) -> Option<CodexTurnWatchdogExpiry> {
        if self.fired || self.phase == CodexTurnWatchdogPhase::ToolOutstanding {
            return None;
        }
        let turn_id = self.active_turn_id.as_ref()?;
        let elapsed = now.duration_since(self.last_forward_progress_at);
        let timeout = match self.phase {
            CodexTurnWatchdogPhase::ProviderProgress => self.general_timeout,
            CodexTurnWatchdogPhase::PostToolContinuation => self.post_tool_timeout,
            CodexTurnWatchdogPhase::ToolOutstanding => return None,
        };
        if self
            .retry
            .map_or(elapsed < timeout, |retry| now < retry.deadline)
        {
            return None;
        }
        self.fired = true;
        Some(CodexTurnWatchdogExpiry {
            turn_id: turn_id.clone(),
            phase: self.phase,
            elapsed,
            last_notification: self
                .last_notification
                .as_ref()
                .map(|(label, at)| (label.clone(), now.saturating_duration_since(*at))),
            reasoning_items_since_tool: self.reasoning_items_since_tool,
        })
    }
}

impl crate::agent_process::host_calls::HostCallWitness for Mutex<CodexTurnProgressWatchdog> {
    fn call_started(&self, call_id: &str) -> Option<String> {
        self.lock().ok()?.start_host_call(call_id, Instant::now())
    }

    fn call_answered(&self, call_id: &str, scope: &str) {
        if let Ok(mut watchdog) = self.lock() {
            watchdog.complete_host_call(call_id, scope, Instant::now());
        }
    }
}

/// Provider identifiers bind once to the Cairn owner observed at admission.
/// Consuming a binding precedes every callback which can launch another turn.
struct CodexReaderOwners {
    identity: ProcessIdentity,
    one_shot: bool,
    owners: HashMap<String, Option<ProcessTurnOwner>>,
    settled_usage: HashMap<String, CodexTurnUsageAccumulator>,
    settled_initial_usage: Option<CodexTurnUsageAccumulator>,
    seen: HashSet<String>,
    started: HashSet<String>,
    initial: Option<Option<ProcessTurnOwner>>,
}

impl CodexReaderOwners {
    fn new(
        state: &AgentProcessState,
        identity: ProcessIdentity,
        current: &Mutex<Option<String>>,
        one_shot: bool,
    ) -> Self {
        let owner = state.capture_turn_owner_for_identity(&identity);
        let initial =
            if owner.is_some() || state.is_untracked_busy_for_identity(&identity) || one_shot {
                Some(owner)
            } else {
                None
            };
        let mut bindings = Self {
            identity,
            one_shot,
            owners: HashMap::new(),
            settled_usage: HashMap::new(),
            settled_initial_usage: None,
            seen: HashSet::new(),
            started: HashSet::new(),
            initial,
        };
        if let Some(id) = current.lock().ok().and_then(|id| id.clone()) {
            if let Some(owner) = bindings.initial.take() {
                bindings.owners.insert(id, owner);
            }
        }
        bindings
    }

    /// A thread route is not a turn binding. Content needs both the explicit
    /// provider identity and the still-live host owner; terminal/usage reports
    /// retain their separate accounting path after retirement.
    fn accepts_content(
        &self,
        state: &AgentProcessState,
        named: Option<&str>,
        current: &Mutex<Option<String>>,
    ) -> bool {
        let Some(id) = named else { return false };
        if self.seen.contains(id)
            || self.settled_usage.contains_key(id)
            || current.lock().ok().and_then(|id| id.clone()).as_deref() != Some(id)
        {
            return false;
        }
        match self.peek(Some(id)) {
            Some(Some(owner)) => !owner.accounting_only() && state.is_turn_owner_current(&owner),
            Some(None) => {
                state.is_process_identity_current(&self.identity)
                    && (self.one_shot || state.is_untracked_busy_for_identity(&self.identity))
            }
            None => false,
        }
    }

    fn claim_start(&mut self, id: &str) -> bool {
        !self.seen.contains(id) && self.started.insert(id.to_string())
    }

    fn start(&mut self, state: &AgentProcessState, id: &str) -> bool {
        if self.seen.contains(id) {
            return false;
        }
        if self.owners.contains_key(id) {
            return true;
        }
        let owner = state.capture_turn_owner_for_identity(&self.identity);
        if !state.is_process_identity_current(&self.identity)
            || (owner.is_none()
                && !self.one_shot
                && !state.is_untracked_busy_for_identity(&self.identity))
        {
            return false;
        }
        self.initial = None;
        self.owners.insert(id.to_string(), owner);
        true
    }

    fn peek(&self, id: Option<&str>) -> Option<Option<ProcessTurnOwner>> {
        let owner = match id {
            Some(id) => self.owners.get(id).cloned(),
            None => self.initial.clone(),
        };
        owner.map(|owner| owner.map(|owner| owner.resolve_provider_owner()))
    }

    fn freeze_accounting(&mut self, id: Option<&str>, usage: CodexTurnUsageAccumulator) {
        match id {
            Some(id) => {
                self.settled_usage.insert(id.to_string(), usage);
            }
            None => self.settled_initial_usage = Some(usage),
        }
    }

    fn take_retired_usage(&mut self, id: Option<&str>) -> Option<Option<Usage>> {
        let mut accumulator = match id {
            Some(id) => self.settled_usage.remove(id),
            None => self.settled_initial_usage.take(),
        }?;
        Some(accumulator.take_turn_usage())
    }

    fn take_accounting_only_usage(
        &mut self,
        id: Option<&str>,
        owner: Option<&ProcessTurnOwner>,
        active_id: Option<&str>,
        active_usage: &mut CodexTurnUsageAccumulator,
    ) -> Option<Option<Usage>> {
        self.take_retired_usage(id).or_else(|| {
            owner.filter(|owner| owner.accounting_only()).map(|_| {
                // A retirement can race terminal parsing. Only the accumulator
                // still bound to this provider may supply the unfrozen usage.
                if id == active_id {
                    active_usage.take_turn_usage()
                } else {
                    None
                }
            })
        })
    }

    fn accept(&mut self, id: Option<&str>) -> Option<Option<ProcessTurnOwner>> {
        match id {
            Some(id) => {
                if self.seen.contains(id) {
                    return None;
                }
                let owner = self.owners.remove(id)?;
                self.seen.insert(id.to_string());
                Some(owner.map(|owner| owner.accept_provider_owner()))
            }
            None => self
                .initial
                .take()
                .map(|owner| owner.map(|owner| owner.accept_provider_owner())),
        }
    }
}

/// One frame read after the reader's registration stopped being current. Only
/// accounting is applied: usage accrues to the binding it names without moving
/// the live gauge, and a terminal for a provider turn this reader already bound
/// records that exact owner's result. Admission, interrupts, diagnostics and
/// lifecycle belong to the registration's successor or its teardown. Returns
/// whether a terminal was accounted.
#[allow(clippy::too_many_arguments)]
fn account_retired_notification(
    host: &CodexRuntime,
    msg: &Value,
    owners: &mut CodexReaderOwners,
    usage_accumulator: &mut CodexTurnUsageAccumulator,
    deferred_goal_turns: &mut HashSet<String>,
    current_turn_id: &Arc<Mutex<Option<String>>>,
    active_id: Option<&str>,
    registration: &ProcessIdentity,
    ephemeral: bool,
) -> bool {
    let (provider_turn_id, status, provider_reason) = match Notification::parse(msg) {
        Notification::TokenUsageUpdated {
            params: Some(params),
        } => {
            let usage_id = notification_turn_id(msg).or(active_id);
            let live = usage_id.is_none_or(|id| active_id == Some(id) && !owners.seen.contains(id));
            let settled = match usage_id {
                Some(id) => owners.settled_usage.get_mut(id),
                None => owners.settled_initial_usage.as_mut(),
            };
            if let Some(accumulator) = settled {
                accumulator.observe(params);
            } else if live {
                usage_accumulator.observe(params);
            }
            return false;
        }
        Notification::TurnCompleted {
            turn_id, status, ..
        } => (
            turn_id_or_cached(turn_id, current_turn_id),
            status,
            status.as_str().to_string(),
        ),
        Notification::TurnAborted { turn_id, reason } => (
            turn_id_or_cached(turn_id, current_turn_id),
            ProviderTurnStatus::from_abort_reason(reason),
            reason.to_string(),
        ),
        Notification::Error {
            turn_id,
            will_retry: false,
            ..
        } => (
            turn_id_or_cached(turn_id, current_turn_id),
            ProviderTurnStatus::Other("error"),
            "error".to_string(),
        ),
        _ => return false,
    };
    if consume_deferred_goal_terminal(deferred_goal_turns, provider_turn_id.as_deref()) {
        return false;
    }
    let Some(owner) = owners.accept(provider_turn_id.as_deref()) else {
        return false;
    };
    // Every binding of a retired registration is retired; only the accumulator
    // still bound to this provider may supply usage that was never frozen.
    let usage = owners
        .take_retired_usage(provider_turn_id.as_deref())
        .unwrap_or_else(|| {
            if provider_turn_id.as_deref() == active_id {
                usage_accumulator.take_turn_usage()
            } else {
                None
            }
        });
    let cause = provider_turn_id
        .as_deref()
        .and_then(|id| host.host.take_interrupt_cause(id));
    host.host.complete(
        codex_turn_completion(
            status,
            usage,
            ephemeral,
            ProviderInterruption {
                provider_turn_id,
                provider_reason: Some(provider_reason),
                cause,
            },
        ),
        CodexTurnContext {
            accounting_only: true,
            owner,
            process_identity: registration.clone(),
            failure_disposition: TurnFailureDisposition::Unhandled,
            fatal_cause: None,
        },
    );
    true
}

fn retry_thread_matches(
    state: &AgentProcessState,
    run_id: &str,
    session_id: Option<&str>,
    thread_id: Option<&str>,
) -> bool {
    let (Some(session_id), Some(thread_id)) = (session_id, thread_id) else {
        return false;
    };
    state.processes.lock().ok().is_some_and(|processes| {
        processes.get(run_id).is_some_and(|process| {
            process.session_id() == Some(session_id)
                && process
                    .facts
                    .as_ref()
                    .and_then(|facts| facts.backend_session_id.as_deref())
                    == Some(thread_id)
        })
    })
}

impl CodexRuntime {
    #[allow(clippy::too_many_arguments)]
    pub fn reader_thread_app_server(
        host: &CodexRuntime,
        emitter: &Arc<dyn cairn_platform::services::emitter::EventEmitter>,
        run_id: &str,
        session_id: Option<String>,
        notifications: crossbeam_channel::Receiver<Value>,
        current_turn_id: Arc<Mutex<Option<String>>>,
        backend_key: String,
        run_db: Arc<LocalDb>,
        // Some(_) for a pooled ephemeral call (CAIRN-2549): the reader consumes a
        // per-call channel fed by the pool dispatcher (not the shared
        // `client.notifications()`), finalizes its one-shot turn explicitly, must
        // never signal the shared app-server, and deregisters its routing entries
        // on exit. None for the legacy process-per-session path.
        ephemeral: bool,
        registration: ProcessIdentity,
    ) {
        if !host
            .process_state
            .is_process_identity_current(&registration)
        {
            host.host.reader_closed();
            return;
        }
        let mut owners = CodexReaderOwners::new(
            &host.process_state,
            registration.clone(),
            &current_turn_id,
            ephemeral,
        );
        log::debug!("codex_app_server: reader started");
        let mut streaming_state: Option<StreamingState> = None;
        let mut usage_accumulator = CodexTurnUsageAccumulator::default();
        // Unlike the client's cache, this moves only when this reader accepts
        // a start. A host may already have sent S while P's reports are queued.
        let mut accounting_provider_id = current_turn_id.lock().ok().and_then(|id| id.clone());
        let mut last_agent_message_text: Option<String> = None;
        let mut open_tool_calls: HashMap<String, OpenToolCall> = HashMap::new();
        let mut tool_output_chars: HashMap<String, i32> = HashMap::new();
        let mut terminal_tool_suspended = false;
        // `false` means the provider completed a response after returning a tool
        // result without Cairn recording another response item. This is reset at
        // the tool-result boundary, not at the provider-turn boundary: Codex can
        // run several model responses inside one turn.
        let mut recorded_item_after_tool_result = true;
        let mut provider_turn_failures: HashMap<String, ProviderTurnFailureState> = HashMap::new();
        let mut deferred_goal_turns: HashSet<String> = HashSet::new();
        let owned_watchdog =
            OwnedCodexWatchdog::spawn(host, run_db.clone(), run_id, session_id.clone());
        let progress_watchdog = owned_watchdog.state.clone();

        let init_event = TranscriptEvent {
            event_type: "system:init".to_string(),
            session_id: session_id.clone(),
            parent_tool_use_id: None,
            content: Some("Codex session started".to_string()),
            thinking: None,
            tool_name: None,
            tool_input: None,
            tool_uses: None,
            tool_use_id: None,
            tool_result: None,
            is_error: false,
            thinking_ms: None,
            queued_message_id: None,
            raw: None,
        };
        store_event(host, run_id, session_id.as_deref(), &init_event);

        for (ingress_index, msg) in notifications.iter().enumerate() {
            let received = (Instant::now(), chrono::Utc::now().timestamp());
            if !host
                .process_state
                .is_process_identity_current(&registration)
            {
                // Host shutdown removes the handle before its process's last
                // frames drain. Turns this reader bound still owe their usage;
                // whoever retired the registration settles their lifecycle.
                if account_retired_notification(
                    host,
                    &msg,
                    &mut owners,
                    &mut usage_accumulator,
                    &mut deferred_goal_turns,
                    &current_turn_id,
                    accounting_provider_id.as_deref(),
                    &registration,
                    ephemeral,
                ) && ephemeral
                {
                    break;
                }
                continue;
            }
            let retired_owner = owners
                .peek(accounting_provider_id.as_deref())
                .flatten()
                .is_some_and(|owner| owner.accounting_only());
            let already_frozen = match accounting_provider_id.as_deref() {
                Some(id) => owners.settled_usage.contains_key(id),
                None => owners.settled_initial_usage.is_some(),
            };
            if retired_owner && !already_frozen {
                owners.freeze_accounting(
                    accounting_provider_id.as_deref(),
                    std::mem::take(&mut usage_accumulator),
                );
                owned_watchdog.disarm_turn(accounting_provider_id.as_deref(), "host_retired_turn");
            }
            if answer_server_request(host.host.as_ref(), &msg) {
                continue;
            }
            let notification = Notification::parse(&msg);
            if let Notification::TurnStarted {
                turn_id: Some(turn_id),
            } = notification
            {
                let cached = current_turn_id.lock().ok().and_then(|id| id.clone());
                // A provider successor may enter after retirement or be deferred,
                // but a different start cannot rename a still-live delivery.
                if cached.as_deref().is_some_and(|id| id != turn_id)
                    && owners.accepts_content(
                        &host.process_state,
                        cached.as_deref(),
                        &current_turn_id,
                    )
                {
                    continue;
                }
            }
            // A tool call's completion outlives the gate below: a code-mode
            // cell keeps running after its turn ends, and its result belongs
            // to the Cairn turn the call started in. Everything else from a
            // turn that is no longer live is still dropped.
            // A call this reader saw start completes only under the turn it
            // started in, so a completion naming another turn (even the live
            // one) cannot take it away from its own.
            if let Notification::ItemCompleted { item, .. } = &notification {
                let id = is_tool_item(item)
                    .then(|| json_string(item.pointer("/id")))
                    .flatten();
                let named = notification_turn_id(&msg);
                let known = id.as_deref().and_then(|id| open_tool_calls.get(id));
                let mismatched = known.is_some_and(|call| call.provider_turn.as_deref() != named);
                if mismatched {
                    log::warn!(
                        "codex_late_tool_completion_dropped run={run_id} item_id={id:?} item_turn={named:?} current_turn={:?} reason=turn_mismatch",
                        current_turn_id.lock().ok().and_then(|id| id.clone()),
                    );
                    continue;
                }
            }
            if let Notification::ItemCompleted { item, .. } = &notification {
                if is_tool_item(item)
                    && !owners.accepts_content(
                        &host.process_state,
                        notification_turn_id(&msg),
                        &current_turn_id,
                    )
                {
                    let id = json_string(item.pointer("/id"));
                    let named = notification_turn_id(&msg);
                    let call = id.as_deref().and_then(|id| open_tool_calls.get(id));
                    match call {
                        Some(call) => {
                            let cairn_turn = call.cairn_turn.clone();
                            log::info!(
                                "codex_late_tool_completion_recorded run={run_id} item_id={id:?} provider_turn={named:?} cairn_turn={cairn_turn:?}"
                            );
                            record_tool_completion(
                                host,
                                emitter,
                                run_id,
                                session_id.as_deref(),
                                item,
                                &mut tool_output_chars,
                                &mut open_tool_calls,
                                Some(cairn_turn.as_deref()),
                            );
                        }
                        None => log::warn!(
                            "codex_late_tool_completion_dropped run={run_id} item_id={id:?} item_turn={named:?} current_turn={:?} reason=unknown_id",
                            current_turn_id.lock().ok().and_then(|id| id.clone()),
                        ),
                    }
                    continue;
                }
            }
            if matches!(
                notification,
                Notification::AgentMessageDelta { .. }
                    | Notification::ReasoningDelta { .. }
                    | Notification::ItemStarted { .. }
                    | Notification::ItemCompleted { .. }
                    | Notification::CommandOutputDelta { .. }
            ) && !owners.accepts_content(
                &host.process_state,
                notification_turn_id(&msg),
                &current_turn_id,
            ) {
                continue;
            }
            let retired_provider = notification_turn_id(&msg).is_some_and(|id| {
                owners.settled_usage.contains_key(id) || owners.seen.contains(id)
            });
            if !retired_provider {
                if let Ok(mut watchdog) = progress_watchdog.lock() {
                    watchdog
                        .observe_notification(notification_label(&notification), Instant::now());
                }
            }

            if terminal_tool_called_for_run(host, run_id)
                && matches!(
                    notification,
                    Notification::AgentMessageDelta { .. } | Notification::ReasoningDelta { .. }
                )
            {
                continue;
            }

            macro_rules! interrupt_terminal_tool_at_boundary {
                () => {
                    if !terminal_tool_suspended
                        && {
                            // Calls left open by an earlier turn do not hold
                            // this one's boundary.
                            let current = current_turn_id.lock().ok().and_then(|id| id.clone());
                            !open_tool_calls
                                .values()
                                .any(|call| call.provider_turn == current)
                        }
                        && terminal_tool_called_for_run(host, run_id)
                    {
                        log::info!(
                            "Terminal artifact/tool reached Codex tool boundary for run {}; pausing, interrupting, and warming",
                            &run_id[..run_id.len().min(8)]
                        );
                        let provider_id = current_turn_id.lock().ok().and_then(|id| id.clone());
                        let Some(boundary_owner) = owners.peek(provider_id.as_deref()) else { continue; };
                        if let Err(error) =
                            host.host.interrupt(&registration, boundary_owner.as_ref())
                        {
                            let evidence = format!(
                                "Codex terminal handoff refused because its goal could not be paused and its turn interrupted: {error}"
                            );
                            log::error!("{evidence} (run {run_id})");
                            if boundary_owner.as_ref().is_some_and(|owner| host.process_state.is_turn_owner_current(owner)) {
                                host.host.error(&evidence);
                            }
                            break;
                        }
                        terminal_tool_suspended = true;
                        finalize_streaming(
                            host, &run_db, emitter, &mut streaming_state, session_id.as_deref(),
                        );
                        if host.host.artifact_handoff(&registration, boundary_owner.as_ref()) {
                            // Keep P's aggregate AND cumulative baseline on its binding.
                            // S's first snapshot must use last, not a thread-total delta
                            // which may include P usage that has not arrived yet.
                            owners.freeze_accounting(provider_id.as_deref(), std::mem::take(&mut usage_accumulator));
                            owned_watchdog.disarm_turn(provider_id.as_deref(), "artifact_handoff");
                            crate::backends::codex::events::emit_codex_run_turn_completed(emitter, run_id);
                        }
                    }
                };
            }

            match notification {
                // Answered above, before the terminal-tool filter.
                Notification::ServerRequest { .. }
                | Notification::AuthTokensRefreshRequest { .. } => {}
                Notification::TurnStarted { turn_id } => {
                    if let Some(turn_id) = turn_id {
                        if !owners.claim_start(turn_id) {
                            continue;
                        }
                        if !ephemeral {
                            if is_deferred_goal_turn(&deferred_goal_turns, Some(turn_id)) {
                                continue;
                            }
                            match host.host.admit_goal_turn(turn_id, &registration) {
                                Ok(Some(GoalTurnAdmission::Deferred {
                                    predecessor_turn_id,
                                    fence,
                                })) => {
                                    log::info!(
                                        "Fencing Codex native goal turn {turn_id} {} Cairn turn {predecessor_turn_id}",
                                        fence.describe()
                                    );
                                    claim_deferred_goal_turn(&mut deferred_goal_turns, turn_id);
                                    continue;
                                }
                                Ok(Some(GoalTurnAdmission::Admitted { owner })) => {
                                    owners.initial = None;
                                    owners
                                        .owners
                                        .entry(turn_id.to_string())
                                        .or_insert(Some(owner));
                                }
                                Ok(Some(GoalTurnAdmission::Ignored)) => continue,
                                Ok(None) => {}
                                Err(error) => {
                                    let evidence = format!(
                                        "Codex native goal turn {turn_id} could not enter Cairn's turn lifecycle: {error}"
                                    );
                                    log::error!("{evidence}");
                                    if host
                                        .process_state
                                        .is_process_identity_current(&registration)
                                    {
                                        host.host.error(&evidence);
                                        let _ = host.host.watchdog_arm_failed(&evidence);
                                    }

                                    break;
                                }
                            }
                        }
                        if !owners.start(&host.process_state, turn_id) {
                            continue;
                        }
                        accounting_provider_id = Some(turn_id.to_string());
                        terminal_tool_suspended = false;
                        let cairn_turn = owners
                            .peek(Some(turn_id))
                            .flatten()
                            .map(|owner| owner.turn_id().to_string());
                        if let Err(error) = owned_watchdog.arm(turn_id, cairn_turn.as_deref()) {
                            let evidence = format!(
                                "Codex provider turn {turn_id} was interrupted because durable watchdog ownership could not be acquired: {error}"
                            );
                            log::error!("{evidence} (run {run_id})");
                            host.host.error(&evidence);
                            if let Err(terminalize_error) = host.host.watchdog_arm_failed(&evidence)
                            {
                                log::error!(
                                    "Failed to terminalize unowned Codex provider turn {turn_id} for run {run_id}: {terminalize_error}"
                                );
                            }
                            break;
                        }
                        if let Ok(mut guard) = current_turn_id.lock() {
                            *guard = Some(turn_id.to_string());
                        }
                    }
                    usage_accumulator.start_turn();
                }
                Notification::AgentMessageDelta { delta } => {
                    recorded_item_after_tool_result = true;
                    if let Ok(mut watchdog) = progress_watchdog.lock() {
                        watchdog.record_forward_progress(Instant::now());
                    }
                    if let Some(delta) = delta {
                        handle_agent_message_delta(
                            host,
                            &run_db,
                            emitter,
                            run_id,
                            session_id.as_deref(),
                            &mut streaming_state,
                            delta,
                        );
                    }
                }
                Notification::ReasoningDelta { delta } => {
                    recorded_item_after_tool_result = true;
                    if let Ok(mut watchdog) = progress_watchdog.lock() {
                        watchdog.record_forward_progress(Instant::now());
                    }
                    if let Some(text) = delta {
                        handle_reasoning_delta(
                            host,
                            &run_db,
                            emitter,
                            run_id,
                            session_id.as_deref(),
                            &mut streaming_state,
                            text,
                        );
                    }
                }
                Notification::ItemStarted { item } => {
                    if let Some(item_type) = item.get("type").and_then(|v| v.as_str()) {
                        match item_type {
                            "commandExecution" => {
                                finalize_streaming(
                                    host,
                                    &run_db,
                                    emitter,
                                    &mut streaming_state,
                                    session_id.as_deref(),
                                );
                                let tool_use_id = json_string(item.pointer("/id"))
                                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                                let new_tool = track_tool_call(
                                    &mut open_tool_calls,
                                    &owners,
                                    &msg,
                                    &tool_use_id,
                                );
                                if let Ok(mut watchdog) = progress_watchdog.lock() {
                                    let now = Instant::now();
                                    if new_tool && watchdog.retry.is_some() {
                                        watchdog.record_forward_progress(now);
                                    }
                                    watchdog.start_tool(tool_use_id.clone(), now);
                                }
                                let (command_display, command_vec) = extract_command_execution(
                                    item.pointer("/command").unwrap_or(&Value::Null),
                                );
                                let cwd =
                                    item.pointer("/cwd").and_then(|v| v.as_str()).unwrap_or(".");
                                let tool_input = serde_json::json!({
                                    "command": command_display,
                                    "commandArgs": command_vec,
                                    "cwd": cwd,
                                });
                                let event = TranscriptEvent {
                                    event_type: "assistant".to_string(),
                                    session_id: session_id.clone(),
                                    parent_tool_use_id: None,
                                    content: None,
                                    thinking: None,
                                    tool_name: None,
                                    tool_input: None,
                                    tool_uses: Some(vec![ToolUseInfo {
                                        id: tool_use_id,
                                        name: "bash".to_string(),
                                        input: tool_input,
                                    }]),
                                    tool_use_id: None,
                                    tool_result: None,
                                    is_error: false,
                                    thinking_ms: None,
                                    queued_message_id: None,
                                    raw: None,
                                };
                                store_event(host, run_id, session_id.as_deref(), &event);
                            }
                            "fileChange" => {
                                finalize_streaming(
                                    host,
                                    &run_db,
                                    emitter,
                                    &mut streaming_state,
                                    session_id.as_deref(),
                                );
                                let tool_use_id = json_string(item.pointer("/id"))
                                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                                let new_tool = track_tool_call(
                                    &mut open_tool_calls,
                                    &owners,
                                    &msg,
                                    &tool_use_id,
                                );
                                if let Ok(mut watchdog) = progress_watchdog.lock() {
                                    let now = Instant::now();
                                    if new_tool && watchdog.retry.is_some() {
                                        watchdog.record_forward_progress(now);
                                    }
                                    watchdog.start_tool(tool_use_id.clone(), now);
                                }
                                let mut tool_input = serde_json::json!({});
                                if let Value::Object(ref mut map) = tool_input {
                                    if let Some(changes) = item.pointer("/changes").cloned() {
                                        map.insert("changes".into(), changes);
                                    }
                                    if let Some(summary) = item.pointer("/summary").cloned() {
                                        map.insert("summary".into(), summary);
                                    }
                                }
                                let event = TranscriptEvent {
                                    event_type: "assistant".to_string(),
                                    session_id: session_id.clone(),
                                    parent_tool_use_id: None,
                                    content: None,
                                    thinking: None,
                                    tool_name: None,
                                    tool_input: None,
                                    tool_uses: Some(vec![ToolUseInfo {
                                        id: tool_use_id,
                                        name: "edit".to_string(),
                                        input: tool_input,
                                    }]),
                                    tool_use_id: None,
                                    tool_result: None,
                                    is_error: false,
                                    thinking_ms: None,
                                    queued_message_id: None,
                                    raw: None,
                                };
                                store_event(host, run_id, session_id.as_deref(), &event);
                            }
                            "mcpToolCall" => {
                                finalize_streaming(
                                    host,
                                    &run_db,
                                    emitter,
                                    &mut streaming_state,
                                    session_id.as_deref(),
                                );
                                let tool_use_id = json_string(item.pointer("/id"))
                                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                                let new_tool = track_tool_call(
                                    &mut open_tool_calls,
                                    &owners,
                                    &msg,
                                    &tool_use_id,
                                );
                                if let Ok(mut watchdog) = progress_watchdog.lock() {
                                    let now = Instant::now();
                                    if new_tool && watchdog.retry.is_some() {
                                        watchdog.record_forward_progress(now);
                                    }
                                    watchdog.start_tool(tool_use_id.clone(), now);
                                }
                                let server = item
                                    .pointer("/server")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("");
                                let tool_name =
                                    item.pointer("/tool").and_then(|v| v.as_str()).unwrap_or("");
                                let arguments =
                                    item.pointer("/arguments").cloned().unwrap_or(Value::Null);
                                let full_name = if server.is_empty() {
                                    tool_name.to_string()
                                } else {
                                    format!("mcp__{}__{}", server, tool_name)
                                };
                                let event = TranscriptEvent {
                                    event_type: "assistant".to_string(),
                                    session_id: session_id.clone(),
                                    parent_tool_use_id: None,
                                    content: None,
                                    thinking: None,
                                    tool_name: None,
                                    tool_input: None,
                                    tool_uses: Some(vec![ToolUseInfo {
                                        id: tool_use_id,
                                        name: full_name,
                                        input: arguments,
                                    }]),
                                    tool_use_id: None,
                                    tool_result: None,
                                    is_error: false,
                                    thinking_ms: None,
                                    queued_message_id: None,
                                    raw: None,
                                };
                                store_event(host, run_id, session_id.as_deref(), &event);
                            }
                            "reasoning" => {
                                if let Ok(mut watchdog) = progress_watchdog.lock() {
                                    watchdog.record_reasoning_item(true, Instant::now());
                                }
                            }
                            "contextCompaction" => {
                                if let Ok(mut watchdog) = progress_watchdog.lock() {
                                    watchdog.record_compaction_started(Instant::now());
                                }
                            }
                            _ => {
                                log::debug!("Unhandled Codex item/started type: {}", item_type);
                            }
                        }
                    }
                }
                Notification::ItemCompleted { item, .. } => {
                    if let Some(item_type) = item.get("type").and_then(|v| v.as_str()) {
                        match item_type {
                            "agentMessage" => {
                                if let Ok(mut watchdog) = progress_watchdog.lock() {
                                    watchdog.record_forward_progress(Instant::now());
                                }
                                if terminal_tool_called_for_run(host, run_id) {
                                    continue;
                                }
                                if let Some(text) = item.pointer("/text").and_then(|v| v.as_str()) {
                                    recorded_item_after_tool_result = true;
                                    finalize_agent_message(
                                        host,
                                        &run_db,
                                        emitter,
                                        run_id,
                                        session_id.as_deref(),
                                        &mut streaming_state,
                                        text,
                                    );
                                    last_agent_message_text = Some(text.to_string());
                                }
                            }
                            "commandExecution" | "fileChange" | "mcpToolCall" => {
                                let tool_use_id = record_tool_completion(
                                    host,
                                    emitter,
                                    run_id,
                                    session_id.as_deref(),
                                    item,
                                    &mut tool_output_chars,
                                    &mut open_tool_calls,
                                    None,
                                );
                                recorded_item_after_tool_result = false;
                                if let Ok(mut watchdog) = progress_watchdog.lock() {
                                    watchdog.complete_tool(tool_use_id.as_deref(), Instant::now());
                                }
                                interrupt_terminal_tool_at_boundary!();
                            }
                            "contextCompaction" => {
                                recorded_item_after_tool_result = true;
                                if let Some(event) =
                                    codex_compaction_event_from_completed_item(&msg)
                                {
                                    store_event(host, run_id, session_id.as_deref(), &event);
                                }
                            }
                            "reasoning" => {
                                if let Ok(mut watchdog) = progress_watchdog.lock() {
                                    watchdog.record_reasoning_item(false, Instant::now());
                                }
                            }
                            _ => {
                                log::debug!("Unhandled Codex item/completed type: {}", item_type);
                            }
                        }
                    }
                }
                Notification::TurnCompleted {
                    turn_id,
                    status,
                    error_info,
                } => {
                    let typed_overload = turn_id.is_some()
                        && status.is_failed()
                        && error_info == Some(CodexErrorInfo::ServerOverloaded);
                    let completed_provider_turn_id = turn_id_or_cached(turn_id, &current_turn_id);
                    clear_provider_turn_if_current(
                        completed_provider_turn_id.as_deref(),
                        &current_turn_id,
                        &progress_watchdog,
                    );
                    // Taken on every terminal notification, so a cause never
                    // outlives its turn: a turn that completed while its
                    // interrupt was in flight drops it here.
                    let interrupt_cause = completed_provider_turn_id
                        .as_deref()
                        .and_then(|id| host.host.take_interrupt_cause(id));
                    if consume_deferred_goal_terminal(
                        &mut deferred_goal_turns,
                        completed_provider_turn_id.as_deref(),
                    ) {
                        log::info!(
                            "Observed terminal notification for deferred Codex goal turn {:?}; predecessor remains authoritative",
                            completed_provider_turn_id
                        );
                        continue;
                    }
                    let Some(owner) = owners.accept(completed_provider_turn_id.as_deref()) else {
                        continue;
                    };
                    // Codex closed the turn over tool calls it has not completed.
                    // The host sets aside whatever of them is still open on its
                    // side; this line is the provider's half of that evidence.
                    // They stay tracked, so a completion that arrives later is
                    // still recorded on this turn.
                    let mut open: Vec<&String> = open_tool_calls
                        .iter()
                        .filter(|(_, call)| call.provider_turn == completed_provider_turn_id)
                        .map(|(id, _)| id)
                        .collect();
                    if !open.is_empty() {
                        open.sort();
                        log::info!(
                            "Codex turn {:?} completed with {} tool call(s) it never completed: {:?}",
                            completed_provider_turn_id,
                            open.len(),
                            open
                        );
                    }
                    if let Some(usage) = owners.take_accounting_only_usage(
                        completed_provider_turn_id.as_deref(),
                        owner.as_ref(),
                        accounting_provider_id.as_deref(),
                        &mut usage_accumulator,
                    ) {
                        host.host.complete(
                            codex_turn_completion(
                                status,
                                usage,
                                ephemeral,
                                ProviderInterruption {
                                    provider_turn_id: completed_provider_turn_id.clone(),
                                    provider_reason: Some(status.as_str().to_string()),
                                    cause: interrupt_cause,
                                },
                            ),
                            CodexTurnContext {
                                accounting_only: true,
                                owner,
                                process_identity: registration.clone(),
                                failure_disposition: TurnFailureDisposition::Unhandled,
                                fatal_cause: None,
                            },
                        );
                        continue;
                    }
                    if names_a_superseded_turn(turn_id, &current_turn_id) {
                        log::info!(
                            "Ignoring late turn/completed for superseded Codex turn {:?} on run {}",
                            turn_id,
                            run_id
                        );
                        continue;
                    }
                    owned_watchdog.disarm_turn(
                        completed_provider_turn_id.as_deref(),
                        "provider_turn_completed",
                    );
                    let owner_is_current = owner.as_ref().map_or_else(
                        || {
                            host.process_state
                                .is_untracked_busy_for_identity(&registration)
                                || ephemeral
                        },
                        |owner| host.process_state.is_turn_owner_current(owner),
                    );
                    if !owner_is_current {
                        continue;
                    }

                    // Publish provider terminality before finalization. Recovery
                    // may be waiting for this exact notification while the
                    // finalizer performs database and orchestration work.
                    log::info!(
                        "codex provider turn terminal notification observed: kind=turn/completed provider_turn_id={:?} observed_at_ms={}",
                        completed_provider_turn_id,
                        chrono::Utc::now().timestamp_millis()
                    );
                    // Disarm before Cairn's own completion bookkeeping, which
                    // marks the turn complete and parks the run warm. A lease
                    // still active in that window is claimable by a reconciler
                    // for a turn that has already ended.
                    // Schema-constrained call (CAIRN-2505): when the turn's final
                    // agent message is the native structured output, capture it as
                    // the return artifact server-side BEFORE the run finalizes.
                    // Self-guarding (a no-op for any run without an output
                    // contract) and idempotent (a no-op if the model also wrote
                    // cairn:~/return), so non-call turns and schema-less codex
                    // sessions are unaffected.
                    if owner_is_current && status == ProviderTurnStatus::Completed {
                        if let Some(value) = last_agent_message_text
                            .as_deref()
                            .and_then(|text| serde_json::from_str::<Value>(text).ok())
                        {
                            host.host.capture_output(value);
                        }
                    }
                    let failure_disposition = if status == ProviderTurnStatus::Completed {
                        if let Some(turn_id) = completed_provider_turn_id.as_deref() {
                            provider_turn_failures.remove(turn_id);
                        }
                        TurnFailureDisposition::Unhandled
                    } else if let Some(turn_id) = completed_provider_turn_id.as_deref() {
                        let state = provider_turn_failures
                            .entry(turn_id.to_string())
                            .or_default();
                        if owner_is_current
                            && status.is_failed()
                            && !typed_overload
                            && !state.terminalized
                            && state.capacity_message.is_some()
                        {
                            state.terminalized = host.host.capacity_failure(owner.as_ref());
                        }
                        if state.terminalized {
                            TurnFailureDisposition::AlreadyHandled
                        } else {
                            TurnFailureDisposition::Unhandled
                        }
                    } else {
                        TurnFailureDisposition::Unhandled
                    };
                    let completed_response_usage = usage_accumulator.last_response_usage();
                    if status == ProviderTurnStatus::Completed && !recorded_item_after_tool_result {
                        super::events::store_codex_zero_item_response_event(
                            host,
                            run_id,
                            session_id.as_deref(),
                            completed_provider_turn_id.as_deref(),
                            completed_response_usage.as_ref(),
                        );
                    }
                    finalize_streaming(
                        host,
                        &run_db,
                        emitter,
                        &mut streaming_state,
                        session_id.as_deref(),
                    );
                    let mut completion = codex_turn_completion(
                        status,
                        usage_accumulator.take_turn_usage(),
                        ephemeral,
                        ProviderInterruption {
                            provider_turn_id: completed_provider_turn_id.clone(),
                            provider_reason: Some(status.as_str().to_string()),
                            cause: interrupt_cause,
                        },
                    );
                    if typed_overload && owner.is_some() {
                        completion.outcome = SessionTurnOutcome::ServerOverloaded;
                    }
                    host.host.complete(
                        completion,
                        CodexTurnContext {
                            accounting_only: false,
                            owner,
                            process_identity: registration.clone(),
                            failure_disposition,
                            // A provider status names no cause. A fatal error
                            // reported before it already ended this turn and
                            // carried its own.
                            fatal_cause: None,
                        },
                    );
                    // A pooled call is a single one-shot turn: its turn/completed
                    // is terminal, so stop consuming and let the thread exit.
                    if ephemeral {
                        break;
                    }
                }
                Notification::TurnAborted { turn_id, reason } => {
                    let aborted_provider_turn_id = turn_id_or_cached(turn_id, &current_turn_id);
                    let interrupt_cause = aborted_provider_turn_id
                        .as_deref()
                        .and_then(|id| host.host.take_interrupt_cause(id));
                    if consume_deferred_goal_terminal(
                        &mut deferred_goal_turns,
                        aborted_provider_turn_id.as_deref(),
                    ) {
                        clear_provider_turn_if_current(
                            aborted_provider_turn_id.as_deref(),
                            &current_turn_id,
                            &progress_watchdog,
                        );
                        log::info!(
                            "Observed abort for deferred Codex goal turn {:?}; predecessor remains authoritative",
                            aborted_provider_turn_id
                        );
                        continue;
                    }
                    clear_provider_turn_if_current(
                        aborted_provider_turn_id.as_deref(),
                        &current_turn_id,
                        &progress_watchdog,
                    );
                    let Some(owner) = owners.accept(aborted_provider_turn_id.as_deref()) else {
                        continue;
                    };
                    if let Some(usage) = owners.take_accounting_only_usage(
                        aborted_provider_turn_id.as_deref(),
                        owner.as_ref(),
                        accounting_provider_id.as_deref(),
                        &mut usage_accumulator,
                    ) {
                        host.host.complete(
                            codex_turn_completion(
                                ProviderTurnStatus::from_abort_reason(reason),
                                usage,
                                ephemeral,
                                ProviderInterruption {
                                    provider_turn_id: aborted_provider_turn_id.clone(),
                                    provider_reason: Some(reason.to_string()),
                                    cause: interrupt_cause,
                                },
                            ),
                            CodexTurnContext {
                                accounting_only: true,
                                owner,
                                process_identity: registration.clone(),
                                failure_disposition: TurnFailureDisposition::Unhandled,
                                fatal_cause: None,
                            },
                        );
                        continue;
                    }
                    if names_a_superseded_turn(turn_id, &current_turn_id) {
                        log::info!(
                            "Ignoring late turn/aborted for superseded Codex turn {:?} on run {}",
                            turn_id,
                            run_id
                        );
                        continue;
                    }
                    owned_watchdog
                        .disarm_turn(aborted_provider_turn_id.as_deref(), "provider_turn_aborted");
                    if owner
                        .as_ref()
                        .is_some_and(|owner| !host.process_state.is_turn_owner_current(owner))
                    {
                        continue;
                    }
                    // Interrupt acknowledgement is the terminal notification,
                    // not completion of Cairn's downstream finalization.
                    log::info!(
                        "codex provider turn terminal notification observed: kind=turn/aborted provider_turn_id={:?} observed_at_ms={}",
                        aborted_provider_turn_id,
                        chrono::Utc::now().timestamp_millis()
                    );
                    let status = ProviderTurnStatus::from_abort_reason(reason);
                    if status == ProviderTurnStatus::Interrupted {
                        log::info!(
                            "codex turn aborted ({}), handling interrupt: run={} provider_turn_id={:?} cause={:?}",
                            reason,
                            run_id,
                            aborted_provider_turn_id,
                            interrupt_cause.as_ref().map(InterruptCause::as_str)
                        );
                    }
                    finalize_streaming(
                        host,
                        &run_db,
                        emitter,
                        &mut streaming_state,
                        session_id.as_deref(),
                    );
                    host.host.complete(
                        codex_turn_completion(
                            status,
                            usage_accumulator.take_turn_usage(),
                            ephemeral,
                            ProviderInterruption {
                                provider_turn_id: aborted_provider_turn_id.clone(),
                                provider_reason: Some(reason.to_string()),
                                cause: interrupt_cause,
                            },
                        ),
                        CodexTurnContext {
                            accounting_only: false,
                            owner,
                            process_identity: registration.clone(),
                            failure_disposition: TurnFailureDisposition::Unhandled,
                            fatal_cause: None,
                        },
                    );
                    if let Some(turn_id) = aborted_provider_turn_id.as_deref() {
                        provider_turn_failures.remove(turn_id);
                    }
                    // A pooled call's aborted turn is terminal (killed or
                    // failed): stop consuming and exit the thread.
                    if ephemeral {
                        break;
                    }
                }
                Notification::Error {
                    turn_id,
                    message,
                    will_retry,
                    error_info,
                    thread_id,
                } => {
                    if will_retry {
                        let Some(id) = turn_id else { continue };
                        if is_deferred_goal_turn(&deferred_goal_turns, Some(id))
                            || !owners.accepts_content(
                                &host.process_state,
                                Some(id),
                                &current_turn_id,
                            )
                            || !retry_thread_matches(
                                &host.process_state,
                                run_id,
                                session_id.as_deref(),
                                thread_id,
                            )
                        {
                            continue;
                        }
                        let Some(owner) = owners.peek(Some(id)).flatten() else {
                            continue;
                        };
                        let category = if error_info == Some(CodexErrorInfo::ServerOverloaded) {
                            WatchdogRetryCategory::ServerOverloaded
                        } else {
                            WatchdogRetryCategory::Unknown
                        };
                        match owned_watchdog.announce_retry(
                            id,
                            &owner,
                            ingress_index as i64 + 1,
                            category,
                            received,
                        ) {
                            Ok(Some((event_id, deadline))) => {
                                if category == WatchdogRetryCategory::Unknown
                                    && message.is_some_and(is_selected_model_capacity_error)
                                {
                                    provider_turn_failures
                                        .entry(id.to_owned())
                                        .or_default()
                                        .capacity_message = message.map(normalize_capacity_error);
                                }
                                super::events::store_codex_retry_event(
                                    host,
                                    &owner,
                                    session_id.as_deref(),
                                    &event_id,
                                    id,
                                    category,
                                    deadline,
                                );
                            }
                            Ok(None) => {}
                            Err(error) => log::error!(
                                "Failed to renew Codex retry lease for {run_id}: {error}"
                            ),
                        }
                        continue;
                    }
                    let typed_overload = error_info == Some(CodexErrorInfo::ServerOverloaded);
                    if typed_overload
                        && (turn_id.is_none()
                            || !retry_thread_matches(
                                &host.process_state,
                                run_id,
                                session_id.as_deref(),
                                thread_id,
                            ))
                    {
                        continue;
                    }
                    let error_provider_turn_id = turn_id_or_cached(turn_id, &current_turn_id);
                    let message = message.unwrap_or("Unknown Codex error");
                    if is_deferred_goal_turn(
                        &deferred_goal_turns,
                        error_provider_turn_id.as_deref(),
                    ) {
                        log::info!(
                            "Ignoring provider error for deferred Codex goal turn {:?}: {}",
                            error_provider_turn_id,
                            message
                        );
                        continue;
                    }
                    {
                        let Some(owner) = owners.accept(error_provider_turn_id.as_deref()) else {
                            continue;
                        };
                        if let Some(usage) = owners.take_accounting_only_usage(
                            error_provider_turn_id.as_deref(),
                            owner.as_ref(),
                            accounting_provider_id.as_deref(),
                            &mut usage_accumulator,
                        ) {
                            host.host.complete(
                                codex_turn_completion(
                                    ProviderTurnStatus::Other("error"),
                                    usage,
                                    ephemeral,
                                    ProviderInterruption {
                                        provider_turn_id: error_provider_turn_id.clone(),
                                        provider_reason: Some("error".to_string()),
                                        cause: None,
                                    },
                                ),
                                CodexTurnContext {
                                    accounting_only: true,
                                    owner,
                                    process_identity: registration.clone(),
                                    failure_disposition: TurnFailureDisposition::Unhandled,
                                    fatal_cause: None,
                                },
                            );
                            continue;
                        }
                        if names_a_superseded_turn(turn_id, &current_turn_id) {
                            log::info!(
                                "Ignoring late fatal error for superseded Codex turn {:?} on run {}: {}",
                                turn_id,
                                run_id,
                                message
                            );
                            continue;
                        }
                        owned_watchdog
                            .disarm_turn(error_provider_turn_id.as_deref(), "provider_turn_error");
                        if owner
                            .as_ref()
                            .is_some_and(|owner| !host.process_state.is_turn_owner_current(owner))
                        {
                            continue;
                        }

                        let already_terminalized = error_provider_turn_id
                            .as_ref()
                            .and_then(|turn_id| provider_turn_failures.get(turn_id))
                            .is_some_and(|state| state.terminalized);
                        if already_terminalized {
                            continue;
                        }
                        if typed_overload && owner.is_some() {
                            finalize_streaming(
                                host,
                                &run_db,
                                emitter,
                                &mut streaming_state,
                                session_id.as_deref(),
                            );
                            let mut completion = codex_turn_completion(
                                ProviderTurnStatus::Other("error"),
                                usage_accumulator.take_turn_usage(),
                                ephemeral,
                                ProviderInterruption::default(),
                            );
                            completion.outcome = SessionTurnOutcome::ServerOverloaded;
                            host.host.complete(
                                completion,
                                CodexTurnContext {
                                    accounting_only: false,
                                    owner,
                                    process_identity: registration.clone(),
                                    failure_disposition: TurnFailureDisposition::Unhandled,
                                    fatal_cause: None,
                                },
                            );
                            if ephemeral {
                                break;
                            }
                            continue;
                        }
                        if is_selected_model_capacity_error(message) {
                            finalize_streaming(
                                host,
                                &run_db,
                                emitter,
                                &mut streaming_state,
                                session_id.as_deref(),
                            );
                            if host.host.capacity_failure(owner.as_ref()) {
                                host.host.complete(
                                    codex_turn_completion(
                                        ProviderTurnStatus::Other("error"),
                                        usage_accumulator.take_turn_usage(),
                                        ephemeral,
                                        ProviderInterruption::default(),
                                    ),
                                    CodexTurnContext {
                                        accounting_only: false,
                                        owner,
                                        process_identity: registration.clone(),
                                        failure_disposition: TurnFailureDisposition::AlreadyHandled,
                                        fatal_cause: None,
                                    },
                                );
                                if let Some(turn_id) = error_provider_turn_id {
                                    let state = provider_turn_failures.entry(turn_id).or_default();
                                    state.capacity_message =
                                        Some(normalize_capacity_error(message));
                                    state.terminalized = true;
                                }
                                if ephemeral {
                                    break;
                                }
                                continue;
                            }
                        }
                        log::error!("Codex fatal error: {}", message);
                        finalize_streaming(
                            host,
                            &run_db,
                            emitter,
                            &mut streaming_state,
                            session_id.as_deref(),
                        );
                        if owner
                            .as_ref()
                            .is_some_and(|owner| !host.process_state.is_turn_owner_current(owner))
                        {
                            continue;
                        }
                        let fatal_cause = format!("Codex error: {}", message);
                        host.host.error(&fatal_cause);

                        if let Some(turn_id) = error_provider_turn_id.as_deref() {
                            // The turn is over; a cause recorded for it has
                            // nothing left to attribute.
                            host.host.take_interrupt_cause(turn_id);
                        }
                        host.host.complete(
                            codex_turn_completion(
                                ProviderTurnStatus::Other("error"),
                                usage_accumulator.take_turn_usage(),
                                ephemeral,
                                ProviderInterruption::default(),
                            ),
                            CodexTurnContext {
                                accounting_only: false,
                                owner,
                                process_identity: registration.clone(),
                                failure_disposition: TurnFailureDisposition::DiagnosticRecorded,
                                fatal_cause: Some(fatal_cause),
                            },
                        );
                        if let Some(turn_id) = error_provider_turn_id {
                            provider_turn_failures
                                .entry(turn_id)
                                .or_default()
                                .terminalized = true;
                        }
                        // A pooled call's fatal error is terminal: exit the thread.
                        if ephemeral {
                            break;
                        }
                    }
                }
                Notification::TokenUsageUpdated { params } => {
                    if let Some(params) = params {
                        let usage_id = notification_turn_id(&msg)
                            .map(str::to_string)
                            .or_else(|| current_turn_id.lock().ok().and_then(|id| id.clone()));
                        let detached = match usage_id.as_deref() {
                            Some(id) => owners.settled_usage.get_mut(id),
                            None => owners.settled_initial_usage.as_mut(),
                        };
                        if let Some(accumulator) = detached {
                            accumulator.observe(params);
                            // Accounting for a settled binding cannot alter the live gauge
                            // or move the active provider turn's cumulative baseline.
                            continue;
                        }
                        if let Some(id) = usage_id.as_deref() {
                            let current = current_turn_id.lock().ok().and_then(|id| id.clone());
                            if current.as_deref() != Some(id) || owners.seen.contains(id) {
                                continue;
                            }
                        }
                        let model = host.process_state.get_model(run_id);
                        if let Some(state) = codex_context_tokens_from_notification(
                            &host.process_state,
                            params,
                            run_id,
                            session_id.clone(),
                            backend_key.clone(),
                            model,
                            chrono::Utc::now().timestamp(),
                        ) {
                            usage_accumulator.observe(params);
                            host.host.context_snapshot(state);
                        }
                    }
                }
                Notification::RateLimitsUpdated { rate_limits } => {
                    if let Some(snapshot) =
                        codex_rate_limit_snapshot_from_value(rate_limits.clone())
                    {
                        host.host.account_usage(snapshot);
                    }
                }
                Notification::CommandOutputDelta { item_id, delta } => {
                    let output_chars = if item_id.is_empty() {
                        0
                    } else {
                        let count = tool_output_chars.entry(item_id.to_string()).or_insert(0);
                        *count += delta.chars().count() as i32;
                        *count
                    };
                    emit_codex_command_output_delta(emitter, run_id, item_id, delta, output_chars);
                    if let Ok(mut watchdog) = progress_watchdog.lock() {
                        if watchdog.retry.is_none() {
                            watchdog.record_forward_progress(Instant::now());
                        }
                    }
                }
                Notification::Ignored { .. } => {}
                Notification::Unknown { method } => {
                    log::debug!("Unhandled Codex notification: {:?}", method);
                }
            }
        }

        owned_watchdog.disarm("notification_stream_closed");
        if host
            .process_state
            .is_process_identity_current(&registration)
        {
            finalize_streaming(
                host,
                &run_db,
                emitter,
                &mut streaming_state,
                session_id.as_deref(),
            );
        }

        // Pooled ephemeral call: drop this call's routing entries so the pool no
        // longer maps its threadId. Idempotent with crash teardown (which fails
        // in-flight calls and drops the whole pool). Reached whether the reader
        // broke on a terminal turn or the channel closed under it.
        host.host.reader_closed();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn reported_window_sizes_results_without_a_catalog_model() {
        use crate::agent_process::process::RunHandle;
        let process_state = AgentProcessState::default();
        process_state
            .processes
            .lock()
            .unwrap()
            .register("r".into(), RunHandle::test_handle(Some("s"), Some("j")));
        for model in [None, Some("not-in-the-catalog".to_string())] {
            let snapshot = codex_context_tokens_from_notification(
                &process_state,
                &json!({"tokenUsage": {
                    "last": {"inputTokens": 100, "outputTokens": 10},
                    "modelContextWindow": 272_000
                }}),
                "r",
                Some("s".to_string()),
                "codex".to_string(),
                model,
                1,
            )
            .unwrap();
            assert_eq!(snapshot.context_window, Some(272_000));
            let (_, window) = process_state.reported_model_and_window("r");
            assert_eq!(window, Some(272_000));
            assert_eq!(
                cairn_common::delivery::window_share_delivery_bytes(window),
                68_000
            );
        }
    }

    #[test]
    fn reader_completion_keeps_predecessor_and_consumes_provider_identity_once() {
        use crate::agent_process::process::RunHandle;
        let state = AgentProcessState::default();
        let mut handle = RunHandle::test_handle(Some("s"), Some("j"));
        handle.begin_turn("first");
        state.processes.lock().unwrap().register("r".into(), handle);
        let identity = state.capture_process_identity("r").unwrap();
        let mut owners =
            CodexReaderOwners::new(&state, identity, &Mutex::new(Some("p1".to_string())), false);
        assert!(owners.claim_start("p1"));
        assert!(state.begin_turn("r", "second"));
        assert!(
            !owners.claim_start("p1"),
            "a bound start cannot re-enter admission after the successor attaches"
        );
        let first = owners.accept(Some("p1")).unwrap().unwrap();
        assert_eq!(first.turn_id(), "first");
        assert!(!state.is_turn_owner_current(&first));
        assert!(owners.accept(Some("p1")).is_none());
        assert!(!owners.start(&state, "p1"));
        assert!(owners.start(&state, "p2"));
        assert_eq!(
            owners.accept(Some("p2")).unwrap().unwrap().turn_id(),
            "second"
        );
        assert!(owners.accept(Some("unknown")).is_none());
    }

    #[test]
    fn reader_binding_follows_only_authorized_inline_rotations() {
        use crate::agent_process::process::RunHandle;
        let state = AgentProcessState::default();
        let mut handle = RunHandle::test_handle(Some("s"), Some("j"));
        handle.begin_turn("first");
        state.processes.lock().unwrap().register("r".into(), handle);
        let identity = state.capture_process_identity("r").unwrap();
        let mut owners = CodexReaderOwners::new(&state, identity.clone(), &Mutex::new(None), false);
        let original = state.capture_turn_owner("r", "first").unwrap();
        assert!(owners.start(&state, "p1"));
        let second = state.rotate_turn_if_owned(&original, "second").unwrap();
        let third = state.rotate_turn_if_owned(&second, "third").unwrap();
        assert_eq!(owners.peek(Some("p1")).unwrap().unwrap(), third);
        // An unnamed initial binding follows the same explicit authorization.
        let mut initial = CodexReaderOwners::new(&state, identity, &Mutex::new(None), false);
        let fourth = state.rotate_turn_if_owned(&third, "fourth").unwrap();
        assert_eq!(owners.accept(Some("p1")).unwrap().unwrap(), fourth);
        assert!(owners.accept(Some("p1")).is_none());
        assert!(!owners.claim_start("p1"));
        assert!(state
            .rotate_turn_if_owned(&fourth, "after-terminal")
            .is_none());
        assert!(state.retire_turn_accounting_if_owned(&fourth));
        assert!(initial.peek(None).unwrap().unwrap().accounting_only());
        let accepted_initial = initial.accept(None).unwrap().unwrap();
        assert_eq!(accepted_initial, fourth);
        assert!(accepted_initial.accounting_only());
        assert!(initial.accept(None).is_none());
        state.begin_turn("r", "new-provider");
        assert!(initial.start(&state, "p2"));
        let new_provider = initial.peek(Some("p2")).unwrap().unwrap();
        assert_eq!(new_provider.turn_id(), "new-provider");
        assert!(!new_provider.accounting_only());
        assert_eq!(original.resolve_provider_owner(), fourth);
        assert!(!state.is_turn_owner_current(&fourth));
        assert!(state.is_turn_owner_current(&new_provider));
        assert_eq!(initial.accept(Some("p2")).unwrap().unwrap(), new_provider);
        assert!(initial.accept(Some("p2")).is_none());
    }

    #[test]
    fn reader_terminal_acceptance_prevents_late_inline_rotation() {
        use crate::agent_process::process::RunHandle;
        for named in [false, true] {
            let state = AgentProcessState::default();
            let mut handle = RunHandle::test_handle(Some("s"), Some("j"));
            handle.begin_turn("first");
            state.processes.lock().unwrap().register("r".into(), handle);
            let identity = state.capture_process_identity("r").unwrap();
            let original = state.capture_turn_owner("r", "first").unwrap();
            let mut owners = CodexReaderOwners::new(&state, identity, &Mutex::new(None), false);
            if named {
                assert!(owners.start(&state, "p1"));
            }
            assert!(state.yield_for_host_if_owned(&original));
            let id = named.then_some("p1");
            let accepted = owners.accept(id).unwrap().unwrap();
            assert_eq!(accepted, original);
            assert!(state.rotate_turn_if_owned(&original, "too-late").is_none());
            assert!(state.is_awaiting_host("r", Some("first")));
            assert!(owners.accept(id).is_none());
            assert!(state.transition_to_warm_if_owned(&accepted));
            assert!(state.is_warm("r"));
        }
    }

    #[test]
    fn reader_cannot_bind_a_replacement_registration() {
        use crate::agent_process::process::RunHandle;
        let state = AgentProcessState::default();
        let mut handle = RunHandle::test_handle(Some("s"), Some("j"));
        handle.begin_turn("first");
        state.processes.lock().unwrap().register("r".into(), handle);
        let identity = state.capture_process_identity("r").unwrap();
        let mut owners = CodexReaderOwners::new(&state, identity, &Mutex::new(None), false);
        let mut replacement = RunHandle::test_handle(Some("s"), Some("j"));
        replacement.begin_turn("replacement");
        state
            .processes
            .lock()
            .unwrap()
            .register("r".into(), replacement);
        assert!(!owners.start(&state, "p2"));
        assert!(owners.accept(Some("p2")).is_none());
        assert_eq!(
            state.get_current_turn_id("r").as_deref(),
            Some("replacement")
        );
    }

    #[test]
    fn completion_report_preserves_unknown_status_and_usage_without_host_policy() {
        for ephemeral in [false, true] {
            for (status, expected) in [
                ("completed", SessionTurnOutcome::Completed),
                (
                    "interrupted",
                    SessionTurnOutcome::Interrupted(ProviderInterruption {
                        provider_turn_id: Some("provider-turn".into()),
                        provider_reason: Some("interrupted".into()),
                        cause: Some(InterruptCause::WatchdogPostTool),
                    }),
                ),
                (
                    "new_provider_failure",
                    SessionTurnOutcome::Failed {
                        status: "new_provider_failure".into(),
                    },
                ),
            ] {
                let usage = serde_json::from_value(json!({"input_tokens": 11, "output_tokens": 7, "cache_read_input_tokens": 3, "cache_creation_input_tokens": 2, "output_tokens_details": {"thinking_tokens": 5}})).unwrap();
                let report = codex_turn_completion(
                    ProviderTurnStatus::from_wire(status),
                    Some(usage),
                    ephemeral,
                    ProviderInterruption {
                        provider_turn_id: Some("provider-turn".into()),
                        provider_reason: Some(status.into()),
                        cause: Some(InterruptCause::WatchdogPostTool),
                    },
                );
                assert_eq!(report.outcome, expected);
                assert_eq!(
                    report.usage,
                    TokenCounts {
                        input: Some(11),
                        output: Some(7),
                        cache_read: Some(3),
                        cache_create: Some(2),
                        thinking: Some(5)
                    }
                );
            }
        }
    }
    /// cairn/6410: after one expiry the run's worker must still tend the next
    /// turn's lease. It used to stop at its first expiry, so on a run whose
    /// recovery kept the process every later lease sat at its arming values, no
    /// progress, phase or heartbeat ever persisted, until the periodic
    /// reconciler claimed it.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_worker_keeps_tending_the_run_after_an_expiry() {
        use crate::runs::watchdog_ledger::{
            arm_watchdog, get_watchdog_lease, NewWatchdogLease, WatchdogIdentity,
            WatchdogLeaseState, WatchdogPhase,
        };
        let dir = tempfile::tempdir().unwrap().keep();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(dir.join("worker.db"))
                .await
                .unwrap(),
        );
        db.execute_batch(
            "INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at)
               VALUES ('session', 'chat', 'codex', 'open', 1, 1, 1);
             INSERT INTO runs (id, status, session_id, created_at, updated_at, start_mode)
               VALUES ('run', 'live', 'session', 1, 1, 'new');",
        )
        .await
        .unwrap();
        let lease_for = |provider_turn_id: &str, generation: &str| WatchdogIdentity {
            run_id: "run".into(),
            session_id: "session".into(),
            provider_turn_id: provider_turn_id.into(),
            generation: generation.into(),
        };
        let arm = |identity: WatchdogIdentity| {
            let db = db.clone();
            async move {
                assert!(arm_watchdog(
                    &db,
                    NewWatchdogLease {
                        identity,
                        runner_boot_id: "boot".into(),
                        phase: WatchdogPhase::ProviderProgress,
                        phase_deadline_at: 400,
                        now: 100,
                    },
                    Uuid::new_v4().to_string(),
                )
                .await
                .unwrap());
            }
        };

        let first = lease_for("provider-1", "generation-1");
        arm(first.clone()).await;
        let state = Mutex::new(CodexTurnProgressWatchdog::new(
            Duration::from_millis(1),
            Duration::from_millis(1),
        ));
        state
            .lock()
            .unwrap()
            .start_turn("provider-1", Instant::now() - Duration::from_secs(1));
        let identity = Mutex::new(Some(first.clone()));
        let mut worker = WatchdogWorker::default();
        let mut recovered = Vec::new();

        assert_eq!(
            worker.tick(&state, &identity, &db, |id, _| recovered.push(id.clone())),
            WorkerTick::Continue
        );
        assert_eq!(recovered, vec![first.clone()]);
        assert_eq!(
            get_watchdog_lease(&db, "run", "session", "provider-1")
                .await
                .unwrap()
                .unwrap()
                .state,
            WatchdogLeaseState::Expired
        );
        // A further poll on the expired lease leaves it to its recovery.
        assert_eq!(
            worker.tick(&state, &identity, &db, |id, _| recovered.push(id.clone())),
            WorkerTick::Continue
        );
        assert_eq!(recovered.len(), 1);

        // Recovery kept the process, and the provider starts the next turn.
        let second = lease_for("provider-2", "generation-2");
        arm(second.clone()).await;
        *identity.lock().unwrap() = Some(second);
        {
            let mut guard = state.lock().unwrap();
            guard.general_timeout = Duration::from_secs(3600);
            guard.post_tool_timeout = Duration::from_secs(3600);
            guard.start_turn("provider-2", Instant::now());
            guard.start_tool("write-call".into(), Instant::now());
        }
        assert_eq!(
            worker.tick(&state, &identity, &db, |id, _| recovered.push(id.clone())),
            WorkerTick::Continue
        );
        let lease = get_watchdog_lease(&db, "run", "session", "provider-2")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(lease.state, WatchdogLeaseState::Active);
        assert_eq!(lease.phase, WatchdogPhase::ToolOutstanding);
        assert!(
            lease.last_provider_progress_at > 100,
            "the next turn's progress reaches its lease: {lease:?}"
        );
        assert_eq!(recovered.len(), 1);
    }
    #[test]
    fn context_compaction_event_only_comes_from_completed_item() {
        let started = json!({
            "method": "item/started",
            "params": {
                "item": {
                    "id": "compact-1",
                    "type": "contextCompaction",
                    "previousContextWindow": 200_000
                }
            }
        });
        let completed = json!({
            "method": "item/completed",
            "params": {
                "item": {
                    "id": "compact-1",
                    "type": "contextCompaction",
                    "previousContextWindow": 200_000
                }
            }
        });

        let events: Vec<_> = [&started, &completed]
            .into_iter()
            .filter_map(codex_compaction_event_from_completed_item)
            .collect();

        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert_eq!(event.event_type, "system:compact_boundary");
        assert_eq!(
            event.raw.as_ref().unwrap()["compaction"],
            completed.pointer("/params/item").unwrap().clone()
        );
    }
    #[test]
    fn announced_codex_retry_uses_receipt_deadlines_and_one_episode_cap() {
        let start = Instant::now();
        let mut watchdog = CodexTurnProgressWatchdog::new(
            CODEX_TURN_NO_PROGRESS_TIMEOUT,
            CODEX_POST_TOOL_SILENCE_TIMEOUT,
        );
        let elapsed = |seconds| start + Duration::from_secs(seconds);
        let renew = |watchdog: &mut CodexTurnProgressWatchdog, seconds| {
            let now = elapsed(seconds);
            let retry = watchdog.next_retry(now, 100 + seconds as i64);
            let phase = if watchdog.outstanding_tool_ids.is_empty() {
                CodexTurnWatchdogPhase::ProviderProgress
            } else {
                CodexTurnWatchdogPhase::ToolOutstanding
            };
            watchdog.apply_retry(retry, phase, now);
        };

        watchdog.start_turn("turn", start);
        watchdog.start_tool("tool".into(), elapsed(1));
        renew(&mut watchdog, 2);
        assert!(watchdog.outstanding_tool_ids.contains("tool"));
        assert!(watchdog.complete_tool(Some("tool"), elapsed(3)));
        assert!(watchdog.expired(elapsed(302)).is_none());
        watchdog.observe_notification("warning", elapsed(349));
        assert!(watchdog.expired(elapsed(351)).is_none());
        assert!(watchdog.expired(elapsed(601)).is_none());
        assert!(watchdog.expired(elapsed(602)).is_some());

        watchdog.start_turn("successor", start);
        renew(&mut watchdog, 2);
        for seconds in [500, 1000, 1500, 2000, 2500, 3000, 3500] {
            renew(&mut watchdog, seconds);
        }
        assert_eq!(watchdog.deadline_at(elapsed(3500), 3600), Some(3702));
        assert!(watchdog.expired(elapsed(3601)).is_none());
        assert!(watchdog.expired(elapsed(3602)).is_some());

        watchdog.start_turn("next", start);
        renew(&mut watchdog, 1);
        watchdog.record_forward_progress(elapsed(351));
        assert!(watchdog.retry.is_none());
        assert!(watchdog.expired(elapsed(650)).is_none());
        assert!(watchdog.expired(elapsed(651)).is_some());
    }

    #[test]
    fn turn_progress_watchdog_uses_phase_deadlines_and_fires_once_after_jump() {
        let start = Instant::now();
        let general = Duration::from_secs(10);
        let mut watchdog = CodexTurnProgressWatchdog::new(general, Duration::from_secs(3));
        watchdog.start_turn("turn-1", start);

        assert_eq!(
            watchdog.expired(start + general - Duration::from_millis(1)),
            None
        );
        let expiry = watchdog
            .expired(start + general + Duration::from_secs(20))
            .expect("elapsed jump expires once");
        assert_eq!(expiry.turn_id, "turn-1");
        assert_eq!(expiry.phase, CodexTurnWatchdogPhase::ProviderProgress);
        assert_eq!(watchdog.expired(start + Duration::from_secs(31)), None);
    }
    #[test]
    fn exact_tool_ids_hold_the_watchdog_until_every_tool_completes() {
        let start = Instant::now();
        let mut watchdog =
            CodexTurnProgressWatchdog::new(Duration::from_secs(10), Duration::from_secs(3));
        watchdog.start_turn("turn-1", start);
        watchdog.start_tool("tool-1".to_string(), start);
        watchdog.start_tool("tool-2".to_string(), start);

        assert_eq!(watchdog.expired(start + Duration::from_secs(60)), None);
        assert!(watchdog.complete_tool(Some("tool-1"), start + Duration::from_secs(60)));
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ToolOutstanding);
        assert_eq!(watchdog.expired(start + Duration::from_secs(90)), None);
        assert!(watchdog.complete_tool(Some("tool-2"), start + Duration::from_secs(90)));
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::PostToolContinuation);
        assert_eq!(
            watchdog
                .expired(start + Duration::from_secs(93))
                .unwrap()
                .phase,
            CodexTurnWatchdogPhase::PostToolContinuation
        );
    }
    #[test]
    fn unmatched_completion_preserves_known_outstanding_tools() {
        let start = Instant::now();
        let mut watchdog =
            CodexTurnProgressWatchdog::new(Duration::from_secs(10), Duration::from_secs(3));
        watchdog.start_turn("turn-1", start);
        watchdog.start_tool("started-id".to_string(), start);

        assert!(!watchdog.complete_tool(Some("different-id"), start + Duration::from_secs(1)));
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ToolOutstanding);
        assert_eq!(watchdog.expired(start + Duration::from_secs(60)), None);
    }
    #[test]
    fn only_provider_continuation_leaves_post_tool_phase() {
        let start = Instant::now();
        let mut watchdog =
            CodexTurnProgressWatchdog::new(Duration::from_secs(10), Duration::from_secs(3));
        watchdog.start_turn("turn-1", start);
        watchdog.start_tool("tool-1".to_string(), start);
        watchdog.complete_tool(Some("tool-1"), start + Duration::from_secs(1));

        watchdog.record_forward_progress(start + Duration::from_secs(2));
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ProviderProgress);
        assert_eq!(watchdog.expired(start + Duration::from_secs(11)), None);
        assert_eq!(
            watchdog
                .expired(start + Duration::from_secs(12))
                .unwrap()
                .phase,
            CodexTurnWatchdogPhase::ProviderProgress
        );
    }
    /// cairn/4634: a completed read, then the model reasons. Codex shows that
    /// reasoning only as `reasoning` item boundaries (summaries are off), and
    /// the post-tool window would cut it off. A reasoning item moves the turn
    /// back to the general timeout.
    #[test]
    fn a_reasoning_item_after_a_completed_read_holds_the_turn_past_the_post_tool_window() {
        let start = Instant::now();
        let general = Duration::from_secs(300);
        let post_tool = CODEX_POST_TOOL_SILENCE_TIMEOUT;
        let mut watchdog = CodexTurnProgressWatchdog::new(general, post_tool);
        watchdog.start_turn("turn-1", start);
        assert_eq!(
            watchdog.start_host_call("read-1", start),
            Some("turn-1".into())
        );
        let read_done = start + Duration::from_secs(1);
        assert!(watchdog.complete_host_call("read-1", "turn-1", read_done));
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::PostToolContinuation);

        let reasoning = read_done + Duration::from_secs(3);
        watchdog.record_reasoning_item(true, reasoning);
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ProviderProgress);
        assert_eq!(watchdog.expired(read_done + Duration::from_secs(120)), None);
        assert_eq!(
            watchdog.expired(reasoning + general - Duration::from_millis(1)),
            None
        );
        let expiry = watchdog
            .expired(reasoning + general)
            .expect("a turn reasoning forever still meets the general timeout");
        assert_eq!(expiry.phase, CodexTurnWatchdogPhase::ProviderProgress);
        assert_eq!(expiry.reasoning_items_since_tool, 1);
    }

    #[test]
    fn a_completed_reasoning_item_resets_the_clock() {
        let start = Instant::now();
        let general = Duration::from_secs(300);
        let mut watchdog = CodexTurnProgressWatchdog::new(general, CODEX_POST_TOOL_SILENCE_TIMEOUT);
        watchdog.start_turn("turn-1", start);
        watchdog.start_tool("tool-1".into(), start);
        watchdog.complete_tool(Some("tool-1"), start);
        let finished = start + Duration::from_secs(200);
        watchdog.record_reasoning_item(false, finished);
        assert_eq!(
            watchdog.expired(start + general + Duration::from_secs(1)),
            None
        );
        assert!(watchdog.expired(finished + general).is_some());
        assert_eq!(
            watchdog.reasoning_items_since_tool, 0,
            "only a started item counts as a new one"
        );
    }

    #[test]
    fn silence_after_a_tool_result_still_expires_the_post_tool_window_and_says_why() {
        let start = Instant::now();
        let post_tool = CODEX_POST_TOOL_SILENCE_TIMEOUT;
        let mut watchdog = CodexTurnProgressWatchdog::new(Duration::from_secs(300), post_tool);
        watchdog.start_turn("turn-1", start);
        watchdog.start_tool("tool-1".into(), start);
        watchdog.record_reasoning_item(true, start);
        watchdog.complete_tool(Some("tool-1"), start);
        watchdog.observe_notification("item/completed:commandExecution", start);

        assert_eq!(
            watchdog.expired(start + post_tool - Duration::from_millis(1)),
            None
        );
        let expiry = watchdog
            .expired(start + post_tool)
            .expect("genuine silence after a tool result is still caught");
        assert_eq!(expiry.phase, CodexTurnWatchdogPhase::PostToolContinuation);
        assert_eq!(
            expiry.reasoning_items_since_tool, 0,
            "the tool boundary resets the count"
        );
        let details = expiry.details();
        assert_eq!(
            details["last_notification"],
            "item/completed:commandExecution"
        );
    }

    /// Codex compacts context after a turn's tools finish and before its
    /// follow-up request, silent until the compaction completes. A started
    /// compaction holds the turn past the post-tool window, and the general
    /// timeout still catches one that never finishes.
    #[test]
    fn a_started_compaction_holds_the_turn_past_the_post_tool_window() {
        let started = json!({
            "method": "item/started",
            "params": {"item": {"id": "compact-1", "type": "contextCompaction"}}
        });
        assert_eq!(
            notification_label(&Notification::parse(&started)),
            "item/started:contextCompaction"
        );

        let start = Instant::now();
        let general = Duration::from_secs(300);
        let post_tool = Duration::from_secs(120);
        let mut watchdog = CodexTurnProgressWatchdog::new(general, post_tool);
        watchdog.start_turn("turn-1", start);
        watchdog.start_tool("tool-1".into(), start);
        watchdog.complete_tool(Some("tool-1"), start);
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::PostToolContinuation);

        let compacting = start + Duration::from_secs(2);
        watchdog.record_compaction_started(compacting);
        watchdog.observe_notification("item/started:contextCompaction", compacting);
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ProviderProgress);
        assert_eq!(watchdog.expired(start + post_tool), None);
        assert_eq!(
            watchdog.expired(compacting + general - Duration::from_millis(1)),
            None
        );
        let expiry = watchdog
            .expired(compacting + general)
            .expect("a compaction that never finishes still meets the general timeout");
        assert_eq!(expiry.phase, CodexTurnWatchdogPhase::ProviderProgress);
        assert_eq!(
            expiry.details()["last_notification"],
            "item/started:contextCompaction"
        );
    }

    #[test]
    fn an_expiry_after_an_unknown_notification_names_its_method() {
        let msg = json!({"method": "thread/somethingNew", "params": {}});
        let label = notification_label(&Notification::parse(&msg));
        assert_eq!(label, "unknown:thread/somethingNew");
        assert_eq!(
            notification_label(&Notification::parse(&json!({"params": {}}))),
            "unknown"
        );

        let start = Instant::now();
        let post_tool = Duration::from_secs(120);
        let mut watchdog = CodexTurnProgressWatchdog::new(Duration::from_secs(300), post_tool);
        watchdog.start_turn("turn-1", start);
        watchdog.start_tool("tool-1".into(), start);
        watchdog.complete_tool(Some("tool-1"), start);
        watchdog.observe_notification(label, start + Duration::from_secs(5));

        let details = watchdog
            .expired(start + post_tool)
            .expect("silence after an unknown notification is still caught")
            .details();
        assert_eq!(details["last_notification"], "unknown:thread/somethingNew");
        assert_eq!(details["last_notification_age_ms"], 115_000);
    }

    #[test]
    fn turn_progress_watchdog_clear_turn_disarms_and_clears_tools() {
        let start = Instant::now();
        let mut watchdog =
            CodexTurnProgressWatchdog::new(Duration::from_secs(10), Duration::from_secs(3));
        watchdog.start_turn("turn-1", start);
        watchdog.start_tool("tool-1".to_string(), start);
        watchdog.clear_turn();

        assert!(watchdog.outstanding_tool_ids.is_empty());
        assert_eq!(watchdog.expired(start + Duration::from_secs(60)), None);
    }
    #[test]
    fn a_host_served_call_holds_the_turn_past_the_general_timeout() {
        let start = Instant::now();
        let general = Duration::from_secs(10);
        let mut watchdog = CodexTurnProgressWatchdog::new(general, Duration::from_secs(3));
        watchdog.start_turn("turn-1", start);
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ProviderProgress);

        let started_at = start + Duration::from_secs(5);
        let turn = watchdog
            .start_host_call("exec-1#host-0", started_at)
            .expect("an active turn takes the call");
        assert_eq!(turn, "turn-1");
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ToolOutstanding);
        assert_eq!(watchdog.expired(started_at + general * 8), None);

        let answered_at = started_at + general * 8;
        assert!(watchdog.complete_host_call("exec-1#host-0", &turn, answered_at));
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::PostToolContinuation);
        assert_eq!(
            watchdog.expired(answered_at + Duration::from_secs(2)),
            None,
            "post-tool timing starts from the answer"
        );
        assert_eq!(
            watchdog
                .expired(answered_at + Duration::from_secs(3))
                .unwrap()
                .phase,
            CodexTurnWatchdogPhase::PostToolContinuation
        );
    }
    #[test]
    fn a_host_call_outlives_the_exec_item_that_made_it() {
        let start = Instant::now();
        let mut watchdog =
            CodexTurnProgressWatchdog::new(Duration::from_secs(10), Duration::from_secs(3));
        watchdog.start_turn("turn-1", start);
        watchdog.start_tool("exec-item".into(), start);
        let turn = watchdog.start_host_call("exec-1#host-0", start).unwrap();

        watchdog.complete_tool(Some("exec-item"), start + Duration::from_secs(1));
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ToolOutstanding);
        assert_eq!(watchdog.expired(start + Duration::from_secs(60)), None);
        assert!(watchdog.complete_host_call(
            "exec-1#host-0",
            &turn,
            start + Duration::from_secs(60)
        ));
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::PostToolContinuation);
    }
    #[test]
    fn a_host_call_never_arms_or_moves_a_turn_it_did_not_start_under() {
        let start = Instant::now();
        let mut watchdog =
            CodexTurnProgressWatchdog::new(Duration::from_secs(10), Duration::from_secs(3));
        assert_eq!(watchdog.start_host_call("idle#host-0", start), None);
        assert!(watchdog.active_turn_id.is_none());
        assert!(watchdog.outstanding_tool_ids.is_empty());

        watchdog.start_turn("turn-1", start);
        let turn = watchdog.start_host_call("exec-1#host-1", start).unwrap();
        watchdog.clear_turn();
        assert!(!watchdog.complete_host_call("exec-1#host-1", &turn, start));
        assert!(watchdog.active_turn_id.is_none());

        watchdog.start_turn("turn-2", start);
        assert!(!watchdog.complete_host_call("exec-1#host-1", &turn, start));
        assert_eq!(watchdog.phase, CodexTurnWatchdogPhase::ProviderProgress);
        assert_eq!(watchdog.active_turn_id.as_deref(), Some("turn-2"));
    }
    #[test]
    fn the_gateway_registry_reaches_the_codex_watchdog() {
        use crate::agent_process::host_calls::{HostCallWitness, HostCallWitnesses};
        let registry = HostCallWitnesses::default();
        let watchdog = Arc::new(Mutex::new(CodexTurnProgressWatchdog::new(
            Duration::from_secs(10),
            Duration::from_secs(3),
        )));
        let witness: std::sync::Weak<dyn HostCallWitness> = Arc::downgrade(&watchdog) as _;
        registry.register("run-1", witness);
        watchdog
            .lock()
            .unwrap()
            .start_turn("turn-1", Instant::now());

        let serving = registry.serve("run-1", Some("exec-1")).unwrap();
        assert_eq!(
            watchdog.lock().unwrap().phase,
            CodexTurnWatchdogPhase::ToolOutstanding
        );
        drop(serving);
        assert_eq!(
            watchdog.lock().unwrap().phase,
            CodexTurnWatchdogPhase::PostToolContinuation
        );
    }
    /// Cairn settling a turn disarms the lease armed for exactly that turn,
    /// before the provider says anything, so the worker has nothing left to
    /// expire; a settlement for any other turn, or one that arrives after
    /// recovery claimed the lease, changes nothing.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_cairn_settlement_disarms_only_the_lease_armed_for_its_turn() {
        use crate::agent_process::host_calls::TurnSettleWitness;
        use crate::runs::watchdog_ledger::{
            arm_watchdog, claim_watchdog_recovery, expire_watchdog, get_watchdog_lease,
            list_watchdog_lifecycle, NewWatchdogLease, WatchdogIdentity, WatchdogLeaseState,
            WatchdogLifecycleKind, WatchdogPhase,
        };
        let dir = tempfile::tempdir().unwrap().keep();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(dir.join("settle.db"))
                .await
                .unwrap(),
        );
        db.execute_batch(
            "INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at)
               VALUES ('session', 'chat', 'codex', 'open', 1, 1, 1);
             INSERT INTO runs (id, status, session_id, created_at, updated_at, start_mode)
               VALUES ('run', 'live', 'session', 1, 1, 'new');",
        )
        .await
        .unwrap();
        let lease_for = |provider_turn_id: &str| WatchdogIdentity {
            run_id: "run".into(),
            session_id: "session".into(),
            provider_turn_id: provider_turn_id.into(),
            generation: format!("generation-{provider_turn_id}"),
        };
        let arm = |identity: WatchdogIdentity| {
            let db = db.clone();
            async move {
                assert!(arm_watchdog(
                    &db,
                    NewWatchdogLease {
                        identity,
                        runner_boot_id: "boot".into(),
                        phase: WatchdogPhase::PostToolContinuation,
                        phase_deadline_at: 400,
                        now: 100,
                    },
                    Uuid::new_v4().to_string(),
                )
                .await
                .unwrap());
            }
        };
        let lease_state = |provider_turn_id: &'static str| {
            let db = db.clone();
            async move {
                get_watchdog_lease(&db, "run", "session", provider_turn_id)
                    .await
                    .unwrap()
                    .unwrap()
            }
        };
        let settler = CodexLeaseSettler {
            state: Arc::new(Mutex::new(CodexTurnProgressWatchdog::new(
                Duration::from_millis(1),
                Duration::from_millis(1),
            ))),
            identity: Arc::new(Mutex::new(None)),
            db: db.clone(),
        };

        let first = lease_for("provider-1");
        arm(first.clone()).await;
        settler.install(first.clone(), Some("cairn-1"));
        settler.turn_settled("cairn-other", "turn_settled");
        assert_eq!(
            lease_state("provider-1").await.state,
            WatchdogLeaseState::Active
        );
        assert_eq!(
            settler.state.lock().unwrap().active_turn_id.as_deref(),
            Some("provider-1")
        );

        settler.turn_settled("cairn-1", "turn_settled");
        let lease = lease_state("provider-1").await;
        assert_eq!(lease.state, WatchdogLeaseState::Disarmed);
        assert_eq!(lease.terminal_reason.as_deref(), Some("turn_settled"));
        assert!(list_watchdog_lifecycle(&db, &first)
            .await
            .unwrap()
            .iter()
            .any(|event| event.kind == WatchdogLifecycleKind::Disarmed
                && event.reason.as_deref() == Some("turn_settled")));
        assert!(settler.identity.lock().unwrap().is_none());

        // Past both deadlines, the worker finds nothing to expire.
        std::thread::sleep(Duration::from_millis(10));
        let mut recovered = Vec::new();
        WatchdogWorker::default().tick(&settler.state, &settler.identity, &db, |id, _| {
            recovered.push(id.clone())
        });
        assert!(recovered.is_empty(), "{recovered:?}");
        assert_eq!(
            lease_state("provider-1").await.state,
            WatchdogLeaseState::Disarmed
        );

        // A late settlement of the earlier turn leaves the next one armed, and
        // a settlement after recovery claimed the lease leaves it recovery's.
        let second = lease_for("provider-2");
        arm(second.clone()).await;
        settler.install(second.clone(), Some("cairn-2"));
        settler.turn_settled("cairn-1", "turn_settled");
        assert_eq!(
            lease_state("provider-2").await.state,
            WatchdogLeaseState::Active
        );
        assert!(expire_watchdog(&db, &second, 500).await.unwrap());
        assert!(claim_watchdog_recovery(&db, &second, 501).await.unwrap());
        settler.turn_settled("cairn-2", "turn_settled");
        assert_eq!(
            lease_state("provider-2").await.state,
            WatchdogLeaseState::RecoveryClaimed
        );

        // Cairn settles a turn after the reader captured its owner but before
        // the lease the reader arms for it is installed: the lease is
        // disarmed on install, never watched.
        settler.turn_settled("cairn-3", "turn_settled");
        let third = lease_for("provider-3");
        arm(third.clone()).await;
        settler.install(third.clone(), Some("cairn-3"));
        let lease = lease_state("provider-3").await;
        assert_eq!(lease.state, WatchdogLeaseState::Disarmed);
        assert_eq!(lease.terminal_reason.as_deref(), Some("turn_settled"));
        assert!(settler.identity.lock().unwrap().is_none());
        assert!(settler.state.lock().unwrap().active_turn_id.is_none());

        // A lease with no Cairn turn is still watched.
        let fourth = lease_for("provider-4");
        arm(fourth.clone()).await;
        settler.install(fourth.clone(), None);
        assert_eq!(
            lease_state("provider-4").await.state,
            WatchdogLeaseState::Active
        );
        assert_eq!(
            settler.state.lock().unwrap().active_turn_id.as_deref(),
            Some("provider-4")
        );
    }

    #[test]
    fn late_completion_does_not_clear_newer_provider_turn() {
        let current = Arc::new(Mutex::new(Some("turn-2".to_string())));
        let watchdog = Arc::new(Mutex::new(CodexTurnProgressWatchdog::new(
            Duration::from_secs(10),
            Duration::from_secs(3),
        )));
        watchdog
            .lock()
            .unwrap()
            .start_turn("turn-2", Instant::now());

        clear_provider_turn_if_current(Some("turn-1"), &current, &watchdog);

        assert_eq!(current.lock().unwrap().as_deref(), Some("turn-2"));
        assert_eq!(
            watchdog.lock().unwrap().active_turn_id.as_deref(),
            Some("turn-2")
        );
    }
}
