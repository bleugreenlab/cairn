//! Antigravity (`agy`) session driver: reads one agy process's events, writes
//! its transcript, supervises its turns, and reports each turn's end to the
//! host, which owns what the run and job become.
//!
//! The facet (`cairn_models::session::agy`) has already judged every turn:
//! its [`SessionEvent::TurnComplete`] is the one end a written message gets,
//! from a protocol `result` or, failing that, from the end of the stream,
//! which is never success. This driver adds what a Cairn run needs on top:
//!
//! - Transcript rows: each finished response step as an `assistant` row, each
//!   tool call and result as its own row, and one `result:*` row per turn with
//!   the turn's own token counts, plus the last model call's token estimate
//!   (agy reports no context window, so there is no fraction to show).
//! - A no-progress watchdog on the durable `watchdog_ledger`, as Claude and
//!   Codex have: a turn that streams nothing for
//!   [`AGY_TURN_NO_PROGRESS_TIMEOUT`] while no tool is outstanding expires,
//!   and the host's shared watchdog recovery takes it from there. A tool call
//!   Cairn is serving (a held `run`) suspends the clock until it answers.
//! - The account conditions agy named ([`SessionEvent::ProviderRefused`]):
//!   carried to the turn's end so the host holds the work rather than
//!   failing it.

use crate::agent_process::process::AgentProcessState;
use crate::agent_process::stream::{TokenCounts, ToolUseInfo, TranscriptEvent, TranscriptJson};
use crate::backends::claude::ClaudeTurnProgressWatchdog;
use crate::backends::run_state::{run_backend_db, set_session_backend_id};
use crate::runs::watchdog_ledger::{
    self, NewWatchdogLease, NewWatchdogLifecycle, WatchdogIdentity, WatchdogLifecycleKind,
    WatchdogPhase,
};
use crate::transcripts::stream_store::EventInsert;
use crate::transcripts::TranscriptHost;
use cairn_common::ids;
use cairn_db::storage::LocalDb;
use cairn_models::interface::session::SessionEvents;
use cairn_models::session::events::{EventReader, ReadEnd, SessionEvent, TurnStatus};
use cairn_models::wire::agy_stream::{AgyUsage, ProviderRefusal};
use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

pub const AGY_BACKEND_NAME: &str = "Antigravity";
/// The provider key transcript rows and watchdog records name.
const AGY_PROVIDER: &str = cairn_models::session::agy::AGY_PROVIDER;

/// How long a turn may go without a streamed step while no tool is
/// outstanding. The CLI's own print timeout is never set (it reports a
/// cut-off turn as `SUCCESS`); this bound is Cairn's.
pub const AGY_TURN_NO_PROGRESS_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const AGY_TURN_WATCHDOG_POLL: Duration = Duration::from_secs(1);
const AGY_TURN_WATCHDOG_HEARTBEAT: Duration = Duration::from_secs(30);
/// How long one read waits before the loop looks again. Nothing depends on
/// it but responsiveness to a closed stream.
const AGY_READ_SLICE: Duration = Duration::from_secs(1);

/// How a turn ended, as the host needs to act on it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgyTurnEnd {
    /// A protocol result proved the turn complete. The process takes the next
    /// message.
    Completed,
    /// SIGINT (Cairn's, or the operator's) ended it, and the process exits.
    Interrupted { message: String },
    /// Anything else: the process is retired, and the conversation continues
    /// only in a new process resumed by its id.
    Failed { message: String },
    /// agy named an account condition as the cause. `tool_in_flight` says a
    /// tool call was still unanswered, so resuming could repeat it.
    Refused {
        refusal: ProviderRefusal,
        evidence: String,
        message: String,
        tool_in_flight: bool,
    },
}

/// What the run's owner does with the driver's evidence. One host serves one
/// run.
pub trait AgyHost: Send + Sync {
    fn transcripts(&self) -> &dyn TranscriptHost;
    fn error(&self, message: &str);
    fn first_output(&self);
    /// The turn's `result:*` row is written; settle the Cairn turn.
    /// `terminal_tool_called` says the turn handed its work off.
    fn complete(&self, end: AgyTurnEnd, terminal_tool_called: bool);
    fn recover_watchdog(&self, identity: &WatchdogIdentity, now: i64) -> Result<(), String>;
    /// The stream closed; every turn it owed has already been completed.
    fn eof(&self);
    /// Persist agy's cumulative counters as of the turn about to settle, the
    /// baseline a resumed process subtracts. Called before that turn's
    /// `result:*` row is written; `None` records that they are unknown.
    fn record_usage_baseline(&self, cumulative: Option<AgyUsage>);
    /// The last finished model call handled this many tokens: an estimate of
    /// what the model last saw, with no window agy reports.
    fn context_estimate(&self, last_model_call_tokens: u64);
}

pub struct AgyRuntime {
    pub process_state: Arc<AgentProcessState>,
    pub boot_id: String,
    pub host: Arc<dyn AgyHost>,
}

impl AgyRuntime {
    /// Read the process until its stream closes. `confirm_conversation` is
    /// set for a new conversation, whose id agy mints and reports in `init`:
    /// it is recorded as the session's backend id, which every resume needs.
    pub fn reader_thread(
        &self,
        run_id: &str,
        session_id: Option<String>,
        confirm_conversation: bool,
        events: SessionEvents,
        run_db: Arc<LocalDb>,
    ) {
        let mut reader = match EventReader::new(events) {
            Ok(reader) => reader,
            Err(error) => {
                self.host.error(&error);
                self.host.eof();
                return;
            }
        };
        let watchdog = TurnWatchdog::spawn(self, run_id, session_id.clone(), run_db.clone());
        let terminal_tool = self
            .process_state
            .processes
            .lock()
            .ok()
            .and_then(|processes| {
                processes
                    .get(run_id)
                    .map(|process| process.terminal_tool_called.clone())
            })
            .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
        let mut turn = TurnState::default();
        let mut first_output = false;
        let mut conversation_confirmed = !confirm_conversation;
        loop {
            let mut next = None;
            let end = reader.read(Instant::now() + AGY_READ_SLICE, |event| {
                next = Some(event);
                ControlFlow::Break(())
            });
            let event = match (end, next) {
                (_, Some(event)) => event,
                (ReadEnd::Closed, None) => break,
                (_, None) => continue,
            };
            if !first_output {
                first_output = true;
                self.host.first_output();
            }
            watchdog.progress();
            match event {
                SessionEvent::Started {
                    backend_session_id,
                    model,
                } => {
                    self.store(
                        run_id,
                        session_id.as_deref(),
                        &system_init(session_id.as_deref(), &backend_session_id, &model),
                        TokenCounts::default(),
                        None,
                    );
                    if let (false, Some(session), Some(conversation)) = (
                        conversation_confirmed,
                        session_id.as_deref(),
                        backend_session_id.as_deref(),
                    ) {
                        match set_session_backend_id(
                            AGY_BACKEND_NAME,
                            &run_db,
                            session,
                            conversation,
                        ) {
                            Ok(()) => {
                                self.process_state
                                    .set_backend_session_id(run_id, conversation);
                                conversation_confirmed = true;
                            }
                            Err(error) => self.host.error(&format!(
                                "Cairn could not record Antigravity's conversation id {conversation}, so this session cannot be resumed after its process ends: {error}"
                            )),
                        }
                    }
                }
                SessionEvent::Text { text, .. } => self.store(
                    run_id,
                    session_id.as_deref(),
                    &row("assistant", session_id.as_deref(), |event| {
                        event.content = Some(text)
                    }),
                    TokenCounts::default(),
                    None,
                ),
                SessionEvent::ToolCall {
                    id, name, input, ..
                } => {
                    turn.outstanding.insert(id.clone());
                    watchdog.pending_tools(turn.outstanding.len());
                    self.store(
                        run_id,
                        session_id.as_deref(),
                        &row("assistant", session_id.as_deref(), |event| {
                            // The single-call fields beside `tool_uses`, as
                            // Claude's rows carry them for older readers.
                            event.tool_name = Some(name.clone());
                            event.tool_input = Some(input.clone());
                            event.tool_uses = Some(vec![ToolUseInfo { id, name, input }]);
                        }),
                        TokenCounts::default(),
                        None,
                    );
                }
                SessionEvent::ToolResult {
                    tool_use_id,
                    content,
                    is_error,
                } => {
                    turn.outstanding.remove(&tool_use_id);
                    watchdog.pending_tools(turn.outstanding.len());
                    self.store(
                        run_id,
                        session_id.as_deref(),
                        &row("tool_result", session_id.as_deref(), |event| {
                            event.tool_use_id = Some(tool_use_id);
                            event.tool_result = Some(content);
                            event.is_error = is_error;
                        }),
                        TokenCounts::default(),
                        None,
                    );
                }
                SessionEvent::ContextEstimate {
                    last_model_call_tokens,
                } => {
                    turn.last_model_call_tokens = Some(last_model_call_tokens);
                    self.host.context_estimate(last_model_call_tokens);
                }
                SessionEvent::ProviderRefused { refusal, evidence } => {
                    turn.refusal = Some((refusal, evidence));
                }
                SessionEvent::UsageBaseline { cumulative } => {
                    self.host.record_usage_baseline(cumulative)
                }
                SessionEvent::Error {
                    message,
                    will_retry,
                } => {
                    if will_retry {
                        log::debug!("agy: {message}");
                    } else {
                        self.host.error(&message);
                    }
                }
                SessionEvent::TurnComplete {
                    status,
                    usage,
                    error,
                    ..
                } => {
                    let counts = usage
                        .as_ref()
                        .map(|usage| TokenCounts::from(&cairn_models::usage::metered(usage)))
                        .unwrap_or_default();
                    let settled = std::mem::take(&mut turn);
                    let turn_id = self.process_state.get_current_turn_id(run_id);
                    let (event_type, is_error) = match status {
                        TurnStatus::Completed => ("result:success", false),
                        TurnStatus::Interrupted => ("result:interrupted", false),
                        TurnStatus::Failed => ("result:error", true),
                    };
                    self.store(
                        run_id,
                        session_id.as_deref(),
                        &row(event_type, session_id.as_deref(), |event| {
                            event.is_error = is_error;
                            event.raw = Some(serde_json::json!({
                                "provider": AGY_PROVIDER,
                                // agy reports cumulative counters; a turn whose
                                // share of them is unknown says so rather than
                                // reading as zero.
                                "usageKnown": usage.is_some(),
                                "lastModelCallTokens": settled.last_model_call_tokens,
                                "contextWindow": null,
                                "error": error,
                            }));
                        }),
                        counts,
                        Some(
                            turn_id
                                .as_deref()
                                .map(|id| format!("{id}:agy-result"))
                                .unwrap_or_else(|| ids::mint_child(run_id)),
                        ),
                    );
                    watchdog.turn_settled();
                    let message = error.unwrap_or_else(|| {
                        "Antigravity ended the turn without saying why".to_string()
                    });
                    let end = match (status, settled.refusal) {
                        (TurnStatus::Completed, _) => AgyTurnEnd::Completed,
                        (TurnStatus::Interrupted, _) => AgyTurnEnd::Interrupted { message },
                        (TurnStatus::Failed, Some((refusal, evidence))) => AgyTurnEnd::Refused {
                            refusal,
                            evidence,
                            message,
                            tool_in_flight: !settled.outstanding.is_empty(),
                        },
                        (TurnStatus::Failed, None) => AgyTurnEnd::Failed { message },
                    };
                    self.host
                        .complete(end, terminal_tool.load(Ordering::Acquire));
                }
                SessionEvent::TextDelta { .. } | SessionEvent::ThinkingDelta { .. } => {}
                other => log::debug!("agy: an event no Antigravity session carries: {other:?}"),
            }
        }
        watchdog.stop();
        self.host.eof();
    }

    fn store(
        &self,
        run_id: &str,
        session_id: Option<&str>,
        event: &TranscriptEvent,
        counts: TokenCounts,
        event_id: Option<String>,
    ) {
        let now = chrono::Utc::now().timestamp() as i32;
        let data = event.clone().observed().to_event_json();
        let event_id = event_id.unwrap_or_else(|| ids::mint_child(run_id));
        let transcripts = self.host.transcripts();
        let inserted = transcripts.insert_event(EventInsert {
            selected_model: None,
            id: event_id.clone(),
            run_id: run_id.to_string(),
            session_id: session_id.map(str::to_string),
            timestamp: now,
            event_type: event.event_type.clone(),
            data: data.clone(),
            parent_tool_use_id: None,
            created_at: now,
            input_tokens: counts.input,
            cache_read_tokens: counts.cache_read,
            cache_create_tokens: counts.cache_create,
            output_tokens: counts.output,
            thinking_tokens: counts.thinking,
            turn_id: self.process_state.get_current_turn_id(run_id),
            cost_usd: None,
        });
        match inserted {
            Ok(true) => transcripts.event_committed(&event_id, &event.event_type, &data, counts),
            Ok(false) => {}
            Err(error) => log::warn!("agy: failed to store a {} row: {error}", event.event_type),
        }
    }
}

/// What one turn has gathered before its end.
#[derive(Default)]
struct TurnState {
    outstanding: HashSet<String>,
    last_model_call_tokens: Option<u64>,
    refusal: Option<(ProviderRefusal, String)>,
}

fn row(
    event_type: &str,
    session_id: Option<&str>,
    fill: impl FnOnce(&mut TranscriptEvent),
) -> TranscriptEvent {
    let mut event = TranscriptEvent {
        event_type: event_type.to_string(),
        session_id: session_id.map(str::to_string),
        parent_tool_use_id: None,
        content: None,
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
    fill(&mut event);
    event
}

fn system_init(
    session_id: Option<&str>,
    conversation_id: &Option<String>,
    model: &Option<String>,
) -> TranscriptEvent {
    row("system:init", session_id, |event| {
        event.raw = Some(serde_json::json!({
            "provider": AGY_PROVIDER,
            "conversation_id": conversation_id,
            "model": model,
        }));
    })
}

/// The turn's no-progress supervision: an in-memory clock that a poll thread
/// checks, mirrored by a durable lease so a restarted runner can recover a
/// turn whose watcher died with it.
struct TurnWatchdog {
    state: Arc<Mutex<ClaudeTurnProgressWatchdog>>,
    lease: Arc<Mutex<Option<WatchdogIdentity>>>,
    alive: Arc<AtomicBool>,
    db: Arc<LocalDb>,
}

impl TurnWatchdog {
    fn spawn(
        runtime: &AgyRuntime,
        run_id: &str,
        session_id: Option<String>,
        db: Arc<LocalDb>,
    ) -> Self {
        let state = Arc::new(Mutex::new(ClaudeTurnProgressWatchdog::new(
            AGY_TURN_NO_PROGRESS_TIMEOUT,
        )));
        let lease = Arc::new(Mutex::new(None));
        let alive = Arc::new(AtomicBool::new(true));
        let watchdog = Self {
            state: state.clone(),
            lease: lease.clone(),
            alive: alive.clone(),
            db: db.clone(),
        };
        let process_state = runtime.process_state.clone();
        let host = runtime.host.clone();
        let boot_id = runtime.boot_id.clone();
        let run_id = run_id.to_string();
        thread::spawn(move || {
            let mut last_heartbeat = Instant::now();
            while alive.load(Ordering::Acquire) {
                thread::sleep(AGY_TURN_WATCHDOG_POLL);
                if !alive.load(Ordering::Acquire) {
                    break;
                }
                if last_heartbeat.elapsed() >= AGY_TURN_WATCHDOG_HEARTBEAT {
                    if let Some(identity) = lease.lock().ok().and_then(|lease| lease.clone()) {
                        heartbeat_lease(db.clone(), &identity);
                    }
                    last_heartbeat = Instant::now();
                }
                let current_turn = process_state.get_current_turn_id(&run_id);
                let expired = state.lock().ok().and_then(|mut clock| {
                    let now = Instant::now();
                    let changed = clock.observe_turn(current_turn.as_deref(), now);
                    let unleased = lease.lock().map(|lease| lease.is_none()).unwrap_or(true);
                    if changed || unleased {
                        if let (Some(session_id), Some(turn_id)) =
                            (session_id.as_deref(), current_turn.as_deref())
                        {
                            if let Err(error) =
                                replace_lease(&db, &lease, &run_id, session_id, turn_id, &boot_id)
                            {
                                log::error!(
                                    "Failed to durably arm the Antigravity watchdog for run {run_id}: {error}"
                                );
                            }
                        }
                    }
                    clock.expired(now)
                });
                let Some(turn_id) = expired else {
                    continue;
                };
                host.error(&format!(
                    "Antigravity produced no progress for {} seconds with no tool call outstanding. Cairn is recovering the turn.",
                    AGY_TURN_NO_PROGRESS_TIMEOUT.as_secs()
                ));
                let Some(identity) = lease.lock().ok().and_then(|lease| lease.clone()) else {
                    host.error("Cairn could not recover the silent Antigravity turn: its durable watchdog lease was never armed.");
                    break;
                };
                let now = chrono::Utc::now().timestamp();
                let expiring = identity.clone();
                let expire_db = db.clone();
                match run_backend_db(AGY_BACKEND_NAME, async move {
                    watchdog_ledger::expire_watchdog(&expire_db, &expiring, now)
                        .await
                        .map_err(|error| error.to_string())
                }) {
                    Ok(true) => {
                        record_lifecycle(
                            db.clone(),
                            &identity,
                            WatchdogLifecycleKind::Expired,
                            "no_provider_progress",
                        );
                        if let Err(error) = host.recover_watchdog(&identity, now) {
                            log::error!("Antigravity watchdog recovery failed for turn {turn_id}: {error}");
                        }
                    }
                    Ok(false) => log::error!(
                        "Antigravity watchdog expiry lost its durable lease for turn {turn_id}"
                    ),
                    Err(error) => log::error!(
                        "Failed to persist the Antigravity watchdog expiry for turn {turn_id}: {error}"
                    ),
                }
                break;
            }
        });
        watchdog
    }

    fn progress(&self) {
        if let Ok(mut clock) = self.state.lock() {
            clock.record_forward_progress(Instant::now());
        }
    }

    fn pending_tools(&self, count: usize) {
        if let Ok(mut clock) = self.state.lock() {
            clock.set_pending_tool_count(count);
            clock.record_forward_progress(Instant::now());
        }
    }

    /// The turn has its end: nothing is left to supervise until the next.
    fn turn_settled(&self) {
        if let Ok(mut clock) = self.state.lock() {
            clock.set_pending_tool_count(0);
            clock.observe_turn(None, Instant::now());
        }
        self.disarm("turn_settled");
    }

    fn stop(&self) {
        self.alive.store(false, Ordering::Release);
        self.disarm("reader_shutdown");
    }

    fn disarm(&self, reason: &str) {
        if let Some(identity) = self.lease.lock().ok().and_then(|mut lease| lease.take()) {
            disarm_lease(self.db.clone(), &identity, reason);
        }
    }
}

fn replace_lease(
    db: &Arc<LocalDb>,
    slot: &Arc<Mutex<Option<WatchdogIdentity>>>,
    run_id: &str,
    session_id: &str,
    turn_id: &str,
    runner_boot_id: &str,
) -> Result<(), String> {
    let identity = WatchdogIdentity {
        run_id: run_id.to_string(),
        session_id: session_id.to_string(),
        provider_turn_id: turn_id.to_string(),
        generation: Uuid::new_v4().to_string(),
    };
    let now = chrono::Utc::now().timestamp();
    let lease = NewWatchdogLease {
        identity: identity.clone(),
        runner_boot_id: runner_boot_id.to_string(),
        phase: WatchdogPhase::ProviderProgress,
        phase_deadline_at: now + AGY_TURN_NO_PROGRESS_TIMEOUT.as_secs() as i64,
        now,
    };
    let arm_db = db.clone();
    let armed = run_backend_db(AGY_BACKEND_NAME, async move {
        watchdog_ledger::arm_watchdog(&arm_db, lease, Uuid::new_v4().to_string())
            .await
            .map_err(|error| error.to_string())
    })?;
    if !armed {
        return Err("the lease was not armed".to_string());
    }
    let previous = slot
        .lock()
        .map_err(|_| "the Antigravity watchdog lease lock was poisoned".to_string())?
        .replace(identity);
    if let Some(previous) = previous {
        disarm_lease(db.clone(), &previous, "provider_turn_replaced");
    }
    Ok(())
}

fn heartbeat_lease(db: Arc<LocalDb>, identity: &WatchdogIdentity) {
    let identity = identity.clone();
    let now = chrono::Utc::now().timestamp();
    if let Err(error) = run_backend_db(AGY_BACKEND_NAME, async move {
        watchdog_ledger::heartbeat_watchdog(&db, &identity, now)
            .await
            .map_err(|error| error.to_string())
    }) {
        log::error!("Failed to heartbeat the Antigravity watchdog: {error}");
    }
}

fn disarm_lease(db: Arc<LocalDb>, identity: &WatchdogIdentity, reason: &str) {
    let disarmed = identity.clone();
    let why = reason.to_string();
    let now = chrono::Utc::now().timestamp();
    let disarm_db = db.clone();
    match run_backend_db(AGY_BACKEND_NAME, async move {
        watchdog_ledger::disarm_watchdog(&disarm_db, &disarmed, &why, now)
            .await
            .map_err(|error| error.to_string())
    }) {
        Ok(true) => record_lifecycle(db, identity, WatchdogLifecycleKind::Disarmed, reason),
        Ok(false) => {}
        Err(error) => log::error!("Failed to disarm the Antigravity watchdog: {error}"),
    }
}

fn record_lifecycle(
    db: Arc<LocalDb>,
    identity: &WatchdogIdentity,
    kind: WatchdogLifecycleKind,
    reason: &str,
) {
    let event = NewWatchdogLifecycle {
        id: Uuid::new_v4().to_string(),
        identity: identity.clone(),
        kind,
        phase: None,
        reason: Some(reason.to_string()),
        details: Some(serde_json::json!({ "provider": AGY_PROVIDER })),
        successor_run_id: None,
        successor_turn_id: None,
        created_at: chrono::Utc::now().timestamp(),
    };
    if let Err(error) = run_backend_db(AGY_BACKEND_NAME, async move {
        watchdog_ledger::append_watchdog_lifecycle(&db, event)
            .await
            .map_err(|error| error.to_string())
    }) {
        log::error!("Failed to record the Antigravity watchdog lifecycle: {error}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transcripts::stream_store::FinalizedStream;
    use cairn_models::session::agy::AgyStart;

    const CAIRN_RUN: &str =
        include_str!("../../../cairn-llm-wire/tests/fixtures/agy_stream/cairn_run.jsonl");
    const CONVERSATION: &str = "7c635533-4371-46f3-afaf-a120749e05c0";

    #[derive(Default)]
    struct RecordingHost {
        rows: Mutex<Vec<EventInsert>>,
        ends: Mutex<Vec<AgyTurnEnd>>,
        errors: Mutex<Vec<String>>,
        eofs: Mutex<usize>,
        /// Each baseline recorded, with how many rows were written before it.
        baselines: Mutex<Vec<(Option<AgyUsage>, usize)>>,
        estimates: Mutex<Vec<u64>>,
    }

    impl TranscriptHost for RecordingHost {
        fn insert_event(&self, event: EventInsert) -> Result<bool, String> {
            self.rows.lock().unwrap().push(event);
            Ok(true)
        }
        fn finalize_stream(
            &self,
            _stream_id: &str,
            _version: i32,
            _event: Option<TranscriptEvent>,
            _counts: TokenCounts,
        ) -> Result<FinalizedStream, String> {
            Err("Antigravity rows are written whole".to_string())
        }
        fn streams_changed(&self, _action: &str) {}
        fn event_committed(&self, _id: &str, _kind: &str, _data: &str, _counts: TokenCounts) {}
    }

    impl AgyHost for RecordingHost {
        fn transcripts(&self) -> &dyn TranscriptHost {
            self
        }
        fn error(&self, message: &str) {
            self.errors.lock().unwrap().push(message.to_string());
        }
        fn first_output(&self) {}
        fn complete(&self, end: AgyTurnEnd, _terminal_tool_called: bool) {
            self.ends.lock().unwrap().push(end);
        }
        fn recover_watchdog(&self, _identity: &WatchdogIdentity, _now: i64) -> Result<(), String> {
            Ok(())
        }
        fn eof(&self) {
            *self.eofs.lock().unwrap() += 1;
        }
        fn record_usage_baseline(&self, cumulative: Option<AgyUsage>) {
            let written = self.rows.lock().unwrap().len();
            self.baselines.lock().unwrap().push((cumulative, written));
        }
        fn context_estimate(&self, last_model_call_tokens: u64) {
            self.estimates.lock().unwrap().push(last_model_call_tokens);
        }
    }

    async fn replay(stdout: &str, stderr: &str, written: u64) -> Arc<RecordingHost> {
        let db = Arc::new(cairn_db::storage::migrated_test_db("agy-driver.db").await);
        let host = Arc::new(RecordingHost::default());
        let runtime = AgyRuntime {
            process_state: Arc::new(AgentProcessState::default()),
            boot_id: "boot".to_string(),
            host: host.clone(),
        };
        let events = SessionEvents::agy_replay(
            Box::new(std::io::Cursor::new(stdout.as_bytes().to_vec())),
            Some(Box::new(std::io::Cursor::new(stderr.as_bytes().to_vec()))),
            &AgyStart::New,
            written,
        );
        std::thread::spawn(move || runtime.reader_thread("run-agy", None, false, events, db))
            .join()
            .expect("reader thread");
        host
    }

    fn kinds(host: &RecordingHost) -> Vec<String> {
        host.rows
            .lock()
            .unwrap()
            .iter()
            .map(|row| row.event_type.clone())
            .collect()
    }

    /// A real turn (agy 1.5.21 calling Cairn's `run`) reads as its init, the
    /// tool call and its result, the answer, and one result row carrying the
    /// turn's own tokens.
    #[tokio::test]
    async fn a_recorded_turn_writes_its_rows_and_its_usage() {
        let host = replay(CAIRN_RUN, "", 1).await;
        assert_eq!(
            kinds(&host),
            [
                "system:init",
                "assistant",
                "tool_result",
                "assistant",
                "result:success"
            ]
        );
        let rows = host.rows.lock().unwrap();
        let call: serde_json::Value = serde_json::from_str(&rows[1].data).unwrap();
        assert_eq!(call["toolUses"][0]["id"], format!("{CONVERSATION}:2"));
        assert_eq!(call["toolUses"][0]["name"], "mcp__cairn__run");
        assert_eq!(call["toolName"], "mcp__cairn__run");
        assert!(rows[2].data.contains("AGY_REAL_TERMINAL_RUN_7967"));
        let result = &rows[4];
        // The result's cumulative counters, all of them this new
        // conversation's first turn; cache reads are reported apart.
        assert_eq!(result.input_tokens, Some(5410));
        assert_eq!(result.cache_read_tokens, Some(17218));
        assert_eq!(result.output_tokens, Some(336));
        let raw: serde_json::Value = serde_json::from_str(&result.data).unwrap();
        assert_eq!(raw["raw"]["usageKnown"], true);
        assert_eq!(raw["raw"]["lastModelCallTokens"], 2519 + 9026 + 61);
        assert!(raw["raw"]["contextWindow"].is_null());
        drop(rows);
        // The conversation's counters are persisted before the result row,
        // so a crash between the two never charges this turn again.
        let baselines = host.baselines.lock().unwrap();
        assert_eq!(baselines.len(), 1, "{baselines:?}");
        let (baseline, written_before) = &baselines[0];
        assert_eq!(*written_before, 4, "before the result row");
        let baseline = baseline.expect("a known baseline");
        assert_eq!(baseline.input_tokens, Some(5410));
        assert_eq!(baseline.cache_read_tokens, Some(17218));
        assert_eq!(baseline.output_tokens, Some(336));
        drop(baselines);
        // Each finished model call's estimate is published as it lands.
        assert_eq!(
            *host.estimates.lock().unwrap(),
            [2891 + 8192 + 275, 2519 + 9026 + 61]
        );
        assert_eq!(*host.ends.lock().unwrap(), [AgyTurnEnd::Completed]);
        assert_eq!(*host.eofs.lock().unwrap(), 1);
    }

    /// Synthetic: agy's exhausted-quota output was never induced, so this is
    /// the shape Google's APIs use, not a recording.
    #[tokio::test]
    async fn a_quota_error_is_a_refusal_with_the_reset_agy_printed() {
        let quota = format!(
            "{}\n{}\n",
            CAIRN_RUN.lines().next().unwrap(),
            serde_json::json!({"event": "result", "result": {
                "conversation_id": CONVERSATION,
                "status": "ERROR",
                "error": "RESOURCE_EXHAUSTED: quota exceeded; resets at 2026-12-08T19:53:36Z",
            }})
        );
        let host = replay(&quota, "", 1).await;
        let ends = host.ends.lock().unwrap();
        assert_eq!(ends.len(), 1, "{ends:?}");
        let AgyTurnEnd::Refused {
            refusal,
            tool_in_flight,
            ..
        } = &ends[0]
        else {
            panic!("{ends:?}");
        };
        assert_eq!(
            refusal,
            &ProviderRefusal::Quota {
                resets_at: Some("2026-12-08T19:53:36Z".to_string())
            }
        );
        assert!(!tool_in_flight);
    }

    /// A signed-out process says so on stderr and exits before any result.
    /// That is not a crash to resume blindly: the operator signs in first.
    #[tokio::test]
    async fn a_process_that_exits_signed_out_is_authentication_required() {
        let host = replay(
            "",
            "Error: authentication required. Run agy to sign in.\n",
            1,
        )
        .await;
        let ends = host.ends.lock().unwrap();
        assert!(
            matches!(
                ends.as_slice(),
                [AgyTurnEnd::Refused {
                    refusal: ProviderRefusal::AuthenticationRequired,
                    ..
                }]
            ),
            "{ends:?}"
        );
        assert_eq!(kinds(&host), ["result:error"]);
        assert_eq!(*host.eofs.lock().unwrap(), 1);
    }

    /// End of stream is never success, and an ordinary exit is no refusal.
    #[tokio::test]
    async fn a_stream_that_ends_mid_turn_fails_the_turn() {
        let cut = CAIRN_RUN.lines().take(5).collect::<Vec<_>>().join("\n");
        let host = replay(&cut, "", 1).await;
        let ends = host.ends.lock().unwrap();
        assert!(
            matches!(ends.as_slice(), [AgyTurnEnd::Failed { .. }]),
            "{ends:?}"
        );
    }
}
