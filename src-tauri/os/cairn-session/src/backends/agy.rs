use crate::agent_process::process::{
    AgentProcessState, ProcessIdentity, ProcessTurnOwner, RunOccupancy,
};
use crate::agent_process::stream::{TokenCounts, ToolUseInfo, TranscriptEvent, TranscriptJson};
use crate::backends::claude::{lease_misses_turn, served_turn, ClaudeTurnProgressWatchdog};
use crate::backends::codex::events::emit_streaming_delta;
use crate::backends::run_state::{run_backend_db, set_session_backend_id};
use crate::runs::watchdog_ledger::{
    self, NewWatchdogLease, NewWatchdogLifecycle, WatchdogIdentity, WatchdogLifecycleKind,
    WatchdogPhase,
};
use crate::transcripts::stream_store::{
    append_chunks, open_stream, ActiveMessageStream, EventInsert, StreamAccumulator,
};
use crate::transcripts::TranscriptHost;
use cairn_common::ids;
use cairn_db::storage::LocalDb;
use cairn_models::interface::session::SessionEvents;
use cairn_models::session::events::{EventReader, ReadEnd, SessionEvent, TurnStatus};
use cairn_models::wire::agy_acp::ProviderRefusal;
use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};
use uuid::Uuid;

pub const AGY_BACKEND_NAME: &str = "Antigravity";
const AGY_PROVIDER: &str = cairn_models::session::agy::AGY_PROVIDER;

pub const AGY_TURN_NO_PROGRESS_TIMEOUT: Duration = Duration::from_secs(5 * 60);
const AGY_TURN_WATCHDOG_POLL: Duration = Duration::from_secs(1);
const AGY_TURN_WATCHDOG_HEARTBEAT: Duration = Duration::from_secs(30);
const AGY_READ_SLICE: Duration = Duration::from_secs(1);

pub const AGY_SILENT_END: &str = "Antigravity ended the turn without a reply";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgyTurnEnd {
    Completed,
    Silent {
        tool_in_flight: bool,
    },
    Interrupted {
        message: String,
        host_requested: bool,
    },
    Failed {
        message: String,
    },
    Refused {
        refusal: ProviderRefusal,
        evidence: String,
        message: String,
        tool_in_flight: bool,
    },
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PromptAnswer {
    pub prompt_id: Option<u64>,
    pub process: Option<ProcessIdentity>,
    pub turn: Option<ProcessTurnOwner>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnsweredTurn {
    Current(PromptAnswer),
    Earlier,
}

pub trait AgyHost: Send + Sync {
    fn transcripts(&self) -> &dyn TranscriptHost;
    fn emitter(&self) -> &Arc<dyn cairn_platform::services::emitter::EventEmitter>;
    fn error(&self, message: &str);
    fn first_output(&self);
    fn subscription_tier(&self, id: Option<&str>, name: Option<&str>);
    fn answered_turn(&self, prompt_id: Option<u64>) -> AnsweredTurn;
    fn complete(&self, end: AgyTurnEnd, answer: &PromptAnswer, terminal_tool_called: bool);
    fn recover_watchdog(&self, identity: &WatchdogIdentity, now: i64) -> Result<(), String>;
    fn eof(&self);
    fn context_usage(&self, used_tokens: u64, context_window: Option<u64>);
}

struct AgyStreamingState {
    stream_id: String,
    run_id: String,
    version: i32,
    acc: StreamAccumulator,
    content_text: String,
    thinking_text: String,
}

impl AgyStreamingState {
    fn new(stream: &ActiveMessageStream, run_id: &str) -> Self {
        Self {
            stream_id: stream.stream.id.clone(),
            run_id: run_id.to_string(),
            version: stream.stream.version,
            acc: StreamAccumulator::new(),
            content_text: String::new(),
            thinking_text: String::new(),
        }
    }
}

pub struct AgyRuntime {
    pub process_state: Arc<AgentProcessState>,
    pub boot_id: String,
    pub host: Arc<dyn AgyHost>,
}

impl AgyRuntime {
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
        let mut streaming: Option<AgyStreamingState> = None;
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
            if let SessionEvent::SubscriptionTier { provider, id, name } = &event {
                if provider == "agy" {
                    self.host.subscription_tier(id.as_deref(), name.as_deref());
                }
                continue;
            }
            if !first_output {
                first_output = true;
                self.host.first_output();
            }
            watchdog.progress();
            match event {
                SessionEvent::SubscriptionTier { .. } => unreachable!("handled above"),
                SessionEvent::Started {
                    backend_session_id,
                    model,
                } => {
                    self.store(
                        run_id,
                        session_id.as_deref(),
                        &system_init(session_id.as_deref(), &backend_session_id, &model),
                        TokenCounts::default(),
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
                SessionEvent::ThinkingDelta { text } => {
                    self.push_stream_delta(
                        &run_db,
                        run_id,
                        session_id.as_deref(),
                        &mut streaming,
                        &text,
                        true,
                    );
                    turn.streamed_text = true;
                }
                SessionEvent::TextDelta { text, .. } => {
                    turn.replied |= !text.trim().is_empty();
                    self.push_stream_delta(
                        &run_db,
                        run_id,
                        session_id.as_deref(),
                        &mut streaming,
                        &text,
                        false,
                    );
                    turn.streamed_text = true;
                }
                SessionEvent::Text { text, .. } => {
                    turn.replied |= !text.trim().is_empty();
                    if !turn.streamed_text && streaming.is_none() {
                        self.store(
                            run_id,
                            session_id.as_deref(),
                            &row("assistant", session_id.as_deref(), |event| {
                                event.content = Some(text)
                            }),
                            TokenCounts::default(),
                        );
                    }
                }
                SessionEvent::ToolCall {
                    id, name, input, ..
                } => {
                    self.finalize_open_stream(&run_db, session_id.as_deref(), &mut streaming);
                    turn.replied = false;
                    turn.outstanding.insert(id.clone());
                    watchdog.pending_tools(turn.outstanding.len());
                    self.store(
                        run_id,
                        session_id.as_deref(),
                        &row("assistant", session_id.as_deref(), |event| {
                            event.tool_name = Some(name.clone());
                            event.tool_input = Some(input.clone());
                            event.tool_uses = Some(vec![ToolUseInfo { id, name, input }]);
                        }),
                        TokenCounts::default(),
                    );
                }
                SessionEvent::ToolResult {
                    tool_use_id,
                    content,
                    is_error,
                } => {
                    turn.replied = false;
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
                    );
                }
                SessionEvent::ContextUsage {
                    used_tokens,
                    context_window,
                } => {
                    turn.last_used_tokens = Some(used_tokens);
                    turn.context_window = context_window;
                    self.host.context_usage(used_tokens, context_window);
                }
                SessionEvent::ProviderRefused { refusal, evidence } => {
                    turn.refusal = Some((refusal, evidence));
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
                    host_interrupted,
                    prompt_id,
                    ..
                } => {
                    self.finalize_open_stream(&run_db, session_id.as_deref(), &mut streaming);
                    // WHY: the next send waits for this while it holds the launch lock that
                    // `answered_turn` takes.
                    if let Some(prompt_id) = prompt_id {
                        self.process_state.note_prompt_recorded(run_id, prompt_id);
                    }
                    let answered = self.host.answered_turn(prompt_id);
                    let turn_id = match &answered {
                        AnsweredTurn::Current(answer) => answer
                            .turn
                            .as_ref()
                            .map(|owner| owner.turn_id().to_string()),
                        AnsweredTurn::Earlier => None,
                    };
                    watchdog.prompt_answered(turn_id.as_deref());
                    let counts = usage
                        .as_ref()
                        .map(|usage| TokenCounts::from(&cairn_models::usage::metered(usage)))
                        .unwrap_or_default();
                    let settled = std::mem::take(&mut turn);
                    let terminal_tool_called = terminal_tool.load(Ordering::Acquire);
                    let silent = status == TurnStatus::Completed
                        && !settled.replied
                        && !terminal_tool_called
                        && !host_interrupted;
                    let error = if silent {
                        Some(AGY_SILENT_END.to_string())
                    } else {
                        error
                    };
                    let (event_type, is_error) = match status {
                        TurnStatus::Completed if silent => ("result:error", true),
                        TurnStatus::Completed => ("result:success", false),
                        TurnStatus::Interrupted => ("result:interrupted", false),
                        TurnStatus::Failed => ("result:error", true),
                    };
                    self.store_on_turn(
                        run_id,
                        session_id.as_deref(),
                        turn_id.clone(),
                        &row(event_type, session_id.as_deref(), |event| {
                            event.is_error = is_error;
                            event.raw = Some(serde_json::json!({
                                "provider": AGY_PROVIDER,
                                "usageKnown": usage.is_some(),
                                "lastModelCallTokens": settled.last_used_tokens,
                                "contextWindow": settled.context_window,
                                "error": error,
                            }));
                        }),
                        counts,
                        turn_id
                            .map(|id| format!("{id}:agy-result"))
                            .unwrap_or_else(|| ids::mint_child(run_id)),
                    );
                    let AnsweredTurn::Current(answer) = answered else {
                        log::info!(
                            "agy answered an earlier prompt of run {run_id} after a later one was sent; the turn being served is unaffected"
                        );
                        continue;
                    };
                    let message = error.unwrap_or_else(|| {
                        "Antigravity ended the turn without saying why".to_string()
                    });
                    let end = match (status, settled.refusal) {
                        (TurnStatus::Completed, _) if silent => AgyTurnEnd::Silent {
                            tool_in_flight: !settled.outstanding.is_empty(),
                        },
                        (TurnStatus::Completed, _) => AgyTurnEnd::Completed,
                        (TurnStatus::Interrupted, _) => AgyTurnEnd::Interrupted {
                            message,
                            host_requested: host_interrupted,
                        },
                        (TurnStatus::Failed, Some((refusal, evidence))) => AgyTurnEnd::Refused {
                            refusal,
                            evidence,
                            message,
                            tool_in_flight: !settled.outstanding.is_empty(),
                        },
                        (TurnStatus::Failed, None) => AgyTurnEnd::Failed { message },
                    };
                    self.host.complete(end, &answer, terminal_tool_called);
                }
                other => log::debug!("agy: an event no Antigravity session carries: {other:?}"),
            }
        }
        self.finalize_open_stream(&run_db, session_id.as_deref(), &mut streaming);
        watchdog.stop();
        self.host.eof();
    }

    fn ensure_stream_open(
        &self,
        run_db: &Arc<LocalDb>,
        run_id: &str,
        session_id: Option<&str>,
        streaming: &mut Option<AgyStreamingState>,
    ) -> Result<(), String> {
        if streaming.is_some() {
            return Ok(());
        }
        let current_turn = self.process_state.get_current_turn_id(run_id);
        let stream = open_stream(
            run_db.clone(),
            run_id,
            session_id,
            current_turn.as_deref(),
            AGY_PROVIDER,
        )?;
        *streaming = Some(AgyStreamingState::new(&stream, run_id));
        self.host.transcripts().streams_changed("insert");
        Ok(())
    }

    fn flush_pending(state: &mut AgyStreamingState, run_db: &Arc<LocalDb>) -> Result<(), String> {
        let pending = state.acc.take_pending();
        let result = append_chunks(run_db.clone(), &state.stream_id, state.version, &pending)?;
        state.version = result.version;
        Ok(())
    }

    fn push_stream_delta(
        &self,
        run_db: &Arc<LocalDb>,
        run_id: &str,
        session_id: Option<&str>,
        streaming: &mut Option<AgyStreamingState>,
        delta: &str,
        is_thinking: bool,
    ) {
        if delta.is_empty() {
            return;
        }
        if let Err(error) = self.ensure_stream_open(run_db, run_id, session_id, streaming) {
            log::warn!("agy: failed to open stream for {run_id}: {error}");
            return;
        }
        if let Some(ref mut state) = streaming {
            if is_thinking {
                state.acc.push_thinking(delta);
                state.thinking_text.push_str(delta);
            } else {
                state.acc.push_content(delta);
                state.content_text.push_str(delta);
            }
            let now = Instant::now();
            if state.acc.should_flush(now) {
                if let Err(error) = Self::flush_pending(state, run_db) {
                    log::warn!("agy: failed to flush stream chunks for {run_id}: {error}");
                }
            }
            if state.acc.should_emit(now) {
                let emit_delta = state.acc.take_emit_delta();
                emit_streaming_delta(self.host.emitter(), run_id, &state.stream_id, &emit_delta);
            }
        }
    }

    fn finalize_open_stream(
        &self,
        run_db: &Arc<LocalDb>,
        session_id: Option<&str>,
        streaming: &mut Option<AgyStreamingState>,
    ) {
        let Some(mut state) = streaming.take() else {
            return;
        };
        if !state.acc.pending_is_empty() {
            if let Err(error) = Self::flush_pending(&mut state, run_db) {
                log::warn!(
                    "agy: failed to flush stream {} before finalize: {error}",
                    state.stream_id
                );
            }
        }
        if state.acc.has_unemitted() {
            let emit_delta = state.acc.take_emit_delta();
            emit_streaming_delta(
                self.host.emitter(),
                &state.run_id,
                &state.stream_id,
                &emit_delta,
            );
        }
        let content = (!state.content_text.is_empty()).then_some(state.content_text);
        let thinking = (!state.thinking_text.is_empty()).then_some(state.thinking_text);
        let final_event = row("assistant", session_id, |event| {
            event.content = content;
            event.thinking = thinking;
        });
        if let Err(error) = self.host.transcripts().finalize_stream(
            &state.stream_id,
            state.version,
            Some(final_event),
            TokenCounts::default(),
        ) {
            log::warn!(
                "agy: failed to finalize stream {}: {error}",
                state.stream_id
            );
        }
    }

    fn store(
        &self,
        run_id: &str,
        session_id: Option<&str>,
        event: &TranscriptEvent,
        counts: TokenCounts,
    ) {
        self.store_on_turn(
            run_id,
            session_id,
            self.process_state.get_current_turn_id(run_id),
            event,
            counts,
            ids::mint_child(run_id),
        );
    }

    fn store_on_turn(
        &self,
        run_id: &str,
        session_id: Option<&str>,
        turn_id: Option<String>,
        event: &TranscriptEvent,
        counts: TokenCounts,
        event_id: String,
    ) {
        let now = chrono::Utc::now().timestamp() as i32;
        let data = event.clone().observed().to_event_json();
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
            turn_id,
            cost_usd: None,
        });
        match inserted {
            Ok(true) => transcripts.event_committed(&event_id, &event.event_type, &data, counts),
            Ok(false) => {}
            Err(error) => log::warn!("agy: failed to store a {} row: {error}", event.event_type),
        }
    }
}

#[derive(Default)]
struct TurnState {
    outstanding: HashSet<String>,
    last_used_tokens: Option<u64>,
    context_window: Option<u64>,
    refusal: Option<(ProviderRefusal, String)>,
    streamed_text: bool,
    replied: bool,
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
    conversation: &Option<String>,
    model: &Option<String>,
) -> TranscriptEvent {
    row("system:init", session_id, |event| {
        event.raw = Some(serde_json::json!({
            "type": "system",
            "subtype": "init",
            "provider": AGY_PROVIDER,
            "conversation_id": conversation,
            "model": model,
        }));
    })
}

struct TurnWatchdog {
    state: Arc<Mutex<AgyWatchdogState>>,
    lease: Arc<Mutex<Option<WatchdogIdentity>>>,
    alive: Arc<AtomicBool>,
    db: Arc<LocalDb>,
}

struct AgyWatchdogState {
    clock: ClaudeTurnProgressWatchdog,
}

struct WatchdogProcess<'a> {
    run_id: &'a str,
    session_id: Option<&'a str>,
    boot_id: &'a str,
}

impl AgyWatchdogState {
    fn poll(
        &mut self,
        occupancy: Option<&RunOccupancy>,
        now: Instant,
        db: &Arc<LocalDb>,
        lease: &Arc<Mutex<Option<WatchdogIdentity>>>,
        process: WatchdogProcess<'_>,
    ) -> Option<String> {
        let WatchdogProcess {
            run_id,
            session_id,
            boot_id,
        } = process;
        let released = self.clock.release_unserved(occupancy, now);
        self.clock
            .release_lease(released, lease, |identity, reason| {
                disarm_lease(db.clone(), identity, reason)
            });
        if released.is_some() {
            return None;
        }
        let current_turn = served_turn(occupancy);
        if current_turn.is_some_and(|id| self.clock.is_settled(id)) {
            return None;
        }
        let changed = self.clock.observe_turn(current_turn, now);
        let unleased = lease_misses_turn(lease, current_turn);
        if changed || unleased {
            if let (Some(session_id), Some(turn_id)) = (session_id, current_turn) {
                if let Err(error) = replace_lease(db, lease, run_id, session_id, turn_id, boot_id) {
                    log::error!(
                        "Failed to durably arm the Antigravity watchdog for run {run_id}: {error}"
                    );
                }
            }
        }
        self.clock.expired(now)
    }
}

impl TurnWatchdog {
    fn spawn(
        runtime: &AgyRuntime,
        run_id: &str,
        session_id: Option<String>,
        db: Arc<LocalDb>,
    ) -> Self {
        let state = Arc::new(Mutex::new(AgyWatchdogState {
            clock: ClaudeTurnProgressWatchdog::new(AGY_TURN_NO_PROGRESS_TIMEOUT),
        }));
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
                let occupancy = process_state.get_occupancy(&run_id);
                // WHY: never nest the process registry lock inside watchdog locks.
                let Ok(mut state_guard) = state.lock() else {
                    break;
                };
                if !alive.load(Ordering::Acquire) {
                    break;
                }
                let expired = state_guard.poll(
                    occupancy.as_ref(),
                    Instant::now(),
                    &db,
                    &lease,
                    WatchdogProcess {
                        run_id: &run_id,
                        session_id: session_id.as_deref(),
                        boot_id: &boot_id,
                    },
                );
                let Some(turn_id) = expired else {
                    continue;
                };
                let Some(identity) = lease.lock().ok().and_then(|lease| lease.clone()) else {
                    drop(state_guard);
                    host.error("Cairn could not recover the silent Antigravity turn: its durable watchdog lease was never armed.");
                    break;
                };
                let now = chrono::Utc::now().timestamp();
                let expiring = identity.clone();
                let expire_db = db.clone();
                let expiry = run_backend_db(AGY_BACKEND_NAME, async move {
                    watchdog_ledger::expire_watchdog(&expire_db, &expiring, now)
                        .await
                        .map_err(|error| error.to_string())
                });
                drop(state_guard);
                match expiry {
                    Ok(true) => {
                host.error(&format!(
                    "Antigravity produced no progress for {} seconds with no tool call outstanding. Cairn is recovering the turn.",
                    AGY_TURN_NO_PROGRESS_TIMEOUT.as_secs()
                ));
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
            clock.clock.record_forward_progress(Instant::now());
        }
    }

    fn pending_tools(&self, count: usize) {
        if let Ok(mut clock) = self.state.lock() {
            clock.clock.set_pending_tool_count(count);
            clock.clock.record_forward_progress(Instant::now());
        }
    }

    // WHY: a poll can arm a later turn before the answer to an earlier one is handled, so only the
    // answered turn's own clock and lease end here. The tool count always restarts: agy runs one
    // prompt at a time, and its answer closes every call it had open.
    fn prompt_answered(&self, turn_id: Option<&str>) {
        let Ok(mut clock) = self.state.lock() else {
            return;
        };
        clock.clock.set_pending_tool_count(0);
        let Some(turn_id) = turn_id else {
            return;
        };
        clock.clock.settle(turn_id, Instant::now());
        // WHY: state before lease, held through the durable disarm so no poll replaces the lease.
        if !lease_misses_turn(&self.lease, Some(turn_id)) {
            self.disarm("turn_settled");
        }
    }

    fn stop(&self) {
        self.alive.store(false, Ordering::Release);
        if let Ok(_state) = self.state.lock() {
            self.disarm("reader_shutdown");
        }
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

fn disarm_lease(db: Arc<LocalDb>, identity: &WatchdogIdentity, reason: &str) -> bool {
    let disarmed = identity.clone();
    let why = reason.to_string();
    let now = chrono::Utc::now().timestamp();
    let disarm_db = db.clone();
    match run_backend_db(AGY_BACKEND_NAME, async move {
        watchdog_ledger::disarm_watchdog(&disarm_db, &disarmed, &why, now)
            .await
            .map_err(|error| error.to_string())
    }) {
        Ok(true) => {
            record_lifecycle(db, identity, WatchdogLifecycleKind::Disarmed, reason);
            true
        }
        Ok(false) => true,
        Err(error) => {
            log::error!("Failed to disarm the Antigravity watchdog: {error}");
            false
        }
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
    use cairn_models::wire::agy_acp::{neutral_usage, AcpTurnUsage};
    use cairn_platform::services::emitter::CapturingEmitter;

    #[tokio::test(flavor = "multi_thread")]
    async fn settled_turn_cannot_rearm_while_current_marker_lingers() {
        let db = Arc::new(cairn_db::storage::migrated_test_db("agy-settled-watchdog.db").await);
        db.execute_batch(
            "INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sess-1', 'chat', 'agy', 'open', 1, 1, 1);
             INSERT INTO runs (id, status, session_id, created_at, updated_at, start_mode)
             VALUES ('run-1', 'live', 'sess-1', 1, 1, 'new');",
        )
        .await
        .unwrap();
        let lease = Arc::new(Mutex::new(None));
        let watchdog = TurnWatchdog {
            state: Arc::new(Mutex::new(AgyWatchdogState {
                clock: ClaudeTurnProgressWatchdog::new(AGY_TURN_NO_PROGRESS_TIMEOUT),
            })),
            lease: lease.clone(),
            alive: Arc::new(AtomicBool::new(true)),
            db: db.clone(),
        };
        tokio::task::spawn_blocking(move || {
            let now = Instant::now();
            let poll = |turn: &str, at| {
                watchdog.state.lock().unwrap().poll(
                    Some(&RunOccupancy::ServingTurn(turn.into())),
                    at,
                    &watchdog.db,
                    &lease,
                    WatchdogProcess {
                        run_id: "run-1",
                        session_id: Some("sess-1"),
                        boot_id: "boot-1",
                    },
                )
            };
            assert!(poll("turn-1", now).is_none());
            let generation = lease.lock().unwrap().as_ref().unwrap().generation.clone();
            watchdog.prompt_answered(Some("turn-1"));
            assert!(lease.lock().unwrap().is_none());
            assert!(poll("turn-1", now + Duration::from_secs(1)).is_none());
            assert!(
                lease.lock().unwrap().is_none(),
                "settled marker re-armed a durable lease"
            );
            assert!(poll("turn-1", now + AGY_TURN_NO_PROGRESS_TIMEOUT * 2).is_none());
            assert!(poll("turn-2", now + AGY_TURN_NO_PROGRESS_TIMEOUT * 3).is_none());
            assert_ne!(
                lease.lock().unwrap().as_ref().unwrap().generation,
                generation
            );
            assert!(poll("turn-1", now + AGY_TURN_NO_PROGRESS_TIMEOUT * 3).is_none());
            assert_eq!(
                lease.lock().unwrap().as_ref().unwrap().provider_turn_id,
                "turn-2"
            );
            let armed = lease.lock().unwrap().clone();
            watchdog.prompt_answered(Some("turn-1"));
            watchdog.prompt_answered(None);
            assert_eq!(
                *lease.lock().unwrap(),
                armed,
                "an earlier turn's answer leaves the armed turn its lease"
            );
            assert_eq!(
                poll("turn-2", now + AGY_TURN_NO_PROGRESS_TIMEOUT * 4),
                Some("turn-2".to_string())
            );
            watchdog.prompt_answered(Some("turn-2"));
            watchdog.prompt_answered(Some("turn-3"));
            assert!(poll("turn-3", now + AGY_TURN_NO_PROGRESS_TIMEOUT * 5).is_none());
            assert!(lease.lock().unwrap().is_none());
            watchdog.stop();
        })
        .await
        .unwrap();
        assert_eq!(
            db.query_opt_text(
                "SELECT state FROM codex_watchdog_leases WHERE provider_turn_id = 'turn-1'",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("disarmed")
        );
        assert_eq!(
            db.query_opt_text(
                "SELECT CAST(COUNT(*) AS TEXT) FROM codex_watchdog_lifecycle WHERE kind = 'armed' AND provider_turn_id = 'turn-1'",
                (),
            ).await.unwrap().as_deref(),
            Some("1")
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_yielded_turn_holds_no_lease_until_a_turn_is_served_again() {
        let db = Arc::new(cairn_db::storage::migrated_test_db("agy-yielded-watchdog.db").await);
        db.execute_batch(
            "INSERT INTO sessions (id, chat_id, backend, status, sequence, created_at, updated_at)
             VALUES ('sess-1', 'chat', 'agy', 'open', 1, 1, 1);
             INSERT INTO runs (id, status, session_id, created_at, updated_at, start_mode)
             VALUES ('run-1', 'live', 'sess-1', 1, 1, 'new');",
        )
        .await
        .unwrap();
        let polled = db.clone();
        tokio::task::spawn_blocking(move || {
            let lease = Arc::new(Mutex::new(None));
            let mut state = AgyWatchdogState {
                clock: ClaudeTurnProgressWatchdog::new(AGY_TURN_NO_PROGRESS_TIMEOUT),
            };
            let poll = |state: &mut AgyWatchdogState, occupancy: RunOccupancy, at| {
                state.poll(
                    Some(&occupancy),
                    at,
                    &polled,
                    &lease,
                    WatchdogProcess {
                        run_id: "run-1",
                        session_id: Some("sess-1"),
                        boot_id: "boot-1",
                    },
                )
            };
            let held = || lease.lock().unwrap().clone();
            let serving = |turn: &str| RunOccupancy::ServingTurn(turn.into());
            let awaiting = |turn: &str| RunOccupancy::AwaitingHost {
                turn_id: turn.into(),
            };

            let now = Instant::now();
            assert_eq!(poll(&mut state, serving("turn-1"), now), None);
            let first = held().unwrap().generation;
            state.clock.set_pending_tool_count(1);
            let waited = now + AGY_TURN_NO_PROGRESS_TIMEOUT * 2;
            assert_eq!(poll(&mut state, awaiting("turn-1"), waited), None);
            assert_eq!(held(), None);

            assert_eq!(poll(&mut state, serving("turn-1"), waited), None);
            assert_ne!(held().unwrap().generation, first);
            let silent = waited + AGY_TURN_NO_PROGRESS_TIMEOUT;
            assert_eq!(
                poll(&mut state, serving("turn-1"), silent),
                None,
                "the outstanding tool still suppresses the clock"
            );
            assert_eq!(poll(&mut state, awaiting("turn-1"), silent), None);

            assert_eq!(poll(&mut state, serving("turn-2"), silent), None);
            assert_eq!(held().unwrap().provider_turn_id, "turn-2");
            assert_eq!(
                poll(
                    &mut state,
                    serving("turn-2"),
                    silent + AGY_TURN_NO_PROGRESS_TIMEOUT
                )
                .as_deref(),
                Some("turn-2")
            );

            let later = silent + AGY_TURN_NO_PROGRESS_TIMEOUT * 2;
            state.clock.observe_turn(Some("turn-3"), later);
            assert_eq!(poll(&mut state, serving("turn-3"), later), None);
            assert_eq!(held().unwrap().provider_turn_id, "turn-3");
            let rename = |from: &str, to: &str| {
                let db = polled.clone();
                let sql = format!("ALTER TABLE {from} RENAME TO {to}");
                run_backend_db(AGY_BACKEND_NAME, async move {
                    db.execute_batch(&sql)
                        .await
                        .map_err(|error| error.to_string())
                })
                .unwrap();
            };
            let failed = held();
            rename("codex_watchdog_leases", "unavailable_leases");
            assert_eq!(poll(&mut state, awaiting("turn-3"), later), None);
            assert_eq!(held(), failed, "a failed release keeps its lease");
            rename("unavailable_leases", "codex_watchdog_leases");
            assert_eq!(poll(&mut state, serving("turn-3"), later), None);
            assert_ne!(held(), failed);
            assert_eq!(held().unwrap().provider_turn_id, "turn-3");
            assert_eq!(poll(&mut state, RunOccupancy::Idle, later), None);
            assert_eq!(held(), None);
        })
        .await
        .unwrap();
        for (turn, reason) in [
            ("turn-1", "turn_yielded"),
            ("turn-2", "provider_turn_replaced"),
            ("turn-3", "turn_released"),
        ] {
            assert_eq!(
                db.query_opt_text(
                    "SELECT state || '/' || terminal_reason FROM codex_watchdog_leases
                      WHERE provider_turn_id = ?1",
                    (turn,),
                )
                .await
                .unwrap(),
                Some(format!("disarmed/{reason}"))
            );
        }
    }

    const CONVERSATION: &str = "7c635533-4371-46f3-afaf-a120749e05c0";

    struct RecordingHost {
        emitter: Arc<dyn cairn_platform::services::emitter::EventEmitter>,
        capturing: Arc<CapturingEmitter>,
        rows: Mutex<Vec<EventInsert>>,
        finalized: Mutex<Vec<TranscriptEvent>>,
        ends: Mutex<Vec<AgyTurnEnd>>,
        errors: Mutex<Vec<String>>,
        eofs: Mutex<usize>,
        context_usages: Mutex<Vec<(u64, Option<u64>)>>,
        last_prompt: Option<u64>,
        serving: PromptAnswer,
        process_state: Arc<AgentProcessState>,
        owed_at: Mutex<Vec<(&'static str, bool)>>,
    }

    impl RecordingHost {
        fn note_owed(&self, at: &'static str) {
            let Some(prompt) = self.last_prompt else {
                return;
            };
            let owed = self.process_state.owes_prompt_output("run-1", prompt);
            self.owed_at.lock().unwrap().push((at, owed));
        }
    }

    impl Default for RecordingHost {
        fn default() -> Self {
            let capturing = Arc::new(CapturingEmitter::new());
            let emitter: Arc<dyn cairn_platform::services::emitter::EventEmitter> =
                capturing.clone();
            Self {
                emitter,
                capturing,
                rows: Mutex::new(Vec::new()),
                finalized: Mutex::new(Vec::new()),
                ends: Mutex::new(Vec::new()),
                errors: Mutex::new(Vec::new()),
                eofs: Mutex::new(0),
                context_usages: Mutex::new(Vec::new()),
                last_prompt: None,
                serving: PromptAnswer::default(),
                process_state: Arc::default(),
                owed_at: Mutex::default(),
            }
        }
    }

    impl TranscriptHost for RecordingHost {
        fn insert_event(&self, event: EventInsert) -> Result<bool, String> {
            self.rows.lock().unwrap().push(event);
            Ok(true)
        }
        fn finalize_stream(
            &self,
            stream_id: &str,
            _version: i32,
            event: Option<TranscriptEvent>,
            _counts: TokenCounts,
        ) -> Result<FinalizedStream, String> {
            self.note_owed("text stored");
            let ev = event.expect("finalized assistant event");
            let data_json = ev.clone().observed().to_event_json();
            self.finalized.lock().unwrap().push(ev);
            Ok(FinalizedStream {
                stream_id: stream_id.to_string(),
                event_id: stream_id.to_string(),
                run_id: "run-1".to_string(),
                session_id: Some("sess-1".to_string()),
                sequence: 1,
                created_at: 0,
                turn_id: None,
                event_type: "assistant".to_string(),
                data_json,
                outbox_entries: Vec::new(),
            })
        }
        fn streams_changed(&self, _action: &str) {}
        fn event_committed(&self, _id: &str, _kind: &str, _data: &str, _counts: TokenCounts) {}
    }

    impl AgyHost for RecordingHost {
        fn transcripts(&self) -> &dyn TranscriptHost {
            self
        }
        fn emitter(&self) -> &Arc<dyn cairn_platform::services::emitter::EventEmitter> {
            &self.emitter
        }
        fn error(&self, message: &str) {
            self.errors.lock().unwrap().push(message.to_string());
        }
        fn first_output(&self) {}
        fn subscription_tier(&self, _id: Option<&str>, _name: Option<&str>) {}
        fn answered_turn(&self, prompt_id: Option<u64>) -> AnsweredTurn {
            self.note_owed("launch lock taken");
            if prompt_id != self.last_prompt {
                return AnsweredTurn::Earlier;
            }
            AnsweredTurn::Current(self.serving.clone())
        }
        fn complete(&self, end: AgyTurnEnd, answer: &PromptAnswer, _terminal_tool_called: bool) {
            assert_eq!(answer, &self.serving);
            self.ends.lock().unwrap().push(end);
        }
        fn recover_watchdog(&self, _identity: &WatchdogIdentity, _now: i64) -> Result<(), String> {
            Ok(())
        }
        fn eof(&self) {
            *self.eofs.lock().unwrap() += 1;
        }
        fn context_usage(&self, used_tokens: u64, context_window: Option<u64>) {
            self.context_usages
                .lock()
                .unwrap()
                .push((used_tokens, context_window));
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn streams_thinking_and_text_finalizes_before_tool_and_records_exact_context() {
        let db = Arc::new(cairn_db::storage::migrated_test_db("agy-acp-stream.db").await);
        db.execute_batch(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w1', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p1', 'w1', 'P', 'p', '/tmp/p', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES ('job-1', 'p1', 'running', 1, 1);",
        )
        .await
        .unwrap();
        crate::sessions::create_with_id(&db, "sess-1", Some("job-1"), None, "agy")
            .await
            .unwrap();
        db.execute(
            "INSERT INTO runs (id, job_id, session_id, status, created_at, updated_at)
             VALUES ('run-1', 'job-1', 'sess-1', 'live', 1, 1)",
            (),
        )
        .await
        .unwrap();

        let host = Arc::new(RecordingHost::default());
        let runtime = AgyRuntime {
            process_state: Arc::new(AgentProcessState::default()),
            boot_id: "boot-1".to_string(),
            host: host.clone(),
        };

        let turn_usage = neutral_usage(&AcpTurnUsage {
            input_tokens: Some(5003),
            output_tokens: Some(227),
            cached_read_tokens: Some(721),
            cached_write_tokens: Some(0),
            thought_tokens: Some(86),
            total_tokens: Some(5951),
        });

        let events = SessionEvents::agy_replay(vec![
            SessionEvent::Started {
                backend_session_id: Some(CONVERSATION.to_string()),
                model: Some("gemini-4-neon".to_string()),
            },
            SessionEvent::ThinkingDelta {
                text: "Let me inspect ".to_string(),
            },
            SessionEvent::ThinkingDelta {
                text: "the README.".to_string(),
            },
            SessionEvent::TextDelta {
                text: "Reading ".to_string(),
                parent_tool_use_id: None,
            },
            SessionEvent::TextDelta {
                text: "README.".to_string(),
                parent_tool_use_id: None,
            },
            SessionEvent::ToolCall {
                id: "call_1".to_string(),
                name: "mcp__cairn__read".to_string(),
                input: serde_json::json!({"paths": ["file:README.md"]}),
                parent_tool_use_id: None,
            },
            SessionEvent::ToolResult {
                tool_use_id: "call_1".to_string(),
                content: "# Cairn".to_string(),
                is_error: false,
            },
            SessionEvent::TextDelta {
                text: "All done.".to_string(),
                parent_tool_use_id: None,
            },
            SessionEvent::ContextUsage {
                used_tokens: 3085,
                context_window: Some(1_048_576),
            },
            SessionEvent::TurnComplete {
                status: TurnStatus::Completed,
                text: None,
                structured: None,
                usage: Some(turn_usage),
                cost_usd: None,
                error: None,
                host_interrupted: false,
                prompt_id: None,
            },
        ]);

        let db_clone = db.clone();
        tokio::task::spawn_blocking(move || {
            runtime.reader_thread("run-1", Some("sess-1".to_string()), true, events, db_clone);
        })
        .await
        .unwrap();

        let recorded_backend = db
            .query_opt_text("SELECT backend_id FROM sessions WHERE id = 'sess-1'", ())
            .await
            .unwrap();
        assert_eq!(recorded_backend.as_deref(), Some(CONVERSATION));

        let finalized = host.finalized.lock().unwrap().clone();
        assert_eq!(finalized.len(), 2);
        assert_eq!(
            finalized[0].thinking.as_deref(),
            Some("Let me inspect the README.")
        );
        assert_eq!(finalized[0].content.as_deref(), Some("Reading README."));
        assert_eq!(finalized[1].content.as_deref(), Some("All done."));
        assert!(host.capturing.has_event("streaming-update"));

        assert_eq!(
            *host.context_usages.lock().unwrap(),
            vec![(3085, Some(1_048_576))]
        );

        let rows = host.rows.lock().unwrap();
        let result_row = rows
            .iter()
            .find(|r| r.event_type == "result:success")
            .expect("result:success row");
        let parsed: serde_json::Value = serde_json::from_str(&result_row.data).unwrap();
        assert_eq!(parsed["raw"]["contextWindow"], 1_048_576);
        assert_eq!(parsed["raw"]["lastModelCallTokens"], 3085);
        assert_eq!(result_row.output_tokens, Some(227));
        assert_eq!(result_row.thinking_tokens, Some(86));

        assert_eq!(*host.ends.lock().unwrap(), vec![AgyTurnEnd::Completed]);
        assert_eq!(*host.eofs.lock().unwrap(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_completed_turn_without_closing_text_is_silent() {
        let db = Arc::new(cairn_db::storage::migrated_test_db("agy-acp-silent.db").await);
        db.execute_batch(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w1', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p1', 'w1', 'P', 'p', '/tmp/p', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES ('job-1', 'p1', 'running', 1, 1);
             INSERT INTO runs (id, job_id, status, created_at, updated_at)
             VALUES ('run-1', 'job-1', 'live', 1, 1);",
        )
        .await
        .unwrap();
        let text = |text: &str| SessionEvent::TextDelta {
            text: text.to_string(),
            parent_tool_use_id: None,
        };
        let thinking = || SessionEvent::ThinkingDelta {
            text: "Hm.".to_string(),
        };
        let call = || SessionEvent::ToolCall {
            id: "call-1".to_string(),
            name: "mcp__cairn__read".to_string(),
            input: serde_json::json!({}),
            parent_tool_use_id: None,
        };
        let result = || SessionEvent::ToolResult {
            tool_use_id: "call-1".to_string(),
            content: "ok".to_string(),
            is_error: false,
        };
        let silent = |tool_in_flight| AgyTurnEnd::Silent { tool_in_flight };
        for (mut events, host_interrupted, terminal_tool, expected) in [
            (vec![], false, false, silent(false)),
            (vec![thinking(), text("\n")], false, false, silent(false)),
            (
                vec![text("Reading."), call(), result()],
                false,
                false,
                silent(false),
            ),
            (vec![text("Reading."), call()], false, false, silent(true)),
            (
                vec![call(), result(), text("Done.")],
                false,
                false,
                AgyTurnEnd::Completed,
            ),
            (vec![call(), result()], true, false, AgyTurnEnd::Completed),
            (vec![call(), result()], false, true, AgyTurnEnd::Completed),
        ] {
            events.push(SessionEvent::TurnComplete {
                status: TurnStatus::Completed,
                text: None,
                structured: None,
                usage: None,
                cost_usd: None,
                error: None,
                host_interrupted,
                prompt_id: None,
            });
            let host = Arc::new(RecordingHost::default());
            let process_state = Arc::new(AgentProcessState::default());
            let process = crate::agent_process::process::ActiveProcess::new(
                Arc::new(Mutex::new(None)),
                Arc::new(Mutex::new(None)),
                None,
                Some("job-1".to_string()),
            );
            process
                .terminal_tool_called
                .store(terminal_tool, Ordering::Release);
            process_state
                .register_process("run-1".to_string(), process)
                .unwrap();
            let runtime = AgyRuntime {
                process_state,
                boot_id: "boot-1".to_string(),
                host: host.clone(),
            };
            let db = db.clone();
            tokio::task::spawn_blocking(move || {
                runtime.reader_thread("run-1", None, false, SessionEvents::agy_replay(events), db);
            })
            .await
            .unwrap();

            let is_silent = matches!(expected, AgyTurnEnd::Silent { .. });
            assert_eq!(*host.ends.lock().unwrap(), vec![expected]);
            let rows = host.rows.lock().unwrap();
            let settled = rows.last().unwrap();
            assert_eq!(settled.event_type == "result:error", is_silent);
            assert_eq!(settled.data.contains(AGY_SILENT_END), is_silent);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn interrupted_and_refused_turns_report_matching_turn_ends() {
        let db = Arc::new(cairn_db::storage::migrated_test_db("agy-acp-ends.db").await);
        let host = Arc::new(RecordingHost::default());
        let runtime = AgyRuntime {
            process_state: Arc::new(AgentProcessState::default()),
            boot_id: "boot-1".to_string(),
            host: host.clone(),
        };

        let events = SessionEvents::agy_replay(vec![
            SessionEvent::TurnComplete {
                status: TurnStatus::Interrupted,
                text: None,
                structured: None,
                usage: None,
                cost_usd: None,
                error: Some("Antigravity turn interrupted by operator".to_string()),
                host_interrupted: true,
                prompt_id: None,
            },
            SessionEvent::ProviderRefused {
                refusal: ProviderRefusal::AuthenticationRequired,
                evidence: "Authentication required".to_string(),
            },
            SessionEvent::TurnComplete {
                status: TurnStatus::Failed,
                text: None,
                structured: None,
                usage: None,
                cost_usd: None,
                error: Some("Authentication required".to_string()),
                host_interrupted: false,
                prompt_id: None,
            },
        ]);

        let db_clone = db.clone();
        tokio::task::spawn_blocking(move || {
            runtime.reader_thread("run-1", None, false, events, db_clone);
        })
        .await
        .unwrap();

        let ends = host.ends.lock().unwrap().clone();
        assert_eq!(
            ends,
            vec![
                AgyTurnEnd::Interrupted {
                    message: "Antigravity turn interrupted by operator".to_string(),
                    host_requested: true,
                },
                AgyTurnEnd::Refused {
                    refusal: ProviderRefusal::AuthenticationRequired,
                    evidence: "Authentication required".to_string(),
                    message: "Authentication required".to_string(),
                    tool_in_flight: false,
                },
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_earlier_prompts_answer_leaves_the_served_turn_to_its_own() {
        let db = Arc::new(cairn_db::storage::migrated_test_db("agy-acp-earlier.db").await);
        db.execute_batch(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w1', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
             VALUES ('p1', 'w1', 'P', 'p', '/tmp/p', 1, 1);
             INSERT INTO jobs(id, project_id, status, created_at, updated_at)
             VALUES ('job-1', 'p1', 'running', 1, 1);
             INSERT INTO runs (id, job_id, status, created_at, updated_at)
             VALUES ('run-1', 'job-1', 'live', 1, 1);
             INSERT INTO turns (id, session_id, run_id, job_id, sequence, state, created_at, updated_at)
             VALUES ('turn-new', 'sess-1', 'run-1', 'job-1', 1, 'running', 1, 1);",
        )
        .await
        .unwrap();
        let process_state = Arc::new(AgentProcessState::default());
        process_state
            .register_process(
                "run-1".to_string(),
                crate::agent_process::process::ActiveProcess::new(
                    Arc::new(Mutex::new(None)),
                    Arc::new(Mutex::new(None)),
                    None,
                    None,
                ),
            )
            .unwrap();
        process_state.begin_turn("run-1", "turn-new");
        let host = Arc::new(RecordingHost {
            last_prompt: Some(3),
            serving: PromptAnswer {
                prompt_id: Some(3),
                process: process_state.capture_process_identity("run-1"),
                turn: process_state.capture_turn_owner("run-1", "turn-new"),
            },
            process_state: process_state.clone(),
            ..Default::default()
        });
        let runtime = AgyRuntime {
            process_state,
            boot_id: "boot-1".to_string(),
            host: host.clone(),
        };
        let end = |prompt_id, status, error: Option<&str>| SessionEvent::TurnComplete {
            status,
            text: None,
            structured: None,
            usage: None,
            cost_usd: None,
            error: error.map(str::to_string),
            host_interrupted: false,
            prompt_id: Some(prompt_id),
        };
        let events = SessionEvents::agy_replay(vec![
            SessionEvent::ProviderRefused {
                refusal: ProviderRefusal::AuthenticationRequired,
                evidence: "Authentication required".to_string(),
            },
            end(2, TurnStatus::Failed, Some("Authentication required")),
            SessionEvent::TextDelta {
                text: "Done.".to_string(),
                parent_tool_use_id: None,
            },
            end(3, TurnStatus::Completed, None),
        ]);
        tokio::task::spawn_blocking(move || {
            runtime.reader_thread("run-1", None, false, events, db);
        })
        .await
        .unwrap();

        assert_eq!(
            *host.owed_at.lock().unwrap(),
            [
                ("launch lock taken", true),
                ("text stored", true),
                ("launch lock taken", false),
            ],
            "a prompt's output is owed until its last text is stored, and no longer than that"
        );
        assert_eq!(*host.ends.lock().unwrap(), vec![AgyTurnEnd::Completed]);
        let results: Vec<_> = host
            .rows
            .lock()
            .unwrap()
            .iter()
            .map(|row| (row.event_type.clone(), row.turn_id.clone()))
            .collect();
        assert_eq!(
            results,
            [
                ("result:error".to_string(), None),
                ("result:success".to_string(), Some("turn-new".to_string())),
            ]
        );
    }
}
