use super::admission::{consume_deferred_goal_terminal, TurnStart, TurnStarter};
use super::host::{answer_server_request, CodexRuntime, RefusedHandoff};
use super::items::{
    codex_compaction_event_from_completed_item, handle_item_started, is_tool_item,
    record_tool_completion, OpenToolCall,
};
use super::owners::{
    clear_provider_turn_if_current, names_a_superseded_turn, turn_id_or_cached, CodexReaderOwners,
};
use super::progress::notification_label;
use super::turn_end::{
    account_retired_notification, codex_turn_completion, handle_provider_error,
    ProviderTurnFailureState,
};
use super::watchdog::OwnedCodexWatchdog;
use crate::agent_process::attach_requests::AttachRequest;
use crate::agent_process::completion::{
    CodexTurnContext, ProviderInterruption, SessionTurnOutcome, TurnFailureDisposition,
};
use crate::agent_process::process::{AgentProcessState, ProcessIdentity};
use crate::agent_process::stream::TranscriptEvent;
use crate::backends::codex::events::{
    emit_codex_command_output_delta, emit_codex_run_turn_completed, finalize_agent_message,
    finalize_streaming, handle_agent_message_delta, handle_reasoning_delta,
    store_codex_zero_item_response_event, store_event, terminal_tool_called_for_run,
};
use crate::backends::codex::json_string;
use crate::backends::codex::protocol::StreamingState;
use cairn_db::storage::LocalDb;
use cairn_domain::ContextTokenState;
use cairn_models::interface::session::InterruptCause;
use cairn_models::usage::codex_rate_limits::codex_rate_limit_snapshot_from_value;
use cairn_models::wire::codex_app_server::{
    classify_codex_refusal, context_usage, notification_turn_id, CodexErrorInfo,
    CodexTurnUsageAccumulator, Notification, ProviderTurnStatus,
};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Instant;

pub(super) fn codex_context_tokens_from_notification(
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
        // WHY: Codex streams only the effective window, never its auto-compact threshold.
        auto_compact_limit: None,
        reasoning_tokens: Some(context.reasoning_tokens),
        last_output_tokens: Some(context.last_output_tokens),
        captured_at,
        estimate: false,
    })
}

enum Ingress {
    Provider(Value),
    Attach(AttachRequest),
}

fn next_ingress(
    notifications: &crossbeam_channel::Receiver<Value>,
    attach_requests: &crossbeam_channel::Receiver<AttachRequest>,
) -> Option<Ingress> {
    crossbeam_channel::select! {
        recv(notifications) -> message => message.ok().map(Ingress::Provider),
        recv(attach_requests) -> request => match request {
            Ok(request) => Some(Ingress::Attach(request)),
            Err(_) => notifications.recv().ok().map(Ingress::Provider),
        },
    }
}

#[derive(Clone, Copy)]
pub(super) struct ReaderContext<'a> {
    pub(super) host: &'a CodexRuntime,
    pub(super) emitter: &'a Arc<dyn cairn_platform::services::emitter::EventEmitter>,
    pub(super) run_id: &'a str,
    pub(super) session_id: Option<&'a str>,
    pub(super) run_db: &'a Arc<LocalDb>,
    pub(super) current_turn_id: &'a Arc<Mutex<Option<String>>>,
    pub(super) registration: &'a ProcessIdentity,
    pub(super) owned_watchdog: &'a OwnedCodexWatchdog,
    pub(super) ephemeral: bool,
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
        let mut accounting_provider_id = current_turn_id.lock().ok().and_then(|id| id.clone());
        let mut last_agent_message_text: Option<String> = None;
        let mut open_tool_calls: HashMap<String, OpenToolCall> = HashMap::new();
        let mut tool_output_chars: HashMap<String, i32> = HashMap::new();
        let mut terminal_tool_suspended = false;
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

        let starter = TurnStarter {
            host,
            registration: &registration,
            owned_watchdog: &owned_watchdog,
            current_turn_id: &current_turn_id,
            run_id,
            ephemeral,
        };
        let context = ReaderContext {
            host,
            emitter,
            run_id,
            session_id: session_id.as_deref(),
            run_db: &run_db,
            current_turn_id: &current_turn_id,
            registration: &registration,
            owned_watchdog: &owned_watchdog,
            ephemeral,
        };
        macro_rules! start_provider_turn {
            ($start:ident, $turn_id:expr $(, $unattached:expr)?) => {{
                let turn_id: &str = $turn_id;
                let outcome =
                    starter.$start(&mut owners, &mut deferred_goal_turns, turn_id $(, $unattached)?);
                if outcome == TurnStart::Started {
                    accounting_provider_id = Some(turn_id.to_string());
                    terminal_tool_suspended = false;
                    usage_accumulator.start_turn();
                }
                outcome
            }};
        }
        let (attach_token, attach_requests) = host.process_state.attach_requests.listen(run_id);

        // WHY: turn/start answers with the id of a goal turn the prompt joined, whose own start may never arrive.
        let mut refused = false;
        if !ephemeral {
            if let Some(delivered) = accounting_provider_id.clone() {
                refused = start_provider_turn!(start_opening, &delivered) == TurnStart::Refused;
            }
        }

        let mut ingress_index = 0usize;
        loop {
            if refused {
                break;
            }
            let msg = match next_ingress(&notifications, &attach_requests) {
                None => break,
                Some(Ingress::Attach(request)) => {
                    let outcome =
                        start_provider_turn!(attach, &request.provider_turn, &request.owner);
                    let _ = request.attached.send(outcome == TurnStart::Started);
                    if outcome == TurnStart::Refused {
                        break;
                    }
                    continue;
                }
                Some(Ingress::Provider(msg)) => msg,
            };
            ingress_index += 1;
            let received = (Instant::now(), chrono::Utc::now().timestamp());
            if !host
                .process_state
                .is_process_identity_current(&registration)
            {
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
                if cached.as_deref().is_some_and(|id| id != turn_id)
                    && owners.accepts_content(
                        &host.process_state,
                        cached.as_deref(),
                        &current_turn_id,
                    )
                {
                    if !owners.knows(turn_id) {
                        log::info!(
                            "Codex turn {turn_id} on run {run_id} ran before the delivered turn {cached:?}; only its usage is counted"
                        );
                        owners.account_only(turn_id);
                    }
                    continue;
                }
            }
            let shows_turn = matches!(
                notification,
                Notification::AgentMessageDelta { .. }
                    | Notification::ReasoningDelta { .. }
                    | Notification::ItemStarted { .. }
                    | Notification::ItemCompleted { .. }
                    | Notification::CommandOutputDelta { .. }
            ) || notification.ends_turn();
            if let Some(turn_id) = notification_turn_id(&msg).filter(|_| shows_turn && !ephemeral) {
                let current = current_turn_id.lock().ok().and_then(|id| id.clone());
                if current.as_deref() == Some(turn_id)
                    && !owners.knows(turn_id)
                    && start_provider_turn!(start_delivered, turn_id) == TurnStart::Refused
                {
                    break;
                }
            }
            // WHY: a code-mode cell outlives its turn; its result belongs to the turn it started in.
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
                            match host.host.handoff_refused(&registration, boundary_owner.as_ref(), &evidence) {
                                RefusedHandoff::ProcessRemains => continue,
                                RefusedHandoff::ProcessGone => break,
                            }
                        }
                        terminal_tool_suspended = true;
                        finalize_streaming(
                            host, &run_db, emitter, &mut streaming_state, session_id.as_deref(),
                        );
                        if host.host.artifact_handoff(&registration, boundary_owner.as_ref()) {
                            owners.freeze_accounting(provider_id.as_deref(), std::mem::take(&mut usage_accumulator));
                            owned_watchdog.disarm_turn(provider_id.as_deref(), "artifact_handoff");
                            emit_codex_run_turn_completed(emitter, run_id);
                        }
                    }
                };
            }

            match notification {
                Notification::ServerRequest { .. }
                | Notification::AuthTokensRefreshRequest { .. } => {}
                Notification::TurnStarted { turn_id } => {
                    let Some(turn_id) = turn_id else {
                        usage_accumulator.start_turn();
                        continue;
                    };
                    if start_provider_turn!(start, turn_id) == TurnStart::Refused {
                        break;
                    }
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
                    handle_item_started(
                        context,
                        item,
                        &msg,
                        &owners,
                        &mut open_tool_calls,
                        &mut streaming_state,
                    );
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
                                    host.process_state.forget_all_affordances_seen(run_id);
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
                    error_message,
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

                    // WHY: published before finalization because recovery may be waiting for it.
                    log::info!(
                        "codex provider turn terminal notification observed: kind=turn/completed provider_turn_id={:?} observed_at_ms={}",
                        completed_provider_turn_id,
                        chrono::Utc::now().timestamp_millis()
                    );
                    // WHY: a lease live while completion parks the run warm is claimable for an ended turn.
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
                        {
                            if state.capacity_message.is_some() {
                                state.terminalized = host.host.capacity_failure(owner.as_ref());
                            } else if let Some(refusal) =
                                classify_codex_refusal(error_info, error_message)
                            {
                                finalize_streaming(
                                    host,
                                    &run_db,
                                    emitter,
                                    &mut streaming_state,
                                    session_id.as_deref(),
                                );
                                state.terminalized =
                                    host.host.provider_refusal(owner.as_ref(), &refusal);
                            }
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
                        store_codex_zero_item_response_event(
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
                            fatal_cause: None,
                        },
                    );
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
                    if ephemeral {
                        break;
                    }
                }
                error @ Notification::Error { .. } => {
                    if handle_provider_error(
                        context,
                        error,
                        ingress_index,
                        received,
                        &mut owners,
                        &deferred_goal_turns,
                        &mut usage_accumulator,
                        accounting_provider_id.as_deref(),
                        &mut provider_turn_failures,
                        &mut streaming_state,
                    )
                    .is_break()
                    {
                        break;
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

        host.process_state
            .attach_requests
            .unlisten(run_id, &attach_token);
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

        host.host.reader_closed();
    }
}
