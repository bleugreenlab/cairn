use super::diagnostics::{validate_claude_init, StderrWatch};
use super::runtime::{ClaudeEof, ClaudeRuntime, NativeCompaction, CLAUDE_BACKEND_NAME};
use super::streaming::{
    emit_streaming_delta, finalize_streaming_message, flush_pending_assistant_before_suppress,
    handle_stream_event, merge_pending_assistant, StreamingState,
};
use super::turn_result::{
    claude_rate_limit_snapshot, claude_result_outcome, dispatch_claude_result,
    emit_claude_context_snapshot, record_claude_reported_window, ClaudeResultContext,
};
use super::watchdog::{
    arm_claude_watchdog_lease, claude_lease_phase_after_delta, claude_lease_phase_after_event,
    disarm_claude_watchdog_lease, record_claude_watchdog_lifecycle, refresh_claude_watchdog_lease,
    replace_claude_watchdog_lease, served_turn, settle_claude_watchdog_turn,
    spawn_claude_watchdog_worker, ClaudeLeaseSettler, ClaudeSettleRegistration,
    ClaudeTurnProgressWatchdog, CLAUDE_TURN_NO_PROGRESS_TIMEOUT,
};
use crate::agent_process::completion::ClaudeTurnContext;
use crate::agent_process::process::RunOccupancy;
use crate::agent_process::stream::{TokenCounts, TranscriptEvent, TranscriptJson};
use crate::agent_process::turn_boundary::{
    should_interrupt_terminal_tool_at_boundary, TurnBoundaryChecker,
};
use crate::backends::run_state::set_session_backend_id;
use crate::transcripts::stream_store::{abort_stream, EventInsert};
use cairn_common::ids;
use cairn_common::security::ObservedSafe;
use cairn_db::storage::LocalDb;
use cairn_models::session::events::SessionEvent;
use cairn_models::wire::claude_stream::{
    cumulative_safety_stops, parse_thinking_tokens_estimate, terminal_provider_depletion,
    ClaudeEvent, ControlResponseInner, Init, PendingRefusal, ProviderDepletion, StreamEvidence,
    Usage,
};
use std::collections::HashSet;
use std::io::BufRead;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

impl ClaudeRuntime {
    #[allow(clippy::too_many_arguments)]
    pub fn reader_thread(
        host: &ClaudeRuntime,
        run_id: &str,
        session_id: Option<String>,
        selected_model: Option<String>,
        confirm_backend_id_after_init: bool,
        stdout: Box<dyn std::io::BufRead + Send>,
        mut stderr_watch: Option<StderrWatch>,
        run_db: Arc<LocalDb>,
    ) {
        log::debug!("reader_thread: started");
        let thread_start = std::time::Instant::now();
        log::debug!("[PROFILE] Reader thread started");
        let mut lines_read: u64 = 0;
        let mut first_event_logged = false;
        let mut first_stdout_logged = false;
        let mut parse_metrics = crate::agent_process::stream::ParseMetrics::default();
        let mut read_failures: usize = 0;
        let mut boundary_checker = TurnBoundaryChecker::new();
        let mut terminal_tool_suspended = false;
        // WHY: the boundary interrupt's delayed `Result{is_error}` ack is not a follow-up crash.
        let mut terminal_interrupt_ack_pending = false;
        let mut streaming_state: Option<StreamingState> = None;
        let mut last_thinking_tokens: Option<u32> = None;
        let mut pending_thinking_tokens: Option<u32> = None;
        let mut pending_delta_usage: Option<Usage> = None;
        let mut pending_final_assistant_event: Option<TranscriptEvent> = None;
        let mut backend_id_confirmed = !confirm_backend_id_after_init;
        let mut pending_tool_ids = HashSet::<String>::new();
        let progress_watchdog = Arc::new(Mutex::new(ClaudeTurnProgressWatchdog::new(
            CLAUDE_TURN_NO_PROGRESS_TIMEOUT,
        )));
        let durable_watchdog = Arc::new(Mutex::new(None));
        let _settle_registration = ClaudeSettleRegistration::register(
            host.process_state.clone(),
            run_id,
            ClaudeLeaseSettler {
                db: run_db.clone(),
                clock: progress_watchdog.clone(),
                slot: durable_watchdog.clone(),
            },
        );
        let mut lease_progress = crate::runs::watchdog_ledger::WatchdogProgressWriter::default();
        let mut lease_phase = crate::runs::watchdog_ledger::WatchdogPhase::ProviderProgress;
        if let Ok(mut watchdog) = progress_watchdog.lock() {
            let occupancy = host.process_state.get_occupancy(run_id);
            let current_turn = served_turn(occupancy.as_ref());
            watchdog.observe_turn(current_turn, Instant::now());
            if let (Some(session_id), Some(turn_id)) = (session_id.as_deref(), current_turn) {
                match arm_claude_watchdog_lease(
                    run_db.clone(),
                    run_id,
                    session_id,
                    turn_id,
                    &host.boot_id,
                ) {
                    Ok(identity) => *durable_watchdog.lock().unwrap() = Some(identity),
                    Err(error) => log::error!(
                        "Failed to initially arm durable Claude watchdog for run {run_id}: {error}; the watchdog worker will retry"
                    ),
                }
            }
        }
        let watchdog_alive = Arc::new(AtomicBool::new(true));
        spawn_claude_watchdog_worker(
            host.clone(),
            run_id.to_string(),
            session_id.clone(),
            run_db.clone(),
            progress_watchdog.clone(),
            durable_watchdog.clone(),
            watchdog_alive.clone(),
        );

        let terminal_tool_flag = host
            .process_state
            .processes
            .lock()
            .ok()
            .and_then(|p| p.get(run_id).map(|proc| proc.terminal_tool_called.clone()))
            .unwrap_or_else(|| Arc::new(std::sync::atomic::AtomicBool::new(false)));

        let mut evidence = StreamEvidence::default();
        let mut persisted_rate_limit_quarantine = false;
        // WHY: the CLI reports credit exhaustion as an assistant error before a generic result.
        let mut pending_depletion: Option<ProviderDepletion> = None;
        let mut pending_refusal = PendingRefusal::default();
        let mut turn_saw_refusal = false;
        let mut safety_stops = 0;
        let mut depletion_handled = false;
        let mut turn_block_recorded = false;
        let mut blocking_reset = None;

        log::trace!("reader_thread: about to read lines");
        for line_result in stdout.lines() {
            let line = match line_result {
                Ok(l) => {
                    lines_read += 1;
                    if !first_stdout_logged {
                        let mut event =
                            crate::timing::ResumeTimingEvent::new("claude_first_stdout")
                                .elapsed(thread_start);
                        event.run_id = Some(run_id);
                        event.session_id = session_id.as_deref();
                        event.bytes = Some(l.len());
                        event.emit();
                        first_stdout_logged = true;
                        host.host.first_output();
                    }
                    if !l.contains("\"type\":\"stream_event\"") {
                        log::trace!(
                            "reader_thread: line {}: {}",
                            lines_read,
                            &l[..l.len().min(100)]
                        );
                    }
                    l
                }
                Err(e) => {
                    read_failures += 1;
                    log::debug!("reader_thread: error reading line: {}", e);
                    log::error!("Error reading line: {}", e);
                    continue;
                }
            };

            if line.trim().is_empty() {
                continue;
            }

            let parse_started = std::time::Instant::now();
            match parse_metrics.parse(&line) {
                Ok((event, raw)) => {
                    if !first_event_logged {
                        let mut timing =
                            crate::timing::ResumeTimingEvent::new("claude_first_parsed_event")
                                .elapsed(parse_started);
                        timing.run_id = Some(run_id);
                        timing.session_id = session_id.as_deref();
                        timing.count = Some(parse_metrics.failures);
                        timing.emit();
                        first_event_logged = true;
                    }
                    evidence.observe(&event);
                    if matches!(&event, ClaudeEvent::User { .. }) {
                        pending_depletion = None;
                        depletion_handled = false;
                        turn_block_recorded = false;
                        blocking_reset = None;
                    }
                    if let Some(depletion) = event.provider_depletion() {
                        pending_depletion = Some(depletion);
                    }
                    pending_refusal.observe(&event);
                    turn_saw_refusal |= pending_refusal.held().is_some();
                    if let Some(switch) = event.model_refusal_fallback() {
                        log::warn!(
                            "Claude Code switched run {run_id} from {} to {} after a refusal",
                            switch.original_model,
                            switch.fallback_model
                        );
                        host.process_state
                            .set_reported_model(run_id, switch.fallback_model);
                    }
                    if let Ok(mut watchdog) = progress_watchdog.lock() {
                        let now = Instant::now();
                        let occupancy = host.process_state.get_occupancy(run_id);
                        let current_turn = occupancy.as_ref().and_then(RunOccupancy::turn_id);
                        let settled =
                            current_turn.is_some_and(|turn_id| watchdog.is_settled(turn_id));
                        let changed =
                            !settled && watchdog.active_turn_id.as_deref() != current_turn;
                        watchdog.observe_turn(current_turn, now);
                        watchdog.record_forward_progress(now);
                        if changed {
                            if let (Some(session_id), Some(turn_id)) =
                                (session_id.as_deref(), served_turn(occupancy.as_ref()))
                            {
                                match replace_claude_watchdog_lease(
                                    run_db.clone(),
                                    &durable_watchdog,
                                    run_id,
                                    session_id,
                                    turn_id,
                                    &host.boot_id,
                                ) {
                                    Ok(()) => {
                                        lease_phase =
                                            crate::runs::watchdog_ledger::WatchdogPhase::ProviderProgress;
                                    }
                                    Err(error) => log::error!(
                                        "Failed to durably replace Claude watchdog for run {run_id}: {error}"
                                    ),
                                }
                            }
                        } else if let Some(identity) =
                            durable_watchdog.lock().ok().and_then(|guard| guard.clone())
                        {
                            if matches!(&event, ClaudeEvent::StreamEvent { .. }) {
                                lease_phase = claude_lease_phase_after_delta(lease_phase);
                            }
                            refresh_claude_watchdog_lease(
                                run_db.clone(),
                                &mut lease_progress,
                                &identity,
                                lease_phase,
                            );
                        }
                    }
                    if event.is_terminal() {
                        // WHY: stored before the run finalizes so the parent resumes onto a valid artifact.
                        if let Some(structured) = raw
                            .get("structured_output")
                            .filter(|v| !v.is_null())
                            .cloned()
                        {
                            host.host.capture_output(structured);
                        }
                    }

                    if let ClaudeEvent::System { subtype, data, .. } = &event {
                        if subtype == "init" && validate_claude_init(data, &[]).is_err() {
                            // WHY: snapshotting the stderr drain before the child closes would race the MCP error.
                            host.host.stop_process();
                            let diagnostics = stderr_watch
                                .take()
                                .map(StderrWatch::settle_with_diagnostics)
                                .map(|(_, diagnostics)| diagnostics)
                                .unwrap_or_default();
                            let error = validate_claude_init(data, &diagnostics)
                                .expect_err("missing Cairn tools remains invalid");
                            log::error!(
                                "Rejecting Claude launch without Cairn MCP tools for run {}: {}",
                                &run_id[..run_id.len().min(8)],
                                error
                            );
                            host.host.startup_rejected(&error);
                            break;
                        }
                        if subtype == "init" {
                            host.host.initialized();
                            if let Some(model) = data
                                .get("model")
                                .and_then(serde_json::Value::as_str)
                                .filter(|model| !model.is_empty())
                            {
                                host.process_state.set_reported_model(run_id, model);
                            }
                        }
                        if subtype == "compact_boundary" {
                            host.process_state.forget_all_affordances_seen(run_id);
                            host.host.native_compaction(NativeCompaction::of(data));
                        }
                    }

                    match cairn_models::session::events::claude::credential_event(&event) {
                        Some(SessionEvent::CredentialRejected) => {
                            log::info!(
                                "Claude run {} was refused with a 401 and is retrying",
                                &run_id[..run_id.len().min(8)]
                            );
                            host.host.credential_rejected();
                        }
                        Some(SessionEvent::CredentialAcknowledged { generation }) => {
                            host.host.credential_acknowledged(generation);
                        }
                        _ => {}
                    }

                    if !backend_id_confirmed {
                        if let ClaudeEvent::System {
                            subtype,
                            session_id: backend_session_id,
                            ..
                        } = &event
                        {
                            if subtype == "init" {
                                if let Some(ref sid) = session_id {
                                    if let Err(error) = set_session_backend_id(
                                        CLAUDE_BACKEND_NAME,
                                        &run_db,
                                        sid,
                                        backend_session_id,
                                    ) {
                                        log::warn!(
                                            "Failed to confirm Claude backend_id for session {}: {}",
                                            &sid[..sid.len().min(8)],
                                            error
                                        );
                                    } else {
                                        host.process_state
                                            .set_backend_session_id(run_id, backend_session_id);
                                        backend_id_confirmed = true;
                                    }
                                } else {
                                    backend_id_confirmed = true;
                                }
                            }
                        }
                    }

                    if let Some(init) = Init::of(&event) {
                        crate::agent_process::toolkits::report_declared_surface(run_id, &init);
                    }

                    if let ClaudeEvent::ControlResponse {
                        request_id,
                        response,
                    } = &event
                    {
                        match response {
                            ControlResponseInner::Success { .. } => {
                                log::info!(
                                    "Control request {} succeeded for run {}",
                                    &request_id[..request_id.len().min(8)],
                                    &run_id[..run_id.len().min(8)]
                                );
                            }
                            ControlResponseInner::Error { message } => {
                                log::warn!(
                                    "Control request {} failed for run {}: {:?}",
                                    &request_id[..request_id.len().min(8)],
                                    &run_id[..run_id.len().min(8)],
                                    message
                                );
                            }
                        }
                        continue;
                    }

                    if let ClaudeEvent::RateLimitEvent { rate_limit_info } = &event {
                        log::info!(
                            "Rate-limit event for run {}: status={} type={:?} resets_at={:?} overage_resets_at={:?}",
                            &run_id[..run_id.len().min(8)],
                            rate_limit_info.status,
                            rate_limit_info.rate_limit_type,
                            rate_limit_info.resets_at,
                            rate_limit_info.overage_resets_at,
                        );
                        if rate_limit_info.is_blocking() {
                            blocking_reset = rate_limit_info
                                .resets_at
                                .or(rate_limit_info.overage_resets_at)
                                .or(blocking_reset);
                        }
                        let snapshot = claude_rate_limit_snapshot(rate_limit_info);
                        if host.host.rate_limit(snapshot, Some(rate_limit_info)) {
                            persisted_rate_limit_quarantine = true;
                            turn_block_recorded = true;
                        }
                        continue;
                    }
                    if let ClaudeEvent::System { subtype, data, .. } = &event {
                        if subtype == "thinking_tokens" {
                            if let Some(tokens) = parse_thinking_tokens_estimate(data) {
                                last_thinking_tokens = Some(tokens);
                                if let Some(ref mut state) = streaming_state {
                                    state.record_thinking_started(last_thinking_tokens);
                                    let delta = state.acc.take_emit_delta();
                                    emit_streaming_delta(
                                        host,
                                        run_id,
                                        &state.stream_id,
                                        &delta,
                                        last_thinking_tokens,
                                        state.thinking_started_at_ms,
                                        state.thinking_ms,
                                        state.tool_write.as_ref(),
                                    );
                                } else {
                                    pending_thinking_tokens = Some(tokens);
                                }
                            }
                            continue;
                        }
                    }
                    if matches!(&event, ClaudeEvent::Unknown) {
                        continue;
                    }

                    if let ClaudeEvent::StreamEvent {
                        inner,
                        parent_tool_use_id,
                        ..
                    } = &event
                    {
                        if terminal_tool_flag.load(std::sync::atomic::Ordering::Acquire) {
                            flush_pending_assistant_before_suppress(
                                host,
                                &run_db,
                                run_id,
                                session_id.as_deref(),
                                &mut streaming_state,
                                &mut pending_final_assistant_event,
                                pending_delta_usage.as_ref(),
                            );
                            continue;
                        }
                        handle_stream_event(
                            host,
                            &run_db,
                            run_id,
                            session_id.as_deref(),
                            inner,
                            parent_tool_use_id.as_deref(),
                            &mut streaming_state,
                            &mut pending_final_assistant_event,
                            &mut pending_delta_usage,
                            &mut last_thinking_tokens,
                            &mut pending_thinking_tokens,
                        );
                        continue;
                    }

                    if terminal_tool_flag.load(std::sync::atomic::Ordering::Acquire)
                        && !matches!(
                            &event,
                            ClaudeEvent::User { .. } | ClaudeEvent::Result { .. }
                        )
                    {
                        flush_pending_assistant_before_suppress(
                            host,
                            &run_db,
                            run_id,
                            session_id.as_deref(),
                            &mut streaming_state,
                            &mut pending_final_assistant_event,
                            pending_delta_usage.as_ref(),
                        );
                        if let Some(state) = streaming_state.take() {
                            let _ = abort_stream(
                                run_db.clone(),
                                &state.stream_id,
                                state.version,
                                "terminal_tool",
                            );
                            host.host.transcripts().streams_changed("update");
                        }
                        continue;
                    }

                    let result_ack_pending = matches!(&event, ClaudeEvent::Result { .. })
                        && std::mem::take(&mut terminal_interrupt_ack_pending);

                    if terminal_tool_flag.load(std::sync::atomic::Ordering::Acquire)
                        && matches!(&event, ClaudeEvent::Result { .. })
                    {
                        if let ClaudeEvent::Result { is_error, data, .. } = &event {
                            if *is_error {
                                log::info!(
                                    "Ignoring Result.is_error for run {} because a terminal tool already completed the turn",
                                    &run_id[..run_id.len().min(8)]
                                );
                            }
                            if !result_ack_pending {
                                if let Some(turn_id) =
                                    host.process_state.get_current_turn_id(run_id)
                                {
                                    settle_claude_watchdog_turn(
                                        run_db.clone(),
                                        &progress_watchdog,
                                        &durable_watchdog,
                                        &turn_id,
                                        "provider_turn_completed",
                                    );
                                }
                            }

                            host.host.complete(
                                claude_result_outcome(*is_error, data, None),
                                ClaudeTurnContext {
                                    terminal_tool_completed: true,
                                    terminal_interrupt_ack_pending: result_ack_pending,
                                },
                            );
                        }
                        continue;
                    }

                    if matches!(&event, ClaudeEvent::Result { .. }) {
                        finalize_streaming_message(
                            host,
                            &run_db,
                            run_id,
                            session_id.as_deref(),
                            &mut streaming_state,
                            pending_final_assistant_event.take(),
                            TokenCounts::from_optional_usage(pending_delta_usage.as_ref()),
                        );
                    }

                    let transcript_event = TranscriptEvent::from_claude_event(&event, raw.clone());
                    if let Some(tool_uses) = transcript_event.tool_uses.as_ref() {
                        pending_tool_ids.extend(tool_uses.iter().map(|tool| tool.id.clone()));
                    }
                    if transcript_event.event_type == "tool_result" {
                        if let Some(tool_use_id) = transcript_event.tool_use_id.as_ref() {
                            pending_tool_ids.remove(tool_use_id);
                        }
                    }
                    if let Ok(mut watchdog) = progress_watchdog.lock() {
                        let was_suppressed = watchdog.pending_tool_count > 0;
                        watchdog.set_pending_tool_count(pending_tool_ids.len());
                        let is_suppressed = watchdog.pending_tool_count > 0;
                        if was_suppressed != is_suppressed {
                            if let Some(identity) =
                                durable_watchdog.lock().ok().and_then(|guard| guard.clone())
                            {
                                record_claude_watchdog_lifecycle(
                                    run_db.clone(),
                                    &identity,
                                    crate::runs::watchdog_ledger::WatchdogLifecycleKind::PhaseTransition,
                                    Some(if is_suppressed {
                                        crate::runs::watchdog_ledger::WatchdogPhase::ToolOutstanding
                                    } else {
                                        crate::runs::watchdog_ledger::WatchdogPhase::PostToolContinuation
                                    }),
                                    if is_suppressed {
                                        "tool_outstanding"
                                    } else {
                                        "tool_result_observed"
                                    },
                                );
                            }
                        }
                    }
                    lease_phase = claude_lease_phase_after_event(!pending_tool_ids.is_empty());
                    if let Some(identity) =
                        durable_watchdog.lock().ok().and_then(|guard| guard.clone())
                    {
                        refresh_claude_watchdog_lease(
                            run_db.clone(),
                            &mut lease_progress,
                            &identity,
                            lease_phase,
                        );
                    }

                    let is_assistant = matches!(&event, ClaudeEvent::Assistant { .. });
                    let has_content =
                        transcript_event.content.is_some() || transcript_event.tool_uses.is_some();
                    let has_thinking = transcript_event.thinking.is_some();

                    if streaming_state.is_some() && is_assistant && !has_content {
                        if let Some(ref mut state) = streaming_state {
                            state.capture_thinking_done();
                            state.record_thinking_started(last_thinking_tokens);
                            let delta = state.acc.take_emit_delta();
                            emit_streaming_delta(
                                host,
                                run_id,
                                &state.stream_id,
                                &delta,
                                last_thinking_tokens,
                                state.thinking_started_at_ms,
                                state.thinking_ms,
                                state.tool_write.as_ref(),
                            );
                        }
                        continue;
                    }

                    if is_assistant && !has_content && !has_thinking {
                        continue;
                    }

                    // WHY: Claude can emit the assistant event before the `message_delta` with thinking tokens.
                    if streaming_state.is_some() && is_assistant && has_content {
                        if let Some(state) = streaming_state.as_mut() {
                            state.capture_thinking_done();
                        }
                        let counts = TokenCounts::from_optional_usage(pending_delta_usage.as_ref());
                        if pending_delta_usage.is_some() {
                            finalize_streaming_message(
                                host,
                                &run_db,
                                run_id,
                                session_id.as_deref(),
                                &mut streaming_state,
                                Some((*transcript_event).clone()),
                                counts,
                            );
                        } else {
                            // WHY: a batched multi-tool turn can emit a second consolidated event before that delta.
                            match pending_final_assistant_event.as_mut() {
                                Some(parked) => merge_pending_assistant(parked, &transcript_event),
                                None => {
                                    pending_final_assistant_event =
                                        Some((*transcript_event).clone())
                                }
                            }
                        }
                        continue;
                    }

                    // WHY: the interrupt notice and "doesn't want to proceed" tool_result are artifacts of
                    // Cairn's own interrupt, including a boundary interrupt a follow-up turn outruns.
                    if (host.was_interrupted(run_id) || terminal_interrupt_ack_pending)
                        && !matches!(&event, ClaudeEvent::Result { .. })
                    {
                        flush_pending_assistant_before_suppress(
                            host,
                            &run_db,
                            run_id,
                            session_id.as_deref(),
                            &mut streaming_state,
                            &mut pending_final_assistant_event,
                            pending_delta_usage.as_ref(),
                        );
                        if let Some(state) = streaming_state.take() {
                            let _ = abort_stream(
                                run_db.clone(),
                                &state.stream_id,
                                state.version,
                                "host_interrupt",
                            );
                            host.host.transcripts().streams_changed("update");
                        }
                        continue;
                    }

                    store_transcript_event(
                        host,
                        run_id,
                        session_id.as_deref(),
                        selected_model.as_deref(),
                        &event,
                        &transcript_event,
                        pending_delta_usage.as_ref(),
                    );

                    // WHY: the retry's answer can be a surrender in prose that ends the turn cleanly,
                    // and nothing on the wire tells that from a recovery, so another provider has to
                    // take the turn before the retry answers.
                    if event.is_refusal_retry()
                        && !terminal_tool_flag.load(std::sync::atomic::Ordering::Acquire)
                    {
                        finalize_streaming_message(
                            host,
                            &run_db,
                            run_id,
                            session_id.as_deref(),
                            &mut streaming_state,
                            pending_final_assistant_event.take(),
                            TokenCounts::from_optional_usage(pending_delta_usage.as_ref()),
                        );
                        let refused_turn = host.process_state.get_current_turn_id(run_id);
                        if pending_refusal
                            .held()
                            .is_some_and(|refusal| host.host.provider_refusal(refusal))
                        {
                            if let Some(turn_id) = refused_turn {
                                settle_claude_watchdog_turn(
                                    run_db.clone(),
                                    &progress_watchdog,
                                    &durable_watchdog,
                                    &turn_id,
                                    "provider_refusal",
                                );
                            }
                            break;
                        }
                    }

                    if let ClaudeEvent::Result {
                        is_error,
                        result,
                        data,
                        ..
                    } = &event
                    {
                        if let Some(stops) = cumulative_safety_stops(data) {
                            if stops > safety_stops && !turn_saw_refusal {
                                log::warn!(
                                    "Claude Code counted a safeguard stop in run {run_id} that no refusal event announced ({safety_stops} -> {stops})"
                                );
                            }
                            safety_stops = stops;
                        }
                        turn_saw_refusal = false;
                        let depletion =
                            terminal_provider_depletion(*is_error, data, pending_depletion);
                        let terminal_rate_limit = depletion.is_some();
                        if terminal_rate_limit {
                            evidence.record_terminal_rate_limit();
                        }
                        let ack_pending = result_ack_pending;
                        if !ack_pending {
                            if let Some(turn_id) = host.process_state.get_current_turn_id(run_id) {
                                settle_claude_watchdog_turn(
                                    run_db.clone(),
                                    &progress_watchdog,
                                    &durable_watchdog,
                                    &turn_id,
                                    "provider_turn_completed",
                                );
                            }
                        }
                        if dispatch_claude_result(
                            host.host.as_ref(),
                            *is_error,
                            data,
                            ClaudeResultContext {
                                pending_depletion,
                                pending_refusal: pending_refusal.take(),
                                result_text: result.clone(),
                                block_recorded: turn_block_recorded,
                                terminal_interrupt_ack_pending: ack_pending,
                                blocking_reset,
                                tool_in_flight: !pending_tool_ids.is_empty(),
                            },
                            chrono::Utc::now().timestamp(),
                        ) {
                            persisted_rate_limit_quarantine = true;
                        }
                        depletion_handled |= terminal_rate_limit;
                    }

                    let at_boundary = boundary_checker.update(&transcript_event);
                    if should_interrupt_terminal_tool_at_boundary(
                        terminal_tool_flag.as_ref(),
                        at_boundary,
                        &mut terminal_tool_suspended,
                    ) {
                        log::info!(
                            "Terminal artifact/tool reached turn boundary for run {}; interrupting and warming",
                            &run_id[..run_id.len().min(8)]
                        );
                        if let Err(error) = host.host.interrupt() {
                            log::warn!(
                                "Failed to interrupt run {} after terminal artifact/tool boundary: {}",
                                &run_id[..run_id.len().min(8)],
                                error
                            );
                        }
                        terminal_interrupt_ack_pending = true;
                        if let Some(turn_id) = host.process_state.get_current_turn_id(run_id) {
                            settle_claude_watchdog_turn(
                                run_db.clone(),
                                &progress_watchdog,
                                &durable_watchdog,
                                &turn_id,
                                "artifact_handoff",
                            );
                        }
                        host.host.artifact_handoff();
                    }
                }
                Err(e) => {
                    log::warn!("Failed to parse event: {} - line: {}", e, line);
                }
            }
        }

        watchdog_alive.store(false, Ordering::Release);
        if let Some(identity) = durable_watchdog.lock().ok().and_then(|guard| guard.clone()) {
            disarm_claude_watchdog_lease(run_db.clone(), &identity, "reader_shutdown");
        }
        let mut parse_summary =
            crate::timing::ResumeTimingEvent::new("claude_stream_parse_summary");
        parse_summary.run_id = Some(run_id);
        parse_summary.session_id = session_id.as_deref();
        parse_summary.duration_us = Some(parse_metrics.duration.as_micros());
        parse_summary.parse_attempts = Some(parse_metrics.attempts);
        parse_summary.parse_failures = Some(parse_metrics.failures + read_failures);
        parse_summary.emit();

        finalize_streaming_message(
            host,
            &run_db,
            run_id,
            session_id.as_deref(),
            &mut streaming_state,
            pending_final_assistant_event.take(),
            TokenCounts::from_optional_usage(pending_delta_usage.as_ref()),
        );

        log::debug!("reader_thread: loop ended after {} lines", lines_read);

        let stderr_tail = stderr_watch.as_ref().map(StderrWatch::tail);
        host.host.eof(ClaudeEof {
            evidence,
            persisted_rate_limit_quarantine,
            pending_depletion,
            depletion_handled,
            turn_block_recorded,
            blocking_reset,
            tool_in_flight: !pending_tool_ids.is_empty(),
            terminal_tool_called: terminal_tool_flag.load(Ordering::Acquire),
            backend_failure: stderr_watch.and_then(StderrWatch::settle),
            stderr: stderr_tail.and_then(|tail| tail.lock().ok()?.take()),
        });

        host.host.stop_process();
    }
}

fn store_transcript_event(
    host: &ClaudeRuntime,
    run_id: &str,
    session_id: Option<&str>,
    selected_model: Option<&str>,
    event: &ClaudeEvent,
    transcript_event: &ObservedSafe<TranscriptEvent>,
    pending_delta_usage: Option<&Usage>,
) {
    let now = chrono::Utc::now().timestamp() as i32;
    let event_id = ids::mint_child(run_id);
    let event_type = transcript_event.event_type.clone();
    let data = transcript_event.to_event_json();

    let event_counts = TokenCounts::default();

    if transcript_event.parent_tool_use_id.is_none() {
        if let ClaudeEvent::Result { data, .. } = event {
            record_claude_reported_window(host, run_id, data);
            if let Some(usage) = pending_delta_usage {
                emit_claude_context_snapshot(host, run_id, session_id, usage);
            }
        }
    }

    let current_turn = host.process_state.get_current_turn_id(run_id);
    let inserted = host.host.transcripts().insert_event(EventInsert {
        id: event_id.clone(),
        run_id: run_id.to_string(),
        session_id: session_id.map(str::to_string),
        timestamp: now,
        selected_model: if event_type == "system:init" {
            selected_model.map(str::to_string)
        } else {
            None
        },
        event_type: event_type.clone(),
        data: data.clone(),
        parent_tool_use_id: transcript_event.parent_tool_use_id.clone(),
        created_at: now,
        input_tokens: event_counts.input,
        cache_read_tokens: event_counts.cache_read,
        cache_create_tokens: event_counts.cache_create,
        output_tokens: event_counts.output,
        thinking_tokens: event_counts.thinking,
        turn_id: current_turn.clone(),
        cost_usd: None,
    });
    let inserted = match inserted {
        Ok(inserted) => inserted,
        Err(error) => {
            log::error!(
                "Failed to store {} event for run {}: {}",
                event_type,
                &run_id[..run_id.len().min(8)],
                error
            );
            false
        }
    };

    if inserted {
        host.host
            .transcripts()
            .event_committed(&event_id, &event_type, &data, event_counts);
    }
}
