use super::runtime::ClaudeRuntime;
use super::turn_result::emit_claude_context_snapshot;
use crate::agent_process::stream::{TokenCounts, TranscriptEvent};
use crate::transcripts::stream_store::{
    append_chunks, open_stream, ActiveMessageStream, EmitDelta, EventInsert, StreamAccumulator,
    StreamingToolWrite,
};
use cairn_db::storage::LocalDb;
use cairn_models::wire::claude_stream::{
    extract_tool_start, message_start_usage, DeltaContent, StreamEventInner, Usage,
};
use std::sync::Arc;
use uuid::Uuid;

pub(super) const TOOL_INPUT_PREVIEW_MAX_CHARS: usize = 512;

#[derive(Debug)]
pub struct StreamingState {
    pub(super) stream_id: String,
    pub(super) version: i32,
    pub(super) acc: StreamAccumulator,
    opened_at: std::time::Instant,
    pub(super) thinking_ms: Option<i64>,
    pub(super) thinking_started_at_ms: Option<i64>,
    pub(super) tool_write: Option<StreamingToolWrite>,
}

impl StreamingState {
    pub fn new(stream: &ActiveMessageStream) -> Self {
        Self {
            stream_id: stream.stream.id.clone(),
            version: stream.stream.version,
            acc: StreamAccumulator::new(),
            opened_at: std::time::Instant::now(),
            thinking_ms: None,
            thinking_started_at_ms: None,
            tool_write: None,
        }
    }

    pub fn capture_thinking_done(&mut self) {
        if self.thinking_ms.is_none() {
            self.thinking_ms = Some(self.opened_at.elapsed().as_millis() as i64);
        }
    }

    pub fn record_thinking_started(&mut self, tokens: Option<u32>) {
        if self.thinking_started_at_ms.is_none() && tokens.map(|t| t > 0).unwrap_or(false) {
            self.thinking_started_at_ms = Some(chrono::Utc::now().timestamp_millis());
        }
    }

    pub fn start_tool_write(&mut self, id: Option<String>, name: String) {
        self.tool_write = Some(StreamingToolWrite {
            id,
            name,
            input_chars: 0,
            status: "constructing".to_string(),
            input_preview: Some(String::new()),
        });
    }

    pub fn push_tool_input_delta(&mut self, partial_json: &str) {
        if let Some(tool_write) = self.tool_write.as_mut() {
            tool_write.input_chars += partial_json.chars().count() as i32;
            if let Some(preview) = tool_write.input_preview.as_mut() {
                let remaining =
                    TOOL_INPUT_PREVIEW_MAX_CHARS.saturating_sub(preview.chars().count());
                if remaining > 0 {
                    preview.extend(partial_json.chars().take(remaining));
                }
            }
        }
    }
}

pub(super) fn trace_claude_first_nonempty_delta(
    host: &ClaudeRuntime,
    run_id: &str,
    session_id: Option<&str>,
    mode: &str,
    bytes: usize,
) {
    let current_turn = host.process_state.get_current_turn_id(run_id);
    let turn_gate = current_turn.as_deref().unwrap_or("untracked");
    if crate::timing::mark_first(format!("claude-nonempty:{run_id}:{turn_gate}")) {
        let mut timing = crate::timing::ResumeTimingEvent::new("claude_first_nonempty_delta");
        timing.run_id = Some(run_id);
        timing.session_id = session_id;
        timing.turn_id = current_turn.as_deref();
        timing.mode = Some(mode);
        timing.bytes = Some(bytes);
        timing.emit();
    }
}

pub(super) fn trace_claude_first_any_delta(
    host: &ClaudeRuntime,
    run_id: &str,
    session_id: Option<&str>,
    mode: &str,
    bytes: usize,
) {
    let current_turn = host.process_state.get_current_turn_id(run_id);
    let turn_gate = current_turn.as_deref().unwrap_or("untracked");
    if crate::timing::mark_first(format!("claude-any-delta:{run_id}:{turn_gate}")) {
        let mut timing = crate::timing::ResumeTimingEvent::new("claude_first_any_delta");
        timing.run_id = Some(run_id);
        timing.session_id = session_id;
        timing.turn_id = current_turn.as_deref();
        timing.mode = Some(mode);
        timing.bytes = Some(bytes);
        timing.emit();
    }
}

#[allow(clippy::too_many_arguments)]
pub fn emit_streaming_delta(
    host: &ClaudeRuntime,
    run_id: &str,
    event_id: &str,
    delta: &EmitDelta,
    thinking_tokens: Option<u32>,
    thinking_started_at: Option<i64>,
    thinking_ms: Option<i64>,
    tool_write: Option<&StreamingToolWrite>,
) {
    if crate::timing::mark_first(format!("claude-streaming-emit:{event_id}")) {
        let mut event = crate::timing::ResumeTimingEvent::new("claude_first_streaming_emit");
        let current_turn = host.process_state.get_current_turn_id(run_id);
        event.run_id = Some(run_id);
        event.turn_id = current_turn.as_deref();
        event.stream_id = Some(event_id);
        event.bytes = Some(
            delta.content_delta.as_ref().map_or(0, String::len)
                + delta.thinking_delta.as_ref().map_or(0, String::len),
        );
        event.emit();
    }
    let current_turn = host.process_state.get_current_turn_id(run_id);
    crate::transcripts::stream_store::trace_first_frontend_delta_emit(
        run_id,
        None,
        current_turn.as_deref(),
        event_id,
        delta,
    );
    let _ = host.emitter.emit(
        "streaming-update",
        serde_json::json!({
            "run_id": run_id,
            "event_id": event_id,
            "content_delta": delta.content_delta,
            "content_len": delta.content_len,
            "thinking_delta": delta.thinking_delta,
            "thinking_len": delta.thinking_len,
            "thinking_tokens": thinking_tokens,
            "thinking_started_at": thinking_started_at,
            "thinking_ms": thinking_ms,
            "tool_write": tool_write,
        }),
    );
}

pub(super) fn finalize_streaming_message(
    host: &ClaudeRuntime,
    db: &Arc<LocalDb>,
    run_id: &str,
    _session_id: Option<&str>,
    streaming_state: &mut Option<StreamingState>,
    mut final_event: Option<TranscriptEvent>,
    counts: TokenCounts,
) {
    let Some(mut state) = streaming_state.take() else {
        return;
    };
    if !state.acc.pending_is_empty() {
        match append_chunks(
            db.clone(),
            &state.stream_id,
            state.version,
            &state.acc.take_pending(),
        ) {
            Ok(result) => state.version = result.version,
            Err(error) => log::warn!(
                "Failed to flush stream {} before finalize for run {}: {}",
                state.stream_id,
                run_id,
                error
            ),
        }
    }
    if state.acc.has_unemitted() {
        let delta = state.acc.take_emit_delta();
        emit_streaming_delta(
            host,
            run_id,
            &state.stream_id,
            &delta,
            None,
            state.thinking_started_at_ms,
            state.thinking_ms,
            state.tool_write.as_ref(),
        );
    }
    if counts.thinking.map(|tokens| tokens > 0).unwrap_or(false) {
        if let Some(event) = final_event.as_mut() {
            let ms = state
                .thinking_ms
                .unwrap_or_else(|| state.opened_at.elapsed().as_millis() as i64);
            event.thinking_ms = Some(ms);
        }
    }
    match host.host.transcripts().finalize_stream(
        &state.stream_id,
        state.version,
        final_event,
        counts,
    ) {
        Ok(_) => {}
        Err(error) => log::error!(
            "Failed to finalize stream {} for run {}: {}",
            state.stream_id,
            run_id,
            error
        ),
    }
}

pub fn merge_pending_assistant(parked: &mut TranscriptEvent, incoming: &TranscriptEvent) {
    let mut uses = parked.tool_uses.take().unwrap_or_default();
    if let Some(incoming_uses) = incoming.tool_uses.as_ref() {
        for u in incoming_uses {
            if !uses.iter().any(|existing| existing.id == u.id) {
                uses.push(u.clone());
            }
        }
    }
    match (&parked.content, &incoming.content) {
        (None, Some(c)) => parked.content = Some(c.clone()),
        (Some(p), Some(c)) if c != p && !p.contains(c.as_str()) && !c.contains(p.as_str()) => {
            parked.content = Some(format!("{p}\n{c}"));
        }
        (Some(p), Some(c)) if c.contains(p.as_str()) => parked.content = Some(c.clone()),
        _ => {}
    }
    if parked.thinking.as_deref().unwrap_or("").is_empty() {
        parked.thinking = incoming.thinking.clone();
    }
    if uses.len() == 1 {
        parked.tool_name = Some(uses[0].name.clone());
        parked.tool_input = Some(uses[0].input.clone());
    } else {
        parked.tool_name = None;
        parked.tool_input = None;
    }
    parked.tool_uses = if uses.is_empty() { None } else { Some(uses) };
}

pub fn flush_pending_assistant_before_suppress(
    host: &ClaudeRuntime,
    db: &Arc<LocalDb>,
    run_id: &str,
    session_id: Option<&str>,
    streaming_state: &mut Option<StreamingState>,
    pending_final_assistant_event: &mut Option<TranscriptEvent>,
    pending_delta_usage: Option<&Usage>,
) {
    let Some(pending) = pending_final_assistant_event.take() else {
        return;
    };
    let counts = TokenCounts::from_optional_usage(pending_delta_usage);
    if streaming_state.is_some() {
        finalize_streaming_message(
            host,
            db,
            run_id,
            session_id,
            streaming_state,
            Some(pending),
            counts,
        );
        return;
    }
    let now = chrono::Utc::now().timestamp() as i32;
    let data = serde_json::to_string(&pending).unwrap_or_default();
    let current_turn = host.process_state.get_current_turn_id(run_id);
    match host.host.transcripts().insert_event(EventInsert {
        id: Uuid::new_v4().to_string(),
        run_id: run_id.to_string(),
        session_id: session_id.map(str::to_string),
        timestamp: now,
        selected_model: None,
        event_type: pending.event_type.clone(),
        data,
        parent_tool_use_id: pending.parent_tool_use_id.clone(),
        created_at: now,
        input_tokens: counts.input,
        cache_read_tokens: counts.cache_read,
        cache_create_tokens: counts.cache_create,
        output_tokens: counts.output,
        thinking_tokens: counts.thinking,
        turn_id: current_turn,
        cost_usd: None,
    }) {
        Ok(true) => {}
        Ok(false) => log::error!(
            "Pending assistant event for run {} was not stored before suppression (duplicate id)",
            &run_id[..run_id.len().min(8)]
        ),
        Err(error) => log::error!(
            "Failed to insert pending assistant for run {} before suppression: {}",
            &run_id[..run_id.len().min(8)],
            error
        ),
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn handle_stream_event(
    host: &ClaudeRuntime,
    run_db: &Arc<LocalDb>,
    run_id: &str,
    session_id: Option<&str>,
    inner: &StreamEventInner,
    parent_tool_use_id: Option<&str>,
    streaming_state: &mut Option<StreamingState>,
    pending_final_assistant_event: &mut Option<TranscriptEvent>,
    pending_delta_usage: &mut Option<Usage>,
    last_thinking_tokens: &mut Option<u32>,
    pending_thinking_tokens: &mut Option<u32>,
) {
    match inner {
        StreamEventInner::MessageStart { message } => {
            let current_turn = host.process_state.get_current_turn_id(run_id);
            let turn_gate = current_turn.as_deref().unwrap_or("untracked");
            if crate::timing::mark_first(format!("claude-message-start:{run_id}:{turn_gate}")) {
                let mut timing =
                    crate::timing::ResumeTimingEvent::new("claude_first_message_start");
                timing.run_id = Some(run_id);
                timing.session_id = session_id;
                timing.turn_id = current_turn.as_deref();
                if let Some(usage) = message_start_usage(message.as_ref()) {
                    timing.input_tokens = Some(u64::from(usage.input_tokens));
                    timing.cache_read_tokens = usage.cache_read_input_tokens.map(u64::from);
                    timing.cache_creation_tokens = usage.cache_creation_input_tokens.map(u64::from);
                }
                timing.emit();
            }
            if streaming_state.is_some() {
                log::warn!("New MessageStart while a stream is still active");
                finalize_streaming_message(
                    host,
                    run_db,
                    run_id,
                    session_id,
                    streaming_state,
                    pending_final_assistant_event.take(),
                    TokenCounts::from_optional_usage(pending_delta_usage.as_ref()),
                );
            }
            *pending_delta_usage = None;
            *last_thinking_tokens = pending_thinking_tokens.take();
            match open_stream(
                run_db.clone(),
                run_id,
                session_id,
                current_turn.as_deref(),
                "claude",
            ) {
                Ok(stream) => {
                    let mut new_state = StreamingState::new(&stream);
                    if last_thinking_tokens.is_some() {
                        new_state.record_thinking_started(*last_thinking_tokens);
                        let delta = new_state.acc.take_emit_delta();
                        emit_streaming_delta(
                            host,
                            run_id,
                            &new_state.stream_id,
                            &delta,
                            *last_thinking_tokens,
                            new_state.thinking_started_at_ms,
                            new_state.thinking_ms,
                            new_state.tool_write.as_ref(),
                        );
                    }
                    *streaming_state = Some(new_state);
                    host.host.transcripts().streams_changed("insert");
                }
                Err(error) => {
                    log::warn!("Failed to open Claude stream for {}: {}", run_id, error);
                }
            }
        }
        StreamEventInner::ContentBlockStart { content_block, .. } => {
            if let Some(content_block) = content_block.as_ref() {
                let mode = content_block
                    .get("type")
                    .and_then(serde_json::Value::as_str)
                    .and_then(|kind| match kind {
                        "text" => Some("text"),
                        "thinking" => Some("thinking"),
                        "tool_use" => Some("tool_use"),
                        _ => None,
                    });
                if let Some(mode) = mode {
                    trace_claude_first_any_delta(host, run_id, session_id, mode, 0);
                }
            }
            if let (Some(ref mut state), Some(content_block)) =
                (streaming_state.as_mut(), content_block.as_ref())
            {
                if let Some((id, name)) = extract_tool_start(content_block) {
                    state.start_tool_write(id, name);
                    let delta = state.acc.take_emit_delta();
                    emit_streaming_delta(
                        host,
                        run_id,
                        &state.stream_id,
                        &delta,
                        *last_thinking_tokens,
                        state.thinking_started_at_ms,
                        state.thinking_ms,
                        state.tool_write.as_ref(),
                    );
                }
            }
        }
        StreamEventInner::ContentBlockDelta { delta, .. } => {
            let delta_trace = match delta {
                DeltaContent::TextDelta { text } if !text.is_empty() => Some(("text", text.len())),
                DeltaContent::ThinkingDelta { thinking } if !thinking.is_empty() => {
                    Some(("thinking", thinking.len()))
                }
                DeltaContent::InputJsonDelta { partial_json } if !partial_json.is_empty() => {
                    Some(("tool_use", partial_json.len()))
                }
                _ => None,
            };
            if let Some((mode, bytes)) = delta_trace {
                trace_claude_first_any_delta(host, run_id, session_id, mode, bytes);
                if mode != "tool_use" {
                    trace_claude_first_nonempty_delta(host, run_id, session_id, mode, bytes);
                }
            }
            if let Some(ref mut state) = *streaming_state {
                match delta {
                    DeltaContent::TextDelta { text } => {
                        state.acc.push_content(text);
                        state.capture_thinking_done();
                    }
                    DeltaContent::ThinkingDelta { thinking } => {
                        state.acc.push_thinking(thinking);
                    }
                    DeltaContent::InputJsonDelta { partial_json } => {
                        state.push_tool_input_delta(partial_json);
                        let delta = state.acc.take_emit_delta();
                        emit_streaming_delta(
                            host,
                            run_id,
                            &state.stream_id,
                            &delta,
                            *last_thinking_tokens,
                            state.thinking_started_at_ms,
                            state.thinking_ms,
                            state.tool_write.as_ref(),
                        );
                    }
                    DeltaContent::Unknown => {}
                }
                let now = std::time::Instant::now();
                if state.acc.should_flush(now) {
                    match append_chunks(
                        run_db.clone(),
                        &state.stream_id,
                        state.version,
                        &state.acc.take_pending(),
                    ) {
                        Ok(result) => state.version = result.version,
                        Err(error) => {
                            log::warn!(
                                "Failed to flush Claude stream chunks for {}: {}",
                                run_id,
                                error
                            );
                        }
                    }
                }
                if state.acc.should_emit(now) {
                    state.record_thinking_started(*last_thinking_tokens);
                    let delta = state.acc.take_emit_delta();
                    emit_streaming_delta(
                        host,
                        run_id,
                        &state.stream_id,
                        &delta,
                        *last_thinking_tokens,
                        state.thinking_started_at_ms,
                        state.thinking_ms,
                        state.tool_write.as_ref(),
                    );
                }
            }
        }
        StreamEventInner::MessageDelta { usage, .. } => {
            *pending_delta_usage = usage
                .as_ref()
                .and_then(|usage| serde_json::from_value::<Usage>(usage.clone()).ok());
            if parent_tool_use_id.is_none() {
                if let Some(usage) = pending_delta_usage.as_ref() {
                    emit_claude_context_snapshot(host, run_id, session_id, usage);
                }
            }
            let counts = TokenCounts::from_optional_usage(pending_delta_usage.as_ref());
            if pending_final_assistant_event.is_some() && streaming_state.is_some() {
                finalize_streaming_message(
                    host,
                    run_db,
                    run_id,
                    session_id,
                    streaming_state,
                    pending_final_assistant_event.take(),
                    counts,
                );
            }
        }
        _ => {}
    }
}
