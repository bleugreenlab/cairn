use crate::agent_process::stream::{TranscriptEvent, TranscriptJson};
use cairn_db::db_records::DbMessageStream;
use serde::Serialize;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamChunkKind {
    Content,
    Thinking,
}

pub fn trace_first_frontend_delta_emit(
    run_id: &str,
    session_id: Option<&str>,
    turn_id: Option<&str>,
    stream_id: &str,
    delta: &EmitDelta,
) {
    if crate::timing::mark_first(format!("frontend:{stream_id}")) {
        let mut event = crate::timing::ResumeTimingEvent::new("first_frontend_delta_emit");
        event.run_id = Some(run_id);
        event.session_id = session_id;
        event.turn_id = turn_id;
        event.stream_id = Some(stream_id);
        event.bytes = Some(
            delta.content_delta.as_ref().map_or(0, String::len)
                + delta.thinking_delta.as_ref().map_or(0, String::len),
        );
        event.emit();
    }
}

impl StreamChunkKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Content => "content",
            Self::Thinking => "thinking",
        }
    }
}

#[derive(Debug, Clone)]
pub struct StreamChunkInput {
    pub kind: StreamChunkKind,
    pub data: String,
}

impl StreamChunkInput {
    pub fn content(data: impl Into<String>) -> Self {
        Self {
            kind: StreamChunkKind::Content,
            data: data.into(),
        }
    }

    pub fn thinking(data: impl Into<String>) -> Self {
        Self {
            kind: StreamChunkKind::Thinking,
            data: data.into(),
        }
    }
}

pub const FLUSH_INTERVAL: Duration = Duration::from_millis(250);
const EMIT_INTERVAL: Duration = Duration::from_millis(40);

#[derive(Debug, Clone, Default)]
pub struct EmitDelta {
    pub content_delta: Option<String>,
    pub content_len: i32,
    pub thinking_delta: Option<String>,
    pub thinking_len: i32,
}

#[derive(Debug, Clone, Copy)]
pub struct AppendResult {
    pub version: i32,
}

#[derive(Debug)]
pub struct StreamAccumulator {
    content: String,
    content_len: i32,
    thinking: String,
    thinking_len: i32,
    pending: Vec<StreamChunkInput>,
    last_flush: Instant,
    last_emit: Instant,
    emitted_content_bytes: usize,
    emitted_thinking_bytes: usize,
}

impl Default for StreamAccumulator {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamAccumulator {
    pub fn new() -> Self {
        let now = Instant::now();
        Self {
            content: String::new(),
            content_len: 0,
            thinking: String::new(),
            thinking_len: 0,
            pending: Vec::new(),
            last_flush: now,
            last_emit: now,
            emitted_content_bytes: 0,
            emitted_thinking_bytes: 0,
        }
    }

    pub fn push_content(&mut self, text: &str) {
        let text = scrub_delta(text);
        if text.is_empty() {
            return;
        }
        self.content.push_str(&text);
        self.content_len += text.chars().count() as i32;
        self.pending.push(StreamChunkInput::content(text));
    }

    pub fn push_thinking(&mut self, text: &str) {
        let text = scrub_delta(text);
        if text.is_empty() {
            return;
        }
        self.thinking.push_str(&text);
        self.thinking_len += text.chars().count() as i32;
        self.pending.push(StreamChunkInput::thinking(text));
    }

    pub fn content_is_empty(&self) -> bool {
        self.content.is_empty()
    }

    pub fn pending_is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    pub fn should_flush(&self, now: Instant) -> bool {
        !self.pending.is_empty() && now.duration_since(self.last_flush) >= FLUSH_INTERVAL
    }

    pub fn take_pending(&mut self) -> Vec<StreamChunkInput> {
        self.last_flush = Instant::now();
        std::mem::take(&mut self.pending)
    }

    pub fn has_unemitted(&self) -> bool {
        self.emitted_content_bytes < self.content.len()
            || self.emitted_thinking_bytes < self.thinking.len()
    }

    pub fn should_emit(&self, now: Instant) -> bool {
        self.has_unemitted() && now.duration_since(self.last_emit) >= EMIT_INTERVAL
    }

    pub fn take_emit_delta(&mut self) -> EmitDelta {
        let content_delta = take_tail(&self.content, &mut self.emitted_content_bytes);
        let thinking_delta = take_tail(&self.thinking, &mut self.emitted_thinking_bytes);
        self.last_emit = Instant::now();
        EmitDelta {
            content_delta,
            content_len: self.content_len,
            thinking_delta,
            thinking_len: self.thinking_len,
        }
    }
}

// WHY: the single scrub point for streamed deltas keeps persistence and emission
// in agreement; see docs/secret-redaction.md for the cross-delta gap.
fn scrub_delta(text: &str) -> String {
    if text.is_empty() {
        return String::new();
    }
    if cairn_common::security::registry().is_empty() {
        return text.to_string();
    }
    let mut sanitizer = cairn_common::security::Sanitizer::exact();
    if sanitizer.is_noop() {
        return text.to_string();
    }
    let scrubbed = sanitizer.text(text).into_owned();
    for report in cairn_common::security::crossing::DetectionReport::from_detections(
        sanitizer.detections(),
        cairn_common::security::Crossing::LiveEvent,
        None,
        None,
    ) {
        report.log();
    }
    scrubbed
}

fn take_tail(s: &str, emitted: &mut usize) -> Option<String> {
    if *emitted >= s.len() {
        return None;
    }
    let tail = s[*emitted..].to_string();
    *emitted = s.len();
    Some(tail)
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StreamingToolWrite {
    pub id: Option<String>,
    pub name: String,
    pub input_chars: i32,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub input_preview: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ActiveMessageStream {
    pub stream: DbMessageStream,
    pub content: String,
    pub thinking: String,
}

impl ActiveMessageStream {
    pub fn stream_id(&self) -> &str {
        &self.stream.id
    }

    pub fn version(&self) -> i32 {
        self.stream.version
    }

    pub fn to_streaming_event_json(&self) -> String {
        TranscriptEvent {
            event_type: "assistant:streaming".to_string(),
            session_id: self.stream.session_id.clone(),
            parent_tool_use_id: None,
            content: if self.content.is_empty() {
                None
            } else {
                Some(self.content.clone())
            },
            thinking: if self.thinking.is_empty() {
                None
            } else {
                Some(self.thinking.clone())
            },
            tool_name: None,
            tool_input: None,
            tool_uses: None,
            tool_use_id: None,
            tool_result: None,
            is_error: false,
            thinking_ms: None,
            queued_message_id: None,
            raw: None,
        }
        .observed()
        .to_event_json()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn emit_deltas_slice_multibyte_scalars_on_their_boundaries() {
        let mut acc = StreamAccumulator::new();
        assert!(!acc.has_unemitted());

        acc.push_content("héllo ");
        acc.push_thinking("ß");
        let first = acc.take_emit_delta();
        assert_eq!(first.content_delta.as_deref(), Some("héllo "));
        assert_eq!(first.content_len, 6);
        assert_eq!(first.thinking_delta.as_deref(), Some("ß"));
        assert_eq!(first.thinking_len, 1);
        assert!(!acc.has_unemitted());

        acc.push_content("😀 wörld");
        assert!(acc.has_unemitted());
        let second = acc.take_emit_delta();
        assert_eq!(second.content_delta.as_deref(), Some("😀 wörld"));
        assert_eq!(second.content_len, 13);
        assert_eq!(second.thinking_delta, None, "thinking gained nothing");
        assert_eq!(second.thinking_len, 1);

        acc.push_thinking("→ 思考");
        let third = acc.take_emit_delta();
        assert_eq!(third.content_delta, None);
        assert_eq!(third.thinking_delta.as_deref(), Some("→ 思考"));
        assert_eq!(third.thinking_len, 5);

        let idle = acc.take_emit_delta();
        assert_eq!((idle.content_delta, idle.thinking_delta), (None, None));
        assert_eq!(idle.content_len, 13, "lengths stay absolute");
    }
}
