use crate::runs::watchdog_ledger::{CODEX_RETRY_CAP_SECS, CODEX_RETRY_WAIT_SECS};
use cairn_models::wire::codex_app_server::Notification;
use serde_json::Value;
use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum CodexTurnWatchdogPhase {
    ProviderProgress,
    ToolOutstanding,
    PostToolContinuation,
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

#[derive(Debug, PartialEq, Eq)]
pub(super) struct CodexTurnWatchdogExpiry {
    pub(super) turn_id: String,
    pub(super) phase: CodexTurnWatchdogPhase,
    pub(super) elapsed: Duration,
    last_notification: Option<(Cow<'static, str>, Duration)>,
    pub(super) reasoning_items_since_tool: u32,
}

impl CodexTurnWatchdogExpiry {
    pub(super) fn details(&self) -> Value {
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

pub(super) fn notification_label(notification: &Notification<'_>) -> Cow<'static, str> {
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
pub(super) struct CodexRetryEpisode {
    cap: Instant,
    deadline: Instant,
    pub(super) wall_cap: i64,
    pub(super) wall_deadline: i64,
}

#[derive(Debug)]
pub(super) struct CodexTurnProgressWatchdog {
    pub(super) retry: Option<CodexRetryEpisode>,
    pub(super) retry_ended: bool,
    pub(super) active_turn_id: Option<String>,
    pub(super) cairn_turn_id: Option<String>,
    pub(super) settled_cairn_turns: HashSet<String>,
    last_forward_progress_at: Instant,
    pub(super) general_timeout: Duration,
    pub(super) post_tool_timeout: Duration,
    pub(super) phase: CodexTurnWatchdogPhase,
    pub(super) outstanding_tool_ids: HashSet<String>,
    pub(super) fired: bool,
    pub(super) progress_sequence: u64,
    last_notification: Option<(Cow<'static, str>, Instant)>,
    pub(super) reasoning_items_since_tool: u32,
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

    pub fn observe_notification(&mut self, label: impl Into<Cow<'static, str>>, now: Instant) {
        self.last_notification = Some((label.into(), now));
    }

    pub fn record_reasoning_item(&mut self, started: bool, now: Instant) {
        if started && self.active_turn_id.is_some() {
            self.reasoning_items_since_tool = self.reasoning_items_since_tool.saturating_add(1);
        }
        self.record_forward_progress(now);
    }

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

    pub(super) fn next_retry(&self, now: Instant, wall_now: i64) -> CodexRetryEpisode {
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

    pub(super) fn apply_retry(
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

    pub fn start_host_call(&mut self, call_id: &str, now: Instant) -> Option<String> {
        let turn_id = self.active_turn_id.clone()?;
        self.start_tool(call_id.to_string(), now);
        Some(turn_id)
    }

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
