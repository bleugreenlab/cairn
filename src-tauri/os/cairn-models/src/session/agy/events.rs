//! Mapping `agy acp` notifications and `session/prompt` settlements onto
//! Cairn's neutral [`SessionEvent`]s.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::json;

use crate::interface::session::InterruptCause;
use crate::session::events::{SessionEvent, TurnStatus};
use crate::wire::agy_acp::{
    classify_refusal, extract_tool_output, neutral_usage, qualify_mcp_tool_name, JsonRpcError,
    PromptResult, SessionUpdate, StopReason,
};

/// Appended to agy's own error when a resumed conversation is not found.
/// Sessions keep conversations in Cairn's private agy home, apart from the
/// operator's personal agy; Cairn neither reads nor moves conversations from
/// the personal home.
pub const MISSING_CONVERSATION_NOTE: &str = "Antigravity sessions keep their conversations in Cairn's own agy home, apart from your personal agy. A conversation recorded before that change stays in your personal agy state, which Cairn does not read or move, so it cannot be resumed here; continue this work in a new conversation.";

/// Stateful per-session ACP event mapper owned by [`super::client::AcpClient`]'s
/// stdout reader thread.
pub struct AgyEventMapper {
    servers: Vec<String>,
    called_tools: BTreeSet<String>,
    completed_tools: BTreeSet<String>,
    tool_names: BTreeMap<String, String>,
    tool_failure: Option<String>,
}

impl AgyEventMapper {
    pub fn new(servers: Vec<String>) -> Self {
        Self {
            servers,
            called_tools: BTreeSet::new(),
            completed_tools: BTreeSet::new(),
            tool_names: BTreeMap::new(),
            tool_failure: None,
        }
    }

    fn reset_turn(&mut self) {
        self.called_tools.clear();
        self.completed_tools.clear();
        self.tool_names.clear();
        self.tool_failure = None;
    }

    pub fn map_update(&mut self, update: SessionUpdate) -> Vec<SessionEvent> {
        let mut events = Vec::new();
        match update {
            SessionUpdate::AgentThoughtChunk { text } => {
                if !text.is_empty() {
                    events.push(SessionEvent::ThinkingDelta { text });
                }
            }
            SessionUpdate::AgentMessageChunk { text } => {
                if !text.is_empty() {
                    events.push(SessionEvent::TextDelta {
                        text,
                        parent_tool_use_id: None,
                    });
                }
            }
            SessionUpdate::ToolCall {
                tool_call_id,
                name,
                args,
                raw_input,
                title,
                ..
            } => {
                if tool_call_id.is_empty() {
                    return events;
                }
                if let Some(ref raw_name) = name {
                    self.tool_names
                        .insert(tool_call_id.clone(), raw_name.clone());
                }
                if self.called_tools.insert(tool_call_id.clone()) {
                    let raw_name = name.as_deref().or(title.as_deref()).unwrap_or("tool");
                    let qualified = qualify_mcp_tool_name(raw_name, &self.servers);
                    let input = args.or(raw_input).unwrap_or_else(|| json!({}));
                    events.push(SessionEvent::ToolCall {
                        id: tool_call_id,
                        name: qualified,
                        input,
                        parent_tool_use_id: None,
                    });
                }
            }
            SessionUpdate::ToolCallUpdate {
                tool_call_id,
                name,
                args,
                raw_input,
                status,
                raw_output,
                content,
            } => {
                if tool_call_id.is_empty() {
                    return events;
                }
                if let Some(ref raw_name) = name {
                    self.tool_names
                        .insert(tool_call_id.clone(), raw_name.clone());
                }
                if !self.called_tools.contains(&tool_call_id) {
                    if let Some(raw_name) = name
                        .as_deref()
                        .or_else(|| self.tool_names.get(&tool_call_id).map(String::as_str))
                    {
                        self.called_tools.insert(tool_call_id.clone());
                        let qualified = qualify_mcp_tool_name(raw_name, &self.servers);
                        let input = args.or(raw_input).unwrap_or_else(|| json!({}));
                        events.push(SessionEvent::ToolCall {
                            id: tool_call_id.clone(),
                            name: qualified,
                            input,
                            parent_tool_use_id: None,
                        });
                    }
                }
                if let Some(status_str) = status.as_deref() {
                    if matches!(status_str, "completed" | "failed")
                        && self.completed_tools.insert(tool_call_id.clone())
                    {
                        let is_error = status_str == "failed";
                        let output = extract_tool_output(content.as_deref(), raw_output.as_ref());
                        if is_error && self.tool_failure.is_none() {
                            if let Some(raw_name) = self.tool_names.get(&tool_call_id) {
                                let tool = qualify_mcp_tool_name(raw_name, &self.servers);
                                if tool.starts_with("mcp__cairn__") {
                                    // Only provider transport/policy failures invalidate a turn.
                                    // Other errors are answers the model can act on.
                                    let kind =
                                        if output.starts_with("permission check failed for mcp") {
                                            Some("was refused by Antigravity's permissions")
                                        } else if output.starts_with("MCP tool call to server")
                                            && output.contains("timed out")
                                        {
                                            Some("timed out inside Antigravity")
                                        } else {
                                            None
                                        };
                                    if let Some(kind) = kind {
                                        self.tool_failure = Some(format!(
                                            "the Cairn tool call {tool} {kind}: {output}"
                                        ));
                                    }
                                }
                            }
                        }
                        events.push(SessionEvent::ToolResult {
                            tool_use_id: tool_call_id,
                            content: output,
                            is_error,
                        });
                    }
                }
            }
            SessionUpdate::UsageUpdate { used, size } => {
                events.push(SessionEvent::ContextUsage {
                    used_tokens: used,
                    context_window: (size > 0).then_some(size),
                });
            }
            SessionUpdate::Ignored { .. } => {}
        }
        events
    }

    pub fn settle_prompt_result(
        &mut self,
        result: PromptResult,
        interrupt_cause: Option<InterruptCause>,
    ) -> Vec<SessionEvent> {
        let tool_failure = self.tool_failure.take();
        self.reset_turn();
        let usage = result
            .usage
            .as_ref()
            .filter(|usage| {
                result.stop_reason != StopReason::Cancelled
                    || [
                        usage.input_tokens,
                        usage.output_tokens,
                        usage.cached_read_tokens,
                        usage.cached_write_tokens,
                        usage.thought_tokens,
                        usage.total_tokens,
                    ]
                    .into_iter()
                    .any(|counter| counter.unwrap_or(0) > 0)
            })
            .map(neutral_usage);
        let mut events = Vec::new();
        match result.stop_reason {
            StopReason::EndTurn => {
                events.push(SessionEvent::TurnComplete {
                    status: if tool_failure.is_some() {
                        TurnStatus::Failed
                    } else {
                        TurnStatus::Completed
                    },
                    text: None,
                    structured: None,
                    usage,
                    cost_usd: None,
                    error: tool_failure,
                    host_interrupted: false,
                });
            }
            StopReason::Cancelled => {
                let host_interrupted = interrupt_cause.is_some();
                events.push(SessionEvent::TurnComplete {
                    status: TurnStatus::Interrupted,
                    text: None,
                    structured: None,
                    usage,
                    cost_usd: None,
                    error: Some(interrupt_note(interrupt_cause)),
                    host_interrupted,
                });
            }
            StopReason::Other(reason) => {
                log::warn!(
                    "agy acp: unrecognized stopReason {reason:?}; raw={}",
                    result.raw
                );
                if let Some(refusal) = classify_refusal(&reason) {
                    events.push(SessionEvent::ProviderRefused {
                        refusal,
                        evidence: reason.clone(),
                    });
                }
                events.push(SessionEvent::TurnComplete {
                    status: TurnStatus::Failed,
                    text: None,
                    structured: None,
                    usage,
                    cost_usd: None,
                    error: Some(format!(
                        "Antigravity ended the turn with stopReason {reason:?}"
                    )),
                    host_interrupted: false,
                });
            }
        }
        events
    }

    pub fn settle_prompt_error(&mut self, rpc_err: JsonRpcError) -> Vec<SessionEvent> {
        self.reset_turn();
        log::warn!(
            "agy acp: session/prompt JSON-RPC error; raw={}",
            rpc_err.raw
        );
        let mut events = Vec::new();
        if let Some((refusal, evidence)) = rpc_err.refusal_evidence() {
            events.push(SessionEvent::ProviderRefused { refusal, evidence });
        }
        events.push(SessionEvent::TurnComplete {
            status: TurnStatus::Failed,
            text: None,
            structured: None,
            usage: None,
            cost_usd: None,
            error: Some(if rpc_err.message.is_empty() {
                format!("JSON-RPC error {}", rpc_err.code)
            } else {
                rpc_err.message
            }),
            host_interrupted: false,
        });
        events
    }

    pub fn settle_prompt_protocol_error(&mut self, error: String) -> Vec<SessionEvent> {
        self.reset_turn();
        vec![SessionEvent::TurnComplete {
            status: TurnStatus::Failed,
            text: None,
            structured: None,
            usage: None,
            cost_usd: None,
            error: Some(error),
            host_interrupted: false,
        }]
    }

    pub fn settle_eof(
        &mut self,
        stderr_tail: &str,
        interrupt_cause: Option<InterruptCause>,
    ) -> Vec<SessionEvent> {
        self.reset_turn();
        let mut events = Vec::new();
        if let Some(refusal) = classify_refusal(stderr_tail) {
            events.push(SessionEvent::ProviderRefused {
                refusal,
                evidence: stderr_tail.to_string(),
            });
        }
        let host_interrupted = interrupt_cause.is_some();
        let (status, error) = if let Some(cause) = interrupt_cause {
            (TurnStatus::Interrupted, interrupt_note(Some(cause)))
        } else if !stderr_tail.is_empty() {
            (
                TurnStatus::Failed,
                format!("Antigravity exited before the turn settled: {stderr_tail}"),
            )
        } else {
            (
                TurnStatus::Failed,
                "Antigravity exited before the turn settled".to_string(),
            )
        };
        events.push(SessionEvent::TurnComplete {
            status,
            text: None,
            structured: None,
            usage: None,
            cost_usd: None,
            error: Some(error),
            host_interrupted,
        });
        events
    }
}

pub(crate) fn interrupt_note(cause: Option<InterruptCause>) -> String {
    match cause {
        Some(InterruptCause::OperatorStop) => {
            "Antigravity turn interrupted by operator".to_string()
        }
        Some(InterruptCause::ArtifactHandoff) => {
            "Antigravity turn stopped after artifact handoff".to_string()
        }
        Some(InterruptCause::DurablePark) => {
            "Antigravity turn suspended while waiting on host work".to_string()
        }
        Some(InterruptCause::GoalDeferral) => {
            "Antigravity turn deferred for Cairn's active turn".to_string()
        }
        Some(InterruptCause::WatchdogPostTool) => {
            "Antigravity turn interrupted by post-tool silence watchdog".to_string()
        }
        Some(InterruptCause::WatchdogProviderSilence) => {
            "Antigravity turn interrupted by provider silence watchdog".to_string()
        }
        Some(InterruptCause::WatchdogToolOutstanding) => {
            "Antigravity turn interrupted by tool-outstanding silence watchdog".to_string()
        }
        Some(InterruptCause::Teardown { exit_reason }) => {
            format!("Antigravity turn interrupted by teardown ({exit_reason})")
        }
        Some(InterruptCause::ThreadRelease) => {
            "Antigravity turn interrupted by thread release".to_string()
        }
        Some(InterruptCause::OneShotStop) => "Antigravity one-shot turn stopped".to_string(),
        None => "Antigravity cancelled the turn".to_string(),
    }
}

#[cfg(test)]
mod invariant_tests {
    use super::*;
    use crate::wire::agy_acp::{parse_prompt_result, parse_session_update};
    use crate::wire::TurnUsage;
    use serde_json::Value;

    fn settle(
        mapper: &mut AgyEventMapper,
        reason: &str,
        usage: Value,
    ) -> (TurnStatus, Option<TurnUsage>, Option<String>) {
        let events = mapper.settle_prompt_result(
            parse_prompt_result(json!({"stopReason": reason, "usage": usage})).unwrap(),
            None,
        );
        match events.into_iter().last().unwrap() {
            SessionEvent::TurnComplete {
                status,
                usage,
                error,
                ..
            } => (status, usage, error),
            other => panic!("expected settlement, got {other:?}"),
        }
    }

    fn failed_tool(mapper: &mut AgyEventMapper, name: &str, output: &str) {
        for update in [
            json!({"sessionUpdate":"tool_call","toolCallId":"call-1","name":name}),
            // Assumption: ACP reports transport/policy failures as failed updates
            // with the old measured stream-json error text in a text block.
            // Completed updates with error-like text remain tool answers, not
            // transport failures. The live contract probe records raw status
            // and can refute this failed-status-only assumption.
            json!({"sessionUpdate":"tool_call_update","toolCallId":"call-1","status":"failed",
                "content":[{"type":"content","content":{"type":"text","text":output}}]}),
        ] {
            mapper.map_update(
                parse_session_update(&json!({"sessionId":"s","update":update})).unwrap(),
            );
        }
    }

    #[test]
    fn cairn_transport_timeout_fails_turn_and_resets() {
        for name in ["mcp_cairn_run", "mcp__cairn__run"] {
            let mut mapper = AgyEventMapper::new(vec!["cairn".into()]);
            failed_tool(
                &mut mapper,
                name,
                "MCP tool call to server cairn timed out after 60s",
            );
            let (status, _, error) = settle(&mut mapper, "end_turn", Value::Null);
            assert_eq!(status, TurnStatus::Failed);
            let error = error.unwrap();
            assert!(
                error.contains("mcp__cairn__run") && error.contains("timed out"),
                "{error}"
            );
            assert_eq!(
                settle(&mut mapper, "end_turn", Value::Null).0,
                TurnStatus::Completed
            );
        }
    }

    #[test]
    fn cairn_permission_refusal_fails_turn_with_tool_and_kind() {
        for name in ["mcp_cairn_run", "mcp__cairn__run"] {
            let mut mapper = AgyEventMapper::new(vec!["cairn".into()]);
            failed_tool(
                &mut mapper,
                name,
                "permission check failed for mcp cairn run",
            );
            let (status, _, error) = settle(&mut mapper, "end_turn", Value::Null);
            assert_eq!(status, TurnStatus::Failed);
            let error = error.unwrap();
            assert!(
                error.contains("mcp__cairn__run") && error.contains("permissions"),
                "{error}"
            );
        }
    }

    #[test]
    fn ordinary_tool_errors_are_answers() {
        for (name, output) in [
            ("mcp_cairn_run", "command timed out"),
            ("mcp_cairn_run", "invalid input"),
            (
                "mcp_other_run",
                "MCP tool call to server other timed out after 60s",
            ),
            (
                "mcp_cairn_run",
                "tool says: permission check failed for mcp cairn run",
            ),
        ] {
            let mut mapper = AgyEventMapper::new(vec!["cairn".into(), "other".into()]);
            failed_tool(&mut mapper, name, output);
            assert_eq!(
                settle(&mut mapper, "end_turn", Value::Null).0,
                TurnStatus::Completed,
                "{name}: {output}"
            );
        }
    }

    #[test]
    fn cancelled_all_zero_usage_is_unknown() {
        // Assumption: cancellation can include explicit zero counters rather than omit usage.
        let mut mapper = AgyEventMapper::new(vec![]);
        let (status, usage, _) = settle(
            &mut mapper,
            "cancelled",
            json!({
            "inputTokens":0,"outputTokens":0,"cachedReadTokens":0,
            "cachedWriteTokens":0,"thoughtTokens":0,"totalTokens":0}),
        );
        assert_eq!(status, TurnStatus::Interrupted);
        assert!(
            usage.is_none(),
            "zero cancel usage must be unknown: {usage:?}"
        );
    }

    #[test]
    fn cancelled_nonzero_usage_is_retained() {
        let mut mapper = AgyEventMapper::new(vec![]);
        for counter in [
            "inputTokens",
            "outputTokens",
            "cachedReadTokens",
            "cachedWriteTokens",
            "thoughtTokens",
            "totalTokens",
        ] {
            let mut usage = json!({});
            usage[counter] = json!(1);
            let expected = neutral_usage(&serde_json::from_value(usage.clone()).unwrap());
            assert_eq!(
                settle(&mut mapper, "cancelled", usage).1,
                Some(expected),
                "{counter}"
            );
        }
    }

    #[test]
    fn eof_with_prompt_in_flight_never_completes() {
        let mut mapper = AgyEventMapper::new(vec![]);
        mapper.map_update(
            parse_session_update(&json!({"update":{
                "sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"partial"}
            }}))
            .unwrap(),
        );
        let events = mapper.settle_eof("", None);
        assert!(matches!(
            events.last(),
            Some(SessionEvent::TurnComplete {
                status: TurnStatus::Failed,
                usage: None,
                ..
            })
        ));
    }
}
