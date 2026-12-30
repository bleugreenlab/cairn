use std::collections::{BTreeMap, BTreeSet};

use serde_json::json;

use crate::interface::session::InterruptCause;
use crate::session::events::{SessionEvent, TurnStatus};
use crate::wire::agy_acp::{
    classify_refusal, extract_tool_output, neutral_usage, qualify_mcp_tool_name, quota_notice,
    JsonRpcError, PromptResult, ProviderRefusal, SessionUpdate, StopReason,
};

pub const MISSING_CONVERSATION_NOTE: &str = "Antigravity sessions keep their conversations in Cairn's own agy home, apart from your personal agy. A conversation recorded before that change stays in your personal agy state, which Cairn does not read or move, so it cannot be resumed here; continue this work in a new conversation.";

pub struct AgyEventMapper {
    servers: Vec<String>,
    called_tools: BTreeSet<String>,
    completed_tools: BTreeSet<String>,
    tool_names: BTreeMap<String, String>,
    tool_failure: Option<String>,
    model_spoke: bool,
    last_used_tokens: Option<u64>,
    notice: Option<(ProviderRefusal, String)>,
}

impl AgyEventMapper {
    pub fn new(servers: Vec<String>) -> Self {
        Self {
            servers,
            called_tools: BTreeSet::new(),
            completed_tools: BTreeSet::new(),
            tool_names: BTreeMap::new(),
            tool_failure: None,
            model_spoke: false,
            last_used_tokens: None,
            notice: None,
        }
    }

    // WHY: a quota notice is withheld until its turn settles, because only what
    // follows it tells agy's own refusal from a model repeating the sentence.
    fn release_notice(&mut self) -> Option<SessionEvent> {
        self.notice.take().map(|(_, text)| SessionEvent::TextDelta {
            text,
            parent_tool_use_id: None,
        })
    }

    fn reset_turn(&mut self) {
        self.model_spoke = false;
        self.notice = None;
        self.called_tools.clear();
        self.completed_tools.clear();
        self.tool_names.clear();
        self.tool_failure = None;
    }

    pub fn map_update(&mut self, update: SessionUpdate) -> Vec<SessionEvent> {
        let mut events = Vec::new();
        let leaves_notice = match &update {
            SessionUpdate::UsageUpdate { used, .. } => self.last_used_tokens == Some(*used),
            SessionUpdate::Ignored { .. } => true,
            _ => false,
        };
        if !leaves_notice {
            events.extend(self.release_notice());
        }
        match update {
            SessionUpdate::AgentThoughtChunk { text } => {
                if !text.is_empty() {
                    self.model_spoke = true;
                    events.push(SessionEvent::ThinkingDelta { text });
                }
            }
            SessionUpdate::AgentMessageChunk { text } => {
                let first = !self.model_spoke;
                self.model_spoke |= !text.is_empty();
                match quota_notice(&text).filter(|_| first) {
                    Some(refusal) => self.notice = Some((refusal, text)),
                    None if !text.is_empty() => events.push(SessionEvent::TextDelta {
                        text,
                        parent_tool_use_id: None,
                    }),
                    None => {}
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
                self.model_spoke = false;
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
                self.model_spoke = false;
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
                self.last_used_tokens = Some(used);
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
        let refused = (result.stop_reason == StopReason::EndTurn)
            .then(|| self.notice.take())
            .flatten();
        let released = self.release_notice();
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
        let mut events: Vec<SessionEvent> = released.into_iter().collect();
        match result.stop_reason {
            StopReason::EndTurn => {
                let refused = refused.map(|(refusal, notice)| {
                    let evidence = notice.trim().to_string();
                    events.push(SessionEvent::ProviderRefused {
                        refusal,
                        evidence: evidence.clone(),
                    });
                    evidence
                });
                let tool_failure = tool_failure.or(refused);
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
                    host_interrupted: interrupt_cause.is_some(),
                    prompt_id: None,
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
                    prompt_id: None,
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
                    prompt_id: None,
                });
            }
        }
        events
    }

    pub fn settle_prompt_error(&mut self, rpc_err: JsonRpcError) -> Vec<SessionEvent> {
        let mut events: Vec<SessionEvent> = self.release_notice().into_iter().collect();
        self.reset_turn();
        log::warn!(
            "agy acp: session/prompt JSON-RPC error; raw={}",
            rpc_err.raw
        );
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
            prompt_id: None,
        });
        events
    }

    pub fn settle_prompt_protocol_error(&mut self, error: String) -> Vec<SessionEvent> {
        let mut events: Vec<SessionEvent> = self.release_notice().into_iter().collect();
        self.reset_turn();
        events.push(SessionEvent::TurnComplete {
            status: TurnStatus::Failed,
            text: None,
            structured: None,
            usage: None,
            cost_usd: None,
            error: Some(error),
            host_interrupted: false,
            prompt_id: None,
        });
        events
    }

    pub fn settle_eof(
        &mut self,
        stderr_tail: &str,
        interrupt_cause: Option<InterruptCause>,
    ) -> Vec<SessionEvent> {
        let mut events: Vec<SessionEvent> = self.release_notice().into_iter().collect();
        self.reset_turn();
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
            prompt_id: None,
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
            json!({"sessionUpdate":"tool_call_update","toolCallId":"call-1","status":"failed",
                "content":[{"type":"content","content":{"type":"text","text":output}}]}),
        ] {
            mapper.map_update(
                parse_session_update(&json!({"sessionId":"s","update":update})).unwrap(),
            );
        }
    }

    const NOTICE: &str = "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 60h50m27s.\n";

    fn turn_of(updates: &[Value]) -> (bool, String, TurnStatus) {
        let mut mapper = AgyEventMapper::new(vec!["cairn".into()]);
        let mut events = Vec::new();
        for update in updates {
            events.extend(mapper.map_update(
                parse_session_update(&json!({"sessionId": "s", "update": update})).unwrap(),
            ));
        }
        events.extend(mapper.settle_prompt_result(
            parse_prompt_result(json!({"stopReason": "end_turn"})).unwrap(),
            None,
        ));
        let mut text = String::new();
        let mut refused = false;
        let mut settled = None;
        for event in events {
            match event {
                SessionEvent::TextDelta { text: delta, .. } => text.push_str(&delta),
                SessionEvent::ProviderRefused { evidence, .. } => {
                    assert_eq!(evidence, NOTICE.trim());
                    refused = true;
                }
                SessionEvent::TurnComplete { status, .. } => settled = Some(status),
                _ => {}
            }
        }
        (refused, text, settled.unwrap())
    }

    fn chunk(kind: &str, text: &str) -> Value {
        json!({"sessionUpdate": kind, "content": {"type": "text", "text": text}})
    }

    #[test]
    fn agys_quota_notice_refuses_the_turn_it_ends() {
        let notice = chunk("agent_message_chunk", NOTICE);
        let usage = json!({"sessionUpdate": "usage_update", "used": 212_507, "size": 1_048_576});
        let refused = (true, String::new(), TurnStatus::Failed);
        assert_eq!(turn_of(std::slice::from_ref(&notice)), refused);

        let (is_refused, text, status) = turn_of(&[
            chunk("agent_message_chunk", "Saving first."),
            json!({"sessionUpdate":"tool_call","toolCallId":"c","name":"mcp_cairn_write"}),
            json!({"sessionUpdate":"tool_call_update","toolCallId":"c","status":"completed"}),
            usage.clone(),
            notice,
            usage,
        ]);
        assert_eq!(
            (is_refused, text.as_str(), status),
            (true, "Saving first.", TurnStatus::Failed)
        );
    }

    #[test]
    fn a_model_repeating_the_quota_notice_is_not_refused() {
        let notice = || chunk("agent_message_chunk", NOTICE);
        for updates in [
            vec![chunk("agent_message_chunk", "agy said:"), notice()],
            vec![notice(), chunk("agent_message_chunk", "It resets later.")],
            vec![chunk("agent_thought_chunk", "Repeat it."), notice()],
            vec![
                notice(),
                json!({"sessionUpdate": "usage_update", "used": 900, "size": 1_048_576}),
            ],
        ] {
            let (refused, text, status) = turn_of(&updates);
            assert!(!refused, "{updates:?}");
            assert!(text.contains(NOTICE), "{updates:?}");
            assert_eq!(status, TurnStatus::Completed, "{updates:?}");
        }
    }

    #[test]
    fn an_end_turn_answering_a_cancel_is_marked_as_the_hosts() {
        for (cause, expected) in [(Some(InterruptCause::OperatorStop), true), (None, false)] {
            let events = AgyEventMapper::new(vec![]).settle_prompt_result(
                parse_prompt_result(json!({"stopReason": "end_turn"})).unwrap(),
                cause,
            );
            assert!(matches!(
                events.as_slice(),
                [SessionEvent::TurnComplete { status: TurnStatus::Completed, host_interrupted, .. }]
                    if *host_interrupted == expected
            ));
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
