//! Antigravity's stream as [`SessionEvent`]s.
//!
//! [`AgyEventMapper`] reads one process's stdout lines through the wire's
//! [`TurnTracker`], so every judgement of a turn's end is the tracker's, and
//! adds what a session needs beyond it:
//!
//! - Every message written to the process gets exactly one
//!   [`SessionEvent::TurnComplete`]: from its result when one arrives, and from
//!   the end of the stream when none did. End of stream is never success; with
//!   an interrupt outstanding it is that interrupt's unacknowledged answer.
//! - Usage is the turn's own: the result's cumulative counters minus the
//!   conversation's baseline ([`CumulativeUsage`]). Each settled turn reports
//!   the new baseline as [`SessionEvent::UsageBaseline`] just before its
//!   [`SessionEvent::TurnComplete`]; the caller persists it so a resumed
//!   process continues the count.
//! - The last finished model call's token estimate is reported as
//!   [`SessionEvent::ContextEstimate`], never as a fraction of a window: the
//!   CLI reports none.
//! - A process that did not start under per-rule review, or a turn that ended
//!   other than completed, retires the process: its control refuses further
//!   input, and the conversation continues only in a new, resumed process.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use serde_json::Value;

use super::{AgyStart, TurnLedger};
use crate::session::events::{SessionEvent, TurnStatus};
use crate::wire::agy_stream::{
    last_model_call_estimate, neutral_usage, parse_event, AgyEvent, AgyResult, AgyUsage,
    CumulativeUsage, Observation, StepState, StepType, StepUpdate, TurnFailure, TurnOutcome,
    TurnTracker, UsageDelta,
};

/// Reads one agy process's stream.
pub struct AgyEventMapper {
    tracker: TurnTracker,
    usage: CumulativeUsage,
    servers: Vec<String>,
    ledger: Arc<Mutex<TurnLedger>>,
    /// Text streamed so far by each running `agent_response` step.
    streaming: BTreeMap<u64, String>,
    /// Tool steps whose call has been reported.
    called: BTreeSet<u64>,
    /// Why this process must not run turns, once known.
    refused: Option<String>,
    ended: bool,
    /// Whether this process resumed a recorded conversation.
    resumed: bool,
}

/// Appended to agy's own error when a resumed conversation is not found.
/// Sessions moved to Cairn's private agy home, and agy keeps conversations
/// per home: one recorded under the operator's personal agy is not there, and
/// Cairn neither reads nor moves it.
pub const MISSING_CONVERSATION_NOTE: &str = "Antigravity sessions now keep their conversations in Cairn's own agy home, apart from your personal agy. A conversation recorded before that change stays in your personal agy state, which Cairn does not read or move, so it cannot be resumed here; continue this work in a new conversation.";

impl std::fmt::Debug for AgyEventMapper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgyEventMapper")
            .field("conversation_id", &self.tracker.conversation_id())
            .field("baseline", &self.usage.baseline())
            .finish_non_exhaustive()
    }
}

impl AgyEventMapper {
    /// The mapper for a process opened as `start`, with Cairn's attached MCP
    /// `servers`. A new conversation counts usage from zero; a resumed one
    /// from `baseline`, the counters recorded when its last turn settled
    /// (`None`: no record, so the first turn's usage is unknown).
    pub(crate) fn new(
        start: &AgyStart,
        servers: Vec<String>,
        baseline: Option<AgyUsage>,
        ledger: Arc<Mutex<TurnLedger>>,
    ) -> Self {
        let names: Vec<&str> = servers.iter().map(String::as_str).collect();
        let (tracker, usage) = match start {
            AgyStart::New => (TurnTracker::new(&names), CumulativeUsage::fresh()),
            AgyStart::Resume { conversation_id } => (
                TurnTracker::in_conversation(conversation_id.clone(), &names),
                CumulativeUsage::resumed(baseline),
            ),
        };
        Self {
            tracker,
            usage,
            servers,
            ledger,
            streaming: BTreeMap::new(),
            called: BTreeSet::new(),
            refused: None,
            ended: false,
            resumed: matches!(start, AgyStart::Resume { .. }),
        }
    }

    /// `failure`'s text, explaining a resumed conversation agy did not find.
    fn failure_text(&self, failure: &TurnFailure) -> String {
        let text = failure.to_string();
        match failure {
            TurnFailure::Provider { message, .. }
                if self.resumed
                    && message.contains("conversation")
                    && message.contains("not found") =>
            {
                format!("{text}. {MISSING_CONVERSATION_NOTE}")
            }
            _ => text,
        }
    }

    /// The conversation this process runs, once `init` (or the resume) named
    /// it.
    pub fn conversation_id(&self) -> Option<&str> {
        self.tracker.conversation_id()
    }

    /// The cumulative counters to record once a turn has settled, so the
    /// next process resumed in this conversation charges only its own turns.
    /// `None` when the last result left them unknown.
    pub fn usage_baseline(&self) -> Option<AgyUsage> {
        self.usage.baseline()
    }

    /// The events one stdout line carries. A line that does not parse is
    /// reported and otherwise ignored: it cannot settle a turn, so it cannot
    /// make one succeed.
    pub fn map_line(&mut self, line: &str) -> Vec<SessionEvent> {
        if line.trim().is_empty() {
            return Vec::new();
        }
        match parse_event(line) {
            Ok(event) => self.map(&event),
            Err(error) => vec![SessionEvent::Error {
                message: format!("Antigravity printed a line Cairn could not read: {error}"),
                will_retry: true,
            }],
        }
    }

    /// The events one parsed stdout event carries.
    pub fn map(&mut self, event: &AgyEvent) -> Vec<SessionEvent> {
        let observation = self.tracker.observe(event);
        match (event, observation) {
            (_, Observation::Foreign { conversation_id }) => vec![SessionEvent::Error {
                message: format!(
                    "Antigravity reported conversation {conversation_id}, not this session's {}",
                    self.tracker.conversation_id().unwrap_or("(unnamed)")
                ),
                will_retry: false,
            }],
            (AgyEvent::Init(init), Observation::Progress) => {
                let mut events = vec![SessionEvent::Started {
                    backend_session_id: Some(init.conversation_id.clone())
                        .filter(|id| !id.is_empty()),
                    model: init.model.clone(),
                }];
                if !init.is_review_mode() {
                    let refusal = format!(
                        "Antigravity started in permission mode {:?}, not per-rule review; Cairn does not run it that way",
                        init.permission_mode.as_deref().unwrap_or("(none)")
                    );
                    self.retire(&refusal);
                    self.refused = Some(refusal.clone());
                    events.push(SessionEvent::Error {
                        message: refusal,
                        will_retry: false,
                    });
                }
                events
            }
            (AgyEvent::StepUpdate(step), Observation::Progress) => self.map_step(step),
            (AgyEvent::Result(result), Observation::Settled(outcome)) => {
                self.settle(result, outcome)
            }
            (AgyEvent::Unknown { event, .. }, _) => {
                log::debug!("agy: an event Cairn does not know: {event}");
                Vec::new()
            }
            (_, Observation::Stale | Observation::Late) => {
                log::debug!("agy: an earlier turn's event arrived late and was ignored");
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    fn map_step(&mut self, step: &StepUpdate) -> Vec<SessionEvent> {
        match step.step_type {
            StepType::AgentResponse => self.map_response(step),
            StepType::Tool => self.map_tool(step),
            _ => Vec::new(),
        }
    }

    fn map_response(&mut self, step: &StepUpdate) -> Vec<SessionEvent> {
        let mut events = Vec::new();
        if let Some(delta) = step.text_delta.as_deref().filter(|delta| !delta.is_empty()) {
            self.streaming
                .entry(step.step_index)
                .or_default()
                .push_str(delta);
            events.push(SessionEvent::TextDelta {
                text: delta.to_string(),
                parent_tool_use_id: None,
            });
        }
        if step.state == StepState::Done {
            if let Some(text) = self
                .streaming
                .remove(&step.step_index)
                .filter(|text| !text.trim().is_empty())
            {
                events.push(SessionEvent::Text {
                    text,
                    parent_tool_use_id: None,
                });
            }
            if let Some(tokens) = last_model_call_estimate(step) {
                events.push(SessionEvent::ContextEstimate {
                    last_model_call_tokens: tokens,
                });
            }
        }
        events
    }

    fn map_tool(&mut self, step: &StepUpdate) -> Vec<SessionEvent> {
        /// The transcript result of a tool step agy finished without output.
        const RESULT_NOT_REPORTED: &str = "(result not reported by agy)";
        let id = self.tool_call_id(step.step_index);
        let mut events = Vec::new();
        if self.called.insert(step.step_index) {
            let (name, input) = match step.mcp_call(&self.servers) {
                Some(call) => (call.qualified_name(), call.arguments.clone()),
                None => (
                    step.tool()
                        .map(str::to_string)
                        .unwrap_or_else(|| format!("tool step {}", step.step_index)),
                    step.tool_info
                        .as_ref()
                        .map(|info| info.parameters.clone())
                        .unwrap_or(Value::Null),
                ),
            };
            events.push(SessionEvent::ToolCall {
                id: id.clone(),
                name,
                input,
                parent_tool_use_id: None,
            });
        }
        let info = step.tool_info.as_ref();
        match step.state {
            // A finished step may report no output at all: agy's native
            // `search_web` hands its result to the model inside agy and puts
            // none on the stream (measured on 1.5.21). Say so, rather than
            // record an empty result the tool never returned.
            StepState::Done => events.push(SessionEvent::ToolResult {
                tool_use_id: id,
                content: info
                    .and_then(|info| info.output_text())
                    .unwrap_or_else(|| RESULT_NOT_REPORTED.to_string()),
                is_error: false,
            }),
            StepState::Error => events.push(SessionEvent::ToolResult {
                tool_use_id: id,
                content: info
                    .and_then(|info| info.error.as_ref())
                    .map(|error| error.message.clone())
                    .unwrap_or_else(|| "the tool failed without a message".to_string()),
                is_error: true,
            }),
            StepState::Active | StepState::Other(_) => {}
        }
        events
    }

    /// A tool call's id: its step, which agy numbers through the whole
    /// conversation, across turns and resumed processes.
    fn tool_call_id(&self, step_index: u64) -> String {
        format!(
            "{}:{step_index}",
            self.tracker.conversation_id().unwrap_or("agy")
        )
    }

    fn settle(&mut self, result: &AgyResult, outcome: TurnOutcome) -> Vec<SessionEvent> {
        let usage = match self.usage.settle(result.usage.as_ref()) {
            UsageDelta::Known(delta) => Some(neutral_usage(&delta)),
            UsageDelta::Unknown(why) => {
                log::debug!("agy: this turn's usage is unknown: {why:?}");
                None
            }
        };
        let refused = match (&outcome, &self.refused) {
            (TurnOutcome::Failed(failure), None) => {
                failure
                    .refusal()
                    .map(|refusal| SessionEvent::ProviderRefused {
                        refusal,
                        evidence: result.error.clone().unwrap_or_default(),
                    })
            }
            _ => None,
        };
        let retires = outcome.retires_process() || self.refused.is_some();
        let (status, text, error) = match (outcome, &self.refused) {
            (_, Some(refusal)) => (TurnStatus::Failed, None, Some(refusal.clone())),
            (TurnOutcome::Completed { response, .. }, None) => {
                (TurnStatus::Completed, Some(response), None)
            }
            (TurnOutcome::Cancelled, None) => (
                TurnStatus::Interrupted,
                None,
                Some(self.interrupt_note("Antigravity stopped the turn")),
            ),
            (TurnOutcome::Failed(failure), None) => {
                (TurnStatus::Failed, None, Some(self.failure_text(&failure)))
            }
        };
        {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            ledger.settled += 1;
            ledger.interrupt = None;
        }
        if retires {
            self.retire(error.as_deref().unwrap_or("the turn did not complete"));
        }
        self.tracker = self.tracker.next_turn();
        self.streaming.clear();
        let baseline = SessionEvent::UsageBaseline {
            cumulative: self.usage.baseline(),
        };
        refused
            .into_iter()
            .chain([
                baseline,
                SessionEvent::TurnComplete {
                    status,
                    text,
                    structured: None,
                    usage,
                    cost_usd: None,
                    error,
                },
            ])
            .collect()
    }

    /// The stream closed. Each message written and never answered gets its
    /// failed (or, with an interrupt outstanding, interrupted) end now. Called
    /// once; later calls answer nothing.
    pub fn end_of_stream(&mut self) -> Vec<SessionEvent> {
        if self.ended {
            return Vec::new();
        }
        self.ended = true;
        let progressed = matches!(
            self.tracker.clone().end_of_stream(),
            Some(TurnOutcome::Failed(TurnFailure::NoResult {
                saw_progress: true
            }))
        );
        let (owed, interrupted) = {
            let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            let owed = ledger.written.saturating_sub(ledger.settled);
            (owed.max(u64::from(progressed)), ledger.interrupt.is_some())
        };
        let events = (0..owed)
            .map(|turn| {
                let failure = TurnFailure::NoResult {
                    saw_progress: turn == 0 && progressed,
                };
                let (status, error) = if interrupted && turn == 0 {
                    (
                        TurnStatus::Interrupted,
                        self.interrupt_note(
                            "Antigravity exited after the interrupt without reporting the turn",
                        ),
                    )
                } else {
                    (TurnStatus::Failed, failure.to_string())
                };
                SessionEvent::TurnComplete {
                    status,
                    text: None,
                    structured: None,
                    usage: None,
                    cost_usd: None,
                    error: Some(error),
                }
            })
            .collect();
        {
            let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
            ledger.settled += owed;
            ledger.interrupt = None;
        }
        self.retire("the Antigravity process exited");
        events
    }

    /// `what`, naming the interrupt Cairn asked for, if it did.
    fn interrupt_note(&self, what: &str) -> String {
        let ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        match &ledger.interrupt {
            Some(cause) => format!("{what} ({})", cause.as_str()),
            None => what.to_string(),
        }
    }

    fn retire(&self, why: &str) {
        let mut ledger = self.ledger.lock().unwrap_or_else(|e| e.into_inner());
        ledger.retired.get_or_insert_with(|| why.to_string());
    }
}
