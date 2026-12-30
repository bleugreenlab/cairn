use serde_json::Value;

use crate::session::events::SessionEvent;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Transcript {
    pub turns: Vec<Turn>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Turn {
    pub number: Option<i64>,
    pub link: Option<String>,
    pub started_at: Option<i64>,
    pub entries: Vec<Entry>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Entry {
    User(String),
    Assistant(String),
    Thinking(String),
    Tool(ToolCall),
    Error(String),
    Marker(Marker),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    pub input: Value,
    pub outcome: Option<ToolOutcome>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ToolOutcome {
    pub content: String,
    pub is_error: bool,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Marker {
    pub skim: Option<String>,
    pub full: Option<String>,
    pub verbatim: Option<String>,
}

#[derive(Debug, Default)]
pub struct TranscriptBuilder {
    turns: Vec<Turn>,
    closed: bool,
    pending_text: Option<(String, Option<i64>)>,
    pending_thinking: Option<(String, Option<i64>)>,
}

impl TranscriptBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn user(&mut self, text: &str, at: Option<i64>) {
        self.flush_thinking();
        self.flush_text();
        let reuse = !self.closed
            && self
                .turns
                .last()
                .is_some_and(|turn| turn.entries.is_empty());
        if !reuse {
            self.closed = true;
        }
        self.push(Entry::User(text.to_string()), at);
    }

    pub fn event(&mut self, event: &SessionEvent, at: Option<i64>) {
        match event {
            SessionEvent::TextDelta {
                parent_tool_use_id: Some(_),
                ..
            }
            | SessionEvent::Text {
                parent_tool_use_id: Some(_),
                ..
            }
            | SessionEvent::ToolCall {
                parent_tool_use_id: Some(_),
                ..
            } => return,
            SessionEvent::ThinkingDelta { text } => {
                match &mut self.pending_thinking {
                    Some((pending, _)) => pending.push_str(text),
                    None => self.pending_thinking = Some((text.clone(), at)),
                }
                return;
            }
            _ => {}
        }
        self.flush_thinking();
        match event {
            SessionEvent::TextDelta { text, .. } => match &mut self.pending_text {
                Some((pending, _)) => pending.push_str(text),
                None => self.pending_text = Some((text.clone(), at)),
            },
            SessionEvent::Text { text, .. } => {
                self.pending_text = None;
                if !text.is_empty() {
                    self.push(Entry::Assistant(text.clone()), at);
                }
            }
            SessionEvent::ToolCall {
                id, name, input, ..
            } => self.push(
                Entry::Tool(ToolCall {
                    id: id.clone(),
                    name: name.clone(),
                    input: input.clone(),
                    outcome: None,
                }),
                at,
            ),
            SessionEvent::ToolResult {
                tool_use_id,
                content,
                is_error,
            } => self.record_outcome(tool_use_id, content.clone(), *is_error),
            SessionEvent::ImageGenerated { image } => self.record_outcome(
                &image.id,
                image.revised_prompt.clone().unwrap_or_default(),
                !image.is_completed(),
            ),
            SessionEvent::Error {
                message,
                will_retry: false,
            } => {
                self.flush_text();
                self.push_error(message, at);
            }
            SessionEvent::TurnComplete { error, .. } => {
                self.flush_text();
                if let Some(error) = error {
                    self.push_error(error, at);
                }
                self.closed = true;
            }
            SessionEvent::Error {
                will_retry: true, ..
            }
            | SessionEvent::Started { .. }
            | SessionEvent::SubscriptionTier { .. }
            | SessionEvent::ServerRequest { .. }
            | SessionEvent::RateLimit { .. }
            | SessionEvent::CredentialRejected
            | SessionEvent::CredentialAcknowledged { .. }
            | SessionEvent::ContextUsage { .. }
            | SessionEvent::ProviderRefused { .. }
            | SessionEvent::ThinkingDelta { .. } => {}
        }
    }

    fn record_outcome(&mut self, tool_use_id: &str, content: String, is_error: bool) {
        let call = self
            .turns
            .iter_mut()
            .rev()
            .flat_map(|turn| turn.entries.iter_mut().rev())
            .find_map(|entry| match entry {
                Entry::Tool(call) if call.id == tool_use_id => Some(call),
                _ => None,
            });
        if let Some(call) = call {
            let content = cairn_common::run_contract::without_call_line(&content).into_owned();
            call.outcome = Some(ToolOutcome { content, is_error });
        }
    }

    pub fn finish(mut self) -> Transcript {
        self.flush_thinking();
        self.flush_text();
        Transcript { turns: self.turns }
    }

    fn flush_thinking(&mut self) {
        if let Some((text, at)) = self.pending_thinking.take() {
            self.push(Entry::Thinking(text), at);
        }
    }

    fn flush_text(&mut self) {
        if let Some((text, at)) = self.pending_text.take() {
            if !text.is_empty() {
                self.push(Entry::Assistant(text), at);
            }
        }
    }

    fn push_error(&mut self, message: &str, at: Option<i64>) {
        let repeats = !self.closed
            && self
                .turns
                .last()
                .and_then(|turn| turn.entries.last())
                .is_some_and(|last| matches!(last, Entry::Error(previous) if previous == message));
        if !repeats {
            self.push(Entry::Error(message.to_string()), at);
        }
    }

    fn push(&mut self, entry: Entry, at: Option<i64>) {
        if self.closed || self.turns.is_empty() {
            self.turns.push(Turn::default());
            self.closed = false;
        }
        let turn = self.turns.last_mut().expect("a turn was just ensured");
        if turn.entries.is_empty() {
            turn.started_at = at;
        }
        turn.entries.push(entry);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn delta(text: &str) -> SessionEvent {
        SessionEvent::TextDelta {
            text: text.to_string(),
            parent_tool_use_id: None,
        }
    }

    fn text(text: &str) -> SessionEvent {
        SessionEvent::Text {
            text: text.to_string(),
            parent_tool_use_id: None,
        }
    }

    fn complete(error: Option<&str>) -> SessionEvent {
        SessionEvent::TurnComplete {
            status: crate::session::events::TurnStatus::Completed,
            text: Some("repeated final text".to_string()),
            structured: None,
            usage: None,
            cost_usd: None,
            error: error.map(str::to_string),
            host_interrupted: false,
            prompt_id: None,
        }
    }

    fn entries(transcript: &Transcript) -> Vec<Vec<Entry>> {
        transcript
            .turns
            .iter()
            .map(|turn| turn.entries.clone())
            .collect()
    }

    #[test]
    fn a_text_replaces_the_deltas_that_streamed_it() {
        let mut builder = TranscriptBuilder::new();
        builder.user("hi", Some(10));
        builder.event(&delta("Hel"), Some(11));
        builder.event(&delta("lo"), Some(12));
        builder.event(&text("Hello."), Some(13));
        builder.event(&complete(None), Some(14));
        assert_eq!(
            entries(&builder.finish()),
            vec![vec![
                Entry::User("hi".to_string()),
                Entry::Assistant("Hello.".to_string())
            ]],
            "TurnComplete.text repeats the last Text and is never read"
        );
    }

    #[test]
    fn deltas_without_a_text_survive_an_interrupted_turn() {
        let mut builder = TranscriptBuilder::new();
        builder.user("first", None);
        builder.event(&delta("half a "), None);
        builder.event(&delta("thought"), None);
        builder.user("second", None);
        builder.event(&delta("still streaming"), None);
        assert_eq!(
            entries(&builder.finish()),
            vec![
                vec![
                    Entry::User("first".to_string()),
                    Entry::Assistant("half a thought".to_string())
                ],
                vec![
                    Entry::User("second".to_string()),
                    Entry::Assistant("still streaming".to_string())
                ],
            ]
        );
    }

    #[test]
    fn consecutive_thinking_is_one_entry_flushed_by_the_next_event() {
        let mut builder = TranscriptBuilder::new();
        builder.user("q", None);
        builder.event(
            &SessionEvent::ThinkingDelta {
                text: "Let me ".to_string(),
            },
            None,
        );
        builder.event(
            &SessionEvent::ThinkingDelta {
                text: "think.".to_string(),
            },
            None,
        );
        builder.event(&text("Answer."), None);
        assert_eq!(
            entries(&builder.finish()),
            vec![vec![
                Entry::User("q".to_string()),
                Entry::Thinking("Let me think.".to_string()),
                Entry::Assistant("Answer.".to_string())
            ]]
        );
    }

    #[test]
    fn sub_agent_traffic_is_skipped_and_its_parent_row_stands_for_it() {
        let mut builder = TranscriptBuilder::new();
        builder.user("delegate", None);
        builder.event(
            &SessionEvent::ToolCall {
                id: "task-1".to_string(),
                name: "Task".to_string(),
                input: json!({ "description": "explore" }),
                parent_tool_use_id: None,
            },
            None,
        );
        builder.event(
            &SessionEvent::Text {
                text: "sub-agent prose".to_string(),
                parent_tool_use_id: Some("task-1".to_string()),
            },
            None,
        );
        builder.event(
            &SessionEvent::TextDelta {
                text: "sub-agent delta".to_string(),
                parent_tool_use_id: Some("task-1".to_string()),
            },
            None,
        );
        builder.event(
            &SessionEvent::ToolCall {
                id: "inner".to_string(),
                name: "Read".to_string(),
                input: json!({}),
                parent_tool_use_id: Some("task-1".to_string()),
            },
            None,
        );
        builder.event(
            &SessionEvent::ToolResult {
                tool_use_id: "inner".to_string(),
                content: "a sub-agent's result pairs with nothing".to_string(),
                is_error: false,
            },
            None,
        );
        builder.event(
            &SessionEvent::ToolResult {
                tool_use_id: "task-1".to_string(),
                content: "explored".to_string(),
                is_error: false,
            },
            None,
        );
        assert_eq!(
            entries(&builder.finish()),
            vec![vec![
                Entry::User("delegate".to_string()),
                Entry::Tool(ToolCall {
                    id: "task-1".to_string(),
                    name: "Task".to_string(),
                    input: json!({ "description": "explore" }),
                    outcome: Some(ToolOutcome {
                        content: "explored".to_string(),
                        is_error: false
                    }),
                }),
            ]]
        );
    }

    #[test]
    fn only_a_final_error_is_recorded_and_once() {
        let mut builder = TranscriptBuilder::new();
        builder.user("go", None);
        builder.event(
            &SessionEvent::Error {
                message: "overloaded, retrying".to_string(),
                will_retry: true,
            },
            None,
        );
        builder.event(
            &SessionEvent::Error {
                message: "rate limited".to_string(),
                will_retry: false,
            },
            None,
        );
        builder.event(&complete(Some("rate limited")), None);
        assert_eq!(
            entries(&builder.finish()),
            vec![vec![
                Entry::User("go".to_string()),
                Entry::Error("rate limited".to_string())
            ]]
        );
    }

    #[test]
    fn turns_open_on_owner_messages_and_close_on_turn_complete() {
        let mut builder = TranscriptBuilder::new();
        builder.event(&text("unprompted"), Some(5));
        builder.event(&complete(None), Some(6));
        builder.event(&text("woke up"), Some(7));
        builder.user("reply", Some(8));
        let transcript = builder.finish();
        assert_eq!(transcript.turns.len(), 3);
        assert_eq!(
            transcript
                .turns
                .iter()
                .map(|turn| turn.started_at)
                .collect::<Vec<_>>(),
            vec![Some(5), Some(7), Some(8)]
        );
    }

    #[test]
    fn an_orphan_result_is_dropped() {
        let mut builder = TranscriptBuilder::new();
        builder.user("x", None);
        builder.event(
            &SessionEvent::ToolResult {
                tool_use_id: "nobody".to_string(),
                content: "orphan".to_string(),
                is_error: false,
            },
            None,
        );
        assert_eq!(
            entries(&builder.finish()),
            vec![vec![Entry::User("x".to_string())]]
        );
    }
}
