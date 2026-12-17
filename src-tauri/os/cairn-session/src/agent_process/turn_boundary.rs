use crate::agent_process::stream::TranscriptEvent;
use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Default)]
pub struct TurnBoundaryChecker {
    pending_tool_ids: HashSet<String>,
    at_definitive_boundary: bool,
}

impl TurnBoundaryChecker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&mut self, event: &TranscriptEvent) -> bool {
        if event.event_type.starts_with("result:") {
            self.pending_tool_ids.clear();
            self.at_definitive_boundary = true;
            return true;
        }

        if event.event_type.starts_with("system:") {
            return false;
        }

        self.at_definitive_boundary = false;

        match event.event_type.as_str() {
            "assistant" => {
                self.pending_tool_ids.clear();

                if let Some(ref tool_uses) = event.tool_uses {
                    for tool_use in tool_uses {
                        self.pending_tool_ids.insert(tool_use.id.clone());
                    }
                    false
                } else {
                    true
                }
            }
            "tool_result" => {
                if let Some(ref tool_use_id) = event.tool_use_id {
                    self.pending_tool_ids.remove(tool_use_id);
                }

                self.pending_tool_ids.is_empty()
            }
            "user" => false,
            _ => false,
        }
    }

    #[cfg(test)]
    fn pending_tool_count(&self) -> usize {
        self.pending_tool_ids.len()
    }
}

pub fn should_interrupt_terminal_tool_at_boundary(
    terminal_tool_called: &AtomicBool,
    at_boundary: bool,
    already_suspended: &mut bool,
) -> bool {
    if *already_suspended || !at_boundary {
        return false;
    }
    if terminal_tool_called.load(Ordering::Acquire) {
        *already_suspended = true;
        true
    } else {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_process::stream::ToolUseInfo;
    use serde_json::json;
    use std::sync::atomic::AtomicBool;

    fn make_assistant_event(
        content: Option<&str>,
        tool_uses: Option<Vec<(&str, &str)>>,
    ) -> TranscriptEvent {
        let tool_uses = tool_uses.map(|uses| {
            uses.into_iter()
                .map(|(id, name)| ToolUseInfo {
                    id: id.to_string(),
                    name: name.to_string(),
                    input: json!({}),
                })
                .collect()
        });

        TranscriptEvent {
            event_type: "assistant".to_string(),
            session_id: Some("test-session".to_string()),
            parent_tool_use_id: None,
            content: content.map(|s| s.to_string()),
            thinking: None,
            tool_name: None,
            tool_input: None,
            tool_uses,
            tool_use_id: None,
            tool_result: None,
            is_error: false,
            thinking_ms: None,
            queued_message_id: None,
            raw: None,
        }
    }

    fn make_tool_result_event(tool_use_id: &str) -> TranscriptEvent {
        TranscriptEvent {
            event_type: "tool_result".to_string(),
            session_id: Some("test-session".to_string()),
            parent_tool_use_id: None,
            content: None,
            thinking: None,
            tool_name: None,
            tool_input: None,
            tool_uses: None,
            tool_use_id: Some(tool_use_id.to_string()),
            tool_result: Some("result".to_string()),
            is_error: false,
            thinking_ms: None,
            queued_message_id: None,
            raw: None,
        }
    }

    fn make_result_event(success: bool) -> TranscriptEvent {
        TranscriptEvent {
            event_type: if success {
                "result:success"
            } else {
                "result:failure"
            }
            .to_string(),
            session_id: Some("test-session".to_string()),
            parent_tool_use_id: None,
            content: None,
            thinking: None,
            tool_name: None,
            tool_input: None,
            tool_uses: None,
            tool_use_id: None,
            tool_result: None,
            is_error: !success,
            thinking_ms: None,
            queued_message_id: None,
            raw: None,
        }
    }

    #[test]
    fn test_text_only_assistant_is_safe() {
        let mut checker = TurnBoundaryChecker::new();
        let event = make_assistant_event(Some("Hello!"), None);
        assert!(checker.update(&event));
    }

    #[test]
    fn test_multiple_tools_need_all_results() {
        let mut checker = TurnBoundaryChecker::new();
        let assistant = make_assistant_event(
            None,
            Some(vec![("tool1", "read_file"), ("tool2", "write_file")]),
        );
        assert!(!checker.update(&assistant));

        assert!(!checker.update(&make_tool_result_event("tool1")));
        assert!(checker.update(&make_tool_result_event("tool2")));
    }

    #[test]
    fn test_result_event_is_definitive_boundary() {
        let mut checker = TurnBoundaryChecker::new();
        let assistant = make_assistant_event(None, Some(vec![("tool1", "read_file")]));
        checker.update(&assistant);

        assert!(checker.update(&make_result_event(true)));
    }

    #[test]
    fn test_new_assistant_clears_pending() {
        let mut checker = TurnBoundaryChecker::new();
        let assistant1 = make_assistant_event(None, Some(vec![("tool1", "read_file")]));
        checker.update(&assistant1);
        assert_eq!(checker.pending_tool_count(), 1);

        let assistant2 = make_assistant_event(Some("Just text"), None);
        assert!(checker.update(&assistant2));
        assert_eq!(checker.pending_tool_count(), 0);
    }

    #[test]
    fn terminal_tool_boundary_helper_fires_once_after_all_results() {
        let flag = AtomicBool::new(true);
        let mut suspended = false;
        assert!(!should_interrupt_terminal_tool_at_boundary(
            &flag,
            false,
            &mut suspended
        ));
        assert!(!suspended);

        assert!(should_interrupt_terminal_tool_at_boundary(
            &flag,
            true,
            &mut suspended
        ));
        assert!(suspended);
        assert!(!should_interrupt_terminal_tool_at_boundary(
            &flag,
            true,
            &mut suspended
        ));
    }

    #[test]
    fn terminal_tool_boundary_helper_ignores_unarmed_flag() {
        let flag = AtomicBool::new(false);
        let mut suspended = false;
        assert!(!should_interrupt_terminal_tool_at_boundary(
            &flag,
            true,
            &mut suspended
        ));
        assert!(!suspended);
    }
}
