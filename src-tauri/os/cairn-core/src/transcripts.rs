pub mod file_activity;
pub mod history;
pub mod stream_store;

use serde_json::Value;

pub type TranscriptRow = (String, i32, String, String);

// WHY: namespaced away from plain `user` so no projection that renders `user` as the operator
// reaches a prompt Cairn wrote for itself; each projection opts in with CONTINUATION_MARKER_LINE.
pub const CONTINUATION_EVENT_TYPE: &str = "user:continuation";

pub const CONTINUATION_MARKER_LINE: &str = "· [automatic resume — no operator message]";

// WHY: a launch prompt fills the user slot but nobody typed it; typed `user`, a watching parent's
// ride-along catch-up would echo its own issue description back as `**User:**`, so it is namespaced
// for every projection at once.
pub const LAUNCH_EVENT_TYPE: &str = "user:launch";

pub const LAUNCH_LABEL: &str = "**Launch prompt:** ";

pub const LAUNCH_MARKER_LINE: &str = "· [launch prompt — the task this node was given]";

pub const RELAYED_EVENT_TYPE: &str = "system:message";

// WHY: `system:message` also carries rows only the reader of a chat sees; this key marks the ones
// a model was sent as input, so a rebuilt conversation repeats those and no others.
#[doc(hidden)]
pub const RELAYED_INPUT_KEY: &str = "relayed_input";

pub(crate) fn is_relayed_input(raw: Option<&Value>) -> bool {
    raw.is_some_and(|raw| {
        raw.get(RELAYED_INPUT_KEY).and_then(Value::as_bool) == Some(true)
            || raw.get("reporter_uri").is_some()
    })
}

pub(crate) const ERROR_LABEL: &str = "**System error:** ";

pub fn format_transcript_full(events: &[TranscriptRow]) -> String {
    let mut transcript = String::new();

    for (_run_id, _seq, event_type, data) in events {
        let event_data: Value = match serde_json::from_str(data) {
            Ok(v) => v,
            Err(_) => continue,
        };

        match event_type.as_str() {
            "assistant" => {
                if let Some(content) = event_data.get("content").and_then(|c| c.as_str()) {
                    if !content.is_empty() {
                        transcript.push_str("**Assistant:** ");
                        transcript.push_str(content);
                        transcript.push_str("\n\n");
                    }
                }

                if let Some(tool_uses) = event_data.get("toolUses").and_then(|t| t.as_array()) {
                    for tool in tool_uses {
                        let name = tool
                            .get("name")
                            .and_then(|n| n.as_str())
                            .unwrap_or("unknown");
                        let input = tool
                            .get("input")
                            .map(|i| {
                                if i.is_string() {
                                    i.as_str().unwrap_or("").to_string()
                                } else {
                                    serde_json::to_string_pretty(i).unwrap_or_default()
                                }
                            })
                            .unwrap_or_default();

                        transcript.push_str(&format!("**Tool Call ({}):**\n", name));
                        transcript.push_str(&input);
                        transcript.push_str("\n\n");
                    }
                }
            }
            "user" | RELAYED_EVENT_TYPE if is_relayed_input(event_data.get("raw")) => {
                if let Some(content) = event_data.get("content").and_then(|c| c.as_str()) {
                    if !content.is_empty() {
                        transcript.push_str("**System:** ");
                        transcript.push_str(content);
                        transcript.push_str("\n\n");
                    }
                }
            }
            "user" => {
                if let Some(content) = event_data.get("content").and_then(|c| c.as_str()) {
                    if !content.is_empty() {
                        transcript.push_str("**User:** ");
                        transcript.push_str(content);
                        transcript.push_str("\n\n");
                    }
                }
            }
            "result" | "tool_result" => {
                if let Some(result) = event_data.get("toolResult").and_then(|r| r.as_str()) {
                    let tool_name = event_data
                        .get("toolName")
                        .and_then(|t| t.as_str())
                        .unwrap_or("tool");
                    transcript.push_str(&format!("**Tool Result ({}):**\n", tool_name));
                    transcript.push_str(result);
                    transcript.push_str("\n\n");
                }
            }
            CONTINUATION_EVENT_TYPE => {
                transcript.push_str(CONTINUATION_MARKER_LINE);
                transcript.push_str("\n\n");
            }
            LAUNCH_EVENT_TYPE => {
                // WHY: this projection backs the resume-fallback prompt, so the task text stays:
                // dropping it would strand a rebuilt session with no statement of what it is doing.
                if let Some(content) = event_data.get("content").and_then(|c| c.as_str()) {
                    if !content.is_empty() {
                        transcript.push_str(LAUNCH_LABEL);
                        transcript.push_str(content);
                        transcript.push_str("\n\n");
                    }
                }
            }
            "system:error" => {
                if let Some(content) = event_data.get("content").and_then(|c| c.as_str()) {
                    if !content.is_empty() {
                        transcript.push_str(ERROR_LABEL);
                        transcript.push_str(content);
                        transcript.push_str("\n\n");
                    }
                }
            }
            "system:session_boundary" | "system:compact_boundary" => {
                if let Some(line) = system_boundary_line(event_type, &event_data) {
                    transcript.push_str(&line);
                    transcript.push_str("\n\n");
                }
            }
            _ => {}
        }
    }

    if transcript.is_empty() {
        "No conversation content found.".to_string()
    } else {
        transcript
    }
}

pub fn system_boundary_line(event_type: &str, event_data: &Value) -> Option<String> {
    let raw = event_data.get("raw");
    let field = |name: &str| {
        raw.and_then(|raw| raw.get(name))
            .and_then(|value| value.as_str())
    };
    match event_type {
        "system:session_boundary" => Some(
            match (field("kind"), field("fromBackend"), field("toBackend")) {
                (Some("provider_change"), Some(from), Some(to)) => {
                    format!("**System:** Session changed provider from {from} to {to}")
                }
                _ => "**System:** Session continued in a new session".to_string(),
            },
        ),
        "system:compact_boundary" => Some(match field("provider") {
            Some(provider) => format!("**System:** Context compacted ({provider})"),
            None => "**System:** Context compacted".to_string(),
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::format_transcript_full;

    #[test]
    fn format_transcript_full_renders_core_event_types() {
        let events = vec![
            (
                "run-1".to_string(),
                0,
                "user".to_string(),
                serde_json::json!({"content":"hello"}).to_string(),
            ),
            (
                "run-1".to_string(),
                1,
                "assistant".to_string(),
                serde_json::json!({"content":"hi there"}).to_string(),
            ),
            (
                "run-1".to_string(),
                2,
                "tool_result".to_string(),
                serde_json::json!({"toolResult":"done"}).to_string(),
            ),
        ];

        let rendered = format_transcript_full(&events);
        assert!(rendered.contains("**User:** hello"));
        assert!(rendered.contains("**Assistant:** hi there"));
        assert!(rendered.contains("**Tool Result (tool):**\ndone"));
    }

    #[test]
    fn format_transcript_full_labels_a_launch_prompt_without_claiming_a_speaker() {
        let task = "Fix the panic in the CLI logger";
        let events = vec![(
            "run-1".to_string(),
            0,
            super::LAUNCH_EVENT_TYPE.to_string(),
            serde_json::json!({ "content": task }).to_string(),
        )];

        let rendered = format_transcript_full(&events);
        assert!(
            rendered.contains(&format!("{}{task}", super::LAUNCH_LABEL)),
            "the task must survive a faithful rendering: {rendered}"
        );
    }
}
