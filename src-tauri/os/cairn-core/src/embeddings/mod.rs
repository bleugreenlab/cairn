//! Embedding storage, vibe coloring, and the async embed worker.
//!
//! Embeddings are produced by the models facet's `embed` verb, through the
//! one door every consumer shares ([`embedder`]): Cairn's cloud gateway
//! (Cohere Embed v4) today. Assistant event text is embedded at store time by
//! an async worker, used to assign a vibe color (persisted in `event_vibes`),
//! then discarded. Corpus resources (issues, skills, artifacts)
//! persist their vectors in `resource_embeddings` for in-engine recall.
//! Colouring needs axes learned in the active model's space: Cohere v4's ship
//! bundled, and any other model's are learned from history by
//! [`vibe_recompute`].

pub mod embedder;
pub mod position;
pub mod queries;
pub mod resource_text;
pub mod resources;
pub mod space;
pub mod status;
pub mod turn_index;
pub mod turns;
pub mod vector;
pub mod vibe_axes;
pub mod vibe_recompute;
pub mod vibes;
pub(crate) mod worker;

#[cfg(feature = "internal-api")]
pub use embedder::gateway_embedder;
pub use embedder::{
    Corpus, Embed, EmbedFailure, EmbedGate, EmbedHealth, EmbedSpace, Embedded, Lane, Purpose,
    VectorKey,
};
pub use position::{PositionConfig, PositionKind, PositionMeta};
pub(crate) use resource_text::artifact_embed_text;
pub use space::{Reconciled, ResourceProgress, SpaceKeeper, SpaceState, Trigger};
pub use vibe_recompute::VibeAxesProgress;
pub use vibes::{AxisSet, VibeState};
pub use worker::{spawn_embed_worker, EmbedJob};

/// The most any one text sends, in bytes, whatever its kind: a turn, an event,
/// a resource, a tenet, a query.
///
/// Generous enough to carry a substantial exchange, bounded so one runaway
/// text (an artifact can run to 130,000 characters) cannot dominate a
/// request. [`embedder::FacetEmbedder`] applies it to every text it is given.
pub const EMBED_TEXT_BUDGET: usize = 16_000;

/// Truncate to at most `max_bytes`, never splitting a character.
pub(crate) fn truncate_chars(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let end = text
        .char_indices()
        .map(|(index, _)| index)
        .take_while(|index| *index <= max_bytes)
        .last()
        .unwrap_or(0);
    &text[..end]
}

/// Extract embeddable text from a TranscriptEvent JSON string.
/// Combines content and thinking fields, separated by newline.
pub fn extract_embeddable_text(data_json: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(data_json).ok()?;
    let content = value.get("content").and_then(|v| v.as_str()).unwrap_or("");
    let thinking = value.get("thinking").and_then(|v| v.as_str()).unwrap_or("");

    match (content.is_empty(), thinking.is_empty()) {
        (false, false) => Some(format!("{}\n{}", content, thinking)),
        (false, true) => Some(content.to_string()),
        (true, false) => Some(thinking.to_string()),
        (true, true) => None,
    }
}

/// Extract the structural change signal from a TranscriptEvent JSON string:
/// the `commit_msg` plus each touched `target` (paths/URIs only — never file
/// contents) across every `write` tool-use in the event. Returns `None` when
/// the event has no `write` tool-use or yields no signal text.
pub(crate) fn extract_change_signal_text(data_json: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(data_json).ok()?;
    let tool_uses = value.get("toolUses").and_then(|t| t.as_array())?;

    let mut parts: Vec<String> = Vec::new();
    for tool in tool_uses {
        let is_write = tool
            .get("name")
            .and_then(|n| n.as_str())
            .is_some_and(crate::mcp::handlers::write::is_change_tool_name);
        if !is_write {
            continue;
        }
        let Some(input) = tool.get("input") else {
            continue;
        };
        // The tool input may be a JSON object or a JSON-encoded string.
        let input_obj = if input.is_string() {
            match serde_json::from_str::<serde_json::Value>(input.as_str().unwrap_or("")) {
                Ok(v) => v,
                Err(_) => continue,
            }
        } else {
            input.clone()
        };

        if let Some(msg) = input_obj.get("commit_msg").and_then(|m| m.as_str()) {
            let msg = msg.trim();
            // "^" amends the previous commit and carries no new signal.
            if !msg.is_empty() && msg != "^" {
                parts.push(msg.to_string());
            }
        }
        if let Some(changes) = input_obj.get("changes").and_then(|c| c.as_array()) {
            for change in changes {
                if let Some(target) = change.get("target").and_then(|t| t.as_str()) {
                    if !target.is_empty() {
                        parts.push(target.to_string());
                    }
                }
            }
        }
    }

    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_change_signal_pulls_commit_msg_and_targets() {
        let json = r#"{
            "toolUses": [
                {
                    "name": "mcp__cairn__write",
                    "input": {
                        "commit_msg": "Add validation",
                        "changes": [
                            {"target": "file:src/lib.rs", "mode": "patch"},
                            {"target": "file:src/main.rs", "mode": "create"}
                        ]
                    }
                }
            ]
        }"#;
        assert_eq!(
            extract_change_signal_text(json),
            Some("Add validation\nfile:src/lib.rs\nfile:src/main.rs".to_string())
        );
    }

    #[test]
    fn extract_change_signal_handles_stringified_input() {
        let json = r#"{
            "toolUses": [
                {
                    "name": "change",
                    "input": "{\"commit_msg\":\"Fix bug\",\"changes\":[{\"target\":\"file:a.rs\"}]}"
                }
            ]
        }"#;
        assert_eq!(
            extract_change_signal_text(json),
            Some("Fix bug\nfile:a.rs".to_string())
        );
    }

    #[test]
    fn extract_change_signal_skips_amend_commit_msg() {
        let json = r#"{
            "toolUses": [
                {"name": "mcp__cairn__write", "input": {"commit_msg": "^", "changes": [{"target": "file:x.rs"}]}}
            ]
        }"#;
        assert_eq!(
            extract_change_signal_text(json),
            Some("file:x.rs".to_string())
        );
    }

    #[test]
    fn extract_change_signal_none_for_invalid_json() {
        assert_eq!(extract_change_signal_text("not json"), None);
    }

    #[test]
    fn extract_thinking_only() {
        let json = r#"{"content": "", "thinking": "Let me consider..."}"#;
        assert_eq!(
            extract_embeddable_text(json),
            Some("Let me consider...".to_string())
        );
    }

    #[test]
    fn extract_both_content_and_thinking() {
        let json = r#"{"content": "The answer is 42", "thinking": "I need to calculate"}"#;
        assert_eq!(
            extract_embeddable_text(json),
            Some("The answer is 42\nI need to calculate".to_string())
        );
    }

    #[test]
    fn extract_returns_none_for_invalid_json() {
        assert_eq!(extract_embeddable_text("not json"), None);
    }
}
