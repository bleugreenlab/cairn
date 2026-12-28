pub mod embedder;
pub mod position;
pub mod queries;
mod resource_text;
pub mod resources;
pub mod space;
pub mod status;
mod turn_code;
pub mod turn_index;
pub mod turns;
pub mod vector;
pub mod vibe_axes;
pub mod vibe_recompute;
pub mod vibes;
pub mod visibility;
pub mod worker;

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

pub const EMBED_TEXT_BUDGET: usize = 16_000;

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

pub fn extract_change_signal_text(data_json: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(data_json).ok()?;
    let tool_uses = value.get("toolUses").and_then(|t| t.as_array())?;

    let mut parts: Vec<String> = Vec::new();
    for tool in tool_uses {
        let is_write = tool
            .get("name")
            .and_then(|n| n.as_str())
            .is_some_and(cairn_common::call_shape::is_change_tool_name);
        if !is_write {
            continue;
        }
        let Some(input) = tool.get("input") else {
            continue;
        };
        let input_obj = if input.is_string() {
            match serde_json::from_str::<serde_json::Value>(input.as_str().unwrap_or("")) {
                Ok(v) => v,
                Err(_) => continue,
            }
        } else {
            input.clone()
        };
        let input_obj = cairn_common::call_shape::shaped("write", &input_obj);

        if let Some(msg) = input_obj.get("commit_msg").and_then(|m| m.as_str()) {
            let msg = msg.trim();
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

#[cfg(test)]
ctor::declarative::ctor! {
    #[ctor(unsafe)]
    fn seal_test_process() {
        cairn_common::test_seal::seal_process();
        cairn_checkenv::install_test_identity();
    }
}
