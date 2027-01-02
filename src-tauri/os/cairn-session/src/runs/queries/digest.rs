use super::{history_error, run_query_db};
use crate::agent_process::stream::TranscriptEvent as StoredTranscriptEvent;
use cairn_db::error::CairnError;
use cairn_db::storage::events::history::HistoryReader;
use cairn_db::storage::LocalDb;
use cairn_models::continuation::tool_call_summary;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LastEventDigest {
    #[serde(rename = "type")]
    pub(super) kind: String,
    pub(super) content: String,
    pub(super) tool_name: Option<String>,
    pub(super) is_pending: bool,
}

pub fn last_event_for_session(
    db: Arc<LocalDb>,
    session_id: &str,
) -> Result<Option<LastEventDigest>, CairnError> {
    let session_id = session_id.to_string();
    run_query_db(async move { load_last_event_for_session(&db, &session_id).await })
}

pub(super) async fn load_last_event_for_session(
    db: &LocalDb,
    session_id: &str,
) -> Result<Option<LastEventDigest>, CairnError> {
    let events = HistoryReader::new(db)
        .session_tail(session_id, 64)
        .await
        .map_err(history_error)?
        .into_events();

    if events.is_empty() {
        return Ok(None);
    }

    let parsed_events: Vec<StoredTranscriptEvent> = events
        .iter()
        .filter_map(|event| serde_json::from_str::<StoredTranscriptEvent>(&event.data).ok())
        .collect();

    if parsed_events.is_empty() {
        return Ok(None);
    }

    let completed_tool_ids: HashSet<String> = parsed_events
        .iter()
        .filter(|event| event.event_type == "tool_result")
        .filter_map(|event| event.tool_use_id.clone())
        .collect();

    for event in parsed_events.iter().rev() {
        if event.event_type == "assistant" || event.event_type == "assistant:streaming" {
            if let Some(tool_uses) = event.tool_uses.as_ref() {
                for tool in tool_uses.iter().rev() {
                    if !completed_tool_ids.contains(&tool.id) {
                        return Ok(Some(LastEventDigest {
                            kind: "tool".to_string(),
                            content: truncate_digest(
                                tool_call_summary(&tool.name, &tool.input),
                                200,
                            ),
                            tool_name: Some(tool.name.clone()),
                            is_pending: true,
                        }));
                    }
                }
            }

            if let Some(thinking) = event.thinking.as_deref().filter(|value| !value.is_empty()) {
                return Ok(Some(LastEventDigest {
                    kind: "thinking".to_string(),
                    content: truncate_digest(thinking, 200),
                    tool_name: None,
                    is_pending: true,
                }));
            }

            if let Some(content) = event.content.as_deref().filter(|value| !value.is_empty()) {
                return Ok(Some(LastEventDigest {
                    kind: "message".to_string(),
                    content: truncate_digest(content, 200),
                    tool_name: None,
                    is_pending: false,
                }));
            }
        }
    }

    Ok(Some(LastEventDigest {
        kind: "thinking".to_string(),
        content: String::new(),
        tool_name: None,
        is_pending: true,
    }))
}

fn truncate_digest(text: impl AsRef<str>, len: usize) -> String {
    let text = text.as_ref();
    if text.chars().count() <= len {
        return text.to_string();
    }
    text.chars().take(len).collect::<String>() + "…"
}
