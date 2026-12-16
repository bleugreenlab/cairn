//! The receipt owns the binding; an assistant event projects it onto the exact
//! provider invocation. Either the receipt or the event can arrive first.

use crate::storage::{DbResult, RowExt, TrackedConnection};
use serde_json::Value;

/// Return a replacement event body only if a run tool in this assistant event
/// has a corresponding durable binding in the same run and turn.
pub async fn project(
    conn: &TrackedConnection,
    run_id: &str,
    turn_id: &str,
    data: &str,
) -> DbResult<Option<String>> {
    let Ok(mut body) = serde_json::from_str::<Value>(data) else {
        return Ok(None);
    };
    let Some(tools) = body.get_mut("toolUses").and_then(Value::as_array_mut) else {
        return Ok(None);
    };
    let mut changed = false;
    for tool in tools.iter_mut().filter_map(Value::as_object_mut) {
        let Some(name) = tool.get("name").and_then(Value::as_str) else {
            continue;
        };
        if name != "run" && !name.ends_with("__run") {
            continue;
        }
        let Some(id) = tool
            .get("id")
            .or_else(|| tool.get("toolUseId"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        let mut rows = conn
            .query(
                "SELECT output_uris_json FROM run_batch_requests
                 WHERE run_id = ?1 AND turn_id = ?2 AND tool_use_id = ?3
                   AND output_uris_json IS NOT NULL",
                (run_id, turn_id, id),
            )
            .await?;
        if let Some(row) = rows.next().await? {
            if let Ok(uris @ Value::Object(_)) = serde_json::from_str::<Value>(&row.text(0)?) {
                if tool.get("outputUris") != Some(&uris) {
                    tool.insert("outputUris".to_owned(), uris);
                    changed = true;
                }
            }
        }
    }
    Ok(changed.then(|| body.to_string()))
}
