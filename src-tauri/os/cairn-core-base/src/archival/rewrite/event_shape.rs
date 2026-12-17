use super::*;

pub(super) fn build_tool_map(events: &[Event]) -> HashMap<String, (String, Value)> {
    let mut map = HashMap::new();
    for event in events {
        if event.event_type != "assistant" {
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(&event.data) else {
            continue;
        };
        let Some(tool_uses) = value.get("toolUses").and_then(|v| v.as_array()) else {
            continue;
        };
        for tool in tool_uses {
            let id = tool.get("id").and_then(|v| v.as_str());
            let name = tool.get("name").and_then(|v| v.as_str());
            if let (Some(id), Some(name)) = (id, name) {
                let input = tool.get("input").cloned().unwrap_or(Value::Null);
                map.insert(id.to_string(), (name.to_string(), input));
            }
        }
    }
    map
}

pub(super) fn normalize_tool_name(name: &str) -> &str {
    let Some(rest) = name.strip_prefix("mcp__") else {
        return name;
    };
    let after_underscores = rest.rsplit("__").next().unwrap_or(rest);
    after_underscores
        .rsplit('.')
        .next()
        .unwrap_or(after_underscores)
}

pub(super) fn event_tool_use_id(data: &str) -> Option<String> {
    let value: Value = serde_json::from_str(data).ok()?;
    value
        .get("toolUseId")
        .or_else(|| value.get("tool_use_id"))
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

pub(super) fn tool_result_text(data: &str) -> Option<String> {
    let value: Value = serde_json::from_str(data).ok()?;
    value
        .get("toolResult")
        .and_then(|v| v.as_str())
        .map(str::to_string)
}

pub(super) fn read_paths(input: &Value) -> Option<Vec<String>> {
    input
        .get("paths")?
        .as_array()?
        .iter()
        .map(|v| v.as_str().map(str::to_string))
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ChangeReport {
    pub(super) sha: String,
    pub(super) applied: HashSet<usize>,
}

pub(super) fn parse_change_report(tool_result: &str) -> Option<ChangeReport> {
    let value: Value = serde_json::Deserializer::from_str(tool_result)
        .into_iter::<Value>()
        .next()?
        .ok()?;
    let sha = value.get("commit")?.get("sha")?.as_str()?.to_string();
    let applied = value
        .get("applied")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get("index")?.as_u64())
                .filter_map(|index| usize::try_from(index).ok())
                .collect()
        })
        .unwrap_or_default();
    Some(ChangeReport { sha, applied })
}

pub(super) use crate::git::commit_report::run_commit_sha;

pub(super) fn read_stub(data: &str, paths: &[String]) -> String {
    let mut map = serde_json::from_str::<Value>(data)
        .ok()
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    map.insert("toolInput".to_string(), json!({ "paths": paths }));
    map.insert("toolResult".to_string(), Value::Null);
    // WHY: Claude also records the rendered read under `raw.tool_use_result`;
    // drop it with `toolResult` or the read survives in the stub.
    if let Some(Value::Object(raw)) = map.get_mut("raw") {
        raw.remove("tool_use_result");
    }
    Value::Object(map).to_string()
}

pub(super) fn hybrid_stub(data: &str, paths: &[String], indices: &[usize]) -> String {
    let mut map = serde_json::from_str::<Value>(data)
        .ok()
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    map.insert("toolInput".to_string(), json!({ "paths": paths }));
    map.insert("toolResult".to_string(), Value::Null);
    // WHY: Decode keys on `content_render_sha`, not this marker, which only
    // labels rows.
    map.insert("archived".to_string(), json!("hybrid_read"));
    map.insert("sections".to_string(), json!(indices));
    if let Some(Value::Object(raw)) = map.get_mut("raw") {
        raw.remove("tool_use_result");
    }
    Value::Object(map).to_string()
}

pub(super) fn zstd_stub(event: &Event, tool_name: Option<&str>) -> String {
    let mut map = serde_json::Map::new();
    map.insert("eventType".to_string(), json!(event.event_type));
    if let Some(name) = tool_name {
        map.insert("toolName".to_string(), json!(name));
    }
    if let Ok(Value::Object(original)) = serde_json::from_str::<Value>(&event.data) {
        if let Some(id) = original.get("toolUseId") {
            map.insert("toolUseId".to_string(), id.clone());
        }
    }
    map.insert("archived".to_string(), json!("zstd"));
    Value::Object(map).to_string()
}

pub(super) fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
