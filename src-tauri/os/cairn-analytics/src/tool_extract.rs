use std::collections::HashMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use cairn_common::search_call::{parse_search_call, Place, Sought};
use cairn_db::models::Event;

use crate::tool_failure::ToolFailure;

// WHY: This projection must match stored transcript events during reconstruction.
#[allow(dead_code)]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ToolUseInfo {
    id: String,
    name: String,
    input: Value,
}

#[allow(dead_code)]
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TranscriptEvent {
    event_type: String,
    session_id: Option<String>,
    parent_tool_use_id: Option<String>,
    content: Option<String>,
    thinking: Option<String>,
    tool_name: Option<String>,
    tool_input: Option<Value>,
    tool_uses: Option<Vec<ToolUseInfo>>,
    tool_use_id: Option<String>,
    tool_result: Option<String>,
    is_error: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    thinking_ms: Option<i64>,
    raw: Option<Value>,
}

const MAX_TARGET_LEN: usize = 300;

#[derive(Debug, Clone, PartialEq)]
pub struct ToolInvocation {
    pub(crate) event_id: String,
    pub(crate) tool_use_id: String,
    pub(crate) run_id: String,
    pub(crate) ts: i64,
    pub(crate) verb: String,
    pub(crate) tool_name: String,
    pub(crate) target_scheme: String,
    pub(crate) target_kind: String,
    pub(crate) target_path: Option<String>,
    pub(crate) is_error: bool,
    pub(crate) result_ts: Option<i64>,
    pub(crate) failure: Option<ToolFailure>,
    pub(crate) call_repairs: Option<String>,
}

impl ToolInvocation {
    pub(crate) fn error_excerpt(&self) -> Option<&str> {
        self.failure
            .as_ref()
            .map(|failure| failure.excerpt.as_str())
    }

    pub(crate) fn error_shape(&self) -> Option<&str> {
        self.failure.as_ref().map(|failure| failure.shape.as_str())
    }

    pub(crate) fn id(&self) -> String {
        format!("{}:{}", self.event_id, self.tool_use_id)
    }
}

pub(crate) fn extract_run_invocations(events: &[Event]) -> Vec<ToolInvocation> {
    let mut results: HashMap<String, (ToolResultLink, i64)> = HashMap::new();
    for event in events {
        if event.event_type != "tool_result" {
            continue;
        }
        if let Some(link) = tool_result_link(&event.data) {
            results.insert(link.tool_use_id.clone(), (link, event.created_at));
        }
    }

    let mut out = Vec::new();
    for event in events {
        if event.event_type != "assistant" {
            continue;
        }
        for mut row in
            extract_event_invocations(&event.id, &event.run_id, event.created_at, &event.data)
        {
            if let Some((link, result_ts)) = results.get(&row.tool_use_id) {
                row.is_error = link.is_error;
                row.failure = link.failure.clone();
                row.result_ts = Some(*result_ts);
            }
            out.push(row);
        }
    }
    out
}

pub(crate) fn extract_event_invocations(
    event_id: &str,
    run_id: &str,
    created_at: i64,
    data: &str,
) -> Vec<ToolInvocation> {
    let Ok(parsed) = serde_json::from_str::<TranscriptEvent>(data) else {
        return Vec::new();
    };
    let Some(uses) = parsed.tool_uses else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for use_info in uses {
        let base = normalize_base(&use_info.name);
        let verb = verb_for(&base).to_string();
        let (scheme, kind, path) = classify(&base, &use_info.input);
        let call_repairs = call_repairs(&base, &use_info.input);
        out.push(ToolInvocation {
            event_id: event_id.to_string(),
            tool_use_id: use_info.id.clone(),
            run_id: run_id.to_string(),
            ts: created_at,
            verb,
            tool_name: base,
            target_scheme: scheme,
            target_kind: kind,
            target_path: path,
            is_error: false,
            result_ts: None,
            failure: None,
            call_repairs,
        });
    }
    out
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ToolResultLink {
    pub(crate) tool_use_id: String,
    pub(crate) is_error: bool,
    pub(crate) failure: Option<ToolFailure>,
}

pub(crate) fn tool_result_link(data: &str) -> Option<ToolResultLink> {
    let parsed = serde_json::from_str::<TranscriptEvent>(data).ok()?;
    let tool_use_id = parsed.tool_use_id?;
    let failure = parsed
        .is_error
        .then(|| ToolFailure::of(parsed.tool_result.as_deref().unwrap_or_default()));
    Some(ToolResultLink {
        tool_use_id,
        is_error: parsed.is_error,
        failure,
    })
}

fn call_repairs(base: &str, input: &Value) -> Option<String> {
    let codes: Vec<String> = cairn_common::call_shape::repairs(base, input)
        .iter()
        .map(ToString::to_string)
        .collect();
    (!codes.is_empty()).then(|| codes.join(","))
}

fn normalize_base(name: &str) -> String {
    name.rsplit("__")
        .next()
        .unwrap_or(name)
        .to_ascii_lowercase()
}

fn verb_for(base: &str) -> &'static str {
    match base {
        "read" | "grep" | "glob" | "webfetch" | "websearch" | "notebookread" => "read",
        "write" | "edit" | "multiedit" | "notebookedit" | "create" => "write",
        "run" | "bash" | "execute" | "killshell" | "kill_shell" => "run",
        "search" => "search",
        _ => "other",
    }
}

fn classify_search(input: &Value) -> (String, String, Option<String>) {
    let first = parse_search_call(input)
        .ok()
        .and_then(|items| items.into_iter().next()?.ok());
    let (place, engine) = match &first {
        None => ("none", "none"),
        Some(item) => (
            match item.place {
                Place::Here => "here",
                Place::Project => "project",
                Place::Workspace => "workspace",
                Place::Web => "web",
                Place::Address(_) => "address",
                Place::Files(_) => "files",
            },
            match item.sought {
                Sought::Words { .. } => "ranked",
                Sought::Pattern { .. } => "pattern",
                Sought::Structure { .. } => "structure",
                Sought::Names { .. } => "names",
            },
        ),
    };
    (place.to_string(), engine.to_string(), None)
}

fn classify(base: &str, input: &Value) -> (String, String, Option<String>) {
    if base == "search" {
        return classify_search(input);
    }
    match extract_target(base, input) {
        Some((raw, true)) => classify_shell(&raw),
        Some((raw, false)) => classify_uri(&raw),
        None => ("none".to_string(), "none".to_string(), None),
    }
}

fn extract_target(base: &str, input: &Value) -> Option<(String, bool)> {
    let input = &*cairn_common::call_shape::shaped(base, input);
    if matches!(
        base,
        "run" | "bash" | "execute" | "killshell" | "kill_shell"
    ) {
        if let Some(arr) = input.get("commands").and_then(Value::as_array) {
            if let Some(first) = arr.first() {
                if let Some(target) = str_field(first, "target") {
                    return Some((target, false));
                }
                if let Some(command) = str_field(first, "command") {
                    return Some((command, true));
                }
            }
        }
        if let Some(command) = str_field(input, "command") {
            return Some((command, true));
        }
        return None;
    }
    if let Some(arr) = input.get("changes").and_then(Value::as_array) {
        if let Some(target) = arr.first().and_then(|c| str_field(c, "target")) {
            return Some((target, false));
        }
    }
    if let Some(arr) = input.get("paths").and_then(Value::as_array) {
        if let Some(first) = arr.first().and_then(Value::as_str) {
            return Some((first.to_string(), false));
        }
    }
    if let Some(url) = str_field(input, "url") {
        return Some((url, false));
    }
    for key in ["file_path", "path", "notebook_path"] {
        if let Some(value) = str_field(input, key) {
            let normalized = if value.contains("://")
                || value.starts_with("file:")
                || value.starts_with("cairn:")
            {
                value
            } else {
                format!("file:{value}")
            };
            return Some((normalized, false));
        }
    }
    if let Some(value) = str_field(input, "target") {
        return Some((value, false));
    }
    None
}

fn str_field(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn classify_shell(command: &str) -> (String, String, Option<String>) {
    let program = command.split_whitespace().next().unwrap_or("");
    let base = program.rsplit('/').next().unwrap_or(program);
    let kind = if base.is_empty() {
        "other".to_string()
    } else {
        base.to_string()
    };
    ("shell".to_string(), kind, None)
}

fn classify_uri(raw: &str) -> (String, String, Option<String>) {
    let target = raw.trim();
    if let Some(rest) = target.strip_prefix("file:") {
        let path = rest.split('?').next().unwrap_or(rest);
        return ("file".to_string(), file_kind(path), Some(truncate(path)));
    }
    if target.starts_with("cairn:") {
        let path = target.split('?').next().unwrap_or(target);
        return ("cairn".to_string(), cairn_kind(path), Some(truncate(path)));
    }
    if target.starts_with("http://") || target.starts_with("https://") {
        return ("http".to_string(), host_of(target), Some(truncate(target)));
    }
    (
        "other".to_string(),
        "other".to_string(),
        Some(truncate(target)),
    )
}

fn file_kind(path: &str) -> String {
    if path.is_empty() || path.ends_with('/') {
        return "dir".to_string();
    }
    let last = path.rsplit('/').next().unwrap_or(path);
    match last.rsplit_once('.') {
        Some((stem, ext))
            if !stem.is_empty()
                && !ext.is_empty()
                && ext.len() <= 8
                && ext.chars().all(|c| c.is_ascii_alphanumeric()) =>
        {
            ext.to_ascii_lowercase()
        }
        _ => "dir".to_string(),
    }
}

fn cairn_kind(path: &str) -> String {
    let body = path
        .trim_start_matches("cairn://")
        .trim_start_matches("cairn:");
    let lower = body.to_ascii_lowercase();
    let segments: Vec<&str> = lower.split('/').filter(|s| !s.is_empty()).collect();
    const KEYWORDS: &[&str] = &[
        "symbols",
        "chat",
        "diff",
        "changed",
        "messages",
        "todos",
        "tasks",
        "questions",
        "terminal",
        "skills",
        "recipes",
        "workflows",
        "executions",
        "create-pr",
        "plan",
        "issues",
        // WHY: Match dev before db so cairn://dev/db is grouped with other dev targets.
        "dev",
        "db",
        "bug",
        "help",
        "mcp",
        "branch",
        "kind",
    ];
    for keyword in KEYWORDS {
        if segments.iter().any(|s| s == keyword) {
            return (*keyword).to_string();
        }
    }
    if segments.first() == Some(&"p") {
        return match segments.len() {
            0..=2 => "project".to_string(),
            3 => "issue".to_string(),
            _ => "node".to_string(),
        };
    }
    if body.starts_with('~') {
        return "node".to_string();
    }
    "resource".to_string()
}

fn host_of(url: &str) -> String {
    url.split("://")
        .nth(1)
        .and_then(|rest| rest.split('/').next())
        .filter(|h| !h.is_empty())
        .unwrap_or("other")
        .to_ascii_lowercase()
}

fn truncate(s: &str) -> String {
    if s.len() <= MAX_TARGET_LEN {
        s.to_string()
    } else {
        let mut end = MAX_TARGET_LEN;
        while end > 0 && !s.is_char_boundary(end) {
            end -= 1;
        }
        s[..end].to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event(id: &str, event_type: &str, data: Value) -> Event {
        Event {
            id: id.to_string(),
            run_id: "run-1".to_string(),
            session_id: None,
            sequence: 0,
            timestamp: 0,
            event_type: event_type.to_string(),
            data: data.to_string(),
            parent_tool_use_id: None,
            created_at: 100,
            input_tokens: None,
            cache_read_tokens: None,
            cache_create_tokens: None,
            output_tokens: None,
            turn_id: None,
            thinking_tokens: None,
            cost_usd: None,
            storage_mode: None,
            content_commit: None,
            content_change_id: None,
            content_render_sha: None,
            data_blob: None,
            codec: None,
            read_segments: None,
        }
    }

    fn assistant_with_tool(id: &str, name: &str, input: Value) -> Event {
        event(
            id,
            "assistant",
            json!({
                "eventType": "assistant",
                "isError": false,
                "toolUses": [{ "id": id, "name": name, "input": input }],
            }),
        )
    }

    #[test]
    fn classifies_cairn_read_paths() {
        let ev = assistant_with_tool(
            "t1",
            "mcp__cairn__read",
            json!({ "paths": ["file:src/lib.rs?offset=10", "file:other.ts"] }),
        );
        let rows = extract_run_invocations(&[ev]);
        assert_eq!(rows.len(), 1);
        let r = &rows[0];
        assert_eq!(r.tool_name, "read");
        assert_eq!(r.target_kind, "rs");
        assert_eq!(r.target_path.as_deref(), Some("src/lib.rs"));
    }

    #[test]
    fn classifies_cairn_write_change_target() {
        let ev = assistant_with_tool(
            "t2",
            "write",
            json!({ "changes": [{ "target": "cairn://p/CAIRN/1821", "mode": "append" }] }),
        );
        let rows = extract_run_invocations(&[ev]);
        let r = &rows[0];
        assert_eq!(r.verb, "write");
        assert_eq!(r.target_scheme, "cairn");
        assert_eq!(r.target_kind, "issue");
    }

    #[test]
    fn classifies_shell_run_command() {
        let ev = assistant_with_tool(
            "t3",
            "run",
            json!({ "commands": [{ "command": "cargo test -p cairn-core" }] }),
        );
        let r = &extract_run_invocations(&[ev])[0];
        assert_eq!(r.target_path, None);
    }

    #[test]
    fn classifies_run_skill_target() {
        let ev = assistant_with_tool(
            "t4",
            "run",
            json!({ "commands": [{ "target": "cairn://skills/ui/scripts/x" }] }),
        );
        let r = &extract_run_invocations(&[ev])[0];
        assert_eq!(r.target_scheme, "cairn");
        assert_eq!(r.target_kind, "skills");
    }

    #[test]
    fn classifies_native_read_file_path_and_http() {
        let read = assistant_with_tool("t5", "Read", json!({ "file_path": "/abs/path/main.py" }));
        let r = &extract_run_invocations(&[read])[0];
        assert_eq!(r.verb, "read");
        assert_eq!(r.target_scheme, "file");
        assert_eq!(r.target_kind, "py");

        let web = assistant_with_tool(
            "t6",
            "WebFetch",
            json!({ "url": "https://example.com/spec/page" }),
        );
        let w = &extract_run_invocations(&[web])[0];
        assert_eq!(w.target_scheme, "http");
        assert_eq!(w.target_kind, "example.com");
    }

    #[test]
    fn a_search_is_its_own_verb_by_place_and_engine() {
        let shape = |input: Value| {
            let call = assistant_with_tool("t7", "mcp__cairn__search", input);
            let row = extract_run_invocations(&[call]).remove(0);
            assert_eq!((row.verb.as_str(), row.target_path), ("search", None));
            (row.target_scheme, row.target_kind)
        };
        let pair = |place: &str, engine: &str| (place.to_string(), engine.to_string());
        assert_eq!(
            shape(json!({"items": [{"query": "merge queue"}, {"glob": "*.rs"}]})),
            pair("project", "ranked")
        );
        assert_eq!(
            shape(json!({"items": [{"pattern": "fn main", "path": "src"}]})),
            pair("files", "pattern")
        );
        assert_eq!(shape(json!({"items": []})), pair("none", "none"));
    }

    #[test]
    fn unmatched_tool_use_has_no_result_timestamp() {
        let assistant = assistant_with_tool("u-missing", "read", json!({ "paths": ["file:x.rs"] }));
        let rows = extract_run_invocations(&[assistant]);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].result_ts, None);
    }

    #[test]
    fn cairn_kind_variants() {
        assert_eq!(cairn_kind("cairn://p/CAIRN/1821/1/builder/chat"), "chat");
        assert_eq!(cairn_kind("cairn://p/CAIRN"), "project");
    }

    #[test]
    fn file_kind_handles_dirs_and_dotfiles() {
        assert_eq!(file_kind("src"), "dir");
        assert_eq!(file_kind(".gitignore"), "dir");
    }
}
