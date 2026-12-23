use cairn_db::storage::{DbResult, TrackedConnection};
use cairn_db::turso::params;
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileAction {
    Read,
    Edit,
    Create,
    Delete,
}

impl FileAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Edit => "edit",
            Self::Create => "create",
            Self::Delete => "delete",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileTouch {
    pub tool_use_id: String,
    pub path: String,
    pub action: FileAction,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventBatch {
    pub verb: &'static str,
    pub paths: Vec<String>,
}

// WHY: mirrors `cairn_analytics` `tool_extract::MAX_TARGET_LEN`, which is private there.
const MAX_PATH_LEN: usize = 300;

fn tool_uses_from_event_data(data: &str) -> Option<Value> {
    let parsed = serde_json::from_str::<Value>(data).ok()?;
    parsed.get("toolUses")?.as_array()?;
    Some(parsed)
}

pub fn touches_from_event_data(data: &str) -> Vec<FileTouch> {
    let Some(parsed) = tool_uses_from_event_data(data) else {
        return Vec::new();
    };
    let uses = parsed
        .get("toolUses")
        .and_then(Value::as_array)
        .expect("validated above");
    let mut out = Vec::new();
    for use_info in uses {
        let Some(tool_use_id) = str_field(use_info, "id") else {
            continue;
        };
        let Some(name) = str_field(use_info, "name") else {
            continue;
        };
        let Some(input) = use_info.get("input") else {
            continue;
        };
        for (path, action) in touches_from_tool_input(&normalize_base(&name), input) {
            let touch = FileTouch {
                tool_use_id: tool_use_id.clone(),
                path,
                action,
            };
            if !out.contains(&touch) {
                out.push(touch);
            }
        }
    }
    out
}

pub fn batch_from_event_data(data: &str) -> Option<EventBatch> {
    let parsed = tool_uses_from_event_data(data)?;
    let uses = parsed
        .get("toolUses")
        .and_then(Value::as_array)
        .expect("validated above");
    let mut verb = None;
    let mut paths = Vec::new();
    for use_info in uses {
        let Some(name) = str_field(use_info, "name") else {
            continue;
        };
        let base = normalize_base(&name);
        let recognized = match base.as_str() {
            "read" | "grep" | "glob" | "notebookread" => "read",
            "write" | "edit" | "multiedit" | "notebookedit" => "write",
            "run" | "bash" => "run",
            _ => continue,
        };
        verb = Some(recognized);
        if let Some(input) = use_info.get("input") {
            for (path, _) in touches_from_tool_input(&base, input) {
                if !paths.contains(&path) {
                    paths.push(path);
                }
            }
        }
    }
    verb.map(|verb| EventBatch { verb, paths })
}

// WHY: mirrors `cairn_analytics::tool_extract`'s normalization so both read the
// same names.
fn normalize_base(name: &str) -> String {
    name.rsplit("__")
        .next()
        .unwrap_or(name)
        .to_ascii_lowercase()
}

fn touches_from_tool_input(base: &str, input: &Value) -> Vec<(String, FileAction)> {
    let input = &*cairn_common::call_shape::shaped(base, input);
    let mut out = Vec::new();
    match base {
        "write" => {
            let Some(changes) = input.get("changes").and_then(Value::as_array) else {
                return out;
            };
            for change in changes {
                let mode = str_field(change, "mode").unwrap_or_default();
                if mode == "unified_patch" {
                    let patch = change
                        .get("payload")
                        .and_then(|payload| payload.get("patch"))
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    out.extend(patch_envelope_touches(patch));
                    continue;
                }
                let Some(target) = str_field(change, "target") else {
                    continue;
                };
                let Some(path) = file_target_path(&target) else {
                    continue;
                };
                out.push((path, write_mode_action(&mode)));
            }
        }
        "read" => {
            if let Some(paths) = input.get("paths").and_then(Value::as_array) {
                for entry in paths {
                    let Some(path) = entry.as_str().and_then(file_target_path) else {
                        continue;
                    };
                    out.push((path, FileAction::Read));
                }
            }
        }
        // WHY: `Write` overwrites as readily as it creates, so only an explicit
        // `create` mode above may claim creation.
        "edit" | "multiedit" | "notebookedit" => {
            out.extend(native_path(input).map(|path| (path, FileAction::Edit)));
        }
        "grep" | "glob" | "notebookread" => {
            out.extend(native_path(input).map(|path| (path, FileAction::Read)));
        }
        _ => {}
    }
    out.into_iter()
        .filter(|(path, _)| !path.is_empty())
        .map(|(path, action)| (truncate(&path), action))
        .collect()
}

fn write_mode_action(mode: &str) -> FileAction {
    match mode {
        "create" => FileAction::Create,
        "delete" => FileAction::Delete,
        _ => FileAction::Edit,
    }
}

fn patch_envelope_touches(patch: &str) -> Vec<(String, FileAction)> {
    let mut out = Vec::new();
    for line in patch.lines() {
        let Some(rest) = line.strip_prefix("*** ") else {
            continue;
        };
        let touch = rest
            .strip_prefix("Add File: ")
            .map(|path| (path, FileAction::Create))
            .or_else(|| {
                rest.strip_prefix("Update File: ")
                    .map(|path| (path, FileAction::Edit))
            })
            .or_else(|| {
                rest.strip_prefix("Delete File: ")
                    .map(|path| (path, FileAction::Delete))
            });
        if let Some((path, action)) = touch {
            let path = path.trim();
            if !path.is_empty() {
                out.push((path.to_string(), action));
            }
        }
    }
    out
}

fn file_target_path(target: &str) -> Option<String> {
    let rest = target.trim().strip_prefix("file:")?;
    let path = rest.split('?').next().unwrap_or(rest).trim();
    (!path.is_empty()).then(|| path.to_string())
}

fn native_path(input: &Value) -> Option<String> {
    ["file_path", "notebook_path", "path"]
        .into_iter()
        .find_map(|key| str_field(input, key))
}

fn str_field(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn truncate(s: &str) -> String {
    if s.len() <= MAX_PATH_LEN {
        return s.to_string();
    }
    let mut end = MAX_PATH_LEN;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_string()
}

pub async fn record_presence_conn(
    conn: &TrackedConnection,
    run_id: &str,
    batch: &EventBatch,
    ts_ms: i64,
) -> DbResult<()> {
    let file_paths = serde_json::to_string(&batch.paths).unwrap_or_else(|_| "[]".to_string());
    conn.execute(
        "INSERT INTO job_presence
             (job_id, project_id, issue_number, role, agent_config_id, verb, file_paths, ts_ms)
         SELECT r.job_id, COALESCE(r.project_id, j.project_id), i.number,
                COALESCE(j.node_name, j.uri_segment), j.agent_config_id, ?1, ?2, ?3
         FROM runs r
         LEFT JOIN jobs j ON j.id = r.job_id
         LEFT JOIN issues i ON i.id = j.issue_id
         WHERE r.id = ?4 AND r.job_id IS NOT NULL
         LIMIT 1
         ON CONFLICT(job_id) DO UPDATE SET
             project_id = excluded.project_id,
             issue_number = excluded.issue_number,
             role = excluded.role,
             agent_config_id = excluded.agent_config_id,
             verb = excluded.verb,
             file_paths = CASE WHEN excluded.file_paths = '[]'
                               THEN job_presence.file_paths ELSE excluded.file_paths END,
             ts_ms = excluded.ts_ms
         WHERE excluded.ts_ms >= job_presence.ts_ms",
        params![batch.verb, file_paths, ts_ms, run_id],
    )
    .await?;
    Ok(())
}

pub async fn record_touches_conn(
    conn: &TrackedConnection,
    event_id: &str,
    run_id: &str,
    created_at: i64,
    touches: &[FileTouch],
) -> DbResult<()> {
    for (ordinal, touch) in touches.iter().enumerate() {
        conn.execute(
            "INSERT OR REPLACE INTO job_file_activity
                 (id, job_id, file_path, action, created_at)
             SELECT ?1, COALESCE(r.job_id, j.id), ?2, ?3, ?4
             FROM runs r LEFT JOIN jobs j ON j.id = r.job_id
             WHERE r.id = ?5 AND COALESCE(r.job_id, j.id) IS NOT NULL
             LIMIT 1",
            params![
                format!("{event_id}:{}:{ordinal}", touch.tool_use_id),
                touch.path.as_str(),
                touch.action.as_str(),
                created_at,
                run_id
            ],
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn assistant_data(name: &str, input: Value) -> String {
        json!({
            "eventType": "assistant",
            "isError": false,
            "toolUses": [{ "id": "toolu_1", "name": name, "input": input }],
        })
        .to_string()
    }

    fn paths(touches: &[FileTouch]) -> Vec<(&str, &str)> {
        touches
            .iter()
            .map(|touch| (touch.path.as_str(), touch.action.as_str()))
            .collect()
    }

    #[test]
    fn batch_uses_last_verb_and_union_of_paths() {
        let data = json!({
            "toolUses": [
                { "id": "one", "name": "read", "input": { "paths": ["file:a.rs", "file:b.rs"] } },
                { "id": "two", "name": "write", "input": { "changes": [
                    { "target": "file:b.rs", "mode": "patch" },
                    { "target": "file:c.rs", "mode": "patch" }
                ] } }
            ]
        })
        .to_string();
        assert_eq!(
            batch_from_event_data(&data),
            Some(EventBatch {
                verb: "write",
                paths: vec!["a.rs".into(), "b.rs".into(), "c.rs".into()],
            })
        );
    }

    #[test]
    fn run_batch_has_no_paths_and_unknown_batch_is_absent() {
        let run = assistant_data("run", json!({ "commands": [{ "command": "cargo test" }] }));
        assert_eq!(
            batch_from_event_data(&run),
            Some(EventBatch {
                verb: "run",
                paths: vec![]
            })
        );
        let unknown = assistant_data("answer", json!({}));
        assert_eq!(batch_from_event_data(&unknown), None);
    }

    #[test]
    fn write_changes_carry_their_mode_as_the_action() {
        let data = assistant_data(
            "mcp__cairn__write",
            json!({
                "changes": [
                    { "target": "file:src/lib.rs", "mode": "patch" },
                    { "target": "file:src/new.rs", "mode": "create" },
                    { "target": "file:src/gone.rs", "mode": "delete" },
                ]
            }),
        );

        assert_eq!(
            paths(&touches_from_event_data(&data)),
            vec![
                ("src/lib.rs", "edit"),
                ("src/new.rs", "create"),
                ("src/gone.rs", "delete"),
            ]
        );
    }

    #[test]
    fn write_ignores_resource_targets_and_the_bare_worktree_root() {
        let data = assistant_data(
            "write",
            json!({
                "changes": [
                    { "target": "cairn://p/CAIRN/4226", "mode": "append" },
                    { "target": "cairn:~/todos", "mode": "replace" },
                    { "target": "file:", "mode": "patch" },
                ]
            }),
        );

        assert!(touches_from_event_data(&data).is_empty());
    }

    #[test]
    fn unified_patch_names_every_file_inside_its_envelope() {
        let patch = "*** Begin Patch\n\
            *** Update File: src/lib.rs\n\
            @@ -1,1 +1,1 @@\n\
            -old()\n\
            +new()\n\
            *** Add File: src/new.rs\n\
            +pub fn new() {}\n\
            *** Delete File: src/old.rs\n\
            *** End Patch\n";
        let data = assistant_data(
            "write",
            json!({
                "changes": [{
                    "target": "file:",
                    "mode": "unified_patch",
                    "payload": { "patch": patch },
                }]
            }),
        );

        assert_eq!(
            paths(&touches_from_event_data(&data)),
            vec![
                ("src/lib.rs", "edit"),
                ("src/new.rs", "create"),
                ("src/old.rs", "delete"),
            ]
        );
    }

    #[test]
    fn read_paths_are_labeled_reads_with_query_scoping_stripped() {
        let data = assistant_data(
            "mcp__cairn__read",
            json!({
                "paths": [
                    "file:src/lib.rs?offset=10&limit=20",
                    "file:src/other.ts",
                    "cairn://p/CAIRN/4226",
                ]
            }),
        );

        assert_eq!(
            paths(&touches_from_event_data(&data)),
            vec![("src/lib.rs", "read"), ("src/other.ts", "read")]
        );
    }

    #[test]
    fn native_file_tools_carry_a_bare_path() {
        let edit = assistant_data(
            "Edit",
            json!({ "file_path": "/abs/path/main.py", "old_string": "a", "new_string": "b" }),
        );
        assert_eq!(
            paths(&touches_from_event_data(&edit)),
            vec![("/abs/path/main.py", "edit")]
        );

        let grep = assistant_data("Grep", json!({ "pattern": "foo", "path": "src" }));
        assert_eq!(
            paths(&touches_from_event_data(&grep)),
            vec![("src", "read")]
        );
    }

    #[test]
    fn repeated_targets_in_one_call_collapse_to_one_touch() {
        let data = assistant_data(
            "read",
            json!({ "paths": ["file:src/lib.rs", "file:src/lib.rs?grep=fn"] }),
        );

        assert_eq!(
            paths(&touches_from_event_data(&data)),
            vec![("src/lib.rs", "read")]
        );
    }

    #[test]
    fn a_read_and_a_write_of_one_path_stay_distinct() {
        let data = json!({
            "eventType": "assistant",
            "isError": false,
            "toolUses": [
                { "id": "a", "name": "read", "input": { "paths": ["file:src/lib.rs"] } },
                { "id": "b", "name": "write", "input": {
                    "changes": [{ "target": "file:src/lib.rs", "mode": "patch" }] } },
            ],
        })
        .to_string();

        let touches = touches_from_event_data(&data);
        assert_eq!(
            paths(&touches),
            vec![("src/lib.rs", "read"), ("src/lib.rs", "edit")]
        );
        assert_eq!(touches[0].tool_use_id, "a");
        assert_eq!(touches[1].tool_use_id, "b");
    }

    #[test]
    fn a_stringified_call_touches_what_it_holds() {
        let changes = json!([{ "target": "file:a.rs", "mode": "create" }]);
        assert_eq!(
            paths(&touches_from_event_data(&assistant_data(
                "write",
                json!({ "changes": changes.to_string() })
            ))),
            paths(&touches_from_event_data(&assistant_data(
                "write",
                json!({ "changes": changes })
            )))
        );
    }

    #[test]
    fn malformed_and_toolless_events_yield_nothing() {
        assert!(touches_from_event_data("not json").is_empty());
        assert!(touches_from_event_data("{}").is_empty());
        assert!(
            touches_from_event_data(&assistant_data("write", json!({ "changes": "oops" })))
                .is_empty()
        );
    }

    #[test]
    fn a_pathological_path_is_truncated_on_a_char_boundary() {
        let long = "é".repeat(400);
        let data = assistant_data("read", json!({ "paths": [format!("file:{long}")] }));
        let touches = touches_from_event_data(&data);
        assert_eq!(touches.len(), 1);
        assert!(touches[0].path.len() <= MAX_PATH_LEN);
        assert!(touches[0].path.chars().all(|c| c == 'é'));
    }
}
