//! The `run` verb's key grammar, stated once for every surface that accepts a
//! run call.
//!
//! Unknown keys are mapped only when one valid key at one location matches.
//! Normalization happens before deserialization so no execution can silently
//! lose an executor selector or commit message. Ambiguous calls refuse as a whole.

use serde_json::{Map, Value};

use crate::adjustment::{nearest, unique_nearest, Adjustment};
use crate::executor_shorthand::{normalize_executor_shorthand, ShorthandScope};

/// Keys a `run` call accepts beside `commands`.
pub const RUN_CALL_KEYS: &[&str] = &[
    "commands",
    "sequential",
    "stop_on_error",
    "commit_msg",
    "branch",
    "executor",
    "grants",
    "conflict_markers_reason",
    "from",
    "patch",
    crate::run_admission::ADMISSION_KEY,
];

/// Keys valid both beside `commands` and inside an item, each with its own
/// meaning at each level, so neither relocation moves them: a call-level
/// `admission` states the whole batch's and an item's states that item's.
const BOTH_LEVEL_KEYS: &[&str] = &[crate::run_admission::ADMISSION_KEY];

/// Keys one entry of a re-run's `patch` accepts.
pub const RUN_PATCH_KEYS: &[&str] = &["old_string", "new_string", "replace_all", "item"];

/// Keys a call may carry only beside `from`, never on an ordinary batch.
const RERUN_ONLY_KEYS: &[&str] = &["patch"];

/// Keys one item of `commands` accepts.
pub const RUN_ITEM_KEYS: &[&str] = &[
    "command",
    "description",
    "timeout",
    "target",
    "payload",
    "code",
    "interpreter",
    "repl",
    "background",
    "waitFor",
    "pinned_metrics",
    crate::run_admission::ADMISSION_KEY,
];

/// Keys an item's `payload` accepts.
pub const RUN_ITEM_PAYLOAD_KEYS: &[&str] = &["args", "args_json"];

/// The placement key `executor` replaced. Refused by name so a caller who still
/// writes it learns the key that took its place.
const RETIRED_PLACEMENT_KEY: &str = "constraints";

/// Normalize only keys with one meaning, before any execution or deserialization.
/// All findings are returned together; no partially normalized call may execute.
///
/// A string `executor` is read provisionally (see [`ShorthandScope`]): this is
/// the view for surfaces with no fleet in reach, which validate a call or
/// compare two spellings of it but never place it.
pub fn normalize_run_input(raw: &Value) -> Result<(Value, Vec<Adjustment>), String> {
    normalize_run_input_in(raw, ShorthandScope::Provisional)
}

/// [`normalize_run_input`], reading each string `executor` against `scope`.
/// The host that executes a call passes its fleet, so the machine a string
/// names is confirmed before anything runs.
pub fn normalize_run_input_in(
    raw: &Value,
    scope: ShorthandScope<'_>,
) -> Result<(Value, Vec<Adjustment>), String> {
    let mut normalized = raw.clone();
    crate::protocol::strip_client_injected_arguments(&mut normalized);
    let Value::Object(call) = &mut normalized else {
        return Ok((normalized, Vec::new()));
    };
    let mut adjustments = Vec::new();
    let mut findings = Vec::new();
    let all_keys: Vec<&str> = RUN_CALL_KEYS.iter().chain(RUN_ITEM_KEYS).copied().collect();
    crate::run_admission::gather_admission(call, "", &mut adjustments, &mut findings);
    normalize_keys(call, &all_keys, "", &mut adjustments, &mut findings);

    let had_commands = call.get("commands").is_some_and(Value::is_array);
    let rerun = call.contains_key("from");
    if let Some(Value::Array(edits)) = call.get_mut("patch") {
        for (index, edit) in edits.iter_mut().enumerate() {
            if let Value::Object(edit) = edit {
                normalize_keys(
                    edit,
                    RUN_PATCH_KEYS,
                    &format!("patch[{index}]."),
                    &mut adjustments,
                    &mut findings,
                );
            }
        }
    }
    if !rerun {
        for key in RERUN_ONLY_KEYS {
            if call.contains_key(*key) {
                findings.push(rerun_only_finding(key));
            }
        }
    }
    let mut items = match call.remove("commands") {
        Some(Value::Array(items)) => items,
        other => {
            if let Some(value) = other {
                call.insert("commands".into(), value);
            }
            Vec::new()
        }
    };
    for key in RUN_ITEM_KEYS
        .iter()
        .filter(|key| !BOTH_LEVEL_KEYS.contains(key))
    {
        // A re-run names no items of its own: its call-level `timeout` sets
        // every recorded item's, so it stays beside `from`.
        if rerun && !had_commands && *key == "timeout" {
            continue;
        }
        if let Some(value) = call.remove(*key) {
            if items.len() == 1 {
                if let Some(item) = items[0].as_object_mut() {
                    put(item, key, value, key, &mut findings);
                    adjustments.push(Adjustment::new(
                        *key,
                        "call option",
                        format!("commands[0].{key}"),
                        "one item gives this option one location",
                    ));
                } else {
                    findings.push(call_key_finding(key, &value));
                }
            } else {
                findings.push(call_key_finding(key, &value));
            }
        }
    }
    for (index, item) in items.iter_mut().enumerate() {
        let Value::Object(item) = item else { continue };
        item.remove(crate::protocol::CALLBACK_ORIGIN_KEY);
        let prefix = format!("commands[{index}].");
        let item_keys: Vec<&str> = all_keys
            .iter()
            .chain(RUN_ITEM_PAYLOAD_KEYS)
            .copied()
            .collect();
        crate::run_admission::gather_admission(item, &prefix, &mut adjustments, &mut findings);
        normalize_keys(item, &item_keys, &prefix, &mut adjustments, &mut findings);
        let scoped_tool = item
            .get("target")
            .and_then(Value::as_str)
            .is_some_and(crate::run_admission::is_scoped_tool_target);
        let had_admission = item.contains_key("admission");
        crate::run_admission::normalize_item_admission(
            item,
            index,
            &mut adjustments,
            &mut findings,
        );
        if scoped_tool && had_admission {
            item.entry("admission")
                .or_insert_with(|| Value::Object(Map::new()));
        }
        if item.contains_key("commands") {
            findings.push(format!("`commands[{index}].commands` cannot name a nested batch; split it into a separate run call"));
        }
        // Payload argument keys have only one location, never a batch-wide meaning.
        for key in RUN_ITEM_PAYLOAD_KEYS {
            if let Some(value) = item.remove(*key) {
                let payload = item
                    .entry("payload")
                    .or_insert_with(|| Value::Object(Map::new()));
                if let Some(payload) = payload.as_object_mut() {
                    put(
                        payload,
                        key,
                        value,
                        &format!("{prefix}{key}"),
                        &mut findings,
                    );
                    adjustments.push(Adjustment::new(
                        format!("{prefix}{key}"),
                        "item option",
                        format!("payload.{key}"),
                        "arguments belong in payload",
                    ));
                } else {
                    findings.push(format!(
                        "`{prefix}{key}` cannot be moved into a non-object payload"
                    ));
                }
            }
        }
        if let Some(Value::Object(payload)) = item.get_mut("payload") {
            normalize_keys(
                payload,
                RUN_ITEM_PAYLOAD_KEYS,
                &format!("{prefix}payload."),
                &mut adjustments,
                &mut findings,
            );
            // An MCP tool's named arguments are the one free-form map a run
            // carries, so a quoted key there means the key it quotes.
            if let Some(args) = payload.get_mut("args_json").filter(|_| !scoped_tool) {
                let location = format!("{prefix}payload.args_json");
                findings.extend(crate::adjustment::quoted_key_collisions(args, &location));
                adjustments.extend(crate::adjustment::unquote_keys(args, &location));
            }
        }
    }

    // Each spelling is read as its object first, so a string in one item and
    // the object it means in another name the same selector below.
    let call_selector = call
        .get_mut("executor")
        .map(|value| ("executor".to_string(), value));
    let item_selectors = items.iter_mut().enumerate().filter_map(|(index, item)| {
        item.get_mut("executor")
            .map(|value| (format!("commands[{index}].executor"), value))
    });
    for (location, value) in call_selector.into_iter().chain(item_selectors) {
        match normalize_executor_shorthand(&location, value, scope) {
            Ok(Some((canonical, adjustment))) => {
                *value = canonical;
                adjustments.push(adjustment);
            }
            Ok(None) => {}
            Err(finding) => findings.push(finding),
        }
    }

    let scoped_batch = items.iter().any(|item| {
        item.get("target")
            .and_then(Value::as_str)
            .is_some_and(crate::run_admission::is_scoped_tool_target)
    });
    let had_admission = call.contains_key("admission");
    crate::run_admission::normalize_call_admission(
        call,
        &items,
        rerun && !had_commands,
        &mut adjustments,
        &mut findings,
    );

    if scoped_batch && had_admission {
        call.entry("admission")
            .or_insert_with(|| Value::Object(Map::new()));
    }

    for key in RUN_CALL_KEYS
        .iter()
        .filter(|key| **key != "commands" && !BOTH_LEVEL_KEYS.contains(key))
    {
        let values: Vec<(usize, Value)> = items
            .iter()
            .enumerate()
            .filter_map(|(i, item)| item.get(*key).cloned().map(|v| (i, v)))
            .collect();
        if values.is_empty() {
            continue;
        }
        if scoped_batch && matches!(*key, "executor" | "grants") {
            if let Some(explicit) = call.get(*key) {
                for (index, value) in &values {
                    if value != explicit {
                        findings.push(format!(
                            "commands[{index}].{key} conflicts with batch-level {key}; specify one value or split the call."
                        ));
                    }
                }
            }
            continue;
        }
        let value = &values[0].1;
        let equal = values.iter().all(|(_, v)| v == value);
        if !equal || values.len() != items.len() || call.get(*key).is_some_and(|v| v != value) {
            for (i, v) in &values {
                findings.push(item_key_finding(*i, key, v));
            }
            if *key == "executor" && (!equal || call.get(*key).is_some_and(|v| v != value)) {
                findings.push("The items name different machines, and one batch runs on one machine: split them into one run call per machine.".into());
            }
            continue;
        }
        call.insert((*key).into(), value.clone());
        for (i, _) in values {
            items[i].as_object_mut().unwrap().remove(*key);
            adjustments.push(Adjustment::new(
                format!("commands[{i}].{key}"),
                "inside an item",
                format!("beside commands as {key}"),
                call_level_reason(key),
            ));
        }
    }
    if had_commands {
        call.insert("commands".into(), Value::Array(items));
    }
    if findings.is_empty() {
        Ok((normalized, adjustments))
    } else {
        Err(format!(
            "This `run` call was refused:\n- {}\nNothing ran.",
            findings.join("\n- ")
        ))
    }
}

fn put(
    map: &mut Map<String, Value>,
    key: &str,
    value: Value,
    location: &str,
    findings: &mut Vec<String>,
) {
    if map.get(key).is_some_and(|existing| existing != &value) {
        findings.push(format!(
            "`{location}` conflicts with `{key}`; provide one value"
        ));
    } else {
        map.insert(key.into(), value);
    }
}

fn normalize_keys(
    map: &mut Map<String, Value>,
    valid: &[&str],
    prefix: &str,
    adjustments: &mut Vec<Adjustment>,
    findings: &mut Vec<String>,
) {
    for key in map.keys().cloned().collect::<Vec<_>>() {
        if valid.contains(&key.as_str())
            || (prefix.is_empty() && key == crate::protocol::CALLBACK_ORIGIN_KEY)
        {
            continue;
        }
        let location = format!("{prefix}{key}");
        let value = map.get(&key).unwrap();
        let meant = if key == RETIRED_PLACEMENT_KEY && valid.contains(&"executor") {
            value
                .as_object()
                .filter(|v| {
                    v.len() == 1
                        && (v.get("name").or_else(|| v.get("os"))).is_some_and(Value::is_string)
                })
                .map(|_| "executor")
        } else {
            unique_nearest(&key, valid)
        };
        if let Some(meant) = meant {
            let value = map.remove(&key).unwrap();
            put(map, meant, value, &location, findings);
            adjustments.push(Adjustment::new(
                location,
                format!("`{key}`"),
                format!("`{meant}`"),
                "one valid key matches",
            ));
        } else {
            let suggestion = nearest(&key, valid)
                .map(|k| format!("; did you mean `{k}`?"))
                .unwrap_or_default();
            findings.push(format!(
                "unknown key `{location}`{suggestion}. Accepted keys: {}",
                key_list(valid)
            ));
        }
    }
}

fn call_key_finding(key: &str, value: &Value) -> String {
    if key == RETIRED_PLACEMENT_KEY {
        return retired_placement_finding("constraints");
    }
    if RUN_ITEM_KEYS.contains(&key) {
        return format!(
            "`{key}` is an item option: it belongs inside each item of `commands`. Move it there: `run({{commands:[{{command:\"...\", {key}:{}}}]}})`.",
            compact(value)
        );
    }
    if let Some(meant) = nearest(key, RUN_CALL_KEYS) {
        return format!("unknown key `{key}`; did you mean `{meant}`?");
    }
    if let Some(meant) = nearest(key, RUN_ITEM_KEYS) {
        return format!(
            "unknown key `{key}`; did you mean `{meant}`? It is an item option, so it belongs inside each item of `commands`."
        );
    }
    format!(
        "unknown key `{key}`. A run call takes {}.",
        key_list(RUN_CALL_KEYS)
    )
}

fn item_key_finding(index: usize, key: &str, value: &Value) -> String {
    let location = format!("commands[{index}].{key}");
    if key == RETIRED_PLACEMENT_KEY {
        return retired_placement_finding(&location);
    }
    if RUN_CALL_KEYS.contains(&key) {
        return format!(
            "`{location}` is a call-level option: {}. Move it beside `commands`: `run({{commands:[...], {key}:{}}})`.",
            call_level_reason(key),
            compact(value)
        );
    }
    if RUN_ITEM_PAYLOAD_KEYS.contains(&key) {
        return format!(
            "`{location}` belongs under the item's `payload`: `{{target:\"...\", payload:{{{key}:{}}}}}`.",
            compact(value)
        );
    }
    if let Some(meant) = nearest(key, RUN_ITEM_KEYS) {
        return format!("unknown key `{location}`; did you mean `{meant}`?");
    }
    if let Some(meant) = nearest(key, RUN_CALL_KEYS) {
        return format!(
            "unknown key `{location}`; did you mean `{meant}`? It is a call-level option: {}, so it belongs beside `commands`, not inside an item.",
            call_level_reason(meant)
        );
    }
    format!(
        "unknown key `{location}`. A run item takes {}.",
        key_list(RUN_ITEM_KEYS)
    )
}

fn rerun_only_finding(key: &str) -> String {
    format!(
        "`{key}` edits a recorded batch, so it goes only beside `from`: `run({{from:\"cairn:~/batches/<n>\", {key}:[{{old_string:\"...\", new_string:\"...\"}}]}})`. Read a batch's handle to see the commands it ran."
    )
}

/// Why a call-level key cannot ride on one item.
fn call_level_reason(key: &str) -> &'static str {
    match key {
        "executor" => "one batch runs on one machine",
        "commit_msg" | "conflict_markers_reason" => "one batch commits once",
        "branch" => "one batch runs against one revision",
        _ => "it applies to the whole batch",
    }
}

fn retired_placement_finding(location: &str) -> String {
    format!(
        "`{location}` was replaced by `executor`, a call-level option beside `commands`: omit it to let Cairn place the batch, state {{os:\"linux\"}} for any machine on a platform (optionally with requiredToolchains), or {{name:\"<public-name>\"}} only for host-specific work."
    )
}

fn key_list(keys: &[&str]) -> String {
    keys.iter()
        .map(|key| format!("`{key}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// A value rendered for a copy-paste example, shortened when it is long enough
/// to bury the shape it illustrates.
fn compact(value: &Value) -> String {
    const MAX: usize = 60;
    let rendered = value.to_string();
    if rendered.chars().count() <= MAX {
        return rendered;
    }
    match value {
        Value::String(_) => "\"...\"".to_string(),
        Value::Array(_) => "[...]".to_string(),
        Value::Object(_) => "{...}".to_string(),
        _ => rendered,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_well_formed_call_is_not_refused() {
        let call = json!({
            "commands": [
                {"command": "hostname", "description": "probe", "timeout": 1000},
                {"target": "cairn://skills/x/scripts/y", "payload": {"args": ["a"]}},
                {"code": "print(1)", "interpreter": "python"},
                {"target": "cairn://workflows/w", "background": true}
            ],
            "sequential": true,
            "stop_on_error": false,
            "commit_msg": "m",
            "executor": {"name": "fedora"},
            "conflict_markers_reason": "fixture"
        });
        assert_eq!(normalize_run_input(&call).unwrap(), (call.clone(), vec![]));
        let wait = json!({"commands": [{"waitFor": {"duration": "3m"}}]});
        assert_eq!(normalize_run_input(&wait).unwrap(), (wait.clone(), vec![]));
        for expected in [call, wait] {
            let mut agy = expected.clone();
            agy["toolSummary"] = json!("Describe the call");
            assert_eq!(normalize_run_input(&agy).unwrap(), (expected, vec![]));
        }
        let nested = json!({"commands":[{
            "target":"cairn://mcp/example/tool",
            "payload":{"args_json":{"toolSummary":"an actual tool argument"}}
        }]});
        assert_eq!(normalize_run_input(&nested).unwrap().0, nested);
        assert!(normalize_run_input(&json!({
            "commands":[{"command":"true","toolSummary":"not client metadata here"}]
        }))
        .is_err());
        assert!(normalize_run_input(&json!({
            "commands":[{"command":"true"}], "unrecognizedMetadata":"still invalid"
        }))
        .is_err());
    }

    #[test]
    fn the_retired_placement_key_names_its_replacement() {
        let call = json!({"commands": [{"command": "a"}], "constraints": {"os": "linux"}});
        normalize_run_input(&call).expect("mapped");
    }

    /// A string selector is read as its object before items are compared, so
    /// both spellings of one selector hoist together, and each rewritten field
    /// is reported once.
    #[test]
    fn string_selectors_are_read_as_their_objects_before_the_hoist() {
        let shorthand = crate::executor_shorthand::EXECUTOR_SHORTHAND_REASON;
        let call = json!({"commands": [{"command": "a"}], "executor": " Linux "});
        let (normalized, adjustments) = normalize_run_input(&call).unwrap();
        assert_eq!(normalized["executor"], json!({"os": "linux"}));
        assert_eq!(adjustments.len(), 1);
        assert_eq!(adjustments[0].location, "executor");
        assert_eq!(adjustments[0].reason, shorthand);

        let mixed = json!({"commands": [
            {"command": "a", "executor": "fedora"},
            {"command": "b", "executor": {"name": "fedora"}}
        ]});
        let (normalized, adjustments) = normalize_run_input(&mixed).unwrap();
        assert_eq!(normalized["executor"], json!({"name": "fedora"}));
        assert!(normalized["commands"][0].get("executor").is_none());
        assert_eq!(
            adjustments
                .iter()
                .filter(|adjustment| adjustment.reason == shorthand)
                .map(|adjustment| adjustment.location.as_str())
                .collect::<Vec<_>>(),
            ["commands[0].executor"]
        );

        for refused in [
            // Two machines in one batch.
            json!({"commands": [
                {"command": "a", "executor": "fedora"},
                {"command": "b", "executor": "linux"}
            ]}),
            // One item pinned, one not.
            json!({"commands": [
                {"command": "a", "executor": "fedora"},
                {"command": "b"}
            ]}),
            // An item that contradicts the call.
            json!({"commands": [{"command": "a", "executor": "macos"}], "executor": {"os": "linux"}}),
            json!({"commands": [{"command": "a"}], "executor": "  "}),
        ] {
            assert!(normalize_run_input(&refused).is_err(), "{refused}");
        }

        // The host confirms the name against its fleet and may refuse it.
        let fleet = crate::executor_shorthand::ExecutorNameSnapshot::new([(
            "id".to_string(),
            "bginf-studio".to_string(),
        )]);
        let scope = ShorthandScope::Fleet(&fleet);
        let unknown = json!({"commands": [{"command": "a"}], "executor": "fedora"});
        let refusal = normalize_run_input_in(&unknown, scope).unwrap_err();
        assert!(
            refusal.contains("`executor` \"fedora\"") && refusal.contains("Nothing ran"),
            "{refusal}"
        );
        let known = json!({"commands": [{"command": "a"}], "executor": "bginf-studio"});
        assert_eq!(
            normalize_run_input_in(&known, scope).unwrap().0["executor"],
            json!({"name": "bginf-studio"})
        );
    }

    /// Transport metadata stays at call level and is silently stripped from items.
    #[test]
    fn the_callback_origin_is_accepted_beside_commands_and_stripped_from_items() {
        let stamped = json!({"commands": [{"command": "true"}], "_cairn_origin": "model"});
        assert_eq!(
            normalize_run_input(&stamped).unwrap(),
            (stamped.clone(), vec![])
        );

        let in_item = json!({"commands": [{"command": "true", "_cairn_origin": "model"}]});
        normalize_run_input(&in_item).expect("transport metadata is stripped");

        let in_payload = json!({"commands": [{"target": "cairn://mcp/s/t", "payload": {"_cairn_origin": "model"}}]});
        assert!(normalize_run_input(&in_payload).is_err());
    }

    #[test]
    fn scoped_tool_options_and_named_arguments_survive_normalization() {
        let call = json!({
            "grants": [],
            "admission": {"exclusive": false},
            "commands": [
                {
                    "target": "cairn:~/tools/probe",
                    "executor": {"name": "local"},
                    "grants": [],
                    "payload": {"args_json": {"nested": {"'quoted'": 7}}}
                },
                {"target": "cairn://p/test/harness/refusals/tools/other"}
            ]
        });
        let (normalized, _) = normalize_run_input(&call).unwrap();
        assert_eq!(normalized["grants"], json!([]));
        assert_eq!(normalized["admission"], json!({}));
        assert_eq!(normalized["commands"], call["commands"]);
        assert!(normalized.get("executor").is_none());

        for (key, call_value, item_value) in [
            (
                "executor",
                json!({"name": "local"}),
                json!({"name": "other"}),
            ),
            ("grants", json!([]), json!(["item-grant"])),
        ] {
            let mut conflict = call.clone();
            conflict[key] = call_value;
            conflict["commands"][0][key] = item_value;
            let refusal = normalize_run_input(&conflict).unwrap_err();
            assert!(refusal.contains(&format!("commands[0].{key} conflicts")));
        }
    }

    #[test]
    fn grants_are_a_call_level_key() {
        let call = json!({"commands": [{"command": "true"}], "grants": ["rig"]});
        assert_eq!(normalize_run_input(&call).unwrap(), (call.clone(), vec![]));
    }

    /// A re-run names a recorded batch instead of items: its `timeout` stays
    /// beside `from`, its patch entries' keys are normalized, and `patch`
    /// without `from` is refused.
    #[test]
    fn a_rerun_keeps_its_timeout_and_normalizes_its_patch_entries() {
        let call = json!({
            "from": "cairn:~/batches/5",
            "patch": [{"old_string": "a", "new_string": "b", "replace_all": true, "item": 1}],
            "timeout": 9000,
            "executor": {"name": "bbs"}
        });
        assert_eq!(normalize_run_input(&call).unwrap(), (call.clone(), vec![]));

        let (normalized, adjustments) = normalize_run_input(&json!({
            "from": "cairn:~/batches/5",
            "patch": [{"oldString": "a", "newString": "b"}]
        }))
        .unwrap();
        assert_eq!(
            normalized["patch"],
            json!([{"old_string": "a", "new_string": "b"}])
        );
        assert_eq!(adjustments.len(), 2);

        let refused = normalize_run_input(&json!({
            "commands": [{"command": "true"}],
            "patch": [{"old_string": "a", "new_string": "b"}]
        }))
        .unwrap_err();
        assert!(refused.contains("only beside `from`"), "{refused}");

        // Without `from`, a lone call-level timeout still belongs to the one item.
        let (moved, _) =
            normalize_run_input(&json!({"commands": [{"command": "true"}], "timeout": 5})).unwrap();
        assert_eq!(moved["commands"][0]["timeout"], json!(5));
        assert!(normalize_run_input(&json!({"timeout": 5})).is_err());
    }
}
