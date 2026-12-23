use std::borrow::Cow;

use serde_json::{Map, Value};

use crate::adjustment::Adjustment;

pub type Note = (usize, Adjustment);

const CHANGE_KEYS: [&str; 3] = ["target", "mode", "payload"];

const ONE_COMMIT_KEYS: [&str; 2] = ["commit_msg", "conflict_markers_reason"];

const WHOLE_WRITE_KEYS: [&str; 2] = ["atomic", "preview"];

const ARRAY_IN_STRING: &str = "a string that is wholly one JSON array means that array";
const OBJECT_IN_STRING: &str = "a string that is wholly one JSON object means that object";
const KEYS_IN_PAYLOAD: &str = "a change item's own keys go in its payload";
const SAME_KEY_TWICE: &str = "payload already states the same value";
const ONE_COMMIT: &str = "one write makes one commit";
const WHOLE_WRITE: &str = "it applies to the whole write";
const STRAY_PUNCTUATION: &str = "an item key inside stray punctuation means that key";

fn items_key(tool: &str) -> Option<&'static str> {
    let verb = tool.rsplit("__").next().unwrap_or(tool);
    match verb.rsplit(['.', '/']).next().unwrap_or(verb) {
        "read" | "read_batch" => Some("paths"),
        "search" => Some("items"),
        "write" | "change" => Some("changes"),
        "run" => Some("commands"),
        _ => None,
    }
}

pub fn shaped<'a>(tool: &str, payload: &'a Value) -> Cow<'a, Value> {
    reshaped(tool, payload).map_or(Cow::Borrowed(payload), |(shaped, _)| Cow::Owned(shaped))
}

pub fn reshaped(tool: &str, payload: &Value) -> Option<(Value, Vec<Note>)> {
    if in_shape(tool, payload) {
        return None;
    }
    let mut shaped = payload.clone();
    let notes = normalize(tool, &mut shaped);
    Some((shaped, notes))
}

fn in_shape(tool: &str, payload: &Value) -> bool {
    let Some(key) = items_key(tool) else {
        return true;
    };
    match payload.get(key) {
        Some(Value::String(_)) => false,
        Some(Value::Array(items)) if matches!(key, "changes" | "commands") => {
            items.iter().filter_map(Value::as_object).all(|item| {
                !item.get("payload").is_some_and(Value::is_string)
                    && (key != "changes"
                        || item.keys().all(|key| CHANGE_KEYS.contains(&key.as_str())))
            })
        }
        _ => true,
    }
}

pub fn normalize(tool: &str, payload: &mut Value) -> Vec<Note> {
    let mut notes = Vec::new();
    let Some(key) = items_key(tool) else {
        return notes;
    };
    if in_shape(tool, payload) {
        return notes;
    }
    let Some(call) = payload.as_object_mut() else {
        return notes;
    };
    if let Some(value) = call.get_mut(key) {
        if unwrap_string(value, Value::is_array) {
            notes.push((
                0,
                Adjustment::new(key, "a JSON string", "the array it holds", ARRAY_IN_STRING),
            ));
        }
    }
    if !matches!(key, "changes" | "commands") {
        return notes;
    }
    let Some(items) = call.get_mut(key).and_then(Value::as_array_mut) else {
        return notes;
    };
    for (index, item) in items.iter_mut().enumerate() {
        let Some(item) = item.as_object_mut() else {
            continue;
        };
        let location = format!("{key}[{index}]");
        if key == "changes" {
            restore_garbled_keys(item, index, &location, &mut notes);
        }
        if let Some(value) = item.get_mut("payload") {
            if unwrap_string(value, Value::is_object) {
                notes.push((
                    index,
                    Adjustment::new(
                        format!("{location}.payload"),
                        "a JSON string",
                        "the object it holds",
                        OBJECT_IN_STRING,
                    ),
                ));
            }
        }
        if key == "changes" {
            fold_into_payload(item, index, &location, &mut notes);
        }
    }
    if key == "changes" {
        hoist_call_keys(call, &mut notes);
    }
    notes
}

fn unwrap_string(value: &mut Value, expected: fn(&Value) -> bool) -> bool {
    let Some(held) = value
        .as_str()
        .and_then(|text| serde_json::from_str::<Value>(text).ok())
        .filter(expected)
    else {
        return false;
    };
    *value = held;
    true
}

fn meant_change_key(key: &str) -> Option<&'static str> {
    let bare = key.trim_matches(|c: char| {
        c.is_whitespace()
            || matches!(
                c,
                '{' | '}' | '[' | ']' | '"' | '\'' | '`' | ',' | ':' | '\\'
            )
    });
    CHANGE_KEYS
        .into_iter()
        .find(|meant| *meant == bare && *meant != key)
}

fn restore_garbled_keys(
    item: &mut Map<String, Value>,
    index: usize,
    location: &str,
    notes: &mut Vec<Note>,
) {
    for key in item.keys().cloned().collect::<Vec<_>>() {
        let Some(meant) = meant_change_key(&key) else {
            continue;
        };
        let stated = item.get(meant).filter(|value| !value.is_null());
        if stated.is_some_and(|stated| Some(stated) != item.get(&key)) {
            continue;
        }
        let value = item.remove(&key).unwrap_or_default();
        item.insert(meant.into(), value);
        notes.push((
            index,
            Adjustment::new(
                location,
                format!("`{key}`"),
                format!("`{meant}`"),
                STRAY_PUNCTUATION,
            ),
        ));
    }
}

fn is_call_key(key: &str) -> bool {
    ONE_COMMIT_KEYS.contains(&key) || WHOLE_WRITE_KEYS.contains(&key)
}

fn key_list(keys: &[String]) -> String {
    keys.iter()
        .map(|key| format!("`{key}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn fold_into_payload(
    item: &mut Map<String, Value>,
    index: usize,
    location: &str,
    notes: &mut Vec<Note>,
) {
    item.retain(|key, value| {
        CHANGE_KEYS.contains(&key.as_str())
            || !(value.is_null() || key == crate::protocol::CALLBACK_ORIGIN_KEY)
    });
    let siblings: Vec<String> = item
        .keys()
        .filter(|key| {
            !CHANGE_KEYS.contains(&key.as_str())
                && !is_call_key(key)
                && meant_change_key(key).is_none()
        })
        .cloned()
        .collect();
    if siblings.is_empty() {
        return;
    }
    let mut payload = match item.remove("payload") {
        None | Some(Value::Null) => Map::new(),
        Some(Value::Object(payload)) => payload,
        Some(other) => {
            item.insert("payload".into(), other);
            return;
        }
    };
    let (mut moved, mut repeated) = (Vec::new(), Vec::new());
    for key in siblings {
        match (payload.get(&key), item.get(&key)) {
            (Some(inside), beside) if Some(inside) != beside => continue,
            (Some(_), _) => {
                item.remove(&key);
                repeated.push(key);
            }
            (None, _) => {
                payload.insert(key.clone(), item.remove(&key).unwrap_or_default());
                moved.push(key);
            }
        }
    }
    item.insert("payload".into(), Value::Object(payload));
    if !moved.is_empty() {
        notes.push((
            index,
            Adjustment::new(
                location,
                format!("{} beside `payload`", key_list(&moved)),
                format!("`{location}.payload`"),
                KEYS_IN_PAYLOAD,
            ),
        ));
    }
    if !repeated.is_empty() {
        notes.push((
            index,
            Adjustment::new(
                location,
                format!("{} beside `payload`", key_list(&repeated)),
                "not used",
                SAME_KEY_TWICE,
            ),
        ));
    }
}

fn hoist_call_keys(call: &mut Map<String, Value>, notes: &mut Vec<Note>) {
    for key in ONE_COMMIT_KEYS.into_iter().chain(WHOLE_WRITE_KEYS) {
        let Some(items) = call.get("changes").and_then(Value::as_array) else {
            return;
        };
        let stated: Vec<(usize, &Value)> = items
            .iter()
            .enumerate()
            .filter_map(|(index, item)| Some((index, item.as_object()?.get(key)?)))
            .collect();
        let Some((first, value)) = stated.first().copied() else {
            continue;
        };
        let one_commit = ONE_COMMIT_KEYS.contains(&key);
        let agreed = stated.iter().all(|(_, other)| *other == value)
            && call
                .get(key)
                .is_none_or(|beside| beside.is_null() || beside == value)
            && (one_commit || stated.len() == items.len());
        if !agreed {
            continue;
        }
        let value = value.clone();
        if let Some(items) = call.get_mut("changes").and_then(Value::as_array_mut) {
            for item in items.iter_mut().filter_map(Value::as_object_mut) {
                item.remove(key);
            }
        }
        call.insert(key.into(), value);
        notes.push((
            first,
            Adjustment::new(
                format!("changes[{first}].{key}"),
                "inside an item",
                format!("beside `changes` as `{key}`"),
                if one_commit { ONE_COMMIT } else { WHOLE_WRITE },
            ),
        ));
    }
}

pub fn misplaced_change_keys(payload: &Value) -> Vec<(usize, String)> {
    let items = payload.get("changes").and_then(Value::as_array);
    let mut found = Vec::new();
    for (index, item) in items.into_iter().flatten().enumerate() {
        let Some(item) = item.as_object() else {
            continue;
        };
        for (key, value) in item {
            if CHANGE_KEYS.contains(&key.as_str())
                || value.is_null()
                || key == crate::protocol::CALLBACK_ORIGIN_KEY
            {
                continue;
            }
            found.push((index, misplaced(key, item)));
        }
    }
    found
}

fn misplaced(key: &str, item: &Map<String, Value>) -> String {
    if ONE_COMMIT_KEYS.contains(&key) {
        return format!(
            "`{key}` is stated more than once with different values; one write makes one commit, so state it once, beside `changes`"
        );
    }
    if WHOLE_WRITE_KEYS.contains(&key) {
        return format!(
            "`{key}` applies to the whole write, not to one item; state it once, beside `changes`"
        );
    }
    if let Some(meant) = meant_change_key(key) {
        return format!(
            "`{key}` and `{meant}` read as the same key and hold different values; keep `{meant}`"
        );
    }
    match item.get("payload") {
        Some(Value::Object(payload)) if payload.contains_key(key) => format!(
            "`{key}` is given twice with different values, beside `payload` and inside it; keep the one inside `payload`"
        ),
        None | Some(Value::Null | Value::Object(_)) => {
            format!("`{key}` belongs inside `payload`: payload:{{{key}: ...}}")
        }
        Some(other) => format!(
            "`{key}` belongs inside `payload`, but `payload` is {} {}, not an object; send payload:{{{key}: ...}}",
            if other.is_array() { "an" } else { "a" },
            crate::change_validation::json_type_name(other)
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::change_validation::{normalize_change_value, validate_change_value};
    use serde_json::json;

    fn write(mut call: Value) -> (Value, Vec<String>) {
        let notes = normalize("write", &mut call);
        assert!(normalize("write", &mut call.clone()).is_empty(), "{call}");
        (call, notes.iter().map(|(_, n)| n.to_string()).collect())
    }

    #[test]
    fn every_verbs_collection_is_read_from_its_json_string() {
        for (tool, key, items) in [
            ("mcp__cairn__read", "paths", json!(["file:a"])),
            ("read_batch", "paths", json!(["file:a", "file:b"])),
            ("search", "items", json!([{"query": "a"}])),
            (
                "write",
                "changes",
                json!([{"target": "cairn:~/plan", "mode": "create"}]),
            ),
            ("cairn.run", "commands", json!([{"command": "true"}])),
        ] {
            let mut call = json!({ key: items.to_string() });
            assert_eq!(shaped(tool, &call)[key], items, "{tool}");
            let notes = normalize(tool, &mut call);
            assert_eq!(call[key], items, "{tool}");
            assert_eq!(notes.len(), 1, "{tool}");
            assert_eq!(
                notes[0].1.to_string(),
                format!("Adjusted: `{key}` a JSON string \u{2192} the array it holds (a string that is wholly one JSON array means that array).")
            );
            for other in [
                json!("foo"),
                json!("[{\"target\": \"cairn:~/pl"),
                json!("{\"a\": 1}"),
                json!("\"[]\""),
                json!(7),
            ] {
                let mut call = json!({ key: other });
                assert!(normalize(tool, &mut call).is_empty(), "{tool} {other}");
                assert_eq!(call[key], other);
            }
        }
    }

    #[test]
    fn an_items_payload_is_read_from_its_json_string() {
        for (tool, key) in [("write", "changes"), ("run", "commands")] {
            let mut call = json!({ key: [{"target": "t", "payload": "{\"args\": [\"[1]\"]}"}] });
            let notes = normalize(tool, &mut call);
            assert_eq!(call[key][0]["payload"], json!({"args": ["[1]"]}));
            assert_eq!(notes[0].1.location, format!("{key}[0].payload"));
            let mut prose = json!({ key: [{"target": "t", "payload": "[1]"}] });
            assert!(normalize(tool, &mut prose).is_empty());
        }
    }

    #[test]
    fn keys_beside_a_payload_are_folded_into_it() {
        let (call, notes) = write(json!({"changes": [
            {"target": "cairn:~/plan", "mode": "create", "title": "T", "content": "C"},
            {"target": "cairn:~/plan", "mode": "create", "payload": null, "title": "T"},
            {"target": "cairn:~/plan", "mode": "create", "title": "T",
             "payload": "{\"content\": \"C\", \"title\": \"T\"}", "summary": "S"},
            {"target": "cairn:~/todos", "mode": "delete", "note": null}
        ]}));
        assert_eq!(
            call["changes"][0]["payload"],
            json!({"title": "T", "content": "C"})
        );
        assert_eq!(call["changes"][1]["payload"], json!({"title": "T"}));
        assert_eq!(
            call["changes"][2]["payload"],
            json!({"title": "T", "content": "C", "summary": "S"})
        );
        assert_eq!(
            call["changes"][3],
            json!({"target": "cairn:~/todos", "mode": "delete"})
        );
        assert_eq!(notes.len(), 5, "{notes:?}");
        assert!(
            notes[0].contains("`title`")
                && notes[0].contains("`content`")
                && notes[0].contains("\u{2192} `changes[0].payload`"),
            "{}",
            notes[0]
        );
        assert!(validate_change_value(&call).is_empty());
    }

    #[test]
    fn a_key_with_two_values_or_no_object_to_join_refuses_by_name() {
        for (item, said) in [
            (
                json!({"payload": {"title": "A"}, "title": "B"}),
                "`title` is given twice",
            ),
            (
                json!({"payload": "prose", "title": "B"}),
                "`payload` is a string",
            ),
            (
                json!({"payload": [1], "title": "B"}),
                "`payload` is an array",
            ),
            (json!({"{mode": "append"}), "`{mode` and `mode`"),
        ] {
            let mut call = json!({"changes": [{"target": "cairn:~/plan", "mode": "create"}]});
            let fields = call["changes"][0].as_object_mut().unwrap();
            fields.extend(item.as_object().unwrap().clone());
            normalize_change_value(&mut call);
            let errors = validate_change_value(&call);
            assert_eq!(errors.len(), 1, "{errors:?}");
            assert_eq!(errors[0].index, Some(0));
            assert!(errors[0].message.contains(said), "{}", errors[0].message);
        }
    }

    #[test]
    fn a_garbled_item_key_is_never_a_payload_key() {
        let (call, notes) = write(json!({"changes": [
            {"target": "cairn:~/todos", "mode": "append", "{mode": "append", "payload": {}},
            {"\"target": "cairn:~/todos", "mode": "append", "payload": {}}
        ]}));
        let plain = json!({"target": "cairn:~/todos", "mode": "append", "payload": {}});
        assert_eq!(call["changes"], json!([plain, plain]));
        assert_eq!(notes.len(), 2);
    }

    #[test]
    fn a_call_level_key_on_an_item_goes_beside_changes_and_never_into_a_payload() {
        let file = |extra: Value| {
            let mut item =
                json!({"target": "file:a", "mode": "create", "payload": {"content": "x"}});
            let fields = item.as_object_mut().unwrap();
            fields.extend(extra.as_object().unwrap().clone());
            item
        };
        let (call, notes) = write(json!({"changes": [
            file(json!({})), file(json!({"commit_msg": "Add a"}))
        ]}));
        assert_eq!(call["commit_msg"], "Add a");
        assert_eq!(call["changes"], json!([file(json!({})), file(json!({}))]));
        assert_eq!(notes.len(), 1);
        assert!(validate_change_value(&call).is_empty());

        let (call, _) = write(json!({"changes": [file(json!({"atomic": true, "preview": true}))]}));
        assert_eq!(
            (&call["atomic"], &call["preview"]),
            (&json!(true), &json!(true))
        );

        for refused in [
            json!({"changes": [file(json!({"commit_msg": "a"}))], "commit_msg": "b"}),
            json!({"changes": [file(json!({"commit_msg": "a"})), file(json!({"commit_msg": "b"}))]}),
            json!({"changes": [file(json!({"atomic": true})), file(json!({}))], "commit_msg": "m"}),
        ] {
            let mut call = refused.clone();
            normalize_change_value(&mut call);
            let errors = validate_change_value(&call);
            assert!(
                errors
                    .iter()
                    .any(|e| e.field == "key" && e.message.contains("beside `changes`")),
                "{refused}: {errors:?}"
            );
            assert!(call["changes"][0]["payload"].get("commit_msg").is_none());
        }
    }

    #[test]
    fn a_call_already_in_shape_is_borrowed() {
        let call = json!({"changes": [{"target": "file:a", "mode": "delete"}]});
        assert!(matches!(shaped("write", &call), Cow::Borrowed(_)));
        assert!(matches!(
            shaped("watch", &json!({"paths": "[]"})),
            Cow::Borrowed(_)
        ));
    }
}
