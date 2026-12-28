use std::borrow::Cow;

use serde_json::{Map, Value};

use crate::adjustment::Adjustment;

pub type Note = (usize, Adjustment);

const CHANGE_KEYS: [&str; 3] = ["target", "mode", "payload"];

const ONE_COMMIT_KEYS: [&str; 2] = ["commit_msg", "conflict_markers_reason"];

const WHOLE_WRITE_KEYS: [&str; 2] = ["atomic", "preview"];

const MAX_INSERTED_CLOSERS: usize = 3;
const SNIPPET_BYTES: usize = 40;

const ARRAY_IN_STRING: &str = "a string that is wholly one JSON array means that array";
const OBJECT_IN_STRING: &str = "a string that is wholly one JSON object means that object";
const SEND_AN_ARRAY: &str = "send a JSON array, not a string holding one";
const SEND_AN_OBJECT: &str = "send a JSON object, not a string holding one";
const KEYS_IN_PAYLOAD: &str = "a change item's own keys go in its payload";
const SAME_KEY_TWICE: &str = "payload already states the same value";
const ONE_COMMIT: &str = "one write makes one commit";
const WHOLE_WRITE: &str = "it applies to the whole write";
const STRAY_PUNCTUATION: &str = "an item key inside stray punctuation means that key";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Container {
    Array,
    Object,
}

impl Container {
    fn opener(self) -> char {
        match self {
            Self::Array => '[',
            Self::Object => '{',
        }
    }

    fn noun(self) -> &'static str {
        match self {
            Self::Array => "array",
            Self::Object => "object",
        }
    }

    fn holds(self, value: &Value) -> bool {
        match self {
            Self::Array => value.is_array(),
            Self::Object => value.is_object(),
        }
    }

    fn unwrapped_reason(self) -> &'static str {
        match self {
            Self::Array => ARRAY_IN_STRING,
            Self::Object => OBJECT_IN_STRING,
        }
    }

    fn healed_reason(self) -> &'static str {
        match self {
            Self::Array => SEND_AN_ARRAY,
            Self::Object => SEND_AN_OBJECT,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RepairKind {
    Unwrapped,
    ClosersInserted,
    Unparsed,
}

impl RepairKind {
    fn code(self) -> &'static str {
        match self {
            Self::Unwrapped => "unwrapped",
            Self::ClosersInserted => "closers_inserted",
            Self::Unparsed => "unparsed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Repair {
    pub kind: RepairKind,
    pub field: &'static str,
}

impl std::fmt::Display for Repair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.kind.code(), self.field)
    }
}

#[derive(Default)]
struct Shaping {
    notes: Vec<Note>,
    repairs: Vec<Repair>,
}

impl Shaping {
    fn healed(&self) -> bool {
        self.repairs
            .iter()
            .any(|repair| repair.kind == RepairKind::ClosersInserted)
    }

    fn record(&mut self, kind: RepairKind, field: &'static str) {
        let repair = Repair { kind, field };
        if !self.repairs.contains(&repair) {
            self.repairs.push(repair);
        }
    }
}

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
    shape(tool, payload).notes
}

pub fn repairs(tool: &str, payload: &Value) -> Vec<Repair> {
    if in_shape(tool, payload) {
        return Vec::new();
    }
    shape(tool, &mut payload.clone()).repairs
}

fn shape(tool: &str, payload: &mut Value) -> Shaping {
    let Some(key) = items_key(tool) else {
        return Shaping::default();
    };
    if in_shape(tool, payload) {
        return Shaping::default();
    }
    if key != "changes" {
        return shape_with(key, payload, true);
    }
    let received = payload.clone();
    let shaping = shape_with(key, payload, true);
    if !shaping.healed() || is_valid_write(payload) {
        return shaping;
    }
    *payload = received;
    shape_with(key, payload, false)
}

fn is_valid_write(payload: &Value) -> bool {
    let mut judged = payload.clone();
    crate::change_validation::normalize_change_value(&mut judged);
    crate::change_validation::validate_change_value(&judged).is_empty()
}

fn shape_with(key: &'static str, payload: &mut Value, heal: bool) -> Shaping {
    let mut shaping = Shaping::default();
    let Some(call) = payload.as_object_mut() else {
        return shaping;
    };
    if let Some(value) = call.get_mut(key) {
        unwrap_string(value, Container::Array, heal, (0, key, key), &mut shaping);
    }
    if !matches!(key, "changes" | "commands") {
        return shaping;
    }
    let Some(items) = call.get_mut(key).and_then(Value::as_array_mut) else {
        return shaping;
    };
    for (index, item) in items.iter_mut().enumerate() {
        let Some(item) = item.as_object_mut() else {
            continue;
        };
        let location = format!("{key}[{index}]");
        if key == "changes" {
            restore_garbled_keys(item, index, &location, &mut shaping.notes);
        }
        if let Some(value) = item.get_mut("payload") {
            unwrap_string(
                value,
                Container::Object,
                heal,
                (index, &format!("{location}.payload"), "payload"),
                &mut shaping,
            );
        }
        if key == "changes" {
            fold_into_payload(item, index, &location, &mut shaping.notes);
        }
    }
    if key == "changes" {
        hoist_call_keys(call, &mut shaping.notes);
    }
    shaping
}

fn unwrap_string(
    value: &mut Value,
    expected: Container,
    heal: bool,
    (index, location, field): (usize, &str, &'static str),
    shaping: &mut Shaping,
) {
    let Some(text) = value.as_str() else {
        return;
    };
    if let Some(held) = parse_as(text, expected) {
        *value = held;
        shaping.record(RepairKind::Unwrapped, field);
        shaping.notes.push((
            index,
            Adjustment::new(
                location,
                "a JSON string",
                format!("the {} it holds", expected.noun()),
                expected.unwrapped_reason(),
            ),
        ));
        return;
    }
    let healed = heal
        .then(|| insert_missing_closers(text))
        .flatten()
        .and_then(|(healed, inserted)| Some((parse_as(&healed, expected)?, inserted)));
    if let Some((held, inserted)) = healed {
        *value = held;
        shaping.record(RepairKind::ClosersInserted, field);
        shaping.notes.push((
            index,
            Adjustment::new(
                location,
                format!("a JSON string missing closing `{inserted}`"),
                format!(
                    "the {} it holds with `{inserted}` inserted",
                    expected.noun()
                ),
                expected.healed_reason(),
            ),
        ));
    } else if parse_failure(text, expected).is_some() {
        shaping.record(RepairKind::Unparsed, field);
    }
}

fn parse_as(text: &str, expected: Container) -> Option<Value> {
    serde_json::from_str(text)
        .ok()
        .filter(|value| expected.holds(value))
}

fn insert_missing_closers(text: &str) -> Option<(String, String)> {
    let mut healed = String::with_capacity(text.len() + MAX_INSERTED_CLOSERS);
    let mut inserted = String::new();
    let mut owed = Vec::new();
    let (mut in_string, mut escaped) = (false, false);
    for c in text.chars() {
        if in_string {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                in_string = false;
            }
            healed.push(c);
            continue;
        }
        match c {
            '"' => in_string = true,
            '{' => owed.push('}'),
            '[' => owed.push(']'),
            '}' | ']' => loop {
                let closer = owed.pop()?;
                if closer == c {
                    break;
                }
                healed.push(closer);
                inserted.push(closer);
            },
            _ => {}
        }
        healed.push(c);
    }
    if in_string {
        return None;
    }
    while let Some(closer) = owed.pop() {
        healed.push(closer);
        inserted.push(closer);
    }
    (1..=MAX_INSERTED_CLOSERS)
        .contains(&inserted.len())
        .then_some((healed, inserted))
}

fn parse_failure(text: &str, expected: Container) -> Option<serde_json::Error> {
    if !text.trim_start().starts_with(expected.opener()) {
        return None;
    }
    serde_json::from_str::<Value>(text).err()
}

fn snippet(text: &str, error: &serde_json::Error) -> String {
    let line_start: usize = text
        .split_inclusive('\n')
        .take(error.line().saturating_sub(1))
        .map(str::len)
        .sum();
    let at = (line_start + error.column()).min(text.len());
    let mut start = at.saturating_sub(SNIPPET_BYTES);
    while !text.is_char_boundary(start) {
        start -= 1;
    }
    let mut end = (at + SNIPPET_BYTES).min(text.len());
    while !text.is_char_boundary(end) {
        end += 1;
    }
    format!(
        "{}{}{}",
        if start > 0 { "\u{2026}" } else { "" },
        text[start..end].replace(char::is_control, " "),
        if end < text.len() { "\u{2026}" } else { "" }
    )
}

pub fn parse_refusal(location: &str, text: &str, expected: Container) -> Option<String> {
    let error = parse_failure(text, expected)?;
    let noun = expected.noun();
    // WHY: The snippet comes last so the first 160 characters, which failures are counted by, stay the same.
    Some(format!(
        "`{location}` is a string whose JSON does not parse: {error}. Send `{location}` as a JSON {noun}, not as a string holding one. Near the error: {}",
        snippet(text, &error)
    ))
}

pub fn unread_string(tool: &str, payload: &Value) -> Option<String> {
    let refusal = |location: &str, text: &str, expected: Container| {
        parse_refusal(location, text, expected).unwrap_or_else(|| {
            format!(
                "`{location}` must be a JSON {}; got a string",
                expected.noun()
            )
        })
    };
    let key = items_key(tool)?;
    match payload.get(key)? {
        Value::String(text) => Some(refusal(key, text, Container::Array)),
        Value::Array(items) if matches!(key, "changes" | "commands") => {
            items.iter().enumerate().find_map(|(index, item)| {
                let text = item.get("payload")?.as_str()?;
                Some(refusal(
                    &format!("{key}[{index}].payload"),
                    text,
                    Container::Object,
                ))
            })
        }
        _ => None,
    }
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

pub fn is_change_tool_name(name: &str) -> bool {
    name == "write" || name.ends_with("__write") || name == "change" || name.ends_with("__change")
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
                json!("[\"uri1\"], \"uri2\"]"),
                json!("[{\"a\": 1,]"),
                json!("[{\"a\" 1}"),
                json!("[[[[\"a\""),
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

    fn healed(tool: &str, mut call: Value) -> (Value, Vec<String>, Vec<String>) {
        let codes = repairs(tool, &call).iter().map(Repair::to_string).collect();
        let notes = normalize(tool, &mut call);
        assert!(normalize(tool, &mut call.clone()).is_empty(), "{call}");
        let notes = notes.iter().map(|(_, note)| note.to_string()).collect();
        (call, notes, codes)
    }

    #[test]
    fn a_write_missing_the_brace_before_its_bracket_is_healed() {
        let sent = r#"[{"target":"file:lib/core/AxiosHeaders.js","mode":"patch","payload":{"old_string":"a","new_string":"b"}]"#;
        let (mut call, notes, codes) = healed("write", json!({ "changes": sent }));
        assert_eq!(
            call["changes"],
            json!([{"target": "file:lib/core/AxiosHeaders.js", "mode": "patch",
                    "payload": {"old_string": "a", "new_string": "b"}}])
        );
        assert_eq!(
            notes,
            ["Adjusted: `changes` a JSON string missing closing `}` \u{2192} the array it holds with `}` inserted (send a JSON array, not a string holding one)."]
        );
        assert_eq!(codes, ["closers_inserted:changes"]);
        normalize_change_value(&mut call);
        assert!(validate_change_value(&call).is_empty());
    }

    #[test]
    fn up_to_three_missing_closers_are_inserted_for_every_verb() {
        for (tool, key, sent, meant) in [
            (
                "write",
                "changes",
                r#"[{"target":"cairn:~/a","mode":"append","payload":{"n":"]}\""}},{"target":"cairn:~/b","mode":"append","payload":{"n":1}]"#,
                json!([{"target": "cairn:~/a", "mode": "append", "payload": {"n": "]}\""}},
                       {"target": "cairn:~/b", "mode": "append", "payload": {"n": 1}}]),
            ),
            (
                "write",
                "changes",
                r#"[{"target":"cairn:~/a","mode":"append","payload":{"n":1"#,
                json!([{"target": "cairn:~/a", "mode": "append", "payload": {"n": 1}}]),
            ),
            (
                "read",
                "paths",
                r#"["file:a", "file:b""#,
                json!(["file:a", "file:b"]),
            ),
            (
                "search",
                "items",
                r#"[{"query":"a"]"#,
                json!([{"query": "a"}]),
            ),
            (
                "run",
                "commands",
                r#"[{"target":"t","payload":{"args":["x"}]"#,
                json!([{"target": "t", "payload": {"args": ["x"]}}]),
            ),
        ] {
            let (call, notes, codes) = healed(tool, json!({ key: sent }));
            assert_eq!(call[key], meant, "{tool}");
            assert_eq!(notes.len(), 1, "{tool}: {notes:?}");
            assert_eq!(codes, [format!("closers_inserted:{key}")]);
        }
        for (tool, key) in [("write", "changes"), ("run", "commands")] {
            let item =
                json!({"target": "cairn:~/a", "mode": "append", "payload": r#"{"a":{"b":1}"#});
            let (call, notes, codes) = healed(tool, json!({ key: [item] }));
            assert_eq!(call[key][0]["payload"], json!({"a": {"b": 1}}));
            assert!(
                notes[0].contains(&format!("`{key}[0].payload`")),
                "{}",
                notes[0]
            );
            assert_eq!(codes, ["closers_inserted:payload"]);
        }
    }

    #[test]
    fn json_that_stays_broken_is_refused_with_its_parse_error() {
        for sent in [
            r#"[{"target":"file:a","mode":"patch","payload":{"new_string": "abc]"#,
            r#"["uri1"], "uri2"]"#,
            r#"[{"a" 1}]"#,
            r#"[[[[1"#,
        ] {
            for (tool, key) in [
                ("read_batch", "paths"),
                ("search", "items"),
                ("write", "changes"),
                ("run", "commands"),
            ] {
                let (call, notes, codes) = healed(tool, json!({ key: sent }));
                assert!(notes.is_empty(), "{notes:?}");
                assert_eq!(codes, [format!("unparsed:{key}")]);
                let said = unread_string(tool, &call).unwrap();
                assert!(
                    said.contains(" at line 1 column ")
                        && said.contains(&format!("Send `{key}` as a JSON array")),
                    "{said}"
                );
                if tool == "write" {
                    assert_eq!(validate_change_value(&call)[0].message, said);
                }
            }
        }
    }

    #[test]
    fn a_healed_write_that_is_not_a_valid_write_is_refused_as_sent() {
        let sent = r#"[{"target":"cairn:~/a","payload":{"n":1}]"#;
        let (call, notes, codes) = healed("write", json!({ "changes": sent }));
        assert_eq!(call["changes"], sent);
        assert!(notes.is_empty(), "{notes:?}");
        assert_eq!(codes, ["unparsed:changes"]);
        assert!(validate_change_value(&call)[0]
            .message
            .contains("does not parse"));

        let item =
            |payload: &str| json!({"target": "cairn:~/a", "mode": "append", "payload": payload});
        let (call, _, codes) = healed(
            "write",
            json!({"changes": [item(r#"{"a":1"#), item(r#"{"a":"1"#)]}),
        );
        assert_eq!(call["changes"][0]["payload"], r#"{"a":1"#);
        assert_eq!(codes, ["unparsed:payload"]);
        let errors = validate_change_value(&call);
        assert_eq!(errors.len(), 2, "{errors:?}");
        assert!(
            errors[1].message.contains("`changes[1].payload`"),
            "{errors:?}"
        );
    }

    #[test]
    fn plain_text_is_refused_without_a_parse_error() {
        for (tool, key) in [("read", "paths"), ("search", "items"), ("run", "commands")] {
            let call = json!({ key: "git status" });
            assert_eq!(
                unread_string(tool, &call).unwrap(),
                format!("`{key}` must be a JSON array; got a string")
            );
            assert!(repairs(tool, &call).is_empty());
        }
        let errors = validate_change_value(&json!({"changes": "foo"}));
        assert_eq!(
            errors[0].message,
            "'changes' must be an array of change items; got string"
        );
    }

    #[test]
    fn a_parse_error_shows_a_bounded_piece_of_the_text_around_it() {
        let sent = format!(
            "[\n\"{}\" \"\u{e9}{}\"]",
            "\u{e9}".repeat(300),
            "y".repeat(300)
        );
        let said = unread_string("read", &json!({ "paths": sent })).unwrap();
        let near = said.split("Near the error: ").nth(1).unwrap();
        assert!(near.contains("\u{e9}\" \"\u{e9}yy"), "{near}");
        assert!(near.len() < 100, "{near}");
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
