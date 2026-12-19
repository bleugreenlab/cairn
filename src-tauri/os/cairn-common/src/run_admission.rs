//! A `run` call's or item's `admission`: what its caller states about work
//! Cairn cannot see inside it (cairn/8888), read into one canonical shape
//! before anything runs. Beside `commands` it is one statement for the whole
//! batch; on an item it is that item's, and the run handler combines the two
//! (`StatedAdmission::with_call`).
//!
//! The grammar follows tenets 1463 and 1464: a statement is refused only when
//! it cannot be carried out (a key with no single meaning, a class or size that
//! names nothing, a floor of zero), and every other mismatch is carried out
//! and named in an `Adjusted:` line: an alias, a spelling of a class or a size,
//! a statement that states nothing, a class at or below what the command
//! already classifies as, and an admission on an item, or a batch, no machine
//! runs.
//!
//! The canonical form a statement leaves with is
//! `{class: "<wire name>", memory: <bytes>, exclusive: true}`, each key present
//! only when it states something.

use serde_json::{Map, Value};

use crate::adjustment::{unique_nearest, Adjustment};

/// The key a statement lives under, beside `commands` or on an item.
pub const ADMISSION_KEY: &str = "admission";

/// The keys an `admission` takes.
pub const ADMISSION_KEYS: &[&str] = &["class", "memory", "exclusive"];

/// Other names for the keys inside `admission`, each with one meaning.
const INNER_ALIASES: &[(&str, &str)] = &[
    ("mem", "memory"),
    ("memoryBytes", "memory"),
    ("ram", "memory"),
    ("alone", "exclusive"),
    ("kind", "class"),
];

/// The wire names of the classes a caller may state: every command class
/// but `other`, heaviest first. This module names no wire type, so it reads
/// classes by name; the executor protocol's tests hold this list to
/// `CellCommandClass::STATABLE`.
pub const STATABLE_CLASS_NAMES: [&str; 7] = [
    "releaseBuild",
    "cargoClippy",
    "cargoTest",
    "cargoCheck",
    "build",
    "typecheck",
    "vitest",
];

/// Item keys that mean `admission` itself.
const ITEM_ALIASES: &[&str] = &["resources", "reservation"];

/// The largest floor a statement may name: past any machine Cairn enrolls, so
/// a larger figure is a unit mistake rather than a requirement.
const MAX_MEMORY_BYTES: u64 = 1 << 40;

const ACCEPTED_SIZES: &str = "integer bytes, or a size with a binary suffix such as \"16GiB\", \"16 GiB\" or \"512MiB\" (a decimal suffix such as \"16GB\" is read as a power of ten)";

/// Move every key that means `admission`, or one of its keys, under
/// `admission` in `map`, the call or one item. Runs before the map's own keys
/// are judged, so an alias is never refused as an unknown key.
pub fn gather_admission(
    map: &mut Map<String, Value>,
    prefix: &str,
    adjustments: &mut Vec<Adjustment>,
    findings: &mut Vec<String>,
) {
    for alias in ITEM_ALIASES {
        let Some(value) = map.remove(*alias) else {
            continue;
        };
        let location = format!("{prefix}{alias}");
        match map.get(ADMISSION_KEY) {
            Some(existing) if existing != &value => findings.push(format!(
                "`{location}` conflicts with `{prefix}{ADMISSION_KEY}`; provide one value"
            )),
            _ => {
                map.insert(ADMISSION_KEY.into(), value);
                adjustments.push(Adjustment::new(
                    location,
                    format!("`{alias}`"),
                    format!("`{ADMISSION_KEY}`"),
                    "a run states its admission under `admission`",
                ));
            }
        }
    }
    for key in ADMISSION_KEYS {
        let Some(value) = map.remove(*key) else {
            continue;
        };
        let location = format!("{prefix}{key}");
        let admission = map
            .entry(ADMISSION_KEY)
            .or_insert_with(|| Value::Object(Map::new()));
        let Some(admission) = admission.as_object_mut() else {
            findings.push(format!(
                "`{location}` cannot join `{prefix}{ADMISSION_KEY}`, which is not an object"
            ));
            continue;
        };
        if admission
            .get(*key)
            .is_some_and(|existing| existing != &value)
        {
            findings.push(format!(
                "`{location}` conflicts with `{prefix}{ADMISSION_KEY}.{key}`; provide one value"
            ));
            continue;
        }
        admission.insert((*key).into(), value);
        adjustments.push(Adjustment::new(
            location,
            format!("`{key}`"),
            format!("`{ADMISSION_KEY}.{key}`"),
            "admission keys belong under `admission`",
        ));
    }
}

/// Where a statement was made, which words its `Adjusted:` lines use.
#[derive(Clone, Copy)]
enum Scope {
    Item,
    Call,
}

impl Scope {
    fn unplaced(self) -> &'static str {
        match self {
            Self::Item => "only command, inline code and skill-script items are placed on a machine, and this item kind is not",
            Self::Call => "only command, inline code and skill-script items are placed on a machine, and this batch has none",
        }
    }

    fn empty(self) -> &'static str {
        match self {
            Self::Item => {
                "the admission stated nothing, so the item runs as its command classifies"
            }
            Self::Call => {
                "the admission stated nothing, so the batch runs as its commands classify"
            }
        }
    }
}

/// Read item `index`'s `admission` into its canonical shape, or take it away
/// when it states nothing, naming each change.
pub fn normalize_item_admission(
    item: &mut Map<String, Value>,
    index: usize,
    adjustments: &mut Vec<Adjustment>,
    findings: &mut Vec<String>,
) {
    let placed = is_process_item(item);
    normalize_admission(
        item,
        &format!("commands[{index}].{ADMISSION_KEY}"),
        placed,
        Scope::Item,
        adjustments,
        findings,
    );
}

/// Read the call's own `admission`, the statement for its whole batch, into
/// its canonical shape. It applies when any of `items` is placed on a machine,
/// or when the call re-runs a recorded batch (`rerun`), whose items are judged
/// once they are expanded.
pub fn normalize_call_admission(
    call: &mut Map<String, Value>,
    items: &[Value],
    rerun: bool,
    adjustments: &mut Vec<Adjustment>,
    findings: &mut Vec<String>,
) {
    let placed = rerun
        || items
            .iter()
            .filter_map(Value::as_object)
            .any(is_process_item);
    normalize_admission(
        call,
        ADMISSION_KEY,
        placed,
        Scope::Call,
        adjustments,
        findings,
    );
}

fn normalize_admission(
    map: &mut Map<String, Value>,
    location: &str,
    placed: bool,
    scope: Scope,
    adjustments: &mut Vec<Adjustment>,
    findings: &mut Vec<String>,
) {
    let Some(raw) = map.remove(ADMISSION_KEY) else {
        return;
    };
    let Value::Object(mut admission) = raw.clone() else {
        findings.push(format!(
            "`{location}` must be an object with any of {}",
            key_list()
        ));
        return;
    };
    // Inner keys first, so an alias is mapped before its value is read.
    for key in admission.keys().cloned().collect::<Vec<_>>() {
        if ADMISSION_KEYS.contains(&key.as_str()) {
            continue;
        }
        let meant = INNER_ALIASES
            .iter()
            .find(|(alias, _)| crate::adjustment::fold(alias) == crate::adjustment::fold(&key))
            .map(|(_, meant)| *meant)
            .or_else(|| unique_nearest(&key, ADMISSION_KEYS));
        let Some(meant) = meant else {
            findings.push(format!(
                "unknown key `{location}.{key}`: an admission takes {}",
                key_list()
            ));
            continue;
        };
        let value = admission.remove(&key).expect("listed key");
        if admission
            .get(meant)
            .is_some_and(|existing| existing != &value)
        {
            findings.push(format!(
                "`{location}.{key}` conflicts with `{location}.{meant}`; provide one value"
            ));
            continue;
        }
        admission.insert(meant.into(), value);
        adjustments.push(Adjustment::new(
            format!("{location}.{key}"),
            format!("`{key}`"),
            format!("`{meant}`"),
            "one admission key has that meaning",
        ));
    }

    let mut canonical = Map::new();
    let mut stated_class: Option<&str> = None;
    if let Some(value) = admission.get("class") {
        match parse_class(value) {
            Ok((class, spelled)) => {
                if spelled != class {
                    adjustments.push(Adjustment::new(
                        format!("{location}.class"),
                        format!("`{spelled}`"),
                        format!("`{class}`"),
                        "a class is named by its wire name",
                    ));
                }
                stated_class = Some(class);
            }
            Err(reason) => findings.push(format!("`{location}.class` {reason}")),
        }
    }
    if let Some(value) = admission.get("memory") {
        match parse_memory(value) {
            Ok((bytes, echo)) => {
                if let Some(echo) = echo {
                    adjustments.push(Adjustment::new(
                        format!("{location}.memory"),
                        compact(value),
                        echo,
                        "a size is read in bytes, and a decimal suffix is a power of ten",
                    ));
                }
                canonical.insert("memory".into(), Value::from(bytes));
            }
            Err(reason) => findings.push(format!("`{location}.memory` {reason}")),
        }
    }
    let mut exclusive = false;
    if let Some(value) = admission.get("exclusive") {
        match value {
            Value::Bool(flag) => exclusive = *flag,
            other => findings.push(format!(
                "`{location}.exclusive` must be true or false, not {}",
                compact(other)
            )),
        }
    }

    if !placed {
        adjustments.push(Adjustment::new(
            location,
            compact(&raw),
            "ignored",
            scope.unplaced(),
        ));
        return;
    }
    // Whether a stated class raises what the command classifies as is the
    // run handler's to judge, since classifying a command is behaviour of the
    // executor wire this module does not name.
    if let Some(class) = stated_class {
        canonical.insert("class".into(), Value::from(class));
    }
    if exclusive {
        canonical.insert("exclusive".into(), Value::Bool(true));
    }
    if canonical.is_empty() {
        if admission
            .iter()
            .all(|(key, value)| key == "exclusive" && value == &Value::Bool(false))
        {
            adjustments.push(Adjustment::new(
                location,
                compact(&raw),
                "no statement",
                scope.empty(),
            ));
        }
        return;
    }
    map.insert(ADMISSION_KEY.into(), Value::Object(canonical));
}

/// Whether an item runs as a process on a machine: a shell `command`, inline
/// `code` outside a REPL, or a skill script.
fn is_process_item(item: &Map<String, Value>) -> bool {
    if item.contains_key("waitFor") || item.contains_key("repl") {
        return false;
    }
    item.contains_key("command")
        || item.contains_key("code")
        || item
            .get("target")
            .and_then(Value::as_str)
            .is_some_and(|target| {
                target.starts_with("cairn://skills/") || is_scoped_tool_target(target)
            })
}

pub fn is_scoped_tool_target(target: &str) -> bool {
    use cairn_uri::{delegate_thread_descendant, parse_uri, CairnResource};
    let relative;
    let target = if let Some(suffix) = cairn_uri::home_relative_suffix(target) {
        relative = format!("cairn://p/example/1/1/node/{suffix}");
        &relative
    } else if let Some(suffix) = cairn_uri::project_relative_suffix(target) {
        relative = format!("cairn://p/example/{suffix}");
        &relative
    } else {
        target
    };
    matches!(
        parse_uri(target).and_then(|resource| delegate_thread_descendant(resource).ok()),
        Some(CairnResource::ThreadTool { .. } | CairnResource::NodeTool { .. })
    )
}

/// The wire name of the class `value` names, with the spelling it arrived in.
fn parse_class(value: &Value) -> Result<(&'static str, String), String> {
    let accepted = || {
        STATABLE_CLASS_NAMES
            .iter()
            .map(|class| format!("`{class}`"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let Value::String(spelled) = value else {
        return Err(format!(
            "must name a class, one of {}, not {}",
            accepted(),
            compact(value)
        ));
    };
    let folded: String = spelled
        .chars()
        .filter(|c| !matches!(c, ' ' | '-' | '_'))
        .flat_map(char::to_lowercase)
        .collect();
    if folded == "other" {
        return Err(format!(
            "`other` states nothing: omit class and state memory for work no class names, or omit admission when the item is classified from its command already. A stated class is one of {}",
            accepted()
        ));
    }
    let phrase = match folded.as_str() {
        "tsc" => Some("typecheck"),
        "vitebuild" => Some("build"),
        _ => None,
    };
    match phrase.or_else(|| {
        STATABLE_CLASS_NAMES
            .into_iter()
            .find(|class| class.to_ascii_lowercase() == folded)
    }) {
        Some(class) => Ok((class, spelled.clone())),
        None => Err(format!(
            "names no class Cairn admits by: `{spelled}`. A stated class is one of {}; for work none of them names, omit class and state memory",
            accepted()
        )),
    }
}

/// The bytes `value` names, and the echo an `Adjusted:` line carries when its
/// spelling was not already integer bytes or a binary size.
fn parse_memory(value: &Value) -> Result<(u64, Option<String>), String> {
    let (bytes, echo) = match value {
        Value::Number(number) => match number.as_u64() {
            Some(bytes) => (bytes, None),
            None if number.as_i64().is_some_and(|n| n < 0) => {
                return Err(format!("cannot be negative: state {ACCEPTED_SIZES}"))
            }
            None => {
                return Err(format!(
                    "must be whole bytes, not {number}: state {ACCEPTED_SIZES}"
                ))
            }
        },
        Value::String(text) => parse_size(text)?,
        other => return Err(format!("must be {ACCEPTED_SIZES}, not {}", compact(other))),
    };
    if bytes == 0 {
        return Err(
            "0 states no floor: omit memory or give a positive size, for example \"16GiB\""
                .to_string(),
        );
    }
    if bytes > MAX_MEMORY_BYTES {
        return Err(format!(
            "is over 1 TiB, more than any machine Cairn admits on: state {ACCEPTED_SIZES}"
        ));
    }
    Ok((bytes, echo))
}

fn parse_size(text: &str) -> Result<(u64, Option<String>), String> {
    let trimmed = text.trim();
    if trimmed.starts_with('-') {
        return Err(format!("cannot be negative: state {ACCEPTED_SIZES}"));
    }
    let split = trimmed
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(trimmed.len());
    let (number, unit) = trimmed.split_at(split);
    let spaced = unit.starts_with(' ');
    let unit = unit.trim();
    let unreadable = || format!("names no size: `{text}`. State {ACCEPTED_SIZES}");
    let quantity: f64 = number.parse().map_err(|_| unreadable())?;
    if !quantity.is_finite() {
        return Err(unreadable());
    }
    let (multiplier, canonical_unit, decimal) = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => (1_u64, "", false),
        "kib" => (1 << 10, "KiB", false),
        "mib" => (1 << 20, "MiB", false),
        "gib" => (1 << 30, "GiB", false),
        "tib" => (1 << 40, "TiB", false),
        "kb" => (1_000, "KB", true),
        "mb" => (1_000_000, "MB", true),
        "gb" => (1_000_000_000, "GB", true),
        "tb" => (1_000_000_000_000, "TB", true),
        _ => return Err(unreadable()),
    };
    let bytes = (quantity * multiplier as f64).round();
    if bytes > u64::MAX as f64 {
        return Err(format!(
            "is over 1 TiB, more than any machine Cairn admits on: state {ACCEPTED_SIZES}"
        ));
    }
    let bytes = bytes as u64;
    // `16GiB` and `512MiB` are the documented spellings; anything else is
    // echoed in the figure it was read as.
    let canonical = !spaced && unit == canonical_unit && !number.contains('.');
    let echo = (decimal || !canonical).then(|| {
        format!(
            "{bytes} bytes ({:.1} GiB)",
            bytes as f64 / (1_u64 << 30) as f64
        )
    });
    Ok((bytes, echo))
}

fn key_list() -> String {
    ADMISSION_KEYS
        .iter()
        .map(|key| format!("`{key}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn compact(value: &Value) -> String {
    let rendered = value.to_string();
    if rendered.chars().count() <= 60 {
        rendered
    } else {
        "{...}".to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::run_grammar::normalize_run_input;
    use serde_json::json;

    const GIB: u64 = 1 << 30;

    fn normalized(call: Value) -> (Value, Vec<String>) {
        let (value, adjustments) = normalize_run_input(&call).expect("carried out");
        (value, adjustments.iter().map(ToString::to_string).collect())
    }

    fn refused(call: Value) -> String {
        normalize_run_input(&call).expect_err("refused")
    }

    /// The item every SDK's test sends reads into the statement the fixture
    /// names.
    #[test]
    fn the_sdk_fixture_reads_into_its_canonical_statement() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../fixtures/run-admission/item.json"))
                .unwrap();
        let (value, lines) = normalized(json!({"commands": [fixture["item"].clone()]}));
        assert_eq!(value["commands"][0]["admission"], fixture["canonical"]);
        assert!(lines.is_empty(), "{lines:?}");
    }

    #[test]
    fn a_canonical_admission_is_carried_without_a_line() {
        let (value, lines) = normalized(json!({"commands": [{
            "code": "print(1)", "interpreter": "python",
            "admission": {"class": "releaseBuild", "memory": "18GiB", "exclusive": true}
        }]}));
        assert_eq!(
            value["commands"][0]["admission"],
            json!({"class": "releaseBuild", "memory": 18 * GIB, "exclusive": true})
        );
        assert!(lines.is_empty(), "{lines:?}");
    }

    #[test]
    fn each_alias_is_mapped_and_named() {
        for (inner, meant, value) in [
            ("mem", "memory", json!("2GiB")),
            ("memoryBytes", "memory", json!(2 * GIB)),
            ("ram", "memory", json!("2GiB")),
            ("alone", "exclusive", json!(true)),
            ("kind", "class", json!("cargoTest")),
        ] {
            let (normalized, lines) = normalized(json!({"commands": [{
                "code": "x", "interpreter": "python", "admission": {inner: value}
            }]}));
            assert!(
                normalized["commands"][0]["admission"].get(meant).is_some(),
                "{inner}: {normalized}"
            );
            assert!(
                lines
                    .iter()
                    .any(|line| line.contains(&format!("`{inner}` → `{meant}`"))),
                "{lines:?}"
            );
        }
        for alias in ["resources", "reservation"] {
            let (normalized, lines) = normalized(json!({"commands": [{
                "code": "x", "interpreter": "python", alias: {"memory": "4GiB"}
            }]}));
            assert_eq!(
                normalized["commands"][0]["admission"],
                json!({"memory": 4 * GIB})
            );
            assert!(
                lines[0].contains(&format!("`{alias}` → `admission`")),
                "{lines:?}"
            );
        }
    }

    #[test]
    fn bare_keys_move_under_the_admission_of_the_level_they_were_given_at() {
        let (value, lines) = normalized(json!({"commands": [{
            "code": "x", "interpreter": "python",
            "class": "releaseBuild", "memory": "8GiB", "exclusive": true
        }]}));
        assert_eq!(
            value["commands"][0]["admission"],
            json!({"class": "releaseBuild", "memory": 8 * GIB, "exclusive": true})
        );
        assert_eq!(lines.len(), 3, "{lines:?}");

        let (value, lines) = normalized(json!({
            "commands": [{"code": "x", "interpreter": "python"}],
            "exclusive": true
        }));
        assert_eq!(value["admission"], json!({"exclusive": true}));
        assert!(value["commands"][0].get("admission").is_none(), "{value}");
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(
            lines[0].contains("`exclusive` → `admission.exclusive`"),
            "{lines:?}"
        );
    }

    /// The two-item call every SDK's test sends reads into the call-level
    /// statement the fixture names, with no line and its items untouched.
    #[test]
    fn a_call_level_admission_is_canonical_over_any_number_of_items() {
        let fixture: Value =
            serde_json::from_str(include_str!("../../../../fixtures/run-admission/call.json"))
                .unwrap();
        let (value, lines) = normalized(fixture["call"].clone());
        assert_eq!(value["admission"], fixture["canonical"]);
        assert_eq!(value["commands"], fixture["call"]["commands"]);
        assert!(lines.is_empty(), "{lines:?}");

        let (value, lines) = normalized(json!({
            "commands": [{"code": "x", "interpreter": "python"}],
            "admission": {"memory": "8GiB"}
        }));
        assert_eq!(value["admission"], json!({"memory": 8 * GIB}));
        assert!(value["commands"][0].get("admission").is_none(), "{value}");
        assert!(lines.is_empty(), "{lines:?}");
    }

    /// A call's statement and its items' own are separate statements the run
    /// handler combines, so items that differ are never a conflict.
    #[test]
    fn a_call_level_and_differing_item_level_admissions_are_both_kept() {
        let (value, lines) = normalized(json!({
            "commands": [
                {"command": "a", "admission": {"memory": "2GiB"}},
                {"command": "b", "admission": {"class": "cargoTest"}}
            ],
            "admission": {"memory": "8GiB", "exclusive": true}
        }));
        assert_eq!(
            value["admission"],
            json!({"memory": 8 * GIB, "exclusive": true})
        );
        assert_eq!(
            value["commands"][0]["admission"],
            json!({"memory": 2 * GIB})
        );
        assert_eq!(
            value["commands"][1]["admission"],
            json!({"class": "cargoTest"})
        );
        assert!(lines.is_empty(), "{lines:?}");
    }

    #[test]
    fn a_call_level_admission_reads_its_spellings_and_refusals_at_its_own_location() {
        let (value, lines) = normalized(json!({
            "commands": [{"command": "a"}, {"command": "b"}],
            "admission": {"mem": "16 GiB"}
        }));
        assert_eq!(value["admission"], json!({"memory": 16 * GIB}));
        assert!(
            lines[0].contains("admission.mem") && lines[0].contains("`memory`"),
            "{lines:?}"
        );
        assert!(lines[1].contains("`admission.memory`"), "{lines:?}");

        let call = |admission: Value| json!({"commands": [{"command": "a"}, {"command": "b"}], "admission": admission});
        for (admission, location) in [
            (json!({"class": "other"}), "`admission.class`"),
            (json!({"memory": 0}), "`admission.memory`"),
            (json!({"priority": 1}), "`admission.priority`"),
        ] {
            let error = refused(call(admission));
            assert!(error.contains(location), "{error}");
        }

        let (value, lines) = normalized(json!({
            "commands": [{"command": "a"}],
            "admission": {"exclusive": false}
        }));
        assert!(value.get("admission").is_none(), "{value}");
        assert!(
            lines[0].contains("the batch runs as its commands classify"),
            "{lines:?}"
        );
    }

    #[test]
    fn a_call_level_admission_over_no_placed_item_is_ignored_and_named() {
        for item in [
            json!({"target": "cairn://mcp/axon/click"}),
            json!({"waitFor": {"duration": "3m"}}),
            json!({"code": "x", "interpreter": "python", "repl": "r"}),
        ] {
            let (value, lines) = normalized(json!({
                "commands": [item],
                "admission": {"memory": "8GiB"}
            }));
            assert!(value.get("admission").is_none(), "{value}");
            assert!(
                lines[0].contains("`admission`") && lines[0].contains("this batch has none"),
                "{lines:?}"
            );
        }
        // A re-run's recorded items are judged once they are expanded.
        let rerun = json!({"from": "cairn:~/batches/5", "admission": {"memory": "8GiB"}});
        let (value, lines) = normalized(rerun);
        assert_eq!(value["admission"], json!({"memory": 8 * GIB}));
        assert!(lines.is_empty(), "{lines:?}");
    }

    #[test]
    fn class_and_size_spellings_are_normalized_and_named() {
        for (spelled, wire) in [
            ("ReleaseBuild", "releaseBuild"),
            ("release-build", "releaseBuild"),
            ("release_build", "releaseBuild"),
            ("cargo test", "cargoTest"),
            ("cargo-test", "cargoTest"),
            ("cargo check", "cargoCheck"),
            ("cargo clippy", "cargoClippy"),
            ("tsc", "typecheck"),
            ("vite build", "build"),
        ] {
            let (value, lines) = normalized(json!({"commands": [{
                "code": "x", "interpreter": "python", "admission": {"class": spelled}
            }]}));
            assert_eq!(value["commands"][0]["admission"]["class"], json!(wire));
            assert!(lines[0].contains(&format!("`{wire}`")), "{lines:?}");
        }
        for (spelled, bytes, line) in [
            (json!("16GiB"), 16 * GIB, false),
            (json!("16 GiB"), 16 * GIB, true),
            (json!("512MiB"), 512 << 20, false),
            (json!(17_179_869_184_u64), 16 * GIB, false),
            (json!("16GB"), 16_000_000_000, true),
        ] {
            let (value, lines) = normalized(json!({"commands": [{
                "code": "x", "interpreter": "python", "admission": {"memory": spelled}
            }]}));
            assert_eq!(value["commands"][0]["admission"]["memory"], json!(bytes));
            assert_eq!(!lines.is_empty(), line, "{spelled}: {lines:?}");
        }
        let (_, lines) = normalized(json!({"commands": [{
            "code": "x", "interpreter": "python", "admission": {"memory": "16GB"}
        }]}));
        assert!(lines[0].contains("(14.9 GiB)"), "{lines:?}");
    }

    #[test]
    fn a_statement_of_nothing_runs_as_no_statement() {
        for admission in [json!({}), json!({"exclusive": false})] {
            let (value, lines) = normalized(json!({"commands": [{
                "command": "true", "admission": admission
            }]}));
            assert!(value["commands"][0].get("admission").is_none(), "{value}");
            assert!(lines[0].contains("stated nothing"), "{lines:?}");
        }
        // A class is carried by name; whether it raises the command's own is
        // the run handler's to judge.
        let (value, _) = normalized(json!({"commands": [{
            "command": "cargo check", "admission": {"class": "cargoTest"}
        }]}));
        assert_eq!(
            value["commands"][0]["admission"],
            json!({"class": "cargoTest"})
        );
    }

    #[test]
    fn an_admission_on_an_item_no_machine_runs_is_ignored_and_named() {
        for item in [
            json!({"target": "cairn://models/decide", "payload": {"args_json": {}}}),
            json!({"target": "cairn://mcp/axon/click"}),
            json!({"code": "x", "interpreter": "python", "repl": "r"}),
        ] {
            let mut item = item;
            item["admission"] = json!({"exclusive": true});
            let (value, lines) = normalized(json!({"commands": [item]}));
            assert!(value["commands"][0].get("admission").is_none(), "{value}");
            assert!(
                lines[0].contains("ignored") && lines[0].contains("not placed on a machine")
                    || lines[0].contains("are placed on a machine, and this item kind is not"),
                "{lines:?}"
            );
        }
        let (value, _) = normalized(json!({"commands": [{
            "target": "cairn://skills/x/scripts/y", "admission": {"exclusive": true}
        }]}));
        assert_eq!(
            value["commands"][0]["admission"],
            json!({"exclusive": true})
        );
    }

    #[test]
    fn what_cannot_be_carried_out_is_refused_saying_what_would_be() {
        let item =
            |admission: Value| json!({"commands": [{"command": "true", "admission": admission}]});
        let error = refused(item(json!({"priority": 1})));
        assert!(
            error.contains("unknown key `commands[0].admission.priority`")
                && error.contains("`class`, `memory`, `exclusive`"),
            "{error}"
        );
        let error = refused(item(json!({"class": "other"})));
        assert!(
            error.contains("omit class and state memory") && error.contains("`releaseBuild`"),
            "{error}"
        );
        let error = refused(item(json!({"class": "bogus"})));
        assert!(
            error.contains("names no class") && error.contains("`vitest`"),
            "{error}"
        );
        let error = refused(item(json!({"memory": 0})));
        assert!(
            error.contains(
                "0 states no floor: omit memory or give a positive size, for example \"16GiB\""
            ),
            "{error}"
        );
        let error = refused(item(json!({"memory": "16 gigs"})));
        assert!(error.contains("names no size: `16 gigs`"), "{error}");
        for negative in [json!(-1), json!("-1GiB")] {
            let error = refused(item(json!({"memory": negative})));
            assert!(error.contains("cannot be negative"), "{error}");
        }
        let error = refused(item(json!({"memory": "2TiB"})));
        assert!(error.contains("over 1 TiB"), "{error}");
        let error = refused(item(json!({"exclusive": "yes"})));
        assert!(error.contains("must be true or false"), "{error}");
    }
}
