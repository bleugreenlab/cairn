//! Write-payload key normalization against the resource contract.

use crate::callback::types::{ChangeItem, ChangeMode};
use cairn_common::adjustment::Adjustment;
use cairn_common::contract::{contract_for, describe_value, KeySpec, KeyType, MutationSpec};
use cairn_uri::ResourceKind;

/// Keys a mutation no longer reads but still accepts, unadvertised, because
/// callers written against the older contract send them and the behaviour they
/// asked for is now the default. Refusing one would cost the caller a turn and
/// teach it nothing; the handler ignores it.
pub fn retired_noop_keys(kind: ResourceKind, mode: ChangeMode) -> &'static [&'static str] {
    match (kind, mode) {
        // `confirm` once answered a refusal of a resolution over live work. A
        // resolution now stops that work on the first call and reports it.
        (ResourceKind::Issue, ChangeMode::Patch) => &["confirm"],
        (ResourceKind::Agents | ResourceKind::ProjectAgents, ChangeMode::Create)
        | (ResourceKind::Agent | ResourceKind::ProjectAgent, ChangeMode::Patch) => {
            &["tools", "disallowedTools"]
        }
        _ => &[],
    }
}

pub fn strip_retired_agent_keys(
    payload: &mut serde_json::Value,
    location: &str,
    adjustments: &mut Vec<Adjustment>,
) {
    let Some(map) = payload.as_object_mut() else {
        return;
    };
    for key in retired_noop_keys(ResourceKind::Agent, ChangeMode::Patch) {
        if map.remove(*key).is_some() {
            adjustments.push(Adjustment::new(
                format!("{location}.{key}"),
                format!("`{key}`"),
                "ignored",
                "every agent gets read, write and run",
            ));
        }
    }
}

/// Rank accepted spellings, but count all aliases of one canonical key as
/// one destination. A tie between different destinations remains ambiguous.
pub fn nearest_payload_key(
    key: &str,
    known: &[&str],
    specs: &[&'static MutationSpec],
) -> Option<&'static str> {
    let nearest = cairn_common::adjustment::nearest(key, known)?;
    let mut destinations: Vec<_> = specs
        .iter()
        .flat_map(|spec| spec.required.iter().chain(spec.optional.iter()))
        .filter(|spec| spec.satisfied_by(std::iter::once(nearest)))
        .map(|spec| spec.key)
        .collect();
    destinations.sort_unstable();
    destinations.dedup();
    let [canonical] = destinations.as_slice() else {
        return None;
    };
    let rivals: Vec<_> = known
        .iter()
        .copied()
        .filter(|candidate| {
            *candidate == nearest
                || !specs
                    .iter()
                    .flat_map(|spec| spec.required.iter().chain(spec.optional.iter()))
                    .filter(|spec| spec.key == *canonical)
                    .any(|spec| spec.satisfied_by(std::iter::once(*candidate)))
        })
        .collect();
    (cairn_common::adjustment::unique_nearest(key, &rivals) == Some(nearest)).then_some(*canonical)
}

/// Map each key the payload does not define onto the one declared key it can
/// only mean, wrap a lone scalar sent for a declared list of such scalars into
/// a one-element list, and report every change. A refusal carries the
/// `Adjusted:` lines made before it, so the caller sees what was done to its
/// input.
pub fn normalize_payload_keys(
    index: usize,
    item: &mut ChangeItem,
    kind: ResourceKind,
) -> Result<Vec<Adjustment>, String> {
    let mut adjustments = Vec::new();
    match normalize_into(index, item, kind, &mut adjustments) {
        Ok(()) => Ok(adjustments),
        Err(error) => Err(cairn_common::adjustment::with_summary(error, &adjustments)),
    }
}

/// How a value fits a declared key: the key it was sent under, or the key a
/// misspelling of it was mapped onto.
enum Fit {
    Fits,
    /// A lone scalar for an array of that scalar: a one-element array.
    OneElement,
    /// A string a list's item type admits that may still mean more than one
    /// entry, so it has no single meaning: carries the list type and a phrase
    /// for what was sent.
    Ambiguous(KeyType, &'static str),
    /// The value fits no declared type; carries the type to name, preferring a
    /// list of scalars when the value is a scalar.
    Mismatch(KeyType),
}

/// List keys whose entries are argv words, where `"-y @pkg"` may be two.
const ARGV_KEYS: &[&str] = &["args", "extraSshArgs"];

/// Every type the specs declare for `key`, matched by canonical name or alias,
/// with whether that declaration is an argv list.
fn declared_types(key: &str, specs: &[&'static MutationSpec]) -> Vec<(KeyType, bool)> {
    specs
        .iter()
        .flat_map(|s| s.required.iter().chain(s.optional.iter()))
        .filter(|spec| spec.key == key || spec.aliases.contains(&key))
        .map(|spec| (spec.ty, ARGV_KEYS.contains(&spec.key)))
        .collect()
}

fn fit_to_key(value: &serde_json::Value, key: &str, specs: &[&'static MutationSpec]) -> Fit {
    let declared = declared_types(key, specs);
    if declared.iter().any(|(ty, _)| ty.admits(value)) {
        return Fit::Fits;
    }
    let lists: Vec<(KeyType, bool)> = declared
        .iter()
        .copied()
        .filter(|(ty, _)| ty.scalar_items().is_some())
        .collect();
    let wraps = |(ty, _): &(KeyType, bool)| ty.scalar_items().is_some_and(|i| i.admits(value));
    let text = value.as_str().unwrap_or_default();
    match lists.iter().find(|list| wraps(list)) {
        Some((list, _))
            if text.trim_start().starts_with('[')
                && serde_json::from_str::<serde_json::Value>(text).is_ok_and(|v| v.is_array()) =>
        {
            Fit::Ambiguous(
                *list,
                "a string holding a JSON array, which may be the list itself",
            )
        }
        Some((list, true)) if text.split_whitespace().nth(1).is_some() => Fit::Ambiguous(
            *list,
            "a string with spaces, which may be several arguments",
        ),
        Some(_) => Fit::OneElement,
        None => match lists.first() {
            Some((list, _)) if value.is_string() || value.is_number() || value.is_boolean() => {
                Fit::Mismatch(*list)
            }
            _ => Fit::Mismatch(declared[0].0),
        },
    }
}

/// Fit declared scalar forms: exact string booleans become booleans, and a
/// lone list item becomes a one-element list when it has only that meaning.
/// Boolean and list-item mismatches are refused; other values stay with the
/// handler, whose types the contract describes only roughly.
fn fit_declared_scalar(
    map: &mut serde_json::Map<String, serde_json::Value>,
    key: &str,
    specs: &[&'static MutationSpec],
    location: &str,
    adjustments: &mut Vec<Adjustment>,
) -> Option<String> {
    let value = map.get_mut(key)?;
    if declared_types(key, specs)
        .iter()
        .any(|(ty, _)| matches!(ty, KeyType::Bool))
    {
        if let Some(text) = value.as_str() {
            if text.eq_ignore_ascii_case("true") || text.eq_ignore_ascii_case("false") {
                let boolean = text.eq_ignore_ascii_case("true");
                adjustments.push(Adjustment::new(
                    format!("{location}.{key}"),
                    format!("{text:?}"),
                    boolean.to_string(),
                    "string boolean",
                ));
                *value = serde_json::Value::Bool(boolean);
                return None;
            }
        }
        if value.is_null() {
            return None;
        }
        if !value.is_boolean() {
            return Some(format!(
                "`{key}` takes a boolean, and you sent {}",
                describe_value(value)
            ));
        }
    }
    if !(value.is_string() || value.is_number() || value.is_boolean()) {
        return None;
    }
    if !declared_types(key, specs)
        .iter()
        .any(|(ty, _)| ty.scalar_items().is_some())
    {
        return None;
    }
    match fit_to_key(value, key, specs) {
        Fit::Fits => None,
        Fit::OneElement => {
            let lone = value.take();
            *value = serde_json::Value::Array(vec![lone]);
            adjustments.push(Adjustment::new(
                format!("{location}.{key}"),
                format!("`{key}`, one value"),
                format!("`{key}`, a one-element array"),
                "a lone value for a list of such values is a list of one",
            ));
            None
        }
        Fit::Ambiguous(list, sent) => Some(format!(
            "`{key}` takes {}, and you sent {sent}; send the array itself, one entry per value",
            list.describe()
        )),
        Fit::Mismatch(ty) => Some(format!(
            "`{key}` takes {}, and you sent {}",
            ty.describe(),
            describe_value(value)
        )),
    }
}

/// A mode the resource does not have that can mean only one it does.
fn mode_meant(kind: ResourceKind, mode: ChangeMode) -> Option<(ChangeMode, &'static str)> {
    match (kind, mode) {
        (ResourceKind::JobTodos, ChangeMode::Create) => Some((
            ChangeMode::Replace,
            "a todo list is written whole; creating it is replacing it",
        )),
        _ => None,
    }
}

/// Whether `value` is wholly of type `ty`: not null, and for a list of one
/// declared item type, every item of it. Stricter than [`KeyType::admits`],
/// because a key is moved on this evidence alone.
fn fits_whole(ty: KeyType, value: &serde_json::Value) -> bool {
    if value.is_null() || !ty.admits(value) {
        return false;
    }
    match (ty, value) {
        (KeyType::Array(item), serde_json::Value::Array(items)) if *item != KeyType::Any => items
            .iter()
            .all(|entry| !entry.is_null() && item.admits(entry)),
        _ => true,
    }
}

/// Every key these specs declare, once each.
fn declared_keys(specs: &[&'static MutationSpec]) -> Vec<&'static KeySpec> {
    let mut keys: Vec<&'static KeySpec> = specs
        .iter()
        .flat_map(|spec| spec.required.iter().chain(spec.optional.iter()))
        .collect();
    keys.sort_by_key(|spec| spec.key);
    keys.dedup_by_key(|spec| spec.key);
    keys
}

/// The one object key of this action whose declared interior accepts `key`,
/// with that interior key. `None` when no object does, or more than one.
fn nested_home(
    key: &str,
    specs: &[&'static MutationSpec],
) -> Option<(&'static KeySpec, &'static KeySpec, bool)> {
    let homes: Vec<_> = declared_keys(specs)
        .into_iter()
        .filter_map(|parent| {
            let nested = parent.nested.as_ref()?;
            let field = nested
                .keys
                .iter()
                .find(|field| field.key == key || field.aliases.contains(&key))?;
            Some((parent, field, nested.absent_is_empty))
        })
        .collect();
    match homes.as_slice() {
        [home] => Some(*home),
        _ => None,
    }
}

/// Move a top-level `key` into the one object it belongs to, or say why not.
fn move_into_parent(
    map: &mut serde_json::Map<String, serde_json::Value>,
    key: &str,
    (parent, field, absent_is_empty): (&'static KeySpec, &'static KeySpec, bool),
    location: &str,
    adjustments: &mut Vec<Adjustment>,
) -> Option<String> {
    use serde_json::Value;
    let path = format!("{}.{}", parent.key, field.key);
    let value = map.get(key).expect("key exists");
    if !fits_whole(field.ty, value) {
        return Some(format!(
            "`{key}` is not a key here; it belongs in `{path}`, which takes {}, and you sent {}",
            field.ty.describe(),
            describe_value(value)
        ));
    }
    let true_is_empty = parent.nested.is_some_and(|nested| nested.true_is_empty);
    let sent = std::iter::once(parent.key)
        .chain(parent.aliases.iter().copied())
        .find(|name| map.contains_key(*name));
    match sent.and_then(|name| map.get(name)) {
        Some(Value::Object(inner)) if field.satisfied_by(inner.keys().map(String::as_str)) => {
            return Some(format!(
                "`{key}` is sent both at the top level and as `{path}`; keep `{path}` and drop \
                 the top-level `{key}`"
            ));
        }
        Some(Value::Object(_)) => {}
        Some(Value::Bool(true)) if true_is_empty => {}
        None | Some(Value::Null) if absent_is_empty => {}
        None | Some(Value::Null) => {
            return Some(format!(
                "`{key}` belongs to `{parent}`, and this payload sends no `{parent}`; sending \
                 `{parent}` is a choice of its own, so it is never added for a key. Send it \
                 inside: `{}`",
                object_shape(parent, field),
                parent = parent.key,
            ));
        }
        _ => {
            return Some(format!(
                "`{key}` is not a key here; it belongs in `{path}`, inside the `{}` object",
                parent.key
            ));
        }
    }
    let value = map.remove(key).expect("key exists");
    let slot = map
        .entry(sent.unwrap_or(parent.key))
        .or_insert_with(|| Value::Object(Default::default()));
    if !slot.is_object() {
        *slot = Value::Object(Default::default());
    }
    slot.as_object_mut()
        .expect("the parent is an object")
        .insert(field.key.to_string(), value);
    adjustments.push(Adjustment::new(
        format!("{location}.{key}"),
        format!("`{key}`"),
        format!("`{path}`"),
        "the one object this action takes it in",
    ));
    None
}

/// The object `parent` with `field` inside it, led by the object's first other
/// key, e.g. `execution:{recipe:…, after:[…]}`.
fn object_shape(parent: &KeySpec, field: &KeySpec) -> String {
    let placeholder = |ty: KeyType| match ty {
        KeyType::Array(_) => "[…]",
        KeyType::Object => "{…}",
        KeyType::Str => "\"…\"",
        _ => "…",
    };
    let lead = parent
        .nested
        .iter()
        .flat_map(|nested| nested.keys.iter())
        .find(|other| other.key != field.key)
        .map(|other| format!("{}:{}, ", other.key, placeholder(other.ty)))
        .unwrap_or_default();
    format!(
        "{}:{{{lead}{}:{}}}",
        parent.key,
        field.key,
        placeholder(field.ty)
    )
}

fn normalize_into(
    index: usize,
    item: &mut ChangeItem,
    kind: ResourceKind,
    adjustments: &mut Vec<Adjustment>,
) -> Result<(), String> {
    if let Some((mode, why)) = mode_meant(kind, item.mode) {
        adjustments.push(Adjustment::new(
            format!("changes[{index}].mode"),
            format!("`{}`", item.mode.as_str()),
            format!("`{}`", mode.as_str()),
            why,
        ));
        item.mode = mode;
    }
    let specs = candidate_specs(kind, item.mode);
    if specs.is_empty() {
        return Ok(());
    }
    if cairn_common::contract::payload_keys_are_schema_resolved(kind) {
        // Schema-owned data keys remain untouched; declared boolean operation
        // keys (such as artifact confirmation) share the ordinary scalar rule.
        if let Some(map) = item
            .payload
            .as_mut()
            .and_then(|value| value.as_object_mut())
        {
            let keys: Vec<_> = map
                .keys()
                .filter(|key| {
                    declared_types(key, &specs)
                        .iter()
                        .any(|(ty, _)| matches!(ty, KeyType::Bool))
                })
                .cloned()
                .collect();
            for key in keys {
                if let Some(error) = fit_declared_scalar(
                    map,
                    &key,
                    &specs,
                    &format!("changes[{index}].payload"),
                    adjustments,
                ) {
                    return Err(error);
                }
            }
        }
        return Ok(());
    }
    let Some(payload) = item.payload.as_mut() else {
        return Ok(());
    };
    let location = format!("changes[{index}].payload");
    if matches!(
        (kind, item.mode),
        (
            ResourceKind::Agents | ResourceKind::ProjectAgents,
            ChangeMode::Create
        ) | (
            ResourceKind::Agent | ResourceKind::ProjectAgent,
            ChangeMode::Patch
        )
    ) {
        strip_retired_agent_keys(payload, &location, adjustments);
    }
    if item.mode == ChangeMode::Append
        && matches!(
            kind,
            ResourceKind::NodeQuestions
                | ResourceKind::ThreadQuestions
                | ResourceKind::TaskQuestions
        )
    {
        normalize_question_shape(payload, &location, adjustments)?;
    }
    let Some(map) = payload.as_object_mut() else {
        return Ok(());
    };
    let mut known: Vec<&str> = specs
        .iter()
        .flat_map(|s| s.required.iter().chain(s.optional.iter()))
        .flat_map(|k| std::iter::once(k.key).chain(k.aliases.iter().copied()))
        .collect();
    known.sort_unstable();
    known.dedup();
    let retired = retired_noop_keys(kind, item.mode);
    let keys: Vec<String> = map.keys().cloned().collect();
    let mut errors = Vec::new();
    let mut value_errors = Vec::new();
    let is_message = item.mode == ChangeMode::Append
        && matches!(
            kind,
            ResourceKind::ProjectMessages
                | ResourceKind::IssueMessages
                | ResourceKind::Node
                | ResourceKind::NodeMessages
                | ResourceKind::Task
                | ResourceKind::TaskMessages
                | ResourceKind::Thread
                | ResourceKind::Issue
        );
    for key in keys {
        if retired.contains(&key.as_str()) {
            continue;
        }
        if known.contains(&key.as_str()) {
            let error = fit_declared_scalar(map, &key, &specs, &location, adjustments);
            value_errors.extend(error);
            continue;
        }
        if is_message && key == "title" {
            let title = map.get("title").and_then(|v| v.as_str());
            let content = map.get("content").map(|v| v.as_str());
            match (title, content) {
                (Some(title), None | Some(Some(_))) => {
                    let heading = title.lines().collect::<Vec<_>>().join(" ");
                    let body = content.flatten().unwrap_or("");
                    let content = if body.is_empty() {
                        format!("# {heading}")
                    } else {
                        format!("# {heading}\n\n{body}")
                    };
                    map.remove("title");
                    map.insert("content".into(), serde_json::Value::String(content));
                    adjustments.push(Adjustment::new(
                        format!("{location}.title"),
                        "`title`",
                        "heading in `content`",
                        "messages carry their heading in content",
                    ));
                    continue;
                }
                _ => {
                    errors.push("`title` requires a string title and string content".to_string());
                    continue;
                }
            }
        }
        // A key of exactly one of this action's objects, sent beside it.
        if let Some(home) = nested_home(&key, &specs) {
            errors.extend(move_into_parent(map, &key, home, &location, adjustments));
            continue;
        }
        match nearest_payload_key(&key, &known, &specs) {
            Some(meant)
                if !specs
                    .iter()
                    .flat_map(|s| s.required.iter().chain(s.optional.iter()))
                    .filter(|spec| spec.key == meant)
                    .any(|spec| {
                        std::iter::once(spec.key)
                            .chain(spec.aliases.iter().copied())
                            .any(|key| map.contains_key(key))
                    }) =>
            {
                let value = map.remove(&key).expect("key exists");
                match fit_to_key(&value, meant, &specs) {
                    Fit::Fits => {
                        map.insert(meant.to_string(), value);
                        adjustments.push(Adjustment::new(
                            format!("{location}.{key}"),
                            format!("`{key}`"),
                            format!("`{meant}`"),
                            "unique nearest payload key",
                        ));
                    }
                    Fit::OneElement => {
                        map.insert(meant.to_string(), serde_json::Value::Array(vec![value]));
                        adjustments.push(Adjustment::new(
                            format!("{location}.{key}"),
                            format!("`{key}`, one value"),
                            format!("`{meant}`, a one-element array"),
                            "unique nearest payload key; a lone value for a list of such values is a list of one",
                        ));
                    }
                    Fit::Ambiguous(list, sent) => {
                        errors.push(format!(
                            "`{key}` is not a key here; the nearest is `{meant}`, which takes {}, and you sent {sent}",
                            list.describe()
                        ));
                        map.insert(key, value);
                    }
                    Fit::Mismatch(ty) => {
                        errors.push(format!(
                            "`{key}` is not a key here; the nearest is `{meant}`, which takes {}, and you sent {}",
                            ty.describe(),
                            describe_value(&value)
                        ));
                        map.insert(key, value);
                    }
                }
            }
            Some(meant) => errors.push(format!(
                "`{key}` collides with `{meant}`; send only one value"
            )),
            None => {
                // The payload's only key, holding a list or object wholly of
                // the type of the one key this action accepts, can mean only
                // that key. A scalar is not moved: under an unfamiliar name it
                // may be a setting this resource does not have.
                let declared = declared_keys(&specs);
                let [only] = declared.as_slice() else {
                    errors.push(unknown_key_error(&key, &known));
                    continue;
                };
                let lone = map.len() == 1
                    && map
                        .get(&key)
                        .is_some_and(|v| (v.is_array() || v.is_object()) && fits_whole(only.ty, v));
                if !lone {
                    errors.push(unknown_key_error(&key, &known));
                    continue;
                }
                let value = map.remove(&key).expect("key exists");
                map.insert(only.key.to_string(), value);
                adjustments.push(Adjustment::new(
                    location.as_str(),
                    format!("`{key}`"),
                    format!("`{}`", only.key),
                    "the one key this action accepts",
                ));
            }
        }
    }
    if errors.is_empty() && value_errors.is_empty() {
        let path = match (kind, item.mode) {
            (ResourceKind::IssueExecutions, ChangeMode::Append) => Some("/overrides/agents"),
            (ResourceKind::ProjectIssues, ChangeMode::Append) => {
                Some("/execution/overrides/agents")
            }
            _ => None,
        };
        if let Some(path) = path {
            if let Some(agents) = payload.pointer_mut(path).and_then(|v| v.as_object_mut()) {
                for (name, agent) in agents {
                    strip_retired_agent_keys(
                        agent,
                        &format!("{location}{}.{name}", path.replace('/', ".")),
                        adjustments,
                    );
                }
            }
        }
        Ok(())
    } else {
        let mut parts = Vec::new();
        if !value_errors.is_empty() {
            parts.push(format!(
                "Wrong payload value at {location}: {}.",
                value_errors.join("; ")
            ));
        }
        if !errors.is_empty() {
            // Typed and with notes: the short affordance a reader saw names
            // keys and types only, so the refusal carries the rest.
            let mut accepted: Vec<String> = Vec::new();
            for display in specs.iter().filter_map(|spec| spec.accepted_keys_display()) {
                if !accepted.contains(&display) {
                    accepted.push(display);
                }
            }
            parts.push(format!(
                "Unknown payload key(s) at {location}: {}. Accepted keys: {}.",
                errors.join(", "),
                if accepted.is_empty() {
                    known.join(", ")
                } else {
                    accepted.join("; or ")
                }
            ));
        }
        Err(format!(
            "{} Example: {} Full contract: {}. Nothing was applied.",
            parts.join(" "),
            specs[0].example,
            full_contract_ref(kind, &item.target)
        ))
    }
}

/// Where a refused write's full contract reads: the kind's help page, or for
/// a kind whose keys a schema decides (an artifact, a database table), the
/// target itself with `?affordance=full`.
pub fn full_contract_ref(kind: ResourceKind, target: &str) -> String {
    if cairn_common::contract::payload_keys_are_schema_resolved(kind) {
        let identity = target.split('?').next().unwrap_or(target);
        format!("{identity}?affordance=full")
    } else {
        format!("cairn://help?kind={}", kind.slug())
    }
}

fn unknown_key_error(key: &str, known: &[&str]) -> String {
    match cairn_common::adjustment::nearest(key, known) {
        Some(meant) => format!("`{key}` has no unique meaning (did you mean `{meant}`?)"),
        None => format!("`{key}` has no known meaning"),
    }
}

/// Normalize the question envelope before spelling correction can mistake a
/// singular question string for the plural questions array.
fn normalize_question_shape(
    payload: &mut serde_json::Value,
    location: &str,
    adjustments: &mut Vec<Adjustment>,
) -> Result<(), String> {
    use serde_json::{json, Value};
    let Some(map) = payload.as_object_mut() else {
        return Ok(());
    };
    if map.contains_key("question") && map.contains_key("questions") {
        return Err(format!(
            "{location}.question conflicts with {location}.questions; ambiguous which is meant; send only one"
        ));
    }
    if map.contains_key("question") {
        if !map["question"].is_string() {
            return Err(format!("{location}.question must be a string"));
        }
        let mut question = serde_json::Map::new();
        let mut moved = Vec::new();
        for key in ["question", "options", "multiSelect", "header", "action"] {
            if let Some(value) = map.remove(key) {
                question.insert(key.into(), value);
                moved.push(key);
            }
        }
        map.insert("questions".into(), json!([question]));
        adjustments.push(Adjustment::new(
            location,
            format!("top-level {}", moved.join(", ")),
            "`questions[0]`",
            "a flat single question means one entry in questions",
        ));
    } else {
        let orphaned: Vec<_> = ["options", "multiSelect", "header", "action"]
            .into_iter()
            .filter(|key| map.contains_key(*key))
            .collect();
        if !orphaned.is_empty() {
            return Err(format!(
                "{location}: top-level {} requires a top-level question beside it; otherwise put it inside questions",
                orphaned.join(", ")
            ));
        }
    }
    let Some(questions) = map.get_mut("questions").and_then(Value::as_array_mut) else {
        return Ok(());
    };
    let mut errors = Vec::new();
    for (index, question) in questions.iter_mut().enumerate() {
        let Some(options) = question.get_mut("options").and_then(Value::as_array_mut) else {
            continue;
        };
        let path = format!("{location}.questions[{index}].options");
        let mut converted = false;
        for (index, option) in options.iter_mut().enumerate() {
            match option {
                Value::String(label) => {
                    *option = json!({"label": label});
                    converted = true;
                }
                Value::Object(fields) if fields.get("label").is_some_and(Value::is_string) => {}
                _ => errors.push(format!(
                    "{path}[{index}] must be a string or an object with a string label"
                )),
            }
        }
        if converted {
            adjustments.push(Adjustment::new(
                path,
                "bare-string options",
                "`{label: <string>}`",
                "an option string names its label",
            ));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("; "))
    }
}

/// Every mutation this resource declares for `mode`. More than one means the
/// mutation accepts alternative payload shapes.
pub fn candidate_specs(kind: ResourceKind, mode: ChangeMode) -> Vec<&'static MutationSpec> {
    contract_for(kind)
        .map(|contract| {
            contract
                .mutations
                .iter()
                .filter(|spec| spec.mode == mode)
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn normalize(
        kind: ResourceKind,
        mode: ChangeMode,
        payload: serde_json::Value,
    ) -> (Result<Vec<Adjustment>, String>, serde_json::Value) {
        let mut item = ChangeItem {
            target: String::new(),
            mode,
            payload: Some(payload),
        };
        let outcome = normalize_payload_keys(0, &mut item, kind);
        (outcome, item.payload.unwrap())
    }

    #[test]
    fn declared_booleans_convert_only_exact_string_booleans() {
        for (kind, mode, key) in [
            (ResourceKind::Issue, ChangeMode::Patch, "endorse"),
            (ResourceKind::ProjectIssues, ChangeMode::Append, "endorse"),
            (ResourceKind::NodeArtifact, ChangeMode::Patch, "confirmed"),
        ] {
            for (text, expected) in [("true", true), ("FALSE", false), ("TrUe", true)] {
                let (outcome, payload) = normalize(kind, mode, json!({key: text}));
                assert_eq!(payload[key], json!(expected));
                assert_eq!(
                    cairn_common::adjustment::render(&outcome.unwrap()),
                    format!(
                        "Adjusted: `changes[0].payload.{key}` {text:?} → {expected} (string boolean)."
                    )
                );
            }
            for value in [
                json!("yes"),
                json!(" true "),
                json!(null),
                json!(1),
                json!([]),
                json!({}),
            ] {
                let (outcome, _) = normalize(kind, mode, json!({key: value}));
                if value.is_null() {
                    assert!(outcome.unwrap().is_empty());
                    continue;
                }
                let error = outcome.unwrap_err();
                assert!(error.contains("takes a boolean"), "{error}");
            }
        }
    }

    #[test]
    fn a_string_under_a_misspelled_array_of_objects_key_is_refused_naming_both() {
        let (outcome, _) = normalize(
            ResourceKind::JobTodos,
            ChangeMode::Append,
            json!({"todo": "buy milk"}),
        );
        let error = outcome.unwrap_err();
        assert!(
            error.contains(
                "`todo` is not a key here; the nearest is `todos`, which takes an array of objects, and you sent a string"
            ),
            "{error}"
        );
    }

    #[test]
    fn a_scalar_under_the_singular_of_an_array_of_scalars_key_is_a_one_element_array() {
        let (outcome, payload) = normalize(
            ResourceKind::Issue,
            ChangeMode::Patch,
            json!({"label": "bug"}),
        );
        let adjustments = outcome.unwrap();
        assert_eq!(payload, json!({"labels": ["bug"]}));
        assert_eq!(
            cairn_common::adjustment::render(&adjustments),
            "Adjusted: `changes[0].payload.label` `label`, one value \u{2192} `labels`, a one-element array (unique nearest payload key; a lone value for a list of such values is a list of one)."
        );
    }

    #[test]
    fn a_scalar_under_a_declared_array_of_scalars_key_is_a_one_element_array() {
        let (outcome, payload) = normalize(
            ResourceKind::Issue,
            ChangeMode::Patch,
            json!({"labels": "bug"}),
        );
        assert_eq!(payload, json!({"labels": ["bug"]}));
        assert_eq!(
            cairn_common::adjustment::render(&outcome.unwrap()),
            "Adjusted: `changes[0].payload.labels` `labels`, one value \u{2192} `labels`, a one-element array (a lone value for a list of such values is a list of one)."
        );

        let (outcome, payload) = normalize(
            ResourceKind::ProjectQueue,
            ChangeMode::Patch,
            json!({"unpin": 8214}),
        );
        assert_eq!(outcome.unwrap().len(), 1);
        assert_eq!(payload, json!({"unpin": [8214]}));

        let (outcome, payload) = normalize(
            ResourceKind::Executors,
            ChangeMode::Create,
            json!({"host": "h", "sshUser": "u", "project_keys": "CAIRN"}),
        );
        assert_eq!(outcome.unwrap().len(), 1, "an alias is wrapped in place");
        assert_eq!(payload["project_keys"], json!(["CAIRN"]));
    }

    #[test]
    fn values_with_no_single_list_reading_are_left_alone() {
        for (kind, mode, payload) in [
            (
                ResourceKind::Issue,
                ChangeMode::Patch,
                json!({"labels": ["bug"]}),
            ),
            (
                ResourceKind::Issue,
                ChangeMode::Patch,
                json!({"labels": null}),
            ),
            (
                ResourceKind::JobTodos,
                ChangeMode::Append,
                json!({"todos": "buy milk"}),
            ),
        ] {
            let (outcome, after) = normalize(kind, mode, payload.clone());
            assert_eq!(outcome.unwrap(), vec![], "{payload}");
            assert_eq!(after, payload);
        }
    }

    #[test]
    fn a_scalar_of_the_wrong_item_type_is_refused_naming_the_key_and_both_types() {
        let (outcome, payload) =
            normalize(ResourceKind::Issue, ChangeMode::Patch, json!({"labels": 5}));
        let error = outcome.unwrap_err();
        assert!(
            error.contains("`labels` takes an array of strings, and you sent a number"),
            "{error}"
        );
        assert!(!error.contains("Unknown payload key"), "{error}");
        assert_eq!(payload, json!({"labels": 5}));
    }

    #[test]
    fn an_argv_string_is_one_argument_only_without_spaces() {
        let (outcome, payload) = normalize(
            ResourceKind::Mcp,
            ChangeMode::Patch,
            json!({"args": "--stdio"}),
        );
        assert_eq!(outcome.unwrap().len(), 1);
        assert_eq!(payload, json!({"args": ["--stdio"]}));

        let (outcome, payload) = normalize(
            ResourceKind::Mcp,
            ChangeMode::Patch,
            json!({"args": "-y @playwright/mcp"}),
        );
        let error = outcome.unwrap_err();
        assert!(
            error.contains("`args` takes an array of strings, and you sent a string with spaces, which may be several arguments"),
            "{error}"
        );
        assert_eq!(payload, json!({"args": "-y @playwright/mcp"}));
    }

    #[test]
    fn a_string_holding_a_json_array_is_not_wrapped() {
        let (outcome, payload) = normalize(
            ResourceKind::Issue,
            ChangeMode::Patch,
            json!({"labels": "[\"bug\"]"}),
        );
        let error = outcome.unwrap_err();
        assert!(
            error.contains(
                "`labels` takes an array of strings, and you sent a string holding a JSON array"
            ),
            "{error}"
        );
        assert_eq!(payload, json!({"labels": "[\"bug\"]"}));

        let (outcome, payload) = normalize(
            ResourceKind::Issue,
            ChangeMode::Patch,
            json!({"labels": "[wip]"}),
        );
        assert_eq!(
            outcome.unwrap().len(),
            1,
            "bracketed text that is not JSON is one label"
        );
        assert_eq!(payload, json!({"labels": ["[wip]"]}));
    }

    #[test]
    fn a_refusal_after_a_mapping_carries_the_mapping() {
        let (outcome, _) = normalize(
            ResourceKind::Issue,
            ChangeMode::Patch,
            json!({"statuss": "closed", "zzqx": 1}),
        );
        let error = outcome.unwrap_err();
        assert!(error.contains("`zzqx` has no known meaning"), "{error}");
        assert!(
            error.contains("Adjusted: `changes[0].payload.statuss` `statuss` \u{2192} `status`"),
            "{error}"
        );
    }

    #[test]
    fn a_lone_key_holding_a_fitting_list_is_the_one_key_the_action_accepts() {
        let todos = json!([{"content": "a", "status": "pending"}]);
        for mode in [ChangeMode::Replace, ChangeMode::Append] {
            let (outcome, payload) =
                normalize(ResourceKind::JobTodos, mode, json!({"items": todos}));
            assert_eq!(payload, json!({"todos": todos}));
            assert_eq!(
                cairn_common::adjustment::render(&outcome.unwrap()),
                "Adjusted: `changes[0].payload` `items` \u{2192} `todos` (the one key this action accepts)."
            );
        }
        // Another resource's single-key action, holding an object.
        let (outcome, payload) = normalize(
            ResourceKind::InferenceProfile,
            ChangeMode::Patch,
            json!({"on": {"pool": "halo"}}),
        );
        assert_eq!(outcome.unwrap().len(), 1);
        assert_eq!(payload, json!({"verify": {"pool": "halo"}}));
    }

    #[test]
    fn a_lone_key_that_does_not_fit_the_one_key_is_refused() {
        for items in [
            json!("buy milk"),
            json!(["buy milk"]),
            json!({"content": "a"}),
            json!(null),
        ] {
            let (outcome, payload) = normalize(
                ResourceKind::JobTodos,
                ChangeMode::Replace,
                json!({"items": items}),
            );
            let error = outcome.unwrap_err();
            assert!(error.contains("`items` has no known meaning"), "{error}");
            assert_eq!(payload, json!({"items": items}));
        }
    }

    #[test]
    fn create_on_todos_is_carried_out_as_replace() {
        let mut item = ChangeItem {
            target: String::new(),
            mode: ChangeMode::Create,
            payload: Some(json!({"todos": [{"content": "a", "status": "pending"}]})),
        };
        let adjustments = normalize_payload_keys(0, &mut item, ResourceKind::JobTodos).unwrap();
        assert_eq!(item.mode, ChangeMode::Replace);
        assert_eq!(
            cairn_common::adjustment::render(&adjustments),
            "Adjusted: `changes[0].mode` `create` \u{2192} `replace` (a todo list is written whole; creating it is replacing it)."
        );
    }

    #[test]
    fn a_key_of_the_one_object_that_takes_it_moves_into_that_object() {
        let after = json!([{"fact": "issue_resolution", "issue": "cairn://p/cairn/8648", "resolution": "merged"}]);
        let (outcome, payload) = normalize(
            ResourceKind::ProjectIssues,
            ChangeMode::Append,
            json!({"title": "t", "execution": {"recipe": "build"}, "after": after}),
        );
        assert_eq!(
            payload,
            json!({"title": "t", "execution": {"recipe": "build", "after": after}})
        );
        assert_eq!(
            cairn_common::adjustment::render(&outcome.unwrap()),
            "Adjusted: `changes[0].payload.after` `after` \u{2192} `execution.after` (the one object this action takes it in)."
        );

        // `execution: true` is the empty execution object, so the key has one
        // home there too.
        let (outcome, payload) = normalize(
            ResourceKind::ProjectIssues,
            ChangeMode::Append,
            json!({"title": "t", "execution": true, "after": after}),
        );
        assert_eq!(outcome.unwrap().len(), 1);
        assert_eq!(
            payload,
            json!({"title": "t", "execution": {"after": after}})
        );

        // Sending `execution` starts a run, so it is never created for a key;
        // the refusal shows the shape to send instead.
        let sent = json!({"title": "t", "after": after});
        let (outcome, payload) = normalize(
            ResourceKind::ProjectIssues,
            ChangeMode::Append,
            sent.clone(),
        );
        let error = outcome.unwrap_err();
        assert!(
            error.contains("`after` belongs to `execution`, and this payload sends no `execution`"),
            "{error}"
        );
        assert!(
            error.contains("`execution:{recipe:\"…\", after:[…]}`"),
            "{error}"
        );
        assert_eq!(payload, sent);

        // An execution that is not an object or `true` has no slot for it.
        let sent = json!({"title": "t", "execution": false, "after": after});
        let (outcome, payload) = normalize(
            ResourceKind::ProjectIssues,
            ChangeMode::Append,
            sent.clone(),
        );
        assert!(outcome
            .unwrap_err()
            .contains("it belongs in `execution.after`, inside the `execution` object"));
        assert_eq!(payload, sent);

        // Already inside: two values, and the refusal names the one to keep.
        let (outcome, _) = normalize(
            ResourceKind::ProjectIssues,
            ChangeMode::Append,
            json!({"title": "t", "execution": {"after": after}, "after": after}),
        );
        assert!(outcome.unwrap_err().contains(
            "`after` is sent both at the top level and as `execution.after`; keep \
             `execution.after` and drop the top-level `after`"
        ));

        // A value of the wrong type stays refused, naming where it belongs.
        let (outcome, _) = normalize(
            ResourceKind::ProjectIssues,
            ChangeMode::Append,
            json!({"title": "t", "execution": {}, "after": "when 8648 merges"}),
        );
        assert!(outcome.unwrap_err().contains(
            "it belongs in `execution.after`, which takes an array of objects, and you sent a string"
        ));
    }

    #[test]
    fn a_nested_key_whose_object_may_be_absent_creates_it() {
        let (outcome, payload) = normalize(
            ResourceKind::Requests,
            ChangeMode::Append,
            json!({"kind": "rebuild", "rationale": "r", "commits": ["3a1fc654"]}),
        );
        assert_eq!(
            payload,
            json!({"kind": "rebuild", "rationale": "r", "requirements": {"commits": ["3a1fc654"]}})
        );
        assert_eq!(
            cairn_common::adjustment::render(&outcome.unwrap()),
            "Adjusted: `changes[0].payload.commits` `commits` \u{2192} `requirements.commits` (the one object this action takes it in)."
        );
    }

    #[test]
    fn a_same_type_spelling_correction_is_unchanged() {
        let (outcome, payload) = normalize(
            ResourceKind::Issue,
            ChangeMode::Patch,
            json!({"statuss": "closed"}),
        );
        assert_eq!(
            outcome.unwrap(),
            vec![Adjustment::new(
                "changes[0].payload.statuss",
                "`statuss`",
                "`status`",
                "unique nearest payload key",
            )]
        );
        assert_eq!(payload, json!({"status": "closed"}));
    }
}
