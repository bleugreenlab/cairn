//! Write-payload key normalization against the resource contract.

use crate::mcp::types::{ChangeItem, ChangeMode};
use cairn_common::adjustment::Adjustment;
use cairn_common::contract::{contract_for, describe_value, KeyType, MutationSpec};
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
/// only mean, and report every mapping. A refusal carries the `Adjusted:` lines
/// made before it, so the caller sees what was done to its input.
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

/// How a value fits the declared key a misspelling of it was mapped onto.
enum Fit {
    Fits,
    /// A lone scalar for an array of that scalar: a one-element array.
    OneElement,
    Mismatch(KeyType),
}

fn fit_to_key(value: &serde_json::Value, key: &str, specs: &[&'static MutationSpec]) -> Fit {
    let declared: Vec<KeyType> = specs
        .iter()
        .flat_map(|s| s.required.iter().chain(s.optional.iter()))
        .filter(|spec| spec.key == key)
        .map(|spec| spec.ty)
        .collect();
    if declared.iter().any(|ty| ty.admits(value)) {
        Fit::Fits
    } else if declared
        .iter()
        .filter_map(|ty| ty.scalar_items())
        .any(|item| item.admits(value))
    {
        Fit::OneElement
    } else {
        Fit::Mismatch(declared[0])
    }
}

fn normalize_into(
    index: usize,
    item: &mut ChangeItem,
    kind: ResourceKind,
    adjustments: &mut Vec<Adjustment>,
) -> Result<(), String> {
    let specs = candidate_specs(kind, item.mode);
    if specs.is_empty() || cairn_common::contract::payload_keys_are_schema_resolved(kind) {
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
            ResourceKind::NodeQuestions | ResourceKind::TaskQuestions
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
        if known.contains(&key.as_str()) || retired.contains(&key.as_str()) {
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
            None => errors.push(match cairn_common::adjustment::nearest(&key, &known) {
                Some(meant) => format!("`{key}` has no unique meaning (did you mean `{meant}`?)"),
                None => format!("`{key}` has no known meaning"),
            }),
        }
    }
    if errors.is_empty() {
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
        Err(format!("Unknown payload key(s) at {location}: {}. Accepted keys: {}. Example: {} Nothing was applied.",
            errors.join(", "), known.join(", "), specs[0].example))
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
        for key in ["question", "options", "multiSelect", "header"] {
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
        let orphaned: Vec<_> = ["options", "multiSelect", "header"]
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
