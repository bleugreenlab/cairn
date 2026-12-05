//! Write-payload key normalization against the resource contract.

use crate::mcp::types::{ChangeItem, ChangeMode};
use cairn_common::adjustment::Adjustment;
use cairn_common::contract::{contract_for, MutationSpec};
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

pub fn normalize_payload_keys(
    index: usize,
    item: &mut ChangeItem,
    kind: ResourceKind,
) -> Result<Vec<Adjustment>, String> {
    let specs = candidate_specs(kind, item.mode);
    if specs.is_empty() || cairn_common::contract::payload_keys_are_schema_resolved(kind) {
        return Ok(Vec::new());
    }
    let mut adjustments = Vec::new();
    let Some(payload) = item.payload.as_mut() else {
        return Ok(adjustments);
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
        strip_retired_agent_keys(payload, &location, &mut adjustments);
    }
    let Some(map) = payload.as_object_mut() else {
        return Ok(adjustments);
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
                map.insert(meant.to_string(), value);
                adjustments.push(Adjustment::new(
                    format!("{location}.{key}"),
                    format!("`{key}`"),
                    format!("`{meant}`"),
                    "unique nearest payload key",
                ));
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
                        &mut adjustments,
                    );
                }
            }
        }
        Ok(adjustments)
    } else {
        Err(format!("Unknown payload key(s) at {location}: {}. Accepted keys: {}. Example: {} Nothing was applied.",
            errors.join(", "), known.join(", "), specs[0].example))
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
