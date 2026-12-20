use cairn_common::contract::{contract_for, MutationSpec, ResourceContract};
use cairn_common::read::{
    ActionSpec, Affordance, AffordanceSpec, FilterSpec, KeyInfo, LinkSpec, ReadCaller, SegmentKind,
};
use cairn_uri::{CairnResource, ResourceKind};

pub const UNIVERSAL_GREP_FILTER: &str = "- `grep=REGEX` searches rendered text with line-number-prefixed matches; long lines are windowed around matches. `head_limit` caps matches, not context lines, and reports the full total; `head_offset` skips matches. Beside grep, `offset`/`limit` choose the searched lines (or this resource's own record page). A body's `output_mode=count` counts matches.\n";

pub fn shared_read_filters() -> String {
    let modifiers = cairn_common::query::READ_MODIFIERS
        .iter()
        .filter(|(_, _, file_only)| !file_only)
        .map(|(key, grammar, _)| {
            format!(
                "`{}`",
                cairn_common::query::read_modifier_label(key, grammar)
            )
        })
        .collect::<Vec<_>>()
        .join(" · ");
    format!("{UNIVERSAL_GREP_FILTER}- {modifiers}\n")
}

pub fn is_shared_read_filter(key: &str) -> bool {
    key == "grep"
        || cairn_common::query::READ_MODIFIERS
            .iter()
            .any(|(modifier, _, _)| *modifier == key)
}

pub const TRANSCRIPT_GREP_KINDS: [ResourceKind; 4] = [
    ResourceKind::NodeChat,
    ResourceKind::NodeChatTurn,
    ResourceKind::TaskChat,
    ResourceKind::TaskChatTurn,
];

pub const TRANSCRIPT_GREP_FILTER: &str = "- on a transcript, `grep` matches every event's full content (message text, each tool input, each tool result), not the digest rows: a match renders under its row, labelled `message:`/`input:`/`result:`, with context applied inside that field\n";

pub fn affordance_spec_for_kind(
    kind: ResourceKind,
    current: Option<&CairnResource>,
) -> Option<AffordanceSpec> {
    let contract = contract_for(kind)?;
    let links = link_specs(contract, current);
    let filters = filter_specs(contract);
    let mut actions = Vec::new();
    push_mutation_specs(&mut actions, contract, current);
    for related in contract.related {
        if related.actions {
            if let Some(target) = contract_for(related.kind) {
                for mutation in target.mutations {
                    let offered = actions.iter().any(|action| {
                        action.label == mutation.label && action.mode == mutation.mode.as_str()
                    });
                    if !offered {
                        actions.push(action_spec(mutation.label, target, mutation, current));
                    }
                }
            }
        }
    }
    for cross in contract.cross_actions {
        if let Some(target) = contract_for(cross.kind) {
            if let Some(mutation) = target.mutation(cross.mode) {
                let mut action = action_spec(cross.label, target, mutation, current);
                if let Some(presentation) = cross.presentation {
                    let uri = current
                        .map(CairnResource::to_uri)
                        .unwrap_or_else(|| contract.uri_template.to_string());
                    action.uri_template = presentation.target.to_string();
                    action.uri = None;
                    action
                        .required
                        .retain(|key| presentation.keys.contains(&key.key.as_str()));
                    action
                        .optional
                        .retain(|key| presentation.keys.contains(&key.key.as_str()));
                    action.example = presentation.example.replace("{uri}", &uri);
                }
                actions.push(action);
            }
        }
    }
    if let Some(run) = cairn_common::contract::run_target_for(kind) {
        actions.push(ActionSpec {
            authority: Default::default(),
            label: run.label.to_string(),
            mode: "run".to_string(),
            uri_template: contract.uri_template.to_string(),
            uri: current.and_then(|resource| bind_uri_template(resource, contract.uri_template)),
            required: run.required.iter().map(key_info).collect(),
            optional: run.optional.iter().map(key_info).collect(),
            example: run.example.to_string(),
            guidance: None,
        });
    }
    Some(AffordanceSpec {
        facts: Default::default(),
        kind: kind.slug().to_string(),
        name: contract.name.to_string(),
        links,
        filters,
        actions,
    })
}

pub fn affordance_for_kind(kind: ResourceKind) -> String {
    affordance_spec_for_kind(kind, None)
        .map(|spec| render_affordance(&spec))
        .unwrap_or_default()
}

pub fn render_affordance(spec: &AffordanceSpec) -> String {
    let mut sections = String::new();
    if !spec.links.is_empty() {
        sections.push_str("### links\n");
        for link in &spec.links {
            sections.push_str(&format!("- [{}]({})\n", link.label, link.uri_template));
        }
        sections.push('\n');
    }
    sections.push_str("### filters\n");
    for filter in &spec.filters {
        sections.push_str(&format!("- `{}={}`\n", filter.key, filter.values));
    }
    sections.push_str(UNIVERSAL_GREP_FILTER);
    if spec.kind != ResourceKind::Mcp.slug() {
        sections.push_str(cairn_common::query::STATUS_PROJECTION_AFFORDANCE);
    }
    let modifiers = cairn_common::query::READ_MODIFIERS
        .iter()
        .filter(|(key, _, file_only)| {
            !file_only && !spec.filters.iter().any(|filter| filter.key == *key)
        })
        .map(|(key, grammar, _)| {
            format!(
                "`{}`",
                cairn_common::query::read_modifier_label(key, grammar)
            )
        })
        .collect::<Vec<_>>()
        .join(" · ");
    sections.push_str(&format!("- {modifiers}\n"));
    if TRANSCRIPT_GREP_KINDS
        .iter()
        .any(|kind| kind.slug() == spec.kind)
    {
        sections.push_str(TRANSCRIPT_GREP_FILTER);
    }
    sections.push('\n');
    if !spec.actions.is_empty() {
        sections.push_str("### actions\n");
        for action in &spec.actions {
            sections.push_str(&format!(
                "- [{}{}]({}): {}\n",
                action.label,
                action.authority.label_clause(),
                action.uri_template,
                action_summary_from_spec(action)
            ));
        }
        sections.push('\n');
    }
    format!("## {}\n\n{}", spec.name, sections)
}

pub fn render_affordance_short(
    spec: &AffordanceSpec,
    caller: &ReadCaller,
    full_ref: &str,
) -> String {
    // WHY: Keep concrete addresses out of short blocks so the batch can deduplicate them.
    let at = if full_ref.ends_with(SELF_FULL_PARAM) {
        format!("this address with `{SELF_FULL_PARAM}`")
    } else {
        full_ref.to_string()
    };
    let mut out = if full_ref.is_empty() {
        format!("## {}\n", spec.name)
    } else {
        format!("## {} \u{b7} every key and example: {at}\n", spec.name)
    };
    if !spec.links.is_empty() {
        let links = spec
            .links
            .iter()
            .map(|link| format!("[{}]({})", link.label, link.uri_template))
            .collect::<Vec<_>>()
            .join(" \u{b7} ");
        out.push_str(&format!("links: {links}\n"));
    }
    for filter in &spec.filters {
        out.push_str(&format!("- `{}={}`\n", filter.key, filter.values));
    }
    if TRANSCRIPT_GREP_KINDS
        .iter()
        .any(|kind| kind.slug() == spec.kind)
    {
        out.push_str(TRANSCRIPT_GREP_FILTER);
    }
    let mut closed: Vec<(&'static str, Vec<&str>)> = Vec::new();
    for action in &spec.actions {
        if action.authority.closed_to(caller, &spec.facts) {
            let holder = action.authority.tag().unwrap_or_default();
            let label = action.label.split(':').next().unwrap_or(&action.label);
            match closed.iter_mut().find(|(tag, _)| *tag == holder) {
                Some((_, labels)) => labels.push(label),
                None => closed.push((holder, vec![label])),
            }
            continue;
        }
        out.push_str(&short_action_line(action));
    }
    if !closed.is_empty() {
        let groups = closed
            .iter()
            .map(|(holder, labels)| format!("{} ({holder})", labels.join(", ")))
            .collect::<Vec<_>>()
            .join(" \u{b7} ");
        out.push_str(&format!(
            "not open to you (in the full contract): {groups}\n"
        ));
    }
    out
}

fn short_action_line(action: &ActionSpec) -> String {
    let typed = |keys: &[KeyInfo]| {
        keys.iter()
            .map(|key| format!("{}({})", key.key, key.ty))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let mut keys = Vec::new();
    if !action.required.is_empty() {
        keys.push(format!("required {}", typed(&action.required)));
    }
    if !action.optional.is_empty() {
        keys.push(format!("optional {}", typed(&action.optional)));
    }
    let tag = action
        .authority
        .tag()
        .map(|tag| format!(" ({tag})"))
        .unwrap_or_default();
    let keys = if keys.is_empty() {
        String::new()
    } else {
        format!(" \u{b7} {}", keys.join("; "))
    };
    format!(
        "- {}{tag} \u{b7} {} {}{keys}\n",
        action.label, action.mode, action.uri_template
    )
}

pub fn full_ref_for(spec: &AffordanceSpec, block: &str, address: &str) -> String {
    let help = ResourceKind::from_slug(&spec.kind)
        .filter(|kind| affordance_for_kind(*kind) == block)
        .map(|kind| format!("cairn://help?kind={}", kind.slug()));
    help.unwrap_or_else(|| self_full_ref(address))
}

const SELF_FULL_PARAM: &str = "affordance=full";

pub fn self_full_ref(address: &str) -> String {
    use cairn_common::query::{encode_query_params, split_target_query, READ_MODIFIERS};
    let Ok(split) = split_target_query(address) else {
        let identity = address.split('?').next().unwrap_or(address);
        return format!("{identity}?{SELF_FULL_PARAM}");
    };
    let kept: Vec<_> = split
        .params
        .into_iter()
        .filter(|param| {
            param.key != "affordance" && !READ_MODIFIERS.iter().any(|(key, _, _)| *key == param.key)
        })
        .collect();
    if kept.is_empty() {
        format!("{}?{SELF_FULL_PARAM}", split.identity)
    } else {
        format!(
            "{}?{}&{SELF_FULL_PARAM}",
            split.identity,
            encode_query_params(&kept)
        )
    }
}

pub fn affordance_from_spec(spec: AffordanceSpec, address: &str) -> Affordance {
    let block = render_affordance(&spec);
    let full_ref = full_ref_for(&spec, &block, address);
    Affordance {
        kind: SegmentKind::Resource,
        block,
        spec: Some(spec),
        full_ref,
        full_requested: false,
    }
}

pub fn link_specs(contract: &ResourceContract, current: Option<&CairnResource>) -> Vec<LinkSpec> {
    contract
        .related
        .iter()
        .filter_map(|related| {
            let target = contract_for(related.kind)?;
            Some(LinkSpec {
                label: related.label.to_string(),
                uri_template: target.uri_template.to_string(),
                uri: current.and_then(|resource| bind_uri_template(resource, target.uri_template)),
            })
        })
        .collect()
}

pub fn filter_specs(contract: &ResourceContract) -> Vec<FilterSpec> {
    contract
        .read_projections
        .iter()
        .map(|projection| FilterSpec {
            key: projection.key.to_string(),
            values: projection.values.to_string(),
        })
        .collect()
}

pub fn key_info(key: &cairn_common::contract::KeySpec) -> KeyInfo {
    KeyInfo {
        key: key.key.to_string(),
        ty: key.ty.as_str().to_string(),
        note: key.note().to_string(),
        aliases: key
            .aliases
            .iter()
            .map(|alias| (*alias).to_string())
            .collect(),
    }
}

pub fn action_spec(
    label: &str,
    contract: &ResourceContract,
    mutation: &MutationSpec,
    current: Option<&CairnResource>,
) -> ActionSpec {
    ActionSpec {
        authority: mutation.authority.action(),
        label: label.to_string(),
        mode: mutation.mode.as_str().to_string(),
        uri_template: contract.uri_template.to_string(),
        uri: current.and_then(|resource| bind_uri_template(resource, contract.uri_template)),
        required: mutation.required.iter().map(key_info).collect(),
        optional: mutation.optional.iter().map(key_info).collect(),
        example: mutation.example.to_string(),
        guidance: None,
    }
}

pub fn push_mutation_specs(
    actions: &mut Vec<ActionSpec>,
    contract: &ResourceContract,
    current: Option<&CairnResource>,
) {
    actions.extend(
        contract
            .mutations
            .iter()
            .map(|mutation| action_spec(mutation.label, contract, mutation, current)),
    );
}

pub fn key_display(key: &KeyInfo) -> String {
    if key.note.is_empty() {
        format!("`{}({})`", key.key, key.ty)
    } else {
        format!("`{}({}, {})`", key.key, key.ty, key.note)
    }
}

pub fn action_summary_from_spec(spec: &ActionSpec) -> String {
    let mut parts = Vec::new();
    if !spec.required.is_empty() {
        parts.push(format!(
            "required {}",
            spec.required
                .iter()
                .map(key_display)
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    if !spec.optional.is_empty() {
        parts.push(format!(
            "optional {}",
            spec.optional
                .iter()
                .map(key_display)
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    let head = if parts.is_empty() {
        "no payload".to_string()
    } else {
        parts.join("; ")
    };
    format!(
        "{}{}. e.g. {}",
        head,
        spec.guidance.as_deref().unwrap_or_default(),
        spec.example
    )
}

pub fn bind_uri_template(current: &CairnResource, target_template: &str) -> Option<String> {
    let current_contract = contract_for(current.kind())?;
    let current_uri = current.to_uri();
    let template_segments: Vec<&str> = current_contract
        .uri_template
        .strip_prefix("cairn://")?
        .split('/')
        .collect();
    let concrete_segments: Vec<&str> = current_uri.strip_prefix("cairn://")?.split('/').collect();
    let name_at = template_segments
        .iter()
        .position(|segment| *segment == "{name}");
    let span = concrete_segments
        .len()
        .checked_sub(template_segments.len())
        .filter(|_| name_at.is_some())
        .unwrap_or(0)
        + 1;
    let mut bindings = std::collections::HashMap::new();
    for (index, template) in template_segments.iter().enumerate() {
        let Some(name) = template
            .strip_prefix('{')
            .and_then(|part| part.strip_suffix('}'))
        else {
            continue;
        };
        let value = match name_at {
            Some(at) if index == at => concrete_segments.get(at..at + span)?.join("/"),
            Some(at) if index > at => (*concrete_segments.get(index + span - 1)?).to_string(),
            _ => (*concrete_segments.get(index)?).to_string(),
        };
        bindings.insert(name, value);
    }
    let mut bound = target_template.to_string();
    let mut rest = target_template;
    while let Some(open) = rest.find('{') {
        let after_open = &rest[open + 1..];
        let close = after_open.find('}')?;
        let name = &after_open[..close];
        bound = bound.replace(&format!("{{{name}}}"), bindings.get(name)?.as_str());
        rest = &after_open[close + 1..];
    }
    Some(bound)
}

pub fn pointer_affordance_block(affordance: &Affordance) -> Option<String> {
    if affordance.full_ref.is_empty() || affordance.full_requested {
        return None;
    }
    Some(format!("\u{2014} ref: {}", affordance.full_ref))
}

#[cfg(test)]
mod tests;
