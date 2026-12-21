use std::collections::BTreeMap;

use cairn_common::requests::{ContributionAuthorship, SegmentAuthor, SegmentPart};
use cairn_config::project_settings::{ContributionObtain, ContributionSettings};
use cairn_db::storage::upstream_contribution_open::{self as records, CurrentField, FieldSupply};
use serde_json::{json, Value};

use crate::orchestrator::Orchestrator;
use crate::upstream_contributions::render;

pub(crate) struct Written {
    pub draft: Option<records::Draft>,
    pub supplies: Vec<FieldSupply>,
}

impl Written {
    pub(crate) fn current(&self) -> BTreeMap<String, CurrentField> {
        records::newest_fields(&self.supplies)
    }

    pub(crate) fn values(&self) -> BTreeMap<String, render::Value> {
        self.current()
            .into_iter()
            .map(|(name, field)| {
                (
                    name,
                    render::Value {
                        event_id: field.event_id,
                        text: field.field.text,
                    },
                )
            })
            .collect()
    }
}

pub(crate) fn pending(draft: Option<&cairn_common::requests::ContributionDraft>) -> Written {
    let text = |text: Option<&String>| text.map(|text| text.trim().to_string()).unwrap_or_default();
    Written {
        draft: draft.map(|draft| records::Draft {
            id: String::new(),
            request_id: String::new(),
            contribution_id: "pending".into(),
            title: text(draft.title.as_ref()),
            body: text(draft.body.as_ref()),
            created_at: 0,
        }),
        supplies: Vec::new(),
    }
}

pub(crate) async fn written(
    orch: &Orchestrator,
    request_id: Option<&str>,
) -> Result<Written, String> {
    let none = Written {
        draft: None,
        supplies: Vec::new(),
    };
    let Some(id) = request_id else {
        return Ok(none);
    };
    let request = cairn_db::storage::requests::get_request(&orch.db.local, id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("request {id} does not exist"))?;
    let Some(canonical) = request.member_request_ids.first() else {
        return Ok(none);
    };
    let active: Vec<&str> = request
        .requesters
        .iter()
        .filter(|requester| requester.active)
        .map(|requester| requester.id.as_str())
        .collect();
    let draft = records::drafts(&orch.db.local, canonical)
        .await
        .map_err(|error| error.to_string())?
        .into_iter()
        .find(|draft| active.contains(&draft.contribution_id.as_str()));
    let supplies = records::field_supplies(&orch.db.local, canonical)
        .await
        .map_err(|error| error.to_string())?;
    Ok(Written { draft, supplies })
}

pub(crate) fn fields(policy: &ContributionSettings) -> Vec<render::Field> {
    policy
        .human_fields
        .iter()
        .map(|field| render::Field {
            name: field.name.clone(),
            heading: field.anchor.heading.clone(),
            required: field.required,
        })
        .collect()
}

pub(crate) fn disclosure(policy: &ContributionSettings) -> Option<render::Disclosure> {
    policy
        .links
        .ai_disclosure
        .required
        .then(|| render::Disclosure {
            text: policy.links.ai_disclosure.text.clone(),
            config_sha256: render::sha256_hex(&serde_json::to_string(policy).unwrap_or_default()),
        })
}

// WHY: GitHub may hand a body back with CRLF line endings.
pub(crate) fn lf_body(body: &str) -> String {
    body.replace("\r\n", "\n")
}

pub(crate) fn refuse_unwritten(
    authorship: &ContributionAuthorship,
    act: &str,
) -> Result<(), String> {
    let missing: Vec<String> = authorship
        .segments
        .iter()
        .filter_map(|segment| match &segment.part {
            SegmentPart::Field {
                name,
                required: true,
            } if segment.author.is_none() => Some(format!("`{name}`")),
            _ => None,
        })
        .collect();
    if missing.is_empty() {
        return Ok(());
    }
    Err(format!(
        "Write {} on the card before {act}; nothing was accepted",
        missing.join(", ")
    ))
}

pub(crate) async fn sections_document(
    orch: &Orchestrator,
    sections: &[render::Section],
    supplies: &[FieldSupply],
) -> Vec<Value> {
    let aliases = cairn_core_base::identity::display::principal_aliases(&orch.db.local).await;
    sections
        .iter()
        .map(|section| {
            let supply = match &section.author {
                Some(SegmentAuthor::Supply { event_id }) => {
                    supplies.iter().find(|supply| supply.id == *event_id)
                }
                _ => None,
            };
            let supplied_by = supply.and_then(|supply| {
                serde_json::from_str::<cairn_common::identity::PrincipalRef>(&supply.operator_json)
                    .ok()
            });
            let appearance = supply.and_then(|supply| {
                serde_json::from_str::<cairn_common::identity::AppearanceSnapshot>(
                    &supply.appearance_json,
                )
                .ok()
            });
            let display = supplied_by
                .as_ref()
                .map(|principal| aliases.display(Some(principal), appearance.as_ref()));
            json!({
                "part": section.part,
                "text": section.text,
                "author": section.author,
                "suppliedAt": supply.map(|supply| supply.created_at),
                "suppliedBy": supplied_by,
                "suppliedByDisplay": display,
            })
        })
        .collect()
}

pub(crate) fn field_rows(
    policy: &ContributionSettings,
    current: &BTreeMap<String, CurrentField>,
    agent_drafts: &BTreeMap<String, String>,
) -> Vec<Value> {
    policy
        .human_fields
        .iter()
        .map(|field| {
            let value = current.get(&field.name);
            json!({
                "name": field.name,
                "heading": field.anchor.heading,
                "obtain": field.obtain,
                "required": field.required,
                "value": value.map(|v| v.field.text.clone()),
                "suppliedAt": value.map(|v| v.supplied_at),
                "agentDraft": (field.obtain == ContributionObtain::OperatorConfirmsAgentDraft)
                    .then(|| agent_drafts.get(&field.name).cloned())
                    .flatten(),
            })
        })
        .collect()
}

pub(crate) fn authorship(rendered: &render::Rendered) -> ContributionAuthorship {
    ContributionAuthorship {
        body_sha256: rendered.body_sha256.clone(),
        segments: rendered.segments.clone(),
    }
}
