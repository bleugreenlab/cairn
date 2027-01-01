use std::collections::BTreeMap;

use serde_json::Value;

use super::{FactRegistry, Presence, RouteFact, SourceSpec};
use crate::orchestrator::Orchestrator;
use cairn_core_base::storage::{FactRow, NewFact};

#[doc(hidden)]
pub const MAX_STORED_CHARS: usize = cairn_core_base::storage::SNAPSHOT_CHARS;
#[doc(hidden)]
pub const MAX_STORED_LIST: usize = 64;
const MAX_SUMMARY_CHARS: usize = 280;

pub struct Mint<'a> {
    pub fact: RouteFact,
    pub record_ref: String,
    pub record_id: Option<String>,
    pub project_id: Option<&'a str>,
    pub presence: Presence,
    pub actor_job_id: Option<&'a str>,
}

pub struct MintOwned {
    pub fact: RouteFact,
    pub record_ref: String,
    pub record_id: Option<String>,
    pub project_id: Option<String>,
    pub presence: Option<Presence>,
    pub actor_job_id: Option<String>,
}

#[doc(hidden)]
pub fn presence_str(presence: Presence) -> &'static str {
    match presence {
        Presence::Active => "active",
        Presence::Away => "away",
    }
}

pub fn presence_from_str(value: &str) -> Presence {
    match value {
        "active" => Presence::Active,
        _ => Presence::Away,
    }
}

pub async fn operator_presence() -> Presence {
    if crate::channels::operator_presence_status().await.presence
        == crate::channels::OperatorPresence::Present
    {
        Presence::Active
    } else {
        Presence::Away
    }
}

fn bound_text(text: &str, limit: usize) -> String {
    let mut bounded: String = text.chars().take(limit).collect();
    if bounded.chars().count() < text.chars().count() {
        bounded.push('…');
    }
    bounded
}

fn bound_value(value: Value, max_chars: usize, max_list: usize) -> Value {
    match value {
        Value::String(text) => Value::String(bound_text(&text, max_chars)),
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .take(max_list)
                .map(|item| match item {
                    Value::String(text) => Value::String(bound_text(&text, max_chars)),
                    other => other,
                })
                .collect(),
        ),
        other => other,
    }
}

#[doc(hidden)]
pub fn stored_fields(
    spec: &SourceSpec,
    fields: BTreeMap<String, Value>,
) -> BTreeMap<String, Value> {
    let max_chars = spec.max_stored_chars.unwrap_or(MAX_STORED_CHARS);
    let max_list = if spec.whole_lists {
        usize::MAX
    } else {
        MAX_STORED_LIST
    };
    fields
        .into_iter()
        .filter(|(name, _)| spec.fields.get(name.as_str()).is_some_and(|f| f.stored))
        .map(|(name, value)| (name, bound_value(value, max_chars, max_list)))
        .collect()
}

pub async fn mint(orch: &Orchestrator, mint: Mint<'_>) -> Result<Option<i64>, String> {
    let registry = FactRegistry::default();
    let spec = registry
        .source(&mint.fact.source)
        .ok_or_else(|| format!("unknown fact source '{}'", mint.fact.source))?;
    let (origin_principal_json, origin_appearance_json) = match &mint.fact.origin {
        Some(origin) => {
            let (principal, appearance) =
                cairn_core_base::issues::authorship::encode_issue_authorship(origin)
                    .map_err(|error| error.to_string())?;
            (Some(principal), Some(appearance))
        }
        None => (None, None),
    };
    let dedupe = spec.dedupe;
    let summary = match spec.untrusted {
        Some(labels) => super::predicate::label_summary(labels, &mint.fact.fields),
        None => mint.fact.summary,
    };
    let fields_json = serde_json::to_string(&stored_fields(spec, mint.fact.fields))
        .map_err(|error| error.to_string())?;
    let new = NewFact {
        project_id: mint.project_id.map(str::to_owned),
        identity: cairn_uri::canonicalize_uri_identity(&mint.fact.identity),
        source: mint.fact.source,
        record_ref: mint.record_ref,
        record_id: mint.record_id,
        fields_json,
        summary: summary
            .as_deref()
            .map(str::trim)
            .filter(|summary| !summary.is_empty())
            .map(|summary| bound_text(summary, MAX_SUMMARY_CHARS)),
        presence: presence_str(mint.presence).to_string(),
        actor_job_id: mint.actor_job_id.map(str::to_owned),
        origin_principal_json,
        origin_appearance_json,
        route_provenance: mint
            .fact
            .route_provenance
            .or_else(super::current_provenance),
        minted_at: chrono::Utc::now().timestamp_millis(),
    };
    let id = cairn_core_base::storage::insert_fact(&orch.db.local, new, dedupe)
        .await
        .map_err(|error| error.to_string())?;
    if id.is_some() {
        orch.fact_log.notify.notify_one();
    }
    Ok(id)
}

pub fn spawn_mint(orch: &Orchestrator, mint: MintOwned) {
    spawn_mint_deferred(orch, async move { Ok(mint) });
}

pub fn spawn_mint_deferred<F>(orch: &Orchestrator, build: F)
where
    F: std::future::Future<Output = Result<MintOwned, String>> + Send + 'static,
{
    let provenance = super::current_provenance();
    let orch = orch.clone();
    cairn_common::task::spawn(async move {
        let mint = match build.await {
            Ok(mint) => mint,
            Err(error) => {
                log::warn!("could not build a fact to mint into the fact log: {error}");
                return;
            }
        };
        let mut fact = mint.fact;
        if fact.route_provenance.is_none() {
            fact.route_provenance = provenance;
        }
        let source = fact.source.clone();
        let presence = match mint.presence {
            Some(presence) => presence,
            None => operator_presence().await,
        };
        if let Err(error) = self::mint(
            &orch,
            Mint {
                fact,
                record_ref: mint.record_ref,
                record_id: mint.record_id,
                project_id: mint.project_id.as_deref(),
                presence,
                actor_job_id: mint.actor_job_id.as_deref(),
            },
        )
        .await
        {
            log::warn!("could not mint a {source} fact into the fact log: {error}");
        }
    });
}

pub struct Hydrated {
    pub fact: RouteFact,
    pub presence: Presence,
}

pub fn stored_fact(row: &FactRow) -> Result<RouteFact, String> {
    let fields: BTreeMap<String, Value> =
        serde_json::from_str(&row.fields_json).map_err(|error| error.to_string())?;
    let origin = cairn_core_base::issues::authorship::decode_issue_authorship(
        row.origin_principal_json.clone(),
        row.origin_appearance_json.clone(),
    )
    .map_err(|error| error.to_string())?;
    Ok(RouteFact {
        source: row.source.clone(),
        identity: row.identity.clone(),
        fields,
        origin,
        summary: row.summary.clone(),
        route_provenance: row.route_provenance.clone(),
    })
}

pub async fn hydrate(orch: &Orchestrator, row: &FactRow) -> Result<Hydrated, String> {
    let mut fact = stored_fact(row)?;
    if row.source == "github_comment" {
        let field = |name: &str| {
            fact.fields
                .get(name)
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned()
        };
        let body = crate::github::comment_context(
            &field("repository"),
            &field("kind"),
            &field("number"),
            &field("author"),
            &field("url"),
            &field("text"),
        );
        fact.fields.insert("body".into(), Value::String(body));
    }
    if row.source == "ingress" {
        let id: i64 = row
            .record_id
            .as_deref()
            .and_then(|id| id.parse().ok())
            .ok_or_else(|| format!("ingress row {} has no ingress_events id", row.id))?;
        let body = cairn_core_base::ingress::event_body(&orch.db.local, id)
            .await?
            .ok_or_else(|| format!("ingress event {id} no longer exists"))?;
        fact.fields.insert("body".into(), Value::String(body));
    }
    if row.source == "channel_message" {
        let id = row
            .record_id
            .as_deref()
            .ok_or_else(|| format!("channel_message row {} has no inbound id", row.id))?;
        let inbound = crate::channels::ledger::get_inbound(&orch.db.local, id)
            .await?
            .ok_or_else(|| format!("channel inbound message {id} no longer exists"))?;
        fact.fields
            .insert("text".into(), Value::String(inbound.text));
    }
    if row.source == crate::orchestrator::wakes::POST_CREATED {
        let has_owner = fact.fields.contains_key("owningThread");
        fact.fields
            .insert("hasOwningThread".into(), Value::Bool(has_owner));
        if let Some(text) =
            crate::orchestrator::wakes::render_post_wake(&orch.db.local, &row.record_ref).await
        {
            fact.fields.insert("text".into(), Value::String(text));
        }
    }
    Ok(Hydrated {
        fact,
        presence: presence_from_str(&row.presence),
    })
}

pub fn clauses_need_hydration<'c>(
    spec: &SourceSpec,
    clauses: impl IntoIterator<Item = &'c super::TriggerClause>,
) -> bool {
    clauses.into_iter().any(|clause| {
        clause.keys().any(|key| {
            let field = key.strip_suffix("Prefix").unwrap_or(key);
            spec.is_hydrated(field)
        })
    })
}
