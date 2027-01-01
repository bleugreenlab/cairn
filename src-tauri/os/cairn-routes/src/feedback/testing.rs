use cairn_core::internal::orchestrator::Orchestrator;
use cairn_uri::CairnResource;

use cairn_core_base::storage::{LogDedupe, NewFact, NewRouteFiring};

use serde_json::json;

pub const AMBIENT_ROUTE: &str = "ambient-channel";

pub const T0: i64 = 1_790_000_000;

pub const CONVERSATION: &str = "telegram:42";

pub const DEVOPS: &str = "cairn://p/cairn/t/devops";

pub const DOCS: &str = "cairn://p/cairn/t/docs";

pub async fn fact(orch: &Orchestrator, n: i64, at: i64, state: &str, binding_kind: &str) -> i64 {
    let local = &orch.db.local;
    let inbound = format!("in-{n}");
    cairn_core::channels::ledger::insert_inbound(
        local,
        &cairn_core::channels::ledger::InboundRecord {
            id: inbound.clone(),
            channel: "telegram".into(),
            provider_guid: None,
            sender: "ada".into(),
            text: format!("message {n}"),
            received_at: at * 1000,
            rejection_reason: None,
            acknowledged_at: None,
            conversation: Some(CONVERSATION.into()),
            target_uri: Some("cairn://p/cairn".into()),
            binding_kind: Some(binding_kind.into()),
            addressed_by: None,
            message_guid: None,
        },
    )
    .await
    .unwrap();
    let fields = json!({
        "project": "cairn", "provider": "telegram", "conversation": CONVERSATION,
        "sender": "ada", "bindingKind": binding_kind, "addressed": false,
        "target": "cairn://p/cairn", "receivedAt": at * 1000,
    });
    let id = cairn_core_base::storage::insert_fact(
        local,
        NewFact {
            project_id: Some("p".into()),
            source: "channel_message".into(),
            identity: format!("channel-message:{inbound}"),
            record_ref: CairnResource::ChannelsConversation {
                provider: "telegram".into(),
                path: vec!["42".into()],
            }
            .to_uri(),
            record_id: Some(inbound),
            fields_json: fields.to_string(),
            summary: None,
            presence: "away".into(),
            actor_job_id: None,
            origin_principal_json: None,
            origin_appearance_json: None,
            route_provenance: None,
            minted_at: at * 1000,
        },
        LogDedupe::Unique,
    )
    .await
    .unwrap()
    .unwrap();
    cairn_core_base::storage::finish_fact(local, id, state, None)
        .await
        .unwrap();
    id
}

pub fn journal(outcome: &str, picks: &[(&str, f64)]) -> String {
    let citation = |(name, p): &(&str, f64)| format!("{name} ({p}, native, rev rev-{name})");
    let admitted = outcome == "admitted";
    let mut answer = json!({
        "name": "thread",
        "outcome": outcome,
        "pick": picks.first().map(|(name, _)| *name),
        "picks": if admitted { picks.iter().map(|(name, _)| *name).collect::<Vec<_>>() } else { vec![] },
        "citations": if admitted { picks.iter().map(citation).collect::<Vec<_>>() } else { vec![] },
        "measuredBy": "native",
        "probabilities": picks.iter().map(|(name, p)| json!([name, p])).collect::<Vec<_>>(),
    });
    if admitted {
        answer["addresses"] = json!(picks
            .iter()
            .map(|(name, _)| format!("cairn://p/cairn/t/{name}"))
            .collect::<Vec<_>>());
    }
    if let Some(closest) = picks.first().filter(|_| !admitted) {
        answer["citation"] = json!(citation(closest));
    }
    json!([{
            "decision": "pick",
            "status": "ok",
            "asked": {"questions": [{"name": "thread", "instructions": "Which thread owns this?", "type": "choice", "topK": 2, "options": [
                {"value": "devops", "address": DEVOPS, "revision": "rev-devops"},
                {"value": "docs", "address": DOCS, "revision": "rev-docs"}
            ]}]},
            "answers": {"thread": answer},
            "error": null
        }])
        .to_string()
}

pub async fn firing(orch: &Orchestrator, fact_id: i64, journal: &str, sink_kind: &str, sink: &str) {
    firing_for_route(
        orch,
        AMBIENT_ROUTE,
        "channel_message",
        fact_id,
        journal,
        sink_kind,
        sink,
    )
    .await;
}

pub async fn firing_for_route(
    orch: &Orchestrator,
    route: &str,
    source: &str,
    fact_id: i64,
    journal: &str,
    sink_kind: &str,
    sink: &str,
) {
    cairn_core_base::storage::insert_route_firing(
        &orch.db.local,
        NewRouteFiring {
            route_id: route.into(),
            scope_key: "workspace".into(),
            project_id: Some("p".into()),
            trigger_source: source.into(),
            fact_identity: format!("channel-message:in-{fact_id}"),
            fact_summary: None,
            status: "fired".into(),
            drop_reason: None,
            transforms_json: Some(journal.to_string()),
            sink_kind: sink_kind.into(),
            sink_ref: Some(sink.into()),
            payload_text: None,
            error: None,
            created_at: T0 * 1000,
            fact_log_id: Some(fact_id),
        },
    )
    .await
    .unwrap();
}

pub fn event(id: i64) -> String {
    format!("cairn://p/cairn/events/{id}")
}

pub async fn message(orch: &Orchestrator, run: &str, at: i64, content: &str) {
    orch.db
            .local
            .execute(
                "INSERT INTO messages (id, channel_type, channel_id, sender_run_id, sender_name, content, created_at)
                 VALUES (?1, 'thread', 't-devops', ?2, 'agent', ?3, ?4)",
                (uuid::Uuid::new_v4().to_string(), run.to_string(), content.to_string(), at),
            )
            .await
            .unwrap();
}
