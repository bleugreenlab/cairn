use std::collections::HashMap;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::route_feedback::{addresses_from, NewRouteFeedback};
use cairn_core_base::storage::{route_state, FactRow, RouteFiringRecord};
use serde_json::Value;

use super::current_routes;
use super::decisions::{
    addressed_threads, decisions, delivered_decisions, names_thread, reached_thread, ThreadDecision,
};

pub(crate) async fn routings_for_subjects(
    orch: &Orchestrator,
    source: &str,
    subjects: &[String],
) -> Result<HashMap<String, Vec<cairn_core::models::PostRouting>>, String> {
    let local = &orch.db.local;
    let facts = cairn_core_base::storage::facts_for_subjects(local, source, subjects)
        .await
        .map_err(|e| e.to_string())?;
    let ids: Vec<i64> = facts.iter().map(|fact| fact.id).collect();
    let firings = cairn_core_base::storage::list_firings_for_facts(local, &ids)
        .await
        .map_err(|e| e.to_string())?;
    let now = orch.services.clock.now();
    let mut names: HashMap<Option<String>, std::sync::Arc<cairn_core::routes::RouteSet>> =
        HashMap::new();
    let mut routed = HashMap::new();
    for fact in &facts {
        let own: Vec<RouteFiringRecord> = firings
            .iter()
            .filter(|firing| firing.fact_log_id == Some(fact.id))
            .cloned()
            .collect();
        let delivered = delivered_decisions(&own);
        if delivered.is_empty() {
            continue;
        }
        let routes = match names.get(&fact.project_id) {
            Some(routes) => Some(routes.clone()),
            None => match current_routes(orch, fact, now).await {
                Ok(routes) => {
                    names.insert(fact.project_id.clone(), routes.clone());
                    Some(routes)
                }
                Err(error) => {
                    log::info!("post routing: no route names for fact {}: {error}", fact.id);
                    None
                }
            },
        };
        let event = crate::worker::event_uri(orch, fact).await;
        let routings = delivered
            .into_iter()
            .map(|decision| cairn_core::models::PostRouting {
                route: routes
                    .as_ref()
                    .and_then(|routes| {
                        routes
                            .routes_for(&fact.source)
                            .find(|route| route.id == decision.route_id)
                            .map(|route| route.definition.name.clone())
                    })
                    .filter(|name| !name.is_empty())
                    .unwrap_or(decision.route_id),
                citations: decision.citations,
                event: event.clone(),
            })
            .collect();
        routed.insert(fact.record_ref.clone(), routings);
    }
    Ok(routed)
}

#[doc(hidden)]
pub fn journaled_payload(
    firings: &[RouteFiringRecord],
    route_id: &str,
    recipient: &str,
) -> Option<String> {
    let recipient = cairn_uri::canonicalize_uri_identity(recipient);
    firings
        .iter()
        .filter(|firing| firing.route_id == route_id && reached_thread(firing))
        .find(|firing| {
            firing
                .sink_ref
                .as_deref()
                .is_some_and(|sink| cairn_uri::canonicalize_uri_identity(sink) == recipient)
        })
        .and_then(|firing| firing.payload_text.clone())
        .filter(|payload| {
            !(payload.ends_with('…')
                && payload.chars().count() > cairn_core_base::storage::SNAPSHOT_CHARS)
        })
}

#[doc(hidden)]
pub fn no_routing_to_label(event: &str, fact: &FactRow) -> String {
    match fact.route_state.as_str() {
        route_state::INTERRUPTED => format!("Cairn restarted while dispatching {event}, and no delivery from that dispatch was journaled, so there is nothing to label."),
        route_state::RUNNING => format!("{event} is still dispatching and has journaled no delivery yet. Label it once its message reaches you."),
        _ => format!("{event} has no dispatched routing to label."),
    }
}

pub(crate) fn event_at(fact: &FactRow) -> i64 {
    fact.minted_at / 1000
}

#[doc(hidden)]
pub fn outcome_rows(
    project_key: &str,
    fact: &FactRow,
    firings: &[RouteFiringRecord],
    now: i64,
) -> Vec<NewRouteFeedback> {
    let row = |recipient, decision: &ThreadDecision| NewRouteFeedback {
        project_key: project_key.to_string(),
        event_id: fact.id,
        route_id: decision.route_id.clone(),
        decision_node: decision.decision_node.clone(),
        question: decision.question.clone(),
        question_text: decision.question_text.clone(),
        source: fact.source.clone(),
        recipient_thread: recipient,
        outcome: decision.outcome.clone(),
        pick: decision.pick.clone(),
        probability: decision.probability,
        measured_by: decision.measured_by.clone(),
        revision: decision.revision.clone(),
        picks_json: Some(serde_json::to_string(&decision.picks).unwrap_or_default()),
        addresses_from: addresses_from::FIRINGS.to_string(),
        event_at: event_at(fact),
        swept_at: now,
    };
    let recorded = decisions(firings);
    let mut rows = Vec::new();
    for decision in &recorded {
        let recipients = addressed_threads(firings)
            .into_iter()
            .filter(|recipient| {
                decision
                    .addresses
                    .iter()
                    .any(|address| cairn_uri::canonicalize_uri_identity(address) == *recipient)
                    && firings.iter().any(|f| {
                        f.route_id == decision.route_id
                            && decisions(std::slice::from_ref(f)).iter().any(|d| {
                                d.decision_node == decision.decision_node
                                    && d.question == decision.question
                            })
                            && reached_thread(f)
                            && f.sink_ref.as_deref().is_some_and(|sink| {
                                cairn_uri::canonicalize_uri_identity(sink) == *recipient
                            })
                    })
            })
            .collect::<Vec<_>>();
        if recipients.is_empty() || decision.outcome != "admitted" {
            rows.push(row(None, decision));
        } else {
            rows.extend(
                recipients
                    .into_iter()
                    .map(|recipient| row(Some(recipient), decision)),
            );
        }
    }
    for firing in firings {
        if !decisions(std::slice::from_ref(firing)).is_empty() {
            continue;
        }
        for recipient in addressed_threads(std::slice::from_ref(firing)) {
            if rows.iter().any(|row| {
                row.route_id == firing.route_id
                    && row.decision_node.is_empty()
                    && row.question.is_empty()
                    && row.recipient_thread.as_ref() == Some(&recipient)
            }) {
                continue;
            }
            rows.push(NewRouteFeedback {
                project_key: project_key.to_string(),
                event_id: fact.id,
                route_id: firing.route_id.clone(),
                decision_node: String::new(),
                question: String::new(),
                question_text: None,
                source: fact.source.clone(),
                recipient_thread: Some(recipient),
                outcome: "delivered".into(),
                pick: None,
                probability: None,
                measured_by: None,
                revision: None,
                picks_json: None,
                addresses_from: addresses_from::FIRINGS.to_string(),
                event_at: event_at(fact),
                swept_at: now,
            });
        }
    }
    rows
}

pub(super) fn rows_for(
    project: &str,
    fact: &FactRow,
    firings: &[RouteFiringRecord],
    routes: &cairn_core::routes::RouteSet,
    now: i64,
) -> Vec<NewRouteFeedback> {
    let mut rows = outcome_rows(project, fact, firings, now);
    if rows.iter().any(|r| r.question_text.is_none()) {
        for row in &mut rows {
            if row.question_text.is_some() {
                continue;
            }
            if let Some(route) = routes
                .routes_for(&fact.source)
                .find(|r| r.id == row.route_id)
            {
                if let Some(node) = route
                    .definition
                    .nodes
                    .iter()
                    .find(|n| n.id == row.decision_node)
                {
                    if let cairn_core::routes::RouteNodeConfig::Decision { decision, .. } =
                        &node.config
                    {
                        row.question_text = serde_json::to_value(decision).ok().and_then(|value| {
                            value
                                .get("questions")
                                .and_then(Value::as_array)
                                .and_then(|qs| {
                                    qs.iter().find(|q| {
                                        q.get("name").and_then(Value::as_str)
                                            == Some(row.question.as_str())
                                    })
                                })
                                .and_then(|q| q.get("instructions"))
                                .and_then(Value::as_str)
                                .map(str::to_owned)
                        });
                    }
                }
            }
        }
    }
    rows
}

pub(super) fn has_thread_sink(definition: &cairn_core::routes::RouteDefinition) -> bool {
    definition.nodes.iter().any(|node| {
        matches!(&node.config,
        cairn_core::routes::RouteNodeConfig::Sink { sink: cairn_core::routes::RouteSink::Message { target, .. } }
        if match target {
            cairn_core::routes::Bindable::Fixed(uri) => names_thread(uri),
            cairn_core::routes::Bindable::Bound(_) => true,
        })
    })
}
