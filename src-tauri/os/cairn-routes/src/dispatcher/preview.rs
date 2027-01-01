use std::collections::BTreeMap;
use std::path::Path;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::decision::DecisionNode;
use cairn_core::responses::{self, ResponseCaller};
use cairn_core::routes::{Presence, RouteFact, RouteGraph, RouteSink};
use serde_json::Value;

use super::targets::{message_targets_for_fact, TargetPlan};
use super::walk::{
    text_of, trigger_matches, walk, Bindings, DecisionFuture, Delivery, ResponseFuture,
};
use super::{RouteContext, EVENT_PLACEHOLDER};
use crate::decision as decisions;

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteTestResult {
    pub matched: bool,
    pub nodes: Vec<Value>,
    pub edges: Vec<Value>,
    pub sink_previews: Vec<Value>,
}

pub(super) fn production_decide(
    orch: &Orchestrator,
    project_id: Option<&str>,
) -> impl Fn(&DecisionNode, String) -> DecisionFuture + Sync {
    let (orch, project_id) = (orch.clone(), project_id.map(str::to_owned));
    move |decision: &DecisionNode, input: String| -> DecisionFuture {
        let (orch, decision, project_id) = (orch.clone(), decision.clone(), project_id.clone());
        Box::pin(
            async move { decisions::run(&orch, project_id.as_deref(), &decision, input).await },
        )
    }
}

#[derive(Debug)]
#[doc(hidden)]
pub struct PreparedText {
    #[doc(hidden)]
    pub text: String,
    pub(super) payload: Option<String>,
}

#[doc(hidden)]
pub fn prepare_sink_text(
    sink: &RouteSink,
    fields: &BTreeMap<String, Value>,
) -> Result<PreparedText, cairn_core_base::text_template::UnboundName> {
    let body = match sink {
        RouteSink::Message { body, .. } => body.as_deref(),
        _ => None,
    };
    match body {
        Some(body) => {
            let fields = fields
                .iter()
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect();
            let text = cairn_core_base::text_template::render(body, &fields)?;
            let payload = cairn_core_base::storage::firing_snapshot(&text);
            Ok(PreparedText { text, payload })
        }
        None => Ok(PreparedText {
            text: text_of(fields).to_owned(),
            payload: text_payload(fields),
        }),
    }
}

fn body_names_event(sink: &RouteSink) -> bool {
    let RouteSink::Message {
        body: Some(body), ..
    } = sink
    else {
        return false;
    };
    cairn_core_base::text_template::tokens(body).iter().any(|token| {
        matches!(token, cairn_core_base::text_template::Token::Placeholder { name, .. } if *name == cairn_core::routes::EVENT_FIELD)
    })
}

#[doc(hidden)]
pub const RETIRED_CHANNEL_SINK: &str = "channel_sink_retired";

#[doc(hidden)]
pub async fn sink_preview(
    orch: &Orchestrator,
    delivery: &Delivery<'_>,
    bindings: &Bindings<'_>,
    fact: &RouteFact,
) -> Value {
    let fields = &delivery.fields;
    let node_id = delivery.node_id;
    if matches!(delivery.sink, RouteSink::Channel { .. }) {
        return serde_json::json!({"nodeId": node_id, "kind": "channel", "dropped": RETIRED_CHANNEL_SINK});
    }
    let prepared = match prepare_sink_text(delivery.sink, fields) {
        Ok(prepared) => prepared,
        Err(error) => {
            return serde_json::json!({"nodeId": node_id, "kind": "message", "dropped": "unbound_template", "error": error.name});
        }
    };
    match delivery.sink {
        RouteSink::Channel { .. } => unreachable!(),
        RouteSink::Message {
            target, urgency, ..
        } => {
            let plans = message_targets_for_fact(orch, bindings, target, fact).await;
            let targets: Vec<Value> = plans
                .iter()
                .map(|plan| match plan {
                    TargetPlan::Deliver { canonical, .. } => {
                        serde_json::json!({"address": canonical})
                    }
                    TargetPlan::SinkDrop(drop) => drop.preview(),
                })
                .collect();
            let first = plans.iter().find_map(|plan| match plan {
                TargetPlan::Deliver { canonical, .. } => Some(canonical.clone()),
                TargetPlan::SinkDrop(_) => None,
            });
            serde_json::json!({"nodeId":node_id,"kind":"message","target":first,"targets":targets,"urgency":urgency,"text":prepared.text})
        }
        RouteSink::Label { issue, labels } => match bindings.string(issue) {
            Ok(issue) => {
                serde_json::json!({"nodeId":node_id,"kind":"label","issue":issue,"labels":labels})
            }
            Err(error) => {
                serde_json::json!({"nodeId":node_id,"kind":"label","labels":labels,"error":error})
            }
        },
        RouteSink::Issue(cairn_core::routes::IssueSink { labels, execution }) => {
            serde_json::json!({"nodeId":node_id,"kind":"issue","project":fields.get("project"),"title":fields.get("title").or_else(||fields.get("text")),"description":fields.get("body").or_else(||fields.get("description")),"labels":labels,"execution":execution})
        }
    }
}

pub async fn test_definition(
    orch: &Orchestrator,
    definition: &cairn_core::routes::RouteDefinition,
    fact: RouteFact,
    presence: Presence,
    context: RouteContext<'_>,
) -> Result<RouteTestResult, String> {
    definition.validate(&cairn_core::routes::FactRegistry::default())?;
    let graph = RouteGraph::new(definition)?;
    let run = |response: &str, args: Value| -> ResponseFuture {
        let (orch, response, project_id, project_path) = (
            orch.clone(),
            response.to_owned(),
            context.project_id.map(str::to_owned),
            context.project_path.map(Path::to_owned),
        );
        Box::pin(async move {
            responses::invoke(
                &orch,
                &response,
                &args,
                ResponseCaller::Agent {
                    label: Some("route editor test".into()),
                    run_id: uuid::Uuid::new_v4().to_string(),
                    project_id,
                    project_path,
                },
                None,
                None,
            )
            .await
            .map(|outcome| outcome.text)
            .map_err(|error| error.to_string())
        })
    };
    let decide = production_decide(orch, context.project_id);
    let event = context.event.map_or(EVENT_PLACEHOLDER, |event| event.uri);
    let walked = walk(&graph, &fact, presence, &run, &decide, Some(event)).await;
    let matched = graph
        .triggers()
        .any(|index| trigger_matches(graph.node(index), &fact, presence));
    let mut sink_previews = Vec::with_capacity(walked.deliveries.len());
    for delivery in &walked.deliveries {
        let bindings = Bindings {
            graph: &graph,
            fields: &delivery.fields,
            outputs: &walked.outputs,
        };
        let mut preview = sink_preview(orch, delivery, &bindings, &fact).await;
        if context.event.is_none() && body_names_event(delivery.sink) {
            preview["note"] = Value::String(format!(
                "{{{{event}}}} rendered as {EVENT_PLACEHOLDER}: this sample has no fact log row; a live firing binds the row's URI"
            ));
        }
        sink_previews.push(preview);
    }
    Ok(RouteTestResult {
        matched,
        nodes: walked.nodes,
        edges: walked.edges,
        sink_previews,
    })
}

fn text_payload(fields: &BTreeMap<String, Value>) -> Option<String> {
    fields
        .get("text")
        .and_then(Value::as_str)
        .and_then(cairn_core_base::storage::firing_snapshot)
}
