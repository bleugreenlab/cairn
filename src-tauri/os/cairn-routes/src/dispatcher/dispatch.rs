use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::responses::{self, ResponseCaller};
use cairn_core::routes::{Presence, RouteFact, RouteGraph, RouteNodeConfig, RouteSink};
use serde_json::Value;

use super::firing::{begin, record, settle, Firing, FiringSink, Outcome};
use super::preview::{prepare_sink_text, production_decide, RETIRED_CHANNEL_SINK};
use super::sinks::{deliver_message, fire_issue_sink, fire_label_sink, issue_payload, route_uri};
use super::targets::{message_targets_for_fact, TargetPlan};
use super::walk::{trigger_matches, walk, Bindings, ResponseFuture};
use super::RouteContext;
#[cfg(any(test, feature = "test-utils"))]
use super::{HANGING_RESPONSE, HANG_AFTER_DELIVERY};

const MAX_FIRINGS_PER_FACT: usize = 100;

pub async fn dispatch_row(
    orch: &Orchestrator,
    fact: &RouteFact,
    presence: Presence,
    context: RouteContext<'_>,
    routes: &cairn_core::routes::RouteSet,
) -> Result<(), String> {
    if fact.is_route_generated() {
        return Ok(());
    }
    dispatch_into(orch, fact, presence, context, routes).await
}

async fn dispatch_into(
    orch: &Orchestrator,
    fact: &RouteFact,
    presence: Presence,
    context: RouteContext<'_>,
    routes: &cairn_core::routes::RouteSet,
) -> Result<(), String> {
    let fact_log_id = context.event.map(|event| event.id);
    let event = context.event.map(|event| event.uri);
    let mut firing_count = 0;
    for route in routes.routes_for(&fact.source) {
        let graph = RouteGraph::new(&route.definition)?;
        if !graph
            .triggers()
            .any(|index| trigger_matches(graph.node(index), fact, presence))
        {
            continue;
        }
        if firing_count == MAX_FIRINGS_PER_FACT {
            break;
        }
        firing_count += 1;
        let scope_key = if route.is_project_scoped() {
            format!("project:{}", context.project_id.unwrap_or("unknown"))
        } else {
            "workspace".to_string()
        };
        let now = chrono::Utc::now().timestamp_millis();
        if let Some(window) = route.definition.dedupe {
            let since =
                now.saturating_sub(window.duration().as_millis().min(i64::MAX as u128) as i64);
            if cairn_core_base::storage::has_recent_fact(
                &orch.db.local,
                &scope_key,
                &route.id,
                &fact.identity,
                since,
            )
            .await
            .map_err(|e| e.to_string())?
            {
                let first = graph
                    .sinks()
                    .next()
                    .expect("a validated route declares at least one sink");
                let RouteNodeConfig::Sink { sink } = &graph.node(first).config else {
                    unreachable!("sinks() yields sink nodes")
                };
                record(
                    orch,
                    Firing {
                        route_id: &route.id,
                        scope_key: &scope_key,
                        project_id: context.project_id,
                        fact,
                        sink: FiringSink::Route(sink),
                        created_at: now,
                        fact_log_id,
                    },
                    None,
                    Outcome::dropped("dedupe"),
                )
                .await?;
                continue;
            }
        }

        let route_id = route.id.clone();
        let run = |response: &str, args: Value| -> ResponseFuture {
            let (orch, response, label) = (
                orch.clone(),
                response.to_owned(),
                format!("route:{route_id}"),
            );
            Box::pin(async move {
                #[cfg(any(test, feature = "test-utils"))]
                if response == HANGING_RESPONSE {
                    std::future::pending::<()>().await;
                }
                responses::invoke(
                    &orch,
                    &response,
                    &args,
                    ResponseCaller::Internal { label },
                    None,
                    None,
                )
                .await
                .map(|outcome| outcome.text)
                .map_err(|error| error.to_string())
            })
        };
        let decide = production_decide(orch, context.project_id);
        let walked = walk(&graph, fact, presence, &run, &decide, event).await;

        for unrouted in &walked.unrouted {
            record(
                orch,
                Firing {
                    route_id: &route.id,
                    scope_key: &scope_key,
                    project_id: context.project_id,
                    fact,
                    sink: FiringSink::Decision(unrouted.node_id),
                    created_at: now,
                    fact_log_id,
                },
                serde_json::to_string(&unrouted.history).ok(),
                Outcome {
                    error: Some(format!(
                        "no edge out of decision '{}' matched its answers",
                        unrouted.node_id
                    )),
                    payload: cairn_core_base::storage::firing_snapshot(&unrouted.input),
                    ..Outcome::dropped("unrouted")
                },
            )
            .await?;
        }

        for delivery in &walked.deliveries {
            let firing = Firing {
                route_id: &route.id,
                scope_key: &scope_key,
                project_id: context.project_id,
                fact,
                sink: FiringSink::Route(delivery.sink),
                created_at: now,
                fact_log_id,
            };
            let transforms_json = serde_json::to_string(&delivery.transforms).ok();
            if matches!(delivery.sink, RouteSink::Channel { .. }) {
                record(
                    orch,
                    firing,
                    transforms_json,
                    Outcome::dropped(RETIRED_CHANNEL_SINK),
                )
                .await?;
                continue;
            }
            let fields = &delivery.fields;
            let bindings = Bindings {
                graph: &graph,
                fields,
                outputs: &walked.outputs,
            };
            let prepared = match prepare_sink_text(delivery.sink, fields) {
                Ok(prepared) => prepared,
                Err(error) => {
                    record(
                        orch,
                        firing,
                        transforms_json,
                        Outcome {
                            error: Some(error.name),
                            ..Outcome::dropped("unbound_template")
                        },
                    )
                    .await?;
                    continue;
                }
            };
            match delivery.sink {
                RouteSink::Channel { .. } => unreachable!(),
                RouteSink::Message {
                    target, urgency, ..
                } => {
                    let uri = route_uri(route, fact);
                    for plan in message_targets_for_fact(orch, &bindings, target, fact).await {
                        match plan {
                            TargetPlan::Deliver { target, canonical } => {
                                let begun = begin(
                                    orch,
                                    firing,
                                    transforms_json.clone(),
                                    Outcome::delivering(
                                        Some(canonical.clone()),
                                        prepared.payload.clone(),
                                    ),
                                )
                                .await?;
                                let delivered = cairn_core::routes::with_provenance(
                                    route.id.clone(),
                                    deliver_message(
                                        orch,
                                        &route.id,
                                        &uri,
                                        &target,
                                        &prepared.text,
                                        *urgency,
                                    ),
                                )
                                .await
                                .map(|()| canonical);
                                #[cfg(any(test, feature = "test-utils"))]
                                if delivered.is_ok() && prepared.text.contains(HANG_AFTER_DELIVERY)
                                {
                                    std::future::pending::<()>().await;
                                }
                                settle(orch, &begun, Outcome::delivery(delivered, None)).await?;
                            }
                            TargetPlan::SinkDrop(drop) => {
                                record(
                                    orch,
                                    firing,
                                    transforms_json.clone(),
                                    Outcome::sink_drop(drop, prepared.payload.clone()),
                                )
                                .await?;
                            }
                        }
                    }
                }
                RouteSink::Label { issue, labels } => {
                    let begun = begin(
                        orch,
                        firing,
                        transforms_json,
                        Outcome::delivering(
                            None,
                            cairn_core_base::storage::firing_snapshot(&format!(
                                "Added labels: {}",
                                labels.join(", ")
                            )),
                        ),
                    )
                    .await?;
                    let result = cairn_core::routes::with_provenance(
                        route.id.clone(),
                        fire_label_sink(orch, bindings, issue, labels),
                    )
                    .await;
                    settle(orch, &begun, Outcome::delivery(result, None)).await?;
                }
                RouteSink::Issue(cairn_core::routes::IssueSink { labels, execution }) => {
                    let begun = begin(
                        orch,
                        firing,
                        transforms_json,
                        Outcome::delivering(None, issue_payload(fields)),
                    )
                    .await?;
                    let result = cairn_core::routes::with_provenance(
                        route.id.clone(),
                        fire_issue_sink(
                            orch,
                            fields,
                            labels,
                            execution.as_ref(),
                            fact.origin.as_ref(),
                        ),
                    )
                    .await;
                    settle(orch, &begun, Outcome::delivery(result, None)).await?;
                }
            }
        }
    }
    Ok(())
}
