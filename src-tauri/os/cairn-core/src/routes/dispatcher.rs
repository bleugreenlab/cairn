use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;

use cairn_uri::{parse_uri, CairnResource};
use serde_json::{Map, Value};

use super::decision::{self as decisions, DecisionRun};
use super::definition::{Bindable, SinkUrgency};
use super::{
    explain_clause, matches, ArgumentBinding, ChannelDestination, Fact, GraphEdge, Presence,
    RouteFact, RouteGraph, RouteNode, RouteNodeConfig, RouteSink,
};
use crate::{
    models::decision::DecisionNode,
    orchestrator::Orchestrator,
    responses::{self, ResponseCaller},
};
use cairn_core_base::storage::NewRouteFiring;

const MAX_FIRINGS_PER_FACT: usize = 100;

pub const MAX_TARGETS_PER_SINK: usize = 8;

#[cfg(any(test, feature = "test-utils"))]
pub const HANGING_RESPONSE: &str = "test-hang";

#[cfg(any(test, feature = "test-utils"))]
pub const HANG_AFTER_DELIVERY: &str = "test-hang-after-delivery";

#[derive(Debug, Clone)]
pub struct RouteContext<'a> {
    pub project_id: Option<&'a str>,
    pub project_path: Option<&'a Path>,
    pub event: Option<LoggedEvent<'a>>,
}

#[derive(Debug, Clone, Copy)]
pub struct LoggedEvent<'a> {
    pub id: i64,
    pub uri: &'a str,
}

pub const EVENT_PLACEHOLDER: &str = "<event: this dry run has no fact log row>";

#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub enum MessageTarget {
    Stream {
        project: String,
        number: Option<i32>,
    },
    Thread {
        project: String,
        home: cairn_uri::ThreadHome,
    },
}

#[doc(hidden)]
pub fn resolve_message_target(target: &str) -> Result<(MessageTarget, String), String> {
    match parse_uri(target) {
        Some(CairnResource::Project { project }) => {
            let canonical = cairn_uri::build_project_uri(&project);
            Ok((
                MessageTarget::Stream {
                    project,
                    number: None,
                },
                canonical,
            ))
        }
        Some(CairnResource::Issue { project, number }) => {
            let canonical = cairn_uri::build_issue_uri(&project, number);
            Ok((
                MessageTarget::Stream {
                    project,
                    number: Some(number),
                },
                canonical,
            ))
        }
        resource => {
            let Some((project, home)) = resource.as_ref().and_then(cairn_uri::thread_root) else {
                return Err(format!(
                    "message target must resolve to a project, issue, or thread: {target}"
                ));
            };
            let canonical = cairn_uri::build_thread_uri(&project, &home);
            Ok((MessageTarget::Thread { project, home }, canonical))
        }
    }
}

fn route_uri(route: &crate::config::routes::FileRoute, fact: &RouteFact) -> String {
    match fact.fields.get("project").and_then(Value::as_str) {
        Some(project) if route.is_project_scoped() => {
            cairn_uri::build_project_route_uri(project, &route.id)
        }
        _ => cairn_uri::build_route_uri(&route.id),
    }
}

async fn deliver_message(
    orch: &Orchestrator,
    route_id: &str,
    route_uri: &str,
    target: &MessageTarget,
    text: &str,
    urgency: SinkUrgency,
) -> Result<(), String> {
    match target {
        MessageTarget::Stream { project, number } => {
            crate::messages::send::append_project_or_issue_message(
                orch,
                crate::messages::send::MessageAuthor::Route(route_id),
                project,
                *number,
                text,
            )
            .await
            .map(|_| ())
        }
        MessageTarget::Thread { project, home } => {
            let db = orch.db.for_project(project).await;
            let project_id = db
                .query_text(
                    "SELECT id FROM projects WHERE UPPER(key) = UPPER(?1) LIMIT 1",
                    (project.clone(),),
                )
                .await
                .map_err(|error| error.to_string())?
                .ok_or_else(|| format!("Project not found: {project}"))?;
            let thread = cairn_core_base::threads::queries::by_home(&db, &project_id, home)
                .await
                .map_err(|_| {
                    format!(
                        "Thread not found: {}",
                        cairn_uri::build_thread_uri(project, home)
                    )
                })?;
            crate::messages::delivery::append_thread_message(
                orch,
                &db,
                &thread.id,
                crate::messages::delivery::ThreadSender::Route {
                    route_id,
                    uri: route_uri,
                },
                text,
                urgency.delivery(),
            )
            .await
            .map(|_| ())
        }
    }
}

#[derive(Clone, Copy)]
enum FiringSink<'a> {
    Route(&'a RouteSink),
    Decision(&'a str),
}

#[derive(Clone, Copy)]
struct Firing<'a> {
    route_id: &'a str,
    scope_key: &'a str,
    project_id: Option<&'a str>,
    fact: &'a RouteFact,
    sink: FiringSink<'a>,
    created_at: i64,
    fact_log_id: Option<i64>,
}

struct Outcome {
    status: &'static str,
    drop_reason: Option<&'static str>,
    sink_ref: Option<String>,
    payload: Option<String>,
    error: Option<String>,
}

impl Outcome {
    fn delivering(sink_ref: Option<String>, payload: Option<String>) -> Self {
        Self {
            status: "delivering",
            drop_reason: None,
            sink_ref,
            payload,
            error: None,
        }
    }

    fn dropped(reason: &'static str) -> Self {
        Self {
            status: "dropped",
            drop_reason: Some(reason),
            sink_ref: None,
            payload: None,
            error: None,
        }
    }

    fn sink_drop(drop: SinkDrop, payload: Option<String>) -> Self {
        Self {
            sink_ref: drop.sink_ref,
            payload,
            error: Some(drop.error),
            ..Self::dropped(drop.reason)
        }
    }

    fn delivery(result: Result<String, String>, payload: Option<String>) -> Self {
        match result {
            Ok(sink_ref) => Self {
                status: "fired",
                drop_reason: None,
                sink_ref: Some(sink_ref),
                payload,
                error: None,
            },
            Err(error) => Self {
                status: "failed",
                drop_reason: None,
                sink_ref: None,
                payload,
                error: Some(error),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub struct SinkDrop {
    #[doc(hidden)]
    pub reason: &'static str,
    sink_ref: Option<String>,
    error: String,
}

impl SinkDrop {
    fn new(reason: &'static str, sink_ref: Option<String>, error: String) -> Self {
        Self {
            reason,
            sink_ref,
            error,
        }
    }

    fn preview(&self) -> Value {
        serde_json::json!({"address": self.sink_ref, "dropped": self.reason, "error": self.error})
    }
}

#[derive(Debug, Clone, PartialEq)]
#[doc(hidden)]
pub enum TargetPlan {
    Deliver {
        target: MessageTarget,
        canonical: String,
    },
    SinkDrop(SinkDrop),
}

fn describe_binding(binding: &ArgumentBinding) -> String {
    match binding {
        ArgumentBinding::Field { field } => format!("field '{field}'"),
        ArgumentBinding::Node { from } => format!("node '{from}'"),
        ArgumentBinding::Value { .. } => "the literal".to_string(),
    }
}

fn bound_addresses(
    bindings: &Bindings<'_>,
    binding: &ArgumentBinding,
) -> Result<Vec<String>, SinkDrop> {
    let unbound = |error: String| SinkDrop::new("unbound_target", None, error);
    let described = describe_binding(binding);
    let addresses = match bindings.value(binding) {
        Value::String(address) => vec![address],
        Value::Array(items) => items
            .into_iter()
            .map(|item| match item {
                Value::String(address) => Ok(address),
                other => Err(unbound(format!(
                    "{described} resolved to a list holding {other}, which is not an address"
                ))),
            })
            .collect::<Result<_, _>>()?,
        Value::Null => return Err(unbound(format!("{described} resolved to nothing"))),
        other => {
            return Err(unbound(format!(
                "{described} resolved to {other}, which is not an address"
            )))
        }
    };
    let mut seen = HashSet::new();
    let addresses: Vec<String> = addresses
        .into_iter()
        .map(|address| address.trim().to_string())
        .filter(|address| !address.is_empty() && seen.insert(address.clone()))
        .collect();
    if addresses.is_empty() {
        return Err(unbound(format!("{described} resolved to no address")));
    }
    Ok(addresses)
}

#[doc(hidden)]
pub fn message_targets(bindings: &Bindings<'_>, target: &Bindable<String>) -> Vec<TargetPlan> {
    let addresses = match target {
        Bindable::Fixed(target) => vec![target.clone()],
        Bindable::Bound(binding) => match bound_addresses(bindings, binding) {
            Ok(addresses) => addresses,
            Err(drop) => return vec![TargetPlan::SinkDrop(drop)],
        },
    };
    addresses
        .into_iter()
        .enumerate()
        .map(|(position, address)| {
            if position >= MAX_TARGETS_PER_SINK {
                return TargetPlan::SinkDrop(SinkDrop::new(
                    "fan_out_limit",
                    Some(address),
                    format!(
                        "a message sink delivers to at most {MAX_TARGETS_PER_SINK} addresses per firing"
                    ),
                ));
            }
            match resolve_message_target(&address) {
                Ok((target, canonical)) => TargetPlan::Deliver { target, canonical },
                Err(error) => TargetPlan::SinkDrop(SinkDrop::new("undeliverable", Some(address), error)),
            }
        })
        .collect()
}

async fn message_targets_for_fact(
    orch: &Orchestrator,
    bindings: &Bindings<'_>,
    target: &Bindable<String>,
    fact: &RouteFact,
) -> Vec<TargetPlan> {
    let plans = message_targets(bindings, target);
    let registry = super::FactRegistry::default();
    let Some(spec) = registry.source(&fact.source) else {
        return plans;
    };
    let actor = match super::worker::actor_home_recipient(orch, spec, &fact.fields).await {
        Ok(Some(actor)) => actor,
        Ok(None) => return plans,
        Err(error) => {
            log::warn!("route message sink could not resolve the fact's actor: {error}");
            return plans;
        }
    };
    let mut checked = Vec::with_capacity(plans.len());
    for plan in plans {
        let TargetPlan::Deliver { canonical, .. } = &plan else {
            checked.push(plan);
            continue;
        };
        let is_actor =
            crate::orchestrator::wakes::home_recipient_for_uri(&orch.db.local, canonical)
                .await
                .ok()
                .flatten()
                .is_some_and(|home| home == actor);
        checked.push(if is_actor {
            TargetPlan::SinkDrop(SinkDrop::new(
                "actor",
                Some(canonical.clone()),
                format!("{canonical} wrote this fact, and a route never delivers a fact to its own actor"),
            ))
        } else {
            plan
        });
    }
    checked
}

#[doc(hidden)]
pub type ResponseFuture = Pin<Box<dyn Future<Output = Result<String, String>> + Send>>;
#[doc(hidden)]
pub type RunResponse<'f> = &'f (dyn Fn(&str, Value) -> ResponseFuture + Sync);

#[doc(hidden)]
pub type DecisionFuture = Pin<Box<dyn Future<Output = DecisionRun> + Send>>;
type RunDecision<'f> = &'f (dyn Fn(&DecisionNode, String) -> DecisionFuture + Sync);

#[doc(hidden)]
pub struct Delivery<'a> {
    #[doc(hidden)]
    pub node_id: &'a str,
    #[doc(hidden)]
    pub sink: &'a RouteSink,
    #[doc(hidden)]
    pub fields: BTreeMap<String, Value>,
    #[doc(hidden)]
    pub transforms: Vec<Value>,
}

#[doc(hidden)]
pub struct Unrouted<'a> {
    #[doc(hidden)]
    pub node_id: &'a str,
    #[doc(hidden)]
    pub history: Vec<Value>,
    #[doc(hidden)]
    pub input: String,
}

#[doc(hidden)]
pub struct Walk<'a> {
    #[doc(hidden)]
    pub deliveries: Vec<Delivery<'a>>,
    #[doc(hidden)]
    pub outputs: HashMap<usize, String>,
    nodes: Vec<Value>,
    #[doc(hidden)]
    pub edges: Vec<Value>,
    #[doc(hidden)]
    pub unrouted: Vec<Unrouted<'a>>,
}

#[derive(Debug, Clone, Default)]
struct Carried {
    text: Option<String>,
    history: Vec<Value>,
}

pub(crate) fn node_fields(
    graph: &RouteGraph<'_>,
    index: usize,
    fact_fields: &BTreeMap<String, Value>,
    text: Option<&str>,
    answers: &HashMap<usize, BTreeMap<String, Value>>,
    event: Option<&str>,
) -> BTreeMap<String, Value> {
    let mut fields = fact_fields.clone();
    if let Some(text) = text {
        fields.insert("text".into(), Value::String(text.to_owned()));
    }
    for (decision, _) in graph.dominating_decisions(index, false) {
        if let Some(own) = answers.get(&decision) {
            fields.extend(own.iter().map(|(key, value)| (key.clone(), value.clone())));
        }
    }
    if let Some(event) = event {
        fields.insert(super::EVENT_FIELD.into(), Value::String(event.to_owned()));
    }
    fields
}

fn edge_verdict(
    edge: &GraphEdge<'_>,
    fact: &RouteFact,
    presence: Presence,
    fields: &BTreeMap<String, Value>,
) -> (bool, Vec<String>) {
    if edge.when.is_empty() {
        return (true, Vec::new());
    }
    let at = Fact {
        source: &fact.source,
        fields,
        presence,
    };
    if matches(edge.when, &at) {
        return (true, Vec::new());
    }
    let failures = match edge.when {
        [only] => explain_clause(only, &at, None),
        clauses => clauses
            .iter()
            .enumerate()
            .flat_map(|(position, clause)| {
                explain_clause(clause, &at, None)
                    .into_iter()
                    .map(move |failure| format!("clause {}: {failure}", position + 1))
            })
            .collect(),
    };
    (false, failures)
}

fn text_value(value: Value) -> String {
    match value {
        Value::String(text) => text,
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

#[doc(hidden)]
pub struct Bindings<'a> {
    #[doc(hidden)]
    pub graph: &'a RouteGraph<'a>,
    #[doc(hidden)]
    pub fields: &'a BTreeMap<String, Value>,
    #[doc(hidden)]
    pub outputs: &'a HashMap<usize, String>,
}

impl Bindings<'_> {
    fn value(&self, binding: &ArgumentBinding) -> Value {
        match binding {
            ArgumentBinding::Field { field } => {
                self.fields.get(field).cloned().unwrap_or(Value::Null)
            }
            ArgumentBinding::Node { from } => self
                .graph
                .index_of(from)
                .and_then(|index| self.outputs.get(&index))
                .map(|text| Value::String(text.clone()))
                .unwrap_or(Value::Null),
            ArgumentBinding::Value { value } => value.clone(),
        }
    }

    fn string(&self, binding: &ArgumentBinding) -> Result<String, String> {
        if let ArgumentBinding::Field { field } = binding {
            if !self.fields.contains_key(field) {
                return Err(format!("route field '{field}' is missing"));
            }
        }
        self.value(binding)
            .as_str()
            .map(str::to_owned)
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| "issue binding must resolve to a non-empty string".into())
    }
}

fn trigger_matches(node: &RouteNode, fact: &RouteFact, presence: Presence) -> bool {
    match &node.config {
        RouteNodeConfig::Trigger { when } => matches(
            std::slice::from_ref(when),
            &Fact {
                source: &fact.source,
                fields: &fact.fields,
                presence,
            },
        ),
        _ => false,
    }
}

#[doc(hidden)]
pub fn text_of(fields: &BTreeMap<String, Value>) -> &str {
    fields
        .get("text")
        .and_then(Value::as_str)
        .unwrap_or_default()
}

#[doc(hidden)]
pub async fn walk<'a>(
    graph: &'a RouteGraph<'a>,
    fact: &RouteFact,
    presence: Presence,
    run: RunResponse<'_>,
    decide: RunDecision<'_>,
    event: Option<&str>,
) -> Walk<'a> {
    let mut outputs: HashMap<usize, String> = HashMap::new();
    let mut carried: HashMap<usize, Carried> = HashMap::new();
    let mut answers: HashMap<usize, BTreeMap<String, Value>> = HashMap::new();
    let mut taken: HashSet<(usize, usize)> = HashSet::new();
    let mut deliveries = Vec::new();
    let mut nodes = Vec::new();
    let mut edges = Vec::new();
    let mut unrouted = Vec::new();

    for &index in graph.order() {
        let node = graph.node(index);
        let mut decision_input: Option<String> = None;
        let reached = match &node.config {
            RouteNodeConfig::Trigger { when } => {
                let matched = trigger_matches(node, fact, presence);
                nodes.push(serde_json::json!({"nodeId":node.id,"kind":"trigger","reached":matched,"output":fact.fields,"failures":explain_clause(when, &Fact { source: &fact.source, fields: &fact.fields, presence }, None)}));
                if matched {
                    carried.insert(index, Carried::default());
                }
                matched.then(|| fact.fields.clone())
            }
            config => {
                let arrivals: Vec<usize> = graph
                    .incoming(index)
                    .iter()
                    .copied()
                    .filter(|&from| taken.contains(&(from, index)))
                    .collect();
                if arrivals.is_empty() {
                    nodes.push(serde_json::json!({"nodeId":node.id,"kind":config.type_name(),"reached":false}));
                    None
                } else {
                    let inherited = arrivals
                        .iter()
                        .filter_map(|from| carried.get(from))
                        .max_by_key(|path| (path.text.is_some(), path.history.len()))
                        .cloned()
                        .unwrap_or_default();
                    let mut fields = node_fields(
                        graph,
                        index,
                        &fact.fields,
                        inherited.text.as_deref(),
                        &answers,
                        event,
                    );
                    let mut history = inherited.history.clone();
                    match config {
                        RouteNodeConfig::Response { response, args } => {
                            let bindings = Bindings {
                                graph,
                                fields: &fields,
                                outputs: &outputs,
                            };
                            let arguments = args
                                .iter()
                                .map(|(name, binding)| (name.clone(), bindings.value(binding)))
                                .collect::<Map<_, _>>();
                            match run(response, Value::Object(arguments)).await {
                                Ok(text) => {
                                    history.push(serde_json::json!({
                                        "response": response,
                                        "status": "ok",
                                        "output": cairn_core_base::storage::firing_snapshot(&text),
                                    }));
                                    outputs.insert(index, text);
                                    nodes.push(serde_json::json!({"nodeId":node.id,"kind":"response","reached":true,"status":"ok","output":outputs[&index]}));
                                }
                                Err(error) => {
                                    history.push(serde_json::json!({
                                        "response": response,
                                        "status": "failed",
                                        "error": error,
                                    }));
                                    outputs.insert(index, text_of(&fields).to_owned());
                                    nodes.push(serde_json::json!({"nodeId":node.id,"kind":"response","reached":true,"status":"failed","output":outputs[&index],"error":error}));
                                }
                            }
                            carried.insert(
                                index,
                                Carried {
                                    text: Some(outputs[&index].clone()),
                                    history,
                                },
                            );
                        }
                        RouteNodeConfig::Decision { decision, input } => {
                            let input = match input {
                                Some(binding) => text_value(
                                    Bindings {
                                        graph,
                                        fields: &fields,
                                        outputs: &outputs,
                                    }
                                    .value(binding),
                                ),
                                None => text_of(&fields).to_owned(),
                            };
                            let asked = decide(decision, input.clone()).await;
                            let outcomes = decisions::outcomes(&asked.asked, &asked.result);
                            let summary = decisions::summary(&outcomes);
                            let error = asked.result.as_ref().err().map(ToString::to_string);
                            history.push(serde_json::json!({
                                "decision": node.id,
                                "status": if error.is_some() { "failed" } else { "ok" },
                                "asked": asked.asked,
                                "answers": summary,
                                "error": error,
                            }));
                            nodes.push(serde_json::json!({"nodeId":node.id,"kind":"decision","reached":true,"input":cairn_core_base::storage::firing_snapshot(&input),"asked":asked.asked,"answers":summary,"error":error}));
                            let own = decisions::answer_fields(&outcomes);
                            fields.extend(
                                own.iter().map(|(key, value)| (key.clone(), value.clone())),
                            );
                            answers.insert(index, own);
                            carried.insert(
                                index,
                                Carried {
                                    text: inherited.text.clone(),
                                    history,
                                },
                            );
                            decision_input = Some(input);
                        }
                        RouteNodeConfig::Sink { sink } => {
                            nodes.push(serde_json::json!({"nodeId":node.id,"kind":"sink","reached":true,"output":fields}));
                            deliveries.push(Delivery {
                                node_id: &node.id,
                                sink,
                                fields,
                                transforms: history,
                            });
                            continue;
                        }
                        RouteNodeConfig::Trigger { .. } => {
                            unreachable!("triggers are handled above")
                        }
                    }
                    Some(fields)
                }
            }
        };

        let mut routed = false;
        for edge in graph.outgoing_edges(index) {
            let to = &graph.node(edge.to).id;
            let Some(fields) = &reached else {
                edges.push(
                    serde_json::json!({"from":node.id,"to":to,"reached":false,"taken":false}),
                );
                continue;
            };
            let (matched, failures) = edge_verdict(edge, fact, presence, fields);
            if matched {
                taken.insert((edge.from, edge.to));
                routed = true;
            }
            edges.push(serde_json::json!({"from":node.id,"to":to,"reached":true,"taken":matched,"failures":failures}));
        }
        if let (Some(input), false) = (decision_input, routed) {
            unrouted.push(Unrouted {
                node_id: &node.id,
                history: carried
                    .get(&index)
                    .map(|path| path.history.clone())
                    .unwrap_or_default(),
                input,
            });
        }
    }
    Walk {
        deliveries,
        outputs,
        nodes,
        edges,
        unrouted,
    }
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteTestResult {
    pub matched: bool,
    pub nodes: Vec<Value>,
    pub edges: Vec<Value>,
    pub sink_previews: Vec<Value>,
}

fn production_decide(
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
    payload: Option<String>,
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
        matches!(token, cairn_core_base::text_template::Token::Placeholder { name, .. } if *name == super::EVENT_FIELD)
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
        RouteSink::Issue { labels, recipe } => {
            serde_json::json!({"nodeId":node_id,"kind":"issue","project":fields.get("project"),"title":fields.get("title").or_else(||fields.get("text")),"description":fields.get("body").or_else(||fields.get("description")),"labels":labels,"recipe":recipe})
        }
    }
}

pub async fn test_definition(
    orch: &Orchestrator,
    definition: &super::RouteDefinition,
    fact: RouteFact,
    presence: Presence,
    context: RouteContext<'_>,
) -> Result<RouteTestResult, String> {
    definition.validate(&super::FactRegistry::default())?;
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

#[doc(hidden)]
pub async fn fire_issue_sink(
    orch: &Orchestrator,
    fields: &BTreeMap<String, Value>,
    labels: &[String],
    recipe: Option<&str>,
    origin: Option<&cairn_core_base::issues::authorship::IssueAuthorship>,
) -> Result<String, String> {
    let origin = origin
        .cloned()
        .ok_or("issue sink requires typed origin authorship")?;
    let project = fields
        .get("project")
        .and_then(Value::as_str)
        .ok_or("issue sink requires the fact's project field")?;
    let title = fields
        .get("title")
        .or_else(|| fields.get("text"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .ok_or("issue sink requires a non-empty title or text field")?;
    let description = fields
        .get("body")
        .or_else(|| fields.get("description"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let outcome = crate::issues::mutations::create_issue_in_project(
        orch,
        project,
        title.to_owned(),
        description,
        Some(labels.to_vec()),
        None,
        None,
        None,
        origin,
    )
    .await?;
    if let Some(recipe) = recipe {
        let filing = crate::execution::filing::resolve_filing(
            orch,
            project,
            outcome.number,
            Some(recipe),
            crate::execution::recipe_resolution::ResolutionCreator::route_dispatcher(),
            None,
        );
        let started = match filing.await {
            Ok(filing) => {
                crate::execution::filing::start_execution_from_collection(
                    orch,
                    project,
                    outcome.number,
                    filing,
                    None,
                    None,
                    None,
                    crate::execution::recipe::LaunchIntent::NewAttempt,
                    Vec::new(),
                )
                .await
            }
            Err(error) => Err(error),
        };
        started.map_err(|error| {
            format!(
                "{} was created, but execution start failed: {error}",
                outcome.uri
            )
        })?;
    }
    Ok(outcome.uri)
}

async fn fire_label_sink(
    orch: &Orchestrator,
    bindings: Bindings<'_>,
    issue: &ArgumentBinding,
    labels: &[String],
) -> Result<String, String> {
    let uri = bindings.string(issue)?;
    let Some(CairnResource::Issue { project, number }) = parse_uri(&uri) else {
        return Err(format!(
            "label sink target must be a canonical issue URI: {uri}"
        ));
    };
    let canonical = cairn_uri::build_issue_uri(&project, number);
    let db = orch.db.for_project(&project).await;
    let target = canonical.clone();
    let labels = labels.to_vec();
    let (issue_id, project_id) = db
        .write(|conn| {
            let target = target.clone();
            let labels = labels.clone();
            Box::pin(async move {
                let resolved = crate::issues::relations::resolve_issue_uri(conn, &target)
                    .await?
                    .ok_or_else(|| {
                        cairn_core_base::storage::DbError::Row(format!("issue not found: {target}"))
                    })?;
                cairn_core_base::labels::attach::add_issue_labels(
                    conn,
                    &resolved.issue_id,
                    &labels,
                    chrono::Utc::now().timestamp(),
                )
                .await
                .map_err(cairn_core_base::storage::DbError::Row)?;
                let project_id = cairn_core_base::storage::query_opt_text_conn(
                    conn,
                    "SELECT project_id FROM issues WHERE id = ?1",
                    cairn_db::turso::params![resolved.issue_id.as_str()],
                )
                .await?
                .ok_or_else(|| {
                    cairn_core_base::storage::DbError::Row(format!("issue not found: {target}"))
                })?;
                Ok((resolved.issue_id, project_id))
            })
        })
        .await
        .map_err(|error| error.to_string())?;
    orch.notifier.emit_change("labels");
    let emitter = &orch.services.emitter;
    let _ = emitter.emit(
        "db-change",
        crate::notify::issue_labels_db_change("insert", &issue_id, &project_id),
    );
    let _ = emitter.emit(
        "db-change",
        crate::notify::issue_db_change_ids("update", &issue_id, Some(&project_id)),
    );
    Ok(canonical)
}

pub async fn dispatch_row(
    orch: &Orchestrator,
    fact: &RouteFact,
    presence: Presence,
    context: RouteContext<'_>,
    routes: &super::index::RouteSet,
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
    routes: &super::index::RouteSet,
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
                                let delivered = super::with_provenance(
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
                    let result = super::with_provenance(
                        route.id.clone(),
                        fire_label_sink(orch, bindings, issue, labels),
                    )
                    .await;
                    settle(orch, &begun, Outcome::delivery(result, None)).await?;
                }
                RouteSink::Issue { labels, recipe } => {
                    let begun = begin(
                        orch,
                        firing,
                        transforms_json,
                        Outcome::delivering(None, issue_payload(fields)),
                    )
                    .await?;
                    let result = super::with_provenance(
                        route.id.clone(),
                        fire_issue_sink(
                            orch,
                            fields,
                            labels,
                            recipe.as_deref(),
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

async fn begin(
    orch: &Orchestrator,
    firing: Firing<'_>,
    transforms_json: Option<String>,
    delivering: Outcome,
) -> Result<cairn_core_base::storage::RouteFiringRecord, String> {
    record(orch, firing, transforms_json, delivering).await
}

async fn settle(
    orch: &Orchestrator,
    begun: &cairn_core_base::storage::RouteFiringRecord,
    outcome: Outcome,
) -> Result<(), String> {
    cairn_core_base::storage::settle_route_firing(
        &orch.db.local,
        &begun.id,
        outcome.status,
        outcome.drop_reason,
        outcome.sink_ref.as_deref(),
        outcome.error.as_deref(),
    )
    .await
    .map(|_| ())
    .map_err(|e| e.to_string())
}

async fn record(
    orch: &Orchestrator,
    firing: Firing<'_>,
    transforms_json: Option<String>,
    outcome: Outcome,
) -> Result<cairn_core_base::storage::RouteFiringRecord, String> {
    let (sink_kind, declared_ref) = match firing.sink {
        FiringSink::Route(RouteSink::Channel { destination, .. }) => (
            "channel",
            destination.fixed().map(|destination| match destination {
                ChannelDestination::Subscriptions => "subscriptions".to_string(),
                ChannelDestination::Conversation(address) => address.to_string(),
            }),
        ),
        FiringSink::Route(RouteSink::Message { target, .. }) => {
            ("message", target.fixed().cloned())
        }
        FiringSink::Route(RouteSink::Issue { .. }) => ("issue", None),
        FiringSink::Route(RouteSink::Label { .. }) => ("label", None),
        FiringSink::Decision(node_id) => ("decision", Some(node_id.to_string())),
    };
    cairn_core_base::storage::insert_route_firing(
        &orch.db.local,
        NewRouteFiring {
            route_id: firing.route_id.into(),
            scope_key: firing.scope_key.into(),
            project_id: firing.project_id.map(str::to_owned),
            trigger_source: firing.fact.source.clone(),
            fact_identity: firing.fact.identity.clone(),
            fact_summary: firing
                .fact
                .summary
                .as_deref()
                .and_then(cairn_core_base::storage::firing_snapshot),
            status: outcome.status.into(),
            drop_reason: outcome.drop_reason.map(str::to_owned),
            transforms_json,
            sink_kind: sink_kind.into(),
            sink_ref: outcome.sink_ref.or(declared_ref),
            payload_text: outcome.payload,
            error: outcome.error,
            created_at: firing.created_at,
            fact_log_id: firing.fact_log_id,
        },
    )
    .await
    .map_err(|e| e.to_string())
}

fn text_payload(fields: &BTreeMap<String, Value>) -> Option<String> {
    fields
        .get("text")
        .and_then(Value::as_str)
        .and_then(cairn_core_base::storage::firing_snapshot)
}

fn issue_payload(fields: &BTreeMap<String, Value>) -> Option<String> {
    fields
        .get("title")
        .or_else(|| fields.get("text"))
        .and_then(Value::as_str)
        .and_then(cairn_core_base::storage::firing_snapshot)
}

#[cfg(any(test, feature = "test-utils"))]
pub mod testing {
    use super::*;
    pub use crate::routes::definition::FIXTURE_B;

    pub async fn dispatch(
        orch: &Orchestrator,
        fact: RouteFact,
        presence: Presence,
        context: RouteContext<'_>,
    ) -> Result<(), String> {
        let source = crate::routes::worker::project_source(orch, context.project_id).await?;
        let routes = orch.fact_log.index.routes(
            &orch.config_dir,
            source.as_ref(),
            orch.services.clock.now(),
        )?;
        dispatch_row(orch, &fact, presence, context, &routes).await
    }

    pub fn channel_fact(text: &str) -> RouteFact {
        RouteFact {
            source: "channel_message".into(),
            identity: "inbound:1".into(),
            fields: BTreeMap::from([
                ("project".into(), Value::String("cairn".into())),
                ("provider".into(), Value::String("telegram".into())),
                ("conversation".into(), Value::String("telegram:42".into())),
                ("bindingKind".into(), Value::String("ambient".into())),
                ("addressed".into(), Value::Bool(false)),
                ("target".into(), Value::String("cairn://p/cairn".into())),
                ("text".into(), Value::String(text.into())),
            ]),
            origin: None,
            summary: Some(text.into()),
            route_provenance: None,
        }
    }

    pub async fn logged(
        orch: &Orchestrator,
        fact: &RouteFact,
        project_id: Option<&str>,
    ) -> (i64, String) {
        let id = cairn_core_base::storage::insert_fact(
            &orch.db.local,
            cairn_core_base::storage::NewFact {
                project_id: project_id.map(str::to_owned),
                source: fact.source.clone(),
                identity: fact.identity.clone(),
                record_ref: "cairn://p/cairn/42".into(),
                record_id: None,
                fields_json: serde_json::to_string(&fact.fields).unwrap(),
                summary: fact.summary.clone(),
                presence: "away".into(),
                actor_job_id: None,
                origin_principal_json: None,
                origin_appearance_json: None,
                route_provenance: None,
                minted_at: 1,
            },
            cairn_core_base::storage::LogDedupe::Unique,
        )
        .await
        .unwrap()
        .expect("a fresh row");
        let row = cairn_core_base::storage::get_fact(&orch.db.local, id)
            .await
            .unwrap()
            .unwrap();
        (id, crate::routes::event_uri(orch, &row).await)
    }

    pub fn at_event<'a>(project_id: Option<&'a str>, id: i64, uri: &'a str) -> RouteContext<'a> {
        RouteContext {
            project_id,
            project_path: None,
            event: Some(LoggedEvent { id, uri }),
        }
    }

    pub const PROJECT_FIXTURE: &str =
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES('p', 'w', 'Cairn', 'cairn', '/tmp/cairn', 1, 1);
             INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
               VALUES('i', 'p', 42, 'Target', 'active', 1, 1);";

    pub async fn deciding_workspace(
        replies: Vec<Value>,
        routes: &[(&str, &str)],
    ) -> (
        Orchestrator,
        std::sync::Arc<crate::orchestrator::decide_fixtures::Scripted>,
    ) {
        let (orch, scripted, _) = crate::orchestrator::decide_fixtures::workspace_with_server(
            crate::credentials::CustomProtocol::Decisions,
            Some("gateway-key"),
            "typesafe-ai/jev",
            replies,
        )
        .await;
        std::fs::create_dir_all(orch.config_dir.join("routes")).unwrap();
        for (name, body) in routes {
            std::fs::write(orch.config_dir.join(format!("routes/{name}.yaml")), body).unwrap();
        }
        orch.db.local.execute_batch(PROJECT_FIXTURE).await.unwrap();
        orch.db
            .local
            .execute_batch(
                "INSERT INTO issues(id, project_id, number, title, status, created_at, updated_at)
                   VALUES('i12', 'p', 12, 'Twelve', 'active', 1, 1), ('i34', 'p', 34, 'Thirty-four', 'active', 1, 1);",
            )
            .await
            .unwrap();
        (orch, scripted)
    }

    pub fn choice_reply(name: &str, choice: &str, probabilities: &[(&str, f64)]) -> Value {
        serde_json::json!({
            "model": "typesafe-ai/jev",
            "answers": [{
                "type": "choice", "name": name, "choice": choice,
                "probabilities": probabilities.iter().map(|(value, probability)| serde_json::json!({"value": value, "probability": probability})).collect::<Vec<_>>()
            }],
            "usage": {"input_tokens": 30, "output_tokens": 0}
        })
    }

    pub fn in_project() -> RouteContext<'static> {
        RouteContext {
            project_id: Some("p"),
            project_path: None,
            event: None,
        }
    }
}
