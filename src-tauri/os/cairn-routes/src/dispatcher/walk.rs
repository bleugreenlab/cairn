use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;

use cairn_core::models::decision::DecisionNode;
use cairn_core::routes::{
    explain_clause, matches, ArgumentBinding, Fact, GraphEdge, Presence, RouteFact, RouteGraph,
    RouteNode, RouteNodeConfig, RouteSink,
};
use serde_json::{Map, Value};

use crate::decision::{self as decisions, DecisionRun};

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
    pub(super) nodes: Vec<Value>,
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
        fields.insert(
            cairn_core::routes::EVENT_FIELD.into(),
            Value::String(event.to_owned()),
        );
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
    pub(super) fn value(&self, binding: &ArgumentBinding) -> Value {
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

    pub(super) fn string(&self, binding: &ArgumentBinding) -> Result<String, String> {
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

pub(super) fn trigger_matches(node: &RouteNode, fact: &RouteFact, presence: Presence) -> bool {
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
