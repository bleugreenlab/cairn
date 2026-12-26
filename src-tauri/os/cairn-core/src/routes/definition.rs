use super::decision::{answer_field, check_clause_value, split_answer_key, AnswerField};
use super::graph::RouteGraph;
use super::predicate::{
    clause_value_problem, AddressKind, FactRegistry, TriggerClause, ANSWERS_PREFIX, EVENT_FIELD,
};
use crate::models::decision::{DecisionNode, DecisionQuestion, Thresholds};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteDefinition {
    pub name: String,
    pub description: String,
    pub enabled: bool,
    pub nodes: Vec<RouteNode>,
    pub edges: Vec<RouteEdge>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dedupe: Option<DedupeWindow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChannelDestination {
    Subscriptions,
    Conversation(crate::channels::ConversationAddress),
}

impl Serialize for ChannelDestination {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Subscriptions => serializer.serialize_str("subscriptions"),
            Self::Conversation(address) => address.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for ChannelDestination {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        match value.as_str() {
            "subscriptions" | "notify" => Ok(Self::Subscriptions),
            _ => value
                .parse()
                .map(Self::Conversation)
                .map_err(serde::de::Error::custom),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct NodePosition {
    pub x: f32,
    pub y: f32,
}

#[derive(Debug, Clone)]
pub struct RouteNode {
    pub id: String,
    pub name: String,
    pub position: Option<NodePosition>,
    pub config: RouteNodeConfig,
}

#[derive(Debug, Clone)]
pub enum RouteNodeConfig {
    Trigger {
        when: TriggerClause,
    },
    Response {
        response: String,
        args: BTreeMap<String, ArgumentBinding>,
    },
    Decision {
        decision: DecisionNode,
        input: Option<ArgumentBinding>,
    },
    Sink {
        sink: RouteSink,
    },
}

impl RouteNodeConfig {
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Trigger { .. } => "trigger",
            Self::Response { .. } => "response",
            Self::Decision { .. } => "decision",
            Self::Sink { .. } => "sink",
        }
    }

    pub fn is_trigger(&self) -> bool {
        matches!(self, Self::Trigger { .. })
    }

    pub fn is_decision(&self) -> bool {
        matches!(self, Self::Decision { .. })
    }

    pub fn is_sink(&self) -> bool {
        matches!(self, Self::Sink { .. })
    }

    pub fn produces_content(&self) -> bool {
        matches!(self, Self::Response { .. })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RouteEdge {
    pub from: String,
    pub to: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty", with = "edge_when")]
    pub when: Vec<TriggerClause>,
}

impl RouteEdge {
    pub fn new(from: impl Into<String>, to: impl Into<String>) -> Self {
        Self {
            from: from.into(),
            to: to.into(),
            when: Vec::new(),
        }
    }
}

mod edge_when {
    use super::TriggerClause;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(
        when: &[TriggerClause],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match when {
            [one] => one.serialize(serializer),
            many => many.serialize(serializer),
        }
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<TriggerClause>, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            One(TriggerClause),
            Many(Vec<TriggerClause>),
        }
        match Raw::deserialize(deserializer) {
            Ok(Raw::One(clause)) => Ok(vec![clause]),
            Ok(Raw::Many(clauses)) => Ok(clauses),
            Err(_) => Err(serde::de::Error::custom(
                "an edge's when is one clause map or a list of clause maps",
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub enum Bindable<T> {
    Fixed(T),
    Bound(ArgumentBinding),
}

impl<T> Bindable<T> {
    pub fn fixed(&self) -> Option<&T> {
        match self {
            Self::Fixed(value) => Some(value),
            Self::Bound(_) => None,
        }
    }

    pub fn bound(&self) -> Option<&ArgumentBinding> {
        match self {
            Self::Fixed(_) => None,
            Self::Bound(binding) => Some(binding),
        }
    }
}

impl<T: Serialize> Serialize for Bindable<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Fixed(value) => value.serialize(serializer),
            Self::Bound(binding) => binding.serialize(serializer),
        }
    }
}

impl<'de, T: serde::de::DeserializeOwned> Deserialize<'de> for Bindable<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let fixed = |value: Value| {
            T::deserialize(value)
                .map(Self::Fixed)
                .map_err(D::Error::custom)
        };
        match Value::deserialize(deserializer)? {
            Value::Object(mut map) if map.len() == 1 && map.contains_key("value") => {
                fixed(map.remove("value").unwrap_or(Value::Null))
            }
            Value::Object(map) if map.contains_key("field") || map.contains_key("from") => {
                ArgumentBinding::deserialize(Value::Object(map))
                    .map(Self::Bound)
                    .map_err(D::Error::custom)
            }
            Value::Object(_) => Err(D::Error::custom(
                "an address is a literal, or a binding: { field: <fact or answer field> } or { from: <node> }",
            )),
            other => fixed(other),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", untagged)]
pub enum ArgumentBinding {
    Field { field: String },
    Node { from: String },
    Value { value: Value },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteSink {
    Channel {
        #[serde(alias = "register")]
        destination: Bindable<ChannelDestination>,
        #[serde(default, rename = "initiatedBy")]
        initiated_by: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        body: Option<String>,
    },
    Message {
        target: Bindable<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        body: Option<String>,
        #[serde(default, skip_serializing_if = "SinkUrgency::is_queue")]
        urgency: SinkUrgency,
    },
    Issue(IssueSink),
    Label {
        issue: ArgumentBinding,
        labels: Vec<String>,
    },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(try_from = "FiledIssueSink")]
pub struct IssueSink {
    pub labels: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution: Option<crate::models::ExecutionSettings>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FiledIssueSink {
    #[serde(default)]
    labels: Vec<String>,
    #[serde(default)]
    recipe: Option<Value>,
    #[serde(default, deserialize_with = "present")]
    execution: Option<Value>,
}

fn present<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<Value>, D::Error> {
    Value::deserialize(deserializer).map(Some)
}

impl TryFrom<FiledIssueSink> for IssueSink {
    type Error = String;

    fn try_from(filed: FiledIssueSink) -> Result<Self, String> {
        use cairn_common::retired_recipes::{refusal, SettingsPlace};
        if let Some(recipe) = filed.recipe {
            return Err(refusal(
                "recipe",
                recipe.as_str(),
                SettingsPlace::ExecutionObject,
            ));
        }
        let execution = match filed.execution {
            None => None,
            Some(Value::Object(fields)) => {
                let accepted = crate::models::EXECUTION_SETTING_KEYS;
                if let Some(unknown) = fields.keys().find(|key| !accepted.contains(&key.as_str())) {
                    return Err(format!(
                        "an issue sink's execution has no key `{unknown}`; it takes {}",
                        accepted.join(", ")
                    ));
                }
                Some(crate::models::ExecutionSettings::from_filed(
                    &fields,
                    "execution",
                )?)
            }
            Some(_) => {
                return Err(
                    "an issue sink's execution is an object of literal settings: `{}` starts work \
                     with the defaults; omit the key to create the issue without starting work"
                        .into(),
                )
            }
        };
        Ok(Self {
            labels: filed.labels,
            execution,
        })
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SinkUrgency {
    Passive,
    #[default]
    Queue,
}

impl SinkUrgency {
    fn is_queue(&self) -> bool {
        *self == Self::Queue
    }

    pub fn delivery(self) -> crate::models::DeliveryUrgency {
        match self {
            Self::Passive => crate::models::DeliveryUrgency::Passive,
            Self::Queue => crate::models::DeliveryUrgency::Queue,
        }
    }
}

impl<'de> Deserialize<'de> for SinkUrgency {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        match value.as_str() {
            "passive" => Ok(Self::Passive),
            "queue" => Ok(Self::Queue),
            other => Err(serde::de::Error::custom(format!(
                "a message sink's urgency is `passive` or `queue`, not `{other}`: a route's delivery never pre-empts a turn"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DedupeWindow(Duration);

impl DedupeWindow {
    pub fn duration(self) -> Duration {
        self.0
    }
}

impl std::fmt::Display for DedupeWindow {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let seconds = self.0.as_secs();
        match seconds {
            s if s > 0 && s % 3600 == 0 => write!(f, "{}h", s / 3600),
            s if s > 0 && s % 60 == 0 => write!(f, "{}m", s / 60),
            s => write!(f, "{s}s"),
        }
    }
}

impl Serialize for DedupeWindow {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for DedupeWindow {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Raw {
            Window(String),
            Rewritten { secs: u64 },
        }
        match Raw::deserialize(deserializer)? {
            Raw::Window(raw) => parse_duration(&raw)
                .map(DedupeWindow)
                .map_err(serde::de::Error::custom),
            Raw::Rewritten { secs } => Ok(DedupeWindow(Duration::from_secs(secs))),
        }
    }
}

pub fn parse_definition(input: &str, registry: &FactRegistry) -> Result<RouteDefinition, String> {
    let definition: RouteDefinition =
        serde_yaml::from_str(input).map_err(|error| format!("invalid route YAML: {error}"))?;
    definition.validate(registry)?;
    Ok(definition)
}

impl RouteDefinition {
    pub fn sinks(&self) -> impl Iterator<Item = &RouteSink> {
        self.nodes.iter().filter_map(|node| match &node.config {
            RouteNodeConfig::Sink { sink } => Some(sink),
            _ => None,
        })
    }

    pub fn triggers(&self) -> impl Iterator<Item = &TriggerClause> {
        self.nodes.iter().filter_map(|node| match &node.config {
            RouteNodeConfig::Trigger { when } => Some(when),
            _ => None,
        })
    }

    pub fn responses(&self) -> impl Iterator<Item = &str> {
        self.nodes.iter().filter_map(|node| match &node.config {
            RouteNodeConfig::Response { response, .. } => Some(response.as_str()),
            _ => None,
        })
    }

    pub fn validate(&self, registry: &FactRegistry) -> Result<(), String> {
        if self.name.trim().is_empty() {
            return Err("route name cannot be empty".into());
        }
        let graph = RouteGraph::new(self)?;
        if graph.triggers().next().is_none() {
            return Err("route must declare at least one trigger node".into());
        }
        if graph.sinks().next().is_none() {
            return Err("route must declare at least one sink node".into());
        }
        for index in 0..self.nodes.len() {
            self.validate_node(&graph, index, registry)?;
        }
        validate_edges(&graph, registry)
    }

    fn validate_node(
        &self,
        graph: &RouteGraph<'_>,
        index: usize,
        registry: &FactRegistry,
    ) -> Result<(), String> {
        let node = graph.node(index);
        let id = &node.id;
        if !graph.is_reachable(index) {
            return Err(format!("node '{id}' is not reachable from any trigger"));
        }
        if !graph.reaches_sink(index) {
            return Err(format!("node '{id}' reaches no sink"));
        }
        if graph.producers(index).len() > 1 {
            return Err(format!(
                "node '{id}' takes content from more than one response node, which leaves its input ambiguous"
            ));
        }
        match &node.config {
            RouteNodeConfig::Trigger { when } => {
                if !graph.incoming(index).is_empty() {
                    return Err(format!("trigger node '{id}' cannot have an incoming edge"));
                }
                let source = when
                    .get("fact")
                    .and_then(Value::as_str)
                    .ok_or_else(|| format!("trigger node '{id}' requires a scalar 'fact'"))?;
                registry.validate_clause(source, when)?;
            }
            RouteNodeConfig::Response { response, args } => {
                if response.trim().is_empty() {
                    return Err(format!("response node '{id}' must name a response"));
                }
                for (argument, binding) in args {
                    validate_binding(
                        graph,
                        index,
                        registry,
                        binding,
                        &format!("response node '{id}' argument '{argument}'"),
                    )?;
                }
            }
            RouteNodeConfig::Decision { decision, input } => {
                let problems = decision.problems();
                if !problems.is_empty() {
                    return Err(format!("decision node '{id}': {}", problems.join("; ")));
                }
                if let Some(input) = input {
                    validate_binding(
                        graph,
                        index,
                        registry,
                        input,
                        &format!("decision node '{id}' input"),
                    )?;
                }
            }
            RouteNodeConfig::Sink { sink } => {
                if !graph.outgoing(index).is_empty() {
                    return Err(format!(
                        "sink node '{id}' is terminal and cannot have an outgoing edge"
                    ));
                }
                validate_sink(graph, index, registry, sink)?;
            }
        }
        Ok(())
    }
}

enum AnswerLookup {
    Undeclared(String),
    Invalid(String),
}

fn answer_at(
    graph: &RouteGraph<'_>,
    at: usize,
    include_self: bool,
    key: &str,
) -> Result<AnswerField, AnswerLookup> {
    let Some((question, rest)) = split_answer_key(key) else {
        return Err(AnswerLookup::Invalid(format!(
            "'{key}' is not an answer field; answer fields read answers.<question>.<field>"
        )));
    };
    let declaring: Vec<&DecisionQuestion> = graph
        .dominating_decisions(at, include_self)
        .into_iter()
        .filter_map(|(_, decision)| decision.questions.iter().find(|q| q.name == question))
        .collect();
    match declaring.as_slice() {
        [] => Err(AnswerLookup::Undeclared(question.to_string())),
        [only] => answer_field(only, rest).map_err(AnswerLookup::Invalid),
        _ => Err(AnswerLookup::Invalid(format!(
            "'{key}' is ambiguous: more than one decision above it asks '{question}'"
        ))),
    }
}

fn answer_refusal(what: &str, key: &str, lookup: AnswerLookup) -> String {
    match lookup {
        AnswerLookup::Undeclared(question) => {
            format!("{what} reads {key}, but no decision above it asks '{question}'")
        }
        AnswerLookup::Invalid(problem) => format!("{what}: {problem}"),
    }
}

fn validate_edges(graph: &RouteGraph<'_>, registry: &FactRegistry) -> Result<(), String> {
    for edge in graph.edges() {
        let (from, to) = (graph.node(edge.from), graph.node(edge.to));
        let name = format!("edge '{}' → '{}'", from.id, to.id);
        if let RouteNodeConfig::Decision { decision, .. } = &from.config {
            if edge.when.is_empty() {
                let example = decision
                    .questions
                    .first()
                    .map(|question| {
                        format!(" (for example answers.{}.outcome: admitted)", question.name)
                    })
                    .unwrap_or_default();
                return Err(format!(
                    "{name} leaves a decision, so it needs a when clause{example}"
                ));
            }
        }
        for clause in edge.when {
            if clause.is_empty() {
                return Err(format!("{name} has an empty when clause"));
            }
            for (key, value) in clause {
                validate_edge_test(graph, edge.from, registry, &name, key, value)?;
            }
        }
    }
    Ok(())
}

fn validate_edge_test(
    graph: &RouteGraph<'_>,
    from: usize,
    registry: &FactRegistry,
    name: &str,
    key: &str,
    value: &Value,
) -> Result<(), String> {
    if let Some(problem) = clause_value_problem(key, value) {
        return Err(format!("{name}: {problem}"));
    }
    match key {
        "fact" => {
            let named = match value {
                Value::Array(items) => items.iter().all(Value::is_string),
                value => value.is_string(),
            };
            if !named {
                return Err(format!("{name}: 'fact' names a fact source"));
            }
        }
        "presence" => {
            if !matches!(value.as_str(), Some("active" | "away")) {
                return Err(format!("{name}: presence must be active or away"));
            }
        }
        key if key.starts_with(ANSWERS_PREFIX) => {
            let field = answer_at(graph, from, true, key)
                .map_err(|lookup| answer_refusal(name, key, lookup))?;
            check_clause_value(&field, value).map_err(|problem| format!("{name}: {problem}"))?;
        }
        key => {
            let field = key.strip_suffix("Prefix").unwrap_or(key);
            let available = graph
                .fact_sources(from)
                .iter()
                .all(|source| registry.source_has_field(source, field));
            if !available {
                return Err(format!(
                    "{name} tests '{key}', which is not available from every fact source reaching it"
                ));
            }
        }
    }
    Ok(())
}

fn validate_bound_address(
    graph: &RouteGraph<'_>,
    index: usize,
    registry: &FactRegistry,
    binding: &ArgumentBinding,
    kind: AddressKind,
    what: &str,
) -> Result<(), String> {
    let carries = match kind {
        AddressKind::Conversation => "conversation address",
        AddressKind::Target => "message target",
    };
    match binding {
        ArgumentBinding::Field { field } if field.starts_with(ANSWERS_PREFIX) => {
            let answer = answer_at(graph, index, false, field)
                .map_err(|lookup| answer_refusal(what, field, lookup))?;
            if kind == AddressKind::Target && answer.address {
                Ok(())
            } else {
                Err(format!(
                    "{what} is bound to '{field}', which carries no {carries}"
                ))
            }
        }
        ArgumentBinding::Field { field } => {
            let carried = graph
                .fact_sources(index)
                .iter()
                .all(|source| registry.field_address(source, field) == Some(kind));
            if carried {
                Ok(())
            } else {
                Err(format!(
                    "{what} is bound to '{field}', which carries no {carries}"
                ))
            }
        }
        ArgumentBinding::Node { .. } => Ok(()),
        ArgumentBinding::Value { .. } => Err(format!(
            "{what} spells a literal as a binding; write the address itself"
        )),
    }
}

fn validate_sink(
    graph: &RouteGraph<'_>,
    index: usize,
    registry: &FactRegistry,
    sink: &RouteSink,
) -> Result<(), String> {
    let id = &graph.node(index).id;
    let body = match sink {
        RouteSink::Message { body, .. } | RouteSink::Channel { body, .. } => body.as_deref(),
        _ => None,
    };
    if let Some(body) = body {
        if body.trim().is_empty() {
            return Err(format!("sink '{id}' body must not be blank"));
        }
        for token in cairn_core_base::text_template::tokens(body) {
            let cairn_core_base::text_template::Token::Placeholder { name, .. } = token else {
                continue;
            };
            let what = format!("sink '{id}' body");
            let binding = ArgumentBinding::Field { field: name.into() };
            if let Err(problem) = validate_binding(graph, index, registry, &binding, &what) {
                if name.starts_with(ANSWERS_PREFIX) {
                    return Err(problem);
                }
                return Err(format!(
                    "sink '{id}' body names {{{{{name}}}}}, which no field reaching it provides"
                ));
            }
        }
    }
    match sink {
        RouteSink::Channel {
            destination,
            initiated_by,
            ..
        } => match destination {
            Bindable::Fixed(ChannelDestination::Subscriptions) => {
                if initiated_by
                    .as_deref()
                    .is_some_and(|v| v != "operator_subscription" && v != "cairn_push")
                {
                    return Err("unknown channel initiatedBy value".into());
                }
            }
            Bindable::Fixed(ChannelDestination::Conversation(_)) => {
                if initiated_by.is_some() {
                    return Err("a conversation channel sink is always Cairn-initiated and cannot declare initiatedBy".into());
                }
            }
            Bindable::Bound(binding) => {
                if initiated_by.is_some() {
                    return Err(format!("channel sink '{id}' binds its destination to a conversation, which is always Cairn-initiated and cannot declare initiatedBy"));
                }
                let what = format!("channel sink '{id}' destination");
                validate_binding(graph, index, registry, binding, &what)?;
                validate_bound_address(
                    graph,
                    index,
                    registry,
                    binding,
                    AddressKind::Conversation,
                    &what,
                )?;
            }
        },
        RouteSink::Message {
            target: Bindable::Fixed(target),
            ..
        } if !super::decision::is_message_target(target) => {
            return Err("message target must be a canonical project, issue, or thread URI".into())
        }
        RouteSink::Message {
            target: Bindable::Bound(binding),
            ..
        } => {
            let what = format!("message sink '{id}' target");
            validate_binding(graph, index, registry, binding, &what)?;
            validate_bound_address(graph, index, registry, binding, AddressKind::Target, &what)?;
        }
        RouteSink::Issue(IssueSink { labels, .. }) | RouteSink::Label { labels, .. } => {
            if labels.is_empty() {
                return Err("issue and label sinks require at least one label".into());
            }
            if labels.iter().any(|label| label.trim().is_empty()) {
                return Err("sink labels must be non-empty strings".into());
            }
        }
        RouteSink::Message { .. } => {}
    }
    if let RouteSink::Label { issue, .. } = sink {
        if let ArgumentBinding::Value { value } = issue {
            let Some(target) = value.as_str() else {
                return Err("label sink issue value must be a canonical issue URI string".into());
            };
            if !matches!(
                cairn_uri::parse_uri(target),
                Some(cairn_uri::CairnResource::Issue { .. })
            ) {
                return Err("label sink issue value must be a canonical issue URI".into());
            }
        }
        validate_binding(
            graph,
            index,
            registry,
            issue,
            &format!("label sink '{}' issue address", graph.node(index).id),
        )?;
    }
    Ok(())
}

fn validate_binding(
    graph: &RouteGraph<'_>,
    index: usize,
    registry: &FactRegistry,
    binding: &ArgumentBinding,
    what: &str,
) -> Result<(), String> {
    match binding {
        ArgumentBinding::Field { field } if field.starts_with(ANSWERS_PREFIX) => {
            answer_at(graph, index, false, field)
                .map_err(|lookup| answer_refusal(what, field, lookup))?;
        }
        ArgumentBinding::Field { field } if field == EVENT_FIELD => {}
        ArgumentBinding::Field { field } => {
            let available = graph
                .fact_sources(index)
                .iter()
                .all(|source| registry.source_has_field(source, field));
            if !available {
                return Err(format!(
                    "{what} binds field '{field}', which is not available from every fact source reaching it"
                ));
            }
        }
        ArgumentBinding::Node { from } => {
            let source = graph
                .index_of(from)
                .ok_or_else(|| format!("{what} reads unknown node '{from}'"))?;
            if !graph.node(source).config.produces_content() {
                return Err(format!(
                    "{what} reads node '{from}', which is not a response node"
                ));
            }
            if !graph.dominates(source, index) {
                return Err(format!(
                    "{what} reads node '{from}', which does not run on every path that reaches it"
                ));
            }
        }
        ArgumentBinding::Value { .. } => {}
    }
    Ok(())
}

impl Serialize for RouteNode {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("id", &self.id)?;
        map.serialize_entry("type", self.config.type_name())?;
        if !self.name.is_empty() {
            map.serialize_entry("name", &self.name)?;
        }
        if let Some(position) = &self.position {
            map.serialize_entry("position", position)?;
        }
        match &self.config {
            RouteNodeConfig::Trigger { when } => map.serialize_entry("when", when)?,
            RouteNodeConfig::Response { response, args } => {
                map.serialize_entry("response", response)?;
                if !args.is_empty() {
                    map.serialize_entry("args", args)?;
                }
            }
            RouteNodeConfig::Decision { decision, input } => {
                if let Some(input) = input {
                    map.serialize_entry("input", input)?;
                }
                map.serialize_entry("questions", &decision.questions)?;
                if let Some(models) = &decision.models {
                    map.serialize_entry("models", models)?;
                }
                if !decision.thresholds.is_empty() {
                    map.serialize_entry("thresholds", &decision.thresholds)?;
                }
            }
            RouteNodeConfig::Sink { sink } => map.serialize_entry("sink", sink)?,
        }
        map.end()
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawNode {
    id: String,
    #[serde(rename = "type")]
    node_type: String,
    #[serde(default)]
    name: String,
    #[serde(default)]
    position: Option<NodePosition>,
    #[serde(default)]
    when: Option<TriggerClause>,
    #[serde(default)]
    response: Option<String>,
    #[serde(default)]
    args: Option<BTreeMap<String, ArgumentBinding>>,
    #[serde(default)]
    input: Option<ArgumentBinding>,
    #[serde(default)]
    questions: Option<Vec<DecisionQuestion>>,
    #[serde(default)]
    models: Option<Vec<cairn_config::allotment::AllotmentEntry>>,
    #[serde(default)]
    thresholds: Option<Thresholds>,
    #[serde(default)]
    sink: Option<RouteSink>,
}

impl RawNode {
    fn into_node(self) -> Result<RouteNode, String> {
        let declared = [
            ("when", self.when.is_some()),
            ("response", self.response.is_some()),
            ("args", self.args.is_some()),
            ("input", self.input.is_some()),
            ("questions", self.questions.is_some()),
            ("models", self.models.is_some()),
            ("thresholds", self.thresholds.is_some()),
            ("sink", self.sink.is_some()),
        ];
        let only = |allowed: &[&str]| -> Result<(), String> {
            match declared
                .iter()
                .find(|(key, present)| *present && !allowed.contains(key))
            {
                Some((key, _)) => Err(format!(
                    "{} node '{}' cannot declare '{key}'",
                    self.node_type, self.id
                )),
                None => Ok(()),
            }
        };
        let missing = |key: &str| format!("{} node '{}' requires '{key}'", self.node_type, self.id);
        let config = match self.node_type.as_str() {
            "trigger" => {
                only(&["when"])?;
                RouteNodeConfig::Trigger {
                    when: self.when.clone().ok_or_else(|| missing("when"))?,
                }
            }
            "response" => {
                only(&["response", "args"])?;
                RouteNodeConfig::Response {
                    response: self.response.clone().ok_or_else(|| missing("response"))?,
                    args: self.args.clone().unwrap_or_default(),
                }
            }
            "decision" => {
                only(&["input", "questions", "models", "thresholds"])?;
                RouteNodeConfig::Decision {
                    decision: DecisionNode {
                        questions: self.questions.clone().ok_or_else(|| missing("questions"))?,
                        models: self.models.clone(),
                        thresholds: self.thresholds.unwrap_or_default(),
                    },
                    input: self.input.clone(),
                }
            }
            "sink" => {
                only(&["sink"])?;
                RouteNodeConfig::Sink {
                    sink: self.sink.clone().ok_or_else(|| missing("sink"))?,
                }
            }
            other => {
                return Err(format!(
                "unknown route node type '{other}', expected trigger, response, decision, or sink"
            ))
            }
        };
        Ok(RouteNode {
            id: self.id,
            name: self.name,
            position: self.position,
            config,
        })
    }
}

impl<'de> Deserialize<'de> for RouteNode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        RawNode::deserialize(deserializer)?
            .into_node()
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyTransform {
    response: String,
    #[serde(default)]
    args: BTreeMap<String, ArgumentBinding>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawDefinition {
    name: String,
    description: String,
    #[serde(default = "enabled")]
    enabled: bool,
    #[serde(default)]
    nodes: Option<Vec<RouteNode>>,
    #[serde(default)]
    edges: Option<Vec<RouteEdge>>,
    #[serde(default)]
    when: Option<Vec<TriggerClause>>,
    #[serde(default)]
    transforms: Option<Vec<LegacyTransform>>,
    #[serde(default, deserialize_with = "deserialize_legacy_sinks")]
    to: Option<Vec<RouteSink>>,
    #[serde(default)]
    dedupe: Option<DedupeWindow>,
}

impl<'de> Deserialize<'de> for RouteDefinition {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = RawDefinition::deserialize(deserializer)?;
        let legacy = raw.when.is_some() || raw.transforms.is_some() || raw.to.is_some();
        if legacy && (raw.nodes.is_some() || raw.edges.is_some()) {
            return Err(serde::de::Error::custom(
                "a route declares either nodes and edges or the older when/transforms/to, not both",
            ));
        }
        let (nodes, edges) = if legacy {
            heal(
                raw.when.unwrap_or_default(),
                raw.transforms.unwrap_or_default(),
                raw.to.unwrap_or_default(),
            )
        } else {
            (raw.nodes.unwrap_or_default(), raw.edges.unwrap_or_default())
        };
        Ok(RouteDefinition {
            name: raw.name,
            description: raw.description,
            enabled: raw.enabled,
            nodes,
            edges,
            dedupe: raw.dedupe,
        })
    }
}

fn heal(
    when: Vec<TriggerClause>,
    transforms: Vec<LegacyTransform>,
    to: Vec<RouteSink>,
) -> (Vec<RouteNode>, Vec<RouteEdge>) {
    let bare = |id: String, config: RouteNodeConfig| RouteNode {
        id,
        name: String::new(),
        position: None,
        config,
    };
    let ids = |prefix: &str, count: usize| -> Vec<String> {
        (1..=count).map(|n| format!("{prefix}-{n}")).collect()
    };
    let (triggers, responses, sinks) = (
        ids("trigger", when.len()),
        ids("response", transforms.len()),
        ids("sink", to.len()),
    );

    let mut nodes = Vec::new();
    for (id, clause) in triggers.iter().zip(when) {
        nodes.push(bare(id.clone(), RouteNodeConfig::Trigger { when: clause }));
    }
    for (id, transform) in responses.iter().zip(transforms) {
        nodes.push(bare(
            id.clone(),
            RouteNodeConfig::Response {
                response: transform.response,
                args: transform.args,
            },
        ));
    }
    for (id, sink) in sinks.iter().zip(to) {
        nodes.push(bare(id.clone(), RouteNodeConfig::Sink { sink }));
    }

    let mut edges = Vec::new();
    let mut connect = |from: &str, to: &str| edges.push(RouteEdge::new(from, to));
    let after_triggers: Vec<&String> = match responses.first() {
        Some(head) => vec![head],
        None => sinks.iter().collect(),
    };
    for trigger in &triggers {
        for target in &after_triggers {
            connect(trigger, target);
        }
    }
    for pair in responses.windows(2) {
        connect(&pair[0], &pair[1]);
    }
    if let Some(tail) = responses.last() {
        for sink in &sinks {
            connect(tail, sink);
        }
    }
    (nodes, edges)
}

fn deserialize_legacy_sinks<'de, D>(deserializer: D) -> Result<Option<Vec<RouteSink>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Sinks;

    impl<'de> serde::de::Visitor<'de> for Sinks {
        type Value = Vec<RouteSink>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a sink map or a sequence of sink maps")
        }

        fn visit_seq<A: serde::de::SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
            Deserialize::deserialize(serde::de::value::SeqAccessDeserializer::new(seq))
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
            RouteSink::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                .map(|sink| vec![sink])
        }
    }

    deserializer.deserialize_any(Sinks).map(Some)
}

fn enabled() -> bool {
    true
}

fn parse_duration(raw: &str) -> Result<Duration, String> {
    let (number, unit) = raw.split_at(raw.find(|c: char| !c.is_ascii_digit()).unwrap_or(raw.len()));
    let value: u64 = number
        .parse()
        .map_err(|_| format!("invalid duration '{raw}'"))?;
    let seconds = match unit {
        "s" => value,
        "m" => value * 60,
        "h" => value * 3600,
        _ => return Err(format!("invalid duration '{raw}'")),
    };
    Ok(Duration::from_secs(seconds))
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub const FIXTURE_A: &str = r#"name: Pick an issue
description: Decide which issue should hear about an unaddressed channel message.
nodes:
  - { id: inbound, type: trigger, position: {x: 0, y: 0}, when: { fact: channel_message, addressed: false } }
  - id: pick
    type: decision
    position: {x: 240, y: 0}
    questions:
      - name: target
        type: choice
        instructions: Which issue should hear about this?
        options: [ { value: "cairn://p/cairn/12" }, { value: "cairn://p/cairn/34" } ]
    thresholds: { native: 0.6 }
  - { id: deliver, type: sink, position: {x: 480, y: 0}, sink: { kind: message, target: { field: answers.target.pick } } }
edges:
  - { from: inbound, to: pick }
  - { from: pick, to: deliver, when: { answers.target.outcome: admitted, answers.target.confidence: { gte: 0.6 } } }
"#;

#[cfg(any(test, feature = "test-utils"))]
pub const FIXTURE_B: &str = r#"name: Ambient routing
description: Route unaddressed ambient channel messages to the threads that own them.
nodes:
  - { id: inbound, type: trigger, when: { fact: channel_message, bindingKind: ambient, addressed: false } }
  - id: pick
    type: decision
    input: { field: text }
    questions: [ { name: thread, type: choice, instructions: Which thread owns this?, source: chartered_threads, topK: 2 } ]
  - { id: deliver, type: sink, sink: { kind: message, target: { field: answers.thread.addresses } } }
  - { id: ack_routed, type: sink, sink: { kind: channel, destination: { field: conversation } } }
  - { id: ack_unrouted, type: sink, sink: { kind: channel, destination: { field: conversation } } }
  - { id: ack_refused, type: sink, sink: { kind: channel, destination: "telegram:42" } }
  - { id: ack_error, type: sink, sink: { kind: channel, destination: { field: conversation } } }
edges:
  - { from: inbound, to: pick }
  - { from: pick, to: deliver, when: { answers.thread.outcome: admitted } }
  - { from: pick, to: ack_routed, when: { answers.thread.outcome: admitted } }
  - { from: pick, to: ack_unrouted, when: { answers.thread.outcome: below_threshold } }
  - { from: pick, to: ack_refused, when: { answers.thread.outcome: refused } }
  - { from: pick, to: ack_error, when: { answers.thread.outcome: [unanswerable, failed] } }
"#;
