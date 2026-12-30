use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::execution::gates::vocabulary::{GateFact, GateVocabulary};

pub type TriggerClause = BTreeMap<String, Value>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldKind {
    Scalar,
    List,
}

#[derive(Debug, Clone, Copy)]
pub struct ThreadScope<'a> {
    pub home_project_id: Option<&'a str>,
    pub home_project_key: Option<&'a str>,
    pub row_project_id: Option<&'a str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeExclusion {
    OwnProject,
    NamedProjects,
}

pub fn scope_exclusion(
    named: Option<&Value>,
    fact: &Fact<'_>,
    scope: &ThreadScope<'_>,
) -> Option<ScopeExclusion> {
    match named {
        None => scope
            .row_project_id
            .is_some_and(|row| scope.home_project_id != Some(row))
            .then_some(ScopeExclusion::OwnProject),
        Some(expected) => {
            let inside = scope.row_project_id.is_some()
                && fact
                    .fields
                    .get("project")
                    .is_some_and(|actual| value_matches(actual, expected));
            (!inside).then_some(ScopeExclusion::NamedProjects)
        }
    }
}

fn describe_exclusion(
    exclusion: ScopeExclusion,
    clause: &BTreeMap<String, Value>,
    fact: &Fact<'_>,
    scope: &ThreadScope<'_>,
) -> String {
    let row = match (scope.row_project_id, fact.fields.get("project")) {
        (None, _) => "a workspace event with no project".to_string(),
        (Some(_), Some(Value::String(key))) => format!("in project {key}"),
        (Some(id), _) => format!("in project {id}"),
    };
    match exclusion {
        ScopeExclusion::OwnProject => format!(
            "project: the clause names none, so the default scope applies (this thread's own project {} plus workspace events); the row is {row}",
            scope.home_project_key.unwrap_or("(unresolved)")
        ),
        ScopeExclusion::NamedProjects => format!(
            "project: the clause names {}, which replaces the own-project default; the row is {row}",
            clause.get("project").cloned().unwrap_or(Value::Null)
        ),
    }
}

pub fn explain_clause(
    clause: &BTreeMap<String, Value>,
    fact: &Fact<'_>,
    scope: Option<&ThreadScope<'_>>,
) -> Vec<String> {
    let exclusion =
        scope.and_then(|scope| Some((scope, scope_exclusion(clause.get("project"), fact, scope)?)));
    let scope_failure =
        exclusion.map(|(scope, exclusion)| describe_exclusion(exclusion, clause, fact, scope));
    let project_explained =
        exclusion.is_some_and(|(_, exclusion)| exclusion == ScopeExclusion::NamedProjects);
    let field_failures = clause
        .iter()
        .filter(|(key, _)| !(project_explained && key.as_str() == "project"))
        .filter_map(|(key, expected)| {
            let one = BTreeMap::from([(key.clone(), expected.clone())]);
            clause_matches(&one, fact)
                .then_some(())
                .map(|_| None)
                .unwrap_or_else(|| {
                    let actual = match key.as_str() {
                        "fact" => Value::String(fact.source.into()),
                        "presence" => Value::String(
                            match fact.presence {
                                Presence::Active => "active",
                                Presence::Away => "away",
                            }
                            .into(),
                        ),
                        key if key.ends_with("Prefix") => fact
                            .fields
                            .get(key.trim_end_matches("Prefix"))
                            .cloned()
                            .unwrap_or(Value::Null),
                        field => fact.fields.get(field).cloned().unwrap_or(Value::Null),
                    };
                    Some(match (&actual, expected) {
                        (_, Value::Object(operators)) => {
                            let wanted = describe_comparison(operators);
                            if actual.is_number() {
                                format!("{key} expected {wanted}, observed {actual}")
                            } else {
                                format!("{key} expected {wanted}, observed {actual} (not a number)")
                            }
                        }
                        (Value::Array(_), Value::Array(_)) if !key.ends_with("Prefix") => {
                            format!("{key}: list {actual} does not intersect {expected}")
                        }
                        (Value::Array(_), _) if !key.ends_with("Prefix") => {
                            format!("{key}: list {actual} does not contain {expected}")
                        }
                        _ => format!("{key} expected {expected}, observed {actual}"),
                    })
                })
        });
    scope_failure.into_iter().chain(field_failures).collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldVocabulary {
    Free,
    Enum(&'static [&'static str]),
    Labels,
    Projects,
}

const ISSUE_STATUSES: &[&str] = &[
    "backlog", "active", "waiting", "complete", "failed", "merged", "closed", "done",
];
const ISSUE_ATTENTIONS: &[&str] = &[
    "none",
    "needs_input",
    "needs_authorization",
    "needs_approval",
    "idle",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    Active,
    Away,
}

#[derive(Debug, Clone)]
pub struct Fact<'a> {
    pub source: &'a str,
    pub fields: &'a BTreeMap<String, Value>,
    pub presence: Presence,
}

pub use crate::orchestrator::wakes::MutedDelivery;
pub use cairn_core_base::storage::LogDedupe;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddressKind {
    Conversation,
    Target,
}

impl AddressKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Conversation => "conversation",
            Self::Target => "target",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldSpec {
    pub kind: FieldKind,
    pub address: Option<AddressKind>,
    pub stored: bool,
}

pub type EngagementSignal = for<'a> fn(
    &'a cairn_core_base::storage::LocalDb,
    &'a cairn_core_base::storage::FactRow,
    &'a str,
    i64,
    i64,
) -> std::pin::Pin<
    Box<dyn std::future::Future<Output = Result<bool, String>> + Send + 'a>,
>;

#[derive(Debug, Clone)]
pub struct SourceSpec {
    pub fields: HashMap<&'static str, FieldSpec>,
    pub dedupe: LogDedupe,
    pub max_stored_chars: Option<usize>,
    pub addressees: &'static [&'static str],
    pub actor_home: Option<&'static str>,
    pub engagement_signals: &'static [EngagementSignal],
    pub whole_lists: bool,
    pub muted: MutedDelivery,
    pub untrusted: Option<&'static [&'static str]>,
}

#[doc(hidden)]
pub const MAX_LABEL_CHARS: usize = 64;

pub fn label_summary(labels: &[&str], fields: &BTreeMap<String, Value>) -> Option<String> {
    let parts: Vec<String> = labels
        .iter()
        .filter_map(|label| {
            let value = match fields.get(*label)? {
                Value::String(text) => text.clone(),
                Value::Number(number) => number.to_string(),
                _ => return None,
            };
            Some((label.ends_with("Label"), value))
        })
        .map(|(composed, value)| {
            let mut label: String = value
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric()
                        || "._-/@#:".contains(c)
                        || (composed && (c == ' ' || c == '·'))
                    {
                        c
                    } else {
                        '_'
                    }
                })
                .take(MAX_LABEL_CHARS)
                .collect();
            if value.chars().count() > MAX_LABEL_CHARS {
                label.push('…');
            }
            label
        })
        .filter(|label| !label.is_empty())
        .collect();
    (!parts.is_empty()).then(|| parts.join(" "))
}

const GITHUB_COMMENT_MAX_CHARS: usize = 65_536;

impl SourceSpec {
    pub fn is_hydrated(&self, field: &str) -> bool {
        self.fields.get(field).is_some_and(|spec| !spec.stored)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FactSurface {
    Trigger,
    Gate,
}

#[derive(Debug, Clone)]
struct TriggerSource {
    order: usize,
    spec: SourceSpec,
}

#[derive(Debug, Clone)]
pub struct FactRegistry {
    triggers: HashMap<&'static str, TriggerSource>,
    gates: GateVocabulary,
}

const FILE_CHANGE_STATUSES: &[&str] = &["added", "modified", "deleted", "renamed"];
const CHANNEL_BINDING_KINDS: &[&str] = &["structural", "ambient", "none"];

fn vocabulary_for(source: &str, field: &str) -> FieldVocabulary {
    use crate::execution::gates::vocabulary::{GATE_PR_STATES, GATE_RESOLUTIONS, GATE_VERDICTS};
    match (source, field) {
        ("file_changed", "status") => FieldVocabulary::Enum(FILE_CHANGE_STATUSES),
        ("channel_message", "bindingKind") => FieldVocabulary::Enum(CHANNEL_BINDING_KINDS),
        (_, "status") => FieldVocabulary::Enum(ISSUE_STATUSES),
        (_, "attention") => FieldVocabulary::Enum(ISSUE_ATTENTIONS),
        (_, "label") => FieldVocabulary::Labels,
        (_, "project") => FieldVocabulary::Projects,
        (_, "resolution") => FieldVocabulary::Enum(GATE_RESOLUTIONS),
        (_, "state") => FieldVocabulary::Enum(GATE_PR_STATES),
        (_, "verdict") => FieldVocabulary::Enum(GATE_VERDICTS),
        _ => FieldVocabulary::Free,
    }
}

const STORED: bool = true;
const HYDRATED: bool = false;

fn fields(entries: &[(&'static str, FieldKind, bool)]) -> HashMap<&'static str, FieldSpec> {
    entries
        .iter()
        .map(|&(name, kind, stored)| {
            (
                name,
                FieldSpec {
                    kind,
                    address: None,
                    stored,
                },
            )
        })
        .collect()
}

const ADDRESS_FIELDS: &[(&str, &str, AddressKind)] = &[
    ("attention", "detailUri", AddressKind::Target),
    ("post_created", "owningThread", AddressKind::Target),
    ("channel_message", "target", AddressKind::Target),
    ("channel_message", "conversation", AddressKind::Conversation),
];

impl Default for FactRegistry {
    fn default() -> Self {
        use FieldKind::{List, Scalar};
        let attention = SourceSpec {
            dedupe: LogDedupe::Transition,
            max_stored_chars: None,
            addressees: &[],
            actor_home: None,
            engagement_signals: &[],
            whole_lists: false,
            muted: MutedDelivery::Drop,
            untrusted: None,
            fields: fields(&[
                ("project", Scalar, STORED),
                ("attention", Scalar, STORED),
                ("status", Scalar, STORED),
                ("label", List, STORED),
                ("detailUri", Scalar, STORED),
                ("text", Scalar, STORED),
            ]),
        };
        let github_comment = SourceSpec {
            dedupe: LogDedupe::Unique,
            max_stored_chars: Some(GITHUB_COMMENT_MAX_CHARS),
            addressees: &[],
            actor_home: None,
            engagement_signals: &[],
            whole_lists: false,
            muted: MutedDelivery::Drop,
            untrusted: Some(&["repository", "kind", "number", "author"]),
            fields: fields(&[
                ("project", Scalar, STORED),
                ("repository", Scalar, STORED),
                ("number", Scalar, STORED),
                ("kind", Scalar, STORED),
                ("author", Scalar, STORED),
                ("url", Scalar, STORED),
                ("title", Scalar, STORED),
                ("body", Scalar, HYDRATED),
                ("text", Scalar, STORED),
            ]),
        };
        let file_changed = SourceSpec {
            dedupe: LogDedupe::Unique,
            max_stored_chars: None,
            addressees: &[],
            actor_home: None,
            engagement_signals: &[],
            whole_lists: false,
            muted: MutedDelivery::Drop,
            untrusted: None,
            fields: fields(&[
                ("project", Scalar, STORED),
                ("path", Scalar, STORED),
                ("previousPath", Scalar, STORED),
                ("status", Scalar, STORED),
                ("node", Scalar, STORED),
                ("additions", Scalar, STORED),
                ("deletions", Scalar, STORED),
            ]),
        };
        let post_created = SourceSpec {
            dedupe: LogDedupe::Unique,
            max_stored_chars: None,
            addressees: &["mentions"],
            actor_home: Some("author"),
            engagement_signals: &[],
            whole_lists: true,
            muted: MutedDelivery::RideAlong,
            untrusted: None,
            fields: fields(&[
                ("project", Scalar, STORED),
                ("postUri", Scalar, STORED),
                ("author", Scalar, STORED),
                ("scope", Scalar, STORED),
                ("title", Scalar, STORED),
                ("mentions", List, STORED),
                ("addressed", Scalar, STORED),
                ("authorIssue", Scalar, STORED),
                ("owningThread", Scalar, STORED),
                ("hasOwningThread", Scalar, STORED),
                ("text", Scalar, HYDRATED),
            ]),
        };
        let post_commented = SourceSpec {
            dedupe: LogDedupe::Unique,
            max_stored_chars: None,
            addressees: &["postAuthor", "mentions"],
            actor_home: Some("author"),
            engagement_signals: &[],
            whole_lists: true,
            muted: MutedDelivery::RideAlong,
            untrusted: None,
            fields: fields(&[
                ("project", Scalar, STORED),
                ("postUri", Scalar, STORED),
                ("commentUri", Scalar, STORED),
                ("author", Scalar, STORED),
                ("postAuthor", Scalar, STORED),
                ("mentions", List, STORED),
            ]),
        };
        let ingress = SourceSpec {
            dedupe: LogDedupe::Unique,
            max_stored_chars: None,
            addressees: &[],
            actor_home: None,
            engagement_signals: &[],
            whole_lists: false,
            muted: MutedDelivery::Drop,
            untrusted: Some(&["endpoint", "type"]),
            fields: fields(&[
                ("endpoint", Scalar, STORED),
                ("type", Scalar, STORED),
                ("sender", Scalar, STORED),
                ("deliveryId", Scalar, STORED),
                ("body", Scalar, HYDRATED),
            ]),
        };
        let channel_message = SourceSpec {
            dedupe: LogDedupe::Unique,
            max_stored_chars: None,
            addressees: &[],
            actor_home: None,
            engagement_signals: &[crate::channels::agent_message::sent_to_originating_conversation],
            whole_lists: false,
            muted: MutedDelivery::Drop,
            untrusted: Some(&["conversationLabel", "senderLabel"]),
            fields: fields(&[
                ("project", Scalar, STORED),
                ("provider", Scalar, STORED),
                ("conversation", Scalar, STORED),
                ("conversationLabel", Scalar, STORED),
                ("sender", Scalar, STORED),
                ("senderLabel", Scalar, STORED),
                ("receivedAt", Scalar, STORED),
                ("bindingKind", Scalar, STORED),
                ("target", Scalar, STORED),
                ("addressed", Scalar, STORED),
                ("addressedBy", Scalar, STORED),
                ("replyOf", Scalar, STORED),
                ("text", Scalar, HYDRATED),
            ]),
        };
        let executor_update_unreturned = SourceSpec {
            dedupe: LogDedupe::Unique,
            max_stored_chars: None,
            addressees: &[],
            actor_home: None,
            engagement_signals: &[],
            whole_lists: false,
            muted: MutedDelivery::Drop,
            untrusted: None,
            fields: fields(&[
                ("executor", Scalar, STORED),
                ("executorId", Scalar, STORED),
                ("build", Scalar, STORED),
                ("directedAt", Scalar, STORED),
                ("lastSeen", Scalar, STORED),
                ("restart", Scalar, STORED),
                ("detailUri", Scalar, STORED),
            ]),
        };
        let project_notice = SourceSpec {
            dedupe: LogDedupe::Unique,
            max_stored_chars: None,
            addressees: &["audience"],
            actor_home: Some("author"),
            engagement_signals: &[],
            whole_lists: false,
            muted: MutedDelivery::RideAlong,
            untrusted: None,
            fields: fields(&[
                ("project", Scalar, STORED),
                ("audience", Scalar, STORED),
                ("kind", Scalar, STORED),
                ("author", Scalar, STORED),
                ("detailUri", Scalar, STORED),
                ("text", Scalar, STORED),
            ]),
        };
        let triggers = [
            ("attention", attention),
            ("github_comment", github_comment),
            ("file_changed", file_changed),
            ("post_created", post_created),
            ("post_commented", post_commented),
            ("ingress", ingress),
            ("channel_message", channel_message),
            (
                cairn_attention::message_render::PROJECT_NOTICE,
                project_notice,
            ),
            (
                cairn_fleet::unreturned::EXECUTOR_UPDATE_UNRETURNED,
                executor_update_unreturned,
            ),
        ]
        .into_iter()
        .enumerate()
        .map(|(order, (fact, mut spec))| {
            if let Some(problem) = source_fields_problem(fact, &spec) {
                panic!("{problem}");
            }
            for (source, field, address) in ADDRESS_FIELDS {
                if *source == fact {
                    if let Some(spec) = spec.fields.get_mut(field) {
                        spec.address = Some(*address);
                    }
                }
            }
            (fact, TriggerSource { order, spec })
        })
        .collect();
        Self {
            triggers,
            gates: GateVocabulary::default(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct FactSourceShape {
    pub fact: &'static str,
    pub fields: Vec<FactFieldShape>,
}

#[derive(Debug, Clone)]
pub struct FactFieldShape {
    pub name: &'static str,
    pub kind: FieldKind,
    pub vocabulary: FieldVocabulary,
    pub address: Option<AddressKind>,
}

impl FactRegistry {
    pub fn describe(&self) -> Vec<FactSourceShape> {
        self.describe_surface(FactSurface::Trigger)
    }

    pub fn with_gates(gates: GateVocabulary) -> Self {
        Self {
            gates,
            ..Self::default()
        }
    }

    pub fn register_gate(&mut self, fact: Arc<dyn GateFact>) {
        self.gates.register(fact);
    }

    pub fn gates(&self) -> &GateVocabulary {
        &self.gates
    }

    pub fn describe_surface(&self, surface: FactSurface) -> Vec<FactSourceShape> {
        let shape = |fact: &'static str, fields: Vec<(&'static str, FieldKind)>| {
            let mut fields: Vec<_> = fields
                .into_iter()
                .map(|(name, kind)| FactFieldShape {
                    name,
                    kind,
                    vocabulary: vocabulary_for(fact, name),
                    address: self.field_address(fact, name),
                })
                .collect();
            fields.sort_by_key(|field| field.name);
            FactSourceShape { fact, fields }
        };
        let mut sources: Vec<FactSourceShape> = match surface {
            FactSurface::Trigger => self
                .triggers
                .iter()
                .map(|(fact, source)| {
                    let fields = source
                        .spec
                        .fields
                        .iter()
                        .map(|(name, field)| (*name, field.kind))
                        .collect();
                    shape(fact, fields)
                })
                .collect(),
            FactSurface::Gate => self
                .gates
                .sources()
                .iter()
                .map(|source| shape(source.fact(), source.fields().to_vec()))
                .collect(),
        };
        sources.sort_by_key(|source| source.fact);
        sources
    }

    pub fn fact_names(&self, surface: FactSurface) -> Vec<&'static str> {
        match surface {
            FactSurface::Trigger => {
                let mut sources: Vec<(usize, &'static str)> = self
                    .triggers
                    .iter()
                    .map(|(fact, source)| (source.order, *fact))
                    .collect();
                sources.sort_by_key(|(order, _)| *order);
                sources.into_iter().map(|(_, fact)| fact).collect()
            }
            FactSurface::Gate => self.gates.fact_names(),
        }
    }

    pub fn source_has_field(&self, source: &str, field: &str) -> bool {
        if let Some(trigger) = self.triggers.get(source) {
            return trigger.spec.fields.contains_key(field);
        }
        self.gates
            .sources()
            .iter()
            .find(|gate| gate.fact() == source)
            .is_some_and(|gate| gate.fields().iter().any(|(name, _)| *name == field))
    }

    pub fn field_address(&self, source: &str, field: &str) -> Option<AddressKind> {
        self.triggers.get(source)?.spec.fields.get(field)?.address
    }

    pub fn source(&self, source: &str) -> Option<&SourceSpec> {
        self.triggers.get(source).map(|trigger| &trigger.spec)
    }

    pub fn source_names(&self) -> Vec<&'static str> {
        let mut names = self.fact_names(FactSurface::Trigger);
        names.sort_unstable();
        names
    }

    pub fn validate_clause(
        &self,
        source: &str,
        clause: &BTreeMap<String, Value>,
    ) -> Result<(), String> {
        let fields = &self
            .triggers
            .get(source)
            .ok_or_else(|| format!("unknown fact source '{source}'"))?
            .spec
            .fields;
        for (key, value) in clause {
            if key == "fact" || key == "presence" {
                continue;
            }
            if key.starts_with(ANSWERS_PREFIX) {
                return Err(format!(
                    "'{key}': answers.* is only known below a decision, so a trigger cannot test it"
                ));
            }
            let base = key.strip_suffix("Prefix").unwrap_or(key);
            if !fields.contains_key(base) {
                return Err(format!("unknown field '{key}' for fact '{source}'"));
            }
            if let Some(problem) = clause_value_problem(key, value) {
                return Err(problem);
            }
        }
        if let Some(value) = clause.get("presence") {
            if !matches!(value.as_str(), Some("active" | "away")) {
                return Err("presence must be active or away".into());
            }
        }
        Ok(())
    }
}

pub fn matches(clauses: &[BTreeMap<String, Value>], fact: &Fact<'_>) -> bool {
    clauses.iter().any(|clause| clause_matches(clause, fact))
}

fn clause_matches(clause: &BTreeMap<String, Value>, fact: &Fact<'_>) -> bool {
    clause.iter().all(|(key, expected)| match key.as_str() {
        "fact" => expected.as_str() == Some(fact.source),
        "presence" => {
            expected.as_str()
                == Some(match fact.presence {
                    Presence::Active => "active",
                    Presence::Away => "away",
                })
        }
        key if key.ends_with("Prefix") => {
            let field = key.trim_end_matches("Prefix");
            let spell = if HOME_FIELDS.contains(&field) {
                cairn_uri::home_spellings
            } else {
                cairn_uri::address_spellings
            };
            fact.fields
                .get(field)
                .and_then(Value::as_str)
                .zip(expected.as_str())
                .is_some_and(|(actual, prefix)| starts_with_address(actual, prefix, spell))
        }
        field => fact.fields.get(field).is_some_and(|actual| match expected {
            Value::Object(operators) => compares(actual, operators),
            expected if HOME_FIELDS.contains(&field) => {
                value_matches_by(actual, expected, cairn_uri::same_home)
            }
            expected => value_matches(actual, expected),
        }),
    })
}

pub const ANSWERS_PREFIX: &str = "answers.";

pub const EVENT_FIELD: &str = "event";

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn source_fields_problem_for_test(source: &str, spec: &SourceSpec) -> Option<String> {
    source_fields_problem(source, spec)
}

pub(crate) fn source_fields_problem(source: &str, spec: &SourceSpec) -> Option<String> {
    spec.fields.contains_key(EVENT_FIELD).then(|| {
        format!(
            "fact source '{source}' declares a field named '{EVENT_FIELD}', which dispatch reserves for the fact log row's URI"
        )
    })
}

pub const COMPARISON_OPERATORS: &[&str] = &["gt", "gte", "lt", "lte"];

pub fn clause_value_problem(key: &str, value: &Value) -> Option<String> {
    if value.as_array().is_some_and(Vec::is_empty) {
        let hint = if key == "mentions" {
            "; to match a post that names no one, use addressed: false"
        } else {
            ""
        };
        return Some(format!(
            "{key}: [] can never match (an empty list intersects nothing){hint}"
        ));
    }
    let Value::Object(operators) = value else {
        return None;
    };
    if key.ends_with("Prefix") {
        return Some(format!("'{key}' takes a string prefix, not a comparison"));
    }
    if operators.is_empty() {
        return Some(format!(
            "'{key}' compares with an empty object; use gt, gte, lt, or lte"
        ));
    }
    operators.iter().find_map(|(operator, operand)| {
        if !COMPARISON_OPERATORS.contains(&operator.as_str()) {
            Some(format!(
                "'{key}' uses the unknown comparison '{operator}'; expected gt, gte, lt, or lte"
            ))
        } else if !operand.is_number() {
            Some(format!(
                "'{key}' compares {operator} {operand}, which is not a number"
            ))
        } else {
            None
        }
    })
}

fn compares(actual: &Value, operators: &serde_json::Map<String, Value>) -> bool {
    let Some(actual) = actual.as_f64() else {
        return false;
    };
    !operators.is_empty()
        && operators.iter().all(|(operator, operand)| {
            let Some(operand) = operand.as_f64() else {
                return false;
            };
            match operator.as_str() {
                "gt" => actual > operand,
                "gte" => actual >= operand,
                "lt" => actual < operand,
                "lte" => actual <= operand,
                _ => false,
            }
        })
}

fn describe_comparison(operators: &serde_json::Map<String, Value>) -> String {
    operators
        .iter()
        .map(|(operator, operand)| {
            let symbol = match operator.as_str() {
                "gt" => ">",
                "gte" => "≥",
                "lt" => "<",
                "lte" => "≤",
                other => other,
            };
            format!("{symbol} {operand}")
        })
        .collect::<Vec<_>>()
        .join(" and ")
}

#[doc(hidden)]
pub fn value_matches(actual: &Value, expected: &Value) -> bool {
    value_matches_by(actual, expected, cairn_uri::same_address)
}

// WHY: these fields hold only an agent's home, so a definition naming a thread by its
// flat address still means that thread after a project noun claims the address.
const HOME_FIELDS: &[&str] = &["author", "postAuthor", "owningThread"];

fn value_matches_by(actual: &Value, expected: &Value, same: fn(&str, &str) -> bool) -> bool {
    let equal = |actual: &Value, expected: &Value| match (actual, expected) {
        (Value::String(actual), Value::String(expected)) => same(actual, expected),
        _ => actual == expected,
    };
    match (actual, expected) {
        (Value::Array(actual), Value::Array(expected)) => expected
            .iter()
            .any(|value| actual.iter().any(|actual| equal(actual, value))),
        (Value::Array(actual), expected) => actual.iter().any(|actual| equal(actual, expected)),
        (actual, Value::Array(expected)) => expected.iter().any(|expected| equal(actual, expected)),
        (actual, expected) => equal(actual, expected),
    }
}

// WHY: a prefix may stop inside a thread's name, so it has no canonical form of its own.
// Ending at `/t`, it begins a name rather than naming every thread.
fn starts_with_address(actual: &str, prefix: &str, spell: fn(&str) -> [String; 2]) -> bool {
    let [canonical, flat] = spell(actual);
    if canonical == flat {
        return actual.starts_with(prefix) || canonical.starts_with(prefix);
    }
    let ends_at_marker = prefix
        .strip_prefix("cairn://p/")
        .and_then(|rest| rest.split_once('/'))
        .is_some_and(|(_, path)| path == "t");
    flat.starts_with(prefix) || (!ends_at_marker && canonical.starts_with(prefix))
}
