use std::collections::BTreeMap;

use cairn_uri::{parse_uri, CairnResource};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::{RouteDefinition, RouteNodeConfig, ANSWERS_PREFIX};
use crate::models::decision::{
    question_problems, Abstention, Decision, DecisionAnswer, DecisionFailure, DecisionNode,
    DecisionOption, DecisionQuestion, OptionSource, QuestionKind,
};
use crate::orchestrator::{DecisionDiagnostic, NamedDecision, Orchestrator};

pub const OUTCOMES: &[&str] = &[
    "admitted",
    "below_threshold",
    "refused",
    "unanswerable",
    "failed",
];

pub const MEASURED_BY: &[&str] = &["native", "logprobs"];

const REVISION_CHARS: usize = 12;

#[derive(Debug, Clone, PartialEq)]
pub enum AnswerValues {
    Number,
    Bool,
    Closed(Vec<String>),
    Any,
}

#[derive(Debug, Clone, PartialEq)]
pub struct AnswerField {
    pub key: String,
    pub values: AnswerValues,
    pub list: bool,
    pub address: bool,
}

pub fn split_answer_key(key: &str) -> Option<(&str, &str)> {
    key.strip_prefix(ANSWERS_PREFIX)?
        .split_once('.')
        .filter(|(question, rest)| !question.is_empty() && !rest.is_empty())
}

#[doc(hidden)]
pub fn is_message_target(value: &str) -> bool {
    parse_uri(value).is_some_and(|resource| {
        matches!(
            resource,
            CairnResource::Project { .. } | CairnResource::Issue { .. }
        ) || cairn_uri::thread_root(&resource).is_some()
    })
}

fn choice_options(question: &DecisionQuestion) -> Option<&[DecisionOption]> {
    match &question.kind {
        QuestionKind::Choice { options, .. } => Some(options),
        _ => None,
    }
}

pub fn answer_vocabulary(question: &DecisionQuestion) -> Vec<AnswerField> {
    let key = |rest: &str| format!("{ANSWERS_PREFIX}{}.{rest}", question.name);
    let closed =
        |values: &[&str]| AnswerValues::Closed(values.iter().map(|v| v.to_string()).collect());
    let sourced = question.option_source().is_some();
    let answers = if sourced {
        AnswerValues::Any
    } else {
        closed(&question.answer_values())
    };
    let options = choice_options(question);
    let picks_are_addresses = options.is_some_and(|options| {
        !options.is_empty()
            && options
                .iter()
                .all(|option| is_message_target(&option.value))
    });
    let field = |rest: &str, values: AnswerValues, list: bool, address: bool| AnswerField {
        key: key(rest),
        values,
        list,
        address,
    };
    let mut fields = vec![
        field("outcome", closed(OUTCOMES), false, false),
        field("refused", AnswerValues::Bool, false, false),
        field("pick", answers.clone(), false, picks_are_addresses),
        field("picks", answers.clone(), true, picks_are_addresses),
        field("reason", AnswerValues::Any, false, false),
        field("citation", AnswerValues::Any, false, false),
        field("citations", AnswerValues::Any, true, false),
    ];
    if options.is_some_and(|options| sourced || options.iter().any(|o| o.address.is_some())) {
        fields.push(field("address", AnswerValues::Any, false, true));
        fields.push(field("addresses", AnswerValues::Any, true, true));
    }
    fields.push(field("confidence", AnswerValues::Number, false, false));
    fields.push(field("measuredBy", closed(MEASURED_BY), false, false));
    if sourced {
        fields.push(field("probability.*", AnswerValues::Number, false, false));
    } else {
        for value in question.answer_values() {
            fields.push(field(
                &format!("probability.{value}"),
                AnswerValues::Number,
                false,
                false,
            ));
        }
    }
    if matches!(question.kind, QuestionKind::Score { .. }) {
        fields.push(field("score", AnswerValues::Number, false, false));
    }
    fields
}

pub fn answer_field(question: &DecisionQuestion, rest: &str) -> Result<AnswerField, String> {
    let vocabulary = answer_vocabulary(question);
    let prefix = format!("{ANSWERS_PREFIX}{}.", question.name);
    if let Some(field) = vocabulary
        .iter()
        .find(|field| field.key.strip_prefix(&prefix) == Some(rest))
    {
        return Ok(field.clone());
    }
    if let Some(value) = rest.strip_prefix("probability.") {
        if question.option_source().is_some() && !value.is_empty() {
            return Ok(AnswerField {
                key: format!("{ANSWERS_PREFIX}{}.{rest}", question.name),
                values: AnswerValues::Number,
                list: false,
                address: false,
            });
        }
        return Err(format!(
            "question '{}' has no answer '{value}'; it answers {}",
            question.name,
            question.answer_values().join(", ")
        ));
    }
    let known: Vec<&str> = vocabulary
        .iter()
        .filter_map(|field| field.key.strip_prefix(&prefix))
        .collect();
    Err(format!(
        "question '{}' has no answer field '{rest}'; it has {}",
        question.name,
        known.join(", ")
    ))
}

pub fn check_clause_value(field: &AnswerField, value: &Value) -> Result<(), String> {
    let key = &field.key;
    if let Value::Object(_) = value {
        return match field.values {
            AnswerValues::Number => Ok(()),
            _ => Err(format!(
                "'{key}' is not a number, so it cannot be compared with gt, gte, lt, or lte"
            )),
        };
    }
    let items: Vec<&Value> = match value {
        Value::Array(items) => items.iter().collect(),
        value => vec![value],
    };
    for item in items {
        match &field.values {
            AnswerValues::Number if !item.is_number() => {
                return Err(format!("'{key}' is a number, not {item}"))
            }
            AnswerValues::Bool if !item.is_boolean() => {
                return Err(format!("'{key}' is true or false, not {item}"))
            }
            AnswerValues::Closed(values)
                if !item
                    .as_str()
                    .is_some_and(|item| values.iter().any(|v| v == item)) =>
            {
                return Err(format!(
                    "'{key}' is one of {}, not {item}",
                    values.join(", ")
                ))
            }
            AnswerValues::Any if !item.is_string() => {
                return Err(format!("'{key}' is a string, not {item}"))
            }
            _ => {}
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QuestionOutcome {
    pub name: String,
    pub outcome: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pick: Option<String>,
    pub picks: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub citation: Option<String>,
    pub citations: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub addresses: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confidence: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub measured_by: Option<&'static str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub probabilities: Vec<(String, f64)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub score: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

impl QuestionOutcome {
    fn empty(name: &str, outcome: &'static str, reason: Option<String>) -> Self {
        Self {
            name: name.to_string(),
            outcome,
            pick: None,
            picks: Vec::new(),
            citation: None,
            citations: Vec::new(),
            address: None,
            addresses: Vec::new(),
            confidence: None,
            measured_by: None,
            probabilities: Vec::new(),
            score: None,
            reason,
        }
    }
}

#[doc(hidden)]
pub fn outcomes(
    asked: &DecisionNode,
    result: &Result<Decision, DecisionFailure>,
) -> Vec<QuestionOutcome> {
    asked
        .questions
        .iter()
        .map(|question| match result {
            Err(DecisionFailure::Unanswerable(why)) => {
                QuestionOutcome::empty(&question.name, "unanswerable", Some(why.clone()))
            }
            Err(DecisionFailure::NotReady(why) | DecisionFailure::Failed(why)) => {
                QuestionOutcome::empty(&question.name, "failed", Some(why.clone()))
            }
            Ok(decision) => match decision.answer(&question.name) {
                None => QuestionOutcome::empty(
                    &question.name,
                    "failed",
                    Some(format!(
                        "the reply carried no answer for '{}'",
                        question.name
                    )),
                ),
                Some(answer) => question_outcome(asked, question, answer),
            },
        })
        .collect()
}

fn citation_for(
    question: &DecisionQuestion,
    pick: &str,
    measured_by: &str,
    probabilities: &[(String, f64)],
) -> String {
    let mut components = Vec::new();
    if let Some((_, probability)) = probabilities.iter().find(|(value, _)| value == pick) {
        components.push(cairn_core_base::text_template::format_number(*probability));
    }
    components.push(measured_by.to_owned());
    if let Some(revision) = choice_options(question)
        .and_then(|options| options.iter().find(|option| option.value == pick))
        .and_then(|option| option.revision.as_deref())
    {
        components.push(format!("rev {revision}"));
    }
    format!("{pick} ({})", components.join(", "))
}

fn question_outcome(
    asked: &DecisionNode,
    question: &DecisionQuestion,
    answer: &DecisionAnswer,
) -> QuestionOutcome {
    let method = answer.measured_by().as_str();
    let measured_by = Some(method);
    if let DecisionAnswer::Refusal { reason, .. } = answer {
        return QuestionOutcome {
            measured_by,
            ..QuestionOutcome::empty(
                &question.name,
                "refused",
                Some(reason.clone().unwrap_or_else(|| {
                    Abstention::Refused {
                        question: question.name.clone(),
                        reason: None,
                    }
                    .to_string()
                })),
            )
        };
    }
    let address_of = |value: &str| {
        choice_options(question)?
            .iter()
            .find(|option| option.value == value)?
            .address
            .clone()
    };
    let probabilities: Vec<(String, f64)> = match answer {
        DecisionAnswer::Choice { probabilities, .. }
        | DecisionAnswer::Score { probabilities, .. } => probabilities
            .iter()
            .map(|option| (option.value.clone(), option.probability))
            .collect(),
        DecisionAnswer::Predicate {
            probability_yes, ..
        } => vec![
            ("yes".to_string(), *probability_yes),
            ("no".to_string(), 1.0 - probability_yes),
        ],
        DecisionAnswer::Refusal { .. } => Vec::new(),
    };
    let pick = answer.pick().map(str::to_string);
    let declared = question.answer_values();
    let (outcome, picks, reason) =
        match asked
            .thresholds
            .admit_top(answer, &declared, question.top_k())
        {
            Ok(picks) => (
                "admitted",
                picks.into_iter().map(str::to_string).collect(),
                None,
            ),
            Err(abstention @ Abstention::BelowThreshold { .. }) => {
                ("below_threshold", Vec::new(), Some(abstention.to_string()))
            }
            Err(abstention @ Abstention::Refused { .. }) => {
                ("refused", Vec::new(), Some(abstention.to_string()))
            }
        };
    let addresses = picks
        .iter()
        .filter_map(|value: &String| address_of(value))
        .collect();
    let citation = pick
        .as_deref()
        .map(|value| citation_for(question, value, method, &probabilities));
    let citations = picks
        .iter()
        .map(|value| citation_for(question, value, method, &probabilities))
        .collect();
    QuestionOutcome {
        name: question.name.clone(),
        outcome,
        citation,
        citations,
        address: pick.as_deref().and_then(address_of),
        pick,
        picks,
        addresses,
        confidence: answer.confidence(),
        measured_by,
        probabilities,
        score: match answer {
            DecisionAnswer::Score { score, .. } => Some(*score),
            _ => None,
        },
        reason,
    }
}

pub fn answer_fields(outcomes: &[QuestionOutcome]) -> BTreeMap<String, Value> {
    let mut fields = BTreeMap::new();
    for outcome in outcomes {
        let key = |rest: &str| format!("{ANSWERS_PREFIX}{}.{rest}", outcome.name);
        fields.insert(key("outcome"), json!(outcome.outcome));
        fields.insert(key("refused"), json!(outcome.outcome == "refused"));
        fields.insert(key("picks"), json!(outcome.picks));
        fields.insert(key("citations"), json!(outcome.citations));
        if let Some(citation) = &outcome.citation {
            fields.insert(key("citation"), json!(citation));
        }
        if let Some(reason) = &outcome.reason {
            fields.insert(key("reason"), json!(reason));
        }
        if let Some(pick) = &outcome.pick {
            fields.insert(key("pick"), json!(pick));
        }
        if let Some(address) = &outcome.address {
            fields.insert(key("address"), json!(address));
        }
        fields.insert(key("addresses"), json!(outcome.addresses));
        if let Some(confidence) = outcome.confidence {
            fields.insert(key("confidence"), json!(confidence));
        }
        if let Some(measured_by) = outcome.measured_by {
            fields.insert(key("measuredBy"), json!(measured_by));
        }
        for (value, probability) in &outcome.probabilities {
            fields.insert(key(&format!("probability.{value}")), json!(probability));
        }
        if let Some(score) = outcome.score {
            fields.insert(key("score"), json!(score));
        }
    }
    fields
}

pub fn summary(outcomes: &[QuestionOutcome]) -> Value {
    Value::Object(
        outcomes
            .iter()
            .map(|outcome| {
                (
                    outcome.name.clone(),
                    serde_json::to_value(outcome).unwrap_or(Value::Null),
                )
            })
            .collect(),
    )
}

pub fn revision(text: &str) -> String {
    let digest = Sha256::digest(text.as_bytes());
    digest
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>()[..REVISION_CHARS]
        .to_string()
}

pub enum UnroutableThread {
    Closed,
    NoJurisdiction,
}

impl UnroutableThread {
    pub fn refusal(&self, uri: &str) -> String {
        match self {
            Self::Closed => format!(
                "{uri} is closed, so it cannot own a routed message; reopen it or name an active thread."
            ),
            Self::NoJurisdiction => format!(
                "{uri} is active but has no jurisdiction, so the router can never choose it and a reroute to it cannot be learned. Its session can set one with write {{target:\"{uri}\", mode:\"patch\", payload:{{jurisdiction:\"...\"}}}}; until then answer not_mine, or message {uri} directly."
            ),
        }
    }
}

pub fn unroutable_reason(thread: &crate::models::Thread) -> Option<UnroutableThread> {
    if thread.status != crate::models::ThreadStatus::Active {
        Some(UnroutableThread::Closed)
    } else if !thread
        .jurisdiction
        .as_deref()
        .is_some_and(|charter| !charter.trim().is_empty())
    {
        Some(UnroutableThread::NoJurisdiction)
    } else {
        None
    }
}

pub fn chartered_options(
    project_key: &str,
    threads: &[crate::models::Thread],
) -> Vec<DecisionOption> {
    let mut options: Vec<DecisionOption> = threads
        .iter()
        .filter(|thread| unroutable_reason(thread).is_none())
        .filter_map(|thread| {
            let charter = thread.jurisdiction.as_deref()?.trim();
            Some(DecisionOption {
                value: thread.name.clone(),
                description: Some(charter.to_string()),
                address: Some(cairn_uri::build_thread_uri(
                    project_key,
                    &cairn_core_base::threads::queries::home_of(thread),
                )),
                revision: Some(revision(charter)),
            })
        })
        .collect();
    options.sort_by(|a, b| a.value.cmp(&b.value));
    options
}

pub(crate) async fn resolve_sources(
    orch: &Orchestrator,
    project_id: Option<&str>,
    authored: &DecisionNode,
) -> Result<DecisionNode, DecisionFailure> {
    let mut asked = authored.clone();
    let mut chartered: Option<Vec<DecisionOption>> = None;
    for question in &mut asked.questions {
        let QuestionKind::Choice {
            options, source, ..
        } = &mut question.kind
        else {
            continue;
        };
        let Some(OptionSource::CharteredThreads) = *source else {
            continue;
        };
        let resolved = match &chartered {
            Some(resolved) => resolved.clone(),
            None => {
                let resolved = chartered_threads(orch, project_id, &question.name).await?;
                chartered = Some(resolved.clone());
                resolved
            }
        };
        if resolved.is_empty() {
            return Err(DecisionFailure::Unanswerable(format!(
                "choice question '{}' draws its options from chartered_threads, and the project has no active thread with a jurisdiction",
                question.name
            )));
        }
        *options = resolved;
        *source = None;
    }
    Ok(asked)
}

async fn chartered_threads(
    orch: &Orchestrator,
    project_id: Option<&str>,
    question: &str,
) -> Result<Vec<DecisionOption>, DecisionFailure> {
    let Some(project_id) = project_id else {
        return Err(DecisionFailure::Unanswerable(format!(
            "choice question '{question}' draws its options from chartered_threads, and this fact belongs to no project"
        )));
    };
    let key = orch
        .db
        .local
        .query_opt_text("SELECT key FROM projects WHERE id = ?1", (project_id.to_string(),))
        .await
        .map_err(|error| DecisionFailure::Failed(format!("reading the project failed: {error}")))?
        .ok_or_else(|| {
            DecisionFailure::Unanswerable(format!(
                "choice question '{question}' draws its options from chartered_threads, and project {project_id} was not found"
            ))
        })?;
    let db = orch.db.for_project(&key).await;
    let threads = cairn_core_base::threads::queries::list(&db, project_id)
        .await
        .map_err(|error| DecisionFailure::Failed(format!("listing the threads failed: {error}")))?;
    Ok(chartered_options(&key, &threads))
}

async fn measured_decisions(
    orch: &Orchestrator,
    definition: &RouteDefinition,
    project_id: Option<&str>,
) -> (Vec<(String, String, DecisionNode)>, Vec<DecisionDiagnostic>) {
    let mut measured = Vec::new();
    let mut notes = Vec::new();
    for node in &definition.nodes {
        let RouteNodeConfig::Decision { decision, .. } = &node.config else {
            continue;
        };
        let name = if node.name.is_empty() {
            node.id.clone()
        } else {
            node.name.clone()
        };
        let sourced = decision
            .questions
            .iter()
            .any(|question| question.option_source().is_some());
        let asked = match (sourced, project_id) {
            (false, _) => decision.clone(),
            (true, Some(_)) => match resolve_sources(orch, project_id, decision).await {
                Ok(resolved) => resolved,
                Err(failure) => {
                    notes.push(DecisionDiagnostic {
                        node_id: node.id.clone(),
                        node_name: name.clone(),
                        blocking: false,
                        message: format!("Decision node '{name}' can't be measured yet: {failure}"),
                    });
                    with_stand_in_options(decision)
                }
            },
            (true, None) => with_stand_in_options(decision),
        };
        measured.push((node.id.clone(), name, asked));
    }
    (measured, notes)
}

#[doc(hidden)]
pub fn with_stand_in_options(decision: &DecisionNode) -> DecisionNode {
    let mut asked = decision.clone();
    for question in &mut asked.questions {
        let picks = question.top_k().max(2);
        let QuestionKind::Choice {
            options, source, ..
        } = &mut question.kind
        else {
            continue;
        };
        if source.take().is_none() {
            continue;
        }
        *options = (1..=picks)
            .map(|n| DecisionOption {
                value: format!("option-{n}"),
                description: None,
                address: None,
                revision: None,
            })
            .collect();
    }
    asked
}

fn named(measured: &[(String, String, DecisionNode)]) -> Vec<NamedDecision<'_>> {
    measured
        .iter()
        .map(|(id, name, decision)| NamedDecision { id, name, decision })
        .collect()
}

pub async fn route_decision_diagnostics(
    orch: &Orchestrator,
    definition: &RouteDefinition,
    project_id: Option<&str>,
) -> Vec<DecisionDiagnostic> {
    let (measured, mut notes) = measured_decisions(orch, definition, project_id).await;
    notes.extend(orch.diagnose_decisions(&named(&measured), project_id, "Saving the route"));
    notes
}

pub async fn refuse_unanswerable_decisions(
    orch: &Orchestrator,
    definition: &RouteDefinition,
    project_id: Option<&str>,
) -> Result<(), String> {
    let (measured, _) = measured_decisions(orch, definition, project_id).await;
    if measured.is_empty() {
        return Ok(());
    }
    let (orch, project_id) = (orch.clone(), project_id.map(str::to_owned));
    let problems = tokio::task::spawn_blocking(move || {
        orch.named_decision_problems(&named(&measured), project_id.as_deref())
    })
    .await
    .map_err(|error| format!("checking the route's decisions failed: {error}"))?;
    match problems.as_slice() {
        [] => Ok(()),
        problems => Err(problems.join("\n")),
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct DecisionRun {
    pub asked: DecisionNode,
    pub result: Result<Decision, DecisionFailure>,
}

pub(crate) async fn run(
    orch: &Orchestrator,
    project_id: Option<&str>,
    authored: &DecisionNode,
    input: String,
) -> DecisionRun {
    let asked = match resolve_sources(orch, project_id, authored).await {
        Ok(asked) => asked,
        Err(failure) => {
            return DecisionRun {
                asked: authored.clone(),
                result: Err(failure),
            }
        }
    };
    let problems = question_problems(&asked.questions);
    if !problems.is_empty() {
        return DecisionRun {
            asked,
            result: Err(DecisionFailure::Unanswerable(format!(
                "These questions can't be asked: {}.",
                problems.join("; ")
            ))),
        };
    }
    let result = orch.decide(project_id, &asked, input).await;
    DecisionRun { asked, result }
}
