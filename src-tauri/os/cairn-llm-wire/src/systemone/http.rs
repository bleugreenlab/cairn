//! The System One request body and its one POST.

use std::collections::BTreeMap;
use std::ops::Add;
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};

use super::wire::{SystemOneAnswer, SystemOneResponse, SystemOneUsage};
use crate::decisions::http::{post_whole, DecisionsEndpoint, WholeReply};
use crate::decisions::wire::WireQuestion;
use crate::{upstream_error_detail, CompletionError};

/// How many refused questions one call asks around before it gives up, so a
/// model that refuses everything fails loudly instead of costing a round trip
/// per question.
const MAX_REFUSALS: usize = 3;

/// Build a System One request body. `state` is what every question is asked
/// about: a string, or a JSON object or array of related context.
///
/// Each question's name becomes its key. A predicate is a `noul`. A choice's
/// options become `criteria` keyed by value, each with its description or
/// `null`. A score's levels become an ordered `criteria` list, lowest first;
/// System One shows the model only that list, so a level with a description
/// is sent as `label: description` and one without as its label.
///
/// `options` carries what only some servers take; its default adds nothing,
/// so the body is exactly the two reference pages' request.
pub fn build_body(
    model: &str,
    state: Value,
    questions: &[WireQuestion],
    options: &SystemOneOptions,
) -> Value {
    let questions: Map<String, Value> = questions
        .iter()
        .map(|asked| {
            let (name, mut value) = question(asked);
            if let (Some(adapter), Some(fields)) =
                (options.question_adapters.get(&name), value.as_object_mut())
            {
                fields.insert("adapter".into(), Value::String(adapter.clone()));
            }
            (name, value)
        })
        .collect();
    let mut body = json!({
        "model": model,
        "state": state,
        "questions": questions,
    });
    if !options.images.is_empty() {
        body["images"] = json!(options.images);
    }
    if let Some(adapter) = &options.adapter {
        body["adapter"] = Value::String(adapter.clone());
    }
    body
}

/// What a System One request carries beyond its state and questions, each
/// sent only when set. Only a server whose offer declares the matching
/// capability takes them (oMLX's System One).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SystemOneOptions {
    /// Images every question sees, as `data:image/...;base64,` URIs, in the
    /// order the model is shown them.
    pub images: Vec<String>,
    /// The post-context adapter every question is answered under.
    pub adapter: Option<String>,
    /// Per-question adapters, by question name, overriding `adapter`.
    pub question_adapters: BTreeMap<String, String>,
}

/// A state made of cached segments, built with
/// [`super::segments::post_segment`], followed by `text`. The ids are
/// valid only under the frame they were built with; this state names no
/// frame, so it and its segments use the server's default.
pub fn segment_state(ids: &[String], text: &str) -> Value {
    json!({ "segments": ids, "text": text })
}

fn question(question: &WireQuestion) -> (String, Value) {
    match question {
        WireQuestion::Predicate { name, instructions } => (
            name.clone(),
            json!({ "type": "noul", "instructions": instructions }),
        ),
        WireQuestion::Choice {
            name,
            instructions,
            choices,
        } => {
            let criteria: Map<String, Value> = choices
                .iter()
                .map(|choice| {
                    (
                        choice.value.clone(),
                        choice
                            .description
                            .clone()
                            .map_or(Value::Null, Value::String),
                    )
                })
                .collect();
            (
                name.clone(),
                json!({ "type": "choice", "instructions": instructions, "criteria": criteria }),
            )
        }
        WireQuestion::Score {
            name,
            instructions,
            levels,
        } => {
            let criteria: Vec<String> = levels
                .iter()
                .map(|level| match &level.description {
                    Some(description) => format!("{}: {description}", level.label),
                    None => level.label.clone(),
                })
                .collect();
            (
                name.clone(),
                json!({ "type": "score", "instructions": instructions, "criteria": criteria }),
            )
        }
    }
}

/// Post one System One request and read its reply.
///
/// A gateway may fail the whole request because its model refused one
/// question in it (the module's `# Refusals`). That question is then dropped
/// and the rest asked again, and the reply carries a
/// [`SystemOneAnswer::Refused`] under the dropped name, so it still answers
/// every question asked. More than [`MAX_REFUSALS`] refusals fail the call.
/// Usage is summed over every POST made.
///
/// `timeout` bounds the whole call, its retries included: each POST gets
/// only what is left of it, and none starts once it is spent, so a caller
/// that stops waiting is not followed by more requests.
pub fn post_systemone(
    endpoint: &DecisionsEndpoint,
    mut body: Value,
    timeout: Duration,
) -> Result<SystemOneResponse, CompletionError> {
    let deadline = Instant::now() + timeout;
    let mut refused: Vec<(String, String)> = Vec::new();
    let mut usage = None;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(CompletionError::Timeout);
        }
        let reply = post_whole(endpoint, &body, left)?;
        if let Some(exceeded) = context_exceeded(endpoint, &reply) {
            return Err(exceeded);
        }
        if let Some(missing) = segments_missing(&reply, &body) {
            return Err(CompletionError::SegmentsMissing {
                missing,
                usage: add_usage(usage, error_usage(&reply.text)),
            });
        }
        let Some((name, reason)) = refused_question(&reply, &body) else {
            let mut response = read(&reply.into_body(endpoint)?)?;
            response.usage = add_usage(usage, response.usage.take());
            for (name, reason) in refused {
                response
                    .answers
                    .insert(name, SystemOneAnswer::Refused { reason });
            }
            return Ok(response);
        };
        if refused.is_empty() {
            // Whether this body carries partial answers or `error.metadata`
            // is not yet known; one logged occurrence answers it.
            log::warn!(
                "{} refused System One question \"{name}\"; asking the rest again. Its HTTP {} body: {}",
                endpoint.provider_name,
                reply.status.as_u16(),
                reply.text
            );
        }
        usage = add_usage(usage, error_usage(&reply.text));
        let remaining = body
            .get_mut("questions")
            .and_then(Value::as_object_mut)
            .map_or(0, |questions| {
                questions.remove(&name);
                questions.len()
            });
        refused.push((name, reason));
        if refused.len() > MAX_REFUSALS {
            let names: Vec<String> = refused
                .iter()
                .map(|(name, _)| format!("\"{name}\""))
                .collect();
            return Err(CompletionError::Upstream(format!(
                "{} refused {} questions in one decision, more than the {MAX_REFUSALS} a call asks around: {}",
                endpoint.provider_name,
                refused.len(),
                names.join(", ")
            )));
        }
        if remaining == 0 {
            return Ok(SystemOneResponse {
                model: None,
                answers: refused
                    .into_iter()
                    .map(|(name, reason)| (name, SystemOneAnswer::Refused { reason }))
                    .collect(),
                usage,
            });
        }
    }
}

/// The error code TypeSafe documents for a request longer than the model's
/// context (<https://docs.typesafe.ai/api/errors>), on an HTTP 400.
const CONTEXT_EXCEEDED_CODE: &str = "max_tokens_exceeded";

/// A failed POST that refused the request as longer than the model's
/// context, as the typed error, carrying the provider's sentence and the
/// endpoint's own statement of its limits.
fn context_exceeded(endpoint: &DecisionsEndpoint, reply: &WholeReply) -> Option<CompletionError> {
    if reply.status != reqwest::StatusCode::BAD_REQUEST
        || !reply.text.contains(CONTEXT_EXCEEDED_CODE)
    {
        return None;
    }
    let mut sentence = format!(
        "{} refused the decision as longer than the model's context ({})",
        endpoint.provider_name,
        upstream_error_detail(&reply.text)
    );
    if let Some(limits) = &endpoint.context_limits {
        sentence.push_str(". ");
        sentence.push_str(limits);
    }
    Some(CompletionError::ContextExceeded(sentence))
}

/// A 409 to a request whose state is made of segments: the server evicted
/// some of them. oMLX answers it in two shapes, a top-level
/// `{"missing": [ids]}` when its pre-check finds them gone, and its OpenAI
/// error envelope when one is evicted while the call runs; both are read,
/// and a body naming none means every segment in the request. A 409 to any
/// other request is the provider's own error. Answers the evicted ids.
fn segments_missing(reply: &WholeReply, body: &Value) -> Option<Vec<String>> {
    if reply.status != reqwest::StatusCode::CONFLICT || body.pointer("/state/segments").is_none() {
        return None;
    }
    Some(
        serde_json::from_str::<Value>(&reply.text)
            .ok()
            .and_then(|parsed| missing_ids(&parsed))
            .unwrap_or_default(),
    )
}

fn missing_ids(parsed: &Value) -> Option<Vec<String>> {
    let ids = |value: &Value| -> Option<Vec<String>> {
        value
            .get("missing")?
            .as_array()?
            .iter()
            .map(|id| id.as_str().map(str::to_string))
            .collect()
    };
    if let Some(found) = ids(parsed) {
        return Some(found);
    }
    if let Some(found) = parsed.get("detail").and_then(ids) {
        return Some(found);
    }
    let error = parsed.get("error")?;
    if let Some(found) = ids(error) {
        return Some(found);
    }
    match error.get("message")? {
        Value::String(text) => {
            // The envelope may carry the detail as a JSON string, or as a
            // Python dict's repr with single quotes.
            let parsed = serde_json::from_str::<Value>(text)
                .or_else(|_| serde_json::from_str::<Value>(&text.replace('\'', "\"")))
                .ok()?;
            ids(&parsed)
        }
        message => ids(message),
    }
}

/// The question a failed POST says its model refused, with the gateway's
/// sentence saying so, when that question was asked in `body`. The sentence
/// is matched from `refused to answer question "<name>"` on, since each
/// upstream puts its own name in front.
fn refused_question(reply: &WholeReply, body: &Value) -> Option<(String, String)> {
    if reply.status.is_success() {
        return None;
    }
    let sentence = upstream_error_detail(&reply.text);
    let (_, rest) = sentence.split_once("refused to answer question \"")?;
    let (name, _) = rest.split_once('"')?;
    body.get("questions")?
        .as_object()?
        .contains_key(name)
        .then(|| (name.to_string(), sentence.clone()))
}

/// A failure body's own `usage`, if it reports one.
fn error_usage(text: &str) -> Option<SystemOneUsage> {
    let usage = serde_json::from_str::<Value>(text)
        .ok()?
        .get("usage")?
        .clone();
    serde_json::from_value(usage).ok()
}

fn add_usage(a: Option<SystemOneUsage>, b: Option<SystemOneUsage>) -> Option<SystemOneUsage> {
    fn sum<T: Add<Output = T>>(a: Option<T>, b: Option<T>) -> Option<T> {
        match (a, b) {
            (Some(a), Some(b)) => Some(a + b),
            (a, b) => a.or(b),
        }
    }
    match (a, b) {
        (Some(a), Some(b)) => Some(SystemOneUsage {
            input_tokens: sum(a.input_tokens, b.input_tokens),
            cached_tokens: sum(a.cached_tokens, b.cached_tokens),
            output_tokens: sum(a.output_tokens, b.output_tokens),
            cost: sum(a.cost, b.cost),
        }),
        (a, b) => a.or(b),
    }
}

/// Decode a System One reply body. Only an unreadable envelope is an error;
/// an answer of a shape Cairn does not recognise is kept as it came
/// ([`super::wire::SystemOneAnswer::Unrecognised`]).
pub fn read(text: &str) -> Result<SystemOneResponse, CompletionError> {
    serde_json::from_str(text).map_err(|error| {
        CompletionError::InvalidResponse(format!("unreadable System One reply: {error}: {text}"))
    })
}
