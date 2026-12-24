use std::collections::BTreeMap;
use std::ops::Add;
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};

use super::wire::{SystemOneAnswer, SystemOneResponse, SystemOneUsage};
use crate::decisions::http::{post_whole, DecisionsEndpoint, WholeReply};
use crate::decisions::wire::WireQuestion;
use crate::{upstream_error_detail, CompletionError};

const MAX_REFUSALS: usize = 3;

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

#[derive(Debug, Clone, Default, PartialEq)]
pub struct SystemOneOptions {
    pub images: Vec<String>,
    pub adapter: Option<String>,
    pub question_adapters: BTreeMap<String, String>,
}

pub fn segment_state(ids: &[String], text: &str, frame: Option<&str>) -> Value {
    let mut state = json!({ "segments": ids, "text": text });
    if let Some(frame) = frame {
        state["frame"] = Value::String(frame.to_string());
    }
    state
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

const CONTEXT_EXCEEDED_CODE: &str = "max_tokens_exceeded";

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

pub(crate) fn missing_ids(parsed: &Value) -> Option<Vec<String>> {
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
            // WHY: oMLX's error envelope sometimes carries its detail as a
            // Python dict repr with single quotes.
            let parsed = serde_json::from_str::<Value>(text)
                .or_else(|_| serde_json::from_str::<Value>(&text.replace('\'', "\"")))
                .ok()?;
            ids(&parsed)
        }
        message => ids(message),
    }
}

fn refused_question(reply: &WholeReply, body: &Value) -> Option<(String, String)> {
    if reply.status.is_success() {
        return None;
    }
    let sentence = upstream_error_detail(&reply.text);
    // WHY: each upstream names itself before the refusal sentence, so matching
    // starts at the sentence.
    let (_, rest) = sentence.split_once("refused to answer question \"")?;
    let (name, _) = rest.split_once('"')?;
    body.get("questions")?
        .as_object()?
        .contains_key(name)
        .then(|| (name.to_string(), sentence.clone()))
}

pub(crate) fn error_usage(text: &str) -> Option<SystemOneUsage> {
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

pub fn read(text: &str) -> Result<SystemOneResponse, CompletionError> {
    serde_json::from_str(text).map_err(|error| {
        CompletionError::InvalidResponse(format!("unreadable System One reply: {error}: {text}"))
    })
}
