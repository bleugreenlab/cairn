use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use cairn_models::interface::complete::{
    Complete, CompletionCall, CompletionReply, CompletionWire,
};
use cairn_models::interface::decide::DecisionRoute;
use cairn_models::interface::embed::{EmbedRoute, EMBED_TIMEOUT};
use cairn_models::wire::decisions::wire::{WireChoice, WireQuestion};
use cairn_models::wire::embeddings::openai::EmbeddingsResponse;
use cairn_models::wire::stream::StreamSink;
use cairn_models::wire::systemone::wire::{SystemOneAnswer, SystemOneResponse};
use cairn_models::wire::withdrawal::Withdrawal;
use cairn_models::wire::{embeddings, systemone};
use serde_json::{json, Value};

use crate::inference_generate::trial::{
    DecisionShown, EmbedShown, OptionShown, PlaygroundInput, PlaygroundReply,
};
use cairn_core::credentials::DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS;
use cairn_core::internal::backends::inference::adapter;
use cairn_core::internal::orchestrator::inference_route::Route;

const DECIDE_TIMEOUT: Duration = Duration::from_secs(120);

const QUESTION: &str = "answer";

#[doc(hidden)]
pub const STOPPED: &str = "stopped";

const STOP_POLL: Duration = Duration::from_millis(25);

#[doc(hidden)]
pub fn try_trial(
    llm: &dyn Complete,
    route: &Route,
    input: &PlaygroundInput,
    cancel: &Arc<AtomicBool>,
    on_text: &mut dyn FnMut(&str),
) -> Result<PlaygroundReply, String> {
    let call = Withdrawal::new();
    let mut own = route.clone();
    own.withdrawal = call.clone();
    let finished = Arc::new(AtomicBool::new(false));
    let watch = {
        let (finished, cancel, deployment) = (
            Arc::clone(&finished),
            Arc::clone(cancel),
            route.withdrawal.clone(),
        );
        std::thread::spawn(move || {
            while !finished.load(Ordering::SeqCst) {
                if cancel.load(Ordering::SeqCst) || deployment.is_withdrawn() {
                    call.withdraw();
                    return;
                }
                std::thread::sleep(STOP_POLL);
            }
        })
    };
    let sent = send(llm, &own, input, cancel, on_text);
    finished.store(true, Ordering::SeqCst);
    let _ = watch.join();
    if cancel.load(Ordering::SeqCst) {
        return Err(STOPPED.into());
    }
    sent
}

#[doc(hidden)]
pub fn send(
    llm: &dyn Complete,
    route: &Route,
    input: &PlaygroundInput,
    cancel: &Arc<AtomicBool>,
    on_text: &mut dyn FnMut(&str),
) -> Result<PlaygroundReply, String> {
    let started = Instant::now();
    match input {
        PlaygroundInput::Chat { prompt, image } => {
            let endpoint = adapter::endpoint(route);
            let body = chat_body(&route.served_name, prompt, image.as_deref());
            let mut sink = Sink { on_text };
            let response = llm
                .complete(CompletionCall::stream(
                    CompletionWire::Chat(&endpoint),
                    body,
                    &mut sink,
                    cancel,
                ))
                .and_then(CompletionReply::into_chat)
                .map_err(|error| error.to_string())?;
            let secs = started.elapsed().as_secs_f64();
            Ok(PlaygroundReply {
                tokens_per_sec: response
                    .usage
                    .as_ref()
                    .and_then(|usage| usage.completion_tokens)
                    .filter(|tokens| *tokens > 0 && secs > 0.0)
                    .map(|tokens| f64::from(tokens) / secs),
                ..PlaygroundReply::default()
            })
        }
        PlaygroundInput::Decide {
            text,
            question,
            options,
        } => {
            let DecisionRoute::SystemOne { endpoint, .. } = adapter::decision_route(route, None)
            else {
                return Err(
                    "this profile decides over chat logprobs, so it is tried as a chat".into(),
                );
            };
            let body = systemone::http::build_body(
                &route.served_name,
                Value::String(text.clone()),
                &[asked(question, options)],
                &systemone::http::SystemOneOptions::default(),
            );
            let reply = llm
                .complete(CompletionCall::whole(
                    CompletionWire::SystemOne(&endpoint),
                    body,
                    DECIDE_TIMEOUT,
                ))
                .and_then(CompletionReply::into_systemone)
                .map_err(|error| error.to_string())?;
            Ok(PlaygroundReply {
                decision: Some(decision_shown(question, options, &reply)?),
                ..PlaygroundReply::default()
            })
        }
        PlaygroundInput::Embed { a, b } => {
            let EmbedRoute::OpenAi(endpoint) = adapter::embed_route(route) else {
                return Err(
                    "this profile's embeddings are not served over openai-embeddings".into(),
                );
            };
            let body = embeddings::openai::build_body(
                &route.served_name,
                &[a.clone(), b.clone()],
                None,
                None,
            );
            let reply = llm
                .complete(CompletionCall::whole(
                    CompletionWire::Embeddings(&endpoint),
                    body,
                    EMBED_TIMEOUT,
                ))
                .and_then(CompletionReply::into_embeddings)
                .map_err(|error| error.to_string())?;
            Ok(PlaygroundReply {
                embed: Some(embed_shown(&reply)?),
                ..PlaygroundReply::default()
            })
        }
    }
}

fn chat_body(model: &str, prompt: &str, image: Option<&str>) -> Value {
    let content = match image {
        Some(url) => json!([
            {"type": "text", "text": prompt},
            {"type": "image_url", "image_url": {"url": url}},
        ]),
        None => json!(prompt),
    };
    json!({
        "model": model,
        "messages": [{"role": "user", "content": content}],
        "max_tokens": DEFAULT_CUSTOM_MAX_OUTPUT_TOKENS,
        "stream": true,
        "stream_options": {"include_usage": true},
    })
}

#[doc(hidden)]
pub fn asked(question: &str, options: &[String]) -> WireQuestion {
    if options.is_empty() {
        return WireQuestion::Predicate {
            name: QUESTION.into(),
            instructions: question.into(),
        };
    }
    WireQuestion::Choice {
        name: QUESTION.into(),
        instructions: question.into(),
        choices: options
            .iter()
            .map(|option| WireChoice {
                value: option.trim().to_string(),
                description: None,
            })
            .collect(),
    }
}

fn decision_shown(
    question: &str,
    options: &[String],
    reply: &SystemOneResponse,
) -> Result<DecisionShown, String> {
    let shown = match reply.answers.get(QUESTION) {
        Some(SystemOneAnswer::Noul { noul, .. }) => vec![
            OptionShown {
                label: "yes".into(),
                p: *noul,
            },
            OptionShown {
                label: "no".into(),
                p: 1.0 - noul,
            },
        ],
        Some(SystemOneAnswer::Choice { probabilities, .. }) => options
            .iter()
            .map(|option| OptionShown {
                label: option.trim().to_string(),
                p: probabilities.get(option.trim()).copied().unwrap_or(0.0),
            })
            .collect(),
        Some(SystemOneAnswer::Refused { reason }) => {
            return Err(format!("the model refused the question: {reason}"))
        }
        Some(other) => return Err(format!("the model answered unreadably: {other:?}")),
        None => return Err("the model's reply answered no question".into()),
    };
    Ok(DecisionShown {
        question: question.to_string(),
        options: shown,
    })
}

fn embed_shown(reply: &EmbeddingsResponse) -> Result<EmbedShown, String> {
    let vector = |index: u32| {
        reply
            .data
            .iter()
            .find(|embedding| embedding.index == index)
            .map(|embedding| &embedding.embedding)
            .ok_or_else(|| format!("the reply has no vector for text {}", index + 1))
    };
    let (a, b) = (vector(0)?, vector(1)?);
    if a.len() != b.len() || a.is_empty() {
        return Err(format!(
            "the two vectors differ in width ({} and {})",
            a.len(),
            b.len()
        ));
    }
    let dot: f64 = a
        .iter()
        .zip(b)
        .map(|(x, y)| f64::from(*x) * f64::from(*y))
        .sum();
    let norm = |v: &[f32]| v.iter().map(|x| f64::from(*x).powi(2)).sum::<f64>().sqrt();
    let denominator = norm(a) * norm(b);
    Ok(EmbedShown {
        width: a.len(),
        cosine: if denominator > 0.0 {
            dot / denominator
        } else {
            0.0
        },
    })
}

struct Sink<'a> {
    on_text: &'a mut dyn FnMut(&str),
}

impl StreamSink for Sink<'_> {
    fn append(&mut self, text: &str) -> Result<(), String> {
        (self.on_text)(text);
        Ok(())
    }

    fn append_thinking(&mut self, _text: &str) -> Result<(), String> {
        Ok(())
    }

    fn finalize(
        &mut self,
        _summary: cairn_models::wire::stream::StreamSummary,
    ) -> Result<(), String> {
        Ok(())
    }
}
