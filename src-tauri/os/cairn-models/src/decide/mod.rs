mod logprobs;
mod native;
pub mod segments;
mod systemone;
#[cfg(test)]
mod tests;

use std::time::Duration;

use cairn_domain::decision::{
    decision_usage, question_problems, Decision, DecisionQuestion, QuestionKind,
};
use cairn_models_types::catalog::Wire;
use cairn_models_types::usage::{BillingUnit, Charge, MeteredUsage};

use crate::interface::complete::{Complete, CompletionCall, CompletionError, CompletionReply};
use crate::interface::decide::{read_from_chat, DecideError, DecisionCall, DecisionRoute};
use crate::wire::decisions::http::{build_body, DecisionsEndpoint};
use crate::wire::merge_extras;
use crate::wire::systemone::adapters::{self, AdapterListing, AdapterReload};
use crate::wire::systemone::http::{build_body as systemone_body, segment_state, SystemOneOptions};
use crate::wire::systemone::wire::SystemOneUsage;
use segments::{ensure_segments, SegmentIds, SegmentTarget};

const MAX_SEGMENT_REBUILDS: usize = 2;

pub fn unmeasurable(questions: &[DecisionQuestion], wire: Wire) -> Vec<String> {
    if !read_from_chat(wire) {
        return Vec::new();
    }
    questions
        .iter()
        .filter(|question| question.answer_values().len() > logprobs::TOP_LOGPROBS)
        .map(|question| {
            format!(
                "'{}' offers {} answers, and logprobs can measure at most {} (the most alternatives a server returns per token). Use a Decisions provider for larger choices.",
                question.name,
                question.answer_values().len(),
                logprobs::TOP_LOGPROBS
            )
        })
        .collect()
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct ReplyUsage {
    pub prompt_tokens: Option<i64>,
    pub metered: MeteredUsage,
}

impl ReplyUsage {
    fn reported(prompt_tokens: Option<i64>, cached: Option<i64>, cost: Option<f64>) -> Self {
        Self {
            prompt_tokens,
            metered: decision_usage(prompt_tokens, cached, cost),
        }
    }

    pub fn combine(self, other: Self) -> Self {
        Self {
            prompt_tokens: match (self.prompt_tokens, other.prompt_tokens) {
                (Some(a), Some(b)) => Some(a.saturating_add(b)),
                (a, b) => a.or(b),
            },
            metered: self.metered.combine(other.metered),
        }
    }
}

pub fn reply_usage(reply: &CompletionReply) -> ReplyUsage {
    match reply {
        CompletionReply::Chat(reply) => reply
            .usage
            .as_ref()
            .map(|usage| {
                let cached = crate::usage::metered(usage)
                    .quantity(Charge::CacheRead, BillingUnit::Tokens)
                    .map(|tokens| i64::try_from(tokens).unwrap_or(i64::MAX));
                ReplyUsage::reported(usage.prompt_tokens.map(i64::from), cached, usage.cost)
            })
            .unwrap_or_default(),
        CompletionReply::SystemOne(reply) => reply
            .usage
            .as_ref()
            .map(systemone_usage)
            .unwrap_or_default(),
        CompletionReply::Decisions(reply) => reply
            .usage
            .as_ref()
            .map(|usage| ReplyUsage::reported(usage.input_tokens, usage.cached_tokens, None))
            .unwrap_or_default(),
        _ => ReplyUsage::default(),
    }
}

pub fn systemone_usage(usage: &SystemOneUsage) -> ReplyUsage {
    ReplyUsage::reported(usage.input_tokens, usage.cached_tokens, usage.cost)
}

pub fn probe(
    complete: &dyn Complete,
    route: &DecisionRoute,
    model: &str,
    timeout: Duration,
) -> Result<(), DecideError> {
    if !read_from_chat(route.completion_wire().wire()) {
        return Ok(());
    }
    let question = DecisionQuestion {
        adapter: None,
        name: "probe".to_string(),
        instructions: "Is this text a greeting?".to_string(),
        kind: QuestionKind::Predicate,
    };
    decide(
        complete,
        DecisionCall::new(
            route,
            model,
            "Hello there!",
            std::slice::from_ref(&question),
            timeout,
        ),
    )
    .map(|_| ())
}

pub fn list_adapters(
    route: &DecisionRoute,
    timeout: Duration,
) -> Result<AdapterListing, DecideError> {
    Ok(adapters::list_adapters(adapter_endpoint(route)?, timeout)?)
}

pub fn reload_adapters(
    route: &DecisionRoute,
    name: Option<&str>,
    timeout: Duration,
) -> Result<AdapterReload, DecideError> {
    Ok(adapters::reload_adapters(
        adapter_endpoint(route)?,
        name,
        timeout,
    )?)
}

const ADAPTER_NOT_FOUND: &str = "LoRA adapter not found:";

pub fn missing_adapters(error: &DecideError) -> Option<Vec<String>> {
    let DecideError::Completion(CompletionError::Upstream(text)) = error else {
        return None;
    };
    if !text.contains("HTTP 404") {
        return None;
    }
    let (_, names) = text.split_once(ADAPTER_NOT_FOUND)?;
    let names: Vec<String> = names
        .split(',')
        .map(|name| {
            name.trim()
                .trim_matches(|c: char| matches!(c, '\'' | '"' | '.' | '[' | ']'))
                .to_string()
        })
        .filter(|name| !name.is_empty())
        .collect();
    (!names.is_empty()).then_some(names)
}

fn adapter_endpoint(route: &DecisionRoute) -> Result<&DecisionsEndpoint, DecideError> {
    match route {
        DecisionRoute::SystemOne {
            endpoint,
            capabilities,
        } if capabilities.supports_post_context_adapters => Ok(endpoint),
        _ => Err(DecideError::Unsupported(format!(
            "{} declares no post-context adapters (supportsPostContextAdapters) for this model; read cairn://models/catalog for the decide offers that do",
            route.provider_name()
        ))),
    }
}

pub fn decide(complete: &dyn Complete, call: DecisionCall<'_>) -> Result<Decision, DecideError> {
    let problems = question_problems(call.questions);
    if !problems.is_empty() {
        return Err(DecideError::InvalidQuestions(problems));
    }
    if let Some(refusal) = unsupported_inputs(&call) {
        return Err(refusal);
    }
    match call.route {
        DecisionRoute::Native(endpoint) => {
            let mut body = build_body(
                call.model,
                call.input,
                &native::wire_questions(call.questions),
            );
            merge_extras(&mut body, &endpoint.extras);
            let reply = complete.complete(CompletionCall::whole(
                call.route.completion_wire(),
                body,
                call.request_timeout()?,
            ))?;
            let usage = reply_usage(&reply);
            let reply = reply.into_decisions()?;
            let model = reply
                .model
                .clone()
                .filter(|model| !model.is_empty())
                .unwrap_or_else(|| call.model.to_string());
            Ok(Decision {
                provider: endpoint.backend_key.clone(),
                model,
                answers: native::answers(call.questions, reply)?,
                prompt_tokens: usage.prompt_tokens,
                usage: usage.metered,
            })
        }
        DecisionRoute::SystemOne {
            endpoint,
            capabilities,
        } => {
            let options = SystemOneOptions {
                images: call.images.to_vec(),
                adapter: call.adapter.map(str::to_string),
                question_adapters: call
                    .questions
                    .iter()
                    .filter_map(|question| Some((question.name.clone(), question.adapter.clone()?)))
                    .collect(),
            };
            let questions = native::wire_questions(call.questions);
            let this_call = SegmentIds::default();
            let ids = call.segment_ids.unwrap_or(&this_call);
            let target = SegmentTarget {
                endpoint,
                model: call.model,
                codec: call.segment_codec,
                frame: call.segment_frame,
            };
            let mut rebuilds = 0;
            let mut carried: Option<ReplyUsage> = None;
            let timeout = || call.request_timeout();
            let reply = loop {
                let state = if call.segments.is_empty() {
                    call.input.into()
                } else {
                    let (built, stats) =
                        ensure_segments(complete, target, call.segments, ids, &timeout)?;
                    if let Some(output) = call.segment_stats {
                        let mut total = output.get();
                        total.add(stats);
                        output.set(total);
                    }
                    segment_state(&built, call.input, target.frame)
                };
                let mut body = systemone_body(call.model, state, &questions, &options);
                merge_extras(&mut body, &endpoint.extras);
                match complete.complete(CompletionCall::whole(
                    call.route.completion_wire(),
                    body,
                    timeout()?,
                )) {
                    Err(CompletionError::SegmentsMissing { missing, usage })
                        if !call.segments.is_empty() =>
                    {
                        if let Some(usage) = usage.as_ref().map(systemone_usage) {
                            carried = Some(match carried {
                                Some(before) => before.combine(usage),
                                None => usage,
                            });
                        }
                        if rebuilds == MAX_SEGMENT_REBUILDS {
                            let named = if missing.is_empty() {
                                "every segment".to_string()
                            } else {
                                format!("segments {}", missing.join(", "))
                            };
                            return Err(DecideError::Completion(CompletionError::Upstream(
                                format!(
                                    "{} evicted {named} again after {MAX_SEGMENT_REBUILDS} rebuilds",
                                    endpoint.provider_name
                                ),
                            )));
                        }
                        rebuilds += 1;
                        ids.invalidate(target, call.segments, &missing);
                    }
                    result => break result?,
                }
            };
            let usage = match carried {
                Some(before) => before.combine(reply_usage(&reply)),
                None => reply_usage(&reply),
            };
            let reply = reply.into_systemone()?;
            let measured_by = &capabilities.measured_by;
            let model = reply
                .model
                .clone()
                .filter(|model| !model.is_empty())
                .unwrap_or_else(|| call.model.to_string());
            Ok(Decision {
                provider: endpoint.backend_key.clone(),
                model,
                answers: systemone::answers(call.questions, reply, *measured_by)?,
                prompt_tokens: usage.prompt_tokens,
                usage: usage.metered,
            })
        }
        DecisionRoute::Logprobs(endpoint) => {
            let mut answers = Vec::with_capacity(call.questions.len());
            let mut usage = ReplyUsage::default();
            let mut model = None;
            for question in call.questions {
                let ask = logprobs::Ask::new(call.model, call.input, question)?;
                let reply = complete.complete(CompletionCall::whole(
                    call.route.completion_wire(),
                    ask.body(),
                    call.request_timeout()?,
                ))?;
                usage = usage.combine(reply_usage(&reply));
                let reply = reply.into_chat()?;
                if model.is_none() {
                    model = reply.model.clone().filter(|model| !model.is_empty());
                }
                let provider = endpoint.provider_name.clone();
                let model_id = call.model.to_string();
                answers.push(ask.answer(&reply).map_err(|unmeasured| match unmeasured {
                    logprobs::Unmeasured::MissingLogprobs => DecideError::NoLogprobs {
                        provider,
                        model: model_id,
                    },
                    logprobs::Unmeasured::NotAnswering { began } => DecideError::NotAnswering {
                        provider,
                        model: model_id,
                        began,
                    },
                })?);
            }
            Ok(Decision {
                provider: endpoint.backend_key.clone(),
                model: model.unwrap_or_else(|| call.model.to_string()),
                answers,
                prompt_tokens: usage.prompt_tokens,
                usage: usage.metered.with_cost(None),
            })
        }
    }
}

fn unsupported_inputs(call: &DecisionCall<'_>) -> Option<DecideError> {
    let needs = call.needs();
    if !needs.any() {
        return None;
    }
    let unmet: Vec<String> = match call.route {
        DecisionRoute::SystemOne { capabilities, .. } => capabilities.needs_unmet(&needs),
        _ => cairn_models_types::decision::DecideCapabilities::measured(call.route.measured_by())
            .needs_unmet(&needs),
    };
    (!unmet.is_empty()).then(|| {
        DecideError::Unsupported(format!(
            "{} answers {} over {}, whose offer does not declare {}, so this decision's segments, images or adapter cannot be sent there; read cairn://models/catalog for the decide offers that declare them",
            call.route.provider_name(),
            call.model,
            call.route.completion_wire().wire(),
            unmet.join(", ")
        ))
    })
}
