//! The facet's decision implementation: one [`decide`] over either route,
//! composed from [`Complete`] so the POST passes the same seam every
//! completion does.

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
use segments::{ensure_segments, SegmentIds};

/// How many times one decision builds evicted segments again before it
/// fails: a server evicting what it was just given is not settling.
const MAX_SEGMENT_REBUILDS: usize = 2;

/// Every question a decision over `wire` cannot ask, as a sentence naming
/// it. Empty means it can ask them all. The limit is the chat wire's, where
/// Cairn reads the logprobs itself ([`read_from_chat`]); a decision wire's
/// server reads its own, so a logprobs answer over System One is not held to
/// it. Checked before a recipe is admitted, and again by the route itself.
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

/// What decision requests consumed, as their replies report it.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ReplyUsage {
    /// The whole prompt exactly as reported, cached or not. Kept apart from
    /// `metered`, whose meters split it for pricing and cannot give back a
    /// total the provider did not send, or one smaller than its cache reads.
    pub prompt_tokens: Option<i64>,
    /// The prompt less its cache reads on the input meter, the cache reads on
    /// their own, and the provider's stated cost.
    pub metered: MeteredUsage,
}

impl ReplyUsage {
    fn reported(prompt_tokens: Option<i64>, cached: Option<i64>, cost: Option<f64>) -> Self {
        Self {
            prompt_tokens,
            metered: decision_usage(prompt_tokens, cached, cost),
        }
    }

    /// The usage of two requests that together answered one decision: the
    /// reported totals summed (a total neither reported stays unreported), and
    /// each request's own split kept, so a cache read one request measured is
    /// priced as a cache read whatever the other reported.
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

/// What one decision request consumed, as its reply reports it. Decisions are
/// billed on their input, so a chat reply's single answer token is not
/// metered, and its cache writes stay on the input meter as they are priced
/// for every decision. A native Decisions reply states no cost.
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

/// What a System One request reported, wherever it rode: a reply, or an
/// eviction that carried the usage of the requests before it.
pub fn systemone_usage(usage: &SystemOneUsage) -> ReplyUsage {
    ReplyUsage::reported(usage.input_tokens, usage.cached_tokens, usage.cost)
}

/// Ask `model` one fixed yes-or-no question to learn whether it can answer
/// decisions on `route`. A decision wire is taken at its word, whatever it
/// declares it measures; a chat endpoint must show it returns logprobs and
/// answers at once.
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

/// The adapters the deployment behind `route` holds. Only a System One
/// route that declares `supportsPostContextAdapters` has any.
pub fn list_adapters(
    route: &DecisionRoute,
    timeout: Duration,
) -> Result<AdapterListing, DecideError> {
    Ok(adapters::list_adapters(adapter_endpoint(route)?, timeout)?)
}

/// Discover the adapters of the deployment behind `route` again, every one
/// or only `name`.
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

/// Answer `call.questions` about `call.input`, one answer per question in
/// order, each stating how it was measured.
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
            let mut rebuilds = 0;
            // What evicted requests reported, metered with the answer's.
            let mut carried: Option<ReplyUsage> = None;
            let timeout = || call.request_timeout();
            let reply = loop {
                let state = if call.segments.is_empty() {
                    call.input.into()
                } else {
                    let built = ensure_segments(
                        complete,
                        endpoint,
                        call.model,
                        call.segments,
                        ids,
                        &timeout,
                    )?;
                    segment_state(&built, call.input)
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
                        ids.invalidate(endpoint, call.model, call.segments, &missing);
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
            // One closed-vocabulary question per request: a single next token
            // can only measure one question.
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
                // The door prices a logprobs decision from the catalog, so
                // the provider's stated cost is not carried.
                usage: usage.metered.with_cost(None),
            })
        }
    }
}

/// The refusal of a call carrying inputs its route does not take, before
/// anything is sent: a route other than System One takes none, and a System
/// One route only those its offer declares.
fn unsupported_inputs(call: &DecisionCall<'_>) -> Option<DecideError> {
    let needs = call.needs();
    if !needs.any() {
        return None;
    }
    let unmet: Vec<&str> = match call.route {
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
