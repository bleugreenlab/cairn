//! The facet's decision implementation: one [`decide`] over either route,
//! composed from [`Complete`] so the POST passes the same seam every
//! completion does.

mod logprobs;
mod native;
mod systemone;
#[cfg(test)]
mod tests;

use std::time::Duration;

use cairn_domain::decision::{
    decision_usage, question_problems, Decision, DecisionQuestion, QuestionKind,
};
use cairn_models_types::catalog::Wire;
use cairn_models_types::usage::{BillingUnit, Charge, MeteredUsage};

use crate::interface::complete::{Complete, CompletionCall, CompletionReply};
use crate::interface::decide::{read_from_chat, DecideError, DecisionCall, DecisionRoute};
use crate::wire::decisions::http::build_body;
use crate::wire::merge_extras;
use crate::wire::systemone::http::build_body as systemone_body;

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
            .map(|usage| ReplyUsage::reported(usage.input_tokens, usage.cached_tokens, usage.cost))
            .unwrap_or_default(),
        CompletionReply::Decisions(reply) => reply
            .usage
            .as_ref()
            .map(|usage| ReplyUsage::reported(usage.input_tokens, usage.cached_tokens, None))
            .unwrap_or_default(),
        _ => ReplyUsage::default(),
    }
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
        name: "probe".to_string(),
        instructions: "Is this text a greeting?".to_string(),
        kind: QuestionKind::Predicate,
    };
    decide(
        complete,
        DecisionCall {
            route,
            model,
            input: "Hello there!",
            questions: std::slice::from_ref(&question),
            timeout,
        },
    )
    .map(|_| ())
}

/// Answer `call.questions` about `call.input`, one answer per question in
/// order, each stating how it was measured.
pub fn decide(complete: &dyn Complete, call: DecisionCall<'_>) -> Result<Decision, DecideError> {
    let problems = question_problems(call.questions);
    if !problems.is_empty() {
        return Err(DecideError::InvalidQuestions(problems));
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
                call.timeout,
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
            measured_by,
        } => {
            let mut body = systemone_body(
                call.model,
                call.input.into(),
                &native::wire_questions(call.questions),
            );
            merge_extras(&mut body, &endpoint.extras);
            let reply = complete.complete(CompletionCall::whole(
                call.route.completion_wire(),
                body,
                call.timeout,
            ))?;
            let usage = reply_usage(&reply);
            let reply = reply.into_systemone()?;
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
                    call.timeout,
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
