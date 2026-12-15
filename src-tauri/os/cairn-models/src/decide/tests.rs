use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use cairn_domain::decision::{
    DecisionAnswer, DecisionOption, DecisionQuestion, MeasuredBy, QuestionKind, ScoreLevel,
};
use serde_json::{json, Value};

use super::decide;
use crate::interface::complete::{
    Complete, CompletionCall, CompletionError, CompletionReply, Delivery,
};
use crate::interface::decide::{DecideError, DecisionCall, DecisionRoute};
use crate::wire::decisions::http::DecisionsEndpoint;
use crate::wire::decisions::wire::DecisionsResponse;
use crate::wire::openai_compat::http::Endpoint;
use crate::wire::openai_compat::wire::ChatResponse;
use crate::wire::systemone::wire::{SystemOneAnswer, SystemOneResponse};
use cairn_models_types::catalog::Wire;

/// A `Complete` that answers from a script and records every request.
#[derive(Default)]
struct Scripted {
    replies: Mutex<VecDeque<CompletionReply>>,
    requests: Mutex<Vec<(&'static str, Value)>>,
}

impl Scripted {
    fn answering(replies: Vec<CompletionReply>) -> Self {
        Self {
            replies: Mutex::new(replies.into()),
            ..Self::default()
        }
    }

    fn requests(&self) -> Vec<(&'static str, Value)> {
        self.requests.lock().unwrap().clone()
    }
}

impl Complete for Scripted {
    fn complete(&self, call: CompletionCall<'_>) -> Result<CompletionReply, CompletionError> {
        assert!(
            matches!(call.delivery, Delivery::Whole { .. }),
            "a decision is never streamed"
        );
        self.requests
            .lock()
            .unwrap()
            .push((call.wire.family(), call.body));
        Ok(self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("an unscripted request"))
    }
}

fn native_route() -> DecisionRoute {
    DecisionRoute::Native(DecisionsEndpoint {
        provider_name: "Gateway".into(),
        backend_key: "custom:acc_gateway".into(),
        url: "http://gateway/v1/decisions".into(),
        headers: vec![],
        context_limits: None,
        extras: Default::default(),
        withdrawal: None,
    })
}

fn systemone_route() -> DecisionRoute {
    systemone_route_measured(MeasuredBy::Native)
}

fn systemone_route_measured(measured_by: MeasuredBy) -> DecisionRoute {
    DecisionRoute::SystemOne {
        endpoint: DecisionsEndpoint {
            provider_name: "OpenRouter".into(),
            backend_key: "openrouter".into(),
            url: "https://openrouter.ai/api/alpha/decisions".into(),
            headers: vec![],
            context_limits: None,
            extras: Default::default(),
            withdrawal: None,
        },
        measured_by,
    }
}

fn systemone_reply(value: Value) -> CompletionReply {
    CompletionReply::SystemOne(serde_json::from_value::<SystemOneResponse>(value).unwrap())
}

fn logprobs_route() -> DecisionRoute {
    DecisionRoute::Logprobs(Endpoint {
        provider_name: "Sparks".into(),
        backend_key: "custom:acc_sparks".into(),
        chat_url: "http://sparks/v1/chat/completions".into(),
        headers: vec![],
        withdrawal: None,
    })
}

fn choice(name: &str, values: &[&str]) -> DecisionQuestion {
    DecisionQuestion::choice(
        name,
        format!("{name}?"),
        values
            .iter()
            .map(|value| DecisionOption::new(*value, None))
            .collect(),
    )
}

fn predicate(name: &str) -> DecisionQuestion {
    DecisionQuestion {
        name: name.into(),
        instructions: format!("{name}?"),
        kind: QuestionKind::Predicate,
    }
}

fn score(name: &str, labels: &[&str]) -> DecisionQuestion {
    DecisionQuestion {
        name: name.into(),
        instructions: format!("{name}?"),
        kind: QuestionKind::Score {
            levels: labels
                .iter()
                .map(|label| ScoreLevel {
                    label: label.to_string(),
                    description: None,
                })
                .collect(),
        },
    }
}

fn call<'a>(route: &'a DecisionRoute, questions: &'a [DecisionQuestion]) -> DecisionCall<'a> {
    DecisionCall {
        route,
        model: "m",
        input: "The package arrived broken.",
        questions,
        timeout: Duration::from_secs(5),
    }
}

fn decisions_reply(value: Value) -> CompletionReply {
    CompletionReply::Decisions(serde_json::from_value::<DecisionsResponse>(value).unwrap())
}

fn chat_reply(text: &str) -> CompletionReply {
    CompletionReply::Chat(serde_json::from_str::<ChatResponse>(text).unwrap())
}

#[test]
fn native_answers_keep_their_probabilities_and_say_how_they_were_measured() {
    let complete = Scripted::answering(vec![decisions_reply(json!({
        "model": "openai/gpt-6-luna-decisions",
        "answers": [
            {"type": "predicate", "name": "damaged", "probability": 0.95},
            {"type": "choice", "name": "queue", "choice": "shipping", "confidence": 0.62,
             "probabilities": [{"value": "billing", "probability": 0.19},
                               {"value": "shipping", "probability": 0.81}]},
            {"type": "score", "name": "urgency", "score": 1.3, "confidence": 0.31,
             "probabilities": [{"value": 0, "label": "low", "probability": 0.08},
                               {"value": 1, "label": "medium", "probability": 0.54},
                               {"value": 2, "label": "high", "probability": 0.38}]}
        ],
        "usage": {"input_tokens": 96, "output_tokens": 0, "total_tokens": 96}
    }))]);
    let route = native_route();
    let questions = [
        predicate("damaged"),
        choice("queue", &["billing", "shipping"]),
        score("urgency", &["low", "medium", "high"]),
    ];
    let decision = decide(&complete, call(&route, &questions)).unwrap();

    assert_eq!(decision.provider, "custom:acc_gateway");
    assert_eq!(decision.model, "openai/gpt-6-luna-decisions");
    assert_eq!(decision.input_tokens(), Some(96));
    assert!(decision
        .answers
        .iter()
        .all(|answer| answer.measured_by() == MeasuredBy::Native));
    assert_eq!(decision.answers[0].pick(), Some("yes"));
    assert_eq!(decision.answers[1].pick(), Some("shipping"));
    // A reported confidence is the provider's, kept as sent.
    assert_eq!(decision.answers[1].confidence(), Some(0.62));
    let DecisionAnswer::Score { score, pick, .. } = &decision.answers[2] else {
        panic!("expected a score");
    };
    assert_eq!((*score, pick.as_str()), (1.3, "medium"));
    assert_eq!(decision.answers[2].confidence(), Some(0.31));

    let requests = complete.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].0, "decisions");
    assert_eq!(
        requests[0].1["questions"][1]["choices"][0]["value"],
        "billing"
    );
    assert_eq!(requests[0].1["questions"][2]["levels"][2]["label"], "high");
}

/// OpenRouter's documented reply, verbatim, to the questions it answers:
/// each answer found by name, in question order, its probabilities in option
/// and level order, its confidence as reported, and the call's cost kept.
#[test]
fn systemone_answers_are_matched_by_name_and_keep_confidence_and_cost() {
    let complete = Scripted::answering(vec![systemone_reply(json!({
      "answers": {
        "is_bug": { "noul": 0.96, "type": "noul" },
        "team": {
          "choice": "payments",
          "confidence": 0.75,
          "probabilities": { "account": 0, "frontend": 0.16, "payments": 0.84 },
          "type": "choice"
        },
        "urgency": {
          "confidence": 0.99,
          "legend": {
            "0": "Can wait for the next release",
            "1": "Should be fixed this week",
            "2": "Blocking revenue right now"
          },
          "probabilities": { "0": 0, "1": 0.01, "2": 0.99 },
          "score": 1.99,
          "type": "score"
        }
      },
      "id": "gen-dec-1789738314-X5e5eKGQdvR9rblyX250",
      "model": "typesafe/jev-1.13-20260917",
      "provider": "TypeSafe",
      "usage": { "cost": 0.000019992, "input_tokens": 476, "output_tokens": 70 }
    }))]);
    let route = systemone_route();
    // Asked in an order the reply's map does not keep.
    let questions = [
        score("urgency", &["later", "this week", "now"]),
        choice("team", &["payments", "frontend", "account"]),
        predicate("is_bug"),
    ];
    let decision = decide(&complete, call(&route, &questions)).unwrap();

    assert_eq!(decision.provider, "openrouter");
    assert_eq!(decision.model, "typesafe/jev-1.13-20260917");
    assert_eq!(decision.input_tokens(), Some(476));
    assert_eq!(decision.cost_usd(), Some(0.000019992));
    assert!(decision
        .answers
        .iter()
        .all(|answer| answer.measured_by() == MeasuredBy::Native));
    let names: Vec<&str> = decision.answers.iter().map(DecisionAnswer::name).collect();
    assert_eq!(names, vec!["urgency", "team", "is_bug"]);

    let DecisionAnswer::Score {
        score,
        pick,
        probabilities,
        ..
    } = &decision.answers[0]
    else {
        panic!("expected a score: {:?}", decision.answers[0]);
    };
    assert_eq!((*score, pick.as_str()), (1.99, "now"));
    assert_eq!(
        probabilities
            .iter()
            .map(|entry| (entry.value.as_str(), entry.probability))
            .collect::<Vec<_>>(),
        vec![("later", 0.0), ("this week", 0.01), ("now", 0.99)]
    );
    assert_eq!(decision.answers[0].confidence(), Some(0.99));

    let DecisionAnswer::Choice { probabilities, .. } = &decision.answers[1] else {
        panic!("expected a choice: {:?}", decision.answers[1]);
    };
    assert_eq!(decision.answers[1].pick(), Some("payments"));
    assert_eq!(decision.answers[1].confidence(), Some(0.75));
    let order: Vec<&str> = probabilities
        .iter()
        .map(|entry| entry.value.as_str())
        .collect();
    assert_eq!(order, vec!["payments", "frontend", "account"]);

    assert_eq!(
        decision.answers[2],
        DecisionAnswer::Predicate {
            name: "is_bug".into(),
            measured_by: MeasuredBy::Native,
            probability_yes: 0.96,
        }
    );

    let requests = complete.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].0, "systemone");
    let body = &requests[0].1;
    assert_eq!(body["model"], "m");
    assert_eq!(body["state"], "The package arrived broken.");
    assert_eq!(body["questions"]["is_bug"]["type"], "noul");
    assert_eq!(
        body["questions"]["team"]["criteria"],
        json!({"payments": null, "frontend": null, "account": null})
    );
    assert_eq!(
        body["questions"]["urgency"]["criteria"],
        json!(["later", "this week", "now"])
    );
}

/// TypeSafe's own endpoint reports no cost and no confidence on a choice
/// that leaves it out: neither is invented, though confidence is computed
/// from the probabilities when they are there.
#[test]
fn systemone_without_cost_or_confidence_reports_none_and_computes_confidence() {
    let complete = Scripted::answering(vec![systemone_reply(json!({
        "model": "jev-1.13.0",
        "answers": {
            "tone": {"type": "choice", "choice": "frustrated",
                     "probabilities": {"frustrated": 0.84, "angry": 0.16, "calm": 0.0}},
            "severity": {"type": "score", "score": 1.43,
                         "probabilities": {"0": 0.0, "1": 0.57, "2": 0.43}}
        },
        "usage": {"input_tokens": 589, "output_tokens": 212}
    }))]);
    let route = systemone_route();
    let questions = [
        choice("tone", &["calm", "frustrated", "angry"]),
        score("severity", &["cosmetic", "workaround", "blocking"]),
    ];
    let decision = decide(&complete, call(&route, &questions)).unwrap();
    assert_eq!(decision.cost_usd(), None);
    assert_eq!(decision.input_tokens(), Some(589));
    // TypeSafe's documented confidence for this distribution is 0.76.
    let confidence = decision.answers[0].confidence().unwrap();
    assert!((confidence - 0.76).abs() < 1e-9, "{confidence}");
    assert_eq!(decision.answers[1].pick(), Some("workaround"));
    assert!(decision.answers[1].confidence().is_some());
}

/// oMLX reports the part of the prompt its cache served; the decision keeps
/// it inside the whole prompt rather than beside it.
#[test]
fn systemone_reports_the_cached_part_of_its_prompt() {
    let cached_of = |usage: Value| {
        let complete = Scripted::answering(vec![systemone_reply(json!({
            "model": "jev",
            "answers": {"urgent": {"type": "noul", "noul": 0.9}},
            "usage": usage
        }))]);
        let route = systemone_route();
        let questions = [predicate("urgent")];
        let decision = decide(&complete, call(&route, &questions)).unwrap();
        assert_eq!(decision.input_tokens(), Some(76411));
        decision
    };
    let cached = cached_of(json!({"input_tokens": 76411, "cached_tokens": 75403}));
    assert_eq!(cached.cached_input_tokens(), Some(75403));
    assert_eq!(
        cached.usage.quantity(
            cairn_models_types::usage::Charge::Input,
            cairn_models_types::usage::BillingUnit::Tokens
        ),
        Some(1008)
    );
    assert_eq!(
        cached_of(json!({"input_tokens": 76411})).cached_input_tokens(),
        None
    );
    assert_eq!(
        cached_of(json!({"input_tokens": 76411, "cached_tokens": 0})).cached_input_tokens(),
        Some(0)
    );
}

/// System One shows no refusal. A question left unanswered, or answered in a
/// shape the wire does not recognise, is a refusal with its reason: never a
/// pick, never a probability of 0. Its siblings answer normally.
#[test]
fn a_systemone_answer_missing_or_unrecognised_is_a_refusal_with_its_reason() {
    let complete = Scripted::answering(vec![systemone_reply(json!({
        "model": "typesafe/jev-1.14",
        "answers": {
            "declined": {"type": "refusal", "reason": "unsafe"},
            "broken": {"type": "noul"},
            "fine": {"type": "noul", "noul": 0.2}
        },
        "usage": {"input_tokens": 40}
    }))]);
    let route = systemone_route();
    let questions = [
        predicate("declined"),
        predicate("broken"),
        choice("missing", &["a", "b"]),
        predicate("fine"),
    ];
    let decision = decide(&complete, call(&route, &questions)).unwrap();
    for refused in &decision.answers[..3] {
        assert!(refused.is_refusal(), "{refused:?}");
        assert_eq!(refused.pick(), None);
        assert_eq!(refused.confidence(), None);
        assert_eq!(refused.measured_by(), MeasuredBy::Native);
    }
    let reason = |index: usize| match &decision.answers[index] {
        DecisionAnswer::Refusal { reason, .. } => reason.clone().unwrap(),
        other => panic!("expected a refusal: {other:?}"),
    };
    assert!(reason(0).contains(r#""reason":"unsafe""#), "{}", reason(0));
    assert_eq!(decision.answers[3].pick(), Some("no"));
}

/// A question the gateway refused out of band is a refusal whose reason is
/// the gateway's own sentence.
#[test]
fn a_systemone_question_the_gateway_refused_is_a_refusal_with_its_sentence() {
    let complete = Scripted::answering(vec![CompletionReply::SystemOne(SystemOneResponse {
        model: Some("openai/gpt-6-luna-decisions".into()),
        answers: [
            (
                "declined".to_string(),
                SystemOneAnswer::Refused {
                    reason: r#"OpenAI refused to answer question "declined""#.into(),
                },
            ),
            ("fine".to_string(), SystemOneAnswer::Noul { noul: 0.8 }),
        ]
        .into(),
        usage: None,
    })]);
    let route = systemone_route();
    let questions = [predicate("declined"), predicate("fine")];
    let decision = decide(&complete, call(&route, &questions)).unwrap();
    let declined = &decision.answers[0];
    assert!(declined.is_refusal(), "{declined:?}");
    assert_eq!(declined.pick(), None);
    assert_eq!(
        declined,
        &DecisionAnswer::Refusal {
            name: "declined".into(),
            measured_by: MeasuredBy::Native,
            reason: Some(r#"OpenAI refused to answer question "declined""#.into()),
        }
    );
    assert_eq!(decision.answers[1].pick(), Some("yes"));
}

/// System One carries a decision model's own probabilities and a chat
/// model's logprobs read out by its server alike, so every answer states
/// what the route declares, a refusal included: the same reply is `native`
/// on one route and `logprobs` on the other.
#[test]
fn systemone_answers_state_the_measurement_their_route_declares() {
    let reply = || {
        systemone_reply(json!({
            "answers": {
                "is_bug": {"type": "noul", "noul": 0.9},
                "team": {"type": "choice", "choice": "a", "probabilities": {"a": 0.7, "b": 0.3}},
                "urgency": {"type": "score", "score": 0.4, "probabilities": {"0": 0.6, "1": 0.4}}
            }
        }))
    };
    let questions = [
        predicate("is_bug"),
        choice("team", &["a", "b"]),
        score("urgency", &["low", "high"]),
        predicate("unanswered"),
    ];
    for method in [MeasuredBy::Native, MeasuredBy::Logprobs] {
        let route = systemone_route_measured(method);
        assert_eq!(route.measured_by(), method);
        assert_eq!(route.completion_wire().wire(), Wire::SystemOne);
        let complete = Scripted::answering(vec![reply()]);
        let decision = decide(&complete, call(&route, &questions)).unwrap();
        assert!(decision.answers[3].is_refusal());
        for answer in &decision.answers {
            assert_eq!(answer.measured_by(), method, "{answer:?}");
        }
        assert_eq!(complete.requests()[0].0, "systemone");
    }
}

/// The label-count limit is the chat wire's: over System One the server
/// reads its own logprobs, so a choice wider than a chat server returns
/// alternatives for is still asked.
#[test]
fn the_logprobs_label_limit_binds_the_chat_wire_not_a_systemone_route() {
    let values: Vec<String> = (0..21).map(|index| format!("o{index}")).collect();
    let values: Vec<&str> = values.iter().map(String::as_str).collect();
    let questions = [choice("wide", &values)];
    assert!(super::unmeasurable(&questions, Wire::SystemOne).is_empty());
    assert_eq!(
        super::unmeasurable(&questions, Wire::OpenAiChatCompletions).len(),
        1
    );
    let route = systemone_route_measured(MeasuredBy::Logprobs);
    let complete = Scripted::answering(vec![systemone_reply(json!({
        "answers": {"wide": {"type": "choice", "choice": "o20", "probabilities": {"o20": 1.0}}}
    }))]);
    let decision = decide(&complete, call(&route, &questions)).unwrap();
    assert_eq!(decision.answers[0].pick(), Some("o20"));
    assert_eq!(decision.answers[0].measured_by(), MeasuredBy::Logprobs);
}

/// The capability probe asks only a chat endpoint, where Cairn reads the
/// logprobs itself; a System One route is taken at its word whatever it
/// declares.
#[test]
fn only_a_chat_route_is_probed() {
    let complete = Scripted::default();
    for route in [
        native_route(),
        systemone_route_measured(MeasuredBy::Native),
        systemone_route_measured(MeasuredBy::Logprobs),
    ] {
        super::probe(&complete, &route, "m", Duration::from_secs(1)).unwrap();
    }
    assert!(complete.requests().is_empty());
}

#[test]
fn a_systemone_reply_that_does_not_fit_its_questions_is_an_invalid_reply() {
    let route = systemone_route();
    let questions = [choice("queue", &["billing", "shipping"])];
    let refused = |reply: Value| {
        let complete = Scripted::answering(vec![systemone_reply(reply)]);
        decide(&complete, call(&route, &questions))
            .unwrap_err()
            .to_string()
    };
    refused(json!({"answers": {"queue": {"type": "noul", "noul": 0.4}}}));
    refused(json!({"answers": {"queue": {"type": "choice", "choice": "legal"}}}));
    let error = refused(
        json!({"answers": {"queue": {"type": "choice", "choice": "billing",
        "probabilities": {"billing": 0.6, "legal": 0.4}}}}),
    );
    assert!(error.contains("'legal'"), "{error}");
    let error = refused(json!({"answers": {
        "queue": {"type": "choice", "choice": "billing"},
        "other": {"type": "noul", "noul": 0.5}
    }}));
    assert!(error.contains("'other', which was not asked"), "{error}");

    let questions = [score("urgency", &["low", "high"])];
    let complete = Scripted::answering(vec![systemone_reply(json!({"answers": {
        "urgency": {"type": "score", "score": 1.0, "probabilities": {"0": 0.0, "2": 1.0}}
    }}))]);
    let error = decide(&complete, call(&route, &questions)).unwrap_err();
    assert!(error.to_string().contains("level '2'"), "{error}");
}

/// The decoder pin: a refused question is a refusal in its position, never a
/// pick and never a probability of 0, while its siblings answer normally.
#[test]
fn a_native_refusal_stays_a_refusal_beside_normal_answers() {
    let complete = Scripted::answering(vec![decisions_reply(json!({
        "model": "typesafe-ai/jev",
        "answers": [
            {"type": "refusal", "name": "damaged"},
            {"type": "choice", "name": "queue", "choice": "billing"}
        ],
        "usage": {"input_tokens": 40, "output_tokens": 0}
    }))]);
    let route = native_route();
    let questions = [
        predicate("damaged"),
        choice("queue", &["billing", "shipping"]),
    ];
    let decision = decide(&complete, call(&route, &questions)).unwrap();
    assert_eq!(
        decision.answers[0],
        DecisionAnswer::Refusal {
            name: "damaged".into(),
            measured_by: MeasuredBy::Native,
            reason: None,
        }
    );
    assert_eq!(decision.answers[0].pick(), None);
    assert_eq!(decision.answers[0].confidence(), None);
    // Confidence is optional on the wire and stays absent when not reported.
    assert_eq!(decision.answers[1].pick(), Some("billing"));
    assert_eq!(decision.answers[1].confidence(), None);
}

#[test]
fn a_native_pick_outside_the_options_is_an_invalid_reply() {
    let complete = Scripted::answering(vec![decisions_reply(json!({
        "answers": [{"type": "choice", "name": "queue", "choice": "legal"}]
    }))]);
    let route = native_route();
    let questions = [choice("queue", &["billing", "shipping"])];
    decide(&complete, call(&route, &questions)).unwrap_err();
}

#[test]
fn a_native_answer_of_the_wrong_kind_or_count_is_an_invalid_reply() {
    let route = native_route();
    let questions = [choice("queue", &["billing", "shipping"])];
    let complete = Scripted::answering(vec![decisions_reply(json!({
        "answers": [{"type": "predicate", "name": "queue", "probability": 0.4}]
    }))]);
    decide(&complete, call(&route, &questions)).unwrap_err();

    let complete = Scripted::answering(vec![decisions_reply(json!({"answers": []}))]);
    decide(&complete, call(&route, &questions)).unwrap_err();
}

const VLLM_CHOICE: &str = include_str!("testdata/vllm_logprobs_choice.json");

#[test]
fn logprobs_answers_renormalize_the_label_mass_of_a_vllm_reply() {
    let complete = Scripted::answering(vec![chat_reply(VLLM_CHOICE)]);
    let route = logprobs_route();
    let questions = [choice("queue", &["billing", "shipping"])];
    let decision = decide(&complete, call(&route, &questions)).unwrap();

    assert_eq!(decision.provider, "custom:acc_sparks");
    assert_eq!(decision.model, "gemma4-26b");
    assert_eq!(decision.input_tokens(), Some(87));
    let DecisionAnswer::Choice {
        measured_by,
        pick,
        confidence,
        probabilities,
        ..
    } = &decision.answers[0]
    else {
        panic!("expected a choice: {:?}", decision.answers[0]);
    };
    assert_eq!(*measured_by, MeasuredBy::Logprobs);
    assert_eq!(pick, "shipping");
    // `B` and ` B` both spell the second label; `a` spells the first. The
    // non-label tokens (`**`, `The`) carry no mass.
    let b = (-0.06122_f64).exp() + (-7.1083_f64).exp();
    let a = (-2.8541_f64).exp() + (-10.002_f64).exp();
    let shipping = b / (a + b);
    assert!((probabilities[1].probability - shipping).abs() < 1e-12);
    // Two options: confidence is |2p - 1|, not the pick's probability.
    assert!((confidence.unwrap() - (2.0 * shipping - 1.0)).abs() < 1e-12);
    assert!((probabilities[0].probability + probabilities[1].probability - 1.0).abs() < 1e-12);
    assert_eq!(probabilities[0].value, "billing");

    let requests = complete.requests();
    assert_eq!(requests[0].0, "chat");
    let body = &requests[0].1;
    assert_eq!(body["logprobs"], true);
    assert_eq!(body["top_logprobs"], 20);
    assert_eq!(body["max_tokens"], 1);
    assert_eq!(body["stream"], false);
    let prompt = body["messages"][1]["content"].as_str().unwrap();
    assert!(prompt.contains("A. billing\nB. shipping"), "{prompt}");
}

fn vllm_reply_with_top(tokens: &[(&str, f64)]) -> CompletionReply {
    vllm_reply_with_usage(tokens, json!({"prompt_tokens": 10, "completion_tokens": 1}))
}

fn vllm_reply_with_usage(tokens: &[(&str, f64)], usage: Value) -> CompletionReply {
    let top: Vec<Value> = tokens
        .iter()
        .map(|(token, logprob)| json!({"token": token, "logprob": logprob}))
        .collect();
    chat_reply(
        &json!({
            "model": "qwen3",
            "choices": [{
                "message": {"role": "assistant", "content": tokens[0].0},
                "logprobs": {"content": [{"token": tokens[0].0, "logprob": tokens[0].1,
                                            "top_logprobs": top}]}
            }],
            "usage": usage
        })
        .to_string(),
    )
}

/// OpenRouter reports a prompt's cache reads inside it; over a call of one
/// request per question they add up as the prompts do. A request that does
/// not report them leaves them unreported, and a reported zero stays zero.
#[test]
fn logprobs_report_the_cached_part_of_every_prompt() {
    let yes = [("Yes", -0.2), ("No", -2.0)];
    let cached_of = |usages: [Value; 2]| {
        let [first, second] = usages;
        let complete = Scripted::answering(vec![
            vllm_reply_with_usage(&yes, first),
            vllm_reply_with_usage(&yes, second),
        ]);
        let route = logprobs_route();
        let questions = [predicate("urgent"), predicate("bug")];
        let decision = decide(&complete, call(&route, &questions)).unwrap();
        assert_eq!(decision.input_tokens(), Some(3000));
        assert_eq!(
            decision.cost_usd(),
            None,
            "the door prices from the catalog"
        );
        decision.cached_input_tokens()
    };
    let usage = |cached: Option<i64>| match cached {
        Some(cached) => json!({"prompt_tokens": 1500, "completion_tokens": 1,
                               "prompt_tokens_details": {"cached_tokens": cached},
                               "cost": 0.001}),
        None => json!({"prompt_tokens": 1500, "completion_tokens": 1, "cost": 0.001}),
    };
    assert_eq!(cached_of([usage(Some(0)), usage(Some(1024))]), Some(1024));
    assert_eq!(cached_of([usage(None), usage(None)]), None);
    assert_eq!(cached_of([usage(Some(0)), usage(Some(0))]), Some(0));
}

/// Requests that report unevenly are each priced on what they measured: a
/// cache read one request reported stays a cache read, the totals sum what
/// was reported, and the decision reads back from its record unchanged.
#[test]
fn logprobs_requests_reporting_unevenly_keep_their_own_split() {
    let yes = [("Yes", -0.2), ("No", -2.0)];
    let decide_with = |first: Value, second: Value| {
        let complete = Scripted::answering(vec![
            vllm_reply_with_usage(&yes, first),
            vllm_reply_with_usage(&yes, second),
        ]);
        let route = logprobs_route();
        let questions = [predicate("urgent"), predicate("bug")];
        let decision = decide(&complete, call(&route, &questions)).unwrap();
        let back: cairn_domain::decision::Decision =
            serde_json::from_value(serde_json::to_value(&decision).unwrap()).unwrap();
        assert_eq!(back, decision);
        decision
    };
    let partial = decide_with(
        json!({"prompt_tokens": 100, "completion_tokens": 1}),
        json!({"completion_tokens": 1, "prompt_tokens_details": {"cached_tokens": 60}}),
    );
    use cairn_models_types::usage::{BillingUnit, Charge};
    let input = |decision: &cairn_domain::decision::Decision| {
        decision.usage.quantity(Charge::Input, BillingUnit::Tokens)
    };
    assert_eq!(partial.input_tokens(), Some(100));
    assert_eq!(partial.cached_input_tokens(), Some(60));
    assert_eq!(input(&partial), Some(100));

    let mixed_cache = decide_with(
        json!({"prompt_tokens": 100, "completion_tokens": 1,
               "prompt_tokens_details": {"cached_tokens": 40}}),
        json!({"prompt_tokens": 100, "completion_tokens": 1}),
    );
    assert_eq!(mixed_cache.input_tokens(), Some(200));
    assert_eq!(mixed_cache.cached_input_tokens(), Some(40));
    assert_eq!(input(&mixed_cache), Some(160));
}

/// A chat reply's cache writes stay on the input meter, as every decision's
/// are, so the decision reads back from its record with the meters it was
/// priced on.
#[test]
fn logprobs_cache_writes_are_priced_as_input_and_survive_the_record() {
    let complete = Scripted::answering(vec![vllm_reply_with_usage(
        &[("Yes", -0.2), ("No", -2.0)],
        json!({"prompt_tokens": 194, "completion_tokens": 1,
               "prompt_tokens_details": {"cached_tokens": 60, "cache_write_tokens": 100}}),
    )]);
    let route = logprobs_route();
    let questions = [predicate("urgent")];
    let decision = decide(&complete, call(&route, &questions)).unwrap();
    let tokens = |charge| {
        decision
            .usage
            .quantity(charge, cairn_models_types::usage::BillingUnit::Tokens)
    };
    use cairn_models_types::usage::Charge;
    assert_eq!(decision.input_tokens(), Some(194));
    assert_eq!(decision.cached_input_tokens(), Some(60));
    assert_eq!(tokens(Charge::Input), Some(134));
    assert_eq!(tokens(Charge::CacheWrite), None);
    let back: cairn_domain::decision::Decision =
        serde_json::from_value(serde_json::to_value(&decision).unwrap()).unwrap();
    assert_eq!(back, decision);
}

#[test]
fn logprobs_measure_predicates_and_scores_one_request_per_question() {
    let complete = Scripted::answering(vec![
        vllm_reply_with_top(&[("Yes", -0.2), (" yes", -3.0), ("No", -2.0)]),
        vllm_reply_with_top(&[("C", -0.1), ("B", -2.5), ("Hmm", -4.0)]),
    ]);
    let route = logprobs_route();
    let questions = [
        predicate("urgent"),
        score("severity", &["low", "mid", "high"]),
    ];
    let decision = decide(&complete, call(&route, &questions)).unwrap();
    assert_eq!(complete.requests().len(), 2);
    assert_eq!(decision.input_tokens(), Some(20));

    let DecisionAnswer::Predicate {
        probability_yes,
        measured_by,
        ..
    } = &decision.answers[0]
    else {
        panic!("expected a predicate");
    };
    let yes = (-0.2_f64).exp() + (-3.0_f64).exp();
    let no = (-2.0_f64).exp();
    assert!((probability_yes - yes / (yes + no)).abs() < 1e-12);
    assert_eq!(*measured_by, MeasuredBy::Logprobs);

    let DecisionAnswer::Score { score, pick, .. } = &decision.answers[1] else {
        panic!("expected a score");
    };
    assert_eq!(pick, "high");
    let c = (-0.1_f64).exp();
    let b = (-2.5_f64).exp();
    assert!((score - (b + 2.0 * c) / (b + c)).abs() < 1e-12);
}

/// The confidence each route reports for `probabilities` over `question`: the
/// native route with the provider's `confidence` omitted, and the logprobs
/// route with one label per nonzero probability. An option with probability 0
/// is left out of both replies, as a provider or a server may do.
fn confidence_by_route(question: &DecisionQuestion, probabilities: &[f64]) -> (f64, f64) {
    let values = question.answer_values();
    let native_answer = match &question.kind {
        QuestionKind::Choice { .. } => {
            let pick = probabilities
                .iter()
                .enumerate()
                .max_by(|a, b| a.1.total_cmp(b.1))
                .map(|(index, _)| values[index])
                .unwrap();
            json!({"type": "choice", "name": question.name, "choice": pick,
                   "probabilities": values.iter().zip(probabilities)
                       .filter(|(_, p)| **p > 0.0)
                       .map(|(value, p)| json!({"value": value, "probability": p}))
                       .collect::<Vec<_>>()})
        }
        QuestionKind::Score { .. } => {
            json!({"type": "score", "name": question.name,
                   "score": probabilities.iter().enumerate().map(|(i, p)| i as f64 * p).sum::<f64>(),
                   "probabilities": probabilities.iter().enumerate()
                       .filter(|(_, p)| **p > 0.0)
                       .map(|(i, p)| json!({"value": i, "probability": p}))
                       .collect::<Vec<_>>()})
        }
        QuestionKind::Predicate => unreachable!("a predicate carries no confidence field"),
    };
    let complete = Scripted::answering(vec![decisions_reply(json!({"answers": [native_answer]}))]);
    let route = native_route();
    let native = decide(&complete, call(&route, std::slice::from_ref(question))).unwrap();

    // The generated token must be the top label, so it leads the list.
    let mut labelled: Vec<(String, f64)> = probabilities
        .iter()
        .enumerate()
        .filter(|(_, p)| **p > 0.0)
        .map(|(index, p)| (char::from(b'A' + index as u8).to_string(), p.ln()))
        .collect();
    labelled.sort_by(|a, b| b.1.total_cmp(&a.1));
    let top: Vec<(&str, f64)> = labelled.iter().map(|(t, l)| (t.as_str(), *l)).collect();
    let complete = Scripted::answering(vec![vllm_reply_with_top(&top)]);
    let route = logprobs_route();
    let logprobs = decide(&complete, call(&route, std::slice::from_ref(question))).unwrap();

    (
        native.answers[0].confidence().expect("native fallback"),
        logprobs.answers[0].confidence().expect("logprobs"),
    )
}

/// Both routes compute confidence by the one shared formula, over the
/// question's declared options and levels, and land on the providers' own
/// published values (OpenAI's Decisions guide: 0.93 and 0.55).
#[test]
fn both_routes_compute_the_providers_confidence_from_identical_probabilities() {
    let department = choice("department", &["billing", "technical", "shipping", "other"]);
    let severity = score("severity", &["cosmetic", "workaround", "blocked"]);
    for (question, probabilities, published) in [
        (&department, vec![0.95, 0.02, 0.01, 0.02], Some(0.93)),
        (&severity, vec![0.1, 0.7, 0.2], Some(0.55)),
        // Two of four options returned: the even split is still a quarter,
        // so confidence is (0.6 - 0.25) / 0.75, not the two-option 0.2.
        (&department, vec![0.6, 0.4, 0.0, 0.0], None),
        // A level the reply leaves out is 0, still a level away.
        (&severity, vec![0.5, 0.0, 0.5], None),
        // A tied peak: both routes pick the first, so both report 0, where
        // picking the second would report 0.1.
        (&severity, vec![0.4, 0.4, 0.2], None),
    ] {
        let (native, logprobs) = confidence_by_route(question, &probabilities);
        assert!(
            (native - logprobs).abs() < 1e-9,
            "{probabilities:?}: native {native}, logprobs {logprobs}"
        );
        if let Some(published) = published {
            assert_eq!(
                (native * 100.0).round() / 100.0,
                published,
                "{probabilities:?}"
            );
        }
    }
    let (native, _) = confidence_by_route(&department, &[0.6, 0.4, 0.0, 0.0]);
    assert!((native - 0.35 / 0.75).abs() < 1e-9, "{native}");
    let (native, _) = confidence_by_route(&severity, &[0.5, 0.0, 0.5]);
    assert!(native.abs() < 1e-9, "{native}");
    let (native, _) = confidence_by_route(&severity, &[0.4, 0.4, 0.2]);
    assert!(native.abs() < 1e-9, "{native}");
}

/// A native reply may list levels in any order; the pick and its confidence
/// come from the declared order, so a tie still breaks to the first level.
#[test]
fn a_native_score_breaks_a_tie_by_declared_level_whatever_the_wire_order() {
    let complete = Scripted::answering(vec![decisions_reply(json!({"answers": [
        {"type": "score", "name": "severity", "score": 0.8,
         "probabilities": [{"value": 2, "probability": 0.2},
                           {"value": 1, "probability": 0.4},
                           {"value": 0, "probability": 0.4}]}
    ]}))]);
    let route = native_route();
    let questions = [score("severity", &["low", "mid", "high"])];
    let decision = decide(&complete, call(&route, &questions)).unwrap();
    assert_eq!(decision.answers[0].pick(), Some("low"));
    assert!(decision.answers[0].confidence().unwrap().abs() < 1e-9);
}

/// Never fabricate: a reply without logprobs means the offer cannot decide.
#[test]
fn a_reply_without_logprobs_refuses_instead_of_answering() {
    for reply in [
        json!({"model": "m", "choices": [{"message": {"role": "assistant", "content": "A"}}]}),
        // The chosen token alone is not a distribution.
        json!({"model": "m", "choices": [{"message": {"role": "assistant", "content": "A"},
               "logprobs": {"content": [{"token": "A", "logprob": -0.1, "top_logprobs": []}]}}]}),
    ] {
        let complete = Scripted::answering(vec![chat_reply(&reply.to_string())]);
        let route = logprobs_route();
        let questions = [choice("queue", &["billing", "shipping"])];
        let error = decide(&complete, call(&route, &questions)).unwrap_err();
        assert_eq!(
            error,
            DecideError::NoLogprobs {
                provider: "Sparks".into(),
                model: "m".into()
            }
        );
    }
}

/// A thinking model on Ollama generates the start of its reasoning, and label
/// `A` sits far down its alternatives (logprob -16) with `B` absent.
/// Renormalizing that tail once reported `yes` at confidence 1.0 for an issue
/// whose answer is plainly `no`; the reply is refused instead.
const OLLAMA_REASONING_FIRST: &str = include_str!("testdata/ollama_reasoning_first.json");

#[test]
fn a_reasoning_token_is_not_an_answer_even_with_a_label_in_its_tail() {
    let complete = Scripted::answering(vec![chat_reply(OLLAMA_REASONING_FIRST)]);
    let route = logprobs_route();
    let questions = [choice("route", &["yes", "no"])];
    let error = decide(&complete, call(&route, &questions)).unwrap_err();
    assert_eq!(
        error,
        DecideError::NotAnswering {
            provider: "Sparks".into(),
            model: "m".into(),
            began: "The".into(),
        }
    );
    let body = &complete.requests()[0].1;
    assert_eq!(body["reasoning_effort"], "none");
    assert_eq!(body["chat_template_kwargs"]["enable_thinking"], false);
}

#[test]
fn a_generated_token_that_is_no_label_is_not_an_answer() {
    // gpt-oss on Ollama always opens a harmony channel first.
    let complete = Scripted::answering(vec![vllm_reply_with_top(&[
        ("<|channel|>", -0.0001),
        ("B", -9.0),
        ("A", -12.0),
    ])]);
    let route = logprobs_route();
    let questions = [choice("queue", &["billing", "shipping"])];
    let error = decide(&complete, call(&route, &questions)).unwrap_err();
    assert!(
        matches!(&error, DecideError::NotAnswering { began, .. } if began == "<|channel|>"),
        "{error}"
    );
}

#[test]
fn more_options_than_logprobs_can_see_is_unmeasurable() {
    let values: Vec<String> = (0..21).map(|index| format!("o{index}")).collect();
    let values: Vec<&str> = values.iter().map(String::as_str).collect();
    let route = logprobs_route();
    let questions = [choice("wide", &values)];
    let complete = Scripted::default();
    let error = decide(&complete, call(&route, &questions)).unwrap_err();
    assert!(
        matches!(&error, DecideError::Unmeasurable(text) if text.contains("at most 20")),
        "{error}"
    );
    assert!(complete.requests().is_empty());
}

#[test]
fn malformed_questions_are_refused_before_any_request() {
    let route = native_route();
    let questions = [predicate("same"), predicate("same")];
    let complete = Scripted::default();
    let error = decide(&complete, call(&route, &questions)).unwrap_err();
    assert!(
        matches!(&error, DecideError::InvalidQuestions(problems) if problems[0].contains("used twice")),
        "{error}"
    );
    assert!(complete.requests().is_empty());
}

#[test]
fn the_routes_name_their_method_and_family() {
    assert_eq!(native_route().measured_by(), MeasuredBy::Native);
    assert_eq!(systemone_route().measured_by(), MeasuredBy::Native);
    assert_eq!(
        systemone_route_measured(MeasuredBy::Logprobs).measured_by(),
        MeasuredBy::Logprobs
    );
    assert_eq!(logprobs_route().measured_by(), MeasuredBy::Logprobs);
    assert_eq!(systemone_route().completion_wire().wire(), Wire::SystemOne);
    assert_eq!(
        native_route().completion_wire().wire(),
        Wire::OpenAiDecisions
    );
    assert_eq!(
        logprobs_route().completion_wire().wire(),
        Wire::OpenAiChatCompletions
    );
}
