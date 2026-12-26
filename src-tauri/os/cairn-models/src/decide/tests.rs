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

#[derive(Default)]
struct Scripted {
    replies: Mutex<VecDeque<Result<CompletionReply, CompletionError>>>,
    requests: Mutex<Vec<(&'static str, Value)>>,
    delay: Option<Duration>,
}

impl Scripted {
    fn answering(replies: Vec<CompletionReply>) -> Self {
        Self::replying(replies.into_iter().map(Ok).collect())
    }

    fn replying(replies: Vec<Result<CompletionReply, CompletionError>>) -> Self {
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
        if let Some(delay) = self.delay {
            std::thread::sleep(delay);
        }
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("an unscripted request")
    }
}

fn native_route() -> DecisionRoute {
    DecisionRoute::Native(DecisionsEndpoint {
        provider_name: "Gateway".into(),
        backend_key: "custom:acc_gateway".into(),
        url: "http://gateway/v1/decisions".into(),
        headers: vec![],
        context_limits: None,
        connect_timeout: None,
        extras: Default::default(),
        withdrawal: None,
    })
}

fn systemone_route() -> DecisionRoute {
    systemone_route_measured(MeasuredBy::Native)
}

fn systemone_route_measured(measured_by: MeasuredBy) -> DecisionRoute {
    DecisionRoute::SystemOne {
        packers: Vec::new(),
        endpoint: DecisionsEndpoint {
            provider_name: "OpenRouter".into(),
            backend_key: "openrouter".into(),
            url: "https://openrouter.ai/api/alpha/decisions".into(),
            headers: vec![],
            context_limits: None,
            connect_timeout: None,
            extras: Default::default(),
            withdrawal: None,
        },
        capabilities: cairn_models_types::decision::DecideCapabilities::measured(measured_by),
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
        adapter: None,
        name: name.into(),
        instructions: format!("{name}?"),
        kind: QuestionKind::Predicate,
    }
}

fn score(name: &str, labels: &[&str]) -> DecisionQuestion {
    DecisionQuestion {
        adapter: None,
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
    DecisionCall::new(
        route,
        "m",
        "The package arrived broken.",
        questions,
        Duration::from_secs(5),
    )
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
    assert!(decision
        .answers
        .iter()
        .all(|answer| answer.legal_mass().is_none()));

    assert_eq!(decision.provider, "custom:acc_gateway");
    assert_eq!(decision.model, "openai/gpt-6-luna-decisions");
    assert_eq!(decision.input_tokens(), Some(96));
    assert!(decision
        .answers
        .iter()
        .all(|answer| answer.measured_by() == MeasuredBy::Native));
    assert_eq!(decision.answers[0].pick(), Some("yes"));
    assert_eq!(decision.answers[1].pick(), Some("shipping"));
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

#[test]
fn systemone_answers_are_matched_by_name_and_keep_confidence_and_cost() {
    // WHY: OpenRouter's documented reply, verbatim; change it only to follow their docs.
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
            legal_mass: None,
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

#[test]
fn systemone_preserves_valid_legal_mass_without_using_it_as_confidence() {
    let route = systemone_route();
    let questions = [
        predicate("urgent"),
        choice("team", &["payments", "frontend"]),
        score("severity", &["low", "high"]),
    ];
    for (mass, expected) in [
        (0.0, Some(0.0)),
        (0.75, Some(0.75)),
        (1.0, Some(1.0)),
        (-0.1, None),
        (1.1, None),
    ] {
        let complete = Scripted::answering(vec![systemone_reply(json!({
            "answers": {
                "urgent": {"type": "noul", "noul": 0.9, "legal_mass": mass},
                "team": {"type": "choice", "choice": "payments", "confidence": 0.5, "legal_mass": mass},
                "severity": {"type": "score", "score": 0.8, "legal_mass": mass}
            }
        }))]);
        let decision = decide(&complete, call(&route, &questions)).unwrap();
        assert!(decision
            .answers
            .iter()
            .all(|answer| answer.legal_mass() == expected));
        assert_eq!(decision.answers[0].pick(), Some("yes"));
        assert_eq!(decision.answers[1].confidence(), Some(0.5));
        assert_eq!(decision.answers[2].pick(), Some("high"));
    }
}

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
    // WHY: TypeSafe documents 0.76 as this distribution's confidence.
    let confidence = decision.answers[0].confidence().unwrap();
    assert!((confidence - 0.76).abs() < 1e-9, "{confidence}");
    assert_eq!(decision.answers[1].pick(), Some("workaround"));
    assert!(decision.answers[1].confidence().is_some());
}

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
            (
                "fine".to_string(),
                SystemOneAnswer::Noul {
                    noul: 0.8,
                    legal_mass: None,
                },
            ),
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
    let b = (-0.06122_f64).exp() + (-7.1083_f64).exp();
    let a = (-2.8541_f64).exp() + (-10.002_f64).exp();
    assert!(a + b < 1.0);
    assert!((decision.answers[0].legal_mass().unwrap() - (a + b)).abs() < 1e-12);
    let shipping = b / (a + b);
    assert!((probabilities[1].probability - shipping).abs() < 1e-12);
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
            Some(0.002),
            "both requests stated 0.001"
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

#[test]
fn logprobs_state_a_cost_only_when_every_request_stated_one() {
    let cost_of = |costs: [Option<f64>; 2]| {
        let replies = costs
            .into_iter()
            .map(|cost| {
                let mut usage = json!({"prompt_tokens": 100, "completion_tokens": 1});
                if let Some(cost) = cost {
                    usage["cost"] = json!(cost);
                }
                vllm_reply_with_usage(&[("Yes", -0.2), ("No", -2.0)], usage)
            })
            .collect();
        let complete = Scripted::answering(replies);
        let route = logprobs_route();
        let questions = [predicate("urgent"), predicate("bug")];
        let decision = decide(&complete, call(&route, &questions)).unwrap();
        assert_eq!(decision.input_tokens(), Some(200));
        decision.cost_usd()
    };
    assert_eq!(cost_of([Some(0.25), Some(0.5)]), Some(0.75));
    assert_eq!(cost_of([None, Some(0.5)]), None);
    assert_eq!(cost_of([Some(0.25), None]), None);
    assert_eq!(cost_of([None, None]), None);
    assert_eq!(cost_of([Some(0.0), Some(0.0)]), Some(0.0));
}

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
    assert!(yes + no > 1.0);
    assert_eq!(decision.answers[0].legal_mass(), Some(1.0));
    assert!((probability_yes - yes / (yes + no)).abs() < 1e-12);
    assert_eq!(*measured_by, MeasuredBy::Logprobs);

    let DecisionAnswer::Score { score, pick, .. } = &decision.answers[1] else {
        panic!("expected a score");
    };
    assert_eq!(pick, "high");
    let c = (-0.1_f64).exp();
    let b = (-2.5_f64).exp();
    assert!((decision.answers[1].legal_mass().unwrap() - (b + c)).abs() < 1e-12);
    assert!((score - (b + 2.0 * c) / (b + c)).abs() < 1e-12);
}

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

#[test]
fn both_routes_compute_the_providers_confidence_from_identical_probabilities() {
    let department = choice("department", &["billing", "technical", "shipping", "other"]);
    let severity = score("severity", &["cosmetic", "workaround", "blocked"]);
    for (question, probabilities, published) in [
        (&department, vec![0.95, 0.02, 0.01, 0.02], Some(0.93)),
        (&severity, vec![0.1, 0.7, 0.2], Some(0.55)),
        (&department, vec![0.6, 0.4, 0.0, 0.0], None),
        (&severity, vec![0.5, 0.0, 0.5], None),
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

#[test]
fn a_reply_without_logprobs_refuses_instead_of_answering() {
    for reply in [
        json!({"model": "m", "choices": [{"message": {"role": "assistant", "content": "A"}}]}),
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

fn omlx_route() -> DecisionRoute {
    DecisionRoute::SystemOne {
        packers: Vec::new(),
        endpoint: DecisionsEndpoint {
            provider_name: "Cairn inference".into(),
            backend_key: "inference".into(),
            url: "http://10.20.20.42:8000/v1/systemone".into(),
            headers: vec![],
            context_limits: None,
            connect_timeout: None,
            extras: Default::default(),
            withdrawal: None,
        },
        capabilities: cairn_models_types::decision::DecideCapabilities {
            supports_segments: true,
            supports_images: true,
            supports_post_context_adapters: true,
            segment_codecs: vec!["codec-a".into(), "codec-b".into()],
            segment_frames: vec!["frame/1".into(), "frame/2".into()],
            ..cairn_models_types::decision::DecideCapabilities::measured(MeasuredBy::Logprobs)
        },
    }
}

fn built(id: &str) -> Result<CompletionReply, CompletionError> {
    Ok(CompletionReply::Segment(
        serde_json::from_value(json!({"segment": id, "tokens": 10, "bytes": 40, "built": true}))
            .unwrap(),
    ))
}

fn checked(present: &[&str], missing: &[&str]) -> Result<CompletionReply, CompletionError> {
    Ok(CompletionReply::SegmentCheck(
        crate::wire::systemone::segments::SegmentCheckReply {
            present: present.iter().map(|id| id.to_string()).collect(),
            missing: missing.iter().map(|id| id.to_string()).collect(),
            hits: present.len() as u64,
            total: (present.len() + missing.len()) as u64,
        },
    ))
}

fn answered(input_tokens: i64, cached: i64) -> Result<CompletionReply, CompletionError> {
    Ok(systemone_reply(json!({
        "answers": {"damaged": {"type": "noul", "noul": 0.9}},
        "usage": {"input_tokens": input_tokens, "cached_tokens": cached}
    })))
}

fn evicted(ids: &[&str]) -> Result<CompletionReply, CompletionError> {
    Err(CompletionError::SegmentsMissing {
        missing: ids.iter().map(|id| id.to_string()).collect(),
        usage: None,
    })
}

fn sources() -> Vec<cairn_domain::decision::SegmentSource> {
    [("src/a.rs", "fn a() {}"), ("src/b.rs", "fn b() {}")]
        .into_iter()
        .map(|(path, content)| cairn_domain::decision::SegmentSource {
            content: content.into(),
            path: path.into(),
        })
        .collect()
}

fn families(complete: &Scripted) -> Vec<&'static str> {
    complete
        .requests()
        .into_iter()
        .map(|(family, _)| family)
        .collect()
}

#[test]
fn segments_are_built_once_and_reused_by_id() {
    let route = omlx_route();
    let mut questions = [predicate("damaged")];
    questions[0].adapter = Some("severity-v1".into());
    let segments = sources();
    let images = vec!["data:image/png;base64,QQ==".to_string()];
    let ids = super::segments::SegmentIds::default();
    let complete = Scripted::replying(vec![
        built("seg-a"),
        built("seg-b"),
        answered(500, 0),
        answered(500, 480),
    ]);
    for _ in 0..2 {
        decide(
            &complete,
            DecisionCall {
                segments: &segments,
                images: &images,
                adapter: Some("triage-v2"),
                segment_ids: Some(&ids),
                ..call(&route, &questions)
            },
        )
        .unwrap();
    }
    assert_eq!(
        families(&complete),
        [
            "systemone-segments",
            "systemone-segments",
            "systemone",
            "systemone"
        ]
    );
    let requests = complete.requests();
    assert_eq!(
        requests[0].1,
        json!({"model": "m", "content": "fn a() {}", "path": "src/a.rs"})
    );
    for (_, body) in [&requests[2], &requests[3]] {
        assert_eq!(
            body["state"],
            json!({"segments": ["seg-a", "seg-b"], "text": "The package arrived broken."})
        );
        assert_eq!(body["images"], json!(["data:image/png;base64,QQ=="]));
        assert_eq!(body["adapter"], "triage-v2");
        assert_eq!(body["questions"]["damaged"]["adapter"], "severity-v1");
    }
    assert_eq!(ids.len(), 2);
}

#[test]
fn restored_segment_ids_are_checked_without_uploading() {
    let route = omlx_route();
    let questions = [predicate("damaged")];
    let segments = sources();
    let dir = tempfile::tempdir().unwrap();
    let initial = super::segments::SegmentIds::with_directory(dir.path().to_owned());
    initial.restore("m").unwrap();
    let cold = Scripted::replying(vec![built("seg-a"), built("seg-b"), answered(1, 0)]);
    let stats = std::cell::Cell::default();
    let ask = |wire: &Scripted, ids: &super::segments::SegmentIds| {
        decide(
            wire,
            DecisionCall {
                segments: &segments,
                segment_ids: Some(ids),
                segment_stats: Some(&stats),
                ..call(&route, &questions)
            },
        )
    };
    ask(&cold, &initial).unwrap();
    assert_eq!(stats.take().built, 2);
    initial.persist("m").unwrap();

    let restored = super::segments::SegmentIds::with_directory(dir.path().to_owned());
    restored.restore("m").unwrap();
    let offline = Scripted::replying(vec![Err(CompletionError::Timeout)]);
    assert!(ask(&offline, &restored).is_err());
    assert_eq!(families(&offline), ["systemone-segments-check"]);
    assert_eq!(restored.len(), 2);
    assert_eq!(stats.take().built, 0);

    let malformed = Scripted::replying(vec![checked(&["seg-a"], &[])]);
    assert!(ask(&malformed, &restored).is_err());
    assert_eq!(families(&malformed), ["systemone-segments-check"]);
    assert_eq!(restored.len(), 2);

    let warm = Scripted::replying(vec![checked(&["seg-a", "seg-b"], &[]), answered(1, 0)]);
    ask(&warm, &restored).unwrap();
    assert_eq!(families(&warm), ["systemone-segments-check", "systemone"]);
    assert_eq!(
        warm.requests()[0].1,
        json!({"model": "m", "segments": ["seg-a", "seg-b"]})
    );
    assert_eq!(stats.get().checked_hits, 2);
    assert_eq!(stats.take().built, 0);

    let fresh = Scripted::replying(vec![answered(1, 0)]);
    ask(&fresh, &restored).unwrap();
    assert_eq!(stats.take().checked_hits, 2);

    let expired = restored.with_confirmation_window(Duration::ZERO);
    let rechecked = Scripted::replying(vec![checked(&["seg-a", "seg-b"], &[]), answered(1, 0)]);
    ask(&rechecked, &expired).unwrap();
    assert_eq!(
        families(&rechecked),
        ["systemone-segments-check", "systemone"]
    );
}

#[test]
fn one_content_is_a_separate_segment_under_each_codec_and_frame() {
    let route = omlx_route();
    let questions = [predicate("damaged")];
    let segments = &sources()[..1];
    let ids = super::segments::SegmentIds::default().with_confirmation_window(Duration::ZERO);
    let formats = [
        (None, None),
        (Some("codec-a"), Some("frame/1")),
        (Some("codec-b"), Some("frame/1")),
        (Some("codec-a"), Some("frame/2")),
    ];
    let ask = |complete: &Scripted, (segment_codec, segment_frame)| {
        decide(
            complete,
            DecisionCall {
                segments,
                segment_codec,
                segment_frame,
                segment_ids: Some(&ids),
                ..call(&route, &questions)
            },
        )
        .unwrap();
    };
    for (index, format) in formats.into_iter().enumerate() {
        let id = format!("seg-{index}");
        let complete = Scripted::replying(vec![built(&id), answered(1, 0)]);
        ask(&complete, format);
        let requests = complete.requests();
        let mut build = json!({"model": "m", "content": "fn a() {}", "path": "src/a.rs"});
        let mut state = json!({"segments": [id], "text": "The package arrived broken."});
        if let (Some(codec), Some(frame)) = format {
            build["codec"] = json!(codec);
            build["frame"] = json!(frame);
            state["frame"] = json!(frame);
        }
        assert_eq!(requests[0].1, build);
        assert_eq!(requests[1].1["state"], state);
    }
    assert_eq!(ids.len(), formats.len());

    let evicting = Scripted::replying(vec![
        checked(&[], &["seg-1"]),
        built("seg-1b"),
        answered(1, 0),
    ]);
    ask(&evicting, formats[1]);
    assert_eq!(evicting.requests()[1].1["codec"], "codec-a");
    for (index, id) in ["seg-0", "seg-1b", "seg-2", "seg-3"]
        .into_iter()
        .enumerate()
    {
        let complete = Scripted::replying(vec![checked(&[id], &[]), answered(1, 0)]);
        ask(&complete, formats[index]);
        assert_eq!(complete.requests()[1].1["state"]["segments"], json!([id]));
    }
}

#[test]
fn segments_are_checked_through_the_completion_seam() {
    let DecisionRoute::SystemOne { endpoint, .. } = omlx_route() else {
        unreachable!()
    };
    let target = super::segments::SegmentTarget {
        endpoint: &endpoint,
        packers: &[],
        model: "m",
        codec: Some("codec-a"),
        frame: Some("frame/1"),
    };
    let check = |reply| {
        let complete = Scripted::answering(vec![reply]);
        let result = super::segments::check_segments(
            &complete,
            target,
            &["seg-a".to_string(), "seg-b".to_string()],
            Duration::from_secs(5),
        );
        (result, complete.requests())
    };
    let (reply, requests) = check(CompletionReply::SegmentCheck(
        serde_json::from_value(
            json!({"present": ["seg-a"], "missing": ["seg-b"], "hits": 1, "total": 2}),
        )
        .unwrap(),
    ));
    assert_eq!(reply.unwrap().missing, ["seg-b"]);
    assert_eq!(
        requests,
        [(
            "systemone-segments-check",
            json!({"model": "m", "segments": ["seg-a", "seg-b"], "frame": "frame/1"})
        )]
    );
    let (mismatched, _) = check(built("seg-a").unwrap());
    assert!(matches!(
        mismatched,
        Err(CompletionError::InvalidResponse(_))
    ));
}

#[test]
fn a_mount_with_one_rebuild_invalidates_the_final_eviction_without_resending() {
    let DecisionRoute::SystemOne { endpoint, .. } = omlx_route() else {
        unreachable!()
    };
    let ids = super::segments::SegmentIds::default();
    let sources = sources();
    let complete = Scripted::replying(vec![built("first"), built("rebuilt")]);
    let mut attempted = Vec::new();
    let result = super::segments::SegmentMount {
        target: super::segments::SegmentTarget {
            endpoint: &endpoint,
            packers: &[],
            model: "m",
            codec: None,
            frame: None,
        },
        sources: &sources[..1],
        ids: &ids,
        max_rebuilds: 1,
    }
    .send(
        &complete,
        &|| Ok(Duration::from_secs(5)),
        |_| {},
        |_| {},
        |mounted| {
            attempted.push(mounted[0].clone());
            Err::<(), _>(CompletionError::SegmentsMissing {
                missing: mounted.to_vec(),
                usage: None,
            })
        },
    );
    assert!(matches!(result, Err(CompletionError::Upstream(_))));
    assert_eq!(attempted, ["first", "rebuilt"]);
    assert_eq!(families(&complete), ["systemone-segments"; 2]);
    assert!(ids.is_empty());
}

#[test]
fn an_evicted_segment_is_rebuilt_alone_and_the_decision_resent() {
    let route = omlx_route();
    let questions = [predicate("damaged")];
    let segments = sources();
    let complete = Scripted::replying(vec![
        built("seg-a"),
        built("seg-b"),
        evicted(&["seg-b"]),
        checked(&["seg-a"], &[]),
        built("seg-b2"),
        answered(500, 120),
    ]);
    let decision = decide(
        &complete,
        DecisionCall {
            segments: &segments,
            ..call(&route, &questions)
        },
    )
    .unwrap();
    assert_eq!(
        families(&complete),
        [
            "systemone-segments",
            "systemone-segments",
            "systemone",
            "systemone-segments-check",
            "systemone-segments",
            "systemone"
        ]
    );
    let requests = complete.requests();
    assert_eq!(requests[4].1["path"], "src/b.rs");
    assert_eq!(
        requests[5].1["state"]["segments"],
        json!(["seg-a", "seg-b2"])
    );
    assert_eq!(decision.input_tokens(), Some(500));
    assert_eq!(decision.answers[0].pick(), Some("yes"));
}

#[test]
fn repeated_evictions_fail_after_two_rebuilds() {
    let route = omlx_route();
    let questions = [predicate("damaged")];
    let segments = sources();
    let complete = Scripted::replying(vec![
        built("seg-a"),
        built("seg-b"),
        evicted(&[]),
        built("seg-a"),
        built("seg-b"),
        evicted(&["seg-a"]),
        checked(&["seg-b"], &[]),
        built("seg-a"),
        evicted(&["seg-a"]),
    ]);
    let error = decide(
        &complete,
        DecisionCall {
            segments: &segments,
            ..call(&route, &questions)
        },
    )
    .unwrap_err();
    assert_eq!(complete.requests().len(), 9);
    assert_eq!(
        error.to_string(),
        "completion provider failed: Cairn inference evicted segments seg-a again after 2 rebuilds"
    );
}

#[test]
fn inputs_a_route_does_not_declare_are_refused_before_sending() {
    let questions = [predicate("damaged")];
    let segments = sources();
    let images = vec!["data:image/png;base64,QQ==".to_string()];
    let mut adapted = questions.clone();
    adapted[0].adapter = Some("severity-v1".into());
    let systemone = systemone_route();
    let native = native_route();
    let logprobs = logprobs_route();
    let omlx = omlx_route();
    let cases: Vec<(DecisionCall<'_>, &str)> = vec![
        (
            DecisionCall {
                segments: &segments,
                segment_codec: Some("codec-z"),
                ..call(&omlx, &questions)
            },
            "'codec-z' in segmentCodecs (it lists codec-a, codec-b)",
        ),
        (
            DecisionCall {
                segments: &segments,
                segment_frame: Some("frame/9"),
                ..call(&omlx, &questions)
            },
            "'frame/9' in segmentFrames",
        ),
        (
            DecisionCall {
                segments: &segments,
                ..call(&systemone, &questions)
            },
            "supportsSegments",
        ),
        (
            DecisionCall {
                images: &images,
                ..call(&systemone, &questions)
            },
            "supportsImages",
        ),
        (call(&systemone, &adapted), "supportsPostContextAdapters"),
        (
            DecisionCall {
                segments: &segments,
                ..call(&native, &questions)
            },
            "supportsSegments",
        ),
        (
            DecisionCall {
                adapter: Some("triage-v2"),
                ..call(&logprobs, &questions)
            },
            "supportsPostContextAdapters",
        ),
    ];
    for (call, flag) in cases {
        let complete = Scripted::default();
        let error = decide(&complete, call).unwrap_err();
        assert!(matches!(error, DecideError::Unsupported(_)), "{error:?}");
        assert!(error.to_string().contains(flag), "{error}");
        assert!(error.refuses_the_request());
        assert!(complete.requests().is_empty(), "nothing was sent");
    }
    assert!(matches!(
        super::list_adapters(&systemone, Duration::from_secs(1)),
        Err(DecideError::Unsupported(_))
    ));
}

#[test]
fn usage_reported_before_an_eviction_is_metered_with_the_answer() {
    let route = omlx_route();
    let questions = [predicate("damaged")];
    let segments = sources();
    let complete = Scripted::replying(vec![
        built("seg-a"),
        built("seg-b"),
        Err(CompletionError::SegmentsMissing {
            missing: vec!["seg-b".into()],
            usage: Some(
                serde_json::from_value(json!({"input_tokens": 300, "cached_tokens": 200})).unwrap(),
            ),
        }),
        checked(&["seg-a"], &[]),
        built("seg-b2"),
        answered(500, 120),
    ]);
    let decision = decide(
        &complete,
        DecisionCall {
            segments: &segments,
            ..call(&route, &questions)
        },
    )
    .unwrap();
    assert_eq!(decision.input_tokens(), Some(800));
    assert_eq!(decision.cached_input_tokens(), Some(320));
}

#[test]
fn a_deadline_passing_mid_upload_sends_nothing_more() {
    let route = omlx_route();
    let questions = [predicate("damaged")];
    let segments = sources();
    let complete = Scripted {
        delay: Some(Duration::from_millis(80)),
        ..Scripted::replying(vec![built("seg-a"), built("seg-b"), answered(1, 0)])
    };
    let error = decide(
        &complete,
        DecisionCall {
            segments: &segments,
            deadline: Some(std::time::Instant::now() + Duration::from_millis(40)),
            ..call(&route, &questions)
        },
    )
    .unwrap_err();
    assert_eq!(error, DecideError::Completion(CompletionError::Timeout));
    assert_eq!(families(&complete), ["systemone-segments"]);
}

#[test]
fn an_omlx_adapter_404_names_the_missing_adapters() {
    use std::io::{Read, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut request = [0u8; 4096];
        let _ = stream.read(&mut request);
        let body = r#"{"detail":"LoRA adapter not found: bucket-0123456789abcdef, bucket-fedcba9876543210"}"#;
        let _ = write!(
            stream,
            "HTTP/1.1 404 Not Found\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
    });
    let route = DecisionRoute::SystemOne {
        packers: Vec::new(),
        endpoint: DecisionsEndpoint {
            provider_name: "Cairn inference".into(),
            backend_key: "inference".into(),
            url: format!("http://{address}/v1/systemone"),
            headers: Vec::new(),
            context_limits: None,
            connect_timeout: None,
            extras: Default::default(),
            withdrawal: None,
        },
        capabilities: cairn_models_types::decision::DecideCapabilities {
            supports_post_context_adapters: true,
            ..cairn_models_types::decision::DecideCapabilities::measured(MeasuredBy::Native)
        },
    };
    let question = DecisionQuestion {
        name: "gate".into(),
        instructions: "Does this pass?".into(),
        kind: QuestionKind::Predicate,
        adapter: Some("bucket-0123456789abcdef".into()),
    };
    let error = decide(
        &crate::complete::HttpComplete,
        DecisionCall::new(
            &route,
            "Inkling-2-Mini",
            "input",
            std::slice::from_ref(&question),
            Duration::from_secs(5),
        ),
    )
    .unwrap_err();
    assert_eq!(
        super::missing_adapters(&error),
        Some(vec![
            "bucket-0123456789abcdef".to_string(),
            "bucket-fedcba9876543210".to_string()
        ]),
        "{error}"
    );
    let other = DecideError::Completion(CompletionError::Upstream(
        "Cairn inference decision returned HTTP 500: LoRA adapter not found: x".into(),
    ));
    assert_eq!(super::missing_adapters(&other), None);
}
