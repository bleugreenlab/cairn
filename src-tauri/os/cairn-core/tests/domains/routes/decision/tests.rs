use cairn_core::models::decision::DecisionFailure;
use cairn_core::models::decision::{
    Decision, DecisionAnswer, DecisionNode, DecisionOption, DecisionQuestion, MeasuredBy,
    OptionProbability, QuestionKind, Thresholds,
};
use cairn_core::routes::decision::*;
use cairn_core::routes::RouteNodeConfig;
use serde_json::{json, Value};
use std::collections::BTreeMap;

fn listed(name: &str, values: &[&str]) -> DecisionQuestion {
    DecisionQuestion::choice(
        name,
        "Which?",
        values
            .iter()
            .map(|value| DecisionOption::new(*value, None))
            .collect(),
    )
}

fn node(question: DecisionQuestion, native: Option<f64>) -> DecisionNode {
    DecisionNode {
        questions: vec![question],
        models: None,
        thresholds: Thresholds {
            native,
            logprobs: None,
        },
    }
}

fn answered(answer: DecisionAnswer) -> Result<Decision, DecisionFailure> {
    Ok(Decision {
        provider: "custom:x".into(),
        model: "jev".into(),
        answers: vec![answer],
        prompt_tokens: None,
        usage: Default::default(),
    })
}

fn presentation_choice(top_k: u8) -> DecisionQuestion {
    let mut question = listed("thread", &["execution", "devops"]);
    if let QuestionKind::Choice {
        options,
        top_k: count,
        ..
    } = &mut question.kind
    {
        *count = Some(top_k);
        options[0].revision = Some("9f8e7d6c5b4a".into());
        options[1].revision = Some("1a2b3c4d5e6f".into());
    }
    question
}

fn presentation_answer(
    probabilities: &[(&str, f64)],
    confidence: f64,
) -> Result<Decision, DecisionFailure> {
    answered(DecisionAnswer::Choice {
        legal_mass: None,
        name: "thread".into(),
        measured_by: MeasuredBy::Native,
        pick: "devops".into(),
        confidence: Some(confidence),
        probabilities: probabilities
            .iter()
            .map(|(value, probability)| OptionProbability {
                value: (*value).into(),
                probability: *probability,
            })
            .collect(),
    })
}

fn assert_presentation_parity(
    asked: &DecisionNode,
    result: &Result<Decision, DecisionFailure>,
) -> BTreeMap<String, Value> {
    let outcomes = outcomes(asked, result);
    let trace = summary(&outcomes);
    let fields = answer_fields(&outcomes);
    for outcome in &outcomes {
        for rest in ["reason", "citation", "citations"] {
            let key = format!("answers.{}.{rest}", outcome.name);
            let value = trace[&outcome.name].get(rest);
            assert_eq!(fields.get(&key), value, "{key}");
            let descriptor = answer_field(&asked.questions[0], rest).unwrap();
            if let Some(value) = value {
                check_clause_value(&descriptor, value).unwrap();
            }
        }
    }
    fields
}

#[test]
fn presentation_top_k_matches_revisions_and_probabilities_by_value() {
    let asked = node(presentation_choice(2), Some(0.2));
    let result = presentation_answer(&[("execution", 0.61), ("devops", 0.82)], 0.82);
    let fields = assert_presentation_parity(&asked, &result);
    assert_eq!(
        fields["answers.thread.citation"],
        json!("devops (0.82, native, rev 1a2b3c4d5e6f)")
    );
    assert_eq!(
        fields["answers.thread.citations"],
        json!([
            "devops (0.82, native, rev 1a2b3c4d5e6f)",
            "execution (0.61, native, rev 9f8e7d6c5b4a)"
        ])
    );
    assert!(!fields.contains_key("answers.thread.reason"));
}

#[test]
fn presentation_below_threshold_preserves_closest_citation() {
    let asked = node(presentation_choice(1), Some(0.5));
    let result = presentation_answer(&[("execution", 0.2), ("devops", 0.41)], 0.41);
    let fields = assert_presentation_parity(&asked, &result);
    assert_eq!(fields["answers.thread.outcome"], json!("below_threshold"));
    assert_eq!(fields["answers.thread.citations"], json!([]));
    assert_eq!(
        fields["answers.thread.citation"],
        json!("devops (0.41, native, rev 1a2b3c4d5e6f)")
    );
}

#[test]
fn presentation_unavailable_reasons_are_verbatim_with_refusal_fallback() {
    let asked = node(presentation_choice(1), Some(0.5));
    let cases = [
        (
            answered(DecisionAnswer::Refusal {
                name: "thread".into(),
                measured_by: MeasuredBy::Native,
                reason: Some(" policy text ".into()),
            }),
            " policy text ",
        ),
        (
            answered(DecisionAnswer::Refusal {
                name: "thread".into(),
                measured_by: MeasuredBy::Native,
                reason: None,
            }),
            "the model refused to answer 'thread'",
        ),
        (
            Err(DecisionFailure::Unanswerable("no suitable offer".into())),
            "no suitable offer",
        ),
        (
            Err(DecisionFailure::Failed("provider failed".into())),
            "provider failed",
        ),
        (
            answered(DecisionAnswer::Refusal {
                name: "other".into(),
                measured_by: MeasuredBy::Native,
                reason: None,
            }),
            "the reply carried no answer for 'thread'",
        ),
    ];
    for (result, expected) in cases {
        let fields = assert_presentation_parity(&asked, &result);
        assert_eq!(fields["answers.thread.reason"], json!(expected));
        assert_eq!(fields["answers.thread.citations"], json!([]));
        assert!(!fields.contains_key("answers.thread.citation"));
    }
}

#[test]
fn presentation_omits_unreported_probability_and_literal_revision() {
    let asked = node(listed("thread", &["execution", "devops"]), Some(0.5));
    let fields = assert_presentation_parity(&asked, &presentation_answer(&[], 0.9));
    assert_eq!(fields["answers.thread.citation"], json!("devops (native)"));
    assert_eq!(
        fields["answers.thread.citations"],
        json!(["devops (native)"])
    );
    let fields =
        assert_presentation_parity(&asked, &presentation_answer(&[("devops", 0.826)], 0.9));
    assert_eq!(
        fields["answers.thread.citation"],
        json!("devops (0.83, native)")
    );
    let asked = node(presentation_choice(1), Some(0.5));
    let fields = assert_presentation_parity(&asked, &presentation_answer(&[], 0.9));
    assert_eq!(
        fields["answers.thread.citation"],
        json!("devops (native, rev 1a2b3c4d5e6f)")
    );
}

#[test]
fn presentation_predicate_and_score_share_vocabulary_and_trace_fields() {
    let predicate: DecisionQuestion = serde_json::from_value(json!({
        "name": "q", "instructions": "Yes?", "type": "predicate"
    }))
    .unwrap();
    let score: DecisionQuestion = serde_json::from_value(json!({
        "name": "q", "instructions": "Level?", "type": "score",
        "levels": [{"label":"low"}, {"label":"high"}]
    }))
    .unwrap();
    for (question, answer, expected) in [
        (
            predicate,
            DecisionAnswer::Predicate {
                legal_mass: None,
                name: "q".into(),
                measured_by: MeasuredBy::Logprobs,
                probability_yes: 0.8,
            },
            "yes (0.8, logprobs)",
        ),
        (
            score,
            DecisionAnswer::Score {
                legal_mass: None,
                name: "q".into(),
                measured_by: MeasuredBy::Native,
                score: 1.0,
                pick: "high".into(),
                confidence: Some(0.9),
                probabilities: vec![
                    OptionProbability {
                        value: "high".into(),
                        probability: 1.0,
                    },
                    OptionProbability {
                        value: "low".into(),
                        probability: 0.0,
                    },
                ],
            },
            "high (1, native)",
        ),
    ] {
        let fields = assert_presentation_parity(&node(question, None), &answered(answer));
        assert_eq!(fields["answers.q.citation"], json!(expected));
        assert_eq!(fields["answers.q.citations"], json!([expected]));
        assert!(!fields.contains_key("answers.q.reason"));
    }
}

#[test]
fn an_admitted_choice_flattens_into_the_answer_vocabulary() {
    let mut question = listed("target", &["cairn://p/cairn/12", "cairn://p/cairn/34"]);
    if let QuestionKind::Choice { options, .. } = &mut question.kind {
        options[1].address = Some("cairn://p/cairn/34".into());
    }
    let asked = node(question, Some(0.6));
    let result = answered(DecisionAnswer::Choice {
        legal_mass: None,
        name: "target".into(),
        measured_by: MeasuredBy::Native,
        pick: "cairn://p/cairn/34".into(),
        confidence: Some(0.8),
        probabilities: vec![
            OptionProbability {
                value: "cairn://p/cairn/12".into(),
                probability: 0.1,
            },
            OptionProbability {
                value: "cairn://p/cairn/34".into(),
                probability: 0.9,
            },
        ],
    });
    let fields = answer_fields(&outcomes(&asked, &result));
    assert_eq!(fields["answers.target.outcome"], json!("admitted"));
    assert_eq!(fields["answers.target.refused"], json!(false));
    assert_eq!(fields["answers.target.pick"], json!("cairn://p/cairn/34"));
    assert_eq!(
        fields["answers.target.picks"],
        json!(["cairn://p/cairn/34"])
    );
    assert_eq!(
        fields["answers.target.address"],
        json!("cairn://p/cairn/34")
    );
    assert_eq!(fields["answers.target.confidence"], json!(0.8));
    assert_eq!(fields["answers.target.measuredBy"], json!("native"));
    assert_eq!(
        fields["answers.target.probability.cairn://p/cairn/12"],
        json!(0.1)
    );
    let vocabulary = answer_vocabulary(&asked.questions[0]);
    for key in fields.keys() {
        let (_, rest) = split_answer_key(key).unwrap();
        assert!(answer_field(&asked.questions[0], rest).is_ok(), "{key}");
    }
    assert!(vocabulary
        .iter()
        .any(|field| field.key == "answers.target.pick" && field.address));
}

#[test]
fn below_threshold_refused_and_failed_are_named_outcomes_with_no_picks() {
    let asked = node(listed("q", &["a", "b"]), Some(0.9));
    let low = answered(DecisionAnswer::Choice {
        legal_mass: None,
        name: "q".into(),
        measured_by: MeasuredBy::Native,
        pick: "a".into(),
        confidence: Some(0.2),
        probabilities: vec![],
    });
    let [outcome] = outcomes(&asked, &low).try_into().unwrap();
    assert_eq!(
        (outcome.outcome, outcome.pick.as_deref()),
        ("below_threshold", Some("a"))
    );
    assert!(outcome.picks.is_empty());

    let refused = answered(DecisionAnswer::Refusal {
        name: "q".into(),
        measured_by: MeasuredBy::Native,
        reason: Some("policy".into()),
    });
    let fields = answer_fields(&outcomes(&asked, &refused));
    assert_eq!(fields["answers.q.outcome"], json!("refused"));
    assert_eq!(fields["answers.q.refused"], json!(true));
    assert!(!fields.contains_key("answers.q.pick"));

    let failed: Result<Decision, DecisionFailure> =
        Err(DecisionFailure::Unanswerable("no offer".into()));
    let [outcome] = outcomes(&asked, &failed).try_into().unwrap();
    assert_eq!(outcome.outcome, "unanswerable");
    assert_eq!(outcome.reason.as_deref(), Some("no offer"));
}

#[test]
fn chartered_options_are_active_threads_with_a_jurisdiction_carrying_a_digest() {
    let thread = |name: &str, jurisdiction: Option<&str>, status| cairn_core::models::Thread {
        id: format!("t-{name}"),
        project_id: "p".into(),
        name: name.into(),
        jurisdiction: jurisdiction.map(str::to_string),
        status,
        attention: "none".into(),
        definition: None,
        created_at: 1,
        updated_at: 1,
        is_root: false,
        last_child_activity_at: None,
        active_child_count: 0,
        parent_thread_id: None,
        parent_name: None,
    };
    use cairn_core::models::ThreadStatus::{Active, Closed};
    let options = chartered_options(
        "cairn",
        &[
            thread("zeta", Some("Releases."), Active),
            thread("devops", Some(" How it ships. "), Active),
            thread("blank", Some("  "), Active),
            thread("none", None, Active),
            thread("gone", Some("Old."), Closed),
        ],
    );
    assert_eq!(
        options.iter().map(|o| o.value.as_str()).collect::<Vec<_>>(),
        ["devops", "zeta"]
    );
    assert_eq!(options[0].description.as_deref(), Some("How it ships."));
    assert_eq!(
        options[0].address.as_deref(),
        Some("cairn://p/cairn/t/devops")
    );
    assert_eq!(
        options[0].revision.as_deref(),
        Some(revision("How it ships.").as_str())
    );
    assert_ne!(revision("How it ships."), revision("How it ships!"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_route_decision_nothing_can_answer_is_refused_and_diagnosed() {
    let orch = cairn_core::internal::orchestrator::models::testing::bare_orchestrator().await;
    crate::common::unit_test_defaults(&orch);
    let registry = cairn_core::routes::FactRegistry::default();
    let route =
        cairn_core::routes::parse_definition(cairn_core::routes::definition::FIXTURE_A, &registry)
            .unwrap();
    let error = refuse_unanswerable_decisions(&orch, &route, None)
        .await
        .unwrap_err();
    assert!(
        error.starts_with("Decision node 'pick' can't be answered"),
        "{error}"
    );
    assert!(error.contains("decision-capable"), "{error}");
    let diagnostics = route_decision_diagnostics(&orch, &route, None).await;
    let [diagnostic] = diagnostics.as_slice() else {
        panic!("one diagnostic: {diagnostics:?}");
    };
    assert!(diagnostic.blocking);
    assert_eq!(diagnostic.node_id, "pick");

    let sourced =
        cairn_core::routes::parse_definition(cairn_core::routes::definition::FIXTURE_B, &registry)
            .unwrap();
    let error = refuse_unanswerable_decisions(&orch, &sourced, None)
        .await
        .unwrap_err();
    assert!(error.contains("can't be answered"), "{error}");
    assert!(error.contains("decision-capable"), "{error}");
    let diagnostics = route_decision_diagnostics(&orch, &sourced, None).await;
    assert!(
        diagnostics.iter().any(
            |diagnostic| diagnostic.blocking && diagnostic.message.contains("decision-capable")
        ),
        "{diagnostics:?}"
    );
}

#[test]
fn a_sourced_choice_is_measured_with_stand_in_options() {
    let registry = cairn_core::routes::FactRegistry::default();
    let route =
        cairn_core::routes::parse_definition(cairn_core::routes::definition::FIXTURE_B, &registry)
            .unwrap();
    let decision = route
        .nodes
        .iter()
        .find_map(|node| match &node.config {
            RouteNodeConfig::Decision { decision, .. } => Some(decision),
            _ => None,
        })
        .unwrap();
    let measured = with_stand_in_options(decision);
    assert_eq!(measured.questions.len(), decision.questions.len());
    for (authored, asked) in decision.questions.iter().zip(&measured.questions) {
        assert!(asked.option_source().is_none());
        if authored.option_source().is_some() {
            let QuestionKind::Choice { options, .. } = &asked.kind else {
                panic!("a sourced question stays a choice");
            };
            assert!(options.len() >= authored.top_k().max(2), "{options:?}");
        }
    }
}

#[test]
fn clause_values_are_checked_against_the_field() {
    let question = listed("q", &["a", "b"]);
    let field = |rest: &str| answer_field(&question, rest).unwrap();
    assert!(check_clause_value(&field("outcome"), &json!("admitted")).is_ok());
    assert!(check_clause_value(&field("outcome"), &json!(["unanswerable", "failed"])).is_ok());
    assert!(check_clause_value(&field("outcome"), &json!("raised"))
        .unwrap_err()
        .contains("one of admitted"));
    assert!(check_clause_value(&field("pick"), &json!("c")).is_err());
    assert!(check_clause_value(&field("confidence"), &json!({"gte": 0.6})).is_ok());
    assert!(check_clause_value(&field("pick"), &json!({"gt": 1}))
        .unwrap_err()
        .contains("not a number"));
    assert!(check_clause_value(&field("probability.a"), &json!({"gt": 0.5})).is_ok());
    assert!(answer_field(&question, "probability.c").is_err());
    assert!(answer_field(&question, "score").is_err());
    assert!(
        answer_field(&question, "address").is_err(),
        "listed options carry no address"
    );
    assert_eq!(
        split_answer_key("answers.q.probability.a"),
        Some(("q", "probability.a"))
    );
    assert_eq!(split_answer_key("answers.q"), None);
}
