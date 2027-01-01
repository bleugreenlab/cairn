use cairn_core::models::decision::{DecisionOption, DecisionQuestion};
use cairn_core::routes::decision::*;
use serde_json::json;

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
