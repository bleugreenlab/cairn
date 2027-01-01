use cairn_core::issues::criteria::payload::{
    parse_success, take_success, CriterionEdit, CriterionInput, ParsedSuccess, SUCCESS_ALIASES,
};
use cairn_db::storage::criteria::Starts;
use cairn_db::storage::metrics::AlertOp;

use serde_json::{json, Value};

fn take(payload: Value) -> Result<Option<ParsedSuccess>, String> {
    take_success(payload.as_object().unwrap())
}

#[test]
fn the_full_form_parses_without_adjustment() {
    let parsed = take(json!({"success": [{
        "metric": "harness.write-refused-behind-batch", "comparison": "<=", "threshold": 0,
        "within": "14d", "starts": "live", "min_n": 3, "confidence": 0.8
    }]}))
    .unwrap()
    .unwrap();
    assert!(parsed.adjusted.is_empty(), "{:?}", parsed.adjusted);
    assert_eq!(
        parsed.value,
        vec![CriterionEdit::Upsert(CriterionInput {
            metric: "harness.write-refused-behind-batch".into(),
            comparison: Some(AlertOp::Le),
            threshold: Some(0.0),
            within_seconds: Some(14 * 86_400),
            starts: Some(Starts::Live),
            min_n: Some(Some(3)),
            confidence: Some(Some(0.8)),
        })]
    );
    assert_eq!(take(json!({"title": "t"})).unwrap(), None);
}

#[test]
fn one_meaning_spellings_are_adjusted_and_conflicts_refused() {
    for key in SUCCESS_ALIASES {
        let parsed =
            take(json!({*key: {"metric": "m", "op": "<", "threshold": 1, "within": "1d"}}))
                .unwrap()
                .unwrap();
        assert_eq!(
            parsed.adjusted,
            vec![
                format!("{key} → success"),
                "success {…} → [{…}]".to_string(),
                "success[0].op → success[0].comparison".to_string(),
            ]
        );
        let CriterionEdit::Upsert(input) = &parsed.value[0] else {
            panic!()
        };
        assert_eq!(input.comparison, Some(AlertOp::Lt));
    }
    let both = take(json!({"success": [], "criteria": []})).unwrap_err();
    assert!(both.contains("both"), "{both}");
    let op_and_comparison =
        take(json!({"success": [{"metric": "m", "op": "<", "comparison": ">"}]})).unwrap_err();
    assert!(op_and_comparison.contains("both"), "{op_and_comparison}");
}

#[test]
fn a_withdrawal_names_its_metric_alone() {
    let parsed = parse_success(&json!([{"metric": "m", "withdraw": true}])).unwrap();
    assert_eq!(
        parsed.value,
        vec![CriterionEdit::Withdraw { metric: "m".into() }]
    );
    assert!(parse_success(&json!([{"metric": "m", "withdraw": true, "threshold": 1}])).is_err());
}

#[test]
fn criteria_that_cannot_be_judged_are_refused() {
    for (value, why) in [
        (json!([]), "at least one"),
        (json!(false), "a list of criteria"),
        (json!([{"comparison": "<"}]), "needs metric"),
        (json!([{"metric": "Bad Name"}]), "not a metric name"),
        (json!([{"metric": "m", "comparison": "!="}]), "not one of"),
        (json!([{"metric": "m", "threshold": "0"}]), "finite number"),
        (
            json!([{"metric": "m", "within": "30m"}]),
            "an hour at least",
        ),
        (json!([{"metric": "m", "within": "181d"}]), "180 days"),
        (json!([{"metric": "m", "within": "soon"}]), "not a duration"),
        (
            json!([{"metric": "m", "starts": "deploy"}]),
            "live, merge, revision",
        ),
        (json!([{"metric": "m", "min_n": 0}]), "at least 1"),
        (json!([{"metric": "m", "confidence": 1.5}]), "0 to 1"),
        (
            json!([{"metric": "m", "aggregate": "sum"}]),
            "does not take",
        ),
        (json!([{"metric": "m"}, {"metric": "m"}]), "again"),
    ] {
        let error = parse_success(&value).unwrap_err();
        assert!(error.contains(why), "{value}: {error}");
    }
}
