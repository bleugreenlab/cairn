use cairn_core::internal::orchestrator::wakes::metrics::payload::*;
use cairn_db::storage::metrics::AlertOp;
use serde_json::json;

const NOW: i64 = 1_800_000_000_000;

#[test]
fn the_acceptance_definition_parses() {
    let parsed = parse_definition(&json!({
        "name": "execution.queue-wait-p95",
        "every": "5m",
        "unit": "seconds",
        "sql": "SELECT 1.0, 0",
        "alert": {"comparison": ">", "threshold": 600, "consecutive": 2,
                  "recipients": ["cairn://p/cairn/t/execution"]}
    }))
    .unwrap();
    assert!(parsed.adjusted.is_empty());
    assert_eq!(
        parsed.value.source,
        SourceSpec::Sql {
            sql: "SELECT 1.0, 0".into(),
            cadence_seconds: 300,
            issue: None
        }
    );
    let alert = parsed.value.alert.unwrap();
    assert_eq!(
        (alert.comparison, alert.threshold, alert.consecutive),
        (AlertOp::Gt, 600.0, 2)
    );
}

#[test]
fn one_meaning_spellings_are_adjusted_and_conflicts_refused() {
    let parsed = parse_definition(&json!({
        "name": "m", "push": true,
        "alert": {"op": "<", "threshold": 1, "for": 3, "tell": "cairn://p/cairn/t/storage"}
    }))
    .unwrap();
    assert_eq!(parsed.adjusted.len(), 4, "{:?}", parsed.adjusted);
    assert!(
        parsed
            .adjusted
            .contains(&"alert.op → alert.comparison".to_string()),
        "{:?}",
        parsed.adjusted
    );
    let alert = parsed.value.alert.unwrap();
    assert_eq!(
        alert.recipients,
        Some(vec!["cairn://p/cairn/t/storage".into()])
    );
    assert_eq!(alert.consecutive, 3);
    let conflict = parse_definition(&json!({
        "name": "m", "push": true, "alert": {"comparison": "<", "op": ">", "threshold": 1}
    }))
    .unwrap_err();
    assert!(conflict.contains("both"), "{conflict}");
}

#[test]
fn definitions_that_cannot_be_read_are_refused() {
    for (payload, why) in [
        (json!({"name": "m"}), "needs a source"),
        (
            json!({"name": "m", "push": true, "sql": "SELECT 1"}),
            "not both",
        ),
        (json!({"name": "m", "sql": "SELECT 1"}), "needs every"),
        (
            json!({"name": "m", "sql": "SELECT 1", "every": "1m"}),
            "5 minutes",
        ),
        (
            json!({"name": "m", "sql": "SELECT 1", "every": "31d"}),
            "30 days",
        ),
        (
            json!({"name": "m", "push": true, "every": "5m"}),
            "belong to an SQL metric",
        ),
        (json!({"name": "M", "push": true}), "not a metric name"),
        (json!({"name": "m", "command": "bun test"}), "does not read"),
        (
            json!({"name": "m", "push": true, "cadence": "5m"}),
            "does not take",
        ),
        (
            json!({"name": "m", "push": true, "alert": {"comparison": "!=", "threshold": 1}}),
            "not one of",
        ),
        (
            json!({"name": "m", "push": true, "alert": {"comparison": "<", "threshold": 1, "consecutive": 0}}),
            "1 to 1000",
        ),
        (
            json!({"name": "m", "push": true, "alert": {"comparison": "<", "threshold": 1, "recipients": []}}),
            "1 to 20",
        ),
    ] {
        let error = parse_definition(&payload).unwrap_err();
        assert!(error.contains(why), "{payload}: {error}");
    }
}

#[test]
fn a_patch_changes_clears_or_retires() {
    let parsed = parse_patch(&json!({"unit": null, "alert": null, "every": "1h"})).unwrap();
    let ItemPatch::Change(patch) = parsed.value else {
        panic!()
    };
    assert_eq!(patch.unit, Some(None));
    assert_eq!(patch.alert, Some(None));
    assert_eq!(patch.cadence_seconds, Some(3_600));
    assert_eq!(
        parse_patch(&json!({"retire": true})).unwrap().value,
        ItemPatch::Retire
    );
    for payload in [
        json!({}),
        json!({"retire": true, "unit": "s"}),
        json!({"sql": null}),
        json!({"name": "x"}),
    ] {
        assert!(parse_patch(&payload).is_err(), "{payload}");
    }
}

#[test]
fn a_push_is_finite_counted_dated_and_attributed() {
    let push = parse_push(
        &json!({"value": 3.5, "n": 0, "at": "2027-01-15T00:00:00Z", "revision": "a".repeat(40)}),
        NOW,
    )
    .unwrap();
    assert_eq!((push.value, push.n), (3.5, Some(0)));
    assert!(push.at_ms.is_some());
    for payload in [
        json!({}),
        json!({"value": "3"}),
        json!({"value": null}),
        json!({"value": 1, "n": -1}),
        json!({"value": 1, "n": 1.5}),
        json!({"value": 1, "at": "2030-01-01T00:00:00Z"}),
        json!({"value": 1, "at": "2020-01-01T00:00:00Z"}),
        json!({"value": 1, "at": "yesterday"}),
        json!({"value": 1, "revision": "abc"}),
        json!({"value": 1, "revision": "A".repeat(40)}),
        json!({"value": 1, "weight": 2}),
    ] {
        assert!(parse_push(&payload, NOW).is_err(), "{payload}");
    }
}
