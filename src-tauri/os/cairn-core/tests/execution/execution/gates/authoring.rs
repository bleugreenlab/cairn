use cairn_core::execution::gates::authoring::*;
use cairn_core::routes::TriggerClause;
use serde_json::Value;

mod tests {
    use super::*;
    use serde_json::json;

    fn clause(value: Value) -> TriggerClause {
        parse_after(Some(&json!([value])), "payload.after")
            .unwrap()
            .remove(0)
    }

    #[test]
    fn malformed_clause_shapes_are_refused_without_inventing_a_clause() {
        for value in [
            json!(["issue cairn://p/cairn/4724 merged"]),
            json!({"fact": "clock"}),
            json!([42]),
        ] {
            let error = parse_after(Some(&value), "payload.after").unwrap_err();
            assert!(error.contains("e.g."), "{error}");
            assert!(!error.contains("Corrected:"), "{error}");
        }
        assert_eq!(parse_after(Some(&Value::Null), "payload.after"), Ok(vec![]));
    }

    #[test]
    fn canonical_predicates_normalize_the_issue_and_drop_exact_duplicates() {
        let predicates = canonical_predicates(
            &[
                clause(json!({"resolution": "merged", "issue": "cairn://p/CAIRN/7", "fact": "issue_resolution"})),
                clause(json!({"fact": "issue_resolution", "issue": "cairn://p/cairn/7", "resolution": "merged"})),
                clause(json!({"fact": "clock", "notBefore": "2026-09-05T12:00:00Z"})),
            ],
            "payload.after",
        )
        .unwrap();
        assert_eq!(
            predicates,
            vec![
                r#"{"fact":"issue_resolution","issue":"cairn://p/cairn/7","resolution":"merged"}"#
                    .to_string(),
                r#"{"fact":"clock","notBefore":"2026-09-05T12:00:00Z"}"#.to_string(),
            ]
        );
    }

    #[test]
    fn every_issue_naming_fact_forms_a_wait_edge_and_clock_does_not() {
        let nine = Some("cairn://p/cairn/9".to_string());
        assert_eq!(
            waited_issue(r#"{"fact":"pr_state","issue":"cairn://p/cairn/9","state":"merged"}"#),
            nine
        );
    }
}
