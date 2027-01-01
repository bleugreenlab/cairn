use cairn_core::upstream::{ContributionRef, CutOntoRef, CutSourceRef};
use serde_json::json;

fn parsed(value: serde_json::Value) -> Result<ContributionRef, String> {
    ContributionRef::parse(&value)
}

fn named(repository: Option<&str>, number: i64) -> ContributionRef {
    ContributionRef {
        repository: repository.map(str::to_string),
        number,
    }
}

#[test]
fn every_form_names_one_pull_request() {
    for (value, expected) in [
        (json!("jundot/omlx#5780"), named(Some("jundot/omlx"), 5780)),
        (
            json!("https://github.com/jundot/omlx/pull/5780"),
            named(Some("jundot/omlx"), 5780),
        ),
        (
            json!("https://github.com/jundot/omlx/pull/5780/files?w=1#diff"),
            named(Some("jundot/omlx"), 5780),
        ),
        (
            json!("github.com/jundot/omlx/pull/5780"),
            named(Some("jundot/omlx"), 5780),
        ),
        (json!("#5780"), named(None, 5780)),
        (json!(" 5780 "), named(None, 5780)),
        (json!(5780), named(None, 5780)),
    ] {
        assert_eq!(parsed(value.clone()), Ok(expected), "{value}");
    }
    for value in [
        json!(""),
        json!("#"),
        json!("#0"),
        json!(-3),
        json!("omlx#5780"),
        json!("a/b/c#1"),
        json!("https://github.com/jundot/omlx/issues/5780"),
        json!("perf/x"),
        json!(true),
        json!({"number": 1}),
    ] {
        let refusal = parsed(value.clone()).unwrap_err();
        assert!(refusal.contains("`owner/name#N`"), "{value}: {refusal}");
    }
}

#[test]
fn cut_from_names_issues_of_this_project_once_each() {
    let parsed =
        CutSourceRef::parse_list(&serde_json::json!(["cairn/8601", "8605", "#8610", 7])).unwrap();
    assert_eq!(
        parsed,
        vec![
            CutSourceRef {
                project: Some("cairn".into()),
                number: 8601
            },
            CutSourceRef {
                project: None,
                number: 8605
            },
            CutSourceRef {
                project: None,
                number: 8610
            },
            CutSourceRef {
                project: None,
                number: 7
            },
        ]
    );
    for refused in [
        serde_json::json!([]),
        serde_json::json!("cairn/1"),
        serde_json::json!(["cairn/x"]),
        serde_json::json!([true]),
        serde_json::json!(["a b/1"]),
    ] {
        assert!(CutSourceRef::parse_list(&refused).is_err(), "{refused}");
    }
    assert!(CutSourceRef::parse_list(&serde_json::json!(["5", "#5"]))
        .unwrap_err()
        .contains("twice"));
}

#[test]
fn cut_onto_names_one_upstream_pull_request() {
    let parse = |value: serde_json::Value| CutOntoRef::parse(&value);
    assert_eq!(
        parse(serde_json::json!("#12")).unwrap(),
        CutOntoRef {
            repository: None,
            number: 12
        }
    );
    assert_eq!(
        parse(serde_json::json!("jundot/omlx#5780")).unwrap(),
        CutOntoRef {
            repository: Some("jundot/omlx".into()),
            number: 5780
        }
    );
    for refused in [
        serde_json::json!("12"),
        serde_json::json!("#0"),
        serde_json::json!("omlx#3"),
        serde_json::json!("a b/c#3"),
        serde_json::json!(12),
    ] {
        assert!(parse(refused.clone()).is_err(), "{refused}");
    }
}
