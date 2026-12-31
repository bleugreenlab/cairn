use cairn_core::credentials::ActualTargetKind;
use cairn_core::internal::backends::actual::*;

fn target(id: &str, kind: ActualTargetKind) -> Target {
    Target {
        account_id: id.to_string(),
        label: id.to_string(),
        kind,
        base_url: format!("http://{id}"),
        api_key: None,
        cluster_id: None,
    }
}

fn targets() -> Vec<Target> {
    vec![
        target("high", ActualTargetKind::Local),
        target("low", ActualTargetKind::Local),
    ]
}

fn ids(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_string()).collect()
}

#[test]
fn routing_picks_the_highest_priority_target_that_serves_the_model() {
    assert_eq!(
        select_priority_target(targets(), Some(&ids(&["high", "low"])))
            .unwrap()
            .account_id,
        "high"
    );
    assert_eq!(
        select_priority_target(targets(), Some(&ids(&["low"])))
            .unwrap()
            .account_id,
        "low"
    );
}

#[test]
fn routing_falls_back_to_the_first_target_only_when_the_catalog_is_cold() {
    for serving in [None, Some(ids(&[]).as_slice())] {
        assert_eq!(
            select_priority_target(targets(), serving)
                .unwrap()
                .account_id,
            "high"
        );
    }
    assert_eq!(select_priority_target(Vec::<Target>::new(), None), None);
}

#[test]
fn routing_declines_rather_than_sending_a_model_to_a_target_the_catalog_excluded() {
    assert_eq!(
        select_priority_target(targets(), Some(ids(&["gone"]).as_slice())),
        None
    );
}

#[test]
fn urls_join_with_exactly_one_separator() {
    let mut subject = target("t", ActualTargetKind::Local);
    subject.base_url = "http://127.0.0.1:8080/".to_string();
    assert_eq!(subject.url("/v1/models"), "http://127.0.0.1:8080/v1/models");
    subject.base_url = "http://127.0.0.1:8080".to_string();
    assert_eq!(subject.url("v1/models"), "http://127.0.0.1:8080/v1/models");
}
