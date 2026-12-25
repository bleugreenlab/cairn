use cairn_core::internal::backends::ollama::select_priority_host;

fn hosts() -> Vec<(String, String)> {
    vec![
        ("high".into(), "http://high".into()),
        ("low".into(), "http://low".into()),
    ]
}

fn served(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| (*id).to_string()).collect()
}

#[test]
fn routing_uses_highest_priority_serving_host() {
    assert_eq!(
        select_priority_host(hosts(), Some(&served(&["high", "low"]))),
        Some(("high".into(), "http://high".into()))
    );
    assert_eq!(
        select_priority_host(hosts(), Some(&served(&["low"]))),
        Some(("low".into(), "http://low".into()))
    );
}

#[test]
fn routing_falls_back_to_first_host_when_catalog_is_cold_or_stale() {
    assert_eq!(
        select_priority_host(hosts(), None),
        Some(("high".into(), "http://high".into()))
    );
    assert_eq!(
        select_priority_host(hosts(), Some(&served(&["removed"]))),
        Some(("high".into(), "http://high".into()))
    );
}
