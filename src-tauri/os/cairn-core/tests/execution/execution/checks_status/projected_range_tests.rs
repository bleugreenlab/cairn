use cairn_core::execution::checks_status::NodeCheckStatusCache;

#[test]
fn an_older_waves_read_keeps_the_merged_heads_range_and_the_live_one() {
    let cache = NodeCheckStatusCache::default();
    cache.remember_live_range("job", "live", "base");
    cache.remember_projected_range("job", "merged", "base");
    cache.remember_projected_range("job", "older-wave", "older-base");
    assert_eq!(
        cache.projected_range("job", Some("merged")),
        Some(("merged".to_string(), "base".to_string()))
    );
    assert_eq!(
        cache.projected_range("job", Some("older-wave")),
        Some(("older-wave".to_string(), "older-base".to_string()))
    );
    assert_eq!(
        cache.projected_range("job", None),
        Some(("live".to_string(), "base".to_string()))
    );
    assert_eq!(cache.projected_range("job", Some("landed")), None);
    assert_eq!(cache.projected_range("other", None), None);
}
