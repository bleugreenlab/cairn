use cairn_core::internal::node_scratch::placement::missing_bytes;

#[test]
fn missing_bytes_are_zero_at_the_head_growth_since_the_last_sync_and_the_head_when_cold() {
    let head = "a".repeat(40);
    assert_eq!(missing_bytes(Some(&head), 100, 300, Some((&head, 300))), 0);
    assert_eq!(
        missing_bytes(Some(&head), 100, 300, Some((&"b".repeat(40), 260))),
        40
    );
    assert_eq!(
        missing_bytes(Some(&head), 100, 900, Some((&"b".repeat(40), 0))),
        100,
        "capped at the head's size"
    );
    assert_eq!(missing_bytes(Some(&head), 100, 300, None), 100);
    assert_eq!(missing_bytes(None, 0, 0, None), 0);
}
