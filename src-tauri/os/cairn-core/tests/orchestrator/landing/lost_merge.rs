use cairn_core::internal::orchestrator::landing::lost_merge::seconds_until_exit;

#[test]
fn the_exit_waits_for_the_answer_or_for_the_sender_to_be_gone() {
    assert_eq!(seconds_until_exit(true, 1_000, 5_000, 1_010), 50);
    assert_eq!(seconds_until_exit(true, 1_000, 5_000, 1_060), 0);
    assert_eq!(
        seconds_until_exit(false, 1_000, 5_000, 5_010),
        50,
        "a sender that died can have sent its last request just before this process started"
    );
    assert_eq!(seconds_until_exit(false, 1_000, 5_000, 5_060), 0);
    assert_eq!(seconds_until_exit(false, 6_000, 5_000, 6_010), 50);
}
