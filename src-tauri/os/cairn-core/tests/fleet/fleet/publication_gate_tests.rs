use super::*;

#[tokio::test]
async fn an_observed_upload_lives_until_its_result_is_acknowledged_or_lost() {
    let fleet = cairn_core::internal::fleet::open_test_fleet();
    fleet.observe_result_upload("publishing", "a1", None);
    let first = fleet.observed_publication("publishing").unwrap();
    fleet.observe_result_upload("publishing", "a1", Some(12_000_000));
    let sized = fleet.observed_publication("publishing").unwrap();
    assert_eq!(sized.delta_bytes, Some(12_000_000));
    assert_eq!(sized.since_ms, first.since_ms, "since is the first sight");
    fleet.observe_result_upload("publishing", "a1", None);
    assert_eq!(
        fleet
            .observed_publication("publishing")
            .unwrap()
            .delta_bytes,
        Some(12_000_000)
    );
    fleet.settle_request_publication("publishing");
    assert!(!fleet.request_is_publishing("publishing"));

    fleet.observe_result_upload("retried", "a1", Some(1));
    fleet.retire_attempt_publication("retried", "a1");
    assert!(
        !fleet.request_is_publishing("retried"),
        "lost with its wait"
    );
    fleet.observe_result_upload("retried", "a2", Some(2));
    fleet.retire_attempt_publication("retried", "a1");
    fleet.send_result_ack("disconnected", "retried", "a1");
    assert_eq!(
        fleet.observed_publication("retried").unwrap().attempt_id,
        "a2"
    );
    fleet.send_result_ack("disconnected", "retried", "a2");
    assert!(!fleet.request_is_publishing("retried"));

    let settlement = fleet.defer_result_ack("no-result");
    fleet.observe_result_upload("no-result", "attempt", None);
    drop(settlement);
    assert!(fleet.observed_publication("no-result").is_none());

    fleet.observe_result_upload("offline", "attempt", None);
    fleet.send_result_ack("disconnected", "offline", "attempt");
    assert!(fleet.observed_publication("offline").is_none());

    let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
    fleet.attach_executor(sender);
    fleet.observe_result_upload("colocated", "attempt", None);
    fleet.send_result_ack(super::COLOCATED_EXECUTOR_ID, "colocated", "attempt");
    assert!(fleet.observed_publication("colocated").is_none());
}
