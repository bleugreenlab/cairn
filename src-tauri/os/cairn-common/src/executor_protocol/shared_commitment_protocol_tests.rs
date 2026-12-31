use super::*;

#[test]
fn acquisition_lineage_is_additive_and_exact() {
    let legacy = serde_json::json!({"key":"physical", "entryId":null, "requestId":null, "attemptId":null, "reservationBytes":1, "actualBytes":null, "actualMeasuredAtUnixMs":null, "kind":"residency"});
    let mut row: SharedMemoryCommitment = serde_json::from_value(legacy).unwrap();
    assert!(row.acquisitions.is_empty());
    let legacy: SharedMemoryAcquisition = serde_json::from_value(
        serde_json::json!({"entryId":"entry", "requestId":"request", "attemptId":"attempt"}),
    )
    .unwrap();
    assert!(legacy.grant_id.is_empty());
    row.acquisitions.push(SharedMemoryAcquisition {
        grant_id: "immutable-grant".into(),
        entry_id: "entry".into(),
        request_id: "request".into(),
        attempt_id: "attempt".into(),
    });
    let decoded: SharedMemoryCommitment =
        serde_json::from_value(serde_json::to_value(&row).unwrap()).unwrap();
    assert_eq!(decoded, row);
}

#[test]
fn waiting_controls_are_optional_and_roundtrip_without_new_variants() {
    let legacy = ExecutorMessage::WaitingRequests {
        request_ids: Vec::new(),
        shared_memory_ack: None,
        shared_memory_tracking: None,
    };
    let encoded = serde_json::to_value(&legacy).unwrap();
    let decoded: ExecutorMessage = serde_json::from_value(encoded).unwrap();
    assert_eq!(decoded, legacy);
    let controlled = ExecutorMessage::WaitingRequests {
        request_ids: vec!["request".into()],
        shared_memory_ack: Some(SharedMemorySettlementAck {
            boot_id: "boot".into(),
            journal_id: "journal".into(),
            through_sequence: 7,
        }),
        shared_memory_tracking: Some(true),
    };
    let encoded = serde_json::to_vec(&controlled).unwrap();
    let decoded: ExecutorMessage = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded, controlled);
}

#[test]
fn inventory_is_optional_on_legacy_reports_and_roundtrips_complete_rows() {
    let legacy = serde_json::to_value(ExecutorSubstrateReport::default()).unwrap();
    assert!(legacy.get("sharedMemoryCommitments").is_none());
    let decoded: ExecutorSubstrateReport = serde_json::from_value(legacy).unwrap();
    assert!(decoded.shared_memory_commitments.is_none());
    let inventory = SharedMemoryCommitments {
        settled_acquisitions: Vec::new(),
        settlement_tracking_enabled: false,
        settled_keys: Vec::new(),
        adopted_keys: Vec::new(),
        settlement_journal_id: None,
        settlement_sequence: 0,
        version: 1,
        incarnation: "daemon".into(),
        sequence: 2,
        observed_at_unix_ms: 10,
        complete: true,
        rows: vec![SharedMemoryCommitment {
            acquisitions: Vec::new(),
            key: "physical-attempt".into(),
            entry_id: Some("entry".into()),
            request_id: Some("request".into()),
            attempt_id: Some("attempt".into()),
            reservation_bytes: 100,
            actual_bytes: Some(200),
            actual_measured_at_unix_ms: Some(9),
            kind: "running".into(),
            subject: Some(LiveUsageSubject::Command {
                request_id: "request".into(),
                attempt_id: "attempt".into(),
            }),
        }],
        gap: None,
    };
    let report = ExecutorSubstrateReport {
        shared_memory_commitments: Some(inventory.clone()),
        ..Default::default()
    };
    let encoded = serde_json::to_vec(&report).unwrap();
    let decoded: ExecutorSubstrateReport = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded.shared_memory_commitments, Some(inventory));
}
